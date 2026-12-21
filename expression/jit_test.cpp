/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cfenv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <numeric>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__SSE2__)
#include <xmmintrin.h>
#endif

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/regex_guard.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit_batch.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/stage_opt.hpp"
#include "expression/stage_program.hpp"
#include "expression/unary_expression.hpp"
#include "expression/zone_map.hpp"
#include "gtest/gtest.h"
#include "type/date.hpp"

namespace tinylamb {

static LambScalar AffineStage() {
  using enum LambScalar::Kind;
  return {{{kInput, 0},
           {kFrameSlot, 0},
           {kBinary, 0, 1, BinaryOperation::kMultiply},
           {kFrameSlot, 1},
           {kBinary, 2, 3, BinaryOperation::kAdd}}};
}

static LambScalar PredicateStage(BinaryOperation op) {
  using enum LambScalar::Kind;
  return {{{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, op}}};
}

TEST(JitTest, DumpPairsStageAndGroupIRBeforeAndAfterOptimization) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  namespace fs = std::filesystem;
  const auto dir = fs::temp_directory_path() / ("lamb-ir-" + RandomString());
  ASSERT_TRUE(fs::create_directory(dir));
  ScopeExit cleanup([&] {
    std::error_code ignored;
    fs::remove_all(dir, ignored);
  });
  const ScopedEnvVar dump("TINYLAMB_JIT_DUMP_DIR", dir.string().c_str());
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};

  ASSERT_TRUE(JitInt64Kernels::CompileStage(AffineStage()));
  ASSERT_TRUE(JitGroupAggKernel::Compile(specs));

  bool stage = false, group = false;
  for (const auto& file : fs::directory_iterator(dir)) {
    if (file.path().extension() != ".o") continue;
    const auto prefix = file.path().parent_path() / file.path().stem();
    const bool scalar =
        file.path().stem().string().starts_with("tinylamb_scalar_stage-");
    if (!scalar &&
        !file.path().stem().string().starts_with("tinylamb_group_agg-"))
      continue;
    EXPECT_GT(file.file_size(), 0U);
    for (const char* ext : {".pre.ll", ".ll"}) {
      std::ifstream input(prefix.string() + ext);
      ASSERT_TRUE(input) << prefix << ext;
      const std::string ir((std::istreambuf_iterator<char>(input)), {});
      EXPECT_NE(ir.find("target triple ="), std::string::npos);
      EXPECT_NE(ir.find(scalar ? "@tinylamb_scalar_stage("
                               : "@tinylamb_group_agg_exec("),
                std::string::npos);
      if (!scalar) EXPECT_NE(ir.find("i128"), std::string::npos);
    }
    (scalar ? stage : group) = true;
  }
  EXPECT_TRUE(stage);
  EXPECT_TRUE(group);
}

TEST(JitTest, QueryBindingsAreIndependentOfRowAndStaticOperands) {
  using enum LambScalar::Kind;
  using Scope = LambScalar::BindingScope;
  const LambScalar stage{{{kInput, 0}, {kNull}, {kCoalesce, 0, 1}}};
  auto probe = stage;
  probe.code.push_back(LambScalar::Inst::MakeDerived(
      LambScalar::DerivedKind::kInSetDesc, 0, 0, ValueType::kInt64));
  probe.code.emplace_back(kInSet, 2, 0);
  probe.SyncSlotCounts();

  ASSERT_TRUE(stage.Valid());
  EXPECT_EQ(stage.code[0].Binding(), Scope::kRow);
  EXPECT_EQ(stage.code[1].Binding(), Scope::kStatic);
  EXPECT_FALSE(stage.RequiredBindings().query);
  ASSERT_TRUE(probe.Valid());
  EXPECT_TRUE(probe.RequiredBindings().query);
  EXPECT_EQ(probe.code.back().Binding(), Scope::kQuery);
  probe.code.back().rhs = 1;
  EXPECT_FALSE(probe.Valid());
}

TEST(JitTest, ScalarMetadataTracksEnclosingRecoveryAndDemand) {
  using enum LambScalar::Kind;
  using MaskOp = LambScalar::MaskOp;
  using Inst = LambScalar::Inst;
  using Op = BinaryOperation;
  constexpr auto real = ValueType::kDouble;
  // IFERROR(IFERROR(a / b, 1 / 0), 7). The recovery expression's
  // literals are query-bound, but the mask on their use varies by row.
  const LambScalar nested{{{kInput, 0},
                           {kInput, 1},
                           {kBinary, 0, 1, Op::kDivide, real},
                           Inst::MakeMask(MaskOp::kOnError, 2),
                           {kFrameSlot, 0},
                           {kFrameSlot, 1},
                           {kBinary, 4, 5, Op::kDivide, real},
                           {kIfError, 2, 6, {}, real},
                           Inst::MakeMask(MaskOp::kOnError, 7),
                           {kFrameSlot, 2},
                           {kIfError, 7, 9, {}, real}},
                          {},
                          {0, 0, 0, 0, 4, 4, 4, 0, 0, 9, 0}};
  ASSERT_TRUE(nested.Valid());
  EXPECT_TRUE(nested.InvariantMask().empty());
  const auto meta = nested.Analyze();
  ASSERT_EQ(meta.size(), 11U);
  EXPECT_EQ(meta[0].mask_id, 0U);
  EXPECT_TRUE(meta[2].MayError());
  EXPECT_EQ(meta[4].mask_id, 4U);
  EXPECT_EQ(meta[4].value_scope, FreqScopeTag::kQuery);
  EXPECT_EQ(meta[4].safe_scope, FreqScopeTag::kRow);
  EXPECT_EQ(meta[6].mask_id, 4U);
  EXPECT_EQ(meta[6].value_scope, FreqScopeTag::kQuery);
  EXPECT_EQ(meta[6].safe_scope, FreqScopeTag::kRow);
  EXPECT_TRUE(meta[6].MayError());
  EXPECT_EQ(meta[9].mask_id, 9U);
  EXPECT_EQ(meta[9].safe_scope, FreqScopeTag::kRow);
  EXPECT_EQ(meta[10].mask_id, 0U);
  EXPECT_EQ(meta[10].value_scope, FreqScopeTag::kRow);
  EXPECT_EQ(meta[10].safe_scope, FreqScopeTag::kRow);
  for (const auto& m : meta) EXPECT_TRUE(m.IsLive());
  EXPECT_TRUE(LambScalar::MaskDominates(meta, 0, 4));
  EXPECT_TRUE(LambScalar::MaskDominates(meta, 4, 4));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 4, 0));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 4, 9));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 9, 4));

  const LambScalar eager{{{kFrameSlot, 0},
                          {kFrameSlot, 1},
                          {kBinary, 0, 1, Op::kAdd},
                          {kInput, 0},
                          {kBinary, 2, 3, Op::kMultiply}},
                         {2, 4}};
  ASSERT_TRUE(eager.Valid());
  EXPECT_TRUE(eager.ControlMeta().empty());
  EXPECT_EQ(eager.InvariantMask(), (std::vector<uint8_t>{1, 1, 1}));
  const auto scopes = eager.Analyze();
  EXPECT_EQ(scopes[2].value_scope, FreqScopeTag::kQuery);
  EXPECT_EQ(scopes[2].safe_scope, FreqScopeTag::kQuery);
  EXPECT_EQ(scopes[4].value_scope, FreqScopeTag::kRow);
  EXPECT_EQ(scopes[2].mask_id, 0U);
}

TEST(JitTest, QueryOnlyStagesUseTheLogicalRowDomain) {
  using enum LambScalar::Kind;
  const LambScalar add{{{kFrameSlot, 0},
                        {kFrameSlot, 1},
                        {kBinary, 0, 1, BinaryOperation::kAdd}}};
  auto filter = add;
  filter.code.back().op = BinaryOperation::kGreaterThan;
  ASSERT_TRUE(add.Valid());
  ASSERT_TRUE(filter.Valid());
  EXPECT_FALSE(add.RequiredBindings().row);
  EXPECT_TRUE(add.RequiredBindings().query);
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const LambScalar* programs[] = {&add};
  const auto kernel = JitInt64Kernels::CompileStage(programs, &filter);
  ASSERT_TRUE(kernel);
  const uint32_t selection[] = {7, 1, 7};
  int64_t args[] = {5, 2};
  int64_t out[3]{};
  uint64_t nulls[1]{};
  uint32_t logical[3]{};
  const LambScalar::Output outputs[] = {{nullptr, args, out, nulls}};

  EXPECT_EQ(kernel->RunStage(outputs, selection, 3, nullptr, nullptr, logical),
            UINT64_MAX);
  ASSERT_EQ(kernel->RunStage(outputs, selection, 3, nullptr, args, logical),
            3U);
  for (uint32_t i = 0; i < 3; ++i) {
    EXPECT_EQ(logical[i], i);
    EXPECT_EQ(out[i], 7);
    EXPECT_EQ((nulls[0] >> i) & 1U, 0U);
  }
  args[0] = 1;
  EXPECT_EQ(kernel->RunStage(outputs, selection, 3, nullptr, args, logical),
            0U);
  args[0] = 10;
  ASSERT_EQ(kernel->RunStage(outputs, selection, 1, nullptr, args, logical),
            1U);
  EXPECT_EQ(out[0], 12);
}

TEST(JitTest, SparseCheckedDefinitionsRetainAllFailureBits) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar map{
      {{kInput, 0},
       {kFrameSlot, 0},
       {kUnary, 1, 0, {}, ValueType::kInt64, UnaryOperation::kMinus},
       {kBinary, 0, 2, Op::kAdd},
       {kFrameSlot, 1},
       {kBinary, 2, 4, Op::kModulo},
       {kBinary, 5, 4, Op::kShiftRight},
       {kBinary, 6, 0, Op::kEquals}},
      {3, 7}};
  ASSERT_TRUE(map.Valid());
  ASSERT_EQ(map.InvariantMask(), (std::vector<uint8_t>{0, 1, 1, 0, 1, 1, 1}));
  if (!JitInt64Kernels::Available()) return;
  const auto kernel = JitInt64Kernels::CompileStage(map);
  ASSERT_TRUE(kernel);
  const int64_t data[] = {0, 1};
  const LambScalar::Input input{data, nullptr};
  int64_t literals[] = {INT64_MIN, 2};
  int64_t a[2]{}, b[2]{};
  uint64_t na[1]{}, nb[1]{};
  const LambScalar::Output outputs[] = {{&input, literals, a, na},
                                        {nullptr, nullptr, b, nb}};
  auto run = [&] {
    return kernel->RunStage(outputs, nullptr, 2, nullptr, nullptr, nullptr);
  };

  EXPECT_EQ(run(), UINT64_MAX);
  literals[0] = -5;
  literals[1] = 0;
  EXPECT_EQ(run(), UINT64_MAX);
  literals[1] = -1;
  EXPECT_EQ(run(), UINT64_MAX);
  literals[1] = 2;
  ASSERT_EQ(run(), 2U);
  EXPECT_EQ(a[0], 5);
  EXPECT_EQ(a[1], 6);
  EXPECT_EQ(b[0], 1);
  EXPECT_EQ(b[1], 0);
}

TEST(JitTest, CheckedInvariantOverflowRequiresAPassingRow) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar map{{{kFrameSlot, 0},
                        {kInput, 0},
                        {kFrameSlot, 1},
                        {kBinary, 0, 2, Op::kAdd},
                        {kFrameSlot, 2},
                        {kBinary, 3, 4, Op::kMultiply},
                        {kBinary, 5, 1, Op::kSubtract}},
                       {5, 6}};
  const LambScalar filter{
      {{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, Op::kGreaterThan}}};
  ASSERT_TRUE(map.Valid());
  ASSERT_EQ(map.InvariantMask(), (std::vector<uint8_t>{1, 0, 1, 1, 1, 1}));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto kernel = JitInt64Kernels::CompileStage(map, &filter);
  ASSERT_TRUE(kernel);
  int64_t literals[] = {INT64_MAX, 1, 0};
  const int64_t values[] = {1, 7};
  const LambScalar::Input inputs[] = {{values, nullptr}};
  int64_t cutoff = 9;
  int64_t a[2] = {-1, -1}, b[2] = {-1, -1};
  uint64_t na[1]{}, nb[1]{};
  const LambScalar::Output outputs[] = {{inputs, literals, a, na},
                                        {nullptr, nullptr, b, nb}};
  uint32_t logical[2]{};
  const uint32_t selected[] = {1, 1};

  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 2, inputs, &cutoff, logical),
            0U);
  EXPECT_EQ(a[0], -1);
  EXPECT_EQ(b[0], -1);
  cutoff = 0;
  // Under S6, UINT64_MAX discards all unpublished output scratch for replay
  // (expression/jit.hpp RunStage contract).
  EXPECT_EQ(kernel->RunStage(outputs, selected, 2, inputs, &cutoff, logical),
            UINT64_MAX);
  literals[0] = 4;
  literals[2] = 3;
  ASSERT_EQ(kernel->RunStage(outputs, selected, 2, inputs, &cutoff, logical),
            2U);
  EXPECT_EQ(a[1], 15);
  EXPECT_EQ(b[1], 8);
  literals[1] = 2;
  ASSERT_EQ(kernel->RunStage(outputs, nullptr, 2, inputs, &cutoff, logical),
            2U);
  EXPECT_EQ(a[0], 18);
  EXPECT_EQ(b[0], 17);
  EXPECT_EQ(b[1], 11);
}

TEST(JitTest, EveryDeclaredBuiltinSignatureFormsAStage) {
  using enum LambScalar::Kind;
  constexpr std::array types{ValueType::kInt64,   ValueType::kDouble,
                             ValueType::kVarChar, ValueType::kBytes,
                             ValueType::kDate,    ValueType::kTime,
                             ValueType::kNumeric};
  size_t functions = 0, signatures = 0;
  for (size_t i = 1; i < detail::kScalarFunctionIdTableSize; ++i) {
    const auto id = static_cast<ScalarFunctionId>(i);
    const auto before = signatures;
    auto check = [&](ValueType first, std::optional<ValueType> second = {},
                     std::optional<ValueType> third = {}) {
      const auto result = LambScalar::BuiltinResult(id, first, second, third);
      if (!result) return;
      SCOPED_TRACE(::testing::Message()
                   << ScalarFunctionName(id) << " " << ValueTypeToString(first)
                   << " " << (second ? ValueTypeToString(*second) : "-") << " "
                   << (third ? ValueTypeToString(*third) : "-"));
      LambScalar program;
      auto input = [&](ValueType type) {
        program.code.emplace_back(kInput,
                                  static_cast<uint32_t>(program.code.size()), 0,
                                  BinaryOperation{}, type);
      };
      input(first);
      if (second) input(*second);
      if (third) input(*third);
      if (third) program.extra_operands = {1, 2};
      program.code.emplace_back(kCallBuiltin, 0, (second && !third) ? 1 : 0,
                                BinaryOperation{}, *result, UnaryOperation{},
                                id,
                                third    ? 3
                                : second ? 2
                                         : 1);
      program.SyncSlotCounts();

      ASSERT_TRUE(program.Valid());
      if (JitInt64Kernels::Available())
        EXPECT_TRUE(JitInt64Kernels::CompileStage(program));
      ++signatures;
    };
    for (auto first : types) {
      check(first);
      for (auto second : types) {
        check(first, second);
        for (auto third : types) check(first, second, third);
      }
    }
    if (signatures != before) ++functions;
  }
  // Coverage floors from the W2.2 inventory. Aliases share a registry ID.
  EXPECT_GE(functions, 127U);
  EXPECT_GE(signatures, 325U);
}

TEST(JitTest, NumericArenaFailureCannotBeCaughtByIsError) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  LambScalar program{{{kInput, 0, 0, {}, ValueType::kNumeric}, {kIsError, 0}}};
  ASSERT_TRUE(program.Valid());
  ASSERT_TRUE(program.NeedsArena());
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coordinator.AcquireGrant(1));
  LambStageArena arena(&grant);
  const Value cell = Value::Numeric(Numeric128::FromInt64(123));
  uint64_t missing = 1;
  const LambScalar::Input input{&cell, &missing};
  int64_t bits{};
  uint64_t nulls{};
  auto run = [&] {
    return kernel->RunStage(&input, nullptr, nullptr, 1, &bits, &nulls, nullptr,
                            nullptr, nullptr, &arena);
  };

  EXPECT_EQ(run(), 1U);
  EXPECT_EQ(bits, 0);
  ASSERT_SUCCESS(arena.GetStatus());
  missing = 0;
  EXPECT_EQ(run(), UINT64_MAX);
  EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  arena.Reset();
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(JitTest, TypedNullRootsCannotHideUnreachableCheckedWork) {
  using enum LambScalar::Kind;
  LambScalar graph{{{kInput, 0},
                    {kBinary, 0, 0, BinaryOperation::kAdd},
                    {kNull, 0, 0, {}, ValueType::kDate}}};
  EXPECT_FALSE(graph.Valid());
  graph.outputs = {2, 2};
  EXPECT_FALSE(graph.Valid());
  graph.outputs = {1, 2};
  ASSERT_TRUE(graph.Valid());
  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(graph);
  ASSERT_TRUE(kernel);
  const int64_t input[] = {4, INT64_MAX};
  LambScalar::Input view{input, nullptr};
  int64_t values[2][2]{};
  uint64_t nulls[2][1]{};
  const LambScalar::Output outputs[] = {
      {&view, nullptr, values[0], nulls[0]},
      {nullptr, nullptr, values[1], nulls[1]}};

  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 0), 0U);
  ASSERT_EQ(kernel->RunStage(outputs, nullptr, 1), 1U);
  EXPECT_EQ(values[0][0], 8);
  EXPECT_TRUE((nulls[1][0] & 1U) != 0);
  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 2), UINT64_MAX);
}

TEST(JitTest, SharedSliceLiteralUsesCurrentFrameAndRetainsPublishedResults) {
  using enum LambScalar::Kind;
  LambScalar graph{{{kFrameSlot, 0, 0, {}, ValueType::kVarChar},
                    {kCallBuiltin,
                     0,
                     0,
                     {},
                     ValueType::kInt64,
                     {},
                     ScalarFunctionId::kLength,
                     1},
                    {kCallBuiltin,
                     0,
                     0,
                     {},
                     ValueType::kInt64,
                     {},
                     ScalarFunctionId::kByteLength,
                     1}}};
  graph.outputs = {0, 1, 2};
  ASSERT_TRUE(graph.Valid());
  EXPECT_TRUE(graph.NeedsArena());
  EXPECT_TRUE(graph.BorrowsOutput());
  EXPECT_TRUE(graph.MaterializeLiteral(0));
  graph.outputs = {1, 2};
  ASSERT_TRUE(graph.Valid());
  EXPECT_FALSE(graph.NeedsArena());
  EXPECT_FALSE(graph.BorrowsOutput());
  EXPECT_FALSE(graph.MaterializeLiteral(0));
  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(graph);
  ASSERT_TRUE(kernel);
  int64_t values[2]{};
  uint64_t nulls[2]{};
  int64_t frame[4]{};
  const LambScalar::Output outputs[] = {
      {nullptr, frame, &values[0], &nulls[0]},
      {nullptr, nullptr, &values[1], &nulls[1]}};

  for (int offset : {1, 2, 1}) {
    const std::string_view text = offset == 1 ? "é猫" : "abcd";
    frame[0] = offset;
    frame[offset] = static_cast<int64_t>(text.size());
    std::memcpy(frame + offset + 1, text.data(), text.size());

    ASSERT_EQ(kernel->RunStage(outputs, nullptr, 1), 1U);

    EXPECT_FALSE(nulls[0]);
    EXPECT_FALSE(nulls[1]);
    EXPECT_EQ(values[0], offset == 1 ? 2 : 4);
    EXPECT_EQ(values[1], static_cast<int64_t>(text.size()));
  }
}

TEST(JitTest, SharedBuiltinCacheDistinguishesZeroOperandFromAbsentArgument) {
  using enum LambScalar::Kind;
  LambScalar graph{{{kInput, 0},
                    {kInput, 1},
                    {kCallBuiltin,
                     1,
                     0,
                     {},
                     ValueType::kInt64,
                     {},
                     ScalarFunctionId::kGreatest,
                     1}}};
  graph.outputs = {0, 2};
  const int64_t first[] = {9, 2}, second[] = {4, 3};
  const uint64_t missing = 2;
  const LambScalar::Input inputs[] = {{first, &missing}, {second, nullptr}};
  int64_t values[2][2]{};
  uint64_t nulls[2][1]{};
  const LambScalar::Output outputs[] = {
      {inputs, nullptr, values[0], nulls[0]},
      {nullptr, nullptr, values[1], nulls[1]}};

  for (uint8_t arity : std::array<uint8_t, 3>{1, 2, 1}) {
    graph.code.back().arity = arity;
    ASSERT_TRUE(graph.Valid());
    if (!JitInt64Kernels::Available()) continue;
    const auto kernel = JitInt64Kernels::CompileStage(graph);
    ASSERT_TRUE(kernel);
    ASSERT_EQ(kernel->RunStage(outputs, nullptr, 2), 2U);

    EXPECT_EQ(values[1][0], arity == 1 ? 4 : 9);
    EXPECT_FALSE((nulls[1][0] & 1U) != 0);
    EXPECT_EQ(((nulls[1][0] >> 1U) & 1U) != 0, arity == 2);
    if (arity == 1) EXPECT_EQ(values[1][1], 3);
  }
}

TEST(JitTest, PassingRowsShareComparisonsButKeepOperandOrder) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar filter{
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, Op::kGreaterThan}}};
  auto project = filter;
  project.code.push_back({kBinary, 1, 0, Op::kGreaterThan});
  project.outputs = {3, 2};
  const LambScalar* programs[] = {&project};
  const size_t slots[] = {2, 3};
  const std::span<const size_t> columns[] = {slots, slots};
  const auto links = filter.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0], (std::vector<uint32_t>{1, 2, 3, 0}));
  if (!JitInt64Kernels::Available()) return;
  const auto kernel = JitInt64Kernels::CompileStage(programs, &filter, columns);
  ASSERT_TRUE(kernel);
  const int64_t a[] = {4, 8, 1}, b[] = {2, 3, 5};
  const uint64_t missing = 2;
  LambScalar::Input inputs[] = {{a, &missing}, {b, nullptr}};
  int64_t values[2][4]{};
  uint64_t nulls[2][1]{};
  const LambScalar::Output outputs[] = {
      {inputs, nullptr, values[0], nulls[0]},
      {nullptr, nullptr, values[1], nulls[1]}};
  const uint32_t selection[] = {2, 0, 1, 0};
  uint32_t rows[4]{};

  ASSERT_EQ(kernel->RunStage(outputs, selection, 4, inputs, nullptr, rows), 2U);

  EXPECT_EQ(rows[0], 1U);
  EXPECT_EQ(rows[1], 3U);
  for (size_t i : {0U, 1U}) {
    EXPECT_EQ(values[0][i], 0);
    EXPECT_EQ(values[1][i], 1);
    EXPECT_FALSE((nulls[0][0] >> i) & 1U);
    EXPECT_FALSE((nulls[1][0] >> i) & 1U);
  }
}

TEST(JitTest, PassingRowsLinkPhysicalDefinitionsAndRecheckBindings) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar filter{{{kInput, 0},
                           {kInput, 1},
                           {kBinary, 0, 1, Op::kMultiply},
                           {kFrameSlot, 0},
                           {kBinary, 2, 3, Op::kGreaterThan}}};
  const LambScalar project{{{kInput, 0},
                            {kBinary, 0, 0, Op::kMultiply},
                            {kFrameSlot, 0},
                            {kBinary, 1, 2, Op::kAdd}},
                           {1, 3}};
  const LambScalar* programs[] = {&project};
  const size_t predicate[] = {5, 5}, same[] = {5}, other[] = {8};
  const std::span<const size_t> columns[] = {predicate, same};
  const std::span<const size_t> separate[] = {predicate, other};
  const auto links = filter.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0], (std::vector<uint32_t>{1, 3, 0, 0}));
  const auto disjoint = filter.LinkPassingRows(programs, separate);
  ASSERT_TRUE(disjoint);
  EXPECT_EQ(disjoint->sources[0], (std::vector<uint32_t>{0, 0, 0, 0}));
  EXPECT_FALSE(filter.LinkPassingRows(programs, std::span(columns).first(1)));
  const std::span<const size_t> wrong[] = {same, same};
  EXPECT_FALSE(filter.LinkPassingRows(programs, wrong));
  if (!JitInt64Kernels::Available()) return;
  auto shared = JitInt64Kernels::CompileStage(programs, &filter, columns);
  auto independent = JitInt64Kernels::CompileStage(programs, &filter, separate);
  ASSERT_TRUE(shared);
  ASSERT_TRUE(independent);
  const int64_t data[] = {2, 3, INT64_MAX}, other_data[] = {INT64_MAX, 4, 1};
  const uint64_t missing = 4;
  LambScalar::Input inputs[] = {{data, &missing}, {data, &missing}};
  LambScalar::Input view = inputs[0];
  int64_t threshold = 5, add = 42;
  int64_t values[2][4]{};
  uint64_t nulls[2][1]{};
  const LambScalar::Output outputs[] = {
      {&view, &add, values[0], nulls[0]},
      {nullptr, nullptr, values[1], nulls[1]}};
  const uint32_t selection[] = {1, 0, 2, 1};
  uint32_t rows[4]{};
  auto run = [&](const auto& kernel) {
    return kernel->RunStage(outputs, selection, 4, inputs, &threshold, rows);
  };

  ASSERT_EQ(run(shared), 2U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(rows[1], 3U);
  EXPECT_EQ(values[0][0], 9);
  EXPECT_EQ(values[1][1], 51);
  view.nulls = nullptr;
  EXPECT_EQ(run(shared), UINT64_MAX);
  view = {other_data, &missing};
  EXPECT_EQ(run(shared), UINT64_MAX);
  ASSERT_EQ(run(independent), 2U);
  EXPECT_EQ(values[1][0], 58);
  inputs[1] = view;
  EXPECT_EQ(run(shared), UINT64_MAX);
  inputs[0] = inputs[1] = view = {data, &missing};
  add = -1;
  threshold = 3;
  ASSERT_EQ(run(shared), 3U);
  EXPECT_EQ(values[1][1], 3);
}

TEST(JitTest, RecoveredFilterErrorsCannotSupplyProjectionValues) {
  using enum LambScalar::Kind;
  const LambScalar project{
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kMinus}}};
  auto filter = project;
  filter.code.emplace_back(kIsError, 1);
  const LambScalar* programs[] = {&project};
  const size_t col[] = {7};
  const std::span<const size_t> columns[] = {col, col};
  const auto links = filter.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0], (std::vector<uint32_t>{1, 0}));
  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(programs, &filter, columns);
  ASSERT_TRUE(kernel);
  const int64_t input[] = {1, INT64_MIN};
  const LambScalar::Input view{input, nullptr};
  int64_t values[2]{};
  uint64_t nulls[1]{};
  uint32_t rows[2]{};

  EXPECT_EQ(kernel->RunStage(&view, nullptr, nullptr, 1, values, nulls, &view,
                             nullptr, rows),
            0U);
  EXPECT_EQ(kernel->RunStage(&view, nullptr, nullptr, 2, values, nulls, &view,
                             nullptr, rows),
            UINT64_MAX);
}

TEST(JitTest, SharedStageBindsOrderedRootsAndCachesTheirOrder) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  LambScalar graph{{{kInput, 0},
                    {kFrameSlot, 0},
                    {kBinary, 0, 1, Op::kAdd},
                    {kBinary, 2, 1, Op::kDivide, ValueType::kDouble}}};
  graph.outputs = {2, 3, 3};
  const auto filter = PredicateStage(Op::kGreaterThan);
  const auto first = JitInt64Kernels::CompileStage(graph, &filter);
  ASSERT_TRUE(first);
  graph.outputs = {3, 2, 3};
  const auto second = JitInt64Kernels::CompileStage(graph, &filter);
  ASSERT_TRUE(second);
  const LambScalar* mixed[] = {&graph, &filter};
  EXPECT_FALSE(JitInt64Kernels::CompileStage(mixed));
  EXPECT_FALSE(JitInt64Kernels::CompileSelection(graph));

  const int64_t data[] = {INT64_MAX, 5, 9};
  int64_t flags[] = {0, 1, 1};
  const uint64_t missing = 1ULL << 2;
  const LambScalar::Input input{data, &missing}, guard{flags, nullptr};
  int64_t literal = 2;
  const int64_t zero = 0;
  const uint32_t selected[] = {0, 1, 2, 1};
  uint32_t rows[4]{};
  int64_t output[3][4]{};
  uint64_t nulls[3][1]{};
  LambScalar::Output descriptors[] = {{&input, &literal, output[0], nulls[0]},
                                      {nullptr, nullptr, output[1], nulls[1]},
                                      {nullptr, nullptr, output[2], nulls[2]}};
  auto run = [&](const auto& kernel) {
    return kernel->RunStage(descriptors, selected, 4, &guard, &zero, rows);
  };

  for (size_t k : {0U, 1U}) {
    ASSERT_EQ(run(k ? second : first), 3U);
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(rows[i], i + 1);
      for (const auto& bitmap : nulls)
        EXPECT_EQ(((bitmap[0] >> i) & 1U) != 0, i == 1);
      if (i != 1) {
        EXPECT_EQ(output[k][i], 7);
        EXPECT_EQ(std::bit_cast<double>(output[1 - k][i]), 3.5);
        EXPECT_EQ(output[2][i], output[1 - k][i]);
      }
    }
  }
  literal = 4;
  ASSERT_EQ(run(first), 3U);
  EXPECT_EQ(output[0][0], 9);
  EXPECT_EQ(std::bit_cast<double>(output[1][0]), 2.25);
  literal = 0;
  // Under S6, UINT64_MAX discards all unpublished output scratch for replay.
  EXPECT_EQ(run(first), UINT64_MAX);
  literal = 2;
  flags[0] = 1;
  EXPECT_EQ(run(first), UINT64_MAX);
  flags[0] = 0;
  descriptors[2].nulls = nullptr;
  EXPECT_EQ(run(first), UINT64_MAX);
  EXPECT_EQ(first->RunStage(std::span(descriptors).first(2), selected, 4,
                            &guard, &zero, rows),
            UINT64_MAX);
}

TEST(JitTest, RejectsMissingBindingsBeforeEnteringFusedStage) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar stage{{{kInput, 0}, {kNull}, {kCoalesce, 0, 1}}};
  const auto add = PredicateStage(BinaryOperation::kAdd);
  const auto filter = PredicateStage(BinaryOperation::kGreaterThan);
  const LambScalar* programs[] = {&stage, &add};
  const auto kernel = JitInt64Kernels::CompileStage(programs, &filter);
  ASSERT_TRUE(kernel);
  const int64_t x = 3, zero = 0, one = 1;
  const LambScalar::Input input{&x, nullptr};
  int64_t a = -1, b = -1;
  uint64_t na{}, nb{};
  uint32_t row{};
  LambScalar::Output outputs[] = {{&input, nullptr, &a, &na},
                                  {&input, nullptr, &b, &nb}};

  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 0), 0U);
  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 1, &input, &zero, &row),
            UINT64_MAX);
  EXPECT_EQ(a, -1);
  outputs[1].literals = &one;
  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 1, &input, nullptr, &row),
            UINT64_MAX);
  EXPECT_EQ(kernel->RunStage(outputs, nullptr, 1, nullptr, &zero, &row),
            UINT64_MAX);
  ASSERT_EQ(kernel->RunStage(outputs, nullptr, 1, &input, &zero, &row), 1U);
  EXPECT_EQ(a, 3);
  EXPECT_EQ(b, 4);
}

TEST(JitTest, UnaryStageRejectsMalformedInstructions) {
  using enum LambScalar::Kind;
  using U = UnaryOperation;
  using ValueType::kInt64;
  const LambScalar stage{{{kInput, 0}, {kUnary, 0, 0, {}, kInt64, U::kMinus}}};
  ASSERT_TRUE(stage.Valid());
  for (const auto& inst : std::array<LambScalar::Inst, 5>{
           {{kUnary, 1, 0, {}, kInt64, U::kMinus},
            {kUnary, 0, 1, {}, kInt64, U::kMinus},
            {kUnary, 0, 0, BinaryOperation::kMultiply, kInt64, U::kMinus},
            {kUnary, 0, 0, {}, ValueType::kDouble, U::kMinus},
            {kUnary, 0, 0, {}, kInt64, static_cast<U>(255)}}}) {
    auto invalid = stage;
    invalid.code.back() = inst;

    EXPECT_FALSE(invalid.Valid());
    EXPECT_FALSE(JitInt64Kernels::CompileStage(invalid));
  }
}

TEST(JitTest, UnaryStageCacheDistinguishesOperationsWithSameShape) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using U = UnaryOperation;
  using ValueType::kInt64;
  LambScalar stage{{{kInput, 0}, {kUnary, 0, 0, {}, kInt64, U::kMinus}}};
  auto minus = JitInt64Kernels::CompileStage(stage);
  stage.code.back().unary = U::kBitwiseNot;
  auto invert = JitInt64Kernels::CompileStage(stage);
  ASSERT_TRUE(minus && invert);
  const int64_t x = 7;
  const LambScalar::Input column{&x, nullptr};
  int64_t out{};
  uint64_t missing{};

  ASSERT_EQ(invert->RunStage(&column, nullptr, nullptr, 1, &out, &missing), 1U);
  EXPECT_EQ(out, -8);
  ASSERT_EQ(minus->RunStage(&column, nullptr, nullptr, 1, &out, &missing), 1U);
  EXPECT_EQ(out, -7);
}

TEST(JitTest, StrictLogicalInputsRejectOnlyActiveInvalidWords) {
  using enum LambScalar::Kind;
  for (auto op : {BinaryOperation::kAnd, BinaryOperation::kOr}) {
    const LambScalar program{{{kInput, 0},
                              {kCheckBool, 0, 0, op},
                              {kInput, 1},
                              {kCheckBool, 2, 0, op},
                              {kBinary, 1, 3, op}}};
    ASSERT_TRUE(program.Valid());
    auto malformed = program;
    malformed.code[3].op = BinaryOperation::kAdd;
    EXPECT_FALSE(malformed.Valid());
    malformed = program;
    malformed.code[3].lhs = 0;
    EXPECT_TRUE(malformed.Valid());
    malformed.code[3].lhs = 1;
    EXPECT_FALSE(malformed.Valid());
    malformed.code[3].lhs = 3;
    EXPECT_FALSE(malformed.Valid());
    if (!JitInt64Kernels::Available()) continue;
    auto stage = JitInt64Kernels::CompileStage(program);
    ASSERT_TRUE(stage);
    const int64_t stop = op == BinaryOperation::kOr;
    const int64_t lhs[] = {stop, 1 - stop, 0, -1, 0};
    const int64_t rhs[] = {2, 2, 2, stop, 1 - stop};
    const uint64_t missing = (1ULL << 2) | (1ULL << 4);
    const LambScalar::Input inputs[] = {{lhs, &missing}, {rhs, nullptr}};
    int64_t result[2]{};
    uint64_t nulls[1]{};
    const uint32_t order[] = {0, 4};

    ASSERT_EQ(stage->RunStage(inputs, nullptr, order, 2, result, nulls), 2U);
    EXPECT_EQ(result[0], stop);
    EXPECT_EQ(nulls[0] & 1U, 0U);
    EXPECT_NE((nulls[0] >> 1U) & 1U, 0U);
    for (uint32_t row : {1U, 2U, 3U})
      EXPECT_EQ(stage->RunStage(inputs, nullptr, &row, 1, result, nulls),
                UINT64_MAX);
  }
}

TEST(JitTest, UnaryStageMasksOnlySkippedCaseAndBooleanBranches) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using U = UnaryOperation;
  using ValueType::kInt64;
  const LambScalar branch{{{kInput, 0},
                           {kUnary, 0, 0, {}, kInt64, U::kIsTrue},
                           {kInput, 1},
                           {kUnary, 2, 0, {}, kInt64, U::kMinus},
                           {kFrameSlot, 0},
                           {kSelect, 1, 0}},
                          {},
                          {},
                          {3, 4}};
  const LambScalar conjunction{{{kInput, 0},
                                {kUnary, 0, 0, {}, kInt64, U::kNot},
                                {kInput, 1},
                                {kUnary, 2, 0, {}, kInt64, U::kNot},
                                {kBinary, 1, 3, BinaryOperation::kAnd}}};
  auto project = JitInt64Kernels::CompileStage(branch);
  auto select = JitInt64Kernels::CompileSelection(conjunction);
  ASSERT_TRUE(project && select);
  const int64_t guard[] = {0, 1, 1, 0}, x[] = {INT64_MIN, 2, INT64_MIN, 0};
  const int64_t fallback = 42;
  uint64_t nulls = 0;
  const LambScalar::Input inputs[] = {{guard, &nulls}, {x, nullptr}};
  int64_t out[3]{};
  uint64_t missing[1]{};
  const uint32_t order[] = {1, 3, 0};
  uint32_t logical[3]{};

  ASSERT_EQ(project->RunStage(inputs, &fallback, nullptr, 2, out, missing), 2U);
  EXPECT_EQ(out[0], 42);
  EXPECT_EQ(out[1], -2);
  EXPECT_EQ(project->RunStage(inputs, &fallback, nullptr, 3, out, missing),
            UINT64_MAX);
  ASSERT_EQ(select->RunSelection(inputs, nullptr, order, 2, logical), 1U);
  EXPECT_EQ(logical[0], 1U);
  EXPECT_EQ(select->RunSelection(inputs, nullptr, order, 3, logical),
            UINT64_MAX);

  // NULL takes ELSE but cannot skip the right operand of AND.
  nulls = (1U << 1) | (1U << 2);
  ASSERT_EQ(project->RunStage(inputs, &fallback, nullptr, 3, out, missing), 3U);
  EXPECT_EQ(out[2], 42);
  EXPECT_EQ(select->RunSelection(inputs, nullptr, order, 1, logical),
            UINT64_MAX);
}

TEST(JitTest, MultiOutputStageCompactsMixedTypesAndRejectsPartialResults) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const auto filter = PredicateStage(Op::kGreaterThan);
  const auto affine = AffineStage();
  const LambScalar divide{{{kInput, 0},
                           {kInput, 1},
                           {kBinary, 0, 1, Op::kDivide, ValueType::kDouble}}};
  const LambScalar* programs[] = {&affine, &divide};
  auto kernel = JitInt64Kernels::CompileStage(programs, &filter);
  ASSERT_TRUE(kernel);
  int64_t guards[] = {1, -1, 1, 1, 1};
  const int64_t numbers[] = {7, 8, 12, 9, 10};
  const int64_t divisors[] = {2, 0, 3, 0, 0};
  const uint64_t guard_null = 1ULL << 3, numerator_null = 1ULL << 4;
  const int64_t params[] = {2, 1}, zero = 0;
  const LambScalar::Input guard{guards, &guard_null}, number{numbers, nullptr};
  const LambScalar::Input div_inputs[] = {{numbers, &numerator_null},
                                          {divisors, nullptr}};
  const uint32_t selection[] = {2, 3, 0, 1, 4, 2};
  uint32_t rows[6]{};
  int64_t integers[6]{}, bits[6]{};
  uint64_t int_nulls[1]{}, div_nulls[1]{};
  const LambScalar::Output outputs[] = {{&number, params, integers, int_nulls},
                                        {div_inputs, nullptr, bits, div_nulls}};
  auto run = [&] {
    return kernel->RunStage(outputs, selection, 6, &guard, &zero, rows);
  };

  ASSERT_EQ(run(), 4U);
  for (size_t i = 0; i < 4; ++i) {
    EXPECT_EQ(rows[i], (std::array{0U, 2U, 4U, 5U})[i]);
    EXPECT_EQ(integers[i], (std::array{25, 15, 21, 25})[i]);
    EXPECT_EQ((int_nulls[0] >> i) & 1U, 0U);
    EXPECT_EQ(((div_nulls[0] >> i) & 1U) != 0, i == 2);
    if (i != 2) {
      EXPECT_EQ(std::bit_cast<double>(bits[i]), i == 1 ? 3.5 : 4.0);
    }
  }

  // Failure in the second projection invalidates the whole batch.
  guards[1] = 1;
  EXPECT_EQ(run(), UINT64_MAX);
  guards[1] = -1;
  EXPECT_EQ(run(), 4U);
  EXPECT_EQ(kernel->RunStage(outputs, selection, 6, &guard, &zero), UINT64_MAX);
  EXPECT_EQ(kernel->RunStage(&number, params, selection, 6, integers, int_nulls,
                             &guard, &zero, rows),
            UINT64_MAX);
}

TEST(JitTest, MultiOutputStageCacheSeparatesShapeAndRebindsEachColumn) {
  using Op = BinaryOperation;
  const auto add = PredicateStage(Op::kAdd),
             sub = PredicateStage(Op::kSubtract);
  const LambScalar invalid{};
  const LambScalar* bad[] = {&add, &invalid};
  EXPECT_FALSE(JitInt64Kernels::CompileStage(bad));
  bad[1] = nullptr;
  EXPECT_FALSE(JitInt64Kernels::CompileStage(bad));
  EXPECT_FALSE(
      JitInt64Kernels::CompileStage(std::span<const LambScalar* const>{}));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const int64_t x = 10, a = 2, b = 3;
  const LambScalar::Input input{&x, nullptr};
  int64_t first{}, second{};
  uint64_t n1{}, n2{};
  LambScalar::Output outputs[] = {{&input, &a, &first, &n1},
                                  {&input, &b, &second, &n2}};
  const LambScalar* programs[] = {&add, &sub};
  auto kernel = JitInt64Kernels::CompileStage(programs);
  auto single = JitInt64Kernels::CompileStage(add);
  std::swap(programs[0], programs[1]);
  auto reverse = JitInt64Kernels::CompileStage(programs);
  ASSERT_TRUE(kernel && single && reverse);

  EXPECT_EQ(single->RunStage(outputs, nullptr, 1), UINT64_MAX);
  ASSERT_EQ(kernel->RunStage(outputs, nullptr, 1), 1U);
  EXPECT_EQ(first, 12);
  EXPECT_EQ(second, 7);
  ASSERT_EQ(reverse->RunStage(outputs, nullptr, 1), 1U);
  EXPECT_EQ(first, 8);
  EXPECT_EQ(second, 13);
  std::swap(outputs[0].literals, outputs[1].literals);
  ASSERT_EQ(kernel->RunStage(outputs, nullptr, 1), 1U);
  EXPECT_EQ(first, 13);
  EXPECT_EQ(second, 8);
}

TEST(JitTest, ConditionalAndCoalesceStagesMatchLazyAstBranches) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("x", ValueType::kInt64)});
  const auto condition = BinaryExpressionExp(
      ColumnValueExp("p"), Op::kGreaterThan, ConstantValueExp(Value(0)));
  const auto missing = ConstantValueExp(Value()), v = ColumnValueExp("v");
  const auto inc = BinaryExpressionExp(ColumnValueExp("x"), Op::kAdd,
                                       ConstantValueExp(Value(1)));
  const auto first = FunctionCallExp(
      "coalesce", {CaseExpressionExp({{condition, missing}}, v), inc});
  const auto second = FunctionCallExp(
      "ifnull", {FunctionCallExp("if", {condition, missing, v}), inc});
  LambScalar program{{{kInput, 0},
                      {kFrameSlot, 0},
                      {kBinary, 0, 1, Op::kGreaterThan},
                      {kNull, 0},
                      {kInput, 1},
                      {kSelect, 2, 0},
                      {kInput, 2},
                      {kFrameSlot, 1},
                      {kBinary, 6, 7, Op::kAdd},
                      {kCoalesce, 5, 8}},
                     {},
                     {},
                     {3, 4}};
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  const int64_t p[] = {1, 0, 1, 0, 1, 0}, value[] = {1, 2, 3, 4, 5, 6},
                x[] = {5, INT64_MAX, INT64_MAX, 8, INT64_MAX, INT64_MAX};
  const uint64_t null_p = 4, null_v = 40;
  const LambScalar::Input inputs[] = {
      {p, &null_p}, {value, &null_v}, {x, nullptr}};
  const int64_t literals[] = {0, 1};
  const uint32_t order[] = {2, 0, 3, 1, 0, 4, 5};
  int64_t output[std::size(order)]{};
  uint64_t nulls[1]{};

  ASSERT_EQ(kernel->RunStage(inputs, literals, order, 5, output, nulls), 5U);
  for (uint32_t lane = 0; lane < std::size(order); ++lane) {
    SCOPED_TRACE(lane);
    const auto i = order[lane];
    const Row row({i == 2 ? Value() : Value(p[i]),
                   i == 3 || i == 5 ? Value() : Value(value[i]), Value(x[i])});
    for (const auto& ast : {first, second}) {
      auto expected = ast->TryEvaluate(row, schema);
      if (lane < 5) {
        ASSERT_TRUE(expected.HasValue());
        EXPECT_EQ((nulls[0] >> lane) & 1U, 0U);
        EXPECT_EQ(Value(output[lane]), expected.Value());
      } else {
        ASSERT_FALSE(expected.HasValue());
        EXPECT_EQ(kernel->RunStage(inputs, literals, &i, 1, output, nulls),
                  UINT64_MAX);
      }
    }
  }
}

TEST(JitTest, DoubleSelectMasksOnlyUnchosenErrorsAndPreservesBits) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  constexpr auto dbl = ValueType::kDouble;
  // IF(p > 0, IFNULL(1 / x, y), NULL) with a typed NULL else arm.
  LambScalar program{{{kInput, 0},
                      {kFrameSlot, 0},
                      {kBinary, 0, 1, Op::kGreaterThan},
                      {kFrameSlot, 1},
                      {kInput, 1},
                      {kBinary, 3, 4, Op::kDivide, dbl},
                      {kInput, 2, 0, {}, dbl},
                      {kCoalesce, 5, 6, {}, dbl},
                      {kNull, 0, 0, {}, dbl},
                      {kSelect, 2, 0, {}, dbl}},
                     {},
                     {},
                     {7, 8}};
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  const int64_t p[] = {0, 1, 1, 1, 1}, x[] = {0, 0, 0, 2, 0};
  const double y[] = {1., 1., -0., 3., 5.};
  const uint64_t null_p = 2, null_x = 4;
  const LambScalar::Input inputs[] = {{p, &null_p}, {x, &null_x}, {y, nullptr}};
  const int64_t literals[] = {0, 1};
  int64_t output[5]{};
  uint64_t nulls[1]{};

  ASSERT_EQ(kernel->RunStage(inputs, literals, nullptr, 4, output, nulls), 4U);
  EXPECT_EQ(nulls[0] & 0xFU, 0b0011U);
  EXPECT_EQ(output[2], std::bit_cast<int64_t>(-0.));
  EXPECT_EQ(output[3], std::bit_cast<int64_t>(0.5));
  EXPECT_EQ(kernel->RunStage(inputs, literals, nullptr, 5, output, nulls),
            UINT64_MAX);
}

TEST(JitTest, NumericCastChecksOperandTypeAndSeparatesSafeCacheEntries) {
  using enum LambScalar::Kind;
  using ValueType::kDouble;
  const LambScalar strict{{{kInput, 0, 0, {}, kDouble}, {kCast, 0}}};
  auto safe = strict;
  safe.code.back().kind = kSafeCast;
  ASSERT_TRUE(strict.Valid());
  ASSERT_TRUE(safe.Valid());
  for (auto inst :
       {LambScalar::Inst{kCast, 1}, LambScalar::Inst{kSafeCast, 0, 1},
        LambScalar::Inst{kCast, 0, 0, {}, kDouble},
        LambScalar::Inst{kCast, 0, 0, {}, ValueType::kDate},
        LambScalar::Inst{kSafeCast, 0, 0, BinaryOperation::kSubtract}}) {
    auto invalid = strict;
    invalid.code.back() = inst;
    EXPECT_FALSE(invalid.Valid());
  }
  const LambScalar predicate{
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kIsNull},
       {kCast, 1, 0, {}, kDouble}}};
  EXPECT_TRUE(predicate.Valid());
  auto invalid = predicate;
  invalid.code.back().type = ValueType::kDate;
  EXPECT_FALSE(invalid.Valid());
  invalid.code.back() = {kPromoteNumeric, 1, 0, {}, ValueType::kNumeric};
  EXPECT_FALSE(invalid.Valid());
  invalid.code.back() = {kCast, 0};
  EXPECT_FALSE(invalid.Valid());
  if (!JitInt64Kernels::Available()) return;
  auto cast = JitInt64Kernels::CompileStage(strict);
  auto try_cast = JitInt64Kernels::CompileStage(safe);
  ASSERT_TRUE(cast && try_cast);
  const double values[] = {1.5, -1.5, 0x1p63, -0x1p63, 0x1p63};
  const uint64_t missing = 4;
  const LambScalar::Input input{values, &missing};
  const uint32_t order[] = {3, 2, 1, 0, 4};
  int64_t out[5]{};
  uint64_t nulls[1]{};

  ASSERT_EQ(cast->RunStage(&input, nullptr, order, 4, out, nulls), 4U);
  EXPECT_EQ(out[0], INT64_MIN);
  EXPECT_EQ((nulls[0] >> 1U) & 1U, 1U);
  EXPECT_EQ(out[2], -2);
  EXPECT_EQ(out[3], 2);
  EXPECT_EQ(cast->RunStage(&input, nullptr, order, 5, out, nulls), UINT64_MAX);
  ASSERT_EQ(try_cast->RunStage(&input, nullptr, order, 5, out, nulls), 5U);
  EXPECT_EQ((nulls[0] >> 4U) & 1U, 1U);
}

TEST(JitTest, MixedBranchPromotesCheckedIntegersOnlyAtTheJoin) {
  using enum LambScalar::Kind;
  using ValueType::kDouble;
  using ValueType::kInt64;
  // IFERROR(x + 1, -0.0) must detect overflow and round only the sum.
  LambScalar program{{{kInput, 0},
                      {kFrameSlot, 0},
                      {kBinary, 0, 1, BinaryOperation::kAdd},
                      {kFrameSlot, 1, 0, {}, kDouble},
                      {kIfError, 2, 3, {}, kDouble}}};
  ASSERT_TRUE(program.Valid());
  auto invalid = program;
  invalid.code.back().type = kInt64;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.code[3].type = kInt64;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.code[2].op = BinaryOperation::kEquals;
  EXPECT_FALSE(invalid.Valid());
  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  constexpr int64_t large = (int64_t{1} << 53) + 1;
  const int64_t x[] = {large, INT64_MAX, -3, 0};
  const uint64_t missing = 8;
  const LambScalar::Input input{x, &missing};
  const int64_t literals[] = {1, std::bit_cast<int64_t>(-0.0)};
  int64_t out[4]{};
  uint64_t nulls[1]{};

  ASSERT_EQ(kernel->RunStage(&input, literals, nullptr, 4, out, nulls), 4U);

  EXPECT_EQ(out[0], std::bit_cast<int64_t>(static_cast<double>(large + 1)));
  EXPECT_EQ(out[1], literals[1]);
  EXPECT_EQ(out[2], std::bit_cast<int64_t>(-2.0));
  EXPECT_EQ(nulls[0] & 0b0111U, 0U);
  EXPECT_EQ((nulls[0] >> 3U) & 1U, 1U);
}

TEST(JitTest, SelectStageChecksPredicateAndKeysNullSeparatelyFromLiteral) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  // The two programs differ only in the opcode of instruction 5.
  LambScalar program{{{kInput, 0},
                      {kInput, 1},
                      {kBinary, 0, 1, Op::kAdd},
                      {kInput, 2},
                      {kBinary, 2, 3, Op::kGreaterThan},
                      {kNull, 0},
                      {kInput, 3},
                      {kSelect, 4, 0}},
                     {},
                     {},
                     {5, 6}};
  const int64_t x[] = {1, INT64_MAX}, y[] = {1, 1};
  const LambScalar::Input inputs[] = {
      {x, nullptr}, {y, nullptr}, {y, nullptr}, {x, nullptr}};
  const int64_t literal = 7;
  int64_t out[2]{};
  uint64_t nulls[1]{};
  program.num_frame_slots = 1;
  for (auto kind : {kNull, kFrameSlot}) {
    program.code[5].kind = kind;
    auto kernel = JitInt64Kernels::CompileStage(program);
    ASSERT_TRUE(kernel);
    const auto* literals = kind == kNull ? nullptr : &literal;

    ASSERT_EQ(kernel->RunStage(inputs, literals, nullptr, 1, out, nulls), 1U);
    EXPECT_EQ((nulls[0] & 1U) != 0, kind == kNull);
    if (kind == kFrameSlot) {
      EXPECT_EQ(out[0], literal);
    }
    EXPECT_EQ(kernel->RunStage(inputs, literals, nullptr, 2, out, nulls),
              UINT64_MAX);
  }
}

TEST(JitTest, LogicalStagesMatchThreeValuedTruthTablesAndSelectionOrder) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const int64_t x[] = {0, 0, 0, 1, 1, 1, 1, 1, 1};
  const int64_t y[] = {0, 1, 1, 0, 1, 1, 0, 1, 1};
  const uint64_t null_x = 0b111000000, null_y = 0b100100100;
  const LambScalar::Input inputs[] = {{x, &null_x}, {y, &null_y}};
  const int64_t literals[] = {0, 0};
  const uint32_t order[] = {8, 2, 4, 3, 7, 6, 5, 1, 0, 4};
  constexpr auto count = std::size(order);
  int64_t values[count]{};
  uint64_t missing[1]{};
  uint32_t rows[count]{};
  for (auto op : {Op::kAnd, Op::kOr}) {
    LambScalar predicate{{{kInput, 0},
                          {kFrameSlot, 0},
                          {kBinary, 0, 1, Op::kGreaterThan},
                          {kInput, 1},
                          {kFrameSlot, 1},
                          {kBinary, 3, 4, Op::kGreaterThan},
                          {kBinary, 2, 5, op}}};
    auto project = JitInt64Kernels::CompileStage(predicate);
    auto select = JitInt64Kernels::CompileSelection(predicate);
    ASSERT_TRUE(project);
    ASSERT_TRUE(select);

    ASSERT_EQ(
        project->RunStage(inputs, literals, order, count, values, missing),
        count);
    std::vector<uint32_t> expected;
    for (uint32_t lane = 0; lane < count; ++lane) {
      const auto physical = order[lane];
      auto result =
          TryEvaluateBinary(op, physical >= 6 ? Value() : Value(x[physical]),
                            physical % 3 == 2 ? Value() : Value(y[physical]));
      ASSERT_TRUE(result.HasValue());
      const bool is_null = ((missing[0] >> lane) & 1U) != 0;
      ASSERT_EQ(is_null, result.Value().IsNull());
      if (is_null) continue;
      EXPECT_EQ(values[lane], result.Value().Truthy());
      if (result.Value().Truthy()) expected.push_back(lane);
    }
    ASSERT_EQ(select->RunSelection(inputs, literals, order, count, rows),
              expected.size());
    EXPECT_TRUE(std::equal(expected.begin(), expected.end(), rows));
  }
}

TEST(JitTest, LogicalStageMasksOnlyInactiveRightSubtreeErrors) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("z", ValueType::kInt64)});
  auto positive = [](Expression expr) {
    return BinaryExpressionExp(std::move(expr), Op::kGreaterThan,
                               ConstantValueExp(Value(0)));
  };
  const int64_t x[] = {0, 0, 0, 1, 1, 1, 0, 0, 0};
  const int64_t y[] = {0, 1, 0, 0, 1, 0, 0, 1, 0};
  const int64_t z[] = {0, 0, 0, 0, 0, 0, 0, 0, 0};
  const uint64_t null_x = 0b111000000, null_y = 0b100100100;
  const LambScalar::Input inputs[] = {{x, &null_x}, {y, &null_y}, {z, nullptr}};
  const int64_t literals[] = {0, 0, 1, 0}, affine[] = {1, 0};
  for (auto outer : {Op::kAnd, Op::kOr}) {
    const auto inner = outer == Op::kAnd ? Op::kOr : Op::kAnd;
    // x > 0 AND (y > 0 OR 1 / z > 0), and its OR/AND counterpart.
    const auto ast = BinaryExpressionExp(
        positive(ColumnValueExp("x")), outer,
        BinaryExpressionExp(
            positive(ColumnValueExp("y")), inner,
            positive(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                         Op::kDivide, ColumnValueExp("z")))));
    LambScalar predicate{{{kInput, 0},
                          {kFrameSlot, 0},
                          {kBinary, 0, 1, Op::kGreaterThan},
                          {kInput, 1},
                          {kFrameSlot, 1},
                          {kBinary, 3, 4, Op::kGreaterThan},
                          {kFrameSlot, 2},
                          {kInput, 2},
                          {kBinary, 6, 7, Op::kDivide, ValueType::kDouble},
                          {kFrameSlot, 3},
                          {kBinary, 8, 9, Op::kGreaterThan},
                          {kBinary, 5, 10, inner},
                          {kBinary, 2, 11, outer}}};
    auto project = JitInt64Kernels::CompileStage(predicate);
    auto select = JitInt64Kernels::CompileSelection(predicate);
    auto fused = JitInt64Kernels::CompileStage(AffineStage(), &predicate);
    ASSERT_TRUE(project);
    ASSERT_TRUE(select);
    ASSERT_TRUE(fused);

    for (uint32_t i = 0; i < std::size(x); ++i) {
      SCOPED_TRACE(i);
      int64_t out = 0;
      uint64_t missing = 99;
      uint32_t row = 99;
      const auto result = ast->TryEvaluate(
          Row({i >= 6 ? Value() : Value(x[i]),
               i % 3 == 2 ? Value() : Value(y[i]), Value(z[i])}),
          schema);
      const auto n = project->RunStage(inputs, literals, &i, 1, &out, &missing);

      ASSERT_EQ(n, result.HasValue() ? 1U : UINT64_MAX);
      if (result.HasValue()) {
        ASSERT_EQ((missing & 1U) != 0, result.Value().IsNull());
        if ((missing & 1U) == 0) {
          EXPECT_EQ(out, result.Value().Truthy());
        }
      }
      const auto expected =
          result.HasValue()
              ? uint64_t{!result.Value().IsNull() && result.Value().Truthy()}
              : UINT64_MAX;
      EXPECT_EQ(select->RunSelection(inputs, literals, &i, 1, &row), expected);
      EXPECT_EQ(fused->RunStage(inputs, affine, &i, 1, &out, &missing, inputs,
                                literals, &row),
                expected);
    }
  }
}

TEST(JitTest, LogicalStageNeverMasksAnOverflowInTheLeftOperand) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const int64_t max = INT64_MAX;
  const LambScalar::Input inputs[] = {{&max, nullptr}, {&max, nullptr}};
  for (auto op : {Op::kAnd, Op::kOr}) {
    const int64_t literals[] = {1, 0, op == Op::kAnd ? INT64_MAX : 0};
    LambScalar test{{{kInput, 0},
                     {kFrameSlot, 0},
                     {kBinary, 0, 1, Op::kAdd},
                     {kFrameSlot, 1},
                     {kBinary, 2, 3, Op::kGreaterThan},
                     {kInput, 1},
                     {kFrameSlot, 2},
                     {kBinary, 5, 6, Op::kGreaterThan},
                     {kBinary, 4, 7, op}}};
    auto kernel = JitInt64Kernels::CompileSelection(test);
    ASSERT_TRUE(kernel);
    uint32_t row = 0;

    EXPECT_EQ(kernel->RunSelection(inputs, literals, nullptr, 1, &row),
              UINT64_MAX);
  }
}

TEST(JitTest, LogicalStageRequiresIndependentContiguousOperands) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  LambScalar program{{{kInput, 0},
                      {kFrameSlot, 0},
                      {kBinary, 0, 1, Op::kEquals},
                      {kInput, 1},
                      {kFrameSlot, 1},
                      {kBinary, 3, 4, Op::kLessThan},
                      {kBinary, 2, 5, Op::kOr}}};
  ASSERT_TRUE(program.Valid());
  ASSERT_TRUE(program.HasShortCircuit());

  for (auto ok : {0U, 1U, 4U}) {
    auto shared = program;
    shared.code[5].lhs = ok;
    EXPECT_TRUE(shared.Valid());
  }
  for (auto bad : {2U, 5U}) {
    auto shared = program;
    shared.code[5].lhs = bad;
    EXPECT_FALSE(shared.Valid());
  }
  program.code.back().rhs = 2;
  EXPECT_TRUE(program.Valid());
  program.code[5].op = Op::kAdd;
  EXPECT_FALSE(program.Valid());
  program.code.back().rhs = 5;
  program.code[5].op = Op::kMultiply;
  EXPECT_FALSE(program.Valid());
}

TEST(JitTest, DateBranchesRequireMatchingTypes) {
  using enum LambScalar::Kind;
  using ValueType::kDate, ValueType::kDouble, ValueType::kInt64;
  using Op = BinaryOperation;
  using U = UnaryOperation;
  const LambScalar::Inst date{kInput, 0, 0, {}, kDate};
  const LambScalar::Inst literal{kFrameSlot, 0, 0, {}, kDate};
  EXPECT_EQ(literal.LiteralValue(INT64_MIN).type, kDate);
  EXPECT_EQ(literal.LiteralValue(INT64_MAX).DateDays(), kDateMaxDays);

  for (auto other : {kDouble, kInt64}) {
    EXPECT_FALSE(LambScalar::BranchResult(other, kDate));
    EXPECT_FALSE(LambScalar::BranchResult(kDate, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kLessThan, other, kDate));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kEquals, kDate, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kMultiply, kDate, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kIsDistinctFrom, kDate, other));
    EXPECT_FALSE(
        LambScalar::BinaryResult(Op::kIsNotDistinctFrom, other, kDate));
  }
  EXPECT_EQ(LambScalar::BinaryResult(Op::kAdd, kDate, kInt64), kDate);
  EXPECT_EQ(LambScalar::BinaryResult(Op::kAdd, kInt64, kDate), kDate);
  EXPECT_EQ(LambScalar::BinaryResult(Op::kSubtract, kDate, kInt64), kDate);
  EXPECT_EQ(LambScalar::BinaryResult(Op::kSubtract, kDate, kDate), kInt64);
  EXPECT_FALSE(LambScalar::BinaryResult(Op::kSubtract, kInt64, kDate));
  EXPECT_FALSE(LambScalar::BinaryResult(Op::kAdd, kDate, kDouble));
  EXPECT_FALSE(LambScalar::BinaryResult(Op::kAdd, kDouble, kDate));
  for (auto op : {Op::kAdd, Op::kMultiply, Op::kDivide, Op::kAnd, Op::kLike})
    EXPECT_FALSE(LambScalar::BinaryResult(op, kDate, kDate));
  for (auto op : {U::kMinus, U::kBitwiseNot, U::kIsTrue, U::kNot})
    EXPECT_FALSE(LambScalar::UnaryResult(op, kDate));
  const LambScalar identity{{date}};
  EXPECT_TRUE(identity.Valid());
  EXPECT_EQ(JitInt64Kernels::CompileStage(identity).has_value(),
            JitInt64Kernels::Available());
  for (const auto& invalid :
       {LambScalar{{literal, date}},
        LambScalar{{date, literal, {kBinary, 0, 1, Op::kEquals, kDate}}},
        LambScalar{
            {date, {kNull, 0, 0, {}, kInt64}, {kCoalesce, 0, 1, {}, kDate}}},
        LambScalar{{date,
                    {kUnary, 0, 0, {}, kInt64, U::kIsNull},
                    {kInput, 1, 0, {}, kDate},
                    {kFrameSlot, 0, 0, {}, kDouble},
                    {kSelect, 1, 0, {}, kDate}},
                   {},
                   {},
                   {2, 3}}}) {
    EXPECT_FALSE(invalid.Valid());
    EXPECT_FALSE(JitInt64Kernels::CompileStage(invalid));
  }
}

TEST(JitTest, DateComparisonsAndNullTestsMatchAstOnSelectedRows) {
  using enum LambScalar::Kind;
  using ValueType::kDate, ValueType::kInt64;
  using Op = BinaryOperation;
  using U = UnaryOperation;
  const int64_t days[] = {INT64_MIN, -1, 0, 1, INT64_MAX, 9};
  const int64_t other[] = {kDateMinDays, 0, -1, 0, kDateMaxDays, 0};
  const uint64_t nulls = 1ULL << 5, rhs_nulls = 1ULL << 3;
  const LambScalar::Input inputs[] = {{days, &nulls}, {other, &rhs_nulls}};
  const uint32_t order[] = {4, 0, 3, 1, 5, 2, 1};
  constexpr auto n = std::size(order);
  const LambScalar::Inst date{kInput, 0, 0, {}, kDate};
  auto check = [&](const LambScalar& program, const int64_t* literal) {
    ASSERT_TRUE(program.Valid());
    ASSERT_TRUE(program.IsPredicate());
    if (!JitInt64Kernels::Available()) return;
    auto project = JitInt64Kernels::CompileStage(program);
    auto select = JitInt64Kernels::CompileSelection(program);
    ASSERT_TRUE(project && select);
    int64_t out[n];
    uint64_t missing[1]{};
    uint32_t rows[n];

    ASSERT_EQ(project->RunStage(inputs, literal, order, n, out, missing), n);
    const auto selected = select->RunSelection(inputs, literal, order, n, rows);
    ASSERT_LE(selected, n);

    const auto& root = program.code.back();
    size_t kept = 0;
    for (uint32_t lane = 0; lane < n; ++lane) {
      const auto i = order[lane];
      const auto lhs =
          (nulls >> i) & 1 ? Value() : Value::DateFromDays(days[i]);
      const auto rhs = literal                ? Value::DateFromDays(*literal)
                       : (rhs_nulls >> i) & 1 ? Value()
                                              : Value::DateFromDays(other[i]);
      auto result = root.kind == kUnary ? TryEvaluateUnary(root.unary, lhs)
                                        : TryEvaluateBinary(root.op, lhs, rhs);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(((missing[0] >> lane) & 1U) != 0, result.Value().IsNull());
      if (result.Value().IsNull()) continue;
      EXPECT_EQ(out[lane], result.Value().Truthy());
      if (result.Value().Truthy()) {
        ASSERT_LT(kept, selected);
        EXPECT_EQ(rows[kept++], lane);
      }
    }
    EXPECT_EQ(selected, kept);
  };

  for (auto op : {Op::kEquals, Op::kNotEquals, Op::kLessThan,
                  Op::kLessThanEquals, Op::kGreaterThan, Op::kGreaterThanEquals,
                  Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
    SCOPED_TRACE(static_cast<int>(op));
    const LambScalar::Inst compare{kBinary, 0, 1, op};
    check({{date, {kInput, 1, 0, {}, kDate}, compare}}, nullptr);
    for (const int64_t cutoff : {int64_t{-1}, int64_t{INT64_MAX}})
      check({{date, {kFrameSlot, 0, 0, {}, kDate}, compare}}, &cutoff);
  }
  for (auto op : {U::kIsNull, U::kIsNotNull})
    check({{date, {kUnary, 0, 0, {}, kInt64, op}}}, nullptr);
}

TEST(JitTest, NumericStageTypesAndMixedComparisonsMatchAst) {
  using enum LambScalar::Kind;
  using ValueType::kDate, ValueType::kDouble, ValueType::kInt64;
  using Op = BinaryOperation;
  EXPECT_FALSE(LambScalar::BinaryResult(Op::kModulo, kDouble, kInt64));
  EXPECT_FALSE(LambScalar::BinaryResult(Op::kEquals, kDate, kDouble));
  auto invalid = PredicateStage(Op::kEquals);
  invalid.code[0].type = kDate;
  EXPECT_FALSE(invalid.Valid());
  invalid.code[0].type = kDouble;
  invalid.code[2].type = kDouble;
  EXPECT_FALSE(invalid.Valid());
  invalid.code[2].type = kInt64;
  invalid.code[2].op = Op::kAdd;
  EXPECT_FALSE(invalid.Valid());
  EXPECT_FALSE(JitInt64Kernels::CompileStage(invalid));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();

  constexpr double inf = std::numeric_limits<double>::infinity();
  constexpr double nan = std::numeric_limits<double>::quiet_NaN();
  const double doubles[] = {-0., 0x1p53, nan, inf, -inf, 1.25, -3.};
  const int64_t integers[] = {0, (int64_t{1} << 53) + 1, 2, 7, INT64_MIN, -3,
                              0};
  const uint64_t nulls = 1ULL << 6;
  const uint32_t selection[] = {1, 6, 2, 3, 4, 0, 5, 1};
  constexpr auto count = std::size(selection);
  int64_t output[count]{};
  uint64_t missing[1]{};
  uint32_t rows[count]{};
  auto input = [&](ValueType type) -> LambScalar::Input {
    if (type == kDouble) return {doubles, &nulls};
    return {integers, &nulls};
  };
  for (const auto& [lhs, rhs] :
       {std::pair{kDouble, kInt64}, std::pair{kInt64, kDouble},
        std::pair{kDouble, kDouble}}) {
    const LambScalar::Input inputs[] = {input(lhs), input(rhs)};
    for (auto op : {Op::kAdd, Op::kSubtract, Op::kMultiply, Op::kEquals,
                    Op::kNotEquals, Op::kLessThan, Op::kLessThanEquals,
                    Op::kGreaterThan, Op::kGreaterThanEquals,
                    Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
      SCOPED_TRACE(static_cast<int>(op));
      const auto type =
          LambScalar::IsComparisonPredicate(op) ? kInt64 : kDouble;
      LambScalar program{{{kInput, 0, 0, {}, lhs},
                          {kInput, 1, 0, {}, rhs},
                          {kBinary, 0, 1, op, type}}};
      auto kernel = JitInt64Kernels::CompileStage(program);
      ASSERT_TRUE(kernel);

      ASSERT_EQ(
          kernel->RunStage(inputs, nullptr, selection, count, output, missing),
          count);
      std::vector<uint32_t> expected;
      for (uint32_t lane = 0; lane < count; ++lane) {
        auto i = selection[lane];
        auto cell = [&](ValueType t) {
          if (i == 6) return Value();
          return t == kDouble ? Value(doubles[i]) : Value(integers[i]);
        };
        auto result = TryEvaluateBinary(op, cell(lhs), cell(rhs));
        ASSERT_TRUE(result.HasValue());
        const bool is_null = ((missing[0] >> lane) & 1U) != 0;
        ASSERT_EQ(is_null, result.Value().IsNull());
        if (is_null) continue;
        ASSERT_EQ(result.Value().type, type);
        if (type == kDouble) {
          const auto d = result.Value().value.double_value;
          if (std::isnan(d)) {
            EXPECT_TRUE(std::isnan(std::bit_cast<double>(output[lane])));
          } else {
            EXPECT_EQ(output[lane], std::bit_cast<int64_t>(d));
          }
        } else {
          EXPECT_EQ(output[lane], result.Value().Truthy());
          if (result.Value().Truthy()) expected.push_back(lane);
        }
      }
      if (LambScalar::IsComparisonPredicate(op)) {
        auto filter = JitInt64Kernels::CompileSelection(program);
        ASSERT_TRUE(filter);
        ASSERT_EQ(filter->RunSelection(inputs, nullptr, selection, count, rows),
                  expected.size());
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), rows));
      }
    }
  }
}

TEST(JitTest, StageShiftsAreLogicalAndMaskInvalidLanes) {
  using enum LambScalar::Kind;
  using ValueType::kInt64, ValueType::kDouble, ValueType::kDate,
      ValueType::kVarChar;
  using Op = BinaryOperation;
  const int64_t values[] = {-1, 1, -1, INT64_MIN, 5, 2, 7, 3, 9};
  const int64_t amounts[] = {1, 63, 64, 0, INT64_MAX, -1, INT64_MIN, -2, -1};
  const uint64_t null_l = 1U << 5, null_r = 1U << 7;
  const LambScalar::Input inputs[] = {{values, &null_l}, {amounts, &null_r}};
  const uint32_t selection[] = {0, 1, 2, 3, 4, 5, 7, 0, 6, 8};
  constexpr auto n = std::size(selection);
  const auto nonnegative = PredicateStage(Op::kGreaterThanEquals);
  for (auto op : {Op::kShiftLeft, Op::kShiftRight}) {
    SCOPED_TRACE(static_cast<int>(op));
    EXPECT_EQ(LambScalar::BinaryResult(op, kInt64, kInt64), kInt64);
    for (auto other : {kDouble, kDate, kVarChar}) {
      EXPECT_FALSE(LambScalar::BinaryResult(op, kInt64, other));
      EXPECT_FALSE(LambScalar::BinaryResult(op, other, kInt64));
    }
    LambScalar stage{{{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, op}}};
    ASSERT_TRUE(stage.Valid());
    EXPECT_FALSE(stage.IsPredicate());
    if (!JitInt64Kernels::Available()) continue;
    auto kernel = JitInt64Kernels::CompileStage(stage);
    auto fused = JitInt64Kernels::CompileStage(stage, &nonnegative);
    ASSERT_TRUE(kernel);
    ASSERT_TRUE(fused);
    int64_t result[n]{};
    uint64_t nulls[1]{};
    uint32_t rows[n]{};
    const int64_t zero = 0;

    ASSERT_EQ(
        kernel->RunStage(inputs, nullptr, selection, n - 2, result, nulls),
        n - 2);
    EXPECT_EQ(result[0], op == Op::kShiftLeft ? -2 : INT64_MAX);
    EXPECT_EQ(result[1], op == Op::kShiftLeft ? INT64_MIN : 0);
    EXPECT_EQ(result[2], 0);
    EXPECT_EQ(result[3], INT64_MIN);
    EXPECT_EQ(result[4], 0);
    EXPECT_TRUE((nulls[0] >> 5U) & 1U);
    EXPECT_TRUE((nulls[0] >> 6U) & 1U);
    EXPECT_EQ(result[7], result[0]);
    EXPECT_EQ(kernel->RunStage(inputs, nullptr, selection, n, result, nulls),
              UINT64_MAX);

    ASSERT_EQ(fused->RunStage(inputs, nullptr, selection, n, result, nulls,
                              inputs + 1, &zero, rows),
              6U);
    EXPECT_EQ(rows[5], 7U);
    EXPECT_EQ(result[5], result[0]);
    stage.code.push_back({kNullIfError, 2});
    auto safe = JitInt64Kernels::CompileStage(stage);
    ASSERT_TRUE(safe);
    ASSERT_EQ(safe->RunStage(inputs, nullptr, selection, n, result, nulls), n);
    EXPECT_TRUE((nulls[0] >> 8U) & 1U);
    EXPECT_TRUE((nulls[0] >> 9U) & 1U);
    EXPECT_FALSE((nulls[0] >> 2U) & 1U);
  }
}

TEST(JitTest, StageDivisionPromotesAllNumericPairsAndMatchesAst) {
  using enum LambScalar::Kind;
  using ValueType::kDouble, ValueType::kInt64;
  constexpr auto op = BinaryOperation::kDivide;
  constexpr auto inf = std::numeric_limits<double>::infinity();
  constexpr auto nan = std::numeric_limits<double>::quiet_NaN();
  constexpr auto max = std::numeric_limits<double>::max();
  const int64_t left[] = {7, INT64_MIN, 1, 0, 2, -3, 5, 1, 2, 0, 1};
  const int64_t right[] = {3, -1, 0, 0, 0, 2, 3, 1, -3, 0, 3};
  const double x[] = {7., -0., 1., 0., nan, inf, -inf, max, nan, 0., inf};
  const double y[] = {3., -1., 0., -0., -0., inf, -3., 0.5, 1., nan, 2.};
  const uint64_t null_l = 1U << 2, null_r = 1U << 3;
  for (auto lhs : {kInt64, kDouble})
    for (auto rhs : {kInt64, kDouble}) {
      SCOPED_TRACE(static_cast<int>(lhs));
      SCOPED_TRACE(static_cast<int>(rhs));
      EXPECT_EQ(LambScalar::BinaryResult(op, lhs, rhs), kDouble);
      LambScalar program{{{kInput, 0, 0, {}, lhs},
                          {kInput, 1, 0, {}, rhs},
                          {kBinary, 0, 1, op}}};
      EXPECT_FALSE(program.Valid());
      program.code.back().type = kDouble;
      ASSERT_TRUE(program.Valid());
      if (!JitInt64Kernels::Available()) continue;
      auto kernel = JitInt64Kernels::CompileStage(program);
      ASSERT_TRUE(kernel);
      const LambScalar::Input inputs[] = {
          {lhs == kDouble ? static_cast<const void*>(x) : left, &null_l},
          {rhs == kDouble ? static_cast<const void*>(y) : right, &null_r}};

      for (uint32_t i = 0; i < std::size(left); ++i) {
        SCOPED_TRACE(i);
        const auto a =
            i == 2 ? Value() : (lhs == kDouble ? Value(x[i]) : Value(left[i]));
        const auto b =
            i == 3 ? Value() : (rhs == kDouble ? Value(y[i]) : Value(right[i]));
        auto result = TryEvaluateBinary(op, a, b);
        int64_t output = 0;
        uint64_t missing = 99;
        const auto n =
            kernel->RunStage(inputs, nullptr, &i, 1, &output, &missing);

        if (!result.HasValue()) {
          EXPECT_EQ(result.GetStatus(), Status::kIsInfinity);
          EXPECT_EQ(n, UINT64_MAX);
          continue;
        }
        ASSERT_EQ(n, 1U);
        const bool is_null = (missing & 1U) != 0;
        ASSERT_EQ(is_null, result.Value().IsNull());
        if (is_null) continue;
        ASSERT_EQ(result.Value().type, kDouble);
        const auto expected = result.Value().value.double_value;
        if (std::isnan(expected)) {
          EXPECT_TRUE(std::isnan(std::bit_cast<double>(output)));
        } else {
          EXPECT_EQ(output, std::bit_cast<int64_t>(expected));
        }
      }
    }
}

TEST(JitTest, StageDivisionHonorsSelectionAndFusedFilter) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  LambScalar divide{{{kInput, 0},
                     {kInput, 1},
                     {kBinary, 0, 1, Op::kDivide, ValueType::kDouble}}};
  const auto nonzero = PredicateStage(Op::kNotEquals);
  auto fused = JitInt64Kernels::CompileStage(divide, &nonzero);
  divide.code.push_back({kFrameSlot, 0});
  divide.code.push_back({kBinary, 2, 3, Op::kGreaterThan});
  divide.num_frame_slots = 1;
  auto select = JitInt64Kernels::CompileSelection(divide);
  ASSERT_TRUE(fused);
  ASSERT_TRUE(select);
  const int64_t left[] = {7, INT64_MIN, 8, 1}, right[] = {3, -1, 0, 2};
  const LambScalar::Input inputs[] = {{left, nullptr}, {right, nullptr}};
  const uint32_t order[] = {3, 0, 1, 3, 2};
  const int64_t zero = 0, one = 1;
  uint32_t rows[5]{};
  int64_t output[5]{};
  uint64_t missing[1]{};

  ASSERT_EQ(fused->RunStage(inputs, nullptr, order, 5, output, missing,
                            inputs + 1, &zero, rows),
            4U);
  EXPECT_EQ(std::bit_cast<double>(output[0]), 0.5);
  EXPECT_EQ(std::bit_cast<double>(output[1]), 7. / 3.);
  EXPECT_EQ(std::bit_cast<double>(output[2]), 0x1p63);
  EXPECT_EQ(rows[3], 3U);
  ASSERT_EQ(select->RunSelection(inputs, &one, order, 4, rows), 2U);
  EXPECT_EQ(rows[0], 1U);
  EXPECT_EQ(rows[1], 2U);
  EXPECT_EQ(select->RunSelection(inputs, &one, order, 5, rows), UINT64_MAX);
}

TEST(JitTest, NumericStagePreservesRoundingAndMaskedOverflow) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum ValueType;
  using Op = BinaryOperation;
  auto program = AffineStage();
  for (auto& inst : program.code) inst.type = kDouble;
  auto condition = PredicateStage(Op::kLessThan);
  condition.code[0].type = kDouble;
  const int64_t threshold = 2;
  auto fused = JitInt64Kernels::CompileStage(program, &condition);
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(fused);
  ASSERT_TRUE(kernel);
  const double values[] = {1. + 0x1p-27, std::numeric_limits<double>::max(),
                           std::numeric_limits<double>::infinity()};
  LambScalar::Input input{values, nullptr};
  int64_t literals[] = {std::bit_cast<int64_t>(1. - 0x1p-27),
                        std::bit_cast<int64_t>(-1.)};
  int64_t out[3]{};
  uint64_t missing[1]{};
  uint32_t rows[3]{};

  // Fusing the multiply and add would produce -2^-54 instead of +0.
  ASSERT_EQ(kernel->RunStage(&input, literals, nullptr, 1, out, missing), 1U);
  EXPECT_EQ(out[0], std::bit_cast<int64_t>(0.));
  literals[0] = std::bit_cast<int64_t>(2.);
  EXPECT_EQ(kernel->RunStage(&input, literals, nullptr, 3, out, missing),
            UINT64_MAX);
  ASSERT_EQ(fused->RunStage(&input, literals, nullptr, 3, out, missing, &input,
                            &threshold, rows),
            1U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(out[0], std::bit_cast<int64_t>(1. + 0x1p-26));
  const uint64_t nulls = 2;
  input.nulls = &nulls;
  ASSERT_EQ(kernel->RunStage(&input, literals, nullptr, 3, out, missing), 3U);
  EXPECT_EQ((missing[0] >> 1U) & 1U, 1U);
  EXPECT_EQ(std::bit_cast<double>(out[2]),
            std::numeric_limits<double>::infinity());
}

TEST(JitTest, ScalarStageComparesArithmeticForProjectionSelectionAndFusion) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  LambScalar test{{{kInput, 0},
                   {kFrameSlot, 0},
                   {kBinary, 0, 1, Op::kAdd},
                   {kInput, 1},
                   {kBinary, 2, 3, Op::kLessThan}}};
  ASSERT_TRUE(test.Valid());
  EXPECT_TRUE(test.IsPredicate());
  auto invalid = test;
  invalid.code[2].op = Op::kEquals;
  EXPECT_FALSE(invalid.Valid());
  invalid = test;
  invalid.code.back().op = Op::kLike;
  EXPECT_FALSE(invalid.Valid());
  const auto arithmetic = AffineStage();
  EXPECT_FALSE(arithmetic.IsPredicate());
  EXPECT_FALSE(JitInt64Kernels::CompileSelection(arithmetic));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(test, &arithmetic));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();

  const int64_t x[] = {-4, 2, 0, 3, INT64_MAX}, y[] = {1, 1, 4, 6, 0};
  const uint64_t nulls = (1U << 2) | (1U << 4);
  const LambScalar::Input inputs[] = {{x, nullptr}, {y, &nulls}};
  const uint32_t selection[] = {3, 1, 2, 0, 3, 4};
  const int64_t delta = 1;
  int64_t output[6]{};
  uint64_t missing[1]{};
  uint32_t rows[6]{};
  for (auto op : {Op::kEquals, Op::kNotEquals, Op::kLessThan,
                  Op::kLessThanEquals, Op::kGreaterThan, Op::kGreaterThanEquals,
                  Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
    test.code.back().op = op;
    auto select = JitInt64Kernels::CompileSelection(test);
    auto project = JitInt64Kernels::CompileStage(test);
    auto fused = JitInt64Kernels::CompileStage(arithmetic, &test);
    ASSERT_TRUE(select);
    ASSERT_TRUE(project);
    ASSERT_TRUE(fused);
    const int64_t parameters[] = {3, 1};

    ASSERT_EQ(project->RunStage(inputs, &delta, selection, 5, output, missing),
              5U);
    size_t n = 0;
    std::array<uint32_t, 5> expected{};
    for (uint32_t lane = 0; lane < 5; ++lane) {
      const auto i = selection[lane];
      auto result = TryEvaluateBinary(op, Value(x[i] + delta),
                                      i == 2 ? Value() : Value(y[i]));
      ASSERT_TRUE(result.HasValue());
      const bool is_null = ((missing[0] >> lane) & 1U) != 0;
      ASSERT_EQ(is_null, result.Value().IsNull());
      if (is_null) continue;
      EXPECT_EQ(output[lane], result.Value().Truthy());
      if (output[lane]) expected[n++] = lane;
    }
    ASSERT_EQ(select->RunSelection(inputs, &delta, selection, 5, rows), n);
    EXPECT_TRUE(std::equal(expected.begin(), expected.begin() + n, rows));
    ASSERT_EQ(fused->RunStage(inputs, parameters, selection, 5, output, missing,
                              inputs, &delta, rows),
              n);
    for (size_t i = 0; i < n; ++i) {
      EXPECT_EQ(rows[i], expected[i]);
      EXPECT_EQ(output[i], x[selection[expected[i]]] * 3 + 1);
      EXPECT_EQ((missing[0] >> i) & 1U, 0U);
    }
    // The last row overflows before its NULL right operand is compared.
    EXPECT_EQ(select->RunSelection(inputs, &delta, selection, 6, rows),
              UINT64_MAX);
    EXPECT_EQ(project->RunStage(inputs, &delta, selection, 6, output, missing),
              UINT64_MAX);
    EXPECT_EQ(fused->RunStage(inputs, parameters, selection, 6, output, missing,
                              inputs, &delta, rows),
              UINT64_MAX);
  }
}

TEST(JitTest, ScalarStagePreservesChildErrorsAndValidatesOperands) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  LambScalar program{{{kInput, 0},
                      {kInput, 1},
                      {kFrameSlot, 0},
                      {kBinary, 0, 2, Op::kAdd},
                      {kBinary, 3, 1, Op::kSubtract}}};
  auto invalid = program;
  invalid.code[3].rhs = 3;
  EXPECT_FALSE(JitInt64Kernels::CompileStage(invalid));
  auto kernel = JitInt64Kernels::CompileStage(program);
  if (!kernel) {
    ASSERT_FALSE(JitInt64Kernels::Available());
    return;
  }
  const int64_t a[] = {10, INT64_MAX, 2};
  const int64_t b[] = {4, -1, INT64_MAX};
  const uint64_t null_a = 2, null_b = 6;
  LambScalar::Input inputs[] = {{a, nullptr}, {b, &null_b}};
  const int64_t literals[] = {1};
  int64_t out[3]{};
  uint64_t nulls[1]{};

  EXPECT_EQ(kernel->RunStage(inputs, literals, nullptr, 2, out, nulls),
            UINT64_MAX);
  inputs[0].nulls = &null_a;
  ASSERT_EQ(kernel->RunStage(inputs, literals, nullptr, 3, out, nulls), 3U);

  EXPECT_EQ(out[0], 7);
  EXPECT_EQ(nulls[0] & 0b0111U, 0b0110U);
}

TEST(JitTest, ScalarDagRejectsDeadErroringOrFatalInstructions) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar dead_add{{{kInput, 0},
                             {kFrameSlot, 0},
                             {kBinary, 0, 1, Op::kAdd},
                             {kBinary, 0, 1, Op::kSubtract}}};
  const LambScalar dead_numeric{{{kInput, 0},
                                 {kInput, 1, 0, {}, ValueType::kNumeric},
                                 {kBinary, 0, 0, Op::kSubtract}}};
  const LambScalar dead_pure{
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 0, Op::kSubtract}}};
  const LambScalar dead_pure_multi{
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 0, Op::kSubtract}}, {0, 2}};

  EXPECT_FALSE(dead_add.Valid());
  EXPECT_FALSE(JitInt64Kernels::CompileStage(dead_add));
  EXPECT_FALSE(dead_numeric.Valid());
  EXPECT_FALSE(JitInt64Kernels::CompileStage(dead_numeric));
  EXPECT_TRUE(dead_pure.Valid());
  EXPECT_FALSE(dead_pure_multi.Valid());
}

TEST(JitTest, ScalarStageCacheSeparatesOperandsAndOpcodes) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const int64_t a[] = {1, 3}, b[] = {5, 9};
  const LambScalar::Input inputs[] = {{a, nullptr}, {b, nullptr}};
  const uint32_t selected[] = {1, 0, 1};
  for (const auto& [op, lhs, rhs, expected] :
       {std::tuple{Op::kSubtract, 0U, 1U, -6},
        std::tuple{Op::kSubtract, 1U, 0U, 6},
        std::tuple{Op::kMultiply, 1U, 0U, 27},
        std::tuple{Op::kMultiply, 1U, 1U, 81}}) {
    LambScalar program{{{kInput, 0}, {kInput, 1}, {kBinary, lhs, rhs, op}}};
    auto kernel = JitInt64Kernels::CompileStage(program);
    ASSERT_TRUE(kernel);
    int64_t out[3]{};
    uint64_t nulls[1]{99};

    const auto n = kernel->RunStage(inputs, nullptr, selected, 3, out, nulls);

    ASSERT_EQ(n, 3U);
    EXPECT_EQ(out[0], expected);
    EXPECT_EQ(out[2], expected);
    EXPECT_EQ(nulls[0] & 0b0111U, 0U);
  }
}

TEST(JitTest, ScalarStageKeepsLogicalOrderAndMasksOverflow) {
  using Op = BinaryOperation;
  const auto condition = PredicateStage(Op::kGreaterThan);
  auto kernel = JitInt64Kernels::CompileStage(AffineStage(), &condition);
  if (!kernel) {
    ASSERT_FALSE(JitInt64Kernels::Available());
    return;
  }
  std::array<int64_t, 67> predicate{}, values{};
  predicate.fill(1);
  predicate[1] = -2;
  values[0] = -4;
  values[1] = values[63] = values[64] = INT64_MAX;
  values[65] = 3;
  values[66] = INT64_MIN;
  const uint64_t filter_nulls[] = {1ULL << 63, 0};
  const uint64_t value_nulls[] = {0, 1};
  const uint32_t selected[] = {65, 63, 0, 64, 1, 65, 66};
  std::array<int64_t, 7> output{};
  std::array<uint64_t, 1> missing{};
  std::array<uint32_t, 7> logical{};
  missing.fill(UINT64_C(0x5555555555555555));
  logical.fill(99);
  auto run = [&](uint64_t n, int64_t factor, int64_t offset) {
    const LambScalar::Input input{values.data(), value_nulls};
    const int64_t literals[] = {factor, offset};
    const LambScalar::Input guard{predicate.data(), filter_nulls};
    const int64_t zero = 0;
    return kernel->RunStage(&input, literals, selected, n, output.data(),
                            missing.data(), &guard, &zero, logical.data());
  };

  EXPECT_EQ(run(0, 2, 1), 0U);
  ASSERT_EQ(run(6, 2, 1), 4U);

  EXPECT_EQ(missing[0] & 0xFU, 0b0100U);
  EXPECT_EQ(logical, (std::array<uint32_t, 7>{0, 2, 3, 5, 99, 99, 99}));
  EXPECT_EQ(output[0], 7);
  EXPECT_EQ(output[1], -7);
  EXPECT_EQ(output[3], 7);
  EXPECT_EQ(run(7, -1, -1), UINT64_MAX);
  EXPECT_EQ(run(7, 1, -1), UINT64_MAX);
}

TEST(JitTest, ScalarStageAcceptsAliasedInputsAndReboundConstants) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto condition = PredicateStage(BinaryOperation::kLessThanEquals);
  auto kernel = JitInt64Kernels::CompileStage(AffineStage(), &condition);
  ASSERT_TRUE(kernel);
  std::array<int64_t, 1024> input{}, output{};
  std::iota(input.begin(), input.end(), -512);
  std::array<uint64_t, 16> missing{};
  std::array<uint32_t, 1024> logical{};
  const std::array<uint64_t, 16> bitmap{1ULL << 63, 1};

  for (auto n : {1U, 63U, 64U, 65U, 1023U, 1024U}) {
    for (unsigned mask = 0; mask < 4; ++mask) {
      missing.fill(UINT64_C(0xAAAAAAAAAAAAAAAA));
      const int64_t literal = 511 - mask;
      const LambScalar::Input column{input.data(),
                                     mask & 2 ? bitmap.data() : nullptr};
      const int64_t literals[] = {-2, mask};
      const LambScalar::Input guard{input.data(),
                                    mask & 1 ? bitmap.data() : nullptr};
      const auto count =
          kernel->RunStage(&column, literals, nullptr, n, output.data(),
                           missing.data(), &guard, &literal, logical.data());

      size_t expected = 0;
      for (size_t i = 0; i < n; ++i) {
        const bool bit = i == 63 || i == 64;
        if (input[i] > literal || ((mask & 1) && bit)) continue;
        EXPECT_EQ(logical[expected], i);
        const bool is_null =
            ((missing[expected >> 6] >> (expected & 63U)) & 1U) != 0;
        EXPECT_EQ(is_null, (mask & 2) && bit);
        if (!is_null) EXPECT_EQ(output[expected], input[i] * -2 + mask);
        ++expected;
      }
      EXPECT_EQ(count, expected);
    }
  }
}

TEST(JitTest, ProjectionMasksPhysicalNullsAndUnselectedOverflow) {
  auto kernel = JitInt64Kernels::CompileStage(AffineStage());
  if (!kernel) {
    ASSERT_FALSE(JitInt64Kernels::Available());
    return;
  }
  std::vector<int64_t> input(67, 3);
  input[63] = input[64] = INT64_MAX;
  input[65] = -4;
  input[66] = INT64_MIN;
  const uint64_t bitmap[] = {1ULL << 63, 1};
  std::vector<uint32_t> rows{65, 63, 0, 64, 65, 66};
  std::vector<int64_t> output(7, 99);
  std::vector<uint64_t> missing(1, 0);
  const LambScalar::Input column{input.data(), bitmap};
  int64_t literals[] = {2, 1};
  auto run = [&](size_t count) {
    return kernel->RunStage(&column, literals, rows.data(), count,
                            output.data(), missing.data());
  };

  ASSERT_EQ(run(5), 5);
  EXPECT_EQ(missing[0], 0b01010U);
  EXPECT_EQ(output[0], -7);
  EXPECT_EQ(output[2], 7);
  EXPECT_EQ(output[4], -7);
  EXPECT_EQ(output[5], 99);
  EXPECT_EQ(run(6), UINT64_MAX);
  EXPECT_EQ(output[6], 99);
  literals[0] = 1;
  literals[1] = -1;
  EXPECT_EQ(run(6), UINT64_MAX);
}

TEST(JitTest,
     IndirectSelectionReturnsLogicalPositionsAndRejectsOversizedCounts) {
  std::vector<int64_t> values(66, 7);
  values[1] = -1;
  const std::vector<uint64_t> nulls{1ULL << 63, 1};
  std::vector<uint32_t> rows{65, 63, 0, 64, 1, 65};
  std::vector<uint32_t> output(rows.size() + 1, UINT32_MAX);
  auto kernel = JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kGreaterThan));
  if (!kernel) {
    ASSERT_FALSE(JitInt64Kernels::Available());
    return;
  }

  const LambScalar::Input column{values.data(), nulls.data()};
  const int64_t zero = 0;
  auto count = kernel->RunSelection(&column, &zero, rows.data(), rows.size(),
                                    output.data());

  ASSERT_EQ(count, 3U);
  EXPECT_EQ(output[0], 0U);
  EXPECT_EQ(output[1], 2U);
  EXPECT_EQ(output[2], 5U);
  EXPECT_EQ(output.back(), UINT32_MAX);
  EXPECT_EQ(kernel->RunSelection(&column, &zero, rows.data(), 0, output.data()),
            0U);
  EXPECT_EQ(kernel->RunSelection(&column, &zero, rows.data(),
                                 uint64_t{UINT32_MAX} + 1, output.data()),
            UINT64_MAX);
}

constexpr uint8_t kSinglePackedColumn[] = {0};

TEST(JitTest, PackedSelectionKeepsRawDoubleSemanticsAcrossSlices) {
  using enum LambScalar::Kind;
  using ValueType::kDouble;
  const LambScalar predicate{{{kInput, 0, 0, {}, kDouble},
                              {kInput, 1},
                              {kBinary, 0, 1, BinaryOperation::kGreaterThan}}};
  constexpr std::array<uint8_t, 2> columns{0, 1};
  constexpr JitPackedLayout delta{8};
  constexpr JitPackedLayout raw{64, std::endian::native == std::endian::big,
                                false, true};
  for (auto invalid :
       {JitPackedLayout{64}, JitPackedLayout{32, false, false, true},
        JitPackedLayout{64, false, true, true}}) {
    EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
        predicate, std::array{invalid, delta}, columns));
  }
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{raw, raw}, columns));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto kernel = JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{raw, delta}, columns);
  ASSERT_TRUE(kernel);
  constexpr double inf = std::numeric_limits<double>::infinity();
  const double words[] = {42.,   -0., 0.,
                          -inf,  inf, std::numeric_limits<double>::quiet_NaN(),
                          -0.25, 0.5, 7.};
  const uint8_t codes[] = {1, 1, 0, 2, 0, 0, 1, 2};
  const uint8_t nulls[] = {0, 0, 0, 0, 0, 0, 0, 1};
  JitPackedInput inputs[] = {
      {{reinterpret_cast<const uint8_t*>(words), sizeof(words)}, 1, nulls, 0},
      {codes, 0, nullptr, -1}};
  uint32_t rows[8]{};

  ASSERT_EQ(kernel->RunPackedSelection(inputs, 8, nullptr, rows), 3U);
  EXPECT_EQ(rows[0], 3U);
  EXPECT_EQ(rows[1], 5U);
  EXPECT_EQ(rows[2], 6U);
  inputs[0].base = 1;
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 8, nullptr, rows), UINT64_MAX);
}

TEST(JitTest, PackedSelectionSharesPredicateButSeparatesWidthsAndFlatAbi) {
  auto predicate = PredicateStage(BinaryOperation::kGreaterThan);
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{65}}, kSinglePackedColumn));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{255}}, kSinglePackedColumn));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      AffineStage(), std::array{JitPackedLayout{8}}, kSinglePackedColumn));
  auto floating = predicate;
  floating.code.front().type = ValueType::kDouble;
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      floating, std::array{JitPackedLayout{8}}, kSinglePackedColumn));
  if (!JitInt64Kernels::Available()) {
    EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
        predicate, std::array{JitPackedLayout{0}}, kSinglePackedColumn));
    return;
  }
  auto flat = JitInt64Kernels::CompileSelection(predicate);
  ASSERT_TRUE(flat);
  const int64_t threshold = 0;
  const uint8_t nulls[] = {0, 0, 255, 0};
  uint32_t rows[5]{0, 0, 0, 0, UINT32_MAX};

  for (uint8_t width : {0, 1, 2, 4}) {
    SCOPED_TRACE(unsigned(width));
    auto kernel = JitInt64Kernels::CompilePackedSelection(
        predicate, std::array{JitPackedLayout{static_cast<uint8_t>(8 * width)}},
        kSinglePackedColumn);
    ASSERT_TRUE(kernel);
    // An unaligned slice of deltas {0, max, max, 0} in every byte order.
    alignas(4) uint8_t bytes[17]{};
    std::memset(bytes + 1 + width, 255, 2 * width);
    const std::span<const uint8_t> deltas(bytes + 1, 4U * width);
    const auto n = kernel->RunPackedSelection(
        std::array{JitPackedInput{deltas, 0, nulls, -1}}, 4, &threshold, rows);

    ASSERT_EQ(n, width ? 1U : 0U);
    if (n) EXPECT_EQ(rows[0], 1U);
    // With base INT64_MAX each nonzero delta wraps into negative territory.
    const auto m = kernel->RunPackedSelection(
        std::array{JitPackedInput{deltas, 0, nullptr, INT64_MAX}}, 4,
        &threshold, rows);
    ASSERT_EQ(m, width ? 2U : 4U);
    EXPECT_EQ(rows[0], 0U);
    EXPECT_EQ(rows[m - 1], 3U);
    EXPECT_EQ(rows[4], UINT32_MAX);
    EXPECT_EQ(
        kernel->RunPackedSelection(
            std::array{JitPackedInput{{}, 0, nullptr, 0}}, 0, nullptr, nullptr),
        0U);
    EXPECT_EQ(kernel->RunPackedSelection(
                  std::array{JitPackedInput{deltas, 0, nullptr, 0}},
                  uint64_t{UINT32_MAX} + 1, &threshold, rows),
              UINT64_MAX);
  }
  const int64_t data[] = {1, -1};
  const LambScalar::Input input{data, nullptr};
  ASSERT_EQ(flat->RunSelection(&input, &threshold, nullptr, 2, rows), 1U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(
      flat->RunPackedSelection(std::array{JitPackedInput{{}, 0, nullptr, 1}}, 2,
                               &threshold, rows),
      UINT64_MAX);
}

TEST(JitTest, PackedSelectionRepeatedColumnChecksOnlyLiveArithmetic) {
  using enum LambScalar::Kind;
  // x + x > limit
  const LambScalar predicate{{{kInput, 0},
                              {kInput, 1},
                              {kBinary, 0, 1, BinaryOperation::kAdd},
                              {kFrameSlot, 0},
                              {kBinary, 2, 3, BinaryOperation::kGreaterThan}}};
  auto kernel = JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{8}}, std::array<uint8_t, 2>{0, 0});
  if (!kernel) {
    ASSERT_FALSE(JitInt64Kernels::Available());
    return;
  }
  const uint8_t deltas[] = {0, 1, 0};
  const uint8_t nulls[] = {0, 1, 0};
  int64_t limit = INT64_MAX - 2;
  uint32_t rows[3]{};
  constexpr int64_t base = INT64_MAX / 2;

  JitPackedInput inputs[] = {{deltas, 0, nulls, base}};
  ASSERT_EQ(kernel->RunPackedSelection(inputs, 3, &limit, rows), 2U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(rows[1], 2U);
  inputs[0].nulls = nullptr;
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 3, &limit, rows), UINT64_MAX);
  limit = 0;
  inputs[0].base = 0;
  ASSERT_EQ(kernel->RunPackedSelection(inputs, 3, &limit, rows), 1U);
  EXPECT_EQ(rows[0], 1U);
}

TEST(JitTest, DirectSelectionCompactsNullableTailsAndRebindsLiterals) {
  using Op = BinaryOperation;
  std::vector<int64_t> input(131);
  std::iota(input.begin(), input.end(), -65);
  std::vector<uint32_t> indices(input.size() + 1, UINT32_MAX);
  const std::vector<uint64_t> bitmap{1ULL << 63, 1, 2};

  for (Op op : {Op::kEquals, Op::kNotEquals, Op::kLessThan, Op::kLessThanEquals,
                Op::kGreaterThan, Op::kGreaterThanEquals}) {
    for (bool nullable : {false, true}) {
      auto kernel = JitInt64Kernels::CompileSelection(PredicateStage(op));
      ASSERT_EQ(bool(kernel), JitInt64Kernels::Available());
      if (!kernel) continue;
      const LambScalar::Input column{input.data(),
                                     nullable ? bitmap.data() : nullptr};
      for (int64_t literal : {-2, 0, 1, 17}) {
        std::vector<uint32_t> expected;
        for (uint32_t i = 0; i < input.size(); ++i) {
          if (nullable && ((bitmap[i / 64] >> (i % 64)) & 1)) continue;
          auto result = TryEvaluateBinary(op, Value(input[i]), Value(literal));
          ASSERT_TRUE(result.HasValue());
          if (result.Value().Truthy()) expected.push_back(i);
        }
        auto count = kernel->RunSelection(&column, &literal, nullptr,
                                          input.size(), indices.data());
        ASSERT_EQ(count, expected.size());
        EXPECT_TRUE(
            std::equal(expected.begin(), expected.end(), indices.begin()));
        EXPECT_EQ(indices.back(), UINT32_MAX);
      }
    }
  }
}

TEST(JitTest, BatchSelectionBranchesAndRebindsFrames) {
  using K = JitBatchKernel;
  struct Frame {
    int32_t decision{};
    uint32_t seen{};
    int32_t nonempty{1};
  };
  K::Calls calls{};
  calls[K::kNonEmpty] = [](void* p, uint32_t) noexcept -> int32_t {
    return static_cast<Frame*>(p)->nonempty;
  };
  calls[K::kSelect] = [](void* p, uint32_t i) noexcept {
    auto& f = *static_cast<Frame*>(p);
    f.seen |= 1U << i;
    return f.decision;
  };
  calls[K::kTransform] = [](void* p, uint32_t i) noexcept {
    static_cast<Frame*>(p)->seen |= 8U << i;
    return 1;
  };
  calls[K::kPublish] = [](void* p, uint32_t dense) noexcept {
    static_cast<Frame*>(p)->seen |= 64U << dense;
    return 1;
  };
  const std::array inputs{K::Input::kPassThrough, K::Input::kSelection,
                          K::Input::kDense};
  const uint64_t compiles_before = jit_detail::TotalJitCompilesForTest();
  const size_t cached_before =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  K compiled(inputs, false, true);

  EXPECT_FALSE(compiled.Native());
  EXPECT_EQ(jit_detail::JitCacheRegistry::Global().TotalCachedBytes(),
            cached_before);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before);
  for (int32_t decision : {-2, -1, 0, 1}) {
    Frame frame{decision};
    compiled.Run(&frame, calls);
    EXPECT_EQ(frame.seen, decision < 0 ? 2U : decision == 0 ? 162U : 178U);
  }
  Frame failed{1, 0, -1};
  compiled.Run(&failed, calls);
  EXPECT_EQ(failed.seen, 0U);
  Frame empty{1, 0, 0};
  compiled.Run(&empty, calls);
  EXPECT_EQ(empty.seen, 128U);
}

TEST(JitTest, FilterProjectCommitsOrFallsBackIndependentlyPerBatch) {
  using K = JitBatchKernel;
  using Event = std::pair<K::Callback, uint32_t>;
  struct Batch {
    int32_t pair;
    int32_t select;
    bool empty{}, empty_after{};
  };
  struct Frame {
    std::span<const Batch> remaining;
    std::vector<Event> events;
    bool empty{};
  };
  K::Calls calls{};
  calls[K::kBegin] = [](void* p, uint32_t) noexcept {
    return static_cast<Frame*>(p)->remaining.empty() ? 0 : 1;
  };
  calls[K::kPull] = [](void* p, uint32_t) noexcept {
    auto& f = *static_cast<Frame*>(p);
    f.empty = f.remaining.front().empty;
    return 1;
  };
  calls[K::kNonEmpty] = [](void* p, uint32_t) noexcept {
    return static_cast<Frame*>(p)->empty ? 0 : 1;
  };
  calls[K::kTryStage] = [](void* p, uint32_t slot) noexcept {
    auto& f = *static_cast<Frame*>(p);
    f.events.emplace_back(K::kTryStage, slot);
    const auto& batch = f.remaining.front();
    if (batch.pair > 0) f.empty = batch.empty_after;
    return batch.pair;
  };
  calls[K::kSelect] = [](void* p, uint32_t slot) noexcept {
    auto& f = *static_cast<Frame*>(p);
    f.events.emplace_back(K::kSelect, slot);
    const auto& batch = f.remaining.front();
    if (!batch.select) f.empty = batch.empty_after;
    return batch.select;
  };
  calls[K::kTransform] = [](void* p, uint32_t slot) noexcept {
    static_cast<Frame*>(p)->events.emplace_back(K::kTransform, slot);
    return 1;
  };
  calls[K::kPublish] = [](void* p, uint32_t dense) noexcept {
    static_cast<Frame*>(p)->events.emplace_back(K::kPublish, dense);
    return 1;
  };
  calls[K::kYield] = [](void* p, uint32_t) noexcept {
    auto& f = *static_cast<Frame*>(p);
    f.remaining = f.remaining.subspan(1);
    return 0;
  };
  const std::array inputs{K::Input::kPassThrough, K::Input::kStage,
                          K::Input::kDense, K::Input::kDense};
  const K kernel(inputs, true, true);
  const std::array batches{Batch{2, -1},
                           Batch{0, 1},
                           Batch{0, 0},
                           Batch{-1, -1, true},
                           Batch{2, -1, false, true},
                           Batch{0, 0, false, true},
                           Batch{-1, -1},
                           Batch{2, 0}};
  Frame frame{batches, {}};
  frame.events.reserve(batches.size() * 6);

  kernel.Run(&frame, calls);

  EXPECT_FALSE(kernel.Native());
  const Event stage{K::kTryStage, 1}, select{K::kSelect, 1},
      filter{K::kTransform, 1}, project{K::kTransform, 2},
      next{K::kTransform, 3}, publish{K::kPublish, 1};
  const std::vector<Event> expected{
      stage,   next,    publish,  // Both slots committed.
      stage,   select,  filter,  project, next,    publish,
      stage,   select,  project, next,    publish,  // Filter handled.
      publish,                                      // Empty input.
      stage,   publish,                             // Empty fused result.
      stage,   select,  publish,                    // Empty fallback selection.
      stage};  // Error stops before publication.
  EXPECT_EQ(frame.events, expected);
  EXPECT_EQ(frame.remaining.size(), 2U);

  // A 3-op fused stage skips all 3 slots; an out-of-bounds span stops safely.
  const std::array multi_batches{Batch{3, -1}, Batch{4, -1}};
  Frame multi{multi_batches, {}};
  kernel.Run(&multi, calls);
  EXPECT_EQ(multi.events, (std::vector<Event>{stage, publish, stage}));
  EXPECT_EQ(multi.remaining.size(), 1U);

  // Non-adjacent or declined kStage markers fall back to ordinary selection.
  using I = K::Input;
  const std::array fallback{I::kStage, I::kSelection, I::kPassThrough,
                            I::kStage};
  const K declined(fallback, true, true);
  const std::array attempts{Batch{0, 0}};
  Frame retry{attempts, {}};
  retry.events.reserve(8);

  declined.Run(&retry, calls);

  EXPECT_FALSE(declined.Native());
  const std::vector<Event> expected_retry{{K::kTryStage, 0}, {K::kSelect, 0},
                                          {K::kSelect, 1},   {K::kTryStage, 3},
                                          {K::kSelect, 3},   publish};
  EXPECT_EQ(retry.events, expected_retry);
}

TEST(JitTest, BatchLoopYieldsAfterEmptyPublicationAndAbortsOnError) {
  using K = JitBatchKernel;
  struct Frame {
    int32_t remaining;
    int published{};
  };
  K::Calls calls{};
  calls[K::kBegin] = [](void*, uint32_t) noexcept { return 1; };
  calls[K::kPull] = [](void* p, uint32_t) noexcept {
    return static_cast<Frame*>(p)->remaining < 0 ? -1 : 1;
  };
  calls[K::kPublish] = [](void* p, uint32_t) noexcept {
    ++static_cast<Frame*>(p)->published;
    return 0;
  };
  calls[K::kYield] = [](void* p, uint32_t) noexcept -> int32_t {
    return --static_cast<Frame*>(p)->remaining == 0;
  };
  K code({}, true, false);
  Frame many{1024}, error{-1};

  code.Run(&many, calls);
  code.Run(&error, calls);

  EXPECT_FALSE(code.Native());
  EXPECT_EQ(many.remaining, 0);
  EXPECT_EQ(many.published, 1024);
  EXPECT_EQ(error.published, 0);
}

TEST(JitTest, ValidationPreservesSqlDateAndNumericDomains) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kDate)});
  for (auto op : {BinaryOperation::kSubtract, BinaryOperation::kEquals}) {
    const auto expr =
        BinaryExpressionExp(ColumnValueExp("k"), op, ColumnValueExp("d"));
    const auto bc = BytecodeCompiler::Compile(expr, schema);
    if (bc) EXPECT_FALSE(JitBranchlessProgram::CompileForChunk(*bc, schema));
  }
}

TEST(JitTest, RejectsIncompatibleDateAndAggregateInputs) {
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("x", ValueType::kDouble)});

  // The aggregate kernel receives raw lanes. Its producer must not expose
  // DATE or DOUBLE values as signed integer inputs.
  for (const auto* name : {"d", "x"}) {
    auto input = BytecodeCompiler::Compile(ColumnValueExp(name), schema);
    ASSERT_TRUE(input);
    input->SetResultType(ValueType::kInt64);

    EXPECT_FALSE(JitBranchlessProgram::CompileForChunk(*input, schema));
  }

  auto date = BytecodeCompiler::Compile(ColumnValueExp("d"), schema);
  ASSERT_TRUE(date);
  uint16_t offset = 0;
  ASSERT_TRUE(date->AddInt64Range({.lo = 0, .hi = 1}, &offset));
  date->AddInstruction(
      {.opcode = BytecodeOp::kInt64InRange, .operand = offset});
  date->SetResultType(ValueType::kInt64);

  EXPECT_FALSE(JitBranchlessProgram::Compile(*date, schema));
}

TEST(JitTest, RejectsMismatchedResultLaneAfterMerge) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kDouble)});
  BytecodeProgram program;
  using enum BytecodeOp;
  program.AddInstruction({.opcode = kLoadColumn, .operand = 0});
  program.AddInstruction({.opcode = kJumpIfNotNull, .jump_target = 3});
  program.AddInstruction({.opcode = kPop});
  program.AddInstruction({.opcode = kLoadColumn, .operand = 1});

  program.SetResultType(ValueType::kInt64);
  EXPECT_FALSE(JitBranchlessProgram::Compile(program, schema));
  program.SetResultType(ValueType::kDouble);
  auto jit = JitBranchlessProgram::Compile(program, schema);
  ASSERT_TRUE(jit);
  const int64_t a[] = {7, 0, 0}, b[] = {0, std::bit_cast<int64_t>(-0.5), 0};
  const uint8_t an[] = {0, 1, 1}, bn[] = {0, 0, 1};
  const JitColumnInput inputs[] = {
      {.values = a, .nulls = an, .has_nulls = true},
      {.values = b, .nulls = bn, .has_nulls = true}};
  int64_t out[3]{};
  uint8_t nulls[3]{};
  bool any = false;

  ASSERT_TRUE(jit->Evaluate(inputs, 3, out, nulls, &any));
  EXPECT_EQ(out[0], std::bit_cast<int64_t>(7.0));
  EXPECT_EQ(out[1], b[1]);
  EXPECT_EQ(nulls[2], 1);
}

TEST(JitTest, RejectsInconsistentConstantDivisorBounds) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  using enum BytecodeOp;
  for (auto op : {kDivInt64Const, kModInt64Const}) {
    auto compile = [&](ReciprocalDivModSpec spec) {
      BytecodeProgram program;
      program.SetResultType(ValueType::kInt64);
      uint16_t slot{};
      EXPECT_TRUE(program.AddReciprocal(spec, &slot));
      program.AddInstruction({.opcode = kLoadColumn});
      program.AddInstruction({.opcode = op, .operand = slot});
      return JitBranchlessProgram::Compile(program, schema);
    };
    auto spec = ReciprocalDivModSpec::FromDivisor(-7);

    EXPECT_TRUE(compile(spec));
    spec.abs_d = 2;
    EXPECT_FALSE(compile(spec));
    spec.abs_d = 7;
    spec.recip = 0;
    EXPECT_FALSE(compile(spec));
  }
}

TEST(JitTest, PoppedOverflowRemainsLive) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  BytecodeProgram program;
  using enum BytecodeOp;
  program.SetResultType(ValueType::kInt64);
  program.AddInstruction({.opcode = kLoadColumn});
  program.AddInstruction({.opcode = kDup});
  program.AddInstruction({.opcode = kAbs});
  program.AddInstruction({.opcode = kPop});
  auto jit = JitBranchlessProgram::Compile(program, schema);
  ASSERT_TRUE(jit);
  const int64_t value = INT64_MIN;
  const JitColumnInput inputs[] = {{.values = &value}};
  int64_t out{};
  uint8_t flag{};
  bool any = false;

  EXPECT_FALSE(jit->Evaluate(inputs, 1, &out, &flag, &any));
}

TEST(JitTest, BranchlessProgramsSurviveCacheEviction) {
  const Schema schema("input", {Column("x", ValueType::kInt64)});
  std::vector<JitBranchlessProgram> programs;
  for (int64_t i = 0; i < 70; ++i) {
    auto expression = BinaryExpressionExp(
        ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(i)));
    auto bytecode = BytecodeCompiler::Compile(expression, schema);
    if (!bytecode.has_value()) {
      ADD_FAILURE() << "bytecode compilation failed";
      return;
    }
    auto compiled = JitBranchlessProgram::Compile(bytecode.value(), schema);
    if (!compiled) {
      GTEST_SKIP() << "LLVM JIT unavailable";
    }
    programs.push_back(std::move(*compiled));
  }
  const int64_t value = 12;
  const std::array<JitColumnInput, 1> columns{{{.values = &value}}};
  for (size_t i = 0; i < programs.size(); ++i) {
    int64_t output = 0;
    uint8_t is_null = 0;
    bool any_null = false;
    ASSERT_TRUE(programs[i].Evaluate(columns, 1, &output, &is_null, &any_null));
    EXPECT_EQ(output, 12 + static_cast<int64_t>(i));
    EXPECT_FALSE(any_null);
  }
}

TEST(JitTest, JitInt64Kernels_WhenCompiled_MatchScalarResults) {
  std::vector<int64_t> input(4096);
  std::iota(input.begin(), input.end(), int64_t{-2048});
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "JIT disabled";
  }

  auto filter = JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kGreaterThanEquals));
  auto projection = JitInt64Kernels::CompileStage(AffineStage());
  ASSERT_TRUE(filter && projection);
  const LambScalar::Input column{input.data(), nullptr};
  const int64_t threshold = 17;
  std::vector<uint32_t> selected(input.size());
  std::vector<int64_t> projected(input.size());
  const int64_t literals[] = {3, 7};
  std::vector<uint64_t> missing((input.size() + 63U) / 64U);

  const auto count = filter->RunSelection(&column, &threshold, nullptr,
                                          input.size(), selected.data());
  ASSERT_LE(count, input.size());
  ASSERT_EQ(projection->RunStage(&column, literals, nullptr, input.size(),
                                 projected.data(), missing.data()),
            input.size());

  size_t seen = 0;
  for (size_t index = 0; index < input.size(); ++index) {
    if (input[index] >= threshold) {
      ASSERT_LT(seen, count);
      EXPECT_EQ(selected[seen++], index);
    }
    EXPECT_FALSE((missing[index >> 6] >> (index & 63U)) & 1U);
    EXPECT_EQ(projected[index], (input[index] * 3) + 7);
  }
  EXPECT_EQ(seen, count);
  EXPECT_GT(filter->CompileMilliseconds(), 0.0);
}

TEST(JitTest, OptimizedKernelsHandleUnalignedTailsAndChangedInputs) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  auto filter = JitInt64Kernels::CompileStage(
      PredicateStage(BinaryOperation::kGreaterThan));
  auto projection = JitInt64Kernels::CompileStage(AffineStage());
  if (!(filter.has_value())) {
    FAIL() << "Expected a value for filter";
  }
  if (!(projection.has_value())) {
    FAIL() << "Expected a value for projection";
  }

  for (size_t count : {0U, 1U, 7U, 8U, 15U, 16U, 31U, 32U, 63U, 65U, 1023U}) {
    const size_t words = (count + 63U) / 64U;
    std::vector<int64_t> input(count + 2, 0), output(count + 2, 12345);
    std::vector<int64_t> selected(count + 2, 123);
    std::vector<uint64_t> filter_nulls(words + 2, 0x123456789ABCDEF0ULL);
    for (int64_t generation : {0, 7}) {
      for (size_t i = 1; i <= count; ++i) {
        input[i] = static_cast<int64_t>(i) - 500 + generation;
      }

      const LambScalar::Input column{input.data() + 1, nullptr};
      const int64_t literals[] = {-3, 5};
      std::vector<uint64_t> missing(words + 2, 0x123456789ABCDEF0ULL);

      ASSERT_EQ(filter->RunStage(&column, &generation, nullptr, count,
                                 selected.data() + 1, filter_nulls.data() + 1),
                count);
      EXPECT_EQ(filter_nulls.front(), 0x123456789ABCDEF0ULL);
      EXPECT_EQ(filter_nulls.back(), 0x123456789ABCDEF0ULL);
      ASSERT_EQ(projection->RunStage(&column, literals, nullptr, count,
                                     output.data() + 1, missing.data() + 1),
                count);
      EXPECT_EQ(missing.front(), 0x123456789ABCDEF0ULL);
      EXPECT_EQ(missing.back(), 0x123456789ABCDEF0ULL);

      for (size_t i = 0; i < count; ++i) {
        EXPECT_FALSE((filter_nulls[1 + (i >> 6)] >> (i & 63U)) & 1U);
        EXPECT_FALSE((missing[1 + (i >> 6)] >> (i & 63U)) & 1U);
        EXPECT_EQ(selected[i + 1], input[i + 1] > generation);
        EXPECT_EQ(output[i + 1], (input[i + 1] * -3) + 5);
      }
      EXPECT_EQ(selected.front(), 123);
      EXPECT_EQ(selected.back(), 123);
      EXPECT_EQ(output.front(), 12345);
      EXPECT_EQ(output.back(), 12345);
    }
  }
}

TEST(JitTest, OptimizedCheckedKernelsPreserveIntermediateOverflow) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  auto projection = JitInt64Kernels::CompileStage(AffineStage());
  if (!(projection.has_value())) {
    FAIL() << "Expected a value for projection";
  }
  constexpr int64_t max = std::numeric_limits<int64_t>::max();
  constexpr int64_t min = std::numeric_limits<int64_t>::min();

  for (size_t count : {3U, 33U, 65U, 1025U}) {
    std::vector<int64_t> input(count, 0), output(count);
    input[0] = max;
    input[1] = 1;
    input[2] = -1;

    const LambScalar::Input column{input.data(), nullptr};
    std::vector<uint64_t> missing((count + 63U) / 64U);
    int64_t literals[] = {2, 0};
    EXPECT_EQ(projection->RunStage(&column, literals, nullptr, count,
                                   output.data(), missing.data()),
              UINT64_MAX);

    input[0] = min;
    literals[0] = 1;
    literals[1] = -1;
    EXPECT_EQ(projection->RunStage(&column, literals, nullptr, count,
                                   output.data(), missing.data()),
              UINT64_MAX);
  }
}

TEST(JitTest, CompileStage_ForEveryComparisonOperator_MatchesScalarReference) {
  std::vector<int64_t> input(1024);
  std::iota(input.begin(), input.end(), int64_t{-512});
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "JIT disabled";
  }
  const int64_t constant = 17;

  const auto scalar_match = [&](BinaryOperation op, int64_t lhs) {
    switch (op) {
      case BinaryOperation::kEquals:
        return lhs == constant;
      case BinaryOperation::kNotEquals:
        return lhs != constant;
      case BinaryOperation::kLessThan:
        return lhs < constant;
      case BinaryOperation::kLessThanEquals:
        return lhs <= constant;
      case BinaryOperation::kGreaterThan:
        return lhs > constant;
      case BinaryOperation::kGreaterThanEquals:
        return lhs >= constant;
      default:
        return false;
    }
  };

  const std::vector<BinaryOperation> operations{
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
  };

  for (const BinaryOperation op : operations) {
    auto kernel = JitInt64Kernels::CompileStage(PredicateStage(op));
    ASSERT_TRUE(kernel);
    std::vector<int64_t> selected(input.size());
    std::vector<uint64_t> nulls((input.size() + 63U) / 64U);
    const LambScalar::Input column{input.data(), nullptr};

    ASSERT_EQ(kernel->RunStage(&column, &constant, nullptr, input.size(),
                               selected.data(), nulls.data()),
              input.size());

    for (size_t index = 0; index < input.size(); ++index) {
      EXPECT_FALSE((nulls[index >> 6] >> (index & 63U)) & 1U);
      EXPECT_EQ(selected[index], scalar_match(op, input[index])) << index;
    }
  }
}

TEST(JitTest, JitKernel_MoveAssignment_TransfersKernel) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto filter = JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kEquals));
  auto projection = JitInt64Kernels::CompileStage(AffineStage());
  ASSERT_TRUE(filter && projection);
  const int64_t input[] = {1, 2, 3};
  const LambScalar::Input column{input, nullptr};
  const int64_t constant = 2;
  uint32_t selected[3]{};

  *projection = std::move(*filter);

  ASSERT_EQ(projection->RunSelection(&column, &constant, nullptr, 3, selected),
            1U);
  EXPECT_EQ(selected[0], 1U);
  EXPECT_DEATH(static_cast<void>(filter->RunSelection(&column, &constant,
                                                      nullptr, 3, selected)),
               "not a selection kernel");
}

TEST(JitTest,
     CompileSelection_WhenCalledRepeatedly_ReusesCompiledKernelsProcessWide) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto stage = PredicateStage(BinaryOperation::kEquals);
  auto first = JitInt64Kernels::CompileSelection(stage);
  ASSERT_TRUE(first);
  const double first_ms = first->CompileMilliseconds();

  auto second = JitInt64Kernels::CompileSelection(stage);

  ASSERT_TRUE(second);
  EXPECT_DOUBLE_EQ(second->CompileMilliseconds(), first_ms);
  EXPECT_GT(first_ms, 0.0);
}

TEST(JitTest, CompileSelection_RejectsNonPredicateAndInvalidLogicalOperands) {
  const auto arithmetic = PredicateStage(BinaryOperation::kAdd);
  const auto invalid = PredicateStage(BinaryOperation::kAnd);

  EXPECT_TRUE(arithmetic.Valid());
  EXPECT_FALSE(arithmetic.IsPredicate());
  EXPECT_FALSE(invalid.Valid());
  EXPECT_FALSE(JitInt64Kernels::CompileSelection(arithmetic));
  EXPECT_FALSE(JitInt64Kernels::CompileSelection(invalid));
}

TEST(JitTest, JitKernelRejectsWrongAccessorAndOutputArity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto filter = JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kLessThan));
  auto projection = JitInt64Kernels::CompileStage(AffineStage());
  ASSERT_TRUE(filter && projection);
  const int64_t input[] = {1, 2, 3};
  const LambScalar::Input column{input, nullptr};
  const int64_t literals[] = {1, 1};
  uint32_t selected[3]{};
  int64_t output[3]{};
  uint64_t missing[1]{};

  EXPECT_DEATH(static_cast<void>(projection->RunSelection(
                   &column, literals, nullptr, 3, selected)),
               "not a selection kernel");
  EXPECT_EQ(filter->RunStage(&column, literals, nullptr, 3, output, missing,
                             &column, literals, selected),
            UINT64_MAX);
}

// Regression only. The former ForwardCopy proof is no longer in the tree.
TEST(JitTest, JitFrontiersDisjointOutputGuard) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kModulo,
                              ColumnValueExp("a")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0}))));
  auto bc = BytecodeCompiler::Compile(pred, schema);
  if (!bc.has_value()) {
    ADD_FAILURE() << "bytecode compilation failed";
    return;
  }
  auto prog = JitBranchlessProgram::Compile(*bc, schema);
  if (!JitInt64Kernels::Available()) {
    EXPECT_FALSE(prog.has_value());
    return;
  }
  if (!prog.has_value()) {
    ADD_FAILURE() << "branchless JIT compilation failed";
    return;
  }

  std::vector<int64_t> a_vals(200, 3);
  std::vector<int64_t> b_vals(200, 1);
  const std::array<JitColumnInput, 2> cols{
      {{.values = a_vals.data()}, {.values = b_vals.data()}}};

  // VectorMemory.DisjointDistance: aliasing out_values with an input column
  // must be rejected cleanly instead of violating LLVM `noalias`.
  std::vector<uint8_t> out_nulls(a_vals.size(), 0);
  bool any_null = false;
  EXPECT_FALSE(prog->Evaluate(cols, a_vals.size(), a_vals.data(),
                              out_nulls.data(), &any_null));
}

// These historical JitFrontiers examples have no current Lean coverage.
TEST(JitTest, JitFrontiersRelationalDeadEdgePrefixEnvelopeAndPackedKeys) {
  // 1. RelationalGuards.FoldCompare + DeadEdge:
  //    `(a <> 0) AND ((b % a) = 0)` on a block where ZoneMap proves `a == 0`.
  //    Without DeadEdge pruning, `b % a` sees `0 in [a.lo, a.hi]` and forces
  //    the slow checked kernel; with FoldCompare + DeadEdge, `a <> 0` folds to
  //    [0, 0], kJumpIfFalse kills the `b % a` edge, and ProveOverflowFree
  //    certifies the unchecked fast path!
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kModulo,
                              ColumnValueExp("a")),
          BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{0}))));
  auto bc = BytecodeCompiler::Compile(pred, schema);
  if (!bc.has_value()) {
    ADD_FAILURE() << "bytecode compilation failed";
    return;
  }
  auto prog = JitBranchlessProgram::Compile(*bc, schema);
  if (!prog.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::vector<int64_t> a_zero(16, 0);
  const std::vector<int64_t> b_any(16, 42);
  const std::array<JitColumnInput, 2> cols_zero{{{.values = a_zero.data(),
                                                  .has_nulls = false,
                                                  .has_bounds = true,
                                                  .min_value = 0,
                                                  .max_value = 0},
                                                 {.values = b_any.data(),
                                                  .has_nulls = false,
                                                  .has_bounds = true,
                                                  .min_value = 42,
                                                  .max_value = 42}}};
  EXPECT_TRUE(prog->ProveOverflowFree(cols_zero));
  std::vector<uint8_t> keep(16, 1);
  bool used_unchecked = false;
  ASSERT_TRUE(prog->Filter(cols_zero, 16, keep.data(), &used_unchecked));
  EXPECT_TRUE(used_unchecked);
  for (uint8_t k : keep) {
    EXPECT_EQ(k, 0U);
  }

  // When `a` may be either 0 or 1, the fallthrough edge IS reachable, so
  // `b % a` cannot be proved overflow-free.
  const std::array<JitColumnInput, 2> cols_mixed{{{.values = a_zero.data(),
                                                   .has_nulls = false,
                                                   .has_bounds = true,
                                                   .min_value = 0,
                                                   .max_value = 1},
                                                  {.values = b_any.data(),
                                                   .has_nulls = false,
                                                   .has_bounds = true,
                                                   .min_value = 42,
                                                   .max_value = 42}}};
  EXPECT_FALSE(prog->ProveOverflowFree(cols_mixed));
}

TEST(JitTest, BranchlessWrapsInt64MinWithoutPoisonAndRejectsDoubleInRange) {
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const Expression neg_safe = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))),
        UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kMinus)}},
      ConstantValueExp(Value(int64_t{0})));
  const auto bc = BytecodeCompiler::Compile(neg_safe, schema);
  if (!bc.has_value()) {
    FAIL() << "expected compiled bytecode";
  }
  auto jit = JitBranchlessProgram::Compile(*bc, schema);
  if (!jit) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const std::vector<int64_t> xs = {std::numeric_limits<int64_t>::min(), 5};
  const std::array<JitColumnInput, 1> cols{{{.values = xs.data()}}};
  std::vector<int64_t> out(2, 0);
  std::vector<uint8_t> nulls(2, 0);
  bool any_null = false;
  ASSERT_TRUE(jit->Evaluate(cols, 2, out.data(), nulls.data(), &any_null));
  EXPECT_EQ(out[0], 0);
  EXPECT_EQ(out[1], -5);

  const Schema dschema("ds", {Column("d", ValueType::kDouble)});
  const Expression in_expr = InExpressionExp(
      ColumnValueExp("d"),
      {ConstantValueExp(Value(1.0)), ConstantValueExp(Value(2.0))});
  const auto d_bc = BytecodeCompiler::Compile(in_expr, dschema);
  ASSERT_TRUE(d_bc.has_value());
  const auto d_jit = JitBranchlessProgram::Compile(*d_bc, dschema);
  ASSERT_TRUE(d_jit.has_value());
  const std::vector<double> dvals = {
      1.0, 1.5, 2.0, std::numeric_limits<double>::quiet_NaN(), 0.0};
  const std::vector<uint8_t> dnulls = {0, 0, 0, 0, 1};
  const std::array<JitColumnInput, 1> dcols{{
      {.values = reinterpret_cast<const int64_t*>(dvals.data()),
       .nulls = dnulls.data(),
       .has_nulls = true},
  }};
  std::vector<int64_t> dout(dvals.size(), 0);
  std::vector<uint8_t> dout_nulls(dvals.size(), 0);
  bool d_any_null = false;
  ASSERT_TRUE(d_jit->Evaluate(dcols, dvals.size(), dout.data(),
                              dout_nulls.data(), &d_any_null));
  EXPECT_TRUE(d_any_null);
  EXPECT_EQ(dout[0], 1);
  EXPECT_EQ(dout_nulls[0], 0);
  EXPECT_EQ(dout[1], 0);
  EXPECT_EQ(dout_nulls[1], 0);
  EXPECT_EQ(dout[2], 1);
  EXPECT_EQ(dout_nulls[2], 0);
  EXPECT_EQ(dout[3], 0);
  EXPECT_EQ(dout_nulls[3], 0);
  EXPECT_EQ(dout_nulls[4], 1);

  const Schema sschema("ss", {Column("s", ValueType::kVarChar)});
  const Expression s_in = InExpressionExp(
      ColumnValueExp("s"),
      {ConstantValueExp(Value("a")), ConstantValueExp(Value("b"))});
  const auto s_bc = BytecodeCompiler::Compile(s_in, sschema);
  if (s_bc.has_value()) {
    EXPECT_FALSE(JitBranchlessProgram::Compile(*s_bc, sschema).has_value());
  }
}

TEST(JitTest, ProbeRejectsInvalidLayoutsBeforeCacheLookup) {
  using Layout = LowProbe::Layout;
  const JitProbe valid({Layout::kInline, 2});
  EXPECT_EQ(bool(valid), JitInt64Kernels::Available());
  for (LowProbe shape :
       {LowProbe{Layout::kGroupId, 0}, LowProbe{Layout::kBytes, 2},
        LowProbe{Layout::kGroupId, LowProbe::kMaxKeys + 1},
        LowProbe{static_cast<Layout>(3), 1}}) {
    EXPECT_FALSE(shape.Valid());
    EXPECT_FALSE(JitProbe(shape));
  }
}

TEST(JitTest, GroupProbeChecksHashNullsAndEveryKeyWord) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitProbe probe({LowProbe::Layout::kGroupId, 3});
  ASSERT_TRUE(probe);
  const uint32_t heads[] = {2, 1, 0, UINT32_MAX};
  const uint64_t hashes[] = {4, 4, 8};
  const uint16_t nulls[] = {0, 1, 0};
  const int64_t keys[] = {7, 8, 9, 7, 8, 9, 7, 8, 9};
  int64_t needle[] = {7, 8, 9};
  auto find = [&] {
    return probe.Bucket(heads, 3, 4, keys, needle, hashes, nulls, 0);
  };

  EXPECT_EQ(find(), 2U);
  for (auto& part : needle) {
    ++part;
    EXPECT_EQ(find(), 3U);
    --part;
  }
}

TEST(JitTest, BatchProbeUsesPhysicalRowMappingAndBase) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  JitProbe probe({LowProbe::Layout::kInline, 1});
  const size_t heads[] = {11, SIZE_MAX, SIZE_MAX, SIZE_MAX};
  const int64_t keys[] = {0, 0, 0, 0}, input[] = {1, 0, -9};
  const uint32_t sel[] = {1, 0, 1, 0};
  size_t out[3]{};

  ASSERT_TRUE(probe.FindBatch(heads, 3, keys, input, sel, 1, 1, 3, out));

  EXPECT_EQ(out[0], 11U);
  EXPECT_EQ(out[1], SIZE_MAX);
  EXPECT_EQ(out[2], 11U);
}

TEST(JitTest, HashLinkHonorsPartitionBoundaryAndDuplicateChain) {
  using Result = LowProbe::InsertResult;
  for (bool native : {false, true}) {
    const auto probe =
        native ? JitProbe({LowProbe::Layout::kInline, 1}) : JitProbe{};
    size_t heads[] = {SIZE_MAX, SIZE_MAX, SIZE_MAX, SIZE_MAX};
    int64_t keys[4]{};
    LowProbe::Entry entries[3]{};

    ASSERT_EQ(probe.Link(heads, 3, keys, entries, 0, 9, 3, 22, 4),
              Result::kNew);
    ASSERT_EQ(probe.Link(heads, 3, keys, entries, 1, 11, 3, 22, 4),
              Result::kExisting);
    ASSERT_EQ(probe.Link(heads, 3, keys, entries, 2, 12, 3, 23, 4),
              Result::kOverflow);

    EXPECT_EQ(heads[0], SIZE_MAX);
    EXPECT_EQ(heads[3], 1U);
    EXPECT_EQ(entries[1].next, 0U);
    EXPECT_EQ(entries[0].next, SIZE_MAX);
    EXPECT_EQ(entries[2].row, 0U);
    ASSERT_EQ(probe.Link(heads, 3, keys, entries, 2, 12, 3, 23), Result::kNew);
    EXPECT_EQ(heads[0], 2U);
    EXPECT_EQ(keys[0], 23);
    EXPECT_EQ(entries[2].row, 12U);
  }
}

TEST(JitTest, ByteProbeUsesLengthAndEmbeddedZeros) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  JitProbe probe({LowProbe::Layout::kBytes, 1});
  ASSERT_TRUE(probe);
  const size_t heads[] = {1, 2, SIZE_MAX, 0};
  const LowProbe::Slice spans[] = {{3, 3}, {6, 0}, {0, 0}, {0, 3}};
  const char arena[] = "a\0ba\0c";

  EXPECT_EQ(probe.ByteBucket(heads, 3, 3, spans, arena, {arena + 3, 3}), 0U);
  EXPECT_EQ(probe.ByteBucket(heads, 3, 3, spans, arena, {}), 1U);
  EXPECT_EQ(probe.ByteBucket(heads, 3, 3, spans, arena, "a"), 2U);
}

TEST(JitTest, BranchlessCachePreservesReferencedColumnsAcrossColumnOffsets) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  const auto bc_a = BytecodeCompiler::Compile(ColumnValueExp("a"), schema);
  const auto bc_b = BytecodeCompiler::Compile(ColumnValueExp("b"), schema);
  const auto bc_ca = BytecodeCompiler::Compile(
      BinaryExpressionExp(ColumnValueExp("c"), BinaryOperation::kAdd,
                          ColumnValueExp("a")),
      schema);
  const auto bc_bc = BytecodeCompiler::Compile(
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                          ColumnValueExp("c")),
      schema);
  if (!bc_a.has_value() || !bc_b.has_value() || !bc_ca.has_value() ||
      !bc_bc.has_value()) {
    FAIL() << "expected compiled bytecode";
  }

  auto jit_a = JitBranchlessProgram::Compile(*bc_a, schema);
  if (!jit_a) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  auto jit_b = JitBranchlessProgram::Compile(*bc_b, schema);
  auto jit_ca = JitBranchlessProgram::Compile(*bc_ca, schema);
  auto jit_bc = JitBranchlessProgram::Compile(*bc_bc, schema);
  if (!jit_b.has_value() || !jit_ca.has_value() || !jit_bc.has_value()) {
    FAIL() << "expected compiled JIT programs";
  }

  EXPECT_EQ(jit_a->ReferencedColumns(), (std::vector<uint16_t>{0}));
  EXPECT_EQ(jit_b->ReferencedColumns(), (std::vector<uint16_t>{1}));
  EXPECT_EQ(jit_ca->ReferencedColumns(), (std::vector<uint16_t>{2, 0}));
  EXPECT_EQ(jit_bc->ReferencedColumns(), (std::vector<uint16_t>{1, 2}));
}

TEST(JitTest, JitRowThresholdEnvRejectsNegativeLeadingSpaceAndOverflow) {
  struct ScopedEnv {
    const char* name;
    std::string prev;
    bool had_prev{false};
    explicit ScopedEnv(const char* n) : name(n) {
      if (const char* v = ::tinylamb::platform::GetEnv(name)) {
        prev = v;
        had_prev = true;
      }
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;
    ScopedEnv(ScopedEnv&&) = delete;
    ScopedEnv& operator=(ScopedEnv&&) = delete;
    ~ScopedEnv() {
      if (had_prev) {
        (void)::tinylamb::platform::SetEnv(name, prev.c_str(), 1);
      } else {
        (void)::tinylamb::platform::UnsetEnv(name);
      }
    }
  };

  ScopedEnv thr_guard("TINYLAMB_JIT_THRESHOLD_ROWS");
  ScopedEnv early_guard("TINYLAMB_JIT_EARLY_PROMOTION_ROWS");
  (void)::tinylamb::platform::UnsetEnv("TINYLAMB_JIT_THRESHOLD_ROWS");
  (void)::tinylamb::platform::UnsetEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS");

  EXPECT_EQ(JitDefaultThresholdRows(), 65536U);
  EXPECT_EQ(JitEarlyPromotionRows(), 16384U);

  for (const char* bad : {"", "-1", " -1", "+100", " 100", "100x",
                          "99999999999999999999999999999999"}) {
    ASSERT_EQ(
        ::tinylamb::platform::SetEnv("TINYLAMB_JIT_THRESHOLD_ROWS", bad, 1), 0);
    ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS",
                                           bad, 1),
              0);
    EXPECT_EQ(JitDefaultThresholdRows(), 65536U) << "bad=" << bad;
    EXPECT_EQ(JitEarlyPromotionRows(), 16384U) << "bad=" << bad;
  }

  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_JIT_THRESHOLD_ROWS", "4096", 1),
      0);
  ASSERT_EQ(
      ::tinylamb::platform::SetEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", "0", 1),
      0);
  EXPECT_EQ(JitDefaultThresholdRows(), 4096U);
  EXPECT_EQ(JitEarlyPromotionRows(), 0U);
}

TEST(JitTest, BranchlessJitDeclinesUnknownUnaryInt64Op) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  BytecodeProgram program;
  program.SetResultType(ValueType::kInt64);
  uint16_t const_idx = 0;
  ASSERT_TRUE(program.AddConstant(Value(int64_t{1}), &const_idx));
  program.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = const_idx});
  program.AddInstruction({.opcode = BytecodeOp::kUnaryInt64,
                          .unary = std::bit_cast<UnaryOperation>(uint8_t{99})});

  auto compiled = JitBranchlessProgram::Compile(program, schema);

  EXPECT_FALSE(compiled.has_value());
}

namespace {

std::vector<uint8_t> PackUnsignedCodes(std::span<const uint64_t> codes,
                                       uint8_t bit_width,
                                       bool msb_first = false) {
  if (bit_width == 0 || codes.empty()) {
    return {};
  }
  const size_t total_bits = codes.size() * static_cast<size_t>(bit_width);
  std::vector<uint8_t> out((total_bits + 7U) / 8U, 0);
  for (size_t i = 0; i < codes.size(); ++i) {
    const uint64_t code = codes[i];
    for (uint8_t b = 0; b < bit_width; ++b) {
      if (((code >> (msb_first ? bit_width - 1 - b : b)) & 1ULL) != 0ULL) {
        const size_t bit_pos = (i * static_cast<size_t>(bit_width)) + b;
        const size_t shift = msb_first ? 7U - bit_pos % 8U : bit_pos % 8U;
        out[bit_pos / 8U] |= static_cast<uint8_t>(1U << shift);
      }
    }
  }
  return out;
}

}  // namespace

TEST(JitTest, PackedDateSelectionMatchesFlatAndClampsSignedDays) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using ValueType::kDate;
  using Op = BinaryOperation;
  const LambScalar predicate{{{kInput, 0, 0, {}, kDate},
                              {kFrameSlot, 0, 0, {}, kDate},
                              {kBinary, 0, 1, Op::kLessThan}}};
  auto flat = JitInt64Kernels::CompileSelection(predicate);
  auto packed = JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{64, true}}, kSinglePackedColumn);
  ASSERT_TRUE(flat && packed);
  // A signed FOR base plus unsigned deltas can span the full word.
  constexpr int64_t days[] = {INT64_MIN, kDateMinDays, -1,        0,
                              1,         kDateMaxDays, INT64_MAX, -7};
  constexpr size_t n = std::size(days);
  constexpr uint64_t null_mask = 1ULL << (n - 1);
  const LambScalar::Input inputs[] = {{days, &null_mask}};
  std::array<uint64_t, n + 1> codes{};
  std::array<uint8_t, n> nulls{};
  for (size_t i = 0; i < n; ++i) {
    codes[i + 1] =
        static_cast<uint64_t>(days[i]) - static_cast<uint64_t>(INT64_MIN);
    nulls[i] = (null_mask >> i) & 1;
  }
  const auto bytes = PackUnsignedCodes(codes, 64, true);
  JitPackedInput columns[] = {{bytes, 1, nulls.data(), INT64_MIN}};
  uint32_t rows[n], reference[n];

  for (int64_t cutoff : days) {
    const auto expected =
        flat->RunSelection(inputs, &cutoff, nullptr, n, reference);
    ASSERT_LE(expected, n);
    ASSERT_EQ(packed->RunPackedSelection(columns, n, &cutoff, rows), expected);
    size_t kept = 0;
    for (size_t i = 0; i < n; ++i) {
      const auto result = TryEvaluateBinary(
          Op::kLessThan, nulls[i] ? Value() : Value::DateFromDays(days[i]),
          Value::DateFromDays(cutoff));
      ASSERT_TRUE(result.HasValue());
      if (result.Value().IsNull() || !result.Value().Truthy()) continue;
      ASSERT_LT(kept, expected);
      EXPECT_EQ(rows[kept], reference[kept]);
      EXPECT_EQ(rows[kept++], i);
    }
    EXPECT_EQ(kept, expected);
  }
  columns[0].codes = std::span(bytes).first(bytes.size() - 1);
  EXPECT_EQ(packed->RunPackedSelection(columns, n, days, rows), UINT64_MAX);
}

TEST(JitTest, PackedDateGuardMasksOnlySkippedArithmeticOverflow) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const LambScalar predicate{{{kInput, 0, 0, {}, ValueType::kDate},
                              {kFrameSlot, 0, 0, {}, ValueType::kDate},
                              {kBinary, 0, 1, Op::kLessThan},
                              {kInput, 1},
                              {kFrameSlot, 1},
                              {kBinary, 3, 4, Op::kAdd},
                              {kFrameSlot, 2},
                              {kBinary, 5, 6, Op::kGreaterThan},
                              {kBinary, 2, 7, Op::kAnd}}};
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{0}}, std::array<uint8_t, 2>{0, 0}));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto kernel = JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{0}, JitPackedLayout{0}},
      std::array<uint8_t, 2>{0, 1});
  ASSERT_TRUE(kernel);
  JitPackedInput columns[] = {{{}, 0, nullptr, 0}, {{}, 0, nullptr, INT64_MAX}};
  const int64_t literals[] = {0, 1, 0};
  uint32_t rows[1];

  EXPECT_EQ(kernel->RunPackedSelection(columns, 1, literals, rows), 0U);
  columns[0].base = -1;
  EXPECT_EQ(kernel->RunPackedSelection(columns, 1, literals, rows), UINT64_MAX);
  const uint8_t nulls[] = {1};
  columns[0].nulls = nulls;
  EXPECT_EQ(kernel->RunPackedSelection(columns, 1, literals, rows), UINT64_MAX);
}

TEST(JitTest, PackedSelectionRespectsPhysicalColumnBudgetAndLastLayout) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  const auto sum_positive = [](uint32_t n) {
    LambScalar predicate;
    auto& code = predicate.code;
    code.push_back({kInput, 0});
    uint32_t sum = 0;
    for (uint32_t i = 1; i < n; ++i) {
      code.push_back({kInput, i});
      code.push_back({kBinary, sum, sum + 1, Op::kAdd});
      sum += 2;
    }
    code.push_back({kFrameSlot, 0});
    code.push_back({kBinary, sum, sum + 1, Op::kGreaterThan});
    predicate.SyncSlotCounts();
    return predicate;
  };
  std::array<JitPackedLayout, kMaxJitCols + 1> layouts{};
  std::array<uint8_t, kMaxJitCols + 1> mapping{};
  std::iota(mapping.begin(), mapping.end(), uint8_t{0});
  const auto over = sum_positive(kMaxJitCols + 1);
  ASSERT_TRUE(over.Valid());
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(over, layouts, mapping));
  if (!JitInt64Kernels::Available()) GTEST_SKIP();

  const auto predicate = sum_positive(kMaxJitCols);
  auto layout = std::span(layouts).first(kMaxJitCols);
  const auto columns = std::span(mapping).first(kMaxJitCols);
  layout.back() = {2, false, false};
  auto direct =
      JitInt64Kernels::CompilePackedSelection(predicate, layout, columns);
  layout.back().dictionary = true;
  auto dictionary =
      JitInt64Kernels::CompilePackedSelection(predicate, layout, columns);
  ASSERT_TRUE(direct && dictionary);

  std::array<JitPackedInput, kMaxJitCols> inputs{};
  const uint8_t codes[] = {0b11'01'00};
  const uint8_t nulls[] = {0, 0, 1};
  const int64_t values[] = {1, -1};
  uint8_t entries[sizeof(values)];
  std::memcpy(entries, values, sizeof(values));
  inputs.back() = {codes, 0, nulls, 0};
  const int64_t cutoff = 0;
  uint32_t rows[3]{};
  ASSERT_EQ(direct->RunPackedSelection(inputs, 3, &cutoff, rows), 1U);
  EXPECT_EQ(rows[0], 1U);
  inputs.back().dictionary = entries;
  ASSERT_EQ(dictionary->RunPackedSelection(inputs, 3, &cutoff, rows), 1U);
  EXPECT_EQ(rows[0], 0U);
  inputs.back().nulls = nullptr;
  EXPECT_EQ(dictionary->RunPackedSelection(inputs, 3, &cutoff, rows),
            UINT64_MAX);

  // The same physical column may occur more than once.
  mapping.back() = 0;
  EXPECT_TRUE(JitInt64Kernels::CompilePackedSelection(over, layout, mapping));
}

TEST(JitTest, PackedSelectionChecksEveryLayoutAndInputIndex) {
  using enum LambScalar::Kind;
  const LambScalar predicate{{{kInput, 0},
                              {kInput, 1},
                              {kBinary, 0, 1, BinaryOperation::kGreaterThan}}};
  const JitPackedLayout layouts[] = {{5, true}, {3, false, true}};
  const uint8_t mapping[] = {0, 1};
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(predicate, {}, mapping));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(predicate, layouts,
                                                       kSinglePackedColumn));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, layouts, std::array<uint8_t, 2>{0, 2}));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{layouts[0], JitPackedLayout{65}}, mapping));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      predicate, std::array<JitPackedLayout, kMaxJitCols + 1>{}, mapping));
}

TEST(JitTest, PackedSelectionSeparatesLayoutsAndOperandMappings) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar predicate{{{kInput, 0},
                              {kInput, 1},
                              {kBinary, 0, 1, BinaryOperation::kGreaterThan}}};
  JitPackedLayout layouts[] = {{5, true}, {3, false, true}};
  const uint8_t mapping[] = {0, 1};
  const uint8_t swapped[] = {1, 0};
  auto forward =
      JitInt64Kernels::CompilePackedSelection(predicate, layouts, mapping);
  auto reverse =
      JitInt64Kernels::CompilePackedSelection(predicate, layouts, swapped);
  layouts[1].dictionary = false;
  auto direct =
      JitInt64Kernels::CompilePackedSelection(predicate, layouts, mapping);
  ASSERT_TRUE(forward);
  ASSERT_TRUE(reverse);
  ASSERT_TRUE(direct);

  // Distinct bit starts and orders. NULL masks start at logical row zero.
  // a = [2, NULL, 1, 3, 7, -2], b = [1, 4, 4, NULL, 7, 1].
  const auto a = PackUnsignedCodes(
      std::array<uint64_t, 7>{31, 7, 10, 6, 8, 12, 3}, 5, true);
  const auto b =
      PackUnsignedCodes(std::array<uint64_t, 8>{7, 7, 0, 1, 1, 7, 2, 0}, 3);
  const uint8_t null_a[] = {0, 1, 0, 0, 0, 0};
  const uint8_t null_b[] = {0, 0, 0, 1, 0, 0};
  const int64_t values[] = {1, 4, 7};
  uint8_t dict[sizeof(values)];
  std::memcpy(dict, values, sizeof(values));
  JitPackedInput inputs[] = {{a, 1, null_a, -5}, {b, 2, null_b, 0, dict}};
  uint32_t rows[7]{0, 0, 0, 0, 0, 0, UINT32_MAX};

  ASSERT_EQ(forward->RunPackedSelection(inputs, 6, nullptr, rows), 1U);
  EXPECT_EQ(rows[0], 0U);
  ASSERT_EQ(reverse->RunPackedSelection(inputs, 6, nullptr, rows), 2U);
  EXPECT_EQ(rows[0], 2U);
  EXPECT_EQ(rows[1], 5U);
  EXPECT_EQ(direct->RunPackedSelection(inputs, 6, nullptr, rows), UINT64_MAX);
  inputs[1].dictionary = {};
  ASSERT_EQ(direct->RunPackedSelection(inputs, 6, nullptr, rows), 2U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(rows[1], 4U);
  EXPECT_EQ(rows[6], UINT32_MAX);

  inputs[1].dictionary = dict;
  EXPECT_EQ(
      forward->RunPackedSelection(std::span(inputs).first(1), 6, nullptr, rows),
      UINT64_MAX);
  for (size_t i : {0U, 1U}) {
    const auto codes = inputs[i].codes;
    inputs[i].codes = codes.first(codes.size() - 1);
    EXPECT_EQ(forward->RunPackedSelection(inputs, 6, nullptr, rows),
              UINT64_MAX);
    inputs[i].codes = codes;
  }
  // Index 7 was harmless behind NULL. Make it live, then restore the mask
  // and truncate the dictionary so the valid index 2 is out of range.
  inputs[1].nulls = nullptr;
  EXPECT_EQ(forward->RunPackedSelection(inputs, 6, nullptr, rows), UINT64_MAX);
  inputs[1].nulls = null_b;
  inputs[1].dictionary = std::span(dict).first(16);
  EXPECT_EQ(forward->RunPackedSelection(inputs, 6, nullptr, rows), UINT64_MAX);
  inputs[1].dictionary = dict;
  inputs[0].base = 10;
  ASSERT_EQ(forward->RunPackedSelection(inputs, 6, nullptr, rows), 4U);
  EXPECT_EQ(rows[3], 5U);
}

TEST(JitTest, PackedSelectionSlicesRespectBitOrderAndRegionEnd) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto predicate = PredicateStage(BinaryOperation::kEquals);
  const std::array<uint64_t, 11> data{
      7, 0, 37, 912, UINT64_MAX, 43, 16, 95, 66, 0x8201020304050606ULL, 3};
  constexpr int64_t base = -31;

  for (uint8_t bits = 1; bits <= 64; ++bits) {
    SCOPED_TRACE(unsigned(bits));
    std::array<uint64_t, data.size()> codes = data;
    for (auto& code : codes) code &= UINT64_MAX >> (64 - bits);
    for (bool msb : {false, true}) {
      SCOPED_TRACE(msb);
      const auto packed = PackUnsignedCodes(codes, bits, msb);
      auto kernel = JitInt64Kernels::CompilePackedSelection(
          predicate, std::array{JitPackedLayout{bits, msb}},
          kSinglePackedColumn);
      ASSERT_TRUE(kernel);
      uint32_t rows[data.size()]{};

      // Hit each possible intra-byte start, ending at the last packed byte.
      for (uint32_t first = 0; first < codes.size(); ++first) {
        const auto n = codes.size() - first;
        const auto literal =
            std::bit_cast<int64_t>(static_cast<uint64_t>(base) + codes[first]);
        const auto found = kernel->RunPackedSelection(
            std::array{JitPackedInput{packed, first, nullptr, base}}, n,
            &literal, rows);
        size_t expected = 0;
        for (size_t i = first; i < codes.size(); ++i) {
          if (codes[i] != codes[first]) continue;
          ASSERT_LT(expected, found);
          EXPECT_EQ(rows[expected++], i - first);
        }
        EXPECT_EQ(found, expected);
        EXPECT_EQ(kernel->RunPackedSelection(
                      std::array{JitPackedInput{
                          std::span(packed).first(packed.size() - 1), first,
                          nullptr, base}},
                      n, &literal, rows),
                  UINT64_MAX);
      }
      const uint8_t nulls[] = {0, 1};
      const auto last =
          std::bit_cast<int64_t>(static_cast<uint64_t>(base) + codes.back());
      EXPECT_EQ(kernel->RunPackedSelection(
                    std::array{JitPackedInput{
                        packed, static_cast<uint32_t>(codes.size() - 2), nulls,
                        base}},
                    2, &last, rows),
                0U);
    }
  }
}

TEST(JitTest, PackedSelectionReadsUnalignedDictionaryAndValidatesLiveCodes) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto predicate = PredicateStage(BinaryOperation::kEquals);
  constexpr int64_t target = -0x102030405060708LL;
  const uint8_t nulls[] = {0, 0, 255, 0, 0};
  const std::array<uint64_t, 6> indices{7, 1, 2, 7, 0, 1};
  uint32_t rows[5]{};

  for (bool msb : {false, true}) {
    SCOPED_TRACE(msb);
    const auto codes = PackUnsignedCodes(indices, 3, msb);
    auto direct = JitInt64Kernels::CompilePackedSelection(
        predicate, std::array{JitPackedLayout{3, msb}}, kSinglePackedColumn);
    auto indirect = JitInt64Kernels::CompilePackedSelection(
        predicate, std::array{JitPackedLayout{3, msb, true}},
        kSinglePackedColumn);
    ASSERT_TRUE(direct);
    ASSERT_TRUE(indirect);
    alignas(8) uint8_t storage[25]{};
    auto entries = std::span(storage).subspan(1);
    auto set = [&](size_t slot, int64_t value) {
      auto* dst = entries.data() + slot * sizeof(value);
      std::memcpy(dst, &value, sizeof(value));
      if (msb && std::endian::native == std::endian::little)
        std::reverse(dst, dst + sizeof(value));
    };
    set(0, INT64_MIN);
    set(1, target);
    set(2, 1);

    JitPackedInput inputs[] = {{codes, 1, nulls, 0}};
    EXPECT_EQ(direct->RunPackedSelection(inputs, 5, &target, rows), 0U);
    inputs[0] = {codes, 1, nulls, 9, entries};
    ASSERT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows), 2U);
    EXPECT_EQ(rows[0], 0U);
    EXPECT_EQ(rows[1], 4U);
    inputs[0] = {codes, 1, nullptr, 0, entries};
    EXPECT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows),
              UINT64_MAX);
    inputs[0].nulls = nulls;
    for (size_t bytes : {23U, 16U}) {
      inputs[0].dictionary = entries.first(bytes);
      EXPECT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows),
                UINT64_MAX);
    }

    set(1, 1);
    set(2, target);
    inputs[0].dictionary = entries;
    ASSERT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows), 1U);
    EXPECT_EQ(rows[0], 1U);
  }
}

TEST(JitTest, PackedSelectionZeroBitDictionaryAllowsEmptyNullSlices) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar predicate{
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kIsNull}}};
  auto kernel = JitInt64Kernels::CompilePackedSelection(
      predicate, std::array{JitPackedLayout{0, true, true}},
      kSinglePackedColumn);
  ASSERT_TRUE(kernel);
  const uint8_t nulls[] = {1, 1, 0};
  uint32_t rows[3]{};

  JitPackedInput inputs[] = {{{}, 7, nulls, 0}};
  ASSERT_EQ(kernel->RunPackedSelection(inputs, 2, nullptr, rows), 2U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(rows[1], 1U);
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 3, nullptr, rows), UINT64_MAX);
  const uint8_t one_entry[8]{};
  inputs[0].dictionary = one_entry;
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 3, nullptr, rows), 2U);
}

TEST(JitTest, BranchlessCompressedForBitPackAllWidthsAndConstant) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const Expression proj_expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd, ColumnValueExp("c"));
  const Expression filter_expr =
      BinaryExpressionExp(proj_expr, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{-50})));

  constexpr size_t kRows = 137;
  constexpr int64_t kConstVal = -17;
  for (const uint8_t bw : std::array<uint8_t, 8>{0, 1, 4, 7, 8, 12, 16, 32}) {
    const int64_t base = (bw % 2 == 0) ? -1000 : 500;
    const uint64_t max_code = bw == 0 ? 0ULL : ((uint64_t{1} << bw) - 1ULL);
    std::vector<uint64_t> codes(kRows);
    std::vector<int64_t> logical_a(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      codes[i] = bw == 0
                     ? 0ULL
                     : ((static_cast<uint64_t>(i) * 2654435761ULL) & max_code);
      logical_a[i] =
          static_cast<int64_t>(static_cast<uint64_t>(base) + codes[i]);
    }
    const std::vector<uint8_t> packed = PackUnsignedCodes(codes, bw);

    const std::array<JitColumnEncodingSpec, 2> specs{{
        {.encoding = JitColumnEncoding::kForBitPack,
         .bit_width = bw,
         .has_nulls = false},
        {.encoding = JitColumnEncoding::kConstant,
         .bit_width = 64,
         .has_nulls = false},
    }};
    auto jit_proj = JitBranchlessProgram::TryCompile(proj_expr, schema, specs);
    auto jit_filt =
        JitBranchlessProgram::TryCompile(filter_expr, schema, specs);
    if (!(jit_proj.has_value())) {
      FAIL() << "Expected a value for jit_proj"
             << "bw=" << static_cast<int>(bw);
    }
    if (!(jit_filt.has_value())) {
      FAIL() << "Expected a value for jit_filt"
             << "bw=" << static_cast<int>(bw);
    }

    const std::array<JitColumnInput, 2> inputs{{
        {.has_nulls = false,
         .encoding = JitColumnEncoding::kForBitPack,
         .bit_width = bw,
         .base_value = base,
         .packed_codes = packed.empty() ? nullptr : packed.data()},
        {.has_nulls = false,
         .encoding = JitColumnEncoding::kConstant,
         .bit_width = 64,
         .base_value = kConstVal},
    }};
    std::vector<int64_t> out_vals(kRows, 0);
    std::vector<uint8_t> out_nulls(kRows, 1);
    std::vector<uint8_t> out_keep(kRows, 0);
    bool any_null = true;

    ASSERT_TRUE(jit_proj->Evaluate(inputs, kRows, out_vals.data(),
                                   out_nulls.data(), &any_null));
    ASSERT_TRUE(jit_filt->Filter(inputs, kRows, out_keep.data()));

    EXPECT_FALSE(any_null);
    for (size_t i = 0; i < kRows; ++i) {
      const Row row({Value(logical_a[i]), Value(kConstVal)});
      const Value expected_proj = proj_expr->TryEvaluate(row, schema).Value();
      const Value expected_filt = filter_expr->TryEvaluate(row, schema).Value();
      EXPECT_EQ(out_nulls[i], 0U);
      EXPECT_EQ(out_vals[i], expected_proj.value.int_value)
          << "bw=" << static_cast<int>(bw) << " row=" << i;
      EXPECT_EQ(out_keep[i] != 0, expected_filt.Truthy())
          << "bw=" << static_cast<int>(bw) << " row=" << i;
    }
  }
}

TEST(JitTest, BranchlessCompressedDictInt64AllWidthsAndBoundsCheck) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const Schema schema("t", {Column("d", ValueType::kInt64)});
  const Expression expr =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{7})));
  const std::vector<int64_t> dict_vals = {-500, -10, 0, 42, 999, 123456};
  constexpr size_t kRows = 95;

  for (const uint8_t bw : std::array<uint8_t, 5>{5, 8, 11, 16, 32}) {
    std::vector<uint64_t> codes(kRows);
    std::vector<uint8_t> nulls(kRows, 0);
    for (size_t i = 0; i < kRows; ++i) {
      if (i % 7 == 0) {
        nulls[i] = 1;
        // Intentionally store an out-of-bounds code on NULL rows (e.g. 0xFF
        // for 8-bit) to verify NULL rows never fault or read out of bounds.
        codes[i] = bw == 8 ? 0xFFU : static_cast<uint64_t>(dict_vals.size());
      } else {
        codes[i] = i % dict_vals.size();
      }
    }
    const std::vector<uint8_t> packed = PackUnsignedCodes(codes, bw);
    const std::array<JitColumnEncodingSpec, 1> specs{{
        {.encoding = JitColumnEncoding::kDictInt64,
         .bit_width = bw,
         .has_nulls = true},
    }};
    auto jit = JitBranchlessProgram::TryCompile(expr, schema, specs);
    if (!(jit.has_value())) {
      FAIL() << "Expected a value for jit" << "bw=" << static_cast<int>(bw);
    }

    const std::array<JitColumnInput, 1> inputs{{
        {.nulls = nulls.data(),
         .has_nulls = true,
         .encoding = JitColumnEncoding::kDictInt64,
         .bit_width = bw,
         .packed_codes = packed.data(),
         .dict_values = dict_vals.data(),
         .dict_size = dict_vals.size()},
    }};
    std::vector<int64_t> out_vals(kRows, 0);
    std::vector<uint8_t> out_nulls(kRows, 0);
    bool any_null = false;

    ASSERT_TRUE(jit->Evaluate(inputs, kRows, out_vals.data(), out_nulls.data(),
                              &any_null));
    EXPECT_TRUE(any_null);
    for (size_t i = 0; i < kRows; ++i) {
      if (nulls[i] != 0) {
        EXPECT_EQ(out_nulls[i], 1U);
      } else {
        EXPECT_EQ(out_nulls[i], 0U);
        EXPECT_EQ(out_vals[i], dict_vals[codes[i]] + 7);
      }
    }

    // Non-NULL row with out-of-bounds code must return false (error).
    std::vector<uint64_t> bad_codes = codes;
    std::vector<uint8_t> bad_nulls = nulls;
    bad_nulls[3] = 0;
    bad_codes[3] = dict_vals.size();
    const std::vector<uint8_t> bad_packed = PackUnsignedCodes(bad_codes, bw);
    const std::array<JitColumnInput, 1> bad_inputs{{
        {.nulls = bad_nulls.data(),
         .has_nulls = true,
         .encoding = JitColumnEncoding::kDictInt64,
         .bit_width = bw,
         .packed_codes = bad_packed.data(),
         .dict_values = dict_vals.data(),
         .dict_size = dict_vals.size()},
    }};
    EXPECT_FALSE(jit->Evaluate(bad_inputs, kRows, out_vals.data(),
                               out_nulls.data(), &any_null));
  }
}

TEST(JitTest, BranchlessCompressedMixedEncodingNullsOverflowAndDivByZero) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const Schema schema("t", {Column("for_col", ValueType::kInt64),
                            Column("dict_col", ValueType::kInt64),
                            Column("const_col", ValueType::kInt64),
                            Column("flat_col", ValueType::kInt64)});
  // (for_col * 3 + dict_col) > const_col AND flat_col != 0
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(
              BinaryExpressionExp(ColumnValueExp("for_col"),
                                  BinaryOperation::kMultiply,
                                  ConstantValueExp(Value(int64_t{3}))),
              BinaryOperation::kAdd, ColumnValueExp("dict_col")),
          BinaryOperation::kGreaterThan, ColumnValueExp("const_col")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("flat_col"),
                          BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{0}))));

  const std::array<JitColumnEncodingSpec, 4> specs{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 7,
       .has_nulls = true},
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .has_nulls = true},
      {.encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .has_nulls = false},
      {.encoding = JitColumnEncoding::kFlat,
       .bit_width = 64,
       .has_nulls = true},
  }};
  auto jit = JitBranchlessProgram::TryCompile(pred, schema, specs);
  if (!(jit.has_value())) {
    FAIL() << "Expected a value for jit";
  }

  constexpr size_t kRows = 200;
  constexpr int64_t kForBase = -60;
  constexpr int64_t kConstVal = 15;
  const std::vector<int64_t> dict_vals = {-20, 0, 10, 50, 120};
  std::vector<uint64_t> for_codes(kRows);
  std::vector<uint8_t> for_nulls(kRows, 0);
  std::vector<uint8_t> dict_codes(kRows);
  std::vector<uint8_t> dict_nulls(kRows, 0);
  std::vector<int64_t> flat_vals(kRows);
  std::vector<uint8_t> flat_nulls(kRows, 0);
  for (size_t i = 0; i < kRows; ++i) {
    for_codes[i] = i % 120;
    for_nulls[i] = (i % 13 == 0) ? 1 : 0;
    dict_nulls[i] = (i % 11 == 0) ? 1 : 0;
    dict_codes[i] =
        dict_nulls[i] != 0 ? 0xFFU : static_cast<uint8_t>(i % dict_vals.size());
    flat_vals[i] = (i % 5 == 0) ? 0 : static_cast<int64_t>(i) - 50;
    flat_nulls[i] = (i % 17 == 0) ? 1 : 0;
  }
  const std::vector<uint8_t> for_packed = PackUnsignedCodes(for_codes, 7);

  const std::array<JitColumnInput, 4> inputs{{
      {.nulls = for_nulls.data(),
       .has_nulls = true,
       .encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 7,
       .base_value = kForBase,
       .packed_codes = for_packed.data()},
      {.nulls = dict_nulls.data(),
       .has_nulls = true,
       .encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .packed_codes = dict_codes.data(),
       .dict_values = dict_vals.data(),
       .dict_size = dict_vals.size()},
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .base_value = kConstVal},
      {.values = flat_vals.data(),
       .nulls = flat_nulls.data(),
       .has_nulls = true,
       .encoding = JitColumnEncoding::kFlat,
       .bit_width = 64},
  }};
  std::vector<uint8_t> out_keep(kRows, 0);
  std::vector<int64_t> out_vals(kRows, 0);
  std::vector<uint8_t> out_nulls(kRows, 0);
  bool any_null = false;

  ASSERT_TRUE(jit->Filter(inputs, kRows, out_keep.data()));
  ASSERT_TRUE(jit->Evaluate(inputs, kRows, out_vals.data(), out_nulls.data(),
                            &any_null));

  for (size_t i = 0; i < kRows; ++i) {
    const Row row({
        for_nulls[i] != 0
            ? Value()
            : Value(kForBase + static_cast<int64_t>(for_codes[i])),
        dict_nulls[i] != 0 ? Value() : Value(dict_vals[dict_codes[i]]),
        Value(kConstVal),
        flat_nulls[i] != 0 ? Value() : Value(flat_vals[i]),
    });
    const Value ast = pred->TryEvaluate(row, schema).Value();
    EXPECT_EQ(out_keep[i] != 0, !ast.IsNull() && ast.Truthy()) << "row=" << i;
    EXPECT_EQ(out_nulls[i] != 0, ast.IsNull()) << "row=" << i;
    if (!ast.IsNull()) {
      EXPECT_EQ(out_vals[i], ast.value.int_value) << "row=" << i;
    }
  }

  // Overflow parity: INT64_MAX + 1 via kConstant + kForBitPack must fail.
  const Expression add_expr =
      BinaryExpressionExp(ColumnValueExp("for_col"), BinaryOperation::kAdd,
                          ColumnValueExp("const_col"));
  const std::array<JitColumnEncodingSpec, 4> ovf_specs{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .has_nulls = false},
      {},
      {.encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .has_nulls = false},
      {},
  }};
  auto jit_ovf = JitBranchlessProgram::TryCompile(add_expr, schema, ovf_specs);
  if (!(jit_ovf.has_value())) {
    FAIL() << "Expected a value for jit_ovf";
  }
  const std::array<uint8_t, 2> one_codes{0, 1};
  const std::array<JitColumnInput, 2> ovf_inputs{{
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .base_value = std::numeric_limits<int64_t>::max(),
       .packed_codes = one_codes.data()},
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .base_value = 0},
  }};
  // base = INT64_MAX, code[1] = 1 wraps in FOR, then adding const=1 overflows.
  const std::array<JitColumnInput, 2> ovf_inputs2{{
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .base_value = std::numeric_limits<int64_t>::max() - 1,
       .packed_codes = one_codes.data()},
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .base_value = 1},
  }};
  std::array<int64_t, 2> ovf_vals{};
  std::array<uint8_t, 2> ovf_nulls{};
  EXPECT_TRUE(jit_ovf->Evaluate(ovf_inputs, 1, ovf_vals.data(),
                                ovf_nulls.data(), &any_null));
  EXPECT_FALSE(jit_ovf->Evaluate(ovf_inputs2, 2, ovf_vals.data(),
                                 ovf_nulls.data(), &any_null));

  // Div/mod-by-zero parity via kDictInt64 containing 0.
  const Expression mod_expr =
      BinaryExpressionExp(ColumnValueExp("for_col"), BinaryOperation::kModulo,
                          ColumnValueExp("dict_col"));
  const std::array<JitColumnEncodingSpec, 4> mod_specs{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .has_nulls = false},
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .has_nulls = false},
      {},
      {},
  }};
  auto jit_mod = JitBranchlessProgram::TryCompile(mod_expr, schema, mod_specs);
  if (!(jit_mod.has_value())) {
    FAIL() << "Expected a value for jit_mod";
  }
  const std::array<uint8_t, 2> mod_for_codes{10, 20};
  const std::array<uint8_t, 2> mod_dict_codes{2, 1};  // dict_vals[1] == 0
  const std::array<JitColumnInput, 2> mod_inputs{{
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .base_value = 0,
       .packed_codes = mod_for_codes.data()},
      {.has_nulls = false,
       .encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .packed_codes = mod_dict_codes.data(),
       .dict_values = dict_vals.data(),
       .dict_size = dict_vals.size()},
  }};
  EXPECT_FALSE(jit_mod->Evaluate(mod_inputs, 2, ovf_vals.data(),
                                 ovf_nulls.data(), &any_null));
}

TEST(JitTest, BranchlessCompressedCacheKeyIsolation) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Expression expr =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{10})));

  const std::array<JitColumnEncodingSpec, 1> flat_spec{{
      {.encoding = JitColumnEncoding::kFlat,
       .bit_width = 64,
       .has_nulls = true},
  }};
  const std::array<JitColumnEncodingSpec, 1> const_spec{{
      {.encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .has_nulls = false},
  }};
  const std::array<JitColumnEncodingSpec, 1> for8_spec{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .has_nulls = false},
  }};
  const std::array<JitColumnEncodingSpec, 1> for12_spec{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 12,
       .has_nulls = false},
  }};
  const std::array<JitColumnEncodingSpec, 1> dict8_spec{{
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .has_nulls = false},
  }};

  auto p_flat = JitBranchlessProgram::TryCompile(expr, schema, flat_spec);
  auto p_const = JitBranchlessProgram::TryCompile(expr, schema, const_spec);
  auto p_for8 = JitBranchlessProgram::TryCompile(expr, schema, for8_spec);
  auto p_for12 = JitBranchlessProgram::TryCompile(expr, schema, for12_spec);
  auto p_dict8 = JitBranchlessProgram::TryCompile(expr, schema, dict8_spec);
  if (!(p_flat && p_const && p_for8 && p_for12 && p_dict8)) {
    FAIL() << "Expected a value for p_flat && p_const && p_for8 && p_for12 && "
              "p_dict8";
  }

  EXPECT_EQ(p_flat->ColumnEncodings()[0], flat_spec[0]);
  EXPECT_EQ(p_const->ColumnEncodings()[0], const_spec[0]);
  EXPECT_EQ(p_for8->ColumnEncodings()[0], for8_spec[0]);
  EXPECT_EQ(p_for12->ColumnEncodings()[0], for12_spec[0]);
  EXPECT_EQ(p_dict8->ColumnEncodings()[0], dict8_spec[0]);

  const std::array<int64_t, 3> flat_v{1, 2, 3};
  const std::array<uint8_t, 3> for8_c{1, 2, 3};
  const std::vector<uint8_t> for12_c =
      PackUnsignedCodes(std::array<uint64_t, 3>{100, 200, 300}, 12);
  const std::array<int64_t, 3> dict_v{1000, 2000, 3000};
  const std::array<uint8_t, 3> dict_c{2, 0, 1};
  std::array<int64_t, 3> out{};
  std::array<uint8_t, 3> nulls{};

  const std::array<JitColumnInput, 1> in_flat{{{.values = flat_v.data()}}};
  const std::array<JitColumnInput, 1> in_const{{
      {.encoding = JitColumnEncoding::kConstant, .base_value = 42},
  }};
  const std::array<JitColumnInput, 1> in_for8{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 8,
       .base_value = 50,
       .packed_codes = for8_c.data()},
  }};
  const std::array<JitColumnInput, 1> in_for12{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 12,
       .base_value = -50,
       .packed_codes = for12_c.data()},
  }};
  const std::array<JitColumnInput, 1> in_dict8{{
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .packed_codes = dict_c.data(),
       .dict_values = dict_v.data(),
       .dict_size = dict_v.size()},
  }};

  ASSERT_TRUE(p_flat->Evaluate(in_flat, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(out, (std::array<int64_t, 3>{11, 12, 13}));
  ASSERT_TRUE(
      p_const->Evaluate(in_const, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(out, (std::array<int64_t, 3>{52, 52, 52}));
  ASSERT_TRUE(p_for8->Evaluate(in_for8, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(out, (std::array<int64_t, 3>{61, 62, 63}));
  ASSERT_TRUE(
      p_for12->Evaluate(in_for12, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(out, (std::array<int64_t, 3>{60, 160, 260}));
  ASSERT_TRUE(
      p_dict8->Evaluate(in_dict8, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(out, (std::array<int64_t, 3>{3010, 1010, 2010}));
}

TEST(JitTest, StageFilterProjectParityAndNullHandling) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto x = ColumnValueExp("x"), y = ColumnValueExp("y");
  auto pred = BinaryExpressionExp(
      BinaryExpressionExp(x, Op::kGreaterThan, ConstantValueExp(Value(5))),
      Op::kAnd,
      BinaryExpressionExp(y, Op::kNotEquals, ConstantValueExp(Value(0))));
  auto e0 = BinaryExpressionExp(
      BinaryExpressionExp(x, Op::kMultiply, ConstantValueExp(Value(2))),
      Op::kAdd, ConstantValueExp(Value(1)));
  auto e1 = BinaryExpressionExp(y, Op::kSubtract, x);
  const auto filter = JitBranchlessProgram::TryCompile(pred, schema);
  const auto first = JitBranchlessProgram::TryCompile(e0, schema);
  const auto second = JitBranchlessProgram::TryCompile(e1, schema);
  ASSERT_TRUE(filter && first && second);
  const std::array<int64_t, 8> xs{3, 10, 7, 20, 6, 0, 15, 8};
  const std::array<int64_t, 8> ys{5, 0, 9, 30, 4, 1, 99, -2};
  const std::array<uint8_t, 8> nx{0, 0, 1, 0, 0, 0, 0, 0};
  const std::array<uint8_t, 8> ny{0, 0, 0, 0, 1, 0, 0, 0};
  const std::array<JitColumnInput, 2> cols{{
      {.values = xs.data(), .nulls = nx.data(), .has_nulls = true},
      {.values = ys.data(), .nulls = ny.data(), .has_nulls = true},
  }};
  DataChunk input(schema);
  for (size_t i = 0; i < xs.size(); ++i)
    input.Append(
        Row({nx[i] ? Value() : Value(xs[i]), ny[i] ? Value() : Value(ys[i])}));

  std::array<uint8_t, 8> keep{};
  ASSERT_TRUE(filter->Filter(cols, xs.size(), keep.data()));
  std::vector<uint32_t> rows;
  for (uint32_t i = 0; i < xs.size(); ++i) {
    auto expected = pred->Evaluate(input.RowAt(i), schema);
    ASSERT_EQ(keep[i], !expected.IsNull() && expected.Truthy());
    if (keep[i]) rows.push_back(i);
  }

  for (bool selected : {false, true}) {
    if (selected) {
      input.SetSelection(rows);
      input.MaterializeSelection();
    }
    ColumnVector a, b;
    ASSERT_TRUE(TryEvaluateChunkWithJit(*first, input, &a));
    ASSERT_TRUE(TryEvaluateChunkWithJit(*second, input, &b));
    ASSERT_EQ(input.Size(), selected ? 3U : 8U);
    for (size_t i = 0; i < input.Size(); ++i) {
      const auto row = input.RowAt(i);
      EXPECT_EQ(a.ValueAt(i), e0->Evaluate(row, schema));
      EXPECT_EQ(b.ValueAt(i), e1->Evaluate(row, schema));
    }
  }
}

TEST(JitTest, StageFilterProjectSelectedRowErrorSemantics) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Op = BinaryOperation;
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto mod = JitBranchlessProgram::TryCompile(
      BinaryExpressionExp(ConstantValueExp(Value(10)), Op::kModulo,
                          ColumnValueExp("x")),
      schema);
  ASSERT_TRUE(mod);
  const std::array<int64_t, 4> xs{0, 3, 0, 4};
  std::array<uint32_t, 4> rows{};

  for (auto op : {Op::kNotEquals, Op::kGreaterThanEquals}) {
    auto filter = JitInt64Kernels::CompileSelection(PredicateStage(op));
    ASSERT_TRUE(filter);
    const LambScalar::Input column{xs.data(), nullptr};
    const int64_t zero = 0;
    auto count =
        filter->RunSelection(&column, &zero, nullptr, xs.size(), rows.data());
    ASSERT_LE(count, xs.size());
    DataChunk input(schema);
    for (auto x : xs) input.Append(Row({Value(x)}));
    input.SetSelection(std::span(rows).first(count));
    input.MaterializeSelection();
    ColumnVector result;
    const bool ok = TryEvaluateChunkWithJit(*mod, input, &result);

    if (op == Op::kNotEquals) {
      ASSERT_TRUE(ok);
      ASSERT_EQ(result.Size(), 2U);
      EXPECT_EQ(result.ValueAt(0), Value(1));
      EXPECT_EQ(result.ValueAt(1), Value(2));
    } else {
      ASSERT_EQ(count, xs.size());
      EXPECT_FALSE(ok);
    }
  }

  const auto condition = PredicateStage(Op::kLessThan);
  auto add = JitInt64Kernels::CompileStage(AffineStage(), &condition);
  ASSERT_TRUE(add);
  std::array<int64_t, 4> out{};
  std::array<uint64_t, 1> nulls{};
  auto run = [&](int64_t literal) {
    const LambScalar::Input column{xs.data(), nullptr};
    const int64_t literals[] = {1, INT64_MAX};
    return add->RunStage(&column, literals, nullptr, xs.size(), out.data(),
                         nulls.data(), &column, &literal, rows.data());
  };

  ASSERT_EQ(run(1), 2U);
  EXPECT_EQ(out[0], INT64_MAX);
  EXPECT_EQ(out[1], INT64_MAX);
  EXPECT_EQ(run(4), UINT64_MAX);
}

TEST(JitTest, StageFilterProjectCompressedEncodingsAndCacheIsolation) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Op = BinaryOperation;
  using Enc = JitColumnEncoding;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  auto a = ColumnValueExp("a"), b = ColumnValueExp("b");
  auto pred =
      BinaryExpressionExp(a, Op::kGreaterThan, ConstantValueExp(Value(100)));
  auto e0 = BinaryExpressionExp(b, Op::kAdd, ColumnValueExp("c"));
  auto e1 = BinaryExpressionExp(a, Op::kSubtract, b);
  const std::array<JitColumnEncodingSpec, 3> specs{{
      {.encoding = Enc::kForBitPack, .bit_width = 12, .has_nulls = false},
      {.encoding = Enc::kDictInt64, .bit_width = 8, .has_nulls = true},
      {.encoding = Enc::kConstant, .has_nulls = false},
  }};
  const auto filter = JitBranchlessProgram::TryCompile(pred, schema, specs);
  const auto first = JitBranchlessProgram::TryCompile(e0, schema, specs);
  const auto second = JitBranchlessProgram::TryCompile(e1, schema, specs);
  const auto flat = JitBranchlessProgram::TryCompile(e1, schema);
  ASSERT_TRUE(filter && first && second && flat);
  EXPECT_EQ(second->ColumnEncodings()[0], specs[0]);
  EXPECT_EQ(flat->ColumnEncodings()[0].encoding, Enc::kFlat);
  const auto packed =
      PackUnsignedCodes(std::array<uint64_t, 3>{0, 100, 200}, 12);
  const JitColumnInput amounts{.encoding = Enc::kForBitPack,
                               .bit_width = 12,
                               .base_value = 50,
                               .packed_codes = packed.data()};
  const std::array<int64_t, 2> dict{10, 20};
  std::array<uint8_t, 3> codes{99, 1, 0}, keep{}, inactive{}, nulls{};
  std::array<int64_t, 3> out{};

  ASSERT_TRUE(filter->Filter(std::span(&amounts, 1), 3, keep.data()));
  ASSERT_EQ(keep, (std::array<uint8_t, 3>{0, 1, 1}));
  // An inactive dictionary lane must not cause a bounds failure. Keep
  // its invalid code in the physical input while testing both expressions.
  for (size_t i = 0; i < keep.size(); ++i) inactive[i] = !keep[i];
  const JitColumnInput keys{.nulls = inactive.data(),
                            .has_nulls = true,
                            .encoding = Enc::kDictInt64,
                            .bit_width = 8,
                            .packed_codes = codes.data(),
                            .dict_values = dict.data(),
                            .dict_size = dict.size()};
  const std::array<JitColumnInput, 2> bc{
      keys, JitColumnInput{.encoding = Enc::kConstant, .base_value = 7}};
  const std::array<JitColumnInput, 2> ab{amounts, keys};

  ASSERT_TRUE(first->Evaluate(bc, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(nulls, inactive);
  EXPECT_EQ(out[1], 27);
  EXPECT_EQ(out[2], 17);
  ASSERT_TRUE(second->Evaluate(ab, 3, out.data(), nulls.data(), nullptr));
  EXPECT_EQ(nulls, inactive);
  EXPECT_EQ(out[1], 130);
  EXPECT_EQ(out[2], 240);
  inactive[0] = 0;
  EXPECT_FALSE(first->Evaluate(bc, 3, out.data(), nulls.data(), nullptr));
  inactive[0] = 1;
  codes[1] = dict.size();
  EXPECT_FALSE(second->Evaluate(ab, 3, out.data(), nulls.data(), nullptr));
}

TEST(JitTest, SelectedGroupAggregatesAcrossChunksPreserveWideSum) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Kind = JitStageAggKind;
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto select =
      JitInt64Kernels::CompileSelection(PredicateStage(Op::kGreaterThan));
  ASSERT_TRUE(select);
  const auto x = ColumnValueExp("x"), y = ColumnValueExp("y");
  const auto triple =
      BinaryExpressionExp(x, Op::kMultiply, ConstantValueExp(Value(3)));
  const auto sum = BytecodeCompiler::Compile(
      BinaryExpressionExp(triple, Op::kAdd, y), schema);
  const auto min = BytecodeCompiler::Compile(
      BinaryExpressionExp(x, Op::kSubtract, y), schema);
  const auto max =
      BytecodeCompiler::Compile(BinaryExpressionExp(x, Op::kAdd, y), schema);
  ASSERT_TRUE(sum && min && max);
  const JitGroupAggSpec specs[] = {{.kind = Kind::kCountStar},
                                   {.kind = Kind::kCountExpr, .nullable = true},
                                   {.kind = Kind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true},
                                   {.kind = Kind::kMinInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true},
                                   {.kind = Kind::kMaxInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  JitGroupAggSlot slots[5]{};
  uint8_t tags[5]{};

  EXPECT_EQ(kernel->Execute(nullptr, 0, nullptr, nullptr, slots, tags), 0U);
  for (const auto& slot : slots) {
    EXPECT_EQ(slot.count, 0);
    EXPECT_EQ(slot.value, 0);
  }

  auto apply = [&](DataChunk& batch, size_t selected, size_t committed) {
    const uint64_t valid = 0;
    auto bits = [&](const ColumnVector& col) {
      return col.NullBitmap().empty() ? &valid : col.NullBitmap().data();
    };
    const auto& key = batch.ColumnAt(0);
    const auto& payload = batch.ColumnAt(1);
    uint32_t rows[4]{}, groups[4]{};
    const LambScalar::Input column{key.IntegerData().data(), bits(key)};
    const int64_t literal = 5;
    const auto count =
        select->RunSelection(&column, &literal, nullptr, batch.Size(), rows);
    ASSERT_EQ(count, selected);
    batch.SetSelection(std::span(rows, selected));
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, sums, sum->TryEvaluateBatch(batch));
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, mins, min->TryEvaluateBatch(batch));
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, maxs, max->TryEvaluateBatch(batch));
    const int64_t* values[] = {nullptr, nullptr, sums.IntegerData().data(),
                               mins.IntegerData().data(),
                               maxs.IntegerData().data()};
    const uint64_t* nulls[] = {nullptr, bits(payload), bits(sums), bits(mins),
                               bits(maxs)};

    EXPECT_EQ(
        kernel->Execute(groups, selected, values, nulls, slots, tags, rows),
        committed);
  };
  DataChunk first(schema), second(schema), overflow(schema);
  first.Append(Row({Value(2), Value(1)}));
  first.Append(Row({Value(10), Value(4)}));
  first.Append(Row({Value(8), Value()}));
  first.Append(Row({Value(), Value(2)}));
  second.Append(Row({Value(20), Value(-5)}));
  second.Append(Row({Value(7), Value(3)}));
  second.Append(Row({Value(5), Value(100)}));
  overflow.Append(Row({Value(10), Value(INT64_MAX - 50)}));

  apply(first, 2, 2);
  apply(second, 2, 2);
  apply(overflow, 1, 1);

  EXPECT_EQ(slots[0].count, 5);
  EXPECT_EQ(slots[1].count, 4);
  EXPECT_EQ(slots[2].IntTotal(),
            platform::Int128{INT64_MAX} - 20 + 34 + 55 + 24);
  EXPECT_EQ(slots[3].value, 60 - INT64_MAX);
  EXPECT_EQ(slots[4].value, INT64_MAX - 40);
  for (size_t i = 2; i < 5; ++i) {
    EXPECT_EQ(slots[i].count, 4);
    EXPECT_EQ(tags[i], 1);
  }
}

TEST(JitTest, FilterUsesTypedTruthAndCachePreservesOutputType) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  for (const auto type :
       {ValueType::kInt64, ValueType::kDate, ValueType::kDouble}) {
    SCOPED_TRACE(static_cast<int>(type));
    const Schema schema("t", {Column("x", type)});
    const auto bc = BytecodeCompiler::Compile(ColumnValueExp("x"), schema);
    ASSERT_TRUE(bc);
    const auto jit = JitBranchlessProgram::Compile(*bc, schema);
    ASSERT_TRUE(jit);
    EXPECT_EQ(jit->ResultType(), type);
    const bool dbl = type == ValueType::kDouble;
    const std::array<int64_t, 4> values{
        0, dbl ? std::bit_cast<int64_t>(-0.0) : 1,
        dbl ? std::bit_cast<int64_t>(std::numeric_limits<double>::quiet_NaN())
            : 2,
        3};
    const std::array<uint8_t, 4> nulls{0, 0, 0, 1};
    const std::array<JitColumnInput, 1> cols{
        {{.values = values.data(), .nulls = nulls.data(), .has_nulls = true}}};
    std::array<uint8_t, 4> keep{}, out_nulls{};
    std::array<int64_t, 4> out{};

    ASSERT_TRUE(jit->Filter(cols, values.size(), keep.data()));
    ASSERT_TRUE(jit->Evaluate(cols, values.size(), out.data(), out_nulls.data(),
                              nullptr));
    EXPECT_EQ(out_nulls, nulls);
    const std::array<uint8_t, 4> expected{type == ValueType::kDate, !dbl, 1, 0};
    EXPECT_EQ(keep, expected);
    for (size_t i = 0; i < expected.size(); ++i) {
      if (!nulls[i]) EXPECT_EQ(out[i], values[i]);
    }
  }
}

TEST(JitTest, CounterFailurePreservesTheCommittedPrefixAcrossSlots) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Kind = JitStageAggKind;
  const JitGroupAggSpec specs[] = {
      {.kind = Kind::kCountStar},
      {.kind = Kind::kMinInt64, .meta_kind_byte = 1},
      {.kind = Kind::kCountExpr, .nullable = true}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0};
  const int64_t data[] = {5, 1};
  const int64_t* values[] = {nullptr, data, nullptr};
  const uint64_t missing = 1;
  const uint64_t* nulls[] = {nullptr, nullptr, &missing};
  JitGroupAggSlot slots[] = {{}, {}, {.count = INT64_MAX, .value = 0}};
  uint8_t tags[3]{};

  const size_t done = kernel->Execute(groups, 2, values, nulls, slots, tags);

  EXPECT_EQ(done, 1U);
  EXPECT_EQ(slots[0].count, 1);
  EXPECT_EQ(slots[1].count, 1);
  EXPECT_EQ(slots[1].value, 5);
  EXPECT_EQ(tags[1], 1);
  EXPECT_EQ(slots[2].count, INT64_MAX);
}

TEST(JitTest, GroupSumCancelsIntermediateOverflowAcrossBatches) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0};

  for (const int64_t bound : {INT64_MAX, INT64_MIN}) {
    const int64_t step = bound > 0 ? 1 : -1;
    const int64_t cancel[] = {step, -step};
    const int64_t* first[] = {&bound};
    const int64_t* next[] = {cancel};
    JitGroupAggSlot slot{};
    uint8_t tag{};

    ASSERT_EQ(kernel->Execute(groups, 1, first, nullptr, &slot, &tag), 1U);
    ASSERT_EQ(kernel->Execute(groups, 1, next, nullptr, &slot, &tag), 1U);
    EXPECT_EQ(slot.IntTotal(), platform::Int128{bound} + step);
    ASSERT_EQ(
        kernel->Execute(groups, 1, next, nullptr, &slot, &tag, nullptr, 1), 1U);

    EXPECT_EQ(slot.IntTotal(), bound);
    EXPECT_EQ(slot.count, 3);
    EXPECT_EQ(tag, 1);
  }
}

TEST(JitTest, GroupSumPreservesHighWordsAndRollsBackRejectedRows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true},
                                   {.kind = JitStageAggKind::kCountStar}};
  auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t group = 0;
  const uint32_t weight = UINT32_MAX;
  int64_t value = INT64_MAX;
  const int64_t* values[] = {&value, nullptr};
  uint64_t missing = 0;
  const uint64_t* nulls[] = {&missing, nullptr};
  JitGroupAggSlot slots[2]{};
  uint8_t tags[2]{};
  auto run = [&] {
    return kernel->Execute(&group, 1, values, nulls, slots, tags, nullptr, 0,
                           &weight,
                           JitGroupAggKernel::Encoding::kRepresentatives);
  };

  ASSERT_EQ(run(), 1U);
  const auto wide = platform::Int128{INT64_MAX} * weight;
  EXPECT_EQ(slots[0].IntTotal(), wide);
  missing = 1;
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(slots[0].IntTotal(), wide);
  EXPECT_EQ(slots[0].count, weight);

  missing = 0;
  slots[1].count = INT64_MAX;
  value = INT64_MIN;
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(slots[0].IntTotal(), wide);
  EXPECT_EQ(slots[0].count, weight);
  slots[1].count = 0;
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(slots[0].IntTotal(), -platform::Int128{weight});
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(slots[0].IntTotal(), (platform::Int128{INT64_MIN} - 1) * weight);
}

TEST(JitTest, ScalarMergesNullabilityAndMasksInactiveOverflow) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  BytecodeProgram program;
  program.SetResultType(ValueType::kInt64);
  using enum BytecodeOp;
  program.AddInstruction({.opcode = kLoadColumn, .operand = 0});
  program.AddInstruction({.opcode = kJumpIfNotNull, .jump_target = 4});
  program.AddInstruction({.opcode = kPop, .operand = 0});
  program.AddInstruction({.opcode = kLoadColumn, .operand = 1});
  program.AddInstruction({.opcode = kAbs});
  auto jit = JitBranchlessProgram::Compile(program, schema);
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  ASSERT_TRUE(jit);
  const std::array<int64_t, 3> x{7, 0, 0};
  const std::array<int64_t, 3> y{std::numeric_limits<int64_t>::min(), -9, 0};
  std::array<uint8_t, 3> xn{0, 1, 1};
  const std::array<uint8_t, 3> yn{0, 0, 1};
  const std::array<JitColumnInput, 2> cols{
      {{.values = x.data(), .nulls = xn.data(), .has_nulls = true},
       {.values = y.data(), .nulls = yn.data(), .has_nulls = true}}};
  std::array<int64_t, 3> values{};
  std::array<uint8_t, 3> nulls{};
  bool any = false;

  ASSERT_TRUE(jit->Evaluate(cols, 3, values.data(), nulls.data(), &any));

  EXPECT_EQ(values[0], 7);
  EXPECT_EQ(values[1], 9);
  EXPECT_TRUE(any);
  EXPECT_EQ(nulls, (std::array<uint8_t, 3>{0, 0, 1}));
  xn[0] = 1;
  EXPECT_FALSE(jit->Evaluate(cols, 3, values.data(), nulls.data(), &any));
}

TEST(JitTest, ScalarThreeWayMergeKeepsOnlyActivePoppedErrors) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT unavailable";
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
            Column("z", ValueType::kInt64)});
  BytecodeProgram program;
  program.SetResultType(ValueType::kInt64);
  using enum BytecodeOp;
  // COALESCE(x, y, z), checking ABS(z) only on the last arm.
  program.AddInstruction({.opcode = kLoadColumn, .operand = 0});
  program.AddInstruction({.opcode = kJumpIfNotNull, .jump_target = 9});
  program.AddInstruction({.opcode = kPop});
  program.AddInstruction({.opcode = kLoadColumn, .operand = 1});
  program.AddInstruction({.opcode = kJumpIfNotNull, .jump_target = 6});
  program.AddInstruction({.opcode = kPop});
  program.AddInstruction({.opcode = kLoadColumn, .operand = 2});
  program.AddInstruction({.opcode = kDup});
  program.AddInstruction({.opcode = kAbs});
  program.AddInstruction({.opcode = kPop});
  auto jit = JitBranchlessProgram::Compile(program, schema);
  ASSERT_TRUE(jit);
  constexpr auto min = std::numeric_limits<int64_t>::min();
  const std::array<int64_t, 4> x{5, 0, 0, 0}, y{7, 0, 0, 0}, z{min, min, -4, 0};
  const std::array<uint8_t, 4> xn{0, 1, 1, 1}, zn{0, 0, 0, 1};
  std::array<uint8_t, 4> yn{0, 0, 1, 1};
  const std::array<JitColumnInput, 3> cols{
      {{.values = x.data(), .nulls = xn.data(), .has_nulls = true},
       {.values = y.data(), .nulls = yn.data(), .has_nulls = true},
       {.values = z.data(), .nulls = zn.data(), .has_nulls = true}}};
  std::array<int64_t, 4> values{};
  std::array<uint8_t, 4> nulls{}, keep{};
  bool any = false;

  ASSERT_TRUE(jit->Evaluate(cols, 4, values.data(), nulls.data(), &any));
  ASSERT_TRUE(jit->Filter(cols, 4, keep.data()));

  EXPECT_TRUE(any);
  EXPECT_EQ(values[0], 5);
  EXPECT_EQ(values[1], 0);
  EXPECT_EQ(values[2], -4);
  EXPECT_EQ(nulls, (std::array<uint8_t, 4>{0, 0, 0, 1}));
  EXPECT_EQ(keep, (std::array<uint8_t, 4>{1, 0, 1, 0}));
  yn[1] = 1;
  EXPECT_FALSE(jit->Evaluate(cols, 4, values.data(), nulls.data(), &any));
  EXPECT_FALSE(jit->Filter(cols, 4, keep.data()));
}

TEST(JitTest, CacheKeyDistinguishesJumpStrictBoolOperand) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto make_prog = [](uint16_t strict_operand) {
    BytecodeProgram prog;
    prog.SetResultType(ValueType::kInt64);
    prog.AddInstruction(
        BytecodeInstruction{.opcode = BytecodeOp::kLoadColumn, .operand = 0});
    prog.AddInstruction(BytecodeInstruction{.opcode = BytecodeOp::kJumpIfTrue,
                                            .operand = strict_operand,
                                            .jump_target = 3});
    prog.AddInstruction(
        BytecodeInstruction{.opcode = BytecodeOp::kLoadColumn, .operand = 1});
    prog.AddInstruction(BytecodeInstruction{.opcode = BytecodeOp::kBinaryInt64,
                                            .binary = BinaryOperation::kOr});
    return prog;
  };
  const BytecodeProgram lax_prog = make_prog(0);
  const BytecodeProgram strict_prog = make_prog(1);

  auto jit_lax = JitBranchlessProgram::Compile(lax_prog, schema);
  auto jit_strict = JitBranchlessProgram::Compile(strict_prog, schema);
  if (!jit_lax.has_value() || !jit_strict.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 1> a_vals{2};
  const std::array<int64_t, 1> b_vals{0};
  const std::array<JitColumnInput, 2> cols{
      {{.values = a_vals.data()}, {.values = b_vals.data()}}};
  int64_t out_val = 0;
  uint8_t out_null = 0;

  EXPECT_TRUE(
      jit_lax->Evaluate(cols, 1, &out_val, &out_null, nullptr, nullptr));
  EXPECT_FALSE(
      jit_strict->Evaluate(cols, 1, &out_val, &out_null, nullptr, nullptr));

  uint8_t keep = 0;
  EXPECT_TRUE(jit_lax->Filter(cols, 1, &keep));
  EXPECT_FALSE(jit_strict->Filter(cols, 1, &keep));
}

TEST(JitTest, BranchlessEvaluateRejectsAliasedOutputBuffers) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  const auto bc = BytecodeCompiler::Compile(ColumnValueExp("a"), schema,
                                            BytecodeCompiler::Context::kValue);
  if (!(bc.has_value())) {
    FAIL() << "Expected a value for bc";
  }
  auto jit = JitBranchlessProgram::Compile(*bc, schema);
  if (!jit.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 1> a_vals{9};
  const std::array<JitColumnInput, 1> cols{{{.values = a_vals.data()}}};
  int64_t buf = 0;

  EXPECT_FALSE(jit->Evaluate(cols, 1, &buf, reinterpret_cast<uint8_t*>(&buf),
                             nullptr, nullptr));
}

TEST(JitTest, StageFilterProjectReturnsSelectedInputIndices) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const auto condition = PredicateStage(BinaryOperation::kGreaterThan);
  auto kernel = JitInt64Kernels::CompileStage(AffineStage(), &condition);
  ASSERT_TRUE(kernel);
  const std::array<int64_t, 4> values{0, 5, 1, 9};
  std::array<int64_t, 4> output{};
  std::array<uint64_t, 1> nulls{};
  std::array<uint32_t, 4> indices{};

  const LambScalar::Input input{values.data(), nullptr};
  const int64_t literals[] = {1, 0};
  const int64_t literal = 1;
  const auto count =
      kernel->RunStage(&input, literals, nullptr, values.size(), output.data(),
                       nulls.data(), &input, &literal, indices.data());

  ASSERT_EQ(count, 2U);
  EXPECT_EQ(output[0], 5);
  EXPECT_EQ(output[1], 9);
  EXPECT_EQ(indices[0], 1U);
  EXPECT_EQ(indices[1], 3U);
}

TEST(JitTest, CodeReclaimExcludesLazyMetadataFromReleasedBytes) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Registry = jit_detail::JitCacheRegistry;
  auto& cache = Registry::Global();
  auto& budget = ProcessMemoryBudget::Global();
  cache.Reclaim(SIZE_MAX);
  const auto baseline = budget.ColumnarUsed();
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  {
    auto program = JitBranchlessProgram::TryCompile(expr, schema);
    ASSERT_TRUE(program);
  }
  const auto metadata = cache.TotalCachedBytes();
  ASSERT_GT(metadata, 0U);
  EXPECT_EQ(cache.Reclaim(1, Registry::Mode::kReleaseCode), 0U);
  EXPECT_EQ(cache.TotalCachedBytes(), metadata);

  {
    auto program = JitBranchlessProgram::TryCompile(expr, schema);
    ASSERT_TRUE(program);
    const int64_t input = 3;
    std::array<JitColumnInput, 1> columns{{{.values = &input}}};
    int64_t value{};
    uint8_t is_null{};
    bool any_null{};
    ASSERT_TRUE(program->Evaluate(columns, 1, &value, &is_null, &any_null));
    ASSERT_EQ(value, 4);
  }
  const auto code = budget.ColumnarUsed() - baseline;

  ASSERT_GT(code, 0U);
  EXPECT_EQ(cache.TotalCachedBytes(), metadata + code);
  EXPECT_EQ(cache.Reclaim(1, Registry::Mode::kReleaseCode), code);
  EXPECT_EQ(cache.TotalCachedBytes(), 0U);
  EXPECT_EQ(budget.ColumnarUsed(), baseline);
}

TEST(JitTest, PoolPressureSkipsPinnedCodeAndReclaimsNextKernel) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto& cache = jit_detail::JitCacheRegistry::Global();
  auto& budget = ProcessMemoryBudget::Global();
  const auto saved = budget.ColumnarPoolLimit();
  const ScopeExit restore([&] { budget.SetColumnarPoolLimitForTest(saved); });
  cache.Reclaim(SIZE_MAX);
  const auto baseline = budget.ColumnarUsed();
  {
    auto active = JitInt64Kernels::CompileStage(AffineStage());
    ASSERT_TRUE(active.has_value());
    const auto pinned = budget.ColumnarUsed();
    ASSERT_GT(pinned, baseline);
    ASSERT_TRUE(
        JitInt64Kernels::CompileStage(PredicateStage(BinaryOperation::kEquals))
            .has_value());
    const auto both = budget.ColumnarUsed();
    ASSERT_GT(both, pinned);
    budget.SetColumnarPoolLimitForTest(both);

    ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, 1));
    budget.Release(MemoryPoolKind::kColumnar, 1);

    EXPECT_EQ(budget.ColumnarUsed(), pinned);
    EXPECT_EQ(cache.TotalCachedBytes(), pinned - baseline);
    cache.Reclaim(SIZE_MAX);
    EXPECT_EQ(budget.ColumnarUsed(), pinned);
    const int64_t in_val = 5;
    const LambScalar::Input in{&in_val, nullptr};
    const int64_t lits[] = {3, 2};
    int64_t out_val = 0;
    uint64_t out_null = 1;
    ASSERT_EQ(active->RunStage(&in, lits, nullptr, 1, &out_val, &out_null), 1U);
    EXPECT_EQ(out_null, 0U);
    EXPECT_EQ(out_val, 17);
  }
  EXPECT_EQ(budget.ColumnarUsed(), baseline);
}

TEST(JitTest, TightPoolReusesResidentCodeAndDefersColdCompilation) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto& cache = jit_detail::JitCacheRegistry::Global();
  auto& budget = ProcessMemoryBudget::Global();
  const auto saved = budget.ColumnarPoolLimit();
  const ScopeExit restore([&] { budget.SetColumnarPoolLimitForTest(saved); });
  cache.Reclaim(SIZE_MAX);
  const auto cached = PredicateStage(BinaryOperation::kLessThan);
  const auto fresh = PredicateStage(BinaryOperation::kGreaterThan);
  ASSERT_TRUE(JitInt64Kernels::CompileStage(cached).has_value());

  budget.SetColumnarPoolLimitForTest(
      jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes - 1);
  auto hit = JitInt64Kernels::CompileStage(cached);
  auto miss = JitInt64Kernels::CompileStage(fresh);
  budget.SetColumnarPoolLimitForTest(saved);

  EXPECT_TRUE(hit.has_value());
  EXPECT_FALSE(miss.has_value());
  EXPECT_TRUE(JitInt64Kernels::CompileStage(fresh).has_value());
}

TEST(JitTest, RejectedVariantFallsBackUntilRebound) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema("pressure", {Column("a", ValueType::kInt64)});
  const auto expr =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{13})));
  auto prog = JitBranchlessProgram::TryCompile(expr, schema);
  ASSERT_TRUE(prog.has_value());
  auto& budget = ProcessMemoryBudget::Global();
  const auto saved = budget.ColumnarPoolLimit();
  const ScopeExit restore([&] { budget.SetColumnarPoolLimitForTest(saved); });
  int64_t input = 4, output = 0;
  uint8_t null = 0;
  bool any_null = false;
  const std::array<JitColumnInput, 1> cols{{{.values = &input}}};

  budget.SetColumnarPoolLimitForTest(1);
  EXPECT_FALSE(prog->Evaluate(cols, 1, &output, &null, &any_null));
  budget.SetColumnarPoolLimitForTest(saved);
  EXPECT_FALSE(prog->Evaluate(cols, 1, &output, &null, &any_null));
  auto rebound = JitBranchlessProgram::TryCompile(expr, schema);

  ASSERT_TRUE(rebound.has_value());
  ASSERT_TRUE(rebound->Evaluate(cols, 1, &output, &null, &any_null));
  EXPECT_EQ(output, 52);
}

TEST(JitTest, BranchlessProgramCompilesVariantsOnDemand) {
  const Schema schema("lazy_var", {Column("a", ValueType::kInt64),
                                   Column("b", ValueType::kInt64)});
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{7}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  auto prog = JitBranchlessProgram::TryCompile(expr, schema);
  if (!prog.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const size_t initial_variants = prog->CompiledVariantCountForTest();
  const std::array<int64_t, 4> a{1, 2, 3, 4};
  const std::array<int64_t, 4> b{10, 20, 30, 40};
  const std::array<uint8_t, 4> a_null{0, 1, 0, 0};
  const std::array<JitColumnInput, 2> nonnull_cols{
      {{.values = a.data()}, {.values = b.data()}}};
  const std::array<JitColumnInput, 2> nullable_cols{
      {{.values = a.data(), .nulls = a_null.data(), .has_nulls = true},
       {.values = b.data()}}};
  std::array<int64_t, 4> out_v{};
  std::array<uint8_t, 4> out_n{};
  bool any_null = false;
  ASSERT_TRUE(
      prog->Evaluate(nonnull_cols, 4, out_v.data(), out_n.data(), &any_null));
  const size_t after_eval_variants = prog->CompiledVariantCountForTest();
  std::array<uint8_t, 4> keep{};
  ASSERT_TRUE(prog->Filter(nullable_cols, 4, keep.data()));
  const size_t after_filter_variants = prog->CompiledVariantCountForTest();

  EXPECT_LE(initial_variants, 1U);
  EXPECT_EQ(after_eval_variants, 1U);
  EXPECT_EQ(after_filter_variants, 2U);
  const auto compile_ms = prog->CompileMilliseconds();

  // Rebinding the same program reuses both materialized variants.
  auto rebound = JitBranchlessProgram::TryCompile(expr, schema);
  ASSERT_TRUE(rebound);
  EXPECT_EQ(rebound->CompiledVariantCountForTest(), after_filter_variants);
  decltype(out_v) replay_v{};
  decltype(out_n) replay_n{}, replay_keep{};
  bool replay_any = true;
  ASSERT_TRUE(rebound->Evaluate(nonnull_cols, 4, replay_v.data(),
                                replay_n.data(), &replay_any));
  ASSERT_TRUE(rebound->Filter(nullable_cols, 4, replay_keep.data()));

  EXPECT_EQ(rebound->CompiledVariantCountForTest(), after_filter_variants);
  EXPECT_DOUBLE_EQ(rebound->CompileMilliseconds(), compile_ms);
  EXPECT_EQ(replay_v, out_v);
  EXPECT_EQ(replay_n, out_n);
  EXPECT_EQ(replay_keep, keep);
  EXPECT_EQ(replay_any, any_null);
  EXPECT_FALSE(any_null);
  EXPECT_EQ(out_v[0], 17);
  EXPECT_EQ(out_v[3], 68);
  EXPECT_EQ(keep[0], 1);
  EXPECT_EQ(keep[1], 0);
  EXPECT_EQ(keep[2], 1);
  EXPECT_EQ(keep[3], 1);
}

TEST(JitTest, SharedLlvmSingleflightParallelCompileAndBudgetReclaim) {
  const Schema schema("sf_par", {Column("a", ValueType::kInt64),
                                 Column("b", ValueType::kInt64)});
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  constexpr size_t kWorkers = 8;
  std::array<int64_t, kWorkers> shared_out{};
  std::array<int64_t, kWorkers> distinct_out{};
  std::array<std::optional<JitBranchlessProgram>, kWorkers> held_progs;
  const Expression shared_expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{19}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));

  const Status st = RunParallelTasks(kWorkers, [&](size_t wid) {
    const std::array<int64_t, 1> a{static_cast<int64_t>(wid + 1)};
    const std::array<int64_t, 1> b{5};
    const std::array<JitColumnInput, 2> cols{
        {{.values = a.data()}, {.values = b.data()}}};
    int64_t v = 0;
    uint8_t n = 0;
    bool any_null = false;

    auto sp = JitBranchlessProgram::TryCompile(shared_expr, schema);
    if (sp.has_value() && sp->Evaluate(cols, 1, &v, &n, &any_null)) {
      shared_out[wid] = v;
    }

    Expression uniq = ColumnValueExp("a");
    for (size_t k = 0; k <= wid; ++k) {
      uniq = BinaryExpressionExp(
          uniq, BinaryOperation::kAdd,
          ConstantValueExp(Value(static_cast<int64_t>(101 + k))));
    }
    const std::array<JitColumnInput, 1> a_col{{{.values = a.data()}}};
    auto dp = JitBranchlessProgram::TryCompile(uniq, schema);
    if (dp.has_value() && dp->Evaluate(a_col, 1, &v, &n, &any_null)) {
      distinct_out[wid] = v;
      held_progs[wid] = std::move(*dp);
    }
  });
  ASSERT_TRUE(st.ok());
  const size_t before_reclaim_bytes =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  const uint64_t removals_before = jit_detail::TotalJitRemovalsForTest();
  const size_t reclaimed =
      jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  if (!JitInt64Kernels::Available()) {
    EXPECT_EQ(before_reclaim_bytes, 0U);
    EXPECT_EQ(reclaimed, 0U);
    for (size_t wid = 0; wid < kWorkers; ++wid) {
      EXPECT_FALSE(held_progs[wid]);
      EXPECT_EQ(shared_out[wid], 0);
      EXPECT_EQ(distinct_out[wid], 0);
    }
    return;
  }
  for (size_t wid = 0; wid < kWorkers; ++wid) {
    EXPECT_EQ(shared_out[wid], static_cast<int64_t>(((wid + 1) * 19) + 5));
    auto expected_distinct = static_cast<int64_t>(wid + 1);
    for (size_t k = 0; k <= wid; ++k) {
      expected_distinct += static_cast<int64_t>(101 + k);
    }
    EXPECT_EQ(distinct_out[wid], expected_distinct);
    auto& held = held_progs[wid];
    if (!held.has_value()) {
      FAIL() << "held_progs[" << wid << "] missing";
    }
    const std::array<int64_t, 1> a{static_cast<int64_t>(wid + 1)};
    const std::array<JitColumnInput, 1> a_col{{{.values = a.data()}}};
    int64_t v = 0;
    uint8_t n = 0;
    bool any_null = false;
    EXPECT_TRUE(held->Evaluate(a_col, 1, &v, &n, &any_null));
    EXPECT_EQ(v, expected_distinct);
  }
  for (auto& prog : held_progs) {
    prog.reset();
  }
  EXPECT_GT(before_reclaim_bytes, 0U);
  EXPECT_GT(reclaimed, 0U);
  EXPECT_GT(jit_detail::TotalJitRemovalsForTest(), removals_before);
}

TEST(JitTest, BranchlessLazyVariantUpdatesCacheRegistryBytes) {
  const Schema schema("lazy_bytes", {Column("a", ValueType::kInt64),
                                     Column("b", ValueType::kInt64)});
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{23}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const size_t baseline =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  const std::array<int64_t, 4> a{1, 2, 3, 4};
  const std::array<int64_t, 4> b{10, 20, 30, 40};
  const std::array<uint8_t, 4> a_null{0, 1, 0, 0};
  const std::array<JitColumnInput, 2> nonnull_cols{
      {{.values = a.data()}, {.values = b.data()}}};
  const std::array<JitColumnInput, 2> nullable_cols{
      {{.values = a.data(), .nulls = a_null.data(), .has_nulls = true},
       {.values = b.data()}}};
  std::array<int64_t, 4> out_v{};
  std::array<uint8_t, 4> out_n{};
  std::array<uint8_t, 4> keep{};
  bool any_null = false;

  auto prog = JitBranchlessProgram::TryCompile(expr, schema);
  if (!prog.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  ASSERT_EQ(prog->CompiledVariantCountForTest(), 0U);
  const size_t after_compile =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  ASSERT_TRUE(
      prog->Evaluate(nonnull_cols, 4, out_v.data(), out_n.data(), &any_null));
  ASSERT_EQ(prog->CompiledVariantCountForTest(), 1U);
  const size_t after_eval =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  ASSERT_TRUE(prog->Filter(nullable_cols, 4, keep.data()));
  ASSERT_EQ(prog->CompiledVariantCountForTest(), 2U);
  const size_t after_filter =
      jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  const size_t reclaimed =
      jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  EXPECT_GT(after_compile, baseline);
  EXPECT_GT(after_eval, after_compile);
  EXPECT_GT(after_filter, after_eval);
  EXPECT_EQ(reclaimed, after_filter - baseline);
  EXPECT_EQ(jit_detail::JitCacheRegistry::Global().TotalCachedBytes(),
            baseline);
}

TEST(JitTest, BranchlessChunkAndColumnBindingsShareOnlyMatchingCode) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar enable_fc("TINYLAMB_DISABLE_FAST_COMPOSE", "0");
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto compile = [&](const char* name, BinaryOperation op, int64_t literal) {
    return BytecodeCompiler::Compile(
        BinaryExpressionExp(ColumnValueExp(name), op,
                            ConstantValueExp(Value(literal))),
        schema);
  };
  auto x = compile("x", BinaryOperation::kAdd, 3);
  auto y = compile("y", BinaryOperation::kAdd, 7);
  auto product = compile("y", BinaryOperation::kMultiply, 7);
  ASSERT_TRUE(x && y && product);
  DataChunk input(schema);
  input.Append(Row({Value(4), Value(9)}));
  input.Append(Row({Value(), Value(3)}));

  auto first = JitBranchlessProgram::Compile(*x, schema);
  ASSERT_TRUE(first);
  const auto before = JitBranchlessProgram::GetFastComposeStats();
  auto second = JitBranchlessProgram::CompileForChunk(*y, schema);
  ASSERT_TRUE(second);
  const auto after = JitBranchlessProgram::GetFastComposeStats();
  auto different = JitBranchlessProgram::CompileForChunk(*product, schema);
  ASSERT_TRUE(different);

  EXPECT_EQ(after.stencil_hits, before.stencil_hits + 1);
  EXPECT_EQ(after.stencil_misses, before.stencil_misses);
  ColumnVector out;
  ASSERT_TRUE(TryEvaluateChunkWithJit(*second, input, &out));
  EXPECT_EQ(out.ValueAt(0), Value(16));
  EXPECT_EQ(out.ValueAt(1), Value(10));
  ASSERT_TRUE(TryEvaluateChunkWithJit(*different, input, &out));
  EXPECT_EQ(out.ValueAt(0), Value(63));
  ASSERT_TRUE(TryEvaluateChunkWithJit(*first, input, &out));
  EXPECT_EQ(out.ValueAt(0), Value(7));
  EXPECT_TRUE(out.ValueAt(1).IsNull());
}

TEST(JitTest, BranchlessParameterizesInRangeDivAndModConstants) {
  const Schema schema("param_ops", {Column("x", ValueType::kInt64)});
  const ScopedEnvVar enable_fc("TINYLAMB_DISABLE_FAST_COMPOSE", "0");
  ASSERT_TRUE(JitBranchlessProgram::IsFastComposeEnabled());

  auto make_in_range_bc = [&](int64_t lo, int64_t hi) {
    const Expression expr = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("x"),
                            BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(lo))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp("x"),
                            BinaryOperation::kLessThanEquals,
                            ConstantValueExp(Value(hi))));
    auto bc = BytecodeCompiler::Compile(expr, schema,
                                        BytecodeCompiler::Context::kFilter);
    if (!bc.has_value()) {
      ADD_FAILURE() << "expected bytecode for IN range";
      return BytecodeProgram{};
    }
    return std::move(*bc);
  };
  auto make_divmod_bc = [&](bool is_div, int64_t divisor) {
    const Expression expr = FunctionCallExp(
        is_div ? "div" : "mod",
        {ColumnValueExp("x"), ConstantValueExp(Value(divisor))});
    auto bc = BytecodeCompiler::Compile(expr, schema,
                                        BytecodeCompiler::Context::kValue);
    if (!bc.has_value()) {
      ADD_FAILURE() << "expected bytecode for div/mod";
      return BytecodeProgram{};
    }
    return std::move(*bc);
  };

  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  JitBranchlessProgram::ResetFastComposeStats();
  auto in1 = JitBranchlessProgram::Compile(make_in_range_bc(10, 20), schema);
  if (!in1.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  auto in2 = JitBranchlessProgram::Compile(make_in_range_bc(100, 110), schema);
  if (!in2.has_value()) {
    FAIL() << "in2 failed to compile";
  }
  auto div1 = JitBranchlessProgram::Compile(make_divmod_bc(true, 7), schema);
  auto div2 = JitBranchlessProgram::Compile(make_divmod_bc(true, -13), schema);
  auto mod1 = JitBranchlessProgram::Compile(make_divmod_bc(false, 7), schema);
  auto mod2 = JitBranchlessProgram::Compile(make_divmod_bc(false, 11), schema);
  if (!div1.has_value() || !div2.has_value() || !mod1.has_value() ||
      !mod2.has_value()) {
    FAIL() << "div/mod failed to compile";
  }

  const auto stats = JitBranchlessProgram::GetFastComposeStats();
  EXPECT_EQ(stats.stencil_misses, 3U);
  EXPECT_EQ(stats.stencil_hits, 3U);

  const std::array<int64_t, 5> xs{-26, 15, 100, 105, 200};
  const std::array<JitColumnInput, 1> cols{{{.values = xs.data(),
                                             .has_bounds = true,
                                             .min_value = -26,
                                             .max_value = 200}}};
  std::array<int64_t, 5> out{};
  std::array<uint8_t, 5> nulls{};
  bool any_null = false;

  ASSERT_TRUE(in1->Evaluate(cols, 5, out.data(), nulls.data(), &any_null));
  EXPECT_EQ(out, (std::array<int64_t, 5>{0, 1, 0, 0, 0}));
  ASSERT_TRUE(in2->Evaluate(cols, 5, out.data(), nulls.data(), &any_null));
  EXPECT_EQ(out, (std::array<int64_t, 5>{0, 0, 1, 1, 0}));
  ASSERT_TRUE(div2->Evaluate(cols, 5, out.data(), nulls.data(), &any_null));
  EXPECT_EQ(out, (std::array<int64_t, 5>{2, -1, -7, -8, -15}));
  ASSERT_TRUE(mod2->Evaluate(cols, 5, out.data(), nulls.data(), &any_null));
  EXPECT_EQ(out, (std::array<int64_t, 5>{-4, 4, 1, 6, 2}));
}

TEST(JitTest, DisableEnvFlagsTreatFalsyZeroAsEnabled) {
  const ScopedEnvVar fc_zero("TINYLAMB_DISABLE_FAST_COMPOSE", "0");
  EXPECT_TRUE(JitBranchlessProgram::IsFastComposeEnabled());
  const ScopedEnvVar opt_zero("TINYLAMB_JIT_DISABLE_OPT", "0");
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  ASSERT_TRUE(JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kEquals)));

  const ScopedEnvVar fc_one("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  EXPECT_FALSE(JitBranchlessProgram::IsFastComposeEnabled());
}

TEST(JitTest, UnsupportedCompositeTypesFallback) {
  const Schema composite_schema(
      "comp", {Column("b", ValueType::kBytes), Column("s", ValueType::kStruct),
               Column("a", ValueType::kArray)});
  for (const char* col_name : {"b", "s", "a"}) {
    const Expression is_not_null = UnaryExpressionExp(
        ColumnValueExp(col_name), UnaryOperation::kIsNotNull);
    const auto bc = BytecodeCompiler::Compile(is_not_null, composite_schema);
    if (bc.has_value()) {
      EXPECT_FALSE(
          JitBranchlessProgram::Compile(*bc, composite_schema).has_value());
    }
  }
}

TEST(JitTest, CachedExpressionsFeedSelectedReductionWithLocalBindings) {
  const Schema schema1(
      "t1",
      {Column("k1", ValueType::kInt64), Column("pad1", ValueType::kInt64),
       Column("pad2", ValueType::kInt64), Column("v1", ValueType::kInt64)});
  const Schema schema2(
      "t2", {Column("pad0", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("v2", ValueType::kInt64)});

  const Expression pred1 =
      BinaryExpressionExp(ColumnValueExp("k1"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10})));
  const std::array<Expression, 1> outs1{ColumnValueExp("v1")};
  const Expression pred2 =
      BinaryExpressionExp(ColumnValueExp("k2"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10})));
  const std::array<Expression, 1> outs2{ColumnValueExp("v2")};

  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  auto p1 = JitBranchlessProgram::TryCompile(pred1, schema1);
  auto p2 = JitBranchlessProgram::TryCompile(pred2, schema2);
  auto v1 = JitBranchlessProgram::TryCompile(outs1[0], schema1);
  auto v2 = JitBranchlessProgram::TryCompile(outs2[0], schema2);
  ASSERT_TRUE(p1 && p2 && v1 && v2);
  EXPECT_EQ(p1->ReferencedColumns(), std::vector<uint16_t>{0});
  EXPECT_EQ(p2->ReferencedColumns(), std::vector<uint16_t>{1});
  EXPECT_EQ(v1->ReferencedColumns(), std::vector<uint16_t>{3});
  EXPECT_EQ(v2->ReferencedColumns(), std::vector<uint16_t>{2});
  const std::array<int64_t, 4> keys{5, 20, 3, 30}, values{100, 200, 300, 400};
  const std::array<JitColumnInput, 1> key_input{{{.values = keys.data()}}},
      value_input{{{.values = values.data()}}};
  std::array<uint8_t, 4> keep{}, nulls{};
  std::array<int64_t, 4> result{};

  ASSERT_TRUE(p2->Filter(key_input, 4, keep.data()));
  ASSERT_TRUE(
      v2->Evaluate(value_input, 4, result.data(), nulls.data(), nullptr));
  std::vector<uint32_t> selected;
  for (uint32_t i = 0; i < 4; ++i)
    if (keep[i]) selected.push_back(i);

  ASSERT_EQ(selected, (std::vector<uint32_t>{1, 3}));
  EXPECT_EQ(result[selected[0]], 200);
  EXPECT_EQ(result[selected[1]], 400);
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};
  auto agg = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(agg);
  const uint32_t groups[] = {0, 0};
  const int64_t* cols[] = {result.data()};
  const uint64_t* bits[] = {nullptr};
  JitGroupAggSlot state{};
  uint8_t meta = 0;
  ASSERT_EQ(
      agg->Execute(groups, 2, cols, bits, &state, &meta, selected.data(), 0),
      2U);
  EXPECT_EQ(state.count, 2);
  EXPECT_EQ(state.value, 600);
}

TEST(JitTest, ExtractDatePartAndDictVarcharCaseMatchAst) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const Schema schema("t", {Column("d", ValueType::kDate),
                            Column("p_type", ValueType::kVarChar),
                            Column("price", ValueType::kDouble)});
  const Expression yr_expr =
      FunctionCallExp("extract_year", {ColumnValueExp("d")});
  const Expression mo_expr =
      FunctionCallExp("extract_month", {ColumnValueExp("d")});
  const Expression dy_expr =
      FunctionCallExp("extract_day", {ColumnValueExp("d")});
  const Expression case_expr = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("p_type"), BinaryOperation::kLike,
                            ConstantValueExp(Value("PROMO%"))),
        BinaryExpressionExp(ColumnValueExp("price"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(0.9)))}},
      ConstantValueExp(Value(0.0)));

  const auto yr_bc = BytecodeCompiler::Compile(yr_expr, schema);
  const auto mo_bc = BytecodeCompiler::Compile(mo_expr, schema);
  const auto dy_bc = BytecodeCompiler::Compile(dy_expr, schema);
  const auto case_bc = BytecodeCompiler::Compile(case_expr, schema);
  ASSERT_TRUE(yr_bc.has_value());
  ASSERT_TRUE(mo_bc.has_value());
  ASSERT_TRUE(dy_bc.has_value());
  ASSERT_TRUE(case_bc.has_value());

  const auto yr_jit = JitBranchlessProgram::CompileForChunk(*yr_bc, schema);
  const auto mo_jit = JitBranchlessProgram::CompileForChunk(*mo_bc, schema);
  const auto dy_jit = JitBranchlessProgram::CompileForChunk(*dy_bc, schema);
  const auto case_jit = JitBranchlessProgram::CompileForChunk(*case_bc, schema);
  ASSERT_TRUE(yr_jit.has_value());
  ASSERT_TRUE(mo_jit.has_value());
  ASSERT_TRUE(dy_jit.has_value());
  ASSERT_TRUE(case_jit.has_value());
  EXPECT_TRUE(case_jit->HasDictVarcharPreds());

  DataChunk chunk;
  chunk.Reset(schema, 4);
  const std::array<int64_t, 4> days = {
      std::chrono::sys_days{std::chrono::year{1969} / 12 / 31}
          .time_since_epoch()
          .count(),
      std::chrono::sys_days{std::chrono::year{2000} / 2 / 29}
          .time_since_epoch()
          .count(),
      std::chrono::sys_days{std::chrono::year{2026} / 12 / 17}
          .time_since_epoch()
          .count(),
      0};
  const std::array<uint8_t, 4> dnulls = {0, 0, 0, 1};
  chunk.ColumnAt(0).AppendIntBatch(ValueType::kDate, false, days.data(),
                                   dnulls.data(), 4, nullptr);
  auto dict = std::make_shared<std::vector<std::string>>(
      std::vector<std::string>{"PROMO BRUSHED", "STANDARD ANODIZED"});
  const std::array<uint8_t, 4> codes = {0, 1, 0, 0};
  const std::array<uint8_t, 4> snulls = {0, 0, 0, 1};
  chunk.ColumnAt(1).AppendDictCodeBatch(dict, codes.data(), snulls.data(), 4,
                                        nullptr);
  const std::array<double, 4> prices = {100.0, 200.0, 50.0, 10.0};
  chunk.ColumnAt(2).AppendDoubleBatch(prices.data(), nullptr, 4, nullptr);
  chunk.CommitBatchAppend(4);

  ColumnVector yr_out, mo_out, dy_out, case_out;
  ASSERT_TRUE(TryEvaluateChunkWithJit(*yr_jit, chunk, &yr_out));
  ASSERT_TRUE(TryEvaluateChunkWithJit(*mo_jit, chunk, &mo_out));
  ASSERT_TRUE(TryEvaluateChunkWithJit(*dy_jit, chunk, &dy_out));
  ASSERT_TRUE(TryEvaluateChunkWithJit(*case_jit, chunk, &case_out));

  EXPECT_EQ(yr_out.ValueAt(0).AsInt64(), 1969);
  EXPECT_EQ(mo_out.ValueAt(0).AsInt64(), 12);
  EXPECT_EQ(dy_out.ValueAt(0).AsInt64(), 31);
  EXPECT_EQ(yr_out.ValueAt(1).AsInt64(), 2000);
  EXPECT_EQ(mo_out.ValueAt(1).AsInt64(), 2);
  EXPECT_EQ(dy_out.ValueAt(1).AsInt64(), 29);
  EXPECT_EQ(yr_out.ValueAt(2).AsInt64(), 2026);
  EXPECT_EQ(mo_out.ValueAt(2).AsInt64(), 12);
  EXPECT_EQ(dy_out.ValueAt(2).AsInt64(), 17);
  EXPECT_TRUE(yr_out.IsNull(3));

  EXPECT_DOUBLE_EQ(case_out.ValueAt(0).AsDouble(), 90.0);
  EXPECT_DOUBLE_EQ(case_out.ValueAt(1).AsDouble(), 0.0);
  EXPECT_DOUBLE_EQ(case_out.ValueAt(2).AsDouble(), 45.0);
  EXPECT_DOUBLE_EQ(case_out.ValueAt(3).AsDouble(), 0.0);
}

TEST(JitTest, DictionaryComparisonPreservesCaseOperandNulls) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("l", ValueType::kInt64),
            Column("r", ValueType::kInt64)});
  DataChunk input(schema);
  auto dict = std::make_shared<std::vector<std::string>>(
      std::vector<std::string>{"alpha", "bravo"});
  const uint8_t codes[] = {0, 1, 0, 1, 0, 0};
  const uint8_t nulls[] = {0, 0, 0, 0, 1, 0};
  const int64_t lhs[] = {1, 1, 0, 1, 1, 0};
  const int64_t rhs[] = {1, 1, 1, 0, 1, 0};
  input.ColumnAt(0).AppendDictCodeBatch(dict, codes, nulls, 6);
  input.ColumnAt(1).AppendIntBatch(ValueType::kInt64, false, lhs, nullptr, 6,
                                   nullptr);
  input.ColumnAt(2).AppendIntBatch(ValueType::kInt64, false, rhs, nullptr, 6,
                                   nullptr);
  input.CommitBatchAppend(6);
  const auto expr = BinaryExpressionExp(
      CaseExpressionExp({{ColumnValueExp("l"), ColumnValueExp("s")}},
                        ConstantValueExp(Value())),
      BinaryOperation::kEquals,
      CaseExpressionExp(
          {{ColumnValueExp("r"), ConstantValueExp(Value("alpha"))}},
          ConstantValueExp(Value())));
  const auto bc = BytecodeCompiler::Compile(expr, schema);
  ASSERT_TRUE(bc);
  const auto jit = JitBranchlessProgram::CompileForChunk(*bc, schema);
  ASSERT_TRUE(jit);
  ASSERT_TRUE(jit->HasDictVarcharPreds());
  ColumnVector out;

  ASSERT_TRUE(TryEvaluateChunkWithJit(*jit, input, &out));

  for (size_t i = 0; i < input.Size(); ++i) {
    SCOPED_TRACE(i);
    const auto row = input.RowAt(i);
    ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(row, schema));
    ASSIGN_OR_ASSERT_FAIL(Value, interpreted, bc->TryEvaluateRow(row));
    EXPECT_EQ(interpreted.IsNull(), expected.IsNull());
    ASSERT_EQ(out.IsNull(i), expected.IsNull());
    if (!expected.IsNull()) {
      EXPECT_EQ(interpreted.AsInt64(), expected.AsInt64());
      EXPECT_EQ(out.ValueAt(i).AsInt64(), expected.AsInt64());
    }
  }
}

TEST(JitTest, DictionaryComparisonPreservesIntervalTypeError) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Value interval = Value::Interval({0, 1, 0});
  const Value text("plain");
  for (bool interval_column : {false, true}) {
    SCOPED_TRACE(interval_column);
    const Schema schema("t",
                        {Column("s", interval_column ? ValueType::kInterval
                                                     : ValueType::kVarChar)});
    const auto expr = BinaryExpressionExp(
        ColumnValueExp("s"), BinaryOperation::kEquals,
        ConstantValueExp(interval_column ? text : interval));
    const auto bc = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(bc);
    const Row row({interval_column ? interval : text});

    const auto expected = expr->TryEvaluate(row, schema);
    const auto interpreted = TryEvaluateRowAuto(*bc, row);
    const auto jit = JitBranchlessProgram::CompileForChunk(*bc, schema);

    ASSERT_FALSE(expected.HasValue());
    EXPECT_EQ(expected.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    ASSERT_FALSE(interpreted.HasValue());
    EXPECT_EQ(interpreted.GetStatus().GetCode(),
              expected.GetStatus().GetCode());
    EXPECT_FALSE(jit);
  }
}

TEST(JitTest, DictionaryTimestampComparisonsMatchAst) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  DataChunk input(schema);
  auto dict =
      std::make_shared<std::vector<std::string>>(std::vector<std::string>{
          "2021-01-01 00:00:00+05:30", "2021-01-01 00:00:00+08:00",
          "2020-12-31 18:30:00.000000001Z", "2021-01-01 00:00:00bad", "plain"});
  const uint8_t codes[] = {0, 1, 2, 3, 4, 0};
  const uint8_t nulls[] = {0, 0, 0, 0, 0, 1};
  input.ColumnAt(0).AppendDictCodeBatch(dict, codes, nulls, 6);
  input.CommitBatchAppend(6);

  for (auto op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    SCOPED_TRACE(static_cast<int>(op));
    const auto expr =
        BinaryExpressionExp(ColumnValueExp("s"), op,
                            ConstantValueExp(Value("2020-12-31 18:30:00Z")));
    const auto bc = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(bc);

    ASSIGN_OR_ASSERT_FAIL(ColumnVector, batch, bc->TryEvaluateBatch(input));
    ColumnVector out;
    if (JitInt64Kernels::Available()) {
      const auto jit = JitBranchlessProgram::CompileForChunk(*bc, schema);
      ASSERT_TRUE(jit);
      ASSERT_TRUE(jit->HasDictVarcharPreds());
      ASSERT_TRUE(TryEvaluateChunkWithJit(*jit, input, &out));
    }

    for (size_t i = 0; i < input.Size(); ++i) {
      SCOPED_TRACE(i);
      const auto row = input.RowAt(i);
      ASSIGN_OR_ASSERT_FAIL(Value, expected, expr->TryEvaluate(row, schema));
      ASSIGN_OR_ASSERT_FAIL(Value, interpreted, TryEvaluateRowAuto(*bc, row));
      EXPECT_EQ(interpreted, expected);
      EXPECT_EQ(batch.ValueAt(i), expected);
      if (JitInt64Kernels::Available()) {
        EXPECT_EQ(out.ValueAt(i), expected);
      }
    }
  }
}

TEST(JitTest, DictionaryCacheDistinguishesEqualLengthPatterns) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  DataChunk input(schema);
  auto dict = std::make_shared<std::vector<std::string>>(
      std::vector<std::string>{"alpha", "bravo"});
  const uint8_t codes[] = {0, 1};
  input.ColumnAt(0).AppendDictCodeBatch(dict, codes, nullptr, 2, nullptr);
  input.CommitBatchAppend(2);

  for (size_t i : {0U, 1U, 0U}) {
    auto expr =
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(std::string((*dict)[i]))));
    auto bc = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(bc);
    auto jit = JitBranchlessProgram::CompileForChunk(*bc, schema);
    ASSERT_TRUE(jit);
    ColumnVector out;
    ASSERT_TRUE(TryEvaluateChunkWithJit(*jit, input, &out));

    EXPECT_EQ(out.ValueAt(i).AsInt64(), 1);
    EXPECT_EQ(out.ValueAt(1 - i).AsInt64(), 0);
  }
}

TEST(JitTest, FullProbeStopsAfterOneCycleWithoutWriting) {
  size_t heads[] = {0, 1};
  int64_t keys[] = {11, 22};
  LowProbe::Entry entries[3]{};
  const int64_t miss = 33;
  const JitProbe compiled({LowProbe::Layout::kInline, 1});

  EXPECT_EQ(compiled.Link(heads, 1, keys, entries, 2, 7, 1, miss, 0),
            LowProbe::InsertResult::kOverflow);
  EXPECT_EQ(JitProbe().Link(heads, 1, keys, entries, 2, 7, 1, miss, 0),
            LowProbe::InsertResult::kOverflow);
  if (compiled) {
    EXPECT_EQ(compiled.Bucket(heads, 1, 1, keys, &miss), SIZE_MAX);
    size_t out = 0;
    ASSERT_TRUE(
        compiled.FindBatch(heads, 1, keys, &miss, nullptr, 0, 0, 1, &out));
    EXPECT_EQ(out, SIZE_MAX);
  }
  EXPECT_EQ(heads[0], 0U);
  EXPECT_EQ(heads[1], 1U);
}

TEST(JitTest, HashProbeWrapsAndResolvesNullAndKeyCollisions) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitProbe direct({LowProbe::Layout::kInline, 1});
  const JitProbe indirect({LowProbe::Layout::kGroupId, 2});
  ASSERT_TRUE(direct);
  ASSERT_TRUE(indirect);
  const uint64_t heads[] = {1, UINT64_MAX, UINT64_MAX, 0};
  const int64_t keys[] = {22, 0, 0, 11};
  const int64_t hit = 22, miss = 33;
  const uint32_t ids[] = {1, 2, UINT32_MAX, 0};
  const int64_t tuples[] = {0, 1, 0, 3, 0, 3};
  const uint64_t hashes[] = {3, 3, 3};
  uint16_t nulls[] = {1, 0, 1};

  EXPECT_EQ(direct.Bucket(heads, 3, 3, keys, &hit), 0U);
  EXPECT_EQ(direct.Bucket(heads, 3, 3, keys, &miss), 1U);
  EXPECT_EQ(indirect.Bucket(ids, 3, 3, tuples, tuples + 4, hashes, nulls, 1),
            1U);
  nulls[2] = 0;
  EXPECT_EQ(indirect.Bucket(ids, 3, 3, tuples, tuples + 4, hashes, nulls, 1),
            2U);
}

TEST(JitTest, WeightedRowsComposeSelectionAndCommitWholeRuns) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 1, 1, 0};
  const uint32_t weights[] = {2, 0, 2, 0, 1};
  const uint32_t rows[] = {0, 1, 1, 0, 0, 2};
  const int64_t data[] = {7, INT64_MAX, 1};
  const uint64_t nulls[] = {1};
  const int64_t* cols[] = {nullptr, data};
  const uint64_t* bits[] = {nullptr, nulls};
  JitGroupAggSlot slots[4]{};
  slots[0].count = slots[1].count = 1;
  slots[1].SetIntTotal(-INT64_MAX);
  uint8_t tags[4] = {0, 1, 0, 0};

  const auto done =
      kernel->Execute(groups, 5, cols, bits, slots, tags, rows, 1, weights);

  EXPECT_EQ(done, 5U);
  EXPECT_EQ(slots[0].count, 4);
  EXPECT_EQ(slots[1].count, 4);
  EXPECT_EQ(slots[1].IntTotal(), platform::Int128{INT64_MAX} + 1);
  EXPECT_EQ(slots[2].count, 2);
  EXPECT_EQ(slots[3].count, 0);
  EXPECT_EQ(tags[3], 0);
  EXPECT_EQ(
      kernel->Execute(groups, 1, cols, bits, slots, tags, rows, 1, weights),
      0U);
  EXPECT_EQ(slots[0].count, 4);
}

TEST(JitTest, RepresentativeRowsAdvanceOnePositionAndCommitAtomically) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 0}, weights[] = {4097, 3, 2},
                 mapping[] = {1, 0, 2};
  const int64_t data[] = {-1, 5, INT64_MAX};
  const int64_t* cols[] = {nullptr, data};
  JitGroupAggSlot slots[2]{};
  uint8_t tags[2]{};

  auto done =
      kernel->Execute(groups, 3, cols, nullptr, slots, tags, mapping, 0,
                      weights, JitGroupAggKernel::Encoding::kRepresentatives);

  EXPECT_EQ(done, 3U);
  EXPECT_EQ(slots[0].count, 4102);
  EXPECT_EQ(slots[1].count, 4102);
  EXPECT_EQ(slots[1].IntTotal(),
            platform::Int128{INT64_MAX} * 2 + 4097 * 5 - 3);
}

TEST(JitTest, CounterOverflowLeavesAllStateUntouched) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kCountStar}};
  auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t group = 0;
  JitGroupAggSlot slots[2] = {{.count = 15, .value = 0},
                              {.count = INT64_MAX, .value = 0}};
  uint8_t tags[2]{};

  auto done = kernel->Execute(&group, 1, nullptr, nullptr, slots, tags);

  EXPECT_EQ(done, 0U);
  EXPECT_EQ(slots[0].count, 15);
  EXPECT_EQ(slots[1].count, INT64_MAX);
}

TEST(JitTest, GroupStateGathersWithOffsetAndCommitsOnlySuccessfulRows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  int64_t data[66] = {};
  data[63] = data[65] = std::numeric_limits<int64_t>::max();
  data[64] = 7;
  const uint64_t bits[] = {uint64_t{1} << 63, 0};
  const uint32_t mapping[] = {65, 63, 64, 64, 65}, gids[] = {0, 0, 0, 0};
  const int64_t* values[] = {nullptr, data};
  const uint64_t* nulls[] = {nullptr, bits};
  JitGroupAggSlot slots[2]{};
  uint8_t tags[2]{};

  auto done = kernel->Execute(gids, 4, values, nulls, slots, tags, mapping, 1);

  EXPECT_EQ(done, 4U);
  EXPECT_EQ(slots[0].count, 4);
  EXPECT_EQ(slots[1].count, 3);
  EXPECT_EQ(slots[1].IntTotal(), platform::Int128{INT64_MAX} + 14);
}

TEST(JitTest, GroupCommitChecksLaterSlotsBeforeUpdatingExactSum) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 5,
       .nullable = true,
       .logical = true},
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 0}, mapping[] = {0, 2, 0, 1};
  const double logical[] = {99, 5, 7, 11};
  int64_t physical[] = {INT64_MAX, 2, 1};
  const int64_t* values[] = {reinterpret_cast<const int64_t*>(logical),
                             physical};
  const uint64_t missing = 1U << 3;
  const uint64_t* nulls[] = {&missing, nullptr};
  ExactF64Sum exact;
  JitGroupAggSlot slots[2]{};
  slots[0].exact = &exact;
  // The second row overflows the later slot's count, not its wide sum.
  slots[1].count = INT64_MAX - 1;
  uint8_t tags[2]{0, 1};

  const auto done =
      kernel->Execute(groups, 3, values, nulls, slots, tags, mapping, 1);

  ASSERT_EQ(done, 1U);
  EXPECT_EQ(slots[0].count, 1);
  EXPECT_DOUBLE_EQ(exact.Round(), 5.0);
  EXPECT_EQ(slots[1].value, 1);
  EXPECT_EQ(tags[0], 5);
  EXPECT_EQ(tags[1], 1);

  slots[1].count = 1;
  ASSERT_EQ(kernel->Execute(groups + done, 3 - done, values, nulls, slots, tags,
                            mapping, 1 + done),
            2U);
  EXPECT_EQ(slots[0].count, 2);
  EXPECT_DOUBLE_EQ(exact.Round(), 12.0);
  EXPECT_EQ(slots[1].count, 3);
  EXPECT_EQ(slots[1].IntTotal(), platform::Int128{INT64_MAX} + 3);
}

TEST(JitTest, ExactStateMatchesSerializedScalarDigitsAcrossWindows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec spec{.kind = JitStageAggKind::kSumDouble,
                             .meta_kind_byte = 5,
                             .nullable = true};
  const auto kernel = JitGroupAggKernel::Compile(std::span(&spec, 1));
  ASSERT_TRUE(kernel);
  constexpr size_t size = 8192;
  std::array<int64_t, size> data;
  std::array<uint32_t, size> groups, mapping;
  std::array<uint64_t, size / 64> nulls{};
  for (size_t i = 0; i < size; ++i) {
    groups[i] = i % 3;
    mapping[i] = static_cast<uint32_t>(size - 1 - i);
    const int e = i % 3 == 0 ? static_cast<int>(i % 2046) - 1022
                             : static_cast<int>(i % 32) - 30;
    data[i] = std::bit_cast<int64_t>(
        std::ldexp((i & 1) ? -0x1.fffffffffffffp0 : 1.25, e));
    if (i % 13 == 2) nulls[i / 64] |= uint64_t{1} << (i % 64);
  }
  data[3] = std::bit_cast<int64_t>(-0.0);
  data[6] = std::bit_cast<int64_t>(std::numeric_limits<double>::denorm_min());
  data[9] = std::bit_cast<int64_t>(std::numeric_limits<double>::infinity());
  std::array<ExactF64Sum, 3> reference, actual;
  std::array<JitGroupAggSlot, 3> slots{};
  std::array<uint8_t, 3> tags{};
  for (size_t i = 0; i < 3; ++i) slots[i].exact = &actual[i];
  for (size_t i = 0; i < size; ++i) {
    const size_t r = mapping[i];
    if (!(nulls[r / 64] & (uint64_t{1} << (r % 64))))
      reference[groups[i]].Add(std::bit_cast<double>(data[r]));
  }
  const int64_t* values[] = {data.data()};
  const uint64_t* validity[] = {nulls.data()};

  ASSERT_EQ(kernel->Execute(groups.data(), size, values, validity, slots.data(),
                            tags.data(), mapping.data()),
            size);

  for (size_t i = 0; i < 3; ++i) {
    std::string a, b;
    reference[i].Append(&a);
    actual[i].Append(&b);
    EXPECT_EQ(a, b) << i;
  }
}

TEST(ExactF64SumTest, WideAllocationUsesActiveGrantAndCanRetryAfterDenial) {
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coordinator(&budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(1U << 20));
  ASSERT_FALSE(grant.Unlimited());
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);
  const auto bytes = budget.QueryUsed();
  const double tiny = std::numeric_limits<double>::denorm_min();

  {
    ExactF64Sum sum;
    sum.Add(1.0);
    ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));
    EXPECT_EQ(ExactF64Sum::TryAddBits(&sum, std::bit_cast<uint64_t>(tiny), 1),
              0U);
    EXPECT_EQ(sum.Round(), 1.0);
    blocker.ReleaseAll();

    sum.Add(tiny);
    sum.Add(-1.0);

    EXPECT_EQ(sum.Round(), tiny);
    EXPECT_GT(grant.UsedBytes(), 0U);
    EXPECT_EQ(budget.QueryUsed(), bytes);
  }
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(ExactF64SumTest, MergeIsIndependentOfOrderAndPreservesLowerBitsOnSpill) {
  const double large = std::numeric_limits<double>::max();
  const double tiny = std::numeric_limits<double>::denorm_min();
  ExactF64Sum lhs, rhs;
  lhs.Add(large);
  lhs.Add(large);
  lhs.Add(tiny);
  rhs.Add(-large);
  rhs.Add(-large);
  std::string frame;
  rhs.Append(&frame);
  std::string_view encoded(frame);
  ExactF64Sum restored;

  ASSERT_TRUE(restored.Read(&encoded));
  EXPECT_TRUE(encoded.empty());
  restored.Merge(lhs);
  lhs.Merge(rhs);

  EXPECT_EQ(lhs.Round(), tiny);
  EXPECT_EQ(restored.Round(), tiny);
  for (size_t len = 0; len < frame.size(); ++len) {
    std::string_view truncated(frame.data(), len);
    EXPECT_FALSE(restored.Read(&truncated));
  }
}

TEST(ExactF64SumTest, SignedCarriesCrossEveryShiftAndMergeBoundary) {
  const double tiny = std::numeric_limits<double>::denorm_min();
  ASSERT_TRUE(ExactF64Sum::TryAddBits(nullptr, 0, 0));
  for (int shift = 0; shift < 32; ++shift) {
    // Exponent 2 is aligned to a digit. Use every fraction bit.
    const double v = std::ldexp(0x1.fffffffffffffp0, shift + 2);
    ExactF64Sum a, b;
    for (int i = 0; i < 2047; ++i) {
      a.Add(v);
      b.Add(-v);
    }
    a.Add(tiny);
    std::string encoded;
    a.Append(&encoded);
    std::string_view src(encoded);
    ExactF64Sum merged;

    ASSERT_TRUE(merged.Read(&src));
    merged.Merge(b);

    EXPECT_EQ(merged.Round(), tiny) << shift;
    EXPECT_EQ(a.Round(), v * 2047) << shift;
    EXPECT_EQ(b.Round(), -v * 2047) << shift;
  }
}

TEST(ExactF64SumTest, RoundsTiesToEvenAndPreservesIeeeSpecialValues) {
  ExactF64Sum sum, zero;
  zero.Add(-0.0);
  sum.Add(1);
  sum.Add(0x1p-53);

  EXPECT_TRUE(std::signbit(zero.Round()));
  EXPECT_EQ(sum.Round(), 1.0);
  sum.Add(0x1p-52);
  EXPECT_EQ(sum.Round(), 1.0 + 0x1p-51);
  sum.Add(std::numeric_limits<double>::infinity());
  EXPECT_TRUE(std::isinf(sum.Round()));
  sum.Add(-std::numeric_limits<double>::infinity());
  EXPECT_TRUE(std::isnan(sum.Round()));
}

TEST(JitTest, GroupAggKernelFusesCountSumAvgMinMaxAndHandlesOverflow) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<JitGroupAggSpec, 5> specs{{
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = true},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = false},
      {.kind = JitStageAggKind::kMinDouble,
       .meta_kind_byte = 3,
       .nullable = false},
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = false},
  }};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel.has_value());

  const std::array<uint32_t, 4> gids = {0, 1, 0, 1};
  const std::array<int64_t, 4> i64_col = {10, 20, 30, 40};
  const std::array<uint64_t, 1> i64_nulls = {2};
  const std::array<double, 4> dbl_col = {3.5, 1.25, 2.5, 4.75};
  const std::array<const int64_t*, 5> col_vals = {
      nullptr, i64_col.data(), i64_col.data(),
      reinterpret_cast<const int64_t*>(dbl_col.data()), i64_col.data()};
  const std::array<const uint64_t*, 5> col_nulls = {nullptr, i64_nulls.data(),
                                                    nullptr, nullptr, nullptr};
  std::array<JitGroupAggSlot, 10> slots{};
  std::array<uint8_t, 10> metas{};

  const size_t done =
      kernel->Execute(gids.data(), 4, col_vals.data(), col_nulls.data(),
                      slots.data(), metas.data());
  EXPECT_EQ(done, 4U);
  // Group 0: rows 0, 2
  EXPECT_EQ(slots[0].count, 2);
  EXPECT_EQ(slots[1].count, 2);
  EXPECT_EQ(slots[1].value, 40);
  EXPECT_EQ(metas[1], 1U);
  EXPECT_EQ(slots[2].count, 2);
  EXPECT_EQ(slots[2].IntTotal(), 40);
  EXPECT_DOUBLE_EQ(std::bit_cast<double>(slots[3].value), 2.5);
  EXPECT_EQ(slots[4].value, 30);
  // Group 1: rows 1 (null for agg1), 3
  EXPECT_EQ(slots[5].count, 2);
  EXPECT_EQ(slots[6].count, 1);
  EXPECT_EQ(slots[6].value, 40);
  EXPECT_EQ(slots[7].count, 2);
  EXPECT_EQ(slots[7].IntTotal(), 60);
  EXPECT_DOUBLE_EQ(std::bit_cast<double>(slots[8].value), 1.25);
  EXPECT_EQ(slots[9].value, 40);

  // An intermediate sum outside INT64 does not interrupt the other updates.
  const std::array<int64_t, 2> ovf_col = {std::numeric_limits<int64_t>::max(),
                                          1};
  const std::array<uint32_t, 2> ovf_gids = {0, 0};
  const std::array<uint64_t, 2> no_nulls = {0, 0};
  const std::array<double, 2> ok_dbl = {1.0, 2.0};
  const std::array<const int64_t*, 5> ovf_vals = {
      nullptr, ovf_col.data(), ovf_col.data(),
      reinterpret_cast<const int64_t*>(ok_dbl.data()), ovf_col.data()};
  const std::array<const uint64_t*, 5> ovf_nulls = {nullptr, no_nulls.data(),
                                                    nullptr, nullptr, nullptr};
  std::array<JitGroupAggSlot, 5> ovf_slots{};
  std::array<uint8_t, 5> ovf_metas{};
  const size_t ovf_done =
      kernel->Execute(ovf_gids.data(), 2, ovf_vals.data(), ovf_nulls.data(),
                      ovf_slots.data(), ovf_metas.data());
  EXPECT_EQ(ovf_done, 2U);
  EXPECT_EQ(ovf_slots[2].count, 2);
  EXPECT_EQ(ovf_slots[2].IntTotal(), platform::Int128{INT64_MAX} + 1);
  EXPECT_EQ(ovf_slots[0].count, 2);
  EXPECT_EQ(ovf_slots[1].IntTotal(), platform::Int128{INT64_MAX} + 1);
}

TEST(JitTest, IntegerAvgPreservesNumeratorAcrossBatchesUnlikeCastInput) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1},
      {.kind = JitStageAggKind::kSumDouble, .meta_kind_byte = 5}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t gids[] = {0, 0};
  const int64_t integers[] = {9007199254740993LL, -9007199254740992LL};
  const double cast[] = {static_cast<double>(integers[0]),
                         static_cast<double>(integers[1])};
  const int64_t* columns[] = {integers, reinterpret_cast<const int64_t*>(cast)};
  const uint64_t* nulls[] = {nullptr, nullptr};
  ExactF64Sum exact;
  JitGroupAggSlot slots[2]{};
  slots[1].exact = &exact;
  uint8_t tags[2]{};

  for (size_t offset = 0; offset < 2; ++offset)
    ASSERT_EQ(
        kernel->Execute(gids, 1, columns, nulls, slots, tags, nullptr, offset),
        1U);

  EXPECT_EQ(slots[0].count, 2);
  EXPECT_EQ(slots[0].IntTotal(), 1);
  EXPECT_EQ(slots[1].count, 2);
  EXPECT_EQ(exact.Round(), 0.0);
}

TEST(ExactF64SumTest,
     InlineUpdatesRequireExactArithmeticAndLeaveStateOnRejection) {
  std::fenv_t saved;
  ASSERT_EQ(std::fegetenv(&saved), 0);
  const ScopeExit restore([&] { std::fesetenv(&saved); });
  const double tiny = std::numeric_limits<double>::denorm_min();
  double sum = 11;

  ASSERT_EQ(std::fesetround(FE_DOWNWARD), 0);
  EXPECT_FALSE(ExactF64Sum::TryInlineAdd(1.0, 2.0, &sum));
  ASSERT_EQ(std::fesetenv(&saved), 0);
  EXPECT_FALSE(ExactF64Sum::TryInlineAdd(1.0, tiny, &sum));
  EXPECT_FALSE(ExactF64Sum::TryInlineAdd(
      1.0, std::numeric_limits<double>::infinity(), &sum));
  EXPECT_FALSE(ExactF64Sum::TryInlineAdd(
      1.0, std::numeric_limits<double>::quiet_NaN(), &sum));
  EXPECT_EQ(sum, 11);
  ASSERT_TRUE(ExactF64Sum::TryInlineAdd(tiny, tiny, &sum));
  EXPECT_EQ(std::bit_cast<uint64_t>(sum), 2U);
}

TEST(ExactF64SumTest, ScalarFallbackRoundsAtBothBinary64Boundaries) {
  ExactF64Sum tiny, huge, overflow;
  tiny.Add(-0x1p-1074);
  tiny.Add(-0x1p-1074);
  huge.Add(std::numeric_limits<double>::max());
  huge.Add(0x1p970);  // Half an ulp, ties to infinity.
  overflow.Add(std::numeric_limits<double>::max());
  overflow.Add(std::numeric_limits<double>::max());
  std::fenv_t saved;
  ASSERT_EQ(std::fegetenv(&saved), 0);
  const ScopeExit restore([&] { std::fesetenv(&saved); });

  ASSERT_EQ(std::fesetround(FE_DOWNWARD), 0);
#if defined(__SSE2__)
  _MM_SET_FLUSH_ZERO_MODE(_MM_FLUSH_ZERO_ON);
#endif

  EXPECT_EQ(std::bit_cast<uint64_t>(tiny.Round()), (uint64_t{1} << 63) | 2);
  EXPECT_EQ(huge.Round(), std::numeric_limits<double>::infinity());
  EXPECT_EQ(overflow.Round(), std::numeric_limits<double>::infinity());
}

TEST(JitTest, LazySumChecksWorkerEnvironmentBeforeCommit) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumDouble, .lazy_exact_f64 = true}};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel);
  const uint32_t ids[] = {0};
  const int64_t tiny = 1;  // Least positive binary64 subnormal, as bits.
  const int64_t* values[] = {nullptr, &tiny};
  const uint64_t* nulls[] = {nullptr, nullptr};
  JitGroupAggSlot slots[2]{};
  uint8_t tags[2]{};
  auto run = [&] {
    return kernel->Execute(ids, 1, values, nulls, slots, tags);
  };
  std::fenv_t saved;
  ASSERT_EQ(std::fegetenv(&saved), 0);
  const ScopeExit restore([&] { std::fesetenv(&saved); });

  ASSERT_EQ(std::fesetround(FE_UPWARD), 0);
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(slots[0].count, 0);
  EXPECT_EQ(tags[1], 0);
  ASSERT_EQ(std::fesetenv(&saved), 0);
#if defined(__SSE2__)
  _MM_SET_FLUSH_ZERO_MODE(_MM_FLUSH_ZERO_ON);
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(slots[0].count, 0);
  ASSERT_EQ(std::fesetenv(&saved), 0);
#endif

  ASSERT_EQ(run(), 1U);
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(slots[0].count, 2);
  EXPECT_EQ(slots[1].value, 2);
}

TEST(JitTest, GroupAggKernelLazyExactF64StaysInlineAndPromotesAtomically) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<JitGroupAggSpec, 2> specs{{
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 3,
       .nullable = false,
       .lazy_exact_f64 = true},
  }};
  const auto kernel = JitGroupAggKernel::Compile(specs);
  ASSERT_TRUE(kernel.has_value());

  const std::array<double, 4> vals = {10.0, 20.0, 0.1, 0.2};
  const std::array<uint32_t, 4> gids = {0, 0, 1, 1};
  const std::array<const int64_t*, 2> col_vals = {
      nullptr, reinterpret_cast<const int64_t*>(vals.data())};
  const std::array<const uint64_t*, 2> col_nulls = {nullptr, nullptr};
  std::array<JitGroupAggSlot, 4> slots{};
  std::array<uint8_t, 4> metas{};

  const uint32_t repeated[] = {2, 0};
  EXPECT_EQ(kernel->Execute(gids.data(), 2, col_vals.data(), col_nulls.data(),
                            slots.data(), metas.data(), nullptr, 0, repeated),
            0U);
  EXPECT_EQ(slots[0].count, 0);
  EXPECT_EQ(slots[1].count, 0);
  EXPECT_EQ(metas[1], 0U);

  // Rows 0,1 (10.0 + 20.0) and row 2 (0.1 into empty) succeed inline; row 3
  // (0.1 + 0.2 has non-zero TwoSum rounding error) bails out atomically before
  // mutating group 1's count or sum.
  const size_t done =
      kernel->Execute(gids.data(), 4, col_vals.data(), col_nulls.data(),
                      slots.data(), metas.data());
  EXPECT_EQ(done, 3U);
  EXPECT_EQ(slots[0].count, 2);
  EXPECT_EQ(metas[1], 3U);
  EXPECT_DOUBLE_EQ(std::bit_cast<double>(slots[1].value), 30.0);
  EXPECT_EQ(slots[2].count, 1);
  EXPECT_EQ(metas[3], 3U);
  EXPECT_DOUBLE_EQ(std::bit_cast<double>(slots[3].value), 0.1);

  // Promote group 1 to ExactF64Sum (tag 5) and replay row 3 through the kernel.
  ExactF64Sum exact;
  exact.Add(std::bit_cast<double>(slots[3].value));
  slots[3].exact = &exact;
  metas[3] = 5U;
  const size_t done2 =
      kernel->Execute(gids.data() + 3, 1, col_vals.data(), col_nulls.data(),
                      slots.data(), metas.data(), nullptr, 3);
  EXPECT_EQ(done2, 1U);
  EXPECT_EQ(slots[2].count, 2);
  EXPECT_EQ(metas[3], 5U);
  ExactF64Sum expected;
  expected.Add(0.1);
  expected.Add(0.2);
  EXPECT_DOUBLE_EQ(exact.Round(), expected.Round());
}

namespace {

struct IrDumpCapture {
  std::filesystem::path dir;
  ScopedEnvVar dump_env;
  ScopedEnvVar opt_env;
  ScopedEnvVar tier_env;

  static std::filesystem::path MakeDir() {
    auto p = std::filesystem::temp_directory_path() /
             ("lamb-ir-step0-" + RandomString());
    std::filesystem::create_directories(p);
    return p;
  }

  IrDumpCapture()
      : dir(MakeDir()),
        dump_env("TINYLAMB_JIT_DUMP_DIR", dir.string().c_str()),
        opt_env("TINYLAMB_JIT_DISABLE_OPT", "0"),
        tier_env("TINYLAMB_JIT_TIER", nullptr) {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  }

  ~IrDumpCapture() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }

  [[nodiscard]] std::vector<std::string> ReadMatching(
      std::string_view tag_prefix, std::string_view suffix) const {
    std::vector<std::filesystem::path> paths;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
      const auto name = entry.path().filename().string();
      if (!name.starts_with(tag_prefix) || !name.ends_with(suffix)) continue;
      if (suffix == ".ll" && name.ends_with(".pre.ll")) continue;
      paths.push_back(entry.path());
    }
    std::ranges::sort(paths);
    std::vector<std::string> out;
    out.reserve(paths.size());
    for (const auto& p : paths) {
      std::ifstream in(p);
      out.emplace_back(std::istreambuf_iterator<char>(in),
                       std::istreambuf_iterator<char>());
    }
    return out;
  }
};

std::string ExtractIrFunction(std::string_view ir, std::string_view name) {
  const std::string needle = "@" + std::string(name) + "(";
  size_t pos = 0;
  while ((pos = ir.find(needle, pos)) != std::string_view::npos) {
    const size_t line_start = ir.rfind('\n', pos);
    const size_t start =
        line_start == std::string_view::npos ? 0 : line_start + 1;
    if (ir.substr(start, pos - start).starts_with("define ")) {
      const size_t end = ir.find("\n}", pos);
      if (end == std::string_view::npos) return {};
      return std::string(ir.substr(start, end + 2 - start));
    }
    pos += needle.size();
  }
  return {};
}

std::string ExtractIrDeclare(std::string_view ir, std::string_view name) {
  const std::string needle = "@" + std::string(name) + "(";
  size_t pos = 0;
  while ((pos = ir.find(needle, pos)) != std::string_view::npos) {
    const size_t line_start = ir.rfind('\n', pos);
    const size_t start =
        line_start == std::string_view::npos ? 0 : line_start + 1;
    if (ir.substr(start, pos - start).starts_with("declare ")) {
      const size_t end = ir.find('\n', pos);
      return std::string(ir.substr(start, end == std::string_view::npos
                                              ? ir.size() - start
                                              : end - start));
    }
    pos += needle.size();
  }
  return {};
}

std::string ExtractAttrGroup(std::string_view ir, std::string_view decl_line) {
  const size_t hash = decl_line.rfind('#');
  if (hash == std::string_view::npos) return {};
  size_t end = hash + 1;
  while (end < decl_line.size() && decl_line[end] >= '0' &&
         decl_line[end] <= '9')
    ++end;
  const std::string key =
      "attributes " + std::string(decl_line.substr(hash, end - hash)) + " = {";
  const size_t pos = ir.find(key);
  if (pos == std::string_view::npos) return {};
  const size_t close = ir.find('}', pos);
  return close == std::string_view::npos
             ? std::string{}
             : std::string(ir.substr(pos, close + 1 - pos));
}

std::vector<std::string> ExtractIrParams(std::string_view header_line) {
  const size_t lp = header_line.find('(');
  if (lp == std::string_view::npos) return {};
  std::vector<std::string> params;
  int depth = 0;
  size_t cur = lp + 1;
  for (size_t i = lp; i < header_line.size(); ++i) {
    const char c = header_line[i];
    if (c == '(') {
      ++depth;
    } else if (c == ')') {
      --depth;
      if (depth == 0) {
        if (i > cur) params.emplace_back(header_line.substr(cur, i - cur));
        break;
      }
    } else if (c == ',' && depth == 1) {
      params.emplace_back(header_line.substr(cur, i - cur));
      cur = i + 1;
    }
  }
  return params;
}

bool HasNoCaptureAttr(std::string_view param) {
  return param.find("nocapture") != std::string_view::npos ||
         param.find("captures(none)") != std::string_view::npos;
}

bool HasForbiddenFastMath(std::string_view ir) {
  std::istringstream in{std::string(ir)};
  std::string line;
  static constexpr std::array<std::string_view, 7> kFpOps{
      " fadd ", " fsub ", " fmul ", " fdiv ", " frem ", " fneg ", " fcmp "};
  while (std::getline(in, line)) {
    if (line.empty() || (line[0] != ' ' && line[0] != '\t')) continue;
    const size_t comment = line.find(';');
    const std::string_view code = std::string_view(line).substr(0, comment);
    const bool is_fp = std::ranges::any_of(kFpOps, [&](std::string_view op) {
      return code.find(op) != std::string_view::npos;
    });
    if (!is_fp) continue;
    if (code.find(" fast ") != std::string_view::npos ||
        code.find(" reassoc ") != std::string_view::npos ||
        code.find(" contract ") != std::string_view::npos) {
      return true;
    }
  }
  return false;
}

struct IrBlock {
  std::string label;
  std::string body;
  std::vector<std::string> succs;
};

std::vector<IrBlock> ParseIrBlocks(std::string_view fn_ir) {
  std::vector<IrBlock> blocks;
  std::istringstream in{std::string(fn_ir)};
  std::string line;
  std::getline(in, line);  // Skip `define ... {`.
  while (std::getline(in, line)) {
    if (line.empty() || line[0] == '}' || line[0] == ';') continue;
    if (line[0] != ' ' && line[0] != '\t') {
      const size_t colon = line.find(':');
      if (colon != std::string::npos) {
        blocks.push_back({line.substr(0, colon), {}, {}});
        continue;
      }
    }
    if (blocks.empty()) blocks.push_back({"entry", {}, {}});
    blocks.back().body.append(line).push_back('\n');
    const std::string_view code =
        std::string_view(line).substr(0, line.find(';'));
    const size_t first = code.find_first_not_of(" \t");
    if (first == std::string_view::npos) continue;
    const auto trimmed = code.substr(first);
    if (trimmed.starts_with("br ") || trimmed.starts_with("switch ")) {
      size_t p = 0;
      while ((p = trimmed.find("label %", p)) != std::string_view::npos) {
        p += 7;
        size_t e = p;
        while (e < trimmed.size() && trimmed[e] != ',' && trimmed[e] != ' ' &&
               trimmed[e] != ']' && trimmed[e] != '\t')
          ++e;
        blocks.back().succs.emplace_back(trimmed.substr(p, e - p));
        p = e;
      }
    }
  }
  return blocks;
}

struct NaturalLoopStats {
  size_t loop_count{0};
  size_t max_exits{0};
  size_t load_ptr_in_loops{0};
};

// Returns the number of natural loops in `fn_ir`, the maximum number of
// exiting blocks across them (0 if acyclic), and the number of `load ptr`
// occurrences inside any natural-loop block.
NaturalLoopStats AnalyzeNaturalLoops(std::string_view fn_ir) {
  const auto blocks = ParseIrBlocks(fn_ir);
  const size_t n = blocks.size();
  if (n == 0) return {};
  std::unordered_map<std::string, size_t> idx;
  for (size_t i = 0; i < n; ++i) idx.emplace(blocks[i].label, i);
  std::vector<std::vector<size_t>> succ(n), pred(n);
  for (size_t i = 0; i < n; ++i) {
    for (const auto& s : blocks[i].succs) {
      if (const auto it = idx.find(s); it != idx.end()) {
        succ[i].push_back(it->second);
        pred[it->second].push_back(i);
      }
    }
  }
  // Simple dominator check: does `h` dominate `target` from entry (0)?
  auto dominates = [&](size_t h, size_t target) {
    if (h == target) return true;
    if (h == 0) return true;
    std::vector<uint8_t> seen(n, 0);
    std::vector<size_t> stack{0};
    seen[0] = 1;
    while (!stack.empty()) {
      const size_t cur = stack.back();
      stack.pop_back();
      if (cur == target) return false;
      for (size_t nx : succ[cur]) {
        if (nx == h || seen[nx]) continue;
        seen[nx] = 1;
        stack.push_back(nx);
      }
    }
    return true;
  };
  std::unordered_map<size_t, std::unordered_set<size_t>> loops;
  for (size_t l = 0; l < n; ++l) {
    for (size_t h : succ[l]) {
      if (!dominates(h, l)) continue;
      auto& body = loops[h];
      body.insert(h);
      std::vector<size_t> stack;
      if (body.insert(l).second) stack.push_back(l);
      while (!stack.empty()) {
        const size_t cur = stack.back();
        stack.pop_back();
        for (size_t p : pred[cur]) {
          if (body.insert(p).second) stack.push_back(p);
        }
      }
    }
  }
  size_t max_exits = 0;
  std::unordered_set<size_t> in_any_loop;
  for (const auto& [h, body] : loops) {
    size_t exiting = 0;
    for (size_t b : body) {
      in_any_loop.insert(b);
      if (std::ranges::any_of(succ[b],
                              [&](size_t s) { return !body.contains(s); })) {
        ++exiting;
      }
    }
    max_exits = std::max(max_exits, exiting);
  }
  size_t load_ptr_in_loops = 0;
  for (size_t b : in_any_loop) {
    if (blocks[b].body.find("load ptr") != std::string::npos) {
      ++load_ptr_in_loops;
    }
  }
  return {loops.size(), max_exits, load_ptr_in_loops};
}

void ExpectCommonIrInvariants(std::string_view ir, std::string_view label) {
  EXPECT_EQ(ir.find("inttoptr"), std::string_view::npos) << label;
  EXPECT_EQ(ir.find("!invariant.load"), std::string_view::npos) << label;
  EXPECT_FALSE(HasForbiddenFastMath(ir)) << label;
}

}  // namespace

TEST(JitTest, Step0StageIrHasAliasAttrsHoistedDescriptorsAndSingleExit) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  IrDumpCapture dump;
  const auto affine = AffineStage();
  const auto pred = PredicateStage(BinaryOperation::kLessThan);
  const LambScalar dbl_stage{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BinaryOperation::kMultiply, ValueType::kDouble},
       {kFrameSlot, 0, 0, {}, ValueType::kDouble},
       {kBinary, 2, 3, BinaryOperation::kAdd, ValueType::kDouble}}};
  const JitPackedLayout layout{.bits = 12};
  const uint8_t col_map[] = {0};

  ASSERT_TRUE(JitInt64Kernels::CompileStage(affine));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(dbl_stage));
  ASSERT_TRUE(JitInt64Kernels::CompileSelection(pred));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(affine, &pred));
  ASSERT_TRUE(JitInt64Kernels::CompilePackedSelection(
      pred, std::span(&layout, 1), col_map));

  const auto pre_files = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opt_files = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pre_files.size(), 5U);
  ASSERT_EQ(opt_files.size(), 5U);
  size_t prof_opt_count = 0;
  for (size_t i = 0; i < pre_files.size(); ++i) {
    const auto& pre = pre_files[i];
    const auto& opt = opt_files[i];
    ExpectCommonIrInvariants(pre, "stage.pre." + std::to_string(i));
    ExpectCommonIrInvariants(opt, "stage.ll." + std::to_string(i));
    EXPECT_NE(pre.find("!prof"), std::string::npos) << "stage.pre." << i;
    EXPECT_NE(pre.find("branch_weights"), std::string::npos)
        << "stage.pre." << i;
    if (opt.find("!prof") != std::string::npos) ++prof_opt_count;

    const auto inner_pre =
        ExtractIrFunction(pre, "tinylamb_scalar_stage_inner");
    ASSERT_FALSE(inner_pre.empty()) << "stage.pre." << i;
    EXPECT_EQ(inner_pre.find("load ptr"), std::string::npos)
        << "descriptor reload in inner stage.pre." << i;
    EXPECT_EQ(inner_pre.find("alloca i64"), std::string::npos)
        << "stage.pre." << i;

    const auto header = inner_pre.substr(0, inner_pre.find('\n'));
    EXPECT_NE(header.find("define internal "), std::string::npos) << header;
    size_t ro_count = 0, out_count = 0, rmw_null_count = 0;
    for (const auto& param : ExtractIrParams(header)) {
      if (param.find("ptr") == std::string::npos) continue;
      if (param.find("writeonly") != std::string::npos) {
        EXPECT_NE(param.find("noalias"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
        ++out_count;
      } else if (param.find("noalias") != std::string::npos) {
        // Output uint64_t null bitmap uses RMW for non-word-aligned offsets
        // (L13), so it must be noalias + align 8 without writeonly/readonly.
        EXPECT_EQ(param.find("readonly"), std::string::npos) << param;
        EXPECT_NE(param.find("align 8"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
        ++rmw_null_count;
      } else {
        EXPECT_NE(param.find("readonly"), std::string::npos) << param;
        EXPECT_EQ(param.find("noalias"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
        ++ro_count;
      }
    }
    EXPECT_GE(ro_count, 2U) << header;
    EXPECT_GE(out_count, 1U) << header;
    EXPECT_EQ(rmw_null_count, (i == 0 || i == 1 || i == 3) ? 1U : 0U) << header;

    const auto pre_stats = AnalyzeNaturalLoops(inner_pre);
    EXPECT_GE(pre_stats.loop_count, 1U) << "stage.pre." << i;
    EXPECT_EQ(pre_stats.max_exits, 1U) << "stage.pre." << i << "\n"
                                       << inner_pre;
    EXPECT_EQ(pre.find("noinline"), std::string::npos) << "stage.pre." << i;

    // Tier B (O2) inlines the internal M2 inner kernel into the outer entry
    // function and lowers its `noalias` params into `!noalias` metadata so
    // >6-arg stages avoid stack-passed ABI reloads.
    EXPECT_TRUE(ExtractIrFunction(opt, "tinylamb_scalar_stage_inner").empty())
        << "stage.ll." << i;
    const auto outer_opt = ExtractIrFunction(opt, "tinylamb_scalar_stage");
    ASSERT_FALSE(outer_opt.empty()) << "stage.ll." << i;
    EXPECT_NE(opt.find("!noalias"), std::string::npos) << "stage.ll." << i;
    const auto opt_stats = AnalyzeNaturalLoops(outer_opt);
    EXPECT_GE(opt_stats.loop_count, 1U) << "stage.ll." << i;
    EXPECT_EQ(opt_stats.max_exits, 1U) << "stage.ll." << i << "\n" << outer_opt;
    EXPECT_EQ(opt_stats.load_ptr_in_loops, 0U)
        << "descriptor reload in loop of stage.ll." << i << "\n"
        << outer_opt;
  }
  // Fallible stages (affine, dbl_stage, fused) retain !prof after O2.
  EXPECT_GE(prof_opt_count, 3U);
}

TEST(JitTest, Step0WideStageUsesAliasScopeMetadataAndMatchesResults) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  constexpr size_t kOutputs = 16;  // 16 * 5 (2 in + lit + 2 out) + 2 = 82 > 64.
  constexpr size_t kRows = 65;
  IrDumpCapture dump;
  const auto affine = AffineStage();
  std::vector<const LambScalar*> progs(kOutputs, &affine);

  auto kernel = JitInt64Kernels::CompileStage(progs);
  ASSERT_TRUE(kernel.has_value());

  const auto pre_files = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opt_files = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pre_files.size(), 1U);
  ASSERT_EQ(opt_files.size(), 1U);
  ExpectCommonIrInvariants(pre_files[0], "wide.pre");
  ExpectCommonIrInvariants(opt_files[0], "wide.ll");
  EXPECT_TRUE(
      ExtractIrFunction(pre_files[0], "tinylamb_scalar_stage_inner").empty());
  EXPECT_NE(pre_files[0].find("!alias.scope"), std::string::npos);
  EXPECT_NE(pre_files[0].find("!noalias"), std::string::npos);
  const auto outer_pre =
      ExtractIrFunction(pre_files[0], "tinylamb_scalar_stage");
  for (const auto& blk : ParseIrBlocks(outer_pre)) {
    if (blk.label == "entry") continue;
    EXPECT_EQ(blk.body.find("load ptr"), std::string::npos) << blk.label;
  }

  std::vector<int64_t> in_vals(kRows);
  std::iota(in_vals.begin(), in_vals.end(), -10);
  const std::array<uint64_t, 2> in_nulls{1ULL << 63, 1ULL};
  const LambScalar::Input shared_in{in_vals.data(), in_nulls.data()};
  std::vector<std::array<int64_t, 2>> lits(kOutputs);
  const size_t out_words = (kRows + 63U) / 64U;
  std::vector<int64_t> out_vals(kOutputs * kRows, 0);
  std::vector<uint64_t> out_nulls(kOutputs * out_words, 9);
  std::vector<LambScalar::Output> outs;
  outs.reserve(kOutputs);
  for (size_t o = 0; o < kOutputs; ++o) {
    lits[o] = {static_cast<int64_t>(o + 1), static_cast<int64_t>(o * 10)};
    outs.push_back({&shared_in, lits[o].data(), out_vals.data() + o * kRows,
                    out_nulls.data() + o * out_words});
  }

  ASSERT_EQ(kernel->RunStage(outs, nullptr, kRows), kRows);
  for (size_t o = 0; o < kOutputs; ++o) {
    for (size_t r = 0; r < kRows; ++r) {
      const bool is_null = (r == 63 || r == 64);
      EXPECT_EQ(((out_nulls[o * out_words + (r >> 6)] >> (r & 63U)) & 1U) != 0,
                is_null);
      if (!is_null) {
        EXPECT_EQ(out_vals[o * kRows + r],
                  in_vals[r] * lits[o][0] + lits[o][1]);
      }
    }
  }
}

TEST(JitTest, Step0HelperDeclarationsUseOrcSymbolsAndRegisterReturnAbi) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  IrDumpCapture dump;
  const LambScalar bytes_lt{
      {{kInput, 0, 0, {}, ValueType::kBytes},
       {kInput, 1, 0, {}, ValueType::kBytes},
       {kBinary, 0, 1, BinaryOperation::kLessThan, ValueType::kInt64}}};
  const LambScalar text_like{
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kFrameSlot, 0, 0, {}, ValueType::kVarChar},
       LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kLikeDesc, 0, 0,
                                     ValueType::kVarChar),
       {kBinary, 0, 1, BinaryOperation::kLike, ValueType::kInt64}}};
  const LambScalar in_set{
      {{kInput, 0},
       LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                                     ValueType::kInt64),
       {kInSet, 0, 0}}};
  const LambScalar cast_int{{{kInput, 0, 0, {}, ValueType::kVarChar},
                             {kCast, 0, 0, {}, ValueType::kInt64}}};
  const LambScalar len_upper{
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kCallBuiltin, 0, 0, {}, ValueType::kVarChar, {}, SF::kUpper, 1},
       {kCallBuiltin, 1, 0, {}, ValueType::kInt64, {}, SF::kLength, 1}}};
  const LambScalar lit_coalesce{{{kInput, 0, 0, {}, ValueType::kVarChar},
                                 {kFrameSlot, 0, 0, {}, ValueType::kVarChar},
                                 {kCoalesce, 0, 1, {}, ValueType::kVarChar}}};
  const LambScalar num_add{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kFrameSlot, 0, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BinaryOperation::kAdd, ValueType::kNumeric}}};
  // SQRT is lowered inline to llvm.sqrt.f64 (E4); LN exercises the
  // TinylambFixedBuiltin register-return ORC helper declaration.
  const LambScalar ln_dbl{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kCallBuiltin, 0, 0, {}, ValueType::kDouble, {}, SF::kLn, 1}}};

  for (const auto* p : {&bytes_lt, &text_like, &in_set, &cast_int, &len_upper,
                        &lit_coalesce, &num_add, &ln_dbl}) {
    ASSERT_TRUE(p->Valid());
    ASSERT_TRUE(JitInt64Kernels::CompileStage(*p));
  }

  std::string all_pre;
  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "helper.pre");
    EXPECT_EQ(pre.find("alloca i64"), std::string::npos);
    if (pre.find("@TinylambCastScalarText(") != std::string::npos) {
      EXPECT_EQ(pre.find("@TinylambFinishLane("), std::string::npos)
          << "non-allocating CAST(VARCHAR AS INT64) must not call FinishLane";
    }
    all_pre.append(pre).push_back('\n');
  }
  for (const auto& opt : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
    ExpectCommonIrInvariants(opt, "helper.ll");
  }

  auto check_decl = [&](std::string_view sym, std::string_view ret_substr,
                        bool expect_memory_attr) {
    for (const auto& pre :
         dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
      const auto decl = ExtractIrDeclare(pre, sym);
      if (decl.empty()) continue;
      EXPECT_NE(decl.find(ret_substr), std::string::npos) << decl;
      const auto attrs = ExtractAttrGroup(pre, decl);
      EXPECT_NE(attrs.find("nounwind"), std::string::npos)
          << sym << ": " << attrs;
      EXPECT_NE(attrs.find("willreturn"), std::string::npos)
          << sym << ": " << attrs;
      if (expect_memory_attr) {
        EXPECT_NE(attrs.find("memory("), std::string::npos)
            << sym << ": " << attrs;
      }
      return decl;
    }
    ADD_FAILURE() << "missing declaration for @" << sym;
    return std::string{};
  };

  check_decl("memcmp", "i32 @memcmp(", true);
  EXPECT_EQ(all_pre.find("@TinylambBindLike"), std::string::npos);
  EXPECT_EQ(all_pre.find("@TinylambBindIn"), std::string::npos);
  check_decl("TinylambProbeIn", "i64 @TinylambProbeIn(", true);
  check_decl("TinylambCompareText", "i64 @TinylambCompareText(", true);
  check_decl("TinylambCastScalarText", "{ i64, i64 } @TinylambCastScalarText(",
             false);
  check_decl("TinylambNumericLeaf", "ptr @TinylambNumericLeaf(", false);
  check_decl("TinylambStoreNumeric", "ptr @TinylambStoreNumeric(", false);
  check_decl("TinylambNumericOp", "{ i64, i64 } @TinylambNumericOp(", false);
  check_decl("TinylambFixedBuiltin", "{ i64, i64 } @TinylambFixedBuiltin(",
             true);
  check_decl("TinylambFinishLane", "void @TinylambFinishLane(", false);

  const auto text_decl = check_decl("TinylambTextResult",
                                    "{ ptr, i64 } @TinylambTextResult(", false);
  const auto text_params = ExtractIrParams(text_decl);
  ASSERT_EQ(text_params.size(), 8U) << text_decl;
  EXPECT_TRUE(HasNoCaptureAttr(text_params[0])) << text_decl;
  for (size_t idx : {3U, 4U, 7U}) {
    EXPECT_NE(text_params[idx].find("readonly"), std::string::npos)
        << text_decl;
    EXPECT_FALSE(HasNoCaptureAttr(text_params[idx]))
        << "borrowed text arg " << idx
        << " must not be nocapture: " << text_decl;
  }

  const auto lit_decl =
      check_decl("TinylambLiteralSlice", "ptr @TinylambLiteralSlice(", false);
  const auto lit_params = ExtractIrParams(lit_decl);
  ASSERT_EQ(lit_params.size(), 2U) << lit_decl;
  EXPECT_TRUE(HasNoCaptureAttr(lit_params[0])) << lit_decl;
  EXPECT_FALSE(HasNoCaptureAttr(lit_params[1])) << lit_decl;
  EXPECT_NE(all_pre.find("arena.rewind:"), std::string::npos);
}

TEST(JitTest, Step0GroupAggAndProbeIrContracts) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  IrDumpCapture dump;
  const JitGroupAggSpec int_specs[] = {
      {.kind = JitStageAggKind::kCountExpr, .nullable = true},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = true},
  };
  const JitGroupAggSpec f64_specs[] = {
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 5,
       .nullable = true,
       .lazy_exact_f64 = false},
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 3,
       .nullable = true,
       .lazy_exact_f64 = true},
      {.kind = JitStageAggKind::kMinDouble, .meta_kind_byte = 3},
  };

  ASSERT_TRUE(JitGroupAggKernel::Compile(int_specs));
  ASSERT_TRUE(JitGroupAggKernel::Compile(f64_specs));
  ASSERT_TRUE(JitProbe({LowProbe::Layout::kInline, 1}));
  ASSERT_TRUE(JitProbe({LowProbe::Layout::kGroupId, 2}));
  ASSERT_TRUE(JitProbe({LowProbe::Layout::kBytes, 1}));

  const auto ga_pre = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  const auto ga_opt = dump.ReadMatching("tinylamb_group_agg-", ".ll");
  ASSERT_EQ(ga_pre.size(), 2U);
  ASSERT_EQ(ga_opt.size(), 2U);
  bool saw_int_ga = false, saw_exact_ga = false;
  for (size_t i = 0; i < ga_pre.size(); ++i) {
    ExpectCommonIrInvariants(ga_pre[i], "ga.pre." + std::to_string(i));
    ExpectCommonIrInvariants(ga_opt[i], "ga.ll." + std::to_string(i));
    EXPECT_NE(ga_pre[i].find("!prof"), std::string::npos);
    EXPECT_NE(ga_opt[i].find("!prof"), std::string::npos);
    const auto inner =
        ExtractIrFunction(ga_pre[i], "tinylamb_group_agg_exec_inner");
    ASSERT_FALSE(inner.empty());
    EXPECT_EQ(ga_pre[i].find("noinline"), std::string::npos) << "ga.pre." << i;
    EXPECT_TRUE(
        ExtractIrFunction(ga_opt[i], "tinylamb_group_agg_exec_inner").empty())
        << "ga.ll." << i;
    EXPECT_NE(ga_opt[i].find("!noalias"), std::string::npos) << "ga.ll." << i;
    const auto header = inner.substr(0, inner.find('\n'));
    const auto params = ExtractIrParams(header);
    // gids, count, slots, tags, mapping, offset, weights, packed, ...
    ASSERT_GE(params.size(), 10U) << header;
    EXPECT_NE(params[2].find("noalias"), std::string::npos) << header;
    EXPECT_EQ(params[2].find("writeonly"), std::string::npos) << header;
    EXPECT_NE(params[3].find("noalias"), std::string::npos) << header;
    EXPECT_EQ(params[3].find("writeonly"), std::string::npos) << header;
    for (size_t p = 8; p < params.size(); ++p) {
      EXPECT_NE(params[p].find("readonly"), std::string::npos) << params[p];
      EXPECT_EQ(params[p].find("noalias"), std::string::npos) << params[p];
      EXPECT_TRUE(HasNoCaptureAttr(params[p])) << params[p];
    }
    if (ga_pre[i].find("@TinylambExactAddBits(") != std::string::npos) {
      saw_exact_ga = true;
      EXPECT_FALSE(ExtractIrDeclare(ga_pre[i], "TinylambExactAddBits").empty());
      EXPECT_NE(ga_pre[i].find("twosum.check:"), std::string::npos);
    } else {
      saw_int_ga = true;
      EXPECT_EQ(inner.find("load ptr"), std::string::npos) << inner;
    }
  }
  EXPECT_TRUE(saw_int_ga);
  EXPECT_TRUE(saw_exact_ga);

  const auto pr_pre = dump.ReadMatching("tinylamb_probe-", ".pre.ll");
  const auto pr_opt = dump.ReadMatching("tinylamb_probe-", ".ll");
  ASSERT_EQ(pr_pre.size(), 3U);
  ASSERT_EQ(pr_opt.size(), 3U);
  bool saw_batch = false, saw_bytes = false;
  for (size_t i = 0; i < pr_pre.size(); ++i) {
    ExpectCommonIrInvariants(pr_pre[i], "probe.pre." + std::to_string(i));
    ExpectCommonIrInvariants(pr_opt[i], "probe.ll." + std::to_string(i));
    EXPECT_NE(pr_pre[i].find("!prof"), std::string::npos);
    EXPECT_NE(pr_opt[i].find("!prof"), std::string::npos);

    const auto probe_fn = ExtractIrFunction(pr_pre[i], "tinylamb_probe");
    ASSERT_FALSE(probe_fn.empty());
    const auto p_header = probe_fn.substr(0, probe_fn.find('\n'));
    for (const auto& param : ExtractIrParams(p_header)) {
      if (param.find("ptr") == std::string::npos) continue;
      EXPECT_NE(param.find("readonly"), std::string::npos) << param;
      EXPECT_EQ(param.find("noalias"), std::string::npos) << param;
      EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
    }
    if (probe_fn.find("bytes.word.b:") != std::string::npos) {
      saw_bytes = true;
      EXPECT_NE(probe_fn.find("load i64, ptr"), std::string::npos);
      EXPECT_NE(probe_fn.find("align 1"), std::string::npos);
      EXPECT_NE(probe_fn.find("load i32, ptr"), std::string::npos);
    }
    const auto batch_pre = ExtractIrFunction(pr_pre[i], "tinylamb_probe_batch");
    if (!batch_pre.empty()) {
      saw_batch = true;
      EXPECT_NE(batch_pre.find("@llvm.prefetch"), std::string::npos);
      const auto batch_opt =
          ExtractIrFunction(pr_opt[i], "tinylamb_probe_batch");
      EXPECT_NE(batch_opt.find("@llvm.prefetch"), std::string::npos);
      const auto bp =
          ExtractIrParams(batch_pre.substr(0, batch_pre.find('\n')));
      ASSERT_EQ(bp.size(), 9U);
      for (size_t idx : {0U, 2U, 3U, 4U}) {
        EXPECT_NE(bp[idx].find("readonly"), std::string::npos) << bp[idx];
        EXPECT_EQ(bp[idx].find("noalias"), std::string::npos) << bp[idx];
      }
      EXPECT_NE(bp[8].find("noalias"), std::string::npos) << bp[8];
      EXPECT_NE(bp[8].find("writeonly"), std::string::npos) << bp[8];

      const auto link_pre = ExtractIrFunction(pr_pre[i], "tinylamb_link");
      const auto lp = ExtractIrParams(link_pre.substr(0, link_pre.find('\n')));
      ASSERT_EQ(lp.size(), 9U);
      EXPECT_NE(lp[0].find("noalias"), std::string::npos) << lp[0];
      EXPECT_EQ(lp[0].find("writeonly"), std::string::npos) << lp[0];
      EXPECT_NE(lp[2].find("noalias"), std::string::npos) << lp[2];
      EXPECT_EQ(lp[2].find("writeonly"), std::string::npos) << lp[2];
      EXPECT_NE(lp[3].find("noalias"), std::string::npos) << lp[3];
      EXPECT_NE(lp[3].find("writeonly"), std::string::npos) << lp[3];
      EXPECT_NE(lp[7].find("readonly"), std::string::npos) << lp[7];
    }
  }
  EXPECT_TRUE(saw_batch);
  EXPECT_TRUE(saw_bytes);
}

TEST(JitTest, Step0StageParityAcrossBoundaryLengthsSpecialFloatsAndErrors) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble)});
  const auto ast_div = BinaryExpressionExp(ColumnValueExp("a"), BO::kDivide,
                                           ColumnValueExp("b"));
  const auto ast_dist = BinaryExpressionExp(
      ColumnValueExp("a"), BO::kIsNotDistinctFrom, ColumnValueExp("b"));
  const LambScalar div_prog{{{kInput, 0, 0, {}, ValueType::kDouble},
                             {kInput, 1, 0, {}, ValueType::kDouble},
                             {kBinary, 0, 1, BO::kDivide, ValueType::kDouble}}};
  const LambScalar dist_prog{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BO::kIsNotDistinctFrom, ValueType::kInt64}}};
  const LambScalar safe_div_prog{{{kInput, 0, 0, {}, ValueType::kDouble},
                                  {kInput, 1, 0, {}, ValueType::kDouble},
                                  {kCallBuiltin,
                                   0,
                                   1,
                                   {},
                                   ValueType::kDouble,
                                   {},
                                   ScalarFunctionId::kSafeDivide,
                                   2}}};
  const LambScalar iferr_div_prog{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BO::kDivide, ValueType::kDouble},
       {kFrameSlot, 0, 0, {}, ValueType::kDouble},
       {kIfError, 2, 3, {}, ValueType::kDouble}}};
  auto k_div = JitInt64Kernels::CompileStage(div_prog);
  auto k_dist = JitInt64Kernels::CompileStage(dist_prog);
  auto k_safe = JitInt64Kernels::CompileStage(safe_div_prog);
  auto k_iferr = JitInt64Kernels::CompileStage(iferr_div_prog);
  ASSERT_TRUE(k_div && k_dist && k_safe && k_iferr);

  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::array<double, 8> samples{
      0.0,  -0.0, 1.5,  -2.5,
      qnan, inf,  -inf, std::numeric_limits<double>::min()};
  const std::array<double, 6> nonzero{1.0, -1.0, 2.0, -0.5, qnan, inf};
  const int64_t fallback_lit = std::bit_cast<int64_t>(-42.0);

  for (size_t n : {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
                   size_t{1023}, size_t{1024}, size_t{1025}}) {
    std::vector<double> a(n), b(n), b_with_zero(n);
    std::vector<uint64_t> na((n + 63) / 64, 0), nb((n + 63) / 64, 0);
    for (size_t i = 0; i < n; ++i) {
      a[i] = samples[i % samples.size()];
      b[i] = nonzero[(i * 3) % nonzero.size()];
      b_with_zero[i] = samples[(i + 1) % samples.size()];
      if (i % 11 == 3) na[i >> 6] |= uint64_t{1} << (i & 63);
      if (i % 13 == 5) nb[i >> 6] |= uint64_t{1} << (i & 63);
    }
    const LambScalar::Input in_ok[] = {{a.data(), na.data()},
                                       {b.data(), nb.data()}};
    const LambScalar::Input in_zero[] = {{a.data(), na.data()},
                                         {b_with_zero.data(), nb.data()}};
    std::vector<int64_t> out(std::max<size_t>(n, 1));
    std::vector<uint64_t> out_null(std::max<size_t>((n + 63U) / 64U, 1));

    ASSERT_EQ(k_div->RunStage(in_ok, nullptr, nullptr, n, out.data(),
                              out_null.data()),
              n);
    for (size_t i = 0; i < n; ++i) {
      const bool an = (na[i >> 6] >> (i & 63)) & 1U;
      const bool bn = (nb[i >> 6] >> (i & 63)) & 1U;
      const Row row({an ? Value() : Value(a[i]), bn ? Value() : Value(b[i])});
      const auto expected = ast_div->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue()) << "n=" << n << " i=" << i;
      ASSERT_EQ(((out_null[i >> 6] >> (i & 63)) & 1U) != 0,
                expected.Value().IsNull());
      if (!expected.Value().IsNull()) {
        const double got = std::bit_cast<double>(out[i]);
        const double want = expected.Value().AsDouble();
        if (std::isnan(want)) {
          EXPECT_TRUE(std::isnan(got));
        } else {
          EXPECT_EQ(std::bit_cast<uint64_t>(got), std::bit_cast<uint64_t>(want))
              << "n=" << n << " i=" << i;
        }
      }
    }

    ASSERT_EQ(k_dist->RunStage(in_zero, nullptr, nullptr, n, out.data(),
                               out_null.data()),
              n);
    for (size_t i = 0; i < n; ++i) {
      const bool an = (na[i >> 6] >> (i & 63)) & 1U;
      const bool bn = (nb[i >> 6] >> (i & 63)) & 1U;
      const Row row(
          {an ? Value() : Value(a[i]), bn ? Value() : Value(b_with_zero[i])});
      const auto expected = ast_dist->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ((out_null[i >> 6] >> (i & 63)) & 1U, 0U);
      EXPECT_EQ(out[i], expected.Value().Truthy() ? 1 : 0);
    }

    ASSERT_EQ(k_safe->RunStage(in_zero, nullptr, nullptr, n, out.data(),
                               out_null.data()),
              n);
    for (size_t i = 0; i < n; ++i) {
      const bool an = (na[i >> 6] >> (i & 63)) & 1U;
      const bool bn = (nb[i >> 6] >> (i & 63)) & 1U;
      if (!an && !bn && b_with_zero[i] == 0.0) {
        EXPECT_EQ((out_null[i >> 6] >> (i & 63)) & 1U, 1U);
      }
    }
    ASSERT_EQ(k_iferr->RunStage(in_zero, &fallback_lit, nullptr, n, out.data(),
                                out_null.data()),
              n);
    for (size_t i = 0; i < n; ++i) {
      const bool an = (na[i >> 6] >> (i & 63)) & 1U;
      const bool bn = (nb[i >> 6] >> (i & 63)) & 1U;
      if (!an && !bn && b_with_zero[i] == 0.0) {
        EXPECT_EQ((out_null[i >> 6] >> (i & 63)) & 1U, 0U);
        EXPECT_EQ(std::bit_cast<double>(out[i]), -42.0);
      }
    }

    if (n > 0) {
      for (size_t err_pos : {size_t{0}, n / 2, n - 1}) {
        auto bad_b = b;
        auto bad_na = na;
        auto bad_nb = nb;
        bad_b[err_pos] = (err_pos & 1U) ? -0.0 : 0.0;
        bad_na[err_pos >> 6] &= ~(uint64_t{1} << (err_pos & 63));
        bad_nb[err_pos >> 6] &= ~(uint64_t{1} << (err_pos & 63));
        const LambScalar::Input in_bad[] = {{a.data(), bad_na.data()},
                                            {bad_b.data(), bad_nb.data()}};
        EXPECT_EQ(k_div->RunStage(in_bad, nullptr, nullptr, n, out.data(),
                                  out_null.data()),
                  UINT64_MAX)
            << "n=" << n << " err_pos=" << err_pos;
      }
    }
  }
}

TEST(JitTest, Step0ArenaStageStopsBeforeLaterOomAndRewindsDirtyLanes) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  const LambScalar div_i64{
      {{kInput, 0},
       {kInput, 1},
       {kCallBuiltin, 0, 1, {}, ValueType::kInt64, {}, SF::kDiv, 2}}};
  const LambScalar len_upper{
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kCallBuiltin, 0, 0, {}, ValueType::kVarChar, {}, SF::kUpper, 1},
       {kCallBuiltin, 1, 0, {}, ValueType::kInt64, {}, SF::kLength, 1}}};
  const LambScalar* pair[] = {&div_i64, &len_upper};
  auto mixed = JitInt64Kernels::CompileStage(pair);
  auto upper_only = JitInt64Kernels::CompileStage(len_upper);
  ASSERT_TRUE(mixed && upper_only);

  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                        coordinator.AcquireGrant(1));
  const int64_t num[] = {10, 10};
  const int64_t den_err_first[] = {0, 2};
  const int64_t den_oom_first[] = {2, 0};
  const StringSlice slices[] = {StringSlice::MakeInline("hello"),
                                StringSlice::MakeInline("world")};
  const uint64_t null_first = 1ULL;
  const uint64_t null_second = 2ULL;
  int64_t out0[2]{}, out1[2]{};
  uint64_t n0[1]{}, n1[1]{};

  {
    LambStageArena arena(&tiny_grant);
    const LambScalar::Input div_in[] = {{num, nullptr},
                                        {den_err_first, nullptr}};
    const LambScalar::Input str_in[] = {{slices, &null_first}};
    const LambScalar::Output outs[] = {{div_in, nullptr, out0, n0},
                                       {str_in, nullptr, out1, n1}};
    EXPECT_EQ(
        mixed->RunStage(outs, nullptr, 2, nullptr, nullptr, nullptr, &arena),
        UINT64_MAX);
    EXPECT_TRUE(arena.GetStatus().ok()) << arena.GetStatus();
    EXPECT_EQ(tiny_grant.UsedBytes(), 0U);
  }
  {
    LambStageArena arena(&tiny_grant);
    const LambScalar::Input div_in[] = {{num, nullptr},
                                        {den_oom_first, nullptr}};
    const LambScalar::Input str_in[] = {{slices, &null_second}};
    const LambScalar::Output outs[] = {{div_in, nullptr, out0, n0},
                                       {str_in, nullptr, out1, n1}};
    EXPECT_EQ(
        mixed->RunStage(outs, nullptr, 2, nullptr, nullptr, nullptr, &arena),
        UINT64_MAX);
    EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  constexpr size_t kRows = 1025;
  const std::string small_text(64, 'a');
  const std::string big_text(5000, 'b');
  std::vector<StringSlice> many(kRows);
  std::vector<uint64_t> many_nulls((kRows + 63) / 64, 0);
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 3 == 0) {
      many_nulls[i >> 6] |= uint64_t{1} << (i & 63);
      many[i] = StringSlice::MakeInline("");
    } else if (i == 2 || i == 5 || i == 8 || i == 1024) {
      many[i] = StringSlice::MakePointer(
          big_text.data(), static_cast<uint32_t>(big_text.size()));
    } else {
      many[i] = StringSlice::MakePointer(
          small_text.data(), static_cast<uint32_t>(small_text.size()));
    }
  }
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, slab_grant,
                        coordinator.AcquireGrant(16384));
  LambStageArena reuse_arena(&slab_grant);
  const LambScalar::Input many_in{many.data(), many_nulls.data()};
  std::vector<int64_t> lens(kRows, -1);
  std::vector<uint64_t> len_nulls((kRows + 63U) / 64U, 9);

  ASSERT_EQ(upper_only->RunStage(&many_in, nullptr, nullptr, kRows, lens.data(),
                                 len_nulls.data(), nullptr, nullptr, nullptr,
                                 &reuse_arena),
            kRows);
  ASSERT_SUCCESS(reuse_arena.GetStatus());
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 3 == 0) {
      EXPECT_EQ((len_nulls[i >> 6] >> (i & 63)) & 1U, 1U);
    } else {
      EXPECT_EQ((len_nulls[i >> 6] >> (i & 63)) & 1U, 0U);
      const int64_t want =
          (i == 2 || i == 5 || i == 8 || i == 1024) ? 5000 : 64;
      EXPECT_EQ(lens[i], want) << i;
    }
  }
}

TEST(JitTest, Step0ProbeBatchPrefetchAndWideByteCompareBoundaries) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitProbe int_probe({LowProbe::Layout::kInline, 1});
  const JitProbe byte_probe({LowProbe::Layout::kBytes, 1});
  ASSERT_TRUE(int_probe);
  ASSERT_TRUE(byte_probe);

  for (size_t mask : {size_t{15}, size_t{4095}}) {
    const size_t cap = mask + 1;
    std::vector<size_t> heads(cap, SIZE_MAX);
    std::vector<int64_t> keys(cap, 0);
    std::vector<LowProbe::Entry> entries(cap / 2);
    for (size_t e = 0; e < entries.size(); ++e) {
      const int64_t k = static_cast<int64_t>(e * 7 - 100);
      ASSERT_NE(int_probe.Link(heads.data(), mask, keys.data(), entries.data(),
                               e, e, MixJoinHash(static_cast<uint64_t>(k)), k),
                LowProbe::InsertResult::kOverflow);
    }
    auto expected_head = [&](int64_t k) -> size_t {
      const size_t start = MixJoinHash(static_cast<uint64_t>(k)) & mask;
      size_t pos = start;
      while (heads[pos] != SIZE_MAX && keys[pos] != k) {
        pos = (pos + 1) & mask;
        if (pos == start) return SIZE_MAX;
      }
      return heads[pos];
    };
    for (size_t count : {size_t{0}, size_t{1}, size_t{7}, size_t{8}, size_t{9},
                         size_t{15}, size_t{16}, size_t{17}, size_t{63},
                         size_t{64}, size_t{65}, size_t{1025}}) {
      constexpr size_t kBase = 2, kBegin = 3;
      std::vector<int64_t> col(kBase + kBegin + count + 1);
      for (size_t i = 0; i < col.size(); ++i) {
        col[i] = (i % 2 == 0) ? static_cast<int64_t>((i % (cap / 2)) * 7 - 100)
                              : static_cast<int64_t>(i * 7 + 3);
      }
      std::vector<uint32_t> sel(kBegin + count);
      for (size_t i = 0; i < count; ++i) {
        sel[kBegin + i] = static_cast<uint32_t>(count - 1 - i);
      }
      std::vector<size_t> out_dense(std::max<size_t>(count, 1), 12345);
      std::vector<size_t> out_sel(std::max<size_t>(count, 1), 12345);

      ASSERT_TRUE(int_probe.FindBatch(heads.data(), mask, keys.data(),
                                      col.data(), nullptr, kBase, kBegin, count,
                                      out_dense.data()));
      ASSERT_TRUE(int_probe.FindBatch(heads.data(), mask, keys.data(),
                                      col.data(), sel.data(), kBase, kBegin,
                                      count, out_sel.data()));
      for (size_t i = 0; i < count; ++i) {
        EXPECT_EQ(out_dense[i], expected_head(col[kBase + kBegin + i]))
            << "mask=" << mask << " count=" << count << " i=" << i;
        EXPECT_EQ(out_sel[i], expected_head(col[kBase + sel[kBegin + i]]))
            << "mask=" << mask << " count=" << count << " i=" << i;
      }
    }
  }

  // Full 4096-slot table on the prefetch path still returns SIZE_MAX on miss.
  {
    constexpr size_t kMask = 4095;
    std::vector<size_t> heads(kMask + 1);
    std::vector<int64_t> keys(kMask + 1);
    for (size_t i = 0; i <= kMask; ++i) {
      heads[i] = i;
      keys[i] = static_cast<int64_t>(i);
    }
    std::vector<int64_t> misses(17, -999999);
    std::vector<size_t> out(17, 0);
    ASSERT_TRUE(int_probe.FindBatch(heads.data(), kMask, keys.data(),
                                    misses.data(), nullptr, 0, 0, 17,
                                    out.data()));
    for (size_t v : out) EXPECT_EQ(v, SIZE_MAX);
  }

  // Exact-sized buffers for every wide compare_bytes length class (0, 1..3,
  // 4..7, 8, 8k+r), including nullptr for length 0 and every single-byte flip.
  const size_t b_heads[] = {0, SIZE_MAX};
  const LowProbe::Slice empty_spans[] = {{0, 0}, {0, 0}};
  EXPECT_EQ(byte_probe.ByteBucket(b_heads, 1, 0, empty_spans, nullptr, {}), 0U);
  EXPECT_EQ(byte_probe.ByteBucket(b_heads, 1, 0, empty_spans, nullptr, "x"),
            1U);

  for (size_t len :
       {size_t{1}, size_t{2}, size_t{3}, size_t{4}, size_t{5}, size_t{6},
        size_t{7}, size_t{8}, size_t{9}, size_t{15}, size_t{16}, size_t{17},
        size_t{31}, size_t{32}, size_t{63}, size_t{64}, size_t{65}}) {
    std::vector<char> arena(len + 1);
    arena[0] = '!';
    for (size_t i = 0; i < len; ++i) {
      arena[1 + i] = static_cast<char>((i * 37) & 0xff);
    }
    const LowProbe::Slice spans[] = {{1, len}, {0, 0}};
    std::vector<char> needle(arena.begin() + 1, arena.end());

    EXPECT_EQ(byte_probe.ByteBucket(b_heads, 1, 0, spans, arena.data(),
                                    {needle.data(), len}),
              0U)
        << "len=" << len;
    EXPECT_EQ(byte_probe.ByteBucket(b_heads, 1, 0, spans, arena.data(),
                                    {needle.data(), len - 1}),
              1U)
        << "len=" << len;
    for (size_t pos = 0; pos < len; ++pos) {
      needle[pos] ^= 1;
      EXPECT_EQ(byte_probe.ByteBucket(b_heads, 1, 0, spans, arena.data(),
                                      {needle.data(), len}),
                1U)
          << "len=" << len << " pos=" << pos;
      needle[pos] ^= 1;
    }
  }
}

TEST(JitTest, Step0LookupNeverCompilesAndCacheHoldsOver64Kernels) {
  auto& cache = jit_detail::JitCacheRegistry::Global();
  cache.Reclaim(SIZE_MAX);
  const auto stage = AffineStage();
  const auto pred = PredicateStage(BinaryOperation::kEquals);
  const LambScalar* progs[] = {&stage};
  const JitPackedLayout layout{.bits = 7};
  const uint8_t col_map[] = {0};

  const uint64_t before = jit_detail::TotalJitCompilesForTest();
  EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupStage(progs, &pred).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupSelection(pred).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupPackedSelection(
                   pred, std::span(&layout, 1), col_map)
                   .has_value());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), before);
  if (!JitInt64Kernels::Available()) return;

  ASSERT_TRUE(JitInt64Kernels::CompileStage(stage).has_value());
  ASSERT_TRUE(JitInt64Kernels::CompileStage(progs, &pred).has_value());
  ASSERT_TRUE(JitInt64Kernels::CompileSelection(pred).has_value());
  ASSERT_TRUE(JitInt64Kernels::CompilePackedSelection(
                  pred, std::span(&layout, 1), col_map)
                  .has_value());
  const uint64_t after_compile = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(after_compile, before + 4U);

  auto& budget = ProcessMemoryBudget::Global();
  const auto saved = budget.ColumnarPoolLimit();
  const ScopeExit restore([&] { budget.SetColumnarPoolLimitForTest(saved); });
  budget.SetColumnarPoolLimitForTest(
      jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes - 1);
  EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
  EXPECT_TRUE(JitInt64Kernels::LookupStage(progs, &pred).has_value());
  EXPECT_TRUE(JitInt64Kernels::LookupSelection(pred).has_value());
  EXPECT_TRUE(JitInt64Kernels::LookupPackedSelection(
                  pred, std::span(&layout, 1), col_map)
                  .has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupSelection(
                   PredicateStage(BinaryOperation::kNotEquals))
                   .has_value());
  budget.SetColumnarPoolLimitForTest(saved);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), after_compile);

  // M8: Int64KernelsCache retains > 64 distinct packed-layout kernels without
  // evicting the earliest entry.
  cache.Reclaim(SIZE_MAX);
  std::vector<JitPackedLayout> layouts;
  for (uint8_t bits = 1; bits <= 36; ++bits) {
    layouts.push_back({.bits = bits, .msb_first = false});
    layouts.push_back({.bits = bits, .msb_first = true});
  }
  ASSERT_EQ(layouts.size(), 72U);
  for (const auto& l : layouts) {
    ASSERT_TRUE(
        JitInt64Kernels::CompilePackedSelection(pred, std::span(&l, 1), col_map)
            .has_value());
  }
  const uint64_t after_72 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(after_72, after_compile + 72U);
  for (const auto& l : layouts) {
    EXPECT_TRUE(
        JitInt64Kernels::LookupPackedSelection(pred, std::span(&l, 1), col_map)
            .has_value());
  }
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), after_72);

  cache.Reclaim(SIZE_MAX);
  EXPECT_FALSE(JitInt64Kernels::LookupPackedSelection(
                   pred, std::span(&layouts.front(), 1), col_map)
                   .has_value());
}

namespace {

std::string StripIrQuotedStrings(std::string_view text) {
  std::string out;
  out.reserve(text.size());
  bool in_quote = false;
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (c == '"' && (i == 0 || text[i - 1] != '\\')) {
      in_quote = !in_quote;
      continue;
    }
    if (!in_quote) out.push_back(c);
  }
  return out;
}

bool HasFixedVectorType(std::string_view ir) {
  std::istringstream in{std::string(ir)};
  std::string line;
  bool in_fn = false;
  while (std::getline(in, line)) {
    if (line.starts_with("define ")) {
      in_fn = true;
    } else if (in_fn && line == "}") {
      in_fn = false;
      continue;
    }
    if (!in_fn) continue;
    const std::string_view code =
        std::string_view(line).substr(0, line.find(';'));
    const std::string clean = StripIrQuotedStrings(code);
    for (size_t i = 0; i < clean.size(); ++i) {
      if (clean[i] != '<') continue;
      size_t j = i + 1;
      if (j >= clean.size() || clean[j] < '1' || clean[j] > '9') continue;
      while (j < clean.size() && clean[j] >= '0' && clean[j] <= '9') ++j;
      if (std::string_view(clean).substr(j).starts_with(" x ")) return true;
    }
  }
  return false;
}

void ExpectNoOptionalTierDAttrsInText(std::string_view raw,
                                      std::string_view label) {
  static constexpr std::array<std::string_view, 14> kForbidden{
      "noalias",         "readonly",
      "writeonly",       "readnone",
      "nocapture",       "captures(",
      "nonnull",         "noundef",
      "dereferenceable", "dereferenceable_or_null",
      "willreturn",      "nofree",
      "nosync",          "memory("};
  const auto is_ident = [](char c) noexcept {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
           (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '$' ||
           c == '@' || c == '%';
  };
  const std::string clean = StripIrQuotedStrings(raw);
  for (std::string_view tok : kForbidden) {
    size_t pos = 0;
    while ((pos = clean.find(tok, pos)) != std::string::npos) {
      const bool left_ok = pos == 0 || !is_ident(clean[pos - 1]);
      const size_t end = pos + tok.size();
      const bool right_ok =
          tok.back() == '(' || end == clean.size() || !is_ident(clean[end]);
      if (left_ok && right_ok) {
        ADD_FAILURE() << label << " retained `" << tok << "` in: " << raw;
        break;
      }
      pos += tok.size();
    }
  }
}

void ExpectNoOptionalTierDAnnotations(std::string_view ir,
                                      std::string_view label,
                                      bool expect_loop_md) {
  ExpectCommonIrInvariants(ir, label);
  static constexpr std::array<std::string_view, 9> kForbiddenMd{
      "!alias.scope", "!noalias",         "!prof",  "!range",  "!tbaa",
      "!nonnull",     "!dereferenceable", "!align", "!noundef"};
  static constexpr std::array<std::string_view, 7> kForbiddenFlags{
      " nsw ",      " nuw ",  " exact ",   " inbounds ",
      " disjoint ", " nneg ", " samesign "};

  std::istringstream in{std::string(ir)};
  std::string line;
  bool in_fn = false;
  while (std::getline(in, line)) {
    const std::string_view code =
        std::string_view(line).substr(0, line.find(';'));
    for (std::string_view md : kForbiddenMd) {
      EXPECT_EQ(code.find(md), std::string_view::npos)
          << label << " retained " << md << ": " << line;
    }
    if (code.starts_with("define ")) {
      in_fn = true;
      ExpectNoOptionalTierDAttrsInText(code, label);
      for (const auto& param : ExtractIrParams(code)) {
        if (param.find("byval") == std::string::npos &&
            param.find("sret") == std::string::npos) {
          EXPECT_EQ(param.find(" align "), std::string::npos)
              << label << " retained param align: " << param;
        }
      }
      if (const auto grp = ExtractAttrGroup(ir, code); !grp.empty()) {
        ExpectNoOptionalTierDAttrsInText(grp, label);
      }
      continue;
    }
    if (code.starts_with("declare ")) {
      if (code.find("@llvm.") == std::string_view::npos) {
        ExpectNoOptionalTierDAttrsInText(code, label);
        if (const auto grp = ExtractAttrGroup(ir, code); !grp.empty()) {
          ExpectNoOptionalTierDAttrsInText(grp, label);
        }
      }
      continue;
    }
    if (in_fn && line == "}") {
      in_fn = false;
      continue;
    }
    if (!in_fn || code.empty() || (code[0] != ' ' && code[0] != '\t')) {
      continue;
    }
    for (std::string_view flag : kForbiddenFlags) {
      EXPECT_EQ(code.find(flag), std::string_view::npos)
          << label << " retained flag `" << flag << "`: " << line;
    }
    if (code.find(" call ") != std::string_view::npos &&
        code.find("@llvm.") == std::string_view::npos) {
      ExpectNoOptionalTierDAttrsInText(code, label);
      if (const auto grp = ExtractAttrGroup(ir, code); !grp.empty()) {
        ExpectNoOptionalTierDAttrsInText(grp, label);
      }
    }
  }

  EXPECT_EQ(ir.find("vector.body"), std::string_view::npos) << label;
  EXPECT_EQ(ir.find("llvm.loop.isvectorized"), std::string_view::npos) << label;
  EXPECT_FALSE(HasFixedVectorType(ir)) << label;
  if (expect_loop_md) {
    EXPECT_NE(ir.find("!llvm.loop "), std::string_view::npos) << label;
    EXPECT_NE(ir.find("!\"llvm.loop.vectorize.enable\", i1 false"),
              std::string_view::npos)
        << label;
    EXPECT_NE(ir.find("!\"llvm.loop.interleave.count\", i32 1"),
              std::string_view::npos)
        << label;
  }
}

uint64_t MixProbeKey(int64_t key) noexcept {
  uint64_t h = static_cast<uint64_t>(key) * kJoinHashMultiplier1;
  h = (h ^ (h >> kJoinHashShift1)) * kJoinHashMultiplier2;
  return h ^ (h >> kJoinHashShift2);
}

}  // namespace

TEST(JitTest, M5DefaultTierRoutingEnvParsingAndCacheIsolation) {
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  using Layout = LowProbe::Layout;
  const ScopedEnvVar clear_tier("TINYLAMB_JIT_TIER", nullptr);

  EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierA), Tier::kTierA);
  EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), Tier::kTierB);
  for (const auto& [raw, want] :
       std::array<std::pair<const char*, Tier>, 6>{{{"a", Tier::kTierA},
                                                    {"A", Tier::kTierA},
                                                    {"b", Tier::kTierB},
                                                    {"B", Tier::kTierB},
                                                    {"d", Tier::kTierD},
                                                    {"D", Tier::kTierD}}}) {
    const ScopedEnvVar env("TINYLAMB_JIT_TIER", raw);
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), want) << raw;
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierA), want) << raw;
  }
  for (const char* invalid : {"", "x", "ab", "c0", "0", "1"}) {
    const ScopedEnvVar env("TINYLAMB_JIT_TIER", invalid);
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierA), Tier::kTierA)
        << invalid;
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), Tier::kTierB)
        << invalid;
  }
  {
    const ScopedEnvVar env("TINYLAMB_JIT_TIER", "a");
    const ScopedTier outer(Tier::kTierD);
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), Tier::kTierD);
    {
      const ScopedTier inner(Tier::kTierB);
      EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierA), Tier::kTierB);
    }
    EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), Tier::kTierD);
  }
  EXPECT_EQ(jit_detail::ResolveJitCompileTier(Tier::kTierB), Tier::kTierB);
  if (!JitInt64Kernels::Available()) return;

  auto& cache = jit_detail::JitCacheRegistry::Global();
  (void)cache.Reclaim(SIZE_MAX);
  const auto counts = [] {
    return std::array<uint64_t, 3>{
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA),
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierB),
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierD)};
  };
  const auto stage = AffineStage();
  const JitGroupAggSpec ga_specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};
  const Schema bc_schema("t", {Column("x", ValueType::kInt64)});
  const auto bc_expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(5)));
  const int64_t one_in = 7;
  const JitColumnInput bc_col{.values = &one_in};
  int64_t one_out = 0;
  uint8_t one_null = 0;
  bool any_null = false;

  const auto c0 = counts();
  ASSERT_TRUE(JitProbe({Layout::kGroupId, 2}));
  ASSERT_TRUE(JitProbe({Layout::kBytes, 1}));
  ASSERT_TRUE(JitProbe({Layout::kInline, 2}));
  const auto c1 = counts();
  EXPECT_EQ(c1[0] - c0[0], 3U);
  EXPECT_EQ(c1[1] - c0[1], 0U);
  EXPECT_EQ(c1[2] - c0[2], 0U);

  ASSERT_TRUE(JitProbe({Layout::kInline, 1}));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(stage));
  ASSERT_TRUE(JitGroupAggKernel::Compile(ga_specs));
  auto bc_b = JitBranchlessProgram::TryCompile(bc_expr, bc_schema);
  ASSERT_TRUE(bc_b.has_value());
  ASSERT_TRUE(
      bc_b->Evaluate(std::span(&bc_col, 1), 1, &one_out, &one_null, &any_null));
  const auto c2 = counts();
  EXPECT_EQ(c2[0] - c1[0], 0U);
  EXPECT_EQ(c2[1] - c1[1], 4U);
  EXPECT_EQ(c2[2] - c1[2], 0U);

  // All four caches partition by tier, and lazy branchless variants keep the
  // tier captured at Compile() time even after leaving the override scope.
  std::optional<JitBranchlessProgram> bc_d;
  {
    const ScopedTier force_d(Tier::kTierD);
    EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(JitInt64Kernels::CompileStage(stage));
    EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(JitProbe({Layout::kGroupId, 2}));
    ASSERT_TRUE(JitProbe({Layout::kInline, 1}));
    ASSERT_TRUE(JitGroupAggKernel::Compile(ga_specs));
    bc_d = JitBranchlessProgram::TryCompile(bc_expr, bc_schema);
    ASSERT_TRUE(bc_d.has_value());
  }
  const auto c3 = counts();
  EXPECT_EQ(c3[0] - c2[0], 0U);
  EXPECT_EQ(c3[1] - c2[1], 0U);
  EXPECT_EQ(c3[2] - c2[2], 4U);

  ASSERT_TRUE(
      bc_d->Evaluate(std::span(&bc_col, 1), 1, &one_out, &one_null, &any_null));
  EXPECT_EQ(one_out, 12);
  const auto c4 = counts();
  EXPECT_EQ(c4[1] - c3[1], 0U);
  EXPECT_EQ(c4[2] - c3[2], 1U);

  // Re-requesting default-tier kernels hits their existing A/B cache entries.
  EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
  ASSERT_TRUE(JitProbe({Layout::kGroupId, 2}));
  ASSERT_TRUE(JitProbe({Layout::kInline, 1}));
  ASSERT_TRUE(JitGroupAggKernel::Compile(ga_specs));
  auto bc_b2 = JitBranchlessProgram::TryCompile(bc_expr, bc_schema);
  ASSERT_TRUE(bc_b2.has_value());
  ASSERT_TRUE(bc_b2->Evaluate(std::span(&bc_col, 1), 1, &one_out, &one_null,
                              &any_null));
  EXPECT_EQ(counts(), c4);

  // TINYLAMB_JIT_TIER=a forces Tier A onto a stage and isolates it from B/D.
  {
    const ScopedEnvVar env_a("TINYLAMB_JIT_TIER", "a");
    EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(JitInt64Kernels::CompileStage(stage));
    EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(JitGroupAggKernel::Compile(ga_specs));
  }
  const auto c5 = counts();
  EXPECT_EQ(c5[0] - c4[0], 2U);
  EXPECT_EQ(c5[1] - c4[1], 0U);
  EXPECT_EQ(c5[2] - c4[2], 0U);
}

TEST(JitTest, M5TierALeanPipelineSkipsLoopVectorize) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  const LambScalar bitnot{
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kBitwiseNot}}};
  const auto affine = AffineStage();
  const LambScalar dbl_add{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BinaryOperation::kAdd, ValueType::kDouble}}};
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const std::array<int64_t, 8> xs{0, 1, 2, 3, 4, 5, 6, 7};
  const JitColumnInput col{
      .values = xs.data(), .has_bounds = true, .min_value = 0, .max_value = 7};
  std::array<int64_t, 8> ys{};
  std::array<uint8_t, 8> ns{};
  bool any_null = false;

  {
    IrDumpCapture dump_b;
    const ScopedTier force_b(Tier::kTierB);
    auto bc = JitBranchlessProgram::TryCompile(expr, schema);
    ASSERT_TRUE(bc.has_value());
    ASSERT_TRUE(bc->Evaluate(std::span(&col, 1), xs.size(), ys.data(),
                             ns.data(), &any_null));
    const auto bc_opt = dump_b.ReadMatching("tinylamb_branchless_bc-", ".ll");
    ASSERT_EQ(bc_opt.size(), 1U);
    EXPECT_NE(bc_opt[0].find("vector.body"), std::string::npos);
  }

  IrDumpCapture dump_a;
  const uint64_t a_before =
      jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA);
  {
    const ScopedTier force_a(Tier::kTierA);
    ASSERT_TRUE(JitInt64Kernels::CompileStage(bitnot));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(affine));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(dbl_add));
    auto bc = JitBranchlessProgram::TryCompile(expr, schema);
    ASSERT_TRUE(bc.has_value());
    ASSERT_TRUE(bc->Evaluate(std::span(&col, 1), xs.size(), ys.data(),
                             ns.data(), &any_null));
  }
  ASSERT_TRUE(JitProbe({LowProbe::Layout::kGroupId, 3}));
  ASSERT_TRUE(JitProbe({LowProbe::Layout::kBytes, 1}));

  EXPECT_EQ(jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA) - a_before,
            6U);
  for (std::string_view tag : {"tinylamb_scalar_stage-",
                               "tinylamb_branchless_bc-", "tinylamb_probe-"}) {
    const auto pre_files = dump_a.ReadMatching(tag, ".pre.ll");
    const auto opt_files = dump_a.ReadMatching(tag, ".ll");
    ASSERT_FALSE(opt_files.empty()) << tag;
    ASSERT_EQ(pre_files.size(), opt_files.size()) << tag;
    for (size_t i = 0; i < opt_files.size(); ++i) {
      const std::string label = std::string(tag) + std::to_string(i);
      ExpectCommonIrInvariants(pre_files[i], label + ".pre");
      ExpectCommonIrInvariants(opt_files[i], label + ".ll");
      EXPECT_EQ(opt_files[i].find("vector.body"), std::string::npos) << label;
      EXPECT_EQ(opt_files[i].find("llvm.loop.isvectorized"), std::string::npos)
          << label;
      EXPECT_FALSE(HasFixedVectorType(opt_files[i])) << label;
      if (tag == "tinylamb_scalar_stage-") {
        EXPECT_NE(pre_files[i].find("noalias"), std::string::npos) << label;
        EXPECT_NE(pre_files[i].find("readonly"), std::string::npos) << label;
        EXPECT_TRUE(
            ExtractIrFunction(opt_files[i], "tinylamb_scalar_stage_inner")
                .empty())
            << label;
        EXPECT_NE(opt_files[i].find("!noalias"), std::string::npos) << label;
      }
    }
  }
}

TEST(JitTest, M5TierDStripsOptionalAnnotationsAndDisablesVectorization) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  const auto affine = AffineStage();
  const LambScalar bitnot{
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kBitwiseNot}}};
  const LambScalar text_cmp{
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kInput, 1, 0, {}, ValueType::kVarChar},
       {kBinary, 0, 1, BinaryOperation::kLike, ValueType::kInt64}}};
  const LambScalar num_cmp{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BinaryOperation::kEquals, ValueType::kInt64}}};
  const std::vector<const LambScalar*> wide_progs(16, &affine);
  const JitGroupAggSpec ga_specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                       .meta_kind_byte = 1,
                                       .nullable = true},
                                      {.kind = JitStageAggKind::kSumDouble,
                                       .meta_kind_byte = 3,
                                       .nullable = true,
                                       .lazy_exact_f64 = true}};
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(3)));
  const std::array<int64_t, 4> xs{1, 2, 3, 4};
  const JitColumnInput col_checked{.values = xs.data()};
  const JitColumnInput col_unchecked{
      .values = xs.data(), .has_bounds = true, .min_value = 1, .max_value = 4};
  std::array<int64_t, 4> ys{};
  std::array<uint8_t, 4> ns{};
  bool any_null = false;

  IrDumpCapture dump;
  {
    const ScopedTier force_d(Tier::kTierD);
    ASSERT_TRUE(JitInt64Kernels::CompileStage(affine));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(bitnot));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(text_cmp));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(num_cmp));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(wide_progs));
    ASSERT_TRUE(JitGroupAggKernel::Compile(ga_specs));
    ASSERT_TRUE(JitProbe({LowProbe::Layout::kInline, 1}));
    ASSERT_TRUE(JitProbe({LowProbe::Layout::kBytes, 1}));
    auto bc = JitBranchlessProgram::TryCompile(expr, schema);
    ASSERT_TRUE(bc.has_value());
    ASSERT_TRUE(bc->Evaluate(std::span(&col_checked, 1), xs.size(), ys.data(),
                             ns.data(), &any_null));
    ASSERT_TRUE(bc->Evaluate(std::span(&col_unchecked, 1), xs.size(), ys.data(),
                             ns.data(), &any_null));
  }

  size_t total_checked = 0;
  bool saw_bytes_align1 = false;
  bool saw_text_helper = false;
  bool saw_numeric_helper = false;
  for (std::string_view tag : {"tinylamb_scalar_stage-", "tinylamb_group_agg-",
                               "tinylamb_probe-", "tinylamb_branchless_bc-"}) {
    const auto pre_files = dump.ReadMatching(tag, ".pre.ll");
    const auto opt_files = dump.ReadMatching(tag, ".ll");
    ASSERT_FALSE(pre_files.empty()) << tag;
    ASSERT_EQ(pre_files.size(), opt_files.size()) << tag;
    for (size_t i = 0; i < pre_files.size(); ++i) {
      const std::string label = std::string(tag) + std::to_string(i);
      ExpectNoOptionalTierDAnnotations(pre_files[i], label + ".pre", true);
      ExpectNoOptionalTierDAnnotations(opt_files[i], label + ".ll", true);
      if (pre_files[i].find("bytes.word.b:") != std::string::npos) {
        saw_bytes_align1 = pre_files[i].find("align 1") != std::string::npos &&
                           opt_files[i].find("align 1") != std::string::npos;
      }
      saw_text_helper |=
          pre_files[i].find("@TinylambCompareText(") != std::string::npos;
      saw_numeric_helper |=
          pre_files[i].find("@TinylambNumericOp(") != std::string::npos;
      ++total_checked;
    }
  }
  EXPECT_EQ(total_checked, 10U);
  EXPECT_TRUE(saw_bytes_align1);
  EXPECT_TRUE(saw_text_helper);
  EXPECT_TRUE(saw_numeric_helper);

  // Stripping still runs when TINYLAMB_JIT_DISABLE_OPT=1.
  IrDumpCapture dump_noopt;
  {
    const ScopedEnvVar no_opt("TINYLAMB_JIT_DISABLE_OPT", "1");
    const ScopedTier force_d(Tier::kTierD);
    ASSERT_TRUE(JitInt64Kernels::CompileStage(wide_progs));
  }
  const auto noopt_pre =
      dump_noopt.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto noopt_ll =
      dump_noopt.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(noopt_pre.size(), 1U);
  ASSERT_EQ(noopt_ll.size(), 1U);
  ExpectNoOptionalTierDAnnotations(noopt_pre[0], "noopt.pre", true);
  ExpectNoOptionalTierDAnnotations(noopt_ll[0], "noopt.ll", true);
}

TEST(JitTest, M5ParityAcrossAstTierATierBAndTierD) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  constexpr std::array<Tier, 3> kTiers{Tier::kTierA, Tier::kTierB,
                                       Tier::kTierD};
  const uint64_t violations_before =
      jit_detail::TotalJitOverlapViolationsForTest();

  const Schema i_schema(
      "ti", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto ast_i = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BO::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BO::kAdd, ColumnValueExp("b"));
  const LambScalar i_prog{{{kInput, 0},
                           {kFrameSlot, 0},
                           {kBinary, 0, 1, BO::kMultiply},
                           {kInput, 1},
                           {kBinary, 2, 3, BO::kAdd}}};
  const auto i_pred = PredicateStage(BO::kGreaterThan);

  const Schema d_schema(
      "td", {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble)});
  const auto ast_div = BinaryExpressionExp(ColumnValueExp("a"), BO::kDivide,
                                           ColumnValueExp("b"));
  const auto ast_dist = BinaryExpressionExp(
      ColumnValueExp("a"), BO::kIsNotDistinctFrom, ColumnValueExp("b"));
  const LambScalar div_prog{{{kInput, 0, 0, {}, ValueType::kDouble},
                             {kInput, 1, 0, {}, ValueType::kDouble},
                             {kBinary, 0, 1, BO::kDivide, ValueType::kDouble}}};
  const LambScalar dist_prog{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BO::kIsNotDistinctFrom, ValueType::kInt64}}};
  const LambScalar safe_div_prog{{{kInput, 0, 0, {}, ValueType::kDouble},
                                  {kInput, 1, 0, {}, ValueType::kDouble},
                                  {kCallBuiltin,
                                   0,
                                   1,
                                   {},
                                   ValueType::kDouble,
                                   {},
                                   ScalarFunctionId::kSafeDivide,
                                   2}}};
  const LambScalar iferr_div_prog{
      {{kInput, 0, 0, {}, ValueType::kDouble},
       {kInput, 1, 0, {}, ValueType::kDouble},
       {kBinary, 0, 1, BO::kDivide, ValueType::kDouble},
       {kFrameSlot, 0, 0, {}, ValueType::kDouble},
       {kIfError, 2, 3, {}, ValueType::kDouble}}};
  const JitPackedLayout packed_layout{.bits = 8};
  const uint8_t packed_map[] = {0};
  const JitGroupAggSpec ga_specs[] = {{.kind = JitStageAggKind::kCountStar},
                                      {.kind = JitStageAggKind::kSumInt64,
                                       .meta_kind_byte = 1,
                                       .nullable = true},
                                      {.kind = JitStageAggKind::kSumDouble,
                                       .meta_kind_byte = 3,
                                       .nullable = true,
                                       .lazy_exact_f64 = true}};

  struct Bundle {
    std::optional<JitInt64Kernels> k_i, k_fused, k_div, k_dist, k_safe, k_iferr,
        k_packed;
    std::optional<JitBranchlessProgram> bc;
    std::optional<JitGroupAggKernel> ga;
    JitProbe probe_inline1, probe_bytes;
  };
  std::array<Bundle, 3> bundles;
  for (size_t t = 0; t < kTiers.size(); ++t) {
    const ScopedTier scope(kTiers[t]);
    auto& b = bundles[t];
    b.k_i = JitInt64Kernels::CompileStage(i_prog);
    b.k_fused = JitInt64Kernels::CompileStage(i_prog, &i_pred);
    b.k_div = JitInt64Kernels::CompileStage(div_prog);
    b.k_dist = JitInt64Kernels::CompileStage(dist_prog);
    b.k_safe = JitInt64Kernels::CompileStage(safe_div_prog);
    b.k_iferr = JitInt64Kernels::CompileStage(iferr_div_prog);
    b.k_packed = JitInt64Kernels::CompilePackedSelection(
        i_pred, std::span(&packed_layout, 1), packed_map);
    b.bc = JitBranchlessProgram::TryCompile(ast_i, i_schema);
    b.ga = JitGroupAggKernel::Compile(ga_specs);
    b.probe_inline1 = JitProbe({LowProbe::Layout::kInline, 1});
    b.probe_bytes = JitProbe({LowProbe::Layout::kBytes, 1});
    ASSERT_TRUE(b.k_i && b.k_fused && b.k_div && b.k_dist && b.k_safe &&
                b.k_iferr && b.k_packed && b.bc && b.ga && b.probe_inline1 &&
                b.probe_bytes)
        << "tier=" << t;
  }

  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::array<double, 8> d_samples{
      0.0,  -0.0, 1.5,  -2.5,
      qnan, inf,  -inf, std::numeric_limits<double>::denorm_min()};
  const std::array<double, 6> d_nonzero{1.0, -1.0, 2.0, -0.5, qnan, inf};
  const int64_t mul_lit = 3;
  const int64_t pred_lit = 10;
  const int64_t fallback_lit = std::bit_cast<int64_t>(-42.0);

  for (size_t n : {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
                   size_t{1023}, size_t{1024}, size_t{1025}}) {
    const size_t cap = std::max<size_t>(n, 1);
    std::vector<int64_t> ia(n), ib(n);
    std::vector<double> da(n), db(n), db_zero(n);
    std::vector<uint64_t> na((n + 63) / 64, 0), nb((n + 63) / 64, 0);
    std::vector<uint8_t> na_b(n, 0), nb_b(n, 0), codes(n, 0);
    std::vector<uint32_t> rev_sel(n);
    for (size_t i = 0; i < n; ++i) {
      ia[i] = static_cast<int64_t>(i % 29) - 5;
      ib[i] = static_cast<int64_t>(i * 7) - 100;
      da[i] = d_samples[i % d_samples.size()];
      db[i] = d_nonzero[(i * 3) % d_nonzero.size()];
      db_zero[i] = d_samples[(i + 1) % d_samples.size()];
      codes[i] = static_cast<uint8_t>(i % 32);
      rev_sel[i] = static_cast<uint32_t>(n - 1 - i);
      if (i % 11 == 3) {
        na[i >> 6] |= uint64_t{1} << (i & 63);
        na_b[i] = 1;
      }
      if (i % 13 == 5) {
        nb[i >> 6] |= uint64_t{1} << (i & 63);
        nb_b[i] = 1;
      }
    }
    const LambScalar::Input i_in[] = {{ia.data(), na.data()},
                                      {ib.data(), nb.data()}};
    const LambScalar::Input i_aliased[] = {{ia.data(), na.data()},
                                           {ia.data(), na.data()}};
    const LambScalar::Input d_ok[] = {{da.data(), na.data()},
                                      {db.data(), nb.data()}};
    const LambScalar::Input d_zero[] = {{da.data(), na.data()},
                                        {db_zero.data(), nb.data()}};
    const JitColumnInput bc_in[] = {
        {.values = ia.data(), .nulls = na_b.data(), .has_nulls = true},
        {.values = ib.data(), .nulls = nb_b.data(), .has_nulls = true}};
    const JitPackedInput p_in{
        .codes = codes, .first_row = 0, .nulls = na_b.data(), .base = 0};

    std::array<std::vector<int64_t>, 3> safe_v, iferr_v;
    std::array<std::vector<uint64_t>, 3> safe_n, iferr_n;
    std::array<std::vector<uint32_t>, 3> packed_rows;
    std::array<uint64_t, 3> packed_cnt{};
    for (size_t t = 0; t < kTiers.size(); ++t) {
      SCOPED_TRACE("n=" + std::to_string(n) + " tier=" + std::to_string(t));
      const auto& b = bundles[t];
      const size_t nwords = (cap + 63U) / 64U;
      std::vector<int64_t> out(cap);
      std::vector<uint64_t> out_n(nwords);
      std::vector<uint8_t> bc_n(cap);
      std::vector<uint32_t> lrows(cap);

      ASSERT_EQ(
          b.k_i->RunStage(i_in, &mul_lit, nullptr, n, out.data(), out_n.data()),
          n);
      for (size_t i = 0; i < n; ++i) {
        const Row row({na_b[i] ? Value() : Value(ia[i]),
                       nb_b[i] ? Value() : Value(ib[i])});
        const auto want = ast_i->TryEvaluate(row, i_schema);
        ASSERT_TRUE(want.HasValue());
        ASSERT_EQ(((out_n[i >> 6] >> (i & 63U)) & 1U) != 0,
                  want.Value().IsNull());
        if (!want.Value().IsNull()) EXPECT_EQ(out[i], want.Value().AsInt64());
      }

      // Aliased inputs are explicitly legal and must pass Tier D.
      ASSERT_EQ(b.k_i->RunStage(i_aliased, &mul_lit, rev_sel.data(), n,
                                out.data(), out_n.data()),
                n);
      for (size_t i = 0; i < n; ++i) {
        const size_t r = rev_sel[i];
        ASSERT_EQ(((out_n[i >> 6] >> (i & 63U)) & 1U) != 0, na_b[r] != 0);
        if (!na_b[r]) EXPECT_EQ(out[i], ia[r] * 4);
      }

      const uint64_t kept =
          b.k_fused->RunStage(i_in, &mul_lit, nullptr, n, out.data(),
                              out_n.data(), &i_in[0], &pred_lit, lrows.data());
      ASSERT_NE(kept, UINT64_MAX);
      size_t expect_kept = 0;
      for (size_t i = 0; i < n; ++i) {
        if (na_b[i] || ia[i] <= pred_lit) continue;
        ASSERT_LT(expect_kept, kept);
        EXPECT_EQ(lrows[expect_kept], i);
        EXPECT_EQ(((out_n[expect_kept >> 6] >> (expect_kept & 63U)) & 1U) != 0,
                  nb_b[i] != 0);
        if (!nb_b[i]) EXPECT_EQ(out[expect_kept], ia[i] * 3 + ib[i]);
        ++expect_kept;
      }
      EXPECT_EQ(kept, expect_kept);

      bool any_null = false;
      ASSERT_TRUE(b.bc->Evaluate(bc_in, n, out.data(), bc_n.data(), &any_null));
      for (size_t i = 0; i < n; ++i) {
        const bool is_n = na_b[i] || nb_b[i];
        EXPECT_EQ(bc_n[i] != 0, is_n);
        if (!is_n) EXPECT_EQ(out[i], ia[i] * 3 + ib[i]);
      }

      ASSERT_EQ(b.k_div->RunStage(d_ok, nullptr, nullptr, n, out.data(),
                                  out_n.data()),
                n);
      for (size_t i = 0; i < n; ++i) {
        const Row row({na_b[i] ? Value() : Value(da[i]),
                       nb_b[i] ? Value() : Value(db[i])});
        const auto want = ast_div->TryEvaluate(row, d_schema);
        ASSERT_TRUE(want.HasValue());
        ASSERT_EQ(((out_n[i >> 6] >> (i & 63U)) & 1U) != 0,
                  want.Value().IsNull());
        if (!want.Value().IsNull()) {
          const double got = std::bit_cast<double>(out[i]);
          const double exp = want.Value().AsDouble();
          if (std::isnan(exp)) {
            EXPECT_TRUE(std::isnan(got));
          } else {
            EXPECT_EQ(std::bit_cast<uint64_t>(got),
                      std::bit_cast<uint64_t>(exp));
          }
        }
      }

      ASSERT_EQ(b.k_dist->RunStage(d_zero, nullptr, nullptr, n, out.data(),
                                   out_n.data()),
                n);
      for (size_t i = 0; i < n; ++i) {
        const Row row({na_b[i] ? Value() : Value(da[i]),
                       nb_b[i] ? Value() : Value(db_zero[i])});
        const auto want = ast_dist->TryEvaluate(row, d_schema);
        ASSERT_TRUE(want.HasValue());
        EXPECT_EQ((out_n[i >> 6] >> (i & 63U)) & 1U, 0U);
        EXPECT_EQ(out[i], want.Value().Truthy() ? 1 : 0);
      }

      safe_v[t].assign(cap, 0);
      safe_n[t].assign(nwords, 0);
      ASSERT_EQ(b.k_safe->RunStage(d_zero, nullptr, nullptr, n,
                                   safe_v[t].data(), safe_n[t].data()),
                n);
      iferr_v[t].assign(cap, 0);
      iferr_n[t].assign(nwords, 0);
      ASSERT_EQ(b.k_iferr->RunStage(d_zero, &fallback_lit, nullptr, n,
                                    iferr_v[t].data(), iferr_n[t].data()),
                n);
      packed_rows[t].assign(cap, 0);
      packed_cnt[t] = b.k_packed->RunPackedSelection(
          std::span(&p_in, 1), n, &pred_lit, packed_rows[t].data());
      ASSERT_NE(packed_cnt[t], UINT64_MAX);

      if (n > 0) {
        for (size_t err_pos : {size_t{0}, n - 1}) {
          auto bad_ia = ia;
          auto bad_na = na;
          auto bad_nb = nb;
          bad_ia[err_pos] = (err_pos == 0) ? INT64_MAX : INT64_MIN;
          bad_na[err_pos >> 6] &= ~(uint64_t{1} << (err_pos & 63));
          bad_nb[err_pos >> 6] &= ~(uint64_t{1} << (err_pos & 63));
          const LambScalar::Input bad_i[] = {{bad_ia.data(), bad_na.data()},
                                             {ib.data(), bad_nb.data()}};
          EXPECT_EQ(b.k_i->RunStage(bad_i, &mul_lit, nullptr, n, out.data(),
                                    out_n.data()),
                    UINT64_MAX);

          auto bad_db = db;
          bad_db[err_pos] = (err_pos & 1U) ? -0.0 : 0.0;
          const LambScalar::Input bad_d[] = {{da.data(), bad_na.data()},
                                             {bad_db.data(), bad_nb.data()}};
          EXPECT_EQ(b.k_div->RunStage(bad_d, nullptr, nullptr, n, out.data(),
                                      out_n.data()),
                    UINT64_MAX);
        }
      }
    }
    for (size_t t : {size_t{0}, size_t{2}}) {
      EXPECT_EQ(safe_n[t], safe_n[1]);
      EXPECT_EQ(iferr_n[t], iferr_n[1]);
      for (size_t i = 0; i < n; ++i) {
        if (((safe_n[1][i >> 6] >> (i & 63U)) & 1U) == 0) {
          const double g = std::bit_cast<double>(safe_v[t][i]);
          const double w = std::bit_cast<double>(safe_v[1][i]);
          if (std::isnan(w)) {
            EXPECT_TRUE(std::isnan(g));
          } else {
            EXPECT_EQ(safe_v[t][i], safe_v[1][i]);
          }
        }
        if (((iferr_n[1][i >> 6] >> (i & 63U)) & 1U) == 0) {
          const double g = std::bit_cast<double>(iferr_v[t][i]);
          const double w = std::bit_cast<double>(iferr_v[1][i]);
          if (std::isnan(w)) {
            EXPECT_TRUE(std::isnan(g));
          } else {
            EXPECT_EQ(iferr_v[t][i], iferr_v[1][i]);
          }
        }
      }
      ASSERT_EQ(packed_cnt[t], packed_cnt[1]);
      for (size_t i = 0; i < packed_cnt[1]; ++i) {
        EXPECT_EQ(packed_rows[t][i], packed_rows[1][i]);
      }
    }
  }

  // Probe (incl. mask=4095 prefetch path and aliased needle==keys) & GroupAgg.
  constexpr size_t kBucketMask = 4095;
  std::vector<int64_t> probe_col(64);
  for (size_t i = 0; i < probe_col.size(); ++i) {
    probe_col[i] = static_cast<int64_t>(i * 17 - 100);
  }
  std::array<std::vector<size_t>, 3> found;
  const std::string arena = "alpha_beta_gamma_delta";
  const LowProbe::Slice slices[] = {{0, arena.size()}};
  const size_t byte_heads[] = {0, SIZE_MAX};
  for (size_t t = 0; t < kTiers.size(); ++t) {
    std::vector<size_t> heads(kBucketMask + 1, SIZE_MAX);
    std::vector<int64_t> keys(kBucketMask + 1, 0);
    std::vector<LowProbe::Entry> entries(32);
    for (size_t i = 0; i < 32; ++i) {
      const int64_t k = probe_col[i * 2];
      EXPECT_EQ(bundles[t].probe_inline1.Link(heads.data(), kBucketMask,
                                              keys.data(), entries.data(), i,
                                              i + 10, MixProbeKey(k), k),
                LowProbe::InsertResult::kNew);
    }
    found[t].assign(probe_col.size(), 0);
    ASSERT_TRUE(bundles[t].probe_inline1.FindBatch(
        heads.data(), kBucketMask, keys.data(), probe_col.data(), nullptr, 0, 0,
        probe_col.size(), found[t].data()));
    const size_t slot0 = MixProbeKey(probe_col[0]) & kBucketMask;
    EXPECT_NE(bundles[t].probe_inline1.Bucket(heads.data(), kBucketMask,
                                              MixProbeKey(keys[slot0]),
                                              keys.data(), &keys[slot0]),
              SIZE_MAX);
    EXPECT_EQ(bundles[t].probe_bytes.ByteBucket(byte_heads, 1, 0, slices,
                                                arena.data(), arena),
              0U);
    EXPECT_EQ(bundles[t].probe_bytes.ByteBucket(byte_heads, 1, 0, slices,
                                                arena.data(), "nope"),
              1U);

    if (ExactF64Sum::CanUseTwoSum()) {
      const uint32_t gids[] = {0, 0, 0};
      const int64_t ivals[] = {10, 20, 30};
      const int64_t dvals[] = {std::bit_cast<int64_t>(0.1),
                               std::bit_cast<int64_t>(0.2),
                               std::bit_cast<int64_t>(0.3)};
      const uint64_t inulls = 1ULL << 1;
      const uint64_t dnulls = 0;
      const int64_t* cvals[] = {nullptr, ivals, dvals};
      const uint64_t* cnulls[] = {nullptr, &inulls, &dnulls};
      std::array<JitGroupAggSlot, 3> slots{};
      std::array<uint8_t, 3> metas{};
      ASSERT_EQ(bundles[t].ga->Execute(gids, 3, cvals, cnulls, slots.data(),
                                       metas.data()),
                1U);
      ExactF64Sum exact;
      exact.Add(0.1);
      slots[2].exact = &exact;
      metas[2] = 5;
      ASSERT_EQ(bundles[t].ga->Execute(gids + 1, 2, cvals, cnulls, slots.data(),
                                       metas.data(), nullptr, 1),
                2U);
      EXPECT_EQ(slots[0].count, 3);
      EXPECT_EQ(slots[1].count, 2);
      EXPECT_EQ(slots[1].IntTotal(), 40);
      ExactF64Sum ref;
      ref.Add(0.1);
      ref.Add(0.2);
      ref.Add(0.3);
      EXPECT_EQ(std::bit_cast<uint64_t>(exact.Round()),
                std::bit_cast<uint64_t>(ref.Round()));
    }
  }
  EXPECT_EQ(found[0], found[1]);
  EXPECT_EQ(found[2], found[1]);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), violations_before);
}

TEST(JitTest, M5TierDDetectsRuntimePointerOverlap) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  const ScopedTier force_d(Tier::kTierD);

  const auto affine = AffineStage();
  const auto pred = PredicateStage(BinaryOperation::kGreaterThan);
  const LambScalar* two_progs[] = {&affine, &affine};
  const JitPackedLayout dict_layout{.bits = 8, .dictionary = true};
  const uint8_t col_map[] = {0};
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto bc_expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const auto bc_pred =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));
  const JitGroupAggSpec ga_specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                       .meta_kind_byte = 1,
                                       .nullable = true}};
  const JitGroupAggSpec count_specs[] = {{.kind = JitStageAggKind::kCountStar}};

  auto k_stage = JitInt64Kernels::CompileStage(affine);
  auto k_two = JitInt64Kernels::CompileStage(two_progs);
  auto k_fused = JitInt64Kernels::CompileStage(affine, &pred);
  auto k_packed = JitInt64Kernels::CompilePackedSelection(
      pred, std::span(&dict_layout, 1), col_map);
  auto bc_eval = JitBranchlessProgram::TryCompile(bc_expr, schema);
  auto bc_filt = JitBranchlessProgram::TryCompile(bc_pred, schema);
  JitProbe probe({LowProbe::Layout::kInline, 1});
  auto ga = JitGroupAggKernel::Compile(ga_specs);
  auto ga_cnt = JitGroupAggKernel::Compile(count_specs);
  ASSERT_TRUE(k_stage && k_two && k_fused && k_packed && bc_eval && bc_filt &&
              probe && ga && ga_cnt);

  uint64_t expected_violations = jit_detail::TotalJitOverlapViolationsForTest();
  auto expect_violation = [&](auto&& fn, std::string_view what) {
    fn();
    ++expected_violations;
    EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
              expected_violations)
        << what;
  };

  // RunStage: exact/partial overlaps rejected without mutating input buffers.
  std::array<int64_t, 8> buf{10, 20, 30, 40, 99, 99, 99, 99};
  std::array<uint64_t, 4> in_nulls{0, 0, 0, 0};
  std::array<int64_t, 4> lits{2, 5, 0, 0};
  std::array<int64_t, 4> out_v{77, 77, 77, 77};
  std::array<uint64_t, 1> out_n{9};
  std::array<uint32_t, 4> sel{0, 1, 2, 3};
  std::array<uint32_t, 4> lrows{8, 8, 8, 8};
  const LambScalar::Input in{buf.data(), in_nulls.data()};

  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4, buf.data(),
                                    out_n.data()),
                  UINT64_MAX);
      },
      "stage out==in");
  EXPECT_EQ(buf[0], 10);
  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4,
                                    buf.data() + 3, out_n.data()),
                  UINT64_MAX);
      },
      "stage out partial in");
  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4,
                                    reinterpret_cast<int64_t*>(in_nulls.data()),
                                    out_n.data()),
                  UINT64_MAX);
      },
      "stage out==in_nulls");
  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4, out_v.data(),
                                    reinterpret_cast<uint64_t*>(out_v.data())),
                  UINT64_MAX);
      },
      "stage out_nulls==out_vals");
  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4, lits.data(),
                                    out_n.data()),
                  UINT64_MAX);
      },
      "stage out==literals");
  expect_violation(
      [&] {
        EXPECT_EQ(
            k_stage->RunStage(&in, lits.data(), sel.data(), 4, out_v.data(),
                              reinterpret_cast<uint64_t*>(sel.data())),
            UINT64_MAX);
      },
      "stage out_nulls==selection");
  const std::array<uint32_t, 2> wide_sel{0, 5};
  expect_violation(
      [&] {
        EXPECT_EQ(k_stage->RunStage(&in, lits.data(), wide_sel.data(), 2,
                                    buf.data() + 4, out_n.data()),
                  UINT64_MAX);
      },
      "stage out overlaps selected span");
  std::array<uint64_t, 1> out_n2{9};
  const LambScalar::Output dup_outs[] = {
      {&in, lits.data(), buf.data() + 4, out_n.data()},
      {&in, lits.data(), buf.data() + 5, out_n2.data()}};
  expect_violation(
      [&] { EXPECT_EQ(k_two->RunStage(dup_outs, nullptr, 2), UINT64_MAX); },
      "stage multi-out overlap");
  expect_violation(
      [&] {
        EXPECT_EQ(
            k_fused->RunStage(&in, lits.data(), sel.data(), 4, out_v.data(),
                              out_n.data(), &in, lits.data(), sel.data()),
            UINT64_MAX);
      },
      "fused logical_rows==selection");
  expect_violation(
      [&] {
        EXPECT_EQ(k_fused->RunStage(&in, lits.data(), nullptr, 4, out_v.data(),
                                    out_n.data(), &in, lits.data(),
                                    reinterpret_cast<uint32_t*>(out_v.data())),
                  UINT64_MAX);
      },
      "fused logical_rows==out_vals");
  // Adjacent [0,4) and [4,8), plus count == 0, succeed cleanly.
  EXPECT_EQ(k_stage->RunStage(&in, lits.data(), nullptr, 4, buf.data() + 4,
                              out_n.data()),
            4U);
  EXPECT_EQ(buf[4], 25);
  EXPECT_EQ(
      k_stage->RunStage(&in, lits.data(), nullptr, 0, buf.data(), out_n.data()),
      0U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
            expected_violations);

  // RunPackedSelection.
  alignas(8) std::array<uint8_t, 16> p_codes{0, 1, 0, 1};
  alignas(8) std::array<uint8_t, 16> p_nulls{};
  alignas(8) std::array<int64_t, 2> p_dict{5, 20};
  const std::span<const uint8_t> dict_bytes(
      reinterpret_cast<const uint8_t*>(p_dict.data()), sizeof(p_dict));
  const JitPackedInput p_in{.codes = p_codes,
                            .first_row = 0,
                            .nulls = p_nulls.data(),
                            .dictionary = dict_bytes};
  expect_violation(
      [&] {
        EXPECT_EQ(k_packed->RunPackedSelection(
                      std::span(&p_in, 1), 4, lits.data(),
                      reinterpret_cast<uint32_t*>(p_codes.data())),
                  UINT64_MAX);
      },
      "packed logical==codes");
  expect_violation(
      [&] {
        EXPECT_EQ(k_packed->RunPackedSelection(
                      std::span(&p_in, 1), 4, lits.data(),
                      reinterpret_cast<uint32_t*>(p_nulls.data())),
                  UINT64_MAX);
      },
      "packed logical==nulls");
  expect_violation(
      [&] {
        EXPECT_EQ(k_packed->RunPackedSelection(
                      std::span(&p_in, 1), 4, lits.data(),
                      reinterpret_cast<uint32_t*>(p_dict.data())),
                  UINT64_MAX);
      },
      "packed logical==dict");
  expect_violation(
      [&] {
        EXPECT_EQ(k_packed->RunPackedSelection(
                      std::span(&p_in, 1), 4, lits.data(),
                      reinterpret_cast<uint32_t*>(lits.data())),
                  UINT64_MAX);
      },
      "packed logical==literals");
  EXPECT_EQ(k_packed->RunPackedSelection(std::span(&p_in, 1), 4, lits.data(),
                                         lrows.data()),
            4U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
            expected_violations);

  // JitBranchlessProgram::{Evaluate, Filter}.
  const JitColumnInput bc_col{.values = buf.data()};
  std::array<uint8_t, 4> bc_n{9, 9, 9, 9};
  bool any_null = false;
  expect_violation(
      [&] {
        EXPECT_FALSE(bc_eval->Evaluate(std::span(&bc_col, 1), 4, buf.data(),
                                       bc_n.data(), &any_null));
      },
      "bc out==in");
  expect_violation(
      [&] {
        EXPECT_FALSE(bc_eval->Evaluate(std::span(&bc_col, 1), 4, out_v.data(),
                                       reinterpret_cast<uint8_t*>(out_v.data()),
                                       &any_null));
      },
      "bc out_nulls==out_vals");
  expect_violation(
      [&] {
        EXPECT_FALSE(bc_filt->Filter(std::span(&bc_col, 1), 4,
                                     reinterpret_cast<uint8_t*>(buf.data())));
      },
      "bc keep==in");
  EXPECT_FALSE(bc_eval->Evaluate(std::span(&bc_col, 1), 4, nullptr, bc_n.data(),
                                 &any_null));
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
            expected_violations);

  // JitProbe::{FindBatch, Link}.
  std::array<size_t, 4> heads{SIZE_MAX, SIZE_MAX, SIZE_MAX, SIZE_MAX};
  std::array<int64_t, 4> keys{0, 0, 0, 0};
  std::array<LowProbe::Entry, 4> entries{};
  std::array<int64_t, 8> pcol{1, 2, 3, 4, 5, 6, 7, 8};
  alignas(8) std::array<uint32_t, 4> psel{0, 1, 2, 3};
  expect_violation(
      [&] {
        EXPECT_FALSE(probe.FindBatch(heads.data(), 3, keys.data(), pcol.data(),
                                     nullptr, 0, 0, 2, heads.data()));
      },
      "findbatch out==heads");
  expect_violation(
      [&] {
        EXPECT_FALSE(probe.FindBatch(heads.data(), 3, keys.data(), pcol.data(),
                                     nullptr, 0, 0, 2,
                                     reinterpret_cast<size_t*>(keys.data())));
      },
      "findbatch out==keys");
  expect_violation(
      [&] {
        EXPECT_FALSE(probe.FindBatch(
            heads.data(), 3, keys.data(), pcol.data(), nullptr, 0, 2, 2,
            reinterpret_cast<size_t*>(pcol.data() + 3)));
      },
      "findbatch out overlaps column[begin..)");
  expect_violation(
      [&] {
        EXPECT_FALSE(probe.FindBatch(heads.data(), 3, keys.data(), pcol.data(),
                                     psel.data(), 0, 0, 2,
                                     reinterpret_cast<size_t*>(psel.data())));
      },
      "findbatch out==selection");
  // Non-overlapping prefix pcol[0..2) while reading pcol[4..6) is allowed.
  EXPECT_TRUE(probe.FindBatch(heads.data(), 3, keys.data(), pcol.data(),
                              nullptr, 0, 4, 2,
                              reinterpret_cast<size_t*>(pcol.data())));
  expect_violation(
      [&] {
        EXPECT_EQ(probe.Link(heads.data(), 3,
                             reinterpret_cast<int64_t*>(heads.data()),
                             entries.data(), 0, 1, 0, 42),
                  LowProbe::InsertResult::kOverflow);
      },
      "link heads==keys");
  expect_violation(
      [&] {
        EXPECT_EQ(probe.Link(heads.data(), 3, keys.data(),
                             reinterpret_cast<LowProbe::Entry*>(heads.data()),
                             0, 1, 0, 42),
                  LowProbe::InsertResult::kOverflow);
      },
      "link entries==heads");
  expect_violation(
      [&] {
        EXPECT_EQ(probe.Link(heads.data(), 3, keys.data(),
                             reinterpret_cast<LowProbe::Entry*>(keys.data()), 0,
                             1, 0, 42),
                  LowProbe::InsertResult::kOverflow);
      },
      "link entries==keys");
  EXPECT_EQ(heads[0], SIZE_MAX);
  EXPECT_EQ(
      probe.Link(heads.data(), 3, keys.data(), entries.data(), 0, 1, 0, 42),
      LowProbe::InsertResult::kNew);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
            expected_violations);

  // JitGroupAggKernel::Execute.
  std::array<JitGroupAggSlot, 2> slots{};
  slots[0].count = 0;
  std::array<uint8_t, 2> metas{0, 0};
  std::array<uint32_t, 2> gids{0, 0};
  std::array<int64_t, 2> vals{11, 22};
  uint64_t vnull = 0;
  const int64_t* cvals[] = {vals.data()};
  const uint64_t* cnulls[] = {&vnull};
  expect_violation(
      [&] {
        EXPECT_EQ(ga->Execute(gids.data(), 2, cvals, cnulls, slots.data(),
                              reinterpret_cast<uint8_t*>(slots.data())),
                  0U);
      },
      "ga slots==metas");
  alignas(JitGroupAggSlot) std::array<uint32_t, 12> raw_zero{};
  alignas(JitGroupAggSlot) std::array<uint32_t, 12> raw_ones{1, 1};
  static_assert(sizeof(raw_zero) >= 2 * sizeof(JitGroupAggSlot));
  expect_violation(
      [&] {
        EXPECT_EQ(
            ga->Execute(raw_zero.data(), 2, cvals, cnulls,
                        reinterpret_cast<JitGroupAggSlot*>(raw_zero.data()),
                        metas.data()),
            0U);
      },
      "ga slots==gids");
  EXPECT_EQ(raw_zero[0], 0U);
  const int64_t* bad_cvals[] = {reinterpret_cast<const int64_t*>(slots.data())};
  expect_violation(
      [&] {
        EXPECT_EQ(ga->Execute(gids.data(), 2, bad_cvals, cnulls, slots.data(),
                              metas.data()),
                  0U);
      },
      "ga slots==col_vals[0]");
  const uint64_t* bad_cnulls[] = {
      reinterpret_cast<const uint64_t*>(slots.data())};
  expect_violation(
      [&] {
        EXPECT_EQ(ga->Execute(gids.data(), 2, cvals, bad_cnulls, slots.data(),
                              metas.data()),
                  0U);
      },
      "ga slots==col_nulls[0]");
  expect_violation(
      [&] {
        EXPECT_EQ(
            ga->Execute(gids.data(), 2, cvals, cnulls,
                        reinterpret_cast<JitGroupAggSlot*>(raw_zero.data()),
                        metas.data(), raw_zero.data()),
            0U);
      },
      "ga slots==mapping");
  EXPECT_EQ(raw_zero[0], 0U);
  expect_violation(
      [&] {
        EXPECT_EQ(
            ga->Execute(gids.data(), 2, cvals, cnulls,
                        reinterpret_cast<JitGroupAggSlot*>(raw_ones.data()),
                        metas.data(), nullptr, 0, raw_ones.data()),
            0U);
      },
      "ga slots==multiplicities");
  EXPECT_EQ(raw_ones[0], 1U);
  expect_violation(
      [&] {
        EXPECT_EQ(ga->Execute(gids.data(), 2, cvals, cnulls, slots.data(),
                              reinterpret_cast<uint8_t*>(vals.data())),
                  0U);
      },
      "ga metas==col_vals[0]");
  EXPECT_EQ(slots[0].count, 0);
  EXPECT_EQ(
      ga->Execute(gids.data(), 2, cvals, cnulls, slots.data(), metas.data()),
      2U);
  EXPECT_EQ(slots[0].IntTotal(), 33);
  std::array<JitGroupAggSlot, 1> cnt_slot{};
  EXPECT_EQ(ga_cnt->Execute(gids.data(), 2, nullptr, nullptr, cnt_slot.data(),
                            nullptr),
            2U);
  EXPECT_EQ(cnt_slot[0].count, 2);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(),
            expected_violations);
}

TEST(JitTest, U3NativeTimeTypingAndUnsupportedTemporalsFailClosed) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;

  EXPECT_TRUE(LambScalar::FixedWidth(VT::kTime));
  EXPECT_TRUE(LambScalar::ScalarType(VT::kTime));
  EXPECT_EQ(LambScalar::FixedValue(VT::kTime, 0), Value::TimeFromNanos(0));
  constexpr int64_t kSampleNanos = 45'296'789'012'345LL;
  EXPECT_EQ(LambScalar::FixedValue(VT::kTime, kSampleNanos),
            Value::TimeFromNanos(kSampleNanos));
  const LambScalar::Inst time_lit{kFrameSlot, 0, 0, {}, VT::kTime};
  EXPECT_EQ(time_lit.LiteralValue(kTimeMaxNanos),
            Value::TimeFromNanos(kTimeMaxNanos));

  EXPECT_EQ(LambScalar::UnaryResult(UO::kIsNull, VT::kTime), VT::kInt64);
  EXPECT_EQ(LambScalar::UnaryResult(UO::kIsNotNull, VT::kTime), VT::kInt64);
  for (const auto uo : {UO::kMinus, UO::kBitwiseNot, UO::kNot, UO::kIsTrue,
                        UO::kIsNotTrue, UO::kIsFalse, UO::kIsNotFalse}) {
    EXPECT_FALSE(LambScalar::UnaryResult(uo, VT::kTime));
  }
  EXPECT_EQ(LambScalar::BranchResult(VT::kTime, VT::kTime), VT::kTime);
  for (const auto op :
       {Op::kEquals, Op::kNotEquals, Op::kLessThan, Op::kLessThanEquals,
        Op::kGreaterThan, Op::kGreaterThanEquals, Op::kIsDistinctFrom,
        Op::kIsNotDistinctFrom}) {
    EXPECT_EQ(LambScalar::BinaryResult(op, VT::kTime, VT::kTime), VT::kInt64);
  }
  for (const auto op :
       {Op::kAdd, Op::kSubtract, Op::kMultiply, Op::kDivide, Op::kModulo}) {
    EXPECT_FALSE(LambScalar::BinaryResult(op, VT::kTime, VT::kTime));
  }
  for (const auto other : {VT::kInt64, VT::kDouble, VT::kDate, VT::kVarChar,
                           VT::kBytes, VT::kNumeric}) {
    EXPECT_FALSE(LambScalar::BranchResult(VT::kTime, other));
    EXPECT_FALSE(LambScalar::BranchResult(other, VT::kTime));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kEquals, VT::kTime, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kLessThan, other, VT::kTime));
    EXPECT_FALSE(
        LambScalar::BinaryResult(Op::kIsDistinctFrom, VT::kTime, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kAdd, VT::kTime, other));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kAdd, other, VT::kTime));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kSubtract, VT::kTime, other));
    EXPECT_FALSE(LambScalar::CanCast(VT::kTime, other, false, false));
    EXPECT_FALSE(LambScalar::CanCast(other, VT::kTime, false, false));
  }
  EXPECT_FALSE(LambScalar::CanCast(VT::kTime, VT::kInt64, true, false));
  const LambScalar bad_in{{{kInput, 0, 0, {}, VT::kTime}, {kInSet, 0, 0}}};
  EXPECT_FALSE(bad_in.Valid());
  const LambScalar bad_add{{{kInput, 0, 0, {}, VT::kTime},
                            {kInput, 1, 0, {}, VT::kInt64},
                            {kBinary, 0, 1, Op::kAdd, VT::kTime}}};
  EXPECT_FALSE(bad_add.Valid());
  const LambScalar bad_neg{{{kInput, 0, 0, {}, VT::kTime},
                            {kUnary, 0, 0, {}, VT::kTime, UO::kMinus}}};
  EXPECT_FALSE(bad_neg.Valid());
  const LambScalar bad_eq_date{{{kInput, 0, 0, {}, VT::kTime},
                                {kInput, 1, 0, {}, VT::kDate},
                                {kBinary, 0, 1, Op::kEquals, VT::kInt64}}};
  EXPECT_FALSE(bad_eq_date.Valid());

  for (const auto vt : {VT::kTimestamp, VT::kDatetime, VT::kInterval}) {
    SCOPED_TRACE(ValueTypeToString(vt));
    EXPECT_FALSE(LambScalar::FixedWidth(vt));
    EXPECT_FALSE(LambScalar::ScalarType(vt));
    EXPECT_FALSE(LambScalar::UnaryResult(UO::kIsNull, vt));
    EXPECT_FALSE(LambScalar::BranchResult(vt, vt));
    EXPECT_FALSE(LambScalar::BinaryResult(Op::kEquals, vt, vt));
    for (const auto kind : {kInput, kFrameSlot, kNull}) {
      const LambScalar leaf{{{kind, 0, 0, {}, vt}}};
      EXPECT_FALSE(leaf.Valid());
      EXPECT_FALSE(JitInt64Kernels::CompileStage(leaf));
    }
    const LambScalar pred{
        {{kInput, 0, 0, {}, vt}, {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}};
    EXPECT_FALSE(pred.Valid());
    EXPECT_FALSE(JitInt64Kernels::CompileSelection(pred));
    const Schema schema("t", {Column("c", vt)});
    EXPECT_FALSE(JitBranchlessProgram::TryCompile(ColumnValueExp("c"), schema));
  }
  const Schema time_schema("t", {Column("c", VT::kTime)});
  EXPECT_FALSE(
      JitBranchlessProgram::TryCompile(ColumnValueExp("c"), time_schema));
}

TEST(JitTest, U3NativeTimeStageParityAcrossTiersLengthsAndTierDOverlap) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  constexpr std::array<int64_t, 7> kLhs{
      0, 1, 3'600'000'000'000LL, kTimeMaxNanos - 1, kTimeMaxNanos, 0, 42};
  constexpr std::array<int64_t, 7> kRhs{
      0, 0, 3'600'000'000'001LL, kTimeMaxNanos, kTimeMaxNanos, 0, 42};
  constexpr uint64_t kLhsNulls = (1ULL << 5) | (1ULL << 6);
  constexpr uint64_t kRhsNulls = (1ULL << 1) | (1ULL << 5);
  const LambScalar::Input pair_in[] = {{kLhs.data(), &kLhsNulls},
                                       {kRhs.data(), &kRhsNulls}};
  constexpr int64_t kCutoff = 3'600'000'000'000LL;
  const auto eval_cmp = [](Op op, int64_t a, bool an, int64_t b,
                           bool bn) -> std::pair<int64_t, uint8_t> {
    if (op == Op::kIsDistinctFrom || op == Op::kIsNotDistinctFrom) {
      const bool same = (an && bn) || (!an && !bn && a == b);
      return {(op == Op::kIsDistinctFrom ? !same : same) ? 1 : 0, 0};
    }
    if (an || bn) return {0, 1};
    bool r = false;
    switch (op) {
      case Op::kEquals:
        r = a == b;
        break;
      case Op::kNotEquals:
        r = a != b;
        break;
      case Op::kLessThan:
        r = a < b;
        break;
      case Op::kLessThanEquals:
        r = a <= b;
        break;
      case Op::kGreaterThan:
        r = a > b;
        break;
      case Op::kGreaterThanEquals:
        r = a >= b;
        break;
      default:
        break;
    }
    return {r ? 1 : 0, 0};
  };

  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);
    for (const auto op :
         {Op::kEquals, Op::kNotEquals, Op::kLessThan, Op::kLessThanEquals,
          Op::kGreaterThan, Op::kGreaterThanEquals, Op::kIsDistinctFrom,
          Op::kIsNotDistinctFrom}) {
      SCOPED_TRACE(static_cast<int>(op));
      const LambScalar cc{{{kInput, 0, 0, {}, VT::kTime},
                           {kInput, 1, 0, {}, VT::kTime},
                           {kBinary, 0, 1, op, VT::kInt64}}};
      const LambScalar cl{{{kInput, 0, 0, {}, VT::kTime},
                           {kFrameSlot, 0, 0, {}, VT::kTime},
                           {kBinary, 0, 1, op, VT::kInt64}}};
      ASSERT_TRUE(cc.Valid());
      ASSERT_TRUE(cl.Valid());
      auto kcc = JitInt64Kernels::CompileStage(cc);
      auto kcl = JitInt64Kernels::CompileStage(cl);
      ASSERT_TRUE(kcc);
      ASSERT_TRUE(kcl);
      std::array<int64_t, 7> out{};
      std::array<uint64_t, 1> nulls{};
      ASSERT_EQ(
          kcc->RunStage(pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
          7U);
      for (size_t i = 0; i < 7; ++i) {
        const auto [ev, en] = eval_cmp(op, kLhs[i], (kLhsNulls >> i) & 1U,
                                       kRhs[i], (kRhsNulls >> i) & 1U);
        EXPECT_EQ((nulls[0] >> i) & 1U, en) << i;
        if (!en) EXPECT_EQ(out[i], ev) << i;
      }
      ASSERT_EQ(kcl->RunStage(pair_in, &kCutoff, nullptr, 7, out.data(),
                              nulls.data()),
                7U);
      for (size_t i = 0; i < 7; ++i) {
        const auto [ev, en] =
            eval_cmp(op, kLhs[i], (kLhsNulls >> i) & 1U, kCutoff, false);
        EXPECT_EQ((nulls[0] >> i) & 1U, en) << i;
        if (!en) EXPECT_EQ(out[i], ev) << i;
      }
    }

    const LambScalar is_null{{{kInput, 0, 0, {}, VT::kTime},
                              {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}};
    const LambScalar is_not_null{
        {{kInput, 0, 0, {}, VT::kTime},
         {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull}}};
    const LambScalar coalesce{{{kInput, 0, 0, {}, VT::kTime},
                               {kInput, 1, 0, {}, VT::kTime},
                               {kCoalesce, 0, 1, {}, VT::kTime}}};
    const LambScalar nullif{{{kInput, 0, 0, {}, VT::kTime},
                             {kInput, 1, 0, {}, VT::kTime},
                             {kNullIf, 0, 1, Op::kEquals, VT::kTime}}};
    const LambScalar select_p{{{kInput, 0, 0, {}, VT::kTime},
                               {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull},
                               {kInput, 1, 0, {}, VT::kTime},
                               {kFrameSlot, 0, 0, {}, VT::kTime},
                               {kSelect, 1, 0, {}, VT::kTime}},
                              {},
                              {},
                              {2, 3}};
    const LambScalar empty_in{{{kInput, 0, 0, {}, VT::kTime}, {kEmptyIn, 0}}};
    const LambScalar nullif_err{
        {{kInput, 0, 0, {}, VT::kTime}, {kNullIfError, 0, 0, {}, VT::kTime}}};
    for (const auto* p : {&is_null, &is_not_null, &coalesce, &nullif, &select_p,
                          &empty_in, &nullif_err}) {
      ASSERT_TRUE(p->Valid());
      EXPECT_FALSE(p->NeedsArena());
      EXPECT_FALSE(p->BorrowsOutput());
    }
    std::array<int64_t, 7> out{};
    std::array<uint64_t, 1> nulls{};
    ASSERT_EQ(JitInt64Kernels::CompileStage(is_null)->RunStage(
                  pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
              7U);
    for (size_t i = 0; i < 7; ++i) {
      EXPECT_EQ((nulls[0] >> i) & 1U, 0U);
      EXPECT_EQ(out[i], static_cast<int64_t>((kLhsNulls >> i) & 1U));
    }
    ASSERT_EQ(
        JitInt64Kernels::CompileStage(is_not_null)
            ->RunStage(pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
        7U);
    for (size_t i = 0; i < 7; ++i) {
      EXPECT_EQ((nulls[0] >> i) & 1U, 0U);
      EXPECT_EQ(out[i], static_cast<int64_t>(1U - ((kLhsNulls >> i) & 1U)));
    }
    ASSERT_EQ(JitInt64Kernels::CompileStage(coalesce)->RunStage(
                  pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
              7U);
    for (size_t i = 0; i < 7; ++i) {
      const bool ln = (kLhsNulls >> i) & 1U;
      const bool rn = (kRhsNulls >> i) & 1U;
      EXPECT_EQ((nulls[0] >> i) & 1U, (ln && rn) ? 1U : 0U);
      if (!ln)
        EXPECT_EQ(out[i], kLhs[i]);
      else if (!rn)
        EXPECT_EQ(out[i], kRhs[i]);
    }
    ASSERT_EQ(JitInt64Kernels::CompileStage(nullif)->RunStage(
                  pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
              7U);
    for (size_t i = 0; i < 7; ++i) {
      const bool ln = (kLhsNulls >> i) & 1U;
      const bool rn = (kRhsNulls >> i) & 1U;
      const bool en = ln || (!rn && kLhs[i] == kRhs[i]);
      EXPECT_EQ((nulls[0] >> i) & 1U, en ? 1U : 0U);
      if (!en) EXPECT_EQ(out[i], kLhs[i]);
    }
    ASSERT_EQ(JitInt64Kernels::CompileStage(select_p)->RunStage(
                  pair_in, &kCutoff, nullptr, 7, out.data(), nulls.data()),
              7U);
    for (size_t i = 0; i < 7; ++i) {
      const bool ln = (kLhsNulls >> i) & 1U;
      const bool rn = (kRhsNulls >> i) & 1U;
      EXPECT_EQ((nulls[0] >> i) & 1U, (!ln && rn) ? 1U : 0U);
      if (ln)
        EXPECT_EQ(out[i], kCutoff);
      else if (!rn)
        EXPECT_EQ(out[i], kRhs[i]);
    }
    ASSERT_EQ(JitInt64Kernels::CompileStage(empty_in)->RunStage(
                  pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
              7U);
    for (size_t i = 0; i < 7; ++i) {
      EXPECT_EQ((nulls[0] >> i) & 1U, 0U);
      EXPECT_EQ(out[i], 0);
    }
    ASSERT_EQ(
        JitInt64Kernels::CompileStage(nullif_err)
            ->RunStage(pair_in, nullptr, nullptr, 7, out.data(), nulls.data()),
        7U);
    for (size_t i = 0; i < 7; ++i) {
      const bool ln = (kLhsNulls >> i) & 1U;
      EXPECT_EQ((nulls[0] >> i) & 1U, ln ? 1U : 0U);
      if (!ln) EXPECT_EQ(out[i], kLhs[i]);
    }

    const LambScalar filter{
        {{kInput, 0, 0, {}, VT::kTime},
         {kFrameSlot, 0, 0, {}, VT::kTime},
         {kBinary, 0, 1, Op::kGreaterThanEquals, VT::kInt64}}};
    const LambScalar proj{{{kInput, 0, 0, {}, VT::kTime},
                           {kFrameSlot, 0, 0, {}, VT::kTime},
                           {kCoalesce, 0, 1, {}, VT::kTime}}};
    const LambScalar* projs[] = {&proj};
    const size_t f_cols[] = {0};
    const size_t p_cols[] = {0};
    const std::span<const size_t> col_map[] = {f_cols, p_cols};
    auto sel_k = JitInt64Kernels::CompileSelection(filter);
    auto fused_k = JitInt64Kernels::CompileStage(projs, &filter, col_map);
    ASSERT_TRUE(sel_k);
    ASSERT_TRUE(fused_k);

    for (const size_t n :
         {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
          size_t{1023}, size_t{1024}, size_t{1025}}) {
      std::vector<int64_t> vals(n);
      std::vector<uint64_t> bm((n + 63) / 64, 0);
      std::vector<uint32_t> rev_sel(n);
      for (size_t i = 0; i < n; ++i) {
        vals[i] = (i % 3 == 0) ? 0 : (i % 3 == 1) ? kCutoff : kTimeMaxNanos;
        if (i % 11 == 5) bm[i >> 6] |= 1ULL << (i & 63);
        rev_sel[i] = static_cast<uint32_t>(n - 1 - i);
      }
      const LambScalar::Input in{vals.data(), bm.empty() ? nullptr : bm.data()};
      std::vector<uint32_t> kept_sel(n), kept_fused(n);
      std::vector<int64_t> out_v(n);
      std::vector<uint64_t> out_n((n + 63U) / 64U);
      const int64_t fallback = 0;
      for (const bool use_sel : {false, true}) {
        const uint32_t* s = (use_sel && n > 0) ? rev_sel.data() : nullptr;
        const uint64_t cs =
            sel_k->RunSelection(&in, &kCutoff, s, n, kept_sel.data());
        const uint64_t cf =
            fused_k->RunStage(&in, &fallback, s, n, out_v.data(), out_n.data(),
                              &in, &kCutoff, kept_fused.data());
        std::vector<uint32_t> expected;
        for (size_t i = 0; i < n; ++i) {
          const size_t phys = s ? s[i] : i;
          const bool is_n = (bm[phys >> 6] >> (phys & 63)) & 1U;
          if (!is_n && vals[phys] >= kCutoff) {
            expected.push_back(static_cast<uint32_t>(i));
          }
        }
        ASSERT_EQ(cs, expected.size()) << n << " sel=" << use_sel;
        ASSERT_EQ(cf, expected.size()) << n << " sel=" << use_sel;
        for (size_t j = 0; j < expected.size(); ++j) {
          EXPECT_EQ(kept_sel[j], expected[j]);
          EXPECT_EQ(kept_fused[j], expected[j]);
          EXPECT_EQ((out_n[j >> 6] >> (j & 63U)) & 1U, 0U);
          const size_t phys = s ? s[expected[j]] : expected[j];
          EXPECT_EQ(out_v[j], vals[phys]);
        }
      }
    }
  }

  const ScopedTier force_d(Tier::kTierD);
  const LambScalar id_prog{{{kInput, 0, 0, {}, VT::kTime}}};
  auto id_k = JitInt64Kernels::CompileStage(id_prog);
  ASSERT_TRUE(id_k);
  std::array<int64_t, 8> buf{10, 20, 30, 40, 0, 0, 0, 0};
  std::array<uint64_t, 1> out_n{};
  const LambScalar::Input in{buf.data(), nullptr};
  const uint64_t before = jit_detail::TotalJitOverlapViolationsForTest();
  EXPECT_EQ(
      id_k->RunStage(&in, nullptr, nullptr, 4, buf.data() + 4, out_n.data()),
      4U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), before);
  EXPECT_EQ(buf[7], 40);
  EXPECT_EQ(
      id_k->RunStage(&in, nullptr, nullptr, 4, buf.data() + 3, out_n.data()),
      UINT64_MAX);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), before + 1);
}

TEST(JitTest, U3PackedDecimalDirectLoadIrAndZeroArenaLeafAlloc) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using DI = LambScalar::DecimalInput;
  using Op = BinaryOperation;
  using VT = ValueType;

  const LambScalar cmp_lit{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kFrameSlot, 0, 0, {}, VT::kNumeric},
                            {kBinary, 0, 1, Op::kGreaterThan, VT::kInt64}}};
  const LambScalar cmp_pair{{{kInput, 0, 0, {}, VT::kNumeric},
                             {kInput, 1, 0, {}, VT::kNumeric},
                             {kBinary, 0, 1, Op::kLessThanEquals, VT::kInt64}}};
  const LambScalar add_lit{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kFrameSlot, 0, 0, {}, VT::kNumeric},
                            {kBinary, 0, 1, Op::kAdd, VT::kNumeric}}};
  const LambScalar passthrough{{{kInput, 0, 0, {}, VT::kNumeric}}};
  const DI d64_s2[] = {{DecimalLayout::kDec64, 2}};
  const DI d128_s9[] = {{DecimalLayout::kDec128, 9}};
  const DI pair_specs[] = {{DecimalLayout::kDec64, 2},
                           {DecimalLayout::kDec128, 9}};
  const std::span<const DI> f_d64[] = {d64_s2};
  const std::span<const DI> f_d128[] = {d128_s9};
  const std::span<const DI> f_pair[] = {pair_specs};

  IrDumpCapture dump;
  auto k_cmp64 = JitInt64Kernels::CompileSelection(cmp_lit, d64_s2);
  auto k_cmp128 = JitInt64Kernels::CompileSelection(cmp_lit, d128_s9);
  auto k_pair = JitInt64Kernels::CompileStage(cmp_pair, nullptr, f_pair);
  auto k_add64 = JitInt64Kernels::CompileStage(add_lit, nullptr, f_d64);
  auto k_pass128 = JitInt64Kernels::CompileStage(passthrough, nullptr, f_d128);
  ASSERT_TRUE(k_cmp64);
  ASSERT_TRUE(k_cmp128);
  ASSERT_TRUE(k_pair);
  ASSERT_TRUE(k_add64);
  ASSERT_TRUE(k_pass128);

  const auto pre_files = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opt_files = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pre_files.size(), 5U);
  ASSERT_EQ(opt_files.size(), 5U);
  for (size_t i = 0; i < pre_files.size(); ++i) {
    ExpectCommonIrInvariants(pre_files[i], "dec.pre." + std::to_string(i));
    ExpectCommonIrInvariants(opt_files[i], "dec.ll." + std::to_string(i));
    EXPECT_EQ(pre_files[i].find("TinylambNumericLeaf"), std::string::npos) << i;
    EXPECT_EQ(opt_files[i].find("TinylambNumericLeaf"), std::string::npos) << i;
    EXPECT_EQ(pre_files[i].find("TinylambFinishLane"), std::string::npos) << i;
    EXPECT_EQ(opt_files[i].find("TinylambFinishLane"), std::string::npos) << i;
    EXPECT_EQ(pre_files[i].find("alloca i64"), std::string::npos) << i;
  }

  // Non-allocating packed comparison succeeds under a 1-byte arena grant with
  // zero bytes allocated, including an all-NULL values == nullptr column.
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny, coord.AcquireGrant(1));
  LambStageArena arena(&tiny);
  const std::array<int64_t, 4> vals{-150, 0, 150, 151};
  const uint64_t bm = 1ULL << 1;
  const LambScalar::Input in{vals.data(), &bm};
  const std::array<int64_t, 4> lit_frame{1, 0, 150, 2};  // 1.50
  std::array<uint32_t, 4> kept{};
  ASSERT_EQ(k_cmp64->RunSelection(&in, lit_frame.data(), nullptr, 4,
                                  kept.data(), &arena),
            1U);
  EXPECT_EQ(kept[0], 3U);
  EXPECT_EQ(tiny.UsedBytes(), 0U);
  ASSERT_SUCCESS(arena.GetStatus());

  const uint64_t all_null = 0xFULL;
  const LambScalar::Input null_in{nullptr, &all_null};
  ASSERT_EQ(k_cmp64->RunSelection(&null_in, lit_frame.data(), nullptr, 4,
                                  kept.data(), &arena),
            0U);
  EXPECT_EQ(tiny.UsedBytes(), 0U);

  // Escaping kNumeric output copies into the arena and fails cleanly on OOM.
  const Decimal128Bits one = Decimal128Bits::FromInt64(1);
  const LambScalar::Input in128{&one, nullptr};
  int64_t out_v{};
  uint64_t out_n{};
  EXPECT_EQ(k_pass128->RunStage(&in128, nullptr, nullptr, 1, &out_v, &out_n,
                                nullptr, nullptr, nullptr, &arena),
            UINT64_MAX);
  EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  arena.Reset();
  EXPECT_EQ(tiny.UsedBytes(), 0U);

  // Corrupt numeric literal scale records kCorrupt and is not caught by
  // ISERROR.
  const LambScalar is_err_lit{
      {{kFrameSlot, 0, 0, {}, VT::kNumeric}, {kIsError, 0}}};
  auto k_err = JitInt64Kernels::CompileStage(is_err_lit);
  ASSERT_TRUE(k_err);
  for (const int64_t bad_scale : {int64_t{-1}, int64_t{39}}) {
    const std::array<int64_t, 4> bad_frame{1, 0, 1, bad_scale};
    EXPECT_EQ(k_err->RunStage(nullptr, bad_frame.data(), nullptr, 1, &out_v,
                              &out_n, nullptr, nullptr, nullptr, &arena),
              UINT64_MAX);
    EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kCorrupt);
    arena.Reset();
  }
}

TEST(JitTest, U3PackedDecimalParityEscapingOutputsCacheKeyAndTierDOverlap) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using DI = LambScalar::DecimalInput;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  const auto make_lit = [](const Numeric128& n) -> std::array<int64_t, 4> {
    return {1, n.RawHi(), std::bit_cast<int64_t>(n.RawLo()), n.Scale()};
  };
  const auto max38 = Numeric128::Parse(std::string(38, '9'), 38, 0).Value();
  const auto min38 =
      Numeric128::Parse("-" + std::string(38, '9'), 38, 0).Value();
  const auto neg_hi_lo =
      Numeric128::FromRaw(-123456789LL, 0xFEDCBA9876543210ULL, 9);
  const auto pos_hi_lo =
      Numeric128::FromRaw(987654321LL, 0x0123456789ABCDEFULL, 9);

  const std::array<int64_t, 6> d64_vals{
      kDecimal64MinUnscaled, -12345, -1, 0, 12345, kDecimal64MaxUnscaled};
  const uint64_t d64_nulls = 1ULL << 2;
  const std::array<uint32_t, 6> sel{5, 0, 2, 4, 1, 3};

  const std::array<Decimal128Bits, 6> d128_vals{
      Decimal128Bits::FromNumeric(min38),
      Decimal128Bits::FromNumeric(neg_hi_lo),
      Decimal128Bits::FromInt64(-1),
      Decimal128Bits::FromInt64(0),
      Decimal128Bits::FromNumeric(pos_hi_lo),
      Decimal128Bits::FromNumeric(max38)};
  const uint64_t d128_nulls = 1ULL << 3;

  const LambScalar cmp_lit{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kFrameSlot, 0, 0, {}, VT::kNumeric},
                            {kBinary, 0, 1, Op::kLessThan, VT::kInt64}}};
  const LambScalar cast_dbl{
      {{kInput, 0, 0, {}, VT::kNumeric}, {kCast, 0, 0, {}, VT::kDouble}}};
  const LambScalar mixed_cmp{{{kInput, 0, 0, {}, VT::kNumeric},
                              {kInput, 1, 0, {}, VT::kNumeric},
                              {kBinary, 0, 1, Op::kAdd, VT::kNumeric},
                              {kInput, 2, 0, {}, VT::kNumeric},
                              {kBinary, 2, 3, Op::kEquals, VT::kInt64}}};

  const LambScalar coalesce_p{{{kInput, 0, 0, {}, VT::kNumeric},
                               {kFrameSlot, 0, 0, {}, VT::kNumeric},
                               {kCoalesce, 0, 1, {}, VT::kNumeric}}};
  const LambScalar nullif_p{{{kInput, 0, 0, {}, VT::kNumeric},
                             {kFrameSlot, 0, 0, {}, VT::kNumeric},
                             {kNullIf, 0, 1, Op::kEquals, VT::kNumeric}}};
  const LambScalar case_p{{{kInput, 0, 0, {}, VT::kNumeric},
                           {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull},
                           {kInput, 1, 0, {}, VT::kNumeric},
                           {kFrameSlot, 0, 0, {}, VT::kNumeric},
                           {kSelect, 1, 0, {}, VT::kNumeric}},
                          {},
                          {},
                          {2, 3}};
  const LambScalar gt_filter{{{kInput, 0, 0, {}, VT::kNumeric},
                              {kFrameSlot, 0, 0, {}, VT::kNumeric},
                              {kBinary, 0, 1, Op::kGreaterThan, VT::kInt64}}};

  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);
    auto k_cmp_none = JitInt64Kernels::CompileStage(cmp_lit);
    auto k_dbl_none = JitInt64Kernels::CompileStage(cast_dbl);
    ASSERT_TRUE(k_cmp_none);
    ASSERT_TRUE(k_dbl_none);

    for (const uint8_t scale : {uint8_t{0}, uint8_t{2}, uint8_t{9}}) {
      SCOPED_TRACE(static_cast<int>(scale));
      std::array<Value, 6> boxed64;
      for (size_t i = 0; i < 6; ++i) {
        boxed64[i] = ((d64_nulls >> i) & 1U)
                         ? Value()
                         : Value::Numeric(Numeric128::FromRaw(
                               d64_vals[i] < 0 ? -1 : 0,
                               static_cast<uint64_t>(d64_vals[i]), scale));
      }
      const DI spec64[] = {{DecimalLayout::kDec64, scale}};
      const std::span<const DI> f64[] = {spec64};
      auto k_cmp64 = JitInt64Kernels::CompileStage(cmp_lit, nullptr, f64);
      auto k_dbl64 = JitInt64Kernels::CompileStage(cast_dbl, nullptr, f64);
      ASSERT_TRUE(k_cmp64);
      ASSERT_TRUE(k_dbl64);
      const auto lit = make_lit(Numeric128::FromRaw(0, 12345, scale));
      const LambScalar::Input in_p{d64_vals.data(), &d64_nulls};
      const LambScalar::Input in_b{boxed64.data(), &d64_nulls};
      for (const uint32_t* s :
           {static_cast<const uint32_t*>(nullptr), sel.data()}) {
        LambStageArena a1, a2;
        std::array<int64_t, 6> vp{}, vb{};
        std::array<uint64_t, 1> np{}, nb{};
        ASSERT_EQ(k_cmp64->RunStage(&in_p, lit.data(), s, 6, vp.data(),
                                    np.data(), nullptr, nullptr, nullptr, &a1),
                  6U);
        ASSERT_EQ(
            k_cmp_none->RunStage(&in_b, lit.data(), s, 6, vb.data(), nb.data(),
                                 nullptr, nullptr, nullptr, &a2),
            6U);
        EXPECT_EQ(np, nb);
        for (size_t i = 0; i < 6; ++i)
          if (((np[0] >> i) & 1U) == 0) EXPECT_EQ(vp[i], vb[i]) << i;

        a1.Reset();
        a2.Reset();
        ASSERT_EQ(k_dbl64->RunStage(&in_p, nullptr, s, 6, vp.data(), np.data(),
                                    nullptr, nullptr, nullptr, &a1),
                  6U);
        ASSERT_EQ(
            k_dbl_none->RunStage(&in_b, nullptr, s, 6, vb.data(), nb.data(),
                                 nullptr, nullptr, nullptr, &a2),
            6U);
        EXPECT_EQ(np, nb);
        for (size_t i = 0; i < 6; ++i)
          if (((np[0] >> i) & 1U) == 0) EXPECT_EQ(vp[i], vb[i]) << i;
      }
    }

    for (const uint8_t scale : {uint8_t{0}, uint8_t{9}}) {
      SCOPED_TRACE(static_cast<int>(scale));
      std::array<Value, 6> boxed128;
      for (size_t i = 0; i < 6; ++i) {
        boxed128[i] = ((d128_nulls >> i) & 1U)
                          ? Value()
                          : Value::Numeric(d128_vals[i].ToNumeric(scale));
      }
      const DI spec128[] = {{DecimalLayout::kDec128, scale}};
      const std::span<const DI> f128[] = {spec128};
      auto k_cmp128 = JitInt64Kernels::CompileStage(cmp_lit, nullptr, f128);
      auto k_pass128 = JitInt64Kernels::CompileStage(coalesce_p, nullptr, f128);
      ASSERT_TRUE(k_cmp128);
      ASSERT_TRUE(k_pass128);
      const auto fallback = Numeric128::FromRaw(-1, UINT64_MAX - 6, scale);
      const auto lit = make_lit(fallback);
      const LambScalar::Input in_p{d128_vals.data(), &d128_nulls};
      const LambScalar::Input in_b{boxed128.data(), &d128_nulls};
      LambStageArena a1, a2;
      std::array<int64_t, 6> vp{}, vb{};
      std::array<uint64_t, 1> np{}, nb{};
      ASSERT_EQ(k_cmp128->RunStage(&in_p, lit.data(), sel.data(), 6, vp.data(),
                                   np.data(), nullptr, nullptr, nullptr, &a1),
                6U);
      ASSERT_EQ(
          k_cmp_none->RunStage(&in_b, lit.data(), sel.data(), 6, vb.data(),
                               nb.data(), nullptr, nullptr, nullptr, &a2),
          6U);
      EXPECT_EQ(np, nb);
      for (size_t i = 0; i < 6; ++i)
        if (((np[0] >> i) & 1U) == 0) EXPECT_EQ(vp[i], vb[i]) << i;

      a1.Reset();
      ASSERT_EQ(k_pass128->RunStage(&in_p, lit.data(), nullptr, 6, vp.data(),
                                    np.data(), nullptr, nullptr, nullptr, &a1),
                6U);
      for (size_t i = 0; i < 6; ++i) {
        ASSERT_EQ((np[0] >> i) & 1U, 0U);
        const auto& got = *std::bit_cast<const Numeric128*>(vp[i]);
        const auto exp =
            ((d128_nulls >> i) & 1U) ? fallback : d128_vals[i].ToNumeric(scale);
        EXPECT_EQ(got.RawHi(), exp.RawHi()) << i;
        EXPECT_EQ(got.RawLo(), exp.RawLo()) << i;
        EXPECT_EQ(got.Scale(), exp.Scale()) << i;
      }
    }

    // Mixed kDec64 + kDec128 + kNone (BIGNUMERIC scale 12) in one stage.
    const DI mix_specs[] = {{DecimalLayout::kDec64, 2},
                            {DecimalLayout::kDec128, 4},
                            {DecimalLayout::kNone, kUnspecifiedDecimalScale}};
    const std::span<const DI> f_mix[] = {mix_specs};
    auto k_mix = JitInt64Kernels::CompileStage(mixed_cmp, nullptr, f_mix);
    ASSERT_TRUE(k_mix);
    const std::array<int64_t, 2> m64{125, -50};  // 1.25, -0.50
    const std::array<Decimal128Bits, 2> m128{
        Decimal128Bits::FromInt64(2500),   // 0.2500
        Decimal128Bits::FromInt64(5000)};  // 0.5000
    const std::array<Value, 2> mnone{
        Value::Numeric(Numeric128::FromRaw(0, 1'500'000'000'000ULL, 12)),
        Value::Numeric(Numeric128::FromRaw(0, 1ULL, 12))};
    const LambScalar::Input m_in[] = {
        {m64.data(), nullptr}, {m128.data(), nullptr}, {mnone.data(), nullptr}};
    std::array<int64_t, 2> mv{};
    std::array<uint64_t, 1> mn{};
    LambStageArena ma;
    ASSERT_EQ(k_mix->RunStage(m_in, nullptr, nullptr, 2, mv.data(), mn.data(),
                              nullptr, nullptr, nullptr, &ma),
              2U);
    EXPECT_EQ(mn[0] & 0x3U, 0U);
    EXPECT_EQ(mv[0], 1);
    EXPECT_EQ(mv[1], 0);

    // Escaping outputs across 0, 1, 63, 64, 65 rows (no stack overwrite).
    const DI s64[] = {{DecimalLayout::kDec64, 2}};
    const DI s64_pair[] = {{DecimalLayout::kDec64, 2},
                           {DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_one[] = {s64};
    const std::span<const DI> f_two[] = {s64_pair};
    const std::span<const DI> f_fused[] = {s64, s64};
    const LambScalar* projs[] = {&coalesce_p};
    const size_t fc[] = {0};
    const size_t pc[] = {0};
    const std::span<const size_t> cmap[] = {fc, pc};
    auto k_nullif = JitInt64Kernels::CompileStage(nullif_p, nullptr, f_one);
    auto k_case = JitInt64Kernels::CompileStage(case_p, nullptr, f_two);
    auto k_fused =
        JitInt64Kernels::CompileStage(projs, &gt_filter, cmap, f_fused);
    ASSERT_TRUE(k_nullif);
    ASSERT_TRUE(k_case);
    ASSERT_TRUE(k_fused);
    const auto lit_ten = make_lit(Numeric128::FromRaw(0, 1000, 2));
    const auto lit_fb = make_lit(Numeric128::FromRaw(-1, UINT64_MAX - 98, 2));
    for (const size_t n :
         {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65}}) {
      std::vector<int64_t> rows(n);
      std::vector<uint64_t> bm((n + 63) / 64, 0);
      for (size_t i = 0; i < n; ++i) {
        rows[i] = static_cast<int64_t>(i) * 100 - 200;
        if (i % 7 == 3) bm[i >> 6] |= 1ULL << (i & 63);
      }
      const LambScalar::Input in{rows.data(), bm.empty() ? nullptr : bm.data()};
      const LambScalar::Input in2[] = {in, in};
      std::vector<int64_t> ov(n);
      std::vector<uint64_t> on((n + 63U) / 64U);
      std::vector<uint32_t> kept(n);
      LambStageArena arena;

      ASSERT_EQ(
          k_nullif->RunStage(&in, lit_ten.data(), nullptr, n, ov.data(),
                             on.data(), nullptr, nullptr, nullptr, &arena),
          n);
      for (size_t i = 0; i < n; ++i) {
        const bool is_n = ((bm[i >> 6] >> (i & 63)) & 1U) || rows[i] == 1000;
        ASSERT_EQ((on[i >> 6] >> (i & 63U)) & 1U, is_n ? 1U : 0U) << i;
        if (!is_n) {
          const auto& got = *std::bit_cast<const Numeric128*>(ov[i]);
          EXPECT_EQ(got, Numeric128::FromRaw(rows[i] < 0 ? -1 : 0,
                                             static_cast<uint64_t>(rows[i]), 2))
              << i;
          EXPECT_EQ(got.Scale(), 2);
        }
      }

      arena.Reset();
      ASSERT_EQ(k_case->RunStage(in2, lit_fb.data(), nullptr, n, ov.data(),
                                 on.data(), nullptr, nullptr, nullptr, &arena),
                n);
      for (size_t i = 0; i < n; ++i) {
        ASSERT_EQ((on[i >> 6] >> (i & 63U)) & 1U, 0U);
        const bool is_n = (bm[i >> 6] >> (i & 63)) & 1U;
        const auto& got = *std::bit_cast<const Numeric128*>(ov[i]);
        const auto exp =
            is_n ? Numeric128::FromRaw(-1, UINT64_MAX - 98, 2)
                 : Numeric128::FromRaw(rows[i] < 0 ? -1 : 0,
                                       static_cast<uint64_t>(rows[i]), 2);
        EXPECT_EQ(got, exp) << i;
      }

      arena.Reset();
      const uint64_t cnt = k_fused->RunStage(
          &in, lit_fb.data(), nullptr, n, ov.data(), on.data(), &in,
          lit_ten.data(), kept.data(), &arena);
      size_t idx = 0;
      for (size_t i = 0; i < n; ++i) {
        const bool is_n = (bm[i >> 6] >> (i & 63)) & 1U;
        if (!is_n && rows[i] > 1000) {
          ASSERT_LT(idx, cnt);
          EXPECT_EQ(kept[idx], i);
          ASSERT_EQ((on[idx >> 6] >> (idx & 63U)) & 1U, 0U);
          const auto& got = *std::bit_cast<const Numeric128*>(ov[idx]);
          EXPECT_EQ(got,
                    Numeric128::FromRaw(0, static_cast<uint64_t>(rows[i]), 2))
              << i;
          ++idx;
        }
      }
      EXPECT_EQ(cnt, idx);
    }
  }

  // Wide stage (exceeds inner-kernel arg cap; allocates slots in outer entry).
  {
    constexpr size_t kWide = 16;
    const DI s64[] = {{DecimalLayout::kDec64, 2}};
    const std::vector<const LambScalar*> wide_progs(kWide, &cmp_lit);
    const std::vector<std::span<const DI>> wide_decs(kWide, s64);
    auto k_wide =
        JitInt64Kernels::CompileStage(wide_progs, nullptr, {}, wide_decs);
    ASSERT_TRUE(k_wide);
    const std::array<int64_t, 2> wv{100, 300};
    const LambScalar::Input win{wv.data(), nullptr};
    const auto wlit = make_lit(Numeric128::FromRaw(0, 200, 2));
    std::vector<int64_t> out_v(kWide * 2);
    std::vector<uint64_t> out_n(kWide);
    std::vector<LambScalar::Output> outs;
    outs.reserve(kWide);
    for (size_t o = 0; o < kWide; ++o) {
      outs.push_back(
          {&win, wlit.data(), out_v.data() + o * 2, out_n.data() + o});
    }
    LambStageArena wa;
    ASSERT_EQ(
        k_wide->RunStage(outs, nullptr, 2, nullptr, nullptr, nullptr, &wa), 2U);
    for (size_t o = 0; o < kWide; ++o) {
      EXPECT_EQ(out_v[o * 2], 1);
      EXPECT_EQ(out_v[o * 2 + 1], 0);
    }
  }

  // Cache-key isolation and canonical all-kNone sharing.
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const LambScalar key_prog{{{kInput, 0, 0, {}, VT::kNumeric},
                             {kUnary, 0, 0, {}, VT::kNumeric, UO::kMinus}}};
  const DI k_none[] = {{DecimalLayout::kNone, kUnspecifiedDecimalScale}};
  const DI k_64_2[] = {{DecimalLayout::kDec64, 2}};
  const DI k_64_4[] = {{DecimalLayout::kDec64, 4}};
  const DI k_128_2[] = {{DecimalLayout::kDec128, 2}};
  const std::span<const DI> fn[] = {k_none}, f64_2[] = {k_64_2},
                            f64_4[] = {k_64_4}, f128_2[] = {k_128_2};
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f64_2));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f64_4));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f128_2));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(key_prog));
  EXPECT_TRUE(JitInt64Kernels::LookupStage(key_prog, nullptr, fn));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f64_2));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(key_prog, nullptr, f64_2));
  EXPECT_TRUE(JitInt64Kernels::LookupStage(key_prog, nullptr, f64_2));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f64_4));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(key_prog, nullptr, f128_2));
  const LambScalar sel_key{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kFrameSlot, 0, 0, {}, VT::kNumeric},
                            {kBinary, 0, 1, Op::kNotEquals, VT::kInt64}}};
  EXPECT_FALSE(JitInt64Kernels::LookupSelection(sel_key, k_64_4));
  ASSERT_TRUE(JitInt64Kernels::CompileSelection(sel_key, k_64_4));
  EXPECT_TRUE(JitInt64Kernels::LookupSelection(sel_key, k_64_4));
  EXPECT_FALSE(JitInt64Kernels::LookupSelection(sel_key, k_64_2));

  // Invalid decimal input specs fail closed.
  const DI bad_scale[] = {{DecimalLayout::kDec64, 10}};
  const DI bad_none_scale[] = {{DecimalLayout::kNone, 2}};
  const DI bad_layout[] = {{static_cast<DecimalLayout>(99), 0}};
  const DI bad_len[] = {{DecimalLayout::kDec64, 2}, {DecimalLayout::kDec64, 2}};
  const std::span<const DI> fb_scale[] = {bad_scale};
  const std::span<const DI> fb_none[] = {bad_none_scale};
  const std::span<const DI> fb_layout[] = {bad_layout};
  const std::span<const DI> fb_len[] = {bad_len};
  const std::span<const DI> fb_frames[] = {k_64_2, k_64_2};
  EXPECT_FALSE(JitInt64Kernels::CompileStage(key_prog, nullptr, fb_scale));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(key_prog, nullptr, fb_none));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(key_prog, nullptr, fb_layout));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(key_prog, nullptr, fb_len));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(key_prog, nullptr, fb_frames));
  const LambScalar int_prog{{{kInput, 0, 0, {}, VT::kInt64}}};
  EXPECT_FALSE(JitInt64Kernels::CompileStage(int_prog, nullptr, f64_2));
  const LambScalar* projs[] = {&coalesce_p};
  const size_t fc[] = {0}, pc[] = {0};
  const std::span<const size_t> cmap[] = {fc, pc};
  const std::span<const DI> mismatch[] = {k_64_2, k_64_4};
  EXPECT_FALSE(
      JitInt64Kernels::CompileStage(projs, &gt_filter, cmap, mismatch));

  // Tier D exact element-stride overlap detection: 8B (kDec64), 16B (kDec128),
  // sizeof(Value) (kNone).
  const ScopedTier force_d(Tier::kTierD);
  const LambScalar is_null{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}};
  auto d_64 = JitInt64Kernels::CompileStage(is_null, nullptr, f64_2);
  auto d_128 = JitInt64Kernels::CompileStage(is_null, nullptr, f128_2);
  auto d_none = JitInt64Kernels::CompileStage(is_null);
  ASSERT_TRUE(d_64);
  ASSERT_TRUE(d_128);
  ASSERT_TRUE(d_none);
  alignas(32) std::array<int64_t, 24> raw{};
  std::array<uint64_t, 1> out_n{};
  const uint64_t all_null = 0xFULL;
  const LambScalar::Input in_raw{raw.data(), &all_null};
  LambStageArena da;
  uint64_t expected_v = jit_detail::TotalJitOverlapViolationsForTest();
  EXPECT_EQ(d_64->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + 4,
                           out_n.data(), nullptr, nullptr, nullptr, &da),
            4U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), expected_v);
  EXPECT_EQ(d_64->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + 3,
                           out_n.data(), nullptr, nullptr, nullptr, &da),
            UINT64_MAX);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), ++expected_v);
  EXPECT_EQ(d_128->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + 8,
                            out_n.data(), nullptr, nullptr, nullptr, &da),
            4U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), expected_v);
  EXPECT_EQ(d_128->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + 7,
                            out_n.data(), nullptr, nullptr, nullptr, &da),
            UINT64_MAX);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), ++expected_v);
  static_assert(sizeof(Value) % sizeof(int64_t) == 0);
  constexpr size_t kValWords = (4 * sizeof(Value)) / sizeof(int64_t);
  static_assert(kValWords + 4 <= raw.size());
  EXPECT_EQ(
      d_none->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + kValWords,
                       out_n.data(), nullptr, nullptr, nullptr, &da),
      4U);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), expected_v);
  EXPECT_EQ(
      d_none->RunStage(&in_raw, nullptr, nullptr, 4, raw.data() + kValWords - 1,
                       out_n.data(), nullptr, nullptr, nullptr, &da),
      UINT64_MAX);
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), ++expected_v);
}

TEST(JitTest, U3VarCharDirectSliceCompareIrAvoidsCompareTextHelper) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;

  constexpr std::array kOps{Op::kEquals,         Op::kNotEquals,
                            Op::kLessThan,       Op::kLessThanEquals,
                            Op::kGreaterThan,    Op::kGreaterThanEquals,
                            Op::kIsDistinctFrom, Op::kIsNotDistinctFrom};

  IrDumpCapture dump;
  for (const auto op : kOps) {
    const LambScalar cc{{{kInput, 0, 0, {}, VT::kVarChar},
                         {kInput, 1, 0, {}, VT::kVarChar},
                         {kBinary, 0, 1, op, VT::kInt64}}};
    const LambScalar cl{{{kInput, 0, 0, {}, VT::kVarChar},
                         {kFrameSlot, 0, 0, {}, VT::kVarChar},
                         {kBinary, 0, 1, op, VT::kInt64}}};
    ASSERT_TRUE(cc.Valid());
    ASSERT_TRUE(cl.Valid());
    ASSERT_TRUE(JitInt64Kernels::CompileStage(cc));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(cl));
  }
  const LambScalar nullif_cc{{{kInput, 0, 0, {}, VT::kVarChar},
                              {kInput, 1, 0, {}, VT::kVarChar},
                              {kNullIf, 0, 1, Op::kEquals, VT::kVarChar}}};
  const LambScalar nullif_cl{{{kInput, 0, 0, {}, VT::kVarChar},
                              {kFrameSlot, 0, 0, {}, VT::kVarChar},
                              {kNullIf, 0, 1, Op::kEquals, VT::kVarChar}}};
  const LambScalar lit_lit{{{kFrameSlot, 0, 0, {}, VT::kVarChar},
                            {kFrameSlot, 1, 0, {}, VT::kVarChar},
                            {kBinary, 0, 1, Op::kLessThan, VT::kInt64}}};
  ASSERT_TRUE(JitInt64Kernels::CompileStage(nullif_cc));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(nullif_cl));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(lit_lit));

  const auto pre_files = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opt_files = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pre_files.size(), kOps.size() * 2 + 3);
  ASSERT_EQ(opt_files.size(), pre_files.size());
  bool saw_eq_head = false;
  bool saw_ord_pfx = false;
  bool saw_bswap = false;
  bool saw_memcmp = false;
  for (size_t i = 0; i < pre_files.size(); ++i) {
    ExpectCommonIrInvariants(pre_files[i], "vc.pre." + std::to_string(i));
    ExpectCommonIrInvariants(opt_files[i], "vc.ll." + std::to_string(i));
    EXPECT_EQ(pre_files[i].find("TinylambCompareText"), std::string::npos) << i;
    EXPECT_EQ(opt_files[i].find("TinylambCompareText"), std::string::npos) << i;
    saw_eq_head |= pre_files[i].find("slice.eq.head") != std::string::npos;
    saw_ord_pfx |= pre_files[i].find("slice.ord.pfx") != std::string::npos;
    saw_bswap |= pre_files[i].find("llvm.bswap.i32") != std::string::npos &&
                 pre_files[i].find("llvm.bswap.i64") != std::string::npos;
    saw_memcmp |= pre_files[i].find("@memcmp(") != std::string::npos;
  }
  EXPECT_TRUE(saw_eq_head);
  EXPECT_TRUE(saw_ord_pfx);
  if constexpr (std::endian::native == std::endian::little) {
    EXPECT_TRUE(saw_bswap);
  }
  EXPECT_TRUE(saw_memcmp);

  // LIKE still routes through TinylambCompareText.
  IrDumpCapture like_dump;
  const LambScalar like_cc{{{kInput, 0, 0, {}, VT::kVarChar},
                            {kInput, 1, 0, {}, VT::kVarChar},
                            {kBinary, 0, 1, Op::kLike, VT::kInt64}}};
  const LambScalar not_like_cl{{{kInput, 0, 0, {}, VT::kVarChar},
                                {kFrameSlot, 0, 0, {}, VT::kVarChar},
                                {kBinary, 0, 1, Op::kNotLike, VT::kInt64}}};
  ASSERT_TRUE(JitInt64Kernels::CompileStage(like_cc));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(not_like_cl));
  const auto like_pre =
      like_dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  ASSERT_EQ(like_pre.size(), 2U);
  for (const auto& ir : like_pre) {
    EXPECT_NE(ir.find("@TinylambCompareText("), std::string::npos);
  }
}

TEST(JitTest, U3VarCharDirectSliceCompareByteOrderParityAndLike) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  const auto make_slice = [](std::string_view s) {
    return s.size() <= StringSlice::kInlineLimit
               ? StringSlice::MakeInline(s)
               : StringSlice::MakePointer(s.data(),
                                          static_cast<uint32_t>(s.size()));
  };
  const auto make_text_lit = [](std::string_view s) {
    const size_t body_words = (s.size() + 7) / 8;
    std::vector<int64_t> frame(2 + body_words, 0);
    frame[0] = 1;
    frame[1] = static_cast<int64_t>(s.size());
    if (!s.empty()) std::memcpy(frame.data() + 2, s.data(), s.size());
    return frame;
  };
  const auto byte_cmp = [](std::string_view a, std::string_view b) -> int {
    const size_t n = std::min(a.size(), b.size());
    if (n > 0) {
      const int c = std::memcmp(a.data(), b.data(), n);
      if (c != 0) return c < 0 ? -1 : 1;
    }
    return a.size() < b.size() ? -1 : (a.size() > b.size() ? 1 : 0);
  };
  const auto eval_op = [&](Op op, std::string_view a, bool an,
                           std::string_view b,
                           bool bn) -> std::pair<int64_t, uint8_t> {
    if (op == Op::kIsDistinctFrom || op == Op::kIsNotDistinctFrom) {
      const bool same = (an && bn) || (!an && !bn && byte_cmp(a, b) == 0);
      return {(op == Op::kIsDistinctFrom ? !same : same) ? 1 : 0, 0};
    }
    if (an || bn) return {0, 1};
    const int c = byte_cmp(a, b);
    bool r = false;
    switch (op) {
      case Op::kEquals:
        r = c == 0;
        break;
      case Op::kNotEquals:
        r = c != 0;
        break;
      case Op::kLessThan:
        r = c < 0;
        break;
      case Op::kLessThanEquals:
        r = c <= 0;
        break;
      case Op::kGreaterThan:
        r = c > 0;
        break;
      case Op::kGreaterThanEquals:
        r = c >= 0;
        break;
      default:
        break;
    }
    return {r ? 1 : 0, 0};
  };

  using namespace std::string_literals;
  const std::vector<std::string> corpus{
      ""s,
      "\0"s,
      "\0\0"s,
      "a"s,
      "a\0"s,
      "a\0b"s,
      "a\x01"s,
      "ab"s,
      "abc"s,
      "abcd"s,
      "abcd\0"s,
      "abcde"s,
      "abcde\0"s,
      "abcdefgh"s,
      "abcdefghijk"s,
      "abcdefghijk\0"s,
      "abcdefghijkl"s,
      "abcdefghijkl\0"s,
      "abcdefghijklm"s,
      "abcdefghijkln"s,
      "abcdXefghijkl"s,
      "abcdefghijklmnop"s,
      std::string(64, 'a'),
      std::string(16, 'a') + std::string(48, 'b'),
      "\x7f"s,
      "\x80"s,
      "\xff"s,
      "abc\x7f"s,
      "abc\x80"s,
      "abc\xff"s,
      "abcdefghijk\x7f"s,
      "abcdefghijk\x80"s,
      "abcdefghijkl\x80"s,
      "abcdefghijkl\xff"s,
      // Timestamp-like strings must compare in pure unsigned byte order.
      "2026-01-01 00:00:00.5+00"s,
      "2026-01-01 00:00:00.500+00"s,
      "2021-01-01 00:00:00+05:30"s,
      "2020-12-31 18:30:00Z"s,
  };
  constexpr size_t kTimestampStart = 34;
  ASSERT_EQ(corpus.size(), kTimestampStart + 4);

  const size_t m = corpus.size();
  const size_t total = m * m + 3;
  std::vector<StringSlice> lhs_s(total), rhs_s(total);
  std::vector<uint64_t> lhs_bm((total + 63) / 64, 0);
  std::vector<uint64_t> rhs_bm((total + 63) / 64, 0);
  for (size_t i = 0; i < m; ++i) {
    for (size_t j = 0; j < m; ++j) {
      lhs_s[i * m + j] = make_slice(corpus[i]);
      rhs_s[i * m + j] = make_slice(corpus[j]);
    }
  }
  const auto set_null = [](std::vector<uint64_t>& bm, size_t r) {
    bm[r >> 6] |= 1ULL << (r & 63);
  };
  set_null(lhs_bm, m * m);
  rhs_s[m * m] = make_slice(corpus[3]);
  lhs_s[m * m + 1] = make_slice(corpus[18]);
  set_null(rhs_bm, m * m + 1);
  set_null(lhs_bm, m * m + 2);
  set_null(rhs_bm, m * m + 2);

  const LambScalar::Input pair_in[] = {{lhs_s.data(), lhs_bm.data()},
                                       {rhs_s.data(), rhs_bm.data()}};
  std::vector<StringSlice> single_s(m + 1);
  for (size_t i = 0; i < m; ++i) single_s[i] = make_slice(corpus[i]);
  std::vector<uint64_t> single_bm((m + 1 + 63) / 64, 0);
  set_null(single_bm, m);
  const LambScalar::Input single_in{single_s.data(), single_bm.data()};

  constexpr std::array kOps{Op::kEquals,         Op::kNotEquals,
                            Op::kLessThan,       Op::kLessThanEquals,
                            Op::kGreaterThan,    Op::kGreaterThanEquals,
                            Op::kIsDistinctFrom, Op::kIsNotDistinctFrom};
  const std::vector<size_t> lit_indices{0,  1,  3,  4,  9,  11, 16,
                                        17, 18, 22, 25, 34, 35};

  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);
    std::vector<int64_t> out(total);
    std::vector<uint64_t> nulls((total + 63U) / 64U);
    for (const auto vt : {VT::kVarChar, VT::kBytes}) {
      SCOPED_TRACE(ValueTypeToString(vt));
      for (const auto op : kOps) {
        SCOPED_TRACE(static_cast<int>(op));
        const LambScalar cc{{{kInput, 0, 0, {}, vt},
                             {kInput, 1, 0, {}, vt},
                             {kBinary, 0, 1, op, VT::kInt64}}};
        auto kcc = JitInt64Kernels::CompileStage(cc);
        ASSERT_TRUE(kcc);
        ASSERT_EQ(kcc->RunStage(pair_in, nullptr, nullptr, total, out.data(),
                                nulls.data()),
                  total);
        for (size_t r = 0; r < total; ++r) {
          const bool ln = (lhs_bm[r >> 6] >> (r & 63)) & 1U;
          const bool rn = (rhs_bm[r >> 6] >> (r & 63)) & 1U;
          const std::string_view lv = ln ? std::string_view{} : lhs_s[r].View();
          const std::string_view rv = rn ? std::string_view{} : rhs_s[r].View();
          const auto [ev, en] = eval_op(op, lv, ln, rv, rn);
          ASSERT_EQ((nulls[r >> 6] >> (r & 63U)) & 1U, en) << r;
          if (!en) ASSERT_EQ(out[r], ev) << r;
        }
      }
    }

    // Check AST parity on non-timestamp VARCHAR pairs for Tier B once.
    if (tier == Tier::kTierB) {
      for (const auto op : kOps) {
        for (size_t i = 0; i < kTimestampStart; i += 3) {
          for (size_t j = 0; j < kTimestampStart; j += 3) {
            ASSIGN_OR_ASSERT_FAIL(
                Value, ast,
                TryEvaluateBinary(op, Value(std::string(corpus[i])),
                                  Value(std::string(corpus[j]))));
            const auto [ev, en] =
                eval_op(op, corpus[i], false, corpus[j], false);
            EXPECT_EQ(en, 0U);
            EXPECT_EQ(ast.AsInt64(), ev) << i << " vs " << j;
          }
        }
      }
    }

    // Explicit timestamp-like pure byte-order check.
    const size_t ts_a = kTimestampStart, ts_b = kTimestampStart + 1;
    EXPECT_LT(byte_cmp(corpus[ts_a], corpus[ts_b]), 0);  // '+' < '0'
    const size_t tz_a = kTimestampStart + 2, tz_b = kTimestampStart + 3;
    EXPECT_GT(byte_cmp(corpus[tz_a], corpus[tz_b]), 0);  // "2021-..." > "2020-"

    // Col-vs-literal and literal-vs-col (raw_literal path).
    for (const auto op : kOps) {
      const LambScalar cl{{{kInput, 0, 0, {}, VT::kVarChar},
                           {kFrameSlot, 0, 0, {}, VT::kVarChar},
                           {kBinary, 0, 1, op, VT::kInt64}}};
      const LambScalar lc{{{kFrameSlot, 0, 0, {}, VT::kVarChar},
                           {kInput, 0, 0, {}, VT::kVarChar},
                           {kBinary, 0, 1, op, VT::kInt64}}};
      auto kcl = JitInt64Kernels::CompileStage(cl);
      auto klc = JitInt64Kernels::CompileStage(lc);
      ASSERT_TRUE(kcl);
      ASSERT_TRUE(klc);
      std::vector<int64_t> sv(m + 1);
      std::vector<uint64_t> sn((m + 64U) / 64U);
      for (const size_t li : lit_indices) {
        const auto frame = make_text_lit(corpus[li]);
        ASSERT_EQ(kcl->RunStage(&single_in, frame.data(), nullptr, m + 1,
                                sv.data(), sn.data()),
                  m + 1);
        for (size_t i = 0; i <= m; ++i) {
          const bool in_n = i == m;
          const auto [ev, en] =
              eval_op(op, in_n ? std::string_view{} : corpus[i], in_n,
                      corpus[li], false);
          ASSERT_EQ((sn[i >> 6] >> (i & 63U)) & 1U, en) << i << " lit=" << li;
          if (!en) ASSERT_EQ(sv[i], ev) << i << " lit=" << li;
        }
        ASSERT_EQ(klc->RunStage(&single_in, frame.data(), nullptr, m + 1,
                                sv.data(), sn.data()),
                  m + 1);
        for (size_t i = 0; i <= m; ++i) {
          const bool in_n = i == m;
          const auto [ev, en] =
              eval_op(op, corpus[li], false,
                      in_n ? std::string_view{} : corpus[i], in_n);
          ASSERT_EQ((sn[i >> 6] >> (i & 63U)) & 1U, en) << i << " lit=" << li;
          if (!en) ASSERT_EQ(sv[i], ev) << i << " lit=" << li;
        }
      }
    }

    // NULLIF, kNull literal, and arena-produced UPPER() slice (incl. NULL).
    const LambScalar nullif_p{{{kInput, 0, 0, {}, VT::kVarChar},
                               {kInput, 1, 0, {}, VT::kVarChar},
                               {kNullIf, 0, 1, Op::kEquals, VT::kVarChar}}};
    const LambScalar eq_null{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kNull, 0, 0, {}, VT::kVarChar},
         {kBinary, 0, 1, Op::kIsNotDistinctFrom, VT::kInt64}}};
    const LambScalar upper_eq{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1},
         {kInput, 1, 0, {}, VT::kVarChar},
         {kBinary, 1, 2, Op::kEquals, VT::kInt64}}};
    auto k_nullif = JitInt64Kernels::CompileStage(nullif_p);
    auto k_eqn = JitInt64Kernels::CompileStage(eq_null);
    auto k_up = JitInt64Kernels::CompileStage(upper_eq);
    ASSERT_TRUE(k_nullif);
    ASSERT_TRUE(k_eqn);
    ASSERT_TRUE(k_up);

    for (const size_t n :
         {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65}}) {
      std::vector<uint32_t> rev(n);
      for (size_t i = 0; i < n; ++i) rev[i] = static_cast<uint32_t>(n - 1 - i);
      for (const bool use_sel : {false, true}) {
        const uint32_t* s = (use_sel && n > 0) ? rev.data() : nullptr;
        ASSERT_EQ(k_nullif->RunStage(pair_in, nullptr, s, n, out.data(),
                                     nulls.data()),
                  n);
        for (size_t i = 0; i < n; ++i) {
          const size_t p = s ? s[i] : i;
          const bool same = lhs_s[p].View() == rhs_s[p].View();
          ASSERT_EQ((nulls[i >> 6] >> (i & 63U)) & 1U, same ? 1U : 0U);
          if (!same) {
            EXPECT_EQ(std::bit_cast<const StringSlice*>(out[i])->View(),
                      lhs_s[p].View());
          }
        }
      }
    }

    ASSERT_EQ(k_eqn->RunStage(&single_in, nullptr, nullptr, m + 1, out.data(),
                              nulls.data()),
              m + 1);
    for (size_t i = 0; i <= m; ++i) {
      EXPECT_EQ((nulls[i >> 6] >> (i & 63U)) & 1U, 0U);
      EXPECT_EQ(out[i], i == m ? 1 : 0);
    }

    const std::string lo_long = "hello_world_12345";
    const std::string hi_long = "HELLO_WORLD_12345";
    const std::array<StringSlice, 3> u_lhs{make_slice("ab"),
                                           make_slice(lo_long), StringSlice{}};
    const std::array<StringSlice, 3> u_rhs{
        make_slice("AB"), make_slice(hi_long), make_slice("X")};
    const uint64_t u_bm = 1ULL << 2;
    const LambScalar::Input u_in[] = {{u_lhs.data(), &u_bm},
                                      {u_rhs.data(), nullptr}};
    LambStageArena arena;
    ASSERT_EQ(k_up->RunStage(u_in, nullptr, nullptr, 3, out.data(),
                             nulls.data(), nullptr, nullptr, nullptr, &arena),
              3U);
    EXPECT_EQ(nulls[0] & 0b0111U, 0b0100U);
    EXPECT_EQ(out[0], 1);
    EXPECT_EQ(out[1], 1);

    // LIKE continues to work, including trailing unescaped backslash errors.
    const LambScalar like_p{{{kInput, 0, 0, {}, VT::kVarChar},
                             {kFrameSlot, 0, 0, {}, VT::kVarChar},
                             {kBinary, 0, 1, Op::kLike, VT::kInt64}}};
    const LambScalar like_err{{{kInput, 0, 0, {}, VT::kVarChar},
                               {kFrameSlot, 0, 0, {}, VT::kVarChar},
                               {kBinary, 0, 1, Op::kLike, VT::kInt64},
                               {kIsError, 2}}};
    auto k_like = JitInt64Kernels::CompileStage(like_p);
    auto k_lerr = JitInt64Kernels::CompileStage(like_err);
    ASSERT_TRUE(k_like);
    ASSERT_TRUE(k_lerr);
    const StringSlice hay = make_slice("abcdef");
    const LambScalar::Input h_in{&hay, nullptr};
    const auto pat_mid = make_text_lit("%cd%");
    const auto pat_bad = make_text_lit("abc\\");
    ASSERT_EQ(k_like->RunStage(&h_in, pat_mid.data(), nullptr, 1, out.data(),
                               nulls.data()),
              1U);
    EXPECT_EQ(nulls[0], 0U);
    EXPECT_EQ(out[0], 1);
    EXPECT_EQ(k_like->RunStage(&h_in, pat_bad.data(), nullptr, 1, out.data(),
                               nulls.data()),
              UINT64_MAX);
    ASSERT_EQ(k_lerr->RunStage(&h_in, pat_bad.data(), nullptr, 1, out.data(),
                               nulls.data()),
              1U);
    EXPECT_EQ(nulls[0], 0U);
    EXPECT_EQ(out[0], 1);
  }
}

TEST(JitTest, B3LambScalarArbitraryDuplicateAndSparseOrdinals) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;
  using DI = LambScalar::DecimalInput;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  // Out-of-order, duplicate, and sparse input/frame ordinals.
  LambScalar sparse{{{kInput, 2},
                     {kFrameSlot, 2},
                     {kBinary, 0, 1, Op::kMultiply},
                     {kInput, 0},
                     {kFrameSlot, 0},
                     {kBinary, 3, 4, Op::kAdd},
                     {kInput, 2},
                     {kBinary, 2, 5, Op::kAdd},
                     {kBinary, 7, 6, Op::kSubtract}}};
  EXPECT_EQ(sparse.num_inputs, 3U);
  EXPECT_EQ(sparse.num_frame_slots, 3U);
  sparse.num_frame_slots = 4;  // Trailing unused frame slot.
  ASSERT_TRUE(sparse.Valid());

  // Out-of-bounds and UINT32_MAX ordinals fail closed.
  auto bad = sparse;
  bad.num_inputs = 2;
  EXPECT_FALSE(bad.Valid());
  bad = sparse;
  bad.num_frame_slots = 2;
  EXPECT_FALSE(bad.Valid());
  bad = sparse;
  bad.num_inputs = LambScalar::kMaxInputSlots + 1;
  EXPECT_FALSE(bad.Valid());
  bad = sparse;
  bad.num_frame_slots = LambScalar::kMaxFrameSlots + 1;
  EXPECT_FALSE(bad.Valid());
  EXPECT_FALSE((LambScalar{{{kInput, UINT32_MAX}}}).Valid());
  EXPECT_FALSE((LambScalar{{{kFrameSlot, UINT32_MAX}}}).Valid());

  // Duplicate kInput must agree on type and predicate_result (both inline <=64
  // and >64 slot-bound paths).
  for (const uint32_t slot : {uint32_t{1}, uint32_t{100}}) {
    const LambScalar type_mismatch{{{kInput, slot, 0, {}, VT::kInt64},
                                    {kInput, slot, 0, {}, VT::kDouble},
                                    {kBinary, 0, 1, Op::kAdd, VT::kDouble}}};
    EXPECT_FALSE(type_mismatch.Valid()) << slot;

    LambScalar pred_mismatch{
        {{kInput, slot},
         {kInput, slot},
         {kUnary, 0, 0, {}, VT::kInt64, UnaryOperation::kIsNull}}};
    pred_mismatch.code[0].predicate_result = true;
    EXPECT_FALSE(pred_mismatch.Valid()) << slot;

    const LambScalar lit_mismatch{{{kFrameSlot, slot, 0, {}, VT::kInt64},
                                   {kFrameSlot, slot, 0, {}, VT::kDouble},
                                   {kBinary, 0, 1, Op::kAdd, VT::kDouble}}};
    EXPECT_FALSE(lit_mismatch.Valid()) << slot;

    const LambScalar in_vs_lit{{{kInput, 0},
                                {kFrameSlot, slot},
                                {kBinary, 0, 1, Op::kAdd},
                                {kInSet, 2, slot}}};
    EXPECT_FALSE(in_vs_lit.Valid()) << slot;

    const LambScalar ok_dup{
        {{kInput, slot}, {kInput, slot}, {kBinary, 0, 1, Op::kAdd}}};
    EXPECT_TRUE(ok_dup.Valid()) << slot;
  }

  // LinkPassingRows indexes columns[frame][inst.lhs] and omits self-aliases.
  const LambScalar filter{{{kInput, 2},
                           {kInput, 2},
                           {kBinary, 0, 1, Op::kAdd},
                           {kInput, 0},
                           {kBinary, 2, 3, Op::kGreaterThan}}};
  const LambScalar proj{
      {{kInput, 1}, {kInput, 0}, {kBinary, 0, 1, Op::kSubtract}}};
  const LambScalar* projs[] = {&proj};
  const size_t f_cols[] = {10, 99, 20};
  const size_t p_cols[] = {10, 20};
  const std::span<const size_t> cmap[] = {f_cols, p_cols};
  const auto links = filter.LinkPassingRows(projs, cmap);
  ASSERT_TRUE(links);
  ASSERT_EQ(links->sources.size(), 1U);
  EXPECT_EQ(links->sources[0][0], 1U);  // proj slot 1 (col 20) -> filter id 0
  EXPECT_EQ(links->sources[0][1], 4U);  // proj slot 0 (col 10) -> filter id 3
  for (const auto& alias : links->aliases) {
    EXPECT_TRUE(alias.frame != 0 || alias.slot != alias.filter_slot);
  }
  const size_t short_f[] = {10, 20};
  const std::span<const size_t> bad_cmap[] = {short_f, p_cols};
  EXPECT_FALSE(filter.LinkPassingRows(projs, bad_cmap));

  if (!JitInt64Kernels::Available()) return;

  // Execute sparse/duplicate stage and verify Tier D ignores unused slot 1.
  const std::array<int64_t, 3> c0{1, 2, 3};
  const std::array<int64_t, 3> c2{10, 20, 30};
  std::array<int64_t, 3> out{};
  std::array<uint64_t, 1> nulls{};
  const std::array<int64_t, 4> lits{5, 999999, 3, 888888};
  // Unused slot 1 intentionally points at `out` to verify Tier D skips it.
  const LambScalar::Input ins[] = {
      {c0.data(), nullptr}, {out.data(), nullptr}, {c2.data(), nullptr}};
  const uint64_t v_before = jit_detail::TotalJitOverlapViolationsForTest();
  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    const ScopedTier force(tier);
    auto k = JitInt64Kernels::CompileStage(sparse);
    ASSERT_TRUE(k);
    ASSERT_EQ(
        k->RunStage(ins, lits.data(), nullptr, 3, out.data(), nulls.data()),
        3U);
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ((nulls[0] >> i) & 1U, 0U);
      EXPECT_EQ(out[i], c2[i] * 3 + (c0[i] + 5) - c2[i]);
    }
  }
  EXPECT_EQ(jit_detail::TotalJitOverlapViolationsForTest(), v_before);

  // Cache-key isolation on num_inputs and num_frame_slots.
  auto wider_in = sparse;
  wider_in.num_inputs = 4;
  EXPECT_FALSE(JitInt64Kernels::LookupStage(wider_in));
  auto wider_lit = sparse;
  wider_lit.num_frame_slots = 5;
  EXPECT_FALSE(JitInt64Kernels::LookupStage(wider_lit));

  // Packed selection with out-of-order, duplicate, and unused input slot.
  const JitPackedLayout layouts[] = {{8}, {8}};
  const uint8_t map[] = {1, 0,
                         0};  // slot 0 -> col 1, slot 1 unused, slot 2 -> col 0
  auto pk = JitInt64Kernels::CompilePackedSelection(filter, layouts, map);
  ASSERT_TRUE(pk);
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      filter, layouts, std::array<uint8_t, 2>{1, 0}));
  EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
      filter, layouts, std::array<uint8_t, 3>{1, 2, 0}));
  const uint8_t codes0[] = {2, 5, 1};   // 2*c2 = 4, 10, 2
  const uint8_t codes1[] = {4, 9, 10};  // c0   = 4, 9, 10
  const JitPackedInput pins[] = {{codes0, 0, nullptr, 0},
                                 {codes1, 0, nullptr, 0}};
  std::array<uint32_t, 3> kept{};
  ASSERT_EQ(pk->RunPackedSelection(pins, 3, nullptr, kept.data()), 1U);
  EXPECT_EQ(kept[0], 1U);

  // Sparse + duplicate kDec64 decimal_inputs validation and execution.
  const LambScalar dec_dup{{{kInput, 1, 0, {}, VT::kNumeric},
                            {kInput, 1, 0, {}, VT::kNumeric},
                            {kBinary, 0, 1, Op::kEquals, VT::kInt64}}};
  const DI ok_dec[] = {{DecimalLayout::kNone, kUnspecifiedDecimalScale},
                       {DecimalLayout::kDec64, 2}};
  const DI bad_unused_dec[] = {{DecimalLayout::kDec64, 2},
                               {DecimalLayout::kDec64, 2}};
  const std::span<const DI> f_ok[] = {ok_dec};
  const std::span<const DI> f_bad[] = {bad_unused_dec};
  EXPECT_FALSE(JitInt64Kernels::CompileStage(dec_dup, nullptr, f_bad));
  auto dk = JitInt64Kernels::CompileStage(dec_dup, nullptr, f_ok);
  ASSERT_TRUE(dk);
  const int64_t dv = -425;
  const LambScalar::Input dins[] = {{nullptr, nullptr}, {&dv, nullptr}};
  LambStageArena arena;
  int64_t dov{};
  uint64_t don{};
  ASSERT_EQ(dk->RunStage(dins, nullptr, nullptr, 1, &dov, &don, nullptr,
                         nullptr, nullptr, &arena),
            1U);
  EXPECT_EQ(don, 0U);
  EXPECT_EQ(dov, 1);
}

TEST(JitTest, B3ExplicitMaskSsaDominanceAndDagSharing) {
  using enum LambScalar::Kind;
  using Inst = LambScalar::Inst;
  using MaskOp = LambScalar::MaskOp;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using Fn = ScalarFunctionId;

  // 3-level mask tree:
  //   0: in0 (i64)                    m=0
  //   1: is_true(0)                   m=0
  //   2: mask kIsTrue(1)   -> m=3     m=0
  //   3: mask kIsNotTrue(1)-> m=4     m=0
  //   4: in1 (i64)                    m=0
  //   5: mask kIsNull(4)   -> m=6     m=3
  //   6: lit0 (10)                    m=6
  //   7: lit1 (20)                    m=0
  //   8: lit2 (30)                    m=0
  //   9: add(7, 8)                    m=0 (hoistable despite HasShortCircuit)
  //  10: coalesce(4, 6)               m=3
  //  11: lit3 (0)                     m=4
  //  12: div(9, 11) -> f64            m=4 (NOT hoistable: guarded by m=4)
  //  13: select(1, 10, 12) -> f64     m=0
  const LambScalar tree{{{kInput, 0},
                         {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
                         Inst::MakeMask(MaskOp::kIsTrue, 1),
                         Inst::MakeMask(MaskOp::kIsNotTrue, 1),
                         {kInput, 1},
                         Inst::MakeMask(MaskOp::kIsNull, 4),
                         {kFrameSlot, 0},
                         {kFrameSlot, 1},
                         {kFrameSlot, 2},
                         {kBinary, 7, 8, Op::kAdd},
                         {kCoalesce, 4, 6},
                         {kFrameSlot, 3},
                         {kBinary, 9, 11, Op::kDivide, VT::kDouble},
                         {kSelect, 1, 0, {}, VT::kDouble}},
                        {},
                        {0, 0, 0, 0, 0, 3, 6, 0, 0, 0, 3, 4, 4, 0},
                        {10, 12}};
  ASSERT_TRUE(tree.Valid());
  EXPECT_TRUE(tree.HasShortCircuit());
  const auto meta = tree.Analyze();
  ASSERT_EQ(meta.size(), tree.code.size());
  EXPECT_TRUE(LambScalar::MaskDominates(meta, 0, 6));
  EXPECT_TRUE(LambScalar::MaskDominates(meta, 3, 6));
  EXPECT_TRUE(LambScalar::MaskDominates(meta, 6, 6));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 6, 3));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 3, 4));
  EXPECT_FALSE(LambScalar::MaskDominates(meta, 4, 6));
  // Root-mask lit1 + lit2 is hoisted; m=4-guarded div(9, 11) is not.
  const auto inv = tree.InvariantMask();
  ASSERT_GE(inv.size(), 10U);
  EXPECT_EQ(inv[7], 1U);
  EXPECT_EQ(inv[8], 1U);
  EXPECT_EQ(inv[9], 1U);
  EXPECT_EQ(inv[6], 0U);
  if (inv.size() > 12) EXPECT_EQ(inv[12], 0U);

  // Dominance & structural rejections.
  {
    auto bad = tree;
    bad.extra_operands = {12, 10};  // then-def used in else and vice versa
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.masks[10] = 6;  // kIsNull-masked def used directly in kSelect then
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.masks.pop_back();  // masks.size() != code.size()
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.masks[4] = 6;  // forward mask_id
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.masks.back() = 3;  // root with non-root mask
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.code[2].lhs = 0;  // non-predicate operand to kIsTrue
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.code[2].op = static_cast<Op>(LambScalar::kMaskOpCount);
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = tree;
    bad.code.back().rhs = 1;  // extra_operands OOB for kSelect
    EXPECT_FALSE(bad.Valid());
  }
  {
    // kMask used as value operand or as root.
    const LambScalar mask_root{{{kInput, 0}, Inst::MakeMask(MaskOp::kOnOk, 0)}};
    EXPECT_FALSE(mask_root.Valid());
    const LambScalar mask_val{{{kInput, 0},
                               Inst::MakeMask(MaskOp::kOnOk, 0),
                               {kUnary, 1, 0, {}, VT::kInt64, UO::kIsNull}}};
    EXPECT_FALSE(mask_val.Valid());
    const LambScalar non_pred_and{
        {{kInput, 0},
         Inst::MakeMask(MaskOp::kAndRight, 0),
         {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}};
    EXPECT_FALSE(non_pred_and.Valid());
  }
  {
    // Ternary kCallBuiltin with reversed operand order (arg2 < arg1 < arg0),
    // OOB extra_operands, and invalid kOnOk referencing a non-earlier arg.
    const LambScalar rev_substr{
        {{kFrameSlot, 0},
         {kFrameSlot, 1},
         {kInput, 0, 0, {}, VT::kVarChar},
         {kCallBuiltin, 2, 0, {}, VT::kVarChar, {}, Fn::kSubstr, 3}},
        {},
        {},
        {1, 0}};
    EXPECT_TRUE(rev_substr.Valid());
    auto oob = rev_substr;
    oob.code.back().rhs = 1;
    EXPECT_FALSE(oob.Valid());

    const LambScalar bad_on_ok{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kInput, 1},
         {kInput, 2},
         Inst::MakeMask(MaskOp::kOnOk, 2),
         {kBinary, 1, 1, Op::kAdd},
         {kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, Fn::kSubstr, 3}},
        {},
        {0, 0, 0, 0, 4, 0},
        {4, 2}};  // arg1 guarded by kOnOk(arg2) instead of arg0
    EXPECT_FALSE(bad_on_ok.Valid());
  }
  {
    // Shared slice literal consumed by both kByteLength and kSelect must set
    // NeedsSliceDesc() == true.
    const LambScalar shared_lit{
        {{kFrameSlot, 0, 0, {}, VT::kVarChar},
         {kInput, 0},
         {kUnary, 1, 0, {}, VT::kInt64, UO::kIsTrue},
         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1},
         {kNull, 0, 0, {}, VT::kVarChar},
         {kSelect, 2, 0, {}, VT::kVarChar}},
        {3, 5},
        {},
        {0, 4}};
    ASSERT_TRUE(shared_lit.Valid());
    EXPECT_TRUE(shared_lit.MaterializeLiteral(0));
    EXPECT_TRUE(shared_lit.Analyze()[0].NeedsSliceDesc());
  }

  // Shared probe across OR (replaces kInProbe) and multi-root DAG containing
  // kSelect / kCoalesce / kIfError / kAnd.
  const LambScalar shared_or{
      {{kInput, 0},
       {kFrameSlot, 0},
       {kBinary, 0, 1, Op::kAdd},     // 2: shared probe x + 1
       {kFrameSlot, 1},               // 3: 5
       {kBinary, 2, 3, Op::kEquals},  // 4: probe == 5
       Inst::MakeMask(MaskOp::kOrRight, 4),
       {kFrameSlot, 2},               // 6: 9
       {kBinary, 2, 6, Op::kEquals},  // 7: probe == 9 (reuses 2!)
       {kBinary, 4, 7, Op::kOr}},
      {},
      {0, 0, 0, 0, 0, 0, 6, 6, 0}};
  ASSERT_TRUE(shared_or.Valid());

  const LambScalar multi_sc{
      {{kInput, 0},                                  // 0: x
       {kInput, 1},                                  // 1: y (nullable)
       {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},  // 2: p
       {kFrameSlot, 0},                              // 3: 100
       {kSelect, 2, 0},    // 4: p ? 100 : 100 (shared arm)
       {kCoalesce, 1, 3},  // 5: coalesce(y, 100)
       {kBinary, 3, 0, Op::kDivide, VT::kDouble},  // 6: 100 / x
       {kIfError, 6, 3, {}, VT::kDouble},          // 7: iferror(100/x, 100)
       {kUnary, 1, 0, {}, VT::kInt64, UO::kIsNotNull},
       {kBinary, 2, 8, Op::kAnd}},  // 9: p AND y IS NOT NULL
      {4, 5, 7, 9},
      {},
      {3, 3}};
  ASSERT_TRUE(multi_sc.Valid());

  if (!JitInt64Kernels::Available()) return;

  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);

    // 3-level tree execution (row 0: cond=1, y=NULL -> 10.0; row 1: cond=1,
    // y=7 -> 7.0; row 2: cond=0 -> 50/0 error).
    {
      auto tk = JitInt64Kernels::CompileStage(tree);
      ASSERT_TRUE(tk);
      const int64_t c[] = {1, 1, 0};
      const int64_t y[] = {0, 7, 0};
      const uint64_t yn = 1ULL;
      const LambScalar::Input ins[] = {{c, nullptr}, {y, &yn}};
      const int64_t lits[] = {10, 20, 30, 0};
      int64_t out[3]{};
      uint64_t nulls[1]{};
      ASSERT_EQ(tk->RunStage(ins, lits, nullptr, 2, out, nulls), 2U);
      EXPECT_EQ(std::bit_cast<double>(out[0]), 10.0);
      EXPECT_EQ(std::bit_cast<double>(out[1]), 7.0);
      EXPECT_EQ(nulls[0] & 0b0011U, 0U);
      const uint32_t r2 = 2;
      EXPECT_EQ(tk->RunStage(ins, lits, &r2, 1, out, nulls), UINT64_MAX);
    }

    // Shared probe across OR.
    {
      auto ok = JitInt64Kernels::CompileStage(shared_or);
      ASSERT_TRUE(ok);
      const int64_t xs[] = {4, 8, 3};
      const LambScalar::Input in{xs, nullptr};
      const int64_t lits[] = {1, 5, 9};
      int64_t out[3]{};
      uint64_t nulls[1]{};
      ASSERT_EQ(ok->RunStage(&in, lits, nullptr, 3, out, nulls), 3U);
      EXPECT_EQ(out[0], 1);
      EXPECT_EQ(out[1], 1);
      EXPECT_EQ(out[2], 0);
    }

    // Reversed-operand ternary SUBSTR("abcdef", 2, 3) == "bcd".
    {
      const LambScalar rev_substr{
          {{kFrameSlot, 0},
           {kFrameSlot, 1},
           {kInput, 0, 0, {}, VT::kVarChar},
           {kCallBuiltin, 2, 0, {}, VT::kVarChar, {}, Fn::kSubstr, 3}},
          {},
          {},
          {1, 0}};
      auto sk = JitInt64Kernels::CompileStage(rev_substr);
      ASSERT_TRUE(sk);
      const StringSlice s = StringSlice::MakeInline("abcdef");
      const LambScalar::Input in{&s, nullptr};
      const int64_t lits[] = {3, 2};  // len=3 (id 0), pos=2 (id 1)
      LambStageArena arena;
      int64_t out{};
      uint64_t null_out{};
      ASSERT_EQ(sk->RunStage(&in, lits, nullptr, 1, &out, &null_out, nullptr,
                             nullptr, nullptr, &arena),
                1U);
      EXPECT_EQ(null_out, 0U);
      EXPECT_EQ(std::bit_cast<const StringSlice*>(out)->View(), "bcd");
    }

    // Multi-root short-circuit DAG.
    {
      auto mk = JitInt64Kernels::CompileStage(multi_sc);
      ASSERT_TRUE(mk);
      const int64_t xs[] = {0, 1};
      const int64_t ys[] = {0, 42};
      const uint64_t yn = 1ULL;
      const LambScalar::Input ins[] = {{xs, nullptr}, {ys, &yn}};
      const int64_t lit = 100;
      int64_t ov[4][2]{};
      uint64_t on[4][1]{};
      const LambScalar::Output outs[] = {{ins, &lit, ov[0], on[0]},
                                         {ins, &lit, ov[1], on[1]},
                                         {ins, &lit, ov[2], on[2]},
                                         {ins, &lit, ov[3], on[3]}};
      ASSERT_EQ(mk->RunStage(outs, nullptr, 2), 2U);
      EXPECT_EQ(ov[0][0], 100);
      EXPECT_EQ(ov[1][0], 100);
      EXPECT_EQ(ov[1][1], 42);
      EXPECT_EQ(std::bit_cast<double>(ov[2][0]), 100.0);
      EXPECT_EQ(std::bit_cast<double>(ov[2][1]), 100.0);
      EXPECT_EQ(ov[3][0], 0);
      EXPECT_EQ(ov[3][1], 1);
    }

    // 1-byte arena grant proves kMask-guarded UPPER(s) is NOT invoked when its
    // mask is inactive across all 7 MaskOps (and OOMs when active).
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1));
    const StringSlice s = StringSlice::MakeInline("hello");
    auto check_guarded = [&](const LambScalar& prog,
                             const LambScalar::Input* ins, const int64_t* lits,
                             bool expect_ok) {
      ASSERT_TRUE(prog.Valid());
      auto k = JitInt64Kernels::CompileStage(prog);
      ASSERT_TRUE(k);
      LambStageArena arena(&grant);
      int64_t out{};
      uint64_t null_out{};
      const uint64_t rc = k->RunStage(ins, lits, nullptr, 1, &out, &null_out,
                                      nullptr, nullptr, nullptr, &arena);
      if (expect_ok) {
        EXPECT_EQ(rc, 1U);
        EXPECT_SUCCESS(arena.GetStatus());
        EXPECT_EQ(grant.UsedBytes(), 0U);
      } else {
        EXPECT_EQ(rc, UINT64_MAX);
        EXPECT_EQ(arena.GetStatus().GetCode(),
                  StatusCode::kMemoryLimitExceeded);
      }
      arena.Reset();
    };
    const int64_t zero = 0, one = 1;
    const uint64_t bit0 = 1ULL;
    // kIsTrue / kIsNotTrue
    for (bool is_true_arm : {true, false}) {
      const auto mop = is_true_arm ? MaskOp::kIsTrue : MaskOp::kIsNotTrue;
      const LambScalar p{
          {{kInput, 0},
           {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
           {kInput, 1, 0, {}, VT::kVarChar},
           Inst::MakeMask(mop, 1),
           {kCallBuiltin, 2, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kCallBuiltin, 4, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1},
           {kFrameSlot, 0},
           {kSelect, 1, 0}},
          {},
          {0, 0, 0, 0, 4, 4, 0, 0},
          is_true_arm ? std::vector<uint32_t>{5, 6}
                      : std::vector<uint32_t>{6, 5}};
      const int64_t skip_flag = is_true_arm ? 0 : 1;
      const int64_t run_flag = is_true_arm ? 1 : 0;
      const LambScalar::Input skip_in[] = {{&skip_flag, nullptr},
                                           {&s, nullptr}};
      const LambScalar::Input run_in[] = {{&run_flag, nullptr}, {&s, nullptr}};
      check_guarded(p, skip_in, &zero, true);
      check_guarded(p, run_in, &zero, false);
    }
    // kIsNull (COALESCE)
    {
      const LambScalar p{
          {{kInput, 0},
           {kInput, 1, 0, {}, VT::kVarChar},
           Inst::MakeMask(MaskOp::kIsNull, 0),
           {kCallBuiltin, 1, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kCallBuiltin, 3, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1},
           {kCoalesce, 0, 4}},
          {},
          {0, 0, 0, 3, 3, 0}};
      const LambScalar::Input skip_in[] = {{&one, nullptr}, {&s, nullptr}};
      const LambScalar::Input run_in[] = {{&one, &bit0}, {&s, nullptr}};
      check_guarded(p, skip_in, nullptr, true);
      check_guarded(p, run_in, nullptr, false);
    }
    // kAndRight / kOrRight
    for (auto bop : {Op::kAnd, Op::kOr}) {
      const auto mop = bop == Op::kAnd ? MaskOp::kAndRight : MaskOp::kOrRight;
      const LambScalar p{
          {{kInput, 0},
           {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
           {kInput, 1, 0, {}, VT::kVarChar},
           Inst::MakeMask(mop, 1),
           {kCallBuiltin, 2, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kUnary, 4, 0, {}, VT::kInt64, UO::kIsNotNull},
           {kBinary, 1, 5, bop}},
          {},
          {0, 0, 0, 0, 4, 4, 0}};
      const int64_t skip_flag = bop == Op::kAnd ? 0 : 1;
      const int64_t run_flag = bop == Op::kAnd ? 1 : 0;
      const LambScalar::Input skip_in[] = {{&skip_flag, nullptr},
                                           {&s, nullptr}};
      const LambScalar::Input run_in[] = {{&run_flag, nullptr}, {&s, nullptr}};
      check_guarded(p, skip_in, nullptr, true);
      check_guarded(p, run_in, nullptr, false);
    }
    // kOnError (IFERROR)
    {
      const LambScalar p{
          {{kFrameSlot, 0},
           {kInput, 0},
           {kBinary, 0, 1, Op::kDivide, VT::kDouble},
           {kInput, 1, 0, {}, VT::kVarChar},
           Inst::MakeMask(MaskOp::kOnError, 2),
           {kCallBuiltin, 3, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kCallBuiltin, 5, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1},
           {kIfError, 2, 6, {}, VT::kDouble}},
          {},
          {0, 0, 0, 0, 0, 5, 5, 0}};
      const LambScalar::Input skip_in[] = {{&one, nullptr}, {&s, nullptr}};
      const LambScalar::Input run_in[] = {{&zero, nullptr}, {&s, nullptr}};
      check_guarded(p, skip_in, &one, true);
      check_guarded(p, run_in, &one, false);
    }
    // kOnOk (strict RHS inside ISERROR: failing LHS skips UPPER on RHS)
    {
      const LambScalar p{
          {{kFrameSlot, 0},
           {kInput, 0},
           {kBinary, 0, 1, Op::kDivide, VT::kDouble},
           {kInput, 1, 0, {}, VT::kVarChar},
           Inst::MakeMask(MaskOp::kOnOk, 2),
           {kCallBuiltin, 3, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kCallBuiltin, 5, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1},
           {kBinary, 2, 6, Op::kAdd, VT::kDouble},
           {kIsError, 7}},
          {},
          {0, 0, 0, 0, 0, 5, 5, 0, 0}};
      const LambScalar::Input skip_in[] = {{&zero, nullptr}, {&s, nullptr}};
      const LambScalar::Input run_in[] = {{&one, nullptr}, {&s, nullptr}};
      check_guarded(p, skip_in, &one, true);
      check_guarded(p, run_in, &one, false);
    }
    // Multi-root {10 / 0, BYTE_LENGTH(UPPER(s))} must NOT shadow the earlier
    // uncaught SQL error with an arena OOM.
    {
      const LambScalar p{
          {{kFrameSlot, 0},
           {kInput, 0},
           {kBinary, 0, 1, Op::kDivide, VT::kDouble},
           {kInput, 1, 0, {}, VT::kVarChar},
           {kCallBuiltin, 3, 0, {}, VT::kVarChar, {}, Fn::kUpper, 1},
           {kCallBuiltin, 4, 0, {}, VT::kInt64, {}, Fn::kByteLength, 1}},
          {2, 5}};
      ASSERT_TRUE(p.Valid());
      auto k = JitInt64Kernels::CompileStage(p);
      ASSERT_TRUE(k);
      LambStageArena arena(&grant);
      const LambScalar::Input ins[] = {{&zero, nullptr}, {&s, nullptr}};
      const int64_t ten = 10;
      int64_t ov[2]{};
      uint64_t on[2]{};
      const LambScalar::Output outs[] = {{ins, &ten, &ov[0], &on[0]},
                                         {ins, &ten, &ov[1], &on[1]}};
      EXPECT_EQ(
          k->RunStage(outs, nullptr, 1, nullptr, nullptr, nullptr, &arena),
          UINT64_MAX);
      EXPECT_SUCCESS(arena.GetStatus());
      EXPECT_EQ(grant.UsedBytes(), 0U);
      arena.Reset();
    }
  }
}

TEST(JitTest, B3ImmAndFrameSlotEqGroup) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  auto pack_imm_bytes = [](std::string_view text) {
    std::vector<int64_t> words((text.size() + 7U) / 8U, 0);
    if (!text.empty()) std::memcpy(words.data(), text.data(), text.size());
    return words;
  };

  // Validation: kImm bounds, non-slice rhs, numeric scale, and kInSet probe.
  EXPECT_FALSE((LambScalar{{{kImm, 0}}}).Valid());
  EXPECT_FALSE((LambScalar{{{kImm, 0, 1}}, {}, {}, {}, {42}}).Valid());
  EXPECT_FALSE((LambScalar{{{kImm, 1}}, {}, {}, {}, {42}}).Valid());
  EXPECT_TRUE((LambScalar{{{kImm, 0, 0, {}, VT::kVarChar}}}).Valid());
  EXPECT_FALSE(
      (LambScalar{{{kImm, 0, 9, {}, VT::kVarChar}}, {}, {}, {}, {0}}).Valid());
  EXPECT_FALSE(
      (LambScalar{{{kImm, 0, 0, {}, VT::kNumeric}}, {}, {}, {}, {0, 1}})
          .Valid());
  EXPECT_FALSE(
      (LambScalar{{{kImm, 0, 0, {}, VT::kNumeric}}, {}, {}, {}, {0, 1, -1}})
          .Valid());
  EXPECT_FALSE((LambScalar{{{kImm, 0, 0, {}, VT::kNumeric}},
                           {},
                           {},
                           {},
                           {0, 1, Numeric128::kMaxScale + 1}})
                   .Valid());
  EXPECT_FALSE(
      (LambScalar{{{kImm, 0}, {kInSet, 0, 0}}, {}, {}, {}, {7}}).Valid());

  // kFrameSlot eq_group (rhs) must be < num_frame_slots.
  EXPECT_FALSE((LambScalar{{{kFrameSlot, 0, 1}}}).Valid());
  const LambScalar eq_shared{
      {{kFrameSlot, 0, 0}, {kFrameSlot, 1, 0}, {kBinary, 0, 1, Op::kAdd}}};
  const LambScalar eq_split{
      {{kFrameSlot, 0, 0}, {kFrameSlot, 1, 1}, {kBinary, 0, 1, Op::kAdd}}};
  ASSERT_TRUE(eq_shared.Valid());
  ASSERT_TRUE(eq_split.Valid());

  // kImm is static (no query binding) and links across filter -> projection
  // when exact bits match (distinguishing +0.0 from -0.0).
  const auto pos_zero = std::bit_cast<int64_t>(0.0);
  const auto neg_zero = std::bit_cast<int64_t>(-0.0);
  const LambScalar imm_filter{{{kInput, 0, 0, {}, VT::kDouble},
                               {kImm, 0, 0, {}, VT::kDouble},
                               {kBinary, 0, 1, Op::kNotEquals}},
                              {},
                              {},
                              {},
                              {pos_zero}};
  ASSERT_TRUE(imm_filter.Valid());
  EXPECT_EQ(imm_filter.code[1].Binding(), LambScalar::BindingScope::kStatic);
  EXPECT_FALSE(imm_filter.RequiredBindings().query);
  EXPECT_EQ(imm_filter.Analyze()[1].value_scope, FreqScopeTag::kStatic);

  const LambScalar imm_proj_same{{{kInput, 0, 0, {}, VT::kDouble},
                                  {kImm, 0, 0, {}, VT::kDouble},
                                  {kBinary, 0, 1, Op::kNotEquals}},
                                 {},
                                 {},
                                 {},
                                 {pos_zero}};
  const LambScalar imm_proj_neg{{{kInput, 0, 0, {}, VT::kDouble},
                                 {kImm, 0, 0, {}, VT::kDouble},
                                 {kBinary, 0, 1, Op::kNotEquals}},
                                {},
                                {},
                                {},
                                {neg_zero}};
  const LambScalar* projs[] = {&imm_proj_same, &imm_proj_neg};
  const size_t col0[] = {0};
  const std::span<const size_t> cmap[] = {col0, col0, col0};
  const auto links = imm_filter.LinkPassingRows(projs, cmap);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0][1], 2U);
  EXPECT_EQ(links->sources[0][2], 3U);
  EXPECT_EQ(links->sources[1][1], 0U);
  EXPECT_EQ(links->sources[1][2], 0U);

  if (!JitInt64Kernels::Available()) return;

  // Cache-key isolation on imm_words (incl. +0.0 vs -0.0) and eq_group.
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  ASSERT_TRUE(JitInt64Kernels::CompileStage(imm_proj_same));
  EXPECT_TRUE(JitInt64Kernels::LookupStage(imm_proj_same));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(imm_proj_neg));
  ASSERT_TRUE(JitInt64Kernels::CompileStage(eq_shared));
  EXPECT_TRUE(JitInt64Kernels::LookupStage(eq_shared));
  EXPECT_FALSE(JitInt64Kernels::LookupStage(eq_split));

  // Execute kImm across fixed-width, kNumeric, and slice (empty/short/long)
  // with literals == nullptr on Tiers A/B/D.
  const int64_t nan_bits = std::bit_cast<int64_t>(uint64_t{0x7ff8000000001234});
  const int64_t time_ns = 3'661'000'000'000LL;
  const LambScalar imm_fixed{{{kInput, 0},
                              {kImm, 0},
                              {kBinary, 0, 1, Op::kNotEquals},
                              {kImm, 1, 0, {}, VT::kDouble},
                              {kImm, 2, 0, {}, VT::kDate},
                              {kImm, 3, 0, {}, VT::kTime}},
                             {2, 3, 4, 5},
                             {},
                             {},
                             {0, nan_bits, 19723, time_ns}};
  ASSERT_TRUE(imm_fixed.Valid());

  const int64_t dec_hi = -1;
  const uint64_t dec_lo = UINT64_MAX - 424ULL;
  const uint8_t dec_scale = 2;
  const Numeric128 dec_val = Numeric128::FromRaw(dec_hi, dec_lo, dec_scale);
  const LambScalar imm_num{{{kImm, 0, 0, {}, VT::kNumeric}},
                           {},
                           {},
                           {},
                           {dec_hi, std::bit_cast<int64_t>(dec_lo), dec_scale}};
  ASSERT_TRUE(imm_num.Valid());

  const std::string long_text = "immediate_slice_longer_than_12_bytes";
  const auto long_words = pack_imm_bytes(long_text);
  const LambScalar imm_str_out{
      {{kImm, 0, static_cast<uint32_t>(long_text.size()), {}, VT::kVarChar}},
      {},
      {},
      {},
      long_words};
  const LambScalar imm_str_cmp{
      {{kInput, 0, 0, {}, VT::kVarChar},
       {kImm, 0, static_cast<uint32_t>(long_text.size()), {}, VT::kVarChar},
       {kBinary, 0, 1, Op::kEquals}},
      {},
      {},
      {},
      long_words};
  const LambScalar imm_empty_cmp{{{kInput, 0, 0, {}, VT::kBytes},
                                  {kImm, 0, 0, {}, VT::kBytes},
                                  {kBinary, 0, 1, Op::kEquals}}};
  ASSERT_TRUE(imm_str_out.Valid());
  ASSERT_TRUE(imm_str_cmp.Valid());
  ASSERT_TRUE(imm_empty_cmp.Valid());

  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);

    auto kf = JitInt64Kernels::CompileStage(imm_fixed);
    ASSERT_TRUE(kf);
    const int64_t xs[] = {0, 5};
    const LambScalar::Input xin{xs, nullptr};
    int64_t ov[4][2]{};
    uint64_t on[4][1]{};
    const LambScalar::Output outs[] = {{&xin, nullptr, ov[0], on[0]},
                                       {nullptr, nullptr, ov[1], on[1]},
                                       {nullptr, nullptr, ov[2], on[2]},
                                       {nullptr, nullptr, ov[3], on[3]}};
    ASSERT_EQ(kf->RunStage(outs, nullptr, 2), 2U);
    EXPECT_EQ(ov[0][0], 0);
    EXPECT_EQ(ov[0][1], 1);
    EXPECT_EQ(ov[1][0], nan_bits);
    EXPECT_EQ(ov[2][0], 19723);
    EXPECT_EQ(ov[3][0], time_ns);

    auto kn = JitInt64Kernels::CompileStage(imm_num);
    ASSERT_TRUE(kn);
    LambStageArena arena;
    int64_t nv{};
    uint64_t nn{};
    ASSERT_EQ(kn->RunStage(nullptr, nullptr, nullptr, 1, &nv, &nn, nullptr,
                           nullptr, nullptr, &arena),
              1U);
    EXPECT_EQ(nn, 0U);
    EXPECT_EQ(*std::bit_cast<const Numeric128*>(nv), dec_val);
    arena.Reset();

    auto ks = JitInt64Kernels::CompileStage(imm_str_out);
    ASSERT_TRUE(ks);
    int64_t sv{};
    uint64_t sn{};
    ASSERT_EQ(ks->RunStage(nullptr, nullptr, nullptr, 1, &sv, &sn, nullptr,
                           nullptr, nullptr, &arena),
              1U);
    EXPECT_EQ(sn, 0U);
    EXPECT_EQ(std::bit_cast<const StringSlice*>(sv)->View(), long_text);

    auto kc = JitInt64Kernels::CompileStage(imm_str_cmp);
    auto ke = JitInt64Kernels::CompileStage(imm_empty_cmp);
    ASSERT_TRUE(kc && ke);
    const StringSlice slices[] = {
        StringSlice::MakePointer(long_text.data(),
                                 static_cast<uint32_t>(long_text.size())),
        StringSlice::MakeInline("")};
    const LambScalar::Input sin{slices, nullptr};
    int64_t cv[2]{};
    uint64_t cn[1]{};
    ASSERT_EQ(kc->RunStage(&sin, nullptr, nullptr, 2, cv, cn), 2U);
    EXPECT_EQ(cv[0], 1);
    EXPECT_EQ(cv[1], 0);
    ASSERT_EQ(ke->RunStage(&sin, nullptr, nullptr, 2, cv, cn), 2U);
    EXPECT_EQ(cv[0], 0);
    EXPECT_EQ(cv[1], 1);
  }

  // IR check: a shared-literal `1 - x` DAG emits a single ssub per loop (2
  // total across dense + selected loops) and zero inttoptr.
  {
    IrDumpCapture dump;
    const LambScalar cse_sub{{{kFrameSlot, 0, 0},
                              {kInput, 0},
                              {kBinary, 0, 1, Op::kSubtract},
                              {kInput, 1},
                              {kBinary, 2, 3, Op::kMultiply}},
                             {2, 4}};
    ASSERT_TRUE(JitInt64Kernels::CompileStage(cse_sub));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "cse_sub.pre");
    size_t count = 0;
    for (size_t pos = 0;
         (pos = pres[0].find("call { i64, i1 } @llvm.ssub.with.overflow.i64",
                             pos)) != std::string::npos;
         ++pos) {
      ++count;
    }
    EXPECT_EQ(count, 3U);  // 1 in hot + 1 in warm + 1 in selected (L4 2+1)
  }
}

TEST(JitTest, B3DerivedFrameLikeInSetSliceHeaderAndDeferredErrors) {
  using enum LambScalar::Kind;
  using Inst = LambScalar::Inst;
  using DK = LambScalar::DerivedKind;
  using MaskOp = LambScalar::MaskOp;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  // Validation: kInSet requires matching kInSetDesc; bad domain/kind/mask/
  // conflicting derived slot/root/value-use/unused multi-root are rejected.
  EXPECT_FALSE((LambScalar{{{kInput, 0}, {kInSet, 0, 0}}}).Valid());
  EXPECT_FALSE((LambScalar{{{kInput, 0},
                            Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kDate),
                            {kInSet, 0, 0}}})
                   .Valid());
  EXPECT_FALSE((LambScalar{{{kInput, 0, 0, {}, VT::kBytes},
                            {kFrameSlot, 0, 0, {}, VT::kBytes},
                            Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kBytes),
                            {kBinary, 0, 1, Op::kEquals}}})
                   .Valid());
  EXPECT_FALSE(
      (LambScalar{{{kInput, 0},
                   Inst::MakeDerived(DK::kSliceHeader8, 0, 0, VT::kInt64),
                   {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}})
          .Valid());
  EXPECT_FALSE(
      (LambScalar{{Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64)}})
          .Valid());
  EXPECT_FALSE((LambScalar{{Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
                            {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}})
                   .Valid());
  {
    // Conflicting descriptors sharing derived_slot 0.
    const LambScalar conflict{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
         Inst::MakeDerived(DK::kSliceHeader8, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, Op::kLike}}};
    EXPECT_FALSE(conflict.Valid());
  }
  {
    // Non-root mask on kDerivedFrame is rejected.
    const LambScalar masked_d{
        {{kInput, 0},
         {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
         Inst::MakeMask(MaskOp::kIsTrue, 1),
         Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
         {kInSet, 0, 0}},
        {},
        {0, 0, 0, 3, 0}};
    EXPECT_FALSE(masked_d.Valid());
  }
  {
    // Unused kDerivedFrame in a multi-root DAG is rejected.
    const LambScalar dead_d{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, Op::kEquals},
         {kBinary, 0, 1, Op::kNotEquals}},
        {3, 4}};
    EXPECT_FALSE(dead_d.Valid());
  }

  auto make_derived_text_frame = [](std::string_view text,
                                    uint32_t num_derived = 1) {
    const size_t header =
        1U + static_cast<size_t>(num_derived) * LambScalar::kDerivedSlotWords;
    const size_t body_words = 1U + (text.size() + 7U) / 8U;
    std::vector<int64_t> frame(header + body_words, 0);
    frame[0] = static_cast<int64_t>(header);
    frame[header] = static_cast<int64_t>(text.size());
    if (!text.empty())
      std::memcpy(frame.data() + header + 1, text.data(), text.size());
    return frame;
  };

  // PopulateLambDerivedFrame bounds checks + deferred err_tag encoding.
  const LambScalar like_prog{
      {{kInput, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       {kBinary, 0, 1, Op::kLike}}};
  ASSERT_TRUE(like_prog.Valid());
  EXPECT_EQ(like_prog.FrameHeaderWords(), 3U);
  EXPECT_TRUE(like_prog.Analyze()[2].IsLive());
  {
    std::array<int64_t, 2> too_short{};
    EXPECT_FALSE(PopulateLambDerivedFrame(like_prog, too_short));
    auto bad_off = make_derived_text_frame("abc%");
    bad_off[0] = 999;
    EXPECT_FALSE(PopulateLambDerivedFrame(like_prog, bad_off));
    auto pfx = make_derived_text_frame("abc%");
    ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, pfx));
    EXPECT_EQ(pfx[1], 3);
    EXPECT_EQ(pfx[2], LambScalar::kDerivedErrOk);
    auto bad_pat = make_derived_text_frame("abc\\");
    ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, bad_pat));
    EXPECT_EQ(std::bit_cast<uint64_t>(bad_pat[1]), UINT64_MAX);
    EXPECT_EQ(bad_pat[2], LambScalar::kDerivedErrSql);
  }

  // Guarded LIKE 'abc\' under kAndRight and ISERROR(col LIKE 'abc\').
  const LambScalar guarded_like{
      {{kInput, 0},
       {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
       {kInput, 1, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       Inst::MakeMask(MaskOp::kAndRight, 1),
       {kBinary, 2, 3, Op::kLike},
       {kBinary, 1, 6, Op::kAnd}},
      {},
      {0, 0, 0, 0, 0, 0, 6, 0}};
  const LambScalar like_iserr{
      {{kInput, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       {kBinary, 0, 1, Op::kLike},
       {kIsError, 3}}};
  ASSERT_TRUE(guarded_like.Valid());
  ASSERT_TRUE(like_iserr.Valid());

  // Guarded kInSet under kOrRight + ISERROR(x IN (...)) proving deferred
  // kDerivedErrReplay is NOT swallowed by ISERROR.
  const LambScalar guarded_in{
      {{kInput, 0},
       {kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
       {kInput, 1},
       Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
       Inst::MakeMask(MaskOp::kOrRight, 1),
       {kInSet, 2, 0},
       {kBinary, 1, 5, Op::kOr}},
      {},
      {0, 0, 0, 0, 0, 5, 0}};
  const LambScalar in_iserr{
      {{kInput, 0},
       Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
       {kInSet, 0, 0},
       {kIsError, 2}}};
  ASSERT_TRUE(guarded_in.Valid());
  ASSERT_TRUE(in_iserr.Valid());
  EXPECT_FALSE(in_iserr.CanSinkErrors());

  // kSliceHeader8 for col == lit and col < lit.
  const LambScalar slice_eq{
      {{kInput, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kSliceHeader8, 0, 0, VT::kVarChar),
       {kBinary, 0, 1, Op::kEquals}}};
  const LambScalar slice_lt{
      {{kInput, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kSliceHeader8, 0, 0, VT::kVarChar),
       {kBinary, 0, 1, Op::kLessThan}}};
  ASSERT_TRUE(slice_eq.Valid());
  ASSERT_TRUE(slice_lt.Valid());

  if (!JitInt64Kernels::Available()) return;

  // IR check: kSliceHeader8 routes col == lit and col < lit through
  // EmitStringSliceComparison with 0 inttoptr and 0 BindLike/BindIn.
  {
    IrDumpCapture dump;
    ASSERT_TRUE(JitInt64Kernels::CompileStage(slice_eq));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(slice_lt));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 2U);
    bool saw_eq_head = false;
    bool saw_ord_pfx = false;
    for (const auto& ir : pres) {
      ExpectCommonIrInvariants(ir, "slice_hdr.pre");
      if (ir.find("slice.eq.head") != std::string::npos) saw_eq_head = true;
      if (ir.find("slice.ord.pfx") != std::string::npos) saw_ord_pfx = true;
    }
    EXPECT_TRUE(saw_eq_head);
    EXPECT_TRUE(saw_ord_pfx);
  }

  // Cache-key isolation on num_derived.
  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    ASSERT_TRUE(JitInt64Kernels::CompileStage(slice_eq));
    auto wider = slice_eq;
    wider.num_derived = 2;
    EXPECT_FALSE(JitInt64Kernels::LookupStage(wider));
  }

  auto in_expr = std::make_shared<InExpression>(
      ColumnValueExp("x"),
      std::vector<Expression>{ConstantValueExp(Value(int64_t{10})),
                              ConstantValueExp(Value(int64_t{20})),
                              ConstantValueExp(Value(int64_t{30})),
                              ConstantValueExp(Value(int64_t{40})),
                              ConstantValueExp(Value(int64_t{50}))});
  const std::string long_lit = "prefix_shared_long_literal_value_42";
  const std::string long_lt = "prefix_shared_long_literal_value_41";
  const std::string long_gt = "prefix_shared_long_literal_value_43";
  // Populate then COPY into a separate buffer and poison the original to prove
  // >12B kSliceHeader8 is strictly copy-relocatable.
  std::vector<int64_t> relocated_long;
  {
    auto orig = make_derived_text_frame(long_lit);
    ASSERT_TRUE(PopulateLambDerivedFrame(slice_eq, orig));
    relocated_long = orig;
    std::fill(orig.begin(), orig.end(), 0);
  }
  auto short_frame = make_derived_text_frame("alpha");
  ASSERT_TRUE(PopulateLambDerivedFrame(slice_eq, short_frame));
  auto bad_like_frame = make_derived_text_frame("abc\\");
  ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, bad_like_frame));
  auto pfx_like_frame = make_derived_text_frame("ab%");
  ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, pfx_like_frame));
  auto exact_like_frame = make_derived_text_frame("abcdef");
  ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, exact_like_frame));

  std::array<int64_t, 3> bad_in_frame{0, 0, 0};  // nullptr InExpression*
  ASSERT_TRUE(PopulateLambDerivedFrame(guarded_in, bad_in_frame));
  EXPECT_EQ(bad_in_frame[2], LambScalar::kDerivedErrReplay);

  std::array<int64_t, 3> ok_in_frame{std::bit_cast<int64_t>(in_expr.get()), 0,
                                     0};
  ASSERT_TRUE(PopulateLambDerivedFrame(guarded_in, ok_in_frame));
  if (!InExpression::FastInDisabled()) {
    EXPECT_EQ(ok_in_frame[2], LambScalar::kDerivedErrOk);
  }

  for (const auto tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    SCOPED_TRACE(static_cast<int>(tier));
    const ScopedTier force(tier);

    // LIKE: exact, prefix, empty batch, NULL lane, unselected branch, active
    // error, and ISERROR catch.
    auto kl = JitInt64Kernels::CompileStage(like_prog);
    auto kgl = JitInt64Kernels::CompileStage(guarded_like);
    auto kle = JitInt64Kernels::CompileStage(like_iserr);
    ASSERT_TRUE(kl && kgl && kle);
    const StringSlice hay = StringSlice::MakeInline("abcdef");
    const uint64_t bit0 = 1ULL;
    const LambScalar::Input h_in{&hay, nullptr};
    const LambScalar::Input h_null{&hay, &bit0};
    int64_t out[3]{};
    uint64_t nulls[1]{};
    EXPECT_EQ(
        kl->RunStage(&h_in, bad_like_frame.data(), nullptr, 0, out, nulls), 0U);
    ASSERT_EQ(
        kl->RunStage(&h_null, bad_like_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(nulls[0], 1U);
    EXPECT_EQ(
        kl->RunStage(&h_in, bad_like_frame.data(), nullptr, 1, out, nulls),
        UINT64_MAX);
    ASSERT_EQ(
        kle->RunStage(&h_in, bad_like_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(out[0], 1);
    ASSERT_EQ(
        kl->RunStage(&h_in, pfx_like_frame.data(), nullptr, 1, out, nulls), 1U);
    EXPECT_EQ(out[0], 1);
    ASSERT_EQ(
        kl->RunStage(&h_in, exact_like_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(out[0], 1);
    const int64_t zero = 0, one = 1;
    const LambScalar::Input gl_skip[] = {{&zero, nullptr}, {&hay, nullptr}};
    const LambScalar::Input gl_run[] = {{&one, nullptr}, {&hay, nullptr}};
    ASSERT_EQ(
        kgl->RunStage(gl_skip, bad_like_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(
        kgl->RunStage(gl_run, bad_like_frame.data(), nullptr, 1, out, nulls),
        UINT64_MAX);

    // kInSet: deferred replay skipped on empty/NULL/unselected OR branch,
    // triggered (and NOT caught by ISERROR) on active non-NULL lane.
    auto kgi = JitInt64Kernels::CompileStage(guarded_in);
    auto kie = JitInt64Kernels::CompileStage(in_iserr);
    ASSERT_TRUE(kgi && kie);
    const int64_t probe = 20;
    const LambScalar::Input gi_skip[] = {{&one, nullptr}, {&probe, nullptr}};
    const LambScalar::Input gi_run[] = {{&zero, nullptr}, {&probe, nullptr}};
    const LambScalar::Input p_in{&probe, nullptr};
    const LambScalar::Input p_null{&probe, &bit0};
    EXPECT_EQ(
        kgi->RunStage(gi_run, bad_in_frame.data(), nullptr, 0, out, nulls), 0U);
    ASSERT_EQ(
        kgi->RunStage(gi_skip, bad_in_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(out[0], 1);
    ASSERT_EQ(
        kie->RunStage(&p_null, bad_in_frame.data(), nullptr, 1, out, nulls),
        1U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(
        kgi->RunStage(gi_run, bad_in_frame.data(), nullptr, 1, out, nulls),
        UINT64_MAX);
    EXPECT_EQ(kie->RunStage(&p_in, bad_in_frame.data(), nullptr, 1, out, nulls),
              UINT64_MAX);
    if (ok_in_frame[2] == LambScalar::kDerivedErrOk) {
      ASSERT_EQ(
          kgi->RunStage(gi_run, ok_in_frame.data(), nullptr, 1, out, nulls),
          1U);
      EXPECT_EQ(out[0], 1);
      const int64_t miss = 25;
      const LambScalar::Input gi_miss[] = {{&zero, nullptr}, {&miss, nullptr}};
      ASSERT_EQ(
          kgi->RunStage(gi_miss, ok_in_frame.data(), nullptr, 1, out, nulls),
          1U);
      EXPECT_EQ(out[0], 0);
    }

    // kSliceHeader8: relocated >12B and inline <=12B.
    auto keq = JitInt64Kernels::CompileStage(slice_eq);
    auto klt = JitInt64Kernels::CompileStage(slice_lt);
    ASSERT_TRUE(keq && klt);
    const StringSlice long_rows[] = {
        StringSlice::MakePointer(long_lt.data(),
                                 static_cast<uint32_t>(long_lt.size())),
        StringSlice::MakePointer(long_lit.data(),
                                 static_cast<uint32_t>(long_lit.size())),
        StringSlice::MakePointer(long_gt.data(),
                                 static_cast<uint32_t>(long_gt.size()))};
    const LambScalar::Input lr_in{long_rows, nullptr};
    ASSERT_EQ(
        keq->RunStage(&lr_in, relocated_long.data(), nullptr, 3, out, nulls),
        3U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(out[1], 1);
    EXPECT_EQ(out[2], 0);
    ASSERT_EQ(
        klt->RunStage(&lr_in, relocated_long.data(), nullptr, 3, out, nulls),
        3U);
    EXPECT_EQ(out[0], 1);
    EXPECT_EQ(out[1], 0);
    EXPECT_EQ(out[2], 0);

    const StringSlice short_rows[] = {StringSlice::MakeInline("alph"),
                                      StringSlice::MakeInline("alpha"),
                                      StringSlice::MakeInline("beta")};
    const LambScalar::Input sr_in{short_rows, nullptr};
    ASSERT_EQ(keq->RunStage(&sr_in, short_frame.data(), nullptr, 3, out, nulls),
              3U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(out[1], 1);
    EXPECT_EQ(out[2], 0);

    // Tier D overlap check covers the derived region [num_frame_slots, +2*D).
    if (tier == Tier::kTierD) {
      const uint64_t before = jit_detail::TotalJitOverlapViolationsForTest();
      auto overlap_frame = short_frame;
      EXPECT_EQ(keq->RunStage(&sr_in, overlap_frame.data(), nullptr, 1,
                              overlap_frame.data() + 2, nulls),
                UINT64_MAX);
      EXPECT_GT(jit_detail::TotalJitOverlapViolationsForTest(), before);
    }
  }
}

TEST(JitTest, B3StageProgramValidationExplainAndErrorBarrier) {
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;
  using BM = StageProgram::BarrierMode;

  const LambScalar filter{
      {{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, Op::kGreaterThan}}};
  const LambScalar pure_proj{
      {{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, Op::kAdd}}};
  const LambScalar multi_proj{{{kInput, 0},
                               {kFrameSlot, 0},
                               {kBinary, 0, 1, Op::kAdd},
                               {kBinary, 0, 1, Op::kSubtract}},
                              {2, 3}};
  const LambScalar arena_proj{{{kInput, 0, 0, {}, VT::kVarChar},
                               {kCallBuiltin,
                                0,
                                0,
                                {},
                                VT::kVarChar,
                                {},
                                ScalarFunctionId::kUpper,
                                1}}};
  const LambScalar in_filter{
      {{kInput, 0},
       LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                                     VT::kInt64),
       {kInSet, 0, 0}}};

  const size_t in_cols[] = {2, 5};
  const size_t out_slots[] = {1, 3};
  const StageProgram::Passthrough pass[] = {{0, 0}, {4, 2}};

  // Filter, Map, Filter+Map, and Reduce-style multi-child stages.
  const auto sp_filter =
      StageProgram::Build(&filter, {}, std::span(in_cols, 1));
  EXPECT_TRUE(sp_filter.ValidFor(&filter, {}));
  EXPECT_TRUE(sp_filter.CanSinkErrors());
  EXPECT_EQ(sp_filter.domains.size(), 2U);
  EXPECT_EQ(sp_filter.domains[0].kind, DomainKind::kBase);
  EXPECT_EQ(sp_filter.domains[1].kind, DomainKind::kSubset);
  EXPECT_EQ(sp_filter.Explain(),
            "stage(domains=2,scan=1,filter=1,barrier=post_loop,regime=strict)");

  const LambScalar* multi_arr[] = {&multi_proj};
  const auto sp_fm =
      StageProgram::Build(&filter, multi_arr, in_cols, out_slots, pass);
  EXPECT_TRUE(sp_fm.ValidFor(&filter, multi_arr));
  EXPECT_TRUE(sp_fm.CanSinkErrors());
  EXPECT_EQ(sp_fm.Explain(),
            "stage(domains=2,scan=2,filter=1,project=2,pass=2,"
            "barrier=post_loop,regime=strict)");

  const LambScalar* arena_arr[] = {&arena_proj};
  const auto sp_arena = StageProgram::Build(nullptr, arena_arr);
  EXPECT_TRUE(sp_arena.ValidFor(nullptr, arena_arr));
  EXPECT_FALSE(sp_arena.CanSinkErrors());
  EXPECT_EQ(sp_arena.Explain(),
            "stage(domains=1,scan=0,project=1,barrier=per_lane,regime=strict)");

  const auto sp_in = StageProgram::Build(&in_filter, {});
  EXPECT_TRUE(sp_in.ValidFor(&in_filter, {}));
  EXPECT_FALSE(sp_in.CanSinkErrors());

  // Structural & soundness rejections.
  EXPECT_FALSE(StageProgram{}.Valid());
  {
    auto bad = sp_fm;
    bad.ops.pop_back();  // missing kErrorBarrier
    EXPECT_FALSE(bad.Valid());
    EXPECT_FALSE(bad.CanSinkErrors());
  }
  {
    auto bad = sp_fm;
    bad.ops[0].aux = ReprFacts::kUnknownAliasSet;
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = sp_fm;
    bad.passthrough[0].out_slot = 1;  // overlaps output_slots[0]
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = sp_fm;
    bad.output_slots = {1};  // mismatches 2 roots
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = sp_fm;
    std::swap(bad.ops[2], bad.ops[3]);  // kProject before kFilter
    EXPECT_FALSE(bad.Valid());
  }
  {
    auto bad = sp_fm;
    bad.domains[0].kind = DomainKind::kSubset;
    EXPECT_FALSE(bad.Valid());
  }
  {
    // Forged kPostLoop on an arena-allocating or kInSet stage fails closed.
    auto forged = sp_arena;
    forged.ops.back().aux = static_cast<uint32_t>(BM::kPostLoop);
    EXPECT_TRUE(forged.Valid());
    EXPECT_FALSE(forged.ValidFor(nullptr, arena_arr));
    EXPECT_FALSE(
        JitInt64Kernels::CompileStage(arena_proj, nullptr, {}, &forged));

    auto forged_in = sp_in;
    forged_in.ops.back().aux = static_cast<uint32_t>(BM::kPostLoop);
    EXPECT_FALSE(forged_in.ValidFor(&in_filter, {}));
    EXPECT_FALSE(JitInt64Kernels::CompileSelection(in_filter, {}, &forged_in));
  }
  {
    // Mismatched filter/projection shape fails ValidFor.
    EXPECT_FALSE(sp_filter.ValidFor(nullptr, multi_arr));
    EXPECT_FALSE(sp_fm.ValidFor(nullptr, multi_arr));
  }

  if (!JitInt64Kernels::Available()) return;

  // kErrorBarrier is the single source of truth for EmitStage error sinking:
  // default kPostLoop shares the cache key with stage == nullptr and omits the
  // per-lane `valid:` branch; downgrading to kPerLane uses a distinct cache key
  // and emits the per-lane `valid:` exit.
  const LambScalar* pure_arr[] = {&pure_proj};
  const auto sp_post = StageProgram::Build(nullptr, pure_arr);
  auto sp_lane = sp_post;
  sp_lane.ops.back().aux = static_cast<uint32_t>(BM::kPerLane);
  ASSERT_TRUE(sp_lane.ValidFor(nullptr, pure_arr));
  EXPECT_FALSE(sp_lane.CanSinkErrors());

  {
    IrDumpCapture dump;
    auto k_post =
        JitInt64Kernels::CompileStage(pure_proj, nullptr, {}, &sp_post);
    ASSERT_TRUE(k_post);
    EXPECT_TRUE(JitInt64Kernels::LookupStage(pure_proj));
    EXPECT_FALSE(
        JitInt64Kernels::LookupStage(pure_proj, nullptr, {}, &sp_lane));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_EQ(pres[0].find("\nvalid:"), std::string::npos);
  }
  {
    IrDumpCapture dump;
    auto k_lane =
        JitInt64Kernels::CompileStage(pure_proj, nullptr, {}, &sp_lane);
    ASSERT_TRUE(k_lane);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("\nvalid:"), std::string::npos);
    const int64_t xs[] = {1, INT64_MAX};
    const int64_t one = 1;
    const LambScalar::Input in{xs, nullptr};
    int64_t out[2]{};
    uint64_t nulls[1]{};
    ASSERT_EQ(k_lane->RunStage(&in, &one, nullptr, 1, out, nulls), 1U);
    EXPECT_EQ(out[0], 2);
    EXPECT_EQ(k_lane->RunStage(&in, &one, nullptr, 2, out, nulls), UINT64_MAX);
  }

  // Non-kStrict ErrorRegime is rejected by ValidFor / CompileStage until
  // implemented so cache entries never alias kStrict codegen.
  const auto sp_sup = StageProgram::Build(nullptr, pure_arr, {}, {}, {},
                                          ErrorRegime::kSuppressed);
  const auto sp_perm = StageProgram::Build(nullptr, pure_arr, {}, {}, {},
                                           ErrorRegime::kPermissiveConj);
  EXPECT_FALSE(sp_sup.ValidFor(nullptr, pure_arr));
  EXPECT_FALSE(sp_perm.ValidFor(nullptr, pure_arr));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(pure_proj, nullptr, {}, &sp_sup));
  EXPECT_FALSE(JitInt64Kernels::CompileStage(pure_proj, nullptr, {}, &sp_perm));

  // PopulateLambDerivedFrame rejects slice offsets inside [0, FrameHeaderWords)
  // and unknown DerivedKind tags.
  {
    LambScalar slice_prog;
    slice_prog.code = {
        {LambScalar::Kind::kInput, 0, 0, {}, ValueType::kVarChar},
        {LambScalar::Kind::kFrameSlot, 0, 0, {}, ValueType::kVarChar},
        LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kSliceHeader8, 0,
                                      0, ValueType::kVarChar),
        {LambScalar::Kind::kBinary, 0, 1, Op::kEquals, ValueType::kInt64},
    };
    slice_prog.SyncSlotCounts();
    slice_prog.num_derived = 1;
    ASSERT_TRUE(slice_prog.Valid());
    int64_t bad_words[4] = {1, 13, 0, 0};  // offset 1 < FrameHeaderWords() == 3
    EXPECT_FALSE(PopulateLambDerivedFrame(slice_prog, bad_words));
    slice_prog.code[2].unary = static_cast<UnaryOperation>(250);
    int64_t words[5] = {3, 0, 0, 1, 'a'};
    EXPECT_FALSE(PopulateLambDerivedFrame(slice_prog, words));
  }
}

TEST(JitTest, C1BitUnpackPeelAndNineByteBoundaries) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  const LambScalar pred(
      {{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, kGreaterThanEquals}});
  const uint8_t col_map[] = {0};

  auto pack_codes = [](const std::vector<uint64_t>& vals, uint8_t w,
                       bool msb_first) {
    const size_t nbytes = (vals.size() * w + 7U) / 8U;
    std::vector<uint8_t> buf(nbytes, 0);
    for (size_t i = 0; i < vals.size(); ++i) {
      const uint64_t v = vals[i];
      for (uint8_t b = 0; b < w; ++b) {
        const size_t bit_idx = i * w + b;
        const bool one = msb_first ? (((v >> (w - 1U - b)) & 1U) != 0)
                                   : (((v >> b) & 1U) != 0);
        if (one) {
          buf[bit_idx / 8U] |= static_cast<uint8_t>(
              1U << (msb_first ? (7U - (bit_idx % 8U)) : (bit_idx % 8U)));
        }
      }
    }
    return buf;
  };

  for (uint8_t w : {uint8_t{1}, uint8_t{3}, uint8_t{5}, uint8_t{7}, uint8_t{13},
                    uint8_t{24}, uint8_t{57}, uint8_t{58}, uint8_t{59},
                    uint8_t{60}, uint8_t{61}, uint8_t{62}, uint8_t{63}}) {
    const uint64_t mask = (uint64_t{1} << w) - 1U;
    for (bool msb : {false, true}) {
      const JitPackedLayout layout{w, msb, false, false};
      IrDumpCapture dump;
      auto kernel = JitInt64Kernels::CompilePackedSelection(
          pred, std::span(&layout, 1), col_map);
      ASSERT_TRUE(kernel) << "w=" << int(w) << " msb=" << msb;

      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      ExpectCommonIrInvariants(pres[0], "peel.pre");
      bool saw_body = false;
      for (const auto& blk : ParseIrBlocks(pres[0])) {
        if (blk.label == "packed.body.b") {
          saw_body = true;
          EXPECT_EQ(blk.body.find("icmp ult"), std::string::npos)
              << "w=" << int(w) << "\n"
              << blk.body;
          EXPECT_EQ(blk.body.find("load i24"), std::string::npos);
          EXPECT_EQ(blk.body.find("load i40"), std::string::npos);
          EXPECT_EQ(blk.body.find("load i56"), std::string::npos);
          EXPECT_NE(blk.body.find("load i64"), std::string::npos)
              << "w=" << int(w) << "\n"
              << blk.body;
        }
      }
      EXPECT_TRUE(saw_body) << "w=" << int(w);

      for (size_t first : {size_t{0}, size_t{1}, size_t{3}, size_t{7}}) {
        for (size_t count : {size_t{0}, size_t{1}, size_t{7}, size_t{8},
                             size_t{63}, size_t{64}, size_t{65}}) {
          const size_t total = first + count;
          std::vector<uint64_t> vals(total);
          for (size_t i = 0; i < total; ++i) {
            const uint64_t raw =
                (i == 0) ? 0U
                : (i == total - 1)
                    ? mask
                    : ((uint64_t{i} * 0x9e3779b97f4a7c15ULL) ^ (mask >> 1U));
            vals[i] = raw & mask;
          }
          const auto packed = pack_codes(vals, w, msb);
          const int64_t base = -100000;
          const int64_t thresh = base + static_cast<int64_t>(mask / 2U);
          const JitPackedInput col{
              packed, static_cast<uint32_t>(first), nullptr, base, {}};
          std::vector<uint32_t> out(std::max<size_t>(count, 1), 0xdeadbeefU);
          const uint64_t n = kernel->RunPackedSelection(
              std::span(&col, 1), count, &thresh, out.data());
          std::vector<uint32_t> expected;
          for (size_t i = 0; i < count; ++i) {
            const int64_t decoded = static_cast<int64_t>(
                static_cast<uint64_t>(base) + vals[first + i]);
            if (decoded >= thresh) expected.push_back(static_cast<uint32_t>(i));
          }
          ASSERT_EQ(n, expected.size())
              << "w=" << int(w) << " msb=" << msb << " first=" << first
              << " count=" << count;
          for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(out[i], expected[i]);
          }
        }
      }
    }
  }

  const LambScalar pred2(
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, kLessThan}});
  const JitPackedLayout layouts2[] = {{5, false, false, false},
                                      {63, true, false, false}};
  const uint8_t map2[] = {0, 1};
  auto k2 = JitInt64Kernels::CompilePackedSelection(pred2, layouts2, map2);
  ASSERT_TRUE(k2);
  for (size_t count : {size_t{1}, size_t{7}, size_t{8}, size_t{65}}) {
    std::vector<uint64_t> v0(count + 3), v1(count + 5);
    for (size_t i = 0; i < v0.size(); ++i) v0[i] = i % 31U;
    for (size_t i = 0; i < v1.size(); ++i)
      v1[i] = (i & 1U) ? (uint64_t{i} * 3U) : 100U;
    const auto p0 = pack_codes(v0, 5, false);
    const auto p1 = pack_codes(v1, 63, true);
    const JitPackedInput cols[] = {{p0, 3, nullptr, 0, {}},
                                   {p1, 5, nullptr, 0, {}}};
    std::vector<uint32_t> out(count, 0);
    const uint64_t n = k2->RunPackedSelection(cols, count, nullptr, out.data());
    std::vector<uint32_t> expected;
    for (size_t i = 0; i < count; ++i) {
      if (static_cast<int64_t>(v0[i + 3]) < static_cast<int64_t>(v1[i + 5]))
        expected.push_back(static_cast<uint32_t>(i));
    }
    ASSERT_EQ(n, expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      EXPECT_EQ(out[i], expected[i]);
    }
  }
}

TEST(JitTest, C1E4DivMagicInRangeAndMathIntrinsics) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using DK = LambScalar::DerivedKind;
  using Inst = LambScalar::Inst;
  using SF = ScalarFunctionId;

  const std::vector<int64_t> xs = {
      INT64_MIN, INT64_MIN + 1, -100,          -7,       -2, -1, 0, 1, 2,
      7,         100,           INT64_MAX - 1, INT64_MAX};
  const std::vector<int64_t> ds = {
      0,         1,        -1, 2, -2,  3,   -3,
      4,         -4,       7,  8, -10, 100, int64_t{1} << 62,
      INT64_MAX, INT64_MIN};

  // Frame-slot divisor via kDivMagicI64: 0 sdiv/srem in IR, deferred d==0 and
  // INT64_MIN / -1 errors, exact trunc-toward-zero parity.
  for (int mode = 0; mode < 3; ++mode) {
    LambScalar prog;
    prog.code = {
        {kInput, 0},
        {kFrameSlot, 0, 0, {}, ValueType::kInt64},
        Inst::MakeDerived(DK::kDivMagicI64, 0, 0, ValueType::kInt64),
        mode == 0
            ? Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {}, SF::kDiv, 2)
        : mode == 1
            ? Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {}, SF::kMod, 2)
            : Inst(kBinary, 0, 1, kModulo, ValueType::kInt64),
    };
    prog.SyncSlotCounts();
    prog.num_derived = 1;
    ASSERT_TRUE(prog.Valid());
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel);
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    if (!opts.empty()) {
      ExpectCommonIrInvariants(opts[0], "divmagic.frame");
      EXPECT_EQ(opts[0].find(" sdiv "), std::string::npos) << opts[0];
      EXPECT_EQ(opts[0].find(" srem "), std::string::npos) << opts[0];
    }

    for (int64_t d : ds) {
      int64_t frame[3] = {d, 0, 0};
      ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));
      // NULL input must never trigger d == 0 or INT64_MIN / -1.
      const int64_t bad_x = (d == -1) ? INT64_MIN : 7;
      const uint64_t null_mask = 1ULL;
      const LambScalar::Input null_in{&bad_x, &null_mask};
      int64_t nout = 0;
      uint64_t nflag = 0;
      ASSERT_EQ(kernel->RunStage(&null_in, frame, nullptr, 1, &nout, &nflag),
                1U);
      EXPECT_EQ(nflag, 1U);

      for (int64_t x : xs) {
        const LambScalar::Input in{&x, nullptr};
        int64_t out = 0;
        uint64_t nf = 0;
        const uint64_t got =
            kernel->RunStage(&in, frame, nullptr, 1, &out, &nf);
        const bool expect_err = (d == 0) || (d == -1 && x == INT64_MIN);
        if (expect_err) {
          EXPECT_EQ(got, UINT64_MAX)
              << "mode=" << mode << " x=" << x << " d=" << d;
        } else {
          ASSERT_EQ(got, 1U) << "mode=" << mode << " x=" << x << " d=" << d;
          EXPECT_EQ(nf, 0U);
          EXPECT_EQ(out, mode == 0 ? (x / d) : (x % d))
              << "mode=" << mode << " x=" << x << " d=" << d;
        }
      }
    }
  }

  // Immediate divisor: 0 sdiv/srem for DIV and MOD, and power-of-2 uses pure
  // shifts (0 mul). Also verify NULL suppression on d == 0 and INT64_MIN / -1.
  for (bool is_mod : {false, true}) {
    for (int64_t d : ds) {
      LambScalar prog;
      prog.imm_words = {d};
      prog.code = {
          {kInput, 0},
          {kImm, 0, 0, {}, ValueType::kInt64},
          Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {},
               is_mod ? SF::kMod : SF::kDiv, 2),
      };
      prog.SyncSlotCounts();
      ASSERT_TRUE(prog.Valid());
      IrDumpCapture dump;
      auto kernel = JitInt64Kernels::CompileStage(prog);
      ASSERT_TRUE(kernel);
      const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
      ASSERT_EQ(opts.size(), 1U);
      ExpectCommonIrInvariants(opts[0], "divmagic.imm");
      EXPECT_EQ(opts[0].find(" sdiv "), std::string::npos);
      EXPECT_EQ(opts[0].find(" srem "), std::string::npos);
      if (d == 2 || d == 8 || d == (int64_t{1} << 62)) {
        EXPECT_EQ(opts[0].find(" mul "), std::string::npos) << opts[0];
      }
      const int64_t bad_x = (d == -1) ? INT64_MIN : 7;
      const uint64_t null_mask = 1ULL;
      const LambScalar::Input null_in{&bad_x, &null_mask};
      int64_t nout = 0;
      uint64_t nflag = 0;
      ASSERT_EQ(kernel->RunStage(&null_in, nullptr, nullptr, 1, &nout, &nflag),
                1U);
      EXPECT_EQ(nflag, 1U);
      for (int64_t x : xs) {
        const LambScalar::Input in{&x, nullptr};
        int64_t out = 0;
        uint64_t nf = 0;
        const uint64_t got =
            kernel->RunStage(&in, nullptr, nullptr, 1, &out, &nf);
        if (d == 0 || (d == -1 && x == INT64_MIN)) {
          EXPECT_EQ(got, UINT64_MAX);
        } else {
          ASSERT_EQ(got, 1U);
          EXPECT_EQ(nf, 0U);
          EXPECT_EQ(out, is_mod ? (x % d) : (x / d));
        }
      }
    }
  }

  // Deferred d == 0 and INT64_MIN / -1 are catchable via IFERROR (NULL stays
  // NULL rather than falling back).
  {
    LambScalar prog;
    prog.imm_words = {-77};
    prog.code = {
        {kInput, 0},
        {kFrameSlot, 0, 0, {}, ValueType::kInt64},
        Inst::MakeDerived(DK::kDivMagicI64, 0, 0, ValueType::kInt64),
        Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {}, SF::kDiv, 2),
        Inst::MakeMask(LambScalar::MaskOp::kOnError, 3),
        {kImm, 0, 0, {}, ValueType::kInt64},
        {kIfError, 3, 5, {}, ValueType::kInt64},
    };
    prog.masks = {0, 0, 0, 0, 0, 5, 0};
    prog.SyncSlotCounts();
    prog.num_derived = 1;
    ASSERT_TRUE(prog.Valid());
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel);
    const int64_t in_vals[] = {10, INT64_MIN, 5};
    const uint64_t nmask = uint64_t{1} << 2U;
    const LambScalar::Input in{in_vals, &nmask};
    int64_t out[3]{};
    uint64_t nf[1]{};
    int64_t frame_zero[3] = {0, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame_zero));
    ASSERT_EQ(kernel->RunStage(&in, frame_zero, nullptr, 3, out, nf), 3U);
    EXPECT_EQ(out[0], -77);
    EXPECT_EQ(out[1], -77);
    EXPECT_EQ(nf[0], 0b100U);
    int64_t frame_neg1[3] = {-1, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame_neg1));
    ASSERT_EQ(kernel->RunStage(&in, frame_neg1, nullptr, 3, out, nf), 3U);
    EXPECT_EQ(out[0], -10);
    EXPECT_EQ(out[1], -77);
    EXPECT_EQ(nf[0], 0b100U);
  }

  // InRange: (x >= lo) AND (x <= hi) via unsigned (u64)(x - lo) <= (u64)(hi -
  // lo).
  {
    LambScalar prog;
    prog.imm_words = {10, 20};
    prog.code = {
        {kInput, 0},
        {kImm, 0},
        {kBinary, 0, 1, kGreaterThanEquals},
        Inst::MakeMask(LambScalar::MaskOp::kAndRight, 2),
        {kInput, 0},
        {kImm, 1},
        {kBinary, 4, 5, kLessThanEquals},
        {kBinary, 2, 6, kAnd},
    };
    prog.masks = {0, 0, 0, 0, 4, 4, 4, 0};
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    if (!pres.empty()) {
      EXPECT_NE(pres[0].find("icmp ule i64"), std::string::npos);
    }
    if (!opts.empty() &&
        jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) !=
            jit_detail::JitCompileTier::kTierD) {
      EXPECT_EQ(opts[0].find("icmp sge"), std::string::npos) << opts[0];
      EXPECT_EQ(opts[0].find("icmp sle"), std::string::npos) << opts[0];
    }
    const int64_t vals[] = {9, 10, 15, 20, 21, 15};
    const uint64_t nmask = uint64_t{1} << 5U;
    const LambScalar::Input in{vals, &nmask};
    int64_t out[6]{};
    uint64_t nf[1]{};
    ASSERT_EQ(kernel->RunStage(&in, nullptr, nullptr, 6, out, nf), 6U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(out[1], 1);
    EXPECT_EQ(out[2], 1);
    EXPECT_EQ(out[3], 1);
    EXPECT_EQ(out[4], 0);
    EXPECT_EQ(nf[0], 0b100000U);
  }
  {
    // Frame-slot bounds including inverted lo > hi and full INT64_MIN..MAX.
    LambScalar prog;
    prog.code = {
        {kInput, 0},
        {kFrameSlot, 0},
        {kBinary, 1, 0, kLessThanEquals},  // lo <= x
        {kFrameSlot, 1},
        {kBinary, 3, 0, kGreaterThanEquals},  // hi >= x
        {kBinary, 2, 4, kAnd},
    };
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel);
    const int64_t vals[] = {INT64_MIN, -1, 0, 5, INT64_MAX, 5};
    const uint64_t nmask = uint64_t{1} << 5U;
    const LambScalar::Input in{vals, &nmask};
    for (auto [lo, hi] : std::vector<std::pair<int64_t, int64_t>>{
             {10, 5}, {INT64_MIN, INT64_MAX}, {-1, 0}, {5, 5}}) {
      const int64_t lits[2] = {lo, hi};
      int64_t out[6]{};
      uint64_t nf[1]{};
      ASSERT_EQ(kernel->RunStage(&in, lits, nullptr, 6, out, nf), 6U);
      for (int i = 0; i < 5; ++i) {
        EXPECT_EQ((nf[0] >> i) & 1U, 0U);
        EXPECT_EQ(out[i], (vals[i] >= lo && vals[i] <= hi) ? 1 : 0);
      }
      EXPECT_EQ((nf[0] >> 5U) & 1U, 1U);
    }
  }
  {
    // InRange on kDate (including out-of-range clamp at kDateMaxDays).
    LambScalar prog;
    prog.imm_words = {-10, 11'000'000};
    prog.code = {
        {kInput, 0, 0, {}, ValueType::kDate},
        {kImm, 0, 0, {}, ValueType::kDate},
        {kBinary, 0, 1, kGreaterThanEquals},
        {kImm, 1, 0, {}, ValueType::kDate},
        {kBinary, 0, 3, kLessThanEquals},
        {kBinary, 2, 4, kAnd},
    };
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("icmp ule i64"), std::string::npos);
    const int64_t vals[] = {-11, -10, 0, 11'000'000, 12'000'000, 0};
    const uint64_t nmask = uint64_t{1} << 5U;
    const LambScalar::Input in{vals, &nmask};
    int64_t out[6]{};
    uint64_t nf[1]{};
    ASSERT_EQ(kernel->RunStage(&in, nullptr, nullptr, 6, out, nf), 6U);
    const int64_t want[] = {0, 1, 1, 1, 1};
    for (int i = 0; i < 5; ++i) {
      EXPECT_EQ((nf[0] >> i) & 1U, 0U);
      EXPECT_EQ(out[i], want[i]) << "i=" << i;
    }
    EXPECT_EQ((nf[0] >> 5U) & 1U, 1U);
  }

  // SQRT and IEEE_DIVIDE lower directly with zero fast/reassoc/contract.
  {
    LambScalar sq;
    sq.code = {
        {kInput, 0, 0, {}, ValueType::kDouble},
        Inst(kCallBuiltin, 0, 0, {}, ValueType::kDouble, {}, SF::kSqrt, 1)};
    sq.SyncSlotCounts();
    ASSERT_TRUE(sq.Valid());
    EXPECT_TRUE(sq.IsInlineBuiltin(1));
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(sq);
    ASSERT_TRUE(kernel);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    if (!pres.empty()) {
      ExpectCommonIrInvariants(pres[0], "sqrt.pre");
      EXPECT_NE(pres[0].find("@llvm.sqrt.f64"), std::string::npos);
      EXPECT_EQ(pres[0].find("TinylambFixedBuiltin"), std::string::npos);
    }
    const double qnan = std::numeric_limits<double>::quiet_NaN();
    const double pinf = std::numeric_limits<double>::infinity();
    const double in_vals[] = {-0.0, 0.0, 4.0, pinf, qnan, -9.0};
    const uint64_t nmask = uint64_t{1} << 5U;
    const LambScalar::Input in{in_vals, &nmask};
    double out[6]{};
    uint64_t nf[1]{};
    ASSERT_EQ(kernel->RunStage(&in, nullptr, nullptr, 6,
                               reinterpret_cast<int64_t*>(out), nf),
              6U);
    EXPECT_EQ(std::bit_cast<uint64_t>(out[0]), std::bit_cast<uint64_t>(-0.0));
    EXPECT_EQ(out[1], 0.0);
    EXPECT_EQ(out[2], 2.0);
    EXPECT_TRUE(std::isinf(out[3]) && out[3] > 0);
    EXPECT_TRUE(std::isnan(out[4]));
    EXPECT_EQ(nf[0], 0b100000U);
    for (double bad : {-1.0, -pinf}) {
      const LambScalar::Input bin{&bad, nullptr};
      double bout = 0;
      uint64_t bnf = 0;
      EXPECT_EQ(kernel->RunStage(&bin, nullptr, nullptr, 1,
                                 reinterpret_cast<int64_t*>(&bout), &bnf),
                UINT64_MAX);
    }
    // SQRT(-1.0) is catchable via IFERROR (NULL stays NULL).
    LambScalar sq_err;
    sq_err.imm_words = {std::bit_cast<int64_t>(-9.0)};
    sq_err.code = {
        {kInput, 0, 0, {}, ValueType::kDouble},
        Inst(kCallBuiltin, 0, 0, {}, ValueType::kDouble, {}, SF::kSqrt, 1),
        Inst::MakeMask(LambScalar::MaskOp::kOnError, 1),
        {kImm, 0, 0, {}, ValueType::kDouble},
        {kIfError, 1, 3, {}, ValueType::kDouble},
    };
    sq_err.masks = {0, 0, 0, 3, 0};
    sq_err.SyncSlotCounts();
    ASSERT_TRUE(sq_err.Valid());
    auto ek = JitInt64Kernels::CompileStage(sq_err);
    ASSERT_TRUE(ek);
    const double ev[] = {-1.0, 4.0, -4.0};
    const uint64_t em = uint64_t{1} << 2U;
    const LambScalar::Input ein{ev, &em};
    double eout[3]{};
    uint64_t enf[1]{};
    ASSERT_EQ(ek->RunStage(&ein, nullptr, nullptr, 3,
                           reinterpret_cast<int64_t*>(eout), enf),
              3U);
    EXPECT_EQ(eout[0], -9.0);
    EXPECT_EQ(eout[1], 2.0);
    EXPECT_EQ(enf[0], 0b100U);
  }
  {
    LambScalar idiv;
    idiv.code = {{kInput, 0, 0, {}, ValueType::kDouble},
                 {kInput, 1, 0, {}, ValueType::kDouble},
                 Inst(kCallBuiltin, 0, 1, {}, ValueType::kDouble, {},
                      SF::kIeeeDivide, 2)};
    idiv.SyncSlotCounts();
    ASSERT_TRUE(idiv.Valid());
    EXPECT_TRUE(idiv.IsInlineBuiltin(2));
    EXPECT_FALSE(idiv.InstMayError(2));
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(idiv);
    ASSERT_TRUE(kernel);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    if (!pres.empty()) {
      ExpectCommonIrInvariants(pres[0], "ieeediv.pre");
      EXPECT_NE(pres[0].find("fdiv double"), std::string::npos);
      EXPECT_EQ(pres[0].find("TinylambFixedBuiltin"), std::string::npos);
    }
    const double ls[] = {1.0, -1.0, 1.0, 0.0, 1e308, 6.0};
    const double rs[] = {0.0, 0.0, -0.0, 0.0, 1e-308, 0.0};
    const uint64_t nmask = uint64_t{1} << 5U;
    const LambScalar::Input ins[] = {{ls, nullptr}, {rs, &nmask}};
    double out[6]{};
    uint64_t nf[1]{};
    ASSERT_EQ(kernel->RunStage(ins, nullptr, nullptr, 6,
                               reinterpret_cast<int64_t*>(out), nf),
              6U);
    EXPECT_TRUE(std::isinf(out[0]) && out[0] > 0);
    EXPECT_TRUE(std::isinf(out[1]) && out[1] < 0);
    EXPECT_TRUE(std::isinf(out[2]) && out[2] < 0);
    EXPECT_TRUE(std::isnan(out[3]));
    EXPECT_TRUE(std::isinf(out[4]) && out[4] > 0);
    EXPECT_EQ(nf[0], 0b100000U);
  }
}

TEST(JitTest, C1M3PoisonSafeMetadataAndL4LoopVersioning) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using Inst = LambScalar::Inst;
  using SF = ScalarFunctionId;

  // Date difference d0 - d1 has proven range [-22000000, 22000000] (clamped
  // to ±11000000), so in the L4 hot (all-nonnull) loop it uses `sub nsw` with
  // 0 ssub.with.overflow.
  const LambScalar date_diff({{kInput, 0, 0, {}, ValueType::kDate},
                              {kInput, 1, 0, {}, ValueType::kDate},
                              {kBinary, 0, 1, kSubtract, ValueType::kInt64}});
  ASSERT_TRUE(date_diff.Valid());
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  {
    IrDumpCapture dump;
    ASSERT_TRUE(JitInt64Kernels::CompileStage(date_diff));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pres.size(), 1U);
    ASSERT_EQ(opts.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "m3_date.pre");
    ExpectCommonIrInvariants(opts[0], "m3_date.ll");
    EXPECT_EQ(pres[0].find("!invariant.load"), std::string::npos);
    EXPECT_NE(pres[0].find("stage_hot.b:"), std::string::npos);
    EXPECT_NE(pres[0].find("stage_warm.b:"), std::string::npos);
    EXPECT_NE(pres[0].find("stage_gen.b:"), std::string::npos);
    for (const auto& blk : ParseIrBlocks(pres[0])) {
      if (blk.label == "stage_hot.b") {
        EXPECT_NE(blk.body.find("sub nsw i64"), std::string::npos) << blk.body;
        EXPECT_NE(blk.body.find("getelementptr inbounds"), std::string::npos);
        EXPECT_EQ(blk.body.find("ssub.with.overflow"), std::string::npos);
        EXPECT_EQ(blk.body.find("bm.scan"), std::string::npos);
      }
    }
    const auto inner =
        ExtractIrFunction(pres[0], "tinylamb_scalar_stage_inner");
    ASSERT_FALSE(inner.empty());
    const auto hdr = inner.substr(0, inner.find('\n'));
    EXPECT_NE(hdr.find("nonnull"), std::string::npos) << hdr;
    EXPECT_NE(hdr.find("dereferenceable(8)"), std::string::npos) << hdr;
  }
  {
    // Compile outside IrDumpCapture so runtime checks exercise the active tier.
    auto kernel = JitInt64Kernels::CompileStage(date_diff);
    ASSERT_TRUE(kernel);

    // Exercise dense-nonnull (nulls=nullptr and all-zero bitmap, lengths
    // 1/64/65 with garbage trailing bits beyond count), dense-nullable, and
    // selected.
    for (size_t count : {size_t{1}, size_t{63}, size_t{64}, size_t{65}}) {
      std::vector<int64_t> d0(count), d1(count), out(count, 0);
      std::vector<uint64_t> nf((count + 63U) / 64U, 9);
      for (size_t i = 0; i < count; ++i) {
        d0[i] = static_cast<int64_t>(i * 10) - 50;
        d1[i] = static_cast<int64_t>(i * 3);
      }
      // Trailing bits above `count` are set to 1; tile_all_nonnull must mask
      // them off and still take the hot path without reading out of bounds.
      std::vector<uint64_t> bm((count + 63U) / 64U, 0);
      if (count % 64U != 0) bm.back() = ~((uint64_t{1} << (count % 64U)) - 1U);
      const LambScalar::Input in_zero[] = {{d0.data(), bm.data()},
                                           {d1.data(), nullptr}};
      ASSERT_EQ(kernel->RunStage(in_zero, nullptr, nullptr, count, out.data(),
                                 nf.data()),
                count);
      for (size_t i = 0; i < count; ++i) {
        EXPECT_EQ((nf[i >> 6] >> (i & 63U)) & 1U, 0U);
        EXPECT_EQ(out[i], d0[i] - d1[i]);
      }

      // Now set the last valid bit to 1 -> must take the warm path.
      bm[(count - 1U) / 64U] |= uint64_t{1} << ((count - 1U) % 64U);
      ASSERT_EQ(kernel->RunStage(in_zero, nullptr, nullptr, count, out.data(),
                                 nf.data()),
                count);
      for (size_t i = 0; i + 1 < count; ++i)
        EXPECT_EQ((nf[i >> 6] >> (i & 63U)) & 1U, 0U);
      EXPECT_EQ((nf[(count - 1U) >> 6] >> ((count - 1U) & 63U)) & 1U, 1U);

      // Selected (general) path.
      std::vector<uint32_t> sel(count);
      for (size_t i = 0; i < count; ++i)
        sel[i] = static_cast<uint32_t>(count - 1U - i);
      ASSERT_EQ(kernel->RunStage(in_zero, nullptr, sel.data(), count,
                                 out.data(), nf.data()),
                count);
      EXPECT_EQ(nf[0] & 1U, 1U);
      for (size_t i = 1; i < count; ++i) {
        EXPECT_EQ((nf[i >> 6] >> (i & 63U)) & 1U, 0U);
        EXPECT_EQ(out[i], d0[sel[i]] - d1[sel[i]]);
      }
    }
  }

  // bit_count gets !range [0, 65) metadata (stripped in Tier D).
  {
    const LambScalar bc({{kInput, 0},
                         Inst(kCallBuiltin, 0, 0, {}, ValueType::kInt64, {},
                              SF::kBitCount, 1)});
    ASSERT_TRUE(bc.Valid());
    IrDumpCapture dump;
    ASSERT_TRUE(JitInt64Kernels::CompileStage(bc));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("!range"), std::string::npos);
  }
  {
    // Tier D strips nsw/nuw/inbounds/nonnull/dereferenceable/!range (even
    // though IrDumpCapture clears TINYLAMB_JIT_TIER in its constructor).
    const LambScalar bc({{kInput, 0},
                         Inst(kCallBuiltin, 0, 0, {}, ValueType::kInt64, {},
                              SF::kBitCount, 1)});
    IrDumpCapture dump;
    const ScopedTier force_d(Tier::kTierD);
    ASSERT_TRUE(JitInt64Kernels::CompileStage(date_diff));
    ASSERT_TRUE(JitInt64Kernels::CompileStage(bc));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pres.size(), 2U);
    ASSERT_EQ(opts.size(), 2U);
    for (size_t i = 0; i < 2; ++i) {
      ExpectNoOptionalTierDAnnotations(pres[i], "m3_d.pre", true);
      ExpectNoOptionalTierDAnnotations(opts[i], "m3_d.ll", true);
    }
  }

  // Masked addition under kIsTrue must NOT emit `nsw` (inactive lane safety).
  {
    LambScalar masked_add;
    masked_add.code = {
        {kInput, 0},
        {kInput, 1},
        {kBinary, 0, 1, kGreaterThan},
        Inst::MakeMask(LambScalar::MaskOp::kIsTrue, 2),
        {kBinary, 0, 1, kAdd},
        {kNull, 0, 0, {}, ValueType::kInt64},
        {kSelect, 2, 0, {}, ValueType::kInt64},
    };
    masked_add.masks = {0, 0, 0, 0, 4, 0, 0};
    masked_add.extra_operands = {4, 5};
    masked_add.SyncSlotCounts();
    ASSERT_TRUE(masked_add.Valid());
    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileStage(masked_add);
    ASSERT_TRUE(kernel);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_EQ(pres[0].find("add nsw"), std::string::npos);
    // Inactive lane (a=1 <= b=INT64_MAX) would overflow a+b if not masked.
    const int64_t a = 1, b = INT64_MAX;
    const LambScalar::Input ins[] = {{&a, nullptr}, {&b, nullptr}};
    int64_t out = 0;
    uint64_t nf = 0;
    ASSERT_EQ(kernel->RunStage(ins, nullptr, nullptr, 1, &out, &nf), 1U);
    EXPECT_EQ(nf, 1U);
  }
  {
    // Ranged operands (kDate - kDate) under kIsTrue must also omit `sub nsw`,
    // directly exercising the MaskOf(id) == kRootMask guard in stage_hot.
    LambScalar masked_date;
    masked_date.code = {
        {kInput, 0, 0, {}, ValueType::kDate},
        {kInput, 1, 0, {}, ValueType::kDate},
        {kBinary, 0, 1, kGreaterThan},
        Inst::MakeMask(LambScalar::MaskOp::kIsTrue, 2),
        {kBinary, 0, 1, kSubtract, ValueType::kInt64},
        {kNull, 0, 0, {}, ValueType::kInt64},
        {kSelect, 2, 0, {}, ValueType::kInt64},
    };
    masked_date.masks = {0, 0, 0, 0, 4, 0, 0};
    masked_date.extra_operands = {4, 5};
    masked_date.SyncSlotCounts();
    ASSERT_TRUE(masked_date.Valid());
    IrDumpCapture dump;
    ASSERT_TRUE(JitInt64Kernels::CompileStage(masked_date));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_EQ(pres[0].find("sub nsw"), std::string::npos);
  }
}

TEST(JitTest, C1GroupAggSingleGroupPromoteInterleaveAndK5a) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Agg = JitStageAggKind;

  const std::vector<JitGroupAggSpec> int_specs = {
      {.kind = Agg::kCountStar},
      {.kind = Agg::kCountExpr, .nullable = true},
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1, .nullable = true},
      {.kind = Agg::kMinInt64, .meta_kind_byte = 1, .nullable = true},
      {.kind = Agg::kMaxInt64, .meta_kind_byte = 1, .nullable = true},
  };
  {
    IrDumpCapture dump;
    ASSERT_TRUE(JitGroupAggKernel::Compile(int_specs));
    const auto pres = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "ga_single.pre");
    const size_t k2_pos = pres[0].find("single.k2.b:");
    const size_t k1_pos = pres[0].find("single.k1.h:");
    ASSERT_NE(k2_pos, std::string::npos);
    ASSERT_NE(k1_pos, std::string::npos);
    ASSERT_LT(k2_pos, k1_pos);
    const std::string_view k2_span(pres[0].data() + k2_pos, k1_pos - k2_pos);
    EXPECT_EQ(k2_span.find("store "), std::string_view::npos) << k2_span;
    EXPECT_EQ(k2_span.find("load ptr"), std::string_view::npos) << k2_span;
    size_t ovf_calls = 0;
    for (size_t pos = 0; (pos = k2_span.find("llvm.sadd.with.overflow.i64",
                                             pos)) != std::string_view::npos;
         ++pos) {
      ++ovf_calls;
    }
    EXPECT_EQ(ovf_calls, 2U) << k2_span;
    EXPECT_NE(pres[0].find("single.commit:"), std::string::npos);
  }
  // Compile outside IrDumpCapture so parity exercises the active tier (incl.
  // Tier D CheckGroupAggDisjoint with gids == nullptr).
  auto kernel = JitGroupAggKernel::Compile(int_specs);
  ASSERT_TRUE(kernel);

  // Parity vs gids={0,...} across lengths, dense & mapped, and prior state.
  for (size_t n : {size_t{0}, size_t{1}, size_t{2}, size_t{3}, size_t{7},
                   size_t{8}, size_t{63}, size_t{64}, size_t{65}, size_t{1023},
                   size_t{1024}, size_t{1025}, size_t{2050}}) {
    std::vector<int64_t> vals(std::max<size_t>(n, 1));
    std::vector<uint64_t> nulls((std::max<size_t>(n, 1) + 63U) / 64U, 0);
    std::vector<uint32_t> gids(std::max<size_t>(n, 1), 0);
    std::vector<uint32_t> map(std::max<size_t>(n, 1), 0);
    for (size_t i = 0; i < n; ++i) {
      vals[i] = (i % 5 == 0)   ? INT64_MAX
                : (i % 5 == 1) ? INT64_MIN
                               : static_cast<int64_t>((i * 17U) % 1000U) - 500;
      if (i % 7 == 0) nulls[i / 64U] |= uint64_t{1} << (i % 64U);
      map[i] = static_cast<uint32_t>(n - 1U - i);
    }
    const int64_t* col_v[5] = {nullptr, nullptr, vals.data(), vals.data(),
                               vals.data()};
    const uint64_t* col_n[5] = {nullptr, nulls.data(), nulls.data(),
                                nulls.data(), nulls.data()};
    for (const uint32_t* mp : {static_cast<const uint32_t*>(nullptr),
                               static_cast<const uint32_t*>(map.data())}) {
      std::array<JitGroupAggSlot, 5> ref{}, got{};
      std::array<uint8_t, 5> rtag{}, gtag{};
      ref[2] = got[2] = {1, {0}, 1};
      ref[3] = got[3] = {1, {42}, 0};
      ref[4] = got[4] = {1, {-42}, 0};
      ASSERT_EQ(kernel->Execute(gids.data(), n, col_v, col_n, ref.data(),
                                rtag.data(), mp),
                n);
      ASSERT_EQ(kernel->Execute(nullptr, n, col_v, col_n, got.data(),
                                gtag.data(), mp),
                n);
      for (size_t a = 0; a < 5; ++a) {
        EXPECT_EQ(got[a].count, ref[a].count) << "n=" << n << " a=" << a;
        EXPECT_EQ(got[a].value, ref[a].value) << "n=" << n << " a=" << a;
        EXPECT_EQ(got[a].high, ref[a].high) << "n=" << n << " a=" << a;
        EXPECT_EQ(gtag[a], rtag[a]) << "n=" << n << " a=" << a;
      }
    }
  }

  // K5a overflow + cancellation: [INT64_MAX, 0, 1, 0, -1] overflows lane 0 and
  // replays into Int128 for exact INT64_MAX (and all-NULL preserves sentinels).
  const std::vector<JitGroupAggSpec> sum_only = {
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1, .nullable = true}};
  auto sk = JitGroupAggKernel::Compile(sum_only);
  ASSERT_TRUE(sk);
  {
    const int64_t data[] = {INT64_MAX, 0, 1, 0, -1};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    JitGroupAggSlot slot{0, {0}, 0};
    uint8_t tag = 0;
    ASSERT_EQ(sk->Execute(nullptr, 5, cv, cn, &slot, &tag), 5U);
    EXPECT_EQ(slot.count, 5);
    EXPECT_EQ(slot.value, INT64_MAX);
    EXPECT_EQ(slot.high, 0);
    EXPECT_EQ(tag, 1U);
  }
  {
    const int64_t data[] = {INT64_MIN, 0, -1, 0, 1};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    JitGroupAggSlot slot{0, {0}, 0};
    uint8_t tag = 0;
    ASSERT_EQ(sk->Execute(nullptr, 5, cv, cn, &slot, &tag), 5U);
    EXPECT_EQ(slot.count, 5);
    EXPECT_EQ(slot.value, INT64_MIN);
    EXPECT_EQ(slot.high, -1);
  }
  {
    const int64_t data[] = {INT64_MAX, INT64_MAX};
    const uint64_t all_null = 3ULL;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&all_null};
    JitGroupAggSlot slot{0, {0x1234}, 0x5678};
    uint8_t tag = 7;
    ASSERT_EQ(sk->Execute(nullptr, 2, cv, cn, &slot, &tag), 2U);
    EXPECT_EQ(slot.count, 0);
    EXPECT_EQ(slot.value, 0x1234);
    EXPECT_EQ(slot.high, 0x5678);
    EXPECT_EQ(tag, 7U);
  }

  // COUNT overflow bails cleanly to the general loop and applies exact prefix.
  {
    const int64_t data[] = {1, 2, 3, 4, 5};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    JitGroupAggSlot slot{INT64_MAX - 2, {10}, 0};
    uint8_t tag = 1;
    EXPECT_EQ(sk->Execute(nullptr, 5, cv, cn, &slot, &tag), 2U);
    EXPECT_EQ(slot.count, INT64_MAX);
    EXPECT_EQ(slot.value, 13);
  }

  // Weighted gids == nullptr stays safe (general loop uses gid = 0).
  {
    const int64_t data[] = {10, 20};
    const uint64_t no_null = 0;
    const uint32_t weights[] = {3, 2};
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    JitGroupAggSlot slot{0, {0}, 0};
    uint8_t tag = 0;
    ASSERT_EQ(sk->Execute(nullptr, 2, cv, cn, &slot, &tag, nullptr, 0, weights,
                          JitGroupAggKernel::Encoding::kRepresentatives),
              2U);
    EXPECT_EQ(slot.count, 5);
    EXPECT_EQ(slot.value, 70);
  }

  // MIN(double) NaN rejection: zero stores when row 0 fails; tile fallback
  // applies the exact clean prefix and returns the exact failing row.
  const std::vector<JitGroupAggSpec> min_d = {
      {.kind = Agg::kMinDouble, .meta_kind_byte = 3}};
  auto mk = JitGroupAggKernel::Compile(min_d);
  ASSERT_TRUE(mk);
  {
    std::vector<double> ds(1200, 5.0);
    ds[0] = std::numeric_limits<double>::quiet_NaN();
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(ds.data())};
    JitGroupAggSlot slot{0, {0x999}, 0};
    uint8_t tag = 0;
    EXPECT_EQ(mk->Execute(nullptr, ds.size(), cv, nullptr, &slot, &tag), 0U);
    EXPECT_EQ(slot.count, 0);
    EXPECT_EQ(slot.value, 0x999);
    EXPECT_EQ(tag, 0U);

    ds[0] = 5.0;
    ds[10] = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(mk->Execute(nullptr, ds.size(), cv, nullptr, &slot, &tag), 10U);
    EXPECT_EQ(slot.count, 10);
    EXPECT_EQ(slot.f64, 5.0);
    EXPECT_EQ(tag, 3U);

    slot = {0, {0x999}, 0};
    tag = 0;
    ds[10] = 2.0;
    ds[1100] = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(mk->Execute(nullptr, ds.size(), cv, nullptr, &slot, &tag), 1100U);
    EXPECT_EQ(slot.count, 1100);
    EXPECT_EQ(slot.f64, 2.0);
    EXPECT_EQ(tag, 3U);
  }

  // SUM(double): lazy inline TwoSum exact/inexact + ExactF64Sum* + NaN guard.
  {
    const std::vector<JitGroupAggSpec> lazy_s = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true}};
    auto lk = JitGroupAggKernel::Compile(lazy_s);
    ASSERT_TRUE(lk);
    const double exact_vals[] = {1.0, 2.0, 3.0, 4.0};
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(exact_vals)};
    JitGroupAggSlot slot{0, {0}, 0};
    uint8_t tag = 0;
    ASSERT_EQ(lk->Execute(nullptr, 4, cv, nullptr, &slot, &tag), 4U);
    EXPECT_EQ(slot.count, 4);
    EXPECT_EQ(slot.f64, 10.0);
    EXPECT_EQ(tag, 3U);

    const double inexact[] = {1e16, 1.0};
    const int64_t* icv[] = {reinterpret_cast<const int64_t*>(inexact)};
    JitGroupAggSlot islot{0, {0xabc}, 0};
    uint8_t itag = 0;
    EXPECT_EQ(lk->Execute(nullptr, 2, icv, nullptr, &islot, &itag), 1U);
    EXPECT_EQ(islot.count, 1);
    EXPECT_EQ(islot.f64, 1e16);
    EXPECT_EQ(itag, 3U);
  }
  {
    const std::vector<JitGroupAggSpec> exact_and_min = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = false},
        {.kind = Agg::kMinDouble, .meta_kind_byte = 3}};
    auto ek = JitGroupAggKernel::Compile(exact_and_min);
    ASSERT_TRUE(ek);
    ExactF64Sum acc;
    const double ds[] = {1e16, 1.0, std::numeric_limits<double>::quiet_NaN(),
                         -1e16};
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(ds),
                           reinterpret_cast<const int64_t*>(ds)};
    JitGroupAggSlot slots[2] = {{0, {std::bit_cast<int64_t>(&acc)}, 0},
                                {0, {0}, 0}};
    uint8_t tags[2] = {5, 0};
    EXPECT_EQ(ek->Execute(nullptr, 4, cv, nullptr, slots, tags), 2U);
    EXPECT_EQ(slots[0].count, 2);
    EXPECT_EQ(slots[1].count, 2);
    EXPECT_EQ(slots[1].f64, 1.0);
    // ExactF64Sum must contain only rows 0 and 1 (not mutated by NaN at row 2).
    acc.Add(-1e16);
    EXPECT_DOUBLE_EQ(acc.Round(), 1.0);
  }

  // MIN/MAX(double) stay bit-exact on -0.0/+0.0 ties vs gids={0,...} for both
  // specs.size() <= 8 (K=2 enabled) and specs.size() > 8 (K=2 disabled).
  for (size_t width : {size_t{2}, size_t{10}}) {
    std::vector<JitGroupAggSpec> specs;
    specs.reserve(width);
    for (size_t a = 0; a < width; ++a) {
      specs.push_back({.kind = (a % 2 == 0) ? Agg::kMinDouble : Agg::kMaxDouble,
                       .meta_kind_byte = 3});
    }
    auto dk = JitGroupAggKernel::Compile(specs);
    ASSERT_TRUE(dk) << "width=" << width;
    for (const std::vector<double>& seq : {
             std::vector<double>{1.0, -0.0, +0.0},
             std::vector<double>{1.0, +0.0, -0.0, 2.0},
             std::vector<double>{-1.0, -0.0, +0.0},
             std::vector<double>{-1.0, +0.0, -0.0, -2.0},
         }) {
      std::vector<const int64_t*> cv(
          width, reinterpret_cast<const int64_t*>(seq.data()));
      std::vector<uint32_t> gids(seq.size(), 0);
      std::vector<JitGroupAggSlot> ref(width), got(width);
      std::vector<uint8_t> rtag(width, 0), gtag(width, 0);
      ASSERT_EQ(dk->Execute(gids.data(), seq.size(), cv.data(), nullptr,
                            ref.data(), rtag.data()),
                seq.size());
      ASSERT_EQ(dk->Execute(nullptr, seq.size(), cv.data(), nullptr, got.data(),
                            gtag.data()),
                seq.size());
      for (size_t a = 0; a < width; ++a) {
        EXPECT_EQ(got[a].count, ref[a].count);
        EXPECT_EQ(got[a].value, ref[a].value)
            << "width=" << width << " a=" << a;
        EXPECT_EQ(gtag[a], rtag[a]);
      }
    }
  }

  // Out-of-range JitStageAggKind must fail closed instead of indexing cur[-1].
  const JitGroupAggSpec bad_spec{.kind = static_cast<Agg>(99)};
  EXPECT_FALSE(JitGroupAggKernel::Compile(std::span(&bad_spec, 1)).has_value());
}

TEST(JitTest, C2Q6FusedSumDoubleIrAndK5bParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using Agg = JitStageAggKind;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  auto serialize_sum = [](const ExactF64Sum& s) {
    std::string out;
    s.Append(&out);
    return out;
  };
  auto bits = [](double v) { return std::bit_cast<uint64_t>(v); };

  // Q6-shape: shipdate >= d0 AND shipdate < d1 AND discount >= 0.05 AND
  // discount <= 0.07 AND quantity < 24 -> extendedprice * discount -> SUM.
  LambScalar q6_filter({{kInput, 0, 0, {}, ValueType::kDate},
                        {kFrameSlot, 0, 0, {}, ValueType::kDate},
                        {kBinary, 0, 1, kGreaterThanEquals, ValueType::kInt64},
                        {kFrameSlot, 1, 0, {}, ValueType::kDate},
                        {kBinary, 0, 3, kLessThan, ValueType::kInt64},
                        {kBinary, 2, 4, kAnd, ValueType::kInt64},
                        {kInput, 1, 0, {}, ValueType::kDouble},
                        {kFrameSlot, 2, 0, {}, ValueType::kDouble},
                        {kBinary, 6, 7, kGreaterThanEquals, ValueType::kInt64},
                        {kFrameSlot, 3, 0, {}, ValueType::kDouble},
                        {kBinary, 6, 9, kLessThanEquals, ValueType::kInt64},
                        {kBinary, 8, 10, kAnd, ValueType::kInt64},
                        {kBinary, 5, 11, kAnd, ValueType::kInt64},
                        {kInput, 2, 0, {}, ValueType::kDouble},
                        {kFrameSlot, 4, 0, {}, ValueType::kDouble},
                        {kBinary, 13, 14, kLessThan, ValueType::kInt64},
                        {kBinary, 12, 15, kAnd, ValueType::kInt64}});
  LambScalar q6_expr({{kInput, 0, 0, {}, ValueType::kDouble},
                      {kInput, 1, 0, {}, ValueType::kDouble},
                      {kBinary, 0, 1, kMultiply, ValueType::kDouble}});
  ASSERT_TRUE(q6_filter.Valid());
  ASSERT_TRUE(q6_expr.Valid());

  {
    IrDumpCapture dump;
    const uint64_t a_before =
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA);
    ASSERT_TRUE(JitInt64Kernels::CompileFusedSumDouble(q6_expr, &q6_filter));
    EXPECT_EQ(
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA) - a_before, 1U);
    const auto pres =
        dump.ReadMatching("tinylamb_fused_sum_double-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_fused_sum_double-", ".ll");
    ASSERT_EQ(pres.size(), 1U);
    ASSERT_EQ(opts.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "q6_fused.pre");
    ExpectCommonIrInvariants(opts[0], "q6_fused.ll");
    EXPECT_EQ(pres[0].find("!invariant.load"), std::string::npos);
    EXPECT_EQ(opts[0].find("!invariant.load"), std::string::npos);
    EXPECT_NE(opts[0].find("@tinylamb_fused_sum_double("), std::string::npos);
    EXPECT_TRUE(
        ExtractIrFunction(opts[0], "tinylamb_fused_sum_double_inner").empty());
    size_t fn_defs = 0;
    for (size_t p = 0; (p = opts[0].find("\ndefine ", p)) != std::string::npos;
         ++p) {
      ++fn_defs;
    }
    if (opts[0].starts_with("define ")) ++fn_defs;
    EXPECT_EQ(fn_defs, 1U) << "expected single fused function in .ll";
    EXPECT_TRUE(HasFixedVectorType(opts[0]));
    EXPECT_NE(pres[0].find("llvm.loop.vectorize.enable"), std::string::npos);
    EXPECT_NE(pres[0].find("i1 false"), std::string::npos);
    EXPECT_NE(pres[0].find("@TinylambExactAddWindow3("), std::string::npos);
    for (const auto& blk : ParseIrBlocks(pres[0])) {
      if (blk.label.starts_with("simd.prj") || blk.label.starts_with("l10.b")) {
        EXPECT_EQ(blk.body.find("@TinylambExactAddBits("), std::string::npos)
            << blk.label << "\n"
            << blk.body;
      }
      if (blk.label.starts_with("simd.flt") ||
          blk.label.starts_with("simd.prj") || blk.label.starts_with("l10.b")) {
        EXPECT_EQ(std::find(blk.succs.begin(), blk.succs.end(), "overflow"),
                  blk.succs.end())
            << blk.label << "\n"
            << blk.body;
      }
    }
    const auto loop_stats = AnalyzeNaturalLoops(opts[0]);
    EXPECT_GE(loop_stats.loop_count, 1U);
  }

  auto fused = JitInt64Kernels::CompileFusedSumDouble(q6_expr, &q6_filter);
  ASSERT_TRUE(fused);
  const LambScalar plain_dbl({{kInput, 0, 0, {}, ValueType::kDouble}});
  auto fused_plain = JitInt64Kernels::CompileFusedSumDouble(plain_dbl, nullptr);
  ASSERT_TRUE(fused_plain);
  const std::vector<JitGroupAggSpec> sum_d_spec = {
      {.kind = Agg::kSumDouble, .nullable = true, .lazy_exact_f64 = false}};
  auto ga_sum_d = JitGroupAggKernel::Compile(sum_d_spec);
  ASSERT_TRUE(ga_sum_d);

  // Q6 bit-exact parity across lengths and NULL patterns (including Tier D).
  std::optional<JitInt64Kernels> fused_d;
  {
    const ScopedTier force_d(Tier::kTierD);
    fused_d = JitInt64Kernels::CompileFusedSumDouble(q6_expr, &q6_filter);
    ASSERT_TRUE(fused_d);
  }
  const int64_t flits[] = {1000, 1365, std::bit_cast<int64_t>(0.05),
                           std::bit_cast<int64_t>(0.07),
                           std::bit_cast<int64_t>(24.0)};
  for (size_t n : {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
                   size_t{1023}, size_t{1024}, size_t{1025}, size_t{2050}}) {
    const size_t cap = std::max<size_t>(n, 1);
    std::vector<int64_t> dates(cap);
    std::vector<double> disc(cap), qty(cap), price(cap);
    std::vector<uint64_t> n_date((cap + 63U) / 64U, 0);
    std::vector<uint64_t> n_price((cap + 63U) / 64U, 0);
    ExactF64Sum ref;
    uint64_t ref_matched = 0;
    for (size_t i = 0; i < n; ++i) {
      dates[i] = 950 + static_cast<int64_t>(i % 500U);
      disc[i] = 0.04 + 0.01 * static_cast<double>(i % 5U);
      qty[i] = 10.0 + static_cast<double>(i % 20U);
      price[i] = 100.0 + static_cast<double>((i * 7U) % 97U) * 0.25;
      if (i % 13U == 0) n_date[i / 64U] |= uint64_t{1} << (i % 64U);
      if (i % 17U == 0) n_price[i / 64U] |= uint64_t{1} << (i % 64U);
      const bool d_null = (i % 13U == 0);
      const bool p_null = (i % 17U == 0);
      if (!d_null && dates[i] >= 1000 && dates[i] < 1365 && disc[i] >= 0.05 &&
          disc[i] <= 0.07 && qty[i] < 24.0) {
        ++ref_matched;
        if (!p_null) ref.Add(price[i] * disc[i]);
      }
    }
    const LambScalar::Input fins[] = {
        {dates.data(), n_date.data()},
        {disc.data(), nullptr},
        {qty.data(), nullptr},
    };
    const LambScalar::Input eins[] = {
        {price.data(), n_price.data()},
        {disc.data(), nullptr},
    };
    ExactF64Sum got_a, got_d;

    const uint64_t ma =
        fused->RunFusedSumDouble(eins, nullptr, n, &got_a, fins, flits);
    const uint64_t md =
        fused_d->RunFusedSumDouble(eins, nullptr, n, &got_d, fins, flits);

    EXPECT_EQ(ma, ref_matched) << "n=" << n;
    EXPECT_EQ(md, ref_matched) << "n=" << n;
    EXPECT_EQ(bits(got_a.Round()), bits(ref.Round())) << "n=" << n;
    EXPECT_EQ(bits(got_d.Round()), bits(ref.Round())) << "n=" << n;
    EXPECT_EQ(got_a.InfiniteInput(), ref.InfiniteInput()) << "n=" << n;
    EXPECT_EQ(bits(got_a.RoundWith(1e-20)), bits(ref.RoundWith(1e-20)))
        << "n=" << n;
  }

  // Edge values: window boundaries (2^-30, 2^34), dynamic w0=20/40, clamped
  // w0=0/99, all -0.0, mixed ±0.0, exact cancellation, NaN, ±Inf, subnormals,
  // and oow replay (verifying 0 double-add).
  const std::vector<std::vector<double>> edge_seqs = {
      {-0.0, -0.0, -0.0},
      {-0.0, +0.0, -0.0},
      {1.0, -1.0, -0.0},
      {std::ldexp(1.0, -30), std::ldexp(1.0, 34), 1.5, -1.5},
      {std::ldexp(1.0, -31), std::ldexp(1.0, 35), 2.0, 1.0},
      {std::numeric_limits<double>::denorm_min(), 1.0,
       -std::numeric_limits<double>::denorm_min()},
      {std::numeric_limits<double>::infinity(), 1.0, -2.0},
      {-std::numeric_limits<double>::infinity(), 1.0},
      {std::numeric_limits<double>::quiet_NaN(), 1.0, 2.0},
  };
  for (const auto& seq : edge_seqs) {
    for (int32_t w0 : {0, 20, 31, 40, 99}) {
      ExactF64Sum ref, got_f, got_ga;
      for (double v : seq) ref.Add(v);
      const LambScalar::Input in{seq.data(), nullptr};
      const int64_t* cv[] = {reinterpret_cast<const int64_t*>(seq.data())};
      const uint64_t no_null = 0;
      const uint64_t* cn[] = {&no_null};
      JitGroupAggSlot slot{0, {std::bit_cast<int64_t>(&got_ga)}, 0};
      uint8_t tag = 5;

      ASSERT_EQ(fused_plain->RunFusedSumDouble(&in, nullptr, seq.size(), &got_f,
                                               nullptr, nullptr, w0),
                seq.size());
      ASSERT_EQ(ga_sum_d->Execute(nullptr, seq.size(), cv, cn, &slot, &tag),
                seq.size());

      EXPECT_EQ(bits(got_f.Round()), bits(ref.Round())) << "w0=" << w0;
      EXPECT_EQ(bits(got_ga.Round()), bits(ref.Round())) << "w0=" << w0;
      EXPECT_EQ(got_f.InfiniteInput(), ref.InfiniteInput()) << "w0=" << w0;
      EXPECT_EQ(got_ga.InfiniteInput(), ref.InfiniteInput()) << "w0=" << w0;
      EXPECT_EQ(bits(got_f.RoundWith(1e-20)), bits(ref.RoundWith(1e-20)))
          << "w0=" << w0;
      EXPECT_EQ(bits(got_ga.RoundWith(1e-20)), bits(ref.RoundWith(1e-20)))
          << "w0=" << w0;
    }
  }

  // Unaligned offset = 63 bitmap straddle in JitGroupAggKernel K5b path.
  {
    std::vector<double> vals(130);
    std::vector<uint64_t> nulls((vals.size() + 63U) / 64U, 0);
    for (size_t i = 0; i < vals.size(); ++i) {
      vals[i] = static_cast<double>(i + 1) * 0.5;
      if (i == 63 || i == 64 || i == 127 || i == 128)
        nulls[i / 64U] |= uint64_t{1} << (i % 64U);
    }
    const size_t off = 63;
    const size_t cnt = 67;
    ExactF64Sum ref, got_s, got_g;
    for (size_t i = 0; i < cnt; ++i) {
      const size_t row = off + i;
      if ((nulls[row / 64U] & (uint64_t{1} << (row % 64U))) == 0)
        ref.Add(vals[row]);
    }
    std::vector<uint32_t> gids(cnt, 0);
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(vals.data())};
    const uint64_t* cn[] = {nulls.data()};
    JitGroupAggSlot s_slot{0, {std::bit_cast<int64_t>(&got_s)}, 0};
    JitGroupAggSlot g_slot{0, {std::bit_cast<int64_t>(&got_g)}, 0};
    uint8_t s_tag = 5, g_tag = 5;

    ASSERT_EQ(
        ga_sum_d->Execute(nullptr, cnt, cv, cn, &s_slot, &s_tag, nullptr, off),
        cnt);
    ASSERT_EQ(ga_sum_d->Execute(gids.data(), cnt, cv, cn, &g_slot, &g_tag,
                                nullptr, off),
              cnt);

    EXPECT_EQ(s_slot.count, g_slot.count);
    EXPECT_EQ(bits(got_s.Round()), bits(ref.Round()));
    EXPECT_EQ(bits(got_g.Round()), bits(ref.Round()));
  }

  // SQL error atomicity: failing expression leaves `*dst` intact, and an error
  // on a rejected filter row is suppressed.
  {
    const LambScalar err_expr({{kInput, 0, 0, {}, ValueType::kDouble},
                               {kInput, 1, 0, {}, ValueType::kDouble},
                               {kBinary, 0, 1, kDivide, ValueType::kDouble}});
    const LambScalar err_flt({{kInput, 0, 0, {}, ValueType::kInt64},
                              {kImm, 0, 0, {}, ValueType::kInt64},
                              {kBinary, 0, 1, kGreaterThan, ValueType::kInt64}},
                             {}, {}, {}, {0});
    ASSERT_TRUE(err_expr.Valid());
    ASSERT_TRUE(err_flt.Valid());
    auto ek = JitInt64Kernels::CompileFusedSumDouble(err_expr, &err_flt);
    ASSERT_TRUE(ek);
    const int64_t keep_flags[] = {0, 1, 1};
    const double num[] = {1.0, 4.0, 6.0};
    const double den[] = {0.0, 2.0, 3.0};
    const LambScalar::Input fin{keep_flags, nullptr};
    const LambScalar::Input eins[] = {{num, nullptr}, {den, nullptr}};
    ExactF64Sum dst;
    dst.Add(10.0);
    const std::string before = serialize_sum(dst);

    ASSERT_EQ(ek->RunFusedSumDouble(eins, nullptr, 3, &dst, &fin, nullptr), 2U);
    EXPECT_EQ(bits(dst.Round()), bits(14.0));

    const double bad_den[] = {0.0, 2.0, 0.0};
    const LambScalar::Input bad_eins[] = {{num, nullptr}, {bad_den, nullptr}};
    const std::string before_err = serialize_sum(dst);
    EXPECT_EQ(ek->RunFusedSumDouble(bad_eins, nullptr, 3, &dst, &fin, nullptr),
              UINT64_MAX);
    EXPECT_EQ(serialize_sum(dst), before_err);
    EXPECT_NE(before, before_err);
  }

  // Wide OOM under tight QueryMemoryGrant leaves `*dst` intact on both tile 0
  // and tile 1.
  {
    auto& budget = ProcessMemoryBudget::Global();
    QueryMemoryCoordinator coordinator(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(1U << 20));
    ASSERT_FALSE(grant.Unlimited());
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &grant);
    QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);

    const std::vector<double> two_tiles(1100, 1.5);
    const LambScalar::Input in{two_tiles.data(), nullptr};
    const double seed = std::numeric_limits<double>::denorm_min();
    for (size_t tile_case : {size_t{0}, size_t{1}}) {
      ExactF64Sum dst;
      for (int i = 0; i < 1023; ++i) dst.Add(seed);
      const std::string before = serialize_sum(dst);
      std::vector<double> buf = two_tiles;
      if (tile_case == 1) {
        // Tile 0 holds 1024 zeros (no Wide allocation); tile 1 triggers Wide.
        std::fill(buf.begin(), buf.begin() + 1024, 0.0);
      }
      const LambScalar::Input t_in{buf.data(), nullptr};
      ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));

      const uint64_t res = fused_plain->RunFusedSumDouble(
          &t_in, nullptr, buf.size(), &dst, nullptr, nullptr, 31);

      EXPECT_EQ(res, UINT64_MAX) << "tile_case=" << tile_case;
      EXPECT_EQ(serialize_sum(dst), before) << "tile_case=" << tile_case;
      blocker.ReleaseAll();
    }
    ExactF64Sum ok_dst;
    EXPECT_EQ(fused_plain->RunFusedSumDouble(&in, nullptr, two_tiles.size(),
                                             &ok_dst, nullptr, nullptr),
              two_tiles.size());
    EXPECT_EQ(bits(ok_dst.Round()), bits(two_tiles.size() * 1.5));

    // Wide OOM during dst->Merge(local) must leave dst value and flags intact
    // (local holds inline 1e100 + kNan with zero Wide allocation).
    ExactF64Sum merge_dst;
    merge_dst.Add(1.0);
    const std::string before_merge = serialize_sum(merge_dst);
    const std::array<double, 2> far_nan{
        1e100, std::numeric_limits<double>::quiet_NaN()};
    const LambScalar::Input far_in{far_nan.data(), nullptr};
    ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));

    EXPECT_EQ(fused_plain->RunFusedSumDouble(&far_in, nullptr, far_nan.size(),
                                             &merge_dst, nullptr, nullptr, 31),
              UINT64_MAX);
    EXPECT_EQ(bits(merge_dst.Round()), bits(1.0));
    EXPECT_EQ(serialize_sum(merge_dst), before_merge);
    blocker.ReleaseAll();
  }
}

TEST(JitTest, C2M1TierAL10Word64SkipAndDivMagicReplay) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using Tier = jit_detail::JitCompileTier;

  LambScalar filter({{kInput, 0, 0, {}, ValueType::kInt64},
                     {kImm, 0, 0, {}, ValueType::kInt64},
                     {kBinary, 0, 1, kGreaterThan, ValueType::kInt64}},
                    {}, {}, {}, {0});
  LambScalar proj({{kInput, 0, 0, {}, ValueType::kInt64},
                   {kImm, 0, 0, {}, ValueType::kInt64},
                   {kBinary, 0, 1, kAdd, ValueType::kInt64}},
                  {}, {}, {}, {10});
  ASSERT_TRUE(filter.Valid());
  ASSERT_TRUE(proj.Valid());
  const LambScalar* progs[] = {&proj};
  StageProgram stage = StageProgram::Build(&filter, progs);
  PlanStageRegions(stage);
  ASSERT_TRUE(stage.rof_planned);

  std::optional<JitInt64Kernels> kernel;
  {
    IrDumpCapture dump;
    const uint64_t a_before =
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA);
    kernel = JitInt64Kernels::CompileStage(progs, &filter, {}, {}, &stage);
    ASSERT_TRUE(kernel);
    EXPECT_EQ(
        jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA) - a_before, 1U);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pres.size(), 1U);
    ASSERT_EQ(opts.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "l10_stage.pre");
    ExpectCommonIrInvariants(opts[0], "l10_stage.ll");
    EXPECT_EQ(pres[0].find("!invariant.load"), std::string::npos);
    EXPECT_TRUE(HasFixedVectorType(opts[0]));
    EXPECT_NE(pres[0].find("llvm.loop.vectorize.enable"), std::string::npos);
    EXPECT_NE(pres[0].find("l10.skip:"), std::string::npos);
    EXPECT_NE(pres[0].find("l10.all:"), std::string::npos);
    EXPECT_NE(pres[0].find("l10.mix:"), std::string::npos);
  }

  // All-zero 64-row block with nullptr projection column proves l10.skip never
  // dereferences projection inputs.
  {
    const std::vector<int64_t> flt_col(64, -1);
    int64_t out[64]{};
    uint64_t nf[1]{};
    uint32_t rows[64]{};
    const LambScalar::Input fin{flt_col.data(), nullptr};
    const LambScalar::Input pin{nullptr, nullptr};
    const LambScalar::Output outputs[] = {
        {&pin, nullptr, out, nf},
    };

    EXPECT_EQ(kernel->RunStage(outputs, nullptr, 64, &fin, nullptr, rows), 0U);
  }
  {
    // Also exercise unaligned all-pass SIMD block straddling a 64-bit word
    // boundary (block 0 emits 60 rows via l10.mix, block 1 emits 64 via
    // l10.all at cursor=60, straddling words 0 and 1) and verify trailing bits
    // are zeroed even when the output bitmap starts filled with all-1s.
    const std::vector<int64_t> flt_col(128, 1);
    std::vector<int64_t> pcol(128);
    std::vector<uint64_t> f_nulls(2, 0);
    std::vector<uint64_t> p_nulls(2, 0);
    std::vector<int64_t> out(128, 0);
    std::vector<uint64_t> nf(2, ~uint64_t{0});
    std::vector<uint32_t> rows(128, 0);
    auto fc = flt_col;
    for (size_t i = 60; i < 64; ++i) fc[i] = -1;
    for (size_t i = 0; i < 128; ++i) pcol[i] = static_cast<int64_t>(i);
    p_nulls[0] = uint64_t{1} << 5;
    p_nulls[1] = (uint64_t{1} << 0) | (uint64_t{1} << 7);  // out idx 60 & 67
    const LambScalar::Input fin{fc.data(), f_nulls.data()};
    const LambScalar::Input pin{pcol.data(), p_nulls.data()};
    const LambScalar::Output outputs[] = {
        {&pin, nullptr, out.data(), nf.data()}};
    ASSERT_EQ(
        kernel->RunStage(outputs, nullptr, 128, &fin, nullptr, rows.data()),
        124U);
    EXPECT_EQ(nf[0], (uint64_t{1} << 5) | (uint64_t{1} << 60));
    EXPECT_EQ(nf[1], uint64_t{1} << 3);
    EXPECT_EQ(rows[60], 64U);
    EXPECT_EQ(rows[123], 127U);
    EXPECT_EQ(out[123], 137);
  }

  // Mixed pass counts (0, 1, 8, 9, 63, 64) and lengths across 64-row blocks.
  for (size_t n : {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
                   size_t{127}, size_t{128}, size_t{129}}) {
    for (size_t pass_target :
         {size_t{0}, size_t{1}, size_t{8}, size_t{9}, size_t{63}, size_t{64}}) {
      const size_t cap = std::max<size_t>(n, 1);
      std::vector<int64_t> fc(cap, -1), pc(cap, 0), out(cap, 0);
      std::vector<uint64_t> nf((cap + 63U) / 64U, 9);
      std::vector<uint32_t> rows(cap, 0);
      size_t expected = 0;
      for (size_t i = 0; i < n; ++i) {
        pc[i] = static_cast<int64_t>(i * 3);
        if ((i % 64U) < pass_target) {
          fc[i] = 1;
          ++expected;
        }
      }
      const LambScalar::Input fin{fc.data(), nullptr};
      const LambScalar::Input pin{pc.data(), nullptr};
      const LambScalar::Output outputs[] = {
          {&pin, nullptr, out.data(), nf.data()}};

      ASSERT_EQ(
          kernel->RunStage(outputs, nullptr, n, &fin, nullptr, rows.data()),
          expected)
          << "n=" << n << " pass=" << pass_target;
      size_t k = 0;
      for (size_t i = 0; i < n; ++i) {
        if (fc[i] > 0) {
          ASSERT_LT(k, expected);
          EXPECT_EQ(rows[k], static_cast<uint32_t>(i));
          EXPECT_EQ(out[k], pc[i] + 10);
          EXPECT_EQ((nf[k >> 6] >> (k & 63U)) & 1U, 0U);
          ++k;
        }
      }
    }
  }

  // kDivMagicI64 word 1 with kDerivedErrReplay must trigger UINT64_MAX even
  // inside IFERROR (both scalar and SIMD dense).
  {
    LambScalar div_iferr;
    div_iferr.code = {
        {kInput, 0, 0, {}, ValueType::kInt64},
        {kFrameSlot, 0, 0, {}, ValueType::kInt64},
        LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kDivMagicI64, 0,
                                      0, ValueType::kInt64),
        {kBinary, 0, 1, kModulo, ValueType::kInt64},
        {kImm, 0, 0, {}, ValueType::kInt64},
        {kIfError, 3, 4, {}, ValueType::kInt64},
    };
    div_iferr.imm_words = {99};
    div_iferr.SyncSlotCounts();
    ASSERT_TRUE(div_iferr.Valid());
    for (bool rof : {false, true}) {
      const LambScalar* dp[] = {&div_iferr};
      StageProgram sp = StageProgram::Build(nullptr, dp);
      if (rof) PlanStageRegions(sp);
      auto dk = JitInt64Kernels::CompileStage(div_iferr, nullptr, {}, &sp);
      ASSERT_TRUE(dk) << "rof=" << rof;
      std::vector<int64_t> xs(64, 17);
      std::vector<int64_t> out(64, 0);
      std::vector<uint64_t> nf(1, 0);
      const LambScalar::Input in{xs.data(), nullptr};
      int64_t lits[3] = {
          3, 0,
          static_cast<int64_t>(uint64_t{LambScalar::kDerivedErrReplay}
                               << LambScalar::kDivMagicErrShift)};
      EXPECT_EQ(
          dk->RunStage(&in, lits, nullptr, xs.size(), out.data(), nf.data()),
          UINT64_MAX)
          << "rof=" << rof;
    }
  }

  // CAST(... AS BOOL) through eval_vec (64-row SIMD block).
  {
    LambScalar::Inst int_to_bool(kCast, 0, 0, {}, ValueType::kInt64);
    int_to_bool.predicate_result = true;
    const LambScalar cast_i2b(
        {{kInput, 0, 0, {}, ValueType::kInt64}, int_to_bool});
    LambScalar::Inst dbl_to_bool(kCast, 0, 0, {}, ValueType::kInt64);
    dbl_to_bool.predicate_result = true;
    const LambScalar cast_d2b(
        {{kInput, 0, 0, {}, ValueType::kDouble}, dbl_to_bool});
    ASSERT_TRUE(cast_i2b.Valid());
    ASSERT_TRUE(cast_d2b.Valid());
    const LambScalar* pi[] = {&cast_i2b};
    const LambScalar* pd[] = {&cast_d2b};
    StageProgram spi = StageProgram::Build(nullptr, pi);
    StageProgram spd = StageProgram::Build(nullptr, pd);
    PlanStageRegions(spi);
    PlanStageRegions(spd);
    auto ki = JitInt64Kernels::CompileStage(cast_i2b, nullptr, {}, &spi);
    auto kd = JitInt64Kernels::CompileStage(cast_d2b, nullptr, {}, &spd);
    ASSERT_TRUE(ki);
    ASSERT_TRUE(kd);

    std::vector<int64_t> iv(64, 5);
    iv[0] = 0;
    std::vector<int64_t> io(64, -1);
    std::vector<uint64_t> inf(1, 9);
    const LambScalar::Input iin{iv.data(), nullptr};
    ASSERT_EQ(ki->RunStage(&iin, nullptr, nullptr, 64, io.data(), inf.data()),
              64U);
    EXPECT_EQ(io[0], 0);
    EXPECT_EQ(io[1], 1);
    EXPECT_EQ(inf[0], 0U);

    std::vector<double> dv(64, 0.2);
    dv[0] = 0.0;
    dv[1] = -0.0;
    dv[2] = 2.0;
    dv[3] = std::numeric_limits<double>::quiet_NaN();
    dv[4] = 1e30;
    std::vector<int64_t> d_out(64, -1);
    std::vector<uint64_t> dnf(1, 9);
    const LambScalar::Input din{dv.data(), nullptr};
    ASSERT_EQ(
        kd->RunStage(&din, nullptr, nullptr, 64, d_out.data(), dnf.data()),
        64U);
    EXPECT_EQ(d_out[0], 0);
    EXPECT_EQ(d_out[1], 0);
    EXPECT_EQ(d_out[2], 1);
    EXPECT_EQ(d_out[3], 1);
    EXPECT_EQ(d_out[4], 1);
    EXPECT_EQ(d_out[5], 1);
    EXPECT_EQ(dnf[0], 0U);
  }

  // SAFE_CAST(1 / 0 AS DOUBLE) must propagate child SQL error through eval_vec.
  {
    const LambScalar sc_err(
        {{kInput, 0, 0, {}, ValueType::kInt64},
         {kInput, 1, 0, {}, ValueType::kInt64},
         LambScalar::Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {},
                          ScalarFunctionId::kDiv, 2),
         {kSafeCast, 2, 0, {}, ValueType::kDouble}});
    ASSERT_TRUE(sc_err.Valid());
    const LambScalar* sp_arr[] = {&sc_err};
    StageProgram sp = StageProgram::Build(nullptr, sp_arr);
    PlanStageRegions(sp);
    auto ks = JitInt64Kernels::CompileStage(sc_err, nullptr, {}, &sp);
    ASSERT_TRUE(ks);
    std::vector<int64_t> num(64, 1), den(64, 1), out(64, 0);
    std::vector<uint64_t> nf(1, 0);
    den[3] = 0;
    const LambScalar::Input ins[] = {{num.data(), nullptr},
                                     {den.data(), nullptr}};
    EXPECT_EQ(ks->RunStage(ins, nullptr, nullptr, 64, out.data(), nf.data()),
              UINT64_MAX);
  }

  // rof_planned = true with !columns.empty() (links.sources) must fall back
  // cleanly off explicit SIMD without throwing std::out_of_range or crashing.
  {
    const LambScalar f_col({{kInput, 0, 0, {}, ValueType::kInt64},
                            {kImm, 0, 0, {}, ValueType::kInt64},
                            {kBinary, 0, 1, kGreaterThan, ValueType::kInt64}},
                           {}, {}, {}, {0});
    const LambScalar p_col({{kInput, 0, 0, {}, ValueType::kInt64},
                            {kImm, 0, 0, {}, ValueType::kInt64},
                            {kBinary, 0, 1, kAdd, ValueType::kInt64}},
                           {}, {}, {}, {7});
    ASSERT_TRUE(f_col.Valid());
    ASSERT_TRUE(p_col.Valid());
    const LambScalar* ps[] = {&p_col};
    const size_t f_cols[] = {0};
    const size_t p_cols[] = {0};
    const std::span<const size_t> cols[] = {f_cols, p_cols};
    StageProgram sp = StageProgram::Build(&f_col, ps);
    PlanStageRegions(sp);
    ASSERT_TRUE(sp.rof_planned);
    auto kc = JitInt64Kernels::CompileStage(ps, &f_col, cols, {}, &sp);
    ASSERT_TRUE(kc);
    std::vector<int64_t> xs(64), out(64, 0);
    std::vector<uint64_t> nf(1, 9);
    std::vector<uint32_t> rows(64, 0);
    for (size_t i = 0; i < 64; ++i) xs[i] = static_cast<int64_t>(i) - 10;
    const LambScalar::Input in{xs.data(), nullptr};
    const LambScalar::Output outs[] = {{&in, nullptr, out.data(), nf.data()}};
    const uint64_t m =
        kc->RunStage(outs, nullptr, 64, &in, nullptr, rows.data());
    ASSERT_EQ(m, 53U);
    for (uint64_t k = 0; k < m; ++k) {
      EXPECT_EQ(rows[k], static_cast<uint32_t>(k + 11));
      EXPECT_EQ(out[k], static_cast<int64_t>(k + 1 + 7));
      EXPECT_EQ((nf[0] >> k) & 1U, 0U);
    }
  }
}

TEST(JitTest, C2StageOptGuardsAndTierParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  const LambScalar add_stage({{kInput, 0, 0, {}, ValueType::kInt64},
                              {kInput, 1, 0, {}, ValueType::kInt64},
                              {kBinary, 0, 1, kAdd, ValueType::kInt64}});
  ASSERT_TRUE(add_stage.Valid());

  ZoneMap zm;
  zm.AddIntRange(0, 100, 10);
  const std::array<Guard<const ZoneMap*>, 2> zms{Guard<const ZoneMap*>{&zm},
                                                 Guard<const ZoneMap*>{&zm}};
  StageInputGuards guards;
  guards.zone_maps = zms;

  std::optional<JitInt64Kernels> guarded_k, unguarded_k, d_guarded_k;
  {
    IrDumpCapture dump;
    guarded_k =
        JitInt64Kernels::CompileStage(add_stage, nullptr, {}, nullptr, &guards);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_EQ(pres[0].find("sadd.with.overflow"), std::string::npos);
  }
  {
    IrDumpCapture dump;
    unguarded_k = JitInt64Kernels::CompileStage(add_stage);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("sadd.with.overflow"), std::string::npos);
  }
  {
    IrDumpCapture dump;
    const ScopedTier force_d(Tier::kTierD);
    d_guarded_k =
        JitInt64Kernels::CompileStage(add_stage, nullptr, {}, nullptr, &guards);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("sadd.with.overflow"), std::string::npos);
  }
  ASSERT_TRUE(guarded_k);
  ASSERT_TRUE(unguarded_k);
  ASSERT_TRUE(d_guarded_k);
  {
    const int64_t a_ok = 40, b_ok = 55;
    const LambScalar::Input in_ok[] = {{&a_ok, nullptr}, {&b_ok, nullptr}};
    int64_t out = 0;
    uint64_t nf = 1;
    ASSERT_EQ(guarded_k->RunStage(in_ok, nullptr, nullptr, 1, &out, &nf), 1U);
    EXPECT_EQ(out, 95);
    EXPECT_EQ(nf, 0U);

    const int64_t a_ovf = INT64_MAX, b_ovf = 1;
    const LambScalar::Input in_ovf[] = {{&a_ovf, nullptr}, {&b_ovf, nullptr}};
    EXPECT_EQ(unguarded_k->RunStage(in_ovf, nullptr, nullptr, 1, &out, &nf),
              UINT64_MAX);
    EXPECT_EQ(d_guarded_k->RunStage(in_ovf, nullptr, nullptr, 1, &out, &nf),
              UINT64_MAX);
  }

  // Guarded negation and DATE + 1 clamp/range elimination.
  {
    const LambScalar neg_stage(
        {{kInput, 0, 0, {}, ValueType::kInt64},
         {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kMinus}});
    const LambScalar date_add({{kInput, 0, 0, {}, ValueType::kDate},
                               {kImm, 0, 0, {}, ValueType::kInt64},
                               {kBinary, 0, 1, kAdd, ValueType::kDate}},
                              {}, {}, {}, {1});
    ZoneMap dzm;
    dzm.AddDateRange(0, 20000, 10);
    const std::array<Guard<const ZoneMap*>, 1> n_zms{
        Guard<const ZoneMap*>{&zm}};
    const std::array<Guard<const ZoneMap*>, 1> d_zms{
        Guard<const ZoneMap*>{&dzm}};
    StageInputGuards n_guards{.zone_maps = n_zms};
    StageInputGuards d_guards{.zone_maps = d_zms};

    {
      IrDumpCapture dump;
      ASSERT_TRUE(JitInt64Kernels::CompileStage(neg_stage, nullptr, {}, nullptr,
                                                &n_guards));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_EQ(pres[0].find("ssub.with.overflow"), std::string::npos);
    }
    {
      IrDumpCapture dump;
      ASSERT_TRUE(JitInt64Kernels::CompileStage(date_add, nullptr, {}, nullptr,
                                                &d_guards));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_EQ(pres[0].find("sadd.with.overflow"), std::string::npos);
      EXPECT_EQ(pres[0].find(std::to_string(kDateMaxDays)), std::string::npos);
    }
  }

  // InRangeHint (`x >= lo && x <= hi`) in both scalar and SIMD dense paths,
  // including NULLs, inverted bounds (lo > hi), and INT64_MIN/INT64_MAX.
  {
    const LambScalar in_range(
        {{kInput, 0, 0, {}, ValueType::kInt64},
         {kFrameSlot, 0, 0, {}, ValueType::kInt64},
         {kBinary, 0, 1, kGreaterThanEquals, ValueType::kInt64},
         {kFrameSlot, 1, 0, {}, ValueType::kInt64},
         {kBinary, 0, 3, kLessThanEquals, ValueType::kInt64},
         {kBinary, 2, 4, kAnd, ValueType::kInt64}});
    ASSERT_TRUE(in_range.Valid());
    const LambScalar* irp[] = {&in_range};
    StageProgram sp = StageProgram::Build(nullptr, irp);
    PlanStageRegions(sp);
    ASSERT_TRUE(sp.rof_planned);
    std::optional<JitInt64Kernels> k_a, k_d;
    {
      IrDumpCapture dump;
      k_a = JitInt64Kernels::CompileStage(in_range, nullptr, {}, &sp);
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_NE(pres[0].find("icmp ule <"), std::string::npos);
    }
    {
      IrDumpCapture dump;
      const ScopedTier force_d(Tier::kTierD);
      k_d = JitInt64Kernels::CompileStage(in_range, nullptr, {}, &sp);
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_NE(pres[0].find("icmp ule i64"), std::string::npos);
    }
    ASSERT_TRUE(k_a);
    ASSERT_TRUE(k_d);
    const std::vector<int64_t> base_xs = {INT64_MIN, -1, 0,        5,
                                          10,        11, INT64_MAX};
    // Run 71 rows (64-row SIMD block + 7-row scalar tail).
    std::vector<int64_t> xs(71, 0);
    std::vector<uint64_t> nmask(2, 0);
    for (size_t i = 0; i < xs.size(); ++i) {
      xs[i] = base_xs[i % base_xs.size()];
      if (i % base_xs.size() == 3) nmask[i / 64U] |= uint64_t{1} << (i % 64U);
    }
    const LambScalar::Input in{xs.data(), nmask.data()};
    for (const auto& bounds : std::vector<std::array<int64_t, 2>>{
             {0, 10}, {10, 0}, {INT64_MIN, INT64_MAX}}) {
      std::vector<int64_t> out_a(xs.size(), 0), out_d(xs.size(), 0);
      std::vector<uint64_t> nf_a((xs.size() + 63U) / 64U, 9),
          nf_d((xs.size() + 63U) / 64U, 9);
      ASSERT_EQ(k_a->RunStage(&in, bounds.data(), nullptr, xs.size(),
                              out_a.data(), nf_a.data()),
                xs.size());
      ASSERT_EQ(k_d->RunStage(&in, bounds.data(), nullptr, xs.size(),
                              out_d.data(), nf_d.data()),
                xs.size());
      for (size_t i = 0; i < xs.size(); ++i) {
        const bool is_null = (i % base_xs.size()) == 3;
        EXPECT_EQ((nf_a[i >> 6] >> (i & 63U)) & 1U, is_null ? 1U : 0U)
            << "i=" << i;
        EXPECT_EQ((nf_d[i >> 6] >> (i & 63U)) & 1U,
                  (nf_a[i >> 6] >> (i & 63U)) & 1U)
            << "i=" << i;
        if (!is_null) {
          const int64_t exp = (bounds[0] <= bounds[1] && xs[i] >= bounds[0] &&
                               xs[i] <= bounds[1])
                                  ? 1
                                  : 0;
          EXPECT_EQ(out_a[i], exp) << "i=" << i;
          EXPECT_EQ(out_d[i], exp) << "i=" << i;
        }
      }
    }
  }

  // Tier A vs Tier D parity across arithmetic, DATE, DIV/MOD, and sqrt
  // (length 71 exercises both <W x T> SIMD block and scalar tail).
  {
    const LambScalar expr_d_sqrt(
        {{kInput, 0, 0, {}, ValueType::kDouble},
         LambScalar::Inst(kCallBuiltin, 0, 0, {}, ValueType::kDouble, {},
                          ScalarFunctionId::kSqrt, 1)});
    const LambScalar expr_divmod(
        {{kInput, 0, 0, {}, ValueType::kInt64},
         {kImm, 0, 0, {}, ValueType::kInt64},
         LambScalar::Inst(kCallBuiltin, 0, 1, {}, ValueType::kInt64, {},
                          ScalarFunctionId::kDiv, 2)},
        {}, {}, {}, {7});
    const LambScalar expr_date({{kInput, 0, 0, {}, ValueType::kDate},
                                {kImm, 0, 0, {}, ValueType::kInt64},
                                {kBinary, 0, 1, kAdd, ValueType::kDate}},
                               {}, {}, {}, {5});
    auto check_pair = [&](const LambScalar& prog, const LambScalar::Input* ins,
                          size_t n) {
      const LambScalar* pp[] = {&prog};
      StageProgram sp = StageProgram::Build(nullptr, pp);
      PlanStageRegions(sp);
      ASSERT_TRUE(sp.rof_planned);
      auto ka = JitInt64Kernels::CompileStage(prog, nullptr, {}, &sp);
      std::optional<JitInt64Kernels> kd;
      {
        const ScopedTier force_d(Tier::kTierD);
        kd = JitInt64Kernels::CompileStage(prog, nullptr, {}, &sp);
      }
      ASSERT_TRUE(ka);
      ASSERT_TRUE(kd);
      std::vector<int64_t> oa(n, 0), od(n, 0);
      std::vector<uint64_t> na((n + 63U) / 64U, 9), nd((n + 63U) / 64U, 9);
      ASSERT_EQ(ka->RunStage(ins, nullptr, nullptr, n, oa.data(), na.data()),
                n);
      ASSERT_EQ(kd->RunStage(ins, nullptr, nullptr, n, od.data(), nd.data()),
                n);
      EXPECT_EQ(na, nd);
      for (size_t i = 0; i < n; ++i) {
        if (((na[i >> 6] >> (i & 63U)) & 1U) == 0)
          EXPECT_EQ(oa[i], od[i]) << "i=" << i;
      }
    };
    std::vector<double> ds(71);
    std::vector<int64_t> is(71);
    std::vector<uint64_t> nm(2, 0);
    for (size_t i = 0; i < 71; ++i) {
      ds[i] = static_cast<double>(i) * 0.5;
      is[i] = static_cast<int64_t>(i) - 35;
      if (i % 11 == 0) nm[i / 64U] |= uint64_t{1} << (i % 64U);
    }
    const LambScalar::Input din{ds.data(), nm.data()};
    const LambScalar::Input iin{is.data(), nm.data()};
    check_pair(expr_d_sqrt, &din, ds.size());
    check_pair(expr_divmod, &iin, is.size());
    check_pair(expr_date, &iin, is.size());
    const LambScalar::Input add_ins[] = {{is.data(), nm.data()},
                                         {is.data(), nullptr}};
    check_pair(add_stage, add_ins, is.size());
  }
}

}  // namespace tinylamb
