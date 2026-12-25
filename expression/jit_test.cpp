/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit.hpp"

#include <algorithm>
#include <array>
#include <atomic>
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
#include <random>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__SSE2__)
#include <xmmintrin.h>
#endif

#include "common/constants.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/regex_guard.hpp"
#include "common/scope_exit.hpp"
#include "common/statement_deadline.hpp"
#include "common/test_util.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit_batch.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/stage_opt.hpp"
#include "expression/stage_program.hpp"
#include "expression/tier_c0.hpp"
#include "expression/unary_expression.hpp"
#include "expression/zone_map.hpp"
#include "gtest/gtest.h"
#include "table/fastlanes_bitpack.hpp"
#include "type/date.hpp"

namespace tinylamb {

static bool WarmGroupAgg(const std::optional<JitInt64Kernels>& k,
                         bool dense = false, bool single = false,
                         bool weighted = false,
                         const int64_t* const* col_vals = nullptr,
                         uint8_t* state_buf = nullptr) noexcept {
  if (!k.has_value() || k->AggLayout().record_bytes == 0) return false;
  std::vector<uint8_t> local_state;
  uint8_t* state = state_buf;
  if (state == nullptr) {
    local_state.assign(k->AggLayout().record_bytes, 0);
    state = local_state.data();
  }
  static constexpr int64_t kZero = 0;
  static constexpr uint64_t kZeroNull = 0;
  std::array<const int64_t*, 32> default_vals{};
  default_vals.fill(&kZero);
  std::array<const uint64_t*, 32> default_nulls{};
  default_nulls.fill(&kZeroNull);
  const int64_t* const* vals =
      col_vals != nullptr ? col_vals : default_vals.data();
  const uint32_t gid = 0;
  const uint32_t weight = 1;
  const int64_t dense_key = 0;
  uint32_t dense_gid = 0;
  JitInt64Kernels::GroupedAggStageArgs args{};
  args.gids = (dense || single) ? nullptr : &gid;
  args.col_vals = vals;
  args.col_nulls = default_nulls.data();
  args.multiplicities = weighted ? &weight : nullptr;
  args.state_buf = state;
  args.count = 1;
  args.dense_keys = dense ? &dense_key : nullptr;
  args.dense_gids = dense ? &dense_gid : nullptr;
  args.dense_span = dense ? 1U : 0U;
  return k->RunGroupedAggStage(args) == 1U;
}

static bool WarmStage(const std::optional<JitInt64Kernels>& k,
                      uint8_t variant = 0) noexcept {
  return k.has_value() && k->WarmStageVariantForTest(variant);
}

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
  DrainBackgroundTasksForTest();
  const ScopedEnvVar dump("TINYLAMB_JIT_DUMP_DIR", dir.string().c_str());
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const JitGroupAggSpec specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};

  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(AffineStage())));
  ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(specs)));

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
  // E10: reading a boxed NUMERIC input uses zero arena bytes (no per-row
  // arena leaf copy).
  LambScalar read_only{
      {{kInput, 0, 0, {}, ValueType::kNumeric}, {kIsError, 0}}};
  ASSERT_TRUE(read_only.Valid());
  ASSERT_TRUE(read_only.NeedsArena());
  auto read_kernel = JitInt64Kernels::CompileStage(read_only);
  ASSERT_TRUE(read_kernel);

  // An arena-allocating NUMERIC op (DIVIDE) still reports fatal OOM that
  // ISERROR cannot catch.
  LambScalar program{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BinaryOperation::kDivide, ValueType::kNumeric},
       {kIsError, 2}}};
  ASSERT_TRUE(program.Valid());
  ASSERT_TRUE(program.NeedsArena());
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  ASSERT_TRUE(WarmStage(kernel, /*variant=*/1));
  QueryMemoryCoordinator coordinator(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coordinator.AcquireGrant(1));
  LambStageArena arena(&grant);
  const Value cell = Value::Numeric(Numeric128::FromInt64(123));
  const Value denom = Value::Numeric(Numeric128::FromInt64(3));
  uint64_t missing = 1;
  const LambScalar::Input inputs[2]{{&cell, &missing}, {&denom, &missing}};
  int64_t bits{};
  uint64_t nulls{};
  auto run_read = [&] {
    return read_kernel->RunStage(inputs, nullptr, nullptr, 1, &bits, &nulls,
                                 nullptr, nullptr, nullptr, &arena);
  };
  auto run = [&] {
    return kernel->RunStage(inputs, nullptr, nullptr, 1, &bits, &nulls, nullptr,
                            nullptr, nullptr, &arena);
  };

  missing = 0;
  EXPECT_EQ(run_read(), 1U);
  EXPECT_EQ(bits, 0);
  EXPECT_EQ(grant.UsedBytes(), 0U);
  ASSERT_SUCCESS(arena.GetStatus());

  missing = 1;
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
  EXPECT_EQ(nulls[0], 0b0110U);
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
    EXPECT_EQ(nulls[0], 0U);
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

  EXPECT_EQ(missing[0], 0b0100U);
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
  std::vector<uint64_t> missing(1, 99);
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
  const uint64_t nulls = uint64_t{1} << 7;
  JitPackedInput inputs[] = {
      {{reinterpret_cast<const uint8_t*>(words), sizeof(words)}, 1, &nulls, 0},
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
  const uint64_t nulls = uint64_t{1} << 2;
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
        std::array{JitPackedInput{deltas, 0, &nulls, -1}}, 4, &threshold, rows);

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
  const uint64_t nulls = uint64_t{1} << 1;
  int64_t limit = INT64_MAX - 2;
  uint32_t rows[3]{};
  constexpr int64_t base = INT64_MAX / 2;

  JitPackedInput inputs[] = {{deltas, 0, &nulls, base}};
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
  DrainBackgroundTasksForTest();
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

TEST(JitTest, BatchProbeUsesPhysicalRowMappingAndBase) {
  FlatAoS16Slot slots[4]{};
  slots[HashSpec::Bucket(HashInt64(0), 3)] = {.key = 0, .head = 11};
  const int64_t input[] = {1, 0, -9};
  const uint32_t sel[] = {1, 0, 1, 0};
  size_t out[3]{};

  ProbeFlatAoS16Batch(slots, 3, input, sel, 1, 1, 3, out);

  EXPECT_EQ(out[0], 11U);
  EXPECT_EQ(out[1], SIZE_MAX);
  EXPECT_EQ(out[2], 11U);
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

  EXPECT_EQ(JitDefaultThresholdRows(), 1024U);
  EXPECT_EQ(JitEarlyPromotionRows(), 1024U);

  for (const char* bad : {"", "-1", " -1", "+100", " 100", "100x",
                          "99999999999999999999999999999999"}) {
    ASSERT_EQ(
        ::tinylamb::platform::SetEnv("TINYLAMB_JIT_THRESHOLD_ROWS", bad, 1), 0);
    ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS",
                                           bad, 1),
              0);
    EXPECT_EQ(JitDefaultThresholdRows(), 1024U) << "bad=" << bad;
    EXPECT_EQ(JitEarlyPromotionRows(), 1024U) << "bad=" << bad;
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
  JitPackedInput columns[] = {{bytes, 1, &null_mask, INT64_MIN}};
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
  const uint64_t nulls = 1ULL;
  columns[0].nulls = &nulls;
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
  const uint64_t nulls = uint64_t{1} << 2;
  const int64_t values[] = {1, -1};
  uint8_t entries[sizeof(values)];
  std::memcpy(entries, values, sizeof(values));
  inputs.back() = {codes, 0, &nulls, 0};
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
  const uint64_t null_a = uint64_t{1} << 1;
  const uint64_t null_b = uint64_t{1} << 3;
  const int64_t values[] = {1, 4, 7};
  uint8_t dict[sizeof(values)];
  std::memcpy(dict, values, sizeof(values));
  JitPackedInput inputs[] = {{a, 1, &null_a, -5}, {b, 2, &null_b, 0, dict}};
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
  inputs[1].nulls = &null_b;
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
      const uint64_t nulls = uint64_t{1} << 1;
      const auto last =
          std::bit_cast<int64_t>(static_cast<uint64_t>(base) + codes.back());
      EXPECT_EQ(kernel->RunPackedSelection(
                    std::array{JitPackedInput{
                        packed, static_cast<uint32_t>(codes.size() - 2), &nulls,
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
  const uint64_t nulls = uint64_t{1} << 2;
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

    JitPackedInput inputs[] = {{codes, 1, &nulls, 0}};
    EXPECT_EQ(direct->RunPackedSelection(inputs, 5, &target, rows), 0U);
    inputs[0] = {codes, 1, &nulls, 9, entries};
    ASSERT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows), 2U);
    EXPECT_EQ(rows[0], 0U);
    EXPECT_EQ(rows[1], 4U);
    inputs[0] = {codes, 1, nullptr, 0, entries};
    EXPECT_EQ(indirect->RunPackedSelection(inputs, 5, &target, rows),
              UINT64_MAX);
    inputs[0].nulls = &nulls;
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
  const uint64_t nulls = 0b11ULL;
  uint32_t rows[3]{};

  JitPackedInput inputs[] = {{{}, 7, &nulls, 0}};
  ASSERT_EQ(kernel->RunPackedSelection(inputs, 2, nullptr, rows), 2U);
  EXPECT_EQ(rows[0], 0U);
  EXPECT_EQ(rows[1], 1U);
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 3, nullptr, rows), UINT64_MAX);
  const uint8_t one_entry[8]{};
  inputs[0].dictionary = one_entry;
  EXPECT_EQ(kernel->RunPackedSelection(inputs, 3, nullptr, rows), 2U);
}

TEST(JitTest, StageFilterProjectSelectedRowErrorSemantics) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Op = BinaryOperation;
  const auto condition = PredicateStage(Op::kLessThan);
  auto add = JitInt64Kernels::CompileStage(AffineStage(), &condition);
  ASSERT_TRUE(add);
  const std::array<int64_t, 4> xs{0, 3, 0, 4};
  std::array<uint32_t, 4> rows{};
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

namespace {

struct AggStateBuf {
  AggStateLayout layout;
  std::vector<uint64_t> words;

  explicit AggStateBuf(const AggStateLayout& l, size_t groups = 1)
      : layout(l),
        words((groups * static_cast<size_t>(l.record_bytes) + 7U) / 8U, 0) {}
  explicit AggStateBuf(std::span<const JitGroupAggSpec> specs,
                       size_t groups = 1)
      : AggStateBuf(AggStateLayout::Build(specs), groups) {}

  uint8_t* data() noexcept { return reinterpret_cast<uint8_t*>(words.data()); }
  const uint8_t* data() const noexcept {
    return reinterpret_cast<const uint8_t*>(words.data());
  }
  uint8_t* Group(size_t g) noexcept { return data() + g * layout.record_bytes; }
  const uint8_t* Group(size_t g) const noexcept {
    return data() + g * layout.record_bytes;
  }
  bool NonEmpty(size_t g, size_t a) const noexcept {
    const auto& f = layout.fields[a];
    if (f.has_count)
      return AggStateLayout::LoadI64(Group(g), f.count_offset) > 0;
    return AggStateLayout::TestBit(Group(g), layout.non_empty_offset,
                                   f.non_empty_bit);
  }
  void SetNonEmpty(size_t g, size_t a) noexcept {
    const auto& f = layout.fields[a];
    if (f.needs_non_empty_bit) {
      AggStateLayout::SetBit(Group(g), layout.non_empty_offset,
                             f.non_empty_bit);
    }
  }
  int64_t Count(size_t g, size_t a) const noexcept {
    const auto& f = layout.fields[a];
    return f.has_count ? AggStateLayout::LoadI64(Group(g), f.count_offset)
                       : (NonEmpty(g, a) ? 1 : 0);
  }
  void SetCount(size_t g, size_t a, int64_t c) {
    const auto& f = layout.fields[a];
    ASSERT_TRUE(f.has_count) << "SetCount on field without count: " << a;
    AggStateLayout::StoreI64(Group(g), f.count_offset, c);
  }
  int64_t Value(size_t g, size_t a) const noexcept {
    return AggStateLayout::LoadI64(Group(g), layout.fields[a].value_offset);
  }
  void SetValue(size_t g, size_t a, int64_t v) noexcept {
    AggStateLayout::StoreI64(Group(g), layout.fields[a].value_offset, v);
  }
  int64_t High(size_t g, size_t a) const noexcept {
    return AggStateLayout::LoadI64(Group(g), layout.fields[a].high_offset);
  }
  void SetHigh(size_t g, size_t a, int64_t h) noexcept {
    AggStateLayout::StoreI64(Group(g), layout.fields[a].high_offset, h);
  }
  double F64(size_t g, size_t a) const noexcept {
    return std::bit_cast<double>(Value(g, a));
  }
  void SetExact(size_t g, size_t a, ExactF64Sum* ptr) noexcept {
    const auto& f = layout.fields[a];
    SetValue(g, a, std::bit_cast<int64_t>(ptr));
    if (f.has_exact_bit) {
      AggStateLayout::SetBit(Group(g), layout.exact_offset, f.exact_bit);
    }
    if (f.has_tag) Group(g)[f.tag_offset] = 5U;
  }
  void SetNan(size_t g, size_t a) noexcept {
    const auto& f = layout.fields[a];
    if (f.has_nan_bit) {
      AggStateLayout::SetBit(Group(g), layout.nan_offset, f.nan_bit);
    }
    if (f.has_tag) Group(g)[f.tag_offset] = 4U;
  }
  platform::Int128 IntTotal(size_t g, size_t a) const noexcept {
    return AggStateLayout::LoadInt128(Group(g), layout.fields[a]);
  }
  void SetIntTotal(size_t g, size_t a, platform::Int128 t) noexcept {
    AggStateLayout::StoreInt128(Group(g), layout.fields[a], t);
  }
  uint8_t Tag(size_t g, size_t a) const noexcept {
    const auto& f = layout.fields[a];
    if (f.has_tag) return Group(g)[f.tag_offset];
    if (!NonEmpty(g, a)) return 0U;
    if (f.has_exact_bit &&
        AggStateLayout::TestBit(Group(g), layout.exact_offset, f.exact_bit)) {
      return 5U;
    }
    if (f.has_nan_bit &&
        AggStateLayout::TestBit(Group(g), layout.nan_offset, f.nan_bit)) {
      return 4U;
    }
    return f.static_kind;
  }
  void SetTag(size_t g, size_t a, uint8_t tag) noexcept {
    const auto& f = layout.fields[a];
    if (f.has_tag) {
      Group(g)[f.tag_offset] = tag;
    } else if (tag != 0U) {
      SetNonEmpty(g, a);
    }
    if (f.has_exact_bit && tag == 5U) {
      AggStateLayout::SetBit(Group(g), layout.exact_offset, f.exact_bit);
    }
    if (f.has_nan_bit && tag == 4U) {
      AggStateLayout::SetBit(Group(g), layout.nan_offset, f.nan_bit);
    }
  }
};

size_t RunGroupAgg(const std::optional<JitInt64Kernels>& kernel,
                   const uint32_t* gids, size_t count,
                   const int64_t* const* col_vals,
                   const uint64_t* const* col_nulls, uint8_t* state_buf,
                   const uint32_t* mapping = nullptr, size_t offset = 0,
                   const uint32_t* multiplicities = nullptr,
                   JitInt64Kernels::GroupedAggEncoding encoding =
                       JitInt64Kernels::GroupedAggEncoding::kExpanded,
                   size_t state_bytes = 0) noexcept {
  return kernel ? kernel->RunGroupedAggStage({
                      .gids = gids,
                      .col_vals = col_vals,
                      .col_nulls = col_nulls,
                      .state_buf = state_buf,
                      .mapping = mapping,
                      .offset = offset,
                      .multiplicities = multiplicities,
                      .encoding = encoding,
                      .state_bytes = state_bytes,
                      .count = count,
                  })
                : 0;
}

}  // namespace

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
  const Expression sum_expr = BinaryExpressionExp(triple, Op::kAdd, y);
  const Expression min_expr = BinaryExpressionExp(x, Op::kSubtract, y);
  const Expression max_expr = BinaryExpressionExp(x, Op::kAdd, y);
  const JitGroupAggSpec specs[] = {{.kind = Kind::kCountStar},
                                   {.kind = Kind::kCountExpr, .nullable = true},
                                   {.kind = Kind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true,
                                    .needs_count = true},
                                   {.kind = Kind::kMinInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true,
                                    .needs_count = true},
                                   {.kind = Kind::kMaxInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .logical = true,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  AggStateBuf state(kernel->AggLayout(), 1);

  EXPECT_EQ(RunGroupAgg(kernel, nullptr, 0, nullptr, nullptr, state.data()),
            0U);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(state.Count(0, i), 0);
    if (state.layout.fields[i].has_value) EXPECT_EQ(state.Value(0, i), 0);
  }

  auto eval_int_batch = [&](const Expression& expr, const DataChunk& chunk) {
    ColumnVector out(ValueType::kInt64);
    for (size_t i = 0; i < chunk.Size(); ++i) {
      out.Append(expr->Evaluate(chunk.RowAt(i), schema));
    }
    return out;
  };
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
    const ColumnVector sums = eval_int_batch(sum_expr, batch);
    const ColumnVector mins = eval_int_batch(min_expr, batch);
    const ColumnVector maxs = eval_int_batch(max_expr, batch);
    const int64_t* values[] = {nullptr, nullptr, sums.IntegerData().data(),
                               mins.IntegerData().data(),
                               maxs.IntegerData().data()};
    const uint64_t* nulls[] = {nullptr, bits(payload), bits(sums), bits(mins),
                               bits(maxs)};

    EXPECT_EQ(RunGroupAgg(kernel, groups, selected, values, nulls, state.data(),
                          rows),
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

  EXPECT_EQ(state.Count(0, 0), 5);
  EXPECT_EQ(state.Count(0, 1), 4);
  EXPECT_EQ(state.IntTotal(0, 2),
            platform::Int128{INT64_MAX} - 20 + 34 + 55 + 24);
  EXPECT_EQ(state.Value(0, 3), 60 - INT64_MAX);
  EXPECT_EQ(state.Value(0, 4), INT64_MAX - 40);
  for (size_t i = 2; i < 5; ++i) {
    EXPECT_EQ(state.Count(0, i), 4);
    EXPECT_EQ(state.Tag(0, i), 1);
  }
}

TEST(JitTest, CounterFailurePreservesTheCommittedPrefixAcrossSlots) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Kind = JitStageAggKind;
  const JitGroupAggSpec specs[] = {
      {.kind = Kind::kCountStar},
      {.kind = Kind::kMinInt64, .meta_kind_byte = 1, .needs_count = true},
      {.kind = Kind::kCountExpr, .nullable = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0};
  const int64_t data[] = {5, 1};
  const int64_t* values[] = {nullptr, data, nullptr};
  const uint64_t missing = 1;
  const uint64_t* nulls[] = {nullptr, nullptr, &missing};
  AggStateBuf state(kernel->AggLayout(), 1);
  state.SetCount(0, 2, INT64_MAX);

  const size_t done =
      RunGroupAgg(kernel, groups, 2, values, nulls, state.data());

  EXPECT_EQ(done, 1U);
  EXPECT_EQ(state.Count(0, 0), 1);
  EXPECT_EQ(state.Count(0, 1), 1);
  EXPECT_EQ(state.Value(0, 1), 5);
  EXPECT_EQ(state.Tag(0, 1), 1);
  EXPECT_EQ(state.Count(0, 2), INT64_MAX);
}

TEST(JitTest, GroupSumCancelsIntermediateOverflowAcrossBatches) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0};

  for (const int64_t bound : {INT64_MAX, INT64_MIN}) {
    const int64_t step = bound > 0 ? 1 : -1;
    const int64_t cancel[] = {step, -step};
    const int64_t* first[] = {&bound};
    const int64_t* next[] = {cancel};
    AggStateBuf state(kernel->AggLayout(), 1);

    ASSERT_EQ(RunGroupAgg(kernel, groups, 1, first, nullptr, state.data()), 1U);
    ASSERT_EQ(RunGroupAgg(kernel, groups, 1, next, nullptr, state.data()), 1U);
    EXPECT_EQ(state.IntTotal(0, 0), platform::Int128{bound} + step);
    ASSERT_EQ(
        RunGroupAgg(kernel, groups, 1, next, nullptr, state.data(), nullptr, 1),
        1U);

    EXPECT_EQ(state.IntTotal(0, 0), bound);
    EXPECT_EQ(state.Count(0, 0), 3);
    EXPECT_EQ(state.Tag(0, 0), 1);
  }
}

TEST(JitTest, GroupSumPreservesHighWordsAndRollsBackRejectedRows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .needs_count = true},
                                   {.kind = JitStageAggKind::kCountStar}};
  auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t group = 0;
  const uint32_t weight = UINT32_MAX;
  int64_t value = INT64_MAX;
  const int64_t* values[] = {&value, nullptr};
  uint64_t missing = 0;
  const uint64_t* nulls[] = {&missing, nullptr};
  AggStateBuf state(kernel->AggLayout(), 1);
  auto run = [&] {
    return RunGroupAgg(kernel, &group, 1, values, nulls, state.data(), nullptr,
                       0, &weight,
                       JitInt64Kernels::GroupedAggEncoding::kRepresentatives);
  };

  ASSERT_EQ(run(), 1U);
  const auto wide = platform::Int128{INT64_MAX} * weight;
  EXPECT_EQ(state.IntTotal(0, 0), wide);
  missing = 1;
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(state.IntTotal(0, 0), wide);
  EXPECT_EQ(state.Count(0, 0), weight);

  missing = 0;
  state.SetCount(0, 1, INT64_MAX);
  value = INT64_MIN;
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(state.IntTotal(0, 0), wide);
  EXPECT_EQ(state.Count(0, 0), weight);
  state.SetCount(0, 1, 0);
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(state.IntTotal(0, 0), -platform::Int128{weight});
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(state.IntTotal(0, 0), (platform::Int128{INT64_MIN} - 1) * weight);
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
    EXPECT_EQ(cache.TotalCachedBytes() - cache.IdlePoolBytes(),
              pinned - baseline);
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
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(cached)));

  budget.SetColumnarPoolLimitForTest(
      jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes - 1);
  auto hit = JitInt64Kernels::CompileStage(cached);
  auto miss = JitInt64Kernels::CompileStage(fresh);
  const bool hit_warm = WarmStage(hit);
  const bool miss_warm = WarmStage(miss);
  budget.SetColumnarPoolLimitForTest(saved);

  EXPECT_TRUE(hit_warm);
  EXPECT_FALSE(miss_warm);
  EXPECT_TRUE(WarmStage(JitInt64Kernels::CompileStage(fresh)));
}

TEST(JitTest, SharedLlvmSingleflightParallelCompileAndBudgetReclaim) {
  constexpr size_t kWorkers = 8;
  std::array<int64_t, kWorkers> shared_out{};
  std::array<int64_t, kWorkers> distinct_out{};
  std::array<std::optional<JitInt64Kernels>, kWorkers> held_kernels;
  const LambScalar shared_stage = AffineStage();
  const int64_t shared_lits[] = {19, 5};

  const Status st = RunParallelTasks(kWorkers, [&](size_t wid) {
    const int64_t a = static_cast<int64_t>(wid + 1);
    const LambScalar::Input in{&a, nullptr};
    int64_t v = 0;
    uint64_t n = 1;

    auto sk = JitInt64Kernels::CompileStage(shared_stage);
    if (sk.has_value() &&
        sk->RunStage(&in, shared_lits, nullptr, 1, &v, &n) == 1U && n == 0U) {
      shared_out[wid] = v;
    }

    using enum LambScalar::Kind;
    LambScalar uniq;
    uniq.code.push_back({kInput, 0, 0, {}, ValueType::kInt64});
    uint32_t cur = 0;
    std::vector<int64_t> lits;
    lits.reserve(wid + 1);
    for (size_t k = 0; k <= wid; ++k) {
      const auto lit_idx = static_cast<uint32_t>(uniq.code.size());
      uniq.code.push_back(
          {kFrameSlot, static_cast<uint32_t>(k), 0, {}, ValueType::kInt64});
      const auto add_idx = static_cast<uint32_t>(uniq.code.size());
      uniq.code.push_back(
          {kBinary, cur, lit_idx, BinaryOperation::kAdd, ValueType::kInt64});
      cur = add_idx;
      lits.push_back(static_cast<int64_t>(101 + k));
    }
    uniq.SyncSlotCounts();
    auto dk = JitInt64Kernels::CompileStage(uniq);
    if (WarmStage(dk) &&
        dk->RunStage(&in, lits.data(), nullptr, 1, &v, &n) == 1U && n == 0U) {
      distinct_out[wid] = v;
      held_kernels[wid] = std::move(*dk);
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
      EXPECT_FALSE(held_kernels[wid]);
      EXPECT_EQ(shared_out[wid], 0);
      EXPECT_EQ(distinct_out[wid], 0);
    }
    return;
  }
  for (size_t wid = 0; wid < kWorkers; ++wid) {
    EXPECT_EQ(shared_out[wid], static_cast<int64_t>(((wid + 1) * 19) + 5));
    auto expected_distinct = static_cast<int64_t>(wid + 1);
    std::vector<int64_t> lits;
    lits.reserve(wid + 1);
    for (size_t k = 0; k <= wid; ++k) {
      expected_distinct += static_cast<int64_t>(101 + k);
      lits.push_back(static_cast<int64_t>(101 + k));
    }
    EXPECT_EQ(distinct_out[wid], expected_distinct);
    auto& held = held_kernels[wid];
    ASSERT_TRUE(held.has_value()) << "held_kernels[" << wid << "] missing";
    const int64_t a = static_cast<int64_t>(wid + 1);
    const LambScalar::Input in{&a, nullptr};
    int64_t v = 0;
    uint64_t n = 1;
    EXPECT_EQ(held->RunStage(&in, lits.data(), nullptr, 1, &v, &n), 1U);
    EXPECT_EQ(n, 0U);
    EXPECT_EQ(v, expected_distinct);
  }
  for (auto& k : held_kernels) {
    k.reset();
  }
  EXPECT_GT(before_reclaim_bytes, 0U);
  EXPECT_GT(reclaimed, 0U);
  EXPECT_GT(jit_detail::TotalJitRemovalsForTest(), removals_before);
}

TEST(JitTest, DisableEnvFlagsTreatFalsyZeroAsEnabled) {
  const ScopedEnvVar opt_zero("TINYLAMB_JIT_DISABLE_OPT", "0");
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  ASSERT_TRUE(JitInt64Kernels::CompileSelection(
      PredicateStage(BinaryOperation::kEquals)));
}

TEST(JitTest, FullProbeStopsAfterOneCycleWithoutWriting) {
  FlatAoS16Slot slots[] = {{.key = 11, .head = 0}, {.key = 22, .head = 1}};
  const int64_t miss = 33;
  size_t out = 0;

  ProbeFlatAoS16Batch(slots, 1, &miss, nullptr, 0, 0, 1, &out);

  EXPECT_EQ(out, SIZE_MAX);
  EXPECT_EQ(slots[0].head, 0U);
  EXPECT_EQ(slots[1].head, 1U);
}

TEST(JitTest, WeightedRowsComposeSelectionAndCommitWholeRuns) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 1, 1, 0};
  const uint32_t weights[] = {2, 0, 2, 0, 1};
  const uint32_t rows[] = {0, 1, 1, 0, 0, 2};
  const int64_t data[] = {7, INT64_MAX, 1};
  const uint64_t nulls[] = {1};
  const int64_t* cols[] = {nullptr, data};
  const uint64_t* bits[] = {nullptr, nulls};
  AggStateBuf state(kernel->AggLayout(), 2);
  state.SetCount(0, 0, 1);
  state.SetCount(0, 1, 1);
  state.SetIntTotal(0, 1, -INT64_MAX);

  const auto done = RunGroupAgg(kernel, groups, 5, cols, bits, state.data(),
                                rows, 1, weights);

  EXPECT_EQ(done, 5U);
  EXPECT_EQ(state.Count(0, 0), 4);
  EXPECT_EQ(state.Count(0, 1), 4);
  EXPECT_EQ(state.IntTotal(0, 1), platform::Int128{INT64_MAX} + 1);
  EXPECT_EQ(state.Count(1, 0), 2);
  EXPECT_EQ(state.Count(1, 1), 0);
  EXPECT_EQ(state.Tag(1, 1), 0);
  EXPECT_EQ(RunGroupAgg(kernel, groups, 1, cols, bits, state.data(), rows, 1,
                        weights),
            0U);
  EXPECT_EQ(state.Count(0, 0), 4);
}

TEST(JitTest, RepresentativeRowsAdvanceOnePositionAndCommitAtomically) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 0}, weights[] = {4097, 3, 2},
                 mapping[] = {1, 0, 2};
  const int64_t data[] = {-1, 5, INT64_MAX};
  const int64_t* cols[] = {nullptr, data};
  AggStateBuf state(kernel->AggLayout(), 1);

  auto done = RunGroupAgg(
      kernel, groups, 3, cols, nullptr, state.data(), mapping, 0, weights,
      JitInt64Kernels::GroupedAggEncoding::kRepresentatives);

  EXPECT_EQ(done, 3U);
  EXPECT_EQ(state.Count(0, 0), 4102);
  EXPECT_EQ(state.Count(0, 1), 4102);
  EXPECT_EQ(state.IntTotal(0, 1),
            platform::Int128{INT64_MAX} * 2 + 4097 * 5 - 3);
}

TEST(JitTest, CounterOverflowLeavesAllStateUntouched) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kCountStar}};
  auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t group = 0;
  AggStateBuf state(kernel->AggLayout(), 1);
  state.SetCount(0, 0, 15);
  state.SetCount(0, 1, INT64_MAX);

  auto done = RunGroupAgg(kernel, &group, 1, nullptr, nullptr, state.data());

  EXPECT_EQ(done, 0U);
  EXPECT_EQ(state.Count(0, 0), 15);
  EXPECT_EQ(state.Count(0, 1), INT64_MAX);
}

TEST(JitTest, GroupStateGathersWithOffsetAndCommitsOnlySuccessfulRows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kCountStar},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .nullable = true,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  int64_t data[66] = {};
  data[63] = data[65] = std::numeric_limits<int64_t>::max();
  data[64] = 7;
  const uint64_t bits[] = {uint64_t{1} << 63, 0};
  const uint32_t mapping[] = {65, 63, 64, 64, 65}, gids[] = {0, 0, 0, 0};
  const int64_t* values[] = {nullptr, data};
  const uint64_t* nulls[] = {nullptr, bits};
  AggStateBuf state(kernel->AggLayout(), 1);

  auto done =
      RunGroupAgg(kernel, gids, 4, values, nulls, state.data(), mapping, 1);

  EXPECT_EQ(done, 4U);
  EXPECT_EQ(state.Count(0, 0), 4);
  EXPECT_EQ(state.Count(0, 1), 3);
  EXPECT_EQ(state.IntTotal(0, 1), platform::Int128{INT64_MAX} + 14);
}

TEST(JitTest, GroupCommitChecksLaterSlotsBeforeUpdatingExactSum) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kSumDouble,
                                    .meta_kind_byte = 5,
                                    .nullable = true,
                                    .logical = true,
                                    .needs_count = true},
                                   {.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t groups[] = {0, 0, 0}, mapping[] = {0, 2, 0, 1};
  const double logical[] = {99, 5, 7, 11};
  int64_t physical[] = {INT64_MAX, 2, 1};
  const int64_t* values[] = {reinterpret_cast<const int64_t*>(logical),
                             physical};
  const uint64_t missing = 1U << 3;
  const uint64_t* nulls[] = {&missing, nullptr};
  ExactF64Sum exact;
  AggStateBuf state(kernel->AggLayout(), 1);
  state.SetExact(0, 0, &exact);
  // The second row overflows the later slot's count, not its wide sum.
  state.SetCount(0, 1, INT64_MAX - 1);

  const auto done =
      RunGroupAgg(kernel, groups, 3, values, nulls, state.data(), mapping, 1);

  ASSERT_EQ(done, 1U);
  EXPECT_EQ(state.Count(0, 0), 1);
  EXPECT_DOUBLE_EQ(exact.Round(), 5.0);
  EXPECT_EQ(state.Value(0, 1), 1);
  EXPECT_EQ(state.Tag(0, 0), 5);
  EXPECT_EQ(state.Tag(0, 1), 1);

  state.SetCount(0, 1, 1);
  ASSERT_EQ(RunGroupAgg(kernel, groups + done, 3 - done, values, nulls,
                        state.data(), mapping, 1 + done),
            2U);
  EXPECT_EQ(state.Count(0, 0), 2);
  EXPECT_DOUBLE_EQ(exact.Round(), 12.0);
  EXPECT_EQ(state.Count(0, 1), 3);
  EXPECT_EQ(state.IntTotal(0, 1), platform::Int128{INT64_MAX} + 3);
}

TEST(JitTest, ExactStateMatchesSerializedScalarDigitsAcrossWindows) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec spec{.kind = JitStageAggKind::kSumDouble,
                             .meta_kind_byte = 5,
                             .nullable = true};
  const auto kernel =
      JitInt64Kernels::CompileGroupedAggStage(std::span(&spec, 1));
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
  AggStateBuf state(kernel->AggLayout(), 3);
  for (size_t i = 0; i < 3; ++i) state.SetExact(i, 0, &actual[i]);
  for (size_t i = 0; i < size; ++i) {
    const size_t r = mapping[i];
    if (!(nulls[r / 64] & (uint64_t{1} << (r % 64))))
      reference[groups[i]].Add(std::bit_cast<double>(data[r]));
  }
  const int64_t* values[] = {data.data()};
  const uint64_t* validity[] = {nulls.data()};

  ASSERT_EQ(RunGroupAgg(kernel, groups.data(), size, values, validity,
                        state.data(), mapping.data()),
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

TEST(ExactF64SumTest,
     AddScaledIsExactAcrossWeightsSpecialValuesAndGrantDenial) {
  const double large = 1e20;
  const double max_d = std::numeric_limits<double>::max();
  ExactF64Sum pair, cancel, dst;
  pair.Add(large);
  pair.Add(1.0);
  cancel.Add(-large);

  // weight == 0 skips NaN/Inf/-0.0 completely.
  ExactF64Sum nan_s, neg_zero;
  nan_s.Add(std::numeric_limits<double>::quiet_NaN());
  neg_zero.Add(-0.0);
  EXPECT_TRUE(dst.TryAddScaled(nan_s, 0));
  EXPECT_TRUE(dst.TryAddScaled(neg_zero, 0));
  EXPECT_EQ(std::bit_cast<uint64_t>(dst.Round()),
            std::bit_cast<uint64_t>(+0.0));

  // Negative zero preserved on non-zero weight when dst is empty.
  ExactF64Sum nz_dst;
  EXPECT_TRUE(nz_dst.TryAddScaled(neg_zero, 5));
  EXPECT_TRUE(std::signbit(nz_dst.Round()));

  // Exact non-rounded scaling: 7 * (1e20 + 1.0) + 7 * (-1e20) == 7.0.
  EXPECT_TRUE(dst.TryAddScaled(pair, 7));
  EXPECT_TRUE(dst.TryAddScaled(cancel, 7));
  EXPECT_EQ(dst.Round(), 7.0);

  // Negative sum and DBL_MAX cancellation with scaling.
  ExactF64Sum max_s, neg_max_s, max_dst;
  max_s.Add(max_d);
  neg_max_s.Add(-max_d);
  EXPECT_TRUE(max_dst.TryAddScaled(max_s, 2));
  EXPECT_TRUE(max_dst.TryAddScaled(neg_max_s, 2));
  EXPECT_EQ(max_dst.Round(), 0.0);

  // UINT64_MAX weight scaling and exact cancellation.
  ExactF64Sum one, neg_one, big_dst;
  one.Add(1.0);
  neg_one.Add(-1.0);
  EXPECT_TRUE(big_dst.TryAddScaled(one, UINT64_MAX));
  EXPECT_TRUE(big_dst.TryAddScaled(neg_one, UINT64_MAX));
  EXPECT_EQ(big_dst.Round(), 0.0);

  // Grant denial leaves destination unchanged.
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coordinator(&budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(1U << 20));
  ASSERT_FALSE(grant.Unlimited());
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);
  ExactF64Sum guarded;
  guarded.Add(2.0);
  ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));
  EXPECT_FALSE(guarded.TryAddScaled(pair, 3));
  EXPECT_EQ(guarded.Round(), 2.0);
  blocker.ReleaseAll();
  EXPECT_TRUE(guarded.TryAddScaled(pair, 3));
  EXPECT_TRUE(guarded.TryAddScaled(cancel, 3));
  EXPECT_EQ(guarded.Round(), 5.0);

  // Finite scaling past kLimbs=72 sets finite overflow without InfiniteInput().
  ExactF64Sum sat;
  sat.Add(max_d);
  for (int i = 0; i < 6; ++i) {
    ExactF64Sum next;
    EXPECT_TRUE(next.TryAddScaled(sat, UINT64_MAX));
    sat = std::move(next);
  }
  EXPECT_FALSE(sat.InfiniteInput());
  EXPECT_TRUE(std::isinf(sat.Round()));
  EXPECT_FALSE(std::signbit(sat.Round()));
  std::string enc;
  sat.Append(&enc);
  std::string_view sv(enc);
  ExactF64Sum restored;
  EXPECT_TRUE(restored.Read(&sv));
  EXPECT_FALSE(restored.InfiniteInput());
  EXPECT_TRUE(std::isinf(restored.Round()));
}

TEST(JitTest, GroupAggKernelFusesCountSumAvgMinMaxAndHandlesOverflow) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<JitGroupAggSpec, 5> specs{{
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = true,
       .needs_count = true},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = false,
       .needs_count = true},
      {.kind = JitStageAggKind::kMinDouble,
       .meta_kind_byte = 3,
       .nullable = false},
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = false},
  }};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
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
  AggStateBuf state(kernel->AggLayout(), 2);

  const size_t done = RunGroupAgg(kernel, gids.data(), 4, col_vals.data(),
                                  col_nulls.data(), state.data());
  EXPECT_EQ(done, 4U);
  // Group 0: rows 0, 2
  EXPECT_EQ(state.Count(0, 0), 2);
  EXPECT_EQ(state.Count(0, 1), 2);
  EXPECT_EQ(state.Value(0, 1), 40);
  EXPECT_EQ(state.Tag(0, 1), 1U);
  EXPECT_EQ(state.Count(0, 2), 2);
  EXPECT_EQ(state.IntTotal(0, 2), 40);
  EXPECT_DOUBLE_EQ(state.F64(0, 3), 2.5);
  EXPECT_EQ(state.Value(0, 4), 30);
  // Group 1: rows 1 (null for agg1), 3
  EXPECT_EQ(state.Count(1, 0), 2);
  EXPECT_EQ(state.Count(1, 1), 1);
  EXPECT_EQ(state.Value(1, 1), 40);
  EXPECT_EQ(state.Count(1, 2), 2);
  EXPECT_EQ(state.IntTotal(1, 2), 60);
  EXPECT_DOUBLE_EQ(state.F64(1, 3), 1.25);
  EXPECT_EQ(state.Value(1, 4), 40);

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
  AggStateBuf ovf_state(kernel->AggLayout(), 1);
  const size_t ovf_done =
      RunGroupAgg(kernel, ovf_gids.data(), 2, ovf_vals.data(), ovf_nulls.data(),
                  ovf_state.data());
  EXPECT_EQ(ovf_done, 2U);
  EXPECT_EQ(ovf_state.Count(0, 2), 2);
  EXPECT_EQ(ovf_state.IntTotal(0, 2), platform::Int128{INT64_MAX} + 1);
  EXPECT_EQ(ovf_state.Count(0, 0), 2);
  EXPECT_EQ(ovf_state.IntTotal(0, 1), platform::Int128{INT64_MAX} + 1);
}

TEST(JitTest, IntegerAvgPreservesNumeratorAcrossBatchesUnlikeCastInput) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const JitGroupAggSpec specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                    .meta_kind_byte = 1,
                                    .needs_count = true},
                                   {.kind = JitStageAggKind::kSumDouble,
                                    .meta_kind_byte = 5,
                                    .needs_count = true}};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t gids[] = {0, 0};
  const int64_t integers[] = {9007199254740993LL, -9007199254740992LL};
  const double cast[] = {static_cast<double>(integers[0]),
                         static_cast<double>(integers[1])};
  const int64_t* columns[] = {integers, reinterpret_cast<const int64_t*>(cast)};
  const uint64_t* nulls[] = {nullptr, nullptr};
  ExactF64Sum exact;
  AggStateBuf state(kernel->AggLayout(), 1);
  state.SetExact(0, 1, &exact);

  for (size_t offset = 0; offset < 2; ++offset)
    ASSERT_EQ(RunGroupAgg(kernel, gids, 1, columns, nulls, state.data(),
                          nullptr, offset),
              1U);

  EXPECT_EQ(state.Count(0, 0), 2);
  EXPECT_EQ(state.IntTotal(0, 0), 1);
  EXPECT_EQ(state.Count(0, 1), 2);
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
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);
  const uint32_t ids[] = {0};
  const int64_t tiny = 1;  // Least positive binary64 subnormal, as bits.
  const int64_t* values[] = {nullptr, &tiny};
  const uint64_t* nulls[] = {nullptr, nullptr};
  AggStateBuf state(kernel->AggLayout(), 1);
  auto run = [&] {
    return RunGroupAgg(kernel, ids, 1, values, nulls, state.data());
  };
  std::fenv_t saved;
  ASSERT_EQ(std::fegetenv(&saved), 0);
  const ScopeExit restore([&] { std::fesetenv(&saved); });

  ASSERT_EQ(std::fesetround(FE_UPWARD), 0);
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(state.Count(0, 0), 0);
  EXPECT_EQ(state.Tag(0, 1), 0);
  ASSERT_EQ(std::fesetenv(&saved), 0);
#if defined(__SSE2__)
  _MM_SET_FLUSH_ZERO_MODE(_MM_FLUSH_ZERO_ON);
  EXPECT_EQ(run(), 0U);
  EXPECT_EQ(state.Count(0, 0), 0);
  ASSERT_EQ(std::fesetenv(&saved), 0);
#endif

  ASSERT_EQ(run(), 1U);
  ASSERT_EQ(run(), 1U);
  EXPECT_EQ(state.Count(0, 0), 2);
  EXPECT_EQ(state.Value(0, 1), 2);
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
       .lazy_exact_f64 = true,
       .needs_count = true},
  }};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel.has_value());
  const std::array<double, 4> vals = {10.0, 20.0, 0.1, 0.2};
  const std::array<uint32_t, 4> gids = {0, 0, 1, 1};
  const std::array<const int64_t*, 2> col_vals = {
      nullptr, reinterpret_cast<const int64_t*>(vals.data())};
  const std::array<const uint64_t*, 2> col_nulls = {nullptr, nullptr};
  AggStateBuf state(kernel->AggLayout(), 2);

  const uint32_t repeated[] = {2, 0};
  EXPECT_EQ(RunGroupAgg(kernel, gids.data(), 2, col_vals.data(),
                        col_nulls.data(), state.data(), nullptr, 0, repeated),
            0U);
  EXPECT_EQ(state.Count(0, 0), 0);
  EXPECT_EQ(state.Count(0, 1), 0);
  EXPECT_EQ(state.Tag(0, 1), 0U);

  // Rows 0,1 (10.0 + 20.0) and row 2 (0.1 into empty) succeed inline; row 3
  // (0.1 + 0.2 has non-zero TwoSum rounding error) bails out atomically before
  // mutating group 1's count or sum.
  const size_t done = RunGroupAgg(kernel, gids.data(), 4, col_vals.data(),
                                  col_nulls.data(), state.data());
  EXPECT_EQ(done, 3U);
  EXPECT_EQ(state.Count(0, 0), 2);
  EXPECT_EQ(state.Tag(0, 1), 3U);
  EXPECT_DOUBLE_EQ(state.F64(0, 1), 30.0);
  EXPECT_EQ(state.Count(1, 0), 1);
  EXPECT_EQ(state.Tag(1, 1), 3U);
  EXPECT_DOUBLE_EQ(state.F64(1, 1), 0.1);

  // Promote group 1 to ExactF64Sum (tag 5) and replay row 3 through the kernel.
  ExactF64Sum exact;
  exact.Add(state.F64(1, 1));
  state.SetExact(1, 1, &exact);
  const size_t done2 = RunGroupAgg(kernel, gids.data() + 3, 1, col_vals.data(),
                                   col_nulls.data(), state.data(), nullptr, 3);
  EXPECT_EQ(done2, 1U);
  EXPECT_EQ(state.Count(1, 0), 2);
  EXPECT_EQ(state.Tag(1, 1), 5U);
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
    DrainBackgroundTasksForTest();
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
    DrainBackgroundTasksForTest();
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
    // Sort numerically by the `<seq>` stem between `tag_prefix` and `suffix`
    // so callers indexing in compile order stay stable across 10^k boundaries
    // (e.g. `-9` before `-10` under `--gtest_shuffle`).
    auto parse_seq = [&](const std::string& name, uint64_t* out_seq) {
      if (name.size() <= tag_prefix.size() + suffix.size()) return false;
      const auto mid = std::string_view(name).substr(
          tag_prefix.size(), name.size() - tag_prefix.size() - suffix.size());
      if (mid.empty()) return false;
      uint64_t v = 0;
      for (char c : mid) {
        if (c < '0' || c > '9') return false;
        v = v * 10U + static_cast<uint64_t>(c - '0');
      }
      *out_seq = v;
      return true;
    };
    std::ranges::sort(paths, [&](const std::filesystem::path& a,
                                 const std::filesystem::path& b) {
      const auto na = a.filename().string();
      const auto nb = b.filename().string();
      uint64_t sa = 0, sb = 0;
      const bool ha = parse_seq(na, &sa);
      const bool hb = parse_seq(nb, &sb);
      if (ha && hb && sa != sb) return sa < sb;
      if (ha != hb) return ha;
      return na < nb;
    });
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
  const size_t pos = ir.find("inttoptr");
  EXPECT_EQ(pos, std::string_view::npos)
      << label << ": "
      << (pos != std::string_view::npos
              ? ir.substr(pos > 60 ? pos - 60 : 0, 180)
              : std::string_view{});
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

  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(affine)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(dbl_stage)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileSelection(pred)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(affine, &pred)));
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
    if (i != 2) {
      EXPECT_NE(pre.find("!prof"), std::string::npos) << "stage.pre." << i;
      EXPECT_NE(pre.find("branch_weights"), std::string::npos)
          << "stage.pre." << i;
    }
    if (opt.find("!prof") != std::string::npos) ++prof_opt_count;

    // M11: no `*_inner` alwaysinline trampoline; `!alias.scope`/`!noalias` and
    // external-param `dereferenceable` are emitted directly on `outer` and
    // preserved across optimization.
    EXPECT_TRUE(ExtractIrFunction(pre, "tinylamb_scalar_stage_inner").empty())
        << "stage.pre." << i;
    const auto outer_pre = ExtractIrFunction(pre, "tinylamb_scalar_stage");
    ASSERT_FALSE(outer_pre.empty()) << "stage.pre." << i;
    EXPECT_EQ(outer_pre.find("alloca i64"), std::string::npos)
        << "stage.pre." << i;
    for (const auto& blk : ParseIrBlocks(outer_pre)) {
      if (blk.label == "entry" || blk.label == "stage.dense") continue;
      EXPECT_EQ(blk.body.find("load ptr"), std::string::npos)
          << "descriptor reload in stage.pre." << i << " block " << blk.label;
    }
    EXPECT_NE(pre.find("!alias.scope"), std::string::npos) << "stage.pre." << i;
    EXPECT_NE(pre.find("!noalias"), std::string::npos) << "stage.pre." << i;

    const auto header = outer_pre.substr(0, outer_pre.find('\n'));
    EXPECT_NE(header.find("dereferenceable("), std::string::npos) << header;
    size_t ro_count = 0, out_count = 0;
    const auto params = ExtractIrParams(header);
    for (size_t p = 0; p < params.size(); ++p) {
      const auto& param = params[p];
      if (param.find("ptr") == std::string::npos) continue;
      if (param.find("writeonly") != std::string::npos) {
        EXPECT_NE(param.find("noalias"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
        ++out_count;
      } else if (i != 4 && p == 6) {
        // Unused `arena` slot on the uniform 7-arg stage ABI.
        EXPECT_NE(param.find("noalias"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
      } else {
        EXPECT_NE(param.find("readonly"), std::string::npos) << param;
        EXPECT_EQ(param.find("noalias"), std::string::npos) << param;
        EXPECT_TRUE(HasNoCaptureAttr(param)) << param;
        ++ro_count;
      }
    }
    EXPECT_GE(ro_count, 2U) << header;
    EXPECT_EQ(out_count, 1U) << header;

    const auto pre_stats = AnalyzeNaturalLoops(outer_pre);
    EXPECT_GE(pre_stats.loop_count, 1U) << "stage.pre." << i;
    EXPECT_EQ(pre_stats.max_exits, 1U) << "stage.pre." << i << "\n"
                                       << outer_pre;
    EXPECT_EQ(pre_stats.load_ptr_in_loops, 0U) << "stage.pre." << i;
    if (i == 4) {
      // Compact packed selection outlines its clamped edge loop to a single
      // shared `internal noinline cold` helper (`_edge_cold`).
      EXPECT_NE(pre.find("tinylamb_scalar_stage_edge_cold"), std::string::npos)
          << "stage.pre." << i;
    }

    EXPECT_TRUE(ExtractIrFunction(opt, "tinylamb_scalar_stage_inner").empty())
        << "stage.ll." << i;
    const auto outer_opt = ExtractIrFunction(opt, "tinylamb_scalar_stage");
    ASSERT_FALSE(outer_opt.empty()) << "stage.ll." << i;
    const auto opt_header = outer_opt.substr(0, outer_opt.find('\n'));
    EXPECT_NE(opt_header.find("dereferenceable("), std::string::npos)
        << opt_header;
    EXPECT_NE(opt.find("!alias.scope"), std::string::npos) << "stage.ll." << i;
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
  ASSERT_TRUE(WarmStage(kernel));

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
    if (blk.label == "entry" || blk.label == "stage.dense") continue;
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

  const LambScalar cast_num{{{kInput, 0, 0, {}, ValueType::kVarChar},
                             {kCast, 0, 0, {}, ValueType::kNumeric}}};
  const LambScalar concat3{
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kInput, 1, 0, {}, ValueType::kVarChar},
       {kInput, 2, 0, {}, ValueType::kVarChar},
       {kCallBuiltin, 0, 1, {}, ValueType::kVarChar, {}, SF::kConcat, 2},
       {kCallBuiltin, 3, 2, {}, ValueType::kVarChar, {}, SF::kConcat, 2}}};
  // Mixed non-allocating numeric comparison followed by allocating numeric
  // addition in one module verifies DeclareHelper widens cached MemoryEffects
  // to Other=ModRef on the declaration.
  const LambScalar num_cmp_and_add{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BinaryOperation::kEquals, ValueType::kInt64},
       {kBinary, 0, 1, BinaryOperation::kAdd, ValueType::kNumeric}},
      {2, 3}};
  const LambScalar bytes_nullif{
      {{kInput, 0, 0, {}, ValueType::kBytes},
       {kInput, 1, 0, {}, ValueType::kBytes},
       {kNullIf, 0, 1, BinaryOperation::kEquals, ValueType::kBytes}}};
  const LambScalar concat4(
      {{kInput, 0, 0, {}, ValueType::kVarChar},
       {kInput, 1, 0, {}, ValueType::kVarChar},
       {kInput, 2, 0, {}, ValueType::kVarChar},
       {kInput, 3, 0, {}, ValueType::kVarChar},
       {kCallBuiltin, 0, 0, {}, ValueType::kVarChar, {}, SF::kConcat, 4}},
      {}, {}, {1, 2, 3});
  const LambScalar num_div{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BinaryOperation::kDivide, ValueType::kNumeric}}};

  for (const auto* p :
       {&bytes_lt, &bytes_nullif, &text_like, &in_set, &cast_int, &cast_num,
        &len_upper, &concat3, &concat4, &lit_coalesce, &num_add,
        &num_cmp_and_add, &num_div, &ln_dbl}) {
    ASSERT_TRUE(p->Valid());
    auto k = JitInt64Kernels::CompileStage(*p);
    ASSERT_TRUE(WarmStage(k));
    if (p == &in_set || p == &text_like) {
      ASSERT_TRUE(WarmStage(k, /*variant=*/2));
    }
  }

  std::string all_pre;
  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "helper.pre");
    EXPECT_EQ(pre.find("alloca i64"), std::string::npos);
    if (pre.find("@TinylambCastScalarText(") != std::string::npos &&
        pre.find("other: read") != std::string::npos) {
      EXPECT_EQ(pre.find("@TinylambFinishLane("), std::string::npos)
          << "non-allocating CAST(VARCHAR AS INT64) must not call FinishLane";
    }
    all_pre.append(pre).push_back('\n');
  }
  for (const auto& opt : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
    ExpectCommonIrInvariants(opt, "helper.ll");
  }

  auto check_decl = [&](std::string_view sym, std::string_view ret_substr,
                        bool expect_memory_attr,
                        std::string_view extra_attr = {}) {
    for (const auto& pre :
         dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
      const auto decl = ExtractIrDeclare(pre, sym);
      if (decl.empty()) continue;
      EXPECT_NE(decl.find(ret_substr), std::string::npos) << decl;
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
      if (sym.starts_with("Tinylamb")) {
        EXPECT_NE(decl.find("preserve_mostcc"), std::string::npos) << decl;
      }
#endif
      const auto attrs = ExtractAttrGroup(pre, decl);
      EXPECT_NE(attrs.find("nounwind"), std::string::npos)
          << sym << ": " << attrs;
      EXPECT_NE(attrs.find("willreturn"), std::string::npos)
          << sym << ": " << attrs;
      if (expect_memory_attr) {
        EXPECT_NE(attrs.find("memory("), std::string::npos)
            << sym << ": " << attrs;
      }
      if (!extra_attr.empty()) {
        EXPECT_NE(attrs.find(extra_attr), std::string::npos)
            << sym << ": " << attrs;
      }
      return decl;
    }
    ADD_FAILURE() << "missing declaration for @" << sym;
    return std::string{};
  };

  check_decl("TinylambMemcmp", "i32 @TinylambMemcmp(", true);
  if (const char* t = platform::GetEnv("TINYLAMB_JIT_TIER");
      t == nullptr || (t[0] != 'd' && t[0] != 'D')) {
    check_decl("TinylambCompareSliceMask", "i64 @TinylambCompareSliceMask(",
               true);
  }
  EXPECT_EQ(all_pre.find("@TinylambBindLike"), std::string::npos);
  EXPECT_EQ(all_pre.find("@TinylambBindIn"), std::string::npos);
  check_decl("TinylambInSetView", "ptr @TinylambInSetView(", false);
  std::string gen_pre;
  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage_gen-", ".pre.ll")) {
    gen_pre += pre;
  }
  EXPECT_NE(gen_pre.find("i64 @TinylambProbeIn("), std::string::npos);
  // B1: text_like runs in Tier A SIMD on hot path with zero TinylambCompareText
  // calls; scalar variant=2 (`stage_gen`) still declares TinylambCompareText.
  EXPECT_EQ(all_pre.find("@TinylambCompareText("), std::string::npos);
  EXPECT_NE(gen_pre.find("i64 @TinylambCompareText("), std::string::npos);
  check_decl("TinylambCastScalarText", "{ i64, i64 } @TinylambCastScalarText(",
             false);
  check_decl("TinylambReadNumericLeaf", "ptr @TinylambReadNumericLeaf(", true);
  check_decl("TinylambStoreNumericParts", "ptr @TinylambStoreNumericParts(",
             true, "memory(readwrite");
  check_decl("TinylambNumericOpRegsArith",
             "{ ptr, i64 } @TinylambNumericOpRegsArith(", true,
             "memory(readwrite");
  check_decl("TinylambConcat3", "{ ptr, i64 } @TinylambConcat3(", true,
             "memory(readwrite");
  check_decl("TinylambConcatN", "{ ptr, i64 } @TinylambConcatN(", true,
             "memory(readwrite");
  // B1: all arena-allocating helper declarations must allow Other=ModRef
  // (never narrow `other: read` or `other: none`).
  for (std::string_view alloc_sym :
       {"TinylambStoreNumericParts", "TinylambLiteralSlice", "TinylambConcat3",
        "TinylambConcatN", "TinylambTextResult",
        "TinylambNumericOpRegsArith"}) {
    const auto decl = ExtractIrDeclare(all_pre, alloc_sym);
    ASSERT_FALSE(decl.empty()) << alloc_sym;
    for (const auto& pre :
         dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
      const auto d = ExtractIrDeclare(pre, alloc_sym);
      if (d.empty()) continue;
      const auto attrs = ExtractAttrGroup(pre, d);
      EXPECT_NE(attrs.find("memory(readwrite"), std::string::npos)
          << alloc_sym << ": " << attrs;
      EXPECT_EQ(attrs.find("other: read)"), std::string::npos)
          << alloc_sym << ": " << attrs;
      EXPECT_EQ(attrs.find("other: read,"), std::string::npos)
          << alloc_sym << ": " << attrs;
      EXPECT_EQ(attrs.find("other: none"), std::string::npos)
          << alloc_sym << ": " << attrs;
    }
  }
  // CAST(VARCHAR AS NUMERIC) allocates into the arena and must also allow
  // Other=ModRef (unlike non-allocating CAST(VARCHAR AS INT64)).
  bool saw_alloc_cast = false;
  const std::string num_cast_arg =
      ", i32 " + std::to_string(static_cast<uint32_t>(ValueType::kNumeric)) +
      ", ptr";
  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    const auto d = ExtractIrDeclare(pre, "TinylambCastScalarText");
    if (d.empty() || pre.find(num_cast_arg) == std::string::npos) {
      continue;
    }
    saw_alloc_cast = true;
    const auto attrs = ExtractAttrGroup(pre, d);
    EXPECT_NE(attrs.find("memory(readwrite"), std::string::npos) << attrs;
    EXPECT_EQ(attrs.find("other: read)"), std::string::npos) << attrs;
    EXPECT_EQ(attrs.find("other: read,"), std::string::npos) << attrs;
    EXPECT_EQ(attrs.find("other: none"), std::string::npos) << attrs;
  }
  EXPECT_TRUE(saw_alloc_cast);
  EXPECT_NE(all_pre.find("!alias.scope"), std::string::npos);
  EXPECT_NE(all_pre.find("out.val."), std::string::npos);
  check_decl("TinylambNumericOpRegs", "{ i64, i64 } @TinylambNumericOpRegs(",
             true);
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

  auto int_ga = JitInt64Kernels::CompileGroupedAggStage(int_specs);
  auto f64_ga = JitInt64Kernels::CompileGroupedAggStage(f64_specs);
  ASSERT_TRUE(WarmGroupAgg(int_ga));
  ASSERT_TRUE(f64_ga.has_value());
  {
    ExactF64Sum exact_sum;
    AggStateBuf sb(f64_ga->AggLayout(), 1);
    sb.SetExact(0, 0, &exact_sum);
    ASSERT_TRUE(WarmGroupAgg(f64_ga, false, false, false, nullptr, sb.data()));
    static constexpr int64_t kZero = 0;
    static constexpr uint64_t kZeroNull = 0;
    const int64_t* vals[] = {&kZero, &kZero, &kZero};
    const uint64_t* nulls[] = {&kZeroNull, &kZeroNull, &kZeroNull};
    const uint32_t gid0 = 0;
    const uint32_t weight0 = 1;
    JitInt64Kernels::GroupedAggStageArgs w_args{};
    w_args.gids = &gid0;
    w_args.col_vals = vals;
    w_args.col_nulls = nulls;
    w_args.multiplicities = &weight0;
    w_args.state_buf = sb.data();
    w_args.count = 1;
    EXPECT_EQ(f64_ga->RunGroupedAggStage(w_args), 1U);
  }

  const auto ga_pre = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  const auto ga_opt = dump.ReadMatching("tinylamb_group_agg-", ".ll");
  ASSERT_EQ(ga_pre.size(), 3U);
  ASSERT_EQ(ga_opt.size(), 3U);
  bool saw_int_ga = false, saw_exact_ga = false, saw_twosum = false;
  for (size_t i = 0; i < ga_pre.size(); ++i) {
    ExpectCommonIrInvariants(ga_pre[i], "ga.pre." + std::to_string(i));
    ExpectCommonIrInvariants(ga_opt[i], "ga.ll." + std::to_string(i));
    EXPECT_NE(ga_pre[i].find("!prof"), std::string::npos);
    EXPECT_NE(ga_opt[i].find("!prof"), std::string::npos);
    const auto weighted_fn =
        ExtractIrFunction(ga_pre[i], "tinylamb_group_agg_exec_weighted_cold");
    if (!weighted_fn.empty()) {
      saw_twosum |= ga_pre[i].find("twosum.check:") != std::string::npos;
      continue;
    }
    EXPECT_NE(ga_pre[i].find("@llvm.prefetch"), std::string::npos)
        << "ga.pre." << i;
    EXPECT_NE(ga_opt[i].find("@llvm.prefetch"), std::string::npos)
        << "ga.ll." << i;
    EXPECT_TRUE(
        ExtractIrFunction(ga_pre[i], "tinylamb_group_agg_exec_inner").empty())
        << "ga.pre." << i;
    EXPECT_TRUE(
        ExtractIrFunction(ga_opt[i], "tinylamb_group_agg_exec_inner").empty())
        << "ga.ll." << i;
    const auto outer = ExtractIrFunction(ga_pre[i], "tinylamb_group_agg_exec");
    ASSERT_FALSE(outer.empty()) << "ga.pre." << i;
    EXPECT_NE(ga_pre[i].find("!alias.scope"), std::string::npos)
        << "ga.pre." << i;
    EXPECT_NE(ga_pre[i].find("!noalias"), std::string::npos) << "ga.pre." << i;
    EXPECT_NE(ga_opt[i].find("!alias.scope"), std::string::npos)
        << "ga.ll." << i;
    EXPECT_NE(ga_opt[i].find("!noalias"), std::string::npos) << "ga.ll." << i;
    const auto header = outer.substr(0, outer.find('\n'));
    const auto params = ExtractIrParams(header);
    // gids, count, desc, state_buf (4 register args).
    ASSERT_EQ(params.size(), 4U) << header;
    EXPECT_NE(params[3].find("noalias"), std::string::npos) << header;
    EXPECT_NE(params[3].find("dereferenceable("), std::string::npos) << header;
    EXPECT_EQ(params[3].find("writeonly"), std::string::npos) << header;
    EXPECT_TRUE(HasNoCaptureAttr(params[3])) << header;
    for (size_t p : {size_t{0}, size_t{2}}) {
      EXPECT_NE(params[p].find("readonly"), std::string::npos) << params[p];
      EXPECT_EQ(params[p].find("noalias"), std::string::npos) << params[p];
      EXPECT_TRUE(HasNoCaptureAttr(params[p])) << params[p];
    }
    if (ga_pre[i].find("@TinylambExactAddBits(") != std::string::npos) {
      saw_exact_ga = true;
      const auto exact_decl =
          ExtractIrDeclare(ga_pre[i], "TinylambExactAddBits");
      EXPECT_FALSE(exact_decl.empty());
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
      EXPECT_NE(exact_decl.find("preserve_mostcc"), std::string::npos)
          << exact_decl;
#endif
    } else {
      saw_int_ga = true;
      for (const auto& blk : ParseIrBlocks(outer)) {
        if (blk.label == "entry" || blk.label == "ga.unit" ||
            blk.label == "ga.multi" || blk.label == "ga.dense") {
          continue;
        }
        EXPECT_EQ(blk.body.find("load ptr"), std::string::npos) << blk.label;
      }
    }
  }
  EXPECT_TRUE(saw_int_ga);
  EXPECT_TRUE(saw_exact_ga);
  EXPECT_TRUE(saw_twosum);

  // Inline INT64 probing is Tier C0 AOT C++ ProbeFlatAoS16Batch and emits
  // zero LLVM modules.
  EXPECT_TRUE(dump.ReadMatching("tinylamb_probe-", ".pre.ll").empty());
  EXPECT_TRUE(dump.ReadMatching("tinylamb_probe-", ".ll").empty());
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

TEST(JitTest, Step0ProbeBatchPrefetchBoundaries) {
  auto link_key = [](std::vector<FlatAoS16Slot>& slots, size_t mask,
                     std::vector<LowProbe::Entry>& entries, size_t entry,
                     size_t row, uint64_t hash, int64_t key) {
    const size_t start = HashSpec::Bucket(hash, mask);
    size_t pos = start;
    while (slots[pos].head != FlatAoS16Slot::kEmpty && slots[pos].key != key) {
      pos = (pos + 1) & mask;
      ASSERT_NE(pos, start);
    }
    const size_t head = static_cast<size_t>(slots[pos].head);
    slots[pos] = {.key = key, .head = entry};
    entries[entry] = {row, head};
  };

  for (size_t mask : {size_t{15}, size_t{4095}}) {
    const size_t cap = mask + 1;
    std::vector<FlatAoS16Slot> slots(cap);
    std::vector<LowProbe::Entry> entries(cap / 2);
    for (size_t e = 0; e < entries.size(); ++e) {
      const int64_t k = static_cast<int64_t>(e * 7 - 100);
      link_key(slots, mask, entries, e, e, HashInt64(k), k);
    }
    auto expected_head = [&](int64_t k) -> size_t {
      const size_t start = HashSpec::Bucket(HashInt64(k), mask);
      size_t pos = start;
      while (slots[pos].head != FlatAoS16Slot::kEmpty && slots[pos].key != k) {
        pos = (pos + 1) & mask;
        if (pos == start) return SIZE_MAX;
      }
      return slots[pos].head == FlatAoS16Slot::kEmpty
                 ? SIZE_MAX
                 : static_cast<size_t>(slots[pos].head);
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

      ProbeFlatAoS16Batch(slots.data(), mask, col.data(), nullptr, kBase,
                          kBegin, count, out_dense.data());
      ProbeFlatAoS16Batch(slots.data(), mask, col.data(), sel.data(), kBase,
                          kBegin, count, out_sel.data());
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
    std::vector<FlatAoS16Slot> slots(kMask + 1);
    for (size_t i = 0; i <= kMask; ++i) {
      slots[i] = {.key = static_cast<int64_t>(i), .head = i};
    }
    std::vector<int64_t> misses(17, -999999);
    std::vector<size_t> out(17, 0);
    ProbeFlatAoS16Batch(slots.data(), kMask, misses.data(), nullptr, 0, 0, 17,
                        out.data());
    for (size_t v : out) EXPECT_EQ(v, SIZE_MAX);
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

  DrainBackgroundTasksForTest();
  const uint64_t before = jit_detail::TotalJitCompilesForTest();
  EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupStage(progs, &pred).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupSelection(pred).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupPackedSelection(
                   pred, std::span(&layout, 1), col_map)
                   .has_value());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), before);
  if (!JitInt64Kernels::Available()) return;

  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(progs, &pred)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileSelection(pred)));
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
  static constexpr std::array<std::string_view, 16> kForbidden{
      "noalias",
      "readonly",
      "writeonly",
      "readnone",
      "nocapture",
      "captures(",
      "nonnull",
      "noundef",
      "dereferenceable",
      "dereferenceable_or_null",
      "willreturn",
      "nofree",
      "nosync",
      "memory(",
      "cold",
      "nofpclass"};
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

uint64_t MixProbeKey(int64_t key) noexcept { return HashInt64(key); }

}  // namespace

TEST(JitTest, M5DefaultTierRoutingEnvParsingAndCacheIsolation) {
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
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
  const LambScalar str_like(
      {{LambScalar::Kind::kInput, 0, 0, {}, ValueType::kVarChar},
       {LambScalar::Kind::kInput, 1, 0, {}, ValueType::kVarChar},
       {LambScalar::Kind::kBinary, 0, 1, BinaryOperation::kLike}});
  const JitGroupAggSpec ga_specs[] = {
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1}};

  // Pure fixed-width/StringSlice stages (explicit SIMD) and group-agg default
  // to Tier A; non-SIMD stages (e.g. LIKE) default to Tier B (O2).
  const auto c1 = counts();
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(str_like)));
  ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  const auto c2 = counts();
  EXPECT_EQ(c2[0] - c1[0], 2U);
  EXPECT_EQ(c2[1] - c1[1], 1U);
  EXPECT_EQ(c2[2] - c1[2], 0U);

  // Both JIT caches partition by tier.
  {
    const ScopedTier force_d(Tier::kTierD);
    EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
    EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(
        WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  }
  const auto c3 = counts();
  EXPECT_EQ(c3[0] - c2[0], 0U);
  EXPECT_EQ(c3[1] - c2[1], 0U);
  EXPECT_EQ(c3[2] - c2[2], 2U);

  // Re-requesting default-tier kernels hits their existing A/B cache entries.
  EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
  ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  EXPECT_EQ(counts(), c3);

  // TINYLAMB_JIT_TIER=b forces Tier B onto both stage and group-agg;
  // TINYLAMB_JIT_TIER=a hits the default Tier A stage and forces Tier A onto
  // the LIKE (non-SIMD) stage.
  {
    const ScopedEnvVar env_b("TINYLAMB_JIT_TIER", "b");
    EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
    ASSERT_TRUE(
        WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  }
  {
    const ScopedEnvVar env_a("TINYLAMB_JIT_TIER", "a");
    EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(str_like)));
  }
  const auto c4 = counts();
  EXPECT_EQ(c4[0] - c3[0], 1U);
  EXPECT_EQ(c4[1] - c3[1], 2U);
  EXPECT_EQ(c4[2] - c3[2], 0U);

  // Explicit SIMD (rof_planned) shares the default Tier A SIMD cache entry.
  {
    const LambScalar* ps[] = {&stage};
    StageProgram sp = StageProgram::Build(nullptr, ps);
    PlanStageRegions(sp);
    ASSERT_TRUE(sp.rof_planned);
    auto k = JitInt64Kernels::CompileStage(stage, nullptr, {}, &sp);
    ASSERT_TRUE(k);
    EXPECT_TRUE(k->WasCacheHit());
  }
  EXPECT_EQ(counts(), c4);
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

  IrDumpCapture dump_a;
  const uint64_t a_before =
      jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA);
  {
    const ScopedTier force_a(Tier::kTierA);
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(bitnot)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(affine)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(dbl_add)));
  }

  EXPECT_EQ(jit_detail::TotalJitCompilesByTierForTest(Tier::kTierA) - a_before,
            3U);
  EXPECT_TRUE(dump_a.ReadMatching("tinylamb_probe-", ".pre.ll").empty());
  for (std::string_view tag : {"tinylamb_scalar_stage-"}) {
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
      // Explicit <W x T> SIMD is emitted directly (not via LoopVectorize);
      // verify non-SIMD (e.g. packed) stays scalar if compiled without SIMD.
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

  const JitPackedLayout packed_layout{.bits = 64};
  const uint8_t packed_map[] = {0};
  const auto packed_pred = PredicateStage(BinaryOperation::kLessThan);
  IrDumpCapture dump;
  {
    const ScopedTier force_d(Tier::kTierD);
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(affine)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(bitnot)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(text_cmp)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(num_cmp)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(wide_progs)));
    ASSERT_TRUE(JitInt64Kernels::CompilePackedSelection(
        packed_pred, std::span(&packed_layout, 1), packed_map));
    ASSERT_TRUE(
        WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  }
  EXPECT_TRUE(dump.ReadMatching("tinylamb_probe-", ".pre.ll").empty());

  auto has_unaligned_i64_load = [](std::string_view ir) {
    size_t pos = 0;
    while ((pos = ir.find("load i64, ptr", pos)) != std::string_view::npos) {
      const size_t eol = ir.find('\n', pos);
      const auto line = ir.substr(
          pos, eol == std::string_view::npos ? ir.size() - pos : eol - pos);
      if (line.ends_with("align 1") ||
          line.find("align 1,") != std::string_view::npos) {
        return true;
      }
      pos += 13;
    }
    return false;
  };
  size_t total_checked = 0;
  bool saw_unaligned_i64 = false;
  bool saw_text_helper = false;
  bool saw_numeric_helper = false;
  for (std::string_view tag :
       {"tinylamb_scalar_stage-", "tinylamb_group_agg-"}) {
    const auto pre_files = dump.ReadMatching(tag, ".pre.ll");
    const auto opt_files = dump.ReadMatching(tag, ".ll");
    ASSERT_FALSE(pre_files.empty()) << tag;
    ASSERT_EQ(pre_files.size(), opt_files.size()) << tag;
    for (size_t i = 0; i < pre_files.size(); ++i) {
      const std::string label = std::string(tag) + std::to_string(i);
      ExpectNoOptionalTierDAnnotations(pre_files[i], label + ".pre", true);
      ExpectNoOptionalTierDAnnotations(opt_files[i], label + ".ll", true);
      if (has_unaligned_i64_load(pre_files[i])) {
        saw_unaligned_i64 |= has_unaligned_i64_load(opt_files[i]);
      }
      saw_text_helper |=
          pre_files[i].find("@TinylambCompareText(") != std::string::npos ||
          pre_files[i].find("@TinylambCompareTextOrd(") != std::string::npos;
      saw_numeric_helper |=
          pre_files[i].find("@TinylambNumericOpRegs(") != std::string::npos ||
          pre_files[i].find("@TinylambNumericOpRegsArith(") !=
              std::string::npos ||
          pre_files[i].find("@TinylambNumericOp(") != std::string::npos;
      ++total_checked;
    }
  }
  EXPECT_EQ(total_checked, 7U);
  EXPECT_TRUE(saw_unaligned_i64);
  EXPECT_TRUE(saw_text_helper);
  EXPECT_TRUE(saw_numeric_helper);

  // Stripping still runs when TINYLAMB_JIT_DISABLE_OPT=1.
  IrDumpCapture dump_noopt;
  {
    const ScopedEnvVar no_opt("TINYLAMB_JIT_DISABLE_OPT", "1");
    const ScopedTier force_d(Tier::kTierD);
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(wide_progs)));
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
                                       .nullable = true,
                                       .needs_count = true},
                                      {.kind = JitStageAggKind::kSumDouble,
                                       .meta_kind_byte = 3,
                                       .nullable = true,
                                       .lazy_exact_f64 = true}};

  struct Bundle {
    std::optional<JitInt64Kernels> k_i, k_fused, k_div, k_dist, k_safe, k_iferr,
        k_packed;
    std::optional<JitInt64Kernels> ga;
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
    b.ga = JitInt64Kernels::CompileGroupedAggStage(ga_specs);
    ASSERT_TRUE(b.k_i && b.k_fused && b.k_div && b.k_dist && b.k_safe &&
                b.k_iferr && b.k_packed && b.ga)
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
    const JitPackedInput p_in{
        .codes = codes, .first_row = 0, .nulls = na.data(), .base = 0};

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

  // Probe (incl. mask=4095 prefetch path) & GroupAgg.
  constexpr size_t kBucketMask = 4095;
  std::vector<int64_t> probe_col(64);
  for (size_t i = 0; i < probe_col.size(); ++i) {
    probe_col[i] = static_cast<int64_t>(i * 17 - 100);
  }
  std::array<std::vector<size_t>, 3> found;
  for (size_t t = 0; t < kTiers.size(); ++t) {
    std::vector<FlatAoS16Slot> slots(kBucketMask + 1);
    std::vector<LowProbe::Entry> entries(32);
    for (size_t i = 0; i < 32; ++i) {
      const int64_t k = probe_col[i * 2];
      size_t pos = HashSpec::Bucket(MixProbeKey(k), kBucketMask);
      while (slots[pos].head != FlatAoS16Slot::kEmpty && slots[pos].key != k) {
        pos = (pos + 1) & kBucketMask;
      }
      entries[i] = {i + 10, static_cast<size_t>(slots[pos].head)};
      slots[pos] = {.key = k, .head = i};
    }
    found[t].assign(probe_col.size(), 0);
    ProbeFlatAoS16Batch(slots.data(), kBucketMask, probe_col.data(), nullptr, 0,
                        0, probe_col.size(), found[t].data());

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
      AggStateBuf state(bundles[t].ga->AggLayout(), 1);
      ASSERT_EQ(
          RunGroupAgg(bundles[t].ga, gids, 3, cvals, cnulls, state.data()), 1U);
      ExactF64Sum exact;
      exact.Add(0.1);
      state.SetExact(0, 2, &exact);
      ASSERT_EQ(RunGroupAgg(bundles[t].ga, gids + 1, 2, cvals, cnulls,
                            state.data(), nullptr, 1),
                2U);
      EXPECT_EQ(state.Count(0, 0), 3);
      EXPECT_EQ(state.Count(0, 1), 2);
      EXPECT_EQ(state.IntTotal(0, 1), 40);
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
  const JitGroupAggSpec ga_specs[] = {{.kind = JitStageAggKind::kSumInt64,
                                       .meta_kind_byte = 1,
                                       .nullable = true}};
  const JitGroupAggSpec count_specs[] = {{.kind = JitStageAggKind::kCountStar}};

  auto k_stage = JitInt64Kernels::CompileStage(affine);
  auto k_two = JitInt64Kernels::CompileStage(two_progs);
  auto k_fused = JitInt64Kernels::CompileStage(affine, &pred);
  auto k_packed = JitInt64Kernels::CompilePackedSelection(
      pred, std::span(&dict_layout, 1), col_map);
  auto ga = JitInt64Kernels::CompileGroupedAggStage(ga_specs);
  auto ga_cnt = JitInt64Kernels::CompileGroupedAggStage(count_specs);
  ASSERT_TRUE(k_stage && k_two && k_fused && k_packed && ga && ga_cnt);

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
  std::array<uint64_t, 2> p_nulls{};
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
  {
    const JitPackedInput p_off{.codes = p_codes,
                               .first_row = 0,
                               .nulls = p_nulls.data(),
                               .dictionary = dict_bytes,
                               .null_offset = 64};
    expect_violation(
        [&] {
          EXPECT_EQ(k_packed->RunPackedSelection(
                        std::span(&p_off, 1), 4, lits.data(),
                        reinterpret_cast<uint32_t*>(p_nulls.data() + 1)),
                    UINT64_MAX);
        },
        "packed logical==nulls+word1");
  }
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

  // JitInt64Kernels::RunGroupedAggStage.
  AggStateBuf ga_buf(ga->AggLayout(), 1);
  ASSERT_GE(ga->AggLayout().record_bytes, 24U);
  std::array<uint32_t, 2> gids{0, 0};
  std::array<int64_t, 2> vals{11, 22};
  uint64_t vnull = 0;
  const int64_t* cvals[] = {vals.data()};
  const uint64_t* cnulls[] = {&vnull};
  alignas(8) std::array<uint32_t, 12> raw_zero{};
  alignas(8) std::array<uint32_t, 12> raw_ones{1, 1};
  ASSERT_GE(sizeof(raw_zero), ga->AggLayout().record_bytes);
  expect_violation(
      [&] {
        EXPECT_EQ(RunGroupAgg(ga, raw_zero.data(), 2, cvals, cnulls,
                              reinterpret_cast<uint8_t*>(raw_zero.data())),
                  0U);
      },
      "ga state==gids");
  EXPECT_EQ(raw_zero[0], 0U);
  const int64_t* bad_cvals[] = {
      reinterpret_cast<const int64_t*>(ga_buf.data())};
  expect_violation(
      [&] {
        EXPECT_EQ(
            RunGroupAgg(ga, gids.data(), 2, bad_cvals, cnulls, ga_buf.data()),
            0U);
      },
      "ga state==col_vals[0]");
  const uint64_t* bad_cnulls[] = {
      reinterpret_cast<const uint64_t*>(ga_buf.data())};
  expect_violation(
      [&] {
        EXPECT_EQ(
            RunGroupAgg(ga, gids.data(), 2, cvals, bad_cnulls, ga_buf.data()),
            0U);
      },
      "ga state==col_nulls[0]");
  expect_violation(
      [&] {
        EXPECT_EQ(RunGroupAgg(ga, gids.data(), 2, cvals, cnulls,
                              reinterpret_cast<uint8_t*>(raw_zero.data()),
                              raw_zero.data()),
                  0U);
      },
      "ga state==mapping");
  EXPECT_EQ(raw_zero[0], 0U);
  expect_violation(
      [&] {
        EXPECT_EQ(RunGroupAgg(ga, gids.data(), 2, cvals, cnulls,
                              reinterpret_cast<uint8_t*>(raw_ones.data()),
                              nullptr, 0, raw_ones.data()),
                  0U);
      },
      "ga state==multiplicities");
  EXPECT_EQ(raw_ones[0], 1U);
  EXPECT_EQ(ga_buf.NonEmpty(0, 0), false);
  EXPECT_EQ(RunGroupAgg(ga, gids.data(), 2, cvals, cnulls, ga_buf.data()), 2U);
  EXPECT_EQ(ga_buf.IntTotal(0, 0), 33);
  AggStateBuf cnt_buf(ga_cnt->AggLayout(), 1);
  EXPECT_EQ(
      RunGroupAgg(ga_cnt, gids.data(), 2, nullptr, nullptr, cnt_buf.data()),
      2U);
  EXPECT_EQ(cnt_buf.Count(0, 0), 2);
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
  }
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
  ASSERT_TRUE(WarmStage(k_cmp64));
  ASSERT_TRUE(WarmStage(k_cmp128));
  ASSERT_TRUE(WarmStage(k_pair));
  ASSERT_TRUE(WarmStage(k_add64));
  ASSERT_TRUE(WarmStage(k_pass128));

  const auto pre_files = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opt_files = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pre_files.size(), 5U);
  ASSERT_EQ(opt_files.size(), 5U);
  for (size_t i = 0; i < pre_files.size(); ++i) {
    ExpectCommonIrInvariants(pre_files[i], "dec.pre." + std::to_string(i));
    ExpectCommonIrInvariants(opt_files[i], "dec.ll." + std::to_string(i));
    EXPECT_EQ(pre_files[i].find("TinylambReadNumericLeaf"), std::string::npos)
        << i;
    EXPECT_EQ(opt_files[i].find("TinylambReadNumericLeaf"), std::string::npos)
        << i;
    EXPECT_EQ(pre_files[i].find("TinylambFinishLane"), std::string::npos) << i;
    EXPECT_EQ(opt_files[i].find("TinylambFinishLane"), std::string::npos) << i;
    EXPECT_EQ(pre_files[i].find("alloca i64"), std::string::npos) << i;
  }
  // E10: k_cmp64 compiles to Tier A <W x i64> SIMD via TinylambPrepareDec64Cmp
  // with zero allocas and zero TinylambNumericOpRegs calls; static-scale pair
  // comparison, addition, and passthrough emit zero allocas and zero fallback
  // calls on static paths.
  EXPECT_NE(pre_files[0].find("@TinylambPrepareDec64Cmp("), std::string::npos);
  EXPECT_NE(pre_files[0].find("icmp sgt <"), std::string::npos);
  EXPECT_EQ(pre_files[0].find("alloca "), std::string::npos);
  EXPECT_EQ(pre_files[0].find("TinylambNumericOpRegs"), std::string::npos);
  EXPECT_EQ(pre_files[2].find("alloca "), std::string::npos);
  EXPECT_EQ(pre_files[2].find("TinylambNumericOpRegs"), std::string::npos);
  EXPECT_EQ(pre_files[4].find("alloca "), std::string::npos);
  EXPECT_NE(pre_files[3].find("@TinylambStoreNumericParts("),
            std::string::npos);
  EXPECT_NE(pre_files[4].find("@TinylambStoreNumericParts("),
            std::string::npos);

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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(cc)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(cl)));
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
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(nullif_cc)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(nullif_cl)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(lit_lit)));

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
    saw_eq_head |= pre_files[i].find("slice.eq.head") != std::string::npos ||
                   pre_files[i].find("sl.eq.long") != std::string::npos;
    saw_ord_pfx |= pre_files[i].find("slice.ord.pfx") != std::string::npos ||
                   pre_files[i].find("sl.ord.long") != std::string::npos;
    saw_bswap |= (pre_files[i].find("llvm.bswap.i32") != std::string::npos &&
                  pre_files[i].find("llvm.bswap.i64") != std::string::npos) ||
                 (pre_files[i].find("llvm.bswap.v") != std::string::npos &&
                  pre_files[i].find("i32(") != std::string::npos &&
                  pre_files[i].find("i64(") != std::string::npos);
    saw_memcmp |= pre_files[i].find("@TinylambMemcmp(") != std::string::npos ||
                  pre_files[i].find("@memcmp(") != std::string::npos;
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
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(like_cc)));
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(not_like_cl)));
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

  // DI-13: trailing unused num_inputs canonicalizes onto the same cache entry,
  // while num_frame_slots remains isolated.
  auto wider_in = sparse;
  wider_in.num_inputs = 4;
  EXPECT_TRUE(JitInt64Kernels::LookupStage(wider_in));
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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(cse_sub)));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "cse_sub.pre");
    size_t count_vec = 0;
    size_t count_scalar = 0;
    for (size_t pos = 0; (pos = pres[0].find("@llvm.ssub.with.overflow.v",
                                             pos)) != std::string::npos;
         ++pos) {
      if (pres[0].rfind("call ", pos) >= pos - 30) ++count_vec;
    }
    for (size_t pos = 0;
         (pos = pres[0].find("call { i64, i1 } @llvm.ssub.with.overflow.i64",
                             pos)) != std::string::npos;
         ++pos) {
      ++count_scalar;
    }
    // CSE deduplicates `frame[0] - x` across both roots; L18 emits only the
    // requested `kSingleHot` SIMD module (1 vec ssub, 0 scalar tail/gen).
    EXPECT_EQ(count_vec, 1U);
    EXPECT_EQ(count_scalar, 0U);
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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(slice_eq)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(slice_lt)));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pres.size(), 2U);
    ASSERT_EQ(opts.size(), 2U);
    bool saw_eq_head = false;
    bool saw_ord_pfx = false;
    for (const auto& ir : pres) {
      ExpectCommonIrInvariants(ir, "slice_hdr.pre");
      if (ir.find("slice.eq.head") != std::string::npos ||
          ir.find("sl.eq.long") != std::string::npos) {
        saw_eq_head = true;
      }
      if (ir.find("slice.ord.pfx") != std::string::npos ||
          ir.find("sl.ord.long") != std::string::npos) {
        saw_ord_pfx = true;
      }
    }
    for (const auto& ir : opts) {
      ExpectCommonIrInvariants(ir, "slice_hdr.ll");
    }
    EXPECT_TRUE(saw_eq_head);
    EXPECT_TRUE(saw_ord_pfx);
  }

  // Cache-key isolation on num_derived.
  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(slice_eq)));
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
            "stage(domains=1,scan=0,project=1,call_tile=1,barrier=per_lane,"
            "regime=strict)");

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
    ASSERT_TRUE(WarmStage(k_post));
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
    ASSERT_TRUE(WarmStage(k_lane));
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
        if (blk.label == "packed.body.b" || blk.label == "packed.simd.b") {
          saw_body = true;
          EXPECT_EQ(blk.body.find("icmp ult"), std::string::npos)
              << "w=" << int(w) << "\n"
              << blk.body;
          EXPECT_EQ(blk.body.find("load i24"), std::string::npos);
          EXPECT_EQ(blk.body.find("load i40"), std::string::npos);
          EXPECT_EQ(blk.body.find("load i56"), std::string::npos);
          EXPECT_TRUE(blk.body.find("load i64") != std::string::npos ||
                      blk.body.find("llvm.masked.gather.v") !=
                          std::string::npos)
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
    ASSERT_TRUE(WarmStage(kernel));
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
      ASSERT_TRUE(WarmStage(kernel));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
      ASSERT_EQ(pres.size(), 1U);
      ASSERT_EQ(opts.size(), 1U);
      ExpectCommonIrInvariants(opts[0], "divmagic.imm");
      EXPECT_EQ(opts[0].find(" sdiv "), std::string::npos);
      EXPECT_EQ(opts[0].find(" srem "), std::string::npos);
      if (d == 2 || d == 8 || d == (int64_t{1} << 62)) {
        // Tier B IndVarSimplify may rewrite the outer 64-row strip-mine IV
        // `count - blk` as `count + mul(indvar, -64)`; verify zero `mul` in
        // .pre.ll and zero i128/vector multiplies in .ll.
        EXPECT_EQ(pres[0].find(" mul "), std::string::npos) << pres[0];
        EXPECT_EQ(opts[0].find(" mul i128"), std::string::npos) << opts[0];
        EXPECT_EQ(opts[0].find(" mul <"), std::string::npos) << opts[0];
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
    ASSERT_TRUE(WarmStage(kernel));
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
    ASSERT_TRUE(WarmStage(kernel));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    if (!pres.empty()) {
      EXPECT_TRUE(pres[0].find("icmp ule i64") != std::string::npos ||
                  pres[0].find("icmp ule <") != std::string::npos)
          << pres[0];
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
    ASSERT_TRUE(WarmStage(kernel));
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
    ASSERT_TRUE(WarmStage(kernel));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_TRUE(pres[0].find("icmp ule i64") != std::string::npos ||
                pres[0].find("icmp ule <") != std::string::npos)
        << pres[0];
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
    ASSERT_TRUE(WarmStage(kernel));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    if (!pres.empty()) {
      ExpectCommonIrInvariants(pres[0], "sqrt.pre");
      EXPECT_TRUE(pres[0].find("@llvm.sqrt.f64") != std::string::npos ||
                  pres[0].find("@llvm.sqrt.v") != std::string::npos)
          << pres[0];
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
    ASSERT_TRUE(WarmStage(kernel));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    if (!pres.empty()) {
      ExpectCommonIrInvariants(pres[0], "ieeediv.pre");
      EXPECT_TRUE(pres[0].find("fdiv double") != std::string::npos ||
                  pres[0].find("fdiv <") != std::string::npos)
          << pres[0];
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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(date_diff)));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pres.size(), 1U);
    ASSERT_EQ(opts.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "m3_date.pre");
    ExpectCommonIrInvariants(opts[0], "m3_date.ll");
    EXPECT_EQ(pres[0].find("!invariant.load"), std::string::npos);
    EXPECT_NE(pres[0].find("simd.hot.b:"), std::string::npos);
    EXPECT_NE(pres[0].find("simd.hot.b:"), std::string::npos);
    EXPECT_EQ(pres[0].find("simd.warm.b:"), std::string::npos);
    EXPECT_EQ(pres[0].find("stage_gen.b:"), std::string::npos);
    for (const auto& blk : ParseIrBlocks(pres[0])) {
      if (blk.label == "simd.hot.b") {
        EXPECT_NE(blk.body.find("sub nsw <"), std::string::npos) << blk.body;
        EXPECT_NE(blk.body.find("getelementptr inbounds"), std::string::npos);
        EXPECT_EQ(blk.body.find("ssub.with.overflow"), std::string::npos);
        EXPECT_EQ(blk.body.find("bm.scan"), std::string::npos);
      }
    }
    const auto outer = ExtractIrFunction(pres[0], "tinylamb_scalar_stage");
    ASSERT_FALSE(outer.empty());
    const auto hdr = outer.substr(0, outer.find('\n'));
    EXPECT_NE(hdr.find("nonnull"), std::string::npos) << hdr;
    EXPECT_NE(hdr.find("dereferenceable(32)"), std::string::npos) << hdr;
    const auto outer_opt = ExtractIrFunction(opts[0], "tinylamb_scalar_stage");
    ASSERT_FALSE(outer_opt.empty());
    const auto opt_hdr = outer_opt.substr(0, outer_opt.find('\n'));
    EXPECT_NE(opt_hdr.find("dereferenceable(32)"), std::string::npos)
        << opt_hdr;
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

  // Scalar bit_count gets !range [0, 65) metadata (stripped in Tier D).
  {
    const LambScalar bc({{kInput, 0},
                         Inst(kCallBuiltin, 0, 0, {}, ValueType::kInt64, {},
                              SF::kBitCount, 1)});
    ASSERT_TRUE(bc.Valid());
    IrDumpCapture dump;
    auto k = JitInt64Kernels::CompileStage(bc);
    ASSERT_TRUE(k);
    ASSERT_TRUE(k->WarmStageVariantForTest(2));
    const auto pres =
        dump.ReadMatching("tinylamb_scalar_stage_gen-", ".pre.ll");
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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(date_diff)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(bc)));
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
    ASSERT_TRUE(WarmStage(kernel));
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
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(masked_date)));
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
  const std::vector<JitGroupAggSpec> k2_specs = {
      {.kind = Agg::kCountStar},
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1, .nullable = true},
  };
  {
    IrDumpCapture dump;
    ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(k2_specs),
                             /*dense=*/false, /*single=*/true));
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
  {
    // Wide (>3 non-COUNT(*)) specs skip SSA-PHI single-group promotion so
    // accumulators stay in L1-hot `rec0` instead of spilling 20+ PHIs to stack.
    IrDumpCapture dump;
    ASSERT_TRUE(
        WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(int_specs)));
    const auto pres = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    ExpectCommonIrInvariants(pres[0], "ga_wide.pre");
    EXPECT_EQ(pres[0].find("single.k2.b:"), std::string::npos);
  }
  // Compile outside IrDumpCapture so parity exercises the active tier (incl.
  // Tier D CheckGroupAggDisjoint with gids == nullptr).
  auto kernel = JitInt64Kernels::CompileGroupedAggStage(int_specs);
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
      AggStateBuf ref(kernel->AggLayout(), 1), got(kernel->AggLayout(), 1);
      ref.SetNonEmpty(0, 2);
      ref.SetIntTotal(0, 2, 0);
      ref.SetNonEmpty(0, 3);
      ref.SetValue(0, 3, 42);
      ref.SetNonEmpty(0, 4);
      ref.SetValue(0, 4, -42);
      got.words = ref.words;
      ASSERT_EQ(
          RunGroupAgg(kernel, gids.data(), n, col_v, col_n, ref.data(), mp), n);
      ASSERT_EQ(RunGroupAgg(kernel, nullptr, n, col_v, col_n, got.data(), mp),
                n);
      EXPECT_EQ(got.words, ref.words) << "n=" << n;
    }
  }

  // K5a overflow + cancellation: [INT64_MAX, 0, 1, 0, -1] overflows lane 0 and
  // replays into Int128 for exact INT64_MAX (and all-NULL preserves sentinels).
  const std::vector<JitGroupAggSpec> sum_only = {{.kind = Agg::kSumInt64,
                                                  .meta_kind_byte = 1,
                                                  .nullable = true,
                                                  .needs_count = true}};
  auto sk = JitInt64Kernels::CompileGroupedAggStage(sum_only);
  ASSERT_TRUE(sk);
  {
    const int64_t data[] = {INT64_MAX, 0, 1, 0, -1};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    AggStateBuf state(sk->AggLayout(), 1);
    ASSERT_EQ(RunGroupAgg(sk, nullptr, 5, cv, cn, state.data()), 5U);
    EXPECT_EQ(state.Count(0, 0), 5);
    EXPECT_EQ(state.Value(0, 0), INT64_MAX);
    EXPECT_EQ(state.High(0, 0), 0);
    EXPECT_EQ(state.Tag(0, 0), 1U);
  }
  {
    const int64_t data[] = {INT64_MIN, 0, -1, 0, 1};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    AggStateBuf state(sk->AggLayout(), 1);
    ASSERT_EQ(RunGroupAgg(sk, nullptr, 5, cv, cn, state.data()), 5U);
    EXPECT_EQ(state.Count(0, 0), 5);
    EXPECT_EQ(state.Value(0, 0), INT64_MIN);
    EXPECT_EQ(state.High(0, 0), -1);
  }
  {
    const int64_t data[] = {INT64_MAX, INT64_MAX};
    const uint64_t all_null = 3ULL;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&all_null};
    AggStateBuf state(sk->AggLayout(), 1);
    state.SetValue(0, 0, 0x1234);
    state.SetHigh(0, 0, 0x5678);
    ASSERT_EQ(RunGroupAgg(sk, nullptr, 2, cv, cn, state.data()), 2U);
    EXPECT_EQ(state.Count(0, 0), 0);
    EXPECT_EQ(state.Value(0, 0), 0x1234);
    EXPECT_EQ(state.High(0, 0), 0x5678);
    EXPECT_EQ(state.Tag(0, 0), 0U);
  }

  // COUNT overflow bails cleanly to the general loop and applies exact prefix.
  {
    const int64_t data[] = {1, 2, 3, 4, 5};
    const uint64_t no_null = 0;
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    AggStateBuf state(sk->AggLayout(), 1);
    state.SetCount(0, 0, INT64_MAX - 2);
    state.SetValue(0, 0, 10);
    EXPECT_EQ(RunGroupAgg(sk, nullptr, 5, cv, cn, state.data()), 2U);
    EXPECT_EQ(state.Count(0, 0), INT64_MAX);
    EXPECT_EQ(state.Value(0, 0), 13);
  }

  // Weighted gids == nullptr stays safe (general loop uses gid = 0).
  {
    const int64_t data[] = {10, 20};
    const uint64_t no_null = 0;
    const uint32_t weights[] = {3, 2};
    const int64_t* cv[] = {data};
    const uint64_t* cn[] = {&no_null};
    AggStateBuf state(sk->AggLayout(), 1);
    ASSERT_EQ(
        RunGroupAgg(sk, nullptr, 2, cv, cn, state.data(), nullptr, 0, weights,
                    JitInt64Kernels::GroupedAggEncoding::kRepresentatives),
        2U);
    EXPECT_EQ(state.Count(0, 0), 5);
    EXPECT_EQ(state.Value(0, 0), 70);
  }

  // MIN(double) NaN rejection: zero stores when row 0 fails; tile fallback
  // applies the exact clean prefix and returns the exact failing row.
  const std::vector<JitGroupAggSpec> min_d = {
      {.kind = Agg::kMinDouble, .meta_kind_byte = 3, .needs_count = true}};
  auto mk = JitInt64Kernels::CompileGroupedAggStage(min_d);
  ASSERT_TRUE(mk);
  {
    std::vector<double> ds(1200, 5.0);
    ds[0] = std::numeric_limits<double>::quiet_NaN();
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(ds.data())};
    AggStateBuf state(mk->AggLayout(), 1);
    state.SetValue(0, 0, 0x999);
    EXPECT_EQ(RunGroupAgg(mk, nullptr, ds.size(), cv, nullptr, state.data()),
              0U);
    EXPECT_EQ(state.Count(0, 0), 0);
    EXPECT_EQ(state.Value(0, 0), 0x999);
    EXPECT_EQ(state.Tag(0, 0), 0U);

    ds[0] = 5.0;
    ds[10] = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(RunGroupAgg(mk, nullptr, ds.size(), cv, nullptr, state.data()),
              10U);
    EXPECT_EQ(state.Count(0, 0), 10);
    EXPECT_EQ(state.F64(0, 0), 5.0);
    EXPECT_EQ(state.Tag(0, 0), 3U);

    std::fill(state.words.begin(), state.words.end(), 0);
    state.SetValue(0, 0, 0x999);
    ds[10] = 2.0;
    ds[1100] = std::numeric_limits<double>::quiet_NaN();
    EXPECT_EQ(RunGroupAgg(mk, nullptr, ds.size(), cv, nullptr, state.data()),
              1100U);
    EXPECT_EQ(state.Count(0, 0), 1100);
    EXPECT_EQ(state.F64(0, 0), 2.0);
    EXPECT_EQ(state.Tag(0, 0), 3U);
  }

  // SUM(double): lazy inline TwoSum exact/inexact + ExactF64Sum* + NaN guard.
  {
    const std::vector<JitGroupAggSpec> lazy_s = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true, .needs_count = true}};
    auto lk = JitInt64Kernels::CompileGroupedAggStage(lazy_s);
    ASSERT_TRUE(lk);
    const double exact_vals[] = {1.0, 2.0, 3.0, 4.0};
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(exact_vals)};
    AggStateBuf state(lk->AggLayout(), 1);
    ASSERT_EQ(RunGroupAgg(lk, nullptr, 4, cv, nullptr, state.data()), 4U);
    EXPECT_EQ(state.Count(0, 0), 4);
    EXPECT_EQ(state.F64(0, 0), 10.0);
    EXPECT_EQ(state.Tag(0, 0), 3U);

    const double inexact[] = {1e16, 1.0};
    const int64_t* icv[] = {reinterpret_cast<const int64_t*>(inexact)};
    AggStateBuf istate(lk->AggLayout(), 1);
    istate.SetValue(0, 0, 0xabc);
    EXPECT_EQ(RunGroupAgg(lk, nullptr, 2, icv, nullptr, istate.data()), 1U);
    EXPECT_EQ(istate.Count(0, 0), 1);
    EXPECT_EQ(istate.F64(0, 0), 1e16);
    EXPECT_EQ(istate.Tag(0, 0), 3U);
  }
  {
    const std::vector<JitGroupAggSpec> exact_and_min = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = false, .needs_count = true},
        {.kind = Agg::kMinDouble, .meta_kind_byte = 3, .needs_count = true}};
    auto ek = JitInt64Kernels::CompileGroupedAggStage(exact_and_min);
    ASSERT_TRUE(ek);
    ExactF64Sum acc;
    const double ds[] = {1e16, 1.0, std::numeric_limits<double>::quiet_NaN(),
                         -1e16};
    const int64_t* cv[] = {reinterpret_cast<const int64_t*>(ds),
                           reinterpret_cast<const int64_t*>(ds)};
    AggStateBuf state(ek->AggLayout(), 1);
    state.SetExact(0, 0, &acc);
    EXPECT_EQ(RunGroupAgg(ek, nullptr, 4, cv, nullptr, state.data()), 2U);
    EXPECT_EQ(state.Count(0, 0), 2);
    EXPECT_EQ(state.Count(0, 1), 2);
    EXPECT_EQ(state.F64(0, 1), 1.0);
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
    auto dk = JitInt64Kernels::CompileGroupedAggStage(specs);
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
      AggStateBuf ref(dk->AggLayout(), 1), got(dk->AggLayout(), 1);
      ASSERT_EQ(RunGroupAgg(dk, gids.data(), seq.size(), cv.data(), nullptr,
                            ref.data()),
                seq.size());
      ASSERT_EQ(
          RunGroupAgg(dk, nullptr, seq.size(), cv.data(), nullptr, got.data()),
          seq.size());
      EXPECT_EQ(got.words, ref.words) << "width=" << width;
    }
  }

  // Out-of-range JitStageAggKind must fail closed instead of indexing cur[-1].
  const JitGroupAggSpec bad_spec{.kind = static_cast<Agg>(99)};
  EXPECT_FALSE(JitInt64Kernels::CompileGroupedAggStage(std::span(&bad_spec, 1))
                   .has_value());
}

TEST(JitTest, GroupAggK5bUnalignedBitmapStraddle) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Agg = JitStageAggKind;
  auto bits = [](double v) { return std::bit_cast<uint64_t>(v); };
  const std::vector<JitGroupAggSpec> sum_d_spec = {
      {.kind = Agg::kSumDouble, .nullable = true, .lazy_exact_f64 = false}};
  auto ga_sum_d = JitInt64Kernels::CompileGroupedAggStage(sum_d_spec);
  ASSERT_TRUE(ga_sum_d);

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
  AggStateBuf s_buf(ga_sum_d->AggLayout(), 1);
  AggStateBuf g_buf(ga_sum_d->AggLayout(), 1);
  s_buf.SetExact(0, 0, &got_s);
  g_buf.SetExact(0, 0, &got_g);

  ASSERT_EQ(
      RunGroupAgg(ga_sum_d, nullptr, cnt, cv, cn, s_buf.data(), nullptr, off),
      cnt);
  ASSERT_EQ(RunGroupAgg(ga_sum_d, gids.data(), cnt, cv, cn, g_buf.data(),
                        nullptr, off),
            cnt);

  EXPECT_EQ(s_buf.Count(0, 0), g_buf.Count(0, 0));
  EXPECT_EQ(bits(got_s.Round()), bits(ref.Round()));
  EXPECT_EQ(bits(got_g.Round()), bits(ref.Round()));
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
    ASSERT_TRUE(WarmStage(kernel));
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
    EXPECT_NE(pres[0].find("s7.skip:"), std::string::npos);
    EXPECT_NE(pres[0].find("s7.all:"), std::string::npos);
    EXPECT_NE(pres[0].find("s7.sparse:"), std::string::npos);
    EXPECT_NE(pres[0].find("s7.mid:"), std::string::npos);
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
  {
    // Drop 1 row in block 0 so l10.all starts at cursor=63, hitting the
    // word-straddle path (vn.hi / st_hi) for all SIMD widths W in {2, 4, 8}.
    std::vector<int64_t> fc(128, 1);
    fc[63] = -1;
    std::vector<int64_t> pcol(128);
    std::vector<uint64_t> f_nulls(2, 0);
    std::vector<uint64_t> p_nulls(2, 0);
    std::vector<int64_t> out(128, 0);
    std::vector<uint64_t> nf(2, ~uint64_t{0});
    std::vector<uint32_t> rows(128, 0);
    for (size_t i = 0; i < 128; ++i) pcol[i] = static_cast<int64_t>(i);
    p_nulls[0] = uint64_t{1} << 7;
    p_nulls[1] = (uint64_t{1} << 0) | (uint64_t{1} << 1);  // out idx 63 & 64
    const LambScalar::Input fin{fc.data(), f_nulls.data()};
    const LambScalar::Input pin{pcol.data(), p_nulls.data()};
    const LambScalar::Output outputs[] = {
        {&pin, nullptr, out.data(), nf.data()}};
    ASSERT_EQ(
        kernel->RunStage(outputs, nullptr, 128, &fin, nullptr, rows.data()),
        127U);
    EXPECT_EQ(nf[0], (uint64_t{1} << 7) | (uint64_t{1} << 63));
    EXPECT_EQ(nf[1], uint64_t{1} << 0);
    EXPECT_EQ(rows[63], 64U);
    EXPECT_EQ(rows[126], 127U);
    EXPECT_EQ(out[126], 137);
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

  // rof_planned = true with !columns.empty() (links.sources) must stay on
  // explicit SIMD by mirroring aliased filter input bindings (no out_of_range).
  {
    IrDumpCapture fused_dump;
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
    ASSERT_TRUE(WarmStage(kc));
    const auto fused_opts =
        fused_dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(fused_opts.size(), 1U);
    EXPECT_TRUE(HasFixedVectorType(fused_opts[0]));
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
    ASSERT_TRUE(WarmStage(guarded_k));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_EQ(pres[0].find("sadd.with.overflow"), std::string::npos);
  }
  {
    IrDumpCapture dump;
    unguarded_k = JitInt64Kernels::CompileStage(add_stage);
    ASSERT_TRUE(WarmStage(unguarded_k));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres.size(), 1U);
    EXPECT_NE(pres[0].find("sadd.with.overflow"), std::string::npos);
  }
  {
    IrDumpCapture dump;
    const ScopedTier force_d(Tier::kTierD);
    d_guarded_k =
        JitInt64Kernels::CompileStage(add_stage, nullptr, {}, nullptr, &guards);
    ASSERT_TRUE(WarmStage(d_guarded_k));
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
      ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(
          neg_stage, nullptr, {}, nullptr, &n_guards)));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_EQ(pres[0].find("ssub.with.overflow"), std::string::npos);
    }
    {
      IrDumpCapture dump;
      ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(date_add, nullptr, {},
                                                          nullptr, &d_guards)));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_EQ(pres[0].find("sadd.with.overflow"), std::string::npos);
      EXPECT_EQ(pres[0].find(std::to_string(kDateMaxDays)), std::string::npos);
    }
  }

  // Direct kInRange (`x >= lo && x <= hi`) in both scalar and SIMD dense
  // paths, including NULLs, inverted bounds (lo > hi), and INT64_MIN/MAX.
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
      ASSERT_TRUE(WarmStage(k_a));
      const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_EQ(pres.size(), 1U);
      EXPECT_NE(pres[0].find("icmp ule <"), std::string::npos);
    }
    {
      IrDumpCapture dump;
      const ScopedTier force_d(Tier::kTierD);
      k_d = JitInt64Kernels::CompileStage(in_range, nullptr, {}, &sp);
      ASSERT_TRUE(WarmStage(k_d));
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

TEST(JitTest, E5E7aShiftFixedCmpAndCaseLutParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  IrDumpCapture dump;

  // E5: constant shift width in [0, 63].
  {
    const LambScalar shl{
        {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BO::kShiftLeft}},
        {},
        {},
        {},
        {3}};
    ASSERT_TRUE(shl.Valid());
    auto k = JitInt64Kernels::CompileStage(shl);
    ASSERT_TRUE(k);
    const int64_t xs[3] = {1, -5, 0};
    const uint64_t nm = 0b100U;
    const LambScalar::Input in{xs, &nm};
    int64_t out[3] = {};
    uint64_t out_n = 0;
    ASSERT_EQ(k->RunStage(&in, nullptr, nullptr, 3, out, &out_n), 3U);
    EXPECT_EQ(out[0], 8);
    EXPECT_EQ(out[1], static_cast<int64_t>(static_cast<uint64_t>(-5) << 3U));
    EXPECT_EQ(out_n, 0b100U);
  }

  // E5: fixed-length <= 16B immediate equality avoids memcmp.
  {
    const int64_t packed = [] {
      int64_t w = 0;
      std::memcpy(&w, "abc", 3);
      return w;
    }();
    const LambScalar eq{{{kInput, 0, 0, {}, ValueType::kBytes},
                         {kImm, 0, 3, {}, ValueType::kBytes},
                         {kBinary, 0, 1, BO::kEquals, ValueType::kInt64}},
                        {},
                        {},
                        {},
                        {packed}};
    ASSERT_TRUE(eq.Valid());
    auto k = JitInt64Kernels::CompileStage(eq);
    ASSERT_TRUE(k);
    const StringSlice vals[4] = {
        StringSlice::MakeInline(""), StringSlice::MakeInline("abc"),
        StringSlice::MakeInline("abx"), StringSlice::MakeInline("abcd")};
    const uint64_t nm = 0;
    const LambScalar::Input in{vals, &nm};
    int64_t out[4] = {};
    uint64_t out_n = 0;
    ASSERT_EQ(k->RunStage(&in, nullptr, nullptr, 4, out, &out_n), 4U);
    EXPECT_EQ(out[0], 0);
    EXPECT_EQ(out[1], 1);
    EXPECT_EQ(out[2], 0);
    EXPECT_EQ(out[3], 0);
    EXPECT_EQ(out_n, 0U);
  }

  // E7a: byte-valued & wide-valued CASE LUTs (NULL key returns ELSE, NOT NULL).
  {
    const LambScalar lut8{{{kInput, 0},
                           {kImm, 0},  // 10
                           {kImm, 1},  // 12
                           {kImm, 2},  // 42
                           {kNull, 0},
                           {kImm, 3},  // 99
                           {kBinary, 0, 1, BO::kEquals},
                           {kBinary, 0, 2, BO::kEquals},
                           {kSelect, 7, 0},
                           {kSelect, 6, 2}},
                          {},
                          {},
                          {4, 5, 3, 8},
                          {10, 12, 42, 99}};
    ASSERT_TRUE(lut8.Valid());
    auto k8 = JitInt64Kernels::CompileStage(lut8);
    ASSERT_TRUE(k8);
    const int64_t xs[5] = {10, 11, 12, 999, 0};
    const uint64_t nm = 0b10000U;  // row 4 is NULL -> ELSE (99)
    const LambScalar::Input in{xs, &nm};
    int64_t out[5] = {};
    uint64_t out_n = 0;
    ASSERT_EQ(k8->RunStage(&in, nullptr, nullptr, 5, out, &out_n), 5U);
    EXPECT_EQ(out[0], 42);
    EXPECT_EQ(out[1], 99);
    EXPECT_EQ(out[3], 99);
    EXPECT_EQ(out[4], 99);
    EXPECT_EQ(out_n, 0b00100U);

    const LambScalar lut64{
        {{kInput, 0},
         {kImm, 0},  // 100
         {kImm, 1},  // 101
         {kImm, 2},  // 1000000000000
         {kImm, 3},  // -500000000000
         {kImm, 4},  // 777777777777
         {kBinary, 0, 1, BO::kEquals},
         {kBinary, 0, 2, BO::kEquals},
         {kSelect, 7, 0},
         {kSelect, 6, 2}},
        {},
        {},
        {4, 5, 3, 8},
        {100, 101, 1000000000000LL, -500000000000LL, 777777777777LL}};
    ASSERT_TRUE(lut64.Valid());
    auto k64 = JitInt64Kernels::CompileStage(lut64);
    ASSERT_TRUE(k64);
    const int64_t xs64[3] = {100, 101, 105};
    const LambScalar::Input in64{xs64, nullptr};
    int64_t out64[3] = {};
    uint64_t out64_n = 0;
    ASSERT_EQ(k64->RunStage(&in64, nullptr, nullptr, 3, out64, &out64_n), 3U);
    EXPECT_EQ(out64[0], 1000000000000LL);
    EXPECT_EQ(out64[1], -500000000000LL);
    EXPECT_EQ(out64[2], 777777777777LL);
    EXPECT_EQ(out64_n, 0U);
  }

  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "e5_e7a.pre");
  }
}

TEST(JitTest, E9InSetPhysicalLowerAllTiersAnd3VL) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  IrDumpCapture dump;

  auto run_int_in = [&](const std::vector<Expression>& items,
                        const std::vector<int64_t>& probes,
                        uint64_t probe_nulls, uint64_t expected_kind) {
    InExpression expr(ConstantValueExp(Value(int64_t{0})), items);
    const LambScalar prog{
        {{kInput, 0},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kInt64),
         {kInSet, 0, 0}}};
    ASSERT_TRUE(prog.Valid());
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(k);
    CompiledInPhysicalView view;
    ASSERT_TRUE(expr.CompiledSetPtr());
    expr.CompiledSetPtr()->ExportPhysicalView(&view);
    EXPECT_EQ(view.kind, expected_kind);
    std::vector<int64_t> lits(prog.FrameHeaderWords(), 0);
    lits[0] = std::bit_cast<int64_t>(&expr);
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, lits));
    const LambScalar::Input in{probes.data(), &probe_nulls};
    std::vector<int64_t> out(probes.size(), -9);
    uint64_t out_n = 0;
    ASSERT_EQ(k->RunStage(&in, lits.data(), nullptr, probes.size(), out.data(),
                          &out_n),
              probes.size());
    for (size_t i = 0; i < probes.size(); ++i) {
      const bool in_null = ((probe_nulls >> i) & 1U) != 0;
      const auto ast =
          expr.ProbeConstantList(in_null ? Value() : Value(probes[i]));
      ASSERT_TRUE(ast.HasValue());
      const bool out_null = ((out_n >> i) & 1U) != 0;
      EXPECT_EQ(out_null, ast.Value().IsNull()) << "i=" << i;
      if (!out_null) {
        EXPECT_EQ(out[i], ast.Value().Truthy() ? 1 : 0) << "i=" << i;
      }
    }
  };

  auto ci = [](int64_t v) { return ConstantValueExp(Value(v)); };
  auto cn = []() { return ConstantValueExp(Value()); };
  auto cs = [](std::string s) { return ConstantValueExp(Value(std::move(s))); };

  // kInlineInt (1, 4, and 8 keys, with & without NULL).
  run_int_in({ci(7)}, {7, 8, 0}, 0b100U, CompiledInPhysicalView::kInlineInt);
  run_int_in({ci(-10), ci(3), ci(999999), cn()}, {3, 4, 0}, 0b100U,
             CompiledInPhysicalView::kInlineInt);
  run_int_in({ci(1), ci(2), ci(3), ci(4), ci(5), ci(6), ci(7), ci(8), cn()},
             {1, 8, 9, 0}, 0b1000U, CompiledInPhysicalView::kInlineInt);
  // kMask64 (span < 64, >8 keys).
  run_int_in({ci(-5), ci(0), ci(12), ci(20), ci(25), ci(31), ci(40), ci(45),
              ci(50), cn()},
             {-5, 1, 50, 99, 0}, 0b10000U, CompiledInPhysicalView::kMask64);
  // kBitset (span >= 64, dense, >8 keys).
  run_int_in({ci(100), ci(110), ci(120), ci(130), ci(140), ci(160), ci(180),
              ci(200), ci(240), cn()},
             {100, 150, 240, 999}, 0U, CompiledInPhysicalView::kBitset);
  // kIntHash (sparse, >8 keys).
  run_int_in({ci(0), ci(1000000), ci(-1000000), ci(123456789012LL),
              ci(-987654321098LL), ci(55555555LL), ci(-66666666LL),
              ci(777777777LL), ci(-888888888LL), cn()},
             {1000000, 42, -987654321098LL, 0}, 0b1000U,
             CompiledInPhysicalView::kIntHash);

  // Small-string inline (<= 4 strings, <= 8B) and fallback (> 4 strings).
  auto run_str_in = [&](const std::vector<Expression>& items,
                        const std::vector<std::string>& probes,
                        uint64_t probe_nulls, uint64_t expected_kind) {
    InExpression expr(ConstantValueExp(Value(std::string())), items);
    const LambScalar prog{
        {{kInput, 0, 0, {}, ValueType::kVarChar},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kVarChar),
         {kInSet, 0, 0}}};
    ASSERT_TRUE(prog.Valid());
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(k);
    CompiledInPhysicalView view;
    ASSERT_TRUE(expr.CompiledSetPtr());
    expr.CompiledSetPtr()->ExportPhysicalView(&view);
    EXPECT_EQ(view.kind, expected_kind);
    std::vector<int64_t> lits(prog.FrameHeaderWords(), 0);
    lits[0] = std::bit_cast<int64_t>(&expr);
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, lits));
    std::vector<StringSlice> slices;
    slices.reserve(probes.size());
    for (const auto& s : probes) {
      slices.push_back(s.size() <= StringSlice::kInlineLimit
                           ? StringSlice::MakeInline(s)
                           : StringSlice::MakePointer(
                                 s.data(), static_cast<uint32_t>(s.size())));
    }
    const LambScalar::Input in{slices.data(), &probe_nulls};
    std::vector<int64_t> out(probes.size(), -9);
    uint64_t out_n = 0;
    ASSERT_EQ(k->RunStage(&in, lits.data(), nullptr, probes.size(), out.data(),
                          &out_n),
              probes.size());
    for (size_t i = 0; i < probes.size(); ++i) {
      const bool in_null = ((probe_nulls >> i) & 1U) != 0;
      const auto ast = expr.ProbeConstantList(
          in_null ? Value() : Value(std::string(probes[i])));
      ASSERT_TRUE(ast.HasValue());
      const bool out_null = ((out_n >> i) & 1U) != 0;
      EXPECT_EQ(out_null, ast.Value().IsNull()) << "i=" << i;
      if (!out_null) {
        EXPECT_EQ(out[i], ast.Value().Truthy() ? 1 : 0) << "i=" << i;
      }
    }
  };

  run_str_in({cs(""), cs("a"), cs("b"), cs("c"), cs("d"), cs("e"), cs("f"),
              cs("12345678"), cn()},
             {"", "a", "ab", "12345678", "123456789", "1234567890123456",
              std::string(64, 'z'), "x"},
             0b10000000U, CompiledInPhysicalView::kInlineSmallStr);
  run_str_in({cs("a"), cs("b"), cs("c"), cs("d"), cs("e"), cs("f"), cs("g"),
              cs("h"), cs("i"), cn()},
             {"a", "i", "z", "long_value_12345"}, 0U,
             CompiledInPhysicalView::kFallback);

  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "e9_inset.pre");
  }
  for (const auto& opt : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
    if (opt.find("tinylamb_scalar_stage") != std::string::npos)
      ExpectCommonIrInvariants(opt, "e9_inset.opt");
  }
}

TEST(JitTest, E10DecimalScaleAlgebraInlineAndScaleParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  IrDumpCapture dump;

  // (a + b) * c compared with d on packed kDec64/kDec128 with mixed scales.
  const LambScalar expr_cmp{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BO::kAdd, ValueType::kNumeric},
       {kInput, 2, 0, {}, ValueType::kNumeric},
       {kBinary, 2, 3, BO::kMultiply, ValueType::kNumeric},
       {kInput, 3, 0, {}, ValueType::kNumeric},
       {kBinary, 4, 5, BO::kLessThan, ValueType::kInt64}}};
  ASSERT_TRUE(expr_cmp.Valid());
  const LambScalar::DecimalInput dec_frame[4] = {
      {DecimalLayout::kDec64, 2},
      {DecimalLayout::kDec64, 3},
      {DecimalLayout::kDec128, 1},
      {DecimalLayout::kDec128, 4},
  };
  const std::span<const LambScalar::DecimalInput> decs[] = {dec_frame};
  auto k_cmp = JitInt64Kernels::CompileStage(expr_cmp, nullptr, decs);
  ASSERT_TRUE(k_cmp);

  const int64_t a[4] = {1250, -500, 0, 100};  // scale 2: 12.50, -5.00, 0, 1.00
  const int64_t b[4] = {2500, 5000, 0,
                        2000};  // scale 3: 2.500, 5.000, 0, 2.000
  const Decimal128Bits c[4] = {
      Decimal128Bits::FromInt64(20),   // 2.0
      Decimal128Bits::FromInt64(30),   // 3.0
      Decimal128Bits::FromInt64(15),   // 1.5
      Decimal128Bits::FromInt64(-10),  // -1.0
  };
  const Decimal128Bits d[4] = {
      Decimal128Bits::FromInt64(300001),  // 30.0001
      Decimal128Bits::FromInt64(0),       // 0.0000
      Decimal128Bits::FromInt64(0),       // 0.0000
      Decimal128Bits::FromInt64(-29999),  // -2.9999
  };
  const uint64_t null_b = 0b0100U;  // row 2 is NULL
  const LambScalar::Input ins[4] = {
      {a, nullptr}, {b, &null_b}, {c, nullptr}, {d, nullptr}};
  int64_t out[4] = {};
  uint64_t out_n = 0;
  LambStageArena cmp_arena;
  ASSERT_EQ(k_cmp->RunStage(ins, nullptr, nullptr, 4, out, &out_n, nullptr,
                            nullptr, nullptr, &cmp_arena),
            4U);
  EXPECT_EQ(out_n, 0b0100U);
  EXPECT_EQ(out[0], 1);  // (12.50+2.500)*2.0 = 30.0000 < 30.0001
  EXPECT_EQ(out[1], 0);  // (-5.00+5.000)*3.0 = 0 < 0 -> false
  EXPECT_EQ(out[3], 1);  // (1.00+2.000)*-1.0 = -3.0000 < -2.9999

  // Verify root Numeric128::Scale() matches AST verbatim for Add & Multiply.
  const LambScalar expr_mul{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BO::kMultiply, ValueType::kNumeric}}};
  const LambScalar::DecimalInput mul_frame[2] = {{DecimalLayout::kDec64, 2},
                                                 {DecimalLayout::kDec64, 3}};
  const std::span<const LambScalar::DecimalInput> mul_decs[] = {mul_frame};
  auto k_mul = JitInt64Kernels::CompileStage(expr_mul, nullptr, mul_decs);
  ASSERT_TRUE(k_mul);
  const int64_t ma[2] = {150, 0};   // 1.50, 0.00
  const int64_t mb[2] = {2000, 0};  // 2.000, 0.000
  const LambScalar::Input mins[2] = {{ma, nullptr}, {mb, nullptr}};
  int64_t mout[2] = {};
  uint64_t mout_n = 0;
  LambStageArena arena;
  ASSERT_EQ(k_mul->RunStage(mins, nullptr, nullptr, 2, mout, &mout_n, nullptr,
                            nullptr, nullptr, &arena),
            2U);
  EXPECT_EQ(mout_n, 0U);
  for (size_t i = 0; i < 2; ++i) {
    const auto* got = std::bit_cast<const Numeric128*>(mout[i]);
    ASSERT_NE(got, nullptr);
    const auto exp = Numeric128::Multiply(
        Numeric128::FromRaw(ma[i] >> 63, static_cast<uint64_t>(ma[i]), 2),
        Numeric128::FromRaw(mb[i] >> 63, static_cast<uint64_t>(mb[i]), 3));
    ASSERT_TRUE(exp.HasValue());
    EXPECT_EQ(got->RawHi(), exp.Value().RawHi()) << "i=" << i;
    EXPECT_EQ(got->RawLo(), exp.Value().RawLo()) << "i=" << i;
    EXPECT_EQ(got->Scale(), exp.Value().Scale()) << "i=" << i;
  }

  // Fallback path: overflow on scale sum > 38 still matches AST.
  const Numeric128 big_a = Numeric128::FromRaw(0, 100, 30);
  const Numeric128 big_b = Numeric128::FromRaw(0, 200, 15);
  const LambScalar expr_ovf{
      {{kInput, 0, 0, {}, ValueType::kNumeric},
       {kInput, 1, 0, {}, ValueType::kNumeric},
       {kBinary, 0, 1, BO::kMultiply, ValueType::kNumeric}}};
  auto k_ovf = JitInt64Kernels::CompileStage(expr_ovf);
  ASSERT_TRUE(k_ovf);
  const Value va[1] = {Value::Numeric(big_a)};
  const Value vb[1] = {Value::Numeric(big_b)};
  const LambScalar::Input oins[2] = {{va, nullptr}, {vb, nullptr}};
  int64_t oout[1] = {};
  uint64_t oout_n = 0;
  LambStageArena oarena;
  ASSERT_EQ(k_ovf->RunStage(oins, nullptr, nullptr, 1, oout, &oout_n, nullptr,
                            nullptr, nullptr, &oarena),
            1U);
  const auto* ogot = std::bit_cast<const Numeric128*>(oout[0]);
  const auto oexp = Numeric128::Multiply(big_a, big_b);
  ASSERT_TRUE(oexp.HasValue());
  EXPECT_EQ(ogot->RawHi(), oexp.Value().RawHi());
  EXPECT_EQ(ogot->RawLo(), oexp.Value().RawLo());
  EXPECT_EQ(ogot->Scale(), oexp.Value().Scale());

  // E10 regression: IS DISTINCT FROM fallback when |lsc - rsc| > 18.
  {
    const LambScalar expr_idf{
        {{kInput, 0, 0, {}, ValueType::kNumeric},
         {kInput, 1, 0, {}, ValueType::kNumeric},
         {kBinary, 0, 1, BO::kIsDistinctFrom, ValueType::kInt64}}};
    ASSERT_TRUE(expr_idf.Valid());
    auto k_idf = JitInt64Kernels::CompileStage(expr_idf);
    ASSERT_TRUE(k_idf);
    const Value lhs_v[3] = {Value::Numeric(Numeric128::FromRaw(0, 1, 0)),
                            Value::Numeric(Numeric128::FromRaw(0, 2, 0)),
                            Value()};
    const Value rhs_v[3] = {
        Value::Numeric(Numeric128::FromRaw(0, 1, 20)),   // 1 vs 1e-20
        Value::Numeric(Numeric128::FromRaw(0, 2, 20)),   // 2 vs 2e-20
        Value::Numeric(Numeric128::FromRaw(0, 1, 20))};  // NULL vs 1e-20
    const uint64_t null_l = 0b100U;
    const LambScalar::Input idf_ins[2] = {{lhs_v, &null_l}, {rhs_v, nullptr}};
    int64_t idf_out[3] = {};
    uint64_t idf_n = 0;
    LambStageArena idf_arena;
    ASSERT_EQ(k_idf->RunStage(idf_ins, nullptr, nullptr, 3, idf_out, &idf_n,
                              nullptr, nullptr, nullptr, &idf_arena),
              3U);
    EXPECT_EQ(idf_n, 0U);
    EXPECT_EQ(idf_out[0], 1);
    EXPECT_EQ(idf_out[1], 1);
    EXPECT_EQ(idf_out[2], 1);

    // Equal value with |lsc - rsc| > 18 (0 vs 0.000...0 with scale 20).
    const Value eq_l[1] = {Value::Numeric(Numeric128::FromRaw(0, 0, 0))};
    const Value eq_r[1] = {Value::Numeric(Numeric128::FromRaw(0, 0, 20))};
    const LambScalar::Input eq_ins[2] = {{eq_l, nullptr}, {eq_r, nullptr}};
    int64_t eq_out[1] = {-1};
    uint64_t eq_n = 1;
    LambStageArena eq_arena;
    ASSERT_EQ(k_idf->RunStage(eq_ins, nullptr, nullptr, 1, eq_out, &eq_n,
                              nullptr, nullptr, nullptr, &eq_arena),
              1U);
    EXPECT_EQ(eq_n, 0U);
    EXPECT_EQ(eq_out[0], 0);
  }

  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "e10_decimal.pre");
  }
  for (const auto& opt : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
    if (opt.find("tinylamb_scalar_stage") != std::string::npos)
      ExpectCommonIrInvariants(opt, "e10_decimal.opt");
  }
}

TEST(JitTest, E11E12E13LikeDecomposeConcat3AndMultiExtractFuse) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using DK = LambScalar::DerivedKind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  IrDumpCapture dump;

  auto make_text_frame = [](std::string_view text) {
    const size_t header = 1U + LambScalar::kDerivedSlotWords;
    const size_t body = 1U + (text.size() + 7U) / 8U;
    std::vector<int64_t> f(header + body, 0);
    f[0] = static_cast<int64_t>(header);
    f[header] = static_cast<int64_t>(text.size());
    if (!text.empty())
      std::memcpy(f.data() + header + 1, text.data(), text.size());
    return f;
  };

  // E11: kSuffix (%foo), kContains (%needle%), and a%b / a%mid%b.
  {
    const LambScalar like_prog{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, BO::kLike}}};
    ASSERT_TRUE(like_prog.Valid());
    auto k = JitInt64Kernels::CompileStage(like_prog);
    ASSERT_TRUE(k);
    const std::vector<std::string> inputs = {
        "hello_world", "foo_bar_baz_1234567890", "ab", "a__mid__b", "nope"};
    std::vector<StringSlice> slices;
    for (const auto& s : inputs) {
      slices.push_back(s.size() <= StringSlice::kInlineLimit
                           ? StringSlice::MakeInline(s)
                           : StringSlice::MakePointer(
                                 s.data(), static_cast<uint32_t>(s.size())));
    }
    const LambScalar::Input in{slices.data(), nullptr};
    for (std::string_view pat : {"%world", "%bar_baz%", "a%b", "a%mid%b"}) {
      auto frame = make_text_frame(pat);
      ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, frame));
      std::vector<int64_t> out(inputs.size(), -1);
      uint64_t out_n = 0;
      ASSERT_EQ(k->RunStage(&in, frame.data(), nullptr, inputs.size(),
                            out.data(), &out_n),
                inputs.size());
      EXPECT_EQ(out_n, 0U);
      for (size_t i = 0; i < inputs.size(); ++i) {
        EXPECT_EQ(out[i], EscapedLikeMatchUtf8(inputs[i], pat) ? 1 : 0)
            << "pat=" << pat << " input=" << inputs[i];
      }
    }
    // Invalid-UTF-8 continuation-byte suffix must fall back to UTF-8 LIKE.
    {
      const std::string utf8_in = "\xC3\xA9";  // "é"
      const std::string utf8_pat = "%\xA9";
      const StringSlice sl = StringSlice::MakeInline(utf8_in);
      const LambScalar::Input utf8_input{&sl, nullptr};
      auto frame = make_text_frame(utf8_pat);
      ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, frame));
      int64_t uout = -1;
      uint64_t un = 0;
      ASSERT_EQ(k->RunStage(&utf8_input, frame.data(), nullptr, 1, &uout, &un),
                1U);
      EXPECT_EQ(un, 0U);
      EXPECT_EQ(uout, EscapedLikeMatchUtf8(utf8_in, utf8_pat) ? 1 : 0);
    }
  }

  // E11 regression: NOT LIKE prefilter must not double-negate or flip err tags.
  {
    const LambScalar nlike_prog{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, BO::kNotLike}}};
    ASSERT_TRUE(nlike_prog.Valid());
    auto k = JitInt64Kernels::CompileStage(nlike_prog);
    ASSERT_TRUE(k);
    const std::vector<std::string> inputs = {"foo_bar_baz_1234567890",
                                             "a__mid__b", "nope"};
    std::vector<StringSlice> slices;
    for (const auto& s : inputs) {
      slices.push_back(s.size() <= StringSlice::kInlineLimit
                           ? StringSlice::MakeInline(s)
                           : StringSlice::MakePointer(
                                 s.data(), static_cast<uint32_t>(s.size())));
    }
    const LambScalar::Input in{slices.data(), nullptr};
    for (std::string_view pat : {"%bar_baz%", "a%mid%b"}) {
      auto frame = make_text_frame(pat);
      ASSERT_TRUE(PopulateLambDerivedFrame(nlike_prog, frame));
      std::vector<int64_t> out(inputs.size(), -1);
      uint64_t out_n = 0;
      ASSERT_EQ(k->RunStage(&in, frame.data(), nullptr, inputs.size(),
                            out.data(), &out_n),
                inputs.size());
      EXPECT_EQ(out_n, 0U);
      for (size_t i = 0; i < inputs.size(); ++i) {
        EXPECT_EQ(out[i], EscapedLikeMatchUtf8(inputs[i], pat) ? 0 : 1)
            << "pat=" << pat << " input=" << inputs[i];
      }
    }
    // Trailing unescaped backslash must still report a SQL error (replay).
    auto bad_frame = make_text_frame("abc\\");
    ASSERT_TRUE(PopulateLambDerivedFrame(nlike_prog, bad_frame));
    int64_t bad_out = -1;
    uint64_t bad_n = 0;
    EXPECT_EQ(k->RunStage(&in, bad_frame.data(), nullptr, 1, &bad_out, &bad_n),
              UINT64_MAX);
  }

  // E11 regression: REGEXP_CONTAINS {m,n} literal extraction & invalid regex.
  {
    const LambScalar rx_prog{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kInput, 1, 0, {}, VT::kVarChar},
         {kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kRegexpContains, 2}}};
    ASSERT_TRUE(rx_prog.Valid());
    auto k = JitInt64Kernels::CompileStage(rx_prog);
    ASSERT_TRUE(k);
    const StringSlice hay = StringSlice::MakePointer("abbbbbbbbbbbbcd", 15);
    const StringSlice pat_ok = StringSlice::MakeInline("ab{10,20}cd");
    const LambScalar::Input ok_ins[2] = {{&hay, nullptr}, {&pat_ok, nullptr}};
    int64_t out = -1;
    uint64_t out_n = 0;
    ASSERT_EQ(k->RunStage(ok_ins, nullptr, nullptr, 1, &out, &out_n), 1U);
    EXPECT_EQ(out_n, 0U);
    EXPECT_EQ(out, 1);

    for (std::string_view bad_pat : {"a{5,2}", "*abc", "a**"}) {
      const StringSlice pat_bad = StringSlice::MakeInline(bad_pat);
      const LambScalar::Input bad_ins[2] = {{&hay, nullptr},
                                            {&pat_bad, nullptr}};
      int64_t bout = -1;
      uint64_t bn = 0;
      EXPECT_EQ(k->RunStage(bad_ins, nullptr, nullptr, 1, &bout, &bn),
                UINT64_MAX)
          << "bad_pat=" << bad_pat;
    }
  }

  // E12: CONCAT(CONCAT(a, b), c) fuses into TinylambConcat3 (1 alloc).
  {
    const LambScalar c3{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kInput, 1, 0, {}, VT::kVarChar},
         {kInput, 2, 0, {}, VT::kVarChar},
         {kCallBuiltin, 0, 1, {}, VT::kVarChar, {}, SF::kConcat, 2},
         {kCallBuiltin, 3, 2, {}, VT::kVarChar, {}, SF::kConcat, 2}}};
    ASSERT_TRUE(c3.Valid());
    auto k = JitInt64Kernels::CompileStage(c3);
    ASSERT_TRUE(k);
    const StringSlice a[2] = {StringSlice::MakeInline("ab"),
                              StringSlice::MakeInline("hello ")};
    const StringSlice b[2] = {StringSlice::MakeInline("cd"),
                              StringSlice::MakeInline("wide ")};
    const StringSlice c[2] = {StringSlice::MakeInline("ef"),
                              StringSlice::MakeInline("world!")};
    const uint64_t nb = 0;
    const LambScalar::Input ins[3] = {{a, &nb}, {b, &nb}, {c, &nb}};
    int64_t out[2] = {};
    uint64_t out_n = 0;
    LambStageArena arena;
    ASSERT_EQ(k->RunStage(ins, nullptr, nullptr, 2, out, &out_n, nullptr,
                          nullptr, nullptr, &arena),
              2U);
    EXPECT_EQ(out_n, 0U);
    EXPECT_EQ(std::bit_cast<const StringSlice*>(out[0])->View(), "abcdef");
    EXPECT_EQ(std::bit_cast<const StringSlice*>(out[1])->View(),
              "hello wide world!");
  }

  // E12 regression: 4-way left-deep CONCAT compiles and runs without
  // null-deref.
  {
    const LambScalar c4{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kInput, 1, 0, {}, VT::kVarChar},
         {kInput, 2, 0, {}, VT::kVarChar},
         {kInput, 3, 0, {}, VT::kVarChar},
         {kCallBuiltin, 0, 1, {}, VT::kVarChar, {}, SF::kConcat, 2},
         {kCallBuiltin, 4, 2, {}, VT::kVarChar, {}, SF::kConcat, 2},
         {kCallBuiltin, 5, 3, {}, VT::kVarChar, {}, SF::kConcat, 2}}};
    ASSERT_TRUE(c4.Valid());
    auto k = JitInt64Kernels::CompileStage(c4);
    ASSERT_TRUE(k);
    const StringSlice a = StringSlice::MakeInline("aa");
    const StringSlice b = StringSlice::MakeInline("bb");
    const StringSlice c = StringSlice::MakeInline("cc");
    const StringSlice d = StringSlice::MakeInline("dd");
    const LambScalar::Input ins[4] = {
        {&a, nullptr}, {&b, nullptr}, {&c, nullptr}, {&d, nullptr}};
    int64_t out = 0;
    uint64_t out_n = 0;
    LambStageArena arena;
    ASSERT_EQ(k->RunStage(ins, nullptr, nullptr, 1, &out, &out_n, nullptr,
                          nullptr, nullptr, &arena),
              1U);
    EXPECT_EQ(out_n, 0U);
    EXPECT_EQ(std::bit_cast<const StringSlice*>(out)->View(), "aabbccdd");
  }

  // E12 regression: kSliceHeader8 mixed with comparison, CONCAT, and root out.
  {
    const LambScalar mixed_hdr{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         LambScalar::Inst::MakeDerived(DK::kSliceHeader8, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, BO::kEquals, VT::kInt64},
         {kCallBuiltin, 1, 0, {}, VT::kVarChar, {}, SF::kConcat, 2}},
        {1, 3, 4}};
    ASSERT_TRUE(mixed_hdr.Valid());
    auto k = JitInt64Kernels::CompileStage(mixed_hdr);
    ASSERT_TRUE(k);
    auto frame = make_text_frame("hello");
    ASSERT_TRUE(PopulateLambDerivedFrame(mixed_hdr, frame));
    const StringSlice col = StringSlice::MakeInline("world");
    const LambScalar::Input in{&col, nullptr};
    int64_t o0[1]{}, o1[1]{}, o2[1]{};
    uint64_t n0 = 0, n1 = 0, n2 = 0;
    const LambScalar::Output outs[3] = {
        {&in, frame.data(), o0, &n0},
        {nullptr, nullptr, o1, &n1},
        {nullptr, nullptr, o2, &n2},
    };
    LambStageArena arena;
    ASSERT_EQ(k->RunStage(outs, nullptr, 1, nullptr, nullptr, nullptr, &arena),
              1U);
    EXPECT_EQ(std::bit_cast<const StringSlice*>(o0[0])->View(), "hello");
    EXPECT_EQ(o1[0], 0);
    EXPECT_EQ(std::bit_cast<const StringSlice*>(o2[0])->View(), "helloworld");
  }

  // E13: multi-EXTRACT on same DATE shares a single civil_from_days block.
  {
    const LambScalar multi_ext{
        {{kInput, 0, 0, {}, VT::kDate},
         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractYear, 1},
         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractMonth, 1},
         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractDay, 1},
         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractQuarter, 1}},
        {1, 2, 3, 4}};
    ASSERT_TRUE(multi_ext.Valid());
    auto k = JitInt64Kernels::CompileStage(multi_ext);
    ASSERT_TRUE(k);
    const int64_t ds[2] = {0, 19814};  // 1970-01-01, 2024-04-01
    const LambScalar::Input in{ds, nullptr};
    int64_t o0[2]{}, o1[2]{}, o2[2]{}, o3[2]{};
    uint64_t n0 = 0, n1 = 0, n2 = 0, n3 = 0;
    const LambScalar::Output outs[4] = {
        {&in, nullptr, o0, &n0},
        {nullptr, nullptr, o1, &n1},
        {nullptr, nullptr, o2, &n2},
        {nullptr, nullptr, o3, &n3},
    };
    ASSERT_EQ(k->RunStage(outs, nullptr, 2), 2U);
    EXPECT_EQ(o0[0], 1970);
    EXPECT_EQ(o1[0], 1);
    EXPECT_EQ(o2[0], 1);
    EXPECT_EQ(o3[0], 1);
    EXPECT_EQ(o0[1], 2024);
    EXPECT_EQ(o1[1], 4);
    EXPECT_EQ(o2[1], 1);
    EXPECT_EQ(o3[1], 2);
  }

  bool saw_concat3 = false;
  for (const auto& pre :
       dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
    ExpectCommonIrInvariants(pre, "e11_e12_e13.pre");
    if (pre.find("@TinylambConcat3(") != std::string::npos) saw_concat3 = true;
  }
  for (const auto& opt : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
    if (opt.find("tinylamb_scalar_stage") != std::string::npos)
      ExpectCommonIrInvariants(opt, "e11_e12_e13.opt");
  }
  EXPECT_TRUE(saw_concat3);
}

TEST(JitTest, GroupAggPrefetchMatchesScalarAcrossEdgeLengths) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP();
  }
  IrDumpCapture dump;
  const std::array<JitGroupAggSpec, 4> specs{{
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = true},
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = true},
      {.kind = JitStageAggKind::kMinDouble,
       .meta_kind_byte = 3,
       .nullable = true},
  }};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel.has_value());
  ASSERT_TRUE(WarmGroupAgg(kernel));

  const auto pre_files = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  ASSERT_EQ(pre_files.size(), 1U);
  ExpectCommonIrInvariants(pre_files[0], "group_agg_pf.pre");
  const std::string hot_ga =
      ExtractIrFunction(pre_files[0], "tinylamb_group_agg_exec");
  ASSERT_FALSE(hot_ga.empty());
  size_t pf_calls = 0;
  for (size_t pos = hot_ga.find("call void @llvm.prefetch");
       pos != std::string::npos;
       pos = hot_ga.find("call void @llvm.prefetch", pos + 1)) {
    ++pf_calls;
  }
  // Record is 56B <= 64B (16B header + 40B payload), so 1 prefetch per group
  // in the hot dense multi-group entry function (and 1 in outlined `_gen`).
  EXPECT_EQ(pf_calls, 1U);

  constexpr size_t kGroups = 16;
  constexpr size_t kMaxRows = 1024;
  std::vector<uint32_t> gids(kMaxRows);
  std::vector<int64_t> ivals(kMaxRows);
  std::vector<double> dvals(kMaxRows);
  std::vector<uint64_t> nulls((kMaxRows + 63) / 64, 0);
  for (size_t i = 0; i < kMaxRows; ++i) {
    gids[i] = static_cast<uint32_t>((i * 7 + 3) % kGroups);
    ivals[i] = static_cast<int64_t>((i % 19) - 9) * 11;
    dvals[i] = static_cast<double>(static_cast<int64_t>(i % 23) - 11) * 0.5;
    if (i % 5 == 0) nulls[i / 64] |= (uint64_t{1} << (i % 64));
  }
  const int64_t* col_vals[4] = {nullptr, ivals.data(), ivals.data(),
                                reinterpret_cast<const int64_t*>(dvals.data())};
  const uint64_t* col_nulls[4] = {nullptr, nulls.data(), nulls.data(),
                                  nulls.data()};

  for (const size_t n : {0U, 1U, 7U, 8U, 9U, 15U, 16U, 63U, 64U, 65U, 1024U}) {
    AggStateBuf state(kernel->AggLayout(), kGroups);
    std::vector<int64_t> ref_cnt(kGroups * specs.size(), 0);
    std::vector<int64_t> ref_sum(kGroups, 0);
    std::vector<int64_t> ref_max(kGroups, 0);
    std::vector<double> ref_min(kGroups, 0.0);
    for (size_t i = 0; i < n; ++i) {
      const size_t g = gids[i];
      ++ref_cnt[g * specs.size() + 0];
      if ((nulls[i / 64] >> (i % 64)) & 1U) continue;
      if (ref_cnt[g * specs.size() + 2] == 0 || ivals[i] > ref_max[g])
        ref_max[g] = ivals[i];
      if (ref_cnt[g * specs.size() + 3] == 0 || dvals[i] < ref_min[g])
        ref_min[g] = dvals[i];
      ref_sum[g] += ivals[i];
      ++ref_cnt[g * specs.size() + 1];
      ++ref_cnt[g * specs.size() + 2];
      ++ref_cnt[g * specs.size() + 3];
    }
    ASSERT_EQ(
        RunGroupAgg(kernel, gids.data(), n, col_vals, col_nulls, state.data()),
        n)
        << "n=" << n;
    for (size_t g = 0; g < kGroups; ++g) {
      EXPECT_EQ(state.Count(g, 0), ref_cnt[g * specs.size() + 0]);
      EXPECT_EQ(state.NonEmpty(g, 1), ref_cnt[g * specs.size() + 1] > 0);
      if (ref_cnt[g * specs.size() + 1] > 0) {
        EXPECT_EQ(state.IntTotal(g, 1), ref_sum[g]);
        EXPECT_EQ(state.Tag(g, 1), 1U);
      }
      if (ref_cnt[g * specs.size() + 2] > 0) {
        EXPECT_EQ(state.Value(g, 2), ref_max[g]);
        EXPECT_EQ(state.Tag(g, 2), 1U);
      }
      if (ref_cnt[g * specs.size() + 3] > 0) {
        EXPECT_DOUBLE_EQ(state.F64(g, 3), ref_min[g]);
        EXPECT_EQ(state.Tag(g, 3), 3U);
      }
    }
  }

  // Weighted runs (gids != nullptr, weights != nullptr) must skip prefetching
  // non-head gids (sentinel UINT32_MAX at non-head entries).
  std::vector<uint32_t> w_gids(20, UINT32_MAX);
  std::vector<uint32_t> weights(20, 0);
  w_gids[0] = 0;
  weights[0] = 10;
  w_gids[10] = 1;
  weights[10] = 10;
  AggStateBuf w_state(kernel->AggLayout(), kGroups);
  ASSERT_EQ(RunGroupAgg(kernel, w_gids.data(), w_gids.size(), col_vals,
                        col_nulls, w_state.data(), nullptr, 0, weights.data(),
                        JitInt64Kernels::GroupedAggEncoding::kExpanded),
            w_gids.size());
  EXPECT_EQ(w_state.Count(0, 0), 10);
  EXPECT_EQ(w_state.Count(1, 0), 10);

  // Single-group (gids == nullptr) skips prefetching cleanly.
  AggStateBuf s_state(kernel->AggLayout(), 1);
  ASSERT_EQ(
      RunGroupAgg(kernel, nullptr, 64, col_vals, col_nulls, s_state.data()),
      64U);
  EXPECT_EQ(s_state.Count(0, 0), 64);
}

TEST(JitTest, AggStateLayoutPackedSizesAndMinCountBounds) {
  using Agg = JitStageAggKind;
  {
    const JitGroupAggSpec specs[] = {{.kind = Agg::kCountStar}};
    EXPECT_EQ(AggStateLayout::Build(specs).record_bytes, 8U);
  }
  {
    const JitGroupAggSpec specs[] = {{.kind = Agg::kCountStar},
                                     {.kind = Agg::kMinInt64},
                                     {.kind = Agg::kMaxInt64}};
    // 8B non_empty header + 3 * 8B payload = 32B.
    EXPECT_EQ(AggStateLayout::Build(specs).record_bytes, 32U);
  }
  {
    // TPC-H Q1 shape: 4x SUM(DOUBLE) + 3x AVG(DOUBLE) + COUNT(*).
    const JitGroupAggSpec specs[] = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true, .needs_count = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true, .needs_count = true},
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true, .needs_count = true},
        {.kind = Agg::kCountStar},
    };
    // K4: 8B packed header (4 non_empty + 7 exact_promoted = 11 <= 64 bits) +
    // 4*8B + 3*16B + 8B = 96B (down from 104B).
    const auto q1 = AggStateLayout::Build(specs);
    EXPECT_EQ(q1.record_bytes, 96U);
    EXPECT_EQ(q1.non_empty_words, 1U);
    EXPECT_EQ(q1.exact_words, 0U);
    EXPECT_EQ(q1.nan_words, 0U);
    EXPECT_EQ(q1.non_empty_offset, 0U);
    EXPECT_EQ(q1.exact_offset, 0U);
    EXPECT_EQ(q1.fields[0].exact_bit, 4U);
    EXPECT_FALSE(q1.any_tag);
  }
  {
    // K4: non_empty + exact + nan packed into 1 word (24B -> 8B header) with
    // strictly disjoint bit indices; > 64 total bits keeps separate arrays.
    const JitGroupAggSpec specs[] = {
        {.kind = Agg::kSumDouble, .lazy_exact_f64 = true},
        {.kind = Agg::kMinDouble},
        {.kind = Agg::kMaxDouble},
    };
    const auto mixed = AggStateLayout::Build(specs);
    EXPECT_EQ(mixed.record_bytes, 32U);
    EXPECT_EQ(mixed.non_empty_words, 1U);
    EXPECT_EQ(mixed.exact_words, 0U);
    EXPECT_EQ(mixed.nan_words, 0U);
    uint64_t mask = 0;
    auto claim = [&](uint16_t b) {
      ASSERT_LT(b, 64U);
      EXPECT_EQ(mask & (uint64_t{1} << b), 0ULL);
      mask |= uint64_t{1} << b;
    };
    for (const auto& f : mixed.fields) {
      if (f.needs_non_empty_bit) claim(f.non_empty_bit);
      if (f.has_exact_bit) claim(f.exact_bit);
      if (f.has_nan_bit) claim(f.nan_bit);
    }
    EXPECT_EQ(std::popcount(mask), 6);

    std::vector<JitGroupAggSpec> wide_specs(
        33, {.kind = Agg::kSumDouble, .lazy_exact_f64 = true});
    const auto wide = AggStateLayout::Build(wide_specs);
    EXPECT_EQ(wide.non_empty_words, 1U);
    EXPECT_EQ(wide.exact_words, 1U);
    EXPECT_EQ(wide.exact_offset, 8U);
    EXPECT_EQ(wide.fields[0].exact_bit, 0U);
  }
  {
    const JitGroupAggSpec specs[] = {
        {.kind = Agg::kSumInt64, .polymorphic = true}};
    // 24B payload + 1B tag padded to 8B = 32B.
    const auto poly = AggStateLayout::Build(specs);
    EXPECT_EQ(poly.record_bytes, 32U);
    EXPECT_TRUE(poly.any_tag);
    EXPECT_EQ(poly.non_empty_words, 0U);
    // Polymorphic must take precedence even when kind is left at default 0.
    const JitGroupAggSpec default_poly[] = {{.polymorphic = true}};
    EXPECT_EQ(AggStateLayout::Build(default_poly), poly);
  }

  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(0), 1);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(INT64_MAX), 1);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(
                platform::Int128{INT64_MAX} + 1),
            2);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(INT64_MIN), 1);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(
                platform::Int128{INT64_MIN} - 1),
            2);
  const auto max_i128 =
      static_cast<platform::Int128>((~platform::UInt128{0}) >> 1);
  const auto min_i128 =
      static_cast<platform::Int128>(platform::UInt128{1} << 127);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(max_i128), INT64_MAX);
  EXPECT_EQ(AggStateLayout::MinCountForSignedInt128Sum(min_i128), INT64_MAX);

  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  // Verify prior_nan rejects finite updates in both single-group and
  // multi-group MIN(DOUBLE) paths.
  const JitGroupAggSpec min_d[] = {
      {.kind = Agg::kMinDouble, .meta_kind_byte = 3}};
  auto kernel = JitInt64Kernels::CompileGroupedAggStage(min_d);
  ASSERT_TRUE(kernel);
  const double finite = -100.0;
  const int64_t* cv[] = {reinterpret_cast<const int64_t*>(&finite)};
  const uint32_t gid = 0;
  for (const uint32_t* gptr : {static_cast<const uint32_t*>(nullptr), &gid}) {
    AggStateBuf state(kernel->AggLayout(), 1);
    state.SetNonEmpty(0, 0);
    state.SetNan(0, 0);
    EXPECT_EQ(RunGroupAgg(kernel, gptr, 1, cv, nullptr, state.data()), 0U);
    EXPECT_EQ(state.Tag(0, 0), 4U);
  }
}

TEST(JitTest, UnifiedGroupedAggStageDenseKeyAndL11MissRows) {
  // StageProgram::ValidFor(..., grouped=true) requires exactly one
  // kHtUpsertHit preceding agg_count sequential kAggUpdate ops.
  auto make_grouped_sp = [](size_t agg_count, bool with_upsert,
                            bool dup_upsert = false, bool after_agg = false,
                            uint32_t upsert_sid = 0) {
    StageProgram sp = StageProgram::Build(nullptr, {});
    const auto barrier = sp.ops.back();
    sp.ops.pop_back();
    auto push_upsert = [&] {
      sp.ops.push_back(StageProgram::Op{
          .kind = StageProgram::OpKind::kHtUpsertHit,
          .regime = ErrorRegime::kStrict,
          .domain_in = 0,
          .domain_out = 0,
          .scalar_id = upsert_sid,
          .aux = 0,
      });
    };
    if (with_upsert && !after_agg) push_upsert();
    if (dup_upsert) push_upsert();
    for (size_t a = 0; a < agg_count; ++a) {
      sp.ops.push_back(StageProgram::Op{
          .kind = StageProgram::OpKind::kAggUpdate,
          .regime = ErrorRegime::kStrict,
          .domain_in = 0,
          .domain_out = 0,
          .scalar_id = static_cast<uint32_t>(a),
          .aux = StageAggBinding::kDirectInput,
      });
    }
    if (with_upsert && after_agg) push_upsert();
    sp.ops.push_back(barrier);
    return sp;
  };
  EXPECT_TRUE(make_grouped_sp(3, true).ValidFor(nullptr, {}, 3, true));
  EXPECT_FALSE(make_grouped_sp(3, true).ValidFor(nullptr, {}, 3, false));
  EXPECT_FALSE(make_grouped_sp(3, false).ValidFor(nullptr, {}, 3, true));
  EXPECT_FALSE(make_grouped_sp(3, true, true).ValidFor(nullptr, {}, 3, true));
  EXPECT_FALSE(
      make_grouped_sp(3, true, false, true).ValidFor(nullptr, {}, 3, true));
  EXPECT_FALSE(
      make_grouped_sp(3, true, false, false, 1).ValidFor(nullptr, {}, 3, true));
  EXPECT_FALSE(make_grouped_sp(0, true).ValidFor(nullptr, {}, 0, true));

  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Agg = JitStageAggKind;

  // groupby_low_card shape: COUNT(*), SUM(val1), AVG(val2) (lazy ExactF64Sum).
  // K4 packs header into 8B -> 48B record; 2 column pointers -> LICM enabled
  // on tinylamb_group_agg_exec, and tinylamb_group_agg_dense keeps miss_* in
  // the cold dk.miss* blocks.
  const JitGroupAggSpec low_card[] = {
      {.kind = Agg::kCountStar, .needs_count = true},
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1},
      {.kind = Agg::kSumDouble,
       .meta_kind_byte = 3,
       .lazy_exact_f64 = true,
       .needs_count = true},
  };
  {
    IrDumpCapture dump;
    EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(low_card).has_value());
    auto k = JitInt64Kernels::CompileGroupedAggStage(low_card);
    ASSERT_TRUE(k);
    EXPECT_FALSE(k->WasCacheHit());
    EXPECT_EQ(k->AggLayout(), AggStateLayout::Build(low_card));
    EXPECT_EQ(k->AggLayout().record_bytes, 48U);
    auto k_hit = JitInt64Kernels::LookupGroupedAggStage(low_card);
    ASSERT_TRUE(k_hit);
    EXPECT_TRUE(k_hit->WasCacheHit());

    // Execute both kExec and kDense so each lazy single-function module
    // compiles and jit_test IR gate sees executed > 0.
    AggStateBuf sb(k->AggLayout(), 1);
    const uint32_t g0 = 0;
    const int64_t v1 = 5;
    const double v2 = 1.25;
    const int64_t* cv[] = {nullptr, &v1, reinterpret_cast<const int64_t*>(&v2)};
    EXPECT_EQ(
        k->RunGroupedAggStage(
            {.gids = &g0, .col_vals = cv, .state_buf = sb.data(), .count = 1}),
        1U);
    EXPECT_TRUE(WarmGroupAgg(k, /*dense=*/true, /*single=*/false,
                             /*weighted=*/false, cv, sb.data()));

    const auto pres = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
    ASSERT_EQ(pres.size(), 2U);
    std::string exec_fn, dense_fn;
    for (const auto& ir : pres) {
      ExpectCommonIrInvariants(ir, "ga_low_card.pre");
      if (exec_fn.empty()) {
        exec_fn = ExtractIrFunction(ir, "tinylamb_group_agg_exec");
      }
      if (dense_fn.empty()) {
        dense_fn = ExtractIrFunction(ir, "tinylamb_group_agg_dense");
      }
    }
    ASSERT_FALSE(exec_fn.empty());
    ASSERT_FALSE(dense_fn.empty());
    EXPECT_EQ(exec_fn.find("llvm.licm.disable"), std::string::npos);
    EXPECT_NE(dense_fn.find("dk.miss:"), std::string::npos);
    EXPECT_NE(dense_fn.find("dk.mst:"), std::string::npos);
  }

  auto k = JitInt64Kernels::CompileGroupedAggStage(low_card);
  ASSERT_TRUE(k);

  // 1-pass K2 DenseArray parity vs gids across dense + mapped + offset + NULL
  // keys (both hit and miss) + out-of-range + UINT32_MAX slot misses.
  constexpr size_t kPhys = 40;
  std::vector<int64_t> keys(kPhys), v1(kPhys);
  std::vector<double> v2(kPhys);
  std::vector<uint64_t> key_nulls(1, 0);
  for (size_t i = 0; i < kPhys; ++i) {
    keys[i] = 100 + static_cast<int64_t>(i % 8);
    v1[i] = static_cast<int64_t>(i) * 3 - 20;
    v2[i] = static_cast<double>(static_cast<int64_t>(i % 16) - 4) * 0.25;
  }
  keys[5] = 99;    // below dense_base (100)
  keys[11] = 108;  // >= dense_base + dense_span (108)
  keys[17] = 103;  // maps to UINT32_MAX in dense_gids
  key_nulls[0] |= (uint64_t{1} << 2) | (uint64_t{1} << 19);
  std::vector<uint32_t> dense_gids = {0, 1, 2, UINT32_MAX, 3, 4, 5, 6};
  const int64_t* cv[] = {nullptr, v1.data(),
                         reinterpret_cast<const int64_t*>(v2.data())};

  // Selected rows with non-zero offset + NULL key hitting dense_null_gid=7.
  std::vector<uint32_t> mapping = {0,  1,  2,  3,  4,  5,  6,  7,  11, 12,
                                   17, 18, 19, 20, 21, 22, 23, 24, 25, 26};
  constexpr size_t kOff = 2;
  constexpr size_t kCnt = 16;  // physical rows mapping[2..17]
  std::vector<uint16_t> miss_rows(16, 0xFFFFU);
  uint32_t miss_cnt = 99;
  AggStateBuf st_dense(k->AggLayout(), 8);
  const size_t done = k->RunGroupedAggStage({
      .dense_keys = keys.data(),
      .dense_key_nulls = key_nulls.data(),
      .dense_gids = dense_gids.data(),
      .dense_base = 100,
      .dense_span = dense_gids.size(),
      .dense_null_gid = 7,
      .miss_rows = miss_rows.data(),
      .miss_cap = static_cast<uint32_t>(miss_rows.size()),
      .miss_count = &miss_cnt,
      .col_vals = cv,
      .state_buf = st_dense.data(),
      .mapping = mapping.data(),
      .offset = kOff,
      .count = kCnt,
  });
  ASSERT_EQ(done, kCnt);
  // Expect misses at i=3 (phys 5, key 99), i=6 (phys 11, key 108),
  // i=8 (phys 17, key 103), i=11 (phys 20 -> 104? no, phys 19 is NULL -> hit 7,
  // phys 19 is i=10). Check exact expected misses dynamically against
  // reference.
  std::vector<uint16_t> exp_misses;
  AggStateBuf st_ref(k->AggLayout(), 8);
  for (size_t i = 0; i < kCnt; ++i) {
    const uint32_t pr = mapping[kOff + i];
    const bool is_n = ((key_nulls[pr >> 6] >> (pr & 63U)) & 1ULL) != 0ULL;
    uint32_t gid = UINT32_MAX;
    if (is_n) {
      gid = 7;
    } else if (keys[pr] >= 100 && keys[pr] < 108) {
      gid = dense_gids[static_cast<size_t>(keys[pr] - 100)];
    }
    if (gid == UINT32_MAX) {
      exp_misses.push_back(static_cast<uint16_t>(i));
    } else {
      const uint32_t g1 = gid;
      const uint32_t m1 = pr;
      ASSERT_EQ(k->RunGroupedAggStage({.gids = &g1,
                                       .col_vals = cv,
                                       .state_buf = st_ref.data(),
                                       .mapping = &m1,
                                       .count = 1}),
                1U);
    }
  }
  ASSERT_EQ(miss_cnt, exp_misses.size());
  for (size_t m = 0; m < exp_misses.size(); ++m) {
    EXPECT_EQ(miss_rows[m], exp_misses[m]) << "m=" << m;
  }
  EXPECT_EQ(st_dense.words, st_ref.words);

  // NULL key miss (dense_null_gid == UINT32_MAX) + dense_span == 0 with
  // dense_gids == nullptr.
  {
    AggStateBuf st0(k->AggLayout(), 2);
    miss_cnt = 77;
    const size_t r0 = k->RunGroupedAggStage({
        .dense_keys = keys.data(),
        .dense_key_nulls = key_nulls.data(),
        .dense_gids = nullptr,
        .dense_base = 0,
        .dense_span = 0,
        .dense_null_gid = 1,
        .miss_rows = miss_rows.data(),
        .miss_cap = 16,
        .miss_count = &miss_cnt,
        .col_vals = cv,
        .state_buf = st0.data(),
        .count = 4,  // row 2 is NULL -> hit group 1; rows 0,1,3 miss
    });
    EXPECT_EQ(r0, 4U);
    EXPECT_EQ(miss_cnt, 3U);
    EXPECT_EQ(miss_rows[0], 0U);
    EXPECT_EQ(miss_rows[1], 1U);
    EXPECT_EQ(miss_rows[2], 3U);
    EXPECT_EQ(st0.Count(1, 0), 1);
    EXPECT_EQ(st0.IntTotal(1, 1), v1[2]);
    EXPECT_EQ(st0.F64(1, 2), v2[2]);

    // miss_cap exhaustion stops at ret = i without recording i, leaving [ret,
    // count) untouched; miss_cap == 0 stops at the first miss.
    AggStateBuf st_cap(k->AggLayout(), 8);
    miss_cnt = 55;
    std::fill(miss_rows.begin(), miss_rows.end(), uint16_t{0xFFFFU});
    const size_t r_cap = k->RunGroupedAggStage({
        .dense_keys = keys.data(),
        .dense_key_nulls = key_nulls.data(),
        .dense_gids = dense_gids.data(),
        .dense_base = 100,
        .dense_span = dense_gids.size(),
        .dense_null_gid = UINT32_MAX,  // NULL at mapping[2]=2 (i=0) misses!
        .miss_rows = miss_rows.data(),
        .miss_cap = 2,
        .miss_count = &miss_cnt,
        .col_vals = cv,
        .state_buf = st_cap.data(),
        .mapping = mapping.data(),
        .offset = kOff,
        .count = kCnt,
    });
    // Misses in mapping[2..17] with null_gid=UINT32_MAX: i=0 (phys 2, NULL),
    // i=1 (phys 3, key 103 -> UINT32_MAX), i=2 (phys 4, key 104 -> hit gid 3),
    // i=3 (phys 5, key 99 -> OOR). Cap=2 records i=0,1, applies i=2, and stops
    // at ret=3 without recording i=3.
    EXPECT_EQ(r_cap, 3U);
    EXPECT_EQ(miss_cnt, 2U);
    EXPECT_EQ(miss_rows[0], 0U);
    EXPECT_EQ(miss_rows[1], 1U);
    EXPECT_EQ(miss_rows[2], 0xFFFFU);
    EXPECT_EQ(st_cap.Count(3, 0), 1);
    EXPECT_EQ(st_cap.IntTotal(3, 1), v1[4]);
    EXPECT_EQ(st_cap.Count(0, 0), 0);

    // Zero-cap stops at first miss (i=0).
    miss_cnt = 12;
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = keys.data(),
                  .dense_key_nulls = key_nulls.data(),
                  .dense_gids = dense_gids.data(),
                  .dense_base = 100,
                  .dense_span = dense_gids.size(),
                  .dense_null_gid = UINT32_MAX,
                  .miss_rows = miss_rows.data(),
                  .miss_cap = 0,
                  .miss_count = &miss_cnt,
                  .col_vals = cv,
                  .state_buf = st_cap.data(),
                  .mapping = mapping.data(),
                  .offset = kOff,
                  .count = kCnt,
              }),
              0U);
    EXPECT_EQ(miss_cnt, 0U);
  }

  // Signed wraparound guard (#511): dense_base = INT64_MAX - 3, span = 16 with
  // poisoned dense_gids[4..15] = 0 MUST treat INT64_MIN / INT64_MIN+1 as miss.
  {
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
    const int64_t wrap_keys[] = {kMax - 3, kMax, kMin, kMin + 1, kMax - 4};
    const int64_t wv1[] = {10, 20, 30, 40, 50};
    const double wv2[] = {1.0, 2.0, 3.0, 4.0, 5.0};
    const int64_t* wcv[] = {nullptr, wv1,
                            reinterpret_cast<const int64_t*>(wv2)};
    std::vector<uint32_t> dg(16, 0);
    dg[0] = 0;
    dg[3] = 1;
    AggStateBuf sw(k->AggLayout(), 2);
    uint16_t wm[8]{};
    uint32_t wmc = 9;
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = wrap_keys,
                  .dense_gids = dg.data(),
                  .dense_base = kMax - 3,
                  .dense_span = dg.size(),
                  .miss_rows = wm,
                  .miss_cap = 8,
                  .miss_count = &wmc,
                  .col_vals = wcv,
                  .state_buf = sw.data(),
                  .count = 5,
              }),
              5U);
    EXPECT_EQ(wmc, 3U);
    EXPECT_EQ(wm[0], 2U);
    EXPECT_EQ(wm[1], 3U);
    EXPECT_EQ(wm[2], 4U);
    EXPECT_EQ(sw.Count(0, 0), 1);
    EXPECT_EQ(sw.IntTotal(0, 1), 10);
    EXPECT_EQ(sw.Count(1, 0), 1);
    EXPECT_EQ(sw.IntTotal(1, 1), 20);

    // Negative dense_base = -10, span = 20 and dense_base = INT64_MIN, span = 4
    const int64_t neg_keys[] = {-10, 0, 9, -11, 10, kMin, kMax};
    const int64_t nv1[] = {1, 2, 3, 4, 5, 6, 7};
    const double nv2[] = {1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0};
    const int64_t* ncv[] = {nullptr, nv1,
                            reinterpret_cast<const int64_t*>(nv2)};
    std::vector<uint32_t> ndg(20, 0);
    AggStateBuf sn(k->AggLayout(), 1);
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = neg_keys,
                  .dense_gids = ndg.data(),
                  .dense_base = -10,
                  .dense_span = ndg.size(),
                  .miss_rows = wm,
                  .miss_cap = 8,
                  .miss_count = &wmc,
                  .col_vals = ncv,
                  .state_buf = sn.data(),
                  .count = 7,
              }),
              7U);
    EXPECT_EQ(wmc, 4U);
    EXPECT_EQ(wm[0], 3U);
    EXPECT_EQ(wm[1], 4U);
    EXPECT_EQ(wm[2], 5U);
    EXPECT_EQ(wm[3], 6U);
    EXPECT_EQ(sn.Count(0, 0), 3);
    EXPECT_EQ(sn.IntTotal(0, 1), 6);

    const int64_t min_keys[] = {kMin, kMin + 3, kMin + 4, kMax};
    std::vector<uint32_t> mdg = {0, 0, 0, 0};
    AggStateBuf sm(k->AggLayout(), 1);
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = min_keys,
                  .dense_gids = mdg.data(),
                  .dense_base = kMin,
                  .dense_span = mdg.size(),
                  .miss_rows = wm,
                  .miss_cap = 8,
                  .miss_count = &wmc,
                  .col_vals = ncv,
                  .state_buf = sm.data(),
                  .count = 4,
              }),
              4U);
    EXPECT_EQ(wmc, 2U);
    EXPECT_EQ(wm[0], 2U);
    EXPECT_EQ(wm[1], 3U);
    EXPECT_EQ(sm.Count(0, 0), 2);
  }

  // i > UINT16_MAX boundary: miss at 65535 is recorded, miss at 65536 stops at
  // ret = 65536 without recording 65536.
  {
    constexpr size_t kBig = 65537;
    std::vector<int64_t> bk(kBig, 0), bv1(kBig, 1);
    std::vector<double> bv2(kBig, 0.5);
    bk[65535] = 99;
    bk[65536] = 99;
    const uint32_t bdg[] = {0};
    const int64_t* bcv[] = {nullptr, bv1.data(),
                            reinterpret_cast<const int64_t*>(bv2.data())};
    AggStateBuf sb(k->AggLayout(), 1);
    uint16_t bm[4]{0xFFFFU, 0xFFFFU, 0xFFFFU, 0xFFFFU};
    uint32_t bmc = 0;
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = bk.data(),
                  .dense_gids = bdg,
                  .dense_base = 0,
                  .dense_span = 1,
                  .miss_rows = bm,
                  .miss_cap = 4,
                  .miss_count = &bmc,
                  .col_vals = bcv,
                  .state_buf = sb.data(),
                  .count = kBig,
              }),
              65536U);
    EXPECT_EQ(bmc, 1U);
    EXPECT_EQ(bm[0], 65535U);
    EXPECT_EQ(bm[1], 0xFFFFU);
    EXPECT_EQ(sb.Count(0, 0), 65535);
    EXPECT_EQ(sb.IntTotal(0, 1), 65535);
  }

  // TwoSum promotion stops atomically at ret = i after recording earlier
  // misses, leaving row i (including sibling COUNT(*) and SUM(INT64)) intact.
  {
    const int64_t tk[] = {0, 99, 0, 0};
    const int64_t tv1[] = {10, 20, 30, 40};
    const double tv2[] = {1.0, 2.0, 1e-100, 3.0};
    const int64_t* tcv[] = {nullptr, tv1,
                            reinterpret_cast<const int64_t*>(tv2)};
    const uint32_t tdg[] = {0};
    AggStateBuf st(k->AggLayout(), 1);
    uint16_t tm[4]{};
    uint32_t tmc = 0;
    EXPECT_EQ(k->RunGroupedAggStage({
                  .dense_keys = tk,
                  .dense_gids = tdg,
                  .dense_base = 0,
                  .dense_span = 1,
                  .miss_rows = tm,
                  .miss_cap = 4,
                  .miss_count = &tmc,
                  .col_vals = tcv,
                  .state_buf = st.data(),
                  .count = 4,
              }),
              2U);
    EXPECT_EQ(tmc, 1U);
    EXPECT_EQ(tm[0], 1U);
    EXPECT_EQ(st.Count(0, 0), 1);
    EXPECT_EQ(st.IntTotal(0, 1), 10);
    EXPECT_EQ(st.F64(0, 2), 1.0);
  }

  // Invalid-argument rejections and K4 packed 1-word header with already-exact
  // SUM(DOUBLE) + MIN(DOUBLE) + MAX(DOUBLE) (nullable, defer_col_loads=true).
  {
    AggStateBuf sb(k->AggLayout(), 1);
    uint32_t g0 = 0, mc = 9;
    uint16_t mr[2]{};
    EXPECT_EQ(k->RunGroupedAggStage({.gids = &g0,
                                     .dense_keys = keys.data(),
                                     .dense_gids = dense_gids.data(),
                                     .dense_span = 1,
                                     .miss_rows = mr,
                                     .miss_cap = 2,
                                     .miss_count = &mc,
                                     .col_vals = cv,
                                     .state_buf = sb.data(),
                                     .count = 1}),
              0U);
    EXPECT_EQ(mc, 0U);
    mc = 9;
    EXPECT_EQ(k->RunGroupedAggStage({.dense_keys = keys.data(),
                                     .dense_gids = nullptr,
                                     .dense_span = 1,
                                     .miss_rows = mr,
                                     .miss_cap = 2,
                                     .miss_count = &mc,
                                     .col_vals = cv,
                                     .state_buf = sb.data(),
                                     .count = 1}),
              0U);
    EXPECT_EQ(mc, 0U);

    const JitGroupAggSpec k4_specs[] = {
        {.kind = Agg::kSumDouble, .nullable = true, .lazy_exact_f64 = true},
        {.kind = Agg::kMinDouble, .nullable = true},
        {.kind = Agg::kMaxDouble, .nullable = true},
    };
    auto kk4 = JitInt64Kernels::CompileGroupedAggStage(k4_specs);
    ASSERT_TRUE(kk4);
    EXPECT_EQ(kk4->AggLayout().record_bytes, 32U);
    AggStateBuf sk4(kk4->AggLayout(), 2);
    ExactF64Sum exact0;
    exact0.Add(1.0);
    exact0.Add(1e-100);
    sk4.SetExact(0, 0, &exact0);
    sk4.SetNonEmpty(0, 0);
    const int64_t pk[] = {0, 1, 0, 1};
    const double pd[] = {2.0, -3.5, 0.5,
                         std::numeric_limits<double>::quiet_NaN()};
    const uint64_t pnulls = uint64_t{1} << 2;  // row 2 NULL
    const int64_t* pcv[] = {reinterpret_cast<const int64_t*>(pd),
                            reinterpret_cast<const int64_t*>(pd),
                            reinterpret_cast<const int64_t*>(pd)};
    const uint64_t* pcn[] = {&pnulls, &pnulls, &pnulls};
    const uint32_t pdg[] = {0, 1};
    // Row 3 has NaN -> stops atomically at ret = 3.
    EXPECT_EQ(kk4->RunGroupedAggStage({
                  .dense_keys = pk,
                  .dense_gids = pdg,
                  .dense_base = 0,
                  .dense_span = 2,
                  .col_vals = pcv,
                  .col_nulls = pcn,
                  .state_buf = sk4.data(),
                  .count = 4,
              }),
              3U);
    EXPECT_EQ(exact0.Round(), 3.0);
    EXPECT_EQ(sk4.F64(0, 1), 2.0);
    EXPECT_EQ(sk4.F64(0, 2), 2.0);
    EXPECT_EQ(sk4.F64(1, 0), -3.5);
    EXPECT_EQ(sk4.F64(1, 1), -3.5);
    EXPECT_EQ(sk4.F64(1, 2), -3.5);
  }

  // Explicit Tier D check: dense parity + CheckGroupAggDenseDisjoint rejects
  // overlapping state_buf / miss_rows / miss_count / dense_keys.
  {
    const jit_detail::ScopedJitCompileTierForTest tier_d(
        jit_detail::JitCompileTier::kTierD);
    auto kd = JitInt64Kernels::CompileGroupedAggStage(low_card);
    ASSERT_TRUE(kd);
    AggStateBuf sd(kd->AggLayout(), 8);
    std::vector<uint16_t> dm(16, 0xFFFFU);
    uint32_t dmc = 0;
    ASSERT_EQ(kd->RunGroupedAggStage({
                  .dense_keys = keys.data(),
                  .dense_key_nulls = key_nulls.data(),
                  .dense_gids = dense_gids.data(),
                  .dense_base = 100,
                  .dense_span = dense_gids.size(),
                  .dense_null_gid = 7,
                  .miss_rows = dm.data(),
                  .miss_cap = static_cast<uint32_t>(dm.size()),
                  .miss_count = &dmc,
                  .col_vals = cv,
                  .state_buf = sd.data(),
                  .mapping = mapping.data(),
                  .offset = kOff,
                  .count = kCnt,
              }),
              kCnt);
    EXPECT_EQ(dmc, exp_misses.size());
    EXPECT_EQ(sd.words, st_ref.words);

    // Overlap: miss_rows aliases state_buf -> rejected (returns 0).
    auto* alias_mr = reinterpret_cast<uint16_t*>(sd.data());
    uint32_t amc = 0;
    EXPECT_EQ(kd->RunGroupedAggStage({
                  .dense_keys = keys.data(),
                  .dense_gids = dense_gids.data(),
                  .dense_base = 100,
                  .dense_span = dense_gids.size(),
                  .miss_rows = alias_mr,
                  .miss_cap = 4,
                  .miss_count = &amc,
                  .col_vals = cv,
                  .state_buf = sd.data(),
                  .count = 4,
              }),
              0U);
    // Overlap: miss_count aliases dense_keys -> rejected before clobbering.
    auto* alias_mc = reinterpret_cast<uint32_t*>(keys.data());
    EXPECT_EQ(kd->RunGroupedAggStage({
                  .dense_keys = keys.data(),
                  .dense_gids = dense_gids.data(),
                  .dense_base = 100,
                  .dense_span = dense_gids.size(),
                  .miss_rows = dm.data(),
                  .miss_cap = 4,
                  .miss_count = alias_mc,
                  .col_vals = cv,
                  .state_buf = sd.data(),
                  .count = 4,
              }),
              0U);
    EXPECT_EQ(keys[0], 100);
  }
}

TEST(JitTest, LogicalAndOrShortCircuitsNonBoolRhsInScalarAndSimd) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  constexpr size_t kN = 128;
  for (const auto op : {BinaryOperation::kAnd, BinaryOperation::kOr}) {
    const LambScalar prog{{{kInput, 0},
                           {kCheckBool, 0, 0, op},
                           {kInput, 1},
                           {kCheckBool, 2, 0, op},
                           {kBinary, 1, 3, op},
                           {kIsError, 4}}};
    ASSERT_TRUE(prog.Valid());
    const LambScalar* ps[] = {&prog};
    StageProgram sp = StageProgram::Build(nullptr, ps);
    PlanStageRegions(sp);
    ASSERT_TRUE(sp.rof_planned);
    auto scalar_k = JitInt64Kernels::CompileStage(prog);
    auto simd_k = JitInt64Kernels::CompileStage(prog, nullptr, {}, &sp);
    ASSERT_TRUE(scalar_k);
    ASSERT_TRUE(simd_k);

    const int64_t stop = op == BinaryOperation::kOr ? 1 : 0;
    std::vector<int64_t> lhs(kN, stop), rhs(kN, 2);
    std::vector<uint64_t> lhs_null(kN / 64, 0);
    // Active non-bool RHS rows: non-short-circuiting LHS and NULL LHS.
    lhs[5] = 1 - stop;
    lhs_null[1] |= uint64_t{1} << 3;  // row 67: NULL AND/OR 2 -> error
    // Active valid RHS row.
    lhs[10] = 1 - stop;
    rhs[10] = stop;
    // Non-bool LHS must still error even if RHS is valid.
    lhs[20] = 7;
    rhs[20] = stop;
    const LambScalar::Input ins[] = {{lhs.data(), lhs_null.data()},
                                     {rhs.data(), nullptr}};
    std::vector<int64_t> out_s(kN, -1), out_v(kN, -1);
    std::vector<uint64_t> nf_s(kN / 64, ~0ULL), nf_v(kN / 64, ~0ULL);

    ASSERT_EQ(scalar_k->RunStage(ins, nullptr, nullptr, kN, out_s.data(),
                                 nf_s.data()),
              kN);
    ASSERT_EQ(
        simd_k->RunStage(ins, nullptr, nullptr, kN, out_v.data(), nf_v.data()),
        kN);

    for (size_t i = 0; i < kN; ++i) {
      const int64_t expect_err = (i == 5 || i == 67 || i == 20) ? 1 : 0;
      EXPECT_EQ(out_s[i], expect_err) << "scalar row " << i;
      EXPECT_EQ(out_v[i], expect_err) << "simd row " << i;
    }
    EXPECT_EQ(nf_s[0], 0ULL);
    EXPECT_EQ(nf_s[1], 0ULL);
    EXPECT_EQ(nf_v[0], 0ULL);
    EXPECT_EQ(nf_v[1], 0ULL);

    // Also test the all-non-null (hot) path with a short-circuited RHS=2 and
    // no ISERROR wrapper so an unmasked non-bool leak returns UINT64_MAX.
    const LambScalar raw{{{kInput, 0},
                          {kCheckBool, 0, 0, op},
                          {kInput, 1},
                          {kCheckBool, 2, 0, op},
                          {kBinary, 1, 3, op}}};
    const LambScalar* rps[] = {&raw};
    StageProgram rsp = StageProgram::Build(nullptr, rps);
    PlanStageRegions(rsp);
    auto raw_s = JitInt64Kernels::CompileStage(raw);
    auto raw_v = JitInt64Kernels::CompileStage(raw, nullptr, {}, &rsp);
    ASSERT_TRUE(raw_s);
    ASSERT_TRUE(raw_v);
    std::vector<int64_t> stop_lhs(kN, stop), bad_rhs(kN, 2);
    const LambScalar::Input hot_ins[] = {{stop_lhs.data(), nullptr},
                                         {bad_rhs.data(), nullptr}};
    ASSERT_EQ(raw_s->RunStage(hot_ins, nullptr, nullptr, kN, out_s.data(),
                              nf_s.data()),
              kN);
    ASSERT_EQ(raw_v->RunStage(hot_ins, nullptr, nullptr, kN, out_v.data(),
                              nf_v.data()),
              kN);
    for (size_t i = 0; i < kN; ++i) {
      EXPECT_EQ(out_s[i], stop);
      EXPECT_EQ(out_v[i], stop);
    }

    // Pass kInput with predicate_result=true directly (bypassing kCheckBool's
    // `bits & 1` mask) so EmitNonBool / v_nonbool actually observe payload 2.
    LambScalar::Inst p_lhs{kInput, 0};
    LambScalar::Inst p_rhs{kInput, 1};
    p_lhs.predicate_result = true;
    p_rhs.predicate_result = true;
    const LambScalar direct_iserr{
        {p_lhs, p_rhs, {kBinary, 0, 1, op}, {kIsError, 2}}};
    const LambScalar direct_raw{{p_lhs, p_rhs, {kBinary, 0, 1, op}}};
    ASSERT_TRUE(direct_iserr.Valid());
    ASSERT_TRUE(direct_raw.Valid());
    const LambScalar* dps[] = {&direct_iserr};
    StageProgram dsp = StageProgram::Build(nullptr, dps);
    PlanStageRegions(dsp);
    auto ds = JitInt64Kernels::CompileStage(direct_iserr);
    auto dv = JitInt64Kernels::CompileStage(direct_iserr, nullptr, {}, &dsp);
    ASSERT_TRUE(ds);
    ASSERT_TRUE(dv);
    ASSERT_EQ(
        ds->RunStage(ins, nullptr, nullptr, kN, out_s.data(), nf_s.data()), kN);
    ASSERT_EQ(
        dv->RunStage(ins, nullptr, nullptr, kN, out_v.data(), nf_v.data()), kN);
    for (size_t i = 0; i < kN; ++i) {
      const int64_t expect_err = (i == 5 || i == 67 || i == 20) ? 1 : 0;
      EXPECT_EQ(out_s[i], expect_err) << "direct scalar row " << i;
      EXPECT_EQ(out_v[i], expect_err) << "direct simd row " << i;
    }

    const LambScalar* drps[] = {&direct_raw};
    StageProgram drsp = StageProgram::Build(nullptr, drps);
    PlanStageRegions(drsp);
    auto drs = JitInt64Kernels::CompileStage(direct_raw);
    auto drv = JitInt64Kernels::CompileStage(direct_raw, nullptr, {}, &drsp);
    ASSERT_TRUE(drs);
    ASSERT_TRUE(drv);
    ASSERT_EQ(
        drs->RunStage(hot_ins, nullptr, nullptr, kN, out_s.data(), nf_s.data()),
        kN);
    ASSERT_EQ(
        drv->RunStage(hot_ins, nullptr, nullptr, kN, out_v.data(), nf_v.data()),
        kN);
    for (size_t i = 0; i < kN; ++i) {
      EXPECT_EQ(out_s[i], stop);
      EXPECT_EQ(out_v[i], stop);
    }
  }

  // XOR never short-circuits: non-bool RHS must error for both 0 and 1 LHS.
  LambScalar::Inst x_lhs{kInput, 0};
  LambScalar::Inst x_rhs{kInput, 1};
  x_lhs.predicate_result = true;
  x_rhs.predicate_result = true;
  const LambScalar xor_prog{
      {x_lhs, x_rhs, {kBinary, 0, 1, BinaryOperation::kXor}, {kIsError, 2}}};
  ASSERT_TRUE(xor_prog.Valid());
  const LambScalar* xps[] = {&xor_prog};
  StageProgram xsp = StageProgram::Build(nullptr, xps);
  PlanStageRegions(xsp);
  auto xs = JitInt64Kernels::CompileStage(xor_prog);
  auto xv = JitInt64Kernels::CompileStage(xor_prog, nullptr, {}, &xsp);
  ASSERT_TRUE(xs);
  ASSERT_TRUE(xv);
  std::vector<int64_t> xl(kN, 0), xr(kN, 2), out_s(kN, -1), out_v(kN, -1);
  for (size_t i = 0; i < kN; ++i) xl[i] = static_cast<int64_t>(i & 1U);
  std::vector<uint64_t> nf_s(kN / 64, 0), nf_v(kN / 64, 0);
  const LambScalar::Input xins[] = {{xl.data(), nullptr}, {xr.data(), nullptr}};
  ASSERT_EQ(xs->RunStage(xins, nullptr, nullptr, kN, out_s.data(), nf_s.data()),
            kN);
  ASSERT_EQ(xv->RunStage(xins, nullptr, nullptr, kN, out_v.data(), nf_v.data()),
            kN);
  for (size_t i = 0; i < kN; ++i) {
    EXPECT_EQ(out_s[i], 1);
    EXPECT_EQ(out_v[i], 1);
  }
}

TEST(JitTest, CastInt64ToDateGuardedLowerBoundRejectsBeforeYearOne) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar prog{{{kInput, 0, 0, {}, ValueType::kInt64},
                         {kCast, 0, 0, {}, ValueType::kDate}}};
  ASSERT_TRUE(prog.Valid());
  ZoneMap zm;
  zm.AddIntRange(-719163, -719162, 2);
  const Guard<const ZoneMap*> zms[] = {Guard<const ZoneMap*>{&zm}};
  StageInputGuards guards;
  guards.zone_maps = zms;
  auto k = JitInt64Kernels::CompileStage(prog, nullptr, {}, nullptr, &guards);
  ASSERT_TRUE(k);

  const int64_t ok_day = -719162;   // 0001-01-01
  const int64_t bad_day = -719163;  // 0000-12-31
  int64_t out = 0;
  uint64_t nf = ~0ULL;
  const LambScalar::Input ok_in{&ok_day, nullptr};
  const LambScalar::Input bad_in{&bad_day, nullptr};

  EXPECT_EQ(k->RunStage(&ok_in, nullptr, nullptr, 1, &out, &nf), 1U);
  EXPECT_EQ(out, -719162);
  EXPECT_EQ(nf, 0ULL);
  EXPECT_EQ(k->RunStage(&bad_in, nullptr, nullptr, 1, &out, &nf), UINT64_MAX);

  // Exercise the guarded IFERROR recovery arm + downstream
  // date_range_check_free: if CAST(-719163 AS DATE) were falsely marked kNever,
  // IFERROR would drop kDateMaxDays and `+ 1` would skip the DATE range check.
  const LambScalar iferr_add(
      {{kInput, 0, 0, {}, ValueType::kInt64},
       {kCast, 0, 0, {}, ValueType::kDate},
       {kImm, 0, 0, {}, ValueType::kDate},
       {kIfError, 1, 2, {}, ValueType::kDate},
       {kImm, 1, 0, {}, ValueType::kInt64},
       {kBinary, 3, 4, BinaryOperation::kAdd, ValueType::kDate}},
      {}, {}, {}, {kDateMaxDays, 1});
  ASSERT_TRUE(iferr_add.Valid());
  const LambScalar* ips[] = {&iferr_add};
  StageProgram isp = StageProgram::Build(nullptr, ips);
  PlanStageRegions(isp);
  auto ks =
      JitInt64Kernels::CompileStage(iferr_add, nullptr, {}, nullptr, &guards);
  auto kv =
      JitInt64Kernels::CompileStage(iferr_add, nullptr, {}, &isp, &guards);
  ASSERT_TRUE(ks);
  ASSERT_TRUE(kv);
  constexpr size_t kN = 64;
  std::vector<int64_t> ok_vec(kN, -719162), bad_vec(kN, -719162), out_v(kN, 0);
  bad_vec[7] = -719163;
  uint64_t nf_v = ~0ULL;
  const LambScalar::Input ok_vin{ok_vec.data(), nullptr};
  const LambScalar::Input bad_vin{bad_vec.data(), nullptr};
  EXPECT_EQ(ks->RunStage(&ok_vin, nullptr, nullptr, kN, out_v.data(), &nf_v),
            kN);
  EXPECT_EQ(out_v[0], -719161);
  EXPECT_EQ(ks->RunStage(&bad_vin, nullptr, nullptr, kN, out_v.data(), &nf_v),
            UINT64_MAX);
  EXPECT_EQ(kv->RunStage(&ok_vin, nullptr, nullptr, kN, out_v.data(), &nf_v),
            kN);
  EXPECT_EQ(out_v[0], -719161);
  EXPECT_EQ(kv->RunStage(&bad_vin, nullptr, nullptr, kN, out_v.data(), &nf_v),
            UINT64_MAX);
}

TEST(JitTest, DisableOptEnvIsolatesJitCaches) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const ScopedEnvVar clear_opt("TINYLAMB_JIT_DISABLE_OPT", "0");
  const ScopedEnvVar clear_tier("TINYLAMB_JIT_TIER", nullptr);
  const LambScalar stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {918273645});
  const JitGroupAggSpec ga_specs[] = {
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = true},
      {.kind = JitStageAggKind::kMinInt64,
       .meta_kind_byte = 1,
       .nullable = false},
      {.kind = JitStageAggKind::kCountStar},
  };
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
  ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  DrainBackgroundTasksForTest();
  const uint64_t before = jit_detail::TotalJitCompilesForTest();

  {
    const ScopedEnvVar disable_opt("TINYLAMB_JIT_DISABLE_OPT", "1");
    EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
    EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(stage)));
    ASSERT_TRUE(
        WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga_specs)));
  }
  const uint64_t after_disabled = jit_detail::TotalJitCompilesForTest();
  // Both stage and group-agg caches recompile.
  EXPECT_EQ(after_disabled - before, 2U);

  EXPECT_TRUE(JitInt64Kernels::LookupStage(stage).has_value());
  EXPECT_TRUE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
  ASSERT_TRUE(JitInt64Kernels::CompileGroupedAggStage(ga_specs));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), after_disabled);
}

TEST(JitTest, JitStatsJsonRecordsSixStageCompileUsAndExecutions) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  IrDumpCapture dump;
  const LambScalar hot_stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {773311});
  const LambScalar cold_stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {773312});
  const LambScalar tiny_stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {773313});
  auto hot = JitInt64Kernels::CompileStage(hot_stage);
  auto cold = JitInt64Kernels::CompileStage(cold_stage);
  auto tiny = JitInt64Kernels::CompileStage(tiny_stage);
  ASSERT_TRUE(hot);
  ASSERT_TRUE(cold);
  ASSERT_TRUE(tiny);

  std::vector<int64_t> xs(128, 5), out(128, 0);
  std::array<uint64_t, 2> nf{~0ULL, ~0ULL};
  const LambScalar::Input in{xs.data(), nullptr};
  // <64-row batches on SIMD-eligible stages execute on Tier C0 without
  // compiling a dead kHot module.
  ASSERT_EQ(tiny->RunStage(&in, nullptr, nullptr, 16, out.data(), nf.data()),
            16U);
  ASSERT_EQ(tiny->RunStage(&in, nullptr, nullptr, 32, out.data(), nf.data()),
            32U);
  ASSERT_EQ(hot->RunStage(&in, nullptr, nullptr, 64, out.data(), nf.data()),
            64U);
  ASSERT_EQ(hot->RunStage(&in, nullptr, nullptr, 128, out.data(), nf.data()),
            128U);
  ASSERT_EQ(hot->RunStage(&in, nullptr, nullptr, 0, out.data(), nf.data()), 0U);
  ASSERT_TRUE(cold->WarmStageVariantForTest(0));
  jit_detail::FlushJitStatsForTest();

  const auto stats_path =
      dump.dir / ("jit_stats-" + std::to_string(platform::GetPid()) + ".json");
  ASSERT_TRUE(std::filesystem::exists(stats_path));
  std::ifstream ifs(stats_path);
  const std::string body((std::istreambuf_iterator<char>(ifs)),
                         std::istreambuf_iterator<char>());
  EXPECT_NE(body.find("\"schema\":1"), std::string::npos) << body;
  EXPECT_NE(body.find("\"tag\":\"tinylamb_scalar_stage\""), std::string::npos)
      << body;
  EXPECT_NE(body.find("\"tier\":\"A\""), std::string::npos) << body;
  EXPECT_NE(body.find("\"compiled\":1,\"executed\":2,\"rows\":192"),
            std::string::npos)
      << body;
  EXPECT_NE(body.find("\"compiled\":1,\"executed\":0,\"rows\":0"),
            std::string::npos)
      << body;
  for (const char* key :
       {"\"tm\":", "\"ir_build\":", "\"verify\":", "\"middle_end\":",
        "\"backend\":", "\"jitlink\":", "\"total\":"}) {
    EXPECT_NE(body.find(key), std::string::npos) << key << " in " << body;
  }
  EXPECT_NE(body.find("\"stage_opt\":{"), std::string::npos) << body;
  for (const char* key :
       {"\"commuted\":", "\"true_only_marked\":", "\"bool_canonical_marked\":",
        "\"unchecked_proven\":", "\"unchecked_guarded\":",
        "\"date_clamps_redundant\":", "\"errors_suppressed\":",
        "\"in_range_detected\":", "\"case_luts_detected\":",
        "\"narrowed_ints\":", "\"pow2_hints\":", "\"gvn_eliminated\":",
        "\"dce_eliminated\":"}) {
    EXPECT_NE(body.find(key), std::string::npos) << key << " in " << body;
  }
}

TEST(JitTest, L3MultiRegionProjectionAndL14RematAcrossCut) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;
  auto count_label_prefix = [](std::string_view ir, std::string_view prefix) {
    size_t n = 0;
    std::istringstream in{std::string(ir)};
    std::string line;
    while (std::getline(in, line)) {
      if (line.starts_with(prefix) && line.find(':') != std::string::npos) {
        ++n;
      }
    }
    return n;
  };
  auto count_inst_lines = [](std::string_view ir, std::string_view needle) {
    size_t n = 0;
    std::istringstream in{std::string(ir)};
    std::string line;
    while (std::getline(in, line)) {
      if (!line.empty() && (line[0] == ' ' || line[0] == '\t') &&
          line.find(needle) != std::string::npos) {
        ++n;
      }
    }
    return n;
  };

  IrDumpCapture dump;

  // L3: 12-root merged DAG (canonical LambProjectionStage::Merge shape,
  // 0 op_hints; 2 + 12 + 12 = 26 > kDefaultMaxLiveGprs on both x86-64 and
  // aarch64). Roots 0..4 are unchecked `c_i > 0`, 5..10 are `c_i + 11`, and
  // root 11 is `c_11 * 8` (pow2_hints + overflow barrier test).
  constexpr size_t kCols = 12;
  constexpr size_t kN = 135;  // 2 full 64-row blocks + 7-row Tier C0 tail
  LambScalar dag;
  for (uint32_t c = 0; c < kCols; ++c) {
    dag.code.push_back({kInput, c, 0, {}, VT::kInt64});
  }
  dag.imm_words = {0, 11, 8};
  const uint32_t imm0 = static_cast<uint32_t>(dag.code.size());
  dag.code.push_back({kImm, 0, 0, {}, VT::kInt64});
  const uint32_t imm11 = static_cast<uint32_t>(dag.code.size());
  dag.code.push_back({kImm, 1, 0, {}, VT::kInt64});
  const uint32_t imm8 = static_cast<uint32_t>(dag.code.size());
  dag.code.push_back({kImm, 2, 0, {}, VT::kInt64});
  for (uint32_t c = 0; c < kCols; ++c) {
    const uint32_t id = static_cast<uint32_t>(dag.code.size());
    if (c < 5U) {
      dag.code.push_back({kBinary, c, imm0, Op::kGreaterThan, VT::kInt64});
    } else if (c == 5U) {
      dag.code.push_back({kBinary, imm11, c, Op::kAdd, VT::kInt64});
    } else if (c < 11U) {
      dag.code.push_back({kBinary, c, imm11, Op::kAdd, VT::kInt64});
    } else {
      dag.code.push_back({kBinary, c, imm8, Op::kMultiply, VT::kInt64});
    }
    dag.outputs.push_back(id);
  }
  dag.SyncSlotCounts();
  ASSERT_TRUE(dag.Valid());
  const LambScalar* projs[] = {&dag};

  auto k_wide = JitInt64Kernels::CompileStage(projs);
  ASSERT_TRUE(k_wide);
  EXPECT_FALSE(k_wide->WasCacheHit());

  std::array<std::vector<int64_t>, kCols> cols;
  std::array<std::array<uint64_t, 3>, kCols> bms{};
  std::array<LambScalar::Input, kCols> ins_hot{}, ins_warm{};
  for (size_t c = 0; c < kCols; ++c) {
    cols[c].resize(kN);
    for (size_t i = 0; i < kN; ++i) {
      cols[c][i] = static_cast<int64_t>(i * (c + 1U)) - 50;
    }
    bms[c][0] = uint64_t{1} << (c * 3U);
    bms[c][1] = uint64_t{1} << ((c * 5U) & 63U);
    bms[c][2] = (c % 2U == 0U) ? 0x4ULL : 0x0ULL;
    ins_hot[c] = {cols[c].data(), nullptr};
    ins_warm[c] = {cols[c].data(), bms[c].data()};
  }
  auto make_outs = [&](const LambScalar::Input* in_ptr,
                       std::array<std::vector<int64_t>, kCols>& vals,
                       std::array<std::array<uint64_t, 3>, kCols>& nulls) {
    std::array<LambScalar::Output, kCols> outs{};
    for (size_t c = 0; c < kCols; ++c) {
      vals[c].assign(kN, 0);
      nulls[c].fill(~0ULL);
      outs[c] = {c == 0 ? in_ptr : nullptr, nullptr, vals[c].data(),
                 nulls[c].data()};
    }
    return outs;
  };

  std::array<std::vector<int64_t>, kCols> got_h, ref_h, got_w, ref_w;
  std::array<std::array<uint64_t, 3>, kCols> gn_h{}, rn_h{}, gn_w{}, rn_w{};
  auto oh = make_outs(ins_hot.data(), got_h, gn_h);
  auto rh = make_outs(ins_hot.data(), ref_h, rn_h);
  auto ow = make_outs(ins_warm.data(), got_w, gn_w);
  auto rw = make_outs(ins_warm.data(), ref_w, rn_w);

  ASSERT_EQ(k_wide->RunStage(oh, nullptr, kN), kN);
  ASSERT_EQ(RunStageTierC0(projs, nullptr, rh, nullptr, 0, kN, nullptr, nullptr,
                           nullptr, nullptr),
            kN);
  ASSERT_EQ(k_wide->RunStage(ow, nullptr, kN), kN);
  ASSERT_EQ(RunStageTierC0(projs, nullptr, rw, nullptr, 0, kN, nullptr, nullptr,
                           nullptr, nullptr),
            kN);

  for (size_t c = 0; c < kCols; ++c) {
    EXPECT_EQ(got_h[c], ref_h[c]) << "col=" << c;
    EXPECT_EQ(gn_h[c][0], 0ULL);
    EXPECT_EQ(gn_h[c][1], 0ULL);
    EXPECT_EQ(gn_h[c][2] & 0x7FULL, 0ULL);
    EXPECT_EQ(gn_w[c][0], rn_w[c][0]) << "col=" << c;
    EXPECT_EQ(gn_w[c][1], rn_w[c][1]) << "col=" << c;
    EXPECT_EQ(gn_w[c][2] & 0x7FULL, rn_w[c][2] & 0x7FULL) << "col=" << c;
    for (size_t i = 0; i < kN; ++i) {
      if (((rn_w[c][i >> 6] >> (i & 63U)) & 1ULL) == 0ULL) {
        EXPECT_EQ(got_w[c][i], ref_w[c][i]) << "col=" << c << " row=" << i;
      }
    }
  }
  const auto hot_pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto hot_opt = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  const auto warm_pre =
      dump.ReadMatching("tinylamb_scalar_stage_warm-", ".pre.ll");
  ASSERT_EQ(hot_pre.size(), 1U);
  ASSERT_EQ(hot_opt.size(), 1U);
  ASSERT_EQ(warm_pre.size(), 1U);
  EXPECT_GE(count_label_prefix(hot_pre[0], "simd.hot.h"), 2U);
  EXPECT_GE(count_label_prefix(hot_opt[0], "simd.hot.b"), 2U);
  EXPECT_GE(count_label_prefix(warm_pre[0], "simd.w64.h"), 2U);

  // Overflow in the final group (c11 * 8) triggers the post-loop barrier while
  // group 0 (c0..c4 > 0) is unchecked.
  cols[11][70] = std::numeric_limits<int64_t>::max();
  EXPECT_EQ(k_wide->RunStage(oh, nullptr, kN), UINT64_MAX);
  cols[11][70] = 7;

  // Explicit Tier D check (IrDumpCapture clears TINYLAMB_JIT_TIER, so use
  // ScopedJitCompileTierForTest): no SIMD split, exact parity + overflow.
  {
    const jit_detail::ScopedJitCompileTierForTest tier_d(
        jit_detail::JitCompileTier::kTierD);
    auto k_d = JitInt64Kernels::CompileStage(projs);
    ASSERT_TRUE(k_d);
    std::array<std::vector<int64_t>, kCols> dh, dw;
    std::array<std::array<uint64_t, 3>, kCols> dnh{}, dnw{};
    auto odh = make_outs(ins_hot.data(), dh, dnh);
    auto odw = make_outs(ins_warm.data(), dw, dnw);
    ASSERT_EQ(k_d->RunStage(odh, nullptr, kN), kN);
    ASSERT_EQ(k_d->RunStage(odw, nullptr, kN), kN);
    for (size_t c = 0; c < kCols; ++c) {
      for (size_t i = 0; i < kN; ++i) {
        if (c == 11U && i == 70U) {
          EXPECT_EQ(dh[c][i], 56);
        } else {
          EXPECT_EQ(dh[c][i], ref_h[c][i]) << "col=" << c << " row=" << i;
        }
        if (((rn_w[c][i >> 6] >> (i & 63U)) & 1ULL) == 0ULL &&
            !(c == 11U && i == 70U)) {
          EXPECT_EQ(dw[c][i], ref_w[c][i]) << "col=" << c << " row=" << i;
        }
      }
      EXPECT_EQ(dnw[c][0], rn_w[c][0]);
      EXPECT_EQ(dnw[c][1], rn_w[c][1]);
      EXPECT_EQ(dnw[c][2] & 0x7FULL, rn_w[c][2] & 0x7FULL);
    }
    cols[11][70] = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(k_d->RunStage(odh, nullptr, kN), UINT64_MAX);
    cols[11][70] = 7;
    const auto d_pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(d_pre.size(), 2U);
    EXPECT_EQ(count_label_prefix(d_pre[1], "simd.hot.h"), 0U);
  }

  // L14: cheap error-free shared `d0 - d1` (cost 3 < 5) is rematerialized
  // across the loop cut between root 0 and root 11, whereas expensive inline
  // `SQRT(d0)` (cost 9 >= 5) and `c0 % c1` (cost 10 >= 5) stay co-grouped in a
  // single loop.
  auto build_shared_dag = [&](int mode) {
    LambScalar p;
    const VT t0 = mode == 2 ? VT::kInt64 : VT::kDouble;
    p.code.push_back({kInput, 0, 0, {}, t0});
    uint32_t in1 = 0;
    if (mode != 1) {
      in1 = static_cast<uint32_t>(p.code.size());
      p.code.push_back({kInput, 1, 0, {}, t0});
    }
    std::vector<uint32_t> mid_ins;
    for (uint32_t c = 2; c < kCols; ++c) {
      mid_ins.push_back(static_cast<uint32_t>(p.code.size()));
      p.code.push_back({kInput, c, 0, {}, VT::kInt64});
    }
    p.imm_words = {0, mode == 2 ? int64_t{1} : std::bit_cast<int64_t>(1.0)};
    const uint32_t z = static_cast<uint32_t>(p.code.size());
    p.code.push_back({kImm, 0, 0, {}, VT::kInt64});
    const uint32_t one = static_cast<uint32_t>(p.code.size());
    p.code.push_back({kImm, 1, 0, {}, t0});
    const uint32_t shared = static_cast<uint32_t>(p.code.size());
    if (mode == 0) {
      p.code.push_back({kBinary, 0, in1, Op::kSubtract, VT::kDouble});
    } else if (mode == 1) {
      p.code.push_back({kCallBuiltin,
                        0,
                        0,
                        {},
                        VT::kDouble,
                        {},
                        ScalarFunctionId::kSqrt,
                        1});
    } else {
      p.code.push_back({kBinary, 0, in1, Op::kModulo, VT::kInt64});
    }
    p.outputs.push_back(shared);
    for (const uint32_t cid : mid_ins) {
      const uint32_t rid = static_cast<uint32_t>(p.code.size());
      p.code.push_back({kBinary, cid, z, Op::kGreaterThan, VT::kInt64});
      p.outputs.push_back(rid);
    }
    const uint32_t tail = static_cast<uint32_t>(p.code.size());
    p.code.push_back({kBinary, shared, one, Op::kAdd, t0});
    p.outputs.push_back(tail);
    p.SyncSlotCounts();
    return p;
  };

  for (int mode : {0, 1, 2}) {
    const LambScalar sp = build_shared_dag(mode);
    ASSERT_TRUE(sp.Valid()) << "mode=" << mode;
    const LambScalar* sps[] = {&sp};
    auto ks = JitInt64Kernels::CompileStage(sps);
    ASSERT_TRUE(ks) << "mode=" << mode;
    ASSERT_TRUE(ks->WarmStageVariantForTest(0)) << "mode=" << mode;
    const auto pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opt = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_GE(count_label_prefix(pre.back(), "simd.hot.h"), 2U)
        << "mode=" << mode;
    if (mode == 0) {
      EXPECT_GE(count_inst_lines(pre.back(), " = fsub <"), 2U);
      EXPECT_GE(count_inst_lines(opt.back(), " = fsub <"), 2U);
    } else if (mode == 1) {
      EXPECT_EQ(count_inst_lines(pre.back(), "@llvm.sqrt."), 1U);
      EXPECT_EQ(count_inst_lines(opt.back(), "@llvm.sqrt."), 1U);
    } else {
      EXPECT_EQ(count_inst_lines(pre.back(), " = srem <"), 1U);
      EXPECT_EQ(count_inst_lines(opt.back(), " = srem <"), 1U);
    }
  }

  // Filter->project L3 selectivity cut must NOT split the SIMD cache key.
  const size_t cols01[] = {0, 1};
  const std::span<const size_t> cmap[] = {cols01, cols01};
  const LambScalar f_add({{kInput, 0},
                          {kInput, 1},
                          {kBinary, 0, 1, Op::kAdd},
                          {kImm, 0},
                          {kBinary, 2, 3, Op::kGreaterThan}},
                         {}, {}, {}, {0});
  const LambScalar p_add({{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, Op::kAdd}});
  const LambScalar* pa[] = {&p_add};
  const LambScalar* fa_frames[] = {&f_add, &p_add};
  StageProgram sp_add_cut = StageProgram::Build(&f_add, pa);
  std::vector<StageOpPlanHint> ahints(sp_add_cut.ops.size());
  for (size_t oi = 0; oi < sp_add_cut.ops.size(); ++oi) {
    if (sp_add_cut.ops[oi].kind == StageProgram::OpKind::kProject) {
      ahints[oi].extra_live_gprs = 32U;
    }
  }
  PlanStageRegions(sp_add_cut, fa_frames, {.op_hints = ahints});
  ASSERT_GE(sp_add_cut.regions.size(), 2U);
  auto ka_fused = JitInt64Kernels::CompileStage(pa, &f_add, cmap);
  auto ka_cut =
      JitInt64Kernels::CompileStage(pa, &f_add, cmap, {}, &sp_add_cut);
  ASSERT_TRUE(ka_fused);
  ASSERT_TRUE(ka_cut);
  EXPECT_TRUE(ka_cut->WasCacheHit());

  // Confirm stage_opt counters record non-zero facts and do NOT double-count
  // on CompileStage cache hits (deferred into the GetOrCompile miss lambda).
  auto read_stats = [&] {
    jit_detail::FlushJitStatsForTest();
    const auto stats_path =
        dump.dir /
        ("jit_stats-" + std::to_string(platform::GetPid()) + ".json");
    std::ifstream ifs(stats_path);
    return std::string((std::istreambuf_iterator<char>(ifs)),
                       std::istreambuf_iterator<char>());
  };
  const std::string body1 = read_stats();
  EXPECT_NE(body1.find("\"true_only_marked\":"), std::string::npos) << body1;
  EXPECT_EQ(body1.find("\"true_only_marked\":0"), std::string::npos) << body1;
  EXPECT_EQ(body1.find("\"pow2_hints\":0"), std::string::npos) << body1;
  EXPECT_EQ(body1.find("\"commuted\":0"), std::string::npos) << body1;
  const size_t pos1 = body1.find("\"stage_opt\":{");
  ASSERT_NE(pos1, std::string::npos);
  auto k_hit = JitInt64Kernels::CompileStage(projs);
  ASSERT_TRUE(k_hit);
  EXPECT_TRUE(k_hit->WasCacheHit());
  const std::string body2 = read_stats();
  const size_t pos2 = body2.find("\"stage_opt\":{");
  ASSERT_NE(pos2, std::string::npos);
  EXPECT_EQ(body2.substr(pos2), body1.substr(pos1));
}

TEST(JitTest, DivMagicFrameSlotSinksErrorsAndUsesPow2Simd) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  auto make_prog = [](bool is_mod) {
    LambScalar p;
    p.code = {
        {kInput, 0, 0, {}, ValueType::kInt64},
        {kFrameSlot, 0, 0, {}, ValueType::kInt64},
        LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kDivMagicI64, 0,
                                      0, ValueType::kInt64),
        is_mod ? LambScalar::Inst{kBinary, 0, 1, BinaryOperation::kModulo,
                                  ValueType::kInt64}
               : LambScalar::Inst{kCallBuiltin,
                                  0,
                                  1,
                                  {},
                                  ValueType::kInt64,
                                  {},
                                  ScalarFunctionId::kDiv,
                                  2},
    };
    p.SyncSlotCounts();
    return p;
  };
  constexpr size_t kN = 141;
  std::vector<int64_t> xs(kN);
  for (size_t i = 0; i < kN; ++i) {
    xs[i] = static_cast<int64_t>(i) * 13 - 700;
  }
  xs[0] = INT64_MIN;
  xs[1] = INT64_MAX;
  xs[2] = -1;
  xs[3] = 0;
  xs[4] = 1;
  xs[5] = -(int64_t{1} << 62);
  xs[6] = (int64_t{1} << 62) - 1;
  const LambScalar::Input in{xs.data(), nullptr};
  std::vector<int64_t> out_s(kN), out_v(kN);
  std::vector<uint64_t> nf_s((kN + 63) / 64), nf_v((kN + 63) / 64);

  for (const bool is_mod : {false, true}) {
    const LambScalar prog = make_prog(is_mod);
    ASSERT_TRUE(prog.Valid());
    const LambScalar* ps[] = {&prog};
    StageProgram sp = StageProgram::Build(nullptr, ps);
    PlanStageRegions(sp);
    ASSERT_TRUE(sp.rof_planned);

    IrDumpCapture dump_s;
    auto ks = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(WarmStage(ks));
    const auto pres_s =
        dump_s.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres_s.size(), 1U);
    const auto outer_s = ExtractIrFunction(pres_s[0], "tinylamb_scalar_stage");
    ASSERT_FALSE(outer_s.empty());
    EXPECT_EQ(AnalyzeNaturalLoops(outer_s).max_exits, 1U) << outer_s;

    IrDumpCapture dump_v;
    auto kv = JitInt64Kernels::CompileStage(prog, nullptr, {}, &sp);
    ASSERT_TRUE(WarmStage(kv));
    const auto pres_v =
        dump_v.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pres_v.size(), 1U);
    EXPECT_NE(pres_v[0].find("dm.pow2.t:"), std::string::npos);

    for (const int64_t d :
         {int64_t{2}, int64_t{4}, int64_t{8}, int64_t{1} << 62, int64_t{3},
          int64_t{-4}, int64_t{1}, INT64_MIN}) {
      std::array<int64_t, 3> frame{d, 0, 0};
      ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));
      std::fill(nf_s.begin(), nf_s.end(), ~0ULL);
      std::fill(nf_v.begin(), nf_v.end(), ~0ULL);
      ASSERT_EQ(ks->RunStage(&in, frame.data(), nullptr, kN, out_s.data(),
                             nf_s.data()),
                kN)
          << "d=" << d << " mod=" << is_mod;
      ASSERT_EQ(kv->RunStage(&in, frame.data(), nullptr, kN, out_v.data(),
                             nf_v.data()),
                kN)
          << "d=" << d << " mod=" << is_mod;
      for (size_t i = 0; i < kN; ++i) {
        const int64_t exp = is_mod ? (xs[i] % d) : (xs[i] / d);
        EXPECT_EQ(out_s[i], exp) << "scalar d=" << d << " i=" << i;
        EXPECT_EQ(out_v[i], exp) << "simd d=" << d << " i=" << i;
      }
      for (const uint64_t w : nf_s) EXPECT_EQ(w, 0ULL);
      for (const uint64_t w : nf_v) EXPECT_EQ(w, 0ULL);
    }

    // Division by 0 and INT64_MIN / -1 (or % -1) must report SQL error
    // (UINT64_MAX); d = -1 without INT64_MIN must succeed.
    for (const int64_t d : {int64_t{0}, int64_t{-1}}) {
      std::array<int64_t, 3> frame{d, 0, 0};
      ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));
      EXPECT_EQ(ks->RunStage(&in, frame.data(), nullptr, kN, out_s.data(),
                             nf_s.data()),
                UINT64_MAX)
          << "d=" << d << " mod=" << is_mod;
      EXPECT_EQ(kv->RunStage(&in, frame.data(), nullptr, kN, out_v.data(),
                             nf_v.data()),
                UINT64_MAX)
          << "d=" << d << " mod=" << is_mod;
    }
    {
      const LambScalar::Input in_no_min{xs.data() + 1, nullptr};
      std::array<int64_t, 3> frame{-1, 0, 0};
      ASSERT_TRUE(PopulateLambDerivedFrame(prog, frame));
      ASSERT_EQ(ks->RunStage(&in_no_min, frame.data(), nullptr, kN - 1,
                             out_s.data(), nf_s.data()),
                kN - 1);
      ASSERT_EQ(kv->RunStage(&in_no_min, frame.data(), nullptr, kN - 1,
                             out_v.data(), nf_v.data()),
                kN - 1);
      for (size_t i = 0; i < kN - 1; ++i) {
        const int64_t exp = is_mod ? 0 : -xs[i + 1];
        EXPECT_EQ(out_s[i], exp) << "scalar d=-1 i=" << i;
        EXPECT_EQ(out_v[i], exp) << "simd d=-1 i=" << i;
      }
    }
  }
}

TEST(JitTest, C9ZeroNullRmwAndBmScanAndL17SingleK5bReduce) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  IrDumpCapture dump;
  const LambScalar flt(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kGreaterThan}},
      {}, {}, {}, {0});
  const LambScalar prj(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {551});
  const LambScalar* ps[] = {&prj};
  StageProgram sp_f = StageProgram::Build(&flt, ps);
  PlanStageRegions(sp_f);
  auto kf_s = JitInt64Kernels::CompileStage(prj, &flt);
  auto kf_v = JitInt64Kernels::CompileStage(prj, &flt, {}, &sp_f);
  ASSERT_TRUE(kf_s);
  ASSERT_TRUE(kf_v);

  for (const char* ext : {".pre.ll", ".ll"}) {
    for (const auto& ir : dump.ReadMatching("tinylamb_scalar_stage-", ext)) {
      EXPECT_EQ(ir.find("bm.scan"), std::string::npos);
      EXPECT_EQ(ir.find("nb.z"), std::string::npos);
      EXPECT_EQ(ir.find("vn.z"), std::string::npos);
      EXPECT_EQ(ir.find("vn.hi"), std::string::npos);
    }
  }

  // Block 0: 19 passing (l10.mix, leaves cursor=19 unaligned);
  // Block 1: 64 passing (l10.all straddling word 0 -> word 1, cursor=83);
  // Block 2: 0 passing (l10.skip, cursor=83);
  // Tail [192..205): 13 rows, 7 passing (cursor=90, partial word 1).
  constexpr size_t kN = 205;
  std::vector<int64_t> fv(kN, 0), pv(kN, 0);
  std::vector<uint64_t> pnull((kN + 63) / 64, 0);
  for (size_t i = 0; i < kN; ++i) {
    pv[i] = static_cast<int64_t>(i) * 3;
    if (i % 5 == 0 || i == 64 || i == 127 || i == 204)
      pnull[i >> 6] |= uint64_t{1} << (i & 63U);
  }
  for (size_t i = 0; i < 19; ++i) fv[i * 3] = 1;
  for (size_t i = 64; i < 128; ++i) fv[i] = 1;
  for (size_t i = 192; i < kN; i += 2) fv[i] = 1;
  const LambScalar::Input fin{fv.data(), nullptr};
  const LambScalar::Input pin{pv.data(), pnull.data()};
  std::vector<uint32_t> id_sel(kN);
  std::iota(id_sel.begin(), id_sel.end(), 0U);
  std::vector<int64_t> out_s(kN, -1), out_v(kN, -1);
  std::vector<uint32_t> rows_s(kN, 0), rows_v(kN, 0);
  std::vector<uint64_t> nf_s(4, ~0ULL), nf_v(4, ~0ULL);

  // Pass an identity selection vector to `kf_s` so the scalar `stage_gen`
  // filtered `pending_null` path is exercised alongside dense SIMD `kf_v`.
  const uint64_t ms =
      kf_s->RunStage(&pin, nullptr, id_sel.data(), kN, out_s.data(),
                     nf_s.data(), &fin, nullptr, rows_s.data());
  const uint64_t mv = kf_v->RunStage(&pin, nullptr, nullptr, kN, out_v.data(),
                                     nf_v.data(), &fin, nullptr, rows_v.data());
  ASSERT_EQ(ms, 90U);
  ASSERT_EQ(mv, 90U);
  uint64_t exp_nf[2] = {0, 0};
  size_t k = 0;
  for (size_t i = 0; i < kN; ++i) {
    if (fv[i] <= 0) continue;
    EXPECT_EQ(rows_s[k], i);
    EXPECT_EQ(rows_v[k], i);
    const bool is_null = ((pnull[i >> 6] >> (i & 63U)) & 1U) != 0;
    if (is_null) {
      exp_nf[k >> 6] |= uint64_t{1} << (k & 63U);
    } else {
      EXPECT_EQ(out_s[k], pv[i] + 551);
      EXPECT_EQ(out_v[k], pv[i] + 551);
    }
    ++k;
  }
  EXPECT_EQ(nf_s[0], exp_nf[0]);
  EXPECT_EQ(nf_s[1], exp_nf[1]);
  EXPECT_EQ(nf_v[0], exp_nf[0]);
  EXPECT_EQ(nf_v[1], exp_nf[1]);

  // Unfiltered projection: `stage_hot` elides per-row null PHIs and zeroes
  // ceil(kN / 64) = 4 words without touching the trailing sentinel; `stage_gen`
  // flushes flat write-only null words across 64-row boundaries + tail.
  const auto pre_before_kp =
      dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  auto kp = JitInt64Kernels::CompileStage(prj);
  ASSERT_TRUE(WarmStage(kp));
  const auto pre_after_kp =
      dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  ASSERT_EQ(pre_after_kp.size(), pre_before_kp.size() + 1U);
  auto has_hot_loop = [](const std::string& ir) {
    return ir.find("simd.hot.b:") != std::string::npos;
  };
  auto has_hot_memset = [](const std::string& ir) {
    return ir.find("simd.hot.b:") != std::string::npos &&
           ir.find("@llvm.memset") != std::string::npos;
  };
  EXPECT_EQ(std::ranges::count_if(pre_before_kp, has_hot_memset), 0);
  EXPECT_EQ(std::ranges::count_if(pre_after_kp, has_hot_memset), 0);
  EXPECT_EQ(std::ranges::count_if(pre_after_kp, has_hot_loop),
            std::ranges::count_if(pre_before_kp, has_hot_loop) + 1);
  const LambScalar::Input pin_nn{pv.data(), nullptr};
  std::vector<int64_t> out_hot(kN, -1), out_hot_no_bm(kN, -1), out_warm(kN, -1),
      out_sel(kN, -1);
  std::vector<uint64_t> nf_hot(5, ~0ULL), nf_warm(5, ~0ULL), nf_sel(5, ~0ULL);
  ASSERT_EQ(kp->RunStage(&pin_nn, nullptr, nullptr, kN, out_hot.data(),
                         nf_hot.data()),
            kN);
  ASSERT_EQ(kp->RunStage(&pin_nn, nullptr, nullptr, kN, out_hot_no_bm.data(),
                         nullptr),
            kN);
  ASSERT_EQ(
      kp->RunStage(&pin, nullptr, nullptr, kN, out_warm.data(), nf_warm.data()),
      kN);
  ASSERT_EQ(kp->RunStage(&pin, nullptr, id_sel.data(), kN, out_sel.data(),
                         nf_sel.data()),
            kN);
  for (size_t w = 0; w < 4; ++w) {
    EXPECT_EQ(nf_hot[w], 0ULL);
    EXPECT_EQ(nf_warm[w], pnull[w]);
    EXPECT_EQ(nf_sel[w], pnull[w]);
  }
  EXPECT_EQ(nf_hot[4], ~0ULL);
  EXPECT_EQ(nf_warm[4], ~0ULL);
  EXPECT_EQ(nf_sel[4], ~0ULL);
  for (size_t i = 0; i < kN; ++i) {
    EXPECT_EQ(out_hot[i], pv[i] + 551);
    EXPECT_EQ(out_hot_no_bm[i], pv[i] + 551);
    if (((pnull[i >> 6] >> (i & 63U)) & 1U) == 0) {
      EXPECT_EQ(out_warm[i], pv[i] + 551);
      EXPECT_EQ(out_sel[i], pv[i] + 551);
    }
  }
}

TEST(JitTest, ExactAddInlineSignedZeroAndGroupAggLazyK5bPrefetchAndWeights) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Agg = JitStageAggKind;
  IrDumpCapture dump;

  // 1. EmitExactAdd handles ±0.0 inline in exact.zero without calling runtime.
  const JitGroupAggSpec exact_spec[] = {
      {.kind = Agg::kSumDouble, .lazy_exact_f64 = false, .needs_count = true}};
  auto ke = JitInt64Kernels::CompileGroupedAggStage(exact_spec);
  ASSERT_TRUE(ke);
  ExactF64Sum sums[3];
  AggStateBuf es(ke->AggLayout(), 3);
  for (size_t g = 0; g < 3; ++g) es.SetExact(g, 0, &sums[g]);
  const uint32_t zgids[] = {0, 0, 1, 1, 2, 2};
  const double zvals[] = {-0.0, -0.0, -0.0, 0.0, 0.0, -0.0};
  const int64_t* zcv[] = {reinterpret_cast<const int64_t*>(zvals)};
  ASSERT_EQ(RunGroupAgg(ke, zgids, 6, zcv, nullptr, es.data()), 6U);
  const auto ga_pres = dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  ASSERT_EQ(ga_pres.size(), 1U);
  bool saw_exact_zero = false;
  for (const auto& blk : ParseIrBlocks(ga_pres[0])) {
    if (blk.label.starts_with("exact.zero")) {
      saw_exact_zero = true;
      EXPECT_EQ(blk.body.find("@TinylambExactAddBits("), std::string::npos);
    }
  }
  EXPECT_TRUE(saw_exact_zero);
  EXPECT_TRUE(std::signbit(sums[0].Round()));
  EXPECT_FALSE(std::signbit(sums[1].Round()));
  EXPECT_FALSE(std::signbit(sums[2].Round()));

  // 2. Single-group K5b SIMD runs for lazy_exact_f64=true when pre-promoted,
  //    and falls back to inline TwoSum when unpromoted.
  IrDumpCapture lazy_dump;
  const JitGroupAggSpec lazy_spec[] = {{.kind = Agg::kSumDouble,
                                        .nullable = true,
                                        .lazy_exact_f64 = true,
                                        .needs_count = true}};
  auto kl = JitInt64Kernels::CompileGroupedAggStage(lazy_spec);
  ASSERT_TRUE(kl);

  constexpr size_t kM = 1300;
  std::vector<double> lv(kM);
  std::vector<uint64_t> ln((kM + 63) / 64, 0);
  ExactF64Sum lref, lgot;
  int64_t lcnt = 0;
  for (size_t i = 0; i < kM; ++i) {
    if (i % 11 == 0) {
      ln[i >> 6] |= uint64_t{1} << (i & 63U);
      lv[i] = 0.0;
      continue;
    }
    lv[i] = (i == 1050) ? 1e16 : (i == 1051 ? -1e16 : (i % 2 ? 0.1 : 0.2));
    lref.Add(lv[i]);
    ++lcnt;
  }
  AggStateBuf ls_prom(kl->AggLayout(), 1);
  ls_prom.SetExact(0, 0, &lgot);
  const int64_t* lcv[] = {reinterpret_cast<const int64_t*>(lv.data())};
  const uint64_t* lcn[] = {ln.data()};
  ASSERT_EQ(RunGroupAgg(kl, nullptr, kM, lcv, lcn, ls_prom.data()), kM);
  const auto lpres = lazy_dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  ASSERT_FALSE(lpres.empty());
  bool saw_k5b_go = false, saw_win3 = false;
  for (const auto& ir : lpres) {
    saw_k5b_go |= ir.find("ga.k5b.go:") != std::string::npos;
    saw_win3 |= ir.find("@TinylambExactAddWindow3(") != std::string::npos;
  }
  EXPECT_TRUE(saw_k5b_go);
  EXPECT_TRUE(saw_win3);
  EXPECT_EQ(ls_prom.Tag(0, 0), 5U);
  EXPECT_EQ(ls_prom.Count(0, 0), lcnt);
  EXPECT_EQ(std::bit_cast<uint64_t>(lgot.Round()),
            std::bit_cast<uint64_t>(lref.Round()));

  AggStateBuf ls_inl(kl->AggLayout(), 1);
  const double exact_inl[] = {1.0, 2.0, 4.0, 8.0};
  const int64_t* icv[] = {reinterpret_cast<const int64_t*>(exact_inl)};
  const uint64_t zero_null = 0;
  const uint64_t* icn[] = {&zero_null};
  ASSERT_EQ(RunGroupAgg(kl, nullptr, 4, icv, icn, ls_inl.data()), 4U);
  EXPECT_DOUBLE_EQ(ls_inl.F64(0, 0), 15.0);
  EXPECT_EQ(ls_inl.Count(0, 0), 4);

  AggStateBuf ls_rej(kl->AggLayout(), 1);
  const double inexact_inl[] = {0.1, 0.2};
  const int64_t* rcv[] = {reinterpret_cast<const int64_t*>(inexact_inl)};
  EXPECT_EQ(RunGroupAgg(kl, nullptr, 2, rcv, icn, ls_rej.data()), 1U);

  // 3. unit_weight unswitching (loop.w) and state_bytes <= L2 vs > L2.
  IrDumpCapture w_dump;
  const JitGroupAggSpec w_specs[] = {
      {.kind = Agg::kSumInt64, .needs_count = true},
      {.kind = Agg::kCountStar},
  };
  auto kw = JitInt64Kernels::CompileGroupedAggStage(w_specs);
  ASSERT_TRUE(kw);
  ASSERT_TRUE(WarmGroupAgg(kw, /*dense=*/false, /*single=*/false,
                           /*weighted=*/true));
  const auto wpres = w_dump.ReadMatching("tinylamb_group_agg-", ".pre.ll");
  ASSERT_EQ(wpres.size(), 1U);
  EXPECT_NE(wpres[0].find("loop.w:"), std::string::npos);

  constexpr size_t kW = 32;
  std::vector<uint32_t> wgids(kW);
  std::vector<int64_t> wvals(kW);
  for (size_t i = 0; i < kW; ++i) {
    wgids[i] = static_cast<uint32_t>(i & 3U);
    wvals[i] = static_cast<int64_t>(i) - 10;
  }
  const int64_t* wcv[] = {wvals.data(), nullptr};
  for (const size_t sb : {size_t{0}, TileSizingOptions::kDefaultL2PerCoreBytes,
                          TileSizingOptions::kDefaultL2PerCoreBytes * 2}) {
    AggStateBuf ws(kw->AggLayout(), 4);
    ASSERT_EQ(RunGroupAgg(kw, wgids.data(), kW, wcv, nullptr, ws.data(),
                          nullptr, 0, nullptr,
                          JitInt64Kernels::GroupedAggEncoding::kExpanded, sb),
              kW);
    for (size_t g = 0; g < 4; ++g) {
      int64_t exp = 0;
      for (size_t i = g; i < kW; i += 4) exp += wvals[i];
      EXPECT_EQ(ws.IntTotal(g, 0), exp);
      EXPECT_EQ(ws.Count(g, 1), 8);
    }
  }
  const uint32_t rgids[] = {0, 1};
  const int64_t rvals[] = {7, -3};
  const uint32_t rmult[] = {5, 4};
  const int64_t* rcv2[] = {rvals, nullptr};
  AggStateBuf rs(kw->AggLayout(), 2);
  ASSERT_EQ(
      RunGroupAgg(kw, rgids, 2, rcv2, nullptr, rs.data(), nullptr, 0, rmult,
                  JitInt64Kernels::GroupedAggEncoding::kRepresentatives),
      2U);
  EXPECT_EQ(rs.IntTotal(0, 0), 35);
  EXPECT_EQ(rs.IntTotal(1, 0), -12);
  EXPECT_EQ(rs.Count(0, 1), 5);
  EXPECT_EQ(rs.Count(1, 1), 4);
}

TEST(JitTest, M10SlabMemoryManagerWxCoalesceExhaustionAndSmallPic) {
  if (!JitInt64Kernels::Available()) {
    const jit_detail::ScopedJitSlabCapForTest cap(0);
    EXPECT_EQ(jit_detail::GetJitSlabStatsForTest().capacity_bytes, 0U);
    return;
  }
  using enum LambScalar::Kind;
  auto& cache = jit_detail::JitCacheRegistry::Global();
  auto& budget = ProcessMemoryBudget::Global();
  DrainBackgroundTasksForTest();
  (void)cache.Reclaim(SIZE_MAX);

  // Warm the singleton engine before recording baseline, then clear cache.
  const JitGroupAggSpec ga1[] = {{.kind = JitStageAggKind::kCountStar}};
  const JitGroupAggSpec ga2[] = {{.kind = JitStageAggKind::kCountStar},
                                 {.kind = JitStageAggKind::kCountStar}};
  const JitGroupAggSpec ga3[] = {{.kind = JitStageAggKind::kCountStar},
                                 {.kind = JitStageAggKind::kCountStar},
                                 {.kind = JitStageAggKind::kCountStar}};
  ASSERT_TRUE(WarmGroupAgg(JitInt64Kernels::CompileGroupedAggStage(ga1)));
  (void)cache.Reclaim(SIZE_MAX);

  const auto s0 = jit_detail::GetJitSlabStatsForTest();
  ASSERT_NE(s0.base, 0U);
  ASSERT_GT(s0.page_size, 0U);
  EXPECT_EQ(s0.page_size & (s0.page_size - 1U), 0U);
  EXPECT_GT(s0.capacity_bytes, 0U);
  EXPECT_LE(s0.capacity_bytes, (size_t{2} << 30) - (size_t{64} << 20));
  ASSERT_EQ(s0.committed_bytes, 0U);
  ASSERT_EQ(s0.live_span_count, 0U);
  ASSERT_EQ(s0.free_span_count, 1U);
  const size_t baseline_used = budget.ColumnarUsed();

#ifdef __linux__
  auto scan_slab_maps = [&](bool* saw_rx, bool* saw_wx, bool* saw_non_none) {
    *saw_rx = false;
    *saw_wx = false;
    *saw_non_none = false;
    const uintptr_t slab_lo = s0.base;
    const uintptr_t slab_hi = s0.base + s0.capacity_bytes;
    std::ifstream maps("/proc/self/maps");
    std::string line;
    while (std::getline(maps, line)) {
      const size_t dash = line.find('-');
      const size_t sp = line.find(' ', dash == std::string::npos ? 0 : dash);
      if (dash == std::string::npos || sp == std::string::npos ||
          sp + 4 > line.size()) {
        continue;
      }
      const auto lo = static_cast<uintptr_t>(
          std::stoull(line.substr(0, dash), nullptr, 16));
      const auto hi = static_cast<uintptr_t>(
          std::stoull(line.substr(dash + 1, sp - dash - 1), nullptr, 16));
      if (hi <= slab_lo || lo >= slab_hi) continue;
      const std::string_view perms(line.data() + sp + 1, 3);
      if (perms[1] == 'w' && perms[2] == 'x') *saw_wx = true;
      if (perms == "r-x") *saw_rx = true;
      if (perms != "---") *saw_non_none = true;
    }
  };
#endif

  // 1. Exact page-level kColumnar billing, strict W^X, and hole coalescing.
  {
    auto k1 = JitInt64Kernels::CompileGroupedAggStage(ga1);
    auto k2 = JitInt64Kernels::CompileGroupedAggStage(ga2);
    auto k3 = JitInt64Kernels::CompileGroupedAggStage(ga3);
    ASSERT_TRUE(WarmGroupAgg(k1) && WarmGroupAgg(k2) && WarmGroupAgg(k3));
    const auto s3 = jit_detail::GetJitSlabStatsForTest();
    EXPECT_GT(s3.committed_bytes, 0U);
    EXPECT_EQ(s3.committed_bytes % s0.page_size, 0U);
    EXPECT_EQ(s3.live_span_count, 3U);
    EXPECT_EQ(s3.free_span_count, 1U);
    EXPECT_EQ(budget.ColumnarUsed() - baseline_used, s3.committed_bytes);
    EXPECT_EQ(cache.TotalCachedBytes() - cache.IdlePoolBytes(),
              s3.committed_bytes);

#ifdef __linux__
    bool saw_rx = false, saw_wx = false, saw_non_none = false;
    scan_slab_maps(&saw_rx, &saw_wx, &saw_non_none);
    EXPECT_TRUE(saw_rx);
    EXPECT_FALSE(saw_wx);
#endif

    // Evict cache entries while keeping k1/k2/k3 pinned by local handles.
    (void)cache.Reclaim(SIZE_MAX);
    EXPECT_EQ(jit_detail::GetJitSlabStatsForTest().live_span_count, 3U);

    // Freeing the middle span creates an interior hole.
    k2.reset();
    const auto s_hole = jit_detail::GetJitSlabStatsForTest();
    EXPECT_EQ(s_hole.live_span_count, 2U);
    EXPECT_EQ(s_hole.free_span_count, 2U);
    EXPECT_EQ(budget.ColumnarUsed() - baseline_used, s_hole.committed_bytes);

    // Freeing k1 and k3 coalesces all spans back into a single free span.
    k1.reset();
    k3.reset();
  }
  const auto s_after = jit_detail::GetJitSlabStatsForTest();
  EXPECT_EQ(s_after.committed_bytes, 0U);
  EXPECT_EQ(s_after.live_span_count, 0U);
  EXPECT_EQ(s_after.free_span_count, 1U);
  EXPECT_EQ(budget.ColumnarUsed(), baseline_used);
#ifdef __linux__
  {
    bool saw_rx = false, saw_wx = false, saw_non_none = false;
    scan_slab_maps(&saw_rx, &saw_wx, &saw_non_none);
    EXPECT_FALSE(saw_wx);
    EXPECT_FALSE(saw_non_none);
  }
#endif

  // 2. Graceful exhaustion when pinned, and reclaim-and-retry when unpinned.
  const LambScalar p_a(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {11111});
  const LambScalar p_b(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {22222});
  size_t one_stage_bytes = 0;
  {
    auto ka = JitInt64Kernels::CompileStage(p_a);
    ASSERT_TRUE(WarmStage(ka));
    const auto sa = jit_detail::GetJitSlabStatsForTest();
    one_stage_bytes = sa.committed_bytes;
    ASSERT_GT(one_stage_bytes, 0U);
    {
      const jit_detail::ScopedJitSlabCapForTest cap(one_stage_bytes);
      auto kb_fail = JitInt64Kernels::CompileStage(p_b);
      ASSERT_TRUE(kb_fail.has_value());
      const size_t used_with_recipe = budget.ColumnarUsed();
      EXPECT_FALSE(WarmStage(kb_fail));
      EXPECT_GT(jit_detail::GetJitSlabStatsForTest().exhaustion_count,
                sa.exhaustion_count);
      EXPECT_EQ(jit_detail::GetJitSlabStatsForTest().committed_bytes,
                one_stage_bytes);
      EXPECT_EQ(budget.ColumnarUsed(), used_with_recipe);
      EXPECT_TRUE(JitInt64Kernels::LookupStage(p_a).has_value());
    }
    const int64_t x = 7;
    int64_t y = 0;
    uint64_t nf = 1;
    const LambScalar::Input in{&x, nullptr};
    ASSERT_EQ(ka->RunStage(&in, nullptr, nullptr, 1, &y, &nf), 1U);
    EXPECT_EQ(y, 11118);
  }
  // p_a is now unpinned (cache-only); compiling equal-sized p_b under the same
  // slab cap reclaims p_a outside link_mu_ and succeeds on retry.
  {
    const jit_detail::ScopedJitSlabCapForTest cap(one_stage_bytes);
    auto kb = JitInt64Kernels::CompileStage(p_b);
    ASSERT_TRUE(WarmStage(kb));
    EXPECT_FALSE(JitInt64Kernels::LookupStage(p_a).has_value());
    const int64_t x = 7;
    int64_t y = 0;
    uint64_t nf = 1;
    const LambScalar::Input in{&x, nullptr};
    ASSERT_EQ(kb->RunStage(&in, nullptr, nullptr, 1, &y, &nf), 1U);
    EXPECT_EQ(y, 22229);
  }
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  {
    const jit_detail::ScopedJitSlabCapForTest cap(0);
    auto ka_fail = JitInt64Kernels::CompileStage(p_a);
    EXPECT_FALSE(WarmStage(ka_fail));
  }
  EXPECT_TRUE(WarmStage(JitInt64Kernels::CompileStage(p_a)));

  // 3. CodeModel::Small + Reloc::PIC_: no .ltext in emitted .o, and external
  // absoluteSymbols runtime helper (TinylambCompareText) links via GOT/PLT.
  {
    IrDumpCapture dump;
    const LambScalar like_prog{
        {{kInput, 0, 0, {}, ValueType::kVarChar},
         {kInput, 1, 0, {}, ValueType::kVarChar},
         {kBinary, 0, 1, BinaryOperation::kLike, ValueType::kInt64}}};
    auto kl = JitInt64Kernels::CompileStage(like_prog);
    ASSERT_TRUE(WarmStage(kl));
    const auto objs = dump.ReadMatching("tinylamb_scalar_stage-", ".o");
    ASSERT_EQ(objs.size(), 1U);
    EXPECT_NE(objs[0].find(".text"), std::string::npos);
    EXPECT_EQ(objs[0].find(".ltext"), std::string::npos);

    const StringSlice texts[] = {StringSlice::MakeInline("hello"),
                                 StringSlice::MakeInline("world")};
    const StringSlice pats[] = {StringSlice::MakeInline("h%o"),
                                StringSlice::MakeInline("h%o")};
    const LambScalar::Input ins[] = {{texts, nullptr}, {pats, nullptr}};
    int64_t out[2]{-1, -1};
    uint64_t nf = ~0ULL;
    ASSERT_EQ(kl->RunStage(ins, nullptr, nullptr, 2, out, &nf), 2U);
    EXPECT_EQ(out[0], 1);
    EXPECT_EQ(out[1], 0);
    EXPECT_EQ(nf, 0ULL);
  }

  (void)cache.Reclaim(SIZE_MAX);
  EXPECT_EQ(jit_detail::GetJitSlabStatsForTest().committed_bytes, 0U);
  EXPECT_EQ(budget.ColumnarUsed(), baseline_used);
}

TEST(JitTest, SimdMulOverflowOutlinedTailSpecialDivAndNonInterleavedSingleAgg) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using DK = LambScalar::DerivedKind;
  using VT = ValueType;
  using Agg = JitStageAggKind;

  // 1. SIMD INT64 kMultiply overflow via EmitSignedMulHi64Vec (plus NULL mask
  // and overflow in the RunStageTierC0 <64-row tail).
  const LambScalar mul_prog(
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, BinaryOperation::kMultiply}});
  const LambScalar* mps[] = {&mul_prog};
  StageProgram msp = StageProgram::Build(nullptr, mps);
  PlanStageRegions(msp);
  auto km = JitInt64Kernels::CompileStage(mul_prog, nullptr, {}, &msp);
  ASSERT_TRUE(km);

  constexpr size_t kN = 65;
  std::vector<int64_t> a(kN, 2), b(kN, 3), out(kN, 0);
  std::vector<uint64_t> nf((kN + 63U) / 64U, ~0ULL);
  a[0] = INT64_MIN;
  b[0] = 1;
  a[1] = INT64_MIN;
  b[1] = 0;
  a[2] = INT64_MAX;
  b[2] = -1;
  a[3] = -(int64_t{1} << 32);
  b[3] = int64_t{1} << 31;  // exact INT64_MIN, no overflow
  a[4] = 0x1'0000'0001LL;
  b[4] = 0x7FFF'FFFFLL;  // cross-32-bit carry, no overflow
  a[5] = -0x1'0000'0001LL;
  b[5] = -0x7FFF'FFFFLL;
  a[64] = -7;
  b[64] = 9;
  const LambScalar::Input mins[] = {{a.data(), nullptr}, {b.data(), nullptr}};

  ASSERT_EQ(km->RunStage(mins, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ(out[0], INT64_MIN);
  EXPECT_EQ(out[1], 0);
  EXPECT_EQ(out[2], -INT64_MAX);
  EXPECT_EQ(out[3], INT64_MIN);
  EXPECT_EQ(out[4], 0x1'0000'0001LL * 0x7FFF'FFFFLL);
  EXPECT_EQ(out[5], 0x1'0000'0001LL * 0x7FFF'FFFFLL);
  EXPECT_EQ(out[64], -63);
  EXPECT_EQ(nf[0], 0ULL);
  EXPECT_EQ(nf[1], 0ULL);

  for (const auto [oa, ob] : std::array<std::pair<int64_t, int64_t>, 4>{
           {{INT64_MIN, -1},
            {INT64_MAX, 2},
            {int64_t{1} << 32, int64_t{1} << 31},
            {INT64_MIN, INT64_MIN}}}) {
    auto aa = a;
    auto bb = b;
    aa[7] = oa;
    bb[7] = ob;
    const LambScalar::Input oin[] = {{aa.data(), nullptr},
                                     {bb.data(), nullptr}};
    EXPECT_EQ(km->RunStage(oin, nullptr, nullptr, kN, out.data(), nf.data()),
              UINT64_MAX)
        << oa << "*" << ob;

    // Masking the overflowing lane as NULL suppresses the error (kDenseWarm).
    const std::array<uint64_t, 2> nmask{uint64_t{1} << 7U, 0ULL};
    const LambScalar::Input nin[] = {{aa.data(), nmask.data()},
                                     {bb.data(), nullptr}};
    std::fill(nf.begin(), nf.end(), ~0ULL);
    ASSERT_EQ(km->RunStage(nin, nullptr, nullptr, kN, out.data(), nf.data()),
              kN);
    EXPECT_EQ(nf[0], uint64_t{1} << 7U);
    EXPECT_EQ(nf[1], 0ULL);
  }
  {
    // Overflow solely inside the outlined <64-row tail returns UINT64_MAX.
    auto aa = a;
    auto bb = b;
    aa[64] = INT64_MIN;
    bb[64] = -1;
    const LambScalar::Input tin[] = {{aa.data(), nullptr},
                                     {bb.data(), nullptr}};
    EXPECT_EQ(km->RunStage(tin, nullptr, nullptr, kN, out.data(), nf.data()),
              UINT64_MAX);
  }

  // 2. kDivMagicI64 special divisors routed to RunStageTierC0 from start=0:
  // d=0 on all-NULL must NOT fail eagerly; d=-1 across 130 rows (>2 words)
  // and nullable d=-7 across 130 rows (kSingleWarm + RunStageTierC0 tail).
  LambScalar div_prog(
      {{kInput, 0},
       {kFrameSlot, 0},
       LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 0, 0, VT::kInt64),
       LambScalar::Inst{
           kCallBuiltin, 0, 1, {}, VT::kInt64, {}, ScalarFunctionId::kDiv, 2}});
  div_prog.SyncSlotCounts();
  ASSERT_TRUE(div_prog.Valid());
  const LambScalar* dps[] = {&div_prog};
  StageProgram dsp = StageProgram::Build(nullptr, dps);
  PlanStageRegions(dsp);
  auto kd = JitInt64Kernels::CompileStage(div_prog, nullptr, {}, &dsp);
  ASSERT_TRUE(kd);

  constexpr size_t kM = 130;
  std::vector<int64_t> dx(kM), dout(kM, 0);
  for (size_t i = 0; i < kM; ++i) dx[i] = static_cast<int64_t>(i) * 13 - 500;
  std::vector<uint64_t> dnf((kM + 63U) / 64U, 0);
  const std::array<uint64_t, 3> all_null{~0ULL, ~0ULL, 0b11ULL};
  std::array<int64_t, 3> f0{0, 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(div_prog, f0));
  const LambScalar::Input din_null{dx.data(), all_null.data()};
  ASSERT_EQ(
      kd->RunStage(&din_null, f0.data(), nullptr, kM, dout.data(), dnf.data()),
      kM);
  EXPECT_EQ(dnf[0], ~0ULL);
  EXPECT_EQ(dnf[1], ~0ULL);
  EXPECT_EQ(dnf[2], 0b11ULL);

  std::array<int64_t, 3> fm1{-1, 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(div_prog, fm1));
  const LambScalar::Input din_nn{dx.data(), nullptr};
  std::fill(dnf.begin(), dnf.end(), ~0ULL);
  ASSERT_EQ(
      kd->RunStage(&din_nn, fm1.data(), nullptr, kM, dout.data(), dnf.data()),
      kM);
  for (size_t i = 0; i < kM; ++i) EXPECT_EQ(dout[i], -dx[i]);
  EXPECT_EQ(dnf[0], 0ULL);
  EXPECT_EQ(dnf[1], 0ULL);
  EXPECT_EQ(dnf[2], 0ULL);

  std::array<int64_t, 3> fm7{-7, 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(div_prog, fm7));
  const std::array<uint64_t, 3> sparse_null{uint64_t{1} << 63U, 1ULL, 0b10ULL};
  const LambScalar::Input din_sp{dx.data(), sparse_null.data()};
  std::fill(dnf.begin(), dnf.end(), ~0ULL);
  ASSERT_EQ(
      kd->RunStage(&din_sp, fm7.data(), nullptr, kM, dout.data(), dnf.data()),
      kM);
  EXPECT_EQ(dnf[0], sparse_null[0]);
  EXPECT_EQ(dnf[1], sparse_null[1]);
  EXPECT_EQ(dnf[2], sparse_null[2]);
  for (size_t i = 0; i < kM; ++i) {
    if (((sparse_null[i >> 6U] >> (i & 63U)) & 1ULL) == 0ULL) {
      EXPECT_EQ(dout[i], dx[i] / -7) << "i=" << i;
    }
  }

  // 3. EmitGroupedAggStage single-group path with non_cs_count == 3
  // (enable_single && !interleave: exercises ti.s1 == -1 and ti.h1 == -1, incl.
  // K5a overflow).
  const std::vector<JitGroupAggSpec> s3 = {
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1, .nullable = true},
      {.kind = Agg::kMinInt64, .meta_kind_byte = 1, .nullable = true},
      {.kind = Agg::kMaxInt64, .meta_kind_byte = 1, .nullable = true},
  };
  auto k3 = JitInt64Kernels::CompileGroupedAggStage(s3);
  ASSERT_TRUE(k3);
  const std::array<int64_t, 5> gv{INT64_MAX, 10, -5, 1, -20};
  const uint64_t gn = 0b00100ULL;
  const std::array<uint32_t, 5> gg{0, 0, 0, 0, 0};
  const int64_t* gcv[3] = {gv.data(), gv.data(), gv.data()};
  const uint64_t* gcn[3] = {&gn, &gn, &gn};
  AggStateBuf ref(k3->AggLayout(), 1), got(k3->AggLayout(), 1);
  ASSERT_EQ(RunGroupAgg(k3, gg.data(), 5, gcv, gcn, ref.data()), 5U);
  ASSERT_EQ(RunGroupAgg(k3, nullptr, 5, gcv, gcn, got.data()), 5U);
  EXPECT_EQ(got.words, ref.words);
}

TEST(JitTest, R4bWasCacheHitAndNonCompilingLookups) {
  using enum LambScalar::Kind;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;
  const LambScalar stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {44556677});
  const JitGroupAggSpec ga_specs[] = {
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kMaxInt64,
       .meta_kind_byte = 1,
       .nullable = false},
      {.kind = JitStageAggKind::kMinInt64,
       .meta_kind_byte = 1,
       .nullable = true},
  };
  const std::vector<JitGroupAggSpec> too_many(
      33, JitGroupAggSpec{.kind = JitStageAggKind::kCountStar});

  EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage({}).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(too_many).has_value());
  if (!JitInt64Kernels::Available()) {
    EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
    return;
  }

  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const uint64_t c0 = jit_detail::TotalJitCompilesForTest();

  EXPECT_FALSE(JitInt64Kernels::LookupStage(stage).has_value());
  EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c0);

  auto s_cold = JitInt64Kernels::CompileStage(stage);
  auto g_cold = JitInt64Kernels::CompileGroupedAggStage(ga_specs);
  ASSERT_TRUE(WarmStage(s_cold));
  ASSERT_TRUE(WarmGroupAgg(g_cold));
  EXPECT_FALSE(s_cold->WasCacheHit());
  EXPECT_FALSE(g_cold->WasCacheHit());
  const uint64_t c1 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(c1 - c0, 2U);

  auto s_look = JitInt64Kernels::LookupStage(stage);
  auto s_warm = JitInt64Kernels::CompileStage(stage);
  auto g_look = JitInt64Kernels::LookupGroupedAggStage(ga_specs);
  auto g_warm = JitInt64Kernels::CompileGroupedAggStage(ga_specs);
  ASSERT_TRUE(s_look && s_warm && g_look && g_warm);
  EXPECT_TRUE(s_look->WasCacheHit());
  EXPECT_TRUE(s_warm->WasCacheHit());
  EXPECT_TRUE(g_look->WasCacheHit());
  EXPECT_TRUE(g_warm->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c1);

  // Move preserves per-handle WasCacheHit without mutating the cold one.
  const double g_cold_ms = g_cold->CompileMilliseconds();
  JitInt64Kernels s_moved = std::move(*s_look);
  JitInt64Kernels g_moved = std::move(*g_cold);
  EXPECT_TRUE(s_moved.WasCacheHit());
  EXPECT_FALSE(g_moved.WasCacheHit());
  EXPECT_FALSE(s_cold->WasCacheHit());
  EXPECT_EQ(s_warm->CompileMilliseconds(), s_cold->CompileMilliseconds());
  EXPECT_EQ(g_warm->CompileMilliseconds(), g_cold_ms);

  // Tier isolation: Lookup does not hit a different tier or trigger compile.
  const Tier alt =
      jit_detail::ResolveJitCompileTier(Tier::kTierA) == Tier::kTierD
          ? Tier::kTierA
          : Tier::kTierD;
  {
    const ScopedTier scoped(alt);
    EXPECT_FALSE(JitInt64Kernels::LookupGroupedAggStage(ga_specs).has_value());
  }
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c1);
}

TEST(JitTest, K12FlatAoS16ProbeAndSwissGroup16) {
  ProbeFlatAoS16Batch(nullptr, 0, nullptr, nullptr, 0, 0, 0, nullptr);

  const int64_t inserted[] = {0,
                              -1,
                              std::numeric_limits<int64_t>::min(),
                              std::numeric_limits<int64_t>::max(),
                              42,
                              -99999};
  auto run_case = [&](size_t cap) {
    const size_t mask = cap - 1U;
    std::vector<FlatAoS16Slot> table(cap);
    for (size_t i = 0; i < std::size(inserted); ++i) {
      size_t pos = HashSpec::Bucket(HashInt64(inserted[i]), mask);
      while (table[pos].head != FlatAoS16Slot::kEmpty) pos = (pos + 1U) & mask;
      table[pos] = {.key = inserted[i], .head = i + 100U};
    }
    std::vector<int64_t> col = {
        777,         inserted[0], inserted[1], inserted[2], inserted[3],
        inserted[4], inserted[5], 123456,      -2,          99,
        100,         101,         102,         inserted[2]};
    std::vector<size_t> out(col.size() - 1U, 0);
    std::vector<uint64_t> hashes(col.size() - 1U, 0);
    HashInt64Batch(col.data() + 1, hashes.size(), hashes.data());
    std::vector<size_t> out_pre(hashes.size(), 0);

    ProbeFlatAoS16Batch(table.data(), mask, col.data(), nullptr, /*base=*/1,
                        /*begin=*/0, out.size(), out.data());
    ProbeFlatAoS16Batch(table.data(), mask, col.data(), nullptr, /*base=*/1,
                        /*begin=*/0, out_pre.size(), out_pre.data(),
                        hashes.data());

    EXPECT_EQ(out, out_pre);
    for (size_t i = 0; i < std::size(inserted); ++i) {
      EXPECT_EQ(out[i], i + 100U);
    }
    for (size_t i = 6; i < 12; ++i) EXPECT_EQ(out[i], SIZE_MAX);
    EXPECT_EQ(out[12], 102U);

    const uint32_t sel[] = {99, 6, 2, 0, 12};
    const uint64_t sel_h[] = {HashInt64(col[1 + 6]), HashInt64(col[1 + 2]),
                              HashInt64(col[1 + 0]), HashInt64(col[1 + 12])};
    size_t sout[4]{};
    size_t sout_pre[4]{};
    ProbeFlatAoS16Batch(table.data(), mask, col.data(), sel, /*base=*/1,
                        /*begin=*/1, 4, sout);
    ProbeFlatAoS16Batch(table.data(), mask, col.data(), sel, /*base=*/1,
                        /*begin=*/1, 4, sout_pre, sel_h);
    EXPECT_EQ(sout[0], SIZE_MAX);
    EXPECT_EQ(sout[1], 102U);
    EXPECT_EQ(sout[2], 100U);
    EXPECT_EQ(sout[3], 102U);
    for (size_t i = 0; i < 4; ++i) EXPECT_EQ(sout[i], sout_pre[i]);
  };
  run_case(8);     // direct path (mask < 4095)
  run_case(4096);  // 8-slot prefetch ring (mask == 4095)

  // Full table wrap-around terminates cleanly with SIZE_MAX.
  const FlatAoS16Slot full[2] = {{.key = 1, .head = 0}, {.key = 2, .head = 1}};
  EXPECT_EQ(ProbeFlatAoS16One(full, 1, HashInt64(3), 3), SIZE_MAX);

  std::array<uint8_t, SwissGroup16::kWidth> ctrl{};
  ctrl.fill(SwissGroup16::kEmpty);
  ctrl[0] = 0x2AU;
  ctrl[3] = 0x55U;
  ctrl[7] = 0x2AU;
  ctrl[15] = 0x2AU;
  EXPECT_EQ(SwissGroup16::MatchTag(ctrl.data(), 0x2AU),
            static_cast<uint16_t>((1U << 0) | (1U << 7) | (1U << 15)));
  EXPECT_EQ(SwissGroup16::MatchTag(ctrl.data(), 0x00U), 0U);
  EXPECT_EQ(SwissGroup16::MatchEmpty(ctrl.data()),
            static_cast<uint16_t>(
                0xFFFFU & ~((1U << 0) | (1U << 3) | (1U << 7) | (1U << 15))));
}

TEST(JitTest, ProbeFlatAoS16BatchDirectAndPrefetchRingZeroLlvm) {
  DrainBackgroundTasksForTest();
  const uint64_t compiles_before = jit_detail::TotalJitCompilesForTest();
  // count == 0 must never dereference any pointer.
  ProbeFlatAoS16Batch(nullptr, 0, nullptr, nullptr, 0, 0, 0, nullptr);

  auto ref_probe = [](const std::vector<FlatAoS16Slot>& slots, size_t mask,
                      int64_t needle) -> size_t {
    const size_t start = HashSpec::Bucket(HashInt64(needle), mask);
    size_t pos = start;
    do {
      if (slots[pos].head == FlatAoS16Slot::kEmpty) return SIZE_MAX;
      if (slots[pos].key == needle) return static_cast<size_t>(slots[pos].head);
      pos = (pos + 1U) & mask;
    } while (pos != start);
    return SIZE_MAX;
  };

  for (const size_t cap : {size_t{4}, size_t{4096}}) {
    const size_t mask = cap - 1U;
    std::vector<FlatAoS16Slot> slots(cap);
    auto insert = [&](int64_t k, size_t head) {
      size_t pos = HashSpec::Bucket(HashInt64(k), mask);
      while (slots[pos].head != FlatAoS16Slot::kEmpty) {
        pos = (pos + 1U) & mask;
      }
      slots[pos] = {.key = k, .head = head};
    };
    insert(INT64_MIN, 101);
    insert(INT64_MAX, 202);
    insert(0, 303);
    if (cap == 4096) {
      insert(-1, 404);
      for (int64_t i = 1; i <= 2000; ++i) {
        insert(i * 17 - 5000, static_cast<size_t>(1000 + i));
      }
    }

    constexpr size_t kBase = 3;
    constexpr size_t kBegin = 2;
    std::vector<int64_t> col(kBase + 80, 999999);
    col[kBase + 0] = INT64_MIN;
    col[kBase + 1] = INT64_MAX;
    col[kBase + 2] = 0;
    col[kBase + 3] = -1;
    for (size_t i = 4; i < 80; ++i) {
      col[kBase + i] = (i % 3 == 0) ? (static_cast<int64_t>(i) * 17 - 5000)
                                    : (static_cast<int64_t>(i) * 13 + 777777);
    }
    std::vector<uint32_t> sel(80);
    for (size_t i = 0; i < sel.size(); ++i) {
      sel[i] = static_cast<uint32_t>((i * 7U + 3U) % 80U);
    }

    for (const size_t n : {size_t{1}, size_t{7}, size_t{8}, size_t{9},
                           size_t{16}, size_t{17}, size_t{65}}) {
      std::vector<size_t> out_dense(n, 0xDEAD);
      std::vector<size_t> out_sel(n, 0xDEAD);

      ProbeFlatAoS16Batch(slots.data(), mask, col.data(), nullptr, kBase,
                          kBegin, n, out_dense.data());
      ProbeFlatAoS16Batch(slots.data(), mask, col.data(), sel.data(), kBase,
                          kBegin, n, out_sel.data());

      for (size_t i = 0; i < n; ++i) {
        EXPECT_EQ(out_dense[i], ref_probe(slots, mask, col[kBase + kBegin + i]))
            << "cap=" << cap << " n=" << n << " i=" << i;
        EXPECT_EQ(out_sel[i],
                  ref_probe(slots, mask, col[kBase + sel[kBegin + i]]))
            << "cap=" << cap << " n=" << n << " i=" << i;
      }
    }
  }

  // Full table terminates after one cycle with SIZE_MAX for a missing key.
  const std::array<FlatAoS16Slot, 4> full_slots{{{.key = 1, .head = 10},
                                                 {.key = 2, .head = 20},
                                                 {.key = 3, .head = 30},
                                                 {.key = 4, .head = 40}}};
  const std::array<int64_t, 2> probe_keys{3, 99};
  std::array<size_t, 2> full_out{0, 0};
  ProbeFlatAoS16Batch(full_slots.data(), 3, probe_keys.data(), nullptr, 0, 0, 2,
                      full_out.data());
  EXPECT_EQ(full_out[0], 30U);
  EXPECT_EQ(full_out[1], SIZE_MAX);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before);
}

TEST(JitTest, F1HtProbeStageMatchesTierC0AcrossTiersSizesAndWrap) {
  using Tier = jit_detail::JitCompileTier;
  using Out = StageProgram::HtProbeOut;
  for (const Out out : {Out::kHeads, Out::kPairs}) {
    const StageProgram stage =
        StageProgram::BuildHtProbe(StageProgram::HtLayout::kFlatAoS16, out);
    EXPECT_TRUE(stage.Valid());
    EXPECT_EQ(stage.ops.size(), out == Out::kPairs ? 6U : 5U);
    EXPECT_EQ(stage.ops[2].kind, StageProgram::OpKind::kHtProbe);
  }

  struct Table {
    std::vector<FlatAoS16Slot> slots;
    size_t mask{};
    std::vector<LowProbe::Entry> entries;
  };
  // Builds an open-addressed table holding `keys` (heads index `entries`,
  // whose rows are scrambled so row != head).
  auto build = [](size_t cap, const std::vector<int64_t>& keys) {
    Table t;
    t.mask = cap - 1U;
    t.slots.assign(cap, FlatAoS16Slot{});
    for (const int64_t k : keys) {
      size_t pos = HashSpec::Bucket(HashInt64(k), t.mask);
      while (t.slots[pos].head != FlatAoS16Slot::kEmpty) {
        pos = (pos + 1U) & t.mask;
      }
      const size_t head = t.entries.size();
      t.entries.push_back(
          {.row = (head * 7919U + 13U) % 1000003U, .next = SIZE_MAX});
      t.slots[pos] = {.key = k, .head = head};
    }
    return t;
  };
  std::vector<Table> tables;
  tables.push_back(build(4, {INT64_MIN, INT64_MAX, 0}));
  {
    // Completely full: a missing key must terminate after one wrap.
    tables.push_back(build(8, {1, 2, 3, 4, 5, 6, 7, 8}));
  }
  for (const size_t cap : {size_t{64}, size_t{4096}, size_t{1} << 16}) {
    std::vector<int64_t> keys{INT64_MIN, INT64_MAX, 0, -1};
    std::mt19937_64 rng(cap);
    const size_t fill = cap - cap / 8U;  // ~88% load: long probe chains
    while (keys.size() < fill) {
      keys.push_back(static_cast<int64_t>(rng() >> (rng() & 31U)));
    }
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    tables.push_back(build(cap, keys));
  }

  auto probe_keys_for = [](const Table& t, size_t n) {
    std::mt19937_64 rng(n * 31U + t.mask);
    std::vector<int64_t> keys(n);
    for (size_t i = 0; i < n; ++i) {
      const auto& s = t.slots[rng() & t.mask];
      keys[i] = (s.head != FlatAoS16Slot::kEmpty && (rng() & 1U) != 0U)
                    ? s.key
                    : static_cast<int64_t>(rng());
    }
    if (n > 2) {
      keys[0] = INT64_MIN;
      keys[n - 1] = 9;  // missing from the full 8-slot table
    }
    return keys;
  };

  auto check = [&](const std::optional<JitHtProbeStage>& jit_heads,
                   const std::optional<JitHtProbeStage>& jit_pairs,
                   const std::string& label) {
    for (const Table& t : tables) {
      for (const size_t n : {size_t{0}, size_t{1}, size_t{15}, size_t{16},
                             size_t{17}, size_t{33}, size_t{1000}}) {
        const std::vector<int64_t> keys = probe_keys_for(t, n);
        std::vector<size_t> want_heads(n, 0xDEAD);
        ProbeFlatAoS16Batch(t.slots.data(), t.mask, keys.data(), nullptr, 0, 0,
                            n, want_heads.data());
        std::vector<uint32_t> want_p(n, 0xDEAD), want_b(n, 0xDEAD);
        // Lanes [3, 3 + n) of a padded column report absolute ordinals.
        std::vector<int64_t> padded(3, INT64_MIN);
        padded.insert(padded.end(), keys.begin(), keys.end());
        const size_t want_n = ProbeFlatAoS16PairsTierC0(
            t.slots.data(), t.mask, padded.data(), 3, n, t.entries.data(),
            want_p.data(), want_b.data());
        size_t naive_n = 0;
        for (size_t i = 0; i < n; ++i) {
          if (want_heads[i] == SIZE_MAX) continue;
          EXPECT_NE(t.slots[HashInt64(keys[i]) & t.mask].head,
                    FlatAoS16Slot::kEmpty);
          EXPECT_EQ(want_p[naive_n], 3U + i);
          EXPECT_EQ(want_b[naive_n], t.entries[want_heads[i]].row);
          ++naive_n;
        }
        EXPECT_EQ(want_n, naive_n);
        if (!jit_heads.has_value() || !jit_pairs.has_value()) continue;

        std::vector<size_t> got_heads(n, 0xBEEF);
        jit_heads->ProbeHeads(t.slots.data(), t.mask, keys.data(), n,
                              got_heads.data());
        EXPECT_EQ(got_heads, want_heads)
            << label << " mask=" << t.mask << " n=" << n;
        std::vector<uint32_t> got_p(n, 0xBEEF), got_b(n, 0xBEEF);
        const size_t got_n =
            jit_pairs->ProbePairs(t.slots.data(), t.mask, padded.data(), 3, n,
                                  t.entries.data(), got_p.data(), got_b.data());
        ASSERT_EQ(got_n, want_n) << label << " mask=" << t.mask << " n=" << n;
        for (size_t i = 0; i < got_n; ++i) {
          EXPECT_EQ(got_p[i], want_p[i]) << label << " i=" << i;
          EXPECT_EQ(got_b[i], want_b[i]) << label << " i=" << i;
        }
      }
    }
  };

  using K = JitHtProbeStage::Kernel;
  if (!JitInt64Kernels::Available()) {
    EXPECT_FALSE(JitHtProbeStage::Acquire(K::kFlatHeads).has_value());
    EXPECT_FALSE(JitHtProbeStage::Acquire(K::kFlatPairs).has_value());
    check(std::nullopt, std::nullopt, "c0");
    return;
  }
  auto acquire_wait = [](K k) {
    auto s = JitHtProbeStage::Acquire(k);
    if (!s.has_value()) {
      DrainBackgroundTasksForTest();
      s = JitHtProbeStage::Acquire(k);
    }
    return s;
  };
  for (const Tier tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    const jit_detail::ScopedJitCompileTierForTest scoped(tier);
    auto jh = acquire_wait(K::kFlatHeads);
    auto jp = acquire_wait(K::kFlatPairs);
    ASSERT_TRUE(jh.has_value()) << static_cast<int>(tier);
    ASSERT_TRUE(jp.has_value()) << static_cast<int>(tier);
    check(jh, jp, "tier" + std::to_string(static_cast<int>(tier)));
  }
}

TEST(JitTest, F1F2L15AllHtLayoutsFirstHitSwiss16AndInsertBuildParity) {
  using Tier = jit_detail::JitCompileTier;
  using Layout = StageProgram::HtLayout;
  using Out = StageProgram::HtProbeOut;

  for (const auto& [layout, out] : std::array<std::pair<Layout, Out>, 7>{{
           {Layout::kFlatAoS16, Out::kHeads},
           {Layout::kFlatAoS16, Out::kPairs},
           {Layout::kFlatAoS16, Out::kFirstHitExpand},
           {Layout::kDirectArray, Out::kFirstHitExpand},
           {Layout::kBitset, Out::kPairs},
           {Layout::kSingleton, Out::kPairs},
           {Layout::kSwiss16, Out::kHeads},
       }}) {
    const StageProgram sp = StageProgram::BuildHtProbe(layout, out);
    EXPECT_TRUE(sp.Valid());
  }
  EXPECT_TRUE(StageProgram::BuildHtInsertBuild(Layout::kFlatAoS16).Valid());

  // 1. F2 InsertBuildFlatAoS16 + L15 ProbeFirstHitExpand (1:1 and 1:N chains).
  constexpr size_t kCap = 256;
  constexpr size_t kMask = kCap - 1U;
  std::vector<int64_t> build_keys(160);
  for (size_t i = 0; i < build_keys.size(); ++i) {
    build_keys[i] = (i % 4 == 0)
                        ? (static_cast<int64_t>(i / 4) * 1000003LL - 500)
                        : (static_cast<int64_t>(i % 25) * 1000003LL - 500);
  }
  build_keys[0] = INT64_MIN;
  build_keys[1] = INT64_MAX;
  build_keys[2] = INT64_MIN;  // duplicate INT64_MIN chain
  std::vector<int64_t> probe_keys(200);
  std::mt19937_64 rng(2026);
  for (size_t i = 0; i < probe_keys.size(); ++i) {
    probe_keys[i] = (i % 3 == 0) ? build_keys[rng() % build_keys.size()]
                                 : static_cast<int64_t>(rng());
  }
  probe_keys[0] = INT64_MIN;
  probe_keys[1] = INT64_MAX;

  using K = JitHtProbeStage::Kernel;
  auto run_all = [&](bool use_jit, const std::string& label) {
    auto get_k = [&](K k) -> std::optional<JitHtProbeStage> {
      if (!use_jit) return std::nullopt;
      auto s = JitHtProbeStage::Acquire(k);
      if (!s.has_value()) {
        DrainBackgroundTasksForTest();
        s = JitHtProbeStage::Acquire(k);
      }
      EXPECT_TRUE(s.has_value()) << label << " k=" << static_cast<int>(k);
      return s;
    };
    const auto jit_build = get_k(K::kInsertBuildFlat16);
    const auto jit_fh = get_k(K::kFlatFirstHit);
    const auto jit_da = get_k(K::kDirectFirstHit);
    const auto jit_bs = get_k(K::kBitset);
    const auto jit_sg = get_k(K::kSingleton);
    const auto jit_sw = get_k(K::kSwiss16);
    // F2 InsertBuild parity (with both limit=0 and bounded limit + dedup).
    for (const bool dedup : {false, true}) {
      for (const size_t limit : {size_t{0}, size_t{64}}) {
        std::vector<FlatAoS16Slot> slots_c0(kCap), slots_jit(kCap);
        std::vector<LowProbe::Entry> ent_c0(build_keys.size()),
            ent_jit(build_keys.size());
        for (size_t i = 0; i < build_keys.size(); ++i) {
          ent_c0[i] = {.row = i, .next = SIZE_MAX};
          ent_jit[i] = {.row = i, .next = SIZE_MAX};
        }
        size_t occ_c0 = 0, def_c0 = SIZE_MAX;
        bool dup_c0 = false;
        InsertBuildFlatAoS16TierC0(slots_c0.data(), kMask, ent_c0.data(),
                                   build_keys.data(), 0, build_keys.size(),
                                   limit, dedup, &occ_c0, &dup_c0, &def_c0);
        if (jit_build) {
          size_t occ_j = 0, def_j = SIZE_MAX;
          bool dup_j = false;
          jit_build->InsertBuildFlatAoS16(
              slots_jit.data(), kMask, ent_jit.data(), build_keys.data(), 0,
              build_keys.size(), limit, dedup, &occ_j, &dup_j, &def_j);
          EXPECT_EQ(occ_j, occ_c0) << label;
          EXPECT_EQ(dup_j, dup_c0) << label;
          EXPECT_EQ(def_j, def_c0) << label;
          for (size_t s = 0; s < kCap; ++s) {
            EXPECT_EQ(slots_jit[s].key, slots_c0[s].key) << label << " s=" << s;
            EXPECT_EQ(slots_jit[s].head, slots_c0[s].head)
                << label << " s=" << s;
          }
          for (size_t i = 0; i < ent_c0.size(); ++i) {
            EXPECT_EQ(ent_jit[i].row, ent_c0[i].row) << label;
            EXPECT_EQ(ent_jit[i].next, ent_c0[i].next) << label;
          }
        }
        if (limit == 0 && !dedup && jit_fh) {
          std::vector<uint32_t> wp(probe_keys.size()), wb(probe_keys.size()),
              wcp(probe_keys.size()), gp(probe_keys.size()),
              gb(probe_keys.size()), gcp(probe_keys.size());
          std::vector<uint64_t> wcn(probe_keys.size()), gcn(probe_keys.size());
          size_t wc = 0, gc = 0;
          const size_t wn = ProbeFlatAoS16FirstHitTierC0(
              slots_c0.data(), kMask, probe_keys.data(), 5,
              probe_keys.size() - 5, ent_c0.data(), wp.data(), wb.data(),
              wcp.data(), wcn.data(), &wc);
          const size_t gn = jit_fh->ProbeFirstHitExpand(
              slots_c0.data(), kMask, probe_keys.data(), 5,
              probe_keys.size() - 5, ent_c0.data(), gp.data(), gb.data(),
              gcp.data(), gcn.data(), &gc);
          ASSERT_EQ(gn, wn) << label;
          ASSERT_EQ(gc, wc) << label;
          EXPECT_GT(gc, 0U);
          for (size_t i = 0; i < gn; ++i) {
            EXPECT_EQ(gp[i], wp[i]);
            EXPECT_EQ(gb[i], wb[i]);
          }
          for (size_t i = 0; i < gc; ++i) {
            EXPECT_EQ(gcp[i], wcp[i]);
            EXPECT_EQ(gcn[i], wcn[i]);
          }
        }
      }
    }

    // 2. DirectArray (unique + non-unique L15 continuation).
    constexpr int64_t kMinK = -50;
    constexpr uint64_t kSpanM1 = 199;
    std::vector<uint32_t> da_heads(200, UINT32_MAX);
    std::vector<LowProbe::Entry> da_ent;
    for (int64_t k = -40; k <= 120; k += 3) {
      const size_t off = static_cast<size_t>(k - kMinK);
      const uint32_t e0 = static_cast<uint32_t>(da_ent.size());
      da_ent.push_back({.row = e0 * 3U + 1U, .next = SIZE_MAX});
      if (k % 2 == 0) {
        const uint32_t e1 = static_cast<uint32_t>(da_ent.size());
        da_ent.push_back({.row = e1 * 3U + 2U, .next = e0});
        da_heads[off] = e1;
      } else {
        da_heads[off] = e0;
      }
    }
    std::vector<int64_t> da_keys(180);
    for (size_t i = 0; i < da_keys.size(); ++i) {
      da_keys[i] = static_cast<int64_t>(i) - 60;
    }
    da_keys[0] = INT64_MIN;
    da_keys[1] = INT64_MAX;
    for (const bool with_ent : {false, true}) {
      const LowProbe::Entry* ep = with_ent ? da_ent.data() : nullptr;
      std::vector<uint32_t> wp(da_keys.size()), wb(da_keys.size()),
          wcp(da_keys.size()), gp(da_keys.size()), gb(da_keys.size()),
          gcp(da_keys.size());
      std::vector<uint64_t> wcn(da_keys.size()), gcn(da_keys.size());
      size_t wc = 0, gc = 0;
      const size_t wn = ProbeDirectArrayPairsTierC0(
          da_heads.data(), kMinK, kSpanM1, da_keys.data(), 2,
          da_keys.size() - 2, ep, wp.data(), wb.data(), wcp.data(), wcn.data(),
          &wc);
      if (jit_da) {
        const size_t gn = jit_da->ProbeDirectArrayPairs(
            da_heads.data(), kMinK, kSpanM1, da_keys.data(), 2,
            da_keys.size() - 2, ep, gp.data(), gb.data(), gcp.data(),
            gcn.data(), &gc);
        ASSERT_EQ(gn, wn) << label;
        ASSERT_EQ(gc, wc) << label;
        for (size_t i = 0; i < gn; ++i) {
          EXPECT_EQ(gp[i], wp[i]);
          EXPECT_EQ(gb[i], wb[i]);
        }
        for (size_t i = 0; i < gc; ++i) {
          EXPECT_EQ(gcp[i], wcp[i]);
          EXPECT_EQ(gcn[i], wcn[i]);
        }
      }
    }

    // 3. Bitset (Semi & Anti).
    std::vector<uint64_t> bs_words(4, 0);
    for (size_t off = 0; off <= kSpanM1; off += 5) {
      bs_words[off >> 6U] |= uint64_t{1} << (off & 63U);
    }
    for (const bool inv : {false, true}) {
      std::vector<uint32_t> wp(da_keys.size()), gp(da_keys.size());
      const size_t wn =
          ProbeBitsetTierC0(bs_words.data(), kMinK, kSpanM1, da_keys.data(), 1,
                            da_keys.size() - 1, inv, wp.data());
      if (jit_bs) {
        const size_t gn =
            jit_bs->ProbeBitset(bs_words.data(), kMinK, kSpanM1, da_keys.data(),
                                1, da_keys.size() - 1, inv, gp.data());
        ASSERT_EQ(gn, wn) << label;
        for (size_t i = 0; i < gn; ++i) EXPECT_EQ(gp[i], wp[i]);
      }
    }

    // 4. Singleton (explicit SIMD <W x i64> + scalar tail across edge lengths).
    std::vector<int64_t> sg_keys(73, 11);
    for (const size_t idx : {size_t{0}, size_t{3}, size_t{7}, size_t{8},
                             size_t{15}, size_t{63}, size_t{72}}) {
      sg_keys[idx] = -42;
    }
    for (const size_t n : {size_t{0}, size_t{1}, size_t{7}, size_t{8},
                           size_t{9}, size_t{17}, size_t{70}}) {
      std::vector<uint32_t> wp(n), wb(n), gp(n), gb(n);
      const size_t wn = ProbeSingletonPairsTierC0(-42, 99, sg_keys.data(), 3, n,
                                                  wp.data(), wb.data());
      if (jit_sg) {
        const size_t gn = jit_sg->ProbeSingletonPairs(
            -42, 99, sg_keys.data(), 3, n, gp.data(), gb.data());
        ASSERT_EQ(gn, wn) << label << " n=" << n;
        for (size_t i = 0; i < gn; ++i) {
          EXPECT_EQ(gp[i], wp[i]);
          EXPECT_EQ(gb[i], wb[i]);
        }
      }
    }

    // 5. Swiss16 (<16 x i8> SIMD 16-way H2 tag-match across small & >L2
    // tables).
    for (const size_t cap : {size_t{32}, size_t{4096}}) {
      const size_t smask = cap - 1U;
      constexpr size_t kGroupMask = ~(SwissGroup16::kWidth - 1U);
      std::vector<uint8_t> ctrl(cap, SwissGroup16::kEmpty);
      std::vector<FlatAoS16Slot> sslots(cap);
      auto sw_ins = [&](int64_t k, size_t head) {
        const uint64_t h = HashInt64(k);
        const uint8_t tag = HashSpec::Tag7(h);
        size_t g = HashSpec::Bucket(h, smask) & kGroupMask;
        for (;;) {
          const uint16_t emp = SwissGroup16::MatchEmpty(&ctrl[g]);
          if (emp != 0U) {
            const size_t idx = g + static_cast<size_t>(std::countr_zero(emp));
            ctrl[idx] = tag;
            sslots[idx] = {.key = k, .head = head};
            return;
          }
          g = (g + 16U) & smask;
        }
      };
      sw_ins(INT64_MIN, 11);
      sw_ins(INT64_MAX, 22);
      sw_ins(0, 33);
      for (size_t i = 1; i < cap * 3 / 4; ++i) {
        sw_ins(static_cast<int64_t>(i) * 97 - 1234, i + 100);
      }
      std::vector<size_t> wh(probe_keys.size(), 0xDEAD),
          gh(probe_keys.size(), 0xBEEF);
      ProbeSwiss16HeadsTierC0(ctrl.data(), sslots.data(), smask,
                              probe_keys.data(), probe_keys.size(), wh.data());
      if (jit_sw) {
        jit_sw->ProbeSwiss16Heads(ctrl.data(), sslots.data(), smask,
                                  probe_keys.data(), probe_keys.size(),
                                  gh.data());
        EXPECT_EQ(gh, wh) << label << " cap=" << cap;
      }
    }
  };

  if (!JitInt64Kernels::Available()) {
    run_all(false, "c0");
    return;
  }
  for (const Tier tier : {Tier::kTierA, Tier::kTierB, Tier::kTierD}) {
    const jit_detail::ScopedJitCompileTierForTest scoped(tier);
    run_all(true, "tier" + std::to_string(static_cast<int>(tier)));
  }
}

TEST(JitTest, C14EmptyGuardDedupVersionCapAndReclaimReset) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  jit_detail::ScopedJitCompileTierForTest tier_guard(
      jit_detail::JitCompileTier::kTierB);
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  // Check-free comparison stage: bounded ZoneMap must reuse unguarded key.
  const LambScalar cmp_prog(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BO::kEquals}}, {}, {}, {},
      {91827361});
  ZoneMap zm_small;
  zm_small.Add(Value(int64_t{0}));
  zm_small.Add(Value(int64_t{10}));
  const Guard<const ZoneMap*> g_small[] = {Guard<const ZoneMap*>{&zm_small}};
  const StageInputGuards sig_small{.zone_maps = g_small};
  DrainBackgroundTasksForTest();
  const uint64_t c0 = jit_detail::TotalJitCompilesForTest();
  auto kc_base = JitInt64Kernels::CompileStage(cmp_prog);
  ASSERT_TRUE(WarmStage(kc_base));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c0 + 1U);
  auto kc_guarded =
      JitInt64Kernels::CompileStage(cmp_prog, nullptr, {}, nullptr, &sig_small);
  ASSERT_TRUE(WarmStage(kc_guarded));
  EXPECT_TRUE(kc_guarded->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c0 + 1U);

  // 4 independent additions give 16 distinct guard-bit combinations.
  // ((x0 + c) + (x1 + c)) + ((x2 + c) + (x3 + c))
  const LambScalar add4({{kInput, 0},
                         {kInput, 1},
                         {kInput, 2},
                         {kInput, 3},
                         {kImm, 0},
                         {kBinary, 0, 4, BO::kAdd},
                         {kBinary, 1, 4, BO::kAdd},
                         {kBinary, 2, 4, BO::kAdd},
                         {kBinary, 3, 4, BO::kAdd},
                         {kBinary, 5, 6, BO::kAdd},
                         {kBinary, 7, 8, BO::kAdd},
                         {kBinary, 9, 10, BO::kAdd}},
                        {}, {}, {}, {918273});
  ASSERT_TRUE(add4.Valid());
  const auto wp = ComputeStageWpGuard(add4);
  ASSERT_TRUE(wp.covers_all_checks);

  auto make_guards = [&](unsigned mask) {
    return std::array<Guard<const ZoneMap*>, 4>{
        Guard<const ZoneMap*>{(mask & 1U) ? &zm_small : nullptr},
        Guard<const ZoneMap*>{(mask & 2U) ? &zm_small : nullptr},
        Guard<const ZoneMap*>{(mask & 4U) ? &zm_small : nullptr},
        Guard<const ZoneMap*>{(mask & 8U) ? &zm_small : nullptr},
    };
  };

  DrainBackgroundTasksForTest();
  const uint64_t b0 = jit_detail::TotalJitCompilesForTest();
  auto k_ung = JitInt64Kernels::CompileStage(add4);
  ASSERT_TRUE(WarmStage(k_ung));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 1U);

  // Empty guard (all nullptr) adds 0 bits -> dedups onto unguarded key.
  const auto g0 = make_guards(0U);
  const StageInputGuards s0{.zone_maps = g0};
  auto k_g0 = JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s0);
  ASSERT_TRUE(WarmStage(k_g0));
  EXPECT_TRUE(k_g0->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 1U);

  // 10 distinct partial guards: only 6 of the 7 specialized slots are taken;
  // 1 slot stays reserved for the all-unchecked WP-satisfied version.
  for (unsigned m = 1; m <= 10; ++m) {
    const auto gm = make_guards(m);
    const StageInputGuards sm{.zone_maps = gm};
    auto km = JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &sm);
    ASSERT_TRUE(WarmStage(km));
    if (m > 6) {
      EXPECT_TRUE(km->WasCacheHit()) << "m=" << m;
      // Fallback is the unguarded kernel, so overflow still returns UINT64_MAX.
      const int64_t big = std::numeric_limits<int64_t>::max();
      const int64_t zero = 0;
      const LambScalar::Input ins[4] = {{&big, nullptr},
                                        {&zero, nullptr},
                                        {&zero, nullptr},
                                        {&zero, nullptr}};
      int64_t out = 0;
      uint64_t nf = 0;
      EXPECT_EQ(km->RunStage(ins, nullptr, nullptr, 1, &out, &nf), UINT64_MAX);
    }
  }
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 7U);

  // All-unchecked (mask=15) still gets the reserved 8th version slot.
  const auto g_all = make_guards(15U);
  const StageInputGuards s_all{.zone_maps = g_all};
  ASSERT_TRUE(wp.SatisfiedBy(s_all));
  auto k_all =
      JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s_all);
  ASSERT_TRUE(WarmStage(k_all));
  EXPECT_FALSE(k_all->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 8U);

  // A distinct WP-satisfying ZoneMap reuses the exact same canonical version.
  ZoneMap zm_mid;
  zm_mid.Add(Value(int64_t{-500}));
  zm_mid.Add(Value(int64_t{500}));
  const std::array<Guard<const ZoneMap*>, 4> g_mid{
      Guard<const ZoneMap*>{&zm_mid}, Guard<const ZoneMap*>{&zm_mid},
      Guard<const ZoneMap*>{&zm_mid}, Guard<const ZoneMap*>{&zm_mid}};
  const StageInputGuards s_mid{.zone_maps = g_mid};
  ASSERT_TRUE(wp.SatisfiedBy(s_mid));
  auto k_mid =
      JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s_mid);
  ASSERT_TRUE(WarmStage(k_mid));
  EXPECT_TRUE(k_mid->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 8U);

  // Fallible CAST(VARCHAR AS BOOL) must not be marked WP-covered.
  LambScalar cast_str_bool(
      {{kInput, 0, 0, {}, ValueType::kVarChar}, {kCast, 0}});
  cast_str_bool.code[1].predicate_result = true;
  ASSERT_TRUE(cast_str_bool.Valid());
  EXPECT_FALSE(ComputeStageWpGuard(cast_str_bool).covers_all_checks);

  // 11th partial guard is rejected (total stays capped at 8).
  const auto g11 = make_guards(11U);
  const StageInputGuards s11{.zone_maps = g11};
  auto k11 = JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s11);
  ASSERT_TRUE(WarmStage(k11));
  EXPECT_TRUE(k11->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - b0, 8U);

  // Reclaim clears StageVersionBudget so mask=11 can be admitted again.
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const uint64_t r0 = jit_detail::TotalJitCompilesForTest();
  auto k11_after =
      JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s11);
  ASSERT_TRUE(WarmStage(k11_after));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - r0, 1U);
  auto k_ung_after = JitInt64Kernels::CompileStage(add4);
  ASSERT_TRUE(WarmStage(k_ung_after));
  EXPECT_FALSE(k_ung_after->WasCacheHit());

  // Verify the canonical WP-satisfied kernel truly eliminates overflow checks
  // in both .pre.ll and .ll (whereas the unguarded kernel keeps them).
  {
    IrDumpCapture wp_dump;
    ASSERT_TRUE(WarmStage(
        JitInt64Kernels::CompileStage(add4, nullptr, {}, nullptr, &s_all)));
    ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(add4)));
    const auto wp_pre =
        wp_dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto wp_opt = wp_dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(wp_pre.size(), 2U);
    ASSERT_EQ(wp_opt.size(), 2U);
    EXPECT_EQ(wp_pre[0].find("sadd.with.overflow"), std::string::npos);
    EXPECT_EQ(wp_opt[0].find("sadd.with.overflow"), std::string::npos);
    EXPECT_EQ(wp_opt[0].find("ret i64 -1"), std::string::npos);
    EXPECT_NE(wp_pre[1].find("sadd.with.overflow"), std::string::npos);
  }
}

TEST(JitTest, GuardCacheKeySeparatesNonNegShiftAndCoalesceErrNever) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  constexpr size_t kN = 64;
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  // DI-01: ABS(a) + (1 << a) uses both kRoleNonNeg and kRoleShift on `a`.
  // A kernel compiled for [0, 63] must not be reused for [0, 100].
  const LambScalar abs_sh(
      {{kInput, 0},
       {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kAbs, 1},
       {kImm, 0},
       {kBinary, 2, 0, BO::kShiftLeft, VT::kInt64},
       {kBinary, 1, 3, BO::kAdd, VT::kInt64}},
      {}, {}, {}, {1});
  ASSERT_TRUE(abs_sh.Valid());
  ZoneMap zm_sh63;
  zm_sh63.AddIntRange(0, 63, static_cast<int64_t>(kN));
  ZoneMap zm_sh100;
  zm_sh100.AddIntRange(0, 100, static_cast<int64_t>(kN));
  const std::array<Guard<const ZoneMap*>, 1> g_sh63{
      Guard<const ZoneMap*>{&zm_sh63}};
  const std::array<Guard<const ZoneMap*>, 1> g_sh100{
      Guard<const ZoneMap*>{&zm_sh100}};
  const StageInputGuards s_sh63{.zone_maps = g_sh63};
  const StageInputGuards s_sh100{.zone_maps = g_sh100};

  auto k_sh63 =
      JitInt64Kernels::CompileStage(abs_sh, nullptr, {}, nullptr, &s_sh63);
  ASSERT_TRUE(WarmStage(k_sh63));
  auto k_sh100 =
      JitInt64Kernels::CompileStage(abs_sh, nullptr, {}, nullptr, &s_sh100);
  ASSERT_TRUE(WarmStage(k_sh100));
  std::vector<int64_t> a_vals(kN, 5);
  a_vals[7] = 64;
  std::vector<int64_t> sh_out(kN, 0);
  uint64_t sh_nf = 0;
  const LambScalar::Input sh_in{a_vals.data(), nullptr};

  const char* tier_env = platform::GetEnv("TINYLAMB_JIT_TIER");
  const bool is_tier_d = tier_env != nullptr &&
                         (tier_env[0] == 'd' || tier_env[0] == 'D') &&
                         tier_env[1] == '\0';
  EXPECT_EQ(k_sh100->WasCacheHit(), is_tier_d);
  ASSERT_EQ(
      k_sh100->RunStage(&sh_in, nullptr, nullptr, kN, sh_out.data(), &sh_nf),
      kN);
  EXPECT_EQ(sh_out[0], 5 + (1LL << 5));
  EXPECT_EQ(sh_out[7], 64);

  // DI-02: (x + 1) + COALESCE(a, DIV(1, b)). A kernel compiled with guarded
  // NOT NULL `a` (err_never on kCoalesce) must not be reused when `a` is
  // nullable and `b == 0` triggers division-by-zero.
  const LambScalar coal_div(
      {{kInput, 0},
       {kImm, 0},
       {kBinary, 0, 1, BO::kAdd, VT::kInt64},
       {kInput, 1},
       {kInput, 2},
       {kCallBuiltin, 1, 4, {}, VT::kInt64, {}, SF::kDiv, 2},
       {kCoalesce, 3, 5},
       {kBinary, 2, 6, BO::kAdd, VT::kInt64}},
      {}, {}, {}, {1});
  ASSERT_TRUE(coal_div.Valid());
  ZoneMap zm_x;
  zm_x.AddIntRange(0, 10, static_cast<int64_t>(kN));
  ZoneMap zm_a_nn;
  zm_a_nn.AddIntRange(-10, 10, static_cast<int64_t>(kN));
  ZoneMap zm_a_null;
  zm_a_null.AddIntRange(-10, 10, static_cast<int64_t>(kN - 1));
  zm_a_null.AddNull();
  ZoneMap zm_b;
  zm_b.AddIntRange(-1, 1, static_cast<int64_t>(kN));
  const std::array<Guard<const ZoneMap*>, 3> g_nn{
      Guard<const ZoneMap*>{&zm_x}, Guard<const ZoneMap*>{&zm_a_nn},
      Guard<const ZoneMap*>{&zm_b}};
  const std::array<Guard<const ZoneMap*>, 3> g_null{
      Guard<const ZoneMap*>{&zm_x}, Guard<const ZoneMap*>{&zm_a_null},
      Guard<const ZoneMap*>{&zm_b}};
  const StageInputGuards s_nn{.zone_maps = g_nn};
  const StageInputGuards s_null{.zone_maps = g_null};

  auto k_nn =
      JitInt64Kernels::CompileStage(coal_div, nullptr, {}, nullptr, &s_nn);
  ASSERT_TRUE(WarmStage(k_nn));
  auto k_null =
      JitInt64Kernels::CompileStage(coal_div, nullptr, {}, nullptr, &s_null);
  ASSERT_TRUE(WarmStage(k_null));
  std::vector<int64_t> xv(kN, 2), av(kN, 3), bv(kN, 1);
  bv[5] = 0;
  uint64_t a_null_bm = uint64_t{1} << 5U;
  std::vector<int64_t> c_out(kN, 0);
  uint64_t c_nf = 0;
  const LambScalar::Input c_in_nn[] = {
      {xv.data(), nullptr}, {av.data(), nullptr}, {bv.data(), nullptr}};
  const LambScalar::Input c_in_null[] = {
      {xv.data(), nullptr}, {av.data(), &a_null_bm}, {bv.data(), nullptr}};

  EXPECT_EQ(k_null->WasCacheHit(), is_tier_d);
  ASSERT_EQ(k_nn->RunStage(c_in_nn, nullptr, nullptr, kN, c_out.data(), &c_nf),
            kN);
  EXPECT_EQ(c_out[5], 6);
  EXPECT_EQ(
      k_null->RunStage(c_in_null, nullptr, nullptr, kN, c_out.data(), &c_nf),
      -1);
}

TEST(JitTest, DI13HotFilterIotaDedupAndSortColumnCacheSplit) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using K = JitSortKeyKind;
  constexpr size_t kN = 128;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  // 1. Trivially-true kHot filters (IS NOT NULL) short-circuit with 0 compiles.
  const LambScalar nn_one(
      {{kInput, 0}, {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull}});
  const LambScalar nn_two({{kInput, 0},
                           {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull},
                           {kInput, 1},
                           {kUnary, 2, 0, {}, VT::kInt64, UO::kIsNotNull},
                           {kBinary, 1, 3, BO::kAnd, VT::kInt64}});
  ASSERT_TRUE(nn_one.Valid());
  ASSERT_TRUE(nn_two.Valid());
  std::vector<int64_t> c0(kN, 7), c1(kN, 13);
  std::vector<uint32_t> out_rows(kN, 999);
  const LambScalar::Input nn_in[] = {{c0.data(), nullptr},
                                     {c1.data(), nullptr}};
  const std::span<const LambScalar* const> kNoProgs;
  const uint64_t t0 = jit_detail::TotalJitCompilesForTest();
  auto k_nn1 = JitInt64Kernels::CompileStage(kNoProgs, &nn_one);
  auto k_nn2 = JitInt64Kernels::CompileStage(kNoProgs, &nn_two);
  ASSERT_TRUE(k_nn1 && k_nn2);
  ASSERT_EQ(k_nn1->RunStage({}, nullptr, kN, nn_in, nullptr, out_rows.data()),
            kN);
  EXPECT_EQ(out_rows[0], 0U);
  EXPECT_EQ(out_rows[kN - 1], static_cast<uint32_t>(kN - 1));
  ASSERT_EQ(k_nn2->RunStage({}, nullptr, kN, nn_in, nullptr, out_rows.data()),
            kN);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), t0);

  // 2. Dead IS NOT NULL conjuncts in kHot share hot_stage_cache, while kWarm
  //    still enforces NULL rejection.
  const LambScalar gt_only({{kInput, 0},
                            {kFrameSlot, 0},
                            {kBinary, 0, 1, BO::kGreaterThan, VT::kInt64}});
  const LambScalar gt_and_nn({{kInput, 0},
                              {kFrameSlot, 0},
                              {kBinary, 0, 1, BO::kGreaterThan, VT::kInt64},
                              {kInput, 1},
                              {kUnary, 3, 0, {}, VT::kInt64, UO::kIsNotNull},
                              {kBinary, 2, 4, BO::kAnd, VT::kInt64}});
  ASSERT_TRUE(gt_only.Valid());
  ASSERT_TRUE(gt_and_nn.Valid());
  for (size_t i = 0; i < kN; ++i) c0[i] = static_cast<int64_t>(i);
  const int64_t lit = 100;
  auto k_gt = JitInt64Kernels::CompileStage(kNoProgs, &gt_only);
  auto k_gtnn = JitInt64Kernels::CompileStage(kNoProgs, &gt_and_nn);
  ASSERT_TRUE(k_gt && k_gtnn);
  const uint64_t h0 = jit_detail::TotalJitCompilesForTest();
  ASSERT_EQ(k_gt->RunStage({}, nullptr, kN, nn_in, &lit, out_rows.data()), 27U);
  const uint64_t h1 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(h1 - h0, 1U);
  ASSERT_EQ(k_gtnn->RunStage({}, nullptr, kN, nn_in, &lit, out_rows.data()),
            27U);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), h1);
  std::array<uint64_t, 2> c1_nulls{0, uint64_t{1} << (105U - 64U)};
  const LambScalar::Input warm_in[] = {{c0.data(), nullptr},
                                       {c1.data(), c1_nulls.data()}};
  EXPECT_EQ(k_gtnn->RunStage({}, nullptr, kN, warm_in, &lit, out_rows.data()),
            26U);

  // 3. Trailing dead num_inputs canonicalizes to the same Int64KernelsCache
  //    entry.
  LambScalar sparse_in = gt_only;
  sparse_in.num_inputs = 5;
  auto k_gt_hit = JitInt64Kernels::CompileStage(kNoProgs, &sparse_in);
  ASSERT_TRUE(k_gt_hit);
  EXPECT_TRUE(k_gt_hit->WasCacheHit());

  // 4. Column-only sort kernels share sort_col_cache across distinct row
  //    layouts (null_bit_index / row_byte_offset).
  const std::array<JitSortKeySpec, 2> sk_a{{{.kind = K::kInt64,
                                             .ascending = true,
                                             .nullable = false,
                                             .null_bit_index = 0,
                                             .row_byte_offset = 8},
                                            {.kind = K::kDouble,
                                             .ascending = false,
                                             .nullable = true,
                                             .null_bit_index = 1,
                                             .row_byte_offset = 16}}};
  const std::array<JitSortKeySpec, 2> sk_b{{{.kind = K::kInt64,
                                             .ascending = true,
                                             .nullable = false,
                                             .null_bit_index = 5,
                                             .row_byte_offset = 40},
                                            {.kind = K::kDouble,
                                             .ascending = false,
                                             .nullable = true,
                                             .null_bit_index = 9,
                                             .row_byte_offset = 72}}};
  auto sa = JitInt64Kernels::CompileSortStage(sk_a);
  auto sb = JitInt64Kernels::CompileSortStage(sk_b);
  ASSERT_TRUE(sa && sb);
  const std::array<int64_t, 2> ki{1, 2};
  const std::array<double, 2> kd{1.0, 2.0};
  const void* kptrs[] = {ki.data(), kd.data()};
  std::vector<uint8_t> kout_a(2 * sa->SortLayout().key_width, 0);
  std::vector<uint8_t> kout_b(2 * sb->SortLayout().key_width, 0);
  const uint64_t sc0 = jit_detail::TotalJitCompilesForTest();
  ASSERT_TRUE(sa->EncodeSortKeysColumns(
      {.col_vals = kptrs, .count = 2, .out_keys = kout_a.data()}));
  const uint64_t sc1 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(sc1 - sc0, 1U);
  ASSERT_TRUE(sb->EncodeSortKeysColumns(
      {.col_vals = kptrs, .count = 2, .out_keys = kout_b.data()}));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), sc1);
  EXPECT_EQ(kout_a, kout_b);

  // 5. B2: StripHotIsNotNullFilter retains live kDerivedFrame descriptors
  //    (e.g. kInSetDesc) and shares hot_stage_cache safely.
  InExpression in_expr(
      ConstantValueExp(Value(int64_t{0})),
      {ConstantValueExp(Value(int64_t{3})), ConstantValueExp(Value(int64_t{7})),
       ConstantValueExp(Value(int64_t{42}))});
  const LambScalar in_only(
      {{kInput, 0},
       LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                                     VT::kInt64),
       {kInSet, 0, 0}});
  const LambScalar in_and_nn(
      {{kInput, 0},
       LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0, 0,
                                     VT::kInt64),
       {kInSet, 0, 0},
       {kInput, 1},
       {kUnary, 3, 0, {}, VT::kInt64, UO::kIsNotNull},
       {kBinary, 2, 4, BO::kAnd, VT::kInt64}});
  ASSERT_TRUE(in_only.Valid());
  ASSERT_TRUE(in_and_nn.Valid());
  std::vector<int64_t> in_lits(in_only.FrameHeaderWords(), 0);
  in_lits[0] = std::bit_cast<int64_t>(&in_expr);
  ASSERT_TRUE(PopulateLambDerivedFrame(in_only, in_lits));
  auto k_in = JitInt64Kernels::CompileStage(kNoProgs, &in_only);
  auto k_innn = JitInt64Kernels::CompileStage(kNoProgs, &in_and_nn);
  ASSERT_TRUE(k_in && k_innn);
  const uint64_t in0 = jit_detail::TotalJitCompilesForTest();
  ASSERT_EQ(
      k_in->RunStage({}, nullptr, kN, nn_in, in_lits.data(), out_rows.data()),
      3U);
  const uint64_t in1 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(in1 - in0, 1U);
  ASSERT_EQ(
      k_innn->RunStage({}, nullptr, kN, nn_in, in_lits.data(), out_rows.data()),
      3U);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), in1);
  EXPECT_EQ(out_rows[0], 3U);
  EXPECT_EQ(out_rows[1], 7U);
  EXPECT_EQ(out_rows[2], 42U);
  std::array<uint64_t, 2> in_c1_nulls{uint64_t{1} << 7U, 0};
  const LambScalar::Input in_warm[] = {{c0.data(), nullptr},
                                       {c1.data(), in_c1_nulls.data()}};
  EXPECT_EQ(k_innn->RunStage({}, nullptr, kN, in_warm, in_lits.data(),
                             out_rows.data()),
            2U);

  // 6. B3: >16 live inputs safely skip kHot remap (no RunStage heap alloc).
  std::vector<LambScalar::Inst> wide_code;
  for (uint32_t s = 0; s < 17U; ++s) {
    wide_code.push_back({kInput, s});
  }
  uint32_t sum_id = 0;
  for (uint32_t s = 1; s < 17U; ++s) {
    const uint32_t next_id = static_cast<uint32_t>(wide_code.size());
    wide_code.push_back({kBinary, sum_id, s, BO::kAdd, VT::kInt64});
    sum_id = next_id;
  }
  const uint32_t lit_id = static_cast<uint32_t>(wide_code.size());
  wide_code.push_back({kFrameSlot, 0});
  const uint32_t cmp_id = static_cast<uint32_t>(wide_code.size());
  wide_code.push_back({kBinary, sum_id, lit_id, BO::kGreaterThan, VT::kInt64});
  const uint32_t in17_id = static_cast<uint32_t>(wide_code.size());
  wide_code.push_back({kInput, 17U});
  const uint32_t nn17_id = static_cast<uint32_t>(wide_code.size());
  wide_code.push_back({kUnary, in17_id, 0, {}, VT::kInt64, UO::kIsNotNull});
  wide_code.push_back({kBinary, cmp_id, nn17_id, BO::kAnd, VT::kInt64});
  const LambScalar wide_nn(std::move(wide_code));
  ASSERT_TRUE(wide_nn.Valid());
  std::array<std::vector<int64_t>, 18> wcols;
  std::array<LambScalar::Input, 18> win{};
  for (size_t s = 0; s < 18U; ++s) {
    wcols[s].assign(kN, s == 0 ? 0 : 1);
    if (s == 0) {
      for (size_t i = 0; i < kN; ++i) wcols[s][i] = static_cast<int64_t>(i);
    }
    win[s] = {wcols[s].data(), nullptr};
  }
  const int64_t wlit = 116;  // 16 ones + c0 > 116 => c0 > 100 (27 rows)
  auto k_wide = JitInt64Kernels::CompileStage(kNoProgs, &wide_nn);
  ASSERT_TRUE(k_wide);
  ASSERT_EQ(
      k_wide->RunStage({}, nullptr, kN, win.data(), &wlit, out_rows.data()),
      27U);

  // 7. B1: CompareSortRows falls back to CompareSortRowsTierC0 when lazy
  //    kCmpRows compilation fails under slab exhaustion.
  {
    const std::array<JitSortKeySpec, 1> cmp_spec{{{.kind = K::kInt64,
                                                   .ascending = true,
                                                   .nullable = false,
                                                   .null_bit_index = 0,
                                                   .row_byte_offset = 0}}};
    auto ck = JitInt64Kernels::CompileSortStage(cmp_spec);
    ASSERT_TRUE(ck);
    const int64_t a = -5;
    const int64_t b = 10;
    const auto* pa = reinterpret_cast<const uint8_t*>(&a);
    const auto* pb = reinterpret_cast<const uint8_t*>(&b);
    const jit_detail::ScopedJitSlabCapForTest cap(0);
    EXPECT_EQ(ck->CompareSortRows(pa, pb),
              CompareSortRowsTierC0(cmp_spec, pa, pb));
    EXPECT_EQ(ck->CompareSortRows(pa, pb), -1);
    EXPECT_EQ(ck->CompareSortRows(pb, pa), 1);
    EXPECT_EQ(ck->CompareSortRows(pa, pa), 0);
  }
}

TEST(JitTest, E15InRangeAllFourBoundsAndCaseLutSimdParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  const std::array<int64_t, 12> probes = {
      kMin, kMin + 1, -10, -2, -1, 0, 1, 2, 5, 6, kMax - 1, kMax};
  const std::array<std::pair<int64_t, int64_t>, 8> bounds = {{
      {kMin, kMax},
      {kMin, kMin},
      {kMax, kMax},
      {kMin, kMin + 1},
      {kMax - 1, kMax},
      {-1, 1},
      {5, 6},
      {6, 5},  // inverted
  }};
  // 130 rows = 2 full 64-row SIMD blocks + 2-row tail; mark every 7th row NULL.
  constexpr size_t kRows = 130;
  std::vector<int64_t> xs(kRows);
  std::vector<uint64_t> in_nulls((kRows + 63) / 64, 0);
  for (size_t i = 0; i < kRows; ++i) {
    xs[i] = probes[i % probes.size()];
    if (i % 7 == 3) in_nulls[i >> 6] |= (uint64_t{1} << (i & 63U));
  }
  const struct {
    BO lo_op;
    BO hi_op;
    bool lo_inc;
    bool hi_inc;
  } ops[] = {
      {BO::kGreaterThanEquals, BO::kLessThanEquals, true, true},
      {BO::kGreaterThanEquals, BO::kLessThan, true, false},
      {BO::kGreaterThan, BO::kLessThanEquals, false, true},
      {BO::kGreaterThan, BO::kLessThan, false, false},
  };
  for (const auto& op : ops) {
    const LambScalar prog({{kInput, 0},
                           {kFrameSlot, 0, 0},
                           {kFrameSlot, 1, 1},
                           {kBinary, 0, 1, op.lo_op},
                           {kBinary, 0, 2, op.hi_op},
                           {kBinary, 3, 4, BO::kAnd}});
    ASSERT_TRUE(prog.Valid());
    for (bool rof : {false, true}) {
      const LambScalar* pp[] = {&prog};
      StageProgram sp = StageProgram::Build(nullptr, pp);
      if (rof) PlanStageRegions(sp);
      auto k = JitInt64Kernels::CompileStage(prog, nullptr, {}, &sp);
      ASSERT_TRUE(k);
      for (const auto& [lo, hi] : bounds) {
        for (bool with_nulls : {false, true}) {
          const int64_t lits[2] = {lo, hi};
          const LambScalar::Input in{xs.data(),
                                     with_nulls ? in_nulls.data() : nullptr};
          std::vector<int64_t> out(kRows, -1);
          std::vector<uint64_t> out_n((kRows + 63) / 64, ~uint64_t{0});
          ASSERT_EQ(
              k->RunStage(&in, lits, nullptr, kRows, out.data(), out_n.data()),
              kRows);
          for (size_t i = 0; i < kRows; ++i) {
            const bool exp_null = with_nulls && (i % 7 == 3);
            const bool got_null = ((out_n[i >> 6] >> (i & 63U)) & 1U) != 0;
            ASSERT_EQ(got_null, exp_null) << "i=" << i;
            if (!exp_null) {
              const bool ok_lo = op.lo_inc ? (xs[i] >= lo) : (xs[i] > lo);
              const bool ok_hi = op.hi_inc ? (xs[i] <= hi) : (xs[i] < hi);
              ASSERT_EQ(out[i], (ok_lo && ok_hi) ? 1 : 0)
                  << "rof=" << rof << " lo=" << lo << " hi=" << hi
                  << " x=" << xs[i] << " flags=" << op.lo_inc << op.hi_inc;
            }
          }
        }
      }
    }
  }

  // E7a kCaseLut in SIMD dense (130 rows, incl. NULL key -> ELSE, NULL slot,
  // and wide 64-bit values).
  const LambScalar case_prog({{kInput, 0},
                              {kImm, 0},
                              {kImm, 1},
                              {kImm, 2},
                              {kNull, 0},
                              {kImm, 3},
                              {kBinary, 0, 1, BO::kEquals},
                              {kBinary, 0, 2, BO::kEquals},
                              {kSelect, 7, 0},
                              {kSelect, 6, 2}},
                             {}, {}, {4, 5, 3, 8},
                             {-1, 2, int64_t{1} << 40, -777});
  ASSERT_TRUE(case_prog.Valid());
  const LambScalar* cp[] = {&case_prog};
  StageProgram csp = StageProgram::Build(nullptr, cp);
  PlanStageRegions(csp);
  auto ck = JitInt64Kernels::CompileStage(case_prog, nullptr, {}, &csp);
  ASSERT_TRUE(ck);
  const LambScalar::Input cin{xs.data(), in_nulls.data()};
  std::vector<int64_t> cout(kRows, 0);
  std::vector<uint64_t> cn((kRows + 63) / 64, 0);
  ASSERT_EQ(ck->RunStage(&cin, nullptr, nullptr, kRows, cout.data(), cn.data()),
            kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const bool in_null = (i % 7 == 3);
    const bool exp_null = !in_null && xs[i] == 2;
    const bool got_null = ((cn[i >> 6] >> (i & 63U)) & 1U) != 0;
    EXPECT_EQ(got_null, exp_null) << "i=" << i;
    if (!exp_null) {
      const int64_t exp = (!in_null && xs[i] == -1) ? (int64_t{1} << 40) : -777;
      EXPECT_EQ(cout[i], exp) << "i=" << i;
    }
  }
}

TEST(JitTest, C8DivMagicI32NegPow2AndS8PrologueErrTagHoist) {
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using DK = LambScalar::DerivedKind;
  using Inst = LambScalar::Inst;
  constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
  constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
  constexpr int32_t kI32Min = std::numeric_limits<int32_t>::min();
  constexpr int32_t kI32Max = std::numeric_limits<int32_t>::max();

  // 1. Verify packed 32-bit GM magic in PopulateLambDerivedFrame w1[15..63].
  const LambScalar dm_prog(
      {{kInput, 0},
       {kFrameSlot, 0, 0},
       Inst::MakeDerived(DK::kDivMagicI64, 0, 0, ValueType::kInt64),
       {kBinary, 0, 1, BO::kModulo}});
  const std::array<int32_t, 16> d32s = {
      kI32Min, kI32Min + 1, -65536, -100, -7,  -3,    -2,          2,
      3,       5,           7,      10,   100, 65536, kI32Max - 1, kI32Max};
  const std::array<int32_t, 10> x32s = {
      kI32Min, kI32Min + 1, -1000003, -7, -1, 0, 1, 7, 999999, kI32Max};
  for (const int32_t d : d32s) {
    std::array<int64_t, 3> frame{d, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(dm_prog, frame));
    const uint64_t w1 = std::bit_cast<uint64_t>(frame[2]);
    ASSERT_NE(w1 & LambScalar::kDivMagicHasI32, 0ULL) << "d=" << d;
    const auto s32 =
        static_cast<uint32_t>((w1 & LambScalar::kDivMagicI32ShiftMask) >>
                              LambScalar::kDivMagicI32ShiftOff);
    const int32_t mul32 = std::bit_cast<int32_t>(
        static_cast<uint32_t>(w1 >> LambScalar::kDivMagicI32MulOff));
    for (const int32_t x : x32s) {
      const int64_t prod = static_cast<int64_t>(x) * mul32;
      uint32_t q = static_cast<uint32_t>(std::bit_cast<uint64_t>(prod) >> 32U);
      if (w1 & LambScalar::kDivMagicI32Add) q += std::bit_cast<uint32_t>(x);
      if (w1 & LambScalar::kDivMagicI32Sub) q -= std::bit_cast<uint32_t>(x);
      int32_t qs = std::bit_cast<int32_t>(q);
      if (s32 > 0) qs >>= s32;
      qs += static_cast<int32_t>(std::bit_cast<uint32_t>(qs) >> 31U);
      EXPECT_EQ(qs, x / d) << "x=" << x << " d=" << d;
    }
  }
  {
    std::array<int64_t, 3> wide{static_cast<int64_t>(kI32Max) + 1, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(dm_prog, wide));
    EXPECT_EQ(std::bit_cast<uint64_t>(wide[2]) & LambScalar::kDivMagicHasI32,
              0ULL);
    std::array<int64_t, 3> min64{kI64Min, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(dm_prog, min64));
    const uint64_t w1 = std::bit_cast<uint64_t>(min64[2]);
    EXPECT_EQ(w1 & LambScalar::kDivMagicHasI32, 0ULL);
    EXPECT_NE(w1 & LambScalar::kDivMagicNegPow2, 0ULL);
  }

  // 2. JIT kDivMagicI32 (proven i32 dividend `(x & 0x7FFFFFFF) - 1000000`) and
  //    kDivMagicNegPow2 (full i64 dividend) in scalar and SIMD dense (130
  //    rows).
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  constexpr size_t kRows = 130;
  const std::array<int64_t, 8> seeds = {kI64Min, kI64Min + 1, -123456789, -1, 0,
                                        1,       123456789,   kI64Max};
  std::vector<int64_t> xs(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    xs[i] =
        i < seeds.size() ? seeds[i] : static_cast<int64_t>(i * 7919) - 50000;
  }
  const LambScalar::Input in{xs.data(), nullptr};
  for (const int64_t d : {int64_t{3}, int64_t{-3}, int64_t{7}, int64_t{-7},
                          int64_t{100}, int64_t{kI32Max}}) {
    for (bool is_mod : {false, true}) {
      const LambScalar p(
          {{kInput, 0},
           {kImm, 0},
           {kCallBuiltin,
            0,
            1,
            {},
            ValueType::kInt64,
            {},
            ScalarFunctionId::kInternalBitAnd,
            2},
           {kImm, 1},
           {kBinary, 2, 3, BO::kSubtract},
           {kImm, 2},
           {kCallBuiltin,
            4,
            5,
            {},
            ValueType::kInt64,
            {},
            is_mod ? ScalarFunctionId::kMod : ScalarFunctionId::kDiv,
            2}},
          {}, {}, {}, {0x7FFFFFFF, 1000000, d});
      ASSERT_TRUE(p.Valid());
      for (bool rof : {false, true}) {
        const LambScalar* pp[] = {&p};
        StageProgram sp = StageProgram::Build(nullptr, pp);
        if (rof) PlanStageRegions(sp);
        auto k = JitInt64Kernels::CompileStage(p, nullptr, {}, &sp);
        ASSERT_TRUE(k);
        std::vector<int64_t> out(kRows, 0);
        std::vector<uint64_t> nf((kRows + 63) / 64, 0);
        ASSERT_EQ(
            k->RunStage(&in, nullptr, nullptr, kRows, out.data(), nf.data()),
            kRows);
        for (size_t i = 0; i < kRows; ++i) {
          const int64_t num = (xs[i] & 0x7FFFFFFF) - 1000000;
          ASSERT_EQ(out[i], is_mod ? (num % d) : (num / d))
              << "d=" << d << " mod=" << is_mod << " rof=" << rof << " i=" << i;
        }
      }
    }
  }
  for (const int64_t d :
       {int64_t{-2}, int64_t{-8}, -(int64_t{1} << 62), kI64Min}) {
    for (bool is_mod : {false, true}) {
      const LambScalar p(
          {{kInput, 0},
           {kImm, 0},
           {kCallBuiltin,
            0,
            1,
            {},
            ValueType::kInt64,
            {},
            is_mod ? ScalarFunctionId::kMod : ScalarFunctionId::kDiv,
            2}},
          {}, {}, {}, {d});
      for (bool rof : {false, true}) {
        const LambScalar* pp[] = {&p};
        StageProgram sp = StageProgram::Build(nullptr, pp);
        if (rof) PlanStageRegions(sp);
        auto k = JitInt64Kernels::CompileStage(p, nullptr, {}, &sp);
        ASSERT_TRUE(k);
        std::vector<int64_t> out(kRows, 0);
        std::vector<uint64_t> nf((kRows + 63) / 64, 0);
        ASSERT_EQ(
            k->RunStage(&in, nullptr, nullptr, kRows, out.data(), nf.data()),
            kRows);
        for (size_t i = 0; i < kRows; ++i) {
          ASSERT_EQ(out[i], is_mod ? (xs[i] % d) : (xs[i] / d))
              << "d=" << d << " mod=" << is_mod << " rof=" << rof << " i=" << i;
        }
      }
    }
  }

  // 3. S8: hoisted err_tag checks MUST NOT fire on empty, all-NULL, or
  //    short-circuited dense batches, and MUST fire on an active non-NULL lane.
  const LambScalar guarded_in(
      {{kInput, 0},
       {kUnary, 0, 0, {}, ValueType::kInt64, UnaryOperation::kIsTrue},
       {kInput, 1},
       Inst::MakeDerived(DK::kInSetDesc, 0, 0, ValueType::kInt64),
       Inst::MakeMask(LambScalar::MaskOp::kAndRight, 1),
       {kInSet, 2, 0},
       {kBinary, 1, 5, BO::kAnd}},
      {}, {0, 0, 0, 0, 0, 5, 0});
  ASSERT_TRUE(guarded_in.Valid());
  auto ki = JitInt64Kernels::CompileStage(guarded_in);
  ASSERT_TRUE(ki);
  std::vector<int64_t> cond(64, 0);
  std::vector<int64_t> vals(64, 42);
  uint64_t all_null = ~uint64_t{0};
  int64_t bad_in_lits[3] = {0, 0, LambScalar::kDerivedErrReplay};
  std::vector<int64_t> out64(64, -1);
  uint64_t nf64 = 0;
  const LambScalar::Input in_skip[2] = {{cond.data(), nullptr},
                                        {vals.data(), nullptr}};
  EXPECT_EQ(ki->RunStage(in_skip, bad_in_lits, nullptr, 0, out64.data(), &nf64),
            0U);
  EXPECT_EQ(
      ki->RunStage(in_skip, bad_in_lits, nullptr, 64, out64.data(), &nf64),
      64U);
  cond[5] = 1;
  const LambScalar::Input in_null[2] = {{cond.data(), nullptr},
                                        {vals.data(), &all_null}};
  EXPECT_EQ(
      ki->RunStage(in_null, bad_in_lits, nullptr, 64, out64.data(), &nf64),
      64U);
  EXPECT_EQ(
      ki->RunStage(in_skip, bad_in_lits, nullptr, 64, out64.data(), &nf64),
      UINT64_MAX);

  // 4. Cache key includes proven-i32 (bool_canonical) so a 32-bit GM magic
  //    kernel is never reused for a non-bool_canonical stage with |x| >= 2^31.
  ZoneMap zm_wide;
  zm_wide.Add(Value(int64_t{0}));
  zm_wide.Add(Value(int64_t{1} << 42));
  const Proven<bool> bc_true[] = {Proven<bool>{true}};
  const Guard<const ZoneMap*> g_wide[] = {Guard<const ZoneMap*>{&zm_wide}};
  const StageInputGuards sig_bc{.bool_canonical = bc_true};
  const StageInputGuards sig_wide{.zone_maps = g_wide};
  std::vector<int64_t> wide_xs(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    wide_xs[i] = (int64_t{1} << 40) + static_cast<int64_t>(i * 131 + 7);
  }
  const LambScalar::Input wide_in{wide_xs.data(), nullptr};
  for (bool is_mod : {false, true}) {
    const LambScalar raw_div(
        {{kInput, 0},
         {kImm, 0},
         {kCallBuiltin,
          0,
          1,
          {},
          ValueType::kInt64,
          {},
          is_mod ? ScalarFunctionId::kMod : ScalarFunctionId::kDiv,
          2}},
        {}, {}, {}, {3});
    ASSERT_TRUE(raw_div.Valid());
    const LambScalar div_p(
        {{kInput, 0},
         {kImm, 0},
         {kBinary, 0, 1, BO::kAdd},
         {kImm, 1},
         {kCallBuiltin,
          2,
          3,
          {},
          ValueType::kInt64,
          {},
          is_mod ? ScalarFunctionId::kMod : ScalarFunctionId::kDiv,
          2}},
        {}, {}, {}, {1, 3});
    ASSERT_TRUE(div_p.Valid());
    for (bool rof : {false, true}) {
      if (rof) (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
      for (const bool with_add : {false, true}) {
        const LambScalar& cur = with_add ? div_p : raw_div;
        const LambScalar* pp[] = {&cur};
        StageProgram sp = StageProgram::Build(nullptr, pp);
        if (rof) PlanStageRegions(sp);
        auto k_bc =
            JitInt64Kernels::CompileStage(cur, nullptr, {}, &sp, &sig_bc);
        ASSERT_TRUE(k_bc);
        auto k_wide =
            JitInt64Kernels::CompileStage(cur, nullptr, {}, &sp, &sig_wide);
        ASSERT_TRUE(k_wide);
        const bool is_tier_d = jit_detail::ResolveJitCompileTier(
                                   jit_detail::JitCompileTier::kTierB) ==
                               jit_detail::JitCompileTier::kTierD;
        EXPECT_EQ(k_wide->WasCacheHit(), is_tier_d)
            << "mod=" << is_mod << " rof=" << rof << " add=" << with_add;
        std::vector<int64_t> out(kRows, 0);
        std::vector<uint64_t> nf((kRows + 63) / 64, 0);
        ASSERT_EQ(k_wide->RunStage(&wide_in, nullptr, nullptr, kRows,
                                   out.data(), nf.data()),
                  kRows);
        for (size_t i = 0; i < kRows; ++i) {
          const int64_t num = with_add ? (wide_xs[i] + 1) : wide_xs[i];
          ASSERT_EQ(out[i], is_mod ? (num % 3) : (num / 3))
              << "mod=" << is_mod << " rof=" << rof << " add=" << with_add
              << " i=" << i;
        }
      }
    }
  }
}

TEST(JitTest, M9CompressStoreAndS7FourBands) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  const LambScalar flt(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BO::kGreaterThan}}, {}, {}, {},
      {0});
  const LambScalar proj({{kInput, 0},
                         {kInput, 1},
                         LambScalar::Inst{kCallBuiltin,
                                          0,
                                          1,
                                          {},
                                          ValueType::kInt64,
                                          {},
                                          ScalarFunctionId::kDiv,
                                          2}});
  ASSERT_TRUE(flt.Valid());
  ASSERT_TRUE(proj.Valid());
  auto k_sel = JitInt64Kernels::CompileSelection(flt);
  auto k_fp = JitInt64Kernels::CompileStage(proj, &flt);
  ASSERT_TRUE(k_sel && k_fp);

  constexpr size_t kN = 4 * 64 + 17;
  std::vector<int64_t> cond(kN, 0), num(kN, 0), den(kN, 0);
  std::vector<uint64_t> num_null(5, 0);
  std::vector<uint32_t> expected_rows;
  // Block 0: 0 kept; Block 1: 3 kept (sparse); Block 2: 30 kept (mid);
  // Block 3: 64 kept (dense); Tail: 5 kept. Non-passing lanes carry den == 0
  // and must never trigger a division-by-zero error.
  for (size_t i = 0; i < kN; ++i) {
    const size_t blk = i / 64;
    const size_t off = i % 64;
    const bool keep = (blk == 1 && (off == 0 || off == 19 || off == 63)) ||
                      (blk == 2 && (off % 2 == 0) && off < 60) || (blk == 3) ||
                      (blk == 4 && (off == 0 || off == 4 || off == 10 ||
                                    off == 15 || off == 16));
    cond[i] = keep ? 1 : -1;
    num[i] = static_cast<int64_t>(i * 7 + 11);
    den[i] = keep ? static_cast<int64_t>((i % 5) + 1) : 0;
    if (keep && (i % 9 == 0)) num_null[blk] |= (uint64_t{1} << off);
    if (keep) expected_rows.push_back(static_cast<uint32_t>(i));
  }

  for (bool nullable : {false, true}) {
    std::vector<uint32_t> sel_rows(kN, UINT32_MAX);
    const LambScalar::Input fin{cond.data(), nullptr};
    ASSERT_EQ(k_sel->RunSelection(&fin, nullptr, nullptr, kN, sel_rows.data()),
              expected_rows.size());
    for (size_t k = 0; k < expected_rows.size(); ++k) {
      ASSERT_EQ(sel_rows[k], expected_rows[k]);
    }

    std::vector<int64_t> out(kN, -1);
    const size_t nw = (expected_rows.size() + 63) / 64;
    std::vector<uint64_t> out_null(nw + 1, ~0ULL);
    std::vector<uint32_t> fp_rows(kN, UINT32_MAX);
    const LambScalar::Input pin[] = {
        {num.data(), nullable ? num_null.data() : nullptr},
        {den.data(), nullptr}};
    ASSERT_EQ(k_fp->RunStage(pin, nullptr, nullptr, kN, out.data(),
                             out_null.data(), &fin, nullptr, fp_rows.data()),
              expected_rows.size())
        << "nullable=" << nullable;
    EXPECT_EQ(out_null[nw], ~0ULL);
    for (size_t k = 0; k < expected_rows.size(); ++k) {
      const uint32_t r = expected_rows[k];
      ASSERT_EQ(fp_rows[k], r);
      const bool exp_null =
          nullable && ((num_null[r / 64] >> (r % 64)) & 1ULL) != 0ULL;
      const bool got_null = ((out_null[k / 64] >> (k % 64)) & 1ULL) != 0ULL;
      ASSERT_EQ(got_null, exp_null) << "nullable=" << nullable << " k=" << k;
      if (!exp_null) ASSERT_EQ(out[k], num[r] / den[r]);
    }
    const uint32_t rem = static_cast<uint32_t>(expected_rows.size() & 63U);
    if (rem != 0U) EXPECT_EQ(out_null[nw - 1] >> rem, 0ULL);
  }
}

TEST(JitTest, E19IntegerOptFactsAndDivMagicFrameSlot) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using DK = LambScalar::DerivedKind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  const LambScalar prog({{kInput, 0},
                         {kImm, 0},
                         {kBinary, 0, 1, BO::kMultiply},
                         {kBinary, 2, 0, BO::kMultiply},
                         {kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2},
                         {kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kMod, 2},
                         {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kAbs, 1},
                         {kInput, 1},
                         {kBinary, 6, 7, BO::kShiftLeft}},
                        {2, 3, 4, 5, 6, 8}, {}, {}, {8});
  ASSERT_TRUE(prog.Valid());
  ZoneMap zm_x, zm_sh;
  zm_x.AddIntRange(0, 10000, 131);
  zm_sh.AddIntRange(0, 5, 131);
  const std::array<Guard<const ZoneMap*>, 2> zms{Guard<const ZoneMap*>{&zm_x},
                                                 Guard<const ZoneMap*>{&zm_sh}};
  StageInputGuards guards;
  guards.zone_maps = zms;
  auto k = JitInt64Kernels::CompileStage(prog, nullptr, {}, nullptr, &guards);
  ASSERT_TRUE(k);

  constexpr size_t kN = 131;
  std::vector<int64_t> x(kN), sh(kN);
  for (size_t i = 0; i < kN; ++i) {
    x[i] = static_cast<int64_t>(i * 37);
    sh[i] = static_cast<int64_t>(i % 6);
  }
  const LambScalar::Input in[] = {{x.data(), nullptr}, {sh.data(), nullptr}};
  std::array<std::vector<int64_t>, 6> out;
  std::array<std::vector<uint64_t>, 6> nf;
  std::array<LambScalar::Output, 6> outs{};
  for (size_t r = 0; r < 6; ++r) {
    out[r].assign(kN, -1);
    nf[r].assign(3, ~0ULL);
    outs[r] = {r == 0 ? in : nullptr, nullptr, out[r].data(), nf[r].data()};
  }
  ASSERT_EQ(k->RunStage(outs, nullptr, kN), kN);

  for (size_t i = 0; i < kN; ++i) {
    ASSERT_EQ(out[0][i], x[i] * 8);
    ASSERT_EQ(out[1][i], x[i] * 8 * x[i]);
    ASSERT_EQ(out[2][i], x[i] / 8);
    ASSERT_EQ(out[3][i], x[i] % 8);
    ASSERT_EQ(out[4][i], x[i]);
    ASSERT_EQ(out[5][i], x[i] << sh[i]);
  }

  LambScalar dm(
      {{kInput, 0},
       {kFrameSlot, 0},
       LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 0, 0, VT::kInt64),
       {kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2}});
  dm.SyncSlotCounts();
  ASSERT_TRUE(dm.Valid());
  ZoneMap zm_dx;
  zm_dx.AddIntRange(-100000, 100000, 131);
  const std::array<Guard<const ZoneMap*>, 1> dx_zms{
      Guard<const ZoneMap*>{&zm_dx}};
  StageInputGuards i32_g;
  i32_g.zone_maps = dx_zms;
  auto kd = JitInt64Kernels::CompileStage(dm, nullptr, {}, nullptr, &i32_g);
  ASSERT_TRUE(kd);
  std::vector<int64_t> dx(kN), dout(kN, 0);
  std::vector<uint64_t> dnf(3, 0);
  for (size_t i = 0; i < kN; ++i) dx[i] = static_cast<int64_t>(i) * 19 - 1000;
  const LambScalar::Input din{dx.data(), nullptr};
  for (int64_t d : {int64_t{7}, int64_t{-7}, int64_t{1}, int64_t{-1}}) {
    std::array<int64_t, 3> frame{d, 0, 0};
    ASSERT_TRUE(PopulateLambDerivedFrame(dm, frame));
    ASSERT_EQ(
        kd->RunStage(&din, frame.data(), nullptr, kN, dout.data(), dnf.data()),
        kN)
        << "d=" << d;
    for (size_t i = 0; i < kN; ++i) ASSERT_EQ(dout[i], dx[i] / d);
  }
  std::array<int64_t, 3> fzero{0, 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(dm, fzero));
  EXPECT_EQ(
      kd->RunStage(&din, fzero.data(), nullptr, kN, dout.data(), dnf.data()),
      UINT64_MAX);
  const std::array<uint64_t, 3> all_null{~0ULL, ~0ULL, 0b111ULL};
  const LambScalar::Input din_null{dx.data(), all_null.data()};
  EXPECT_EQ(kd->RunStage(&din_null, fzero.data(), nullptr, kN, dout.data(),
                         dnf.data()),
            kN);
}

TEST(JitTest, E20DoubleOptCoalescingAndEdgeCases) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using VT = ValueType;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };
  constexpr size_t kN = 70;
  const double big = 1e308;
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();

  const LambScalar div_ovf({{kImm, 0, 0, {}, VT::kDouble},
                            {kInput, 0, 0, {}, VT::kDouble},
                            {kBinary, 1, 1, BO::kMultiply, VT::kDouble},
                            {kBinary, 0, 2, BO::kDivide, VT::kDouble}},
                           {}, {}, {}, {bits(1.0)});
  const LambScalar mul_zero({{kInput, 0, 0, {}, VT::kDouble},
                             {kImm, 0, 0, {}, VT::kDouble},
                             {kBinary, 0, 0, BO::kMultiply, VT::kDouble},
                             {kBinary, 2, 1, BO::kMultiply, VT::kDouble}},
                            {}, {}, {}, {bits(0.0)});
  const LambScalar add_null({{kInput, 0, 0, {}, VT::kDouble},
                             {kInput, 1, 0, {}, VT::kDouble},
                             {kBinary, 0, 0, BO::kMultiply, VT::kDouble},
                             {kBinary, 2, 1, BO::kAdd, VT::kDouble}});
  const LambScalar add_one({{kInput, 0, 0, {}, VT::kDouble},
                            {kImm, 0, 0, {}, VT::kDouble},
                            {kBinary, 0, 1, BO::kAdd, VT::kDouble}},
                           {}, {}, {}, {bits(1.0)});
  const LambScalar add_pair({{kInput, 0, 0, {}, VT::kDouble},
                             {kInput, 1, 0, {}, VT::kDouble},
                             {kBinary, 0, 1, BO::kAdd, VT::kDouble}});

  ZoneMap zm_fin;
  zm_fin.AddDouble(-big);
  zm_fin.AddDouble(big);
  const std::array<Guard<const ZoneMap*>, 1> fin_zms{
      Guard<const ZoneMap*>{&zm_fin}};
  StageInputGuards fin_g;
  fin_g.zone_maps = fin_zms;
  auto k_do =
      JitInt64Kernels::CompileStage(div_ovf, nullptr, {}, nullptr, &fin_g);
  auto k_mz =
      JitInt64Kernels::CompileStage(mul_zero, nullptr, {}, nullptr, &fin_g);
  auto k_an = JitInt64Kernels::CompileStage(add_null);
  auto k_ao = JitInt64Kernels::CompileStage(add_one);
  auto k_ap = JitInt64Kernels::CompileStage(add_pair);
  ASSERT_TRUE(k_do && k_mz && k_an && k_ao && k_ap);

  std::vector<int64_t> xs(kN, bits(1.0)), ys(kN, bits(-0.0)), out(kN, 0);
  std::array<uint64_t, 2> nf{0, 0}, yn{0, 0};
  xs[60] = bits(big);
  const LambScalar::Input in1{xs.data(), nullptr};
  EXPECT_EQ(k_do->RunStage(&in1, nullptr, nullptr, kN, out.data(), nf.data()),
            UINT64_MAX);
  EXPECT_EQ(k_mz->RunStage(&in1, nullptr, nullptr, kN, out.data(), nf.data()),
            UINT64_MAX);

  yn[0] = uint64_t{1} << 60U;
  const LambScalar::Input in_an[] = {{xs.data(), nullptr},
                                     {ys.data(), yn.data()}};
  EXPECT_EQ(k_an->RunStage(in_an, nullptr, nullptr, kN, out.data(), nf.data()),
            UINT64_MAX);

  std::fill(xs.begin(), xs.end(), bits(inf));
  xs[1] = bits(nan);
  ASSERT_EQ(k_ao->RunStage(&in1, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ(out[0], bits(inf));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(out[1])));

  std::fill(xs.begin(), xs.end(), bits(-0.0));
  const LambScalar::Input in_nz[] = {{xs.data(), nullptr},
                                     {ys.data(), nullptr}};
  ASSERT_EQ(k_ap->RunStage(in_nz, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ(out[0], bits(-0.0));
  EXPECT_EQ(out[kN - 1], bits(-0.0));

  // B3: SAFE_ADD(double) must include fp_fin in its cache key so an unguarded
  // kernel invoked with inf does not reuse a finite-guarded compilation.
  using SF = ScalarFunctionId;
  const LambScalar safe_add_d(
      {{kInput, 0, 0, {}, VT::kDouble},
       {kImm, 0, 0, {}, VT::kDouble},
       {kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kSafeAdd, 2}},
      {}, {}, {}, {bits(1.0)});
  ASSERT_TRUE(safe_add_d.Valid());
  auto k_sa_fin =
      JitInt64Kernels::CompileStage(safe_add_d, nullptr, {}, nullptr, &fin_g);
  auto k_sa_any = JitInt64Kernels::CompileStage(safe_add_d);
  ASSERT_TRUE(k_sa_fin && k_sa_any);
  const bool is_tier_d =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) ==
      jit_detail::JitCompileTier::kTierD;
  if (!is_tier_d) EXPECT_FALSE(k_sa_any->WasCacheHit());
  std::fill(xs.begin(), xs.end(), bits(2.0));
  xs[3] = bits(inf);
  xs[7] = bits(nan);
  nf = {0, 0};
  ASSERT_EQ(
      k_sa_any->RunStage(&in1, nullptr, nullptr, kN, out.data(), nf.data()),
      kN);
  EXPECT_EQ((nf[0] >> 3U) & 1ULL, 0ULL);
  EXPECT_EQ(out[3], bits(inf));
  EXPECT_EQ((nf[0] >> 7U) & 1ULL, 0ULL);
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(out[7])));

  // B2: guarded shift amount [0, 5] with an out-of-range value on a NULL lane
  // must stay masked (no poison/UB).
  const LambScalar sh_prog(
      {{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, BO::kShiftLeft, VT::kInt64}});
  ZoneMap zm_sh;
  zm_sh.AddIntRange(0, 5, static_cast<int64_t>(kN));
  const std::array<Guard<const ZoneMap*>, 2> sh_zms{
      Guard<const ZoneMap*>{nullptr}, Guard<const ZoneMap*>{&zm_sh}};
  StageInputGuards sh_g;
  sh_g.zone_maps = sh_zms;
  auto k_sh =
      JitInt64Kernels::CompileStage(sh_prog, nullptr, {}, nullptr, &sh_g);
  ASSERT_TRUE(k_sh);
  std::vector<int64_t> sx(kN, 5), ss(kN, 2);
  ss[5] = 999;
  std::array<uint64_t, 2> snull{uint64_t{1} << 5U, 0};
  const LambScalar::Input sin[] = {{sx.data(), nullptr},
                                   {ss.data(), snull.data()}};
  nf = {0, 0};
  ASSERT_EQ(k_sh->RunStage(sin, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ((nf[0] >> 5U) & 1ULL, 1ULL);
  EXPECT_EQ(out[0], 20);
  EXPECT_EQ(out[6], 20);

  // Double/int edge parity: SIGN(±0/NaN), GREATEST/LEAST with NaN,
  // ROUND/TRUNC with NaN, SAFE_ADD int64 overflow -> NULL, and inf * 0.
  const LambScalar edges(
      {{kInput, 0, 0, {}, VT::kDouble},
       {kImm, 0, 0, {}, VT::kDouble},
       {kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kSign, 1},
       {kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kGreatest, 2},
       {kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kLeast, 2},
       {kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kRound, 1},
       {kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kTrunc, 1}},
      {2, 3, 4, 5, 6}, {}, {}, {bits(3.0)});
  ASSERT_TRUE(edges.Valid());
  auto k_ed = JitInt64Kernels::CompileStage(edges);
  ASSERT_TRUE(k_ed);
  std::vector<int64_t> ex(kN, bits(0.0));
  ex[1] = bits(-0.0);
  ex[2] = bits(nan);
  ex[3] = bits(-4.0);
  const LambScalar::Input ein{ex.data(), nullptr};
  std::array<std::vector<int64_t>, 5> eout;
  std::array<std::array<uint64_t, 2>, 5> enf{};
  std::array<LambScalar::Output, 5> eouts{};
  for (size_t r = 0; r < 5; ++r) {
    eout[r].assign(kN, 0);
    eouts[r] = {r == 0 ? &ein : nullptr, nullptr, eout[r].data(),
                enf[r].data()};
  }
  ASSERT_EQ(k_ed->RunStage(eouts, nullptr, kN), kN);
  EXPECT_EQ(std::bit_cast<double>(eout[0][0]), 0.0);
  EXPECT_EQ(std::bit_cast<double>(eout[0][1]), 0.0);
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(eout[0][2])));
  EXPECT_EQ(std::bit_cast<double>(eout[0][3]), -1.0);
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(eout[1][2])));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(eout[2][2])));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(eout[3][2])));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(eout[4][2])));

  const LambScalar safe_i64(
      {{kInput, 0},
       {kImm, 0},
       {kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kSafeAdd, 2}},
      {}, {}, {}, {1});
  ASSERT_TRUE(safe_i64.Valid());
  auto k_si = JitInt64Kernels::CompileStage(safe_i64);
  ASSERT_TRUE(k_si);
  std::vector<int64_t> ix(kN, 10);
  ix[4] = std::numeric_limits<int64_t>::max();
  const LambScalar::Input iin{ix.data(), nullptr};
  nf = {0, 0};
  ASSERT_EQ(k_si->RunStage(&iin, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ(out[0], 11);
  EXPECT_EQ((nf[0] >> 4U) & 1ULL, 1ULL);

  const LambScalar inf_mul_z({{kInput, 0, 0, {}, VT::kDouble},
                              {kImm, 0, 0, {}, VT::kDouble},
                              {kBinary, 0, 1, BO::kMultiply, VT::kDouble}},
                             {}, {}, {}, {bits(0.0)});
  ASSERT_TRUE(inf_mul_z.Valid());
  auto k_imz = JitInt64Kernels::CompileStage(inf_mul_z);
  ASSERT_TRUE(k_imz);
  std::fill(xs.begin(), xs.end(), bits(inf));
  ASSERT_EQ(k_imz->RunStage(&in1, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(out[0])));
}

TEST(JitTest, L18LazyVariantsTierC0TailAndSlabFallback) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const LambScalar prog(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {91919});
  const uint64_t c0 = jit_detail::TotalJitCompilesForTest();
  auto k = JitInt64Kernels::CompileStage(prog);
  ASSERT_TRUE(k);
  // Recipe-only CompileStage performs zero LLVM compiles until the first
  // JIT-eligible batch.
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c0);

  constexpr size_t kN = 100;
  std::vector<int64_t> x(kN), out(kN, 0);
  std::vector<uint32_t> sel(kN);
  for (size_t i = 0; i < kN; ++i) {
    x[i] = static_cast<int64_t>(i * 3);
    sel[i] = static_cast<uint32_t>(kN - 1 - i);
  }
  std::array<uint64_t, 3> nf{~0ULL, ~0ULL, ~0ULL};
  const LambScalar::Input in_nn{x.data(), nullptr};
  const bool is_tier_d =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) ==
      jit_detail::JitCompileTier::kTierD;
  ASSERT_EQ(k->RunStage(&in_nn, nullptr, nullptr, 16, out.data(), nf.data()),
            16U);
  if (!is_tier_d) EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c0);
  ASSERT_EQ(k->RunStage(&in_nn, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  const uint64_t c1 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(c1 - c0, 1U);
  EXPECT_EQ(nf[0], 0ULL);
  EXPECT_EQ(nf[1], 0ULL);
  EXPECT_EQ(nf[2], ~0ULL);
  for (size_t i = 0; i < kN; ++i) ASSERT_EQ(out[i], x[i] + 91919);

  const std::array<uint64_t, 2> bm{uint64_t{1} << 5U, uint64_t{1} << 35U};
  const LambScalar::Input in_nb{x.data(), bm.data()};
  ASSERT_EQ(k->RunStage(&in_nb, nullptr, nullptr, kN, out.data(), nf.data()),
            kN);
  const uint64_t c2 = jit_detail::TotalJitCompilesForTest();
  EXPECT_EQ(c2 - c1, 1U);
  EXPECT_EQ(nf[0], bm[0]);
  EXPECT_EQ(nf[1], bm[1]);

  {
    const auto stats = jit_detail::GetJitSlabStatsForTest();
    const jit_detail::ScopedJitSlabCapForTest cap(stats.committed_bytes);
    ASSERT_EQ(
        k->RunStage(&in_nn, nullptr, sel.data(), kN, out.data(), nf.data()),
        kN);
    EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c2);
    for (size_t i = 0; i < kN; ++i) ASSERT_EQ(out[i], x[sel[i]] + 91919);
  }
  // Transient slab shortfall must not permanently latch failure once capacity
  // is restored.
  ASSERT_EQ(k->RunStage(&in_nn, nullptr, sel.data(), kN, out.data(), nf.data()),
            kN);
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - c2, 1U);

  const LambScalar warm_prog(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kSubtract}}, {},
      {}, {}, {42424});
  IrDumpCapture dump;
  auto kw = JitInt64Kernels::CompileStage(warm_prog);
  ASSERT_TRUE(kw);
  EXPECT_TRUE(dump.ReadMatching("tinylamb_scalar_stage", ".pre.ll").empty());
  ASSERT_TRUE(kw->WarmStageVariantForTest(1));
  EXPECT_TRUE(dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll").empty());
  EXPECT_EQ(dump.ReadMatching("tinylamb_scalar_stage_warm-", ".pre.ll").size(),
            1U);
}

TEST(JitTest, L18ConcurrentFirstVariantAndCancelFallback) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  constexpr size_t kN = 100;
  constexpr size_t kWorkers = 8;
  const LambScalar race_prog(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {733107});
  auto kr = JitInt64Kernels::CompileStage(race_prog);
  ASSERT_TRUE(kr);
  DrainBackgroundTasksForTest();
  const uint64_t before = jit_detail::TotalJitCompilesForTest();
  std::atomic<size_t> mismatches{0};

  const Status st = RunParallelTasks(kWorkers, [&](size_t w) {
    std::vector<int64_t> x(kN), out(kN, 0);
    std::array<uint64_t, 2> nf{~0ULL, ~0ULL};
    for (size_t i = 0; i < kN; ++i) x[i] = static_cast<int64_t>(w * 1000 + i);
    const LambScalar::Input in{x.data(), nullptr};
    if (kr->RunStage(&in, nullptr, nullptr, kN, out.data(), nf.data()) != kN) {
      mismatches.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    for (size_t i = 0; i < kN; ++i) {
      if (out[i] != x[i] + 733107) {
        mismatches.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  ASSERT_EQ(st, Status::kSuccess);
  DrainBackgroundTasksForTest();
  {
    std::vector<int64_t> px(kN), pout(kN, 0);
    std::array<uint64_t, 2> pnf{~0ULL, ~0ULL};
    for (size_t i = 0; i < kN; ++i) px[i] = static_cast<int64_t>(i);
    const LambScalar::Input pin{px.data(), nullptr};
    ASSERT_EQ(kr->RunStage(&pin, nullptr, nullptr, kN, pout.data(), pnf.data()),
              kN);
    for (size_t i = 0; i < kN; ++i) EXPECT_EQ(pout[i], px[i] + 733107);
  }

  EXPECT_EQ(mismatches.load(), 0U);
  EXPECT_LE(jit_detail::TotalJitCompilesForTest() - before, 1U);

  const LambScalar cancel_prog(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {733109});
  auto kc = JitInt64Kernels::CompileStage(cancel_prog);
  ASSERT_TRUE(kc);
  DrainBackgroundTasksForTest();
  const uint64_t c_before = jit_detail::TotalJitCompilesForTest();
  std::vector<int64_t> x(kN), out(kN, 0);
  std::array<uint64_t, 2> nf{0, 0};
  for (size_t i = 0; i < kN; ++i) x[i] = static_cast<int64_t>(i);
  const LambScalar::Input in{x.data(), nullptr};
  {
    std::atomic<bool> cancel{true};
    ScopedStatementDeadline guard(0, &cancel);
    ASSERT_EQ(kc->RunStage(&in, nullptr, nullptr, kN, out.data(), nf.data()),
              kN);
  }
  {
    ScopedStatementDeadline expired(1);
    ASSERT_EQ(kc->RunStage(&in, nullptr, nullptr, kN, out.data(), nf.data()),
              kN);
  }

  DrainBackgroundTasksForTest();
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), c_before);
  for (size_t i = 0; i < kN; ++i) ASSERT_EQ(out[i], x[i] + 733109);
}

TEST(JitTest, M12ContextPoolReuseAndReleaseCode) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Mode = jit_detail::JitCacheRegistry::Mode;
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                       Mode::kReleaseCode);
  EXPECT_EQ(jit_detail::IdleJitContextsForTest(), 0U);
  const uint64_t r0 = jit_detail::TotalJitContextReusesForTest();

  const LambScalar p1(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {100001});
  const LambScalar p2(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {100002});
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(p1)));
  EXPECT_GE(jit_detail::IdleJitContextsForTest(), 1U);
  ASSERT_TRUE(WarmStage(JitInt64Kernels::CompileStage(p2)));
  EXPECT_GT(jit_detail::TotalJitContextReusesForTest(), r0);

  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                       Mode::kReleaseCode);
  EXPECT_EQ(jit_detail::IdleJitContextsForTest(), 0U);
}

TEST(JitTest, Q14bPreferVectorWidthCacheIsolation) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  IrDumpCapture dump;
  const LambScalar stage(
      {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {}, {},
      {}, {881122});
  const JitGroupAggSpec ga[] = {
      {.kind = JitStageAggKind::kSumDouble, .meta_kind_byte = 3}};
  const bool is_tier_d =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) ==
      jit_detail::JitCompileTier::kTierD;

  auto s_def = JitInt64Kernels::CompileStage(stage);
  auto g_def = JitInt64Kernels::CompileGroupedAggStage(ga);
  ASSERT_TRUE(s_def && g_def && !s_def->WasCacheHit() && !g_def->WasCacheHit());

  constexpr size_t kN = 130;
  std::vector<int64_t> x(kN), out(kN, 0);
  for (size_t i = 0; i < kN; ++i) x[i] = static_cast<int64_t>(i);
  std::array<uint64_t, 3> nf{0, 0, 0};
  const LambScalar::Input in{x.data(), nullptr};

  for (const char* w : {"256", "512"}) {
    const ScopedEnvVar pw("TINYLAMB_JIT_PREFER_VECTOR_WIDTH", w);
    EXPECT_EQ(jit_detail::PreferJitVectorWidth(),
              std::string_view(w) == "256" ? 256U : 512U);
    auto s1 = JitInt64Kernels::CompileStage(stage);
    auto s2 = JitInt64Kernels::CompileStage(stage);
    auto g1 = JitInt64Kernels::CompileGroupedAggStage(ga);
    auto g2 = JitInt64Kernels::CompileGroupedAggStage(ga);
    ASSERT_TRUE(s1 && s2 && g1 && g2);
    EXPECT_FALSE(s1->WasCacheHit()) << w;
    EXPECT_TRUE(s2->WasCacheHit()) << w;
    EXPECT_FALSE(g1->WasCacheHit()) << w;
    EXPECT_TRUE(g2->WasCacheHit()) << w;
    ASSERT_EQ(s1->RunStage(&in, nullptr, nullptr, kN, out.data(), nf.data()),
              kN);
    for (size_t i = 0; i < kN; ++i) ASSERT_EQ(out[i], x[i] + 881122);
  }
  if (!is_tier_d) {
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const std::string joined = [&] {
      std::string s;
      for (const auto& p : pres) s += p;
      return s;
    }();
    EXPECT_NE(joined.find("\"prefer-vector-width\"=\"256\""),
              std::string::npos);
    EXPECT_NE(joined.find("\"prefer-vector-width\"=\"512\""),
              std::string::npos);
  }
}

TEST(JitTest, TwoPhaseGroupAggRejectionIsAtomic) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  static_assert(!std::is_copy_constructible_v<CompiledInConstantSet>);
  static_assert(!std::is_copy_assignable_v<CompiledInConstantSet>);
  static_assert(!std::is_move_constructible_v<CompiledInConstantSet>);
  static_assert(!std::is_move_assignable_v<CompiledInConstantSet>);
  using Agg = JitStageAggKind;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const JitGroupAggSpec specs[] = {
      {.kind = Agg::kCountStar},
      {.kind = Agg::kSumInt64, .meta_kind_byte = 1, .nullable = true},
      {.kind = Agg::kMinDouble, .meta_kind_byte = 3, .nullable = true},
      {.kind = Agg::kSumDouble,
       .meta_kind_byte = 3,
       .nullable = true,
       .lazy_exact_f64 = true},
  };
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel);

  // Case 1: COUNT(*) overflow on row 1 leaves group 0's row-1 updates untouched
  // (row 0 succeeds on group 1).
  {
    AggStateBuf st(kernel->AggLayout(), 2);
    st.SetCount(0, 0, std::numeric_limits<int64_t>::max());
    const uint32_t gids[] = {1, 0, 1};
    const int64_t sums[] = {10, 20, 30};
    const int64_t mins[] = {bits(5.0), bits(2.0), bits(1.0)};
    const int64_t dsums[] = {bits(1.0), bits(2.0), bits(3.0)};
    const int64_t* vals[] = {nullptr, sums, mins, dsums};
    const uint64_t zero_bm = 0;
    const uint64_t* nulls[] = {nullptr, &zero_bm, &zero_bm, &zero_bm};

    EXPECT_EQ(RunGroupAgg(kernel, gids, 3, vals, nulls, st.data()), 1U);

    EXPECT_EQ(st.Count(1, 0), 1);
    EXPECT_EQ(st.Value(1, 1), 10);
    EXPECT_EQ(st.Count(0, 0), std::numeric_limits<int64_t>::max());
    EXPECT_EQ(st.Count(0, 1), 0);
    EXPECT_FALSE(st.NonEmpty(0, 2));
    EXPECT_FALSE(st.NonEmpty(0, 3));
  }

  // Case 2: NaN MIN(double) on row 1 rejects atomically with no partial update.
  {
    AggStateBuf st(kernel->AggLayout(), 2);
    const uint32_t gids[] = {0, 0};
    const int64_t sums[] = {7, 99};
    const int64_t mins[] = {bits(4.0), bits(nan)};
    const int64_t dsums[] = {bits(2.0), bits(8.0)};
    const int64_t* vals[] = {nullptr, sums, mins, dsums};
    const uint64_t zero_bm = 0;
    const uint64_t* nulls[] = {nullptr, &zero_bm, &zero_bm, &zero_bm};

    EXPECT_EQ(RunGroupAgg(kernel, gids, 2, vals, nulls, st.data()), 1U);

    EXPECT_EQ(st.Count(0, 0), 1);
    EXPECT_EQ(st.Value(0, 1), 7);
    EXPECT_EQ(st.Value(0, 2), bits(4.0));
    EXPECT_EQ(st.Value(0, 3), bits(2.0));
  }

  // Case 3: inexact lazy SUM(double) on row 1 (0.1 + 0.2) rejects atomically.
  {
    AggStateBuf st(kernel->AggLayout(), 2);
    const uint32_t gids[] = {0, 0};
    const int64_t sums[] = {3, 50};
    const int64_t mins[] = {bits(9.0), bits(1.0)};
    const int64_t dsums[] = {bits(0.1), bits(0.2)};
    const int64_t* vals[] = {nullptr, sums, mins, dsums};
    const uint64_t zero_bm = 0;
    const uint64_t* nulls[] = {nullptr, &zero_bm, &zero_bm, &zero_bm};

    EXPECT_EQ(RunGroupAgg(kernel, gids, 2, vals, nulls, st.data()), 1U);

    EXPECT_EQ(st.Count(0, 0), 1);
    EXPECT_EQ(st.Value(0, 1), 3);
    EXPECT_EQ(st.Value(0, 2), bits(9.0));
    EXPECT_EQ(st.Value(0, 3), bits(0.1));
  }
}

TEST(JitTest, MultiVarCharCompareUsesCompareTextHelperAndLicmHint) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using VT = ValueType;
  const LambScalar prog({{kInput, 0, 0, {}, VT::kVarChar},
                         {kInput, 1, 0, {}, VT::kVarChar},
                         {kInput, 2, 0, {}, VT::kVarChar},
                         {kBinary, 0, 1, Op::kEquals, VT::kInt64},
                         {kBinary, 1, 2, Op::kLessThan, VT::kInt64},
                         {kBinary, 0, 2, Op::kNotEquals, VT::kInt64}},
                        {3, 4, 5});
  ASSERT_TRUE(prog.Valid());
  IrDumpCapture dump;
  auto kernel = JitInt64Kernels::CompileStage(prog);
  ASSERT_TRUE(WarmStage(kernel, /*variant=*/1));
  const auto pres = dump.ReadMatching("tinylamb_scalar_stage_warm-", ".pre.ll");
  ASSERT_EQ(pres.size(), 1U);
  const auto cmp_decl = ExtractIrDeclare(pres[0], "TinylambCompareTextOrd");
  ASSERT_FALSE(cmp_decl.empty());
  EXPECT_EQ(pres[0].find("@TinylambCompareText("), std::string::npos);
  const auto cmp_attrs = ExtractAttrGroup(pres[0], cmp_decl);
  EXPECT_NE(cmp_attrs.find("memory(read"), std::string::npos) << cmp_attrs;
  EXPECT_EQ(cmp_attrs.find("inaccessiblemem: readwrite"), std::string::npos)
      << cmp_attrs;
  EXPECT_EQ(cmp_attrs.find("errnomem: readwrite"), std::string::npos)
      << cmp_attrs;
  EXPECT_EQ(pres[0].find("llvm.licm.disable"), std::string::npos);
  EXPECT_EQ(pres[0].find("llvm.loop.licm.disable"), std::string::npos);

  const std::string long_a = "alpha_long_string_value_01";
  const std::string long_b = "beta_long_string_value_02";
  const StringSlice c0[] = {
      StringSlice::MakeInline("aa"),
      StringSlice::MakePointer(long_a.data(),
                               static_cast<uint32_t>(long_a.size())),
      StringSlice::MakeInline("zz"),
      StringSlice::MakeInline(""),
  };
  const StringSlice c1[] = {
      StringSlice::MakeInline("aa"),
      StringSlice::MakePointer(long_b.data(),
                               static_cast<uint32_t>(long_b.size())),
      StringSlice::MakeInline("mm"),
      StringSlice::MakeInline("aa"),
  };
  const StringSlice c2[] = {
      StringSlice::MakeInline("bb"),
      StringSlice::MakePointer(long_b.data(),
                               static_cast<uint32_t>(long_b.size())),
      StringSlice::MakeInline("aa"),
      StringSlice::MakeInline("aa"),
  };
  const uint64_t n0 = uint64_t{1} << 3U;
  const LambScalar::Input in[] = {{c0, &n0}, {c1, nullptr}, {c2, nullptr}};
  std::array<std::array<int64_t, 4>, 3> out{};
  std::array<uint64_t, 3> onf{};
  const LambScalar::Output outs[] = {
      {in, nullptr, out[0].data(), &onf[0]},
      {nullptr, nullptr, out[1].data(), &onf[1]},
      {nullptr, nullptr, out[2].data(), &onf[2]},
  };

  ASSERT_EQ(kernel->RunStage(outs, nullptr, 4), 4U);

  EXPECT_EQ(out[0][0], 1);
  EXPECT_EQ(out[1][0], 1);
  EXPECT_EQ(out[2][0], 1);
  EXPECT_EQ(out[0][1], 0);
  EXPECT_EQ(out[1][1], 0);
  EXPECT_EQ(out[2][1], 1);
  EXPECT_EQ(out[0][2], 0);
  EXPECT_EQ(out[1][2], 0);
  EXPECT_EQ(out[2][2], 1);
  EXPECT_EQ((onf[0] >> 3U) & 1ULL, 1ULL);
  EXPECT_EQ((onf[1] >> 3U) & 1ULL, 0ULL);
  EXPECT_EQ(out[1][3], 0);
  EXPECT_EQ((onf[2] >> 3U) & 1ULL, 1ULL);
}

TEST(JitTest, ReduceStageMixedDirectAndFilteredMultiAgg) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using enum LambScalar::Kind;
  using Agg = JitStageAggKind;
  using Op = BinaryOperation;
  using VT = ValueType;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };

  // Filter: val1 >= 100 (frame input 0 = val1, literal 0 = 100).
  const LambScalar flt({{kInput, 0, 0, {}, VT::kInt64},
                        {kFrameSlot, 0, 0, {}, VT::kInt64},
                        {kBinary, 0, 1, Op::kGreaterThanEquals, VT::kInt64}});
  const StageAggBinding aggs[] = {
      {.spec = {.kind = Agg::kCountStar}},
      {.spec = {.kind = Agg::kCountExpr,
                .nullable = true}},  // direct_vals=null
      {.spec = {.kind = Agg::kSumInt64, .nullable = true, .needs_count = true}},
      {.spec = {.kind = Agg::kMinInt64}},
      {.spec = {.kind = Agg::kMaxInt64}},
      {.spec = {.kind = Agg::kSumDouble, .nullable = true}},
      {.spec = {.kind = Agg::kMinDouble, .nullable = true}},
      {.spec = {.kind = Agg::kMaxDouble, .nullable = true}},
  };
  const JitGroupAggSpec specs[] = {aggs[0].spec, aggs[1].spec, aggs[2].spec,
                                   aggs[3].spec, aggs[4].spec, aggs[5].spec,
                                   aggs[6].spec, aggs[7].spec};
  const auto kernel = JitInt64Kernels::CompileReduceStage(aggs, {}, &flt);
  ASSERT_TRUE(kernel);
  const auto hit = JitInt64Kernels::LookupReduceStage(aggs, {}, &flt);
  ASSERT_TRUE(hit);
  EXPECT_TRUE(hit->WasCacheHit());

  constexpr size_t kN = 135;  // crosses two 64-row blocks + 7-row tail
  std::vector<int64_t> v1(kN);
  std::vector<int64_t> d2(kN);
  std::vector<uint64_t> n1((kN + 63) / 64, 0);
  std::vector<uint64_t> n2((kN + 63) / 64, 0);
  uint64_t exp_matched = 0;
  int64_t exp_cnt_expr = 0;
  int64_t exp_sum_cnt = 0;
  platform::Int128 exp_sum = 0;
  int64_t exp_min = INT64_MAX;
  int64_t exp_max = INT64_MIN;
  ExactF64Sum exp_fsum;
  double exp_fmin = std::numeric_limits<double>::infinity();
  double exp_fmax = -std::numeric_limits<double>::infinity();
  for (size_t i = 0; i < kN; ++i) {
    v1[i] = static_cast<int64_t>(i * 3 - 50);
    if (i == 130) v1[i] = INT64_MAX - 5;
    if (i % 7 == 0) n1[i >> 6] |= uint64_t{1} << (i & 63);
    double dv = static_cast<double>(i) * 0.25 - 10.0;
    if (i == 91) dv = 1e25;   // OOW relative to w0=31 (non-null: 91 % 5 != 0)
    if (i == 92) dv = -1e25;  // exact cancellation via miss_buf
    d2[i] = bits(dv);
    if (i % 5 == 0) n2[i >> 6] |= uint64_t{1} << (i & 63);
    if (v1[i] >= 100) {
      ++exp_matched;
      if (i % 7 != 0) {
        ++exp_cnt_expr;
        ++exp_sum_cnt;
        exp_sum += v1[i];
      }
      exp_min = std::min(exp_min, v1[i]);
      exp_max = std::max(exp_max, v1[i]);
      if (i % 5 != 0) {
        exp_fsum.Add(dv);
        exp_fmin = std::min(exp_fmin, dv);
        exp_fmax = std::max(exp_fmax, dv);
      }
    }
  }

  AggStateBuf st(AggStateLayout::Build(specs), 1);
  ExactF64Sum fsum;
  const int64_t* dvals[] = {nullptr,   nullptr,   v1.data(), v1.data(),
                            v1.data(), d2.data(), d2.data(), d2.data()};
  const uint64_t* dnulls[] = {nullptr, n1.data(), n1.data(), nullptr,
                              nullptr, n2.data(), n2.data(), n2.data()};
  ExactF64Sum* esums[] = {nullptr, nullptr, nullptr, nullptr,
                          nullptr, &fsum,   nullptr, nullptr};
  const LambScalar::Input fin[] = {{v1.data(), nullptr}};
  const int64_t flit[] = {100};
  uint64_t mb_bits[64];
  uint16_t mb_agg[64];
  ExactF64MissBuf mb{mb_bits, mb_agg, 64, 0};

  JitInt64Kernels::ReduceStageArgs args{
      .direct_vals = dvals,
      .direct_nulls = dnulls,
      .filter_inputs = fin,
      .filter_literals = flit,
      .state_buf = st.data(),
      .exact_sums = esums,
      .miss_buf = &mb,
      .count = kN,
  };
  ASSERT_EQ(kernel->RunReduceStage(args), exp_matched);
  EXPECT_EQ(st.Count(0, 0), static_cast<int64_t>(exp_matched));
  EXPECT_EQ(st.Count(0, 1), exp_cnt_expr);
  EXPECT_EQ(st.Count(0, 2), exp_sum_cnt);
  EXPECT_EQ(AggStateLayout::LoadInt128(st.Group(0), st.layout.fields[2]),
            exp_sum);
  EXPECT_EQ(st.Value(0, 3), exp_min);
  EXPECT_EQ(st.Value(0, 4), exp_max);
  EXPECT_TRUE(st.NonEmpty(0, 5));
  EXPECT_TRUE(fsum.Seen());
  EXPECT_EQ(bits(fsum.Round()), bits(exp_fsum.Round()));
  EXPECT_EQ(bits(st.F64(0, 6)), bits(exp_fmin));
  EXPECT_EQ(bits(st.F64(0, 7)), bits(exp_fmax));

  // Verify selected-row path matches on a subset containing OOW & nulls.
  const uint32_t sel[] = {0, 51, 90, 91, 92, 130, 134};
  ExactF64Sum exp_sfsum;
  uint64_t exp_smatched = 0;
  for (uint32_t i : sel) {
    if (v1[i] >= 100) {
      ++exp_smatched;
      if (i % 5 != 0) exp_sfsum.Add(std::bit_cast<double>(d2[i]));
    }
  }
  AggStateBuf sst(AggStateLayout::Build(specs), 1);
  ExactF64Sum sfsum;
  ExactF64Sum* sesums[] = {nullptr, nullptr, nullptr, nullptr,
                           nullptr, &sfsum,  nullptr, nullptr};
  args.selection = sel;
  args.state_buf = sst.data();
  args.exact_sums = sesums;
  args.count = std::size(sel);
  ASSERT_EQ(kernel->RunReduceStage(args), exp_smatched);
  EXPECT_EQ(sst.Count(0, 0), static_cast<int64_t>(exp_smatched));
  EXPECT_TRUE(sst.NonEmpty(0, 5));
  EXPECT_EQ(bits(sfsum.Round()), bits(exp_sfsum.Round()));
}

TEST(JitTest, ReduceStageSharedDagMissBufOverflowAndMultiTileAtomicity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using enum LambScalar::Kind;
  using Agg = JitStageAggKind;
  using Op = BinaryOperation;
  using VT = ValueType;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };

  // Q6-style multi-root DAG: r0 = p * d, r1 = r0 * t (inputs 0=p, 1=d, 2=t).
  LambScalar dag({{kInput, 0, 0, {}, VT::kDouble},
                  {kInput, 1, 0, {}, VT::kDouble},
                  {kBinary, 0, 1, Op::kMultiply, VT::kDouble},
                  {kInput, 2, 0, {}, VT::kDouble},
                  {kBinary, 2, 3, Op::kMultiply, VT::kDouble}});
  dag.outputs = {2, 4};
  const LambScalar* exprs[] = {&dag};
  const StageAggBinding aggs[] = {
      {.spec = {.kind = Agg::kSumDouble}, .expr_index = 0, .root_index = 0},
      {.spec = {.kind = Agg::kSumDouble}, .expr_index = 0, .root_index = 1},
  };
  const auto kernel = JitInt64Kernels::CompileReduceStage(aggs, exprs);
  ASSERT_TRUE(kernel);

  constexpr size_t kN = 1300;  // multi-tile (> 1024)
  std::vector<int64_t> p(kN), d(kN), t(kN);
  ExactF64Sum e0, e1;
  for (size_t i = 0; i < kN; ++i) {
    const double pv = (i == 0) ? -0.0 : static_cast<double>(i % 17) * 0.5;
    const double dv = (i == 0) ? 1.0 : 0.25;
    const double tv = 1.5;
    p[i] = bits(pv);
    d[i] = bits(dv);
    t[i] = bits(tv);
    e0.Add(pv * dv);
    e1.Add((pv * dv) * tv);
  }
  const LambScalar::Input ein_row[] = {
      {p.data(), nullptr}, {d.data(), nullptr}, {t.data(), nullptr}};
  const LambScalar::Input* ein[] = {ein_row};
  ExactF64Sum s0, s1;
  ExactF64Sum* esums[] = {&s0, &s1};
  K5bWindowHint hints[2]{};
  JitInt64Kernels::ReduceStageArgs args{
      .expr_inputs = ein,
      .exact_sums = esums,
      .window_hints = hints,
      .count = kN,
  };
  ASSERT_EQ(kernel->RunReduceStage(args), kN);
  EXPECT_EQ(bits(s0.Round()), bits(e0.Round()));
  EXPECT_EQ(bits(s1.Round()), bits(e1.Round()));
  EXPECT_EQ(hints[0].limbs, 3U);

  // Inject OOW value in tile 2 (index 1100) with miss_buf == nullptr -> must
  // return UINT64_MAX and leave s0/s1 completely untouched.
  const int64_t prev0 = bits(s0.Round());
  const int64_t prev1 = bits(s1.Round());
  p[1100] = bits(1e40);
  EXPECT_EQ(kernel->RunReduceStage(args), UINT64_MAX);
  EXPECT_EQ(bits(s0.Round()), prev0);
  EXPECT_EQ(bits(s1.Round()), prev1);
}

TEST(JitTest, ReduceStageAdaptiveTwoLimbToThreeLimbAndNegativeZero) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using Agg = JitStageAggKind;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };

  const StageAggBinding aggs[] = {
      {.spec = {.kind = Agg::kSumDouble}},
      {.spec = {.kind = Agg::kSumDouble}},
      {.spec = {.kind = Agg::kSumDouble}},
  };
  const auto kernel = JitInt64Kernels::CompileReduceStage(aggs);
  ASSERT_TRUE(kernel);

  // Preserves -0.0 when all lanes are -0.0.
  int64_t nz[8];
  for (auto& x : nz) x = bits(-0.0);
  const int64_t* nz_vals[] = {nz, nz, nz};
  ExactF64Sum ns[3];
  ExactF64Sum* nsp[] = {&ns[0], &ns[1], &ns[2]};
  K5bWindowHint hints[3]{};
  JitInt64Kernels::ReduceStageArgs args{
      .direct_vals = nz_vals,
      .exact_sums = nsp,
      .window_hints = hints,
      .count = 8,
  };
  ASSERT_EQ(kernel->RunReduceStage(args), 8U);
  for (int i = 0; i < 3; ++i) {
    EXPECT_TRUE(ns[i].Seen());
    EXPECT_EQ(bits(ns[i].Round()), bits(-0.0));
  }
  EXPECT_EQ(hints[0].limbs, 2U);
  EXPECT_EQ(hints[0].w0, -1);

  // Mix exponents spanning [2^-1, 2^10] (crosses 2-limb boundary w0=32 vs 31)
  // so OOW rate > 2% promotes hints.limbs 2 -> 3.
  std::vector<int64_t> col(128);
  ExactF64Sum ref;
  for (size_t i = 0; i < col.size(); ++i) {
    const double v = (i % 2 == 0) ? 0.5 : 1024.0;
    col[i] = bits(v);
    ref.Add(v);
  }
  const int64_t* cvals[] = {col.data(), col.data(), col.data()};
  ExactF64Sum out[3];
  ExactF64Sum* outp[] = {&out[0], &out[1], &out[2]};
  hints[0] = {31, 2};
  hints[1] = {31, 2};
  hints[2] = {31, 2};
  uint64_t mb_bits[512];
  uint16_t mb_agg[512];
  ExactF64MissBuf mb{mb_bits, mb_agg, 512, 0};
  args.direct_vals = cvals;
  args.exact_sums = outp;
  args.miss_buf = &mb;
  args.count = col.size();
  ASSERT_EQ(kernel->RunReduceStage(args), col.size());
  EXPECT_EQ(hints[0].limbs, 3U);
  for (int i = 0; i < 3; ++i) {
    EXPECT_DOUBLE_EQ(out[i].Round(), ref.Round());
  }
  // Second run executes lazily compiled 3-limb kernel with 0 misses.
  ASSERT_EQ(kernel->RunReduceStage(args), col.size());
  for (int i = 0; i < 3; ++i) {
    EXPECT_DOUBLE_EQ(out[i].Round(), 2.0 * ref.Round());
  }

  // Dense 64-row SIMD path also preserves -0.0 and flips to +0.0 on one +0.0.
  std::vector<int64_t> nz64(64, bits(-0.0));
  std::vector<int64_t> pz64(64, bits(-0.0));
  pz64[63] = bits(0.0);
  const int64_t* z64_vals[] = {nz64.data(), pz64.data(), nz64.data()};
  ExactF64Sum zs[3];
  ExactF64Sum* zsp[] = {&zs[0], &zs[1], &zs[2]};
  args.direct_vals = z64_vals;
  args.exact_sums = zsp;
  args.miss_buf = nullptr;
  args.count = 64;
  ASSERT_EQ(kernel->RunReduceStage(args), 64U);
  EXPECT_EQ(bits(zs[0].Round()), bits(-0.0));
  EXPECT_EQ(bits(zs[1].Round()), bits(0.0));
  EXPECT_EQ(bits(zs[2].Round()), bits(-0.0));
}

TEST(JitTest, ReduceStageSentinelsPackedCountsAndDenseTailAtomicity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using Agg = JitStageAggKind;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };

  const StageAggBinding cnt_aggs[] = {
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
      {.spec = {.kind = Agg::kCountExpr, .nullable = true}},
  };
  std::vector<JitGroupAggSpec> cnt_specs;
  for (const auto& a : cnt_aggs) cnt_specs.push_back(a.spec);
  const auto cnt_layout = AggStateLayout::Build(cnt_specs);
  std::vector<uint8_t> cnt_state(cnt_layout.record_bytes, 0);
  std::array<std::array<uint64_t, 16>, 6> bms{};
  const uint64_t expected_cnt[6] = {1024, 1023, 1020, 960, 512, 0};
  bms[1][0] = 1ULL;
  bms[2][15] = 0xFULL;
  bms[3][7] = ~uint64_t{0};
  for (size_t w = 0; w < 8; ++w) bms[4][w] = ~uint64_t{0};
  bms[5].fill(~uint64_t{0});
  const uint64_t* cnt_nulls[6] = {nullptr,       bms[1].data(), bms[2].data(),
                                  bms[3].data(), bms[4].data(), bms[5].data()};
  const auto cnt_k = JitInt64Kernels::CompileReduceStage(cnt_aggs);
  ASSERT_TRUE(cnt_k);

  const uint64_t cnt_m = cnt_k->RunReduceStage({
      .direct_nulls = cnt_nulls,
      .state_buf = cnt_state.data(),
      .count = 1024,
  });

  ASSERT_EQ(cnt_m, 1024U);
  for (size_t i = 0; i < 6; ++i) {
    EXPECT_EQ(AggStateLayout::LoadI64(cnt_state.data(),
                                      cnt_layout.fields[i].count_offset),
              static_cast<int64_t>(expected_cnt[i]));
  }

  const StageAggBinding mm_aggs[] = {
      {.spec = {.kind = Agg::kMinInt64, .nullable = true}},
      {.spec = {.kind = Agg::kMaxInt64, .nullable = true}},
      {.spec = {.kind = Agg::kMinDouble, .nullable = true}},
      {.spec = {.kind = Agg::kMaxDouble, .nullable = true}},
      {.spec = {.kind = Agg::kSumDouble, .nullable = true}},
  };
  std::vector<JitGroupAggSpec> mm_specs;
  for (const auto& a : mm_aggs) mm_specs.push_back(a.spec);
  const auto mm_layout = AggStateLayout::Build(mm_specs);
  std::vector<uint8_t> mm_state(mm_layout.record_bytes, 0);
  const auto mm_k = JitInt64Kernels::CompileReduceStage(mm_aggs);
  ASSERT_TRUE(mm_k);
  constexpr size_t kN = 70;
  std::vector<int64_t> imax(kN, std::numeric_limits<int64_t>::max());
  std::vector<int64_t> imin(kN, std::numeric_limits<int64_t>::min());
  std::vector<int64_t> pinf(kN, bits(std::numeric_limits<double>::infinity()));
  std::vector<int64_t> ninf(kN, bits(-std::numeric_limits<double>::infinity()));
  std::vector<int64_t> svals(kN, bits(1.0));
  const int64_t* mm_vals[5] = {imax.data(), imin.data(), pinf.data(),
                               ninf.data(), svals.data()};
  const uint64_t all_null[2] = {~uint64_t{0}, ~uint64_t{0}};
  const uint64_t* all_nulls[5] = {all_null, all_null, all_null, all_null,
                                  all_null};
  ExactF64Sum sum;
  ExactF64Sum* es[5] = {nullptr, nullptr, nullptr, nullptr, &sum};

  ASSERT_EQ(mm_k->RunReduceStage({.direct_vals = mm_vals,
                                  .direct_nulls = all_nulls,
                                  .state_buf = mm_state.data(),
                                  .exact_sums = es,
                                  .count = kN}),
            kN);

  for (size_t i = 0; i < 5; ++i) {
    EXPECT_FALSE(AggStateLayout::TestBit(mm_state.data(),
                                         mm_layout.non_empty_offset,
                                         mm_layout.fields[i].non_empty_bit));
  }
  EXPECT_FALSE(sum.Seen());

  // 2 OOW rows in dense [0, 64) + 1 OOW row in tail [64, 70) must share
  // miss_buf capacity and abort atomically when capacity == 2.
  svals[3] = bits(1e40);
  svals[60] = bits(-1e40);
  svals[67] = bits(1e-40);
  uint64_t mb_bits[4]{};
  uint16_t mb_agg[4]{};
  ExactF64MissBuf mb{mb_bits, mb_agg, 2, 0};

  EXPECT_EQ(mm_k->RunReduceStage({.direct_vals = mm_vals,
                                  .state_buf = mm_state.data(),
                                  .exact_sums = es,
                                  .miss_buf = &mb,
                                  .count = kN}),
            UINT64_MAX);
  EXPECT_EQ(mb.count, 0U);
  EXPECT_FALSE(sum.Seen());
  EXPECT_FALSE(AggStateLayout::TestBit(mm_state.data(),
                                       mm_layout.non_empty_offset,
                                       mm_layout.fields[0].non_empty_bit));

  // NaN in tail [64, 70) for MIN(DOUBLE) also aborts atomically.
  mb.capacity = 3;
  pinf[65] = bits(std::numeric_limits<double>::quiet_NaN());
  EXPECT_EQ(mm_k->RunReduceStage({.direct_vals = mm_vals,
                                  .state_buf = mm_state.data(),
                                  .exact_sums = es,
                                  .miss_buf = &mb,
                                  .count = kN}),
            UINT64_MAX);
  EXPECT_EQ(mb.count, 0U);
  EXPECT_FALSE(sum.Seen());

  // Removing NaN commits exact sentinel values and exact OOW-cancelled sum.
  pinf[65] = bits(std::numeric_limits<double>::infinity());
  ASSERT_EQ(mm_k->RunReduceStage({.direct_vals = mm_vals,
                                  .state_buf = mm_state.data(),
                                  .exact_sums = es,
                                  .miss_buf = &mb,
                                  .count = kN}),
            kN);

  for (size_t i = 0; i < 5; ++i) {
    EXPECT_TRUE(AggStateLayout::TestBit(mm_state.data(),
                                        mm_layout.non_empty_offset,
                                        mm_layout.fields[i].non_empty_bit));
  }
  EXPECT_EQ(AggStateLayout::LoadI64(mm_state.data(),
                                    mm_layout.fields[0].value_offset),
            std::numeric_limits<int64_t>::max());
  EXPECT_EQ(AggStateLayout::LoadI64(mm_state.data(),
                                    mm_layout.fields[1].value_offset),
            std::numeric_limits<int64_t>::min());
  EXPECT_EQ(AggStateLayout::LoadI64(mm_state.data(),
                                    mm_layout.fields[2].value_offset),
            bits(std::numeric_limits<double>::infinity()));
  EXPECT_EQ(AggStateLayout::LoadI64(mm_state.data(),
                                    mm_layout.fields[3].value_offset),
            bits(-std::numeric_limits<double>::infinity()));
  EXPECT_DOUBLE_EQ(sum.Round(), 67.0);
  EXPECT_EQ(mb.count, 0U);
}

TEST(JitTest, ReduceStageErrorsEdgeValuesWideOomAndIrInvariants) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using enum LambScalar::Kind;
  using Agg = JitStageAggKind;
  using Op = BinaryOperation;
  using VT = ValueType;
  auto bits = [](double d) { return std::bit_cast<int64_t>(d); };
  auto serialize_sum = [](const ExactF64Sum& s) {
    std::string out;
    s.Append(&out);
    return out;
  };

  // (a) 1.0 / 0.0 suppressed on filtered-out rows and aborting atomically on
  // kept rows, for both scalar _gen (n = 3) and dense SIMD (n = 64).
  {
    const LambScalar div_expr({{kInput, 0, 0, {}, VT::kDouble},
                               {kInput, 1, 0, {}, VT::kDouble},
                               {kBinary, 0, 1, Op::kDivide, VT::kDouble}});
    const LambScalar flt({{kInput, 0, 0, {}, VT::kInt64},
                          {kImm, 0, 0, {}, VT::kInt64},
                          {kBinary, 0, 1, Op::kGreaterThan, VT::kInt64}},
                         {}, {}, {}, {0});
    ASSERT_TRUE(div_expr.Valid());
    ASSERT_TRUE(flt.Valid());
    const LambScalar* exprs[] = {&div_expr};
    const StageAggBinding aggs[] = {
        {.spec = {.kind = Agg::kCountStar}},
        {.spec = {.kind = Agg::kSumDouble}, .expr_index = 0},
    };
    const JitGroupAggSpec specs[] = {aggs[0].spec, aggs[1].spec};
    const auto ek = JitInt64Kernels::CompileReduceStage(aggs, exprs, &flt);
    ASSERT_TRUE(ek);

    for (size_t n : {size_t{3}, size_t{64}}) {
      std::vector<int64_t> keep(n, 1);
      std::vector<double> num(n, 6.0);
      std::vector<double> den(n, 2.0);
      keep[0] = 0;
      num[0] = 1.0;
      den[0] = 0.0;
      const LambScalar::Input fin{keep.data(), nullptr};
      const LambScalar::Input eins_row[] = {{num.data(), nullptr},
                                            {den.data(), nullptr}};
      const LambScalar::Input* eins[] = {eins_row};
      AggStateBuf st(AggStateLayout::Build(specs), 1);
      ExactF64Sum dst;
      dst.Add(10.0);
      ExactF64Sum* es[] = {nullptr, &dst};
      const std::string before = serialize_sum(dst);

      const uint64_t ok_m = ek->RunReduceStage({.expr_inputs = eins,
                                                .filter_inputs = &fin,
                                                .state_buf = st.data(),
                                                .exact_sums = es,
                                                .count = n});

      ASSERT_EQ(ok_m, n - 1U) << "n=" << n;
      EXPECT_EQ(st.Count(0, 0), static_cast<int64_t>(n - 1U));
      EXPECT_EQ(bits(dst.Round()),
                bits(10.0 + 3.0 * static_cast<double>(n - 1U)));
      const std::string before_err = serialize_sum(dst);
      EXPECT_NE(before, before_err);
      const std::vector<uint8_t> st_before(st.data(),
                                           st.data() + st.layout.record_bytes);

      den[n - 1U] = 0.0;
      const uint64_t err_m = ek->RunReduceStage({.expr_inputs = eins,
                                                 .filter_inputs = &fin,
                                                 .state_buf = st.data(),
                                                 .exact_sums = es,
                                                 .count = n});

      EXPECT_EQ(err_m, UINT64_MAX) << "n=" << n;
      EXPECT_EQ(serialize_sum(dst), before_err) << "n=" << n;
      EXPECT_EQ(
          std::vector<uint8_t>(st.data(), st.data() + st.layout.record_bytes),
          st_before)
          << "n=" << n;
    }
  }

  // (b) SUM(DOUBLE) edge values (denorm_min, ±Inf, NaN, and w0=31 window
  // boundaries 2^-31, 2^-30, 2^33, 2^34) on both dense SIMD (64) and _gen (5).
  {
    const StageAggBinding aggs[] = {{.spec = {.kind = Agg::kSumDouble}}};
    const auto sk = JitInt64Kernels::CompileReduceStage(aggs);
    ASSERT_TRUE(sk);
    const std::vector<std::vector<double>> cases = {
        {std::numeric_limits<double>::denorm_min(), 1.0, -1.0,
         std::ldexp(1.0, -31), std::ldexp(1.0, -30)},
        {std::ldexp(1.0, 33), std::ldexp(1.0, 34), -std::ldexp(1.0, 34),
         std::ldexp(1.0, -30), std::numeric_limits<double>::denorm_min()},
        {1.0, std::numeric_limits<double>::infinity(), 2.0, -0.0, 0.0},
        {1.0, -std::numeric_limits<double>::infinity(), 2.0, 0.0, 0.0},
        {std::numeric_limits<double>::infinity(),
         -std::numeric_limits<double>::infinity(), 1.0, 0.0, 0.0},
        {1.0, std::numeric_limits<double>::quiet_NaN(), 2.0, 0.0, 0.0},
    };
    for (size_t ci = 0; ci < cases.size(); ++ci) {
      for (size_t n : {size_t{5}, size_t{64}}) {
        std::vector<int64_t> col(n, bits(0.0));
        ExactF64Sum ref;
        for (size_t i = 0; i < cases[ci].size(); ++i) {
          col[i] = bits(cases[ci][i]);
        }
        for (size_t i = 0; i < n; ++i) ref.Add(std::bit_cast<double>(col[i]));
        const int64_t* dvals[] = {col.data()};
        ExactF64Sum got;
        ExactF64Sum* es[] = {&got};
        K5bWindowHint hint{31, 3};
        uint64_t mb_bits[64]{};
        uint16_t mb_agg[64]{};
        ExactF64MissBuf mb{mb_bits, mb_agg, 64, 0};

        const uint64_t m = sk->RunReduceStage({.direct_vals = dvals,
                                               .exact_sums = es,
                                               .window_hints = &hint,
                                               .miss_buf = &mb,
                                               .count = n});

        ASSERT_EQ(m, n) << "case=" << ci << " n=" << n;
        EXPECT_EQ(mb.count, 0U);
        EXPECT_EQ(got.InfiniteInput(), ref.InfiniteInput());
        const double gr = got.Round();
        const double rr = ref.Round();
        if (std::isnan(rr)) {
          EXPECT_TRUE(std::isnan(gr)) << "case=" << ci << " n=" << n;
        } else {
          EXPECT_EQ(bits(gr), bits(rr)) << "case=" << ci << " n=" << n;
        }
      }
    }
  }

  // (c) Tight QueryMemoryGrant Wide-OOM atomicity (single-tile multi-SUM +
  // state_buf, already-wide sibling, already-wide zero-extra-alloc success,
  // and multi-tile > 1024).
  {
    const StageAggBinding aggs[] = {
        {.spec = {.kind = Agg::kCountStar}},
        {.spec = {.kind = Agg::kSumDouble}},
        {.spec = {.kind = Agg::kSumDouble}},
    };
    const JitGroupAggSpec specs[] = {aggs[0].spec, aggs[1].spec, aggs[2].spec};
    const auto layout = AggStateLayout::Build(specs);
    const auto mk = JitInt64Kernels::CompileReduceStage(aggs);
    ASSERT_TRUE(mk);

    auto& budget = ProcessMemoryBudget::Global();
    QueryMemoryCoordinator coordinator(&budget);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coordinator.AcquireGrant(1U << 20));
    ASSERT_FALSE(grant.Unlimited());
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &grant);
    QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);
    const double seed = std::numeric_limits<double>::denorm_min();
    auto exhaust_grant = [&] {
      const size_t rem = grant.GrantedBytes() - grant.UsedBytes();
      ASSERT_TRUE(blocker.Reserve(rem));
      ASSERT_EQ(grant.UsedBytes(), grant.GrantedBytes());
    };

    // Single-tile: dst0 in-window (and also already-wide), dst1 triggers Wide
    // OOM; both sums and state_buf must remain byte-identical.
    for (bool dst0_wide : {false, true}) {
      AggStateBuf st(layout, 1);
      ExactF64Sum dst0, dst1;
      dst0.Add(1.0);
      if (dst0_wide) {
        dst0.Add(1e100);
        ASSERT_TRUE(dst0.IsWide());
      }
      for (int i = 0; i < 1023; ++i) dst1.Add(seed);
      const std::string b0 = serialize_sum(dst0);
      const std::string b1 = serialize_sum(dst1);
      const std::vector<uint8_t> bst(st.data(),
                                     st.data() + layout.record_bytes);
      std::vector<int64_t> c0(64, bits(1.0));
      std::vector<int64_t> c1(64, bits(1.5));
      const int64_t* dvals[] = {nullptr, c0.data(), c1.data()};
      ExactF64Sum* es[] = {nullptr, &dst0, &dst1};
      uint64_t mb_bits[64]{};
      uint16_t mb_agg[64]{};
      ExactF64MissBuf mb{mb_bits, mb_agg, 64, 0};
      exhaust_grant();

      const uint64_t res = mk->RunReduceStage({.direct_vals = dvals,
                                               .state_buf = st.data(),
                                               .exact_sums = es,
                                               .miss_buf = &mb,
                                               .count = 64});

      blocker.ReleaseAll();
      EXPECT_EQ(res, UINT64_MAX) << "dst0_wide=" << dst0_wide;
      EXPECT_EQ(mb.count, 0U);
      EXPECT_EQ(serialize_sum(dst0), b0) << "dst0_wide=" << dst0_wide;
      EXPECT_EQ(serialize_sum(dst1), b1) << "dst0_wide=" << dst0_wide;
      EXPECT_EQ(
          std::vector<uint8_t>(st.data(), st.data() + layout.record_bytes), bst)
          << "dst0_wide=" << dst0_wide;
    }

    // Single-tile: already-wide dst0 + dst1 with in-window 1.0 and OOW ±1e40
    // succeeds with 0 bytes remaining in the grant (no second Wide alloc).
    {
      AggStateBuf st(layout, 1);
      ExactF64Sum dst0, dst1;
      dst0.Add(1.0);
      dst0.Add(1e100);
      dst1.Add(2.0);
      ASSERT_TRUE(dst0.IsWide());
      ASSERT_FALSE(dst1.IsWide());
      std::vector<int64_t> c0(64, bits(1.0));
      c0[5] = bits(1e40);
      c0[19] = bits(-1e40);
      std::vector<int64_t> c1(64, bits(0.5));
      const int64_t* dvals[] = {nullptr, c0.data(), c1.data()};
      ExactF64Sum* es[] = {nullptr, &dst0, &dst1};
      uint64_t mb_bits[16]{};
      uint16_t mb_agg[16]{};
      ExactF64MissBuf mb{mb_bits, mb_agg, 16, 0};
      exhaust_grant();

      const uint64_t res = mk->RunReduceStage({.direct_vals = dvals,
                                               .state_buf = st.data(),
                                               .exact_sums = es,
                                               .miss_buf = &mb,
                                               .count = 64});

      blocker.ReleaseAll();
      ASSERT_EQ(res, 64U);
      EXPECT_EQ(mb.count, 0U);
      EXPECT_EQ(st.Count(0, 0), 64);
      dst0.Add(-1e100);
      EXPECT_EQ(bits(dst0.Round()), bits(63.0));
      EXPECT_EQ(bits(dst1.Round()), bits(34.0));
    }

    // Multi-tile (1100 rows): tile 0 zeros, tile 1 1.5 triggers Wide OOM on
    // dst1; dst0, dst1, and state_buf stay byte-identical.
    {
      AggStateBuf st(layout, 1);
      ExactF64Sum dst0, dst1;
      dst0.Add(2.0);
      dst1.Add(seed);
      const std::string b0 = serialize_sum(dst0);
      const std::string b1 = serialize_sum(dst1);
      const std::vector<uint8_t> bst(st.data(),
                                     st.data() + layout.record_bytes);
      std::vector<int64_t> c0(1100, bits(1.0));
      std::vector<int64_t> c1(1100, bits(1.5));
      std::fill(c1.begin(), c1.begin() + 1024, bits(0.0));
      const int64_t* dvals[] = {nullptr, c0.data(), c1.data()};
      ExactF64Sum* es[] = {nullptr, &dst0, &dst1};
      exhaust_grant();

      const uint64_t res = mk->RunReduceStage({.direct_vals = dvals,
                                               .state_buf = st.data(),
                                               .exact_sums = es,
                                               .count = 1100});

      blocker.ReleaseAll();
      EXPECT_EQ(res, UINT64_MAX);
      EXPECT_EQ(serialize_sum(dst0), b0);
      EXPECT_EQ(serialize_sum(dst1), b1);
      EXPECT_EQ(
          std::vector<uint8_t>(st.data(), st.data() + layout.record_bytes),
          bst);
    }
  }

  // (d) SUM(expr) INT64_MAX overflow into Int128 (narrow_i64 guard), kTime
  // rejection on kSumInt64 (accepted on kMinInt64), StageProgram::ValidFor
  // duplicate kAggUpdate rejection, and single-outlier w0 hint stability.
  {
    const LambScalar id_i64({{kInput, 0, 0, {}, VT::kInt64}});
    const LambScalar sub_i64({{kInput, 0, 0, {}, VT::kInt64},
                              {kImm, 0, 0, {}, VT::kInt64},
                              {kBinary, 0, 1, Op::kSubtract, VT::kInt64}},
                             {}, {}, {}, {1});
    const LambScalar* exprs[] = {&id_i64, &sub_i64};
    const StageAggBinding aggs[] = {
        {.spec = {.kind = Agg::kSumInt64}, .expr_index = 0},
        {.spec = {.kind = Agg::kSumInt64}, .expr_index = 1},
    };
    const JitGroupAggSpec specs[] = {aggs[0].spec, aggs[1].spec};
    const auto ik = JitInt64Kernels::CompileReduceStage(aggs, exprs);
    ASSERT_TRUE(ik);
    std::vector<int64_t> maxv(64, std::numeric_limits<int64_t>::max());
    const LambScalar::Input in0{maxv.data(), nullptr};
    const LambScalar::Input* eins[] = {&in0, &in0};
    AggStateBuf st(AggStateLayout::Build(specs), 1);

    ASSERT_EQ(ik->RunReduceStage(
                  {.expr_inputs = eins, .state_buf = st.data(), .count = 64}),
              64U);

    const platform::Int128 imax = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(AggStateLayout::LoadInt128(st.Group(0), st.layout.fields[0]),
              imax * 64);
    EXPECT_EQ(AggStateLayout::LoadInt128(st.Group(0), st.layout.fields[1]),
              (imax - 1) * 64);

    const LambScalar time_expr({{kInput, 0, 0, {}, VT::kTime}});
    ASSERT_TRUE(time_expr.Valid());
    const LambScalar* t_exprs[] = {&time_expr};
    const StageAggBinding t_sum[] = {
        {.spec = {.kind = Agg::kSumInt64}, .expr_index = 0}};
    const StageAggBinding t_min[] = {
        {.spec = {.kind = Agg::kMinInt64}, .expr_index = 0}};
    EXPECT_FALSE(JitInt64Kernels::CompileReduceStage(t_sum, t_exprs));
    EXPECT_TRUE(JitInt64Kernels::CompileReduceStage(t_min, t_exprs));

    StageProgram sp = StageProgram::Build(nullptr, {});
    const StageProgram::Op barrier = sp.ops.back();
    sp.ops.pop_back();
    sp.ops.push_back(
        {.kind = StageProgram::OpKind::kAggUpdate, .scalar_id = 0});
    sp.ops.push_back(
        {.kind = StageProgram::OpKind::kAggUpdate, .scalar_id = 0});
    sp.ops.push_back(barrier);
    EXPECT_FALSE(sp.ValidFor(nullptr, {}, /*agg_count=*/2));
    sp.ops[sp.ops.size() - 2U].scalar_id = 1;
    EXPECT_TRUE(sp.ValidFor(nullptr, {}, /*agg_count=*/2));

    // One OOW outlier among 63 in-window rows must not evict default w0 = 31.
    const LambScalar id_f64({{kInput, 0, 0, {}, VT::kDouble}});
    const LambScalar* f_exprs[] = {&id_f64};
    const StageAggBinding f_aggs[] = {
        {.spec = {.kind = Agg::kSumDouble}, .expr_index = 0}};
    const auto fk = JitInt64Kernels::CompileReduceStage(f_aggs, f_exprs);
    ASSERT_TRUE(fk);
    std::vector<double> fv(64, 1.0);
    fv[0] = 1e40;
    const LambScalar::Input fin{fv.data(), nullptr};
    const LambScalar::Input* feins[] = {&fin};
    ExactF64Sum fs;
    ExactF64Sum* fes[] = {&fs};
    K5bWindowHint fh{};
    uint64_t mb_bits[8]{};
    uint16_t mb_agg[8]{};
    ExactF64MissBuf mb{mb_bits, mb_agg, 8, 0};
    ASSERT_EQ(fk->RunReduceStage({.expr_inputs = feins,
                                  .exact_sums = fes,
                                  .window_hints = &fh,
                                  .miss_buf = &mb,
                                  .count = 64}),
              64U);
    EXPECT_EQ(fh.w0, 31);
  }

  // (e) prior_nan returns UINT64_MAX before lazily compiling the 3-limb kernel,
  // and L17 emits exactly 3 `llvm.vector.reduce.add` (one per limb), zero
  // `Tinylamb` helper calls, and zero forbidden fast-math flags.
  {
    IrDumpCapture dump;
    const StageAggBinding pn_aggs[] = {
        {.spec = {.kind = Agg::kSumDouble}},
        {.spec = {.kind = Agg::kSumDouble}},
        {.spec = {.kind = Agg::kSumDouble}},
        {.spec = {.kind = Agg::kMinDouble}},
    };
    const JitGroupAggSpec pn_specs[] = {pn_aggs[0].spec, pn_aggs[1].spec,
                                        pn_aggs[2].spec, pn_aggs[3].spec};
    const auto pnk = JitInt64Kernels::CompileReduceStage(pn_aggs);
    ASSERT_TRUE(pnk);
    // Recipe-only CompileReduceStage emits 0 modules until RunReduceStage runs.
    ASSERT_TRUE(dump.ReadMatching("tinylamb_reduce_stage", ".pre.ll").empty());

    AggStateBuf st(AggStateLayout::Build(pn_specs), 1);
    std::vector<int64_t> ones(64, bits(1.0));
    const int64_t* dvals[] = {ones.data(), ones.data(), ones.data(),
                              ones.data()};
    ExactF64Sum ps[3];
    ExactF64Sum* pes[] = {&ps[0], &ps[1], &ps[2], nullptr};
    K5bWindowHint h2[4] = {{31, 2}, {31, 2}, {31, 2}, {}};
    ASSERT_EQ(pnk->RunReduceStage({.direct_vals = dvals,
                                   .state_buf = st.data(),
                                   .exact_sums = pes,
                                   .window_hints = h2,
                                   .count = 64}),
              64U);
    ASSERT_EQ(dump.ReadMatching("tinylamb_reduce_stage_2l-", ".pre.ll").size(),
              1U);
    ASSERT_TRUE(dump.ReadMatching("tinylamb_reduce_stage-", ".pre.ll").empty());
    ASSERT_TRUE(st.layout.fields[3].has_nan_bit);
    AggStateLayout::SetBit(st.data(), st.layout.nan_offset,
                           st.layout.fields[3].nan_bit);
    K5bWindowHint h3[4] = {{31, 3}, {31, 3}, {31, 3}, {}};

    EXPECT_EQ(pnk->RunReduceStage({.direct_vals = dvals,
                                   .state_buf = st.data(),
                                   .exact_sums = pes,
                                   .window_hints = h3,
                                   .count = 64}),
              UINT64_MAX);
    EXPECT_TRUE(dump.ReadMatching("tinylamb_reduce_stage-", ".pre.ll").empty());

    const LambScalar dbl_expr({{kInput, 0, 0, {}, VT::kDouble},
                               {kImm, 0, 0, {}, VT::kDouble},
                               {kBinary, 0, 1, Op::kAdd, VT::kDouble}},
                              {}, {}, {}, {bits(0.375)});
    const LambScalar* l_exprs[] = {&dbl_expr};
    const StageAggBinding l_aggs[] = {
        {.spec = {.kind = Agg::kSumDouble}, .expr_index = 0}};
    const auto lk = JitInt64Kernels::CompileReduceStage(l_aggs, l_exprs);
    ASSERT_TRUE(lk);
    std::vector<double> lv(64, 1.0);
    const LambScalar::Input lin{lv.data(), nullptr};
    const LambScalar::Input* leins[] = {&lin};
    ExactF64Sum ls;
    ExactF64Sum* les[] = {&ls};
    ASSERT_EQ(lk->RunReduceStage(
                  {.expr_inputs = leins, .exact_sums = les, .count = 64}),
              64U);
    EXPECT_EQ(bits(ls.Round()), bits(64.0 * 1.375));
    const auto pre = dump.ReadMatching("tinylamb_reduce_stage-", ".pre.ll");
    const auto opt = dump.ReadMatching("tinylamb_reduce_stage-", ".ll");
    ASSERT_EQ(pre.size(), 1U);
    ASSERT_EQ(opt.size(), 1U);
    auto count_add_reduces = [](const std::string& fn_ir) {
      size_t n = 0;
      for (size_t pos = fn_ir.find("call i64 @llvm.vector.reduce.add.");
           pos != std::string::npos;
           pos = fn_ir.find("call i64 @llvm.vector.reduce.add.", pos + 1)) {
        ++n;
      }
      return n;
    };
    const std::string dns_fn =
        ExtractIrFunction(pre[0], "tinylamb_reduce_stage");
    ASSERT_FALSE(dns_fn.empty());
    // Lazy single-function splitting: dense module contains ONLY
    // `tinylamb_reduce_stage` (no `_sel` or `_gen` compiled eagerly).
    EXPECT_TRUE(ExtractIrFunction(pre[0], "tinylamb_reduce_stage_sel").empty());
    EXPECT_TRUE(ExtractIrFunction(pre[0], "tinylamb_reduce_stage_gen").empty());
    EXPECT_EQ(count_add_reduces(dns_fn), 3U);
    EXPECT_EQ(pre[0].find("@Tinylamb"), std::string::npos);
    EXPECT_EQ(opt[0].find("@Tinylamb"), std::string::npos);
    EXPECT_FALSE(HasForbiddenFastMath(pre[0]));
    EXPECT_FALSE(HasForbiddenFastMath(opt[0]));
    EXPECT_EQ(pre[0].find(" nsz "), std::string::npos);
    EXPECT_EQ(opt[0].find(" nsz "), std::string::npos);
  }
}

TEST(JitTest, E10StaticScaleRegisterOpsAndDec64SimdParityAcrossTiers) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using DI = LambScalar::DecimalInput;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  using Tier = jit_detail::JitCompileTier;
  using ScopedTier = jit_detail::ScopedJitCompileTierForTest;

  const auto make_lit_frame = [](std::span<const Numeric128> lits) {
    std::vector<int64_t> f(lits.size() * 4U, 0);
    for (size_t i = 0; i < lits.size(); ++i) {
      const size_t off = lits.size() + i * 3U;
      f[i] = static_cast<int64_t>(off);
      f[off + 0] = lits[i].RawHi();
      f[off + 1] = std::bit_cast<int64_t>(lits[i].RawLo());
      f[off + 2] = lits[i].Scale();
    }
    return f;
  };
  const auto parse_num = [](std::string_view s, uint8_t p, uint8_t sc) {
    return Numeric128::Parse(s, p, sc).Value();
  };

  // (a) Packed Dec64 range filter: `a >= 50.00 AND a <= 100.00` compiles to
  // Tier A <W x i64> SIMD with TinylambPrepareDec64Cmp, zero allocas, zero
  // TinylambNumericOpPtr, and exact hot/warm parity over 200 rows (3*64 + 8).
  {
    const LambScalar range_flt{
        {{kInput, 0, 0, {}, VT::kNumeric},
         {kFrameSlot, 0, 0, {}, VT::kNumeric},
         {kBinary, 0, 1, Op::kGreaterThanEquals, VT::kInt64},
         {kFrameSlot, 1, 0, {}, VT::kNumeric},
         {kBinary, 0, 3, Op::kLessThanEquals, VT::kInt64},
         {kBinary, 2, 4, Op::kAnd, VT::kInt64}}};
    const DI d64_s2[] = {{DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_d64[] = {d64_s2};

    IrDumpCapture dump;
    auto k_range = JitInt64Kernels::CompileSelection(range_flt, d64_s2);
    ASSERT_TRUE(WarmStage(k_range));
    const auto pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opt = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pre.size(), 1U);
    ASSERT_EQ(opt.size(), 1U);
    ExpectCommonIrInvariants(pre[0], "e10.range.pre");
    ExpectCommonIrInvariants(opt[0], "e10.range.opt");
    EXPECT_NE(pre[0].find("@TinylambPrepareDec64Cmp("), std::string::npos);
    EXPECT_NE(pre[0].find("icmp sgt <"), std::string::npos);
    EXPECT_NE(pre[0].find("icmp sle <"), std::string::npos);
    EXPECT_EQ(pre[0].find("alloca "), std::string::npos);
    EXPECT_EQ(pre[0].find("TinylambNumericOpRegs"), std::string::npos);

    constexpr size_t kN = 200;
    std::vector<int64_t> vals(kN);
    std::array<uint64_t, 4> bm{};
    for (size_t i = 0; i < kN; ++i) {
      vals[i] = static_cast<int64_t>(i) * 100 - 2000;  // -20.00 .. +179.00
      if ((i % 7U) == 0U) bm[i >> 6] |= uint64_t{1} << (i & 63U);
    }
    const auto lits = make_lit_frame(std::array<Numeric128, 2>{
        parse_num("50.00", 10, 2), parse_num("100.00", 10, 2)});

    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny, coord.AcquireGrant(1));
    LambStageArena arena(&tiny);
    for (const bool nullable : {false, true}) {
      const LambScalar::Input in{vals.data(), nullable ? bm.data() : nullptr};
      std::vector<uint32_t> got(kN), ref(kN);
      const uint64_t gn = k_range->RunSelection(&in, lits.data(), nullptr, kN,
                                                got.data(), &arena);
      const uint64_t rn =
          RunStageTierC0({}, &range_flt, {}, nullptr, 0, kN, &in, lits.data(),
                         ref.data(), &arena, f_d64);
      ASSERT_EQ(gn, rn) << "nullable=" << nullable;
      got.resize(gn);
      ref.resize(rn);
      EXPECT_EQ(got, ref) << "nullable=" << nullable;
      EXPECT_EQ(tiny.UsedBytes(), 0U);
      ASSERT_SUCCESS(arena.GetStatus());
    }

    // All-NULL values == nullptr with count >= 64 routes cleanly to Tier C0.
    std::array<uint64_t, 2> all_null{~uint64_t{0}, ~uint64_t{0}};
    const LambScalar::Input null_in{nullptr, all_null.data()};
    std::vector<uint32_t> kept(128);
    EXPECT_EQ(k_range->RunSelection(&null_in, lits.data(), nullptr, 128,
                                    kept.data(), &arena),
              0U);
    EXPECT_EQ(tiny.UsedBytes(), 0U);
  }

  // (b) PrepareDec64CmpExact boundary matrix across all 8 comparison ops and
  // both operand orientations (`col <op> lit` and `lit <op> col`), including
  // scale mismatches, negative fractions, scale=38, >INT64_MAX, <INT64_MIN,
  // INT64_MIN boundary, and wide kImm (>INT64_MAX).
  {
    constexpr size_t kN = 72;
    std::vector<int64_t> vals(kN);
    std::array<uint64_t, 2> bm{};
    const std::array<int64_t, 12> seeds{std::numeric_limits<int64_t>::min(),
                                        std::numeric_limits<int64_t>::min() + 1,
                                        -5001,
                                        -5000,
                                        -4999,
                                        -1,
                                        0,
                                        1,
                                        4999,
                                        5000,
                                        5001,
                                        std::numeric_limits<int64_t>::max()};
    for (size_t i = 0; i < kN; ++i) {
      vals[i] = seeds[i % seeds.size()];
      if ((i % 11U) == 0U) bm[i >> 6] |= uint64_t{1} << (i & 63U);
    }
    const DI d64_s2[] = {{DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_d64[] = {d64_s2};
    const std::array<Numeric128, 10> boundary_lits{
        parse_num("50", 10, 0),
        parse_num("50.00", 10, 2),
        parse_num("50.000", 10, 3),
        parse_num("50.005", 10, 3),
        parse_num("-50.005", 10, 3),
        parse_num("0.00000000000000000000000000000000000001", 38, 38),
        parse_num("1000000000000000000000000000000", 38, 0),
        parse_num("-1000000000000000000000000000000", 38, 0),
        Numeric128::FromInt64(std::numeric_limits<int64_t>::min(), 2),
        parse_num("-92233720368547758.085", 38, 3),
    };
    const std::array<Op, 8> ops{Op::kEquals,         Op::kNotEquals,
                                Op::kLessThan,       Op::kLessThanEquals,
                                Op::kGreaterThan,    Op::kGreaterThanEquals,
                                Op::kIsDistinctFrom, Op::kIsNotDistinctFrom};

    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(65536));
    LambStageArena arena(&grant);
    const LambScalar::Input in{vals.data(), bm.data()};
    for (const Op op : ops) {
      for (const bool lit_lhs : {false, true}) {
        const LambScalar pred{
            {{kInput, 0, 0, {}, VT::kNumeric},
             {kFrameSlot, 0, 0, {}, VT::kNumeric},
             {kBinary, lit_lhs ? 1U : 0U, lit_lhs ? 0U : 1U, op, VT::kInt64}}};
        auto k = JitInt64Kernels::CompileSelection(pred, d64_s2);
        ASSERT_TRUE(k);
        for (size_t li = 0; li < boundary_lits.size(); ++li) {
          const auto lf = make_lit_frame(std::span(&boundary_lits[li], 1));
          std::vector<uint32_t> got(kN), ref(kN);
          const uint64_t gn =
              k->RunSelection(&in, lf.data(), nullptr, kN, got.data(), &arena);
          const uint64_t rn =
              RunStageTierC0({}, &pred, {}, nullptr, 0, kN, &in, lf.data(),
                             ref.data(), &arena, f_d64);
          ASSERT_EQ(gn, rn) << "op=" << static_cast<int>(op)
                            << " lit_lhs=" << lit_lhs << " li=" << li;
          got.resize(gn);
          ref.resize(rn);
          EXPECT_EQ(got, ref) << "op=" << static_cast<int>(op)
                              << " lit_lhs=" << lit_lhs << " li=" << li;
        }
      }
    }

    // Wide kImm (> INT64_MAX) exact comparison compiles to Tier A SIMD.
    const Numeric128 huge = parse_num("1000000000000000000000000000000", 38, 0);
    const LambScalar wide_imm(
        {{kInput, 0, 0, {}, VT::kNumeric},
         {kImm, 0, 0, {}, VT::kNumeric},
         {kBinary, 0, 1, Op::kLessThan, VT::kInt64}},
        {}, {}, {},
        {huge.RawHi(), std::bit_cast<int64_t>(huge.RawLo()), huge.Scale()});
    auto k_wide = JitInt64Kernels::CompileSelection(wide_imm, d64_s2);
    ASSERT_TRUE(k_wide);
    std::vector<uint32_t> got(kN), ref(kN);
    const uint64_t gn =
        k_wide->RunSelection(&in, nullptr, nullptr, kN, got.data(), &arena);
    const uint64_t rn = RunStageTierC0({}, &wide_imm, {}, nullptr, 0, kN, &in,
                                       nullptr, ref.data(), &arena, f_d64);
    ASSERT_EQ(gn, rn);
    got.resize(gn);
    ref.resize(rn);
    EXPECT_EQ(got, ref);
  }

  // (c) Complex packed Dec64 SIMD arithmetic, control flow, mixed int64, and
  // fused filter+project across all S7 bands (0, sparse, mid, all) vs Tier C0
  // and Tier D.
  {
    constexpr size_t kN = 260;  // 4*64 + 4 tail -> covers all S7 bands.
    std::vector<int64_t> a(kN), b(kN), c(kN), iv(kN), cond(kN);
    std::array<uint64_t, 5> bma{}, bmb{};
    for (size_t i = 0; i < kN; ++i) {
      const size_t blk = i / 64U;
      // Block 0: 0 pass; Block 1: 4 pass (sparse); Block 2: 32 pass (mid);
      // Block 3: 64 pass (all); Tail: mixed.
      const bool want_pass = (blk == 1 && (i % 16U) == 0U) ||
                             (blk == 2 && (i % 2U) == 0U) || (blk == 3) ||
                             (blk == 4 && (i % 2U) == 0U);
      a[i] = want_pass ? 2500 + static_cast<int64_t>(i % 17U) * 10 : -500;
      b[i] = 10000 + static_cast<int64_t>(i % 7U) * 100;  // scale 4 (1.0000..)
      c[i] = want_pass ? 200 : 10;                        // scale 2
      iv[i] = static_cast<int64_t>(i % 5U) - 2;
      cond[i] = (i & 1U) != 0U ? 1 : 0;
      if (blk != 3 && (i % 19U) == 0U) bma[i >> 6] |= uint64_t{1} << (i & 63U);
      if (blk != 3 && (i % 23U) == 0U) bmb[i >> 6] |= uint64_t{1} << (i & 63U);
    }
    // Filter: `((a - b) * c > 10.00) AND (ABS(-a) >= 1.00) AND
    //          (COALESCE(a, b) + iv > 0) AND (CAST(a AS BOOL)) AND
    //          (NULLIF(a, lit2) IS NOT NULL)`
    // Plus IFERROR(a_s2, b_s4) > 0 and SELECT(cond, a_s2, b_s4) > 0.
    LambScalar flt(
        {{kInput, 0, 0, {}, VT::kNumeric},                         // 0: a (s2)
         {kInput, 1, 0, {}, VT::kNumeric},                         // 1: b (s4)
         {kInput, 2, 0, {}, VT::kNumeric},                         // 2: c (s2)
         {kInput, 3, 0, {}, VT::kInt64},                           // 3: iv
         {kInput, 4, 0, {}, VT::kInt64},                           // 4: cond
         {kBinary, 0, 1, Op::kSubtract, VT::kNumeric},             // 5: a - b
         {kBinary, 5, 2, Op::kMultiply, VT::kNumeric},             // 6: (a-b)*c
         {kFrameSlot, 0, 0, {}, VT::kNumeric},                     // 7: 10.00
         {kBinary, 6, 7, Op::kGreaterThan, VT::kInt64},            // 8: > 10.00
         {kUnary, 0, 0, {}, VT::kNumeric, UO::kMinus},             // 9: -a
         {kCallBuiltin, 9, 0, {}, VT::kNumeric, {}, SF::kAbs, 1},  // 10
         {kFrameSlot, 1, 0, {}, VT::kNumeric},                     // 11: 1.00
         {kBinary, 10, 11, Op::kGreaterThanEquals, VT::kInt64},    // 12
         {kBinary, 8, 12, Op::kAnd, VT::kInt64},                   // 13
         {kCoalesce, 0, 1, {}, VT::kNumeric},                      // 14: s4
         {kPromoteNumeric, 3, 0, {}, VT::kNumeric},                // 15: s0
         {kBinary, 14, 15, Op::kAdd, VT::kNumeric},                // 16: s4
         {kFrameSlot, 2, 0, {}, VT::kNumeric},                     // 17: 0.00
         {kBinary, 16, 17, Op::kGreaterThan, VT::kInt64},          // 18
         {kBinary, 13, 18, Op::kAnd, VT::kInt64},                  // 19
         {kCast, 0, 0, {}, VT::kInt64},                            // 20: BOOL
         {kBinary, 19, 20, Op::kAnd, VT::kInt64},                  // 21
         {kNullIf, 0, 11, Op::kEquals, VT::kNumeric},              // 22
         {kUnary, 22, 0, {}, VT::kInt64, UO::kIsNotNull},          // 23
         {kBinary, 21, 23, Op::kAnd, VT::kInt64},                  // 24
         {kIfError, 0, 1, {}, VT::kNumeric},                       // 25: s4
         {kBinary, 25, 17, Op::kGreaterThan, VT::kInt64},          // 26
         {kBinary, 24, 26, Op::kAnd, VT::kInt64},                  // 27
         {kSelect, 4, 0, {}, VT::kNumeric},                        // 28
         {kBinary, 28, 17, Op::kGreaterThan, VT::kInt64},          // 29
         {kBinary, 27, 29, Op::kAnd, VT::kInt64}},                 // 30
        {}, {}, {0, 1});
    flt.code[4].predicate_result = true;
    flt.code[20].predicate_result = true;
    // Projection: `(a * lit1 > b)` (BOOL output) + `NULLIF(lit1, a) > 0`
    const LambScalar prj{{{kInput, 0, 0, {}, VT::kNumeric},
                          {kInput, 1, 0, {}, VT::kNumeric},
                          {kFrameSlot, 0, 0, {}, VT::kNumeric},
                          {kBinary, 0, 2, Op::kMultiply, VT::kNumeric},
                          {kBinary, 3, 1, Op::kGreaterThan, VT::kInt64},
                          {kNullIf, 2, 0, Op::kEquals, VT::kNumeric},
                          {kFrameSlot, 1, 0, {}, VT::kNumeric},
                          {kBinary, 5, 6, Op::kGreaterThan, VT::kInt64},
                          {kBinary, 4, 7, Op::kAnd, VT::kInt64}}};
    const DI flt_d[] = {{DecimalLayout::kDec64, 2},
                        {DecimalLayout::kDec64, 4},
                        {DecimalLayout::kDec64, 2},
                        {},
                        {}};
    const DI prj_d[] = {{DecimalLayout::kDec64, 2}, {DecimalLayout::kDec64, 4}};
    const std::span<const DI> dec_ins[] = {flt_d, prj_d};
    const LambScalar* projs[] = {&prj};

    const auto flt_lits = make_lit_frame(std::array<Numeric128, 3>{
        parse_num("10.00", 10, 2), parse_num("1.00", 10, 2),
        parse_num("0.00", 10, 2)});
    const auto prj_lits = make_lit_frame(std::array<Numeric128, 2>{
        parse_num("2.50", 10, 2), parse_num("0.00", 10, 2)});
    const std::array<LambScalar::Input, 5> fin{{{a.data(), bma.data()},
                                                {b.data(), bmb.data()},
                                                {c.data(), nullptr},
                                                {iv.data(), nullptr},
                                                {cond.data(), nullptr}}};
    const std::array<LambScalar::Input, 2> pin{
        {{a.data(), bma.data()}, {b.data(), bmb.data()}}};

    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(65536));
    LambStageArena arena(&grant);

    std::vector<int64_t> ref_v(kN, 0);
    std::array<uint64_t, 5> ref_n{};
    std::vector<uint32_t> ref_r(kN, 0);
    const LambScalar::Output ref_out{pin.data(), prj_lits.data(), ref_v.data(),
                                     ref_n.data()};
    const uint64_t rn = RunStageTierC0(
        projs, &flt, std::span(&ref_out, 1), nullptr, 0, kN, fin.data(),
        flt_lits.data(), ref_r.data(), &arena, dec_ins);
    ASSERT_GT(rn, 64U);
    ASSERT_LT(rn, kN);

    for (const Tier tier : {Tier::kTierA, Tier::kTierD}) {
      const ScopedTier scoped(tier);
      auto k = JitInt64Kernels::CompileStage(projs, &flt, {}, dec_ins);
      ASSERT_TRUE(k);
      std::vector<int64_t> got_v(kN, 0);
      std::array<uint64_t, 5> got_n{};
      std::vector<uint32_t> got_r(kN, 0);
      const LambScalar::Output got_out{pin.data(), prj_lits.data(),
                                       got_v.data(), got_n.data()};
      const uint64_t gn =
          k->RunStage(std::span(&got_out, 1), nullptr, kN, fin.data(),
                      flt_lits.data(), got_r.data(), &arena);
      ASSERT_EQ(gn, rn) << "tier=" << static_cast<int>(tier);
      for (size_t i = 0; i < rn; ++i) {
        EXPECT_EQ(got_r[i], ref_r[i]) << i;
        const uint64_t gn_bit = (got_n[i >> 6] >> (i & 63U)) & 1ULL;
        const uint64_t rn_bit = (ref_n[i >> 6] >> (i & 63U)) & 1ULL;
        EXPECT_EQ(gn_bit, rn_bit) << i;
        if (!rn_bit) EXPECT_EQ(got_v[i], ref_v[i]) << i;
      }
    }
  }

  // (d) Transparent UINT64_MAX - 1 SIMD deopt -> Tier C0 parity on i64
  // overflows that remain valid Numeric128 values, plus corrupt kFrameSlot
  // scale = 39 on active rows.
  {
    constexpr size_t kN = 128;
    const DI d64_s2[] = {{DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_d64[] = {d64_s2};
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(65536));
    LambStageArena arena(&grant);

    // Multiply overflow (5e17 * 5e17 = 2.5e35, valid Numeric128!), add
    // overflow (5e18 + 5e18 = 1e19), and INT64_MIN negation/ABS.
    const LambScalar mul_ovf{{{kInput, 0, 0, {}, VT::kNumeric},
                              {kBinary, 0, 0, Op::kMultiply, VT::kNumeric},
                              {kFrameSlot, 0, 0, {}, VT::kNumeric},
                              {kBinary, 1, 2, Op::kGreaterThan, VT::kInt64}}};
    const LambScalar add_ovf{{{kInput, 0, 0, {}, VT::kNumeric},
                              {kBinary, 0, 0, Op::kAdd, VT::kNumeric},
                              {kFrameSlot, 0, 0, {}, VT::kNumeric},
                              {kBinary, 1, 2, Op::kGreaterThan, VT::kInt64}}};
    const LambScalar neg_ovf{
        {{kInput, 0, 0, {}, VT::kNumeric},
         {kUnary, 0, 0, {}, VT::kNumeric, UO::kMinus},
         {kCallBuiltin, 0, 0, {}, VT::kNumeric, {}, SF::kAbs, 1},
         {kBinary, 1, 2, Op::kEquals, VT::kInt64}}};
    const auto zero_lit =
        make_lit_frame(std::array<Numeric128, 1>{parse_num("0.00", 10, 2)});

    std::vector<int64_t> big(kN, 500000000000000000LL);
    big[70] = -500000000000000000LL;
    std::vector<int64_t> add_in(kN, 5000000000000000000LL);
    add_in[3] = -5000000000000000000LL;
    std::vector<int64_t> min_in(kN, -42);
    min_in[100] = std::numeric_limits<int64_t>::min();
    min_in[101] = 42;

    auto check_deopt = [&](const LambScalar& pred,
                           const std::vector<int64_t>& col, const char* label) {
      auto k = JitInt64Kernels::CompileSelection(pred, d64_s2);
      ASSERT_TRUE(k) << label;
      const LambScalar::Input in{col.data(), nullptr};
      std::vector<uint32_t> got(kN), ref(kN);
      const uint64_t gn = k->RunSelection(&in, zero_lit.data(), nullptr, kN,
                                          got.data(), &arena);
      const uint64_t rn =
          RunStageTierC0({}, &pred, {}, nullptr, 0, kN, &in, zero_lit.data(),
                         ref.data(), &arena, f_d64);
      ASSERT_EQ(gn, rn) << label;
      got.resize(gn);
      ref.resize(rn);
      EXPECT_EQ(got, ref) << label;
      ASSERT_SUCCESS(arena.GetStatus()) << label;
    };
    check_deopt(mul_ovf, big, "mul_ovf");
    check_deopt(add_ovf, add_in, "add_ovf");
    check_deopt(neg_ovf, min_in, "neg_ovf");

    // Corrupt kFrameSlot scale = 39 deopts to Tier C0 and reports kCorrupt.
    auto k_mul = JitInt64Kernels::CompileSelection(mul_ovf, d64_s2);
    ASSERT_TRUE(k_mul);
    const std::array<int64_t, 4> bad_frame{1, 0, 1, 39};
    const LambScalar::Input in{big.data(), nullptr};
    std::vector<uint32_t> kept(kN);
    EXPECT_EQ(k_mul->RunSelection(&in, bad_frame.data(), nullptr, kN,
                                  kept.data(), &arena),
              UINT64_MAX);
    EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kCorrupt);
    arena.Reset();

    // Scale gap > 18 (`(d7 * d7) * d7` -> s21 compared vs `INT64` s0) falls
    // back cleanly to scalar E10 128-bit registers without emitting a doomed
    // SIMD kernel.
    const DI d64_s7[] = {{DecimalLayout::kDec64, 7}, {}};
    const std::span<const DI> f_s7[] = {d64_s7};
    const LambScalar gap21{{{kInput, 0, 0, {}, VT::kNumeric},
                            {kInput, 1, 0, {}, VT::kInt64},
                            {kBinary, 0, 0, Op::kMultiply, VT::kNumeric},
                            {kBinary, 2, 0, Op::kMultiply, VT::kNumeric},
                            {kBinary, 3, 1, Op::kGreaterThan, VT::kInt64}}};
    auto k_gap = JitInt64Kernels::CompileSelection(gap21, d64_s7);
    ASSERT_TRUE(k_gap);
    std::vector<int64_t> s7_vals(kN, 20000000LL);  // 2.0 at scale 7 -> 2^3 = 8
    std::vector<int64_t> rhs_i(kN, 7);
    rhs_i[17] = 9;
    const std::array<LambScalar::Input, 2> gap_in{
        {{s7_vals.data(), nullptr}, {rhs_i.data(), nullptr}}};
    std::vector<uint32_t> gg(kN), rg(kN);
    const uint64_t ggn = k_gap->RunSelection(gap_in.data(), nullptr, nullptr,
                                             kN, gg.data(), &arena);
    const uint64_t rgn =
        RunStageTierC0({}, &gap21, {}, nullptr, 0, kN, gap_in.data(), nullptr,
                       rg.data(), &arena, f_s7);
    ASSERT_EQ(ggn, rgn);
    gg.resize(ggn);
    rg.resize(rgn);
    EXPECT_EQ(gg, rg);
  }

  // (e) Scalar E10 escaping kNumeric outputs (kDec64 and kDec128, count=128),
  // CAST/SAFE_CAST INT64->NUMERIC(p,s) and same-scale NUMERIC->NUMERIC(p,s),
  // boxed Value[] leaf read (0 arena bytes), and mixed arena+register CASE
  // (0 inttoptr) across Tier A/B, Tier D, and Tier C0.
  {
    constexpr size_t kN = 128;
    const DI pair64[] = {{DecimalLayout::kDec64, 2},
                         {DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_p64[] = {pair64};
    const LambScalar dec64_mul{{{kInput, 0, 0, {}, VT::kNumeric},
                                {kInput, 1, 0, {}, VT::kNumeric},
                                {kBinary, 0, 1, Op::kMultiply, VT::kNumeric}}};
    const LambScalar* mul_projs[] = {&dec64_mul};

    IrDumpCapture dump;
    auto k_mul64 = JitInt64Kernels::CompileStage(mul_projs, nullptr, {}, f_p64);
    ASSERT_TRUE(WarmStage(k_mul64));
    const auto pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(pre.size(), 1U);
    ExpectCommonIrInvariants(pre[0], "e10.esc_mul64.pre");
    EXPECT_EQ(pre[0].find("alloca "), std::string::npos);
    EXPECT_EQ(pre[0].find("TinylambNumericOpRegs"), std::string::npos);
    EXPECT_NE(pre[0].find("@TinylambStoreNumericParts("), std::string::npos);

    std::vector<int64_t> a(kN), b(kN);
    for (size_t i = 0; i < kN; ++i) {
      a[i] = static_cast<int64_t>(i) * 123 - 5000;
      b[i] = static_cast<int64_t>(i) * 7 - 200;
    }
    const std::array<LambScalar::Input, 2> pin{
        {{a.data(), nullptr}, {b.data(), nullptr}}};
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1 << 20));
    LambStageArena got_arena(&grant);
    LambStageArena ref_arena(&grant);
    std::vector<int64_t> gv(kN), rv(kN);
    std::array<uint64_t, 2> gn{}, rn{};
    const LambScalar::Output go{pin.data(), nullptr, gv.data(), gn.data()};
    const LambScalar::Output ro{pin.data(), nullptr, rv.data(), rn.data()};
    ASSERT_EQ(k_mul64->RunStage(std::span(&go, 1), nullptr, kN, nullptr,
                                nullptr, nullptr, &got_arena),
              kN);
    ASSERT_EQ(RunStageTierC0(mul_projs, nullptr, std::span(&ro, 1), nullptr, 0,
                             kN, nullptr, nullptr, nullptr, &ref_arena, f_p64),
              kN);
    for (size_t i = 0; i < kN; ++i) {
      const auto* gp = std::bit_cast<const Numeric128*>(gv[i]);
      const auto* rp = std::bit_cast<const Numeric128*>(rv[i]);
      ASSERT_NE(gp, nullptr);
      ASSERT_NE(rp, nullptr);
      EXPECT_EQ(*gp, *rp) << i;
    }

    // CAST / SAFE_CAST INT64 -> NUMERIC(5, 2) with overflow + INT64_MIN.
    const uint32_t ps_5_2 = NumericCastSpec{5, 2}.Encode();
    const LambScalar safe_cast_num{{{kInput, 0, 0, {}, VT::kInt64},
                                    {kSafeCast, 0, ps_5_2, {}, VT::kNumeric}}};
    const LambScalar* sc_projs[] = {&safe_cast_num};
    auto k_sc = JitInt64Kernels::CompileStage(sc_projs);
    ASSERT_TRUE(k_sc);
    const std::array<int64_t, 6> ivals{
        0, 999, -999, 1000, -1000, std::numeric_limits<int64_t>::min()};
    const LambScalar::Input iin{ivals.data(), nullptr};
    std::array<int64_t, 6> gcv{}, rcv{};
    uint64_t gcn = 0, rcn = 0;
    const LambScalar::Output gco{&iin, nullptr, gcv.data(), &gcn};
    const LambScalar::Output rco{&iin, nullptr, rcv.data(), &rcn};
    ASSERT_EQ(k_sc->RunStage(std::span(&gco, 1), nullptr, ivals.size(), nullptr,
                             nullptr, nullptr, &got_arena),
              ivals.size());
    ASSERT_EQ(
        RunStageTierC0(sc_projs, nullptr, std::span(&rco, 1), nullptr, 0,
                       ivals.size(), nullptr, nullptr, nullptr, &ref_arena),
        ivals.size());
    EXPECT_EQ(gcn, rcn);
    EXPECT_EQ(gcn, (1ULL << 3) | (1ULL << 4) | (1ULL << 5));
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(*std::bit_cast<const Numeric128*>(gcv[i]),
                *std::bit_cast<const Numeric128*>(rcv[i]))
          << i;
    }

    // Boxed Value[] kNumeric input comparison uses 0 arena bytes via
    // TinylambReadNumericLeaf.
    const LambScalar boxed_cmp{{{kInput, 0, 0, {}, VT::kNumeric},
                                {kInput, 1, 0, {}, VT::kNumeric},
                                {kBinary, 0, 1, Op::kLessThan, VT::kInt64}}};
    auto k_box = JitInt64Kernels::CompileSelection(boxed_cmp);
    ASSERT_TRUE(k_box);
    const std::array<Value, 4> bv0{Value::Numeric(parse_num("1.25", 10, 2)),
                                   Value::Numeric(parse_num("9.99", 10, 2)),
                                   Value::Numeric(parse_num("-5.50", 10, 2)),
                                   Value::Numeric(parse_num("0.00", 10, 2))};
    const std::array<Value, 4> bv1{Value::Numeric(parse_num("2.00", 10, 2)),
                                   Value::Numeric(parse_num("1.00", 10, 2)),
                                   Value::Numeric(parse_num("-5.49", 10, 2)),
                                   Value::Numeric(parse_num("0.00", 10, 2))};
    const std::array<LambScalar::Input, 2> bin{
        {{bv0.data(), nullptr}, {bv1.data(), nullptr}}};
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny, coord.AcquireGrant(1));
    LambStageArena tiny_arena(&tiny);
    std::array<uint32_t, 4> bk{};
    ASSERT_EQ(k_box->RunSelection(bin.data(), nullptr, nullptr, 4, bk.data(),
                                  &tiny_arena),
              2U);
    EXPECT_EQ(bk[0], 0U);
    EXPECT_EQ(bk[1], 2U);
    EXPECT_EQ(tiny.UsedBytes(), 0U);

    // Mixed arena-backed (a / b) + register-backed (dec64) CASE emits zero
    // inttoptr and matches Tier C0.
    LambScalar mixed_case(
        {{kInput, 0, 0, {}, VT::kInt64},              // 0: cond
         {kInput, 1, 0, {}, VT::kNumeric},            // 1: a (s2)
         {kInput, 2, 0, {}, VT::kNumeric},            // 2: b (s2)
         {kBinary, 1, 2, Op::kDivide, VT::kNumeric},  // 3: a / b (arena)
         {kSelect, 0, 0, {}, VT::kNumeric}},          // 4: cond ? a/b : a
        {}, {}, {3, 1});
    mixed_case.code[0].predicate_result = true;
    const DI mc_d[] = {
        {}, {DecimalLayout::kDec64, 2}, {DecimalLayout::kDec64, 2}};
    const std::span<const DI> f_mc[] = {mc_d};
    const LambScalar* mc_projs[] = {&mixed_case};
    IrDumpCapture mc_dump;
    auto k_mc = JitInt64Kernels::CompileStage(mc_projs, nullptr, {}, f_mc);
    ASSERT_TRUE(WarmStage(k_mc));
    const auto mc_pre =
        mc_dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_EQ(mc_pre.size(), 1U);
    ExpectCommonIrInvariants(mc_pre[0], "e10.mixed_case.pre");
    EXPECT_EQ(mc_pre[0].find("inttoptr"), std::string::npos);

    const std::array<int64_t, 4> mc_cond{1, 0, 1, 0};
    const std::array<int64_t, 4> mc_a{1000, 250, -600, 75};
    const std::array<int64_t, 4> mc_b{400, 100, 200, 100};
    const std::array<LambScalar::Input, 3> mcin{{{mc_cond.data(), nullptr},
                                                 {mc_a.data(), nullptr},
                                                 {mc_b.data(), nullptr}}};
    std::array<int64_t, 4> gmv{}, rmv{};
    uint64_t gmn = 0, rmn = 0;
    const LambScalar::Output gmo{mcin.data(), nullptr, gmv.data(), &gmn};
    const LambScalar::Output rmo{mcin.data(), nullptr, rmv.data(), &rmn};
    ASSERT_EQ(k_mc->RunStage(std::span(&gmo, 1), nullptr, 4, nullptr, nullptr,
                             nullptr, &got_arena),
              4U);
    ASSERT_EQ(RunStageTierC0(mc_projs, nullptr, std::span(&rmo, 1), nullptr, 0,
                             4, nullptr, nullptr, nullptr, &ref_arena, f_mc),
              4U);
    EXPECT_EQ(gmn, rmn);
    for (size_t i = 0; i < 4; ++i) {
      EXPECT_EQ(*std::bit_cast<const Numeric128*>(gmv[i]),
                *std::bit_cast<const Numeric128*>(rmv[i]))
          << i;
    }
  }

  // (f) Register-resident NUMERIC <-> DOUBLE lowering & zero-alloca
  // TinylambReadNumericLeaf: TPC-DS Q1 shape `dec64 > 1.2 * boxed_numeric`,
  // CAST(NUMERIC AS DOUBLE) across 2^53 / scale=22 boundaries, and exact
  // sub-ULP tie-break comparisons (`1.1` vs `double(1.1)`, `2^53+1` vs `2^53`,
  // `0.25`, `NaN`, `±inf`, `-0.0`, `NULLIF`, `IS [NOT] DISTINCT FROM`).
  {
    const LambScalar q1_flt{{{kInput, 0, 0, {}, VT::kNumeric},
                             {kInput, 1, 0, {}, VT::kNumeric},
                             {kFrameSlot, 0, 0, {}, VT::kDouble},
                             {kBinary, 2, 1, Op::kMultiply, VT::kDouble},
                             {kBinary, 0, 3, Op::kGreaterThan, VT::kInt64}}};
    const DI q1_d[] = {{DecimalLayout::kDec64, 2}, {}};
    const std::span<const DI> f_q1[] = {q1_d};

    IrDumpCapture dump;
    auto k_q1 = JitInt64Kernels::CompileSelection(q1_flt, q1_d);
    ASSERT_TRUE(WarmStage(k_q1));
    const auto pre = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    const auto opt = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_EQ(pre.size(), 1U);
    ASSERT_EQ(opt.size(), 1U);
    ExpectCommonIrInvariants(pre[0], "e10.num_dbl_q1.pre");
    ExpectCommonIrInvariants(opt[0], "e10.num_dbl_q1.opt");
    EXPECT_EQ(pre[0].find("alloca "), std::string::npos);
    EXPECT_EQ(pre[0].find("TinylambNumericOp("), std::string::npos);
    EXPECT_NE(pre[0].find("ptr @TinylambReadNumericLeaf("), std::string::npos);
    EXPECT_NE(pre[0].find("@TinylambNumericCmpDouble("), std::string::npos);

    const std::array<int64_t, 5> lhs64{119, 120, 121, 0, -50};
    const std::array<Value, 5> rhs_box{
        Value::Numeric(parse_num("1.00", 10, 2)),
        Value::Numeric(parse_num("1.00", 10, 2)),
        Value::Numeric(parse_num("1.00", 10, 2)),
        Value::Numeric(parse_num("0.00", 10, 2)),
        Value::Numeric(parse_num("-1.00", 10, 2))};
    const std::array<LambScalar::Input, 2> q1_in{
        {{lhs64.data(), nullptr}, {rhs_box.data(), nullptr}}};
    const int64_t lit_1_2 = std::bit_cast<int64_t>(1.2);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny, coord.AcquireGrant(1));
    LambStageArena tiny_arena(&tiny);
    std::array<uint32_t, 5> got_k{}, ref_k{};
    const uint64_t gn = k_q1->RunSelection(q1_in.data(), &lit_1_2, nullptr, 5,
                                           got_k.data(), &tiny_arena);
    const uint64_t rn =
        RunStageTierC0({}, &q1_flt, {}, nullptr, 0, 5, q1_in.data(), &lit_1_2,
                       ref_k.data(), &tiny_arena, f_q1);
    ASSERT_EQ(gn, rn);
    EXPECT_EQ(tiny.UsedBytes(), 0U);
    for (size_t i = 0; i < rn; ++i) EXPECT_EQ(got_k[i], ref_k[i]);

    // Sub-ULP tie-breaks & special doubles across all 8 comparison ops and
    // both orientations (NUMERIC <op> DOUBLE and DOUBLE <op> NUMERIC).
    const std::array<Value, 9> num_vals{
        Value::Numeric(parse_num("1.1", 10, 1)),
        Value::Numeric(parse_num("0.1", 10, 1)),
        Value::Numeric(parse_num("0.25", 10, 2)),
        Value::Numeric(parse_num("9007199254740993", 38, 0)),  // 2^53 + 1
        Value::Numeric(parse_num("9007199254740992", 38, 0)),  // 2^53
        Value::Numeric(parse_num("0.00", 10, 2)),
        Value::Numeric(parse_num("1.00", 10, 2)),
        Value::Numeric(parse_num("-1.00", 10, 2)),
        Value::Numeric(parse_num("100000000000000000000000.00", 38, 2))};
    const std::array<double, 9> dbl_vals{
        1.1,
        0.1,
        0.25,
        9007199254740992.0,  // rounds == 2^53 + 1!
        9007199254740992.0,
        -0.0,
        std::numeric_limits<double>::quiet_NaN(),
        std::numeric_limits<double>::infinity(),
        -std::numeric_limits<double>::infinity()};
    const uint64_t nbm = 1ULL << 8;
    const std::array<LambScalar::Input, 2> cin{
        {{num_vals.data(), &nbm}, {dbl_vals.data(), nullptr}}};
    const std::array<Op, 8> ops{Op::kEquals,         Op::kNotEquals,
                                Op::kLessThan,       Op::kLessThanEquals,
                                Op::kGreaterThan,    Op::kGreaterThanEquals,
                                Op::kIsDistinctFrom, Op::kIsNotDistinctFrom};
    for (const Op op : ops) {
      for (const bool dbl_lhs : {false, true}) {
        const LambScalar pred{
            {{kInput, 0, 0, {}, VT::kNumeric},
             {kInput, 1, 0, {}, VT::kDouble},
             {kBinary, dbl_lhs ? 1U : 0U, dbl_lhs ? 0U : 1U, op, VT::kInt64}}};
        auto kc = JitInt64Kernels::CompileSelection(pred);
        ASSERT_TRUE(kc);
        std::array<uint32_t, 9> gk{}, rk{};
        const uint64_t cgn = kc->RunSelection(cin.data(), nullptr, nullptr, 9,
                                              gk.data(), &tiny_arena);
        const uint64_t crn =
            RunStageTierC0({}, &pred, {}, nullptr, 0, 9, cin.data(), nullptr,
                           rk.data(), &tiny_arena);
        ASSERT_EQ(cgn, crn)
            << "op=" << static_cast<int>(op) << " dbl_lhs=" << dbl_lhs;
        for (size_t i = 0; i < crn; ++i) EXPECT_EQ(gk[i], rk[i]);
      }
    }

    // CAST(NUMERIC AS DOUBLE) parity across <=2^53, >2^53, scale=22, scale=38.
    const LambScalar cast_d{
        {{kInput, 0, 0, {}, VT::kNumeric}, {kCast, 0, 0, {}, VT::kDouble}}};
    const LambScalar* cd_projs[] = {&cast_d};
    auto k_cd = JitInt64Kernels::CompileStage(cd_projs);
    ASSERT_TRUE(k_cd);
    const std::array<Value, 6> cnums{
        Value::Numeric(parse_num("0.00", 10, 2)),
        Value::Numeric(parse_num("-9007199254740992", 38, 0)),
        Value::Numeric(parse_num("9007199254740993", 38, 0)),
        Value::Numeric(parse_num("123456.7890123456789012345678", 38, 22)),
        Value::Numeric(
            parse_num("0.00000000000000000000000000000000000001", 38, 38)),
        Value::Numeric(parse_num(std::string(38, '9'), 38, 0))};
    const LambScalar::Input cd_in{cnums.data(), nullptr};
    std::array<int64_t, 6> gdv{}, rdv{};
    uint64_t gdn = 0, rdn = 0;
    const LambScalar::Output gdo{&cd_in, nullptr, gdv.data(), &gdn};
    const LambScalar::Output rdo{&cd_in, nullptr, rdv.data(), &rdn};
    ASSERT_EQ(k_cd->RunStage(std::span(&gdo, 1), nullptr, 6, nullptr, nullptr,
                             nullptr, &tiny_arena),
              6U);
    ASSERT_EQ(RunStageTierC0(cd_projs, nullptr, std::span(&rdo, 1), nullptr, 0,
                             6, nullptr, nullptr, nullptr, &tiny_arena),
              6U);
    EXPECT_EQ(gdn, rdn);
    for (size_t i = 0; i < 6; ++i) {
      EXPECT_EQ(gdv[i], rdv[i]) << i;
    }

    // (g) Regression tests for B1, B2, B3, and nit (c):
    // B1: 10^38-overflowing NUMERIC product inside NULLIFERROR(...) > 1.0,
    // NULLIFERROR(...) + 1.0, and IFERROR(CAST(... AS DOUBLE), 0.0) must not
    // read uninitialized fb_oslot or branch on poison.
    {
      const auto huge25 = parse_num("10000000000000000000000000", 38, 0);
      const std::array<Decimal128Bits, 4> d128_in{
          Decimal128Bits{.lo = huge25.RawLo(), .hi = huge25.RawHi()},
          Decimal128Bits::FromInt64(5),
          Decimal128Bits{.lo = huge25.RawLo(), .hi = huge25.RawHi()},
          Decimal128Bits::FromInt64(-3)};
      const DI d128_s0[] = {{DecimalLayout::kDec128, 0}};
      const std::span<const DI> f_d128[] = {d128_s0};
      const LambScalar::Input in128{d128_in.data(), nullptr};
      const int64_t dbl_one = std::bit_cast<int64_t>(1.0);
      const int64_t dbl_zero = std::bit_cast<int64_t>(0.0);

      // 1) NULLIFERROR(a * a) > 1.0
      const LambScalar b1_cmp({{kInput, 0, 0, {}, VT::kNumeric},
                               {kBinary, 0, 0, Op::kMultiply, VT::kNumeric},
                               {kNullIfError, 1, 0, {}, VT::kNumeric},
                               {kImm, 0, 0, {}, VT::kDouble},
                               {kBinary, 2, 3, Op::kGreaterThan, VT::kInt64}},
                              {}, {}, {}, {dbl_one});
      // 2) NULLIFERROR(a * a) + 1.0
      const LambScalar b1_add({{kInput, 0, 0, {}, VT::kNumeric},
                               {kBinary, 0, 0, Op::kMultiply, VT::kNumeric},
                               {kNullIfError, 1, 0, {}, VT::kNumeric},
                               {kImm, 0, 0, {}, VT::kDouble},
                               {kBinary, 2, 3, Op::kAdd, VT::kDouble}},
                              {}, {}, {}, {dbl_one});
      // 3) IFERROR(CAST(a * a AS DOUBLE), 0.0)
      const LambScalar b1_iferr({{kInput, 0, 0, {}, VT::kNumeric},
                                 {kBinary, 0, 0, Op::kMultiply, VT::kNumeric},
                                 {kCast, 1, 0, {}, VT::kDouble},
                                 {kImm, 0, 0, {}, VT::kDouble},
                                 {kIfError, 2, 3, {}, VT::kDouble}},
                                {}, {}, {}, {dbl_zero});

      for (const LambScalar* prog : {&b1_cmp, &b1_add, &b1_iferr}) {
        const LambScalar* ps[] = {prog};
        std::array<int64_t, 4> rv{};
        uint64_t b1_rn = 0;
        const LambScalar::Output ro{&in128, nullptr, rv.data(), &b1_rn};
        ASSERT_EQ(
            RunStageTierC0(ps, nullptr, std::span(&ro, 1), nullptr, 0, 4,
                           nullptr, nullptr, nullptr, &tiny_arena, f_d128),
            4U);
        for (const Tier tier : {Tier::kTierA, Tier::kTierD}) {
          const ScopedTier scoped(tier);
          auto kp = JitInt64Kernels::CompileStage(ps, nullptr, {}, f_d128);
          ASSERT_TRUE(kp);
          std::array<int64_t, 4> gv{};
          uint64_t b1_gn = 0;
          const LambScalar::Output go{&in128, nullptr, gv.data(), &b1_gn};
          ASSERT_EQ(kp->RunStage(std::span(&go, 1), nullptr, 4, nullptr,
                                 nullptr, nullptr, &tiny_arena),
                    4U);
          EXPECT_EQ(b1_gn, b1_rn);
          for (size_t i = 0; i < 4; ++i) {
            if (((b1_rn >> i) & 1ULL) == 0ULL) EXPECT_EQ(gv[i], rv[i]) << i;
          }
        }
      }

      // Nit (c): kDec128 escaping arithmetic + same-scale NUMERIC ->
      // NUMERIC(p, s) cast parity.
      const uint32_t ps_4_0 = NumericCastSpec{4, 0}.Encode();
      const LambScalar d128_cast{{{kInput, 0, 0, {}, VT::kNumeric},
                                  {kSafeCast, 0, ps_4_0, {}, VT::kNumeric}}};
      const LambScalar* dc_ps[] = {&d128_cast};
      auto k_dc = JitInt64Kernels::CompileStage(dc_ps, nullptr, {}, f_d128);
      ASSERT_TRUE(k_dc);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, big_g,
                            coord.AcquireGrant(1 << 16));
      LambStageArena g_ar(&big_g), r_ar(&big_g);
      std::array<int64_t, 4> gdv128{}, rdv128{};
      uint64_t gdn128 = 0, rdn128 = 0;
      const LambScalar::Output gdo128{&in128, nullptr, gdv128.data(), &gdn128};
      const LambScalar::Output rdo128{&in128, nullptr, rdv128.data(), &rdn128};
      ASSERT_EQ(k_dc->RunStage(std::span(&gdo128, 1), nullptr, 4, nullptr,
                               nullptr, nullptr, &g_ar),
                4U);
      ASSERT_EQ(RunStageTierC0(dc_ps, nullptr, std::span(&rdo128, 1), nullptr,
                               0, 4, nullptr, nullptr, nullptr, &r_ar, f_d128),
                4U);
      EXPECT_EQ(gdn128, rdn128);
      EXPECT_EQ(gdn128, (1ULL << 0) | (1ULL << 2));
      for (const size_t i : {size_t{1}, size_t{3}}) {
        EXPECT_EQ(*std::bit_cast<const Numeric128*>(gdv128[i]),
                  *std::bit_cast<const Numeric128*>(rdv128[i]));
      }
    }

    // B2: multi-root stage where root 0 hits an uncaught SQL error (1 / 0) and
    // root 1 is a mixed arena+register CASE under a 1-byte arena grant; root 1
    // must NOT call TinylambStoreNumericParts and shadow the SQL error with
    // kMemoryLimitExceeded.
    {
      LambScalar mr_b2(
          {{kInput, 0, 0, {}, VT::kInt64},              // 0: cond (pred)
           {kInput, 1, 0, {}, VT::kInt64},              // 1: divisor (0)
           {kImm, 0, 0, {}, VT::kInt64},                // 2: 1
           {kBinary, 2, 1, Op::kModulo, VT::kInt64},    // 3: 1 % divisor (err)
           {kInput, 2, 0, {}, VT::kNumeric},            // 4: a (s2)
           {kInput, 3, 0, {}, VT::kNumeric},            // 5: b (s2)
           {kBinary, 4, 5, Op::kDivide, VT::kNumeric},  // 6: a / b (arena)
           {kSelect, 0, 0, {}, VT::kNumeric}},          // 7: cond ? a/b : a
          {3, 7}, {}, {6, 4}, {1});
      mr_b2.code[0].predicate_result = true;
      const DI b2_d[] = {
          {}, {}, {DecimalLayout::kDec64, 2}, {DecimalLayout::kDec64, 2}};
      const std::span<const DI> f_b2[] = {b2_d};
      const LambScalar* b2_ps[] = {&mr_b2};
      auto k_b2 = JitInt64Kernels::CompileStage(b2_ps, nullptr, {}, f_b2);
      ASSERT_TRUE(k_b2);
      const int64_t cond_v = 0;  // selects register arm `a`
      const int64_t zero_div = 0;
      const int64_t num_a = 100;
      const int64_t num_b = 200;
      const std::array<LambScalar::Input, 4> b2_in{{{&cond_v, nullptr},
                                                    {&zero_div, nullptr},
                                                    {&num_a, nullptr},
                                                    {&num_b, nullptr}}};
      int64_t o0 = 0, o1 = 0;
      uint64_t n0 = 0, n1 = 0;
      const std::array<LambScalar::Output, 2> b2_out{
          {{b2_in.data(), nullptr, &o0, &n0}, {nullptr, nullptr, &o1, &n1}}};
      ASSERT_SUCCESS(tiny_arena.GetStatus());
      EXPECT_EQ(k_b2->RunStage(b2_out, nullptr, 1, nullptr, nullptr, nullptr,
                               &tiny_arena),
                UINT64_MAX);
      ASSERT_SUCCESS(tiny_arena.GetStatus());
      EXPECT_EQ(tiny.UsedBytes(), 0U);
    }

    // B3: root-mask kFrameSlot kNumeric used only by IS NULL (folded by
    // stage_opt/DCE while retained for InstHasFatal) with scale = 39 alongside
    // a packed Dec64 SIMD filter on count = 128 must deopt to Tier C0 and
    // report kCorrupt (matching scalar evaluate / Tier C0).
    {
      constexpr size_t kN = 128;
      const LambScalar b3_flt{{{kFrameSlot, 0, 0, {}, VT::kNumeric},
                               {kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull},
                               {kInput, 0, 0, {}, VT::kNumeric},
                               {kFrameSlot, 1, 0, {}, VT::kNumeric},
                               {kBinary, 2, 3, Op::kGreaterThan, VT::kInt64},
                               {kBinary, 1, 4, Op::kOr, VT::kInt64}}};
      const DI d64_s2[] = {{DecimalLayout::kDec64, 2}};
      auto k_b3 = JitInt64Kernels::CompileSelection(b3_flt, d64_s2);
      ASSERT_TRUE(k_b3);
      std::vector<int64_t> col(kN, 500);
      const LambScalar::Input b3_in{col.data(), nullptr};
      // slot 0 -> offset 2 (bad scale 39), slot 1 -> offset 5 (valid 1.00)
      const std::array<int64_t, 8> b3_lits{2, 5, 0, 1, 39, 0, 100, 2};
      std::vector<uint32_t> kept(kN);
      EXPECT_EQ(k_b3->RunSelection(&b3_in, b3_lits.data(), nullptr, kN,
                                   kept.data(), &tiny_arena),
                UINT64_MAX);
      EXPECT_EQ(tiny_arena.GetStatus().GetCode(), StatusCode::kCorrupt);
      tiny_arena.Reset();
    }
  }
}

TEST(JitTest, FastLanesPackedSelectionSimdScalarAndValidation) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using VT = ValueType;

  auto pack_fl = [](std::span<const uint64_t, fastlanes::kTileSize> deltas,
                    uint8_t bw) -> std::vector<uint8_t> {
    std::vector<uint8_t> buf(fastlanes::TileByteSize(bw), 0);
    if (bw == 64U) {
      for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
        const uint64_t le = htole64(deltas[i]);
        std::memcpy(buf.data() + (i * 8U), &le, sizeof(le));
      }
    } else {
      fastlanes::PackTile1024U64(deltas.data(), bw, buf.data());
    }
    return buf;
  };
  auto pack_seq_le = [](std::span<const uint64_t> vals,
                        uint8_t w) -> std::vector<uint8_t> {
    std::vector<uint8_t> buf((vals.size() * w + 7U) / 8U, 0);
    for (size_t i = 0; i < vals.size(); ++i) {
      for (uint8_t b = 0; b < w; ++b) {
        if (((vals[i] >> b) & 1ULL) != 0ULL) {
          const size_t bit = i * w + b;
          buf[bit / 8U] |= static_cast<uint8_t>(1U << (bit % 8U));
        }
      }
    }
    return buf;
  };

  const LambScalar pred(
      {{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, kGreaterThanEquals}});
  const uint8_t col0[] = {0};

  // Validation rejects invalid FastLanes layout combinations.
  for (const JitPackedLayout bad : {
           JitPackedLayout{.bits = 0, .fastlanes = true},
           JitPackedLayout{.bits = 65, .fastlanes = true},
           JitPackedLayout{.bits = 10, .msb_first = true, .fastlanes = true},
           JitPackedLayout{.bits = 8, .dictionary = true, .fastlanes = true},
           JitPackedLayout{.bits = 64, .raw_double = true, .fastlanes = true},
       }) {
    EXPECT_FALSE(JitInt64Kernels::CompilePackedSelection(
        pred, std::span(&bad, 1), col0));
  }

  // Sweep widths across power-of-two u32, non-pow2 u32, exact u32, u64, and
  // exact u64, checking both IR invariants and bit-exact runtime output across
  // aligned/unaligned `first_row`, partial/full `count`, NULLs, and wraparound.
  constexpr std::array<uint8_t, 21> kWidths = {
      1,  2,  3,  4,  5,  7,  8,  10, 12, 14, 16,
      17, 24, 31, 32, 33, 40, 48, 53, 63, 64,
  };
  constexpr std::array<uint8_t, 8> kIrCheckWidths = {
      1, 8, 10, 16, 31, 32, 40, 64,
  };
  const bool forced_non_simd =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA) ==
      jit_detail::JitCompileTier::kTierD;
  for (const uint8_t bw : kWidths) {
    const uint64_t mask =
        bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    std::array<uint64_t, fastlanes::kTileSize> deltas{};
    std::array<uint64_t, fastlanes::kTileSize / 64U> null_bm{};
    for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
      const uint64_t raw =
          (i == 0)    ? 0ULL
          : (i == 1)  ? mask
          : (i == 31) ? (mask ^ 1ULL)
          : (i == 32) ? (mask >> 1U)
          : (i == 1023)
              ? mask
              : ((uint64_t{i} * 0x9e3779b97f4a7c15ULL) ^ (uint64_t{i} << 17));
      deltas[i] = raw & mask;
      if (i % 19U == 0U) {
        null_bm[i >> 6U] |= uint64_t{1} << (i & 63U);
      }
    }
    const auto tile = pack_fl(deltas, bw);
    const JitPackedLayout layout{.bits = bw, .fastlanes = true};

    const bool check_ir =
        !forced_non_simd &&
        std::find(kIrCheckWidths.begin(), kIrCheckWidths.end(), bw) !=
            kIrCheckWidths.end();
    std::optional<IrDumpCapture> dump;
    if (check_ir) dump.emplace();

    auto kernel = JitInt64Kernels::CompilePackedSelection(
        pred, std::span(&layout, 1), col0);
    ASSERT_TRUE(kernel) << "bw=" << int(bw);

    if (check_ir) {
      const auto pres = dump->ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
      ASSERT_FALSE(pres.empty()) << "bw=" << int(bw);
      ExpectCommonIrInvariants(pres[0], "fastlanes.pre");
      bool saw_simd = false;
      for (const auto& blk : ParseIrBlocks(pres[0])) {
        if (blk.label == "packed.simd.b") {
          saw_simd = true;
          EXPECT_EQ(blk.body.find("llvm.masked.gather"), std::string::npos)
              << "bw=" << int(bw) << "\n"
              << blk.body;
          EXPECT_NE(blk.body.find("load <"), std::string::npos)
              << "bw=" << int(bw) << "\n"
              << blk.body;
          const bool need_fshr =
              (bw < 32U && (32U % bw) != 0U) || (bw > 32U && bw < 64U);
          if (need_fshr) {
            EXPECT_NE(blk.body.find("llvm.fshr.v"), std::string::npos)
                << "bw=" << int(bw) << "\n"
                << blk.body;
          } else {
            EXPECT_EQ(blk.body.find("llvm.fshr"), std::string::npos)
                << "bw=" << int(bw) << "\n"
                << blk.body;
          }
        }
      }
      EXPECT_TRUE(saw_simd) << "bw=" << int(bw);
    }

    const int64_t base = (bw == 64U) ? INT64_MIN : -50000;
    const int64_t thresh =
        (bw == 64U) ? 0 : (base + static_cast<int64_t>(mask / 2U));
    constexpr std::array<uint32_t, 7> kFirsts = {0, 1, 3, 7, 16, 37, 1000};
    for (const uint32_t first : kFirsts) {
      const uint32_t max_n = fastlanes::kTileSize - first;
      const std::array<uint32_t, 6> counts = {
          0U,
          1U,
          std::min<uint32_t>(7U, max_n),
          std::min<uint32_t>(33U, max_n),
          std::min<uint32_t>(100U, max_n),
          max_n,
      };
      for (const uint32_t count : counts) {
        for (const bool with_nulls : {false, true}) {
          const JitPackedInput col{
              tile, first, with_nulls ? null_bm.data() : nullptr,
              base, {},    with_nulls ? first : 0U};
          std::vector<uint32_t> out(std::max<size_t>(count, 1U), 0xdeadbeefU);

          const uint64_t got = kernel->RunPackedSelection(
              std::span(&col, 1), count, &thresh, out.data());

          std::vector<uint32_t> want;
          for (uint32_t i = 0; i < count; ++i) {
            const uint32_t r = first + i;
            if (with_nulls && ((null_bm[r >> 6U] >> (r & 63U)) & 1ULL) != 0U) {
              continue;
            }
            const auto decoded = static_cast<int64_t>(
                static_cast<uint64_t>(base) + deltas[first + i]);
            if (decoded >= thresh) want.push_back(i);
          }
          ASSERT_EQ(got, want.size())
              << "bw=" << int(bw) << " first=" << first << " count=" << count
              << " nulls=" << with_nulls;
          for (size_t k = 0; k < want.size(); ++k) {
            EXPECT_EQ(out[k], want[k]);
          }
        }
      }
    }

    // Runtime bounds rejections on FastLanes tiles.
    std::array<uint32_t, 32> scratch{};
    const JitPackedInput short_buf{
        std::span<const uint8_t>(tile.data(), tile.size() - 1U),
        0,
        nullptr,
        base,
        {}};
    EXPECT_EQ(kernel->RunPackedSelection(std::span(&short_buf, 1), 1, &thresh,
                                         scratch.data()),
              UINT64_MAX);
    const JitPackedInput oob_first{tile, 1025, nullptr, base, {}};
    EXPECT_EQ(kernel->RunPackedSelection(std::span(&oob_first, 1), 1, &thresh,
                                         scratch.data()),
              UINT64_MAX);
    const JitPackedInput oob_span{tile, 1000, nullptr, base, {}};
    EXPECT_EQ(kernel->RunPackedSelection(std::span(&oob_span, 1), 25, &thresh,
                                         scratch.data()),
              UINT64_MAX);
  }

  // Cache key separates `fastlanes = false` vs `fastlanes = true`.
  {
    std::array<uint64_t, fastlanes::kTileSize> vals{};
    for (size_t i = 0; i < fastlanes::kTileSize; ++i)
      vals[i] = (i * 7U) & 1023U;
    const auto fl_buf = pack_fl(vals, 10);
    const auto seq_buf = pack_seq_le(vals, 10);
    const JitPackedLayout fl_l{.bits = 10, .fastlanes = true};
    const JitPackedLayout seq_l{.bits = 10, .fastlanes = false};
    auto k_seq = JitInt64Kernels::CompilePackedSelection(
        pred, std::span(&seq_l, 1), col0);
    auto k_fl = JitInt64Kernels::CompilePackedSelection(
        pred, std::span(&fl_l, 1), col0);
    ASSERT_TRUE(k_seq);
    ASSERT_TRUE(k_fl);
    const int64_t thresh = 500;
    const JitPackedInput in_seq{seq_buf, 0, nullptr, 0, {}};
    const JitPackedInput in_fl{fl_buf, 0, nullptr, 0, {}};
    std::vector<uint32_t> o_seq(fastlanes::kTileSize),
        o_fl(fastlanes::kTileSize);

    const uint64_t n_seq = k_seq->RunPackedSelection(
        std::span(&in_seq, 1), fastlanes::kTileSize, &thresh, o_seq.data());
    const uint64_t n_fl = k_fl->RunPackedSelection(
        std::span(&in_fl, 1), fastlanes::kTileSize, &thresh, o_fl.data());

    ASSERT_EQ(n_fl, n_seq);
    for (size_t i = 0; i < n_seq; ++i) EXPECT_EQ(o_fl[i], o_seq[i]);
  }

  // Multi-column: 2 FastLanes cols (shared unaligned peel + mismatched
  // `first_row` fallback), mixed 4-col (FastLanes + seq + dict + raw_double),
  // and 5-col FastLanes (>4 cols forces scalar EmitBitUnpackCode path).
  {
    std::array<uint64_t, fastlanes::kTileSize> d10{}, d40{};
    for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
      d10[i] = (i * 13U + 5U) & 1023U;
      d40[i] = ((uint64_t{i} * 97U) + 11U) & ((uint64_t{1} << 40) - 1ULL);
    }
    const auto t10 = pack_fl(d10, 10);
    const auto t40 = pack_fl(d40, 40);
    const LambScalar p2({{kInput, 0}, {kInput, 1}, {kBinary, 0, 1, kLessThan}});
    const JitPackedLayout l2[] = {
        {.bits = 10, .fastlanes = true},
        {.bits = 40, .fastlanes = true},
    };
    const uint8_t m2[] = {0, 1};
    auto k2 = JitInt64Kernels::CompilePackedSelection(p2, l2, m2);
    ASSERT_TRUE(k2);
    for (const auto [f0, f1, n] :
         std::array<std::tuple<uint32_t, uint32_t, uint32_t>, 3>{
             {{3U, 3U, 130U}, {1U, 2U, 130U}, {5U, 13U, 64U}}}) {
      const JitPackedInput cols[] = {
          {t10, f0, nullptr, 1000, {}},
          {t40, f1, nullptr, 0, {}},
      };
      std::vector<uint32_t> out(n);

      const uint64_t got = k2->RunPackedSelection(cols, n, nullptr, out.data());

      std::vector<uint32_t> want;
      for (uint32_t i = 0; i < n; ++i) {
        if (1000 + static_cast<int64_t>(d10[f0 + i]) <
            static_cast<int64_t>(d40[f1 + i])) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(got, want.size());
      for (size_t k = 0; k < want.size(); ++k) EXPECT_EQ(out[k], want[k]);
    }

    // Mixed 4-column SIMD: FastLanes (bw=10) + sequential (bw=5) + dict (bw=3)
    // + raw_double (bw=64).
    const LambScalar p4({{kInput, 0, 0, {}, VT::kInt64},
                         {kInput, 1, 0, {}, VT::kInt64},
                         {kBinary, 0, 1, kAdd, VT::kInt64},
                         {kInput, 2, 0, {}, VT::kInt64},
                         {kBinary, 2, 3, kGreaterThan, VT::kInt64},
                         {kInput, 3, 0, {}, VT::kDouble},
                         {kImm, 0, 0, {}, VT::kDouble},
                         {kBinary, 5, 6, kGreaterThan, VT::kInt64},
                         {kBinary, 4, 7, kAnd, VT::kInt64}},
                        {}, {}, {}, {std::bit_cast<int64_t>(0.5)});
    const JitPackedLayout l4[] = {
        {.bits = 10, .fastlanes = true},
        {.bits = 5, .fastlanes = false},
        {.bits = 3, .dictionary = true},
        {.bits = 64,
         .msb_first = std::endian::native == std::endian::big,
         .raw_double = true},
    };
    const uint8_t m4[] = {0, 1, 2, 3};
    auto k4 = JitInt64Kernels::CompilePackedSelection(p4, l4, m4);
    ASSERT_TRUE(k4);
    constexpr uint32_t kMixN = 96;
    std::vector<uint64_t> seq5(kMixN + 3), dcodes(kMixN + 3);
    std::vector<double> dbls(kMixN + 3);
    std::array<int64_t, 5> dict_vals = {10, 50, 200, 600, 900};
    for (size_t i = 0; i < seq5.size(); ++i) {
      seq5[i] = i % 31U;
      dcodes[i] = i % dict_vals.size();
      dbls[i] = (i % 3U == 0U) ? 0.25 : 1.75;
    }
    const auto p_seq5 = pack_seq_le(seq5, 5);
    const auto p_dcodes = pack_seq_le(dcodes, 3);
    const std::span<const uint8_t> raw_dbl(
        reinterpret_cast<const uint8_t*>(dbls.data()),
        dbls.size() * sizeof(double));
    const std::span<const uint8_t> dict_bytes(
        reinterpret_cast<const uint8_t*>(dict_vals.data()),
        dict_vals.size() * sizeof(int64_t));
    const JitPackedInput mix_in[] = {
        {t10, 3, nullptr, 0, {}},
        {p_seq5, 3, nullptr, 0, {}},
        {p_dcodes, 3, nullptr, 0, dict_bytes},
        {raw_dbl, 3, nullptr, 0, {}},
    };
    std::vector<uint32_t> out4(kMixN);

    const uint64_t got4 =
        k4->RunPackedSelection(mix_in, kMixN, nullptr, out4.data());

    std::vector<uint32_t> want4;
    for (uint32_t i = 0; i < kMixN; ++i) {
      const int64_t sum =
          static_cast<int64_t>(d10[3 + i]) + static_cast<int64_t>(seq5[3 + i]);
      if (sum > dict_vals[dcodes[3 + i]] && dbls[3 + i] > 0.5) {
        want4.push_back(i);
      }
    }
    ASSERT_EQ(got4, want4.size());
    for (size_t k = 0; k < want4.size(); ++k) EXPECT_EQ(out4[k], want4[k]);

    // 5-column FastLanes (>4 columns -> scalar EmitBitUnpackCode path).
    const LambScalar p5({{kInput, 0},
                         {kInput, 1},
                         {kBinary, 0, 1, kAdd},
                         {kInput, 2},
                         {kBinary, 2, 3, kAdd},
                         {kInput, 3},
                         {kBinary, 4, 5, kAdd},
                         {kInput, 4},
                         {kBinary, 6, 7, kGreaterThan}});
    const JitPackedLayout l5[] = {
        {.bits = 1, .fastlanes = true},  {.bits = 8, .fastlanes = true},
        {.bits = 10, .fastlanes = true}, {.bits = 32, .fastlanes = true},
        {.bits = 40, .fastlanes = true},
    };
    const uint8_t m5[] = {0, 1, 2, 3, 4};
    auto k5 = JitInt64Kernels::CompilePackedSelection(p5, l5, m5);
    ASSERT_TRUE(k5);
    std::array<uint64_t, fastlanes::kTileSize> d1{}, d8{}, d32{};
    for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
      d1[i] = i & 1U;
      d8[i] = (i * 5U) & 255U;
      d32[i] = (i * 19U) & 0xFFFFU;
    }
    const auto t1 = pack_fl(d1, 1);
    const auto t8 = pack_fl(d8, 8);
    const auto t32 = pack_fl(d32, 32);
    const JitPackedInput in5[] = {
        {t1, 7, nullptr, 0, {}},  {t8, 7, nullptr, 0, {}},
        {t10, 7, nullptr, 0, {}}, {t32, 7, nullptr, 0, {}},
        {t40, 7, nullptr, 0, {}},
    };
    constexpr uint32_t kN5 = 200;
    std::vector<uint32_t> out5(kN5);

    const uint64_t got5 =
        k5->RunPackedSelection(in5, kN5, nullptr, out5.data());

    std::vector<uint32_t> want5;
    for (uint32_t i = 0; i < kN5; ++i) {
      const uint32_t r = 7U + i;
      const int64_t lhs = static_cast<int64_t>(d1[r] + d8[r] + d10[r] + d32[r]);
      if (lhs > static_cast<int64_t>(d40[r])) want5.push_back(i);
    }
    ASSERT_EQ(got5, want5.size());
    for (size_t k = 0; k < want5.size(); ++k) EXPECT_EQ(out5[k], want5[k]);
  }

  // Runtime modulo-by-zero in SIMD body, SIMD tail, and unaligned fallback all
  // return UINT64_MAX.
  {
    const LambScalar div_pred({{kImm, 0},
                               {kInput, 0},
                               {kBinary, 0, 1, kModulo},
                               {kImm, 1},
                               {kBinary, 2, 3, kGreaterThan}},
                              {}, {}, {}, {100, 0});
    const JitPackedLayout layout{.bits = 10, .fastlanes = true};
    auto kdiv = JitInt64Kernels::CompilePackedSelection(
        div_pred, std::span(&layout, 1), col0);
    ASSERT_TRUE(kdiv);
    for (const uint32_t first : {0U, 3U}) {
      for (const uint32_t zero_lane : {0U, 15U, 34U}) {
        std::array<uint64_t, fastlanes::kTileSize> d{};
        d.fill(5);
        d[first + zero_lane] = 0;
        const auto tile = pack_fl(d, 10);
        const JitPackedInput col{tile, first, nullptr, 0, {}};
        std::array<uint32_t, 36> out{};

        EXPECT_EQ(kdiv->RunPackedSelection(std::span(&col, 1), 36, nullptr,
                                           out.data()),
                  UINT64_MAX)
            << "first=" << first << " zero_lane=" << zero_lane;
      }
    }
  }

  // Tier D disjointness check covers the entire `128 * bits` FastLanes tile
  // even when `count` is small.
  if (forced_non_simd) {
    alignas(4) std::array<uint8_t, fastlanes::TileByteSize(10)> tile{};
    const JitPackedLayout layout{.bits = 10, .fastlanes = true};
    auto k = JitInt64Kernels::CompilePackedSelection(
        pred, std::span(&layout, 1), col0);
    ASSERT_TRUE(k);
    const int64_t thresh = 0;
    const JitPackedInput col{tile, 0, nullptr, 0, {}};
    auto* overlap_out =
        reinterpret_cast<uint32_t*>(tile.data() + tile.size() - 4U);

    EXPECT_EQ(
        k->RunPackedSelection(std::span(&col, 1), 1, &thresh, overlap_out),
        UINT64_MAX);
  }
}

TEST(JitTest, NeriSchneiderSimdDateAndTimeExtractZeroDivisions) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP();
  }
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  using VT = ValueType;

  constexpr size_t kRows = 130;
  std::vector<int64_t> dates(kRows);
  const std::array<int64_t, 12> special_dates = {
      kDateMinDays, -719468, -36524, -1,    0,     1,
      -25508,       -25507,  11016,  19782, 19814, kDateMaxDays,
  };
  for (size_t i = 0; i < kRows; ++i) {
    dates[i] = i < special_dates.size()
                   ? special_dates[i]
                   : (static_cast<int64_t>(i) * 401 - 25000);
  }
  std::array<uint64_t, 3> dnulls{uint64_t{1} << 15U, uint64_t{1} << 3U, 0ULL};

  const std::array<SF, 11> date_parts = {
      SF::kExtractYear,    SF::kExtractMonth,     SF::kExtractDay,
      SF::kExtractQuarter, SF::kExtractDayofyear, SF::kExtractDayofweek,
      SF::kExtractWeekday, SF::kExtractWeek,      SF::kExtractIsoyear,
      SF::kExtractIsoweek, SF::kUnixDate,
  };
  LambScalar date_prog;
  date_prog.code.push_back({kInput, 0, 0, {}, VT::kDate});
  for (SF part : date_parts) {
    date_prog.outputs.push_back(static_cast<uint32_t>(date_prog.code.size()));
    date_prog.code.push_back({kCallBuiltin, 0, 0, {}, VT::kInt64, {}, part, 1});
  }
  date_prog.SyncSlotCounts();
  ASSERT_TRUE(date_prog.Valid());

  IrDumpCapture dump;
  auto dk = JitInt64Kernels::CompileStage(date_prog);
  ASSERT_TRUE(WarmStage(dk));

  const LambScalar::Input din{dates.data(), dnulls.data()};
  std::array<std::vector<int64_t>, 11> douts;
  std::array<std::array<uint64_t, 3>, 11> dout_nulls{};
  std::array<LambScalar::Output, 11> dbindings{};
  for (size_t p = 0; p < date_parts.size(); ++p) {
    douts[p].assign(kRows, -1);
    dbindings[p] = {p == 0 ? &din : nullptr, nullptr, douts[p].data(),
                    dout_nulls[p].data()};
  }

  ASSERT_EQ(dk->RunStage(dbindings, nullptr, kRows), kRows);

  for (size_t p = 0; p < date_parts.size(); ++p) {
    const std::string fn(ScalarFunctionName(date_parts[p]));
    for (size_t r = 0; r < kRows; ++r) {
      const bool is_n = ((dnulls[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      const bool out_n = ((dout_nulls[p][r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      EXPECT_EQ(out_n, is_n) << fn << " row=" << r;
      if (!is_n) {
        auto ast = ExecuteFunction(fn, {Value::DateFromDays(dates[r])});
        ASSERT_TRUE(ast.HasValue()) << fn << " row=" << r;
        EXPECT_EQ(douts[p][r], ast.Value().value.int_value)
            << fn << " row=" << r << " days=" << dates[r];
      }
    }
  }

  // Verify zero sdiv/udiv/srem/urem in the generated DATE EXTRACT IR.
  const bool forced_non_simd = [] {
    const char* t = platform::GetEnv("TINYLAMB_JIT_TIER");
    return t != nullptr && (t[0] == 'd' || t[0] == 'D');
  }();
  const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  ASSERT_FALSE(pres.empty());
  for (const auto& ir : pres) {
    ExpectCommonIrInvariants(ir, "e17_date.pre");
    EXPECT_EQ(ir.find(" sdiv "), std::string::npos);
    EXPECT_EQ(ir.find(" udiv "), std::string::npos);
    EXPECT_EQ(ir.find(" srem "), std::string::npos);
    EXPECT_EQ(ir.find(" urem "), std::string::npos);
    if (!forced_non_simd) {
      EXPECT_NE(ir.find(" x i32>"), std::string::npos);
    }
  }

  // TIME EXTRACT (all 6 clock parts) + DATE_FROM_UNIX_DATE (incl. OOB error).
  std::vector<int64_t> times(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    times[i] = i == 0   ? kTimeMinNanos
               : i == 1 ? kTimeMaxNanos
               : i == 2 ? (12LL * 3600 + 34 * 60 + 56) * 1'000'000'000LL +
                              789'012'345LL
                        : (static_cast<int64_t>(i) * 654'321'987'654LL) %
                              (kTimeMaxNanos + 1);
  }
  const std::array<SF, 6> time_parts = {
      SF::kExtractHour,        SF::kExtractMinute,      SF::kExtractSecond,
      SF::kExtractMillisecond, SF::kExtractMicrosecond, SF::kExtractNanosecond,
  };
  LambScalar time_prog;
  time_prog.code.push_back({kInput, 0, 0, {}, VT::kTime});
  for (SF part : time_parts) {
    time_prog.outputs.push_back(static_cast<uint32_t>(time_prog.code.size()));
    time_prog.code.push_back({kCallBuiltin, 0, 0, {}, VT::kInt64, {}, part, 1});
  }
  time_prog.SyncSlotCounts();
  ASSERT_TRUE(time_prog.Valid());

  IrDumpCapture tdump;
  auto tk = JitInt64Kernels::CompileStage(time_prog);
  ASSERT_TRUE(WarmStage(tk));
  const LambScalar::Input tin{times.data(), dnulls.data()};
  std::array<std::vector<int64_t>, 6> touts;
  std::array<std::array<uint64_t, 3>, 6> tout_nulls{};
  std::array<LambScalar::Output, 6> tbindings{};
  for (size_t p = 0; p < time_parts.size(); ++p) {
    touts[p].assign(kRows, -1);
    tbindings[p] = {p == 0 ? &tin : nullptr, nullptr, touts[p].data(),
                    tout_nulls[p].data()};
  }

  ASSERT_EQ(tk->RunStage(tbindings, nullptr, kRows), kRows);

  for (size_t p = 0; p < time_parts.size(); ++p) {
    const std::string fn(ScalarFunctionName(time_parts[p]));
    for (size_t r = 0; r < kRows; ++r) {
      const bool is_n = ((dnulls[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      const bool out_n = ((tout_nulls[p][r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      EXPECT_EQ(out_n, is_n) << fn << " row=" << r;
      if (!is_n) {
        auto ast = ExecuteFunction(fn, {Value::TimeFromNanos(times[r])});
        ASSERT_TRUE(ast.HasValue()) << fn << " row=" << r;
        EXPECT_EQ(touts[p][r], ast.Value().value.int_value)
            << fn << " row=" << r << " ns=" << times[r];
      }
    }
  }
  const auto tpres = tdump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  ASSERT_FALSE(tpres.empty());
  for (const auto& ir : tpres) {
    ExpectCommonIrInvariants(ir, "e17_time.pre");
    EXPECT_EQ(ir.find(" sdiv "), std::string::npos);
    EXPECT_EQ(ir.find(" udiv "), std::string::npos);
    EXPECT_EQ(ir.find(" srem "), std::string::npos);
    EXPECT_EQ(ir.find(" urem "), std::string::npos);
    if (!forced_non_simd) {
      EXPECT_NE(ir.find(" x i64>"), std::string::npos);
    }
  }

  // OOB TIME fails closed with UINT64_MAX; DATE_FROM_UNIX_DATE checks bounds.
  std::vector<int64_t> bad_times(kRows, 0);
  bad_times[70] = kTimeMaxNanos + 1;
  const LambScalar::Input bad_tin{bad_times.data(), nullptr};
  tbindings[0].inputs = &bad_tin;
  EXPECT_EQ(tk->RunStage(tbindings, nullptr, kRows), UINT64_MAX);

  const LambScalar dfu_prog{
      {{kInput, 0, 0, {}, VT::kInt64},
       {kCallBuiltin, 0, 0, {}, VT::kDate, {}, SF::kDateFromUnixDate, 1}}};
  ASSERT_TRUE(dfu_prog.Valid());
  auto dfuk = JitInt64Kernels::CompileStage(dfu_prog);
  ASSERT_TRUE(WarmStage(dfuk));
  std::vector<int64_t> dfu_out(kRows, 0);
  std::array<uint64_t, 3> dfu_nulls{};
  const LambScalar::Input dfu_in{dates.data(), dnulls.data()};
  const LambScalar::Output dfu_bind[1] = {
      {&dfu_in, nullptr, dfu_out.data(), dfu_nulls.data()}};
  ASSERT_EQ(dfuk->RunStage(dfu_bind, nullptr, kRows), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    if (((dnulls[r >> 6U] >> (r & 63U)) & 1ULL) == 0ULL) {
      EXPECT_EQ(dfu_out[r], dates[r]);
    }
  }
  std::vector<int64_t> oob_days(kRows, 0);
  oob_days[75] = kDateMaxDays + 1;
  const LambScalar::Input oob_in{oob_days.data(), nullptr};
  const LambScalar::Output oob_bind[1] = {
      {&oob_in, nullptr, dfu_out.data(), dfu_nulls.data()}};
  EXPECT_EQ(dfuk->RunStage(oob_bind, nullptr, kRows), UINT64_MAX);
}

TEST(JitTest, E18StringSliceSimdAndAsciiSwarDeopt) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Op = BinaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  constexpr size_t kRows = 130;
  const bool forced_non_simd = [] {
    const char* t = platform::GetEnv("TINYLAMB_JIT_TIER");
    return t != nullptr && (t[0] == 'd' || t[0] == 'D');
  }();

  // Backing storage for >12B strings and embedded-NUL BYTES.
  std::vector<std::string> storage_a(kRows);
  std::vector<std::string> storage_b(kRows);
  const std::vector<std::string> samples_a = {
      "",
      "a",
      "ASIA",
      "asia",
      "Asia",
      "123456789012",
      "123456789013",
      "pref_same_long_alpha_001",
      "pref_same_long_alpha_002",
      "pref_diff_long_beta__001",
      std::string("ab\0c", 4),
      std::string("ab\0d", 4),
      std::string("ab\0c\0\0\0\0\0\0\0\0", 12),
      std::string("pref\0long_bytes_001", 19),
      std::string("pref\0long_bytes_002", 19),
  };
  const std::vector<std::string> samples_b = {
      "",
      "b",
      "ASIA",
      "EUROPE",
      "asia",
      "123456789012",
      "1234567890123",
      "pref_same_long_alpha_001",
      "pref_same_long_alpha_003",
      "pref_same_long_alpha_001",
      std::string("ab\0c", 4),
      std::string("ab\0c", 4),
      std::string("ab\0c\0\0\0\0\0\0\0\0", 12),
      std::string("pref\0long_bytes_001", 19),
      std::string("pref\0long_bytes_001", 19),
  };
  std::vector<StringSlice> slices_a(kRows);
  std::vector<StringSlice> slices_b(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    storage_a[i] = samples_a[i % samples_a.size()];
    storage_b[i] = samples_b[i % samples_b.size()];
    auto to_slice = [](const std::string& s) {
      return s.size() <= StringSlice::kInlineLimit
                 ? StringSlice::MakeInline(s)
                 : StringSlice::MakePointer(s.data(),
                                            static_cast<uint32_t>(s.size()));
    };
    slices_a[i] = to_slice(storage_a[i]);
    slices_b[i] = to_slice(storage_b[i]);
  }
  std::array<uint64_t, 3> nulls_a{uint64_t{1} << 5U, uint64_t{1} << 9U, 0ULL};
  std::array<uint64_t, 3> nulls_b{uint64_t{1} << 5U | uint64_t{1} << 12U, 0ULL,
                                  0ULL};

  auto push_imm_str = [](LambScalar& p, std::string_view sv, VT ty) {
    const uint32_t off = static_cast<uint32_t>(p.imm_words.size());
    const size_t nwords = (sv.size() + 7U) / 8U;
    p.imm_words.resize(p.imm_words.size() + nwords, 0);
    if (!sv.empty()) {
      std::memcpy(p.imm_words.data() + off, sv.data(), sv.size());
    }
    const uint32_t id = static_cast<uint32_t>(p.code.size());
    p.code.push_back({kImm, off, static_cast<uint32_t>(sv.size()), {}, ty});
    return id;
  };

  // 1. <=12B kImm equality + BYTE_LENGTH: pure SIMD, zero
  // TinylambMemcmp/CompareText.
  {
    LambScalar prog;
    prog.code.push_back({kInput, 0, 0, {}, VT::kVarChar});
    const uint32_t lit_asia = push_imm_str(prog, "ASIA", VT::kVarChar);
    const uint32_t lit_12 = push_imm_str(prog, "123456789012", VT::kVarChar);
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back({kBinary, 0, lit_asia, Op::kEquals});
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back({kBinary, 0, lit_12, Op::kNotEquals});
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back({kBinary, 0, lit_asia, Op::kIsNotDistinctFrom});
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back(
        {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kByteLength, 1});
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());

    IrDumpCapture dump;
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(WarmStage(k));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_FALSE(pres.empty());
    for (const auto& ir : pres) {
      ExpectCommonIrInvariants(ir, "e18_inline_eq.pre");
      EXPECT_EQ(ir.find("@TinylambCompareText("), std::string::npos);
      EXPECT_EQ(ir.find("@TinylambMemcmp("), std::string::npos);
      if (!forced_non_simd) {
        EXPECT_NE(ir.find("shufflevector"), std::string::npos);
      }
    }

    const LambScalar::Input in{slices_a.data(), nulls_a.data()};
    std::array<std::vector<int64_t>, 4> outs;
    std::array<std::array<uint64_t, 3>, 4> out_n{};
    std::array<LambScalar::Output, 4> binds{};
    for (size_t o = 0; o < 4; ++o) {
      outs[o].assign(kRows, -1);
      binds[o] = {o == 0 ? &in : nullptr, nullptr, outs[o].data(),
                  out_n[o].data()};
    }
    ASSERT_EQ(k->RunStage(binds, nullptr, kRows), kRows);
    for (size_t r = 0; r < kRows; ++r) {
      const bool n = ((nulls_a[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      EXPECT_EQ(((out_n[0][r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL, n);
      EXPECT_EQ(((out_n[2][r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL, false);
      EXPECT_EQ(outs[2][r], (!n && storage_a[r] == "ASIA") ? 1 : 0);
      if (!n) {
        EXPECT_EQ(outs[0][r], storage_a[r] == "ASIA" ? 1 : 0);
        EXPECT_EQ(outs[1][r], storage_a[r] != "123456789012" ? 1 : 0);
        EXPECT_EQ(outs[3][r], static_cast<int64_t>(storage_a[r].size()));
      }
    }
  }

  // 2. All 8 col-vs-col comparisons on BYTES (incl. embedded NULs & >12B).
  const std::array<Op, 8> all_ops = {
      Op::kEquals,         Op::kNotEquals,         Op::kLessThan,
      Op::kLessThanEquals, Op::kGreaterThan,       Op::kGreaterThanEquals,
      Op::kIsDistinctFrom, Op::kIsNotDistinctFrom,
  };
  for (Op op : all_ops) {
    const LambScalar prog{{{kInput, 0, 0, {}, VT::kBytes},
                           {kInput, 1, 0, {}, VT::kBytes},
                           {kBinary, 0, 1, op}}};
    ASSERT_TRUE(prog.Valid());
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(WarmStage(k));

    const LambScalar::Input ins[2] = {{slices_a.data(), nulls_a.data()},
                                      {slices_b.data(), nulls_b.data()}};
    std::vector<int64_t> out(kRows, -1);
    std::array<uint64_t, 3> out_n{};
    const LambScalar::Output bind[1] = {
        {ins, nullptr, out.data(), out_n.data()}};
    ASSERT_EQ(k->RunStage(bind, nullptr, kRows), kRows);

    for (size_t r = 0; r < kRows; ++r) {
      const bool na = ((nulls_a[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      const bool nb = ((nulls_b[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      const bool got_n = ((out_n[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      if (op == Op::kIsDistinctFrom || op == Op::kIsNotDistinctFrom) {
        EXPECT_FALSE(got_n);
        const bool eq =
            (na && nb) || (!na && !nb && storage_a[r] == storage_b[r]);
        EXPECT_EQ(out[r], (op == Op::kIsNotDistinctFrom ? eq : !eq) ? 1 : 0)
            << "row=" << r;
      } else {
        EXPECT_EQ(got_n, na || nb);
        if (!na && !nb) {
          const int cmp = storage_a[r].compare(storage_b[r]);
          const bool exp = op == Op::kEquals           ? cmp == 0
                           : op == Op::kNotEquals      ? cmp != 0
                           : op == Op::kLessThan       ? cmp < 0
                           : op == Op::kLessThanEquals ? cmp <= 0
                           : op == Op::kGreaterThan    ? cmp > 0
                                                       : cmp >= 0;
          EXPECT_EQ(out[r], exp ? 1 : 0)
              << "op=" << static_cast<int>(op) << " row=" << r;
        }
      }
    }
  }

  // 3. LOWER/UPPER ASCII SWAR SIMD (zero arena alloc on <=12B ASCII) +
  //    transparent Tier C0 deopt on >12B or non-ASCII UTF-8.
  {
    LambScalar prog;
    prog.code.push_back({kInput, 0, 0, {}, VT::kVarChar});
    prog.code.push_back(
        {kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kLower, 1});
    const uint32_t lit_asia = push_imm_str(prog, "asia", VT::kVarChar);
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back({kBinary, 1, lit_asia, Op::kEquals});
    prog.code.push_back(
        {kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1});
    const uint32_t lit_m = push_imm_str(prog, "M", VT::kVarChar);
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back({kBinary, 4, lit_m, Op::kLessThan});
    prog.SyncSlotCounts();
    ASSERT_TRUE(prog.Valid());

    IrDumpCapture dump;
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(WarmStage(k));
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    ASSERT_FALSE(pres.empty());
    for (const auto& ir : pres) {
      ExpectCommonIrInvariants(ir, "e18_ascii_swar.pre");
      if (!forced_non_simd) {
        EXPECT_EQ(ir.find("@TinylambTextResult("), std::string::npos);
        EXPECT_NE(ir.find("simd.deopt"), std::string::npos);
      }
    }

    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1 << 20));
    LambStageArena arena(&grant);

    // 3a. Pure ASCII <=12B batch (128 rows = 2 full 64-row SIMD blocks): runs
    //     entirely in SIMD with 0 arena bytes and 0 deopt!
    constexpr size_t kSimdRows = 128;
    std::vector<StringSlice> ascii_in(kSimdRows);
    const std::array<std::string_view, 5> ascii_pool = {"ASIA", "Asia", "asia",
                                                        "EUROPE", "zz"};
    for (size_t i = 0; i < kSimdRows; ++i) {
      ascii_in[i] = StringSlice::MakeInline(ascii_pool[i % ascii_pool.size()]);
    }
    const LambScalar::Input in_asc{ascii_in.data(), nulls_a.data()};
    std::vector<int64_t> o0(kRows, -1), o1(kRows, -1);
    std::array<uint64_t, 3> n0{}, n1{};
    const LambScalar::Output b_asc[2] = {
        {&in_asc, nullptr, o0.data(), n0.data()},
        {nullptr, nullptr, o1.data(), n1.data()}};
    ASSERT_EQ(k->RunStage(b_asc, nullptr, kSimdRows, nullptr, nullptr, nullptr,
                          &arena),
              kSimdRows);
    if (!forced_non_simd) {
      EXPECT_EQ(grant.UsedBytes(), 0U);
    }
    for (size_t r = 0; r < kSimdRows; ++r) {
      const bool n = ((nulls_a[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      if (!n) {
        const auto sv = ascii_pool[r % ascii_pool.size()];
        EXPECT_EQ(o0[r],
                  (sv == "ASIA" || sv == "Asia" || sv == "asia") ? 1 : 0);
        EXPECT_EQ(o1[r], (sv != "zz") ? 1 : 0);
      }
    }

    // 3b. Non-ASCII UTF-8 ("Éclair" / "é") and >12B trigger transparent deopt
    //     to Tier C0 and match AST ExecuteFunction exactly.
    std::vector<std::string> mixed_str(kRows);
    std::vector<StringSlice> mixed_in(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      if (i == 17) {
        mixed_str[i] =
            "\xC3\x89"
            "clair";  // Éclair (non-ASCII UTF-8)
      } else if (i == 73) {
        mixed_str[i] = "ASIA_LONGER_THAN_12_BYTES";
      } else {
        mixed_str[i] = std::string(ascii_pool[i % ascii_pool.size()]);
      }
      mixed_in[i] = mixed_str[i].size() <= StringSlice::kInlineLimit
                        ? StringSlice::MakeInline(mixed_str[i])
                        : StringSlice::MakePointer(
                              mixed_str[i].data(),
                              static_cast<uint32_t>(mixed_str[i].size()));
    }
    const LambScalar::Input in_mix{mixed_in.data(), nulls_a.data()};
    const LambScalar::Output b_mix[2] = {
        {&in_mix, nullptr, o0.data(), n0.data()},
        {nullptr, nullptr, o1.data(), n1.data()}};
    ASSERT_EQ(
        k->RunStage(b_mix, nullptr, kRows, nullptr, nullptr, nullptr, &arena),
        kRows);
    for (size_t r = 0; r < kRows; ++r) {
      const bool n = ((nulls_a[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
      if (!n) {
        auto lo = ExecuteFunction("LOWER", {Value(std::string(mixed_str[r]))});
        auto up = ExecuteFunction("UPPER", {Value(std::string(mixed_str[r]))});
        ASSERT_TRUE(lo.HasValue() && up.HasValue());
        EXPECT_EQ(o0[r], lo.Value().value.varchar_value == "asia" ? 1 : 0)
            << "row=" << r;
        EXPECT_EQ(o1[r], up.Value().value.varchar_value < "M" ? 1 : 0)
            << "row=" << r;
      }
    }
  }
}

TEST(JitTest, E12NaryConcatNAndNaryGreatestLeastScalarAndSimd) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  constexpr size_t kRows = 130;

  // 1. 4-way INT64 and 4-way DOUBLE GREATEST/LEAST (incl. NULL and NaN) compile
  //    to SIMD and match Tier C0 / AST across all 130 rows.
  std::vector<int64_t> i0(kRows), i1(kRows), i2(kRows), i3(kRows);
  std::vector<double> d0(kRows), d1(kRows), d2(kRows), d3(kRows);
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  for (size_t r = 0; r < kRows; ++r) {
    i0[r] = static_cast<int64_t>(r) * 3 - 100;
    i1[r] = static_cast<int64_t>(kRows - r) * 2 - 80;
    i2[r] = (r % 3 == 0) ? 500 : -500;
    i3[r] = static_cast<int64_t>((r * 37) % 200) - 50;
    d0[r] = static_cast<double>(i0[r]) * 0.5;
    d1[r] = (r == 71) ? qnan : static_cast<double>(i1[r]) * 0.25;
    d2[r] = static_cast<double>(i2[r]) * 0.1;
    d3[r] = static_cast<double>(i3[r]) * 0.75;
  }
  std::array<uint64_t, 3> ni2{uint64_t{1} << 11U, uint64_t{1} << 4U, 0ULL};
  LambScalar mm_prog;
  mm_prog.code = {
      {kInput, 0, 0, {}, VT::kInt64},
      {kInput, 1, 0, {}, VT::kInt64},
      {kInput, 2, 0, {}, VT::kInt64},
      {kInput, 3, 0, {}, VT::kInt64},
      {kInput, 4, 0, {}, VT::kDouble},
      {kInput, 5, 0, {}, VT::kDouble},
      {kInput, 6, 0, {}, VT::kDouble},
      {kInput, 7, 0, {}, VT::kDouble},
      {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kGreatest, 4},
      {kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kLeast, 4},
      {kCallBuiltin, 4, 3, {}, VT::kDouble, {}, SF::kGreatest, 4},
      {kCallBuiltin, 4, 3, {}, VT::kDouble, {}, SF::kLeast, 4},
  };
  mm_prog.extra_operands = {1, 2, 3, 5, 6, 7};
  mm_prog.outputs = {8, 9, 10, 11};
  mm_prog.SyncSlotCounts();
  ASSERT_TRUE(mm_prog.Valid());

  auto mmk = JitInt64Kernels::CompileStage(mm_prog);
  ASSERT_TRUE(WarmStage(mmk));
  const LambScalar::Input mm_ins[8] = {
      {i0.data(), nullptr},    {i1.data(), nullptr}, {i2.data(), ni2.data()},
      {i3.data(), nullptr},    {d0.data(), nullptr}, {d1.data(), nullptr},
      {d2.data(), ni2.data()}, {d3.data(), nullptr},
  };
  std::array<std::vector<int64_t>, 4> mm_outs;
  std::array<std::array<uint64_t, 3>, 4> mm_nulls{};
  std::array<LambScalar::Output, 4> mm_binds{};
  for (size_t o = 0; o < 4; ++o) {
    mm_outs[o].assign(kRows, 0);
    mm_binds[o] = {o == 0 ? mm_ins : nullptr, nullptr, mm_outs[o].data(),
                   mm_nulls[o].data()};
  }
  ASSERT_EQ(mmk->RunStage(mm_binds, nullptr, kRows), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    const bool n = ((ni2[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL;
    for (size_t o = 0; o < 4; ++o) {
      EXPECT_EQ(((mm_nulls[o][r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL, n);
    }
    if (!n) {
      EXPECT_EQ(mm_outs[0][r], std::max({i0[r], i1[r], i2[r], i3[r]}));
      EXPECT_EQ(mm_outs[1][r], std::min({i0[r], i1[r], i2[r], i3[r]}));
      const double g = std::bit_cast<double>(mm_outs[2][r]);
      const double l = std::bit_cast<double>(mm_outs[3][r]);
      if (r == 71) {
        EXPECT_TRUE(std::isnan(g));
        EXPECT_TRUE(std::isnan(l));
      } else {
        EXPECT_EQ(g, std::max({d0[r], d1[r], d2[r], d3[r]}));
        EXPECT_EQ(l, std::min({d0[r], d1[r], d2[r], d3[r]}));
      }
    }
  }

  // 2. Direct 3-way (TinylambConcat3) and 5-way (TinylambConcatN) CONCAT.
  const std::vector<std::string> a_s = {"hi", "longer_prefix_13b", "x"};
  const std::vector<std::string> b_s = {"-", "_", ""};
  const std::vector<std::string> c_s = {"world", "tail_segment_here", "z"};
  std::array<StringSlice, 3> sa{}, sb{}, sc{};
  auto mk = [](const std::string& s) {
    return s.size() <= StringSlice::kInlineLimit
               ? StringSlice::MakeInline(s)
               : StringSlice::MakePointer(s.data(),
                                          static_cast<uint32_t>(s.size()));
  };
  for (size_t r = 0; r < 3; ++r) {
    sa[r] = mk(a_s[r]);
    sb[r] = mk(b_s[r]);
    sc[r] = mk(c_s[r]);
  }
  uint64_t null_b = uint64_t{1} << 2U;
  LambScalar cat_prog;
  cat_prog.code = {
      {kInput, 0, 0, {}, VT::kVarChar},
      {kInput, 1, 0, {}, VT::kVarChar},
      {kInput, 2, 0, {}, VT::kVarChar},
      {kImm, 0, 1, {}, VT::kVarChar},
      {kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kConcat, 3},
      {kCallBuiltin, 0, 2, {}, VT::kVarChar, {}, SF::kConcat, 5},
  };
  int64_t colon_w = 0;
  std::memcpy(&colon_w, ":", 1);
  cat_prog.imm_words = {colon_w};
  cat_prog.extra_operands = {1, 2, 3, 1, 3, 2};
  cat_prog.outputs = {4, 5};
  cat_prog.SyncSlotCounts();
  ASSERT_TRUE(cat_prog.Valid());

  auto ck = JitInt64Kernels::CompileStage(cat_prog);
  ASSERT_TRUE(WarmStage(ck));
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1 << 20));
  LambStageArena arena(&grant);
  const LambScalar::Input cat_ins[3] = {
      {sa.data(), nullptr}, {sb.data(), &null_b}, {sc.data(), nullptr}};
  std::array<int64_t, 3> co0{}, co1{};
  uint64_t cn0 = 0, cn1 = 0;
  const LambScalar::Output cat_binds[2] = {
      {cat_ins, nullptr, co0.data(), &cn0},
      {nullptr, nullptr, co1.data(), &cn1},
  };
  ASSERT_EQ(
      ck->RunStage(cat_binds, nullptr, 3, nullptr, nullptr, nullptr, &arena),
      3U);
  EXPECT_EQ(cn0, null_b);
  EXPECT_EQ(cn1, null_b);
  EXPECT_EQ(std::bit_cast<const StringSlice*>(co0[0])->View(), "hi-world");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(co0[1])->View(),
            "longer_prefix_13b_tail_segment_here");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(co1[0])->View(), "hi:-:world");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(co1[1])->View(),
            "longer_prefix_13b:_:tail_segment_here");
}

TEST(JitTest, PackedSelectionNullBitmapOffsetsAndWordStraddle) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const LambScalar pred = PredicateStage(BinaryOperation::kGreaterThan);
  const int64_t thresh = 50;
  constexpr uint32_t kTotalRows = 256;
  std::vector<uint8_t> seq_codes(kTotalRows);
  for (uint32_t i = 0; i < kTotalRows; ++i) {
    seq_codes[i] = static_cast<uint8_t>((i * 37U + 11U) & 0x7FU);
  }
  const std::array<JitPackedLayout, 2> layouts = {
      JitPackedLayout{.bits = 8},
      JitPackedLayout{.bits = 0},
  };
  const std::array<const char*, 3> tiers = {"a", "b", "d"};

  for (const char* tier : tiers) {
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier);
    for (const JitPackedLayout& layout : layouts) {
      auto kernel = JitInt64Kernels::CompilePackedSelection(
          pred, std::span(&layout, 1), kSinglePackedColumn);
      ASSERT_TRUE(kernel) << "tier=" << tier << " bits=" << int(layout.bits);
      const int64_t base = layout.bits == 0 ? 100 : 0;
      for (const uint32_t null_off : {0U, 1U, 7U, 57U, 61U, 63U, 64U, 65U}) {
        for (const uint32_t count : {1U, 4U, 7U, 8U, 9U, 16U, 64U, 130U}) {
          const size_t nwords = (null_off + count + 63U) / 64U;
          std::vector<uint64_t> null_bm(nwords, 0ULL);
          std::vector<uint32_t> want;
          for (uint32_t i = 0; i < count; ++i) {
            const uint32_t bit = null_off + i;
            const bool is_null = (bit % 5U == 0U) || (bit == 63U) ||
                                 (bit == 64U) || (bit == 127U);
            if (is_null) {
              null_bm[bit >> 6U] |= uint64_t{1} << (bit & 63U);
              continue;
            }
            const int64_t val =
                layout.bits == 0 ? base : static_cast<int64_t>(seq_codes[i]);
            if (val > thresh) want.push_back(i);
          }
          const JitPackedInput col{
              .codes = layout.bits == 0 ? std::span<const uint8_t>{}
                                        : std::span<const uint8_t>(seq_codes),
              .first_row = 0,
              .nulls = null_bm.data(),
              .base = base,
              .null_offset = null_off,
          };
          std::vector<uint32_t> out(count, 0xdeadbeefU);

          const uint64_t got = kernel->RunPackedSelection(
              std::span(&col, 1), count, &thresh, out.data());

          ASSERT_EQ(got, want.size())
              << "tier=" << tier << " bits=" << int(layout.bits)
              << " off=" << null_off << " n=" << count;
          for (size_t k = 0; k < want.size(); ++k) {
            EXPECT_EQ(out[k], want[k]);
          }
        }
      }
    }
  }
}

TEST(JitTest, PackedSelectionNullptrOffsetAndMismatchedFirstRow) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar pred{{{kInput, 0},
                         {kInput, 1},
                         {kBinary, 0, 1, BinaryOperation::kAdd},
                         {kFrameSlot, 0},
                         {kBinary, 2, 3, BinaryOperation::kGreaterThan}}};
  const std::array<JitPackedLayout, 2> layouts = {
      JitPackedLayout{.bits = 8},
      JitPackedLayout{.bits = 8},
  };
  const std::array<uint8_t, 2> col_map = {0, 1};
  constexpr uint32_t kTotal = 256;
  std::vector<uint8_t> c0(kTotal);
  std::vector<uint8_t> c1(kTotal);
  for (uint32_t i = 0; i < kTotal; ++i) {
    c0[i] = static_cast<uint8_t>((i * 19U + 3U) & 0x7FU);
    c1[i] = static_cast<uint8_t>((i * 41U + 7U) & 0x7FU);
  }
  const std::array<uint64_t, 4> null_bm = {
      0x8000000100100004ULL,
      0x0040000200008001ULL,
      0x1000080004000020ULL,
      0x0101010101010101ULL,
  };
  const int64_t thresh = 120;
  struct Case {
    uint32_t f0, f1, n, off0, off1;
    bool has_null0, has_null1;
  };
  const std::array<Case, 5> cases = {{
      {0, 0, 72, 13, 29, false, false},
      {0, 8, 72, 0, 0, false, false},
      {8, 16, 72, 8, 16, true, true},
      {0, 0, 72, 8, 13, true, true},
      {3, 11, 67, 63, 7, true, false},
  }};

  for (const char* tier : {"a", "d"}) {
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier);
    auto kernel =
        JitInt64Kernels::CompilePackedSelection(pred, layouts, col_map);
    ASSERT_TRUE(kernel) << "tier=" << tier;
    for (const Case& tc : cases) {
      std::vector<uint32_t> want;
      for (uint32_t i = 0; i < tc.n; ++i) {
        const bool n0 =
            tc.has_null0 &&
            ((null_bm[(tc.off0 + i) >> 6U] >> ((tc.off0 + i) & 63U)) & 1ULL) !=
                0ULL;
        const bool n1 =
            tc.has_null1 &&
            ((null_bm[(tc.off1 + i) >> 6U] >> ((tc.off1 + i) & 63U)) & 1ULL) !=
                0ULL;
        if (!n0 && !n1 &&
            static_cast<int64_t>(c0[tc.f0 + i]) +
                    static_cast<int64_t>(c1[tc.f1 + i]) >
                thresh) {
          want.push_back(i);
        }
      }
      const std::array<JitPackedInput, 2> ins = {{
          {.codes = c0,
           .first_row = tc.f0,
           .nulls = tc.has_null0 ? null_bm.data() : nullptr,
           .null_offset = tc.off0},
          {.codes = c1,
           .first_row = tc.f1,
           .nulls = tc.has_null1 ? null_bm.data() : nullptr,
           .null_offset = tc.off1},
      }};
      std::vector<uint32_t> out(tc.n, 0xdeadbeefU);

      const uint64_t got =
          kernel->RunPackedSelection(ins, tc.n, &thresh, out.data());

      ASSERT_EQ(got, want.size()) << "tier=" << tier;
      out.resize(want.size());
      EXPECT_EQ(out, want) << "tier=" << tier;
    }
  }
}

TEST(JitTest, PackedSelectionMixedFastLanesAndSequentialHeadPeel) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  const LambScalar pred{{{kInput, 0},
                         {kInput, 1},
                         {kBinary, 0, 1, BinaryOperation::kAdd},
                         {kInput, 2},
                         {kBinary, 2, 3, BinaryOperation::kAdd},
                         {kFrameSlot, 0},
                         {kBinary, 4, 5, BinaryOperation::kGreaterThan}}};
  constexpr uint8_t kFlBits = 10U;
  const std::array<JitPackedLayout, 3> layouts = {{
      {.bits = kFlBits, .fastlanes = true},
      {.bits = 8},
      {.bits = kFlBits, .fastlanes = true},
  }};
  const std::array<uint8_t, 3> col_map = {0, 1, 2};
  std::array<uint64_t, fastlanes::kTileSize> fl0_vals{};
  std::array<uint64_t, fastlanes::kTileSize> fl2_vals{};
  for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
    fl0_vals[i] = (i * 37U + 13U) & ((1U << kFlBits) - 1U);
    fl2_vals[i] = (i * 53U + 7U) & ((1U << kFlBits) - 1U);
  }
  std::vector<uint8_t> fl0(fastlanes::TileByteSize(kFlBits), 0);
  std::vector<uint8_t> fl2(fastlanes::TileByteSize(kFlBits), 0);
  fastlanes::PackTile1024U64(fl0_vals.data(), kFlBits, fl0.data());
  fastlanes::PackTile1024U64(fl2_vals.data(), kFlBits, fl2.data());
  constexpr uint32_t kSeqRows = 2048U;
  std::vector<uint8_t> seq1(kSeqRows);
  for (uint32_t i = 0; i < kSeqRows; ++i) {
    seq1[i] = static_cast<uint8_t>((i * 29U + 5U) & 0xFFU);
  }
  std::array<uint64_t, 16> null_bm{};
  for (size_t i = 0; i < null_bm.size() * 64U; ++i) {
    if (i % 13U == 0U || i == 63U || i == 64U || i == 129U) {
      null_bm[i >> 6U] |= uint64_t{1} << (i & 63U);
    }
  }
  const int64_t thresh = 1100;
  struct Case {
    uint32_t f0, f1, f2, n, o0, o1, o2;
    bool h0, h1, h2;
  };
  const std::array<Case, 8> cases = {{
      {0, 1024, 0, 555, 0, 0, 0, false, false, false},
      {555, 1579, 555, 469, 0, 0, 0, false, false, false},
      {789, 283, 789, 235, 0, 0, 0, false, false, false},
      {3, 1200, 3, 200, 3, 11, 67, true, true, true},
      {5, 100, 5, 128, 61, 0, 5, true, false, true},
      {1, 50, 1, 128, 1, 0, 0, true, false, false},
      {3, 100, 11, 96, 0, 0, 0, false, false, false},
      {3, 100, 3, 96, 5, 0, 0, true, false, false},
  }};

  for (const char* tier : {"a", "d"}) {
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier);
    for (const char* pw : {"256", "512"}) {
      const ScopedEnvVar pw_env("TINYLAMB_JIT_PREFER_VECTOR_WIDTH", pw);
      auto kernel =
          JitInt64Kernels::CompilePackedSelection(pred, layouts, col_map);
      ASSERT_TRUE(kernel) << "tier=" << tier << " pw=" << pw;
      for (const Case& tc : cases) {
        std::vector<uint32_t> want;
        for (uint32_t i = 0; i < tc.n; ++i) {
          const bool n0 =
              tc.h0 && ((null_bm[(tc.o0 + i) >> 6U] >> ((tc.o0 + i) & 63U)) &
                        1ULL) != 0ULL;
          const bool n1 =
              tc.h1 && ((null_bm[(tc.o1 + i) >> 6U] >> ((tc.o1 + i) & 63U)) &
                        1ULL) != 0ULL;
          const bool n2 =
              tc.h2 && ((null_bm[(tc.o2 + i) >> 6U] >> ((tc.o2 + i) & 63U)) &
                        1ULL) != 0ULL;
          if (!n0 && !n1 && !n2 &&
              static_cast<int64_t>(fl0_vals[tc.f0 + i] + seq1[tc.f1 + i] +
                                   fl2_vals[tc.f2 + i]) > thresh) {
            want.push_back(i);
          }
        }
        const std::array<JitPackedInput, 3> ins = {{
            {.codes = fl0,
             .first_row = tc.f0,
             .nulls = tc.h0 ? null_bm.data() : nullptr,
             .null_offset = tc.o0},
            {.codes = seq1,
             .first_row = tc.f1,
             .nulls = tc.h1 ? null_bm.data() : nullptr,
             .null_offset = tc.o1},
            {.codes = fl2,
             .first_row = tc.f2,
             .nulls = tc.h2 ? null_bm.data() : nullptr,
             .null_offset = tc.o2},
        }};
        std::vector<uint32_t> out(tc.n, 0xdeadbeefU);

        const uint64_t got =
            kernel->RunPackedSelection(ins, tc.n, &thresh, out.data());

        ASSERT_EQ(got, want.size())
            << "tier=" << tier << " pw=" << pw << " f0=" << tc.f0
            << " f1=" << tc.f1 << " f2=" << tc.f2;
        out.resize(want.size());
        EXPECT_EQ(out, want) << "tier=" << tier << " pw=" << pw;
      }
    }
  }
}

TEST(JitTest, M12AsyncTierUpPromotionTimingParityAndSingleFlight) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  if (ParallelWorkerCount(2) <= 1) GTEST_SKIP();
  const ScopedEnvVar no_dump("TINYLAMB_JIT_DUMP_DIR", nullptr);
  const ScopeExit drain_before_restore([] { DrainBackgroundTasksForTest(); });
  using enum LambScalar::Kind;
  constexpr size_t kMorsels = 10;
  constexpr size_t kRows = 128;
  constexpr size_t kWords = (kRows + 63U) / 64U;
  auto next_u64 = [](uint64_t& s) noexcept {
    s += 0x9e3779b97f4a7c15ULL;
    uint64_t z = s;
    z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31U);
  };
  auto run_all =
      [&](const JitInt64Kernels* k, const LambScalar& prog, bool with_nulls,
          bool with_sel, const std::vector<int64_t>& xs,
          const std::vector<uint64_t>& nbm, const std::vector<uint32_t>& sel,
          size_t release_at, std::vector<int64_t>* out_vals,
          std::vector<uint64_t>* out_nulls, std::vector<uint64_t>* out_counts) {
        out_vals->assign(kMorsels * kRows, 0);
        out_nulls->assign(kMorsels * kWords, ~0ULL);
        out_counts->assign(kMorsels, 0);
        std::atomic<bool> release{release_at == 0};
        const auto safety =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        const ScopeExit unblock([&] {
          release.store(true, std::memory_order_release);
          DrainBackgroundTasksForTest();
        });
        if (release_at > 0) {
          DrainBackgroundTasksForTest();
          for (size_t b = 0; b < 2; ++b) {
            (void)TrySubmitBackgroundTask([&] {
              while (!release.load(std::memory_order_acquire) &&
                     std::chrono::steady_clock::now() < safety) {
                std::this_thread::yield();
              }
            });
          }
        }
        const LambScalar* progs[] = {&prog};
        for (size_t m = 0; m < kMorsels; ++m) {
          if (release_at > 0 && m == release_at) {
            release.store(true, std::memory_order_release);
            DrainBackgroundTasksForTest();
          }
          const int64_t* mx = xs.data() + m * kRows;
          const uint64_t* mnb =
              with_nulls ? (nbm.data() + m * kWords) : nullptr;
          const uint32_t* msel = with_sel ? (sel.data() + m * kRows) : nullptr;
          int64_t* mo = out_vals->data() + m * kRows;
          uint64_t* mno = out_nulls->data() + m * kWords;
          const LambScalar::Input in{mx, mnb};
          if (k != nullptr) {
            (*out_counts)[m] = k->RunStage(&in, nullptr, msel, kRows, mo, mno);
          } else {
            const LambScalar::Output out_spec{&in, nullptr, mo, mno};
            (*out_counts)[m] =
                RunStageTierC0(progs, nullptr, std::span(&out_spec, 1), msel, 0,
                               kRows, nullptr, nullptr, nullptr, nullptr);
          }
        }
      };
  constexpr std::array<size_t, 5> kCutoffs{0, 1, 2, 4, 8};
  size_t stage_diffs = 0;
  size_t stage_compile_violations = 0;
  size_t stage_compile_missing = 0;
  uint64_t sync_first_compiles = 0;
  uint64_t sync_first_ret = 0;

  {
    const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
    DrainBackgroundTasksForTest();
    const LambScalar sp(
        {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {},
        {}, {}, {9911700});
    auto sk = JitInt64Kernels::CompileStage(sp);
    ASSERT_TRUE(sk);
    const uint64_t c0 = jit_detail::TotalJitCompilesForTest();
    std::vector<int64_t> sx(kRows, 7), so(kRows, 0);
    std::array<uint64_t, kWords> sn{};
    const LambScalar::Input sin{sx.data(), nullptr};
    sync_first_ret =
        sk->RunStage(&sin, nullptr, nullptr, kRows, so.data(), sn.data());
    sync_first_compiles = jit_detail::TotalJitCompilesForTest() - c0;
  }
  for (size_t mode = 0; mode < 3; ++mode) {
    const bool with_nulls = mode >= 1;
    const bool with_sel = mode == 2;
    for (size_t ci = 0; ci < kCutoffs.size(); ++ci) {
      const size_t cutoff = kCutoffs[ci];
      const int64_t imm = 9911710 + static_cast<int64_t>(mode * 16 + ci);
      const LambScalar prog(
          {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {},
          {}, {}, {imm});
      uint64_t seed = 0x12345678ULL ^ (mode * 131U + cutoff * 17U);
      std::vector<int64_t> xs(kMorsels * kRows);
      std::vector<uint64_t> nbm(kMorsels * kWords, 0);
      std::vector<uint32_t> sel(kMorsels * kRows);
      for (size_t i = 0; i < xs.size(); ++i) {
        xs[i] = static_cast<int64_t>(next_u64(seed) % 200001ULL) - 100000;
      }
      for (size_t w = 0; w < nbm.size(); ++w) {
        nbm[w] = next_u64(seed) & next_u64(seed);
      }
      for (size_t m = 0; m < kMorsels; ++m) {
        for (size_t i = 0; i < kRows; ++i) {
          sel[m * kRows + i] = static_cast<uint32_t>(kRows - 1U - i);
        }
      }
      std::vector<int64_t> c0_vals, sync_vals, async_vals;
      std::vector<uint64_t> c0_nulls, sync_nulls, async_nulls;
      std::vector<uint64_t> c0_cnt, sync_cnt, async_cnt;
      run_all(nullptr, prog, with_nulls, with_sel, xs, nbm, sel, 0, &c0_vals,
              &c0_nulls, &c0_cnt);
      {
        const ScopedEnvVar async_env("TINYLAMB_JIT_SYNC",
                                     cutoff == 0 ? "1" : "0");
        DrainBackgroundTasksForTest();
        auto ak = JitInt64Kernels::CompileStage(prog);
        ASSERT_TRUE(ak);
        const uint64_t before = jit_detail::TotalJitCompilesForTest();
        run_all(&*ak, prog, with_nulls, with_sel, xs, nbm, sel, cutoff,
                &async_vals, &async_nulls, &async_cnt);
        DrainBackgroundTasksForTest();
        const uint64_t delta = jit_detail::TotalJitCompilesForTest() - before;
        if (delta > 1U) ++stage_compile_violations;
        if (delta == 0U && cutoff == 0U) ++stage_compile_missing;
      }
      {
        const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
        auto sk = JitInt64Kernels::CompileStage(prog);
        ASSERT_TRUE(sk);
        run_all(&*sk, prog, with_nulls, with_sel, xs, nbm, sel, 0, &sync_vals,
                &sync_nulls, &sync_cnt);
      }
      bool diff = (async_nulls != c0_nulls || async_cnt != c0_cnt ||
                   async_nulls != sync_nulls || async_cnt != sync_cnt);
      for (size_t m = 0; !diff && m < kMorsels; ++m) {
        const uint64_t* nb = async_nulls.data() + m * kWords;
        for (size_t i = 0; i < kRows; ++i) {
          if (((nb[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL) continue;
          const size_t idx = m * kRows + i;
          if (async_vals[idx] != c0_vals[idx] ||
              async_vals[idx] != sync_vals[idx]) {
            diff = true;
            break;
          }
        }
      }
      if (diff) ++stage_diffs;
    }
  }
  std::atomic<size_t> sf_diffs{0};
  uint64_t sf_compiles = 0;
  {
    const ScopedEnvVar async_env("TINYLAMB_JIT_SYNC", "0");
    const LambScalar sf_prog(
        {{kInput, 0}, {kImm, 0}, {kBinary, 0, 1, BinaryOperation::kAdd}}, {},
        {}, {}, {9911779});
    auto sfk = JitInt64Kernels::CompileStage(sf_prog);
    ASSERT_TRUE(sfk);
    DrainBackgroundTasksForTest();
    const uint64_t b0 = jit_detail::TotalJitCompilesForTest();
    const Status st = RunParallelTasks(8, [&](size_t w) {
      std::vector<int64_t> x(kRows), o(kRows, 0);
      std::array<uint64_t, kWords> nf{~0ULL, ~0ULL};
      for (size_t i = 0; i < kRows; ++i)
        x[i] = static_cast<int64_t>(w * 200 + i);
      const LambScalar::Input in{x.data(), nullptr};
      if (sfk->RunStage(&in, nullptr, nullptr, kRows, o.data(), nf.data()) !=
          kRows) {
        sf_diffs.fetch_add(1, std::memory_order_relaxed);
        return;
      }
      for (size_t i = 0; i < kRows; ++i) {
        if (o[i] != x[i] + 9911779) {
          sf_diffs.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
    ASSERT_EQ(st, Status::kSuccess);
    DrainBackgroundTasksForTest();
    sf_compiles = jit_detail::TotalJitCompilesForTest() - b0;
    std::vector<int64_t> x(kRows, 1), o(kRows, 0);
    std::array<uint64_t, kWords> nf{~0ULL, ~0ULL};
    const LambScalar::Input in{x.data(), nullptr};
    if (sfk->RunStage(&in, nullptr, nullptr, kRows, o.data(), nf.data()) !=
        kRows) {
      sf_diffs.fetch_add(1, std::memory_order_relaxed);
    }
  }

  EXPECT_EQ(sync_first_ret, kRows);
  EXPECT_EQ(sync_first_compiles, 1U);
  EXPECT_EQ(stage_diffs, 0U);
  EXPECT_EQ(stage_compile_violations, 0U);
  EXPECT_EQ(stage_compile_missing, 0U);
  EXPECT_EQ(sf_diffs.load(), 0U);
  EXPECT_EQ(sf_compiles, 1U);
}

TEST(JitTest, M12AsyncReduceStagePendingParityAndSingleFlight) {
  if (!JitInt64Kernels::Available() || ParallelWorkerCount(2) <= 1) {
    GTEST_SKIP();
  }
  using Agg = JitStageAggKind;
  const char* prev_dump = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
  const std::string saved_dump = prev_dump != nullptr ? prev_dump : "";
  const std::optional<ScopedEnvVar> clear_dump =
      !saved_dump.empty() ? std::optional<ScopedEnvVar>(
                                std::in_place, "TINYLAMB_JIT_DUMP_DIR", "")
                          : std::nullopt;
  const ScopeExit drain_guard([] { DrainBackgroundTasksForTest(); });
  const std::array<JitGroupAggSpec, 2> specs{{
      {.kind = Agg::kSumDouble, .nullable = false, .lazy_exact_f64 = true},
      {.kind = Agg::kCountStar, .nullable = false},
  }};
  const std::array<StageAggBinding, 2> aggs{{
      {.spec = specs[0], .expr_index = StageAggBinding::kDirectInput},
      {.spec = specs[1], .expr_index = StageAggBinding::kDirectInput},
  }};
  const AggStateLayout layout = AggStateLayout::Build(specs);
  ASSERT_GT(layout.record_bytes, 0U);
  std::vector<int64_t> vals(64, std::bit_cast<int64_t>(1.5));
  const int64_t* dvals[2] = {vals.data(), nullptr};
  const uint64_t* dnulls[2] = {nullptr, nullptr};
  K5bWindowHint hint{};
  std::array<uint64_t, 64> mbits{};
  std::array<uint16_t, 64> magg{};
  ExactF64MissBuf miss{mbits.data(), magg.data(), 64U, 0U};

  uint64_t sync_first_ret = 0;
  uint64_t sync_compiles = 0;
  std::atomic<uint64_t> sync_submits{0};
  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
    ScopedStatementAsyncTierSubmits submits_guard(&sync_submits);
    DrainBackgroundTasksForTest();
    const uint64_t b0 = jit_detail::TotalJitCompilesForTest();
    auto sk = JitInt64Kernels::CompileReduceStage(aggs);
    ASSERT_TRUE(sk);
    std::vector<uint8_t> state(layout.record_bytes, 0);
    ExactF64Sum sum;
    ExactF64Sum* sums[2] = {&sum, nullptr};
    sync_first_ret = sk->RunReduceStage({.direct_vals = dvals,
                                         .direct_nulls = dnulls,
                                         .state_buf = state.data(),
                                         .exact_sums = sums,
                                         .window_hints = &hint,
                                         .miss_buf = &miss,
                                         .count = vals.size()});
    sync_compiles = jit_detail::TotalJitCompilesForTest() - b0;
  }

  uint64_t async_compile_ret = 0;
  uint64_t async_compiles = 0;
  std::atomic<size_t> bad_rets{0};
  std::atomic<size_t> pending_rets{0};
  std::atomic<size_t> completed_rets{0};
  std::atomic<uint64_t> async_submits{0};
  double final_sum = 0.0;
  int64_t final_cnt = 0;
  {
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
    const ScopedEnvVar async_env("TINYLAMB_JIT_SYNC", "0");
    ScopedStatementAsyncTierSubmits submits_guard(&async_submits);
    DrainBackgroundTasksForTest();
    const uint64_t b0 = jit_detail::TotalJitCompilesForTest();
    auto ak = JitInt64Kernels::CompileReduceStage(aggs);
    ASSERT_TRUE(ak);
    async_compile_ret = jit_detail::TotalJitCompilesForTest() - b0;
    const Status st = RunParallelTasks(8, [&](size_t) {
      std::vector<uint8_t> state(layout.record_bytes, 0);
      ExactF64Sum sum;
      ExactF64Sum* sums[2] = {&sum, nullptr};
      K5bWindowHint lh{};
      std::array<uint64_t, 64> lb{};
      std::array<uint16_t, 64> la{};
      ExactF64MissBuf lm{lb.data(), la.data(), 64U, 0U};
      const uint64_t r = ak->RunReduceStage({.direct_vals = dvals,
                                             .direct_nulls = dnulls,
                                             .state_buf = state.data(),
                                             .exact_sums = sums,
                                             .window_hints = &lh,
                                             .miss_buf = &lm,
                                             .count = vals.size()});
      if (r == JitInt64Kernels::kReducePending) {
        pending_rets.fetch_add(1, std::memory_order_relaxed);
      } else if (r == vals.size()) {
        completed_rets.fetch_add(1, std::memory_order_relaxed);
      } else {
        bad_rets.fetch_add(1, std::memory_order_relaxed);
      }
    });
    ASSERT_EQ(st, Status::kSuccess);
    DrainBackgroundTasksForTest();
    async_compiles = jit_detail::TotalJitCompilesForTest() - b0;
    std::vector<uint8_t> state(layout.record_bytes, 0);
    ExactF64Sum sum;
    ExactF64Sum* sums[2] = {&sum, nullptr};
    K5bWindowHint lh{};
    std::array<uint64_t, 64> lb{};
    std::array<uint16_t, 64> la{};
    ExactF64MissBuf lm{lb.data(), la.data(), 64U, 0U};
    ASSERT_EQ(ak->RunReduceStage({.direct_vals = dvals,
                                  .direct_nulls = dnulls,
                                  .state_buf = state.data(),
                                  .exact_sums = sums,
                                  .window_hints = &lh,
                                  .miss_buf = &lm,
                                  .count = vals.size()}),
              vals.size());
    final_sum = sum.Round();
    final_cnt =
        AggStateLayout::LoadI64(state.data(), layout.fields[1].value_offset);
  }

  EXPECT_EQ(sync_first_ret, vals.size());
  EXPECT_EQ(sync_compiles, 1U);
  EXPECT_EQ(sync_submits.load(), 0U);
  EXPECT_EQ(async_compile_ret, 0U);
  EXPECT_GT(pending_rets.load(), 0U);
  EXPECT_EQ(bad_rets.load(), 0U);
  EXPECT_EQ(async_compiles, 1U);
  EXPECT_EQ(async_submits.load(), 1U);
  EXPECT_DOUBLE_EQ(final_sum, 96.0);
  EXPECT_EQ(final_cnt, 64);
}

TEST(JitTest, K15SortStageLayoutValidationCacheAndAllKeyTypesParity) {
  using K = JitSortKeyKind;
  auto sign = [](int32_t v) { return v < 0 ? -1 : (v > 0 ? 1 : 0); };
  const std::vector<JitSortKeySpec> empty_keys;
  const std::vector<JitSortKeySpec> too_many(kMaxSortStageKeys + 1U);
  const std::array<JitSortKeySpec, 1> bad_pfx{
      {{.kind = K::kVarChar, .str_prefix_len = kMaxSortStrPrefixLen + 1U}}};
  const std::array<JitSortKeySpec, 1> zero_width{
      {{.kind = K::kNull, .nullable = false}}};
  const std::array<JitSortKeySpec, 1> bad_kind{{{.kind = static_cast<K>(99)}}};
  const std::array<JitSortKeySpec, 1> nonnull_i64{
      {{.kind = K::kInt64, .nullable = false}}};
  const std::array<JitSortKeySpec, 1> null_i64{
      {{.kind = K::kInt64, .nullable = true}}};

  const bool invalid_ok = !SortKeyLayout::Build(empty_keys).Valid() &&
                          !SortKeyLayout::Build(too_many).Valid() &&
                          !SortKeyLayout::Build(bad_pfx).Valid() &&
                          !SortKeyLayout::Build(zero_width).Valid() &&
                          !SortKeyLayout::Build(bad_kind).Valid();
  const size_t nn_width = SortKeyLayout::Build(nonnull_i64).key_width;
  const size_t nb_width = SortKeyLayout::Build(null_i64).key_width;

  EXPECT_TRUE(invalid_ok);
  EXPECT_EQ(nn_width, 8U);
  EXPECT_EQ(nb_width, 9U);

  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double snan = std::bit_cast<double>(uint64_t{0x7ff0000000000001ULL});
  const double neg_qnan =
      std::bit_cast<double>(uint64_t{0xfff8000000000000ULL});
  const double inf = std::numeric_limits<double>::infinity();
  const std::vector<double> dvals = {
      qnan,
      snan,
      neg_qnan,
      -inf,
      -std::numeric_limits<double>::max(),
      -1.0,
      -std::numeric_limits<double>::denorm_min(),
      -0.0,
      +0.0,
      std::numeric_limits<double>::denorm_min(),
      1.0,
      std::numeric_limits<double>::max(),
      inf,
  };
  const std::vector<int64_t> ivals = {std::numeric_limits<int64_t>::min(),
                                      -100,
                                      -1,
                                      0,
                                      1,
                                      42,
                                      std::numeric_limits<int64_t>::max(),
                                      7,
                                      -7,
                                      9,
                                      0,
                                      1,
                                      2};
  const std::vector<uint64_t> uvals = {
      0, 1, 2, 7, 100, uint64_t{1} << 63U, UINT64_MAX, 3, 4, 5, 6, 8, 9};
  const std::vector<TimestampValue> tsvals = {
      {-100, 0, 0}, {-100, 5, 0}, {0, 0, 0}, {0, 999999999, 0}, {100, 1, 0},
      {100, 2, 0},  {200, 0, 0},  {1, 1, 0}, {-1, 0, 0},        {-1, 99, 0},
      {5, 0, 0},    {5, 1, 0},    {6, 0, 0}};
  const std::vector<IntervalValue> intv = {
      {-1, 0, 0}, {0, -1, 0}, {0, 0, -1}, {0, 0, 0}, {0, 0, 1},
      {0, 1, 0},  {1, 0, 0},  {1, 2, 3},  {1, 2, 4}, {2, 0, 0},
      {3, 0, 0},  {3, 0, 1},  {4, 0, 0}};
  const std::vector<std::string> str_backing = {
      "",
      std::string("a\0", 2),
      "a",
      "ab",
      std::string("a\0\0\0xxxxxxxxx", 13),
      "abcd",
      "abcdefghijkl",
      "abcdefghijklm",
      "abcdefghijklm0001",
      "abcdefghijklm0002",
      "abcdefghijklm00029",
      "z",
      "zz"};
  const std::vector<std::string> bytes_backing = {
      "",
      std::string("\x00\xff", 2),
      std::string("\x7f\x80", 2),
      std::string("\x80\x00", 2),
      std::string("\xff", 1),
      std::string("\xff\x00", 2),
      std::string("\xff\xfe\xfd\xfc\xfb\xfa\xf9\xf8\xf7\xf6\xf5\xf4", 12),
      std::string("\xff\xfe\xfd\xfc\xfb\xfa\xf9\xf8\xf7\xf6\xf5\xf4\x01", 13),
      std::string("\xff\xfe\xfd\xfc\xfb\xfa\xf9\xf8\xf7\xf6\xf5\xf4\x02", 13),
      std::string("raw01", 5),
      std::string("raw02", 5),
      std::string("raw03", 5),
      std::string("\xff\xff", 2)};
  std::vector<StringSlice> slices;
  std::vector<StringSlice> bslices;
  slices.reserve(str_backing.size());
  bslices.reserve(bytes_backing.size());
  for (const auto& s : str_backing) {
    slices.push_back(s.size() <= StringSlice::kInlineLimit
                         ? StringSlice::MakeInline(s)
                         : StringSlice::MakePointer(
                               s.data(), static_cast<uint32_t>(s.size())));
  }
  for (const auto& s : bytes_backing) {
    bslices.push_back(s.size() <= StringSlice::kInlineLimit
                          ? StringSlice::MakeInline(s)
                          : StringSlice::MakePointer(
                                s.data(), static_cast<uint32_t>(s.size())));
  }
  const size_t n = dvals.size();
  const uint64_t bm_a = (uint64_t{1} << 2U) | (uint64_t{1} << 11U);
  const uint64_t bm_b = (uint64_t{1} << 0U) | (uint64_t{1} << 7U);

  std::vector<ValueType> lay_types = {
      ValueType::kInt64,    ValueType::kInt64,    ValueType::kDate,
      ValueType::kTime,     ValueType::kDouble,   ValueType::kTimestamp,
      ValueType::kDatetime, ValueType::kInterval, ValueType::kVarChar,
      ValueType::kBytes,    ValueType::kInt64,    ValueType::kNull};
  std::vector<uint8_t> lay_uns = {0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
  ooc::TupleRowLayout row_layout;
  ASSERT_TRUE(row_layout.Initialize(lay_types, lay_uns));
  std::vector<uint8_t> row_buf(n * row_layout.RowWidth(), 0);
  std::vector<const uint8_t*> row_ptrs(n, nullptr);
  for (size_t i = 0; i < n; ++i) {
    uint8_t* r = row_buf.data() + i * row_layout.RowWidth();
    row_ptrs[i] = r;
    const bool na = ((bm_a >> i) & 1ULL) != 0ULL;
    const bool nb = ((bm_b >> i) & 1ULL) != 0ULL;
    if (na) ooc::TupleRowLayout::SetNullBit(r, 0);
    std::memcpy(r + row_layout.OffsetAt(0), &ivals[i], 8);
    std::memcpy(r + row_layout.OffsetAt(1), &uvals[i], 8);
    std::memcpy(r + row_layout.OffsetAt(2), &ivals[i], 8);
    std::memcpy(r + row_layout.OffsetAt(3), &ivals[i], 8);
    if (nb) ooc::TupleRowLayout::SetNullBit(r, 4);
    std::memcpy(r + row_layout.OffsetAt(4), &dvals[i], 8);
    std::memcpy(r + row_layout.OffsetAt(5), &tsvals[i], sizeof(TimestampValue));
    if (nb) ooc::TupleRowLayout::SetNullBit(r, 6);
    std::memcpy(r + row_layout.OffsetAt(6), &tsvals[i], sizeof(TimestampValue));
    std::memcpy(r + row_layout.OffsetAt(7), &intv[i], sizeof(IntervalValue));
    if (na) ooc::TupleRowLayout::SetNullBit(r, 8);
    std::memcpy(r + row_layout.OffsetAt(8), &slices[i], sizeof(StringSlice));
    if (nb) ooc::TupleRowLayout::SetNullBit(r, 9);
    std::memcpy(r + row_layout.OffsetAt(9), &bslices[i], sizeof(StringSlice));
    std::memcpy(r + row_layout.OffsetAt(10), &ivals[i], 8);
    ooc::TupleRowLayout::SetNullBit(r, 11);
  }
  const std::array<const void*, 12> col_vals{
      ivals.data(),  uvals.data(),   ivals.data(),  ivals.data(),
      dvals.data(),  tsvals.data(),  tsvals.data(), intv.data(),
      slices.data(), bslices.data(), ivals.data(),  nullptr};
  const std::array<const uint64_t*, 12> col_nulls{
      &bm_a, nullptr, nullptr, nullptr, &bm_b,   nullptr,
      &bm_b, nullptr, &bm_a,   &bm_b,   nullptr, nullptr};
  const std::array<const char*, 3> tiers{"a", "b", "d"};

  for (bool asc : {true, false}) {
    for (bool nf : {true, false}) {
      for (uint8_t pfx : {uint8_t{0}, uint8_t{8}, uint8_t{12}, uint8_t{16}}) {
        std::array<JitSortKeySpec, 12> specs{{
            {K::kInt64, asc, nf, true, 0, 0,
             static_cast<uint32_t>(row_layout.OffsetAt(0))},
            {K::kUint64, !asc, nf, true, 0, 1,
             static_cast<uint32_t>(row_layout.OffsetAt(1))},
            {K::kDate, asc, !nf, true, 0, 2,
             static_cast<uint32_t>(row_layout.OffsetAt(2))},
            {K::kTime, !asc, !nf, true, 0, 3,
             static_cast<uint32_t>(row_layout.OffsetAt(3))},
            {K::kDouble, asc, nf, true, 0, 4,
             static_cast<uint32_t>(row_layout.OffsetAt(4))},
            {K::kTimestamp, asc, nf, true, 0, 5,
             static_cast<uint32_t>(row_layout.OffsetAt(5))},
            {K::kDatetime, !asc, !nf, true, 0, 6,
             static_cast<uint32_t>(row_layout.OffsetAt(6))},
            {K::kInterval, !asc, nf, true, 0, 7,
             static_cast<uint32_t>(row_layout.OffsetAt(7))},
            {K::kVarChar, asc, nf, true, pfx, 8,
             static_cast<uint32_t>(row_layout.OffsetAt(8))},
            {K::kBytes, !asc, nf, true, pfx, 9,
             static_cast<uint32_t>(row_layout.OffsetAt(9))},
            {K::kDec64, asc, nf, true, 0, 10,
             static_cast<uint32_t>(row_layout.OffsetAt(10))},
            {K::kNull, asc, nf, true, 0, 11,
             static_cast<uint32_t>(row_layout.OffsetAt(11))},
        }};
        const SortKeyLayout layout = SortKeyLayout::Build(specs);
        ASSERT_TRUE(layout.Valid());

        std::vector<uint8_t> c0_col(n * layout.key_width, 0xbb);
        std::vector<uint8_t> c0_row(n * layout.key_width, 0xcc);
        std::vector<uint8_t> c0_diff(layout.key_width, 0xff);
        std::vector<uint8_t> c0_rdiff(layout.key_width, 0xff);
        uint8_t c0_tb_col = 0, c0_tb_row = 0;
        ASSERT_TRUE(EncodeSortKeysColumnsTierC0(
            specs, {.col_vals = col_vals.data(),
                    .col_nulls = col_nulls.data(),
                    .count = n,
                    .out_keys = c0_col.data(),
                    .out_diff_mask = c0_diff.data(),
                    .out_needs_tiebreak = &c0_tb_col}));
        ASSERT_TRUE(EncodeSortKeysRowsTierC0(
            specs, {.row_ptrs = row_ptrs.data(),
                    .count = n,
                    .out_keys = c0_row.data(),
                    .out_diff_mask = c0_rdiff.data(),
                    .out_needs_tiebreak = &c0_tb_row}));
        EXPECT_EQ(c0_row, c0_col);
        EXPECT_EQ(c0_rdiff, c0_diff);
        EXPECT_EQ(c0_tb_col, 1U);
        EXPECT_EQ(c0_tb_row, 1U);

        if (!JitInt64Kernels::Available()) continue;
        for (const char* t : tiers) {
          if (pfx != 12 && std::string_view(t) == "b") continue;
          const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", t);
          auto kernel = JitInt64Kernels::CompileSortStage(specs);
          ASSERT_TRUE(kernel) << t;
          EXPECT_EQ(kernel->SortLayout(), layout);
          std::vector<uint8_t> j_col(n * layout.key_width, 0xdd);
          std::vector<uint8_t> j_row(n * layout.key_width, 0xee);
          std::vector<uint8_t> j_diff(layout.key_width, 0xff);
          std::vector<uint8_t> j_rdiff(layout.key_width, 0xff);
          uint8_t j_tb_col = 0, j_tb_row = 0;
          ASSERT_TRUE(
              kernel->EncodeSortKeysColumns({.col_vals = col_vals.data(),
                                             .col_nulls = col_nulls.data(),
                                             .count = n,
                                             .out_keys = j_col.data(),
                                             .out_diff_mask = j_diff.data(),
                                             .out_needs_tiebreak = &j_tb_col}));
          ASSERT_TRUE(
              kernel->EncodeSortKeysRows({.row_ptrs = row_ptrs.data(),
                                          .count = n,
                                          .out_keys = j_row.data(),
                                          .out_diff_mask = j_rdiff.data(),
                                          .out_needs_tiebreak = &j_tb_row}));
          EXPECT_EQ(j_col, c0_col) << t;
          EXPECT_EQ(j_row, c0_col) << t;
          EXPECT_EQ(j_diff, c0_diff) << t;
          EXPECT_EQ(j_rdiff, c0_diff) << t;
          EXPECT_EQ(j_tb_col, 1U) << t;
          EXPECT_EQ(j_tb_row, 1U) << t;
          for (size_t a = 0; a < n; ++a) {
            for (size_t b = 0; b < n; ++b) {
              const int32_t ref =
                  CompareSortRowsTierC0(specs, row_ptrs[a], row_ptrs[b]);
              const int32_t got =
                  kernel->CompareSortRows(row_ptrs[a], row_ptrs[b]);
              ASSERT_EQ(sign(got), sign(ref)) << t << " a=" << a << " b=" << b;
            }
          }
        }
      }
    }
  }
}

TEST(JitTest, K15SortStageFenceSelectionConstDiffMaskAndStringTiebreak) {
  using K = JitSortKeyKind;
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  // 1. Single-key nullable DOUBLE ordering (NaN == NaN < -Inf < -0 == +0 <
  // +Inf)
  //    plus non-nullable INT64 diff_mask (upper bytes constant == 0).
  const std::array<JitSortKeySpec, 1> d_spec{
      {{.kind = K::kDouble, .ascending = true, .nullable = false}}};
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double snan = std::bit_cast<double>(uint64_t{0x7ff0000000000001ULL});
  const double inf = std::numeric_limits<double>::infinity();
  EXPECT_EQ(DoubleToSortableU64(qnan), DoubleToSortableU64(snan));
  EXPECT_LT(DoubleToSortableU64(qnan), DoubleToSortableU64(-inf));
  EXPECT_EQ(DoubleToSortableU64(-0.0), DoubleToSortableU64(+0.0));
  EXPECT_LT(DoubleToSortableU64(-0.0), DoubleToSortableU64(inf));
  auto dk = JitInt64Kernels::CompileSortStage(d_spec);
  ASSERT_TRUE(dk);
  const std::array<double, 4> ds{qnan, -inf, -0.0, +0.0};
  const void* dptrs[] = {ds.data()};
  std::vector<uint8_t> dout(4 * 8, 0);
  ASSERT_TRUE(dk->EncodeSortKeysColumns(
      {.col_vals = dptrs, .count = 4, .out_keys = dout.data()}));

  const std::array<JitSortKeySpec, 2> i_spec{
      {{.kind = K::kInt64, .ascending = true, .nullable = false},
       {.kind = K::kInt64,
        .ascending = false,
        .nulls_first = true,
        .nullable = true}}};
  EXPECT_FALSE(JitInt64Kernels::LookupSortStage(i_spec).has_value());
  const uint64_t sort_c0 = jit_detail::TotalJitCompilesForTest();
  auto ik = JitInt64Kernels::CompileSortStage(i_spec);
  ASSERT_TRUE(ik);
  EXPECT_FALSE(ik->WasCacheHit());
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), sort_c0);
  auto ik_hit = JitInt64Kernels::LookupSortStage(i_spec);
  ASSERT_TRUE(ik_hit);
  EXPECT_TRUE(ik_hit->WasCacheHit());
  const SortKeyLayout ilay = ik->SortLayout();
  ASSERT_EQ(ilay.key_width, 17U);

  const std::array<int64_t, 5> c0{10, 10, 10, 20, 5};
  const std::array<int64_t, 1> c1_const{42};
  const std::array<uint32_t, 6> sel{0, 1, kNullRowIndex, 3, 4, 2};
  const void* iptrs[] = {c0.data(), c1_const.data()};
  std::vector<uint8_t> iout(6 * ilay.key_width, 0);
  std::vector<uint8_t> c0_iout(6 * ilay.key_width, 0);
  std::vector<uint8_t> idiff(ilay.key_width, 0xff);
  ASSERT_TRUE(
      EncodeSortKeysColumnsTierC0(i_spec, {.col_vals = iptrs,
                                           .selection = sel.data(),
                                           .const_mask = 2U,
                                           .const_null_mask = 0U,
                                           .count = sel.size(),
                                           .out_keys = c0_iout.data()}));
  ASSERT_TRUE(ik->EncodeSortKeysColumns({.col_vals = iptrs,
                                         .selection = sel.data(),
                                         .const_mask = 2U,
                                         .const_null_mask = 0U,
                                         .count = sel.size(),
                                         .out_keys = iout.data(),
                                         .out_diff_mask = idiff.data()}));
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest() - sort_c0, 1U);
  EXPECT_EQ(iout, c0_iout);
  // Non-null values {5, 10, 20} have sign-flipped MSB 0x80, while sel[2] ==
  // kNullRowIndex zero-fills payload to 0x00, so byte 0 differs by 0x80.
  EXPECT_EQ(idiff[0], 0x80U);
  for (size_t b = 1; b < 7; ++b) EXPECT_EQ(idiff[b], 0U) << b;
  EXPECT_NE(idiff[7], 0U);
  // Dense non-null selection has all 7 upper bytes identical (diff == 0), and
  // constant-null column 1 matches Tier C0 (with null col_vals[1] allowed).
  const std::array<uint32_t, 4> sel_nn{0, 1, 3, 4};
  std::vector<uint8_t> iout_nn(sel_nn.size() * ilay.key_width, 0);
  std::vector<uint8_t> c0_nn(sel_nn.size() * ilay.key_width, 0);
  std::vector<uint8_t> idiff_nn(ilay.key_width, 0xff);
  const void* iptrs_cn[] = {c0.data(), nullptr};
  ASSERT_TRUE(EncodeSortKeysColumnsTierC0(i_spec, {.col_vals = iptrs_cn,
                                                   .selection = sel_nn.data(),
                                                   .const_mask = 2U,
                                                   .const_null_mask = 2U,
                                                   .count = sel_nn.size(),
                                                   .out_keys = c0_nn.data()}));
  ASSERT_TRUE(ik->EncodeSortKeysColumns({.col_vals = iptrs_cn,
                                         .selection = sel_nn.data(),
                                         .const_mask = 2U,
                                         .const_null_mask = 2U,
                                         .count = sel_nn.size(),
                                         .out_keys = iout_nn.data(),
                                         .out_diff_mask = idiff_nn.data()}));
  EXPECT_EQ(iout_nn, c0_nn);
  for (size_t b = 0; b < 7; ++b) EXPECT_EQ(idiff_nn[b], 0U) << b;
  EXPECT_NE(idiff_nn[7], 0U);
  // count == 0 and count == 1 produce all-zero diff_mask.
  uint8_t dummy_tb = 9;
  ASSERT_TRUE(ik->EncodeSortKeysColumns({.count = 0,
                                         .out_diff_mask = idiff.data(),
                                         .out_needs_tiebreak = &dummy_tb}));
  EXPECT_EQ(dummy_tb, 0U);
  EXPECT_TRUE(std::ranges::all_of(idiff, [](uint8_t b) { return b == 0; }));
  std::ranges::fill(idiff, uint8_t{0xff});
  std::vector<uint8_t> one_out(ilay.key_width, 0);
  ASSERT_TRUE(ik->EncodeSortKeysColumns({.col_vals = iptrs_cn,
                                         .const_mask = 2U,
                                         .const_null_mask = 2U,
                                         .count = 1,
                                         .out_keys = one_out.data(),
                                         .out_diff_mask = idiff.data()}));
  EXPECT_TRUE(std::ranges::all_of(idiff, [](uint8_t b) { return b == 0; }));

  // 2. Fence filtering: strict (<) vs non-strict (<=), with and without
  // out_keys,
  //    plus variable-length rejected-row tiebreak isolation and conservative
  //    <=.
  const std::array<uint8_t, 17> fence = [&] {
    std::array<uint8_t, 17> f{};
    std::memcpy(f.data(), c0_iout.data(), 17);  // row 0: (10, 42)
    return f;
  }();
  for (bool allow_eq : {false, true}) {
    for (bool write_keys : {false, true}) {
      std::vector<uint32_t> jr(6, 99), cr(6, 99);
      std::vector<uint8_t> jk(6 * 17, 0), ck(6 * 17, 0);
      const size_t cn = FilterTopNFenceColumnsTierC0(
          i_spec, {.col_vals = iptrs,
                   .selection = sel.data(),
                   .const_mask = 2U,
                   .count = 6,
                   .fence_key = fence.data(),
                   .allow_equal_skip = allow_eq,
                   .out_rows = cr.data(),
                   .out_keys = write_keys ? ck.data() : nullptr});
      const size_t jn = ik->FilterTopNFenceColumns(
          {.col_vals = iptrs,
           .selection = sel.data(),
           .const_mask = 2U,
           .count = 6,
           .fence_key = fence.data(),
           .allow_equal_skip = allow_eq,
           .out_rows = jr.data(),
           .out_keys = write_keys ? jk.data() : nullptr});
      ASSERT_EQ(jn, cn);
      cr.resize(cn);
      jr.resize(jn);
      EXPECT_EQ(jr, cr);
      if (write_keys) {
        ck.resize(cn * 17);
        jk.resize(jn * 17);
        EXPECT_EQ(jk, ck);
      }
    }
  }

  // 3. String tiebreak & fence isolation: rejected row has len > 4, surviving
  //    rows fit cleanly -> out_needs_tiebreak == 0.
  const std::array<JitSortKeySpec, 2> s_spec{{{.kind = K::kInt64,
                                               .ascending = true,
                                               .nullable = false,
                                               .row_byte_offset = 0},
                                              {.kind = K::kVarChar,
                                               .ascending = true,
                                               .nullable = false,
                                               .str_prefix_len = 4,
                                               .row_byte_offset = 8}}};
  auto sk = JitInt64Kernels::CompileSortStage(s_spec);
  ASSERT_TRUE(sk);
  const std::string long_str = "zzzz_very_long_string_22";
  const std::array<int64_t, 3> keys0{1, 1, 99};
  const std::array<StringSlice, 3> strs{
      StringSlice::MakeInline("ab"), StringSlice::MakeInline("ab"),
      StringSlice::MakePointer(long_str.data(),
                               static_cast<uint32_t>(long_str.size()))};
  const void* sptrs[] = {keys0.data(), strs.data()};
  std::vector<uint8_t> sfence(12, 0);
  ASSERT_TRUE(EncodeSortKeysColumnsTierC0(
      s_spec, {.col_vals = sptrs, .count = 1, .out_keys = sfence.data()}));
  std::vector<uint32_t> srows(3, 99);
  uint8_t stb = 1;
  // allow_equal_skip=true must be ignored because has_variable_len is true.
  const size_t sn = sk->FilterTopNFenceColumns({.col_vals = sptrs,
                                                .count = 3,
                                                .fence_key = sfence.data(),
                                                .allow_equal_skip = true,
                                                .out_rows = srows.data(),
                                                .out_needs_tiebreak = &stb});
  EXPECT_EQ(sn, 2U);
  EXPECT_EQ(srows[0], 0U);
  EXPECT_EQ(srows[1], 1U);
  EXPECT_EQ(stb, 0U);

  // Rejected row with embedded NUL keeps stb == 0; surviving row strictly less
  // on key 0 with embedded NUL in key 1 still sets stb == 1 when out_keys == 0.
  const std::string z_nul("z\0", 2);
  const std::string a_nul("a\0", 2);
  const std::array<int64_t, 2> nkeys{0, 99};
  const std::array<StringSlice, 2> nstrs_rej{StringSlice::MakeInline("ab"),
                                             StringSlice::MakeInline(z_nul)};
  const std::array<StringSlice, 2> nstrs_acc{StringSlice::MakeInline(a_nul),
                                             StringSlice::MakeInline("zz")};
  const void* nptrs_rej[] = {nkeys.data(), nstrs_rej.data()};
  const void* nptrs_acc[] = {nkeys.data(), nstrs_acc.data()};
  uint8_t ntb_rej = 1;
  uint8_t ntb_acc = 0;
  std::vector<uint32_t> nrows(2, 99);
  EXPECT_EQ(sk->FilterTopNFenceColumns({.col_vals = nptrs_rej,
                                        .count = 2,
                                        .fence_key = sfence.data(),
                                        .out_rows = nrows.data(),
                                        .out_needs_tiebreak = &ntb_rej}),
            1U);
  EXPECT_EQ(ntb_rej, 0U);
  EXPECT_EQ(sk->FilterTopNFenceColumns({.col_vals = nptrs_acc,
                                        .count = 2,
                                        .fence_key = sfence.data(),
                                        .out_rows = nrows.data(),
                                        .out_needs_tiebreak = &ntb_acc}),
            1U);
  EXPECT_EQ(ntb_acc, 1U);

  // Full CompareSortRows with "a" (len 1) vs "a\0\0\0xxxxxxxxx" (len 13).
  const std::array<JitSortKeySpec, 1> cmp_spec{{{.kind = K::kVarChar,
                                                 .ascending = true,
                                                 .nullable = false,
                                                 .row_byte_offset = 0}}};
  auto ck = JitInt64Kernels::CompileSortStage(cmp_spec);
  ASSERT_TRUE(ck);
  const std::string nul_long("a\0\0\0xxxxxxxxx", 13);
  const std::string nul_short("a\0", 2);
  const std::array<StringSlice, 4> cs{
      StringSlice::MakeInline(""), StringSlice::MakeInline("a"),
      StringSlice::MakeInline(nul_short),
      StringSlice::MakePointer(nul_long.data(),
                               static_cast<uint32_t>(nul_long.size()))};
  for (size_t a = 0; a < cs.size(); ++a) {
    for (size_t b = 0; b < cs.size(); ++b) {
      const auto* pa = reinterpret_cast<const uint8_t*>(&cs[a]);
      const auto* pb = reinterpret_cast<const uint8_t*>(&cs[b]);
      const int32_t exp = a < b ? -1 : (a > b ? 1 : 0);
      EXPECT_EQ(ck->CompareSortRows(pa, pb), exp) << a << "," << b;
    }
  }
  // Null row_ptrs[i] fails cleanly.
  const std::array<const uint8_t*, 2> bad_rows{
      reinterpret_cast<const uint8_t*>(&cs[0]), nullptr};
  std::vector<uint8_t> tmp(24, 0);
  EXPECT_FALSE(ck->EncodeSortKeysRows(
      {.row_ptrs = bad_rows.data(), .count = 2, .out_keys = tmp.data()}));
}

TEST(JitTest, M12AsyncReduceStageBoundedSubmitRetriesLatchAndResetOnReclaim) {
  if (!JitInt64Kernels::Available() || ParallelWorkerCount(2) <= 1) {
    GTEST_SKIP();
  }
  using Agg = JitStageAggKind;
  const char* prev_dump = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
  const std::string saved_dump = prev_dump != nullptr ? prev_dump : "";
  const std::optional<ScopedEnvVar> clear_dump =
      !saved_dump.empty() ? std::optional<ScopedEnvVar>(
                                std::in_place, "TINYLAMB_JIT_DUMP_DIR", "")
                          : std::nullopt;
  const ScopedEnvVar async_env("TINYLAMB_JIT_SYNC", "0");
  const ScopeExit drain_guard([] { DrainBackgroundTasksForTest(); });
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const std::array<JitGroupAggSpec, 2> specs{{
      {.kind = Agg::kSumDouble, .nullable = false, .lazy_exact_f64 = true},
      {.kind = Agg::kCountStar, .nullable = false},
  }};
  const std::array<StageAggBinding, 2> aggs{{
      {.spec = specs[0], .expr_index = StageAggBinding::kDirectInput},
      {.spec = specs[1], .expr_index = StageAggBinding::kDirectInput},
  }};
  const AggStateLayout layout = AggStateLayout::Build(specs);
  ASSERT_GT(layout.record_bytes, 0U);
  std::vector<int64_t> vals(64, std::bit_cast<int64_t>(1.5));
  const int64_t* dvals[2] = {vals.data(), nullptr};
  const uint64_t* dnulls[2] = {nullptr, nullptr};
  auto run_once = [&](const JitInt64Kernels& kernel, ExactF64Sum* out_sum,
                      int64_t* out_cnt) -> uint64_t {
    std::vector<uint8_t> state(layout.record_bytes, 0);
    ExactF64Sum sum;
    ExactF64Sum* sums[2] = {&sum, nullptr};
    K5bWindowHint hint{};
    std::array<uint64_t, 64> mbits{};
    std::array<uint16_t, 64> magg{};
    ExactF64MissBuf miss{mbits.data(), magg.data(), 64U, 0U};
    const uint64_t ret = kernel.RunReduceStage({.direct_vals = dvals,
                                                .direct_nulls = dnulls,
                                                .state_buf = state.data(),
                                                .exact_sums = sums,
                                                .window_hints = &hint,
                                                .miss_buf = &miss,
                                                .count = vals.size()});
    if (out_sum != nullptr) *out_sum = sum;
    if (out_cnt != nullptr) {
      *out_cnt =
          AggStateLayout::LoadI64(state.data(), layout.fields[1].value_offset);
    }
    return ret;
  };
  auto ak = JitInt64Kernels::CompileReduceStage(aggs);
  ASSERT_TRUE(ak);
  const uint64_t b0 = jit_detail::TotalJitCompilesForTest();
  std::atomic<uint64_t> submits{0};
  std::array<uint64_t, 5> reject_rets{};
  uint64_t ret_after_reject_same_epoch = 0;
  uint64_t compiles_while_latched = 0;

  {
    const ScopedRejectBackgroundTasksForTest reject;
    ScopedStatementAsyncTierSubmits submits_guard(&submits);
    for (size_t i = 0; i < reject_rets.size(); ++i) {
      reject_rets[i] = run_once(*ak, nullptr, nullptr);
    }
  }
  {
    ScopedStatementAsyncTierSubmits submits_guard(&submits);
    ret_after_reject_same_epoch = run_once(*ak, nullptr, nullptr);
  }
  compiles_while_latched = jit_detail::TotalJitCompilesForTest() - b0;

  EXPECT_EQ(reject_rets[0], JitInt64Kernels::kReducePending);
  EXPECT_EQ(reject_rets[1], JitInt64Kernels::kReducePending);
  EXPECT_EQ(reject_rets[2], JitInt64Kernels::kReducePending);
  EXPECT_EQ(reject_rets[3], UINT64_MAX);
  EXPECT_EQ(reject_rets[4], UINT64_MAX);
  EXPECT_EQ(ret_after_reject_same_epoch, UINT64_MAX);
  EXPECT_EQ(submits.load(), 0U);
  EXPECT_EQ(compiles_while_latched, 0U);

  const LambScalar dummy(
      {{LambScalar::Kind::kInput, 0},
       {LambScalar::Kind::kImm, 0, 0},
       {LambScalar::Kind::kBinary, 0, 1, BinaryOperation::kAdd}},
      {}, {}, {}, {1});
  auto dummy_k = JitInt64Kernels::CompileStage(dummy);
  ASSERT_TRUE(dummy_k);
  ASSERT_TRUE(WarmStage(dummy_k));
  const size_t freed = jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  ASSERT_GT(freed, 0U);
  uint64_t ret_after_reclaim = 0;
  {
    ScopedStatementAsyncTierSubmits submits_guard(&submits);
    ret_after_reclaim = run_once(*ak, nullptr, nullptr);
  }
  DrainBackgroundTasksForTest();
  ExactF64Sum final_sum;
  int64_t final_cnt = 0;
  const uint64_t ret_ready = run_once(*ak, &final_sum, &final_cnt);

  EXPECT_EQ(ret_after_reclaim, JitInt64Kernels::kReducePending);
  EXPECT_EQ(submits.load(), 1U);
  EXPECT_EQ(ret_ready, vals.size());
  EXPECT_DOUBLE_EQ(final_sum.Round(), 96.0);
  EXPECT_EQ(final_cnt, 64);
}

TEST(JitTest, DI11PackedSimdWideningNullHoistAndSimdInSet) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");

  auto make_conj_lt_zero = [](size_t ncols) {
    LambScalar prog;
    prog.code.push_back({kImm, 0, 0});
    prog.imm_words.push_back(100);
    uint32_t prev = 0;
    for (size_t c = 0; c < ncols; ++c) {
      prog.code.push_back({kInput, static_cast<uint32_t>(c), 0});
      const auto lhs = static_cast<uint32_t>(prog.code.size() - 1U);
      prog.code.push_back({kBinary, lhs, 0, BO::kLessThan});
      const auto cmp = static_cast<uint32_t>(prog.code.size() - 1U);
      if (c > 0) {
        prog.code.push_back({kBinary, prev, cmp, BO::kAnd});
        prev = static_cast<uint32_t>(prog.code.size() - 1U);
      } else {
        prev = cmp;
      }
    }
    prog.num_inputs = static_cast<uint32_t>(ncols);
    return prog;
  };

  {
    constexpr size_t kCols = 6U;
    constexpr size_t kRows = 128U;
    IrDumpCapture dump;
    const auto pred = make_conj_lt_zero(kCols);
    std::array<JitPackedLayout, kCols> layouts;
    std::array<uint8_t, kCols> map{};
    std::array<std::vector<uint8_t>, kCols> bufs;
    std::array<JitPackedInput, kCols> inputs{};
    for (size_t c = 0; c < kCols; ++c) {
      layouts[c] = JitPackedLayout{.bits = 8};
      map[c] = static_cast<uint8_t>(c);
      bufs[c].resize(kRows);
      for (size_t r = 0; r < kRows; ++r) {
        bufs[c][r] = static_cast<uint8_t>((r + c * 7U) % 120U);
      }
      inputs[c] = JitPackedInput{bufs[c], 0, nullptr, 0};
    }

    auto k = JitInt64Kernels::CompilePackedSelection(pred, layouts, map);
    ASSERT_TRUE(k);
    std::vector<uint32_t> out(kRows, 0);
    const uint64_t got =
        k->RunPackedSelection(inputs, kRows, nullptr, out.data());

    std::vector<uint32_t> expected;
    for (size_t r = 0; r < kRows; ++r) {
      bool ok = true;
      for (size_t c = 0; c < kCols; ++c) {
        ok = ok && (bufs[c][r] < 100U);
      }
      if (ok) expected.push_back(static_cast<uint32_t>(r));
    }
    EXPECT_EQ(got, expected.size());
    out.resize(static_cast<size_t>(got));
    EXPECT_EQ(out, expected);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    bool saw_packed_simd = false;
    for (const auto& ir : pres) {
      if (ir.find("packed.simd") != std::string::npos) saw_packed_simd = true;
    }
    EXPECT_TRUE(saw_packed_simd);
  }

  {
    constexpr size_t kCols = 13U;
    constexpr size_t kRows = 70U;
    IrDumpCapture dump;
    const auto pred = make_conj_lt_zero(kCols);
    std::array<JitPackedLayout, kCols> layouts;
    std::array<uint8_t, kCols> map{};
    std::array<std::vector<uint8_t>, kCols> bufs;
    std::array<JitPackedInput, kCols> nn_inputs{};
    std::array<JitPackedInput, kCols> null_inputs{};
    std::vector<uint64_t> null_bm((kRows + 63U) / 64U, 0);
    null_bm[0] = 0b00000101ULL;
    for (size_t c = 0; c < kCols; ++c) {
      layouts[c] = JitPackedLayout{.bits = 8};
      map[c] = static_cast<uint8_t>(c);
      bufs[c].assign(kRows, 50U);
      nn_inputs[c] = JitPackedInput{bufs[c], 0, nullptr, 0};
      null_inputs[c] = JitPackedInput{bufs[c], 0, nullptr, 0};
    }
    null_inputs[3] = JitPackedInput{bufs[3], 0, null_bm.data(), 0};

    auto k = JitInt64Kernels::CompilePackedSelection(pred, layouts, map);
    ASSERT_TRUE(k);
    std::vector<uint32_t> out_nn(kRows, 0);
    std::vector<uint32_t> out_null(kRows, 0);
    const uint64_t got_nn =
        k->RunPackedSelection(nn_inputs, kRows, nullptr, out_nn.data());
    const uint64_t got_null =
        k->RunPackedSelection(null_inputs, kRows, nullptr, out_null.data());

    EXPECT_EQ(got_nn, kRows);
    EXPECT_EQ(got_null, kRows - 2U);
    const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
    bool saw_nn_split = false;
    for (const auto& ir : pres) {
      if (ir.find(".nn") != std::string::npos &&
          ir.find(".null") != std::string::npos) {
        saw_nn_split = true;
      }
    }
    EXPECT_TRUE(saw_nn_split);
  }

  auto ci = [](int64_t v) { return ConstantValueExp(Value(v)); };
  auto cn = []() { return ConstantValueExp(Value()); };
  auto cs = [](std::string s) { return ConstantValueExp(Value(std::move(s))); };
  constexpr size_t kVecRows = 130U;

  auto run_int_vec = [&](const std::vector<Expression>& items,
                         uint64_t expected_kind, bool expect_no_probe) {
    IrDumpCapture dump;
    InExpression expr(ConstantValueExp(Value(int64_t{0})), items);
    const LambScalar prog{
        {{kInput, 0, 0, {}, ValueType::kInt64},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kInt64),
         {kInSet, 0, 0}}};
    ASSERT_TRUE(prog.Valid());
    CompiledInPhysicalView view;
    ASSERT_TRUE(expr.CompiledSetPtr());
    expr.CompiledSetPtr()->ExportPhysicalView(&view);
    EXPECT_EQ(view.kind, expected_kind);
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(k);
    std::vector<int64_t> lits(prog.FrameHeaderWords(), 0);
    lits[0] = std::bit_cast<int64_t>(&expr);
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, lits));
    std::vector<int64_t> vals(kVecRows, 0);
    for (size_t i = 0; i < kVecRows; ++i) {
      vals[i] = static_cast<int64_t>(i * 2U);
    }
    const LambScalar::Input in{vals.data(), nullptr};
    std::vector<int64_t> out(kVecRows, -9);
    std::vector<uint64_t> null_bm((kVecRows + 63U) / 64U, 0);

    const std::array<LambScalar::Output, 1> outs{{
        {&in, lits.data(), out.data(), null_bm.data()},
    }};
    ASSERT_EQ(k->RunStage(outs, nullptr, kVecRows, nullptr, nullptr, nullptr),
              kVecRows);

    for (size_t i = 0; i < kVecRows; ++i) {
      const auto ast = expr.ProbeConstantList(Value(vals[i]));
      ASSERT_TRUE(ast.HasValue());
      const bool out_null = ((null_bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
      EXPECT_EQ(out_null, ast.Value().IsNull()) << "i=" << i;
      if (!out_null) {
        EXPECT_EQ(out[i], ast.Value().Truthy() ? 1 : 0) << "i=" << i;
      }
    }
    if (expect_no_probe) {
      for (const auto& ir :
           dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
        EXPECT_EQ(ir.find("TinylambProbeIn"), std::string::npos);
      }
    }
  };

  run_int_vec(
      {ci(2), ci(8), ci(14), ci(20), ci(30), ci(42), ci(88), ci(120), cn()},
      CompiledInPhysicalView::kInlineInt, true);
  run_int_vec({ci(2), ci(4), ci(6), ci(8), ci(10), ci(12), ci(14), ci(16),
               ci(20), cn()},
              CompiledInPhysicalView::kMask64, true);
  run_int_vec({ci(0), ci(10), ci(20), ci(40), ci(60), ci(80), ci(100), ci(120),
               ci(200)},
              CompiledInPhysicalView::kBitset, true);
  run_int_vec({ci(0), ci(100000), ci(200000), ci(300000), ci(400000),
               ci(500000), ci(600000), ci(700000), ci(800000), cn()},
              CompiledInPhysicalView::kIntHash, false);

  {
    IrDumpCapture dump;
    const std::vector<Expression> items = {cs(""),         cs("k0"), cs("k2"),
                                           cs("k4"),       cs("k6"), cs("k8"),
                                           cs("12345678"), cs("xy"), cn()};
    InExpression expr(ConstantValueExp(Value(std::string())), items);
    const LambScalar prog{
        {{kInput, 0, 0, {}, ValueType::kVarChar},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kVarChar),
         {kInSet, 0, 0}}};
    ASSERT_TRUE(prog.Valid());
    CompiledInPhysicalView view;
    ASSERT_TRUE(expr.CompiledSetPtr());
    expr.CompiledSetPtr()->ExportPhysicalView(&view);
    EXPECT_EQ(view.kind, CompiledInPhysicalView::kInlineSmallStr);
    auto k = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(k);
    std::vector<int64_t> lits(prog.FrameHeaderWords(), 0);
    lits[0] = std::bit_cast<int64_t>(&expr);
    ASSERT_TRUE(PopulateLambDerivedFrame(prog, lits));
    std::vector<std::string> raw_strs;
    std::vector<StringSlice> slices;
    raw_strs.reserve(kVecRows);
    slices.reserve(kVecRows);
    for (size_t i = 0; i < kVecRows; ++i) {
      if (i % 13U == 0U) {
        raw_strs.emplace_back("12345678");
      } else if (i % 17U == 0U) {
        raw_strs.emplace_back("long_string_value_12345");
      } else if (i % 11U == 0U) {
        raw_strs.emplace_back("");
      } else {
        raw_strs.emplace_back("k" + std::to_string(i % 12U));
      }
      const auto& s = raw_strs.back();
      slices.push_back(s.size() <= StringSlice::kInlineLimit
                           ? StringSlice::MakeInline(s)
                           : StringSlice::MakePointer(
                                 s.data(), static_cast<uint32_t>(s.size())));
    }
    const LambScalar::Input in{slices.data(), nullptr};
    std::vector<int64_t> out(kVecRows, -9);
    std::vector<uint64_t> null_bm((kVecRows + 63U) / 64U, 0);
    const std::array<LambScalar::Output, 1> outs{{
        {&in, lits.data(), out.data(), null_bm.data()},
    }};

    ASSERT_EQ(k->RunStage(outs, nullptr, kVecRows, nullptr, nullptr, nullptr),
              kVecRows);

    for (size_t i = 0; i < kVecRows; ++i) {
      const auto ast = expr.ProbeConstantList(Value(std::string(raw_strs[i])));
      ASSERT_TRUE(ast.HasValue());
      const bool out_null = ((null_bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
      EXPECT_EQ(out_null, ast.Value().IsNull()) << "i=" << i;
      if (!out_null) {
        EXPECT_EQ(out[i], ast.Value().Truthy() ? 1 : 0) << "i=" << i;
      }
    }
    for (const auto& ir : dump.ReadMatching("tinylamb_scalar_stage-", ".ll")) {
      EXPECT_EQ(ir.find("TinylambProbeIn"), std::string::npos);
    }
  }

  {
    IrDumpCapture dump;
    InExpression e0(ConstantValueExp(Value(int64_t{0})), {ci(2), ci(4)});
    InExpression e1(ConstantValueExp(Value(int64_t{0})), {ci(2), ci(6)});
    InExpression e2(ConstantValueExp(Value(int64_t{0})), {ci(2), ci(8)});
    InExpression e3(ConstantValueExp(Value(int64_t{0})), {ci(2), ci(10)});
    InExpression e4(ConstantValueExp(Value(int64_t{0})), {ci(4), ci(10)});
    const LambScalar flt{
        {{kInput, 0, 0, {}, ValueType::kInt64},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kInt64),
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 1,
                                       1, ValueType::kInt64),
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 2,
                                       2, ValueType::kInt64),
         {kInSet, 0, 0},
         {kInSet, 0, 1},
         {kInSet, 0, 2},
         {kBinary, 4, 5, BO::kOr},
         {kBinary, 7, 6, BO::kOr}}};
    const LambScalar proj{
        {{kInput, 0, 0, {}, ValueType::kInt64},
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 0,
                                       0, ValueType::kInt64),
         LambScalar::Inst::MakeDerived(LambScalar::DerivedKind::kInSetDesc, 1,
                                       1, ValueType::kInt64),
         {kInSet, 0, 0},
         {kInSet, 0, 1},
         {kBinary, 3, 4, BO::kOr}}};
    ASSERT_TRUE(flt.Valid());
    ASSERT_TRUE(proj.Valid());
    const LambScalar* projs[1] = {&proj};
    auto k = JitInt64Kernels::CompileStage(projs, &flt);
    ASSERT_TRUE(k);
    std::vector<int64_t> flt_lits(flt.FrameHeaderWords(), 0);
    flt_lits[0] = std::bit_cast<int64_t>(&e0);
    flt_lits[1] = std::bit_cast<int64_t>(&e1);
    flt_lits[2] = std::bit_cast<int64_t>(&e2);
    ASSERT_TRUE(PopulateLambDerivedFrame(flt, flt_lits));
    std::vector<int64_t> proj_lits(proj.FrameHeaderWords(), 0);
    proj_lits[0] = std::bit_cast<int64_t>(&e3);
    proj_lits[1] = std::bit_cast<int64_t>(&e4);
    ASSERT_TRUE(PopulateLambDerivedFrame(proj, proj_lits));
    std::vector<int64_t> vals(kVecRows, 0);
    for (size_t i = 0; i < kVecRows; ++i) vals[i] = static_cast<int64_t>(i);
    const LambScalar::Input in{vals.data(), nullptr};
    std::vector<int64_t> out(kVecRows, -9);
    std::vector<uint64_t> null_bm((kVecRows + 63U) / 64U, 0);
    std::vector<uint32_t> logical(kVecRows, 0);
    const std::array<LambScalar::Output, 1> outs{{
        {&in, proj_lits.data(), out.data(), null_bm.data()},
    }};

    const uint64_t kept = k->RunStage(outs, nullptr, kVecRows, &in,
                                      flt_lits.data(), logical.data(), nullptr);

    EXPECT_EQ(kept, 4U);
    EXPECT_EQ(out[0], 1);
    EXPECT_EQ(out[1], 1);
    EXPECT_EQ(out[2], 0);
    EXPECT_EQ(out[3], 0);
    for (const auto& ir :
         dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll")) {
      EXPECT_EQ(ir.find("vpin."), std::string::npos);
    }
  }
}

TEST(JitTest, DI12NumericRegAbiZeroAllocaAndColdRoundParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  IrDumpCapture dump;

  const LambScalar prog{{{kInput, 0, 0, {}, ValueType::kNumeric},
                         {kInput, 1, 0, {}, ValueType::kNumeric},
                         {kBinary, 0, 1, BO::kMultiply, ValueType::kNumeric},
                         {kBinary, 2, 1, BO::kLessThan, ValueType::kInt64}}};
  ASSERT_TRUE(prog.Valid());
  auto k = JitInt64Kernels::CompileStage(prog);
  ASSERT_TRUE(k);

  const Numeric128 lhs_vals[] = {
      Numeric128::Parse("12345678901234567890.123456789012345678").Value(),
      Numeric128::Parse("12.50").Value(),
      Numeric128::Parse("0.0").Value(),
  };
  const Numeric128 rhs_vals[] = {
      Numeric128::Parse("2.00000000000000000000001").Value(),
      Numeric128::Parse("2.00").Value(),
      Numeric128::Parse("0.0").Value(),
  };
  Value lhs_boxed[3] = {Value::Numeric(lhs_vals[0]),
                        Value::Numeric(lhs_vals[1]),
                        Value::Numeric(lhs_vals[2])};
  Value rhs_boxed[3] = {Value::Numeric(rhs_vals[0]),
                        Value::Numeric(rhs_vals[1]),
                        Value::Numeric(rhs_vals[2])};
  uint64_t null_bm = 0b100ULL;
  const LambScalar::Input inputs[2] = {{lhs_boxed, nullptr},
                                       {rhs_boxed, &null_bm}};
  int64_t out[3] = {-1, -1, -1};
  uint64_t out_null = 0;
  LambStageArena arena;
  const std::array<LambScalar::Output, 1> outs{{
      {inputs, nullptr, out, &out_null},
  }};

  const uint64_t ret =
      k->RunStage(outs, nullptr, 3, nullptr, nullptr, nullptr, &arena);

  ASSERT_EQ(ret, 3U);
  for (size_t i = 0; i < 3; ++i) {
    const bool expect_null = ((null_bm >> i) & 1ULL) != 0ULL;
    const bool got_null = ((out_null >> i) & 1ULL) != 0ULL;
    EXPECT_EQ(got_null, expect_null) << "i=" << i;
    if (!expect_null) {
      const auto prod =
          TryEvaluateBinary(BO::kMultiply, lhs_boxed[i], rhs_boxed[i]);
      ASSERT_TRUE(prod.HasValue()) << "i=" << i;
      const auto cmp =
          TryEvaluateBinary(BO::kLessThan, prod.Value(), rhs_boxed[i]);
      ASSERT_TRUE(cmp.HasValue()) << "i=" << i;
      EXPECT_EQ(out[i], cmp.Value().Truthy() ? 1 : 0) << "i=" << i;
    }
  }
  const auto pres = dump.ReadMatching("tinylamb_scalar_stage", ".pre.ll");
  const auto opts = dump.ReadMatching("tinylamb_scalar_stage", ".ll");
  ASSERT_FALSE(pres.empty());
  ASSERT_FALSE(opts.empty());
  for (const auto& ir : pres) {
    EXPECT_EQ(ir.find("alloca [24 x i8]"), std::string::npos);
    EXPECT_EQ(ir.find("TinylambNumericOpPtr"), std::string::npos);
    EXPECT_NE(ir.find("TinylambNumericOpRegsArith"), std::string::npos);
    EXPECT_NE(ir.find("TinylambNumericOpRegs("), std::string::npos);
  }
  for (const auto& ir : opts) {
    EXPECT_EQ(ir.find("alloca [24 x i8]"), std::string::npos);
    EXPECT_EQ(ir.find("inttoptr"), std::string::npos);
  }
}

TEST(JitTest, DI13SharedHotAndSortColCachesReclaimUnderReleaseCode) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Mode = jit_detail::JitCacheRegistry::Mode;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                       Mode::kReleaseCode);

  const LambScalar hot_pred(
      {{kInput, 0, 0, {}, ValueType::kInt64},
       {kImm, 0, 0, {}, ValueType::kInt64},
       {kBinary, 0, 1, BinaryOperation::kGreaterThan, ValueType::kInt64}},
      {}, {}, {}, {42});
  ASSERT_TRUE(hot_pred.Valid());
  const std::array<JitSortKeySpec, 1> sort_keys{{
      {.kind = JitSortKeyKind::kInt64,
       .ascending = true,
       .nullable = false,
       .null_bit_index = 0,
       .row_byte_offset = 0},
  }};
  const std::array<int64_t, 4> col_vals{4, 1, 3, 2};
  const void* kptrs[] = {col_vals.data()};

  const std::span<const LambScalar* const> kNoProgs;
  {
    auto k_hot = JitInt64Kernels::CompileStage(kNoProgs, &hot_pred);
    ASSERT_TRUE(k_hot);
    ASSERT_TRUE(WarmStage(k_hot, /*variant=*/0));
    auto k_sort = JitInt64Kernels::CompileSortStage(sort_keys);
    ASSERT_TRUE(k_sort);
    std::vector<uint8_t> encoded(4U * k_sort->SortLayout().key_width, 0);
    ASSERT_TRUE(k_sort->EncodeSortKeysColumns(
        {.col_vals = kptrs, .count = 4, .out_keys = encoded.data()}));
    const size_t live_bytes =
        jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
    ASSERT_GT(live_bytes, 0U);

    // Active caller handles must keep shared modules pinned across
    // kReleaseCode.
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                         Mode::kReleaseCode);
    EXPECT_GT(jit_detail::JitCacheRegistry::Global().TotalCachedBytes(), 0U);
  }

  const size_t freed = jit_detail::JitCacheRegistry::Global().Reclaim(
      SIZE_MAX, Mode::kReleaseCode);

  EXPECT_GT(freed, 0U);
  EXPECT_EQ(jit_detail::JitCacheRegistry::Global().TotalCachedBytes(), 0U);
}

TEST(JitTest, GroupAggExecSharedRefReclaimedUnderReleaseCode) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Mode = jit_detail::JitCacheRegistry::Mode;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                       Mode::kReleaseCode);
  const size_t col_before = ProcessMemoryBudget::Global().ColumnarUsed();
  const std::array<JitGroupAggSpec, 1> specs{{
      {.kind = JitStageAggKind::kSumInt64, .meta_kind_byte = 1},
  }};
  size_t live_bytes = 0;
  size_t col_live = 0;
  size_t bytes_while_pinned = 0;

  {
    auto k_ga = JitInt64Kernels::CompileGroupedAggStage(specs);
    ASSERT_TRUE(k_ga);
    ASSERT_TRUE(WarmGroupAgg(k_ga));
    live_bytes = jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
    col_live = ProcessMemoryBudget::Global().ColumnarUsed();
    (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                         Mode::kReleaseCode);
    bytes_while_pinned =
        jit_detail::JitCacheRegistry::Global().TotalCachedBytes();
  }
  const size_t freed = jit_detail::JitCacheRegistry::Global().Reclaim(
      SIZE_MAX, Mode::kReleaseCode);

  EXPECT_GT(live_bytes, 0U);
  EXPECT_GT(col_live, col_before);
  EXPECT_GT(bytes_while_pinned, 0U);
  EXPECT_GT(freed, 0U);
  EXPECT_EQ(jit_detail::JitCacheRegistry::Global().TotalCachedBytes(), 0U);
  EXPECT_EQ(ProcessMemoryBudget::Global().ColumnarUsed(), col_before);
}

TEST(JitTest, MB15OrphanBytesAndIdlePoolBudgetAccounting) {
  auto& reg = jit_detail::JitCacheRegistry::Global();
  using Mode = jit_detail::JitCacheRegistry::Mode;
  using enum LambScalar::Kind;
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  (void)reg.Reclaim(SIZE_MAX, Mode::kReleaseCode);
  const size_t base_total = reg.TotalCachedBytes();
  const size_t base_orphan = reg.OrphanBytes();
  const size_t idle_before = reg.IdlePoolBytes();

  reg.AddOrphanBytes(4096);
  const size_t mid_total = reg.TotalCachedBytes();
  const size_t mid_orphan = reg.OrphanBytes();
  reg.SubOrphanBytes(4096);
  size_t idle_after_compile = idle_before;
  size_t total_after_compile = base_total;
  size_t freed = 0;
  bool miss_add_ok = true;
  bool mismatch_add_ok = true;
  if (JitInt64Kernels::Available()) {
    const LambScalar pred(
        {{kInput, 0, 0, {}, ValueType::kInt64},
         {kImm, 0, 0, {}, ValueType::kInt64},
         {kBinary, 0, 1, BinaryOperation::kGreaterThan, ValueType::kInt64}},
        {}, {}, {}, {7});
    ASSERT_TRUE(pred.Valid());
    const std::span<const LambScalar* const> kNoProgs;
    {
      auto k = JitInt64Kernels::CompileStage(kNoProgs, &pred);
      ASSERT_TRUE(k);
      ASSERT_TRUE(WarmStage(k, /*variant=*/0));
      idle_after_compile = reg.IdlePoolBytes();
      total_after_compile = reg.TotalCachedBytes();
    }
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
    static auto& test_cache =
        *new jit_detail::SingleflightJitCache<std::string,
                                              std::shared_ptr<int>>(4, 1024);
    {
      auto v1 = std::make_shared<int>(1);
      auto v2 = std::make_shared<int>(2);
      bool hit = false;
      (void)test_cache.GetOrCompile(
          "k", [&] { return v1; },
          [](const std::shared_ptr<int>&) { return 8U; }, &hit);
      const size_t before_miss_total = reg.TotalCachedBytes();
      miss_add_ok = test_cache.AddEntryBytes("missing", v1.get(), 128);
      mismatch_add_ok = test_cache.AddEntryBytes("k", v2.get(), 128);
      EXPECT_EQ(reg.TotalCachedBytes(), before_miss_total);
    }
    freed = reg.Reclaim(SIZE_MAX, Mode::kReleaseCode);
  }

  EXPECT_EQ(mid_orphan, base_orphan + 4096);
  EXPECT_EQ(mid_total, base_total + 4096);
  EXPECT_EQ(reg.OrphanBytes(), base_orphan);
  if (JitInt64Kernels::Available()) {
    EXPECT_GT(idle_after_compile, idle_before);
    EXPECT_GE(total_after_compile, idle_after_compile);
    EXPECT_FALSE(miss_add_ok);
    EXPECT_FALSE(mismatch_add_ok);
    EXPECT_EQ(reg.IdlePoolBytes(), 0U);
    EXPECT_GT(freed, 0U);
    EXPECT_EQ(reg.TotalCachedBytes(), 0U);
  }
}

TEST(JitTest, DI07DI09NarrowI8SimdDictCodeFilterParityAndIr) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const std::string dump_dir =
      "/tmp/tinylamb_di09_dump_" + std::to_string(getpid());
  std::filesystem::remove_all(dump_dir);
  const ScopeExit cleanup([&] { std::filesystem::remove_all(dump_dir); });
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(
      SIZE_MAX, jit_detail::JitCacheRegistry::Mode::kReleaseCode);

  std::vector<uint8_t> codes(1024);
  std::vector<uint64_t> null_bm(16, 0ULL);
  for (size_t i = 0; i < codes.size(); ++i) {
    codes[i] = static_cast<uint8_t>((i * 37U + 11U) & 0xFFU);
    if (i % 13U == 0U || i == 63U || i == 64U || i == 1023U) {
      null_bm[i >> 6U] |= (1ULL << (i & 63U));
    }
  }
  const std::array<size_t, 12> counts = {0,  1,  15, 16,  31,  32,
                                         63, 64, 65, 255, 256, 1024};
  const std::array<uint8_t, 32> empty_bs{};
  std::array<uint8_t, 32> full_bs{};
  full_bs.fill(0xFFU);
  std::array<uint8_t, 32> mixed_bs{};
  for (uint32_t c = 0; c < 256U; ++c) {
    if (c == 0U || c == 7U || c == 15U || c == 16U || c == 127U || c == 128U ||
        c == 200U || c == 255U || (c % 11U == 3U)) {
      mixed_bs[c >> 3U] |= static_cast<uint8_t>(1U << (c & 7U));
    }
  }
  bool ran_simd = false;
  std::string ir_dump;
  {
    const ScopedEnvVar dump_env("TINYLAMB_JIT_DUMP_DIR", dump_dir.c_str());
    for (const auto& bs : {empty_bs, full_bs, mixed_bs}) {
      for (bool with_nulls : {false, true}) {
        for (size_t cnt : counts) {
          std::vector<uint32_t> got(cnt, UINT32_MAX);
          const auto res = JitInt64Kernels::FilterDictCodesU8(
              codes.data(), with_nulls ? null_bm.data() : nullptr, bs.data(),
              cnt, got.data());
          if (!res.has_value()) {
            continue;
          }
          if (cnt > 0U) {
            ran_simd = true;
          }
          std::vector<uint32_t> exp;
          for (size_t i = 0; i < cnt; ++i) {
            if (with_nulls &&
                ((null_bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL) {
              continue;
            }
            const uint8_t c = codes[i];
            if (((bs[c >> 3U] >> (c & 7U)) & 1U) != 0U) {
              exp.push_back(static_cast<uint32_t>(i));
            }
          }
          got.resize(static_cast<size_t>(*res));
          EXPECT_EQ(got, exp) << "cnt=" << cnt << " nulls=" << with_nulls;
        }
      }
    }
  }
  if (std::filesystem::exists(dump_dir)) {
    for (const auto& ent : std::filesystem::directory_iterator(dump_dir)) {
      const std::string fname = ent.path().filename().string();
      if (ent.path().extension() == ".ll" && !fname.ends_with(".pre.ll")) {
        std::ifstream ifs(ent.path());
        ir_dump.assign(std::istreambuf_iterator<char>(ifs),
                       std::istreambuf_iterator<char>());
        break;
      }
    }
  }

#if defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
  if (__builtin_cpu_supports("ssse3")) {
    EXPECT_TRUE(ran_simd);
  }
#endif
  if (ran_simd) {
    ASSERT_FALSE(ir_dump.empty());
    const bool has_narrow_vec =
        ir_dump.find("<64 x i8>") != std::string::npos ||
        ir_dump.find("<32 x i8>") != std::string::npos ||
        ir_dump.find("<16 x i8>") != std::string::npos;
    EXPECT_TRUE(has_narrow_vec);
#if defined(__x86_64__) || defined(_M_X64)
    EXPECT_NE(ir_dump.find("pshuf.b"), std::string::npos);
#elif defined(__aarch64__) || defined(_M_ARM64)
    EXPECT_NE(ir_dump.find("tbl1"), std::string::npos);
#endif
    EXPECT_EQ(ir_dump.find("inttoptr"), std::string::npos);
  }
  uint32_t dummy_out = 0;
  EXPECT_FALSE(JitInt64Kernels::FilterDictCodesU8(
                   codes.data(), nullptr, full_bs.data(),
                   uint64_t{UINT32_MAX} + 1ULL, &dummy_out)
                   .has_value());
}

TEST(JitTest, R6DI06DuplicateHotFilterConstProjAndGroupAggExecDedup) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  DrainBackgroundTasksForTest();
  using Mode = jit_detail::JitCacheRegistry::Mode;
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX,
                                                       Mode::kReleaseCode);
  using enum LambScalar::Kind;
  using enum LambScalar::MaskOp;

  const LambScalar plain_flt(
      {{kInput, 0, 0, {}, ValueType::kInt64},
       {kImm, 0, 0, {}, ValueType::kInt64},
       {kBinary, 0, 1, BinaryOperation::kGreaterThan, ValueType::kInt64}},
      {}, {}, {}, {10});
  const LambScalar masked_flt(
      {{kInput, 0, 0, {}, ValueType::kInt64},
       {kImm, 0, 0, {}, ValueType::kInt64},
       {kBinary, 0, 1, BinaryOperation::kGreaterThan, ValueType::kInt64},
       {kMask, 2, 0, {}, ValueType::kInt64},
       {kInput, 1, 0, {}, ValueType::kInt64},
       {kUnary, 4, 0, {}, ValueType::kInt64},
       {kBinary, 2, 5, BinaryOperation::kAnd, ValueType::kInt64}},
      {}, {0, 0, 0, 0, 4, 4, 0}, {}, {10});
  LambScalar masked_flt_fixed = masked_flt;
  masked_flt_fixed.code[3].op = static_cast<BinaryOperation>(kAndRight);
  masked_flt_fixed.code[5].unary = UnaryOperation::kIsNotNull;
  ASSERT_TRUE(plain_flt.Valid());
  ASSERT_TRUE(masked_flt_fixed.Valid());

  const std::span<const LambScalar* const> kNoProgs;
  auto k_plain = JitInt64Kernels::CompileStage(kNoProgs, &plain_flt);
  ASSERT_TRUE(k_plain);
  ASSERT_TRUE(WarmStage(k_plain, /*variant=*/0));
  const uint64_t compiles_after_plain = jit_detail::TotalJitCompilesForTest();
  auto k_masked = JitInt64Kernels::CompileStage(kNoProgs, &masked_flt_fixed);
  ASSERT_TRUE(k_masked);
  ASSERT_TRUE(WarmStage(k_masked, /*variant=*/0));
  const uint64_t compiles_after_masked = jit_detail::TotalJitCompilesForTest();

  LambScalar const_p0({{kImm, 0, 0, {}, ValueType::kInt64}}, {}, {}, {}, {1});
  const_p0.num_inputs = 2;
  LambScalar const_p1({{kImm, 0, 0, {}, ValueType::kInt64}}, {}, {}, {}, {1});
  const_p1.num_inputs = 5;
  ASSERT_TRUE(const_p0.Valid());
  ASSERT_TRUE(const_p1.Valid());
  const std::array<const LambScalar*, 1> p0_list{&const_p0};
  const std::array<const LambScalar*, 1> p1_list{&const_p1};
  auto k_p0 = JitInt64Kernels::CompileStage(p0_list, nullptr);
  ASSERT_TRUE(k_p0);
  ASSERT_TRUE(WarmStage(k_p0, /*variant=*/0));
  const uint64_t compiles_after_p0 = jit_detail::TotalJitCompilesForTest();
  auto k_p1 = JitInt64Kernels::CompileStage(p1_list, nullptr);
  ASSERT_TRUE(k_p1);
  ASSERT_TRUE(WarmStage(k_p1, /*variant=*/0));
  const uint64_t compiles_after_p1 = jit_detail::TotalJitCompilesForTest();

  const std::array<JitGroupAggSpec, 1> ga_phys{
      JitGroupAggSpec{.kind = JitStageAggKind::kSumInt64,
                      .nullable = false,
                      .logical = false,
                      .needs_count = true}};
  const std::array<JitGroupAggSpec, 1> ga_log{
      JitGroupAggSpec{.kind = JitStageAggKind::kSumInt64,
                      .nullable = false,
                      .logical = true,
                      .needs_count = true}};
  auto k_ga0 = JitInt64Kernels::CompileGroupedAggStage(ga_phys);
  ASSERT_TRUE(k_ga0);
  ASSERT_TRUE(WarmGroupAgg(k_ga0));
  const uint64_t compiles_after_ga0 = jit_detail::TotalJitCompilesForTest();
  auto k_ga1 = JitInt64Kernels::CompileGroupedAggStage(ga_log);
  ASSERT_TRUE(k_ga1);
  ASSERT_TRUE(WarmGroupAgg(k_ga1));
  const uint64_t compiles_after_ga1 = jit_detail::TotalJitCompilesForTest();

  EXPECT_EQ(compiles_after_masked, compiles_after_plain);
  EXPECT_EQ(compiles_after_p1, compiles_after_p0);
  EXPECT_EQ(compiles_after_ga1, compiles_after_ga0);
}

TEST(JitTest, GroupAggKernelTwoPhaseLazyExactF64OnePassTwoSum) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  IrDumpCapture dump;
  ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  const std::array<JitGroupAggSpec, 3> specs{{
      {.kind = JitStageAggKind::kCountStar},
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 3,
       .nullable = true,
       .lazy_exact_f64 = true,
       .needs_count = true},
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 3,
       .nullable = false,
       .lazy_exact_f64 = true,
       .needs_count = false},
  }};
  const auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel.has_value());

  const std::array<double, 5> vals1 = {-0.0, 999.0, -0.0, 0.0, 0.1};
  const std::array<double, 5> vals2 = {1.0, 2.0, 4.0, 8.0, 0.2};
  const std::array<uint64_t, 1> nulls1 = {uint64_t{1} << 1};
  const std::array<uint32_t, 5> gids = {0, 0, 0, 1, 0};
  const std::array<const int64_t*, 3> col_vals = {
      nullptr, reinterpret_cast<const int64_t*>(vals1.data()),
      reinterpret_cast<const int64_t*>(vals2.data())};
  const std::array<const uint64_t*, 3> col_nulls = {nullptr, nulls1.data(),
                                                    nullptr};
  AggStateBuf state(kernel->AggLayout(), 2);

  // Row 0: group 0 gets (-0.0, 1.0) -> inline (-0.0, 1.0).
  // Row 1: group 0 gets (NULL, 2.0) -> inline (-0.0, 3.0), count1 stays 1.
  // Row 2: group 0 gets (-0.0, 4.0) -> inline (-0.0, 7.0) with sign bit intact.
  // Row 3: group 1 gets (+0.0, 8.0) -> inline (+0.0, 8.0).
  // Row 4: group 0 gets (0.1, 0.2) -> 7.0 + 0.2 has non-zero TwoSum error ->
  //        bails out atomically before mutating count0, sum1, or sum2.
  const size_t done = RunGroupAgg(kernel, gids.data(), 5, col_vals.data(),
                                  col_nulls.data(), state.data());

  EXPECT_EQ(done, 4U);
  EXPECT_EQ(state.Count(0, 0), 3);
  EXPECT_EQ(state.Count(0, 1), 2);
  EXPECT_TRUE(std::signbit(state.F64(0, 1)));
  EXPECT_DOUBLE_EQ(state.F64(0, 1), 0.0);
  EXPECT_DOUBLE_EQ(state.F64(0, 2), 7.0);
  EXPECT_EQ(state.Count(1, 0), 1);
  EXPECT_FALSE(std::signbit(state.F64(1, 1)));
  EXPECT_DOUBLE_EQ(state.F64(1, 2), 8.0);

  // Promote group 0's spec 2 to ExactF64Sum and replay row 4 through
  // lazy.exact.
  ExactF64Sum exact2;
  exact2.Add(state.F64(0, 2));
  state.SetExact(0, 2, &exact2);
  const size_t done2 = RunGroupAgg(kernel, gids.data() + 4, 1, col_vals.data(),
                                   col_nulls.data(), state.data(), nullptr, 4);

  EXPECT_EQ(done2, 1U);
  EXPECT_EQ(state.Count(0, 0), 4);
  EXPECT_EQ(state.Count(0, 1), 3);
  EXPECT_DOUBLE_EQ(state.F64(0, 1), 0.1);
  ExactF64Sum expected2;
  expected2.Add(7.0);
  expected2.Add(0.2);
  EXPECT_DOUBLE_EQ(exact2.Round(), expected2.Round());

  const auto dumps = dump.ReadMatching("tinylamb_group_agg-", ".ll");
  ASSERT_FALSE(dumps.empty());
  const std::string fn_ir =
      ExtractIrFunction(dumps.front(), "tinylamb_group_agg_exec");
  ASSERT_FALSE(fn_ir.empty());
  size_t fadd_count = 0;
  for (size_t pos = 0;
       (pos = fn_ir.find("fadd double", pos)) != std::string::npos; pos += 11) {
    ++fadd_count;
  }
  // 2 lazy_exact_f64 specs * 2 fadd per Knuth TwoSum (sum + err) = 4 total;
  // zero duplicate fadd in Phase 2 `lazy.inline`.
  EXPECT_EQ(fadd_count, 4U) << fn_ir;
}

TEST(JitTest, B1ShapeClassLikeSimdAndZeroBranchPow2Mod) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using enum LambScalar::Kind;
  using DK = LambScalar::DerivedKind;

  const auto make_slice = [](std::string_view s) {
    return s.size() <= StringSlice::kInlineLimit
               ? StringSlice::MakeInline(s)
               : StringSlice::MakePointer(s.data(),
                                          static_cast<uint32_t>(s.size()));
  };
  const auto make_text_lit = [](std::string_view s, uint32_t num_derived = 1) {
    const size_t header =
        1U + static_cast<size_t>(num_derived) * LambScalar::kDerivedSlotWords;
    const size_t body_words = 1U + (s.size() + 7U) / 8U;
    std::vector<int64_t> frame(header + body_words, 0);
    frame[0] = static_cast<int64_t>(header);
    frame[header] = static_cast<int64_t>(s.size());
    if (!s.empty()) std::memcpy(frame.data() + header + 1, s.data(), s.size());
    return frame;
  };

  // Part 1: Tier A SIMD LIKE across Exact/Prefix/Suffix/Contains,
  // verifying zero TinylambCompareText calls in hot IR, ShapeClass cache reuse
  // across rebound same-shape patterns, and non-ASCII Tier C0 parity.
  const LambScalar like_prog(
      {LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, ValueType::kVarChar),
       {kInput, 0, 0, {}, ValueType::kVarChar},
       {kFrameSlot, 0, 0, {}, ValueType::kVarChar},
       {kBinary, 1, 2, BinaryOperation::kLike, ValueType::kInt64}});
  ASSERT_TRUE(like_prog.Valid());

  constexpr size_t kRows = 128;
  std::vector<std::string> storage;
  storage.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    switch (i % 6) {
      case 0:
        storage.push_back("promo_alpha_item");
        break;
      case 1:
        storage.push_back("regular_beta_suffix");
        break;
      case 2:
        storage.push_back("mid_gamma_long_tail_string");
        break;
      case 3:
        storage.push_back("exact_match");
        break;
      case 4:
        storage.push_back("promo_short");
        break;
      default:
        storage.push_back("caf\xC3\xA9_gamma_suffix");
        break;
    }
  }
  std::vector<StringSlice> slices;
  slices.reserve(kRows);
  for (const auto& s : storage) {
    slices.push_back(make_slice(s));
  }
  const LambScalar::Input in_col{slices.data(), nullptr};

  IrDumpCapture like_dump;
  auto like_kernel = JitInt64Kernels::CompileSelection(like_prog);
  ASSERT_TRUE(like_kernel.has_value());

  const std::array<std::string_view, 5> patterns = {
      "exact_match", "promo_%", "%_suffix", "%gamma%", "promo_short"};
  uint64_t compiles_before_rebind = 0;
  for (size_t pi = 0; pi < patterns.size(); ++pi) {
    const std::string_view pat = patterns[pi];
    if (pi == 4U) {
      compiles_before_rebind = jit_detail::TotalJitCompilesForTest();
    }
    std::vector<int64_t> lit_words = make_text_lit(pat);
    ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, lit_words));
    std::vector<uint32_t> got(kRows, 0), ref(kRows, 0);
    const uint64_t gn = like_kernel->RunSelection(
        &in_col, lit_words.data(), nullptr, kRows, got.data(), nullptr);
    const uint64_t rn =
        RunStageTierC0({}, &like_prog, {}, nullptr, 0, kRows, &in_col,
                       lit_words.data(), ref.data(), nullptr);

    ASSERT_LE(rn, kRows) << "pattern=" << pat;
    ASSERT_EQ(gn, rn) << "pattern=" << pat;
    for (size_t i = 0; i < rn; ++i) {
      EXPECT_EQ(got[i], ref[i]) << "pattern=" << pat << " idx=" << i;
    }
  }
  // Same-shape Exact + Inline5To12 pattern `"promo_short"` reuses
  // `"exact_match"`'s ShapeClass-specialized kernel with zero recompilation.
  EXPECT_EQ(jit_detail::TotalJitCompilesForTest(), compiles_before_rebind);
  const auto like_irs = like_dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_FALSE(like_irs.empty());
  for (const auto& ir : like_irs) {
    EXPECT_EQ(ir.find("@TinylambCompareText("), std::string::npos) << ir;
  }

  // Part 2: Non-negative proven/guarded MOD(x, 2^k) emits bitmask `and` with
  // zero in-loop `dm.pow2` branch for both kImm and DivClass::kPow2Pos slot.
  const LambScalar mod_imm(
      {{kInput, 0, 0, {}, ValueType::kInt64},
       {kImm, 0, 0, {}, ValueType::kInt64},
       {kBinary, 0, 1, BinaryOperation::kModulo, ValueType::kInt64}},
      {}, {}, {}, {8});
  const LambScalar mod_slot(
      {LambScalar::Inst::MakeDerived(DK::kDivMagicI64, 0, 0, ValueType::kInt64),
       {kInput, 0, 0, {}, ValueType::kInt64},
       {kFrameSlot, 0, 0, {}, ValueType::kInt64},
       {kBinary, 1, 2, BinaryOperation::kModulo, ValueType::kInt64}});
  ASSERT_TRUE(mod_imm.Valid());
  ASSERT_TRUE(mod_slot.Valid());

  ZoneMap nn_zm;
  nn_zm.AddIntRange(0, 1000, kRows);
  const Guard<const ZoneMap*> g_zm[] = {Guard<const ZoneMap*>{&nn_zm}};
  const StageInputGuards guards{.zone_maps = g_zm};

  std::vector<int64_t> x_vals(kRows);
  for (size_t i = 0; i < kRows; ++i) x_vals[i] = static_cast<int64_t>(i * 7);
  const LambScalar::Input x_in{x_vals.data(), nullptr};

  IrDumpCapture mod_dump;
  auto k_imm =
      JitInt64Kernels::CompileStage(mod_imm, nullptr, {}, nullptr, &guards);
  auto k_slot =
      JitInt64Kernels::CompileStage(mod_slot, nullptr, {}, nullptr, &guards);
  ASSERT_TRUE(k_imm.has_value());
  ASSERT_TRUE(k_slot.has_value());

  std::vector<int64_t> out_imm(kRows, 0), out_slot(kRows, 0);
  std::vector<uint64_t> n_imm(kRows / 64, 0), n_slot(kRows / 64, 0);
  std::vector<int64_t> div8_frame(1U + LambScalar::kDerivedSlotWords, 0);
  div8_frame[0] = 8;
  ASSERT_TRUE(PopulateLambDerivedFrame(mod_slot, div8_frame));
  const LambScalar::Output o_imm{&x_in, nullptr, out_imm.data(), n_imm.data()};
  const LambScalar::Output o_slot{&x_in, div8_frame.data(), out_slot.data(),
                                  n_slot.data()};
  ASSERT_EQ(k_imm->RunStage(std::span(&o_imm, 1), nullptr, kRows), kRows);
  ASSERT_EQ(k_slot->RunStage(std::span(&o_slot, 1), nullptr, kRows), kRows);

  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_imm[i], x_vals[i] % 8) << i;
    EXPECT_EQ(out_slot[i], x_vals[i] % 8) << i;
  }
  const auto mod_irs = mod_dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_GE(mod_irs.size(), 2U);
  for (const auto& ir : mod_irs) {
    EXPECT_EQ(ir.find("dm.pow2"), std::string::npos) << ir;
    EXPECT_EQ(ir.find("srem"), std::string::npos) << ir;
  }
}

TEST(JitTest, B3ParameterizedC14WpGuardRemovesIntAndFpOverflowChecks) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using VT = ValueType;

  const LambScalar affine_slot{
      {{kInput, 0, 0, {}, VT::kInt64},
       {kFrameSlot, 0, 0, {}, VT::kInt64},
       {kBinary, 0, 1, BO::kMultiply, VT::kInt64},
       {kFrameSlot, 1, 1, {}, VT::kInt64},
       {kBinary, 2, 3, BO::kAdd, VT::kInt64}},
  };
  const LambScalar fp_slot{
      {{kInput, 0, 0, {}, VT::kDouble},
       {kFrameSlot, 0, 0, {}, VT::kDouble},
       {kInput, 1, 0, {}, VT::kDouble},
       {kBinary, 1, 2, BO::kSubtract, VT::kDouble},
       {kBinary, 0, 3, BO::kMultiply, VT::kDouble}},
  };
  const LambScalar shl_slot{
      {{kInput, 0, 0, {}, VT::kInt64},
       {kFrameSlot, 0, 0, {}, VT::kInt64},
       {kBinary, 0, 1, BO::kShiftLeft, VT::kInt64}},
  };
  ASSERT_TRUE(affine_slot.Valid());
  ASSERT_TRUE(fp_slot.Valid());
  ASSERT_TRUE(shl_slot.Valid());

  constexpr size_t kRows = 128;
  ZoneMap zm_qty, zm_price, zm_disc;
  zm_qty.AddIntRange(1, 50, kRows);
  zm_price.AddDoubleRange(1.0, 500.0, true, false, kRows);
  zm_disc.AddDoubleRange(0.0, 0.1, true, false, kRows);
  const Guard<const ZoneMap*> g_qty[] = {Guard<const ZoneMap*>{&zm_qty}};
  const Guard<const ZoneMap*> g_fp[] = {Guard<const ZoneMap*>{&zm_price},
                                        Guard<const ZoneMap*>{&zm_disc}};
  const int64_t aff_lits[] = {100, 7};
  const int64_t fp_lits[] = {std::bit_cast<int64_t>(1.0)};
  const StageInputGuards aff_guards{.zone_maps = g_qty,
                                    .frame_literals = aff_lits};
  const StageInputGuards fp_guards{.zone_maps = g_fp,
                                   .frame_literals = fp_lits};

  IrDumpCapture dump;
  auto k_aff = JitInt64Kernels::CompileStage(affine_slot, nullptr, {}, nullptr,
                                             &aff_guards);
  auto k_fp =
      JitInt64Kernels::CompileStage(fp_slot, nullptr, {}, nullptr, &fp_guards);
  auto k_shl = JitInt64Kernels::CompileStage(shl_slot);
  ASSERT_TRUE(k_aff.has_value());
  ASSERT_TRUE(k_fp.has_value());
  ASSERT_TRUE(k_shl.has_value());

  std::vector<int64_t> qty(kRows);
  std::vector<double> price(kRows), disc(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    qty[i] = static_cast<int64_t>((i % 50) + 1);
    price[i] = static_cast<double>((i % 100) + 10) * 0.25;
    disc[i] = static_cast<double>(i % 10) * 0.01;
  }
  const LambScalar::Input qty_in{qty.data(), nullptr};
  const std::array<LambScalar::Input, 2> fp_in{
      {{price.data(), nullptr}, {disc.data(), nullptr}}};
  std::vector<int64_t> out_aff(kRows, 0), out_fp(kRows, 0), out_shl(kRows, 0),
      out_shl_64(kRows, -1), out_shl_neg(kRows, 0);
  std::vector<uint64_t> n_aff(kRows / 64, 0), n_fp(kRows / 64, 0),
      n_shl(kRows / 64, 0), n_shl_64(kRows / 64, 0), n_shl_neg(kRows / 64, 0);
  const LambScalar::Output o_aff{&qty_in, aff_lits, out_aff.data(),
                                 n_aff.data()};
  const LambScalar::Output o_fp{fp_in.data(), fp_lits, out_fp.data(),
                                n_fp.data()};
  const int64_t sh3 = 3;
  const int64_t sh64 = 64;
  const int64_t sh_neg = -1;
  const LambScalar::Output o_shl_ok{&qty_in, &sh3, out_shl.data(),
                                    n_shl.data()};
  const LambScalar::Output o_shl_64{&qty_in, &sh64, out_shl_64.data(),
                                    n_shl_64.data()};
  const LambScalar::Output o_shl_neg{&qty_in, &sh_neg, out_shl_neg.data(),
                                     n_shl_neg.data()};

  ASSERT_EQ(k_aff->RunStage(std::span(&o_aff, 1), nullptr, kRows), kRows);
  ASSERT_EQ(k_fp->RunStage(std::span(&o_fp, 1), nullptr, kRows), kRows);
  ASSERT_EQ(k_shl->RunStage(std::span(&o_shl_ok, 1), nullptr, kRows), kRows);
  ASSERT_EQ(k_shl->RunStage(std::span(&o_shl_64, 1), nullptr, kRows), kRows);
  EXPECT_EQ(k_shl->RunStage(std::span(&o_shl_neg, 1), nullptr, kRows),
            UINT64_MAX);

  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_aff[i], qty[i] * 100 + 7) << i;
    EXPECT_DOUBLE_EQ(std::bit_cast<double>(out_fp[i]),
                     price[i] * (1.0 - disc[i]))
        << i;
    EXPECT_EQ(out_shl[i], qty[i] << 3) << i;
    EXPECT_EQ(out_shl_64[i], 0) << i;
  }

  const auto irs = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_GE(irs.size(), 3U);
  const std::string aff_fn = ExtractIrFunction(irs[0], "tinylamb_scalar_stage");
  const std::string fp_fn = ExtractIrFunction(irs[1], "tinylamb_scalar_stage");
  ASSERT_FALSE(aff_fn.empty());
  ASSERT_FALSE(fp_fn.empty());
  // k_aff: zero 128-bit overflow emulation; k_fp: zero llvm.fabs overflow
  // check.
  EXPECT_EQ(aff_fn.find("smul.with.overflow"), std::string::npos) << aff_fn;
  EXPECT_EQ(aff_fn.find("sadd.with.overflow"), std::string::npos) << aff_fn;
  EXPECT_EQ(aff_fn.find("i128"), std::string::npos) << aff_fn;
  EXPECT_EQ(fp_fn.find("llvm.fabs"), std::string::npos) << fp_fn;
  EXPECT_EQ(fp_fn.find("+inf"), std::string::npos) << fp_fn;
}

TEST(JitTest,
     G1G3NoLicmEliminatedPreheaderHoistAlign64NoFpClassAndNullMemsetElided) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using VT = ValueType;

  const LambScalar fp_prog{
      {{kInput, 0, 0, {}, VT::kDouble},
       {kInput, 1, 0, {}, VT::kDouble},
       {kBinary, 0, 1, BO::kMultiply, VT::kDouble}},
  };
  ASSERT_TRUE(fp_prog.Valid());

  ZoneMap zm_a, zm_b;
  zm_a.AddDoubleRange(1.0, 250.0, true, false, 131);
  zm_b.AddDoubleRange(0.5, 4.0, true, false, 131);
  const Guard<const ZoneMap*> zm_guards[] = {Guard<const ZoneMap*>{&zm_a},
                                             Guard<const ZoneMap*>{&zm_b}};
  const StageInputGuards guards{.zone_maps = zm_guards};

  IrDumpCapture dump;
  auto k_fp =
      JitInt64Kernels::CompileStage(fp_prog, nullptr, {}, nullptr, &guards);
  ASSERT_TRUE(WarmStage(k_fp));

  alignas(64) std::array<double, 136> a_al{};
  alignas(64) std::array<double, 136> b_al{};
  alignas(64) std::array<int64_t, 136> out_al{};
  for (size_t i = 0; i < 136; ++i) {
    a_al[i] = static_cast<double>((i % 50) + 1) * 1.25;
    b_al[i] = 1.5 + static_cast<double>(i % 4) * 0.25;
  }

  // Test 64B-aligned buffers with output_nulls == nullptr across exact-64
  // multiple (128), non-multiple (131), and short (<64 -> 17) row counts.
  const std::array<LambScalar::Input, 2> in_al{
      {{a_al.data(), nullptr}, {b_al.data(), nullptr}}};
  for (const uint64_t n : {uint64_t{128}, uint64_t{131}, uint64_t{17}}) {
    out_al.fill(0);
    const LambScalar::Output o{in_al.data(), nullptr, out_al.data(), nullptr};
    ASSERT_EQ(k_fp->RunStage(std::span(&o, 1), nullptr, n), n);
    for (uint64_t i = 0; i < n; ++i) {
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(out_al[i]), a_al[i] * b_al[i])
          << n << ":" << i;
    }
  }

  // Test intentionally unaligned (+1 element == 8B offset) buffers so the
  // preheader alignment check routes cleanly to the align-8 fallback.
  const std::array<LambScalar::Input, 2> in_un{
      {{a_al.data() + 1, nullptr}, {b_al.data() + 1, nullptr}}};
  std::array<int64_t, 136> out_un{};
  const LambScalar::Output o_un{in_un.data(), nullptr, out_un.data() + 1,
                                nullptr};
  ASSERT_EQ(k_fp->RunStage(std::span(&o_un, 1), nullptr, 128), 128U);
  for (size_t i = 0; i < 128; ++i) {
    EXPECT_DOUBLE_EQ(std::bit_cast<double>(out_un[i + 1]),
                     a_al[i + 1] * b_al[i + 1])
        << i;
  }

  const auto pres = dump.ReadMatching("tinylamb_scalar_stage-", ".pre.ll");
  const auto opts = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
  ASSERT_EQ(pres.size(), 1U);
  ASSERT_EQ(opts.size(), 1U);
  EXPECT_EQ(pres[0].find("llvm.licm.disable"), std::string::npos);
  EXPECT_EQ(pres[0].find("tinylamb.no_licm"), std::string::npos);
  EXPECT_EQ(pres[0].find("@llvm.memset"), std::string::npos);
  EXPECT_EQ(opts[0].find("@llvm.memset"), std::string::npos);
  EXPECT_EQ(opts[0].find("fast "), std::string::npos);
  EXPECT_EQ(opts[0].find("reassoc"), std::string::npos);
  EXPECT_EQ(opts[0].find("contract"), std::string::npos);
  bool saw_aligned_hot = false;
  for (const auto& blk : ParseIrBlocks(opts[0])) {
    if (blk.label == "simd.hot.b") {
      saw_aligned_hot = blk.body.find("align 64") != std::string::npos ||
                        blk.body.find("align 32") != std::string::npos ||
                        blk.body.find("align 16") != std::string::npos;
    }
  }
  EXPECT_TRUE(saw_aligned_hot) << opts[0];
  EXPECT_NE(pres[0].find("!nofpclass"), std::string::npos) << pres[0];

  // Verify Tier D strips `!nofpclass` cleanly.
  {
    jit_detail::ScopedJitCompileTierForTest tier_d(
        jit_detail::JitCompileTier::kTierD);
    IrDumpCapture dump_d;
    auto k_d =
        JitInt64Kernels::CompileStage(fp_prog, nullptr, {}, nullptr, &guards);
    ASSERT_TRUE(WarmStage(k_d));
    const auto d_irs = dump_d.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_FALSE(d_irs.empty());
    ExpectNoOptionalTierDAttrsInText(d_irs[0], "g1_g3_tier_d");
  }

  // Verify dense group_agg emits zero `llvm.licm.disable` and hoists dense
  // key descriptors in entry.
  {
    IrDumpCapture dump_ga;
    const std::array<JitGroupAggSpec, 2> specs{{
        {JitStageAggKind::kCountStar, false, false, false, 0},
        {JitStageAggKind::kSumInt64, false, false, false, 0},
    }};
    auto k_ga = JitInt64Kernels::CompileGroupedAggStage(specs);
    ASSERT_TRUE(k_ga.has_value());
    AggStateBuf state(k_ga->AggLayout(), 4);
    std::array<uint32_t, 4> dense_gids{0, 1, 2, 3};
    std::vector<int64_t> keys{10, 11, 12, 13};
    std::vector<int64_t> vals{1, 2, 3, 4};
    const std::array<const int64_t*, 2> vptrs{nullptr, vals.data()};
    const std::array<const uint64_t*, 2> nptrs{nullptr, nullptr};
    uint32_t miss_cnt = 0;
    std::array<uint16_t, 4> miss_rows{};
    ASSERT_EQ(k_ga->RunGroupedAggStage({.dense_keys = keys.data(),
                                        .dense_gids = dense_gids.data(),
                                        .dense_base = 10,
                                        .dense_span = 4,
                                        .dense_null_gid = UINT32_MAX,
                                        .miss_rows = miss_rows.data(),
                                        .miss_cap = 4,
                                        .miss_count = &miss_cnt,
                                        .col_vals = vptrs.data(),
                                        .col_nulls = nptrs.data(),
                                        .state_buf = state.data(),
                                        .count = 4}),
              4U);
    EXPECT_EQ(miss_cnt, 0U);
    const auto ga_pres = dump_ga.ReadMatching("tinylamb_group_agg", ".pre.ll");
    ASSERT_FALSE(ga_pres.empty());
    for (const auto& ir : ga_pres) {
      EXPECT_EQ(ir.find("llvm.licm.disable"), std::string::npos);
      EXPECT_EQ(ir.find("tinylamb.no_licm"), std::string::npos);
    }
  }
}

TEST(JitTest, E4ReduceStageSelectionPreservingSimd) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using Agg = JitStageAggKind;
  using BO = BinaryOperation;
  using VT = ValueType;

  // Q6-style expression: price * (1.0 - disc), plus direct SUM(qty),
  // MIN(price), MAX(qty), COUNT(*), and an optional fused filter `qty > 10`.
  const LambScalar rev_expr{
      {{kInput, 0, 0, {}, VT::kDouble},
       {kImm, 0, 0, {}, VT::kDouble},
       {kInput, 1, 0, {}, VT::kDouble},
       {kBinary, 1, 2, BO::kSubtract, VT::kDouble},
       {kBinary, 0, 3, BO::kMultiply, VT::kDouble}},
      {},
      {},
      {},
      {std::bit_cast<int64_t>(1.0)},
  };
  const LambScalar flt_expr{
      {{kInput, 0, 0, {}, VT::kInt64},
       {kImm, 0, 0, {}, VT::kInt64},
       {kBinary, 0, 1, BO::kGreaterThan, VT::kInt64}},
      {},
      {},
      {},
      {10},
  };
  ASSERT_TRUE(rev_expr.Valid());
  ASSERT_TRUE(flt_expr.Valid());

  const std::array<StageAggBinding, 5> aggs{{
      {.spec = {.kind = Agg::kSumDouble, .nullable = true, .needs_count = true},
       .expr_index = 0,
       .root_index = 0},
      {.spec = {.kind = Agg::kSumInt64, .nullable = true, .needs_count = true},
       .expr_index = StageAggBinding::kDirectInput},
      {.spec = {.kind = Agg::kMinDouble, .nullable = true},
       .expr_index = StageAggBinding::kDirectInput},
      {.spec = {.kind = Agg::kMaxInt64, .nullable = true},
       .expr_index = StageAggBinding::kDirectInput},
      {.spec = {.kind = Agg::kCountStar, .needs_count = true},
       .expr_index = StageAggBinding::kDirectInput},
  }};
  const LambScalar* progs[] = {&rev_expr};

  IrDumpCapture dump;
  auto k_nofilt = JitInt64Kernels::CompileReduceStage(aggs, progs, nullptr);
  auto k_filt = JitInt64Kernels::CompileReduceStage(aggs, progs, &flt_expr);
  ASSERT_TRUE(k_nofilt.has_value());
  ASSERT_TRUE(k_filt.has_value());

  constexpr size_t kPhys = 300;
  std::vector<double> price(kPhys), disc(kPhys);
  std::vector<int64_t> qty(kPhys);
  std::vector<uint64_t> price_nulls((kPhys + 63) / 64, 0);
  std::vector<uint64_t> qty_nulls((kPhys + 63) / 64, 0);
  for (size_t i = 0; i < kPhys; ++i) {
    price[i] = (i % 41 == 0) ? 1e35 : (static_cast<double>((i % 97) + 1) * 1.5);
    if (i == 13) price[i] = -0.0;
    disc[i] = static_cast<double>(i % 10) * 0.01;
    qty[i] = static_cast<int64_t>((i % 30) + 1);
    if (i % 19 == 0) price_nulls[i >> 6] |= uint64_t{1} << (i & 63U);
    if (i % 23 == 0) qty_nulls[i >> 6] |= uint64_t{1} << (i & 63U);
  }
  const auto is_null = [](const std::vector<uint64_t>& bm, size_t r) {
    return ((bm[r >> 6] >> (r & 63U)) & 1ULL) != 0ULL;
  };

  std::array<JitGroupAggSpec, 5> agg_specs{};
  for (size_t i = 0; i < aggs.size(); ++i) agg_specs[i] = aggs[i].spec;
  const auto reduce_layout = AggStateLayout::Build(agg_specs);

  auto check_case = [&](const JitInt64Kernels& kernel, bool with_flt,
                        bool with_nulls, const std::vector<uint32_t>& sel) {
    const std::array<LambScalar::Input, 2> rev_in{{
        {price.data(), with_nulls ? price_nulls.data() : nullptr},
        {disc.data(), nullptr},
    }};
    const LambScalar::Input flt_in{qty.data(),
                                   with_nulls ? qty_nulls.data() : nullptr};
    const LambScalar::Input* expr_ins[] = {rev_in.data()};
    const int64_t* expr_lits[] = {nullptr};
    const std::array<const int64_t*, 5> dvals{
        nullptr, qty.data(), reinterpret_cast<const int64_t*>(price.data()),
        qty.data(), nullptr};
    const std::array<const uint64_t*, 5> dnulls{
        nullptr, with_nulls ? qty_nulls.data() : nullptr,
        with_nulls ? price_nulls.data() : nullptr,
        with_nulls ? qty_nulls.data() : nullptr, nullptr};

    AggStateBuf state(reduce_layout, 1);
    ExactF64Sum exact_sum;
    std::array<ExactF64Sum*, 5> exact_ptrs{&exact_sum, nullptr, nullptr,
                                           nullptr, nullptr};
    std::vector<uint64_t> miss_bits(256);
    std::vector<uint16_t> miss_agg(256);
    ExactF64MissBuf miss{miss_bits.data(), miss_agg.data(), 256, 0};

    const uint64_t matched = kernel.RunReduceStage({
        .expr_inputs = expr_ins,
        .expr_literals = expr_lits,
        .direct_vals = dvals.data(),
        .direct_nulls = dnulls.data(),
        .filter_inputs = with_flt ? &flt_in : nullptr,
        .selection = sel.data(),
        .state_buf = state.data(),
        .exact_sums = exact_ptrs.data(),
        .miss_buf = &miss,
        .count = sel.size(),
    });
    ASSERT_NE(matched, UINT64_MAX);

    ExactF64Sum ref_sum;
    int64_t ref_qty = 0;
    double ref_min_p = std::numeric_limits<double>::infinity();
    bool has_min_p = false;
    int64_t ref_max_q = std::numeric_limits<int64_t>::min();
    bool has_max_q = false;
    uint64_t ref_matched = 0;
    for (uint32_t r : sel) {
      if (with_flt && ((with_nulls && is_null(qty_nulls, r)) || qty[r] <= 10)) {
        continue;
      }
      ++ref_matched;
      if (!(with_nulls && is_null(price_nulls, r))) {
        ref_sum.Add(price[r] * (1.0 - disc[r]));
        if (!has_min_p || price[r] < ref_min_p) {
          ref_min_p = price[r];
          has_min_p = true;
        }
      }
      if (!(with_nulls && is_null(qty_nulls, r))) {
        ref_qty += qty[r];
        if (!has_max_q || qty[r] > ref_max_q) {
          ref_max_q = qty[r];
          has_max_q = true;
        }
      }
    }
    EXPECT_EQ(matched, ref_matched);
    EXPECT_EQ(std::bit_cast<uint64_t>(exact_sum.Round()),
              std::bit_cast<uint64_t>(ref_sum.Round()));
    const auto& layout = reduce_layout;
    int64_t got_qty = 0;
    std::memcpy(&got_qty, state.data() + layout.fields[1].value_offset, 8);
    EXPECT_EQ(got_qty, ref_qty);
    if (has_min_p) {
      double got_min = 0.0;
      std::memcpy(&got_min, state.data() + layout.fields[2].value_offset, 8);
      EXPECT_DOUBLE_EQ(got_min, ref_min_p);
    }
    if (has_max_q) {
      int64_t got_max = 0;
      std::memcpy(&got_max, state.data() + layout.fields[3].value_offset, 8);
      EXPECT_EQ(got_max, ref_max_q);
    }
  };

  // Exercise non-multiple-of-8 (131), tiny (<W = 5), and exact-multiple (64)
  // selection vectors with and without NULLs and fused filters.
  std::vector<uint32_t> sel_131, sel_5, sel_64;
  for (size_t i = 0; i < 131; ++i)
    sel_131.push_back(static_cast<uint32_t>(i * 2 + 1));
  for (size_t i = 0; i < 5; ++i)
    sel_5.push_back(static_cast<uint32_t>(i * 11 + 3));
  for (size_t i = 0; i < 64; ++i)
    sel_64.push_back(static_cast<uint32_t>(i * 4));
  for (const auto& sel : {sel_131, sel_5, sel_64}) {
    check_case(*k_nofilt, false, false, sel);
    check_case(*k_nofilt, false, true, sel);
    check_case(*k_filt, true, false, sel);
    check_case(*k_filt, true, true, sel);
  }

  // Verify IR: lazy single-function SIMD selection modules (`_sel` /
  // `_sel_warm`) contain `llvm.masked.gather` and ZERO dense or scalar `_gen`
  // functions.
  const auto irs = dump.ReadMatching("tinylamb_reduce_stage_sel", ".ll");
  ASSERT_GE(irs.size(), 2U);
  for (const auto& ir : irs) {
    EXPECT_NE(ir.find("llvm.masked.gather"), std::string::npos) << ir;
    EXPECT_EQ(ir.find("@tinylamb_reduce_stage_gen"), std::string::npos) << ir;
  }
  EXPECT_TRUE(dump.ReadMatching("tinylamb_reduce_stage_gen", ".ll").empty());
}

TEST(JitTest, B1LikeConstantNullLhsAndLongStringsParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using DK = LambScalar::DerivedKind;
  using VT = ValueType;

  auto append_lit = [](std::vector<int64_t>& frame, size_t slot,
                       std::string_view s) {
    frame[slot] = static_cast<int64_t>(frame.size());
    frame.push_back(static_cast<int64_t>(s.size()));
    const size_t nwords = (s.size() + 7U) / 8U;
    for (size_t w = 0; w < nwords; ++w) {
      int64_t word = 0;
      const size_t n = std::min<size_t>(8U, s.size() - w * 8U);
      std::memcpy(&word, s.data() + w * 8U, n);
      frame.push_back(word);
    }
  };

  // 1. Constant (kFrameSlot) LHS and kNull LHS LIKE must never mis-enter Tier A
  //    columnar StringSlice indexing and must match Tier C0 bit-for-bit.
  const LambScalar const_lhs_like{
      {{kFrameSlot, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 1, 0, {}, VT::kVarChar},
       LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 1, VT::kVarChar),
       {kBinary, 0, 1, BO::kLike, VT::kInt64}},
  };
  const LambScalar null_lhs_like{
      {{kNull, 0, 0, {}, VT::kVarChar},
       {kFrameSlot, 0, 0, {}, VT::kVarChar},
       LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       {kBinary, 0, 1, BO::kLike, VT::kInt64}},
  };
  ASSERT_TRUE(const_lhs_like.Valid());
  ASSERT_TRUE(null_lhs_like.Valid());

  auto k_const = JitInt64Kernels::CompileStage(const_lhs_like);
  auto k_null = JitInt64Kernels::CompileStage(null_lhs_like);
  ASSERT_TRUE(k_const.has_value());
  ASSERT_TRUE(k_null.has_value());

  constexpr size_t kRows = 128;
  std::vector<int64_t> c_frame(
      const_lhs_like.num_frame_slots +
          static_cast<size_t>(const_lhs_like.num_derived) *
              LambScalar::kDerivedSlotWords,
      0);
  append_lit(c_frame, 0, "longer_constant_lhs_value_12345");
  append_lit(c_frame, 1, "longer_constant%12345");
  PopulateLambDerivedFrame(const_lhs_like, c_frame);

  std::vector<int64_t> n_frame(
      null_lhs_like.num_frame_slots +
          static_cast<size_t>(null_lhs_like.num_derived) *
              LambScalar::kDerivedSlotWords,
      0);
  append_lit(n_frame, 0, "prefix%");
  PopulateLambDerivedFrame(null_lhs_like, n_frame);

  LambStageArena arena;
  std::vector<int64_t> out_c(kRows, -1), out_c_c0(kRows, -1);
  std::vector<int64_t> out_n(kRows, -1), out_n_c0(kRows, -1);
  std::vector<uint64_t> nf_c(kRows / 64, 0), nf_c_c0(kRows / 64, 0);
  std::vector<uint64_t> nf_n(kRows / 64, 0), nf_n_c0(kRows / 64, 0);
  const LambScalar::Output oc{nullptr, c_frame.data(), out_c.data(),
                              nf_c.data()};
  const LambScalar::Output oc_c0{nullptr, c_frame.data(), out_c_c0.data(),
                                 nf_c_c0.data()};
  const LambScalar::Output on{nullptr, n_frame.data(), out_n.data(),
                              nf_n.data()};
  const LambScalar::Output on_c0{nullptr, n_frame.data(), out_n_c0.data(),
                                 nf_n_c0.data()};
  const LambScalar* cp[] = {&const_lhs_like};
  const LambScalar* np[] = {&null_lhs_like};

  ASSERT_EQ(k_const->RunStage(std::span(&oc, 1), nullptr, kRows, nullptr,
                              nullptr, nullptr, &arena),
            kRows);
  ASSERT_EQ(RunStageTierC0(cp, nullptr, std::span(&oc_c0, 1), nullptr, 0, kRows,
                           nullptr, nullptr, nullptr, &arena),
            kRows);
  ASSERT_EQ(k_null->RunStage(std::span(&on, 1), nullptr, kRows, nullptr,
                             nullptr, nullptr, &arena),
            kRows);
  ASSERT_EQ(RunStageTierC0(np, nullptr, std::span(&on_c0, 1), nullptr, 0, kRows,
                           nullptr, nullptr, nullptr, &arena),
            kRows);
  EXPECT_EQ(out_c, out_c_c0);
  EXPECT_EQ(nf_c, nf_c_c0);
  EXPECT_EQ(nf_n, nf_n_c0);
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_c[i], 1);
    EXPECT_NE((nf_n[i >> 6] >> (i & 63U)) & 1ULL, 0ULL);
  }

  // 2. >12B pointer-backed strings across Exact, Prefix, Suffix, Contains,
  //    and NOT LIKE must match Tier C0 bit-for-bit.
  const std::array<std::string, 8> pool = {
      "PROMO_LONG_EXACT_MATCH_VALUE",
      "PROMO_LONG_PREFIX_TAIL_99999",
      "HEAD_1234567890_LONG_SUFFIX",
      "AAA_BBB_CCC_NEEDLE_LONG_ZZZ",
      "short_ok",
      "PROMO_LONG_EXACT_MATCH_VALUX",
      "PROMO_LONG_PREFIX_OTHER",
      "NO_MATCH_AT_ALL_LONG_STRING",
  };
  std::vector<StringSlice> slices(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const std::string& s = pool[i % pool.size()];
    slices[i] = s.size() <= StringSlice::kInlineLimit
                    ? StringSlice::MakeInline(s)
                    : StringSlice::MakePointer(s.data(),
                                               static_cast<uint32_t>(s.size()));
  }
  const LambScalar::Input in_col{slices.data(), nullptr};

  const std::array<std::string_view, 4> patterns = {
      "PROMO_LONG_EXACT_MATCH_VALUE",  // >12B Exact
      "PROMO_LONG_PREFIX%",            // >12B Prefix
      "%LONG_SUFFIX",                  // >8B Suffix
      "%NEEDLE_LONG%",                 // >8B Contains
  };
  for (const BO op : {BO::kLike, BO::kNotLike}) {
    const LambScalar prog{
        {{kInput, 0, 0, {}, VT::kVarChar},
         {kFrameSlot, 0, 0, {}, VT::kVarChar},
         LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
         {kBinary, 0, 1, op, VT::kInt64}},
    };
    ASSERT_TRUE(prog.Valid());
    auto kernel = JitInt64Kernels::CompileStage(prog);
    ASSERT_TRUE(kernel.has_value());
    const LambScalar* pp[] = {&prog};
    for (std::string_view pat : patterns) {
      std::vector<int64_t> frame(
          prog.num_frame_slots + static_cast<size_t>(prog.num_derived) *
                                     LambScalar::kDerivedSlotWords,
          0);
      append_lit(frame, 0, pat);
      PopulateLambDerivedFrame(prog, frame);

      std::vector<int64_t> got(kRows, -1), ref(kRows, -1);
      std::vector<uint64_t> gn(kRows / 64, 0), rn(kRows / 64, 0);
      const LambScalar::Output og{&in_col, frame.data(), got.data(), gn.data()};
      const LambScalar::Output orf{&in_col, frame.data(), ref.data(),
                                   rn.data()};
      ASSERT_EQ(kernel->RunStage(std::span(&og, 1), nullptr, kRows, nullptr,
                                 nullptr, nullptr, &arena),
                kRows);
      ASSERT_EQ(RunStageTierC0(pp, nullptr, std::span(&orf, 1), nullptr, 0,
                               kRows, nullptr, nullptr, nullptr, &arena),
                kRows);
      EXPECT_EQ(got, ref) << pat;
      EXPECT_EQ(gn, rn) << pat;
    }
  }
}

TEST(JitTest, StageRegionsCut3CallEscapeCut6VerticalSliceAndCut2Selectivity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;

  auto append_lit = [](std::vector<int64_t>& frame, size_t slot,
                       std::string_view s) {
    frame[slot] = static_cast<int64_t>(frame.size());
    frame.push_back(static_cast<int64_t>(s.size()));
    const size_t nwords = (s.size() + 7U) / 8U;
    for (size_t w = 0; w < nwords; ++w) {
      int64_t word = 0;
      const size_t n = std::min<size_t>(8U, s.size() - w * 8U);
      std::memcpy(&word, s.data() + w * 8U, n);
      frame.push_back(word);
    }
  };

  constexpr size_t kN = 200;
  constexpr size_t kNullWords = (kN + 63U) / 64U;
  std::vector<int64_t> col_a(kN), col_b(kN);
  std::vector<std::string> str_backing(kN);
  std::vector<StringSlice> col_s(kN);
  std::vector<uint64_t> null_a(kNullWords, 0), null_s(kNullWords, 0);
  for (size_t i = 0; i < kN; ++i) {
    col_a[i] = static_cast<int64_t>((i * 13U) % 50U);
    col_b[i] = static_cast<int64_t>(i) - 40;
    str_backing[i] = (i % 3U == 0U)
                         ? ("alpha_123_long_payload_" + std::to_string(i))
                         : ((i % 3U == 1U) ? ("p1_" + std::to_string(i % 9U))
                                           : "zzz_no_match");
    const std::string& s = str_backing[i];
    col_s[i] = s.size() <= StringSlice::kInlineLimit
                   ? StringSlice::MakeInline(s)
                   : StringSlice::MakePointer(s.data(),
                                              static_cast<uint32_t>(s.size()));
    if (i % 19U == 0U) null_a[i >> 6] |= (uint64_t{1} << (i & 63U));
    if (i % 23U == 0U) null_s[i >> 6] |= (uint64_t{1} << (i & 63U));
  }

  // 1. Cut 3 (Opaque / CallEscape fission): filter + 4 pure arithmetic roots +
  //    1 REGEXP_CONTAINS escape root. Must run Region 0 in Tier A SIMD and
  //    Region 1 in isolated CallEscape helper with exact Tier C0 parity.
  {
    LambScalar filter{
        {{kInput, 0, 0, {}, VT::kInt64},
         {kImm, 0, 0, {}, VT::kInt64},
         {kBinary, 0, 1, BO::kGreaterThanEquals, VT::kInt64}},
        {},
        {},
        {},
        {15},
    };
    filter.SyncSlotCounts();
    LambScalar proj;
    proj.code = {
        {kInput, 0, 0, {}, VT::kInt64},
        {kInput, 1, 0, {}, VT::kInt64},
        {kInput, 2, 0, {}, VT::kVarChar},
        {kFrameSlot, 0, 0, {}, VT::kVarChar},
        {kImm, 0, 0, {}, VT::kInt64},
        {kBinary, 0, 1, BO::kAdd, VT::kInt64},
        {kBinary, 0, 4, BO::kMultiply, VT::kInt64},
        {kBinary, 1, 4, BO::kSubtract, VT::kInt64},
        {kBinary, 5, 6, BO::kAdd, VT::kInt64},
        {kCallBuiltin, 2, 3, {}, VT::kInt64, {}, SF::kRegexpContains, 2},
    };
    proj.outputs = {5, 6, 7, 8, 9};
    proj.imm_words = {3};
    proj.SyncSlotCounts();
    ASSERT_TRUE(filter.Valid());
    ASSERT_TRUE(proj.Valid());

    const LambScalar* projs[] = {&proj};
    const size_t in_cols[] = {0, 1, 2};
    StageProgram sp = StageProgram::Build(&filter, projs, in_cols);
    const LambScalar* frames[] = {&filter, &proj};
    PlanStageRegions(sp, frames);
    ASSERT_EQ(sp.regions.size(), 2U);

    auto kernel = JitInt64Kernels::CompileStage(proj, &filter, {}, &sp);
    ASSERT_TRUE(kernel.has_value());

    std::vector<int64_t> pframe(proj.num_frame_slots, 0);
    append_lit(pframe, 0, "^(alpha_123|p1_[0-4])");

    const auto verify_case = [&](bool with_nulls, bool with_sel) {
      std::array<LambScalar::Input, 1> fin{
          LambScalar::Input{col_a.data(), with_nulls ? null_a.data() : nullptr},
      };
      std::array<LambScalar::Input, 3> pin{
          LambScalar::Input{col_a.data(), with_nulls ? null_a.data() : nullptr},
          LambScalar::Input{col_b.data(), nullptr},
          LambScalar::Input{col_s.data(), with_nulls ? null_s.data() : nullptr},
      };
      std::vector<uint32_t> sel;
      size_t run_n = kN;
      if (with_sel) {
        for (uint32_t r = 1; r < kN; r += 2U) sel.push_back(r);
        run_n = sel.size();
      }
      constexpr size_t kRoots = 5;
      std::array<std::vector<int64_t>, kRoots> got, ref;
      std::array<std::vector<uint64_t>, kRoots> gn, rn;
      std::array<LambScalar::Output, kRoots> og{}, orf{};
      for (size_t r = 0; r < kRoots; ++r) {
        got[r].assign(run_n, -77);
        ref[r].assign(run_n, -77);
        gn[r].assign((run_n + 63U) / 64U, 0);
        rn[r].assign((run_n + 63U) / 64U, 0);
        og[r] = {pin.data(), pframe.data(), got[r].data(), gn[r].data()};
        orf[r] = {pin.data(), pframe.data(), ref[r].data(), rn[r].data()};
      }
      std::vector<uint32_t> out_rows_j(run_n, 0), out_rows_c0(run_n, 0);
      LambStageArena arena_j, arena_c0;
      const uint32_t* sel_ptr = with_sel ? sel.data() : nullptr;
      const size_t nj = kernel->RunStage(og, sel_ptr, run_n, fin.data(),
                                         nullptr, out_rows_j.data(), &arena_j);
      const size_t nc0 =
          RunStageTierC0(projs, &filter, orf, sel_ptr, 0, run_n, fin.data(),
                         nullptr, out_rows_c0.data(), &arena_c0);
      ASSERT_NE(nj, SIZE_MAX);
      ASSERT_EQ(nj, nc0);
      out_rows_j.resize(nj);
      out_rows_c0.resize(nc0);
      EXPECT_EQ(out_rows_j, out_rows_c0);
      for (size_t r = 0; r < kRoots; ++r) {
        for (size_t i = 0; i < nj; ++i) {
          const bool jn = ((gn[r][i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
          const bool c0n = ((rn[r][i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
          ASSERT_EQ(jn, c0n) << "root=" << r << " row=" << i;
          if (!jn) {
            EXPECT_EQ(got[r][i], ref[r][i]) << "root=" << r << " row=" << i;
          }
        }
      }
    };
    verify_case(false, false);
    verify_case(true, false);
    verify_case(true, true);

    // Region 0 overflow must abort before Region 1 (ErrorBarrier semantics).
    std::vector<int64_t> ovf_a = col_a;
    ovf_a[30] = std::numeric_limits<int64_t>::max();
    std::array<LambScalar::Input, 1> fin_ovf{
        LambScalar::Input{ovf_a.data(), nullptr}};
    std::array<LambScalar::Input, 3> pin_ovf{
        LambScalar::Input{ovf_a.data(), nullptr},
        LambScalar::Input{col_b.data(), nullptr},
        LambScalar::Input{col_s.data(), nullptr},
    };
    std::array<std::vector<int64_t>, 5> ovf_out;
    std::array<std::vector<uint64_t>, 5> ovf_n;
    std::array<LambScalar::Output, 5> ovf_o{};
    for (size_t r = 0; r < 5; ++r) {
      ovf_out[r].assign(kN, 0);
      ovf_n[r].assign(kNullWords, 0);
      ovf_o[r] = {pin_ovf.data(), pframe.data(), ovf_out[r].data(),
                  ovf_n[r].data()};
    }
    std::vector<uint32_t> ovf_rows(kN, 0);
    LambStageArena ovf_arena;
    EXPECT_EQ(kernel->RunStage(ovf_o, nullptr, kN, fin_ovf.data(), nullptr,
                               ovf_rows.data(), &ovf_arena),
              SIZE_MAX);

    // Region 1 invalid regex must return SIZE_MAX.
    std::vector<int64_t> bad_frame(proj.num_frame_slots, 0);
    append_lit(bad_frame, 0, "[unclosed_regex");
    for (size_t r = 0; r < 5; ++r) {
      ovf_o[r] = {pin_ovf.data(), bad_frame.data(), ovf_out[r].data(),
                  ovf_n[r].data()};
    }
    ovf_a[30] = 20;
    EXPECT_EQ(kernel->RunStage(ovf_o, nullptr, kN, fin_ovf.data(), nullptr,
                               ovf_rows.data(), &ovf_arena),
              SIZE_MAX);
  }

  // 2. Cut 3 unfiltered projection mixing pure i64 roots + arena UPPER(s).
  {
    LambScalar proj;
    proj.code = {
        {kInput, 0, 0, {}, VT::kInt64},
        {kInput, 1, 0, {}, VT::kVarChar},
        {kImm, 0, 0, {}, VT::kInt64},
        {kBinary, 0, 2, BO::kAdd, VT::kInt64},
        {kBinary, 0, 2, BO::kMultiply, VT::kInt64},
        {kCallBuiltin, 1, 0, {}, VT::kVarChar, {}, SF::kUpper, 1},
    };
    proj.outputs = {3, 4, 5};
    proj.imm_words = {5};
    proj.SyncSlotCounts();
    ASSERT_TRUE(proj.Valid());
    const LambScalar* projs[] = {&proj};
    auto kernel = JitInt64Kernels::CompileStage(proj, nullptr);
    ASSERT_TRUE(kernel.has_value());

    std::array<LambScalar::Input, 2> pin{
        LambScalar::Input{col_a.data(), null_a.data()},
        LambScalar::Input{col_s.data(), null_s.data()},
    };
    std::vector<int64_t> g0(kN), g1(kN), gs(kN), r0(kN), r1(kN), rs(kN);
    std::vector<uint64_t> gn0(kNullWords, 0), gn1(kNullWords, 0),
        gns(kNullWords, 0);
    std::vector<uint64_t> rn0(kNullWords, 0), rn1(kNullWords, 0),
        rns(kNullWords, 0);
    const std::array<LambScalar::Output, 3> og{
        LambScalar::Output{pin.data(), nullptr, g0.data(), gn0.data()},
        LambScalar::Output{pin.data(), nullptr, g1.data(), gn1.data()},
        LambScalar::Output{pin.data(), nullptr, gs.data(), gns.data()},
    };
    const std::array<LambScalar::Output, 3> orf{
        LambScalar::Output{pin.data(), nullptr, r0.data(), rn0.data()},
        LambScalar::Output{pin.data(), nullptr, r1.data(), rn1.data()},
        LambScalar::Output{pin.data(), nullptr, rs.data(), rns.data()},
    };
    LambStageArena aj, ac;
    ASSERT_EQ(kernel->RunStage(og, nullptr, kN, nullptr, nullptr, nullptr, &aj),
              kN);
    ASSERT_EQ(RunStageTierC0(projs, nullptr, orf, nullptr, 0, kN, nullptr,
                             nullptr, nullptr, &ac),
              kN);
    EXPECT_EQ(gn0, rn0);
    EXPECT_EQ(gn1, rn1);
    EXPECT_EQ(gns, rns);
    for (size_t i = 0; i < kN; ++i) {
      if (((gn0[i >> 6] >> (i & 63U)) & 1ULL) == 0ULL) {
        EXPECT_EQ(g0[i], r0[i]);
        EXPECT_EQ(g1[i], r1[i]);
      }
      if (((gns[i >> 6] >> (i & 63U)) & 1ULL) == 0ULL) {
        const auto* sg =
            reinterpret_cast<const StringSlice*>(static_cast<uintptr_t>(gs[i]));
        const auto* sr =
            reinterpret_cast<const StringSlice*>(static_cast<uintptr_t>(rs[i]));
        ASSERT_NE(sg, nullptr);
        ASSERT_NE(sr, nullptr);
        EXPECT_EQ(sg->View(), sr->View()) << "row=" << i;
      }
    }
  }

  // 3. Cut 6 (L19 vertical slicing over L1 tiles) + Cut 2 (kSelectivityDrop
  //    tiled compaction & SIMD gather) parity against Tier C0.
  {
    constexpr size_t kWideN = 300;
    constexpr size_t kWideNW = (kWideN + 63U) / 64U;
    std::vector<int64_t> wa(kWideN), wb(kWideN);
    std::vector<uint64_t> wna(kWideNW, 0);
    for (size_t i = 0; i < kWideN; ++i) {
      wa[i] = static_cast<int64_t>((i * 17U) % 100U);
      wb[i] = static_cast<int64_t>(i % 31U) - 10;
      if (i % 13U == 0U) wna[i >> 6] |= (uint64_t{1} << (i & 63U));
    }
    LambScalar filter{
        {{kInput, 0, 0, {}, VT::kInt64},
         {kImm, 0, 0, {}, VT::kInt64},
         {kBinary, 0, 1, BO::kLessThan, VT::kInt64}},
        {},
        {},
        {},
        {15},
    };
    filter.SyncSlotCounts();
    LambScalar wide;
    wide.code.push_back({kInput, 0, 0, {}, VT::kInt64});
    wide.code.push_back({kInput, 1, 0, {}, VT::kInt64});
    for (uint32_t k = 0; k < 8U; ++k) {
      wide.imm_words.push_back(static_cast<int64_t>(k + 2U));
      const uint32_t c_idx = static_cast<uint32_t>(wide.code.size());
      wide.code.push_back({kImm, k, 0, {}, VT::kInt64});
      const uint32_t o_idx = static_cast<uint32_t>(wide.code.size());
      wide.code.push_back({kBinary, k & 1U, c_idx,
                           (k % 2U == 0U) ? BO::kAdd : BO::kMultiply,
                           VT::kInt64});
      wide.outputs.push_back(o_idx);
    }
    wide.SyncSlotCounts();
    ASSERT_TRUE(wide.Valid());

    const LambScalar* wprojs[] = {&wide};
    const size_t wcols[] = {0, 1};
    StageProgram sp = StageProgram::Build(&filter, wprojs, wcols);
    const LambScalar* wframes[] = {&filter, &wide};
    StageOpPlanHint hints[4]{};
    hints[2].heavy_compute = true;
    PlanStageRegions(sp, wframes,
                     {.bytes_per_row = 128U,
                      .filter_selectivity = Estimate<double>(0.10),
                      .op_hints = hints});
    ASSERT_GE(sp.regions.size(), 2U);

    auto kernel = JitInt64Kernels::CompileStage(wide, &filter, {}, &sp);
    ASSERT_TRUE(kernel.has_value());

    std::array<LambScalar::Input, 1> fin{
        LambScalar::Input{wa.data(), wna.data()}};
    std::array<LambScalar::Input, 2> pin{
        LambScalar::Input{wa.data(), wna.data()},
        LambScalar::Input{wb.data(), nullptr},
    };
    std::array<std::vector<int64_t>, 8> got, ref;
    std::array<std::vector<uint64_t>, 8> gn, rn;
    std::array<LambScalar::Output, 8> og{}, orf{};
    for (size_t r = 0; r < 8; ++r) {
      got[r].assign(kWideN, -1);
      ref[r].assign(kWideN, -1);
      gn[r].assign(kWideNW, 0);
      rn[r].assign(kWideNW, 0);
      og[r] = {pin.data(), nullptr, got[r].data(), gn[r].data()};
      orf[r] = {pin.data(), nullptr, ref[r].data(), rn[r].data()};
    }
    std::vector<uint32_t> out_j(kWideN), out_c0(kWideN);
    const size_t nj = kernel->RunStage(og, nullptr, kWideN, fin.data(), nullptr,
                                       out_j.data());
    const size_t nc0 =
        RunStageTierC0(wprojs, &filter, orf, nullptr, 0, kWideN, fin.data(),
                       nullptr, out_c0.data(), nullptr);
    ASSERT_NE(nj, SIZE_MAX);
    ASSERT_EQ(nj, nc0);
    out_j.resize(nj);
    out_c0.resize(nc0);
    EXPECT_EQ(out_j, out_c0);
    for (size_t r = 0; r < 8; ++r) {
      for (size_t i = 0; i < nj; ++i) {
        const bool jn = ((gn[r][i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
        const bool c0n = ((rn[r][i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
        ASSERT_EQ(jn, c0n) << "root=" << r << " row=" << i;
        if (!jn) {
          EXPECT_EQ(got[r][i], ref[r][i]) << "root=" << r << " row=" << i;
        }
      }
    }
  }
}

TEST(JitTest, GroupedAggSoaTinyMidNdvAndDenseKeyUpsertParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  using Kind = JitStageAggKind;

  auto run_grouped_case = [](size_t num_groups, bool use_dense_key,
                             bool inject_oow, bool inject_miss) {
    const std::array<JitGroupAggSpec, 6> specs{{
        {.kind = Kind::kCountStar, .nullable = false, .needs_count = true},
        {.kind = Kind::kSumInt64,
         .meta_kind_byte = 1,
         .nullable = true,
         .needs_count = true},
        {.kind = Kind::kMinInt64,
         .meta_kind_byte = 1,
         .nullable = true,
         .needs_count = false},
        {.kind = Kind::kMaxDouble,
         .meta_kind_byte = 3,
         .nullable = true,
         .needs_count = false},
        {.kind = Kind::kSumDouble,
         .meta_kind_byte = 5,
         .nullable = true,
         .lazy_exact_f64 = false,
         .needs_count = true},
        {.kind = Kind::kSumDouble,
         .meta_kind_byte = 3,
         .nullable = true,
         .lazy_exact_f64 = true,
         .needs_count = false},
    }};
    auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
    ASSERT_TRUE(kernel.has_value());
    const AggStateLayout& layout = kernel->AggLayout();
    ASSERT_GT(layout.record_bytes, 0U);

    constexpr size_t kN = 2107;  // > 2 tiles of 1024 + non-multiple-of-8 tail
    constexpr size_t kNW = (kN + 63U) / 64U;
    std::vector<uint32_t> gids(kN);
    std::vector<int64_t> dkeys(kN);
    std::vector<int64_t> c_i64(kN), c_min(kN), c_maxd(kN), c_sumd(kN),
        c_lazy(kN);
    std::vector<uint64_t> nb_i64(kNW, 0), nb_d(kNW, 0), nb_k(kNW, 0);
    for (size_t i = 0; i < kN; ++i) {
      const uint32_t g = static_cast<uint32_t>((i * 7U + 3U) % num_groups);
      gids[i] = g;
      dkeys[i] = 100 + static_cast<int64_t>(g);
      if (use_dense_key && inject_miss && (i == 17U || i == 1100U)) {
        dkeys[i] = 9999;  // out-of-range miss
      }
      // Large INT64 values on Mid-NDV test Int128 accumulation; moderate on
      // Tiny
      c_i64[i] = (num_groups > 8U) ? ((i % 2U == 0U) ? (int64_t{1} << 58)
                                                     : -(int64_t{1} << 57))
                                   : static_cast<int64_t>(i % 101U) - 50;
      c_min[i] = static_cast<int64_t>((i * 31U) % 500U) - 250;
      const double md =
          (i % 11U == 0U)
              ? -0.0
              : ((i % 11U == 1U) ? 0.0 : (static_cast<double>(i % 19U) - 9.5));
      c_maxd[i] = std::bit_cast<int64_t>(md);
      double sd = (static_cast<double>(i % 97U) + 0.125) * 0.03;
      if (inject_oow && i == 1050U) sd = 1e200;
      if (i % 37U == 0U) sd = -0.0;
      c_sumd[i] = std::bit_cast<int64_t>(sd);
      c_lazy[i] = std::bit_cast<int64_t>(static_cast<double>((i % 17U) + 1U));
      if (i % 13U == 0U) nb_i64[i >> 6] |= (uint64_t{1} << (i & 63U));
      if (i % 17U == 0U) nb_d[i >> 6] |= (uint64_t{1} << (i & 63U));
    }

    std::vector<uint8_t> state(num_groups * layout.record_bytes, 0);
    std::vector<ExactF64Sum> sums(num_groups), ref_sums(num_groups);
    for (size_t g = 0; g < num_groups; ++g) {
      ExactF64Sum* p = &sums[g];
      std::memcpy(state.data() + g * layout.record_bytes +
                      layout.fields[4].value_offset,
                  &p, sizeof(p));
    }
    std::vector<uint32_t> dense_gids(num_groups);
    for (size_t g = 0; g < num_groups; ++g) {
      dense_gids[g] = static_cast<uint32_t>(g);
    }
    const std::array<const int64_t*, 6> col_vals{nullptr,       c_i64.data(),
                                                 c_min.data(),  c_maxd.data(),
                                                 c_sumd.data(), c_lazy.data()};
    const std::array<const uint64_t*, 6> col_nulls{nullptr,       nb_i64.data(),
                                                   nb_i64.data(), nb_d.data(),
                                                   nb_d.data(),   nb_d.data()};

    std::vector<uint16_t> miss_rows(64, 0);
    uint32_t miss_count = 0;
    JitInt64Kernels::GroupedAggStageArgs args{};
    if (use_dense_key) {
      args.dense_keys = dkeys.data();
      args.dense_key_nulls = nb_k.data();
      args.dense_gids = dense_gids.data();
      args.dense_base = 100;
      args.dense_span = num_groups;
      args.dense_null_gid = UINT32_MAX;
      args.miss_rows = miss_rows.data();
      args.miss_cap = static_cast<uint32_t>(miss_rows.size());
      args.miss_count = &miss_count;
    } else {
      args.gids = gids.data();
    }
    args.col_vals = col_vals.data();
    args.col_nulls = col_nulls.data();
    args.state_buf = state.data();
    args.state_bytes = state.size();
    args.count = kN;

    const size_t done = kernel->RunGroupedAggStage(args);
    ASSERT_EQ(done, kN);
    if (use_dense_key && inject_miss) {
      ASSERT_EQ(miss_count, 2U);
      EXPECT_EQ(miss_rows[0], 17U);
      EXPECT_EQ(miss_rows[1], 1100U);
    } else if (use_dense_key) {
      EXPECT_EQ(miss_count, 0U);
    }

    // Scalar reference verification across all groups and all 6 aggregates.
    std::vector<int64_t> ref_cs(num_groups, 0), ref_si_cnt(num_groups, 0),
        ref_min(num_groups, 0), ref_sd_cnt(num_groups, 0);
    std::vector<platform::Int128> ref_si(num_groups, 0);
    std::vector<double> ref_maxd(num_groups, 0.0), ref_lazy(num_groups, 0.0);
    std::vector<bool> has_min(num_groups, false), has_maxd(num_groups, false),
        has_lazy(num_groups, false);
    for (size_t i = 0; i < kN; ++i) {
      if (use_dense_key && inject_miss && (i == 17U || i == 1100U)) continue;
      const uint32_t g = gids[i];
      ++ref_cs[g];
      const bool n_i = ((nb_i64[i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
      const bool n_d = ((nb_d[i >> 6] >> (i & 63U)) & 1ULL) != 0ULL;
      if (!n_i) {
        ++ref_si_cnt[g];
        ref_si[g] += static_cast<platform::Int128>(c_i64[i]);
        if (!has_min[g] || c_min[i] < ref_min[g]) {
          ref_min[g] = c_min[i];
          has_min[g] = true;
        }
      }
      if (!n_d) {
        const double md = std::bit_cast<double>(c_maxd[i]);
        if (!has_maxd[g] || md > ref_maxd[g]) {
          ref_maxd[g] = md;
          has_maxd[g] = true;
        }
        ++ref_sd_cnt[g];
        ASSERT_NE(ExactF64Sum::TryAddBits(&ref_sums[g],
                                          static_cast<uint64_t>(c_sumd[i]), 1),
                  0);
        const double lv = std::bit_cast<double>(c_lazy[i]);
        ref_lazy[g] = has_lazy[g] ? (ref_lazy[g] + lv) : lv;
        has_lazy[g] = true;
      }
    }
    for (size_t g = 0; g < num_groups; ++g) {
      const uint8_t* rec = state.data() + g * layout.record_bytes;
      int64_t got_cs = 0, got_si_cnt = 0, got_min = 0, got_sd_cnt = 0;
      uint64_t got_lo = 0, got_hi = 0;
      double got_maxd = 0.0, got_lazy = 0.0;
      std::memcpy(&got_cs, rec + layout.fields[0].count_offset, sizeof(got_cs));
      std::memcpy(&got_si_cnt, rec + layout.fields[1].count_offset,
                  sizeof(got_si_cnt));
      std::memcpy(&got_lo, rec + layout.fields[1].value_offset, sizeof(got_lo));
      std::memcpy(&got_hi, rec + layout.fields[1].high_offset, sizeof(got_hi));
      std::memcpy(&got_min, rec + layout.fields[2].value_offset,
                  sizeof(got_min));
      std::memcpy(&got_maxd, rec + layout.fields[3].value_offset,
                  sizeof(got_maxd));
      std::memcpy(&got_sd_cnt, rec + layout.fields[4].count_offset,
                  sizeof(got_sd_cnt));
      std::memcpy(&got_lazy, rec + layout.fields[5].value_offset,
                  sizeof(got_lazy));
      const platform::Int128 got_si = static_cast<platform::Int128>(
          (static_cast<platform::UInt128>(got_hi) << 64) |
          static_cast<platform::UInt128>(got_lo));
      EXPECT_EQ(got_cs, ref_cs[g]) << "g=" << g;
      EXPECT_EQ(got_si_cnt, ref_si_cnt[g]) << "g=" << g;
      EXPECT_EQ(got_si, ref_si[g]) << "g=" << g;
      EXPECT_EQ(got_min, ref_min[g]) << "g=" << g;
      EXPECT_EQ(std::bit_cast<uint64_t>(got_maxd),
                std::bit_cast<uint64_t>(ref_maxd[g]))
          << "g=" << g;
      EXPECT_EQ(got_sd_cnt, ref_sd_cnt[g]) << "g=" << g;
      EXPECT_EQ(std::bit_cast<uint64_t>(sums[g].Round()),
                std::bit_cast<uint64_t>(ref_sums[g].Round()))
          << "g=" << g;
      EXPECT_EQ(std::bit_cast<uint64_t>(got_lazy),
                std::bit_cast<uint64_t>(ref_lazy[g]))
          << "g=" << g;
    }
  };

  run_grouped_case(/*num_groups=*/6, /*use_dense_key=*/false,
                   /*inject_oow=*/false, /*inject_miss=*/false);
  run_grouped_case(/*num_groups=*/6, /*use_dense_key=*/false,
                   /*inject_oow=*/true, /*inject_miss=*/false);
  run_grouped_case(/*num_groups=*/64, /*use_dense_key=*/false,
                   /*inject_oow=*/false, /*inject_miss=*/false);
  run_grouped_case(/*num_groups=*/64, /*use_dense_key=*/false,
                   /*inject_oow=*/true, /*inject_miss=*/false);
  run_grouped_case(/*num_groups=*/3, /*use_dense_key=*/true,
                   /*inject_oow=*/false, /*inject_miss=*/false);
  run_grouped_case(/*num_groups=*/3, /*use_dense_key=*/true,
                   /*inject_oow=*/false, /*inject_miss=*/true);
  run_grouped_case(/*num_groups=*/32, /*use_dense_key=*/true,
                   /*inject_oow=*/false, /*inject_miss=*/true);
}

TEST(JitTest,
     F1L15ProbeStarStepMatchesTierC0AcrossLayoutsNullsSelectionAndAnti) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT disabled";
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");

  constexpr size_t kPhys = 320;
  std::vector<int64_t> keys(kPhys);
  std::vector<uint64_t> nulls((kPhys + 63) / 64, 0);
  for (size_t i = 0; i < kPhys; ++i) {
    keys[i] = static_cast<int64_t>((i * 13) % 70) - 5;
    if ((i % 11) == 0) {
      nulls[i >> 6] |= (uint64_t{1} << (i & 63U));
    }
  }
  constexpr size_t kLog = 200;
  std::vector<uint32_t> row_map(kLog);
  for (size_t i = 0; i < kLog; ++i) {
    row_map[i] =
        (i % 17 == 0) ? kNullRowIndex : static_cast<uint32_t>((i * 3) % kPhys);
  }
  std::vector<uint16_t> active;
  for (size_t i = 0; i < kLog; i += 2) {
    active.push_back(static_cast<uint16_t>(i));
  }

  auto check_layout = [&](StageProgram::HtLayout layout, const void* tbl,
                          uint64_t param0, uint64_t param1,
                          const LowProbe::Entry* entries, bool with_build) {
    const auto k = JitHtProbeStage::StarStepKernel(layout);
    ASSERT_TRUE(k.has_value());
    const auto stage = JitHtProbeStage::Acquire(*k);
    ASSERT_TRUE(stage.has_value());
    for (bool use_nulls : {false, true}) {
      for (bool use_map : {false, true}) {
        for (bool use_active : {false, true}) {
          for (bool anti : {false, true}) {
            const size_t cnt =
                use_active ? active.size() : (use_map ? kLog : kPhys);
            std::vector<uint16_t> jit_surv(cnt), c0_surv(cnt);
            std::vector<uint32_t> jit_br(cnt, 0), c0_br(cnt, 0);
            uint32_t* jb = (with_build && !anti) ? jit_br.data() : nullptr;
            uint32_t* cb = (with_build && !anti) ? c0_br.data() : nullptr;

            const size_t jn = stage->ProbeStarStep(
                layout, tbl, param0, param1, entries, keys.data(),
                use_nulls ? nulls.data() : nullptr,
                use_map ? row_map.data() : nullptr,
                use_active ? active.data() : nullptr, cnt, anti,
                jit_surv.data(), jb);
            const size_t cn = ProbeStarStepTierC0(
                layout, tbl, param0, param1, entries, keys.data(),
                use_nulls ? nulls.data() : nullptr,
                use_map ? row_map.data() : nullptr,
                use_active ? active.data() : nullptr, cnt, anti, c0_surv.data(),
                cb);

            ASSERT_EQ(jn, cn);
            jit_surv.resize(jn);
            c0_surv.resize(cn);
            EXPECT_EQ(jit_surv, c0_surv);
            if (with_build && !anti) {
              jit_br.resize(jn);
              c0_br.resize(cn);
              EXPECT_EQ(jit_br, c0_br);
            }
          }
        }
      }
    }
  };

  // FlatAoS16 (both below and above kPrefetchMinMask).
  for (size_t cap : {size_t{128}, size_t{8192}}) {
    const size_t mask = cap - 1;
    std::vector<FlatAoS16Slot> slots(cap);
    std::vector<LowProbe::Entry> entries;
    for (int64_t k = 0; k < 40; k += 2) {
      const size_t eidx = entries.size();
      entries.push_back(LowProbe::Entry{.row = static_cast<size_t>(k * 3 + 7),
                                        .next = FlatAoS16Slot::kEmpty});
      size_t pos =
          static_cast<size_t>(SplitMix64Finalizer(static_cast<uint64_t>(k))) &
          mask;
      while (slots[pos].head != FlatAoS16Slot::kEmpty) {
        pos = (pos + 1) & mask;
      }
      slots[pos] = FlatAoS16Slot{.key = k, .head = eidx};
    }
    check_layout(StageProgram::HtLayout::kFlatAoS16, slots.data(), mask, 0,
                 entries.data(), /*with_build=*/true);
  }

  // DirectArray.
  constexpr int64_t kMinK = -2;
  constexpr uint64_t kSpanM1 = 50;
  std::vector<uint32_t> heads(kSpanM1 + 1,
                              std::numeric_limits<uint32_t>::max());
  for (uint64_t off = 0; off <= kSpanM1; off += 3) {
    heads[off] = static_cast<uint32_t>(off + 100);
  }
  check_layout(StageProgram::HtLayout::kDirectArray, heads.data(),
               static_cast<uint64_t>(kMinK), kSpanM1, nullptr,
               /*with_build=*/true);

  // Bitset.
  std::vector<uint64_t> bits((kSpanM1 + 64) / 64, 0);
  for (uint64_t off = 1; off <= kSpanM1; off += 4) {
    bits[off >> 6] |= (uint64_t{1} << (off & 63U));
  }
  check_layout(StageProgram::HtLayout::kBitset, bits.data(),
               static_cast<uint64_t>(kMinK), kSpanM1, nullptr,
               /*with_build=*/false);

  // Singleton.
  check_layout(StageProgram::HtLayout::kSingleton, nullptr,
               static_cast<uint64_t>(14), 42, nullptr, /*with_build=*/true);
}

TEST(JitTest, PerLayoutLazyHtProbeCompilesOnlyRequestedKernel) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT disabled";
  }
  using K = JitHtProbeStage::Kernel;
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  const auto direct = JitHtProbeStage::Acquire(K::kStarStepDirect);
  ASSERT_TRUE(direct.has_value());
  EXPECT_TRUE(JitHtProbeStage::Lookup(K::kStarStepDirect).has_value());
  for (size_t i = 0; i < JitHtProbeStage::kKernelCount; ++i) {
    const auto k = static_cast<K>(i);
    if (k == K::kStarStepDirect) continue;
    EXPECT_FALSE(JitHtProbeStage::Lookup(k).has_value()) << "k=" << i;
  }

  const int64_t keys[4] = {10, 11, 12, 13};
  const uint32_t heads[4] = {100, UINT32_MAX, 200, UINT32_MAX};
  uint16_t surv[4] = {};
  uint32_t br[4] = {};
  const size_t n = direct->ProbeStarStep(StageProgram::HtLayout::kDirectArray,
                                         heads, 10, 3, nullptr, keys, nullptr,
                                         nullptr, nullptr, 4, false, surv, br);
  ASSERT_EQ(n, 2U);
  EXPECT_EQ(surv[0], 0U);
  EXPECT_EQ(br[0], 100U);
  EXPECT_EQ(surv[1], 2U);
  EXPECT_EQ(br[1], 200U);
}

TEST(JitTest, C3EncodedDomainAllSixReadKindsAndCodecStageFourWayParity) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT disabled";
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const auto codec = JitEncodedCodecStage::Acquire();
  ASSERT_TRUE(codec.has_value());

  // 1. Dictionary bitset filter (u8 narrow-lane SIMD, u16, u32) + corrupt code
  //    check + selection + null bitmap.
  constexpr size_t kN = 300;
  std::vector<uint8_t> codes8(kN);
  std::vector<uint16_t> codes16(kN);
  std::vector<uint32_t> codes32(kN);
  std::vector<uint64_t> nulls((kN + 63) / 64, 0);
  std::vector<uint32_t> sel;
  for (size_t i = 0; i < kN; ++i) {
    const uint32_t c = static_cast<uint32_t>((i * 7) % 120);
    codes8[i] = static_cast<uint8_t>(c);
    codes16[i] = static_cast<uint16_t>(c);
    codes32[i] = c;
    if ((i % 13) == 0) nulls[i >> 6] |= (uint64_t{1} << (i & 63U));
    if ((i % 3) != 0) sel.push_back(static_cast<uint32_t>(i));
  }
  sel[5] = kNullRowIndex;
  std::array<uint8_t, 32> bitset{};
  for (uint32_t c = 0; c < 120; c += 5) {
    bitset[c >> 3U] |= static_cast<uint8_t>(1U << (c & 7U));
  }
  for (uint8_t cb : {uint8_t{1}, uint8_t{2}, uint8_t{4}}) {
    const void* ptr =
        cb == 1 ? static_cast<const void*>(codes8.data())
                : (cb == 2 ? static_cast<const void*>(codes16.data())
                           : static_cast<const void*>(codes32.data()));
    for (bool use_sel : {false, true}) {
      const size_t cnt = use_sel ? sel.size() : kN;
      std::vector<uint32_t> jr(cnt), cr(cnt);
      const size_t jn = codec->FilterDictCodes(
          cb, ptr, nulls.data(), use_sel ? sel.data() : nullptr, bitset.data(),
          120, cnt, jr.data());
      const size_t cn = FilterDictCodesTierC0(
          cb, ptr, nulls.data(), use_sel ? sel.data() : nullptr, bitset.data(),
          120, cnt, cr.data());
      ASSERT_EQ(jn, cn);
      jr.resize(jn);
      cr.resize(cn);
      EXPECT_EQ(jr, cr);
    }
  }
  // Corrupt code detection (non-null row >= dict_size returns SIZE_MAX).
  codes8[1] = 200;
  std::vector<uint32_t> bad_out(kN);
  EXPECT_EQ(codec->FilterDictCodes(1, codes8.data(), nulls.data(), nullptr,
                                   bitset.data(), 120, kN, bad_out.data()),
            SIZE_MAX);
  codes8[1] = 7;

  // 2. Dictionary-domain join probe (u8/u16/u32, direct + remap, anti).
  std::vector<uint32_t> remap(120, std::numeric_limits<uint32_t>::max());
  std::vector<uint32_t> heads(60, std::numeric_limits<uint32_t>::max());
  for (uint32_t c = 0; c < 120; ++c) {
    if (c % 2 == 0) remap[c] = c / 2;
  }
  for (uint32_t b = 0; b < 60; b += 3) heads[b] = b + 500;
  for (bool anti : {false, true}) {
    std::vector<uint32_t> jp(kN), jh(kN), cp(kN), ch(kN);
    const size_t jn = codec->ProbeDictCodes(
        1, codes8.data(), nulls.data(), nullptr, remap.data(), 120,
        heads.data(), 60, 0, kN, anti, jp.data(), anti ? nullptr : jh.data());
    const size_t cn = ProbeDictCodesTierC0(
        1, codes8.data(), nulls.data(), nullptr, remap.data(), 120,
        heads.data(), 60, 0, kN, anti, cp.data(), anti ? nullptr : ch.data());
    ASSERT_EQ(jn, cn);
    jp.resize(jn);
    cp.resize(cn);
    EXPECT_EQ(jp, cp);
    if (!anti) {
      jh.resize(jn);
      ch.resize(cn);
      EXPECT_EQ(jh, ch);
    }
  }

  // 3. FastLanes 1024-value SIMD FOR unpack across narrow/32/wide bit widths.
  for (uint8_t bw : {uint8_t{0}, uint8_t{5}, uint8_t{13}, uint8_t{32},
                     uint8_t{41}, uint8_t{64}}) {
    std::vector<uint64_t> deltas(1024);
    const uint64_t mask =
        bw == 64 ? ~uint64_t{0} : (bw == 0 ? 0ULL : ((1ULL << bw) - 1ULL));
    for (size_t i = 0; i < 1024; ++i) {
      deltas[i] = (static_cast<uint64_t>(i * 97 + 13) & mask);
    }
    std::vector<uint8_t> packed(
        std::max<size_t>(1, fastlanes::TileByteSize(bw)));
    if (bw > 0) fastlanes::PackTile1024U64(deltas.data(), bw, packed.data());
    std::vector<int64_t> out(250);
    codec->UnpackFastLanesForI64(packed.data(), bw, 16, 1000, 7, 250,
                                 out.data());
    for (size_t i = 0; i < 250; ++i) {
      EXPECT_EQ(out[i], static_cast<int64_t>(1000 + deltas[16 + i] * 7))
          << "bw=" << int(bw) << " i=" << i;
    }
  }

  // 4. Schedule-late kRowRef gather (u32/u64 refs, null refs, kNullRowIndex,
  //    target nulls).
  std::vector<uint64_t> tgt(100);
  std::vector<uint64_t> tnulls(2, 0);
  for (size_t i = 0; i < 100; ++i) {
    tgt[i] = i * 100 + 7;
    if (i % 9 == 0) tnulls[i >> 6] |= (uint64_t{1} << (i & 63U));
  }
  std::vector<uint32_t> refs32(kN);
  for (size_t i = 0; i < kN; ++i) {
    refs32[i] = (i % 19 == 0) ? kNullRowIndex : static_cast<uint32_t>(i % 100);
  }
  std::vector<uint64_t> jv(sel.size()), jn_bm((sel.size() + 63) / 64, 0);
  std::vector<uint64_t> cv(sel.size()), cn_bm((sel.size() + 63) / 64, 0);
  codec->GatherRowRefFixed8(4, refs32.data(), nulls.data(), sel.data(),
                            tgt.data(), tnulls.data(), tgt.size(), sel.size(),
                            jv.data(), jn_bm.data());
  GatherRowRefFixed8TierC0(4, refs32.data(), nulls.data(), sel.data(),
                           tgt.data(), tnulls.data(), tgt.size(), sel.size(),
                           cv.data(), cn_bm.data());
  EXPECT_EQ(jv, cv);
  EXPECT_EQ(jn_bm, cn_bm);

  // 5. JitEncodedStage across ALL 6 canonical read kinds (Flat, Const, Dict,
  //    Rle, ForBp-FastLanes, RowRef) in both Tier B and Tier D vs Tier C0.
  constexpr size_t kRows = 256;
  std::vector<int64_t> flat_v(kRows);
  std::vector<uint64_t> fl_deltas(1024);
  for (size_t i = 0; i < kRows; ++i) {
    flat_v[i] = static_cast<int64_t>(i % 40);
    fl_deltas[i] = i % 31;
  }
  std::vector<uint8_t> fl_packed(fastlanes::TileByteSize(5));
  fastlanes::PackTile1024U64(fl_deltas.data(), 5, fl_packed.data());
  std::vector<int64_t> dict_vals(120);
  for (size_t i = 0; i < 120; ++i) dict_vals[i] = static_cast<int64_t>(i * 3);
  std::vector<int64_t> rle_vals{10, 25, 5, 40};
  std::vector<uint32_t> rle_ends{64, 128, 192, 256};
  const uint64_t rle_null_bm = uint64_t{1} << 2U;  // run 2 is NULL.

  // Program: (c_flat >= 10) AND (c_forbp < 250) AND (c_const = 7) AND
  //          (c_dict > 30) AND (c_rle >= 10) AND (c_rowref >= 200)
  // Exercises all 6 encodings + S1/S2 schedule-late kRowRef/kDict ordering!
  LambScalar flt;
  auto push = [&](LambScalar::Inst ins) {
    const auto id = static_cast<uint32_t>(flt.code.size());
    flt.code.push_back(ins);
    return id;
  };
  using K = LambScalar::Kind;
  using BO = BinaryOperation;
  const uint32_t i_flat = push({K::kInput, 0, 0, BO::kAdd, ValueType::kInt64});
  const uint32_t i_for = push({K::kInput, 1, 0, BO::kAdd, ValueType::kInt64});
  const uint32_t i_cst = push({K::kInput, 2, 0, BO::kAdd, ValueType::kInt64});
  const uint32_t i_dict = push({K::kInput, 3, 0, BO::kAdd, ValueType::kInt64});
  const uint32_t i_rle = push({K::kInput, 4, 0, BO::kAdd, ValueType::kInt64});
  const uint32_t i_rref = push({K::kInput, 5, 0, BO::kAdd, ValueType::kInt64});
  auto imm = [&](int64_t v) {
    const auto widx = static_cast<uint32_t>(flt.imm_words.size());
    flt.imm_words.push_back(v);
    return push({K::kImm, widx, 0, BO::kAdd, ValueType::kInt64});
  };
  const uint32_t p0 = push(
      {K::kBinary, i_flat, imm(10), BO::kGreaterThanEquals, ValueType::kInt64});
  const uint32_t p1 =
      push({K::kBinary, i_for, imm(250), BO::kLessThan, ValueType::kInt64});
  const uint32_t p2 =
      push({K::kBinary, i_cst, imm(7), BO::kEquals, ValueType::kInt64});
  const uint32_t p3 =
      push({K::kBinary, i_dict, imm(30), BO::kGreaterThan, ValueType::kInt64});
  const uint32_t p4 = push(
      {K::kBinary, i_rle, imm(10), BO::kGreaterThanEquals, ValueType::kInt64});
  const uint32_t p5 = push({K::kBinary, i_rref, imm(200),
                            BO::kGreaterThanEquals, ValueType::kInt64});
  const uint32_t a0 = push({K::kBinary, p0, p1, BO::kAnd, ValueType::kInt64});
  const uint32_t a1 = push({K::kBinary, a0, p2, BO::kAnd, ValueType::kInt64});
  const uint32_t a2 = push({K::kBinary, a1, p3, BO::kAnd, ValueType::kInt64});
  const uint32_t a3 = push({K::kBinary, a2, p4, BO::kAnd, ValueType::kInt64});
  (void)push({K::kBinary, a3, p5, BO::kAnd, ValueType::kInt64});
  flt.SyncSlotCounts();

  using EK = StageProgram::EncodedReadKind;
  std::vector<StageProgram::EncodedReadSpec> specs{
      {.kind = EK::kFlat, .width_spec = 8},
      {.kind = EK::kForBp, .width_spec = 5, .fastlanes = true},
      {.kind = EK::kConst, .width_spec = 8},
      {.kind = EK::kDict, .width_spec = 1, .has_nulls = true},
      {.kind = EK::kRle, .width_spec = 8, .has_nulls = true},
      {.kind = EK::kRowRef, .width_spec = 4, .has_nulls = true},
  };
  std::vector<EncodedColRuntime> cols{
      {.data = flat_v.data(), .phys_rows = kRows},
      {.data = fl_packed.data(),
       .param0 = 100,
       .param1 = 10,
       .first_row = 0,
       .phys_rows = kRows},
      {.param0 = 7, .phys_rows = kRows},
      {.data = codes8.data(),
       .null_bm = nulls.data(),
       .aux_ptr = dict_vals.data(),
       .param1 = 120,
       .phys_rows = kRows},
      {.data = rle_vals.data(),
       .null_bm = &rle_null_bm,
       .aux_ptr = rle_ends.data(),
       .param1 = 4,
       .phys_rows = kRows},
      {.data = refs32.data(),
       .null_bm = nulls.data(),
       .aux_ptr = tgt.data(),
       .aux_null_bm = tnulls.data(),
       .param1 = tgt.size(),
       .phys_rows = kRows},
  };

  for (const char* tier_str : {"B", "D"}) {
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier_str);
    const auto stg = JitEncodedStage::Compile(flt, specs, /*is_filter=*/true);
    ASSERT_TRUE(stg.has_value()) << "tier=" << tier_str;
    for (bool use_sel : {false, true}) {
      const size_t cnt = use_sel ? 120U : kRows;
      std::vector<uint32_t> jr(cnt), cr(cnt);
      size_t jn = 0, cn = 0;
      ASSERT_TRUE(stg->Run(cols, nullptr, use_sel ? sel.data() : nullptr, cnt,
                           jr.data(), nullptr, nullptr, &jn));
      ASSERT_TRUE(ExecuteEncodedStageTierC0(
          flt, specs, cols, nullptr, use_sel ? sel.data() : nullptr, cnt, true,
          cr.data(), nullptr, nullptr, &cn));
      ASSERT_EQ(jn, cn) << "tier=" << tier_str << " sel=" << use_sel;
      jr.resize(jn);
      cr.resize(cn);
      EXPECT_EQ(jr, cr) << "tier=" << tier_str << " sel=" << use_sel;
      EXPECT_GT(jn, 0U);
    }
  }

  // 6. FastLanes ForBp + Flat SIMD projection (`c_flat + c_forbp`) + single-RLE
  //    run-level projection + kInRange + kFrameSlot vs Tier C0.
  LambScalar add_prog({{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
                       {K::kInput, 1, 0, BO::kAdd, ValueType::kInt64},
                       {K::kBinary, 0, 1, BO::kAdd, ValueType::kInt64}});
  const std::vector<StageProgram::EncodedReadSpec> simd_specs{specs[0],
                                                              specs[1]};
  const std::vector<EncodedColRuntime> simd_cols{cols[0], cols[1]};
  const auto simd_proj =
      JitEncodedStage::Compile(add_prog, simd_specs, /*is_filter=*/false);
  ASSERT_TRUE(simd_proj.has_value());
  std::vector<uint64_t> pv(kRows), pn(4, 0), cv2(kRows), cn2(4, 0);
  size_t pn_cnt = 0, cn_cnt = 0;
  ASSERT_TRUE(simd_proj->Run(simd_cols, nullptr, nullptr, kRows, nullptr,
                             pv.data(), pn.data(), &pn_cnt));
  ASSERT_TRUE(ExecuteEncodedStageTierC0(add_prog, simd_specs, simd_cols,
                                        nullptr, nullptr, kRows, false, nullptr,
                                        cv2.data(), cn2.data(), &cn_cnt));
  EXPECT_EQ(pn_cnt, cn_cnt);
  EXPECT_EQ(pv, cv2);
  EXPECT_EQ(pn, cn2);

  // Single-RLE projection (`c_rle * literal[0]`).
  LambScalar rle_prog({{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
                       {K::kFrameSlot, 0, 0, BO::kAdd, ValueType::kInt64},
                       {K::kBinary, 0, 1, BO::kMultiply, ValueType::kInt64}});
  const int64_t lit_factor = 3;
  const auto rle_proj =
      JitEncodedStage::Compile(rle_prog, std::span(&specs[4], 1), false);
  ASSERT_TRUE(rle_proj.has_value());
  ASSERT_TRUE(rle_proj->Run(std::span(&cols[4], 1), &lit_factor, nullptr, kRows,
                            nullptr, pv.data(), pn.data(), &pn_cnt));
  ASSERT_TRUE(ExecuteEncodedStageTierC0(
      rle_prog, std::span(&specs[4], 1), std::span(&cols[4], 1), &lit_factor,
      nullptr, kRows, false, nullptr, cv2.data(), cn2.data(), &cn_cnt));
  EXPECT_EQ(pn_cnt, cn_cnt);
  EXPECT_EQ(pv, cv2);
  EXPECT_EQ(pn, cn2);

  // kInRange (half-open lo < x <= hi) over FastLanes ForBp SIMD path.
  LambScalar ir_prog(
      {{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
       {K::kImm, 0, 0, BO::kAdd, ValueType::kInt64},
       {K::kImm, 1, 0, BO::kAdd, ValueType::kInt64},
       LambScalar::Inst::MakeInRange(0, 0, LambScalar::kInRangeHiInclusive)},
      {}, {}, {1, 2}, {150, 300});
  const auto ir_flt =
      JitEncodedStage::Compile(ir_prog, std::span(&specs[1], 1), true);
  ASSERT_TRUE(ir_flt.has_value());
  std::vector<uint32_t> jr_ir(kRows), cr_ir(kRows);
  size_t jn_ir = 0, cn_ir = 0;
  ASSERT_TRUE(ir_flt->Run(std::span(&cols[1], 1), nullptr, nullptr, kRows,
                          jr_ir.data(), nullptr, nullptr, &jn_ir));
  ASSERT_TRUE(ExecuteEncodedStageTierC0(
      ir_prog, std::span(&specs[1], 1), std::span(&cols[1], 1), nullptr,
      nullptr, kRows, true, cr_ir.data(), nullptr, nullptr, &cn_ir));
  ASSERT_EQ(jn_ir, cn_ir);
  jr_ir.resize(jn_ir);
  cr_ir.resize(cn_ir);
  EXPECT_EQ(jr_ir, cr_ir);
  EXPECT_GT(jn_ir, 0U);
}

TEST(JitTest, C4NarrowWidthSimdI8I16I32FourWayParityAndGuardFallbacks) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  using K = LambScalar::Kind;
  using BO = BinaryOperation;
  using EK = StageProgram::EncodedReadKind;
  constexpr size_t kRows =
      259;  // Non-multiple of 64 to exercise vector + tail.

  // 1. Unsigned i8 narrow SIMD (`ForBp bw=8`, base=0, stride=1) filter +
  //    projection (`x >= 20 AND x <= 200`), plus runtime out-of-range fallback
  //    (base=300) checking exact 4-way parity with Tier C0 & Tier D.
  {
    std::vector<uint8_t> d8(kRows);
    for (size_t i = 0; i < kRows; ++i) d8[i] = static_cast<uint8_t>(i % 251U);
    StageProgram::EncodedReadSpec sp{.kind = EK::kForBp, .width_spec = 8};
    LambScalar prog(
        {{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
         {K::kFrameSlot, 0, 0, BO::kAdd, ValueType::kInt64},
         {K::kFrameSlot, 1, 0, BO::kAdd, ValueType::kInt64},
         LambScalar::Inst::MakeInRange(0, 0,
                                       LambScalar::kInRangeLoInclusive |
                                           LambScalar::kInRangeHiInclusive)},
        {}, {}, {1, 2});
    prog.SyncSlotCounts();

    IrDumpCapture dump;
    const auto jit_flt =
        JitEncodedStage::Compile(prog, std::span(&sp, 1), true);
    ASSERT_TRUE(jit_flt.has_value());
    const auto irs = dump.ReadMatching("tinylamb_encoded_stage-", ".ll");
    ASSERT_FALSE(irs.empty());
    EXPECT_TRUE(irs.back().find(" x i8>") != std::string::npos) << irs.back();

    // Case A: in-range [0, 255] -> narrow <64/32/16 x i8> path.
    // Case B: out-of-range base=300 -> O(1) guard falls back to wide SIMD.
    for (int64_t base : {int64_t{0}, int64_t{300}}) {
      const int64_t lits[2] = {base + 20, base + 200};
      EncodedColRuntime col{
          .data = d8.data(), .param0 = base, .param1 = 1, .phys_rows = kRows};
      std::vector<uint32_t> jr(kRows), cr(kRows);
      size_t jn = 0, cn = 0;
      ASSERT_TRUE(jit_flt->Run(std::span(&col, 1), lits, nullptr, kRows,
                               jr.data(), nullptr, nullptr, &jn));
      ASSERT_TRUE(ExecuteEncodedStageTierC0(
          prog, std::span(&sp, 1), std::span(&col, 1), lits, nullptr, kRows,
          true, cr.data(), nullptr, nullptr, &cn));
      ASSERT_EQ(jn, cn);
      jr.resize(jn);
      cr.resize(cn);
      EXPECT_EQ(jr, cr);
      EXPECT_GT(jn, 0U);
    }
  }

  // 2. Signed i16 narrow SIMD (`ForBp bw=8`, base=100, stride=10, add/sub
  //    projection `x + 50`) with <32/16/8 x i16> in-loop, widening only at
  //    store.
  {
    std::vector<uint8_t> d8(kRows);
    for (size_t i = 0; i < kRows; ++i) d8[i] = static_cast<uint8_t>(i % 200U);
    StageProgram::EncodedReadSpec sp{.kind = EK::kForBp, .width_spec = 8};
    LambScalar prog({{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
                     {K::kImm, 0, 0, BO::kAdd, ValueType::kInt64},
                     {K::kBinary, 0, 1, BO::kAdd, ValueType::kInt64}},
                    {}, {}, {}, {50});
    prog.SyncSlotCounts();

    IrDumpCapture dump;
    const auto jit_proj =
        JitEncodedStage::Compile(prog, std::span(&sp, 1), false);
    ASSERT_TRUE(jit_proj.has_value());
    const auto irs = dump.ReadMatching("tinylamb_encoded_stage-", ".ll");
    ASSERT_FALSE(irs.empty());
    EXPECT_TRUE(irs.back().find(" x i16>") != std::string::npos) << irs.back();

    EncodedColRuntime col{
        .data = d8.data(), .param0 = 100, .param1 = 10, .phys_rows = kRows};
    std::vector<uint64_t> jv(kRows), jn_bm((kRows + 63) / 64, 0);
    std::vector<uint64_t> cv(kRows), cn_bm((kRows + 63) / 64, 0);
    size_t jn = 0, cn = 0;
    ASSERT_TRUE(jit_proj->Run(std::span(&col, 1), nullptr, nullptr, kRows,
                              nullptr, jv.data(), jn_bm.data(), &jn));
    ASSERT_TRUE(ExecuteEncodedStageTierC0(
        prog, std::span(&sp, 1), std::span(&col, 1), nullptr, nullptr, kRows,
        false, nullptr, cv.data(), cn_bm.data(), &cn));
    EXPECT_EQ(jn, cn);
    EXPECT_EQ(jv, cv);
    EXPECT_EQ(jn_bm, cn_bm);
  }

  // 3. FastLanes ForBp (`bw=17`, signed i32 `<16/8/4 x i32>` narrow SIMD).
  {
    std::vector<uint64_t> deltas(1024, 0);
    for (size_t i = 0; i < kRows; ++i) deltas[i] = (i * 997U) % 100000U;
    std::vector<uint8_t> packed(fastlanes::TileByteSize(17));
    fastlanes::PackTile1024U64(deltas.data(), 17, packed.data());
    StageProgram::EncodedReadSpec sp{
        .kind = EK::kForBp, .width_spec = 17, .fastlanes = true};
    LambScalar prog({{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
                     {K::kImm, 0, 0, BO::kAdd, ValueType::kInt64},
                     {K::kBinary, 0, 1, BO::kGreaterThan, ValueType::kInt64}},
                    {}, {}, {}, {50000});
    prog.SyncSlotCounts();

    IrDumpCapture dump;
    const auto jit_fl = JitEncodedStage::Compile(prog, std::span(&sp, 1), true);
    ASSERT_TRUE(jit_fl.has_value());
    const auto irs = dump.ReadMatching("tinylamb_encoded_stage-", ".ll");
    ASSERT_FALSE(irs.empty());
    EXPECT_TRUE(irs.back().find(" x i32>") != std::string::npos) << irs.back();

    EncodedColRuntime col{.data = packed.data(),
                          .param0 = -10000,
                          .param1 = 1,
                          .phys_rows = kRows};
    std::vector<uint32_t> jr(kRows), cr(kRows);
    size_t jn = 0, cn = 0;
    ASSERT_TRUE(jit_fl->Run(std::span(&col, 1), nullptr, nullptr, kRows,
                            jr.data(), nullptr, nullptr, &jn));
    ASSERT_TRUE(ExecuteEncodedStageTierC0(
        prog, std::span(&sp, 1), std::span(&col, 1), nullptr, nullptr, kRows,
        true, cr.data(), nullptr, nullptr, &cn));
    ASSERT_EQ(jn, cn);
    jr.resize(jn);
    cr.resize(cn);
    EXPECT_EQ(jr, cr);
    EXPECT_GT(jn, 0U);
  }

  // 4. Flat G2 ZoneMap-guarded selection filter (`x >= lo AND x <= hi`,
  //    ZoneMap proves x in [-100, 100] -> `<64/32/16 x i8>` in `EmitStage`) +
  //    runtime out-of-range literal replay fallback!
  {
    LambScalar prog(
        {{K::kInput, 0, 0, BO::kAdd, ValueType::kInt64},
         {K::kFrameSlot, 0, 0, BO::kAdd, ValueType::kInt64},
         {K::kFrameSlot, 1, 0, BO::kAdd, ValueType::kInt64},
         LambScalar::Inst::MakeInRange(0, 0,
                                       LambScalar::kInRangeLoInclusive |
                                           LambScalar::kInRangeHiInclusive)},
        {}, {}, {1, 2});
    prog.SyncSlotCounts();
    ZoneMap zm;
    zm.AddIntRange(-100, 100, kRows);
    const std::array<Guard<const ZoneMap*>, 1> zms{Guard<const ZoneMap*>{&zm}};
    const std::array<Proven<bool>, 1> nn{Proven<bool>{true}};
    const std::array<int64_t, 2> init_lits{-50, 50};
    const StageInputGuards guards{
        .zone_maps = zms, .not_null = nn, .frame_literals = init_lits};

    IrDumpCapture dump;
    auto kernel = JitInt64Kernels::CompileSelection(prog, {}, nullptr, &guards);
    ASSERT_TRUE(WarmStage(kernel));
    const auto irs = dump.ReadMatching("tinylamb_scalar_stage-", ".ll");
    ASSERT_FALSE(irs.empty());
    EXPECT_TRUE(irs.back().find(" x i8>") != std::string::npos) << irs.back();

    std::vector<int64_t> data(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      data[i] = static_cast<int64_t>(i % 201U) - 100;
    }
    const LambScalar::Input in{data.data(), nullptr};
    // Both in-range [-50, 50] (narrow i8 path) and out-of-range [-500, 500]
    // (runtime guard fallback to wide i64 path) must match exact semantics.
    for (auto [lo, hi] : std::vector<std::pair<int64_t, int64_t>>{
             {-50, 50}, {-500, 500}, {50, 200}}) {
      const int64_t lits[2] = {lo, hi};
      std::vector<uint32_t> got(kRows);
      const size_t n =
          kernel->RunSelection(&in, lits, nullptr, kRows, got.data());
      std::vector<uint32_t> want;
      for (uint32_t i = 0; i < kRows; ++i) {
        if (data[i] >= lo && data[i] <= hi) want.push_back(i);
      }
      got.resize(n);
      EXPECT_EQ(got, want) << "lo=" << lo << " hi=" << hi;
    }
  }

  // 5. Narrow u16 & u32 dictionary SIMD filter (`FilterDictCodes`) + OOB guard.
  {
    const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
    const auto codec = JitEncodedCodecStage::Acquire();
    ASSERT_TRUE(codec.has_value());
    std::vector<uint16_t> c16(kRows);
    std::vector<uint32_t> c32(kRows);
    std::vector<uint64_t> nbm((kRows + 63) / 64, 0);
    std::array<uint8_t, 64> bs{};
    for (uint32_t k = 0; k < 512; k += 5) {
      bs[k >> 3U] |= static_cast<uint8_t>(1U << (k & 7U));
    }
    for (size_t i = 0; i < kRows; ++i) {
      c16[i] = static_cast<uint16_t>(i % 500U);
      c32[i] = static_cast<uint32_t>(i % 500U);
      if ((i % 19U) == 0U) nbm[i >> 6U] |= (uint64_t{1} << (i & 63U));
    }
    std::vector<uint32_t> r16(kRows), r32(kRows), ref16(kRows), ref32(kRows);
    const size_t n16 = codec->FilterDictCodes(
        2, c16.data(), nbm.data(), nullptr, bs.data(), 512, kRows, r16.data());
    const size_t n32 = codec->FilterDictCodes(
        4, c32.data(), nbm.data(), nullptr, bs.data(), 512, kRows, r32.data());
    const size_t e16 =
        FilterDictCodesTierC0(2, c16.data(), nbm.data(), nullptr, bs.data(),
                              512, kRows, ref16.data());
    const size_t e32 =
        FilterDictCodesTierC0(4, c32.data(), nbm.data(), nullptr, bs.data(),
                              512, kRows, ref32.data());
    r16.resize(n16);
    ref16.resize(e16);
    r32.resize(n32);
    ref32.resize(e32);
    EXPECT_EQ(r16, ref16);
    EXPECT_EQ(r32, ref32);
    EXPECT_GT(n16, 0U);
    // OOB code on non-null lane must return SIZE_MAX.
    c16[17] = 600;
    EXPECT_EQ(codec->FilterDictCodes(2, c16.data(), nbm.data(), nullptr,
                                     bs.data(), 512, kRows, r16.data()),
              SIZE_MAX);
  }
}

TEST(JitTest, F5K6CompiledWindowStageAndSimdSortNormFourWayParity) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");

  // 1. JitWindowStage (Tier A, Tier B, and Tier D) vs Tier C0 reference across:
  //    - ComputeBoundaryMask (cmp_width 0, 1, 8 contiguous & indexed, 9, 16,
  //      23, 40)
  //    - EvalRank (ROW_NUMBER / RANK / DENSE_RANK / whole COUNT(*), multi-part
  //      and single-part with continuation + small chunking)
  //    - EvalNav (LAG / LEAD, int64 & double incl. -0.0/NaN, NULLs, defaults)
  //    - EvalFixedRowsInvertible (COUNT/SUM/AVG across negative/straddling/
  //      positive/zero frames, with & without ring buffer, chunked state, and
  //      overflow / |sum|>2^53 bailouts)
  for (const char* tier_str : {"A", "B", "D"}) {
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier_str);
    const auto wjit = JitWindowStage::Acquire();
    ASSERT_TRUE(wjit.has_value()) << "tier=" << tier_str;

    // 1a. ComputeBoundaryMask across widths and direct/indexed layouts.
    constexpr size_t kN = 137;
    std::vector<uint32_t> order(kN);
    for (size_t i = 0; i < kN; ++i) {
      order[i] = static_cast<uint32_t>((i * 29U + 7U) % kN);
    }
    for (size_t cw : {size_t{0}, size_t{1}, size_t{8}, size_t{9}, size_t{16},
                      size_t{23}, size_t{40}}) {
      for (bool indexed : {false, true}) {
        const size_t stride = std::max<size_t>(cw, indexed ? cw + 8U : cw);
        std::vector<uint8_t> keys(kN * std::max<size_t>(stride, 1U), 0);
        for (size_t i = 0; i < kN; ++i) {
          const size_t row = indexed ? order[i] : i;
          const uint64_t grp = i / 5U;
          for (size_t b = 0; b < cw; ++b) {
            keys[row * stride + b] = static_cast<uint8_t>(
                (grp + (b == cw - 1U && (i % 13U == 0U) ? 1U : 0U) + b * 3U) &
                0xffU);
          }
        }
        std::vector<uint8_t> got(kN, 0xaa), want(kN, 0xbb);
        wjit->ComputeBoundaryMask(keys.data(), indexed ? order.data() : nullptr,
                                  kN, stride, cw, got.data());
        ComputeIndexedKeyBoundaryMask(keys.data(),
                                      indexed ? order.data() : nullptr, kN,
                                      stride, cw, want.data());
        EXPECT_EQ(got, want)
            << "tier=" << tier_str << " cw=" << cw << " indexed=" << indexed;
      }
    }

    // 1b. Branchless EvalRank (all 4 modes, multi-partition & single-partition
    //     with continuation, chunked by 17 rows).
    std::vector<uint8_t> part_m(kN, 0), peer_m(kN, 0);
    part_m[0] = 1;
    peer_m[0] = 1;
    for (size_t i = 1; i < kN; ++i) {
      part_m[i] = (i % 19U == 0U) ? 1U : 0U;
      peer_m[i] = (part_m[i] != 0U || (i % 4U == 0U)) ? 1U : 0U;
    }
    for (WindowRankMode mode :
         {WindowRankMode::kRowNumber, WindowRankMode::kRank,
          WindowRankMode::kDenseRank, WindowRankMode::kWholeCountStar}) {
      for (bool use_part : {false, true}) {
        std::vector<int64_t> ji(kN, -1), ci(kN, -1);
        std::vector<uint8_t> jn(kN, 1), cn(kN, 1);
        WindowRankState js{.base = use_part ? 0ULL : 3ULL,
                           .head = use_part ? 0ULL : 1ULL,
                           .dense = use_part ? 1ULL : 5ULL,
                           .whole_val = 42ULL};
        WindowRankState cs = js;
        constexpr size_t kChunk = 17;
        for (size_t c = 0; c < kN; c += kChunk) {
          const size_t ce = std::min(c + kChunk, kN);
          const bool pre = (c == 0);
          wjit->EvalRank(mode, order.data(), use_part ? part_m.data() : nullptr,
                         peer_m.data(), c, ce, pre, &js, ji.data(), jn.data());
          EvalWindowRankTierC0(
              mode, order.data(), use_part ? part_m.data() : nullptr,
              peer_m.data(), c, ce, pre, &cs, ci.data(), cn.data());
        }
        EXPECT_EQ(ji, ci) << "tier=" << tier_str
                          << " mode=" << static_cast<int>(mode);
        EXPECT_EQ(jn, cn);
        EXPECT_EQ(js.base, cs.base);
        EXPECT_EQ(js.head, cs.head);
        EXPECT_EQ(js.dense, cs.dense);
      }
    }

    // 1c. Branchless EvalNav (LAG/LEAD, int64 & double incl. -0.0/NaN/NULL).
    constexpr size_t kRowW = 24;
    constexpr size_t kColOff = 8;
    constexpr size_t kNullBit = 3;
    std::vector<uint8_t> row_buf(kN * kRowW, 0);
    std::vector<const uint8_t*> rptrs(kN);
    for (size_t i = 0; i < kN; ++i) {
      uint8_t* rp = row_buf.data() + i * kRowW;
      rptrs[i] = rp;
      if (i % 7U == 0U) {
        rp[kNullBit >> 3U] |= static_cast<uint8_t>(1U << (kNullBit & 7U));
      }
      int64_t val = (i % 11U == 0U)
                        ? static_cast<int64_t>(std::bit_cast<uint64_t>(-0.0))
                        : static_cast<int64_t>(i * 13) - 500;
      std::memcpy(rp + kColOff, &val, sizeof(int64_t));
    }
    for (bool is_lag : {true, false}) {
      for (size_t nav_off : {size_t{0}, size_t{1}, size_t{5}, size_t{500}}) {
        for (bool def_null : {true, false}) {
          std::vector<uint64_t> jb(kN, 0), cb(kN, 0);
          std::vector<uint8_t> jn(kN, 1), cn(kN, 1);
          wjit->EvalNav(rptrs.data(), order.data(), kColOff, kNullBit, 10, 120,
                        15, 115, nav_off, is_lag, 0x12345678ULL, def_null,
                        jb.data(), jn.data());
          EvalWindowNavTierC0(rptrs.data(), order.data(), kColOff, kNullBit, 10,
                              120, 15, 115, nav_off, is_lag, 0x12345678ULL,
                              def_null, cb.data(), cn.data());
          EXPECT_EQ(jb, cb)
              << "tier=" << tier_str << " lag=" << is_lag << " off=" << nav_off;
          EXPECT_EQ(jn, cn);
        }
      }
    }

    // 1d. Fixed ROWS circular-buffer O(1) add/sub (with & without ring buffer,
    //     negative/straddling/positive/zero frames, chunked state).
    std::vector<uint8_t> irow_buf(kN * kRowW, 0);
    std::vector<const uint8_t*> irptrs(kN);
    for (size_t i = 0; i < kN; ++i) {
      uint8_t* rp = irow_buf.data() + i * kRowW;
      irptrs[i] = rp;
      if (i % 7U == 0U) {
        rp[kNullBit >> 3U] |= static_cast<uint8_t>(1U << (kNullBit & 7U));
      }
      const int64_t val = static_cast<int64_t>(i * 13) - 500;
      std::memcpy(rp + kColOff, &val, sizeof(int64_t));
    }
    const std::vector<std::pair<int64_t, int64_t>> frames{
        {-3, -1}, {-2, 2}, {2, 5}, {0, 0}, {-4, 4}, {-50, 50}};
    for (WindowFixedRowsKind kind :
         {WindowFixedRowsKind::kCountCol, WindowFixedRowsKind::kSumInt,
          WindowFixedRowsKind::kAvgInt}) {
      for (auto [sd, ed] : frames) {
        for (bool use_ring : {true, false}) {
          const size_t span = static_cast<size_t>(ed - sd + 1);
          const size_t rcap = std::bit_ceil(span + 1U);
          std::vector<WindowRingSlot> jring(use_ring ? rcap : 0U);
          std::vector<WindowRingSlot> cring(use_ring ? rcap : 0U);
          std::vector<uint64_t> jb(kN, 0), cb(kN, 0);
          std::vector<uint8_t> jn(kN, 1), cn(kN, 1);
          WindowFixedRowsState js, cs;
          constexpr size_t p_start = 11;
          constexpr size_t m = 97;
          constexpr size_t kChunk = 13;
          for (size_t r = 0; r < m; r += kChunk) {
            const size_t re = std::min(r + kChunk, m);
            ASSERT_TRUE(wjit->EvalFixedRowsInvertible(
                kind, irptrs.data(), order.data(), p_start, m, kColOff,
                kNullBit, sd, ed, r, re, use_ring ? jring.data() : nullptr,
                use_ring ? rcap - 1U : 0U, &js, jb.data(), jn.data()));
            ASSERT_TRUE(EvalWindowFixedRowsInvertibleTierC0(
                kind, irptrs.data(), order.data(), p_start, m, kColOff,
                kNullBit, sd, ed, r, re, use_ring ? cring.data() : nullptr,
                use_ring ? rcap - 1U : 0U, &cs, cb.data(), cn.data()));
          }
          EXPECT_EQ(jb, cb)
              << "tier=" << tier_str << " kind=" << static_cast<int>(kind)
              << " sd=" << sd << " ed=" << ed << " ring=" << use_ring;
          EXPECT_EQ(jn, cn);
        }
      }
    }

    // 1e. Overflow bailout for kSumInt and >2^53 bailout for kAvgInt.
    {
      std::vector<uint8_t> ovf_buf(4 * kRowW, 0);
      std::vector<const uint8_t*> ovf_ptrs(4);
      const std::array<uint32_t, 4> ovf_ord{0, 1, 2, 3};
      const int64_t big = std::numeric_limits<int64_t>::max() - 10;
      for (size_t i = 0; i < 4; ++i) {
        ovf_ptrs[i] = ovf_buf.data() + i * kRowW;
        std::memcpy(ovf_buf.data() + i * kRowW + kColOff, &big,
                    sizeof(int64_t));
      }
      std::vector<WindowRingSlot> ring(4);
      std::vector<uint64_t> ob(4, 0);
      std::vector<uint8_t> on(4, 1);
      WindowFixedRowsState st;
      EXPECT_FALSE(wjit->EvalFixedRowsInvertible(
          WindowFixedRowsKind::kSumInt, ovf_ptrs.data(), ovf_ord.data(), 0, 4,
          kColOff, kNullBit, -1, 1, 0, 4, ring.data(), 3, &st, ob.data(),
          on.data()));
      st = {};
      EXPECT_FALSE(wjit->EvalFixedRowsInvertible(
          WindowFixedRowsKind::kAvgInt, ovf_ptrs.data(), ovf_ord.data(), 0, 4,
          kColOff, kNullBit, -1, 1, 0, 4, ring.data(), 3, &st, ob.data(),
          on.data()));
    }
  }

  // 2. Upgraded EmitSortStage SIMD <W64 x i64> key normalization & Top-N fence
  //    across INT64, UINT64, DOUBLE (-0.0, +0.0, NaN, +/-inf) vs Tier C0.
  {
    constexpr size_t kRows = 131;
    std::vector<int64_t> i64_col(kRows);
    std::vector<uint64_t> u64_col(kRows);
    std::vector<double> f64_col(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      i64_col[i] = (i == 0)   ? std::numeric_limits<int64_t>::min()
                   : (i == 1) ? std::numeric_limits<int64_t>::max()
                              : static_cast<int64_t>(i * 73) - 4000;
      u64_col[i] = (i == 0) ? 0ULL
                   : (i == 1)
                       ? std::numeric_limits<uint64_t>::max()
                       : (uint64_t{1} << 63U) + static_cast<uint64_t>(i * 19U);
      f64_col[i] = (i == 0)   ? -0.0
                   : (i == 1) ? 0.0
                   : (i == 2) ? std::numeric_limits<double>::quiet_NaN()
                   : (i == 3) ? -std::numeric_limits<double>::infinity()
                   : (i == 4) ? std::numeric_limits<double>::infinity()
                              : (static_cast<double>(i) - 50.0) * 1.25;
    }

    for (JitSortKeyKind kind : {JitSortKeyKind::kInt64, JitSortKeyKind::kUint64,
                                JitSortKeyKind::kDouble}) {
      for (bool asc : {true, false}) {
        JitSortKeySpec sp{.kind = kind,
                          .ascending = asc,
                          .nulls_first = false,
                          .nullable = false,
                          .row_byte_offset = 8};
        const std::array<JitSortKeySpec, 1> keys{sp};
        IrDumpCapture dump;
        const auto sjit = JitInt64Kernels::CompileSortStage(keys);
        ASSERT_TRUE(sjit.has_value());

        const void* col_ptr =
            kind == JitSortKeyKind::kInt64
                ? static_cast<const void*>(i64_col.data())
                : (kind == JitSortKeyKind::kUint64
                       ? static_cast<const void*>(u64_col.data())
                       : static_cast<const void*>(f64_col.data()));
        std::vector<uint8_t> jk(kRows * 8), ck(kRows * 8);
        std::array<uint8_t, 8> jd{}, cd{};
        uint8_t jtb = 0, ctb = 0;
        const SortColumnArgs cargs{.col_vals = &col_ptr,
                                   .col_nulls = nullptr,
                                   .selection = nullptr,
                                   .const_mask = 0,
                                   .const_null_mask = 0,
                                   .count = kRows,
                                   .out_keys = jk.data(),
                                   .out_diff_mask = jd.data(),
                                   .out_needs_tiebreak = &jtb};
        SortColumnArgs ref_cargs = cargs;
        ref_cargs.out_keys = ck.data();
        ref_cargs.out_diff_mask = cd.data();
        ref_cargs.out_needs_tiebreak = &ctb;
        ASSERT_TRUE(sjit->EncodeSortKeysColumns(cargs));
        ASSERT_TRUE(EncodeSortKeysColumnsTierC0(keys, ref_cargs));
        EXPECT_EQ(jk, ck);
        EXPECT_EQ(jd, cd);

        // Verify SIMD vectorization emitted in tinylamb_sort_norm_cols.
        const auto irs = dump.ReadMatching("tinylamb_sort_stage-", ".ll");
        if (!irs.empty()) {
          EXPECT_TRUE(irs.back().find(" x i64>") != std::string::npos)
              << irs.back();
        }

        // Row-pointer normalization parity (including null-row fail-closed).
        std::vector<uint8_t> rbuf(kRows * 16, 0);
        std::vector<const uint8_t*> rptrs(kRows);
        for (size_t i = 0; i < kRows; ++i) {
          rptrs[i] = rbuf.data() + i * 16;
          std::memcpy(rbuf.data() + i * 16 + 8,
                      static_cast<const uint8_t*>(col_ptr) + i * 8, 8);
        }
        std::vector<uint8_t> jrk(kRows * 8), crk(kRows * 8);
        const SortRowArgs rargs{.row_ptrs = rptrs.data(),
                                .count = kRows,
                                .out_keys = jrk.data(),
                                .out_diff_mask = jd.data(),
                                .out_needs_tiebreak = &jtb};
        SortRowArgs ref_rargs = rargs;
        ref_rargs.out_keys = crk.data();
        ref_rargs.out_diff_mask = cd.data();
        ref_rargs.out_needs_tiebreak = &ctb;
        ASSERT_TRUE(sjit->EncodeSortKeysRows(rargs));
        ASSERT_TRUE(EncodeSortKeysRowsTierC0(keys, ref_rargs));
        EXPECT_EQ(jrk, crk);

        // Top-N SIMD fence parity (both allow_equal_skip=true & false, with &
        // without out_keys).
        std::array<uint8_t, 8> fence{};
        std::memcpy(fence.data(), ck.data() + 40 * 8, 8);
        for (bool strict : {true, false}) {
          std::vector<uint32_t> jrows(kRows), crows(kRows);
          std::vector<uint8_t> jfk(kRows * 8, 0), cfk(kRows * 8, 0);
          uint8_t jftb = 0, cftb = 0;
          const SortFenceArgs fargs{.col_vals = &col_ptr,
                                    .col_nulls = nullptr,
                                    .selection = nullptr,
                                    .const_mask = 0,
                                    .const_null_mask = 0,
                                    .count = kRows,
                                    .fence_key = fence.data(),
                                    .allow_equal_skip = strict,
                                    .out_rows = jrows.data(),
                                    .out_keys = jfk.data(),
                                    .out_needs_tiebreak = &jftb};
          SortFenceArgs ref_fargs = fargs;
          ref_fargs.out_keys = cfk.data();
          ref_fargs.out_rows = crows.data();
          ref_fargs.out_needs_tiebreak = &cftb;
          const size_t jn = sjit->FilterTopNFenceColumns(fargs);
          const size_t cn = FilterTopNFenceColumnsTierC0(keys, ref_fargs);
          ASSERT_EQ(jn, cn) << "strict=" << strict;
          jrows.resize(jn);
          crows.resize(cn);
          jfk.resize(jn * 8);
          cfk.resize(cn * 8);
          EXPECT_EQ(jrows, crows);
          EXPECT_EQ(jfk, cfk);
        }
      }
    }
  }
}

TEST(JitTest, C3EncodedStageMixedInt64DoubleCoercionParity) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");

  // Build IF(c > 0, 1 [INT64], d [DOUBLE]) -> DOUBLE with kMask on arms,
  // matching correlated_subquery_with_top1_in_if / _in_case shapes.
  LambScalar sel_prog;
  sel_prog.num_inputs = 2;
  sel_prog.imm_words = {0, 1};
  const uint32_t in_c = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.emplace_back(LambScalar::Kind::kInput, 0, 0, BinaryOperation{},
                             ValueType::kInt64);
  const uint32_t imm0 = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.emplace_back(LambScalar::Kind::kImm, 0, 0, BinaryOperation{},
                             ValueType::kInt64);
  const uint32_t cond = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.emplace_back(LambScalar::Kind::kBinary, in_c, imm0,
                             BinaryOperation::kGreaterThan, ValueType::kInt64);
  const uint32_t m_t = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.push_back(
      LambScalar::Inst::MakeMask(LambScalar::MaskOp::kIsTrue, cond));
  const uint32_t m_e = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.push_back(
      LambScalar::Inst::MakeMask(LambScalar::MaskOp::kIsNotTrue, cond));
  const uint32_t imm1 = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.emplace_back(LambScalar::Kind::kImm, 1, 0, BinaryOperation{},
                             ValueType::kInt64);
  const uint32_t in_d = static_cast<uint32_t>(sel_prog.code.size());
  sel_prog.code.emplace_back(LambScalar::Kind::kInput, 1, 0, BinaryOperation{},
                             ValueType::kDouble);
  const uint32_t extra = static_cast<uint32_t>(sel_prog.extra_operands.size());
  sel_prog.extra_operands.push_back(imm1);
  sel_prog.extra_operands.push_back(in_d);
  sel_prog.code.emplace_back(LambScalar::Kind::kSelect, cond, extra,
                             BinaryOperation{}, ValueType::kDouble);
  sel_prog.masks = {0, 0, 0, 0, 0, m_t + 1U, m_e + 1U, 0};
  ASSERT_TRUE(sel_prog.Valid());

  // Mixed COALESCE(INT64, DOUBLE) -> DOUBLE and INT64 / INT64 -> DOUBLE.
  LambScalar coal_prog;
  coal_prog.num_inputs = 2;
  coal_prog.code.emplace_back(LambScalar::Kind::kInput, 0, 0, BinaryOperation{},
                              ValueType::kInt64);
  coal_prog.code.emplace_back(LambScalar::Kind::kInput, 1, 0, BinaryOperation{},
                              ValueType::kDouble);
  coal_prog.code.emplace_back(LambScalar::Kind::kCoalesce, 0, 1,
                              BinaryOperation{}, ValueType::kDouble);
  ASSERT_TRUE(coal_prog.Valid());

  LambScalar div_prog;
  div_prog.num_inputs = 2;
  div_prog.code.emplace_back(LambScalar::Kind::kInput, 0, 0, BinaryOperation{},
                             ValueType::kInt64);
  div_prog.code.emplace_back(LambScalar::Kind::kInput, 1, 0, BinaryOperation{},
                             ValueType::kInt64);
  div_prog.code.emplace_back(LambScalar::Kind::kBinary, 0, 1,
                             BinaryOperation::kDivide, ValueType::kDouble);
  ASSERT_TRUE(div_prog.Valid());

  constexpr size_t kN = 8;
  std::array<int64_t, kN> c_vals{1, 0, 1, 0, 1, 0, 1, 2};
  std::array<double, kN> d_vals{0.0, 2.5, 0.0, -3.5, 0.0, 0.0, 0.0, 9.0};
  const uint64_t d_null_bm = (uint64_t{1} << 5U);
  const uint64_t c_null_bm = (uint64_t{1} << 1U) | (uint64_t{1} << 3U);

  const std::array<StageProgram::EncodedReadSpec, 2> specs_sel{
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .is_f64 = false,
          .has_nulls = false},
      StageProgram::EncodedReadSpec{
          .kind = StageProgram::EncodedReadKind::kFlat,
          .is_f64 = true,
          .has_nulls = true},
  };
  const std::array<EncodedColRuntime, 2> cols_sel{
      EncodedColRuntime{
          .data = c_vals.data(), .null_bm = nullptr, .phys_rows = kN},
      EncodedColRuntime{
          .data = d_vals.data(), .null_bm = &d_null_bm, .phys_rows = kN},
  };

  for (const char* tier : {"b", "d"}) {
    SCOPED_TRACE(tier);
    const ScopedEnvVar tier_env("TINYLAMB_JIT_TIER", tier);
    const auto jit = JitEncodedStage::Compile(sel_prog, specs_sel, false);
    ASSERT_TRUE(jit.has_value());
    std::array<uint64_t, kN> jb{}, cb{};
    uint64_t jn = 0, cn = 0;
    size_t jout = 0, cout_n = 0;
    ASSERT_TRUE(jit->Run(cols_sel, nullptr, nullptr, kN, nullptr, jb.data(),
                         &jn, &jout));
    ASSERT_TRUE(ExecuteEncodedStageTierC0(sel_prog, specs_sel, cols_sel,
                                          nullptr, nullptr, kN, false, nullptr,
                                          cb.data(), &cn, &cout_n));
    ASSERT_EQ(jout, kN);
    ASSERT_EQ(cout_n, kN);
    EXPECT_EQ(jn, d_null_bm);
    EXPECT_EQ(cn, d_null_bm);
    for (size_t i = 0; i < kN; ++i) {
      if (i == 5) continue;
      const double exp = c_vals[i] > 0 ? 1.0 : d_vals[i];
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(jb[i]), exp) << "row=" << i;
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(cb[i]), exp) << "row=" << i;
    }

    // COALESCE(INT64 [nullable], DOUBLE [const=4.5]) -> DOUBLE.
    const std::array<StageProgram::EncodedReadSpec, 2> specs_coal{
        StageProgram::EncodedReadSpec{
            .kind = StageProgram::EncodedReadKind::kFlat,
            .is_f64 = false,
            .has_nulls = true},
        StageProgram::EncodedReadSpec{
            .kind = StageProgram::EncodedReadKind::kConst,
            .is_f64 = true,
            .has_nulls = false},
    };
    const std::array<EncodedColRuntime, 2> cols_coal{
        EncodedColRuntime{
            .data = c_vals.data(), .null_bm = &c_null_bm, .phys_rows = kN},
        EncodedColRuntime{.param0 = std::bit_cast<uint64_t>(4.5),
                          .phys_rows = kN},
    };
    const auto cjit = JitEncodedStage::Compile(coal_prog, specs_coal, false);
    ASSERT_TRUE(cjit.has_value());
    ASSERT_TRUE(cjit->Run(cols_coal, nullptr, nullptr, kN, nullptr, jb.data(),
                          &jn, &jout));
    ASSERT_TRUE(ExecuteEncodedStageTierC0(coal_prog, specs_coal, cols_coal,
                                          nullptr, nullptr, kN, false, nullptr,
                                          cb.data(), &cn, &cout_n));
    EXPECT_EQ(jn, 0ULL);
    EXPECT_EQ(cn, 0ULL);
    for (size_t i = 0; i < kN; ++i) {
      const double exp = ((c_null_bm >> i) & 1ULL) != 0ULL
                             ? 4.5
                             : static_cast<double>(c_vals[i]);
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(jb[i]), exp) << "row=" << i;
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(cb[i]), exp) << "row=" << i;
    }

    // INT64 / INT64 -> DOUBLE (`1 / 2 == 0.5`, not integer `0`).
    const std::array<StageProgram::EncodedReadSpec, 2> specs_div{
        StageProgram::EncodedReadSpec{
            .kind = StageProgram::EncodedReadKind::kConst,
            .is_f64 = false,
            .has_nulls = false},
        StageProgram::EncodedReadSpec{
            .kind = StageProgram::EncodedReadKind::kConst,
            .is_f64 = false,
            .has_nulls = false},
    };
    const std::array<EncodedColRuntime, 2> cols_div{
        EncodedColRuntime{.param0 = 1ULL, .phys_rows = kN},
        EncodedColRuntime{.param0 = 2ULL, .phys_rows = kN},
    };
    const auto djit = JitEncodedStage::Compile(div_prog, specs_div, false);
    ASSERT_TRUE(djit.has_value());
    ASSERT_TRUE(djit->Run(cols_div, nullptr, nullptr, kN, nullptr, jb.data(),
                          &jn, &jout));
    ASSERT_TRUE(ExecuteEncodedStageTierC0(div_prog, specs_div, cols_div,
                                          nullptr, nullptr, kN, false, nullptr,
                                          cb.data(), &cn, &cout_n));
    EXPECT_EQ(jn, 0ULL);
    EXPECT_EQ(cn, 0ULL);
    for (size_t i = 0; i < kN; ++i) {
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(jb[i]), 0.5);
      EXPECT_DOUBLE_EQ(std::bit_cast<double>(cb[i]), 0.5);
    }
  }
}

TEST(JitTest, CountStarReduceStageEmitsZeroLoopsAndHandlesOverflow) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  IrDumpCapture dump;

  const std::array<StageAggBinding, 1> aggs{StageAggBinding{
      .spec = JitGroupAggSpec{
          .kind = JitStageAggKind::kCountStar,
          .nullable = false,
          .needs_count = true,
      },
      .expr_index = StageAggBinding::kDirectInput,
  }};
  auto kernel = JitInt64Kernels::CompileReduceStage(aggs);
  ASSERT_TRUE(kernel.has_value());
  const std::array<JitGroupAggSpec, 1> specs{aggs[0].spec};
  const AggStateLayout layout = AggStateLayout::Build(specs);
  ASSERT_GT(layout.record_bytes, 0U);
  std::vector<uint8_t> state(layout.record_bytes, 0);

  JitInt64Kernels::ReduceStageArgs args{};
  args.state_buf = state.data();
  args.count = 1024;
  EXPECT_EQ(kernel->RunReduceStage(args), 1024U);

  int64_t got = 0;
  std::memcpy(&got, state.data() + layout.fields[0].count_offset, sizeof(got));
  EXPECT_EQ(got, 1024);

  std::vector<uint32_t> sel(257);
  for (size_t i = 0; i < sel.size(); ++i) sel[i] = static_cast<uint32_t>(i * 3);
  args.selection = sel.data();
  args.count = sel.size();
  EXPECT_EQ(kernel->RunReduceStage(args), 257U);
  std::memcpy(&got, state.data() + layout.fields[0].count_offset, sizeof(got));
  EXPECT_EQ(got, 1024 + 257);

  // Overflow check must bail with UINT64_MAX without mutating state.
  const int64_t near_max = std::numeric_limits<int64_t>::max() - 10;
  std::memcpy(state.data() + layout.fields[0].count_offset, &near_max,
              sizeof(near_max));
  args.selection = nullptr;
  args.count = 64;
  EXPECT_EQ(kernel->RunReduceStage(args), UINT64_MAX);
  std::memcpy(&got, state.data() + layout.fields[0].count_offset, sizeof(got));
  EXPECT_EQ(got, near_max);

  const auto lls = dump.ReadMatching("tinylamb_reduce_stage", ".ll");
  ASSERT_FALSE(lls.empty());
  for (const auto& ir : lls) {
    EXPECT_EQ(ir.find("!llvm.loop"), std::string::npos) << ir;
    EXPECT_EQ(ir.find("r.vec"), std::string::npos) << ir;
    EXPECT_EQ(ir.find("rs.row"), std::string::npos) << ir;
  }
}

TEST(JitTest, GroupedAggSoaSingleFunctionModuleZeroHelpers) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  IrDumpCapture dump;

  const std::array<JitGroupAggSpec, 3> specs{{
      {.kind = JitStageAggKind::kCountStar,
       .nullable = false,
       .needs_count = true},
      {.kind = JitStageAggKind::kSumInt64,
       .meta_kind_byte = 1,
       .nullable = false,
       .needs_count = true},
      {.kind = JitStageAggKind::kSumDouble,
       .meta_kind_byte = 5,
       .nullable = false,
       .lazy_exact_f64 = true,
       .needs_count = true},
  }};
  auto kernel = JitInt64Kernels::CompileGroupedAggStage(specs);
  ASSERT_TRUE(kernel.has_value());
  const AggStateLayout& layout = kernel->AggLayout();

  constexpr size_t kGroups = 8;
  constexpr size_t kN = 1024;
  std::vector<uint32_t> gids(kN);
  std::vector<int64_t> qty(kN);
  std::vector<int64_t> price(kN);
  for (size_t i = 0; i < kN; ++i) {
    gids[i] = static_cast<uint32_t>(i % kGroups);
    qty[i] = static_cast<int64_t>((i % 13U) + 1U);
    price[i] = std::bit_cast<int64_t>(12.34 + static_cast<double>(i % 7U));
  }
  std::vector<uint8_t> state(kGroups * layout.record_bytes, 0);
  std::vector<ExactF64Sum> sums(kGroups);
  // Start all groups inline so the 64-row probe detects fractional rounding
  // error and triggers ExactF64Sum promotion without compiling `_inl`.
  const std::array<const int64_t*, 3> col_vals{nullptr, qty.data(),
                                               price.data()};
  const std::array<const uint64_t*, 3> col_nulls{nullptr, nullptr, nullptr};

  JitInt64Kernels::GroupedAggStageArgs args{};
  args.gids = gids.data();
  args.col_vals = col_vals.data();
  args.col_nulls = col_nulls.data();
  args.state_buf = state.data();
  args.state_bytes = state.size();
  args.count = kN;

  // First call hits fractional rounding error in probe and returns early (< 64)
  // without compiling any `_inl` LLVM module.
  const size_t first_done = kernel->RunGroupedAggStage(args);
  EXPECT_LT(first_done, 64U);
  EXPECT_TRUE(dump.ReadMatching("tinylamb_group_agg", ".ll").empty());

  // Promote all groups to ExactF64Sum* and run full batch on fused K5b SoA.
  std::fill(state.begin(), state.end(), 0);
  for (size_t g = 0; g < kGroups; ++g) {
    uint8_t* rec = state.data() + g * layout.record_bytes;
    ExactF64Sum* p = &sums[g];
    std::memcpy(rec + layout.fields[2].value_offset, &p, sizeof(p));
    if (layout.fields[2].has_tag) {
      rec[layout.fields[2].tag_offset] = 5U;
    } else {
      AggStateLayout::SetBit(rec, layout.exact_offset,
                             layout.fields[2].exact_bit);
    }
  }
  EXPECT_EQ(kernel->RunGroupedAggStage(args), kN);

  const auto lls = dump.ReadMatching("tinylamb_group_agg", ".ll");
  ASSERT_EQ(lls.size(), 1U);
  size_t define_cnt = 0;
  size_t pos = 0;
  while ((pos = lls[0].find("\ndefine ", pos)) != std::string::npos) {
    ++define_cnt;
    pos += 8;
  }
  if (lls[0].starts_with("define ")) ++define_cnt;
  EXPECT_EQ(define_cnt, 1U) << "GroupedAggSoa must emit 1 function/module";
  EXPECT_EQ(lls[0].find("tinylamb_soa_"), std::string::npos);
  EXPECT_NE(lls[0].find("@tinylamb_group_agg_soa("), std::string::npos);
}

TEST(JitTest, P03DenseScalarLikeNativeAndRanLlvmTruthfulness) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync("TINYLAMB_JIT_SYNC", "1");
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  // Build `tag LIKE 'tag_1%' AND qty > 5` with general `_` wildcard (kGeneral
  // LIKE shape) + projection `qty + 1` on a SIMD-eligible stage.
  using enum LambScalar::Kind;
  using enum BinaryOperation;
  using DK = LambScalar::DerivedKind;
  const LambScalar flt(
      {LambScalar::Inst::MakeDerived(DK::kLikeDesc, 0, 0, ValueType::kVarChar),
       {kInput, 0, 0, kAdd, ValueType::kVarChar},
       {kFrameSlot, 0, 0, kAdd, ValueType::kVarChar},
       {kBinary, 1, 2, kLike, ValueType::kInt64},
       {kInput, 1, 0, kAdd, ValueType::kInt64},
       {kFrameSlot, 1, 0, kAdd, ValueType::kInt64},
       {kBinary, 4, 5, kGreaterThan, ValueType::kInt64},
       {kBinary, 3, 6, kAnd, ValueType::kInt64}});
  ASSERT_TRUE(flt.Valid());

  const LambScalar proj({{kInput, 0, 0, kAdd, ValueType::kInt64},
                         {kImm, 0, 0, kAdd, ValueType::kInt64},
                         {kBinary, 0, 1, kAdd, ValueType::kInt64}},
                        {}, {}, {}, {1});

  const LambScalar* progs[] = {&proj};
  StageProgram sp = StageProgram::Build(&flt, progs);
  PlanStageRegions(sp);

  IrDumpCapture dump;
  auto kernel = JitInt64Kernels::CompileStage(proj, &flt, {}, &sp);
  ASSERT_TRUE(kernel);

  // Frame: [0]=pat_off(4), [1]=5, [2..3]=kLikeDesc, [4]=len(6), [5]=bytes
  const std::string pat = "tag_1%";
  std::vector<int64_t> flt_lits(6, 0);
  flt_lits[0] = 4;
  flt_lits[1] = 5;
  flt_lits[4] = static_cast<int64_t>(pat.size());
  std::memcpy(&flt_lits[5], pat.data(), pat.size());
  ASSERT_TRUE(PopulateLambDerivedFrame(flt, flt_lits));

  constexpr size_t kN = 128;
  std::vector<std::string> tag_strs(kN);
  std::vector<StringSlice> tag_slices(kN);
  std::vector<int64_t> qtys(kN);
  for (size_t i = 0; i < kN; ++i) {
    tag_strs[i] = (i % 4 == 0) ? "tagX199" : "other99";
    tag_slices[i] = StringSlice::MakeInline(tag_strs[i]);
    qtys[i] = static_cast<int64_t>(i % 10);
  }
  const LambScalar::Input flt_ins[2] = {
      {tag_slices.data(), nullptr},
      {qtys.data(), nullptr},
  };
  const LambScalar::Input proj_ins[1] = {{qtys.data(), nullptr}};
  std::vector<int64_t> out_vals(kN, 0);
  std::vector<uint64_t> out_nulls((kN + 63) / 64, 0);
  std::vector<uint32_t> logical(kN, 0);
  LambStageArena arena;

  std::atomic<uint64_t> compile_ns{0};
  std::atomic<uint64_t> compiles{0};
  bool ran_llvm = false;
  uint64_t out_n = 0;
  {
    jit_detail::ScopedThreadJitCompileSink sink(&compile_ns, &compiles);
    out_n = kernel->RunStage(proj_ins, nullptr, nullptr, kN, out_vals.data(),
                             out_nulls.data(), flt_ins, flt_lits.data(),
                             logical.data(), &arena, &ran_llvm);
  }

  ASSERT_NE(out_n, UINT64_MAX);
  EXPECT_TRUE(ran_llvm);
  EXPECT_GE(compiles.load(), 1U);
  EXPECT_GT(compile_ns.load(), 0U);
  EXPECT_FALSE(
      dump.ReadMatching("tinylamb_scalar_stage_dense_scalar", ".ll").empty());
  size_t expected = 0;
  for (size_t i = 0; i < kN; ++i) {
    if ((i % 4 == 0) && (i % 10 > 5)) {
      ASSERT_LT(expected, out_n);
      EXPECT_EQ(logical[expected], static_cast<uint32_t>(i));
      EXPECT_EQ(out_vals[expected], qtys[i] + 1);
      ++expected;
    }
  }
  EXPECT_EQ(out_n, expected);

  // Verify honest ran_llvm == false when a dense SIMD stage falls back to C0
  // on a < 64-row batch.
  auto simd_proj = JitInt64Kernels::CompileStage(proj, nullptr, {}, nullptr);
  ASSERT_TRUE(simd_proj);
  bool small_ran_llvm = true;
  EXPECT_EQ(simd_proj->RunStage(proj_ins, nullptr, nullptr, 4, out_vals.data(),
                                out_nulls.data(), nullptr, nullptr, nullptr,
                                nullptr, &small_ran_llvm),
            4U);
  EXPECT_FALSE(small_ran_llvm);
}

}  // namespace tinylamb
