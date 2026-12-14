/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/regex_guard.hpp"
#include "common/test_util.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/jit_runtime.hpp"
#include "gtest/gtest.h"

namespace tinylamb {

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

TEST(JitTest, DelimitedCaptureAgreesWithGreedyRegexReplacement) {
  constexpr std::string_view pattern =
      R"(^https?://(?:www\.)?([^/]+)/[\s\S]*$)";
  constexpr std::string_view replacement = R"(\1)";
  auto description = DescribeDelimitedRegexCapture(pattern, replacement);
  if (!description.HasValue()) {
    ADD_FAILURE() << description.GetStatus();
    return;
  }
  const auto& maybe_capture = description.Value();
  if (!maybe_capture.has_value()) {
    ADD_FAILURE() << "regex capture was not recognized";
    return;
  }
  const auto& capture_description = maybe_capture.value();
  const auto jit = JitDelimitedCapture::Compile(capture_description);
  if (!jit) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  std::string scratch;
  const auto compare = [&](std::string_view input) {
    auto expected =
        ReplaceCheckedRegexView(input, pattern, replacement, &scratch);
    ASSERT_TRUE(expected.HasValue());
    EXPECT_EQ(jit->Replace(input), expected.Value()) << input;
  };
  for (std::string_view prefix :
       {"http://", "https://", "http://www.", "https://www.", "httpx://", ""}) {
    for (size_t n = 0; n <= 100; ++n) {
      std::string input(prefix);
      input.append(n, 'a');
      compare(input);
      input += "/\nmore/path";
      compare(input);
    }
  }
  compare(std::string_view("http://x\0y/z", 12));
  auto unsupported = DescribeDelimitedRegexCapture("^[^a]+$", "x");
  ASSERT_TRUE(unsupported.HasValue());
  EXPECT_FALSE(unsupported.Value());
}

TEST(JitTest, GroupHashSimdAndDatePartMatchScalarForPartialVectors) {
  const auto plain = JitGroupHash::Compile();
  const auto hour = JitDatePartHash::Compile(11);
  const auto minute = JitDatePartHash::Compile(14);
  if (!plain || !hour || !minute) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const auto mix = [](uint64_t v) {
    v += 0x9e3779b97f4a7c15ULL;
    v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9ULL;
    v = (v ^ (v >> 27)) * 0x94d049bb133111ebULL;
    return v ^ (v >> 31);
  };
  constexpr uint64_t seed = 0x517cc1b727220a95ULL;
  std::string raw;
  std::array<uint32_t, 19> starts{};
  std::array<int64_t, 19> groups{};
  std::array<int64_t, 19> parts{};
  std::array<uint64_t, 19> hashes{};
  for (size_t i = 0; i < starts.size(); ++i) {
    starts[i] = static_cast<uint32_t>(raw.size());
    raw += "2026-11-20 01:2";
    raw += static_cast<char>('0' + (i % 10));
    raw += i % 2 == 0 ? ":42" : ":42+00";
    groups[i] = static_cast<int64_t>(i) - 9;
  }
  plain->Hash(groups.data(), hashes.data(), groups.size(), seed);
  for (size_t i = 0; i < groups.size(); ++i) {
    EXPECT_EQ(hashes[i], mix(seed ^ mix(static_cast<uint64_t>(groups[i]))));
  }
  for (const bool use_minute : {false, true}) {
    const auto& kernel = use_minute ? *minute : *hour;
    kernel.Hash(groups.data(), raw.data(), starts.data(), parts.data(),
                hashes.data(), groups.size(), seed);
    for (size_t i = 0; i < groups.size(); ++i) {
      const uint64_t part = use_minute ? 20 + (i % 10) : 1U;
      EXPECT_EQ(parts[i], part);
      EXPECT_EQ(hashes[i],
                mix(mix(seed ^ mix(static_cast<uint64_t>(groups[i]))) ^
                    (mix(part) + 0x9e3779b97f4a7c15ULL)));
    }
  }
}

TEST(JitTest, StringFingerprintMatchesScalarAtBothBufferEnds) {
  const auto kernel = JitStringFingerprint::Compile();
  if (!kernel) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  std::string bytes;
  std::array<uint32_t, 19> starts{};
  std::array<uint32_t, 19> ends{};
  std::array<uint64_t, 19> hashes{};
  for (size_t i = 0; i < starts.size(); ++i) {
    starts[i] = static_cast<uint32_t>(bytes.size());
    const size_t len = i < 15 ? (i % 11) : (18 - i);
    for (size_t j = 0; j < len; ++j) {
      bytes.push_back(static_cast<char>((i + j) * 17));
    }
    ends[i] = static_cast<uint32_t>(bytes.size());
  }
  starts[5] = ends[5] + 1;
  ends[12] = static_cast<uint32_t>(bytes.size() + 1);
  constexpr uint64_t seed = 1234567;
  kernel->Hash(bytes.data(), bytes.size(), starts.data(), ends.data(),
               hashes.data(), hashes.size(), seed);
  for (size_t i = 0; i < starts.size(); ++i) {
    const std::string_view expected =
        starts[i] < ends[i] && ends[i] <= bytes.size()
            ? std::string_view(bytes.data() + starts[i], ends[i] - starts[i])
            : std::string_view{};
    EXPECT_EQ(hashes[i], JitStringFingerprint::Scalar(expected, seed)) << i;
  }
}

TEST(JitTest, FusedFilterProjectSumPreservesIncomingTotalAndCardinality) {
  for (bool conditional_load : {false, true}) {
    auto kernel = JitInt64Kernels::CompileFilterProjectSum(
        BinaryOperation::kGreaterThan, conditional_load);
    if (!kernel) {
      GTEST_SKIP() << "LLVM JIT unavailable";
    }
    std::array<int64_t, 1031> keys{};
    std::array<int64_t, 1031> values{};
    int64_t expected = -19;
    uint64_t expected_count = 0;
    for (size_t row = 0; row < keys.size(); ++row) {
      keys[row] = static_cast<int64_t>(row % 4);
      values[row] = static_cast<int64_t>(row % 19) - 9;
      if (keys[row] > 1) {
        expected += (values[row] * -3) + 5;
        ++expected_count;
      }
    }
    uint64_t selected = 0;
    EXPECT_EQ(kernel->FilterProjectSum(keys.data(), values.data(), keys.size(),
                                       1, -3, 5, -19, &selected),
              expected);
    EXPECT_EQ(selected, expected_count);
    EXPECT_EQ(kernel->FilterProjectSum(keys.data(), values.data(), keys.size(),
                                       3, -3, 5, -19, &selected),
              -19);
    EXPECT_EQ(selected, 0U);
  }
}

TEST(JitTest, FusedSumRequiresSafeMultiplyAddAndRunningPrefixes) {
  EXPECT_TRUE(JitInt64Kernels::CanUseFilterProjectSum(-9, 9, -3, 5, -19, 1031));
  EXPECT_FALSE(JitInt64Kernels::CanUseFilterProjectSum(INT64_MAX, INT64_MAX, 2,
                                                       -INT64_MAX, 0, 1));
  EXPECT_FALSE(JitInt64Kernels::CanUseFilterProjectSum(INT64_MAX, INT64_MAX, 1,
                                                       1, 0, 1));
  EXPECT_FALSE(
      JitInt64Kernels::CanUseFilterProjectSum(-1, 1, 1, 0, INT64_MAX, 2));
}

TEST(JitTest, LiteralSearchMatchesScalarAtEveryVectorOffsetAndTail) {
  if (!JitInt64Kernels::CompileFilter(BinaryOperation::kEquals)) {
    GTEST_SKIP() << "JIT disabled";
  }
  for (const std::string_view needle :
       {std::string_view("google"), std::string_view("\xff\0", 2),
        std::string_view("abcdefghijklmnop")}) {
    const auto kernel = JitLiteralSearch::Compile(needle);
    if (!kernel.has_value()) {
      ADD_FAILURE() << "literal search compilation failed";
      return;
    }
    for (size_t start = 0; start < 70; ++start) {
      std::string bytes(start, needle.front());
      bytes.append(needle);
      bytes.append(35, needle.back());
      for (size_t size = 0; size <= bytes.size(); ++size) {
        const std::string_view slice(bytes.data(), size);
        const size_t expected = slice.find(needle);
        EXPECT_EQ(kernel->Find(std::span(
                      reinterpret_cast<const uint8_t*>(bytes.data()), size)),
                  expected == std::string_view::npos ? size : expected)
            << "start=" << start << " size=" << size;
      }
    }
  }
}

TEST(JitTest, JitInt64Kernels_WhenCompiled_MatchScalarResults) {
  std::vector<int64_t> input(4096);
  std::iota(input.begin(), input.end(), int64_t{-2048});
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::CompileFilter(BinaryOperation::kEquals).has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }

  auto filter =
      JitInt64Kernels::CompileFilter(BinaryOperation::kGreaterThanEquals);
  auto projection = JitInt64Kernels::CompileProjection();
  auto sum = JitInt64Kernels::CompileSum();
  if (!filter.has_value() || !projection.has_value() || !sum.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  std::vector<uint8_t> selected(input.size());
  filter->Filter(input.data(), selected.data(), input.size(), 17);
  std::vector<int64_t> projected(input.size());
  projection->Project(input.data(), projected.data(), input.size(), 3, 7);

  for (size_t index = 0; index < input.size(); ++index) {
    EXPECT_EQ(selected[index], input[index] >= 17);
    EXPECT_EQ(projected[index], (input[index] * 3) + 7);
  }
  EXPECT_EQ(sum->Sum(input.data(), input.size()),
            std::accumulate(input.begin(), input.end(), int64_t{0}));
  EXPECT_GT(filter->CompileMilliseconds(), 0.0);
}

TEST(JitTest, OptimizedKernelsHandleUnalignedTailsAndChangedInputs) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  auto filter = JitInt64Kernels::CompileFilter(BinaryOperation::kGreaterThan);
  auto projection = JitInt64Kernels::CompileProjection();
  auto sum = JitInt64Kernels::CompileSum();
  if (!(filter.has_value())) {
    FAIL() << "Expected a value for filter";
  }
  if (!(projection.has_value())) {
    FAIL() << "Expected a value for projection";
  }
  if (!(sum.has_value())) {
    FAIL() << "Expected a value for sum";
  }

  for (size_t count : {0U, 1U, 7U, 8U, 15U, 16U, 31U, 32U, 63U, 65U, 1023U}) {
    std::vector<int64_t> input(count + 2, 0), output(count + 2, 12345);
    std::vector<uint8_t> selected(count + 2, 123);
    for (int64_t generation : {0, 7}) {
      for (size_t i = 1; i <= count; ++i) {
        input[i] = static_cast<int64_t>(i) - 500 + generation;
      }

      filter->Filter(input.data() + 1, selected.data() + 1, count, generation);
      projection->Project(input.data() + 1, output.data() + 1, count, -3, 5);
      const int64_t total = sum->Sum(input.data() + 1, count);

      EXPECT_EQ(total, std::accumulate(input.begin() + 1, input.end() - 1,
                                       int64_t{0}));
      for (size_t i = 1; i <= count; ++i) {
        EXPECT_EQ(selected[i], input[i] > generation);
        EXPECT_EQ(output[i], (input[i] * -3) + 5);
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
  auto sum = JitInt64Kernels::CompileSumChecked();
  auto projection = JitInt64Kernels::CompileProjectionChecked();
  if (!(sum.has_value())) {
    FAIL() << "Expected a value for sum";
  }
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
    bool overflow = false;

    std::ignore = sum->SumChecked(input.data(), count, &overflow);

    // The final sum fits, but adding the first two values overflows.
    EXPECT_TRUE(overflow);

    bool multiply = false, add = false;
    projection->ProjectChecked(input.data(), output.data(), count, 2, 0,
                               &multiply, &add);
    EXPECT_TRUE(multiply);
    EXPECT_FALSE(add);

    input[0] = min;
    projection->ProjectChecked(input.data(), output.data(), count, 1, -1,
                               &multiply, &add);
    EXPECT_FALSE(multiply);
    EXPECT_TRUE(add);

    std::fill(input.begin(), input.end(), 1);
    EXPECT_EQ(sum->SumChecked(input.data(), count, &overflow),
              static_cast<int64_t>(count));
    EXPECT_FALSE(overflow);
  }
}

TEST(JitTest, CompileFilter_ForEveryComparisonOperator_MatchesScalarReference) {
  std::vector<int64_t> input(1024);
  std::iota(input.begin(), input.end(), int64_t{-512});
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::CompileFilter(BinaryOperation::kEquals).has_value()) {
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
    auto kernel = JitInt64Kernels::CompileFilter(op);
    if (!kernel.has_value()) {
      GTEST_FAIL() << "kernel compilation failed";
      return;
    }
    std::vector<uint8_t> selected(input.size());
    kernel->Filter(input.data(), selected.data(), input.size(), constant);
    for (size_t index = 0; index < input.size(); ++index) {
      EXPECT_EQ(selected[index], scalar_match(op, input[index])) << index;
    }
  }
}

TEST(JitTest, JitKernel_MoveAssignment_TransfersKernel) {
  auto filter = JitInt64Kernels::CompileFilter(BinaryOperation::kEquals);
  auto projection = JitInt64Kernels::CompileProjection();
  if (!filter.has_value() || !projection.has_value()) {
    // JIT is optional; skip when LLVM is unavailable (no filter kernel).
    // Reaching here with a filter but no projection is a real failure.
    if (!filter.has_value()) {
      GTEST_SKIP() << "JIT disabled";
    }
    GTEST_FAIL() << "projection kernel compilation failed";
    return;
  }
  std::vector<int64_t> input{1, 2, 3};
  std::vector<int64_t> output(input.size());

  projection = std::move(filter);

  // The no-exception contract turns kernel-kind misuse into a CHECK abort.
  EXPECT_DEATH(
      projection->Project(input.data(), output.data(), input.size(), 2, 1),
      "not a projection kernel");
}

TEST(JitTest,
     CompileFilter_WhenCalledRepeatedly_ReusesCompiledKernelsProcessWide) {
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::CompileFilter(BinaryOperation::kEquals).has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }
  auto first = JitInt64Kernels::CompileFilter(BinaryOperation::kEquals);
  if (!first.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  const double first_ms = first->CompileMilliseconds();

  auto second = JitInt64Kernels::CompileFilter(BinaryOperation::kEquals);
  if (!second.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }

  EXPECT_DOUBLE_EQ(second->CompileMilliseconds(), first_ms);
  EXPECT_GT(first_ms, 0.0);
}

TEST(JitTest, CompileFilter_WithNonComparisonOperator_ReturnsNullopt) {
  EXPECT_FALSE(JitInt64Kernels::CompileFilter(BinaryOperation::kAdd));
  EXPECT_FALSE(JitInt64Kernels::CompileFilter(BinaryOperation::kAnd));
}

TEST(JitTest, JitKernel_WhenInvokingWrongAccessor_ThrowsLogicError) {
  // JIT is optional; skip the kernel tests when LLVM is unavailable.
  if (!JitInt64Kernels::CompileFilter(BinaryOperation::kEquals).has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }
  auto filter = JitInt64Kernels::CompileFilter(BinaryOperation::kLessThan);
  auto projection = JitInt64Kernels::CompileProjection();
  auto sum = JitInt64Kernels::CompileSum();
  if (!filter.has_value() || !projection.has_value() || !sum.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  std::vector<int64_t> input{1, 2, 3};
  std::vector<uint8_t> selected(input.size());
  std::vector<int64_t> output(input.size());

  EXPECT_DEATH(
      projection->Filter(input.data(), selected.data(), input.size(), 0),
      "not a filter kernel");
  EXPECT_DEATH(sum->Filter(input.data(), selected.data(), input.size(), 0),
               "not a filter kernel");
  EXPECT_DEATH(std::ignore = filter->Sum(input.data(), input.size()),
               "not a sum kernel");
  EXPECT_DEATH(sum->Project(input.data(), output.data(), input.size(), 1, 1),
               "not a projection kernel");
}

TEST(JitTest, JitDenseSplitRadixAgg_ExtractScatterAccum) {
  auto scatter = JitDenseSplitRadixAgg::CompileScatter(/*part_shift=*/2);
  auto accum_avg = JitDenseSplitRadixAgg::CompileAccum(/*is_avg=*/true,
                                                       /*check_inf=*/false);
  auto accum_inf = JitDenseSplitRadixAgg::CompileAccum(/*is_avg=*/false,
                                                       /*check_inf=*/true);
  if (!scatter.has_value() || !accum_avg.has_value() ||
      !accum_inf.has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }

  // Test kMulDoubleInt across 2 partitions (part_shift=2 -> 4 local gids/part).
  auto ext_mul =
      JitDenseSplitRadixAgg::CompileExtract(JitDenseSplitRadixAgg::ExtractSpec{
          .op = JitDenseSplitRadixAgg::ExprOp::kMulDoubleInt,
          .use_sel = true,
          .jk_has_null = true,
          .pk0_has_null = true,
          .val_null_mask = 0x03U,
          .part_shift = 2,
      });
  auto ext_coal =
      JitDenseSplitRadixAgg::CompileExtract(JitDenseSplitRadixAgg::ExtractSpec{
          .op = JitDenseSplitRadixAgg::ExprOp::kCoalesceMulZero,
          .use_sel = false,
          .jk_has_null = false,
          .pk0_has_null = false,
          .val_null_mask = 0x03U,
          .part_shift = 2,
      });
  if (!ext_mul.has_value() || !ext_coal.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const auto& ext_mul_program = ext_mul.value();
  const auto& ext_coal_program = ext_coal.value();
  constexpr uint8_t kMaxShift = JitDenseSplitRadixAgg::kMaxPartShift;
  EXPECT_TRUE(JitDenseSplitRadixAgg::CompileScatter(kMaxShift).has_value());
  EXPECT_TRUE(JitDenseSplitRadixAgg::CompileExtract({
                                                        .part_shift = kMaxShift,
                                                    })
                  .has_value());

  // 2 parts * 4 local gids/part = 8 total gids (r_card=4, pk0_card=2).
  // jk_min = 10, key_to_rsubgid: [0, UINT32_MAX, 2, 3] (10->0, 11->skip, 12->2,
  // 13->3) pk0_min = 100, pk0_subgid: [0, 1] (100->0, 101->1) Expect gid =
  // r_subgid * 2 + p_subgid:
  //   (10,100)->gid 0 (part 0, lg 0)
  //   (12,101)->gid 5 (part 1, lg 1)
  //   (13,101)->gid 7 (part 1, lg 3)
  const std::vector<uint32_t> key_to_r{0, UINT32_MAX, 2, 3};
  const std::vector<uint32_t> pk0_lut{0, 1};

  const std::vector<int64_t> jk_vals{10, 10, 11, 12, 13, 12, 10, 99};
  const std::vector<uint8_t> jk_nulls{0, 1, 0, 0, 0, 0, 0, 0};
  const std::vector<int64_t> pk0_vals{100, 100, 100, 101, 101, 101, 100, 100};
  const std::vector<uint8_t> pk0_nulls{0, 0, 0, 0, 1, 0, 0, 0};
  const std::vector<int64_t> v0{
      std::bit_cast<int64_t>(2.5), std::bit_cast<int64_t>(9.0),
      std::bit_cast<int64_t>(9.0), std::bit_cast<int64_t>(4.0),
      std::bit_cast<int64_t>(9.0), std::bit_cast<int64_t>(1.5),
      std::bit_cast<int64_t>(5.0), std::bit_cast<int64_t>(9.0),
  };
  const std::vector<uint8_t> n0{0, 0, 0, 0, 0, 1, 0, 0};
  const std::vector<int64_t> v1{3, 9, 9, 5, 9, 7, 2, 9};
  const std::vector<uint8_t> n1{0, 0, 0, 0, 0, 0, 0, 0};
  // sel touches rows 0..7 (skips NULL jk[1], miss jk[2], NULL pk0[4],
  // out-of-range jk[7]). Valid rows: 0 (gid 0, 2.5*3=7.5), 3 (gid 5, 4*5=20.0),
  // 5 (gid 5, NULL value -> contributes no total), 6 (gid 0, 5*2=10.0).
  // hist[1] is 2 because rows 3 and 5 both map to gid 5; only row 3 has a
  // non-NULL value there.
  const std::vector<uint32_t> sel{0, 1, 2, 3, 4, 6, 7, 5};
  std::vector<uint32_t> out_tg(sel.size(), 0);
  std::vector<double> out_v(sel.size(), 0.0);
  std::array<uint32_t, 2> hist{0, 0};

  // Empty count = 0 check.
  EXPECT_EQ(ext_mul_program.Run(
                0, 8, sel.data(), jk_vals.data(), jk_nulls.data(), 10,
                key_to_r.size(), key_to_r.data(), pk0_vals.data(),
                pk0_nulls.data(), 100, pk0_lut.size(), pk0_lut.data(), 2,
                v0.data(), n0.data(), v1.data(), n1.data(), nullptr, nullptr,
                nullptr, nullptr, 1.0, out_tg.data(), out_v.data(), hist),
            0U);

  const auto run_selected = [&](std::span<const uint32_t> selected,
                                std::span<uint32_t> histogram) {
    return ext_mul_program.Run(
        static_cast<uint32_t>(selected.size()), 8, selected.data(),
        jk_vals.data(), jk_nulls.data(), 10, key_to_r.size(), key_to_r.data(),
        pk0_vals.data(), pk0_nulls.data(), 100, pk0_lut.size(), pk0_lut.data(),
        2, v0.data(), n0.data(), v1.data(), n1.data(), nullptr, nullptr,
        nullptr, nullptr, 1.0, out_tg.data(), out_v.data(), histogram);
  };
  const std::array<uint32_t, 1> invalid_row{8};
  const std::array<uint32_t, 1> row_in_second_partition{3};
  EXPECT_EQ(run_selected(invalid_row, hist),
            JitDenseSplitRadixAgg::kInvalidExtractCount);
  EXPECT_EQ(run_selected(row_in_second_partition, std::span(hist).first(1)),
            JitDenseSplitRadixAgg::kInvalidExtractCount);
  const uint32_t m = run_selected(sel, hist);
  ASSERT_EQ(m, 4U);
  EXPECT_EQ(hist[0], 2U);  // gid 0 twice
  EXPECT_EQ(hist[1], 2U);  // gid 5 twice (one valid, one NULL)

  std::array<std::vector<uint32_t>, 2> part_tg{std::vector<uint32_t>(hist[0]),
                                               std::vector<uint32_t>(hist[1])};
  std::array<std::vector<double>, 2> part_v{std::vector<double>(hist[0]),
                                            std::vector<double>(hist[1])};
  std::array<uint32_t*, 2> dst_gids{part_tg[0].data(), part_tg[1].data()};
  std::array<double*, 2> dst_vals{part_v[0].data(), part_v[1].data()};
  std::array<uint32_t, 2> dst_pos{0, 0};
  scatter->Run(0, out_tg.data(), out_v.data(), dst_gids.data(), dst_vals.data(),
               dst_pos.data());
  scatter->Run(m, out_tg.data(), out_v.data(), dst_gids.data(), dst_vals.data(),
               dst_pos.data());
  EXPECT_EQ(dst_pos[0], hist[0]);
  EXPECT_EQ(dst_pos[1], hist[1]);

  // Verify accum on part 0 & part 1 plus all-NULL group lg=3.
  for (size_t p = 0; p < 2; ++p) {
    if (p == 1) {
      // Inject an all-NULL tuple for local gid 3 (sign bit set).
      part_tg[1].push_back(0x80000003U);
      part_v[1].push_back(999.0);
    }
    std::array<double, 4> sums{};
    std::array<uint64_t, 4> counts{};
    uint64_t mb = 0;
    uint64_t nb = 0;
    uint8_t inf = 0;
    accum_avg->Run(0, part_tg[p].data(), part_v[p].data(), sums.data(),
                   counts.data(), &mb, &nb, &inf);
    EXPECT_EQ(mb, 0ULL);
    accum_avg->Run(static_cast<uint32_t>(part_tg[p].size()), part_tg[p].data(),
                   part_v[p].data(), sums.data(), counts.data(), &mb, &nb,
                   &inf);
    if (p == 0) {
      EXPECT_EQ(mb, 1ULL);
      EXPECT_EQ(nb, 1ULL);
      EXPECT_DOUBLE_EQ(sums[0], 17.5);
      EXPECT_EQ(counts[0], 2ULL);
    } else {
      EXPECT_EQ(mb, (uint64_t{1} << 1U) | (uint64_t{1} << 3U));
      EXPECT_EQ(nb, (uint64_t{1} << 1U));  // lg=3 was NULL-only -> nonnull=0
      EXPECT_DOUBLE_EQ(sums[1], 20.0);
      EXPECT_EQ(counts[1], 1ULL);
    }
  }

  // Test kCoalesceMulZero: NULL value produces 0.0 and valid nonnull=1 bit!
  const std::vector<int64_t> c_jk{10};
  const std::vector<int64_t> c_pk{101};
  const std::vector<int64_t> c_v0{std::bit_cast<int64_t>(9.5)};
  const std::vector<uint8_t> c_n0{1};  // NULL!
  const std::vector<int64_t> c_v1{4};
  const std::vector<uint8_t> c_n1{0};
  std::vector<uint32_t> c_tg(1);
  std::vector<double> c_val(1);
  std::array<uint32_t, 2> c_hist{0, 0};
  ASSERT_EQ(ext_coal_program.Run(
                1, 1, nullptr, c_jk.data(), nullptr, 10, key_to_r.size(),
                key_to_r.data(), c_pk.data(), nullptr, 100, pk0_lut.size(),
                pk0_lut.data(), 2, c_v0.data(), c_n0.data(), c_v1.data(),
                c_n1.data(), nullptr, nullptr, nullptr, nullptr, 1.0,
                c_tg.data(), c_val.data(), c_hist),
            1U);
  EXPECT_EQ(c_tg[0], 1U);  // sign bit NOT set for COALESCE
  EXPECT_DOUBLE_EQ(c_val[0], 0.0);

  // Test check_inf=true overflow detection (finite + finite -> +inf).
  std::array<uint32_t, 2> inf_gids{2U, 2U};
  std::array<double, 2> inf_vals{1e308, 1e308};
  std::array<double, 4> inf_sums{};
  uint64_t imb = 0;
  uint64_t inb = 0;
  uint8_t inf_flag = 0;
  accum_inf->Run(2, inf_gids.data(), inf_vals.data(), inf_sums.data(), nullptr,
                 &imb, &inb, &inf_flag);
  EXPECT_EQ(inf_flag, 1U);
  EXPECT_TRUE(std::isinf(inf_sums[2]));
}

TEST(JitTest, JitPacked2x32HashProbe_ProbeBloomAndBias) {
  auto probe_nobias =
      JitPacked2x32HashProbe::Compile(false, false, false, false);
  auto probe_full = JitPacked2x32HashProbe::Compile(true, true, true, true);
  if (!probe_nobias.has_value() || !probe_full.has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }

  constexpr size_t kHtCap = 16;
  constexpr uint64_t kHtMask = kHtCap - 1;
  constexpr size_t kBloomWords = 4;
  constexpr uint64_t kBloomMask = kBloomWords - 1;
  std::vector<uint64_t> ht_keys(kHtCap, 0);
  std::vector<uint32_t> ht_heads(kHtCap, UINT32_MAX);
  std::vector<uint64_t> bloom(kBloomWords, 0);

  const auto pack_pair = [](int32_t a, int32_t b) noexcept -> uint64_t {
    return (static_cast<uint64_t>(static_cast<uint32_t>(a)) << 32U) |
           static_cast<uint64_t>(static_cast<uint32_t>(b));
  };
  const std::vector<std::pair<int32_t, int32_t>> build_pairs{
      {0, 0},
      {-1, -1},
      {std::numeric_limits<int32_t>::min(),
       std::numeric_limits<int32_t>::max()},
      {42, 7},
  };
  for (uint32_t bid = 0; bid < build_pairs.size(); ++bid) {
    const uint64_t pk =
        pack_pair(build_pairs[bid].first, build_pairs[bid].second);
    const uint64_t h = HashPacked2x32Key(pk);
    InsertPacked2x32Bloom(h, bloom.data(), kBloomMask);
    auto slot = static_cast<size_t>(h & kHtMask);
    while (ht_heads[slot] != UINT32_MAX) {
      slot = (slot + 1) & kHtMask;
    }
    ht_keys[slot] = pk;
    ht_heads[slot] = bid;
  }

  // Test no-bias empty + hit/miss including boundary int32 keys & out-of-int32.
  std::vector<uint32_t> out(8, 123);
  probe_nobias->Probe(0, nullptr, nullptr, nullptr, nullptr, 0, 0, nullptr, 0,
                      ht_keys.data(), ht_heads.data(), kHtMask, out.data());
  EXPECT_EQ(out[0], 123U);

  const std::vector<int64_t> p0{
      0, -1, std::numeric_limits<int32_t>::min(), 42, int64_t{1} << 33, 99};
  const std::vector<int64_t> p1{0, -1, std::numeric_limits<int32_t>::max(),
                                7, 0,  99};
  probe_nobias->Probe(static_cast<uint32_t>(p0.size()), p0.data(), nullptr,
                      p1.data(), nullptr, 0, 0, nullptr, 0, ht_keys.data(),
                      ht_heads.data(), kHtMask, out.data());
  EXPECT_EQ(out[0], 0U);
  EXPECT_EQ(out[1], 1U);
  EXPECT_EQ(out[2], 2U);
  EXPECT_EQ(out[3], 3U);
  EXPECT_EQ(out[4], UINT32_MAX);
  EXPECT_EQ(out[5], UINT32_MAX);

  // Test nulls + bloom + bias (including signed int32/int64 bias + overflow).
  const std::vector<int64_t> bp0{-10, -11, 32,
                                 0,   0,   std::numeric_limits<int32_t>::max()};
  const std::vector<uint8_t> bn0{0, 0, 0, 1, 0, 0};
  const std::vector<int64_t> bp1{-5, -6, 2, 0, 0, 0};
  const std::vector<uint8_t> bn1{0, 0, 0, 0, 1, 0};
  // bias0 = +10, bias1 = +5 -> row 0 becomes (0,0), row 1 becomes (-1,-1),
  // row 2 becomes (42,7), rows 3&4 are NULL, row 5 overflows int32 after bias!
  std::vector<uint32_t> out_full(bp0.size(), 999);
  probe_full->Probe(static_cast<uint32_t>(bp0.size()), bp0.data(), bn0.data(),
                    bp1.data(), bn1.data(), 10, 5, bloom.data(), kBloomMask,
                    ht_keys.data(), ht_heads.data(), kHtMask, out_full.data());
  EXPECT_EQ(out_full[0], 0U);
  EXPECT_EQ(out_full[1], 1U);
  EXPECT_EQ(out_full[2], 3U);
  EXPECT_EQ(out_full[3], UINT32_MAX);
  EXPECT_EQ(out_full[4], UINT32_MAX);
  EXPECT_EQ(out_full[5], UINT32_MAX);
}

TEST(JitTest, JitPacked2x32RadixDedup_PackScatterAndGrowResume) {
  auto pack_nosel = JitPacked2x32RadixDedup::CompilePack(
      /*has_null0=*/true, /*has_null1=*/true, /*use_sel=*/false,
      /*part_shift=*/62);  // 4 partitions (0..3)
  auto pack_sel = JitPacked2x32RadixDedup::CompilePack(
      /*has_null0=*/false, /*has_null1=*/true, /*use_sel=*/true,
      /*part_shift=*/62);
  auto scatter = JitPacked2x32RadixDedup::CompileScatter(/*part_shift=*/62);
  auto dedup = JitPacked2x32RadixDedup::CompileOpenAddrDedup();
  if (!pack_nosel.has_value() || !pack_sel.has_value() ||
      !scatter.has_value() || !dedup.has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }

  // Exercise duplicates, (0,0), (-1,-1), NULLs, and out-of-int32.
  const std::vector<int64_t> k0{0,  -1, 0, 10, 11, 12, 13, 14, int64_t{1} << 40,
                                -1, 10, 0};
  const std::vector<uint8_t> n0{0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0};
  const std::vector<int64_t> k1{0, -1, 5, 20, 21, 22, 23, 24, 9, -1, 20, 0};
  const std::vector<uint8_t> n1{0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0};

  std::vector<uint64_t> out_packed(k0.size());
  std::array<uint32_t, 4> hist{};
  std::vector<uint32_t> fb_rows(k0.size());
  uint32_t packed_cnt = 99;
  uint32_t fb_cnt = 99;

  // Empty count = 0 check.
  pack_nosel->Run(0, nullptr, k0.data(), n0.data(), k1.data(), n1.data(),
                  out_packed.data(), hist.data(), fb_rows.data(), &packed_cnt,
                  &fb_cnt);
  EXPECT_EQ(packed_cnt, 0U);
  EXPECT_EQ(fb_cnt, 0U);

  pack_nosel->Run(static_cast<uint32_t>(k0.size()), nullptr, k0.data(),
                  n0.data(), k1.data(), n1.data(), out_packed.data(),
                  hist.data(), fb_rows.data(), &packed_cnt, &fb_cnt);
  EXPECT_EQ(fb_cnt, 3U);  // rows 2 (n0), 5 (n1), 8 (out-of-int32)
  EXPECT_EQ(fb_rows[0], 2U);
  EXPECT_EQ(fb_rows[1], 5U);
  EXPECT_EQ(fb_rows[2], 8U);
  EXPECT_EQ(packed_cnt, 9U);
  EXPECT_EQ(hist[0] + hist[1] + hist[2] + hist[3], packed_cnt);

  // Selection vector run on non-null k0 rows {0, 1, 5, 10}.
  const std::vector<uint32_t> sel{0, 1, 5, 10};
  std::vector<uint64_t> sel_packed(sel.size());
  std::array<uint32_t, 4> sel_hist{};
  std::vector<uint32_t> sel_fb(sel.size());
  uint32_t sel_pc = 0;
  uint32_t sel_fc = 0;
  pack_sel->Run(static_cast<uint32_t>(sel.size()), sel.data(), k0.data(),
                nullptr, k1.data(), n1.data(), sel_packed.data(),
                sel_hist.data(), sel_fb.data(), &sel_pc, &sel_fc);
  EXPECT_EQ(sel_fc, 1U);
  EXPECT_EQ(sel_fb[0], 5U);
  EXPECT_EQ(sel_pc, 3U);

  // Scatter into per-partition buffers, then dedup with forced grow/resume.
  std::array<std::vector<uint64_t>, 4> parts;
  std::array<uint64_t*, 4> dst_ptrs{};
  std::array<uint32_t, 4> dst_pos{0, 0, 0, 0};
  for (size_t p = 0; p < 4; ++p) {
    parts[p].resize(hist[p]);
    dst_ptrs[p] = parts[p].empty() ? nullptr : parts[p].data();
  }
  scatter->Run(packed_cnt, out_packed.data(), dst_ptrs.data(), dst_pos.data());
  for (size_t p = 0; p < 4; ++p) {
    EXPECT_EQ(dst_pos[p], hist[p]);
  }

  // Test DedupKernel::Run with tiny initial cap=4 (max_load=2) to force
  // grow/resume.
  std::vector<uint64_t> keys_all(out_packed.begin(),
                                 out_packed.begin() + packed_cnt);
  size_t ht_cap = 4;
  std::vector<uint64_t> ht_keys(ht_cap, 0);
  std::vector<uint32_t> ht_gens(ht_cap, 0);
  uint32_t cur_gen = 1;
  auto max_load = static_cast<uint32_t>((ht_cap * 7) / 10);  // 2
  uint32_t n_occ = 0;
  std::vector<int64_t> uk0(max_load);
  std::vector<int64_t> uk1(max_load);
  size_t off = 0;
  size_t resizes = 0;
  while (off < keys_all.size()) {
    const uint32_t done =
        dedup->Run(static_cast<uint32_t>(keys_all.size() - off),
                   keys_all.data() + off, ht_keys.data(), ht_gens.data(),
                   cur_gen, static_cast<uint64_t>(ht_cap - 1), max_load, &n_occ,
                   uk0.data(), uk1.data());
    off += done;
    if (off < keys_all.size()) {
      ++resizes;
      ht_cap *= 2;
      ht_keys.assign(ht_cap, 0);
      ht_gens.assign(ht_cap, 0);
      const auto nmask = static_cast<uint64_t>(ht_cap - 1);
      for (uint32_t j = 0; j < n_occ; ++j) {
        const uint64_t pk =
            (static_cast<uint64_t>(
                 static_cast<uint32_t>(static_cast<int32_t>(uk0[j])))
             << 32U) |
            static_cast<uint64_t>(
                static_cast<uint32_t>(static_cast<int32_t>(uk1[j])));
        auto slot = static_cast<size_t>(HashPacked2x32Key(pk) & nmask);
        while (ht_gens[slot] == cur_gen) {
          slot = (slot + 1) & static_cast<size_t>(nmask);
        }
        ht_keys[slot] = pk;
        ht_gens[slot] = cur_gen;
      }
      max_load = static_cast<uint32_t>((ht_cap * 7) / 10);
      uk0.resize(max_load);
      uk1.resize(max_load);
    }
  }
  EXPECT_GE(resizes, 1U);
  EXPECT_EQ(n_occ, 6U);  // {(0,0), (-1,-1), (10,20), (11,21), (13,23), (14,24)}
}

TEST(JitTest, JitRadixKeyDoubleAgg_AccumulateGrowAndInf) {
  auto agg = JitRadixKeyDoubleAgg::Compile(/*check_inf=*/false);
  auto agg_inf = JitRadixKeyDoubleAgg::Compile(/*check_inf=*/true);
  if (!agg.has_value() || !agg_inf.has_value()) {
    GTEST_SKIP() << "JIT disabled";
  }

  // Test valid + invalid tuples across 12 rows (more than prefetch tail 8)
  // forcing table resize from ht_cap=4 (max_load=2).
  const std::vector<uint64_t> in_keys{100, 200, 100, 300, 400, 500,
                                      600, 200, 500, 700, 100, 600};
  const std::vector<double> in_vals{1.5,  2.0, 2.5, 9.9, 0.5, 4.0,
                                    99.0, 3.0, 1.0, 7.0, 6.0, 88.0};
  const std::vector<uint8_t> in_valids{1, 1, 1, 0, 1, 1, 0, 1, 1, 1, 1, 0};

  size_t cap = 4;
  std::vector<uint64_t> ht_keys(cap, 0);
  std::vector<double> ht_sums(cap, 0.0);
  std::vector<uint64_t> ht_counts(cap, 0);
  std::vector<uint32_t> ht_gens(cap, 0);
  uint32_t cur_gen = 1;
  auto max_load = static_cast<uint32_t>((cap * 7) / 10);  // 2
  std::vector<uint32_t> occupied(max_load);
  uint32_t n_occ = 0;

  // Empty count = 0 check.
  EXPECT_EQ(agg->Accumulate(0, in_keys.data(), in_vals.data(), in_valids.data(),
                            ht_keys.data(), ht_sums.data(), ht_counts.data(),
                            ht_gens.data(), nullptr, cur_gen,
                            static_cast<uint64_t>(cap - 1), max_load,
                            occupied.data(), &n_occ),
            0U);

  size_t off = 0;
  size_t resizes = 0;
  while (off < in_keys.size()) {
    const uint32_t done = agg->Accumulate(
        static_cast<uint32_t>(in_keys.size() - off), in_keys.data() + off,
        in_vals.data() + off, in_valids.data() + off, ht_keys.data(),
        ht_sums.data(), ht_counts.data(), ht_gens.data(), nullptr, cur_gen,
        static_cast<uint64_t>(cap - 1), max_load, occupied.data(), &n_occ);
    off += done;
    if (off < in_keys.size()) {
      ++resizes;
      const size_t new_cap = cap * 2;
      std::vector<uint64_t> nk(new_cap, 0);
      std::vector<double> ns(new_cap, 0.0);
      std::vector<uint64_t> nc(new_cap, 0);
      std::vector<uint32_t> ng(new_cap, 0);
      const auto nml = static_cast<uint32_t>((new_cap * 7) / 10);
      std::vector<uint32_t> nocc(nml);
      const size_t nmask = new_cap - 1;
      for (uint32_t j = 0; j < n_occ; ++j) {
        const uint32_t op = occupied[j];
        const uint64_t k = ht_keys[op];
        auto pos = static_cast<size_t>(HashPacked2x32Key(k)) & nmask;
        while (ng[pos] == cur_gen) {
          pos = (pos + 1) & nmask;
        }
        nk[pos] = k;
        ns[pos] = ht_sums[op];
        nc[pos] = ht_counts[op];
        ng[pos] = cur_gen;
        nocc[j] = static_cast<uint32_t>(pos);
      }
      ht_keys.swap(nk);
      ht_sums.swap(ns);
      ht_counts.swap(nc);
      ht_gens.swap(ng);
      occupied.swap(nocc);
      cap = new_cap;
      max_load = nml;
    }
  }
  EXPECT_GE(resizes, 2U);
  ASSERT_EQ(n_occ, 7U);

  std::unordered_map<uint64_t, std::pair<double, uint64_t>> got;
  for (uint32_t j = 0; j < n_occ; ++j) {
    const uint32_t pos = occupied[j];
    got[ht_keys[pos]] = {ht_sums[pos], ht_counts[pos]};
  }
  EXPECT_DOUBLE_EQ(got[100].first, 10.0);
  EXPECT_EQ(got[100].second, 3ULL);
  EXPECT_DOUBLE_EQ(got[200].first, 5.0);
  EXPECT_EQ(got[200].second, 2ULL);
  EXPECT_DOUBLE_EQ(got[300].first, 0.0);
  EXPECT_EQ(got[300].second, 0ULL);  // valid=0 group created with count=0
  EXPECT_DOUBLE_EQ(got[600].first, 0.0);
  EXPECT_EQ(got[600].second, 0ULL);
  EXPECT_DOUBLE_EQ(got[700].first, 7.0);
  EXPECT_EQ(got[700].second, 1ULL);

  // Generation reuse + check_inf=true overflow check.
  ++cur_gen;
  std::vector<uint8_t> ht_inf(cap, 0);
  n_occ = 0;
  occupied.resize(max_load);
  const std::vector<uint64_t> inf_k{42, 42};
  const std::vector<double> inf_v{1e308, 1e308};
  const std::vector<uint8_t> inf_vld{1, 1};
  ASSERT_EQ(agg_inf->Accumulate(2, inf_k.data(), inf_v.data(), inf_vld.data(),
                                ht_keys.data(), ht_sums.data(),
                                ht_counts.data(), ht_gens.data(), ht_inf.data(),
                                cur_gen, static_cast<uint64_t>(cap - 1),
                                max_load, occupied.data(), &n_occ),
            2U);
  ASSERT_EQ(n_occ, 1U);
  EXPECT_EQ(ht_inf[occupied[0]], 1U);
  EXPECT_TRUE(std::isinf(ht_sums[occupied[0]]));
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/BailoutState/
//     (Goal_CountRows_FullTableHit, Goal_SumValid_FullTableHit)
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/PredicateBallots_All.lean
//     (LimitBeforeFault, Conjunction.MaskedTruth, Conjunction.NullOutput)
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/VectorMemory/
//     (ForwardCopy.DisjointDistance)
TEST(JitTest, JitFrontiersBailoutFullTableHitBallotFirstMatchAndDisjointGuard) {
  // 1. BailoutState.FullTableHit: at capacity (n_occ == max_load), probing
  //    existing keys that collide with other slots must NOT spuriously bail out
  //    in either JitPacked2x32RadixDedup or JitRadixKeyDoubleAgg.
  auto dedup = JitPacked2x32RadixDedup::CompileOpenAddrDedup();
  if (!dedup) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  constexpr uint32_t kCap = 8;
  constexpr uint64_t kMask = kCap - 1;
  constexpr uint32_t kMaxLoad = 4;
  constexpr uint32_t kGen = 1;
  std::vector<uint64_t> ht_keys(kCap, 0);
  std::vector<uint32_t> ht_gens(kCap, 0);
  std::vector<int64_t> out_k0(kMaxLoad, 0);
  std::vector<int64_t> out_k1(kMaxLoad, 0);
  uint32_t n_occ = 0;
  // Insert 4 distinct keys to reach max_load, then replay all 4 keys multiple
  // times (guaranteed collisions in an 8-slot table) -> all must commit!
  const std::vector<uint64_t> dedup_in{10, 20, 30, 40, 10, 20, 30, 40, 40, 10};
  const uint32_t done =
      dedup->Run(static_cast<uint32_t>(dedup_in.size()), dedup_in.data(),
                 ht_keys.data(), ht_gens.data(), kGen, kMask, kMaxLoad, &n_occ,
                 out_k0.data(), out_k1.data());
  EXPECT_EQ(done, dedup_in.size());
  EXPECT_EQ(n_occ, 4U);
  // A genuinely new 5th key must bail out at index 0 with exact uncommitted
  // cursor (`BailReason` / `RestartRow`).
  const uint64_t new_key = 999999ULL;
  EXPECT_EQ(dedup->Run(1, &new_key, ht_keys.data(), ht_gens.data(), kGen, kMask,
                       kMaxLoad, &n_occ, out_k0.data(), out_k1.data()),
            0U);
  EXPECT_EQ(n_occ, 4U);

  // 2. PredicateBallots.LimitBeforeFault & VectorMemory.DisjointDistance:
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  // (a > 0) AND ((b % a) = 0): row 70 matches before a later row 150 divides
  // by zero (in a later 64-lane slice -> LimitBeforeFault returns 70 without
  // faulting!); if row 10 divides by zero before row 20 matches (same 64-lane
  // slice), FilterFirstMatch bails out (returns false) so scalar handles exact
  // earliest event.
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
  if (!prog.has_value()) {
    ADD_FAILURE() << "branchless JIT compilation failed";
    return;
  }

  std::vector<int64_t> a_vals(200, 3);
  std::vector<int64_t> b_vals(200, 1);  // 1 % 3 != 0
  a_vals[70] = 5;
  b_vals[70] = 15;  // match at row 70!
  a_vals[150] = 0;  // would fault if reached, but short-circuited by a > 0
  const std::array<JitColumnInput, 2> cols{
      {{.values = a_vals.data()}, {.values = b_vals.data()}}};
  size_t match_row = 0;
  ASSERT_TRUE(prog->FilterFirstMatch(cols, a_vals.size(), &match_row));
  EXPECT_EQ(match_row, 70U);

  // No-match case returns count.
  b_vals[70] = 16;
  ASSERT_TRUE(prog->FilterFirstMatch(cols, a_vals.size(), &match_row));
  EXPECT_EQ(match_row, a_vals.size());

  // VectorMemory.DisjointDistance: aliasing out_values with an input column
  // must be rejected cleanly instead of violating LLVM `noalias`.
  std::vector<uint8_t> out_nulls(a_vals.size(), 0);
  bool any_null = false;
  EXPECT_FALSE(prog->Evaluate(cols, a_vals.size(), a_vals.data(),
                              out_nulls.data(), &any_null));
}

// Lean proofs:
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/RelationalGuards/
//     (Goal_CorrelatedSub_FoldCompare, Goal_CorrelatedSub_DeadEdge,
//      Goal_CorrelatedSub_OmitOverflow)
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/PrefixKernels/
//     (Goal_SignedSum_PeakEnvelope, Goal_SignedSum_TwoEntryChecks)
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/PackedKeys/
//     (Goal_OrderBiased_ReuseForSort, Goal_MixedDirection_ReverseTie,
//      Goal_CorrelatedDelta_Recover)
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

  // 2. PrefixKernels.SignedSum.PeakEnvelope & TwoEntryChecks:
  constexpr int64_t kMaxI64 = std::numeric_limits<int64_t>::max();
  EXPECT_TRUE(
      JitInt64Kernels::CanUseUncheckedSumWithEnvelope(kMaxI64 - 10, -5, 10));
  EXPECT_FALSE(
      JitInt64Kernels::CanUseUncheckedSumWithEnvelope(kMaxI64 - 10, -5, 11));
  EXPECT_TRUE(JitInt64Kernels::CanUseUncheckedSumForInitialRange(-100, 100, -50,
                                                                 50, 1000));
  EXPECT_FALSE(JitInt64Kernels::CanUseUncheckedSumForInitialRange(
      -100, kMaxI64 - 5, -50, 50, 1000));

  // 3. PackedKeys: OrderBiased (ASC/ASC), MixedDirection (ASC/DESC),
  //    CorrelatedDelta (48-bit unsigned + 16-bit signed delta).
  uint64_t p1 = 0;
  uint64_t p2 = 0;
  ASSERT_TRUE(TryPackOrderBiased2x32(-1, 5, &p1));
  ASSERT_TRUE(TryPackOrderBiased2x32(0, -5, &p2));
  EXPECT_LT(p1, p2);
  EXPECT_EQ(UnpackOrderBiased2x32(p1), (std::pair<int64_t, int64_t>{-1, 5}));
  EXPECT_EQ(UnpackOrderBiased2x32(p2), (std::pair<int64_t, int64_t>{0, -5}));
  EXPECT_FALSE(TryPackOrderBiased2x32(int64_t{1} << 31, 0, &p1));

  ASSERT_TRUE(TryPackMixedDirection2x32(7, 10, &p1));
  ASSERT_TRUE(TryPackMixedDirection2x32(7, 20, &p2));
  EXPECT_LT(p2, p1);  // DESC tie-break: 20 orders before 10!
  EXPECT_EQ(UnpackMixedDirection2x32(p1), (std::pair<int64_t, int64_t>{7, 10}));

  const int64_t big_base = (int64_t{1} << 48) - 1;
  ASSERT_TRUE(TryPackCorrelatedDelta48x16(big_base, big_base - 123, &p1));
  EXPECT_EQ(UnpackCorrelatedDelta48x16(p1),
            (std::pair<int64_t, int64_t>{big_base, big_base - 123}));
  EXPECT_FALSE(TryPackCorrelatedDelta48x16(100, 100 + 32768, &p1));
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
  if (d_bc.has_value()) {
    EXPECT_FALSE(JitBranchlessProgram::Compile(*d_bc, dschema).has_value());
  }
}

TEST(JitTest, KernelAndDenseSplitRadixAggAndPackedProbeCoverBranches) {
  auto masked_sum = JitInt64Kernels::CompileMaskedSum();
  auto kernels =
      JitInt64Kernels::CompileFilterHashProbe(BinaryOperation::kGreaterThan);
  if (!masked_sum || !kernels) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const std::vector<int64_t> vals = {10, 20, 30, 40, 5, 6, 7, 8, 9, 10};
  const std::vector<uint8_t> null_mask = {0, 1, 0, 1, 0, 0, 0, 0, 0, 1};
  const std::vector<int64_t> keys = {1, 2, 1, 2, 1, 2, 1, 2, 1, 2};
  std::vector<size_t> heads = {0, 1, 2, 3};
  std::vector<int64_t> slot_keys = {0, 1, 0, 2};
  uint64_t cursor = 0;
  size_t matched_row = 0;
  size_t accepted = 0;
  size_t head = kernels->FilterHashProbe(vals.data(), keys.data(), vals.size(),
                                         9, heads.data(), slot_keys.data(), 3,
                                         &cursor, &matched_row, &accepted);
  EXPECT_NE(head, SIZE_MAX);

  for (const auto op : {JitDenseSplitRadixAgg::ExprOp::kColDouble,
                        JitDenseSplitRadixAgg::ExprOp::kColInt64,
                        JitDenseSplitRadixAgg::ExprOp::kSubDouble,
                        JitDenseSplitRadixAgg::ExprOp::kAddDouble,
                        JitDenseSplitRadixAgg::ExprOp::kSubDivConst,
                        JitDenseSplitRadixAgg::ExprOp::kSubSubAddDivConst,
                        JitDenseSplitRadixAgg::ExprOp::kMulDoubleInt,
                        JitDenseSplitRadixAgg::ExprOp::kCoalesceMulZero,
                        JitDenseSplitRadixAgg::ExprOp::kMulDoubleDouble,
                        JitDenseSplitRadixAgg::ExprOp::kCoalesceMulDoubleZero,
                        JitDenseSplitRadixAgg::ExprOp::kMulIntInt,
                        JitDenseSplitRadixAgg::ExprOp::kCoalesceMulIntZero}) {
    JitDenseSplitRadixAgg::ExtractSpec spec;
    spec.op = op;
    spec.part_shift = 2;
    spec.val_null_mask = 0x3;
    auto ext = JitDenseSplitRadixAgg::CompileExtract(spec);
    EXPECT_TRUE(ext.has_value());
  }
  auto scatter = JitDenseSplitRadixAgg::CompileScatter(2);
  auto accum = JitDenseSplitRadixAgg::CompileAccum(true, true);
  EXPECT_TRUE(scatter.has_value());
  EXPECT_TRUE(accum.has_value());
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

std::vector<uint8_t> PackLsbCodes(std::span<const uint64_t> codes,
                                  uint8_t bit_width) {
  if (bit_width == 0 || codes.empty()) {
    return {};
  }
  const size_t total_bits = codes.size() * static_cast<size_t>(bit_width);
  std::vector<uint8_t> out((total_bits + 7U) / 8U, 0);
  for (size_t i = 0; i < codes.size(); ++i) {
    const uint64_t code = codes[i];
    for (uint8_t b = 0; b < bit_width; ++b) {
      if (((code >> b) & 1ULL) != 0ULL) {
        const size_t bit_pos = (i * static_cast<size_t>(bit_width)) + b;
        out[bit_pos / 8U] |= static_cast<uint8_t>(1U << (bit_pos % 8U));
      }
    }
  }
  return out;
}

}  // namespace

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
    const std::vector<uint8_t> packed = PackLsbCodes(codes, bw);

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
    const std::vector<uint8_t> packed = PackLsbCodes(codes, bw);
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
    const std::vector<uint8_t> bad_packed = PackLsbCodes(bad_codes, bw);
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
  const std::vector<uint8_t> for_packed = PackLsbCodes(for_codes, 7);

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

  size_t expected_first_match = kRows;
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
      if (ast.Truthy() && expected_first_match == kRows) {
        expected_first_match = i;
      }
    }
  }
  size_t first_match = 0;
  ASSERT_TRUE(jit->FilterFirstMatch(inputs, kRows, &first_match));
  EXPECT_EQ(first_match, expected_first_match);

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
      PackLsbCodes(std::array<uint64_t, 3>{100, 200, 300}, 12);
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
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{0}))));
  auto e0 = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  auto e1 = BinaryExpressionExp(ColumnValueExp("y"), BinaryOperation::kSubtract,
                                ColumnValueExp("x"));
  const std::array<Expression, 2> outputs{e0, e1};

  auto stage = JitStageProgram::TryCompileFilterProject(pred, outputs, schema);
  if (!stage) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 8> x_vals{3, 10, 7, 20, 6, 0, 15, 8};
  const std::array<uint8_t, 8> x_nulls{0, 0, 1, 0, 0, 0, 0, 0};
  const std::array<int64_t, 8> y_vals{5, 0, 9, 30, 4, 1, 99, -2};
  const std::array<uint8_t, 8> y_nulls{0, 0, 0, 0, 1, 0, 0, 0};
  const std::array<JitColumnInput, 2> cols{{
      {.values = x_vals.data(), .nulls = x_nulls.data(), .has_nulls = true},
      {.values = y_vals.data(), .nulls = y_nulls.data(), .has_nulls = true},
  }};
  std::array<int64_t, 8> out0{};
  std::array<int64_t, 8> out1{};
  std::array<uint8_t, 8> null0{};
  std::array<uint8_t, 8> null1{};
  std::array<uint8_t, 2> any_nulls{};
  const std::array<int64_t*, 2> out_val_ptrs{out0.data(), out1.data()};
  const std::array<uint8_t*, 2> out_null_ptrs{null0.data(), null1.data()};
  size_t out_count = 0;

  ASSERT_TRUE(stage->ExecuteFilterProject(
      cols, x_vals.size(), out_val_ptrs, out_null_ptrs, &out_count, any_nulls));

  std::vector<int64_t> exp0;
  std::vector<int64_t> expected_first;
  for (size_t i = 0; i < x_vals.size(); ++i) {
    Row row({(x_nulls[i] != 0U) ? Value() : Value(x_vals[i]),
             (y_nulls[i] != 0U) ? Value() : Value(y_vals[i])});
    Value pv = pred->Evaluate(row, schema);
    if (!pv.IsNull() && pv.Truthy()) {
      exp0.push_back(e0->Evaluate(row, schema).AsInt64());
      expected_first.push_back(e1->Evaluate(row, schema).AsInt64());
    }
  }
  ASSERT_EQ(out_count, exp0.size());
  EXPECT_EQ(any_nulls[0], 0);
  EXPECT_EQ(any_nulls[1], 0);
  for (size_t i = 0; i < out_count; ++i) {
    EXPECT_EQ(out0[i], exp0[i]);
    EXPECT_EQ(out1[i], expected_first[i]);
    EXPECT_EQ(null0[i], 0);
    EXPECT_EQ(null1[i], 0);
  }

  auto pure_proj =
      JitStageProgram::TryCompileFilterProject(nullptr, outputs, schema);
  if (!(pure_proj.has_value())) {
    FAIL() << "Expected a value for pure_proj";
  }
  EXPECT_FALSE(pure_proj->HasPredicate());
  ASSERT_TRUE(pure_proj->ExecuteFilterProject(
      cols, x_vals.size(), out_val_ptrs, out_null_ptrs, &out_count, any_nulls));
  EXPECT_EQ(out_count, x_vals.size());
  EXPECT_EQ(any_nulls[0], 1);
  EXPECT_EQ(any_nulls[1], 1);
  EXPECT_EQ(null0[2], 1);
  EXPECT_EQ(null1[4], 1);
}

TEST(JitTest, StageFilterProjectSelectedRowErrorSemantics) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto pred_nz =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{0})));
  auto pred_ge = BinaryExpressionExp(ColumnValueExp("x"),
                                     BinaryOperation::kGreaterThanEquals,
                                     ConstantValueExp(Value(int64_t{0})));
  auto mod_expr =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kModulo, ColumnValueExp("x"));
  auto add_max = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd,
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())));
  const std::array<Expression, 1> mod_outs{mod_expr};
  const std::array<Expression, 1> ovf_outs{add_max};

  auto safe_mod =
      JitStageProgram::TryCompileFilterProject(pred_nz, mod_outs, schema);
  auto failing_mod =
      JitStageProgram::TryCompileFilterProject(pred_ge, mod_outs, schema);
  auto safe_ovf = JitStageProgram::TryCompileFilterProject(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{1}))),
      ovf_outs, schema);
  if (!safe_mod || !failing_mod || !safe_ovf) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 4> x_vals{0, 3, 0, 4};
  const std::array<JitColumnInput, 1> cols{{{.values = x_vals.data()}}};
  std::array<int64_t, 4> out{};
  std::array<uint8_t, 4> nulls{};
  const std::array<int64_t*, 1> out_ptrs{out.data()};
  const std::array<uint8_t*, 1> null_ptrs{nulls.data()};
  size_t out_count = 0;

  ASSERT_TRUE(safe_mod->ExecuteFilterProject(cols, x_vals.size(), out_ptrs,
                                             null_ptrs, &out_count));
  ASSERT_EQ(out_count, 2U);
  EXPECT_EQ(out[0], 1);
  EXPECT_EQ(out[1], 2);

  EXPECT_FALSE(failing_mod->ExecuteFilterProject(cols, x_vals.size(), out_ptrs,
                                                 null_ptrs, &out_count));

  ASSERT_TRUE(safe_ovf->ExecuteFilterProject(cols, x_vals.size(), out_ptrs,
                                             null_ptrs, &out_count));
  ASSERT_EQ(out_count, 2U);
  EXPECT_EQ(out[0], std::numeric_limits<int64_t>::max());
}

TEST(JitTest, StageFilterProjectCompressedEncodingsAndCacheIsolation) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  auto pred =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{100})));
  auto e0 = BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                                ColumnValueExp("c"));
  auto e1 = BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kSubtract,
                                ColumnValueExp("b"));
  const std::array<Expression, 2> outputs{e0, e1};

  const std::array<JitColumnEncodingSpec, 3> enc_specs{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 12,
       .has_nulls = false},
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .has_nulls = false},
      {.encoding = JitColumnEncoding::kConstant,
       .bit_width = 64,
       .has_nulls = false},
  }};
  const std::array<JitColumnEncodingSpec, 3> flat_specs{{
      {.encoding = JitColumnEncoding::kFlat,
       .bit_width = 64,
       .has_nulls = true},
      {.encoding = JitColumnEncoding::kFlat,
       .bit_width = 64,
       .has_nulls = true},
      {.encoding = JitColumnEncoding::kFlat,
       .bit_width = 64,
       .has_nulls = true},
  }};

  auto compressed = JitStageProgram::TryCompileFilterProject(pred, outputs,
                                                             schema, enc_specs);
  auto flat = JitStageProgram::TryCompileFilterProject(pred, outputs, schema,
                                                       flat_specs);
  if (!compressed || !flat) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  EXPECT_EQ(compressed->ColumnEncodings()[0], enc_specs[0]);
  EXPECT_EQ(flat->ColumnEncodings()[0], flat_specs[0]);

  // Row 0: a=50 (rejected; dict code 99 is OOB on b, must NOT fail!)
  // Row 1: a=150 (survives; b=dict[1]=20, c=7 -> e0=27, e1=130)
  // Row 2: a=250 (survives; b=dict[0]=10, c=7 -> e0=17, e1=240)
  const std::vector<uint8_t> a_packed =
      PackLsbCodes(std::array<uint64_t, 3>{0, 100, 200}, 12);
  const std::array<int64_t, 2> b_dict{10, 20};
  const std::array<uint8_t, 3> b_codes_safe{99, 1, 0};
  const std::array<uint8_t, 3> b_codes_oob{0, 5, 0};

  const std::array<JitColumnInput, 3> safe_cols{{
      {.encoding = JitColumnEncoding::kForBitPack,
       .bit_width = 12,
       .base_value = 50,
       .packed_codes = a_packed.data()},
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .packed_codes = b_codes_safe.data(),
       .dict_values = b_dict.data(),
       .dict_size = b_dict.size()},
      {.encoding = JitColumnEncoding::kConstant, .base_value = 7},
  }};
  const std::array<JitColumnInput, 3> oob_cols{{
      safe_cols[0],
      {.encoding = JitColumnEncoding::kDictInt64,
       .bit_width = 8,
       .packed_codes = b_codes_oob.data(),
       .dict_values = b_dict.data(),
       .dict_size = b_dict.size()},
      safe_cols[2],
  }};

  std::array<int64_t, 3> out0{};
  std::array<int64_t, 3> out1{};
  std::array<uint8_t, 3> n0{};
  std::array<uint8_t, 3> n1{};
  const std::array<int64_t*, 2> out_ptrs{out0.data(), out1.data()};
  const std::array<uint8_t*, 2> null_ptrs{n0.data(), n1.data()};
  size_t out_count = 0;

  ASSERT_TRUE(compressed->ExecuteFilterProject(safe_cols, 3, out_ptrs,
                                               null_ptrs, &out_count));
  ASSERT_EQ(out_count, 2U);
  EXPECT_EQ(out0[0], 27);
  EXPECT_EQ(out1[0], 130);
  EXPECT_EQ(out0[1], 17);
  EXPECT_EQ(out1[1], 240);

  EXPECT_FALSE(compressed->ExecuteFilterProject(oob_cols, 3, out_ptrs,
                                                null_ptrs, &out_count));
}

TEST(JitTest, StageFilterAggregateAllOpsEmptyNullOverflowAndMultiChunk) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto pred_expr =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  auto e_cnt = ColumnValueExp("y");
  auto e_sum = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd, ColumnValueExp("y"));
  auto e_min = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kSubtract, ColumnValueExp("y"));
  auto e_max = BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                                   ColumnValueExp("y"));

  auto pred_bc = BytecodeCompiler::Compile(pred_expr, schema);
  auto cnt_bc = BytecodeCompiler::Compile(e_cnt, schema);
  auto sum_bc = BytecodeCompiler::Compile(e_sum, schema);
  auto min_bc = BytecodeCompiler::Compile(e_min, schema);
  auto max_bc = BytecodeCompiler::Compile(e_max, schema);
  if (!(pred_bc && cnt_bc && sum_bc && min_bc && max_bc)) {
    FAIL() << "Expected a value for pred_bc && cnt_bc && sum_bc && min_bc && "
              "max_bc";
  }

  const std::array<JitStageAggSpec, 5> agg_specs{{
      {.kind = JitStageAggKind::kCountStar, .expr = nullptr},
      {.kind = JitStageAggKind::kCountExpr, .expr = &*cnt_bc},
      {.kind = JitStageAggKind::kSumInt64, .expr = &*sum_bc},
      {.kind = JitStageAggKind::kMinInt64, .expr = &*min_bc},
      {.kind = JitStageAggKind::kMaxInt64, .expr = &*max_bc},
  }};
  auto stage =
      JitStageProgram::CompileFilterAggregate(&*pred_bc, agg_specs, schema);
  if (!stage) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  // Empty batch: all states remain zeroed (COUNT=0, SUM/MIN/MAX have count=0).
  std::array<JitStageAggState, 5> empty_states{};
  uint64_t sel_rows = 99;
  const std::array<int64_t, 1> dummy_v{0};
  const std::array<JitColumnInput, 2> empty_cols{
      {{.values = dummy_v.data()}, {.values = dummy_v.data()}}};
  ASSERT_TRUE(
      stage->ExecuteFilterAggregate(empty_cols, 0, empty_states, &sel_rows));
  EXPECT_EQ(sel_rows, 0U);
  for (const auto& st : empty_states) {
    EXPECT_EQ(st.count, 0U);
    EXPECT_EQ(st.value, 0);
  }

  // Multi-chunk accumulation with NULLs.
  const std::array<int64_t, 4> x1{2, 10, 8, 6};
  const std::array<uint8_t, 4> xn1{0, 0, 0, 1};
  const std::array<int64_t, 4> y1{1, 4, 99, 2};
  const std::array<uint8_t, 4> y_null_one{0, 0, 1, 0};
  const std::array<int64_t, 3> x2{20, 7, 5};
  const std::array<int64_t, 3> y2{-5, 3, 100};

  std::array<JitStageAggState, 5> states{};
  const std::array<JitColumnInput, 2> c1{{
      {.values = x1.data(), .nulls = xn1.data(), .has_nulls = true},
      {.values = y1.data(), .nulls = y_null_one.data(), .has_nulls = true},
  }};
  const std::array<JitColumnInput, 2> c2{{
      {.values = x2.data()},
      {.values = y2.data()},
  }};
  uint64_t sel1 = 0;
  uint64_t sel2 = 0;

  ASSERT_TRUE(stage->ExecuteFilterAggregate(c1, x1.size(), states, &sel1));
  ASSERT_TRUE(stage->ExecuteFilterAggregate(c2, x2.size(), states, &sel2));

  // Surviving rows:
  //   c1[1]: (10, 4)   -> 3*10+4=34, 10-4=6, 10+4=14
  //   c1[2]: (8, NULL) -> COUNT(*) counts it, others skip NULL
  //   c2[0]: (20, -5)  -> 3*20-5=55, 20-(-5)=25, 20-5=15
  //   c2[1]: (7, 3)    -> 3*7+3=24, 7-3=4, 7+3=10
  EXPECT_EQ(sel1, 2U);
  EXPECT_EQ(sel2, 2U);
  EXPECT_EQ(states[0].value, 4);
  EXPECT_EQ(states[1].value, 3);
  EXPECT_EQ(states[2].value, 34 + 55 + 24);
  EXPECT_EQ(states[2].count, 3U);
  EXPECT_EQ(states[3].value, 4);
  EXPECT_EQ(states[3].count, 3U);
  EXPECT_EQ(states[4].value, 15);
  EXPECT_EQ(states[4].count, 3U);

  // Checked INT64 SUM overflow leaves states[2].value/count untouched and sets
  // overflow=1.
  const int64_t prev_sum = states[2].value;
  const uint64_t prev_cnt = states[2].count;
  const std::array<int64_t, 1> x_ovf{10};
  const std::array<int64_t, 1> y_ovf{std::numeric_limits<int64_t>::max() - 50};
  const std::array<JitColumnInput, 2> c_ovf{
      {{.values = x_ovf.data()}, {.values = y_ovf.data()}}};

  EXPECT_FALSE(stage->ExecuteFilterAggregate(c_ovf, 1, states));
  EXPECT_EQ(states[2].overflow, 1);
  EXPECT_EQ(states[2].value, prev_sum);
  EXPECT_EQ(states[2].count, prev_cnt);

  // Cross-worker MergeAggState overflow detection.
  JitStageAggState w1{.value = std::numeric_limits<int64_t>::max() - 5,
                      .count = 1};
  JitStageAggState w2{.value = 10, .count = 1};
  EXPECT_FALSE(
      JitStageProgram::MergeAggState(JitStageAggKind::kSumInt64, &w1, w2));
  EXPECT_EQ(w1.overflow, 1);
}

TEST(JitTest, StageFilterAggregateMergeDetectsIntermediateSumOverflow) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto x_bc = BytecodeCompiler::Compile(
      ColumnValueExp("x"), schema, BytecodeCompiler::Context::kValue);
  if (!(x_bc.has_value())) {
    FAIL() << "Expected a value for x_bc";
  }
  const std::array<JitStageAggSpec, 1> specs{
      JitStageAggSpec{.kind = JitStageAggKind::kSumInt64, .expr = &*x_bc}};
  auto stage = JitStageProgram::CompileFilterAggregate(nullptr, specs, schema);
  if (!stage.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 1> w0_vals{std::numeric_limits<int64_t>::max()};
  const std::array<int64_t, 2> w1_vals{1, -1};
  std::array<JitStageAggState, 1> w0_state{};
  std::array<JitStageAggState, 1> w1_state{};
  ASSERT_TRUE(stage->ExecuteFilterAggregate(
      std::array<JitColumnInput, 1>{{{.values = w0_vals.data()}}}, 1,
      w0_state));
  ASSERT_TRUE(stage->ExecuteFilterAggregate(
      std::array<JitColumnInput, 1>{{{.values = w1_vals.data()}}}, 2,
      w1_state));

  EXPECT_FALSE(JitStageProgram::MergeAggState(JitStageAggKind::kSumInt64,
                                              w0_state.data(), w1_state[0]));
  EXPECT_EQ(w0_state[0].overflow, 1);

  const std::array<int64_t, 1> n0_vals{std::numeric_limits<int64_t>::min()};
  const std::array<int64_t, 2> n1_vals{-1, 1};
  std::array<JitStageAggState, 1> n0_state{};
  std::array<JitStageAggState, 1> n1_state{};
  ASSERT_TRUE(stage->ExecuteFilterAggregate(
      std::array<JitColumnInput, 1>{{{.values = n0_vals.data()}}}, 1,
      n0_state));
  ASSERT_TRUE(stage->ExecuteFilterAggregate(
      std::array<JitColumnInput, 1>{{{.values = n1_vals.data()}}}, 2,
      n1_state));

  EXPECT_FALSE(JitStageProgram::MergeAggState(JitStageAggKind::kSumInt64,
                                              n0_state.data(), n1_state[0]));
  EXPECT_EQ(n0_state[0].overflow, 1);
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

  const auto a_bc = BytecodeCompiler::Compile(
      ColumnValueExp("a"), schema, BytecodeCompiler::Context::kValue);
  if (!(a_bc.has_value())) {
    FAIL() << "Expected a value for a_bc";
  }
  const std::array<BytecodeProgram, 1> outs{*a_bc};
  auto stage_lax =
      JitStageProgram::CompileFilterProject(&lax_prog, outs, schema);
  auto stage_strict =
      JitStageProgram::CompileFilterProject(&strict_prog, outs, schema);
  if (!(stage_lax.has_value())) {
    FAIL() << "Expected a value for stage_lax";
  }
  if (!(stage_strict.has_value())) {
    FAIL() << "Expected a value for stage_strict";
  }

  std::array<int64_t*, 1> out_vals{&out_val};
  std::array<uint8_t*, 1> out_nulls{&out_null};
  size_t out_cnt = 0;
  EXPECT_TRUE(
      stage_lax->ExecuteFilterProject(cols, 1, out_vals, out_nulls, &out_cnt));
  EXPECT_FALSE(stage_strict->ExecuteFilterProject(cols, 1, out_vals, out_nulls,
                                                  &out_cnt));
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
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  const Expression pred =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{1})));
  const std::array<Expression, 1> outs{ColumnValueExp("a")};
  auto stage = JitStageProgram::TryCompileFilterProject(pred, outs, schema);
  if (!stage.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::array<int64_t, 4> a_vals{0, 5, 1, 9};
  const std::array<JitColumnInput, 1> cols{{{.values = a_vals.data()}}};
  std::array<int64_t, 4> out_v{};
  std::array<uint8_t, 4> out_n{};
  std::array<uint32_t, 4> sel_idx{};
  std::array<int64_t*, 1> out_vals{out_v.data()};
  std::array<uint8_t*, 1> out_nulls{out_n.data()};
  size_t out_cnt = 0;

  ASSERT_TRUE(stage->ExecuteFilterProject(cols, 4, out_vals, out_nulls,
                                          &out_cnt, {}, sel_idx.data()));

  ASSERT_EQ(out_cnt, 2U);
  EXPECT_EQ(out_v[0], 5);
  EXPECT_EQ(out_v[1], 9);
  EXPECT_EQ(sel_idx[0], 1U);
  EXPECT_EQ(sel_idx[1], 3U);
}

TEST(JitTest, TpdeTier1DirectArm64JitCorrectnessAndCompileLatency) {
  Schema schema("tpde",
                {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("c", ValueType::kInt64)});
  // Test arithmetic, comparisons, range, NULL propagation, and overflow check.
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ColumnValueExp("b")),
      BinaryOperation::kLessThan, ColumnValueExp("c"));

  const ScopedEnvVar enable_tpde_correctness("TINYLAMB_ENABLE_TPDE_JIT", "1");
  auto prog = JitBranchlessProgram::TryCompile(expr, schema);
  if (!(prog.has_value())) {
    FAIL() << "Expected a value for prog";
  }
  auto fprog = JitBranchlessProgram::TryCompile(pred, schema);
  if (!(fprog.has_value())) {
    FAIL() << "Expected a value for fprog";
  }

  const std::array<int64_t, 5> a{1, 10, -5, 100, 0};
  const std::array<int64_t, 5> b{2, 20, 10, 5, 7};
  const std::array<int64_t, 5> c{10, 25, 6, 105, 8};
  const std::array<uint8_t, 5> a_null{0, 0, 1, 0, 0};
  const std::array<JitColumnInput, 2> eval_cols{
      {{.values = a.data(), .nulls = a_null.data(), .has_nulls = true},
       {.values = b.data()}}};
  std::array<int64_t, 5> out_v{};
  std::array<uint8_t, 5> out_n{};
  bool any_null = false;
  ASSERT_TRUE(
      prog->Evaluate(eval_cols, 5, out_v.data(), out_n.data(), &any_null));
  EXPECT_TRUE(any_null);
  EXPECT_EQ(out_n[0], 0);
  EXPECT_EQ(out_v[0], 5);
  EXPECT_EQ(out_n[1], 0);
  EXPECT_EQ(out_v[1], 50);
  EXPECT_EQ(out_n[2], 1);
  EXPECT_EQ(out_n[3], 0);
  EXPECT_EQ(out_v[3], 305);
  EXPECT_EQ(out_n[4], 0);
  EXPECT_EQ(out_v[4], 7);

  // Overflow check must trip when a * 3 overflows signed INT64 on a non-null
  // row.
  const std::array<int64_t, 2> ov_a{std::numeric_limits<int64_t>::max(), 1};
  const std::array<int64_t, 2> ov_b{0, 2};
  const std::array<JitColumnInput, 2> ov_cols{
      {{.values = ov_a.data()}, {.values = ov_b.data()}}};
  std::array<int64_t, 2> ov_out{};
  std::array<uint8_t, 2> ov_null{};
  EXPECT_FALSE(
      prog->Evaluate(ov_cols, 2, ov_out.data(), ov_null.data(), &any_null));

  // Filter check: a + b < c -> {3<10:1, 30<25:0, NULL:0, 105<105:0, 7<8:1}.
  const std::array<JitColumnInput, 3> filt_cols{
      {{.values = a.data(), .nulls = a_null.data(), .has_nulls = true},
       {.values = b.data()},
       {.values = c.data()}}};
  std::array<uint8_t, 5> keep{};
  ASSERT_TRUE(fprog->Filter(filt_cols, 5, keep.data()));
  EXPECT_EQ(keep[0], 1);
  EXPECT_EQ(keep[1], 0);
  EXPECT_EQ(keep[2], 0);
  EXPECT_EQ(keep[3], 0);
  EXPECT_EQ(keep[4], 1);

  // Cold compile latency A/B across 8 distinct structures (disabling
  // FastCompose constant pooling so every structure compiles cold).
  auto build_distinct_expr = [](int k) -> Expression {
    Expression cur = ColumnValueExp("a");
    for (int i = 0; i < k; ++i) {
      cur = BinaryExpressionExp(
          cur, i % 2 == 0 ? BinaryOperation::kAdd : BinaryOperation::kSubtract,
          ColumnValueExp(i % 3 == 0 ? "b" : "c"));
    }
    return BinaryExpressionExp(cur, BinaryOperation::kGreaterThan,
                               ConstantValueExp(Value(int64_t{42 + k})));
  };

  double tpde_total_ms = 0.0;
  double llvm_total_ms = 0.0;
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  {
    const ScopedEnvVar enable_tpde("TINYLAMB_ENABLE_TPDE_JIT", "1");
    for (int k = 1; k <= 8; ++k) {
      auto p = JitBranchlessProgram::TryCompile(build_distinct_expr(k), schema);
      if (!(p.has_value())) {
        FAIL() << "Expected a value for p";
      }
      tpde_total_ms += p->CompileMilliseconds();
    }
  }
  const ScopedEnvVar disable_tpde("TINYLAMB_DISABLE_TPDE_JIT", "1");
  for (int k = 9; k <= 16; ++k) {
    auto p = JitBranchlessProgram::TryCompile(build_distinct_expr(k), schema);
    if (!(p.has_value())) {
      FAIL() << "Expected a value for p";
    }
    llvm_total_ms += p->CompileMilliseconds();
  }

  std::cout << "TPDE_JIT_BENCH tpde_8_cold_ms=" << tpde_total_ms
            << " llvm_8_cold_ms=" << llvm_total_ms
            << " speedup=" << (llvm_total_ms / std::max(tpde_total_ms, 1e-6))
            << "x\n";
#if defined(__APPLE__) && defined(__aarch64__)
  EXPECT_LT(tpde_total_ms, llvm_total_ms);
#endif
}

TEST(JitTest, BranchlessProgramCompilesVariantsOnDemand) {
  const Schema schema("lazy_var", {Column("a", ValueType::kInt64),
                                   Column("b", ValueType::kInt64)});
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{7}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  const ScopedEnvVar disable_tpde("TINYLAMB_DISABLE_TPDE_JIT", "1");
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
  const ScopedEnvVar disable_tpde("TINYLAMB_DISABLE_TPDE_JIT", "1");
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
#ifdef TINYLAMB_HAS_LLVM
  const uint64_t removals_before =
      jit_detail::SharedOrcJitEngine::Global().TotalRemovalsForTest();
#endif
  const size_t reclaimed =
      jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);

  for (size_t wid = 0; wid < kWorkers; ++wid) {
    EXPECT_EQ(shared_out[wid], static_cast<int64_t>((wid + 1) * 19 + 5));
    int64_t expected_distinct = static_cast<int64_t>(wid + 1);
    for (size_t k = 0; k <= wid; ++k) {
      expected_distinct += static_cast<int64_t>(101 + k);
    }
    EXPECT_EQ(distinct_out[wid], expected_distinct);
    ASSERT_TRUE(held_progs[wid].has_value());
    const std::array<int64_t, 1> a{static_cast<int64_t>(wid + 1)};
    const std::array<JitColumnInput, 1> a_col{{{.values = a.data()}}};
    int64_t v = 0;
    uint8_t n = 0;
    bool any_null = false;
    EXPECT_TRUE(held_progs[wid]->Evaluate(a_col, 1, &v, &n, &any_null));
    EXPECT_EQ(v, expected_distinct);
  }
  for (auto& prog : held_progs) {
    prog.reset();
  }
#ifdef TINYLAMB_HAS_LLVM
  EXPECT_GT(before_reclaim_bytes, 0U);
  EXPECT_GT(reclaimed, 0U);
  EXPECT_GT(jit_detail::SharedOrcJitEngine::Global().TotalRemovalsForTest(),
            removals_before);
#else
  (void)before_reclaim_bytes;
  (void)reclaimed;
#endif
}

TEST(JitTest, BranchlessLazyVariantUpdatesCacheRegistryBytes) {
  const Schema schema("lazy_bytes", {Column("a", ValueType::kInt64),
                                     Column("b", ValueType::kInt64)});
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{23}))),
      BinaryOperation::kAdd, ColumnValueExp("b"));
  const ScopedEnvVar disable_fast_compose("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  const ScopedEnvVar disable_tpde("TINYLAMB_DISABLE_TPDE_JIT", "1");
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

TEST(JitTest, BranchlessParameterizesInRangeDivAndModConstants) {
  const Schema schema("param_ops", {Column("x", ValueType::kInt64)});
  const ScopedEnvVar enable_fc("TINYLAMB_DISABLE_FAST_COMPOSE", "0");
  const ScopedEnvVar disable_tpde("TINYLAMB_DISABLE_TPDE_JIT", "1");
  ASSERT_TRUE(JitBranchlessProgram::IsFastComposeEnabled());

  auto make_in_range_bc = [&](int64_t lo, int64_t hi) {
    std::vector<Expression> elems;
    for (int64_t v = lo; v <= hi; ++v) {
      elems.push_back(ConstantValueExp(Value(v)));
    }
    const Expression expr =
        InExpressionExp(ColumnValueExp("x"), std::move(elems));
    auto bc = BytecodeCompiler::Compile(expr, schema);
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
  ASSERT_TRUE(in2.has_value());
  auto div1 = JitBranchlessProgram::Compile(make_divmod_bc(true, 7), schema);
  auto div2 = JitBranchlessProgram::Compile(make_divmod_bc(true, -13), schema);
  auto mod1 = JitBranchlessProgram::Compile(make_divmod_bc(false, 7), schema);
  auto mod2 = JitBranchlessProgram::Compile(make_divmod_bc(false, 11), schema);
  ASSERT_TRUE(div1.has_value());
  ASSERT_TRUE(div2.has_value());
  ASSERT_TRUE(mod1.has_value());
  ASSERT_TRUE(mod2.has_value());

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
  const ScopedEnvVar ls_zero("TINYLAMB_DISABLE_LITERAL_SEARCH_JIT", "false");
  const ScopedEnvVar gh_zero("TINYLAMB_DISABLE_GROUP_HASH_JIT", "off");
  const ScopedEnvVar opt_zero("TINYLAMB_JIT_DISABLE_OPT", "0");

  auto ls = JitLiteralSearch::Compile("needle");
  auto gh = JitGroupHash::Compile();
  if (!ls.has_value() || !gh.has_value()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  const std::string_view hay = "haystack_needle_end";
  EXPECT_EQ(ls->Find(std::span<const uint8_t>(
                reinterpret_cast<const uint8_t*>(hay.data()), hay.size())),
            9U);

  const ScopedEnvVar fc_one("TINYLAMB_DISABLE_FAST_COMPOSE", "1");
  EXPECT_FALSE(JitBranchlessProgram::IsFastComposeEnabled());
  const ScopedEnvVar ls_one("TINYLAMB_DISABLE_LITERAL_SEARCH_JIT", "1");
  EXPECT_FALSE(JitLiteralSearch::Compile("needle").has_value());
}

TEST(JitTest, BytesKernelsAndUnsupportedCompositeTypesFallback) {
  auto eq_kernel = JitBytesKernels::CompileEqualsConst();
  auto len_kernel = JitBytesKernels::CompileByteLength();
  auto fp_kernel = JitStringFingerprint::Compile();
  auto lit_kernel = JitLiteralSearch::Compile(std::string_view("\x00\xff", 2));
  if (!eq_kernel || !len_kernel || !fp_kernel || !lit_kernel) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }

  const std::string payload =
      std::string("a\x00\xff", 3) + std::string("\x00\xff", 2) + "tail";
  const std::array<uint32_t, 5> starts{0, 3, 5, 0, 99};
  const std::array<uint32_t, 5> ends{3, 5, 9, 3, 105};
  const std::array<uint8_t, 5> nulls{0, 0, 0, 1, 0};
  std::array<uint8_t, 5> keep{};
  std::array<int64_t, 5> lengths{};
  std::array<uint8_t, 5> out_nulls{};

  const std::string needle("\x00\xff", 2);
  eq_kernel->FilterEquals(payload.data(), payload.size(), starts.data(),
                          ends.data(), nulls.data(), needle.data(),
                          needle.size(), 5, keep.data());
  len_kernel->ComputeByteLength(payload.size(), starts.data(), ends.data(),
                                nulls.data(), 5, lengths.data(),
                                out_nulls.data());

  EXPECT_EQ(keep, (std::array<uint8_t, 5>{0, 1, 0, 0, 0}));
  EXPECT_EQ(lengths, (std::array<int64_t, 5>{3, 2, 4, 0, 0}));
  EXPECT_EQ(out_nulls, (std::array<uint8_t, 5>{0, 0, 0, 1, 0}));

  EXPECT_EQ(
      lit_kernel->Find(std::span<const uint8_t>(
          reinterpret_cast<const uint8_t*>(payload.data()), payload.size())),
      1U);

  std::array<uint64_t, 2> hashes{};
  fp_kernel->Hash(payload.data(), payload.size(), starts.data(), ends.data(),
                  hashes.data(), 2, 12345ULL);
  EXPECT_EQ(hashes[0], JitStringFingerprint::Scalar(
                           std::string_view(payload.data(), 3), 12345ULL));
  EXPECT_EQ(hashes[1], JitStringFingerprint::Scalar(
                           std::string_view(payload.data() + 3, 2), 12345ULL));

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

}  // namespace tinylamb
