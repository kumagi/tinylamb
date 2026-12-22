/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::shared_ptr<WindowFunctionCallExpression> MakeWindow(
    const std::string& fn, const std::string& arg_col, bool with_order,
    bool rows_frame) {
  auto w = std::make_shared<WindowFunctionCallExpression>();
  w->function = fn;
  if (!arg_col.empty()) {
    w->args = {ColumnValueExp(arg_col)};
  }
  w->partition_by = {ColumnValueExp("g")};
  if (with_order) {
    WindowOrderTerm term;
    term.expression = ColumnValueExp("ts");
    term.ascending = true;
    w->order_by = {term};
  }
  if (rows_frame) {
    w->has_frame = true;
    w->frame_unit = WindowFrameUnit::kRows;
    w->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
    w->frame_end.type = WindowFrameBoundType::kCurrentRow;
  }
  return w;
}

class WindowCoEvalTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ = Database::Create("window_coeval-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  void TearDown() override {
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
};

TEST_F(WindowCoEvalTest, RangeOffsetExpressionUsesSessionTimeZone) {
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64)});
  auto window = MakeWindow("COUNT", "", true, true);
  window->frame_unit = WindowFrameUnit::kRange;
  window->frame_start.type = WindowFrameBoundType::kOffsetPreceding;
  window->frame_start.offset = FunctionCallExp(
      "unix_date",
      {CastExpressionExp(ConstantValueExp(Value("1970-01-01 23:45:00 UTC")),
                         "DATE")});
  std::vector<Row> rows;
  for (int64_t i = 0; i < 16384; ++i)
    rows.emplace_back(Row({Value(1), Value(i)}));
  std::vector<Value> actual;

  const auto saved = GetDefaultTimeZone();
  SetDefaultTimeZone("+09:00");
  const auto status = relational_detail::ComputeOneWindow(
      *context_, *window, rows, schema, nullptr, {}, &actual);
  SetDefaultTimeZone(saved);

  ASSERT_SUCCESS(status);
  ASSERT_EQ(actual.size(), rows.size());
  EXPECT_EQ(actual.front(), Value(1));
  EXPECT_EQ(std::count(actual.begin(), actual.end(), Value(2)), 16383);
}

TEST_F(WindowCoEvalTest, ExactParityMixedRankingPrefixAndWholePartition) {
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
            Column("v", ValueType::kInt64), Column("d", ValueType::kDouble)});
  auto rng = SeededTestRng<std::mt19937_64>(12345);
  std::vector<Row> rows;
  rows.reserve(2048);
  for (size_t i = 0; i < 2048; ++i) {
    Value g = (i % 19 == 0) ? Value() : Value(static_cast<int64_t>(rng() % 32));
    // Intentionally small domain for ts to exercise peer groups and ties.
    Value ts =
        (i % 23 == 0) ? Value() : Value(static_cast<int64_t>(rng() % 15));
    Value v =
        (i % 13 == 0) ? Value() : Value(static_cast<int64_t>(rng() % 200) - 50);
    Value d = (i % 17 == 0) ? Value()
                            : Value(static_cast<double>(rng() % 1000) * 0.25);
    rows.emplace_back(Row({g, ts, v, d}));
  }

  std::vector<std::shared_ptr<WindowFunctionCallExpression>> specs;
  specs.push_back(MakeWindow("ROW_NUMBER", "", true, false));
  specs.push_back(MakeWindow("RANK", "", true, false));
  specs.push_back(MakeWindow("DENSE_RANK", "", true, false));
  specs.push_back(MakeWindow("PERCENT_RANK", "", true, false));
  specs.push_back(MakeWindow("CUME_DIST", "", true, false));
  specs.push_back(MakeWindow("SUM", "v", true, true));
  specs.push_back(MakeWindow("AVG", "v", true, false));
  specs.push_back(MakeWindow("MIN", "v", true, false));
  specs.push_back(MakeWindow("MAX", "v", false, false));
  specs.push_back(MakeWindow("SUM", "v", false, false));
  specs.push_back(MakeWindow("COUNT", "*", false, false));
  specs.push_back(MakeWindow("MIN", "d", true, true));
  specs.push_back(MakeWindow("MAX", "d", false, false));

  std::vector<const WindowFunctionCallExpression*> ptrs;
  ptrs.reserve(specs.size());
  for (const auto& s : specs) {
    ptrs.push_back(s.get());
  }

  std::vector<std::vector<Value>> legacy_out;
  std::vector<std::vector<Value>> coeval_out;
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true),
            Status::kSuccess);

  ASSERT_EQ(coeval_out.size(), legacy_out.size());
  for (size_t w = 0; w < ptrs.size(); ++w) {
    ASSERT_EQ(coeval_out[w].size(), legacy_out[w].size()) << "w=" << w;
    for (size_t r = 0; r < rows.size(); ++r) {
      const Value& a = coeval_out[w][r];
      const Value& b = legacy_out[w][r];
      ASSERT_EQ(a.type, b.type) << "w=" << w << " r=" << r;
      if (a.type == ValueType::kDouble && specs[w]->function != "CUME_DIST") {
        EXPECT_NEAR(a.value.double_value, b.value.double_value, 1e-12)
            << "w=" << w << " r=" << r;
      } else {
        EXPECT_EQ(a, b) << "w=" << w << " r=" << r;
      }
    }
  }
}

TEST_F(WindowCoEvalTest, LargePartitionSortPreservesStableRowNumbers) {
  constexpr size_t n = 10243;
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kDouble),
            Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  // Explicit ASC NULLS LAST ranks keep the reference independent of the
  // numeric key encoder. NaNs and signed zeros form two sets of peers.
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  const auto inf = std::numeric_limits<double>::infinity();
  const std::array<Value, 9> keys{Value(nan),  Value(-nan), Value(-inf),
                                  Value(-2.5), Value(-0.0), Value(+0.0),
                                  Value(1.25), Value(inf),  Value()};
  constexpr std::array<int, 9> ranks{0, 0, 1, 2, 3, 3, 4, 5, 6};
  auto index = [&](size_t i) { return (i * 7) % keys.size(); };
  auto rank = [&](size_t i) { return ranks[index(i)]; };
  auto a = [](size_t i) { return static_cast<int64_t>(i * 5 % 13); };
  auto b = [](size_t i) { return static_cast<int64_t>(i * 3 % 17); };
  std::vector<Row> rows;
  rows.reserve(n);
  for (size_t i = 0; i < n; ++i)
    rows.emplace_back(
        Row({Value(1), keys[index(i)], Value(a(i)), Value(b(i))}));

  QueryMemoryCoordinator coordinator(nullptr);
  auto check = [&](std::vector<WindowOrderTerm> terms, auto less) {
    auto window = MakeWindow("ROW_NUMBER", "", false, false);
    window->order_by = std::move(terms);
    std::vector<size_t> order(n);
    std::iota(order.begin(), order.end(), size_t{0});
    std::stable_sort(order.begin(), order.end(), less);
    for (size_t bytes : {size_t{1}, size_t{2} << 20}) {
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coordinator.AcquireGrant(bytes));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &grant);
      std::vector<Value> actual;

      ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
          *context_, *window, rows, schema, nullptr, {}, &actual));

      EXPECT_EQ(grant.UsedBytes(), 0U);
      if (bytes == 1)
        EXPECT_EQ(metrics.op_peak_bytes.load(), 0U);
      else if (ParallelWorkerCount(n / 2048) > 1)
        EXPECT_GT(metrics.op_peak_bytes.load(), 0U);
      ASSERT_EQ(actual.size(), n);
      for (size_t k = 0; k < n; ++k)
        ASSERT_EQ(actual[order[k]], Value(static_cast<int64_t>(k + 1)))
            << "input row " << order[k] << " grant " << bytes;
    }
  };

  check({{ColumnValueExp("ts"), true, false}},
        [&](size_t i, size_t j) { return rank(i) < rank(j); });
  check({{ColumnValueExp("ts"), false, true}, {ColumnValueExp("a"), true}},
        [&](size_t i, size_t j) {
          return rank(i) != rank(j) ? rank(i) > rank(j) : a(i) < a(j);
        });
  check({{BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kSubtract,
                              ColumnValueExp("b")),
          false}},
        [&](size_t i, size_t j) { return a(i) - b(i) > a(j) - b(j); });
}

TEST_F(WindowCoEvalTest, SlidingExtremaRespectFramesAndGrant) {
  constexpr size_t n = 8193;
  constexpr size_t start = 2051, end = 3;
  QueryMemoryCoordinator coordinator(nullptr);
  for (const auto type : {ValueType::kInt64, ValueType::kDate}) {
    const Schema schema(
        "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
              Column("v", type)});
    const auto typed = [type](int64_t x) {
      return type == ValueType::kDate ? Value::DateFromDays(x) : Value(x);
    };
    // Every logical position occurs once, in a different physical order.
    const auto position = [](size_t row) { return row * 37 % n; };
    std::vector<std::optional<int64_t>> ordered(n);
    std::vector<Row> rows;
    rows.reserve(n);
    for (size_t r = 0; r < n; ++r) {
      const size_t k = position(r);
      // A complete frame of NULLs between nonempty ranges.
      if ((k < 2048 || k > 4096) && k % 29 != 0) {
        auto x = static_cast<int64_t>(k * 101 % 4001) - 2000;
        if (k == 1023) x = type == ValueType::kDate ? -3000 : INT64_MIN;
        if (k == 1024) x = type == ValueType::kDate ? 3000 : INT64_MAX;
        ordered[k] = x;
      }
      rows.emplace_back(Row({Value(1), Value(static_cast<int64_t>(n - k)),
                             ordered[k] ? typed(*ordered[k]) : Value()}));
    }
    for (bool minimum : {false, true}) {
      auto window = MakeWindow(minimum ? "MIN" : "MAX", "v", true, true);
      window->order_by.front().ascending = false;
      // A second key avoids a separate encoded-key sort allocation.
      window->order_by.push_back({ColumnValueExp("g")});
      window->frame_start = {
          WindowFrameBoundType::kOffsetPreceding,
          ConstantValueExp(Value(static_cast<int64_t>(start)))};
      window->frame_end = {WindowFrameBoundType::kOffsetPreceding,
                           ConstantValueExp(Value(static_cast<int64_t>(end)))};
      std::vector<Value> expected(n);
      for (size_t r = 0; r < n; ++r) {
        const size_t k = position(r);
        if (k < end) continue;
        std::optional<int64_t> best;
        for (size_t j = k > start ? k - start : 0; j <= k - end; ++j) {
          if (ordered[j] &&
              (!best || (minimum ? *ordered[j] < *best : *ordered[j] > *best)))
            best = ordered[j];
        }
        if (best) expected[r] = typed(*best);
      }

      for (size_t bytes : {size_t{2} << 20, size_t{1}}) {
        ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                              coordinator.AcquireGrant(bytes));
        OocQueryMetrics metrics;
        OocQueryScope scope(&metrics, &grant);
        std::vector<Value> actual;

        ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
            *context_, *window, rows, schema, nullptr, {}, &actual));

        EXPECT_EQ(grant.UsedBytes(), 0U);
        if (bytes == 1)
          EXPECT_EQ(metrics.op_peak_bytes.load(), 0U);
        else
          EXPECT_GT(metrics.op_peak_bytes.load(), 0U);
        ASSERT_EQ(actual.size(), n);
        for (size_t r = 0; r < n; ++r) {
          ASSERT_EQ(actual[r].type, expected[r].type)
              << "position " << position(r);
          ASSERT_EQ(actual[r], expected[r]) << "position " << position(r);
        }
      }
    }
  }
}

TEST_F(WindowCoEvalTest, OrderedPeerFramesRespectKeyDistanceAndGrant) {
  constexpr size_t n = 4127;
  constexpr int64_t groups = 129;
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  // Peer 0 has a NULL key. The other keys are unevenly spaced and cross zero.
  auto peer = [](size_t r) { return static_cast<int64_t>(r * 37 % groups); };
  auto key = [](int64_t g) { return 5 * g + g % 3 - 307; };
  std::vector<Row> rows;
  rows.reserve(n);
  for (size_t r = 0; r < n; ++r) {
    const auto g = peer(r);
    const bool missing = (g >= 30 && g <= 40) || r % 11 == 0;
    const auto v = g * 100 + static_cast<int64_t>(r % 89) - 6500;
    rows.emplace_back(Row(
        {Value(1), g ? Value(key(g)) : Value(), missing ? Value() : Value(v)}));
  }
  QueryMemoryCoordinator coordinator(nullptr);
  for (bool range : {false, true}) {
    const int64_t preceding = range ? 11 : 3;
    const int64_t following = range ? 6 : 1;
    for (auto exclusion :
         {WindowFrameExclusion::kNone, WindowFrameExclusion::kGroup}) {
      for (bool ascending : {false, true}) {
        // Ascending NULLS LAST and descending NULLS FIRST are reverse orders.
        // Compare each input against each peer once, independently of sorting.
        std::array<std::array<Value, 5>, groups> expected;
        auto rank = [](int64_t g) { return g ? g : groups; };
        for (int64_t g = 0; g < groups; ++g) {
          int64_t sum = 0, count = 0, lo = INT64_MAX, hi = INT64_MIN;
          for (size_t r = 0; r < n; ++r) {
            const auto other = peer(r);
            if (exclusion == WindowFrameExclusion::kGroup && g == other)
              continue;
            if (range && (!g || !other) && g != other) continue;
            auto distance = range ? key(other) - key(g) : rank(other) - rank(g);
            if (!ascending) distance = -distance;
            if (distance < -preceding || distance > following ||
                rows[r][2].IsNull())
              continue;
            const auto v = rows[r][2].value.int_value;
            sum += v;
            ++count;
            lo = std::min(lo, v);
            hi = std::max(hi, v);
          }
          expected[g] = {
              count ? Value(sum) : Value(), Value(count),
              count ? Value(lo) : Value(), count ? Value(hi) : Value(),
              count ? Value(static_cast<double>(sum) / count) : Value()};
        }
        std::vector<std::shared_ptr<WindowFunctionCallExpression>> calls;
        std::vector<const WindowFunctionCallExpression*> windows;
        for (auto name : {"SUM", "COUNT", "MIN", "MAX", "AVG"}) {
          auto w = MakeWindow(name, "v", true, true);
          w->exclusion = exclusion;
          w->frame_unit =
              range ? WindowFrameUnit::kRange : WindowFrameUnit::kGroups;
          w->order_by.front().ascending = ascending;
          w->order_by.front().nulls_first = !ascending;
          w->frame_start = {WindowFrameBoundType::kOffsetPreceding,
                            ConstantValueExp(Value(preceding))};
          w->frame_end = {WindowFrameBoundType::kOffsetFollowing,
                          ConstantValueExp(Value(following))};
          windows.push_back(w.get());
          calls.push_back(std::move(w));
        }

        for (size_t bytes : {size_t{2} << 20, size_t{1}}) {
          ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                                coordinator.AcquireGrant(bytes));
          OocQueryMetrics metrics;
          OocQueryScope scope(&metrics, &grant);
          std::vector<std::vector<Value>> out;

          ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
              *context_, windows, rows, schema, nullptr, {}, &out, false));

          EXPECT_EQ(grant.UsedBytes(), 0U);
          if (bytes == 1)
            EXPECT_EQ(metrics.op_peak_bytes.load(), 0U);
          else
            EXPECT_GT(metrics.op_peak_bytes.load(), 0U);
          ASSERT_EQ(out.size(), windows.size());
          for (size_t i = 0; i < windows.size(); ++i) {
            ASSERT_EQ(out[i].size(), n);
            for (size_t r = 0; r < n; ++r)
              ASSERT_EQ(out[i][r], expected[peer(r)][i])
                  << windows[i]->function << " range=" << range
                  << " asc=" << ascending << " peer=" << peer(r);
          }
        }
      }
    }
  }
}

TEST_F(WindowCoEvalTest, ExclusionsClipPartialPeersAndNeverAddAnOutsideRow) {
  using enum WindowFrameExclusion;
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  std::vector<Row> rows{
      Row({Value(1), Value(1), Value(9)}), Row({Value(1), Value(1), Value()}),
      Row({Value(1), Value(1), Value(-3)}), Row({Value(1), Value(2), Value(7)}),
      Row({Value(1), Value(2), Value(5)})};
  for (bool ordered : {false, true}) {
    for (auto exclusion : {kCurrentRow, kGroup, kTies}) {
      for (bool before : {false, true}) {
        for (const std::string fn : {"COUNT", "MIN", "MAX", "SUM", "AVG"}) {
          auto w = MakeWindow(fn, fn == "COUNT" ? "" : "v", ordered, true);
          w->exclusion = exclusion;
          w->frame_start = {WindowFrameBoundType::kOffsetPreceding,
                            ConstantValueExp(Value(2))};
          if (before)
            w->frame_end = {WindowFrameBoundType::kOffsetPreceding,
                            ConstantValueExp(Value(1))};
          std::vector<Value> out;
          ASSERT_SUCCESS(relational_detail::ComputeOneWindow(
              *context_, *w, rows, schema, nullptr, {}, &out));
          ASSERT_EQ(out.size(), rows.size());
          for (size_t i = 0; i < rows.size(); ++i) {
            int64_t count = 0, valid = 0, sum = 0, lo = INT64_MAX,
                    hi = INT64_MIN;
            for (size_t j = 0; j <= i; ++j) {
              if (i - j > 2 || (before && i == j)) continue;
              const bool peer = !ordered || rows[i][1] == rows[j][1];
              if (exclusion == kCurrentRow
                      ? i == j
                      : peer && (exclusion == kGroup || i != j))
                continue;
              ++count;
              if (rows[j][2].IsNull()) continue;
              const auto value = rows[j][2].value.int_value;
              ++valid;
              sum += value;
              lo = std::min(lo, value);
              hi = std::max(hi, value);
            }
            Value expected;
            if (fn == "COUNT")
              expected = Value(count);
            else if (valid && fn == "AVG")
              expected = Value(static_cast<double>(sum) / valid);
            else if (valid)
              expected = Value(fn == "MIN" ? lo : fn == "MAX" ? hi : sum);
            ASSERT_EQ(out[i], expected)
                << fn << " exclusion=" << static_cast<int>(exclusion)
                << " ordered=" << ordered << " before=" << before << " i=" << i;
          }
        }
      }
    }
  }
}

TEST_F(WindowCoEvalTest, Int64SumChecksEachVisibleFrame) {
  const Schema schema(
      "t", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  auto whole = MakeWindow("SUM", "v", false, false);
  auto peers = MakeWindow("SUM", "v", true, false);
  auto sliding = MakeWindow("SUM", "v", true, true);
  sliding->frame_start.type = WindowFrameBoundType::kCurrentRow;
  sliding->frame_end = {WindowFrameBoundType::kOffsetFollowing,
                        ConstantValueExp(Value(2))};
  // The second prefix overflows in both directions before exclusion.
  auto excluded = MakeWindow("SUM", "v", true, true);
  excluded->exclusion = WindowFrameExclusion::kGroup;
  const std::vector<const WindowFunctionCallExpression*> windows{
      whole.get(), peers.get(), sliding.get(), excluded.get()};
  for (int sign : {1, -1}) {
    const Value limit(sign > 0 ? INT64_MAX : INT64_MIN);
    // The first row is in its own peer group. The last two cancel each other.
    std::vector<Row> rows{Row({Value(1), Value(1), limit}),
                          Row({Value(1), Value(2), Value(sign)}),
                          Row({Value(1), Value(2), Value(-sign)})};

    for (bool coeval : {false, true}) {
      std::vector<std::vector<Value>> out;
      ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
          *context_, windows, rows, schema, nullptr, {}, &out, coeval));

      ASSERT_EQ(out.size(), 4U);
      EXPECT_EQ(out[3], (std::vector<Value>{Value(), limit, limit}));
      EXPECT_EQ(out[0], std::vector<Value>(3, limit));
      EXPECT_EQ(out[1], out[0]);
      EXPECT_EQ(out[2], (std::vector<Value>{limit, Value(0), Value(-sign)}));
    }
  }
}

TEST_F(WindowCoEvalTest, OverflowFallsBackCleanlyWithExactError) {
  const Schema schema(
      "ov", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  std::vector<Row> rows = {
      Row({Value(int64_t{1}), Value(int64_t{1}),
           Value(std::numeric_limits<int64_t>::max())}),
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1})}),
  };
  auto w1 = MakeWindow("ROW_NUMBER", "", true, false);
  auto w2 = MakeWindow("SUM", "v", true, true);
  std::vector<const WindowFunctionCallExpression*> ptrs = {w1.get(), w2.get()};

  std::vector<std::vector<Value>> legacy_out;
  std::vector<std::vector<Value>> coeval_out;
  const Status s_legacy = relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false);
  const Status s_coeval = relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true);
  EXPECT_EQ(s_coeval, s_legacy);
  EXPECT_EQ(s_coeval.GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(s_coeval.GetMessage(), "integer overflow in SUM");
}

TEST_F(WindowCoEvalTest,
       CumeDistFinalRowIsExactlyOneForReciprocalInexactSizes) {
  const Schema schema(
      "cd", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64)});
  auto w_cume = MakeWindow("CUME_DIST", "", true, false);
  auto w_rn = MakeWindow("ROW_NUMBER", "", true, false);
  const std::vector<const WindowFunctionCallExpression*> ptrs = {w_cume.get(),
                                                                 w_rn.get()};

  for (const size_t part_size :
       {size_t{29}, size_t{49}, size_t{59}, size_t{98}}) {
    SCOPED_TRACE(part_size);
    std::vector<Row> rows;
    rows.reserve(part_size);
    for (size_t i = 0; i < part_size; ++i) {
      rows.emplace_back(
          Row({Value(int64_t{1}), Value(static_cast<int64_t>(i))}));
    }

    std::vector<std::vector<Value>> legacy_out;
    std::vector<std::vector<Value>> coeval_out;
    ASSERT_EQ(
        relational_detail::ComputeWindowColumns(
            *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
        Status::kSuccess);
    ASSERT_EQ(
        relational_detail::ComputeWindowColumns(*context_, ptrs, rows, schema,
                                                nullptr, {}, &coeval_out, true),
        Status::kSuccess);

    ASSERT_EQ(coeval_out[0].size(), part_size);
    for (size_t r = 0; r < part_size; ++r) {
      EXPECT_EQ(coeval_out[0][r], legacy_out[0][r]) << "r=" << r;
    }
    ASSERT_EQ(coeval_out[0][part_size - 1].type, ValueType::kDouble);
    EXPECT_EQ(coeval_out[0][part_size - 1].value.double_value, 1.0);
  }
}

TEST_F(WindowCoEvalTest, MicrobenchmarkCoEvalVsLegacy) {
  constexpr size_t kNumRows = 200000;
  constexpr int64_t kNumPartitions = 2000;
  const Schema schema(
      "bench", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
                Column("v", ValueType::kInt64)});
  auto rng = SeededTestRng<std::mt19937_64>(777);
  std::vector<Row> rows;
  rows.reserve(kNumRows);
  for (size_t i = 0; i < kNumRows; ++i) {
    rows.emplace_back(Row({Value(static_cast<int64_t>(rng() % kNumPartitions)),
                           Value(static_cast<int64_t>(rng() % 500)),
                           Value(static_cast<int64_t>(rng() % 10000))}));
  }

  // 8 window functions mixing ROW_NUMBER, RANK, DENSE_RANK, ROWS prefix,
  // RANGE peer-group prefix, and unordered whole-partition aggregates over
  // the same PARTITION BY g (and ORDER BY ts).
  std::vector<std::shared_ptr<WindowFunctionCallExpression>> specs;
  specs.push_back(MakeWindow("ROW_NUMBER", "", true, false));
  specs.push_back(MakeWindow("RANK", "", true, false));
  specs.push_back(MakeWindow("DENSE_RANK", "", true, false));
  specs.push_back(MakeWindow("SUM", "v", true, true));
  specs.push_back(MakeWindow("AVG", "v", true, false));
  specs.push_back(MakeWindow("MIN", "v", true, true));
  specs.push_back(MakeWindow("MAX", "v", false, false));
  specs.push_back(MakeWindow("SUM", "v", false, false));

  std::vector<const WindowFunctionCallExpression*> ptrs;
  ptrs.reserve(specs.size());
  for (const auto& s : specs) {
    ptrs.push_back(s.get());
  }

  // Warmup + parity check.
  std::vector<std::vector<Value>> legacy_out;
  std::vector<std::vector<Value>> coeval_out;
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true),
            Status::kSuccess);
  ASSERT_EQ(coeval_out.size(), legacy_out.size());
  for (size_t w = 0; w < ptrs.size(); ++w) {
    for (size_t r = 0; r < kNumRows; r += 997) {
      EXPECT_EQ(coeval_out[w][r], legacy_out[w][r]) << "w=" << w << " r=" << r;
    }
  }

  // Alternate order so a burst of concurrent CTest work cannot affect
  // just one implementation. Compare medians to limit scheduling noise.
  constexpr size_t kIters = 5;
  std::array<double, kIters> legacy_times{};
  std::array<double, kIters> coeval_times{};
  for (size_t it = 0; it < kIters; ++it) {
    for (bool coeval : {it % 2 == 0, it % 2 != 0}) {
      auto& output = coeval ? coeval_out : legacy_out;
      const auto start = std::chrono::steady_clock::now();
      const Status st = relational_detail::ComputeWindowColumns(
          *context_, ptrs, rows, schema, nullptr, {}, &output, coeval);
      const auto elapsed = std::chrono::steady_clock::now() - start;
      ASSERT_EQ(st, Status::kSuccess);
      (coeval ? coeval_times : legacy_times)[it] =
          std::chrono::duration<double, std::milli>(elapsed).count();
    }
  }
  std::ranges::sort(legacy_times);
  std::ranges::sort(coeval_times);
  const double legacy_ms = legacy_times[kIters / 2];
  const double coeval_ms = coeval_times[kIters / 2];
  std::cout << "[BENCH WindowCoEval] rows=" << kNumRows
            << " partitions=" << kNumPartitions << " windows=" << ptrs.size()
            << " legacy=" << legacy_ms << "ms coeval=" << coeval_ms
            << "ms speedup=" << (legacy_ms / coeval_ms) << "x\n";
}

TEST_F(WindowCoEvalTest, ExpiredStatementDeadlineCancelsWindowEvaluation) {
  const Schema schema(
      "to", {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(64);
  for (int64_t i = 0; i < 64; ++i) {
    rows.emplace_back(Row({Value(i % 4), Value(i), Value(i * 2)}));
  }
  auto w_sum = MakeWindow("SUM", "v", true, true);
  auto w_rn = MakeWindow("ROW_NUMBER", "", true, false);
  const std::vector<const WindowFunctionCallExpression*> ptrs = {w_sum.get(),
                                                                 w_rn.get()};

  const Transaction::ScopedThreadStatementDeadline expired(-1);
  ASSERT_EQ(Transaction::CheckThreadStatementTimeout(),
            StatusCode::kQueryCanceled);
  std::vector<std::vector<Value>> coeval_out;
  std::vector<std::vector<Value>> legacy_out;
  const Status coeval_status = relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true);
  const Status legacy_status = relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false);

  EXPECT_EQ(coeval_status, StatusCode::kQueryCanceled);
  EXPECT_EQ(legacy_status, StatusCode::kQueryCanceled);
}

TEST_F(WindowCoEvalTest, PipeDelimitedPartitionExpressionsStayDistinct) {
  const Schema schema("pipe", {Column("a", ValueType::kVarChar),
                               Column("b", ValueType::kVarChar),
                               Column("v", ValueType::kInt64)});
  std::vector<Row> rows = {
      Row({Value("x"), Value("y"), Value(int64_t{10})}),
      Row({Value("x|y"), Value(""), Value(int64_t{20})}),
      Row({Value("x"), Value("y"), Value(int64_t{30})}),
  };
  auto w1 = MakeWindow("SUM", "v", false, false);
  w1->partition_by = {FunctionCallExp("concat", {ColumnValueExp("a"),
                                                 ConstantValueExp(Value("|"))}),
                      ColumnValueExp("b")};
  auto w2 = MakeWindow("SUM", "v", false, false);
  w2->partition_by = {ColumnValueExp("a"),
                      FunctionCallExp("concat", {ConstantValueExp(Value("|")),
                                                 ColumnValueExp("b")})};
  const std::vector<const WindowFunctionCallExpression*> ptrs = {w1.get(),
                                                                 w2.get()};

  std::vector<std::vector<Value>> coeval_out;
  std::vector<std::vector<Value>> legacy_out;
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
            Status::kSuccess);

  ASSERT_EQ(coeval_out.size(), 2U);
  EXPECT_EQ(coeval_out[0], legacy_out[0]);
  EXPECT_EQ(coeval_out[1], legacy_out[1]);
  EXPECT_EQ(coeval_out[0][0], Value(int64_t{40}));
  EXPECT_EQ(coeval_out[0][1], Value(int64_t{20}));
  EXPECT_EQ(coeval_out[1][0], Value(int64_t{40}));
  EXPECT_EQ(coeval_out[1][1], Value(int64_t{20}));
}

TEST_F(WindowCoEvalTest, PreservesLargeIntAvgAndDoubleSumPrecision) {
  const Schema schema(
      "prec",
      {Column("g", ValueType::kInt64), Column("ts", ValueType::kInt64),
       Column("v", ValueType::kInt64), Column("d", ValueType::kDouble)});
  constexpr int64_t kHuge = int64_t{1} << 60;
  std::vector<Row> rows = {
      Row({Value(int64_t{1}), Value(int64_t{1}), Value(kHuge), Value(1e16)}),
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{1}),
           Value(1.0)}),
      Row({Value(int64_t{1}), Value(int64_t{3}), Value(-kHuge), Value(-1e16)}),
  };
  auto avg_int_prefix = MakeWindow("AVG", "v", true, true);
  auto avg_int_whole = MakeWindow("AVG", "v", false, false);
  auto sum_dbl_whole = MakeWindow("SUM", "d", false, false);
  auto avg_dbl_whole = MakeWindow("AVG", "d", false, false);
  const std::vector<const WindowFunctionCallExpression*> ptrs = {
      avg_int_prefix.get(), avg_int_whole.get(), sum_dbl_whole.get(),
      avg_dbl_whole.get()};

  std::vector<std::vector<Value>> legacy_out;
  std::vector<std::vector<Value>> coeval_out;
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true),
            Status::kSuccess);

  for (const auto& out : {legacy_out, coeval_out}) {
    ASSERT_EQ(out.size(), 4U);
    EXPECT_NEAR(out[0][2].value.double_value, 1.0 / 3.0, 1e-12);
    EXPECT_NEAR(out[1][0].value.double_value, 1.0 / 3.0, 1e-12);
    EXPECT_NEAR(out[2][0].value.double_value, 1.0, 1e-12);
    EXPECT_NEAR(out[3][0].value.double_value, 1.0 / 3.0, 1e-12);
  }
}

TEST_F(WindowCoEvalTest, SupportsBytesAndStructWindowValues) {
  const Schema schema(
      "bs", {Column("g", ValueType::kStruct), Column("ts", ValueType::kInt64),
             Column("b", ValueType::kBytes), Column("st", ValueType::kStruct)});
  const Value g1 = Value::Struct({{"k", Value(int64_t{1})}});
  const Value g2 = Value::Struct({{"k", Value(int64_t{2})}});
  const Value s1 =
      Value::Struct({{"a", Value(int64_t{10})}, {"t", Value("x")}});
  const Value s2 =
      Value::Struct({{"a", Value(int64_t{20})}, {"t", Value("y")}});
  const Value s3 =
      Value::Struct({{"a", Value(int64_t{30})}, {"t", Value("z")}});
  std::vector<Row> rows = {
      Row({g1, Value(int64_t{1}), Value::Bytes("bb"), s1}),
      Row({g1, Value(int64_t{2}), Value::Bytes("aa"), s2}),
      Row({g2, Value(int64_t{1}), Value::Bytes("cc"), s3}),
  };
  auto first_b = MakeWindow("FIRST_VALUE", "b", true, false);
  auto last_b = MakeWindow("LAST_VALUE", "b", true, true);
  auto lag_b = MakeWindow("LAG", "b", true, false);
  auto min_b = MakeWindow("MIN", "b", false, false);
  auto max_b = MakeWindow("MAX", "b", false, false);
  auto arr_b = MakeWindow("ARRAY_AGG", "b", true, false);
  auto first_st = MakeWindow("FIRST_VALUE", "st", true, false);
  auto lead_st = MakeWindow("LEAD", "st", true, false);
  auto arr_st = MakeWindow("ARRAY_AGG", "st", true, false);
  const std::vector<const WindowFunctionCallExpression*> ptrs = {
      first_b.get(), last_b.get(),   lag_b.get(),   min_b.get(), max_b.get(),
      arr_b.get(),   first_st.get(), lead_st.get(), arr_st.get()};

  std::vector<std::vector<Value>> legacy_out;
  std::vector<std::vector<Value>> coeval_out;
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &legacy_out, false),
            Status::kSuccess);
  ASSERT_EQ(relational_detail::ComputeWindowColumns(
                *context_, ptrs, rows, schema, nullptr, {}, &coeval_out, true),
            Status::kSuccess);

  ASSERT_EQ(coeval_out.size(), ptrs.size());
  EXPECT_EQ(coeval_out, legacy_out);
  EXPECT_EQ(coeval_out[0][1], Value::Bytes("bb"));
  EXPECT_EQ(coeval_out[1][1], Value::Bytes("aa"));
  EXPECT_TRUE(coeval_out[2][0].IsNull());
  EXPECT_EQ(coeval_out[2][1], Value::Bytes("bb"));
  EXPECT_EQ(coeval_out[3][0], Value::Bytes("aa"));
  EXPECT_EQ(coeval_out[4][0], Value::Bytes("bb"));
  EXPECT_EQ(coeval_out[5][0], Value::Array({Value::Bytes("bb")}, "BYTES"));
  EXPECT_EQ(coeval_out[5][1],
            Value::Array({Value::Bytes("bb"), Value::Bytes("aa")}, "BYTES"));
  EXPECT_EQ(coeval_out[6][1], s1);
  EXPECT_EQ(coeval_out[7][0], s2);
  EXPECT_TRUE(coeval_out[7][1].IsNull());
  EXPECT_EQ(coeval_out[8][2], Value::Array({s3}, "STRUCT"));
}

std::shared_ptr<WindowFunctionCallExpression> MakeFramedWindow(
    const std::string& fn, const std::string& arg_col, WindowFrameUnit unit,
    WindowFrameBoundType start_type, std::optional<int64_t> start_off,
    WindowFrameBoundType end_type, std::optional<int64_t> end_off,
    WindowFrameExclusion exclusion = WindowFrameExclusion::kNone) {
  auto w = MakeWindow(fn, arg_col, true, false);
  w->has_frame = true;
  w->frame_unit = unit;
  w->frame_start.type = start_type;
  if (start_off.has_value()) {
    w->frame_start.offset = ConstantValueExp(Value(*start_off));
  }
  w->frame_end.type = end_type;
  if (end_off.has_value()) {
    w->frame_end.offset = ConstantValueExp(Value(*end_off));
  }
  w->exclusion = exclusion;
  return w;
}

void ExpectValueBitExact(const Value& actual, const Value& expected,
                         const std::string& ctx_msg) {
  ASSERT_EQ(actual.type, expected.type) << ctx_msg;
  if (actual.IsNull()) {
    return;
  }
  if (actual.type == ValueType::kDouble) {
    if (std::isnan(actual.value.double_value) &&
        std::isnan(expected.value.double_value)) {
      return;
    }
    EXPECT_EQ(std::bit_cast<uint64_t>(actual.value.double_value),
              std::bit_cast<uint64_t>(expected.value.double_value))
        << ctx_msg << " actual=" << actual.value.double_value
        << " expected=" << expected.value.double_value;
    return;
  }
  EXPECT_EQ(actual, expected) << ctx_msg;
}

StatusOr<std::vector<Row>> RunOocWindowSink(
    TransactionContext& txn, const Schema& input_schema,
    const Schema& output_schema, const std::vector<NamedExpression>& outputs,
    const std::vector<Row>& rows, size_t dop, size_t budget_bytes,
    bool always_spill, bool preserve_input_order = false) {
  auto& mb = ProcessMemoryBudget::Global();
  const bool prev_spill = mb.AlwaysSpillEnabled();
  mb.SetTestAlwaysSpill(always_spill);
  mb.SetTestOpMemoryBytes(always_spill ? budget_bytes : 0);
  struct Guard {
    ProcessMemoryBudget& mb;
    bool prev_spill;
    ~Guard() {
      mb.SetTestAlwaysSpill(prev_spill);
      mb.SetTestOpMemoryBytes(0);
    }
  } guard{mb, prev_spill};

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_RETURN(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(budget_bytes > 0 ? budget_bytes : (size_t{64} << 20)));
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  PipelineContext ctx(&txn, std::move(grant), dop);
  ctx.permitted_dop = dop;
  OocWindowSink sink(input_schema, output_schema, outputs, preserve_input_order,
                     /*spill_capable_plan=*/true, budget_bytes);
  RETURN_IF_FAIL(sink.Init(&ctx, 1));
  constexpr size_t kChunkSize = 512;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  for (size_t off = 0; off < rows.size(); off += kChunkSize) {
    const size_t cnt = std::min(kChunkSize, rows.size() - off);
    DataChunk chunk(input_schema, cnt);
    for (size_t i = 0; i < cnt; ++i) {
      chunk.Append(rows[off + i]);
    }
    arena.Reset();
    TileView tile;
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
    RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, tile));
  }
  RETURN_IF_FAIL(sink.Combine(&ctx));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
  RETURN_IF_FAIL(src->Open(&ctx));
  std::vector<Row> out;
  out.reserve(rows.size());
  TileView batch;
  while (true) {
    batch.Reset();
    arena.Reset();
    ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &batch, 512));
    if (!got) {
      break;
    }
    for (uint32_t r = 0; r < batch.Size(); ++r) {
      out.push_back(batch.RowAt(r));
    }
  }
  std::sort(out.begin(), out.end(), [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  return out;
}

TEST_F(WindowCoEvalTest, SingleHugePartitionParallelRangeParityAndPeerAlign) {
  constexpr size_t kRows = 10000;
  const Schema input_schema(
      "hp", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  std::vector<NamedExpression> outputs{
      {"rn", MakeWindow("ROW_NUMBER", "", true, false)},
      {"rk", MakeWindow("RANK", "", true, false)},
      {"dr", MakeWindow("DENSE_RANK", "", true, false)},
      {"cnt_rng", MakeWindow("COUNT", "*", true, false)},
      {"cnt_v", MakeWindow("COUNT", "v", true, true)},
      {"sum_v_rows", MakeWindow("SUM", "v", true, true)},
      {"sum_v_rng", MakeWindow("SUM", "v", true, false)},
      {"avg_v_rows", MakeWindow("AVG", "v", true, true)},
      {"sum_d_rows", MakeWindow("SUM", "d", true, true)},
      {"sum_d_rng", MakeWindow("SUM", "d", true, false)},
      {"avg_d_rng", MakeWindow("AVG", "d", true, false)},
      {"sum_d_all", MakeWindow("SUM", "d", false, false)},
      {"min_v_rows", MakeWindow("MIN", "v", true, true)},
      {"max_v_rng", MakeWindow("MAX", "v", true, false)},
      {"min_d_rows", MakeWindow("MIN", "d", true, true)},
      {"max_d_all", MakeWindow("MAX", "d", false, false)},
  };
  Schema output_schema = input_schema;
  for (const auto& out : outputs) {
    const std::string& fn =
        out.expression->AsWindowFunctionCallExpression().function;
    const ValueType vt =
        (fn == "AVG" || (out.name.find("_d_") != std::string::npos))
            ? ValueType::kDouble
            : ValueType::kInt64;
    output_schema = output_schema + Schema("", {Column(out.name, vt)});
  }

  // Four peer groups (sizes 3000, 1000, 4500, 1500) so nominal 4-way
  // boundaries (2500, 5000, 7500) all land strictly inside peer groups.
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const int64_t ts = i < 3000 ? 10 : (i < 4000 ? 20 : (i < 8500 ? 30 : 40));
    Value v = (i % 11 == 0) ? Value()
                            : Value(static_cast<int64_t>((i % 97) - 48) * 1000);
    Value d;
    if (i == 0 || i == 1) {
      d = Value(-0.0);
    } else if (i == 2) {
      d = Value(+0.0);
    } else if (i == 3000) {
      d = Value(1e16);
    } else if (i == 3500) {
      d = Value(1.0);
    } else if (i == 4000) {
      d = Value(-1e16);
    } else if (i % 13 == 0) {
      d = Value();
    } else {
      d = Value(static_cast<double>(static_cast<int64_t>(i % 29) - 14) * 0.25);
    }
    rows.emplace_back(Row(
        {Value(static_cast<int64_t>(i)), Value(int64_t{1}), Value(ts), v, d}));
  }

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, serial,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/1, size_t{64} << 20, /*always_spill=*/false));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, parallel,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/4, size_t{64} << 20, /*always_spill=*/false));

  ASSERT_EQ(serial.size(), kRows);
  ASSERT_EQ(parallel.size(), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    for (size_t c = 0; c < output_schema.ColumnCount(); ++c) {
      ExpectValueBitExact(parallel[r][c], serial[r][c],
                          "r=" + std::to_string(r) + " c=" + std::to_string(c));
    }
  }
  // Signed zero preserved for prefix before +0.0, folds to +0.0 once seen.
  EXPECT_EQ(std::bit_cast<uint64_t>(parallel[0][13].value.double_value),
            std::bit_cast<uint64_t>(-0.0));
  EXPECT_EQ(std::bit_cast<uint64_t>(parallel[2][13].value.double_value),
            std::bit_cast<uint64_t>(+0.0));
}

TEST_F(WindowCoEvalTest, SingleHugePartitionCancellationAndSpecialDoubles) {
  constexpr size_t kRows = 8192;
  const Schema input_schema(
      "hc", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    int64_t v = 0;
    if (i == 100) {
      v = std::numeric_limits<int64_t>::max();
    } else if (i == 200) {
      v = 1000;
    } else if (i == 6000) {
      v = -1000;
    }
    double d = -0.0;
    if (i == 1000) {
      d = inf;
    } else if (i == 5000) {
      d = -inf;
    } else if (i == 7000) {
      d = nan;
    }
    rows.emplace_back(
        Row({Value(static_cast<int64_t>(i)), Value(int64_t{7}),
             Value(static_cast<int64_t>(i / 1024)), Value(v), Value(d)}));
  }

  auto avg_v_all = MakeWindow("AVG", "v", true, false);
  avg_v_all->has_frame = true;
  avg_v_all->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
  avg_v_all->frame_end.type = WindowFrameBoundType::kUnboundedFollowing;
  std::vector<NamedExpression> whole_outputs{
      {"sum_v_all", MakeWindow("SUM", "v", false, false)},
      {"avg_v_all", std::move(avg_v_all)},
      {"sum_d_rng", MakeWindow("SUM", "d", true, false)},
      {"avg_d_all", MakeWindow("AVG", "d", false, false)},
      {"min_d_all", MakeWindow("MIN", "d", false, false)},
      {"max_d_rows", MakeWindow("MAX", "d", true, true)},
  };
  Schema whole_schema = input_schema;
  for (const auto& out : whole_outputs) {
    whole_schema =
        whole_schema +
        Schema("",
               {Column(out.name, out.name.find("_v_all") != std::string::npos &&
                                         out.name.starts_with("sum")
                                     ? ValueType::kInt64
                                     : ValueType::kDouble)});
  }

  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, serial,
      RunOocWindowSink(*context_, input_schema, whole_schema, whole_outputs,
                       rows, /*dop=*/1, size_t{64} << 20, false));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, parallel,
      RunOocWindowSink(*context_, input_schema, whole_schema, whole_outputs,
                       rows, /*dop=*/4, size_t{64} << 20, false));

  ASSERT_EQ(serial.size(), kRows);
  ASSERT_EQ(parallel.size(), kRows);
  EXPECT_EQ(parallel[0][5].AsInt64(), std::numeric_limits<int64_t>::max());
  for (size_t r = 0; r < kRows; ++r) {
    for (size_t c = 5; c < whole_schema.ColumnCount(); ++c) {
      ExpectValueBitExact(parallel[r][c], serial[r][c],
                          "r=" + std::to_string(r) + " c=" + std::to_string(c));
    }
  }
  // +Inf before row 5000, NaN once +Inf and -Inf combine.
  EXPECT_TRUE(std::isinf(parallel[1500][7].value.double_value));
  EXPECT_TRUE(std::isnan(parallel[5500][7].value.double_value));

  // Running SUM(INT64) that overflows an intermediate visible frame still
  // reports kIsInfinity under parallel range evaluation.
  const std::vector<NamedExpression> ovf_outputs{
      {"sum_v_rows", MakeWindow("SUM", "v", true, true)}};
  const Schema ovf_schema =
      input_schema + Schema("", {Column("sum_v_rows", ValueType::kInt64)});
  const auto ovf_res =
      RunOocWindowSink(*context_, input_schema, ovf_schema, ovf_outputs, rows,
                       /*dop=*/4, size_t{64} << 20, false);
  EXPECT_EQ(ovf_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST_F(WindowCoEvalTest, SpilledKernelSelectDoubleExtremaExactSumAndExclude) {
  constexpr size_t kRows = 256;
  const Schema input_schema(
      "sp", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const int64_t ts = static_cast<int64_t>(i / 4);
    Value v = (i % 9 == 0) ? Value()
                           : Value(static_cast<int64_t>((i % 19) - 9) * 100);
    Value d;
    if (i == 3) {
      d = Value(1e16);
    } else if (i == 4) {
      d = Value(1.0);
    } else if (i == 5) {
      d = Value(-1e16);
    } else if (i == 20) {
      d = Value(-0.0);
    } else if (i == 21) {
      d = Value(+0.0);
    } else if (i == 40) {
      d = Value(inf);
    } else if (i == 41) {
      d = Value(-inf);
    } else if (i == 60) {
      d = Value(nan);
    } else if (i % 7 == 0) {
      d = Value();
    } else {
      d = Value(static_cast<double>(static_cast<int64_t>(i % 17) - 8) * 0.5);
    }
    rows.emplace_back(Row(
        {Value(static_cast<int64_t>(i)), Value(int64_t{1}), Value(ts), v, d}));
  }

  std::vector<NamedExpression> outputs{
      {"sum_d_slide",
       MakeFramedWindow("SUM", "d", WindowFrameUnit::kRows,
                        WindowFrameBoundType::kOffsetPreceding, 3,
                        WindowFrameBoundType::kOffsetFollowing, 2)},
      {"avg_d_slide",
       MakeFramedWindow("AVG", "d", WindowFrameUnit::kRows,
                        WindowFrameBoundType::kOffsetPreceding, 2,
                        WindowFrameBoundType::kOffsetFollowing, 2)},
      {"min_d_rows_excl",
       MakeFramedWindow("MIN", "d", WindowFrameUnit::kRows,
                        WindowFrameBoundType::kOffsetPreceding, 4,
                        WindowFrameBoundType::kOffsetFollowing, 4,
                        WindowFrameExclusion::kCurrentRow)},
      {"max_d_rng_excl",
       MakeFramedWindow("MAX", "d", WindowFrameUnit::kRange,
                        WindowFrameBoundType::kOffsetPreceding, 2,
                        WindowFrameBoundType::kOffsetFollowing, 2,
                        WindowFrameExclusion::kTies)},
      {"min_d_grp_excl",
       MakeFramedWindow("MIN", "d", WindowFrameUnit::kGroups,
                        WindowFrameBoundType::kOffsetPreceding, 1,
                        WindowFrameBoundType::kOffsetFollowing, 1,
                        WindowFrameExclusion::kGroup)},
      {"sum_v_slide",
       MakeFramedWindow("SUM", "v", WindowFrameUnit::kRows,
                        WindowFrameBoundType::kOffsetPreceding, 3,
                        WindowFrameBoundType::kOffsetFollowing, 3)},
      {"min_v_grp_excl",
       MakeFramedWindow("MIN", "v", WindowFrameUnit::kGroups,
                        WindowFrameBoundType::kOffsetPreceding, 1,
                        WindowFrameBoundType::kOffsetFollowing, 1,
                        WindowFrameExclusion::kGroup)},
  };
  Schema output_schema = input_schema;
  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
    output_schema =
        output_schema +
        Schema("", {Column(out.name, out.name.find("_v_") != std::string::npos
                                         ? ValueType::kInt64
                                         : ValueType::kDouble)});
  }

  std::vector<std::vector<Value>> ref_cols;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, spilled,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/1, size_t{64} << 10, /*always_spill=*/true));

  ASSERT_EQ(spilled.size(), kRows);
  for (size_t wi = 0; wi < outputs.size(); ++wi) {
    for (size_t r = 0; r < kRows; ++r) {
      ExpectValueBitExact(spilled[r][5 + wi], ref_cols[wi][r],
                          outputs[wi].name + " r=" + std::to_string(r));
    }
  }
}

TEST_F(WindowCoEvalTest, SingleHugePartitionTightGrantFallback) {
  constexpr size_t kRows = 4096;
  const Schema input_schema(
      "tg", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    rows.emplace_back(Row({Value(static_cast<int64_t>(i)), Value(int64_t{1}),
                           Value(static_cast<int64_t>(i / 16)),
                           Value(static_cast<int64_t>(i % 7))}));
  }
  const std::vector<NamedExpression> outputs{
      {"sum_v", MakeWindow("SUM", "v", true, false)},
      {"avg_v", MakeWindow("AVG", "v", true, true)},
  };
  const Schema output_schema =
      input_schema + Schema("", {Column("sum_v", ValueType::kInt64),
                                 Column("avg_v", ValueType::kDouble)});

  const auto tight =
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/4, size_t{4096}, /*always_spill=*/true);

  if (tight.HasValue()) {
    ASSERT_EQ(tight.Value().size(), kRows);
    std::vector<const WindowFunctionCallExpression*> ptrs{
        &outputs[0].expression->AsWindowFunctionCallExpression(),
        &outputs[1].expression->AsWindowFunctionCallExpression()};
    std::vector<std::vector<Value>> ref_cols;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
    for (size_t r = 0; r < kRows; ++r) {
      ExpectValueBitExact(tight.Value()[r][4], ref_cols[0][r],
                          "sum r=" + std::to_string(r));
      ExpectValueBitExact(tight.Value()[r][5], ref_cols[1][r],
                          "avg r=" + std::to_string(r));
    }
  } else {
    EXPECT_EQ(tight.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
}

TEST_F(WindowCoEvalTest, WindowSortAndBoundShareMergesCompatibleAndGuardsTies) {
  constexpr size_t kRows = 256;
  Column p2_col("p2", ValueType::kVarChar);
  p2_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema input_schema(
      "r8a", {Column("id", ValueType::kInt64), Column("p1", ValueType::kInt64),
              p2_col, Column("o1", ValueType::kInt64),
              Column("o2", ValueType::kInt64), Column("v", ValueType::kInt64)});

  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    // Include skew (many rows in partition 0/"a"), NULLs, and equal-o1 ties
    // with inverted o2 ordering relative to input sequence.
    const bool skewed = i < 160;
    const Value p1 =
        skewed ? Value(int64_t{0})
               : ((i % 7 == 0) ? Value()
                               : Value(static_cast<int64_t>((i % 3) + 1)));
    const Value p2 =
        skewed ? Value(std::string((i % 2 == 0) ? "a" : "A")).WithCollation(2)
               : ((i % 5 == 0) ? Value()
                               : Value(std::string((i % 2 == 0) ? "b" : "B"))
                                     .WithCollation(2));
    const Value o1 =
        (i % 11 == 0) ? Value() : Value(static_cast<int64_t>(i % 4));
    const Value o2 = Value(static_cast<int64_t>(kRows - i));
    const Value v = Value(static_cast<int64_t>((i % 13) - 5));
    rows.emplace_back(Row({Value(static_cast<int64_t>(i)), p1, p2, o1, o2, v}));
  }

  auto make_col = [](std::string_view name, bool ci = false) {
    Expression col = ColumnValueExp(ColumnName("", name));
    return ci ? ApplyCollationSpec(std::move(col), "und:ci") : col;
  };
  auto make_call = [&](std::string fn, std::vector<Expression> args,
                       std::vector<Expression> part,
                       std::vector<WindowOrderTerm> ord) {
    auto node = std::make_shared<WindowFunctionCallExpression>();
    node->function = std::move(fn);
    node->args = std::move(args);
    node->partition_by = std::move(part);
    node->order_by = std::move(ord);
    return node;
  };

  auto w_unord = make_call("SUM", {make_col("v")},
                           {make_col("p1"), make_col("p2", true)}, {});
  auto w_perm_def_nf = make_call(
      "SUM", {make_col("v")}, {make_col("p2", true), make_col("p1")},
      {WindowOrderTerm{
          .expression = make_col("o1"), .ascending = true, .nulls_first = {}}});
  auto w_rank_nf = make_call("RANK", {}, {make_col("p1"), make_col("p2", true)},
                             {WindowOrderTerm{.expression = make_col("o1"),
                                              .ascending = true,
                                              .nulls_first = true}});
  auto w_groups_excl =
      make_call("SUM", {make_col("v")}, {make_col("p1"), make_col("p2", true)},
                {WindowOrderTerm{.expression = make_col("o1"),
                                 .ascending = true,
                                 .nulls_first = true}});
  w_groups_excl->has_frame = true;
  w_groups_excl->frame_unit = WindowFrameUnit::kGroups;
  w_groups_excl->frame_start.type = WindowFrameBoundType::kCurrentRow;
  w_groups_excl->frame_end.type = WindowFrameBoundType::kCurrentRow;
  w_groups_excl->exclusion = WindowFrameExclusion::kCurrentRow;
  auto w_rn_long =
      make_call("ROW_NUMBER", {}, {make_col("p1"), make_col("p2", true)},
                {WindowOrderTerm{.expression = make_col("o1"),
                                 .ascending = true,
                                 .nulls_first = true},
                 WindowOrderTerm{.expression = make_col("o2"),
                                 .ascending = false,
                                 .nulls_first = false}});
  // Non-peer-invariant shorter prefixes must keep input-order tie semantics.
  auto w_rn_short =
      make_call("ROW_NUMBER", {}, {make_col("p1"), make_col("p2", true)},
                {WindowOrderTerm{.expression = make_col("o1"),
                                 .ascending = true,
                                 .nulls_first = true}});
  auto w_rows_short =
      make_call("SUM", {make_col("v")}, {make_col("p1"), make_col("p2", true)},
                {WindowOrderTerm{.expression = make_col("o1"),
                                 .ascending = true,
                                 .nulls_first = true}});
  w_rows_short->has_frame = true;
  w_rows_short->frame_unit = WindowFrameUnit::kRows;
  w_rows_short->frame_start.type = WindowFrameBoundType::kOffsetPreceding;
  w_rows_short->frame_start.offset = ConstantValueExp(Value(int64_t{1}));
  w_rows_short->frame_end.type = WindowFrameBoundType::kCurrentRow;

  const std::vector<NamedExpression> outputs{
      {"sum_unord", w_unord},          {"sum_perm_def", w_perm_def_nf},
      {"rank_nf", w_rank_nf},          {"sum_grp_excl", w_groups_excl},
      {"rn_long", w_rn_long},          {"rn_short", w_rn_short},
      {"sum_rows_short", w_rows_short}};
  const Schema output_schema =
      input_schema + Schema("", {Column("sum_unord", ValueType::kInt64),
                                 Column("sum_perm_def", ValueType::kInt64),
                                 Column("rank_nf", ValueType::kInt64),
                                 Column("sum_grp_excl", ValueType::kInt64),
                                 Column("rn_long", ValueType::kInt64),
                                 Column("rn_short", ValueType::kInt64),
                                 Column("sum_rows_short", ValueType::kInt64)});

  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
  }
  std::vector<std::vector<Value>> ref_cols;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, false));
  const auto spilled_or =
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/1, size_t{128} << 10, /*always_spill=*/true);
  ASSERT_EQ(spilled_or.GetStatus(), Status::kSuccess)
      << spilled_or.GetStatus().GetMessage();
  const std::vector<Row>& spilled = spilled_or.Value();

  ASSERT_EQ(spilled.size(), kRows);
  for (size_t wi = 0; wi < outputs.size(); ++wi) {
    for (size_t r = 0; r < kRows; ++r) {
      ExpectValueBitExact(spilled[r][6 + wi], ref_cols[wi][r],
                          outputs[wi].name + " r=" + std::to_string(r));
    }
  }
}

}  // namespace
}  // namespace tinylamb
