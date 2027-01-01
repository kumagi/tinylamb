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
#include <new>
#include <numeric>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/high_ir.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "plan/window_plan.hpp"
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
  PipelineContext ctx(&txn, std::move(grant), dop);
  OocQueryScope scope(&metrics, &ctx.grant);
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

TEST_F(WindowCoEvalTest, K6TwoStackDabaSegmentTreeGroupsAndLagLeadParity) {
  auto make_nav = [](const std::string& fn, const std::string& col,
                     std::optional<int64_t> off, std::optional<Value> def) {
    auto w = MakeWindow(fn, col, true, false);
    if (off.has_value()) {
      w->args.push_back(ConstantValueExp(Value(*off)));
      if (def.has_value()) {
        w->args.push_back(ConstantValueExp(*def));
      }
    }
    return w;
  };
  const Schema input_schema(
      "k6", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const int64_t max_i = std::numeric_limits<int64_t>::max();

  auto build_rows = [&](size_t n, int64_t num_parts, bool include_nan) {
    std::vector<Row> rows;
    rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const int64_t g =
          static_cast<int64_t>(i % static_cast<size_t>(num_parts));
      const int64_t ts = static_cast<int64_t>((i * 7) % 13);
      Value v = (i % 11 == 0)
                    ? Value()
                    : Value(static_cast<int64_t>((i % 23) - 11) * 100);
      Value d;
      if (i % 97 == 3) {
        d = Value(1e16);
      } else if (i % 97 == 4) {
        d = Value(1.0);
      } else if (i % 97 == 5) {
        d = Value(-1e16);
      } else if (i % 97 == 10) {
        d = Value(-0.0);
      } else if (i % 97 == 11) {
        d = Value(+0.0);
      } else if (i % 97 == 20) {
        d = Value(inf);
      } else if (i % 97 == 21) {
        d = Value(-inf);
      } else if (include_nan && i == 17) {
        d = Value(nan);
      } else if (i % 13 == 0) {
        d = Value();
      } else {
        d = Value(static_cast<double>(static_cast<int64_t>(i % 19) - 9) * 0.25);
      }
      rows.emplace_back(
          Row({Value(static_cast<int64_t>(i)), Value(g), Value(ts), v, d}));
    }
    return rows;
  };

  using WFU = WindowFrameUnit;
  using WFB = WindowFrameBoundType;
  using WFE = WindowFrameExclusion;
  const std::vector<NamedExpression> outputs{
      {"cnt_star_rows",
       MakeFramedWindow("COUNT", "", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"cnt_v_rows",
       MakeFramedWindow("COUNT", "v", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"sum_v_daba",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"avg_v_daba",
       MakeFramedWindow("AVG", "v", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"sum_d_daba",
       MakeFramedWindow("SUM", "d", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"avg_d_daba",
       MakeFramedWindow("AVG", "d", WFU::kRows, WFB::kOffsetPreceding, 5,
                        WFB::kOffsetFollowing, 3)},
      {"min_v_daba",
       MakeFramedWindow("MIN", "v", WFU::kRows, WFB::kOffsetPreceding, 4,
                        WFB::kOffsetFollowing, 2)},
      {"max_d_daba",
       MakeFramedWindow("MAX", "d", WFU::kRows, WFB::kOffsetPreceding, 4,
                        WFB::kOffsetFollowing, 2)},
      {"sum_v_past",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetPreceding, 4,
                        WFB::kOffsetPreceding, 2)},
      {"min_d_future",
       MakeFramedWindow("MIN", "d", WFU::kRows, WFB::kOffsetFollowing, 2,
                        WFB::kOffsetFollowing, 4)},
      {"cnt_empty_inv",
       MakeFramedWindow("COUNT", "", WFU::kRows, WFB::kOffsetPreceding, 2,
                        WFB::kOffsetPreceding, 5)},
      {"sum_empty_inv",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetPreceding, 2,
                        WFB::kOffsetPreceding, 5)},
      {"sum_v_pref",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kUnboundedPreceding,
                        std::nullopt, WFB::kOffsetPreceding, 2)},
      {"min_d_suff",
       MakeFramedWindow("MIN", "d", WFU::kRows, WFB::kOffsetPreceding, 2,
                        WFB::kUnboundedFollowing, std::nullopt)},
      {"sum_v_huge_off",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetFollowing, max_i,
                        WFB::kUnboundedFollowing, std::nullopt)},
      {"sum_d_excl_cur",
       MakeFramedWindow("SUM", "d", WFU::kRows, WFB::kOffsetPreceding, 4,
                        WFB::kOffsetFollowing, 4, WFE::kCurrentRow)},
      {"min_d_excl_ties",
       MakeFramedWindow("MIN", "d", WFU::kRange, WFB::kUnboundedPreceding,
                        std::nullopt, WFB::kCurrentRow, std::nullopt,
                        WFE::kTies)},
      {"max_d_excl_grp",
       MakeFramedWindow("MAX", "d", WFU::kRange, WFB::kUnboundedPreceding,
                        std::nullopt, WFB::kUnboundedFollowing, std::nullopt,
                        WFE::kGroup)},
      {"cnt_grp",
       MakeFramedWindow("COUNT", "", WFU::kGroups, WFB::kOffsetPreceding, 1,
                        WFB::kOffsetFollowing, 1)},
      {"sum_v_grp_excl",
       MakeFramedWindow("SUM", "v", WFU::kGroups, WFB::kOffsetPreceding, 1,
                        WFB::kOffsetFollowing, 1, WFE::kGroup)},
      {"min_d_grp_ties",
       MakeFramedWindow("MIN", "d", WFU::kGroups, WFB::kOffsetPreceding, 1,
                        WFB::kOffsetFollowing, 1, WFE::kTies)},
      {"lag_v", make_nav("LAG", "v", std::nullopt, std::nullopt)},
      {"lag_v_0", make_nav("LAG", "v", 0, Value(int64_t{-1}))},
      {"lag_v_3_def", make_nav("LAG", "v", 3, Value(int64_t{-999}))},
      {"lead_d_2_def", make_nav("LEAD", "d", 2, Value(42.5))},
      {"lead_v_max", make_nav("LEAD", "v", max_i, Value(int64_t{77}))},
  };
  Schema output_schema = input_schema;
  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
    const bool is_dbl = out.name.find("_d_") != std::string::npos ||
                        out.name.find("avg_") == 0 ||
                        out.name.find("lead_d") == 0;
    output_schema = output_schema +
                    Schema("", {Column(out.name, is_dbl ? ValueType::kDouble
                                                        : ValueType::kInt64)});
  }

  for (const int64_t num_parts : {int64_t{8}, int64_t{1}}) {
    const size_t n = num_parts == 1 ? 2048 : 4096;
    std::vector<Row> rows = build_rows(n, num_parts, false);
    std::vector<std::vector<Value>> ref_cols;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, actual,
        RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                         /*dop=*/4, size_t{64} << 20, /*always_spill=*/false));
    ASSERT_EQ(actual.size(), n);
    for (size_t wi = 0; wi < outputs.size(); ++wi) {
      for (size_t r = 0; r < n; ++r) {
        ExpectValueBitExact(actual[r][5 + wi], ref_cols[wi][r],
                            "parts=" + std::to_string(num_parts) + " " +
                                outputs[wi].name + " r=" + std::to_string(r));
      }
    }
  }

  // NaN in MIN/MAX(DOUBLE) falls back cleanly with bit-exact parity.
  std::vector<Row> nan_rows = build_rows(256, 2, true);
  std::vector<std::vector<Value>> nan_ref;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, nan_rows, input_schema, nullptr, {}, &nan_ref, true));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, nan_actual,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs,
                       nan_rows, /*dop=*/2, size_t{64} << 20, false));
  ASSERT_EQ(nan_actual.size(), nan_rows.size());
  for (size_t wi = 0; wi < outputs.size(); ++wi) {
    for (size_t r = 0; r < nan_rows.size(); ++r) {
      ExpectValueBitExact(
          nan_actual[r][5 + wi], nan_ref[wi][r],
          "nan " + outputs[wi].name + " r=" + std::to_string(r));
    }
  }

  // Visible sliding frame INT64 SUM overflow reports kIsInfinity even when
  // adjacent rows outside that frame cancel the total.
  std::vector<Row> ovf_rows{
      Row({Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{0}),
           Value(max_i), Value(0.0)}),
      Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{1}),
           Value(max_i), Value(0.0)}),
      Row({Value(int64_t{2}), Value(int64_t{1}), Value(int64_t{2}),
           Value(-max_i), Value(0.0)}),
      Row({Value(int64_t{3}), Value(int64_t{1}), Value(int64_t{3}),
           Value(-max_i), Value(0.0)}),
  };
  const std::vector<NamedExpression> ovf_outputs{
      {"sum_v_ovf",
       MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetPreceding, 1,
                        WFB::kCurrentRow, std::nullopt)}};
  const Schema ovf_schema =
      input_schema + Schema("", {Column("sum_v_ovf", ValueType::kInt64)});
  const auto ovf_res =
      RunOocWindowSink(*context_, input_schema, ovf_schema, ovf_outputs,
                       ovf_rows, /*dop=*/1, size_t{64} << 20, false);
  EXPECT_EQ(ovf_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST_F(WindowCoEvalTest, K6BoundaryMaskLongVarCharAndEmbeddedNul) {
  const Schema input_schema(
      "k6s",
      {Column("id", ValueType::kInt64), Column("g", ValueType::kVarChar),
       Column("ts", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  const std::string p_base = "ABCDEFGHIJKL";  // 12B colliding prefix
  const std::vector<std::string> parts{p_base + "_alpha", p_base + "_beta",
                                       p_base + std::string("\0x", 2),
                                       p_base + std::string("\0y", 2), ""};
  const std::vector<std::string> keys{"123456789012a", "123456789012b",
                                      std::string("a\0b", 3),
                                      std::string("a\0c", 3), "a"};
  std::vector<Row> rows;
  constexpr size_t kRows = 2048;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    Value g =
        (i % 17 == 0) ? Value() : Value(std::string(parts[i % parts.size()]));
    Value ts = (i % 19 == 0) ? Value()
                             : Value(std::string(keys[(i * 3) % keys.size()]));
    rows.emplace_back(Row({Value(static_cast<int64_t>(i)), std::move(g),
                           std::move(ts), Value(static_cast<int64_t>(i % 7))}));
  }
  const std::vector<NamedExpression> outputs{
      {"rn", MakeWindow("ROW_NUMBER", "", true, false)},
      {"rk", MakeWindow("RANK", "", true, false)},
      {"drk", MakeWindow("DENSE_RANK", "", true, false)},
      {"cnt_rng", MakeWindow("COUNT", "", true, false)},
      {"sum_grp_excl",
       MakeFramedWindow("SUM", "v", WindowFrameUnit::kGroups,
                        WindowFrameBoundType::kOffsetPreceding, 1,
                        WindowFrameBoundType::kOffsetFollowing, 1,
                        WindowFrameExclusion::kGroup)},
      {"lag_v",
       [&] {
         auto w = MakeWindow("LAG", "v", true, false);
         w->args.push_back(ConstantValueExp(Value(int64_t{2})));
         w->args.push_back(ConstantValueExp(Value(int64_t{-1})));
         return w;
       }()},
  };
  const Schema output_schema =
      input_schema + Schema("", {Column("rn", ValueType::kInt64),
                                 Column("rk", ValueType::kInt64),
                                 Column("drk", ValueType::kInt64),
                                 Column("cnt_rng", ValueType::kInt64),
                                 Column("sum_grp_excl", ValueType::kInt64),
                                 Column("lag_v", ValueType::kInt64)});
  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
  }
  std::vector<std::vector<Value>> ref_cols;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, actual,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/4, size_t{64} << 20, false));
  ASSERT_EQ(actual.size(), kRows);
  for (size_t wi = 0; wi < outputs.size(); ++wi) {
    for (size_t r = 0; r < kRows; ++r) {
      ExpectValueBitExact(actual[r][4 + wi], ref_cols[wi][r],
                          outputs[wi].name + " r=" + std::to_string(r));
    }
  }
}

TEST_F(WindowCoEvalTest, K6NullSchemaOutputTypeInference) {
  // Plan::WindowColumnType leaves SUM(INT64), MIN/MAX(INT64), and LAG/LEAD
  // output columns typed as kNull; verify TryFinalizeTupleWindow infers the
  // concrete output type cleanly and preserves exact results.
  const Schema input_schema(
      "k6n", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
              Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("d", ValueType::kDouble)});
  std::vector<Row> rows;
  constexpr size_t kRows = 512;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    rows.emplace_back(
        Row({Value(static_cast<int64_t>(i)), Value(static_cast<int64_t>(i % 4)),
             Value(static_cast<int64_t>((i * 5) % 31)),
             (i % 7 == 0) ? Value() : Value(static_cast<int64_t>(i % 19) - 9),
             (i % 11 == 0) ? Value() : Value(static_cast<double>(i % 13))}));
  }
  using WFU = WindowFrameUnit;
  using WFB = WindowFrameBoundType;
  auto make_nav = [](const std::string& fn, const std::string& col, int64_t off,
                     Value def) {
    auto w = MakeWindow(fn, col, true, false);
    w->args.push_back(ConstantValueExp(Value(off)));
    w->args.push_back(ConstantValueExp(std::move(def)));
    return w;
  };
  const std::vector<NamedExpression> outputs{
      {"sum_v", MakeFramedWindow("SUM", "v", WFU::kRows, WFB::kOffsetPreceding,
                                 3, WFB::kOffsetFollowing, 3)},
      {"avg_v", MakeFramedWindow("AVG", "v", WFU::kRows, WFB::kOffsetPreceding,
                                 3, WFB::kOffsetFollowing, 3)},
      {"min_v", MakeFramedWindow("MIN", "v", WFU::kRows, WFB::kOffsetPreceding,
                                 3, WFB::kOffsetFollowing, 3)},
      {"max_v", MakeFramedWindow("MAX", "v", WFU::kRows, WFB::kOffsetPreceding,
                                 3, WFB::kOffsetFollowing, 3)},
      {"lag_v", make_nav("LAG", "v", 1, Value(int64_t{-1}))},
      {"lead_d", make_nav("LEAD", "d", 2, Value(0.5))},
  };
  Schema output_schema = input_schema;
  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
    output_schema =
        output_schema + Schema("", {Column(out.name, ValueType::kNull)});
  }

  std::vector<std::vector<Value>> ref_cols;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, actual,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/2, size_t{64} << 20, /*always_spill=*/false));

  ASSERT_EQ(actual.size(), kRows);
  for (size_t wi = 0; wi < outputs.size(); ++wi) {
    for (size_t r = 0; r < kRows; ++r) {
      ExpectValueBitExact(actual[r][5 + wi], ref_cols[wi][r],
                          outputs[wi].name + " r=" + std::to_string(r));
    }
  }
}

TEST_F(WindowCoEvalTest, K6LagLeadSinglePartitionParallelAndGroupsValidation) {
  constexpr size_t kRows = 2048;
  const Schema input_schema(
      "k6p", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
              Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("d", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    rows.emplace_back(
        Row({Value(static_cast<int64_t>(i)), Value(int64_t{1}),
             Value(static_cast<int64_t>((i * 3) % 41)),
             (i % 9 == 0) ? Value() : Value(static_cast<int64_t>(i) - 500),
             (i % 13 == 0) ? Value() : Value(static_cast<double>(i) * 0.5)}));
  }
  auto make_nav = [](const std::string& fn, const std::string& col, int64_t off,
                     Value def) {
    auto w = MakeWindow(fn, col, true, false);
    w->args.push_back(ConstantValueExp(Value(off)));
    w->args.push_back(ConstantValueExp(std::move(def)));
    return w;
  };
  auto check_parity = [&](const std::string& label,
                          const std::vector<NamedExpression>& outputs,
                          const Schema& out_schema) {
    std::vector<const WindowFunctionCallExpression*> ptrs;
    for (const auto& out : outputs) {
      ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
    }
    std::vector<std::vector<Value>> ref_cols;
    ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
        *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, actual,
        RunOocWindowSink(*context_, input_schema, out_schema, outputs, rows,
                         /*dop=*/4, size_t{64} << 20, /*always_spill=*/false));
    ASSERT_EQ(actual.size(), kRows) << label;
    for (size_t wi = 0; wi < outputs.size(); ++wi) {
      for (size_t r = 0; r < kRows; ++r) {
        ExpectValueBitExact(
            actual[r][5 + wi], ref_cols[wi][r],
            label + " " + outputs[wi].name + " r=" + std::to_string(r));
      }
    }
  };

  // Exercises `split` parallel path for {LAG, LEAD, ROW_NUMBER}.
  const std::vector<NamedExpression> split_outputs{
      {"lag_v", make_nav("LAG", "v", 3, Value(int64_t{-77}))},
      {"lead_d", make_nav("LEAD", "d", 5, Value(12.5))},
      {"rn", MakeWindow("ROW_NUMBER", "", true, false)},
  };
  const Schema split_schema =
      input_schema + Schema("", {Column("lag_v", ValueType::kInt64),
                                 Column("lead_d", ValueType::kDouble),
                                 Column("rn", ValueType::kInt64)});
  check_parity("split", split_outputs, split_schema);

  // Exercises `run_single_huge_parallel` phase 3 for {LAG, LEAD, whole SUM}.
  const std::vector<NamedExpression> huge_outputs{
      {"lag_v", make_nav("LAG", "v", 2, Value(int64_t{-11}))},
      {"lead_d", make_nav("LEAD", "d", 4, Value(-2.25))},
      {"sum_v_whole",
       MakeFramedWindow("SUM", "v", WindowFrameUnit::kRows,
                        WindowFrameBoundType::kUnboundedPreceding, std::nullopt,
                        WindowFrameBoundType::kUnboundedFollowing,
                        std::nullopt)},
  };
  const Schema huge_schema =
      input_schema + Schema("", {Column("lag_v", ValueType::kInt64),
                                 Column("lead_d", ValueType::kDouble),
                                 Column("sum_v_whole", ValueType::kInt64)});
  check_parity("huge", huge_outputs, huge_schema);

  // GROUPS frame without ORDER BY must fail with InvalidArg even for
  // UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING (with or without EXCLUDE).
  for (const auto excl :
       {WindowFrameExclusion::kNone, WindowFrameExclusion::kCurrentRow}) {
    auto w_bad = std::make_shared<WindowFunctionCallExpression>();
    w_bad->function = "SUM";
    w_bad->args = {ColumnValueExp("v")};
    w_bad->partition_by = {ColumnValueExp("g")};
    w_bad->has_frame = true;
    w_bad->frame_unit = WindowFrameUnit::kGroups;
    w_bad->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
    w_bad->frame_end.type = WindowFrameBoundType::kUnboundedFollowing;
    w_bad->exclusion = excl;
    const std::vector<NamedExpression> bad_outputs{{"bad", w_bad}};
    const Schema bad_schema =
        input_schema + Schema("", {Column("bad", ValueType::kInt64)});
    const auto bad_res =
        RunOocWindowSink(*context_, input_schema, bad_schema, bad_outputs, rows,
                         /*dop=*/1, size_t{64} << 20, /*always_spill=*/false);
    EXPECT_EQ(bad_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST_F(WindowCoEvalTest, ParallelRankingTopKMergesSortKeyOrderDomains) {
  const Schema input_schema(
      "t", {Column("id", ValueType::kInt64), Column("k", ValueType::kVarChar)});
  const Schema output_schema =
      input_schema + Schema("", {Column("rn", ValueType::kInt64)});
  auto w = std::make_shared<WindowFunctionCallExpression>();
  w->function = "ROW_NUMBER";
  w->order_by.push_back(
      WindowOrderTerm{.expression = ColumnValueExp("k"), .ascending = true});
  const std::vector<NamedExpression> outputs{{"rn", w}};

  auto run_two_workers = [&](const std::vector<Row>& w0_rows,
                             const std::vector<Row>& w1_rows, size_t limit,
                             bool always_spill, bool spill_w0_after_consume) {
    auto& mb = ProcessMemoryBudget::Global();
    const bool prev_spill = mb.AlwaysSpillEnabled();
    mb.SetTestAlwaysSpill(always_spill);
    struct Guard {
      ProcessMemoryBudget& mb;
      bool prev_spill;
      ~Guard() { mb.SetTestAlwaysSpill(prev_spill); }
    } guard{mb, prev_spill};

    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(size_t{64} << 20);
    EXPECT_TRUE(grant_or.HasValue());
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant_or.Value()), 2);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = 2;
    OocWindowSink sink(input_schema, output_schema, outputs,
                       /*preserve_input_order=*/false,
                       /*spill_capable_plan=*/true, size_t{64} << 20);
    EXPECT_TRUE(sink.TryEnableRankingLimit(0, limit));
    Status st = sink.Init(&ctx, 2);
    if (!st.ok()) return st;

    auto feed = [&](size_t worker_id, const std::vector<Row>& rows) -> Status {
      if (rows.empty()) return Status::kSuccess;
      DataChunk chunk(input_schema, rows.size());
      for (const Row& r : rows) chunk.Append(r);
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
      return sink.ConsumeTile(&ctx, worker_id, tile);
    };

    st = feed(0, w0_rows);
    if (!st.ok()) return st;
    if (spill_w0_after_consume) {
      st = sink.OnSpillRequested(&ctx, 0);
      if (!st.ok()) return st;
    }
    st = feed(1, w1_rows);
    if (!st.ok()) return st;
    st = sink.Combine(&ctx);
    if (!st.ok()) return st;
    return sink.Finalize(&ctx).GetStatus();
  };

  const Value bin_a = Value("a").WithCollation(1);
  const Value bin_b = Value("b").WithCollation(1);
  const Value ci_z = Value("z").WithCollation(2);
  const Value ci_a = Value("a").WithCollation(2);
  const Value raw_a = Value("a");
  const Value raw_b = Value("b");

  const std::vector<Row> w0_bin{Row({Value(int64_t{1}), bin_a}),
                                Row({Value(int64_t{2}), bin_b})};
  const std::vector<Row> w1_ci{Row({Value(int64_t{3}), ci_z})};
  const std::vector<Row> w0_raw{Row({Value(int64_t{1}), raw_a}),
                                Row({Value(int64_t{2}), raw_b})};
  const std::vector<Row> w0_ci{Row({Value(int64_t{1}), ci_a})};
  const std::vector<Row> w1_bin{Row({Value(int64_t{2}), bin_b})};
  const std::vector<Row> w1_null{Row({Value(int64_t{2}), Value()})};

  // Resident and spill both reject binary vs und:ci, even when the und:ci row
  // loses to worker 0's limit=1 bound.
  EXPECT_EQ(run_two_workers(w0_bin, w1_ci, 1, false, false).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(run_two_workers(w0_bin, w1_ci, 1, true, false).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(run_two_workers(w0_bin, w1_ci, 1, false, true).GetCode(),
            StatusCode::kInvalidArgument);
  // Untagged columnar VARCHAR observes kBinary, so mixing with und:ci fails.
  EXPECT_EQ(run_two_workers(w0_raw, w1_ci, 1, false, false).GetCode(),
            StatusCode::kInvalidArgument);
  // limit=0 still observes and rejects conflicting worker domains.
  EXPECT_EQ(run_two_workers(w0_bin, w1_ci, 0, false, false).GetCode(),
            StatusCode::kInvalidArgument);

  EXPECT_EQ(run_two_workers(w0_bin, w1_bin, 1, false, false), Status::kSuccess);
  EXPECT_EQ(run_two_workers(w0_raw, w1_bin, 1, false, false), Status::kSuccess);
  EXPECT_EQ(run_two_workers(w0_ci, {}, 1, false, false), Status::kSuccess);
  EXPECT_EQ(run_two_workers(w0_ci, w1_null, 1, false, false), Status::kSuccess);
}

TEST_F(WindowCoEvalTest, MultiPartitionHoistAndSingleVarCharRankingTopK) {
  constexpr size_t kPartitions = 600;
  constexpr size_t kRowsPerPart = 9;
  constexpr size_t kRows = kPartitions * kRowsPerPart;
  const Schema input_schema(
      "mp", {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
             Column("d", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t p = 0; p < kPartitions; ++p) {
    for (size_t j = 0; j < kRowsPerPart; ++j) {
      const size_t id = p * kRowsPerPart + j;
      const int64_t ts = static_cast<int64_t>(j / 2);
      const Value v =
          (j == 4 && (p % 3 == 0))
              ? Value()
              : Value(static_cast<int64_t>((p * 7 + j * 13) % 97) - 40);
      Value d;
      if (p == 123 && j == 0) {
        d = Value(1e16);
      } else if (p == 123 && j == 1) {
        d = Value(1.0);
      } else if (p == 123 && j == 2) {
        d = Value(-1e16);
      } else if (j == 3 && (p % 5 == 0)) {
        d = Value();
      } else {
        d = Value(static_cast<double>((p % 11) * 3 + j) * 0.25);
      }
      rows.emplace_back(Row({Value(static_cast<int64_t>(id)),
                             Value(static_cast<int64_t>(p)), Value(ts), v, d}));
    }
  }

  const std::vector<NamedExpression> outputs{
      {"rn", MakeWindow("ROW_NUMBER", "", true, false)},
      {"rk", MakeWindow("RANK", "", true, false)},
      {"drk", MakeWindow("DENSE_RANK", "", true, false)},
      {"sum_d", MakeWindow("SUM", "d", false, false)},
      {"avg_d", MakeWindow("AVG", "d", false, false)},
      {"min_d", MakeWindow("MIN", "d", false, false)},
      {"max_v", MakeWindow("MAX", "v", false, false)},
  };
  Schema output_schema = input_schema;
  std::vector<const WindowFunctionCallExpression*> ptrs;
  for (const auto& out : outputs) {
    ptrs.push_back(&out.expression->AsWindowFunctionCallExpression());
    const ValueType vt =
        (out.name == "sum_d" || out.name == "avg_d" || out.name == "min_d")
            ? ValueType::kDouble
            : ValueType::kInt64;
    output_schema = output_schema + Schema("", {Column(out.name, vt)});
  }

  std::vector<std::vector<Value>> ref_cols;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, ptrs, rows, input_schema, nullptr, {}, &ref_cols, true));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, par_rows,
      RunOocWindowSink(*context_, input_schema, output_schema, outputs, rows,
                       /*dop=*/4, size_t{64} << 20, /*always_spill=*/false));

  ASSERT_EQ(par_rows.size(), kRows);
  for (size_t r = 0; r < kRows; ++r) {
    for (size_t c = 0; c < outputs.size(); ++c) {
      ExpectValueBitExact(par_rows[r][input_schema.ColumnCount() + c],
                          ref_cols[c][r],
                          "r=" + std::to_string(r) + " c=" + std::to_string(c));
    }
  }

  // Single-VARCHAR-partition RankingTopK with NULL partition + ties at dop=2.
  const Schema vc_in("vc", {Column("cat", ValueType::kVarChar),
                            Column("v", ValueType::kDouble)});
  const Schema vc_out = vc_in + Schema("", {Column("rk", ValueType::kInt64)});
  std::vector<NamedExpression> vc_exprs{
      {"rk", WindowFunctionCallExp(
                 "RANK", {}, {ColumnValueExp("cat")},
                 {WindowOrderTerm{ColumnValueExp("v"), false, false}})}};
  std::vector<Row> w0_rows{
      Row({Value("books"), Value(30.0)}), Row({Value("books"), Value(20.0)}),
      Row({Value("books"), Value(20.0)}), Row({Value("books"), Value(10.0)}),
      Row({Value(), Value(50.0)}),
  };
  std::vector<Row> w1_rows{
      Row({Value("music"), Value(90.0)}), Row({Value("music"), Value(80.0)}),
      Row({Value("music"), Value(70.0)}), Row({Value(), Value(40.0)}),
      Row({Value(), Value(30.0)}),
  };

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{64} << 20));
  OocQueryMetrics metrics;
  PipelineContext ctx(context_.get(), std::move(grant), 2);
  OocQueryScope scope(&metrics, &ctx.grant);
  ctx.permitted_dop = 2;
  OocWindowSink sink(vc_in, vc_out, vc_exprs, /*preserve_input_order=*/false,
                     /*spill_capable_plan=*/true, size_t{64} << 20);
  ASSERT_TRUE(sink.TryEnableRankingLimit(0, 2));
  ASSERT_SUCCESS(sink.Init(&ctx, 2));

  auto feed_vc = [&](size_t wi, const std::vector<Row>& in) -> Status {
    DataChunk chunk(vc_in, in.size());
    for (const Row& r : in) chunk.Append(r);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
    return sink.ConsumeTile(&ctx, wi, tile);
  };
  ASSERT_SUCCESS(feed_vc(0, w0_rows));
  ASSERT_SUCCESS(feed_vc(1, w1_rows));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  TileArena out_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  std::vector<Row> got;
  while (true) {
    TileView tile;
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          src->NextTile(&ctx, out_arena, &tile, 1024));
    if (!has) break;
    for (uint32_t r = 0; r < tile.Size(); ++r) got.push_back(tile.RowAt(r));
  }

  // Consume+Combine+Finalize incurred 0 row conversions; only test readout did.
  EXPECT_EQ(metrics.Snapshot().row_conversions, got.size());
  // books: 30(1), 20(2), 20(2) [3 rows]; music: 90(1), 80(2) [2 rows];
  // NULL: 50(1), 40(2) [2 rows] -> 7 rows total.
  EXPECT_EQ(got.size(), 7U);
}

TEST_F(WindowCoEvalTest, ProjectOpConstSlotZeroRowConversions) {
  const Schema in_schema(
      "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  const std::vector<NamedExpression> exprs{
      {"a", ColumnValueExp("a")},
      {"c_null", ConstantValueExp(Value())},
      {"c_str", ConstantValueExp(Value("store channel"))},
      {"b", ColumnValueExp("b")},
  };
  ProjectOp op(exprs, in_schema);
  DataChunk chunk(in_schema, 4);
  chunk.Append(Row({Value(int64_t{10}), Value("x")}));
  chunk.Append(Row({Value(int64_t{20}), Value("y")}));
  chunk.Append(Row({Value(int64_t{30}), Value()}));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, &in_tile));

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{8} << 20));
  OocQueryMetrics metrics;
  PipelineContext ctx(context_.get(), std::move(grant), 1);
  OocQueryScope scope(&metrics, &ctx.grant);
  ASSERT_SUCCESS(op.Open(&ctx));
  TileView out_tile;
  bool exhausted = false;
  ASSERT_SUCCESS(op.ProcessTile(&ctx, in_tile, arena, &out_tile, &exhausted));

  EXPECT_EQ(metrics.Snapshot().row_conversions, 0U);
  ASSERT_EQ(out_tile.Size(), 3U);
  ASSERT_EQ(out_tile.ColumnCount(), 4U);
  EXPECT_EQ(out_tile.Col(1).encoding, TileEncoding::kConst);
  EXPECT_TRUE(out_tile.Col(1).IsAllNull());
  EXPECT_NE(out_tile.Col(2).encoding, TileEncoding::kRowRef);
  EXPECT_EQ(out_tile.ValueAt(2, 0), Value("store channel"));
  EXPECT_EQ(out_tile.ValueAt(2, 2), Value("store channel"));
  EXPECT_EQ(out_tile.ValueAt(0, 1), Value(int64_t{20}));
  EXPECT_TRUE(out_tile.ValueAt(3, 2).IsNull());
}

TEST_F(WindowCoEvalTest, DescribePartitionChainParticipantGuardsAndParity) {
  auto make_vc_col = [](const std::string& name, Collation coll) {
    Column col(name, ValueType::kVarChar);
    col.SetCollation(static_cast<uint8_t>(coll));
    return col;
  };
  const Schema in_s(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_s = in_s + Schema("", {Column("rn", ValueType::kInt64)});
  const Schema out2_s = out_s + Schema("", {Column("sv", ValueType::kInt64)});
  const std::vector<NamedExpression> part_k{
      {"rn", WindowFunctionCallExp(
                 "ROW_NUMBER", {}, {ColumnValueExp("k")},
                 {WindowOrderTerm{ColumnValueExp("v"), true, std::nullopt}})}};

  // Positive: partitioned, unordered, non-partition-ordered.
  {
    OocWindowSink sink(in_s, out_s, part_k, /*preserve_input_order=*/false,
                       /*spill_capable_plan=*/true);
    const auto part = sink.DescribePartitionChainParticipant();
    ASSERT_TRUE(part.has_value());
    ASSERT_EQ(part->in_keys.size(), 1U);
    ASSERT_EQ(part->out_keys.size(), 1U);
    EXPECT_EQ(part->in_keys[0].slot, 0U);
    EXPECT_EQ(part->out_keys[0].slot, 0U);
    EXPECT_EQ(part->in_keys[0].type, ValueType::kInt64);
    EXPECT_EQ(part->in_keys[0].collation, Collation::kNone);
    ASSERT_TRUE(part->factory != nullptr);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSink>, created,
                          part->factory(nullptr, 0, false));
    ASSERT_NE(created, nullptr);
  }

  // Positive: multi-window sharing the same PARTITION BY, plus ranking limit.
  {
    const std::vector<NamedExpression> shared{
        {"rn", WindowFunctionCallExp(
                   "RANK", {}, {ColumnValueExp("k")},
                   {WindowOrderTerm{ColumnValueExp("v"), true, std::nullopt}})},
        {"sv", WindowFunctionCallExp("COUNT", {ColumnValueExp("v")},
                                     {ColumnValueExp("k")}, {})}};
    OocWindowSink multi(in_s, out2_s, shared, false, true);
    EXPECT_TRUE(multi.DescribePartitionChainParticipant().has_value());

    const std::vector<NamedExpression> rank_only{
        {"rn", WindowFunctionCallExp("RANK", {}, {ColumnValueExp("k")},
                                     {WindowOrderTerm{ColumnValueExp("v"), true,
                                                      std::nullopt}})}};
    OocWindowSink limited(in_s, out_s, rank_only, false, true);
    ASSERT_TRUE(limited.TryEnableRankingLimit(0, 2));
    const auto part = limited.DescribePartitionChainParticipant();
    ASSERT_TRUE(part.has_value());
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSink>, created,
                          part->factory(nullptr, 0, false));
    auto* win = dynamic_cast<OocWindowSink*>(created.get());
    ASSERT_NE(win, nullptr);
    EXPECT_EQ(win->RankingLimit(), std::optional<size_t>(2));
  }

  // Positive: matching und:ci and binary VARCHAR partition keys.
  for (const Collation coll :
       {Collation::kCaseInsensitive, Collation::kBinary}) {
    const Schema vc_in(
        "s", {make_vc_col("k", coll), Column("v", ValueType::kInt64)});
    const Schema vc_out = vc_in + Schema("", {Column("rn", ValueType::kInt64)});
    OocWindowSink sink(vc_in, vc_out, part_k, false, true);
    const auto part = sink.DescribePartitionChainParticipant();
    ASSERT_TRUE(part.has_value());
    EXPECT_EQ(part->in_keys[0].collation, coll);
  }

  // Negative: preserve_input_order, input_partition_ordered, empty outputs,
  // unpartitioned, mismatched PARTITION BY, computed key, parameter slot,
  // vector/null key, output width mismatch, and und:ci vs binary conflict.
  EXPECT_FALSE(OocWindowSink(in_s, out_s, part_k, true, true)
                   .DescribePartitionChainParticipant()
                   .has_value());
  EXPECT_FALSE(OocWindowSink(in_s, out_s, part_k, false, true, 0, true)
                   .DescribePartitionChainParticipant()
                   .has_value());
  EXPECT_FALSE(OocWindowSink(in_s, in_s, {}, false, true)
                   .DescribePartitionChainParticipant()
                   .has_value());
  EXPECT_FALSE(OocWindowSink(in_s, out_s, part_k, false, true)
                   .DescribePartitionChainParticipant()
                   ->in_keys.empty());
  {
    const std::vector<NamedExpression> unpart{
        {"rn", WindowFunctionCallExp("ROW_NUMBER", {}, {},
                                     {WindowOrderTerm{ColumnValueExp("v"), true,
                                                      std::nullopt}})}};
    EXPECT_FALSE(OocWindowSink(in_s, out_s, unpart, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());
  }
  {
    const std::vector<NamedExpression> mismatched{
        {"rn",
         WindowFunctionCallExp("ROW_NUMBER", {}, {ColumnValueExp("k")}, {})},
        {"sv", WindowFunctionCallExp("SUM", {ColumnValueExp("v")},
                                     {ColumnValueExp("v")}, {})}};
    EXPECT_FALSE(OocWindowSink(in_s, out2_s, mismatched, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());
  }
  {
    const std::vector<NamedExpression> computed{
        {"rn",
         WindowFunctionCallExp(
             "ROW_NUMBER", {},
             {BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))},
             {})}};
    EXPECT_FALSE(OocWindowSink(in_s, out_s, computed, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());
  }
  {
    Column vec_col("k", ValueType::kBytes);
    vec_col.SetVectorDimension(4);
    const Schema vec_in("tv", {vec_col, Column("v", ValueType::kInt64)});
    const Schema vec_out =
        vec_in + Schema("", {Column("rn", ValueType::kInt64)});
    EXPECT_FALSE(OocWindowSink(vec_in, vec_out, part_k, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());

    const Schema null_in(
        "tn", {Column("k", ValueType::kNull), Column("v", ValueType::kInt64)});
    const Schema null_out =
        null_in + Schema("", {Column("rn", ValueType::kInt64)});
    EXPECT_FALSE(OocWindowSink(null_in, null_out, part_k, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());

    // Mismatched output schema width.
    EXPECT_FALSE(OocWindowSink(in_s, in_s, part_k, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());

    // und:ci input column vs binary output column.
    const Schema ci_in("sc", {make_vc_col("k", Collation::kCaseInsensitive),
                              Column("v", ValueType::kInt64)});
    const Schema bin_out = Schema("sc", {make_vc_col("k", Collation::kBinary),
                                         Column("v", ValueType::kInt64)}) +
                           Schema("", {Column("rn", ValueType::kInt64)});
    EXPECT_FALSE(OocWindowSink(ci_in, bin_out, part_k, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());

    // und:ci input column vs binary COLLATE expression.
    const Schema ci_out = ci_in + Schema("", {Column("rn", ValueType::kInt64)});
    const std::vector<NamedExpression> bin_expr_win{
        {"rn", WindowFunctionCallExp(
                   "ROW_NUMBER", {},
                   {ApplyCollationSpec(ColumnValueExp("k"), "binary")}, {})}};
    EXPECT_FALSE(OocWindowSink(ci_in, ci_out, bin_expr_win, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());

    // ParameterSlot in PARTITION BY must decline.
    const std::vector<NamedExpression> param_win{
        {"rn",
         WindowFunctionCallExp(
             "ROW_NUMBER", {},
             {std::make_shared<ParameterSlot>(0, Value(int64_t{1}))}, {})}};
    EXPECT_FALSE(OocWindowSink(in_s, out_s, param_win, false, true)
                     .DescribePartitionChainParticipant()
                     .has_value());
  }

  // E2E AutoWirePartitionChains parity helpers.
  auto drain_exec = [](PipelineExecutor* exec) {
    std::vector<Row> rows;
    DataChunk chunk;
    while (true) {
      const size_t n = exec->NextBatch(&chunk, kDefaultVectorSize);
      if (n == 0) break;
      for (size_t i = 0; i < n; ++i) rows.push_back(chunk.RowAt(i));
    }
    return rows;
  };
  auto sort_rows = [](std::vector<Row> rows) {
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      const size_t n = std::min(a.Count(), b.Count());
      for (size_t i = 0; i < n; ++i) {
        if (a[i].IsNull() != b[i].IsNull()) return a[i].IsNull();
        if (a[i].IsNull()) continue;
        if (a[i] != b[i]) {
          if (a[i].type == ValueType::kVarChar &&
              b[i].type == ValueType::kVarChar) {
            return a[i].AsString() < b[i].AsString();
          }
          return a[i].AsInt64() < b[i].AsInt64();
        }
      }
      return a.Count() < b.Count();
    });
    return rows;
  };
  struct SpillGuard {
    bool prev_spill;
    explicit SpillGuard(size_t budget, bool always_spill)
        : prev_spill(ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
      auto& mb = ProcessMemoryBudget::Global();
      mb.SetTestAlwaysSpill(always_spill);
      mb.SetTestOpMemoryBytes(always_spill ? budget : 0);
    }
    ~SpillGuard() {
      auto& mb = ProcessMemoryBudget::Global();
      mb.SetTestAlwaysSpill(prev_spill);
      mb.SetTestOpMemoryBytes(0);
    }
  };

  // E2E HashJoin -> Window (NULL keys, ties, empty input, AlwaysSpill, DOP=4).
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  const Schema js = ls + rs;
  const Schema jw_out = js + Schema("", {Column("rn", ValueType::kInt64),
                                         Column("rk_tie", ValueType::kInt64),
                                         Column("drk", ValueType::kInt64),
                                         Column("sv", ValueType::kInt64)});
  const std::vector<NamedExpression> jw_exprs{
      {"rn", WindowFunctionCallExp(
                 "ROW_NUMBER", {}, {ColumnValueExp(ColumnName("l", "lk"))},
                 {WindowOrderTerm{ColumnValueExp(ColumnName("l", "lv")), true,
                                  std::nullopt},
                  WindowOrderTerm{ColumnValueExp(ColumnName("r", "rv")), true,
                                  std::nullopt}})},
      {"rk_tie", WindowFunctionCallExp(
                     "RANK", {}, {ColumnValueExp(ColumnName("l", "lk"))},
                     {WindowOrderTerm{ColumnValueExp(ColumnName("l", "lv")),
                                      true, std::nullopt}})},
      {"drk", WindowFunctionCallExp(
                  "DENSE_RANK", {}, {ColumnValueExp(ColumnName("l", "lk"))},
                  {WindowOrderTerm{ColumnValueExp(ColumnName("l", "lv")), true,
                                   std::nullopt}})},
      {"sv",
       WindowFunctionCallExp("SUM", {ColumnValueExp(ColumnName("r", "rv"))},
                             {ColumnValueExp(ColumnName("l", "lk"))}, {})}};

  std::vector<Row> left_rows;
  std::vector<Row> right_rows;
  for (int64_t i = 0; i < 200; ++i) {
    const Value key = (i % 10 == 0) ? Value() : Value(i % 17);
    left_rows.emplace_back(std::vector<Value>{key, Value(i % 5)});
  }
  for (int64_t i = 0; i < 40; ++i) {
    const Value key = (i % 8 == 0) ? Value() : Value(i % 17);
    right_rows.emplace_back(std::vector<Value>{key, Value(i + 1)});
  }

  auto run_join_win = [&](const std::vector<Row>& lrows,
                          const std::vector<Row>& rrows, JoinKind kind,
                          bool constrained, size_t dop,
                          std::string* explain_out) {
    OocHashJoinSpec jspec;
    jspec.kind = kind;
    jspec.left_cols = {0};
    jspec.right_cols = {0};
    jspec.left_schema = ls;
    jspec.right_schema = rs;
    auto jc = std::make_shared<OocHashJoinContext>(jspec);
    PipelineGraph g;
    g.output_schema = jw_out;
    g.requested_dop = dop;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Build",
        .source = std::make_shared<RowVectorSource>(rrows),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(jc, "Build"),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "ProbeWin",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            jc, std::make_shared<RowVectorSource>(lrows),
            std::vector<std::shared_ptr<PipelineOperator>>{}),
        .operators = {},
        .sink =
            std::make_shared<OocWindowSink>(js, jw_out, jw_exprs, false, true),
        .output_binding = nullptr,
    });
    std::optional<SpillGuard> guard;
    if (constrained) guard.emplace(size_t{64} << 10, true);
    PipelineExecutor exec(context_.get(), std::move(g));
    std::vector<Row> out = drain_exec(&exec);
    EXPECT_SUCCESS(exec.GetStatus());
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return sort_rows(std::move(out));
  };

  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter}) {
    const auto ref =
        run_join_win(left_rows, right_rows, kind, false, 1, nullptr);
    std::string ex1;
    std::string ex4;
    const auto ch1 = run_join_win(left_rows, right_rows, kind, true, 1, &ex1);
    const auto ch4 = run_join_win(left_rows, right_rows, kind, true, 4, &ex4);
    EXPECT_EQ(ch1, ref);
    EXPECT_EQ(ch4, ref);
    EXPECT_NE(ex1.find("JoinPartitionChain("), std::string::npos) << ex1;
    EXPECT_NE(ex1.find("partition_chains=1/"), std::string::npos) << ex1;
    EXPECT_NE(ex4.find("JoinPartitionChain("), std::string::npos) << ex4;
    EXPECT_EQ(run_join_win({}, {}, kind, true, 1, nullptr).size(), 0U);
    EXPECT_EQ(run_join_win(left_rows, {}, kind, true, 1, nullptr),
              run_join_win(left_rows, {}, kind, false, 1, nullptr));
  }

  // E2E GroupAgg -> Window (NULL partition keys, ties, empty, AlwaysSpill,
  // DOP=4).
  const Schema agg_s(
      "a", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema aw_out = agg_s + Schema("", {Column("rn", ValueType::kInt64),
                                            Column("sv", ValueType::kInt64)});
  const std::vector<NamedExpression> aw_exprs{
      {"rn", WindowFunctionCallExp(
                 "RANK", {}, {ColumnValueExp("k")},
                 {WindowOrderTerm{ColumnValueExp("v"), true, std::nullopt}})},
      {"sv", WindowFunctionCallExp("SUM", {ColumnValueExp("v")},
                                   {ColumnValueExp("k")}, {})}};
  std::vector<Row> agg_rows;
  for (int64_t i = 0; i < 300; ++i) {
    const Value key = (i % 15 == 0) ? Value() : Value(i % 25);
    agg_rows.emplace_back(std::vector<Value>{key, Value(i % 7)});
  }
  auto run_agg_win = [&](const std::vector<Row>& rows, bool constrained,
                         size_t dop, std::string* explain_out) {
    PipelineGraph g;
    g.output_schema = aw_out;
    g.requested_dop = dop;
    auto def0 = std::make_shared<DeferredPipelineSource>("AggOut");
    def0->SetUpstreamStageId(0);
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "Agg",
        .source = std::make_shared<RowVectorSource>(rows),
        .operators = {},
        .sink = std::make_shared<OocGroupAggSink>(
            agg_s, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{AggregateExpressionExp(
                AggregationType::kSum, ColumnValueExp("v"))},
            agg_s, "GroupAgg"),
        .output_binding = def0,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "Win",
        .source = def0,
        .operators = {},
        .sink = std::make_shared<OocWindowSink>(agg_s, aw_out, aw_exprs, false,
                                                true),
        .output_binding = nullptr,
    });
    std::optional<SpillGuard> guard;
    if (constrained) guard.emplace(size_t{64} << 10, true);
    PipelineExecutor exec(context_.get(), std::move(g));
    std::vector<Row> out = drain_exec(&exec);
    EXPECT_SUCCESS(exec.GetStatus());
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return sort_rows(std::move(out));
  };

  const auto aw_ref = run_agg_win(agg_rows, false, 1, nullptr);
  std::string aw_ex1;
  std::string aw_ex4;
  const auto aw_ch1 = run_agg_win(agg_rows, true, 1, &aw_ex1);
  const auto aw_ch4 = run_agg_win(agg_rows, true, 4, &aw_ex4);
  EXPECT_EQ(aw_ch1, aw_ref);
  EXPECT_EQ(aw_ch4, aw_ref);
  EXPECT_NE(aw_ex1.find("PartitionWiseChain("), std::string::npos) << aw_ex1;
  EXPECT_NE(aw_ex1.find("partition_chains=1/"), std::string::npos) << aw_ex1;
  EXPECT_NE(aw_ex4.find("PartitionWiseChain("), std::string::npos) << aw_ex4;
  EXPECT_EQ(run_agg_win({}, true, 1, nullptr).size(), 0U);

  // E2E HashJoin(und:ci VARCHAR) -> Window(PARTITION BY und:ci VARCHAR).
  const Schema lcs("lc", {make_vc_col("lk", Collation::kCaseInsensitive),
                          Column("lv", ValueType::kInt64)});
  const Schema rcs("rc", {make_vc_col("rk", Collation::kCaseInsensitive),
                          Column("rv", ValueType::kInt64)});
  const Schema jcs = lcs + rcs;
  const Schema jcw_out = jcs + Schema("", {Column("rk_tie", ValueType::kInt64),
                                           Column("sv", ValueType::kInt64)});
  const std::vector<NamedExpression> jcw_exprs{
      {"rk_tie", WindowFunctionCallExp(
                     "RANK", {}, {ColumnValueExp(ColumnName("lc", "lk"))},
                     {WindowOrderTerm{ColumnValueExp(ColumnName("lc", "lv")),
                                      true, std::nullopt}})},
      {"sv",
       WindowFunctionCallExp("SUM", {ColumnValueExp(ColumnName("rc", "rv"))},
                             {ColumnValueExp(ColumnName("lc", "lk"))}, {})}};
  std::vector<Row> ci_left;
  std::vector<Row> ci_right;
  const std::vector<std::string> tokens{"Alpha", "alpha", "ALPHA",
                                        "Beta",  "beta",  "Gamma"};
  for (int64_t i = 0; i < 120; ++i) {
    const Value key =
        (i % 12 == 0)
            ? Value()
            : Value(std::string(tokens[static_cast<size_t>(i) % tokens.size()]))
                  .WithCollation(
                      static_cast<uint8_t>(Collation::kCaseInsensitive));
    ci_left.emplace_back(std::vector<Value>{key, Value(i % 4)});
  }
  for (int64_t i = 0; i < 12; ++i) {
    const Value key =
        (i % 6 == 0)
            ? Value()
            : Value(std::string(tokens[static_cast<size_t>(i) % tokens.size()]))
                  .WithCollation(
                      static_cast<uint8_t>(Collation::kCaseInsensitive));
    ci_right.emplace_back(std::vector<Value>{key, Value(i + 1)});
  }
  auto run_ci_join_win = [&](bool constrained, std::string* explain_out) {
    OocHashJoinSpec jspec;
    jspec.kind = JoinKind::kInner;
    jspec.left_cols = {0};
    jspec.right_cols = {0};
    jspec.left_schema = lcs;
    jspec.right_schema = rcs;
    auto jc = std::make_shared<OocHashJoinContext>(jspec);
    PipelineGraph g;
    g.output_schema = jcw_out;
    g.requested_dop = 2;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "BuildCi",
        .source = std::make_shared<RowVectorSource>(ci_right),
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(jc, "BuildCi"),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "ProbeWinCi",
        .source = std::make_shared<OocAdaptiveHashProbeSource>(
            jc, std::make_shared<RowVectorSource>(ci_left),
            std::vector<std::shared_ptr<PipelineOperator>>{}),
        .operators = {},
        .sink = std::make_shared<OocWindowSink>(jcs, jcw_out, jcw_exprs, false,
                                                true),
        .output_binding = nullptr,
    });
    std::optional<SpillGuard> guard;
    if (constrained) guard.emplace(size_t{64} << 10, true);
    PipelineExecutor exec(context_.get(), std::move(g));
    std::vector<Row> out = drain_exec(&exec);
    EXPECT_SUCCESS(exec.GetStatus());
    if (explain_out != nullptr) *explain_out = exec.ExplainPipeline();
    return sort_rows(std::move(out));
  };
  const auto ci_ref = run_ci_join_win(false, nullptr);
  std::string ci_ex;
  const auto ci_ch = run_ci_join_win(true, &ci_ex);
  EXPECT_EQ(ci_ch, ci_ref);
  EXPECT_FALSE(ci_ch.empty());
  EXPECT_NE(ci_ex.find("JoinPartitionChain("), std::string::npos) << ci_ex;
  EXPECT_NE(ci_ex.find("partition_chains=1/"), std::string::npos) << ci_ex;
}

struct WindowWorkersRun {
  std::vector<Row> rows;
  bool parallel_consume{false};
  bool spilled{false};
  size_t used_after{0};
  size_t consumers_after{0};
  uint64_t tuple_partitions{0};
  uint64_t row_fallbacks{0};
  bool parallel_pull{false};
};

// Feeds 256-row chunks round-robin to `workers` concurrent consume workers
// (one when `workers == 1`) and returns the output sorted by column 0.
StatusOr<WindowWorkersRun> RunWindowSinkWorkers(
    TransactionContext& txn, const Schema& input_schema,
    const Schema& output_schema, const std::vector<NamedExpression>& outputs,
    const std::vector<Row>& rows, size_t workers, size_t plan_budget_bytes,
    bool spill_worker0 = false, bool auto_grow = false,
    bool parallel_pull = false) {
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                   coord.AcquireGrant(size_t{64} << 20));
  OocQueryMetrics metrics;
  PipelineContext ctx(&txn, std::move(grant), workers);
  OocQueryScope scope(&metrics, &ctx.grant);
  ctx.permitted_dop = workers;
  ctx.grant.EnableAutoGrow(auto_grow);
  WindowWorkersRun run;
  {
    OocWindowSink sink(input_schema, output_schema, outputs,
                       /*preserve_input_order=*/false,
                       /*spill_capable_plan=*/true, plan_budget_bytes);
    run.parallel_consume = sink.SupportsParallelConsume();
    RETURN_IF_FAIL(sink.Init(&ctx, workers));
    constexpr size_t kChunk = 256;
    const size_t chunks = (rows.size() + kChunk - 1) / kChunk;
    std::vector<Status> statuses(workers, Status::kSuccess);
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      for (size_t c = w; c < chunks; c += workers) {
        const size_t off = c * kChunk;
        const size_t cnt = std::min(kChunk, rows.size() - off);
        DataChunk chunk(input_schema, cnt);
        for (size_t i = 0; i < cnt; ++i) chunk.Append(rows[off + i]);
        arena.Reset();
        TileView tile;
        Status st = TileViewFromDataChunk(chunk, arena, &tile);
        if (st.ok()) st = sink.ConsumeTile(&ctx, w, tile);
        if (st.ok() && spill_worker0 && w == 0 && c == 0) {
          st = sink.OnSpillRequested(&ctx, 0);
        }
        if (!st.ok()) {
          statuses[w] = st;
          return;
        }
      }
    }));
    for (const Status& st : statuses) RETURN_IF_FAIL(st);
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    run.spilled = sink.Spilled();
    if (parallel_pull && workers > 1 && src->SupportsParallelPull()) {
      run.parallel_pull = true;
      RETURN_IF_FAIL(src->OpenParallel(&ctx, workers));
      std::vector<std::vector<Row>> lanes(workers);
      std::vector<Status> pull_statuses(workers, Status::kSuccess);
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        TileView batch;
        while (true) {
          batch.Reset();
          arena.Reset();
          StatusOr<bool> got =
              src->NextTileParallel(&ctx, w, arena, &batch, 512);
          if (!got.HasValue()) {
            pull_statuses[w] = got.GetStatus();
            return;
          }
          if (!got.Value()) return;
          for (uint32_t r = 0; r < batch.Size(); ++r) {
            lanes[w].push_back(batch.RowAt(r));
          }
        }
      }));
      for (const Status& st : pull_statuses) RETURN_IF_FAIL(st);
      for (auto& lane : lanes) {
        run.rows.insert(run.rows.end(), lane.begin(), lane.end());
      }
    } else {
      RETURN_IF_FAIL(src->Open(&ctx));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView batch;
      while (true) {
        batch.Reset();
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &batch, 512));
        if (!got) break;
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          run.rows.push_back(batch.RowAt(r));
        }
      }
    }
    run.tuple_partitions = sink.TuplePartitionCount();
    run.row_fallbacks = sink.RowFallbackCount();
  }
  run.used_after = ctx.grant.UsedBytes();
  run.consumers_after = ctx.grant.ActiveConsumerCount();
  std::sort(run.rows.begin(), run.rows.end(), [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  return run;
}

std::shared_ptr<WindowFunctionCallExpression> MakePartitionWindow(
    const std::string& fn, const std::string& arg, const std::string& part,
    bool ordered, std::optional<WindowFrameUnit> frame) {
  auto w = std::make_shared<WindowFunctionCallExpression>();
  w->function = fn;
  if (!arg.empty()) w->args = {ColumnValueExp(arg)};
  w->partition_by = {ColumnValueExp(part)};
  if (ordered) {
    w->order_by = {WindowOrderTerm{.expression = ColumnValueExp("ts")}};
  }
  if (frame.has_value()) {
    w->has_frame = true;
    w->frame_unit = *frame;
    w->frame_start.type = WindowFrameBoundType::kUnboundedPreceding;
    w->frame_end.type = WindowFrameBoundType::kCurrentRow;
  }
  return w;
}

// `ts` is unique (and NULL once) per partition, so even ROWS frames and
// ROW_NUMBER have one answer whatever order the workers deliver rows in.
class ParallelPartitionWindowTest : public WindowCoEvalTest {
 protected:
  void SetUp() override {
    WindowCoEvalTest::SetUp();
    input_schema_ = Schema(
        "pw",
        {Column("id", ValueType::kInt64), Column("g", ValueType::kInt64),
         Column("s", ValueType::kVarChar), Column("ts", ValueType::kInt64),
         Column("v", ValueType::kInt64), Column("d", ValueType::kDouble)});
    outputs_ = {
        {"sum_v",
         MakePartitionWindow("SUM", "v", "g", true, WindowFrameUnit::kRows)},
        {"max_d", MakePartitionWindow("MAX", "d", "g", true, std::nullopt)},
        {"avg_d", MakePartitionWindow("AVG", "d", "s", false, std::nullopt)},
        {"cnt",
         MakePartitionWindow("COUNT", "", "s", true, WindowFrameUnit::kRange)},
        {"rn", MakePartitionWindow("ROW_NUMBER", "", "g", true, std::nullopt)},
        {"cnt_v", MakePartitionWindow("COUNT", "v", "g", false, std::nullopt)},
    };
    output_schema_ = input_schema_;
    for (const NamedExpression& out : outputs_) {
      const bool dbl = out.name == "max_d" || out.name == "avg_d";
      output_schema_ = output_schema_ +
                       Schema("", {Column(out.name, dbl ? ValueType::kDouble
                                                        : ValueType::kInt64)});
    }
  }

  static std::vector<Row> MakeRows(size_t n) {
    std::vector<Row> rows;
    rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const auto id = static_cast<int64_t>(i);
      const Value g = i % 37 == 5 ? Value() : Value(id % 37);
      const Value s =
          i % 11 == 0
              ? Value()
              : Value("partition-key-longer-than-12-" + std::to_string(i % 7));
      const Value ts = i / 37 == 3 ? Value() : Value(id);
      const Value v = i % 13 == 0 ? Value() : Value((id * 7) % 101 - 50);
      const Value d =
          i % 17 == 0 ? Value() : Value(static_cast<double>(i % 29) * 0.25);
      rows.emplace_back(Row({Value(id), g, s, ts, v, d}));
    }
    return rows;
  }

  Schema input_schema_;
  Schema output_schema_;
  std::vector<NamedExpression> outputs_;
};

TEST_F(ParallelPartitionWindowTest, ParallelConsumeMatchesSerialAndReference) {
  const std::vector<Row> rows = MakeRows(6000);
  std::vector<const WindowFunctionCallExpression*> calls;
  for (const NamedExpression& out : outputs_) {
    calls.push_back(&out.expression->AsWindowFunctionCallExpression());
  }
  std::vector<std::vector<Value>> ref_cols;
  std::vector<Row> ref_rows = rows;
  ASSERT_SUCCESS(relational_detail::ComputeWindowColumns(
      *context_, calls, ref_rows, input_schema_, nullptr, {}, &ref_cols, true));

  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, serial,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           rows, 1, size_t{64} << 20));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, parallel,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           rows, 4, size_t{64} << 20));

  EXPECT_TRUE(parallel.parallel_consume);
  EXPECT_FALSE(parallel.spilled);
  ASSERT_EQ(parallel.rows.size(), rows.size());
  EXPECT_EQ(parallel.rows, serial.rows);
  for (size_t r = 0; r < rows.size(); ++r) {
    for (size_t c = 0; c < outputs_.size(); ++c) {
      ExpectValueBitExact(parallel.rows[r][input_schema_.ColumnCount() + c],
                          ref_cols[c][r],
                          "r=" + std::to_string(r) + " c=" + std::to_string(c));
    }
  }
  EXPECT_EQ(parallel.used_after, 0U);
  EXPECT_EQ(parallel.consumers_after, 0U);
}

TEST_F(ParallelPartitionWindowTest, WorkerLeavingTuplePathKeepsParity) {
  const std::vector<Row> rows = MakeRows(6000);
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, serial,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           rows, 1, size_t{64} << 20));

  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, spilled,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           rows, 4, size_t{64} << 20, /*spill_worker0=*/true));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, tight,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           rows, 4, size_t{32} << 10));

  EXPECT_TRUE(spilled.parallel_consume);
  EXPECT_TRUE(spilled.spilled);
  EXPECT_EQ(spilled.rows, serial.rows);
  EXPECT_EQ(tight.rows, serial.rows);
  EXPECT_EQ(spilled.used_after, 0U);
  EXPECT_EQ(tight.used_after, 0U);
  EXPECT_EQ(tight.consumers_after, 0U);
}

TEST_F(ParallelPartitionWindowTest, EmptyParallelInputReleasesGrant) {
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, run,
      RunWindowSinkWorkers(*context_, input_schema_, output_schema_, outputs_,
                           {}, 4, size_t{64} << 20));

  EXPECT_TRUE(run.parallel_consume);
  EXPECT_TRUE(run.rows.empty());
  EXPECT_EQ(run.used_after, 0U);
  EXPECT_EQ(run.consumers_after, 0U);
}

TEST_F(ParallelPartitionWindowTest,
       ConsumeParallelTileRollsBackCountersOnAppendOom) {
  const std::vector<Row> rows = MakeRows(64);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{64} << 20));
  OocQueryMetrics metrics;
  PipelineContext ctx(context_.get(), std::move(grant), /*worker_count=*/2);
  OocQueryScope scope(&metrics, &ctx.grant);
  ctx.permitted_dop = 2;
  OocWindowSink sink(input_schema_, output_schema_, outputs_,
                     /*preserve_input_order=*/false,
                     /*spill_capable_plan=*/true, size_t{64} << 20);
  ASSERT_TRUE(sink.SupportsParallelConsume());
  ASSERT_SUCCESS(sink.Init(&ctx, 2));
  DataChunk chunk(input_schema_, rows.size());
  for (const Row& r : rows) {
    chunk.Append(r);
  }
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, &tile));
  const ScopeExit clear_hook(
      [] { ooc::TupleDataCollection::SetBeforeAppendTileHookForTest({}); });

  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
  const size_t after_w0 = sink.ParallelBufferedBytesForTest();
  ASSERT_GT(after_w0, 0U);

  ooc::TupleDataCollection::SetBeforeAppendTileHookForTest(
      [] { throw std::bad_alloc(); });
  const Status w1_st = sink.ConsumeTile(&ctx, 1, tile);
  const size_t after_w1_fail = sink.ParallelBufferedBytesForTest();

  const Status w0_st = sink.ConsumeTile(&ctx, 0, tile);
  const size_t after_w0_fail = sink.ParallelBufferedBytesForTest();
  ooc::TupleDataCollection::SetBeforeAppendTileHookForTest(
      [] { throw std::length_error("oversized"); });
  const Status w1_len_st = sink.ConsumeTile(&ctx, 1, tile);
  ooc::TupleDataCollection::SetBeforeAppendTileHookForTest({});

  EXPECT_EQ(w1_st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(after_w1_fail, after_w0);
  EXPECT_EQ(w0_st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(after_w0_fail, 0U);
  EXPECT_EQ(w1_len_st.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(sink.ParallelBufferedBytesForTest(), 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST_F(ParallelPartitionWindowTest, OrderDependentOrImpureWindowsStaySerial) {
  auto make_sink = [&](const std::shared_ptr<WindowFunctionCallExpression>& w,
                       bool preserve_order, bool partition_ordered) {
    return std::make_unique<OocWindowSink>(
        input_schema_,
        input_schema_ + Schema("", {Column("o", ValueType::kInt64)}),
        std::vector<NamedExpression>{{"o", w}}, preserve_order,
        /*spill_capable_plan=*/true, size_t{64} << 20, partition_ordered);
  };
  auto unpartitioned =
      MakePartitionWindow("COUNT", "", "g", true, std::nullopt);
  unpartitioned->partition_by.clear();
  auto volatile_key = MakePartitionWindow("COUNT", "", "g", true, std::nullopt);
  volatile_key->partition_by = {FunctionCallExp("RAND", {})};
  auto subquery_key = MakePartitionWindow("COUNT", "", "g", true, std::nullopt);
  auto subquery = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{{"", ConstantValueExp(Value(1))}},
      std::vector<std::string>{"pw"}, nullptr);
  subquery_key->order_by = {
      WindowOrderTerm{.expression = std::make_shared<QueryExpression>(
                          subquery, nullptr, true, false)}};
  const auto plain = MakePartitionWindow("COUNT", "", "g", true, std::nullopt);

  EXPECT_TRUE(make_sink(plain, false, false)->SupportsParallelConsume());
  EXPECT_FALSE(make_sink(plain, true, false)->SupportsParallelConsume());
  EXPECT_TRUE(make_sink(plain, false, true)->SupportsParallelConsume());
  EXPECT_FALSE(make_sink(plain, true, true)->SupportsParallelConsume());
  EXPECT_TRUE(
      make_sink(unpartitioned, false, false)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(volatile_key, false, false)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(subquery_key, false, false)->SupportsParallelConsume());
}

// Every output shares PARTITION BY s (text longer than 12 bytes, one NULL
// partition), so a tight budget spills tuples into hash partitions of s.
class WindowPartitionSpillTest : public WindowCoEvalTest {
 protected:
  void SetUp() override {
    WindowCoEvalTest::SetUp();
    input_schema_ = Schema(
        "ps",
        {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar),
         Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64),
         Column("d", ValueType::kDouble)});
    partitioned_ = {
        {"sum_v",
         MakePartitionWindow("SUM", "v", "s", true, WindowFrameUnit::kRows)},
        {"max_d", MakePartitionWindow("MAX", "d", "s", true, std::nullopt)},
        {"avg_d", MakePartitionWindow("AVG", "d", "s", false, std::nullopt)},
        {"cnt",
         MakePartitionWindow("COUNT", "", "s", true, WindowFrameUnit::kRange)},
        {"rn", MakePartitionWindow("ROW_NUMBER", "", "s", true, std::nullopt)},
        {"cnt_v", MakePartitionWindow("COUNT", "v", "s", false, std::nullopt)},
    };
  }

  Schema OutputSchema(const std::vector<NamedExpression>& outputs) const {
    Schema out = input_schema_;
    for (const NamedExpression& o : outputs) {
      const bool dbl = o.name == "max_d" || o.name == "avg_d";
      out = out + Schema("", {Column(o.name, dbl ? ValueType::kDouble
                                                 : ValueType::kInt64)});
    }
    return out;
  }

  // `keys` partitions (the last one NULL); `ts` is unique except one NULL per
  // partition.
  static std::vector<Row> MakeRows(size_t n, size_t keys) {
    std::vector<Row> rows;
    rows.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const auto id = static_cast<int64_t>(i);
      const size_t key = i % keys;
      const Value s =
          key == keys - 1
              ? Value()
              : Value("partition-key-longer-than-12-" + std::to_string(key));
      const Value ts = i / keys == 5 ? Value() : Value(id);
      const Value v = i % 13 == 0 ? Value() : Value((id * 7) % 101 - 50);
      const Value d =
          i % 17 == 0 ? Value() : Value(static_cast<double>(i % 29) * 0.25);
      rows.emplace_back(Row({Value(id), s, ts, v, d}));
    }
    return rows;
  }

  StatusOr<WindowWorkersRun> Run(const std::vector<NamedExpression>& outputs,
                                 const std::vector<Row>& rows, size_t workers,
                                 size_t plan_budget, bool auto_grow = false,
                                 bool parallel_pull = false) {
    return RunWindowSinkWorkers(*context_, input_schema_, OutputSchema(outputs),
                                outputs, rows, workers, plan_budget,
                                /*spill_worker0=*/false, auto_grow,
                                parallel_pull);
  }

  Schema input_schema_;
  std::vector<NamedExpression> partitioned_;
};

TEST_F(WindowPartitionSpillTest, TightBudgetSpillsTupleHashPartitions) {
  const std::vector<Row> rows = MakeRows(30000, 200);
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, reference,
                        Run(partitioned_, rows, 1, size_t{64} << 20));

  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, serial,
                        Run(partitioned_, rows, 1, size_t{512} << 10));
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, parallel,
                        Run(partitioned_, rows, 4, size_t{512} << 10));
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, finalize_tight,
                        Run(partitioned_, rows, 1, size_t{4} << 20));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, parallel_pull,
      Run(partitioned_, rows, 4, size_t{512} << 10, /*auto_grow=*/false,
          /*parallel_pull=*/true));

  EXPECT_FALSE(reference.spilled);
  EXPECT_EQ(reference.tuple_partitions, 0U);
  EXPECT_TRUE(parallel_pull.parallel_pull);
  for (const WindowWorkersRun* run :
       {&serial, &parallel, &finalize_tight, &parallel_pull}) {
    EXPECT_TRUE(run->spilled);
    EXPECT_GT(run->tuple_partitions, 0U);
    EXPECT_EQ(run->row_fallbacks, 0U);
    EXPECT_EQ(run->rows, reference.rows);
    EXPECT_EQ(run->used_after, 0U);
    EXPECT_EQ(run->consumers_after, 0U);
  }
}

TEST_F(WindowPartitionSpillTest, HotKeyPartitionFallsBackToRows) {
  const std::vector<Row> rows = MakeRows(20000, 1);
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, reference,
                        Run(partitioned_, rows, 1, size_t{64} << 20));

  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, serial,
                        Run(partitioned_, rows, 1, size_t{512} << 10));
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, parallel,
                        Run(partitioned_, rows, 4, size_t{512} << 10));

  for (const WindowWorkersRun* run : {&serial, &parallel}) {
    EXPECT_TRUE(run->spilled);
    EXPECT_GE(run->row_fallbacks, 1U);
    EXPECT_EQ(run->rows, reference.rows);
    EXPECT_EQ(run->used_after, 0U);
    EXPECT_EQ(run->consumers_after, 0U);
  }
}

TEST_F(WindowPartitionSpillTest, UnpartitionedWindowKeepsRowSpill) {
  auto sum = MakePartitionWindow("SUM", "v", "s", true, WindowFrameUnit::kRows);
  auto cnt = MakePartitionWindow("COUNT", "", "s", true, std::nullopt);
  sum->partition_by.clear();
  cnt->partition_by.clear();
  const std::vector<NamedExpression> outputs{{"sum_v", sum}, {"cnt", cnt}};
  const std::vector<Row> rows = MakeRows(20000, 20000);
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, reference,
                        Run(outputs, rows, 1, size_t{64} << 20));

  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, tight,
                        Run(outputs, rows, 1, size_t{512} << 10));

  EXPECT_TRUE(tight.spilled);
  EXPECT_EQ(tight.tuple_partitions, 0U);
  EXPECT_GE(tight.row_fallbacks, 1U);
  EXPECT_EQ(tight.rows, reference.rows);
  EXPECT_EQ(tight.used_after, 0U);
}

TEST_F(WindowPartitionSpillTest, GrowableGrantLiftsPlanBudgetCap) {
  const std::vector<Row> rows = MakeRows(30000, 200);
  ASSIGN_OR_ASSERT_FAIL(WindowWorkersRun, reference,
                        Run(partitioned_, rows, 1, size_t{64} << 20));

  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, serial,
      Run(partitioned_, rows, 1, size_t{64} << 10, /*auto_grow=*/true));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, parallel,
      Run(partitioned_, rows, 4, size_t{64} << 10, /*auto_grow=*/true));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, fixed,
      Run(partitioned_, rows, 1, size_t{64} << 10, /*auto_grow=*/false));

  for (const WindowWorkersRun* run : {&serial, &parallel}) {
    EXPECT_FALSE(run->spilled);
    EXPECT_EQ(run->tuple_partitions, 0U);
    EXPECT_EQ(run->row_fallbacks, 0U);
    EXPECT_EQ(run->rows, reference.rows);
  }
  EXPECT_TRUE(fixed.spilled);
  EXPECT_EQ(fixed.rows, reference.rows);
}

TEST_F(WindowPartitionSpillTest, NonPureOrRuntimePartitionPullStaysSerial) {
  const std::vector<Row> rows = MakeRows(4000, 16);
  auto finalize_source = [&](const std::vector<NamedExpression>& outputs,
                             relational_detail::ExecutionRuntime* rt,
                             bool* spilled, bool* parallel_pull,
                             size_t* used_after,
                             size_t* consumers_after) -> Status {
    auto* prev_rt = context_->execution_runtime();
    context_->set_execution_runtime(rt);
    struct RuntimeGuard {
      TransactionContext* txn;
      relational_detail::ExecutionRuntime* prev;
      ~RuntimeGuard() { txn->set_execution_runtime(prev); }
    } rt_guard{context_.get(), prev_rt};

    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     coord.AcquireGrant(size_t{64} << 20));
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant), 1);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = 1;
    {
      OocWindowSink sink(input_schema_, OutputSchema(outputs), outputs,
                         /*preserve_input_order=*/false,
                         /*spill_capable_plan=*/true, size_t{64} << 10);
      RETURN_IF_FAIL(sink.Init(&ctx, 1));
      constexpr size_t kChunk = 256;
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      for (size_t off = 0; off < rows.size(); off += kChunk) {
        const size_t cnt = std::min(kChunk, rows.size() - off);
        DataChunk chunk(input_schema_, cnt);
        for (size_t i = 0; i < cnt; ++i) chunk.Append(rows[off + i]);
        arena.Reset();
        TileView tile;
        RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
        RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, tile));
      }
      RETURN_IF_FAIL(sink.Combine(&ctx));
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                       sink.Finalize(&ctx));
      *spilled = sink.Spilled();
      *parallel_pull = src->SupportsParallelPull();
    }
    *used_after = ctx.grant.UsedBytes();
    *consumers_after = ctx.grant.ActiveConsumerCount();
    return Status::kSuccess;
  };
  const auto plain = MakePartitionWindow("COUNT", "v", "s", true, std::nullopt);
  auto impure_inner_order =
      MakePartitionWindow("COUNT", "v", "s", true, std::nullopt);
  impure_inner_order->inner_order_by = {
      WindowOrderTerm{.expression = FunctionCallExp("RAND", {})}};
  auto impure_frame_start =
      MakePartitionWindow("SUM", "v", "s", true, WindowFrameUnit::kRows);
  impure_frame_start->frame_start = {
      .type = WindowFrameBoundType::kOffsetPreceding,
      .offset = FunctionCallExp("RAND", {})};
  impure_frame_start->frame_end = {.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
  auto impure_frame_end =
      MakePartitionWindow("SUM", "v", "s", true, WindowFrameUnit::kRows);
  impure_frame_end->frame_start = {.type = WindowFrameBoundType::kCurrentRow,
                                   .offset = nullptr};
  impure_frame_end->frame_end = {.type = WindowFrameBoundType::kOffsetFollowing,
                                 .offset = FunctionCallExp("RAND", {})};
  relational_detail::ExecutionRuntime runtime;

  const struct {
    const char* name;
    std::shared_ptr<WindowFunctionCallExpression> expr;
    relational_detail::ExecutionRuntime* rt;
    bool expect_parallel_pull;
  } cases[] = {
      {"plain_no_runtime", plain, nullptr, true},
      {"plain_with_runtime", plain, &runtime, false},
      {"impure_inner_order", impure_inner_order, nullptr, false},
      {"impure_frame_start", impure_frame_start, nullptr, false},
      {"impure_frame_end", impure_frame_end, nullptr, false},
  };
  for (const auto& tc : cases) {
    bool spilled = false;
    bool parallel_pull = false;
    size_t used_after = 0;
    size_t consumers_after = 0;
    ASSERT_SUCCESS(finalize_source({{"o", tc.expr}}, tc.rt, &spilled,
                                   &parallel_pull, &used_after,
                                   &consumers_after))
        << tc.name;
    EXPECT_TRUE(spilled) << tc.name;
    EXPECT_EQ(parallel_pull, tc.expect_parallel_pull) << tc.name;
    EXPECT_EQ(used_after, 0U) << tc.name;
    EXPECT_EQ(consumers_after, 0U) << tc.name;
  }
}

TEST_F(WindowPartitionSpillTest,
       NonRepresentableTileAfterPartitionSpillFallsBackToRows) {
  const Schema tag_input =
      input_schema_ + Schema("", {Column("tag", ValueType::kVarChar)});
  Schema tag_output = tag_input;
  for (const NamedExpression& o : partitioned_) {
    const bool dbl = o.name == "max_d" || o.name == "avg_d";
    tag_output =
        tag_output + Schema("", {Column(o.name, dbl ? ValueType::kDouble
                                                    : ValueType::kInt64)});
  }
  constexpr size_t kChunk = 256;
  constexpr size_t kChunks = 32;
  std::vector<Row> rows = MakeRows(kChunk * kChunks, 64);
  for (size_t i = 0; i < rows.size(); ++i) {
    std::vector<Value> vals;
    vals.reserve(tag_input.ColumnCount());
    for (size_t c = 0; c < input_schema_.ColumnCount(); ++c) {
      vals.push_back(rows[i][c]);
    }
    const size_t chunk = i / kChunk;
    const bool mixed_row = chunk >= kChunks - 4 && (i % kChunk == 0);
    vals.push_back(mixed_row
                       ? Value("tag-ci").WithCollation(
                             static_cast<uint8_t>(Collation::kCaseInsensitive))
                       : Value("tag-plain"));
    rows[i] = Row(std::move(vals));
  }

  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, reference,
      RunWindowSinkWorkers(*context_, tag_input, tag_output, partitioned_, rows,
                           1, size_t{64} << 20));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, serial,
      RunWindowSinkWorkers(*context_, tag_input, tag_output, partitioned_, rows,
                           1, size_t{128} << 10));
  ASSIGN_OR_ASSERT_FAIL(
      WindowWorkersRun, parallel,
      RunWindowSinkWorkers(*context_, tag_input, tag_output, partitioned_, rows,
                           4, size_t{128} << 10));

  EXPECT_FALSE(reference.spilled);
  EXPECT_EQ(reference.tuple_partitions, 0U);
  for (const WindowWorkersRun* run : {&serial, &parallel}) {
    EXPECT_TRUE(run->spilled);
    EXPECT_EQ(run->tuple_partitions, 0U);
    EXPECT_GE(run->row_fallbacks, 1U);
    EXPECT_EQ(run->rows, reference.rows);
    EXPECT_EQ(run->used_after, 0U);
    EXPECT_EQ(run->consumers_after, 0U);
  }
}

TEST_F(ParallelPartitionWindowTest,
       UnpartitionedWindowParallelConsumeMatchesSerialAndSpill) {
  auto make_global = [](const std::string& fn, const std::string& arg,
                        bool ordered, bool ascending = true,
                        bool nulls_first = false) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = fn;
    if (!arg.empty()) w->args = {ColumnValueExp(arg)};
    if (ordered) {
      w->order_by = {WindowOrderTerm{.expression = ColumnValueExp("g"),
                                     .ascending = ascending,
                                     .nulls_first = nulls_first}};
    }
    return w;
  };
  const std::vector<NamedExpression> global_outputs{
      {"rk", make_global("RANK", "", true, true, true)},
      {"dr", make_global("DENSE_RANK", "", true, false, false)},
      {"sum_all", make_global("SUM", "v", false)},
      {"sum_run", make_global("SUM", "v", true, true, true)},
      {"part_sum", MakePartitionWindow("SUM", "v", "g", false, std::nullopt)},
  };
  const Schema global_out =
      input_schema_ + Schema("", {Column("rk", ValueType::kInt64),
                                  Column("dr", ValueType::kInt64),
                                  Column("sum_all", ValueType::kInt64),
                                  Column("sum_run", ValueType::kInt64),
                                  Column("part_sum", ValueType::kInt64)});

  for (const size_t row_count : {size_t{0}, size_t{1}, size_t{1500}}) {
    const std::vector<Row> rows = MakeRows(row_count);
    for (const size_t budget : {size_t{64} << 20, size_t{64} << 10}) {
      ASSIGN_OR_ASSERT_FAIL(
          WindowWorkersRun, serial,
          RunWindowSinkWorkers(*context_, input_schema_, global_out,
                               global_outputs, rows, 1, budget));
      ASSIGN_OR_ASSERT_FAIL(
          WindowWorkersRun, parallel,
          RunWindowSinkWorkers(*context_, input_schema_, global_out,
                               global_outputs, rows, 4, budget));

      EXPECT_TRUE(serial.parallel_consume);
      EXPECT_TRUE(parallel.parallel_consume);
      EXPECT_EQ(parallel.tuple_partitions, 0U);
      EXPECT_EQ(parallel.rows, serial.rows);
      EXPECT_EQ(serial.used_after, 0U);
      EXPECT_EQ(serial.consumers_after, 0U);
      EXPECT_EQ(parallel.used_after, 0U);
      EXPECT_EQ(parallel.consumers_after, 0U);
    }
  }
}

TEST_F(ParallelPartitionWindowTest,
       PartitionOrderedWindowParallelAndColumnarStreamParity) {
  const Schema schema(
      "po", {Column("id", ValueType::kInt64), Column("p", ValueType::kDouble),
             Column("ts", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema =
      schema + Schema("", {Column("sum_p", ValueType::kInt64),
                           Column("rk", ValueType::kInt64)});
  auto sum_p = MakePartitionWindow("SUM", "v", "p", false, std::nullopt);
  auto rk = MakePartitionWindow("RANK", "", "p", true, std::nullopt);
  rk->order_by[0].nulls_first = true;
  const std::vector<NamedExpression> outs{{"sum_p", sum_p}, {"rk", rk}};

  // Ordered partitions: NULL (tiny), -0.0 / +0.0 (folded into one large
  // partition spanning multiple tiles), NaN / NaN (tiny), 1.5 (large), 2.5
  // (tiny), with ORDER BY ties and NULLs.
  std::vector<Row> ordered_rows;
  int64_t next_id = 0;
  auto push_part = [&](Value key, size_t count) {
    for (size_t i = 0; i < count; ++i) {
      const Value ts =
          i % 11 == 0 ? Value() : Value(static_cast<int64_t>(i / 3));
      const Value v = Value(static_cast<int64_t>((i * 5) % 19) - 9);
      ordered_rows.emplace_back(Row({Value(next_id++), key, ts, v}));
    }
  };
  push_part(Value(), 3);
  push_part(Value(-0.0), 100);
  push_part(Value(0.0), 100);
  push_part(Value(std::numeric_limits<double>::quiet_NaN()), 4);
  push_part(Value(1.5), 140);
  push_part(Value(2.5), 5);

  auto run_ordered = [&](size_t workers, bool preserve_order, size_t budget,
                         bool trigger_spill, uint64_t* streamed_out,
                         bool* parallel_out) -> StatusOr<std::vector<Row>> {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     coord.AcquireGrant(size_t{64} << 20));
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant), workers);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = workers;
    std::vector<Row> out;
    {
      OocWindowSink sink(schema, out_schema, outs, preserve_order,
                         /*spill_capable_plan=*/true, budget,
                         /*input_partition_ordered=*/true);
      if (parallel_out != nullptr) {
        *parallel_out = sink.SupportsParallelConsume();
      }
      RETURN_IF_FAIL(sink.Init(&ctx, workers));
      constexpr size_t kChunk = 80;
      const size_t chunks = (ordered_rows.size() + kChunk - 1) / kChunk;
      if (workers > 1 && !preserve_order) {
        std::vector<Status> statuses(workers, Status::kSuccess);
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
          TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
          for (size_t c = w; c < chunks; c += workers) {
            const size_t off = c * kChunk;
            const size_t cnt = std::min(kChunk, ordered_rows.size() - off);
            DataChunk chunk(schema, cnt);
            for (size_t i = 0; i < cnt; ++i)
              chunk.Append(ordered_rows[off + i]);
            arena.Reset();
            TileView tile;
            Status st = TileViewFromDataChunk(chunk, arena, &tile);
            if (st.ok()) st = sink.ConsumeTile(&ctx, w, tile);
            if (st.ok() && trigger_spill && w == 0 && c == 0) {
              st = sink.OnSpillRequested(&ctx, 0);
            }
            if (!st.ok()) {
              statuses[w] = st;
              return;
            }
          }
        }));
        for (const Status& st : statuses) RETURN_IF_FAIL(st);
      } else {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        for (size_t c = 0; c < chunks; ++c) {
          const size_t off = c * kChunk;
          const size_t cnt = std::min(kChunk, ordered_rows.size() - off);
          DataChunk chunk(schema, cnt);
          for (size_t i = 0; i < cnt; ++i) chunk.Append(ordered_rows[off + i]);
          arena.Reset();
          TileView tile;
          RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
          RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, tile));
          if (trigger_spill && c == 1) {
            RETURN_IF_FAIL(sink.OnSpillRequested(&ctx));
          }
        }
      }
      RETURN_IF_FAIL(sink.Combine(&ctx));
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                       sink.Finalize(&ctx));
      RETURN_IF_FAIL(src->Open(&ctx));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView batch;
      while (true) {
        batch.Reset();
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &batch, 64));
        if (!got) break;
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          out.push_back(batch.RowAt(r));
        }
      }
      if (streamed_out != nullptr) {
        *streamed_out = sink.StreamedPartitionCount();
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
    return out;
  };

  auto extract_key_results = [](const std::vector<Row>& rows) {
    std::vector<std::array<int64_t, 3>> res;
    res.reserve(rows.size());
    for (const Row& r : rows) {
      res.push_back({r[0].AsInt64(), r[4].AsInt64(), r[5].AsInt64()});
    }
    std::sort(res.begin(), res.end());
    return res;
  };

  uint64_t streamed_preserve = 0;
  bool parallel_preserve = true;
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref_rows,
                        run_ordered(1, true, size_t{64} << 20, false,
                                    &streamed_preserve, &parallel_preserve));
  ASSERT_EQ(ref_rows.size(), ordered_rows.size());
  EXPECT_FALSE(parallel_preserve);
  EXPECT_EQ(streamed_preserve, 5U);
  for (size_t i = 0; i < ref_rows.size(); ++i) {
    EXPECT_EQ(ref_rows[i][0].AsInt64(), static_cast<int64_t>(i));
  }
  const auto expected = extract_key_results(ref_rows);

  uint64_t streamed_spill = 0;
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, preserve_spill,
      run_ordered(1, true, size_t{64} << 10, true, &streamed_spill, nullptr));
  EXPECT_EQ(streamed_spill, 5U);
  EXPECT_EQ(extract_key_results(preserve_spill), expected);

  uint64_t streamed_serial_unord = 0;
  bool parallel_unord = false;
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, serial_unord,
                        run_ordered(1, false, size_t{64} << 20, false,
                                    &streamed_serial_unord, &parallel_unord));
  EXPECT_TRUE(parallel_unord);
  EXPECT_EQ(streamed_serial_unord, 5U);
  EXPECT_EQ(extract_key_results(serial_unord), expected);

  for (const bool spill : {false, true}) {
    uint64_t streamed_par = 99;
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, par_rows,
        run_ordered(4, false, spill ? (size_t{64} << 10) : (size_t{64} << 20),
                    spill, &streamed_par, nullptr));
    EXPECT_EQ(streamed_par, 0U);
    EXPECT_EQ(extract_key_results(par_rows), expected);
  }
}

TEST_F(ParallelPartitionWindowTest, ParallelRankingTopKCombineAndFinalize) {
  auto make_rank_call = [](const std::string& fn, std::vector<Expression> parts,
                           std::vector<WindowOrderTerm> orders) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = fn;
    w->partition_by = std::move(parts);
    w->order_by = std::move(orders);
    return w;
  };
  auto run_topk = [&](const Schema& in_s, const Schema& out_s,
                      const std::vector<NamedExpression>& outs, size_t limit,
                      const std::vector<Row>& rows, size_t workers,
                      size_t budget, bool spill_after_combine,
                      bool spill_worker0) -> StatusOr<std::vector<Row>> {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     coord.AcquireGrant(size_t{64} << 20));
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant), workers);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = workers;
    std::vector<Row> out;
    {
      OocWindowSink sink(in_s, out_s, outs, /*preserve_input_order=*/false,
                         /*spill_capable_plan=*/true, budget);
      EXPECT_TRUE(sink.TryEnableRankingLimit(0, limit));
      EXPECT_TRUE(sink.SupportsParallelConsume());
      RETURN_IF_FAIL(sink.Init(&ctx, workers));
      constexpr size_t kChunk = 128;
      const size_t chunks = (rows.size() + kChunk - 1) / kChunk;
      std::vector<Status> statuses(workers, Status::kSuccess);
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        for (size_t c = w; c < chunks; c += workers) {
          const size_t off = c * kChunk;
          const size_t cnt = std::min(kChunk, rows.size() - off);
          DataChunk chunk(in_s, cnt);
          for (size_t i = 0; i < cnt; ++i) chunk.Append(rows[off + i]);
          arena.Reset();
          TileView tile;
          Status st = TileViewFromDataChunk(chunk, arena, &tile);
          if (st.ok()) st = sink.ConsumeTile(&ctx, w, tile);
          if (st.ok() && spill_worker0 && w == 0 && c == 0) {
            st = sink.OnSpillRequested(&ctx, 0);
          }
          if (!st.ok()) {
            statuses[w] = st;
            return;
          }
        }
      }));
      for (const Status& st : statuses) RETURN_IF_FAIL(st);
      RETURN_IF_FAIL(sink.Combine(&ctx));
      if (spill_after_combine) {
        RETURN_IF_FAIL(sink.OnSpillRequested(&ctx));
      }
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                       sink.Finalize(&ctx));
      RETURN_IF_FAIL(src->Open(&ctx));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView batch;
      while (true) {
        batch.Reset();
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &batch, 256));
        if (!got) break;
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          out.push_back(batch.RowAt(r));
        }
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
    return out;
  };
  auto kept_id_ranks = [](const std::vector<Row>& rows, size_t rk_col,
                          int64_t limit, size_t extra_col = SIZE_MAX) {
    std::vector<std::array<int64_t, 3>> res;
    for (const Row& r : rows) {
      const int64_t rk = r[rk_col].AsInt64();
      if (rk <= limit) {
        const int64_t extra =
            extra_col == SIZE_MAX ? 0 : r[extra_col].AsInt64();
        res.push_back({r[0].AsInt64(), rk, extra});
      }
    }
    std::sort(res.begin(), res.end());
    return res;
  };

  // 1. single_int with 260 partitions (NULL, negative, wide range), ties, NULL
  // order keys, K = 0 / 1 / 4, RANK and DENSE_RANK, tight budget & spill.
  {
    const Schema in_s(
        "ti", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
               Column("v", ValueType::kInt64)});
    const Schema out_s = in_s + Schema("", {Column("lim", ValueType::kInt64),
                                            Column("rk", ValueType::kInt64)});
    std::vector<Row> rows;
    int64_t id = 0;
    // Interleave partitions across chunks so every partition is split across
    // multiple consume workers and merged in parallel.
    for (int64_t k = 0; k < 12; ++k) {
      for (int64_t p = 0; p < 260; ++p) {
        const Value pv = p == 0     ? Value()
                         : p == 1   ? Value(int64_t{-100000})
                         : p == 259 ? Value(int64_t{999999999})
                                    : Value(p);
        const Value vv = k % 5 == 0 ? Value() : Value((k / 2) + (p % 3));
        rows.emplace_back(Row({Value(id++), pv, vv}));
      }
    }
    const std::vector<WindowOrderTerm> ord{
        WindowOrderTerm{.expression = ColumnValueExp("v"),
                        .ascending = false,
                        .nulls_first = true}};
    for (const std::string& fn :
         {std::string("RANK"), std::string("DENSE_RANK")}) {
      const std::vector<NamedExpression> outs{
          {"lim", make_rank_call(fn, {ColumnValueExp("p")}, ord)},
          {"rk", make_rank_call("RANK", {ColumnValueExp("p")}, ord)}};
      for (const size_t limit : {size_t{0}, size_t{1}, size_t{4}}) {
        ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                              run_topk(in_s, out_s, outs, limit, rows, 1,
                                       size_t{64} << 20, false, false));
        ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par,
                              run_topk(in_s, out_s, outs, limit, rows, 4,
                                       size_t{64} << 20, false, false));
        const auto exp = kept_id_ranks(ref, 3, static_cast<int64_t>(limit), 4);
        EXPECT_EQ(kept_id_ranks(par, 3, static_cast<int64_t>(limit), 4), exp);
        if (limit == 4 && fn == "RANK") {
          EXPECT_EQ(par.size(), ref.size());
          ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par_tight,
                                run_topk(in_s, out_s, outs, limit, rows, 4,
                                         size_t{48} << 10, false, false));
          EXPECT_EQ(kept_id_ranks(par_tight, 3, static_cast<int64_t>(limit), 4),
                    exp);
          ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par_post_spill,
                                run_topk(in_s, out_s, outs, limit, rows, 4,
                                         size_t{64} << 20, true, false));
          EXPECT_EQ(
              kept_id_ranks(par_post_spill, 3, static_cast<int64_t>(limit), 4),
              exp);
        }
      }
    }
    // Empty and single-row inputs.
    const std::vector<NamedExpression> outs{
        {"lim", make_rank_call("RANK", {ColumnValueExp("p")}, ord)},
        {"rk", make_rank_call("DENSE_RANK", {ColumnValueExp("p")}, ord)}};
    for (const size_t n : {size_t{0}, size_t{1}}) {
      std::vector<Row> sub(rows.begin(),
                           rows.begin() + static_cast<ptrdiff_t>(n));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                            run_topk(in_s, out_s, outs, 3, sub, 1,
                                     size_t{64} << 20, false, false));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par,
                            run_topk(in_s, out_s, outs, 3, sub, 4,
                                     size_t{64} << 20, false, false));
      EXPECT_EQ(kept_id_ranks(par, 3, 3, 4), kept_id_ranks(ref, 3, 3, 4));
    }
  }

  // 2. single_varchar with >12B strings & NULLs, plus DENSE_RANK ties.
  {
    const Schema in_s(
        "tv",
        {Column("id", ValueType::kInt64), Column("p", ValueType::kVarChar),
         Column("v", ValueType::kInt64), Column("pay", ValueType::kVarChar)});
    const Schema out_s = in_s + Schema("", {Column("dr", ValueType::kInt64)});
    std::vector<Row> rows;
    int64_t id = 0;
    for (int64_t k = 0; k < 10; ++k) {
      for (int64_t p = 0; p < 180; ++p) {
        const Value pv =
            p == 0 ? Value()
                   : Value("long-varchar-partition-key-" + std::to_string(p));
        rows.emplace_back(Row(
            {Value(id++), pv, Value(k / 2),
             Value("payload-value-exceeding-inline-" + std::to_string(k))}));
      }
    }
    const std::vector<NamedExpression> outs{
        {"dr",
         make_rank_call("DENSE_RANK", {ColumnValueExp("p")},
                        {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                         .ascending = true,
                                         .nulls_first = false}})}};
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                          run_topk(in_s, out_s, outs, 3, rows, 1,
                                   size_t{64} << 20, false, false));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par,
                          run_topk(in_s, out_s, outs, 3, rows, 4,
                                   size_t{64} << 20, false, false));
    EXPECT_EQ(par.size(), ref.size());
    EXPECT_EQ(kept_id_ranks(par, 4, 3), kept_id_ranks(ref, 4, 3));
  }

  // 3. generic_part_map (multi-column und:ci + double -0.0/NaN),
  // rank_only == false (COUNT(*)), and row mode (!use_columnar via unspecified
  // NUMERIC payload column) with parallel tile finalize and spill.
  {
    Column ci_col("pc", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema in_s("tg", {Column("id", ValueType::kInt64), ci_col,
                             Column("pd", ValueType::kDouble),
                             Column("v", ValueType::kInt64)});
    const Schema out_s = in_s + Schema("", {Column("rk", ValueType::kInt64),
                                            Column("cnt", ValueType::kInt64)});
    std::vector<Row> rows;
    int64_t id = 0;
    for (int64_t k = 0; k < 8; ++k) {
      for (int64_t p = 0; p < 160; ++p) {
        Value pc((k % 2 == 0 ? "Key_" : "key_") + std::to_string(p % 80));
        pc.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
        const Value pd = p < 80
                             ? Value(k % 2 == 0 ? -0.0 : 0.0)
                             : Value(std::numeric_limits<double>::quiet_NaN());
        rows.emplace_back(Row({Value(id++), std::move(pc), pd, Value(k / 2)}));
      }
    }
    const std::vector<Expression> parts{ColumnValueExp("pc"),
                                        ColumnValueExp("pd")};
    const std::vector<WindowOrderTerm> ords{
        WindowOrderTerm{.expression = ColumnValueExp("v"),
                        .ascending = true,
                        .nulls_first = false}};
    auto cnt_call = make_rank_call("COUNT", parts, ords);
    const std::vector<NamedExpression> outs{
        {"rk", make_rank_call("RANK", parts, ords)}, {"cnt", cnt_call}};
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                          run_topk(in_s, out_s, outs, 3, rows, 1,
                                   size_t{64} << 20, false, false));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, par,
                          run_topk(in_s, out_s, outs, 3, rows, 4,
                                   size_t{64} << 20, false, false));
    EXPECT_EQ(kept_id_ranks(par, 4, 3, 5), kept_id_ranks(ref, 4, 3, 5));

    // Row-mode (!use_columnar) rank-only parallel tile finalize with worker0
    // spill (unspecified NUMERIC forces ColumnStore::InitFromSchema == false).
    const Schema row_in_s =
        in_s + Schema("", {Column("raw_num", ValueType::kNumeric)});
    const Schema row_out_s =
        row_in_s + Schema("", {Column("rk", ValueType::kInt64)});
    std::vector<Row> row_mode_rows;
    row_mode_rows.reserve(rows.size());
    for (const Row& r : rows) {
      row_mode_rows.emplace_back(
          Row({r[0], r[1], r[2], r[3],
               Value::Numeric(Numeric128::FromInt64(r[3].AsInt64()))}));
    }
    const std::vector<NamedExpression> row_outs{
        {"rk", make_rank_call("RANK", parts, ords)}};
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r_ref,
        run_topk(row_in_s, row_out_s, row_outs, 3, row_mode_rows, 1,
                 size_t{64} << 20, false, false));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r_par,
        run_topk(row_in_s, row_out_s, row_outs, 3, row_mode_rows, 4,
                 size_t{64} << 20, false, false));
    EXPECT_EQ(kept_id_ranks(r_par, 5, 3), kept_id_ranks(r_ref, 5, 3));
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, r_spill,
        run_topk(row_in_s, row_out_s, row_outs, 3, row_mode_rows, 4,
                 size_t{64} << 20, false, true));
    EXPECT_EQ(kept_id_ranks(r_spill, 5, 3), kept_id_ranks(r_ref, 5, 3));
  }
}

TEST_F(ParallelPartitionWindowTest,
       OrderContractUsesPreserveInputOrderAcrossNonSpillCapablePlans) {
  auto make_sink = [&](const std::shared_ptr<WindowFunctionCallExpression>& w,
                       bool preserve_order, bool spill_capable,
                       bool partition_ordered,
                       size_t budget = size_t{64} << 20) {
    return std::make_unique<OocWindowSink>(
        input_schema_,
        input_schema_ + Schema("", {Column("o", ValueType::kInt64)}),
        std::vector<NamedExpression>{{"o", w}}, preserve_order, spill_capable,
        budget, partition_ordered);
  };
  const auto partitioned =
      MakePartitionWindow("ROW_NUMBER", "", "g", true, std::nullopt);
  auto unpartitioned =
      MakePartitionWindow("ROW_NUMBER", "", "g", true, std::nullopt);
  unpartitioned->partition_by.clear();

  EXPECT_TRUE(
      make_sink(partitioned, false, false, false)->SupportsParallelConsume());
  EXPECT_TRUE(
      make_sink(partitioned, false, false, true)->SupportsParallelConsume());
  EXPECT_TRUE(
      make_sink(unpartitioned, false, false, false)->SupportsParallelConsume());
  EXPECT_TRUE(
      make_sink(unpartitioned, false, false, true)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(partitioned, true, false, false)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(partitioned, true, false, true)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(unpartitioned, true, false, false)->SupportsParallelConsume());
  EXPECT_FALSE(
      make_sink(unpartitioned, true, false, true)->SupportsParallelConsume());

  std::vector<Row> rows = MakeRows(400);
  std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
    const int64_t ga = a[1].IsNull() ? -1 : a[1].AsInt64();
    const int64_t gb = b[1].IsNull() ? -1 : b[1].AsInt64();
    if (ga != gb) return ga < gb;
    return a[0].AsInt64() > b[0].AsInt64();
  });
  auto id_and_rn = [](const std::vector<Row>& rs) {
    std::vector<std::pair<int64_t, int64_t>> out;
    out.reserve(rs.size());
    for (const Row& r : rs) {
      out.emplace_back(r[0].AsInt64(), r[6].AsInt64());
    }
    std::sort(out.begin(), out.end());
    return out;
  };
  auto run_case = [&](bool preserve_order, bool partition_ordered,
                      size_t workers, bool spill, bool* out_spilled,
                      uint64_t* out_streamed) -> StatusOr<std::vector<Row>> {
    const size_t budget = spill ? (size_t{48} << 10) : (size_t{64} << 20);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     coord.AcquireGrant(size_t{64} << 20));
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant), workers);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = workers;
    std::vector<Row> out;
    {
      auto sink = make_sink(partitioned, preserve_order,
                            /*spill_capable=*/false, partition_ordered, budget);
      EXPECT_EQ(sink->SupportsParallelConsume(), !preserve_order);
      RETURN_IF_FAIL(sink->Init(&ctx, workers));
      constexpr size_t kChunk = 64;
      const size_t chunks = (rows.size() + kChunk - 1) / kChunk;
      if (workers > 1 && !preserve_order) {
        std::vector<Status> statuses(workers, Status::kSuccess);
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
          TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
          for (size_t c = w; c < chunks; c += workers) {
            const size_t off = c * kChunk;
            const size_t cnt = std::min(kChunk, rows.size() - off);
            DataChunk chunk(input_schema_, cnt);
            for (size_t i = 0; i < cnt; ++i) chunk.Append(rows[off + i]);
            arena.Reset();
            TileView tile;
            Status st = TileViewFromDataChunk(chunk, arena, &tile);
            if (st.ok()) st = sink->ConsumeTile(&ctx, w, tile);
            if (st.ok() && spill && w == 0 && c == 0) {
              st = sink->OnSpillRequested(&ctx, 0);
            }
            if (!st.ok()) {
              statuses[w] = st;
              return;
            }
          }
        }));
        for (const Status& st : statuses) RETURN_IF_FAIL(st);
      } else {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        for (size_t c = 0; c < chunks; ++c) {
          const size_t off = c * kChunk;
          const size_t cnt = std::min(kChunk, rows.size() - off);
          DataChunk chunk(input_schema_, cnt);
          for (size_t i = 0; i < cnt; ++i) chunk.Append(rows[off + i]);
          arena.Reset();
          TileView tile;
          RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, &tile));
          RETURN_IF_FAIL(sink->ConsumeTile(&ctx, 0, tile));
          if (spill && c == 1) {
            RETURN_IF_FAIL(sink->OnSpillRequested(&ctx));
          }
        }
      }
      RETURN_IF_FAIL(sink->Combine(&ctx));
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                       sink->Finalize(&ctx));
      RETURN_IF_FAIL(src->Open(&ctx));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView batch;
      while (true) {
        batch.Reset();
        arena.Reset();
        ASSIGN_OR_RETURN(bool, got, src->NextTile(&ctx, arena, &batch, 64));
        if (!got) break;
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          out.push_back(batch.RowAt(r));
        }
      }
      *out_spilled = sink->Spilled();
      *out_streamed = sink->StreamedPartitionCount();
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
    return out;
  };

  bool ref_spilled = false;
  uint64_t ref_streamed = 0;
  ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, ref,
                        run_case(/*preserve_order=*/true,
                                 /*partition_ordered=*/false, /*workers=*/1,
                                 /*spill=*/false, &ref_spilled, &ref_streamed));
  const auto expected = id_and_rn(ref);
  ASSERT_EQ(ref.size(), rows.size());

  // Unordered non-spill-capable plans stay parallel-eligible with exact
  // multiset parity in memory and on spill (no wasted restore sort).
  for (const bool partition_ordered : {false, true}) {
    for (const bool spill : {false, true}) {
      bool spilled = false;
      uint64_t streamed = 99;
      ASSIGN_OR_ASSERT_FAIL(
          std::vector<Row>, actual,
          run_case(/*preserve_order=*/false, partition_ordered, /*workers=*/4,
                   spill, &spilled, &streamed));
      EXPECT_EQ(id_and_rn(actual), expected)
          << "preserve=false partition_ordered=" << partition_ordered
          << " spill=" << spill;
      EXPECT_EQ(streamed, 0U);
      if (spill) EXPECT_TRUE(spilled);
    }
  }

  // Ordered non-spill-capable plans stay serial even with workers=4 and
  // preserve exact input row order in memory and on spill.
  for (const bool partition_ordered : {false, true}) {
    for (const bool spill : {false, true}) {
      bool spilled = false;
      uint64_t streamed = 99;
      ASSIGN_OR_ASSERT_FAIL(
          std::vector<Row>, actual,
          run_case(/*preserve_order=*/true, partition_ordered, /*workers=*/4,
                   spill, &spilled, &streamed));
      ASSERT_EQ(actual.size(), rows.size());
      for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(actual[i][0], rows[i][0])
            << "preserve=true partition_ordered=" << partition_ordered
            << " spill=" << spill << " row=" << i;
      }
      EXPECT_EQ(id_and_rn(actual), expected);
      if (spill) EXPECT_TRUE(spilled);
      if (partition_ordered) {
        EXPECT_GT(streamed, 0U);
      } else {
        EXPECT_EQ(streamed, 0U);
      }
    }
  }
}

TEST_F(ParallelPartitionWindowTest,
       AnalyzeOrderPreservesElidedOrderShapesForNonSpillCapableWindows) {
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
            Column("a", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema =
      schema + Schema("", {Column("rn", ValueType::kInt64)});
  auto win_call = std::make_shared<WindowFunctionCallExpression>();
  win_call->function = "ROW_NUMBER";
  win_call->partition_by = {ColumnValueExp("p")};
  win_call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                        .ascending = false,
                                        .nulls_first = false}};
  const std::vector<NamedExpression> win_outs{{"rn", win_call}};

  std::vector<Row> rows;
  for (int64_t i = 0; i < 320; ++i) {
    rows.emplace_back(
        Row({Value(i), Value(i % 7), Value(319 - i), Value((i * 13) % 29)}));
  }
  Plan values = std::make_shared<ValuesPlan>(schema, rows);
  const std::vector<SortKey> col_sort_keys{
      SortKey{.expression = ColumnValueExp("a"),
              .ascending = true,
              .nulls_first = true}};
  const Expression expr_key = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const std::vector<SortKey> expr_sort_keys{
      SortKey{.expression = expr_key, .ascending = true, .nulls_first = true}};
  const std::vector<TopNKey> expr_topn_keys{
      TopNKey{.expression = expr_key, .ascending = true, .nulls_first = true}};

  auto find_window = [](const HighProgram& prog) -> const LambOp* {
    const LambOp* found = nullptr;
    for (const auto& op : prog.Instructions()) {
      if (op.op == HighOp::kWindow) {
        EXPECT_EQ(found, nullptr);
        found = &op;
      }
    }
    return found;
  };

  auto verify_spill_order = [&](const Schema& in_s, const Schema& out_s,
                                const std::vector<NamedExpression>& outs,
                                bool preserve_order,
                                const std::vector<Row>& ordered_rows) {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    OocQueryMetrics metrics;
    PipelineContext ctx(context_.get(), std::move(grant), /*worker_count=*/1);
    OocQueryScope scope(&metrics, &ctx.grant);
    ctx.permitted_dop = 1;
    std::vector<Row> out;
    bool spilled = false;
    {
      OocWindowSink sink(in_s, out_s, outs, preserve_order,
                         /*spill_capable_plan=*/false,
                         /*plan_memory_budget_bytes=*/size_t{48} << 10);
      EXPECT_EQ(sink.SupportsParallelConsume(), !preserve_order);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      for (size_t off = 0; off < ordered_rows.size(); off += 64) {
        const size_t cnt = std::min<size_t>(64, ordered_rows.size() - off);
        DataChunk chunk(in_s, cnt);
        for (size_t i = 0; i < cnt; ++i) chunk.Append(ordered_rows[off + i]);
        arena.Reset();
        TileView tile;
        ASSERT_SUCCESS(TileViewFromDataChunk(chunk, arena, &tile));
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
        if (off == 64) ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                            sink.Finalize(&ctx));
      ASSERT_SUCCESS(src->Open(&ctx));
      TileView batch;
      while (true) {
        batch.Reset();
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              src->NextTile(&ctx, arena, &batch, 64));
        if (!got) break;
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          out.push_back(batch.RowAt(r));
        }
      }
      spilled = sink.Spilled();
    }
    EXPECT_TRUE(spilled);
    ASSERT_EQ(out.size(), ordered_rows.size());
    for (size_t i = 0; i < ordered_rows.size(); ++i) {
      EXPECT_EQ(out[i][0], ordered_rows[i][0]) << "row=" << i;
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
  };

  // 0. Unordered SQL window stays ordered == false (parallel-eligible).
  {
    Plan win = std::make_shared<WindowPlan>(values, win_outs);
    const HighProgram prog = ImportHigh(win);
    const LambOp* wop = find_window(prog);
    ASSERT_NE(wop, nullptr);
    EXPECT_FALSE(wop->Window()->ordered);
    EXPECT_TRUE(wop->provided_order.empty());
  }

  // 1. Bernoulli SamplePlan propagates order; Reservoir and System do not.
  {
    Plan sorted = std::make_shared<SortPlan>(values, col_sort_keys);
    TableSampleSpec bern_spec;
    bern_spec.method = TableSampleMethod::kBernoulli;
    bern_spec.unit = TableSampleUnit::kPercent;
    bern_spec.size = ConstantValueExp(Value(50.0));
    Plan bern_sample = std::make_shared<SamplePlan>(sorted, bern_spec);
    Plan bern_win = std::make_shared<WindowPlan>(bern_sample, win_outs);
    ASSERT_TRUE(bern_win->IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
    const HighProgram bern_prog = ImportHigh(bern_win);
    const LambOp* bern_wop = find_window(bern_prog);
    ASSERT_NE(bern_wop, nullptr);
    EXPECT_TRUE(bern_wop->Window()->ordered);
    ASSERT_EQ(bern_wop->provided_order.size(), 1U);
    EXPECT_EQ(bern_wop->provided_order[0].slot, 2U);
    EXPECT_TRUE(bern_wop->provided_order[0].ascending);

    std::vector<Row> sorted_rows = rows;
    std::sort(sorted_rows.begin(), sorted_rows.end(),
              [](const Row& l, const Row& r) {
                return l[2].AsInt64() < r[2].AsInt64();
              });
    verify_spill_order(schema, out_schema, win_outs,
                       bern_wop->Window()->ordered, sorted_rows);

    for (const TableSampleMethod m :
         {TableSampleMethod::kReservoir, TableSampleMethod::kSystem}) {
      TableSampleSpec spec;
      spec.method = m;
      spec.unit = TableSampleUnit::kPercent;
      spec.size = ConstantValueExp(Value(50.0));
      Plan win = std::make_shared<WindowPlan>(
          std::make_shared<SamplePlan>(sorted, spec), win_outs);
      const HighProgram prog = ImportHigh(win);
      const LambOp* wop = find_window(prog);
      ASSERT_NE(wop, nullptr);
      EXPECT_FALSE(wop->Window()->ordered);
    }
  }

  // 2. VectorSearchPlan registers distance ASC order for WindowPlan.
  {
    Column emb_col("emb", ValueType::kBytes);
    emb_col.SetVectorDimension(4);
    const Schema vec_schema("vt", {Column("id", ValueType::kInt64), emb_col});
    ASSIGN_OR_ASSERT_FAIL(Table, vec_table,
                          database_->CreateTable(*context_, vec_schema));
    const float raw_vec[4] = {1.0F, 0.0F, 0.0F, 0.0F};
    Plan vs = std::make_shared<VectorSearchPlan>(
        vec_table, TableStatistics(vec_schema), "vt", "idx_v", "emb", size_t{1},
        Value::VectorFromPayload(std::string_view(
            reinterpret_cast<const char*>(raw_vec), sizeof(raw_vec))),
        size_t{16}, size_t{32});
    auto vs_win_call = std::make_shared<WindowFunctionCallExpression>();
    vs_win_call->function = "ROW_NUMBER";
    vs_win_call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("id"),
                                             .ascending = false,
                                             .nulls_first = false}};
    const std::vector<NamedExpression> vs_outs{{"rn", vs_win_call}};
    Plan vs_win = std::make_shared<WindowPlan>(vs, vs_outs);
    ASSERT_TRUE(
        vs_win->IsOrderedBy({ColumnValueExp("distance")}, {true}, {true}));
    const HighProgram vs_prog = ImportHigh(vs_win);
    const LambOp* vs_wop = find_window(vs_prog);
    ASSERT_NE(vs_wop, nullptr);
    EXPECT_TRUE(vs_wop->Window()->ordered);
    ASSERT_EQ(vs_wop->provided_order.size(), 1U);
    EXPECT_EQ(vs_wop->provided_order[0].slot, 2U);
    EXPECT_TRUE(vs_wop->provided_order[0].ascending);

    const Schema vs_in_schema("vt", {Column("id", ValueType::kInt64),
                                     Column("distance", ValueType::kDouble,
                                            Constraint(Constraint::kNotNull))});
    const Schema vs_out_schema =
        vs_in_schema + Schema("", {Column("rn", ValueType::kInt64)});
    std::vector<Row> dist_rows;
    dist_rows.reserve(256);
    for (int64_t i = 0; i < 256; ++i) {
      dist_rows.emplace_back(
          Row({Value(i), Value(static_cast<double>(i) * 0.01)}));
    }
    verify_spill_order(vs_in_schema, vs_out_schema, vs_outs,
                       vs_wop->Window()->ordered, dist_rows);
  }

  // 3. Expression-keyed SortPlan / TopNPlan (including through ProjectionPlan)
  // mark WindowPlan::ordered = true even when provided_order has no slot.
  {
    Plan expr_sort = std::make_shared<SortPlan>(values, expr_sort_keys);
    Plan expr_sort_win = std::make_shared<WindowPlan>(expr_sort, win_outs);
    ASSERT_TRUE(expr_sort_win->IsOrderedBy({expr_key}, {true}, {true}));
    const HighProgram es_prog = ImportHigh(expr_sort_win);
    const LambOp* es_wop = find_window(es_prog);
    ASSERT_NE(es_wop, nullptr);
    EXPECT_TRUE(es_wop->Window()->ordered);

    std::vector<Row> expr_sorted_rows = rows;
    std::sort(expr_sorted_rows.begin(), expr_sorted_rows.end(),
              [](const Row& l, const Row& r) {
                return (l[2].AsInt64() + 1) < (r[2].AsInt64() + 1);
              });
    verify_spill_order(schema, out_schema, win_outs, es_wop->Window()->ordered,
                       expr_sorted_rows);

    Plan expr_topn =
        std::make_shared<TopNPlan>(values, expr_topn_keys, size_t{100}, 0);
    Plan expr_proj = std::make_shared<ProjectionPlan>(
        expr_topn, std::vector<NamedExpression>{{"id", ColumnValueExp("id")},
                                                {"p", ColumnValueExp("p")},
                                                {"a", ColumnValueExp("a")},
                                                {"v", ColumnValueExp("v")}});
    Plan expr_topn_win = std::make_shared<WindowPlan>(expr_proj, win_outs);
    ASSERT_TRUE(expr_topn_win->IsOrderedBy({expr_key}, {true}, {true}));
    const HighProgram et_prog = ImportHigh(expr_topn_win);
    const LambOp* et_wop = find_window(et_prog);
    ASSERT_NE(et_wop, nullptr);
    EXPECT_TRUE(et_wop->Window()->ordered);
  }

  // 4. StreamAggregatePlan over pinned-prefix IndexScanPlan, affine
  // ProjectionPlan over IndexScanPlan (plus negative control dropping the
  // ordered key), and ordered UNION ALL with EmptyPlan / DummyScanPlan
  // branches (plus unordered UNION ALL negative control).
  {
    const Schema ix_schema(
        "ix", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, ix_db,
                          Database::Create("win_ix_" + RandomString()));
    const ScopeExit cleanup_ix_db([&] { ix_db->DeleteAll(); });
    {
      TransactionContext tx = ix_db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, created, ix_db->CreateTable(tx, ix_schema));
      ASSERT_SUCCESS(
          created
              .Insert(tx.txn_, Row({Value(5), Value(2), Value(1), Value(10)}))
              .GetStatus());
      ASSERT_SUCCESS(ix_db->CreateIndex(
          tx, "ix", IndexSchema("idx_ab", {0, 1}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext ix_rtx = ix_db->BeginReadOnlyContext();
    const ScopeExit abort_ix_rtx([&] { (void)ix_rtx.Abort(); });
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ix_table,
                          ix_rtx.GetTable("ix"));
    ASSERT_GE(ix_table->IndexCount(), 1U);
    const Index& idx_ab = ix_table->GetIndex(0);
    TableStatistics ix_stats(ix_schema);
    Plan pin_scan = std::make_shared<IndexScanPlan>(
        *ix_table, idx_ab, ix_stats, std::vector<Value>{Value(5)},
        std::vector<Value>{Value(5)}, /*ascending=*/true, Expression{},
        std::vector<ColumnName>{ColumnName("ix", "b")});

    // 4a. Pinned-prefix IndexScanPlan -> StreamAggregatePlan -> WindowPlan.
    AggregatePayload agg_payload;
    agg_payload.group_keys = {{"b", ColumnValueExp(ColumnName("ix", "b"))}};
    agg_payload.aggregates = {
        {"cnt", std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                      nullptr, false)}};
    Plan stream_agg =
        std::make_shared<StreamAggregatePlan>(pin_scan, std::move(agg_payload));
    auto agg_win_call = std::make_shared<WindowFunctionCallExpression>();
    agg_win_call->function = "ROW_NUMBER";
    agg_win_call->partition_by = {ColumnValueExp("cnt")};
    agg_win_call->order_by = {
        WindowOrderTerm{.expression = ColumnValueExp("cnt"),
                        .ascending = false,
                        .nulls_first = false}};
    Plan agg_win = std::make_shared<WindowPlan>(
        stream_agg, std::vector<NamedExpression>{{"rn", agg_win_call}});
    ASSERT_TRUE(agg_win->IsOrderedBy({ColumnValueExp("b")}, {true}, {true}));
    const HighProgram agg_prog = ImportHigh(agg_win);
    const LambOp* agg_wop = find_window(agg_prog);
    ASSERT_NE(agg_wop, nullptr);
    EXPECT_TRUE(agg_wop->Window()->ordered);

    // 4b. IndexScanPlan -> ProjectionPlan(k * 1 AS expr_k) -> WindowPlan vs
    // ProjectionPlan(p, v) dropping the ordered key completely.
    Plan idx_scan = std::make_shared<IndexScanPlan>(
        *ix_table, idx_ab, ix_stats, std::vector<Value>{}, std::vector<Value>{},
        /*ascending=*/true, Expression{},
        std::vector<ColumnName>{ColumnName("ix", "a"), ColumnName("ix", "b")});
    const Expression affine_a = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ix", "a")), BinaryOperation::kMultiply,
        ConstantValueExp(Value(1)));
    Plan affine_proj = std::make_shared<ProjectionPlan>(
        idx_scan, std::vector<NamedExpression>{
                      {"expr_a", affine_a},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan affine_win = std::make_shared<WindowPlan>(affine_proj, win_outs);
    ASSERT_TRUE(
        affine_win->IsOrderedBy({ColumnValueExp("expr_a")}, {true}, {true}));
    const HighProgram affine_prog = ImportHigh(affine_win);
    const LambOp* affine_wop = find_window(affine_prog);
    ASSERT_NE(affine_wop, nullptr);
    EXPECT_TRUE(affine_wop->Window()->ordered);

    Plan drop_proj = std::make_shared<ProjectionPlan>(
        idx_scan, std::vector<NamedExpression>{
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan drop_win = std::make_shared<WindowPlan>(drop_proj, win_outs);
    const HighProgram drop_prog = ImportHigh(drop_win);
    const LambOp* drop_wop = find_window(drop_prog);
    ASSERT_NE(drop_wop, nullptr);
    EXPECT_FALSE(drop_wop->Window()->ordered);

    // Pinned-prefix IndexScanPlan -> ProjectionPlan(b, p, v) dropping pinned
    // column a (exercises n.projection fallback against non-leading key slot).
    Plan pin_drop_a_proj = std::make_shared<ProjectionPlan>(
        pin_scan, std::vector<NamedExpression>{
                      {"b", ColumnValueExp(ColumnName("ix", "b"))},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan pin_drop_a_win =
        std::make_shared<WindowPlan>(pin_drop_a_proj, win_outs);
    ASSERT_TRUE(
        pin_drop_a_win->IsOrderedBy({ColumnValueExp("b")}, {true}, {true}));
    const HighProgram pin_drop_a_prog = ImportHigh(pin_drop_a_win);
    const LambOp* pin_drop_a_wop = find_window(pin_drop_a_prog);
    ASSERT_NE(pin_drop_a_wop, nullptr);
    EXPECT_TRUE(pin_drop_a_wop->Window()->ordered);
  }

  // 4c. Ordered UNION ALL with EmptyPlan / DummyScanPlan branches vs unordered
  // UNION ALL.
  {
    Plan sorted = std::make_shared<SortPlan>(values, col_sort_keys);
    Plan empty = std::make_shared<EmptyPlan>(schema);
    Plan union_empty = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{sorted, empty}, SetOperationKind::kUnionAll,
        col_sort_keys);
    Plan ue_win = std::make_shared<WindowPlan>(union_empty, win_outs);
    ASSERT_TRUE(ue_win->IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
    const HighProgram ue_prog = ImportHigh(ue_win);
    const LambOp* ue_wop = find_window(ue_prog);
    ASSERT_NE(ue_wop, nullptr);
    EXPECT_TRUE(ue_wop->Window()->ordered);

    Plan dummy_proj = std::make_shared<ProjectionPlan>(
        std::make_shared<DummyScanPlan>(),
        std::vector<NamedExpression>{{"id", ConstantValueExp(Value(0))},
                                     {"p", ConstantValueExp(Value(0))},
                                     {"a", ConstantValueExp(Value(0))},
                                     {"v", ConstantValueExp(Value(0))}});
    Plan union_dummy = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{sorted, dummy_proj}, SetOperationKind::kUnionAll,
        col_sort_keys);
    Plan ud_win = std::make_shared<WindowPlan>(union_dummy, win_outs);
    ASSERT_TRUE(ud_win->IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
    const HighProgram ud_prog = ImportHigh(ud_win);
    const LambOp* ud_wop = find_window(ud_prog);
    ASSERT_NE(ud_wop, nullptr);
    EXPECT_TRUE(ud_wop->Window()->ordered);

    Plan union_unord = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{sorted, empty}, SetOperationKind::kUnionAll);
    Plan uu_win = std::make_shared<WindowPlan>(union_unord, win_outs);
    const HighProgram uu_prog = ImportHigh(uu_win);
    const LambOp* uu_wop = find_window(uu_prog);
    ASSERT_NE(uu_wop, nullptr);
    EXPECT_FALSE(uu_wop->Window()->ordered);
  }
}

TEST_F(WindowCoEvalTest, HighProgramOrderRound3Fixes) {
  const Schema left_schema(
      "l", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
            Column("a", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema right_schema(
      "r", {Column("rid", ValueType::kInt64), Column("ra", ValueType::kInt64)});
  const std::vector<Row> left_rows{
      Row({Value(1), Value(0), Value(30), Value(10)}),
      Row({Value(2), Value(1), Value(10), Value(20)}),
      Row({Value(3), Value(0), Value(20), Value(30)})};
  const std::vector<Row> right_rows{Row({Value(10), Value(10)}),
                                    Row({Value(20), Value(20)})};
  Plan left_values = std::make_shared<ValuesPlan>(left_schema, left_rows);
  Plan right_values = std::make_shared<ValuesPlan>(right_schema, right_rows);

  const Expression expr_key = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  Plan expr_sort = std::make_shared<SortPlan>(
      left_values,
      std::vector<SortKey>{SortKey{
          .expression = expr_key, .ascending = true, .nulls_first = true}});

  auto win_call = std::make_shared<WindowFunctionCallExpression>();
  win_call->function = "ROW_NUMBER";
  win_call->order_by = {WindowOrderTerm{.expression = ColumnValueExp("v"),
                                        .ascending = false,
                                        .nulls_first = false}};
  const std::vector<NamedExpression> win_outs{{"rn", win_call}};

  auto find_window = [](const HighProgram& prog) -> const LambOp* {
    const LambOp* found = nullptr;
    for (const auto& op : prog.Instructions()) {
      if (op.op == HighOp::kWindow) {
        EXPECT_EQ(found, nullptr);
        found = &op;
      }
    }
    return found;
  };

  // R3-P1-1: MergeJoin, BandJoin, and LateMaterializationJoin propagate
  // opaque_order from their left child (while RIGHT OUTER and IEJoin do not).
  {
    Plan mj_inner = std::make_shared<MergeJoinPlan>(
        expr_sort, std::vector<ColumnName>{ColumnName("a")}, right_values,
        std::vector<ColumnName>{ColumnName("ra")}, JoinKind::kInner);
    Plan mj_inner_win = std::make_shared<WindowPlan>(mj_inner, win_outs);
    const HighProgram mj_inner_prog = ImportHigh(mj_inner_win);
    const LambOp* mj_inner_wop = find_window(mj_inner_prog);
    ASSERT_NE(mj_inner_wop, nullptr);
    EXPECT_TRUE(mj_inner_wop->Window()->ordered);

    Plan mj_right = std::make_shared<MergeJoinPlan>(
        expr_sort, std::vector<ColumnName>{ColumnName("a")}, right_values,
        std::vector<ColumnName>{ColumnName("ra")}, JoinKind::kRightOuter);
    Plan mj_right_win = std::make_shared<WindowPlan>(mj_right, win_outs);
    const HighProgram mj_right_prog = ImportHigh(mj_right_win);
    const LambOp* mj_right_wop = find_window(mj_right_prog);
    ASSERT_NE(mj_right_wop, nullptr);
    EXPECT_FALSE(mj_right_wop->Window()->ordered);

    Plan col_sort = std::make_shared<SortPlan>(
        left_values,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("a"),
                                     .ascending = true,
                                     .nulls_first = true}});
    Plan mj_naa = std::make_shared<MergeJoinPlan>(
        col_sort, std::vector<ColumnName>{ColumnName("a")}, right_values,
        std::vector<ColumnName>{ColumnName("ra")}, JoinKind::kNullAwareAnti);
    Plan mj_naa_win = std::make_shared<WindowPlan>(mj_naa, win_outs);
    ASSERT_TRUE(mj_naa_win->IsOrderedBy({ColumnValueExp("a")}, {true}, {true}));
    const HighProgram mj_naa_prog = ImportHigh(mj_naa_win);
    const LambOp* mj_naa_wop = find_window(mj_naa_prog);
    ASSERT_NE(mj_naa_wop, nullptr);
    EXPECT_TRUE(mj_naa_wop->Window()->ordered);

    const Expression band_pred = BinaryExpressionExp(
        ColumnValueExp("a"), BinaryOperation::kLessThan, ColumnValueExp("ra"));
    Plan bj_inner = std::make_shared<BandJoinPlan>(
        expr_sort, std::vector<ColumnName>{ColumnName("a")}, right_values,
        std::vector<ColumnName>{ColumnName("ra")}, JoinKind::kInner,
        BinaryOperation::kLessThan, band_pred);
    Plan bj_inner_win = std::make_shared<WindowPlan>(bj_inner, win_outs);
    const HighProgram bj_inner_prog = ImportHigh(bj_inner_win);
    const LambOp* bj_inner_wop = find_window(bj_inner_prog);
    ASSERT_NE(bj_inner_wop, nullptr);
    EXPECT_TRUE(bj_inner_wop->Window()->ordered);

    Plan bj_ie = std::make_shared<BandJoinPlan>(
        expr_sort, std::vector<ColumnName>{ColumnName("a")}, right_values,
        std::vector<ColumnName>{ColumnName("ra")}, JoinKind::kInner,
        BinaryOperation::kLessThan, ColumnValueExp("id"), ColumnValueExp("rid"),
        BinaryOperation::kLessThan, band_pred);
    Plan bj_ie_win = std::make_shared<WindowPlan>(bj_ie, win_outs);
    const HighProgram bj_ie_prog = ImportHigh(bj_ie_win);
    const LambOp* bj_ie_wop = find_window(bj_ie_prog);
    ASSERT_NE(bj_ie_wop, nullptr);
    EXPECT_FALSE(bj_ie_wop->Window()->ordered);

    const Schema lm_schema("lm", {Column("rk", ValueType::kInt64),
                                  Column("pay", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, lm_db,
                          Database::Create("win_lm_" + RandomString()));
    const ScopeExit cleanup_lm_db([&] { lm_db->DeleteAll(); });
    {
      TransactionContext tx = lm_db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, created, lm_db->CreateTable(tx, lm_schema));
      ASSERT_SUCCESS(
          created.Insert(tx.txn_, Row({Value(10), Value(99)})).GetStatus());
      ASSERT_SUCCESS(lm_db->CreateIndex(
          tx, "lm", IndexSchema("idx_rk", {0}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext lm_rtx = lm_db->BeginReadOnlyContext();
    const ScopeExit abort_lm_rtx([&] { (void)lm_rtx.Abort(); });
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, lm_table,
                          lm_rtx.GetTable("lm"));
    ASSERT_GE(lm_table->IndexCount(), 1U);
    Plan lm_join = std::make_shared<LateMaterializationJoinPlan>(
        expr_sort, std::vector<ColumnName>{ColumnName("a")}, *lm_table,
        lm_table->GetIndex(0), std::vector<ColumnName>{ColumnName("rk")},
        TableStatistics(lm_schema), Expression{});
    Plan lm_win = std::make_shared<WindowPlan>(lm_join, win_outs);
    const HighProgram lm_prog = ImportHigh(lm_win);
    const LambOp* lm_wop = find_window(lm_prog);
    ASSERT_NE(lm_wop, nullptr);
    EXPECT_TRUE(lm_wop->Window()->ordered);
  }

  // R3-P1-2: Stacked projections over a pinned IndexScanPlan preserve
  // opaque_order when proj1 keeps a and replaces b with b * 1 AS expr_b, and
  // proj2 drops a while keeping expr_b.
  {
    const Schema ix_schema(
        "ix", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
               Column("p", ValueType::kInt64), Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, ix_db,
                          Database::Create("win_r3_ix_" + RandomString()));
    const ScopeExit cleanup_ix_db([&] { ix_db->DeleteAll(); });
    {
      TransactionContext tx = ix_db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, created, ix_db->CreateTable(tx, ix_schema));
      ASSERT_SUCCESS(
          created
              .Insert(tx.txn_, Row({Value(5), Value(2), Value(1), Value(10)}))
              .GetStatus());
      ASSERT_SUCCESS(ix_db->CreateIndex(
          tx, "ix", IndexSchema("idx_ab", {0, 1}, {}, IndexMode::kNonUnique)));
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext ix_rtx = ix_db->BeginReadOnlyContext();
    const ScopeExit abort_ix_rtx([&] { (void)ix_rtx.Abort(); });
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ix_table,
                          ix_rtx.GetTable("ix"));
    ASSERT_GE(ix_table->IndexCount(), 1U);
    Plan pin_scan = std::make_shared<IndexScanPlan>(
        *ix_table, ix_table->GetIndex(0), TableStatistics(ix_schema),
        std::vector<Value>{Value(5)}, std::vector<Value>{Value(5)},
        /*ascending=*/true, Expression{},
        std::vector<ColumnName>{ColumnName("ix", "b")});

    const Expression affine_b = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ix", "b")), BinaryOperation::kMultiply,
        ConstantValueExp(Value(1)));
    Plan proj1 = std::make_shared<ProjectionPlan>(
        pin_scan, std::vector<NamedExpression>{
                      {"a", ColumnValueExp(ColumnName("ix", "a"))},
                      {"expr_b", affine_b},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan proj2 = std::make_shared<ProjectionPlan>(
        proj1,
        std::vector<NamedExpression>{{"expr_b", ColumnValueExp("expr_b")},
                                     {"p", ColumnValueExp("p")},
                                     {"v", ColumnValueExp("v")}});
    Plan stacked_win = std::make_shared<WindowPlan>(proj2, win_outs);
    const HighProgram stacked_prog = ImportHigh(stacked_win);
    const LambOp* stacked_wop = find_window(stacked_prog);
    ASSERT_NE(stacked_wop, nullptr);
    EXPECT_TRUE(stacked_wop->Window()->ordered);

    Plan proj1_drop = std::make_shared<ProjectionPlan>(
        pin_scan, std::vector<NamedExpression>{
                      {"a", ColumnValueExp(ColumnName("ix", "a"))},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan proj2_drop = std::make_shared<ProjectionPlan>(
        proj1_drop, std::vector<NamedExpression>{{"p", ColumnValueExp("p")},
                                                 {"v", ColumnValueExp("v")}});
    Plan drop_win = std::make_shared<WindowPlan>(proj2_drop, win_outs);
    const HighProgram drop_prog = ImportHigh(drop_win);
    const LambOp* drop_wop = find_window(drop_prog);
    ASSERT_NE(drop_wop, nullptr);
    EXPECT_FALSE(drop_wop->Window()->ordered);

    // Stacked projections where proj1 preserves all keys (order.size() ==
    // keys.size()) while also computing an order-preserving expression over a
    // key (`ix.a * 1 AS expr_a`), and proj2 drops `a` while keeping `expr_a`.
    Plan idx_scan = std::make_shared<IndexScanPlan>(
        *ix_table, ix_table->GetIndex(0), TableStatistics(ix_schema),
        std::vector<Value>{}, std::vector<Value>{}, /*ascending=*/true,
        Expression{},
        std::vector<ColumnName>{ColumnName("ix", "a"), ColumnName("ix", "b")});
    const Expression affine_a = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ix", "a")), BinaryOperation::kMultiply,
        ConstantValueExp(Value(1)));
    Plan proj_keep_a = std::make_shared<ProjectionPlan>(
        idx_scan, std::vector<NamedExpression>{
                      {"a", ColumnValueExp(ColumnName("ix", "a"))},
                      {"expr_a", affine_a},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan proj_drop_a = std::make_shared<ProjectionPlan>(
        proj_keep_a,
        std::vector<NamedExpression>{{"expr_a", ColumnValueExp("expr_a")},
                                     {"p", ColumnValueExp("p")},
                                     {"v", ColumnValueExp("v")}});
    Plan keep_drop_win = std::make_shared<WindowPlan>(proj_drop_a, win_outs);
    ASSERT_TRUE(
        keep_drop_win->IsOrderedBy({ColumnValueExp("expr_a")}, {true}, {true}));
    const HighProgram keep_drop_prog = ImportHigh(keep_drop_win);
    const LambOp* keep_drop_wop = find_window(keep_drop_prog);
    ASSERT_NE(keep_drop_wop, nullptr);
    EXPECT_TRUE(keep_drop_wop->Window()->ordered);

    const Expression non_key_p1 =
        BinaryExpressionExp(ColumnValueExp(ColumnName("ix", "p")),
                            BinaryOperation::kAdd, ConstantValueExp(Value(1)));
    Plan proj_keep_a_p1 = std::make_shared<ProjectionPlan>(
        idx_scan, std::vector<NamedExpression>{
                      {"a", ColumnValueExp(ColumnName("ix", "a"))},
                      {"p1", non_key_p1},
                      {"p", ColumnValueExp(ColumnName("ix", "p"))},
                      {"v", ColumnValueExp(ColumnName("ix", "v"))}});
    Plan proj_drop_a_p1 = std::make_shared<ProjectionPlan>(
        proj_keep_a_p1,
        std::vector<NamedExpression>{{"p1", ColumnValueExp("p1")},
                                     {"v", ColumnValueExp("v")}});
    Plan p1_win = std::make_shared<WindowPlan>(proj_drop_a_p1, win_outs);
    const HighProgram p1_prog = ImportHigh(p1_win);
    const LambOp* p1_wop = find_window(p1_prog);
    ASSERT_NE(p1_wop, nullptr);
    EXPECT_FALSE(p1_wop->Window()->ordered);
  }

  // R3-P1-3: FullScanPlan::IsOrderedBy reports only ClusteredColumn() (c0), not
  // a secondary ascending UNIQUE NOT NULL column (c1).
  {
    Column c0("c0", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column c1("c1", ValueType::kInt64, Constraint(Constraint::kUnique));
    c1.SetNotNull(true);
    const Schema cl_schema("two_cl", {c0, c1, Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, cl_db,
                          Database::Create("win_r3_cl_" + RandomString()));
    const ScopeExit cleanup_cl_db([&] { cl_db->DeleteAll(); });
    {
      TransactionContext tx = cl_db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, created, cl_db->CreateTable(tx, cl_schema));
      for (int64_t i = 0; i < 20; ++i) {
        ASSERT_SUCCESS(created
                           .Insert(tx.txn_, Row({Value(i), Value(100 + i),
                                                 Value(200 - i)}))
                           .GetStatus());
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    {
      TransactionContext stx = cl_db->BeginContext();
      ASSERT_SUCCESS(cl_db->RefreshStatistics(stx, "two_cl"));
      ASSERT_SUCCESS(stx.PreCommit());
    }
    TransactionContext cl_rtx = cl_db->BeginReadOnlyContext();
    const ScopeExit abort_cl_rtx([&] { (void)cl_rtx.Abort(); });
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, cl_table,
                          cl_rtx.GetTable("two_cl"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, cl_stats,
                          cl_rtx.GetStats("two_cl"));
    const FullScanPlan fs(*cl_table, *cl_stats);
    EXPECT_EQ(fs.ClusteredColumn(), 0);
    EXPECT_TRUE(
        fs.IsOrderedBy({ColumnValueExp(ColumnName("two_cl", "c0"))}, {true}));
    EXPECT_FALSE(
        fs.IsOrderedBy({ColumnValueExp(ColumnName("two_cl", "c1"))}, {true}));

    Plan scan = std::make_shared<FullScanPlan>(*cl_table, *cl_stats);
    Plan proj_c1 = std::make_shared<ProjectionPlan>(
        scan, std::vector<NamedExpression>{
                  {"c1", ColumnValueExp(ColumnName("two_cl", "c1"))},
                  {"v", ColumnValueExp(ColumnName("two_cl", "v"))}});
    Plan c1_win = std::make_shared<WindowPlan>(proj_c1, win_outs);
    const HighProgram c1_prog = ImportHigh(c1_win);
    const LambOp* c1_wop = find_window(c1_prog);
    ASSERT_NE(c1_wop, nullptr);
    EXPECT_FALSE(c1_wop->Window()->ordered);

    Plan proj_c0 = std::make_shared<ProjectionPlan>(
        scan, std::vector<NamedExpression>{
                  {"c0", ColumnValueExp(ColumnName("two_cl", "c0"))},
                  {"v", ColumnValueExp(ColumnName("two_cl", "v"))}});
    Plan c0_win = std::make_shared<WindowPlan>(proj_c0, win_outs);
    const HighProgram c0_prog = ImportHigh(c0_win);
    const LambOp* c0_wop = find_window(c0_prog);
    ASSERT_NE(c0_wop, nullptr);
    EXPECT_TRUE(c0_wop->Window()->ordered);
  }
}

}  // namespace
}  // namespace tinylamb
