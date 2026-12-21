/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_window_agg_coverage_test.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/executor_base.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
using namespace window_coverage_test;

class SqlWindowAggCoverageTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("sql_window_agg_coverage_test-" + RandomString())
            .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlWindowAggCoverageTest, Smoke) {
  const auto rows = RunSql(engine_.get(), context_.get(), "SELECT 1");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
}

namespace {
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) RAII knob guard
struct WindowBudgetGuard {
  WindowBudgetGuard()
      : always_spill(ProcessMemoryBudget::Global().AlwaysSpillEnabled()),
        op_bytes(ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) {}
  WindowBudgetGuard(const WindowBudgetGuard&) = delete;
  WindowBudgetGuard& operator=(const WindowBudgetGuard&) = delete;
  WindowBudgetGuard(WindowBudgetGuard&&) = delete;
  WindowBudgetGuard& operator=(WindowBudgetGuard&&) = delete;
  ~WindowBudgetGuard() {
    auto& b = ProcessMemoryBudget::Global();
    b.SetTestAlwaysSpill(always_spill);
    b.SetTestOpMemoryBytes(op_bytes);
  }
  bool always_spill;
  size_t op_bytes;
};
}  // namespace

TEST_F(SqlWindowAggCoverageTest,
       OnePartitionSlidingFramesAcrossWorkerBoundaries) {
  constexpr int64_t n = 4103;
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wr (k INT64, v INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO wr SELECT k, CASE WHEN k BETWEEN 2051 AND 2079 OR "
         "MOD(k, 11) = 0 THEN NULL ELSE MOD(k * 37, 101) - 50 END "
         "FROM UNNEST(GENERATE_ARRAY(1, " +
             std::to_string(n) + ")) AS k");
  // No PARTITION BY or final sort. Only the window can spill. Finite
  // bounds force sliding evaluation, and DESC reverses the row map.
  const std::string frame =
      " OVER (ORDER BY k DESC ROWS BETWEEN 11 PRECEDING AND 5 FOLLOWING)";
  const std::string sql = "SELECT k, MIN(v)" + frame + ", MAX(v)" + frame +
                          ", SUM(v)" + frame + ", AVG(v)" + frame +
                          ", COUNT(v)" + frame + ", COUNT(*)" + frame +
                          " FROM wr";
  WindowBudgetGuard guard;
  auto& budget = ProcessMemoryBudget::Global();

  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "resident");
    budget.SetTestAlwaysSpill(spill);
    budget.SetTestOpMemoryBytes(spill ? (64ULL << 10) : (64ULL << 20));
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows,
                          TryRunSql(engine_.get(), context_.get(), sql));

    ASSERT_EQ(rows.size(), static_cast<size_t>(n));
    EXPECT_EQ(metrics.Snapshot().spill_bytes != 0, spill);
    std::vector<bool> seen(n + 1);
    for (const Row& row : rows) {
      ASSERT_EQ(row[0].type, ValueType::kInt64);
      const int64_t k = row[0].value.int_value;
      ASSERT_GE(k, 1);
      ASSERT_LE(k, n);
      ASSERT_FALSE(seen[k]);
      seen[k] = true;
      const auto lo = std::max<int64_t>(1, k - 5), hi = std::min(n, k + 11);
      int64_t mn = INT64_MAX, mx = INT64_MIN, sum = 0, count = 0;
      for (int64_t i = lo; i <= hi; ++i) {
        if ((i >= 2051 && i <= 2079) || i % 11 == 0) continue;
        const int64_t v = i * 37 % 101 - 50;
        mn = std::min(mn, v);
        mx = std::max(mx, v);
        sum += v;
        ++count;
      }
      ASSERT_EQ(row,
                Row({Value(k), count ? Value(mn) : Value(),
                     count ? Value(mx) : Value(), count ? Value(sum) : Value(),
                     count ? Value(static_cast<double>(sum) / count) : Value(),
                     Value(count), Value(hi - lo + 1)}))
          << "k=" << k;
    }
  }
}

// Check the final frame after both removals and insertions.
TEST_F(SqlWindowAggCoverageTest, SlidingSumIgnoresTransientFrameOverflow) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE win_ov (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO win_ov VALUES "
         "(1, 9223372036854775807), (2, -1), (3, 9223372036854775807);");

  auto& budget = ProcessMemoryBudget::Global();
  WindowBudgetGuard guard;
  budget.SetTestOpMemoryBytes(64ULL << 10);
  budget.SetTestAlwaysSpill(true);

  const auto rows =
      RunSql(engine_.get(), context_.get(),
             "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND "
             "CURRENT ROW) FROM win_ov");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{9223372036854775807LL}));
  EXPECT_EQ(rows[1][0], Value(int64_t{9223372036854775806LL}));
  EXPECT_EQ(rows[2][0], Value(int64_t{9223372036854775806LL}));

  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE frame_sum (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO frame_sum VALUES "
         "(1, 9223372036854775807), (2, 1), (3, -1);");
  const auto complete =
      RunSql(engine_.get(), context_.get(),
             "SELECT SUM(v) OVER (), SUM(v) OVER (ORDER BY k ROWS BETWEEN "
             "CURRENT ROW AND 2 FOLLOWING) FROM frame_sum ORDER BY k");
  ASSERT_EQ(complete.size(), 3U);
  EXPECT_EQ(complete[0], Row({Value(INT64_MAX), Value(INT64_MAX)}));
  EXPECT_EQ(complete[1], Row({Value(INT64_MAX), Value(0)}));
  EXPECT_EQ(complete[2], Row({Value(INT64_MAX), Value(-1)}));

  const auto prefix = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING "
      "AND CURRENT ROW) FROM frame_sum");
  ASSERT_FALSE(prefix.HasValue());
  EXPECT_EQ(prefix.GetStatus().GetMessage(), "integer overflow in SUM");
}

TEST_F(SqlWindowAggCoverageTest, FactLeftJoinWeightedSumAndMembershipGuards) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE f_wsum (k INT64, v INT64, w INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE d_wsum (k INT64, w INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO f_wsum "
         "SELECT MOD(n, 2), 1, 100 FROM UNNEST(GENERATE_ARRAY(1, 4096)) AS n;");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO d_wsum VALUES (0, 2), (1, 3);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE f_date (k DATE, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE d_date (k DATE, w INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO f_date "
         "SELECT CASE WHEN MOD(n, 2) = 0 THEN DATE '2025-01-01' "
         "ELSE DATE '2025-01-02' END, 1 "
         "FROM UNNEST(GENERATE_ARRAY(1, 4096)) AS n;");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO d_date VALUES "
         "(DATE '2025-01-01', 10), (DATE '2025-01-02', 3);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE f_ov (k INT64, v INT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE d_ov (k INT64, w INT64);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO f_ov "
         "SELECT 1, CASE WHEN n = 1 THEN 9223372036854775807 "
         "WHEN n = 2 THEN -9223372036854775807 ELSE 0 END "
         "FROM UNNEST(GENERATE_ARRAY(1, 4096)) AS n;");
  RunSql(engine_.get(), context_.get(), "INSERT INTO d_ov VALUES (1, 2);");
  ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
  context_ = std::make_unique<TransactionContext>(database_->BeginContext());

  const auto struct_wsum =
      RunSql(engine_.get(), context_.get(),
             "SELECT (SELECT AS STRUCT SUM(f.v * d.w) AS s "
             "FROM f_wsum f LEFT JOIN d_wsum d ON f.k = d.k)");
  const auto struct_mem =
      RunSql(engine_.get(), context_.get(),
             "SELECT (SELECT AS STRUCT COUNT(*) AS c "
             "FROM f_wsum WHERE k IN (SELECT k FROM d_wsum))");
  const auto ambig = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(f.v * w) FROM f_wsum f LEFT JOIN d_wsum d ON f.k = d.k");
  const auto subq = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(f.v * (SELECT MAX(d2.w) FROM d_wsum d2 WHERE d2.k = f.k)) "
      "FROM f_wsum f LEFT JOIN d_wsum d ON f.k = d.k");
  const auto date_res = RunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(f.v * CASE WHEN f.k >= DATE '2025-01-02' THEN d.w ELSE 0 "
      "END) FROM f_date f LEFT JOIN d_date d ON f.k = d.k");
  const auto ov_res = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(f.v * d.w) FROM f_ov f LEFT JOIN d_ov d ON f.k = d.k");

  ASSERT_EQ(struct_wsum.size(), 1U);
  EXPECT_EQ(struct_wsum[0][0].type, ValueType::kStruct);
  EXPECT_TRUE(struct_wsum[0][0].AsString().starts_with('{'));
  ASSERT_EQ(struct_mem.size(), 1U);
  EXPECT_EQ(struct_mem[0][0].type, ValueType::kStruct);
  EXPECT_TRUE(struct_mem[0][0].AsString().starts_with('{'));
  EXPECT_FALSE(ambig.HasValue());
  ASSERT_EQ(subq.size(), 1U);
  EXPECT_EQ(subq[0][0], Value(int64_t{10240}));
  ASSERT_EQ(date_res.size(), 1U);
  EXPECT_EQ(date_res[0][0], Value(int64_t{6144}));
  EXPECT_FALSE(ov_res.HasValue());
}

TEST_F(SqlWindowAggCoverageTest,
       PostingBandJoinDoubleSumAvoidsPrefixCancellation) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE band_l (k INT64, v FLOAT64);");
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE band_r (k INT64, v FLOAT64);");
  RunSql(engine_.get(), context_.get(), "INSERT INTO band_l VALUES (2, 1.0);");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO band_r VALUES (1, 1e16), (2, 1.0), (3, -1e16), "
         "(4, 2.0);");

  const auto rows = RunSql(engine_.get(), context_.get(),
                           "SELECT SUM(r.v) FROM band_l l INNER JOIN band_r r "
                           "ON r.k >= l.k AND r.k <= l.k + 0");

  ASSERT_EQ(rows.size(), 1U);
  EXPECT_DOUBLE_EQ(rows[0][0].value.double_value, 1.0);
}

// ---------------------------------------------------------------------------
// Window functions through the SQL surface with ties, NULLs, NaNs, and every
// frame spec the frontend can spell.
// ---------------------------------------------------------------------------

class WindowSqlCov : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ = Database::Create("window_cov-" + RandomString()).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    // g=1 rows carry ties on k, a NULL k, a NaN f, and a NULL f/date so the
    // frame-resolution code sees every degenerate order key.
    EXPECT_TRUE(
        TryRunSql(engine_.get(), context_.get(),
                  "CREATE TABLE wx (g INT64, k INT64, v INT64, f FLOAT64, "
                  "d DATE, s VARCHAR(20));")
            .HasValue());
    EXPECT_TRUE(TryRunSql(engine_.get(), context_.get(),
                          "INSERT INTO wx VALUES "
                          "(1, 1, 10, 1.5, DATE '2020-01-01', 'Apple'), "
                          "(1, 1, 20, 1.5, DATE '2020-01-02', 'banana'), "
                          "(1, 2, 30, 2.5, DATE '2020-01-03', 'Cherry'), "
                          "(1, NULL, 40, CAST('NaN' AS FLOAT64), "
                          "DATE '2020-01-04', 'date'), "
                          "(1, 4, 50, NULL, NULL, 'Egg'), "
                          "(2, 5, 60, 3.5, DATE '2020-01-05', 'Fig');")
                    .HasValue());
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(WindowSqlCov, RankingFamilyWithNullAndDefaultOrderKeys) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ROW_NUMBER() OVER (ORDER BY k), "
      "RANK() OVER (ORDER BY k), DENSE_RANK() OVER (ORDER BY k), "
      "PERCENT_RANK() OVER (ORDER BY k), CUME_DIST() OVER (ORDER BY k), "
      "RANK() OVER (ORDER BY k DESC) "
      "FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  // k ASC default sorts NULLS FIRST: 40(NULL), 10, 20, 30, 50.
  // k DESC default sorts NULLS LAST: 50, 30, 10, 20, 40.
  ASSERT_EQ(rows.Value().size(), 5U);
  const std::vector<Row>& out = rows.Value();
  EXPECT_EQ(
      out[0],
      (Row({Value(1), Value(1), Value(1), Value(0.0), Value(0.2), Value(5)})));
  EXPECT_EQ(
      out[1],
      (Row({Value(2), Value(2), Value(2), Value(0.25), Value(0.6), Value(3)})));
  EXPECT_EQ(
      out[2],
      (Row({Value(3), Value(2), Value(2), Value(0.25), Value(0.6), Value(3)})));
  EXPECT_EQ(
      out[3],
      (Row({Value(4), Value(4), Value(3), Value(0.75), Value(0.8), Value(2)})));
  EXPECT_EQ(
      out[4],
      (Row({Value(5), Value(5), Value(4), Value(1.0), Value(1.0), Value(1)})));
}

TEST_F(WindowSqlCov, NullsFirstLastExplicitInWindowOrder) {
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT RANK() OVER (ORDER BY k NULLS FIRST), "
                              "RANK() OVER (ORDER BY k NULLS LAST), "
                              "RANK() OVER (ORDER BY k DESC NULLS FIRST), "
                              "SUM(v) OVER (ORDER BY k ASC NULLS LAST) "
                              "FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  const std::vector<Row>& out = rows.Value();
  // v=10 row (k=1): NULLS FIRST rank 2, NULLS LAST rank 1, DESC rank 4.
  EXPECT_EQ(out[0], (Row({Value(2), Value(1), Value(4), Value(30)})));
  EXPECT_EQ(out[1], (Row({Value(2), Value(1), Value(4), Value(30)})));
  EXPECT_EQ(out[2], (Row({Value(4), Value(3), Value(3), Value(60)})));
  // NULL-key row: first under NULLS FIRST/DESC-first, last under NULLS LAST;
  // the trailing RANGE frame spans the whole partition (sum 150).
  EXPECT_EQ(out[3], (Row({Value(1), Value(5), Value(1), Value(150)})));
  EXPECT_EQ(out[4], (Row({Value(5), Value(4), Value(2), Value(110)})));
}

TEST_F(WindowSqlCov, NanOrderKeysAreOnePeerGroupBeforeFiniteValues) {
  // A second NaN row makes the peer-group fold observable: if NaN keys ever
  // split into separate peer groups the two NaN rows would get different
  // ranks and frame sums instead of sharing one group.
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO wx VALUES "
                        "(1, 3, 45, CAST('NaN' AS FLOAT64), "
                        "DATE '2020-01-05', 'date2');")
                  .HasValue());
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT RANK() OVER (ORDER BY f), SUM(v) OVER (ORDER BY f), "
                "CUME_DIST() OVER (ORDER BY f DESC) "
                "FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 6U);
  const std::vector<Row>& out = rows.Value();
  // f order: NULL(50) < NaN(40,45) < 1.5(10,20) < 2.5(30).  Peer groups:
  // {NULL}:rank 1, {NaN,NaN}:rank 2, {1.5,1.5}:rank 4, {2.5}:rank 6.
  EXPECT_EQ(out[0][0], Value(4));
  EXPECT_EQ(out[1][0], Value(4));
  EXPECT_EQ(out[2][0], Value(6));
  EXPECT_EQ(out[3][0], Value(2));
  EXPECT_EQ(out[4][0], Value(2));
  EXPECT_EQ(out[5][0], Value(1));
  // RANGE .. CURRENT ROW frames: NaN peers share {NULL,NaN,NaN}=135; the two
  // 1.5 rows share {NULL,NaN,NaN,1.5,1.5}=165; 2.5 sees all six = 195.
  EXPECT_EQ(out[0][1], Value(165));
  EXPECT_EQ(out[1][1], Value(165));
  EXPECT_EQ(out[2][1], Value(195));
  EXPECT_EQ(out[3][1], Value(135));
  EXPECT_EQ(out[4][1], Value(135));
  EXPECT_EQ(out[5][1], Value(50));
  // CUME_DIST over f DESC (2.5, 1.5, NaN, NULL): 1/6, 3/6, 5/6, 6/6.
  EXPECT_DOUBLE_EQ(out[0][2].value.double_value, 0.5);
  EXPECT_DOUBLE_EQ(out[1][2].value.double_value, 0.5);
  EXPECT_DOUBLE_EQ(out[2][2].value.double_value, 1.0 / 6.0);
  EXPECT_DOUBLE_EQ(out[3][2].value.double_value, 5.0 / 6.0);
  EXPECT_DOUBLE_EQ(out[4][2].value.double_value, 5.0 / 6.0);
  EXPECT_DOUBLE_EQ(out[5][2].value.double_value, 1.0);
}

// P349: PERCENTILE_CONT/DISC ignore the frame, and frame-less MODE over an
// unordered partition sees the whole partition from every row; such
// whole-partition frames are evaluated once per partition and broadcast.
// No counter exposes the broadcast itself, so this pin locks the broadcast
// values to the per-row values the old m-times loop produced, covering a
// multi-row partition, a single-row partition (m=1), a unique-mode
// partition, and a no-unique-mode partition.
TEST_F(WindowSqlCov, WholePartitionFrameValuesArePartitionConstant) {
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO wx VALUES "
                        "(3, 7, 70, 9.5, DATE '2020-02-01', 'plum'), "
                        "(3, 8, 70, 9.5, DATE '2020-02-02', 'quince'), "
                        "(3, 9, 80, 9.5, DATE '2020-02-03', 'raisin');")
                  .HasValue());
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT g, v, MODE(v) OVER (PARTITION BY g), "
                              "PERCENTILE_CONT(v, 0.5) OVER (PARTITION BY g), "
                              "PERCENTILE_DISC(v, 0.5) OVER (PARTITION BY g) "
                              "FROM wx ORDER BY g, v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 9U);
  const std::vector<Row>& out = rows.Value();
  // g=1: five rows, every value frequency 1 -> the engine's documented
  // first-to-maximum tie-break keeps 10 on every row of the partition.
  for (size_t i = 0; i < 5U; ++i) {
    EXPECT_EQ(out[i][0], Value(1)) << i;
    EXPECT_EQ(out[i][2], Value(10)) << i;
    EXPECT_DOUBLE_EQ(out[i][3].value.double_value, 30.0) << i;
    EXPECT_EQ(out[i][4], Value(30)) << i;
  }
  // g=2: single-row partition broadcast.
  EXPECT_EQ(out[5][2], Value(60));
  EXPECT_DOUBLE_EQ(out[5][3].value.double_value, 60.0);
  EXPECT_EQ(out[5][4], Value(60));
  // g=3: 70 appears twice -> unique mode; median 70.
  for (size_t i = 6; i < 9U; ++i) {
    EXPECT_EQ(out[i][0], Value(3)) << i;
    EXPECT_EQ(out[i][2], Value(70)) << i;
    EXPECT_DOUBLE_EQ(out[i][3].value.double_value, 70.0) << i;
    EXPECT_EQ(out[i][4], Value(70)) << i;
  }
}

TEST_F(WindowSqlCov, WindowOrderPlacesNanBeforeFiniteValues) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT v, ROW_NUMBER() OVER (ORDER BY f) "
                "FROM wx WHERE g = 1 AND f IS NOT NULL ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 4U);
  EXPECT_EQ(rows.Value()[0], Row({Value(10), Value(2)}));
  EXPECT_EQ(rows.Value()[1], Row({Value(20), Value(3)}));
  EXPECT_EQ(rows.Value()[2], Row({Value(30), Value(4)}));
  EXPECT_EQ(rows.Value()[3], Row({Value(40), Value(1)}));
}

TEST_F(WindowSqlCov, RangeOffsetFramesAroundInt64Keys) {
  // ASC n PRECEDING..n FOLLOWING.
  const auto asc = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 "
      "FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(asc.HasValue()) << asc.GetStatus().GetMessage();
  EXPECT_EQ(asc.Value(), (std::vector<Row>({Row({Value(40)}), Row({Value(60)}),
                                            Row({Value(60)}), Row({Value(60)}),
                                            Row({Value(50)})})));

  // DESC UNBOUNDED PRECEDING..n PRECEDING: DESC mirrors the band; the NULL
  // key row sits below every band and keeps the whole partition.
  const auto desc = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN UNBOUNDED PRECEDING "
      "AND 1 PRECEDING) FROM wx WHERE g = 1 ORDER BY k DESC NULLS LAST, v");
  ASSERT_TRUE(desc.HasValue()) << desc.GetStatus().GetMessage();
  EXPECT_EQ(desc.Value(), (std::vector<Row>({Row({Value()}), Row({Value(50)}),
                                             Row({Value(80)}), Row({Value(80)}),
                                             Row({Value(150)})})));

  // DESC n PRECEDING..CURRENT ROW: the band is [k, k+1] plus the peer
  // group; the NULL key's offset band is just its own peer group.
  const auto desc_start = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN 1 PRECEDING AND "
      "CURRENT ROW) FROM wx WHERE g = 1 ORDER BY k DESC NULLS LAST, v");
  ASSERT_TRUE(desc_start.HasValue()) << desc_start.GetStatus().GetMessage();
  EXPECT_EQ(
      desc_start.Value(),
      (std::vector<Row>({Row({Value(50)}), Row({Value(30)}), Row({Value(60)}),
                         Row({Value(60)}), Row({Value(40)})})));

  // GoogleSQL rejects inverted / illegal frame bounds (#39094).
  const auto inverted = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND 1 "
      "PRECEDING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  EXPECT_FALSE(inverted.HasValue());

  // n FOLLOWING..m FOLLOWING with n > m never matches: numeric keys get an
  // empty frame; the NULL key's offset band degenerates to its own peer
  // group.
  const auto past_end = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN 2 FOLLOWING AND 1 "
      "FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(past_end.HasValue()) << past_end.GetStatus().GetMessage();
  ASSERT_EQ(past_end.Value().size(), 5U);
  EXPECT_EQ(past_end.Value()[0], Row({Value(40)}));
  for (size_t i = 1; i < past_end.Value().size(); ++i) {
    EXPECT_TRUE(past_end.Value()[i][0].IsNull());
  }

  // UNBOUNDED FOLLOWING start bound and UNBOUNDED PRECEDING end bound are
  // invalid in GoogleSQL (#39094).
  const auto unbounded_following = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED FOLLOWING AND "
      "UNBOUNDED FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  EXPECT_FALSE(unbounded_following.HasValue());

  const auto unbounded_preceding = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND "
      "UNBOUNDED PRECEDING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  EXPECT_FALSE(unbounded_preceding.HasValue());
}

TEST_F(WindowSqlCov, RangeOffsetFramesOnFloatKeys) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY f RANGE BETWEEN 1.0 PRECEDING AND 1.0 "
      "FOLLOWING) FROM wx WHERE g = 1 ORDER BY f NULLS FIRST, v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  // Order: NULL(50), NaN(40), 1.5(10), 1.5(20), 2.5(30).
  EXPECT_EQ(rows.Value(), (std::vector<Row>({Row({Value(50)}), Row({Value(40)}),
                                             Row({Value(60)}), Row({Value(60)}),
                                             Row({Value(60)})})));
}

TEST_F(WindowSqlCov, FloatRangeIncludesExactBoundaryOnly) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN 1.0 PRECEDING "
      "AND CURRENT ROW), "
      "SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN 1.0 PRECEDING "
      "AND CURRENT ROW) "
      "FROM UNNEST([STRUCT(1.5 AS k, 10 AS v), STRUCT(2.5 AS k, 20 AS v), "
      "STRUCT(2.5000000004 AS k, 40 AS v), STRUCT(3.5 AS k, 80 AS v)]) "
      "ORDER BY k");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
  EXPECT_EQ(rows.Value(),
            (std::vector<Row>{
                Row({Value(10), Value(30)}), Row({Value(30), Value(140)}),
                Row({Value(60), Value(120)}), Row({Value(140), Value(80)})}));
}

// INTERVAL boundaries turn RANGE frames into calendar-aware rolling windows
// over DATE keys: day arithmetic for DAY/WEEK, month-end clamping for MONTH.
TEST_F(WindowSqlCov, RangeIntervalFramesOnDateKeys) {
  // g=1 date rows: 01-01(v=10), 01-02(20), 01-03(30), 01-04(40), NULL(50).
  const auto rolling = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT d, SUM(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY "
      "PRECEDING AND CURRENT ROW) FROM wx WHERE d IS NOT NULL AND g = 1 "
      "ORDER BY d");
  ASSERT_TRUE(rolling.HasValue()) << rolling.GetStatus().GetMessage();
  EXPECT_EQ(rolling.Value(),
            (std::vector<Row>({Row({Value::Date("2020-01-01"), Value(10)}),
                               Row({Value::Date("2020-01-02"), Value(30)}),
                               Row({Value::Date("2020-01-03"), Value(50)}),
                               Row({Value::Date("2020-01-04"), Value(70)})})));

  // MONTH applies the same calendar arithmetic as DATE - INTERVAL: each
  // frame opens one month before its key, so only the last row's window
  // (opened at 2019-12-04) reaches back over the whole group.
  const auto monthly = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT d, SUM(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 MONTH "
      "PRECEDING AND CURRENT ROW) FROM wx WHERE d IS NOT NULL AND g = 1 "
      "ORDER BY d");
  ASSERT_TRUE(monthly.HasValue()) << monthly.GetStatus().GetMessage();
  // Each frame opens at key - 1 month: only 2020-01-04's window (back to
  // 2019-12-04) reaches the whole group.
  EXPECT_EQ(monthly.Value(),
            (std::vector<Row>({Row({Value::Date("2020-01-01"), Value(10)}),
                               Row({Value::Date("2020-01-02"), Value(30)}),
                               Row({Value::Date("2020-01-03"), Value(60)}),
                               Row({Value::Date("2020-01-04"), Value(100)})})));

  // FOLLOWING end bound: the frame closes one calendar day after the key.
  const auto following = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT d, SUM(v) OVER (ORDER BY d RANGE BETWEEN CURRENT ROW AND "
      "INTERVAL 1 DAY FOLLOWING) FROM wx WHERE d IS NOT NULL AND g = 1 "
      "ORDER BY d");
  ASSERT_TRUE(following.HasValue()) << following.GetStatus().GetMessage();
  EXPECT_EQ(following.Value(),
            (std::vector<Row>({Row({Value::Date("2020-01-01"), Value(30)}),
                               Row({Value::Date("2020-01-02"), Value(50)}),
                               Row({Value::Date("2020-01-03"), Value(70)}),
                               Row({Value::Date("2020-01-04"), Value(40)})})));

  // DESC order mirrors the band around the current key.
  const auto descending = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT d, SUM(v) OVER (ORDER BY d DESC RANGE BETWEEN INTERVAL 1 DAY "
      "PRECEDING AND CURRENT ROW) FROM wx WHERE d IS NOT NULL AND g = 1 "
      "ORDER BY d");
  ASSERT_TRUE(descending.HasValue()) << descending.GetStatus().GetMessage();
  EXPECT_EQ(descending.Value(),
            (std::vector<Row>({Row({Value::Date("2020-01-01"), Value(30)}),
                               Row({Value::Date("2020-01-02"), Value(50)}),
                               Row({Value::Date("2020-01-03"), Value(70)}),
                               Row({Value::Date("2020-01-04"), Value(40)})})));

  // A NULL key has no interval arithmetic: the bound collapses to the peer
  // group, so the NULL-d row aggregates alone.
  const auto null_key = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING "
      "AND CURRENT ROW) FROM wx WHERE d IS NULL AND g = 1");
  ASSERT_TRUE(null_key.HasValue()) << null_key.GetStatus().GetMessage();
  EXPECT_EQ(null_key.Value(), (std::vector<Row>({Row({Value(50)})})));

  // INTERVAL bounds are DATE-only; other key types keep the numeric rules.
  const auto int_key = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN INTERVAL 1 DAY PRECEDING "
      "AND CURRENT ROW) FROM wx WHERE g = 1");
  ASSERT_FALSE(int_key.HasValue());
  EXPECT_NE(int_key.GetStatus().GetMessage().find(
                "RANGE INTERVAL offset requires a DATE order key"),
            std::string::npos)
      << int_key.GetStatus().GetMessage();

  // A negative interval offset must be rejected like a negative numeric one;
  // otherwise PRECEDING's key-minus-negative lands after the current row and
  // the bounded scan silently returns the wrong frame.
  const auto negative = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL -1 DAY PRECEDING "
      "AND CURRENT ROW) FROM wx WHERE g = 1");
  ASSERT_FALSE(negative.HasValue());
  EXPECT_NE(negative.GetStatus().GetMessage().find("non-negative"),
            std::string::npos)
      << negative.GetStatus().GetMessage();
}

TEST_F(WindowSqlCov, RowsFrameCornerBounds) {
  // CURRENT ROW..CURRENT ROW isolates the row itself.
  const auto current = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN CURRENT ROW AND CURRENT "
      "ROW) FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(current.HasValue()) << current.GetStatus().GetMessage();
  EXPECT_EQ(
      current.Value(),
      (std::vector<Row>({Row({Value(10)}), Row({Value(20)}), Row({Value(30)}),
                         Row({Value(40)}), Row({Value(50)})})));

  // n FOLLOWING..m FOLLOWING slides past the partition end; rows whose start
  // bound falls off the end get an empty frame.
  const auto following =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN 1 FOLLOWING AND 2 "
                "FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(following.HasValue()) << following.GetStatus().GetMessage();
  // Positions (k NULLS FIRST): 40, 10, 20, 30, 50 -> windows {10,20},
  // {20,30}, {30,50}, {50}, empty.
  EXPECT_EQ(
      following.Value(),
      (std::vector<Row>({Row({Value(30)}), Row({Value(50)}), Row({Value(80)}),
                         Row({Value(50)}), Row({Value()})})));

  // UNBOUNDED PRECEDING..n PRECEDING inverts to an empty frame once n
  // PRECEDING passes the partition start.
  const auto preceding_end = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND 1 "
      "PRECEDING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(preceding_end.HasValue())
      << preceding_end.GetStatus().GetMessage();
  EXPECT_EQ(preceding_end.Value()[0], Row({Value()}));
  EXPECT_EQ(preceding_end.Value()[1], Row({Value(40)}));

  // GoogleSQL forbids UNBOUNDED PRECEDING as end bound and UNBOUNDED FOLLOWING
  // as start bound (#39094).
  const auto first_only =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED "
                "PRECEDING AND UNBOUNDED PRECEDING) FROM wx WHERE g = 1 "
                "ORDER BY k NULLS FIRST, v");
  EXPECT_FALSE(first_only.HasValue());

  const auto last_only = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED FOLLOWING AND "
      "UNBOUNDED FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  EXPECT_FALSE(last_only.HasValue());

  // A start bound past the partition end yields an empty frame for ROWS too.
  const auto rows_past = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (ORDER BY k ROWS BETWEEN 10 FOLLOWING AND "
      "UNBOUNDED FOLLOWING) FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(rows_past.HasValue()) << rows_past.GetStatus().GetMessage();
  for (const Row& row : rows_past.Value()) {
    EXPECT_TRUE(row[0].IsNull());
  }
}

TEST_F(WindowSqlCov, FilterClauseAppliesPerWindowAggregate) {
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT SUM(v WHERE v > 20) OVER (), "
                              "COUNT(* WHERE v > 20) OVER (), "
                              "COUNT(v WHERE v > 20) OVER () "
                              "FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  for (const Row& row : rows.Value()) {
    EXPECT_EQ(row[0], Value(120));
    EXPECT_EQ(row[1], Value(3));
    EXPECT_EQ(row[2], Value(3));
  }
}

TEST_F(WindowSqlCov, FirstLastNthValueAcrossFrames) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT FIRST_VALUE(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 "
      "FOLLOWING), "
      "LAST_VALUE(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND "
      "UNBOUNDED FOLLOWING), "
      "NTH_VALUE(v, 2) OVER (ORDER BY k ROWS BETWEEN CURRENT ROW AND "
      "UNBOUNDED FOLLOWING), "
      "FIRST_VALUE(v) OVER (ORDER BY k ROWS BETWEEN 2 FOLLOWING AND 3 "
      "FOLLOWING) "
      "FROM wx WHERE g = 1 ORDER BY k NULLS FIRST, v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  const std::vector<Row>& out = rows.Value();
  EXPECT_EQ(out[0], (Row({Value(40), Value(50), Value(10), Value(20)})));
  EXPECT_EQ(out[1], (Row({Value(40), Value(50), Value(20), Value(30)})));
  EXPECT_EQ(out[2], (Row({Value(10), Value(50), Value(30), Value(50)})));
  EXPECT_EQ(out[3], (Row({Value(20), Value(50), Value(50), Value()})));
  EXPECT_EQ(out[4], (Row({Value(30), Value(50), Value(), Value()})));
}

TEST_F(WindowSqlCov, WindowFunctionsNestedInExpressions) {
  // Window calls hidden inside unary/CASE/CAST/function/array/IN trees are
  // collected and rewritten back into hidden-column references.
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT -SUM(v) OVER (), "
                "CASE WHEN SUM(v) OVER () > 100 THEN 'big' ELSE 'small' END, "
                "CAST(SUM(v) OVER () AS STRING), ABS(SUM(v) OVER () - 160), "
                "[SUM(v) OVER ()], v IN (10, SUM(v) OVER () - 140) "
                "FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  const Row& first = rows.Value()[0];
  EXPECT_EQ(first[0], Value(int64_t{-150}));
  EXPECT_EQ(first[1], Value("big"));
  EXPECT_EQ(first[2], Value("150"));
  EXPECT_EQ(first[3], Value(int64_t{10}));
  EXPECT_TRUE(first[4].IsArray());
  EXPECT_TRUE(first[5].Truthy());  // v=10 is in (10, 10)
  EXPECT_FALSE(rows.Value()[2][5].Truthy());
}

TEST_F(WindowSqlCov, CollateWindowOrderSortsCaseInsensitively) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT RANK() OVER (ORDER BY COLLATE(s, 'und:ci')) "
                "FROM wx WHERE g = 1 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  // apple < banana < Cherry < date < Egg case-insensitively.
  EXPECT_EQ(rows.Value()[0][0], Value(1));
  EXPECT_EQ(rows.Value()[1][0], Value(2));
  EXPECT_EQ(rows.Value()[2][0], Value(3));
  EXPECT_EQ(rows.Value()[3][0], Value(4));
  EXPECT_EQ(rows.Value()[4][0], Value(5));
}

TEST_F(WindowSqlCov, AggregateWindowSweepOverUnnest) {
  // One wide SELECT exercises most aggregate-over-frame implementations at
  // once on values {10, NULL, 20, 20, 30}.
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT COUNT(*) OVER (), COUNT(v) OVER (), COUNT(DISTINCT v) OVER (), "
      "COUNTIF(v > 15) OVER (), APPROX_COUNT_DISTINCT(v) OVER (), "
      "SUM(v) OVER (), AVG(v) OVER (), MIN(v) OVER (), MAX(v) OVER (), "
      "LOGICAL_AND(v > 0) OVER (), LOGICAL_OR(v > 25) OVER (), "
      "BIT_AND(v) OVER (), BIT_OR(v) OVER (), BIT_XOR(v) OVER (), "
      "ANY_VALUE(v) OVER (), VAR_POP(v) OVER (), STDDEV_SAMP(v) OVER () "
      "FROM UNNEST([10, NULL, 20, 20, 30]) AS v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  const Row& r = rows.Value()[0];
  EXPECT_EQ(r[0], Value(5));
  EXPECT_EQ(r[1], Value(4));
  EXPECT_EQ(r[2], Value(3));
  EXPECT_EQ(r[3], Value(3));
  EXPECT_EQ(r[4], Value(3));
  EXPECT_EQ(r[5], Value(80));
  EXPECT_DOUBLE_EQ(r[6].value.double_value, 20.0);
  EXPECT_EQ(r[7], Value(10));
  EXPECT_EQ(r[8], Value(30));
  EXPECT_TRUE(r[9].Truthy());
  EXPECT_TRUE(r[10].Truthy());
  EXPECT_EQ(r[11], Value(0));
  EXPECT_EQ(r[12], Value(30));
  EXPECT_EQ(r[13], Value(20));
  EXPECT_EQ(r[14], Value(10));
  EXPECT_DOUBLE_EQ(r[15].value.double_value, 50.0);
  EXPECT_DOUBLE_EQ(r[16].value.double_value, std::sqrt(200.0 / 3.0));
  for (size_t i = 1; i < rows.Value().size(); ++i) {
    EXPECT_EQ(rows.Value()[i], r);
  }
}

TEST_F(WindowSqlCov, WindowMinMaxPropagateNan) {
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT MIN(f) OVER (), MAX(f) OVER () "
                              "FROM wx WHERE g = 1");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 5U);
  for (const Row& row : rows.Value()) {
    ASSERT_EQ(row[0].type, ValueType::kDouble);
    ASSERT_EQ(row[1].type, ValueType::kDouble);
    EXPECT_TRUE(std::isnan(row[0].value.double_value));
    EXPECT_TRUE(std::isnan(row[1].value.double_value));
  }
}

TEST_F(WindowSqlCov, WindowArrayAggPreservesNullElements) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(v) OVER () FROM UNNEST([10, NULL, 20]) AS v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 3U);
  const Value& result = rows.Value()[0][0];
  ASSERT_TRUE(result.IsArray());
  EXPECT_EQ(result.ArrayElements(),
            (std::vector<Value>({Value(10), Value(), Value(20)})));

  const auto all_null =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(v) OVER () FROM UNNEST([CAST(NULL AS INT64), "
                "CAST(NULL AS INT64)]) AS v");
  ASSERT_TRUE(all_null.HasValue()) << all_null.GetStatus().GetMessage();
  ASSERT_EQ(all_null.Value().size(), 2U);
  ASSERT_TRUE(all_null.Value()[0][0].IsArray());
  EXPECT_EQ(all_null.Value()[0][0].ArrayElements(),
            (std::vector<Value>({Value(), Value()})));
}

TEST_F(WindowSqlCov, WindowIgnoreNullsFiltersAnalyticValues) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ARRAY_AGG(v IGNORE NULLS) OVER (), "
      "FIRST_VALUE(v IGNORE NULLS) OVER (ORDER BY ord ROWS BETWEEN "
      "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
      "LAST_VALUE(v IGNORE NULLS) OVER (ORDER BY ord ROWS BETWEEN "
      "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), "
      "NTH_VALUE(v, 2 IGNORE NULLS) OVER (ORDER BY ord ROWS BETWEEN "
      "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
      "FROM UNNEST([NULL, 10, 20]) AS v WITH OFFSET AS ord ORDER BY ord");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 3U);
  for (const Row& row : rows.Value()) {
    ASSERT_TRUE(row[0].IsArray());
    EXPECT_EQ(row[0].ArrayElements(),
              (std::vector<Value>({Value(10), Value(20)})));
    EXPECT_EQ(row[1], Value(10));
    EXPECT_EQ(row[2], Value(20));
    EXPECT_EQ(row[3], Value(20));
  }
}

TEST_F(WindowSqlCov, ApproxQuantilesKeepsDeclaredTextAndTimestampTypes) {
  constexpr const char* projections =
      "SELECT APPROX_QUANTILES(s, 2), APPROX_QUANTILES(t, 2) FROM ";
  constexpr const char* literal_source =
      "SELECT '2026-01-01 10:00:00+00' AS s, "
      "TIMESTAMP '2026-01-01 10:00:00+00' AS t";
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE quantile_types (s STRING, t TIMESTAMP)")
                  .HasValue());
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(),
                "INSERT INTO quantile_types " + std::string(literal_source))
          .HasValue());
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(),
                "CREATE TABLE quantile_ctas AS " + std::string(literal_source))
          .HasValue());
  for (const std::string& source :
       {std::string("(") + literal_source + ")", std::string("quantile_types"),
        std::string("quantile_ctas")}) {
    SCOPED_TRACE(source);
    const auto rows =
        TryRunSql(engine_.get(), context_.get(), projections + source);
    ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
    ASSERT_EQ(rows.Value().size(), 1U);
    const Row& row = rows.Value()[0];
    ASSERT_TRUE(row[0].IsArray());
    ASSERT_TRUE(row[1].IsArray());
    EXPECT_EQ(row[0].ArrayElementSqlType(), "STRING");
    EXPECT_EQ(row[1].ArrayElementSqlType(), "TIMESTAMP");
    const auto& str_elems = row[0].ArrayElements();
    const auto& ts_elems = row[1].ArrayElements();
    ASSERT_EQ(str_elems.size(), ts_elems.size());
    for (size_t i = 0; i < ts_elems.size(); ++i) {
      EXPECT_EQ(str_elems[i].type, ValueType::kVarChar);
      EXPECT_EQ(ts_elems[i].type, ValueType::kTimestamp);
      EXPECT_EQ(ts_elems[i].AsString(), str_elems[i].AsStringView());
    }
  }
}

TEST_F(WindowSqlCov, ApproxTopWindowPayloadsMatchGroupedAggregates) {
  const std::string source = R"sql(
    FROM UNNEST([
      STRUCT('a"b\\c\n' AS x, 0.123456789 AS w),
      STRUCT('other' AS x, 0.0 AS w)
    ])
  )sql";
  auto grouped = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT APPROX_TOP_COUNT(w, 2), APPROX_TOP_SUM(x, w, 2) " + source);
  ASSERT_TRUE(grouped.HasValue()) << grouped.GetStatus();
  ASSERT_EQ(grouped.Value().size(), 1U);
  auto analytic = TryRunSql(engine_.get(), context_.get(),
                            "SELECT APPROX_TOP_COUNT(w, 2) OVER (), "
                            "APPROX_TOP_SUM(x, w, 2) OVER () " +
                                source);
  ASSERT_TRUE(analytic.HasValue()) << analytic.GetStatus();
  ASSERT_EQ(analytic.Value().size(), 2U);
  for (const Row& row : analytic.Value()) {
    ASSERT_TRUE(row[0].IsArray());
    ASSERT_TRUE(row[1].IsArray());
    EXPECT_EQ(row[0].ArrayElements(), grouped.Value()[0][0].ArrayElements());
    EXPECT_EQ(row[1].ArrayElements(), grouped.Value()[0][1].ArrayElements());
    EXPECT_EQ(row[1].ArrayElements()[0].AsStringView(),
              R"json({"value":"a\"b\\c\n","sum":0.123456789})json");
    EXPECT_EQ(row[1].ArrayElementSqlType(),
              "STRUCT<value STRING, sum FLOAT64>");
  }
}

TEST_F(WindowSqlCov, StringAggWindowUsesFirstOrderedDelimiter) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT STRING_AGG(x, d) OVER () "
                "FROM UNNEST([STRUCT('a' AS x, '|' AS d), "
                "STRUCT('b' AS x, ',' AS d), STRUCT('c' AS x, '/' AS d)])");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
  ASSERT_EQ(rows.Value().size(), 3U);
  for (const Row& row : rows.Value()) {
    EXPECT_EQ(row[0], Value("a|b|c"));
  }

  const auto ordered =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT STRING_AGG(x, d ORDER BY x DESC) "
                "FROM UNNEST([STRUCT('a' AS x, '|' AS d), "
                "STRUCT('b' AS x, ',' AS d), STRUCT('c' AS x, '/' AS d)])");
  ASSERT_TRUE(ordered.HasValue()) << ordered.GetStatus();
  ASSERT_EQ(ordered.Value().size(), 1U);
  EXPECT_EQ(ordered.Value()[0][0], Value("c/b/a"));

  const auto invalid =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT STRING_AGG(x, d ORDER BY x DESC) OVER () "
                "FROM UNNEST([STRUCT('a' AS x, '|' AS d)])");
  EXPECT_FALSE(invalid.HasValue());
}

TEST_F(WindowSqlCov, ApproxTopGroupedAggregatesRejectWrongArityOnEmptyInput) {
  for (const char* call :
       {"APPROX_TOP_COUNT(v)", "APPROX_TOP_COUNT(v, 1, 2)",
        "APPROX_TOP_SUM(v, 1)", "APPROX_TOP_SUM(v, 1, 2, 3)"}) {
    const auto rows = TryRunSql(
        engine_.get(), context_.get(),
        std::string("SELECT ") + call + " FROM UNNEST([1]) AS v WHERE FALSE");
    EXPECT_FALSE(rows.HasValue()) << call;
    EXPECT_NE(rows.GetStatus().GetMessage().find("aggregate arity"),
              std::string::npos)
        << call;
  }
}

TEST_F(WindowSqlCov, ArrayAndSketchWindowAggregates) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ARRAY_AGG(v) OVER (), "
      "ARRAY_CONCAT_AGG([v]) OVER (), "
      "STRING_AGG(CAST(v AS STRING), '|') OVER (), "
      "APPROX_QUANTILES(v, 2) OVER (), APPROX_TOP_COUNT(v, 2) OVER (), "
      "APPROX_TOP_SUM(v, 1, 1) OVER () "
      "FROM UNNEST([10, 20, 20, 30]) AS v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 4U);
  const Row& r = rows.Value()[0];
  ASSERT_TRUE(r[0].IsArray());
  EXPECT_EQ(r[0].ArrayElements(),
            (std::vector<Value>({Value(10), Value(20), Value(20), Value(30)})));
  ASSERT_TRUE(r[1].IsArray());
  EXPECT_EQ(r[1].ArrayElements(),
            (std::vector<Value>({Value(10), Value(20), Value(20), Value(30)})));
  EXPECT_EQ(r[2], Value("10|20|20|30"));
  ASSERT_TRUE(r[3].IsArray());
  EXPECT_EQ(r[3].ArrayElements(),
            (std::vector<Value>({Value(10), Value(20), Value(30)})));
  // Top-2 by count: 20 (count 2) leads; the tie for second is unspecified.
  ASSERT_TRUE(r[4].IsArray());
  EXPECT_NE(r[4].ArrayElements()[0].AsStringView().find("\"value\":20"),
            std::string::npos);
  EXPECT_NE(r[4].ArrayElements()[0].AsStringView().find("\"count\":2"),
            std::string::npos);
  ASSERT_TRUE(r[5].IsArray());
  EXPECT_EQ(r[5].ArrayElements().size(), 1U);
  EXPECT_NE(r[5].ArrayElements()[0].AsStringView().find("\"value\":20"),
            std::string::npos);
  EXPECT_NE(r[5].ArrayElements()[0].AsStringView().find("\"sum\":2"),
            std::string::npos);

  const auto limit_in_over = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ARRAY_AGG(v LIMIT 3) OVER () FROM UNNEST([10, 20, 30]) AS v");
  EXPECT_FALSE(limit_in_over.HasValue());
}

TEST_F(WindowSqlCov, InnerLimitAppliesAfterDistinctAndNullFilter) {
  // LIMIT counts emitted elements, not raw inputs: DISTINCT / IGNORE NULLS
  // removal happens before the cut (GoogleSQL aggregation input pipeline).
  const auto distinct =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(DISTINCT v ORDER BY v LIMIT 2) "
                "FROM UNNEST([1, 1, 2, 3]) AS v");
  ASSERT_TRUE(distinct.HasValue()) << distinct.GetStatus().GetMessage();
  ASSERT_EQ(distinct.Value().size(), 1U);
  EXPECT_EQ(distinct.Value()[0][0].ArrayElements(),
            (std::vector<Value>({Value(1), Value(2)})));

  const auto ignore_nulls =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(v IGNORE NULLS ORDER BY v LIMIT 2) "
                "FROM UNNEST([1, CAST(NULL AS INT64), 2, 3]) AS v");
  ASSERT_TRUE(ignore_nulls.HasValue()) << ignore_nulls.GetStatus().GetMessage();
  ASSERT_EQ(ignore_nulls.Value().size(), 1U);
  EXPECT_EQ(ignore_nulls.Value()[0][0].ArrayElements(),
            (std::vector<Value>({Value(1), Value(2)})));
}

TEST_F(WindowSqlCov, WindowAggregatesApplyInnerOrderByBeforeLimit) {
  // GoogleSQL forbids ORDER BY / LIMIT inside an aggregate with OVER (...).
  const auto order_over = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ARRAY_AGG(v ORDER BY v DESC) OVER (PARTITION BY g) FROM wx");
  EXPECT_FALSE(order_over.HasValue());

  const auto limit_over =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(v LIMIT 2) OVER (PARTITION BY g) FROM wx");
  EXPECT_FALSE(limit_over.HasValue());

  // Grouped aggregates support inner ORDER BY + constant-folded LIMIT.
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT g, ARRAY_AGG(v ORDER BY v DESC LIMIT 1 + 1), "
                "ARRAY_AGG(v ORDER BY k), STRING_AGG(s ORDER BY s DESC) "
                "FROM wx GROUP BY g ORDER BY g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 2U);
  const Row& first = rows.Value()[0];
  ASSERT_TRUE(first[1].IsArray());
  EXPECT_EQ(first[1].ArrayElements(),
            (std::vector<Value>({Value(50), Value(40)})));
  ASSERT_TRUE(first[2].IsArray());
  EXPECT_EQ(first[2].ArrayElements(),
            (std::vector<Value>(
                {Value(40), Value(10), Value(20), Value(30), Value(50)})));
  EXPECT_EQ(first[3], Value("date,banana,Egg,Cherry,Apple"));

  const Row& last = rows.Value()[1];
  ASSERT_TRUE(last[1].IsArray());
  EXPECT_EQ(last[1].ArrayElements(), (std::vector<Value>({Value(60)})));
  ASSERT_TRUE(last[2].IsArray());
  EXPECT_EQ(last[2].ArrayElements(), (std::vector<Value>({Value(60)})));
  EXPECT_EQ(last[3], Value("Fig"));
}

TEST_F(WindowSqlCov, ApproxQuantilesRespectNulls) {
  const auto all_nulls =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT APPROX_QUANTILES(x, 1 RESPECT NULLS) "
                "FROM UNNEST([CAST(NULL AS INT64), CAST(NULL AS INT64)]) AS x");
  ASSERT_TRUE(all_nulls.HasValue()) << all_nulls.GetStatus().GetMessage();
  ASSERT_EQ(all_nulls.Value().size(), 1U);
  ASSERT_TRUE(all_nulls.Value()[0][0].IsArray());
  EXPECT_EQ(all_nulls.Value()[0][0].ArrayElements(),
            (std::vector<Value>({Value(), Value()})));

  const auto mixed = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT APPROX_QUANTILES(x, 1 RESPECT NULLS) "
      "FROM UNNEST([1, CAST(NULL AS INT64), 1, CAST(NULL AS INT64)]) AS x");
  ASSERT_TRUE(mixed.HasValue()) << mixed.GetStatus().GetMessage();
  ASSERT_EQ(mixed.Value().size(), 1U);
  ASSERT_TRUE(mixed.Value()[0][0].IsArray());
  EXPECT_EQ(mixed.Value()[0][0].ArrayElements(),
            (std::vector<Value>({Value(), Value(1)})));
}

// P669: GROUP BY + window used to run the statement's LIMIT/OFFSET twice —
// FinishQuery applies LimitedRows at its tail and ExecuteWindowOverAggregate
// sliced again with the same statement — so OFFSET rows silently vanished
// (LIMIT 10 OFFSET 5 returned 5 rows).  The window must additionally see the
// full grouped input even though ORDER BY + LIMIT lets the sort pre-truncate.
TEST_F(WindowSqlCov, GroupByWindowLimitOffsetAppliesExactlyOnce) {
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(), "CREATE TABLE wg (g INT64);")
          .HasValue());
  std::string insert = "INSERT INTO wg VALUES ";
  for (int64_t g = 1; g <= 22; ++g) {
    if (g > 1) {
      insert += ", ";
    }
    insert += "(" + std::to_string(g) + ")";
  }
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(), insert).HasValue());

  // Restore the caller's TINYLAMB_EXEC_ENGINE on scope exit instead of
  // unconditionally unsetting it.
  EnvGuard engine_env("TINYLAMB_EXEC_ENGINE");
  for (const char* mode : {static_cast<const char*>("legacy"), "pipeline"}) {
    ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", mode, 1), 0);
    const auto rows = TryRunSql(
        engine_.get(), context_.get(),
        "SELECT g, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY g) AS rn, "
        "SUM(COUNT(*)) OVER () AS total "
        "FROM wg GROUP BY g ORDER BY g LIMIT 10 OFFSET 5;");
    engine_env.Restore();
    ASSERT_TRUE(rows.HasValue())
        << mode << ": " << rows.GetStatus().GetMessage();
    ASSERT_EQ(rows.Value().size(), 10U) << "engine " << mode;
    for (size_t i = 0; i < 10; ++i) {
      const Row& row = rows.Value()[i];
      const int64_t g = 6 + static_cast<int64_t>(i);
      EXPECT_EQ(row[0], Value(g)) << "engine " << mode << " row " << i;
      EXPECT_EQ(row[1], Value(1)) << "engine " << mode << " row " << i;
      EXPECT_EQ(row[2], Value(g)) << "engine " << mode << " row " << i;
      EXPECT_EQ(row[3], Value(22)) << "engine " << mode << " row " << i;
    }
  }
}

TEST_F(WindowSqlCov, SpilledOocRangeFramesWithNullAndNaNKeysFollowAst) {
  // Bug 726: the OOC RangeFrameScanner resolves offset bounds with
  // sequential readers and the deque consumer retires rows at a monotone
  // floor.  NULL / NaN order keys collapse their offset frames to their own
  // peer group, which sorts at the far end of the partition, so those frames
  // restart below positions that earlier finite or empty frames had already
  // retired -- the spill lane used to answer NULL for them.  The AST
  // (legacy engine) is the ground truth.
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "CREATE TABLE wn (g INT64, k FLOAT64, v INT64);")
                  .HasValue());
  ASSERT_TRUE(
      TryRunSql(
          engine_.get(), context_.get(),
          "INSERT INTO wn VALUES "
          "(1, CAST('NaN' AS FLOAT64), 1), (1, CAST('NaN' AS FLOAT64), 2), "
          "(1, 10.0, 10), (1, 20.0, 20), (1, 30.0, 30), "
          "(2, NULL, 1), (2, NULL, 2), (2, 10.0, 10), (2, 20.0, 20), "
          "(2, 30.0, 30);")
          .HasValue());

  struct Case {
    const char* sql;
    std::vector<Row> expected;
  };
  const std::array<Case, 7> cases = {{
      {.sql =
           "SELECT v, SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN 15 FOLLOWING "
           "AND 25 FOLLOWING) FROM wn WHERE g = 1 ORDER BY k DESC;",
       .expected = {{Value(30), Value(10)},
                    {Value(20), Value()},
                    {Value(10), Value()},
                    {Value(1), Value(3)},
                    {Value(2), Value(3)}}},
      {.sql = "SELECT v, SUM(v) OVER (ORDER BY k RANGE BETWEEN 15 FOLLOWING "
              "AND 25 FOLLOWING) FROM wn WHERE g = 1 ORDER BY k;",
       .expected = {{Value(1), Value(3)},
                    {Value(2), Value(3)},
                    {Value(10), Value(30)},
                    {Value(20), Value()},
                    {Value(30), Value()}}},
      {.sql =
           "SELECT v, SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN 100 FOLLOWING "
           "AND 200 FOLLOWING) FROM wn WHERE g = 2 ORDER BY k DESC;",
       .expected = {{Value(30), Value()},
                    {Value(20), Value()},
                    {Value(10), Value()},
                    {Value(1), Value(3)},
                    {Value(2), Value(3)}}},
      {.sql =
           "SELECT v, MIN(v) OVER (ORDER BY k DESC RANGE BETWEEN 100 FOLLOWING "
           "AND 200 FOLLOWING) FROM wn WHERE g = 2 ORDER BY k DESC;",
       .expected = {{Value(30), Value()},
                    {Value(20), Value()},
                    {Value(10), Value()},
                    {Value(1), Value(1)},
                    {Value(2), Value(1)}}},
      {.sql = "SELECT v, COUNT(*) OVER (ORDER BY k DESC RANGE BETWEEN 100 "
              "FOLLOWING "
              "AND 200 FOLLOWING) FROM wn WHERE g = 2 ORDER BY k DESC;",
       .expected = {{Value(30), Value(0)},
                    {Value(20), Value(0)},
                    {Value(10), Value(0)},
                    {Value(1), Value(2)},
                    {Value(2), Value(2)}}},
      {.sql =
           "SELECT v, SUM(v) OVER (ORDER BY k DESC RANGE BETWEEN 15 PRECEDING "
           "AND 15 PRECEDING) FROM wn WHERE g = 1 ORDER BY k DESC;",
       .expected = {{Value(30), Value()},
                    {Value(20), Value()},
                    {Value(10), Value()},
                    {Value(1), Value(3)},
                    {Value(2), Value(3)}}},
      {.sql = "SELECT v, SUM(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED "
              "PRECEDING "
              "AND 15 FOLLOWING) FROM wn WHERE g = 1 ORDER BY k;",
       .expected = {{Value(1), Value(3)},
                    {Value(2), Value(3)},
                    {Value(10), Value(33)},
                    {Value(20), Value(63)},
                    {Value(30), Value(63)}}},
  }};

  // Restore the caller's TINYLAMB_EXEC_ENGINE and memory-budget knobs on
  // scope exit instead of unconditionally resetting them.  The knob guard
  // captures the pre-test values (not ResetTestKnobs defaults) and restores
  // them both per spill lane and on early ASSERT return.
  EnvGuard engine_env("TINYLAMB_EXEC_ENGINE");
  auto& budget = ProcessMemoryBudget::Global();
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) RAII knob guard
  struct SpillKnobGuard {
    SpillKnobGuard()
        : always_spill(ProcessMemoryBudget::Global().AlwaysSpillEnabled()),
          op_bytes(ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) {}
    SpillKnobGuard(const SpillKnobGuard&) = delete;
    SpillKnobGuard& operator=(const SpillKnobGuard&) = delete;
    ~SpillKnobGuard() { Restore(); }
    void Restore() const {
      auto& b = ProcessMemoryBudget::Global();
      b.SetTestAlwaysSpill(always_spill);
      b.SetTestOpMemoryBytes(op_bytes);
    }
    bool always_spill;
    size_t op_bytes;
  } spill_knobs;

  for (const auto& c : cases) {
    // The AST ground truth itself.
    ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", "legacy", 1),
              0);
    const auto legacy = TryRunSql(engine_.get(), context_.get(), c.sql);
    engine_env.Restore();
    ASSERT_TRUE(legacy.HasValue()) << legacy.GetStatus().GetMessage();
    EXPECT_EQ(legacy.Value(), c.expected) << c.sql;

    // In-memory pipeline lane and the forced-spill (OOC RangeFrameScanner)
    // lane, both pinned to the pipeline engine regardless of the caller's
    // TINYLAMB_EXEC_ENGINE.
    ASSERT_EQ(
        ::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", "pipeline", 1), 0);
    const auto normal = TryRunSql(engine_.get(), context_.get(), c.sql);
    ASSERT_TRUE(normal.HasValue()) << normal.GetStatus().GetMessage();
    EXPECT_EQ(normal.Value(), c.expected) << c.sql;

    budget.SetTestAlwaysSpill(true);
    budget.SetTestOpMemoryBytes(4096);
    const auto spilled = TryRunSql(engine_.get(), context_.get(), c.sql);
    spill_knobs.Restore();
    engine_env.Restore();
    ASSERT_TRUE(spilled.HasValue()) << spilled.GetStatus().GetMessage();
    EXPECT_EQ(spilled.Value(), c.expected) << "spill lane: " << c.sql;
  }
}

TEST_F(WindowSqlCov, SpilledSlidingSumsForgetDepartedUnsignedValues) {
  ASSERT_TRUE(
      TryRunSql(engine_.get(), context_.get(), "CREATE TABLE wu (k INT64)")
          .HasValue());
  ASSERT_TRUE(TryRunSql(engine_.get(), context_.get(),
                        "INSERT INTO wu SELECT k "
                        "FROM UNNEST(GENERATE_ARRAY(1, 200)) AS k")
                  .HasValue());
  const std::string input =
      "CASE WHEN k = 2 THEN CAST('9223372036854775808' AS UINT64) "
      "ELSE CAST(k AS FLOAT64) + 0.5 END";
  const auto types = TryRunSql(engine_.get(), context_.get(),
                               "SELECT " + input + " FROM wu ORDER BY k");
  ASSERT_TRUE(types.HasValue()) << types.GetStatus();
  ASSERT_EQ(types.Value().size(), 200U);
  ASSERT_EQ(types.Value()[1][0].type, ValueType::kDouble);
  ASSERT_EQ(types.Value()[0][0].type, ValueType::kDouble);

  EnvGuard engine_env("TINYLAMB_EXEC_ENGINE");
  ASSERT_EQ(::tinylamb::platform::SetEnv("TINYLAMB_EXEC_ENGINE", "pipeline", 1),
            0);
  auto& budget = ProcessMemoryBudget::Global();
  // RAII, not a manual restore: an early ASSERT before the end of this test
  // must not leave the process-global budget in always-spill/4096 mode and
  // silently push later tests in the same binary onto the spill path.
  // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) RAII knob guard
  struct SpillKnobGuard {
    SpillKnobGuard()
        : always_spill(ProcessMemoryBudget::Global().AlwaysSpillEnabled()),
          op_bytes(ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) {}
    SpillKnobGuard(const SpillKnobGuard&) = delete;
    SpillKnobGuard& operator=(const SpillKnobGuard&) = delete;
    ~SpillKnobGuard() {
      auto& b = ProcessMemoryBudget::Global();
      b.SetTestAlwaysSpill(always_spill);
      b.SetTestOpMemoryBytes(op_bytes);
    }
    bool always_spill;
    size_t op_bytes;
  } spill_knobs;
  budget.SetTestAlwaysSpill(true);
  budget.SetTestOpMemoryBytes(4096);
  const std::string frame =
      ") OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT SUM(" + input + frame + ", AVG(" + input +
                                  frame + " FROM wu ORDER BY k");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus();
  constexpr double big = 9223372036854775808.0;
  ASSERT_EQ(rows.Value().size(), 200U);
  EXPECT_EQ(rows.Value()[0], (Row{Value(1.5), Value(1.5)}));
  EXPECT_EQ(rows.Value()[1], (Row{Value(big), Value(big / 2)}));
  EXPECT_EQ(rows.Value()[2], (Row{Value(big), Value(big / 2)}));
  for (size_t i = 3; i < rows.Value().size(); ++i) {
    const auto key = static_cast<double>(i + 1);
    EXPECT_EQ(rows.Value()[i], (Row{Value(2 * key), Value(key)}));
  }
}

TEST_F(WindowSqlCov, ElementwiseWindowAggregatesOverArrays) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT ELEMENTWISE_SUM([v, NULL]) OVER (), ELEMENTWISE_AVG([v]) OVER "
      "(), ELEMENTWISE_SUM([CAST(v AS FLOAT64), v]) OVER () "
      "FROM UNNEST([10, 20, 30]) AS v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 3U);
  const Row& r = rows.Value()[0];
  ASSERT_TRUE(r[0].IsArray());
  EXPECT_EQ(r[0].ArrayElements().size(), 2U);
  EXPECT_EQ(r[0].ArrayElements()[0], Value(60));
  EXPECT_TRUE(r[0].ArrayElements()[1].IsNull());
  ASSERT_TRUE(r[1].IsArray());
  EXPECT_EQ(r[1].ArrayElements().size(), 1U);
  EXPECT_DOUBLE_EQ(r[1].ArrayElements()[0].value.double_value, 20.0);
  ASSERT_TRUE(r[2].IsArray());
  EXPECT_EQ(r[2].ArrayElements().size(), 2U);
  EXPECT_DOUBLE_EQ(r[2].ArrayElements()[0].value.double_value, 60.0);
  // The array constructor promotes both elements to FLOAT64.
  EXPECT_EQ(r[2].ArrayElements()[1], Value(60.0));
}

TEST_F(WindowSqlCov, WindowAggregatesOverDatesKeepElementTypes) {
  const auto rows =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT ARRAY_AGG(d) OVER (), ARRAY_CONCAT_AGG([d]) OVER () "
                "FROM wx WHERE g = 2");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 1U);
  EXPECT_TRUE(rows.Value()[0][0].IsArray());
  EXPECT_EQ(rows.Value()[0][0].ArrayElementSqlType(), "DATE");
  EXPECT_TRUE(rows.Value()[0][1].IsArray());
  EXPECT_EQ(rows.Value()[0][1].ArrayElementSqlType(), "DATE");
}

TEST_F(WindowSqlCov, WindowAggregateDegenerateInputs) {
  // All-NULL frames aggregate to NULL.
  const auto nulls = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER (), AVG(v) OVER (), COUNT(v) OVER (), "
      "COUNT(*) OVER () FROM UNNEST([CAST(NULL AS INT64), CAST(NULL AS "
      "INT64)]) AS v");
  ASSERT_TRUE(nulls.HasValue()) << nulls.GetStatus().GetMessage();
  ASSERT_EQ(nulls.Value().size(), 2U);
  EXPECT_TRUE(nulls.Value()[0][0].IsNull());
  EXPECT_TRUE(nulls.Value()[0][1].IsNull());
  EXPECT_EQ(nulls.Value()[0][2], Value(0));
  EXPECT_EQ(nulls.Value()[0][3], Value(2));

  // DISTINCT dedupes the frame.
  const auto distinct =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT SUM(DISTINCT v) OVER (), COUNT(DISTINCT v) OVER () "
                "FROM UNNEST([10, 10, 20]) AS v");
  ASSERT_TRUE(distinct.HasValue()) << distinct.GetStatus().GetMessage();
  ASSERT_EQ(distinct.Value().size(), 3U);
  EXPECT_EQ(distinct.Value()[0][0], Value(30));
  EXPECT_EQ(distinct.Value()[0][1], Value(2));

  // int64 overflow raises instead of wrapping.
  const auto overflow = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT SUM(v) OVER () FROM UNNEST([9223372036854775807, 1]) AS v");
  ASSERT_FALSE(overflow.HasValue());
  EXPECT_NE(overflow.GetStatus().GetMessage().find("integer overflow in SUM"),
            std::string::npos)
      << overflow.GetStatus().GetMessage();
}

TEST_F(WindowSqlCov, PercentileWindowVariants) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT PERCENTILE_CONT(v, 0) OVER (), PERCENTILE_CONT(v, 1) OVER (), "
      "PERCENTILE_DISC(v, 0) OVER (), PERCENTILE_CONT(v, NULL) OVER () "
      "FROM UNNEST([10, 20, 30]) AS v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 3U);
  const Row& r = rows.Value()[0];
  EXPECT_DOUBLE_EQ(r[0].value.double_value, 10.0);
  EXPECT_DOUBLE_EQ(r[1].value.double_value, 30.0);
  EXPECT_EQ(r[2], Value(10));
  EXPECT_TRUE(r[3].IsNull());

  // Out-of-range percentile raises, including NaN (an IEEE comparison with
  // the [0,1] bounds would let it through to an out-of-range index).
  EXPECT_FALSE(TryRunSql(engine_.get(), context_.get(),
                         "SELECT PERCENTILE_CONT(v, 1.5) OVER () "
                         "FROM UNNEST([10, 20]) AS v")
                   .HasValue());
  EXPECT_FALSE(TryRunSql(engine_.get(), context_.get(),
                         "SELECT PERCENTILE_CONT(v, CAST('nan' AS FLOAT64)) "
                         "OVER () FROM UNNEST([10, 20]) AS v")
                   .HasValue());
}

TEST_F(WindowSqlCov, WindowErrorDiagnostics) {
  const std::string from = " FROM UNNEST([1, 2, 3]) AS v";
  // Each case pairs the bad SQL with the diagnostic category fragment its
  // error must carry, so a silently-wrong error path cannot pass.
  struct Case {
    std::string sql;
    std::string fragment;
  };
  const std::vector<Case> bad = {
      {"SELECT NTILE(NULL) OVER (ORDER BY v)" + from,
       "NTILE function must not be NULL"},
      {"SELECT NTILE(0) OVER (ORDER BY v)" + from,
       "NTILE function must be positive"},
      {"SELECT NTILE(1.5) OVER (ORDER BY v)" + from,
       "NTILE requires an integer bucket count"},
      {"SELECT LAG(v, NULL) OVER (ORDER BY v)" + from, "LAG must not be NULL"},
      {"SELECT LAG(v, 1.5) OVER (ORDER BY v)" + from, "LAG must be an integer"},
      {"SELECT LAG(v, -1) OVER (ORDER BY v)" + from,
       "LAG must not be negative"},
      {"SELECT LEAD(v, NULL) OVER (ORDER BY v)" + from,
       "LEAD must not be NULL"},
      {"SELECT NTH_VALUE(v, NULL) OVER (ORDER BY v)" + from,
       "NthValue function must not be NULL"},
      {"SELECT NTH_VALUE(v, 1.5) OVER (ORDER BY v)" + from,
       "NthValue function must be an integer"},
      {"SELECT NTH_VALUE(v, 0) OVER (ORDER BY v)" + from,
       "NthValue function must be positive"},
      // RANGE offsets need exactly one ORDER BY key.
      {"SELECT SUM(v) OVER (ORDER BY v, v + 1 RANGE BETWEEN 1 PRECEDING AND "
       "CURRENT ROW)" +
           from,
       "RANGE offset requires one constant key"},
      {"SELECT SUM(v) OVER (ORDER BY v RANGE BETWEEN NULL PRECEDING AND "
       "CURRENT ROW)" +
           from,
       "cannot be NULL"},
      {"SELECT SUM(v) OVER (ORDER BY v RANGE BETWEEN 'x' PRECEDING AND "
       "CURRENT ROW)" +
           from,
       "RANGE offset must be numeric"},
      {"SELECT SUM(v) OVER (ORDER BY v ROWS BETWEEN NULL PRECEDING AND "
       "CURRENT ROW)" +
           from,
       "cannot be NULL"},
      {"SELECT SUM(v) OVER (ORDER BY v ROWS BETWEEN 1.5 PRECEDING AND "
       "CURRENT ROW)" +
           from,
       "ROWS offset must be a constant integer"},
  };
  for (const Case& c : bad) {
    const auto result = TryRunSql(engine_.get(), context_.get(), c.sql);
    ASSERT_FALSE(result.HasValue()) << c.sql;
    EXPECT_NE(result.GetStatus().GetMessage().find(c.fragment),
              std::string::npos)
        << c.sql << " -> " << result.GetStatus().GetMessage();
  }
}

TEST_F(WindowSqlCov, LeadLagWithOffsetsAndDefaults) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT LAG(v) OVER (ORDER BY v), LEAD(v, 2, 0) OVER (ORDER BY v), "
      "LAG(v, 2, -1) OVER (ORDER BY v) "
      "FROM wx WHERE g = 2 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 1U);
  EXPECT_EQ(rows.Value()[0], (Row({Value(), Value(0), Value(-1)})));
}

TEST_F(WindowSqlCov, QualifyWithoutWindowFunctionsFiltersRows) {
  const auto rows = TryRunSql(engine_.get(), context_.get(),
                              "SELECT g, v FROM wx QUALIFY v >= 30 ORDER BY v");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 4U);
  EXPECT_EQ(rows.Value()[0][1], Value(30));
  EXPECT_EQ(rows.Value()[3][1], Value(60));
}

TEST_F(WindowSqlCov, QualifyInlinesSelectAliases) {
  const auto binary =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT v * 2 AS vv FROM wx QUALIFY vv >= 60 ORDER BY v");
  ASSERT_TRUE(binary.HasValue()) << binary.GetStatus().GetMessage();
  ASSERT_EQ(binary.Value().size(), 4U);

  const auto case_expr = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT v AS c FROM wx QUALIFY CASE WHEN c >= 30 THEN true ELSE false "
      "END ORDER BY c");
  ASSERT_TRUE(case_expr.HasValue()) << case_expr.GetStatus().GetMessage();
  ASSERT_EQ(case_expr.Value().size(), 4U);

  const auto in_expr =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT v AS c FROM wx QUALIFY c IN (10, 40) ORDER BY c");
  ASSERT_TRUE(in_expr.HasValue()) << in_expr.GetStatus().GetMessage();
  ASSERT_EQ(in_expr.Value().size(), 2U);

  const auto unary =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT v AS c FROM wx QUALIFY NOT c > 10 ORDER BY c");
  ASSERT_TRUE(unary.HasValue()) << unary.GetStatus().GetMessage();
  ASSERT_EQ(unary.Value().size(), 1U);
  EXPECT_EQ(unary.Value()[0][0], Value(10));

  const auto func =
      TryRunSql(engine_.get(), context_.get(),
                "SELECT v AS c FROM wx QUALIFY ABS(c - 40) = 0 ORDER BY c");
  ASSERT_TRUE(func.HasValue()) << func.GetStatus().GetMessage();
  ASSERT_EQ(func.Value().size(), 1U);
  EXPECT_EQ(func.Value()[0][0], Value(40));
}

TEST_F(WindowSqlCov, QualifyReferencingWindowResult) {
  const auto rows = TryRunSql(
      engine_.get(), context_.get(),
      "SELECT g FROM wx QUALIFY ROW_NUMBER() OVER (PARTITION BY g ORDER BY "
      "v) = 1 ORDER BY g");
  ASSERT_TRUE(rows.HasValue()) << rows.GetStatus().GetMessage();
  ASSERT_EQ(rows.Value().size(), 2U);
  EXPECT_EQ(rows.Value()[0][0], Value(1));
  EXPECT_EQ(rows.Value()[1][0], Value(2));
}

// ---------------------------------------------------------------------------
// window_eval internals the SQL frontend cannot spell: GROUPS frames, every
// EXCLUDE mode, FILTER clauses, and the frame diagnostics (asserted through
// the Status channel so the coverage build records the error paths).
// ---------------------------------------------------------------------------

}  // namespace tinylamb
