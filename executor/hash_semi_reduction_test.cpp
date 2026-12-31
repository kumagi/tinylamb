/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// End-to-end tests for Phase 2 "Hash Semi Reduction".
//
// What is under test, in the order the layers own it:
//
//  * plan/implementation_rules.cpp enables ProductPlan::PreferSemiReduction()
//    directly in the semi/anti hash-join implementation rules when
//    SemiReductionIsProfitable approves the probe/build shape.
//  * The optimizer can also request reduction for decorrelated EXISTS
//    and NOT EXISTS joins with residual predicates.
//  * The OOC hash join filters the build by the probe key domain. It can
//    deduplicate by key only when there is no residual to evaluate.
//
// The invariant every case below defends: the reduction changes the hash
// BUILD, never a result. Each executor case therefore runs the identical
// inputs with and without EnableSemiReduction() and compares the rows, and
// each SQL case pins the exact expected output. NULL keys, duplicate keys,
// empty inputs, int64 boundary keys, the outer/mark/single kinds that must
// NOT reduce, a spilling build, a parallel probe scan, unique INTEGER keys
// and ORDER BY are each covered.
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/lookup_join.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr int64_t kMinI64 = std::numeric_limits<int64_t>::min();
constexpr int64_t kMaxI64 = std::numeric_limits<int64_t>::max();

std::vector<Row> Drain(ExecutorBase* executor) {
  std::vector<Row> rows;
  Row row;
  RowPosition position;
  while (executor->Next(&row, &position)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  return rows;
}

// Renders rows as "a|b" strings so a statement can be asserted with a single
// readable comparison. Order preserving: the SQL cases all carry an ORDER BY.
std::vector<std::string> Text(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const Row& row : rows) {
    std::string text;
    text.reserve(row.values_.size());
    for (size_t i = 0; i < row.values_.size(); ++i) {
      if (i != 0) {
        text.push_back('|');
      }
      std::ostringstream cell;
      cell << row[i];
      text.append(cell.str());
    }
    out.push_back(std::move(text));
  }
  return out;
}

// RAII: temporarily replaces the process-wide query working-memory budget so a
// case can force the reactive spill path. Always restores the previous limit,
// so a spilled query cannot corrupt later tests.
class ScopedQueryMemory {
 public:
  explicit ScopedQueryMemory(size_t limit)
      : original_(QueryMemoryBudget::Global().Limit()) {
    QueryMemoryBudget::Global().ResetForTest(limit);
  }
  ~ScopedQueryMemory() { QueryMemoryBudget::Global().ResetForTest(original_); }
  ScopedQueryMemory(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory& operator=(const ScopedQueryMemory&) = delete;
  ScopedQueryMemory(ScopedQueryMemory&&) = delete;
  ScopedQueryMemory& operator=(ScopedQueryMemory&&) = delete;

 private:
  size_t original_;
};

// RAII for the semi-reduction domain cap.
class ScopedDomainCap {
 public:
  explicit ScopedDomainCap(size_t keys)
      : restore_(PipelineLowering::SemiReductionMaxDomainKeysForTest()) {
    Set(keys);
  }
  explicit ScopedDomainCap(size_t keys, size_t restore_to)
      : restore_(restore_to) {
    Set(keys);
  }
  ~ScopedDomainCap() {
    if (restore_.has_value()) {
      PipelineLowering::SetSemiReductionMaxDomainKeysForTest(*restore_);
    }
  }
  ScopedDomainCap(const ScopedDomainCap&) = delete;
  ScopedDomainCap& operator=(const ScopedDomainCap&) = delete;
  ScopedDomainCap(ScopedDomainCap&&) = delete;
  ScopedDomainCap& operator=(ScopedDomainCap&&) = delete;

 private:
  static void Set(size_t keys) {
    PipelineLowering::SetSemiReductionMaxDomainKeysForTest(keys);
  }
  std::optional<size_t> restore_{};
};

// ---------------------------------------------------------------------------
// SQL path: the results, and the rule/marker that has to appear for them.
// ---------------------------------------------------------------------------

class HashSemiReductionSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prefix_ = "hash_semi_reduction-" + RandomString();
    database_ = Database::Create(prefix_).MoveValue();
    TransactionContext setup = database_->BeginContext();
    // `probe`: the semi-join's outer side. Duplicate keys, a key no build row
    // carries (300, well past `build`'s 0..199), and a NULL key.
    ASSIGN_OR_ASSERT_FAIL(
        Table, probe,
        database_->CreateTable(
            setup, Schema("probe", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)})));
    for (const auto& [key, value] :
         {std::pair{Value(int64_t{1}), Value(int64_t{10})},
          std::pair{Value(int64_t{1}), Value(int64_t{11})},
          std::pair{Value(int64_t{2}), Value(int64_t{20})},
          std::pair{Value(int64_t{300}), Value(int64_t{90})},
          std::pair{Value(), Value(int64_t{99})}}) {
      ASSERT_SUCCESS(probe.Insert(setup.txn_, Row({key, value})).GetStatus());
    }
    // `build`: the fact on the BUILD side. Only keys 1 and 2 also occur in
    // `probe`, so the domain removes 198 of the 200 rows.
    ASSIGN_OR_ASSERT_FAIL(
        Table, build,
        database_->CreateTable(
            setup, Schema("build", {Column("k", ValueType::kInt64),
                                    Column("pad", ValueType::kInt64)})));
    for (int64_t key = 0; key < 200; ++key) {
      ASSERT_SUCCESS(
          build.Insert(setup.txn_, Row({Value(key), Value(key)})).GetStatus());
    }
    // `build_dup`: a build side whose keys repeat, so the build-key dedup has
    // something to drop.
    ASSIGN_OR_ASSERT_FAIL(
        Table, build_dup,
        database_->CreateTable(
            setup, Schema("build_dup", {Column("k", ValueType::kInt64),
                                        Column("tag", ValueType::kInt64)})));
    for (int64_t key = 0; key < 200; ++key) {
      for (int64_t copy = 0; copy < 3; ++copy) {
        ASSERT_SUCCESS(
            build_dup.Insert(setup.txn_, Row({Value(key), Value(copy)}))
                .GetStatus());
      }
    }
    // `small`: same size as `probe`, so no shape here is profitable.
    ASSIGN_OR_ASSERT_FAIL(
        Table, small,
        database_->CreateTable(
            setup, Schema("small", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)})));
    for (const auto& [key, value] :
         {std::pair{Value(int64_t{1}), Value(int64_t{10})},
          std::pair{Value(int64_t{1}), Value(int64_t{11})},
          std::pair{Value(int64_t{2}), Value(int64_t{20})},
          std::pair{Value(int64_t{300}), Value(int64_t{90})},
          std::pair{Value(), Value(int64_t{99})}}) {
      ASSERT_SUCCESS(small.Insert(setup.txn_, Row({key, value})).GetStatus());
    }
    // `uniq`: a unique INTEGER key on the probe side, the shape where the
    // domain is exactly the probe row count.
    ASSIGN_OR_ASSERT_FAIL(
        Table, uniq,
        database_->CreateTable(
            setup, Schema("uniq", {Column("k", ValueType::kInt64,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("v", ValueType::kInt64)})));
    for (int64_t key = 0; key < 4; ++key) {
      ASSERT_SUCCESS(uniq.Insert(setup.txn_, Row({Value(key), Value(key * 3)}))
                         .GetStatus());
    }
    // `edge`: the int64 domain boundaries as join keys, plus a NULL.
    ASSIGN_OR_ASSERT_FAIL(
        Table, edge,
        database_->CreateTable(
            setup, Schema("edge", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)})));
    for (const auto& [key, value] :
         {std::pair{Value(kMinI64), Value(int64_t{1})},
          std::pair{Value(int64_t{0}), Value(int64_t{2})},
          std::pair{Value(kMaxI64), Value(int64_t{3})},
          std::pair{Value(), Value(int64_t{4})}}) {
      ASSERT_SUCCESS(edge.Insert(setup.txn_, Row({key, value})).GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());
    // Row counts and per-column distinct counts drive the profitability gate;
    // without statistics nothing is ever estimated large enough to reduce.
    std::vector<Row> analyzed;
    ASSERT_SUCCESS(Run("ANALYZE", &analyzed));
  }

  void TearDown() override { database_->DeleteAll(); }

  Status Run(std::string_view sql, std::vector<Row>* rows) {
    TransactionContext context = database_->BeginContext();
    SqlEngine engine(*database_);
    StatusOr<Executor> prepared = engine.Prepare(context, sql);
    if (!prepared.HasValue()) {
      EXPECT_SUCCESS(context.Abort());
      return prepared.GetStatus();
    }
    *rows = Drain(prepared.Value().get());
    if (prepared.Value()->GetStatus() != Status::kSuccess) {
      const Status status = prepared.Value()->GetStatus();
      EXPECT_SUCCESS(context.Abort());
      return status;
    }
    return context.PreCommit();
  }

  std::string Explain(std::string_view sql) {
    TransactionContext context = database_->BeginContext();
    SqlEngine engine(*database_);
    StatusOr<Executor> prepared =
        engine.Prepare(context, "EXPLAIN ANALYZE " + std::string(sql));
    std::ostringstream text;
    if (!prepared.HasValue()) {
      EXPECT_SUCCESS(context.Abort());
      return "ERROR: " + engine.LastError();
    }
    for (const Row& row : Drain(prepared.Value().get())) {
      text << row[0] << "\n";
    }
    EXPECT_SUCCESS(context.Abort());
    return text.str();
  }

  std::string prefix_;
  std::unique_ptr<Database> database_;
};

TEST_F(HashSemiReductionSqlTest, SemiJoinReducesTheHashBuildAndKeepsTheRows) {
  // `probe` is 5 rows and `build` is 200, so the build side shrinks to the
  // distinct probe keys (1, 2, 300) plus nothing else. The semi output is
  // unchanged: k=1 twice, k=2 once; k=300 has no build row and the NULL key
  // never matches.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k IN "
          "(SELECT k FROM build) ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10", "11", "20"}));
}

TEST_F(HashSemiReductionSqlTest, OrderedLimitSurvivesRuntimeMemoryPressure) {
  for (const size_t budget : {size_t{0}, size_t{128}}) {
    SCOPED_TRACE(budget);
    ScopedQueryMemory memory(budget);
    std::vector<Row> rows;
    ASSERT_SUCCESS(
        Run("SELECT u.k FROM uniq u WHERE u.k IN (SELECT k FROM build) "
            "ORDER BY u.k LIMIT 2 OFFSET 1",
            &rows));
    EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1)}), Row({Value(2)})}));
    ASSERT_SUCCESS(
        Run("SELECT u.k FROM uniq u WHERE NOT EXISTS "
            "(SELECT 1 FROM build b WHERE b.k = u.k + 1000) "
            "ORDER BY u.k LIMIT 2 OFFSET 1",
            &rows));
    EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1)}), Row({Value(2)})}));
  }
}

TEST_F(HashSemiReductionSqlTest, ProfitableShapeEngagesTheReduction) {
  const std::string plan =
      Explain("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM build)");
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan "
                      "exact_set keys=3"),
            std::string::npos)
      << plan;
  // The build side is 200 rows over 200 distinct keys; the probe side carries
  // keys 1, 2 and 300, so 198 rows are filtered straight at the build scan.
  EXPECT_NE(plan.find("runtime filter: exact_set keys=3"), std::string::npos)
      << plan;
  EXPECT_NE(plan.find("FullScan est_rows=200"), std::string::npos) << plan;
  EXPECT_NE(plan.find("actual_rows=2"), std::string::npos) << plan;
}

TEST_F(HashSemiReductionSqlTest, UnprofitableShapeKeepsThePlainSemiJoin) {
  // probe and small hold the same 5 keys, so the build cannot be shrunk: the
  // gate refuses and the plan carries no reduction. Both non-NULL probe keys
  // match, so the result is the plain semi result.
  const std::string plan =
      Explain("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM small)");
  EXPECT_EQ(plan.find("SemiReduction"), std::string::npos) << plan;
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM small) "
          "ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10", "11", "20", "90"}));
}

TEST_F(HashSemiReductionSqlTest, DuplicateBuildKeysAreDedupedNotCountedTwice) {
  // build_dup is 600 rows over 200 distinct keys, three copies each. The
  // domain admits only 1 and 2, and the duplicate copies of those two keys are
  // dropped as well.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k IN "
          "(SELECT k FROM build_dup) ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10", "11", "20"}));
  const std::string plan =
      Explain("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM build_dup)");
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan "
                      "exact_set keys=3"),
            std::string::npos)
      << plan;
  // Dynamic filter pushed straight to the build_dup scan admits only the 6
  // matching rows (3 copies each of keys 1 and 2 out of 600).
  EXPECT_NE(plan.find("FullScan: build_dup columns=1/2 (runtime filter: "
                      "exact_set keys=3"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("actual_rows=6"), std::string::npos) << plan;
}

TEST_F(HashSemiReductionSqlTest, AntiJoinKeepsTheThreeValuedNotInRules) {
  // NOT IN over a build side with no NULL key: every non-matching probe row
  // survives, and the NULL-key probe row is UNKNOWN so it drops out.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k NOT IN "
          "(SELECT k FROM build) ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"90"}));
  const std::string plan =
      Explain("SELECT p.v FROM probe p WHERE p.k NOT IN (SELECT k FROM build)");
  EXPECT_NE(plan.find("SemiReduction"), std::string::npos) << plan;
}

TEST_F(HashSemiReductionSqlTest, NotInOverANullBuildKeyStaysUnknown) {
  // A NULL anywhere in the build side makes every non-match UNKNOWN, so the
  // whole result is empty. The reduction must read the RAW build cardinality
  // and the RAW NULL-key flag, not the reduced hash table, or this query would
  // start returning rows.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k NOT IN "
          "(SELECT k FROM edge) ORDER BY p.v",
          &rows));
  EXPECT_TRUE(rows.empty());
}

TEST_F(HashSemiReductionSqlTest, NotExistsAndExistsMatchTheSameRows) {
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE EXISTS (SELECT 1 FROM build b "
          "WHERE b.k = p.k) ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10", "11", "20"}));
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE NOT EXISTS (SELECT 1 FROM build b "
          "WHERE b.k = p.k) ORDER BY p.v",
          &rows));
  // NOT EXISTS keeps the NULL-key probe row: it matches nothing, so it is not
  // the "at least one match" case either.
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"90", "99"}));
}

TEST_F(HashSemiReductionSqlTest, ResidualNeedsLaterRowsWithTheSameKey) {
  // For each key build_dup has tags 0, 1, 2. Only the later tags can
  // witness a match. The domain cap also exercises exact-key fallback.
  const std::string sub =
      "EXISTS (SELECT 1 FROM build_dup b WHERE b.k=p.k AND b.tag>=p.k) "
      "ORDER BY p.v";
  const std::string outer = "SELECT p.v FROM probe p WHERE ";
  for (size_t cap : {100U, 1U}) {
    ScopedDomainCap limit(cap);
    std::vector<Row> semi, anti;

    ASSERT_SUCCESS(Run(outer + sub, &semi));
    ASSERT_SUCCESS(Run(outer + "NOT " + sub, &anti));
    const std::string plan = Explain(outer + "NOT " + sub);

    EXPECT_EQ(Text(semi), (std::vector<std::string>{"10", "11", "20"}));
    EXPECT_EQ(Text(anti), (std::vector<std::string>{"90", "99"}));
    EXPECT_NE(plan.find("AntiHashJoin residual:"), std::string::npos) << plan;
    EXPECT_NE(plan.find(cap == 1 ? "fallback=domain_cap" : "probe_key_domain"),
              std::string::npos)
        << plan;
    EXPECT_NE(plan.find("duplicate_keys_pruned=0"), std::string::npos) << plan;
  }
}

TEST_F(HashSemiReductionSqlTest, EmptyInputsKeepTheAntiAndSemiShortcuts) {
  // An empty probe side is empty for every kind.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k IN "
          "(SELECT k FROM probe WHERE v < 0) ORDER BY p.v",
          &rows));
  EXPECT_TRUE(rows.empty());
  // An empty BUILD side: the semi join matches nothing, and the anti join
  // emits every probe row INCLUDING the NULL-key one -- `x NOT IN {}` is TRUE
  // for every x, even a NULL x. The gate declines the reduction here (there is
  // no build to shrink), so this is the plain empty-build shortcut.
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k NOT IN "
          "(SELECT k FROM build WHERE k < 0) ORDER BY p.v",
          &rows));
  EXPECT_EQ(Text(rows),
            (std::vector<std::string>{"10", "11", "20", "90", "99"}));
  const std::string plan = Explain(
      "SELECT p.v FROM probe p WHERE p.k NOT IN "
      "(SELECT k FROM build WHERE k < 0)");
  EXPECT_EQ(plan.find("SemiReduction"), std::string::npos) << plan;
  // An empty PROBE side is the one shape where the reduction has maximal value
  // and the executor reports it explicitly; see the executor-level
  // `EmptyProbeSideEmptiesTheBuild` for the `empty_probe_domain` status.
}

TEST_F(HashSemiReductionSqlTest, Int64BoundaryKeysRoundTrip) {
  // `edge` carries INT64_MIN, 0, INT64_MAX and a NULL; the domain is built over
  // the same memcomparable encoding the hash index uses, so the boundaries are
  // ordinary keys and the NULL adds no domain member.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT e.v FROM edge e WHERE e.k IN (SELECT k FROM edge) "
          "ORDER BY e.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"1", "2", "3"}));
  ASSERT_SUCCESS(
      Run("SELECT e.v FROM edge e WHERE e.k NOT IN (SELECT k FROM edge) "
          "ORDER BY e.v",
          &rows));
  EXPECT_TRUE(rows.empty());
}

TEST_F(HashSemiReductionSqlTest, UniqueIntegerProbeKeyReducesToItsOwnRows) {
  // `uniq.k` is a PRIMARY KEY, so the probe key domain is exactly the probe
  // rows: nothing to dedup, and the reduction prunes the build purely.
  std::vector<Row> rows;
  ASSERT_SUCCESS(
      Run("SELECT u.v FROM uniq u WHERE u.k IN "
          "(SELECT k FROM build) ORDER BY u.v",
          &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"0", "3", "6", "9"}));
  const std::string plan =
      Explain("SELECT u.v FROM uniq u WHERE u.k IN (SELECT k FROM build)");
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan "
                      "exact_set keys=4"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("IndexScan: uniq|uniq.k"), std::string::npos) << plan;
  EXPECT_NE(plan.find("FullScan: build columns=1/2 (runtime filter: "
                      "exact_set keys=4"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("Actual Rows: 4"), std::string::npos) << plan;
}

TEST_F(HashSemiReductionSqlTest, OuterJoinsNeverReduce) {
  // The preserved side keeps its unmatched rows, so the build cannot be cut
  // down to the probe domain: a build row outside the domain is exactly a row
  // the NULL padding has to account for. The gate excludes every outer kind.
  const std::string left =
      "SELECT p.v, b.k FROM probe p LEFT JOIN build b ON p.k = b.k "
      "ORDER BY p.v, b.k";
  const std::string plan = Explain(left);
  EXPECT_EQ(plan.find("SemiReduction"), std::string::npos) << plan;
  std::vector<Row> rows;
  ASSERT_SUCCESS(Run(left, &rows));
  // p.v=10 and 11 match build k=1, p.v=20 matches k=2, p.v=90 has no build row
  // and p.v=99 carries a NULL key that matches nothing.
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10|1", "11|1", "20|2",
                                                  "90|NULL", "99|NULL"}));
  // RIGHT OUTER is normalized to LEFT OUTER; FULL OUTER keeps both sides.
  const std::string full =
      "SELECT p.v, b.k FROM probe p FULL JOIN build b ON p.k = b.k "
      "ORDER BY p.v, b.k";
  EXPECT_EQ(Explain(full).find("SemiReduction"), std::string::npos) << full;
  ASSERT_SUCCESS(Run(full, &rows));
  // Three matched pairs (probe k=1 twice against build k=1, probe k=2 against
  // build k=2), two unmatched probe rows, and 198 build rows the probe never
  // matches -- all of which the reduction would have destroyed.
  EXPECT_EQ(rows.size(), 3U + 2U + 198U);
}

TEST_F(HashSemiReductionSqlTest,
       FilteredSubqueryKeepsItsConjunctThroughTheJoin) {
  // A subquery filter lands in a Selection BELOW the semi join (the
  // decorrelation pushes single-side conjuncts under the join), so the join
  // itself carries no residual and the reduction may engage: dropping build
  // rows the probe cannot match is still sound for an existence test. What
  // must not happen is the filter being lost.
  const std::string sql =
      "SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM build b "
      "WHERE b.pad >= 0) ORDER BY p.v";
  const std::string plan = Explain(sql);
  // The filter lives in a Selection BELOW the semi join, so it is never traded
  // away for the reduction.
  EXPECT_NE(plan.find("pad"), std::string::npos) << plan;
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan "
                      "exact_set keys=3"),
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("Selection: (build.pad >= 0)"), std::string::npos)
      << plan;
  EXPECT_NE(plan.find("rows_evaluated=2 rows_selected=2"), std::string::npos)
      << plan;
  EXPECT_NE(plan.find("FullScan: build (runtime filter: exact_set keys=3"),
            std::string::npos)
      << plan;
  std::vector<Row> rows;
  ASSERT_SUCCESS(Run(sql, &rows));
  EXPECT_EQ(Text(rows), (std::vector<std::string>{"10", "11", "20"}));
  // And a filter that removes every build row empties the semi join.
  ASSERT_SUCCESS(
      Run("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM build b "
          "WHERE b.pad < 0) ORDER BY p.v",
          &rows));
  EXPECT_TRUE(rows.empty());
}

TEST_F(HashSemiReductionSqlTest, LargeSemiAndAntiJoinKeepTheirCounts) {
  // A probe side big enough for the morsel-driven parallel scan, against a
  // BUILD side even larger. `fat` holds i % 2000 for i in 0..19999 (2000
  // distinct keys, 10 copies each) and `vast` holds the 50000 distinct keys
  // 1000..50999, so exactly half of fat's keys are live.
  //
  // At this size the memo selects the relational IR route, which owns its own
  // join construction; the hash semi reduction is a Cascades/decorrelation
  // physical contract and does not reach there (see
  // `ParallelProbeScanAgreesWithTheSerialOne` for the reduced shape over a real
  // ParallelScan probe). What this case pins is that the large shape keeps the
  // exact semi / anti counts either way.
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fat,
      database_->CreateTable(setup,
                             Schema("fat", {Column("k", ValueType::kInt64),
                                            Column("v", ValueType::kInt64)})));
  for (int64_t i = 0; i < 20000; ++i) {
    ASSERT_SUCCESS(
        fat.Insert(setup.txn_, Row({Value(i % 2000), Value(i)})).GetStatus());
  }
  ASSIGN_OR_ASSERT_FAIL(
      Table, vast,
      database_->CreateTable(setup,
                             Schema("vast", {Column("k", ValueType::kInt64)})));
  for (int64_t i = 1000; i < 51000; ++i) {
    ASSERT_SUCCESS(vast.Insert(setup.txn_, Row({Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());
  {
    std::vector<Row> analyzed;
    ASSERT_SUCCESS(Run("ANALYZE", &analyzed));
  }
  std::vector<Row> rows;
  ASSERT_SUCCESS(Run(
      "SELECT COUNT(*) FROM fat f WHERE f.k IN (SELECT k FROM vast)", &rows));
  ASSERT_EQ(rows.size(), 1U);
  // fat's k = 0..1999, vast's k = 1000..50999: the 1000 keys in [1000, 1999]
  // match, 10 copies each.
  EXPECT_EQ(rows[0][0], Value(int64_t{10000}));
  ASSERT_SUCCESS(
      Run("SELECT COUNT(*) FROM fat f WHERE f.k NOT IN (SELECT k FROM vast)",
          &rows));
  ASSERT_EQ(rows.size(), 1U);
  // The other 1000 keys match nothing, so the anti join emits them.
  EXPECT_EQ(rows[0][0], Value(int64_t{10000}));
}

TEST_F(HashSemiReductionSqlTest, ExplainShowsTheRuntimeReductionCounters) {
  // EXPLAIN ANALYZE renders the executor tree, so the runtime filter and join
  // counters are what a plan capture can assert on.
  const std::string plan =
      Explain("SELECT p.v FROM probe p WHERE p.k IN (SELECT k FROM build)");
  EXPECT_NE(plan.find("SemiHashJoin"), std::string::npos) << plan;
  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan "
                      "exact_set keys=3"),  // 1, 2, 300
            std::string::npos)
      << plan;
  EXPECT_NE(plan.find("runtime filter: exact_set keys=3"), std::string::npos)
      << plan;
  EXPECT_NE(plan.find("actual_rows=2"), std::string::npos) << plan;
}

// ---------------------------------------------------------------------------
// Plan layer: the profitability gate and the physical marker.
// ---------------------------------------------------------------------------

TEST(SemiReductionGateTest, KeptRowsFollowsTheProbeKeyDomain) {
  // Without statistics the probe row count is the honest ceiling: its distinct
  // keys cannot exceed its rows.
  EXPECT_DOUBLE_EQ(SemiReductionKeptRows(/*probe_rows=*/10, /*build_rows=*/100,
                                         /*probe_domain=*/0,
                                         /*build_domain=*/0),
                   10);
  // With statistics the build is scaled by the fraction of its key domain the
  // probe covers.
  EXPECT_DOUBLE_EQ(SemiReductionKeptRows(1000, 1000, 100, 500), 200);
  // A probe domain that covers the WHOLE build domain prunes nothing: every
  // build row is expected to survive, so the reduction has no value.
  EXPECT_DOUBLE_EQ(SemiReductionKeptRows(1000, 1000, 900, 100), 1000);
  // The estimate is a row count, never more than the build side itself.
  EXPECT_DOUBLE_EQ(SemiReductionKeptRows(10, 5, 10, 5), 5);
}

TEST(SemiReductionGateTest, OnlyAShrinkOfAMateriallyLargerBuildPays) {
  // A probe side that is not smaller than the build cannot shrink it.
  EXPECT_FALSE(SemiReductionIsProfitable(/*probe_rows=*/100, /*build_rows=*/100,
                                         3, 100));
  EXPECT_FALSE(SemiReductionIsProfitable(0, 100, 0, 100));
  // An empty build side has nothing to shrink.
  EXPECT_FALSE(SemiReductionIsProfitable(5, 0, 3, 0));
  // Halving is not enough on its own: the absolute floor keeps tiny inputs on
  // the plain pipeline, where the bookkeeping would not pay for itself.
  EXPECT_FALSE(SemiReductionIsProfitable(40, 60, 30, 60));
  // 5 probe rows over a 200-row build: 197 rows go away, so it pays.
  EXPECT_TRUE(SemiReductionIsProfitable(5, 200, 3, 200));
  // The probe domain covers the whole build key domain, so nothing is pruned.
  EXPECT_FALSE(SemiReductionIsProfitable(5, 200, 200, 200));
}

TEST(SemiReductionGateTest, MissingStatisticsOnlyMakeTheEstimateCoarser) {
  const Plan left = std::make_shared<ValuesPlan>(
      Schema("l", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})})});
  const Plan right = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})})});
  const std::vector<ColumnName> key = {ColumnName("l", "k")};
  // A one-row probe never dominates a one-row build, whatever the statistics.
  EXPECT_FALSE(SemiReductionProfitable(left, {ColumnName("l", "k")}, right,
                                       {ColumnName("r", "k")}));
  // A null plan is a hard no rather than a guess.
  EXPECT_FALSE(SemiReductionProfitable(left, key, nullptr, key));
  // Small ValuesPlan (<= 1024 rows) now collects exact column statistics; an
  // unmeasured scan or unknown column still reports 0 ("no information").
  const Schema unmeasured_schema("u", {Column("k", ValueType::kInt64)});
  const Table unmeasured_table(unmeasured_schema, 1);
  const Plan unmeasured = std::make_shared<FullScanPlan>(
      unmeasured_table, TableStatistics(unmeasured_schema));
  EXPECT_DOUBLE_EQ(JoinKeyDomainEstimate(left, ColumnName("l", "k")), 1.0);
  EXPECT_DOUBLE_EQ(JoinKeyDomainEstimate(unmeasured, ColumnName("u", "k")),
                   0.0);
  EXPECT_DOUBLE_EQ(JoinKeyDomainEstimate(left, ColumnName("l", "nope")), 0.0);
  EXPECT_DOUBLE_EQ(JoinKeyDomainEstimate(nullptr, key), 0.0);
}

TEST(SemiReductionGateTest, MarkerIsOffByDefault) {
  // A hand-built ProductPlan never has the marker unless a rule sets it, so the
  // executor's plain path is what every other caller gets.
  const Plan left = std::make_shared<ValuesPlan>(
      Schema("l", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})})});
  const Plan right = std::make_shared<ValuesPlan>(
      Schema("r", {Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(int64_t{1})})});
  const auto semi = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "k")}, right,
      std::vector<ColumnName>{ColumnName("r", "k")}, SemiJoinKind());
  EXPECT_FALSE(semi->PrefersSemiReduction());
  EXPECT_EQ(semi->ToString().find("semi_reduction"), std::string::npos);
  semi->PreferSemiReduction();
  EXPECT_TRUE(semi->PrefersSemiReduction());
  EXPECT_NE(semi->ToString().find("semi_reduction"), std::string::npos);
  // The dynamic filter marker is independent: setting one never sets the other.
  const auto inner = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("l", "k")}, right,
      std::vector<ColumnName>{ColumnName("r", "k")}, HashJoinMode::kInMemory,
      std::nullopt);
  inner->PreferSemiReduction();
  EXPECT_TRUE(inner->PrefersSemiReduction());
  EXPECT_FALSE(inner->PrefersDynamicFilter());
  inner->PreferDynamicFilter(/*build_left=*/true);
  EXPECT_TRUE(inner->PrefersDynamicFilter());
  EXPECT_TRUE(inner->PrefersSemiReduction());
}

TEST(LookupJoinTest, MissingSecondRangeColumnFailsClosed) {
  auto db_or = Database::Create("lookup_missing_bound_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  TransactionContext ctx = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, right_tbl,
      db->CreateTable(ctx, Schema("r", {Column("k", ValueType::kInt64)})));
  ASSERT_SUCCESS(db->CreateIndex(ctx, "r", IndexSchema("r_k_idx", {0})));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right_ref, ctx.GetTable("r"));
  for (int64_t k = 1; k <= 10; ++k) {
    ASSERT_SUCCESS(right_ref->Insert(ctx.txn_, Row({Value(k)})).GetStatus());
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, right_ro, ro.GetTable("r"));
  ASSERT_EQ(right_ro->IndexCount(), 1U);
  // Left row has only 1 column (lo=2), but second_range_column=1 (hi) is
  // out of range -> must fail closed with kInvalidArgument, not emit rows.
  auto join = std::make_shared<LookupJoin>(
      ro.txn_,
      std::make_shared<ConstantExecutor>(
          std::vector<Row>{Row({Value(int64_t{2})})}),
      std::vector<slot_t>{0}, *right_ro, right_ro->GetIndex(0),
      std::vector<slot_t>{0}, /*range_position=*/0,
      BinaryOperation::kGreaterThan, /*second_range_column=*/1,
      BinaryOperation::kLessThan);

  const std::vector<Row> rows = Drain(join.get());

  EXPECT_TRUE(rows.empty());
  EXPECT_EQ(join->GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST_F(HashSemiReductionSqlTest,
       GroupedCountOverUncompactedTablePreservesDynamicFilter) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, created,
      database_->CreateTable(
          setup, Schema("uncompacted", {Column("k", ValueType::kInt64),
                                        Column("pad", ValueType::kInt64)})));
  for (int64_t key = 0; key < 200; ++key) {
    ASSERT_SUCCESS(
        created.Insert(setup.txn_, Row({Value(key), Value(key)})).GetStatus());
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());
  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, build_tbl,
                        ro.GetTable("uncompacted"));
  ASSERT_FALSE(
      relational_detail::SnapshotRowCount(*build_tbl, ro.txn_).has_value());
  const Schema ls("p", {Column("k", ValueType::kInt64)});
  Plan left = std::make_shared<ValuesPlan>(
      ls, std::vector<Row>{Row({Value(int64_t{0})}), Row({Value(int64_t{1})}),
                           Row({Value(int64_t{2})})});
  Plan scan = std::make_shared<FullScanPlan>(
      *build_tbl, TableStatistics(build_tbl->GetSchema()));
  AggregatePayload payload{
      .group_keys = {{"k", ColumnValueExp(ColumnName("uncompacted", "k"))}},
      .aggregates = {{"cnt", AggregateExpressionExp(AggregationType::kCount,
                                                    Expression{})}},
  };
  Plan right = std::make_shared<HashAggregatePlan>(scan, std::move(payload));
  auto join = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("p", "k")}, right,
      std::vector<ColumnName>{right->GetSchema().GetColumn(0).Name()},
      JoinKind::kLeftOuter);
  join->PreferDynamicFilter(/*build_left=*/true);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(join, ro, opts));
  std::vector<Row> rows = Drain(exec.get());
  ASSERT_SUCCESS(exec->GetStatus());
  std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  std::ostringstream explain;
  exec->Dump(explain, 0);
  const std::string plan = explain.str();

  EXPECT_NE(plan.find("DynamicFilter build_side=left published=scan"),
            std::string::npos)
      << plan;
  EXPECT_EQ(plan.find("no_probe_target"), std::string::npos) << plan;
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(int64_t{0}));
  EXPECT_EQ(rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(rows[2][0], Value(int64_t{2}));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       DistinctCountAndExtremeLetTheDynamicFilterReachTheGroupedScan) {
  struct Case {
    AggregationType type;
    bool reaches_scan;
    int64_t per_group;
  };
  // COUNT/MAX(DISTINCT tag) cannot fail for a discarded group (COUNT is
  // bounded by the scan's row count); SUM(DISTINCT tag) can overflow, so the
  // filter must stop at the aggregate.
  const std::vector<Case> cases = {{AggregationType::kCount, true, 3},
                                   {AggregationType::kMax, true, 2},
                                   {AggregationType::kSum, false, 3}};
  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, dup, ro.GetTable("build_dup"));
  const Schema ls("p", {Column("k", ValueType::kInt64)});
  const std::vector<Row> probe_keys = {
      Row({Value(int64_t{0})}), Row({Value(int64_t{1})}),
      Row({Value(int64_t{2})}), Row({Value(int64_t{500})})};

  for (const Case& c : cases) {
    SCOPED_TRACE(static_cast<int>(c.type));
    Plan scan =
        std::make_shared<FullScanPlan>(*dup, TableStatistics(dup->GetSchema()));
    AggregatePayload payload{
        .group_keys = {{"k", ColumnValueExp(ColumnName("build_dup", "k"))}},
        .aggregates = {
            {"agg", AggregateExpressionExp(
                        c.type, ColumnValueExp(ColumnName("build_dup", "tag")),
                        /*distinct=*/true)}},
    };
    Plan right = std::make_shared<HashAggregatePlan>(scan, std::move(payload));
    auto join = std::make_shared<ProductPlan>(
        std::make_shared<ValuesPlan>(ls, probe_keys),
        std::vector<ColumnName>{ColumnName("p", "k")}, right,
        std::vector<ColumnName>{right->GetSchema().GetColumn(0).Name()},
        JoinKind::kLeftOuter);
    join->PreferDynamicFilter(/*build_left=*/true);
    PipelineLoweringOptions opts;
    opts.capture_explain = true;

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(join, ro, opts));
    std::vector<Row> rows = Drain(exec.get());
    ASSERT_SUCCESS(exec->GetStatus());
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    std::ostringstream explain;
    exec->Dump(explain, 0);
    const std::string plan = explain.str();

    EXPECT_EQ(plan.find("runtime filter:") != std::string::npos, c.reaches_scan)
        << plan;
    EXPECT_EQ(plan.find("no_probe_target") == std::string::npos, c.reaches_scan)
        << plan;
    ASSERT_EQ(rows.size(), 4U);
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(rows[i][0], Value(static_cast<int64_t>(i)));
      EXPECT_EQ(rows[i][2], Value(c.per_group));
    }
    EXPECT_EQ(rows[3][0], Value(int64_t{500}));
    EXPECT_TRUE(rows[3][2].IsNull());
  }
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest, DistinctCountGroupsJoinedByKeyKeepExactRows) {
  // The TPC-H Q21 `only_late` shape: a COUNT(DISTINCT) group filtered by
  // HAVING and joined on its key, plus the shapes where pruning groups
  // before the join would change the answer.
  const auto run = [&](std::string_view sql) {
    std::vector<Row> rows;
    EXPECT_SUCCESS(Run(sql, &rows));
    return Text(rows);
  };
  const std::string grouped =
      "(SELECT k, COUNT(DISTINCT tag) AS c FROM build_dup GROUP BY k)";

  const auto having = run(
      "SELECT p.v, d.c FROM probe p JOIN (SELECT k, COUNT(DISTINCT tag) AS c "
      "FROM build_dup GROUP BY k HAVING COUNT(DISTINCT tag) = 3) d "
      "ON p.k = d.k ORDER BY p.v");
  const auto multi_key = run(
      "SELECT p.v, d.c FROM probe p JOIN (SELECT k, pad, COUNT(DISTINCT pad) "
      "AS c FROM build GROUP BY k, pad) d ON p.k = d.k AND p.k = d.pad "
      "ORDER BY p.v");
  const auto limited = run(
      "SELECT p.v, d.c FROM probe p JOIN (SELECT k, COUNT(DISTINCT tag) AS c "
      "FROM build_dup GROUP BY k ORDER BY k LIMIT 2) d ON p.k = d.k "
      "ORDER BY p.v");
  const auto preserved = run("SELECT COUNT(*), SUM(d.c) FROM " + grouped +
                             " d LEFT JOIN probe p ON p.k = d.k");
  const auto scalar =
      run("SELECT p.v FROM probe p JOIN (SELECT COUNT(DISTINCT tag) AS c FROM "
          "build_dup) d ON p.k = d.c - 2 ORDER BY p.v");
  const auto rollup = run(
      "SELECT p.v, d.c FROM probe p JOIN (SELECT k, COUNT(DISTINCT tag) AS c "
      "FROM build_dup GROUP BY ROLLUP(k)) d ON p.k = d.k ORDER BY p.v");
  const auto null_safe =
      run("SELECT s.v, d.c FROM small s JOIN (SELECT k, COUNT(DISTINCT v) AS c "
          "FROM probe GROUP BY k) d ON s.k IS NOT DISTINCT FROM d.k "
          "ORDER BY s.v");
  const auto shared = run("WITH g AS " + grouped +
                          " SELECT (SELECT COUNT(*) FROM g), p.v FROM probe p "
                          "JOIN g ON p.k = g.k ORDER BY p.v");

  EXPECT_EQ(having, (std::vector<std::string>{"10|3", "11|3", "20|3"}));
  EXPECT_EQ(multi_key, (std::vector<std::string>{"10|1", "11|1", "20|1"}));
  // LIMIT 2 keeps groups 0 and 1 only; filtering first would also keep 2.
  EXPECT_EQ(limited, (std::vector<std::string>{"10|3", "11|3"}));
  // The preserved side keeps all 200 groups (key 1 twice).
  EXPECT_EQ(preserved, (std::vector<std::string>{"201|603"}));
  EXPECT_EQ(scalar, (std::vector<std::string>{"10", "11"}));
  // ROLLUP's grand total has a NULL key and joins nothing.
  EXPECT_EQ(rollup, (std::vector<std::string>{"10|3", "11|3", "20|3"}));
  // The NULL group joins the NULL key under IS NOT DISTINCT FROM.
  EXPECT_EQ(null_safe,
            (std::vector<std::string>{"10|2", "11|2", "20|1", "90|1", "99|1"}));
  // The other reader of the shared CTE still sees every group.
  EXPECT_EQ(shared, (std::vector<std::string>{"200|10", "200|11", "200|20"}));
}

TEST_F(HashSemiReductionSqlTest,
       CompositeKeyDynamicFilterKeepsLSTableScanAndExactParity) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fact,
      database_->CreateTable(
          setup, Schema("fact2", {Column("k1", ValueType::kInt64),
                                  Column("k2", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)})));
  for (int64_t i = 0; i < 9000; ++i) {
    ASSERT_SUCCESS(fact.Insert(setup.txn_, Row({Value(i % 20),
                                                Value((i * 7) % 15), Value(i)}))
                       .GetStatus());
  }
  ASSERT_SUCCESS(
      fact.Insert(setup.txn_, Row({Value{}, Value(int64_t{3}), Value(999)}))
          .GetStatus());
  ASSERT_SUCCESS(
      fact.Insert(setup.txn_, Row({Value(int64_t{1}), Value{}, Value(1000)}))
          .GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ro.txn_.SweepCommittedVersionChains();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl, ro.GetTable("fact2"));
  const Schema dim_schema("dim2", {Column("k1", ValueType::kInt64),
                                   Column("k2", ValueType::kInt64)});
  const std::vector<Row> dim_rows{
      Row({Value(int64_t{1}), Value(int64_t{7})}),
      Row({Value(int64_t{2}), Value(int64_t{3})}),
      Row({Value{}, Value(int64_t{3})}),
  };
  TableStatistics stats(fact_tbl->GetSchema());
  ASSERT_SUCCESS(stats.Update(ro.txn_, *fact_tbl));
  ro.txn_.SweepCommittedVersionChains();
  Plan left = std::make_shared<FullScanPlan>(*fact_tbl, stats);
  Plan right = std::make_shared<ValuesPlan>(dim_schema, dim_rows);
  auto join = std::make_shared<ProductPlan>(
      left,
      std::vector<ColumnName>{ColumnName("fact2", "k1"),
                              ColumnName("fact2", "k2")},
      right,
      std::vector<ColumnName>{ColumnName("dim2", "k1"),
                              ColumnName("dim2", "k2")},
      JoinKind::kInner);
  join->PreferDynamicFilter(/*build_left=*/false);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(join, ro, opts));
  std::vector<Row> rows = Drain(exec.get());
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream explain;
  exec->Dump(explain, 0);
  const std::string plan = explain.str();

  std::vector<int64_t> got_v;
  got_v.reserve(rows.size());
  for (const Row& r : rows) {
    got_v.push_back(r[2].AsInt64());
  }
  std::sort(got_v.begin(), got_v.end());
  std::vector<int64_t> want_v;
  for (int64_t i = 0; i < 9000; ++i) {
    const int64_t k1 = i % 20;
    const int64_t k2 = (i * 7) % 15;
    if ((k1 == 1 && k2 == 7) || (k1 == 2 && k2 == 3)) {
      want_v.push_back(i);
    }
  }
  EXPECT_EQ(got_v, want_v);
  EXPECT_NE(fact_tbl->GetLSTableStore(), nullptr);
  EXPECT_NE(plan.find("tuple("), std::string::npos) << plan;
  EXPECT_NE(plan.find("ranges=lstable"), std::string::npos) << plan;

  // All-NULL build side still opens the probe scan, publishes
  // tuple(reject_all), keeps ranges=lstable, and prunes every probe row.
  Plan null_right = std::make_shared<ValuesPlan>(
      dim_schema, std::vector<Row>{Row({Value{}, Value(int64_t{3})})});
  auto null_join = std::make_shared<ProductPlan>(
      left,
      std::vector<ColumnName>{ColumnName("fact2", "k1"),
                              ColumnName("fact2", "k2")},
      null_right,
      std::vector<ColumnName>{ColumnName("dim2", "k1"),
                              ColumnName("dim2", "k2")},
      JoinKind::kInner);
  null_join->PreferDynamicFilter(/*build_left=*/false);
  ASSIGN_OR_ASSERT_FAIL(Executor, null_exec,
                        PipelineLowering::LowerToExecutor(null_join, ro, opts));
  EXPECT_TRUE(Drain(null_exec.get()).empty());
  ASSERT_SUCCESS(null_exec->GetStatus());
  std::ostringstream null_explain;
  null_exec->Dump(null_explain, 0);
  EXPECT_NE(null_explain.str().find("tuple(reject_all"), std::string::npos)
      << null_explain.str();
  EXPECT_NE(null_explain.str().find("ranges=lstable"), std::string::npos)
      << null_explain.str();
  EXPECT_NE(null_explain.str().find("actual_probe_rows=0"), std::string::npos)
      << null_explain.str();

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       DistinctPropagatesScanOriginAndPushesDynamicFilter) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fact,
      database_->CreateTable(
          setup, Schema("dist_fact", {Column("k", ValueType::kInt64),
                                      Column("s", ValueType::kVarChar),
                                      Column("v", ValueType::kInt64)})));
  for (int64_t k = 0; k < 200; ++k) {
    const std::string tag = "tag_" + std::to_string(k);
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(k), Value(tag.c_str()), Value(k)}))
            .GetStatus());
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(k), Value(tag.c_str()), Value(k)}))
            .GetStatus());
    ASSERT_SUCCESS(fact.Insert(setup.txn_, Row({Value(k), Value(tag.c_str()),
                                                Value(k + 1000)}))
                       .GetStatus());
  }
  ASSERT_SUCCESS(
      fact.Insert(setup.txn_, Row({Value{}, Value("null_k"), Value(1)}))
          .GetStatus());
  ASSERT_SUCCESS(
      fact.Insert(setup.txn_, Row({Value(int64_t{3}), Value("tag_3"), Value{}}))
          .GetStatus());
  ASSERT_SUCCESS(
      fact.Insert(setup.txn_, Row({Value(int64_t{3}), Value("tag_3"), Value{}}))
          .GetStatus());
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "dist_fact"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl,
                        ro.GetTable("dist_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_stats,
                        ro.GetStats("dist_fact"));
  Plan scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_stats);
  Plan distinct = std::make_shared<DistinctPlan>(scan);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  const Schema ls("dim", {Column("k", ValueType::kInt64)});
  Plan left = std::make_shared<ValuesPlan>(
      ls, std::vector<Row>{Row({Value(int64_t{3})}), Row({Value(int64_t{7})}),
                           Row({Value{}})});
  auto int_join = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("dim", "k")}, distinct,
      std::vector<ColumnName>{ColumnName("dist_fact", "k")}, JoinKind::kInner);
  int_join->PreferDynamicFilter(/*build_left=*/true);
  ASSIGN_OR_ASSERT_FAIL(Executor, int_exec,
                        PipelineLowering::LowerToExecutor(int_join, ro, opts));
  std::vector<Row> int_rows = Drain(int_exec.get());
  ASSERT_SUCCESS(int_exec->GetStatus());
  std::ostringstream int_exp;
  int_exec->Dump(int_exp, 0);

  const Schema sls("sdim", {Column("s", ValueType::kVarChar)});
  Plan sleft = std::make_shared<ValuesPlan>(
      sls, std::vector<Row>{Row({Value("tag_7")}), Row({Value("TAG_7")})});
  auto str_join = std::make_shared<ProductPlan>(
      sleft, std::vector<ColumnName>{ColumnName("sdim", "s")}, distinct,
      std::vector<ColumnName>{ColumnName("dist_fact", "s")}, JoinKind::kInner);
  str_join->PreferDynamicFilter(/*build_left=*/true);
  ASSIGN_OR_ASSERT_FAIL(Executor, str_exec,
                        PipelineLowering::LowerToExecutor(str_join, ro, opts));
  std::vector<Row> str_rows = Drain(str_exec.get());
  ASSERT_SUCCESS(str_exec->GetStatus());
  std::ostringstream str_exp;
  str_exec->Dump(str_exp, 0);

  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(
        int_exp.str().find("DynamicFilter build_side=left published=scan"),
        std::string::npos)
        << int_exp.str();
  }
  EXPECT_EQ(int_exp.str().find("no_probe_target"), std::string::npos)
      << int_exp.str();
  std::vector<std::string> int_text = Text(int_rows);
  std::sort(int_text.begin(), int_text.end());
  EXPECT_EQ(int_text,
            (std::vector<std::string>{
                "3|3|\"tag_3\"|1003", "3|3|\"tag_3\"|3", "3|3|\"tag_3\"|NULL",
                "7|7|\"tag_7\"|1007", "7|7|\"tag_7\"|7"}));
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(
        str_exp.str().find("DynamicFilter build_side=left published=scan"),
        std::string::npos)
        << str_exp.str();
  }
  EXPECT_EQ(str_exp.str().find("no_probe_target"), std::string::npos)
      << str_exp.str();
  std::vector<std::string> str_text = Text(str_rows);
  std::sort(str_text.begin(), str_text.end());
  EXPECT_EQ(str_text, (std::vector<std::string>{"\"tag_7\"|7|\"tag_7\"|1007",
                                                "\"tag_7\"|7|\"tag_7\"|7"}));
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       DistinctSkipsScanOriginForUnsafeShapesAndCollations) {
  TransactionContext setup = database_->BeginContext();
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  Column u_col("u", ValueType::kInt64);
  u_col.SetUnsigned(true);
  const Schema sc("dist_guard",
                  {Column("k", ValueType::kInt64), ci_col, bin_col,
                   Column("d", ValueType::kDouble), u_col});
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, database_->CreateTable(setup, sc));
  ASSERT_SUCCESS(tbl.Insert(setup.txn_, Row({Value(int64_t{1}), Value("Foo"),
                                             Value("Foo"), Value(-0.0),
                                             Value(int64_t{5}).WithUnsigned()}))
                     .GetStatus());
  ASSERT_SUCCESS(tbl.Insert(setup.txn_,
                            Row({Value(int64_t{1}), Value("foo"), Value("Foo"),
                                 Value(0.0), Value(int64_t{5}).WithUnsigned()}))
                     .GetStatus());
  ASSERT_SUCCESS(
      tbl.Insert(setup.txn_,
                 Row({Value(int64_t{2}), Value("Bar"), Value("Bar"),
                      Value(std::numeric_limits<double>::quiet_NaN()),
                      Value(int64_t{6}).WithUnsigned()}))
          .GetStatus());
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_ptr,
                        ro.GetTable("dist_guard"));
  Plan scan = std::make_shared<FullScanPlan>(*tbl_ptr, TableStatistics(sc));
  Plan full_dist = std::make_shared<DistinctPlan>(scan);
  Plan dist_on = std::make_shared<DistinctPlan>(
      scan,
      std::vector<Expression>{ColumnValueExp(ColumnName("dist_guard", "k"))});
  Plan lim_below =
      std::make_shared<DistinctPlan>(std::make_shared<LimitPlan>(scan, 2, 0));
  Plan lim_above = std::make_shared<LimitPlan>(full_dist, 2, 0);

  auto lower_origin = [&](const Plan& p) {
    PipelineGraph g;
    LoweredStream s;
    EXPECT_EQ(PipelineLowering::LowerNode(p, ro, HighBinder{}, &g, &s),
              Status::kSuccess);
    return s.scan_origin;
  };
  const auto full_origin = lower_origin(full_dist);
  const auto on_origin = lower_origin(dist_on);
  const auto below_origin = lower_origin(lim_below);
  const auto above_origin = lower_origin(lim_above);

  const Schema dls("ddim", {Column("d", ValueType::kDouble)});
  Plan dleft = std::make_shared<ValuesPlan>(
      dls,
      std::vector<Row>{Row({Value(0.0)}),
                       Row({Value(std::numeric_limits<double>::quiet_NaN())})});
  auto djoin = std::make_shared<ProductPlan>(
      dleft, std::vector<ColumnName>{ColumnName("ddim", "d")}, full_dist,
      std::vector<ColumnName>{ColumnName("dist_guard", "d")}, JoinKind::kInner);
  djoin->PreferDynamicFilter(/*build_left=*/true);
  ASSIGN_OR_ASSERT_FAIL(Executor, dexec,
                        PipelineLowering::LowerToExecutor(djoin, ro));
  const std::vector<Row> drows = Drain(dexec.get());
  ASSERT_SUCCESS(dexec->GetStatus());

  ASSERT_TRUE(full_origin.has_value());
  ASSERT_EQ(full_origin->size(), 5U);
  EXPECT_FALSE((*full_origin)[0].empty());
  EXPECT_TRUE((*full_origin)[1].empty());
  EXPECT_FALSE((*full_origin)[2].empty());
  EXPECT_TRUE((*full_origin)[3].empty());
  EXPECT_TRUE((*full_origin)[4].empty());
  EXPECT_FALSE(on_origin.has_value());
  EXPECT_FALSE(below_origin.has_value());
  EXPECT_FALSE(above_origin.has_value());
  EXPECT_EQ(drows.size(), 1U);
  EXPECT_DOUBLE_EQ(drows[0][4].AsDouble(), 0.0);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       L1bWaveBoundarySkipsSubtreeInsideDynamicFilterProbe) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fact,
      database_->CreateTable(
          setup, Schema("l1b_fact", {Column("k", ValueType::kInt64),
                                     Column("s", ValueType::kInt64)})));
  for (int64_t k = 0; k < 400; ++k) {
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(k), Value(k % 3)})).GetStatus());
    ASSERT_SUCCESS(fact.Insert(setup.txn_, Row({Value(k), Value((k + 1) % 3)}))
                       .GetStatus());
  }
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "l1b_fact"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, fact_tbl,
                        ro.GetTable("l1b_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, fact_stats,
                        ro.GetStats("l1b_fact"));
  auto make_agg_over_distinct = [&]() -> Plan {
    Plan scan = std::make_shared<FullScanPlan>(*fact_tbl, *fact_stats);
    Plan distinct = std::make_shared<DistinctPlan>(scan);
    AggregatePayload payload{
        .group_keys = {{"k", ColumnValueExp(ColumnName("l1b_fact", "k"))}},
        .aggregates = {{"cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      ColumnValueExp(ColumnName(
                                                          "l1b_fact", "s")))}},
        .estimated_groups = 400.0,
    };
    return std::make_shared<HashAggregatePlan>(distinct, std::move(payload));
  };
  const Schema ls("dim", {Column("k", ValueType::kInt64)});
  Plan small = std::make_shared<ValuesPlan>(
      ls, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})});
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  Plan right_probe = make_agg_over_distinct();
  auto build_left_join = std::make_shared<ProductPlan>(
      small, std::vector<ColumnName>{ColumnName("dim", "k")}, right_probe,
      std::vector<ColumnName>{right_probe->GetSchema().GetColumn(0).Name()},
      JoinKind::kInner);
  build_left_join->PreferDynamicFilter(/*build_left=*/true);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_bl,
      PipelineLowering::LowerToExecutor(build_left_join, ro, opts));
  const std::vector<Row> rows_bl = Drain(exec_bl.get());
  ASSERT_SUCCESS(exec_bl->GetStatus());
  std::ostringstream exp_bl;
  exec_bl->Dump(exp_bl, 0);

  Plan left_probe = make_agg_over_distinct();
  auto build_right_join = std::make_shared<ProductPlan>(
      left_probe,
      std::vector<ColumnName>{left_probe->GetSchema().GetColumn(0).Name()},
      small, std::vector<ColumnName>{ColumnName("dim", "k")}, JoinKind::kInner);
  build_right_join->PreferDynamicFilter(/*build_left=*/false);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_br,
      PipelineLowering::LowerToExecutor(build_right_join, ro, opts));
  const std::vector<Row> rows_br = Drain(exec_br.get());
  ASSERT_SUCCESS(exec_br->GetStatus());
  std::ostringstream exp_br;
  exec_br->Dump(exp_br, 0);

  Plan build_breaker = make_agg_over_distinct();
  auto df_from_breaker = std::make_shared<ProductPlan>(
      small, std::vector<ColumnName>{ColumnName("dim", "k")}, build_breaker,
      std::vector<ColumnName>{build_breaker->GetSchema().GetColumn(0).Name()},
      JoinKind::kInner);
  df_from_breaker->PreferDynamicFilter(/*build_left=*/false);
  ASSIGN_OR_ASSERT_FAIL(
      Executor, exec_bb,
      PipelineLowering::LowerToExecutor(df_from_breaker, ro, opts));
  const std::vector<Row> rows_bb = Drain(exec_bb.get());
  ASSERT_SUCCESS(exec_bb->GetStatus());

  EXPECT_EQ(dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_bl.get()),
            nullptr);
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(exp_bl.str().find("DynamicFilter build_side=left published=scan"),
              std::string::npos)
        << exp_bl.str();
  }
  EXPECT_EQ(exp_bl.str().find("no_probe_target"), std::string::npos)
      << exp_bl.str();
  EXPECT_EQ(rows_bl.size(), 2U);
  EXPECT_EQ(dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_br.get()),
            nullptr);
  if (!ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    EXPECT_NE(
        exp_br.str().find("DynamicFilter build_side=right published=scan"),
        std::string::npos)
        << exp_br.str();
  }
  EXPECT_EQ(exp_br.str().find("no_probe_target"), std::string::npos)
      << exp_br.str();
  EXPECT_EQ(rows_br.size(), 2U);
  EXPECT_NE(dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_bb.get()),
            nullptr);
  EXPECT_EQ(rows_bb.size(), 2U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       L1bWaveReoptPreservesJoinCardinalityWhenNotDiverged) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, ta,
      database_->CreateTable(setup,
                             Schema("ce_a", {Column("k", ValueType::kInt64),
                                             Column("v", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, tb,
      database_->CreateTable(setup,
                             Schema("ce_b", {Column("k", ValueType::kInt64),
                                             Column("w", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, tc,
      database_->CreateTable(setup,
                             Schema("ce_c", {Column("k", ValueType::kInt64),
                                             Column("z", ValueType::kInt64)})));
  for (int64_t i = 0; i < 200; ++i) {
    ASSERT_SUCCESS(
        ta.Insert(setup.txn_, Row({Value(i), Value(i)})).GetStatus());
  }
  for (int64_t i = 0; i < 500; ++i) {
    ASSERT_SUCCESS(
        tb.Insert(setup.txn_, Row({Value(i), Value(i * 2)})).GetStatus());
  }
  for (int64_t i = 0; i < 400; ++i) {
    ASSERT_SUCCESS(
        tc.Insert(setup.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
  }
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "ce_a"));
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "ce_b"));
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "ce_c"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pa, ro.GetTable("ce_a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pb, ro.GetTable("ce_b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pc, ro.GetTable("ce_c"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sa,
                        ro.GetStats("ce_a"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sb,
                        ro.GetStats("ce_b"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sc,
                        ro.GetStats("ce_c"));
  Plan scan_a = std::make_shared<FullScanPlan>(*pa, *sa);
  AggregatePayload p1{
      .group_keys = {{"k", ColumnValueExp(ColumnName("ce_a", "k"))}},
      .aggregates = {{"cnt", AggregateExpressionExp(AggregationType::kCount,
                                                    Expression{})}},
      .estimated_groups = 180.0,
  };
  Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
  Plan scan_b = std::make_shared<FullScanPlan>(*pb, *sb);
  Plan scan_c = std::make_shared<FullScanPlan>(*pc, *sc);
  auto j1 = std::make_shared<ProductPlan>(
      wave1, std::vector<ColumnName>{wave1->GetSchema().GetColumn(0).Name()},
      scan_b, std::vector<ColumnName>{ColumnName("ce_b", "k")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  j1->ApplyJoinCardinality(15, std::nullopt, std::nullopt, false, false);
  auto j2 = std::make_shared<ProductPlan>(
      j1, std::vector<ColumnName>{ColumnName("ce_b", "k")}, scan_c,
      std::vector<ColumnName>{ColumnName("ce_c", "k")}, HashJoinMode::kInMemory,
      JoinKind::kInner);
  j2->ApplyJoinCardinality(12, std::nullopt, std::nullopt, false, false);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(j2, ro, opts));
  auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
  ASSERT_NE(l1b, nullptr);
  const std::vector<Row> rows = Drain(exec.get());
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream exp;
  exec->Dump(exp, 0);
  const std::string dump = exp.str();

  auto loj = std::make_shared<ProductPlan>(
      scan_b, std::vector<ColumnName>{ColumnName("ce_b", "k")}, wave1,
      std::vector<ColumnName>{wave1->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kLeftOuter);
  loj->ApplyJoinCardinality(500, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, lexec,
                        PipelineLowering::LowerToExecutor(loj, ro, opts));
  auto* ll1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(lexec.get());
  ASSERT_NE(ll1b, nullptr);
  const std::vector<Row> lrows = Drain(lexec.get());
  ASSERT_SUCCESS(lexec->GetStatus());
  std::ostringstream lexp;
  lexec->Dump(lexp, 0);
  const std::string ldump = lexp.str();

  EXPECT_EQ(rows.size(), 200U);
  EXPECT_EQ(l1b->LastStats().triggered, 0U);
  EXPECT_NE(dump.find("rows_est=15 "), std::string::npos) << dump;
  EXPECT_NE(dump.find("rows_est=12 "), std::string::npos) << dump;
  EXPECT_EQ(dump.find("rows_est=100000"), std::string::npos) << dump;
  EXPECT_EQ(dump.find("rows_est=40000000"), std::string::npos) << dump;
  EXPECT_EQ(lrows.size(), 500U);
  EXPECT_EQ(ll1b->LastStats().triggered, 0U);
  EXPECT_NE(ldump.find("rows_est=500 "), std::string::npos) << ldump;
  EXPECT_EQ(ldump.find("rows_est=100000"), std::string::npos) << ldump;
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       L1bWaveReoptScalesJoinCardinalityAndBoundsAggWhenDiverged) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fact,
      database_->CreateTable(
          setup, Schema("df_fact", {Column("k", ValueType::kInt64),
                                    Column("g", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, keys,
      database_->CreateTable(
          setup, Schema("df_keys", {Column("k", ValueType::kInt64)})));
  for (int64_t i = 0; i < 400; ++i) {
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(i), Value(i % 5), Value(i)}))
            .GetStatus());
  }
  for (int64_t i = 0; i < 80; ++i) {
    ASSERT_SUCCESS(keys.Insert(setup.txn_, Row({Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "df_fact"));
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "df_keys"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pf, ro.GetTable("df_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pk, ro.GetTable("df_keys"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sf,
                        ro.GetStats("df_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sk,
                        ro.GetStats("df_keys"));
  auto make_wave1 = [&](double est_groups, bool empty_filter) -> Plan {
    Plan scan_k = std::make_shared<FullScanPlan>(*pk, *sk);
    if (empty_filter) {
      Expression pred = BinaryExpressionExp(
          ColumnValueExp(ColumnName("df_keys", "k")),
          BinaryOperation::kLessThan, ConstantValueExp(Value(int64_t{0})));
      scan_k = std::make_shared<SelectionPlan>(scan_k, pred, *sk);
    }
    AggregatePayload p1{
        .group_keys = {{"k", ColumnValueExp(ColumnName("df_keys", "k"))}},
        .aggregates = {{"cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      Expression{})}},
        .estimated_groups = est_groups,
    };
    return std::make_shared<HashAggregatePlan>(scan_k, std::move(p1));
  };
  Plan scan_f = std::make_shared<FullScanPlan>(*pf, *sf);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  Plan w_up = make_wave1(/*est_groups=*/1.0, /*empty_filter=*/false);
  auto semi = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_up,
      std::vector<ColumnName>{w_up->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  semi->ApplyJoinCardinality(2, std::nullopt, std::nullopt, false, false);
  AggregatePayload outer_p{
      .group_keys = {{"g", ColumnValueExp(ColumnName("df_fact", "g"))}},
      .aggregates = {
          {"c", AggregateExpressionExp(AggregationType::kCount, Expression{})}},
      .estimated_groups = 2.0,
  };
  Plan root_semi =
      std::make_shared<HashAggregatePlan>(semi, std::move(outer_p));
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_semi,
                        PipelineLowering::LowerToExecutor(root_semi, ro, opts));
  auto* l1b_semi = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_semi.get());
  ASSERT_NE(l1b_semi, nullptr);
  const std::vector<Row> rows_semi = Drain(exec_semi.get());
  ASSERT_SUCCESS(exec_semi->GetStatus());
  std::ostringstream exp_semi;
  exec_semi->Dump(exp_semi, 0);
  const std::string dump_semi = exp_semi.str();

  auto semi_cap = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_up,
      std::vector<ColumnName>{w_up->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  semi_cap->ApplyJoinCardinality(10, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_cap,
                        PipelineLowering::LowerToExecutor(semi_cap, ro, opts));
  const std::vector<Row> rows_cap = Drain(exec_cap.get());
  ASSERT_SUCCESS(exec_cap->GetStatus());
  std::ostringstream exp_cap;
  exec_cap->Dump(exp_cap, 0);

  Plan w_empty = make_wave1(/*est_groups=*/100.0, /*empty_filter=*/true);
  auto semi_e = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_empty,
      std::vector<ColumnName>{w_empty->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  semi_e->ApplyJoinCardinality(100, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_se,
                        PipelineLowering::LowerToExecutor(semi_e, ro, opts));
  const std::vector<Row> rows_se = Drain(exec_se.get());
  ASSERT_SUCCESS(exec_se->GetStatus());
  std::ostringstream exp_se;
  exec_se->Dump(exp_se, 0);

  auto anti_e = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_empty,
      std::vector<ColumnName>{w_empty->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kAnti);
  anti_e->ApplyJoinCardinality(300, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_ae,
                        PipelineLowering::LowerToExecutor(anti_e, ro, opts));
  const std::vector<Row> rows_ae = Drain(exec_ae.get());
  ASSERT_SUCCESS(exec_ae->GetStatus());
  std::ostringstream exp_ae;
  exec_ae->Dump(exp_ae, 0);

  auto anti_up = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_up,
      std::vector<ColumnName>{w_up->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kAnti);
  anti_up->ApplyJoinCardinality(300, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_au,
                        PipelineLowering::LowerToExecutor(anti_up, ro, opts));
  const std::vector<Row> rows_au = Drain(exec_au.get());
  ASSERT_SUCCESS(exec_au->GetStatus());

  Plan w_zero = make_wave1(/*est_groups=*/0.0, /*empty_filter=*/false);
  auto inner_z = std::make_shared<ProductPlan>(
      scan_f, std::vector<ColumnName>{ColumnName("df_fact", "k")}, w_zero,
      std::vector<ColumnName>{w_zero->GetSchema().GetColumn(0).Name()},
      HashJoinMode::kInMemory, JoinKind::kInner);
  inner_z->ApplyJoinCardinality(0, std::nullopt, std::nullopt, false, false);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_iz,
                        PipelineLowering::LowerToExecutor(inner_z, ro, opts));
  const std::vector<Row> rows_iz = Drain(exec_iz.get());
  ASSERT_SUCCESS(exec_iz->GetStatus());

  EXPECT_EQ(rows_semi.size(), 5U);
  EXPECT_EQ(l1b_semi->LastStats().triggered, 1U);
  EXPECT_EQ(l1b_semi->LastStats().adapted_aggs, 1U);
  EXPECT_NE(dump_semi.find("rows_est=160 "), std::string::npos) << dump_semi;
  EXPECT_NE(dump_semi.find("rows_est=5 "), std::string::npos) << dump_semi;
  EXPECT_EQ(rows_cap.size(), 80U);
  EXPECT_NE(exp_cap.str().find("rows_est=400 "), std::string::npos)
      << exp_cap.str();
  EXPECT_EQ(exp_cap.str().find("rows_est=800"), std::string::npos)
      << exp_cap.str();
  EXPECT_TRUE(rows_se.empty());
  EXPECT_NE(exp_se.str().find("rows_est=0 "), std::string::npos)
      << exp_se.str();
  EXPECT_EQ(rows_ae.size(), 400U);
  EXPECT_NE(exp_ae.str().find("rows_est=400 "), std::string::npos)
      << exp_ae.str();
  EXPECT_EQ(rows_au.size(), 320U);
  EXPECT_EQ(rows_iz.size(), 80U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest, L1bWaveReoptOuterJoinDynamicFilterDirection) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, fact,
      database_->CreateTable(
          setup, Schema("oj_fact", {Column("k", ValueType::kInt64),
                                    Column("g", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, keys,
      database_->CreateTable(
          setup, Schema("oj_keys", {Column("k", ValueType::kInt64)})));
  for (int64_t i = 0; i < 400; ++i) {
    ASSERT_SUCCESS(
        fact.Insert(setup.txn_, Row({Value(i), Value(i % 5), Value(i)}))
            .GetStatus());
  }
  for (int64_t i = 0; i < 80; ++i) {
    ASSERT_SUCCESS(keys.Insert(setup.txn_, Row({Value(i)})).GetStatus());
  }
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "oj_fact"));
  ASSERT_SUCCESS(database_->RefreshStatistics(setup, "oj_keys"));
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pf, ro.GetTable("oj_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pk, ro.GetTable("oj_keys"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sf,
                        ro.GetStats("oj_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sk,
                        ro.GetStats("oj_keys"));

  auto run_outer = [&](JoinKind kind, bool wave_on_left) {
    Plan scan_f = std::make_shared<FullScanPlan>(*pf, *sf);
    Plan scan_k = std::make_shared<FullScanPlan>(*pk, *sk);
    AggregatePayload p1{
        .group_keys = {{"k", ColumnValueExp(ColumnName("oj_keys", "k"))}},
        .aggregates = {{"cnt", AggregateExpressionExp(AggregationType::kCount,
                                                      Expression{})}},
        .estimated_groups = 1.0,
    };
    Plan w_up = std::make_shared<HashAggregatePlan>(scan_k, std::move(p1));
    Plan left = wave_on_left ? w_up : scan_f;
    Plan right = wave_on_left ? scan_f : w_up;
    ColumnName lkey = wave_on_left ? w_up->GetSchema().GetColumn(0).Name()
                                   : ColumnName("oj_fact", "k");
    ColumnName rkey = wave_on_left ? ColumnName("oj_fact", "k")
                                   : w_up->GetSchema().GetColumn(0).Name();
    auto join = std::make_shared<ProductPlan>(
        left, std::vector<ColumnName>{lkey}, right,
        std::vector<ColumnName>{rkey}, HashJoinMode::kInMemory, kind);
    join->ApplyJoinCardinality(80, std::nullopt, std::nullopt, false, false);
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    auto exec_or = PipelineLowering::LowerToExecutor(join, ro, opts);
    EXPECT_TRUE(exec_or.HasValue()) << exec_or.GetStatus();
    std::pair<size_t, std::string> out{0, {}};
    if (!exec_or.HasValue()) {
      return out;
    }
    Executor exec = exec_or.MoveValue();
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    EXPECT_NE(l1b, nullptr);
    const std::vector<Row> rows = Drain(exec.get());
    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_NE(l1b, nullptr);
    if (l1b != nullptr) {
      EXPECT_EQ(l1b->LastStats().triggered, 1U);
    }
    std::ostringstream exp;
    exec->Explain(exp, 0);
    out.first = rows.size();
    out.second = exp.str();
    return out;
  };

  // Preserved side on probe (invalid DF directions): must not enable DF or drop
  // unmatched preserved rows.
  const auto [lo_bad_rows, lo_bad_exp] =
      run_outer(JoinKind::kLeftOuter, /*wave_on_left=*/false);
  const auto [ro_bad_rows, ro_bad_exp] =
      run_outer(JoinKind::kRightOuter, /*wave_on_left=*/true);
  // Preserved side on build (valid DF directions): DF stays eligible.
  const auto [lo_ok_rows, lo_ok_exp] =
      run_outer(JoinKind::kLeftOuter, /*wave_on_left=*/true);
  const auto [ro_ok_rows, ro_ok_exp] =
      run_outer(JoinKind::kRightOuter, /*wave_on_left=*/false);

  EXPECT_EQ(lo_bad_rows, 400U);
  EXPECT_EQ(lo_bad_exp.find("DynamicFilter"), std::string::npos) << lo_bad_exp;
  EXPECT_EQ(ro_bad_rows, 400U);
  EXPECT_EQ(ro_bad_exp.find("DynamicFilter"), std::string::npos) << ro_bad_exp;
  EXPECT_EQ(lo_ok_rows, 80U);
  EXPECT_NE(lo_ok_exp.find("DynamicFilter build_side=left"), std::string::npos)
      << lo_ok_exp;
  EXPECT_EQ(ro_ok_rows, 80U);
  EXPECT_NE(ro_ok_exp.find("DynamicFilter build_side=right"), std::string::npos)
      << ro_ok_exp;
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST_F(HashSemiReductionSqlTest,
       InnerEquiJoinPropagatesDynamicFilterToBothSides) {
  TransactionContext setup = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, tf,
      database_->CreateTable(
          setup, Schema("eq_fact", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, td,
      database_->CreateTable(
          setup, Schema("eq_dim", {Column("k", ValueType::kInt64),
                                   Column("w", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, ts,
      database_->CreateTable(
          setup, Schema("eq_small", {Column("k", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, te,
      database_->CreateTable(
          setup, Schema("eq_empty", {Column("k", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, tfs,
      database_->CreateTable(
          setup, Schema("eq_facts", {Column("s", ValueType::kVarChar),
                                     Column("v", ValueType::kInt64)})));
  ASSIGN_OR_ASSERT_FAIL(
      Table, tds,
      database_->CreateTable(
          setup, Schema("eq_dims", {Column("s", ValueType::kVarChar),
                                    Column("w", ValueType::kInt64)})));
  for (int64_t i = 0; i < 600; ++i) {
    ASSERT_SUCCESS(
        tf.Insert(setup.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
    ASSERT_SUCCESS(
        td.Insert(setup.txn_, Row({Value(i), Value(i * 100)})).GetStatus());
  }
  // Duplicates and NULLs must preserve exact join multiplicity and NULL logic.
  ASSERT_SUCCESS(
      tf.Insert(setup.txn_, Row({Value(int64_t{7}), Value(int64_t{77})}))
          .GetStatus());
  ASSERT_SUCCESS(
      tf.Insert(setup.txn_, Row({Value(), Value(int64_t{0})})).GetStatus());
  ASSERT_SUCCESS(
      td.Insert(setup.txn_, Row({Value(), Value(int64_t{0})})).GetStatus());
  for (int64_t k : {3, 7, 19, 42}) {
    ASSERT_SUCCESS(ts.Insert(setup.txn_, Row({Value(k)})).GetStatus());
  }
  ASSERT_SUCCESS(ts.Insert(setup.txn_, Row({Value()})).GetStatus());
  ASSERT_SUCCESS(
      tfs.Insert(setup.txn_, Row({Value(std::string("A")), Value(int64_t{1})}))
          .GetStatus());
  ASSERT_SUCCESS(
      tds.Insert(setup.txn_, Row({Value(std::string("A")), Value(int64_t{2})}))
          .GetStatus());
  for (const char* name :
       {"eq_fact", "eq_dim", "eq_small", "eq_empty", "eq_facts", "eq_dims"}) {
    ASSERT_SUCCESS(database_->RefreshStatistics(setup, name));
  }
  ASSERT_SUCCESS(setup.txn_.PreCommit());

  TransactionContext ro = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pf, ro.GetTable("eq_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pd, ro.GetTable("eq_dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ps, ro.GetTable("eq_small"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pe, ro.GetTable("eq_empty"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sf,
                        ro.GetStats("eq_fact"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sd,
                        ro.GetStats("eq_dim"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, ss,
                        ro.GetStats("eq_small"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, se,
                        ro.GetStats("eq_empty"));
  auto run_plan = [&](bool empty_small, bool null_safe_inner,
                      JoinKind inner_kind =
                          JoinKind::kInner) -> std::pair<Status, std::string> {
    Plan scan_f = std::make_shared<FullScanPlan>(*pf, *sf);
    Plan scan_d = std::make_shared<FullScanPlan>(*pd, *sd);
    Plan scan_s = std::make_shared<FullScanPlan>(*(empty_small ? pe : ps),
                                                 *(empty_small ? se : ss));
    auto inner = std::make_shared<ProductPlan>(
        scan_f, std::vector<ColumnName>{ColumnName("eq_fact", "k")}, scan_d,
        std::vector<ColumnName>{ColumnName("eq_dim", "k")},
        HashJoinMode::kInMemory, inner_kind);
    if (null_safe_inner) {
      inner->SetJoinNotes(std::vector<bool>{true}, Expression{});
    }
    // Intentionally do NOT call inner->PreferDynamicFilter; only the outer
    // semi-join emits a dynamic filter keyed on eq_dim.k.
    auto outer = std::make_shared<ProductPlan>(
        inner, std::vector<ColumnName>{ColumnName("eq_dim", "k")}, scan_s,
        std::vector<ColumnName>{
            ColumnName(empty_small ? "eq_empty" : "eq_small", "k")},
        HashJoinMode::kInMemory, JoinKind::kSemi);
    outer->PreferDynamicFilter(/*build_left=*/false);
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    auto exec_or = PipelineLowering::LowerToExecutor(outer, ro, opts);
    if (!exec_or.HasValue()) {
      return {exec_or.GetStatus(), {}};
    }
    Executor exec = exec_or.MoveValue();
    const std::vector<Row> rows = Drain(exec.get());
    std::ostringstream exp;
    exec->Explain(exp, 0);
    return {exec->GetStatus(),
            "rows=" + std::to_string(rows.size()) + "\n" + exp.str()};
  };

  auto has_scan_rf = [](const std::string& explain,
                        const std::string& table) -> bool {
    const std::string needle = "Scan: " + table + " ";
    size_t pos = explain.find(needle);
    while (pos != std::string::npos) {
      const size_t eol = explain.find('\n', pos);
      const std::string_view line(
          explain.data() + pos,
          (eol == std::string::npos ? explain.size() : eol) - pos);
      if (line.find("runtime filter:") != std::string_view::npos) return true;
      pos = explain.find(needle, pos + needle.size());
    }
    return false;
  };

  const auto [ok_st, ok_exp] = run_plan(false, false);
  const auto [empty_st, empty_exp] = run_plan(true, false);
  const auto [ns_st, ns_exp] = run_plan(false, true);
  const auto [lo_st, lo_exp] = run_plan(false, false, JoinKind::kLeftOuter);

  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ASSERT_SUCCESS(ok_st) << ok_exp;
  // 4 matching keys (3, 7, 19, 42) + 1 duplicate row for k = 7 = 5 rows.
  EXPECT_EQ(ok_exp.rfind("rows=5\n", 0), 0U) << ok_exp;
  if (!always_spill) {
    EXPECT_TRUE(has_scan_rf(ok_exp, "eq_dim")) << ok_exp;
    EXPECT_TRUE(has_scan_rf(ok_exp, "eq_fact")) << ok_exp;
  }

  ASSERT_SUCCESS(empty_st) << empty_exp;
  EXPECT_EQ(empty_exp.rfind("rows=0\n", 0), 0U) << empty_exp;
  if (!always_spill) {
    EXPECT_TRUE(has_scan_rf(empty_exp, "eq_dim")) << empty_exp;
    EXPECT_TRUE(has_scan_rf(empty_exp, "eq_fact")) << empty_exp;
  }

  // Null-safe inner join key must not alias scan_origin across sides.
  ASSERT_SUCCESS(ns_st) << ns_exp;
  EXPECT_EQ(ns_exp.rfind("rows=5\n", 0), 0U) << ns_exp;
  if (!always_spill) {
    EXPECT_TRUE(has_scan_rf(ns_exp, "eq_dim")) << ns_exp;
  }
  EXPECT_FALSE(has_scan_rf(ns_exp, "eq_fact")) << ns_exp;

  // Non-inner (LEFT OUTER) join must not alias scan_origin across sides.
  ASSERT_SUCCESS(lo_st) << lo_exp;
  EXPECT_EQ(lo_exp.rfind("rows=5\n", 0), 0U) << lo_exp;
  EXPECT_FALSE(has_scan_rf(lo_exp, "eq_fact")) << lo_exp;

  // When a throwing filter sits on eq_fact itself, eq_fact keeps no
  // scan_origin so the error is preserved and no DF attaches.
  {
    Plan scan_f = std::make_shared<FullScanPlan>(*pf, *sf);
    Expression bad_denom = BinaryExpressionExp(
        ColumnValueExp(ColumnName("eq_fact", "v")), BinaryOperation::kSubtract,
        ConstantValueExp(Value(int64_t{1000})));
    Expression bad_div =
        BinaryExpressionExp(ColumnValueExp(ColumnName("eq_fact", "v")),
                            BinaryOperation::kDivide, bad_denom);
    Plan sel_f = std::make_shared<SelectionPlan>(
        scan_f, BinaryExpressionExp(bad_div, BinaryOperation::kGreaterThan,
                                    ConstantValueExp(Value(int64_t{-1}))));
    Plan scan_d = std::make_shared<FullScanPlan>(*pd, *sd);
    Plan scan_s = std::make_shared<FullScanPlan>(*ps, *ss);
    auto inner_t = std::make_shared<ProductPlan>(
        sel_f, std::vector<ColumnName>{ColumnName("eq_fact", "k")}, scan_d,
        std::vector<ColumnName>{ColumnName("eq_dim", "k")},
        HashJoinMode::kInMemory, JoinKind::kInner);
    auto outer_t = std::make_shared<ProductPlan>(
        inner_t, std::vector<ColumnName>{ColumnName("eq_dim", "k")}, scan_s,
        std::vector<ColumnName>{ColumnName("eq_small", "k")},
        HashJoinMode::kInMemory, JoinKind::kSemi);
    outer_t->PreferDynamicFilter(/*build_left=*/false);
    PipelineLoweringOptions opts_t;
    opts_t.capture_explain = true;
    ASSIGN_OR_ASSERT_FAIL(
        Executor, exec_t,
        PipelineLowering::LowerToExecutor(outer_t, ro, opts_t));
    (void)Drain(exec_t.get());
    std::ostringstream exp_t;
    exec_t->Explain(exp_t, 0);
    EXPECT_FALSE(exec_t->GetStatus().ok()) << exp_t.str();
    EXPECT_FALSE(has_scan_rf(exp_t.str(), "eq_fact")) << exp_t.str();
  }

  // VARCHAR equi-join must not propagate across sides (guards runtime und:ci).
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pfs, ro.GetTable("eq_facts"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, pds, ro.GetTable("eq_dims"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sfs,
                        ro.GetStats("eq_facts"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sds,
                        ro.GetStats("eq_dims"));
  Plan scan_fs = std::make_shared<FullScanPlan>(*pfs, *sfs);
  Plan scan_ds = std::make_shared<FullScanPlan>(*pds, *sds);
  auto inner_s = std::make_shared<ProductPlan>(
      scan_fs, std::vector<ColumnName>{ColumnName("eq_facts", "s")}, scan_ds,
      std::vector<ColumnName>{ColumnName("eq_dims", "s")},
      HashJoinMode::kInMemory, JoinKind::kInner);
  auto outer_s = std::make_shared<ProductPlan>(
      inner_s, std::vector<ColumnName>{ColumnName("eq_dims", "s")},
      std::make_shared<FullScanPlan>(*pds, *sds),
      std::vector<ColumnName>{ColumnName("eq_dims", "s")},
      HashJoinMode::kInMemory, JoinKind::kSemi);
  outer_s->PreferDynamicFilter(/*build_left=*/false);
  PipelineLoweringOptions opts_s;
  opts_s.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec_s,
                        PipelineLowering::LowerToExecutor(outer_s, ro, opts_s));
  const std::vector<Row> rows_s = Drain(exec_s.get());
  ASSERT_SUCCESS(exec_s->GetStatus());
  std::ostringstream exp_s;
  exec_s->Explain(exp_s, 0);
  EXPECT_EQ(rows_s.size(), 1U);
  EXPECT_FALSE(has_scan_rf(exp_s.str(), "eq_facts")) << exp_s.str();

  // Forced-spill parity.
  {
    const bool prev = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    const auto [sp_st, sp_exp] = run_plan(false, false);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev);
    ASSERT_SUCCESS(sp_st) << sp_exp;
    EXPECT_EQ(sp_exp.rfind("rows=5\n", 0), 0U) << sp_exp;
  }

  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

}  // namespace
}  // namespace tinylamb
