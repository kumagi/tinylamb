/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// End-to-end ORDER BY contract for collation-aware comparison: the same
// `ORDER BY x COLLATE 'und:ci'` must produce the same rows whichever route
// answers it (base-table scan, UNNEST, grouped, windowed, LIMIT / OFFSET /
// WITH TIES), and must agree with what the `=` predicate calls a peer. The
// comparison rules themselves are pinned in type/collation_test.cpp, the
// per-operator wiring in executor/sort_collation_test.cpp and the optimizer
// property in plan/collation_property_test.cpp; this file covers the wiring
// from SQL text down to the chosen executor, including the hidden `$orderN`
// projection column a non-column ORDER BY key goes through.

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::vector<Row> RunSql(TransactionContext& context, Database& database,
                        std::string_view sql) {
  SqlEngine engine(database);
  StatusOr<Executor> prepared = engine.Prepare(context, sql);
  EXPECT_EQ(prepared.GetStatus(), Status::kSuccess) << sql << "\n"
                                                    << engine.LastError();
  std::vector<Row> rows;
  if (!prepared.HasValue()) {
    return rows;
  }
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << sql;
  return rows;
}

// Final status of a statement that may fail while preparing or running.
Status SqlStatus(TransactionContext& context, Database& database,
                 std::string_view sql) {
  SqlEngine engine(database);
  StatusOr<Executor> prepared = engine.Prepare(context, sql);
  if (!prepared.HasValue()) {
    return prepared.GetStatus();
  }
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
  }
  return prepared.Value()->GetStatus();
}

std::vector<std::string> TextColumn(const std::vector<Row>& rows,
                                    size_t index) {
  std::vector<std::string> values;
  values.reserve(rows.size());
  for (const Row& row : rows) {
    if (row[index].IsNull()) {
      values.emplace_back("<null>");
    } else {
      values.emplace_back(row[index].value.varchar_value);
    }
  }
  return values;
}

std::vector<int64_t> IntColumn(const std::vector<Row>& rows, size_t index) {
  std::vector<int64_t> values;
  values.reserve(rows.size());
  for (const Row& row : rows) {
    values.push_back(row[index].value.int_value);
  }
  return values;
}

class SqlCollationTest : public ::testing::Test {
 public:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("sql_collation_test-" + RandomString()).MoveValue();
    TransactionContext setup = database_->BeginContext();
    RunSql(setup, *database_,
           "CREATE TABLE words (id INT64, s STRING(MAX), g INT64);");
    RunSql(setup, *database_,
           "INSERT INTO words (id, s, g) VALUES "
           "(1, 'Banana', 1), (2, 'apple', 1), (3, 'Cherry', 1), "
           "(4, 'APPLE', 1), (5, 'date', 1), (6, 'Egg', 1), (7, NULL, 1);");
    ASSERT_SUCCESS(setup.PreCommit());
  }

  void TearDown() override {
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
  }

  std::vector<std::string> Order(std::string_view sql) {
    TransactionContext ctx = Begin();
    const std::vector<Row> rows =
        RunSql(ctx, database(), std::string(sql) + ";");
    return TextColumn(rows, 0);
  }

  Database& database() { return *database_; }
  TransactionContext Begin() { return database_->BeginContext(); }

 private:
  std::unique_ptr<Database> database_;
};

}  // namespace

TEST_F(SqlCollationTest, ConflictingOrderKeyCollationsReturnSqlError) {
  auto& budget = ProcessMemoryBudget::Global();
  struct RestoreSpill {  // NOLINT(cppcoreguidelines-special-member-functions):
                         // scope-owned cleanup.
    bool previous;
    ~RestoreSpill() {
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(previous);
    }
  } restore{budget.AlwaysSpillEnabled()};
  for (bool spill : {false, true}) {
    budget.SetTestAlwaysSpill(spill);
    for (const char* suffix : {"", " LIMIT 1", " LIMIT 2 WITH TIES"}) {
      auto ctx = Begin();
      SqlEngine engine(database());
      const std::string sql =
          "SELECT id FROM words ORDER BY CASE WHEN id = 1 THEN "
          "COLLATE(s, 'und:ci') ELSE s END" +
          std::string(suffix);
      SCOPED_TRACE(sql + (spill ? " (spill)" : " (resident)"));
      auto result = engine.Prepare(ctx, sql);
      Status status = result.GetStatus();
      if (result.HasValue()) {
        Row row;
        while (result.Value()->Next(&row, nullptr)) {
        }
        status = result.Value()->GetStatus();
      }
      EXPECT_EQ(status, Status::kInvalidArgument) << engine.LastError();
      EXPECT_NE(status.GetMessage().find("collation"), std::string::npos)
          << status;
    }
  }
}

TEST_F(SqlCollationTest, CollatedOrderFoldsAndBinaryOrderDoesNot) {
  // 'APPLE' and 'apple' are peers under und:ci, so the fold puts 'apple'
  // first (its input row) while the binary order keeps 'APPLE' first.
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci')"),
            (std::vector<std::string>{"<null>", "apple", "APPLE", "Banana",
                                      "Cherry", "date", "Egg"}));
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY s"),
            Order("SELECT s FROM words ORDER BY COLLATE(s, 'binary')"));
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'binary')"),
            (std::vector<std::string>{"<null>", "APPLE", "Banana", "Cherry",
                                      "Egg", "apple", "date"}));
}

TEST_F(SqlCollationTest, CollatedOrderDescendingAndNullPlacement) {
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') DESC"),
            (std::vector<std::string>{"Egg", "date", "Cherry", "Banana",
                                      "apple", "APPLE", "<null>"}));
  // NULLS FIRST / LAST are honoured on the collated key.
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') NULLS "
                  "LAST"),
            (std::vector<std::string>{"apple", "APPLE", "Banana", "Cherry",
                                      "date", "Egg", "<null>"}));
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') DESC "
                  "NULLS FIRST"),
            (std::vector<std::string>{"<null>", "Egg", "date", "Cherry",
                                      "Banana", "apple", "APPLE"}));
}

TEST_F(SqlCollationTest, CollatedOrderAgreesAcrossEveryRoute) {
  // The same ORDER BY over a base table, an UNNEST and a subquery must agree
  // row for row: the route may change, the collation contract may not.
  const std::vector<std::string> expected =
      Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci')");
  EXPECT_EQ(Order("SELECT s FROM (SELECT s FROM words) ORDER BY COLLATE(s, "
                  "'und:ci')"),
            expected);
  EXPECT_EQ(Order("SELECT s FROM UNNEST(['Banana', 'apple', 'Cherry', "
                  "'APPLE', 'date', 'Egg', NULL]) AS s ORDER BY COLLATE(s, "
                  "'und:ci')"),
            expected);
  // An aliased / ordinal key is the same key: the projection path must not
  // drop the collator on the way to the sort.
  EXPECT_EQ(Order("SELECT s AS w FROM words ORDER BY COLLATE(w, 'und:ci')"),
            expected);
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY 1 COLLATE 'und:ci'"), expected);
}

TEST_F(SqlCollationTest, CollatedLimitOffsetAndWithTies) {
  // LIMIT keeps the collated top rows...
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') LIMIT 2"),
            (std::vector<std::string>{"<null>", "apple"}));
  // ... OFFSET skips them...
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') "
                  "LIMIT 2 OFFSET 1"),
            (std::vector<std::string>{"apple", "APPLE"}));
  // ... and WITH TIES keeps the whole folded peer group at the boundary.
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'und:ci') "
                  "LIMIT 2 WITH TIES"),
            (std::vector<std::string>{"<null>", "apple", "APPLE"}));
  // A binary key does not group them.
  EXPECT_EQ(Order("SELECT s FROM words ORDER BY COLLATE(s, 'binary') "
                  "LIMIT 2 WITH TIES"),
            (std::vector<std::string>{"<null>", "APPLE"}));
}

TEST_F(SqlCollationTest, CollatedGroupByAndWindowAgreeWithTheOrderBy) {
  // GROUP BY the collated key collapses 'APPLE' into 'apple' and emits in the
  // same order the bare ORDER BY would.
  TransactionContext ctx = Begin();
  const std::vector<Row> grouped = RunSql(
      ctx, database(),
      "SELECT s, COUNT(*) AS n FROM words GROUP BY g, COLLATE(s, 'und:ci') "
      "ORDER BY COLLATE(s, 'und:ci')");
  EXPECT_EQ(TextColumn(grouped, 0),
            (std::vector<std::string>{"<null>", "apple", "Banana", "Cherry",
                                      "date", "Egg"}));
  // The peer group really is one group of two rows.
  EXPECT_EQ(IntColumn(grouped, 1), (std::vector<int64_t>{1, 2, 1, 1, 1, 1}));
  // RANK over the collated window order agrees: the two case variants share
  // rank 2 and the next rank jumps to 4.
  const std::vector<Row> ranked = RunSql(
      ctx, database(),
      "SELECT id, RANK() OVER (ORDER BY COLLATE(s, 'und:ci')) AS r FROM words "
      "ORDER BY id");
  EXPECT_EQ(IntColumn(ranked, 1), (std::vector<int64_t>{4, 2, 5, 2, 6, 7, 1}));
}

TEST_F(SqlCollationTest, CollatedOrderAgreesWithTheEqualityPredicate) {
  // The fold is one rule: whatever `=` calls a peer, ORDER BY groups.
  TransactionContext ctx = Begin();
  const std::vector<Row> equal =
      RunSql(ctx, database(),
             "SELECT s FROM words WHERE COLLATE(s, 'und:ci') = 'APPLE'");
  // The predicate folds too, so both spellings match.
  EXPECT_EQ(TextColumn(equal, 0), (std::vector<std::string>{"apple", "APPLE"}));
  // DISTINCT over the collated value folds the same way.
  const std::vector<Row> distinct = RunSql(
      ctx, database(),
      "SELECT DISTINCT s FROM (SELECT COLLATE(s, 'und:ci') AS s FROM words) "
      "ORDER BY s");
  EXPECT_EQ(TextColumn(distinct, 0),
            (std::vector<std::string>{"<null>", "apple", "Banana", "Cherry",
                                      "date", "Egg"}));
}

TEST_F(SqlCollationTest, NonAsciiAndIntervalTextKeepTheirByteOrder) {
  TransactionContext ctx = Begin();
  RunSql(ctx, database(), "CREATE TABLE mixed (id INT64, s STRING(MAX));");
  RunSql(ctx, database(),
         "INSERT INTO mixed (id, s) VALUES (1, 'Z'), (2, 'a'), (3, 'z'), "
         "(4, '\u0413'), (5, '\u00C4'), (6, '1 year'), (7, '12 MONTHS');");
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = Begin();
  // The fold is byte order plus ASCII case: '1 year' < '12 MONTHS' < 'a' <
  // 'Z' == 'z' (peers, input order) < the multi-byte rows, which the fold
  // cannot reach and which therefore keep their UTF-8 byte order.
  EXPECT_EQ(Order("SELECT s FROM mixed ORDER BY COLLATE(s, 'und:ci')"),
            (std::vector<std::string>{"1 year", "12 MONTHS", "a", "Z", "z",
                                      "\u00C4", "\u0413"}));
  // Interval-shaped text is byte-ordered under both collations: no interval
  // collation exists, so COLLATE cannot quietly reinterpret it.
  EXPECT_EQ(Order("SELECT s FROM mixed WHERE id >= 6 ORDER BY "
                  "COLLATE(s, 'und:ci')"),
            Order("SELECT s FROM mixed WHERE id >= 6 ORDER BY "
                  "COLLATE(s, 'binary')"));
}

TEST_F(SqlCollationTest, CollatedKeyOverANonTextColumnIsUnchanged) {
  TransactionContext ctx = Begin();
  const std::vector<Row> rows =
      RunSql(ctx, database(),
             "SELECT id FROM words ORDER BY COLLATE(id, 'und:ci') LIMIT 3");
  EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1, 2, 3}));
  const std::vector<Row> descending = RunSql(
      ctx, database(),
      "SELECT id FROM words ORDER BY COLLATE(id, 'und:ci') DESC LIMIT 3");
  EXPECT_EQ(IntColumn(descending, 0), (std::vector<int64_t>{7, 6, 5}));
}

TEST_F(SqlCollationTest, CollatedOrderOverEmptyAndDuplicatedInput) {
  TransactionContext ctx = Begin();
  RunSql(ctx, database(), "CREATE TABLE few (id INT64, s STRING(MAX));");
  RunSql(ctx, database(),
         "INSERT INTO few (id, s) VALUES (1, 'b'), (2, 'B'), "
         "(3, 'a'), (4, 'A');");
  ASSERT_SUCCESS(ctx.PreCommit());
  // Peers keep their input order (the sort is stable), so a LIMIT is
  // deterministic.
  EXPECT_EQ(Order("SELECT s FROM few ORDER BY COLLATE(s, 'und:ci')"),
            (std::vector<std::string>{"a", "A", "b", "B"}));
  EXPECT_EQ(Order("SELECT s FROM few WHERE id = 1 ORDER BY COLLATE(s, "
                  "'und:ci')"),
            (std::vector<std::string>{"b"}));
  EXPECT_EQ(Order("SELECT s FROM few WHERE id = 99 ORDER BY COLLATE(s, "
                  "'und:ci')"),
            std::vector<std::string>{});
}

TEST_F(SqlCollationTest, CollatedOrderReportsTheCollationInExplain) {
  TransactionContext ctx = Begin();
  std::string plan;
  for (const Row& row : RunSql(ctx, database(),
                               "EXPLAIN SELECT s FROM words ORDER BY "
                               "COLLATE(s, 'und:ci');")) {
    ASSERT_EQ(row.values_.size(), 1U);
    plan += row[0].AsString();
    plan += "\n";
  }
  // The plan still sorts: a case-insensitive order is not a storage order,
  // so the engine cannot elide the Sort operator.  T2665 made the Sort line
  // render the key expression itself, so the collation tag is now visible
  // in EXPLAIN and this guards both the operator's presence and the
  // ordering metadata.
  EXPECT_NE(plan.find("BufferedSort"), std::string::npos) << plan;
  EXPECT_NE(plan.find("collate(words.s,"), std::string::npos) << plan;
  EXPECT_NE(plan.find("und:ci"), std::string::npos) << plan;
}

TEST_F(SqlCollationTest, CaseInsensitiveColumnIndexScanAndUniqueness) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE users ("
           "id INT64 PRIMARY KEY, "
           "email STRING COLLATE 'und:ci', "
           "dept STRING COLLATE 'und:ci', "
           "name STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "CREATE UNIQUE INDEX idx_email ON users (email);");
    RunSql(ctx, database(),
           "CREATE INDEX idx_dept_name ON users (dept, name);");
    RunSql(ctx, database(),
           "INSERT INTO users (id, email, dept, name) VALUES "
           "(1, 'Alice@Example.com', 'Eng', 'Alice'), "
           "(2, 'bob@example.com', 'ENG', 'bob'), "
           "(3, 'Charlie@Example.com', 'Sales', 'Charlie'), "
           "(4, 'dave@example.com', 'eng', 'ALICE'), "
           "(5, 'eve@example.com', 'sales', 'alpha');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "ANALYZE users;");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto explain = [&](std::string_view sql) {
    TransactionContext ctx = Begin();
    std::string plan;
    for (const Row& row :
         RunSql(ctx, database(), "EXPLAIN " + std::string(sql))) {
      plan += row[0].AsString();
      plan += "\n";
    }
    return plan;
  };

  // Composite CI index lookup.
  {
    const std::string comp_sql =
        "SELECT id, dept, name FROM users "
        "WHERE dept = 'eng' AND name = 'alice' ORDER BY id;";
    EXPECT_NE(explain(comp_sql).find("IndexScan"), std::string::npos)
        << explain(comp_sql);
    TransactionContext ctx = Begin();
    const std::vector<Row> rows = RunSql(ctx, database(), comp_sql);
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1, 4}));
    EXPECT_EQ(TextColumn(rows, 1), (std::vector<std::string>{"Eng", "eng"}));
    EXPECT_EQ(TextColumn(rows, 2),
              (std::vector<std::string>{"Alice", "ALICE"}));
  }

  // Offer the competing single-column index only after the composite lookup
  // so a bitmap intersection cannot replace the access path under test.
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE INDEX idx_name ON users (name);");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Case-insensitive UNIQUE constraint rejects differing-case duplicate.
  {
    TransactionContext ctx = Begin();
    SqlEngine engine(database());
    auto prepared =
        engine.Prepare(ctx,
                       "INSERT INTO users (id, email, dept, name) VALUES "
                       "(6, 'ALICE@EXAMPLE.COM', 'Eng', 'Other');");
    Status status = prepared.GetStatus();
    if (prepared.HasValue()) {
      Row row;
      while (prepared.Value()->Next(&row, nullptr)) {
      }
      status = prepared.Value()->GetStatus();
    }
    EXPECT_NE(status, Status::kSuccess) << engine.LastError();
  }

  // Equality lookup uses case-folded index and preserves original casing.
  {
    const std::string sql =
        "SELECT id, email FROM users WHERE email = 'alice@example.com';";
    EXPECT_NE(explain(sql).find("IndexScan"), std::string::npos)
        << explain(sql);
    TransactionContext ctx = Begin();
    const std::vector<Row> rows = RunSql(ctx, database(), sql);
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1}));
    EXPECT_EQ(TextColumn(rows, 1),
              (std::vector<std::string>{"Alice@Example.com"}));
  }

  // Non-unique equality, BETWEEN, IN, LIKE prefix, and OR all use IndexScan.
  {
    const std::string eq_sql =
        "SELECT id, name FROM users WHERE name = 'alice' ORDER BY id;";
    EXPECT_NE(explain(eq_sql).find("IndexScan"), std::string::npos)
        << explain(eq_sql);
    TransactionContext ctx = Begin();
    const std::vector<Row> rows = RunSql(ctx, database(), eq_sql);
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1, 4}));
    EXPECT_EQ(TextColumn(rows, 1),
              (std::vector<std::string>{"Alice", "ALICE"}));
  }

  {
    const std::string range_sql =
        "SELECT name FROM users WHERE name BETWEEN 'B' AND 'BZ' "
        "ORDER BY name;";
    EXPECT_NE(explain(range_sql).find("IndexScan"), std::string::npos)
        << explain(range_sql);
    EXPECT_EQ(Order("SELECT name FROM users WHERE name BETWEEN 'B' AND 'BZ' "
                    "ORDER BY name"),
              (std::vector<std::string>{"bob"}));
    EXPECT_EQ(Order("SELECT name FROM users WHERE name BETWEEN 'AL' AND 'BOB' "
                    "ORDER BY name, id"),
              (std::vector<std::string>{"Alice", "ALICE", "alpha", "bob"}));
  }

  {
    const std::string in_sql =
        "SELECT id, name FROM users WHERE name IN ('BOB', 'charlie') "
        "ORDER BY id;";
    EXPECT_NE(explain(in_sql).find("IndexScan"), std::string::npos)
        << explain(in_sql);
    TransactionContext ctx = Begin();
    const std::vector<Row> rows = RunSql(ctx, database(), in_sql);
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{2, 3}));
    EXPECT_EQ(TextColumn(rows, 1),
              (std::vector<std::string>{"bob", "Charlie"}));
  }

  {
    const std::string selective_like =
        "SELECT id, name FROM users WHERE name LIKE 'CH%' ORDER BY id;";
    EXPECT_NE(explain(selective_like).find("IndexScan"), std::string::npos)
        << explain(selective_like);
    const std::string like_sql =
        "SELECT id, name FROM users WHERE name LIKE 'AL%' ORDER BY id;";
    TransactionContext ctx = Begin();
    const std::vector<Row> rows = RunSql(ctx, database(), like_sql);
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1, 4, 5}));
    EXPECT_EQ(TextColumn(rows, 1),
              (std::vector<std::string>{"Alice", "ALICE", "alpha"}));
  }

  {
    const std::string or_sql =
        "SELECT id FROM users WHERE name = 'BOB' OR name = 'CHARLIE' "
        "ORDER BY id;";
    EXPECT_NE(explain(or_sql).find("IndexScan"), std::string::npos)
        << explain(or_sql);
    TransactionContext ctx = Begin();
    EXPECT_EQ(IntColumn(RunSql(ctx, database(), or_sql), 0),
              (std::vector<int64_t>{2, 3}));
  }

  // Contradiction check must NOT fold `name = 'alice' AND name = 'ALICE'` to
  // FALSE.
  {
    TransactionContext ctx = Begin();
    const std::vector<Row> rows =
        RunSql(ctx, database(),
               "SELECT id FROM users WHERE name = 'alice' AND name = 'ALICE' "
               "ORDER BY id;");
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1, 4}));
  }

  // ORDER BY on CI column can elide Sort via CI index; explicit binary override
  // MUST keep Sort and sort in ASCII binary order.
  {
    const std::string ci_order_sql = "SELECT name FROM users ORDER BY name;";
    const std::string ci_plan = explain(ci_order_sql);
    EXPECT_NE(ci_plan.find("IndexScan"), std::string::npos) << ci_plan;
    EXPECT_EQ(ci_plan.find("Sort"), std::string::npos) << ci_plan;
    const std::vector<std::string> ci_names =
        Order("SELECT name FROM users ORDER BY name");
    ASSERT_EQ(ci_names.size(), 5U);
    EXPECT_EQ(ci_names[2], "alpha");
    EXPECT_EQ(ci_names[3], "bob");
    EXPECT_EQ(ci_names[4], "Charlie");

    const std::string bin_order_sql =
        "SELECT name FROM users ORDER BY COLLATE(name, 'binary');";
    const std::string bin_plan = explain(bin_order_sql);
    EXPECT_NE(bin_plan.find("Sort"), std::string::npos) << bin_plan;
    EXPECT_EQ(Order("SELECT name FROM users ORDER BY COLLATE(name, 'binary')"),
              (std::vector<std::string>{"ALICE", "Alice", "Charlie", "alpha",
                                        "bob"}));
  }

  // Explicit binary collation overrides implicit column collation without
  // misusing the CI index, while two conflicting explicit collations error.
  {
    TransactionContext ctx = Begin();
    const std::vector<Row> rows =
        RunSql(ctx, database(),
               "SELECT id FROM users WHERE name = COLLATE('Alice', 'binary') "
               "ORDER BY id;");
    EXPECT_EQ(IntColumn(rows, 0), (std::vector<int64_t>{1}));
  }
  {
    TransactionContext ctx = Begin();
    SqlEngine engine(database());
    auto prepared = engine.Prepare(
        ctx,
        "SELECT id FROM users "
        "WHERE COLLATE(name, 'und:ci') = COLLATE('Alice', 'binary');");
    Status status = prepared.GetStatus();
    if (prepared.HasValue()) {
      Row row;
      while (prepared.Value()->Next(&row, nullptr)) {
      }
      status = prepared.Value()->GetStatus();
    }
    EXPECT_NE(status, Status::kSuccess);
  }

  // UPDATE changing case of a UNIQUE CI key in-place succeeds, and updating to
  // a different key updates the index cleanly.
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "UPDATE users SET email = 'ALICE@example.com' WHERE id = 1;");
    RunSql(ctx, database(), "UPDATE users SET name = 'Zara' WHERE id = 2;");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = Begin();
    const std::vector<Row> e_rows = RunSql(
        ctx, database(),
        "SELECT id, email FROM users WHERE email = 'alice@example.com';");
    EXPECT_EQ(IntColumn(e_rows, 0), (std::vector<int64_t>{1}));
    EXPECT_EQ(TextColumn(e_rows, 1),
              (std::vector<std::string>{"ALICE@example.com"}));

    const std::vector<Row> old_name =
        RunSql(ctx, database(), "SELECT id FROM users WHERE name = 'bob';");
    EXPECT_TRUE(old_name.empty());
    const std::vector<Row> new_name = RunSql(
        ctx, database(), "SELECT id, name FROM users WHERE name = 'ZARA';");
    EXPECT_EQ(IntColumn(new_name, 0), (std::vector<int64_t>{2}));
    EXPECT_EQ(TextColumn(new_name, 1), (std::vector<std::string>{"Zara"}));
  }
}

TEST_F(SqlCollationTest, CaseInsensitivePrimaryKeyAndLookupJoinAndReopen) {
  const std::string db_prefix = "sql_collation_reopen-" + RandomString();
  {
    auto db = Database::Create(db_prefix).MoveValue();
    TransactionContext ctx = db->BeginContext();
    RunSql(ctx, *db,
           "CREATE TABLE tags (code STRING COLLATE 'und:ci' PRIMARY KEY, "
           "label STRING);");
    RunSql(ctx, *db,
           "CREATE TABLE items (id INT64 PRIMARY KEY, "
           "tag_code STRING COLLATE 'und:ci');");
    RunSql(ctx, *db,
           "INSERT INTO tags (code, label) VALUES "
           "('Alpha', 'first'), ('Beta', 'second');");
    RunSql(ctx, *db,
           "INSERT INTO items (id, tag_code) VALUES "
           "(1, 'ALPHA'), (2, 'beta'), (3, 'gamma');");
    ASSERT_SUCCESS(ctx.PreCommit());
    db.reset();
  }

  // Reopen the database and verify persisted IndexSchema::key_collations_.
  auto db = Database::Create(db_prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    // Point lookup on CI primary key after reopen.
    const std::vector<Row> pk_rows =
        RunSql(ctx, *db, "SELECT code, label FROM tags WHERE code = 'alpha';");
    EXPECT_EQ(TextColumn(pk_rows, 0), (std::vector<std::string>{"Alpha"}));
    EXPECT_EQ(TextColumn(pk_rows, 1), (std::vector<std::string>{"first"}));

    // Join on CI columns matches across case differences.
    const std::vector<Row> join_rows =
        RunSql(ctx, *db,
               "SELECT i.id, t.code, t.label FROM items i "
               "JOIN tags t ON i.tag_code = t.code ORDER BY i.id;");
    EXPECT_EQ(IntColumn(join_rows, 0), (std::vector<int64_t>{1, 2}));
    EXPECT_EQ(TextColumn(join_rows, 1),
              (std::vector<std::string>{"Alpha", "Beta"}));
    EXPECT_EQ(TextColumn(join_rows, 2),
              (std::vector<std::string>{"first", "second"}));

    // Duplicate PK with different case is still rejected after reopen.
    SqlEngine engine(*db);
    auto prepared = engine.Prepare(
        ctx, "INSERT INTO tags (code, label) VALUES ('ALPHA', 'dup');");
    Status status = prepared.GetStatus();
    if (prepared.HasValue()) {
      Row row;
      while (prepared.Value()->Next(&row, nullptr)) {
      }
      status = prepared.Value()->GetStatus();
    }
    EXPECT_NE(status, Status::kSuccess);
  }
  db->DeleteAll();
}

// C2-P0-3: DDL STRUCT/ARRAY nested COLLATE must be parsed, persisted across
// reopen, stamped onto inserted/updated values, and rejected by
// SamePhysicalJoinColumn against non-collated nested schemas.
TEST_F(SqlCollationTest, NestedStructAndArrayCollatePersistAndRejectBadJoin) {
  const std::string db_prefix = "sql_nested_collation-" + RandomString();
  {
    auto db = Database::Create(db_prefix).MoveValue();
    TransactionContext ctx = db->BeginContext();
    RunSql(ctx, *db,
           "CREATE TABLE ci_s (id INT64 PRIMARY KEY, "
           "s STRUCT<c STRING COLLATE 'und:ci'>);");
    RunSql(ctx, *db,
           "CREATE TABLE plain_s (id INT64 PRIMARY KEY, "
           "s STRUCT<c STRING>);");
    RunSql(ctx, *db,
           "CREATE TABLE ci_a (id INT64 PRIMARY KEY, "
           "a ARRAY<STRING COLLATE 'und:ci'>);");
    RunSql(ctx, *db,
           "CREATE TABLE plain_a (id INT64 PRIMARY KEY, "
           "a ARRAY<STRING>);");
    RunSql(ctx, *db,
           "CREATE TABLE ci_deep (id INT64 PRIMARY KEY, "
           "ns STRUCT<inner_s STRUCT<c STRING COLLATE 'und:ci'>>, "
           "arr_s ARRAY<STRUCT<c STRING COLLATE 'und:ci'>>);");
    ASSERT_SUCCESS(ctx.PreCommit());
    db.reset();
  }

  auto db = Database::Create(db_prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    auto expect_ddl_err = [&](std::string_view sql) {
      SqlEngine engine(*db);
      auto prepared = engine.Prepare(ctx, sql);
      EXPECT_NE(prepared.GetStatus(), Status::kSuccess) << sql;
    };
    expect_ddl_err(
        "CREATE TABLE bad_ci_int (s STRUCT<x INT64 COLLATE 'und:ci'>);");
    expect_ddl_err(
        "CREATE TABLE bad_ci_spec (s STRUCT<c STRING COLLATE 'bad:spec'>);");
    expect_ddl_err(
        "CREATE TABLE bad_ci_arr (a ARRAY<INT64 COLLATE 'und:ci'>);");

    RunSql(ctx, *db,
           "INSERT INTO ci_s VALUES (1, STRUCT('b' AS c)), "
           "(2, STRUCT('A' AS c)), (3, STRUCT('a' AS c));");
    RunSql(ctx, *db,
           "INSERT INTO plain_s VALUES (1, STRUCT('A' AS c)), "
           "(2, STRUCT('a' AS c));");
    RunSql(ctx, *db,
           "INSERT INTO ci_a VALUES (1, ['a', 'B']), (2, ['A', 'b']);");
    RunSql(ctx, *db, "INSERT INTO plain_a VALUES (1, ['a', 'b']);");
    RunSql(ctx, *db,
           "INSERT INTO ci_deep VALUES "
           "(1, STRUCT(STRUCT('x' AS c) AS inner_s), [STRUCT('z' AS c)]), "
           "(2, STRUCT(STRUCT('X' AS c) AS inner_s), [STRUCT('Z' AS c)]);");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // Reopen after INSERT to verify Value nested collation tags survive storage.
  db.reset();
  db = Database::Create(db_prefix).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);

    const std::vector<Row> self_join = RunSql(
        ctx, *db, "SELECT COUNT(*) FROM ci_s a JOIN ci_s b ON a.s = b.s;");
    EXPECT_EQ(IntColumn(self_join, 0), (std::vector<int64_t>{5}));

    const std::vector<Row> two_row_join =
        RunSql(ctx, *db,
               "SELECT COUNT(*) FROM ci_s a JOIN ci_s b ON a.s = b.s "
               "WHERE a.id >= 2 AND b.id >= 2;");
    EXPECT_EQ(IntColumn(two_row_join, 0), (std::vector<int64_t>{4}));

    const std::vector<Row> distinct_rows =
        RunSql(ctx, *db, "SELECT DISTINCT s FROM ci_s;");
    EXPECT_EQ(distinct_rows.size(), 2U);

    const std::vector<Row> group_rows =
        RunSql(ctx, *db, "SELECT s, COUNT(*) FROM ci_s GROUP BY s;");
    ASSERT_EQ(group_rows.size(), 2U);

    const std::vector<Row> ordered_field =
        RunSql(ctx, *db, "SELECT id FROM ci_s ORDER BY s.c, id;");
    EXPECT_EQ(IntColumn(ordered_field, 0), (std::vector<int64_t>{2, 3, 1}));

    const std::vector<Row> ordered_struct =
        RunSql(ctx, *db, "SELECT id FROM ci_s ORDER BY s, id;");
    EXPECT_EQ(IntColumn(ordered_struct, 0), (std::vector<int64_t>{2, 3, 1}));

    const std::vector<Row> arr_join = RunSql(
        ctx, *db, "SELECT COUNT(*) FROM ci_a x JOIN ci_a y ON x.a = y.a;");
    EXPECT_EQ(IntColumn(arr_join, 0), (std::vector<int64_t>{4}));

    const std::vector<Row> arr_distinct =
        RunSql(ctx, *db, "SELECT DISTINCT a FROM ci_a;");
    EXPECT_EQ(arr_distinct.size(), 1U);

    const std::vector<Row> deep_join =
        RunSql(ctx, *db,
               "SELECT COUNT(*) FROM ci_deep x JOIN ci_deep y "
               "ON x.ns = y.ns AND x.arr_s = y.arr_s;");
    EXPECT_EQ(IntColumn(deep_join, 0), (std::vector<int64_t>{4}));

    // SamePhysicalJoinColumn must reject collated nested STRUCT/ARRAY against
    // non-collated counterparts (no PartitionedHashJoin or MergeJoin).
    auto explain = [&](std::string_view sql) {
      auto rows = RunSql(ctx, *db, sql);
      std::string out;
      for (const Row& r : rows) {
        if (r.Count() > 0 && !r[0].IsNull()) {
          out += r[0].AsString();
          out.push_back('\n');
        }
      }
      return out;
    };
    const std::string struct_plan = explain(
        "EXPLAIN SELECT COUNT(*) FROM ci_s l JOIN plain_s r ON l.s = r.s;");
    EXPECT_EQ(struct_plan.find("PartitionedHashJoin"), std::string::npos)
        << struct_plan;
    EXPECT_EQ(struct_plan.find("HashJoin"), std::string::npos) << struct_plan;
    EXPECT_EQ(struct_plan.find("MergeJoin"), std::string::npos) << struct_plan;

    const std::string arr_plan = explain(
        "EXPLAIN SELECT COUNT(*) FROM ci_a l JOIN plain_a r ON l.a = r.a;");
    EXPECT_EQ(arr_plan.find("PartitionedHashJoin"), std::string::npos)
        << arr_plan;
    EXPECT_EQ(arr_plan.find("HashJoin"), std::string::npos) << arr_plan;
    EXPECT_EQ(arr_plan.find("MergeJoin"), std::string::npos) << arr_plan;

    // UPDATE must also stamp nested collation onto replacement STRUCT values.
    RunSql(ctx, *db, "UPDATE ci_s SET s = STRUCT('B' AS c) WHERE id = 2;");
    const std::vector<Row> after_update = RunSql(
        ctx, *db, "SELECT COUNT(*) FROM ci_s a JOIN ci_s b ON a.s = b.s;");
    EXPECT_EQ(IntColumn(after_update, 0), (std::vector<int64_t>{5}));
    const std::vector<Row> after_upd_dist =
        RunSql(ctx, *db, "SELECT DISTINCT s FROM ci_s;");
    EXPECT_EQ(after_upd_dist.size(), 2U);

    // Whole-container ORDER BY must honor nested und:ci ('a' before 'b'/'B';
    // binary order would sort 'B' before 'a').
    const std::vector<Row> after_upd_ord =
        RunSql(ctx, *db, "SELECT id FROM ci_s ORDER BY s, id;");
    EXPECT_EQ(IntColumn(after_upd_ord, 0), (std::vector<int64_t>{3, 1, 2}));
  }
  db->DeleteAll();
}

namespace {

// Runs `body` resident and with every OOC operator forced to spill.
template <typename Fn>
void ForResidentAndSpill(Fn&& body) {
  auto& budget = ProcessMemoryBudget::Global();
  const bool previous = budget.AlwaysSpillEnabled();
  const ScopeExit restore(
      [&]() noexcept { budget.SetTestAlwaysSpill(previous); });
  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill ? "spill" : "resident");
    budget.SetTestAlwaysSpill(spill);
    body();
  }
}

// The same, once on one thread and once on four.
template <typename Fn>
void ForResidentAndSpillThreads(Fn&& body) {
  for (const char* threads : {"1", "4"}) {
    SCOPED_TRACE(std::string("threads=") + threads);
    const ScopedEnvVar max_threads("TINYLAMB_MAX_THREADS", threads);
    ForResidentAndSpill(body);
  }
}

int64_t Scalar(const std::vector<Row>& rows) {
  return rows.size() == 1 ? rows[0][0].AsInt64() : -1;
}

}  // namespace

TEST_F(SqlCollationTest, NestedCaseInsensitivePeersAgreeAcrossOperators) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE ci_s (id INT64 PRIMARY KEY, "
           "s STRUCT<c STRING COLLATE 'und:ci'>, "
           "a ARRAY<STRING COLLATE 'und:ci'>);");
    RunSql(ctx, database(),
           "INSERT INTO ci_s VALUES (1, STRUCT('a' AS c), ['x', 'a']), "
           "(2, STRUCT('A' AS c), ['X', 'A']), "
           "(3, STRUCT('b' AS c), ['x', 'b']);");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpill([&] {
    for (const std::string key : {"s", "a"}) {
      SCOPED_TRACE(key);
      TransactionContext ctx = Begin();
      const auto run = [&](const std::string& sql) {
        return RunSql(ctx, database(), sql);
      };

      const std::vector<Row> window =
          run("SELECT id, COUNT(*) OVER (PARTITION BY " + key +
              ") AS cnt, RANK() OVER (ORDER BY " + key +
              ") AS rk, DENSE_RANK() OVER (ORDER BY " + key +
              " DESC) AS dr FROM ci_s ORDER BY id;");
      const std::vector<Row> running =
          run("SELECT id, SUM(id) OVER (PARTITION BY " + key +
              " ORDER BY id) FROM ci_s ORDER BY id;");
      const std::vector<Row> ties =
          run("SELECT id FROM ci_s ORDER BY " + key + " LIMIT 1 WITH TIES;");
      const std::vector<Row> stream_distinct =
          run("SELECT COUNT(*) FROM (SELECT DISTINCT " + key +
              " FROM (SELECT " + key + " FROM ci_s ORDER BY " + key + "));");
      const std::vector<Row> recursive =
          run("WITH RECURSIVE t AS (SELECT " + key +
              " FROM ci_s WHERE id = 1 UNION DISTINCT SELECT IF(c.id > 0, c." +
              key + ", t." + key +
              ") FROM t JOIN ci_s c ON TRUE) SELECT COUNT(*) FROM t;");

      EXPECT_EQ(IntColumn(window, 1), (std::vector<int64_t>{2, 2, 1}));
      EXPECT_EQ(IntColumn(window, 2), (std::vector<int64_t>{1, 1, 3}));
      EXPECT_EQ(IntColumn(window, 3), (std::vector<int64_t>{2, 2, 1}));
      EXPECT_EQ(IntColumn(running, 1), (std::vector<int64_t>{1, 3, 3}));
      EXPECT_EQ(ties.size(), 2U);
      EXPECT_EQ(Scalar(stream_distinct), 2);
      EXPECT_EQ(Scalar(recursive), 2);
    }
  });
}

TEST_F(SqlCollationTest, MixedNestedCollationsAreRejectedByOrderBy) {
  const auto rows_of = [](const char* open, const char* close) {
    std::string sql;
    for (const char* text : {"'B'", "COLLATE('b', 'und:ci')", "'a'"}) {
      sql += sql.empty() ? "SELECT " : " UNION ALL SELECT ";
      sql += std::string(open) + text + close + " AS s";
    }
    return sql;
  };
  for (const std::string& rows :
       {rows_of("STRUCT(", " AS c)"), rows_of("[", "]")}) {
    ForResidentAndSpill([&] {
      for (const char* suffix : {"", " LIMIT 2", " LIMIT 2 WITH TIES"}) {
        TransactionContext ctx = Begin();
        SqlEngine engine(database());
        const std::string sql =
            "SELECT s FROM (" + rows + ") ORDER BY s" + suffix + ";";
        SCOPED_TRACE(sql);

        auto prepared = engine.Prepare(ctx, sql);
        Status status = prepared.GetStatus();
        if (prepared.HasValue()) {
          Row row;
          while (prepared.Value()->Next(&row, nullptr)) {
          }
          status = prepared.Value()->GetStatus();
        }

        EXPECT_EQ(status, Status::kInvalidArgument);
        EXPECT_NE(status.GetMessage().find("collation"), std::string::npos)
            << status;
      }
      // Grouping needs no order: each value folds by its own collation.
      TransactionContext ctx = Begin();
      const std::vector<Row> groups = RunSql(
          ctx, database(),
          "SELECT COUNT(*) FROM (SELECT s FROM (" + rows + ") GROUP BY s);");
      EXPECT_EQ(Scalar(groups), 3);
    });
  }
}

TEST_F(SqlCollationTest, MixedNestedCollationSkewSurvivesGroupBySpill) {
  // 3000 rows over few keys whose nested tags alternate, so partitions stay
  // skewed and fall back to sorting canonical keys.
  const std::string rows =
      "SELECT x, IF(MOD(x, 2) = 0, "
      "STRUCT(COLLATE(IF(MOD(x, 3) = 0, 'B', 'b'), 'und:ci') AS c), "
      "STRUCT(IF(MOD(x, 3) = 0, 'B', 'a') AS c)) AS s "
      "FROM UNNEST(GENERATE_ARRAY(1, 3000)) AS x";
  ForResidentAndSpill([&] {
    TransactionContext ctx = Begin();

    const std::vector<Row> counts =
        RunSql(ctx, database(),
               "SELECT n FROM (SELECT s, COUNT(*) AS n FROM (" + rows +
                   ") GROUP BY s) ORDER BY n;");
    const std::vector<Row> distinct =
        RunSql(ctx, database(),
               "SELECT COUNT(*) FROM (SELECT DISTINCT s FROM (" + rows + "));");
    const std::vector<Row> per_group = RunSql(
        ctx, database(), "SELECT COUNT(DISTINCT s) FROM (" + rows + ");");

    // ci 'b'/'B' is one group; untagged 'B' and 'a' stay their own.
    EXPECT_EQ(IntColumn(counts, 0), (std::vector<int64_t>{500, 1000, 1500}));
    EXPECT_EQ(Scalar(distinct), 3);
    EXPECT_EQ(Scalar(per_group), 3);
  });
}

TEST_F(SqlCollationTest, StoredTextTakesTheDeclaredCollation) {
  TransactionContext ctx = Begin();
  RunSql(ctx, database(), "CREATE TABLE pm1 (id INT64, s STRUCT<c STRING>);");
  RunSql(ctx, database(), "CREATE TABLE pm2 (id INT64, s STRING);");
  RunSql(ctx, database(), "CREATE TABLE pm3 (id INT64, s ARRAY<STRING>);");
  const std::string text =
      "COLLATE(CASE WHEN MOD(x, 2) = 0 THEN 'a' ELSE 'B' END, 'und:ci')";
  const std::string from = " FROM UNNEST(GENERATE_ARRAY(1, 200)) AS x;";
  RunSql(ctx, database(),
         "INSERT INTO pm1 SELECT x, STRUCT(" + text + " AS c)" + from);
  RunSql(ctx, database(), "INSERT INTO pm2 SELECT x, " + text + from);
  RunSql(ctx, database(), "INSERT INTO pm3 SELECT x, [" + text + "]" + from);

  for (const std::string table : {"pm1", "pm2", "pm3"}) {
    SCOPED_TRACE(table);
    RunSql(ctx, database(), "ANALYZE " + table + ";");
    const std::vector<Row> first =
        RunSql(ctx, database(),
               "SELECT id FROM " + table + " ORDER BY s, id LIMIT 1;");
    const std::vector<Row> distinct =
        RunSql(ctx, database(),
               "SELECT COUNT(DISTINCT TO_JSON_STRING(s)) FROM " + table + ";");

    // Binary order: 'B' (odd ids) sorts before 'a'.
    EXPECT_EQ(IntColumn(first, 0), (std::vector<int64_t>{1}));
    EXPECT_EQ(Scalar(distinct), 2);
  }
  EXPECT_EQ(Scalar(RunSql(ctx, database(),
                          "SELECT COUNT(*) FROM pm1 WHERE s.c = 'b';")),
            0);
  EXPECT_EQ(Scalar(RunSql(ctx, database(),
                          "SELECT COUNT(*) FROM pm2 WHERE s = 'b';")),
            0);
}

TEST_F(SqlCollationTest, ConditionalCollationGroupsTheSameWhicheverRouteRuns) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE TABLE dt (id INT64, s STRING);");
    RunSql(ctx, database(),
           "INSERT INTO dt SELECT x, CONCAT(IF(MOD(x, 3) = 0, 'k', 'K'), "
           "CAST(MOD(x, 5) AS STRING)) "
           "FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS x;");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto rows_of = [](const std::string& cs) {
    return "(SELECT " + cs + " AS cs FROM dt)";
  };
  // Window over GROUP BY on the same key, which runs as one partition-wise
  // chain when it spills: every peer must hash to the same partition.
  const auto chain_of = [&](const std::string& cs) {
    return "SELECT cs, n, ROW_NUMBER() OVER (PARTITION BY cs ORDER BY n) "
           "FROM (SELECT cs, COUNT(*) AS n FROM " +
           rows_of(cs) + " GROUP BY cs)";
  };
  const std::string mixed =
      "CASE WHEN id > 10 THEN COLLATE(s, 'und:ci') ELSE 'X' END";
  ForResidentAndSpill([&] {
    for (const std::string& cs :
         {std::string(
              "CASE WHEN id > 0 THEN COLLATE(s, 'und:ci') ELSE 'X' END"),
          std::string("COALESCE(COLLATE(s, 'und:ci'), 'X')"),
          std::string("IF(id > 0, COLLATE(s, 'und:ci'), 'X')"),
          std::string("NULLIF(COLLATE(s, 'und:ci'), 'none')"),
          // The first tile mixes tagged and untagged text, the others do not.
          mixed}) {
      SCOPED_TRACE(cs);
      TransactionContext ctx = Begin();
      const size_t want = cs == mixed ? 6 : 5;
      const auto run = [&](const std::string& sql) {
        return RunSql(ctx, database(), sql);
      };

      const std::vector<Row> direct =
          run("SELECT DISTINCT " + cs + " AS cs FROM dt;");
      const std::vector<Row> grouped =
          run("SELECT cs, COUNT(*) FROM " + rows_of(cs) + " GROUP BY cs;");
      const std::vector<Row> chained = run(chain_of(cs) + ";");

      EXPECT_EQ(direct.size(), want);
      EXPECT_EQ(grouped.size(), want);
      EXPECT_EQ(chained.size(), want);
      const std::string order =
          "SELECT cs FROM " + rows_of(cs) + " ORDER BY cs LIMIT 1;";
      if (cs == mixed) {
        // An order needs one collation, and the untagged 'X' has none.
        const Status status = SqlStatus(ctx, database(), order);
        EXPECT_EQ(status, Status::kInvalidArgument);
        EXPECT_NE(status.GetMessage().find("collation"), std::string::npos);
        continue;
      }
      const std::vector<Row> ordered = run(order);
      ASSERT_EQ(ordered.size(), 1U);
      EXPECT_EQ(FoldCaseForCollation(ordered[0][0].AsStringView()), "k0");
    }
  });

  // The spilled runs above did take the partition-wise chain.
  auto& budget = ProcessMemoryBudget::Global();
  const bool previous = budget.AlwaysSpillEnabled();
  const ScopeExit restore(
      [&]() noexcept { budget.SetTestAlwaysSpill(previous); });
  budget.SetTestAlwaysSpill(true);
  TransactionContext ctx = Begin();
  std::string plan;
  for (const Row& row :
       RunSql(ctx, database(), "EXPLAIN ANALYZE " + chain_of(mixed) + ";")) {
    plan += row[0].AsString() + "\n";
  }
  EXPECT_NE(plan.find("PartitionWiseChain("), std::string::npos) << plan;
}

TEST_F(SqlCollationTest, ContainerExtremesLookPastCaseInsensitiveTies) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE ext (id INT64, s STRUCT<c STRING COLLATE 'und:ci', "
           "n INT64>);");
    RunSql(ctx, database(),
           "INSERT INTO ext VALUES (1, STRUCT('a', 10)), (2, STRUCT('A', 1)), "
           "(3, STRUCT('a', 20)), (4, NULL), (5, STRUCT('A', 5));");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    TransactionContext ctx = Begin();
    const auto run = [&](const std::string& sql) {
      return RunSql(ctx, database(), sql);
    };

    const std::vector<Row> greatest =
        run("SELECT GREATEST([COLLATE('A', 'und:ci'), COLLATE('b', 'und:ci')], "
            "[COLLATE('a', 'und:ci'), COLLATE('z', 'und:ci')])[OFFSET(1)], "
            "GREATEST(STRUCT(COLLATE('a', 'und:ci') AS c, 1 AS n), "
            "STRUCT(COLLATE('A', 'und:ci') AS c, 10 AS n)).n;");
    const std::vector<Row> least =
        run("SELECT LEAST([COLLATE('a', 'und:ci'), COLLATE('z', 'und:ci')], "
            "[COLLATE('A', 'und:ci'), COLLATE('B', 'und:ci')])[OFFSET(1)], "
            "LEAST(STRUCT(COLLATE('a', 'und:ci') AS c, 10 AS n), "
            "STRUCT(COLLATE('A', 'und:ci') AS c, 1 AS n)).n;");
    const std::vector<Row> agg = run("SELECT MIN(s).n, MAX(s).n FROM ext;");
    const std::vector<Row> grouped =
        run("SELECT MOD(id, 2) AS g, MIN(s).n, MAX(s).n FROM ext GROUP BY g "
            "ORDER BY g;");
    std::vector<std::vector<Row>> framed;
    for (const std::string frame :
         {"ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
          "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
          "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"}) {
      framed.push_back(run(
          "SELECT id, lo.n, hi.n FROM (SELECT id, MIN(s) OVER (ORDER BY id " +
          frame + ") AS lo, MAX(s) OVER (ORDER BY id " + frame +
          ") AS hi FROM ext) ORDER BY id;"));
    }

    ASSERT_EQ(greatest.size(), 1U);
    EXPECT_EQ(greatest[0][0].AsStringView(), "z");
    EXPECT_EQ(greatest[0][1].AsInt64(), 10);
    ASSERT_EQ(least.size(), 1U);
    EXPECT_EQ(least[0][0].AsStringView(), "B");
    EXPECT_EQ(least[0][1].AsInt64(), 1);
    EXPECT_EQ(IntColumn(agg, 0), (std::vector<int64_t>{1}));
    EXPECT_EQ(IntColumn(agg, 1), (std::vector<int64_t>{20}));
    EXPECT_EQ(IntColumn(grouped, 1), (std::vector<int64_t>{1, 5}));
    EXPECT_EQ(IntColumn(grouped, 2), (std::vector<int64_t>{1, 20}));
    EXPECT_EQ(IntColumn(framed[0], 1), (std::vector<int64_t>{10, 1, 1, 1, 1}));
    EXPECT_EQ(IntColumn(framed[0], 2),
              (std::vector<int64_t>{10, 10, 20, 20, 20}));
    EXPECT_EQ(IntColumn(framed[1], 1), (std::vector<int64_t>{10, 1, 1, 20, 5}));
    EXPECT_EQ(IntColumn(framed[1], 2),
              (std::vector<int64_t>{10, 10, 20, 20, 5}));
    EXPECT_EQ(IntColumn(framed[2], 1), (std::vector<int64_t>{1, 1, 1, 1, 1}));
    EXPECT_EQ(IntColumn(framed[2], 2),
              (std::vector<int64_t>{20, 20, 20, 20, 20}));
  });
}

TEST_F(SqlCollationTest, ContainerExtremesRejectConflictingCollations) {
  const std::string rows =
      "(SELECT 1 AS id, STRUCT(COLLATE('a', 'und:ci') AS c, 1 AS n) AS s "
      "UNION ALL SELECT 2, STRUCT(COLLATE('A', 'binary') AS c, 2 AS n))";
  ForResidentAndSpillThreads([&] {
    for (const std::string& sql :
         {std::string("SELECT GREATEST([COLLATE('a', 'und:ci')], "
                      "[COLLATE('A', 'binary')]);"),
          "SELECT MIN(s).n FROM " + rows + ";",
          "SELECT MAX(s) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING) FROM " +
              rows + ";",
          "SELECT MIN(s) OVER () FROM " + rows + ";"}) {
      SCOPED_TRACE(sql);
      TransactionContext ctx = Begin();

      const Status status = SqlStatus(ctx, database(), sql);

      EXPECT_EQ(status, Status::kInvalidArgument);
      EXPECT_NE(status.GetMessage().find("ollation"), std::string::npos)
          << status;
    }
  });
}

TEST_F(SqlCollationTest, UpdateChecksTheDeclaredCollation) {
  TransactionContext ctx = Begin();
  const auto run = [&](const std::string& sql) {
    return RunSql(ctx, database(), sql);
  };
  run("CREATE TABLE u1 (id INT64, s STRING, CONSTRAINT ck CHECK (s = 'a'));");
  run("INSERT INTO u1 VALUES (1, 'a');");
  run("CREATE TABLE u2 (id INT64, s STRING COLLATE 'und:ci', "
      "CONSTRAINT ck CHECK (s = 'a'));");
  run("INSERT INTO u2 VALUES (1, 'a'), (2, 'a');");
  run("CREATE TABLE u3 (id INT64, v STRING(3), j JSON);");
  run("INSERT INTO u3 VALUES (1, 'ab', JSON '{\"k\": 1}');");

  // The column is binary, so a tag on the assigned value must not satisfy it.
  const Status bypass =
      SqlStatus(ctx, database(),
                "UPDATE u1 SET s = COLLATE('A', 'und:ci') WHERE id = 1;");
  run("UPDATE u2 SET s = 'A' WHERE id = 1;");
  const Status invalid =
      SqlStatus(ctx, database(), "UPDATE u2 SET s = 'b' WHERE id = 2;");
  run("ANALYZE u1;");
  run("ANALYZE u2;");
  run("UPDATE u3 SET v = 'xyz', j = JSON '{\"k\": 2}' WHERE id = 1;");
  const Status too_long =
      SqlStatus(ctx, database(), "UPDATE u3 SET v = 'wxyz' WHERE id = 1;");

  EXPECT_EQ(bypass, Status::kConflicts);
  EXPECT_EQ(TextColumn(run("SELECT s FROM u1;"), 0),
            (std::vector<std::string>{"a"}));
  EXPECT_EQ(invalid, Status::kConflicts);
  EXPECT_EQ(TextColumn(run("SELECT s FROM u2 ORDER BY id;"), 0),
            (std::vector<std::string>{"A", "a"}));
  EXPECT_EQ(Scalar(run("SELECT COUNT(*) FROM u2 WHERE s = 'a';")), 2);
  EXPECT_EQ(Scalar(run("SELECT COUNT(DISTINCT s) FROM u2;")), 1);
  EXPECT_EQ(too_long, Status::kInvalidArgument);
  EXPECT_EQ(TextColumn(run("SELECT v FROM u3;"), 0),
            (std::vector<std::string>{"xyz"}));
  EXPECT_EQ(Scalar(run("SELECT CAST(JSON_VALUE(j, '$.k') AS INT64) FROM u3;")),
            2);
}

// INSERT ... SELECT, upserts and MERGE store the declared collation too, so
// their CHECK constraints cannot be satisfied by the tag of an expression.
TEST_F(SqlCollationTest, EveryWritePathChecksTheDeclaredCollation) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE bin (id INT64 PRIMARY KEY, s STRING, "
           "CONSTRAINT ck CHECK (s = 'a'));");
    RunSql(ctx, database(),
           "CREATE TABLE cis (id INT64 PRIMARY KEY, "
           "s STRING COLLATE 'und:ci', CONSTRAINT ck CHECK (s = 'a'));");
    RunSql(ctx, database(), "INSERT INTO bin VALUES (1, 'a');");
    RunSql(ctx, database(), "INSERT INTO cis VALUES (1, 'a');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const auto statements_of = [](const std::string& table,
                                const std::string& value) {
    return std::vector<std::string>{
        "INSERT INTO " + table + " VALUES (2, " + value + ");",
        "INSERT INTO " + table + " SELECT 2, " + value + ";",
        "INSERT INTO " + table +
            " VALUES (1, 'a') ON CONFLICT (id) DO UPDATE "
            "SET s = " +
            value + ";",
        "INSERT OR UPDATE INTO " + table + " (id, s) VALUES (1, " + value +
            ");",
        "MERGE INTO " + table +
            " AS t USING (SELECT 1 AS id) AS q "
            "ON t.id = q.id WHEN MATCHED THEN UPDATE SET s = " +
            value + ";",
        "MERGE INTO " + table +
            " AS t USING (SELECT 2 AS id) AS q "
            "ON t.id = q.id WHEN NOT MATCHED THEN INSERT (id, s) "
            "VALUES (q.id, " +
            value + ");",
        "UPDATE " + table + " SET s = " + value + " WHERE id = 1;"};
  };

  for (const std::string& sql :
       statements_of("bin", "COLLATE('A', 'und:ci')")) {
    SCOPED_TRACE(sql);
    TransactionContext ctx = Begin();
    EXPECT_EQ(SqlStatus(ctx, database(), sql), Status::kConflicts);
  }
  for (const std::string& sql : statements_of("cis", "'A'")) {
    SCOPED_TRACE(sql);
    TransactionContext ctx = Begin();
    EXPECT_EQ(SqlStatus(ctx, database(), sql), Status::kSuccess);
    EXPECT_EQ(Scalar(RunSql(ctx, database(),
                            "SELECT COUNT(*) FROM cis WHERE s <> 'a';")),
              0);
  }
}

TEST_F(SqlCollationTest, UntaggedLiteralBranchAgreesAcrossOperators) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE t1 (id INT64, s STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "INSERT INTO t1 VALUES (1, 'x'), (2, NULL);");
    RunSql(ctx, database(), "CREATE TABLE t2 (k STRING);");
    RunSql(ctx, database(), "INSERT INTO t2 VALUES ('x');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    for (const std::string v :
         {"COALESCE(s, 'X')", "IFNULL(s, 'X')", "IF(id = 1, s, 'X')",
          "CASE WHEN id = 1 THEN s ELSE 'X' END"}) {
      SCOPED_TRACE(v);
      TransactionContext ctx = Begin();
      const auto run = [&](const std::string& sql) {
        return RunSql(ctx, database(), sql);
      };
      const std::string d =
          "WITH d AS (SELECT id, " + v + " AS v FROM t1 LIMIT 100) ";

      const std::vector<Row> joined =
          run(d + "SELECT COUNT(*) FROM d JOIN t2 ON d.v = t2.k;");
      const std::vector<Row> filtered =
          run(d + "SELECT COUNT(*) FROM d WHERE d.v = 'x';");
      const std::vector<Row> distinct = run(d + "SELECT DISTINCT d.v FROM d;");
      const std::vector<Row> grouped =
          run(d + "SELECT d.v, COUNT(*) FROM d GROUP BY d.v;");
      run("CREATE TABLE ctas AS " + d + "SELECT v FROM d;");
      const std::vector<Row> stored =
          run("SELECT COUNT(*) FROM ctas WHERE v = 'x';");
      const std::vector<Row> stored_distinct =
          run("SELECT DISTINCT v FROM ctas;");

      // Only the row that came from the und:ci column matches 'x'.
      EXPECT_EQ(Scalar(joined), 1);
      EXPECT_EQ(Scalar(filtered), 1);
      EXPECT_EQ(distinct.size(), 2U);
      EXPECT_EQ(grouped.size(), 2U);
      EXPECT_EQ(Scalar(stored), 1);
      EXPECT_EQ(stored_distinct.size(), 2U);
    }
  });
}

TEST_F(SqlCollationTest, MixedCollationPartitionsMatchGroupBy) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE TABLE dt (id INT64, s STRING);");
    RunSql(ctx, database(),
           "INSERT INTO dt VALUES (1, 'a'), (2, 'A'), (3, 'x'), (4, 'X'), "
           "(5, 'x'), (6, 'a');");
    RunSql(ctx, database(), "CREATE TABLE big (id INT64, s STRING);");
    RunSql(ctx, database(),
           "INSERT INTO big SELECT x, IF(MOD(x, 3) = 0, 'x', 'X') "
           "FROM UNNEST(GENERATE_ARRAY(1, 6000)) AS x;");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string cs =
      "CASE WHEN MOD(id, 2) = 0 THEN COLLATE(s, 'und:ci') ELSE 'X' END";
  ForResidentAndSpillThreads([&] {
    // The key as a plain column, computed in the window, and nested.
    for (const auto& [expr, key] :
         std::vector<std::pair<std::string, std::string>>{
             {cs, "cs"},
             {cs, cs},
             {"STRUCT(" + cs + " AS c)", "cs"},
             {"[" + cs + "]", "cs"}}) {
      SCOPED_TRACE(expr + " / " + key);
      TransactionContext ctx = Begin();
      const auto window = [&](const std::string& table,
                              const std::string& call) {
        return RunSql(ctx, database(),
                      "SELECT id, " + call + " FROM (SELECT id, s, " + expr +
                          " AS cs FROM " + table + ") ORDER BY id;");
      };

      const std::vector<Row> counts =
          window("dt", "COUNT(*) OVER (PARTITION BY " + key + ")");
      const std::vector<Row> numbers = window(
          "dt", "ROW_NUMBER() OVER (PARTITION BY " + key + " ORDER BY id)");
      const std::vector<Row> big =
          window("big", "COUNT(*) OVER (PARTITION BY " + key + ")");
      const std::vector<Row> first =
          RunSql(ctx, database(),
                 "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY " +
                     key + " ORDER BY id) AS rn FROM (SELECT id, s, " + expr +
                     " AS cs FROM dt)) WHERE rn = 1 ORDER BY id;");
      const std::vector<Row> groups =
          RunSql(ctx, database(),
                 "SELECT COUNT(*) FROM (SELECT cs FROM (SELECT " + expr +
                     " AS cs FROM dt) GROUP BY cs);");

      // Odd ids hold untagged 'X'; 2 and 6 hold und:ci 'a'; 4 und:ci 'x'.
      EXPECT_EQ(IntColumn(counts, 1), (std::vector<int64_t>{3, 2, 3, 1, 3, 2}));
      EXPECT_EQ(IntColumn(numbers, 1),
                (std::vector<int64_t>{1, 1, 2, 1, 3, 2}));
      EXPECT_EQ(IntColumn(first, 0), (std::vector<int64_t>{1, 2, 4}));
      EXPECT_EQ(Scalar(groups), 3);
      ASSERT_EQ(big.size(), 6000U);
      EXPECT_EQ(std::ranges::count_if(
                    big, [](const Row& r) { return r[1].AsInt64() == 3000; }),
                6000);
    }
  });
}

// One und:ci key must not fold the untagged keys next to it: `=` is decided
// per pair, whichever side is mixed and whichever join kind asks.
TEST_F(SqlCollationTest, MixedCollationJoinKeysMatchPairByPair) {
  struct Key {
    int64_t id;
    std::string text;
    bool ci;
  };
  const std::array<const char*, 5> kTexts = {"x", "X", "xy", "Xy", "z"};
  // Repeats give the build side duplicate keys that fold differently.
  const auto keys_of = [&](int64_t count, int64_t stride) {
    std::vector<Key> keys;
    for (int64_t id = 1; id <= count; ++id) {
      keys.push_back({id, kTexts[static_cast<size_t>(id * stride) % 5],
                      (id / 5) % 2 == 1});
    }
    return keys;
  };
  const std::vector<Key> left = keys_of(40, 1), right = keys_of(19, 3);
  {
    TransactionContext ctx = Begin();
    for (const auto& [name, keys] :
         {std::pair{"l", &left}, std::pair{"r", &right}}) {
      RunSql(ctx, database(),
             "CREATE TABLE " + std::string(name) + " (id INT64, s STRING);");
      std::string values = "(1000, NULL)";
      for (const Key& key : *keys) {
        values += ", (" + std::to_string(key.id) + ", '" + key.text + "')";
      }
      RunSql(ctx, database(),
             "INSERT INTO " + std::string(name) + " VALUES " + values + ";");
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string mixed =
      "IF(MOD(DIV(id, 5), 2) = 1, COLLATE(s, 'und:ci'), s)";
  const auto matches = [](const Key& a, bool a_ci, const Key& b, bool b_ci) {
    return a_ci || b_ci
               ? FoldCaseForCollation(a.text) == FoldCaseForCollation(b.text)
               : a.text == b.text;
  };
  ForResidentAndSpillThreads([&] {
    for (const auto& [l_mixed, r_mixed] :
         {std::pair{true, false}, {false, true}, {true, true}}) {
      for (const std::string open : {"", "STRUCT("}) {
        const std::string close = open.empty() ? "" : ")";
        const std::string l_sql = "(SELECT id, " + open +
                                  (l_mixed ? mixed : "s") + close +
                                  " AS v FROM l) AS l";
        const std::string r_sql = "(SELECT id, " + open +
                                  (r_mixed ? mixed : "s") + close +
                                  " AS v FROM r) AS r";
        SCOPED_TRACE(l_sql + " JOIN " + r_sql);
        TransactionContext ctx = Begin();
        const auto run = [&](const std::string& sql) {
          return RunSql(ctx, database(), sql);
        };
        std::vector<int64_t> pairs, l_hit, l_miss, r_miss;
        std::vector<uint8_t> r_seen(right.size(), 0);
        for (const Key& a : left) {
          bool hit = false;
          for (size_t i = 0; i < right.size(); ++i) {
            if (matches(a, l_mixed && a.ci, right[i], r_mixed && right[i].ci)) {
              pairs.push_back((a.id * 10000) + right[i].id);
              hit = true;
              r_seen[i] = 1;
            }
          }
          (hit ? l_hit : l_miss).push_back(a.id);
        }
        for (size_t i = 0; i < right.size(); ++i) {
          if (r_seen[i] == 0) {
            r_miss.push_back(right[i].id);
          }
        }
        l_miss.push_back(1000);
        r_miss.push_back(1000);

        const std::vector<Row> inner =
            run("SELECT l.id * 10000 + r.id AS p FROM " + l_sql + " JOIN " +
                r_sql + " ON l.v = r.v ORDER BY p;");
        const std::vector<Row> l_outer =
            run("SELECT l.id FROM " + l_sql + " LEFT JOIN " + r_sql +
                " ON l.v = r.v WHERE r.id IS NULL ORDER BY l.id;");
        const std::vector<Row> full =
            run("SELECT r.id FROM " + l_sql + " FULL JOIN " + r_sql +
                " ON l.v = r.v WHERE l.id IS NULL ORDER BY r.id;");
        const std::vector<Row> semi =
            run("SELECT id FROM " + l_sql + " WHERE EXISTS (SELECT 1 FROM " +
                r_sql + " WHERE r.v = l.v) ORDER BY id;");
        const std::vector<Row> anti = run(
            "SELECT id FROM " + l_sql + " WHERE NOT EXISTS (SELECT 1 FROM " +
            r_sql + " WHERE r.v = l.v) ORDER BY id;");

        EXPECT_EQ(IntColumn(inner, 0), pairs);
        EXPECT_EQ(IntColumn(l_outer, 0), l_miss);
        EXPECT_EQ(IntColumn(full, 0), r_miss);
        EXPECT_EQ(IntColumn(semi, 0), l_hit);
        EXPECT_EQ(IntColumn(anti, 0), l_miss);
        if (open.empty()) {
          const std::vector<Row> in =
              run("SELECT id FROM " + l_sql + " WHERE v IN (SELECT v FROM " +
                  r_sql + ") ORDER BY id;");
          const std::vector<Row> mark =
              run("SELECT id FROM " + l_sql + " WHERE v IN (SELECT v FROM " +
                  r_sql + ") OR id < 0 ORDER BY id;");
          const std::vector<Row> not_in = run(
              "SELECT id FROM " + l_sql + " WHERE v NOT IN (SELECT v FROM " +
              r_sql + " WHERE v IS NOT NULL) ORDER BY id;");
          const std::vector<int64_t> l_miss_text(l_miss.begin(),
                                                 l_miss.end() - 1);
          EXPECT_EQ(IntColumn(in, 0), l_hit);
          EXPECT_EQ(IntColumn(mark, 0), l_hit);
          EXPECT_EQ(IntColumn(not_in, 0), l_miss_text);
        }
      }
    }
  });
}

// A set operation gives its whole output column one collation, so the untagged
// branch folds too and every operator has to see it that way.
TEST_F(SqlCollationTest, UnionWithACollatedBranchFoldsForEveryOperator) {
  ForResidentAndSpillThreads([&] {
    for (const std::string rows :
         {"SELECT 1 AS id, COLLATE('x', 'und:ci') AS v UNION ALL SELECT 2, 'X'",
          "SELECT 2 AS id, 'X' AS v UNION ALL "
          "SELECT 1, COLLATE('x', 'und:ci')"}) {
      SCOPED_TRACE(rows);
      TransactionContext ctx = Begin();
      const std::string with =
          "WITH d AS (" + rows + "), t AS (SELECT 'x' AS k) ";
      const auto ids = [&](const std::string& rest) {
        return IntColumn(
            RunSql(ctx, database(),
                   with + "SELECT d.id FROM d " + rest + " ORDER BY d.id;"),
            0);
      };
      const std::vector<int64_t> both = {1, 2};

      EXPECT_EQ(ids("WHERE d.v = 'x'"), both);
      EXPECT_EQ(ids("JOIN t ON d.v = t.k"), both);
      EXPECT_EQ(ids("LEFT JOIN t ON d.v = t.k WHERE t.k IS NOT NULL"), both);
      EXPECT_EQ(ids("WHERE EXISTS (SELECT 1 FROM t WHERE t.k = d.v)"), both);
      EXPECT_EQ(ids("WHERE d.v IN (SELECT k FROM t)"), both);
      EXPECT_EQ(Scalar(RunSql(ctx, database(),
                              with + "SELECT COUNT(DISTINCT d.v) FROM d;")),
                1);
    }
  });
}

// A probe key that is und:ci only at run time has to find every spelling with
// or without an index, whichever way its collation is hidden.
TEST_F(SqlCollationTest, MixedCollationProbesIgnoreTheChoiceOfIndex) {
  {
    TransactionContext ctx = Begin();
    for (const std::string name : {"idx_plain", "no_idx"}) {
      RunSql(ctx, database(),
             "CREATE TABLE " + name + " (id INT64, k STRING);");
    }
    RunSql(ctx, database(), "CREATE INDEX idx_pk ON idx_plain(k);");
    for (const std::string name : {"idx_plain", "no_idx"}) {
      RunSql(
          ctx, database(),
          "INSERT INTO " + name + " VALUES (1, 'a'), (2, 'A'), (2001, NULL);");
      RunSql(ctx, database(),
             "INSERT INTO " + name +
                 " SELECT i, CONCAT('k', CAST(i AS STRING)) "
                 "FROM UNNEST(GENERATE_ARRAY(3, 2000)) AS i;");
      RunSql(ctx, database(), "ANALYZE TABLE " + name + ";");
    }
    RunSql(ctx, database(),
           "CREATE TABLE pr_ci (id INT64, s STRING COLLATE 'und:ci');");
    RunSql(ctx, database(),
           "INSERT INTO pr_ci VALUES (10, 'a'), (20, NULL), (30, 'zz');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  const std::string pairs_of =
      "SELECT p.id * 10000 + IFNULL(t.id, 0) AS v FROM p ";
  ForResidentAndSpill([&] {
    for (const std::string probe :
         {"SELECT id, COALESCE(s, 'k5') AS k FROM pr_ci LIMIT 10",
          "SELECT id, IF(s IS NULL, 'k5', s) AS k FROM pr_ci LIMIT 10",
          "SELECT id, CASE WHEN s IS NULL THEN 'k5' ELSE s END AS k "
          "FROM pr_ci LIMIT 10",
          "SELECT id, COALESCE(s, 'k5') AS k FROM pr_ci WHERE id < 30 "
          "UNION ALL SELECT 30, 'zz'"}) {
      for (const std::string table : {"idx_plain", "no_idx"}) {
        SCOPED_TRACE(probe + " / " + table);
        TransactionContext ctx = Begin();
        const auto run = [&](const std::string& rest) {
          std::vector<int64_t> ids;
          for (const Row& row :
               RunSql(ctx, database(),
                      "WITH p AS (" + probe + ") " + rest + ";")) {
            ids.push_back(row[0].AsInt64());
          }
          std::ranges::sort(ids);
          return ids;
        };
        const std::string where = " t WHERE t.k = p.k)";

        std::string plan;
        for (const Row& row :
             RunSql(ctx, database(),
                    "EXPLAIN WITH p AS (" + probe + ") " + pairs_of + "JOIN " +
                        table + " t ON p.k = t.k;")) {
          plan += std::string(row[0].AsStringView()) + "\n";
        }
        const auto inner = run(pairs_of + "JOIN " + table + " t ON p.k = t.k");
        const auto outer =
            run(pairs_of + "LEFT JOIN " + table + " t ON p.k = t.k");
        const auto semi = run("SELECT id FROM p WHERE EXISTS (SELECT 1 FROM " +
                              table + where);
        const auto anti =
            run("SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + table +
                where);

        EXPECT_EQ(plan.find("LookupJoin"), std::string::npos) << plan;
        EXPECT_EQ(inner, (std::vector<int64_t>{100001, 100002, 200005}));
        EXPECT_EQ(outer,
                  (std::vector<int64_t>{100001, 100002, 200005, 300000}));
        EXPECT_EQ(semi, (std::vector<int64_t>{10, 20}));
        EXPECT_EQ(anti, (std::vector<int64_t>{30}));
      }
    }
  });
}

// und:ci meeting explicit binary is an error for every join that compares the
// two, as it is for `=`; an index or a hash table must not hide it.
TEST_F(SqlCollationTest, JoinsReportCollationConflicts) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE idx_bin (id INT64, k STRING COLLATE 'binary');");
    RunSql(ctx, database(), "CREATE INDEX idx_bk ON idx_bin(k);");
    RunSql(ctx, database(),
           "CREATE TABLE no_idx (id INT64, k STRING COLLATE 'binary');");
    for (const std::string name : {"idx_bin", "no_idx"}) {
      RunSql(ctx, database(),
             "INSERT INTO " + name + " VALUES (1, 'a'), (2, 'A');");
    }
    RunSql(ctx, database(),
           "INSERT INTO idx_bin SELECT i, CONCAT('k', CAST(i AS STRING)) "
           "FROM UNNEST(GENERATE_ARRAY(3, 2000)) AS i;");
    RunSql(ctx, database(), "ANALYZE TABLE idx_bin;");
    RunSql(ctx, database(),
           "CREATE TABLE pr_ci (id INT64, s STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "INSERT INTO pr_ci VALUES (10, 'a'), (20, NULL);");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    for (const std::string table : {"idx_bin", "no_idx"}) {
      const std::string with =
          "WITH p AS (SELECT id, COALESCE(s, 'k5') AS k FROM pr_ci LIMIT 10) ";
      const std::string all_ci =
          "WITH p AS (SELECT id, s AS k FROM pr_ci LIMIT 10) ";
      // The last two force a nested loop and pin what it reports.
      for (
          const std::string& rest : std::vector<std::string>{
              "SELECT p.id FROM p JOIN " + table + " t ON p.k = t.k",
              "SELECT p.id FROM p LEFT JOIN " + table + " t ON p.k = t.k",
              "SELECT t.id FROM p RIGHT JOIN " + table + " t ON p.k = t.k",
              "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM " + table +
                  " t WHERE t.k = p.k)",
              "SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM " + table +
                  " t WHERE t.k = p.k)",
              "SELECT id FROM p WHERE k IN (SELECT k FROM " + table + ")",
              "SELECT id FROM p WHERE k NOT IN (SELECT k FROM " + table + ")",
              "SELECT t.id FROM " + table + " t WHERE t.k IN (SELECT k FROM p)",
              "SELECT p.id FROM (SELECT id, STRUCT(k AS c) AS k FROM p) p JOIN "
              "(SELECT id, STRUCT(k AS c) AS k FROM " +
                  table + ") t ON p.k = t.k",
              "SELECT p.id FROM p JOIN " + table +
                  " t ON p.k = t.k OR p.id = t.id",
              "SELECT p.id FROM p JOIN " + table +
                  " t ON p.k <= t.k AND p.k >= t.k"}) {
        // The planner keeps EXISTS over declared conflicting columns as a
        // subquery, which no join operator sees.
        for (const std::string& cte :
             rest.find("EXISTS") != std::string::npos
                 ? std::vector<std::string>{with}
                 : std::vector<std::string>{with, all_ci}) {
          SCOPED_TRACE(cte + rest);
          TransactionContext ctx = Begin();
          EXPECT_EQ(SqlStatus(ctx, database(), cte + rest + ";").GetCode(),
                    StatusCode::kInvalidArgument);
        }
      }
      // Another key that differs settles the conjunction without an error.
      TransactionContext ctx = Begin();
      const std::string both = " t ON p.k = t.k AND p.id = t.id";
      EXPECT_TRUE(RunSql(ctx, database(),
                         with + "SELECT p.id FROM p JOIN " + table + both + ";")
                      .empty());
    }
  });
}

// Set operations over a column that is und:ci in some rows only: UNION
// collapses like GROUP BY, EXCEPT and INTERSECT match like NOT IN and IN.
TEST_F(SqlCollationTest, MixedCollationSetOperationsMatchDistinctAndIn) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE t1 (id INT64, s STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "INSERT INTO t1 VALUES (1, 'x'), (2, NULL);");
    for (const std::string name : {"l", "r"}) {
      RunSql(ctx, database(),
             "CREATE TABLE " + name + " (id INT64, s STRING);");
    }
    // Every spelling appears tagged and untagged, some on one side only.
    RunSql(ctx, database(),
           "INSERT INTO l VALUES (1, 'x'), (2, 'X'), (3, 'X'), (4, 'xy'), "
           "(5, 'Xy'), (6, 'z'), (7, 'Q'), (8, 'q'), (9, 'w'), (10, 'W');");
    RunSql(ctx, database(),
           "INSERT INTO r VALUES (1, 'x'), (2, 'xY'), (3, 'XY'), (4, 'q'), "
           "(5, 'Z'), (6, 'v'), (7, 'W');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    TransactionContext ctx = Begin();
    const auto run = [&](const std::string& sql) {
      std::vector<std::string> out;
      for (const Row& row : RunSql(ctx, database(), sql + ";")) {
        out.push_back(row[0].IsNull() ? "<null>"
                                      : std::string(row[0].AsStringView()));
      }
      std::ranges::sort(out);
      return out;
    };
    using Rows = std::vector<std::string>;
    const std::string mixed = "SELECT COALESCE(s, 'X') AS v FROM t1 ";

    EXPECT_EQ(run(mixed + "EXCEPT DISTINCT SELECT 'x' AS v"), (Rows{"X"}));
    EXPECT_EQ(run(mixed + "EXCEPT ALL SELECT 'x' AS v"), (Rows{"X"}));
    EXPECT_EQ(run(mixed + "INTERSECT DISTINCT SELECT 'x' AS v"), (Rows{"x"}));
    EXPECT_EQ(run(mixed + "INTERSECT ALL SELECT 'x' AS v"), (Rows{"x"}));
    EXPECT_EQ(run(mixed + "UNION DISTINCT SELECT 'x' AS v"), (Rows{"X", "x"}));

    // One und:ci input folds the whole result column.
    EXPECT_EQ(run("SELECT s FROM t1 UNION DISTINCT SELECT 'X'").size(), 2U);
    EXPECT_EQ(run("SELECT s FROM t1 EXCEPT DISTINCT SELECT 'X'"),
              (Rows{"<null>"}));
    EXPECT_EQ(run("SELECT 'X' INTERSECT DISTINCT SELECT s FROM t1").size(), 1U);

    const std::string tag_even = "IF(MOD(id, 2) = 0, COLLATE(s, 'und:ci'), s)";
    const std::string tag_odd = "IF(MOD(id, 2) = 1, COLLATE(s, 'und:ci'), s)";
    for (const auto& [lv, rv] : {std::pair{tag_even, std::string("s")},
                                 {std::string("s"), tag_odd},
                                 {tag_even, tag_odd},
                                 {tag_odd, tag_odd}}) {
      SCOPED_TRACE(lv + " vs " + rv);
      const std::string l = "SELECT " + lv + " AS v FROM l";
      const std::string r = "SELECT " + rv + " AS v FROM r";
      const auto count = [&](const std::string& body) {
        return Scalar(
            RunSql(ctx, database(), "SELECT COUNT(*) FROM (" + body + ");"));
      };

      const Rows except = run(l + " EXCEPT DISTINCT " + r);
      const Rows intersect = run(l + " INTERSECT DISTINCT " + r);
      const int64_t unioned = count(l + " UNION DISTINCT " + r);
      const int64_t except_all = count(l + " EXCEPT ALL " + r);
      const int64_t intersect_all = count(l + " INTERSECT ALL " + r);

      const std::string from = "SELECT DISTINCT v FROM (" + l + ") WHERE v ";
      const auto fold = [](Rows rows) {
        for (std::string& row : rows) {
          row = FoldCaseForCollation(row);
        }
        std::ranges::sort(rows);
        return rows;
      };
      EXPECT_EQ(fold(except), fold(run(from + "NOT IN (" + r + ")")));
      EXPECT_EQ(fold(intersect), fold(run(from + "IN (" + r + ")")));
      const std::string both = "(" + l + " UNION ALL " + r + ")";
      EXPECT_EQ(unioned, count("SELECT DISTINCT v FROM " + both));
      EXPECT_EQ(unioned, count("SELECT v FROM " + both + " GROUP BY v"));
      EXPECT_EQ(except_all + intersect_all, 10);
      // The same rows, one STRUCT deep.
      const std::string ls = "SELECT STRUCT(" + lv + " AS c) AS v FROM l";
      const std::string rs = "SELECT STRUCT(" + rv + " AS c) AS v FROM r";
      EXPECT_EQ(count(ls + " EXCEPT DISTINCT " + rs),
                static_cast<int64_t>(except.size()));
      EXPECT_EQ(count(ls + " INTERSECT DISTINCT " + rs),
                static_cast<int64_t>(intersect.size()));
      EXPECT_EQ(count(ls + " UNION DISTINCT " + rs), unioned);
    }

    EXPECT_EQ(SqlStatus(ctx, database(),
                        "SELECT s FROM t1 EXCEPT DISTINCT "
                        "SELECT COLLATE('X', 'binary');")
                  .GetCode(),
              StatusCode::kInvalidArgument);
  });
}

// An outer column keeps its implicit collation inside a correlated subquery:
// meeting a binary column is a conflict, as in a join, unless either side says
// COLLATE().
TEST_F(SqlCollationTest, CorrelatedColumnsKeepTheirImplicitCollation) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(),
           "CREATE TABLE ci_t (id INT64, s STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "INSERT INTO ci_t VALUES (1, 'a');");
    RunSql(ctx, database(),
           "CREATE TABLE bin_t (id INT64, k STRING COLLATE 'binary');");
    RunSql(ctx, database(), "INSERT INTO bin_t VALUES (1, 'A'), (2, 'a');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    // Both orders: a cached scan filter must not serve the other spelling.
    for (const bool explicit_first : {true, false}) {
      for (const bool is_explicit : {explicit_first, !explicit_first}) {
        const auto wrap = [&](const std::string& expr) {
          return is_explicit ? "COLLATE(" + expr + ", 'und:ci')" : expr;
        };
        for (const std::string& match : std::vector<std::string>{
                 wrap("ci_t.s") + " = bin_t.k", "bin_t.k = " + wrap("ci_t.s"),
                 wrap("COALESCE(ci_t.s, 'x')") + " = bin_t.k",
                 "bin_t.k IN ('zz', " + wrap("ci_t.s") + ")"}) {
          const std::string from = " FROM bin_t WHERE " + match + ")";
          for (const auto& [sql, want] :
               std::vector<std::pair<std::string, std::vector<int64_t>>>{
                   {"SELECT id FROM ci_t WHERE EXISTS (SELECT 1" + from, {1}},
                   {"SELECT id FROM ci_t WHERE NOT EXISTS (SELECT 1" + from,
                    {}},
                   {"SELECT (SELECT COUNT(*)" + from + " AS n FROM ci_t", {2}},
                   {"SELECT id FROM ci_t WHERE (SELECT COUNT(*)" + from +
                        " = 2",
                    {1}}}) {
            SCOPED_TRACE(sql);
            TransactionContext ctx = Begin();
            if (is_explicit) {
              EXPECT_EQ(IntColumn(RunSql(ctx, database(), sql + ";"), 0), want);
            } else {
              EXPECT_EQ(SqlStatus(ctx, database(), sql + ";").GetCode(),
                        StatusCode::kInvalidArgument);
            }
          }
        }
      }
    }
    TransactionContext ctx = Begin();
    const auto count = [&](const std::string& inner) {
      return Scalar(
          RunSql(ctx, database(),
                 "SELECT (SELECT COUNT(*) FROM bin_t WHERE ci_t.s = " + inner +
                     ") FROM ci_t;"));
    };
    EXPECT_EQ(count("COLLATE(bin_t.k, 'und:ci')"), 2);
    EXPECT_EQ(count("COLLATE(bin_t.k, 'binary')"), 1);
  });
}

// NaN in a STRUCT is unordered against everything, as in an ARRAY.
TEST_F(SqlCollationTest, NanStructFieldsAreUnordered) {
  TransactionContext ctx = Begin();
  RunSql(ctx, database(),
         "CREATE TABLE nan_t (id INT64, s STRUCT<x FLOAT64, y INT64>);");
  RunSql(ctx, database(),
         "INSERT INTO nan_t VALUES (1, STRUCT(CAST('nan' AS FLOAT64), 1)), "
         "(2, STRUCT(1.0, 1)), (3, STRUCT(NULL, 1));");
  for (const std::string op : {"<", "<=", ">", ">="}) {
    SCOPED_TRACE(op);
    const std::vector<int64_t> want =
        op.size() == 2 ? std::vector<int64_t>{2} : std::vector<int64_t>{};

    EXPECT_EQ(IntColumn(RunSql(ctx, database(),
                               "SELECT id FROM nan_t WHERE s " + op +
                                   " STRUCT(1.0 AS x, 1 AS y) ORDER BY id;"),
                        0),
              want);
    EXPECT_EQ(IntColumn(RunSql(ctx, database(),
                               "SELECT id FROM nan_t WHERE [s] " + op +
                                   " [STRUCT(1.0 AS x, 1 AS y)] ORDER BY id;"),
                        0),
              want);
  }
}

// Whether a build row is explicit binary or untagged decides if an und:ci probe
// conflicts, not which of the two comes first.
TEST_F(SqlCollationTest, ExistenceJoinsIgnoreTheOrderOfMixedBuildTags) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE TABLE b_mix (id INT64, k STRING);");
    // Enough repeats for the parallel build to split them.
    RunSql(ctx, database(),
           "INSERT INTO b_mix SELECT i, IF(i <= 2 OR MOD(i, 3) = 0, 'a', "
           "CONCAT('k', CAST(i AS STRING))) "
           "FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS i;");
    for (const std::string type : {"und:ci", "binary"}) {
      const std::string name = type == "binary" ? "p_bin" : "p_ci";
      RunSql(ctx, database(),
             "CREATE TABLE " + name + " (id INT64, k STRING COLLATE '" + type +
                 "');");
      RunSql(ctx, database(),
             "INSERT INTO " + name + " VALUES (1, 'a'), (2, 'zz');");
    }
    RunSql(ctx, database(), "CREATE TABLE p_none (id INT64, k STRING);");
    RunSql(ctx, database(), "INSERT INTO p_none VALUES (1, 'a'), (2, 'zz');");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    // One tagged row: the first or the last of its key.
    for (const std::string tagged : {"1", "4998"}) {
      for (const auto& [tag, conflicts] :
           {std::pair{"binary", "p_ci"}, {"und:ci", "p_bin"}}) {
        for (const std::string open : {"", "STRUCT("}) {
          const std::string close = open.empty() ? "" : " AS c)";
          const std::string with =
              "WITH bm AS (SELECT id, " + open + "IF(id = " + tagged +
              ", COLLATE(k, '" + tag + "'), k)" + close + " AS k FROM b_mix) ";
          for (const std::string probe : {"p_ci", "p_bin", "p_none"}) {
            const std::string from = "SELECT id FROM (SELECT id, " + open +
                                     "k" + close + " AS k FROM " + probe +
                                     ") p WHERE ";
            for (const auto& [where, want] :
                 std::vector<std::pair<std::string, std::vector<int64_t>>>{
                     {"k IN (SELECT k FROM bm)", {1}},
                     {"k IN (SELECT k FROM bm) OR id < 0", {1}},
                     {"k NOT IN (SELECT k FROM bm)", {2}},
                     {"EXISTS (SELECT 1 FROM bm WHERE bm.k = p.k)", {1}},
                     {"NOT EXISTS (SELECT 1 FROM bm WHERE bm.k = p.k)", {2}}}) {
              const std::string sql = with + from + where + " ORDER BY id;";
              SCOPED_TRACE(sql);
              TransactionContext ctx = Begin();
              if (probe == conflicts) {
                EXPECT_EQ(SqlStatus(ctx, database(), sql).GetCode(),
                          StatusCode::kInvalidArgument);
              } else {
                EXPECT_EQ(IntColumn(RunSql(ctx, database(), sql), 0), want);
              }
            }
          }
        }
      }
    }
  });
}

// Small inputs used to send EXISTS over a derived table to a nested loop, which
// stops at the first match and so missed a conflict further down.
TEST_F(SqlCollationTest, ExistsOverSmallDerivedTablesHashesAndConflicts) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE TABLE b_two (id INT64, k STRING);");
    RunSql(ctx, database(), "INSERT INTO b_two VALUES (1, 'a'), (2, 'a');");
    RunSql(ctx, database(),
           "CREATE TABLE p_ci (id INT64, k STRING COLLATE 'und:ci');");
    RunSql(ctx, database(), "INSERT INTO p_ci VALUES (1, 'a');");
    RunSql(ctx, database(), "CREATE TABLE p_none (id INT64, k STRING);");
    RunSql(ctx, database(),
           "INSERT INTO p_none VALUES (1, 'a'), (2, 'A'), (3, NULL);");
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  ForResidentAndSpillThreads([&] {
    for (const std::string binary : {"1", "2"}) {
      for (const bool negated : {false, true}) {
        const auto query = [&](const std::string& probe) {
          return "WITH bm AS (SELECT id, IF(id = " + binary +
                 ", COLLATE(k, 'binary'), k) AS k FROM b_two) SELECT id FROM " +
                 probe + " WHERE " + (negated ? "NOT " : "") +
                 "EXISTS (SELECT 1 FROM bm WHERE bm.k = " + probe +
                 ".k) ORDER BY id;";
        };
        SCOPED_TRACE(query("p_ci"));
        TransactionContext ctx = Begin();
        std::string plan;
        for (const Row& row :
             RunSql(ctx, database(), "EXPLAIN " + query("p_ci"))) {
          plan += std::string(row[0].AsStringView()) + "\n";
        }

        const Status conflict = SqlStatus(ctx, database(), query("p_ci"));
        const std::vector<Row> plain = RunSql(ctx, database(), query("p_none"));

        // Below an aggregate NOT EXISTS becomes a mark join instead.
        const auto counted = [&](const std::string& probe) {
          std::string sql = query(probe);
          sql.replace(sql.find("SELECT id FROM " + probe), 9,
                      "SELECT COUNT(*)");
          return sql.substr(0, sql.find(" ORDER BY")) + ";";
        };
        EXPECT_EQ(SqlStatus(ctx, database(), counted("p_ci")).GetCode(),
                  StatusCode::kInvalidArgument);
        EXPECT_EQ(Scalar(RunSql(ctx, database(), counted("p_none"))),
                  static_cast<int64_t>(plain.size()));
        EXPECT_EQ(plan.find("NestedLoop"), std::string::npos) << plan;
        EXPECT_EQ(conflict.GetCode(), StatusCode::kInvalidArgument);
        EXPECT_EQ(IntColumn(plain, 0), negated ? (std::vector<int64_t>{2, 3})
                                               : (std::vector<int64_t>{1}));
      }
    }
  });
}

// Seeking a byte-ordered index with an und:ci key reads all of it once per
// probe row, so such a join hashes even when the derived table hides the key.
TEST_F(SqlCollationTest, HiddenCaseInsensitiveKeysHashInsteadOfSeeking) {
  {
    TransactionContext ctx = Begin();
    RunSql(ctx, database(), "CREATE TABLE big (id INT64, k STRING, v INT64);");
    RunSql(ctx, database(), "CREATE INDEX idx_big_k ON big(k);");
    RunSql(ctx, database(),
           "INSERT INTO big SELECT i, CONCAT('key_', LPAD(CAST(i AS STRING), "
           "5, '0')), i FROM UNNEST(GENERATE_ARRAY(0, 19999)) AS i;");
    RunSql(ctx, database(), "ANALYZE TABLE big;");
    for (const std::string collate : {"", " COLLATE 'und:ci'"}) {
      const std::string name = collate.empty() ? "s_plain" : "s_ci";
      const std::string text = std::string("CONCAT('") +
                               (collate.empty() ? "key" : "Key") +
                               "_', LPAD(CAST(i AS STRING), 5, '0'))";
      RunSql(ctx, database(),
             "CREATE TABLE " + name + " (id INT64, k STRING" + collate +
                 ", s STRUCT<c STRING" + collate + ">, a ARRAY<STRING" +
                 collate + ">);");
      RunSql(ctx, database(),
             "INSERT INTO " + name + " SELECT i, " + text + ", STRUCT(" + text +
                 " AS c), [" + text +
                 "] FROM UNNEST(GENERATE_ARRAY(0, 19)) AS i;");
      RunSql(ctx, database(), "ANALYZE TABLE " + name + ";");
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  for (const std::string probe :
       {"SELECT id, MIN(COALESCE(k, 'x')) AS k FROM $ GROUP BY id",
        "SELECT id, MAX(k) AS k FROM $ GROUP BY id",
        "SELECT id, ANY_VALUE(COALESCE(k, 'x')) AS k FROM $ GROUP BY id",
        "SELECT COALESCE(k, 'x') AS k, COUNT(*) AS n FROM $ GROUP BY 1",
        "SELECT id, COALESCE(s.c, 'k5') AS k FROM $",
        "SELECT id, s.c AS k FROM $",
        "SELECT id, COALESCE(a[SAFE_OFFSET(0)], 'k5') AS k FROM $",
        "SELECT id, COALESCE(k, 'x') AS k FROM $ UNION ALL "
        "SELECT 77, 'zz'"}) {
    for (const std::string table : {"s_ci", "s_plain"}) {
      std::string source = probe;
      source.replace(source.find('$'), 1, table);
      const std::string sql = "SELECT COUNT(*) * 1000 + SUM(b.v) FROM (" +
                              source + ") p JOIN big b ON p.k = b.k;";
      SCOPED_TRACE(sql);
      TransactionContext ctx = Begin();
      std::string plan;
      for (const Row& row : RunSql(ctx, database(), "EXPLAIN " + sql)) {
        plan += std::string(row[0].AsStringView()) + "\n";
      }

      const int64_t got = Scalar(RunSql(ctx, database(), sql));

      EXPECT_EQ(got, 20190);
      // A set operation reaches the join from another memo, which may or may
      // not tell its plain text from und:ci.
      if (table == "s_ci" || probe.find("UNION ALL") == std::string::npos) {
        EXPECT_EQ(plan.find("LookupJoin") == std::string::npos, table == "s_ci")
            << plan;
      }
    }
  }
}

}  // namespace tinylamb
