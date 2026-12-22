/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "benchmark/tpch_queries.hpp"
#include "benchmark/tpch_standard_queries.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::string FormatRows(const std::vector<Row>& rows) {
  std::ostringstream out;
  for (const Row& row : rows) {
    out << row << '\n';
  }
  return out.str();
}

class TpchStandardTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL execute_query frontend is unavailable";
    }
    db_name_ = "tpch_standard_test_" + RandomString(12);
    StatusOr<std::unique_ptr<Database>> db_or = Database::Create(db_name_);
    ASSERT_SUCCESS(db_or.GetStatus());
    db_ = db_or.MoveValue();
  }

  void TearDown() override {
    if (db_ != nullptr) {
      db_->DeleteAll();
      db_.reset();
    }
  }

  void ExecOk(std::string_view sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      static_cast<void>(ctx.Abort());
      FAIL() << "SQL failed: " << sql << "\nerror: " << engine.LastError()
             << " (" << res.GetStatus().GetMessage() << ")";
    }
    static_cast<void>(res.Value().Drain());
    const Status drain_status = res.Value().GetStatus();
    if (drain_status != Status::kSuccess) {
      static_cast<void>(ctx.Abort());
      FAIL() << "SQL drain failed: " << sql
             << "\nerror: " << drain_status.GetMessage();
    }
    ASSERT_SUCCESS(ctx.PreCommit()) << "commit failed for: " << sql;
  }

  std::string ExecExpectError(std::string_view sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      const std::string msg = engine.LastError().empty()
                                  ? res.GetStatus().GetMessage()
                                  : engine.LastError();
      static_cast<void>(ctx.Abort());
      return msg.empty() ? std::string(ToString(res.GetStatus())) : msg;
    }
    static_cast<void>(res.Value().Drain());
    const Status drain_status = res.Value().GetStatus();
    if (drain_status != Status::kSuccess) {
      static_cast<void>(ctx.Abort());
      return drain_status.GetMessage().empty()
                 ? std::string(ToString(drain_status))
                 : drain_status.GetMessage();
    }
    const Status commit_status = ctx.PreCommit();
    if (commit_status != Status::kSuccess) {
      return std::string(ToString(commit_status));
    }
    ADD_FAILURE() << "expected SQL to fail, but it succeeded: " << sql;
    return "";
  }

  bool QueryRows(std::string_view sql, std::vector<Row>* out,
                 std::string* error) {
    out->clear();
    TransactionContext ctx = db_->BeginReadOnlyContext();
    SqlEngine engine(*db_);
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      *error = engine.LastError().empty() ? res.GetStatus().GetMessage()
                                          : engine.LastError();
      static_cast<void>(ctx.Abort());
      return false;
    }
    res.Value().ForEach([&](const Row& row) { out->push_back(row); });
    if (const Status st = res.Value().GetStatus(); st != Status::kSuccess) {
      *error = st.GetMessage();
      static_cast<void>(ctx.Abort());
      return false;
    }
    if (const Status st = ctx.PreCommit(); st != Status::kSuccess) {
      *error = std::string(ToString(st));
      return false;
    }
    return true;
  }

  void CreateStandardSchema() {
    for (const std::string_view ddl : kTpchStandardDdl) {
      ASSERT_NO_FATAL_FAILURE(ExecOk(ddl));
    }
  }

  void InsertTinyFixture() {
    // Region & nations (PERU is used by Q20 and Q21).
    ExecOk("INSERT INTO region VALUES (1, 'AMERICA', 'r1');");
    ExecOk("INSERT INTO nation VALUES (17, 'PERU', 1, 'n17');");
    ExecOk("INSERT INTO nation VALUES (24, 'UNITED STATES', 1, 'n24');");

    // Suppliers: 1 & 2 in PERU, 3 in UNITED STATES.
    ExecOk(
        "INSERT INTO supplier VALUES "
        "(1, 'Supplier#000000001', 'addr1', 17, '27-111', 100.00, 's1'),"
        "(2, 'Supplier#000000002', 'addr2', 17, '27-222', 200.00, 's2'),"
        "(3, 'Supplier#000000003', 'addr3', 24, '34-333', 300.00, 's3');");

    // Customers (one with orders, one without for Q22).
    ExecOk(
        "INSERT INTO customer VALUES "
        "(1, 'Customer#1', 'caddr1', 17, '13-111', 500.00, 'BUILDING', 'c1'),"
        "(2, 'Customer#2', 'caddr2', 24, '31-222', 900.00, 'AUTOMOBILE', "
        "'c2');");

    // Parts:
    //   10: matches Q19 branch 1 (Brand#53, SM CASE, size 3) AND Q20 ('tan%').
    //   20: matches Q19 branch 2 (Brand#41, MED BOX, size 8), not Q20.
    //   30: matches Q19 branch 3 (Brand#21, LG PACK, size 12), not Q20.
    //   40: matches Q20 ('tan%') for non-qualifying availqty check.
    ExecOk(
        "INSERT INTO part VALUES "
        "(10, 'tan almond', 'Mfgr#1', 'Brand#53', 'PROMO BRASS', 3, "
        "'SM CASE', 100.00, 'p10'),"
        "(20, 'blue steel', 'Mfgr#2', 'Brand#41', 'SMALL TIN', 8, "
        "'MED BOX', 200.00, 'p20'),"
        "(30, 'red copper', 'Mfgr#3', 'Brand#21', 'LARGE COPPER', 12, "
        "'LG PACK', 300.00, 'p30'),"
        "(40, 'tan rose', 'Mfgr#4', 'Brand#11', 'ECONOMY STEEL', 5, "
        "'WRAP CASE', 50.00, 'p40');");

    // Partsupp:
    //   (10, 1): availqty 100 > 0.5 * 10 (1996 lineitem) -> Q20 match (supp 1).
    //   (40, 2): availqty 5 <= 0.5 * 20 (1996 lineitem) -> Q20 excluded.
    //   (10, 3): availqty 100, but supp 3 is not in PERU -> Q20 excluded.
    ExecOk(
        "INSERT INTO partsupp VALUES "
        "(10, 1, 100, 10.00, 'ps10_1'),"
        "(20, 2, 50, 20.00, 'ps20_2'),"
        "(30, 1, 50, 30.00, 'ps30_1'),"
        "(40, 2, 5, 5.00, 'ps40_2'),"
        "(10, 3, 100, 10.00, 'ps10_3');");

    // Orders (status 'F' for Q21):
    //   100: multi-supplier (1 late, 2 on-time) -> Q21 counts supp 1.
    //   101: multi-supplier (1 late, 2 late)    -> Q21 excludes both.
    //   102: single-supplier (1 late)           -> Q21 excludes.
    //   103: status 'O' (1 late, 3 on-time)     -> Q21 excludes.
    ExecOk(
        "INSERT INTO orders VALUES "
        "(100, 1, 'F', 1000.00, DATE '1996-03-01', '1-URGENT', 'Clerk#1', 0, "
        "'o100'),"
        "(101, 1, 'F', 2000.00, DATE '1996-04-01', '2-HIGH', 'Clerk#2', 0, "
        "'o101'),"
        "(102, 1, 'F', 500.00, DATE '1995-05-01', '3-MEDIUM', 'Clerk#3', 0, "
        "'o102'),"
        "(103, 1, 'O', 700.00, DATE '1996-06-01', '4-NOT SPECIFIED', "
        "'Clerk#4', "
        "0, 'o103');");

    // Lineitems:
    //   (100,1): part 10, supp 1, qty 10, 1996, late, AIR/DELIVER IN PERSON
    //            -> Q19 branch 1 (100 * 0.9 = 90), Q20 sum(10,1)=10, Q21 hit.
    //   (100,2): part 20, supp 2, qty 20, 1996, on-time, AIR REG/DELIVER IN
    //            PERSON -> Q19 branch 2 (200 * 0.8 = 160).
    //   (101,1): part 30, supp 1, qty 30, 1996, late, AIR/DELIVER IN PERSON
    //            -> Q19 branch 3 (300 * 0.9 = 270).
    //   (101,2): part 40, supp 2, qty 20, 1996, late, TRUCK -> Q20 sum(40,2)=20
    //            (not Q19).
    //   (102,1): part 10, supp 1, qty 4, 1995 (outside Q20 1996 & Q19 qty>=5),
    //            late.
    //   (103,1): part 10, supp 1, qty 10, 1997 (outside Q20 1996), late, RAIL
    //            (not Q19).
    //   (103,2): part 10, supp 3, qty 10, 1996, on-time, SHIP (not Q19).
    ExecOk(
        "INSERT INTO lineitem VALUES "
        "(100, 10, 1, 1, 10, 100.00, 0.10, 0.05, 'R', 'F', DATE '1996-03-10', "
        "DATE '1996-03-12', DATE '1996-03-20', 'DELIVER IN PERSON', 'AIR', "
        "'l1'),"
        "(100, 20, 2, 2, 20, 200.00, 0.20, 0.05, 'A', 'F', DATE '1996-03-10', "
        "DATE '1996-03-20', DATE '1996-03-15', 'DELIVER IN PERSON', 'AIR REG', "
        "'l2'),"
        "(101, 30, 1, 1, 30, 300.00, 0.10, 0.05, 'R', 'F', DATE '1996-04-10', "
        "DATE '1996-04-12', DATE '1996-04-20', 'DELIVER IN PERSON', 'AIR', "
        "'l3'),"
        "(101, 40, 2, 2, 20, 150.00, 0.00, 0.05, 'R', 'F', DATE '1996-04-10', "
        "DATE '1996-04-12', DATE '1996-04-25', 'NONE', 'TRUCK', 'l4'),"
        "(102, 10, 1, 1, 4, 80.00, 0.00, 0.05, 'N', 'F', DATE '1995-05-10', "
        "DATE '1995-05-12', DATE '1995-05-20', 'DELIVER IN PERSON', 'AIR', "
        "'l5'),"
        "(103, 10, 1, 1, 10, 90.00, 0.00, 0.05, 'N', 'O', DATE '1997-06-10', "
        "DATE '1997-06-12', DATE '1997-06-20', 'DELIVER IN PERSON', 'RAIL', "
        "'l6'),"
        "(103, 10, 3, 2, 10, 90.00, 0.00, 0.05, 'N', 'O', DATE '1996-06-10', "
        "DATE '1996-06-20', DATE '1996-06-15', 'NONE', 'SHIP', 'l7');");
  }

  std::string db_name_;
  std::unique_ptr<Database> db_;
};

TEST(TpchStandardQueriesTest, ReusesDefaultExceptQ19Q20Q21AndScalesQ11) {
  for (size_t i = 0; i < kTpchStandardQueries.size(); ++i) {
    if (i == 18 || i == 19 || i == 20) {
      EXPECT_NE(kTpchStandardQueries[i], kTpchBenchmarkQueries[i])
          << "Q" << (i + 1);
    } else {
      EXPECT_EQ(kTpchStandardQueries[i], kTpchBenchmarkQueries[i])
          << "Q" << (i + 1);
    }
  }

  const std::string q11_sf1 = TpchStandardQueryText(10, 1.0);
  const std::string q11_sf10 = TpchStandardQueryText(10, 10.0);

  EXPECT_EQ(q11_sf1, TpchBenchmarkQueryText(10, 1.0));
  EXPECT_EQ(q11_sf10, TpchBenchmarkQueryText(10, 10.0));
  EXPECT_NE(q11_sf1, q11_sf10);
  EXPECT_EQ(kTpchStandardQueries[18].find("WHERE p_partkey = l_partkey AND"),
            std::string_view::npos);
  EXPECT_EQ(kTpchStandardQueries[19].find("selected_parts"),
            std::string_view::npos);
  EXPECT_NE(kTpchStandardQueries[20].find("EXISTS"), std::string_view::npos);
  EXPECT_NE(kTpchStandardQueries[20].find("NOT EXISTS"),
            std::string_view::npos);
  EXPECT_EQ(kTpchStandardQueries[20].find("only_late"), std::string_view::npos);
}

TEST_F(TpchStandardTest, StandardDdlDeclaresAndEnforcesConstraints) {
  ASSERT_NO_FATAL_FAILURE(CreateStandardSchema());

  constexpr std::array<std::string_view, 8> kTableNames = {
      "region", "nation",   "supplier", "customer",
      "part",   "partsupp", "orders",   "lineitem"};
  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    size_t total_columns = 0;
    for (const std::string_view name : kTableNames) {
      StatusOr<Table> tbl_or = db_->GetTable(ctx, name);
      ASSERT_SUCCESS(tbl_or.GetStatus()) << name;
      const Schema& schema = tbl_or.Value().GetSchema();
      total_columns += schema.ColumnCount();
      for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
        EXPECT_TRUE(schema.GetColumn(c).IsNotNull())
            << name << "." << schema.GetColumn(c).Name().name;
      }
    }
    EXPECT_EQ(total_columns, 61U);

    const auto expect_constraint = [&](std::string_view table_name,
                                       std::string_view col_name,
                                       Constraint::ConstraintType expected) {
      StatusOr<Table> tbl_or = db_->GetTable(ctx, table_name);
      ASSERT_SUCCESS(tbl_or.GetStatus()) << table_name;
      const Schema& schema = tbl_or.Value().GetSchema();
      const int off = schema.Offset(ColumnName(std::string(col_name)));
      ASSERT_GE(off, 0) << table_name << "." << col_name;
      EXPECT_EQ(
          schema.GetColumn(static_cast<slot_t>(off)).GetConstraint().ctype,
          expected)
          << table_name << "." << col_name;
    };
    auto expect_fk = [&](std::string_view table_name,
                         std::string_view col_name) {
      StatusOr<Table> tbl_or = db_->GetTable(ctx, table_name);
      ASSERT_SUCCESS(tbl_or.GetStatus()) << table_name;
      const bool found = std::ranges::any_of(
          tbl_or.Value().EnforcedForeignKeys(), [&](const TableForeignKey& fk) {
            return fk.child_columns.size() == 1 &&
                   IdentifierEquals(fk.child_columns[0], col_name);
          });
      EXPECT_TRUE(found) << table_name << "." << col_name;
    };
    expect_constraint("region", "r_regionkey", Constraint::kPrimaryKey);
    expect_constraint("nation", "n_nationkey", Constraint::kPrimaryKey);
    expect_fk("nation", "n_regionkey");
    expect_constraint("supplier", "s_suppkey", Constraint::kPrimaryKey);
    expect_fk("supplier", "s_nationkey");
    expect_constraint("customer", "c_custkey", Constraint::kPrimaryKey);
    expect_fk("customer", "c_nationkey");
    expect_constraint("part", "p_partkey", Constraint::kPrimaryKey);
    expect_fk("partsupp", "ps_partkey");
    expect_fk("partsupp", "ps_suppkey");
    expect_constraint("orders", "o_orderkey", Constraint::kPrimaryKey);
    expect_fk("orders", "o_custkey");
    expect_fk("lineitem", "l_orderkey");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_NO_FATAL_FAILURE(InsertTinyFixture());

  EXPECT_FALSE(
      ExecExpectError("INSERT INTO region VALUES (2, NULL, 'bad');").empty());
  EXPECT_FALSE(
      ExecExpectError("INSERT INTO region VALUES (1, 'DUP', 'bad');").empty());
  EXPECT_FALSE(
      ExecExpectError("INSERT INTO nation VALUES (99, 'NOPE', 999, 'bad');")
          .empty());
  EXPECT_FALSE(ExecExpectError("INSERT INTO partsupp VALUES "
                               "(10, 1, 1, 1.00, 'dup_comp_pk');")
                   .empty());
  EXPECT_FALSE(ExecExpectError("INSERT INTO partsupp VALUES "
                               "(999, 1, 1, 1.00, 'bad_fk');")
                   .empty());
}

TEST_F(TpchStandardTest, CompositeLineitemForeignKeyIsEnforced) {
  for (size_t i = 0; i < 7; ++i) {
    ASSERT_NO_FATAL_FAILURE(ExecOk(kTpchStandardDdl[i]));
  }

  ASSERT_NO_FATAL_FAILURE(ExecOk(
      R"sql(CREATE TABLE lineitem (
        l_orderkey INT64 NOT NULL,
        l_partkey INT64 NOT NULL,
        l_suppkey INT64 NOT NULL,
        l_linenumber INT64 NOT NULL,
        PRIMARY KEY (l_orderkey, l_linenumber),
        FOREIGN KEY (l_orderkey) REFERENCES orders(o_orderkey),
        FOREIGN KEY (l_partkey, l_suppkey)
          REFERENCES partsupp(ps_partkey, ps_suppkey));)sql"));

  {
    TransactionContext ctx = db_->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, li, db_->GetTable(ctx, "lineitem"));
    EXPECT_EQ(li.EnforcedForeignKeys().size(), 2U);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(TpchStandardTest, All22StandardQueriesExecuteAndMatchOnQ19Q20Q21) {
  ASSERT_NO_FATAL_FAILURE(CreateStandardSchema());

  for (size_t i = 0; i < kTpchStandardQueries.size(); ++i) {
    std::vector<Row> rows;
    std::string error;
    EXPECT_TRUE(QueryRows(TpchStandardQueryText(i, 1.0), &rows, &error))
        << "empty-DB Q" << (i + 1) << " failed: " << error;
  }

  ASSERT_NO_FATAL_FAILURE(InsertTinyFixture());
  ASSERT_NO_FATAL_FAILURE(ExecOk("ANALYZE;"));

  for (size_t i = 0; i < kTpchStandardQueries.size(); ++i) {
    std::vector<Row> rows;
    std::string error;
    EXPECT_TRUE(QueryRows(TpchStandardQueryText(i, 1.0), &rows, &error))
        << "populated-DB Q" << (i + 1) << " failed: " << error;
  }

  for (const size_t idx : {size_t{18}, size_t{19}, size_t{20}}) {
    std::vector<Row> std_rows;
    std::vector<Row> def_rows;
    std::string std_err;
    std::string def_err;
    ASSERT_TRUE(QueryRows(TpchStandardQueryText(idx, 1.0), &std_rows, &std_err))
        << "standard Q" << (idx + 1) << " failed: " << std_err;
    ASSERT_TRUE(
        QueryRows(TpchBenchmarkQueryText(idx, 1.0), &def_rows, &def_err))
        << "default Q" << (idx + 1) << " failed: " << def_err;
    ASSERT_EQ(std_rows.size(), 1U) << "Q" << (idx + 1) << ":\n"
                                   << FormatRows(std_rows);
    EXPECT_FALSE(std_rows[0][0].IsNull()) << "Q" << (idx + 1);
    EXPECT_EQ(std_rows, def_rows)
        << "Q" << (idx + 1) << " mismatch:\nstandard:\n"
        << FormatRows(std_rows) << "default:\n"
        << FormatRows(def_rows);
    if (idx == 18) {
      const Value& rev = std_rows[0][0];
      ASSERT_TRUE(rev.type == ValueType::kNumeric ||
                  rev.type == ValueType::kDouble)
          << rev;
      const double rev_d = rev.type == ValueType::kNumeric
                               ? rev.value.numeric_value.ToDouble()
                               : rev.value.double_value;
      EXPECT_DOUBLE_EQ(rev_d, 520.0);
    } else if (idx == 19) {
      EXPECT_EQ(std_rows[0][0].value.varchar_value, "Supplier#000000001");
      EXPECT_EQ(std_rows[0][1].value.varchar_value, "addr1");
    } else {
      EXPECT_EQ(std_rows[0][0].value.varchar_value, "Supplier#000000001");
      EXPECT_EQ(std_rows[0][1].value.int_value, 1);
    }
  }
}

}  // namespace
}  // namespace tinylamb
