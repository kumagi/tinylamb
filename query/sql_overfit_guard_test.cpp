/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/decision_trace.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "plan/optimizer.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/overfit_witness_test.hpp"
#include "query/query_data.hpp"
#include "query/sql_engine.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::overfit_guard {
namespace {

class ScopedEnvVar {
 public:
  ScopedEnvVar(const char* name, const char* value) : name_(name) {
    if (const char* prev = platform::GetEnv(name)) {
      had_prev_ = true;
      prev_ = prev;
    }
    if (value != nullptr) {
      platform::SetEnv(name, value);
    } else {
      platform::UnsetEnv(name);
    }
  }
  ScopedEnvVar(const ScopedEnvVar&) = delete;
  ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;
  ~ScopedEnvVar() {
    if (had_prev_) {
      platform::SetEnv(name_, prev_.c_str());
    } else {
      platform::UnsetEnv(name_);
    }
  }

 private:
  const char* name_;
  bool had_prev_{false};
  std::string prev_;
};

std::string MakeBulkPairInsert(const std::string& table, const std::string& c1,
                               const std::string& c2, const std::string& c3,
                               int domain, int repeats) {
  std::ostringstream oss;
  oss << "INSERT INTO " << table << " (" << c1 << ", " << c2 << ", " << c3
      << ") VALUES ";
  bool first = true;
  int seq = 0;
  for (int r = 0; r < repeats; ++r) {
    for (int i = 0; i < domain; ++i) {
      for (int j = 0; j < domain; ++j) {
        if (!first) {
          oss << ", ";
        }
        first = false;
        oss << "(" << i << ", " << j << ", " << (++seq) << ")";
      }
    }
  }
  return oss.str();
}

class SqlOverfitGuardTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL parser unavailable";
    }
  }
};

TEST_F(SqlOverfitGuardTest,
       CompositeEquiJoinOrderByIsInvariantToRenameAndPredicateOrder) {
  // Length-inverting rename map: `x` (len 1) -> `col_omega_extremely_long`
  // (len 24) and `y` (len 1) -> `b` (len 1), flipping length-prefixed
  // ExpressionIdentity order ("1:x" < "1:y" vs "1:b" < "24:col_omega_...").
  const std::unordered_map<std::string, std::string> rename_map = {
      {"r0", "rel_zeta_long_0"},         {"r1", "a1"},
      {"x", "col_omega_extremely_long"}, {"y", "b"},
      {"v0", "payload_alpha"},           {"v1", "p"},
  };

  const std::vector<std::string> base_setup = {
      "CREATE TABLE r0(x INT64, y INT64, v0 INT64)",
      "CREATE TABLE r1(x INT64, y INT64, v1 INT64)",
      MakeBulkPairInsert("r0", "x", "y", "v0", 12, 2),
      MakeBulkPairInsert("r1", "x", "y", "v1", 12, 2),
      "ANALYZE",
  };

  const std::string q_base =
      "SELECT r0.x, r0.y, r0.v0 + r1.v1 "
      "FROM r0 JOIN r1 ON r0.x = r1.x AND r0.y = r1.y "
      "ORDER BY r0.x ASC, r0.y ASC, r0.v0 ASC, r1.v1 ASC";
  const std::string q_swapped_conjuncts =
      "SELECT r0.x, r0.y, r0.v0 + r1.v1 "
      "FROM r0 JOIN r1 ON r0.y = r1.y AND r1.x = r0.x "
      "ORDER BY r0.x ASC, r0.y ASC, r0.v0 ASC, r1.v1 ASC";
  const std::string q_where_form =
      "SELECT r0.x, r0.y, r0.v0 + r1.v1 "
      "FROM r1, r0 "
      "WHERE r1.y = r0.y AND r1.x = r0.x "
      "ORDER BY r0.x ASC, r0.y ASC, r0.v0 ASC, r1.v1 ASC";
  const std::string q_second_col_order =
      "SELECT r0.y, r0.x, r0.v0 + r1.v1 "
      "FROM r0 JOIN r1 ON r0.x = r1.x AND r0.y = r1.y "
      "ORDER BY r0.y ASC";

  const std::string db_base_path = "overfit_sql_base-" + RandomString();
  const std::string db_ren_path = "overfit_sql_ren-" + RandomString();
  auto db_base = Database::Create(db_base_path).MoveValue();
  auto db_ren = Database::Create(db_ren_path).MoveValue();

  {
    TransactionContext ctx_base = db_base->BeginContext();
    SqlEngine eng_base(*db_base);
    for (const std::string& stmt : base_setup) {
      ExecuteDdlOrDml(eng_base, ctx_base, stmt);
    }

    TransactionContext ctx_ren = db_ren->BeginContext();
    SqlEngine eng_ren(*db_ren);
    for (const std::string& stmt : base_setup) {
      ExecuteDdlOrDml(eng_ren, ctx_ren, RenameSqlIdentifiers(stmt, rename_map));
    }

    const TracedSqlExecution exec_base =
        RunTracedSelect(eng_base, ctx_base, q_base);
    const TracedSqlExecution exec_swapped =
        RunTracedSelect(eng_base, ctx_base, q_swapped_conjuncts);
    const TracedSqlExecution exec_where =
        RunTracedSelect(eng_base, ctx_base, q_where_form);
    const TracedSqlExecution exec_renamed = RunTracedSelect(
        eng_ren, ctx_ren, RenameSqlIdentifiers(q_base, rename_map));
    const TracedSqlExecution exec_renamed_swapped =
        RunTracedSelect(eng_ren, ctx_ren,
                        RenameSqlIdentifiers(q_swapped_conjuncts, rename_map));

    ExpectRowsEquivalent(exec_base.rows, exec_swapped.rows, true,
                         "conjunct swap");
    ExpectRowsEquivalent(exec_base.rows, exec_where.rows, true,
                         "commuted FROM + WHERE");
    ExpectRowsEquivalent(exec_base.rows, exec_renamed.rows, true,
                         "identifier rename");
    ExpectRowsEquivalent(exec_base.rows, exec_renamed_swapped.rows, true,
                         "identifier rename + conjunct swap");

    EXPECT_FALSE(exec_base.root_winner_rule.empty());
    EXPECT_EQ(exec_swapped.root_winner_rule, exec_base.root_winner_rule);
    EXPECT_EQ(exec_where.root_winner_rule, exec_base.root_winner_rule);
    EXPECT_EQ(exec_renamed.root_winner_rule, exec_base.root_winner_rule);
    EXPECT_EQ(exec_renamed_swapped.root_winner_rule,
              exec_base.root_winner_rule);

    ExpectScoresClose(exec_base.root_winner_score,
                      exec_swapped.root_winner_score, "conjunct swap score");
    ExpectScoresClose(exec_base.root_winner_score, exec_where.root_winner_score,
                      "commuted FROM score");
    ExpectScoresClose(exec_base.root_winner_score,
                      exec_renamed.root_winner_score, "rename score");
    ExpectScoresClose(exec_base.root_winner_score,
                      exec_renamed_swapped.root_winner_score,
                      "rename + swap score");

    // Ordering on the second schema column (r0.y / b) must also align MergeJoin
    // identically before and after renaming.
    const TracedSqlExecution exec_y_base =
        RunTracedSelect(eng_base, ctx_base, q_second_col_order);
    const TracedSqlExecution exec_y_ren = RunTracedSelect(
        eng_ren, ctx_ren, RenameSqlIdentifiers(q_second_col_order, rename_map));
    ExpectRowsEquivalent(exec_y_base.rows, exec_y_ren.rows, false,
                         "second-column ORDER BY multiset");
    for (size_t i = 1; i < exec_y_ren.rows.size(); ++i) {
      EXPECT_LE(exec_y_ren.rows[i - 1][0], exec_y_ren.rows[i][0]);
    }
    EXPECT_EQ(exec_y_ren.root_winner_rule, exec_y_base.root_winner_rule);
    ExpectScoresClose(exec_y_base.root_winner_score,
                      exec_y_ren.root_winner_score,
                      "second-column ORDER BY score");
  }

  db_base->DeleteAll();
  db_ren->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       CaseInsensitiveOrderByDoesNotHideRequiredSortOverBinaryMergeJoin) {
  const std::string db_path = "overfit_collation-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE l_tbl(s STRING(MAX), k INT64)");
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE r_tbl(s STRING(MAX), k INT64)");
    ExecuteDdlOrDml(engine, ctx,
                    "INSERT INTO l_tbl (s, k) VALUES "
                    "('b', 1), ('A', 1), ('c', 1), ('B', 1)");
    ExecuteDdlOrDml(engine, ctx,
                    "INSERT INTO r_tbl (s, k) VALUES "
                    "('b', 1), ('A', 1), ('c', 1), ('B', 1)");
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    const TracedSqlExecution ci_exec =
        RunTracedSelect(engine, ctx,
                        "SELECT l_tbl.s FROM l_tbl JOIN r_tbl "
                        "ON l_tbl.s = r_tbl.s AND l_tbl.k = r_tbl.k "
                        "ORDER BY COLLATE(l_tbl.s, 'und:ci') ASC, l_tbl.s ASC");

    ASSERT_EQ(ci_exec.rows.size(), 4U);
    EXPECT_EQ(ci_exec.rows[0][0], Value("A"));
    EXPECT_EQ(ci_exec.rows[1][0], Value("B"));
    EXPECT_EQ(ci_exec.rows[2][0], Value("b"));
    EXPECT_EQ(ci_exec.rows[3][0], Value("c"));
  }

  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       GroupedMultiJoinAndCteAreInvariantToRenameAndPredicateOrder) {
  const std::unordered_map<std::string, std::string> rename_map = {
      {"fact_orders", "z_fact_table_renamed"},
      {"dim_item", "a_dim_0"},
      {"dim_region", "m_dim_1"},
      {"filtered_fact", "cte_alpha_99"},
      {"item_id", "zz_item_slot"},
      {"region_id", "aa_reg"},
      {"qty", "amount_units"},
      {"status_code", "st"},
      {"category", "cat_label_long"},
      {"region_tier", "rt"},
      {"f", "alias_f_long"},
      {"i", "alias_i"},
      {"r", "alias_r_long"},
  };

  const std::vector<std::string> setup = {
      "CREATE TABLE dim_item(item_id INT64, category STRING(MAX))",
      "CREATE TABLE dim_region(region_id INT64, region_tier INT64)",
      "CREATE TABLE fact_orders(item_id INT64, region_id INT64, qty INT64, "
      "status_code INT64)",
      "INSERT INTO dim_item (item_id, category) VALUES "
      "(1, 'tools'), (2, 'books'), (3, 'tools'), (4, 'games')",
      "INSERT INTO dim_region (region_id, region_tier) VALUES "
      "(10, 1), (20, 2), (30, 1)",
      "INSERT INTO fact_orders (item_id, region_id, qty, status_code) VALUES "
      "(1, 10, 5, 1), (1, 20, 3, 1), (2, 10, 7, 1), (3, 30, 11, 1), "
      "(3, 10, 2, 0), (4, 30, 9, 1), (2, 30, 4, 1)",
      "ANALYZE",
  };

  const std::string sql_a =
      "WITH filtered_fact AS ("
      "  SELECT item_id, region_id, qty FROM fact_orders "
      "  WHERE status_code = 1 AND qty >= 3"
      ") "
      "SELECT i.category, COUNT(*), SUM(f.qty) "
      "FROM filtered_fact AS f "
      "JOIN dim_item AS i ON f.item_id = i.item_id "
      "JOIN dim_region AS r ON f.region_id = r.region_id "
      "WHERE r.region_tier = 1 AND f.qty < 100 "
      "GROUP BY i.category "
      "ORDER BY i.category ASC";

  const std::string sql_b =
      "WITH filtered_fact AS ("
      "  SELECT item_id, region_id, qty FROM fact_orders "
      "  WHERE qty >= 3 AND 1 = status_code"
      ") "
      "SELECT i.category, COUNT(*), SUM(f.qty) "
      "FROM dim_region AS r "
      "JOIN filtered_fact AS f ON r.region_id = f.region_id "
      "JOIN dim_item AS i ON i.item_id = f.item_id "
      "WHERE f.qty < 100 AND 1 = r.region_tier "
      "GROUP BY i.category "
      "ORDER BY i.category ASC";

  const std::string db1_path = "overfit_grp_base-" + RandomString();
  const std::string db2_path = "overfit_grp_ren-" + RandomString();
  auto db1 = Database::Create(db1_path).MoveValue();
  auto db2 = Database::Create(db2_path).MoveValue();

  {
    TransactionContext ctx1 = db1->BeginContext();
    SqlEngine eng1(*db1);
    eng1.SetForceCascadesGroupedRoute(true);
    for (const std::string& stmt : setup) {
      ExecuteDdlOrDml(eng1, ctx1, stmt);
    }

    TransactionContext ctx2 = db2->BeginContext();
    SqlEngine eng2(*db2);
    eng2.SetForceCascadesGroupedRoute(true);
    for (const std::string& stmt : setup) {
      ExecuteDdlOrDml(eng2, ctx2, RenameSqlIdentifiers(stmt, rename_map));
    }

    const TracedSqlExecution exec_a = RunTracedSelect(eng1, ctx1, sql_a);
    const TracedSqlExecution exec_b = RunTracedSelect(eng1, ctx1, sql_b);
    const TracedSqlExecution exec_ren_a =
        RunTracedSelect(eng2, ctx2, RenameSqlIdentifiers(sql_a, rename_map));
    const TracedSqlExecution exec_ren_b =
        RunTracedSelect(eng2, ctx2, RenameSqlIdentifiers(sql_b, rename_map));

    ExpectRowsEquivalent(exec_a.rows, exec_b.rows, true,
                         "grouped join/predicate permutation");
    ExpectRowsEquivalent(exec_a.rows, exec_ren_a.rows, true,
                         "grouped rename A");
    ExpectRowsEquivalent(exec_a.rows, exec_ren_b.rows, true,
                         "grouped rename B");

    EXPECT_EQ(exec_a.selected_routes, exec_ren_a.selected_routes);
    if (!exec_a.root_winner_rule.empty()) {
      EXPECT_EQ(exec_ren_a.root_winner_rule, exec_a.root_winner_rule);
      ExpectScoresClose(exec_a.root_winner_score, exec_ren_a.root_winner_score,
                        "grouped rename score");
    }
  }

  db1->DeleteAll();
  db2->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       WitnessBudgetGuardrailRejectsOverFourTablesEvenThroughCtes) {
  const Status ok_two =
      CheckWitnessTableBudget("SELECT * FROM t1 JOIN t2 ON t1.k = t2.k");
  EXPECT_EQ(ok_two, Status::kSuccess) << ok_two.GetMessage();

  const Status bad_five = CheckWitnessTableBudget(
      "SELECT * FROM t1 JOIN t2 ON t1.k = t2.k "
      "JOIN t3 ON t2.k = t3.k "
      "JOIN t4 ON t3.k = t4.k "
      "JOIN t5 ON t4.k = t5.k");
  EXPECT_NE(bad_five, Status::kSuccess);

  // Hiding 5 base table scans inside CTEs must still be caught and rejected.
  const Status bad_cte_hidden = CheckWitnessTableBudget(
      "WITH c1 AS (SELECT a.k FROM t1 a JOIN t2 b ON a.k = b.k "
      "            JOIN t3 c ON b.k = c.k), "
      "     c2 AS (SELECT d.k FROM t4 d JOIN t5 e ON d.k = e.k) "
      "SELECT * FROM c1 JOIN c2 ON c1.k = c2.k");
  EXPECT_NE(bad_cte_hidden, Status::kSuccess);
}

TEST_F(SqlOverfitGuardTest, OrderedCompositeMergeJoinSatisfiesWitnessContract) {
  const std::vector<std::string> setup = {
      "CREATE TABLE lhs(k1 INT64, k2 INT64, v INT64)",
      "CREATE TABLE rhs(k1 INT64, k2 INT64, w INT64)",
      MakeBulkPairInsert("lhs", "k1", "k2", "v", 14, 2),
      MakeBulkPairInsert("rhs", "k1", "k2", "w", 14, 2),
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "ordered_composite_merge_join";
  spec.positive_setup_sql = setup;
  // High-fanout composite equijoin demanding output order on the second key:
  // MergeJoin avoids sorting the amplified join output and beats HashJoin.
  spec.minimal_witness_sql =
      "SELECT lhs.k2, lhs.k1, lhs.v + rhs.w "
      "FROM lhs JOIN rhs ON lhs.k1 = rhs.k1 AND lhs.k2 = rhs.k2 "
      "ORDER BY lhs.k2 ASC";
  spec.rename_map = {
      {"lhs", "table_omega_long"},
      {"rhs", "t_a"},
      {"k1", "key_first_extremely_long_identifier"},
      {"k2", "b"},
      {"v", "val_lhs"},
      {"w", "z"},
  };
  // Counter-witness: same 2-table composite join shape without ORDER BY demand;
  // HashJoin avoids sorting both inputs and beats MergeJoin on cost.
  spec.counter_setup_sql = setup;
  spec.counter_witness_sql =
      "SELECT lhs.k2, lhs.k1, lhs.v + rhs.w "
      "FROM lhs JOIN rhs ON lhs.k1 = rhs.k1 AND lhs.k2 = rhs.k2";
  spec.ordered_output = false;
  spec.configure_baseline = [](SqlEngine& engine) {
    engine.SetForceRelationalFallback(true);
  };
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.HasWinnerRule("merge_join");
  };

  VerifyFastPathWitnessContract(spec);
}

TEST_F(SqlOverfitGuardTest,
       SelectiveIndexScanSatisfiesDistributionWitnessContract) {
  std::ostringstream insert_rows;
  insert_rows << "INSERT INTO events (grp_key, raw_key, amount) VALUES ";
  for (int i = 0; i < 300; ++i) {
    if (i > 0) {
      insert_rows << ", ";
    }
    insert_rows << "(" << i << ", " << ((i * 7) % 50) << ", " << (i + 1) << ")";
  }

  const std::vector<std::string> setup = {
      "CREATE TABLE events(grp_key INT64, raw_key INT64, amount INT64)",
      "CREATE INDEX idx_events_grp ON events(grp_key)",
      insert_rows.str(),
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "selective_index_scan_vs_full_scan";
  spec.positive_setup_sql = setup;
  // Narrow selective range (3 of 300 rows = 1%): index_scan beats full_scan.
  spec.minimal_witness_sql =
      "SELECT grp_key, raw_key, amount FROM events "
      "WHERE grp_key >= 10 AND grp_key <= 12";
  spec.rename_map = {
      {"events", "tbl_telemetry_stream"},
      {"idx_events_grp", "idx_a"},
      {"grp_key", "key_bucket_extremely_long"},
      {"raw_key", "rk"},
      {"amount", "metric_val"},
  };
  // Pure distribution/selectivity counter-witness on the exact same columns:
  // unselective range covering all 300 rows yields to full_scan on cost.
  spec.counter_setup_sql = setup;
  spec.counter_witness_sql =
      "SELECT grp_key, raw_key, amount FROM events "
      "WHERE grp_key >= 0 AND grp_key <= 1000";
  spec.ordered_output = false;
  spec.configure_baseline = [](SqlEngine& engine) {
    engine.SetForceRelationalFallback(true);
  };
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.HasWinnerRule("index_scan") ||
           exec.HasWinnerRule("index_only_scan");
  };

  VerifyFastPathWitnessContract(spec);
}

TEST_F(SqlOverfitGuardTest,
       StreamAggregateOverIndexOrderSatisfiesWitnessContract) {
  ScopedEnvVar legacy_engine("TINYLAMB_EXEC_ENGINE", "legacy");
  std::ostringstream insert_rows;
  insert_rows << "INSERT INTO events (grp_key, raw_key, amount) VALUES ";
  for (int i = 0; i < 200; ++i) {
    if (i > 0) {
      insert_rows << ", ";
    }
    insert_rows << "(" << (i % 50) << ", " << ((i * 7) % 50) << ", " << (i + 1)
                << ")";
  }

  const std::vector<std::string> setup = {
      "CREATE TABLE events(grp_key INT64, raw_key INT64, amount INT64)",
      "CREATE INDEX idx_events_grp ON events(grp_key)",
      insert_rows.str(),
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "stream_aggregate_ordered_child";
  spec.positive_setup_sql = setup;
  // Narrow selective index range on `grp_key` delivers rows ordered by
  // `grp_key`, making single-pass StreamAggregate cheaper than HashAggregate.
  spec.minimal_witness_sql =
      "SELECT grp_key, SUM(amount) FROM events "
      "WHERE grp_key >= 2 AND grp_key <= 3 "
      "GROUP BY grp_key";
  spec.rename_map = {
      {"events", "tbl_telemetry_stream"},
      {"idx_events_grp", "idx_a"},
      {"grp_key", "key_bucket_extremely_long"},
      {"raw_key", "rk"},
      {"amount", "metric_val"},
  };
  // Counter-witness: grouping on `raw_key` (no index delivering `raw_key`
  // order) makes StreamAggregate inapplicable, yielding to HashAggregate.
  spec.counter_setup_sql = setup;
  spec.counter_witness_sql =
      "SELECT raw_key, SUM(amount) FROM events "
      "WHERE grp_key >= 2 AND grp_key <= 3 "
      "GROUP BY raw_key";
  spec.ordered_output = false;
  spec.configure_engine = [](SqlEngine& engine) {
    engine.SetForceCascadesGroupedRoute(true);
  };
  spec.configure_baseline = [](SqlEngine& engine) {
    engine.SetForceCascadesGroupedRoute(false);
    engine.SetForceRelationalFallback(true);
  };
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.HasWinnerPhysicalSubstring("StreamAggregate");
  };

  VerifyFastPathWitnessContract(spec);
}

TEST_F(SqlOverfitGuardTest,
       SiblingDerivedAggregateFusionSatisfiesWitnessContract) {
  const std::vector<std::string> setup = {
      "CREATE TABLE ledger(dept INT64, region INT64, kind INT64, amt INT64)",
      "INSERT INTO ledger (dept, region, kind, amt) VALUES "
      "(1, 10, 1, 100), (1, 10, 2, 40), (2, 20, 1, 70), "
      "(2, 20, 2, 30), (3, 10, 1, 50), (3, 30, 2, 25)",
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "sibling_derived_aggregate_fusion";
  spec.positive_setup_sql = setup;
  // Two sibling derived aggregates over the same base table and GROUP BY key
  // (`dept`), total base table references = 2 (<= 4-table budget).
  spec.minimal_witness_sql =
      "SELECT a.dept, a.s1, b.s2 FROM "
      "(SELECT dept, SUM(amt) AS s1 FROM ledger WHERE kind = 1 GROUP BY dept) "
      "a "
      "JOIN "
      "(SELECT dept, SUM(amt) AS s2 FROM ledger WHERE kind = 2 GROUP BY dept) "
      "b "
      "ON a.dept = b.dept "
      "ORDER BY a.dept ASC";
  spec.rename_map = {
      {"ledger", "tbl_journal_entries_long"},
      {"dept", "d"},
      {"region", "reg_identifier_long"},
      {"kind", "k_type"},
      {"amt", "value_amount"},
      {"a", "branch_left_long"},
      {"b", "br"},
      {"s1", "sum_first"},
      {"s2", "s"},
  };
  // Counter-witness: same 2-scan derived aggregate join over `ledger`, but the
  // two branches group by different columns (`dept` vs `region`), so fusion
  // must decline and defer to standard two-input join execution.
  spec.counter_setup_sql = setup;
  spec.counter_witness_sql =
      "SELECT a.dept, a.s1, b.s2 FROM "
      "(SELECT dept, SUM(amt) AS s1 FROM ledger WHERE kind = 1 GROUP BY dept) "
      "a "
      "JOIN "
      "(SELECT region, SUM(amt) AS s2 FROM ledger WHERE kind = 2 "
      " GROUP BY region) b "
      "ON a.dept = b.region - 9 "
      "ORDER BY a.dept ASC";
  spec.ordered_output = true;
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.fused_sibling_aggregates > 0;
  };

  // Baseline comparison disables sibling fusion via ScopedEnvVar in an explicit
  // check alongside the contract run.
  VerifyFastPathWitnessContract(spec);

  const std::string db_path = "overfit_fusion_ab-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    for (const std::string& stmt : setup) {
      ExecuteDdlOrDml(engine, ctx, stmt);
    }
    const TracedSqlExecution fused =
        RunTracedSelect(engine, ctx, spec.minimal_witness_sql);
    ASSERT_GT(fused.fused_sibling_aggregates, 0U);

    ScopedEnvVar disable_fusion("TINYLAMB_FUSE_SIBLING_AGG", "0");
    const TracedSqlExecution unfused =
        RunTracedSelect(engine, ctx, spec.minimal_witness_sql);
    EXPECT_EQ(unfused.fused_sibling_aggregates, 0U);
    ExpectRowsEquivalent(unfused.rows, fused.rows, true,
                         "fused vs TINYLAMB_FUSE_SIBLING_AGG=0");
  }
  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       CompositeStatsSeparateIndependentAndDiagonalJoinsWithProvenance) {
  std::ostringstream ind_a;
  std::ostringstream ind_b;
  std::ostringstream diag_a;
  std::ostringstream diag_b;
  ind_a << "INSERT INTO ind_a VALUES ";
  ind_b << "INSERT INTO ind_b VALUES ";
  diag_a << "INSERT INTO diag_a VALUES ";
  diag_b << "INSERT INTO diag_b VALUES ";
  bool first = true;
  for (int i = 0; i < 20; ++i) {
    for (int j = 0; j < 20; ++j) {
      if (!first) {
        ind_a << ", ";
        ind_b << ", ";
        diag_a << ", ";
        diag_b << ", ";
      }
      first = false;
      // Independent 20x20 grid: 400 rows, NDV(x)=20, NDV(y)=20, NDV(x,y)=400.
      ind_a << "(" << i << ", " << j << ", 1)";
      ind_b << "(" << i << ", " << j << ", 2)";
      // Diagonal 20 values x 20 duplicates: 400 rows, identical single-column
      // marginals NDV(x)=20, NDV(y)=20, but NDV(x,y)=20 -> 8,000 join matches!
      diag_a << "(" << i << ", " << i << ", 1)";
      diag_b << "(" << i << ", " << i << ", 2)";
    }
  }

  const std::string db_path = "overfit_comp_stats-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE ind_a(x INT64, y INT64, v INT64)");
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE ind_b(x INT64, y INT64, w INT64)");
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE diag_a(x INT64, y INT64, v INT64)");
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE diag_b(x INT64, y INT64, w INT64)");
    ExecuteDdlOrDml(engine, ctx, ind_a.str());
    ExecuteDdlOrDml(engine, ctx, ind_b.str());
    ExecuteDdlOrDml(engine, ctx, diag_a.str());
    ExecuteDdlOrDml(engine, ctx, diag_b.str());
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    const TracedSqlExecution ind_pure =
        RunTracedSelect(engine, ctx,
                        "SELECT ind_a.v + ind_b.w FROM ind_a JOIN ind_b "
                        "ON ind_a.x = ind_b.x AND ind_a.y = ind_b.y");
    const TracedSqlExecution diag_pure =
        RunTracedSelect(engine, ctx,
                        "SELECT diag_a.v + diag_b.w FROM diag_a JOIN diag_b "
                        "ON diag_a.x = diag_b.x AND diag_a.y = diag_b.y");

    ASSERT_EQ(ind_pure.rows.size(), 400U);
    ASSERT_EQ(diag_pure.rows.size(), 8000U);
    EXPECT_NE(ind_pure.trace_json.find("\"provenance\":\"composite_stats\""),
              std::string::npos)
        << ind_pure.trace_json;
    EXPECT_NE(diag_pure.trace_json.find("\"provenance\":\"composite_stats\""),
              std::string::npos)
        << diag_pure.trace_json;

    const auto extract_join_est = [](const TracedSqlExecution& tr) {
      double est = 0.0;
      for (const PlanDecision& dec : tr.decisions) {
        if (dec.relations.size() == 2 && dec.winner.has_value()) {
          est = dec.candidates[*dec.winner].rows;
        }
      }
      return est;
    };
    const double ind_pure_est = extract_join_est(ind_pure);
    const double diag_pure_est = extract_join_est(diag_pure);
    EXPECT_NEAR(ind_pure_est, 400.0, 40.0);
    EXPECT_NEAR(diag_pure_est, 8000.0, 400.0);
    EXPECT_GT(diag_pure_est, ind_pure_est * 15.0);

    // Adding a post-join residual `ind_a.v + ind_b.w >= 0` (unknown arithmetic
    // selectivity 0.25) must be applied ONCE (~100 vs ~2000), never
    // double-counted across Join + Selection (~25 vs ~500).
    const TracedSqlExecution ind_res =
        RunTracedSelect(engine, ctx,
                        "SELECT ind_a.v + ind_b.w FROM ind_a JOIN ind_b "
                        "ON ind_a.x = ind_b.x AND ind_a.y = ind_b.y "
                        "WHERE ind_a.v + ind_b.w >= 0");
    const TracedSqlExecution diag_res =
        RunTracedSelect(engine, ctx,
                        "SELECT diag_a.v + diag_b.w FROM diag_a JOIN diag_b "
                        "ON diag_a.x = diag_b.x AND diag_a.y = diag_b.y "
                        "WHERE diag_a.v + diag_b.w >= 0");
    EXPECT_NEAR(extract_join_est(ind_res), 100.0, 20.0);
    EXPECT_NEAR(extract_join_est(diag_res), 2000.0, 200.0);
  }
  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       RobustMultiScenarioCascadesSelectionRecordsBoundedRegret) {
  std::ostringstream ins_a;
  std::ostringstream ins_b;
  ins_a << "INSERT INTO marg_a VALUES ";
  ins_b << "INSERT INTO marg_b VALUES ";
  bool first = true;
  for (int i = 0; i < 18; ++i) {
    for (int j = 0; j < 18; ++j) {
      if (!first) {
        ins_a << ", ";
        ins_b << ", ";
      }
      first = false;
      ins_a << "(" << i << ", " << i << ", 1)";
      ins_b << "(" << i << ", " << i << ", 2)";
    }
  }

  const std::string db_path = "overfit_robust_regret-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE marg_a(x INT64, y INT64, v INT64)");
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE marg_b(x INT64, y INT64, w INT64)");
    ExecuteDdlOrDml(engine, ctx, "CREATE INDEX idx_marg_b ON marg_b(x, y)");
    ExecuteDdlOrDml(engine, ctx, ins_a.str());
    ExecuteDdlOrDml(engine, ctx, ins_b.str());
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    // Strip composite stats in-memory on the cached stats snapshot to exercise
    // marginal-only uncertainty (`marginal_backoff` + multi-scenario regret).
    auto stats_a = ctx.GetStats("marg_a").Value();
    auto stats_b = ctx.GetStats("marg_b").Value();
    ASSERT_NE(stats_a, nullptr);
    ASSERT_NE(stats_b, nullptr);
    stats_a->AssignCompositeStats({});
    stats_b->AssignCompositeStats({});

    QueryData qd;
    qd.from_ = {"marg_a", "marg_b"};
    qd.where_ = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("marg_a", "x")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("marg_b", "x"))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("marg_a", "y")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("marg_b", "y"))));
    qd.select_ = {
        NamedExpression("v", ColumnValueExp(ColumnName("marg_a", "v"))),
        NamedExpression("w", ColumnValueExp(ColumnName("marg_b", "w"))),
    };
    ASSERT_EQ(qd.Rewrite(ctx), Status::kSuccess);

    OptimizerOptions opts = OptimizerOptions::Default();
    opts.enable_robust_selection = true;
    opts.max_nominal_regret_overhead = 0.35;

    PlanDecisionTrace trace;
    StatusOr<Plan> plan_or = Optimizer::Optimize(qd, ctx, opts);
    ASSERT_TRUE(plan_or.HasValue()) << plan_or.GetStatus().GetMessage();
    const std::string json = trace.Json();
    EXPECT_NE(json.find("\"provenance\":\"marginal_backoff\""),
              std::string::npos)
        << json;
    EXPECT_NE(json.find("\"max_regret_ratio\":"), std::string::npos) << json;

    bool found_join_group = false;
    for (const PlanDecision& dec : trace.Decisions()) {
      if (dec.relations.size() == 2 && dec.winner.has_value()) {
        found_join_group = true;
        const PlanCandidate& winner = dec.candidates[*dec.winner];
        // Robust selection avoids high-per-output-row IndexLookupJoin when
        // high-correlation scenario reaches ~18^3 = 5,832 rows.
        EXPECT_NE(winner.rule, "index_lookup_join");
        EXPECT_GE(winner.max_regret_ratio, 1.0);
      }
    }
    EXPECT_TRUE(found_join_group);
  }
  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       ModularLeftJoinMultiplicitySatisfiesWitnessAndSoundnessContract) {
  std::ostringstream ins_fact;
  ins_fact << "INSERT INTO fact_orders VALUES ";
  for (int i = 0; i < 80; ++i) {
    if (i > 0) {
      ins_fact << ", ";
    }
    ins_fact << "(" << (i % 8) << ", " << (i % 10) << ", " << (i + 1) << ")";
  }
  std::ostringstream ins_dup;
  ins_dup << "INSERT INTO promo_arms VALUES ";
  bool first_dup = true;
  for (int k = 0; k < 8; ++k) {
    for (int d = 0; d < 18; ++d) {
      if (!first_dup) {
        ins_dup << ", ";
      }
      first_dup = false;
      if (d % 3 == 0) {
        ins_dup << "(" << k << ", NULL)";
      } else {
        ins_dup << "(" << k << ", " << (d + 1) << ")";
      }
    }
  }
  std::ostringstream ins_uniq;
  ins_uniq << "INSERT INTO promo_arms VALUES ";
  for (int k = 0; k < 8; ++k) {
    if (k > 0) {
      ins_uniq << ", ";
    }
    ins_uniq << "(" << k << ", " << (k + 10) << ")";
  }

  const std::vector<std::string> pos_setup = {
      "CREATE TABLE fact_orders(grp INT64, join_k INT64, amt INT64)",
      "CREATE TABLE promo_arms(join_k INT64, tag INT64)",
      ins_fact.str(),
      ins_dup.str(),
      "ANALYZE",
  };
  const std::vector<std::string> counter_setup = {
      "CREATE TABLE fact_orders(grp INT64, join_k INT64, amt INT64)",
      "CREATE TABLE promo_arms(join_k INT64, tag INT64)",
      ins_fact.str(),
      ins_uniq.str(),
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "modular_left_join_multiplicity";
  spec.positive_setup_sql = pos_setup;
  spec.minimal_witness_sql =
      "SELECT fact_orders.grp, COUNT(*), COUNT(promo_arms.tag), "
      "SUM(fact_orders.amt) "
      "FROM fact_orders LEFT JOIN promo_arms "
      "ON fact_orders.join_k = promo_arms.join_k "
      "GROUP BY fact_orders.grp "
      "ORDER BY fact_orders.grp ASC";
  spec.rename_map = {
      {"fact_orders", "tbl_alpha_primary_long"},
      {"promo_arms", "z"},
      {"grp", "group_slot_extremely_long"},
      {"join_k", "jk"},
      {"amt", "val_measure"},
      {"tag", "nullable_attr"},
  };
  // Counter-witness: identical SQL query over a 1-to-1 unique right table
  // (`fanout == 1.0`), where pre-aggregating R adds hash work without shrinking
  // join fanout, so the modular cost model declines cleanly!
  spec.counter_setup_sql = counter_setup;
  spec.counter_witness_sql = spec.minimal_witness_sql;
  spec.ordered_output = true;
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.HasSelectedRoute("ModularAggJoin") &&
           exec.explain_plan.find("ModularAggJoin") != std::string::npos;
  };

  VerifyFastPathWitnessContract(spec);

  // Verify A/B parity against TINYLAMB_DISABLE_MODULAR_AGG_JOINS=1 and verify
  // soundness counterexamples (post-join WHERE on nullable right column,
  // DISTINCT, float SUM) all decline ModularAggJoin and match baseline!
  const std::string db_path = "overfit_mod_left_ab-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    for (const std::string& stmt : pos_setup) {
      ExecuteDdlOrDml(engine, ctx, stmt);
    }
    ExecuteDdlOrDml(engine, ctx,
                    "CREATE TABLE float_fact(grp INT64, join_k INT64, "
                    "flt DOUBLE)");
    ExecuteDdlOrDml(engine, ctx,
                    "INSERT INTO float_fact VALUES (1, 1, 1.5), (1, 2, 2.25)");
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    const TracedSqlExecution fast =
        RunTracedSelect(engine, ctx, spec.minimal_witness_sql);
    ASSERT_TRUE(fast.HasSelectedRoute("ModularAggJoin"));

    {
      ScopedEnvVar dis("TINYLAMB_DISABLE_MODULAR_AGG_JOINS", "1");
      const TracedSqlExecution base =
          RunTracedSelect(engine, ctx, spec.minimal_witness_sql);
      EXPECT_FALSE(base.HasSelectedRoute("ModularAggJoin"));
      ExpectRowsEquivalent(base.rows, fast.rows, true,
                           "modular left join vs disabled baseline");
    }

    const std::vector<std::string> negative_sqls = {
        // Post-join WHERE filtering right nullable column turns LEFT into anti:
        "SELECT fact_orders.grp, COUNT(*) "
        "FROM fact_orders LEFT JOIN promo_arms "
        "ON fact_orders.join_k = promo_arms.join_k "
        "WHERE promo_arms.tag IS NULL GROUP BY fact_orders.grp "
        "ORDER BY fact_orders.grp ASC",
        // Float SUM is non-associative under multiplicity folding:
        "SELECT float_fact.grp, SUM(float_fact.flt) "
        "FROM float_fact LEFT JOIN promo_arms "
        "ON float_fact.join_k = promo_arms.join_k "
        "GROUP BY float_fact.grp ORDER BY float_fact.grp ASC",
        // DISTINCT aggregate must not fold multiplicities:
        "SELECT fact_orders.grp, COUNT(DISTINCT promo_arms.tag) "
        "FROM fact_orders LEFT JOIN promo_arms "
        "ON fact_orders.join_k = promo_arms.join_k "
        "GROUP BY fact_orders.grp ORDER BY fact_orders.grp ASC",
    };
    for (const std::string& neg_sql : negative_sqls) {
      const TracedSqlExecution got = RunTracedSelect(engine, ctx, neg_sql);
      EXPECT_FALSE(got.HasSelectedRoute("ModularAggJoin")) << neg_sql;
      ScopedEnvVar dis("TINYLAMB_DISABLE_MODULAR_AGG_JOINS", "1");
      const TracedSqlExecution ref = RunTracedSelect(engine, ctx, neg_sql);
      ExpectRowsEquivalent(ref.rows, got.rows, true, neg_sql);
    }
  }
  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       ModularSortedThresholdAndFourTableCombinedSatisfyWitnessContract) {
  std::ostringstream ins_fact;
  ins_fact << "INSERT INTO demand VALUES ";
  for (int i = 0; i < 60; ++i) {
    if (i > 0) {
      ins_fact << ", ";
    }
    ins_fact << "(" << (i % 5) << ", " << (i % 4) << ", " << (10 + (i % 15))
             << ", " << (i % 6) << ")";
  }
  std::ostringstream ins_dense_inv;
  ins_dense_inv << "INSERT INTO supply VALUES ";
  bool first = true;
  for (int p = 0; p < 4; ++p) {
    for (int b = 0; b < 32; ++b) {
      if (!first) {
        ins_dense_inv << ", ";
      }
      first = false;
      ins_dense_inv << "(" << p << ", " << (b * 2) << ")";
    }
  }
  std::ostringstream ins_sparse_inv;
  ins_sparse_inv << "INSERT INTO supply VALUES ";
  for (int p = 0; p < 40; ++p) {
    if (p > 0) {
      ins_sparse_inv << ", ";
    }
    ins_sparse_inv << "(" << p << ", " << (p + 5) << ")";
  }

  const std::vector<std::string> pos_setup = {
      "CREATE TABLE demand(grp INT64, part_k INT64, cap INT64, lkey INT64)",
      "CREATE TABLE supply(part_k INT64, qty INT64)",
      ins_fact.str(),
      ins_dense_inv.str(),
      "ANALYZE",
  };
  const std::vector<std::string> counter_setup = {
      "CREATE TABLE demand(grp INT64, part_k INT64, cap INT64, lkey INT64)",
      "CREATE TABLE supply(part_k INT64, qty INT64)",
      ins_fact.str(),
      ins_sparse_inv.str(),
      "ANALYZE",
  };

  FastPathWitnessSpec spec;
  spec.name = "modular_sorted_threshold_probe";
  spec.positive_setup_sql = pos_setup;
  spec.minimal_witness_sql =
      "SELECT demand.grp, COUNT(*), SUM(supply.qty) "
      "FROM demand JOIN supply "
      "ON demand.part_k = supply.part_k AND supply.qty < demand.cap * 2 + 3 "
      "GROUP BY demand.grp "
      "ORDER BY demand.grp ASC";
  spec.rename_map = {
      {"demand", "t_a"},
      {"supply", "tbl_inventory_partitions_long"},
      {"grp", "g"},
      {"part_k", "partition_join_key_long"},
      {"cap", "threshold_base"},
      {"lkey", "aux_k"},
      {"qty", "q_val"},
  };
  // Counter-witness: 1 row per partition (`avg_bucket == 1`), where sorting +
  // binary search has higher constant factor than direct hash probe!
  spec.counter_setup_sql = counter_setup;
  spec.counter_witness_sql = spec.minimal_witness_sql;
  spec.ordered_output = true;
  spec.target_fired = [](const TracedSqlExecution& exec) {
    return exec.HasSelectedRoute("ModularAggJoin") &&
           exec.explain_plan.find("modular_sorted_threshold_agg") !=
               std::string::npos;
  };

  VerifyFastPathWitnessContract(spec);

  // Also verify 4-table composition (threshold INNER JOIN + 2 independent LEFT
  // JOIN arms = mini-Q72 within the <= 4-table witness budget!).
  const std::string db_path = "overfit_mod_4tbl-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    for (const std::string& stmt : pos_setup) {
      ExecuteDdlOrDml(engine, ctx, stmt);
    }
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE left_a(lkey INT64, tag INT64)");
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE left_b(lkey INT64, flag INT64)");
    std::ostringstream la;
    std::ostringstream lb;
    la << "INSERT INTO left_a VALUES ";
    lb << "INSERT INTO left_b VALUES ";
    bool f4 = true;
    for (int k = 0; k < 5; ++k) {
      for (int r = 0; r < 10; ++r) {
        if (!f4) {
          la << ", ";
          lb << ", ";
        }
        f4 = false;
        la << "(" << k << ", " << ((r % 2 == 0) ? "1" : "NULL") << ")";
        lb << "(" << k << ", " << (r + 1) << ")";
      }
    }
    ExecuteDdlOrDml(engine, ctx, la.str());
    ExecuteDdlOrDml(engine, ctx, lb.str());
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    const std::string four_tbl_sql =
        "SELECT demand.grp, COUNT(*), COUNT(left_a.tag), SUM(supply.qty) "
        "FROM demand "
        "JOIN supply ON demand.part_k = supply.part_k "
        "  AND supply.qty <= demand.cap * 2 "
        "LEFT JOIN left_a ON demand.lkey = left_a.lkey "
        "LEFT JOIN left_b ON demand.lkey = left_b.lkey "
        "GROUP BY demand.grp ORDER BY demand.grp ASC";
    ASSERT_EQ(CheckWitnessTableBudget(four_tbl_sql), Status::kSuccess);

    const TracedSqlExecution mod_exec =
        RunTracedSelect(engine, ctx, four_tbl_sql);
    EXPECT_TRUE(mod_exec.HasSelectedRoute("ModularAggJoin"));
    EXPECT_NE(
        mod_exec.explain_plan.find("modular_multiplicity_and_threshold_agg"),
        std::string::npos)
        << mod_exec.explain_plan;

    ScopedEnvVar dis("TINYLAMB_DISABLE_MODULAR_AGG_JOINS", "1");
    const TracedSqlExecution ref_exec =
        RunTracedSelect(engine, ctx, four_tbl_sql);
    EXPECT_FALSE(ref_exec.HasSelectedRoute("ModularAggJoin"));
    ExpectRowsEquivalent(ref_exec.rows, mod_exec.rows, true,
                         "4-table composed threshold + 2 left joins");
  }
  db->DeleteAll();
}

TEST_F(SqlOverfitGuardTest,
       PerformanceCliffGuardUnderUnusedColumnAndRowCountNudge) {
  std::ostringstream ins_base_a;
  std::ostringstream ins_base_b;
  std::ostringstream ins_nudged_a;
  std::ostringstream ins_nudged_b;
  ins_base_a << "INSERT INTO t_left VALUES ";
  ins_base_b << "INSERT INTO t_right VALUES ";
  ins_nudged_a << "INSERT INTO t_left_p VALUES ";
  ins_nudged_b << "INSERT INTO t_right_p VALUES ";
  for (int i = 0; i < 100; ++i) {
    if (i > 0) {
      ins_base_a << ", ";
      ins_base_b << ", ";
      ins_nudged_a << ", ";
      ins_nudged_b << ", ";
    }
    ins_base_a << "(" << (i % 10) << ", " << i << ")";
    ins_base_b << "(" << (i % 10) << ", " << (i * 2) << ")";
    ins_nudged_a << "(" << (i % 10) << ", " << i << ", 999)";
    ins_nudged_b << "(" << (i % 10) << ", " << (i * 2) << ", 'unused')";
  }
  // +2% row-count nudge on perturbed tables + extra unused columns.
  ins_nudged_a << ", (99, 101, 999), (98, 102, 999)";
  ins_nudged_b << ", (97, 201, 'unused'), (96, 202, 'unused')";

  const std::string db_path = "overfit_cliff_guard-" + RandomString();
  auto db = Database::Create(db_path).MoveValue();
  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine engine(*db);
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE t_left(k INT64, v INT64)");
    ExecuteDdlOrDml(engine, ctx, "CREATE TABLE t_right(k INT64, w INT64)");
    ExecuteDdlOrDml(
        engine, ctx,
        "CREATE TABLE t_left_p(k INT64, v INT64, extra_unused INT64)");
    ExecuteDdlOrDml(
        engine, ctx,
        "CREATE TABLE t_right_p(k INT64, w INT64, note_unused VARCHAR(16))");
    ExecuteDdlOrDml(engine, ctx, ins_base_a.str());
    ExecuteDdlOrDml(engine, ctx, ins_base_b.str());
    ExecuteDdlOrDml(engine, ctx, ins_nudged_a.str());
    ExecuteDdlOrDml(engine, ctx, ins_nudged_b.str());
    ExecuteDdlOrDml(engine, ctx, "ANALYZE");

    const TracedSqlExecution base_exec =
        RunTracedSelect(engine, ctx,
                        "SELECT t_left.k, SUM(t_left.v + t_right.w) "
                        "FROM t_left JOIN t_right ON t_left.k = t_right.k "
                        "GROUP BY t_left.k ORDER BY t_left.k ASC");
    const TracedSqlExecution nudged_exec = RunTracedSelect(
        engine, ctx,
        "SELECT t_left_p.k, SUM(t_left_p.v + t_right_p.w) "
        "FROM t_left_p JOIN t_right_p ON t_left_p.k = t_right_p.k "
        "GROUP BY t_left_p.k ORDER BY t_left_p.k ASC");

    ExpectRowsEquivalent(base_exec.rows, nudged_exec.rows, true,
                         "unused column + 2% unmatched row nudge");
    ASSERT_FALSE(base_exec.work.empty());
    ASSERT_FALSE(nudged_exec.work.empty());
    if (base_exec.work.back().scan_rows.has_value() &&
        nudged_exec.work.back().scan_rows.has_value() &&
        *base_exec.work.back().scan_rows > 0) {
      const double ratio =
          static_cast<double>(*nudged_exec.work.back().scan_rows) /
          static_cast<double>(*base_exec.work.back().scan_rows);
      EXPECT_LE(ratio, 1.25) << "Performance cliff on scan_rows: " << ratio;
    }
  }
  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb::overfit_guard
