/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// End-to-end SQL reachability test for the default optimizer rule stack:
// RuleSet::Default() + DefaultImplementationRules() +
// ExpressionRuleSet::Default() via SqlEngine (no custom RuleSet).
//
// Verifies exact current reachability and fails immediately if any excluded
// set grows:
// - Logical CBO: 17/21 fire via SqlEngine (3 pending Wave D single-memo rules
//   plus aggregate_union_transpose, which needs kUnionAll under kAggregation
//   in one memo).
// - Stage 1a RBO: 7/7 fire via SqlEngine.
// - Stage 1b RBO: 12/16 fire via SqlEngine (4 are currently shadowed by
//   query/sql_normalizer.cpp, query/join_reduction.cpp, or Stage 1a).
// - Physical implementation operators: checked via EXPLAIN `Rule:` and plan
//   tree labels (mark_single_join remains pending Wave D).

#include <gtest/gtest.h>

#include <cstddef>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

struct ExplainCapture {
  std::set<std::string> applied_rules;
  std::set<std::string> root_rules;
  std::string all_text;
};

std::string_view Trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.back() == ' ' ||
                        s.back() == '\r' || s.back() == '\t')) {
    if (s.front() == ' ') {
      s.remove_prefix(1);
    } else {
      s.remove_suffix(1);
    }
  }
  return s;
}

void CollectRulesFromExplain(std::string_view text, ExplainCapture* out) {
  out->all_text.append(text);
  out->all_text.push_back('\n');

  size_t pos = 0;
  while (pos < text.size()) {
    size_t nl = text.find('\n', pos);
    if (nl == std::string_view::npos) {
      nl = text.size();
    }
    const std::string_view line = text.substr(pos, nl - pos);
    pos = nl + 1;

    constexpr std::string_view kApplied = "Applied rules: ";
    if (const size_t idx = line.find(kApplied); idx != std::string_view::npos) {
      const std::string_view csv = line.substr(idx + kApplied.size());
      size_t start = 0;
      while (start < csv.size()) {
        size_t comma = csv.find(',', start);
        if (comma == std::string_view::npos) {
          comma = csv.size();
        }
        const std::string_view token = Trim(csv.substr(start, comma - start));
        if (!token.empty()) {
          out->applied_rules.emplace(token);
        }
        start = comma + 1;
      }
    }

    constexpr std::string_view kRule = "Rule: ";
    if (const size_t idx = line.find(kRule); idx != std::string_view::npos) {
      const std::string_view token = Trim(line.substr(idx + kRule.size()));
      if (!token.empty()) {
        out->root_rules.emplace(token);
      }
    }
  }
}

class SqlRuleReachabilityTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSql frontend unavailable";
    }
    database_ =
        Database::Create("sql_rule_reach_" + RandomString()).MoveValue();
    engine_ = std::make_unique<SqlEngine>(*database_);
    auto ctx = database_->BeginContext();

    Exec(ctx,
         "CREATE TABLE t (id INT64 PRIMARY KEY, k INT64, v INT64, "
         "s STRING(MAX))");
    Exec(ctx,
         "CREATE TABLE u (id INT64 PRIMARY KEY, k INT64, v INT64, "
         "s STRING(MAX))");
    Exec(ctx,
         "CREATE TABLE w (id INT64 PRIMARY KEY, k INT64, v INT64, "
         "s STRING(MAX))");
    Exec(ctx, "CREATE TABLE d (k INT64 NOT NULL, v INT64, s STRING(MAX))");
    Exec(ctx,
         "CREATE TABLE p (id INT64 PRIMARY KEY, lo INT64, hi INT64, v INT64)");
    Exec(ctx, "CREATE TABLE arr_t (id INT64 PRIMARY KEY, xs ARRAY<INT64>)");
    Exec(ctx, "CREATE INDEX t_k_idx ON t (k)");
    Exec(ctx, "CREATE INDEX u_k_idx ON u (k)");
    Exec(ctx, "CREATE INDEX d_k_idx ON d (k)");
    Exec(ctx, "CREATE INDEX t_k_v_idx ON t (k, v)");

    std::string ins_t = "INSERT INTO t VALUES ";
    std::string ins_u = "INSERT INTO u VALUES ";
    std::string ins_w = "INSERT INTO w VALUES ";
    std::string ins_d = "INSERT INTO d VALUES ";
    std::string ins_p = "INSERT INTO p VALUES ";
    for (int i = 1; i <= 40; ++i) {
      if (i > 1) {
        ins_t += ", ";
        ins_u += ", ";
        ins_w += ", ";
        ins_d += ", ";
        ins_p += ", ";
      }
      const int k = (i % 5) + 1;
      const int v = i * 3;
      ins_t += "(" + std::to_string(i) + ", " + std::to_string(k) + ", " +
               std::to_string(v) + ", 't" + std::to_string(i) + "')";
      ins_u += "(" + std::to_string(i) + ", " + std::to_string(k) + ", " +
               std::to_string(v + 1) + ", 'u" + std::to_string(i) + "')";
      ins_w += "(" + std::to_string(i) + ", " + std::to_string(k) + ", " +
               std::to_string(v + 2) + ", 'w" + std::to_string(i) + "')";
      ins_d += "(" + std::to_string(k) + ", " + std::to_string(v) + ", 'd" +
               std::to_string(i) + "')";
      ins_p += "(" + std::to_string(i) + ", " + std::to_string(i) + ", " +
               std::to_string(i + 4) + ", " + std::to_string(v) + ")";
    }
    Exec(ctx, ins_t);
    Exec(ctx, ins_u);
    Exec(ctx, ins_w);
    Exec(ctx, ins_d);
    Exec(ctx, ins_p);
    Exec(ctx, "INSERT INTO arr_t VALUES (1, [10, 20]), (2, [30]), (3, [])");
    Exec(ctx, "ANALYZE TABLE t");
    Exec(ctx, "ANALYZE TABLE u");
    Exec(ctx, "ANALYZE TABLE w");
    Exec(ctx, "ANALYZE TABLE d");
    Exec(ctx, "ANALYZE TABLE p");
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  void TearDown() override {
    engine_.reset();
    database_.reset();
  }

  void Exec(TransactionContext& ctx, std::string_view sql) {
    StatusOr<Executor> res = engine_->Prepare(ctx, sql);
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql << "\n"
                                                 << engine_->LastError();
    Row row;
    while (res.Value()->Next(&row, nullptr)) {
      row = Row();
    }
    ASSERT_EQ(res.Value()->GetStatus(), Status::kSuccess) << sql;
  }

  void Explain(TransactionContext& ctx, std::string_view sql,
               ExplainCapture* capture) {
    const std::string explain_sql = "EXPLAIN " + std::string(sql);
    StatusOr<Executor> prepared = engine_->Prepare(ctx, explain_sql);
    ASSERT_EQ(prepared.GetStatus(), Status::kSuccess) << explain_sql << "\n"
                                                      << engine_->LastError();
    std::string text;
    Row row;
    while (prepared.Value()->Next(&row, nullptr)) {
      if (!row.values_.empty()) {
        text.append(row[0].type == ValueType::kVarChar ? row[0].AsStringView()
                                                       : row[0].AsString());
      }
      text.push_back('\n');
      row = Row();
    }
    ASSERT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << explain_sql;
    CollectRulesFromExplain(text, capture);
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SqlRuleReachabilityTest, DefaultStackCoversLogicalRboAndPhysicalRules) {
  const std::vector<std::string_view> queries = {
      // Joins, join ordering, outer/semi/anti/band joins.
      "SELECT t.k, u.v FROM t JOIN u ON t.id = u.id",
      "SELECT t.id, u.id, w.id FROM t JOIN u ON t.k = u.k JOIN w ON u.k = w.k",
      "SELECT t.id, u.id, w.id FROM t JOIN (u JOIN w ON u.id = w.id) ON t.id = "
      "u.id WHERE t.k IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16)",
      "SELECT t.id, u.id FROM t RIGHT JOIN u ON t.k = u.k",
      "SELECT t.id, u.id FROM t FULL OUTER JOIN u ON t.k = u.k",
      "SELECT t.id, u.id, w.id FROM t LEFT JOIN u ON t.k = u.k "
      "LEFT JOIN w ON u.k = w.k",
      "SELECT t.id FROM t LEFT JOIN u ON t.k = u.k WHERE u.k IS NULL",
      "SELECT t.id FROM t LEFT JOIN u ON t.id = u.id",
      "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.k AND u.v > 10",
      "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.k "
      "WHERE COALESCE(u.k, -1) > 0",
      "SELECT t.id, w.id FROM t JOIN w ON t.k = w.k "
      "WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
      "SELECT t.id FROM t WHERE EXISTS "
      "(SELECT 1 FROM u WHERE u.id = t.id AND u.v > 20)",
      "SELECT t.id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k) "
      "AND EXISTS (SELECT 1 FROM w WHERE w.k = t.k)",
      "SELECT t.id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
      "SELECT t.id, p.id FROM t JOIN p ON t.id BETWEEN p.lo AND p.hi",
      "SELECT t.id, u.id FROM t JOIN u ON t.id < u.id",
      "SELECT t.id, u.id FROM t CROSS JOIN u",
      "SELECT t.id, u.id FROM t LEFT JOIN u ON t.id = u.id "
      "WHERE t.v < u.v + 5",
      "SELECT t.id FROM t WHERE t.k = 1 AND 1 = 1",
      // Predicate rules: in_list_to_semi_join, or_to_union,
      // disjunctive_envelope.
      "SELECT id FROM t WHERE k IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, "
      "14, 15, 16)",
      "SELECT t.id, u.id FROM t LEFT JOIN u ON t.id = u.id "
      "WHERE t.k = 1 OR u.v = 6",
      "SELECT t.id, u.id FROM t JOIN u ON t.id = u.id "
      "WHERE (t.k = 1 AND u.k = 2 AND t.v > 3) OR "
      "(t.k = 3 AND u.k = 4 AND u.v > 5)",
      // Distinct & aggregation rules.
      "SELECT DISTINCT k, v FROM d",
      "SELECT DISTINCT id FROM t",
      "SELECT DISTINCT k FROM t",
      "SELECT DISTINCT u.v FROM d JOIN u ON d.k = u.id",
      "SELECT t.k, MIN(t.v), MAX(t.v) FROM t JOIN u ON t.k = u.k GROUP BY t.k",
      "SELECT t.k, MIN(t.v) FROM t JOIN u ON t.id = u.id GROUP BY t.k",
      "SELECT d.k, COUNT(*) FROM d JOIN u ON d.k = u.k GROUP BY d.k",
      "SELECT v, COUNT(k) FROM d GROUP BY v",
      "SELECT MIN(DISTINCT v) FROM t",
      "SELECT k, MAX(v) FROM t GROUP BY k HAVING MAX(v) > 10",
      "SELECT k, COUNT(*) FROM t GROUP BY k HAVING k > 1",
      // Sort, limit, topN, window, unnest, sample, set ops, recursive CTE.
      "SELECT id, v FROM t ORDER BY id, v",
      "SELECT id FROM t ORDER BY id, id",
      "SELECT k + 1 AS kp FROM t LIMIT 5",
      "SELECT t.id, u.id FROM t LEFT JOIN u ON t.k = u.id LIMIT 5",
      "SELECT id FROM t UNION ALL SELECT id FROM u ORDER BY id LIMIT 5",
      "SELECT id, AVG(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND "
      "3 FOLLOWING) FROM t ORDER BY id LIMIT 5 OFFSET 2",
      "SELECT id FROM t WHERE id = 1",
      "SELECT id, v FROM t ORDER BY v LIMIT 5",
      "SELECT id FROM t WHERE FALSE",
      "SELECT id, x FROM arr_t, UNNEST(arr_t.xs) AS x",
      "SELECT x FROM UNNEST([10, 20]) AS x",
      "SELECT id FROM t TABLESAMPLE BERNOULLI (50 PERCENT)",
      "SELECT id FROM t UNION DISTINCT SELECT id FROM u",
      "SELECT id FROM t UNION ALL SELECT id FROM u",
      "SELECT id FROM t INTERSECT DISTINCT SELECT id FROM u",
      "SELECT k FROM t INTERSECT DISTINCT SELECT id FROM u",
      "SELECT id FROM t EXCEPT DISTINCT SELECT id FROM u",
      "WITH RECURSIVE r AS ("
      "SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
      "SELECT n FROM r",
      "WITH c AS (SELECT id, k, v FROM t) "
      "SELECT c1.id, c2.v FROM c c1 JOIN c c2 ON c1.k = c2.k "
      "WHERE c1.id = 1 AND c2.id = 2",
      // Live SQL coverage for aggregate_union_transpose,
      // self_join_agg_to_window, and 3..15 element IN/OR in_list_to_semi_join.
      "SELECT k, COUNT(*) FROM (SELECT k, v FROM t UNION ALL "
      "SELECT k, v FROM u) s GROUP BY k",
      "SELECT t.id, t.v FROM t JOIN "
      "(SELECT k, AVG(v) AS avg_v FROM t GROUP BY k) d "
      "ON t.k = d.k WHERE t.v > d.avg_v",
      "SELECT id FROM t WHERE k IN (1, 2, 3, 4)",
      // join_disjunction_to_union_all,
      // eager_distinct_agg_below_join,
      // split_multi_distinct_aggregate,
      // lazy_aggregation_over_unique_join.
      "SELECT t.id, u.id FROM t JOIN u ON t.k = u.k OR t.v = u.v",
      "SELECT u.k, COUNT(DISTINCT t.v) FROM t JOIN u ON t.k = u.id "
      "GROUP BY u.k",
      "SELECT k, COUNT(DISTINCT v), COUNT(DISTINCT s), SUM(id) FROM t "
      "GROUP BY k",
      "SELECT u.s, x.c FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) x "
      "JOIN u ON x.k = u.id",
  };
  ExplainCapture capture;
  auto ctx = database_->BeginReadOnlyContext();

  for (std::string_view q : queries) {
    Explain(ctx, q, &capture);
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  const std::set<std::string> kPendingWaveDSingleMemo = {};
  const std::set<std::string> kPendingWaveDUnionAgg = {};
  const std::set<std::string> kShadowedByJoinEnumeration = {};
  ASSERT_EQ(kPendingWaveDSingleMemo.size(), 0U);
  ASSERT_EQ(kPendingWaveDUnionAgg.size(), 0U);
  ASSERT_EQ(kShadowedByJoinEnumeration.size(), 0U);

  const auto cbo_names = cascades::RuleSet::Default().Names();
  ASSERT_EQ(cbo_names.size(), 19U);
  std::vector<std::string> missing_cbo;
  for (const std::string& name : cbo_names) {
    if (kPendingWaveDSingleMemo.contains(name) ||
        kPendingWaveDUnionAgg.contains(name) ||
        kShadowedByJoinEnumeration.contains(name)) {
      continue;
    }
    if (!capture.applied_rules.contains(name)) {
      missing_cbo.push_back(name);
    }
  }
  EXPECT_TRUE(missing_cbo.empty())
      << "Missing default CBO rules (" << missing_cbo.size()
      << "): " << ::testing::PrintToString(missing_cbo);

  // All 17 Stage 1b RBO passes must fire live on real SQL (0 shadowed).
  const std::set<std::string> kShadowedStage1b = {};
  ASSERT_EQ(kShadowedStage1b.size(), 0U);

  const auto& rbo_names = normalize::DefaultLogicalRboPassNames();
  ASSERT_EQ(rbo_names.size(), 17U);
  std::vector<std::string> missing_rbo;
  for (const std::string& name : rbo_names) {
    if (kShadowedStage1b.contains(name)) {
      continue;
    }
    if (!capture.applied_rules.contains("rbo:" + name)) {
      missing_rbo.push_back(name);
    }
  }
  EXPECT_TRUE(missing_rbo.empty())
      << "Missing Stage 1b RBO passes (" << missing_rbo.size()
      << "): " << ::testing::PrintToString(missing_rbo);

  // Plain SELECT/JOIN/GROUP BY runs on the unified OptimizeLogical path
  // (Stage 1b RBO), so all 4 formerly shadowed Stage 1b passes fire live.
  EXPECT_TRUE(capture.applied_rules.contains("rbo:outer_join_reduce_tree"));
  EXPECT_TRUE(capture.applied_rules.contains("rbo:tree_equivalence_propagate"));
  EXPECT_TRUE(capture.applied_rules.contains("rbo:simplify_projections"));
  EXPECT_TRUE(capture.applied_rules.contains("rbo:simplify_sorts_and_limits"));

  ASSERT_EQ(DefaultImplementationRules().Rules().size(), 27U);
  EXPECT_TRUE(DefaultImplementationRules().Contains("scan"));
  EXPECT_TRUE(DefaultImplementationRules().Contains("vector_search"));
  EXPECT_TRUE(DefaultImplementationRules().Contains("set_operation"));
  EXPECT_TRUE(DefaultImplementationRules().Contains("cte"));
  EXPECT_TRUE(DefaultImplementationRules().Contains("hash_join"));

  const auto seen_root = [&](std::string_view rule) {
    return capture.root_rules.contains(std::string(rule));
  };
  const auto seen_text = [&](std::string_view needle) {
    return capture.all_text.find(needle) != std::string::npos;
  };
  EXPECT_TRUE(seen_root("scan") || seen_text("FullScan")) << "Missing FullScan";
  EXPECT_TRUE(seen_text("IndexScan")) << "Missing IndexScan";
  EXPECT_TRUE(seen_root("sort") || seen_text("BufferedSort"))
      << "Missing BufferedSort";
  EXPECT_TRUE(seen_root("topn") || seen_text("TopN")) << "Missing TopN";
  EXPECT_TRUE(seen_root("limit") || seen_text("Limit:")) << "Missing Limit";
  EXPECT_TRUE(seen_root("aggregation") || seen_text("HashAggregate") ||
              seen_text("GroupAgg"))
      << "Missing Aggregation";
  EXPECT_TRUE(seen_root("window") || seen_text("Window")) << "Missing Window";
  EXPECT_TRUE(seen_root("hash_join") || seen_text("HashJoin"))
      << "Missing HashJoin";
  EXPECT_TRUE(seen_text("LeftHashJoin") || seen_text("RightHashJoin") ||
              seen_text("FullOuter"))
      << "Missing OuterJoin";
  EXPECT_TRUE(seen_text("Semi")) << "Missing SemiJoin";
  EXPECT_TRUE(seen_text("Anti")) << "Missing AntiJoin";
  EXPECT_TRUE(seen_root("band_join") || seen_text("BandJoin"))
      << "Missing BandJoin";
  EXPECT_TRUE(seen_root("nested_loop_join") || seen_text("NestedLoop"))
      << "Missing NestedLoop";
  EXPECT_TRUE(seen_root("empty") || seen_text("EmptyResult"))
      << "Missing EmptyResult";
  EXPECT_TRUE(seen_root("distinct") || seen_text("HashDistinct") ||
              seen_text("SortDistinct") || seen_text("SkipScanDistinct"))
      << "Missing Distinct";
  EXPECT_TRUE(seen_root("set_operation") || seen_text("Union") ||
              seen_text("SetOperation"))
      << "Missing Union";
  EXPECT_TRUE(seen_text("UnionAll") || seen_text("MergeAppend") ||
              seen_text("SetOperation"))
      << "Missing UnionAll";
  EXPECT_TRUE(seen_text("Intersect") || seen_text("SetOperation"))
      << "Missing Intersect";
  EXPECT_TRUE(seen_text("Except") || seen_text("SetOperation"))
      << "Missing Except";
  EXPECT_TRUE(seen_root("unnest") || seen_text("Unnest")) << "Missing Unnest";
  EXPECT_TRUE(seen_root("sample") || seen_text("Sample")) << "Missing Sample";
  EXPECT_TRUE(seen_root("recursive_cte") || seen_text("Recursive"))
      << "Missing RecursiveCte";
}

TEST_F(
    SqlRuleReachabilityTest,
    OptimizeLogicalFiresPredicateOnlyRulesAcrossClausesAndPreservesSemantics) {
  auto ctx_setup = database_->BeginContext();
  Exec(ctx_setup,
       "CREATE TABLE opt_dt (id INT64 PRIMARY KEY, k INT64, v INT64, "
       "d DATE, s STRING(MAX), x DOUBLE)");
  Exec(ctx_setup,
       "CREATE TABLE opt_r (id INT64 PRIMARY KEY, k INT64 NOT NULL, v INT64)");
  Exec(ctx_setup,
       "INSERT INTO opt_dt VALUES "
       "(1, 1, 10, DATE '2025-01-01', 'alpha_1', 1.0), "
       "(2, 2, 20, DATE '2025-01-02', 'alpha_2', 6.0), "
       "(3, 3, 30, DATE '2025-01-02', 'beta_1', CAST('NaN' AS FLOAT64)), "
       "(4, 3, 40, DATE '2025-02-15', 'alpha_3', NULL), "
       "(5, NULL, 50, DATE '2025-03-01', 'gamma_1', 3.0)");
  Exec(ctx_setup,
       "INSERT INTO opt_r VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)");
  Exec(ctx_setup, "ANALYZE TABLE opt_dt");
  Exec(ctx_setup, "ANALYZE TABLE opt_r");
  ASSERT_SUCCESS(ctx_setup.PreCommit());

  auto run_traced = [&](TransactionContext& ctx, std::string_view sql,
                        std::unordered_set<std::string>* fired) {
    fired->clear();
    {
      ScopedExpressionRuleTrace trace(fired);
      StatusOr<Executor> exp_res =
          engine_->Prepare(ctx, "EXPLAIN " + std::string(sql));
      if (exp_res.HasValue()) {
        ExplainCapture cap;
        Row row;
        while (exp_res.Value()->Next(&row, nullptr)) {
          if (row.Size() > 0 && row[0].type == ValueType::kVarChar) {
            CollectRulesFromExplain(row[0].AsString(), &cap);
          }
          row = Row();
        }
        for (const std::string& r : cap.applied_rules) {
          if (r.starts_with("expr:")) {
            fired->insert(r.substr(5));
          }
        }
      }
    }
    ScopedExpressionRuleTrace trace(fired);
    StatusOr<Executor> res = engine_->Prepare(ctx, sql);
    EXPECT_EQ(res.GetStatus(), Status::kSuccess) << sql << "\n"
                                                 << engine_->LastError();
    std::vector<Row> rows;
    if (res.HasValue()) {
      Row row;
      while (res.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
        row = Row();
      }
      EXPECT_EQ(res.Value()->GetStatus(), Status::kSuccess) << sql;
    }
    return rows;
  };

  auto ctx = database_->BeginReadOnlyContext();
  std::unordered_set<std::string> fired;

  // WHERE in OptimizeLogical (routed via EXISTS subquery into
  // TryOptimizeLogicalSelect): sarg_simplify, de_morgan,
  // arith_inverse_sargable (+ RewriteTypedArithmetic),
  // date_arith_and_extract_sargable, like_and_regex_prefix_envelope.
  {
    const auto rows =
        run_traced(ctx,
                   "SELECT id FROM opt_dt "
                   "WHERE k >= 1 AND k <= 10 AND k >= 2 "
                   "AND (k + 1) + 2 = 6 "
                   "AND d >= DATE '2020-01-01' AND d <= DATE '2030-01-01' "
                   "AND DATE_ADD(d, INTERVAL 1 DAY) = DATE '2025-01-03' "
                   "AND s LIKE 'beta%_1' "
                   "AND NOT (v < 15 OR v > 45) "
                   "AND EXISTS (SELECT 1 FROM opt_r r WHERE r.id = opt_dt.id) "
                   "ORDER BY id",
                   &fired);

    EXPECT_TRUE(fired.contains("sarg_simplify"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("de_morgan")) << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("date_arith_and_extract_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("like_and_regex_prefix_envelope"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{3}));
  }

  // JOIN ON (inner via multi-use CTE + left outer via EXISTS) in
  // OptimizeLogical: predicate rules fire and preserve unmatched / NULL rows.
  {
    const auto inner_rows =
        run_traced(ctx,
                   "WITH c AS (SELECT id, k, v FROM opt_r) "
                   "SELECT c1.id FROM c c1 JOIN c c2 "
                   "ON c1.id = c2.id AND c2.k >= 1 AND c2.k <= 10 "
                   "AND (c2.k + 1) + 1 = 4 AND c2.v >= 10 AND c2.v >= 20 "
                   "ORDER BY c1.id",
                   &fired);

    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("sarg_simplify"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(inner_rows.size(), 1U);
    EXPECT_EQ(inner_rows[0][0], Value(int64_t{2}));

    const auto rows =
        run_traced(ctx,
                   "SELECT a.id, r.v FROM opt_dt a LEFT JOIN opt_r r "
                   "ON a.id = r.id AND SAFE_ADD(r.v, 1) = 21 "
                   "AND r.k >= 1 AND r.k >= 2 AND NOT (r.k < 2 OR r.k > 3) "
                   "WHERE a.id IN (1, 2, 5) "
                   "AND EXISTS (SELECT 1 FROM opt_dt z WHERE z.id = a.id) "
                   "ORDER BY a.id",
                   &fired);

    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("sarg_simplify"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("de_morgan")) << ::testing::PrintToString(fired);
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value()}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{20})}));
    EXPECT_EQ(rows[2], Row({Value(int64_t{5}), Value()}));
  }

  // Outer-join NOT NULL guard: WHERE r.k IS NULL must keep unmatched rows even
  // though opt_r.k is declared NOT NULL.
  {
    const auto rows =
        run_traced(ctx,
                   "SELECT a.id FROM opt_dt a LEFT JOIN opt_r r ON a.id = r.id "
                   "WHERE r.k IS NULL "
                   "AND EXISTS (SELECT 1 FROM opt_dt z WHERE z.id = a.id) "
                   "ORDER BY a.id",
                   &fired);

    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{4}));
    EXPECT_EQ(rows[1][0], Value(int64_t{5}));
  }

  // HAVING in OptimizeLogical (routed via COUNT(DISTINCT ...)):
  // date_arith_and_extract_sargable, arith_inverse_sargable, and sarg_simplify
  // fire on post-agg schema.
  {
    const auto rows =
        run_traced(ctx,
                   "SELECT d, SUM(v) AS sv, COUNT(DISTINCT id) AS cd "
                   "FROM opt_dt GROUP BY d "
                   "HAVING DATE_DIFF(d, DATE '2025-01-01', DAY) = 1 "
                   "AND SAFE_ADD(SUM(v), 1) = 51 "
                   "AND SUM(v) >= 10 AND SUM(v) >= 40",
                   &fired);

    EXPECT_TRUE(fired.contains("date_arith_and_extract_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("sarg_simplify"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][1], Value(int64_t{50}));
    EXPECT_EQ(rows[0][2], Value(int64_t{2}));
  }

  // QUALIFY in OptimizeLogical (routed via EXISTS subquery):
  // arith_inverse_sargable and sarg_simplify fire on post-window schema.
  {
    const auto rows = run_traced(
        ctx,
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY d ORDER BY id) AS rn "
        "FROM opt_dt "
        "WHERE EXISTS (SELECT 1 FROM opt_r r WHERE r.id = opt_dt.id) "
        "QUALIFY SAFE_ADD(rn, 1) <= 3 AND rn >= 1 AND rn >= 2 "
        "ORDER BY id",
        &fired);

    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    EXPECT_TRUE(fired.contains("sarg_simplify"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{3}), Value(int64_t{2})}));
  }

  // NaN preservation: NOT (x < 5.0) must NOT invert to x >= 5.0 and must keep
  // the NaN row (id=3) along with x=6.0 (id=2).
  {
    const auto rows =
        run_traced(ctx,
                   "SELECT id FROM opt_dt "
                   "WHERE NOT (x < 5.0) "
                   "AND EXISTS (SELECT 1 FROM opt_dt z WHERE z.id = opt_dt.id) "
                   "ORDER BY id",
                   &fired);

    EXPECT_FALSE(fired.contains("not_comparison"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{2}));
    EXPECT_EQ(rows[1][0], Value(int64_t{3}));
  }

  // Error suppression preservation: short-circuiting avoids division by zero
  // for non-matching rows, while reachable division by zero still fails.
  {
    const auto safe_rows =
        run_traced(ctx,
                   "SELECT id FROM opt_dt "
                   "WHERE id = 2 AND k >= 0 AND k <= 10 AND k + 1 = 3 "
                   "AND 1 / (id - 1) > 0 "
                   "AND EXISTS (SELECT 1 FROM opt_r r WHERE r.id = opt_dt.id)",
                   &fired);

    EXPECT_TRUE(fired.contains("arith_inverse_sargable"))
        << ::testing::PrintToString(fired);
    ASSERT_EQ(safe_rows.size(), 1U);
    EXPECT_EQ(safe_rows[0][0], Value(int64_t{2}));

    StatusOr<Executor> bad = engine_->Prepare(
        ctx,
        "SELECT id FROM opt_dt "
        "WHERE id = 1 AND 1 / (id - 1) > 0 "
        "AND EXISTS (SELECT 1 FROM opt_r r WHERE r.id = opt_dt.id)");
    bool failed = !bad.HasValue();
    if (bad.HasValue()) {
      Row r;
      while (bad.Value()->Next(&r, nullptr)) {
      }
      failed = bad.Value()->GetStatus() != Status::kSuccess;
    }
    EXPECT_TRUE(failed);
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(SqlRuleReachabilityTest,
       OptimizeLogicalSkipsPreDecorrelationInnerJoinNotNullInjection) {
  auto ctx = database_->BeginContext();
  Exec(ctx, "CREATE TABLE corr_outer (id INT64, item_sk INT64, amt INT64)");
  Exec(ctx, "CREATE TABLE corr_sales (item_sk INT64, d_sk INT64, amt INT64)");
  Exec(ctx,
       "CREATE TABLE wide_ws (ord INT64, wh INT64, c1 INT64, c2 INT64, "
       "c3 INT64, c4 INT64, c5 STRING(MAX), c6 STRING(MAX))");
  Exec(ctx,
       "INSERT INTO corr_outer VALUES "
       "(1, 10, 50), (2, 10, 15), (3, 20, 40), (4, NULL, 99)");
  Exec(ctx,
       "INSERT INTO corr_sales VALUES "
       "(10, 1, 20), (10, 2, 40), (20, 1, 50), (NULL, 1, 1)");
  Exec(ctx,
       "INSERT INTO wide_ws VALUES "
       "(100, 1, 1, 2, 3, 4, 'a', 'b'), "
       "(100, 2, 1, 2, 3, 4, 'c', 'd'), "
       "(101, 1, 1, 2, 3, 4, 'e', 'f'), "
       "(102, 3, 1, 2, 3, 4, 'g', 'h'), "
       "(102, 4, 1, 2, 3, 4, 'i', 'j'), "
       "(NULL, 1, 1, 2, 3, 4, 'k', 'l')");
  Exec(ctx, "ANALYZE TABLE corr_outer");
  Exec(ctx, "ANALYZE TABLE corr_sales");
  Exec(ctx, "ANALYZE TABLE wide_ws");
  ASSERT_SUCCESS(ctx.PreCommit());

  auto run_rows = [&](TransactionContext& rctx, std::string_view sql) {
    StatusOr<Executor> prep = engine_->Prepare(rctx, sql);
    EXPECT_EQ(prep.GetStatus(), Status::kSuccess) << sql << "\n"
                                                  << engine_->LastError();
    std::vector<Row> rows;
    if (!prep.HasValue()) {
      return rows;
    }
    Row row;
    while (prep.Value()->Next(&row, nullptr)) {
      rows.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(prep.Value()->GetStatus(), Status::kSuccess) << sql;
    return rows;
  };

  ctx = database_->BeginReadOnlyContext();

  // Correlated scalar aggregate over nullable equi-key (TPC-DS q92/q41 shape):
  // must NOT inject `o.item_sk IS NOT NULL` into the inner WHERE before
  // decorrelation, so unnesting uses direct LeftHashJoin instead of Neumann
  // `$djoin_` NestedLoop/SharedCte fallback.
  const std::string_view corr_sql =
      "SELECT o.id FROM corr_outer o "
      "WHERE o.amt > (SELECT AVG(s.amt) FROM corr_sales s "
      "WHERE s.item_sk = o.item_sk AND s.d_sk >= 1) "
      "ORDER BY o.id";
  ExplainCapture corr_plan;
  Explain(ctx, corr_sql, &corr_plan);
  const std::vector<Row> corr_rows = run_rows(ctx, corr_sql);

  EXPECT_NE(corr_plan.all_text.find("LeftHashJoin"), std::string::npos)
      << corr_plan.all_text;
  EXPECT_EQ(corr_plan.all_text.find("$djoin_"), std::string::npos)
      << corr_plan.all_text;
  EXPECT_EQ(corr_plan.all_text.find("NestedLoopJoin"), std::string::npos)
      << corr_plan.all_text;
  EXPECT_EQ(corr_plan.all_text.find("SharedCteScan"), std::string::npos)
      << corr_plan.all_text;
  ASSERT_EQ(corr_rows.size(), 1U);
  EXPECT_EQ(corr_rows[0][0], Value(int64_t{1}));

  // Self-join CTE over wide table (TPC-DS q95 `ws_wh` shape): must NOT inject
  // spurious `IS NOT NULL` filters on the base scans, keeping column pruning
  // narrowed to 2/8 columns instead of reading all 8 columns.
  const std::string_view cte_sql =
      "WITH ws_wh AS ("
      "  SELECT ws1.ord, ws1.wh AS wh1, ws2.wh AS wh2 "
      "  FROM wide_ws ws1, wide_ws ws2 "
      "  WHERE ws1.ord = ws2.ord AND ws1.wh <> ws2.wh"
      ") "
      "SELECT COUNT(DISTINCT ord) FROM ws_wh "
      "WHERE ord IN (SELECT ord FROM ws_wh)";
  ExplainCapture cte_plan;
  Explain(ctx, cte_sql, &cte_plan);
  ExplainCapture cte_pipe;
  {
    const std::string pipe_sql = "EXPLAIN (PIPELINE) " + std::string(cte_sql);
    StatusOr<Executor> prep = engine_->Prepare(ctx, pipe_sql);
    ASSERT_EQ(prep.GetStatus(), Status::kSuccess) << engine_->LastError();
    Row r;
    while (prep.Value()->Next(&r, nullptr)) {
      if (!r.values_.empty()) {
        cte_pipe.all_text.append(r[0].type == ValueType::kVarChar
                                     ? r[0].AsStringView()
                                     : r[0].AsString());
        cte_pipe.all_text.push_back('\n');
      }
      r = Row();
    }
    ASSERT_EQ(prep.Value()->GetStatus(), Status::kSuccess);
  }
  const std::vector<Row> cte_rows = run_rows(ctx, cte_sql);

  EXPECT_NE(cte_plan.all_text.find("live=2/2 op=scan"), std::string::npos)
      << cte_plan.all_text;
  EXPECT_EQ(cte_plan.all_text.find("live=2/8"), std::string::npos)
      << cte_plan.all_text;
  EXPECT_EQ(cte_plan.all_text.find("live=8/8"), std::string::npos)
      << cte_plan.all_text;
  EXPECT_NE(cte_pipe.all_text.find("columns=2/8"), std::string::npos)
      << cte_pipe.all_text;
  EXPECT_EQ(cte_plan.all_text.find("IS NOT NULL"), std::string::npos)
      << cte_plan.all_text;
  EXPECT_EQ(cte_plan.all_text.find("$cse_"), std::string::npos)
      << cte_plan.all_text;
  ASSERT_EQ(cte_rows.size(), 1U);
  EXPECT_EQ(cte_rows[0][0], Value(int64_t{2}));
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(SqlRuleReachabilityTest,
       LiveSqlUnblocksAggUnionTransposeSelfJoinWindowAndMidInList) {
  auto ctx = database_->BeginReadOnlyContext();
  auto run_rows = [&](std::string_view sql) {
    std::vector<Row> rows;
    StatusOr<Executor> prep = engine_->Prepare(ctx, sql);
    EXPECT_EQ(prep.GetStatus(), Status::kSuccess) << sql << "\n"
                                                  << engine_->LastError();
    if (!prep.HasValue()) {
      return rows;
    }
    Row r;
    while (prep.Value()->Next(&r, nullptr)) {
      rows.push_back(std::move(r));
      r = Row();
    }
    EXPECT_EQ(prep.Value()->GetStatus(), Status::kSuccess) << sql;
    return rows;
  };

  // 1) aggregate_union_transpose fires from live SQL and returns exact rows.
  const std::string_view agg_union_sql =
      "SELECT k, COUNT(*) AS cnt, SUM(v) AS tot "
      "FROM (SELECT k, v FROM t UNION ALL SELECT k, v FROM u) s "
      "GROUP BY k ORDER BY k";
  ExplainCapture agg_union_cap;
  Explain(ctx, agg_union_sql, &agg_union_cap);
  EXPECT_TRUE(agg_union_cap.applied_rules.contains("aggregate_union_transpose"))
      << agg_union_cap.all_text;
  const auto agg_union_rows = run_rows(agg_union_sql);
  ASSERT_EQ(agg_union_rows.size(), 5U);
  EXPECT_EQ(agg_union_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(agg_union_rows[0][1], Value(int64_t{16}));

  // 2) self_join_agg_to_window fires from plain live SQL and returns exact
  //    rows.
  const std::string_view self_win_sql =
      "SELECT t.id, t.v FROM t JOIN "
      "(SELECT k, AVG(v) AS avg_v FROM t GROUP BY k) d "
      "ON t.k = d.k WHERE t.v > d.avg_v ORDER BY t.id";
  ExplainCapture self_win_cap;
  Explain(ctx, self_win_sql, &self_win_cap);
  EXPECT_TRUE(self_win_cap.applied_rules.contains("self_join_agg_to_window"))
      << self_win_cap.all_text;
  const auto self_win_rows = run_rows(self_win_sql);
  EXPECT_EQ(self_win_rows.size(), 20U);

  // 3) 3..15 element IN list and 4-way OR folded by or_equalities_to_in fire
  //    in_list_to_semi_join from live SQL.
  const std::string_view mid_in_sql =
      "SELECT id FROM t WHERE k IN (1, 2, 3) ORDER BY id";
  const std::string_view mid_or_sql =
      "SELECT id FROM t WHERE k = 1 OR k = 2 OR k = 3 ORDER BY id";
  ExplainCapture mid_in_cap;
  ExplainCapture mid_or_cap;
  Explain(ctx, mid_in_sql, &mid_in_cap);
  Explain(ctx, mid_or_sql, &mid_or_cap);
  EXPECT_TRUE(mid_in_cap.applied_rules.contains("in_list_to_semi_join"))
      << mid_in_cap.all_text;
  EXPECT_TRUE(mid_or_cap.applied_rules.contains("in_list_to_semi_join"))
      << mid_or_cap.all_text;
  EXPECT_EQ(run_rows(mid_in_sql), run_rows(mid_or_sql));
  EXPECT_EQ(run_rows(mid_in_sql).size(), 24U);

  ASSERT_SUCCESS(ctx.PreCommit());
}

}  // namespace
}  // namespace tinylamb
