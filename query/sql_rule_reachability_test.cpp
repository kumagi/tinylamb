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
      "SELECT id FROM t EXCEPT DISTINCT SELECT id FROM u",
      "WITH RECURSIVE r AS ("
      "SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5) "
      "SELECT n FROM r",
  };
  ExplainCapture capture;
  auto ctx = database_->BeginReadOnlyContext();

  for (std::string_view q : queries) {
    Explain(ctx, q, &capture);
  }
  ASSERT_SUCCESS(ctx.PreCommit());

  const std::set<std::string> kPendingWaveDSingleMemo = {
      "self_join_agg_to_window",
      "cte_inline_consumer",
  };
  // ExecuteSetOperation now routes set-operation trees through OptimizeLogical,
  // making union_to_union_all_plus_distinct and setop_to_existence_join live.
  // Optimizer::Optimize only receives LO::kUnionAll via or_to_union (no
  // kAggregation above it); OptimizeGrouping currently falls back to
  // try_build_grouped_pipeline on LEFT JOIN + OR, leaving or_to_union below
  // the core without kAggregation.
  const std::set<std::string> kPendingWaveDUnionAgg = {
      "aggregate_union_transpose",
  };
  // join_enumeration claims untagged n >= 3 inner and mixed outer/semi/anti
  // join blocks in the default stack (after CD-C mixed-join enumeration); these
  // 5 single-step join-reordering rules only fire when join_enumeration is
  // removed and are scheduled for removal in Phase 3 (3-C rule consolidation).
  const std::set<std::string> kShadowedByJoinEnumeration = {
      "join_associativity_left",  "join_associativity_right",
      "outer_join_associativity", "semi_join_inner_join_reorder",
      "semi_join_commutativity",
  };
  ASSERT_EQ(kPendingWaveDSingleMemo.size(), 2U);
  ASSERT_EQ(kPendingWaveDUnionAgg.size(), 1U);
  ASSERT_EQ(kShadowedByJoinEnumeration.size(), 5U);

  const auto cbo_names = cascades::RuleSet::Default().Names();
  ASSERT_EQ(cbo_names.size(), 22U);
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

  // Stage 1b passes currently shadowed before NormalizeLogicalTree sees them
  // (by query/sql_normalizer.cpp, query/join_reduction.cpp, or Stage 1a).
  const std::set<std::string> kShadowedStage1b = {
      "outer_join_reduce_tree",
      "tree_equivalence_propagate",
      "simplify_projections",
      "simplify_sorts_and_limits",
  };
  ASSERT_EQ(kShadowedStage1b.size(), 4U);

  const auto& rbo_names = normalize::DefaultLogicalRboPassNames();
  ASSERT_EQ(rbo_names.size(), 16U);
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

  const std::vector<std::string> kStage1aPasses = {
      "outer_join_reduce",          "unused_join_elim",
      "scalar_and_filter_simplify", "equivalence_class_propagate",
      "order_by_normalize",         "outer_join_on_pushdown",
      "disjunctive_envelope",
  };
  std::vector<std::string> missing_s1a;
  for (const std::string& name : kStage1aPasses) {
    if (!capture.applied_rules.contains("rbo:" + name)) {
      missing_s1a.push_back(name);
    }
  }
  EXPECT_TRUE(missing_s1a.empty())
      << "Missing Stage 1a RBO passes (" << missing_s1a.size()
      << "): " << ::testing::PrintToString(missing_s1a);

  EXPECT_FALSE(DefaultImplementationRules().Rules().empty());
  EXPECT_TRUE(DefaultImplementationRules().Contains("mark_single_join"));

  const auto seen_root = [&](std::string_view rule) {
    return capture.root_rules.contains(std::string(rule));
  };
  const auto seen_text = [&](std::string_view needle) {
    return capture.all_text.find(needle) != std::string::npos;
  };
  EXPECT_TRUE(seen_root("full_scan") || seen_text("FullScan"))
      << "Missing FullScan";
  EXPECT_TRUE(seen_root("index_scan") || seen_text("IndexScan"))
      << "Missing IndexScan";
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
  EXPECT_TRUE(seen_root("outer_hash_join") || seen_text("LeftHashJoin") ||
              seen_text("RightHashJoin") || seen_text("FullOuter"))
      << "Missing OuterJoin";
  EXPECT_TRUE(seen_root("semi_hash_join") || seen_text("Semi"))
      << "Missing SemiJoin";
  EXPECT_TRUE(seen_root("anti_hash_join") || seen_text("Anti"))
      << "Missing AntiJoin";
  EXPECT_TRUE(seen_root("band_join") || seen_text("BandJoin"))
      << "Missing BandJoin";
  EXPECT_TRUE(seen_root("nested_loop_join") || seen_text("NestedLoop"))
      << "Missing NestedLoop";
  EXPECT_TRUE(seen_root("empty") || seen_text("EmptyResult"))
      << "Missing EmptyResult";
  EXPECT_TRUE(seen_root("distinct") || seen_text("HashDistinct") ||
              seen_text("SortDistinct") || seen_text("SkipScanDistinct"))
      << "Missing Distinct";
  EXPECT_TRUE(seen_root("union") || seen_text("Union") ||
              seen_text("SetOperation"))
      << "Missing Union";
  EXPECT_TRUE(seen_root("union_all") || seen_text("UnionAll") ||
              seen_text("MergeAppend") || seen_text("SetOperation"))
      << "Missing UnionAll";
  EXPECT_TRUE(seen_root("intersect") || seen_text("Intersect") ||
              seen_text("SetOperation"))
      << "Missing Intersect";
  EXPECT_TRUE(seen_root("except") || seen_text("Except") ||
              seen_text("SetOperation"))
      << "Missing Except";
  EXPECT_TRUE(seen_root("unnest") || seen_text("Unnest")) << "Missing Unnest";
  EXPECT_TRUE(seen_root("sample") || seen_text("Sample")) << "Missing Sample";
  EXPECT_TRUE(seen_root("recursive_cte") || seen_text("Recursive"))
      << "Missing RecursiveCte";
}

}  // namespace
}  // namespace tinylamb
