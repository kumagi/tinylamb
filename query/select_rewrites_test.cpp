/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "plan/optimizer.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::unique_ptr<SelectStatement> ParseSelect(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    return nullptr;
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  if (!visited.HasValue()) {
    return nullptr;
  }
  std::unique_ptr<Statement> statement = std::move(visited).MoveValue();
  if (statement == nullptr || statement->Type() != StatementType::kSelect) {
    return nullptr;
  }
  return std::unique_ptr<SelectStatement>(dynamic_cast<SelectStatement*>(
      statement
          .release()));  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
}

class SelectRewritesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "GoogleSQL frontend unavailable";
    }
    db_ = Database::Create("select-rewrites-" + RandomString()).MoveValue();
    ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*db_);
    ASSERT_TRUE(engine_
                    ->Execute(*ctx_,
                              "CREATE TABLE items (id INT64 PRIMARY KEY, "
                              "category INT64, price INT64, name STRING);")
                    .HasValue());
    auto inserted =
        engine_->Execute(*ctx_,
                         "INSERT INTO items VALUES (1, 10, 100, 'a'), "
                         "(2, 10, 200, 'b'), (3, 20, 300, 'c');");
    ASSERT_TRUE(inserted.HasValue());
    inserted.Value().Drain();
    ASSERT_EQ(inserted.Value().GetStatus(), Status::kSuccess);
  }

  std::string ExplainText(const std::string& sql) {
    auto r = engine_->Execute(*ctx_, "EXPLAIN " + sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    std::string out;
    if (r.HasValue()) {
      for (const Row& row : r.Value().Collect()) {
        out += row[0].AsString();
        out.push_back('\n');
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  }

  void TearDown() override {
    engine_.reset();
    ctx_.reset();
    if (db_ != nullptr) {
      db_->DeleteAll();
    }
    db_.reset();
  }

  std::unique_ptr<Database> db_;
  std::unique_ptr<TransactionContext> ctx_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(SelectRewritesTest, InlineSingleUseCtesReplacesSingleReference) {
  auto stmt = ParseSelect(
      "WITH single_cte AS (SELECT id, price FROM items WHERE price > 50) "
      "SELECT id FROM single_cte WHERE id < 10");
  ASSERT_NE(stmt, nullptr);
  EXPECT_EQ(stmt->WithQueries().size(), 1U);
  EXPECT_TRUE(InlineSingleUseCtes(stmt.get()));
  EXPECT_TRUE(stmt->WithQueries().empty());
  ASSERT_EQ(stmt->Sources().size(), 1U);
  EXPECT_NE(stmt->Sources()[0].query, nullptr);

  // Multi-use CTE must not be inlined by InlineSingleUseCtes.
  auto multi = ParseSelect(
      "WITH shared_cte AS (SELECT id, price FROM items) "
      "SELECT a.id FROM shared_cte a JOIN shared_cte b ON a.id = b.id");
  ASSERT_NE(multi, nullptr);
  EXPECT_FALSE(InlineSingleUseCtes(multi.get()));
  EXPECT_EQ(multi->WithQueries().size(), 1U);
}

TEST_F(SelectRewritesTest, InlineSingleUseCtesDoesNotStopEarlyAsMapShrinks) {
  auto stmt = ParseSelect(
      "WITH a AS (SELECT id FROM items), "
      "b AS (SELECT id FROM items), "
      "c AS (SELECT id FROM items) "
      "SELECT a.id FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id");
  ASSERT_NE(stmt, nullptr);
  EXPECT_EQ(stmt->WithQueries().size(), 3U);

  const bool changed = InlineSingleUseCtes(stmt.get());

  EXPECT_TRUE(changed);
  EXPECT_TRUE(stmt->WithQueries().empty());
  ASSERT_EQ(stmt->Sources().size(), 3U);
  EXPECT_NE(stmt->Sources()[0].query, nullptr);
  EXPECT_NE(stmt->Sources()[1].query, nullptr);
  EXPECT_NE(stmt->Sources()[2].query, nullptr);
}

TEST_F(SelectRewritesTest, SingleUseUnionInsideCteClonesItsConsumer) {
  const std::string sql =
      "WITH raw AS (SELECT category,price FROM ("
      "SELECT category,price FROM items UNION ALL SELECT category,price FROM "
      "items) u),"
      "totals AS (SELECT category,SUM(price) AS total FROM raw GROUP BY "
      "category) "
      "SELECT a.category,a.total FROM totals a JOIN totals b ON "
      "a.category=b.category "
      "ORDER BY a.category";
  auto statement = ParseSelect(sql);
  ASSERT_NE(statement, nullptr);
  const auto original_consumer = statement->WithQueries().at("totals");
  ASSERT_EQ(original_consumer->Sources()[0].table, "raw");
  EXPECT_TRUE(InlineSingleUseCtes(statement.get()));
  EXPECT_FALSE(statement->WithQueries().contains("raw"));
  const auto rewritten = statement->WithQueries().at("totals");
  EXPECT_NE(rewritten.get(), original_consumer.get());
  EXPECT_EQ(original_consumer->Sources()[0].table, "raw");
  EXPECT_EQ(original_consumer->Sources()[0].query, nullptr);
  EXPECT_NE(rewritten->Sources()[0].query, nullptr);
  EXPECT_EQ(rewritten->Sources()[0].alias, "raw");
  auto result = engine_->Execute(*ctx_, sql);
  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value().Collect(),
            std::vector<Row>(
                {Row({Value(10), Value(600)}), Row({Value(20), Value(600)})}));
  EXPECT_EQ(result.Value().GetStatus(), Status::kSuccess);
  for (const auto& body :
       {"SELECT id FROM items LIMIT 1",
        "SELECT id FROM items UNION DISTINCT SELECT id FROM items"}) {
    auto fenced = ParseSelect(
        std::string("WITH raw AS (") + body +
        "), totals AS (SELECT SUM(id) AS n FROM raw) SELECT n FROM totals");
    ASSERT_NE(fenced, nullptr);
    InlineSingleUseCtes(fenced.get());
    EXPECT_TRUE(fenced->WithQueries().contains("raw"));
  }
  auto shared = ParseSelect(
      "WITH raw AS (SELECT id FROM items), totals AS (SELECT SUM(id) AS n FROM "
      "raw) "
      "SELECT r.id,t.n FROM raw r,totals t");
  ASSERT_NE(shared, nullptr);
  InlineSingleUseCtes(shared.get());
  EXPECT_TRUE(shared->WithQueries().contains("raw"));
}

TEST_F(SelectRewritesTest, ExpandStarWithModifiersAppliesExceptAndReplace) {
  auto stmt = ParseSelect(
      "SELECT * EXCEPT (category) REPLACE (price * 2 AS price) FROM items");
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->SelectList().size(), 1U);

  const Schema schema("items",
                      {
                          Column(ColumnName("id"), ValueType::kInt64),
                          Column(ColumnName("category"), ValueType::kInt64),
                          Column(ColumnName("price"), ValueType::kInt64),
                          Column(ColumnName("name"), ValueType::kVarChar),
                      });
  std::vector<NamedExpression> expanded;
  std::unordered_set<std::string> resolved_except;
  std::unordered_set<std::string> resolved_replace;
  ExpandStarWithModifiers(stmt->SelectList()[0], "items", schema, &expanded,
                          &resolved_except, &resolved_replace);
  ASSERT_EQ(expanded.size(), 3U);
  EXPECT_EQ(expanded[0].expression->AsColumnValue().GetColumnName().name, "id");
  EXPECT_EQ(expanded[1].name, "price");
  EXPECT_EQ(expanded[2].expression->AsColumnValue().GetColumnName().name,
            "name");
  EXPECT_TRUE(resolved_except.contains("category"));
  EXPECT_TRUE(resolved_replace.contains("price"));
}

TEST_F(SelectRewritesTest, MergeCompatibleUnionBranchesFusesSameTableScan) {
  const std::string sql =
      "SELECT id, name FROM items WHERE category = 10 "
      "UNION ALL "
      "SELECT id, name FROM items WHERE category = 20";
  auto stmt = ParseSelect(sql);
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->UnionAll().size(), 1U);
  EXPECT_TRUE(MergeCompatibleUnionBranches(stmt.get(), *ctx_));
  EXPECT_TRUE(stmt->UnionAll().empty());
  EXPECT_NE(stmt->WhereClause(), nullptr);
  auto result = engine_->Execute(*ctx_, sql);
  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto rows = result.Value().Collect();
  std::ranges::sort(rows, {}, [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1), Value("a")}),
                                    Row({Value(2), Value("b")}),
                                    Row({Value(3), Value("c")})}));
  EXPECT_EQ(result.Value().GetStatus(), Status::kSuccess);
}

TEST_F(SelectRewritesTest,
       MergeCompatibleUnionBranchesRebindsOrdinalAfterStarExpansion) {
  const std::string sql =
      "SELECT * FROM items WHERE category = 10 "
      "UNION ALL "
      "SELECT * FROM items WHERE category = 20 ORDER BY 1 LIMIT 3";
  auto stmt = ParseSelect(sql);
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->OrderBy().size(), 1U);
  ASSERT_NE(stmt->OrderBy()[0].expression, nullptr);
  ASSERT_EQ(stmt->OrderBy()[0].expression->Type(), TypeTag::kConstantValue);

  ASSERT_TRUE(MergeCompatibleUnionBranches(stmt.get(), *ctx_));
  EXPECT_TRUE(stmt->UnionAll().empty());
  // The ordinal must now name a real output column. Binding it to the
  // literal `*` would leave an unresolvable sort key once the select list is
  // expanded into the table's columns.
  ASSERT_EQ(stmt->OrderBy().size(), 1U);
  const Expression& key = stmt->OrderBy()[0].expression;
  ASSERT_NE(key, nullptr);
  EXPECT_EQ(key->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(key->AsColumnValue().GetColumnName().name, "id");

  auto result = engine_->Execute(*ctx_, sql);
  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  auto rows = result.Value().Collect();
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[1][0], Value(2));
  EXPECT_EQ(rows[2][0], Value(3));
}

TEST_F(SelectRewritesTest, FlattenDerivedSourcesInlinesSimpleSubquery) {
  auto stmt = ParseSelect(
      "SELECT sub.id, sub.price FROM "
      "(SELECT id, price FROM items WHERE price >= 100) AS sub "
      "WHERE sub.id <= 2");
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->Sources().size(), 1U);
  ASSERT_NE(stmt->Sources()[0].query, nullptr);

  EXPECT_TRUE(FlattenDerivedSources(stmt.get(), *ctx_));

  EXPECT_FALSE(stmt->Distinct());
  ASSERT_EQ(stmt->Sources().size(), 1U);
  EXPECT_EQ(stmt->Sources()[0].query, nullptr);
  EXPECT_EQ(stmt->Sources()[0].table, "items");
}

TEST_F(SelectRewritesTest, FlattenDerivedSourcesExpandsOuterStar) {
  for (const char* sql : {
           "SELECT * FROM (SELECT id, price * 2 AS p FROM items) AS d "
           "WHERE p >= 400 ORDER BY 1",
           "SELECT d.* FROM (SELECT id, price * 2 AS p FROM items) AS d "
           "WHERE d.p >= 400 ORDER BY id",
           "WITH d AS (SELECT id, price * 2 AS p FROM items) "
           "SELECT * FROM d WHERE p >= 400 ORDER BY id",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);
    (void)InlineSingleUseCtes(stmt.get());

    const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);
    auto res = engine_->Execute(*ctx_, sql);

    EXPECT_TRUE(flattened);
    EXPECT_EQ(stmt->Sources()[0].table, "items");
    ASSERT_EQ(stmt->SelectList().size(), 2U);
    EXPECT_EQ(stmt->SelectList()[0].name, "id");
    EXPECT_EQ(stmt->SelectList()[1].name, "p");
    ASSERT_TRUE(res.HasValue()) << engine_->LastError();
    EXPECT_EQ(res.Value().Collect(),
              (std::vector<Row>{Row({Value(2), Value(400)}),
                                Row({Value(3), Value(600)})}));
  }
}

TEST_F(SelectRewritesTest, FlattenDerivedSourcesExpandsNestedStars) {
  auto stmt = ParseSelect(
      "SELECT * FROM (SELECT * FROM items WHERE price > 100) AS d "
      "WHERE d.id < 3");
  ASSERT_NE(stmt, nullptr);

  EXPECT_TRUE(FlattenDerivedSources(stmt.get(), *ctx_));

  EXPECT_EQ(stmt->Sources()[0].table, "items");
  EXPECT_EQ(stmt->SelectList().size(), 4U);
}

TEST_F(SelectRewritesTest, FlattenDerivedSourcesKeepsUnsupportedOuterStars) {
  // Refusal must leave the statement untouched, including its star items.
  for (const char* sql : {
           "SELECT * FROM (SELECT id, price FROM items) AS d, items AS i",
           "SELECT * EXCEPT (price) FROM (SELECT id, price FROM items) AS d",
           "SELECT AS STRUCT * FROM (SELECT id, price FROM items) AS d",
           "SELECT * FROM (SELECT id, price AS id FROM items) AS d",
           "SELECT * FROM (SELECT id, price + 1 FROM items) AS d",
           "SELECT * FROM (SELECT id, price FROM items LIMIT 1) AS d "
           "WHERE id = 3",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);

    EXPECT_FALSE(FlattenDerivedSources(stmt.get(), *ctx_));

    EXPECT_NE(stmt->Sources()[0].query, nullptr);
    EXPECT_TRUE(select_rewrite_detail::SelectListHasStarOrModifiers(*stmt));
  }
}

TEST_F(SelectRewritesTest,
       FlattenDerivedSourcesAvoidsBareAliasCaptureInClauses) {
  auto order_stmt = ParseSelect(
      "SELECT id, price, price_real FROM "
      "(SELECT id, 5 AS price, price AS price_real FROM items) s "
      "ORDER BY price_real");
  ASSERT_NE(order_stmt, nullptr);

  (void)FlattenDerivedSources(order_stmt.get(), *ctx_);

  ASSERT_EQ(order_stmt->OrderBy().size(), 1U);
  const Expression& ord = order_stmt->OrderBy()[0].expression;
  ASSERT_NE(ord, nullptr);
  ASSERT_EQ(ord->Type(), TypeTag::kColumnValue);
  const ColumnName& ord_col = ord->AsColumnValue().GetColumnName();
  // Must NOT rewrite to bare `price` (which `5 AS price` would capture).
  EXPECT_FALSE(ord_col.schema.empty() && ord_col.name == "price")
      << ord_col.ToString();

  auto gb_stmt = ParseSelect(
      "SELECT price, price_real, COUNT(*) FROM "
      "(SELECT 5 AS price, price AS price_real FROM items) s "
      "GROUP BY price, price_real HAVING price_real > 100");
  ASSERT_NE(gb_stmt, nullptr);

  EXPECT_FALSE(FlattenDerivedSources(gb_stmt.get(), *ctx_));

  auto don_stmt = ParseSelect(
      "SELECT DISTINCT ON (price_real) id, price, price_real FROM "
      "(SELECT id, 5 AS price, price AS price_real FROM items) s "
      "ORDER BY price_real, id");
  ASSERT_NE(don_stmt, nullptr);

  (void)FlattenDerivedSources(don_stmt.get(), *ctx_);

  ASSERT_EQ(don_stmt->DistinctOn().size(), 1U);
  const Expression& don = don_stmt->DistinctOn()[0];
  ASSERT_NE(don, nullptr);
  ASSERT_EQ(don->Type(), TypeTag::kColumnValue);
  const ColumnName& don_col = don->AsColumnValue().GetColumnName();
  EXPECT_FALSE(don_col.schema.empty() && don_col.name == "price")
      << don_col.ToString();

  auto sql_exec = [&](const std::string& sql) {
    StatusOr<Executor> prep = engine_->Prepare(*ctx_, sql);
    EXPECT_TRUE(prep.HasValue()) << sql << "\n" << engine_->LastError();
    std::vector<Row> rows;
    if (!prep.HasValue()) {
      return rows;
    }
    Row row;
    while (prep.Value()->Next(&row, nullptr)) {
      rows.push_back(row);
    }
    return rows;
  };
  const auto gb_rows = sql_exec(
      "SELECT price, price_real, COUNT(*) FROM "
      "(SELECT 5 AS price, price AS price_real FROM items) s "
      "GROUP BY price, price_real HAVING price_real > 0 "
      "ORDER BY price_real");
  EXPECT_GE(gb_rows.size(), 2U);
  for (size_t i = 1; i < gb_rows.size(); ++i) {
    EXPECT_LT(gb_rows[i - 1][1], gb_rows[i][1]);
  }
}

TEST_F(SelectRewritesTest,
       FlattenDerivedSourcesSkipsQueryExpressionOuterReferences) {
  // A kQueryExp is opaque to ExpressionChildren: a `d.col` reference inside
  // the subquery would survive substitution and silently rebind to the base
  // column once the derived alias is dropped. Flattening must refuse.
  auto stmt = ParseSelect(
      "SELECT d.id, (SELECT COUNT(*) FROM items i2 WHERE i2.price = d.price) "
      "FROM (SELECT id, price * 2 AS price FROM items) AS d");
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->Sources().size(), 1U);
  ASSERT_NE(stmt->Sources()[0].query, nullptr);
  EXPECT_FALSE(FlattenDerivedSources(stmt.get(), *ctx_));
  EXPECT_NE(stmt->Sources()[0].query, nullptr);

  // The gate is carrier-wide: WHERE, ORDER BY and join/unnest arguments get
  // the same protection, and an uncorrelated subquery stays conservative.
  for (const char* sql : {
           "SELECT d.id FROM (SELECT id, price FROM items) AS d "
           "WHERE d.id IN (SELECT id FROM items)",
           "SELECT d.id FROM (SELECT id, price FROM items) AS d "
           "ORDER BY (SELECT COUNT(*) FROM items)",
           "SELECT d.id, (SELECT COUNT(*) FROM items) FROM "
           "(SELECT id, price FROM items) AS d",
       }) {
    SCOPED_TRACE(sql);
    auto carrier = ParseSelect(sql);
    ASSERT_NE(carrier, nullptr);
    ASSERT_EQ(carrier->Sources().size(), 1U);
    ASSERT_NE(carrier->Sources()[0].query, nullptr);
    EXPECT_FALSE(FlattenDerivedSources(carrier.get(), *ctx_));
    EXPECT_NE(carrier->Sources()[0].query, nullptr);
  }
}

TEST_F(SelectRewritesTest, ReduceGroupByFunctionalDependenciesDropsNonPkCols) {
  const std::string plan =
      ExplainText("SELECT id, name, SUM(price) FROM items GROUP BY id, name");
  EXPECT_NE(plan.find("rbo:simplify_aggregates"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("HashAggregate"), std::string::npos) << plan;

  // HAVING and qualified ORDER BY on a dropped FD column are also wrapped, and
  // all-NULL FD values stay NULL with the original output column name.
  auto exec = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    if (!r.HasValue()) return std::vector<Row>{};
    auto qr = r.MoveValue();
    auto out = qr.Collect();
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  exec(
      "CREATE TABLE fd_c (id INT64 PRIMARY KEY, name STRING, ci STRING "
      "COLLATE 'und:ci')");
  exec("CREATE TABLE fd_o (cid INT64, amt INT64)");
  exec(
      "INSERT INTO fd_c VALUES (1, 'alice', 'B'), (2, NULL, 'a'), "
      "(3, 'skip', 'c')");
  exec("INSERT INTO fd_o VALUES (1, 10), (1, 5), (2, 7), (3, 9)");
  const std::string joined_fd_plan = ExplainText(
      "SELECT c.id, c.name, SUM(o.amt) AS s "
      "FROM fd_c c JOIN fd_o o ON c.id = o.cid "
      "GROUP BY c.id, c.name");
  EXPECT_NE(joined_fd_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << joined_fd_plan;
  EXPECT_NE(joined_fd_plan.find("ANY_VALUE"), std::string::npos)
      << joined_fd_plan;

  const auto rows = exec(
      "SELECT c.id, c.name, SUM(o.amt) AS s "
      "FROM fd_c c JOIN fd_o o ON c.id = o.cid "
      "GROUP BY c.id, c.name "
      "HAVING c.name IS NULL OR c.name != 'skip' "
      "ORDER BY c.id");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(rows[0][1].AsStringView(), "alice");
  EXPECT_EQ(rows[0][2], Value(int64_t{15}));
  EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  EXPECT_TRUE(rows[1][1].IsNull());
  EXPECT_EQ(rows[1][2], Value(int64_t{7}));
  ASSERT_EQ(engine_->ResultColumnNames().size(), 3U);
  EXPECT_EQ(engine_->ResultColumnNames()[1], "name");

  // Collation on a dropped FD column stays intact in ORDER BY.
  const auto ci_rows = exec(
      "SELECT c.id, c.ci, COUNT(*) FROM fd_c c "
      "GROUP BY c.id, c.ci ORDER BY c.ci");
  ASSERT_EQ(ci_rows.size(), 3U);
  EXPECT_EQ(ci_rows[0][0], Value(int64_t{2}));
  EXPECT_EQ(ci_rows[1][0], Value(int64_t{1}));
  EXPECT_EQ(ci_rows[2][0], Value(int64_t{3}));

  // ANY_VALUE over a NOT NULL / PRIMARY KEY column must strip NOT NULL and
  // constraints so COUNT(x) over an empty global aggregate is not rewritten to
  // COUNT(*) (returning 1 instead of 0).
  exec("CREATE TABLE fd_empty_pk (id INT64 PRIMARY KEY, v INT64 NOT NULL)");
  const auto cnt_plain = exec(
      "SELECT COUNT(x) FROM (SELECT ANY_VALUE(id) AS x FROM fd_empty_pk) d");
  ASSERT_EQ(cnt_plain.size(), 1U);
  EXPECT_EQ(cnt_plain[0][0], Value(int64_t{0}));
  const auto cnt_having = exec(
      "SELECT COUNT(x) FROM "
      "(SELECT ANY_VALUE(id) AS x FROM fd_empty_pk HAVING TRUE) d");
  ASSERT_EQ(cnt_having.size(), 1U);
  EXPECT_EQ(cnt_having[0][0], Value(int64_t{0}));
  const auto cnt_filt = exec(
      "SELECT COUNT(x) FROM "
      "(SELECT ANY_VALUE(v) AS x FROM fd_empty_pk) d");
  ASSERT_EQ(cnt_filt.size(), 1U);
  EXPECT_EQ(cnt_filt[0][0], Value(int64_t{0}));

  // A CTE shadowing a catalog table with a PRIMARY KEY must not inherit its FD.
  const auto shadow_rows = exec(
      "WITH fd_c AS ("
      "  SELECT 1 AS id, 'a' AS name UNION ALL SELECT 1, 'b'"
      ") SELECT id, name FROM fd_c GROUP BY id, name ORDER BY name");
  ASSERT_EQ(shadow_rows.size(), 2U);
  EXPECT_EQ(shadow_rows[0][1].AsStringView(), "a");
  EXPECT_EQ(shadow_rows[1][1].AsStringView(), "b");
}

TEST_F(SelectRewritesTest, RecursiveCteLiftableChecksSingleUseAndNoSiblingRef) {
  auto liftable = ParseSelect(
      "WITH RECURSIVE r AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5"
      ") SELECT n FROM r");
  ASSERT_NE(liftable, nullptr);
  EXPECT_TRUE(RecursiveCteLiftable(*liftable, "r"));

  auto multi_ref = ParseSelect(
      "WITH RECURSIVE r AS ("
      "  SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 5"
      ") SELECT a.n FROM r a JOIN r b ON a.n = b.n");
  ASSERT_NE(multi_ref, nullptr);
  EXPECT_FALSE(RecursiveCteLiftable(*multi_ref, "r"));
}

TEST_F(SelectRewritesTest, StripIdempotentDistinctEliminatesMinMaxOnly) {
  const std::string plan = ExplainText(
      "SELECT category, MIN(DISTINCT price), MAX(DISTINCT price), "
      "SUM(DISTINCT price) FROM items GROUP BY category");
  EXPECT_NE(plan.find("rbo:simplify_aggregates"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("MIN(DISTINCT"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("MAX(DISTINCT"), std::string::npos) << plan;
  EXPECT_NE(plan.find("SUM(DISTINCT"), std::string::npos) << plan;
}

TEST_F(SelectRewritesTest,
       PushHavingExtremumBoundsPushesIntAndPreservesDoubleNaN) {
  const std::string int_plan = ExplainText(
      "SELECT category, MAX(price) AS mp FROM items "
      "GROUP BY category HAVING mp > 150");
  EXPECT_NE(int_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << int_plan;
  EXPECT_NE(int_plan.find("price > 150"), std::string::npos) << int_plan;

  // End-to-end GoogleSQL DOUBLE NaN poisoning guard: group 1 has {20.0, NaN},
  // so MAX(val) = NaN, and `NaN > 10.0` is FALSE! Pushing `val > 10.0` into
  // WHERE would drop NaN and wrongly return 20.0.
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE dbl_nan (grp INT64, val DOUBLE);")
          .HasValue());
  auto ins = engine_->Execute(*ctx_,
                              "INSERT INTO dbl_nan VALUES (1, 20.0), "
                              "(1, CAST('NaN' AS DOUBLE)), (2, 30.0);");
  ASSERT_TRUE(ins.HasValue());
  ins.Value().Drain();
  ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);

  const std::string dbl_plan = ExplainText(
      "SELECT grp, MAX(val) FROM dbl_nan GROUP BY grp HAVING MAX(val) > 10.0");
  EXPECT_EQ(dbl_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << dbl_plan;

  auto res = engine_->Execute(
      *ctx_,
      "SELECT grp, MAX(val) FROM dbl_nan GROUP BY grp HAVING MAX(val) > 10.0");
  ASSERT_TRUE(res.HasValue());
  std::vector<Row> rows;
  Row row;
  while (res.Value().Next(&row)) {
    rows.push_back(row);
    row = Row();
  }
  ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{2}));
}

TEST_F(SelectRewritesTest,
       EliminateUnusedOuterJoinDropsNonUniqueLeftJoinUnderMaxAndDistinct) {
  // `tags` has NO primary key or unique constraint (M:N LEFT JOIN).
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE tags (item_id INT64, tag STRING);")
          .HasValue());
  auto ins = engine_->Execute(
      *ctx_, "INSERT INTO tags VALUES (1, 'x'), (1, 'y'), (1, 'z'), (2, 'w');");
  ASSERT_TRUE(ins.HasValue());
  ins.Value().Drain();
  ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);

  const std::string max_plan = ExplainText(
      "SELECT i.category, MAX(i.price), COUNT(DISTINCT i.id) "
      "FROM items i LEFT JOIN tags t ON i.id = t.item_id GROUP BY i.category");
  EXPECT_EQ(max_plan.find("tags"), std::string::npos) << max_plan;
  EXPECT_EQ(max_plan.find("Join"), std::string::npos) << max_plan;

  // Must NOT drop when SUM (multiplicity-sensitive) is present!
  const std::string sum_plan = ExplainText(
      "SELECT i.category, SUM(i.price) "
      "FROM items i LEFT JOIN tags t ON i.id = t.item_id GROUP BY i.category");
  EXPECT_NE(sum_plan.find("tags"), std::string::npos) << sum_plan;

  // End-to-end SQL check on `SELECT * ... LEFT JOIN ... WHERE t.item_id IS
  // NULL` with nullable t.item_id AND left residual (`i.price >= 200`):
  auto anti_res = engine_->Execute(
      *ctx_,
      "SELECT i.id, t.tag FROM items i LEFT JOIN tags t ON i.id = t.item_id "
      "WHERE t.item_id IS NULL AND i.price >= 200");
  ASSERT_TRUE(anti_res.HasValue());
  std::vector<Row> rows;
  Row r;
  while (anti_res.Value().Next(&r)) {
    rows.push_back(r);
    r = Row();
  }
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{3}));
  EXPECT_TRUE(rows[0][1].IsNull());
}

TEST_F(SelectRewritesTest, TpcdsDisjointUnionGroupByBypassAndPlanCacheSafety) {
  ASSERT_TRUE(engine_->Execute(*ctx_, "CREATE TABLE ch_s (k INT64, v INT64);")
                  .HasValue());
  ASSERT_TRUE(engine_->Execute(*ctx_, "CREATE TABLE ch_w (k INT64, v INT64);")
                  .HasValue());
  auto ins1 = engine_->Execute(
      *ctx_, "INSERT INTO ch_s VALUES (1, 10), (1, 20), (2, 5);");
  ASSERT_TRUE(ins1.HasValue());
  ins1.Value().Drain();
  ASSERT_EQ(ins1.Value().GetStatus(), Status::kSuccess);
  auto ins2 = engine_->Execute(
      *ctx_, "INSERT INTO ch_w VALUES (1, 100), (2, 200), (2, 300);");
  ASSERT_TRUE(ins2.HasValue());
  ins2.Value().Drain();
  ASSERT_EQ(ins2.Value().GetStatus(), Status::kSuccess);

  const std::string disjoint_sql =
      "SELECT ch, k, COUNT(*), SUM(v) FROM ("
      "  SELECT 'store' AS ch, k, v FROM ch_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, k, v FROM ch_w"
      ") foo GROUP BY ch, k ORDER BY ch, k LIMIT 3";

  const std::string disjoint_plan = ExplainText(disjoint_sql);
  EXPECT_NE(disjoint_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << disjoint_plan;
  EXPECT_NE(disjoint_plan.find("rbo:push_limit_topn_through_union_all"),
            std::string::npos)
      << disjoint_plan;

  auto run_rows = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };
  const auto opt_disjoint = run_rows(disjoint_sql);
  EXPECT_EQ(opt_disjoint,
            (std::vector<Row>{Row({Value("store"), Value(int64_t{1}),
                                   Value(int64_t{2}), Value(int64_t{30})}),
                              Row({Value("store"), Value(int64_t{2}),
                                   Value(int64_t{1}), Value(int64_t{5})}),
                              Row({Value("web"), Value(int64_t{1}),
                                   Value(int64_t{1}), Value(int64_t{100})})}));

  // Plan-cache safety (`CompiledPlan` literal specialization): running the SAME
  // SQL template next with IDENTICAL tags `'same'` / `'same'` MUST NOT replay
  // the bypassed union plan and must merge `(same, 1)` across branches!
  const std::string colliding_sql =
      "SELECT ch, k, COUNT(*), SUM(v) FROM ("
      "  SELECT 'same' AS ch, k, v FROM ch_s "
      "  UNION ALL "
      "  SELECT 'same' AS ch, k, v FROM ch_w"
      ") foo GROUP BY ch, k ORDER BY ch, k LIMIT 3";
  const auto opt_colliding = run_rows(colliding_sql);
  ASSERT_EQ(opt_colliding.size(), 2U);
  EXPECT_EQ(opt_colliding[0][2], Value(int64_t{3}));
  EXPECT_EQ(opt_colliding[0][3], Value(int64_t{130}));
}

TEST_F(SelectRewritesTest, BypassDisjointUnionGroupByStripsNonIntConstOrderBy) {
  ASSERT_TRUE(engine_->Execute(*ctx_, "CREATE TABLE ch_s (k INT64, v INT64);")
                  .HasValue());
  ASSERT_TRUE(engine_->Execute(*ctx_, "CREATE TABLE ch_w (k INT64, v INT64);")
                  .HasValue());
  auto ins1 = engine_->Execute(
      *ctx_, "INSERT INTO ch_s VALUES (1, 10), (1, 20), (2, 5);");
  ASSERT_TRUE(ins1.HasValue());
  ins1.Value().Drain();
  ASSERT_EQ(ins1.Value().GetStatus(), Status::kSuccess);
  auto ins2 = engine_->Execute(
      *ctx_, "INSERT INTO ch_w VALUES (1, 100), (2, 200), (2, 300);");
  ASSERT_TRUE(ins2.HasValue());
  ins2.Value().Drain();
  ASSERT_EQ(ins2.Value().GetStatus(), Status::kSuccess);

  const std::string mixed_sql =
      "SELECT ch, col_name, k, COUNT(*), SUM(v) FROM ("
      "  SELECT 'store' AS ch, 'ss_store_sk' AS col_name, k, v FROM ch_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, 'ws_ship_customer_sk' AS col_name, k, v FROM ch_w"
      ") foo GROUP BY ch, col_name, k ORDER BY ch, col_name, 3, k LIMIT 4";
  const std::string mixed_plan = ExplainText(mixed_sql);
  EXPECT_NE(mixed_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << mixed_plan;
  EXPECT_NE(mixed_plan.find("rbo:push_limit_topn_through_union_all"),
            std::string::npos)
      << mixed_plan;

  const std::string all_const_sql =
      "SELECT ch, col_name, k, COUNT(*) FROM ("
      "  SELECT 'store' AS ch, 'ss_store_sk' AS col_name, k FROM ch_s "
      "  UNION ALL "
      "  SELECT 'web' AS ch, 'ws_ship_customer_sk' AS col_name, k FROM ch_w"
      ") foo GROUP BY ch, col_name, k ORDER BY ch, col_name LIMIT 4";
  const std::string all_const_plan = ExplainText(all_const_sql);
  EXPECT_NE(all_const_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << all_const_plan;

  auto run_rows = [&](bool /*fallback*/, const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  EXPECT_EQ(run_rows(false, mixed_sql), run_rows(true, mixed_sql));
}

TEST_F(SelectRewritesTest, TpcdsSelfJoinWindowAndNullKeyGuard) {
  // Include NULL store_sk rows (`self_join_agg_window_null_key_bug`): SQL
  // `sb.store_sk = sc.store_sk` must drop NULL keys, whereas naive window
  // partitioning groups NULLs together!
  ASSERT_TRUE(
      engine_
          ->Execute(
              *ctx_,
              "CREATE TABLE sr_null (cust INT64, store_sk INT64, amt DOUBLE);")
          .HasValue());
  auto ins = engine_->Execute(*ctx_,
                              "INSERT INTO sr_null VALUES "
                              "(1, 10, 100.0), (2, 10, 20.0), "
                              "(3, NULL, 500.0), (4, NULL, 10.0);");
  ASSERT_TRUE(ins.HasValue());
  ins.Value().Drain();
  ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);

  auto run_rows = [&](bool /*fallback*/, const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  // Q65 sibling derived aggregate shape:
  const std::string q65_shape =
      "SELECT sc.cust, sc.rev FROM "
      "(SELECT store_sk, AVG(rev) AS ave FROM "
      "  (SELECT store_sk, cust, SUM(amt) AS rev FROM sr_null GROUP BY "
      "store_sk, cust) sa "
      " GROUP BY store_sk) sb, "
      "(SELECT store_sk, cust, SUM(amt) AS rev FROM sr_null GROUP BY store_sk, "
      "cust) sc "
      "WHERE sb.store_sk = sc.store_sk AND sc.rev <= 0.5 * sb.ave "
      "ORDER BY sc.cust";
  EXPECT_EQ(run_rows(false, q65_shape), run_rows(true, q65_shape));
  ASSERT_EQ(run_rows(false, q65_shape).size(), 1U);
  EXPECT_EQ(run_rows(false, q65_shape)[0][0], Value(int64_t{2}));

  // Q1 / Q30 / Q81 correlated CTE scalar AVG*1.2 shape:
  const std::string q1_shape =
      "WITH ctr AS ("
      "  SELECT cust, store_sk, SUM(amt) AS total_ret "
      "  FROM sr_null GROUP BY cust, store_sk"
      ") "
      "SELECT ctr1.cust FROM ctr ctr1 "
      "WHERE ctr1.total_ret > ("
      "  SELECT AVG(ctr2.total_ret) * 1.2 FROM ctr ctr2 "
      "  WHERE ctr1.store_sk = ctr2.store_sk"
      ") ORDER BY ctr1.cust";
  EXPECT_EQ(run_rows(false, q1_shape), run_rows(true, q1_shape));
  ASSERT_EQ(run_rows(false, q1_shape).size(), 1U);
  EXPECT_EQ(run_rows(false, q1_shape)[0][0], Value(int64_t{1}));
}

TEST_F(SelectRewritesTest, TpcdsUnionCtePivotZeroPaddedAndFullOuterIndicators) {
  for (const char* ddl : {
           "CREATE TABLE cust_pk (cid STRING PRIMARY KEY, cname STRING);",
           "CREATE TABLE s_fact (cid STRING, yr INT64, amt INT64);",
           "CREATE TABLE w_fact (cid STRING, yr INT64, amt INT64);",
       }) {
    ASSERT_TRUE(engine_->Execute(*ctx_, ddl).HasValue())
        << engine_->LastError();
  }
  for (const char* dml : {
           "INSERT INTO cust_pk VALUES ('c1', 'Alice'), ('c2', 'Bob'), ('c3', "
           "'Cara');",
           // c1 has both 1999 & 2000; c2 has ONLY 1999 (missing-year trap!);
           // NULL cid row tests `self_join_pivot_null_key_bug`!
           "INSERT INTO s_fact VALUES ('c1', 1999, 100), ('c1', 2000, 120), "
           "('c2', 1999, 50), (NULL, 1999, 10), (NULL, 2000, 20);",
           "INSERT INTO w_fact VALUES ('c1', 1999, 100), ('c1', 2000, 200), "
           "('c2', 1999, 50), ('c2', 2000, 0), (NULL, 1999, 10), (NULL, 2000, "
           "30);",
       }) {
    auto r = engine_->Execute(*ctx_, dml);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }

  auto run_rows = [&](bool /*fallback*/, const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  // 1) Q4 / Q11 / Q74 union CTE specialization + conditional pivot (including
  //    `1999 + 1` arithmetic constant and missing-year customer `'c2'`!):
  const std::string q74_shape =
      "WITH yt AS ("
      "  SELECT c.cid, c.cname, s.yr, SUM(s.amt) AS total, 's' AS stype "
      "  FROM cust_pk c, s_fact s WHERE c.cid = s.cid GROUP BY c.cid, c.cname, "
      "s.yr "
      "  UNION ALL "
      "  SELECT c.cid, c.cname, w.yr, SUM(w.amt) AS total, 'w' AS stype "
      "  FROM cust_pk c, w_fact w WHERE c.cid = w.cid GROUP BY c.cid, c.cname, "
      "w.yr"
      ") "
      "SELECT s2.cid, s2.cname "
      "FROM yt s1, yt s2, yt w1, yt w2 "
      "WHERE s2.cid = s1.cid AND s1.cid = w2.cid AND s1.cid = w1.cid "
      "  AND s1.stype = 's' AND s2.stype = 's' AND w1.stype = 'w' AND w2.stype "
      "= 'w' "
      "  AND s1.yr = 1999 AND s2.yr = 1999 + 1 AND w1.yr = 1999 AND w2.yr = "
      "1999 + 1 "
      "  AND s1.total > 0 AND w1.total > 0 "
      "  AND w2.total * s1.total >= s2.total * w1.total "
      "ORDER BY s2.cid";
  EXPECT_EQ(run_rows(false, q74_shape), run_rows(true, q74_shape));
  ASSERT_EQ(run_rows(false, q74_shape).size(), 1U);
  EXPECT_EQ(run_rows(false, q74_shape)[0][0], Value("c1"));

  // 2) Q97 FULL OUTER JOIN indicator sums with partial-NULL composite keys AND
  //    both-empty NULL result (`full_outer_indicator_partial_null_key_bug` &
  //    `full_outer_indicator_empty_null_bug`):
  for (const char* sql : {
           "CREATE TABLE foj_a (c INT64, i INT64);",
           "CREATE TABLE foj_b (c INT64, i INT64);",
           "INSERT INTO foj_a VALUES (1, 10), (1, 10), (2, NULL), (NULL, 30);",
           "INSERT INTO foj_b VALUES (1, 10), (2, NULL), (3, 40);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  const std::string q97_nonempty =
      "WITH ssci AS (SELECT c, i FROM foj_a GROUP BY c, i), "
      "     csci AS (SELECT c, i FROM foj_b GROUP BY c, i) "
      "SELECT "
      "  SUM(CASE WHEN ssci.c IS NOT NULL AND csci.c IS NULL THEN 1 ELSE 0 "
      "END), "
      "  SUM(CASE WHEN ssci.c IS NULL AND csci.c IS NOT NULL THEN 1 ELSE 0 "
      "END), "
      "  SUM(CASE WHEN ssci.c IS NOT NULL AND csci.c IS NOT NULL THEN 1 ELSE 0 "
      "END) "
      "FROM ssci FULL OUTER JOIN csci ON ssci.c = csci.c AND ssci.i = csci.i";
  EXPECT_EQ(run_rows(false, q97_nonempty), run_rows(true, q97_nonempty));

  const std::string q97_empty =
      "WITH ssci AS (SELECT c, i FROM foj_a WHERE c > 999 GROUP BY c, i), "
      "     csci AS (SELECT c, i FROM foj_b WHERE c > 999 GROUP BY c, i) "
      "SELECT "
      "  SUM(CASE WHEN ssci.c IS NOT NULL AND csci.c IS NULL THEN 1 ELSE 0 "
      "END), "
      "  SUM(CASE WHEN ssci.c IS NULL AND csci.c IS NOT NULL THEN 1 ELSE 0 "
      "END), "
      "  SUM(CASE WHEN ssci.c IS NOT NULL AND csci.c IS NOT NULL THEN 1 ELSE 0 "
      "END) "
      "FROM ssci FULL OUTER JOIN csci ON ssci.c = csci.c AND ssci.i = csci.i";
  EXPECT_EQ(run_rows(false, q97_empty), run_rows(true, q97_empty));
  ASSERT_EQ(run_rows(false, q97_empty).size(), 1U);
  EXPECT_TRUE(run_rows(false, q97_empty)[0][0].IsNull());

  // 3) Q5 zero-padded union + NULL sum preservation
  // (`zero_padded_union_naive_coalesce_bug`):
  for (const char* sql : {
           "CREATE TABLE zp_dim (sk INT64, name STRING);",
           "CREATE TABLE zp_sales (sk INT64, price INT64);",
           "CREATE TABLE zp_ret (sk INT64, loss INT64);",
           "INSERT INTO zp_dim VALUES (1, 's1'), (2, 's2');",
           "INSERT INTO zp_sales VALUES (1, NULL), (2, 50);",
           "INSERT INTO zp_ret VALUES (2, 15);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  const std::string q5_shape =
      "SELECT d.name, SUM(u.price), SUM(u.loss) "
      "FROM (SELECT sk, price, 0 AS loss FROM zp_sales "
      "      UNION ALL "
      "      SELECT sk, 0 AS price, loss FROM zp_ret) u, zp_dim d "
      "WHERE u.sk = d.sk GROUP BY d.name ORDER BY d.name";
  EXPECT_EQ(run_rows(false, q5_shape), run_rows(true, q5_shape));
  ASSERT_EQ(run_rows(false, q5_shape).size(), 2U);
  // Store 's1' has ONLY `(1, NULL, 0)` from zp_sales and NO rows in zp_ret ->
  // SUM(price) MUST stay NULL (not 0!), while SUM(loss) = 0!
  EXPECT_TRUE(run_rows(false, q5_shape)[0][1].IsNull());
  EXPECT_EQ(run_rows(false, q5_shape)[0][2], Value(int64_t{0}));

  // 4) Q78 intervening inner join pulled before LEFT JOIN:
  const std::string q78_shape =
      "SELECT d.name, SUM(s.price) "
      "FROM zp_sales s LEFT JOIN zp_ret r ON s.sk = r.sk "
      "JOIN zp_dim d ON s.sk = d.sk "
      "WHERE r.sk IS NULL GROUP BY d.name";
  EXPECT_EQ(run_rows(false, q78_shape), run_rows(true, q78_shape));
}

TEST_F(SelectRewritesTest,
       ClickBenchPruneRedundantGroupByKeysAndEmptyTableSafety) {
  const std::string q35_plan = ExplainText(
      "SELECT 1, name, COUNT(*) AS c FROM items GROUP BY 1, name, name "
      "ORDER BY c DESC LIMIT 10");
  EXPECT_NE(q35_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << q35_plan;

  // All-constant GROUP BY (`GROUP BY 1`) must NOT be reduced to keyless
  // `GROUP BY`, or an empty table would emit 1 row instead of 0 rows!
  auto r = engine_->Execute(*ctx_, "CREATE TABLE cb_empty (x STRING);");
  ASSERT_TRUE(r.HasValue()) << engine_->LastError();
  r.Value().Drain();
  ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  auto res =
      engine_->Execute(*ctx_, "SELECT 1, COUNT(*) FROM cb_empty GROUP BY 1");
  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  EXPECT_EQ(res.Value().Collect().size(), 0U);
}

TEST_F(SelectRewritesTest, TpchSf10DiscoveryRulesAndAllSemanticTraps) {
  for (const char* sql : {
           "CREATE TABLE tpch_n (n_key INT64 PRIMARY KEY, n_name STRING);",
           "CREATE TABLE tpch_c (c_key INT64 PRIMARY KEY, c_nkey INT64, "
           "c_name STRING, c_addr STRING, c_comment STRING);",
           "CREATE TABLE tpch_c_nullable (c_key INT64, c_name STRING);",
           "CREATE TABLE tpch_o (o_key INT64 PRIMARY KEY, o_ckey INT64, "
           "o_total FLOAT64, o_comment STRING);",
           "CREATE TABLE tpch_p (p_key INT64 PRIMARY KEY, p_brand STRING, "
           "p_size INT64, p_name STRING);",
           "CREATE TABLE tpch_s (s_key INT64 PRIMARY KEY, s_nkey INT64, "
           "s_name STRING);",
           "CREATE TABLE tpch_ps (ps_pkey INT64, ps_skey INT64, "
           "ps_avail INT64, ps_cost FLOAT64);",
           "CREATE TABLE tpch_l (l_okey INT64, l_pkey INT64, l_skey INT64, "
           "l_qty FLOAT64, l_price FLOAT64, l_disc FLOAT64, "
           "l_flag STRING, l_mode STRING);",
           "INSERT INTO tpch_n VALUES (1, 'PERU'), (2, 'JAPAN');",
           // Note: customer 3 references non-existent nation 999 (Trap 5 FK
           // test)
           "INSERT INTO tpch_c VALUES "
           "(10, 1, 'Cust10', 'Addr10', 'Com10'), "
           "(20, 2, 'Cust20', 'Addr20', 'Com20'), "
           "(30, 1, 'Cust30', 'Addr30', 'Com30'), "
           "(40, 999, 'OrphanNationCust', 'Addr40', 'Com40');",
           // Trap 2a table: duplicate NULLs + duplicate non-null keys
           "INSERT INTO tpch_c_nullable VALUES "
           "(NULL, 'n1'), (NULL, 'n2'), (10, 'd1'), (10, 'd2'), (30, 'u1');",
           // Note: order 900 has orphan o_ckey=999 (not in tpch_c) with huge
           // revenue, and order 400 belongs to Cust40 (orphan nation 999)!
           "INSERT INTO tpch_o VALUES "
           "(100, 10, 500.0, 'normal order'), "
           "(101, 10, 300.0, 'unusual special packages here'), "
           "(200, 20, 400.0, 'fast delivery'), "
           "(400, 40, 8000.0, 'orphan nation order'), "
           "(900, 999, 9000.0, 'orphan customer order'), "
           "(901, NULL, 100.0, 'null custkey order');",
           "INSERT INTO tpch_p VALUES "
           "(1, 'Brand#53', 3, 'tan_alpha'), "
           "(2, 'Brand#41', 8, 'tan_beta'), "
           "(3, 'Brand#99', 20, 'other_gamma');",
           "INSERT INTO tpch_s VALUES "
           "(1, 1, 'Supp1'), (2, 1, 'Supp2'), (3, 2, 'Supp3');",
           "INSERT INTO tpch_ps VALUES "
           "(1, 1, 50, 10.0), (2, 2, 10, 20.0), (1, 2, 5, 15.0);",
           "INSERT INTO tpch_l VALUES "
           "(100, 1, 1, 8.0, 100.0, 0.10, 'R', 'AIR'), "
           "(100, 1, 1, 250.0, 200.0, 0.05, 'N', 'AIR'), "
           "(200, 2, 2, 18.0, 150.0, 0.00, 'R', 'AIR REG'), "
           "(400, 1, 1, 50.0, 5000.0, 0.00, 'R', 'AIR'), "
           "(900, 1, 1, 60.0, 9000.0, 0.00, 'R', 'AIR');",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }

  auto run_rows = [&](bool /*fallback*/, const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue())
        << "SQL: " << sql << "\nErr: " << engine_->LastError();
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  const std::string q19_numeric_sql =
      "SELECT SUM(l_price * (1.0 - l_disc)) FROM tpch_l, tpch_p "
      "WHERE p_key = l_pkey AND ("
      "  (p_key = l_pkey AND l_qty >= 5.0 AND l_qty <= 15.0 "
      "   AND p_size >= 1 AND p_size <= 5) "
      "  OR "
      "  (p_key = l_pkey AND l_qty >= 15.0 AND l_qty <= 25.0 "
      "   AND p_size >= 1 AND p_size <= 10)"
      ")";
  EXPECT_EQ(run_rows(false, q19_numeric_sql), run_rows(true, q19_numeric_sql));

  const std::string q19_sql =
      "SELECT SUM(l_price * (1.0 - l_disc)) FROM tpch_l, tpch_p "
      "WHERE p_key = l_pkey AND ("
      "  (p_key = l_pkey AND p_brand = 'Brand#53' AND l_qty >= 5 AND l_qty <= "
      "5 + 10 "
      "   AND p_size BETWEEN 1 AND 5 AND l_mode IN ('AIR', 'AIR REG')) "
      "  OR "
      "  (p_key = l_pkey AND p_brand = 'Brand#41' AND l_qty >= 15 AND l_qty <= "
      "15 + 10 "
      "   AND p_size BETWEEN 1 AND 10 AND l_mode IN ('AIR', 'AIR REG'))"
      ")";
  EXPECT_EQ(run_rows(false, q19_sql), run_rows(true, q19_sql));

  // Trap 1 (`envelope_missing_branch_pred_drops_rows_bug`): Branch 2 has NO
  // `tpch_p` predicate, so synthesizing a `tpch_p` envelope from Branch 1 alone
  // would drop `Brand#99` rows matching Branch 2!
  const std::string trap1_sql =
      "SELECT COUNT(*) FROM tpch_l, tpch_p "
      "WHERE p_key = l_pkey AND ("
      "  (p_brand = 'Brand#53' AND l_qty = 8.0) "
      "  OR "
      "  (l_qty >= 18.0)"
      ")";
  EXPECT_EQ(run_rows(false, trap1_sql), run_rows(true, trap1_sql));

  const std::string q13_sql =
      "SELECT c_count, COUNT(*) AS custdist FROM ("
      "  SELECT c_key, COUNT(o_key) AS c_count FROM tpch_c "
      "  LEFT OUTER JOIN tpch_o ON c_key = o_ckey "
      "    AND o_comment NOT LIKE '%unusual%packages%' "
      "  GROUP BY c_key"
      ") c_orders GROUP BY c_count ORDER BY custdist DESC, c_count DESC";
  EXPECT_EQ(run_rows(false, q13_sql), run_rows(true, q13_sql));

  const std::string trap2a_sql =
      "SELECT c_key, COUNT(o_key) AS c_count FROM tpch_c_nullable "
      "LEFT OUTER JOIN tpch_o ON c_key = o_ckey "
      "  AND o_comment NOT LIKE '%unusual%packages%' "
      "GROUP BY c_key ORDER BY c_key";
  EXPECT_EQ(run_rows(false, trap2a_sql), run_rows(true, trap2a_sql));

  const std::string trap2b_star_sql =
      "SELECT c_key, COUNT(*) AS c_count FROM tpch_c "
      "LEFT OUTER JOIN tpch_o ON c_key = o_ckey GROUP BY c_key ORDER BY c_key";
  const std::string trap2b_coal_sql =
      "SELECT c_key, COUNT(COALESCE(o_key, 0)) AS c_count FROM tpch_c "
      "LEFT OUTER JOIN tpch_o ON c_key = o_ckey GROUP BY c_key ORDER BY c_key";
  EXPECT_EQ(run_rows(false, trap2b_star_sql), run_rows(true, trap2b_star_sql));
  EXPECT_EQ(run_rows(false, trap2b_coal_sql), run_rows(true, trap2b_coal_sql));

  const std::string q18_sql =
      "SELECT c_name, c_key, o_key, o_total, SUM(l_qty) "
      "FROM tpch_c, tpch_o, tpch_l "
      "WHERE o_key IN (SELECT l_okey FROM tpch_l GROUP BY l_okey "
      "                HAVING SUM(l_qty) > 200.0) "
      "  AND c_key = o_ckey AND o_key = l_okey "
      "GROUP BY c_name, c_key, o_key, o_total ORDER BY o_total DESC LIMIT 10";
  EXPECT_EQ(run_rows(false, q18_sql), run_rows(true, q18_sql));

  const std::string trap3_sql =
      "SELECT c_name, o_key, SUM(l_qty) "
      "FROM tpch_c, tpch_o, tpch_l "
      "WHERE o_key IN (SELECT l_okey FROM tpch_l GROUP BY l_okey "
      "                HAVING SUM(l_qty) > 200.0) "
      "  AND c_key = o_ckey AND o_key = l_okey AND l_flag = 'R' "
      "GROUP BY c_name, o_key ORDER BY o_key";
  EXPECT_EQ(run_rows(false, trap3_sql), run_rows(true, trap3_sql));
  ASSERT_EQ(run_rows(false, trap3_sql).size(), 1U);
  EXPECT_DOUBLE_EQ(run_rows(false, trap3_sql)[0][2].value.double_value, 8.0);

  {
    auto ins = engine_->Execute(
        *ctx_,
        "INSERT INTO tpch_l VALUES (200, 2, 2, 1.0, 130.0, 0.0, 'R', 'AIR');");
    ASSERT_TRUE(ins.HasValue());
    ins.Value().Drain();
    ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);
  }
  const std::string q15_ties_sql =
      "WITH revenue AS ("
      "  SELECT l_skey AS supplier_no, SUM(l_price * (1.0 - l_disc)) AS "
      "total_rev "
      "  FROM tpch_l WHERE l_okey <= 200 GROUP BY l_skey"
      ") "
      "SELECT s_key, s_name, total_rev FROM tpch_s, revenue "
      "WHERE s_key = supplier_no "
      "  AND total_rev = (SELECT MAX(total_rev) FROM revenue) "
      "ORDER BY s_key";
  EXPECT_EQ(run_rows(false, q15_ties_sql), run_rows(true, q15_ties_sql));
  EXPECT_EQ(run_rows(false, q15_ties_sql).size(), 2U);

  const std::string trap4a_all_null_sql =
      "WITH revenue AS ("
      "  SELECT s_key AS supplier_no, CAST(NULL AS FLOAT64) AS total_rev "
      "  FROM tpch_s"
      ") "
      "SELECT s_key FROM tpch_s, revenue "
      "WHERE s_key = supplier_no "
      "  AND total_rev = (SELECT MAX(total_rev) FROM revenue)";
  EXPECT_EQ(run_rows(false, trap4a_all_null_sql),
            run_rows(true, trap4a_all_null_sql));
  EXPECT_TRUE(run_rows(false, trap4a_all_null_sql).empty());

  const std::string trap4a_nan_sql =
      "WITH revenue AS ("
      "  SELECT s_key AS supplier_no, "
      "         CASE WHEN s_key = 1 THEN CAST('NaN' AS FLOAT64) ELSE 100.0 END "
      "           AS total_rev "
      "  FROM tpch_s"
      ") "
      "SELECT s_key FROM tpch_s, revenue "
      "WHERE s_key = supplier_no "
      "  AND total_rev = (SELECT MAX(total_rev) FROM revenue)";
  EXPECT_EQ(run_rows(false, trap4a_nan_sql), run_rows(true, trap4a_nan_sql));
  EXPECT_TRUE(run_rows(false, trap4a_nan_sql).empty());

  const std::string q10_trap5_sql =
      "SELECT c_key, c_name, SUM(l_price * (1.0 - l_disc)) AS revenue, "
      "       n_name, c_addr, c_comment "
      "FROM tpch_c, tpch_o, tpch_l, tpch_n "
      "WHERE c_key = o_ckey AND l_okey = o_key AND l_flag = 'R' "
      "  AND c_nkey = n_key "
      "GROUP BY c_key, c_name, n_name, c_addr, c_comment "
      "ORDER BY revenue DESC LIMIT 2";
  EXPECT_EQ(run_rows(false, q10_trap5_sql), run_rows(true, q10_trap5_sql));
  ASSERT_EQ(run_rows(false, q10_trap5_sql).size(), 2U);
  EXPECT_EQ(run_rows(false, q10_trap5_sql)[0][0], Value(int64_t{20}));
  EXPECT_EQ(run_rows(false, q10_trap5_sql)[1][0], Value(int64_t{10}));

  // TPCH-5b: Transitive equijoin closure synthesis (Stage 1b
  // tree_equivalence_propagate)
  const std::string q9_sql =
      "SELECT n_name, SUM(l_price - ps_cost * l_qty) "
      "FROM tpch_p, tpch_s, tpch_l, tpch_ps, tpch_n "
      "WHERE s_key = l_skey AND ps_skey = l_skey "
      "  AND ps_pkey = l_pkey AND p_key = l_pkey AND s_nkey = n_key "
      "GROUP BY n_name ORDER BY n_name";
  const std::string q9_plan = ExplainText(q9_sql);
  EXPECT_NE(q9_plan.find("rbo:tree_equivalence_propagate"), std::string::npos)
      << q9_plan;
  EXPECT_EQ(run_rows(false, q9_sql), run_rows(true, q9_sql));

  // --------------------------------------------------------------------------
  // TPCH-6a: Correlated `> SUM` Decorrelation & Trap 6a (Kim's COUNT bug)
  // --------------------------------------------------------------------------
  // Note `(ps_pkey=1, ps_skey=2)` has `ps_avail=5` and 0 rows in `tpch_l`:
  // - For `0.5 * SUM(l_qty)`: `5 > NULL` is UNKNOWN -> rejected!
  // - For `COUNT(l_qty)` (Trap 6a): `5 > 0` is TRUE -> Supp2 MUST be included!
  const std::string corr_sum_top_sql =
      "SELECT s_name FROM tpch_s, tpch_n, tpch_ps, tpch_p "
      "WHERE s_key = ps_skey AND ps_pkey = p_key AND p_name LIKE 'tan%' "
      "  AND ps_avail > ("
      "    SELECT 0.5 * SUM(l_qty) FROM tpch_l "
      "    WHERE l_pkey = ps_pkey AND l_skey = ps_skey AND l_okey >= 100"
      "  ) AND s_nkey = n_key AND n_name = 'PERU' ORDER BY s_name";
  EXPECT_EQ(run_rows(false, corr_sum_top_sql),
            run_rows(true, corr_sum_top_sql));

  const std::string trap6a_count_top_sql =
      "SELECT s_name FROM tpch_s, tpch_n, tpch_ps, tpch_p "
      "WHERE s_key = ps_skey AND ps_pkey = p_key AND p_name LIKE 'tan%' "
      "  AND ps_avail > ("
      "    SELECT COUNT(l_qty) FROM tpch_l "
      "    WHERE l_pkey = ps_pkey AND l_skey = ps_skey AND l_okey >= 9999"
      "  ) AND s_nkey = n_key AND n_name = 'PERU' ORDER BY s_name";
  EXPECT_EQ(run_rows(false, trap6a_count_top_sql),
            run_rows(true, trap6a_count_top_sql));
  EXPECT_EQ(run_rows(false, trap6a_count_top_sql).size(), 3U);

  // Inside a `WHERE ... IN (SELECT ...)` semi-join, decorrelate the nested
  // correlated SUM comparison so the entire query lowers to the parallel OOC
  // pipeline while preserving exact answers.
  const std::string q20_sql =
      "SELECT s_name FROM tpch_s, tpch_n "
      "WHERE s_key IN ("
      "  SELECT ps_skey FROM tpch_ps, tpch_p "
      "  WHERE ps_pkey = p_key AND p_name LIKE 'tan%' "
      "    AND ps_avail > ("
      "      SELECT 0.5 * SUM(l_qty) FROM tpch_l "
      "      WHERE l_pkey = ps_pkey AND l_skey = ps_skey AND l_okey >= 100"
      "    )"
      ") AND s_nkey = n_key AND n_name = 'PERU' ORDER BY s_name";
  EXPECT_EQ(run_rows(false, q20_sql), run_rows(true, q20_sql));
}

TEST_F(SelectRewritesTest, ClickBenchRound2AffineLinearSumsAndTraps) {
  for (const char* sql : {
           "CREATE TABLE cb_affine (grp INT64, v INT64, w INT64);",
           "INSERT INTO cb_affine VALUES "
           "(1, 10, 100), (1, NULL, 200), (1, 20, 300), "
           "(2, NULL, NULL), (2, NULL, 50);",
           "CREATE TABLE cb_affine_ovf (v INT64);",
           "INSERT INTO cb_affine_ovf VALUES (9223372036854775807), (0);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  auto run_rows = [&](bool /*fallback*/, const std::string& sql,
                      std::vector<std::string>* col_names = nullptr) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue())
        << "SQL: " << sql << "\nErr: " << engine_->LastError();
    if (col_names != nullptr) {
      *col_names = engine_->ResultColumnNames();
    }
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(row);
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  const std::string q30_shape_sql =
      "SELECT SUM(v + 1), SUM(v + 2), SUM(v - 5), SUM(10 + v) AS s4, "
      "SUM(w + 3) FROM cb_affine";
  std::vector<std::string> fast_names;
  std::vector<std::string> ref_names;
  const auto fast_q30 = run_rows(false, q30_shape_sql, &fast_names);
  const auto ref_q30 = run_rows(true, q30_shape_sql, &ref_names);
  ASSERT_EQ(fast_q30.size(), 1U);
  EXPECT_EQ(fast_q30[0][0], Value(int64_t{32}));
  EXPECT_EQ(fast_q30[0][1], Value(int64_t{34}));
  EXPECT_EQ(fast_q30[0][2], Value(int64_t{20}));
  EXPECT_EQ(fast_q30[0][3], Value(int64_t{50}));
  EXPECT_EQ(fast_q30[0][4], Value(int64_t{662}));
  EXPECT_EQ(fast_q30, ref_q30);
  EXPECT_EQ(fast_names, ref_names);

  const std::string empty_filter_sql =
      "SELECT SUM(v + 1), SUM(v - 2) FROM cb_affine WHERE grp = 999";
  const auto fast_empty = run_rows(false, empty_filter_sql);
  ASSERT_EQ(fast_empty.size(), 1U);
  EXPECT_TRUE(fast_empty[0][0].IsNull());
  EXPECT_TRUE(fast_empty[0][1].IsNull());
  EXPECT_EQ(fast_empty, run_rows(true, empty_filter_sql));

  const std::string all_null_grouped_sql =
      "SELECT grp, SUM(v + 3), SUM(w - 10) FROM cb_affine "
      "GROUP BY grp ORDER BY grp ASC";
  const auto fast_grp = run_rows(false, all_null_grouped_sql);
  ASSERT_EQ(fast_grp.size(), 2U);
  EXPECT_EQ(fast_grp[0][1], Value(int64_t{36}));
  EXPECT_TRUE(fast_grp[1][1].IsNull()) << "All-NULL grp=2 must stay NULL";
  EXPECT_EQ(fast_grp[1][2], Value(int64_t{40}));
  EXPECT_EQ(fast_grp, run_rows(true, all_null_grouped_sql));

  const std::string ovf_sql = "SELECT SUM(v + 1) FROM cb_affine_ovf";
  {
    auto prep = engine_->Prepare(*ctx_, ovf_sql);
    ASSERT_TRUE(prep.HasValue()) << prep.GetStatus();
    Row row;
    while (prep.Value()->Next(&row, nullptr)) {
    }
    EXPECT_NE(prep.Value()->GetStatus(), Status::kSuccess);
  }

  ctx_.reset();
  {
    TransactionContext cctx = db_->BeginContext();
    ASSERT_EQ(db_->CompactTableToTlcs(cctx, "cb_affine"), Status::kSuccess);
    ASSERT_EQ(cctx.txn_.PreCommit(), Status::kSuccess);
  }
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());
  EXPECT_EQ(run_rows(false, q30_shape_sql), ref_q30);
  EXPECT_EQ(run_rows(false, empty_filter_sql), fast_empty);
  EXPECT_EQ(run_rows(false, all_null_grouped_sql), fast_grp);
}

TEST_F(SelectRewritesTest, QualifyPushdownPartitionIntersectionAndAliasGuard) {
  ScopedEnvVar env_guard("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN", nullptr);

  auto exec_stmt = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
  };
  auto collect_rows = [&](const std::string& sql) {
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(std::move(row));
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  exec_stmt(
      "CREATE TABLE q_events (id INT64 PRIMARY KEY, dept INT64, "
      "subdept INT64, score INT64);");
  exec_stmt(
      "INSERT INTO q_events VALUES "
      "(1, 10, 1, 100), (2, 10, 2, 90), (3, 10, 1, 100), "
      "(4, 20, 1, 80), (5, 20, 2, 70), (6, NULL, 1, 95), "
      "(7, 30, NULL, 60), (8, 30, 1, 50);");

  // 1. Stage 1b: partition-only conjunct pushes to scan; rank filter stays
  // above Window.
  {
    const std::string plan = ExplainText(
        "SELECT id, dept, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY score "
        "DESC, id) AS rn "
        "FROM q_events QUALIFY dept >= 20 AND rn = 1");
    EXPECT_NE(plan.find("rbo:push_filter_through_ops"), std::string::npos)
        << plan;
    EXPECT_NE(plan.find("q_events.dept >= 20"), std::string::npos) << plan;
  }

  // 2. Stage 1b: multi-window intersection + shadowed alias guard.
  {
    const std::string multi_plan = ExplainText(
        "SELECT id, dept, subdept, "
        "ROW_NUMBER() OVER (PARTITION BY dept, subdept ORDER BY id) AS r1, "
        "RANK() OVER (PARTITION BY dept ORDER BY score DESC) AS r2 "
        "FROM q_events QUALIFY dept = 10 AND subdept = 1 AND r1 <= 2");
    EXPECT_NE(multi_plan.find("rbo:push_filter_through_ops"), std::string::npos)
        << multi_plan;

    const auto shadowed_rows = collect_rows(
        "SELECT dept + 100 AS dept, "
        "ROW_NUMBER() OVER (PARTITION BY q_events.dept ORDER BY id) AS rn "
        "FROM q_events QUALIFY dept >= 110 ORDER BY dept, rn");
    EXPECT_FALSE(shadowed_rows.empty());
  }

  // 3. Stage 1b: grouped QUALIFY pushes partition key through Window and Agg.
  {
    const std::string grouped_plan = ExplainText(
        "SELECT dept, subdept, SUM(score) AS tot, "
        "RANK() OVER (PARTITION BY dept ORDER BY SUM(score) DESC) AS rk "
        "FROM q_events GROUP BY dept, subdept "
        "QUALIFY dept IS NOT NULL AND subdept = 1 AND rk = 1");
    EXPECT_NE(grouped_plan.find("rbo:push_filter_through_ops"),
              std::string::npos)
        << grouped_plan;
  }

  // 4. End-to-end SQL parity: OFF vs ON across non-grouped and grouped QUALIFY.
  auto run_sql = [&](bool disable, const std::string& sql) {
    if (disable) {
      ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN", "1", 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN");
    }
    return collect_rows(sql);
  };

  for (const std::string& sql :
       {std::string("SELECT id, dept, ROW_NUMBER() OVER (PARTITION BY dept "
                    "ORDER BY score DESC, id) AS rn "
                    "FROM q_events QUALIFY (dept >= 10 OR dept IS NULL) AND rn "
                    "<= 2 ORDER BY id"),
        std::string(
            "SELECT dept, SUM(score) AS s, RANK() OVER (ORDER BY SUM(score) "
            "DESC) AS rk "
            "FROM q_events GROUP BY dept QUALIFY dept >= 20 ORDER BY dept"),
        std::string(
            "SELECT dept, subdept, SUM(score) AS s, "
            "RANK() OVER (PARTITION BY dept ORDER BY SUM(score) DESC) AS rk "
            "FROM q_events GROUP BY dept, subdept "
            "QUALIFY dept IS NOT NULL AND dept >= 10 AND rk <= 2 ORDER BY "
            "dept, subdept")}) {
    const auto fast = run_sql(false, sql);
    const auto ref = run_sql(true, sql);
    EXPECT_EQ(fast, ref) << sql;
  }
}

TEST_F(SelectRewritesTest, WindowHaloAndOuterFetchTiesSqlParity) {
  ScopedEnvVar g_halo("TINYLAMB_DISABLE_WINDOW_HALO", nullptr),
      g_ties("TINYLAMB_DISABLE_OUTER_FETCH_TIES", nullptr);

  auto exec_stmt = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
  };
  auto run_with_env = [&](const char* env_name, bool disable,
                          const std::string& sql) {
    if (disable) {
      ::tinylamb::platform::SetEnv(env_name, "1", 1);
    } else {
      ::tinylamb::platform::UnsetEnv(env_name);
    }
    PreparedPlanCache::Instance().Clear();
    CurrentCompiledPlans().clear();
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(std::move(row));
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  exec_stmt("CREATE TABLE wh_t (id INT64, val INT64);");
  for (int i = 0; i < 40; ++i) {
    const int64_t k = i / 2;  // intentional ties on id!
    const int64_t v = (i % 7 == 0) ? -100 : ((i * 3) + 1);
    std::string sql = "INSERT INTO wh_t VALUES (" + std::to_string(k) + ", ";
    sql += (i == 5 ? "NULL" : std::to_string(v)) + ");";
    exec_stmt(sql);
  }
  exec_stmt("INSERT INTO wh_t VALUES (NULL, 500), (NULL, 600);");
  exec_stmt("ANALYZE wh_t;");
  exec_stmt("CREATE TABLE wh_u (id INT64 PRIMARY KEY, val INT64);");
  for (int i = 0; i < 40; ++i) {
    const int64_t v = (i % 7 == 0) ? -100 : ((i * 3) + 1);
    std::string sql = "INSERT INTO wh_u VALUES (" + std::to_string(i) + ", ";
    sql += (i == 5 ? "NULL" : std::to_string(v)) + ");";
    exec_stmt(sql);
  }
  exec_stmt("ANALYZE wh_u;");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  const std::vector<std::pair<std::string, size_t>> halo_cases = {
      {"SELECT id, AVG(val) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND "
       "3 FOLLOWING) FROM wh_t ORDER BY id LIMIT 6 OFFSET 0",
       6U},
      {"SELECT id, SUM(val) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND "
       "2 FOLLOWING) FROM wh_t ORDER BY id LIMIT 6 OFFSET 1",
       6U},
      {"SELECT id, COUNT(val) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND "
       "3 FOLLOWING) FROM wh_t ORDER BY id LIMIT 8 OFFSET 10",
       8U}};
  for (const auto& [sql, expected_rows] : halo_cases) {
    const auto fast = run_with_env("TINYLAMB_DISABLE_WINDOW_HALO", false, sql);
    const auto ref = run_with_env("TINYLAMB_DISABLE_WINDOW_HALO", true, sql);
    EXPECT_EQ(fast.size(), expected_rows) << sql;
    EXPECT_EQ(fast, ref) << sql;
  }

  {
    const std::vector<Row> ordinary_plan = run_with_env(
        "TINYLAMB_DISABLE_WINDOW_HALO", false,
        "EXPLAIN SELECT id FROM wh_t ORDER BY id LIMIT 6 OFFSET 1");
    std::string explain_text;
    for (const Row& r : ordinary_plan) {
      explain_text += r.ToString();
      explain_text += '\n';
    }
    EXPECT_EQ(explain_text.find("window_halo_topn"), std::string::npos)
        << explain_text;
  }

  {
    const std::vector<Row> exp_rows =
        run_with_env("TINYLAMB_DISABLE_WINDOW_HALO", false,
                     "EXPLAIN SELECT id, AVG(val) OVER (ORDER BY id ROWS "
                     "BETWEEN 2 PRECEDING AND 3 FOLLOWING) "
                     "FROM wh_u ORDER BY id LIMIT 8 OFFSET 10");
    std::string explain_text;
    for (const Row& r : exp_rows) {
      explain_text += r.ToString();
      explain_text += '\n';
    }
    EXPECT_NE(explain_text.find("rbo:simplify_and_schedule_windows"),
              std::string::npos)
        << explain_text;
    EXPECT_TRUE(explain_text.find("TopN (limit=13, offset=8)") !=
                    std::string::npos ||
                explain_text.find("Limit: 13 offset 8") != std::string::npos)
        << explain_text;
    EXPECT_NE(explain_text.find("Limit: 8 offset 2"), std::string::npos)
        << explain_text;
    EXPECT_EQ(explain_text.find("Limit: 8 offset 10"), std::string::npos)
        << explain_text;
  }

  exec_stmt(
      "CREATE TABLE oft_l (id INT64 PRIMARY KEY, score INT64, pad STRING);");
  exec_stmt("CREATE TABLE oft_r (id INT64, tag STRING);");
  exec_stmt(
      "INSERT INTO oft_l VALUES "
      "(1, 100, 'a'), (2, 100, 'b'), (3, 90, 'c'), "
      "(4, 90, 'd'), (5, 90, 'e'), (6, 80, 'f'), "
      "(7, NULL, 'g'), (8, 95, 'h'), (9, 95, 'i');");
  exec_stmt(
      "INSERT INTO oft_r VALUES "
      "(1, 'r1a'), (1, 'r1b'), (3, 'r3'), (5, 'r5a'), "
      "(5, 'r5b'), (8, 'r8');");
  exec_stmt("ANALYZE oft_l;");
  exec_stmt("ANALYZE oft_r;");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  for (const std::string& sql :
       {std::string("SELECT l.id, l.score, r.tag FROM oft_l l "
                    "LEFT JOIN oft_r r ON l.id = r.id "
                    "ORDER BY l.score DESC, l.id ASC LIMIT 4 OFFSET 0"),
        std::string("SELECT l.id, l.score, r.tag FROM oft_l l "
                    "LEFT JOIN oft_r r ON l.id = r.id "
                    "ORDER BY l.score DESC, l.id ASC LIMIT 3 OFFSET 2"),
        std::string("SELECT l.id, l.score, r.tag FROM oft_l l "
                    "LEFT JOIN oft_r r ON l.id = r.id "
                    "ORDER BY l.score DESC LIMIT 3")}) {
    auto fast = run_with_env("TINYLAMB_DISABLE_OUTER_FETCH_TIES", false, sql);
    auto ref = run_with_env("TINYLAMB_DISABLE_OUTER_FETCH_TIES", true, sql);
    // oft_r.id is non-unique and r.tag is not in ORDER BY, so tie order among
    // rows sharing (l.score, l.id) depends on join algorithm (HashJoin reverses
    // equal-key chains; MergeJoin keeps scan order). Assert exact ORDER BY key
    // sequence plus multiset row equality.
    ASSERT_EQ(fast.size(), ref.size()) << sql;
    if (sql.find("l.id ASC") != std::string::npos) {
      for (size_t i = 0; i < fast.size(); ++i) {
        EXPECT_EQ(Row({fast[i][0], fast[i][1]}).ToString(),
                  Row({ref[i][0], ref[i][1]}).ToString())
            << sql << " row=" << i;
      }
    }
    auto row_less = [](const Row& a, const Row& b) {
      return a.ToString() < b.ToString();
    };
    std::ranges::sort(fast, row_less);
    std::ranges::sort(ref, row_less);
    EXPECT_EQ(fast, ref) << sql;
  }
}

// Lean proofs:
//   lean/TinylambOpt/Optimizer/PivotedAggregatesAndSemijoinFilters.lean
//   (CteVarianceCoeffSelfJoinPivot_sound,
//                                       GroupAvgThresholdTwoPassSplit_sound)
//   CloudBI/PublicBI.lean (sound_GroupBeforeSuffix)
TEST_F(SelectRewritesTest, Wave9Q39Q65AndCloudBiPreGroupSuffixRewrites) {
  auto exec_stmt = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
  };
  auto collect_rows = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    std::vector<Row> out;
    if (r.HasValue()) {
      Row row;
      while (r.Value().Next(&row)) {
        out.push_back(std::move(row));
        row = Row();
      }
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
    return out;
  };

  // 1. Q39: PushSharedCteRestrictions into a wrapped inner-join GROUP BY CTE.
  exec_stmt("CREATE TABLE q39_inv (item_sk INT64, d_sk INT64, qty INT64);");
  exec_stmt("CREATE TABLE q39_dt (d_sk INT64, d_year INT64, d_moy INT64);");
  exec_stmt(
      "INSERT INTO q39_dt VALUES "
      "(1, 2002, 1), (2, 2002, 2), (3, 2002, 3), (4, 2002, 4);");
  exec_stmt(
      "INSERT INTO q39_inv VALUES "
      "(10, 1, 5), (10, 1, 50), (10, 2, 3), (10, 2, 40), (10, 3, 99);");
  exec_stmt("ANALYZE q39_inv;");
  exec_stmt("ANALYZE q39_dt;");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  {
    auto stmt = ParseSelect(
        "WITH inv AS ("
        "  SELECT item_sk, d_moy, mean FROM ("
        "    SELECT item_sk, d_moy, AVG(qty) AS mean "
        "    FROM q39_inv, q39_dt "
        "    WHERE q39_inv.d_sk = q39_dt.d_sk AND d_year = 2002 "
        "    GROUP BY item_sk, d_moy"
        "  ) foo WHERE mean > 1"
        ") "
        "SELECT inv1.item_sk, inv1.d_moy, inv2.d_moy "
        "FROM inv inv1, inv inv2 "
        "WHERE inv1.item_sk = inv2.item_sk "
        "  AND inv1.d_moy = 1 AND inv2.d_moy = 1 + 1");
    ASSERT_NE(stmt, nullptr);
    EXPECT_EQ(PushSharedCteRestrictions(stmt.get(), *ctx_), 1U);
    const auto& inv_body = stmt->WithQueries().at("inv");
    ASSERT_NE(inv_body, nullptr);
    ASSERT_EQ(inv_body->Sources().size(), 1U);
    ASSERT_NE(inv_body->Sources()[0].query, nullptr);
    const std::string inner_where =
        inv_body->Sources()[0].query->WhereClause()->ToString();
    EXPECT_NE(inner_where.find("d_moy"), std::string::npos) << inner_where;
  }

  // 2. Q65: HoistDuplicateDerivedTablesToCte shares identical grouped deriveds.
  exec_stmt("CREATE TABLE q65_s (s_sk INT64, i_sk INT64, price INT64);");
  exec_stmt("INSERT INTO q65_s VALUES (1, 10, 100), (1, 11, 2), (2, 10, 50);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  {
    const std::string q65_sql =
        "SELECT sc.s_sk, sc.i_sk, sc.rev "
        "FROM (SELECT s_sk, AVG(rev) AS ave FROM "
        "        (SELECT s_sk, i_sk, SUM(price) AS rev FROM q65_s "
        "         GROUP BY s_sk, i_sk) sa "
        "      GROUP BY s_sk) sb, "
        "     (SELECT s_sk, i_sk, SUM(price) AS rev FROM q65_s "
        "      GROUP BY s_sk, i_sk) sc "
        "WHERE sb.s_sk = sc.s_sk AND sc.rev <= 0.1 * sb.ave";
    auto stmt = ParseSelect(q65_sql);
    ASSERT_NE(stmt, nullptr);
    EXPECT_TRUE(HoistDuplicateDerivedTablesToCte(stmt.get()));
    EXPECT_EQ(stmt->WithQueries().size(), 1U);
    const auto rows = collect_rows(q65_sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{11}));
    EXPECT_EQ(rows[0][2], Value(int64_t{2}));
  }

  // 3. Public BI: PreGroupBeforeExpressionGroupBy (sound_GroupBeforeSuffix).
  exec_stmt("CREATE TABLE mlb_t (league VARCHAR, pos VARCHAR);");
  exec_stmt(
      "INSERT INTO mlb_t VALUES "
      "('AL', 'Center Fielder'), ('AL', 'Left Fielder'), ('AL', 'Pitcher'), "
      "('NL', 'Right Fielder'), ('NL', NULL), (NULL, 'Center Fielder');");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  {
    const std::string mlb_sql =
        "SELECT league, "
        "  CASE WHEN pos LIKE '% Fielder' THEN 'outfield' ELSE 'other' END AS "
        "  tag, COUNT(*) "
        "FROM mlb_t "
        "GROUP BY league, "
        "  CASE WHEN pos LIKE '% Fielder' THEN 'outfield' ELSE 'other' END "
        "ORDER BY league, tag";
    const auto rows = collect_rows(mlb_sql);
    ASSERT_EQ(rows.size(), 5U);
    int64_t total = 0;
    for (const Row& r : rows) {
      total += r[2].AsInt64();
    }
    EXPECT_EQ(total, 6);
  }

  exec_stmt(
      "CREATE TABLE mlb_q108 (league VARCHAR, pos VARCHAR, yr INT64, "
      "hr INT64, rbi INT64);");
  exec_stmt(
      "INSERT INTO mlb_q108 VALUES "
      "('PCL', 'Center Fielder', 2015, 10, 40), "
      "('PCL', 'Center Fielder', 2015, 25, 80), "
      "('PCL', 'Pitcher', 2015, 99, 99);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  {
    const std::string q108_sql =
        "SELECT MAX(hr), MIN(hr), MAX(rbi), MIN(rbi), league, pos, yr "
        "FROM mlb_q108 "
        "WHERE league = 'PCL' AND pos = 'Center Fielder' AND yr = 2015 "
        "GROUP BY league, pos, yr, yr";
    const auto rows = collect_rows(q108_sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{25}));
    EXPECT_EQ(rows[0][1], Value(int64_t{10}));
    EXPECT_EQ(rows[0][2], Value(int64_t{80}));
    EXPECT_EQ(rows[0][3], Value(int64_t{40}));

    const auto empty_rows = collect_rows(
        "SELECT MAX(hr), league, pos, yr FROM mlb_q108 "
        "WHERE league = 'NONE' AND pos = 'Center Fielder' AND yr = 2015 "
        "GROUP BY league, pos, yr");
    EXPECT_TRUE(empty_rows.empty());
  }

  exec_stmt("CREATE TABLE ice_f (fid INT64, part INT64, seq INT64);");
  exec_stmt("CREATE TABLE ice_r (rid INT64, fid INT64, k INT64);");
  exec_stmt("CREATE TABLE ice_e (scope INT64, k INT64, seq INT64);");
  exec_stmt("INSERT INTO ice_f VALUES (1, 0, 1), (2, 1, 2);");
  exec_stmt(
      "INSERT INTO ice_r VALUES "
      "(10, 1, NULL), (11, 1, 7), (12, 1, 5), (20, 2, 7);");
  exec_stmt("INSERT INTO ice_e VALUES (-1, NULL, 3), (0, 7, 2);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  {
    const std::string ice_sql =
        "SELECT COUNT(*), SUM(x.rid) FROM ice_r x JOIN ice_f f ON x.fid=f.fid "
        "WHERE x.rid NOT IN ("
        "  SELECT x.rid FROM ice_r x JOIN ice_f f ON x.fid=f.fid "
        "  JOIN ice_e e ON COALESCE(x.k,-1)=COALESCE(e.k,-1) "
        "  WHERE f.seq<e.seq AND (f.part=e.scope OR e.scope=-1))";
    const auto rows = collect_rows(ice_sql);
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{2}));
    EXPECT_EQ(rows[0][1], Value(int64_t{32}));
  }
}

TEST_F(SelectRewritesTest, PushSharedCteRestrictionsThroughUnionGroupBy) {
  // Lean proof:
  // lean/TinylambOpt/Optimizer/SemijoinFiltersAndGroupThresholds.lean
  //   (LeftJoinRightSideKeyFilterPushdown_sound)
  SqlEngine engine(*db_);
  auto exec_stmt = [&](const std::string& q) {
    auto res = engine.Execute(*ctx_, q);
    ASSERT_TRUE(res.HasValue()) << q << " -> " << res.GetStatus();
    res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << q;
  };
  exec_stmt("CREATE TABLE u_date (d_sk INT64, d_year INT64);");
  exec_stmt("CREATE TABLE u_s1 (s_d INT64, s_k INT64, s_v INT64);");
  exec_stmt("CREATE TABLE u_r1 (r_k INT64, r_v INT64);");
  exec_stmt("CREATE TABLE u_s2 (s_d INT64, s_k INT64, s_v INT64);");
  exec_stmt("CREATE TABLE u_r2 (r_k INT64, r_v INT64);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  const std::string sql =
      "WITH all_sales AS ("
      "  SELECT d_year, s_k, MAX(net_v) AS total_v "
      "  FROM ("
      "    SELECT d_year, u_s1.s_k, COALESCE(r_v, s_v) AS net_v "
      "    FROM u_s1 JOIN u_date ON d_sk = s_d "
      "    LEFT JOIN u_r1 ON r_k = u_s1.s_k "
      "    UNION DISTINCT "
      "    SELECT d_year, u_s2.s_k, COALESCE(r_v, s_v) AS net_v "
      "    FROM u_s2 JOIN u_date ON d_sk = s_d "
      "    LEFT JOIN u_r2 ON r_k = u_s2.s_k"
      "  ) AS detail "
      "  GROUP BY d_year, s_k"
      ") "
      "SELECT c.d_year, p.d_year, c.total_v, p.total_v "
      "FROM all_sales AS c, all_sales AS p "
      "WHERE c.s_k = p.s_k AND c.d_year = 2002 AND p.d_year = 2002 - 1";

  auto stmt = ParseSelect(sql);
  ASSERT_NE(stmt, nullptr);
  const size_t pushed = PushSharedCteRestrictions(stmt.get(), *ctx_);
  EXPECT_EQ(pushed, 1U);
  const SelectStatement& body = *stmt->WithQueries().at("all_sales");
  ASSERT_EQ(body.Sources().size(), 1U);
  ASSERT_NE(body.Sources()[0].query, nullptr);
  const SelectStatement& inner = *body.Sources()[0].query;
  std::vector<const SelectStatement*> branches;
  if (const auto& tree = inner.GetSetOperationTree(); tree != nullptr) {
    branches.push_back(tree->first.get());
    for (const auto& b : tree->branches) {
      branches.push_back(b.get());
    }
  } else {
    branches.push_back(&inner);
    for (const auto& b : inner.UnionAll()) {
      branches.push_back(b.get());
    }
  }
  ASSERT_EQ(branches.size(), 2U);
  for (const SelectStatement* br : branches) {
    ASSERT_NE(br->WhereClause(), nullptr);
    EXPECT_NE(br->WhereClause()->ToString().find("2002"), std::string::npos);
    EXPECT_NE(br->WhereClause()->ToString().find("2001"), std::string::npos);
  }
  // When SetOperationTree is non-grouped, `inner` itself is the live Branch 0.
  if (const auto& tree = inner.GetSetOperationTree();
      tree == nullptr || !tree->grouped) {
    ASSERT_NE(inner.WhereClause(), nullptr);
    EXPECT_NE(inner.WhereClause()->ToString().find("2002"), std::string::npos);
    EXPECT_NE(inner.WhereClause()->ToString().find("2001"), std::string::npos);
  }

  const std::string qualified_sql =
      "WITH all_sales AS ("
      "  SELECT detail.d_year, detail.s_k, MAX(detail.net_v) AS total_v "
      "  FROM ("
      "    SELECT d1.d_year, s1.s_k, s1.s_v AS net_v "
      "    FROM u_s1 AS s1 JOIN u_date AS d1 ON d1.d_sk = s1.s_d "
      "    UNION ALL "
      "    SELECT d2.d_year, s2.s_k, s2.s_v AS net_v "
      "    FROM u_s2 AS s2 JOIN u_date AS d2 ON d2.d_sk = s2.s_d"
      "  ) AS detail "
      "  GROUP BY detail.d_year, detail.s_k"
      ") "
      "SELECT c.total_v, p.total_v FROM all_sales AS c, all_sales AS p "
      "WHERE c.s_k = p.s_k AND c.d_year = 2002 AND p.d_year = 2001";
  auto qstmt = ParseSelect(qualified_sql);
  ASSERT_NE(qstmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(qstmt.get(), *ctx_), 1U);
  const SelectStatement& qinner =
      *qstmt->WithQueries().at("all_sales")->Sources()[0].query;
  ASSERT_NE(qinner.WhereClause(), nullptr);
  EXPECT_NE(qinner.WhereClause()->ToString().find("d1.d_year"),
            std::string::npos);
  ASSERT_EQ(qinner.UnionAll().size(), 1U);
  ASSERT_NE(qinner.UnionAll()[0]->WhereClause(), nullptr);
  EXPECT_NE(qinner.UnionAll()[0]->WhereClause()->ToString().find("d2.d_year"),
            std::string::npos);

  // q75's `s_v - COALESCE(r_v, 0)` can overflow INT64 and SUM can overflow
  // too, so neither may stop being evaluated for the pruned years.
  for (const char* body :
       {"  SELECT d_year, s_k, MAX(net_v) AS total_v FROM ("
        "    SELECT d_year, u_s1.s_k, s_v - COALESCE(r_v, 0) AS net_v "
        "    FROM u_s1 JOIN u_date ON d_sk = s_d "
        "    LEFT JOIN u_r1 ON r_k = u_s1.s_k "
        "    UNION DISTINCT "
        "    SELECT d_year, u_s2.s_k, s_v - COALESCE(r_v, 0) AS net_v "
        "    FROM u_s2 JOIN u_date ON d_sk = s_d "
        "    LEFT JOIN u_r2 ON r_k = u_s2.s_k"
        "  ) AS detail GROUP BY d_year, s_k",
        "  SELECT detail.d_year, detail.s_k, SUM(detail.net_v) AS total_v "
        "  FROM ("
        "    SELECT d1.d_year, s1.s_k, s1.s_v AS net_v "
        "    FROM u_s1 AS s1 JOIN u_date AS d1 ON d1.d_sk = s1.s_d "
        "    UNION ALL "
        "    SELECT d2.d_year, s2.s_k, s2.s_v AS net_v "
        "    FROM u_s2 AS s2 JOIN u_date AS d2 ON d2.d_sk = s2.s_d"
        "  ) AS detail GROUP BY detail.d_year, detail.s_k"}) {
    auto raising = ParseSelect(
        std::string("WITH all_sales AS (") + body +
        ") SELECT c.total_v, p.total_v FROM all_sales AS c, all_sales AS p "
        "WHERE c.s_k = p.s_k AND c.d_year = 2002 AND p.d_year = 2001");
    ASSERT_NE(raising, nullptr) << body;
    EXPECT_EQ(PushSharedCteRestrictions(raising.get(), *ctx_), 0U) << body;
  }
}

TEST_F(SelectRewritesTest,
       PushSharedCteRestrictionsThroughDirectUnionAllGroupBy) {
  SqlEngine engine(*db_);
  auto exec_stmt = [&](const std::string& q) {
    auto res = engine.Execute(*ctx_, q);
    ASSERT_TRUE(res.HasValue()) << q << " -> " << res.GetStatus();
    res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << q;
  };
  exec_stmt("CREATE TABLE du_date (d_sk INT64, d_year INT64);");
  exec_stmt("CREATE TABLE du_s (s_d INT64, s_k INT64, s_v INT64);");
  exec_stmt("CREATE TABLE du_w (w_d INT64, w_k INT64, w_v INT64);");
  exec_stmt("INSERT INTO du_date VALUES (1, 2000), (2, 2001), (3, 2002);");
  exec_stmt(
      "INSERT INTO du_s VALUES (1, 1, 90), (2, 1, 10), (3, 1, 20), (3, 2, 5);");
  exec_stmt(
      "INSERT INTO du_w VALUES (1, 1, 80), (2, 1, 30), (3, 1, 40), (3, 2, 7);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  const std::string sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total, 's' AS sale_type "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS dyear, MAX(w_v) AS total, 'w' AS sale_type "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k, s1.total, s2.total, w1.total, w2.total "
      "FROM year_total s1, year_total s2, year_total w1, year_total w2 "
      "WHERE s1.k = s2.k AND s1.k = w1.k AND s1.k = w2.k "
      "  AND s1.sale_type = 's' AND s2.sale_type = 's' "
      "  AND w1.sale_type = 'w' AND w2.sale_type = 'w' "
      "  AND s1.dyear = 2001 AND s2.dyear = 2002 "
      "  AND w1.dyear = 2001 AND w2.dyear = 2002 "
      "ORDER BY s1.k";
  auto stmt = ParseSelect(sql);
  ASSERT_NE(stmt, nullptr);

  const size_t pushed = PushSharedCteRestrictions(stmt.get(), *ctx_);

  EXPECT_EQ(pushed, 1U);
  const SelectStatement& body = *stmt->WithQueries().at("year_total");
  std::vector<const SelectStatement*> branches;
  if (const auto& tree = body.GetSetOperationTree(); tree != nullptr) {
    branches.push_back(tree->first.get());
    for (const auto& b : tree->branches) {
      branches.push_back(b.get());
    }
  } else {
    branches.push_back(&body);
    for (const auto& b : body.UnionAll()) {
      branches.push_back(b.get());
    }
  }
  ASSERT_EQ(branches.size(), 2U);
  for (const SelectStatement* br : branches) {
    ASSERT_NE(br->WhereClause(), nullptr);
    const std::string pred = br->WhereClause()->ToString();
    EXPECT_NE(pred.find("2001"), std::string::npos) << pred;
    EXPECT_NE(pred.find("2002"), std::string::npos) << pred;
    EXPECT_EQ(pred.find("'s'"), std::string::npos) << pred;
    EXPECT_EQ(pred.find("'w'"), std::string::npos) << pred;
  }

  auto res = engine.Execute(*ctx_, sql);
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  std::vector<Row> rows;
  Row row;
  while (res.Value().Next(&row)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0],
            Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{20}),
                 Value(int64_t{30}), Value(int64_t{40})}));

  // The same shape with SUM keeps every branch unfiltered: a pruned year
  // could overflow.
  std::string sum_sql = sql;
  for (size_t pos = 0; (pos = sum_sql.find("MAX(", pos)) != std::string::npos;
       pos += 4) {
    sum_sql.replace(pos, 4, "SUM(");
  }
  auto sum_stmt = ParseSelect(sum_sql);
  ASSERT_NE(sum_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(sum_stmt.get(), *ctx_), 0U);

  const std::string unconstrained_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total, 's' AS sale_type "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS dyear, MAX(w_v) AS total, 'w' AS sale_type "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = s2.k AND s1.dyear = 2001";
  auto unconst_stmt = ParseSelect(unconstrained_sql);
  ASSERT_NE(unconst_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(unconst_stmt.get(), *ctx_), 0U);

  const std::string having_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total, 's' AS sale_type "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY s_k, d_year HAVING "
      "  MAX(s_v) > 0 "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS dyear, MAX(w_v) AS total, 'w' AS sale_type "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = s2.k AND s1.dyear = 2001 AND s2.dyear = 2002";
  auto having_stmt = ParseSelect(having_sql);
  ASSERT_NE(having_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(having_stmt.get(), *ctx_), 0U);

  const std::string except_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear FROM du_s, du_date WHERE s_d = d_sk "
      "  EXCEPT DISTINCT "
      "  SELECT w_k AS k, d_year AS dyear FROM du_w, du_date WHERE w_d = d_sk"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = s2.k AND s1.dyear = 2001 AND s2.dyear = 2002";
  auto except_stmt = ParseSelect(except_sql);
  ASSERT_NE(except_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(except_stmt.get(), *ctx_), 0U);

  const std::string alias_mismatch_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS x, d_year AS k, MAX(w_v) AS total "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY k"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = 1 AND s2.k = 2";
  auto alias_mismatch_stmt = ParseSelect(alias_mismatch_sql);
  ASSERT_NE(alias_mismatch_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(alias_mismatch_stmt.get(), *ctx_), 0U);

  const std::string shadow_dup_sql =
      "WITH year_total AS ("
      "  SELECT MAX(s_v) AS k, s_k AS k FROM du_s GROUP BY s_k "
      "  UNION ALL "
      "  SELECT MAX(w_v) AS k, w_k AS k FROM du_w GROUP BY w_k"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = 10 AND s2.k = 20";
  auto shadow_dup_stmt = ParseSelect(shadow_dup_sql);
  ASSERT_NE(shadow_dup_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(shadow_dup_stmt.get(), *ctx_), 0U);

  const std::string rollup_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY ROLLUP(s_k, d_year) "
      "  UNION ALL "
      "  SELECT w_k AS k, d_year AS dyear, MAX(w_v) AS total "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY w_k, d_year"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = s2.k AND s1.dyear = 2001 AND s2.dyear = 2002";
  auto rollup_stmt = ParseSelect(rollup_sql);
  ASSERT_NE(rollup_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(rollup_stmt.get(), *ctx_), 0U);

  const std::string branch_alias_sql =
      "WITH year_total AS ("
      "  SELECT s_k AS k, d_year AS dyear, MAX(s_v) AS total "
      "  FROM du_s, du_date WHERE s_d = d_sk GROUP BY s_k, d_year "
      "  UNION ALL "
      "  SELECT w_k AS wk, d_year AS my_yr, MAX(w_v) AS total "
      "  FROM du_w, du_date WHERE w_d = d_sk GROUP BY wk, my_yr"
      ") "
      "SELECT s1.k FROM year_total s1, year_total s2 "
      "WHERE s1.k = s2.k AND s1.dyear = 2001 AND s2.dyear = 2002";
  auto branch_alias_stmt = ParseSelect(branch_alias_sql);
  ASSERT_NE(branch_alias_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(branch_alias_stmt.get(), *ctx_), 1U);
  const SelectStatement& ba_body =
      *branch_alias_stmt->WithQueries().at("year_total");
  const SelectStatement* ba_b1 =
      ba_body.GetSetOperationTree() != nullptr
          ? ba_body.GetSetOperationTree()->branches[0].get()
          : ba_body.UnionAll()[0].get();
  ASSERT_NE(ba_b1->WhereClause(), nullptr);
  EXPECT_NE(ba_b1->WhereClause()->ToString().find("2001"), std::string::npos);
  EXPECT_NE(ba_b1->WhereClause()->ToString().find("2002"), std::string::npos);
}

TEST_F(SelectRewritesTest,
       MergeCompatibleUnionBranchesChecksExpandedStarModifiers) {
  const std::string diff_except_sql =
      "SELECT t.* EXCEPT(price) FROM items t WHERE t.category = 10 "
      "UNION ALL "
      "SELECT t.* EXCEPT(category) FROM items t WHERE t.category = 20";
  const std::string diff_replace_sql =
      "SELECT t.* REPLACE(t.price + 1 AS price) FROM items t "
      "WHERE t.category = 10 "
      "UNION ALL "
      "SELECT t.* REPLACE(t.price + 2 AS price) FROM items t "
      "WHERE t.category = 20";
  const std::string diff_width_sql =
      "SELECT t.* EXCEPT(price) FROM items t WHERE t.category = 10 "
      "UNION ALL "
      "SELECT t.* EXCEPT(category, price) FROM items t WHERE t.category = 20";
  const std::string same_except_sql =
      "SELECT t.* EXCEPT(price) FROM items t WHERE t.category = 10 "
      "UNION ALL "
      "SELECT t.* EXCEPT(price) FROM items t WHERE t.category = 20";
  auto diff_except_stmt = ParseSelect(diff_except_sql);
  auto diff_replace_stmt = ParseSelect(diff_replace_sql);
  auto diff_width_stmt = ParseSelect(diff_width_sql);
  auto same_except_stmt = ParseSelect(same_except_sql);
  ASSERT_NE(diff_except_stmt, nullptr);
  ASSERT_NE(diff_replace_stmt, nullptr);
  ASSERT_NE(diff_width_stmt, nullptr);
  ASSERT_NE(same_except_stmt, nullptr);

  const bool merged_diff_except =
      MergeCompatibleUnionBranches(diff_except_stmt.get(), *ctx_);
  const bool merged_diff_replace =
      MergeCompatibleUnionBranches(diff_replace_stmt.get(), *ctx_);
  const bool merged_diff_width =
      MergeCompatibleUnionBranches(diff_width_stmt.get(), *ctx_);
  const bool merged_same_except =
      MergeCompatibleUnionBranches(same_except_stmt.get(), *ctx_);
  auto diff_except_res = engine_->Execute(*ctx_, diff_except_sql);
  auto diff_replace_res = engine_->Execute(*ctx_, diff_replace_sql);

  EXPECT_FALSE(merged_diff_except);
  EXPECT_EQ(diff_except_stmt->UnionAll().size(), 1U);
  EXPECT_FALSE(merged_diff_replace);
  EXPECT_EQ(diff_replace_stmt->UnionAll().size(), 1U);
  EXPECT_FALSE(merged_diff_width);
  EXPECT_EQ(diff_width_stmt->UnionAll().size(), 1U);
  EXPECT_TRUE(merged_same_except);
  EXPECT_TRUE(same_except_stmt->UnionAll().empty());

  ASSERT_TRUE(diff_except_res.HasValue()) << engine_->LastError();
  auto except_rows = diff_except_res.Value().Collect();
  std::ranges::sort(except_rows, {},
                    [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(except_rows,
            (std::vector<Row>{Row({Value(1), Value(10), Value("a")}),
                              Row({Value(2), Value(10), Value("b")}),
                              Row({Value(3), Value(300), Value("c")})}));

  ASSERT_TRUE(diff_replace_res.HasValue()) << engine_->LastError();
  auto replace_rows = diff_replace_res.Value().Collect();
  std::ranges::sort(replace_rows, {},
                    [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(
      replace_rows,
      (std::vector<Row>{Row({Value(1), Value(10), Value(101), Value("a")}),
                        Row({Value(2), Value(10), Value(201), Value("b")}),
                        Row({Value(3), Value(20), Value(302), Value("c")})}));
}

TEST_F(SelectRewritesTest, FlattenDerivedSourceRewritesOuterDistinctOn) {
  ASSERT_TRUE(
      engine_
          ->Execute(*ctx_, "CREATE TABLE don_t (a INT64, x INT64, id INT64);")
          .HasValue());
  auto ins = engine_->Execute(
      *ctx_, "INSERT INTO don_t VALUES (1, 10, 1), (1, 20, 2), (2, 10, 3);");
  ASSERT_TRUE(ins.HasValue());
  ins.Value().Drain();
  ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);

  const std::string sql =
      "SELECT DISTINCT ON (d.x) d.x, d.id "
      "FROM (SELECT a AS x, id FROM don_t) d "
      "ORDER BY d.x, d.id";
  auto stmt = ParseSelect(sql);
  ASSERT_NE(stmt, nullptr);
  const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);
  auto res = engine_->Execute(*ctx_, sql);

  EXPECT_TRUE(flattened);
  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  const auto rows = res.Value().Collect();
  EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1), Value(1)}),
                                    Row({Value(2), Value(3)})}));
}

TEST_F(SelectRewritesTest, DropCreateTableDoesNotHitStaleUniqueNonNullCache) {
  ASSERT_EQ(ctx_->PreCommit(), Status::kSuccess);
  auto exec_committed = [&](const std::string& sql) {
    TransactionContext tx = db_->BeginContext();
    auto res = engine_->Execute(tx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  };
  exec_committed("CREATE TABLE fact_aba (fk INT64, v INT64);");
  exec_committed("INSERT INTO fact_aba VALUES (1, 10), (2, 20);");

  const std::string join_sql =
      "SELECT SUM(f.v) FROM fact_aba f JOIN dim_aba d ON f.fk = d.id";
  for (int iter = 0; iter < 16; ++iter) {
    exec_committed("CREATE TABLE dim_aba (id INT64, tag INT64);");
    exec_committed("INSERT INTO dim_aba VALUES (1, 1), (2, 2);");
    {
      TransactionContext tx = db_->BeginContext();
      auto res = engine_->Execute(tx, join_sql);
      ASSERT_TRUE(res.HasValue()) << engine_->LastError();
      const auto rows = res.Value().Collect();
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_EQ(rows[0][0], Value(int64_t{30}));
      ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
    }
    exec_committed("DROP TABLE dim_aba;");

    exec_committed("CREATE TABLE dim_aba (id INT64, tag INT64);");
    exec_committed("INSERT INTO dim_aba VALUES (1, 1), (1, 2), (2, 3);");
    {
      TransactionContext tx = db_->BeginContext();
      auto res = engine_->Execute(tx, join_sql);
      ASSERT_TRUE(res.HasValue()) << engine_->LastError();
      const auto rows = res.Value().Collect();
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_EQ(rows[0][0], Value(int64_t{40}))
          << "ABA cache hit at iter=" << iter;
      ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
    }
    exec_committed("DROP TABLE dim_aba;");
  }

  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
}

TEST_F(SelectRewritesTest,
       ReadOnlyHistoricalSnapshotDoesNotUseCurrentHeadUniqueCache) {
  ASSERT_EQ(ctx_->PreCommit(), Status::kSuccess);
  auto exec_committed = [&](const std::string& sql) {
    TransactionContext tx = db_->BeginContext();
    auto res = engine_->Execute(tx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << engine_->LastError();
    res.Value().Drain();
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(tx.PreCommit(), Status::kSuccess);
  };
  exec_committed("CREATE TABLE fact_hist (fk INT64, v INT64);");
  exec_committed("CREATE TABLE dim_hist (id INT64, tag INT64);");
  exec_committed("INSERT INTO fact_hist VALUES (1, 10), (2, 20);");
  exec_committed("INSERT INTO dim_hist VALUES (1, 1), (1, 2), (2, 3);");

  TransactionContext historical_ro = db_->BeginReadOnlyContext();
  exec_committed("DELETE FROM dim_hist WHERE id = 1 AND tag = 2;");

  const std::string join_sql =
      "SELECT SUM(f.v) FROM fact_hist f JOIN dim_hist d ON f.fk = d.id";
  {
    TransactionContext latest = db_->BeginReadOnlyContext();
    auto res = engine_->Execute(latest, join_sql);
    ASSERT_TRUE(res.HasValue()) << engine_->LastError();
    const auto rows = res.Value().Collect();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{30}));
    ASSERT_EQ(latest.PreCommit(), Status::kSuccess);
  }

  auto hist_res = engine_->Execute(historical_ro, join_sql);
  ASSERT_TRUE(hist_res.HasValue()) << engine_->LastError();
  const auto hist_rows = hist_res.Value().Collect();
  ASSERT_EQ(hist_rows.size(), 1U);
  EXPECT_EQ(hist_rows[0][0], Value(int64_t{40}));
  ASSERT_EQ(historical_ro.PreCommit(), Status::kSuccess);

  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());
}

TEST_F(SelectRewritesTest, SharedGroupedCteDistinctProbeHandlesHighAndLowNdv) {
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE cte_dim (dk INT64, grp INT64);")
          .HasValue());
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE cte_fact (dk INT64, amt INT64);")
          .HasValue());
  std::string dim_ins = "INSERT INTO cte_dim VALUES ";
  std::string fact_ins = "INSERT INTO cte_fact VALUES ";
  for (int i = 1; i <= 200; ++i) {
    if (i > 1) {
      dim_ins += ", ";
      fact_ins += ", ";
    }
    dim_ins +=
        "(" + std::to_string(i) + ", " + std::to_string(i <= 4 ? 1 : 2) + ")";
    fact_ins += "(" + std::to_string(i) + ", " + std::to_string(i) + ")";
  }
  auto r1 = engine_->Execute(*ctx_, dim_ins);
  ASSERT_TRUE(r1.HasValue());
  r1.Value().Drain();
  auto r2 = engine_->Execute(*ctx_, fact_ins);
  ASSERT_TRUE(r2.HasValue());
  r2.Value().Drain();

  const std::string low_ndv_sql =
      "WITH agg AS (SELECT dk, SUM(amt) AS s FROM cte_fact GROUP BY dk) "
      "SELECT COUNT(*), SUM(a1.s) "
      "FROM agg a1 JOIN cte_dim d1 ON a1.dk = d1.dk "
      "JOIN agg a2 ON a1.dk = a2.dk "
      "JOIN cte_dim d2 ON a2.dk = d2.dk "
      "WHERE d1.grp = 1 AND d2.grp = 1";
  const std::string high_ndv_sql =
      "WITH agg AS (SELECT dk, SUM(amt) AS s FROM cte_fact GROUP BY dk) "
      "SELECT COUNT(*), SUM(a1.s) "
      "FROM agg a1 JOIN cte_dim d1 ON a1.dk = d1.dk "
      "JOIN agg a2 ON a1.dk = a2.dk "
      "JOIN cte_dim d2 ON a2.dk = d2.dk "
      "WHERE d1.grp = 2 AND d2.grp = 2";

  auto low_res = engine_->Execute(*ctx_, low_ndv_sql);
  auto high_res = engine_->Execute(*ctx_, high_ndv_sql);

  ASSERT_TRUE(low_res.HasValue()) << engine_->LastError();
  const auto low_rows = low_res.Value().Collect();
  ASSERT_EQ(low_rows.size(), 1U);
  EXPECT_EQ(low_rows[0][0], Value(int64_t{4}));
  EXPECT_EQ(low_rows[0][1], Value(int64_t{10}));

  ASSERT_TRUE(high_res.HasValue()) << engine_->LastError();
  const auto high_rows = high_res.Value().Collect();
  ASSERT_EQ(high_rows.size(), 1U);
  EXPECT_EQ(high_rows[0][0], Value(int64_t{196}));
  EXPECT_EQ(high_rows[0][1], Value(int64_t{20090}));
}

TEST_F(SelectRewritesTest, MaterializedCteSharesBackingRowVectorZeroCopy) {
  auto shared_rows = std::make_shared<std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{100})}),
                       Row({Value(int64_t{2}), Value(int64_t{200})})});
  const Schema schema("cte_shared", {Column("id", ValueType::kInt64),
                                     Column("price", ValueType::kInt64)});
  const ValuesPlan site1(schema, shared_rows);
  const ValuesPlan site2(schema, shared_rows);
  auto sql_res = engine_->Execute(*ctx_,
                                  "WITH c AS (SELECT id, price FROM items) "
                                  "SELECT COUNT(*), SUM(c1.price + c2.price) "
                                  "FROM c c1 JOIN c c2 ON c1.id = c2.id");

  EXPECT_EQ(site1.SharedRows().get(), shared_rows.get());
  EXPECT_EQ(site2.SharedRows().get(), shared_rows.get());
  EXPECT_EQ(&site1.Rows(), &site2.Rows());
  EXPECT_GE(shared_rows.use_count(), 3);
  ASSERT_TRUE(sql_res.HasValue()) << engine_->LastError();
  const auto rows = sql_res.Value().Collect();
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{3}));
  EXPECT_EQ(rows[0][1], Value(int64_t{1200}));
}

TEST_F(SelectRewritesTest, StatementFeaturesDetectsNestedClausesAndOps) {
  auto simple = ParseSelect("SELECT id FROM items WHERE price > 10");
  ASSERT_NE(simple, nullptr);
  EXPECT_EQ(ComputeStatementFeatures(*simple), 0U);

  auto rich = ParseSelect(
      "WITH c AS (SELECT DISTINCT category FROM items WHERE NOT (name IS NULL) "
      "           UNION ALL "
      "           SELECT category FROM (SELECT category FROM items) d "
      "           GROUP BY category HAVING COUNT(*) > 0) "
      "SELECT a.category, RANK() OVER (PARTITION BY a.category) AS rk "
      "FROM c a LEFT JOIN items b ON a.category = b.category "
      "WHERE b.id IN (SELECT id FROM items) OR b.id = 0 "
      "QUALIFY rk = 1");
  ASSERT_NE(rich, nullptr);
  const uint32_t f = ComputeStatementFeatures(*rich);
  EXPECT_NE(f & StatementFeatures::kHasWith, 0U);
  EXPECT_NE(f & StatementFeatures::kHasDistinct, 0U);
  EXPECT_NE(f & StatementFeatures::kHasNot, 0U);
  EXPECT_NE(f & StatementFeatures::kHasOr, 0U);
  EXPECT_NE(f & StatementFeatures::kHasUnion, 0U);
  EXPECT_NE(f & StatementFeatures::kHasDerivedSource, 0U);
  EXPECT_NE(f & StatementFeatures::kHasGroupBy, 0U);
  EXPECT_NE(f & StatementFeatures::kHasHaving, 0U);
  EXPECT_NE(f & StatementFeatures::kHasMultiSource, 0U);
  EXPECT_NE(f & StatementFeatures::kHasOuterJoin, 0U);
  EXPECT_NE(f & StatementFeatures::kHasSubquery, 0U);
  EXPECT_NE(f & StatementFeatures::kHasQualify, 0U);
  EXPECT_NE(f & StatementFeatures::kHasWindow, 0U);
}

TEST_F(SelectRewritesTest,
       ReduceGroupByFunctionalDependenciesRecursesIntoUnionCtes) {
  ASSERT_TRUE(
      engine_
          ->Execute(
              *ctx_,
              "CREATE TABLE fd_cust (cid INT64 PRIMARY KEY, cname STRING);")
          .HasValue());
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE fd_sales (cid INT64, amt INT64);")
          .HasValue());

  const std::string yt_plan = ExplainText(
      "WITH yt AS ("
      "  SELECT c.cid, c.cname, SUM(s.amt) AS total "
      "  FROM fd_cust c, fd_sales s WHERE c.cid = s.cid "
      "  GROUP BY c.cid, c.cname "
      "  UNION ALL "
      "  SELECT c.cid, c.cname, SUM(s.amt) AS total "
      "  FROM fd_cust c, fd_sales s WHERE c.cid = s.cid "
      "  GROUP BY c.cid, c.cname"
      ") SELECT cid, cname, total FROM yt");
  EXPECT_NE(yt_plan.find("rbo:simplify_aggregates"), std::string::npos)
      << yt_plan;
  EXPECT_NE(yt_plan.find("ANY_VALUE"), std::string::npos) << yt_plan;
}

TEST_F(SelectRewritesTest,
       FactorAndEnvelopeDisjunctiveWhereSynthesizesHullsAndEnvelopes) {
  ASSERT_TRUE(
      engine_->Execute(*ctx_, "CREATE TABLE env_b (bid INT64, tag INT64);")
          .HasValue());

  auto hull_stmt = ParseSelect(
      "SELECT id FROM items WHERE category = 10 OR category = 20 ORDER BY id");
  ASSERT_NE(hull_stmt, nullptr);
  EXPECT_TRUE(FactorAndEnvelopeDisjunctiveWhere(hull_stmt.get(), *ctx_));
  const std::string hull_where = hull_stmt->WhereClause()->ToString();
  EXPECT_NE(hull_where.find("items.category >= 10"), std::string::npos)
      << hull_where;
  EXPECT_NE(hull_where.find("items.category <= 20"), std::string::npos)
      << hull_where;

  auto join_env_stmt = ParseSelect(
      "SELECT items.id FROM items, env_b "
      "WHERE (items.price = 100 AND env_b.tag = 1) "
      "   OR (items.price = 200 AND env_b.tag = 2)");
  ASSERT_NE(join_env_stmt, nullptr);
  EXPECT_TRUE(FactorAndEnvelopeDisjunctiveWhere(join_env_stmt.get(), *ctx_));
  const std::string env_where = join_env_stmt->WhereClause()->ToString();
  EXPECT_NE(env_where.find("items.price >= 100"), std::string::npos)
      << env_where;
  EXPECT_NE(env_where.find("items.price <= 200"), std::string::npos)
      << env_where;

  // Trap 1 guard: a branch that omits `items` must not synthesize an envelope
  // or interval hull over `items` (even if `env_b` gets a valid hull because
  // `env_b.tag` appears in both branches).
  auto trap_stmt = ParseSelect(
      "SELECT items.id FROM items, env_b "
      "WHERE (items.price = 100 AND env_b.tag = 1) OR (env_b.tag = 2)");
  ASSERT_NE(trap_stmt, nullptr);
  FactorAndEnvelopeDisjunctiveWhere(trap_stmt.get(), *ctx_);
  const std::string trap_where = trap_stmt->WhereClause()->ToString();
  EXPECT_EQ(trap_where.find("items.price >="), std::string::npos) << trap_where;
  EXPECT_EQ(trap_where.find("items.price <="), std::string::npos) << trap_where;
}

TEST_F(SelectRewritesTest, DecorrelatesCorrelatedScalarAggregateOverCte) {
  for (const char* sql : {
           "CREATE TABLE cte_sales (cid INT64, grp INT64, amt DOUBLE);",
           "INSERT INTO cte_sales VALUES "
           "(1, 10, 100.0), (2, 10, 50.0), (3, 10, 30.0), "
           "(4, 20, 40.0), (5, 20, 40.0), "
           "(6, NULL, 999.0), (7, NULL, 1.0);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string cte_sql =
      "WITH totals AS ("
      "  SELECT cid, grp, SUM(amt) AS tot FROM cte_sales GROUP BY cid, grp"
      ") "
      "SELECT t1.cid FROM totals t1 "
      "WHERE t1.tot > ("
      "  SELECT AVG(t2.tot) * 1.2 FROM totals t2 WHERE t1.grp = t2.grp"
      ") ORDER BY t1.cid";
  auto res = engine_->Execute(*ctx_, cte_sql);
  ASSERT_TRUE(res.HasValue()) << engine_->LastError();
  std::vector<Row> rows;
  Row row;
  while (res.Value().Next(&row)) {
    rows.push_back(std::move(row));
    row = Row();
  }
  ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(int64_t{1}));

  auto explain = engine_->Execute(*ctx_, "EXPLAIN " + cte_sql);
  ASSERT_TRUE(explain.HasValue()) << engine_->LastError();
  std::string plan_text;
  while (explain.Value().Next(&row)) {
    if (row.Size() > 0) {
      plan_text.append(row[0].value.varchar_value);
      plan_text.push_back('\n');
    }
    row = Row();
  }
  EXPECT_NE(plan_text.find("rbo:apply_decorrelate"), std::string::npos)
      << plan_text;
  EXPECT_EQ(plan_text.find("SCALAR_SUBQUERY"), std::string::npos) << plan_text;
  EXPECT_NE(plan_text.find("SharedCteScan"), std::string::npos) << plan_text;
}

TEST_F(SelectRewritesTest,
       DecorrelatesDisjunctiveExistsGuardsUngroupedAggregate) {
  for (const char* sql : {
           "CREATE TABLE dex_o (k INT64);",
           "CREATE TABLE dex_a (k INT64);",
           "CREATE TABLE dex_b (k INT64);",
           "INSERT INTO dex_o VALUES (1), (2), (3), (NULL);",
           "INSERT INTO dex_a VALUES (1), (NULL);",
           "INSERT INTO dex_b VALUES (3);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  const std::string ok_sql =
      "SELECT o.k FROM dex_o o "
      "WHERE (EXISTS (SELECT * FROM dex_a a WHERE o.k = a.k) "
      "    OR EXISTS (SELECT * FROM dex_b b WHERE o.k = b.k)) "
      "ORDER BY o.k";
  auto ok_res = engine_->Execute(*ctx_, ok_sql);
  ASSERT_TRUE(ok_res.HasValue()) << engine_->LastError();
  std::vector<Row> ok_rows;
  Row row;
  while (ok_res.Value().Next(&row)) {
    ok_rows.push_back(std::move(row));
    row = Row();
  }
  ASSERT_EQ(ok_res.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(ok_rows.size(), 2U);
  EXPECT_EQ(ok_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(ok_rows[1][0], Value(int64_t{3}));

  // Ungrouped COUNT(*) in EXISTS always produces 1 row (EXISTS is always TRUE):
  // must NOT be rewritten into a key-union join.
  const std::string agg_sql =
      "SELECT o.k FROM dex_o o "
      "WHERE (EXISTS (SELECT COUNT(*) FROM dex_a a WHERE o.k = a.k AND 1 = 0) "
      "    OR EXISTS (SELECT COUNT(*) FROM dex_b b WHERE o.k = b.k AND 1 = 0))";
  auto agg_res = engine_->Execute(*ctx_, agg_sql);
  ASSERT_TRUE(agg_res.HasValue()) << engine_->LastError();
  size_t agg_count = 0;
  while (agg_res.Value().Next(&row)) {
    ++agg_count;
    row = Row();
  }
  ASSERT_EQ(agg_res.Value().GetStatus(), Status::kSuccess);
  EXPECT_EQ(agg_count, 4U);
}

TEST_F(SelectRewritesTest, DelimJoinUnnestsGroupedHavingExistsAndNotExists) {
  auto exec_dml = [&](const std::string& sql) {
    auto res = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(res.HasValue()) << engine_->LastError() << " for " << sql;
    Row row;
    while (res.Value().Next(&row)) {
      row = Row();
    }
    ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  };
  exec_dml("CREATE TABLE dj_o (k INT64);");
  exec_dml("CREATE TABLE dj_r (k INT64, g INT64, v INT64);");
  exec_dml("INSERT INTO dj_o VALUES (1), (2), (3), (NULL);");
  exec_dml(
      "INSERT INTO dj_r VALUES "
      "(1, 10, 5), (1, 10, 7), (1, 20, 1), "
      "(2, 10, 3), (2, 20, 4), (NULL, 10, 100);");
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginContext());

  auto run_ids = [&](const std::string& sql) {
    auto res = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(res.HasValue()) << engine_->LastError();
    std::vector<Value> out;
    if (res.HasValue()) {
      Row row;
      while (res.Value().Next(&row)) {
        out.push_back(row[0]);
        row = Row();
      }
      EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    return out;
  };
  auto explain_text = [&](const std::string& sql) {
    auto res = engine_->Execute(*ctx_, "EXPLAIN " + sql);
    EXPECT_TRUE(res.HasValue()) << engine_->LastError();
    std::string text;
    if (res.HasValue()) {
      Row row;
      while (res.Value().Next(&row)) {
        text += row[0].AsStringView();
        text.push_back('\n');
        row = Row();
      }
    }
    return text;
  };

  const std::string exists_sql =
      "SELECT o.k FROM dj_o o "
      "WHERE EXISTS (SELECT 1 FROM dj_r r WHERE r.k = o.k "
      "              GROUP BY r.g HAVING SUM(r.v) > 10) "
      "ORDER BY o.k NULLS LAST";
  const std::string exists_plan = explain_text(exists_sql);
  EXPECT_NE(exists_plan.find("Semi"), std::string::npos) << exists_plan;
  EXPECT_EQ(exists_plan.find("EXISTS"), std::string::npos) << exists_plan;
  const auto exists_rows = run_ids(exists_sql);
  ASSERT_EQ(exists_rows.size(), 1U);
  EXPECT_EQ(exists_rows[0], Value(int64_t{1}));

  const std::string not_exists_sql =
      "SELECT o.k FROM dj_o o "
      "WHERE NOT EXISTS (SELECT 1 FROM dj_r r WHERE r.k = o.k "
      "                  GROUP BY r.g HAVING SUM(r.v) > 10) "
      "ORDER BY o.k NULLS LAST";
  const std::string not_exists_plan = explain_text(not_exists_sql);
  EXPECT_NE(not_exists_plan.find("Anti"), std::string::npos) << not_exists_plan;
  const auto not_exists_rows = run_ids(not_exists_sql);
  ASSERT_EQ(not_exists_rows.size(), 3U);
  EXPECT_EQ(not_exists_rows[0], Value(int64_t{2}));
  EXPECT_EQ(not_exists_rows[1], Value(int64_t{3}));
  EXPECT_TRUE(not_exists_rows[2].IsNull());
}

TEST_F(SelectRewritesTest,
       MergeCompatibleUnionBranchesRespectsCacheReplayAndCollation) {
  for (const char* sql : {
           "CREATE TABLE r8_a (k INT64);",
           "INSERT INTO r8_a VALUES (1), (2);",
           "CREATE TABLE r8_ci (s STRING COLLATE 'und:ci');",
           "INSERT INTO r8_ci VALUES ('a');",
           "CREATE TABLE r8_f (x DOUBLE);",
           "INSERT INTO r8_f VALUES (0.0);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  auto run_vals = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Value> out;
    if (!r.HasValue()) {
      return out;
    }
    Row row;
    while (r.Value().Next(&row)) {
      out.push_back(row[0]);
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess);
    return out;
  };

  // Disjoint followed by identical literals must not replay merged plan.
  const std::string q_diff =
      "SELECT k FROM r8_a WHERE k = 1 UNION ALL SELECT k FROM r8_a WHERE k = 2";
  const std::string q_same =
      "SELECT k FROM r8_a WHERE k = 1 UNION ALL SELECT k FROM r8_a WHERE k = 1";
  const auto diff_rows = run_vals(q_diff);
  ASSERT_EQ(diff_rows.size(), 2U);
  const auto same_rows = run_vals(q_same);
  ASSERT_EQ(same_rows.size(), 2U);
  EXPECT_EQ(same_rows[0], Value(int64_t{1}));
  EXPECT_EQ(same_rows[1], Value(int64_t{1}));

  // Reverse order as well.
  const auto same_rows2 = run_vals(q_same);
  ASSERT_EQ(same_rows2.size(), 2U);
  const auto diff_rows2 = run_vals(q_diff);
  ASSERT_EQ(diff_rows2.size(), 2U);

  // Case-insensitive collation: 'a' and 'A' match the same row, not disjoint.
  const std::string q_ci =
      "SELECT s FROM r8_ci WHERE s = 'a' UNION ALL "
      "SELECT s FROM r8_ci WHERE s = 'A'";
  auto ci_parsed = ParseSelect(q_ci);
  ASSERT_NE(ci_parsed, nullptr);
  EXPECT_FALSE(MergeCompatibleUnionBranches(ci_parsed.get(), *ctx_));
  const auto ci_rows = run_vals(q_ci);
  ASSERT_EQ(ci_rows.size(), 2U);

  // -0.0 and 0.0 are equal in SQL, not disjoint.
  const std::string q_zero =
      "SELECT x FROM r8_f WHERE x = 0.0 UNION ALL "
      "SELECT x FROM r8_f WHERE x = -0.0";
  auto zero_parsed = ParseSelect(q_zero);
  ASSERT_NE(zero_parsed, nullptr);
  EXPECT_FALSE(MergeCompatibleUnionBranches(zero_parsed.get(), *ctx_));
  const auto zero_rows = run_vals(q_zero);
  ASSERT_EQ(zero_rows.size(), 2U);
}

TEST_F(SelectRewritesTest,
       ParenthesizedJoinDerivedNullProjectionAndSampledOuterPrefix) {
  for (const char* sql : {
           "CREATE TABLE p03_a (k INT64);",
           "CREATE TABLE p03_b (k INT64);",
           "CREATE TABLE p03_c (k INT64);",
           "CREATE TABLE p03_empty (k INT64);",
           "INSERT INTO p03_a VALUES (1), (2);",
           "INSERT INTO p03_b VALUES (1);",
           "INSERT INTO p03_c VALUES (1);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  auto run_rows = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (!r.HasValue()) {
      return out;
    }
    Row row;
    while (r.Value().Next(&row)) {
      out.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess);
    return out;
  };

  // R1: a LEFT JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k
  {
    const auto rows = run_rows(
        "SELECT p03_a.k, p03_b.k, p03_c.k "
        "FROM p03_a LEFT JOIN (p03_b JOIN p03_c ON p03_b.k = p03_c.k) "
        "ON p03_a.k = p03_b.k ORDER BY p03_a.k");
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{1}));
    EXPECT_EQ(rows[0][2], Value(int64_t{1}));
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
    EXPECT_TRUE(rows[1][1].IsNull());
    EXPECT_TRUE(rows[1][2].IsNull());
  }

  // R1 with empty right subtree.
  {
    const auto rows = run_rows(
        "SELECT p03_a.k, p03_b.k, p03_empty.k "
        "FROM p03_a LEFT JOIN (p03_b JOIN p03_empty ON p03_b.k = p03_empty.k) "
        "ON p03_a.k = p03_b.k ORDER BY p03_a.k");
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_TRUE(rows[0][1].IsNull());
    EXPECT_TRUE(rows[1][1].IsNull());
  }

  // R2: non-null-preserving projection on null-supplying side of LEFT JOIN.
  {
    const auto rows = run_rows(
        "SELECT p03_a.k, d.flag, d.nz "
        "FROM p03_a LEFT JOIN "
        "(SELECT k, 1 AS flag, COALESCE(k, 99) AS nz FROM p03_b) d "
        "ON p03_a.k = d.k ORDER BY p03_a.k");
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{1}));
    EXPECT_EQ(rows[0][2], Value(int64_t{1}));
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
    EXPECT_TRUE(rows[1][1].IsNull());
    EXPECT_TRUE(rows[1][2].IsNull());
  }

  // R2 flipped: RIGHT JOIN with non-null-preserving derived on left.
  {
    const auto rows = run_rows(
        "SELECT p03_a.k, d.flag "
        "FROM (SELECT k, 1 AS flag FROM p03_b) d RIGHT JOIN p03_a "
        "ON p03_a.k = d.k ORDER BY p03_a.k");
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][1], Value(int64_t{1}));
    EXPECT_TRUE(rows[1][1].IsNull());
  }

  // F1: sampled prefix of 2+ tables before LEFT JOIN.
  {
    const auto rows = run_rows(
        "SELECT p03_a.k, p03_b.k, p03_c.k "
        "FROM p03_a TABLESAMPLE SYSTEM (100 PERCENT) "
        "JOIN p03_b ON p03_a.k = p03_b.k "
        "LEFT JOIN p03_c ON p03_c.k = p03_a.k");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{1}));
    EXPECT_EQ(rows[0][2], Value(int64_t{1}));
  }

  // R1 Fingerprint must recursively include nested_sources (distinct subtrees
  // of the same size must not collide).
  {
    auto make_table = [](std::string name) {
      SelectSource s;
      s.table = std::move(name);
      return s;
    };
    SelectStatement s1;
    SelectStatement s2;
    SelectSource nested1;
    nested1.join_type = JoinType::kLeft;
    nested1.from_nested_join = true;
    nested1.nested_sources = {make_table("p03_b"), make_table("p03_c")};
    SelectSource nested2;
    nested2.join_type = JoinType::kLeft;
    nested2.from_nested_join = true;
    nested2.nested_sources = {make_table("p03_b"), make_table("p03_empty")};
    s1.SetSources({make_table("p03_a"), std::move(nested1)});
    s2.SetSources({make_table("p03_a"), std::move(nested2)});
    EXPECT_NE(s1.Fingerprint(), s2.Fingerprint());
  }
}

TEST_F(SelectRewritesTest,
       DecorrelationPreservesWindowOrderUnionQualifyAndProjectionSafety) {
  for (const char* sql : {
           "CREATE TABLE p04_a (k INT64);",
           "CREATE TABLE p04_b (k INT64);",
           "CREATE TABLE p04_d (k INT64);",
           "CREATE TABLE p04_n (k INT64);",
           "CREATE TABLE p04_e (k INT64);",
           "INSERT INTO p04_a VALUES (1), (2);",
           "INSERT INTO p04_b VALUES (1);",
           "INSERT INTO p04_d VALUES (2);",
           "INSERT INTO p04_n VALUES (1), (NULL);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  auto run_rows = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> out;
    if (!r.HasValue()) {
      return out;
    }
    Row row;
    while (r.Value().Next(&row)) {
      out.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess);
    return out;
  };

  // R3: WHERE EXISTS must filter BEFORE Window evaluation.
  {
    const auto rows = run_rows(
        "SELECT k, ROW_NUMBER() OVER(ORDER BY k DESC) AS rn "
        "FROM p04_a WHERE EXISTS (SELECT 1 FROM p04_b WHERE p04_b.k = "
        "p04_a.k)");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[0][1], Value(int64_t{1}));
  }

  // R4: EXISTS with UNION ALL must not drop second branch.
  {
    const auto rows = run_rows(
        "SELECT p04_a.k FROM p04_a WHERE EXISTS ("
        "  SELECT k FROM p04_b WHERE p04_b.k = p04_a.k "
        "  UNION ALL "
        "  SELECT k FROM p04_d WHERE p04_d.k = p04_a.k"
        ") ORDER BY p04_a.k");
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
  }

  // R5: EXISTS with QUALIFY must not drop QUALIFY filter.
  {
    const auto rows = run_rows(
        "SELECT p04_a.k FROM p04_a WHERE EXISTS ("
        "  SELECT k FROM p04_b WHERE p04_b.k = p04_a.k "
        "  QUALIFY ROW_NUMBER() OVER(ORDER BY k) = 2"
        ")");
    EXPECT_TRUE(rows.empty());
  }

  // Projection division-by-zero must not fire on rows rejected by EXISTS.
  {
    const auto rows = run_rows(
        "SELECT 1 / (k - 2) FROM p04_a "
        "WHERE EXISTS (SELECT 1 FROM p04_b WHERE p04_b.k = p04_a.k)");
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(double{-1.0}));
  }

  // Empty set & NOT IN with NULL.
  {
    const auto empty_rows = run_rows(
        "SELECT k FROM p04_a "
        "WHERE EXISTS (SELECT 1 FROM p04_e WHERE p04_e.k = p04_a.k)");
    EXPECT_TRUE(empty_rows.empty());

    const auto not_in_null =
        run_rows("SELECT k FROM p04_a WHERE k NOT IN (SELECT k FROM p04_n)");
    EXPECT_TRUE(not_in_null.empty());
  }
}

TEST_F(SelectRewritesTest, TableSamplePreservesGroupByAndHaving) {
  for (const char* sql : {
           "CREATE TABLE p05_a (k INT64);",
           "INSERT INTO p05_a VALUES (1), (2), (1);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);
  ctx_ = std::make_unique<TransactionContext>(db_->BeginReadOnlyContext());

  auto run_vals = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Value> out;
    if (!r.HasValue()) {
      return out;
    }
    Row row;
    while (r.Value().Next(&row)) {
      out.push_back(row[0]);
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess);
    return out;
  };

  // R6: GROUP BY + HAVING over TABLESAMPLE.
  const auto having_rows = run_vals(
      "SELECT k FROM p05_a TABLESAMPLE SYSTEM (100 PERCENT) "
      "GROUP BY k HAVING COUNT(*) > 1");
  ASSERT_EQ(having_rows.size(), 1U);
  EXPECT_EQ(having_rows[0], Value(int64_t{1}));

  // R6 without HAVING: duplicates must still be grouped.
  const auto grouped_rows = run_vals(
      "SELECT k FROM p05_a TABLESAMPLE SYSTEM (100 PERCENT) "
      "GROUP BY k ORDER BY k");
  ASSERT_EQ(grouped_rows.size(), 2U);
  EXPECT_EQ(grouped_rows[0], Value(int64_t{1}));
  EXPECT_EQ(grouped_rows[1], Value(int64_t{2}));

  // R6 with QUALIFY, DISTINCT ON, and WITH TIES.
  const auto qualify_rows = run_vals(
      "SELECT k FROM p05_a TABLESAMPLE SYSTEM (100 PERCENT) "
      "QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY k) = 1 ORDER BY k");
  ASSERT_EQ(qualify_rows.size(), 2U);
  EXPECT_EQ(qualify_rows[0], Value(int64_t{1}));
  EXPECT_EQ(qualify_rows[1], Value(int64_t{2}));

  const auto ties_rows = run_vals(
      "SELECT k FROM p05_a TABLESAMPLE SYSTEM (100 PERCENT) "
      "ORDER BY k LIMIT 1 WITH TIES");
  ASSERT_EQ(ties_rows.size(), 2U);
  EXPECT_EQ(ties_rows[0], Value(int64_t{1}));
  EXPECT_EQ(ties_rows[1], Value(int64_t{1}));

  const auto distinct_on_rows = run_vals(
      "SELECT DISTINCT ON (k) k FROM p05_a TABLESAMPLE SYSTEM (100 PERCENT) "
      "ORDER BY k");
  ASSERT_EQ(distinct_on_rows.size(), 2U);
  EXPECT_EQ(distinct_on_rows[0], Value(int64_t{1}));
  EXPECT_EQ(distinct_on_rows[1], Value(int64_t{2}));
}

TEST_F(SelectRewritesTest, P0RemainingE2ERegressions) {
  for (const char* sql : {
           "CREATE TABLE r7e_dim (id INT64 PRIMARY KEY);",
           "CREATE TABLE r7e_other (id INT64 PRIMARY KEY);",
           "CREATE TABLE r7e_fact (id INT64 NOT NULL REFERENCES r7e_dim(id));",
           "INSERT INTO r7e_dim VALUES (1);",
           "INSERT INTO r7e_fact VALUES (1);",
           "CREATE TABLE r7e_emp (id INT64 PRIMARY KEY, "
           "mgr INT64 NOT NULL REFERENCES r7e_emp(id));",
           "INSERT INTO r7e_emp VALUES (1, 1), (2, 1);",
           "CREATE TABLE f2e_a (k INT64);",
           "CREATE TABLE f2e_b (k INT64);",
           "CREATE TABLE f2e_c (k INT64);",
           "INSERT INTO f2e_a VALUES (1), (2);",
           "INSERT INTO f2e_b VALUES (1), (3);",
           "INSERT INTO f2e_c VALUES (2), (5);",
           "CREATE TABLE u1_a (k INT64);",
           "CREATE TABLE u1_b (k INT64);",
           "CREATE TABLE u1_c (k INT64);",
           "INSERT INTO u1_a VALUES (1), (2);",
           "INSERT INTO u1_b VALUES (1);",
           "INSERT INTO u1_c VALUES (1);",
           "CREATE TABLE mc_t (ci STRING COLLATE 'und:ci', bin STRING);",
           "CREATE INDEX idx_mc_t ON mc_t (ci, bin);",
           "INSERT INTO mc_t VALUES ('a', 'B'), ('A', 'a'), ('b', 'A');",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);

  auto run_i64 = [&](const char* sql) {
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto r = engine_->Execute(ro, sql);
    EXPECT_TRUE(r.HasValue()) << sql << ": " << engine_->LastError();
    std::vector<int64_t> out;
    if (!r.HasValue()) {
      return out;
    }
    Row row;
    while (r.Value().Next(&row)) {
      out.push_back(row[0].value.int_value);
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    return out;
  };

  // R7 SQL E2E: aliased empty table must not be eliminated via FK to dim.
  EXPECT_TRUE(run_i64("SELECT r7e_fact.id FROM r7e_fact "
                      "JOIN r7e_other AS r7e_dim ON r7e_fact.id = r7e_dim.id")
                  .empty());
  EXPECT_EQ(run_i64("SELECT r7e_fact.id FROM r7e_fact "
                    "JOIN r7e_dim AS d ON r7e_fact.id = d.id"),
            (std::vector<int64_t>{1}));
  // Self-join FK positive and negative (with extra predicate on parent).
  EXPECT_EQ(run_i64("SELECT e.id FROM r7e_emp e "
                    "JOIN r7e_emp m ON e.mgr = m.id ORDER BY e.id"),
            (std::vector<int64_t>{1, 2}));
  EXPECT_TRUE(run_i64("SELECT e.id FROM r7e_emp e "
                      "JOIN r7e_emp m ON e.mgr = m.id WHERE m.id = 99")
                  .empty());

  // Pure 3-way ternary predicate graph (no binary edges).
  EXPECT_EQ(run_i64("SELECT f2e_a.k FROM f2e_a, f2e_b, f2e_c "
                    "WHERE f2e_a.k + f2e_b.k = f2e_c.k ORDER BY f2e_a.k"),
            (std::vector<int64_t>{1, 2}));

  // R1 with USING on parenthesized right-hand inner join.
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto r = engine_->Execute(
        ro,
        "SELECT u1_a.k, u1_b.k, u1_c.k "
        "FROM u1_a LEFT JOIN (u1_b JOIN u1_c USING (k)) USING (k) "
        "ORDER BY u1_a.k");
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<std::tuple<int64_t, bool, bool>> rows;
    Row row;
    while (r.Value().Next(&row)) {
      rows.emplace_back(row[0].value.int_value, row[1].IsNull(),
                        row[2].IsNull());
      row = Row();
    }
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], std::make_tuple(1, false, false));
    EXPECT_EQ(rows[1], std::make_tuple(2, true, true));
  }

  // R8 plan cache hit-kind verification: value-dependent UNION ALL must not
  // replay a compiled plan across different literal values.
  {
    const auto q1 = run_i64(
        "SELECT k FROM u1_a WHERE k = 1 UNION ALL SELECT k FROM u1_a WHERE k = "
        "2");
    const uint64_t replays_before =
        PlanCacheStats().replays.load(std::memory_order_relaxed);
    const auto q2 = run_i64(
        "SELECT k FROM u1_a WHERE k = 1 UNION ALL SELECT k FROM u1_a WHERE k = "
        "1");
    const uint64_t replays_after =
        PlanCacheStats().replays.load(std::memory_order_relaxed);
    EXPECT_EQ(q1.size(), 2U);
    EXPECT_EQ(q2, (std::vector<int64_t>{1, 1}));
    EXPECT_EQ(replays_after, replays_before);
  }

  // Mixed collation per-key ordering (ci + binary).
  {
    TransactionContext ro = db_->BeginReadOnlyContext();
    auto r = engine_->Execute(
        ro, "SELECT ci, bin FROM mc_t ORDER BY ci ASC, bin ASC");
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<std::pair<std::string, std::string>> got;
    Row row;
    while (r.Value().Next(&row)) {
      got.emplace_back(row[0].value.varchar_value, row[1].value.varchar_value);
      row = Row();
    }
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(got.size(), 3U);
    // 'a' and 'A' tie under und:ci; binary tie-breaker puts 'B' (0x42) before
    // 'a' (0x61).
    EXPECT_EQ(got[0], (std::pair<std::string, std::string>{"a", "B"}));
    EXPECT_EQ(got[1], (std::pair<std::string, std::string>{"A", "a"}));
    EXPECT_EQ(got[2], (std::pair<std::string, std::string>{"b", "A"}));
  }
}

TEST_F(SelectRewritesTest, StaleIndexLookupRangeAndPostAnalyzeNanOrdering) {
  for (const char* sql : {
           "CREATE TABLE s2_l (k INT64, lo INT64, hi INT64);",
           "CREATE TABLE s2_r (k INT64, v INT64);",
           "CREATE INDEX idx_s2_r_kv ON s2_r (k, v);",
           "INSERT INTO s2_l VALUES (1, 10, 20), (2, 10, 20);",
           "INSERT INTO s2_r VALUES (1, 5), (1, 15), (1, 25), (2, 12);",
           "CREATE TABLE s2_d (x DOUBLE);",
           "CREATE INDEX idx_s2_d_x ON s2_d (x);",
           "INSERT INTO s2_d VALUES (1.0), (2.0), (3.0);",
           "ANALYZE s2_d;",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);

  // Same-transaction update makes idx_s2_r_kv stale; range residual must still
  // be enforced by hash fallback.
  {
    TransactionContext rw = db_->BeginContext();
    auto ins = engine_->Execute(rw, "INSERT INTO s2_r VALUES (1, 18), (1, 99)");
    ASSERT_TRUE(ins.HasValue()) << engine_->LastError();
    ins.Value().Drain();
    ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);

    auto q = engine_->Execute(
        rw,
        "SELECT s2_r.v FROM s2_l JOIN s2_r "
        "ON s2_l.k = s2_r.k AND s2_r.v >= s2_l.lo AND s2_r.v <= s2_l.hi "
        "ORDER BY s2_r.v");
    ASSERT_TRUE(q.HasValue()) << engine_->LastError();
    std::vector<int64_t> got;
    Row row;
    while (q.Value().Next(&row)) {
      got.push_back(row[0].value.int_value);
      row = Row();
    }
    ASSERT_EQ(q.Value().GetStatus(), Status::kSuccess);
    EXPECT_EQ(got, (std::vector<int64_t>{12, 15, 18}));
    ASSERT_EQ(rw.txn_.PreCommit(), Status::kSuccess);
  }

  // Insert NaN after ANALYZE on indexed DOUBLE column; ORDER BY must stay
  // sound.
  {
    TransactionContext rw = db_->BeginContext();
    auto ins =
        engine_->Execute(rw, "INSERT INTO s2_d VALUES (CAST('NaN' AS DOUBLE))");
    ASSERT_TRUE(ins.HasValue()) << engine_->LastError();
    ins.Value().Drain();
    ASSERT_EQ(ins.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(rw.txn_.PreCommit(), Status::kSuccess);

    TransactionContext ro = db_->BeginReadOnlyContext();
    auto q = engine_->Execute(ro, "SELECT x FROM s2_d ORDER BY x");
    ASSERT_TRUE(q.HasValue()) << engine_->LastError();
    std::vector<double> got;
    Row row;
    while (q.Value().Next(&row)) {
      got.push_back(row[0].value.double_value);
      row = Row();
    }
    ASSERT_EQ(q.Value().GetStatus(), Status::kSuccess);
    ASSERT_EQ(got.size(), 4U);
    EXPECT_TRUE(std::isnan(got[0]) || std::isnan(got[3]));
  }
}

TEST_F(SelectRewritesTest, MultiTableGroupedSelectPlansInUnifiedMemo) {
  for (const char* sql : {
           "CREATE TABLE m10_a (k INT64, v INT64);",
           "CREATE TABLE m10_b (k INT64, w INT64);",
           "INSERT INTO m10_a VALUES (1, 10), (1, 20), (2, 30);",
           "INSERT INTO m10_b VALUES (1, 5), (2, 7), (3, 9);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);

  TransactionContext ro = db_->BeginReadOnlyContext();
  auto r = engine_->Execute(ro,
                            "SELECT m10_a.k, COUNT(*), SUM(m10_a.v) "
                            "FROM m10_a JOIN m10_b ON m10_a.k = m10_b.k "
                            "GROUP BY m10_a.k");
  ASSERT_TRUE(r.HasValue()) << engine_->LastError();
  std::map<int64_t, std::pair<int64_t, int64_t>> got;
  Row row;
  while (r.Value().Next(&row)) {
    got[row[0].value.int_value] = {row[1].value.int_value,
                                   row[2].value.int_value};
    row = Row();
  }
  ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  ASSERT_EQ(got.size(), 2U);
  EXPECT_EQ(got[1], (std::pair<int64_t, int64_t>{2, 30}));
  EXPECT_EQ(got[2], (std::pair<int64_t, int64_t>{1, 30}));
}

TEST_F(SelectRewritesTest, SingleMemoGlobalAggExprKeysHavingOrderLimit) {
  for (const char* sql : {
           "CREATE TABLE sm10 (k INT64, v INT64);",
           "CREATE TABLE sm10_empty (k INT64, v INT64);",
           "INSERT INTO sm10 VALUES (1, 10), (1, 20), (2, 5), (3, 40), (4, "
           "50);",
       }) {
    auto r = engine_->Execute(*ctx_, sql);
    ASSERT_TRUE(r.HasValue()) << engine_->LastError();
    r.Value().Drain();
    ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx_->txn_.PreCommit(), Status::kSuccess);

  TransactionContext ro = db_->BeginReadOnlyContext();
  auto run_all = [&](const std::string& sql) {
    auto r = engine_->Execute(ro, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError();
    std::vector<Row> rows;
    if (!r.HasValue()) {
      return rows;
    }
    Row row;
    while (r.Value().Next(&row)) {
      rows.push_back(std::move(row));
      row = Row();
    }
    EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess);
    return rows;
  };
  auto explain_text = [&](const std::string& sql) {
    std::string out;
    for (const Row& row : run_all("EXPLAIN " + sql)) {
      out.append(row[0].AsStringView());
      out.push_back('\n');
    }
    return out;
  };

  // 1. Global aggregate on non-empty and empty tables in ONE Memo.
  const auto g_nonempty = run_all("SELECT COUNT(*), SUM(v) FROM sm10");
  ASSERT_EQ(g_nonempty.size(), 1U);
  EXPECT_EQ(g_nonempty[0][0].AsInt64(), 5);
  EXPECT_EQ(g_nonempty[0][1].AsInt64(), 125);

  const auto g_empty = run_all("SELECT COUNT(*), SUM(v) FROM sm10_empty");
  ASSERT_EQ(g_empty.size(), 1U);
  EXPECT_EQ(g_empty[0][0].AsInt64(), 0);
  EXPECT_TRUE(g_empty[0][1].IsNull());

  // 2. Expression group key + compound output + HAVING + ORDER BY + LIMIT +
  // OFFSET all inside ONE Cascades Memo (no GroupedPipeline fallback).
  const std::string q_expr =
      "SELECT k + 1 AS kp, SUM(v) + 10 AS sv FROM sm10 "
      "GROUP BY k + 1 HAVING SUM(v) >= 10 ORDER BY sv DESC LIMIT 2 OFFSET 1";
  const std::string plan = explain_text(q_expr);
  EXPECT_EQ(plan.find("GroupedPipeline (OOC)"), std::string::npos) << plan;
  EXPECT_NE(plan.find("op=reduce"), std::string::npos) << plan;
  const auto rows = run_all(q_expr);
  ASSERT_EQ(rows.size(), 2U);
  // Groups with SUM(v) >= 10: (k+1=5, sv=60), (k+1=4, sv=50), (k+1=2, sv=40).
  // LIMIT 2 OFFSET 1 -> (4, 50), (2, 40).
  EXPECT_EQ(rows[0][0].AsInt64(), 4);
  EXPECT_EQ(rows[0][1].AsInt64(), 50);
  EXPECT_EQ(rows[1][0].AsInt64(), 2);
  EXPECT_EQ(rows[1][1].AsInt64(), 40);
}

TEST_F(SelectRewritesTest,
       PushSharedCteRestrictionsGuardsRightFullJoinVolatilityAndErrors) {
  auto exec = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    if (!r.HasValue()) return std::vector<Row>{};
    auto qr = r.MoveValue();
    auto out = qr.Collect();
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  exec("CREATE TABLE psc_a (id INT64, x INT64)");
  exec("CREATE TABLE psc_b (id INT64)");
  exec("INSERT INTO psc_a VALUES (1, 10), (2, 20), (3, 0)");
  exec("INSERT INTO psc_b VALUES (1)");
  exec("ANALYZE psc_a");

  // Subsequent RIGHT JOIN makes c1 null-supplying: pushing `x IS NULL` would
  // delete (1, 10) and spuriously turn b=(1) into a NULL-extended row.
  const std::string rj_sql =
      "WITH c AS (SELECT id, x FROM psc_a) "
      "SELECT b.id FROM c AS c1 RIGHT JOIN psc_b AS b ON c1.id = b.id "
      "JOIN c AS c2 ON c2.id = b.id "
      "WHERE c1.x IS NULL AND c2.x = 10";
  auto rj_stmt = ParseSelect(rj_sql);
  ASSERT_NE(rj_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(rj_stmt.get(), *ctx_), 0U);
  EXPECT_TRUE(exec(rj_sql).empty());

  // Subsequent FULL JOIN is likewise rejected.
  auto fj_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psc_a) "
      "SELECT b.id FROM c AS c1 FULL JOIN psc_b AS b ON c1.id = b.id "
      "JOIN c AS c2 ON c2.id = b.id "
      "WHERE c1.x IS NULL AND c2.x = 10");
  ASSERT_NE(fj_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(fj_stmt.get(), *ctx_), 0U);

  // Volatile predicate must not be duplicated/pushed into shared CTE.
  auto vol_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psc_a) "
      "SELECT c1.id FROM c AS c1, c AS c2 "
      "WHERE c1.id = c2.id AND c1.x < RAND() AND c2.x = 10");
  ASSERT_NE(vol_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(vol_stmt.get(), *ctx_), 0U);

  // Potentially throwing predicate (division by zero on x = 0) must not be
  // pushed into the shared CTE.
  auto err_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psc_a) "
      "SELECT c1.id FROM c AS c1, c AS c2 "
      "WHERE c1.id = c2.id AND 10 / c1.x = 1 AND c2.x = 10");
  ASSERT_NE(err_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(err_stmt.get(), *ctx_), 0U);
}

TEST_F(SelectRewritesTest,
       PushSharedCteRestrictionsHardenedAliasesMultiTableOuterPruneAndLimit) {
  auto exec = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    if (!r.HasValue()) return std::vector<Row>{};
    auto qr = r.MoveValue();
    auto out = qr.Collect();
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  exec("CREATE TABLE psh_a (id INT64, k INT64, x INT64, pad INT64)");
  exec("CREATE TABLE psh_b (id INT64, y INT64, pad_b INT64)");
  exec(
      "INSERT INTO psh_a VALUES "
      "(1, 10, 1, 99), (2, 10, 2, 98), (3, 20, 3, 97), (4, 20, 4, 96), "
      "(5, 30, 5, 95)");
  exec("INSERT INTO psh_b VALUES (1, 100, 50), (2, 200, 60), (3, 300, 70)");
  exec("ANALYZE psh_a");
  exec("ANALYZE psh_b");

  // 1. Multi-table CTE + output column alias reverse-mapping.
  const std::string mt_sql =
      "WITH c AS ("
      "  SELECT a.id AS cid, a.x AS ax, b.y AS by_col, a.pad AS apad "
      "  FROM psh_a a JOIN psh_b b ON a.id = b.id"
      ") SELECT c1.cid, c2.by_col FROM c c1 JOIN c c2 ON c1.cid = c2.cid "
      "WHERE c1.ax = 1 AND c2.ax = 2";
  auto mt_stmt = ParseSelect(mt_sql);
  ASSERT_NE(mt_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(mt_stmt.get(), *ctx_), 1U);
  const auto& mt_body = *mt_stmt->WithQueries().at("c");
  ASSERT_NE(mt_body.WhereClause(), nullptr);
  const std::string mt_where = mt_body.WhereClause()->ToString();
  EXPECT_NE(mt_where.find("a.x"), std::string::npos) << mt_where;
  // `apad` is unused and pruned from the CTE select list.
  EXPECT_EQ(mt_body.SelectList().size(), 3U);

  // 2. Unconstrained ref site blocks restriction pushdown.
  auto unconst_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a) "
      "SELECT c1.id FROM c c1 JOIN c c2 ON c1.id = c2.id WHERE c1.x = 1");
  ASSERT_NE(unconst_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(unconst_stmt.get(), *ctx_), 0U);

  // 3. GROUP BY key-only pushdown (non-key aggregate rejected).
  auto gb_ok = ParseSelect(
      "WITH c AS (SELECT k AS grp, SUM(x) AS sx FROM psh_a GROUP BY k) "
      "SELECT c1.grp, c2.sx FROM c c1 JOIN c c2 ON c1.grp = c2.grp "
      "WHERE c1.grp = 10 AND c2.grp = 20");
  ASSERT_NE(gb_ok, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(gb_ok.get(), *ctx_), 1U);
  ASSERT_NE(gb_ok->WithQueries().at("c")->WhereClause(), nullptr);
  auto gb_bad = ParseSelect(
      "WITH c AS (SELECT k AS grp, SUM(x) AS sx FROM psh_a GROUP BY k) "
      "SELECT c1.grp, c2.sx FROM c c1 JOIN c c2 ON c1.grp = c2.grp "
      "WHERE c1.sx = 3 AND c2.sx = 7");
  ASSERT_NE(gb_bad, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(gb_bad.get(), *ctx_), 0U);

  // 4. LEFT JOIN preserved side (WHERE) + null-supplying side (ON only).
  const std::string lj_sql =
      "WITH c AS (SELECT id, x FROM psh_a) "
      "SELECT c1.id, c2.id FROM c c1 LEFT JOIN c c2 ON c1.id = c2.id AND c2.x "
      "= 2 "
      "WHERE c1.x = 1";
  auto lj_stmt = ParseSelect(lj_sql);
  ASSERT_NE(lj_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(lj_stmt.get(), *ctx_), 1U);
  ASSERT_NE(lj_stmt->WithQueries().at("c")->WhereClause(), nullptr);
  const std::vector<Row> lj_rows = exec(lj_sql);
  ASSERT_EQ(lj_rows.size(), 1U);
  EXPECT_EQ(lj_rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(lj_rows[0][1].IsNull());

  // 5. RIGHT JOIN preserved right side pushes WHERE; null-supplying left
  // ignores WHERE.
  const std::string rj_ok_sql =
      "WITH c AS (SELECT id, x FROM psh_a) "
      "SELECT c2.id FROM psh_b b RIGHT JOIN c c2 ON b.id = c2.id "
      "JOIN c c1 ON c1.id = c2.id "
      "WHERE c2.x = 4 AND c1.x = 4";
  auto rj_ok = ParseSelect(rj_ok_sql);
  ASSERT_NE(rj_ok, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(rj_ok.get(), *ctx_), 1U);
  ASSERT_NE(rj_ok->WithQueries().at("c")->WhereClause(), nullptr);
  const std::vector<Row> rj_rows = exec(rj_ok_sql);
  ASSERT_EQ(rj_rows.size(), 1U);
  EXPECT_EQ(rj_rows[0][0], Value(int64_t{4}));

  // 6. Derived/subquery/SetOp ref collection pushes OR envelope across all
  // sites.
  auto sub_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a) "
      "SELECT d.id FROM (SELECT id FROM c c1 WHERE c1.x = 1) d "
      "WHERE EXISTS (SELECT 1 FROM c c2 WHERE c2.id = d.id AND c2.x = 2)");
  ASSERT_NE(sub_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(sub_stmt.get(), *ctx_), 1U);
  ASSERT_NE(sub_stmt->WithQueries().at("c")->WhereClause(), nullptr);

  auto setop_stmt = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a) "
      "SELECT c1.id FROM c c1 WHERE c1.x = 1 "
      "UNION ALL "
      "SELECT c2.id FROM c c2 WHERE c2.x = 3");
  ASSERT_NE(setop_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(setop_stmt.get(), *ctx_), 1U);
  ASSERT_NE(setop_stmt->WithQueries().at("c")->WhereClause(), nullptr);

  // 7. 0-column unused pruning preserves row count via a single constant item.
  const std::string zero_col_sql =
      "WITH c AS (SELECT id, x, pad FROM psh_a) "
      "SELECT COUNT(*) FROM c c1 JOIN c c2 ON TRUE";
  auto zc_stmt = ParseSelect(zero_col_sql);
  ASSERT_NE(zc_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(zc_stmt.get(), *ctx_), 1U);
  EXPECT_EQ(zc_stmt->WithQueries().at("c")->SelectList().size(), 1U);
  EXPECT_EQ(exec(zero_col_sql), std::vector<Row>({Row({Value(int64_t{25})})}));

  // 8. max(limit + offset) pushdown across SetOp branches with compatible ORDER
  // BY.
  auto lim_ok = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a ORDER BY id) "
      "(SELECT id FROM c ORDER BY id LIMIT 1 OFFSET 1) "
      "UNION ALL "
      "(SELECT id FROM c ORDER BY id LIMIT 2 OFFSET 1)");
  ASSERT_NE(lim_ok, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(lim_ok.get(), *ctx_), 1U);
  EXPECT_TRUE(lim_ok->WithQueries().at("c")->HasLimit());
  EXPECT_EQ(lim_ok->WithQueries().at("c")->Limit(), 3U);

  // Blocked when an outer WHERE exists or ORDER BY is incompatible.
  auto lim_where = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a ORDER BY id) "
      "(SELECT id FROM c WHERE x = 1 ORDER BY id LIMIT 1) "
      "UNION ALL "
      "(SELECT id FROM c ORDER BY id LIMIT 2)");
  ASSERT_NE(lim_where, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(lim_where.get(), *ctx_), 0U);
  EXPECT_FALSE(lim_where->WithQueries().at("c")->HasLimit());

  auto lim_ord = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a ORDER BY id) "
      "(SELECT id FROM c ORDER BY x LIMIT 1) "
      "UNION ALL "
      "(SELECT id FROM c ORDER BY id LIMIT 2)");
  ASSERT_NE(lim_ord, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(lim_ord.get(), *ctx_), 0U);
  EXPECT_FALSE(lim_ord->WithQueries().at("c")->HasLimit());

  // 9. Non-shadowing nested WITH inside derived source blocks pushdown,
  // pruning, and limit pushdown.
  auto nw_stmt = ParseSelect(
      "WITH c AS (SELECT id, x, pad FROM psh_a) "
      "SELECT c1.id FROM c c1 "
      "JOIN (WITH d AS (SELECT id, pad FROM c) SELECT id FROM d) sub "
      "  ON c1.id = sub.id "
      "JOIN c c2 ON c1.id = c2.id "
      "WHERE c1.x = 1 AND c2.x = 2");
  ASSERT_NE(nw_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(nw_stmt.get(), *ctx_), 0U);
  EXPECT_EQ(nw_stmt->WithQueries().at("c")->WhereClause(), nullptr);
  EXPECT_EQ(nw_stmt->WithQueries().at("c")->SelectList().size(), 3U);

  auto nw2_stmt = ParseSelect(
      "WITH c AS (SELECT id, x, pad FROM psh_a) "
      "SELECT c1.id FROM c c1 "
      "JOIN (WITH d AS (WITH e AS (SELECT id, pad FROM c) SELECT id FROM e) "
      "      SELECT id FROM d) sub ON c1.id = sub.id "
      "JOIN c c2 ON c1.id = c2.id "
      "WHERE c1.x = 1 AND c2.x = 2");
  ASSERT_NE(nw2_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(nw2_stmt.get(), *ctx_), 0U);
  EXPECT_EQ(nw2_stmt->WithQueries().at("c")->WhereClause(), nullptr);
  EXPECT_EQ(nw2_stmt->WithQueries().at("c")->SelectList().size(), 3U);

  // 10. Grouped SetOp with non-shadowing clause subquery blocks pushdown.
  auto gso_stmt = ParseSelect(
      "WITH c AS (SELECT id, x, pad FROM psh_a) "
      "(SELECT c1.id FROM c c1 WHERE c1.x = 1 "
      " UNION ALL "
      " SELECT c2.id FROM c c2 WHERE c2.x = 2) "
      "ORDER BY (SELECT MAX(c3.pad) FROM c c3)");
  ASSERT_NE(gso_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(gso_stmt.get(), *ctx_), 0U);
  EXPECT_EQ(gso_stmt->WithQueries().at("c")->WhereClause(), nullptr);
  EXPECT_EQ(gso_stmt->WithQueries().at("c")->SelectList().size(), 3U);

  // 11. Parenthesized nested_sources RHS join blocks pushdown and pruning.
  auto ns_stmt = ParseSelect(
      "WITH c AS (SELECT id, x, pad FROM psh_a) "
      "SELECT c1.id FROM c c1 WHERE c1.x = 1 "
      "UNION ALL "
      "SELECT c2.id FROM c c2 WHERE c2.x = 2 "
      "UNION ALL "
      "SELECT b.id FROM psh_b b "
      "JOIN (c c3 JOIN psh_b b2 ON c3.pad = b2.id) ON b.id = b2.id");
  ASSERT_NE(ns_stmt, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(ns_stmt.get(), *ctx_), 0U);
  EXPECT_EQ(ns_stmt->WithQueries().at("c")->WhereClause(), nullptr);
  EXPECT_EQ(ns_stmt->WithQueries().at("c")->SelectList().size(), 3U);

  // 12. try_push_max_limit rejects scalar COUNT(*), GROUP BY ALL, and
  // SELECT-alias-shadowed ORDER BY.
  const std::string cnt_lim_sql =
      "WITH c AS (SELECT id, x FROM psh_a) "
      "(SELECT COUNT(*) FROM c LIMIT 1) "
      "UNION ALL "
      "(SELECT COUNT(*) FROM c LIMIT 2)";
  auto cnt_lim = ParseSelect(cnt_lim_sql);
  ASSERT_NE(cnt_lim, nullptr);
  size_t cnt_restricted = 0;
  (void)PushSharedCteRestrictions(cnt_lim.get(), *ctx_, &cnt_restricted);
  EXPECT_EQ(cnt_restricted, 0U);
  EXPECT_FALSE(cnt_lim->WithQueries().at("c")->HasLimit());
  const std::vector<Row> cnt_rows = exec(cnt_lim_sql);
  ASSERT_EQ(cnt_rows.size(), 2U);
  EXPECT_EQ(cnt_rows[0][0], Value(int64_t{5}));
  EXPECT_EQ(cnt_rows[1][0], Value(int64_t{5}));

  auto gba_lim = ParseSelect(
      "WITH c AS (SELECT id, x FROM psh_a) "
      "(SELECT id, x FROM c GROUP BY ALL LIMIT 1) "
      "UNION ALL "
      "(SELECT id, x FROM c GROUP BY ALL LIMIT 2)");
  ASSERT_NE(gba_lim, nullptr);
  EXPECT_FALSE(gba_lim->WithQueries().at("c")->HasLimit());
  (void)PushSharedCteRestrictions(gba_lim.get(), *ctx_);
  EXPECT_FALSE(gba_lim->WithQueries().at("c")->HasLimit());

  exec("CREATE TABLE psh_ord (id INT64, x INT64)");
  exec("INSERT INTO psh_ord VALUES (1, 100), (2, 10)");
  exec("ANALYZE psh_ord");
  const std::string alias_ord_sql =
      "WITH c AS (SELECT id, x FROM psh_ord ORDER BY id) "
      "(SELECT x AS id FROM c ORDER BY id LIMIT 1) "
      "UNION ALL "
      "(SELECT x AS id FROM c ORDER BY id LIMIT 1)";
  auto alias_ord = ParseSelect(alias_ord_sql);
  ASSERT_NE(alias_ord, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(alias_ord.get(), *ctx_), 0U);
  EXPECT_FALSE(alias_ord->WithQueries().at("c")->HasLimit());
  const std::vector<Row> ord_rows = exec(alias_ord_sql);
  ASSERT_EQ(ord_rows.size(), 2U);
  EXPECT_EQ(ord_rows[0][0], Value(int64_t{10}));
  EXPECT_EQ(ord_rows[1][0], Value(int64_t{10}));

  // 13. try_prune_unused_columns rejects GROUP BY ALL.
  exec("CREATE TABLE psh_gba (id INT64, x INT64)");
  exec("INSERT INTO psh_gba VALUES (1, 10), (1, 20)");
  const std::string gba_prune_sql =
      "WITH c AS (SELECT id, x FROM psh_gba GROUP BY ALL) "
      "SELECT COUNT(*) FROM c c1 JOIN c c2 ON c1.id = c2.id";
  auto gba_prune = ParseSelect(gba_prune_sql);
  ASSERT_NE(gba_prune, nullptr);
  EXPECT_EQ(PushSharedCteRestrictions(gba_prune.get(), *ctx_), 0U);
  EXPECT_EQ(gba_prune->WithQueries().at("c")->SelectList().size(), 2U);
  EXPECT_EQ(exec(gba_prune_sql), std::vector<Row>({Row({Value(int64_t{4})})}));
}

TEST_F(SelectRewritesTest, ExactParametersMatchDistinguishesMetadataTags) {
  // 6. Exact-only parameter matching must distinguish type and metadata tags
  // that Value::operator== folds together.
  using plan_cache_detail::ExactParametersMatch;
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  EXPECT_TRUE(ExactParametersMatch({Value(int64_t{1})}, {Value(int64_t{1})}));
  EXPECT_FALSE(ExactParametersMatch({Value(int64_t{1})}, {Value(1.0)}));
  EXPECT_FALSE(ExactParametersMatch({Value(int64_t{1})},
                                    {Value(int64_t{1}).WithUnsigned()}));
  EXPECT_FALSE(ExactParametersMatch({Value(0.0)}, {Value(-0.0)}));
  EXPECT_TRUE(ExactParametersMatch({Value(-0.0)}, {Value(-0.0)}));
  EXPECT_TRUE(ExactParametersMatch({Value(qnan)}, {Value(-qnan)}));
  EXPECT_FALSE(ExactParametersMatch({Value(qnan)}, {Value(0.0)}));
  EXPECT_FALSE(
      ExactParametersMatch({Value::Numeric(Numeric128::FromRaw(0, 10, 1))},
                           {Value::Numeric(Numeric128::FromRaw(0, 100, 2))}));
  EXPECT_TRUE(
      ExactParametersMatch({Value::Numeric(Numeric128::FromRaw(0, 10, 1))},
                           {Value::Numeric(Numeric128::FromRaw(0, 10, 1))}));
  EXPECT_FALSE(ExactParametersMatch(
      {Value(int64_t{1})}, {Value::Numeric(Numeric128::FromRaw(0, 1, 0))}));
  EXPECT_FALSE(ExactParametersMatch(
      {Value(std::string("a"))}, {Value(std::string("a")).WithCollation(2)}));
  EXPECT_FALSE(ExactParametersMatch({Value(std::string("{}"))},
                                    {Value(std::string("{}")).WithJson()}));
  EXPECT_FALSE(ExactParametersMatch(
      {Value(std::string("0-0 0 0:0:1"))},
      {Value::Interval(IntervalValue{.nanos = 1'000'000'000})}));
  const std::string vec_bytes(4, '\0');
  EXPECT_FALSE(ExactParametersMatch({Value::Bytes(vec_bytes)},
                                    {Value::VectorFromPayload(vec_bytes)}));
  EXPECT_FALSE(ExactParametersMatch({Value(int64_t{1})}, {}));
}

TEST_F(SelectRewritesTest,
       GlobalAggregateEntersSingleMemoAndSameColumnAliasKeepsTopN) {
  auto exec = [&](const std::string& sql) {
    auto r = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(r.HasValue()) << engine_->LastError() << " for " << sql;
    if (!r.HasValue()) return std::vector<Row>{};
    auto qr = r.MoveValue();
    auto out = qr.Collect();
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    return out;
  };
  auto explain = [&](const std::string& sql) {
    std::string text;
    for (const Row& r : exec("EXPLAIN " + sql)) {
      text += r[0].AsString();
      text += '\n';
    }
    return text;
  };
  exec("CREATE TABLE ga_t (a INT64, b INT64)");
  exec("CREATE TABLE ga_empty (a INT64, b INT64)");
  exec("INSERT INTO ga_t VALUES (3, 30), (1, 10), (2, 20), (4, 40)");

  const std::string ga_plan = explain("SELECT SUM(b) + 1, COUNT(*) FROM ga_t");
  EXPECT_EQ(ga_plan.find("GroupedPipeline (OOC)"), std::string::npos)
      << ga_plan;
  const auto ga_rows = exec("SELECT SUM(b) + 1, COUNT(*) FROM ga_t");
  ASSERT_EQ(ga_rows.size(), 1U);
  EXPECT_EQ(ga_rows[0][0], Value(int64_t{101}));
  EXPECT_EQ(ga_rows[0][1], Value(int64_t{4}));

  const auto empty_rows = exec("SELECT COUNT(*), SUM(b) FROM ga_empty");
  ASSERT_EQ(empty_rows.size(), 1U);
  EXPECT_EQ(empty_rows[0][0], Value(int64_t{0}));
  EXPECT_TRUE(empty_rows[0][1].IsNull());

  EXPECT_TRUE(exec("SELECT COUNT(*) FROM ga_t HAVING COUNT(*) > 10").empty());

  const std::string topn_plan =
      explain("SELECT ga_t.a AS a FROM ga_t ORDER BY a LIMIT 2");
  EXPECT_NE(topn_plan.find("TopN"), std::string::npos) << topn_plan;
  const auto topn_rows =
      exec("SELECT ga_t.a AS a FROM ga_t ORDER BY a LIMIT 2");
  ASSERT_EQ(topn_rows.size(), 2U);
  EXPECT_EQ(topn_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(topn_rows[1][0], Value(int64_t{2}));
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

TEST_F(SelectRewritesTest, FlattenGroupedDerivedKeepsRaisingInnerPredicates) {
  for (const char* sql : {
           "SELECT id FROM (SELECT id FROM items WHERE 1 / (id - 1) = 2) q "
           "WHERE FALSE",
           "SELECT id FROM (SELECT id FROM items WHERE 1 / (id - 1) = 2) q "
           "WHERE id = 2",
           "SELECT id, COUNT(*) FROM (SELECT id FROM items "
           "WHERE 1 / (id - 1) = 2) q WHERE id = 2 GROUP BY id",
           "SELECT q.id FROM (SELECT i.id FROM items i JOIN items j "
           "ON i.id = j.id AND 1 / (j.id - 1) = 2) q WHERE q.id = 2",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);

    const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);

    EXPECT_FALSE(flattened);
    ASSERT_EQ(stmt->Sources().size(), 1U);
    EXPECT_NE(stmt->Sources()[0].query, nullptr);
  }

  auto safe = ParseSelect(
      "SELECT id FROM (SELECT id FROM items WHERE id > 1) q "
      "WHERE id < 100");
  ASSERT_NE(safe, nullptr);

  const bool flattened = FlattenDerivedSources(safe.get(), *ctx_);

  EXPECT_TRUE(flattened);
  EXPECT_EQ(safe->Sources()[0].query, nullptr);
  const Expression& where = safe->WhereClause();
  ASSERT_NE(where, nullptr);
  ASSERT_EQ(where->Type(), TypeTag::kBinaryExp);
  const auto& conj = where->AsBinaryExpression();
  ASSERT_EQ(conj.Op(), BinaryOperation::kAnd);
  ASSERT_EQ(conj.Left()->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(conj.Left()->AsBinaryExpression().Op(),
            BinaryOperation::kGreaterThan);
}

TEST_F(SelectRewritesTest, FlattenDerivedJoinSourceKeepsRaisingPredicates) {
  for (const char* sql : {
           // Raising inner WHERE moved into a LEFT JOIN ON.
           "SELECT t.id, d.id FROM items t LEFT JOIN "
           "(SELECT id FROM items WHERE 1 / (id - 1) = 2) d ON t.id = d.id",
           // Safe inner WHERE, raising outer-join ON.
           "SELECT t.id, d.id FROM items t LEFT JOIN "
           "(SELECT id FROM items WHERE id > 1) d "
           "ON t.id = d.id AND 1 / (d.id - 1) = 1",
           // Raising inner WHERE lifted above an INNER JOIN.
           "SELECT t.id FROM items t JOIN "
           "(SELECT id FROM items WHERE 1 / (id - 1) = 2) d ON t.id = d.id",
           // Safe inner WHERE on the preserved side, raising ON.
           "SELECT d.id FROM (SELECT id FROM items WHERE id > 1) d "
           "LEFT JOIN items t ON d.id = t.id AND 1 / (d.id - 1) = 1",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);
    ASSERT_EQ(stmt->Sources().size(), 2U);

    const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);

    EXPECT_FALSE(flattened);
    EXPECT_TRUE(stmt->Sources()[0].query != nullptr ||
                stmt->Sources()[1].query != nullptr);
  }

  auto safe = ParseSelect(
      "SELECT t.id, d.id FROM items t LEFT JOIN "
      "(SELECT id FROM items WHERE id > 1) d ON t.id = d.id");
  ASSERT_NE(safe, nullptr);

  const bool flattened = FlattenDerivedSources(safe.get(), *ctx_);

  EXPECT_TRUE(flattened);
  ASSERT_EQ(safe->Sources().size(), 2U);
  EXPECT_EQ(safe->Sources()[1].query, nullptr);
  const Expression& on = safe->Sources()[1].join_condition;
  ASSERT_NE(on, nullptr);
  ASSERT_EQ(on->Type(), TypeTag::kBinaryExp);
  ASSERT_EQ(on->AsBinaryExpression().Op(), BinaryOperation::kAnd);
  const Expression& first = on->AsBinaryExpression().Left();
  ASSERT_EQ(first->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(first->AsBinaryExpression().Op(), BinaryOperation::kGreaterThan);
}

TEST_F(SelectRewritesTest, UnionBranchRestrictionRefusesThrowingOperandTypes) {
  SqlEngine engine(*db_);
  for (const char* ddl :
       {"CREATE TABLE bt1 (k INT64, i INT64, j INT64, s STRING, d DATE);",
        "CREATE TABLE bt2 (k INT64, i INT64, j INT64, s STRING, d DATE);"}) {
    auto res = engine.Execute(*ctx_, ddl);
    ASSERT_TRUE(res.HasValue()) << ddl;
    res.Value().Drain();
  }
  const auto pushes = [&](const std::string& item) -> size_t {
    const std::string sql = "WITH u AS (SELECT k, " + item +
                            " AS x FROM bt1 UNION ALL SELECT k, " + item +
                            " AS x FROM bt2) SELECT a.x FROM u a, u b "
                            "WHERE a.k = b.k AND a.k = 1 AND b.k = 2";
    auto stmt = ParseSelect(sql);
    EXPECT_NE(stmt, nullptr) << sql;
    return stmt ? PushSharedCteRestrictions(stmt.get(), *ctx_) : 0U;
  };

  const size_t same_type = pushes("(i = j)");
  const size_t same_coalesce = pushes("COALESCE(i, j)");

  EXPECT_EQ(same_type, 1U);
  EXPECT_EQ(same_coalesce, 1U);
  // Each item raises on some row (type mismatch, non-BOOL operand, no common
  // supertype), so pruning rows with `k = 1 OR k = 2` would hide the error.
  for (const char* item : {
           "(i = s)",
           "(d < s)",
           "i IN ('a', 'b')",
           "NOT i",
           "(i AND TRUE)",
           "((k = 1) OR (i = s))",
           "CASE WHEN k = 1 THEN d ELSE s END",
           "COALESCE(i, s)",
       }) {
    EXPECT_EQ(pushes(item), 0U) << item;
  }
}

TEST_F(SelectRewritesTest, GroupedUnionRestrictionRefusesOrderedBody) {
  SqlEngine engine(*db_);
  for (const char* ddl : {"CREATE TABLE ob1 (k INT64, v INT64);",
                          "CREATE TABLE ob2 (k INT64, v INT64);"}) {
    auto res = engine.Execute(*ctx_, ddl);
    ASSERT_TRUE(res.HasValue()) << ddl;
    res.Value().Drain();
  }
  const auto pushes = [&](const std::string& order_by) -> size_t {
    const std::string sql =
        "WITH c AS (SELECT u.k, MAX(u.v) AS m FROM (SELECT k, v FROM ob1 "
        "UNION ALL SELECT k, v FROM ob2) u GROUP BY u.k" +
        order_by +
        ") SELECT a.m FROM c a, c b WHERE a.k = b.k AND a.k = 1 AND b.k = 2";
    auto stmt = ParseSelect(sql);
    EXPECT_NE(stmt, nullptr) << sql;
    return stmt ? PushSharedCteRestrictions(stmt.get(), *ctx_) : 0U;
  };

  const size_t unordered = pushes("");
  const size_t raising_order = pushes(" ORDER BY 1 / MAX(u.v)");
  const size_t volatile_order = pushes(" ORDER BY RAND()");

  EXPECT_EQ(unordered, 1U);
  EXPECT_EQ(raising_order, 0U);
  EXPECT_EQ(volatile_order, 0U);
}

TEST_F(SelectRewritesTest, UnionBranchRestrictionRefusesFallibleSetOpCoercion) {
  SqlEngine engine(*db_);
  for (const char* ddl :
       {"CREATE TABLE sc1 (k INT64, i INT64, d DATE, s STRING);",
        "CREATE TABLE sc2 (k INT64, f DOUBLE, s STRING, ts TIMESTAMP);"}) {
    auto res = engine.Execute(*ctx_, ddl);
    ASSERT_TRUE(res.HasValue()) << ddl;
    res.Value().Drain();
  }
  const auto pushes = [&](const std::string& b1, const std::string& b2) {
    const std::string sql = "WITH u AS (SELECT k, " + b1 +
                            " AS x FROM sc1 UNION ALL SELECT k, " + b2 +
                            " AS x FROM sc2) SELECT a.k FROM u a, u b "
                            "WHERE a.k = b.k AND a.k = 1 AND b.k = 2";
    auto stmt = ParseSelect(sql);
    EXPECT_NE(stmt, nullptr) << sql;
    return stmt ? PushSharedCteRestrictions(stmt.get(), *ctx_) : size_t{0};
  };

  const size_t same_type = pushes("s", "s");
  const size_t widened = pushes("i", "f");
  const size_t null_branch = pushes("NULL", "ts");

  EXPECT_EQ(same_type, 1U);
  EXPECT_EQ(widened, 1U);
  EXPECT_EQ(null_branch, 1U);
  // STRING -> DATE/TIMESTAMP parsing (and every other mixed pair) can fail on
  // a pruned row, even though only `k` is restricted.
  EXPECT_EQ(pushes("d", "s"), 0U);
  EXPECT_EQ(pushes("s", "ts"), 0U);
  EXPECT_EQ(pushes("i", "s"), 0U);
}

TEST_F(SelectRewritesTest, FlattenDerivedKeepsRaisingOuterWhereSeparate) {
  for (const char* sql : {
           "SELECT * FROM (SELECT id, name FROM items WHERE id = 1) q "
           "WHERE CAST(q.name AS INT64) = 42",
           "SELECT id FROM (SELECT id, name FROM items WHERE id = 1) q "
           "WHERE CAST(q.name AS INT64) = 42",
           "SELECT q.id FROM (SELECT id, name FROM items WHERE id = 1) q, "
           "items i WHERE CAST(q.name AS INT64) = i.id",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);

    const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);

    EXPECT_FALSE(flattened);
    EXPECT_NE(stmt->Sources()[0].query, nullptr);
  }

  for (const char* sql : {
           "SELECT id FROM (SELECT id, name FROM items WHERE id = 1) q "
           "WHERE q.name = 'a'",
           "SELECT * FROM (SELECT id, name FROM items WHERE id = 1) q "
           "WHERE q.name = 'a'",
       }) {
    SCOPED_TRACE(sql);
    auto stmt = ParseSelect(sql);
    ASSERT_NE(stmt, nullptr);

    const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);

    EXPECT_TRUE(flattened);
    EXPECT_EQ(stmt->Sources()[0].query, nullptr);
  }
}

TEST_F(SelectRewritesTest, FlattenDerivedJoinSourceTypesDerivedSiblingOutputs) {
  auto stmt = ParseSelect(
      "SELECT a.id, b.s FROM (SELECT id, category FROM items WHERE price >= 2) "
      "a JOIN (SELECT category, SUM(price) AS s FROM items GROUP BY category) "
      "b ON a.category = b.category");
  // b.s is an aggregate output, so the ON cannot be proven total.
  auto agg_on = ParseSelect(
      "SELECT a.id, b.s FROM (SELECT id, category FROM items WHERE price >= 2) "
      "a JOIN (SELECT category, SUM(price) AS s FROM items GROUP BY category) "
      "b ON a.category = b.s");
  ASSERT_NE(stmt, nullptr);
  ASSERT_NE(agg_on, nullptr);

  const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);
  const bool agg_flattened = FlattenDerivedSources(agg_on.get(), *ctx_);

  EXPECT_TRUE(flattened);
  ASSERT_EQ(stmt->Sources().size(), 2U);
  EXPECT_EQ(stmt->Sources()[0].query, nullptr);
  EXPECT_NE(stmt->Sources()[1].query, nullptr);
  EXPECT_FALSE(agg_flattened);
  EXPECT_NE(agg_on->Sources()[0].query, nullptr);
}

TEST_F(SelectRewritesTest, NormalizerRequiresBoolOperandsWhenCombiningWithAnd) {
  auto exec = [&](const std::string& sql) {
    auto res = engine_->Execute(*ctx_, sql);
    EXPECT_TRUE(res.HasValue()) << engine_->LastError() << " for " << sql;
    if (!res.HasValue()) {
      return std::vector<Row>{};
    }
    auto qr = res.MoveValue();
    auto rows = qr.Collect();
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    return rows;
  };
  for (const char* stmt : {
           "CREATE TABLE nb_t (id INT64, flag INT64);",
           "INSERT INTO nb_t VALUES (1, 2), (2, 0), (3, 2), (4, 2), (5, 2);",
           "ANALYZE nb_t;",
           "CREATE TABLE nb_b (id INT64, flag BOOL);",
           "INSERT INTO nb_b VALUES (1, TRUE), (2, FALSE), (3, TRUE), "
           "(4, TRUE), (5, TRUE);",
           "ANALYZE nb_b;",
           "CREATE TABLE nb_u1 (k INT64, flag INT64);",
           "INSERT INTO nb_u1 VALUES (1, 2), (3, 0);",
           "CREATE TABLE nb_u2 (k INT64, flag INT64);",
           "INSERT INTO nb_u2 VALUES (2, 2);",
           "CREATE TABLE nb_ub1 (k INT64, flag BOOL);",
           "INSERT INTO nb_ub1 VALUES (1, TRUE);",
           "CREATE TABLE nb_ub2 (k INT64, flag BOOL);",
           "INSERT INTO nb_ub2 VALUES (2, TRUE);",
       }) {
    (void)exec(stmt);
  }
  const std::string grouped_sql =
      "SELECT q.id FROM (SELECT id, flag FROM nb_t WHERE flag) q "
      "WHERE q.id = 1";
  const std::string star_sql =
      "SELECT * FROM (SELECT id, flag FROM nb_t WHERE flag) q WHERE q.id = 1";
  const std::string outer_flag_sql =
      "SELECT q.id FROM (SELECT id, flag FROM nb_t WHERE id = 1) q "
      "WHERE q.flag";
  const std::string left_join_sql =
      "SELECT a.id, d.id FROM nb_t a LEFT JOIN "
      "(SELECT id, flag FROM nb_t WHERE flag) d ON a.id = d.id ORDER BY a.id";
  const std::string union_sql =
      "WITH u AS (SELECT k, flag FROM nb_u1 WHERE flag UNION ALL "
      "SELECT k, flag FROM nb_u2 WHERE flag) "
      "SELECT a.k, b.k FROM u a, u b WHERE a.k = 1 AND b.k = 2";
  const std::string union_eq_sql =
      "WITH u AS (SELECT k, flag FROM nb_u1 WHERE flag UNION ALL "
      "SELECT k, flag FROM nb_u2 WHERE flag) "
      "SELECT a.k FROM u a, u b WHERE a.k = b.k AND a.k = 1 AND b.k = 2";
  auto grouped_stmt = ParseSelect(grouped_sql);
  auto star_stmt = ParseSelect(star_sql);
  auto outer_flag_stmt = ParseSelect(outer_flag_sql);
  auto left_join_stmt = ParseSelect(left_join_sql);
  auto on_flag_stmt = ParseSelect(
      "SELECT a.id FROM nb_t a LEFT JOIN "
      "(SELECT id, flag FROM nb_t WHERE id = 1) d ON a.flag");
  auto inner_join_stmt = ParseSelect(
      "SELECT a.id FROM nb_t a JOIN "
      "(SELECT id, flag FROM nb_t WHERE flag) d ON a.id = d.id WHERE a.id = 1");
  auto union_stmt = ParseSelect(union_sql);
  auto union_eq_stmt = ParseSelect(union_eq_sql);
  auto direct_cte_stmt = ParseSelect(
      "WITH c AS (SELECT id, flag FROM nb_t WHERE flag) "
      "SELECT a.id, a.flag, b.id, b.flag FROM c a, c b "
      "WHERE a.id = 1 AND b.id = 2");
  auto null_where_stmt = ParseSelect(
      "SELECT q.id FROM (SELECT id, flag FROM nb_t WHERE NULL) q "
      "WHERE q.id = 1");
  auto bool_grouped_stmt = ParseSelect(
      "SELECT q.id FROM (SELECT id, flag FROM nb_b WHERE flag) q "
      "WHERE q.id = 1");
  auto bool_left_stmt = ParseSelect(
      "SELECT a.id FROM nb_b a LEFT JOIN "
      "(SELECT id, flag FROM nb_b WHERE flag) d ON a.id = d.id");
  auto bool_union_stmt = ParseSelect(
      "WITH u AS (SELECT k, flag FROM nb_ub1 WHERE flag UNION ALL "
      "SELECT k, flag FROM nb_ub2 WHERE flag) "
      "SELECT a.k, b.k FROM u a, u b WHERE a.k = 1 AND b.k = 2");
  auto bool_direct_stmt = ParseSelect(
      "WITH c AS (SELECT id, flag FROM nb_b WHERE flag) "
      "SELECT a.id, a.flag, b.id, b.flag FROM c a, c b "
      "WHERE a.id = 1 AND b.id = 2");
  ASSERT_NE(grouped_stmt, nullptr);
  ASSERT_NE(star_stmt, nullptr);
  ASSERT_NE(outer_flag_stmt, nullptr);
  ASSERT_NE(left_join_stmt, nullptr);
  ASSERT_NE(on_flag_stmt, nullptr);
  ASSERT_NE(inner_join_stmt, nullptr);
  ASSERT_NE(union_stmt, nullptr);
  ASSERT_NE(union_eq_stmt, nullptr);
  ASSERT_NE(direct_cte_stmt, nullptr);
  ASSERT_NE(null_where_stmt, nullptr);
  ASSERT_NE(bool_grouped_stmt, nullptr);
  ASSERT_NE(bool_left_stmt, nullptr);
  ASSERT_NE(bool_union_stmt, nullptr);
  ASSERT_NE(bool_direct_stmt, nullptr);

  size_t direct_restricted = 0;
  size_t bool_direct_restricted = 0;
  const bool grouped_flat = FlattenDerivedSources(grouped_stmt.get(), *ctx_);
  const bool star_flat = FlattenDerivedSources(star_stmt.get(), *ctx_);
  const bool outer_flag_flat =
      FlattenDerivedSources(outer_flag_stmt.get(), *ctx_);
  const bool left_flat = FlattenDerivedSources(left_join_stmt.get(), *ctx_);
  const bool on_flag_flat = FlattenDerivedSources(on_flag_stmt.get(), *ctx_);
  const bool inner_flat = FlattenDerivedSources(inner_join_stmt.get(), *ctx_);
  const size_t union_pushed =
      PushSharedCteRestrictions(union_stmt.get(), *ctx_);
  const size_t union_eq_pushed =
      PushSharedCteRestrictions(union_eq_stmt.get(), *ctx_);
  (void)PushSharedCteRestrictions(direct_cte_stmt.get(), *ctx_,
                                  &direct_restricted);
  const bool null_flat = FlattenDerivedSources(null_where_stmt.get(), *ctx_);
  const bool bool_grouped_flat =
      FlattenDerivedSources(bool_grouped_stmt.get(), *ctx_);
  const bool bool_left_flat =
      FlattenDerivedSources(bool_left_stmt.get(), *ctx_);
  const size_t bool_union_pushed =
      PushSharedCteRestrictions(bool_union_stmt.get(), *ctx_);
  (void)PushSharedCteRestrictions(bool_direct_stmt.get(), *ctx_,
                                  &bool_direct_restricted);
  const std::vector<Row> grouped_rows = exec(grouped_sql);
  const std::vector<Row> star_rows = exec(star_sql);
  const std::vector<Row> outer_flag_rows = exec(outer_flag_sql);
  const std::vector<Row> left_rows = exec(left_join_sql);
  const std::vector<Row> union_rows = exec(union_sql);
  const std::vector<Row> union_eq_rows = exec(union_eq_sql);

  EXPECT_FALSE(grouped_flat);
  EXPECT_NE(grouped_stmt->Sources()[0].query, nullptr);
  EXPECT_FALSE(star_flat);
  EXPECT_FALSE(outer_flag_flat);
  EXPECT_FALSE(left_flat);
  EXPECT_NE(left_join_stmt->Sources()[1].query, nullptr);
  EXPECT_FALSE(on_flag_flat);
  EXPECT_FALSE(inner_flat);
  EXPECT_EQ(union_pushed, 0U);
  EXPECT_EQ(union_eq_pushed, 0U);
  EXPECT_EQ(direct_restricted, 0U);
  EXPECT_TRUE(null_flat);
  EXPECT_TRUE(bool_grouped_flat);
  EXPECT_TRUE(bool_left_flat);
  EXPECT_EQ(bool_union_pushed, 1U);
  EXPECT_EQ(bool_direct_restricted, 1U);
  EXPECT_EQ(grouped_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
  EXPECT_EQ(star_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})}));
  EXPECT_EQ(outer_flag_rows, (std::vector<Row>{Row({Value(int64_t{1})})}));
  ASSERT_EQ(left_rows.size(), 5U);
  EXPECT_EQ(left_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(left_rows[0][1], Value(int64_t{1}));
  EXPECT_EQ(left_rows[1][0], Value(int64_t{2}));
  EXPECT_TRUE(left_rows[1][1].IsNull());
  EXPECT_EQ(left_rows[2][0], Value(int64_t{3}));
  EXPECT_EQ(left_rows[2][1], Value(int64_t{3}));
  EXPECT_EQ(union_rows,
            (std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})}));
  EXPECT_TRUE(union_eq_rows.empty());
}

TEST_F(SelectRewritesTest,
       FlattenDerivedJoinIgnoresSiblingWithLocalShadowingCte) {
  auto stmt = ParseSelect(
      "SELECT a.id, b.category "
      "FROM (SELECT id, category FROM items WHERE price >= 2) a "
      "JOIN (WITH items AS (SELECT 'not_an_int' AS category) "
      "      SELECT category FROM items) b "
      "ON a.category = b.category");
  ASSERT_NE(stmt, nullptr);
  ASSERT_EQ(stmt->Sources().size(), 2U);
  ASSERT_NE(stmt->Sources()[1].query, nullptr);
  ASSERT_FALSE(stmt->Sources()[1].query->WithQueries().empty());

  const bool flattened = FlattenDerivedSources(stmt.get(), *ctx_);

  EXPECT_FALSE(flattened);
  EXPECT_NE(stmt->Sources()[0].query, nullptr);
  EXPECT_NE(stmt->Sources()[1].query, nullptr);
}

TEST_F(SelectRewritesTest, UnionBranchRestrictionRefusesGroupByAllBranch) {
  for (const char* ddl : {"CREATE TABLE gba_u1 (k INT64, v INT64);",
                          "CREATE TABLE gba_u2 (k INT64, v INT64);"}) {
    auto res = engine_->Execute(*ctx_, ddl);
    ASSERT_TRUE(res.HasValue()) << ddl;
    res.Value().Drain();
  }
  const std::string sql =
      "WITH u AS (SELECT k, v FROM gba_u1 UNION ALL SELECT k, v FROM gba_u2) "
      "SELECT a.k FROM u a, u b WHERE a.k = b.k AND a.k = 1 AND b.k = 2";
  const auto run = [&](int group_by_all_branch) -> size_t {
    auto stmt = ParseSelect(sql);
    EXPECT_NE(stmt, nullptr);
    if (!stmt) {
      return 0U;
    }
    if (group_by_all_branch >= 0) {
      SelectStatement& body = *stmt->WithQueries().at("u");
      const auto& tree = body.GetSetOperationTree();
      const bool use_tree = tree != nullptr && tree->grouped;
      SelectStatement* br = nullptr;
      if (group_by_all_branch == 0) {
        br = use_tree ? tree->first.get() : &body;
      } else if (group_by_all_branch == 1) {
        br = use_tree ? tree->branches[0].get() : body.UnionAll()[0].get();
      }
      EXPECT_NE(br, nullptr);
      if (!br) {
        return 0U;
      }
      br->SetGroupByAll(true);
    }
    return PushSharedCteRestrictions(stmt.get(), *ctx_);
  };

  const size_t plain = run(-1);
  const size_t first_gba = run(0);
  const size_t second_gba = run(1);

  EXPECT_EQ(plain, 1U);
  EXPECT_EQ(first_gba, 0U);
  EXPECT_EQ(second_gba, 0U);
}

}  // namespace
}  // namespace tinylamb
