/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#include <cstdlib>
#include <optional>

#include "common/platform/process.hpp"
#include "executor/executor_test.hpp"
#include "expression/proto_schema.hpp"

namespace tinylamb {
TEST_F(ExecutorTest, OptimizerAndRelationalPathsAgree) {
  RelationalRun(*rs_, "CREATE TABLE D5A (id INT64, k INT64);");
  RelationalRun(*rs_, "CREATE TABLE D5B (id INT64, v INT64);");
  RelationalRun(*rs_, "CREATE TABLE D5C (id INT64, w INT64);");
  RelationalRun(*rs_,
                "INSERT INTO D5A VALUES (1, 10), (2, 20), (3, NULL), "
                "(4, 40), (5, NULL);");
  RelationalRun(*rs_, "INSERT INTO D5B VALUES (1, 100), (2, 200), (6, 600);");
  RelationalRun(*rs_, "INSERT INTO D5C VALUES (1, 7), (2, 8), (3, 9);");

  const std::vector<std::pair<std::string, std::string>> pairs{
      {"SELECT COUNT(*) FROM D5A;",
       "SELECT COUNT(*) FROM D5A WHERE EXISTS (SELECT 1 FROM D5A);"},
      {"SELECT a.id FROM D5A AS a LEFT JOIN D5B AS b ON a.id = b.id "
       "WHERE b.id IS NULL;",
       "SELECT a.id FROM D5A AS a LEFT JOIN D5B AS b ON a.id = b.id "
       "WHERE b.id IS NULL AND EXISTS (SELECT 1 FROM D5C);"},
      {"SELECT a.id, b.v, c.w FROM D5A AS a JOIN D5B AS b ON a.id = b.id "
       "JOIN D5C AS c ON a.id = c.id WHERE a.k > 5;",
       "SELECT a.id, b.v, c.w FROM D5A AS a JOIN D5B AS b ON a.id = b.id "
       "JOIN D5C AS c ON a.id = c.id WHERE a.k > 5 AND "
       "EXISTS (SELECT 1 FROM D5C AS e WHERE e.id = a.id);"},
  };
  for (const auto& [optimizer_sql, relational_sql] : pairs) {
    const auto normalize = [](const std::vector<Row>& rows) {
      std::vector<std::string> lines;
      lines.reserve(rows.size());
      for (const Row& row : rows) {
        std::ostringstream out;
        out << row;
        lines.push_back(out.str());
      }
      std::ranges::sort(lines);
      return lines;
    };
    const auto optimized = normalize(RelationalRun(*rs_, optimizer_sql));
    const auto relational = normalize(RelationalRun(*rs_, relational_sql));
    EXPECT_EQ(optimized, relational) << "divergence for: " << optimizer_sql;
    EXPECT_FALSE(optimized.empty());
  }
}

// Row-independent subqueries in a scan filter fold to constants at filter
// compile time (FoldRowIndependentSubqueries).  avg(score) over the fixture =
// (1.2 + 12.2 + 4.9 + 4.14) / 4 = 5.61, so exactly key 3 qualifies.
TEST_F(ExecutorTest, RelationalUncorrelatedScalarSubqueryFoldKeepsResults) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT key FROM SampleTable WHERE score > "
                    "(SELECT avg(score) FROM SampleTable) ORDER BY key;");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0], Value(3));
}

// Uncorrelated membership and EXISTS probes share the same fold contract;
// their folded constants must reproduce the three-valued per-row verdicts.
TEST_F(ExecutorTest, RelationalUncorrelatedMembershipAndExistsFold) {
  const auto not_in = RelationalRun(
      *rs_,
      "SELECT key FROM SampleTable WHERE key NOT IN "
      "(SELECT key FROM SampleTable WHERE key <= 1) ORDER BY key;");
  ASSERT_EQ(not_in.size(), 2U);
  EXPECT_EQ(not_in[0][0], Value(2));
  EXPECT_EQ(not_in[1][0], Value(3));

  const auto exists =
      RelationalRun(*rs_,
                    "SELECT key FROM SampleTable WHERE key = 0 AND EXISTS "
                    "(SELECT 1 FROM SampleTable WHERE key = 3);");
  ASSERT_EQ(exists.size(), 1U);
  EXPECT_EQ(exists[0][0], Value(0));
}

// Correlated subqueries must never fold: the per-row verdict decides the row.
// min(score of the OTHER rows) is 4.14 for key 0 and 1.2 for keys 1, 2, 3, so
// keys 1, 2, 3 (score >= 1.2) qualify while key 0 (1.2 >= 4.14 is false) does
// not. A wrong compile-time fold would use one global constant instead and
// keep key 0.
TEST_F(ExecutorTest, RelationalCorrelatedSubqueryStaysPerRow) {
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT a.key FROM SampleTable a WHERE a.score >= "
                    "(SELECT min(b.score) FROM SampleTable b "
                    "WHERE b.key <> a.key) ORDER BY a.key;");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(1));
  EXPECT_EQ(rows[1][0], Value(2));
  EXPECT_EQ(rows[2][0], Value(3));
}

// `substr(name, 1, 2) IN (...)` compiles to the byte-prefix membership
// predicate: ASCII prefixes keep the byte compare equivalent to the AST's
// code-point substr, including NULL, short, and multi-byte-leading values.
TEST_F(ExecutorTest, RelationalPrefixInPeelMatchesSubstrVerdicts) {
  {
    TransactionContext writer = rs_->BeginContext();
    Schema schema{"PrefixTable",
                  {Column("key", ValueType::kInt64),
                   Column("name", ValueType::kVarChar)}};
    ASSIGN_OR_ASSERT_FAIL(Table, table, rs_->CreateTable(writer, schema));
    BulkInsert(writer.txn_, table,
               {{Row({Value(0), Value("hello")})},  // prefix "he" -> match
                {Row({Value(1), Value("he")})},     // exact prefix -> match
                {Row({Value(2), Value("h")})},      // shorter than prefix
                {Row({Value(3), Value("hex")})},    // prefix "he" -> match
                {Row({Value(4), Value("héllo")})},  // multi-byte 2nd cp
                {Row({Value(5), Value("πe")})},     // multi-byte 1st cp
                {Row({Value(6), Value()})}});       // NULL -> UNKNOWN
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT key FROM PrefixTable WHERE "
                    "substr(name, 1, 2) IN ('he', 'ho') ORDER BY key;");
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[0][0], Value(0));
  EXPECT_EQ(rows[1][0], Value(1));
  EXPECT_EQ(rows[2][0], Value(3));

  // A start offset other than 1 stays on the AST residual path and must keep
  // its exact semantics: substr(name, 2, 2) matches only "hello" -> "el".
  const auto offset_rows =
      RelationalRun(*rs_,
                    "SELECT key FROM SampleTable WHERE "
                    "substr(name, 2, 2) IN ('el') ORDER BY key;");
  ASSERT_EQ(offset_rows.size(), 1U);
  EXPECT_EQ(offset_rows[0][0], Value(0));
}

// `col [NOT] IN (uncorrelated subquery)` peels to a compile-time value set
// (PrebuiltMembershipPredicate).  These pin the exact three-valued semantics
// the peel must reproduce: NULL members, NULL probes, and the decisive
// empty set.
TEST_F(ExecutorTest, RelationalPrebuiltMembershipMatchesThreeValuedIn) {
  {
    TransactionContext writer = rs_->BeginContext();
    Schema outer_schema{
        "MemOuter",
        {Column("key", ValueType::kInt64), Column("d", ValueType::kDate)}};
    ASSIGN_OR_ASSERT_FAIL(Table, outer, rs_->CreateTable(writer, outer_schema));
    BulkInsert(writer.txn_, outer,
               {{Row({Value(1), Value::DateFromDays(100)})},
                {Row({Value(2), Value::DateFromDays(200)})},
                {Row({Value(3), Value::DateFromDays(300)})},
                {Row({Value(), Value::DateFromDays(400)})}});
    Schema inner_schema{
        "MemInner",
        {Column("k", ValueType::kInt64), Column("dd", ValueType::kDate)}};
    ASSIGN_OR_ASSERT_FAIL(Table, inner, rs_->CreateTable(writer, inner_schema));
    // Members 1, 2 and one NULL: IN keeps {1}; NOT IN rejects everything
    // (the NULL member turns every miss UNKNOWN).
    BulkInsert(writer.txn_, inner,
               {{Row({Value(1), Value::DateFromDays(100)})},
                {Row({Value(2), Value::DateFromDays(200)})},
                {Row({Value(), Value()})}});
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  const auto in_rows = RelationalRun(*rs_,
                                     "SELECT key FROM MemOuter WHERE key IN "
                                     "(SELECT k FROM MemInner) ORDER BY key;");
  // Members are {1, 2, NULL}: keys 1 and 2 match.
  ASSERT_EQ(in_rows.size(), 2U);
  EXPECT_EQ(in_rows[0][0], Value(1));
  EXPECT_EQ(in_rows[1][0], Value(2));

  const auto not_in_rows =
      RelationalRun(*rs_,
                    "SELECT key FROM MemOuter WHERE key NOT IN "
                    "(SELECT k FROM MemInner);");
  EXPECT_TRUE(not_in_rows.empty());

  // NULL probe: `NULL IN (...)` is UNKNOWN for any non-empty set.
  const auto null_probe =
      RelationalRun(*rs_,
                    "SELECT d FROM MemOuter WHERE key IS NULL AND key IN "
                    "(SELECT k FROM MemInner);");
  EXPECT_TRUE(null_probe.empty());

  // DATE probes over a DATE member set take the same peel; members are
  // days {100, 200, NULL}.
  const auto date_rows =
      RelationalRun(*rs_,
                    "SELECT key FROM MemOuter WHERE d IN "
                    "(SELECT dd FROM MemInner) ORDER BY key;");
  ASSERT_EQ(date_rows.size(), 2U);
  EXPECT_EQ(date_rows[0][0], Value(1));
  EXPECT_EQ(date_rows[1][0], Value(2));
}

// The empty member set is decisive without consulting the probe: `x IN ()`
// is FALSE and `x NOT IN ()` is TRUE even for a NULL x.
TEST_F(ExecutorTest, RelationalPrebuiltMembershipEmptySetIsDecisive) {
  {
    TransactionContext writer = rs_->BeginContext();
    Schema outer_schema{"EmptyOuter", {Column("key", ValueType::kInt64)}};
    ASSIGN_OR_ASSERT_FAIL(Table, outer, rs_->CreateTable(writer, outer_schema));
    BulkInsert(writer.txn_, outer, {{Row({Value(1)})}, {Row({Value()})}});
    Schema inner_schema{"EmptyInner", {Column("k", ValueType::kInt64)}};
    ASSIGN_OR_ASSERT_FAIL(Table, inner, rs_->CreateTable(writer, inner_schema));
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  const auto all = RelationalRun(*rs_,
                                 "SELECT key FROM EmptyOuter WHERE key NOT IN "
                                 "(SELECT k FROM EmptyInner) ORDER BY key;");
  ASSERT_EQ(all.size(), 2U);
  // ASC orders NULL first (the engine default).
  EXPECT_TRUE(all[0][0].IsNull());
  EXPECT_EQ(all[1][0], Value(1));
  const auto none = RelationalRun(*rs_,
                                  "SELECT key FROM EmptyOuter WHERE key IN "
                                  "(SELECT k FROM EmptyInner);");
  EXPECT_TRUE(none.empty());
}

// `col op (correlated min/max scalar subquery)` peels to a pre-aggregated
// key->value map (PrebuiltScalarComparePredicate): one GROUP BY execution
// replaces the per-key correlated applies.  These pin the per-key values,
// the empty-group scalar NULL, and the NULL-probe rejection.
TEST_F(ExecutorTest, RelationalPrebuiltScalarCompareMatchesCorrelatedMin) {
  {
    TransactionContext writer = rs_->BeginContext();
    Schema part_schema{
        "ScalarPart",
        {Column("pid", ValueType::kInt64), Column("price", ValueType::kInt64)}};
    ASSIGN_OR_ASSERT_FAIL(Table, part, rs_->CreateTable(writer, part_schema));
    BulkInsert(writer.txn_, part,
               {{Row({Value(1), Value(10)})},
                {Row({Value(2), Value(20)})},
                {Row({Value(3), Value(30)})},
                {Row({Value(), Value(40)})}});
    Schema supply_schema{
        "ScalarSupply",
        {Column("pid", ValueType::kInt64), Column("cost", ValueType::kInt64),
         Column("flag", ValueType::kInt64)}};
    ASSIGN_OR_ASSERT_FAIL(Table, supply,
                          rs_->CreateTable(writer, supply_schema));
    // Per-pid MIN(cost) over flag=1 rows: pid1 -> 5, pid2 -> 20 (its only
    // flag=1 row), pid3 -> no flag=1 rows (scalar NULL).
    BulkInsert(writer.txn_, supply,
               {{Row({Value(1), Value(9), Value(0)})},
                {Row({Value(1), Value(5), Value(1)})},
                {Row({Value(1), Value(7), Value(1)})},
                {Row({Value(2), Value(20), Value(1)})},
                {Row({Value(2), Value(1), Value(0)})},
                {Row({Value(3), Value(1), Value(0)})},
                {Row({Value(), Value(1), Value(1)})}});
    ASSERT_SUCCESS(writer.txn_.PreCommit());
  }
  const auto min_rows =
      RelationalRun(*rs_,
                    "SELECT pid FROM ScalarPart WHERE price = "
                    "(SELECT MIN(cost) FROM ScalarSupply "
                    "WHERE ScalarSupply.pid = ScalarPart.pid AND flag = 1) "
                    "ORDER BY pid;");
  // pid1: 10 != MIN(5,7)=5.  pid2: 20 = 20.  pid3: scalar NULL -> UNKNOWN.
  // NULL probe -> UNKNOWN.
  ASSERT_EQ(min_rows.size(), 1U);
  EXPECT_EQ(min_rows[0][0], Value(2));

  const auto gt_rows =
      RelationalRun(*rs_,
                    "SELECT pid FROM ScalarPart WHERE price > "
                    "(SELECT MIN(cost) FROM ScalarSupply "
                    "WHERE ScalarSupply.pid = ScalarPart.pid AND flag = 1) "
                    "ORDER BY pid;");
  ASSERT_EQ(gt_rows.size(), 1U);
  EXPECT_EQ(gt_rows[0][0], Value(1));  // 10 > 5.

  // MAX over the same correlation: pid1 -> 7, pid2 -> 20, pid3 -> NULL.
  const auto max_rows =
      RelationalRun(*rs_,
                    "SELECT pid FROM ScalarPart WHERE price = "
                    "(SELECT MAX(cost) FROM ScalarSupply "
                    "WHERE ScalarSupply.pid = ScalarPart.pid AND flag = 1) "
                    "ORDER BY pid;");
  // pid1: 10 != MAX(5,7)=7.  pid2: 20 = 20.  pid3: scalar NULL.
  ASSERT_EQ(max_rows.size(), 1U);
  EXPECT_EQ(max_rows[0][0], Value(2));
}

TEST_F(ExecutorTest, TypedSerialFoldHonorsLimitsAndDeclinesAfterConsumption) {
  auto reader = rs_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        reader.GetTable(kTableName));
  FullScan scan(reader.txn_, *table, 2, false, true, std::nullopt,
                std::vector<slot_t>{0});
  size_t count = 0;
  auto folded =
      scan.TryFoldTypedBatches([&](size_t, const TypedCellBatch& batch) {
        count += batch.rows;
        return Status::kSuccess;
      });
  ASSERT_TRUE(folded.HasValue());
  EXPECT_TRUE(folded.Value());
  EXPECT_EQ(count, 2U);
  Row row;
  EXPECT_FALSE(scan.Next(&row, nullptr));
  FullScan consumed(reader.txn_, *table, 3, false, true, std::nullopt,
                    std::vector<slot_t>{0});
  ASSERT_TRUE(consumed.Next(&row, nullptr));
  auto declined = consumed.TryFoldTypedBatches(
      [](size_t, const TypedCellBatch&) { return Status::kSuccess; });
  ASSERT_TRUE(declined.HasValue());
  EXPECT_FALSE(declined.Value());
  EXPECT_TRUE(consumed.Next(&row, nullptr));
  FullScan unsupported(reader.txn_, *table);
  auto no = unsupported.TryFoldTypedBatches(
      [](size_t, const TypedCellBatch&) { return Status::kSuccess; });
  ASSERT_TRUE(no.HasValue());
  EXPECT_FALSE(no.Value());
  EXPECT_TRUE(unsupported.Next(&row, nullptr));
}

TEST_F(ExecutorTest, TypedGroupingHandlesConstantsEmptyInputAndAverageCasts) {
  RelationalRun(*rs_, "CREATE TABLE ConstantGroups (k STRING, n INT64)");
  RelationalRun(*rs_,
                "INSERT INTO ConstantGroups VALUES ('a',1), ('a',3), "
                "('b',NULL), ('b',7)");
  const auto rows =
      RelationalRun(*rs_,
                    "SELECT 1, k, AVG(CAST(n AS FLOAT64)), COUNT(*) "
                    "FROM ConstantGroups GROUP BY 1,k ORDER BY k");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(1), Value("a"), Value(2.0), Value(2)}));
  EXPECT_EQ(rows[1], Row({Value(1), Value("b"), Value(7.0), Value(2)}));
  EXPECT_TRUE(
      RelationalRun(*rs_,
                    "SELECT 'constant', COUNT(*) FROM ConstantGroups "
                    "WHERE n > 100 GROUP BY 'constant' ORDER BY COUNT(*)")
          .empty());
  EXPECT_EQ(
      RelationalRun(*rs_, "SELECT AVG(CAST(n AS FLOAT64)) FROM ConstantGroups"),
      std::vector<Row>{Row({Value(11.0 / 3.0)})});
}

TEST_F(ExecutorTest,
       RelationalHybridHashJoinRepartitionsAndHandlesSingleKeySkewOuter) {
  // Part 1: multi-level salted repartitioning when distinct keys exceed
  // partition_budget_bytes() under a 16 KiB limit.
  CreateWideTable(*rs_, "RepartL", 400);
  CreateWideTable(*rs_, "RepartR", 400);
  const std::string inner_repart_sql =
      "SELECT a.key, b.key FROM RepartL AS a JOIN RepartR AS b "
      "ON a.key = b.key WHERE EXISTS (SELECT 1 FROM RepartL);";
  std::vector<std::pair<int64_t, int64_t>> repart_ref;
  {
    ScopedQueryMemory unlimited(0);
    repart_ref = KeyPairCounts(RelationalRun(*rs_, inner_repart_sql));
  }
  ASSERT_EQ(repart_ref.size(), 400U);
  {
    ScopedQueryMemory memory(16384);
    EXPECT_EQ(KeyPairCounts(RelationalRun(*rs_, inner_repart_sql)), repart_ref);
  }

  // Part 2: all rows share key=7 on both sides plus a few unmatched rows so
  // salted repartitioning hits kMaxHybridDepth and falls back to chunked skew
  // probing across INNER, LEFT, RIGHT, and FULL OUTER joins.
  auto seed_skew_table = [&](std::string_view name, int64_t unmatched_base) {
    TransactionContext ctx = rs_->BeginContext();
    Schema schema{std::string(name),
                  {Column("key", ValueType::kInt64),
                   Column("payload", ValueType::kVarChar)}};
    StatusOr<Table> created = rs_->CreateTable(ctx, schema);
    ASSERT_SUCCESS(created.GetStatus());
    std::string wide_payload(192, 's');
    for (int i = 0; i < 60; ++i) {
      ASSERT_SUCCESS(
          created.Value()
              .Insert(ctx.txn_,
                      Row(std::vector{Value(int64_t{7}),
                                      Value(wide_payload + std::to_string(i))}))
              .GetStatus());
    }
    for (int i = 0; i < 4; ++i) {
      ASSERT_SUCCESS(
          created.Value()
              .Insert(ctx.txn_,
                      Row(std::vector{Value(unmatched_base + i),
                                      Value(std::string(wide_payload))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  };
  seed_skew_table("SkewSingleL", 900);
  seed_skew_table("SkewSingleR", 800);

  const std::vector<std::string> skew_sqls{
      "SELECT a.key, b.key FROM SkewSingleL AS a JOIN SkewSingleR AS b "
      "ON a.key = b.key WHERE EXISTS (SELECT 1 FROM SkewSingleL);",
      "SELECT a.key, b.key FROM SkewSingleL AS a LEFT JOIN SkewSingleR AS b "
      "ON a.key = b.key WHERE EXISTS (SELECT 1 FROM SkewSingleL);",
      "SELECT a.key, b.key FROM SkewSingleL AS a RIGHT JOIN SkewSingleR AS b "
      "ON a.key = b.key WHERE EXISTS (SELECT 1 FROM SkewSingleL);",
      "SELECT a.key, b.key FROM SkewSingleL AS a FULL JOIN SkewSingleR AS b "
      "ON a.key = b.key WHERE EXISTS (SELECT 1 FROM SkewSingleL);"};
  for (const std::string& sql : skew_sqls) {
    std::vector<std::pair<int64_t, int64_t>> ref;
    {
      ScopedQueryMemory unlimited(0);
      ref = KeyPairCounts(RelationalRun(*rs_, sql));
    }
    ASSERT_GE(ref.size(), 3600U) << sql;
    {
      ScopedQueryMemory memory(16384);
      EXPECT_EQ(KeyPairCounts(RelationalRun(*rs_, sql)), ref) << sql;
    }
  }
}

TEST_F(ExecutorTest, RelationalPartitionAggRecursiveSplitUnderTightBudget) {
  CreateWideTable(*rs_, "WideRecAgg", 400);
  const std::string sql =
      "SELECT key, COUNT(*), SUM(LENGTH(name)) FROM WideRecAgg "
      "GROUP BY key HAVING COUNT(*) > 0 ORDER BY key;";
  std::vector<Row> reference;
  {
    ScopedQueryMemory unlimited(0);
    reference = RelationalRun(*rs_, sql);
  }
  ASSERT_EQ(reference.size(), 400U);
  {
    ScopedQueryMemory memory(32768);
    const std::vector<Row> spilled = RelationalRun(*rs_, sql);
    EXPECT_EQ(spilled, reference);
  }
}

TEST_F(ExecutorTest, RelationalOrderByExternalMergeAndApplyOrderByUnderBudget) {
  CreateWideTable(*rs_, "WideOrderMerge", 500);
  ScopedQueryMemory memory(32768);

  // Full external merge sort via Project's ExternalKeyedSorter.
  const auto full_desc = RelationalRun(
      *rs_,
      "SELECT key, name FROM WideOrderMerge "
      "WHERE EXISTS (SELECT 1 FROM WideOrderMerge) ORDER BY key DESC;");
  ASSERT_EQ(full_desc.size(), 500U);
  EXPECT_EQ(full_desc.front()[0], Value(int64_t{499}));
  EXPECT_EQ(full_desc.back()[0], Value(int64_t{0}));
  for (size_t i = 0; i < full_desc.size(); ++i) {
    EXPECT_EQ(full_desc[i][0], Value(static_cast<int64_t>(499 - i)));
  }

  // Bounded Top-K heap path with OFFSET.
  const auto topk = RelationalRun(*rs_,
                                  "SELECT key FROM WideOrderMerge "
                                  "WHERE EXISTS (SELECT 1 FROM WideOrderMerge) "
                                  "ORDER BY key DESC LIMIT 5 OFFSET 2;");
  ASSERT_EQ(topk.size(), 5U);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(topk[i][0], Value(static_cast<int64_t>(497 - i)));
  }

  // Set-operation + ORDER BY routes directly through ApplyOrderBy. Setting a
  // large LIMIT that fails CanReserve(5000 * 160) under 32 KiB exercises the
  // non-heap external merge sort path inside ApplyOrderBy.
  const auto apply_order =
      RelationalRun(*rs_,
                    "SELECT key, name FROM WideOrderMerge "
                    "UNION ALL "
                    "SELECT key + 1000, name FROM WideOrderMerge "
                    "ORDER BY key DESC LIMIT 5000;");
  ASSERT_EQ(apply_order.size(), 1000U);
  EXPECT_EQ(apply_order.front()[0], Value(int64_t{1499}));
  EXPECT_EQ(apply_order[499][0], Value(int64_t{1000}));
  EXPECT_EQ(apply_order[500][0], Value(int64_t{499}));
  EXPECT_EQ(apply_order.back()[0], Value(int64_t{0}));
}

TEST_F(ExecutorTest, RelationalAndGroupedFinishNextBatchStreamSpilledRelation) {
  CreateWideTable(*rs_, "WideBatchStream", 300);
  auto run_batched = [&](std::string_view sql, size_t batch_size,
                         size_t min_batches) -> std::vector<Row> {
    TransactionContext context = rs_->BeginContext();
    SqlEngine engine(*rs_);
    StatusOr<Executor> prepared = engine.Prepare(context, sql);
    std::vector<Row> rows;
    if (!prepared.HasValue()) {
      ADD_FAILURE() << sql << "\n" << engine.LastError();
      EXPECT_SUCCESS(context.Abort());
      return rows;
    }
    DataChunk chunk;
    size_t batches = 0;
    while (prepared.Value()->NextBatch(&chunk, batch_size) > 0) {
      ++batches;
      EXPECT_LE(chunk.Size(), batch_size);
      for (size_t i = 0; i < chunk.Size(); ++i) {
        rows.push_back(chunk.RowAt(i));
      }
    }
    EXPECT_GE(batches, min_batches) << sql;
    EXPECT_EQ(prepared.Value()->GetStatus(), Status::kSuccess) << sql;
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
    return rows;
  };

  ScopedQueryMemory memory(32768);
  const std::string rel_sql =
      "SELECT key, name FROM WideBatchStream "
      "WHERE EXISTS (SELECT 1 FROM WideBatchStream) ORDER BY key;";
  const auto rel_rows = run_batched(rel_sql, 13, 20);
  ASSERT_EQ(rel_rows.size(), 300U);
  for (size_t i = 0; i < rel_rows.size(); ++i) {
    EXPECT_EQ(rel_rows[i][0], Value(static_cast<int64_t>(i)));
  }
  EXPECT_GT(StatsValue(RelationalExplain(*rs_, rel_sql, /*analyze=*/true),
                       "relation_spills="),
            0);

  // Directly test GroupedFinishExecutor::NextBatch over a spilled core output.
  {
    TransactionContext ctx = rs_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("WideBatchStream"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("WideBatchStream"));
    auto core_plan = std::make_shared<FullScanPlan>(*table, *stats);
    auto stmt = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression("key", ColumnValueExp("key")),
            NamedExpression("name", ColumnValueExp("name"))},
        std::vector<std::string>{"WideBatchStream"}, nullptr);
    stmt->SetGroupBy({ColumnValueExp("key"), ColumnValueExp("name")});
    stmt->SetOrderBy(
        {SelectStatement::OrderByTerm{.expression = ColumnValueExp("key"),
                                      .ascending = true,
                                      .nulls_first = false}});
    Executor grouped_finish =
        EmitGroupedFinishExecutor(ctx, std::move(core_plan), std::move(stmt));
    std::vector<Row> grp_rows;
    DataChunk chunk;
    size_t batches = 0;
    while (grouped_finish->NextBatch(&chunk, 17) > 0) {
      ++batches;
      EXPECT_LE(chunk.Size(), 17U);
      for (size_t i = 0; i < chunk.Size(); ++i) {
        grp_rows.push_back(chunk.RowAt(i));
      }
    }
    EXPECT_GE(batches, 15U);
    ASSERT_SUCCESS(grouped_finish->GetStatus());
    std::ostringstream dump;
    grouped_finish->Dump(dump, 0);
    EXPECT_NE(dump.str().find("GroupByFinish"), std::string::npos)
        << dump.str();
    ASSERT_EQ(grp_rows.size(), 300U);
    for (size_t i = 0; i < grp_rows.size(); ++i) {
      EXPECT_EQ(grp_rows[i][0], Value(static_cast<int64_t>(i)));
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

}  // namespace tinylamb
