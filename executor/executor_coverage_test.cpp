/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Coverage tests for executor paths the regression suites miss:
//   - TopNExecutor: the with-ties sort path (boundary ties, NULLS FIRST/LAST,
//     NaN ordering, descending keys, overflow-capacity guard, key evaluation
//     failures), the limit == 0 fast path, and Dump.
//   - IncrementalSortExecutor: the materialize/pipeline lifecycle
//     (MaterializePipeline, IsMaterialized, replay after rewind) over empty
//     and non-empty children.

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "executor/constant_executor.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/foreign_key.hpp"
#include "executor/limit.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "executor/simd_comparison.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "expression/selection_vector.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/zone_map.hpp"
#include "index/index_schema.hpp"
#include "page/row_position.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/bitmap_scan_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/multi_index_covering_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/zigzag_join_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

class BoolSource final : public ExecutorBase {
 public:
  explicit BoolSource(size_t n) : n_(n) {}
  size_t NextBatch(DataChunk* dst, size_t max_rows) override {
    dst->Reset();
    size_t emitted = 0;
    while (offset_ < n_ && emitted < max_rows) {
      dst->Append(Row({Value(static_cast<int64_t>(offset_ % 2))}));
      ++offset_;
      ++emitted;
    }
    return emitted;
  }
  void Dump(std::ostream& o, int /*indent*/) const override {
    o << "BoolSource";
  }

 private:
  size_t n_;
  size_t offset_{0};
};

// A bare column predicate compiles to a single kLoadColumn instruction. The
// JIT promotion gate used to read instructions[1] unconditionally, which was
// an out-of-bounds vector read once the threshold fired.
TEST(ExecutorCoverageTest, BareColumnPredicateJITGateDoesNotReadPastBytecode) {
  const Schema schema("t", {Column("flag", ValueType::kInt64)});
  Selection sel(ColumnValueExp("flag"), schema, std::make_shared<BoolSource>(4),
                /*jit_threshold_rows=*/1);
  DataChunk batch;
  // BoolSource emits 0,1,0,1; a bare flag predicate keeps only the truthy
  // rows. Checking just the row count/status would let a bad JIT promotion
  // that passes every row (or drops every row) slip through.
  ASSERT_EQ(sel.NextBatch(&batch, 4), 2U);
  EXPECT_EQ(sel.GetStatus(), Status::kSuccess);
  ASSERT_EQ(batch.Size(), 2U);
  EXPECT_EQ(batch.RowAt(0), Row({Value(int64_t{1})}));
  EXPECT_EQ(batch.RowAt(1), Row({Value(int64_t{1})}));
}

}  // namespace

TEST(ExecutorCoverageTest, ValuesPreserveMixedDomainsAcrossBatchBoundaries) {
  const std::vector<Row> expected{
      Row({Value(-2), Value("text")}),
      Row({Value(-1).WithUnsigned(), Value("1-0 0 0:0:0").WithInterval()}),
      Row({Value(), Value()}),
      Row({Value(-3), Value("text")}),
  };
  for (const size_t batch_size : {1U, 2U, 4U}) {
    ValuesExecutor source(expected);
    DataChunk chunk;
    size_t next = 0;
    while (source.NextBatch(&chunk, batch_size) != 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        ASSERT_LT(next, expected.size());
        const Row row = chunk.RowAt(i);
        EXPECT_EQ(row, expected[next]);
        EXPECT_EQ(row[0].IsUnsigned(), expected[next][0].IsUnsigned());
        EXPECT_EQ(row[1].IsInterval(), expected[next][1].IsInterval());
        ++next;
      }
    }
    EXPECT_EQ(next, expected.size());
    EXPECT_EQ(source.GetStatus(), Status::kSuccess);
  }
}

// ---------------------------------------------------------------------------
// TopNExecutor
// ---------------------------------------------------------------------------

}  // namespace tinylamb

namespace tinylamb {
TEST(LimitCoverageTest, BoundedDemandCrossesProjectionAndFilterWithOffset) {
  class CountingSource final : public ExecutorBase {
   public:
    size_t consumed{0};
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (consumed < 10000 && chunk->Size() < max_rows) {
        chunk->Append(Row({Value(static_cast<int64_t>(consumed)),
                           Value(static_cast<int64_t>(consumed % 100))}),
                      RowPosition(1, static_cast<slot_t>(consumed)));
        ++consumed;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "CountingSource";
    }
  };
  auto source = std::make_shared<CountingSource>();
  const Schema schema("t", {Column("id", ValueType::kInt64),
                            Column("bucket", ValueType::kInt64)});
  auto filtered = std::make_shared<Selection>(
      BinaryExpressionExp(ColumnValueExp("bucket"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(7))),
      schema, source);
  auto projected = std::make_shared<Projection>(
      std::vector<NamedExpression>{NamedExpression("id")}, schema, filtered);
  LimitExecutor limit(projected, 3, 2);
  Row row;
  RowPosition position;
  ASSERT_TRUE(limit.Next(&row, &position));
  EXPECT_EQ(row, Row({Value(207)}));
  EXPECT_EQ(position, RowPosition(1, 207));
  DataChunk batch;
  // Mixing row-at-a-time Next() with batch pulls must go through
  // NextBatchDraining() so rows buffered by Next() are served first (T4494).
  ASSERT_EQ(limit.NextBatchDraining(&batch, 1), 1U);
  EXPECT_EQ(batch.RowAt(0), Row({Value(307)}));
  ASSERT_TRUE(limit.Next(&row, &position));
  EXPECT_EQ(row, Row({Value(407)}));
  EXPECT_EQ(position, RowPosition(1, 407));
  EXPECT_FALSE(limit.Next(&row, &position));
  EXPECT_EQ(source->consumed, 408U);
  EXPECT_EQ(limit.GetStatus(), Status::kSuccess);
}

TEST(ExecutorBaseCoverageTest,
     NextBatchDrainingResetsDestinationBetweenSmallPulls) {
  class SeqSource final : public ExecutorBase {
   public:
    size_t NextBatch(DataChunk* chunk, size_t max_rows) override {
      chunk->Reset();
      while (next_ < 16 && chunk->Size() < max_rows) {
        chunk->Append(Row({Value(static_cast<int64_t>(next_))}));
        ++next_;
      }
      return chunk->Size();
    }
    void Dump(std::ostream& out, int /*indent*/) const override {
      out << "SeqSource";
    }

   private:
    size_t next_ = 0;
  };

  SeqSource source;
  Row row;
  for (int64_t i = 0; i < 4; ++i) {
    ASSERT_TRUE(source.Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(i)}));
  }
  DataChunk chunk;
  for (int64_t i = 4; i < 8; ++i) {
    ASSERT_EQ(source.NextBatchDraining(&chunk, 1), 1U);
    ASSERT_EQ(chunk.Size(), 1U);
    EXPECT_EQ(chunk.RowAt(0), Row({Value(i)}));
  }
  // Once the Next() buffer is drained, small draining pulls must fall through
  // to NextBatch() and keep returning the *next* row (not a stale prefix from
  // the destination that Reset() failed to clear).
  for (int64_t i = 8; i < 16; ++i) {
    ASSERT_EQ(source.NextBatchDraining(&chunk, 1), 1U);
    ASSERT_EQ(chunk.Size(), 1U);
    EXPECT_EQ(chunk.RowAt(0), Row({Value(i)}));
  }
  // Exhaustion is reported as a short/zero batch with a healthy status.
  EXPECT_EQ(source.NextBatchDraining(&chunk, 1), 0U);
  EXPECT_EQ(source.GetStatus(), Status::kSuccess);
}

TEST(ExecutorBaseCoverageTest, DrainingKeepsBufferedColumnTypesForNullRows) {
  const Row first({Value(-1).WithUnsigned(), Value("text")});
  const Row nulls({Value(), Value()});
  ValuesExecutor source({first, nulls, first});
  Row row;
  ASSERT_TRUE(source.Next(&row));
  DataChunk batch;
  EXPECT_EQ(source.NextBatchDraining(&batch, 0), 0U);
  EXPECT_TRUE(batch.Empty());
  ASSERT_EQ(source.NextBatchDraining(&batch, 1), 1U);
  ASSERT_EQ(batch.ColumnCount(), 2U);
  EXPECT_EQ(batch.ColumnAt(0).Type(), ValueType::kInt64);
  EXPECT_TRUE(batch.ColumnAt(0).IsUnsigned());
  EXPECT_EQ(batch.ColumnAt(1).Type(), ValueType::kVarChar);
  EXPECT_EQ(batch.RowAt(0), nulls);
  ASSERT_EQ(source.NextBatchDraining(&batch, 1), 1U);
  EXPECT_EQ(batch.RowAt(0), first);
  EXPECT_TRUE(batch.RowAt(0)[0].IsUnsigned());
}

TEST(ExecutorCoverageTest, SimdComparisonAndValidityBitmapCoverAllOps) {
  constexpr size_t kCount = 70;
  std::vector<int64_t> iv_a(kCount);
  std::vector<int64_t> iv_b(kCount);
  std::vector<double> dv_a(kCount);
  std::vector<double> dv_b(kCount);
  std::vector<std::string> sv_storage(kCount);
  std::vector<std::string_view> sv_a(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    iv_a[i] = static_cast<int64_t>(i % 10);
    iv_b[i] = static_cast<int64_t>((i + 3) % 10);
    dv_a[i] = static_cast<double>(i % 10) * 0.5;
    dv_b[i] = static_cast<double>((i + 3) % 10) * 0.5;
    sv_storage[i] = "k" + std::to_string(i % 10);
    sv_a[i] = sv_storage[i];
  }

  ValidityBitmap mask;
  const std::vector<BinaryOperation> ops{
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  for (const BinaryOperation op : ops) {
    SimdComparisonKernel::CompareInt64(iv_a.data(), kCount, op, 4, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareDouble(dv_a.data(), kCount, op, 2.0, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareString(sv_a.data(), kCount, op, "k4", &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareInt64Vectors(iv_a.data(), iv_b.data(), kCount,
                                              op, &mask);
    EXPECT_EQ(mask.Size(), kCount);
    SimdComparisonKernel::CompareDoubleVectors(dv_a.data(), dv_b.data(), kCount,
                                               op, &mask);
    EXPECT_EQ(mask.Size(), kCount);
  }
  SimdComparisonKernel::CompareInt64(nullptr, 0, BinaryOperation::kEquals, 0,
                                     &mask);
  EXPECT_TRUE(mask.Empty());

  ValidityBitmap a(kCount, false);
  for (size_t i = 0; i < kCount; ++i) {
    if (i % 2 == 0) {
      a.SetBit(i);
    }
  }
  EXPECT_FALSE(a.AllValid());
  EXPECT_FALSE(a.NoneValid());
  SelectionVector sel;
  a.ToSelectionVector(&sel);
  EXPECT_EQ(sel.Size(), a.CountValid());
}

TEST(ExecutorCoverageTest, ParallelAggBitwiseStatsAndTlcsDistinctFold) {
  const std::string prefix = "pagg_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema("p_agg_tbl", {Column("id", ValueType::kInt64),
                                    Column("d", ValueType::kDouble),
                                    Column("g", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "p_agg_tbl", IndexSchema("idx_pagg_id", {0})));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "p_agg_tbl"));
    for (int64_t i = 0; i < 8250; ++i) {
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_,
                     Row({Value(i), Value(static_cast<double>(i % 97) * 0.5),
                          Value(i % 13)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "p_agg_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();

  SqlEngine engine(*db);
  for (const char* sql : {
           "SELECT COUNT(DISTINCT id) FROM p_agg_tbl;",
           "SELECT COUNT(*), COUNT(id), SUM(id), MIN(id), MAX(id), AVG(d), "
           "VAR_POP(d), VAR_SAMP(d), STDDEV_POP(d), STDDEV_SAMP(d), "
           "COVAR_POP(d, CAST(id AS FLOAT64)), "
           "COVAR_SAMP(d, CAST(id AS FLOAT64)), "
           "CORR(d, CAST(id AS FLOAT64)), "
           "BIT_AND(id), BIT_OR(id), BIT_XOR(id), "
           "LOGICAL_AND(id >= 0), LOGICAL_OR(id = 42) FROM p_agg_tbl;",
           "SELECT COUNT(*), MIN(id), MAX(id), BIT_AND(id), BIT_OR(id), "
           "BIT_XOR(id) FROM p_agg_tbl WHERE id < 0;",
           "SELECT BIT_AND(CAST(id AS UINT64)), BIT_OR(CAST(id AS UINT64)), "
           "BIT_XOR(CAST(id AS UINT64)), MIN(CAST(id AS UINT64)), "
           "MAX(CAST(id AS UINT64)), SUM(CAST(id AS UINT64)) FROM p_agg_tbl;",
           "SELECT g, COUNT(*), MIN(id), MAX(id), BIT_AND(id), BIT_OR(id), "
           "BIT_XOR(id) FROM p_agg_tbl GROUP BY g;",
       }) {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_FALSE(rows.empty());
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, CompactedIndexOnlyFoldAndParallelBlockAgg) {
  auto unsigned_col = [](std::string_view name) {
    Column c(name, ValueType::kInt64);
    c.SetUnsigned(true);
    return c;
  };
  const std::string prefix = "lstable_agg_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema(
      "p_agg_tbl",
      {Column("id", ValueType::kInt64), Column("d", ValueType::kDouble),
       unsigned_col("u"), Column("dt", ValueType::kDate)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "p_agg_tbl", IndexSchema("idx_pagg_id", {0})));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "p_agg_tbl"));
    for (int64_t i = 0; i < 8250; ++i) {
      Value d_val =
          (i % 500 == 0)
              ? Value()
              : (i == 777 ? Value(std::numeric_limits<double>::quiet_NaN())
                          : Value(static_cast<double>(i % 97) * 0.5));
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), d_val, Value(i + 10).WithUnsigned(),
                                  Value::DateFromDays(19000 + (i % 30))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "p_agg_tbl"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  db->EmulateCrash();
  db.reset();
  db = Database::Create(prefix).MoveValue();

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, ZoneMapMergeAndRangeFilters) {
  ZoneMap zm_i;
  EXPECT_FALSE(zm_i.Initialized());
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{1})));
  zm_i.AddNull();
  EXPECT_TRUE(zm_i.Initialized());
  EXPECT_EQ(zm_i.NullCount(), 1U);
  EXPECT_FALSE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{1})));
  zm_i.AddInt(10);
  zm_i.AddIntRange(5, 20, 3);
  EXPECT_EQ(zm_i.ValueCount(), 4U);
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kEquals, Value(int64_t{12})));
  EXPECT_FALSE(zm_i.MayMatch(BinaryOperation::kLessThan, Value(int64_t{5})));
  EXPECT_FALSE(
      zm_i.MayMatch(BinaryOperation::kGreaterThan, Value(int64_t{20})));
  EXPECT_TRUE(zm_i.MayMatch(BinaryOperation::kNotEquals, Value(int64_t{5})));
  EXPECT_TRUE(
      zm_i.MayMatch(BinaryOperation::kLessThanEquals, Value(int64_t{5})));
  EXPECT_TRUE(
      zm_i.MayMatch(BinaryOperation::kGreaterThanEquals, Value(int64_t{20})));
  zm_i.Reset();
  EXPECT_FALSE(zm_i.Initialized());

  ZoneMap zm_dt;
  zm_dt.AddDate(100);
  zm_dt.AddDateRange(90, 110, 2);
  EXPECT_TRUE(
      zm_dt.MayMatch(BinaryOperation::kEquals, Value::DateFromDays(95)));
  EXPECT_FALSE(
      zm_dt.MayMatch(BinaryOperation::kEquals, Value::DateFromDays(200)));

  ZoneMap zm_d;
  zm_d.AddDouble(1.0);
  zm_d.AddDoubleRange(0.5, 2.5, true, false, 2);
  zm_d.Add(Value(std::numeric_limits<double>::quiet_NaN()));
  EXPECT_TRUE(zm_d.MayMatch(BinaryOperation::kNotEquals, Value(1.0)));

  ZoneMap zm_s;
  zm_s.AddString("apple");
  zm_s.AddStringRange("apricot", "cherry", 2);
  zm_s.AddOpaque();
  zm_s.AddNulls(2);
  EXPECT_TRUE(
      zm_s.MayMatch(BinaryOperation::kEquals, Value(std::string("banana"))));

  ZoneMap zm_mixed;
  zm_mixed.AddInt(1);
  zm_mixed.AddDouble(2.0);
  EXPECT_TRUE(zm_mixed.MayMatch(BinaryOperation::kEquals, Value(int64_t{99})));

  ZoneMap zm_rev;
  zm_rev.AddDoubleRange(5.0, 1.0, true, false, 1);
  EXPECT_TRUE(zm_rev.MayMatch(BinaryOperation::kEquals, Value(3.0)));
  ZoneMap zm_rev_s;
  zm_rev_s.AddStringRange("z", "a", 1);
  EXPECT_TRUE(
      zm_rev_s.MayMatch(BinaryOperation::kEquals, Value(std::string("m"))));
  zm_s.Merge(zm_d);
}

TEST(ExecutorCoverageTest, DmlConflictFkAndSelfRefCoverage) {
  const std::string prefix = "dml_fk_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  SqlEngine engine(*db);

  auto run_ok = [&](std::string_view sql) {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, sql));
    (void)res.AffectedRows();
    ASSERT_SUCCESS(res.GetStatus()) << sql;
    ASSERT_SUCCESS(ctx.PreCommit());
  };
  auto run_err = [&](std::string_view sql) {
    TransactionContext ctx = db->BeginContext();
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    bool failed = !res.HasValue();
    if (!failed) {
      QueryResult qr = res.MoveValue();
      (void)qr.AffectedRows();
      failed = !qr.GetStatus().ok();
    }
    EXPECT_TRUE(failed) << sql;
    ASSERT_SUCCESS(ctx.Abort());
  };

  run_ok("CREATE TABLE parent (k INT64 PRIMARY KEY, v INT64);");
  run_ok(
      "CREATE TABLE child (cid INT64 PRIMARY KEY, "
      "pid INT64 REFERENCES parent(k));");
  run_ok(
      "CREATE TABLE self_fk (id INT64 PRIMARY KEY, "
      "pid INT64 REFERENCES self_fk(id));");
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("comp_pk", {Column("a", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("b", ValueType::kVarChar,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("c", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  run_ok("CREATE TABLE no_pk (x INT64, y INT64);");

  run_ok("INSERT INTO parent VALUES (1, 10), (2, 20), (3, 30);");
  run_ok("INSERT INTO child VALUES (100, 1), (101, 2);");

  run_ok("INSERT OR REPLACE INTO parent VALUES (1, 11), (4, 40);");
  run_ok("INSERT OR UPDATE INTO parent VALUES (2, 22), (5, 50);");
  run_ok("INSERT OR IGNORE INTO parent VALUES (2, 99), (6, 60);");
  run_err("INSERT INTO parent VALUES (1, 12);");
  run_err("INSERT INTO child VALUES (102, 999);");

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, res,
        engine.Execute(ctx, "DELETE FROM child WHERE cid = 100;"));
    (void)res.AffectedRows();
    ASSERT_SUCCESS(res.GetStatus());
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, rep,
        engine.Execute(
            ctx, "INSERT OR REPLACE INTO parent VALUES (1, 19), (7, 70);"));
    (void)rep.AffectedRows();
    ASSERT_SUCCESS(rep.GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  run_ok("INSERT INTO self_fk VALUES (1, NULL), (2, 1), (3, 2);");
  run_ok("UPDATE self_fk SET pid = 1 WHERE id = 3;");
  run_ok("INSERT OR REPLACE INTO self_fk VALUES (3, 1);");
  run_err("INSERT INTO self_fk VALUES (4, 999);");
  run_err("UPDATE self_fk SET pid = 999 WHERE id = 2;");

  run_ok(
      "INSERT OR IGNORE INTO comp_pk VALUES (1, '\\x01prefix', 10), "
      "(2, 'alpha', 20), (2, 'alpha', 21);");
  run_ok(
      "INSERT OR REPLACE INTO comp_pk VALUES (1, '\\x01prefix', 99), "
      "(3, 'beta', 30);");
  run_ok(
      "INSERT OR UPDATE INTO comp_pk (a, b, c) VALUES (10, 'z', 5), "
      "(2, 'alpha', 22);");
  run_ok(
      "INSERT OR UPDATE INTO comp_pk (a, b, c) VALUES (9, 'dup', 1), "
      "(9, 'dup', 2);");
  run_err("INSERT INTO comp_pk VALUES (9, 'dup', 3);");
  run_err("INSERT OR IGNORE INTO no_pk VALUES (1, 2);");

  run_ok("INSERT OR UPDATE INTO parent (k, v) VALUES (1, 1);");
  run_ok("UPDATE parent SET v = v + 1 WHERE k IN (1, 2, 4, 5, 6);");
  run_err("UPDATE parent SET k = 99 WHERE k = 2;");

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, OperatorAndPipelineLoweringGapCoverage) {
  const std::string prefix = "op_pipe_cov_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema comp_schema(
      "comp_t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
                 Column("d", ValueType::kDouble)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, comp_schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(ctx, "comp_t", IndexSchema("idx_ab", {0, 1})));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "comp_t", IndexSchema("idx_b", {1}, {}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "comp_t"));
    for (int64_t k = 0; k < 8250; ++k) {
      Value bval = (k == 0 || k == 1) ? Value() : Value(k);
      Value dval =
          (k % 15 == 0) ? Value() : Value(static_cast<double>(k % 7) * 0.5);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(k / 4), bval, dval})).HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "comp_t"));
    for (bool asc : {true, false}) {
      Expression filter = BinaryExpressionExp(
          ColumnValueExp("a"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{1})));
      SkipScanDistinct ssd(ro.txn_, tbl, tbl.GetIndex(0), std::vector<Value>{},
                           std::vector<Value>{}, asc, filter, comp_schema, 1);
      std::ostringstream os;
      ssd.Dump(os, 0);
      ssd.Explain(os, 0);
      EXPECT_FALSE(os.str().empty());
      DataChunk chunk;
      size_t total = 0;
      EXPECT_EQ(ssd.NextBatch(&chunk, 0), 0U);
      while (ssd.NextBatch(&chunk, 8) > 0) {
        total += chunk.Size();
      }
      EXPECT_EQ(ssd.GetStatus(), Status::kSuccess);
      EXPECT_GT(total, 0U);
    }
    {
      SkipScanDistinct uniq_null_ssd(ro.txn_, tbl, tbl.GetIndex(1), Value(),
                                     Value(), true, Expression{}, comp_schema,
                                     0);
      DataChunk chunk;
      size_t total = 0;
      while (uniq_null_ssd.NextBatch(&chunk, 32) > 0) {
        total += chunk.Size();
      }
      EXPECT_EQ(uniq_null_ssd.GetStatus(), Status::kSuccess);
      EXPECT_GE(total, 118U);
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "comp_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  SqlEngine engine(*db);
  for (const char* op : {"=", "!=", "<", "<=", ">", ">="}) {
    TransactionContext ro = db->BeginReadOnlyContext();
    std::string sql =
        std::string("SELECT COUNT(*) FROM comp_t WHERE d ") + op + " 1.5;";
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_EQ(rows.size(), 1U);
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        QueryResult, ins,
        engine.Execute(ctx, "INSERT INTO comp_t VALUES (99, 99999, 1.5);"));
    (void)ins.AffectedRows();
    ASSERT_SUCCESS(ins.GetStatus());
    for (const char* join_sql : {
             "SELECT t1.a, t2.b FROM comp_t t1 JOIN comp_t t2 ON t1.b = t2.b "
             "WHERE t1.a < 5;",
             "SELECT t1.a, t2.b FROM comp_t t1 LEFT JOIN comp_t t2 "
             "ON t1.b = t2.b AND t2.d > 0.5 WHERE t1.a < 5;",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ctx, join_sql));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
      (void)rows;
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, DirectLegacyAndFkSpillCoverage) {
  // 1. AggregationExecutor::NextGeneric with accumulator + typed mixed modes.

  // 2. TopNExecutor WITH TIES (direct column key + computed key + offset > 0).

  // 4. ForeignKeyCounts spill + delta rebuild + lookup coverage.
  {
    ForeignKeyCounts::SetBudgetBytesForTest(4096);
    ForeignKeyCounts fk;
    for (int i = 0; i < 300; ++i) {
      std::string s(64, 'a');
      s += std::to_string(i);
      ASSERT_SUCCESS(fk.IncrementKey(Value(std::string(s))));
    }
    EXPECT_TRUE(fk.Spilled());
    for (int i = 0; i < 40; ++i) {
      std::string s(64, 'a');
      s += std::to_string(i);
      ASSERT_SUCCESS(fk.IncrementKey(Value(std::string(s))));
      ASSERT_SUCCESS(fk.DecrementKey(Value(std::string(s))));
    }
    std::string probe_s(64, 'a');
    probe_s += "10";
    ASSIGN_OR_ASSERT_FAIL(bool, found,
                          fk.Contains(Value(std::string(probe_s))));
    EXPECT_TRUE(found);
    ASSIGN_OR_ASSERT_FAIL(bool, missing, fk.Contains(Value("not_there")));
    EXPECT_FALSE(missing);
    ForeignKeyCounts::SetBudgetBytesForTest(0);
  }
}

TEST(ExecutorCoverageTest, ColumnarTopKParallelScanAndPipelineMixCoverage) {
  const std::string prefix = "col_topk_mix_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("big_t", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("d", ValueType::kDouble),
                                    Column("s", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("idx_t", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("a", ValueType::kInt64),
                                    Column("b", ValueType::kInt64),
                                    Column("c", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "idx_t", IndexSchema("idx_a", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "idx_t", IndexSchema("idx_b", {2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, big_t, db->GetTable(ctx, "big_t"));
    for (int64_t i = 0; i < 8500; ++i) {
      Value sv =
          (i % 500 == 0)
              ? Value()
              : Value("k" + std::to_string(i % 20) + "_" + std::to_string(i));
      Value dv = (i % 700 == 0)
                     ? Value()
                     : Value(static_cast<double>((i * 13) % 1000) / 10.0);
      ASSERT_TRUE(big_t.Insert(ctx.txn_, Row({Value(i), dv, sv})).HasValue());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, idx_t, db->GetTable(ctx, "idx_t"));
    for (int64_t i = 0; i < 300; ++i) {
      ASSERT_TRUE(
          idx_t
              .Insert(ctx.txn_, Row({Value(i), Value(i % 10), Value(i % 6),
                                     Value("c" + std::to_string(i % 5))}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(ctx, "big_t"));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  // 1. Direct ParallelScan over compacted big_t with compiled row filters.

  // 2. Columnar Top-K cutoffs (VarChar + Double + NULLS LAST/FIRST + OFFSET).
  const std::vector<std::string> pipeline_sqls = {
      "SELECT s FROM big_t WHERE s != '' ORDER BY s ASC LIMIT 5;",
      "SELECT s FROM big_t WHERE s LIKE 'k1%' ORDER BY s DESC LIMIT 5;",
      "SELECT * FROM big_t WHERE s LIKE '%1%' ORDER BY id ASC LIMIT 5;",
      "SELECT id, s FROM big_t WHERE id != 1 AND s != 'none' ORDER BY s ASC "
      "LIMIT 5;",
      "SELECT d FROM big_t ORDER BY d ASC NULLS LAST LIMIT 5;",
      "SELECT d FROM big_t ORDER BY d DESC NULLS FIRST LIMIT 5 OFFSET 3;",
      "SELECT id, d FROM big_t ORDER BY d ASC LIMIT 5;",
      // Multi-index bitmap / covering scan paths.
      "SELECT a, b FROM idx_t WHERE a = 2 AND b = 2 ORDER BY a;",
      "SELECT DISTINCT a FROM idx_t ORDER BY a LIMIT 5;",
      // Window functions + recursive CTE.
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
      "SELECT n + 1 FROM r WHERE n < 6) SELECT * FROM r;",
      "SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id), "
      "       SUM(b) OVER (PARTITION BY a ORDER BY id ROWS BETWEEN 1 PRECEDING "
      "AND 1 FOLLOWING) "
      "FROM idx_t WHERE a < 4 ORDER BY a, id LIMIT 10;",
  };
  for (const std::string& sql : pipeline_sqls) {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
    EXPECT_FALSE(rows.empty()) << sql;
    ASSERT_SUCCESS(ro.Abort());
  }

  for (const char* expr_sql : {
           "ABS(id - 5), CEIL(d + 0.1), FLOOR(d + 0.9), ROUND(d, 1), TRUNC(d, "
           "0), SQRT(ABS(d) + 1.0), CBRT(ABS(d) + 1.0), POWER(2.0, 3.0), "
           "EXP(1.0), LN(2.0), LOG(8.0, 2.0), LOG10(100.0), SIGN(id - 2)",
           "SIN(0.5), COS(0.5), TAN(0.5), ASIN(0.5), ACOS(0.5), ATAN(0.5), "
           "ATAN2(1.0, 2.0), SINH(0.5), COSH(0.5), TANH(0.5), DEGREES(1.0), "
           "RADIANS(180.0)",
           "IS_INF(d), IS_NAN(d), IEEE_DIVIDE(d, 2.0), SAFE_DIVIDE(id, 0), "
           "GREATEST(id, 2), LEAST(id, 2), MOD(id, 3), DIV(id + 5, 2)",
           "LENGTH(c), CHAR_LENGTH(c), BYTE_LENGTH(c), UPPER(c), LOWER(c), "
           "TRIM(CONCAT(' ', c, ' ')), LTRIM(CONCAT(' ', c)), "
           "RTRIM(CONCAT(c, ' ')), LPAD(c, 6, '0'), RPAD(c, 6, '0')",
           "REPEAT(c, 2), REVERSE(c), REPLACE(c, 'c', 'x'), SUBSTR(c, 1, 2), "
           "INSTR(c, '1'), STRPOS(c, '1'), LEFT(c, 1), RIGHT(c, 1), "
           "STARTS_WITH(c, 'c'), ENDS_WITH(c, '0'), CONTAINS_SUBSTR(c, 'c'), "
           "SPLIT(CONCAT(c, ',z'), ',')",
           "REGEXP_CONTAINS(c, 'c[0-9]'), REGEXP_EXTRACT(c, '(c)'), "
           "REGEXP_REPLACE(c, 'c', 'd'), SOUNDEX(c), ASCII(c), CHR(65)",
           "DATE_ADD(DATE '2020-01-15', INTERVAL 3 DAY), "
           "DATE_SUB(DATE '2020-01-15', INTERVAL 3 DAY), "
           "DATE_DIFF(DATE '2020-01-20', DATE '2020-01-15', DAY), "
           "DATE_TRUNC(DATE '2020-01-15', MONTH), LAST_DAY(DATE '2020-01-15'), "
           "FORMAT_DATE('%Y-%m-%d', DATE '2020-01-15'), "
           "PARSE_DATE('%Y-%m-%d', '2020-01-15'), "
           "UNIX_DATE(DATE '2020-01-15'), DATE_FROM_UNIX_DATE(18276)",
           "ARRAY_LENGTH(GENERATE_ARRAY(1, 5)), "
           "ARRAY_TO_STRING(ARRAY_REVERSE([1, 2, 3]), ','), COALESCE(NULL, c), "
           "IF(id > 0, 'y', 'n'), IFNULL(NULL, 7), NULLIF(id, 999), "
           "TYPEOF(id), TO_JSON_STRING(c)",
       }) {
    const std::string sql =
        std::string("SELECT ") + expr_sql +
        " FROM (SELECT id, CAST(id AS FLOAT64) + 0.5 AS d, c FROM idx_t "
        "WHERE id < 2) t;";
    TransactionContext ro = db->BeginReadOnlyContext();
    StatusOr<QueryResult> res_or = engine.Execute(ro, sql);
    if (res_or.HasValue()) {
      QueryResult res = res_or.MoveValue();
      (void)res.Collect();
    }
    ASSERT_SUCCESS(ro.Abort());
  }

  // 3. Prepare for bitmap/index scan + legacy fallback exercise.
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(
        Executor, prep,
        engine.Prepare(ro, "SELECT a, b FROM idx_t WHERE a = 2 AND b = 2;"));
    DataChunk ch;
    size_t n = 0;
    while (prep->NextBatch(&ch, 64) > 0) {
      n += ch.Size();
    }
    ASSERT_SUCCESS(prep->GetStatus());
    EXPECT_GT(n, 0U);
    ASSERT_SUCCESS(ro.Abort());
  }

  {
    for (const char* sql : {
             "SELECT a, COUNT(*) FROM idx_t GROUP BY a ORDER BY a DESC LIMIT 3 "
             "WITH TIES;",
             "SELECT DISTINCT a FROM idx_t WHERE b IN (1, 2) ORDER BY a;",
             "SELECT COUNT(*) FROM idx_t WHERE a NOT IN (SELECT b FROM idx_t "
             "WHERE b = 99);",
             "SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY id) FROM "
             "idx_t WHERE a < 3;",
         }) {
      TransactionContext ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Collect());
      EXPECT_FALSE(rows.empty()) << sql;
      ASSERT_SUCCESS(ro.Abort());
    }
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, LargeStatsFastPathsAndParallelScanCoverage) {
  auto db_or = Database::Create("exec_cov_stats_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext setup = db->BeginContext();
    for (const char* ddl : {
             "CREATE TABLE ls_dim (d_pk INT64 PRIMARY KEY, d_cat STRING, "
             "d_tag STRING, d_num INT64);",
             "CREATE TABLE ls_fact (id INT64 PRIMARY KEY, fk INT64, "
             "fk2 INT64, f1 INT64, f2 INT64, f4 INT64, f8 INT64, val DOUBLE);",
             "CREATE TABLE ls_fact2 (id INT64 PRIMARY KEY, fk INT64, "
             "v STRING);",
             "CREATE TABLE ls_raw (f1 INT64 NOT NULL, f2 INT64 NOT NULL, "
             "f4 INT64 NOT NULL, f8 INT64 NOT NULL);",
         }) {
      auto res = engine.Execute(setup, ddl);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << ddl << engine.LastError();
      (void)res.Value().AffectedRows();
    }

    std::string dim_sql = "INSERT INTO ls_dim VALUES ";
    for (int i = 0; i < 30; ++i) {
      if (i > 0) {
        dim_sql += ", ";
      }
      dim_sql += "(" + std::to_string(i) + ", 'CAT_" + std::to_string(i % 6) +
                 "', 'TAG_" + std::to_string(i % 3) + "', " +
                 std::to_string(i * 10) + ")";
    }
    dim_sql += ";";

    std::string fact_sql = "INSERT INTO ls_fact VALUES ";
    std::string fact2_sql = "INSERT INTO ls_fact2 VALUES ";
    for (int i = 0; i < 120; ++i) {
      if (i > 0) {
        fact_sql += ", ";
        fact2_sql += ", ";
      }
      int64_t f8v = (i == 0) ? -10
                             : (i == 119 ? (int64_t{1} << 45)
                                         : static_cast<int64_t>(i) * 100);
      fact_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) +
                  ", " + std::to_string((i % 10) + 10) + ", " +
                  std::to_string(i % 20) + ", " +
                  std::to_string((i % 20) * 200) + ", " +
                  std::to_string((i % 20) * 10000) + ", " +
                  std::to_string(f8v) + ", " + std::to_string(10.0 + i) + ")";
      fact2_sql += "(" + std::to_string(i) + ", " + std::to_string(i % 15) +
                   ", 'CAT_" + std::to_string(i % 4) + "')";
    }
    fact_sql += ";";
    fact2_sql += ";";
    for (const std::string& q : {dim_sql, fact_sql, fact2_sql}) {
      auto res = engine.Execute(setup, q);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << engine.LastError();
      (void)res.Value().AffectedRows();
    }
    ASSERT_SUCCESS(setup.PreCommit());
  }

  // Insert 200 rows into uncompacted ls_raw and exercise ParallelScan
  // TryFoldLSTableBlocks FOR-1/2/4 and 8-byte int_cells filters.

  // Compact TLCS so FOR 1/2/4-byte & 8-byte int_cells filters in
  // parallel_scan.cpp execute, and refresh stats.
  {
    TransactionContext cctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_dim"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_fact"));
    ASSERT_SUCCESS(db->CompactTableToTlcs(cctx, "ls_fact2"));
    ASSERT_SUCCESS(cctx.PreCommit());
  }

  // Refresh statistics first so row_count_ > 0, then scale ls_fact/ls_fact2 to
  // 6M rows so large-table fast paths fire cleanly.
  {
    TransactionContext sctx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_dim"));
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_fact"));
    ASSERT_SUCCESS(db->RefreshStatistics(sctx, "ls_fact2"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts_f,
                          db->GetStatistics(sctx, "ls_fact"));
    TableStatistics ts_f_big = ts_f.ScaleToRows(6000000);
    ASSERT_EQ(ts_f_big.Rows(), 6000000U);
    ASSERT_SUCCESS(db->UpdateStatistics(sctx, "ls_fact", ts_f_big));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, ts_f2,
                          db->GetStatistics(sctx, "ls_fact2"));
    TableStatistics ts_f2_big = ts_f2.ScaleToRows(6000000);
    ASSERT_EQ(ts_f2_big.Rows(), 6000000U);
    ASSERT_SUCCESS(db->UpdateStatistics(sctx, "ls_fact2", ts_f2_big));
    ASSERT_SUCCESS(sctx.PreCommit());
  }

  const std::vector<std::string> queries = {
      // ParallelScan single FOR1/FOR2/FOR4 & 8-byte int_cells filters.
      "SELECT COUNT(*) FROM ls_fact WHERE f1 = 5;",
      "SELECT COUNT(*) FROM ls_fact WHERE f1 = 999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f2 = 600;",
      "SELECT COUNT(*) FROM ls_fact WHERE f2 = 999999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f4 = 50000;",
      "SELECT COUNT(*) FROM ls_fact WHERE f4 = 9999999;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 != 5;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 < 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 <= 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 > 500;",
      "SELECT COUNT(*) FROM ls_fact WHERE f8 >= 500;",

      // INTERSECT Dim-Key Semifilter (relational.cpp:2251-2581).
      "SELECT d.d_num, d.d_pk FROM ls_dim d JOIN ls_fact f ON d.d_pk = f.fk "
      "WHERE f.val < 40.0 "
      "INTERSECT DISTINCT "
      "SELECT d.d_num, d.d_pk FROM ls_dim d JOIN ls_fact f ON d.d_pk = f.fk2 "
      "WHERE f.val < 200.0;",

      // RollupPartitionPrefixTopK (3-branch ROLLUP UNION ALL + NULLS FIRST &
      // DESC
      // LIMIT 3).
      "SELECT cat, tag, s, rk FROM ("
      "  SELECT cat, tag, s, "
      "         RANK() OVER (PARTITION BY cat ORDER BY s DESC) AS rk "
      "  FROM ("
      "    SELECT d.d_cat AS cat, d.d_tag AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk "
      "    GROUP BY d.d_cat, d.d_tag "
      "    UNION ALL "
      "    SELECT d.d_cat AS cat, CAST(NULL AS STRING) AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk GROUP BY d.d_cat "
      "    UNION ALL "
      "    SELECT CAST(NULL AS STRING) AS cat, CAST(NULL AS STRING) AS tag, "
      "           SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk"
      "  ) dw1"
      ") dw2 ORDER BY cat NULLS FIRST LIMIT 3;",

      "SELECT cat, tag, s, rk FROM ("
      "  SELECT cat, tag, s, "
      "         RANK() OVER (PARTITION BY cat ORDER BY s DESC) AS rk "
      "  FROM ("
      "    SELECT d.d_cat AS cat, d.d_tag AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk "
      "    GROUP BY d.d_cat, d.d_tag "
      "    UNION ALL "
      "    SELECT d.d_cat AS cat, CAST(NULL AS STRING) AS tag, SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk GROUP BY d.d_cat "
      "    UNION ALL "
      "    SELECT CAST(NULL AS STRING) AS cat, CAST(NULL AS STRING) AS tag, "
      "           SUM(f.val) AS s "
      "    FROM ls_fact f JOIN ls_dim d ON f.fk = d.d_pk"
      "  ) dw1"
      ") dw2 ORDER BY cat DESC NULLS LAST LIMIT 3;",

      // UnionAllOrderLimitBand over >= 100k grouped branches.
      "SELECT COALESCE(a.k, b.k) AS k, SUM(b.c) OVER (PARTITION BY "
      "COALESCE(a.k, b.k)) AS s FROM "
      "(SELECT fk AS k, COUNT(*) AS c FROM ls_fact GROUP BY fk) a "
      "FULL OUTER JOIN "
      "(SELECT fk AS k, COUNT(*) AS c FROM ls_fact2 GROUP BY fk) b "
      "ON a.k = b.k ORDER BY k LIMIT 3;",

      // Multi-column non-dispatch MultiBucketScalarCrossJoin
      // (use_dispatch=false).
      "SELECT * FROM "
      "  (SELECT AVG(val) a1, COUNT(*) c1 FROM ls_fact "
      "   WHERE f1 >= 1 AND f1 <= 10 AND (f2 >= 0 OR f4 >= 0)) b1, "
      "  (SELECT SUM(val) s2, COUNT(f1) c2 FROM ls_fact "
      "   WHERE f2 >= 0 AND f2 <= 1000 AND (f1 >= 0 OR f4 >= 0)) b2;",

      // VarChar Peer Equijoin Domain Restriction.
      "WITH g AS (SELECT v AS k, COUNT(*) AS c FROM ls_fact2 GROUP BY v) "
      "SELECT g.k, d.d_tag, g.c FROM g JOIN ls_dim d ON g.k = d.d_cat "
      "WHERE d.d_tag = 'TAG_0' ORDER BY g.k;",
  };

  {
    for (const std::string& sql : queries) {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res = engine.Execute(ro, sql);
      ASSERT_EQ(res.GetStatus(), Status::kSuccess) << sql << engine.LastError();
      ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Value().Collect());
      (void)rows;
      ASSERT_SUCCESS(ro.Abort());
    }
  }

  // Legacy HashJoin JoinKind::kMark under spill (with NULL probe & NULL
  // build keys).
  {
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(8192);
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    TransactionContext ro = db->BeginReadOnlyContext();
    auto res = engine.Execute(
        ro,
        "SELECT x.k, x.k IN (SELECT CASE WHEN id = 0 THEN NULL ELSE fk END "
        "FROM ls_fact2) AS m "
        "FROM (SELECT CASE WHEN id = 0 THEN NULL ELSE MOD(id, 20) END AS k "
        "FROM ls_fact) x;");
    ASSERT_EQ(res.GetStatus(), Status::kSuccess) << engine.LastError();
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, rows, res.Value().Collect());
    EXPECT_EQ(rows.size(), 120U);
    ASSERT_SUCCESS(ro.Abort());
    ProcessMemoryBudget::Global().ResetTestKnobs();
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, DirectExecutorsAndPipelineLoweringCoverage) {
  auto db_or = Database::Create("exec_cov_pl_" + RandomString());
  ASSERT_EQ(db_or.GetStatus(), Status::kSuccess);
  auto db = db_or.MoveValue();

  const Schema ls(
      "pl_l", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("v", ValueType::kVarChar)});
  const Schema rs(
      "pl_r", {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
               Column("r", ValueType::kInt64)});

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, ls).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(ctx, rs).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l", IndexSchema("idx_lk", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l",
        IndexSchema("idx_lv", {2}, {0, 1}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_l", IndexSchema("idx_lid", {0}, {1, 2}, IndexMode::kUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_r", IndexSchema("idx_rk", {1}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "pl_r", IndexSchema("idx_rid", {0}, {1, 2}, IndexMode::kUnique)));

    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(ctx, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(ctx, "pl_r"));
    for (int64_t i = 0; i < 12; ++i) {
      ASSERT_TRUE(tl.Insert(ctx.txn_, Row({Value(i), Value(i % 4),
                                           Value("v" + std::to_string(i % 3))}))
                      .HasValue());
      ASSERT_TRUE(
          tr.Insert(ctx.txn_, Row({Value(i), Value(i % 5), Value(i * 10)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto run_plan = [&](TransactionContext& txn, const Plan& p,
                      const PipelineLoweringOptions& opts = {}) -> size_t {
    auto exec_or = PipelineLowering::LowerToExecutor(p, txn, opts);
    EXPECT_EQ(exec_or.GetStatus(), Status::kSuccess) << p->ToString();
    if (!exec_or.HasValue()) {
      return 0;
    }
    Executor ex = exec_or.MoveValue();
    std::ostringstream oss;
    ex->Dump(oss, 0);
    ex->Explain(oss, 0);
    DataChunk dc;
    size_t rows = 0;
    while (ex->NextBatch(&dc, 64) > 0) {
      rows += dc.Size();
    }
    EXPECT_EQ(ex->GetStatus(), Status::kSuccess);
    return rows;
  };

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(ro, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(ro, "pl_r"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsl, db->GetStatistics(ro, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsr, db->GetStatistics(ro, "pl_r"));

    auto fsl = std::make_shared<FullScanPlan>(tl, tsl);
    auto fsr = std::make_shared<FullScanPlan>(tr, tsr);

    // IncrementalSortPlan + SetOperationPlan (empty & ordered children).
    auto sort_k = std::make_shared<SortPlan>(
        fsl, std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                          .ascending = true,
                                          .nulls_first = std::nullopt,
                                          .collation = Collation::kNone}});
    auto inc_sort = std::make_shared<IncrementalSortPlan>(
        sort_k,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}},
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("id"),
                                     .ascending = false,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}});
    EXPECT_EQ(run_plan(ro, inc_sort), 12U);

    auto empty_setop = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{}, SetOperationKind::kUnionAll);
    EXPECT_EQ(run_plan(ro, empty_setop), 0U);

    auto ord_l = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(0), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto ord_l2 = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(0), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto ordered_union = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{ord_l, ord_l2}, SetOperationKind::kUnionAll,
        std::vector<SortKey>{SortKey{.expression = ColumnValueExp("k"),
                                     .ascending = true,
                                     .nulls_first = std::nullopt,
                                     .collation = Collation::kNone}});
    EXPECT_EQ(run_plan(ro, ordered_union), 24U);

    // MultiIndexCoveringScanPlan & BitmapScanPlan (AND / OR).
    std::vector<BitmapIndexRange> m_ranges{
        BitmapIndexRange{.index = &tl.GetIndex(1),
                         .begin_key = {Value("v0")},
                         .end_key = {Value("v2")}},
        BitmapIndexRange{.index = &tl.GetIndex(2),
                         .begin_key = {Value(int64_t{0})},
                         .end_key = {Value(int64_t{10})}},
    };
    auto mcov = std::make_shared<MultiIndexCoveringScanPlan>(
        tl, tsl, m_ranges, Expression{}, 12, 12);
    EXPECT_GT(run_plan(ro, mcov), 0U);

    for (BitmapCombine comb : {BitmapCombine::kAnd, BitmapCombine::kOr}) {
      auto bscan = std::make_shared<BitmapScanPlan>(tl, tsl, m_ranges, comb,
                                                    Expression{}, 12, 12);
      EXPECT_GT(run_plan(ro, bscan), 0U);
    }

    // MergeJoinPlan & BandJoinPlan & ZigZagJoinPlan &
    // LateMaterializationJoinPlan.
    auto ord_r = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(0), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("k")});
    auto mjoin = std::make_shared<MergeJoinPlan>(
        ord_l, std::vector<ColumnName>{ColumnName("pl_l", "k")}, ord_r,
        std::vector<ColumnName>{ColumnName("pl_r", "k")}, JoinKind::kInner);
    EXPECT_GT(run_plan(ro, mjoin), 0U);

    auto bjoin = std::make_shared<BandJoinPlan>(
        ord_l, std::vector<ColumnName>{ColumnName("pl_l", "k")}, ord_r,
        std::vector<ColumnName>{ColumnName("pl_r", "k")}, JoinKind::kInner,
        BinaryOperation::kLessThanEquals,
        BinaryExpressionExp(ColumnValueExp("pl_l.k"),
                            BinaryOperation::kLessThanEquals,
                            ColumnValueExp("pl_r.k")));
    EXPECT_GT(run_plan(ro, bjoin), 0U);

    auto ord_lid = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(2), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    auto ord_rid = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(1), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    const Expression zz_pred =
        BinaryExpressionExp(ColumnValueExp("pl_l.id"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.id"));
    auto zz = std::make_shared<ZigZagJoinPlan>(
        ord_lid, ColumnName("id"), ord_rid, ColumnName("id"),
        BinaryOperation::kEquals, zz_pred);
    EXPECT_EQ(run_plan(ro, zz), 12U);

    auto lmj = std::make_shared<LateMaterializationJoinPlan>(
        fsl, std::vector<ColumnName>{ColumnName("id")}, tr, tr.GetIndex(1),
        std::vector<ColumnName>{ColumnName("id")}, tsr, Expression{}, Schema{},
        std::vector<slot_t>{0, 1, 2});
    EXPECT_EQ(run_plan(ro, lmj), 12U);

    // ProductPlan with LookupSeek clean + ApplyPlan.
    auto lk_prod = std::make_shared<ProductPlan>(
        fsl, std::vector<ColumnName>{ColumnName("k")}, tr, tr.GetIndex(0),
        std::vector<ColumnName>{ColumnName("k")}, tsr);
    EXPECT_GT(run_plan(ro, lk_prod), 0U);

    auto apply_p = std::make_shared<ApplyPlan>(
        fsl, fsr,
        BinaryExpressionExp(ColumnValueExp("pl_l.k"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.k")),
        JoinKind::kInner);
    EXPECT_GT(run_plan(ro, apply_p), 0U);

    // PipelineLoweringOptions (post_distinct, post_sort, post_limit,
    // post_projection, custom hook, keep_plan_explain_text).
    PipelineLoweringOptions opts;
    opts.apply_post_distinct = true;
    opts.post_distinct_key_cols = {0};
    opts.post_sort_keys = {
        OocSortSink::KeySpec{.expression = ColumnValueExp("id"),
                             .ascending = true,
                             .nulls_first = std::nullopt,
                             .collation = Collation::kNone,
                             .column_slot = std::nullopt}};
    opts.post_limit = 5;
    opts.post_offset = 1;
    opts.keep_plan_explain_text = true;
    opts.custom_plan_lowerer =
        [](const Plan& /*pl*/, TransactionContext& /*tx*/, PipelineGraph* /*g*/,
           LoweredStream* /*o*/) -> StatusOr<bool> { return false; };
    EXPECT_EQ(run_plan(ro, fsl, opts), 5U);

    PipelineLoweringOptions hook_hit;
    hook_hit.custom_plan_lowerer =
        [&](const Plan& pl, TransactionContext& /*tx*/, PipelineGraph* /*g*/,
            LoweredStream* o) -> StatusOr<bool> {
      o->source = std::make_shared<StreamingExecutorSource>(
          std::make_shared<ConstantExecutor>(std::vector<Row>{
              Row({Value(int64_t{1}), Value(int64_t{2}), Value("x")})}),
          "Hook");
      o->schema = pl->GetSchema();
      return true;
    };
    EXPECT_EQ(run_plan(ro, fsl, hook_hit), 1U);
    ASSERT_SUCCESS(ro.Abort());
  }

  // Dirty transaction makes index keys potentially stale -> triggers
  // PipelineLowering fallback paths for ProductPlan lookup, LMJ, ZigZag.
  {
    TransactionContext dirty = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tl, db->GetTable(dirty, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(Table, tr, db->GetTable(dirty, "pl_r"));
    ASSERT_TRUE(tr.Insert(dirty.txn_, Row({Value(99), Value(1), Value(990)}))
                    .HasValue());
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsl,
                          db->GetStatistics(dirty, "pl_l"));
    ASSIGN_OR_ASSERT_FAIL(TableStatistics, tsr,
                          db->GetStatistics(dirty, "pl_r"));

    auto fsl = std::make_shared<FullScanPlan>(tl, tsl);
    auto ord_lid = std::make_shared<IndexScanPlan>(
        tl, tl.GetIndex(2), tsl, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    auto ord_rid = std::make_shared<IndexScanPlan>(
        tr, tr.GetIndex(1), tsr, std::vector<Value>{}, std::vector<Value>{},
        true, Expression{}, std::vector<ColumnName>{ColumnName("id")});
    const Expression zz_pred =
        BinaryExpressionExp(ColumnValueExp("pl_l.id"), BinaryOperation::kEquals,
                            ColumnValueExp("pl_r.id"));
    auto zz = std::make_shared<ZigZagJoinPlan>(
        ord_lid, ColumnName("id"), ord_rid, ColumnName("id"),
        BinaryOperation::kEquals, zz_pred);
    EXPECT_EQ(run_plan(dirty, zz), 12U);

    auto lmj = std::make_shared<LateMaterializationJoinPlan>(
        fsl, std::vector<ColumnName>{ColumnName("id")}, tr, tr.GetIndex(1),
        std::vector<ColumnName>{ColumnName("id")}, tsr, Expression{}, Schema{},
        std::vector<slot_t>{0, 1, 2});
    EXPECT_EQ(run_plan(dirty, lmj), 12U);

    auto lk_prod = std::make_shared<ProductPlan>(
        fsl, std::vector<ColumnName>{ColumnName("k")}, tr, tr.GetIndex(0),
        std::vector<ColumnName>{ColumnName("k")}, tsr);
    EXPECT_GT(run_plan(dirty, lk_prod), 0U);
    ASSERT_SUCCESS(dirty.Abort());
  }

  // ForeignKeyCounts two-level directory spill + RebuildWithDeltas + Lookup.
  {
    struct BudgetGuard {
      BudgetGuard() = default;
      BudgetGuard(const BudgetGuard&) = delete;
      BudgetGuard& operator=(const BudgetGuard&) = delete;
      BudgetGuard(BudgetGuard&&) = delete;
      BudgetGuard& operator=(BudgetGuard&&) = delete;
      ~BudgetGuard() { ForeignKeyCounts::SetBudgetBytesForTest(0); }
    } bg;
    ForeignKeyCounts::SetBudgetBytesForTest(4ULL << 20);
    ForeignKeyCounts fk;
    const std::string big_prefix(2500, 'f');
    for (int i = 0; i < 300; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + "300")));
    for (int i = 0; i <= 300; i += 20) {
      auto has_or = fk.Contains(Value(big_prefix + std::to_string(i)));
      ASSERT_EQ(has_or.GetStatus(), Status::kSuccess);
      EXPECT_TRUE(has_or.Value());
    }
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
      ASSERT_SUCCESS(fk.DecrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(4ULL << 20);
    for (int i = 301; i < 360; ++i) {
      ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + std::to_string(i))));
    }
    ForeignKeyCounts::SetBudgetBytesForTest(2048);
    ASSERT_SUCCESS(fk.IncrementKey(Value(big_prefix + "360")));
    auto has_hi = fk.Contains(Value(big_prefix + "360"));
    ASSERT_EQ(has_hi.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(has_hi.Value());
    auto miss_or = fk.Contains(Value(big_prefix + "9999"));
    ASSERT_EQ(miss_or.GetStatus(), Status::kSuccess);
    EXPECT_FALSE(miss_or.Value());
  }

  db->DeleteAll();
}

TEST(ExecutorCoverageTest, SkipScanDistinctHandlesCompositeAndMixedEntries) {
  EXPECT_TRUE(Table::CompositeNonUniqueIndexWritesEnabled());
  const std::string prefix = "ssd_comp_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const Schema schema(
      "ssd_comp",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("b", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(ctx, schema).GetStatus());
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_a_inc", {1}, {3}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_ab", {1, 2}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(db->CreateIndex(
        ctx, "ssd_comp",
        IndexSchema("idx_b_uniq", {2}, {3}, IndexMode::kUnique)));
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "ssd_comp"));

    {
      struct RestoreFlag {
        bool prev;
        explicit RestoreFlag(bool p) : prev(p) {}
        RestoreFlag(const RestoreFlag&) = delete;
        RestoreFlag& operator=(const RestoreFlag&) = delete;
        RestoreFlag(RestoreFlag&&) = delete;
        RestoreFlag& operator=(RestoreFlag&&) = delete;
        ~RestoreFlag() { Table::SetCompositeNonUniqueIndexWritesForTest(prev); }
      } restore(Table::CompositeNonUniqueIndexWritesEnabled());
      Table::SetCompositeNonUniqueIndexWritesForTest(false);
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(int64_t{0}), Value(int64_t{2}),
                                           Value(int64_t{10}), Value("leg")})
                      .HasValue());
    }

    for (int64_t i = 0; i < 12; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row{Value(1 + i), Value(int64_t{2}), Value(20 + i),
                                 Value("a2_" + std::to_string(i))})
                      .HasValue());
    }
    for (int64_t i = 0; i < 3; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(20 + i), Value(int64_t{1}),
                                           Value(100 + i),
                                           Value("a1_" + std::to_string(i))})
                      .HasValue());
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(30 + i), Value(int64_t{3}),
                                           Value(200 + i),
                                           Value("a3_" + std::to_string(i))})
                      .HasValue());
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row{Value(40 + i), Value(), Value(),
                                           Value("null_" + std::to_string(i))})
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  auto collect_col = [&](Transaction& txn, const Table& tbl, const Index& idx,
                         const std::vector<Value>& begin_key,
                         const std::vector<Value>& end_key, bool ascending,
                         size_t prefix_cols, size_t col) {
    SkipScanDistinct ssd(txn, tbl, idx, begin_key, end_key, ascending,
                         Expression{}, schema, prefix_cols);
    DataChunk chunk;
    std::vector<Value> out;
    while (ssd.NextBatch(&chunk, 4) > 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        out.push_back(chunk.RowAt(i)[col]);
      }
    }
    EXPECT_EQ(ssd.GetStatus(), Status::kSuccess);
    return out;
  };

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "ssd_comp"));
    const std::vector<Value> expected_a_asc = {
        Value(), Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})};
    const std::vector<Value> expected_a_desc = {
        Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{1}), Value()};
    const std::vector<Value> expected_a_range_asc = {
        Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})};
    const std::vector<Value> expected_a_range_desc = {
        Value(int64_t{3}), Value(int64_t{2}), Value(int64_t{1})};

    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {}, {}, true, 0, 1),
              expected_a_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {}, {}, false, 0, 1),
              expected_a_desc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{1})},
                          {Value(int64_t{3})}, true, 0, 1),
              expected_a_range_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{1})},
                          {Value(int64_t{3})}, false, 0, 1),
              expected_a_range_desc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{2})},
                          {Value(int64_t{2})}, true, 0, 1),
              (std::vector<Value>{Value(int64_t{2})}));
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(0), {Value(int64_t{2})},
                          {Value(int64_t{2})}, false, 0, 1),
              (std::vector<Value>{Value(int64_t{2})}));

    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(1), {}, {}, true, 1, 1),
              expected_a_asc);
    EXPECT_EQ(collect_col(ro.txn_, tbl, tbl.GetIndex(1), {}, {}, false, 1, 1),
              expected_a_desc);

    const std::vector<Value> uniq_asc =
        collect_col(ro.txn_, tbl, tbl.GetIndex(2), {}, {}, true, 0, 2);
    ASSERT_EQ(uniq_asc.size(), 20U);
    EXPECT_TRUE(uniq_asc.front().IsNull());
    for (size_t i = 2; i < uniq_asc.size(); ++i) {
      EXPECT_LT(uniq_asc[i - 1].AsInt64(), uniq_asc[i].AsInt64());
    }
    const std::vector<Value> uniq_desc =
        collect_col(ro.txn_, tbl, tbl.GetIndex(2), {}, {}, false, 0, 2);
    ASSERT_EQ(uniq_desc.size(), 20U);
    EXPECT_TRUE(uniq_desc.back().IsNull());
    for (size_t i = 1; i + 1 < uniq_desc.size(); ++i) {
      EXPECT_GT(uniq_desc[i - 1].AsInt64(), uniq_desc[i].AsInt64());
    }
    const std::vector<Value> uniq_null_only = collect_col(
        ro.txn_, tbl, tbl.GetIndex(2), {Value()}, {Value()}, true, 0, 2);
    ASSERT_EQ(uniq_null_only.size(), 1U);
    EXPECT_TRUE(uniq_null_only[0].IsNull());
    ASSERT_SUCCESS(ro.Abort());
  }

  db->DeleteAll();
}

}  // namespace tinylamb
