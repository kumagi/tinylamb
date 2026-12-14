/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <format>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/build_input_internal.hpp"
#include "executor/detail/columnar_join.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/columnar_tlcs_internal.hpp"
#include "executor/detail/disjunctive_join_branches.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/partitioned_aggregate_internal.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "table/lstable_bridge.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

struct BudgetResetGuard {
  explicit BudgetResetGuard(size_t bytes, bool always_spill = false)
      : always_spill_(always_spill) {
    if (always_spill_) {
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
    }
    QueryMemoryBudget::Global().ResetForTest(bytes);
  }
  BudgetResetGuard(const BudgetResetGuard&) = delete;
  BudgetResetGuard& operator=(const BudgetResetGuard&) = delete;
  BudgetResetGuard(BudgetResetGuard&&) = delete;
  BudgetResetGuard& operator=(BudgetResetGuard&&) = delete;
  ~BudgetResetGuard() {
    QueryMemoryBudget::Global().ResetForTest(0);
    if (always_spill_) {
      ProcessMemoryBudget::Global().SetTestAlwaysSpill(false);
    }
  }
  bool always_spill_{false};
};

std::shared_ptr<SelectStatement> ParseSelectStmt(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    ADD_FAILURE() << sql << ": " << parsed.error;
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    ADD_FAILURE() << sql << ": " << ast.GetStatus();
    return nullptr;
  }
  auto stmt = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  if (!stmt.HasValue()) {
    ADD_FAILURE() << sql << ": " << stmt.GetStatus();
    return nullptr;
  }
  auto owned = stmt.MoveValue();
  auto sel = std::dynamic_pointer_cast<SelectStatement>(
      std::shared_ptr(std::move(owned)));
  EXPECT_NE(sel, nullptr) << sql;
  return sel;
}

std::vector<Row> RunRelationalSql(TransactionContext& ctx,
                                  std::string_view sql) {
  auto sel = ParseSelectStmt(sql);
  if (!sel) {
    return {};
  }
  RelationalExecutor re(ctx, std::move(sel));
  std::vector<Row> rows;
  DataChunk chunk;
  while (re.NextBatch(&chunk) != 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      rows.push_back(chunk.RowAt(i));
    }
  }
  EXPECT_EQ(re.GetStatus(), Status::kSuccess) << sql << ": " << re.GetStatus();
  return rows;
}

TEST(ExecutorDetailDirectPart5Test, TimestampVariantsBypassPlainHash) {
  using relational_detail::disjunctive_detail::PlainHashableVarChar;

  EXPECT_FALSE(PlainHashableVarChar(Value("2026-01-01t01:00:00+01:00")));
  EXPECT_FALSE(PlainHashableVarChar(Value("\t2026-01-01T00:00:00Z")));
  EXPECT_TRUE(PlainHashableVarChar(Value("regular")));
}

TEST(ExecutorDetailDirectPart5Test, ColumnarSliceAppendValueAndStructCoverage) {
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::MaterializeColumnarTableToRows;
  using relational_detail::SliceColumnarTable;

  ChunkStringArena arena;

  {
    ColumnarColumn col_const;
    col_const.SetConstantInt(ValueType::kInt64, false, 7, 1);
    col_const.AppendValue(Value(int64_t{7}), &arena, 1);
    col_const.AppendValue(Value(int64_t{9}), &arena, 2);
    EXPECT_EQ(col_const.encoding, ColumnarColumn::Encoding::kFlat);

    ColumnarColumn col_null_up;
    col_null_up.Init(ValueType::kNull, false, false, 0);
    col_null_up.AppendValue(Value(), &arena, 0);
    col_null_up.AppendValue(Value::DateFromDays(19797), &arena, 1);
    col_null_up.AppendValue(Value("wrong_type"), &arena, 2);
    EXPECT_FALSE(col_null_up.is_uniform);

    auto make_u64 = [](int64_t x) {
      Value v(x);
      v.SetUnsigned();
      return v;
    };
    ColumnarColumn col_u_up;
    col_u_up.Init(ValueType::kNull, false, false, 0);
    col_u_up.AppendValue(make_u64(11), &arena, 0);
    col_u_up.AppendValue(Value(), &arena, 1);
    col_u_up.AppendValue(make_u64(22), &arena, 2);
    col_u_up.AppendValue(Value(int64_t{-1}), &arena, 3);
    EXPECT_FALSE(col_u_up.is_uniform);

    ColumnarColumn col_d_up;
    col_d_up.Init(ValueType::kNull, false, false, 0);
    col_d_up.AppendValue(Value(1.5), &arena, 0);
    col_d_up.AppendNull(1);
    col_d_up.AppendValue(Value(2.5), &arena, 2);
    EXPECT_TRUE(col_d_up.has_null);

    ColumnarColumn col_s_up;
    col_s_up.Init(ValueType::kNull, false, false, 0);
    col_s_up.AppendValue(Value("abc"), &arena, 0);
    col_s_up.AppendNull(1);
    col_s_up.AppendValue(Value(), &arena, 2);
    col_s_up.AppendValue(Value("def"), &arena, 3);
    EXPECT_EQ(col_s_up.strings.size(), 4U);

    ColumnarColumn col_cnull;
    col_cnull.SetConstantNull(ValueType::kInt64, false, false, 1);
    col_cnull.AppendNull(1);
    col_cnull.AppendValue(Value(), &arena, 2);
    col_cnull.AppendValue(Value(int64_t{4}), &arena, 3);
    EXPECT_EQ(col_cnull.encoding, ColumnarColumn::Encoding::kFlat);

    ColumnarColumn col_cdbl;
    col_cdbl.SetConstantDouble(3.25, 1);
    col_cdbl.AppendValue(Value(3.25), &arena, 1);
    col_cdbl.AppendNull(2);
    EXPECT_EQ(col_cdbl.doubles.size(), 3U);

    ColumnarColumn col_cstr;
    col_cstr.SetConstantString("same", false, 1);
    col_cstr.AppendValue(Value("same"), &arena, 1);
    col_cstr.AppendValue(Value("other"), &arena, 2);
    EXPECT_EQ(col_cstr.strings.size(), 3U);

    ColumnarColumn sub_non_uniform_src;
    sub_non_uniform_src.Init(ValueType::kInt64, false, false, 0);
    sub_non_uniform_src.is_uniform = false;
    sub_non_uniform_src.fallback = {Value("hello_world"), Value(), Value("hi")};
    ColumnarColumn sub_dst;
    sub_dst.Init(ValueType::kNull, false, false, 0);
    EXPECT_TRUE(sub_dst.AppendSubstringFrom(sub_non_uniform_src, 0, nullptr, 3,
                                            1, 5, true, 0));
    ColumnarColumn sub_bad_src;
    sub_bad_src.Init(ValueType::kInt64, false, false, 0);
    sub_bad_src.is_uniform = false;
    sub_bad_src.fallback = {Value(int64_t{99})};
    EXPECT_FALSE(sub_dst.AppendSubstringFrom(sub_bad_src, 0, nullptr, 1, 1, 1,
                                             false, 3));
  }

  {
    auto src_tbl = std::make_shared<ColumnarTable>();
    ColumnarChunk src_ch;
    src_ch.rows = 8;
    ColumnarColumn src_c;
    src_c.Init(ValueType::kInt64, false, false, 8);
    for (int64_t i = 0; i < 8; ++i) {
      src_c.ints.push_back(i * 10);
    }
    src_ch.columns.push_back(std::move(src_c));
    src_tbl->AppendChunk(std::move(src_ch));

    auto owner = std::make_shared<std::vector<uint8_t>>(8, 0);
    for (size_t i = 0; i < 8; ++i) {
      (*owner)[i] = static_cast<uint8_t>(i);
    }
    auto nulls_owner = std::make_shared<std::vector<uint8_t>>(8, 0);
    (*nulls_owner)[3] = 1;

    auto dict = std::make_shared<LSTableColumnDictionary>();
    dict->active = true;
    dict->value_type = ValueType::kVarChar;
    for (size_t i = 0; i < 8; ++i) {
      dict->entries.push_back("d_" + std::to_string(i));
    }

    auto gi_valid = std::make_shared<ChunkGatherIndex>();
    gi_valid->source_table = src_tbl;
    gi_valid->has_null = true;
    for (uint32_t i = 0; i < 8; ++i) {
      gi_valid->src_chunks.push_back(0);
      gi_valid->src_rows.push_back(i == 4 ? ChunkGatherIndex::kNullRow : i);
    }

    auto gi_short = std::make_shared<ChunkGatherIndex>();
    gi_short->source_table = src_tbl;
    gi_short->src_chunks = {0, 0};
    gi_short->src_rows = {0, 1};

    ColumnarChunk mixed;
    mixed.rows = 8;
    ColumnarColumn kc;
    kc.SetConstantInt(ValueType::kInt64, false, 42, 8);
    ColumnarColumn kfor;
    kfor.SetBorrowedFrameOfReference(owner, ValueType::kInt64, false, 1, 100,
                                     owner->data(), true, nulls_owner->data(),
                                     8);
    ColumnarColumn kdict;
    kdict.SetBorrowedNarrowDict(dict.get(), dict, ValueType::kVarChar, false,
                                false, true, owner->data(), nulls_owner->data(),
                                8);
    ColumnarColumn kg_ok;
    kg_ok.SetGathered(gi_valid, 0, ValueType::kInt64, false, false, true, true);
    ColumnarColumn kg_short;
    kg_short.SetGathered(gi_short, 0, ValueType::kInt64, false, false, true,
                         false);
    ColumnarColumn kflat;
    kflat.Init(ValueType::kInt64, false, false, 8);
    for (int64_t i = 0; i < 8; ++i) {
      kflat.ints.push_back(i);
    }
    mixed.columns.push_back(std::move(kc));
    mixed.columns.push_back(std::move(kfor));
    mixed.columns.push_back(std::move(kdict));
    mixed.columns.push_back(std::move(kg_ok));
    mixed.columns.push_back(std::move(kg_short));
    mixed.columns.push_back(std::move(kflat));

    auto tbl = std::make_shared<ColumnarTable>();
    tbl->AppendChunk(std::move(mixed));
    auto sliced = SliceColumnarTable(*tbl, 2, 4);
    EXPECT_EQ(sliced->total_rows, 4U);
    Schema sc(
        "m",
        {Column("c0", ValueType::kInt64), Column("c1", ValueType::kInt64),
         Column("c2", ValueType::kVarChar), Column("c3", ValueType::kInt64),
         Column("c4", ValueType::kInt64), Column("c5", ValueType::kInt64)});
    std::vector<Row> mat_rows;
    bool uniform_ok = false;
    ASSERT_SUCCESS(
        MaterializeColumnarTableToRows(*sliced, sc, &mat_rows, &uniform_ok));
    EXPECT_EQ(mat_rows.size(), 4U);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_struct_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  auto struct_rows =
      RunRelationalSql(ctx,
                       "SELECT TO_JSON_STRING(STRUCT("
                       "CAST(NULL AS INT64) AS n, "
                       "CAST(-7 AS INT64) AS si, "
                       "CAST(9 AS UINT64) AS ui, "
                       "CAST(1.25 AS FLOAT64) AS dbl, "
                       "DATE '2024-03-15' AS dt, "
                       "'[1, 2]' AS jarr, "
                       "'field_a: 1' AS ptxt, "
                       "[CAST(NULL AS INT64), 1, 2] AS iarr, "
                       "[1.5, 2.5] AS darr, "
                       "['a', 'b'] AS sarr, "
                       "[DATE '2024-01-01', DATE '2024-01-02'] AS dtarr))");
  EXPECT_EQ(struct_rows.size(), 1U);
  auto sub_struct =
      RunRelationalSql(ctx,
                       "SELECT (SELECT AS STRUCT x, CAST(x AS UINT64) AS u, "
                       "CAST(x AS FLOAT64) AS d, DATE '2024-05-01' AS dt, "
                       "[x, x + 1] AS arr, [DATE '2024-01-01'] AS dts FROM "
                       "(SELECT 5 AS x) t)");
  EXPECT_EQ(sub_struct.size(), 1U);

  relational_detail::Scope jf_scope;
  auto eval_jf = [&](std::string obj, std::string key) {
    Expression e =
        FunctionCallExp("get_field", {ConstantValueExp(Value(std::move(obj))),
                                      ConstantValueExp(Value(std::move(key)))});
    return relational_detail::TryEvaluateFunction(e->AsFunctionCallExpression(),
                                                  jf_scope, nullptr, ctx, {});
  };
  const std::string long_key(300, 'k');
  auto jf_long = eval_jf(
      R"({"a": {"k": "x\"y"}, ")" + long_key + R"(": "v_long"})", long_key);
  ASSERT_TRUE(jf_long.HasValue());
  EXPECT_EQ(jf_long.Value(), Value("v_long"));
  EXPECT_FALSE(eval_jf("{\"k\": ARRAY<INT64>", "k").HasValue());
  EXPECT_TRUE(eval_jf("{\"a\": \"\\\"\", \"k\": 7}", "k").HasValue());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     OocExternalSorterSkipAndPartitionerEdgeCoverage) {
  SpillStoreOptions sopts;
  sopts.use_global_temp_limit = false;
  SpillStore store(sopts);

  {
    ExternalSorter::Options no_store_opts;
    no_store_opts.spill_store = nullptr;
    no_store_opts.memory_budget_bytes = 64;
    no_store_opts.keys = {
        OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true}};
    ExternalSorter s(no_store_opts);
    ASSERT_SUCCESS(s.AddRow(Row({Value(1)})));
    EXPECT_EQ(s.AddRow(Row({Value(std::string(200, 'x'))})),
              Status::kMemoryLimitExceeded);
  }

  for (bool nulls_first : {true, false}) {
    for (ValueType kt : {ValueType::kInt64, ValueType::kDate,
                         ValueType::kDouble, ValueType::kVarChar}) {
      ExternalSorter::Options opts;
      opts.spill_store = &store;
      opts.memory_budget_bytes = 64 << 20;
      opts.limit = 2;
      opts.keys = {
          OocSortKey{.column_index = 0,
                     .ascending = true,
                     .nulls_first = nulls_first,
                     .collation = (kt == ValueType::kVarChar)
                                      ? Collation::kCaseInsensitive
                                      : Collation::kNone},
          OocSortKey{.column_index = 1,
                     .ascending = true,
                     .nulls_first = true,
                     .collation = Collation::kNone},
      };
      ExternalSorter topk(opts);
      auto make_v = [&](int64_t k, bool make_null) -> Value {
        if (make_null) {
          return {};
        }
        switch (kt) {
          case ValueType::kInt64:
            return Value(k);
          case ValueType::kDate:
            return Value::DateFromDays(19000 + k);
          case ValueType::kDouble:
            return k == 999 ? Value(std::numeric_limits<double>::quiet_NaN())
                            : Value(static_cast<double>(k));
          case ValueType::kVarChar:
            return Value("v_" + std::to_string(k));
          default:
            return Value(k);
        }
      };
      ASSERT_SUCCESS(topk.AddRow(Row({make_v(10, false), Value(1)})));
      ASSERT_SUCCESS(topk.AddRow(Row({make_v(20, false), Value(2)})));
      ASSERT_SUCCESS(topk.AddRow(Row({make_v(15, false), Value(3)})));

      DataChunk chunk(std::vector<ValueType>{kt, ValueType::kInt64});
      chunk.Append(Row({make_v(5, false), Value(1)}));
      chunk.Append(Row({make_v(50, false), Value(1)}));
      chunk.Append(Row({make_v(0, true), Value(1)}));
      if (kt == ValueType::kDouble) {
        chunk.Append(Row({make_v(999, false), Value(1)}));
      }
      for (size_t r = 0; r < chunk.Size(); ++r) {
        (void)topk.ShouldSkipTopKChunkRow(chunk, r, 1);
      }

      DataChunk narrow(std::vector<ValueType>{ValueType::kInt64});
      narrow.Append(Row({Value(1)}));
      (void)topk.ShouldSkipTopKChunkRow(narrow, 0, 1);
      ASSERT_SUCCESS(topk.Finish());
    }
  }

  {
    ExternalSorter::Options uopts;
    uopts.spill_store = &store;
    uopts.memory_budget_bytes = 64 << 20;
    uopts.limit = 2;
    uopts.keys = {
        OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true},
        OocSortKey{.column_index = 1, .ascending = true, .nulls_first = true}};
    ExternalSorter u_topk(uopts);
    auto make_u64 = [](int64_t x) {
      Value v(x);
      v.SetUnsigned();
      return v;
    };
    ASSERT_SUCCESS(u_topk.AddRow(Row({make_u64(10), Value(int64_t{1})})));
    ASSERT_SUCCESS(u_topk.AddRow(Row({make_u64(20), Value(int64_t{2})})));
    ASSERT_SUCCESS(u_topk.AddRow(Row({make_u64(30), Value(int64_t{3})})));
    DataChunk u_chunk(
        std::vector<ValueType>{ValueType::kInt64, ValueType::kInt64});
    u_chunk.Append(Row({Value(int64_t{-5}), Value(1)}));
    u_chunk.Append(Row({Value(int64_t{50}), Value(1)}));
    EXPECT_FALSE(u_topk.ShouldSkipTopKChunkRow(u_chunk, 0, 1));
    EXPECT_TRUE(u_topk.ShouldSkipTopKChunkRow(u_chunk, 1, 1));
    ASSERT_SUCCESS(u_topk.Finish());
  }

  {
    RecursivePartitioner::Options no_store;
    no_store.spill_store = nullptr;
    no_store.memory_budget_bytes = 64;
    RecursivePartitioner p_no(no_store, [](const Row&) { return uint64_t{1}; });
    ASSERT_SUCCESS(p_no.AddRow(Row({Value(1)})));
    EXPECT_EQ(p_no.AddRow(Row({Value(std::string(200, 'a'))})),
              Status::kMemoryLimitExceeded);

    RecursivePartitioner::Options bad_hash;
    bad_hash.spill_store = &store;
    bad_hash.memory_budget_bytes = 64;
    RecursivePartitioner p_throw(bad_hash, [](const Row&) -> uint64_t {
      throw std::runtime_error("hash fail");
    });
    ASSERT_SUCCESS(p_throw.AddRow(Row({Value(1)})));
    EXPECT_NE(p_throw.AddRow(Row({Value(std::string(200, 'a'))})),
              Status::kSuccess);

    RecursivePartitioner::Options big_opts;
    big_opts.spill_store = &store;
    big_opts.memory_budget_bytes = 1024;
    big_opts.max_depth = 2;
    RecursivePartitioner p_big(big_opts, [](const Row& r) {
      return static_cast<uint64_t>(r[0].AsInt64()) * 0x9e3779b97f4a7c15ULL;
    });
    ASSERT_SUCCESS(
        p_big.AddRow(Row({Value(1), Value(std::string(70000, 'a'))})));
    ASSERT_SUCCESS(
        p_big.AddRow(Row({Value(2), Value(std::string(70000, 'b'))})));
    PartitionLeafSet big_leaves;
    ASSERT_SUCCESS(p_big.Finalize(&big_leaves));
  }
}

TEST(ExecutorDetailDirectPart5Test,
     OuterProbeReductionDisjunctiveScanHybridHashAndSetOpCoverage) {
  using relational_detail::HybridHashJoin;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_join_" + RandomString()));
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, rp_l,
        db->CreateTable(w, Schema("rp_l", {Column("k", ValueType::kInt64),
                                           Column("x", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, rp_r1,
        db->CreateTable(w, Schema("rp_r1", {Column("k", ValueType::kInt64),
                                            Column("v1", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, rp_r2,
        db->CreateTable(w, Schema("rp_r2", {Column("k", ValueType::kInt64),
                                            Column("v2", ValueType::kInt64)})));
    for (int64_t i = 0; i < 4500; ++i) {
      ASSERT_SUCCESS(
          rp_l.Insert(w.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
    }
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          rp_r1.Insert(w.txn_, Row({Value(i * 3), Value(i + 1)})).GetStatus());
      ASSERT_SUCCESS(
          rp_r2.Insert(w.txn_, Row({Value(i * 5), Value(i + 2)})).GetStatus());
    }

    ASSIGN_OR_ASSERT_FAIL(
        Table, dc_tbl,
        db->CreateTable(w,
                        Schema("dc_tbl", {Column("id", ValueType::kInt64),
                                          Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kInt64),
                                          Column("s", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, dc_dim,
        db->CreateTable(w, Schema("dc_dim", {Column("k", ValueType::kInt64)})));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(dc_dim.Insert(w.txn_, Row({Value(i)})).GetStatus());
    }
    for (int64_t i = 0; i < 4500; ++i) {
      ASSERT_SUCCESS(
          dc_tbl
              .Insert(w.txn_, Row({Value(i), Value(i % 5), Value(i % 20),
                                   Value("pfx_" + std::to_string(i % 30))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dc_tbl", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  {
    TransactionContext ro = db->BeginReadOnlyContext();
    // Row-backed 3-way LEFT JOIN -> ReduceUnmatchedOuterProbes.
    auto red = RunRelationalSql(ro,
                                "SELECT COUNT(*) FROM rp_l "
                                "LEFT JOIN rp_r1 ON rp_l.k = rp_r1.k "
                                "LEFT JOIN rp_r2 ON rp_l.k = rp_r2.k "
                                "WHERE COALESCE(rp_r1.v1, rp_r2.v2) > 0");
    EXPECT_EQ(red.size(), 1U);

    // Compacted TLCS disjunctive branches + correlated interval count sweep +
    // derived columnar grouped SUM (FusedRawAggregates::Classify) +
    // ROLLUP/CUBE.
    for (std::string_view sql : {
             "SELECT COUNT(*) FROM dc_tbl "
             "WHERE (dc_tbl.a = 1 AND SUBSTR(dc_tbl.s, 1, 3) IN ('pfx', 'aaa') "
             "AND dc_tbl.b IN (SELECT k FROM dc_dim) AND dc_tbl.id * 2 > 10) "
             "OR (dc_tbl.a = 2 AND dc_tbl.b = 3)",
             "SELECT l.b, SUM(l.id), SUM(l.a) "
             "FROM (SELECT id, a, b FROM dc_tbl WHERE id >= 0) l "
             "JOIN dc_dim r ON l.b = r.k "
             "GROUP BY l.b",
             "SELECT o.k, (SELECT COUNT(*) FROM dc_tbl i "
             "WHERE i.b >= o.k AND i.b <= o.k + 2) FROM dc_dim o",
             "SELECT a, s, SUM(b), COUNT(DISTINCT id) FROM dc_tbl "
             "GROUP BY ROLLUP(a, s)",
             "SELECT a, b, SUM(id) FROM dc_tbl GROUP BY CUBE(a, b)",
         }) {
      EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
    }

    // Direct FilterRelation over mixed-encoding ColumnarTable covering
    // TryFilterColumnarTable PrefixIn + disjunctive branches.
    {
      using relational_detail::ChunkStringArena;
      using relational_detail::ColumnarChunk;
      using relational_detail::ColumnarColumn;
      using relational_detail::ColumnarTable;

      auto col_tbl = std::make_shared<ColumnarTable>();
      ColumnarChunk ch;
      ch.rows = 60;
      ChunkStringArena* arena = ch.EnsureArena();
      auto dict = std::make_shared<LSTableColumnDictionary>();
      dict->active = true;
      dict->value_type = ValueType::kVarChar;
      dict->entries = {"pfx_one", "zzz_two"};
      auto dict_codes = std::make_shared<std::vector<uint8_t>>(60, 0);
      auto dict_nulls = std::make_shared<std::vector<uint8_t>>(60, 0);

      ColumnarColumn col_id;
      col_id.Init(ValueType::kInt64, false, false, 60);
      ColumnarColumn col_a;
      col_a.Init(ValueType::kInt64, false, false, 60);
      ColumnarColumn col_b;
      col_b.SetConstantInt(ValueType::kInt64, false, 3, 60);
      ColumnarColumn col_sconst;
      col_sconst.SetConstantString("pfx_const", false, 60);
      ColumnarColumn col_sdict;
      ColumnarColumn col_sflat;
      col_sflat.Init(ValueType::kVarChar, false, false, 60);
      col_sflat.EnsureNullBitmap(0);
      ColumnarColumn col_snonu;
      col_snonu.Init(ValueType::kVarChar, false, false, 0);
      col_snonu.is_uniform = false;
      for (size_t i = 0; i < 60; ++i) {
        col_id.ints.push_back(static_cast<int64_t>(i));
        col_a.ints.push_back(static_cast<int64_t>(i % 4));
        (*dict_codes)[i] = static_cast<uint8_t>(i % 2);
        if (i % 7 == 0) {
          (*dict_nulls)[i] = 1;
          col_sflat.nulls.push_back(1);
          col_sflat.strings.emplace_back();
          col_snonu.fallback.emplace_back();
        } else {
          col_sflat.nulls.push_back(0);
          col_sflat.strings.push_back(
              arena->Store(i % 2 == 0 ? "pfx_f" : "no"));
          col_snonu.fallback.emplace_back(i % 2 == 0 ? "pfx_nu" : "no");
        }
      }
      col_sdict.SetBorrowedNarrowDict(dict.get(), dict, ValueType::kVarChar,
                                      false, false, true, dict_codes->data(),
                                      dict_nulls->data(), 60);
      ch.columns = {std::move(col_id),    std::move(col_a),
                    std::move(col_b),     std::move(col_sconst),
                    std::move(col_sdict), std::move(col_sflat),
                    std::move(col_snonu)};
      col_tbl->AppendChunk(std::move(ch));

      Relation col_rel(ro.execution_runtime());
      col_rel.schema = Schema(
          "f", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
                Column("b", ValueType::kInt64),
                Column("sconst", ValueType::kVarChar),
                Column("sdict", ValueType::kVarChar),
                Column("sflat", ValueType::kVarChar),
                Column("snonu", ValueType::kVarChar)});
      col_rel.SetColumnarTable(col_tbl, false);

      using relational_detail::CompileScanFilter;
      using relational_detail::CteMap;
      using relational_detail::FilterCompileEnv;
      using relational_detail::TryParallelFilterRows;

      auto p_stmt = ParseSelectStmt(
          "SELECT 1 FROM f WHERE "
          "(SUBSTR(f.sconst, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.sdict, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.sflat, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.snonu, 1, 3) IN ('pfx', 'abc') AND "
          "f.id * 2 > 4) "
          "OR (f.a = 2 AND SUBSTR(f.sflat, 1, 3) IN ('pfx', 'xyz'))");
      CteMap empty_ctes;
      FilterCompileEnv env{
          .context = &ro, .ctes = &empty_ctes, .input_relation = &col_rel};
      auto flt = CompileScanFilter(SplitConjuncts(p_stmt->WhereClause()),
                                   col_rel.schema, &env);
      Relation out_disj(ro.execution_runtime());
      Status err = Status::kSuccess;
      EXPECT_TRUE(TryParallelFilterRows(ro, col_rel, flt, col_rel.schema,
                                        nullptr, empty_ctes, nullptr, &out_disj,
                                        &err, nullptr));
      ASSERT_SUCCESS(err);

      auto conj_stmt = ParseSelectStmt(
          "SELECT 1 FROM f WHERE "
          "SUBSTR(f.sconst, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.sdict, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.sflat, 1, 3) IN ('pfx', 'abc') AND "
          "SUBSTR(f.snonu, 1, 3) IN ('pfx', 'abc')");
      auto cflt = CompileScanFilter(SplitConjuncts(conj_stmt->WhereClause()),
                                    col_rel.schema, &env);
      Relation out_conj(ro.execution_runtime());
      EXPECT_TRUE(TryParallelFilterRows(ro, col_rel, cflt, col_rel.schema,
                                        nullptr, empty_ctes, nullptr, &out_conj,
                                        &err, nullptr));
      ASSERT_SUCCESS(err);

      auto br_stmt = ParseSelectStmt(
          "SELECT 1 FROM f WHERE "
          "(SUBSTR(f.sdict, 1, 3) IN ('pfx', 'abc') AND f.id + 1 > 5) "
          "OR (f.a = 3 AND f.id * 3 > 12)");
      auto bflt = CompileScanFilter(SplitConjuncts(br_stmt->WhereClause()),
                                    col_rel.schema, &env);
      Relation out_br(ro.execution_runtime());
      EXPECT_TRUE(TryParallelFilterRows(ro, col_rel, bflt, col_rel.schema,
                                        nullptr, empty_ctes, nullptr, &out_br,
                                        &err, nullptr));
      ASSERT_SUCCESS(err);

      // Parallel row filter (>= 16384 rows).
      Relation big_row_rel(ro.execution_runtime());
      big_row_rel.schema = Schema("f", {Column("id", ValueType::kInt64),
                                        Column("a", ValueType::kInt64)});
      for (int64_t i = 0; i < 16500; ++i) {
        big_row_rel.AddRow(Row({Value(i), Value(i % 10)}));
      }
      auto row_stmt =
          ParseSelectStmt("SELECT 1 FROM f WHERE f.a = 3 AND f.id * 2 > 10");
      auto rflt = CompileScanFilter(SplitConjuncts(row_stmt->WhereClause()),
                                    big_row_rel.schema, nullptr);
      Relation out_row(ro.execution_runtime());
      EXPECT_TRUE(TryParallelFilterRows(ro, big_row_rel, rflt,
                                        big_row_rel.schema, nullptr, empty_ctes,
                                        nullptr, &out_row, &err, nullptr));
      ASSERT_SUCCESS(err);
    }

    // Direct ReduceUnmatchedOuterProbes & TryUnmatchedLeftJoin.
    {
      using relational_detail::AnalyzePredicates;
      using relational_detail::ReduceUnmatchedOuterProbes;
      using relational_detail::TryUnmatchedLeftJoin;

      auto r_stmt = ParseSelectStmt(
          "SELECT COUNT(*) FROM l "
          "LEFT JOIN r1 ON l.k = r1.k "
          "LEFT JOIN r2 ON l.k = r2.k "
          "WHERE (r1.v1 > 0 OR r2.v2 > 0)");
      std::vector<Relation> rels;
      rels.emplace_back(ro.execution_runtime());
      rels.back().schema = Schema("l", {Column("k", ValueType::kInt64),
                                        Column("x", ValueType::kInt64)});
      for (int64_t i = 0; i < 4200; ++i) {
        rels.back().AddRow(Row({Value(i), Value(i % 5)}));
      }
      rels.emplace_back(ro.execution_runtime());
      rels.back().schema = Schema("r1", {Column("k", ValueType::kInt64),
                                         Column("v1", ValueType::kInt64)});
      rels.emplace_back(ro.execution_runtime());
      rels.back().schema = Schema("r2", {Column("k", ValueType::kInt64),
                                         Column("v2", ValueType::kInt64)});
      for (int64_t i = 0; i < 300; ++i) {
        rels[1].AddRow(Row({Value(i * 3), Value(i + 1)}));
        rels[2].AddRow(Row({Value(i * 5), Value(i + 2)}));
      }
      auto preds = AnalyzePredicates(r_stmt->WhereClause(), rels);
      ReduceUnmatchedOuterProbes(ro, *r_stmt, rels, preds, {});
      EXPECT_LE(rels[0].TotalRows(), 4200U);

      auto u_stmt =
          ParseSelectStmt("SELECT 1 FROM l LEFT JOIN r1 ON l.k = r1.k");
      Relation rel_copy(ro.execution_runtime());
      rel_copy.schema = rels[0].schema;
      rel_copy.rows = rels[0].rows;
      auto u_res1 = TryUnmatchedLeftJoin(rel_copy, rels[1],
                                         u_stmt->Sources()[1], 0, true);
      ASSERT_TRUE(u_res1.HasValue());
      EXPECT_TRUE(u_res1.Value().has_value());
      auto u_res2 = TryUnmatchedLeftJoin(rels[0], rels[1], u_stmt->Sources()[1],
                                         0, false);
      ASSERT_TRUE(u_res2.HasValue());
      EXPECT_TRUE(u_res2.Value().has_value());
    }

    // OocSetOpCoordinator under tiny budget across UNION/INTERSECT/EXCEPT.
    {
      BudgetResetGuard tiny(512);
      SqlEngine engine(*db);
      for (std::string_view sql : {
               "SELECT k FROM rp_r1 UNION DISTINCT SELECT k FROM rp_r2",
               "SELECT k FROM rp_r1 INTERSECT DISTINCT SELECT k FROM rp_r2",
               "SELECT k FROM rp_r1 INTERSECT ALL SELECT k FROM rp_r2",
               "SELECT k FROM rp_r1 EXCEPT DISTINCT SELECT k FROM rp_r2",
               "SELECT k FROM rp_r1 EXCEPT ALL SELECT k FROM rp_r2",
           }) {
        ASSIGN_OR_ASSERT_FAIL(QueryResult, qres, engine.Execute(ro, sql));
        (void)qres.Collect();
        ASSERT_EQ(qres.GetStatus(), Status::kSuccess) << sql;
      }
    }

    // HybridHashJoin under tight memory budget with skew & unmatched sides.
    {
      BudgetResetGuard tiny(512);
      Relation left(ro.execution_runtime());
      left.schema = Schema("l", {Column("k", ValueType::kInt64),
                                 Column("s", ValueType::kVarChar)});
      Relation right(ro.execution_runtime());
      right.schema = Schema("r", {Column("k", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)});
      for (int64_t i = 0; i < 360; ++i) {
        const int64_t lk = (i < 300) ? 1 : (1000 + i);
        const int64_t rk = (i < 300) ? 1 : (2000 + i);
        left.AddRow(Row({Value(lk), Value(std::string(32, 'l'))}));
        right.AddRow(Row({Value(rk), Value(std::string(32, 'r'))}));
      }
      left.AddRow(Row({Value(), Value("nl")}));
      right.AddRow(Row({Value(), Value("nr")}));

      size_t cmps = 0;
      auto res = HybridHashJoin(
          std::move(left), std::move(right), {0}, {0},
          [](const Row&) { return true; },
          /*left_join=*/true, &cmps, /*null_safe=*/false, /*right_join=*/true);
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      EXPECT_GT(res.Value().TotalRows(), 300U);
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart5Test,
     OocPipelineAlwaysSpillWindowCteAndSetOpCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_pipe_" + RandomString()));
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, win,
        db->CreateTable(w, Schema("win", {Column("id", ValueType::kInt64),
                                          Column("p", ValueType::kInt64),
                                          Column("k", ValueType::kInt64),
                                          Column("v", ValueType::kDouble),
                                          Column("dt", ValueType::kDate),
                                          Column("s", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, rhs,
        db->CreateTable(w,
                        Schema("rhs", {Column("rk", ValueType::kInt64),
                                       Column("grp", ValueType::kInt64),
                                       Column("pad", ValueType::kVarChar)})));
    for (int64_t i = 0; i < 160; ++i) {
      const int64_t p = (i < 130) ? 1 : (i % 5);
      ASSERT_SUCCESS(
          win.Insert(w.txn_, Row({Value(i), Value(p), Value(i / 3),
                                  Value(static_cast<double>(i % 17)),
                                  Value::DateFromDays(19500 + (i / 2)),
                                  Value("str_" + std::to_string(i % 25) + "_" +
                                        std::string(24, 'w'))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 80; ++i) {
      ASSERT_SUCCESS(rhs.Insert(w.txn_, Row({Value(i / 2), Value(i % 4),
                                             Value(std::string(32, 'r'))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  BudgetResetGuard spill_all(512, /*always_spill=*/true);
  SqlEngine engine(*db);
  TransactionContext ro = db->BeginReadOnlyContext();

  for (std::string_view sql : {
           // SkewCallStream (RANK/DENSE_RANK/PERCENT_RANK/CUME_DIST/ROW_NUMBER/
           // NTILE/LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE + RANGE frames)
           "SELECT id, "
           "ROW_NUMBER() OVER (PARTITION BY p ORDER BY k), "
           "RANK() OVER (PARTITION BY p ORDER BY k), "
           "DENSE_RANK() OVER (PARTITION BY p ORDER BY k), "
           "PERCENT_RANK() OVER (PARTITION BY p ORDER BY k), "
           "CUME_DIST() OVER (PARTITION BY p ORDER BY k), "
           "NTILE(4) OVER (PARTITION BY p ORDER BY k, id), "
           "LAG(id, 2, -1) OVER (PARTITION BY p ORDER BY k, id), "
           "LEAD(id, 2, -1) OVER (PARTITION BY p ORDER BY k, id), "
           "FIRST_VALUE(v) OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN 1 "
           "PRECEDING AND 1 FOLLOWING), "
           "LAST_VALUE(v) OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN 1 "
           "PRECEDING AND 1 FOLLOWING), "
           "NTH_VALUE(v, 2) OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN 2 "
           "PRECEDING AND 2 FOLLOWING) "
           "FROM win",
           "SELECT id, "
           "SUM(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN 2 "
           "PRECEDING AND 3 FOLLOWING), "
           "COUNT(v) OVER (PARTITION BY p ORDER BY dt RANGE BETWEEN "
           "UNBOUNDED PRECEDING AND CURRENT ROW), "
           "AVG(v) OVER (PARTITION BY p ORDER BY k RANGE BETWEEN CURRENT ROW "
           "AND UNBOUNDED FOLLOWING) "
           "FROM win",
           // Multi-distinct & skewed group agg + distinct under AlwaysSpill
           "SELECT COUNT(DISTINCT p), COUNT(DISTINCT k), COUNT(DISTINCT s) "
           "FROM win",
           "SELECT p, COUNT(DISTINCT k), SUM(v) FROM win GROUP BY p",
           "SELECT DISTINCT p, s FROM win ORDER BY p, s LIMIT 20",
           // Recursive CTE (UNION DISTINCT + UNION ALL + limit) under
           // AlwaysSpill
           "WITH RECURSIVE r AS (SELECT 1 AS n UNION DISTINCT "
           "SELECT MOD(n, 12) + 1 FROM r WHERE n < 20) SELECT COUNT(*) FROM r",
           "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
           "SELECT n + 1 FROM r WHERE n < 30) "
           "SELECT a.n FROM r a JOIN r b ON a.n = b.n LIMIT 10",
           // Correlated EXISTS / Apply / Band / Hash join under AlwaysSpill
           "SELECT w.id FROM win w WHERE EXISTS "
           "(SELECT 1 FROM rhs r WHERE r.rk = w.k AND r.grp = w.p)",
           "SELECT COUNT(*) FROM win w LEFT JOIN rhs r "
           "ON w.k >= r.rk - 1 AND w.k <= r.rk + 1",
           "SELECT COUNT(*) FROM win w FULL OUTER JOIN rhs r ON w.k = r.rk",
           // Separate simple window specs for OocWindowSink + LATERAL Apply
           "SELECT id, ROW_NUMBER() OVER (PARTITION BY p ORDER BY k), "
           "RANK() OVER (PARTITION BY p ORDER BY k), "
           "DENSE_RANK() OVER (PARTITION BY p ORDER BY k), "
           "PERCENT_RANK() OVER (PARTITION BY p ORDER BY k), "
           "CUME_DIST() OVER (PARTITION BY p ORDER BY k) FROM win",
           "SELECT id, NTILE(4) OVER (PARTITION BY p ORDER BY k, id), "
           "LAG(id, 1, -1) OVER (PARTITION BY p ORDER BY k, id), "
           "LEAD(id, 1, -1) OVER (PARTITION BY p ORDER BY k, id), "
           "FIRST_VALUE(v) OVER (PARTITION BY p ORDER BY k, id), "
           "LAST_VALUE(v) OVER (PARTITION BY p ORDER BY k, id), "
           "NTH_VALUE(v, 2) OVER (PARTITION BY p ORDER BY k, id) FROM win",
           "SELECT w.id, r.grp FROM win w CROSS JOIN LATERAL "
           "(SELECT r2.grp FROM rhs r2 WHERE r2.rk = w.k) r",
           // Set operations under AlwaysSpill
           "SELECT k FROM win UNION DISTINCT SELECT rk FROM rhs",
           "SELECT k FROM win INTERSECT DISTINCT SELECT rk FROM rhs",
           "SELECT k FROM win INTERSECT ALL SELECT rk FROM rhs",
           "SELECT k FROM win EXCEPT DISTINCT SELECT rk FROM rhs",
           "SELECT k FROM win EXCEPT ALL SELECT rk FROM rhs",
       }) {
    auto qres = engine.Execute(ro, sql);
    ASSERT_TRUE(qres.HasValue()) << sql << ": " << qres.GetStatus();
    auto rows = qres.Value().Collect();
    ASSERT_EQ(qres.Value().GetStatus(), Status::kSuccess)
        << sql << ": " << qres.Value().GetStatus();
    EXPECT_FALSE(rows.empty()) << sql;
  }

  for (std::string_view bad_sql : {
           "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN -1 PRECEDING AND "
           "CURRENT ROW) FROM win",
           "SELECT SUM(v) OVER (ORDER BY k RANGE BETWEEN NULL PRECEDING AND "
           "CURRENT ROW) FROM win",
       }) {
    auto qres = engine.Execute(ro, bad_sql);
    if (qres.HasValue()) {
      (void)qres.Value().Collect();
      EXPECT_NE(qres.Value().GetStatus(), Status::kSuccess) << bad_sql;
    }
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ColumnarJoinSrcIntLeafWindowAndSorterSingleRowSpillCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::Relation;
  using relational_detail::TryColumnarHashJoin;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_colw_" + RandomString()));
  TransactionContext ro = db->BeginContext();

  // 1. TryColumnarHashJoin over kConstant, kAllNull, kFlat (nullable),
  // kFrameOfReference widths {0, 1, 2, 4, 8}, and fallback columns.
  {
    constexpr size_t n = 40;
    auto build_col_tbl = [&](size_t rows, bool flip_vals) {
      auto tbl = std::make_shared<ColumnarTable>();
      ColumnarChunk ch;
      ch.rows = rows;
      struct ForWithNulls {
        std::vector<uint8_t> data;
        std::vector<uint8_t> nulls;
      };
      auto b0 = std::make_shared<std::vector<uint8_t>>(rows, 0);
      auto b1 = std::make_shared<ForWithNulls>();
      b1->data.assign(rows, 0);
      b1->nulls.assign(rows, 0);
      auto b2 = std::make_shared<ForWithNulls>();
      b2->data.assign(rows * 2, 0);
      b2->nulls.assign(rows, 0);
      auto b4 = std::make_shared<std::vector<uint8_t>>(rows * 4, 0);
      auto b8 = std::make_shared<std::vector<uint8_t>>(rows * 8, 0);

      ColumnarColumn kcol;
      kcol.Init(ValueType::kInt64, false, false, rows);
      ColumnarColumn c_const;
      c_const.SetConstantInt(ValueType::kInt64, false, flip_vals ? 9 : 5, rows);
      ColumnarColumn c_cnull;
      c_cnull.SetConstantNull(ValueType::kInt64, false, false, rows);
      ColumnarColumn c_flat_n;
      c_flat_n.Init(ValueType::kInt64, false, false, rows);
      c_flat_n.EnsureNullBitmap(0);
      ColumnarColumn c_f0;
      c_f0.SetBorrowedFrameOfReference(b0, ValueType::kInt64, false, 0, 100,
                                       b0->data(), false, nullptr, rows);
      ColumnarColumn c_f1;
      c_f1.SetBorrowedFrameOfReference(b1, ValueType::kInt64, false, 1, 200,
                                       b1->data.data(), true, b1->nulls.data(),
                                       rows);
      ColumnarColumn c_f2;
      c_f2.SetBorrowedFrameOfReference(b2, ValueType::kInt64, false, 2, 300,
                                       b2->data.data(), true, b2->nulls.data(),
                                       rows);
      ColumnarColumn c_f4;
      c_f4.SetBorrowedFrameOfReference(b4, ValueType::kInt64, false, 4, 400,
                                       b4->data(), false, nullptr, rows);
      ColumnarColumn c_f8;
      c_f8.SetBorrowedFrameOfReference(b8, ValueType::kInt64, false, 8, 500,
                                       b8->data(), false, nullptr, rows);
      ColumnarColumn c_other;
      c_other.Init(ValueType::kVarChar, false, false, rows);
      for (size_t i = 0; i < rows; ++i) {
        kcol.ints.push_back(
            static_cast<int64_t>((i % 25) + (flip_vals ? 5 : 0)));
        const bool is_n = (i % 7 == 0);
        b1->nulls[i] = is_n ? 1 : 0;
        b2->nulls[i] = is_n ? 1 : 0;
        c_flat_n.nulls.push_back(is_n ? 1 : 0);
        c_flat_n.ints.push_back(static_cast<int64_t>(i));
        b1->data[i] = static_cast<uint8_t>(i);
        b2->data[i * 2] = static_cast<uint8_t>(i);
        (*b4)[i * 4] = static_cast<uint8_t>(i);
        (*b8)[i * 8] = static_cast<uint8_t>(i);
        c_other.strings.emplace_back("s");
      }
      ch.columns = {std::move(kcol),     std::move(c_const), std::move(c_cnull),
                    std::move(c_flat_n), std::move(c_f0),    std::move(c_f1),
                    std::move(c_f2),     std::move(c_f4),    std::move(c_f8),
                    std::move(c_other)};
      tbl->AppendChunk(std::move(ch));
      return tbl;
    };

    Schema lsc(
        "l",
        {Column("k", ValueType::kInt64), Column("c0", ValueType::kInt64),
         Column("cn", ValueType::kInt64), Column("fn", ValueType::kInt64),
         Column("f0", ValueType::kInt64), Column("f1", ValueType::kInt64),
         Column("f2", ValueType::kInt64), Column("f4", ValueType::kInt64),
         Column("f8", ValueType::kInt64), Column("so", ValueType::kVarChar)});
    Schema rsc(
        "r",
        {Column("k", ValueType::kInt64), Column("c0", ValueType::kInt64),
         Column("cn", ValueType::kInt64), Column("fn", ValueType::kInt64),
         Column("f0", ValueType::kInt64), Column("f1", ValueType::kInt64),
         Column("f2", ValueType::kInt64), Column("f4", ValueType::kInt64),
         Column("f8", ValueType::kInt64), Column("so", ValueType::kVarChar)});

    for (bool flip : {false, true}) {
      Relation left(ro.execution_runtime());
      left.schema = lsc;
      left.SetColumnarTable(build_col_tbl(n, false), false);
      Relation right(ro.execution_runtime());
      right.schema = rsc;
      right.SetColumnarTable(build_col_tbl(n + 5, true), false);
      auto res = TryColumnarHashJoin(ro, left, right, flip, true, true, false,
                                     false, {0}, {0}, {0}, {0}, {},
                                     std::nullopt, nullptr, left);
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      EXPECT_TRUE(res.Value().has_value());
    }
  }

  // 2. ApplyWindows over ColumnarTable without LIMIT/OFFSET covering
  // TryComputeFlatColumnarWindow (has_order, !has_order, kRows, kPeer,
  // kWholePartition, kNull arg).
  {
    auto make_win_col = [&]() {
      auto tbl = std::make_shared<ColumnarTable>();
      ColumnarChunk ch;
      ch.rows = 60;
      ColumnarColumn cp;
      cp.Init(ValueType::kInt64, false, false, 60);
      ColumnarColumn ck;
      ck.Init(ValueType::kInt64, false, false, 60);
      ColumnarColumn cv;
      cv.Init(ValueType::kInt64, false, false, 60);
      ColumnarColumn cn;
      cn.SetConstantNull(ValueType::kNull, false, false, 60);
      for (int64_t i = 0; i < 60; ++i) {
        cp.ints.push_back(i % 4);
        ck.ints.push_back(i / 2);
        cv.ints.push_back(i * 3);
      }
      ch.columns = {std::move(cp), std::move(ck), std::move(cv), std::move(cn)};
      tbl->AppendChunk(std::move(ch));
      Relation r(ro.execution_runtime());
      r.schema = Schema(
          "w", {Column("p", ValueType::kInt64), Column("k", ValueType::kInt64),
                Column("v", ValueType::kInt64), Column("n", ValueType::kNull)});
      r.SetColumnarTable(std::move(tbl), false);
      return r;
    };

    for (std::string_view sql : {
             "SELECT p, ROW_NUMBER() OVER (PARTITION BY p ORDER BY k), "
             "RANK() OVER (PARTITION BY p ORDER BY k), "
             "DENSE_RANK() OVER (PARTITION BY p ORDER BY k), "
             "SUM(v) OVER (PARTITION BY p ORDER BY k ROWS BETWEEN UNBOUNDED "
             "PRECEDING AND CURRENT ROW), "
             "SUM(v) OVER (PARTITION BY p ORDER BY k) "
             "FROM w",
             "SELECT p, RANK() OVER (PARTITION BY p ORDER BY k), "
             "DENSE_RANK() OVER (PARTITION BY p ORDER BY k), "
             "SUM(v) OVER (PARTITION BY p), "
             "COUNT(n) OVER (PARTITION BY p ORDER BY k) "
             "FROM w",
         }) {
      auto ws = ParseSelectStmt(sql);
      auto res = ApplyWindows(ro, *ws, make_win_col(), nullptr, {}, true);
      ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
      EXPECT_EQ(res.Value().input.TotalRows(), 60U);
    }
  }

  // Reject ragged flat input before the parallel window copy.
  {
    auto table = std::make_shared<ColumnarTable>();
    for (size_t n : {2U, 1U}) {
      ColumnarChunk ch;
      ch.rows = 2;
      ch.columns.resize(1);
      ch.columns[0].Init(ValueType::kInt64, false, false, 2);
      ch.columns[0].ints.assign(n, 1);
      table->AppendChunk(std::move(ch));
    }
    Relation input(ro.execution_runtime());
    input.schema = Schema("w", {Column("k", ValueType::kInt64)});
    input.SetColumnarTable(std::move(table), false);
    auto stmt = ParseSelectStmt("SELECT ROW_NUMBER() OVER (ORDER BY k) FROM w");

    auto result = ApplyWindows(ro, *stmt, std::move(input), nullptr, {}, true);

    EXPECT_EQ(result.GetStatus(), Status::kCorrupt);
  }

  // 3. ExternalSorter::AddRow single-row > budget spill & no-SpillStore error.
  {
    SpillStoreOptions sopts;
    sopts.use_global_temp_limit = false;
    SpillStore store(sopts);
    ExternalSorter::Options opts;
    opts.spill_store = &store;
    opts.memory_budget_bytes = 256;
    opts.limit = 2;
    opts.keys = {
        OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true}};
    ExternalSorter s(opts);
    ASSERT_SUCCESS(s.AddRow(Row({Value(1), Value("short")})));
    ASSERT_SUCCESS(s.AddRow(Row({Value(2), Value("short")})));
    ASSERT_SUCCESS(s.AddRow(Row({Value(0), Value(std::string(512, 'x'))})));
    ASSERT_SUCCESS(s.AddRow(Row({Value(3), Value(std::string(512, 'y'))})));
    ASSERT_SUCCESS(s.Finish());

    ExternalSorter::Options nostore = opts;
    nostore.spill_store = nullptr;
    nostore.limit = std::nullopt;
    ExternalSorter s2(nostore);
    ASSERT_SUCCESS(s2.AddRow(Row({Value(1), Value("a")})));
    EXPECT_EQ(s2.AddRow(Row({Value(2), Value(std::string(512, 'z'))})),
              Status::kMemoryLimitExceeded);
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     WindowPrefixModesJsonArrayGetFieldAndUnmatchedLeftJoinRegression) {
  using relational_detail::ApplyWindows;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::Relation;
  using relational_detail::Scope;
  using relational_detail::TryEvaluateFunction;
  using relational_detail::TryUnmatchedLeftJoin;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_wprefix_" + RandomString()));
  TransactionContext ro = db->BeginReadOnlyContext();

  auto parse_select = [](std::string_view sql) { return ParseSelectStmt(sql); };

  // 1. RunPrefixFrameLoop + ComputeDoublePrefix + ComputeInt64Prefix across
  //    kWholePartition, kRows, kPeer, row + columnar, uniform + non-uniform +
  //    NaN + NULLs + DATE/VarChar MIN/MAX fallback.
  Schema wschema(
      "w", {Column("id", ValueType::kInt64), Column("p", ValueType::kInt64),
            Column("k", ValueType::kInt64), Column("iv", ValueType::kInt64),
            Column("dv", ValueType::kDouble), Column("dt", ValueType::kDate),
            Column("sv", ValueType::kVarChar)});

  auto make_prefix_rel = [&](bool make_non_uniform, bool add_huge_int) {
    Relation rel;
    rel.schema = wschema;
    rel.uniform_cell_types = !make_non_uniform;
    for (int64_t i = 0; i < 24; ++i) {
      Value iv = (i % 5 == 0) ? Value() : Value((i + 1) * 3);
      Value dv = (i % 6 == 0)
                     ? Value()
                     : (i == 7 ? Value(std::numeric_limits<double>::quiet_NaN())
                               : Value(static_cast<double>(i + 1) * 1.25));
      Value dt = (i % 7 == 0)
                     ? Value()
                     : Value::Date("2024-01-" + std::to_string(10 + (i % 15)));
      Value sv = (i % 8 == 0) ? Value() : Value("s_" + std::to_string(24 - i));
      if (make_non_uniform && i == 11) {
        iv = Value(2.5);
        dv = Value(int64_t{42});
      }
      if (add_huge_int && i == 1) {
        iv = Value(std::numeric_limits<int64_t>::max() - 1);
      }
      rel.rows.emplace_back(std::vector<Value>{Value(i), Value(i % 3),
                                               Value(i / 2), iv, dv, dt, sv});
    }
    return rel;
  };

  auto make_prefix_col = [&](bool make_non_uniform) {
    auto tbl = std::make_shared<ColumnarTable>();
    ColumnarChunk ch;
    ch.rows = 24;
    ColumnarColumn cid;
    cid.Init(ValueType::kInt64, false, false, 24);
    ColumnarColumn cp;
    cp.Init(ValueType::kInt64, false, false, 24);
    ColumnarColumn ck;
    ck.Init(ValueType::kInt64, false, false, 24);
    ColumnarColumn civ;
    civ.Init(ValueType::kInt64, false, true, 24);
    civ.has_null = true;
    ColumnarColumn cdv;
    cdv.Init(ValueType::kDouble, false, true, 24);
    cdv.has_null = true;
    ColumnarColumn cdt;
    cdt.Init(ValueType::kDate, false, true, 24);
    cdt.has_null = true;
    ColumnarColumn csv;
    csv.Init(ValueType::kVarChar, false, true, 24);
    csv.has_null = true;
    ChunkStringArena* arena = csv.EnsureLocalArena();
    for (int64_t i = 0; i < 24; ++i) {
      cid.ints.push_back(i);
      cp.ints.push_back(i % 3);
      ck.ints.push_back(i / 2);
      const bool iv_null = (i % 5 == 0);
      civ.nulls.push_back(iv_null ? 1U : 0U);
      civ.ints.push_back(iv_null ? 0 : (i + 1) * 3);
      const bool dv_null = (i % 6 == 0);
      cdv.nulls.push_back(dv_null ? 1U : 0U);
      cdv.doubles.push_back(
          dv_null ? 0.0
                  : (i == 7 ? std::numeric_limits<double>::quiet_NaN()
                            : static_cast<double>(i + 1) * 1.25));
      const bool dt_null = (i % 7 == 0);
      cdt.nulls.push_back(dt_null ? 1U : 0U);
      cdt.ints.push_back(dt_null ? 0 : (19723 + i));
      const bool sv_null = (i % 8 == 0);
      csv.nulls.push_back(sv_null ? 1U : 0U);
      csv.strings.push_back(sv_null
                                ? std::string_view()
                                : arena->Store("s_" + std::to_string(24 - i)));
    }
    ch.columns = {std::move(cid), std::move(cp),  std::move(ck), std::move(civ),
                  std::move(cdv), std::move(cdt), std::move(csv)};
    tbl->AppendChunk(std::move(ch));
    Relation r(ro.execution_runtime());
    r.schema = wschema;
    r.SetColumnarTable(std::move(tbl), false);
    r.uniform_cell_types = !make_non_uniform;
    return r;
  };

  for (std::string_view sql : {
           "SELECT p, SUM(iv) OVER (PARTITION BY p), "
           "AVG(iv) OVER (PARTITION BY p), "
           "MIN(iv) OVER (PARTITION BY p), "
           "MAX(iv) OVER (PARTITION BY p), "
           "COUNT(iv) OVER (PARTITION BY p), "
           "SUM(dv) OVER (PARTITION BY p), "
           "AVG(dv) OVER (PARTITION BY p), "
           "MIN(dv) OVER (PARTITION BY p), "
           "MAX(dv) OVER (PARTITION BY p), "
           "COUNT(dv) OVER (PARTITION BY p), "
           "MIN(dt) OVER (PARTITION BY p), "
           "MAX(sv) OVER (PARTITION BY p) FROM w",
           "SELECT p, SUM(iv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "AVG(iv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(iv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(iv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "COUNT(iv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "SUM(dv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "AVG(dv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(dv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(dv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(dt) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(sv) OVER (PARTITION BY p ORDER BY k "
           "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
           "SELECT p, SUM(iv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "AVG(iv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(iv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(iv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "SUM(dv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "AVG(dv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(dv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(dv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MAX(dt) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
           "MIN(sv) OVER (PARTITION BY p ORDER BY k "
           "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w",
       }) {
    auto ws = parse_select(sql);
    auto u_res = ApplyWindows(ro, *ws, make_prefix_rel(false, false), nullptr,
                              {}, false);
    ASSERT_TRUE(u_res.HasValue()) << sql << ": " << u_res.GetStatus();
    EXPECT_EQ(u_res.Value().input.TotalRows(), 24U);

    auto nu_res =
        ApplyWindows(ro, *ws, make_prefix_rel(true, false), nullptr, {}, false);
    ASSERT_TRUE(nu_res.HasValue()) << sql << ": " << nu_res.GetStatus();
    EXPECT_EQ(nu_res.Value().input.TotalRows(), 24U);

    auto cu_res =
        ApplyWindows(ro, *ws, make_prefix_col(false), nullptr, {}, false);
    ASSERT_TRUE(cu_res.HasValue()) << sql << ": " << cu_res.GetStatus();
    EXPECT_EQ(cu_res.Value().input.TotalRows(), 24U);

    auto cnu_res =
        ApplyWindows(ro, *ws, make_prefix_col(true), nullptr, {}, false);
    ASSERT_TRUE(cnu_res.HasValue()) << sql << ": " << cnu_res.GetStatus();
    EXPECT_EQ(cnu_res.Value().input.TotalRows(), 24U);
  }

  // INT64 SUM overflow in prefix fast path.
  {
    auto ws = parse_select(
        "SELECT SUM(iv) OVER (PARTITION BY p ORDER BY k "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM w");
    auto ov_res =
        ApplyWindows(ro, *ws, make_prefix_rel(false, true), nullptr, {}, false);
    EXPECT_FALSE(ov_res.HasValue());
    EXPECT_EQ(ov_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }

  // 2. JsonExtractField ARRAY<T>[...] fix + positional two-field get_field.
  {
    Scope scope;
    auto eval_get_field = [&](const Value& obj, std::string_view field) {
      Expression e = FunctionCallExp(
          "get_field",
          {ConstantValueExp(obj), ConstantValueExp(Value(std::string(field)))});
      return TryEvaluateFunction(e->AsFunctionCallExpression(), scope, nullptr,
                                 ro, {});
    };

    auto arr_int =
        eval_get_field(Value("{\"arr\": ARRAY<INT64>[10, 20, 30]}"), "arr");
    ASSERT_TRUE(arr_int.HasValue());
    ASSERT_EQ(arr_int.Value().type, ValueType::kArray);
    EXPECT_EQ(arr_int.Value().ArrayElements().size(), 3U);

    auto arr_dbl =
        eval_get_field(Value("{\"arr\": ARRAY<DOUBLE>[1.5, 2.5]}"), "arr");
    ASSERT_TRUE(arr_dbl.HasValue());
    ASSERT_EQ(arr_dbl.Value().type, ValueType::kArray);
    EXPECT_EQ(arr_dbl.Value().ArrayElements().size(), 2U);

    auto arr_str = eval_get_field(
        Value(R"({"arr": ARRAY<STRING>["alpha", "beta"]})"), "arr");
    ASSERT_TRUE(arr_str.HasValue());
    ASSERT_EQ(arr_str.Value().type, ValueType::kArray);
    EXPECT_EQ(arr_str.Value().ArrayElements().size(), 2U);

    auto arr_bool =
        eval_get_field(Value("{\"arr\": ARRAY<BOOL>[true, false]}"), "arr");
    ASSERT_TRUE(arr_bool.HasValue());
    ASSERT_EQ(arr_bool.Value().type, ValueType::kArray);
    EXPECT_EQ(arr_bool.Value().ArrayElements().size(), 2U);

    auto arr_ts = eval_get_field(
        Value("{\"arr\": ARRAY<TIMESTAMP>[2024-01-01 00:00:00+00]}"), "arr");
    ASSERT_TRUE(arr_ts.HasValue());
    EXPECT_EQ(arr_ts.Value().type, ValueType::kArray);

    auto missing_val = eval_get_field(Value("{hello, 42}"), "value");
    EXPECT_FALSE(missing_val.HasValue());
    auto empty_obj = eval_get_field(Value("{}"), "value");
    EXPECT_FALSE(empty_obj.HasValue());
  }

  // 3. Regression guard: TryUnmatchedLeftJoin must not dereference undersized
  //    / moved-from rows in `left.rows`.
  {
    Relation left;
    left.schema = Schema("l", {Column("k", ValueType::kInt64)});
    left.rows.emplace_back();  // Row::Count() == 0
    Relation right;
    right.schema = Schema("r", {Column("k", ValueType::kInt64)});
    right.rows.emplace_back(std::vector<Value>{Value(1)});
    SelectSource src;
    src.table = "r";
    auto res = TryUnmatchedLeftJoin(left, right, src, 0, true);
    ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    EXPECT_FALSE(res.Value().has_value());
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ExistsColumnPayloadHugeSpanAndGroupedNullMaskCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_exjoin_" + RandomString()));

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("r_dense", {Column("k", ValueType::kInt64),
                                           Column("a", ValueType::kInt64),
                                           Column("b", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("r_dense_wide", {Column("k", ValueType::kInt64),
                                           Column("a", ValueType::kInt64),
                                           Column("b", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("l_probe", {Column("k", ValueType::kInt64),
                                           Column("w", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("dim_s", {Column("pk", ValueType::kInt64),
                                              Column("v", ValueType::kInt64),
                                              Column("dv", ValueType::kDouble),
                                              Column("sv", ValueType::kVarChar),
                                              Column("dt", ValueType::kDate)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("fact_s", {Column("id", ValueType::kInt64),
                                          Column("fk", ValueType::kInt64),
                                          Column("gk", ValueType::kInt64),
                                          Column("amt", ValueType::kDouble)}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, r_dense, db->GetTable(ctx, "r_dense"));
    ASSIGN_OR_ASSERT_FAIL(Table, r_dense_wide,
                          db->GetTable(ctx, "r_dense_wide"));
    ASSIGN_OR_ASSERT_FAIL(Table, l_probe, db->GetTable(ctx, "l_probe"));
    ASSIGN_OR_ASSERT_FAIL(Table, dim_s, db->GetTable(ctx, "dim_s"));
    ASSIGN_OR_ASSERT_FAIL(Table, fact_s, db->GetTable(ctx, "fact_s"));

    // >= 32768 rows across multiple LSTable blocks with non-monotonic keys so
    // TryCompilePrebuiltExists hits the parallel bitset and huge-span paths.
    for (int64_t i = 0; i < 33000; ++i) {
      const int64_t k_dense = (i * 17) % 33000;
      const int64_t a = i % 10;
      const int64_t b = (i + 3) % 10;
      ASSERT_TRUE(
          r_dense.Insert(ctx.txn_, Row({Value(k_dense), Value(a), Value(b)}))
              .HasValue());
      const int64_t k_wide = (i == 32999) ? 40000000 : k_dense;
      ASSERT_TRUE(
          r_dense_wide
              .Insert(ctx.txn_, Row({Value(k_wide), Value(a), Value(b)}))
              .HasValue());
    }
    for (int64_t i = 0; i < 128; ++i) {
      ASSERT_TRUE(
          l_probe
              .Insert(ctx.txn_, Row({Value(i % 2 == 0 ? i * 250 : 40000000),
                                     Value(i % 10)}))
              .HasValue());
    }
    for (int64_t i = 1; i <= 40; ++i) {
      ASSERT_TRUE(
          dim_s
              .Insert(ctx.txn_,
                      Row({Value(i), i % 9 == 0 ? Value() : Value(i * 10),
                           Value(static_cast<double>(i) * 0.5),
                           Value("d_" + std::to_string(i)),
                           Value::Date("2024-02-" +
                                       std::to_string(10 + (i % 18)))}))
              .HasValue());
    }
    // Mixed dense/sparse/null mask blocks + unmatched keys for
    // DeferredLSTablePkLookup & fused_grouped_join_stream.cpp.
    for (int64_t i = 0; i < 1024; ++i) {
      const int64_t block = i / 64;
      Value fk = Value((i % 35) + 1);
      Value gk = Value(i % 8);
      if (block == 0 && i % 2 == 0) {
        fk = Value();
      } else if (block == 1 && i % 3 == 0) {
        gk = Value();
      } else if (block == 2) {
        fk = Value((i % 4 == 0) ? (i % 20) + 1 : 999);
      } else if (block == 3) {
        fk = Value(999);
      }
      ASSERT_TRUE(
          fact_s
              .Insert(ctx.txn_, Row({Value(i), fk, gk,
                                     Value(static_cast<double>(i + 1) * 1.5)}))
              .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    SqlEngine analyze_engine(*db);
    TransactionContext actx = db->BeginContext();
    for (std::string_view tbl_name :
         {"r_dense", "r_dense_wide", "l_probe", "dim_s", "fact_s"}) {
      auto res = analyze_engine.Execute(
          actx, "ANALYZE TABLE " + std::string(tbl_name));
      ASSERT_TRUE(res.HasValue()) << tbl_name << ": " << res.GetStatus();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(actx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, r_dense, db->GetTable(ro, "r_dense"));
  ASSIGN_OR_ASSERT_FAIL(Table, r_dense_wide, db->GetTable(ro, "r_dense_wide"));
  ASSIGN_OR_ASSERT_FAIL(Table, l_probe, db->GetTable(ro, "l_probe"));
  ASSIGN_OR_ASSERT_FAIL(Table, dim_s, db->GetTable(ro, "dim_s"));
  ASSIGN_OR_ASSERT_FAIL(Table, fact_s, db->GetTable(ro, "fact_s"));
  ASSERT_NE(r_dense.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(r_dense_wide.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(l_probe.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(dim_s.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(fact_s.RebuildLSTableStore(ro.txn_), nullptr);

  for (std::string_view sql : {
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a = r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a <> r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a < r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a <= r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a > r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a >= r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense r WHERE r.a < r.b AND r.b > 2)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense_wide r WHERE r.a = r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE l.k IN "
           "(SELECT r.k FROM r_dense_wide r WHERE r.a < r.b)",
           "SELECT COUNT(*) FROM l_probe l WHERE EXISTS "
           "(SELECT 1 FROM r_dense r WHERE l.k = r.k AND r.a <> l.w)",
           "SELECT f.gk, SUM(f.amt) FROM fact_s f JOIN dim_s d "
           "ON f.fk = d.pk WHERE d.v > 0 GROUP BY f.gk HAVING SUM(f.amt) > 0",
           "SELECT f.id, d.v, d.dv, d.sv, d.dt FROM fact_s f JOIN dim_s d "
           "ON f.fk = d.pk",
           "SELECT SUM(d.v) FROM fact_s f JOIN dim_s d ON f.fk = d.pk",
           "SELECT id, gk FROM fact_s ORDER BY gk FETCH FIRST 1 ROWS WITH TIES",
           "SELECT * FROM fact_s",
           "SELECT id, fk, gk, amt FROM fact_s",
           "SELECT gk, amt FROM fact_s",
       }) {
    auto rows = RunRelationalSql(ro, sql);
    EXPECT_FALSE(rows.empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ParallelRowJoinTemplatesLargeColumnarWindowAndDisjunctiveScanCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::CompileScanFilter;
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  using relational_detail::InnerJoin;
  using relational_detail::Join;
  using relational_detail::Relation;
  using relational_detail::TryParallelFilterRows;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_pjoin_" + RandomString()));
  TransactionContext ro = db->BeginReadOnlyContext();

  // 1. ParallelHashProbe & ShardedFlat / FlatJoinValues templates over
  //    fixed-row and varchar schemas, inner/left/right/full, single & multi
  //    key.
  {
    Schema l_fixed("lf", {Column("lk", ValueType::kInt64),
                          Column("lvd", ValueType::kDouble),
                          Column("ltag", ValueType::kInt64)});
    Schema r_fixed("rf", {Column("rk", ValueType::kInt64),
                          Column("rvd", ValueType::kDouble),
                          Column("rtag", ValueType::kInt64)});
    Schema l_str("ls", {Column("lk", ValueType::kInt64),
                        Column("lks", ValueType::kVarChar),
                        Column("lvd", ValueType::kDouble)});
    Schema r_str("rs", {Column("rk", ValueType::kInt64),
                        Column("rks", ValueType::kVarChar),
                        Column("rvd", ValueType::kDouble)});

    auto make_fixed = [&](const Schema& sc, size_t n, int64_t offset) {
      Relation rel;
      rel.schema = sc;
      rel.rows.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        const auto k = static_cast<int64_t>((i + offset) % 8000);
        rel.rows.emplace_back(
            std::vector<Value>{i % 97 == 0 ? Value() : Value(k),
                               Value(static_cast<double>(i % 50) * 0.5),
                               Value(static_cast<int64_t>(i % 7))});
      }
      return rel;
    };
    auto make_str = [&](const Schema& sc, size_t n, int64_t offset) {
      Relation rel;
      rel.schema = sc;
      rel.rows.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        const auto k = static_cast<int64_t>((i + offset) % 8000);
        rel.rows.emplace_back(std::vector<Value>{
            Value(k), Value("key_" + std::to_string(k % 2000)),
            Value(static_cast<double>(i % 50) * 0.5)});
      }
      return rel;
    };

    Expression eq_fixed = BinaryExpressionExp(
        ColumnValueExp(ColumnName("lf", "lk")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("rf", "rk")));
    Expression eq_fixed_res = BinaryExpressionExp(
        eq_fixed, BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp(ColumnName("lf", "lvd")),
                            BinaryOperation::kLessThan,
                            ColumnValueExp(ColumnName("rf", "rvd"))));

    for (JoinType jt : {JoinType::kInner, JoinType::kLeft, JoinType::kRight,
                        JoinType::kFull}) {
      SelectSource src;
      src.table = "rf";
      src.join_type = jt;
      src.join_condition = eq_fixed;
      auto r_large = Join(ro, make_fixed(l_fixed, 16400, 0),
                          make_fixed(r_fixed, 8250, 100), src, nullptr, {});
      ASSERT_TRUE(r_large.HasValue()) << r_large.GetStatus();
      EXPECT_FALSE(r_large.Value().rows.empty());

      auto r_small_build =
          Join(ro, make_fixed(l_fixed, 16400, 0), make_fixed(r_fixed, 200, 100),
               src, nullptr, {});
      ASSERT_TRUE(r_small_build.HasValue()) << r_small_build.GetStatus();
      EXPECT_FALSE(r_small_build.Value().rows.empty());

      src.join_condition = eq_fixed_res;
      auto r_res = Join(ro, make_fixed(l_fixed, 16400, 0),
                        make_fixed(r_fixed, 8250, 50), src, nullptr, {});
      ASSERT_TRUE(r_res.HasValue()) << r_res.GetStatus();
    }

    Expression eq_str_only = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ls", "lks")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("rs", "rks")));
    Expression eq_composite = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp(ColumnName("ls", "lk")),
                            BinaryOperation::kEquals,
                            ColumnValueExp(ColumnName("rs", "rk"))),
        BinaryOperation::kAnd, eq_str_only);

    for (JoinType jt : {JoinType::kInner, JoinType::kLeft, JoinType::kFull}) {
      SelectSource src;
      src.table = "rs";
      src.join_type = jt;
      src.join_condition = eq_str_only;
      auto rs1 = Join(ro, make_str(l_str, 16400, 0), make_str(r_str, 8250, 0),
                      src, nullptr, {});
      ASSERT_TRUE(rs1.HasValue()) << rs1.GetStatus();

      src.join_condition = eq_composite;
      auto rs2 = Join(ro, make_str(l_str, 16400, 0), make_str(r_str, 200, 0),
                      src, nullptr, {});
      ASSERT_TRUE(rs2.HasValue()) << rs2.GetStatus();
    }

    auto inn = InnerJoin(ro, make_fixed(l_fixed, 16400, 0),
                         make_fixed(r_fixed, 8250, 0), {eq_fixed}, nullptr, {});
    ASSERT_TRUE(inn.HasValue()) << inn.GetStatus();
  }

  // 2. Large ColumnarTable (>= 8192 rows) with NULLs + sparse partitions +
  //    DOUBLE ORDER BY for TryComputeFlatColumnarWindows.
  {
    auto tbl = std::make_shared<ColumnarTable>();
    constexpr size_t kN = 8250;
    ColumnarChunk ch;
    ch.rows = kN;
    ColumnarColumn cp;
    cp.Init(ValueType::kInt64, false, true, kN);
    cp.has_null = true;
    ColumnarColumn ck;
    ck.Init(ValueType::kInt64, false, true, kN);
    ck.has_null = true;
    ColumnarColumn cdv;
    cdv.Init(ValueType::kDouble, false, false, kN);
    ColumnarColumn cv;
    cv.Init(ValueType::kInt64, false, false, kN);
    for (size_t i = 0; i < kN; ++i) {
      const bool p_null = (i % 101 == 0);
      cp.nulls.push_back(p_null ? 1U : 0U);
      cp.ints.push_back(p_null ? 0 : static_cast<int64_t>(i % 16) * 50000);
      const bool k_null = (i % 137 == 0);
      ck.nulls.push_back(k_null ? 1U : 0U);
      ck.ints.push_back(k_null ? 0 : static_cast<int64_t>(i / 3));
      cdv.doubles.push_back(static_cast<double>(kN - i) * 0.25);
      cv.ints.push_back(static_cast<int64_t>(i));
    }
    ch.columns = {std::move(cp), std::move(ck), std::move(cdv), std::move(cv)};
    tbl->AppendChunk(std::move(ch));
    Schema wsc(
        "w",
        {Column("p", ValueType::kInt64), Column("k", ValueType::kInt64),
         Column("dv", ValueType::kDouble), Column("v", ValueType::kInt64)});

    auto make_col_rel = [&]() {
      Relation r(ro.execution_runtime());
      r.schema = wsc;
      r.SetColumnarTable(tbl, false);
      return r;
    };

    for (std::string_view sql : {
             "SELECT ROW_NUMBER() OVER (PARTITION BY p) FROM w",
             "SELECT ROW_NUMBER() OVER (PARTITION BY p ORDER BY dv DESC) "
             "FROM w",
             "SELECT RANK() OVER (PARTITION BY p ORDER BY k) FROM w",
         }) {
      auto ws = ParseSelectStmt(sql);
      auto wres = ApplyWindows(ro, *ws, make_col_rel(), nullptr, {}, false);
      ASSERT_TRUE(wres.HasValue()) << sql << ": " << wres.GetStatus();
      EXPECT_EQ(wres.Value().input.TotalRows(), kN);
    }

    auto fstmt = ParseSelectStmt(
        "SELECT v FROM w WHERE k = 1 OR (k >= 10 AND p = 2) OR MOD(v, 5) = 0");
    CteMap empty_ctes;
    FilterCompileEnv fenv;
    fenv.context = &ro;
    fenv.ctes = &empty_ctes;
    fenv.input_rows = kN;
    auto cfilter = CompileScanFilter({fstmt->WhereClause()}, wsc, &fenv);
    Relation filtered(ro.execution_runtime());
    filtered.schema = wsc;
    Status fstatus = Status::kSuccess;
    Relation col_src = make_col_rel();
    EXPECT_TRUE(TryParallelFilterRows(ro, col_src, cfilter, wsc, nullptr,
                                      empty_ctes, nullptr, &filtered,
                                      &fstatus));
    ASSERT_EQ(fstatus, Status::kSuccess);
    EXPECT_GT(filtered.TotalRows(), 0U);
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     TlcsArithStage3HoistDisjunctiveAndDeferredLookupCoverage) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_tlcs_" + RandomString()));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("dim_big", {Column("pk", ValueType::kInt64),
                                           Column("v", ValueType::kInt64),
                                           Column("dv", ValueType::kDouble),
                                           Column("sv", ValueType::kVarChar),
                                           Column("dt", ValueType::kDate)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("dim_small", {Column("pk", ValueType::kInt64),
                                        Column("v", ValueType::kInt64),
                                        Column("sv", ValueType::kVarChar)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("tlcs_f", {Column("id", ValueType::kInt64),
                                          Column("k", ValueType::kInt64),
                                          Column("fk", ValueType::kInt64),
                                          Column("gk", ValueType::kInt64),
                                          Column("a", ValueType::kInt64),
                                          Column("b", ValueType::kDouble),
                                          Column("c", ValueType::kDouble),
                                          Column("dv", ValueType::kDouble),
                                          Column("sv", ValueType::kVarChar),
                                          Column("dt", ValueType::kDate)}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, dim_big, db->GetTable(ctx, "dim_big"));
    ASSIGN_OR_ASSERT_FAIL(Table, dim_small, db->GetTable(ctx, "dim_small"));
    ASSIGN_OR_ASSERT_FAIL(Table, tlcs_f, db->GetTable(ctx, "tlcs_f"));

    for (int64_t i = 0; i < 3000; ++i) {
      ASSERT_TRUE(
          dim_big
              .Insert(ctx.txn_,
                      Row({Value(i * 100), i % 11 == 0 ? Value() : Value(i * 3),
                           Value(static_cast<double>(i) * 0.25),
                           Value("db_" + std::to_string(i % 50)),
                           Value::Date("2024-03-" +
                                       std::to_string(10 + (i % 20)))}))
              .HasValue());
    }
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_TRUE(dim_small
                      .Insert(ctx.txn_, Row({Value(i), Value(i * 10),
                                             Value("ds_" + std::to_string(i))}))
                      .HasValue());
    }
    for (int64_t i = 0; i < 8250; ++i) {
      const int64_t fk_val = (i % 13 == 0) ? 999999 : ((i % 2500) * 100);
      ASSERT_TRUE(tlcs_f
                      .Insert(ctx.txn_,
                              Row({Value(i), Value(i % 50), Value(fk_val),
                                   Value(i % 35), Value((i % 20) + 1),
                                   Value(static_cast<double>(i % 30) * 1.5),
                                   Value(static_cast<double>(i % 7) * 0.5),
                                   Value(static_cast<double>(i % 40) * 1.25),
                                   Value("f_" + std::to_string(i % 60)),
                                   Value::Date("2024-04-" +
                                               std::to_string(10 + (i % 20)))}))
                      .HasValue());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  ASSERT_SUCCESS(db->CompactAllTablesToTlcs());
  {
    SqlEngine analyze_engine(*db);
    TransactionContext actx = db->BeginContext();
    for (std::string_view tbl_name : {"dim_big", "dim_small", "tlcs_f"}) {
      auto res = analyze_engine.Execute(
          actx, "ANALYZE TABLE " + std::string(tbl_name));
      ASSERT_TRUE(res.HasValue()) << tbl_name << ": " << res.GetStatus();
      (void)res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(actx.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, dim_big, db->GetTable(ro, "dim_big"));
  ASSIGN_OR_ASSERT_FAIL(Table, dim_small, db->GetTable(ro, "dim_small"));
  ASSIGN_OR_ASSERT_FAIL(Table, tlcs_f, db->GetTable(ro, "tlcs_f"));
  ASSERT_NE(dim_big.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(dim_small.RebuildLSTableStore(ro.txn_), nullptr);
  ASSERT_NE(tlcs_f.RebuildLSTableStore(ro.txn_), nullptr);

  for (std::string_view sql : {
           "SELECT gk, SUM(-(CAST(a AS DOUBLE) * b - c + 1.0)), AVG(a + 2.0) "
           "FROM tlcs_f GROUP BY gk",
           "SELECT k, dv, sv, dt FROM tlcs_f WHERE k = 5 OR (a > 10 AND dv < "
           "50.0)",
           "SELECT f.gk, SUM(f.b) FROM tlcs_f f JOIN dim_big d "
           "ON f.fk = d.pk AND d.v < 500 AND d.sv NOT LIKE 'z%' GROUP BY f.gk",
           "SELECT f.gk, COUNT(*) FROM tlcs_f f JOIN dim_big d "
           "ON f.fk = d.pk WHERE (f.b > 10.0 OR d.v < 200) GROUP BY f.gk",
           "SELECT f.id, d1.v, d1.dv, d1.sv, d1.dt, d2.v FROM tlcs_f f "
           "JOIN dim_big d1 ON f.fk = d1.pk "
           "JOIN dim_small d2 ON f.gk = d2.pk "
           "WHERE d1.v >= 0 AND d2.v >= 0 ORDER BY f.id LIMIT 20",
       }) {
    auto rows = RunRelationalSql(ro, sql);
    EXPECT_FALSE(rows.empty()) << sql;
  }

  // Trigger ColumnarTlcsScanExecutor / DecodeAndFilterBlock ApplyFirstPred +
  // RefinePredInPlace across =, <>, <, <=, >, >= on INT64/DOUBLE/DATE
  // (non-null tlcs_f & nullable dim_big).
  {
    SqlEngine tlcs_engine(*db);
    for (std::string_view sql : {
             "SELECT gk, SUM(a) FROM tlcs_f WHERE a > 2 AND a <= 15 AND a <> "
             "7 AND a >= 3 AND a < 19 AND b > 1.0 AND b <= 20.0 AND b <> 5.0 "
             "AND b >= 2.0 AND b < 25.0 AND dt >= DATE '2024-04-12' AND dt < "
             "DATE '2024-04-28' AND dt <> DATE '2024-04-15' GROUP BY gk",
             "SELECT COUNT(*) FROM tlcs_f WHERE b = 3.0 AND a = 5 AND dt = "
             "DATE '2024-04-12'",
             "SELECT COUNT(*) FROM tlcs_f WHERE dt <= DATE '2024-04-25' AND "
             "dt > DATE '2024-04-11' AND fk <> 999999 AND b < 40.0",
             "SELECT COUNT(*) FROM dim_big WHERE v > 0 AND v <> 33 AND v < "
             "5000 AND v <= 4000 AND v >= 3 AND dv > 1.0 AND dv <> 5.0 AND "
             "dv <= 600.0 AND dv >= 0.5 AND dt <> DATE '2024-03-11'",
             "SELECT COUNT(*) FROM dim_big WHERE v = 3 AND dv = 0.25",
         }) {
      auto res = tlcs_engine.Execute(ro, std::string(sql));
      ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
      auto rows = res.Value().Collect();
      ASSERT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
      EXPECT_FALSE(rows.empty()) << sql;
    }
  }

  // Exercise FilteredHashProbe::ChooseMode across all BinaryOperations and
  // selectivity/transition regimes.
  {
    JoinHashIndex empty_idx;
    std::vector<int64_t> sparse(128, 0);
    sparse[0] = 5;
    std::vector<int64_t> alt(128, 0);
    for (size_t i = 0; i < alt.size(); ++i) {
      alt[i] = (i % 2 == 0) ? 5 : 10;
    }
    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
          BinaryOperation::kAdd}) {
      EXPECT_EQ(
          FilteredHashProbe::ChooseMode(empty_idx, sparse.data(), 16, op, 5),
          FilteredHashProbe::Mode::kDirect);
      (void)FilteredHashProbe::ChooseMode(empty_idx, sparse.data(),
                                          sparse.size(), op, 5);
      (void)FilteredHashProbe::ChooseMode(empty_idx, alt.data(), alt.size(), op,
                                          5);
    }
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DecodeAndFilterBlockApplyAndRefinePredCoverage) {
  using relational_detail::BlockDecodeScratch;
  using relational_detail::BuildColumnarStageSchedule;
  using relational_detail::ColGroupKeySpec;
  using relational_detail::ColKeyKind;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::ColumnarStageSchedule;
  using relational_detail::CompilePredicatesFromExpressions;
  using relational_detail::DecodeAndFilterBlock;
  using relational_detail::TypedFilterCompare;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_decblk_" + RandomString()));
  const Schema schema(
      "blk", {Column("an", ValueType::kInt64), Column("dn", ValueType::kDouble),
              Column("sn", ValueType::kVarChar),
              Column("extra", ValueType::kVarChar)});
  const Schema cschema("cblk", {Column("an", ValueType::kInt64),
                                Column("dn", ValueType::kDouble)});
  {
    TransactionContext w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db->CreateTable(w, cschema));
    for (int64_t i = 0; i < 4096; ++i) {
      std::string sn = (i % 10 == 0) ? "" : "s_" + std::to_string(i % 20);
      std::string ex = "e_" + std::to_string(i % 7);
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_,
                     Row({Value(i % 200), Value(static_cast<double>(i % 100)),
                          Value(std::move(sn)), Value(std::move(ex))}))
              .GetStatus());
      ASSERT_SUCCESS(
          ctbl.Insert(w.txn_, Row({Value(42), Value(3.5)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "blk", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "cblk", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "blk"));
  ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db->GetTable(ro, "cblk"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  const auto ctlcs = ctbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_NE(ctlcs, nullptr);
  ASSERT_GE(tlcs->BlockCount(), 1U);
  ASSERT_GE(ctlcs->BlockCount(), 1U);

  const std::array<slot_t, 4> slots{0, 1, 2, 3};
  ColGroupKeySpec cond_spec;
  cond_spec.kind = ColKeyKind::kCaseWhenVarChar;
  cond_spec.full_col = 3;
  cond_spec.case_else_str = "else";
  TypedFilterCompare cond_tc;
  cond_tc.left = 0;
  cond_tc.op = BinaryOperation::kEquals;
  cond_tc.int_constant = 1;
  cond_tc.constant_payload = true;
  cond_spec.case_conditions.push_back(std::move(cond_tc));

  auto run_blk = [&](const TlcsFile& file, const Schema& sc,
                     std::span<const slot_t> sl,
                     const std::vector<ColGroupKeySpec>& specs,
                     const std::vector<Expression>& fexprs) {
    ColumnarPredicateSet preds;
    if (!CompilePredicatesFromExpressions(fexprs, {}, file, sc, sl, sc,
                                          &preds)) {
      return;
    }
    const ColumnarStageSchedule sched =
        BuildColumnarStageSchedule(sc, preds, specs, {});
    BlockDecodeScratch scratch;
    std::vector<const TlcsFile::DecodedColumnChunk*> col_ptrs(sc.ColumnCount(),
                                                              nullptr);
    std::vector<uint32_t> cand_rows;
    uint64_t scanned = 0;
    (void)DecodeAndFilterBlock(file, 0, sc, preds, sched, &scratch, &col_ptrs,
                               &cand_rows, &scanned);
  };

  auto cmp_i = [](std::string_view col, BinaryOperation op, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(std::string(col))), op,
                               ConstantValueExp(Value(v)));
  };
  auto cmp_d = [](std::string_view col, BinaryOperation op, double v) {
    return BinaryExpressionExp(ColumnValueExp(ColumnName(std::string(col))), op,
                               ConstantValueExp(Value(v)));
  };

  for (BinaryOperation op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    run_blk(*tlcs, schema, slots, {cond_spec}, {cmp_i("an", op, 15)});
    run_blk(*tlcs, schema, slots, {cond_spec}, {cmp_d("dn", op, 15.0)});
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_i("an", BinaryOperation::kEquals, 15), cmp_d("dn", op, 15.0)});
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_d("dn", BinaryOperation::kEquals, 15.0), cmp_i("an", op, 20)});
  }
  run_blk(*tlcs, schema, slots, {cond_spec},
          {cmp_i("an", BinaryOperation::kEquals, 15),
           cmp_i("an", BinaryOperation::kEquals, 0)});

  const std::array<std::pair<BinaryOperation, BinaryOperation>, 4> range_ops = {
      {
          {BinaryOperation::kGreaterThanEquals,
           BinaryOperation::kLessThanEquals},
          {BinaryOperation::kGreaterThanEquals, BinaryOperation::kLessThan},
          {BinaryOperation::kGreaterThan, BinaryOperation::kLessThanEquals},
          {BinaryOperation::kGreaterThan, BinaryOperation::kLessThan},
      }};
  for (auto [lo_op, hi_op] : range_ops) {
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_i("an", lo_op, 10), cmp_i("an", hi_op, 50)});
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_d("dn", lo_op, 10.0), cmp_d("dn", hi_op, 50.0)});
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_d("dn", BinaryOperation::kEquals, 15.0),
             cmp_i("an", lo_op, 10), cmp_i("an", hi_op, 50)});
    run_blk(*tlcs, schema, slots, {cond_spec},
            {cmp_i("an", BinaryOperation::kEquals, 15),
             cmp_d("dn", lo_op, 10.0), cmp_d("dn", hi_op, 50.0)});
  }

  for (const Expression& bnd : {
           cmp_i("an", BinaryOperation::kEquals, 999),
           cmp_i("an", BinaryOperation::kNotEquals, 999),
           cmp_i("an", BinaryOperation::kLessThan, 999),
           cmp_i("an", BinaryOperation::kLessThan, 0),
           cmp_i("an", BinaryOperation::kLessThanEquals, 199),
           cmp_i("an", BinaryOperation::kLessThanEquals, -1),
           cmp_i("an", BinaryOperation::kGreaterThan, -1),
           cmp_i("an", BinaryOperation::kGreaterThan, 200),
           cmp_i("an", BinaryOperation::kGreaterThanEquals, 0),
           cmp_i("an", BinaryOperation::kGreaterThanEquals, 200),
           cmp_d("dn", BinaryOperation::kEquals, 999.0),
           cmp_d("dn", BinaryOperation::kNotEquals, 999.0),
           cmp_d("dn", BinaryOperation::kLessThan, 999.0),
           cmp_d("dn", BinaryOperation::kLessThan, 0.0),
           cmp_d("dn", BinaryOperation::kLessThanEquals, 99.0),
           cmp_d("dn", BinaryOperation::kLessThanEquals, -1.0),
           cmp_d("dn", BinaryOperation::kGreaterThan, -1.0),
           cmp_d("dn", BinaryOperation::kGreaterThan, 100.0),
           cmp_d("dn", BinaryOperation::kGreaterThanEquals, 0.0),
           cmp_d("dn", BinaryOperation::kGreaterThanEquals, 100.0),
       }) {
    run_blk(*tlcs, schema, slots, {cond_spec}, {bnd});
  }

  const std::array<slot_t, 2> cslots{0, 1};
  for (const Expression& cbnd : {
           cmp_i("an", BinaryOperation::kEquals, 42),
           cmp_i("an", BinaryOperation::kNotEquals, 42),
           cmp_d("dn", BinaryOperation::kEquals, 3.5),
           cmp_d("dn", BinaryOperation::kNotEquals, 3.5),
           InExpressionExp(
               ColumnValueExp(ColumnName("an")),
               {ConstantValueExp(Value(42)), ConstantValueExp(Value(50))}),
           InExpressionExp(
               ColumnValueExp(ColumnName("an")),
               {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))}),
       }) {
    run_blk(*ctlcs, cschema, cslots, {}, {cbnd});
  }

  for (std::string_view sql : {
           "SELECT COUNT(*) FROM blk WHERE sn LIKE '%s_1%'",
           "SELECT COUNT(*) FROM blk WHERE sn LIKE '%s_1%' AND an > 5",
           "SELECT COUNT(*), MIN(an) FROM blk WHERE sn <> ''",
           "SELECT COUNT(*) FROM blk WHERE sn LIKE '%nomatch%' AND extra = "
           "'e_1'",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }
  {
    SqlEngine eng(*db);
    for (std::string_view sql : {
             "SELECT COUNT(*) FROM blk WHERE sn LIKE '%s_1%'",
             "SELECT COUNT(*) FROM blk WHERE sn LIKE '%s_1%' AND an > 5",
             "SELECT COUNT(*), MIN(an) FROM blk WHERE sn <> ''",
             "SELECT COUNT(*) FROM blk WHERE sn LIKE '%s_1%' AND extra = 'e_1'",
         }) {
      auto r = eng.Execute(ro, std::string(sql));
      ASSERT_TRUE(r.HasValue()) << sql << ": " << r.GetStatus();
      EXPECT_FALSE(r.Value().Collect().empty()) << sql;
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DeferredTlcsPkPayloadAndConstGroupKeyStarJoinCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_deferpk_" + RandomString()));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("dim_d", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("sname", ValueType::kVarChar),
                                    Column("dval", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("fact_d", {Column("id", ValueType::kInt64),
                                               Column("fk", ValueType::kInt64),
                                               Column("x", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("leaf_dim", {Column("id", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey))}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx, Schema("dim_s", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("lfk", ValueType::kInt64),
                                    Column("g", ValueType::kVarChar)}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, dd, db->GetTable(ctx, "dim_d"));
    ASSIGN_OR_ASSERT_FAIL(Table, fd, db->GetTable(ctx, "fact_d"));
    ASSIGN_OR_ASSERT_FAIL(Table, ld, db->GetTable(ctx, "leaf_dim"));
    ASSIGN_OR_ASSERT_FAIL(Table, ds, db->GetTable(ctx, "dim_s"));

    for (int64_t i = 1; i <= 4096; ++i) {
      ASSERT_SUCCESS(
          dd.Insert(ctx.txn_, Row({Value(i), Value("nm_" + std::to_string(i)),
                                   Value(static_cast<double>(i) * 0.5)}))
              .GetStatus());
      ASSERT_SUCCESS(
          ds.Insert(ctx.txn_,
                    Row({Value(i), Value(i <= 64 ? 1 : 2),
                         Value(i <= 64 ? "F" : "M_" + std::to_string(i % 7))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ld.Insert(ctx.txn_, Row({Value(1)})).GetStatus());
    for (int64_t i = 1; i <= 4500; ++i) {
      Value fk_val;
      if (i % 50 == 0) {
        fk_val = Value();
      } else if (i % 45 == 0) {
        fk_val = Value(int64_t{9999});
      } else if (i < 2000) {
        fk_val = Value((i / 2) + 1);
      } else {
        fk_val = Value(((i * 37) % 4096) + 1);
      }
      ASSERT_SUCCESS(fd.Insert(ctx.txn_, Row({Value(i), fk_val, Value(i % 8)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_d", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "fact_d", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_s", false, false));
    SqlEngine eng(*db);
    for (std::string_view tbl_name : {"dim_d", "fact_d", "dim_s", "leaf_dim"}) {
      auto r = eng.Execute(c, "ANALYZE TABLE " + std::string(tbl_name));
      ASSERT_TRUE(r.HasValue()) << r.GetStatus();
      (void)r.Value().Collect();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT SUM(LENGTH(d.sname)), SUM(d.dval) "
           "FROM fact_d f, dim_d d WHERE f.fk = d.id",
           "SELECT f.x, COUNT(d.id), MAX(d.dval) "
           "FROM fact_d f, dim_d d WHERE f.fk = d.id GROUP BY f.x",
           "SELECT ds.g, COUNT(*), SUM(f.x) "
           "FROM fact_d f, dim_s ds, leaf_dim ld "
           "WHERE f.fk = ds.id AND ds.lfk = ld.id GROUP BY ds.g",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     OocWindowModesAndRecursiveCteUnionDistinctSpillCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_oocwr_" + RandomString()));
  SqlEngine eng(*db);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx, Schema("win_t", {Column("id", ValueType::kInt64),
                                              Column("k", ValueType::kInt64),
                                              Column("off", ValueType::kInt64),
                                              Column("v", ValueType::kInt64)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, wt, db->GetTable(ctx, "win_t"));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(wt.Insert(ctx.txn_, Row({Value(i), Value(i % 4),
                                              Value(i % 4), Value(i * 10)}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  struct ScopedSpillBudget {
    ProcessMemoryBudget& b;
    size_t prev_op;
    bool prev_spill;
    explicit ScopedSpillBudget(size_t bytes)
        : b(ProcessMemoryBudget::Global()),
          prev_op(b.OpMemoryOverrideBytes()),
          prev_spill(b.AlwaysSpillEnabled()) {
      b.SetTestOpMemoryBytes(bytes);
      b.SetTestAlwaysSpill(true);
    }
    ScopedSpillBudget(const ScopedSpillBudget&) = delete;
    ScopedSpillBudget& operator=(const ScopedSpillBudget&) = delete;
    ScopedSpillBudget(ScopedSpillBudget&&) = delete;
    ScopedSpillBudget& operator=(ScopedSpillBudget&&) = delete;
    ~ScopedSpillBudget() {
      b.SetTestAlwaysSpill(prev_spill);
      b.SetTestOpMemoryBytes(prev_op);
    }
  } const spill_guard(65536);

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT id, CUME_DIST() OVER (PARTITION BY k ORDER BY v), "
           "NTILE(3) OVER (PARTITION BY k ORDER BY id) FROM win_t",
           "SELECT id, CUME_DIST() OVER (ORDER BY v), "
           "NTILE(5) OVER (ORDER BY id) FROM win_t",
           "SELECT id, "
           "LAG(v, off, -1) OVER (PARTITION BY k ORDER BY id), "
           "LEAD(v, off, -1) OVER (PARTITION BY k ORDER BY id), "
           "LAG(v, 0) OVER (PARTITION BY k ORDER BY id), "
           "LEAD(v, 0) OVER (PARTITION BY k ORDER BY id) "
           "FROM win_t",
           "WITH RECURSIVE r AS ("
           "  SELECT 1 AS n, 'Abc' AS s "
           "  UNION DISTINCT "
           "  SELECT n + 1, 'abc' FROM r WHERE n < 200"
           ") SELECT COUNT(*) FROM r",
           "WITH RECURSIVE g AS ("
           "  SELECT 1 AS n, 'Abc' AS s "
           "  UNION DISTINCT SELECT 10, 'def' "
           "  UNION DISTINCT "
           "  SELECT n + 1, 'abc' FROM g WHERE n < 30 "
           "  UNION DISTINCT "
           "  SELECT n + 3, 'xyz' FROM g WHERE n < 30"
           ") SELECT COUNT(*) FROM g",
       }) {
    auto res = eng.Execute(ro, std::string(sql));
    ASSERT_TRUE(res.HasValue()) << sql << ": " << res.GetStatus();
    EXPECT_FALSE(res.Value().Collect().empty()) << sql;
    EXPECT_EQ(res.Value().GetStatus(), Status::kSuccess) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     FusedDenseProfitCompactRadixDenseSplitAndParallelScanFilterCoverage) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_fdpr_" + RandomString()));
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("dim_dp", {Column("id", ValueType::kInt64),
                                          Column("dkey", ValueType::kInt64),
                                          Column("dc", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("fact_dp", {Column("fk", ValueType::kInt64),
                                           Column("g1", ValueType::kInt64),
                                           Column("g2", ValueType::kInt64),
                                           Column("price", ValueType::kDouble),
                                           Column("cost", ValueType::kDouble)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("dim_s1", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("pay_s", ValueType::kVarChar),
                                Column("pay_d", ValueType::kDouble),
                                Column("pay_i", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              ctx,
              Schema("dim_s2", {Column("id", ValueType::kInt64,
                                       Constraint(Constraint::kPrimaryKey)),
                                Column("tag", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(ctx,
                        Schema("fact_sp", {Column("fk1", ValueType::kInt64),
                                           Column("fk2", ValueType::kInt64),
                                           Column("n_ok", ValueType::kInt64),
                                           Column("v", ValueType::kDouble),
                                           Column("sn", ValueType::kVarChar)}))
            .GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, ddp, db->GetTable(ctx, "dim_dp"));
    ASSIGN_OR_ASSERT_FAIL(Table, fdp, db->GetTable(ctx, "fact_dp"));
    ASSIGN_OR_ASSERT_FAIL(Table, ds1, db->GetTable(ctx, "dim_s1"));
    ASSIGN_OR_ASSERT_FAIL(Table, ds2, db->GetTable(ctx, "dim_s2"));
    ASSIGN_OR_ASSERT_FAIL(Table, fsp, db->GetTable(ctx, "fact_sp"));

    for (int64_t i = 1; i <= 64; ++i) {
      ASSERT_SUCCESS(
          ddp.Insert(ctx.txn_, Row({Value(i), Value(i % 8),
                                    Value(static_cast<double>(i) * 0.25)}))
              .GetStatus());
      ASSERT_SUCCESS(
          ds2.Insert(ctx.txn_, Row({Value(i), Value(i % 2)})).GetStatus());
    }
    for (int64_t i = 1; i <= 4096; ++i) {
      Value ps = (i % 11 == 0) ? Value() : Value("ps_" + std::to_string(i % 9));
      Value pd = (i % 13 == 0) ? Value() : Value(static_cast<double>(i) * 0.1);
      Value pi = (i % 17 == 0) ? Value() : Value(i * 3);
      ASSERT_SUCCESS(
          ds1.Insert(ctx.txn_, Row({Value(i), ps, pd, pi})).GetStatus());
    }
    for (int64_t i = 0; i < 8192; ++i) {
      Value g1 = Value(i % 16);
      Value g2 = Value(i % 7);
      if (i >= 8180) {
        g1 = (i % 2 == 0) ? Value() : Value(int64_t{1000000000000LL});
      }
      ASSERT_SUCCESS(
          fdp.Insert(ctx.txn_, Row({Value((i % 64) + 1), g1, g2,
                                    Value(static_cast<double>(i % 200) + 1.0),
                                    Value(static_cast<double>(i % 50) + 0.5)}))
              .GetStatus());

      Value nok = (i % 9 == 0) ? Value() : Value(i);
      std::string sn = (i % 5 == 0) ? "hit_s1_" + std::to_string(i % 20)
                                    : "other_" + std::to_string(i % 15);
      ASSERT_SUCCESS(
          fsp.Insert(ctx.txn_, Row({Value((i % 4096) + 1), Value((i % 64) + 1),
                                    nok, Value(static_cast<double>(i % 100)),
                                    Value(std::move(sn))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_dp", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "fact_dp", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_s1", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "dim_s2", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "fact_sp", false, false));
    SqlEngine eng(*db);
    for (std::string_view tbl :
         {"dim_dp", "fact_dp", "dim_s1", "dim_s2", "fact_sp"}) {
      auto r = eng.Execute(c, "ANALYZE TABLE " + std::string(tbl));
      ASSERT_TRUE(r.HasValue()) << r.GetStatus();
      (void)r.Value().Collect();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT f.g2, SUM(f.price - d.dc), COUNT(*) "
           "FROM fact_dp f, dim_dp d WHERE f.fk = d.id GROUP BY f.g2",
           "SELECT f.g2, d.dkey, SUM(f.price - f.cost) "
           "FROM fact_dp f, dim_dp d WHERE f.fk = d.id "
           "GROUP BY f.g2, d.dkey HAVING SUM(f.price - f.cost) > 10.0",
           "SELECT f.g1, f.g2, SUM(f.price), AVG(f.price) "
           "FROM fact_dp f, dim_dp d WHERE f.fk = d.id GROUP BY f.g1, f.g2",
           "SELECT d1.id, d1.pay_s, d1.pay_d, d1.pay_i, SUM(f.v) "
           "FROM fact_sp f, dim_s1 d1, dim_s2 d2 "
           "WHERE f.fk1 = d1.id AND f.fk2 = d2.id AND f.n_ok IS NOT NULL "
           "AND d2.tag = 1 GROUP BY d1.id, d1.pay_s, d1.pay_d, d1.pay_i",
           "SELECT f.g2 FROM fact_dp f "
           "WHERE f.g1 IN (SELECT d.id FROM dim_dp d WHERE d.dkey = 1) "
           "AND EXISTS (SELECT 1 FROM dim_s2 s WHERE s.id = f.fk AND s.tag = "
           "0)",
           "SELECT COUNT(*) FROM fact_sp WHERE sn IN ('hit_s1_0', 'hit_s1_5')",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  {
    SqlEngine eng(*db);
    for (std::string_view sql : {
             "SELECT COUNT(*) FROM fact_sp WHERE sn LIKE '%hit_s1%'",
             "SELECT COUNT(*) FROM fact_sp WHERE sn LIKE '%hit_s1%' AND fk2 > "
             "5",
             "SELECT COUNT(*), MIN(fk2) FROM fact_sp WHERE sn <> ''",
         }) {
      auto r = eng.Execute(ro, std::string(sql));
      ASSERT_TRUE(r.HasValue()) << sql << ": " << r.GetStatus();
      EXPECT_FALSE(r.Value().Collect().empty()) << sql;
      EXPECT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    }
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DecodeAndFilterBlockStagesAndWindowColumnarExtremumCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::BlockDecodeScratch;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::ColumnarStageSchedule;
  using relational_detail::ColumnarTable;
  using relational_detail::ContainsPrecheck;
  using relational_detail::DecodeAndFilterBlock;
  using relational_detail::Relation;
  using relational_detail::TypedFilterCompare;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_stg_" + RandomString()));
  const Schema schema("nblk", {Column("an", ValueType::kInt64),
                               Column("dn", ValueType::kDouble),
                               Column("sn", ValueType::kVarChar),
                               Column("extra", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "nblk"));
    for (int64_t i = 0; i < 4096; ++i) {
      Value av = (i % 17 == 0) ? Value() : Value(i % 200);
      Value dv = (i % 19 == 0) ? Value() : Value(static_cast<double>(i % 100));
      Value sv = (i % 11 == 0)
                     ? Value()
                     : Value((i % 5 == 0) ? "s_1_" + std::to_string(i % 20)
                                          : "other_" + std::to_string(i % 15));
      std::string ex = "e_" + std::to_string(i % 7);
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({av, dv, sv, Value(std::move(ex))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "nblk", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "nblk"));
  const auto tlcs = tbl.GetBackingTlcsStore();
  ASSERT_NE(tlcs, nullptr);
  ASSERT_GE(tlcs->BlockCount(), 1U);

  auto run_manual = [&](const ColumnarPredicateSet& preds,
                        const ColumnarStageSchedule& sched) {
    BlockDecodeScratch scratch;
    std::vector<const TlcsFile::DecodedColumnChunk*> col_ptrs(4, nullptr);
    std::vector<uint32_t> cand_rows;
    uint64_t scanned = 0;
    (void)DecodeAndFilterBlock(*tlcs, 0, schema, preds, sched, &scratch,
                               &col_ptrs, &cand_rows, &scanned);
  };

  TypedFilterCompare cmp_an;
  cmp_an.left = 0;
  cmp_an.op = BinaryOperation::kGreaterThanEquals;
  cmp_an.constant_payload = true;
  cmp_an.int_constant = 10;

  TypedFilterCompare cmp_dn;
  cmp_dn.left = 1;
  cmp_dn.op = BinaryOperation::kLessThanEquals;
  cmp_dn.is_double = true;
  cmp_dn.constant_payload = true;
  cmp_dn.double_constant = 50.0;

  TypedFilterCompare cmp_sn_contains;
  cmp_sn_contains.left = 2;
  cmp_sn_contains.op = BinaryOperation::kEquals;
  cmp_sn_contains.string_payload = true;
  cmp_sn_contains.constant_payload = true;
  cmp_sn_contains.string_constant = "s_1";
  cmp_sn_contains.string_match = TypedFilterCompare::StringMatchKind::kContains;

  TypedFilterCompare cmp_sn_ne_empty;
  cmp_sn_ne_empty.left = 2;
  cmp_sn_ne_empty.op = BinaryOperation::kNotEquals;
  cmp_sn_ne_empty.string_payload = true;
  cmp_sn_ne_empty.constant_payload = true;
  cmp_sn_ne_empty.string_constant = "";

  TypedFilterCompare cond_guard;
  cond_guard.left = 0;
  cond_guard.op = BinaryOperation::kEquals;
  cond_guard.constant_payload = true;
  cond_guard.int_constant = 15;

  ContainsPrecheck pc_s1;
  pc_s1.full_col = 2;
  pc_s1.needle = "s_1";

  {
    ColumnarPredicateSet preds;
    preds.compares = {cmp_sn_contains};
    preds.contains_prechecks = {pc_s1};
    ColumnarStageSchedule sched;
    sched.stage1a_cols = {2};
    run_manual(preds, sched);
  }
  {
    ColumnarPredicateSet preds;
    preds.compares = {cmp_sn_contains, cmp_an, cmp_dn};
    preds.contains_prechecks = {pc_s1};
    ColumnarStageSchedule sched;
    sched.stage1a_cols = {2};
    sched.stage1c_cols = {1};
    sched.stage1b_cols = {0};
    sched.stage1b_len_only = {0};
    sched.stage2_cols = {3};
    sched.stage2_len_only = {0};
    sched.cond_cols = {2};
    sched.cond_guards = {{cond_guard}};
    run_manual(preds, sched);
  }
  {
    ColumnarPredicateSet preds;
    preds.compares = {cmp_an, cmp_dn};
    ColumnarStageSchedule sched;
    sched.stage1b_cols = {0};
    sched.stage1b_len_only = {0};
    sched.stage1c_cols = {1};
    sched.stage2_cols = {3};
    sched.stage2_len_only = {0};
    sched.cond_cols = {2};
    sched.cond_guards = {{cond_guard}};
    run_manual(preds, sched);
  }
  {
    ColumnarPredicateSet preds;
    preds.compares = {cmp_sn_ne_empty};
    ColumnarStageSchedule sched;
    sched.stage1b_cols = {2};
    sched.stage1b_len_only = {0};
    run_manual(preds, sched);
  }

  {
    const Schema ws(
        "ws", {Column("pk", ValueType::kInt64), Column("an", ValueType::kInt64),
               Column("dn", ValueType::kDouble)});
    Relation rel(ro.execution_runtime());
    rel.schema = ws;
    auto ctab = std::make_shared<ColumnarTable>();
    for (int base = 0; base < 8250; base += 2048) {
      const size_t n = static_cast<size_t>(std::min(2048, 8250 - base));
      ColumnarChunk ch;
      ch.InitFromSchema(ws, n);
      ch.rows = n;
      ch.columns[0].ints.resize(n);
      ch.columns[1].ints.resize(n);
      ch.columns[1].nulls.resize(n, 0);
      ch.columns[1].has_null = true;
      ch.columns[2].doubles.resize(n);
      ch.columns[2].nulls.resize(n, 0);
      ch.columns[2].has_null = true;
      for (size_t r = 0; r < n; ++r) {
        const int64_t idx = base + static_cast<int64_t>(r);
        ch.columns[0].ints[r] = idx % 7;
        if (idx % 13 == 0) {
          ch.columns[1].nulls[r] = 1;
          ch.columns[1].ints[r] = 0;
        } else {
          ch.columns[1].ints[r] = idx * 10;
        }
        if (idx % 11 == 0) {
          ch.columns[2].nulls[r] = 1;
          ch.columns[2].doubles[r] = 0.0;
        } else if (idx % 53 == 0) {
          ch.columns[2].doubles[r] = std::numeric_limits<double>::quiet_NaN();
        } else {
          ch.columns[2].doubles[r] = static_cast<double>(idx % 97) * 0.5;
        }
      }
      ctab->AppendChunk(std::move(ch));
    }
    rel.SetColumnarTable(std::move(ctab), true);

    std::vector<NamedExpression> items;
    const auto make_wp = [&](std::string fn, const char* col, const char* nm) {
      auto w = std::make_shared<WindowFunctionCallExpression>();
      w->function = std::move(fn);
      w->args = {ColumnValueExp(ColumnName(col))};
      w->partition_by = {ColumnValueExp(ColumnName("pk"))};
      items.emplace_back(nm, Expression(w));
    };
    make_wp("MIN", "dn", "min_dn");
    make_wp("MAX", "dn", "max_dn");
    make_wp("SUM", "an", "sum_an");
    make_wp("AVG", "an", "avg_an");
    SelectStatement win_stmt;
    win_stmt.SetSelectList(std::move(items));
    auto out = ApplyWindows(ro, win_stmt, std::move(rel), nullptr, {}, false);
    ASSERT_TRUE(out.HasValue()) << out.GetStatus();
    EXPECT_EQ(out.Value().input.TotalRows(), 8250U);
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ParallelScanFilterConstAndDenseFilteredGroupsCoverage) {
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::CompiledScanFilter;
  using relational_detail::CompileScanFilter;
  using relational_detail::PrebuiltMembershipPredicate;
  using relational_detail::Relation;
  using relational_detail::TryParallelFilterRows;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_psfcf_" + RandomString()));
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    const Schema sc(
        "sc", {Column("k", ValueType::kInt64), Column("f", ValueType::kInt64)});
    Relation rel(ro.execution_runtime());
    rel.schema = sc;
    auto ctab = std::make_shared<ColumnarTable>();
    for (int chunk_kind = 0; chunk_kind < 4; ++chunk_kind) {
      ColumnarChunk ch;
      ch.InitFromSchema(sc, 2048);
      ch.rows = 2048;
      if (chunk_kind == 0) {
        ch.columns[0].SetConstantInt(ValueType::kInt64, false, 7, 2048);
      } else if (chunk_kind == 1) {
        ch.columns[0].SetConstantNull(ValueType::kInt64, false, false, 2048);
      } else if (chunk_kind == 2) {
        ch.columns[0].SetConstantInt(ValueType::kInt64, false, 99, 2048);
      } else {
        ch.columns[0].ints.assign(2048, 7);
        ch.columns[0].nulls.assign(2048, 0);
        ch.columns[0].has_null = true;
        ch.columns[0].nulls[0] = 1;
      }
      ch.columns[1].ints.assign(2048, 1);
      ctab->AppendChunk(std::move(ch));
    }
    rel.SetColumnarTable(std::move(ctab), true);

    auto rf_match = RuntimeFilterBuilder::FromKeys({7, 8});
    RuntimeFilterBuilder empty_b;
    auto rf_reject_all = empty_b.Build(true);
    for (const auto& rf : {rf_match, rf_reject_all}) {
      CompiledScanFilter flt = CompileScanFilter(
          {BinaryExpressionExp(ColumnValueExp(ColumnName("f")),
                               BinaryOperation::kEquals,
                               ConstantValueExp(Value(int64_t{1})))},
          sc, nullptr);
      PrebuiltMembershipPredicate mp;
      mp.column = 0;
      mp.domain_type = ValueType::kInt64;
      mp.runtime_filter = rf;
      flt.prebuilt_membership.push_back(std::move(mp));
      Relation out;
      Status err = Status::kSuccess;
      EXPECT_TRUE(TryParallelFilterRows(ro, rel, flt, sc, nullptr, {}, nullptr,
                                        &out, &err));
      EXPECT_EQ(err, Status::kSuccess);
    }
    ASSERT_SUCCESS(ro.PreCommit());
  }

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend binary unavailable";
  }

  {
    TransactionContext ctx = db->BeginContext();
    SqlEngine eng(*db);
    auto exec_ok = [&](std::string_view sql) {
      auto r = eng.Execute(ctx, std::string(sql));
      ASSERT_TRUE(r.HasValue()) << sql << ": " << r.GetStatus();
      (void)r.Value().Collect();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess) << sql;
    };
    exec_ok(
        "CREATE TABLE l_q11 (gk INT64, jk INT64, v0 INT64, v1 DOUBLE) "
        "USING lstable");
    exec_ok("CREATE TABLE d_q11 (id INT64 PRIMARY KEY) USING lstable");
    ASSIGN_OR_ASSERT_FAIL(Table, lq, db->GetTable(ctx, "l_q11"));
    ASSIGN_OR_ASSERT_FAIL(Table, dq, db->GetTable(ctx, "d_q11"));
    for (int64_t i = 1; i <= 32; ++i) {
      ASSERT_SUCCESS(dq.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    for (int64_t i = 0; i < 4096; ++i) {
      ASSERT_SUCCESS(
          lq.Insert(ctx.txn_,
                    Row({Value(i / 8), Value((i % 32) + 1), Value((i % 10) + 1),
                         Value(static_cast<double>(i % 7) + 0.5)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "l_q11", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "d_q11", false, false));
    SqlEngine eng(*db);
    for (std::string_view tbl : {"l_q11", "d_q11"}) {
      auto r = eng.Execute(c, "ANALYZE TABLE " + std::string(tbl));
      ASSERT_TRUE(r.HasValue()) << r.GetStatus();
      (void)r.Value().Collect();
      ASSERT_EQ(r.Value().GetStatus(), Status::kSuccess);
    }
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  for (std::string_view sql : {
           "SELECT f.gk, SUM(f.v0 * f.v1) AS s "
           "FROM l_q11 f, d_q11 d WHERE f.jk = d.id "
           "GROUP BY f.gk HAVING SUM(f.v0 * f.v1) > 0.0001 * "
           "(SELECT SUM(f2.v0 * f2.v1) FROM l_q11 f2, d_q11 d2 "
           "WHERE f2.jk = d2.id)",
           "SELECT gk, v0, v1 FROM l_q11 ORDER BY (v0 + v1) DESC LIMIT 5",
           "SELECT id FROM d_q11 ORDER BY id DESC LIMIT 1",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }
  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DirectFlatColumnarWindowAndTlcsStage1aCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::BlockDecodeScratch;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::ColumnarStageSchedule;
  using relational_detail::ColumnarTable;
  using relational_detail::ContainsPrecheck;
  using relational_detail::CteMap;
  using relational_detail::DecodeAndFilterBlock;
  using relational_detail::Relation;
  using relational_detail::TypedFilterCompare;
  using relational_detail::WindowedInput;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_wintlcs_" + RandomString()));
  const Schema schema(
      "wbt", {Column("an", ValueType::kInt64), Column("dn", ValueType::kDouble),
              Column("sn", ValueType::kVarChar),
              Column("raw_sn", ValueType::kVarChar)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, schema).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "wbt"));
    std::vector<Row> batch;
    batch.reserve(4096);
    for (int64_t i = 0; i < 4096; ++i) {
      std::string dict_s =
          "https://example.org/item_" + std::to_string(i % 24) + "_alpha";
      std::string flat_s =
          (i % 20 == 0) ? ""
                        : ("unique_payload_prefix_" + std::to_string(i % 600) +
                           "_" + std::to_string((i * 7) % 13));
      batch.emplace_back(std::vector<Value>{
          Value(i % 250), Value(static_cast<double>(i % 100)),
          Value(std::move(dict_s)), Value(std::move(flat_s))});
    }
    for (const Row& r : batch) {
      ASSERT_SUCCESS(tbl.Insert(w.txn_, r).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "wbt", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  std::shared_ptr<const TlcsFile> tlcs;
  {
    TransactionContext ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "wbt"));
    tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_GE(tlcs->BlockCount(), 1U);

    auto run_sched = [&](const ColumnarPredicateSet& preds,
                         const ColumnarStageSchedule& sched) {
      BlockDecodeScratch scratch;
      std::vector<const TlcsFile::DecodedColumnChunk*> col_ptrs(4, nullptr);
      std::vector<uint32_t> cand_rows;
      uint64_t scanned = 0;
      (void)DecodeAndFilterBlock(*tlcs, 0, schema, preds, sched, &scratch,
                                 &col_ptrs, &cand_rows, &scanned);
    };

    TypedFilterCompare cmp_sn_contains;
    cmp_sn_contains.left = 2;
    cmp_sn_contains.op = BinaryOperation::kEquals;
    cmp_sn_contains.string_payload = true;
    cmp_sn_contains.constant_payload = true;
    cmp_sn_contains.string_constant = "item_1";
    cmp_sn_contains.string_match =
        TypedFilterCompare::StringMatchKind::kContains;

    TypedFilterCompare ne_empty;
    ne_empty.left = 3;
    ne_empty.op = BinaryOperation::kNotEquals;
    ne_empty.string_payload = true;
    ne_empty.constant_payload = true;
    ne_empty.string_constant = "";

    TypedFilterCompare cmp_i;
    cmp_i.left = 0;
    cmp_i.op = BinaryOperation::kLessThan;
    cmp_i.constant_payload = true;
    cmp_i.int_constant = 200;

    TypedFilterCompare cmp_d;
    cmp_d.left = 1;
    cmp_d.op = BinaryOperation::kGreaterThanEquals;
    cmp_d.is_double = true;
    cmp_d.constant_payload = true;
    cmp_d.double_constant = 10.0;

    // 1. stage1a compressed contains hit -> stage1c -> stage1b -> stage2.
    {
      ColumnarPredicateSet preds;
      ContainsPrecheck cp;
      cp.full_col = 2;
      cp.needle = "item_1";
      preds.contains_prechecks.push_back(cp);
      preds.compares = {cmp_sn_contains, cmp_i, cmp_d};

      ColumnarStageSchedule sched;
      sched.stage1a_cols = {2};
      sched.stage1b_cols = {0};
      sched.stage1b_len_only = {0};
      sched.stage1c_cols = {1};
      sched.stage2_cols = {3};
      sched.stage2_len_only = {0};
      run_sched(preds, sched);

      // Miss needle in compressed dict/zstd block -> empty hit_rows early exit.
      preds.contains_prechecks[0].needle = "no_such_item_xyz";
      run_sched(preds, sched);
    }

    // 2. Non-dictionary varchar `raw_sn <> ''` hitting varchar_ends branch.
    {
      ColumnarPredicateSet preds;
      preds.compares = {ne_empty};
      ColumnarStageSchedule sched;
      sched.stage1b_cols = {3};
      sched.stage1b_len_only = {0};
      sched.stage2_cols = {0};
      sched.stage2_len_only = {0};
      run_sched(preds, sched);
    }

    // 3. Empty stage1a/1b/1c with stage2_cols -> full-block ordinal path.
    {
      ColumnarPredicateSet preds;
      ColumnarStageSchedule sched;
      sched.stage2_cols = {0, 1};
      sched.stage2_len_only = {0, 0};
      run_sched(preds, sched);
    }

    // Direct flat ColumnarTable window paths: sparse PARTITION BY keys
    // (disables dense_part_agg -> hits run_partitioned_buckets<64>,
    // <256>, Range ties, PrefixOp::kCount/kSum/kAvg, and unframed shards).
    auto build_win_table = [](size_t rows, bool with_nulls) {
      auto tab = std::make_shared<ColumnarTable>();
      ColumnarChunk ch;
      ch.rows = rows;
      ch.columns.resize(4);
      ch.columns[0].Init(ValueType::kInt64, false, false, 0);
      ch.columns[1].Init(ValueType::kInt64, false, false, 0);
      ch.columns[2].Init(ValueType::kInt64, false, false, 0);
      ch.columns[3].Init(ValueType::kDouble, false, false, 0);
      ch.columns[0].ints.resize(rows);
      ch.columns[1].ints.resize(rows);
      ch.columns[2].ints.resize(rows);
      ch.columns[3].doubles.resize(rows);
      if (with_nulls) {
        for (size_t c = 0; c < 4; ++c) {
          ch.columns[c].nulls.assign(rows, 0);
          ch.columns[c].has_null = true;
        }
      }
      for (size_t i = 0; i < rows; ++i) {
        ch.columns[0].ints[i] =
            static_cast<int64_t>((i * 100003ULL) % 50000000ULL);
        ch.columns[1].ints[i] = static_cast<int64_t>(i / 3);
        ch.columns[2].ints[i] = static_cast<int64_t>((i % 97) - 20);
        ch.columns[3].doubles[i] = static_cast<double>(i % 71) * 1.25;
        if (with_nulls) {
          if (i % 19 == 0) {
            ch.columns[0].nulls[i] = 1;
          }
          if (i % 23 == 0) {
            ch.columns[1].nulls[i] = 1;
          }
          if (i % 29 == 0) {
            ch.columns[2].nulls[i] = 1;
          }
          if (i % 31 == 0) {
            ch.columns[3].nulls[i] = 1;
          }
        }
      }
      tab->AppendChunk(std::move(ch));
      return tab;
    };

    const Schema win_schema(
        "wt",
        {Column("pk", ValueType::kInt64), Column("ord", ValueType::kInt64),
         Column("iv", ValueType::kInt64), Column("dv", ValueType::kDouble)});

    for (bool with_nulls : {false, true}) {
      for (std::string_view sql : {
               "SELECT COUNT(iv) OVER (PARTITION BY pk ORDER BY ord "
               "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
               "COUNT(dv) OVER (PARTITION BY pk ORDER BY ord "
               "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
               "SUM(dv) OVER (PARTITION BY pk ORDER BY ord "
               "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
               "AVG(dv) OVER (PARTITION BY pk ORDER BY ord "
               "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
               "AVG(iv) OVER (PARTITION BY pk ORDER BY ord "
               "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM wt",
               "SELECT SUM(iv) OVER (PARTITION BY pk), "
               "AVG(iv) OVER (PARTITION BY pk), "
               "MIN(iv) OVER (PARTITION BY pk), "
               "MAX(iv) OVER (PARTITION BY pk), "
               "SUM(dv) OVER (PARTITION BY pk), "
               "AVG(dv) OVER (PARTITION BY pk), "
               "COUNT(iv) OVER (PARTITION BY pk) FROM wt",
           }) {
        Relation in_rel(ro.execution_runtime());
        in_rel.schema = win_schema;
        in_rel.SetColumnarTable(build_win_table(4096, with_nulls), true);
        auto stmt = ParseSelectStmt(sql);
        ASSIGN_OR_ASSERT_FAIL(
            WindowedInput, wres,
            ApplyWindows(ro, *stmt, std::move(in_rel), nullptr, CteMap{}));
        EXPECT_EQ(wres.input.TotalRows(), 4096U);
      }
    }

    // Trigger >= 65536 row 256-bucket path.
    {
      Relation big_in(ro.execution_runtime());
      big_in.schema = win_schema;
      big_in.SetColumnarTable(build_win_table(65536, false), true);
      auto stmt = ParseSelectStmt(
          "SELECT SUM(iv) OVER (PARTITION BY pk ORDER BY ord "
          "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM wt");
      ASSIGN_OR_ASSERT_FAIL(
          WindowedInput, wres,
          ApplyWindows(ro, *stmt, std::move(big_in), nullptr, CteMap{}));
      EXPECT_EQ(wres.input.TotalRows(), 65536U);
    }

    ASSERT_SUCCESS(ro.PreCommit());
  }
}

TEST(ExecutorDetailDirectPart5Test,
     ParallelFilterEncodingsHybridJoinSortAndFusedPathsCoverage) {
  using relational_detail::ApplyOrderBy;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::CompiledScanFilter;
  using relational_detail::CompileScanFilter;
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  using relational_detail::HybridHashJoin;
  using relational_detail::MembershipStringSet;
  using relational_detail::PrebuiltMembershipPredicate;
  using relational_detail::Relation;
  using relational_detail::TryParallelFilterRows;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_parhyb_" + RandomString()));

  // Resident LSTables (no compaction) for DenseProfitGroups &
  // FusedRawAggregates.
  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("fg_dim", {Column("pk", ValueType::kInt64,
                                          Constraint(Constraint::kPrimaryKey)),
                                   Column("tag", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("fg_fact", {Column("id", ValueType::kInt64,
                                           Constraint(Constraint::kPrimaryKey)),
                                    Column("fk", ValueType::kInt64),
                                    Column("dk", ValueType::kInt64),
                                    Column("iv", ValueType::kInt64),
                                    Column("dv", ValueType::kDouble),
                                    Column("sn", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, d, db->GetTable(w, "fg_dim"));
    ASSIGN_OR_ASSERT_FAIL(Table, f, db->GetTable(w, "fg_fact"));
    for (int64_t k = 1; k <= 32; ++k) {
      ASSERT_SUCCESS(
          d.Insert(w.txn_, Row({Value(k), Value(k % 5)})).GetStatus());
    }
    for (int64_t i = 0; i < 2048; ++i) {
      ASSERT_SUCCESS(
          f.Insert(w.txn_, Row({Value(i), Value((i % 32) + 1),
                                Value((i % 7) * 100), Value((i % 50) + 1),
                                Value(0.01 * static_cast<double>(i % 20)),
                                Value("cat_" + std::to_string(i % 12))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();

  // 1. ParallelScanFilter: non-null kFlat, kFrameOfReference, kDictionary
  // string_values, and fast_scaled_cmp (`d0 < 0.8 * d1`, with/without sel).
  {
    auto dict_owner = std::make_shared<LSTableColumnDictionary>();
    dict_owner->active = true;
    dict_owner->entries = {"red", "blue", "green", "yellow"};
    auto dict_codes = std::make_shared<std::vector<uint8_t>>(2048, 0);
    auto dict_nulls = std::make_shared<std::vector<uint8_t>>(2048, 0);
    auto for_bytes = std::make_shared<std::vector<uint8_t>>(2048, 0);
    auto for_nulls = std::make_shared<std::vector<uint8_t>>(2048, 0);
    for (size_t i = 0; i < 2048; ++i) {
      (*dict_codes)[i] = static_cast<uint8_t>(i % 4);
      (*for_bytes)[i] = static_cast<uint8_t>(i % 50);
    }

    auto tab = std::make_shared<ColumnarTable>();
    for (int pass = 0; pass < 2; ++pass) {
      ColumnarChunk ch;
      ch.rows = 2048;
      ch.columns.resize(5);
      ch.columns[0].Init(ValueType::kInt64, false, false, 0);
      ch.columns[0].ints.assign(2048, 0);
      for (size_t i = 0; i < 2048; ++i) {
        ch.columns[0].ints[i] = static_cast<int64_t>(i % 16);
      }
      ch.columns[1].SetBorrowedFrameOfReference(
          for_bytes, ValueType::kInt64, false, 1, 1000, for_bytes->data(),
          pass == 1, pass == 1 ? for_nulls->data() : nullptr, 2048);
      ch.columns[2].SetBorrowedNarrowDict(
          dict_owner.get(), dict_codes, ValueType::kVarChar, false, false,
          false, dict_codes->data(), nullptr, 2048);
      ch.columns[3].Init(ValueType::kDouble, false, false, 0);
      ch.columns[4].Init(ValueType::kDouble, false, false, 0);
      ch.columns[3].doubles.resize(2048);
      ch.columns[4].doubles.resize(2048);
      if (pass == 1) {
        ch.columns[3].nulls.assign(2048, 0);
        ch.columns[4].nulls.assign(2048, 0);
        ch.columns[3].has_null = true;
        ch.columns[4].has_null = true;
        ch.columns[3].nulls[0] = 1;
      }
      for (size_t i = 0; i < 2048; ++i) {
        ch.columns[3].doubles[i] = static_cast<double>(i % 30);
        ch.columns[4].doubles[i] = static_cast<double>(i % 40) + 1.0;
      }
      tab->AppendChunk(std::move(ch));
    }

    const Schema sc(
        "pf",
        {Column("kf", ValueType::kInt64), Column("kfor", ValueType::kInt64),
         Column("kdict", ValueType::kVarChar), Column("da", ValueType::kDouble),
         Column("db", ValueType::kDouble)});
    Relation rel(ro.execution_runtime());
    rel.schema = sc;
    rel.SetColumnarTable(tab, true);

    CteMap empty_ctes;
    FilterCompileEnv env{
        .context = &ro, .ctes = &empty_ctes, .input_relation = &rel};

    // Runtime filters + kDictionary string membership + fast_scaled_cmp with
    // sel.
    auto rf_group0 = RuntimeFilterBuilder::FromKeys({1, 2, 3, 4});
    auto rf_group1 = RuntimeFilterBuilder::FromKeys({1005, 1010, 1015});
    ScanRuntimeFilter srf;
    srf.column = 0;
    srf.type = ValueType::kInt64;
    srf.group = rf_group0;
    ScanRuntimeFilter extra_srf;
    extra_srf.column = 1;
    extra_srf.type = ValueType::kInt64;
    extra_srf.group = rf_group1;
    srf.extra.push_back(extra_srf);

    auto stmt_scaled = ParseSelectStmt("SELECT kf FROM pf WHERE da < 0.8 * db");
    CompiledScanFilter flt =
        CompileScanFilter(SplitConjuncts(stmt_scaled->WhereClause()), sc, &env);
    auto str_set = std::make_shared<MembershipStringSet>();
    str_set->insert("red");
    str_set->insert("green");
    PrebuiltMembershipPredicate mp;
    mp.column = 2;
    mp.domain_type = ValueType::kVarChar;
    mp.string_values = std::move(str_set);
    flt.prebuilt_membership.push_back(std::move(mp));

    Relation out(ro.execution_runtime());
    Status err = Status::kSuccess;
    EXPECT_TRUE(TryParallelFilterRows(ro, rel, flt, sc, nullptr, empty_ctes,
                                      &srf, &out, &err, nullptr));
    ASSERT_SUCCESS(err);

    // fast_scaled_cmp alone without prior sel.
    Relation out_no_sel(ro.execution_runtime());
    CompiledScanFilter flt_only_scaled =
        CompileScanFilter(SplitConjuncts(stmt_scaled->WhereClause()), sc, &env);
    EXPECT_TRUE(TryParallelFilterRows(ro, rel, flt_only_scaled, sc, nullptr,
                                      empty_ctes, nullptr, &out_no_sel, &err,
                                      nullptr));
    ASSERT_SUCCESS(err);
  }

  // 2. HybridHashJoin with spilled inputs (inner and left null_safe).
  {
    const Schema jsc(
        "j", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    for (bool left_join : {false, true}) {
      Relation lrel(ro.execution_runtime());
      Relation rrel(ro.execution_runtime());
      lrel.schema = jsc;
      rrel.schema = jsc;
      lrel.EnsureSpill();
      rrel.EnsureSpill();
      for (int64_t i = 0; i < 64; ++i) {
        lrel.AddRow(Row({Value(i % 2 == 0 ? i % 16 : int64_t{}), Value(i)}));
        rrel.AddRow(Row({Value(i % 12), Value(i * 10)}));
      }
      lrel.AddRow(Row({Value(), Value(999)}));
      rrel.AddRow(Row({Value(), Value(888)}));
      ASSERT_SUCCESS(lrel.FinishSpill());
      ASSERT_SUCCESS(rrel.FinishSpill());
      size_t cmps = 0;
      ASSIGN_OR_ASSERT_FAIL(Relation, joined,
                            HybridHashJoin(
                                std::move(lrel), std::move(rrel), {0}, {0},
                                [](const Row&) { return true; }, left_join,
                                &cmps, left_join, false));
      EXPECT_GT(joined.TotalRows(), 0U);
    }
  }

  // 3. ApplyOrderBy direct columnar computed key LIMIT 5 and row LIMIT 1.
  {
    const Schema ssc(
        "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    auto tab = std::make_shared<ColumnarTable>();
    ColumnarChunk ch;
    ch.rows = 64;
    ch.columns.resize(2);
    ch.columns[0].Init(ValueType::kInt64, false, false, 0);
    ch.columns[1].Init(ValueType::kInt64, false, false, 0);
    ch.columns[0].ints.resize(64);
    ch.columns[1].ints.resize(64);
    for (size_t i = 0; i < 64; ++i) {
      ch.columns[0].ints[i] = static_cast<int64_t>(i);
      ch.columns[1].ints[i] = static_cast<int64_t>((63 - i) * 2);
    }
    tab->AppendChunk(std::move(ch));
    Relation col_rel(ro.execution_runtime());
    col_rel.schema = ssc;
    col_rel.SetColumnarTable(tab, true);
    auto stmt_top5 =
        ParseSelectStmt("SELECT a, b FROM s ORDER BY a + b DESC LIMIT 5");
    ASSERT_SUCCESS(
        ApplyOrderBy(ro, *stmt_top5, &col_rel, nullptr, CteMap{}, true));
    EXPECT_EQ(col_rel.TotalRows(), 5U);

    Relation row_rel(ro.execution_runtime());
    row_rel.schema = ssc;
    for (int64_t i = 0; i < 64; ++i) {
      row_rel.AddRow(Row({Value((i * 17) % 64), Value(i)}));
    }
    auto stmt_top1 = ParseSelectStmt("SELECT a, b FROM s ORDER BY a LIMIT 1");
    ASSERT_SUCCESS(
        ApplyOrderBy(ro, *stmt_top1, &row_rel, nullptr, CteMap{}, true));
    EXPECT_EQ(row_rel.TotalRows(), 1U);
  }

  // 4. Fused dense / profit / raw aggregates over resident LSTables.
  for (std::string_view sql : {
           "SELECT f.fk, d.tag, SUM(f.iv * (1.0 - f.dv) - 1.0) "
           "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
           "WHERE f.dk >= 100 GROUP BY f.fk, d.tag",
           "SELECT f.fk, f.dk, COUNT(*), SUM(f.iv), MIN(f.dv), MAX(f.sn) "
           "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
           "GROUP BY f.fk, f.dk",
           "SELECT d.tag, SUM(f.iv), COUNT(DISTINCT f.sn) "
           "FROM fg_fact f JOIN fg_dim d ON f.fk = d.pk "
           "GROUP BY d.tag",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ParallelHashProbeAndFusedGroupedJoinPathsCoverage) {
  using relational_detail::CteMap;
  using relational_detail::Join;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_phpfgj_" + RandomString()));
  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("fdim", {Column("pk", ValueType::kInt64,
                                        Constraint(Constraint::kPrimaryKey)),
                                 Column("tag", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("ffact", {Column("id", ValueType::kInt64,
                                         Constraint(Constraint::kPrimaryKey)),
                                  Column("fk", ValueType::kInt64),
                                  Column("gk", ValueType::kInt64),
                                  Column("iv", ValueType::kInt64),
                                  Column("dv", ValueType::kDouble),
                                  Column("sn", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, d, db->GetTable(w, "fdim"));
    ASSIGN_OR_ASSERT_FAIL(Table, f, db->GetTable(w, "ffact"));
    for (int64_t k = 1; k <= 1024; ++k) {
      ASSERT_SUCCESS(
          d.Insert(w.txn_, Row({Value(k), Value(k % 17)})).GetStatus());
    }
    for (int64_t i = 0; i < 4096; ++i) {
      ASSERT_SUCCESS(
          f.Insert(w.txn_, Row({Value(i), Value((i % 1024) + 1),
                                Value((i % 64) + 10), Value((i % 100) + 1),
                                Value(0.01 * static_cast<double>(i % 25)),
                                Value("grp_" + std::to_string(i % 19))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  CteMap empty_ctes;

  // 1. Direct ParallelHashProbe (`kParallelProbeMinLeftRows = 16384`):
  //    (a) INT64 key FULL OUTER JOIN, stream_is_left = true, no residual
  //    (b) INT64 key FULL OUTER JOIN, stream_is_left = false, bytecode residual
  //    (c) VARCHAR key LEFT OUTER JOIN, stream_is_left = true, no residual
  {
    const Schema lsc("l", {Column("lk", ValueType::kInt64),
                           Column("lv", ValueType::kInt64)});
    const Schema rsc("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kInt64)});

    // (a) stream_is_left = true, no residual, FULL OUTER JOIN
    {
      Relation l(ro.execution_runtime());
      Relation r(ro.execution_runtime());
      l.schema = lsc;
      r.schema = rsc;
      l.rows.reserve(16384);
      for (int64_t i = 0; i < 16384; ++i) {
        if (i % 97 == 0) {
          l.AddRow(Row({Value(), Value(i)}));
        } else {
          l.AddRow(Row({Value(i % 80), Value(i)}));
        }
      }
      r.rows.reserve(64);
      for (int64_t i = 0; i < 64; ++i) {
        if (i == 0) {
          r.AddRow(Row({Value(), Value(i * 10)}));
        } else {
          r.AddRow(Row({Value(i % 40), Value(i * 10)}));
        }
      }
      Expression cond = BinaryExpressionExp(
          ColumnValueExp(ColumnName("l", "lk")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("r", "rk")));
      SelectSource src("r", "r", nullptr, JoinType::kFull, cond);
      ASSIGN_OR_ASSERT_FAIL(
          Relation, joined,
          Join(ro, std::move(l), std::move(r), src, nullptr, empty_ctes));
      EXPECT_GT(joined.TotalRows(), 16384U);
    }

    // (b) stream_is_left = false (left=64, right=16384), FULL OUTER + residual
    {
      Relation l(ro.execution_runtime());
      Relation r(ro.execution_runtime());
      l.schema = lsc;
      r.schema = rsc;
      l.rows.reserve(64);
      for (int64_t i = 0; i < 64; ++i) {
        l.AddRow(Row({Value(i == 0 ? int64_t{-1} : i % 40), Value(i % 15)}));
      }
      r.rows.reserve(16384);
      for (int64_t i = 0; i < 16384; ++i) {
        std::vector<Value> vals;
        if (i % 2 == 0) {
          vals.reserve(6);
        }
        vals.push_back((i % 97 == 0) ? Value() : Value(i % 80));
        vals.emplace_back(i % 30);
        r.AddRow(Row(std::move(vals)));
      }
      Expression eq = BinaryExpressionExp(
          ColumnValueExp(ColumnName("l", "lk")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("r", "rk")));
      Expression res = BinaryExpressionExp(
          ColumnValueExp(ColumnName("l", "lv")), BinaryOperation::kLessThan,
          ColumnValueExp(ColumnName("r", "rv")));
      Expression cond = BinaryExpressionExp(eq, BinaryOperation::kAnd, res);
      SelectSource src("r", "r", nullptr, JoinType::kFull, cond);
      ASSIGN_OR_ASSERT_FAIL(
          Relation, joined,
          Join(ro, std::move(l), std::move(r), src, nullptr, empty_ctes));
      EXPECT_GT(joined.TotalRows(), 16384U);
    }

    // (c) VARCHAR key LEFT OUTER JOIN (16384 probe rows)
    {
      const Schema slsc("ls", {Column("lk", ValueType::kVarChar),
                               Column("lv", ValueType::kInt64)});
      const Schema srsc("rs", {Column("rk", ValueType::kVarChar),
                               Column("rv", ValueType::kInt64)});
      Relation l(ro.execution_runtime());
      Relation r(ro.execution_runtime());
      l.schema = slsc;
      r.schema = srsc;
      l.rows.reserve(16384);
      for (int64_t i = 0; i < 16384; ++i) {
        Value k =
            (i % 101 == 0) ? Value() : Value("key_" + std::to_string(i % 70));
        l.AddRow(Row({std::move(k), Value(i)}));
      }
      for (int64_t i = 0; i < 64; ++i) {
        r.AddRow(Row({Value("key_" + std::to_string(i % 35)), Value(i * 5)}));
      }
      Expression cond = BinaryExpressionExp(
          ColumnValueExp(ColumnName("ls", "lk")), BinaryOperation::kEquals,
          ColumnValueExp(ColumnName("rs", "rk")));
      SelectSource src("rs", "rs", nullptr, JoinType::kLeft, cond);
      ASSIGN_OR_ASSERT_FAIL(
          Relation, joined,
          Join(ro, std::move(l), std::move(r), src, nullptr, empty_ctes));
      EXPECT_GE(joined.TotalRows(), 16384U);
    }
  }

  // 2. Resident 4096x1024 fused grouped joins -> DenseFilteredGroups,
  //    DenseProfitGroups, TryCollapsedRightGroupedJoin, and FusedRawAggregates.
  for (std::string_view sql : {
           "SELECT f.fk, d.tag, SUM(f.iv * (1.0 - f.dv) - 1.0) "
           "FROM ffact f JOIN fdim d ON f.fk = d.pk "
           "GROUP BY f.fk, d.tag",
           "SELECT f.gk, COUNT(*), SUM(f.iv), MIN(f.dv), MAX(f.sn) "
           "FROM ffact f JOIN fdim d ON f.fk = d.pk "
           "WHERE f.gk >= 15 GROUP BY f.gk",
           "SELECT d.tag, COUNT(*), SUM(f.iv), MIN(f.iv), MAX(f.iv) "
           "FROM ffact f JOIN fdim d ON f.fk = d.pk "
           "GROUP BY d.tag",
           "SELECT d.pk, COUNT(*) "
           "FROM ffact f JOIN fdim d ON f.fk = d.pk "
           "GROUP BY d.pk",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DirectParallelTableScanPostFilterAndTopKQuotientCoverage) {
  using relational_detail::BuildKeyProjectionMap;
  using relational_detail::ColAggKind;
  using relational_detail::ColAggSpec;
  using relational_detail::ColGroupKeySpec;
  using relational_detail::ColKeyKind;
  using relational_detail::ColumnarOrderBinding;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::CompiledScanFilter;
  using relational_detail::CompilePredicatesFromExpressions;
  using relational_detail::CompileScanFilter;
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  using relational_detail::KeyProjectionMap;
  using relational_detail::OutputSlotBinding;
  using relational_detail::PartitionedColumnarAggRequest;
  using relational_detail::Relation;
  using relational_detail::TryParallelTableScan;
  using relational_detail::UtcTimestampTruncUnit;
  using relational_detail::partitioned_detail::
      TryRunQuotientBucketHeavyHittersTopK;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_pts_topk_" + RandomString()));
  const Schema pts_schema(
      "pts",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("d", ValueType::kDouble), Column("tag", ValueType::kVarChar),
       Column("extra", ValueType::kVarChar),
       Column("unused", ValueType::kInt64)});
  const Schema topk_schema(
      "tk", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("ts_str", ValueType::kVarChar),
             Column("tag", ValueType::kVarChar),
             Column("tag_raw", ValueType::kVarChar),
             Column("w", ValueType::kDouble)});
  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, pts_schema).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, topk_schema).GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("f3", {Column("id", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("mk", ValueType::kInt64),
                               Column("fk", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("m3", {Column("pk", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("sk", ValueType::kInt64),
                               Column("mv", ValueType::kInt64)}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateTable(
              w, Schema("s3", {Column("pk", ValueType::kInt64,
                                      Constraint(Constraint::kPrimaryKey)),
                               Column("payload", ValueType::kVarChar)}))
            .GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, pts, db->GetTable(w, "pts"));
    ASSIGN_OR_ASSERT_FAIL(Table, tk, db->GetTable(w, "tk"));
    ASSIGN_OR_ASSERT_FAIL(Table, f3, db->GetTable(w, "f3"));
    ASSIGN_OR_ASSERT_FAIL(Table, m3, db->GetTable(w, "m3"));
    ASSIGN_OR_ASSERT_FAIL(Table, s3, db->GetTable(w, "s3"));

    for (int64_t i = 0; i < 2048; ++i) {
      ASSERT_SUCCESS(
          pts.Insert(
                 w.txn_,
                 Row({Value(i % 40), Value(i % 100),
                      Value(static_cast<double>(i % 50)),
                      Value((i % 3 == 0) ? "htt_val_" + std::to_string(i % 8)
                                         : "xyz_val_" + std::to_string(i % 8)),
                      Value("extra_" + std::to_string(i % 15)), Value(i * 2)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 1600; ++i) {
      std::string timestamp = std::format("2024-05-01 {:02}:{:02}:{:02}",
                                          (i / 60) % 24, i % 60, (i * 7) % 60);
      Value tag =
          (i % 31 == 0) ? Value() : Value("dict_" + std::to_string(i % 12));
      Value tag_raw =
          (i % 37 == 0)
              ? Value()
              : Value((i % 29 == 0) ? "" : "raw_" + std::to_string(i % 350));
      ASSERT_SUCCESS(tk.Insert(w.txn_, Row({Value(i), Value(i * 3),
                                            Value(std::move(timestamp)),
                                            std::move(tag), std::move(tag_raw),
                                            Value(i % 5 == 0 ? -1.0 : 2.0)}))
                         .GetStatus());
    }
    for (int64_t k = 1; k <= 32; ++k) {
      ASSERT_SUCCESS(
          s3.Insert(w.txn_, Row({Value(k), Value("pay_" + std::to_string(k))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 5000; ++i) {
      Value sk = (i % 13 == 0)
                     ? Value()
                     : Value((i % 11 == 0) ? int64_t{9999} : (i % 32) + 1);
      ASSERT_SUCCESS(
          m3.Insert(w.txn_, Row({Value(i), std::move(sk), Value(i * 3)}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 4096; ++i) {
      ASSERT_SUCCESS(
          f3.Insert(w.txn_, Row({Value(i), Value(i % 5000), Value(i % 20)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "pts", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tk", false, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "f3", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  CteMap empty_ctes;

  // 1. TryParallelTableScan tlcs_post_filter_ok + stage3_cols.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, pts_tbl, db->GetTable(ro, "pts"));
    auto rf = RuntimeFilterBuilder::FromKeys({1, 2, 3, 5, 10, 15, 20});
    Relation dummy(ro.execution_runtime());
    dummy.schema = pts_schema;
    FilterCompileEnv env{
        .context = &ro, .ctes = &empty_ctes, .input_relation = &dummy};
    auto fstmt = ParseSelectStmt(
        "SELECT id, a, d, tag, extra, unused FROM pts WHERE "
        "(a >= 2 AND SUBSTR(tag, 1, 3) IN ('htt', 'abc') AND a + d > 5.0) "
        "OR (a = 1 AND SUBSTR(tag, 1, 3) IN ('xyz', 'foo') AND id * 2 > 0)");
    CompiledScanFilter flt = CompileScanFilter(
        SplitConjuncts(fstmt->WhereClause()), pts_schema, &env);
    Relation out_col(ro.execution_runtime());
    Status err = Status::kSuccess;
    EXPECT_TRUE(TryParallelTableScan(
        ro, pts_tbl, nullptr, rf.get(), ValueType::kInt64, slot_t{0}, true,
        &flt, pts_schema, nullptr, empty_ctes, &out_col, &err, nullptr, true));
    ASSERT_SUCCESS(err);
  }

  // 2. TryRunQuotientBucketHeavyHittersTopK: single varchar (dict + raw +
  // null),
  //    near_unique (with & without preds), and 3-key UTC date_part_jit.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, tk_tbl, db->GetTable(ro, "tk"));
    const auto tlcs = tk_tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);

    const auto make_slot = [](OutputSlotBinding::Kind kind, size_t idx) {
      OutputSlotBinding b;
      b.kind = kind;
      b.index = idx;
      return b;
    };
    const auto k1_exp = ColumnValueExp("k1");
    const auto k2_exp = ColumnValueExp("k2");
    const auto ts_exp = ColumnValueExp("ts_str");
    const auto tag_exp = ColumnValueExp("tag");
    const auto tag_raw_exp = ColumnValueExp("tag_raw");
    const auto count_exp =
        AggregateExpressionExp(AggregationType::kCount, nullptr);

    const Expression pred_exp =
        BinaryExpressionExp(ColumnValueExp("w"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(0.0)));
    const std::array<slot_t, 6> slots{0, 1, 2, 3, 4, 5};
    ColumnarPredicateSet preds;
    ASSERT_TRUE(CompilePredicatesFromExpressions(
        {pred_exp}, {}, *tlcs, topk_schema, slots, topk_schema, &preds));
    ColAggSpec count_spec;
    count_spec.expr = &count_exp->AsAggregateExpression();
    count_spec.kind = ColAggKind::kCountStar;
    const std::vector<ColAggSpec> aggs{count_spec};
    const std::vector<ColumnarOrderBinding> order_bindings{ColumnarOrderBinding{
        .binding = make_slot(OutputSlotBinding::Kind::kAgg, 0),
        .order = SortKeyOrder(false, false, Collation::kNone)}};

    auto run_topk = [&](const std::vector<ColGroupKeySpec>& ks,
                        const std::vector<uint32_t>& blocks,
                        const ColumnarPredicateSet& pset,
                        const SelectStatement& stmt,
                        const std::vector<OutputSlotBinding>& emits) {
      ASSIGN_OR_ASSERT_FAIL(KeyProjectionMap, km,
                            BuildKeyProjectionMap(*tlcs, blocks, ks));
      const PartitionedColumnarAggRequest req{
          .stmt = stmt,
          .tlcs = tlcs,
          .qualified_schema = topk_schema,
          .table_schema = topk_schema,
          .preds = pset,
          .candidate_blocks = blocks,
          .key_specs = ks,
          .agg_specs = aggs,
          .positional_having = {},
          .emit_bindings = emits,
          .order_bindings = order_bindings,
          .fold_cache_key = "",
          .scan_begin = std::chrono::steady_clock::now()};
      auto res = TryRunQuotientBucketHeavyHittersTopK(req, km);
      ASSERT_TRUE(res.HasValue());
    };

    const std::vector<uint32_t> blk20(20, 0);
    const std::vector<uint32_t> blk512(512, 0);

    // (a) Single dict VarChar key & single raw VarChar key.
    for (int col : {3, 4}) {
      for (bool with_preds : {false, true}) {
        SelectStatement stmt;
        stmt.SetLimit(5);
        stmt.SetSelectList(
            {{col == 3 ? "tag" : "tag_raw", col == 3 ? tag_exp : tag_raw_exp},
             {"c", count_exp}});
        stmt.SetGroupBy({col == 3 ? tag_exp : tag_raw_exp});
        std::vector<ColGroupKeySpec> ks(1);
        ks[0].kind = ColKeyKind::kColVarChar;
        ks[0].full_col = static_cast<slot_t>(col);
        ks[0].original_expr_str = (col == 3) ? "tag" : "tag_raw";
        run_topk(ks, blk20, with_preds ? preds : ColumnarPredicateSet{}, stmt,
                 {make_slot(OutputSlotBinding::Kind::kKey, 0),
                  make_slot(OutputSlotBinding::Kind::kAgg, 0)});
      }
    }

    // (b) near_unique numeric pair with >= 512 blocks (unfiltered & filtered).
    for (bool with_preds : {false, true}) {
      SelectStatement stmt;
      stmt.SetLimit(5);
      stmt.SetSelectList({{"k1", k1_exp}, {"k2", k2_exp}, {"c", count_exp}});
      stmt.SetGroupBy({k1_exp, k2_exp});
      std::vector<ColGroupKeySpec> ks(2);
      ks[0].kind = ColKeyKind::kColInt64;
      ks[0].full_col = 0;
      ks[0].original_expr_str = "k1";
      ks[1].kind = ColKeyKind::kColInt64;
      ks[1].full_col = 1;
      ks[1].original_expr_str = "k2";
      run_topk(ks, blk512, with_preds ? preds : ColumnarPredicateSet{}, stmt,
               {make_slot(OutputSlotBinding::Kind::kKey, 0),
                make_slot(OutputSlotBinding::Kind::kKey, 1),
                make_slot(OutputSlotBinding::Kind::kAgg, 0)});
    }

    // (c) 3-key UTC extract + date_part_jit with >= 512 blocks.
    {
      SelectStatement stmt;
      stmt.SetLimit(5);
      stmt.SetSelectList({{"k1", k1_exp},
                          {"ts", ts_exp},
                          {"tag", tag_raw_exp},
                          {"c", count_exp}});
      stmt.SetGroupBy({k1_exp, ts_exp, tag_raw_exp});
      std::vector<ColGroupKeySpec> ks(3);
      ks[0].kind = ColKeyKind::kColInt64;
      ks[0].full_col = 0;
      ks[0].original_expr_str = "k1";
      ks[1].kind = ColKeyKind::kUtcTimestampExtract;
      ks[1].full_col = 2;
      ks[1].trunc_unit = UtcTimestampTruncUnit::kHour;
      ks[1].original_expr_str = "EXTRACT(HOUR FROM ts_str)";
      ks[2].kind = ColKeyKind::kColVarChar;
      ks[2].full_col = 4;
      ks[2].original_expr_str = "tag_raw";
      run_topk(ks, blk512, ColumnarPredicateSet{}, stmt,
               {make_slot(OutputSlotBinding::Kind::kKey, 0),
                make_slot(OutputSlotBinding::Kind::kKey, 1),
                make_slot(OutputSlotBinding::Kind::kKey, 2),
                make_slot(OutputSlotBinding::Kind::kAgg, 0)});
    }
  }

  // 3. Star join dimension payload append & replace (`build_input.cpp`).
  for (std::string_view sql : {
           "SELECT f.id, m.mv, s.payload "
           "FROM f3 f JOIN m3 m ON f.mk = m.pk "
           "JOIN s3 s ON m.sk = s.pk WHERE f.fk >= 1",
           "SELECT f.id, m.mv, s.payload "
           "FROM f3 f JOIN m3 m ON f.mk = m.pk "
           "LEFT JOIN s3 s ON m.sk = s.pk WHERE f.fk >= 1 LIMIT 50",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ParallelTableScanDirectTlcsStreamAndEdgePathsCoverage) {
  using relational_detail::BuildKeyProjectionMap;
  using relational_detail::ColAggKind;
  using relational_detail::ColAggSpec;
  using relational_detail::ColGroupKeySpec;
  using relational_detail::ColKeyKind;
  using relational_detail::ColumnarOrderBinding;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::CompiledScanFilter;
  using relational_detail::CompileScanFilter;
  using relational_detail::CteMap;
  using relational_detail::FilterCompileEnv;
  using relational_detail::KeyProjectionMap;
  using relational_detail::OutputSlotBinding;
  using relational_detail::PartitionedColumnarAggRequest;
  using relational_detail::Relation;
  using relational_detail::TryParallelTableScan;
  using relational_detail::partitioned_detail::
      TryRunQuotientBucketHeavyHittersTopK;

  const std::string db_name = "p5_pts_iv_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema proj_sc(
      "ptiv",
      {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
       Column("d", ValueType::kDouble), Column("dt", ValueType::kDate),
       Column("tag", ValueType::kVarChar), Column("extra", ValueType::kVarChar),
       Column("unused", ValueType::kInt64)});
  const Schema nu_sc("tknu", {Column("k1", ValueType::kInt64),
                              Column("k2", ValueType::kInt64)});

  {
    TransactionContext w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, proj_sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, nu_sc).GetStatus());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(w, "ptiv"));
    ASSIGN_OR_ASSERT_FAIL(Table, nutbl, db->GetTable(w, "tknu"));

    for (int64_t i = 0; i < 16384; ++i) {
      Value v_id = (i % 41 == 0) ? Value() : Value(i % 40);
      Value v_a = Value(i % 100);
      Value v_d =
          (i % 37 == 0) ? Value() : Value(static_cast<double>(i % 50) + 0.5);
      Value v_dt =
          (i % 43 == 0) ? Value() : Value::DateFromDays(19800 + (i % 30));
      Value v_tag =
          (i % 47 == 0)
              ? Value()
              : Value((i % 3 == 0) ? "htt_val_" + std::to_string(i % 6)
                                   : "xyz_val_" + std::to_string(i % 6));
      Value v_ex = (i % 53 == 0) ? Value()
                                 : Value(std::string(140, 'x') + "_ext_" +
                                         std::to_string(i % 300));
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({std::move(v_id), std::move(v_a),
                                             std::move(v_d), std::move(v_dt),
                                             std::move(v_tag), std::move(v_ex),
                                             Value(i * 3)}))
                         .GetStatus());
    }
    for (int64_t i = 0; i < 16500; ++i) {
      ASSERT_SUCCESS(
          nutbl.Insert(w.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "tknu", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  SqlEngine engine(*db);
  {
    TransactionContext w = db->BeginContext();
    for (std::string_view ddl : {
             "CREATE TABLE ows (k INT64, d DOUBLE, ds DATE, s STRING)",
             "CREATE TABLE ctd (id INT64, grp INT64, dv DOUBLE)",
             "CREATE TABLE fg2_dim (pk INT64 PRIMARY KEY, tag INT64)",
             "CREATE TABLE fg2_fact (id INT64 PRIMARY KEY, fk INT64, gk INT64, "
             "iv INT64, dv DOUBLE)",
             "CREATE TABLE sidx_t (id INT64 PRIMARY KEY, a INT64, s STRING)",
             "CREATE INDEX sidx_a ON sidx_t(a)",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(w, ddl));
      (void)qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << ddl;
    }
    {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr,
                            engine.Execute(w,
                                           "INSERT INTO fg2_dim VALUES "
                                           "(1, 1), (2, 0), (3, 1), (4, 2)"));
      (void)qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess);
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ows, db->GetTable(w, "ows"));
    for (int64_t i = 0; i < 40; ++i) {
      double dv = (i == 0) ? std::numeric_limits<double>::quiet_NaN()
                           : (i == 1 ? -0.0 : static_cast<double>(i % 10));
      ASSERT_SUCCESS(
          ows.Insert(w.txn_, Row({Value(i % 7), Value(dv),
                                  Value::DateFromDays(19800 + (i % 5)),
                                  Value("s_" + std::to_string(i % 4))}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, ctd, db->GetTable(w, "ctd"));
    for (int64_t i = 0; i < 4096; ++i) {
      double dv =
          (i % 17 == 0)
              ? std::numeric_limits<double>::quiet_NaN()
              : ((i % 2 == 0) ? 0.0 : -0.0 + static_cast<double>(i % 19));
      Value dv_v = (i % 23 == 0) ? Value() : Value(dv);
      ASSERT_SUCCESS(
          ctd.Insert(w.txn_, Row({Value(i), Value(i % 16), std::move(dv_v)}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, fg2f, db->GetTable(w, "fg2_fact"));
    for (int64_t i = 0; i < 4096; ++i) {
      ASSERT_SUCCESS(
          fg2f.Insert(w.txn_,
                      Row({Value(i), Value((i % 5) + 1), Value(i % 16),
                           Value((i % 30) + 1), Value(0.01 * (i % 20))}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, sidx, db->GetTable(w, "sidx_t"));
    for (int64_t i = 0; i < 1500; ++i) {
      ASSERT_SUCCESS(
          sidx.Insert(w.txn_, Row({Value(i), Value(i % 25),
                                   Value("val_" + std::to_string(i % 10))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "ctd", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  CteMap empty_ctes;

  // 1. Direct TryParallelTableScan on uncompacted RowPage table with tiny
  //    columnar pool limit (`use_batch_columnar_morsels`, `lstable_store ==
  //    nullptr`).
  {
    const size_t saved_col_limit =
        ProcessMemoryBudget::Global().ColumnarPoolLimit();
    ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(1024);
    struct RestoreColLimit {
      size_t prev;
      explicit RestoreColLimit(size_t p) : prev(p) {}
      RestoreColLimit(const RestoreColLimit&) = delete;
      RestoreColLimit& operator=(const RestoreColLimit&) = delete;
      RestoreColLimit(RestoreColLimit&&) = delete;
      RestoreColLimit& operator=(RestoreColLimit&&) = delete;
      ~RestoreColLimit() {
        ProcessMemoryBudget::Global().SetColumnarPoolLimitForTest(prev);
      }
    } restore_col_limit(saved_col_limit);

    ASSIGN_OR_ASSERT_FAIL(Table, ptiv_tbl, db->GetTable(ro, "ptiv"));
    Relation dummy(ro.execution_runtime());
    dummy.schema = proj_sc;
    FilterCompileEnv env{
        .context = &ro, .ctes = &empty_ctes, .input_relation = &dummy};

    Relation out(ro.execution_runtime());
    Status err = Status::kSuccess;
    EXPECT_TRUE(TryParallelTableScan(
        ro, ptiv_tbl, nullptr, nullptr, ValueType::kInt64, std::nullopt, true,
        nullptr, proj_sc, nullptr, empty_ctes, &out, &err, nullptr, true));
    ASSERT_SUCCESS(err);
    EXPECT_EQ(out.TotalRows(), 16384U);

    auto fstmt = ParseSelectStmt(
        "SELECT id, a, d, dt, tag, extra, unused FROM ptiv WHERE "
        "a >= 10 AND d < 40.0");
    CompiledScanFilter flt =
        CompileScanFilter(SplitConjuncts(fstmt->WhereClause()), proj_sc, &env);
    auto rf_sparse = RuntimeFilterBuilder::FromKeys({1, 2, 3});
    Relation out_flt(ro.execution_runtime());
    EXPECT_TRUE(TryParallelTableScan(ro, ptiv_tbl, nullptr, rf_sparse.get(),
                                     ValueType::kInt64, slot_t{0}, true, &flt,
                                     proj_sc, nullptr, empty_ctes, &out_flt,
                                     &err, nullptr, true));
    ASSERT_SUCCESS(err);
  }

  // 1b. OocSetOpSink coercions + error paths + spilled/skew setops, plus
  //     OocSubqueryCache inner spill under tight budget.
  for (std::string_view sql : {
           "SELECT NULL UNION DISTINCT SELECT 1",
           "SELECT 1 UNION ALL SELECT 1.5",
           "SELECT CAST(1 AS UINT64) UNION ALL SELECT 1.5",
           "SELECT DATE '2024-01-01' UNION ALL SELECT '2024-01-02'",
           "SELECT '2024-01-01' UNION ALL SELECT DATE '2024-01-02'",
       }) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(ro, sql));
    EXPECT_FALSE(qr.Collect().empty()) << sql;
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
  }
  for (std::string_view bad_sql : {
           "SELECT [1, 2] UNION ALL SELECT 1",
           "SELECT 1, 2 UNION ALL SELECT 1",
           "SELECT 'abc' UNION ALL SELECT 123",
           "SELECT 'abc' UNION ALL SELECT 1.5",
       }) {
    auto bad_qr = engine.Execute(ro, bad_sql);
    if (bad_qr.HasValue()) {
      (void)bad_qr.Value().Collect();
      EXPECT_FALSE(bad_qr.Value().GetStatus().ok()) << bad_sql;
    }
  }
  {
    BudgetResetGuard tight(256, /*always_spill=*/true);
    for (std::string_view sql : {
             "SELECT k FROM ows INTERSECT ALL SELECT fk FROM fg2_fact",
             "SELECT k FROM ows EXCEPT ALL SELECT fk FROM fg2_fact",
             "SELECT d.pk, (SELECT SUM(f.iv) FROM fg2_fact f "
             "WHERE f.fk = d.pk AND f.gk < 8) FROM fg2_dim d",
             "SELECT d.pk FROM fg2_dim d WHERE EXISTS ("
             "SELECT 1 FROM fg2_fact f WHERE f.fk = d.pk AND f.iv > 5)",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(ro, sql));
      (void)qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
    }
  }

  // 2. near_unique TopK quotient sieve across 8 distinct TLCS blocks.
  {
    ASSIGN_OR_ASSERT_FAIL(Table, nutbl, db->GetTable(ro, "tknu"));
    const auto tlcs = nutbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    const uint32_t nb = tlcs->BlockCount();
    std::vector<uint32_t> blocks(512, 0);
    for (size_t i = 0; i < 512; ++i) {
      blocks[i] = static_cast<uint32_t>((i / 64) % nb);
    }
    const auto k1_exp = ColumnValueExp("k1");
    const auto k2_exp = ColumnValueExp("k2");
    const auto count_exp =
        AggregateExpressionExp(AggregationType::kCount, nullptr);
    SelectStatement stmt;
    stmt.SetLimit(5);
    stmt.SetSelectList({{"k1", k1_exp}, {"k2", k2_exp}, {"c", count_exp}});
    stmt.SetGroupBy({k1_exp, k2_exp});
    std::vector<ColGroupKeySpec> ks(2);
    ks[0].kind = ColKeyKind::kColInt64;
    ks[0].full_col = 0;
    ks[0].original_expr_str = "k1";
    ks[1].kind = ColKeyKind::kColInt64;
    ks[1].full_col = 1;
    ks[1].original_expr_str = "k2";
    ColAggSpec count_spec;
    count_spec.expr = &count_exp->AsAggregateExpression();
    count_spec.kind = ColAggKind::kCountStar;
    OutputSlotBinding b0, b1, b2;
    b0.kind = OutputSlotBinding::Kind::kKey;
    b0.index = 0;
    b1.kind = OutputSlotBinding::Kind::kKey;
    b1.index = 1;
    b2.kind = OutputSlotBinding::Kind::kAgg;
    b2.index = 0;
    const std::vector<ColumnarOrderBinding> ob{ColumnarOrderBinding{
        .binding = b2, .order = SortKeyOrder(false, false, Collation::kNone)}};
    ASSIGN_OR_ASSERT_FAIL(KeyProjectionMap, km,
                          BuildKeyProjectionMap(*tlcs, blocks, ks));
    const PartitionedColumnarAggRequest req{
        .stmt = stmt,
        .tlcs = tlcs,
        .qualified_schema = nu_sc,
        .table_schema = nu_sc,
        .preds = {},
        .candidate_blocks = blocks,
        .key_specs = ks,
        .agg_specs = {count_spec},
        .positional_having = {},
        .emit_bindings = {b0, b1, b2},
        .order_bindings = ob,
        .fold_cache_key = "",
        .scan_begin = std::chrono::steady_clock::now()};
    auto res = TryRunQuotientBucketHeavyHittersTopK(req, km);
    ASSERT_TRUE(res.HasValue());
  }

  // 3. OOC Window Sink: RANGE kOffsetPreceding/Following with DOUBLE NaN,
  //    0 offset, INTERVAL 0 DAY, and invalid VARCHAR order key error.
  for (std::string_view sql : {
           "SELECT SUM(k) OVER (ORDER BY d RANGE BETWEEN 5.0 PRECEDING AND "
           "1.0 PRECEDING) FROM ows",
           "SELECT SUM(k) OVER (ORDER BY d RANGE BETWEEN 1.0 PRECEDING AND "
           "0.0 PRECEDING) FROM ows",
           "SELECT SUM(k) OVER (ORDER BY ds RANGE BETWEEN INTERVAL 1 DAY "
           "PRECEDING AND INTERVAL 0 DAY PRECEDING) FROM ows",
       }) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(ro, sql));
    (void)qr.Collect();
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
  }
  {
    auto bad = engine.Execute(
        ro,
        "SELECT SUM(k) OVER (ORDER BY s RANGE BETWEEN 2 PRECEDING AND "
        "1 PRECEDING) FROM ows");
    if (bad.HasValue()) {
      (void)bad.Value().Collect();
      EXPECT_FALSE(bad.Value().GetStatus().ok());
    }
  }

  // 4. OOC Recursive CTE type coercions & type mismatch error.
  for (std::string_view sql : {
           "WITH RECURSIVE r AS (SELECT 1.5 AS x UNION ALL "
           "SELECT CAST(x + 1 AS INT64) FROM r WHERE x < 3.0) SELECT * FROM r",
           "WITH RECURSIVE r AS (SELECT DATE '2024-01-01' AS d UNION ALL "
           "SELECT '2024-01-02' FROM r WHERE d = DATE '2024-01-01') "
           "SELECT * FROM r",
           "WITH RECURSIVE r AS (SELECT '0' AS s UNION ALL "
           "SELECT 1 FROM r WHERE s = '0') SELECT * FROM r",
           "WITH RECURSIVE r AS (SELECT CAST(NULL AS INT64) AS n, 0 AS st "
           "UNION ALL SELECT 5, st + 1 FROM r WHERE st < 1) SELECT * FROM r",
       }) {
    ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(ro, sql));
    EXPECT_FALSE(qr.Collect().empty()) << sql;
    ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << sql;
  }
  {
    auto bad_cte =
        engine.Execute(ro,
                       "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL "
                       "SELECT 'bad' FROM r WHERE n < 2) SELECT * FROM r");
    if (bad_cte.HasValue()) {
      (void)bad_cte.Value().Collect();
      EXPECT_FALSE(bad_cte.Value().GetStatus().ok());
    }
  }

  // 5. TLCS COUNT(DISTINCT DOUBLE) + CASE WHEN fused join + selective index
  //    & base_scan_cache_hits.
  for (std::string_view sql : {
           "SELECT grp, COUNT(DISTINCT dv) FROM ctd GROUP BY grp",
           "SELECT f.gk, "
           "SUM(CASE WHEN d.tag = 1 THEN f.iv ELSE 0 END), "
           "SUM(CASE WHEN d.tag = 1 THEN f.iv ELSE NULL END), "
           "SUM(CASE WHEN d.tag = 1 THEN f.iv * (1.0 - f.dv) ELSE 0.0 END), "
           "COUNT(CASE WHEN d.tag = 1 THEN 1 ELSE NULL END), "
           "COUNT(CASE WHEN d.tag = 1 THEN f.iv ELSE NULL END) "
           "FROM fg2_fact f LEFT JOIN fg2_dim d ON f.fk = d.pk "
           "GROUP BY f.gk",
           "SELECT id, a, s FROM sidx_t WHERE a = 5",
           "SELECT a, s FROM sidx_t WHERE a = 5",
           "SELECT a FROM sidx_t WHERE a >= 10 AND a IN (11, 12, 13) "
           "AND NOT (a = 12) AND (CASE WHEN a = 11 THEN 1 ELSE 0 END) = 1",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ExplainFormatWindowHaloFunctionAndSubqueryCoverage) {
  using relational_detail::ApplyWindows;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::CteMap;
  using relational_detail::Relation;
  using relational_detail::Scope;
  using relational_detail::TryEvaluate;
  using relational_detail::WindowedInput;
  using relational_detail::WriteEstimatedPhysicalPlan;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_expwin_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext w = db->BeginContext();
    for (std::string_view ddl : {
             "CREATE TABLE etbl (id INT64 PRIMARY KEY, grp INT64, a INT64, "
             "k0 INT64, k1 INT64, dv DOUBLE, s STRING)",
             "CREATE TABLE dim2 (k0 INT64, k1 INT64, grp INT64, v INT64)",
             "CREATE TABLE st_f (id INT64 PRIMARY KEY, fk INT64, iv INT64)",
             "CREATE TABLE st_d (pk INT64 PRIMARY KEY, lbl STRING)",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(w, ddl));
      (void)qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << ddl;
    }
    ASSIGN_OR_ASSERT_FAIL(Table, etbl, db->GetTable(w, "etbl"));
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          etbl.Insert(
                  w.txn_,
                  Row({Value(i), Value(i % 8), Value(i % 20), Value(i % 6),
                       Value(i % 5), Value(static_cast<double>(i % 13) + 0.5),
                       Value(i < 32 ? "s_" + std::to_string(i % 6)
                                    : "long_str_" + std::to_string(i))}))
              .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, dim2, db->GetTable(w, "dim2"));
    for (int64_t k0 = 0; k0 < 4; ++k0) {
      for (int64_t k1 = 0; k1 < 4; ++k1) {
        ASSERT_SUCCESS(
            dim2.Insert(w.txn_, Row({Value(k0), Value(k1), Value(k0 + k1),
                                     Value((k0 * 10) + k1)}))
                .GetStatus());
      }
    }
    ASSIGN_OR_ASSERT_FAIL(Table, st_d, db->GetTable(w, "st_d"));
    for (int64_t k = 0; k < 24; ++k) {
      std::string lbl =
          (k < 12) ? "s" + std::to_string(k) : "long_lbl_" + std::to_string(k);
      ASSERT_SUCCESS(st_d.Insert(w.txn_, Row({Value(k), Value(std::move(lbl))}))
                         .GetStatus());
    }
    ASSIGN_OR_ASSERT_FAIL(Table, st_f, db->GetTable(w, "st_f"));
    for (int64_t i = 0; i < 8200; ++i) {
      ASSERT_SUCCESS(
          st_f.Insert(w.txn_, Row({Value(i), Value(i % 24), Value(i % 50)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "st_f", false, false));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  CteMap empty_ctes;

  // 1. WriteEstimatedPhysicalPlan formatting branches.
  for (std::string_view sql : {
           "SELECT id, x FROM (SELECT id, a * 2 AS x FROM etbl) sub WHERE x >= "
           "10",
           "SELECT id, a FROM etbl WHERE a * 2 >= 10",
           "SELECT id FROM etbl t WHERE t.id = 5",
           "SELECT RANK() OVER (PARTITION BY grp ORDER BY a), "
           "DENSE_RANK() OVER (PARTITION BY grp ORDER BY a) FROM etbl",
           "SELECT ROW_NUMBER() OVER (PARTITION BY grp ORDER BY a) AS rn "
           "FROM etbl QUALIFY rn <= 3 AND 4 > ROW_NUMBER() OVER "
           "(PARTITION BY grp ORDER BY a)",
           "SELECT grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY a) "
           "FROM etbl ORDER BY a",
       }) {
    auto stmt = ParseSelectStmt(sql);
    std::ostringstream oss;
    WriteEstimatedPhysicalPlan(ro, *stmt, oss, 0);
    EXPECT_FALSE(oss.str().empty()) << sql;
  }

  // 2. ApplyWindows with allow_window_halo = true (`INT64`, `DOUBLE`, `STRING`)
  //    and unpartitioned multi-row constant/scalar frame (`FIRST_VALUE OVER
  //    ()`).
  {
    const Schema wsc(
        "wt",
        {Column("ki", ValueType::kInt64), Column("kd", ValueType::kDouble),
         Column("ks", ValueType::kVarChar), Column("v", ValueType::kInt64)});
    auto make_row_rel = [&]() {
      Relation r(ro.execution_runtime());
      r.schema = wsc;
      for (int64_t i = 0; i < 48; ++i) {
        r.AddRow(
            Row({Value((i * 7) % 19),
                 Value(static_cast<double>((i * 5) % 17) + 0.25),
                 Value("str_" + std::to_string((i * 3) % 11)), Value(i * 2)}));
      }
      return r;
    };
    for (std::string_view sql : {
             "SELECT ki, ROW_NUMBER() OVER (ORDER BY ki), "
             "SUM(v) OVER (ORDER BY ki) FROM wt ORDER BY ki LIMIT 5 OFFSET 3",
             "SELECT kd, ROW_NUMBER() OVER (ORDER BY kd), "
             "RANK() OVER (ORDER BY kd) FROM wt ORDER BY kd LIMIT 6 OFFSET 2",
             "SELECT ks, ROW_NUMBER() OVER (ORDER BY ks), "
             "DENSE_RANK() OVER (ORDER BY ks) FROM wt ORDER BY ks LIMIT 4 "
             "OFFSET 1",
         }) {
      auto stmt = ParseSelectStmt(sql);
      ASSIGN_OR_ASSERT_FAIL(
          WindowedInput, wi,
          ApplyWindows(ro, *stmt, make_row_rel(), nullptr, empty_ctes, true));
      EXPECT_LE(wi.input.TotalRows(), 48U);
    }

    EXPECT_FALSE(
        RunRelationalSql(
            ro, "SELECT id, FIRST_VALUE(a) OVER (), MAX(a) OVER () FROM etbl")
            .empty());
  }

  // 3. Function eval: WEEK(MONDAY..SATURDAY), UTF-8 4-byte emoji, nanoseconds,
  //    ParseDoubleStrict, INT64_MIN datetime edge, and get_field struct
  //    fallback.
  for (std::string_view sql : {
           "SELECT LAST_DAY(DATE '2024-05-01', WEEK(MONDAY)), "
           "LAST_DAY(DATE '2024-05-01', WEEK(TUESDAY)), "
           "LAST_DAY(DATE '2024-05-01', WEEK(WEDNESDAY)), "
           "LAST_DAY(DATE '2024-05-01', WEEK(THURSDAY)), "
           "LAST_DAY(DATE '2024-05-01', WEEK(FRIDAY)), "
           "LAST_DAY(DATE '2024-05-01', WEEK(SATURDAY))",
           "SELECT CHAR_LENGTH('\xF0\x9F\x9A\x80"
           "abc'), "
           "SUBSTR('\xF0\x9F\x9A\x80"
           "abc', 1, 2), "
           "TIME '12:34:56.123456', "
           "CAST('12:34:56.000123' AS TIME), "
           "DATETIME_ADD(DATETIME '2024-05-01 00:00:00', INTERVAL 0 DAY), "
           "TIMESTAMP_ADD(TIMESTAMP '2024-05-01 00:00:00+00', INTERVAL 0 "
           "SECOND), "
           "SAFE.DATETIME_ADD(DATETIME '2024-05-01 00:00:00', "
           "INTERVAL -9223372036854775808 NANOSECOND), "
           "SAFE_CAST('bad_dbl' AS FLOAT64), SAFE_CAST('1.25' AS FLOAT64)",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }
  {
    const Row empty_row;
    const Schema empty_schema;
    Scope empty_scope{.row = &empty_row, .schema = &empty_schema};
    for (std::string_view payload :
         {"{'a, b', 42}", R"({"nested": [1, 2], "k": 'x'})"}) {
      for (std::string_view fld : {"value", "count", "sum"}) {
        Expression gf = FunctionCallExp(
            "get_field", {ConstantValueExp(Value(std::string(payload))),
                          ConstantValueExp(Value(std::string(fld)))});
        (void)TryEvaluate(gf, empty_scope, nullptr, ro, empty_ctes);
      }
    }
  }

  // 4. Subquery runtime: HAVING MAX/MIN modifier, correlated cmp ops, 2-key
  // EXISTS.
  // 5. Analytics factorized join: PackShortString7 -> str_map + multi-chunk
  // star.
  for (std::string_view sql : {
           "SELECT grp, ANY_VALUE(a HAVING MAX id), ANY_VALUE(a HAVING MIN id) "
           "FROM etbl GROUP BY grp",
           "SELECT e.id FROM etbl e WHERE "
           "e.a = (SELECT MAX(d.v) FROM dim2 d WHERE d.k0 = e.k0) OR "
           "e.a <> (SELECT MIN(d.v) FROM dim2 d WHERE d.k0 = e.k0) OR "
           "e.a < (SELECT MAX(d.v) FROM dim2 d WHERE d.k0 = e.k0) OR "
           "e.a <= (SELECT MAX(d.v) FROM dim2 d WHERE d.k0 = e.k0) OR "
           "e.a > (SELECT MIN(d.v) FROM dim2 d WHERE d.k0 = e.k0) OR "
           "e.a >= (SELECT MIN(d.v) FROM dim2 d WHERE d.k0 = e.k0)",
           "SELECT e.id FROM etbl e WHERE EXISTS ("
           "SELECT 1 FROM dim2 d WHERE d.k0 = e.k0 AND d.k1 = e.k1)",
           "SELECT d.lbl, COUNT(*), SUM(f.iv) "
           "FROM st_f f JOIN st_d d ON f.fk = d.pk GROUP BY d.lbl",
           "SELECT COUNT(*) FROM st_f f JOIN st_d d ON f.fk = d.pk",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     ColumnarDictForJoinSliceAndLimitWithTiesCoverage) {
  using relational_detail::ApplyOrderBy;
  using relational_detail::ApplyWindows;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarTable;
  using relational_detail::CompiledColumnarProjection;
  using relational_detail::CteMap;
  using relational_detail::Join;
  using relational_detail::MaterializeColumnarTableToRows;
  using relational_detail::Relation;
  using relational_detail::SliceColumnarTable;
  using relational_detail::TryProjectColumnarTable;
  using relational_detail::WindowedInput;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_colfor_" + RandomString()));
  TransactionContext ro = db->BeginReadOnlyContext();
  CteMap empty_ctes;

  // 1. Dictionary INT64 / DOUBLE (with & without nulls) + FrameOfReference
  //    (widths 0, 1, 2, 4, 8) materialization, slice bytecode projection, and
  //    columnar hash join.
  {
    auto i_dict = std::make_shared<LSTableColumnDictionary>();
    i_dict->active = true;
    i_dict->value_type = ValueType::kInt64;
    i_dict->int_entries = {10, 20, 30, 40};

    auto d_dict = std::make_shared<LSTableColumnDictionary>();
    d_dict->active = true;
    d_dict->value_type = ValueType::kDouble;
    d_dict->double_entries = {1.5, 2.5, 3.5, 4.5};

    auto dict_codes = std::make_shared<std::vector<uint8_t>>(64, 0);
    auto dict_nulls = std::make_shared<std::vector<uint8_t>>(64, 0);
    auto for1 = std::make_shared<std::vector<uint8_t>>(64, 0);
    auto for2 = std::make_shared<std::vector<uint16_t>>(64, 0);
    auto for4 = std::make_shared<std::vector<uint32_t>>(64, 0);
    auto for8 = std::make_shared<std::vector<int64_t>>(64, 0);
    for (size_t i = 0; i < 64; ++i) {
      (*dict_codes)[i] = (i % 7 == 0) ? LSTableColumnDictionary::kNullCode
                                      : static_cast<uint8_t>(i % 4);
      (*dict_nulls)[i] = (i % 7 == 0) ? 1 : 0;
      (*for1)[i] = static_cast<uint8_t>(i);
      (*for2)[i] = static_cast<uint16_t>(i * 3);
      (*for4)[i] = static_cast<uint32_t>(i * 5);
      (*for8)[i] = static_cast<int64_t>(i * 7);
    }

    auto tab = std::make_shared<ColumnarTable>();
    for (int pass = 0; pass < 2; ++pass) {
      ColumnarChunk ch;
      ch.rows = 64;
      ch.columns.resize(8);
      ch.columns[0].Init(ValueType::kInt64, false, false, 0);
      ch.columns[0].ints.resize(64);
      for (size_t i = 0; i < 64; ++i) {
        ch.columns[0].ints[i] = static_cast<int64_t>(i % 16);
      }
      ch.columns[1].SetBorrowedNarrowDict(
          i_dict.get(), dict_codes, ValueType::kInt64, false, false, pass == 1,
          dict_codes->data(), pass == 1 ? dict_nulls->data() : nullptr, 64);
      ch.columns[2].SetBorrowedNarrowDict(
          d_dict.get(), dict_codes, ValueType::kDouble, false, false, pass == 1,
          dict_codes->data(), pass == 1 ? dict_nulls->data() : nullptr, 64);
      ch.columns[3].SetBorrowedFrameOfReference(for1, ValueType::kInt64, false,
                                                0, 77, for1->data(), false,
                                                nullptr, 64);
      ch.columns[4].SetBorrowedFrameOfReference(for1, ValueType::kInt64, false,
                                                1, 100, for1->data(), false,
                                                nullptr, 64);
      ch.columns[5].SetBorrowedFrameOfReference(
          for2, ValueType::kInt64, false, 2, 200,
          reinterpret_cast<const uint8_t*>(for2->data()), false, nullptr, 64);
      ch.columns[6].SetBorrowedFrameOfReference(
          for4, ValueType::kInt64, false, 4, 300,
          reinterpret_cast<const uint8_t*>(for4->data()), false, nullptr, 64);
      ch.columns[7].SetBorrowedFrameOfReference(
          for8, ValueType::kInt64, false, 8, 400,
          reinterpret_cast<const uint8_t*>(for8->data()), false, nullptr, 64);
      tab->AppendChunk(std::move(ch));
    }

    const Schema sc(
        "ct",
        {Column("k", ValueType::kInt64), Column("di", ValueType::kInt64),
         Column("dd", ValueType::kDouble), Column("f0", ValueType::kInt64),
         Column("f1", ValueType::kInt64), Column("f2", ValueType::kInt64),
         Column("f4", ValueType::kInt64), Column("f8", ValueType::kInt64)});

    // MaterializeColumnarTableToRows (hits dict kInt64/kDouble & FoR 0..8).
    std::vector<Row> mat_rows;
    bool uniform_ok = false;
    ASSERT_SUCCESS(
        MaterializeColumnarTableToRows(*tab, sc, &mat_rows, &uniform_ok));
    EXPECT_EQ(mat_rows.size(), 128U);

    // SliceColumnarTable + CompiledColumnarProjection bytecode (!full_chunk).
    auto sliced = SliceColumnarTable(*tab, 5, 90);
    const Schema out_sc(
        "out", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64),
                Column("z", ValueType::kDouble)});
    auto plan = CompiledColumnarProjection::Compile(
        {BinaryExpressionExp(ColumnValueExp("f1"), BinaryOperation::kAdd,
                             ColumnValueExp("f2")),
         BinaryExpressionExp(ColumnValueExp("di"), BinaryOperation::kAdd,
                             ConstantValueExp(Value(int64_t{1}))),
         BinaryExpressionExp(ColumnValueExp("dd"), BinaryOperation::kMultiply,
                             ConstantValueExp(Value(2.0)))},
        sc, out_sc);
    auto proj_tab_or = TryProjectColumnarTable(plan, *sliced);
    ASSERT_SUCCESS(proj_tab_or.GetStatus());
    const auto& proj_tab = proj_tab_or.Value();
    EXPECT_TRUE(proj_tab.has_value());

    // Columnar hash join carrying FoR & Dict payload columns.
    const Schema dsc("cd", {Column("dk", ValueType::kInt64),
                            Column("dv", ValueType::kInt64)});
    auto dtab = std::make_shared<ColumnarTable>();
    {
      ColumnarChunk dch;
      dch.rows = 16;
      dch.columns.resize(2);
      dch.columns[0].Init(ValueType::kInt64, false, false, 0);
      dch.columns[0].ints.resize(16);
      for (size_t i = 0; i < 16; ++i) {
        dch.columns[0].ints[i] = static_cast<int64_t>(i);
      }
      dch.columns[1].SetBorrowedFrameOfReference(
          for2, ValueType::kInt64, false, 2, 10,
          reinterpret_cast<const uint8_t*>(for2->data()), false, nullptr, 16);
      dtab->AppendChunk(std::move(dch));
    }

    Relation lrel(ro.execution_runtime());
    lrel.schema = sc;
    lrel.SetColumnarTable(tab, true);
    Relation rrel(ro.execution_runtime());
    rrel.schema = dsc;
    rrel.SetColumnarTable(dtab, true);
    Expression cond = BinaryExpressionExp(
        ColumnValueExp(ColumnName("ct", "k")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("cd", "dk")));
    SelectSource src("cd", "cd", nullptr, JoinType::kInner, cond);
    ASSIGN_OR_ASSERT_FAIL(
        Relation, joined,
        Join(ro, std::move(lrel), std::move(rrel), src, nullptr, empty_ctes));
    EXPECT_EQ(joined.TotalRows(), 128U);
  }

  // 2. ApplyOrderBy LIMIT 1 WITH TIES (ASC & DESC with ties & NULLs).
  {
    const Schema ssc(
        "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    for (std::string_view sql : {
             "SELECT a, b FROM s ORDER BY a LIMIT 1 WITH TIES",
             "SELECT a, b FROM s ORDER BY a DESC LIMIT 1 WITH TIES",
         }) {
      Relation row_rel(ro.execution_runtime());
      row_rel.schema = ssc;
      for (int64_t i = 0; i < 32; ++i) {
        Value av = (i % 9 == 0) ? Value() : Value(i % 4);
        row_rel.AddRow(Row({std::move(av), Value(i)}));
      }
      auto stmt = ParseSelectStmt(sql);
      ASSERT_SUCCESS(
          ApplyOrderBy(ro, *stmt, &row_rel, nullptr, empty_ctes, true));
      EXPECT_GE(row_rel.TotalRows(), 1U);
    }
  }

  // 3. ApplyWindows allow_window_halo=true where outer ORDER BY uses window.
  {
    const Schema wsc("wt", {Column("ki", ValueType::kInt64),
                            Column("v", ValueType::kInt64)});
    Relation row_rel(ro.execution_runtime());
    row_rel.schema = wsc;
    for (int64_t i = 0; i < 48; ++i) {
      row_rel.AddRow(Row({Value((i * 7) % 19), Value(i * 3)}));
    }
    auto stmt = ParseSelectStmt(
        "SELECT ki, SUM(v) OVER (ORDER BY ki) AS s "
        "FROM wt ORDER BY ROW_NUMBER() OVER (ORDER BY ki) LIMIT 5 OFFSET 3");
    ASSIGN_OR_ASSERT_FAIL(
        WindowedInput, wi,
        ApplyWindows(ro, *stmt, std::move(row_rel), nullptr, empty_ctes, true));
    EXPECT_LE(wi.input.TotalRows(), 48U);
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DerivedZoneBlockSatisfiesExtremaAndFusionDebugCoverage) {
  using relational_detail::BlockSatisfiesAllColumnarPredicates;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarPredicateSet;
  using relational_detail::ColumnarTable;
  using relational_detail::DerivedZoneCompare;
  using relational_detail::Relation;
  using relational_detail::TryColumnarHashJoin;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_dzext_" + RandomString()));
  {
    TransactionContext w = db->BeginContext();
    const Schema sc(
        "ext_tbl",
        {Column("id", ValueType::kInt64), Column("iv", ValueType::kInt64),
         Column("dv1", ValueType::kDouble), Column("dv2", ValueType::kDouble),
         Column("dt", ValueType::kDate)});
    const Schema null_sc("ext_null", {Column("id", ValueType::kInt64),
                                      Column("dt", ValueType::kDate)});
    const Schema fsc(
        "fj_f",
        {Column("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey)),
         Column("fk", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema dsc("fj_d", {Column("pk", ValueType::kInt64,
                                     Constraint(Constraint::kPrimaryKey)),
                              Column("tag", ValueType::kInt64)});
    ASSERT_SUCCESS(db->CreateTable(w, sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, null_sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, fsc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, dsc).GetStatus());

    ASSIGN_OR_ASSERT_FAIL(Table, et, db->GetTable(w, "ext_tbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, en, db->GetTable(w, "ext_null"));
    ASSIGN_OR_ASSERT_FAIL(Table, ff, db->GetTable(w, "fj_f"));
    ASSIGN_OR_ASSERT_FAIL(Table, fd, db->GetTable(w, "fj_d"));

    for (int64_t i = 0; i < 256; ++i) {
      Value iv_v = (i == 0) ? Value() : Value((i * 3) % 45);
      ASSERT_SUCCESS(
          et.Insert(w.txn_, Row({Value(i), std::move(iv_v),
                                 Value(static_cast<double>(i % 40)),
                                 Value(static_cast<double>((i + 5) % 40)),
                                 Value::DateFromDays(19800 + (i % 20))}))
              .GetStatus());
      ASSERT_SUCCESS(en.Insert(w.txn_, Row({Value(), Value()})).GetStatus());
    }
    for (int64_t k = 0; k < 32; ++k) {
      ASSERT_SUCCESS(
          fd.Insert(w.txn_, Row({Value(k), Value(k % 7)})).GetStatus());
    }
    for (int64_t i = 0; i < 4096; ++i) {
      ASSERT_SUCCESS(
          ff.Insert(w.txn_, Row({Value(i), Value(i % 32), Value(i % 50)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    TransactionContext c = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "ext_tbl", false, true));
    ASSERT_SUCCESS(db->CompactTableToTlcs(c, "ext_null", false, true));
    ASSERT_SUCCESS(c.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();

  // 1. BlockSatisfiesAllColumnarPredicates across all DerivedZoneCompare
  // kernels
  //    (INT64 & DOUBLE, all 6 comparison operators, and guard paths).
  {
    TlcsFile::DecodedColumnChunk ca;
    ca.type = ValueType::kInt64;
    ca.has_min_max = true;
    ca.has_double_min_max = true;
    ca.min_int = 10;
    ca.max_int = 20;
    ca.min_double = 10.0;
    ca.max_double = 20.0;

    TlcsFile::DecodedColumnChunk cb;
    cb.type = ValueType::kInt64;
    cb.has_min_max = true;
    cb.has_double_min_max = true;
    cb.min_int = 2;
    cb.max_int = 5;
    cb.min_double = 2.0;
    cb.max_double = 5.0;

    const std::vector<const TlcsFile::DecodedColumnChunk*> col_ptrs{&ca, &cb};
    const std::array<DerivedZoneCompare::Kernel, 9> kernels{
        DerivedZoneCompare::Kernel::kAdd,
        DerivedZoneCompare::Kernel::kSub,
        DerivedZoneCompare::Kernel::kMul,
        DerivedZoneCompare::Kernel::kAbsDiff,
        DerivedZoneCompare::Kernel::kFloorDiv,
        DerivedZoneCompare::Kernel::kBitXor,
        DerivedZoneCompare::Kernel::kMin,
        DerivedZoneCompare::Kernel::kMax,
        DerivedZoneCompare::Kernel::kSaturatingSub};
    const std::array<BinaryOperation, 6> ops{
        BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
        BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};

    for (bool is_dbl : {false, true}) {
      for (DerivedZoneCompare::Kernel kern : kernels) {
        for (BinaryOperation op : ops) {
          DerivedZoneCompare dz;
          dz.col_a = 0;
          dz.col_b = 1;
          dz.kernel = kern;
          dz.op = op;
          dz.is_double = is_dbl;
          dz.int_constant = 1;
          dz.double_constant = 1.0;
          ColumnarPredicateSet preds;
          preds.derived_compares.push_back(dz);
          (void)BlockSatisfiesAllColumnarPredicates(preds, col_ptrs);
        }
      }
    }

    // Constant min==max hit (`lo == c && hi == c`).
    ca.min_int = ca.max_int = 10;
    cb.min_int = cb.max_int = 2;
    ca.min_double = ca.max_double = 10.0;
    cb.min_double = cb.max_double = 2.0;
    for (bool is_dbl : {false, true}) {
      DerivedZoneCompare dz;
      dz.col_a = 0;
      dz.col_b = 1;
      dz.kernel = DerivedZoneCompare::Kernel::kAdd;
      dz.op = BinaryOperation::kEquals;
      dz.is_double = is_dbl;
      dz.int_constant = 12;
      dz.double_constant = 12.0;
      ColumnarPredicateSet preds;
      preds.derived_compares.push_back(dz);
      EXPECT_TRUE(BlockSatisfiesAllColumnarPredicates(preds, col_ptrs));
    }

    // Guard bailouts: has_nan, !has_min_max, has_null.
    DerivedZoneCompare dz;
    dz.col_a = 0;
    dz.col_b = 1;
    dz.is_double = true;
    ColumnarPredicateSet preds;
    preds.derived_compares.push_back(dz);
    ca.has_nan = true;
    EXPECT_FALSE(BlockSatisfiesAllColumnarPredicates(preds, col_ptrs));
    ca.has_nan = false;
    ca.has_null = true;
    EXPECT_FALSE(BlockSatisfiesAllColumnarPredicates(preds, col_ptrs));
    ca.has_null = false;
    preds.derived_compares[0].is_double = false;
    ca.has_min_max = false;
    EXPECT_FALSE(BlockSatisfiesAllColumnarPredicates(preds, col_ptrs));
  }

  // 2. TLCS Extrema binding + typed DOUBLE/INT col-vs-col comparisons.
  for (std::string_view sql : {
           "SELECT COUNT(*), COUNT(id), MIN(id), MAX(id), MIN(dt), MAX(dt) "
           "FROM ext_tbl",
           "SELECT COUNT(*), COUNT(id), MIN(id), MAX(dt) FROM ext_null",
           "SELECT COUNT(*) FROM ext_tbl WHERE dv1 = dv2 OR dv1 <> dv2 OR "
           "dv1 < dv2 OR dv1 <= dv2 OR dv1 > dv2 OR dv1 >= dv2 OR id = iv OR "
           "id <> iv OR id < iv OR id <= iv OR id > iv OR id >= iv",
       }) {
    EXPECT_FALSE(RunRelationalSql(ro, sql).empty()) << sql;
  }

  // 3. Fused join debug logging (`TINYLAMB_FUSION_DEBUG` ->
  // track_group_phases).
  {
    const ScopedEnvVar fusion_dbg("TINYLAMB_FUSION_DEBUG", "1");
    testing::internal::CaptureStderr();
    EXPECT_FALSE(RunRelationalSql(
                     ro,
                     "SELECT d.tag, SUM(f.v), COUNT(*) "
                     "FROM fj_f f JOIN fj_d d ON f.fk = d.pk GROUP BY d.tag")
                     .empty());
    (void)testing::internal::GetCapturedStderr();
  }

  // 4. Direct TryColumnarHashJoin (`2048` rows) carrying kFrameOfReference
  //    payloads (`width = 0, 1, 2, 4, 8`) to exercise `SrcIntLeafCache`.
  {
    auto for1 = std::make_shared<std::vector<uint8_t>>(1024, 0);
    auto for2 = std::make_shared<std::vector<uint16_t>>(1024, 0);
    auto for4 = std::make_shared<std::vector<uint32_t>>(1024, 0);
    auto for8 = std::make_shared<std::vector<int64_t>>(1024, 0);
    for (size_t i = 0; i < 1024; ++i) {
      (*for1)[i] = static_cast<uint8_t>(i & 0x7F);
      (*for2)[i] = static_cast<uint16_t>(i * 3);
      (*for4)[i] = static_cast<uint32_t>(i * 5);
      (*for8)[i] = static_cast<int64_t>(i * 7);
    }
    auto ltab = std::make_shared<ColumnarTable>();
    for (int p = 0; p < 2; ++p) {
      ColumnarChunk ch;
      ch.rows = 1024;
      ch.columns.resize(6);
      ch.columns[0].Init(ValueType::kInt64, false, false, 0);
      ch.columns[0].ints.resize(1024);
      for (size_t i = 0; i < 1024; ++i) {
        ch.columns[0].ints[i] = static_cast<int64_t>(i % 16);
      }
      ch.columns[1].SetBorrowedFrameOfReference(for1, ValueType::kInt64, false,
                                                0, 77, for1->data(), false,
                                                nullptr, 1024);
      ch.columns[2].SetBorrowedFrameOfReference(for1, ValueType::kInt64, false,
                                                1, 100, for1->data(), false,
                                                nullptr, 1024);
      ch.columns[3].SetBorrowedFrameOfReference(
          for2, ValueType::kInt64, false, 2, 200,
          reinterpret_cast<const uint8_t*>(for2->data()), false, nullptr, 1024);
      ch.columns[4].SetBorrowedFrameOfReference(
          for4, ValueType::kInt64, false, 4, 300,
          reinterpret_cast<const uint8_t*>(for4->data()), false, nullptr, 1024);
      ch.columns[5].SetBorrowedFrameOfReference(
          for8, ValueType::kInt64, false, 8, 400,
          reinterpret_cast<const uint8_t*>(for8->data()), false, nullptr, 1024);
      ltab->AppendChunk(std::move(ch));
    }
    auto rtab = std::make_shared<ColumnarTable>();
    {
      ColumnarChunk ch;
      ch.rows = 16;
      ch.columns.resize(2);
      ch.columns[0].Init(ValueType::kInt64, false, false, 0);
      ch.columns[0].ints.resize(16);
      for (size_t i = 0; i < 16; ++i) {
        ch.columns[0].ints[i] = static_cast<int64_t>(i);
      }
      ch.columns[1].SetBorrowedFrameOfReference(
          for2, ValueType::kInt64, false, 2, 10,
          reinterpret_cast<const uint8_t*>(for2->data()), false, nullptr, 16);
      rtab->AppendChunk(std::move(ch));
    }
    const Schema lsc(
        "l",
        {Column("k", ValueType::kInt64), Column("f0", ValueType::kInt64),
         Column("f1", ValueType::kInt64), Column("f2", ValueType::kInt64),
         Column("f4", ValueType::kInt64), Column("f8", ValueType::kInt64)});
    const Schema rsc("r", {Column("dk", ValueType::kInt64),
                           Column("dv", ValueType::kInt64)});
    Relation lrel(ro.execution_runtime());
    lrel.schema = lsc;
    lrel.SetColumnarTable(ltab, true);
    Relation rrel(ro.execution_runtime());
    rrel.schema = rsc;
    rrel.SetColumnarTable(rtab, true);
    Relation seed(ro.execution_runtime());
    seed.schema = lsc + rsc;
    auto joined_or = TryColumnarHashJoin(ro, lrel, rrel, false, false, false,
                                         false, false, {0}, {0}, {0}, {0}, {},
                                         std::nullopt, nullptr, seed);
    ASSERT_SUCCESS(joined_or.GetStatus());
    const auto& joined_or_opt = joined_or.Value();
    if (!joined_or_opt.has_value()) {
      FAIL();
    }

    // Build side = ltab (`kFoR0,1,2,4,8`) so SrcIntLeafCache decodes right.
    Relation seed_rev(ro.execution_runtime());
    seed_rev.schema = rsc + lsc;
    auto joined_rev = TryColumnarHashJoin(ro, rrel, lrel, false, false, false,
                                          false, false, {0}, {0}, {0}, {0}, {},
                                          std::nullopt, nullptr, seed_rev);
    ASSERT_SUCCESS(joined_rev.GetStatus());
    EXPECT_TRUE(joined_rev.Value().has_value());

    // Chain another TryColumnarHashJoin using kGathered FoR0/1/2/4/8 keys.
    for (slot_t key_col :
         {slot_t{1}, slot_t{2}, slot_t{3}, slot_t{4}, slot_t{5}}) {
      Relation l_gath(ro.execution_runtime());
      l_gath.schema = lsc + rsc;
      l_gath.SetColumnarTable(joined_or_opt->columnar, true);
      Relation r_small(ro.execution_runtime());
      r_small.schema = rsc;
      r_small.SetColumnarTable(rtab, true);
      Relation seed_g(ro.execution_runtime());
      seed_g.schema = l_gath.schema + rsc;
      (void)TryColumnarHashJoin(ro, l_gath, r_small, false, false, false, false,
                                false, {key_col}, {0}, {0}, {0}, {},
                                std::nullopt, nullptr, seed_g);
    }

    // Single-row right side cross-join (`columnar_join.cpp:622-640`).
    {
      auto r1_tab = std::make_shared<ColumnarTable>();
      ColumnarChunk r1c;
      r1c.rows = 1;
      r1c.columns.resize(2);
      r1c.columns[0].Init(ValueType::kInt64, false, false, 0);
      r1c.columns[1].Init(ValueType::kInt64, false, false, 0);
      r1c.columns[0].ints = {7};
      r1c.columns[1].ints = {42};
      r1_tab->AppendChunk(std::move(r1c));
      Relation r1(ro.execution_runtime());
      r1.schema = rsc;
      r1.SetColumnarTable(r1_tab, true);
      Relation seed_c(ro.execution_runtime());
      seed_c.schema = lsc + rsc;
      (void)relational_detail::TryColumnarCrossOrNullJoin(
          ro, lrel, r1, false, false, seed_c.schema, {}, nullptr, seed_c);
    }
  }

  // 5. Direct TryFoldTlcsBoundaryAggregate: extrema, null extrema, frequency
  //    (equals/not-equals partial, full domain dt, and GetOrComputeIntFreqs).
  {
    using relational_detail::ColAggKind;
    using relational_detail::ColAggSpec;
    using relational_detail::ColGroupKeySpec;
    using relational_detail::ColKeyKind;
    using relational_detail::ColumnarOrderBinding;
    using relational_detail::OutputSlotBinding;
    using relational_detail::TryFoldTlcsBoundaryAggregate;
    using relational_detail::TypedFilterCompare;

    ASSIGN_OR_ASSERT_FAIL(Table, et_tbl, db->GetTable(ro, "ext_tbl"));
    ASSIGN_OR_ASSERT_FAIL(Table, en_tbl, db->GetTable(ro, "ext_null"));
    const auto tlcs_et = et_tbl.GetBackingTlcsStore();
    const auto tlcs_en = en_tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs_et, nullptr);
    ASSERT_NE(tlcs_en, nullptr);
    const Schema& et_sc = et_tbl.GetSchema();
    const Schema& en_sc = en_tbl.GetSchema();

    const auto mk_slot = [](OutputSlotBinding::Kind kind, size_t idx) {
      OutputSlotBinding b;
      b.kind = kind;
      b.index = idx;
      return b;
    };

    const auto c_exp = AggregateExpressionExp(AggregationType::kCount, nullptr);
    const auto ci_exp =
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("id"));
    const auto min_i_exp =
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("id"));
    const auto max_i_exp =
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("id"));
    const auto min_d_exp =
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("dt"));
    const auto max_d_exp =
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("dt"));

    auto make_agg = [](const Expression& e, ColAggKind k, slot_t fc) {
      ColAggSpec s;
      s.expr = &e->AsAggregateExpression();
      s.kind = k;
      s.full_col = fc;
      return s;
    };

    SelectStatement plain_stmt;
    plain_stmt.SetLimit(5);
    const std::vector<ColAggSpec> extrema_aggs{
        make_agg(c_exp, ColAggKind::kCountStar, 0),
        make_agg(ci_exp, ColAggKind::kCountCol, 0),
        make_agg(min_i_exp, ColAggKind::kMinInt64, 0),
        make_agg(max_i_exp, ColAggKind::kMaxInt64, 0),
        make_agg(min_d_exp, ColAggKind::kMinDate, 4),
        make_agg(max_d_exp, ColAggKind::kMaxDate, 4)};
    (void)TryFoldTlcsBoundaryAggregate(
        *tlcs_et, plain_stmt, et_sc, et_sc, {}, {}, extrema_aggs,
        {mk_slot(OutputSlotBinding::Kind::kAgg, 0),
         mk_slot(OutputSlotBinding::Kind::kAgg, 1),
         mk_slot(OutputSlotBinding::Kind::kAgg, 2),
         mk_slot(OutputSlotBinding::Kind::kAgg, 3),
         mk_slot(OutputSlotBinding::Kind::kAgg, 4),
         mk_slot(OutputSlotBinding::Kind::kAgg, 5)},
        {}, {}, ro.execution_runtime());

    (void)TryFoldTlcsBoundaryAggregate(
        *tlcs_en, plain_stmt, en_sc, en_sc, {}, {},
        {make_agg(c_exp, ColAggKind::kCountStar, 0),
         make_agg(ci_exp, ColAggKind::kCountCol, 0),
         make_agg(min_i_exp, ColAggKind::kMinInt64, 0),
         make_agg(max_d_exp, ColAggKind::kMaxDate, 1)},
        {mk_slot(OutputSlotBinding::Kind::kAgg, 0),
         mk_slot(OutputSlotBinding::Kind::kAgg, 1),
         mk_slot(OutputSlotBinding::Kind::kAgg, 2),
         mk_slot(OutputSlotBinding::Kind::kAgg, 3)},
        {}, {}, ro.execution_runtime());

    // Partial equality & inequality (`id = 0` and `id <> 0`).
    for (BinaryOperation op :
         {BinaryOperation::kEquals, BinaryOperation::kNotEquals}) {
      ColumnarPredicateSet fp;
      TypedFilterCompare tc;
      tc.left = 0;
      tc.op = op;
      tc.constant_payload = true;
      tc.int_constant = 0;
      fp.compares.push_back(tc);
      (void)TryFoldTlcsBoundaryAggregate(
          *tlcs_et, plain_stmt, et_sc, et_sc, fp, {},
          {make_agg(c_exp, ColAggKind::kCountStar, 0)},
          {mk_slot(OutputSlotBinding::Kind::kAgg, 0)}, {}, {},
          ro.execution_runtime());
    }

    // Grouped count on `dt` (small domain), `id` (256), and nullable `iv`
    // (GetOrComputeIntFrequencies + s.NullCount() != 0).
    for (slot_t gcol : {slot_t{4}, slot_t{0}, slot_t{1}}) {
      ColGroupKeySpec ks;
      ks.kind = ColKeyKind::kColInt64;
      ks.full_col = gcol;
      std::vector<ColumnarOrderBinding> ob{ColumnarOrderBinding{
          .binding = mk_slot(OutputSlotBinding::Kind::kAgg, 0),
          .order = SortKeyOrder(false, false, Collation::kNone)}};
      (void)TryFoldTlcsBoundaryAggregate(
          *tlcs_et, plain_stmt, et_sc, et_sc, {}, {ks},
          {make_agg(c_exp, ColAggKind::kCountStar, 0)},
          {mk_slot(OutputSlotBinding::Kind::kKey, 0),
           mk_slot(OutputSlotBinding::Kind::kAgg, 0)},
          ob, {}, ro.execution_runtime());
    }
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     DisjunctiveBranchesAndConstantKeyColumnarJoinCoverage) {
  using relational_detail::ChunkGatherIndex;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::DisjunctiveBranchBuckets;
  using relational_detail::ExtractDisjunctiveJoinBranches;
  using relational_detail::Relation;
  using relational_detail::TryColumnarHashJoin;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("disj_const_join_" + RandomString()));
  SqlEngine engine(*db);
  {
    TransactionContext w = db->BeginContext();
    for (std::string_view ddl : {
             "CREATE TABLE dl (lk0 INT64, lk1 INT64, ls0 STRING, ld0 DATE, "
             "lv INT64)",
             "CREATE TABLE dr (rk0 INT64, rk1 INT64, rs0 STRING, rd0 DATE, "
             "rv INT64)",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qr, engine.Execute(w, ddl));
      (void)qr.Collect();
      ASSERT_EQ(qr.GetStatus(), Status::kSuccess) << ddl;
    }
    ASSIGN_OR_ASSERT_FAIL(Table, lt, db->GetTable(w, "dl"));
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->GetTable(w, "dr"));
    const int32_t d0 = 19797;
    ASSERT_SUCCESS(
        lt.Insert(w.txn_,
                  Row({Value(int64_t{1}), Value(int64_t{10}), Value("alpha"),
                       Value::DateFromDays(d0), Value(int64_t{100})}))
            .GetStatus());
    ASSERT_SUCCESS(
        lt.Insert(w.txn_,
                  Row({Value(int64_t{2}), Value(int64_t{20}), Value("beta"),
                       Value::DateFromDays(d0 + 1), Value(int64_t{200})}))
            .GetStatus());
    ASSERT_SUCCESS(
        lt.Insert(w.txn_,
                  Row({Value(), Value(int64_t{30}), Value("gamma"),
                       Value::DateFromDays(d0 + 2), Value(int64_t{300})}))
            .GetStatus());
    ASSERT_SUCCESS(
        lt.Insert(w.txn_,
                  Row({Value(int64_t{99}), Value(int64_t{99}), Value("nomatch"),
                       Value::DateFromDays(d0 + 99), Value(int64_t{400})}))
            .GetStatus());

    ASSERT_SUCCESS(
        rt.Insert(w.txn_,
                  Row({Value(int64_t{1}), Value(int64_t{999}), Value("x"),
                       Value::DateFromDays(d0 + 50), Value(int64_t{1})}))
            .GetStatus());
    ASSERT_SUCCESS(
        rt.Insert(w.txn_,
                  Row({Value(int64_t{999}), Value(int64_t{20}), Value("y"),
                       Value::DateFromDays(d0 + 51), Value(int64_t{2})}))
            .GetStatus());
    ASSERT_SUCCESS(
        rt.Insert(w.txn_,
                  Row({Value(int64_t{998}), Value(int64_t{998}), Value("gamma"),
                       Value::DateFromDays(d0 + 52), Value(int64_t{3})}))
            .GetStatus());
    ASSERT_SUCCESS(
        rt.Insert(w.txn_,
                  Row({Value(int64_t{997}), Value(int64_t{997}), Value("z"),
                       Value::DateFromDays(d0 + 1), Value(int64_t{4})}))
            .GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  auto inner_disj = RunRelationalSql(
      ro,
      "SELECT l.lv, r.rv FROM dl l INNER JOIN dr r "
      "ON (l.lk0 = r.rk0 OR l.lk1 = r.rk1 OR l.ls0 = r.rs0 OR l.ld0 = r.rd0) "
      "ORDER BY l.lv, r.rv");
  EXPECT_EQ(inner_disj.size(), 4U);

  auto left_disj = RunRelationalSql(
      ro,
      "SELECT l.lv, r.rv FROM dl l LEFT JOIN dr r "
      "ON (l.lk0 = r.rk0 OR l.lk1 = r.rk1 OR l.ls0 = r.rs0 OR l.ld0 = r.rd0) "
      "ORDER BY l.lv, r.rv");
  EXPECT_EQ(left_disj.size(), 5U);

  {
    Schema ls("l", {Column("lk0", ValueType::kInt64),
                    Column("ls0", ValueType::kVarChar),
                    Column("ld0", ValueType::kDate)});
    Schema rs("r", {Column("rk0", ValueType::kInt64),
                    Column("rs0", ValueType::kVarChar),
                    Column("rd0", ValueType::kDate)});
    Schema comb = ls + rs;
    auto eq = [](const std::string& a, const std::string& b) {
      return BinaryExpressionExp(ColumnValueExp(ColumnName("", a)),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName("", b)));
    };
    Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(eq("lk0", "rk0"), BinaryOperation::kOr,
                            eq("ls0", "rs0")),
        BinaryOperation::kOr, eq("ld0", "rd0"));
    auto branches = ExtractDisjunctiveJoinBranches(pred, ls, rs, comb);
    if (!branches.has_value()) {
      FAIL();
    }
    EXPECT_EQ(branches->size(), 3U);

    std::vector<Row> kept_rows;
    kept_rows.push_back(
        Row({Value(int64_t{1}), Value("k1"), Value::DateFromDays(19797)}));
    kept_rows.push_back(
        Row({Value(), Value("k2"), Value::DateFromDays(19798)}));
    kept_rows.push_back(Row({Value(int64_t{2}), Value("1970-01-01T00:00:00"),
                             Value::DateFromDays(19798)}));

    DisjunctiveBranchBuckets b_int((*branches)[0]);
    EXPECT_TRUE(b_int.AddRightRow(0, kept_rows[0]));
    EXPECT_TRUE(b_int.AddRightRow(1, kept_rows[1]));
    std::span<const uint32_t> hits;
    EXPECT_TRUE(b_int.Probe(
        Row({Value(int64_t{1}), Value("k2"), Value::DateFromDays(19799)}),
        &hits));
    EXPECT_EQ(hits.size(), 1U);
    EXPECT_TRUE(b_int.Probe(
        Row({Value(), Value("{json}"), Value::DateFromDays(19790)}), &hits));
    EXPECT_TRUE(hits.empty());

    DisjunctiveBranchBuckets b_str((*branches)[1]);
    EXPECT_TRUE(b_str.AddRightRow(0, kept_rows[0]));
    EXPECT_FALSE(b_str.AddRightRow(1, kept_rows[2]));
    EXPECT_TRUE(b_str.Probe(
        Row({Value(int64_t{1}), Value("k1"), Value::DateFromDays(19799)}),
        &hits));
    EXPECT_EQ(hits.size(), 1U);
    EXPECT_FALSE(b_str.Probe(
        Row({Value(), Value("{json}"), Value::DateFromDays(19790)}), &hits));
  }

  {
    Schema s_left(
        "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    Schema s_right("r", {Column("rk", ValueType::kInt64),
                         Column("rv", ValueType::kInt64)});

    auto src_tbl = std::make_shared<ColumnarTable>();
    {
      ColumnarChunk ch;
      ch.rows = 16;
      ch.string_arena = std::make_shared<ChunkStringArena>();
      ColumnarColumn c_k;
      c_k.Init(ValueType::kInt64, false, false, 16);
      ColumnarColumn c_v;
      c_v.Init(ValueType::kInt64, false, false, 16);
      for (int64_t i = 0; i < 16; ++i) {
        c_k.AppendValue(Value(i + 5), ch.string_arena.get(),
                        static_cast<size_t>(i));
        c_v.AppendValue(Value(i * 10), ch.string_arena.get(),
                        static_cast<size_t>(i));
      }
      ch.columns.push_back(std::move(c_k));
      ch.columns.push_back(std::move(c_v));
      src_tbl->chunks.push_back(std::move(ch));
      src_tbl->total_rows = 16;
    }

    auto gi = std::make_shared<ChunkGatherIndex>();
    gi->source_table = src_tbl;
    gi->src_chunks.assign(8, 0);
    for (uint32_t i = 0; i < 8; ++i) {
      gi->src_rows.push_back(i * 2);
    }

    auto left_tbl = std::make_shared<ColumnarTable>();
    {
      ColumnarChunk ch;
      ch.rows = 8;
      ch.string_arena = std::make_shared<ChunkStringArena>();
      ColumnarColumn gk;
      gk.encoding = ColumnarColumn::Encoding::kGathered;
      gk.type = ValueType::kInt64;
      gk.is_uniform = true;
      gk.gather_index = gi;
      gk.gather_col = 0;
      ColumnarColumn gv;
      gv.encoding = ColumnarColumn::Encoding::kGathered;
      gv.type = ValueType::kInt64;
      gv.is_uniform = true;
      gv.gather_index = gi;
      gv.gather_col = 1;
      ch.columns.push_back(std::move(gk));
      ch.columns.push_back(std::move(gv));
      left_tbl->chunks.push_back(std::move(ch));
      left_tbl->total_rows = 8;
    }

    auto right_const = std::make_shared<ColumnarTable>();
    {
      ColumnarChunk ch;
      ch.rows = 8;
      ch.string_arena = std::make_shared<ChunkStringArena>();
      ColumnarColumn ck;
      ck.SetConstantInt(ValueType::kInt64, false, 7, 8);
      ColumnarColumn cv;
      cv.SetConstantInt(ValueType::kInt64, false, 700, 8);
      ch.columns.push_back(std::move(ck));
      ch.columns.push_back(std::move(cv));
      right_const->chunks.push_back(std::move(ch));
      right_const->total_rows = 8;
    }

    Relation rel_l(ro.execution_runtime());
    rel_l.schema = s_left;
    rel_l.SetColumnarTable(left_tbl, true);
    Relation rel_r(ro.execution_runtime());
    rel_r.schema = s_right;
    rel_r.SetColumnarTable(right_const, true);
    Relation seed(ro.execution_runtime());
    seed.schema = s_left + s_right;
    auto j1 = TryColumnarHashJoin(ro, rel_l, rel_r, /*flip=*/false,
                                  /*want_left_nulls=*/true,
                                  /*want_right_nulls=*/true,
                                  /*has_null_safe_key=*/false,
                                  /*has_using_residuals=*/false, {0}, {0}, {0},
                                  {0}, {}, std::nullopt, nullptr, seed);
    ASSERT_SUCCESS(j1.GetStatus());
    const auto& j1_opt = j1.Value();
    if (!j1_opt.has_value()) {
      FAIL();
    }
    EXPECT_GE(j1_opt->TotalRows(), 15U);

    Relation rel_l2(ro.execution_runtime());
    rel_l2.schema = s_left;
    rel_l2.SetColumnarTable(left_tbl, true);
    Relation rel_r2(ro.execution_runtime());
    rel_r2.schema = s_right;
    rel_r2.SetColumnarTable(right_const, true);
    auto j2 = TryColumnarHashJoin(ro, rel_l2, rel_r2, /*flip=*/true,
                                  /*want_left_nulls=*/true,
                                  /*want_right_nulls=*/true,
                                  /*has_null_safe_key=*/false,
                                  /*has_using_residuals=*/false, {0}, {0}, {0},
                                  {0}, {}, std::nullopt, nullptr, seed);
    ASSERT_SUCCESS(j2.GetStatus());
    const auto& j2_opt = j2.Value();
    if (!j2_opt.has_value()) {
      FAIL();
    }
    EXPECT_GE(j2_opt->TotalRows(), 15U);
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

TEST(ExecutorDetailDirectPart5Test,
     MediumMultiPartitionWindowPathsAreBitDeterministicAcrossThreads) {
  using relational_detail::ApplyWindows;
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::ComputeOneWindow;
  using relational_detail::ComputeWindowColumns;
  using relational_detail::CteMap;
  using relational_detail::ExtendColumnarRelationWithWindows;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p5_winbit_" + RandomString()));
  TransactionContext ro = db->BeginReadOnlyContext();
  const Schema schema(
      "wbit",
      {Column("p0", ValueType::kInt64), Column("s0", ValueType::kVarChar),
       Column("s1", ValueType::kVarChar), Column("o0", ValueType::kInt64),
       Column("o1", ValueType::kInt64), Column("dv", ValueType::kDouble)});

  auto make_rows = [&](size_t count) {
    std::vector<Row> rows;
    rows.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      const double dv = (i % 29 == 0)
                            ? 0.0
                            : (1.0e6 + static_cast<double>(i % 97) * 0.1 +
                               static_cast<double>(i % 13) * 1.0e-5);
      rows.emplace_back(std::vector<Value>{
          Value(static_cast<int64_t>(i % 41)),
          Value("cat_" + std::to_string(i % 11)),
          Value("sub_" + std::to_string(i % 7)),
          Value(static_cast<int64_t>((i * 17) % 53)),
          Value(static_cast<int64_t>((i * 31) % 19)),
          (i % 29 == 0) ? Value() : Value(dv),
      });
    }
    return rows;
  };

  auto make_columnar_rel = [&](size_t chunks, size_t per_chunk) {
    auto tbl = std::make_shared<ColumnarTable>();
    for (size_t ch_idx = 0; ch_idx < chunks; ++ch_idx) {
      ColumnarChunk ch;
      ch.rows = per_chunk;
      ch.columns.resize(6);
      ch.columns[0].Init(ValueType::kInt64, false, false, per_chunk);
      ch.columns[1].Init(ValueType::kVarChar, false, false, per_chunk);
      ch.columns[2].Init(ValueType::kVarChar, false, false, per_chunk);
      ch.columns[3].Init(ValueType::kInt64, false, false, per_chunk);
      ch.columns[4].Init(ValueType::kInt64, false, false, per_chunk);
      ch.columns[5].Init(ValueType::kDouble, false, true, per_chunk);
      ch.columns[5].has_null = true;
      ChunkStringArena* arena = ch.EnsureArena();
      for (size_t r = 0; r < per_chunk; ++r) {
        const size_t i = (ch_idx * per_chunk) + r;
        ch.columns[0].ints.push_back(static_cast<int64_t>(i % 41));
        ch.columns[1].strings.push_back(
            arena->Store("cat_" + std::to_string(i % 11)));
        ch.columns[2].strings.push_back(
            arena->Store("sub_" + std::to_string(i % 7)));
        ch.columns[3].ints.push_back(static_cast<int64_t>((i * 17) % 53));
        ch.columns[4].ints.push_back(static_cast<int64_t>((i * 31) % 19));
        const bool is_null = (i % 29 == 0);
        ch.columns[5].nulls.push_back(is_null ? 1U : 0U);
        ch.columns[5].doubles.push_back(
            is_null ? 0.0
                    : (1.0e6 + static_cast<double>(i % 97) * 0.1 +
                       static_cast<double>(i % 13) * 1.0e-5));
      }
      tbl->AppendChunk(std::move(ch));
    }
    Relation rel(ro.execution_runtime());
    rel.schema = schema;
    rel.SetColumnarTable(std::move(tbl), true);
    return rel;
  };

  auto extract_win_nodes = [](const SelectStatement& stmt) {
    std::vector<std::shared_ptr<WindowFunctionCallExpression>> owned;
    std::vector<const WindowFunctionCallExpression*> ptrs;
    std::vector<std::string> names;
    for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
      const auto& expr = stmt.SelectList()[i].expression;
      if (expr && expr->Type() == TypeTag::kWindowFunctionExp) {
        owned.push_back(
            std::static_pointer_cast<WindowFunctionCallExpression>(expr));
        ptrs.push_back(owned.back().get());
        names.push_back("$win" + std::to_string(i));
      }
    }
    return std::tuple{std::move(owned), std::move(ptrs), std::move(names)};
  };

  auto expect_values_bit_equal = [](const Value& a, const Value& b,
                                    std::string_view label, size_t idx) {
    ASSERT_EQ(a.type, b.type) << label << " idx=" << idx;
    ASSERT_EQ(a.IsNull(), b.IsNull()) << label << " idx=" << idx;
    if (!a.IsNull() && a.type == ValueType::kDouble) {
      EXPECT_EQ(std::bit_cast<uint64_t>(a.value.double_value),
                std::bit_cast<uint64_t>(b.value.double_value))
          << label << " idx=" << idx;
    } else {
      EXPECT_EQ(a, b) << label << " idx=" << idx;
    }
  };

  const auto coeval_stmt = ParseSelectStmt(
      "SELECT "
      "ROW_NUMBER() OVER (PARTITION BY p0 ORDER BY o0), "
      "RANK() OVER (PARTITION BY p0 ORDER BY o0), "
      "SUM(dv) OVER (PARTITION BY p0 ORDER BY o0 "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(dv) OVER (PARTITION BY p0), "
      "MAX(dv) OVER (PARTITION BY p0 ORDER BY o0) "
      "FROM wbit");
  const auto [coeval_owned, coeval_ptrs, coeval_names] =
      extract_win_nodes(*coeval_stmt);

  const auto apply_stmt = ParseSelectStmt(
      "SELECT "
      "SUM(dv) OVER (PARTITION BY p0 ORDER BY o0, o1 "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(dv) OVER (PARTITION BY p0 ORDER BY o0, o1) "
      "FROM wbit");

  const auto flat_col_stmt = ParseSelectStmt(
      "SELECT "
      "SUM(dv) OVER (PARTITION BY p0 ORDER BY o0 "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(dv) OVER (PARTITION BY p0 ORDER BY o0), "
      "RANK() OVER (PARTITION BY p0 ORDER BY o0) "
      "FROM wbit");
  const auto [flat_owned, flat_ptrs, flat_names] =
      extract_win_nodes(*flat_col_stmt);

  const auto multikey_stmt = ParseSelectStmt(
      "SELECT "
      "AVG(dv) OVER (PARTITION BY s0, s1, p0), "
      "RANK() OVER (PARTITION BY s0, s1 ORDER BY o0, o1), "
      "SUM(dv) OVER (PARTITION BY s0, s1 ORDER BY o0, o1 "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
      "FROM wbit");
  const auto [mk_owned, mk_ptrs, mk_names] = extract_win_nodes(*multikey_stmt);

  const auto gen_col_stmt = ParseSelectStmt(
      "SELECT "
      "SUM(dv) OVER (PARTITION BY p0 ORDER BY o0 + 1 "
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
      "AVG(dv) OVER (PARTITION BY p0 ORDER BY o0 + 1) "
      "FROM wbit");
  const auto [gen_owned, gen_ptrs, gen_names] =
      extract_win_nodes(*gen_col_stmt);

  auto run_bundle = [&](const char* max_threads, size_t row_count,
                        size_t col_chunks, size_t col_per_chunk) {
    const ScopedEnvVar threads_guard("TINYLAMB_MAX_THREADS", max_threads);
    const CteMap empty_ctes;

    std::vector<Row> rows_one = make_rows(row_count);
    std::vector<Value> one_out;
    EXPECT_EQ(ComputeOneWindow(ro, *coeval_ptrs[2], rows_one, schema, nullptr,
                               empty_ctes, &one_out),
              Status::kSuccess);

    std::vector<Row> rows_coeval = make_rows(row_count);
    std::vector<std::vector<Value>> coeval_out;
    EXPECT_EQ(ComputeWindowColumns(ro, coeval_ptrs, rows_coeval, schema,
                                   nullptr, empty_ctes, &coeval_out, true),
              Status::kSuccess);

    Relation row_rel(ro.execution_runtime());
    row_rel.schema = schema;
    row_rel.rows = make_rows(row_count);
    auto apply_or =
        ApplyWindows(ro, *apply_stmt, std::move(row_rel), nullptr, empty_ctes);
    EXPECT_TRUE(apply_or.HasValue()) << apply_or.GetStatus();
    std::vector<Row> apply_rows;
    if (apply_or.HasValue()) {
      apply_rows = std::move(apply_or.Value().input.rows);
    }

    auto flat_or = ExtendColumnarRelationWithWindows(
        ro, make_columnar_rel(col_chunks, col_per_chunk), flat_ptrs, flat_names,
        nullptr, empty_ctes);
    EXPECT_TRUE(flat_or.HasValue()) << flat_or.GetStatus();
    std::vector<Row> flat_rows;
    if (flat_or.HasValue()) {
      EXPECT_EQ(flat_or.Value().EnsureRowsMaterializedChecked(),
                Status::kSuccess);
      flat_rows = std::move(flat_or.Value().rows);
    }

    auto mk_or = ExtendColumnarRelationWithWindows(
        ro, make_columnar_rel(col_chunks, col_per_chunk), mk_ptrs, mk_names,
        nullptr, empty_ctes);
    EXPECT_TRUE(mk_or.HasValue()) << mk_or.GetStatus();
    std::vector<Row> mk_rows;
    if (mk_or.HasValue()) {
      EXPECT_EQ(mk_or.Value().EnsureRowsMaterializedChecked(),
                Status::kSuccess);
      mk_rows = std::move(mk_or.Value().rows);
    }

    auto gen_or = ExtendColumnarRelationWithWindows(
        ro, make_columnar_rel(col_chunks, col_per_chunk), gen_ptrs, gen_names,
        nullptr, empty_ctes);
    EXPECT_TRUE(gen_or.HasValue()) << gen_or.GetStatus();
    std::vector<Row> gen_rows;
    if (gen_or.HasValue()) {
      EXPECT_EQ(gen_or.Value().EnsureRowsMaterializedChecked(),
                Status::kSuccess);
      gen_rows = std::move(gen_or.Value().rows);
    }

    return std::tuple{std::move(one_out),    std::move(coeval_out),
                      std::move(apply_rows), std::move(flat_rows),
                      std::move(mk_rows),    std::move(gen_rows)};
  };

  for (const auto& [rows_n, chunks, per_chunk] :
       std::array<std::tuple<size_t, size_t, size_t>, 2>{
           {{256, 2, 128}, {4200, 4, 1050}}}) {
    const auto [one_1, coeval_1, apply_1, flat_1, mk_1, gen_1] =
        run_bundle("1", rows_n, chunks, per_chunk);
    const auto [one_8, coeval_8, apply_8, flat_8, mk_8, gen_8] =
        run_bundle("8", rows_n, chunks, per_chunk);

    ASSERT_EQ(one_1.size(), rows_n);
    ASSERT_EQ(one_8.size(), rows_n);
    ASSERT_EQ(coeval_1.size(), coeval_ptrs.size());
    ASSERT_EQ(coeval_8.size(), coeval_ptrs.size());
    ASSERT_EQ(apply_1.size(), rows_n);
    ASSERT_EQ(apply_8.size(), rows_n);
    ASSERT_EQ(flat_1.size(), rows_n);
    ASSERT_EQ(flat_8.size(), rows_n);
    ASSERT_EQ(mk_1.size(), rows_n);
    ASSERT_EQ(mk_8.size(), rows_n);
    ASSERT_EQ(gen_1.size(), rows_n);
    ASSERT_EQ(gen_8.size(), rows_n);

    for (size_t r = 0; r < rows_n; ++r) {
      expect_values_bit_equal(one_1[r], one_8[r], "ComputeOneWindow", r);
      for (size_t w = 0; w < coeval_ptrs.size(); ++w) {
        expect_values_bit_equal(coeval_1[w][r], coeval_8[w][r],
                                "ComputeWindowColumns", r);
      }
      ASSERT_EQ(apply_1[r].values_.size(), apply_8[r].values_.size());
      for (size_t c = 0; c < apply_1[r].values_.size(); ++c) {
        expect_values_bit_equal(apply_1[r].values_[c], apply_8[r].values_[c],
                                "ApplyWindows", r);
      }
      ASSERT_EQ(flat_1[r].values_.size(), flat_8[r].values_.size());
      for (size_t c = 0; c < flat_1[r].values_.size(); ++c) {
        expect_values_bit_equal(flat_1[r].values_[c], flat_8[r].values_[c],
                                "FlatColumnar", r);
      }
      ASSERT_EQ(mk_1[r].values_.size(), mk_8[r].values_.size());
      for (size_t c = 0; c < mk_1[r].values_.size(); ++c) {
        expect_values_bit_equal(mk_1[r].values_[c], mk_8[r].values_[c],
                                "MultiKeyColumnar", r);
      }
      ASSERT_EQ(gen_1[r].values_.size(), gen_8[r].values_.size());
      for (size_t c = 0; c < gen_1[r].values_.size(); ++c) {
        expect_values_bit_equal(gen_1[r].values_[c], gen_8[r].values_[c],
                                "GeneralColumnar", r);
      }
    }
  }

  ASSERT_SUCCESS(ro.PreCommit());
}

}  // namespace
}  // namespace tinylamb
