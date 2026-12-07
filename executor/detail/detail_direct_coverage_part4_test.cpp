/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational.hpp"
#include "expression/expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

TEST(ExecutorDetailDirectPart4Test,
     ColumnarTableSubstrConstantAndMergeCoverage) {
  using relational_detail::ChunkStringArena;
  using relational_detail::ColumnarChunk;
  using relational_detail::ColumnarColumn;
  using relational_detail::ColumnarTable;
  using relational_detail::Relation;

  ChunkStringArena arena;

  {
    ColumnarColumn null_src;
    null_src.Init(ValueType::kNull, false, false, 0);
    ColumnarColumn dst_empty;
    EXPECT_TRUE(
        dst_empty.AppendSubstringFrom(null_src, 0, nullptr, 3, 1, 2, true, 0));
    ColumnarColumn dst_str;
    dst_str.Init(ValueType::kVarChar, false, false, 1);
    dst_str.strings.emplace_back("head");
    EXPECT_TRUE(
        dst_str.AppendSubstringFrom(null_src, 0, nullptr, 2, 1, 2, true, 1));
    EXPECT_TRUE(dst_str.has_null);
  }

  {
    ColumnarColumn mixed_src;
    mixed_src.is_uniform = false;
    mixed_src.fallback.emplace_back("abcdef");
    mixed_src.fallback.emplace_back();
    mixed_src.fallback.emplace_back("あいうえお");
    ColumnarColumn dst;
    EXPECT_TRUE(
        dst.AppendSubstringFrom(mixed_src, 0, nullptr, 3, 2, 2, true, 0));
    EXPECT_EQ(dst.ValueAt(0), Value("bc"));
    EXPECT_TRUE(dst.ValueAt(1).IsNull());

    ColumnarColumn bad_src;
    bad_src.is_uniform = false;
    bad_src.fallback.emplace_back(int64_t{42});
    EXPECT_FALSE(
        dst.AppendSubstringFrom(bad_src, 0, nullptr, 1, 1, 1, true, 3));
  }

  {
    ColumnarColumn const_str_src;
    const_str_src.SetConstantString("hello_world", false, 4);
    ColumnarColumn const_null_src;
    const_null_src.SetConstantNull(ValueType::kVarChar, false, false, 2);

    ColumnarColumn dst_c;
    EXPECT_TRUE(
        dst_c.AppendSubstringFrom(const_str_src, 0, nullptr, 2, 1, 5, true, 0));
    EXPECT_TRUE(
        dst_c.AppendSubstringFrom(const_str_src, 0, nullptr, 2, 1, 5, true, 2));
    EXPECT_TRUE(
        dst_c.AppendSubstringFrom(const_str_src, 0, nullptr, 1, 7, 5, true, 4));
    EXPECT_TRUE(dst_c.AppendSubstringFrom(const_null_src, 0, nullptr, 1, 1, 2,
                                          true, 5));

    ColumnarColumn dst_n;
    EXPECT_TRUE(dst_n.AppendSubstringFrom(const_null_src, 0, nullptr, 2, 1, 2,
                                          true, 0));
  }

  {
    ColumnarColumn col_i;
    col_i.SetConstantInt(ValueType::kInt64, false, 7, 2);
    col_i.AppendConstant(Value(int64_t{7}), 2, &arena, 2);
    col_i.AppendConstant(Value(), 1, &arena, 4);
    col_i.AppendConstant(Value(int64_t{9}), 1, &arena, 5);
    col_i.AppendConstant(Value(), 1, &arena, 6);

    ColumnarColumn col_d;
    col_d.SetConstantDouble(-0.0, 2);
    col_d.AppendConstant(Value(0.0), 1, &arena, 2);
    col_d.AppendConstant(Value(3.5), 1, &arena, 3);
    col_d.AppendConstant(Value(), 1, &arena, 4);

    ColumnarColumn col_s;
    col_s.SetConstantString("abc", false, 2);
    col_s.AppendConstant(Value("abc"), 2, &arena, 2);
    col_s.AppendConstant(Value("xyz"), 1, &arena, 4);
    col_s.AppendConstant(Value(), 1, &arena, 5);

    ColumnarColumn col_mix;
    col_mix.is_uniform = false;
    col_mix.fallback.emplace_back(1);
    col_mix.AppendConstant(Value(2), 2, &arena, 1);
    EXPECT_EQ(col_mix.fallback.size(), 3U);
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p4_rel_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  const Schema rs("r", {Column("a", ValueType::kInt64)});

  auto make_col_shard = [&](int64_t val, bool uniform) {
    Relation rel(ctx.execution_runtime());
    rel.schema = rs;
    auto tbl = std::make_shared<ColumnarTable>();
    ColumnarChunk ch;
    ch.rows = 1;
    ColumnarColumn c;
    c.Init(ValueType::kInt64, false, false, 1);
    c.ints.push_back(val);
    ch.columns.push_back(std::move(c));
    tbl->AppendChunk(std::move(ch));
    tbl->AppendKeepalive(std::make_shared<int>(1));
    rel.SetColumnarTable(std::move(tbl), uniform);
    return rel;
  };

  Relation out(ctx.execution_runtime());
  out.schema = rs;
  auto out_tbl = std::make_shared<ColumnarTable>();
  ColumnarChunk och;
  och.rows = 1;
  ColumnarColumn oc;
  oc.Init(ValueType::kInt64, false, false, 1);
  oc.ints.push_back(1);
  och.columns.push_back(std::move(oc));
  out_tbl->AppendChunk(std::move(och));
  out_tbl->AppendKeepalive(std::make_shared<int>(9));
  out.SetColumnarTable(std::move(out_tbl), true);

  std::vector<Relation> col_shards;
  col_shards.push_back(make_col_shard(2, true));
  col_shards.push_back(make_col_shard(3, false));
  ASSERT_SUCCESS(Relation::MergeShardsInto(col_shards, &out));
  EXPECT_EQ(out.TotalRows(), 3U);

  std::vector<Relation> mixed_shards;
  mixed_shards.push_back(make_col_shard(4, true));
  Relation row_shard(ctx.execution_runtime());
  row_shard.schema = rs;
  row_shard.AddRow(Row({Value(5)}));
  mixed_shards.push_back(std::move(row_shard));
  ASSERT_SUCCESS(Relation::MergeShardsInto(mixed_shards, &out));
  EXPECT_EQ(out.TotalRows(), 5U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart4Test, JsonArraysAggAccumulatorAndEvalCoverage) {
  using relational_detail::AggregateAccumulator;
  using relational_detail::Scope;
  using relational_detail::TryEvaluateFunction;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p4_acc_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  Row empty_row;
  Schema empty_schema("e", {});
  Scope scope{.row = &empty_row, .schema = &empty_schema, .outer = nullptr};

  auto call_fn = [&](std::string name, const std::vector<Value>& vals) {
    std::vector<Expression> args;
    args.reserve(vals.size());
    for (const Value& v : vals) {
      args.push_back(ConstantValueExp(v));
    }
    Expression e = FunctionCallExp(std::move(name), std::move(args));
    return TryEvaluateFunction(e->AsFunctionCallExpression(), scope, nullptr,
                               ctx, {});
  };

  // Hit JsonTextToValue ARRAY<...>[...] and nested [...] branches in
  // expression_eval.cpp plus __get_field_safe anonymous & proto-text branches.
  (void)call_fn("get_field",
                {Value(R"({"arr": "ARRAY<DATE>[2024-01-01, 2024-02-02]"})"),
                 Value("arr")});
  (void)call_fn(
      "get_field",
      {Value(R"({"arr": [1, "a,b\"", [2, 3], {"k": 4}]})"), Value("arr")});
  (void)call_fn("get_field",
                {Value::Array({Value(R"({"a": "ARRAY<INT64>[1, 2]"})"),
                               Value(R"({"a": "ARRAY<INT64>[3, 4]"})")},
                              "STRUCT<a ARRAY<INT64>>"),
                 Value("a")});
  EXPECT_EQ(
      call_fn("__get_field_safe",
              {Value("{\"d\": \"__tinylamb_date__:2024-03-15\"}"), Value("d")})
          .Value(),
      Value::DateFromDays(19797));
  EXPECT_EQ(call_fn("__get_field_safe",
                    {Value("{\"\": \"__tinylamb_date__:2024-03-15\"}"),
                     Value("only")})
                .Value(),
            Value::DateFromDays(19797));
  EXPECT_TRUE(call_fn("__get_field_safe",
                      {Value("value: 42\nname: \"hi\""), Value("value")})
                  .HasValue());

  // Remaining function_eval.cpp branches
  (void)call_fn("parse_date", {Value("%Y-%m-%d"), Value("2024-02-29")});
  (void)call_fn("parse_date", {Value("%Y-%m-%d"), Value("bad")});
  (void)call_fn("current_time", {});
  (void)call_fn("current_time", {Value("UTC")});
  (void)call_fn(
      "code_points_to_string",
      {Value::Array({Value(int64_t{65}), Value(int64_t{0x3B1})}, "INT64")});
  (void)call_fn("code_points_to_string",
                {Value::Array({Value(int64_t{-1})}, "INT64")});
  (void)call_fn("byte_regexp_extract",
                {Value("foo-123-bar"), Value("-([0-9]+)-")});
  (void)call_fn("date_add", {Value::DateFromDays(19753),
                             IntervalExpressionExp(1, "month")
                                 ->TryEvaluate(empty_row, empty_schema)
                                 .MoveValue()});
  (void)call_fn("date_sub", {Value::DateFromDays(19753),
                             IntervalExpressionExp(2, "day")
                                 ->TryEvaluate(empty_row, empty_schema)
                                 .MoveValue()});
  (void)call_fn("date_bucket", {Value::DateFromDays(19797),
                                IntervalExpressionExp(-1, "day")
                                    ->TryEvaluate(empty_row, empty_schema)
                                    .MoveValue()});
  (void)call_fn("generate_date_array",
                {Value::DateFromDays(19723), Value::DateFromDays(19735),
                 IntervalExpressionExp(3, "day")
                     ->TryEvaluate(empty_row, empty_schema)
                     .MoveValue()});
  (void)call_fn("generate_date_array",
                {Value::DateFromDays(19735), Value::DateFromDays(19723),
                 IntervalExpressionExp(0, "day")
                     ->TryEvaluate(empty_row, empty_schema)
                     .MoveValue()});
  (void)call_fn("add_months", {Value("invalid"), Value(1)});
  (void)call_fn("last_day", {Value("2024-02-10"), Value("YEAR")});
  (void)call_fn("last_day", {Value("invalid")});
  (void)call_fn("pow", {Value(-2.0), Value(0.5)});
  (void)call_fn("pow", {Value(1e308), Value(10.0)});
  (void)call_fn("from_base64", {Value("YWJj")});
  (void)call_fn("from_base64", {Value("YWJjZA")});
  (void)call_fn("normalize", {Value("a\xCC\x81"), Value("NFC")});

  for (AggregationType kind :
       {AggregationType::kBitAnd, AggregationType::kBitOr,
        AggregationType::kBitXor, AggregationType::kAnyValue}) {
    Expression agg_exp = AggregateExpressionExp(kind, ColumnValueExp("v"));
    const auto& agg_node = agg_exp->AsAggregateExpression();
    AggregateAccumulator a1(&agg_node);
    AggregateAccumulator a2(&agg_node);
    if (kind == AggregationType::kAnyValue) {
      ASSERT_SUCCESS(a1.Add(Value()));
      ASSERT_SUCCESS(a2.Add(Value("hello")));
    } else {
      ASSERT_SUCCESS(a1.Add(Value(int64_t{0b1100}).WithUnsigned()));
      ASSERT_SUCCESS(a2.Add(Value(int64_t{0b1010}).WithUnsigned()));
    }
    EXPECT_TRUE(a1.CanSerializePartial());
    std::string ser;
    ASSERT_SUCCESS(a2.SerializePartialState(&ser));
    std::string_view sv(ser);
    ASSERT_SUCCESS(a1.MergeSerializedPartialState(&sv));
    EXPECT_TRUE(a1.TryFinish().HasValue());
  }

  Expression med_exp =
      AggregateExpressionExp(AggregationType::kArrayAgg, ColumnValueExp("v"));
  AggregateAccumulator med_acc(&med_exp->AsAggregateExpression());
  std::string_view dummy("abc");
  EXPECT_EQ(med_acc.MergeSerializedPartialState(&dummy),
            Status::kInvalidArgument);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart4Test, OocSorterSpillStorePartitionerAndCodec) {
  SpillStoreOptions sopts;
  sopts.use_global_temp_limit = false;
  SpillStore store(sopts);

  {
    SpillableStore::Options bopts;
    bopts.spill_store = &store;
    bopts.memory_budget_bytes = 512;
    bopts.force_spill = false;
    SpillableStore spill_buf(bopts);

    DataChunk chunk(
        std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
    for (int64_t i = 0; i < 60; ++i) {
      chunk.Append(Row({Value(i), Value(std::string(64, 'x'))}),
                   RowPosition(1, static_cast<slot_t>(i)));
    }
    ASSERT_SUCCESS(spill_buf.AppendChunk(chunk));
    ASSERT_SUCCESS(spill_buf.AppendRow(Row({Value(99), Value("tail")}),
                                       RowPosition(2, 0)));
    ASSERT_SUCCESS(spill_buf.ResetCursor());
    Row r;
    RowPosition pos;
    size_t read_cnt = 0;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, spill_buf.NextRow(&r, &pos));
      if (!got) {
        break;
      }
      ++read_cnt;
    }
    EXPECT_EQ(read_cnt, 61U);
    ASSERT_SUCCESS(spill_buf.ResetCursor());
    DataChunk out_c;
    size_t chunk_rows = 0;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, spill_buf.NextChunk(&out_c));
      if (!got) {
        break;
      }
      chunk_rows += out_c.Size();
    }
    EXPECT_EQ(chunk_rows, 61U);
    EXPECT_TRUE(spill_buf.Spilled());
    spill_buf.Reset();
    EXPECT_TRUE(spill_buf.Empty());
  }

  {
    ExternalSorter::Options ex_opts;
    ex_opts.spill_store = &store;
    ex_opts.memory_budget_bytes = 256;
    ex_opts.force_spill = false;
    ex_opts.keys = {
        OocSortKey{.column_index = 0,
                   .ascending = true,
                   .nulls_first = true,
                   .collation = Collation::kNone},
        OocSortKey{.column_index = 1,
                   .ascending = false,
                   .nulls_first = false,
                   .collation = Collation::kCaseInsensitive},
    };
    ExternalSorter sorter(ex_opts);
    DataChunk chunk(
        std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
    for (int64_t i = 120; i >= 1; --i) {
      chunk.Append(Row(
          {i % 15 == 0 ? Value() : Value(i % 20),
           Value("Str_" + std::to_string(i) + "_" + std::string(48, 'a'))}));
    }
    ASSERT_SUCCESS(sorter.AddChunk(chunk));
    ASSERT_SUCCESS(sorter.Finish());
    EXPECT_TRUE(sorter.Spilled());
    EXPECT_GT(sorter.RunCount(), 1U);
    DataChunk sorted_chunk;
    size_t total_out = 0;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, got, sorter.NextChunk(&sorted_chunk, 16));
      if (!got) {
        break;
      }
      total_out += sorted_chunk.Size();
    }
    EXPECT_EQ(total_out, 120U);
    sorter.Reset();
    ASSERT_SUCCESS(sorter.AddRow(Row({Value(1), Value("z")})));
    ASSERT_SUCCESS(sorter.Finish());
    Row r;
    ASSERT_TRUE(sorter.NextRow(&r).Value());

    ExternalSorter::Options topk_opts = ex_opts;
    topk_opts.limit = 5;
    topk_opts.memory_budget_bytes = 64 << 20;
    ExternalSorter topk(topk_opts);
    for (int64_t i = 10; i >= 1; --i) {
      DataChunk one(
          std::vector<ValueType>{ValueType::kInt64, ValueType::kVarChar});
      one.Append(Row({Value(i), Value("x")}));
      if (!topk.ShouldSkipTopKChunkRow(one, 0, 1)) {
        ASSERT_SUCCESS(topk.AddRow(one.RowAt(0)));
      } else {
        topk.RecordSkippedRow();
      }
    }
    ASSERT_SUCCESS(topk.Finish());
    EXPECT_EQ(topk.TotalRows(), 10U);
  }

  {
    RecursivePartitioner::Options popts;
    popts.spill_store = &store;
    popts.memory_budget_bytes = 256;
    popts.max_depth = 3;
    RecursivePartitioner part(popts, [](const Row& r) {
      return static_cast<uint64_t>(r[0].AsInt64()) * 0x9e3779b97f4a7c15ULL;
    });
    for (int64_t i = 0; i < 120; ++i) {
      ASSERT_SUCCESS(
          part.AddRow(Row({Value(i % 8), Value(std::string(64, 'p'))})));
    }
    PartitionLeafSet leaves(&store);
    ASSERT_SUCCESS(part.Finalize(&leaves));
    size_t seen = 0;
    for (const PartitionLeaf& leaf : leaves.leaves) {
      ASSERT_SUCCESS(
          RecursivePartitioner::ReadLeafRows(&store, leaf, [&](Row&&) {
            ++seen;
            return Status::kSuccess;
          }));
    }
    EXPECT_EQ(seen, 120U);
    part.Reset();
  }

  {
    std::string bad = "corrupt";
    std::string_view sv(bad);
    DataChunk dc;
    EXPECT_NE(DecodeDataChunk(&sv, &dc), Status::kSuccess);
  }
}

TEST(ExecutorDetailDirectPart4Test, RowJoinInternalVariantsAndErrorResidual) {
  using relational_detail::Join;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p4_rji_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  const Schema ls(
      "l", {Column("id", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});
  const Schema rs(
      "r", {Column("id", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("s", ValueType::kVarChar), Column("d", ValueType::kDouble)});

  std::vector<Row> small_rows;
  std::vector<Row> big_rows;
  small_rows.reserve(300);
  for (int64_t i = 0; i < 300; ++i) {
    small_rows.push_back(Row({Value(i % 150), Value(i % 7),
                              Value("k_" + std::to_string(i % 120)),
                              Value(static_cast<double>(i))}));
  }
  big_rows.reserve(17000);
  for (int64_t i = 0; i < 17000; ++i) {
    big_rows.push_back(Row({Value(i % 220), Value(i % 7),
                            Value("k_" + std::to_string(i % 140)),
                            Value(static_cast<double>(i % 60))}));
  }
  auto make_rel = [&](const Schema& sc, const std::vector<Row>& src) {
    Relation rel(ctx.execution_runtime());
    rel.schema = sc;
    for (const Row& r : src) {
      rel.AddRow(r);
    }
    return rel;
  };

  // Composite integer key (id, k2) + VarChar key + residual where r.d < 50.0
  // on both 17k right-probe (stream_is_left = false) and 17k left-probe.
  const Expression comp_eq = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "id")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "id"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("l", "k2")),
                          BinaryOperation::kEquals,
                          ColumnValueExp(ColumnName("r", "k2"))));
  const Expression str_eq = BinaryExpressionExp(
      ColumnValueExp(ColumnName("l", "s")), BinaryOperation::kEquals,
      ColumnValueExp(ColumnName("r", "s")));
  const Expression comp_res = BinaryExpressionExp(
      comp_eq, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("r", "d")),
                          BinaryOperation::kLessThan,
                          ConstantValueExp(Value(40.0))));

  for (JoinType jt :
       {JoinType::kInner, JoinType::kLeft, JoinType::kRight, JoinType::kFull}) {
    for (const Expression& cond : {comp_eq, str_eq, comp_res}) {
      SelectSource src;
      src.join_type = jt;
      src.join_condition = cond;
      auto res = Join(ctx, make_rel(ls, small_rows), make_rel(rs, big_rows),
                      src, nullptr, {});
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      EXPECT_GT(res.Value().TotalRows(), 0U);
      auto res_flipped_input = Join(ctx, make_rel(ls, big_rows),
                                    make_rel(rs, small_rows), src, nullptr, {});
      ASSERT_TRUE(res_flipped_input.HasValue())
          << res_flipped_input.GetStatus();
      EXPECT_GT(res_flipped_input.Value().TotalRows(), 0U);
    }
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart4Test, SorterMergeRunHeapAndJsonArrayCoverage) {
  using relational_detail::DecodeKeyedRunRow;
  using relational_detail::EncodeKeyedRunRow;
  using relational_detail::ExternalKeyedSorter;
  using relational_detail::KeyedRow;
  using relational_detail::MergeKeyedSpillRuns;

  std::vector<SortKeyOrder> order_specs{
      SortKeyOrder(/*ascending=*/true, /*nulls_first=*/true, Collation::kNone)};

  // Multi-level (> kMergeFanIn = 32) SpillFile run merge with max_emit.
  std::vector<SpillFile> runs(36);
  for (size_t i = 0; i < runs.size(); ++i) {
    for (int64_t j = 0; j < 3; ++j) {
      KeyedRow kr;
      const auto k = static_cast<int64_t>((j * 40) + i);
      kr.keys = {Value(k)};
      kr.row = Row({Value(k), Value("v_" + std::to_string(i))});
      kr.sequence = (i * 3) + static_cast<size_t>(j);
      ASSERT_SUCCESS(runs[i].Append(EncodeKeyedRunRow(std::move(kr))));
    }
    ASSERT_SUCCESS(runs[i].FinishWriting());
  }
  std::vector<Row> merged_rows;
  ASSERT_SUCCESS(MergeKeyedSpillRuns(order_specs, &runs, 40, [&](Row&& r) {
    merged_rows.push_back(std::move(r));
    return Status::kSuccess;
  }));
  EXPECT_EQ(merged_rows.size(), 40U);

  // Bounded TopN heap replacement (growing, shrinking, skip, and budget spill).
  {
    QueryMemoryBudget::Global().ResetForTest(512);
    ExternalKeyedSorter bounded(order_specs, /*bounded_requested=*/true,
                                /*topn_capacity=*/3, /*top1_with_ties=*/false);
    auto make_kr = [](int64_t k, size_t len) {
      KeyedRow kr;
      kr.keys = {Value(k)};
      kr.row = Row({Value(k), Value(std::string(len, 's'))});
      return kr;
    };
    ASSERT_SUCCESS(bounded.Add(make_kr(100, 16)));
    ASSERT_SUCCESS(bounded.Add(make_kr(90, 16)));
    ASSERT_SUCCESS(bounded.Add(make_kr(80, 16)));
    ASSERT_SUCCESS(bounded.Add(make_kr(200, 8)));   // skipped (> top)
    ASSERT_SUCCESS(bounded.Add(make_kr(70, 48)));   // larger than top, fits
    ASSERT_SUCCESS(bounded.Add(make_kr(60, 8)));    // smaller than top
    ASSERT_SUCCESS(bounded.Add(make_kr(50, 900)));  // exceeds budget -> spill
    std::vector<Row> out;
    ASSERT_SUCCESS(bounded.EmitSorted([&](Row&& r) {
      out.push_back(std::move(r));
      return Status::kSuccess;
    }));
    EXPECT_EQ(out.size(), 3U);

    ExternalKeyedSorter ties(order_specs, /*bounded_requested=*/false,
                             /*topn_capacity=*/1, /*top1_with_ties=*/true);
    ASSERT_SUCCESS(ties.Add(make_kr(5, 16)));
    ASSERT_SUCCESS(ties.Add(make_kr(6, 16)));   // skipped
    ASSERT_SUCCESS(ties.Add(make_kr(4, 16)));   // strictly better -> resets
    ASSERT_SUCCESS(ties.Add(make_kr(4, 900)));  // exceeds budget -> spills ties
    std::vector<Row> ties_out;
    ASSERT_SUCCESS(ties.EmitSorted([&](Row&& r) {
      ties_out.push_back(std::move(r));
      return Status::kSuccess;
    }));
    EXPECT_GE(ties_out.size(), 1U);
    QueryMemoryBudget::Global().ResetForTest(0);
  }

  // Unquoted ARRAY<DATE>[...] and ARRAY<INT64>[...] in JsonTextToValue via
  // get_field.
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p4_sort_" + RandomString()));
  TransactionContext ctx = db->BeginContext();
  relational_detail::Scope scope;
  auto eval_get_field = [&](const Value& obj, std::string_view field) {
    Expression e = FunctionCallExp(
        "get_field",
        {ConstantValueExp(obj), ConstantValueExp(Value(std::string(field)))});
    return relational_detail::TryEvaluateFunction(e->AsFunctionCallExpression(),
                                                  scope, nullptr, ctx, {});
  };
  auto arr_date = eval_get_field(
      Value("{\"arr\": ARRAY<DATE>[2024-01-01, 2024-02-02]}"), "arr");
  ASSERT_TRUE(arr_date.HasValue());
  EXPECT_EQ(arr_date.Value().type, ValueType::kArray);
  auto arr_empty = eval_get_field(Value("{\"arr\": ARRAY<INT64>[]}"), "arr");
  ASSERT_TRUE(arr_empty.HasValue());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(ExecutorDetailDirectPart4Test,
     DeferredPkLookupLargeOuterJoinAndFlatRegexProfitCoverage) {
  using relational_detail::Join;
  using relational_detail::Relation;

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p4_pk_" + RandomString()));

  auto parse_select =
      [](std::string_view sql) -> std::shared_ptr<SelectStatement> {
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
    auto u = stmt.MoveValue();
    auto s = std::dynamic_pointer_cast<SelectStatement>(
        std::shared_ptr(std::move(u)));
    EXPECT_NE(s, nullptr) << sql;
    return s;
  };
  auto run_rel = [&](TransactionContext& c, std::string_view sql) {
    auto sel = parse_select(sql);
    if (!sel) {
      return std::vector<Row>{};
    }
    RelationalExecutor re(c, std::move(sel));
    std::vector<Row> out;
    DataChunk ch;
    while (re.NextBatch(&ch) != 0) {
      for (size_t i = 0; i < ch.Size(); ++i) {
        out.push_back(ch.RowAt(i));
      }
    }
    EXPECT_EQ(re.GetStatus(), Status::kSuccess)
        << sql << ": " << re.GetStatus();
    return out;
  };

  {
    TransactionContext ctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, big_fact,
        db->CreateTable(
            ctx, Schema("big_fact", {Column("id", ValueType::kInt64),
                                     Column("fk1", ValueType::kInt64),
                                     Column("fks", ValueType::kInt64),
                                     Column("fk2", ValueType::kInt64),
                                     Column("p0", ValueType::kDouble),
                                     Column("p1", ValueType::kDouble),
                                     Column("p2", ValueType::kDouble),
                                     Column("p3", ValueType::kDouble),
                                     Column("dt", ValueType::kDate),
                                     Column("tag", ValueType::kVarChar),
                                     Column("sdict", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim_int,
        db->CreateTable(
            ctx, Schema("dim_int", {Column("pk1", ValueType::kInt64),
                                    Column("pay1", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim_str,
        db->CreateTable(
            ctx, Schema("dim_str", {Column("pks", ValueType::kInt64),
                                    Column("pays", ValueType::kVarChar),
                                    Column("tag2", ValueType::kVarChar)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim_brk,
        db->CreateTable(
            ctx, Schema("dim_brk", {Column("pk2", ValueType::kInt64),
                                    Column("bname", ValueType::kVarChar),
                                    Column("bextra", ValueType::kInt64)})));
    ASSIGN_OR_ASSERT_FAIL(
        Table, dim2k,
        db->CreateTable(ctx,
                        Schema("dim2k", {Column("k0", ValueType::kInt64),
                                         Column("k1", ValueType::kInt64),
                                         Column("grp", ValueType::kVarChar)})));

    for (int64_t i = 0; i < 650; ++i) {
      ASSERT_SUCCESS(
          dim_int.Insert(ctx.txn_, Row({Value(i), Value(i % 6)})).GetStatus());
      ASSERT_SUCCESS(
          dim_str
              .Insert(ctx.txn_,
                      Row({Value(i), Value("dtxt_" + std::to_string(i % 4)),
                           Value("tag_" + std::to_string(i % 4))}))
              .GetStatus());
      ASSERT_SUCCESS(
          dim_brk
              .Insert(ctx.txn_,
                      Row({Value(i), Value("grp_" + std::to_string(i % 8)),
                           Value(i * 10)}))
              .GetStatus());
      ASSERT_SUCCESS(
          dim2k
              .Insert(ctx.txn_, Row({Value(i), Value(i + 1000),
                                     Value("g2k_" + std::to_string(i % 8))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 33600; ++i) {
      const int64_t k = i % 650;
      const int64_t d = 9000 + (i % 700);
      const double v0 = (static_cast<double>(i % 700) * 1.13) + 0.5;
      const double v1 = static_cast<double>(i % 50) * 0.01;
      ASSERT_SUCCESS(
          big_fact
              .Insert(
                  ctx.txn_,
                  Row({Value(i), Value(k), Value(k), Value(k + 1000), Value(v0),
                       Value(v1), Value(v0 * 0.5), Value(v1 + 0.25),
                       Value::DateFromDays(d),
                       Value(i % 37 == 0
                                 ? std::string{}
                                 : "raw_" + std::to_string(i % 720) + "_tag"),
                       Value("d_" + std::to_string(i % 20) + "_needle")}))
              .GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CompactTableToTlcs(compact_ctx, "big_fact", false, false));
    ASSERT_SUCCESS(compact_ctx.PreCommit());
  }
  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CompactTableToTlcs(compact_ctx, "dim_int", false, false));
    ASSERT_SUCCESS(compact_ctx.PreCommit());
  }
  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CompactTableToTlcs(compact_ctx, "dim_str", false, false));
    ASSERT_SUCCESS(compact_ctx.PreCommit());
  }
  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_SUCCESS(
        db->CompactTableToTlcs(compact_ctx, "dim_brk", false, false));
    ASSERT_SUCCESS(compact_ctx.PreCommit());
  }
  {
    TransactionContext compact_ctx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact_ctx, "dim2k", false, false));
    ASSERT_SUCCESS(compact_ctx.PreCommit());
  }

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    // 1. Trigger DeferredLSTablePkLookup + materialize_deferred on 4-table
    // join: dim_brk + dim_str have local predicates so they load before
    // big_fact; dim_int (2 cols) loads after big_fact so both dim_int (int64)
    // and dim_str (varchar) absorb into pk_lookups; REGEXP_REPLACE inside SUM
    // prevents TryFusedGroupedJoin bytecode compile so materialize_deferred
    // runs.
    auto r1 =
        run_rel(ctx,
                "SELECT dim_brk.bname, "
                "SUM(BYTE_LENGTH(REGEXP_REPLACE(dim_str.pays, '[0-9]', 'x')) + "
                "BYTE_LENGTH(dim_str.tag2) + big_fact.p0 + dim_int.pay1) "
                "FROM dim_brk "
                "JOIN dim_str ON dim_str.pks = dim_brk.pk2 "
                "JOIN big_fact ON big_fact.fk1 = dim_brk.pk2 "
                "JOIN dim_int ON big_fact.fk1 = dim_int.pk1 "
                "WHERE dim_brk.bextra >= 0 AND dim_str.pks >= 0 "
                "GROUP BY dim_brk.bname");
    EXPECT_EQ(r1.size(), 8U);

    // 2. Non-grouped join + ORDER BY LIMIT + ApplyWindows halo LIMIT OFFSET.
    auto r2 =
        run_rel(ctx,
                "SELECT big_fact.id, dim_int.pay1, dim_str.pays, dim_brk.bname "
                "FROM big_fact "
                "JOIN dim_int ON big_fact.fk1 = dim_int.pk1 "
                "JOIN dim_str ON big_fact.fks = dim_str.pks "
                "JOIN dim_brk ON big_fact.fk1 = dim_brk.pk2 "
                "ORDER BY big_fact.id LIMIT 15");
    EXPECT_EQ(r2.size(), 15U);

    // 3. Two-key join DenseProfitGroups::TryRun over flat doubles & dates
    // (no alias in GROUP BY so AnalyzeFusion accepts it).
    auto r3 = run_rel(
        ctx,
        "SELECT dim2k.grp, EXTRACT(YEAR FROM big_fact.dt), "
        "SUM(big_fact.p0 * (1.0 - big_fact.p1) - big_fact.p2 * big_fact.p3) "
        "FROM big_fact "
        "JOIN dim2k ON big_fact.fk1 = dim2k.k0 AND big_fact.fk2 = dim2k.k1 "
        "GROUP BY dim2k.grp, EXTRACT(YEAR FROM big_fact.dt)");
    EXPECT_FALSE(r3.empty());

    // 4. Flat VarChar REGEXP_REPLACE GROUP BY in TLCS fast path (>700
    // distinct values bypasses dictionary compression) + compressed LIKE
    // precheck with length-only tag <> '' gate + double/int range predicates.
    for (std::string_view sql : {
             "SELECT REGEXP_REPLACE(big_fact.tag, '[0-9]+', '#') AS pattern, "
             "COUNT(*) AS c FROM big_fact GROUP BY pattern",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.tag <> '' "
             "AND big_fact.sdict LIKE '%needle%'",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 = 0.05",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 <> 0.05",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 < 0.25",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 <= 0.25",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 > 0.25",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.p1 >= 0.25",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.fk1 IN (1, 3, 5)",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.fk1 IN (1, 500)",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.fk1 > 10 "
             "AND big_fact.fk1 <= 20",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.fk1 >= 10 "
             "AND big_fact.fk1 < 20",
             "SELECT COUNT(*) FROM big_fact WHERE big_fact.fk1 > 10 "
             "AND big_fact.fk1 < 20",
         }) {
      EXPECT_FALSE(run_rel(ctx, sql).empty()) << sql;
    }

    // 5. ApplyWindows halo ORDER BY + LIMIT + OFFSET on both Row and Columnar
    // relations.
    {
      using relational_detail::ApplyWindows;
      using relational_detail::ColumnarChunk;
      using relational_detail::ColumnarColumn;
      using relational_detail::ColumnarTable;
      Relation row_w(ctx.execution_runtime());
      row_w.schema = Schema("w", {Column("id", ValueType::kInt64),
                                  Column("v", ValueType::kDouble)});
      auto col_tbl = std::make_shared<ColumnarTable>();
      ColumnarChunk ch;
      ch.rows = 80;
      ColumnarColumn c_id;
      c_id.Init(ValueType::kInt64, false, false, 80);
      ColumnarColumn c_v;
      c_v.Init(ValueType::kDouble, false, false, 80);
      for (int64_t i = 0; i < 80; ++i) {
        const int64_t k = 79 - i;
        const auto dv = static_cast<double>(i);
        row_w.AddRow(Row({Value(k), Value(dv)}));
        c_id.ints.push_back(k);
        c_v.doubles.push_back(dv);
      }
      ch.columns.push_back(std::move(c_id));
      ch.columns.push_back(std::move(c_v));
      col_tbl->AppendChunk(std::move(ch));
      Relation col_w(ctx.execution_runtime());
      col_w.schema = row_w.schema;
      col_w.SetColumnarTable(std::move(col_tbl), true);

      auto wstmt = parse_select(
          "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 "
          "FOLLOWING) FROM w ORDER BY id LIMIT 10 OFFSET 15");
      auto wr1 = ApplyWindows(ctx, *wstmt, std::move(row_w), nullptr, {}, true);
      ASSERT_TRUE(wr1.HasValue()) << wr1.GetStatus();
      auto wstmt2 = parse_select(
          "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 "
          "FOLLOWING) FROM w ORDER BY id LIMIT 10 OFFSET 15");
      auto wr2 =
          ApplyWindows(ctx, *wstmt2, std::move(col_w), nullptr, {}, true);
      ASSERT_TRUE(wr2.HasValue()) << wr2.GetStatus();
    }

    // 6. OocRecursiveCteSource iterative/spill/BY NAME + SkewCallStream OOC
    // windows via SqlEngine under tiny budget.
    SqlEngine engine(*db);
    QueryMemoryBudget::Global().ResetForTest(512);
    for (std::string_view sql : {
             "WITH RECURSIVE r1 AS (SELECT 1 AS n) "
             "SELECT a.n, b.n FROM r1 a JOIN r1 b ON a.n = b.n",
             "WITH RECURSIVE r2 AS (SELECT 1 AS a, 10 AS b "
             "UNION ALL BY NAME SELECT a + 1 AS a, b FROM r2 WHERE a < 4) "
             "SELECT * FROM r2 ORDER BY a",
             "WITH RECURSIVE r3 AS (SELECT 1 AS n UNION ALL "
             "SELECT n + 1 FROM r3 WHERE n < 120) "
             "SELECT COUNT(*), SUM(n) FROM r3",
             "SELECT fk1, "
             "ROW_NUMBER() OVER (PARTITION BY CASE WHEN id >= 0 THEN 1 ELSE 0 "
             "END ORDER BY fk1), "
             "RANK() OVER (PARTITION BY CASE WHEN id >= 0 THEN 1 ELSE 0 END "
             "ORDER BY fk1), "
             "DENSE_RANK() OVER (PARTITION BY CASE WHEN id >= 0 THEN 1 ELSE 0 "
             "END ORDER BY fk1), "
             "PERCENT_RANK() OVER (PARTITION BY CASE WHEN id >= 0 THEN 1 ELSE "
             "0 "
             "END ORDER BY fk1), "
             "CUME_DIST() OVER (PARTITION BY CASE WHEN id >= 0 THEN 1 ELSE 0 "
             "END ORDER BY fk1) "
             "FROM big_fact WHERE id < 300",
         }) {
      ASSIGN_OR_ASSERT_FAIL(QueryResult, qres, engine.Execute(ctx, sql));
      auto rows = qres.Collect();
      ASSERT_EQ(qres.GetStatus(), Status::kSuccess)
          << sql << ": " << qres.GetStatus();
      EXPECT_FALSE(rows.empty());
    }
    QueryMemoryBudget::Global().ResetForTest(0);

    // 5. Large build-side (>= 8192) FULL OUTER / RIGHT OUTER RowJoin to cover
    // parallel want_build_nulls emission (flip=false and flip=true).
    const Schema sc(
        "s", {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
    auto make_side = [&](int64_t offset, size_t n) {
      Relation rel(ctx.execution_runtime());
      rel.schema = sc;
      for (size_t i = 0; i < n; ++i) {
        rel.AddRow(Row({Value(static_cast<int64_t>(i) + offset),
                        Value(static_cast<int64_t>(i))}));
      }
      return rel;
    };
    const Expression eq = BinaryExpressionExp(
        ColumnValueExp(ColumnName("l", "id")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("r", "id")));
    for (JoinType jt : {JoinType::kFull, JoinType::kRight}) {
      SelectSource src;
      src.join_type = jt;
      src.join_condition = eq;
      Relation lhs = make_side(0, 9000);
      lhs.schema = Schema("l", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
      Relation rhs = make_side(4500, 9200);
      rhs.schema = Schema("r", {Column("id", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
      auto jr = Join(ctx, std::move(lhs), std::move(rhs), src, nullptr, {});
      ASSERT_TRUE(jr.HasValue()) << jr.GetStatus();
      EXPECT_GE(jr.Value().TotalRows(), 4500U);
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

}  // namespace
}  // namespace tinylamb
