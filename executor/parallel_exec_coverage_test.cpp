/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/constant_executor.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/parallel_aggregation.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/query_memory.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

class ParallelTableScanTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(BuildRecords());
    auto compactor = database_->BeginContext();
    ASSERT_SUCCESS(database_->CompactTableToTlcs(compactor, "records"));
    ASSERT_SUCCESS(compactor.PreCommit());
  }

  void BuildRecords() {
    auto database = Database::Create("parallel-table-scan-" + RandomString());
    ASSERT_TRUE(database.HasValue()) << database.GetStatus();
    database_ = database.MoveValue();
    auto writer = database_->BeginContext();
    auto table = database_->CreateTable(writer, schema_);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    const Value padding(std::string(1200, 'p'));
    for (int64_t id = 0; id < kRows; ++id) {
      const int64_t key = id % 8;
      const Value label =
          key == 7 ? Value() : Value(key == 1 ? "a海b" : "x雪y");
      const Value score =
          id % 11 == 0 ? Value() : Value(static_cast<double>(id % 12) * 0.5);
      const Value category = id % 13 == 0 ? Value() : Value(id % 16);
      ASSERT_SUCCESS(table.Value()
                         .Insert(writer.txn_, Row({Value(id), Value(key), label,
                                                   padding, score, category}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  static constexpr int64_t kRows = 5000;
  const Schema schema_{
      "records",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("label", ValueType::kVarChar),
       Column("padding", ValueType::kVarChar),
       Column("score", ValueType::kDouble),
       Column("category", ValueType::kInt64)}};
  std::unique_ptr<Database> database_;
};

class ParallelColdTlcsScanTest : public ParallelTableScanTest {
 protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(BuildRecords());
    auto context = database_->BeginReadOnlyContext();
    auto table = context.GetTable("records");
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    table_ = table.MoveValue();
    ASSERT_SUCCESS(
        WriteTableToTlcsReadOnly(context.txn_, *table_, nullptr, path_));
    ASSERT_GE(table_->BuildScanMorsels(context.txn_, 8).size(), 8U);
    ASSERT_NE(table_->GetCleanPageDirectory(), nullptr);
    pool_.SetColumnarPoolLimitForTest(1);
    const ScopedEnvVar disable_mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "1");
    auto opened = TlcsFile::Open(path_, schema_);
    ASSERT_TRUE(opened.HasValue()) << opened.GetStatus();
    ASSERT_TRUE(opened.Value()->IsPaged());
    opened.Value()->BindLayoutGeneration(table_->LayoutGeneration());
    backing_ = opened.MoveValue();
  }

  void TearDown() override {
    if (table_ != nullptr) {
      table_->SetBackingTLCSStore(nullptr);
    }
    backing_.reset();
    std::error_code error;
    std::filesystem::remove(path_, error);
    pool_.SetColumnarPoolLimitForTest(columnar_limit_);
    ParallelTableScanTest::TearDown();
  }

  std::shared_ptr<Table> table_;
  std::shared_ptr<const TlcsFile> backing_;

 private:
  const std::string path_ = "cold-scan-" + RandomString() + ".tlcs";
  ProcessMemoryBudget& pool_ = ProcessMemoryBudget::Global();
  const size_t columnar_limit_ = pool_.ColumnarPoolLimit();
};

TEST_F(ParallelTableScanTest,
       PushedSubstringPreservesNullsWithSparseSelection) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto keys = RuntimeFilterBuilder::FromKeys({1, 7});
  const relational_detail::PushedScanProjection projection{
      .expressions = {ColumnValueExp("id"),
                      FunctionCallExp("substr", {ColumnValueExp("label"),
                                                 ConstantValueExp(Value(-2)),
                                                 ConstantValueExp(Value(1))})},
      .output_schema =
          Schema("projected", {Column("id", ValueType::kInt64),
                               Column("letter", ValueType::kVarChar)})};
  relational_detail::Relation result;
  Status error = Status::kSuccess;
  bool applied = false;
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t id = 0; id < kRows; id += 8) {
    expected.emplace_back(std::vector<Value>{Value(id + 1), Value("海")});
    expected.emplace_back(std::vector<Value>{Value(id + 7), Value()});
  }

  const bool scanned = relational_detail::TryParallelTableScan(
      context, *table.Value(), nullptr, keys.get(), ValueType::kInt64, 1, false,
      nullptr, schema_, nullptr, {}, &result, &error, nullptr, true,
      &projection, &applied);

  ASSERT_SUCCESS(error);
  ASSERT_TRUE(scanned);
  EXPECT_TRUE(applied);
  EXPECT_TRUE(result.HasColumnarOnly());
  ASSERT_SUCCESS(result.EnsureRowsMaterialized());
  EXPECT_EQ(result.rows, expected);
}

TEST_F(ParallelTableScanTest, PushedArithmeticSkipsRejectedOverflowRows) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto safe_keys = RuntimeFilterBuilder::FromKeys({0});
  const auto overflowing_keys = RuntimeFilterBuilder::FromKeys({7});
  const relational_detail::PushedScanProjection projection{
      .expressions = {BinaryExpressionExp(
          ColumnValueExp("k"), BinaryOperation::kAdd,
          ConstantValueExp(Value(std::numeric_limits<int64_t>::max())))},
      .output_schema =
          Schema("projected", {Column("total", ValueType::kInt64)})};
  const auto scan = [&](const RuntimeFilterGroup* keys,
                        relational_detail::Relation* output, Status* error) {
    return relational_detail::TryParallelTableScan(
        context, *table.Value(), nullptr, keys, ValueType::kInt64, 1, false,
        nullptr, schema_, nullptr, {}, output, error, nullptr, true,
        &projection, nullptr);
  };
  relational_detail::Relation safe;
  relational_detail::Relation overflowing;
  Status safe_error = Status::kSuccess;
  Status overflow_error = Status::kSuccess;

  const bool scanned = scan(safe_keys.get(), &safe, &safe_error);
  scan(overflowing_keys.get(), &overflowing, &overflow_error);

  ASSERT_TRUE(scanned);
  ASSERT_SUCCESS(safe_error);
  ASSERT_SUCCESS(safe.EnsureRowsMaterialized());
  EXPECT_EQ(safe.rows,
            std::vector<Row>(
                kRows / 8, Row({Value(std::numeric_limits<int64_t>::max())})));
  EXPECT_EQ(overflow_error.GetCode(), StatusCode::kIsInfinity);
}

TEST_F(ParallelTableScanTest, PushedProjectionPreservesNullsAndDeferredRows) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto keys = RuntimeFilterBuilder::FromKeys({1, 7});
  const auto id = ColumnValueExp("id");
  const auto key = ColumnValueExp("k");
  const auto category = ColumnValueExp("category");
  const auto score = ColumnValueExp("score");
  const auto label = ColumnValueExp("label");
  const auto padding = ColumnValueExp("padding");
  const auto coalesce = [](const Expression& value,
                           const Expression& fallback) {
    return FunctionCallExp("coalesce", {value, fallback});
  };
  const auto subtract = [](const Expression& left, const Expression& right) {
    return BinaryExpressionExp(left, BinaryOperation::kSubtract, right);
  };
  const relational_detail::PushedScanProjection projection{
      .expressions = {
          id, ConstantValueExp(Value("constant")),
          FunctionCallExp("substr", {padding, ConstantValueExp(Value(1)),
                                     ConstantValueExp(Value(3))}),
          BinaryExpressionExp(label, BinaryOperation::kEquals,
                              ConstantValueExp(Value("a海b"))),
          BinaryExpressionExp(score, BinaryOperation::kMultiply,
                              ConstantValueExp(Value(2.0))),
          coalesce(label, padding), coalesce(category, key),
          subtract(id, coalesce(category, ConstantValueExp(Value(-1)))),
          subtract(score, coalesce(score, ConstantValueExp(Value(0.25))))},
      .output_schema =
          Schema("projected", {Column("id", ValueType::kInt64),
                               Column("literal", ValueType::kVarChar),
                               Column("prefix", ValueType::kVarChar),
                               Column("matches", ValueType::kInt64),
                               Column("scaled", ValueType::kDouble),
                               Column("text", ValueType::kVarChar),
                               Column("filled", ValueType::kInt64),
                               Column("delta", ValueType::kInt64),
                               Column("zero", ValueType::kDouble)})};
  const Value fallback_label(std::string(1200, 'p'));
  const auto quotient =
      BinaryExpressionExp(id, BinaryOperation::kDivide, category);
  const auto ratio = BinaryExpressionExp(
      quotient, BinaryOperation::kGreaterThan, ConstantValueExp(Value(0)));
  const auto zero_key = relational_detail::TryCompileSimpleCompare(
      BinaryExpressionExp(key, BinaryOperation::kEquals,
                          ConstantValueExp(Value(0))),
      schema_);
  if (!zero_key.has_value()) {
    FAIL();
  }
  relational_detail::CompiledScanFilter disjunction;
  disjunction.disjunctive_branches.resize(2);
  disjunction.disjunctive_branches[0].residual.push_back(ratio);
  disjunction.disjunctive_branches[1].simple.push_back(*zero_key);
  struct ScanCase {
    const char* name;
    const RuntimeFilterGroup* keys;
    const relational_detail::CompiledScanFilter* filter;
  };
  const std::array cases{
      ScanCase{.name = "all", .keys = nullptr, .filter = nullptr},
      ScanCase{.name = "selected", .keys = keys.get(), .filter = nullptr},
      ScanCase{.name = "disjunction", .keys = nullptr, .filter = &disjunction}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.name);
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    bool applied = false;
    std::vector<Row> expected;
    for (int64_t i = 0; i < kRows; ++i) {
      const int64_t k = i % 8;
      if (test.keys != nullptr && k != 1 && k != 7) {
        continue;
      }
      const bool null_category = i % 13 == 0;
      if (test.filter != nullptr && null_category && k != 0) {
        continue;
      }
      const bool null_score = i % 11 == 0;
      expected.emplace_back(std::vector<Value>{
          Value(i), Value("constant"), Value("ppp"),
          k == 7 ? Value() : Value(k == 1),
          null_score ? Value() : Value(static_cast<double>(i % 12)),
          k == 7 ? fallback_label : Value(k == 1 ? "a海b" : "x雪y"),
          Value(null_category ? k : i % 16),
          Value(i - (null_category ? -1 : i % 16)),
          null_score ? Value() : Value(0.0)});
    }

    const bool scanned = relational_detail::TryParallelTableScan(
        context, *table.Value(), nullptr, test.keys, ValueType::kInt64, 1,
        test.filter != nullptr, test.filter, schema_, nullptr, {}, &result,
        &error, nullptr, true, &projection, &applied);

    ASSERT_TRUE(scanned);
    ASSERT_TRUE(applied);
    ASSERT_SUCCESS(error);
    ASSERT_TRUE(result.HasColumnarOnly());
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    std::ranges::sort(result.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(result.rows, expected);
  }
}

TEST_F(ParallelColdTlcsScanTest,
       ColdTlcsFiltersBeforeGatheringNullablePayload) {
  auto context = database_->BeginReadOnlyContext();
  context.stats_.insert_or_assign(
      "records", std::make_shared<TableStatistics>(
                     TableStatistics(schema_).ScaleToRows(65536)));
  const std::vector<slot_t> projection{0, 1, 2, 4, 5};
  const Schema projected("records", {schema_.GetColumn(0), schema_.GetColumn(1),
                                     schema_.GetColumn(2), schema_.GetColumn(4),
                                     schema_.GetColumn(5)});
  const auto primary = RuntimeFilterBuilder::FromKeys({1, 4, 7});
  const auto secondary = RuntimeFilterBuilder::FromKeys({4, 7});
  const auto filter_for = [&](const char* column, BinaryOperation op,
                              int64_t boundary) {
    auto filter = relational_detail::CompileScanFilter(
        {BinaryExpressionExp(ColumnValueExp(column), op,
                             ConstantValueExp(Value(boundary)))},
        projected);
    relational_detail::PrebuiltMembershipPredicate membership{};
    membership.column = 1;
    membership.domain_type = ValueType::kInt64;
    membership.runtime_filter = secondary;
    filter.prebuilt_membership.push_back(std::move(membership));
    return filter;
  };
  const auto scan = [&](const relational_detail::CompiledScanFilter& filter,
                        relational_detail::Relation* result, Status* error) {
    return relational_detail::TryParallelTableScan(
        context, *table_, &projection, primary.get(), ValueType::kInt64, 1,
        true, &filter, projected, nullptr, {}, result, error, nullptr, true);
  };
  using Op = BinaryOperation;
  struct FilterCase {
    Op op;
    int64_t boundary;
    bool (*selects)(int64_t, int64_t);
  };
  const std::array cases{
      FilterCase{.op = Op::kEquals,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a == b; }},
      FilterCase{.op = Op::kNotEquals,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a != b; }},
      FilterCase{.op = Op::kLessThan,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a < b; }},
      FilterCase{.op = Op::kLessThanEquals,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a <= b; }},
      FilterCase{.op = Op::kGreaterThan,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a > b; }},
      FilterCase{.op = Op::kGreaterThanEquals,
                 .boundary = 1204,
                 .selects = [](int64_t a, int64_t b) { return a >= b; }},
      FilterCase{.op = Op::kLessThan,
                 .boundary = 0,
                 .selects = [](int64_t a, int64_t b) { return a < b; }}};
  for (bool use_tlcs : {true, false}) {
    SCOPED_TRACE(use_tlcs);
    table_->SetBackingTLCSStore(use_tlcs ? backing_ : nullptr);
    ASSERT_EQ(GetOrBuildLSTableStore(context.txn_, *table_, true), nullptr);
    for (bool nullable : {false, true}) {
      SCOPED_TRACE(nullable);
      for (const auto& test : cases) {
        SCOPED_TRACE(static_cast<int>(test.op));
        const int64_t boundary =
            nullable && test.boundary != 0 ? 7 : test.boundary;
        SCOPED_TRACE(boundary);
        relational_detail::Relation selected;
        Status status = Status::kSuccess;
        std::vector<Row> expected;
        for (int64_t id = 0; id < kRows; ++id) {
          const bool null_category = id % 13 == 0;
          if ((id % 8 == 4 || id % 8 == 7) && (!nullable || !null_category) &&
              test.selects(nullable ? id % 16 : id, boundary)) {
            expected.emplace_back(std::vector<Value>{
                Value(id), Value(id % 8), id % 8 == 4 ? Value("x雪y") : Value(),
                id % 11 == 0 ? Value()
                             : Value(static_cast<double>(id % 12) * 0.5),
                null_category ? Value() : Value(id % 16)});
          }
        }

        const bool scanned =
            scan(filter_for(nullable ? "category" : "id", test.op, boundary),
                 &selected, &status);

        ASSERT_TRUE(scanned);
        ASSERT_SUCCESS(status);
        if (!expected.empty()) {
          ASSERT_TRUE(selected.HasColumnarOnly());
        }
        ASSERT_SUCCESS(selected.EnsureRowsMaterialized());
        std::ranges::sort(selected.rows, {},
                          [](const Row& row) { return row[0].AsInt64(); });
        EXPECT_EQ(selected.rows, expected);
      }
    }
  }
}

TEST_F(ParallelColdTlcsScanTest, ColdTlcsFiltersNullableRuntimeKeys) {
  auto context = database_->BeginReadOnlyContext();
  context.stats_.insert_or_assign(
      "records", std::make_shared<TableStatistics>(
                     TableStatistics(schema_).ScaleToRows(65536)));
  table_->SetBackingTLCSStore(backing_);
  ASSERT_EQ(GetOrBuildLSTableStore(context.txn_, *table_, true), nullptr);
  const std::vector<slot_t> projection{0, 3, 5};
  const Schema projected("records", {schema_.GetColumn(0), schema_.GetColumn(3),
                                     schema_.GetColumn(5)});
  const auto keys = RuntimeFilterBuilder::FromKeys({4, 15});
  const auto wide_keys =
      RuntimeFilterBuilder::FromKeys({4, 15, int64_t{1} << 42});
  ASSERT_NE(keys, nullptr);
  ASSERT_NE(wide_keys, nullptr);
  relational_detail::PrebuiltMembershipPredicate membership{};
  membership.column = 2;
  membership.domain_type = ValueType::kInt64;
  membership.runtime_filter = keys;
  relational_detail::CompiledScanFilter secondary;
  secondary.prebuilt_membership.push_back(std::move(membership));
  const Value padding(std::string(1200, 'p'));
  struct ScanCase {
    const RuntimeFilterGroup* keys;
    const relational_detail::CompiledScanFilter* filter;
  };
  const std::array cases{ScanCase{.keys = nullptr, .filter = &secondary},
                         ScanCase{.keys = keys.get(), .filter = nullptr},
                         ScanCase{.keys = wide_keys.get(), .filter = nullptr}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.keys != nullptr);
    SCOPED_TRACE(test.filter != nullptr);
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    std::vector<Row> expected;
    for (int64_t id = 0; id < kRows; ++id) {
      const bool is_null = id % 13 == 0;
      const int64_t category = id % 16;
      if (is_null || (category != 4 && category != 15)) {
        continue;
      }
      expected.emplace_back(
          std::vector<Value>{Value(id), padding, Value(category)});
    }

    const bool scanned = relational_detail::TryParallelTableScan(
        context, *table_, &projection, test.keys, ValueType::kInt64,
        test.keys != nullptr ? std::optional<slot_t>{5} : std::nullopt,
        test.filter != nullptr, test.filter, projected, nullptr, {}, &result,
        &error, nullptr, true);

    ASSERT_TRUE(scanned);
    ASSERT_SUCCESS(error);
    ASSERT_TRUE(result.HasColumnarOnly());
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    std::ranges::sort(result.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(result.rows, expected);
  }
}

TEST_F(ParallelTableScanTest,
       DisjunctiveFiltersPreserveNullBranchWithReorderedProjection) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{2, 0, 1};
  const Schema projected(
      "projected",
      {schema_.GetColumn(2), schema_.GetColumn(0), schema_.GetColumn(1)});
  const auto id = ColumnValueExp("id");
  const auto k = ColumnValueExp("k");
  const auto label = ColumnValueExp("label");
  const auto both = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  const auto compare = [](Expression a, BinaryOperation op,
                          const Value& value) {
    return BinaryExpressionExp(std::move(a), op, ConstantValueExp(value));
  };
  const auto early =
      both(compare(id, BinaryOperation::kLessThan, Value(80)),
           compare(label, BinaryOperation::kEquals, Value("a海b")));
  const auto late =
      both(compare(id, BinaryOperation::kGreaterThanEquals, Value(kRows - 80)),
           UnaryExpressionExp(label, UnaryOperation::kIsNull));
  const auto filter = relational_detail::CompileScanFilter(
      {BinaryExpressionExp(early, BinaryOperation::kOr, late),
       BinaryExpressionExp(id, BinaryOperation::kNotEquals, k)},
      projected);
  const auto keys = RuntimeFilterBuilder::FromKeys({1, 7});
  relational_detail::Relation result;
  Status error = Status::kSuccess;
  std::vector<Row> expected;
  for (int64_t i = 9; i < 80; i += 8) {
    expected.emplace_back(
        std::vector<Value>{Value("a海b"), Value(i), Value(1)});
  }
  for (int64_t i = kRows - 73; i < kRows; i += 8) {
    expected.emplace_back(std::vector<Value>{Value(), Value(i), Value(7)});
  }

  const bool scanned = relational_detail::TryParallelTableScan(
      context, *table.Value(), &projection, keys.get(), ValueType::kInt64, 1,
      true, &filter, projected, nullptr, {}, &result, &error, nullptr, true);

  ASSERT_TRUE(scanned);
  ASSERT_SUCCESS(error);
  ASSERT_SUCCESS(result.EnsureRowsMaterialized());
  EXPECT_EQ(result.rows, expected);
}

TEST_F(ParallelTableScanTest, NarrowDictionaryOrPreservesNullAndLikeMatches) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true);
  ASSERT_NE(store, nullptr);
  ASSERT_TRUE(store->dictionaries[2].active);
  const std::vector<slot_t> projection{0, 2};
  const Schema projected("records",
                         {schema_.GetColumn(0), schema_.GetColumn(2)});
  const auto label = ColumnValueExp("label");
  const auto is_null = UnaryExpressionExp(label, UnaryOperation::kIsNull);
  for (bool negated : {false, true}) {
    SCOPED_TRACE(negated);
    const auto pattern = relational_detail::TryCompileSimpleCompare(
        BinaryExpressionExp(
            label, negated ? BinaryOperation::kNotLike : BinaryOperation::kLike,
            ConstantValueExp(Value("a%"))),
        projected);
    if (!pattern.has_value()) {
      FAIL();
    }
    relational_detail::CompiledScanFilter filter;
    filter.disjunctive_branches.resize(2);
    filter.disjunctive_branches[0].residual.push_back(is_null);
    filter.disjunctive_branches[1].simple.push_back(*pattern);
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    std::vector<Row> expected;
    for (int64_t id = 0; id < kRows; ++id) {
      const int64_t key = id % 8;
      if (key == 7 || (key == 1) != negated) {
        expected.emplace_back(std::vector<Value>{
            Value(id), key == 7 ? Value() : Value(key == 1 ? "a海b" : "x雪y")});
      }
    }

    const bool scanned = relational_detail::TryParallelTableScan(
        context, *table.Value(), &projection, nullptr, ValueType::kNull,
        std::nullopt, true, &filter, projected, nullptr, {}, &result, &error,
        nullptr, true);

    ASSERT_TRUE(scanned);
    ASSERT_SUCCESS(error);
    ASSERT_TRUE(result.HasColumnarOnly());
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    std::ranges::sort(result.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(result.rows, expected);
  }
}

TEST_F(ParallelTableScanTest, DisjunctivePrebuiltExistsPreservesNullSemantics) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{5, 0, 1};
  const Schema projected(
      "projected",
      {schema_.GetColumn(5), schema_.GetColumn(0), schema_.GetColumn(1)});
  const auto packed = std::make_shared<relational_detail::FlatIntSet>();
  packed->Reserve(2);
  packed->Insert((int64_t{4} << 32) | 4);
  packed->Insert((int64_t{7} << 32) | 15);
  const auto witnesses = std::make_shared<
      relational_detail::FlatIntKeyMap<std::pair<int64_t, int64_t>>>();
  *witnesses->TryEmplace(4) = {4, 12};
  *witnesses->TryEmplace(7) = {15, 15};
  relational_detail::PrebuiltMembershipPredicate pair_predicate{};
  pair_predicate.column = 2;
  pair_predicate.domain_type = ValueType::kInt64;
  pair_predicate.existence = true;
  auto witness_predicate = pair_predicate;
  pair_predicate.values = packed;
  pair_predicate.packed_pair_col2 = 0;
  pair_predicate.packed_pair_type2 = ValueType::kInt64;
  witness_predicate.distinct_witness_minmax = witnesses;
  witness_predicate.witness_column = 0;
  witness_predicate.witness_type = ValueType::kInt64;
  const auto fallback = relational_detail::TryCompileSimpleCompare(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))),
      projected);
  if (!fallback.has_value()) {
    FAIL();
  }
  const auto bounded = relational_detail::CompileScanFilter(
      {BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kLessThan,
                           ConstantValueExp(Value(256)))},
      projected);
  for (auto predicate : {pair_predicate, witness_predicate}) {
    const bool tests_pairs = predicate.packed_pair_col2.has_value();
    SCOPED_TRACE(tests_pairs);
    for (bool negated : {false, true}) {
      SCOPED_TRACE(negated);
      predicate.negated = negated;
      auto filter = bounded;
      filter.disjunctive_branches.resize(2);
      filter.disjunctive_branches[0].prebuilt_membership.push_back(predicate);
      filter.disjunctive_branches[1].simple.push_back(*fallback);
      relational_detail::Relation result;
      Status error = Status::kSuccess;
      std::vector<Row> expected;
      for (int64_t id = 0; id < 256; ++id) {
        const int64_t key = id % 8;
        const int64_t category = id % 16;
        const bool is_null = id % 13 == 0;
        const bool matches =
            !is_null && (tests_pairs ? category == 4 || category == 15
                                     : key == 4 || category == 7);
        if (id == 2 || matches != negated) {
          expected.emplace_back(std::vector<Value>{
              is_null ? Value() : Value(category), Value(id), Value(key)});
        }
      }

      const bool scanned = relational_detail::TryParallelTableScan(
          context, *table.Value(), &projection, nullptr, ValueType::kInt64,
          std::nullopt, true, &filter, projected, nullptr, {}, &result, &error,
          nullptr, true);

      ASSERT_TRUE(scanned);
      ASSERT_SUCCESS(error);
      ASSERT_SUCCESS(result.EnsureRowsMaterialized());
      std::ranges::sort(result.rows, {},
                        [](const Row& row) { return row[1].AsInt64(); });
      EXPECT_EQ(result.rows, expected);
    }
  }
}

class ParallelWideColumnScanTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto created = Database::Create("parallel-wide-scan-" + RandomString());
    ASSERT_TRUE(created.HasValue()) << created.GetStatus();
    database_ = created.MoveValue();
    {
      auto writer = database_->BeginContext();
      auto table = database_->CreateTable(writer, schema_);
      ASSERT_TRUE(table.HasValue()) << table.GetStatus();
      for (int64_t id = 0; id < kRows; ++id) {
        ASSERT_SUCCESS(
            table.Value().Insert(writer.txn_, InputRow(id)).GetStatus());
      }
      ASSERT_SUCCESS(writer.PreCommit());
    }
  }

  void TearDown() override {
    if (database_) {
      database_->DeleteAll();
    }
  }

  static Row InputRow(int64_t id) {
    const int64_t code = id % 512;
    const int64_t phase = (id / 1500) % 3;
    const int64_t offset =
        phase == 0 ? -10000 : (phase == 1 ? 10000 : (id % 3) - 1);
    return Row({Value(id), Value(id % 7),
                id % 17 == 0 ? Value()
                             : Value((code < 256 ? "go-" : "stop-") +
                                     std::to_string(code)),
                id % 11 == 0 ? Value() : Value(static_cast<double>(id) * 0.5),
                Value(static_cast<double>(id + (id % 3) - 1) * 0.5),
                Value(id * 10), Value((id * 10) + offset)});
  }

  static constexpr int64_t kRows = 17000;
  const Schema schema_{
      "wide_records",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("tag", ValueType::kVarChar), Column("score", ValueType::kDouble),
       Column("peer", ValueType::kDouble), Column("balance", ValueType::kInt64),
       Column("reference", ValueType::kInt64)}};
  std::unique_ptr<Database> database_;
};

TEST_F(ParallelWideColumnScanTest,
       WideDictionaryFiltersPreserveNullAndOverlappingBranches) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("wide_records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto store = GetOrBuildLSTableStore(context.txn_, *table.Value(), true);
  ASSERT_NE(store, nullptr);
  ASSERT_NE(store->dictionaries[2].wide_code_bytes, 0);
  const auto tag = ColumnValueExp("tag");
  const auto key = ColumnValueExp("k");
  const auto binary = [](const Expression& left, BinaryOperation op,
                         const Expression& right) {
    return BinaryExpressionExp(left, op, right);
  };
  using Op = BinaryOperation;
  const auto go = binary(tag, Op::kLike, ConstantValueExp(Value("go-%")));
  const auto not_stop =
      binary(tag, Op::kNotLike, ConstantValueExp(Value("stop-%")));
  const auto key_one = binary(key, Op::kEquals, ConstantValueExp(Value(1)));
  const auto tag_null = UnaryExpressionExp(tag, UnaryOperation::kIsNull);
  const auto prefix = std::make_shared<InExpression>(
      FunctionCallExp("substr", {tag, ConstantValueExp(Value(1)),
                                 ConstantValueExp(Value(4))}),
      std::vector<Expression>{ConstantValueExp(Value("go-1")),
                              ConstantValueExp(Value("stop"))});
  const auto members =
      std::make_shared<relational_detail::MembershipStringSet>();
  members->insert("go-12");
  members->insert("stop-370");
  relational_detail::PrebuiltMembershipPredicate member{};
  member.column = 2;
  member.domain_type = ValueType::kVarChar;
  member.string_values = members;
  struct FilterCase {
    std::vector<Expression> predicates;
    bool prebuilt;
    bool (*matches)(int64_t);
  };
  const std::array cases{
      FilterCase{
          .predicates = {go}, .prebuilt = false, .matches = [](int64_t id) {
            return id % 17 != 0 && id % 512 < 256;
          }},
      FilterCase{
          .predicates = {prefix}, .prebuilt = false, .matches = [](int64_t id) {
            const int64_t code = id % 512;
            return id % 17 != 0 &&
                   (code == 1 || (code >= 10 && code <= 19) ||
                    (code >= 100 && code <= 199) || code >= 256);
          }},
      FilterCase{
          .predicates = {binary(tag_null, Op::kOr, not_stop)},
          .prebuilt = false,
          .matches = [](int64_t id) { return id % 17 == 0 || id % 512 < 256; }},
      FilterCase{
          .predicates = {binary(binary(go, Op::kAnd, key_one), Op::kOr,
                                binary(prefix, Op::kAnd, key_one))},
          .prebuilt = false,
          .matches = [](int64_t id) { return id % 17 != 0 && id % 7 == 1; }},
      FilterCase{.predicates = {}, .prebuilt = true, .matches = [](int64_t id) {
                   return id % 17 != 0 && (id % 512 == 12 || id % 512 == 370);
                 }}};
  for (const auto& test : cases) {
    auto filter =
        relational_detail::CompileScanFilter(test.predicates, schema_);
    if (test.prebuilt) {
      filter.prebuilt_membership.push_back(member);
    }
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    std::vector<Row> expected;
    for (int64_t id = 0; id < kRows; ++id) {
      if (test.matches(id)) {
        expected.push_back(InputRow(id));
      }
    }

    const bool scanned = relational_detail::TryParallelTableScan(
        context, *table.Value(), nullptr, nullptr, ValueType::kNull,
        std::nullopt, true, &filter, schema_, nullptr, {}, &result, &error,
        nullptr, true);

    ASSERT_TRUE(scanned);
    ASSERT_SUCCESS(error);
    ASSERT_TRUE(result.HasColumnarOnly());
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    std::ranges::sort(result.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(result.rows, expected);
  }
}

TEST_F(ParallelWideColumnScanTest,
       DoubleZoneComparisonsPreserveBoundaryAndNullSemantics) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("wide_records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const auto score = ColumnValueExp("score");
  using Op = BinaryOperation;
  struct FilterCase {
    Op op;
    bool (*matches)(double, double);
  };
  const std::array cases{
      FilterCase{.op = Op::kEquals,
                 .matches = [](double a, double b) { return a == b; }},
      FilterCase{.op = Op::kNotEquals,
                 .matches = [](double a, double b) { return a != b; }},
      FilterCase{.op = Op::kLessThan,
                 .matches = [](double a, double b) { return a < b; }},
      FilterCase{.op = Op::kLessThanEquals,
                 .matches = [](double a, double b) { return a <= b; }},
      FilterCase{.op = Op::kGreaterThan,
                 .matches = [](double a, double b) { return a > b; }},
      FilterCase{.op = Op::kGreaterThanEquals,
                 .matches = [](double a, double b) { return a >= b; }}};
  constexpr double boundary = 1555.0;
  for (const auto& test : cases) {
    SCOPED_TRACE(static_cast<int>(test.op));
    for (bool compare_column : {false, true}) {
      SCOPED_TRACE(compare_column);
      const auto other = compare_column ? ColumnValueExp("peer")
                                        : ConstantValueExp(Value(boundary));
      const auto filter = relational_detail::CompileScanFilter(
          {BinaryExpressionExp(score, test.op, other)}, schema_);
      relational_detail::Relation result;
      Status error = Status::kSuccess;
      std::vector<Row> expected;
      for (int64_t id = 0; id < kRows; ++id) {
        const auto value = static_cast<double>(id) * 0.5;
        const auto peer = static_cast<double>(id + (id % 3) - 1) * 0.5;
        if (id % 11 != 0 &&
            test.matches(value, compare_column ? peer : boundary)) {
          expected.push_back(InputRow(id));
        }
      }

      const bool scanned = relational_detail::TryParallelTableScan(
          context, *table.Value(), nullptr, nullptr, ValueType::kNull,
          std::nullopt, true, &filter, schema_, nullptr, {}, &result, &error,
          nullptr, true);

      ASSERT_TRUE(scanned);
      ASSERT_SUCCESS(error);
      ASSERT_SUCCESS(result.EnsureRowsMaterialized());
      std::ranges::sort(result.rows, {},
                        [](const Row& row) { return row[0].AsInt64(); });
      EXPECT_EQ(result.rows, expected);
    }
  }
}

TEST_F(ParallelWideColumnScanTest, IntegerColumnComparisonsRefineRangeMatches) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("wide_records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  const std::vector<slot_t> projection{0, 5, 6};
  const Schema projected(
      "balances",
      {schema_.GetColumn(0), schema_.GetColumn(5), schema_.GetColumn(6)});
  const auto id = ColumnValueExp("id");
  const auto balance = ColumnValueExp("balance");
  const auto reference = ColumnValueExp("reference");
  using Op = BinaryOperation;
  struct FilterCase {
    Op op;
    bool (*matches)(int64_t, int64_t);
  };
  const std::array cases{
      FilterCase{.op = Op::kEquals,
                 .matches = [](int64_t a, int64_t b) { return a == b; }},
      FilterCase{.op = Op::kNotEquals,
                 .matches = [](int64_t a, int64_t b) { return a != b; }},
      FilterCase{.op = Op::kLessThan,
                 .matches = [](int64_t a, int64_t b) { return a < b; }},
      FilterCase{.op = Op::kLessThanEquals,
                 .matches = [](int64_t a, int64_t b) { return a <= b; }},
      FilterCase{.op = Op::kGreaterThan,
                 .matches = [](int64_t a, int64_t b) { return a > b; }},
      FilterCase{.op = Op::kGreaterThanEquals,
                 .matches = [](int64_t a, int64_t b) { return a >= b; }}};
  for (const auto& test : cases) {
    SCOPED_TRACE(static_cast<int>(test.op));
    for (bool bounded : {false, true}) {
      SCOPED_TRACE(bounded);
      const int64_t start = bounded ? 3300 : 0;
      const int64_t end = bounded ? 3315 : kRows;
      const auto filter = relational_detail::CompileScanFilter(
          {BinaryExpressionExp(balance, test.op, reference),
           BinaryExpressionExp(id, Op::kGreaterThanEquals,
                               ConstantValueExp(Value(start))),
           BinaryExpressionExp(id, Op::kLessThan,
                               ConstantValueExp(Value(end)))},
          projected);
      relational_detail::Relation result;
      Status error = Status::kSuccess;
      std::vector<Row> expected;
      for (int64_t i = start; i < end; ++i) {
        const Row input = InputRow(i);
        if (test.matches(input[5].AsInt64(), input[6].AsInt64())) {
          expected.emplace_back(
              std::vector<Value>{input[0], input[5], input[6]});
        }
      }

      const bool scanned = relational_detail::TryParallelTableScan(
          context, *table.Value(), &projection, nullptr, ValueType::kNull,
          std::nullopt, true, &filter, projected, nullptr, {}, &result, &error,
          nullptr, true);

      ASSERT_TRUE(scanned);
      ASSERT_SUCCESS(error);
      ASSERT_SUCCESS(result.EnsureRowsMaterialized());
      std::ranges::sort(result.rows, {},
                        [](const Row& row) { return row[0].AsInt64(); });
      EXPECT_EQ(result.rows, expected);
    }
  }
}

TEST_F(ParallelWideColumnScanTest, RowOutputMergesLargeWorkerShards) {
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("wide_records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  std::atomic<size_t> active{0};
  const ScopedQueryParallelismBudget workers(&active, 2);
  relational_detail::Relation result;
  Status error = Status::kSuccess;
  std::vector<Row> expected;
  expected.reserve(kRows);
  for (int64_t id = 0; id < kRows; ++id) {
    expected.push_back(InputRow(id));
  }

  const bool scanned = relational_detail::TryParallelTableScan(
      context, *table.Value(), nullptr, nullptr, ValueType::kNull, std::nullopt,
      false, nullptr, schema_, nullptr, {}, &result, &error, nullptr, false);

  ASSERT_TRUE(scanned);
  ASSERT_SUCCESS(error);
  std::ranges::sort(result.rows, {},
                    [](const Row& row) { return row[0].AsInt64(); });
  EXPECT_EQ(result.rows, expected);
}

enum class PackedExistsStorage { kHeap, kTlcs };

class ParallelPackedExistsTest
    : public ParallelTableScanTest,
      public ::testing::WithParamInterface<PackedExistsStorage> {
 protected:
  void SetUp() override {
    if (GetParam() == PackedExistsStorage::kTlcs) {
      ParallelTableScanTest::SetUp();
    } else {
      BuildRecords();
    }
  }
};

TEST_P(ParallelPackedExistsTest, MatchesBothKeysAndRejectsNull) {
  auto& pool = ProcessMemoryBudget::Global();
  struct RestoreColumnarLimit {
    ProcessMemoryBudget& pool;
    size_t limit;
    RestoreColumnarLimit(ProcessMemoryBudget& p, size_t l)
        : pool(p), limit(l) {}
    RestoreColumnarLimit(const RestoreColumnarLimit&) = delete;
    RestoreColumnarLimit& operator=(const RestoreColumnarLimit&) = delete;
    RestoreColumnarLimit(RestoreColumnarLimit&&) = delete;
    RestoreColumnarLimit& operator=(RestoreColumnarLimit&&) = delete;
    ~RestoreColumnarLimit() { pool.SetColumnarPoolLimitForTest(limit); }
  } restore(pool, pool.ColumnarPoolLimit());
  const bool use_tlcs = GetParam() == PackedExistsStorage::kTlcs;
  if (!use_tlcs) {
    pool.SetColumnarPoolLimitForTest(1);
  }
  auto context = database_->BeginReadOnlyContext();
  const auto table = context.GetTable("records");
  ASSERT_TRUE(table.HasValue()) << table.GetStatus();
  ASSERT_EQ(
      GetOrBuildLSTableStore(context.txn_, *table.Value(), true) != nullptr,
      use_tlcs);
  context.stats_.insert_or_assign(
      "records", std::make_shared<TableStatistics>(
                     TableStatistics(schema_).ScaleToRows(65536)));
  const std::vector<slot_t> projection{0, 1, 5};
  const Schema projected(
      "projected",
      {schema_.GetColumn(0), schema_.GetColumn(1), schema_.GetColumn(5)});
  auto keys = std::make_shared<relational_detail::FlatIntSet>();
  keys->Reserve(2);
  keys->Insert((int64_t{4} << 32) | 4);
  keys->Insert((int64_t{7} << 32) | 15);
  const auto bounded = relational_detail::CompileScanFilter(
      {BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kLessThan,
                           ConstantValueExp(Value(64)))},
      projected);
  const std::array matching_ids{4, 15, 20, 31, 36, 47, 63};
  for (bool negated : {false, true}) {
    SCOPED_TRACE(negated);
    auto filter = bounded;
    relational_detail::PrebuiltMembershipPredicate predicate{};
    predicate.column = 1;
    predicate.negated = negated;
    predicate.domain_type = ValueType::kInt64;
    predicate.values = keys;
    predicate.existence = true;
    predicate.packed_pair_col2 = 2;
    predicate.packed_pair_type2 = ValueType::kInt64;
    filter.prebuilt_membership.push_back(std::move(predicate));
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    std::vector<Row> expected;
    for (int64_t id = 0; id < 64; ++id) {
      const bool matches = std::ranges::binary_search(matching_ids, id);
      if (matches != negated) {
        expected.emplace_back(std::vector<Value>{
            Value(id), Value(id % 8), id % 13 == 0 ? Value() : Value(id % 16)});
      }
    }

    const bool scanned = relational_detail::TryParallelTableScan(
        context, *table.Value(), &projection, nullptr, ValueType::kInt64,
        std::nullopt, true, &filter, projected, nullptr, {}, &result, &error,
        nullptr, true);

    ASSERT_TRUE(scanned);
    ASSERT_SUCCESS(error);
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    std::ranges::sort(result.rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
    EXPECT_EQ(result.rows, expected);
  }
}

INSTANTIATE_TEST_SUITE_P(
    Storage, ParallelPackedExistsTest,
    ::testing::Values(PackedExistsStorage::kHeap, PackedExistsStorage::kTlcs),
    [](const ::testing::TestParamInfo<PackedExistsStorage>& test_case) {
      return test_case.param == PackedExistsStorage::kTlcs ? "Tlcs" : "Heap";
    });

TEST(ParallelRowMorselTest, FilteredProjectionReadsEachSnapshotsVersion) {
  const Schema schema("records", {Column("id", ValueType::kInt64),
                                  Column("k", ValueType::kInt64),
                                  Column("score", ValueType::kDouble),
                                  Column("label", ValueType::kVarChar)});
  auto created = Database::Create("parallel-row-morsel-" + RandomString());
  ASSERT_TRUE(created.HasValue()) << created.GetStatus();
  auto database = created.MoveValue();
  const Value label(std::string(1536, 'x'));
  const std::vector<slot_t> projection{0, 2, 3};
  const Schema projected("records", {schema.GetColumn(0), schema.GetColumn(2),
                                     schema.GetColumn(3)});
  RowPosition updated;
  std::vector<Row> expected;
  {
    auto writer = database->BeginContext();
    auto table = database->CreateTable(writer, schema);
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    for (int64_t i = 0; i < 2048; ++i) {
      const Value score =
          i % 9 == 0 ? Value() : Value(static_cast<double>(i % 8));
      auto inserted = table.Value().Insert(
          writer.txn_, Row({Value(i), Value(i % 5), score, label}));
      ASSERT_TRUE(inserted.HasValue()) << inserted.GetStatus();
      if (i == 1) {
        updated = inserted.Value();
      }
      if (i % 5 == 1 && i % 9 != 0 && i % 8 > 3) {
        expected.emplace_back(std::vector<Value>{Value(i), score, label});
      }
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto before = database->BeginReadOnlyContext();
  {
    auto writer = database->BeginContext();
    const auto table = writer.GetTable("records");
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    ASSERT_SUCCESS(table.Value()
                       ->Update(writer.txn_, updated,
                                Row({Value(1), Value(1), Value(8.5), Value()}))
                       .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
  }
  auto after = database->BeginReadOnlyContext();
  const auto filter = relational_detail::CompileScanFilter(
      {BinaryExpressionExp(ColumnValueExp("score"),
                           BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(3.0)))},
      projected);
  const auto keys = RuntimeFilterBuilder::FromKeys({1});
  auto stats = std::make_shared<TableStatistics>(
      TableStatistics(schema).ScaleToRows(32768));
  before.stats_.insert_or_assign("records", stats);
  after.stats_.insert_or_assign("records", stats);
  const auto scan = [&](TransactionContext& context, auto* rows) {
    const auto table = context.GetTable("records");
    ASSERT_TRUE(table.HasValue()) << table.GetStatus();
    relational_detail::Relation result;
    Status error = Status::kSuccess;
    ASSERT_TRUE(relational_detail::TryParallelTableScan(
        context, *table.Value(), &projection, keys.get(), ValueType::kInt64, 1,
        true, &filter, projected, nullptr, {}, &result, &error, nullptr, true));
    ASSERT_SUCCESS(error);
    ASSERT_TRUE(result.HasColumnarOnly());
    ASSERT_SUCCESS(result.EnsureRowsMaterialized());
    *rows = std::move(result.rows);
    std::ranges::sort(*rows, {},
                      [](const Row& row) { return row[0].AsInt64(); });
  };
  std::atomic<size_t> active{0};
  ScopedQueryParallelismBudget budget(&active, 2);
  std::vector<Row> old_rows;
  std::vector<Row> new_rows;
  auto expected_after = expected;
  expected_after.insert(expected_after.begin(),
                        Row({Value(1), Value(8.5), Value()}));

  ASSERT_NO_FATAL_FAILURE(scan(before, &old_rows));
  ASSERT_NO_FATAL_FAILURE(scan(after, &new_rows));

  EXPECT_EQ(old_rows, expected);
  EXPECT_EQ(new_rows, expected_after);
}

// This binary covers ParallelAggregationExecutor directly: one independent
// per-worker state plus a deterministic merge.  The merge contract that matters
// is that DISTINCT sets are merged by VALUE, so duplicates spanning morsels
// stay correct for every team size -- exactly the path a per-shard "count of
// partial counts" shortcut would break.
class NumberSource final : public ExecutorBase {
 public:
  explicit NumberSource(size_t rows) : rows_(rows) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    while (idx_ < rows_ && destination->Size() < max_rows) {
      destination->Append(
          Row(std::vector<Value>{Value(static_cast<int64_t>(idx_ % 7)),
                                 Value(static_cast<double>(idx_ % 64))}));
      ++idx_;
    }
    return destination->Size();
  }
  void Dump(std::ostream& o, int /*indent*/) const override { o << "numbers"; }

 private:
  size_t rows_;
  size_t idx_{0};
};

std::vector<NamedExpression> Aggregates() {
  const Expression k = ColumnValueExp("k");
  const Expression v = ColumnValueExp("v");
  return {
      {"total", AggregateExpressionExp(AggregationType::kCount, nullptr)},
      {"sum_k", AggregateExpressionExp(AggregationType::kSum, k)},
      {"ndv_k", AggregateExpressionExp(AggregationType::kCount, k,
                                       /*distinct=*/true)},
      {"sum_distinct_v", AggregateExpressionExp(AggregationType::kSum, v,
                                                /*distinct=*/true)},
  };
}

// 2048 rows over k in {0..6} and v in {0.0..63.0}: every DISTINCT set
// spans all 2048 rows, so any team size must still deduplicate globally.
TEST(ParallelExecCoverageTest, DistinctAndSumMergesAreTeamSizeInvariant) {
  Schema schema("nums", {Column("k", ValueType::kInt64),
                         Column("v", ValueType::kDouble)});
  constexpr size_t kRows = 2048;
  // sum over i%7 for 2048 rows: 2048 = 292*7 + 4 remaining rows
  int64_t expected_sum_k = 0;
  for (size_t i = 0; i < kRows; ++i) {
    expected_sum_k += static_cast<int64_t>(i % 7);
  }
  double expected_sum_distinct_v = 0.0;
  for (size_t d = 0; d < 64; ++d) {
    expected_sum_distinct_v += static_cast<double>(d);
  }

  QueryMemoryCharge unrelated_reservation(static_cast<size_t>(1024 * 1024));
  const size_t expected_charge = QueryMemoryBudget::Global().Used();
  for (const size_t workers : {size_t{1}, size_t{4}, size_t{16}}) {
    ParallelAggregationExecutor executor(std::make_shared<NumberSource>(kRows),
                                         schema, Aggregates(), workers);
    Row out;
    ASSERT_TRUE(executor.Next(&out, nullptr)) << "workers=" << workers;
    ASSERT_EQ(out.values_.size(), 4U);
    EXPECT_EQ(out.values_[0], Value(static_cast<int64_t>(kRows)))
        << "workers=" << workers;
    EXPECT_EQ(out.values_[1], Value(expected_sum_k)) << "workers=" << workers;
    EXPECT_EQ(out.values_[2], Value(int64_t{7})) << "workers=" << workers;
    EXPECT_DOUBLE_EQ(out.values_[3].value.double_value, expected_sum_distinct_v)
        << "workers=" << workers;
    EXPECT_FALSE(executor.Next(&out, nullptr));
    EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
    EXPECT_EQ(QueryMemoryBudget::Global().Used(), expected_charge)
        << "workers=" << workers;
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldPreservesNullableAveragesAndExtrema) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const auto id = ColumnValueExp("id");
  const auto category = ColumnValueExp("category");
  const auto score = ColumnValueExp("score");
  const auto squared =
      BinaryExpressionExp(score, BinaryOperation::kMultiply, score);
  const std::vector<NamedExpression> aggregates{
      {"rows", AggregateExpressionExp(AggregationType::kCount, nullptr)},
      {"nonnull", AggregateExpressionExp(AggregationType::kCount, category)},
      {"avg_id", AggregateExpressionExp(AggregationType::kAvg, id)},
      {"avg_category", AggregateExpressionExp(AggregationType::kAvg, category)},
      {"avg_score", AggregateExpressionExp(AggregationType::kAvg, score)},
      {"avg_squared", AggregateExpressionExp(AggregationType::kAvg, squared)},
      {"min_squared", AggregateExpressionExp(AggregationType::kMin, squared)},
      {"max_squared", AggregateExpressionExp(AggregationType::kMax, squared)}};

  for (const int64_t start : {int64_t{0}, int64_t{123}, kRows}) {
    SCOPED_TRACE(start);
    const std::vector<IntegerPeekCompare> peeks =
        start == 0 ? std::vector<IntegerPeekCompare>{}
                   : std::vector<IntegerPeekCompare>{
                         {.column = 0,
                          .op = BinaryOperation::kGreaterThanEquals,
                          .constant = start}};
    auto scan = std::make_shared<ParallelScan>(reader.txn_, table, 4, 8,
                                               std::nullopt, peeks);
    ParallelAggregationExecutor executor(scan, schema_, aggregates, 4);
    int64_t category_count = 0;
    int64_t score_count = 0;
    double category_total = 0;
    double score_total = 0;
    double squared_total = 0;
    for (int64_t i = start; i < kRows; ++i) {
      if (i % 13 != 0) {
        category_total += static_cast<double>(i % 16);
        ++category_count;
      }
      if (i % 11 != 0) {
        const double value = static_cast<double>(i % 12) * 0.5;
        score_total += value;
        squared_total += value * value;
        ++score_count;
      }
    }
    Row result;
    Row extra;

    const bool emitted = executor.Next(&result, nullptr);
    const bool emitted_more = executor.Next(&extra, nullptr);

    ASSERT_TRUE(emitted);
    EXPECT_FALSE(emitted_more);
    EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
    EXPECT_TRUE(scan->WasTypedFolded());
    ASSERT_EQ(result.Count(), aggregates.size());
    EXPECT_EQ(result[0], Value(kRows - start));
    EXPECT_EQ(result[1], Value(category_count));
    if (start == kRows) {
      for (size_t i = 2; i < result.Count(); ++i) {
        EXPECT_TRUE(result[i].IsNull()) << i;
      }
      continue;
    }
    EXPECT_DOUBLE_EQ(result[2].AsDouble(),
                     static_cast<double>(start + kRows - 1) / 2);
    EXPECT_DOUBLE_EQ(result[3].AsDouble(),
                     category_total / static_cast<double>(category_count));
    EXPECT_DOUBLE_EQ(result[4].AsDouble(),
                     score_total / static_cast<double>(score_count));
    EXPECT_DOUBLE_EQ(result[5].AsDouble(),
                     squared_total / static_cast<double>(score_count));
    EXPECT_EQ(result[6], Value(0.0));
    EXPECT_EQ(result[7], Value(30.25));
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldComparisonsMatchRowEvaluator) {
  using Op = BinaryOperation;
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const std::array comparison_ops{Op::kEquals,      Op::kNotEquals,
                                  Op::kLessThan,    Op::kLessThanEquals,
                                  Op::kGreaterThan, Op::kGreaterThanEquals};
  struct Domain {
    const char* name{};
    std::array<Value, 3> targets;
  };
  const std::array domains{
      Domain{.name = "k", .targets = {Value(-1), Value(3), Value(8)}},
      Domain{.name = "score", .targets = {Value(-1.0), Value(2.5), Value(6.0)}},
      Domain{.name = "label",
             .targets = {Value("a"), Value("a海b"), Value("z")}},
  };
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (int64_t id = 0; id < kRows; ++id) {
    const int64_t key = id % 8;
    const Value label = key == 7 ? Value() : Value(key == 1 ? "a海b" : "x雪y");
    const Value score =
        id % 11 == 0 ? Value() : Value(static_cast<double>(id % 12) * 0.5);
    rows.push_back(
        Row({Value(id), Value(key), label, Value(), score, Value()}));
  }
  const ScopedEnvVar disable_kleene("TINYLAMB_DISABLE_BLOCK_KLEENE", "1");

  for (const auto& [name, targets] : domains) {
    for (const auto op : comparison_ops) {
      for (const Value& target : targets) {
        const auto predicate = BinaryExpressionExp(ColumnValueExp(name), op,
                                                   ConstantValueExp(target));
        SCOPED_TRACE(predicate->ToString());
        auto compiled =
            relational_detail::CompileScanFilter({predicate}, schema_);
        ASSERT_EQ(compiled.simple.size(), 1U);
        auto programs =
            relational_detail::CompileWorkerFilter(compiled, schema_);
        ParallelScan scan(reader.txn_, table, 4);
        scan.SetRowFilter({predicate}, std::move(compiled),
                          std::move(programs));
        std::vector<std::vector<int64_t>> matches(4);
        std::vector<int64_t> expected;
        for (const Row& row : rows) {
          ASSIGN_OR_ASSERT_FAIL(Value, verdict,
                                predicate->TryEvaluate(row, schema_));
          if (verdict.Truthy()) {
            expected.push_back(row[0].AsInt64());
          }
        }

        auto folded = scan.TryFoldLSTableBlocks(
            4, [&](size_t worker, const LSTablePageBlock& block,
                   const uint32_t* selected, size_t count) {
              for (size_t i = 0; i < count; ++i) {
                const size_t row = selected == nullptr ? i : selected[i];
                matches[worker].push_back(block.columns[0].IntAt(row));
              }
              return Status::kSuccess;
            });

        ASSERT_TRUE(folded.HasValue()) << folded.GetStatus();
        ASSERT_TRUE(folded.Value());
        std::vector<int64_t> actual;
        for (const auto& shard : matches) {
          actual.insert(actual.end(), shard.begin(), shard.end());
        }
        std::ranges::sort(actual);
        EXPECT_EQ(actual, expected);
      }
    }
  }
}

TEST_F(ParallelTableScanTest, ScalarFoldLatchesConsumerFailures) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const Status failure = StatusError(StatusCode::kInvalidArgument,
                                     "test scalar fold rejected its input");
  ParallelScan scan(reader.txn_, table, 4);
  DataChunk batch;

  const auto folded = scan.TryFoldLSTableBlocks(
      4, [&](size_t, const LSTablePageBlock&, const uint32_t*, size_t) {
        return Status(failure);
      });
  const size_t rows_after_failure = scan.NextBatch(&batch);

  EXPECT_FALSE(folded.HasValue());
  EXPECT_EQ(folded.GetStatus(), failure);
  EXPECT_EQ(scan.GetStatus(), failure);
  EXPECT_EQ(rows_after_failure, 0U);
}

TEST(ParallelExecCoverageTest, DoubleSumDetectsOverflowAndKeepsRealInfinity) {
  const Schema schema("numbers", {Column("v", ValueType::kDouble)});
  const auto aggregates = [] {
    return std::vector<NamedExpression>{
        {"sum",
         AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))}};
  };
  for (size_t workers : {1, 4}) {
    const double maximum = std::numeric_limits<double>::max();
    ParallelAggregationExecutor overflowing(
        std::make_shared<ConstantExecutor>(
            std::vector<Row>{Row({Value(maximum)}), Row({Value(maximum)})}),
        schema, aggregates(), workers);
    Row out;
    EXPECT_FALSE(overflowing.Next(&out, nullptr));
    EXPECT_EQ(overflowing.GetStatus().GetCode(), StatusCode::kIsInfinity);

    const double infinity = std::numeric_limits<double>::infinity();
    ParallelAggregationExecutor already_infinite(
        std::make_shared<ConstantExecutor>(
            std::vector<Row>{Row({Value(infinity)}), Row({Value(1.0)})}),
        schema, aggregates(), workers);
    ASSERT_TRUE(already_infinite.Next(&out, nullptr));
    ASSERT_EQ(out.Count(), 1U);
    EXPECT_EQ(out[0], Value(infinity));
  }
}

TEST(ParallelExecCoverageTest, DoubleSumContinuesAfterIntegerBatch) {
  class MixedBatchSource final : public ExecutorBase {
   public:
    size_t NextBatch(DataChunk* output, size_t max_rows) override {
      output->Reset();
      if (max_rows == 0 || offset_ == values_.size()) {
        return 0;
      }
      const Value& value = values_[offset_++];
      output->Append(Row({value}));
      return 1;
    }
    void Dump(std::ostream& /*o*/, int /*indent*/) const override {}

   private:
    const std::vector<Value> values_{Value(5), Value(0.5), Value(2)};
    size_t offset_{0};
  };

  const Schema schema("numbers", {Column("v", ValueType::kDouble)});
  const Expression v = ColumnValueExp("v");
  const Expression doubled = BinaryExpressionExp(v, BinaryOperation::kAdd, v);
  ParallelAggregationExecutor executor(
      std::make_shared<MixedBatchSource>(), schema,
      {{"sum", AggregateExpressionExp(AggregationType::kSum, v)},
       {"sum_twice", AggregateExpressionExp(AggregationType::kSum, doubled)}},
      1);
  Row out;
  ASSERT_TRUE(executor.Next(&out, nullptr));
  EXPECT_EQ(out, Row({Value(7.5), Value(15.0)}));
  EXPECT_EQ(executor.GetStatus(), Status::kSuccess);
}

TEST(ParallelExecCoverageTest, EmptyInputStillEmitsOneRow) {
  Schema schema("nums", {Column("k", ValueType::kInt64),
                         Column("v", ValueType::kDouble)});
  ParallelAggregationExecutor executor(std::make_shared<NumberSource>(0),
                                       schema, Aggregates(), 4);
  Row out;
  ASSERT_TRUE(executor.Next(&out, nullptr));
  ASSERT_EQ(out.values_.size(), 4U);
  EXPECT_EQ(out.values_[0], Value(int64_t{0}));
  EXPECT_FALSE(executor.Next(&out, nullptr));
}

// A child that throws a value which is not a std::exception: without a
// catch-all inside the worker lambda this escapes the jthread and calls
// std::terminate, aborting the whole process instead of surfacing a Status.
class NonStdThrowingSource final : public ExecutorBase {
 public:
  size_t NextBatch(DataChunk* /*destination*/, size_t /*max_rows*/) override {
    throw 12345;  // deliberately not derived from std::exception
  }
  void Dump(std::ostream& o, int /*indent*/) const override { o << "throwing"; }
};

TEST(ParallelExecCoverageTest, NonStdChildExceptionBecomesStatus) {
  const Schema schema("nums", {Column("v", ValueType::kInt64)});
  const auto aggregates = [] {
    return std::vector<NamedExpression>{
        {"total", AggregateExpressionExp(AggregationType::kCount, nullptr)}};
  };
  ParallelAggregationExecutor executor(std::make_shared<NonStdThrowingSource>(),
                                       schema, aggregates(), 4);
  Row out;
  EXPECT_FALSE(executor.Next(&out, nullptr));
  EXPECT_EQ(executor.GetStatus().GetCode(), StatusCode::kRuntimeError);
}

TEST(ParallelExecCoverageTest,
     NestedRunParallelTasksAggregationDoesNotDeadlock) {
  const Schema schema("nums", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kDouble)});
  std::array<Row, 2> results;
  std::array<Status, 2> statuses{Status::kSuccess, Status::kSuccess};

  RunParallelTasks(2, [&](size_t w) {
    ParallelAggregationExecutor executor(
        std::make_shared<NumberSource>(1000 + static_cast<int64_t>(w * 100)),
        schema, Aggregates(), 4);
    Row out;
    if (executor.Next(&out, nullptr)) {
      results[w] = std::move(out);
    }
    statuses[w] = executor.GetStatus();
  });

  EXPECT_EQ(statuses[0], Status::kSuccess);
  EXPECT_EQ(statuses[1], Status::kSuccess);
  ASSERT_EQ(results[0].values_.size(), 4U);
  ASSERT_EQ(results[1].values_.size(), 4U);
  EXPECT_EQ(results[0].values_[0], Value(int64_t{1000}));
  EXPECT_EQ(results[1].values_[0], Value(int64_t{1100}));
}

TEST_F(ParallelTableScanTest, SkewedTrailingFilterDynamicMorselFoldExact) {
  auto reader = database_->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, database_->GetTable(reader, "records"));
  const auto predicate = BinaryExpressionExp(
      ColumnValueExp("id"), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(int64_t{4500})));
  auto compiled = relational_detail::CompileScanFilter({predicate}, schema_);
  auto programs = relational_detail::CompileWorkerFilter(compiled, schema_);
  ParallelScan scan(reader.txn_, table, 4);
  scan.SetRowFilter({predicate}, std::move(compiled), std::move(programs));
  std::vector<std::vector<int64_t>> matched(4);

  auto folded = scan.TryFoldLSTableBlocks(
      4, [&](size_t worker, const LSTablePageBlock& block,
             const uint32_t* selected, size_t count) {
        for (size_t i = 0; i < count; ++i) {
          const size_t row = selected == nullptr ? i : selected[i];
          matched[worker].push_back(block.columns[0].IntAt(row));
        }
        return Status::kSuccess;
      });

  ASSERT_TRUE(folded.HasValue()) << folded.GetStatus();
  ASSERT_TRUE(folded.Value());
  std::vector<int64_t> all;
  for (const auto& shard : matched) {
    all.insert(all.end(), shard.begin(), shard.end());
  }
  std::ranges::sort(all);
  ASSERT_EQ(all.size(), 500U);
  EXPECT_EQ(all.front(), 4500);
  EXPECT_EQ(all.back(), 4999);
}

}  // namespace
}  // namespace tinylamb
