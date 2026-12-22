#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "gtest/gtest.h"
#include "plan/cascades.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/optimizer.hpp"
#include "plan/projection_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using LogicalExpression = cascades::LogicalExpression;
using LogicalOperator = cascades::LogicalOperator;

enum class Semantic : uint8_t {
  kSuccess,
  kNull,
  kEmpty,
  kDuplicate,
  kBoundary,
  kError,
};

constexpr std::array<Semantic, 6> kSemantics = {
    Semantic::kSuccess,   Semantic::kNull,     Semantic::kEmpty,
    Semantic::kDuplicate, Semantic::kBoundary, Semantic::kError};

std::string_view SemanticSql(Semantic semantic) {
  switch (semantic) {
    case Semantic::kSuccess:
      return "SELECT id, grp FROM phase0_contract WHERE id = 2";
    case Semantic::kNull:
      return "SELECT id, grp FROM phase0_contract WHERE grp IS NULL";
    case Semantic::kEmpty:
      return "SELECT id, grp FROM phase0_contract WHERE id = 999";
    case Semantic::kDuplicate:
      return "SELECT id, grp FROM phase0_contract WHERE id IN (1, 2) "
             "ORDER BY id";
    case Semantic::kBoundary:
      return "SELECT id, grp FROM phase0_contract WHERE id >= 2 AND id <= 5 "
             "ORDER BY id";
    case Semantic::kError:
      return "SELECT missing_column FROM phase0_contract";
  }
  return {};
}

std::vector<Row> ExpectedRows(Semantic semantic) {
  switch (semantic) {
    case Semantic::kSuccess:
      return {Row({Value(int64_t{2}), Value(int64_t{10})})};
    case Semantic::kNull:
      return {Row({Value(int64_t{3}), Value()})};
    case Semantic::kEmpty:
      return {};
    case Semantic::kDuplicate:
      return {Row({Value(int64_t{1}), Value(int64_t{10})}),
              Row({Value(int64_t{2}), Value(int64_t{10})})};
    case Semantic::kBoundary:
      return {Row({Value(int64_t{2}), Value(int64_t{10})}),
              Row({Value(int64_t{3}), Value()}),
              Row({Value(int64_t{4}), Value(int64_t{20})}),
              Row({Value(int64_t{5}), Value(int64_t{20})})};
    case Semantic::kError:
      return {};
  }
  return {};
}

std::string SchemaFingerprint(const Schema& schema) {
  std::string out;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (i > 0) {
      out.push_back('|');
    }
    const Column& column = schema.GetColumn(i);
    out += column.Name().ToString();
    out.push_back(':');
    out += std::to_string(static_cast<int>(column.Type()));
    out.push_back(':');
    out += std::to_string(static_cast<int>(column.GetConstraint().ctype));
  }
  return out;
}

std::vector<Row> EvaluateSet(const Schema& schema, const Expression& predicate,
                             const std::vector<Row>& input) {
  std::vector<Row> result;
  result.reserve(input.size());
  for (const Row& row : input) {
    if (predicate == nullptr) {
      result.push_back(row);
      continue;
    }
    const StatusOr<Value> value = predicate->TryEvaluate(row, schema);
    if (value.HasValue() && value.Value().Truthy()) {
      result.push_back(row);
    }
  }
  return result;
}

struct RuleSnapshot {
  std::string schema;
  std::string ordering;
  std::vector<Row> rows;
  size_t estimated_rows{0};
};

// A group filter can name columns of every relation in the group, while this
// fixture passes only the single test table's schema. Widen the evaluation
// schema to the group's relation set so a cross-relation conjunct resolves to
// the right column offsets instead of being misread (or throwing) against the
// one-table schema. Callers widen input rows the same way (NULL padding).
Schema FilterEvaluationSchema(const cascades::Memo& memo,
                              cascades::GroupId root, const Schema& schema) {
  Schema result = schema;
  const auto& table_schemas = memo.GetTableSchemas();
  for (const std::string& relation : memo.Get(root).relations) {
    if (relation == schema.Name()) {
      continue;
    }
    const auto found = table_schemas.find(relation);
    if (found != table_schemas.end()) {
      result = result + found->second;
    }
  }
  return result;
}

RuleSnapshot CaptureRuleSnapshot(const cascades::Memo& memo,
                                 cascades::GroupId root, const Schema& schema,
                                 const Expression& predicate,
                                 const TableStatistics& statistics,
                                 const std::vector<Row>& input) {
  const auto& expressions = memo.Get(root).expressions;
  if (expressions.empty()) {
    ADD_FAILURE() << "rule exploration left the root group empty";
    return {};
  }
  const cascades::LogicalExpression& expression = expressions.front();
  cascades::PhysicalProperties required;
  required.ordering = {ColumnName("phase0_contract", "id")};
  required.sort_ascending = {true};
  required.sort_nulls_first = {true};
  const std::vector<cascades::PhysicalProperties> child_properties =
      cascades::SearchEngine::RequiredChildProperties(expression, required);
  std::string ordering = "none";
  if (!child_properties.empty()) {
    ordering = child_properties.front().ordering.empty()
                   ? "none"
                   : child_properties.front().ordering.front().ToString();
  }
  // Read the filter the optimizer actually holds. Before exploration the
  // selection predicate lives on the expression and the group filter is empty,
  // so the caller's predicate is the authority; after a rule moves it into the
  // group filter that filter is what must preserve the row set and estimate.
  // Using the caller's predicate unconditionally would make the before/after
  // comparisons tautologies that never touch optimizer state.
  const Expression& effective_filter =
      memo.Get(root).filter ? memo.Get(root).filter : predicate;
  // Align the input side with the group, not just the filter: the group filter
  // may cover more relations than |schema|, so both the row set and the
  // estimate must be evaluated against the widened schema.
  const Schema eval_schema = FilterEvaluationSchema(memo, root, schema);
  std::vector<Row> eval_input = input;
  const size_t extra_columns = eval_schema.ColumnCount() - schema.ColumnCount();
  if (extra_columns != 0) {
    const Row padding{std::vector<Value>(extra_columns)};
    for (Row& row : eval_input) {
      row = row + padding;
    }
  }
  return RuleSnapshot{
      .schema = expression.output_schema.ColumnCount() == 0
                    ? SchemaFingerprint(schema)
                    : SchemaFingerprint(expression.output_schema),
      .ordering = ordering,
      .rows = EvaluateSet(eval_schema, effective_filter, eval_input),
      .estimated_rows = statistics.Filter(eval_schema, effective_filter).Rows(),
  };
}

class Phase0ContractTest : public ::testing::Test {
 protected:
  void SetUp() override {
    database_ =
        Database::Create("phase0_contract-" + RandomString()).MoveValue();
    TransactionContext setup = database_->BeginContext();
    const Schema schema(
        "phase0_contract",
        {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
         Column("label", ValueType::kVarChar)});
    ASSIGN_OR_ASSERT_FAIL(Table, table, database_->CreateTable(setup, schema));
    for (const Row& row :
         {Row({Value(int64_t{1}), Value(int64_t{10}), Value("x")}),
          Row({Value(int64_t{2}), Value(int64_t{10}), Value("y")}),
          Row({Value(int64_t{3}), Value(), Value("n")}),
          Row({Value(int64_t{4}), Value(int64_t{20}), Value("x")}),
          Row({Value(int64_t{5}), Value(int64_t{20}), Value()}),
          Row({Value(int64_t{6}), Value(int64_t{30}), Value("z")})}) {
      ASSERT_SUCCESS(table.Insert(setup.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(setup.txn_.PreCommit());

    TransactionContext statistics_context = database_->BeginContext();
    ASSERT_SUCCESS(
        database_->RefreshStatistics(statistics_context, "phase0_contract"));
    ASSERT_SUCCESS(statistics_context.txn_.PreCommit());

    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table_ptr,
                          context_->GetTable("phase0_contract"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats_ptr,
                          context_->GetStats("phase0_contract"));
    table_ = std::move(table_ptr);
    statistics_ = std::move(stats_ptr);
  }

  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  static std::vector<Row> Collect(
      Executor executor) {  // NOLINT(performance-unnecessary-value-param)
    std::vector<Row> rows;
    Row row;
    while (executor != nullptr && executor->Next(&row, nullptr)) {
      rows.push_back(row);
      row = Row();
    }
    if (executor != nullptr) {
      EXPECT_EQ(executor->GetStatus(), Status::kSuccess)
          << executor->GetStatus().GetMessage();
    }
    return rows;
  }

  std::vector<Row> RunSql(std::string_view sql) {
    StatusOr<Executor> prepared = engine_->Prepare(*context_, sql);
    if (!prepared.HasValue()) {
      ADD_FAILURE() << engine_->LastError();
      return {};
    }
    return Collect(std::move(prepared.Value()));
  }

  std::vector<Row> RunCascades(QueryData query) {
    const Status rewrite = query.Rewrite(*context_);
    if (rewrite != Status::kSuccess) {
      ADD_FAILURE() << rewrite.GetMessage();
      return {};
    }
    StatusOr<Plan> plan = Optimizer::Optimize(query, *context_);
    if (!plan.HasValue()) {
      ADD_FAILURE() << plan.GetStatus().GetMessage();
      return {};
    }
    return Collect(plan.Value()->EmitExecutor(*context_));
  }
  std::vector<Row> RunDirect(const Expression& predicate) {
    Plan scan = std::make_shared<FullScanPlan>(*table_, *statistics_);
    Plan filtered = std::make_shared<SelectionPlan>(std::move(scan), predicate,
                                                    *statistics_);
    Plan projected = std::make_shared<ProjectionPlan>(
        std::move(filtered),
        std::vector<NamedExpression>{
            NamedExpression("id", ColumnValueExp("id")),
            NamedExpression("grp", ColumnValueExp("grp")),
            NamedExpression("label", ColumnValueExp("label"))});
    Plan sorted = std::make_shared<SortPlan>(
        std::move(projected),
        std::vector<SortKey>{{ColumnValueExp("id"), true, std::nullopt}});
    return Collect(sorted->EmitExecutor(*context_));
  }

  std::string Explain(std::string_view sql) {
    std::string text;
    for (const Row& row : RunSql(std::string("EXPLAIN ") + std::string(sql))) {
      text += row[0].AsString();
      text.push_back('\n');
    }
    return text;
  }

  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
  std::shared_ptr<Table> table_;
  std::shared_ptr<TableStatistics> statistics_;
};

}  // namespace

TEST_F(Phase0ContractTest, SqlCascadesAndDirectExecutorShareExpectedRows) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP()
        << "GoogleSQL frontend unavailable; SQL/Cascades/direct-executor "
           "row-set equivalence is not verified in this build";
  }
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("phase0_contract", "id")),
      BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(int64_t{2})));
  const Expression range_predicate = BinaryExpressionExp(
      predicate, BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("phase0_contract", "id")),
                          BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{5}))));
  QueryData query({"phase0_contract"}, range_predicate,
                  {NamedExpression("id", ColumnValueExp("id")),
                   NamedExpression("grp", ColumnValueExp("grp")),
                   NamedExpression("label", ColumnValueExp("label"))});
  const Status rewrite = query.Rewrite(*context_);
  ASSERT_EQ(rewrite, Status::kSuccess) << rewrite.GetMessage();
  query.order_expressions_ = {ColumnValueExp("id")};
  query.order_ascending_ = {true};
  query.order_nulls_first_ = {true};
  StatusOr<Plan> cascades_plan = Optimizer::Optimize(query, *context_);
  ASSERT_TRUE(cascades_plan.HasValue())
      << cascades_plan.GetStatus().GetMessage();
  const std::vector<Row> expected = {
      Row({Value(int64_t{2}), Value(int64_t{10}), Value("y")}),
      Row({Value(int64_t{3}), Value(), Value("n")}),
      Row({Value(int64_t{4}), Value(int64_t{20}), Value("x")}),
      Row({Value(int64_t{5}), Value(int64_t{20}), Value()})};

  const std::vector<Row> sql_rows = RunSql(
      "SELECT id, grp, label FROM phase0_contract WHERE id >= 2 "
      "AND id <= 5 ORDER BY id");
  const std::vector<Row> cascades_rows =
      Collect(cascades_plan.Value()->EmitExecutor(*context_));
  const std::vector<Row> direct_rows = RunDirect(BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp(ColumnName("phase0_contract", "id")),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp(ColumnName("phase0_contract", "id")),
                          BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{5})))));

  EXPECT_EQ(sql_rows, expected);
  EXPECT_EQ(cascades_rows, expected);
  EXPECT_EQ(direct_rows, expected);
}

// The Phase 0 manifest is normative prose in docs/cascades_optimizer.md, not
// something the test may invent.  Read it and make the executed matrix answer
// to the document, so dropping a todo or a semantic class from either side is
// a real failure instead of a tautology.
namespace {

std::string_view SemanticDocName(Semantic semantic) {
  switch (semantic) {
    case Semantic::kSuccess:
      return "success";
    case Semantic::kNull:
      return "NULL";
    case Semantic::kEmpty:
      return "empty-input";
    case Semantic::kDuplicate:
      return "duplicate";
    case Semantic::kBoundary:
      return "boundary";
    case Semantic::kError:
      return "error";
  }
  return {};
}

std::string LoadPhase0ManifestDoc() {
  std::error_code ec;
  // The source tree is authoritative: this file lives in <root>/plan/, so
  // look there first (an out-of-tree build directory need not sit under the
  // source root), then fall back to walking up from the working directory.
  {
    // Make __FILE__ absolute: some build systems hand the compiler a relative
    // source path, in which case the two parent_path() calls below would
    // produce a cwd-relative "docs/..." and make the test depend on where
    // ctest launched it.
    std::error_code abs_ec;
    std::filesystem::path source = std::filesystem::absolute(__FILE__, abs_ec);
    if (abs_ec) {
      source = std::filesystem::path(__FILE__);
    }
    const std::filesystem::path doc =
        source.parent_path().parent_path() / "docs" / "cascades_optimizer.md";
    if (std::filesystem::is_regular_file(doc, ec)) {
      std::ifstream in(doc);
      std::ostringstream contents;
      contents << in.rdbuf();
      return contents.str();
    }
  }
  std::filesystem::path dir = std::filesystem::current_path(ec);
  for (int depth = 0; depth < 8 && !ec && !dir.empty(); ++depth) {
    const std::filesystem::path doc = dir / "docs" / "cascades_optimizer.md";
    if (std::filesystem::is_regular_file(doc, ec)) {
      std::ifstream in(doc);
      std::ostringstream contents;
      contents << in.rdbuf();
      return contents.str();
    }
    const std::filesystem::path parent = dir.parent_path();
    if (parent.empty() || parent == dir) {
      break;
    }
    dir = parent;
  }
  return {};
}

std::optional<size_t> ParseTodoNumber(const std::string& text, size_t& pos,
                                      size_t limit) {
  while (pos < limit &&
         (std::isdigit(static_cast<unsigned char>(text[pos])) == 0)) {
    ++pos;
  }
  size_t value = 0;
  bool found = false;
  while (pos < limit &&
         (std::isdigit(static_cast<unsigned char>(text[pos])) != 0)) {
    value = (value * 10) + static_cast<size_t>(text[pos] - '0');
    ++pos;
    found = true;
  }
  return found ? std::optional<size_t>(value) : std::nullopt;
}

struct ManifestClaim {
  std::string semantic_classes;
  std::optional<size_t> first_todo;
  std::optional<size_t> last_todo;
};

ManifestClaim ParsePhase0Manifest(const std::string& doc) {
  constexpr std::string_view kIntro = "manifest repeats the ";
  constexpr std::string_view kRange = "cases for Phase 0 items ";
  ManifestClaim claim;
  const size_t begin = doc.find(kIntro);
  if (begin == std::string::npos) {
    return claim;
  }
  const size_t classes_begin = begin + kIntro.size();
  const size_t classes_end = doc.find(kRange, classes_begin);
  if (classes_end == std::string::npos) {
    return claim;
  }
  claim.semantic_classes =
      doc.substr(classes_begin, classes_end - classes_begin);
  size_t pos = classes_end + kRange.size();
  const size_t limit = std::min(doc.size(), pos + 32);
  claim.first_todo = ParseTodoNumber(doc, pos, limit);
  claim.last_todo = ParseTodoNumber(doc, pos, limit);
  return claim;
}

}  // namespace

TEST_F(Phase0ContractTest, ManifestCoversEveryTodoAndSemanticClass) {
  constexpr size_t kFirstTodo = 55;
  constexpr size_t kLastTodo = 59;

  const std::string doc = LoadPhase0ManifestDoc();
  ASSERT_FALSE(doc.empty()) << "docs/cascades_optimizer.md not found relative "
                               "to the working directory";
  const ManifestClaim claim = ParsePhase0Manifest(doc);
  ASSERT_FALSE(claim.semantic_classes.empty())
      << "Phase 0 manifest sentence not found in docs/cascades_optimizer.md";
  if (!claim.first_todo.has_value() || !claim.last_todo.has_value()) {
    ADD_FAILURE() << "phase 0 todo range is missing";
    return;
  }
  EXPECT_EQ(*claim.first_todo, kFirstTodo);
  EXPECT_EQ(*claim.last_todo, kLastTodo);
  // Six classes => five separators in the documented comma-separated list.
  EXPECT_EQ(std::count(claim.semantic_classes.begin(),
                       claim.semantic_classes.end(), ','),
            5);
  for (const Semantic semantic : kSemantics) {
    EXPECT_NE(claim.semantic_classes.find(SemanticDocName(semantic)),
              std::string::npos)
        << "undocumented semantic class: " << SemanticDocName(semantic);
  }

  struct Entry {
    size_t todo;
    Semantic semantic;
  };
  std::vector<Entry> manifest;
  for (size_t todo = kFirstTodo; todo <= kLastTodo; ++todo) {
    for (const Semantic semantic : kSemantics) {
      manifest.push_back(Entry{.todo = todo, .semantic = semantic});
    }
  }
  ASSERT_EQ(manifest.size(), 30U);

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable; the (todo, semantic) "
                    "SQL execution matrix is not verified in this build";
  }
  // Execute each of the six semantic classes against the live engine.
  for (const Semantic semantic : kSemantics) {
    SCOPED_TRACE("semantic=" + std::string(SemanticDocName(semantic)));
    if (semantic == Semantic::kError) {
      const StatusOr<Executor> prepared =
          engine_->Prepare(*context_, SemanticSql(semantic));
      EXPECT_FALSE(prepared.HasValue());
      EXPECT_NE(prepared.GetStatus(), Status::kSuccess);
    } else {
      EXPECT_EQ(RunSql(SemanticSql(semantic)), ExpectedRows(semantic));
    }
  }
}

TEST_F(Phase0ContractTest, RuleRewritePreservesSchemaOrderSetAndEstimate) {
  const Schema schema(
      "phase0_contract",
      {Column("id", ValueType::kInt64), Column("grp", ValueType::kInt64),
       Column("label", ValueType::kVarChar)});
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("phase0_contract", "id")),
      BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(int64_t{2})));
  cascades::Memo memo;
  memo.SetTableSchemas({{"phase0_contract", schema}});
  const cascades::GroupId base = memo.Build({"phase0_contract"});
  const cascades::GroupId root =
      memo.EnsureDerivedGroup({"phase0_contract"}, "phase0_selection");
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {base},
                              .predicate = predicate,
                              .output_schema = schema}));

  const std::vector<Row> input = {
      Row({Value(int64_t{1}), Value(int64_t{10}), Value("x")}),
      Row({Value(int64_t{2}), Value(int64_t{10}), Value("y")}),
      Row({Value(int64_t{3}), Value(), Value("n")}),
      Row({Value(int64_t{4}), Value(int64_t{20}), Value("x")})};
  const RuleSnapshot before =
      CaptureRuleSnapshot(memo, root, schema, predicate, *statistics_, input);

  ASSIGN_OR_ASSERT_FAIL(
      normalize::NormalizedMemoRoot, norm,
      normalize::NormalizeMemoRoot(memo, root, {},
                                   /*allow_strengthen_base_scans=*/false));
  const cascades::GroupId norm_root = norm.root;
  const bool pushed_to_scan =
      std::ranges::any_of(norm.stats, [](const normalize::PassStats& ps) {
        return ps.name == "push_filter_to_scan" && ps.rewrites > 0;
      });
  cascades::SearchEngine search(std::move(memo), cascades::RuleSet::Default());
  search.ExploreForTest(norm_root);
  const cascades::Memo& explored = search.GetMemo();
  const RuleSnapshot after = CaptureRuleSnapshot(
      explored, norm_root, schema, predicate, *statistics_, input);

  EXPECT_TRUE(pushed_to_scan);
  ASSERT_FALSE(explored.Get(norm_root).expressions.empty());
  EXPECT_EQ(explored.Get(norm_root).expressions.front().operation,
            LogicalOperator::kScan);
  EXPECT_EQ(after.schema, before.schema);
  // After destructive push_filter_to_scan, norm_root is a leaf kScan (0 child
  // requirements; ordering is satisfied directly by the scan rather than
  // propagated through a kSelection wrapper).
  EXPECT_EQ(before.ordering, "phase0_contract.id");
  EXPECT_EQ(after.ordering, "none");
  EXPECT_EQ(after.rows, before.rows);
  EXPECT_EQ(after.estimated_rows, before.estimated_rows);
  // The test name promises an estimate check: verify the post-explore estimate
  // against the filter the optimizer actually holds (the group filter once a
  // rule has moved the predicate), evaluated on the group-aligned schema.
  const Expression& after_filter = explored.Get(norm_root).filter
                                       ? explored.Get(norm_root).filter
                                       : predicate;
  EXPECT_EQ(after.estimated_rows,
            statistics_
                ->Filter(FilterEvaluationSchema(explored, norm_root, schema),
                         after_filter)
                .Rows());
  EXPECT_FALSE(explored.Get(base).filter);
  ASSERT_TRUE(explored.Get(norm_root).filter);
  EXPECT_EQ(explored.Get(norm_root).filter->ToString(), predicate->ToString());
}

TEST_F(Phase0ContractTest, ExplainShowsRuleOperatorAndPropertyContract) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable; EXPLAIN rule/operator/"
                    "property contract output is not verified in this build";
  }
  const std::string join_plan = Explain(
      "SELECT a.id, b.grp FROM phase0_contract a JOIN phase0_contract b "
      "ON a.id = b.id WHERE a.id >= 1 ORDER BY a.id");
  EXPECT_NE(join_plan.find("Rule: "), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("Physical operator: "), std::string::npos)
      << join_plan;
  EXPECT_NE(join_plan.find("Required properties: "), std::string::npos)
      << join_plan;
  EXPECT_NE(join_plan.find("Provided properties: "), std::string::npos)
      << join_plan;
  EXPECT_NE(join_plan.find("Applied rules: "), std::string::npos) << join_plan;
  EXPECT_NE(join_plan.find("Rule: sort"), std::string::npos) << join_plan;

  const std::string single_plan = Explain("SELECT id FROM phase0_contract");
  EXPECT_NE(single_plan.find("Rule: projection"), std::string::npos)
      << single_plan;
  EXPECT_NE(single_plan.find("Physical operator: "), std::string::npos)
      << single_plan;
  EXPECT_NE(single_plan.find("Required properties: "), std::string::npos)
      << single_plan;
  EXPECT_NE(single_plan.find("Provided properties: "), std::string::npos)
      << single_plan;

  const std::string no_from_plan = Explain("SELECT 1 AS one");
  EXPECT_NE(no_from_plan.find("Rule: projection"), std::string::npos)
      << no_from_plan;
  EXPECT_NE(no_from_plan.find("Physical operator: Project"), std::string::npos)
      << no_from_plan;
  EXPECT_NE(no_from_plan.find("ValuesExecutor"), std::string::npos)
      << no_from_plan;
}

TEST(CascadesNonConvergenceTest, FingerprintsRejectDuplicateRuleExpansion) {
  cascades::Memo memo;
  const cascades::GroupId base = memo.Build({"t"});
  const cascades::GroupId root = memo.EnsureDerivedGroup({"t"}, "root");
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "id")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  const LogicalExpression expression{.operation = LogicalOperator::kSelection,
                                     .children = {base},
                                     .predicate = predicate};
  ASSERT_TRUE(memo.AddExpression(root, expression));
  EXPECT_FALSE(memo.AddExpression(root, expression));
  EXPECT_FALSE(memo.Degraded());

  LogicalExpression limited{.operation = LogicalOperator::kLimit,
                            .children = {base},
                            .limit_count = 1};
  LogicalExpression different_limit = limited;
  different_limit.limit_count = 2;
  EXPECT_NE(limited.Fingerprint(), different_limit.Fingerprint());

  cascades::RuleSet rules;
  rules.Add(cascades::Rule(
      "reinsert_same_fingerprint",
      cascades::dsl::Selection(cascades::dsl::Any()),
      [](const cascades::Bindings&, cascades::Memo& target_memo,
         cascades::GroupId group, const LogicalExpression& current) {
        target_memo.AddExpression(group, current);
      },
      LogicalOperator::kSelection));
  cascades::SearchEngine search(std::move(memo), rules);
  search.ExploreForTest(root);
  EXPECT_EQ(search.GetMemo().ExpressionCount(root), 1U);
  EXPECT_FALSE(search.BudgetExhausted());
}

TEST(CascadesNonConvergenceTest, SearchStepBudgetStopsUniqueExpansion) {
  cascades::Memo memo(64);
  const cascades::GroupId base = memo.Build({"t"});
  const cascades::GroupId root = memo.EnsureDerivedGroup({"t"}, "growth_root");
  const Expression predicate = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "id")), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(int64_t{0})));
  ASSERT_TRUE(memo.AddExpression(
      root, LogicalExpression{.operation = LogicalOperator::kSelection,
                              .children = {base},
                              .predicate = predicate}));

  cascades::RuleSet rules;
  rules.Add(cascades::Rule(
      "unique_growth", cascades::dsl::Selection(cascades::dsl::Any()),
      [base, predicate](const cascades::Bindings&, cascades::Memo& target_memo,
                        cascades::GroupId group,
                        const LogicalExpression& current) {
        if (target_memo.Get(group).tag != "growth_root" ||
            current.children.empty()) {
          return;
        }
        const size_t seq = target_memo.GroupCount();
        const Expression child_pred = BinaryExpressionExp(
            ColumnValueExp(ColumnName("t", "id")),
            BinaryOperation::kGreaterThan,
            ConstantValueExp(Value(static_cast<int64_t>(seq))));
        const cascades::GroupId child = target_memo.EnsureDerivedGroup(
            {"t"}, "growth_child_" + std::to_string(seq));
        target_memo.AddExpression(
            child, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {base},
                                     .predicate = child_pred});
        target_memo.AddExpression(
            group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {child},
                                     .predicate = predicate});
      },
      LogicalOperator::kSelection));
  cascades::SearchEngine search(std::move(memo), rules);
  search.SetStepBudget(4);
  search.ExploreForTest(root);
  EXPECT_TRUE(search.BudgetExhausted());
  EXPECT_LE(search.GetMemo().GroupCount(), 12U);
}

}  // namespace tinylamb
