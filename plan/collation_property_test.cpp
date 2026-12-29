/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
//
// The collation half of the optimizer's ordering contract: which collation a
// plan produced its order under, whether that satisfies a requirement stated
// under a different one, and how the answer travels through
// PhysicalProperties (its key, its EXPLAIN text and the provided-properties
// inference a memo alternative reports).
#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index_schema.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades {
namespace {

Expression Collate(Expression inner, std::string spec) {
  return std::make_shared<FunctionCallExpression>(
      "collate",
      std::vector<Expression>{std::move(inner),
                              ConstantValueExp(Value(std::move(spec)))});
}

const Expression& NameKey() {
  static const Expression key = ColumnValueExp("name");
  return key;
}

SortKey CiSortKey() {
  return SortKey{.expression = Collate(NameKey(), "und:ci"),
                 .ascending = true,
                 .nulls_first = std::nullopt,
                 .collation = Collation::kCaseInsensitive};
}

TopNKey CiTopNKey() {
  return TopNKey{.expression = Collate(NameKey(), "und:ci"),
                 .ascending = true,
                 .nulls_first = std::nullopt,
                 .collation = Collation::kCaseInsensitive};
}

SortKey BinarySortKey() {
  return SortKey{.expression = NameKey(),
                 .ascending = true,
                 .nulls_first = std::nullopt,
                 .collation = Collation::kNone};
}

// The synthetic relation every plan in this file sits on.
const Schema& LeafSchema() {
  static const Schema schema("", {Column("name", ValueType::kVarChar),
                                  Column("k", ValueType::kInt64)});
  return schema;
}

// Its statistics, shared by the leaf and the selection wrapper below
// (SelectionPlan filters them at construction).
const TableStatistics& Stats() {
  static const TableStatistics stats{LeafSchema()};
  return stats;
}

// A leaf plan: reports no order, so it stands in for the scan / index orders
// that every storage-produced ordering delivers.
class LeafPlan final : public PlanBase {
 public:
  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return Stats();
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return LeafSchema();
  }
  [[nodiscard]] size_t AccessRowCount() const override { return 0; }
  [[nodiscard]] size_t EmitRowCount() const override { return 0; }
  void Dump(std::ostream& out, int indent) const override {
    out << Indent(static_cast<size_t>(indent)) << "Leaf\n";
  }
  [[nodiscard]] std::string ToString() const override { return "Leaf"; }
};

Plan Leaf() { return std::make_shared<LeafPlan>(); }

PhysicalProperties Required(const std::string& collation) {
  PhysicalProperties required;
  required.ordering = {ColumnName("name")};
  required.sort_ascending = {true};
  required.collation = collation;
  return required;
}

}  // namespace

// ------------------------------------------------- what a plan reports -------

TEST(CollationPropertyTest, CastOnlyPreservesNullNeutrality) {
  Column name("name", ValueType::kVarChar);
  name.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("", {name});
  const auto coalesce = [&](Expression first) {
    return CollationOfExpression(
        FunctionCallExp("coalesce", {std::move(first), NameKey()}), schema);
  };
  const auto null = ConstantValueExp(Value());
  const auto text = ConstantValueExp(Value("a"));

  EXPECT_EQ(coalesce(CastExpressionExp(null, "VARCHAR")), Collation::kBinary);
  EXPECT_EQ(
      coalesce(CastExpressionExp(CastExpressionExp(null, "INT64"), "VARCHAR")),
      Collation::kBinary);
  EXPECT_EQ(coalesce(CastExpressionExp(
                std::make_shared<ParameterSlot>(0, Value()), "VARCHAR")),
            Collation::kNone);
  EXPECT_EQ(coalesce(CastExpressionExp(text, "VARCHAR")), Collation::kNone);
  EXPECT_EQ(coalesce(CastExpressionExp(NameKey(), "VARCHAR")),
            Collation::kNone);
  EXPECT_EQ(coalesce(CastExpressionExp(Collate(text, "binary"), "VARCHAR")),
            Collation::kNone);
  EXPECT_EQ(coalesce(Collate(CastExpressionExp(text, "VARCHAR"), "binary")),
            Collation::kBinary);
}

TEST(CollationPropertyTest, StorageAndDefaultPlansReportTheEngineDefault) {
  // Every scan / index order is a byte order, so it reports kNone (the engine
  // default) and never claims a collation it did not produce.
  EXPECT_EQ(Leaf()->OrderCollation(), Collation::kNone);
  Plan sorted =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{BinarySortKey()});
  EXPECT_EQ(sorted->OrderCollation(), Collation::kNone);
  Plan topn = std::make_shared<TopNPlan>(
      Leaf(),
      std::vector<TopNKey>{TopNKey{.expression = NameKey(),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = Collation::kNone}},
      3, 0);
  EXPECT_EQ(topn->OrderCollation(), Collation::kNone);
}

TEST(CollationPropertyTest, CollatedSortAndTopNReportTheirCollation) {
  Plan sorted =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  EXPECT_EQ(sorted->OrderCollation(), Collation::kCaseInsensitive);
  Plan topn = std::make_shared<TopNPlan>(
      Leaf(), std::vector<TopNKey>{CiTopNKey()}, 3, 0);
  EXPECT_EQ(topn->OrderCollation(), Collation::kCaseInsensitive);
}

TEST(CollationPropertyTest, OneCollatedKeyMakesTheWholeOrderCollated) {
  // A sort compares its keys left to right, so the delivered ordering is
  // case-insensitive as soon as one key asks for it.
  Plan sorted = std::make_shared<SortPlan>(
      Leaf(), std::vector<SortKey>{BinarySortKey(), CiSortKey()});
  EXPECT_EQ(sorted->OrderCollation(), Collation::kCaseInsensitive);
  Plan topn = std::make_shared<TopNPlan>(
      Leaf(),
      std::vector<TopNKey>{TopNKey{.expression = NameKey(),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = Collation::kNone},
                           CiTopNKey()},
      3, 0);
  EXPECT_EQ(topn->OrderCollation(), Collation::kCaseInsensitive);
}

TEST(CollationPropertyTest, RowShapingWrappersForwardTheCollation) {
  // A projection renames columns but preserves the order (and the collation
  // it was produced under), so the wrappers must forward the claim instead of
  // silently degrading it to the engine default.
  Plan sorted =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  Plan projected = std::make_shared<ProjectionPlan>(
      sorted,
      std::vector<NamedExpression>{NamedExpression("$order0", NameKey())});
  Plan selected =
      std::make_shared<SelectionPlan>(projected, ColumnValueExp("k"), Stats());
  Plan limited = std::make_shared<LimitPlan>(selected, 10, 0);
  EXPECT_EQ(projected->OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_EQ(selected->OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_EQ(limited->OrderCollation(), Collation::kCaseInsensitive);
}

// ------------------------------------------------ satisfying a requirement --

TEST(CollationPropertyTest, ACollatedPlanOnlySatisfiesACollatedRequirement) {
  Plan collated =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  Plan binary =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{BinarySortKey()});
  // A case-insensitive order is NOT a binary order: under 'und:ci' 'a' sorts
  // before 'B', under binary 'B' sorts before 'a'.
  EXPECT_TRUE(SatisfiesOrderingCollation(collated, Required("und:ci")));
  EXPECT_FALSE(SatisfiesOrderingCollation(collated, Required("")));
  EXPECT_FALSE(SatisfiesOrderingCollation(collated, Required("binary")));
  // An explicit 'binary' requirement and the engine default ask for the same
  // byte order, so either plan satisfies both.
  EXPECT_TRUE(SatisfiesOrderingCollation(binary, Required("")));
  EXPECT_TRUE(SatisfiesOrderingCollation(binary, Required("binary")));
  EXPECT_FALSE(SatisfiesOrderingCollation(binary, Required("und:ci")));
  // Every non-'binary' spec resolves to the same case-insensitive collator, so
  // a plan built for one of them serves them all (there is no locale collation
  // in this engine to distinguish them).
  EXPECT_TRUE(SatisfiesOrderingCollation(collated, Required("und:cs")));
  EXPECT_TRUE(SatisfiesOrderingCollation(collated, Required("en_US")));
  // A storage order is byte order, so it satisfies exactly the default.
  EXPECT_TRUE(SatisfiesOrderingCollation(Leaf(), Required("")));
  EXPECT_FALSE(SatisfiesOrderingCollation(Leaf(), Required("und:ci")));
  EXPECT_FALSE(SatisfiesOrderingCollation(nullptr, Required("")));
}

TEST(CollationPropertyTest, ACollatedRequirementPartitionsTheMemoKey) {
  // The requirement is part of the property key, so a group searched for a
  // case-insensitive order and the same group searched for a binary order get
  // separate best-plan entries instead of sharing one answer.
  const PhysicalProperties ci = Required("und:ci");
  const PhysicalProperties binary = Required("");
  EXPECT_NE(ci.Key(), binary.Key());
  EXPECT_NE(ci, binary);
  EXPECT_EQ(binary, Required(""));
  EXPECT_EQ(ci.Key(), Required("und:ci").Key());
}

TEST(CollationPropertyTest, ProvidedPropertiesCarryTheRequestCollation) {
  Plan collated =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  PlanAlternative alternative;
  alternative.plan = collated;
  alternative.rule_name = "sort";
  // With a collated requirement the order is provided, and the provided
  // properties echo the collation it was provided in.
  AttachPlanExplainInfo(alternative, Required("und:ci"), RuleContext::Empty());
  EXPECT_EQ(alternative.provided_properties.ordering,
            (std::vector<ColumnName>{ColumnName("name")}));
  EXPECT_EQ(alternative.provided_properties.collation, "und:ci");

  // The same plan under a binary requirement cannot serve it: the claim is
  // dropped (including the collation) instead of advertising an order the
  // consumer may not use.
  PlanAlternative mismatched;
  mismatched.plan = collated;
  mismatched.rule_name = "sort";
  AttachPlanExplainInfo(mismatched, Required(""), RuleContext::Empty());
  EXPECT_TRUE(mismatched.provided_properties.ordering.empty());
  EXPECT_TRUE(mismatched.provided_properties.collation.empty());
}

TEST(CollationPropertyTest, ExplainTextNamesTheCollationOnlyWhenSet) {
  Plan collated =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  PlanAlternative alternative;
  alternative.plan = collated;
  alternative.rule_name = "sort";
  AttachPlanExplainInfo(alternative, Required("und:ci"), RuleContext::Empty());
  const PlanExplainInfo& info = alternative.plan->ExplainInfo();
  EXPECT_NE(info.required_properties.find("collation=und:ci"),
            std::string::npos);
  EXPECT_NE(info.provided_properties.find("collation=und:ci"),
            std::string::npos);

  PlanAlternative binary;
  binary.plan = collated;
  binary.rule_name = "sort";
  AttachPlanExplainInfo(binary, Required(""), RuleContext::Empty());
  EXPECT_EQ(binary.plan->ExplainInfo().required_properties.find("collation="),
            std::string::npos);
}

TEST(CollationPropertyTest, PerKeyCollationDistinguishesMixedOrderings) {
  Plan mixed = std::make_shared<SortPlan>(
      Leaf(), std::vector<SortKey>{BinarySortKey(), CiSortKey()});
  PhysicalProperties req_match;
  req_match.ordering = {ColumnName("name"), ColumnName("name")};
  req_match.sort_ascending = {true, true};
  req_match.sort_collations = {"", "und:ci"};

  PhysicalProperties req_swapped = req_match;
  req_swapped.sort_collations = {"und:ci", ""};

  PhysicalProperties req_all_bin = req_match;
  req_all_bin.sort_collations = {"", ""};

  EXPECT_NE(req_match.Key(), req_swapped.Key());
  EXPECT_NE(req_match.Key(), req_all_bin.Key());
  EXPECT_TRUE(SatisfiesOrderingCollation(mixed, req_match));
  EXPECT_FALSE(SatisfiesOrderingCollation(mixed, req_swapped));
  EXPECT_FALSE(SatisfiesOrderingCollation(mixed, req_all_bin));
}

TEST(CollationPropertyTest,
     SingleKeyRequirementUsesOrderCollationAtNotSummary) {
  Plan mixed = std::make_shared<SortPlan>(
      Leaf(), std::vector<SortKey>{BinarySortKey(), CiSortKey()});
  ASSERT_EQ(mixed->OrderCollation(), Collation::kCaseInsensitive);
  ASSERT_EQ(mixed->OrderCollationAt(0), Collation::kNone);

  PhysicalProperties req_ci;
  req_ci.ordering = {ColumnName("name")};
  req_ci.sort_ascending = {true};
  req_ci.collation = "und:ci";

  PhysicalProperties req_bin = req_ci;
  req_bin.collation = "";

  EXPECT_FALSE(SatisfiesOrderingCollation(mixed, req_ci));
  EXPECT_TRUE(SatisfiesOrderingCollation(mixed, req_bin));
}

TEST(CollationPropertyTest, BandJoinAndWindowCollationOverrides) {
  Plan ci_left =
      std::make_shared<SortPlan>(Leaf(), std::vector<SortKey>{CiSortKey()});
  const std::vector<ColumnName> keys{ColumnName("k")};
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp("k"), BinaryOperation::kLessThan, ColumnValueExp("k"));

  const BandJoinPlan inner(ci_left, keys, Leaf(), keys, JoinKind::kInner,
                           BinaryOperation::kLessThan, pred);
  EXPECT_EQ(inner.OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_EQ(inner.OrderCollationAt(0), Collation::kCaseInsensitive);
  for (const JoinKind kind : {JoinKind::kLeftOuter, JoinKind::kRightOuter,
                              JoinKind::kFullOuter, JoinKind::kSingle}) {
    const BandJoinPlan outer(ci_left, keys, Leaf(), keys, kind,
                             BinaryOperation::kLessThan, pred);
    EXPECT_EQ(outer.OrderCollation(), Collation::kNone);
    EXPECT_EQ(outer.OrderCollationAt(0), Collation::kNone);
  }

  auto win_fn = std::make_shared<WindowFunctionCallExpression>();
  win_fn->function = "ROW_NUMBER";
  win_fn->partition_by = {ColumnValueExp("name")};
  const WindowPlan mem_win(ci_left, {NamedExpression("$w", win_fn)});
  const WindowPlan spill_win(ci_left, {NamedExpression("$w", win_fn)},
                             WindowMemoryPolicy{.memory_budget_bytes = 64,
                                                .spill_partition_count = 4});

  EXPECT_FALSE(mem_win.SpillCapable());
  EXPECT_EQ(mem_win.OrderCollation(), Collation::kCaseInsensitive);
  EXPECT_EQ(mem_win.OrderCollationAt(0), Collation::kCaseInsensitive);
  EXPECT_TRUE(spill_win.SpillCapable());
  EXPECT_EQ(spill_win.OrderCollation(), Collation::kNone);
  EXPECT_EQ(spill_win.OrderCollationAt(0), Collation::kNone);
}

TEST(CollationPropertyTest, FullScanAndPinnedIndexScanOrderCollation) {
  constexpr auto kCiTag = static_cast<uint8_t>(Collation::kCaseInsensitive);
  auto db = Database::Create("coll_prop-" + RandomString()).MoveValue();
  {
    TransactionContext wtx = db->BeginContext();
    Column ci_pk("code", ValueType::kVarChar,
                 Constraint(Constraint::kPrimaryKey));
    ci_pk.SetCollation(kCiTag);
    ASSIGN_OR_ASSERT_FAIL(Table, ci_tbl,
                          db->CreateTable(wtx, Schema("ci_fs", {ci_pk})));
    for (const char* s : {"a", "B", "c"}) {
      ASSERT_SUCCESS(ci_tbl.Insert(wtx.txn_, Row({Value(s)})).GetStatus());
    }

    Column id_pk("id", ValueType::kInt64, Constraint(Constraint::kPrimaryKey));
    Column ci_uq("code", ValueType::kVarChar, Constraint(Constraint::kUnique));
    ci_uq.SetNotNull(true);
    ci_uq.SetCollation(kCiTag);
    ASSIGN_OR_ASSERT_FAIL(
        Table, two_tbl, db->CreateTable(wtx, Schema("two_cl", {id_pk, ci_uq})));
    ASSERT_SUCCESS(
        two_tbl.Insert(wtx.txn_, Row({Value(int64_t{1}), Value("a")}))
            .GetStatus());
    ASSERT_SUCCESS(
        two_tbl.Insert(wtx.txn_, Row({Value(int64_t{2}), Value("B")}))
            .GetStatus());
    ASSERT_SUCCESS(
        two_tbl.Insert(wtx.txn_, Row({Value(int64_t{3}), Value("c")}))
            .GetStatus());

    Column col_a("a", ValueType::kInt64);
    Column col_b("b", ValueType::kVarChar);
    col_b.SetCollation(kCiTag);
    ASSIGN_OR_ASSERT_FAIL(
        Table, pin_tbl, db->CreateTable(wtx, Schema("pin_t", {col_a, col_b})));
    ASSERT_SUCCESS(
        pin_tbl.Insert(wtx.txn_, Row({Value(int64_t{1}), Value("a")}))
            .GetStatus());
    ASSERT_SUCCESS(
        db->CreateIndex(wtx, "pin_t", IndexSchema("pin_ab", {0, 1})));
    ASSERT_SUCCESS(wtx.PreCommit());
  }
  {
    TransactionContext stx = db->BeginContext();
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "ci_fs"));
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "two_cl"));
    ASSERT_SUCCESS(db->RefreshStatistics(stx, "pin_t"));
    ASSERT_SUCCESS(stx.PreCommit());
  }

  TransactionContext rtx = db->BeginContext();
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("ci_fs"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          rtx.GetStats("ci_fs"));
    FullScanPlan fs(*tbl, *st);
    ASSERT_TRUE(fs.ReportsClusteredOrder());
    EXPECT_EQ(fs.OrderCollation(), Collation::kCaseInsensitive);
    EXPECT_EQ(fs.OrderCollationAt(0), Collation::kCaseInsensitive);
    EXPECT_EQ(fs.OrderCollationAt(1), Collation::kNone);
    fs.DisableClusteredOrder();
    EXPECT_EQ(fs.OrderCollation(), Collation::kNone);
    EXPECT_EQ(fs.OrderCollationAt(0), Collation::kNone);
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("two_cl"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          rtx.GetStats("two_cl"));
    const FullScanPlan fs(*tbl, *st);
    EXPECT_EQ(fs.ClusteredColumn(), 0);
    EXPECT_EQ(fs.OrderCollation(), Collation::kNone);
    EXPECT_TRUE(
        fs.IsOrderedBy({ColumnValueExp(ColumnName("two_cl", "id"))}, {true}));
    EXPECT_FALSE(
        fs.IsOrderedBy({ColumnValueExp(ColumnName("two_cl", "code"))}, {true}));
  }
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, rtx.GetTable("pin_t"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st,
                          rtx.GetStats("pin_t"));
    const Index& idx = tbl->GetIndex(0);
    const std::vector<Value> pin{Value(int64_t{1})};
    const std::vector<ColumnName> prov{ColumnName("pin_t", "b")};
    const Plan is_plan = std::make_shared<IndexScanPlan>(
        *tbl, idx, *st, pin, pin, true, nullptr, prov);
    const Plan ios_plan = std::make_shared<IndexOnlyScanPlan>(
        *tbl, idx, *st, pin, pin, true, nullptr, prov);

    const auto make_req = [](std::vector<ColumnName> ord,
                             std::vector<std::string> colls) {
      PhysicalProperties pp;
      pp.sort_ascending.assign(ord.size(), true);
      pp.ordering = std::move(ord);
      pp.sort_collations = std::move(colls);
      return pp;
    };

    for (const Plan& scan : {is_plan, ios_plan}) {
      EXPECT_TRUE(SatisfiesOrderingCollation(
          scan, make_req({ColumnName("pin_t", "b")}, {"und:ci"})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          scan, make_req({ColumnName("pin_t", "b")}, {""})));
      EXPECT_TRUE(SatisfiesOrderingCollation(
          scan, make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                         {"", "und:ci"})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          scan, make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                         {"", ""})));
      EXPECT_TRUE(SatisfiesOrderingCollation(
          scan, make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                         {"und:ci", "und:ci"})));

      const Plan distinct = std::make_shared<DistinctPlan>(scan);
      EXPECT_TRUE(SatisfiesOrderingCollation(
          distinct,
          make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                   {"", "und:ci"})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          distinct,
          make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                   {"und:ci", ""})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          distinct,
          make_req({ColumnName("pin_t", "a"), ColumnName("pin_t", "b")},
                   {"", ""})));

      const Plan renamed =
          std::make_shared<RelationRenamePlan>(scan, "al", "pin_t");
      EXPECT_TRUE(SatisfiesOrderingCollation(
          renamed, make_req({ColumnName("al", "a"), ColumnName("al", "b")},
                            {"", "und:ci"})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          renamed,
          make_req({ColumnName("al", "a"), ColumnName("al", "b")}, {"", ""})));

      const Plan projected = std::make_shared<ProjectionPlan>(
          renamed,
          std::vector<NamedExpression>{
              NamedExpression("pa", ColumnValueExp(ColumnName("al", "a"))),
              NamedExpression("pb", ColumnValueExp(ColumnName("al", "b")))});
      EXPECT_TRUE(SatisfiesOrderingCollation(
          projected, make_req({ColumnName("", "pa"), ColumnName("", "pb")},
                              {"", "und:ci"})));
      EXPECT_FALSE(SatisfiesOrderingCollation(
          projected,
          make_req({ColumnName("", "pa"), ColumnName("", "pb")}, {"", ""})));
    }
  }
  ASSERT_SUCCESS(rtx.Abort());
  db->DeleteAll();
}

TEST(CollationPropertyTest, KeyCanonicalizesBinaryAndAvoidsColTagCollision) {
  PhysicalProperties empty_coll;
  empty_coll.ordering = {ColumnName("name")};
  PhysicalProperties bin_coll = empty_coll;
  bin_coll.collation = "binary";
  PhysicalProperties bin_per_key = empty_coll;
  bin_per_key.sort_collations = {"BINARY"};

  EXPECT_EQ(empty_coll.Key(), bin_coll.Key());
  EXPECT_EQ(empty_coll.Key(), bin_per_key.Key());

  PhysicalProperties ci_summary = empty_coll;
  ci_summary.collation = "und:ci";
  PhysicalProperties ci_per_key = empty_coll;
  ci_per_key.sort_collations = {"UND:CI"};
  EXPECT_EQ(ci_summary.Key(), ci_per_key.Key());
  EXPECT_NE(ci_summary.Key(), empty_coll.Key());

  // Ordering on a column literally named "col" must never collide with the
  // `|col:<collation>` tag of an unordered property.
  PhysicalProperties ord_col;
  ord_col.ordering = {ColumnName("col")};
  PhysicalProperties unord_coll;
  unord_coll.collation = "a:f";
  PhysicalProperties unord_coll_eq;
  unord_coll_eq.collation = "a=?";
  EXPECT_NE(ord_col.Key(), unord_coll.Key());
  EXPECT_NE(ord_col.Key(), unord_coll_eq.Key());
}

TEST(CollationPropertyTest, ProjectionCalcSchemaPropagatesCollateExpression) {
  const Plan leaf = std::make_shared<ProjectionPlan>(
      Leaf(), std::vector<NamedExpression>{
                  NamedExpression("ci_col", Collate(NameKey(), "und:ci")),
                  NamedExpression("bin_col", Collate(NameKey(), "binary")),
                  NamedExpression("plain_col", NameKey())});

  const Schema& out = leaf->GetSchema();

  ASSERT_EQ(out.ColumnCount(), 3U);
  EXPECT_EQ(out.GetColumn(0).Type(), ValueType::kVarChar);
  EXPECT_EQ(static_cast<Collation>(out.GetColumn(0).GetCollation()),
            Collation::kCaseInsensitive);
  EXPECT_EQ(out.GetColumn(1).Type(), ValueType::kVarChar);
  EXPECT_EQ(static_cast<Collation>(out.GetColumn(1).GetCollation()),
            Collation::kBinary);
  EXPECT_EQ(static_cast<Collation>(out.GetColumn(2).GetCollation()),
            Collation::kNone);
}

}  // namespace tinylamb::cascades
