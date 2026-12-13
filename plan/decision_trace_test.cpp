/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/decision_trace.hpp"

#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "gtest/gtest.h"
#include "plan/cascades.hpp"
#include "plan/values_plan.hpp"

namespace tinylamb::cascades {
namespace {
std::optional<BestPlan> Choose() {
  Memo memo;
  const auto root = memo.Build({"t"});
  RuleSet rules;
  SearchEngine search(std::move(memo), rules);
  PhysicalProperties required;
  required.ordering.emplace_back("t", "key");
  return search.Optimize(
      root, required,
      [](GroupId, const Memo&, const LogicalExpression&,
         const std::vector<BestPlan>&, const PhysicalProperties&,
         const RuleContext&) {
        auto unordered =
            std::make_shared<ValuesPlan>(Schema{}, std::vector<Row>{});
        auto ordered = std::make_shared<DummyScanPlan>();
        return std::vector<PlanAlternative>{
            {unordered, 1, 8, "unsorted"},
            {ordered, 20, 1, "expensive"},
            {ordered, 2, 1, "ordered"},
            {ordered, 2, 1, "tied"},
            {ordered, std::numeric_limits<double>::infinity(), 1, "invalid"},
            {nullptr, 0, 0, "missing"}};
      },
      RuleContext::Empty());
}

TEST(PlanDecisionTraceTest, RecordsFinalWinnerTiesAndOrderingPenalty) {
  const auto baseline = Choose();
  PlanDecisionTrace trace;

  const auto best = Choose();

  ASSERT_TRUE(best && baseline);
  EXPECT_EQ(best->cost, baseline->cost);
  EXPECT_EQ(best->plan->ExplainInfo().rule_name, "ordered");
  ASSERT_EQ(trace.Searches().size(), 1U);
  ASSERT_EQ(trace.Decisions().size(), 1U);
  const auto& d = trace.Decisions().front();
  EXPECT_EQ(d.winner, 2U);
  ASSERT_EQ(d.candidates.size(), 6U);
  EXPECT_EQ(d.candidates[0].score, 25);
  EXPECT_EQ(d.candidates[4].rejection, "nonfinite_local_cost");
  EXPECT_EQ(d.candidates[5].rejection, "null_plan");
  EXPECT_NE(trace.Json().find(R"("outcome":"tie")"), std::string::npos);
  EXPECT_NE(trace.Json().find(R"("ordering_penalty":24)"), std::string::npos);
}

TEST(PlanDecisionTraceTest, LimitedCaptureNeverReportsDisplacedWinner) {
  PlanDecisionTrace trace(2);

  auto best = Choose();

  ASSERT_TRUE(best);
  EXPECT_EQ(best->cost, 2);
  EXPECT_TRUE(trace.Truncated());
  ASSERT_EQ(trace.Decisions().size(), 1U);
  EXPECT_FALSE(trace.Decisions().front().winner);
}

TEST(PlanDecisionTraceTest, NestedAndConcurrentCapturesAreIndependent) {
  PlanDecisionTrace outer;
  bool isolated = false;

  {
    PlanDecisionTrace inner;
    std::thread worker(
        [&] { isolated = PlanDecisionTrace::Current() == nullptr; });
    worker.join();
    ASSERT_TRUE(Choose());
    EXPECT_EQ(inner.Searches().size(), 1U);
  }
  outer.Route(1, "a\"b\n", "selected");
  outer.RecordFilter(RuntimeFilterDecision{
      .invocation = 1,
      .stage = "build_input_direct",
      .driver = "dim",
      .target = "fact",
      .outcome = "built",
      .reason = "positive_net_benefit",
      .driver_rows = 64,
      .distinct_keys = 64,
      .target_rows = 4096,
      .added_cost = 120.5,
      .saved_cost = 4800.0,
      .net_benefit = 4679.5,
  });
  outer.RecordWork(ExecutionWorkSummary{
      .invocation = 1,
      .engine = "relational",
      .output_rows = 64,
      .scan_rows = 4160,
      .scan_values_decoded = 256,
      .join_comparisons = 64,
      .key_filter_rejected = 4032,
      .spill_bytes_written = std::nullopt,
      .peak_resident_bytes = std::nullopt,
      .effective_dop = 4,
  });

  EXPECT_TRUE(isolated);
  EXPECT_EQ(PlanDecisionTrace::Current(), &outer);
  EXPECT_TRUE(outer.Searches().empty());
  EXPECT_EQ(outer.Filters().size(), 1U);
  EXPECT_EQ(outer.Work().size(), 1U);
  EXPECT_NE(outer.Json().find(R"(a\"b\n)"), std::string::npos);
  EXPECT_NE(outer.Json().find(R"("outcome":"built")"), std::string::npos);
  EXPECT_NE(outer.Json().find(R"("spill_bytes_written":"unknown")"),
            std::string::npos);
}

TEST(PlanDecisionTraceTest,
     ElidedParentDoesNotOverwriteSharedChildExplainInfo) {
  Memo memo;
  const GroupId child = memo.Build({"t"});
  const GroupId parent = memo.EnsureDerivedGroup({"t"}, "elided_sort_parent");
  memo.AddExpression(
      parent, LogicalExpression{
                  .operation = LogicalOperator::kSort,
                  .children = {child},
                  .target_list = {NamedExpression("c", ColumnValueExp("c"))},
                  .sort_ascending = {true}});
  RuleSet rules;
  SearchEngine search(std::move(memo), rules);

  const auto best = search.Optimize(
      parent, PhysicalProperties{},
      [](GroupId, const Memo&, const LogicalExpression& expression,
         const std::vector<BestPlan>& children, const PhysicalProperties&,
         const RuleContext&) -> std::vector<PlanAlternative> {
        if (expression.operation == LogicalOperator::kScan) {
          return {{std::make_shared<DummyScanPlan>(), 1.0, 1.0, "leaf_scan"}};
        }
        if (expression.operation == LogicalOperator::kSort &&
            !children.empty()) {
          return {{children[0].plan, 0.0, children[0].estimated_rows,
                   "elided_sort"}};
        }
        return {};
      },
      RuleContext::Empty());

  ASSERT_TRUE(best.has_value());
  ASSERT_NE(best->plan, nullptr);
  EXPECT_EQ(best->plan->ExplainInfo().rule_name, "leaf_scan");
}
}  // namespace
}  // namespace tinylamb::cascades
