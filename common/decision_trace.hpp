/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_DECISION_TRACE_HPP
#define TINYLAMB_COMMON_DECISION_TRACE_HPP

#include <cstddef>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

// One invocation of physical selection, not necessarily part of the final tree.
// Child cost excludes an unbuilt ordering enforcer, just as in BestPlan.
struct PlanCandidate {
  size_t expression{};
  std::string rule;
  std::string physical;
  std::vector<size_t> children;
  double rows{};
  double local_cost{};
  double child_cost{};
  double score{};
  std::string rejection{};
  std::string provenance{};
  double max_regret_ratio{1.0};
  double max_regret_loss{0.0};
};

struct PlanDecision {
  size_t group{};
  std::string required;
  std::vector<std::string> relations;
  std::vector<PlanCandidate> candidates;
  std::optional<size_t> winner{};
};

struct SearchOutcome {
  size_t root{};
  bool found{};
  bool budget_exhausted{};
  bool exploration_limit{};
  bool optimization_limit{};
  bool memo_degraded{};
  size_t rule_failures{};
  size_t first_decision{};
  size_t decision_count{};
};

struct RouteDecision {
  size_t invocation{};
  std::string path;
  std::string outcome;
};

struct RuntimeFilterDecision {
  size_t invocation{};
  std::string stage;
  std::string driver;
  std::string target;
  std::string outcome;
  std::string reason;
  size_t driver_rows{};
  size_t distinct_keys{};
  size_t target_rows{};
  double added_cost{};
  double saved_cost{};
  double net_benefit{};
};

struct ExecutionWorkSummary {
  size_t invocation{};
  std::string engine;
  size_t output_rows{};
  std::optional<size_t> scan_rows{};
  std::optional<size_t> scan_values_decoded{};
  std::optional<size_t> join_comparisons{};
  std::optional<size_t> key_filter_rejected{};
  std::optional<size_t> spill_bytes_written{};
  std::optional<size_t> peak_resident_bytes{};
  size_t effective_dop{1};
};

// Scoped to the calling thread. Nested captures restore the previous sink.
// Own only diagnostic data, never plans, expressions or transaction state.
class PlanDecisionTrace {
 public:
  explicit PlanDecisionTrace(size_t max_events = 8192);
  ~PlanDecisionTrace();
  PlanDecisionTrace(const PlanDecisionTrace&) = delete;
  PlanDecisionTrace& operator=(const PlanDecisionTrace&) = delete;
  static PlanDecisionTrace* Current();

  [[nodiscard]] const auto& Decisions() const { return decisions_; }
  [[nodiscard]] const auto& Searches() const { return searches_; }
  [[nodiscard]] const auto& Routes() const { return routes_; }
  [[nodiscard]] const auto& Filters() const { return filters_; }
  [[nodiscard]] const auto& Work() const { return work_; }
  [[nodiscard]] bool Truncated() const { return truncated_; }
  [[nodiscard]] size_t ActiveInvocation() const noexcept {
    return active_invocation_;
  }
  [[nodiscard]] std::string Json() const;

  PlanDecision* Begin(size_t group, std::string required,
                      const std::vector<std::string>& relations);
  bool Admit();
  void Finish(SearchOutcome outcome);
  size_t NextInvocation() { return ++invocations_; }
  void Route(size_t invocation, std::string_view path,
             std::string_view outcome);
  void RecordFilter(RuntimeFilterDecision decision);
  void RecordWork(ExecutionWorkSummary summary);

 private:
  friend class ScopedTraceInvocation;
  PlanDecisionTrace* previous_;
  size_t remaining_;
  bool truncated_{false};
  size_t invocations_{};
  size_t active_invocation_{};
  // References stay valid across recursive optimization.
  std::deque<PlanDecision> decisions_;
  std::vector<SearchOutcome> searches_;
  std::vector<RouteDecision> routes_;
  std::vector<RuntimeFilterDecision> filters_;
  std::vector<ExecutionWorkSummary> work_;
};

class ScopedTraceInvocation {
 public:
  ScopedTraceInvocation(PlanDecisionTrace* trace, size_t invocation) noexcept
      : trace_(trace),
        previous_(trace != nullptr ? trace->active_invocation_ : 0) {
    if (trace_ != nullptr) {
      trace_->active_invocation_ = invocation;
    }
  }
  ScopedTraceInvocation(const ScopedTraceInvocation&) = delete;
  ScopedTraceInvocation& operator=(const ScopedTraceInvocation&) = delete;
  ~ScopedTraceInvocation() {
    if (trace_ != nullptr) {
      trace_->active_invocation_ = previous_;
    }
  }

 private:
  PlanDecisionTrace* trace_;
  size_t previous_;
};

// Install a temporary stderr sink only when requested and no caller owns one.
class AutomaticPlanTrace {
 public:
  AutomaticPlanTrace();
  ~AutomaticPlanTrace();

 private:
  std::unique_ptr<PlanDecisionTrace> capture_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_COMMON_DECISION_TRACE_HPP
