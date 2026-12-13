/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/decision_trace.hpp"

#include <cmath>
#include <cstdio>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <utility>

#include "common/json_string.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {
namespace {
thread_local PlanDecisionTrace* current_trace = nullptr;
using json_text::EncodeJsonString;
}  // namespace

PlanDecisionTrace::PlanDecisionTrace(size_t max_events)
    : previous_(current_trace), remaining_(max_events) {
  current_trace = this;
}
PlanDecisionTrace::~PlanDecisionTrace() { current_trace = previous_; }
PlanDecisionTrace* PlanDecisionTrace::Current() { return current_trace; }

bool PlanDecisionTrace::Admit() {
  if (remaining_ == 0) {
    truncated_ = true;
    return false;
  }
  --remaining_;
  return true;
}

PlanDecision* PlanDecisionTrace::Begin(
    size_t group, std::string required,
    const std::vector<std::string>& relations) {
  if (!Admit()) return nullptr;
  decisions_.push_back({group, std::move(required), relations, {}, {}});
  return &decisions_.back();
}

void PlanDecisionTrace::Finish(SearchOutcome outcome) {
  if (Admit()) searches_.push_back(outcome);
}

void PlanDecisionTrace::Route(size_t invocation, std::string_view path,
                              std::string_view outcome) {
  if (Admit()) {
    routes_.push_back({invocation, std::string(path), std::string(outcome)});
  }
}

void PlanDecisionTrace::RecordFilter(RuntimeFilterDecision decision) {
  if (!Admit()) {
    return;
  }
  if (decision.invocation == 0) {
    decision.invocation = active_invocation_;
  }
  filters_.push_back(std::move(decision));
}

void PlanDecisionTrace::RecordWork(ExecutionWorkSummary summary) {
  if (!Admit()) {
    return;
  }
  if (summary.invocation == 0) {
    summary.invocation = active_invocation_;
  }
  work_.push_back(std::move(summary));
}

std::string PlanDecisionTrace::Json() const {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << std::boolalpha
      << std::setprecision(std::numeric_limits<double>::max_digits10);
  const auto number = [&](double value) {
    if (std::isfinite(value))
      out << value;
    else
      out << "null";
  };
  const auto opt_count = [&](const std::optional<size_t>& value) {
    if (value.has_value())
      out << *value;
    else
      out << R"("unknown")";
  };
  out << R"({"plan_trace":1,"truncated":)" << truncated_ << R"(,"searches":[)";
  for (const auto& s : searches_) {
    if (&s != &searches_.front()) out << ',';
    out << R"({"root":)" << s.root << R"(,"found":)" << s.found
        << R"(,"budget_exhausted":)" << s.budget_exhausted
        << R"(,"exploration_limit":)" << s.exploration_limit
        << R"(,"optimization_limit":)" << s.optimization_limit
        << R"(,"memo_degraded":)" << s.memo_degraded << R"(,"rule_failures":)"
        << s.rule_failures << R"(,"first_decision":)" << s.first_decision
        << R"(,"decision_count":)" << s.decision_count << '}';
  }
  out << R"(],"decisions":[)";
  for (const auto& d : decisions_) {
    if (&d != &decisions_.front()) out << ',';
    out << R"({"group":)" << d.group << R"(,"required":)"
        << EncodeJsonString(d.required) << R"(,"relations":[)";
    for (const auto& relation : d.relations) {
      if (&relation != &d.relations.front()) out << ',';
      out << EncodeJsonString(relation);
    }
    out << R"(],"winner":)";
    if (d.winner)
      out << *d.winner;
    else
      out << "null";
    out << R"(,"candidates":[)";
    for (size_t i = 0; i < d.candidates.size(); ++i) {
      const auto& c = d.candidates[i];
      if (i) out << ',';
      out << R"({"expression":)" << c.expression << R"(,"rule":)"
          << EncodeJsonString(c.rule) << R"(,"physical":)"
          << EncodeJsonString(c.physical) << R"(,"children":[)";
      for (size_t j = 0; j < c.children.size(); ++j) {
        if (j) out << ',';
        out << c.children[j];
      }
      out << R"(],"outcome":)";
      if (!c.rejection.empty()) {
        out << EncodeJsonString(c.rejection);
      } else {
        if (!d.winner)
          out << R"("incomplete")";
        else if (*d.winner == i)
          out << R"("selected")";
        else if (c.score == d.candidates[*d.winner].score)
          out << R"("tie")";
        else
          out << R"("higher_score")";
        out << R"(,"rows":)";
        number(c.rows);
        out << R"(,"local_cost":)";
        number(c.local_cost);
        out << R"(,"child_cost":)";
        number(c.child_cost);
        out << R"(,"ordering_penalty":)";
        number(c.score - (c.child_cost + c.local_cost));
        out << R"(,"score":)";
        number(c.score);
        if (!c.provenance.empty()) {
          out << R"(,"provenance":)" << EncodeJsonString(c.provenance);
        }
        if (c.max_regret_ratio > 1.0 || c.max_regret_loss > 0.0) {
          out << R"(,"max_regret_ratio":)";
          number(c.max_regret_ratio);
          out << R"(,"max_regret_loss":)";
          number(c.max_regret_loss);
        }
      }
      out << '}';
    }
    out << "]}";
  }
  out << R"(],"routes":[)";
  for (const auto& r : routes_) {
    if (&r != &routes_.front()) out << ',';
    out << R"({"invocation":)" << r.invocation << R"(,"path":)"
        << EncodeJsonString(r.path) << R"(,"outcome":)"
        << EncodeJsonString(r.outcome) << '}';
  }
  out << R"(],"filters":[)";
  for (const auto& f : filters_) {
    if (&f != &filters_.front()) out << ',';
    out << R"({"invocation":)" << f.invocation << R"(,"stage":)"
        << EncodeJsonString(f.stage) << R"(,"driver":)"
        << EncodeJsonString(f.driver) << R"(,"target":)"
        << EncodeJsonString(f.target) << R"(,"outcome":)"
        << EncodeJsonString(f.outcome) << R"(,"reason":)"
        << EncodeJsonString(f.reason) << R"(,"driver_rows":)" << f.driver_rows
        << R"(,"distinct_keys":)" << f.distinct_keys << R"(,"target_rows":)"
        << f.target_rows << R"(,"added_cost":)";
    number(f.added_cost);
    out << R"(,"saved_cost":)";
    number(f.saved_cost);
    out << R"(,"net_benefit":)";
    number(f.net_benefit);
    out << '}';
  }
  out << R"(],"work":[)";
  for (const auto& w : work_) {
    if (&w != &work_.front()) out << ',';
    out << R"({"invocation":)" << w.invocation << R"(,"engine":)"
        << EncodeJsonString(w.engine) << R"(,"output_rows":)" << w.output_rows
        << R"(,"scan_rows":)";
    opt_count(w.scan_rows);
    out << R"(,"scan_values_decoded":)";
    opt_count(w.scan_values_decoded);
    out << R"(,"join_comparisons":)";
    opt_count(w.join_comparisons);
    out << R"(,"key_filter_rejected":)";
    opt_count(w.key_filter_rejected);
    out << R"(,"spill_bytes_written":)";
    opt_count(w.spill_bytes_written);
    out << R"(,"peak_resident_bytes":)";
    opt_count(w.peak_resident_bytes);
    out << R"(,"effective_dop":)" << w.effective_dop << '}';
  }
  out << "]}";
  return out.str();
}

AutomaticPlanTrace::AutomaticPlanTrace() {
  static const bool enabled =
      platform::GetEnv("TINYLAMB_PLAN_TRACE") != nullptr;
  if (enabled && !PlanDecisionTrace::Current()) {
    capture_ = std::make_unique<PlanDecisionTrace>();
  }
}

AutomaticPlanTrace::~AutomaticPlanTrace() {
  if (capture_) {
    try {
      std::fprintf(stderr, "%s\n", capture_->Json().c_str());
    } catch (...) {
      // A diagnostic failure must not mask a query error.
    }
  }
}
}  // namespace tinylamb
