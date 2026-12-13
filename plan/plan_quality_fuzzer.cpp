/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/plan_quality_fuzzer.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "plan/cascades.hpp"
#include "plan/decision_trace.hpp"
#include "plan/implementation_rules.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::quality {
namespace {
namespace c = cascades;

bool Equal(double a, double b) {
  return std::abs(a - b) <= 1e-9 * std::max({1.0, std::abs(a), std::abs(b)});
}

// A table has n*n cells (x,y), each repeated k times. The diagonal
// variant moves each row's n cells onto y=x, preserving uniform marginals
// when hot=1. The x=0 stripe has an additional multiplicity of hot.
ColumnStats Stats(size_t rows, size_t n, size_t hot) {
  std::vector<ValueFrequency> mcv;
  if (hot > 1) mcv.push_back({Value(int64_t{0}), rows / (n - 1 + hot) * hot});
  return ColumnStats::FromRawParts(
      ValueType::kInt64, rows, 0, n,
      {{Value(int64_t{0}), Value(static_cast<int64_t>(n - 1)), rows, n}}, {},
      {}, std::move(mcv), 0.5);
}

enum class Variant { kBase, kRename, kReverse, kSubset, kSingleKey };

Report PlanCase(const Input& input, Variant variant, bool include_trace) {
  const size_t count = 2 + (input[0] & 1);
  const bool composite = (input[0] & 2) && variant != Variant::kSingleKey;
  const size_t n = 2 + input[1];
  const std::string x = variant == Variant::kRename ? "alpha" : "x";
  const std::string y = variant == Variant::kRename ? "beta" : "y";
  c::RuleContext context;
  std::vector<std::string> names;
  std::vector<c::ConjunctInfo> predicates;
  std::unordered_map<std::string, Schema> schemas;
  std::unordered_map<std::string, double> cardinalities;
  std::array<size_t, 3> repeats{}, hotness{};
  std::array<bool, 3> diagonals{};
  for (size_t i = 0; i < count; ++i) {
    const auto name =
        (variant == Variant::kRename ? "renamed_" : "r") + std::to_string(i);
    const bool diagonal = (input[0] & (16U << i)) != 0;
    const size_t repeat = size_t{1} << (input[2 + i] % (count == 2 ? 12 : 6));
    const size_t hot = 1 + input[5 + i] % 32;
    const size_t rows = n * repeat * (n - 1 + hot);
    repeats[i] = repeat;
    hotness[i] = hot;
    diagonals[i] = diagonal;
    Schema schema(name,
                  {Column(x, ValueType::kInt64), Column(y, ValueType::kInt64)});
    auto stats = std::make_shared<TableStatistics>(schema);
    stats->Assign(rows,
                  {Stats(rows, n, hot), Stats(rows, n, diagonal ? hot : 1)});
    context.tables.emplace(name, std::make_shared<Table>(schema, 0));
    context.statistics.emplace(name, std::move(stats));
    schemas.emplace(name, schema);
    cardinalities.emplace(name, static_cast<double>(rows));
    if (i > 0) {
      const auto& parent = names[(input[0] & 8) ? 0 : i - 1];
      const auto equate = [&](const std::string& key) {
        predicates.push_back(
            {BinaryExpressionExp(ColumnValueExp(ColumnName(parent, key)),
                                 BinaryOperation::kEquals,
                                 ColumnValueExp(ColumnName(name, key))),
             {parent, name}});
      };
      equate(x);
      if (composite) equate(y);
    }
    names.push_back(name);
  }
  if (variant == Variant::kReverse) std::ranges::reverse(predicates);
  c::Memo memo;
  memo.SetTableSchemas(std::move(schemas));
  memo.SetRelationRows(std::move(cardinalities));
  const auto root = memo.Build(names, predicates);
  c::PhysicalProperties required;
  if (input[0] & 4) required.ordering.emplace_back(names.front(), x);
  static const auto subset = [] {
    auto rules = DefaultImplementationRules();
    rules.Remove("merge_join");
    return rules;
  }();

  c::SearchEngine search(std::move(memo), c::RuleSet::Default());
  PlanDecisionTrace trace;
  const auto best = search.Optimize(
      root, required,
      variant == Variant::kSubset ? subset : DefaultImplementationRules(),
      context);
  Report result;
  // For each x all relations must agree on y for a composite join.
  // A single diagonal input leaves only y=x possible.
  const auto exact = [&](uint64_t mask) {
    double multiplicity = 1;
    double hot_product = 1;
    bool any_diagonal = false;
    for (size_t i = 0; i < count; ++i) {
      if (!(mask & (1U << i))) continue;
      any_diagonal |= diagonals[i];
      multiplicity *= static_cast<double>(
          repeats[i] * ((!composite || diagonals[i]) ? n : 1));
      hot_product *= static_cast<double>(hotness[i]);
    }
    return (static_cast<double>(n - 1) + hot_product) * multiplicity *
           static_cast<double>(composite && !any_diagonal ? n : 1);
  };
  result.actual = exact((1U << count) - 1);
  const auto fail = [&](std::string message) {
    result.failure = std::move(message);
    result.trace = trace.Json();
    return result;
  };
  if (!best || trace.Truncated() || trace.Decisions().empty() ||
      trace.Searches().size() != 1 || search.BudgetExhausted() ||
      search.OptimizeLimitReached() || search.ExploreLimitReached() ||
      search.GetMemo().Degraded() || search.RuleFailureCount()) {
    return fail("incomplete search");
  }
  for (const auto& decision : trace.Decisions()) {
    for (const auto& candidate : decision.candidates) {
      if (!candidate.rejection.empty()) {
        if (candidate.rejection.starts_with("nonfinite") ||
            candidate.rejection == "null_plan")
          return fail(candidate.rejection);
        continue;
      }
      ++result.candidates;
      if (!std::isfinite(candidate.rows) || candidate.rows < 0 ||
          candidate.local_cost < 0 || !std::isfinite(candidate.score) ||
          candidate.score < candidate.child_cost + candidate.local_cost)
        return fail("invalid estimate or cost");
      if (!decision.winner ||
          candidate.score < decision.candidates[*decision.winner].score)
        return fail("winner is not minimum score");
    }
  }
  const auto& decision = trace.Decisions().front();
  if (decision.group != root || !decision.winner)
    return fail("missing root winner");
  const auto& winner = decision.candidates[*decision.winner];
  if (!Equal(best->cost, winner.local_cost + winner.child_cost) ||
      !Equal(best->estimated_rows, winner.rows) ||
      best->expression_index != winner.expression)
    return fail("winner disagrees with returned plan");
  if (count == 3) {
    // Enumerate the two connected first joins. Also charge a Cartesian
    // first step if one was chosen. Names are created in memo bit order.
    const uint64_t second_edge = (input[0] & 8) ? 5U : 6U;
    result.best_intermediate = std::min(exact(3), exact(second_edge));
    for (const auto child : winner.children) {
      const auto& group = search.GetMemo().Get(child);
      if (group.relations.size() != 2) continue;
      if (group.relation_mask == 3 || group.relation_mask == second_edge) {
        result.intermediate = exact(group.relation_mask);
      } else {
        result.intermediate = 1;
        for (const auto& name : group.relations)
          result.intermediate *=
              static_cast<double>(context.statistics.at(name)->Rows());
      }
    }
    if (!result.intermediate) return fail("missing first join");
  }
  result.estimated = best->estimated_rows;
  result.score = winner.score;
  const double estimate = std::max(1.0, result.estimated);
  result.q_error = std::max(estimate / result.actual, result.actual / estimate);
  if (include_trace) result.trace = trace.Json();
  return result;
}
}  // namespace

std::string Hex(const Input& input) {
  std::string hex;
  constexpr char digits[] = "0123456789abcdef";
  for (auto b : input) {
    hex += digits[b >> 4];
    hex += digits[b & 15];
  }
  return hex;
}

Report Check(const Input& input, bool include_trace) {
  auto base = PlanCase(input, Variant::kBase, include_trace);
  Variant changed = Variant::kBase;
  if (!base.failure.empty()) return base;
  for (auto variant : {Variant::kRename, Variant::kReverse, Variant::kSubset,
                       Variant::kSingleKey}) {
    // Restriction and rule-set monotonicity are local checks. For three
    // relations changing a child winner can also change its parent's cost.
    if (variant == Variant::kSubset && (input[0] & 1)) continue;
    if (variant == Variant::kSingleKey && (input[0] & 3) != 2) continue;
    if (variant == Variant::kReverse && (input[0] & 3) == 0) continue;
    const auto other = PlanCase(input, variant, false);
    if (!other.failure.empty()) return other;
    if (variant == Variant::kSubset) {
      if (base.score > other.score && !Equal(base.score, other.score))
        base.failure = "adding merge_join raised the best score";
    } else if (variant == Variant::kSingleKey) {
      if (base.estimated > other.estimated &&
          !Equal(base.estimated, other.estimated))
        base.failure = "second equality raised cardinality";
    } else {
      const auto ratio = [](double a, double b) {
        if (Equal(a, b)) return 1.0;
        return std::max(a, b) / std::max(1e-12, std::min(a, b));
      };
      const double drift = std::max(ratio(base.score, other.score),
                                    ratio(base.estimated, other.estimated));
      if (drift > base.drift) {
        base.drift = drift;
        base.variant = variant == Variant::kRename ? "rename" : "permutation";
        changed = variant;
      }
    }
    if (!base.failure.empty()) {
      if (base.trace.empty())
        base.trace = PlanCase(input, Variant::kBase, true).trace;
      base.trace += "\n" + PlanCase(input, variant, true).trace;
      break;
    }
  }
  if (include_trace && base.failure.empty() && changed != Variant::kBase)
    base.trace += "\n" + PlanCase(input, changed, true).trace;
  return base;
}
}  // namespace tinylamb::quality
