/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_QUERY_OVERFIT_WITNESS_TEST_HPP
#define TINYLAMB_QUERY_OVERFIT_WITNESS_TEST_HPP

#include <gtest/gtest.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "plan/decision_trace.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "type/row.hpp"

namespace tinylamb::overfit_guard {

// Hard modularity ceiling from overfit.md §8.4: any specialized rule or fast
// path must be demonstrable on at most 4 base table scan sites.
inline constexpr size_t kMaxFastPathWitnessTables = 4;

// Lexical SQL identifier renamer that preserves string literals, comments,
// numbers, and punctuation while mapping matching unquoted or backtick-quoted
// identifiers case-insensitively.
inline std::string RenameSqlIdentifiers(
    std::string_view sql,
    const std::unordered_map<std::string, std::string>& rename_map) {
  std::unordered_map<std::string, std::string> lowered;
  lowered.reserve(rename_map.size());
  for (const auto& [from, to] : rename_map) {
    lowered.emplace(AsciiToLower(from), to);
  }

  std::string out;
  out.reserve(sql.size() + 32);
  const size_t n = sql.size();
  size_t i = 0;
  while (i < n) {
    const char ch = sql[i];
    const char nxt = (i + 1 < n) ? sql[i + 1] : '\0';
    if (ch == '-' && nxt == '-') {
      while (i < n && sql[i] != '\n') {
        out.push_back(sql[i++]);
      }
    } else if (ch == '/' && nxt == '*') {
      out.push_back(sql[i++]);
      out.push_back(sql[i++]);
      while (i < n && !(sql[i] == '*' && i + 1 < n && sql[i + 1] == '/')) {
        out.push_back(sql[i++]);
      }
      if (i + 1 < n) {
        out.push_back(sql[i++]);
        out.push_back(sql[i++]);
      }
    } else if (ch == '\'' || ch == '"') {
      const char quote = ch;
      out.push_back(sql[i++]);
      while (i < n) {
        if (sql[i] == '\\' && i + 1 < n) {
          out.push_back(sql[i++]);
          out.push_back(sql[i++]);
          continue;
        }
        if (sql[i] == quote) {
          out.push_back(sql[i++]);
          if (i < n && sql[i] == quote) {
            out.push_back(sql[i++]);
            continue;
          }
          break;
        }
        out.push_back(sql[i++]);
      }
    } else if (ch == '`') {
      const size_t start = i + 1;
      size_t end = start;
      while (end < n && sql[end] != '`') {
        ++end;
      }
      if (end < n) {
        const std::string ident(sql.substr(start, end - start));
        const auto it = lowered.find(AsciiToLower(ident));
        out.push_back('`');
        out.append(it != lowered.end() ? it->second : ident);
        out.push_back('`');
        i = end + 1;
      } else {
        out.push_back(sql[i++]);
      }
    } else if (std::isalpha(static_cast<unsigned char>(ch)) != 0 || ch == '_') {
      const size_t start = i;
      while (i < n && (std::isalnum(static_cast<unsigned char>(sql[i])) != 0 ||
                       sql[i] == '_')) {
        ++i;
      }
      const std::string token(sql.substr(start, i - start));
      const auto it = lowered.find(AsciiToLower(token));
      out.append(it != lowered.end() ? it->second : token);
    } else if (std::isdigit(static_cast<unsigned char>(ch)) != 0) {
      while (i < n && (std::isalnum(static_cast<unsigned char>(sql[i])) != 0 ||
                       sql[i] == '.' || sql[i] == '_')) {
        out.push_back(sql[i++]);
      }
    } else {
      out.push_back(sql[i++]);
    }
  }
  return out;
}

namespace detail {

inline size_t CountTablesInSelect(
    const SelectStatement& stmt,
    const std::unordered_map<std::string, const SelectStatement*>& outer_ctes,
    std::unordered_set<std::string>* active_ctes);

inline size_t CountTablesInExpression(
    const Expression& expr,
    const std::unordered_map<std::string, const SelectStatement*>& ctes,
    std::unordered_set<std::string>* active_ctes) {
  if (!expr) {
    return 0;
  }
  size_t total = 0;
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression();
    if (q.Query()) {
      total += CountTablesInSelect(*q.Query(), ctes, active_ctes);
    }
    total += CountTablesInExpression(q.Test(), ctes, active_ctes);
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    total += CountTablesInExpression(child, ctes, active_ctes);
  }
  return total;
}

inline size_t CountTablesInSelect(
    const SelectStatement& stmt,
    const std::unordered_map<std::string, const SelectStatement*>& outer_ctes,
    std::unordered_set<std::string>* active_ctes) {
  auto ctes = outer_ctes;
  for (const auto& [name, body] : stmt.WithQueries()) {
    if (body) {
      ctes[AsciiToLower(name)] = body.get();
    }
  }

  size_t total = 0;
  for (const SelectSource& src : stmt.Sources()) {
    if (src.query) {
      total += CountTablesInSelect(*src.query, ctes, active_ctes);
    } else if (!src.table.empty()) {
      const std::string key = AsciiToLower(src.table);
      const auto it = ctes.find(key);
      if (it != ctes.end() && it->second != nullptr) {
        if (active_ctes->insert(key).second) {
          total += CountTablesInSelect(*it->second, ctes, active_ctes);
          active_ctes->erase(key);
        }
      } else {
        ++total;
      }
    }
    total += CountTablesInExpression(src.join_condition, ctes, active_ctes);
    total += CountTablesInExpression(src.unnest, ctes, active_ctes);
  }

  for (const NamedExpression& item : stmt.SelectList()) {
    total += CountTablesInExpression(item.expression, ctes, active_ctes);
  }
  total += CountTablesInExpression(stmt.WhereClause(), ctes, active_ctes);
  for (const Expression& g : stmt.GroupBy()) {
    total += CountTablesInExpression(g, ctes, active_ctes);
  }
  total += CountTablesInExpression(stmt.Having(), ctes, active_ctes);
  for (const auto& term : stmt.OrderBy()) {
    total += CountTablesInExpression(term.expression, ctes, active_ctes);
  }
  for (const auto& branch : stmt.UnionAll()) {
    if (branch) {
      total += CountTablesInSelect(*branch, ctes, active_ctes);
    }
  }
  return total;
}

}  // namespace detail

// Parses `sql` through the real GoogleSQL AST visitor and counts leaf base
// table references (expanding CTE references so wrapping an 11-table join in
// WITH clauses cannot bypass the <= 4-table modularity cap).
inline StatusOr<size_t> CountReferencedTablesInSql(std::string_view sql) {
  const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SQL parse failed: " + parsed.error);
  }
  ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                   GoogleSqlAstParser::Parse(parsed.ast));
  ASSIGN_OR_RETURN(std::unique_ptr<Statement>, stmt,
                   GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql));
  if (!stmt || stmt->Type() != StatementType::kSelect) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Witness SQL must be a SELECT statement");
  }
  const auto& select = dynamic_cast<const SelectStatement&>(*stmt);
  std::unordered_map<std::string, const SelectStatement*> empty_ctes;
  std::unordered_set<std::string> active_ctes;
  return detail::CountTablesInSelect(select, empty_ctes, &active_ctes);
}

inline Status CheckWitnessTableBudget(
    std::string_view sql, size_t max_tables = kMaxFastPathWitnessTables) {
  const size_t cap = std::min(max_tables, kMaxFastPathWitnessTables);
  ASSIGN_OR_RETURN(size_t, count, CountReferencedTablesInSql(sql));
  if (count == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Witness SQL references 0 base tables; must reference "
                       "1.." +
                           std::to_string(cap));
  }
  if (count > cap) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Witness SQL references " + std::to_string(count) +
                           " base table scans, exceeding the <= " +
                           std::to_string(cap) + " table modularity budget");
  }
  return Status::kSuccess;
}

struct TracedSqlExecution {
  std::vector<Row> rows;
  std::string explain_plan;
  std::string trace_json;
  std::string root_winner_rule;
  std::string root_winner_physical;
  double root_winner_score{0.0};
  double root_winner_rows{0.0};
  std::vector<std::string> winner_rules;
  std::vector<std::string> winner_physicals;
  std::vector<std::string> selected_routes;
  std::vector<PlanDecision> decisions;
  std::vector<RuntimeFilterDecision> filters;
  std::vector<ExecutionWorkSummary> work;
  size_t fused_sibling_aggregates{0};

  [[nodiscard]] bool HasWinnerRule(std::string_view rule) const {
    return std::ranges::any_of(winner_rules,
                               [&](const std::string& r) { return r == rule; });
  }
  [[nodiscard]] bool HasWinnerPhysicalSubstring(std::string_view needle) const {
    return std::ranges::any_of(winner_physicals, [&](const std::string& p) {
      return p.find(needle) != std::string::npos;
    });
  }
  [[nodiscard]] bool HasSelectedRoute(std::string_view route) const {
    return std::ranges::any_of(
        selected_routes, [&](const std::string& r) { return r == route; });
  }
};

inline void ExecuteDdlOrDml(SqlEngine& engine, TransactionContext& ctx,
                            const std::string& sql) {
  StatusOr<QueryResult> res = engine.Execute(ctx, sql);
  ASSERT_TRUE(res.HasValue()) << sql << " => " << engine.LastError() << " / "
                              << res.GetStatus().GetMessage();
  QueryResult qr = res.MoveValue();
  qr.Drain();
  ASSERT_EQ(qr.GetStatus(), Status::kSuccess)
      << sql << " => " << qr.GetStatus().GetMessage();
}

inline TracedSqlExecution RunTracedSelect(SqlEngine& engine,
                                          TransactionContext& ctx,
                                          const std::string& sql) {
  const bool prev_bypass = engine.BypassTemplateCache();
  engine.SetBypassTemplateCache(true);

  TracedSqlExecution out;
  {
    PlanDecisionTrace trace;
    StatusOr<QueryResult> res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << " => " << engine.LastError() << " / "
                                << res.GetStatus().GetMessage();
    if (!res.HasValue()) {
      engine.SetBypassTemplateCache(prev_bypass);
      return out;
    }
    out.fused_sibling_aggregates = engine.LastFusedSiblingAggregates();
    QueryResult qr = res.MoveValue();
    qr.ForEach([&](const Row& r) { out.rows.push_back(r); });
    EXPECT_EQ(qr.GetStatus(), Status::kSuccess)
        << sql << " => " << qr.GetStatus().GetMessage();

    EXPECT_FALSE(trace.Truncated());
    if (!trace.Searches().empty()) {
      const SearchOutcome& root_search = trace.Searches().front();
      if (root_search.first_decision < trace.Decisions().size()) {
        const PlanDecision& root_dec =
            trace.Decisions()[root_search.first_decision];
        if (root_dec.winner && *root_dec.winner < root_dec.candidates.size()) {
          const PlanCandidate& win = root_dec.candidates[*root_dec.winner];
          out.root_winner_rule = win.rule;
          out.root_winner_physical = win.physical;
          out.root_winner_score = win.score;
          out.root_winner_rows = win.rows;
        }
      }
    }
    for (const PlanDecision& dec : trace.Decisions()) {
      if (dec.winner && *dec.winner < dec.candidates.size()) {
        const PlanCandidate& win = dec.candidates[*dec.winner];
        out.winner_rules.push_back(win.rule);
        out.winner_physicals.push_back(win.physical);
      }
    }
    for (const RouteDecision& route : trace.Routes()) {
      if (route.outcome == "selected") {
        out.selected_routes.push_back(route.path);
      }
    }
    out.decisions.assign(trace.Decisions().begin(), trace.Decisions().end());
    out.filters.assign(trace.Filters().begin(), trace.Filters().end());
    out.work.assign(trace.Work().begin(), trace.Work().end());
    out.trace_json = trace.Json();
  }

  StatusOr<QueryResult> exp = engine.Execute(ctx, "EXPLAIN " + sql);
  if (exp.HasValue()) {
    std::ostringstream oss;
    QueryResult qr = exp.MoveValue();
    qr.ForEach([&](const Row& r) {
      for (const Value& val : r.values_) {
        if (val.type == ValueType::kVarChar) {
          oss << val.value.varchar_value << "\n";
        }
      }
    });
    out.explain_plan = oss.str();
  }

  engine.SetBypassTemplateCache(prev_bypass);
  return out;
}

inline std::vector<std::string> CanonicalizeRowsForMultiset(
    const std::vector<Row>& rows) {
  std::vector<std::string> formatted;
  formatted.reserve(rows.size());
  for (const Row& row : rows) {
    std::ostringstream oss;
    oss << row;
    formatted.push_back(oss.str());
  }
  std::ranges::sort(formatted);
  return formatted;
}

inline void ExpectRowsEquivalent(const std::vector<Row>& expected,
                                 const std::vector<Row>& actual,
                                 bool ordered_output,
                                 std::string_view context_label) {
  SCOPED_TRACE(context_label);
  ASSERT_EQ(actual.size(), expected.size());
  if (ordered_output) {
    for (size_t i = 0; i < expected.size(); ++i) {
      EXPECT_EQ(actual[i], expected[i]) << "row index " << i;
    }
  } else {
    EXPECT_EQ(CanonicalizeRowsForMultiset(actual),
              CanonicalizeRowsForMultiset(expected));
  }
}

inline void ExpectScoresClose(double expected, double actual,
                              std::string_view label) {
  const double scale = std::max({1.0, std::abs(expected), std::abs(actual)});
  EXPECT_LE(std::abs(expected - actual), 1e-9 * scale)
      << label << ": expected=" << expected << " actual=" << actual;
}

struct FastPathWitnessSpec {
  std::string name;
  size_t max_tables{kMaxFastPathWitnessTables};
  std::vector<std::string> positive_setup_sql;
  std::string minimal_witness_sql;
  std::unordered_map<std::string, std::string> rename_map;
  std::vector<std::string> counter_setup_sql;
  std::string counter_witness_sql;
  bool ordered_output{false};
  std::function<void(SqlEngine&)> configure_engine;
  std::function<void(SqlEngine&)> configure_baseline;
  std::function<bool(const TracedSqlExecution&)> target_fired;
};

// Mechanically verifies all five overfit.md §8.4 witness contracts:
//   1. Both minimal_witness_sql and counter_witness_sql reference <= 4 tables.
//   2. minimal_witness_sql actually fires the target specialization.
//   3. minimal_witness_sql matches the baseline path's output row-for-row.
//   4. Systematic identifier renaming of schema + query still fires the
//      specialization with identical result and zero Cascades score drift.
//   5. counter_witness_sql (different distribution / ordering / shape detail
//      within the <= 4-table budget) declines the specialization while still
//      matching the baseline output.
inline void VerifyFastPathWitnessContract(const FastPathWitnessSpec& spec) {
  SCOPED_TRACE("WitnessContract: " + spec.name);
  ASSERT_TRUE(static_cast<bool>(spec.target_fired));
  ASSERT_FALSE(spec.rename_map.empty());

  const Status pos_budget =
      CheckWitnessTableBudget(spec.minimal_witness_sql, spec.max_tables);
  ASSERT_EQ(pos_budget, Status::kSuccess) << pos_budget.GetMessage();
  const Status counter_budget =
      CheckWitnessTableBudget(spec.counter_witness_sql, spec.max_tables);
  ASSERT_EQ(counter_budget, Status::kSuccess) << counter_budget.GetMessage();

  const std::string renamed_witness_sql =
      RenameSqlIdentifiers(spec.minimal_witness_sql, spec.rename_map);
  ASSERT_NE(renamed_witness_sql, spec.minimal_witness_sql)
      << "rename_map must actually rename the minimal witness SQL";

  const auto run_scenario = [&](const std::vector<std::string>& setup_sql,
                                const std::string& query_sql,
                                bool use_baseline) -> TracedSqlExecution {
    const std::string db_path = "overfit_witness-" + RandomString();
    auto db = Database::Create(db_path).MoveValue();
    TracedSqlExecution result;
    {
      TransactionContext ctx = db->BeginContext();
      SqlEngine engine(*db);
      if (spec.configure_engine) {
        spec.configure_engine(engine);
      }
      for (const std::string& stmt : setup_sql) {
        ExecuteDdlOrDml(engine, ctx, stmt);
      }
      if (use_baseline && spec.configure_baseline) {
        spec.configure_baseline(engine);
      }
      result = RunTracedSelect(engine, ctx, query_sql);
    }
    db->DeleteAll();
    return result;
  };

  const TracedSqlExecution pos_exec =
      run_scenario(spec.positive_setup_sql, spec.minimal_witness_sql, false);
  EXPECT_TRUE(spec.target_fired(pos_exec))
      << "Minimal witness did not fire specialization; explain:\n"
      << pos_exec.explain_plan;

  if (spec.configure_baseline) {
    const TracedSqlExecution pos_base =
        run_scenario(spec.positive_setup_sql, spec.minimal_witness_sql, true);
    ExpectRowsEquivalent(pos_base.rows, pos_exec.rows, spec.ordered_output,
                         spec.name + " positive vs baseline");
  }

  std::vector<std::string> renamed_setup;
  renamed_setup.reserve(spec.positive_setup_sql.size());
  for (const std::string& s : spec.positive_setup_sql) {
    renamed_setup.push_back(RenameSqlIdentifiers(s, spec.rename_map));
  }
  const TracedSqlExecution renamed_exec =
      run_scenario(renamed_setup, renamed_witness_sql, false);
  EXPECT_TRUE(spec.target_fired(renamed_exec))
      << "Renamed minimal witness lost specialization; SQL: "
      << renamed_witness_sql << "\nexplain:\n"
      << renamed_exec.explain_plan;
  ExpectRowsEquivalent(pos_exec.rows, renamed_exec.rows, spec.ordered_output,
                       spec.name + " positive vs renamed");
  if (!pos_exec.root_winner_rule.empty()) {
    EXPECT_EQ(renamed_exec.root_winner_rule, pos_exec.root_winner_rule);
    ExpectScoresClose(pos_exec.root_winner_score,
                      renamed_exec.root_winner_score,
                      spec.name + " renamed root score");
  }

  const TracedSqlExecution counter_exec =
      run_scenario(spec.counter_setup_sql, spec.counter_witness_sql, false);
  EXPECT_FALSE(spec.target_fired(counter_exec))
      << "Counter-witness unexpectedly fired specialization; explain:\n"
      << counter_exec.explain_plan;

  if (spec.configure_baseline) {
    const TracedSqlExecution counter_base =
        run_scenario(spec.counter_setup_sql, spec.counter_witness_sql, true);
    ExpectRowsEquivalent(counter_base.rows, counter_exec.rows,
                         spec.ordered_output,
                         spec.name + " counter-witness vs baseline");
  }
}

}  // namespace tinylamb::overfit_guard

#endif  // TINYLAMB_QUERY_OVERFIT_WITNESS_TEST_HPP
