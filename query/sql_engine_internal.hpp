/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_QUERY_SQL_ENGINE_INTERNAL_HPP
#define TINYLAMB_QUERY_SQL_ENGINE_INTERNAL_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "query/plan_cache.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

class Database;
class Table;
class TransactionContext;

StatusOr<std::vector<ForeignKeyCheck>> ResolveForeignKeyChecks(
    TransactionContext& ctx, const Table& target);
StatusOr<std::vector<ReferencedByCheck>> ResolveReferencedByChecks(
    Database* database, TransactionContext& ctx, const Table& target);
Status ValidateNarrowInteger(const Column& column, const Value& value);

std::optional<Executor> ServeCompiledInsert(TransactionContext& ctx,
                                            const CompiledPlan& compiled,
                                            std::vector<Value> parameters);

struct SqlLiteralSlots {
  const std::vector<Value>* parameters = nullptr;
  size_t cursor = 0;
  bool ok = true;

  Expression Apply(const Expression& expression) {
    if (!ok || parameters == nullptr || !expression) {
      return expression;
    }
    bool local_ok = true;
    Expression slotted =
        SlotizeLiterals(expression, &cursor, &local_ok, parameters, nullptr);
    if (!local_ok) {
      ok = false;
      return expression;
    }
    return slotted;
  }
  [[nodiscard]] bool Complete() const {
    return ok && parameters != nullptr && cursor == parameters->size();
  }
};

std::vector<Expression> InstallPlanSlots(const Plan& plan,
                                         const std::vector<Value>& parameters);
CompiledPlanPtr RememberSpecializedPlan(
    const std::string& fingerprint, uint64_t epoch,
    std::vector<Value> parameters, CompiledPlan::Kind kind, Plan plan,
    std::shared_ptr<Table> table, const Database* database,
    const TransactionContext& ctx, std::vector<Expression> slots,
    std::vector<std::pair<std::string, uint64_t>> table_stats_epochs = {});
Executor RetainCompiledPlan(Executor executor, const CompiledPlanPtr& plan);

struct ExplainRequest {
  bool analyze{false};
  bool pipeline{false};
  bool ir{false};
  bool format_json{false};
  std::string_view query;
  std::string error;
};

std::optional<ExplainRequest> ParseExplain(std::string_view sql);
std::vector<Row> ExplainRows(std::string_view plan);
std::vector<ValueType> SchemaColumnTypes(const Schema& schema);
std::vector<Column> SchemaColumns(const Schema& schema);
Executor WithPlanExplain(Executor executor, Plan plan,
                         std::vector<ValueType>* output_types = nullptr,
                         std::vector<Column>* output_columns = nullptr,
                         bool root_rows_exact = true);
// Returns the wrapped inner executor when `exec` is a
// CeFeedbackObserverExecutor, or nullptr otherwise.
const ExecutorBase* UnwrapCeFeedbackObserver(const ExecutorBase* exec) noexcept;

// True iff `search.truncation_reason` contains only deterministic
// logical-exploration caps (step_budget_exhausted with matching consumed_steps,
// and/or pattern_match_truncated) and carries a cumulative cost, making the
// chosen plan eligible for session-only exact-SQL replay.
[[nodiscard]] bool IsBoundedExplorationTruncation(
    const PlanExplainInfo& search) noexcept;

struct AnalyzeTarget {
  std::string table;
  std::vector<std::string> columns;
};

struct AnalyzeRequest {
  std::vector<std::string> tables;
  std::vector<AnalyzeTarget> targets;
  std::optional<double> sample_rate;
  std::optional<size_t> sample_rows;
  bool full_scan{false};
  std::string error;
};

std::optional<AnalyzeRequest> ParseAnalyze(std::string_view sql);
StatusOr<Executor> ExecuteAnalyze(Database& database, TransactionContext& ctx,
                                  const AnalyzeRequest& request);

std::unique_ptr<RefreshMaterializedViewStatement> ParseRefreshMaterializedView(
    std::string_view sql, std::string* error_out);

struct CreateDropStatisticsRequest {
  bool is_drop{false};
  bool if_exists_or_not_exists{false};
  std::string stat_name;
  uint8_t kinds_mask{kExtStatKindAll};
  std::vector<std::string> columns;
  std::vector<std::string> expressions;
  std::string table;
  std::string error;
};

void EnsureExprStatCompilerRegistered(Database& database);

std::optional<CreateDropStatisticsRequest> ParseCreateDropStatistics(
    std::string_view sql);
StatusOr<Executor> ExecuteCreateDropStatistics(
    Database& database, TransactionContext& ctx,
    const CreateDropStatisticsRequest& request,
    std::string* affected_table_out = nullptr);
bool CanDecorrelateWhereClause(
    const Expression& where_clause,
    const std::unordered_set<std::string>& outer_names,
    TransactionContext* ctx = nullptr);

}  // namespace tinylamb

#endif  // TINYLAMB_QUERY_SQL_ENGINE_INTERNAL_HPP
