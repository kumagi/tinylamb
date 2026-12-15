/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#ifndef TINYLAMB_SQL_ENGINE_HPP
#define TINYLAMB_SQL_ENGINE_HPP

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/executor_base.hpp"
#include "plan/plan.hpp"
#include "query/query_data.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

class Database;
class Statement;
class SelectStatement;
class CreateTableStatement;
class DropTableStatement;
class CreateMaterializedViewStatement;
class DropMaterializedViewStatement;
class CreateViewStatement;
class DropViewStatement;
class CreateIndexStatement;
class DropIndexStatement;
class AlterTableStatement;
class InsertStatement;
class UpdateStatement;
class DeleteStatement;
class MergeStatement;
struct ExplainRequest;
class TransactionContext;
enum class StatementType : uint8_t;

struct SqlRuntimeStats {
  uint64_t prepare_ns{0};
  uint64_t collect_ns{0};
};

// Unified streaming result returned to CLI, pgwire and benchmarks. Consumers
// choose a sink, but preparation, row iteration and affected-row decoding no
// longer get reimplemented at every boundary.
class QueryResult {
 public:
  QueryResult(Executor executor, std::optional<StatementType> type,
              std::vector<std::string> column_names,
              std::vector<ValueType> column_types = {},
              std::vector<Column> columns = {})
      : executor_(std::move(executor)),
        statement_type_(type),
        column_names_(std::move(column_names)),
        column_types_(std::move(column_types)),
        columns_(std::move(columns)) {}

  bool Next(Row* row);
  // Lean proof:
  // lean/TinylambOpt/ResearchProofs/ColumnarToPgWireChunkedFramingEquiv.lean
  // (sound)
  size_t NextBatch(DataChunk* chunk, size_t max_rows = kDefaultVectorSize);
  // Streaming methods preserve rows emitted before a later executor failure.
  // Check GetStatus() after iteration before treating the result as complete.
  [[nodiscard]] Status GetStatus() const {
    return executor_ ? executor_->GetStatus() : Status::kSuccess;
  }
  size_t ForEach(const std::function<void(const Row&)>& sink);
  size_t Drain();
  std::vector<Row> Collect();
  int64_t AffectedRows();
  void Dump(std::ostream& output, int indent = 0) const;
  [[nodiscard]] const std::optional<StatementType>& Statement() const {
    return statement_type_;
  }
  [[nodiscard]] const std::vector<std::string>& ColumnNames() const {
    return column_names_;
  }
  // Declared output column types captured from the emitting plan. Empty when
  // the producing route has no plan-level schema (consumers must fall back to
  // row sampling). A kNull entry means "type unknown", not SQL NULL.
  [[nodiscard]] const std::vector<ValueType>& ColumnTypes() const {
    return column_types_;
  }
  [[nodiscard]] const std::vector<Column>& Columns() const { return columns_; }

 private:
  Executor executor_;
  std::optional<StatementType> statement_type_;
  std::vector<std::string> column_names_;
  std::vector<ValueType> column_types_;
  std::vector<Column> columns_;
};

class SqlEngine {
 public:
  explicit SqlEngine(Database& database);

  StatusOr<QueryResult> Execute(TransactionContext& ctx, std::string_view sql);
  StatusOr<Executor> Prepare(TransactionContext& ctx, std::string_view sql);
  // Parameterized SQL entrypoints using 1-based `$1..$N` placeholders mapped
  // to 0-based `parameters[i]`. Accepts `Value()` (`ValueType::kNull`) for
  // untyped `$N` probes and reuses cached template/compiled-plan slots on
  // repeat invocations without re-formatting SQL literals.
  StatusOr<Executor> PrepareParameterized(
      TransactionContext& ctx, std::string_view sql_with_dollar_params,
      const std::vector<Value>& parameters);
  StatusOr<QueryResult> ExecuteParameterized(
      TransactionContext& ctx, std::string_view sql_with_dollar_params,
      const std::vector<Value>& parameters);
  // Per-worker count of SqlEngine::Execute ingress calls, used by benchmark
  // integrity gates. Direct Prepare calls are planning operations and are not
  // included. The count advances before parsing/preparing, so exceptions do
  // not make an Execute invocation disappear from the measurement.
  [[nodiscard]] static uint64_t ThreadExecutionCount();
  static void SetThreadRuntimeProfiling(bool enabled);
  [[nodiscard]] static SqlRuntimeStats ThreadRuntimeStats();
  [[nodiscard]] const std::string& LastError() const { return last_error_; }
  // Byte offset of the input passed to the parser when the last parse failed.
  [[nodiscard]] std::optional<size_t> LastParseInputOffset() const {
    return last_parse_input_offset_;
  }
  // True only for the external parser child's transient start-up failures
  // (pipe/fork creation, worker spawn, deadline). These are safe to retry:
  // no statement was prepared, so no write could have been published.
  // Every other failure -- including a status-only failure that left
  // LastError() empty after a write was published -- must NOT be replayed.
  [[nodiscard]] bool LastErrorIsTransientParseFailure() const {
    return last_parse_failure_retryable_;
  }
  // Conservative certification of a parsed, table-free literal arithmetic
  // SELECT. Consumers may reuse a successful complete result under exact SQL.
  // Functions, variables, subqueries and statement modifiers never qualify.
  [[nodiscard]] bool LastQueryIsLiteralConstant() const {
    return last_query_is_literal_constant_;
  }
  [[nodiscard]] const std::optional<StatementType>& LastStatementType() const {
    return last_statement_type_;
  }
  // Target table of the most recent DDL/DML statement (INSERT target, UPDATE
  // target, DELETE FROM target, or the created table); used by the compliance
  // driver to inspect post-statement table state.
  [[nodiscard]] const std::string& LastDmlTable() const {
    return last_dml_table_;
  }
  [[nodiscard]] const std::vector<std::string>& ResultColumnNames() const {
    return result_column_names_;
  }
  // Number of sibling derived-aggregate fusions performed while preparing
  // the most recent statement (0 otherwise; see FuseSiblingDerivedAggregates).
  [[nodiscard]] size_t LastFusedSiblingAggregates() const {
    return fused_sibling_aggregates_;
  }
  // Number of shared-CTE restriction pushdowns performed while preparing the
  // most recent statement (0 otherwise; see PushSharedCteRestrictions).
  [[nodiscard]] size_t LastCteRestrictionPushdowns() const {
    return cte_restriction_pushdowns_;
  }
  // Number of inner-join prefix pull-ups performed in front of trailing LEFT
  // JOINs (including USING joins) while preparing the most recent statement.
  [[nodiscard]] size_t LastInnerPrefixPullups() const {
    return inner_prefix_pullups_;
  }

  // Speculative eager CTE drains during the most recent SELECT preparation.
  [[nodiscard]] size_t LastCteMaterializationAttempts() const {
    return cte_materialization_attempts_;
  }

  // Compliance-driver hook: when enabled, INSERT statements emulate
  // first_column_is_primary_key semantics (duplicate-key errors, and
  // IGNORE/UPDATE/REPLACE conflict handling). Off by default; plain heap
  // semantics otherwise.
  static void SetCompliancePrimaryKeyMode(bool enabled);
  [[nodiscard]] static bool CompliancePrimaryKeyMode();

  void SetForceRelationalFallback(bool force) {
    force_relational_fallback_ = force;
  }
  void SetForceCascadesGroupedRoute(bool force) {
    force_cascades_grouped_route_ = force;
  }
  [[nodiscard]] bool ForceCascadesGroupedRoute() const {
    return force_cascades_grouped_route_;
  }
  void SetBypassTemplateCache(bool bypass) { bypass_template_cache_ = bypass; }
  [[nodiscard]] bool BypassTemplateCache() const {
    return bypass_template_cache_;
  }
  void SetCapturePipelineExplain(bool enabled) noexcept {
    capture_pipeline_explain_ = enabled;
  }
  [[nodiscard]] bool CapturePipelineExplain() const noexcept {
    return capture_pipeline_explain_;
  }
  static void ClearTemplateCacheForTest();
  [[nodiscard]] static size_t TemplateCacheBytesForTest();
  [[nodiscard]] static size_t TemplateCacheCountForTest();
  // SELECT ... FOR UPDATE lock acquisition policy.  GoogleSQL has no
  // NOWAIT/SKIP LOCKED grammar (the frontend's parser stops at FOR UPDATE), so
  // the policy is an embedder knob rather than SQL syntax:
  //   kWait   - blocking acquisition (the default; the engine's 5s cap and
  //             deadlock-victim wounding apply).
  //   kNoWait - try-lock: a conflicting writer fails the statement at once with
  //             a kConflicts error, the same policy DELETE's source scan uses.
  // The mode is part of the compiled-plan cache key, so a cached plan can never
  // replay the other policy.
  enum class ForUpdateWaitMode { kWait, kNoWait };
  void SetForUpdateWaitMode(ForUpdateWaitMode mode) {
    for_update_wait_mode_ = mode;
  }
  [[nodiscard]] ForUpdateWaitMode ForUpdateWaitModeValue() const {
    return for_update_wait_mode_;
  }
  [[nodiscard]] bool ForceRelationalFallback() const {
    return force_relational_fallback_;
  }

 private:
  StatusOr<Executor> PrepareStatement(TransactionContext& ctx,
                                      std::unique_ptr<Statement> statement);

  // DDL statement execution methods (implemented in
  // query/sql_engine_statements.cpp)
  StatusOr<Executor> ExecuteCreateTable(TransactionContext& ctx,
                                        const CreateTableStatement& create);
  StatusOr<Executor> ExecuteDropTable(TransactionContext& ctx,
                                      const DropTableStatement& drop);
  StatusOr<Executor> ExecuteCreateMaterializedView(
      TransactionContext& ctx, const CreateMaterializedViewStatement& create);
  StatusOr<Executor> ExecuteDropMaterializedView(
      TransactionContext& ctx, const DropMaterializedViewStatement& drop);
  StatusOr<Executor> ExecuteCreateView(TransactionContext& ctx,
                                       const CreateViewStatement& create);
  StatusOr<Executor> ExecuteCreateObject(TransactionContext& ctx,
                                         const CreateObjectStatement& create);
  StatusOr<Executor> ExecuteDropView(TransactionContext& ctx,
                                     const DropViewStatement& drop);
  StatusOr<Executor> ExecuteCreateIndex(TransactionContext& ctx,
                                        const CreateIndexStatement& create);
  StatusOr<Executor> ExecuteDropIndex(TransactionContext& ctx,
                                      const DropIndexStatement& drop);
  StatusOr<Executor> ExecuteAlterTable(TransactionContext& ctx,
                                       const AlterTableStatement& alter);

  // DML statement execution methods (implemented in
  // query/sql_engine_statements.cpp)
  StatusOr<Executor> ExecuteInsert(TransactionContext& ctx,
                                   InsertStatement& insert);
  StatusOr<Executor> ExecuteUpdate(TransactionContext& ctx,
                                   UpdateStatement& update);
  StatusOr<Executor> ExecuteDelete(TransactionContext& ctx,
                                   const DeleteStatement& remove);

  // Utility statement execution methods (implemented in
  // query/sql_engine_statements.cpp)
  StatusOr<Executor> ExecuteExplain(
      TransactionContext& ctx, std::string_view sql,
      const ExplainRequest& explain, std::unique_ptr<Statement> statement,
      std::chrono::steady_clock::time_point planning_start);
  Status ExplainDmlPlanOnly(TransactionContext& ctx, const Statement& statement,
                            std::string* plan_text,
                            bool* has_pipeline = nullptr,
                            std::string* pipeline_text = nullptr);

  // Query planning orchestration for SELECT queries (in query/sql_engine.cpp)
  StatusOr<Executor> ExecuteSelect(TransactionContext& ctx,
                                   std::unique_ptr<SelectStatement> select);
  StatusOr<Executor> ExecuteSelectImpl(TransactionContext& ctx,
                                       std::unique_ptr<SelectStatement> select,
                                       Plan* derived_plan_out);
  [[nodiscard]] Status BuildSelectPlan(TransactionContext& ctx,
                                       std::unique_ptr<SelectStatement> select,
                                       Plan* plan_out);
  [[nodiscard]] PipelineContext::SubqueryExecuteFn MakeSubqueryExecutor() const;

  // Folds non-correlated `x IN (SELECT ...)` (and its negation) inside a
  // DML WHERE into a constant IN list by running the subquery once now.
  // The positional DML plans cannot evaluate a raw query expression: the
  // scalar evaluator raises "requires relational evaluation" (masks as a
  // runtime error) or the decorated semi-join drops row positions.
  // Correlated or failing inner statements stay untouched (fallback
  // behavior), never a wrong answer produced from this helper itself.
  StatusOr<Expression> DecorateDmlWhere(TransactionContext& ctx,
                                        const Expression& expression);

  // `x op ANY/ALL (SELECT ...)` non-correlated fold; see the definition.
  StatusOr<Expression> FoldQuantifiedComparison(TransactionContext& ctx,
                                                const QueryExpression& query);

  // M4: lifts every remaining non-recursive CTE into a shared eager cell
  // (planned + executed once via a fresh engine, scanned from every
  // reference site through kValues memo leaves). Atomic: any un-liftable CTE
  // keeps the whole layer mapped for the existing materialized path (the map
  // below is never disturbed, so the abort path is identical to never having
  // tried). Records covered CTE names in `lifted`. Clears the plan cache
  // fingerprint when cells are built (embedded rows are data, never
  // cacheable).
  void MaterializeCtes(SelectStatement* outer, TransactionContext& ctx,
                       LiftedCtes* lifted);

  // M4: references singly-used recursive CTEs as opaque memo leaves (the
  // fixpoint still executes through the proven worktable driver). Records
  // coverage in `lifted` and seals `fully_covered` last: routing treats a
  // covered map as vestigial.
  void LiftRecursiveCtes(SelectStatement* outer, LiftedCtes* lifted);

  // Cascades-route set operations: each operand runs through normal statement
  // routing (recursively) and the operands combine at the executor level with
  // INTERSECT binding tighter than UNION/EXCEPT.
  StatusOr<Executor> ExecuteSetOperation(const SelectStatement& select,
                                         TransactionContext& ctx);

  // MERGE INTO: materializes the source, classifies target/source rows
  // against the WHEN clauses, and applies the pending DML in one transaction.
  StatusOr<Executor> ExecuteMerge(TransactionContext& ctx,
                                  const MergeStatement& merge);

  // GROUP BY / HAVING / aggregate routing: optimizes the FROM + WHERE core
  // through Cascades and wraps it in a GroupByPlan finish node.
  // `lifted` and `derived_plans` carry non-catalog leaf schemas into Core;
  // when `derived_plan_out` is non-null, only a concrete physical Plan without
  // relational fallback (via `OptimizeGrouping`) is built.
  StatusOr<Executor> ExecuteGroupedSelect(
      const SelectStatement& select, TransactionContext& ctx,
      const LiftedCtes* lifted = nullptr,
      const std::unordered_map<std::string, Plan>* derived_plans = nullptr,
      Plan* derived_plan_out = nullptr);

  // Cascades routing for UNNEST queries: lowers UNNEST and lateral sources
  // into LogicalOperator::kUnnest over DummyScan/input plans.
  StatusOr<Executor> ExecuteUnnestSelect(const SelectStatement& select,
                                         TransactionContext& ctx);

  // Phase 2-1 compiled-plan cache. Returns a served Executor on a hit
  // (nullopt = miss or any doubt; callers fall back to the legacy path).
  std::optional<Executor> ServeFromPlanCache(
      TransactionContext& ctx, const std::string& fingerprint,
      const std::vector<Value>& parameters,
      bool require_immutable_exact_read = false);

  // Fingerprint/parameters of the statement currently being prepared; fill
  // sites inside PrepareStatement consult these. An empty fingerprint
  // disables fills (for example EXPLAIN). Replay eligibility is checked
  // separately so unsupported template shapes cannot use the binder.
  void set_plan_cache_candidate(std::string fingerprint,
                                std::vector<Value> parameters) {
    plan_cache_fingerprint_ = std::move(fingerprint);
    plan_cache_parameters_ = std::move(parameters);
  }
  void clear_plan_cache_candidate() {
    plan_cache_fingerprint_.clear();
    plan_cache_parameters_.clear();
  }
  // Disarms the fill sites no matter how Prepare() exits.
  class PlanCacheCandidateGuard {
   public:
    // Non-copyable by design: instances are owned by smart pointers and
    // referenced by raw pointers throughout the executor/graph object web.
    PlanCacheCandidateGuard(const PlanCacheCandidateGuard&) = delete;
    PlanCacheCandidateGuard& operator=(const PlanCacheCandidateGuard&) = delete;
    PlanCacheCandidateGuard(PlanCacheCandidateGuard&&) = delete;
    PlanCacheCandidateGuard& operator=(PlanCacheCandidateGuard&&) = delete;
    explicit PlanCacheCandidateGuard(SqlEngine* engine) : engine_(engine) {}
    ~PlanCacheCandidateGuard() { engine_->clear_plan_cache_candidate(); }

   private:
    SqlEngine* engine_;
  };

  // One Cascades plan of a grouped FROM+WHERE core, reused by later UNION
  // ALL branches (GROUPING SETS / ROLLUP / CUBE) whose required columns are
  // already in that plan. Cleared at each public Prepare.
  struct SharedGroupingCore {
    std::string fingerprint;
    Plan plan;
  };

  // Internal entry point for Prepare(): when `begin_timer` is false (used by
  // nested DDL validators such as CREATE VIEW / CREATE MATERIALIZED VIEW),
  // the outer statement's shared transaction deadline is preserved rather than
  // reset.
  struct PrecomputedTemplateArg;
  StatusOr<Executor> PrepareImpl(
      TransactionContext& ctx, std::string_view sql, bool begin_timer,
      const PrecomputedTemplateArg* precomputed_template = nullptr);

  // Re-registers persisted view definitions into the session ViewRegistry
  // when the catalog's schema epoch or session scope moved (CREATE/DROP VIEW
  // bump the epoch). The registry is thread_local, so the "registered at
  // (database, epoch, UdfSessionScope())" stamp is per-thread (T485): a quiet
  // statement's cost stays one compare, no matter how many SqlEngine wrappers
  // that thread constructs.
  Status EnsureViewsRegistered(TransactionContext& ctx);

  Database* database_;
  std::string last_error_;
  std::optional<size_t> last_parse_input_offset_;
  bool last_parse_failure_retryable_{false};
  std::optional<StatementType> last_statement_type_;
  bool last_query_is_literal_constant_{false};
  bool allow_snapshot_proof_scans_{true};
  std::string last_dml_table_;
  std::vector<std::string> result_column_names_;
  std::vector<ValueType> result_column_types_;
  std::vector<Column> result_columns_;
  std::string plan_cache_fingerprint_;
  size_t fused_sibling_aggregates_{0};
  size_t cte_restriction_pushdowns_{0};
  size_t inner_prefix_pullups_{0};
  size_t cte_materialization_attempts_{0};
  // Wall-clock time spent executing data eagerly inside PrepareStatement
  // (MaterializeCtes and legacy ExecuteSetOperation) so EXPLAIN ANALYZE
  // attributes it to Execution Time rather than Planning Time.
  std::chrono::steady_clock::duration eager_execution_duration_{
      std::chrono::steady_clock::duration::zero()};
  int eager_execution_depth_{0};

  class ScopedEagerExecutionTimer {
   public:
    explicit ScopedEagerExecutionTimer(SqlEngine& engine,
                                       bool auto_commit = true)
        : engine_(engine),
          commit_(auto_commit),
          is_outer_(engine.eager_execution_depth_ == 0) {
      ++engine_.eager_execution_depth_;
      if (is_outer_) {
        start_ = std::chrono::steady_clock::now();
      }
    }
    void Commit() noexcept { commit_ = true; }
    ~ScopedEagerExecutionTimer() {
      --engine_.eager_execution_depth_;
      if (is_outer_ && commit_) {
        engine_.eager_execution_duration_ +=
            std::chrono::steady_clock::now() - start_;
      }
    }
    ScopedEagerExecutionTimer(const ScopedEagerExecutionTimer&) = delete;
    ScopedEagerExecutionTimer& operator=(const ScopedEagerExecutionTimer&) =
        delete;
    ScopedEagerExecutionTimer(ScopedEagerExecutionTimer&&) = delete;
    ScopedEagerExecutionTimer& operator=(ScopedEagerExecutionTimer&&) = delete;

   private:
    SqlEngine& engine_;
    bool commit_;
    bool is_outer_;
    std::chrono::steady_clock::time_point start_{};
  };

  // True when this statement's WHERE/SET carried a subquery folded to
  // constants at prepare time (Bug 57): the folded values are valid only
  // for the data as of now, so the compiled plan must not be cached.
  bool dml_fold_applied_{false};
  std::vector<Value> plan_cache_parameters_;
  bool force_relational_fallback_{false};
  bool force_cascades_grouped_route_{false};
  bool bypass_template_cache_{false};
  bool capture_pipeline_explain_{false};
  ForUpdateWaitMode for_update_wait_mode_{ForUpdateWaitMode::kWait};
  std::vector<SharedGroupingCore> shared_grouping_cores_;

  // DML subquery folding prepares the inner SELECT recursively. That nested
  // prepare would otherwise leave `last_statement_type_` and the result
  // column metadata describing the inner SELECT, so the server would stream
  // an UPDATE/DELETE/INSERT as a SELECT, or let the inner prepare read/fill
  // the outer statement's armed plan-cache candidate. Save and disarm on
  // entry, and restore the whole per-statement metadata bundle on scope exit.
  struct NestedPrepareState {
   private:
    SqlEngine& engine_;
    std::optional<StatementType> statement_type_;
    bool query_is_literal_constant_;
    std::string dml_table_;
    std::vector<std::string> column_names_;
    std::vector<ValueType> column_types_;
    std::vector<Column> columns_;
    std::string error_;
    std::optional<size_t> parse_input_offset_;
    bool parse_failure_retryable_;
    std::string fingerprint_;
    std::vector<Value> parameters_;
    bool dml_fold_applied_;
    size_t fused_sibling_aggregates_;
    size_t cte_restriction_pushdowns_;
    size_t inner_prefix_pullups_;
    size_t cte_materialization_attempts_;

   public:
    explicit NestedPrepareState(SqlEngine& engine)
        : engine_(engine),
          statement_type_(engine.last_statement_type_),
          query_is_literal_constant_(engine.last_query_is_literal_constant_),
          dml_table_(engine.last_dml_table_),
          column_names_(engine.result_column_names_),
          column_types_(engine.result_column_types_),
          columns_(engine.result_columns_),
          error_(engine.last_error_),
          parse_input_offset_(engine.last_parse_input_offset_),
          parse_failure_retryable_(engine.last_parse_failure_retryable_),
          fingerprint_(engine.plan_cache_fingerprint_),
          parameters_(engine.plan_cache_parameters_),
          dml_fold_applied_(engine.dml_fold_applied_),
          fused_sibling_aggregates_(engine.fused_sibling_aggregates_),
          cte_restriction_pushdowns_(engine.cte_restriction_pushdowns_),
          inner_prefix_pullups_(engine.inner_prefix_pullups_),
          cte_materialization_attempts_(engine.cte_materialization_attempts_) {
      engine_.clear_plan_cache_candidate();
    }
    NestedPrepareState(const NestedPrepareState&) = delete;
    NestedPrepareState& operator=(const NestedPrepareState&) = delete;
    NestedPrepareState(NestedPrepareState&&) = delete;
    NestedPrepareState& operator=(NestedPrepareState&&) = delete;
    ~NestedPrepareState() {
      engine_.last_statement_type_ = statement_type_;
      engine_.last_query_is_literal_constant_ = query_is_literal_constant_;
      engine_.last_dml_table_ = std::move(dml_table_);
      engine_.result_column_names_ = std::move(column_names_);
      engine_.result_column_types_ = std::move(column_types_);
      engine_.result_columns_ = std::move(columns_);
      engine_.last_error_ = std::move(error_);
      engine_.last_parse_input_offset_ = parse_input_offset_;
      engine_.last_parse_failure_retryable_ = parse_failure_retryable_;
      engine_.plan_cache_fingerprint_ = std::move(fingerprint_);
      engine_.plan_cache_parameters_ = std::move(parameters_);
      // Preserve any fold set inside this scope (callers set
      // `dml_fold_applied_ = true` before `~NestedPrepareState` runs, and any
      // nested fold must also suppress caching of the enclosing statement).
      engine_.dml_fold_applied_ =
          dml_fold_applied_ || engine_.dml_fold_applied_;
      engine_.fused_sibling_aggregates_ = fused_sibling_aggregates_;
      engine_.cte_restriction_pushdowns_ = cte_restriction_pushdowns_;
      engine_.inner_prefix_pullups_ = inner_prefix_pullups_;
      engine_.cte_materialization_attempts_ = cte_materialization_attempts_;
    }
  };
};

}  // namespace tinylamb

#endif  // TINYLAMB_SQL_ENGINE_HPP
