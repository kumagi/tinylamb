/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SQL_ENGINE_HPP
#define TINYLAMB_SQL_ENGINE_HPP

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/executor_base.hpp"
#include "expression/data_chunk.hpp"
#include "plan/plan.hpp"
#include "plan/query_data.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

class AlterTableStatement;
class CreateIndexStatement;
class CreateMaterializedViewStatement;
class CreateObjectStatement;
class CreateTableStatement;
class CreateViewStatement;
class Database;
class DeleteStatement;
class DropIndexStatement;
class DropMaterializedViewStatement;
class DropTableStatement;
class DropViewStatement;
class Insert;
struct ExplainRequest;
struct OocSharedCteState;
struct OptimizerOptions;
class InsertStatement;
class MergeStatement;
class SelectStatement;
class Statement;
class TransactionContext;
class UpdateStatement;
enum class StatementType : uint8_t;

struct SqlRuntimeStats {
  uint64_t prepare_ns{0};
  uint64_t collect_ns{0};
};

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
  // lean/TinylambOpt/Execution/ColumnarToPgWireChunkedFramingEquiv.lean
  size_t NextBatch(DataChunk* chunk, size_t max_rows = kDefaultVectorSize);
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
  ~SqlEngine();
  SqlEngine(const SqlEngine&) = delete;
  SqlEngine& operator=(const SqlEngine&) = delete;
  SqlEngine(SqlEngine&&) = delete;
  SqlEngine& operator=(SqlEngine&&) = delete;

  StatusOr<QueryResult> Execute(TransactionContext& ctx, std::string_view sql);
  StatusOr<Executor> Prepare(TransactionContext& ctx, std::string_view sql);
  StatusOr<Executor> PrepareParameterized(
      TransactionContext& ctx, std::string_view sql_with_dollar_params,
      const std::vector<Value>& parameters);
  StatusOr<QueryResult> ExecuteParameterized(
      TransactionContext& ctx, std::string_view sql_with_dollar_params,
      const std::vector<Value>& parameters);

  [[nodiscard]] static uint64_t ThreadExecutionCount();
  static void SetThreadRuntimeProfiling(bool enabled);
  [[nodiscard]] static SqlRuntimeStats ThreadRuntimeStats();
  void FlushCeFeedbackToDatabase() const;
  [[nodiscard]] feedback::CeFeedbackCache& CeFeedback() noexcept {
    return *ce_feedback_;
  }
  [[nodiscard]] const feedback::CeFeedbackCache& CeFeedback() const noexcept {
    return *ce_feedback_;
  }
  [[nodiscard]] const std::string& LastError() const { return last_error_; }
  [[nodiscard]] std::optional<size_t> LastParseInputOffset() const {
    return last_parse_input_offset_;
  }
  [[nodiscard]] bool LastErrorIsTransientParseFailure() const {
    return last_parse_failure_retryable_;
  }
  [[nodiscard]] bool LastQueryIsLiteralConstant() const {
    return last_query_is_literal_constant_;
  }
  [[nodiscard]] const std::optional<StatementType>& LastStatementType() const {
    return last_statement_type_;
  }
  [[nodiscard]] const std::string& LastDmlTable() const {
    return last_dml_table_;
  }
  [[nodiscard]] const std::vector<std::string>& ResultColumnNames() const {
    return result_column_names_;
  }
  [[nodiscard]] size_t LastFusedSiblingAggregates() const {
    return fused_sibling_aggregates_;
  }
  [[nodiscard]] size_t LastCteRestrictionPushdowns() const {
    return cte_restriction_pushdowns_;
  }

  static void SetCompliancePrimaryKeyMode(bool enabled);
  [[nodiscard]] static bool CompliancePrimaryKeyMode();
  Status RegisterPrebuiltCte(std::string name,
                             std::shared_ptr<const OocSharedCteState> state);
  // Enforce the statement kind during preparation, before command execution
  // or plan replay. Callers still supply a read-only transaction for reads.
  void RestrictToSelect() noexcept { select_only_ = true; }
  void SetBypassTemplateCache(bool v) { bypass_template_cache_ = v; }
  void SetBypassPlanCache(bool v) noexcept { bypass_plan_cache_ = v; }
  [[nodiscard]] bool BypassPlanCache() const noexcept {
    return bypass_plan_cache_;
  }
  void SetCapturePipelineExplain(bool v) noexcept {
    capture_pipeline_explain_ = v;
  }
  [[nodiscard]] bool CapturePipelineExplain() const noexcept {
    return capture_pipeline_explain_;
  }
  static void ClearTemplateCacheForTest();
  [[nodiscard]] static size_t TemplateCacheBytesForTest();
  [[nodiscard]] static size_t TemplateCacheCountForTest();
  void SetSearchStepBudgetForTest(size_t budget) noexcept {
    search_step_budget_for_test_ = budget;
  }
  // Removes the named Cascades logical rules from every optimization this
  // engine runs, for rule-on/rule-off semantic parity tests. Also bypasses the
  // template and compiled-plan caches so a plan built under another rule set
  // is never replayed.
  void SetDisabledRelationalRulesForTest(std::vector<std::string> names) {
    disabled_relational_rules_for_test_ = std::move(names);
    bypass_template_cache_ = true;
    bypass_plan_cache_ = true;
  }

  enum class ForUpdateWaitMode { kWait, kNoWait };
  void SetForUpdateWaitMode(ForUpdateWaitMode m) { for_update_wait_mode_ = m; }

  // Records the committed non-delete mutation baseline for a settings-scoped
  // plan-cache key (`PlanCacheKeyWithSettings`) in `PlanCacheOorTracker` so
  // subsequent bulk out-of-range inserts invalidate cached plans (including
  // DML plans remembered via `RememberSpecializedPlan`).
  static void RecordPlanCacheOorBaseline(
      const std::string& settings_key, const Database* database,
      uint64_t catalog_instance_id, uint64_t schema_epoch,
      const std::vector<std::pair<std::string, uint64_t>>& table_stats_epochs,
      const TransactionContext& ctx);

 private:
  SqlEngine(Database& database,
            std::shared_ptr<feedback::CeFeedbackCache> shared_ce_feedback);
  Executor MaybeWrapDmlFreshnessTracker(TransactionContext& ctx, Executor exec);
  StatusOr<Executor> PrepareStatement(TransactionContext& ctx,
                                      std::unique_ptr<Statement> statement);
  // Implemented in query/sql_engine_statements.cpp.
  StatusOr<Executor> ExecuteCreateTable(
      TransactionContext& ctx, const CreateTableStatement& create,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteDropTable(TransactionContext& ctx,
                                      const DropTableStatement& drop);
  StatusOr<Executor> ExecuteCreateMaterializedView(
      TransactionContext& ctx, const CreateMaterializedViewStatement& create,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteDropMaterializedView(
      TransactionContext& ctx, const DropMaterializedViewStatement& drop);
  StatusOr<Executor> ExecuteRefreshMaterializedView(
      TransactionContext& ctx, const RefreshMaterializedViewStatement& refresh,
      const PipelineContext::SubqueryExecuteFn& inputs);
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
  StatusOr<Executor> ExecuteInsert(
      TransactionContext& ctx, InsertStatement& insert,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteUpdate(
      TransactionContext& ctx, UpdateStatement& update,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteDelete(
      TransactionContext& ctx, const DeleteStatement& remove,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteMerge(
      TransactionContext& ctx, const MergeStatement& merge,
      const PipelineContext::SubqueryExecuteFn& inputs);
  StatusOr<Executor> ExecuteExplain(
      TransactionContext& ctx, std::string_view sql,
      const ExplainRequest& explain, std::unique_ptr<Statement> statement,
      std::chrono::steady_clock::time_point planning_start);
  Status ExplainDmlPlanOnly(TransactionContext& ctx, const Statement& statement,
                            std::string* plan_text,
                            bool* has_pipeline = nullptr,
                            std::string* pipeline_text = nullptr,
                            std::string* ir_text = nullptr);

  // Implemented in query/sql_engine.cpp.
  [[nodiscard]] OptimizerOptions BuildOptimizerOptions() const;
  void PopulateMatViewCandidates(
      TransactionContext& ctx, const std::vector<std::string>& physical_tables,
      OptimizerOptions* opts, bool* has_any_mv_out) const;
  StatusOr<Executor> ExecuteSelect(TransactionContext& ctx,
                                   std::unique_ptr<SelectStatement> select);
  StatusOr<Executor> ExecuteSelectImpl(TransactionContext& ctx,
                                       std::unique_ptr<SelectStatement> select,
                                       Plan* derived_plan_out);
  [[nodiscard]] Status BuildSelectPlan(TransactionContext& ctx,
                                       std::unique_ptr<SelectStatement> select,
                                       Plan* plan_out);
  [[nodiscard]] PipelineContext::SubqueryExecuteFn MakeSubqueryExecutor(
      const std::unordered_map<std::string, Plan>* scope = nullptr) const;
  StatusOr<Expression> DecorateDmlWhere(TransactionContext& ctx,
                                        const Expression& expression);
  void LiftRecursiveCtes(TransactionContext& ctx, SelectStatement* outer,
                         LiftedCtes* lifted);
  [[nodiscard]] Schema InferRecursiveCteAnchorSchema(
      TransactionContext& ctx, const std::string& cte_name,
      const std::string& alias, const SelectStatement& body,
      const RecursiveDepthSpec* depth,
      const std::unordered_map<std::string, Plan>& preplanned_ctes,
      const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>*
          sibling_with = nullptr,
      const SelectStatement* outer_for_rec_check = nullptr) const;
  StatusOr<Executor> ExecuteSetOperation(const SelectStatement& select,
                                         TransactionContext& ctx, Plan* output);
  StatusOr<Executor> ExecuteGroupedSelect(
      const SelectStatement& select, TransactionContext& ctx,
      const LiftedCtes* lifted = nullptr,
      const std::unordered_map<std::string, Plan>* derived_plans = nullptr,
      Plan* derived_plan_out = nullptr);
  StatusOr<Executor> ExecuteUnnestSelect(
      const SelectStatement& select, TransactionContext& ctx,
      const std::unordered_map<std::string, Plan>& derived_plans,
      Plan* derived_plan_out = nullptr);
  std::optional<Executor> ServeFromPlanCache(
      TransactionContext& ctx, const std::string& fingerprint,
      const std::vector<Value>& parameters, bool require_immutable_exact_read,
      std::string_view source_sql);
  void set_plan_cache_candidate(std::string fp, std::vector<Value> params,
                                std::string_view source_sql) {
    plan_cache_source_sql_ = source_sql;
    plan_cache_fingerprint_ = std::move(fp);
    plan_cache_parameters_ = std::move(params);
    plan_cache_exact_only_ = false;
    local_cte_cache_ = {};
  }
  void clear_plan_cache_candidate() {
    plan_cache_source_sql_ = {};
    plan_cache_fingerprint_.clear();
    plan_cache_parameters_.clear();
    plan_cache_exact_only_ = false;
    local_cte_cache_.active = false;
  }
  class PlanCacheCandidateGuard {
   public:
    explicit PlanCacheCandidateGuard(SqlEngine* engine) : engine_(engine) {}
    ~PlanCacheCandidateGuard() { engine_->clear_plan_cache_candidate(); }
    PlanCacheCandidateGuard(const PlanCacheCandidateGuard&) = delete;
    PlanCacheCandidateGuard& operator=(const PlanCacheCandidateGuard&) = delete;
    PlanCacheCandidateGuard(PlanCacheCandidateGuard&&) = delete;
    PlanCacheCandidateGuard& operator=(PlanCacheCandidateGuard&&) = delete;

   private:
    SqlEngine* engine_;
  };
  struct PrecomputedTemplateArg;
  StatusOr<Executor> PrepareImpl(
      TransactionContext& ctx, std::string_view sql, bool begin_timer,
      const PrecomputedTemplateArg* precomputed_template = nullptr);
  Status EnsureViewsRegistered(TransactionContext& ctx);

  Database* database_;
  std::string last_error_;
  std::optional<size_t> last_parse_input_offset_;
  bool last_parse_failure_retryable_{false};
  std::optional<StatementType> last_statement_type_;
  bool last_query_is_literal_constant_{false};
  bool allow_snapshot_proof_scans_{true};
  bool select_only_{false};
  std::unordered_map<std::string, Plan> inherited_shared_ctes_;
  std::unordered_set<std::string> preplanned_from_setop_;
  std::string last_dml_table_;
  bool last_dml_has_returning_{false};
  // MERGE emits one total affected-row count; retain its delete component.
  std::optional<uint64_t> last_merge_deleted_rows_;
  std::weak_ptr<const Insert> last_dml_returning_insert_;
  std::vector<std::string> result_column_names_;
  std::vector<ValueType> result_column_types_;
  std::vector<Column> result_columns_;
  std::string plan_cache_fingerprint_;
  // Borrowed only inside PrepareImpl's PlanCacheCandidateGuard.
  std::string_view plan_cache_source_sql_;
  bool plan_cache_exact_only_{false};
  struct LocalCteCacheSnapshot {
    bool has_outer_inherited{false};
    bool active{false};
    bool unsafe{false};
    bool search_incomplete{false};
    bool search_exact_only{false};
    uint64_t catalog_id{0};
    uint64_t schema_epoch{0};
    std::vector<std::pair<std::string, uint64_t>> table_stats_epochs;
    std::unordered_set<std::string> table_set;
  };
  LocalCteCacheSnapshot local_cte_cache_;
  size_t fused_sibling_aggregates_{0};
  size_t cte_restriction_pushdowns_{0};
  std::chrono::steady_clock::duration eager_execution_duration_{
      std::chrono::steady_clock::duration::zero()};
  int eager_execution_depth_{0};

  class ScopedEagerExecutionTimer {
   public:
    explicit ScopedEagerExecutionTimer(SqlEngine& engine,
                                       bool auto_commit = true)
        : engine_(engine),
          commit_(auto_commit),
          is_outer_(engine.eager_execution_depth_++ == 0) {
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
    bool commit_, is_outer_;
    std::chrono::steady_clock::time_point start_{};
  };

  void RegisterCeFeedbackMetadataAndHooks(
      TransactionContext& ctx, const std::vector<std::string>& tables);
  bool dml_fold_applied_{false};
  std::vector<Value> plan_cache_parameters_;
  bool bypass_template_cache_{false};
  bool bypass_plan_cache_{false};
  bool capture_pipeline_explain_{false};
  bool suppress_ce_feedback_record_{false};
  size_t search_step_budget_for_test_{0};
  std::vector<std::string> disabled_relational_rules_for_test_;

  ForUpdateWaitMode for_update_wait_mode_{ForUpdateWaitMode::kWait};
  using CeFeedbackTableMetaMap =
      std::unordered_map<std::string, std::tuple<page_id_t, uint64_t, uint64_t,
                                                 int64_t, uint64_t>>;
  std::shared_ptr<feedback::CeFeedbackCache> ce_feedback_ =
      std::make_shared<feedback::CeFeedbackCache>(512);
  std::shared_ptr<CeFeedbackTableMetaMap> ce_feedback_table_metas_ =
      std::make_shared<CeFeedbackTableMetaMap>();
  std::shared_ptr<std::mutex> ce_feedback_meta_mu_ =
      std::make_shared<std::mutex>();
  std::shared_ptr<std::atomic<uint64_t>> ce_feedback_dirty_txns_ =
      std::make_shared<std::atomic<uint64_t>>(0);
  bool ce_feedback_owner_{true};
  std::optional<txn_id_t> ce_feedback_abort_hook_txn_;
  std::optional<txn_id_t> ce_feedback_flush_hook_txn_;

  static auto TieStmtState(SqlEngine& e) {
    return std::tie(e.last_statement_type_, e.last_query_is_literal_constant_,
                    e.last_dml_table_, e.last_dml_has_returning_,
                    e.last_merge_deleted_rows_, e.last_dml_returning_insert_,
                    e.result_column_names_, e.result_column_types_,
                    e.result_columns_, e.last_error_,
                    e.last_parse_input_offset_, e.last_parse_failure_retryable_,
                    e.plan_cache_fingerprint_, e.plan_cache_parameters_,
                    e.plan_cache_source_sql_, e.plan_cache_exact_only_,
                    e.fused_sibling_aggregates_, e.cte_restriction_pushdowns_);
  }

  // Saves/restores per-statement metadata across nested Prepare; ORs fold flag.
  struct NestedPrepareState {
    using Saved =
        std::tuple<std::optional<StatementType>, bool, std::string, bool,
                   std::optional<uint64_t>, std::weak_ptr<const Insert>,
                   std::vector<std::string>, std::vector<ValueType>,
                   std::vector<Column>, std::string, std::optional<size_t>,
                   bool, std::string, std::vector<Value>, std::string_view,
                   bool, size_t, size_t>;
    explicit NestedPrepareState(SqlEngine& engine)
        : e_(engine),
          saved_(TieStmtState(engine)),
          saved_cte_cache_(std::move(engine.local_cte_cache_)),
          fold_(engine.dml_fold_applied_) {
      e_.local_cte_cache_ = {};
      e_.clear_plan_cache_candidate();
    }
    NestedPrepareState(const NestedPrepareState&) = delete;
    NestedPrepareState& operator=(const NestedPrepareState&) = delete;
    NestedPrepareState(NestedPrepareState&&) = delete;
    NestedPrepareState& operator=(NestedPrepareState&&) = delete;
    ~NestedPrepareState() {
      TieStmtState(e_) = std::move(saved_);
      e_.local_cte_cache_ = std::move(saved_cte_cache_);
      e_.dml_fold_applied_ = fold_ || e_.dml_fold_applied_;
    }

   private:
    SqlEngine& e_;
    Saved saved_;
    LocalCteCacheSnapshot saved_cte_cache_;
    bool fold_;
  };
};

}  // namespace tinylamb

#endif  // TINYLAMB_SQL_ENGINE_HPP
