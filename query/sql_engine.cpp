/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */
#include "query/sql_engine.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <ratio>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/platform/time_format.hpp"
#include "common/query_grant.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/data_chunk.hpp"
#include "executor/delete.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/distinct.hpp"
#include "executor/executor_base.hpp"
#include "executor/insert.hpp"
#include "executor/limit.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
#include "executor/set_operation.hpp"
#include "executor/skip_scan_distinct.hpp"
#include "executor/sort.hpp"
#include "executor/topn.hpp"
#include "executor/update.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/optimizer.hpp"
#include "plan/plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/grouped_pipeline_lowering.hpp"
#include "query/join_reduction.hpp"
#include "query/plan_cache.hpp"
#include "query/query_data.hpp"
#include "query/select_rewrites.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_template.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

thread_local std::unordered_map<std::string, CompiledPlanPtr>
    thread_compiled_plans;

namespace {
thread_local uint64_t tls_sql_execution_count = 0;
thread_local bool tls_sql_runtime_profiling = false;
thread_local SqlRuntimeStats tls_sql_runtime_stats;
// Compliance-driver switch; production paths never enable it.
thread_local bool compliance_primary_key_mode = false;

std::optional<uint16_t> ExtractCastVectorDimension(
    const Expression& expression) {
  if (!expression || expression->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const auto& call = expression->AsFunctionCallExpression();
  if ((call.FuncName() != "__cast_vector" &&
       call.FuncName() != "__safe_cast_vector") ||
      call.Args().size() != 2) {
    return std::nullopt;
  }
  const Expression& dim_arg = call.Args()[1];
  if (!dim_arg || dim_arg->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const Value& dim_val = dim_arg->AsConstantValue().GetValue();
  if (dim_val.type != ValueType::kInt64) {
    return std::nullopt;
  }
  const int64_t dim = dim_val.value.int_value;
  if (dim < 1 || std::cmp_greater(dim, kMaxVectorDimension)) {
    return std::nullopt;
  }
  return static_cast<uint16_t>(dim);
}

// kNotImplemented is the optimizer's routine "shape outside my slices"
// signal and the relational fallback is the documented safety net for it.
// Any other failure code is unexpected: leave a trace before the fallback
// silently takes over so optimizer bugs/statistics faults stay visible.
inline void WarnOnUnexpectedOptimizerFailure(const Status& status,
                                             std::string_view optimizer) {
  if (status.GetCode() != StatusCode::kNotImplemented) {
    LOG(WARN) << optimizer << " failed: " << ToString(status)
              << "; falling back to relational route";
  }
}

inline std::string FormatOptimizerFallbackReason(std::string_view optimizer,
                                                 const Status& status) {
  std::ostringstream oss;
  oss << optimizer << ": " << ToString(status.GetCode());
  if (!status.GetMessage().empty()) {
    oss << " (" << status.GetMessage() << ")";
  }
  return oss.str();
}
}  // namespace

SqlEngine::SqlEngine(Database& database) : database_(&database) {
  // Cache entries carry both the owning Database and its process-unique epoch.
  // Keep the per-thread/process caches alive across short-lived SqlEngine
  // wrappers: callers commonly create one wrapper per statement, and clearing
  // here would make those independent wrappers unable to share prepared
  // plans.  Stale entries are removed lazily by the cache lookup checks.
}

void SqlEngine::SetCompliancePrimaryKeyMode(bool enabled) {
  compliance_primary_key_mode = enabled;
}

bool SqlEngine::CompliancePrimaryKeyMode() {
  return compliance_primary_key_mode;
}

bool QueryResult::Next(Row* row) {
  return executor_ ? executor_->Next(row, nullptr) : false;
}

size_t QueryResult::NextBatch(DataChunk* chunk, size_t max_rows) {
  return executor_ ? executor_->NextBatchDraining(chunk, max_rows) : 0;
}

size_t QueryResult::ForEach(const std::function<void(const Row&)>& sink) {
  if (!executor_) {
    return 0;
  }
  size_t rows = 0;
  DataChunk chunk;
  while (true) {
    // T4494: drain buffered Next() rows first so mixing Next with batch
    // consumption cannot skip rows.
    const size_t count = executor_->NextBatchDraining(&chunk);
    if (count == 0) {
      break;
    }
    for (size_t i = 0; i < count; ++i) {
      sink(chunk.RowAt(i));
      ++rows;
    }
  }
  return rows;
}

size_t QueryResult::Drain() {
  if (!executor_) {
    return 0;
  }
  size_t rows = 0;
  DataChunk chunk;
  while (true) {
    const size_t count = executor_->NextBatchDraining(&chunk);
    if (count == 0) {
      break;
    }
    rows += count;
  }
  return rows;
}

std::vector<Row> QueryResult::Collect() {
  const auto started = tls_sql_runtime_profiling
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
  std::vector<Row> rows;
  ForEach([&](const Row& row) { rows.push_back(row); });
  if (tls_sql_runtime_profiling) {
    tls_sql_runtime_stats.collect_ns += static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - started)
            .count());
  }
  return rows;
}

int64_t QueryResult::AffectedRows() {
  Row row;
  if (!Next(&row) || row.values_.size() < 2 ||
      row[1].type != ValueType::kInt64) {
    return 0;
  }
  return row[1].value.int_value;
}

void QueryResult::Dump(std::ostream& output, int indent) const {
  if (executor_) {
    executor_->Dump(output, indent);
  }
}

Status SqlEngine::EnsureViewsRegistered(TransactionContext& ctx) {
  const uint64_t db_id = database_->CatalogInstanceId();
  const uint64_t epoch = database_->SchemaEpoch();
  // Fast-path cache for databases that have zero persisted catalog views at
  // (db_id, epoch): avoids both catalog listing and creating an empty
  // per-session view map on worker threads.
  struct EmptyCatalogStamp {
    uint64_t db_id{0};
    uint64_t epoch{0};
    bool valid{false};
  };
  static thread_local EmptyCatalogStamp empty_catalog;
  const bool catalog_clean =
      !ctx.txn_.IsCatalogDirty() &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp();
  // Never hit a cached registration when this transaction has uncommitted
  // catalog writes or an older snapshot than the latest catalog commit.
  if (catalog_clean) {
    if (empty_catalog.valid && empty_catalog.db_id == db_id &&
        empty_catalog.epoch == epoch) {
      const auto* existing = FindViewRegistry();
      if (existing == nullptr ||
          std::ranges::all_of(
              *existing, [](const auto& kv) { return kv.second.is_temp; })) {
        return Status::kSuccess;
      }
    }
    if (ViewRegistryRegisteredAt(db_id, epoch)) {
      return Status::kSuccess;
    }
  }
  // Clear the stamp before mutating the session's ViewRegistry(): a dirty or
  // old-snapshot transaction will populate transaction-local view bodies here,
  // so a subsequent clean transaction in the same session must not hit a stale
  // stamp at the unchanged epoch.
  ClearViewRegistryRegisteredStamp();
  if (empty_catalog.valid && empty_catalog.db_id == db_id &&
      empty_catalog.epoch == epoch && !catalog_clean) {
    empty_catalog = EmptyCatalogStamp{};
  }
  ASSIGN_OR_RETURN(std::vector<std::string>, names,
                   database_->ListViewDefinitions(ctx));
  if (names.empty()) {
    if (FindViewRegistry() != nullptr) {
      auto& registry = ViewRegistry();
      for (auto it = registry.begin(); it != registry.end();) {
        it = it->second.is_temp ? std::next(it) : registry.erase(it);
      }
      EraseViewRegistryIfEmpty();
    }
    if (catalog_clean) {
      empty_catalog =
          EmptyCatalogStamp{.db_id = db_id, .epoch = epoch, .valid = true};
      SetViewRegistryRegisteredStamp(db_id, epoch);
    }
    return Status::kSuccess;
  }
  if (empty_catalog.valid && empty_catalog.db_id == db_id &&
      empty_catalog.epoch == epoch) {
    empty_catalog = EmptyCatalogStamp{};
  }
  auto& registry = ViewRegistry();
  {
    // Forget views whose durable definition is gone (DROP VIEW elsewhere);
    // FROM resolution consults the registry before the catalog.
    std::unordered_set<std::string> live;
    live.reserve(names.size());
    for (const std::string& name : names) {
      std::string lowered = name;
      for (char& c : lowered) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      live.insert(std::move(lowered));
    }
    for (auto it = registry.begin(); it != registry.end();) {
      it = (it->second.is_temp || live.contains(it->first))
               ? std::next(it)
               : registry.erase(it);
    }
  }
  bool complete = true;
  for (const std::string& name : names) {
    // A cataloged name remains a view until its definition can be loaded.
    // Keep the failed lookup explicit so the visitor cannot bind a table in
    // its place or reuse a stale view body from an earlier catalog epoch.
    const std::string lowered = AsciiToLower(name);
    if (auto existing = registry.find(lowered);
        existing != registry.end() && existing->second.is_temp) {
      // Session-local TEMP view shadows any persistent view of the same name.
      continue;
    }
    registry.insert_or_assign(lowered, StoredViewDefinition{});
    StatusOr<std::string> text = database_->GetViewDefinition(ctx, name);
    if (!text.HasValue()) {
      complete = false;
      registry[lowered].load_error =
          "definition read failed: " + text.GetStatus().GetMessage();
      continue;
    }
    const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(text.Value());
    if (!parsed.ok) {
      complete = false;
      registry[lowered].load_error =
          "definition parse failed: " +
          (parsed.error.empty() ? std::string("unknown parser error")
                                : parsed.error);
      continue;
    }
    StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
        GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue() || ast.Value() == nullptr) {
      complete = false;
      registry[lowered].load_error =
          !ast.HasValue()
              ? "definition AST parse failed: " + ast.GetStatus().GetMessage()
              : "definition AST parse failed: parser returned no tree";
      continue;
    }
    const GoogleSqlAstNode* query = ast.Value()->Child("Query");
    if (query == nullptr) {
      complete = false;
      registry[lowered].load_error =
          "definition AST parse failed: no Query node";
      continue;
    }
    RegisterViewDefinition(name, *query, text.Value());
  }
  // A transient catalog/parser failure must be retried even if no DDL changes
  // the epoch. Successful individual definitions may already be registered.
  // T485: a txn with buffered catalog writes sees a TRANSACTION-LOCAL view
  // that a later Abort can undo; stamping from it would freeze that
  // temporary state -- re-discover next time instead.
  if (complete && catalog_clean) {
    SetViewRegistryRegisteredStamp(db_id, epoch);
  }
  return Status::kSuccess;
}

namespace {

template <typename PrepareFn>
StatusOr<QueryResult> ExecutePreparedQuery(
    std::string_view trace_sql, std::string* last_error,
    std::optional<StatementType>* last_statement_type,
    std::vector<std::string>* result_column_names,
    std::vector<ValueType>* result_column_types,
    std::vector<Column>* result_columns, size_t* fused_sibling_aggregates,
    size_t* cte_restriction_pushdowns, size_t* inner_prefix_pullups,
    size_t* cte_materialization_attempts, PrepareFn&& prepare_fn) {
  static const bool kTraceFuzzSql =
      ::tinylamb::platform::GetEnv("TINYLAMB_FUZZ_TRACE_SQL") != nullptr;
  if (kTraceFuzzSql) {
    std::cerr << "[fuzz-sql] " << trace_sql << "\n" << std::flush;
  }
  ++tls_sql_execution_count;
  *fused_sibling_aggregates = 0;
  *cte_restriction_pushdowns = 0;
  *inner_prefix_pullups = 0;
  *cte_materialization_attempts = 0;
  const auto started = tls_sql_runtime_profiling
                           ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
  try {
    StatusOr<Executor> prepared = prepare_fn();
    if (tls_sql_runtime_profiling) {
      tls_sql_runtime_stats.prepare_ns += static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - started)
              .count());
    }
    if (!prepared.HasValue()) {
      return prepared.GetStatus();
    }
    return QueryResult(std::move(prepared.Value()), *last_statement_type,
                       *result_column_names, *result_column_types,
                       *result_columns);
  } catch (const std::exception& e) {
    *last_error = e.what();
    return Status(Status::kUnknown, *last_error);
  }
}

char ParamTypeSignatureChar(const Value& value) noexcept {
  if (value.IsNull()) {
    return 'N';
  }
  switch (value.type) {
    case ValueType::kNull:
      return 'N';
    case ValueType::kInt64:
      return 'I';
    case ValueType::kDouble:
      return 'D';
    case ValueType::kVarChar:
      return 'S';
    case ValueType::kDate:
      return 'd';
    case ValueType::kBytes:
      return value.IsVector() ? 'V' : 'B';
    case ValueType::kNumeric:
      return 'U';
    case ValueType::kArray:
      return 'A';
    case ValueType::kStruct:
      return 'T';
  }
  return '?';
}

std::string ParamTypesSignature(const std::vector<Value>& parameters) {
  std::string sig;
  sig.reserve(parameters.size());
  for (const Value& value : parameters) {
    sig.push_back(ParamTypeSignatureChar(value));
  }
  return sig;
}

class ParameterizedSpecLruCache {
 public:
  static constexpr size_t kMaxEntries = 256;
  static constexpr size_t kMaxKeyBytes = 1ULL << 20;

  struct Key {
    std::string sql;
    std::string param_types_sig;
    SqlEngine::ForUpdateWaitMode wait_mode{SqlEngine::ForUpdateWaitMode::kWait};
    bool operator==(const Key& other) const = default;
  };
  struct KeyView {
    std::string_view sql;
    std::string_view param_types_sig;
    SqlEngine::ForUpdateWaitMode wait_mode{SqlEngine::ForUpdateWaitMode::kWait};
  };
  struct KeyHash {
    using is_transparent = void;
    static size_t HashParts(std::string_view sql, std::string_view sig,
                            SqlEngine::ForUpdateWaitMode wait_mode) noexcept {
      size_t h = std::hash<std::string_view>{}(sql);
      h ^= std::hash<std::string_view>{}(sig) * 0x9e3779b97f4a7c15ULL;
      h ^= static_cast<size_t>(wait_mode) + 0x517cc1b727220a95ULL;
      return h;
    }
    size_t operator()(const Key& k) const noexcept {
      return HashParts(k.sql, k.param_types_sig, k.wait_mode);
    }
    size_t operator()(const KeyView& k) const noexcept {
      return HashParts(k.sql, k.param_types_sig, k.wait_mode);
    }
  };
  struct KeyEqual {
    using is_transparent = void;
    template <typename A, typename B>
    bool operator()(const A& a, const B& b) const noexcept {
      return a.wait_mode == b.wait_mode &&
             a.param_types_sig == b.param_types_sig && a.sql == b.sql;
    }
  };

  const ParameterizedTemplatePlan* FindAndTouch(
      std::string_view sql, std::string_view sig,
      SqlEngine::ForUpdateWaitMode wait_mode) {
    const auto it = index_.find(KeyView{sql, sig, wait_mode});
    if (it == index_.end()) {
      return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return &it->second->plan;
  }

  void Put(std::string_view sql, std::string_view sig,
           SqlEngine::ForUpdateWaitMode wait_mode,
           ParameterizedTemplatePlan plan) {
    const size_t key_size = sql.size() + sig.size();
    if (!plan.templatable || key_size > kMaxKeyBytes) {
      return;
    }
    if (const auto existing = index_.find(KeyView{sql, sig, wait_mode});
        existing != index_.end()) {
      existing->second->plan = std::move(plan);
      lru_.splice(lru_.begin(), lru_, existing->second);
      return;
    }
    while (!lru_.empty() && (lru_.size() >= kMaxEntries ||
                             key_bytes_ + key_size > kMaxKeyBytes)) {
      const auto last = std::prev(lru_.end());
      const KeyView victim{last->key.sql, last->key.param_types_sig,
                           last->key.wait_mode};
      key_bytes_ -= std::min(
          key_bytes_, last->key.sql.size() + last->key.param_types_sig.size());
      index_.erase(victim);
      lru_.erase(last);
    }
    lru_.push_front(Entry{
        .key = Key{.sql = std::string(sql),
                   .param_types_sig = std::string(sig),
                   .wait_mode = wait_mode},
        .plan = std::move(plan),
    });
    key_bytes_ += key_size;
    const auto inserted = lru_.begin();
    index_.emplace(KeyView{inserted->key.sql, inserted->key.param_types_sig,
                           inserted->key.wait_mode},
                   inserted);
  }

 private:
  struct Entry {
    Key key;
    ParameterizedTemplatePlan plan;
  };
  using List = std::list<Entry>;
  using Index = std::unordered_map<KeyView, List::iterator, KeyHash, KeyEqual>;
  List lru_;
  Index index_;
  size_t key_bytes_{0};
};

ParameterizedSpecLruCache& ThreadParameterizedSpecCache() {
  static thread_local ParameterizedSpecLruCache cache;
  return cache;
}

}  // namespace

struct SqlEngine::PrecomputedTemplateArg {
  SqlTemplate templated;
  bool bind_parsed_literals{false};
};

StatusOr<QueryResult> SqlEngine::Execute(TransactionContext& ctx,
                                         std::string_view sql) {
  return ExecutePreparedQuery(
      sql, &last_error_, &last_statement_type_, &result_column_names_,
      &result_column_types_, &result_columns_, &fused_sibling_aggregates_,
      &cte_restriction_pushdowns_, &inner_prefix_pullups_,
      &cte_materialization_attempts_, [&]() { return Prepare(ctx, sql); });
}

PipelineContext::SubqueryExecuteFn SqlEngine::MakeSubqueryExecutor() const {
  return [db = database_, allow_snapshot_proof = allow_snapshot_proof_scans_,
          force_relational = force_relational_fallback_](
             TransactionContext& sub_ctx, const SelectStatement& stmt,
             const relational_detail::Scope* outer,
             const relational_detail::CteMap& inherited_ctes)
             -> StatusOr<relational_detail::Relation> {
    if (outer != nullptr || !inherited_ctes.empty() || db == nullptr) {
      return relational_detail::ExecuteQuery(sub_ctx, stmt, outer,
                                             inherited_ctes);
    }
    SqlEngine sub_engine(*db);
    sub_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof;
    sub_engine.SetForceRelationalFallback(force_relational);
    ASSIGN_OR_RETURN(Executor, exec,
                     sub_engine.PrepareStatement(
                         sub_ctx, std::make_unique<SelectStatement>(stmt)));
    const auto& names = sub_engine.result_column_names_;
    const auto& types = sub_engine.result_column_types_;
    const auto& col_defs = sub_engine.result_columns_;
    std::vector<Column> cols;
    cols.reserve(names.size());
    for (size_t i = 0; i < names.size(); ++i) {
      if (col_defs.size() == names.size()) {
        Column c = col_defs[i];
        c.Name() = ColumnName("", names[i]);
        cols.push_back(std::move(c));
      } else {
        cols.emplace_back(names[i],
                          i < types.size() ? types[i] : ValueType::kNull);
      }
    }
    relational_detail::Relation rel;
    rel.schema = Schema("", std::move(cols));
    DataChunk batch;
    while (exec->NextBatch(&batch) != 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        rel.rows.push_back(batch.RowAt(r));
      }
    }
    RETURN_IF_FAIL(exec->GetStatus());
    return rel;
  };
}

StatusOr<QueryResult> SqlEngine::ExecuteParameterized(
    TransactionContext& ctx, std::string_view sql_with_dollar_params,
    const std::vector<Value>& parameters) {
  return ExecutePreparedQuery(
      sql_with_dollar_params, &last_error_, &last_statement_type_,
      &result_column_names_, &result_column_types_, &result_columns_,
      &fused_sibling_aggregates_, &cte_restriction_pushdowns_,
      &inner_prefix_pullups_, &cte_materialization_attempts_, [&]() {
        return PrepareParameterized(ctx, sql_with_dollar_params, parameters);
      });
}

uint64_t SqlEngine::ThreadExecutionCount() { return tls_sql_execution_count; }

void SqlEngine::SetThreadRuntimeProfiling(bool enabled) {
  tls_sql_runtime_profiling = enabled;
  tls_sql_runtime_stats = {};
}

SqlRuntimeStats SqlEngine::ThreadRuntimeStats() {
  return tls_sql_runtime_stats;
}

namespace {

class StatementTimeoutExecutor final : public ExecutorBase {
 public:
  // Snapshot the deadline instead of retaining a raw Transaction*: the
  // Executor is handed to callers as a shared_ptr and can outlive the
  // TransactionContext that owns the Transaction (deferred drains in the
  // server). The deadline is an atomic snapshot in Transaction anyway, so
  // copying it here preserves the check semantics without a dangling pointer.
  explicit StatementTimeoutExecutor(
      Executor inner, int64_t deadline_ns,
      std::shared_ptr<const std::atomic<bool>> cancel_signal = nullptr)
      : inner_(std::move(inner)),
        deadline_ns_(deadline_ns),
        cancel_signal_(std::move(cancel_signal)) {}

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override {
    if (Status ts = CheckDeadline(); ts != Status::kSuccess) {
      FailWith(ts);
      return 0;
    }
    // Mid-batch interruption is cooperative: publish the deadline and cancel
    // flag so a blocking operator can call
    // Transaction::CheckThreadStatementTimeout inside its own pull loop.
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        deadline_ns_, cancel_signal_.get());
    const size_t n = inner_->NextBatch(destination, max_rows);
    if (FailWithChildOf(*inner_)) {
      return 0;
    }
    if (Status ts = CheckDeadline(); ts != Status::kSuccess) {
      FailWith(ts);
      return 0;
    }
    return n;
  }

  void Dump(std::ostream& o, int indent) const override {
    inner_->Dump(o, indent);
  }
  void Explain(std::ostream& o, int indent) const override {
    inner_->Explain(o, indent);
  }
  bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>& g,
                           slot_t col, ValueType type) override {
    return inner_->AttachRuntimeFilter(g, col, type);
  }
  [[nodiscard]] Status GetStatus() const override {
    if (ExecutorBase::GetStatus() != Status::kSuccess) {
      return ExecutorBase::GetStatus();
    }
    return inner_->GetStatus();
  }

 private:
  Status CheckDeadline() const {
    if (cancel_signal_ != nullptr &&
        cancel_signal_->load(std::memory_order_acquire)) {
      return StatusError(StatusCode::kQueryCanceled, "query canceled");
    }
    if (deadline_ns_ == 0) {
      return Status::kSuccess;
    }
    const int64_t now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    if (now_ns >= deadline_ns_) {
      return StatusError(StatusCode::kQueryCanceled,
                         "statement timeout exceeded");
    }
    return Status::kSuccess;
  }

  Executor inner_;
  int64_t deadline_ns_{0};
  std::shared_ptr<const std::atomic<bool>> cancel_signal_;
};

StatusOr<Executor> FinishPrepareWithTimeout(Transaction& txn,
                                            StatusOr<Executor> exec,
                                            bool wrote_during_prepare,
                                            std::string* last_error) {
  if (!exec.HasValue()) {
    if (wrote_during_prepare) {
      txn.MarkFailed();
    }
    return exec;
  }
  if (txn.HasStatementTimeout() || txn.IsCanceled()) {
    const Status ts = txn.CheckStatementTimeout();
    if (ts != Status::kSuccess) {
      if (wrote_during_prepare) {
        // Transaction rollback is the only way to undo eager writes. A
        // cancellation must prevent the caller from committing those writes.
        txn.MarkFailed();
      }
      if (last_error != nullptr) {
        *last_error = ts.GetMessage();
      }
      return ts;
    }
    if (wrote_during_prepare) {
      // The mutation succeeded before the deadline. Draining its completion
      // result should still acknowledge it after the deadline has passed.
      return exec;
    }
    return Executor(std::make_shared<StatementTimeoutExecutor>(
        exec.MoveValue(), txn.StatementDeadlineNs(), txn.CancelSignal()));
  }
  if (!wrote_during_prepare) {
    return Executor(std::make_shared<StatementTimeoutExecutor>(
        exec.MoveValue(), 0, txn.CancelSignal()));
  }
  return exec;
}

bool ContainsQueryExpression(const Expression& expression) {
  return select_rewrite_detail::ContainsQueryExpression(expression);
}

// True when `expression` calls a registered SQL scalar UDF whose body itself
// contains a subquery: the body only evaluates correctly through the
// relational interpreter's scope chain.
bool ContainsQueryUdfCall(const Expression& expression) {
  return select_rewrite_detail::AnyExpressionNode(
      expression, [](const Expression& node) {
        if (node->Type() != TypeTag::kFunctionCallExp) {
          return false;
        }
        const std::optional<SqlScalarFunction> udf = FindSqlScalarFunction(
            AsciiToLower(node->AsFunctionCallExpression().FuncName()));
        return udf.has_value() && udf->body &&
               ContainsQueryExpression(udf->body);
      });
}

// Subquery shapes only the relational interpreter's scope chain can evaluate:
// ARRAY(SELECT ...) projects one array value per outer row, and subqueries
// carrying their own WITH clauses need CTE materialization before projection.
// The vectorized Projection path has no subquery evaluation context, so
// statements carrying either must stay on the relational route.
bool ContainsArrayQueryExpression(const Expression& expression) {
  return select_rewrite_detail::AnyExpressionNode(
      expression, [](const Expression& node) {
        if (node->Type() != TypeTag::kQueryExp) {
          return false;
        }
        const auto& query = node->AsQueryExpression();
        return query.ArrayResult() || (query.Query() != nullptr &&
                                       !query.Query()->WithQueries().empty());
      });
}

// The QueryData optimizer already has a sound decorrelator for simple
// equality-based EXISTS/IN predicates.  Keep the SQL facade on that path only
// when the statement shape can be represented without losing query scope:
// plain base-table sources, direct WHERE conjuncts, and no nested relational
// features. More involved subqueries stay on the scope-aware interpreter.
bool CanDecorrelateWhereSources(const SelectStatement& statement) {
  if (statement.Sources().empty() || !statement.WithQueries().empty() ||
      statement.Qualify() || statement.HasDistinctOn() ||
      statement.HasLimit() || statement.Offset() != 0) {
    return false;
  }
  std::unordered_set<std::string> outer_names;
  outer_names.reserve(statement.Sources().size() * 2);
  for (const SelectSource& source : statement.Sources()) {
    if (source.query || source.unnest ||
        (source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner) ||
        (source.join_condition &&
         relational_detail::ContainsQuery(source.join_condition))) {
      return false;
    }
    outer_names.insert(source.table);
    if (!source.alias.empty()) {
      outer_names.insert(source.alias);
    }
  }
  return CanDecorrelateWhereClause(statement.WhereClause(), outer_names);
}

bool CanUseDecorrelatedSubqueryOptimizer(const SelectStatement& statement) {
  if (!statement.GroupBy().empty() || statement.Having() ||
      std::ranges::any_of(
          statement.SelectList(), [](const NamedExpression& item) {
            return relational_detail::ContainsAggregate(item.expression);
          })) {
    return false;
  }
  if (std::ranges::any_of(statement.SelectList(),
                          [](const NamedExpression& item) {
                            return ContainsQueryExpression(item.expression);
                          }) ||
      std::ranges::any_of(statement.OrderBy(),
                          [](const SelectStatement::OrderByTerm& term) {
                            return ContainsQueryExpression(term.expression);
                          })) {
    return false;
  }
  return CanDecorrelateWhereSources(statement);
}

// Post-rewrite routing predicate (M4/M5/M6): whether the CURRENT statement
// still needs the relational interpreter. The parse-time complex_ flag only
// ever reflects pre-rewrite shapes (statement rewrites remove derived
// sources and CTE entries, never add complexity), so this re-examines the
// statement feature by feature instead of trusting the stale flag:
// - a statement the flag accepts is accepted here too (rewrites add no
//   complexity features, so acceptance is preserved);
// - a flagged statement whose derived/CTE complexity the rewrites eliminated
//   reaches Cascades only when no other complex feature remains.
// Anything unrecognized keeps the relational path: the optimizer's
// kNotImplemented fallback is a safety net, not a routing strategy.
// NOTE: keep in sync with the visitor's marking rules in
// googlesql_ast_visitor.cpp (Phase 8 routing) and the pre-gate inside
// MaterializeCtes — a new mark without a mirror entry here would misroute
// to Cascades, and a gate there without one here would waste eager
// execution on a relational fallback.
namespace {

// True when the expression tree carries a window-function call (never
// descending into subquery boundaries, whose windows belong to another
// scope). Local mirror of the optimizer-side check.
bool ExpressionContainsWindow(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::vector<Expression> stack{expression};
  while (!stack.empty()) {
    Expression current = std::move(stack.back());
    stack.pop_back();
    if (!current) {
      continue;
    }
    if (current->Type() == TypeTag::kWindowFunctionExp) {
      return true;
    }
    if (current->Type() == TypeTag::kQueryExp) {
      continue;
    }
    for (const Expression& child : ExpressionChildren(current)) {
      if (child) {
        stack.push_back(child);
      }
    }
  }
  return false;
}

// Every component of one window call (arguments, partition/order keys,
// filters, frame offsets) must evaluate without interpreter scope.
bool WindowCallComponentsClean(const Expression& call) {
  if (!call || call->Type() != TypeTag::kWindowFunctionExp) {
    return false;
  }
  const auto& window = call->AsWindowFunctionCallExpression();
  const auto clean = [](const Expression& component) {
    return !component || !NeedsRelationalEvaluation(component);
  };
  for (const Expression& argument : window.args) {
    if (!clean(argument)) {
      return false;
    }
  }
  if (!clean(window.where_filter)) {
    return false;
  }
  for (const Expression& key : window.partition_by) {
    if (!clean(key)) {
      return false;
    }
  }
  for (const auto& term : window.order_by) {
    if (!clean(term.expression)) {
      return false;
    }
  }
  for (const auto& term : window.inner_order_by) {
    if (!clean(term.expression)) {
      return false;
    }
  }
  return (!window.frame_start.offset || clean(window.frame_start.offset)) &&
         (!window.frame_end.offset || clean(window.frame_end.offset));
}

// True when `expression` carries window calls that the memo lowering can
// take: at least one call, every call scope-clean, and no other relational
// trigger in the non-window residue. Aggregates are checked at statement
// level (grouped semantics stay out entirely).
bool WindowItemRoutable(const Expression& expression) {
  if (!expression || !ExpressionContainsWindow(expression)) {
    return false;
  }
  size_t counter = 0;
  std::unordered_map<std::string, size_t> dedup;
  std::optional<std::pair<Expression, std::vector<ExtractedWindow>>> extracted =
      ExtractWindowCalls(expression, &counter, &dedup);
  if (!extracted.has_value()) {
    return false;
  }
  if (NeedsRelationalEvaluation(extracted->first)) {
    return false;
  }
  return std::ranges::all_of(extracted->second,
                             [](const ExtractedWindow& spec) {
                               return WindowCallComponentsClean(spec.call);
                             });
}

// Statement-level window routing: every window occurrence (SELECT list,
// ORDER BY, QUALIFY) must be routable, and no aggregates may appear in
// those clauses (grouped evaluation stays on the existing paths).
bool StatementWindowRoutable(const SelectStatement& select) {
  bool found = false;
  const auto check = [&](const Expression& expression) {
    if (!expression) {
      return true;
    }
    if (relational_detail::ContainsAggregate(expression)) {
      return false;
    }
    if (ExpressionContainsWindow(expression)) {
      found = true;
      return WindowItemRoutable(expression);
    }
    return true;
  };
  for (const NamedExpression& item : select.SelectList()) {
    if (!check(item.expression)) {
      return false;
    }
  }
  for (const auto& term : select.OrderBy()) {
    if (!check(term.expression)) {
      return false;
    }
  }
  if (!check(select.Qualify())) {
    return false;
  }
  return found;
}

bool StatisticalAggregateOnlyRelational(const Expression& expression) {
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    const auto& aggregate = expression->AsAggregateExpression();
    if (IsExtendedAggregate(aggregate.GetType()) &&
        !IsStatisticalAggregate(aggregate.GetType())) {
      return false;
    }
  }
  if (expression->Type() == TypeTag::kQueryExp ||
      expression->Type() == TypeTag::kIntervalExp ||
      expression->Type() == TypeTag::kFunctionCallExp ||
      expression->Type() == TypeTag::kWindowFunctionExp) {
    return false;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expression->AsColumnValue().GetColumnName();
    return column.name != "*" && column.schema.find('.') == std::string::npos &&
           column.name.find('.') == std::string::npos;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             [](const Expression& child) {
                               return StatisticalAggregateOnlyRelational(child);
                             });
}

}  // namespace

// True when a WHERE conjunct can be answered by a search index of one of
// the statement's plain table sources: SEARCH_SUBSTRING, or a LIKE whose
// literal fragments give a search query. Only the relational route's scan
// source (TrySearchIndexSource) reads search indexes; the Cascades plan
// would scan the whole table for them. The test is on the statement's shape
// only (not the bound pattern, not TINYLAMB_DISABLE_SEARCH_INDEX): the
// compiled-plan cache keys a template like `body LIKE ?` by shape, so a
// Cascades plan filled for one pattern would otherwise be replayed, as a
// full scan, for every later pattern.
bool WhereUsesSearchIndex(const SelectStatement& select,
                          TransactionContext& ctx) {
  if (!select.WhereClause() || select.Sources().empty()) {
    return false;
  }
  for (const Expression& conjunct : SplitConjuncts(select.WhereClause())) {
    const std::optional<relational_detail::SearchIndexPredicate> matched =
        relational_detail::MatchSearchIndexPredicate(conjunct,
                                                     /*shape_only=*/true);
    if (!matched) {
      continue;
    }
    for (const SelectSource& source : select.Sources()) {
      if (source.table.empty() || source.query != nullptr || source.unnest) {
        continue;
      }
      if (!matched->column.schema.empty() &&
          !IdentifierEquals(matched->column.schema, source.alias) &&
          !IdentifierEquals(matched->column.schema, source.table)) {
        continue;
      }
      StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
      if (!table.HasValue() || table.Value()->SearchIndexCount() == 0) {
        continue;
      }
      const Schema& schema = table.Value()->GetSchema();
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (!IdentifierEquals(schema.GetColumn(i).Name().name,
                              matched->column.name) ||
            (!matched->exact && schema.GetColumn(i).GetCollation() != 0)) {
          continue;
        }
        for (size_t k = 0; k < table.Value()->SearchIndexCount(); ++k) {
          if (table.Value()->GetSearchIndex(k).sc_.key_.front() == i) {
            return true;
          }
        }
      }
    }
  }
  return false;
}

bool PostRewriteNeedsRelational(
    const SelectStatement& select, const LiftedCtes* lifted = nullptr,
    bool include_grouping = true,
    const std::unordered_map<std::string, Plan>* derived_plans = nullptr) {
  // M6+1: a single RIGHT/FULL edge over two plain sources lowers like LEFT;
  // chains and any other single-source oddity stay relational.
  bool single_right_full_slice = false;
  if (select.Sources().size() == 2) {
    const SelectSource& first = select.Sources()[0];
    const SelectSource& second = select.Sources()[1];
    const bool first_derived = derived_plans != nullptr &&
                               !first.alias.empty() &&
                               derived_plans->contains(first.alias);
    const bool first_plain = (first.query == nullptr || first_derived) &&
                             !first.unnest && !first.is_lateral &&
                             first.using_columns.empty() &&
                             !first.from_nested_join &&
                             (first.join_type == JoinType::kCross ||
                              first.join_type == JoinType::kInner) &&
                             !NeedsRelationalEvaluation(first.join_condition);
    const bool second_outer =
        (second.join_type == JoinType::kRight ||
         second.join_type == JoinType::kFull) &&
        second.query == nullptr && !second.unnest && !second.is_lateral &&
        second.using_columns.empty() && !second.from_nested_join &&
        second.join_condition != nullptr &&
        !NeedsRelationalEvaluation(second.join_condition);
    single_right_full_slice = first_plain && second_outer;
  }
  static const bool trace_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_TRACE_ROUTE") != nullptr;
  for (const SelectSource& source : select.Sources()) {
    // Plain LEFT joins are M6 territory (lowered with join-type payloads);
    // single RIGHT/FULL edges are M6+1 territory (same payloads, kinds 1/2);
    // every other join-level complexity stays relational.
    const bool is_lifted_derived =
        source.query != nullptr && derived_plans != nullptr &&
        !source.alias.empty() && derived_plans->contains(source.alias);
    if ((source.query != nullptr && !is_lifted_derived) || source.unnest ||
        source.is_lateral || !source.using_columns.empty() ||
        source.from_nested_join ||
        ((source.join_type == JoinType::kRight ||
          source.join_type == JoinType::kFull) &&
         !single_right_full_slice) ||
        NeedsRelationalEvaluation(source.join_condition)) {
      if (trace_route) {
        LOG(INFO) << "route:relational source query="
                  << (source.query != nullptr) << " unnest=" << source.unnest
                  << " lateral=" << source.is_lateral
                  << " nested=" << source.from_nested_join;
      }
      return true;
    }
  }
  if (!select.WithQueries().empty() &&
      (lifted == nullptr || !lifted->fully_covered)) {
    // A covered layer (every mapped CTE lifted into cells or opaque
    // recursive leaves) is vestigial for routing; relational fallbacks
    // still execute through the intact map.
    return true;
  }
  // Window routing (M-window): statements whose every window occurrence is
  // plannable flow to the memo lowering below; the per-clause checks then
  // admit exactly the window-carrying shapes.
  const bool window_routed = StatementWindowRoutable(select);
  const auto window_item_routed = [&](const Expression& expression) {
    return window_routed && expression &&
           ExpressionContainsWindow(expression) &&
           WindowItemRoutable(expression);
  };
  bool qualify_routed = false;
  if (window_routed && select.Qualify() &&
      !ContainsQueryExpression(select.Qualify())) {
    qualify_routed = !ExpressionContainsWindow(select.Qualify()) ||
                     WindowItemRoutable(select.Qualify());
  }
  for (const NamedExpression& item : select.SelectList()) {
    const bool statistical_finish =
        !include_grouping &&
        StatisticalAggregateOnlyRelational(item.expression);
    if (NeedsRelationalEvaluation(item.expression) &&
        !window_item_routed(item.expression) && !statistical_finish) {
      return true;
    }
    // Value-table operands need the relational interpreter's proto-field
    // resolution (mirrors has_value_table_operand below).
    if (item.expression &&
        item.expression->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = item.expression->AsFunctionCallExpression();
      const bool ordinary_star =
          call.FuncName() == "__value_table_value" && call.Args().size() == 1 &&
          call.Args()[0] && call.Args()[0]->Type() == TypeTag::kColumnValue &&
          call.Args()[0]->AsColumnValue().GetColumnName().name == "*";
      if (!ordinary_star && (call.FuncName() == "__value_table_value" ||
                             call.FuncName() == "__proto_new")) {
        return true;
      }
    }
  }
  if (NeedsRelationalEvaluation(select.WhereClause()) ||
      (NeedsRelationalEvaluation(select.Having()) &&
       (include_grouping ||
        !StatisticalAggregateOnlyRelational(select.Having())))) {
    return true;
  }
  for (const auto& term : select.OrderBy()) {
    const bool statistical_finish =
        !include_grouping &&
        StatisticalAggregateOnlyRelational(term.expression);
    if (NeedsRelationalEvaluation(term.expression) &&
        !window_item_routed(term.expression) && !statistical_finish) {
      return true;
    }
  }
  // Grouped consumers (the ExecuteGroupedSelect bridge) call with
  // include_grouping=false: the presence of GROUP BY / HAVING / plain
  // aggregates is what the bridge exists to serve, so it must not count as
  // a relational blocker there. What still blocks the bridge is any other
  // relational-only shape (unguarded windows, QUALIFY, set operations,
  // DISTINCT ON, WITH TIES) and extended aggregates whose evaluation the
  // grouping finish cannot reproduce.
  return (relational_detail::HasWindowFunctions(select) && !window_routed) ||
         (select.Qualify() && !qualify_routed) ||
         (include_grouping && (!select.GroupBy().empty() || select.Having())) ||
         !select.UnionAll().empty() ||
         select.GetSetOperationTree() != nullptr || select.HasDistinctOn() ||
         select.WithTies();
}

// DISTINCT is redundant when the visible projection contains every column of
// a unique index. Keep this SQL-layer check in addition to the optimizer's
// DistinctPlan elimination because this facade normally adds the executable
// DISTINCT wrapper after physical optimization.
bool ProjectionContainsUniqueKey(const Plan& plan,
                                 const std::vector<NamedExpression>& columns,
                                 size_t visible_columns) {
  const Table* table = plan->ScanSource();
  if (table == nullptr) {
    return false;
  }
  std::unordered_set<slot_t> projected;
  projected.reserve(std::min(visible_columns, columns.size()));
  const size_t count = std::min(visible_columns, columns.size());
  for (size_t i = 0; i < count; ++i) {
    const Expression& expression = columns[i].expression;
    if (!expression || expression->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const int offset =
        table->GetSchema().Offset(expression->AsColumnValue().GetColumnName());
    if (offset >= 0) {
      projected.insert(static_cast<slot_t>(offset));
    }
  }
  for (size_t i = 0; i < table->IndexCount(); ++i) {
    const Index& index = table->GetIndex(i);
    if (!index.IsUnique()) {
      continue;
    }
    // A uniqueness proof holds only for non-NULL key values: NULL-bearing
    // keys are stored in the multi-value encoding (two rows may share the
    // physical NULL key), so a nullable unique key no longer guarantees a
    // single row per projected key and DISTINCT must not be dropped.
    const bool all_not_null =
        std::ranges::all_of(index.sc_.key_, [&](slot_t key) {
          return table->GetSchema().GetColumn(key).IsNotNull();
        });
    if (all_not_null && std::ranges::all_of(index.sc_.key_, [&](slot_t key) {
          return projected.contains(key);
        })) {
      return true;
    }
  }
  return false;
}

class RetainedExecutor final : public ExecutorBase {
 public:
  RetainedExecutor(Executor inner, CompiledPlanPtr retained)
      : retained_(std::move(retained)),
        active_lease_(retained_.get()),
        inner_(std::move(inner)) {}

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    return inner_->NextBatch(destination, max_rows);
  }
  void Dump(std::ostream& output, int indent) const override {
    inner_->Dump(output, indent);
  }
  void Explain(std::ostream& output, int indent) const override {
    inner_->Explain(output, indent);
  }
  Status GetStatus() const override { return inner_->GetStatus(); }

 private:
  struct ActiveExecutorLease {
    const CompiledPlan* plan;
    explicit ActiveExecutorLease(const CompiledPlan* p) : plan(p) {
      if (plan != nullptr) {
        plan->active_executors.fetch_add(1, std::memory_order_acq_rel);
      }
    }
    ~ActiveExecutorLease() {
      if (plan != nullptr) {
        plan->active_executors.fetch_sub(1, std::memory_order_acq_rel);
      }
    }
    ActiveExecutorLease(const ActiveExecutorLease&) = delete;
    ActiveExecutorLease& operator=(const ActiveExecutorLease&) = delete;
    ActiveExecutorLease(ActiveExecutorLease&&) = delete;
    ActiveExecutorLease& operator=(ActiveExecutorLease&&) = delete;
  };
  // Members are destroyed in reverse declaration order: tear down the
  // borrowing executor before releasing the active-executor lease and the
  // artifact it borrows from.
  CompiledPlanPtr retained_;
  ActiveExecutorLease active_lease_;
  Executor inner_;
};

// Times one SELECT replay. The first *successful* completion becomes the
// baseline. A later successful completion that is both slower than 50ms and
// at least 8x that baseline drops the thread-local plan so the next execution
// is planned again.
class TimedSelectReuse final : public ExecutorBase {
 public:
  TimedSelectReuse(const TimedSelectReuse&) = delete;
  TimedSelectReuse& operator=(const TimedSelectReuse&) = delete;
  TimedSelectReuse(TimedSelectReuse&&) = delete;
  TimedSelectReuse& operator=(TimedSelectReuse&&) = delete;

  TimedSelectReuse(Executor inner, std::string fingerprint,
                   CompiledPlanPtr plan)
      : inner_(std::move(inner)),
        fingerprint_(std::move(fingerprint)),
        plan_(std::move(plan)),
        started_(std::chrono::steady_clock::now()) {}
  ~TimedSelectReuse() override { Finish(/*exhausted=*/false); }

  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    const size_t rows = inner_->NextBatch(destination, max_rows);
    rows_ += rows;
    if (rows == 0) {
      Finish(/*exhausted=*/true);
    }
    return rows;
  }
  void Dump(std::ostream& output, int indent) const override {
    inner_->Dump(output, indent);
  }
  void Explain(std::ostream& output, int indent) const override {
    inner_->Explain(output, indent);
  }
  Status GetStatus() const override { return inner_->GetStatus(); }

 private:
  void Finish(bool exhausted) {
    if (finished_) {
      return;
    }
    finished_ = true;
    // Destruction can mean the consumer stopped early (for example, a LIMIT
    // above this executor or a disconnected streaming client). Only a 0-row
    // pull establishes EOF, so partial consumption must not train the replay
    // baseline or count as a failed replay.
    if (!exhausted) {
      return;
    }
    constexpr uint32_t kErrorStreakToRetire = 3;
    // rows == 0 is returned both at EOF and after FailWith. A replay that
    // ended in error is not a timing sample: measure only successful runs so
    // a transient spill/OOM error cannot retire an otherwise healthy plan.
    // A chronic failure (spill/OOM on every replay) is still a plan-health
    // signal, so retire after a short streak instead of replaying it forever.
    if (inner_->GetStatus() != Status::kSuccess) {
      if (plan_->reuse_error_streak.fetch_add(1, std::memory_order_relaxed) +
              1 >=
          kErrorStreakToRetire) {
        plan_->retired.store(true, std::memory_order_relaxed);
        ForgetThreadCompiledPlan(fingerprint_, plan_->opt_bits,
                                 plan_->memory_settings);
        PreparedPlanCache::Instance().Erase(fingerprint_, plan_->opt_bits,
                                            plan_->memory_settings);
      }
      return;
    }
    plan_->reuse_error_streak.store(0, std::memory_order_relaxed);
    // An empty replay (empty table, LIMIT 0) is not a useful baseline: a
    // near-zero stamp would make every later normal execution look 8x slower.
    if (rows_ == 0) {
      return;
    }
    const auto elapsed = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - started_)
            .count());
    uint64_t baseline =
        plan_->reuse_baseline_ns.load(std::memory_order_relaxed);
    if (baseline == 0 && plan_->reuse_baseline_ns.compare_exchange_strong(
                             baseline, elapsed, std::memory_order_relaxed)) {
      return;
    }
    if (SelectReuseExceededThreshold(elapsed, baseline)) {
      plan_->retired.store(true, std::memory_order_relaxed);
      ForgetThreadCompiledPlan(fingerprint_, plan_->opt_bits,
                               plan_->memory_settings);
      PreparedPlanCache::Instance().Erase(fingerprint_, plan_->opt_bits,
                                          plan_->memory_settings);
    }
  }

  Executor inner_;
  std::string fingerprint_;
  CompiledPlanPtr plan_;
  std::chrono::steady_clock::time_point started_;
  size_t rows_{0};
  bool finished_{false};
};

constexpr size_t kMaxCachedTemplates = 1024;
constexpr size_t kTemplateCacheShards = 16;
constexpr size_t kMaxCachedTemplatesPerShard =
    kMaxCachedTemplates / kTemplateCacheShards;
// Bound total key bytes per shard and per thread so long fingerprints (e.g.
// large IN lists) stay strictly bounded without ballooning RSS across 32+
// worker threads (X-18).
constexpr size_t kMaxShardCachedTemplateKeyBytes = 4ULL << 20;
constexpr size_t kMaxLocalCachedTemplateKeyBytes = 4ULL << 20;

// A SELECT with an explicit LIMIT 0 must never enter the template cache:
// BindSelect reconstructs statements from size_t Limit() and would drop the
// "explicit zero" marker, silently turning LIMIT 0 back into "unlimited".
bool IsExplicitZeroLimit(const Statement& statement) {
  if (statement.Type() != StatementType::kSelect) {
    return false;
  }
  const auto& select = dynamic_cast<const SelectStatement&>(statement);
  return select.HasLimit() && select.Limit() == 0;
}

// QueryData can bind these expressions from the base schema alone.
bool CanBindZeroLimitExpression(const Expression& expression) {
  if (!expression) {
    return true;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue:
    case TypeTag::kConstantValue:
      return true;
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCastExp:
      return std::ranges::all_of(ExpressionChildren(expression),
                                 CanBindZeroLimitExpression);
    default:
      return false;
  }
}

struct TemplateLruEntry {
  std::string key;
  std::shared_ptr<Statement> statement;
  uint64_t epoch{0};
  size_t charged_bytes{0};
};

// A template is the parsed AST, which has views expanded inline, so it is only
// valid for the schema generation it was parsed under.  Database epochs start
// from a per-database range (next_database_epoch_base), so the stamp also
// identifies the database; a view DDL bumps it and orphans stale entries.
constexpr size_t kTemplateEntryFixedBytes = 512U;

size_t EstimateTemplateEntryBytes(std::string_view key) noexcept {
  return sizeof(TemplateLruEntry) + key.size() + kTemplateEntryFixedBytes;
}

std::atomic<bool>& TemplateBudgetAlive() {
  static std::atomic<bool> alive{true};
  return alive;
}

void ReleaseTemplateBudgetBytes(size_t bytes) noexcept {
  if (bytes > 0 && TemplateBudgetAlive().load(std::memory_order_acquire)) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
  }
}

// Exact O(1) LRU store tracking cumulative key bytes and ProcessMemoryBudget
// kColumnar reservations (eliminates global clock contention and O(K^2) scans).
class TemplateLruMap {
 public:
  TemplateLruMap() = default;
  TemplateLruMap(const TemplateLruMap&) = delete;
  TemplateLruMap& operator=(const TemplateLruMap&) = delete;
  TemplateLruMap(TemplateLruMap&&) = delete;
  TemplateLruMap& operator=(TemplateLruMap&&) = delete;
  ~TemplateLruMap() { Clear(); }

  std::shared_ptr<Statement> FindAndTouch(std::string_view key, uint64_t epoch,
                                          bool erase_stale) {
    const auto it = index_.find(key);
    if (it == index_.end()) {
      return nullptr;
    }
    if (it->second->epoch != epoch) {
      if (erase_stale) {
        EraseIterator(it);
      }
      return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return it->second->statement;
  }

  size_t Put(const std::string& key, std::shared_ptr<Statement> statement,
             uint64_t epoch, size_t max_entries, size_t max_key_bytes) {
    if (key.size() > max_key_bytes || max_entries == 0) {
      return 0;
    }
    size_t evicted = 0;
    if (const auto existing = index_.find(key); existing != index_.end()) {
      existing->second->statement = std::move(statement);
      existing->second->epoch = epoch;
      lru_.splice(lru_.begin(), lru_, existing->second);
      while (lru_.size() > 1 && key_bytes_ > max_key_bytes) {
        (void)EraseBack();
        ++evicted;
      }
      return evicted;
    }
    while (!lru_.empty() && (lru_.size() >= max_entries ||
                             key_bytes_ + key.size() > max_key_bytes)) {
      (void)EraseBack();
      ++evicted;
    }
    const size_t entry_bytes = EstimateTemplateEntryBytes(key);
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kColumnar, entry_bytes)) {
      return evicted;
    }
    bool pushed = false;
    try {
      lru_.push_front(TemplateLruEntry{.key = key,
                                       .statement = std::move(statement),
                                       .epoch = epoch,
                                       .charged_bytes = entry_bytes});
      pushed = true;
      index_.emplace(std::string_view(lru_.front().key), lru_.begin());
    } catch (...) {
      if (pushed) {
        lru_.pop_front();
      }
      ReleaseTemplateBudgetBytes(entry_bytes);
      throw;
    }
    key_bytes_ += lru_.front().key.size();
    charged_bytes_ += entry_bytes;
    return evicted;
  }

  size_t EvictOldest() noexcept {
    if (lru_.empty()) {
      return 0;
    }
    return EraseBack();
  }

  void Clear() noexcept {
    const size_t total = charged_bytes_;
    index_.clear();
    lru_.clear();
    key_bytes_ = 0;
    charged_bytes_ = 0;
    ReleaseTemplateBudgetBytes(total);
  }

  [[nodiscard]] size_t ChargedBytes() const noexcept { return charged_bytes_; }
  [[nodiscard]] size_t Size() const noexcept { return lru_.size(); }

 private:
  using List = std::list<TemplateLruEntry>;
  using Index = std::unordered_map<std::string_view, List::iterator>;

  void EraseIterator(Index::iterator it) noexcept {
    const List::iterator node = it->second;
    const size_t freed = node->charged_bytes;
    key_bytes_ -= std::min(key_bytes_, node->key.size());
    charged_bytes_ -= std::min(charged_bytes_, freed);
    index_.erase(it);
    lru_.erase(node);
    ReleaseTemplateBudgetBytes(freed);
  }

  size_t EraseBack() noexcept {
    const auto last = std::prev(lru_.end());
    const std::string_view sv(last->key);
    const size_t freed = last->charged_bytes;
    key_bytes_ -= std::min(key_bytes_, sv.size());
    charged_bytes_ -= std::min(charged_bytes_, freed);
    index_.erase(sv);
    lru_.erase(last);
    ReleaseTemplateBudgetBytes(freed);
    return freed;
  }

  List lru_;
  Index index_;
  size_t key_bytes_{0};
  size_t charged_bytes_{0};
};

struct alignas(64) TemplateShard {
  std::mutex mutex;
  TemplateLruMap cache;
};

struct ThreadLocalTemplateCache {
  TemplateLruMap map;
  uint64_t clear_generation{0};
  bool in_op{false};
};

ThreadLocalTemplateCache& LocalTemplateCache() {
  static thread_local ThreadLocalTemplateCache local;
  return local;
}

class TemplateCacheState {
 public:
  static TemplateCacheState& Instance() {
    static TemplateCacheState state;
    return state;
  }

  TemplateCacheState(const TemplateCacheState&) = delete;
  TemplateCacheState& operator=(const TemplateCacheState&) = delete;
  TemplateCacheState(TemplateCacheState&&) = delete;
  TemplateCacheState& operator=(TemplateCacheState&&) = delete;

  TemplateShard& ShardFor(std::string_view fingerprint) {
    return shards_[std::hash<std::string_view>{}(fingerprint) %
                   kTemplateCacheShards];
  }

  [[nodiscard]] uint64_t ClearGeneration() const noexcept {
    return clear_generation_.load(std::memory_order_acquire);
  }

  void SyncLocalCache(ThreadLocalTemplateCache& local) noexcept {
    const uint64_t gen = ClearGeneration();
    if (local.clear_generation != gen) {
      local.map.Clear();
      local.clear_generation = gen;
    }
  }

  size_t Reclaim(size_t target_bytes) noexcept {
    if (target_bytes == 0) {
      return 0;
    }
    size_t freed = 0;
    const size_t start =
        reclaim_cursor_.fetch_add(1, std::memory_order_relaxed) %
        kTemplateCacheShards;
    for (size_t i = 0; i < kTemplateCacheShards && freed < target_bytes; ++i) {
      TemplateShard& shard = shards_[(start + i) % kTemplateCacheShards];
      std::unique_lock<std::mutex> lock(shard.mutex, std::try_to_lock);
      if (!lock.owns_lock()) {
        continue;
      }
      while (freed < target_bytes) {
        const size_t evicted = shard.cache.EvictOldest();
        if (evicted == 0) {
          break;
        }
        freed += evicted;
        PlanCacheStats().template_evictions.fetch_add(
            1, std::memory_order_relaxed);
      }
    }
    if (freed < target_bytes) {
      ThreadLocalTemplateCache& local = LocalTemplateCache();
      if (!local.in_op) {
        local.in_op = true;
        while (freed < target_bytes) {
          const size_t evicted = local.map.EvictOldest();
          if (evicted == 0) {
            break;
          }
          freed += evicted;
        }
        local.in_op = false;
      }
    }
    return freed;
  }

  void Clear() {
    clear_generation_.fetch_add(1, std::memory_order_release);
    for (TemplateShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      shard.cache.Clear();
    }
  }

  [[nodiscard]] size_t ChargedBytes() {
    size_t total = 0;
    for (TemplateShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.cache.ChargedBytes();
    }
    return total;
  }

  [[nodiscard]] size_t CachedCount() {
    size_t total = 0;
    for (TemplateShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.cache.Size();
    }
    return total;
  }

 private:
  TemplateCacheState()
      : reclaim_hook_(ReclaimStage::kColumnar,
                      [this](size_t target_bytes) -> size_t {
                        return Reclaim(target_bytes);
                      }) {
    // Construct TemplateBudgetAlive() and ProcessMemoryBudget::Global() before
    // TemplateCacheState and any thread_local cache so teardown runs in order.
    (void)TemplateBudgetAlive().load(std::memory_order_acquire);
    (void)ProcessMemoryBudget::Global().ColumnarUsed();
  }

  ~TemplateCacheState() {
    reclaim_hook_.Reset();
    Clear();
    TemplateBudgetAlive().store(false, std::memory_order_release);
  }

  std::array<TemplateShard, kTemplateCacheShards> shards_{};
  std::atomic<uint64_t> clear_generation_{0};
  std::atomic<size_t> reclaim_cursor_{0};
  ScopedReclaimHook reclaim_hook_;
};

struct LocalTemplateOpGuard {
  ThreadLocalTemplateCache& local;
  bool active;
  explicit LocalTemplateOpGuard(TemplateCacheState& state,
                                ThreadLocalTemplateCache& target)
      : local(target), active(!target.in_op) {
    if (active) {
      local.in_op = true;
      state.SyncLocalCache(local);
    }
  }
  LocalTemplateOpGuard(const LocalTemplateOpGuard&) = delete;
  LocalTemplateOpGuard& operator=(const LocalTemplateOpGuard&) = delete;
  LocalTemplateOpGuard(LocalTemplateOpGuard&&) = delete;
  LocalTemplateOpGuard& operator=(LocalTemplateOpGuard&&) = delete;
  ~LocalTemplateOpGuard() {
    if (active) {
      local.in_op = false;
    }
  }
};

void RememberLocalTemplate(const std::string& fingerprint,
                           std::shared_ptr<Statement> statement,
                           uint64_t epoch) {
  TemplateCacheState& state = TemplateCacheState::Instance();
  ThreadLocalTemplateCache& local = LocalTemplateCache();
  LocalTemplateOpGuard guard(state, local);
  if (!guard.active) {
    return;
  }
  (void)local.map.Put(fingerprint, std::move(statement), epoch,
                      kMaxCachedTemplates, kMaxLocalCachedTemplateKeyBytes);
}

void RememberTemplate(const std::string& fingerprint,
                      std::unique_ptr<Statement> statement, uint64_t epoch) {
  if (fingerprint.size() > kMaxShardCachedTemplateKeyBytes) {
    return;
  }
  TemplateCacheState& state = TemplateCacheState::Instance();
  std::shared_ptr<Statement> shared_stmt(std::move(statement));
  RememberLocalTemplate(fingerprint, shared_stmt, epoch);
  size_t evicted = 0;
  {
    TemplateShard& shard = state.ShardFor(fingerprint);
    std::scoped_lock lock(shard.mutex);
    evicted = shard.cache.Put(fingerprint, std::move(shared_stmt), epoch,
                              kMaxCachedTemplatesPerShard,
                              kMaxShardCachedTemplateKeyBytes);
  }
  if (evicted > 0) {
    PlanCacheStats().template_evictions.fetch_add(evicted,
                                                  std::memory_order_relaxed);
  }
}

std::shared_ptr<Statement> FindTemplate(const std::string& fingerprint,
                                        uint64_t epoch) {
  TemplateCacheState& state = TemplateCacheState::Instance();
  {
    ThreadLocalTemplateCache& local = LocalTemplateCache();
    LocalTemplateOpGuard guard(state, local);
    if (guard.active) {
      if (std::shared_ptr<Statement> hit = local.map.FindAndTouch(
              fingerprint, epoch, /*erase_stale=*/true)) {
        return hit;
      }
    }
  }
  std::shared_ptr<Statement> shared_hit;
  {
    TemplateShard& shard = state.ShardFor(fingerprint);
    std::scoped_lock lock(shard.mutex);
    shared_hit =
        shard.cache.FindAndTouch(fingerprint, epoch, /*erase_stale=*/false);
  }
  if (shared_hit != nullptr) {
    RememberLocalTemplate(fingerprint, shared_hit, epoch);
  }
  return shared_hit;
}

bool PipelineEngineEnabled() noexcept {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_EXEC_ENGINE");
  if (env == nullptr || env[0] == '\0') {
    return true;
  }
  return std::string_view(env) != "legacy";
}

// Computes the requested pipeline DOP for a lowered plan from its subtree work
// estimate while honoring forced single-threaded/always-spill mode, explicit
// operator memory overrides, CpuSet affinity, and concurrent query parallelism
// budgets (PIPE-01).
size_t PipelineRequestedDopForPlan(const Plan& plan) {
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.AlwaysSpillEnabled()) {
    return 1;
  }
  if (plan != nullptr &&
      dynamic_cast<const EmptyPlan*>(plan.get()) != nullptr) {
    return 1;
  }
  const size_t work_rows =
      plan != nullptr ? std::max(plan->AccessRowCount(), plan->EmitRowCount())
                      : size_t{0};
  const size_t dop_tasks = work_rows == 0
                               ? std::numeric_limits<size_t>::max()
                               : std::max<size_t>(1, work_rows / 4096);
  size_t requested = ParallelWorkerCount(dop_tasks);
  if (budget.OpMemoryOverrideBytes() > 0) {
    requested = QueryMemoryGrant::ComputeEffectiveDop(
        requested, budget.OpMemoryOverrideBytes(), size_t{64} << 10);
  }
  return std::max<size_t>(1, requested);
}

bool GroupedPipelineDisabled() noexcept {
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_GROUPED_PIPELINE");
}

bool OocGroupedPipelinePressureActive(
    bool force_cascades_grouped_route) noexcept {
  if (force_cascades_grouped_route) {
    return true;
  }
  const char* route = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  if (route != nullptr && std::string_view(route) == "cascades") {
    return true;
  }
  const auto& budget = ProcessMemoryBudget::Global();
  return budget.OpMemoryOverrideBytes() > 0 || budget.AlwaysSpillEnabled() ||
         (!budget.Unlimited() &&
          budget.Limit() < ProcessMemoryBudget::kDefaultLimitBytes);
}

bool SingleTableSupportsDefaultGroupedPipeline(const SelectStatement& select,
                                               TransactionContext& ctx,
                                               bool check_order_by) {
  if (select.Sources().size() != 1 || select.Sources().front().table.empty()) {
    return false;
  }
  const SelectSource& src = select.Sources().front();
  auto tbl_or = ctx.GetTable(src.table);
  if (!tbl_or.HasValue() || !tbl_or.Value()) {
    return false;
  }
  const std::shared_ptr<Table>& tbl = tbl_or.Value();
  const Schema& tbl_schema = tbl->GetSchema();
  if (check_order_by) {
    for (const SelectStatement::OrderByTerm& ord : select.OrderBy()) {
      if (!ord.expression) {
        return false;
      }
      for (const ColumnName& col : ord.expression->TouchedColumns()) {
        bool resolved = tbl_schema.Offset(col) >= 0;
        if (!resolved && !col.schema.empty()) {
          const bool qualifier_matches =
              (!src.alias.empty() && IdentifierEquals(col.schema, src.alias)) ||
              IdentifierEquals(col.schema, src.table);
          if (qualifier_matches) {
            resolved = tbl_schema.Offset(ColumnName("", col.name)) >= 0;
          }
        }
        if (!resolved && col.schema.empty()) {
          resolved = std::ranges::any_of(
              select.SelectList(), [&](const NamedExpression& item) {
                return !item.name.empty() &&
                       IdentifierEquals(item.name, col.name);
              });
        }
        if (!resolved) {
          return false;
        }
      }
    }
  }
  return true;
}

StatusOr<Executor> LowerOptimizedPlanToExecutor(
    const Plan& plan, TransactionContext& ctx, bool capture_explain,
    PipelineContext::SubqueryExecuteFn subquery_executor,
    const std::string& fallback_reason = {},
    CustomPlanLowerer custom_lowerer = {}) {
  if (!fallback_reason.empty() && plan != nullptr) {
    PlanExplainInfo info = plan->ExplainInfo();
    info.fallback_reason = fallback_reason;
    plan->SetExplainInfo(std::move(info));
  }
  if (PipelineEngineEnabled()) {
    PipelineLoweringOptions opts;
    opts.requested_dop = PipelineRequestedDopForPlan(plan);
    opts.capture_explain = capture_explain;
    opts.subquery_executor = std::move(subquery_executor);
    opts.custom_plan_lowerer =
        MakeGroupedPlanLowerer(std::move(custom_lowerer));
    return PipelineLowering::LowerToExecutor(plan, ctx, opts);
  }
  return plan->EmitExecutor(ctx);
}

StatusOr<Executor> LowerSelectPlanExecutor(
    const Plan& plan, TransactionContext& ctx, bool distinct,
    const std::vector<Expression>& order_expressions,
    const std::vector<bool>& order_ascending,
    const std::vector<std::optional<bool>>& order_nulls_first,
    const std::vector<OocSortSink::KeySpec>& sort_keys, bool has_limit,
    size_t limit, size_t offset, bool with_ties, size_t visible_columns,
    size_t final_select_size, bool keep_plan_explain_text = false,
    bool capture_explain = false,
    PipelineContext::SubqueryExecuteFn subquery_executor = {}) {
  if (std::ranges::any_of(order_expressions,
                          [](const Expression& expr) { return !expr; }) ||
      std::ranges::any_of(sort_keys,
                          [](const auto& key) { return !key.expression; })) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  const bool need_distinct = distinct && !plan->EnforcesDistinct();
  const bool need_sort =
      !order_expressions.empty() &&
      !plan->IsOrderedBy(order_expressions, order_ascending, order_nulls_first);
  const bool need_limit =
      (has_limit || offset != 0) && !plan->EnforcesLimit(limit, offset);
  const bool need_proj = visible_columns != final_select_size;

  if (PipelineEngineEnabled() && !(with_ties && need_limit)) {
    PipelineLoweringOptions opts;
    opts.requested_dop = PipelineRequestedDopForPlan(plan);
    opts.keep_plan_explain_text = keep_plan_explain_text;
    opts.capture_explain = capture_explain;
    opts.subquery_executor = std::move(subquery_executor);
    opts.custom_plan_lowerer = MakeGroupedPlanLowerer();
    opts.apply_post_distinct = need_distinct;
    if (need_distinct && visible_columns != final_select_size) {
      // Hidden ORDER BY carriers ($order<i>) trail the visible select list;
      // DISTINCT keys on the visible prefix only, matching the grouped
      // lane's distinct_cols contract.
      opts.post_distinct_key_cols.reserve(visible_columns);
      for (size_t c = 0; c < visible_columns; ++c) {
        opts.post_distinct_key_cols.push_back(static_cast<slot_t>(c));
      }
    }
    if (need_sort) {
      opts.post_sort_keys = sort_keys;
    }
    if (need_limit) {
      if (has_limit) {
        opts.post_limit = limit;
      }
      opts.post_offset = offset;
    }
    if (need_proj) {
      const Schema& schema = plan->GetSchema();
      std::vector<Column> proj_cols;
      proj_cols.reserve(visible_columns);
      opts.post_projection.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns && i < schema.ColumnCount(); ++i) {
        opts.post_projection.emplace_back(schema.GetColumn(i).Name());
        proj_cols.push_back(schema.GetColumn(i));
      }
      opts.post_projection_schema = Schema("", std::move(proj_cols));
    }
    return PipelineLowering::LowerToExecutor(plan, ctx, opts);
  }

  Executor executor = plan->EmitExecutor(ctx);
  if (need_distinct) {
    if (visible_columns != final_select_size) {
      // Same visible-prefix contract as the pipeline branch above: hidden
      // ORDER BY carriers must not widen the duplicate key.
      std::vector<slot_t> key_cols;
      key_cols.reserve(visible_columns);
      for (size_t c = 0; c < visible_columns; ++c) {
        key_cols.push_back(static_cast<slot_t>(c));
      }
      executor = std::make_shared<DistinctExecutor>(
          std::move(executor), Schema{}, std::vector<Expression>{},
          std::move(key_cols));
    } else {
      executor = std::make_shared<DistinctExecutor>(std::move(executor));
    }
  }
  if (need_sort) {
    std::vector<SortExecutor::Key> legacy_keys;
    legacy_keys.reserve(sort_keys.size());
    for (const OocSortSink::KeySpec& k : sort_keys) {
      legacy_keys.push_back(SortExecutor::Key{.expression = k.expression,
                                              .ascending = k.ascending,
                                              .nulls_first = k.nulls_first,
                                              .collation = k.collation});
    }
    executor = std::make_shared<SortExecutor>(
        std::move(executor), plan->GetSchema(), std::move(legacy_keys));
  }
  if (need_limit) {
    if (with_ties && !sort_keys.empty()) {
      std::vector<TopNExecutor::Key> topn_keys;
      topn_keys.reserve(sort_keys.size());
      for (const OocSortSink::KeySpec& k : sort_keys) {
        topn_keys.push_back(TopNExecutor::Key{.expression = k.expression,
                                              .ascending = k.ascending,
                                              .nulls_first = k.nulls_first,
                                              .collation = k.collation});
      }
      executor = std::make_shared<TopNExecutor>(
          std::move(executor), plan->GetSchema(), std::move(topn_keys), limit,
          offset, /*with_ties=*/true);
    } else {
      executor =
          std::make_shared<LimitExecutor>(std::move(executor), limit, offset);
    }
  }
  if (need_proj) {
    std::vector<NamedExpression> visible;
    visible.reserve(visible_columns);
    const Schema& schema = plan->GetSchema();
    for (size_t i = 0; i < visible_columns && i < schema.ColumnCount(); ++i) {
      visible.emplace_back(schema.GetColumn(i).Name());
    }
    executor = std::make_shared<Projection>(std::move(visible), schema,
                                            std::move(executor));
  }
  return executor;
}

std::optional<Executor> ServeCompiledSelect(
    TransactionContext& ctx, const CompiledPlan& compiled,
    bool capture_explain = false,
    PipelineContext::SubqueryExecuteFn subquery_executor = {}) {
  // Mirrors the executor-construction tail of PrepareStatement(kSelect);
  // shape metadata was captured from an identical bound statement at fill.
  const CompiledPlan::SelectShape& shape = *compiled.select_shape;
  std::vector<OocSortSink::KeySpec> sort_keys;
  sort_keys.reserve(shape.sort_keys.size());
  for (size_t i = 0; i < shape.sort_keys.size(); ++i) {
    const auto& key = shape.sort_keys[i];
    sort_keys.push_back(OocSortSink::KeySpec{
        .expression = key.first,
        .ascending = key.second,
        .nulls_first = i < shape.order_nulls_first.size()
                           ? shape.order_nulls_first[i]
                           : std::nullopt,
        .collation = CollationOfExpression(key.first),
    });
  }
  StatusOr<Executor> exec_or = LowerSelectPlanExecutor(
      compiled.plan, ctx, shape.distinct, shape.order_expressions,
      shape.order_ascending, shape.order_nulls_first, sort_keys,
      shape.has_limit, shape.limit, shape.offset, shape.with_ties,
      shape.visible_columns, shape.final_select_size,
      /*keep_plan_explain_text=*/false, capture_explain,
      std::move(subquery_executor));
  if (!exec_or.HasValue()) {
    return std::nullopt;
  }
  return exec_or.MoveValue();
}

}  // namespace

Executor RetainCompiledPlan(Executor executor, const CompiledPlanPtr& plan) {
  return std::make_shared<RetainedExecutor>(std::move(executor), plan);
}

bool CanDecorrelateWhereClause(
    const Expression& where_clause,
    const std::unordered_set<std::string>& outer_names) {
  bool found_correlated = false;
  for (const Expression& conjunct : SplitConjuncts(where_clause)) {
    if (!conjunct || conjunct->Type() != TypeTag::kQueryExp) {
      if (ContainsQueryExpression(conjunct)) {
        return false;
      }
      continue;
    }
    const QueryExpression& query = conjunct->AsQueryExpression();
    // Non-equality quantifiers are not membership tests; the keyed
    // semi/anti rewrite cannot express them (see TryDecorrelate), so the
    // statement stays on the scope-aware relational evaluator.
    if (query.Mode() != QuantifierMode::kIn &&
        (query.Mode() != QuantifierMode::kAny ||
         query.Op() != BinaryOperation::kEquals)) {
      return false;
    }
    if (query.Query() == nullptr ||
        (!query.Exists() && query.Test() == nullptr) ||
        query.Query()->Sources().size() != 1 ||
        query.Query()->Sources()[0].query ||
        query.Query()->Sources()[0].unnest ||
        query.Query()->Sources()[0].sample.has_value() ||
        query.Query()->Sources()[0].join_condition ||
        !query.Query()->GroupBy().empty() || query.Query()->Having() ||
        query.Query()->Qualify() || query.Query()->HasLimit() ||
        query.Query()->Offset() != 0 || query.Query()->Distinct() ||
        ContainsQueryExpression(query.Query()->WhereClause())) {
      return false;
    }
    const SelectSource& inner_source = query.Query()->Sources()[0];
    std::unordered_set<std::string> inner_names{inner_source.table};
    if (!inner_source.alias.empty()) {
      inner_names.insert(inner_source.alias);
    }
    if (inner_source.table.empty()) {
      return false;
    }
    for (const Expression& inner_conjunct :
         SplitConjuncts(query.Query()->WhereClause())) {
      bool references_outer = false;
      for (const ColumnName& column : inner_conjunct->TouchedColumns()) {
        if (!column.schema.empty() && outer_names.contains(column.schema) &&
            !inner_names.contains(column.schema)) {
          references_outer = true;
          break;
        }
      }
      if (!references_outer) {
        continue;
      }
      // Mirror TryDecorrelate: a NOT IN whose subquery carries its own
      // correlation equality has tuple-valued UNKNOWN semantics the
      // null-aware anti join does not model, so the optimizer keeps that
      // conjunct as a plain filter -- which has no subquery evaluation
      // context and fails at run time ("query expression requires
      // relational evaluation").  Keep the statement on the scope-aware
      // relational evaluator instead.
      if (!query.Exists() && query.Negated()) {
        return false;
      }
      // The QueryData decorrelator intentionally accepts only column-to-column
      // equality keys. Expressions such as `outer.k + 1 = inner.k` must stay
      // on the scope-aware evaluator rather than becoming a residual filter
      // with no evaluation context.
      if (inner_conjunct->Type() != TypeTag::kBinaryExp ||
          inner_conjunct->AsBinaryExpression().Op() !=
              BinaryOperation::kEquals ||
          inner_conjunct->AsBinaryExpression().Left()->Type() !=
              TypeTag::kColumnValue ||
          inner_conjunct->AsBinaryExpression().Right()->Type() !=
              TypeTag::kColumnValue) {
        return false;
      }
      // ...and the key must cross the scopes: exactly one operand outer.
      // An outer-only equality (`x.a = x.b` inside the subquery) is rejected
      // by TryDecorrelate and would otherwise be stranded on a context-free
      // physical filter.
      const auto is_outer = [&](const Expression& operand) {
        const ColumnName& column = operand->AsColumnValue().GetColumnName();
        return !column.schema.empty() && outer_names.contains(column.schema) &&
               !inner_names.contains(column.schema);
      };
      if (is_outer(inner_conjunct->AsBinaryExpression().Left()) ==
          is_outer(inner_conjunct->AsBinaryExpression().Right())) {
        return false;
      }
    }
    bool correlated = false;
    for (const ColumnName& column :
         query.Query()->WhereClause()
             ? query.Query()->WhereClause()->TouchedColumns()
             : std::unordered_set<ColumnName>{}) {
      if (!column.schema.empty() && outer_names.contains(column.schema) &&
          !inner_names.contains(column.schema)) {
        correlated = true;
      }
    }
    // The keyed semi/anti rewrite probes with a single column. A composite
    // test (the deferred struct a row-value `(a, b) IN (...)` lowers to)
    // cannot become a probe key; declaring such a conjunct correlated here
    // would strand it on a context-free physical filter, so the statement
    // stays on the scope-aware relational evaluator.
    if (!query.Exists() && query.Test()->Type() != TypeTag::kColumnValue) {
      return false;
    }
    if (!query.Exists()) {
      const ColumnName& test_column =
          query.Test()->AsColumnValue().GetColumnName();
      correlated = correlated || (!test_column.schema.empty() &&
                                  outer_names.contains(test_column.schema) &&
                                  !inner_names.contains(test_column.schema));
    }
    if (!correlated) {
      return false;
    }
    found_correlated = true;
  }
  return found_correlated;
}

namespace {

// T3834: a bare integer ORDER BY item is a SELECT-list ordinal -- it picks
// WHICH output column to sort by, so it is semantics, not a literal the
// plan-cache fingerprint may share.  Without this, "... ORDER BY 1" and
// "... ORDER BY 2" (or f(1) vs f(2) sort keys) land on one fingerprint, and
// because Prepare rewrites the statement during ordinal re-resolution, a
// resolution from a different ordinal replays silently as "the" plan.
// Mix the raw text of every ORDER BY clause that contains a bare integer
// item into the fingerprint.  The suffix is a pure function of the statement
// text (same text -> same fingerprint -> cache still hits), and statements
// without such clauses are untouched.
std::string_view SkipSqlQuoted(std::string_view sql, size_t& i) {
  const char quote = sql[i];
  ++i;
  while (i < sql.size()) {
    if (sql[i] == '\\' && quote != '`' && i + 1 < sql.size()) {
      i += 2;
      continue;
    }
    if (sql[i] == quote) {
      ++i;
      break;
    }
    ++i;
  }
  return {};
}

bool IsWordChar(char c) {
  return (std::isalnum(static_cast<unsigned char>(c)) != 0) ||
         c == '_';  // NOLINT(readability-implicit-bool-conversion)
}

// Matches the keyword `word` at pos (case-insensitive, word-bounded);
// returns the position just past it, or npos.
size_t MatchKeyword(std::string_view sql, size_t pos, std::string_view word) {
  if (pos + word.size() > sql.size()) {
    return std::string_view::npos;
  }
  for (size_t k = 0; k < word.size(); ++k) {
    const char a = static_cast<char>(
        std::toupper(static_cast<unsigned char>(sql[pos + k])));
    if (a != word[k]) {
      return std::string_view::npos;
    }
  }
  if (pos > 0 && IsWordChar(sql[pos - 1])) {
    return std::string_view::npos;
  }
  if (pos + word.size() < sql.size() && IsWordChar(sql[pos + word.size()])) {
    return std::string_view::npos;
  }
  return pos + word.size();
}

// Skips whitespace and comments; returns the next significant position.
size_t SkipBlanks(std::string_view sql, size_t pos) {
  while (pos < sql.size()) {
    if (std::isspace(static_cast<unsigned char>(sql[pos])) !=
        0) {  // NOLINT(readability-implicit-bool-conversion)
      ++pos;
    } else if (sql.compare(pos, 2, "--") == 0) {
      pos = sql.find_first_of("\r\n", pos);
      if (pos == std::string_view::npos) {
        return sql.size();
      }
    } else if (sql.compare(pos, 2, "/*") == 0) {
      pos = sql.find("*/", pos + 2);
      if (pos == std::string_view::npos) {
        return sql.size();
      }
      pos += 2;
    } else {
      break;
    }
  }
  return pos;
}

std::string OrderByOrdinalFingerprintSuffix(std::string_view sql) {
  std::string suffix;
  size_t i = 0;
  while (i < sql.size()) {
    const char c = sql[i];
    if (c == '\'' || c == '"' || c == '`') {
      SkipSqlQuoted(sql, i);
      continue;
    }
    if ((c == '-' && sql.compare(i, 2, "--") == 0) ||
        (c == '/' && sql.compare(i, 2, "/*") == 0)) {
      i = SkipBlanks(sql, i);
      continue;
    }
    const size_t after_order = MatchKeyword(sql, i, "ORDER");
    if (after_order == std::string_view::npos) {
      ++i;
      continue;
    }
    const size_t by_pos = SkipBlanks(sql, after_order);
    const size_t after_by = MatchKeyword(sql, by_pos, "BY");
    if (after_by == std::string_view::npos) {
      i = after_order;
      continue;
    }
    // Clause extent: to the statement terminator.  Stopping at ';' (top
    // level; nested parens only delay the stop) over-captures trailing
    // clauses, which is harmless -- the suffix must merely be
    // ordinal-sensitive and text-determined.
    // The base fingerprint already collapses every numeric literal to "0";
    // re-adding the raw ORDER BY text would reintroduce literals from e.g.
    // CASE WHEN x = 1 THEN 1 ELSE 2 END and defeat template reuse.  Keep only
    // bare ordinals -- integers that start a top-level sort key (clause start
    // or just after a comma) -- because those change plan semantics.
    size_t end = i;
    size_t paren_depth = 0;
    // Becomes false on the first significant token after "ORDER BY"; a
    // top-level comma starts a new sort key.
    bool key_start = true;
    std::string ordinals;
    while (end < sql.size() && sql[end] != ';') {
      const char e = sql[end];
      if (e == '\'' || e == '"' || e == '`') {
        SkipSqlQuoted(sql, end);
        key_start = false;
        continue;
      }
      if ((e == '-' && sql.compare(end, 2, "--") == 0) ||
          (e == '/' && sql.compare(end, 2, "/*") == 0)) {
        end = SkipBlanks(sql, end);
        continue;
      }
      if (e == '(') {
        ++paren_depth;
        key_start = false;
        ++end;
        continue;
      }
      if (e == ')') {
        if (paren_depth > 0) {
          --paren_depth;
        }
        key_start = false;
        ++end;
        continue;
      }
      if (e == ',') {
        if (paren_depth == 0) {
          key_start = true;
        }
        ++end;
        continue;
      }
      if ((std::isdigit(static_cast<unsigned char>(e)) !=
           0) &&  // NOLINT(readability-implicit-bool-conversion)
          (end == i || !IsWordChar(sql[end - 1])) &&
          (end <= 0 ||
           sql[end - 1] != '.')) {  // NOLINT(readability-simplify-boolean-expr)
        size_t digit_end = end;
        while (digit_end < sql.size() &&
               (std::isdigit(static_cast<unsigned char>(sql[digit_end])) !=
                0)) {  // NOLINT(readability-implicit-bool-conversion)
          ++digit_end;
        }
        if (digit_end == sql.size() || !IsWordChar(sql[digit_end])) {
          if (paren_depth == 0 && key_start && end >= after_by) {
            if (!ordinals.empty()) {
              ordinals.push_back(',');
            }
            ordinals.append(sql.substr(end, digit_end - end));
          }
          key_start = false;
        }
        end = digit_end;
        continue;
      }
      if ((std::isspace(static_cast<unsigned char>(e)) == 0) &&
          end >= after_by) {
        key_start = false;
      }
      ++end;
    }
    if (!ordinals.empty()) {
      suffix.append(ordinals);
      suffix.push_back('\n');
    }
    i = after_by;
  }
  return suffix;
}

// True when SQL (outside string/identifier quotes and comments) contains
// STRUCT or PROTO as a standalone keyword.  See the call site in Prepare
// for why those statements stay off the template cache (P363/432).
bool ContainsStructOrProtoKeyword(std::string_view sql) {
  size_t i = 0;
  while (i < sql.size()) {
    const char c = sql[i];
    if (c == '\'' || c == '"' || c == '`') {
      SkipSqlQuoted(sql, i);
      continue;
    }
    if ((c == '-' && sql.compare(i, 2, "--") == 0) ||
        (c == '/' && sql.compare(i, 2, "/*") == 0)) {
      i = SkipBlanks(sql, i);
      continue;
    }
    if (MatchKeyword(sql, i, "STRUCT") != std::string_view::npos ||
        MatchKeyword(sql, i, "PROTO") != std::string_view::npos) {
      return true;
    }
    ++i;
  }
  return false;
}

// True when SQL carries a FOR UPDATE clause outside quotes/comments. The two
// keywords may be separated by any whitespace/comment run (newline, two
// spaces, tab) and still parse, so a raw find("FOR UPDATE") lets those
// spellings share a fingerprint with the plain kWait plan -- a kNoWait engine
// would then replay a plan whose scan was compiled with blocking lock
// acquisition baked in.
bool ContainsForUpdateClause(std::string_view sql) {
  size_t i = 0;
  while (i < sql.size()) {
    const char c = sql[i];
    if (c == '\'' || c == '"' || c == '`') {
      SkipSqlQuoted(sql, i);
      continue;
    }
    if ((c == '-' && sql.compare(i, 2, "--") == 0) ||
        (c == '/' && sql.compare(i, 2, "/*") == 0)) {
      i = SkipBlanks(sql, i);
      continue;
    }
    const size_t after_for = MatchKeyword(sql, i, "FOR");
    if (after_for == std::string_view::npos) {
      ++i;
      continue;
    }
    if (MatchKeyword(sql, SkipBlanks(sql, after_for), "UPDATE") !=
        std::string_view::npos) {
      return true;
    }
    i = after_for;
  }
  return false;
}

// Returns the INT64 value of an ORDER BY item that is a constant integer.
// GoogleSQL parses `-1` as UnaryExp(kMinus, IntLiteral(1)), so a bare
// kConstantValue check misses negative ordinals and leaves a constant sort
// key that silently orders nothing. Unwrap a constant unary minus so such
// ordinals reach the existing range check and are rejected.
std::optional<int64_t> ConstantIntegerOrdinal(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return std::nullopt;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    const Value& value = expression->AsConstantValue().GetValue();
    if (value.type != ValueType::kInt64 || value.IsNull()) {
      return std::nullopt;
    }
    return value.value.int_value;
  }
  if (expression->Type() == TypeTag::kUnaryExp) {
    const auto& unary = expression->AsUnaryExpression();
    const std::optional<int64_t> child = ConstantIntegerOrdinal(unary.Child());
    if (!child.has_value() || unary.Op() != UnaryOperation::kMinus) {
      return std::nullopt;
    }
    // Negating INT64_MIN is undefined; it is far outside any ordinal range.
    if (*child == std::numeric_limits<int64_t>::min()) {
      return std::nullopt;
    }
    return -*child;
  }
  return std::nullopt;
}

// Pins statement-level clock functions (CURRENT_TIMESTAMP, CURRENT_DATETIME,
// CURRENT_DATE, CURRENT_TIME) to a single UTC instant captured once per
// statement execution (GoogleSQL / BigQuery 1-statement-1-value contract).
// Non-constant timezone arguments (e.g. `CURRENT_DATE(tz_col)`) are lowered to
// `extract_{date,datetime,time}(<pinned_utc_ts>, tz_col)` so they still share
// the exact same statement instant across all rows.
class StatementClockFolder {
 public:
  bool Fold(std::unique_ptr<Statement>& statement) {
    if (!statement) {
      return false;
    }
    switch (statement->Type()) {
      case StatementType::kSelect:
        FoldSelect(dynamic_cast<SelectStatement&>(*statement));
        break;
      case StatementType::kInsert:
        FoldInsert(dynamic_cast<InsertStatement&>(*statement));
        break;
      case StatementType::kUpdate:
        FoldUpdate(statement);
        break;
      case StatementType::kDelete:
        FoldDelete(statement);
        break;
      case StatementType::kMerge:
        FoldMerge(statement);
        break;
      case StatementType::kCreateTable: {
        auto& ct = dynamic_cast<CreateTableStatement&>(*statement);
        if (ct.AsQuery()) {
          FoldSelect(*ct.AsQuery());
        }
        break;
      }
      case StatementType::kCreateMaterializedView: {
        auto& cmv = dynamic_cast<CreateMaterializedViewStatement&>(*statement);
        if (cmv.Query()) {
          FoldSelect(*cmv.Query());
        }
        break;
      }
      default:
        break;
    }
    return folded_any_;
  }

 private:
  void EnsurePinned() {
    if (!pinned_utc_ts_.empty()) {
      return;
    }
    const std::time_t now =
        std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::tm utc{};
    platform::GmTime(static_cast<int64_t>(now), &utc);
    std::array<char, 32> buf{};
    if (std::strftime(buf.data(), buf.size(), "%Y-%m-%d %H:%M:%S", &utc) > 0) {
      pinned_utc_ts_ = std::string(buf.data()) + "+00";
    }
  }

  Expression RewriteExpr(const Expression& expr, bool* changed) {
    if (!expr) {
      return expr;
    }
    switch (expr->Type()) {
      case TypeTag::kBinaryExp: {
        const auto& bin = expr->AsBinaryExpression();
        bool lc = false;
        bool rc = false;
        Expression l = RewriteExpr(bin.Left(), &lc);
        Expression r = RewriteExpr(bin.Right(), &rc);
        if (!lc && !rc) {
          return expr;
        }
        *changed = true;
        return BinaryExpressionExp(std::move(l), bin.Op(), std::move(r));
      }
      case TypeTag::kUnaryExp: {
        const auto& un = expr->AsUnaryExpression();
        bool cc = false;
        Expression c = RewriteExpr(un.Child(), &cc);
        if (!cc) {
          return expr;
        }
        *changed = true;
        return UnaryExpressionExp(std::move(c), un.Op());
      }
      case TypeTag::kAggregateExp: {
        const auto& agg = expr->AsAggregateExpression();
        bool any = false;
        Expression child = RewriteExpr(agg.Child(), &any);
        Expression sec = RewriteExpr(agg.SecondaryArg(), &any);
        std::vector<Expression> trailing;
        trailing.reserve(agg.TrailingArgs().size());
        for (const Expression& extra : agg.TrailingArgs()) {
          trailing.push_back(RewriteExpr(extra, &any));
        }
        Expression wf = agg.HasWhereFilter()
                            ? RewriteExpr(agg.WhereFilter(), &any)
                            : nullptr;
        Expression hc = agg.Having() != AggregateHavingModifier::kNone
                            ? RewriteExpr(agg.HavingCondition(), &any)
                            : nullptr;
        std::vector<WindowOrderTerm> order;
        order.reserve(agg.InnerOrderBy().size());
        for (const WindowOrderTerm& term : agg.InnerOrderBy()) {
          WindowOrderTerm copy = term;
          copy.expression = RewriteExpr(term.expression, &any);
          order.push_back(std::move(copy));
        }
        std::vector<Expression> inner_gb;
        inner_gb.reserve(agg.InnerGroupBy().size());
        for (const Expression& key : agg.InnerGroupBy()) {
          inner_gb.push_back(RewriteExpr(key, &any));
        }
        if (!any) {
          return expr;
        }
        *changed = true;
        auto rebuilt = std::make_shared<AggregateExpression>(
            agg.GetType(), std::move(child), agg.Distinct());
        rebuilt->SetNullHandling(agg.GetNullHandling());
        if (sec) {
          rebuilt->SetSecondaryArg(std::move(sec));
        }
        if (!trailing.empty()) {
          rebuilt->SetTrailingArgs(std::move(trailing));
        }
        if (wf) {
          rebuilt->SetWhereFilter(std::move(wf));
        }
        if (agg.Having() != AggregateHavingModifier::kNone) {
          rebuilt->SetHaving(agg.Having(), std::move(hc));
        }
        if (!order.empty()) {
          rebuilt->SetInnerOrderBy(std::move(order));
        }
        if (agg.InnerLimit().has_value()) {
          rebuilt->SetInnerLimit(agg.InnerLimit());
        }
        if (!inner_gb.empty()) {
          rebuilt->SetInnerGroupBy(std::move(inner_gb));
        }
        rebuilt->SetArrayElementSqlType(agg.ArrayElementSqlType());
        return Expression{std::move(rebuilt)};
      }
      case TypeTag::kCaseExp: {
        const auto& ce = expr->AsCaseExpression();
        bool any = false;
        std::vector<std::pair<Expression, Expression>> clauses;
        clauses.reserve(ce.when_clauses_.size());
        for (const auto& [w, t] : ce.when_clauses_) {
          Expression nw = RewriteExpr(w, &any);
          Expression nt = RewriteExpr(t, &any);
          clauses.emplace_back(std::move(nw), std::move(nt));
        }
        Expression ne = RewriteExpr(ce.else_clause_, &any);
        if (!any) {
          return expr;
        }
        *changed = true;
        return CaseExpressionExp(std::move(clauses), std::move(ne));
      }
      case TypeTag::kInExp: {
        const auto& in = expr->AsInExpression();
        bool any = false;
        Expression child = RewriteExpr(in.child_, &any);
        std::vector<Expression> list;
        list.reserve(in.list_.size());
        for (const Expression& item : in.list_) {
          list.push_back(RewriteExpr(item, &any));
        }
        if (!any) {
          return expr;
        }
        *changed = true;
        return InExpressionExp(std::move(child), std::move(list));
      }
      case TypeTag::kFunctionCallExp: {
        const auto& call = expr->AsFunctionCallExpression();
        bool any = false;
        std::vector<Expression> args;
        args.reserve(call.Args().size());
        for (const Expression& arg : call.Args()) {
          args.push_back(RewriteExpr(arg, &any));
        }
        const std::string& fn_name = call.FuncName();
        const bool is_safe = fn_name.starts_with("safe.");
        const std::string_view base = is_safe
                                          ? std::string_view(fn_name).substr(5)
                                          : std::string_view(fn_name);
        if (base == "current_timestamp" && args.empty()) {
          EnsurePinned();
          if (!pinned_utc_ts_.empty()) {
            *changed = true;
            folded_any_ = true;
            return ConstantValueExp(Value(std::string(pinned_utc_ts_)));
          }
        } else if ((base == "current_datetime" || base == "current_date" ||
                    base == "current_time") &&
                   args.size() <= 1) {
          EnsurePinned();
          if (!pinned_utc_ts_.empty()) {
            const std::string extract_fn =
                base == "current_datetime"
                    ? "extract_datetime"
                    : (base == "current_date" ? "extract_date"
                                              : "extract_time");
            if (args.empty()) {
              StatusOr<Value> val = ExecuteFunction(
                  extract_fn, {Value(std::string(pinned_utc_ts_)),
                               Value(GetDefaultTimeZone())});
              if (val.HasValue()) {
                *changed = true;
                folded_any_ = true;
                return ConstantValueExp(val.MoveValue());
              }
            } else if (args[0] && args[0]->Type() == TypeTag::kConstantValue) {
              StatusOr<Value> val = ExecuteFunction(
                  extract_fn, {Value(std::string(pinned_utc_ts_)),
                               args[0]->AsConstantValue().GetValue()});
              if (val.HasValue()) {
                *changed = true;
                folded_any_ = true;
                return ConstantValueExp(val.MoveValue());
              }
              if (is_safe) {
                *changed = true;
                folded_any_ = true;
                return ConstantValueExp(Value());
              }
            } else if (args[0]) {
              *changed = true;
              folded_any_ = true;
              Expression extraction = FunctionCallExp(
                  extract_fn,
                  {ConstantValueExp(Value(std::string(pinned_utc_ts_))),
                   std::move(args[0])});
              if (is_safe) {
                return FunctionCallExp("nulliferror", {std::move(extraction)});
              }
              return extraction;
            }
          }
        }
        if (!any) {
          return expr;
        }
        *changed = true;
        return FunctionCallExp(call.FuncName(), std::move(args));
      }
      case TypeTag::kArrayExp: {
        const auto& arr = expr->AsArrayExpression();
        bool any = false;
        std::vector<Expression> elems;
        elems.reserve(arr.Elements().size());
        for (const Expression& el : arr.Elements()) {
          elems.push_back(RewriteExpr(el, &any));
        }
        if (!any) {
          return expr;
        }
        *changed = true;
        return ArrayExpressionExp(std::move(elems), arr.ElementSqlType());
      }
      case TypeTag::kQueryExp: {
        const auto& qe = expr->AsQueryExpression();
        if (qe.Query()) {
          FoldSelect(*qe.Query());
        }
        bool tc = false;
        Expression test = RewriteExpr(qe.Test(), &tc);
        if (!tc) {
          return expr;
        }
        *changed = true;
        auto rebuilt = std::make_shared<QueryExpression>(
            qe.Query(), std::move(test), qe.Exists(), qe.Negated(), qe.Op(),
            qe.Mode());
        rebuilt->SetArrayResult(qe.ArrayResult());
        rebuilt->SetArrayElementSqlType(qe.ArrayElementSqlType());
        return Expression{std::move(rebuilt)};
      }
      case TypeTag::kCastExp: {
        const auto& ce = expr->AsCastExpression();
        bool cc = false;
        Expression child = RewriteExpr(ce.Child(), &cc);
        if (!cc) {
          return expr;
        }
        *changed = true;
        return std::make_shared<CastExpression>(
            std::move(child), ce.TargetTypeName(), ce.ReturnNullOnError());
      }
      case TypeTag::kWindowFunctionExp: {
        const auto& win = expr->AsWindowFunctionCallExpression();
        bool any = false;
        std::vector<Expression> args;
        args.reserve(win.args.size());
        for (const Expression& arg : win.args) {
          args.push_back(RewriteExpr(arg, &any));
        }
        Expression wf = RewriteExpr(win.where_filter, &any);
        std::vector<WindowOrderTerm> inner_ob;
        inner_ob.reserve(win.inner_order_by.size());
        for (const WindowOrderTerm& term : win.inner_order_by) {
          WindowOrderTerm copy = term;
          copy.expression = RewriteExpr(term.expression, &any);
          inner_ob.push_back(std::move(copy));
        }
        std::vector<Expression> part_by;
        part_by.reserve(win.partition_by.size());
        for (const Expression& k : win.partition_by) {
          part_by.push_back(RewriteExpr(k, &any));
        }
        std::vector<WindowOrderTerm> order_by;
        order_by.reserve(win.order_by.size());
        for (const WindowOrderTerm& term : win.order_by) {
          WindowOrderTerm copy = term;
          copy.expression = RewriteExpr(term.expression, &any);
          order_by.push_back(std::move(copy));
        }
        WindowFrameBound fstart = win.frame_start;
        if (fstart.offset) {
          fstart.offset = RewriteExpr(fstart.offset, &any);
        }
        WindowFrameBound fend = win.frame_end;
        if (fend.offset) {
          fend.offset = RewriteExpr(fend.offset, &any);
        }
        if (!any) {
          return expr;
        }
        *changed = true;
        auto rebuilt = std::make_shared<WindowFunctionCallExpression>();
        rebuilt->function = win.function;
        rebuilt->args = std::move(args);
        rebuilt->where_filter = std::move(wf);
        rebuilt->distinct = win.distinct;
        rebuilt->inner_order_by = std::move(inner_ob);
        rebuilt->inner_limit = win.inner_limit;
        rebuilt->partition_by = std::move(part_by);
        rebuilt->order_by = std::move(order_by);
        rebuilt->frame_unit = win.frame_unit;
        rebuilt->frame_start = std::move(fstart);
        rebuilt->frame_end = std::move(fend);
        rebuilt->has_frame = win.has_frame;
        rebuilt->exclusion = win.exclusion;
        rebuilt->respect_nulls = win.respect_nulls;
        rebuilt->ignore_nulls = win.ignore_nulls;
        return Expression{std::move(rebuilt)};
      }
      case TypeTag::kLambdaExp: {
        const auto& lam = expr->AsLambdaExpression();
        bool bc = false;
        Expression body = RewriteExpr(lam.Body(), &bc);
        if (!bc) {
          return expr;
        }
        *changed = true;
        return std::make_shared<LambdaExpression>(lam.Parameters(),
                                                  std::move(body));
      }
      default:
        return expr;
    }
  }

  void FoldSelect(SelectStatement& select) {
    if (!visited_.insert(&select).second) {
      return;
    }
    {
      bool any = false;
      std::vector<NamedExpression> items = select.SelectList();
      for (NamedExpression& item : items) {
        bool c = false;
        Expression orig = item.expression;
        Expression next = RewriteExpr(item.expression, &c);
        if (c) {
          if (item.name.empty() && orig) {
            item.name = orig->ToString();
          }
          item.expression = std::move(next);
          any = true;
        }
        if (item.star_modifiers != nullptr &&
            !item.star_modifiers->replace_items.empty()) {
          bool star_changed = false;
          StarModifiers updated = *item.star_modifiers;
          for (StarReplaceItem& rep : updated.replace_items) {
            bool rc = false;
            Expression rnext = RewriteExpr(rep.expression, &rc);
            if (rc) {
              rep.expression = std::move(rnext);
              star_changed = true;
            }
          }
          if (star_changed) {
            item.star_modifiers =
                std::make_shared<const StarModifiers>(std::move(updated));
            any = true;
          }
        }
      }
      if (any) {
        select.SetSelectList(std::move(items));
      }
    }
    if (select.WhereClause()) {
      bool c = false;
      Expression next = RewriteExpr(select.WhereClause(), &c);
      if (c) {
        select.SetWhereClause(std::move(next));
      }
    }
    if (!select.GroupBy().empty()) {
      bool any = false;
      std::vector<Expression> gb = select.GroupBy();
      for (Expression& e : gb) {
        e = RewriteExpr(e, &any);
      }
      if (any) {
        select.SetGroupBy(std::move(gb));
      }
    }
    if (select.Having()) {
      bool c = false;
      Expression next = RewriteExpr(select.Having(), &c);
      if (c) {
        select.SetHaving(std::move(next));
      }
    }
    if (select.Qualify()) {
      bool c = false;
      Expression next = RewriteExpr(select.Qualify(), &c);
      if (c) {
        select.SetQualify(std::move(next));
      }
    }
    if (!select.OrderBy().empty()) {
      bool any = false;
      std::vector<SelectStatement::OrderByTerm> ob = select.OrderBy();
      for (auto& term : ob) {
        term.expression = RewriteExpr(term.expression, &any);
      }
      if (any) {
        select.SetOrderBy(std::move(ob));
      }
    }
    if (!select.DistinctOn().empty()) {
      bool any = false;
      std::vector<Expression> don = select.DistinctOn();
      for (Expression& e : don) {
        e = RewriteExpr(e, &any);
      }
      if (any) {
        select.SetDistinctOn(std::move(don));
      }
    }
    if (!select.Sources().empty()) {
      bool any = false;
      std::vector<SelectSource> sources = select.Sources();
      for (SelectSource& src : sources) {
        if (src.query) {
          FoldSelect(*src.query);
        }
        if (src.join_condition) {
          src.join_condition = RewriteExpr(src.join_condition, &any);
        }
        if (src.unnest) {
          src.unnest = RewriteExpr(src.unnest, &any);
        }
        if (src.sample.has_value()) {
          if (src.sample->size) {
            src.sample->size = RewriteExpr(src.sample->size, &any);
          }
          if (src.sample->repeatable_seed.has_value() &&
              *src.sample->repeatable_seed) {
            *src.sample->repeatable_seed =
                RewriteExpr(*src.sample->repeatable_seed, &any);
          }
          for (Expression& part : src.sample->partition_by) {
            if (part) {
              part = RewriteExpr(part, &any);
            }
          }
        }
      }
      if (any) {
        select.SetSources(std::move(sources));
      }
    }
    for (const auto& [cte_name, cte_query] : select.WithQueries()) {
      if (cte_query) {
        FoldSelect(*cte_query);
      }
    }
    for (const auto& branch : select.UnionAll()) {
      if (branch) {
        FoldSelect(*branch);
      }
    }
    if (const auto& tree = select.GetSetOperationTree(); tree != nullptr) {
      if (tree->first) {
        FoldSelect(*tree->first);
      }
      for (const auto& branch : tree->branches) {
        if (branch) {
          FoldSelect(*branch);
        }
      }
    }
  }

  void FoldInsert(InsertStatement& insert) {
    for (auto& row : insert.MutableValues()) {
      bool unused = false;
      for (Expression& val : row) {
        val = RewriteExpr(val, &unused);
      }
    }
    if (insert.Query()) {
      FoldSelect(*insert.Query());
    }
    {
      bool unused = false;
      auto& conflict = insert.MutableOnConflict();
      for (auto& [col, expr] : conflict.conflict_updates) {
        expr = RewriteExpr(expr, &unused);
      }
      if (conflict.conflict_where) {
        conflict.conflict_where = RewriteExpr(conflict.conflict_where, &unused);
      }
    }
    for (NamedExpression& ret : insert.MutableReturning()) {
      bool c = false;
      Expression orig = ret.expression;
      Expression next = RewriteExpr(ret.expression, &c);
      if (c) {
        if (ret.name.empty() && orig) {
          ret.name = orig->ToString();
        }
        ret.expression = std::move(next);
      }
    }
  }

  void FoldUpdate(std::unique_ptr<Statement>& statement) {
    auto& upd = dynamic_cast<UpdateStatement&>(*statement);
    for (auto& [col, expr] : upd.MutableSetClause()) {
      bool unused = false;
      expr = RewriteExpr(expr, &unused);
    }
    if (upd.HasNestedDml()) {
      bool any = false;
      std::vector<NestedDmlItem> items = upd.NestedItems();
      for (auto& item : items) {
        item.predicate = RewriteExpr(item.predicate, &any);
        item.set_value = RewriteExpr(item.set_value, &any);
        for (auto& row : item.insert_values) {
          for (Expression& val : row) {
            val = RewriteExpr(val, &any);
          }
        }
        if (item.insert_query) {
          FoldSelect(*item.insert_query);
        }
      }
      if (any) {
        upd.SetNestedItems(std::move(items));
      }
    }
    if (upd.WhereClause()) {
      bool wc = false;
      Expression new_where = RewriteExpr(upd.WhereClause(), &wc);
      if (wc) {
        auto rebuilt = std::make_unique<UpdateStatement>(
            upd.TableName(), upd.SetClause(), std::move(new_where));
        rebuilt->SetAlias(upd.Alias());
        rebuilt->SetNestedItems(upd.NestedItems());
        rebuilt->SetAssertRowsModified(upd.AssertRowsModified());
        statement = std::move(rebuilt);
      }
    }
  }

  void FoldDelete(std::unique_ptr<Statement>& statement) {
    auto& del = dynamic_cast<DeleteStatement&>(*statement);
    if (del.WhereClause()) {
      bool wc = false;
      Expression new_where = RewriteExpr(del.WhereClause(), &wc);
      if (wc) {
        auto rebuilt = std::make_unique<DeleteStatement>(del.TableName(),
                                                         std::move(new_where));
        rebuilt->SetAlias(del.Alias());
        rebuilt->SetAssertRowsModified(del.AssertRowsModified());
        statement = std::move(rebuilt);
      }
    }
  }

  void FoldMerge(std::unique_ptr<Statement>& statement) {
    auto& merge = dynamic_cast<MergeStatement&>(*statement);
    if (merge.Source()) {
      FoldSelect(*merge.Source());
    }
    {
      bool any = false;
      std::vector<MergeWhenClause> clauses = merge.Clauses();
      for (MergeWhenClause& clause : clauses) {
        clause.condition = RewriteExpr(clause.condition, &any);
        for (auto& [col, expr] : clause.action.set_clause) {
          expr = RewriteExpr(expr, &any);
        }
        for (Expression& val : clause.action.insert_values) {
          val = RewriteExpr(val, &any);
        }
      }
      if (any) {
        merge.SetClauses(std::move(clauses));
      }
    }
    if (merge.OnCondition()) {
      bool oc = false;
      Expression new_on = RewriteExpr(merge.OnCondition(), &oc);
      if (oc) {
        auto rebuilt = std::make_unique<MergeStatement>(
            merge.TargetTable(), merge.Source(), merge.SourceAlias(),
            std::move(new_on));
        rebuilt->SetTargetAlias(merge.TargetAlias());
        rebuilt->SetDesugaredFromUpdate(merge.DesugaredFromUpdate());
        rebuilt->SetClauses(merge.Clauses());
        statement = std::move(rebuilt);
      }
    }
  }

  std::string pinned_utc_ts_;
  bool folded_any_{false};
  std::unordered_set<const SelectStatement*> visited_;
};

// Deep-clones ColumnValue nodes inside an unnamed SELECT-list expression so
// later in-place column qualification (`a` -> `t.a`) does not alter the
// display-name template used on compiled-plan cache replay.
Expression CloneColumnValuesForDisplay(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return expr;
  }
  switch (expr->Type()) {
    case TypeTag::kColumnValue:
      return ColumnValueExp(expr->AsColumnValue().GetColumnName());
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      return BinaryExpressionExp(CloneColumnValuesForDisplay(b.Left()), b.Op(),
                                 CloneColumnValuesForDisplay(b.Right()));
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      return UnaryExpressionExp(CloneColumnValuesForDisplay(u.Child()), u.Op());
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fn = expr->AsFunctionCallExpression();
      std::vector<Expression> args;
      args.reserve(fn.Args().size());
      for (const Expression& arg : fn.Args()) {
        args.push_back(CloneColumnValuesForDisplay(arg));
      }
      return FunctionCallExp(fn.FuncName(), std::move(args));
    }
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      clauses.reserve(c.when_clauses_.size());
      for (const auto& [cond, val] : c.when_clauses_) {
        clauses.emplace_back(CloneColumnValuesForDisplay(cond),
                             CloneColumnValuesForDisplay(val));
      }
      return CaseExpressionExp(std::move(clauses),
                               CloneColumnValuesForDisplay(c.else_clause_));
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      std::vector<Expression> list;
      list.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        list.push_back(CloneColumnValuesForDisplay(item));
      }
      return InExpressionExp(CloneColumnValuesForDisplay(in.child_),
                             std::move(list));
    }
    case TypeTag::kArrayExp: {
      const auto& arr = expr->AsArrayExpression();
      std::vector<Expression> elems;
      elems.reserve(arr.Elements().size());
      for (const Expression& elem : arr.Elements()) {
        elems.push_back(CloneColumnValuesForDisplay(elem));
      }
      return ArrayExpressionExp(std::move(elems), arr.ElementSqlType());
    }
    default:
      return expr;
  }
}

}  // namespace

StatusOr<Executor> SqlEngine::Prepare(TransactionContext& ctx,
                                      std::string_view sql) {
  return PrepareImpl(ctx, sql, /*begin_timer=*/true);
}

StatusOr<Executor> SqlEngine::PrepareParameterized(
    TransactionContext& ctx, std::string_view sql_with_dollar_params,
    const std::vector<Value>& parameters) {
  last_error_.clear();
  last_dml_table_.clear();
  last_parse_input_offset_.reset();
  last_parse_failure_retryable_ = false;
  last_statement_type_.reset();
  last_query_is_literal_constant_ = false;
  result_column_names_.clear();
  result_column_types_.clear();
  result_columns_.clear();

  const std::string types_sig = ParamTypesSignature(parameters);
  ParameterizedSpecLruCache& spec_cache = ThreadParameterizedSpecCache();
  if (const ParameterizedTemplatePlan* cached_spec = spec_cache.FindAndTouch(
          sql_with_dollar_params, types_sig, for_update_wait_mode_)) {
    StatusOr<std::vector<Value>> slot_values =
        BindParameterizedSlots(*cached_spec, parameters);
    if (!slot_values.HasValue()) {
      last_error_ = slot_values.GetStatus().GetMessage();
      return slot_values.GetStatus();
    }
    const PrecomputedTemplateArg arg{
        .templated = SqlTemplate{.fingerprint = cached_spec->fingerprint,
                                 .parameters = slot_values.MoveValue(),
                                 .templatable = true},
        .bind_parsed_literals = true};
    return PrepareImpl(ctx, cached_spec->parse_sql, /*begin_timer=*/true, &arg);
  }

  StatusOr<ParameterizedTemplatePlan> expanded_or =
      ExpandDollarParameters(sql_with_dollar_params, parameters);
  if (!expanded_or.HasValue()) {
    last_error_ = expanded_or.GetStatus().GetMessage();
    return expanded_or.GetStatus();
  }
  ParameterizedTemplatePlan expanded = expanded_or.MoveValue();
  const bool is_explain = ParseExplain(sql_with_dollar_params).has_value();
  if (is_explain || ContainsStructOrProtoKeyword(expanded.parse_sql)) {
    expanded.templatable = false;
  }
  if (!expanded.templatable) {
    return PrepareImpl(ctx, expanded.expanded_sql, /*begin_timer=*/true);
  }
  const std::string ordinal_suffix =
      OrderByOrdinalFingerprintSuffix(expanded.parse_sql);
  if (!ordinal_suffix.empty()) {
    expanded.fingerprint += "\n--order-by-ordinal:" + ordinal_suffix;
  }
  if (for_update_wait_mode_ == ForUpdateWaitMode::kNoWait &&
      ContainsForUpdateClause(expanded.parse_sql)) {
    expanded.fingerprint.append("\n-- for-update-nowait");
  }
  const bool need_cold_rebind = expanded.parse_sql != expanded.expanded_sql;
  StatusOr<std::vector<Value>> slot_values =
      BindParameterizedSlots(expanded, parameters);
  if (!slot_values.HasValue()) {
    last_error_ = slot_values.GetStatus().GetMessage();
    return slot_values.GetStatus();
  }
  const PrecomputedTemplateArg arg{
      .templated = SqlTemplate{.fingerprint = expanded.fingerprint,
                               .parameters = slot_values.MoveValue(),
                               .templatable = true},
      .bind_parsed_literals = need_cold_rebind};
  std::string parse_sql = expanded.parse_sql;
  spec_cache.Put(sql_with_dollar_params, types_sig, for_update_wait_mode_,
                 std::move(expanded));
  return PrepareImpl(ctx, parse_sql, /*begin_timer=*/true, &arg);
}

StatusOr<Executor> SqlEngine::PrepareImpl(
    TransactionContext& ctx, std::string_view sql, bool begin_timer,
    const PrecomputedTemplateArg* precomputed_template) {
  last_error_.clear();
  last_dml_table_.clear();
  last_parse_input_offset_.reset();
  last_parse_failure_retryable_ = false;
  last_statement_type_.reset();
  last_query_is_literal_constant_ = false;
  result_column_names_.clear();
  result_column_types_.clear();
  result_columns_.clear();
  shared_grouping_cores_.clear();
  fused_sibling_aggregates_ = 0;
  cte_restriction_pushdowns_ = 0;
  inner_prefix_pullups_ = 0;
  cte_materialization_attempts_ = 0;
  if (begin_timer) {
    ctx.txn_.BeginStatementTimer();
  }
  const uint64_t write_epoch = ctx.txn_.WriteEpoch();
  const lsn_t log_end = ctx.txn_.PrevRecordEndLSN();
  const bool catalog_was_dirty = ctx.txn_.IsCatalogDirty();
  const auto finish = [&](StatusOr<Executor> result) {
    const bool wrote_during_prepare =
        ctx.txn_.WriteEpoch() != write_epoch ||
        ctx.txn_.PrevRecordEndLSN() != log_end ||
        (ctx.txn_.IsCatalogDirty() && !catalog_was_dirty);
    return FinishPrepareWithTimeout(ctx.txn_, std::move(result),
                                    wrote_during_prepare, &last_error_);
  };
  ScopedActiveTempTableDb active_temp_db(database_->CatalogInstanceId());
  // Persisted views expand at FROM-reference time in the visitor, so the
  // session registry must be current before the statement is visited.
  const Status view_status = EnsureViewsRegistered(ctx);
  if (view_status != Status::kSuccess) {
    last_error_ =
        "failed to read the view catalog: " + view_status.GetMessage();
    return finish(StatusError(view_status.GetCode(), last_error_));
  }
  const std::optional<ExplainRequest> explain = ParseExplain(sql);
  if (explain && !explain->error.empty()) {
    last_error_ = explain->error;
    return finish(StatusError(StatusCode::kInvalidArgument, last_error_));
  }
  const std::string_view query_sql = explain ? explain->query : sql;
  if (explain && query_sql.empty()) {
    last_error_ = "EXPLAIN requires a query";
    return finish(StatusError(StatusCode::kInvalidArgument, last_error_));
  }
  const auto explain_planning_start = std::chrono::steady_clock::now();
  if (!explain) {
    if (const std::optional<AnalyzeRequest> analyze = ParseAnalyze(sql)) {
      last_statement_type_ = StatementType::kAnalyze;
      result_column_names_ = {"command", "table", "rows"};
      // P3555: publish the declared types alongside the names. Without
      // them BuildColumnDescriptions falls back to the first-row sample,
      // and an ANALYZE over zero tables (no sample row) answered every
      // column as text, leaving typed JDBC clients unable to read `rows`.
      result_column_types_ = {ValueType::kVarChar, ValueType::kVarChar,
                              ValueType::kInt64};
      result_columns_.clear();
      try {
        StatusOr<Executor> executed = ExecuteAnalyze(*database_, ctx, *analyze);
        if (!executed.HasValue()) {
          // P709: LastError() is printed verbatim by the CLI and the server
          // error path; a fixed "ANALYZE failed" string hid which table or
          // reason tripped the statement.
          const Status failure = executed.GetStatus();
          const std::string& reason = failure.GetMessage();
          if (!reason.empty()) {
            last_error_ = "ANALYZE failed: " + reason;
          } else {
            std::ostringstream oss;
            oss << "ANALYZE failed: " << failure;
            last_error_ = oss.str();
          }
        }
        return finish(std::move(executed));
      } catch (const std::exception& error) {
        last_error_ = error.what();
        return finish(Status::kUnknown);
      }
    }
  }

  // no DDL/DML side effect may happen before the statement kind is known,
  // so EXPLAIN can reject non-SELECT statements without executing them.
  std::unique_ptr<Statement> statement;
  bool cache_hit = false;
  // ExtractSqlTemplate builds Values and copies strings, so it can throw
  // (e.g. std::bad_alloc on exhaustion) despite its defensive numeric scanner.
  // This call sits outside every catch below; keep Prepare's StatusOr contract
  // intact by handling that here.
  SqlTemplate templated;
  const bool bind_parsed_literals = precomputed_template != nullptr &&
                                    precomputed_template->bind_parsed_literals;
  if (precomputed_template != nullptr) {
    templated = precomputed_template->templated;
  } else {
    try {
      templated = ExtractSqlTemplate(query_sql);
    } catch (const std::exception& error) {
      last_error_ = error.what();
      return finish(Status::kUnknown);
    }
    // T3834: ORDER BY ordinals change plan semantics; mix them into the
    // fingerprint before the compiled-plan serve, the template lookup and the
    // fill-site candidate are all derived from it.
    if (templated.templatable) {
      const std::string ordinal_suffix =
          OrderByOrdinalFingerprintSuffix(query_sql);
      if (!ordinal_suffix.empty()) {
        templated.fingerprint += "\n--order-by-ordinal:" + ordinal_suffix;
      }
    }
    // The compact SQL template binder intentionally handles scalar literals,
    // but it cannot preserve every nested STRUCT/PROTO constructor shape.
    if (ContainsStructOrProtoKeyword(query_sql)) {
      templated.templatable = false;
    }
    // The FOR UPDATE wait policy is baked into the plan (it becomes the scan's
    // lock mode) and GoogleSQL has no syntax for it, so the policy joins the
    // fingerprint: a cached plan filled under kWait must never replay a
    // blocking acquisition for a kNoWait engine.
    if (for_update_wait_mode_ == ForUpdateWaitMode::kNoWait &&
        ContainsForUpdateClause(query_sql)) {
      templated.fingerprint.append("\n-- for-update-nowait");
    }
  }
  // Consult the compiled-plan cache before any parse/bind/plan
  // work. Literal-free SQL bypasses the template binder and may replay only
  // an audited immutable artifact under its exact fingerprint.
  // A transaction with staged catalog changes can see an index that other
  // transactions cannot use and that may disappear on rollback.
  const bool catalog_clean =
      !ctx.txn_.IsCatalogDirty() &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp();
  const bool has_session_local_defs = HasSessionLocalDefinitions();
  const bool use_compiled_cache = !force_relational_fallback_ &&
                                  !force_cascades_grouped_route_ &&
                                  catalog_clean && !has_session_local_defs;
  if (!explain && use_compiled_cache &&
      (templated.templatable || templated.parameters.empty())) {
    if (std::optional<Executor> served =
            ServeFromPlanCache(ctx, templated.fingerprint, templated.parameters,
                               !templated.templatable)) {
      return finish(std::move(*served));
    }
  }
  // Read before any parse so a template is never stamped newer than the schema
  // it was parsed against.
  const uint64_t template_epoch = database_->SchemaEpoch();
  // A staged catalog change is as dangerous for the parsed-tree cache as for
  // the compiled-plan cache: a tree bound to an uncommitted table/column can
  // survive rollback and later resolve against a schema that no longer has
  // it. Neither read nor fill a template while the txn's catalog is dirty or
  // while session-local definitions are active.
  if (!explain && templated.templatable && catalog_clean &&
      !has_session_local_defs && !bypass_template_cache_) {
    if (const std::shared_ptr<Statement> cached =
            FindTemplate(templated.fingerprint, template_epoch)) {
      if (auto rebound = BindStatementLiterals(*cached, templated.parameters);
          rebound.HasValue()) {
        statement = rebound.MoveValue();
        cache_hit = true;
        PlanCacheStats().template_hits.fetch_add(1, std::memory_order_relaxed);
      }
      // A literal shape that drifted from the cached tree falls through and
      // parses the original SQL.
    }
  }
  if (!statement) {
    static const bool plan_profile =
        ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
    const auto parse_begin = std::chrono::steady_clock::now();
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(query_sql);
    if (plan_profile) {
      LOG(INFO) << "plan-profile: parse-subprocess="
                << std::chrono::duration<double, std::milli>(
                       std::chrono::steady_clock::now() - parse_begin)
                       .count()
                << "ms";
    }
    if (!parsed.ok) {
      last_error_ = std::move(parsed.error);
      last_parse_failure_retryable_ = parsed.retryable;
      last_parse_input_offset_ =
          explain ? static_cast<size_t>(query_sql.data() - sql.data()) : 0;
      if (parsed.not_implemented) {
        return finish(Status::kNotImplemented);
      }
      // Syntax rejections are client errors; kUnknown hid that from wire
      // status mapping (pgwire reported them like internal faults).
      return finish(Status::kInvalidArgument);
    }
    try {
      auto ast = GoogleSqlAstParser::Parse(parsed.ast);
      if (!ast.HasValue()) {
        last_error_ = ast.GetStatus().GetMessage();
        return finish(ast.GetStatus());
      }
      // Pass the exact SQL string parsed by the subprocess: per-pair
      // set-operator kinds and VIEW query bodies are recovered by slicing the
      // recorded byte ranges, which are relative to parsed.source_sql when
      // pre-rewrites (ILIKE, GROUP BY DISTINCT, DISTINCT ON, FETCH) ran.
      const std::string_view visit_sql =
          parsed.source_sql.empty() ? query_sql
                                    : std::string_view(parsed.source_sql);
      auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), visit_sql);
      if (!visited.HasValue()) {
        last_error_ = visited.GetStatus().GetMessage();
        return finish(Status::kUnknown);
      }
      statement = visited.MoveValue();
    } catch (const std::exception& error) {
      last_error_ = error.what();
      return finish(Status::kUnknown);
    }
  }
  if (!explain && statement->Type() == StatementType::kSelect) {
    const auto* select_ptr =
        dynamic_cast<const SelectStatement*>(statement.get());
    if (select_ptr != nullptr) {
      const auto& select = *select_ptr;
      const auto literal = [&](const auto& self,
                               const Expression& expression) -> bool {
        if (!expression) {
          return false;
        }
        if (expression->Type() == TypeTag::kConstantValue) {
          return true;
        }
        if (expression->Type() != TypeTag::kBinaryExp &&
            expression->Type() != TypeTag::kUnaryExp) {
          return false;
        }
        return std::ranges::all_of(
            ExpressionChildren(expression),
            [&](const Expression& child) { return self(self, child); });
      };
      last_query_is_literal_constant_ =
          select.Sources().empty() && select.WithQueries().empty() &&
          select.UnionAll().empty() && !select.GetSetOperationTree() &&
          !select.WhereClause() && select.GroupBy().empty() &&
          !select.Having() && !select.Qualify() && select.OrderBy().empty() &&
          !select.Distinct() && !select.HasDistinctOn() && !select.HasLimit() &&
          select.Offset() == 0 && !select.WithTies() && !select.ForUpdate() &&
          !select.AsStruct() && !select.SelectList().empty() &&
          std::ranges::all_of(select.SelectList(),
                              [&](const NamedExpression& item) {
                                return literal(literal, item.expression);
                              });
    }
  }
  if (explain) {
    // ExecuteExplain already checks the statement timeout around planning and
    // between ANALYZE drain batches. Wrapping its result in finish() would run
    // a *third* check after the drain completed, turning a successful EXPLAIN
    // ANALYZE into a timeout error when the planning time alone crossed the
    // deadline. Still uphold Prepare's StatusOr exception boundary.
    try {
      return ExecuteExplain(ctx, query_sql, *explain, std::move(statement),
                            explain_planning_start);
    } catch (const std::exception& error) {
      last_error_ = error.what();
      return finish(Status::kUnknown);
    }
  }

  if (statement->Type() == StatementType::kUpdate &&
      dynamic_cast<const UpdateStatement&>(*statement)
          .HasNestedDml()) {  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
    // BindStatementLiterals walks SET/WHERE/NestedItems structurally while
    // Templatize extracts literals in text order: rebinding a nested-DML
    // template mis-binds the slots (the outer WHERE takes the first nested
    // constant), so keep such statements out of the template cache.
    templated.templatable = false;
  }
  if (statement->Type() == StatementType::kSelect &&
      std::ranges::any_of(
          dynamic_cast<const SelectStatement&>(*statement).Sources(),
          [](const SelectSource& s) { return s.vector_search.has_value(); })) {
    templated.templatable = false;
  }
  if (templated.templatable && !cache_hit && catalog_clean &&
      !has_session_local_defs &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp() &&
      database_->SchemaEpoch() == template_epoch &&
      !force_relational_fallback_ && !bypass_template_cache_ &&
      !IsExplicitZeroLimit(*statement)) {
    // Template caching is best-effort; a bind failure just means the
    // statement is parsed verbatim next time.
    if (auto rebound = BindStatementLiterals(*statement, templated.parameters);
        rebound.HasValue()) {
      RememberTemplate(templated.fingerprint, rebound.MoveValue(),
                       template_epoch);
      PlanCacheStats().template_fills.fetch_add(1, std::memory_order_relaxed);
    }
  }
  if (bind_parsed_literals && !cache_hit) {
    StatusOr<std::unique_ptr<Statement>> rebound_stmt =
        BindStatementLiterals(*statement, templated.parameters);
    if (!rebound_stmt.HasValue()) {
      last_error_ = rebound_stmt.GetStatus().GetMessage();
      return finish(rebound_stmt.GetStatus());
    }
    statement = rebound_stmt.MoveValue();
  }
  // Arm the compiled-plan fill sites inside PrepareStatement; the guard
  // disarms them on every exit (including EXPLAIN, which never sets one).
  // A statement that folds subqueries into constants at prepare time must
  // neither consume a cached plan (it may hold an older fold) nor publish
  // one (Bug 57): mark its fingerprint volatile around the compile.
  dml_fold_applied_ = false;
  ScopedFoldFingerprint fold_guard(templated.fingerprint, dml_fold_applied_);
  if (use_compiled_cache) {
    set_plan_cache_candidate(templated.fingerprint, templated.parameters);
  }
  PlanCacheCandidateGuard candidate_guard{this};
  // Pin CURRENT_TIMESTAMP / CURRENT_DATETIME / CURRENT_DATE / CURRENT_TIME to
  // a single UTC instant for the whole statement (1-statement-1-value), and
  // keep the folded constant out of the compiled-plan cache so subsequent
  // executions observe a fresh clock.
  if (StatementClockFolder clock_folder; clock_folder.Fold(statement)) {
    dml_fold_applied_ = true;
    plan_cache_fingerprint_.clear();
  }
  static const bool plan_profile2 =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  const auto prepare_stmt_begin = std::chrono::steady_clock::now();
  // Statement execution (e.g. eager DML application) must uphold the
  // StatusOr contract: runtime errors surface as Status values, never as
  // escaping C++ exceptions.
  try {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        ctx.txn_.StatementDeadlineNs());
    StatusOr<Executor> result = PrepareStatement(ctx, std::move(statement));
    if (plan_profile2) {
      LOG(INFO) << "plan-profile: prepare-statement="
                << std::chrono::duration<double, std::milli>(
                       std::chrono::steady_clock::now() - prepare_stmt_begin)
                       .count()
                << "ms";
    }
    return finish(std::move(result));
  } catch (const std::exception& error) {
    last_error_ = error.what();
    return finish(Status::kUnknown);
  }
}

StatusOr<Executor> SqlEngine::ExecuteSetOperation(const SelectStatement& select,
                                                  TransactionContext& ctx) {
  // Cascades-route set operations: each operand runs through normal statement
  // routing (recursively via PrepareStatement) and the operands combine at the
  // executor level with INTERSECT binding tighter than UNION/EXCEPT, mirroring
  // the relational interpreter's precedence rules.
  std::vector<std::shared_ptr<SelectStatement>> terms;
  std::vector<SetOperationKind> pair_kinds;
  const SetOperationTree* tree = select.GetSetOperationTree().get();
  if (tree != nullptr && tree->grouped) {
    terms.push_back(tree->first);
    for (size_t i = 0; i < tree->branches.size(); ++i) {
      terms.push_back(tree->branches[i]);
      pair_kinds.push_back(i < tree->kinds.size()
                               ? tree->kinds[i]
                               : SetOperationKind::kUnionAll);
    }
  } else {
    auto head = std::make_shared<SelectStatement>(select);
    head->ClearUnionAll();
    // Set-operation modifiers belong to the concatenated result: evaluate the
    // trunk unmodified and apply ORDER BY / LIMIT after the fold.
    head->SetOrderBy({});
    head->SetLimit(std::nullopt);
    head->SetOffset(0);
    head->SetWithTies(false);
    terms.push_back(std::move(head));
    for (size_t i = 0; i < select.UnionAll().size(); ++i) {
      terms.push_back(select.UnionAll()[i]);
      pair_kinds.push_back(i < select.SetOperationKinds().size()
                               ? select.SetOperationKinds()[i]
                               : SetOperationKind::kUnionAll);
    }
  }

  // Recursive PrepareStatement calls overwrite member state (notably
  // result_column_names_); capture the outer statement's output names before
  // descending so the post-fold ORDER BY schema matches THIS statement.
  const std::vector<std::string> output_names = result_column_names_;
  // Disarm the plan-cache fill sites for the operands (same guard INSERT
  // ...SELECT uses): the armed fingerprint belongs to the WHOLE set-op
  // statement, so each operand's optimizer-route fill site would otherwise
  // cache its single-branch plan under it -- a replay would then serve only
  // the last-prepared branch and silently drop every other one.
  clear_plan_cache_candidate();

  const bool can_short_circuit_disjoint_limit =
      tree != nullptr && tree->grouped && tree->disjoint_ordered_by_head &&
      select.HasLimit() && !select.WithTies() && !select.UnionDistinct() &&
      select.Offset() <= std::numeric_limits<size_t>::max() - select.Limit() &&
      std::ranges::all_of(pair_kinds, [](SetOperationKind k) {
        return k == SetOperationKind::kUnionAll;
      });
  if (PipelineEngineEnabled() && !can_short_circuit_disjoint_limit) {
    class PreparedSetOpBranchPlan final : public PlanBase {
     public:
      PreparedSetOpBranchPlan(Executor executor, Schema schema)
          : executor_(std::move(executor)),
            schema_(std::move(schema)),
            stats_(TableStatistics(schema_)) {}

      Executor EmitExecutor(TransactionContext& /*txn*/) const override {
        return executor_;
      }
      [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
      [[nodiscard]] const TableStatistics& GetStats() const override {
        return stats_;
      }
      [[nodiscard]] const Schema& GetSchema() const override { return schema_; }
      [[nodiscard]] size_t AccessRowCount() const override { return 1; }
      [[nodiscard]] size_t EmitRowCount() const override { return 1; }
      void Dump(std::ostream& o, int indent) const override {
        if (executor_ != nullptr) {
          executor_->Dump(o, indent);
        } else {
          o << Indent(static_cast<size_t>(indent)) << "SetOpBranch\n";
        }
      }
      [[nodiscard]] std::string ToString() const override {
        return "SetOpBranch";
      }
      [[nodiscard]] const Executor& GetExecutor() const { return executor_; }

     private:
      Executor executor_;
      Schema schema_;
      TableStatistics stats_;
    };

    const auto unify_setop_type = [](ValueType left,
                                     ValueType right) -> StatusOr<ValueType> {
      if (left == ValueType::kNull) {
        return right;
      }
      if (right == ValueType::kNull || left == right) {
        return left;
      }
      if ((left == ValueType::kInt64 && right == ValueType::kDouble) ||
          (left == ValueType::kDouble && right == ValueType::kInt64)) {
        return ValueType::kDouble;
      }
      if ((left == ValueType::kDate && right == ValueType::kVarChar) ||
          (right == ValueType::kDate && left == ValueType::kVarChar)) {
        return ValueType::kDate;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "set operation inputs have incompatible types");
    };

    std::vector<Executor> branch_executors;
    std::vector<std::vector<ValueType>> branch_types;
    branch_executors.reserve(terms.size());
    branch_types.reserve(terms.size());
    std::vector<std::string> resolved_names = output_names;
    size_t expected_width = 0;

    for (size_t i = 0; i < terms.size(); ++i) {
      result_column_names_.clear();
      result_column_types_.clear();
      result_columns_.clear();
      StatusOr<Executor> prepared =
          PrepareStatement(ctx, std::make_unique<SelectStatement>(*terms[i]));
      if (!prepared.HasValue()) {
        return prepared.GetStatus();
      }
      if (i == 0 && resolved_names.empty() && !result_column_names_.empty()) {
        resolved_names = result_column_names_;
      }
      const size_t width =
          std::max(result_column_names_.size(), result_column_types_.size());
      if (width > 0) {
        if (expected_width == 0) {
          expected_width = width;
        } else if (width != expected_width) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "set operation inputs must have the same column count");
        }
      }
      std::vector<ValueType> btypes = result_column_types_;
      if (btypes.size() < width) {
        btypes.resize(width, ValueType::kNull);
      }
      // Constant-only / expression-only branches (e.g. `SELECT 2.5` or
      // `SELECT '10'`) may leave `result_column_types_` as kNull; infer their
      // literal/cast type so streaming UNION ALL promotes INT64+DOUBLE ->
      // DOUBLE and rejects INT64+STRING before emitting rows.
      std::function<ValueType(const Expression&)> infer_expr_type =
          [&](const Expression& expr) -> ValueType {
        if (!expr) {
          return ValueType::kNull;
        }
        if (expr->Type() == TypeTag::kConstantValue) {
          return expr->AsConstantValue().GetValue().type;
        }
        if (expr->Type() == TypeTag::kCastExp) {
          return expr->AsCastExpression().TargetValueType();
        }
        if (expr->Type() == TypeTag::kUnaryExp) {
          const auto& u = expr->AsUnaryExpression();
          if (u.Op() == UnaryOperation::kMinus) {
            return infer_expr_type(u.Child());
          }
        }
        if (expr->Type() == TypeTag::kBinaryExp) {
          const auto& b = expr->AsBinaryExpression();
          const ValueType lt = infer_expr_type(b.Left());
          const ValueType rt = infer_expr_type(b.Right());
          if (lt == ValueType::kDouble || rt == ValueType::kDouble) {
            return ValueType::kDouble;
          }
          if (lt == ValueType::kInt64 && rt == ValueType::kInt64) {
            return ValueType::kInt64;
          }
        }
        return ValueType::kNull;
      };
      if (terms[i] != nullptr &&
          terms[i]->SelectList().size() == btypes.size()) {
        for (size_t c = 0; c < btypes.size(); ++c) {
          if (btypes[c] == ValueType::kNull) {
            btypes[c] = infer_expr_type(terms[i]->SelectList()[c].expression);
          }
        }
      }
      branch_executors.push_back(prepared.MoveValue());
      branch_types.push_back(std::move(btypes));
    }

    const size_t schema_width = std::max(expected_width, resolved_names.size());
    if (resolved_names.size() < schema_width) {
      resolved_names.resize(schema_width);
    }
    std::vector<ValueType> unified_types(schema_width, ValueType::kNull);
    for (const auto& btypes : branch_types) {
      for (size_t c = 0; c < btypes.size() && c < schema_width; ++c) {
        ASSIGN_OR_RETURN(ValueType, common,
                         unify_setop_type(unified_types[c], btypes[c]));
        unified_types[c] = common;
      }
    }

    std::vector<Plan> branch_plans;
    branch_plans.reserve(terms.size());
    for (size_t i = 0; i < terms.size(); ++i) {
      std::vector<Column> cols;
      cols.reserve(schema_width);
      for (size_t c = 0; c < schema_width; ++c) {
        const ValueType col_type =
            c < branch_types[i].size() ? branch_types[i][c] : ValueType::kNull;
        cols.emplace_back(resolved_names[c], col_type);
      }
      branch_plans.push_back(std::make_shared<PreparedSetOpBranchPlan>(
          std::move(branch_executors[i]), Schema("", std::move(cols))));
    }

    // Build SetOperationPlan tree obeying SQL precedence: INTERSECT binds
    // tighter than UNION / EXCEPT.
    std::vector<Plan> folded_plans;
    folded_plans.reserve(branch_plans.size());
    std::vector<SetOperationKind> low_ops;
    low_ops.reserve(pair_kinds.size());
    folded_plans.push_back(std::move(branch_plans.front()));
    for (size_t i = 0; i + 1 < branch_plans.size(); ++i) {
      const SetOperationKind operation = pair_kinds[i];
      if (operation == SetOperationKind::kIntersect ||
          operation == SetOperationKind::kIntersectAll) {
        folded_plans.back() = std::make_shared<SetOperationPlan>(
            std::vector<Plan>{std::move(folded_plans.back()),
                              std::move(branch_plans[i + 1])},
            operation);
      } else {
        low_ops.push_back(operation);
        folded_plans.push_back(std::move(branch_plans[i + 1]));
      }
    }
    Plan root_plan = std::move(folded_plans.front());
    size_t j = 1;
    while (j < folded_plans.size()) {
      const SetOperationKind operation = low_ops[j - 1];
      if (operation == SetOperationKind::kUnionAll) {
        std::vector<Plan> concat_children;
        concat_children.push_back(std::move(root_plan));
        while (j < folded_plans.size() &&
               low_ops[j - 1] == SetOperationKind::kUnionAll) {
          concat_children.push_back(std::move(folded_plans[j]));
          ++j;
        }
        root_plan = std::make_shared<SetOperationPlan>(
            std::move(concat_children), SetOperationKind::kUnionAll);
      } else {
        root_plan = std::make_shared<SetOperationPlan>(
            std::vector<Plan>{std::move(root_plan), std::move(folded_plans[j])},
            operation);
        ++j;
      }
    }

    PipelineLoweringOptions opts;
    opts.capture_explain = capture_pipeline_explain_;
    opts.subquery_executor = MakeSubqueryExecutor();
    opts.custom_plan_lowerer = MakeGroupedPlanLowerer(
        [](const Plan& plan, TransactionContext& /*txn*/,
           PipelineGraph* /*graph*/, LoweredStream* out) -> StatusOr<bool> {
          if (const auto* branch =
                  dynamic_cast<const PreparedSetOpBranchPlan*>(plan.get())) {
            out->source = std::make_shared<StreamingExecutorSource>(
                branch->GetExecutor(), "SetOpBranch");
            out->operators.clear();
            out->schema = branch->GetSchema();
            out->scan_origin.reset();
            return true;
          }
          return false;
        });

    std::vector<TopNExecutor::Key> ties_keys;
    if (!select.OrderBy().empty()) {
      std::vector<OocSortSink::KeySpec> sort_keys;
      sort_keys.reserve(select.OrderBy().size());
      for (const auto& term : select.OrderBy()) {
        Expression key = term.expression;
        std::optional<slot_t> key_slot;
        if (const std::optional<int64_t> ordinal_value =
                ConstantIntegerOrdinal(key);
            ordinal_value.has_value()) {
          if (*ordinal_value < 1 ||
              std::cmp_greater(*ordinal_value, resolved_names.size())) {
            return StatusError(StatusCode::kInvalidArgument,
                               "ORDER BY ordinal out of range");
          }
          const auto ordinal = static_cast<size_t>(*ordinal_value);
          key = ReapplyCollation(
              ColumnValueExp(ColumnName(resolved_names[ordinal - 1])), key);
          if (CollationOfExpression(key) == Collation::kNone) {
            key_slot = static_cast<slot_t>(ordinal - 1);
          }
        } else if (const std::optional<CollatedOrdinal> collated =
                       AsCollatedOrdinal(key);
                   collated.has_value()) {
          if (collated->ordinal < 1 ||
              std::cmp_greater(collated->ordinal, resolved_names.size())) {
            return StatusError(StatusCode::kInvalidArgument,
                               "ORDER BY ordinal out of range");
          }
          const auto ordinal = static_cast<size_t>(collated->ordinal);
          key = ApplyCollationSpec(
              ColumnValueExp(ColumnName(resolved_names[ordinal - 1])),
              collated->spec);
        }
        const auto collation = CollationOfExpression(key);
        if (select.WithTies()) {
          ties_keys.push_back(TopNExecutor::Key{.expression = key,
                                                .ascending = term.ascending,
                                                .nulls_first = term.nulls_first,
                                                .collation = collation});
        } else {
          sort_keys.push_back(OocSortSink::KeySpec{
              .expression = std::move(key),
              .ascending = term.ascending,
              .nulls_first = term.nulls_first,
              .collation = collation,
              .column_slot = key_slot,
          });
        }
      }
      if (!select.WithTies()) {
        opts.post_sort_keys = std::move(sort_keys);
        if (select.HasLimit()) {
          opts.post_limit = select.Limit();
        }
        opts.post_offset = select.Offset();
      }
    } else if (select.WithTies()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
    } else if (select.HasLimit() || select.Offset() > 0) {
      if (select.HasLimit()) {
        opts.post_limit = select.Limit();
      }
      opts.post_offset = select.Offset();
    }

    result_column_names_ = resolved_names;
    result_column_types_ = unified_types;
    result_columns_.clear();

    opts.requested_dop = PipelineRequestedDopForPlan(root_plan);
    ASSIGN_OR_RETURN(Executor, lowered,
                     PipelineLowering::LowerToExecutor(root_plan, ctx, opts));
    if (select.WithTies() && !ties_keys.empty()) {
      const size_t ties_limit = select.HasLimit()
                                    ? select.Limit()
                                    : std::numeric_limits<size_t>::max();
      std::vector<Column> cols;
      cols.reserve(resolved_names.size());
      for (size_t c = 0; c < resolved_names.size(); ++c) {
        cols.emplace_back(resolved_names[c], unified_types[c]);
      }
      return std::make_shared<TopNExecutor>(
          std::move(lowered), Schema("", std::move(cols)), std::move(ties_keys),
          ties_limit, select.Offset(), /*with_ties=*/true);
    }
    return lowered;
  }
  const size_t short_circuit_target =
      can_short_circuit_disjoint_limit ? select.Limit() + select.Offset() : 0;
  size_t accumulated_rows = 0;
  std::vector<std::vector<Row>> term_rows;
  term_rows.reserve(terms.size());
  std::vector<ValueType> output_types;
  for (auto& term : terms) {
    // This path is only reached for set-op statements without a WITH clause
    // (the caller gates on WithQueries().empty()); WITH-bearing set ops are
    // handled by the relational route, where CTEs are already in scope.
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    StatusOr<Executor> prepared =
        PrepareStatement(ctx, std::make_unique<SelectStatement>(*term));
    if (!prepared.HasValue()) {
      return prepared.GetStatus();
    }
    // Operand preparation overwrites the engine metadata. Keep the first
    // known type at each output position, even when its rows are all NULL.
    if (output_types.size() < result_column_types_.size()) {
      output_types.resize(result_column_types_.size(), ValueType::kNull);
    }
    for (size_t column = 0; column < result_column_types_.size(); ++column) {
      if (output_types[column] == ValueType::kNull) {
        output_types[column] = result_column_types_[column];
      }
    }
    std::vector<Row> rows;
    {
      ScopedEagerExecutionTimer eager_timer(*this);
      DataChunk batch;
      while (prepared.Value()->NextBatch(&batch) != 0) {
        if (ctx.txn_.HasStatementTimeout()) {
          RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        }
        // Use geometric capacity growth across batches so accumulating many
        // batches stays O(N) instead of O(N^2) from exact size+batch reserves.
        const size_t batch_size = batch.Size();
        if (rows.capacity() - rows.size() < batch_size) {
          const size_t needed = rows.size() + batch_size;
          const size_t doubled =
              rows.capacity() <= std::numeric_limits<size_t>::max() / 2
                  ? rows.capacity() * 2
                  : std::numeric_limits<size_t>::max();
          rows.reserve(std::max(needed, doubled));
        }
        for (size_t i = 0; i < batch.Size(); ++i) {
          Row row = batch.RowAt(i);
          // Capture a concrete type from the operand rows before the fold: a
          // UNION DISTINCT / INTERSECT can drop every non-NULL row, and then
          // the empty `combined` would otherwise publish the untyped kNull
          // fallback.
          const size_t columns =
              std::min(output_types.size(), row.values_.size());
          for (size_t column = 0; column < columns; ++column) {
            if (output_types[column] == ValueType::kNull &&
                !row.values_[column].IsNull()) {
              output_types[column] = row.values_[column].type;
            }
          }
          rows.push_back(std::move(row));
        }
      }
    }
    // A term that aborted mid-stream (e.g. an aggregate overflow) must fail
    // the whole set operation; swallowing it here would silently truncate the
    // concatenated result.
    const Status term_status = prepared.Value()->GetStatus();
    if (term_status != Status::kSuccess) {
      return term_status;
    }
    accumulated_rows +=
        rows.size();  // NOLINT(readability-container-size-empty)
                      // not an emptiness check
    term_rows.push_back(std::move(rows));
    if (can_short_circuit_disjoint_limit &&  // NOLINT(readability-container-size-empty)
        accumulated_rows >= short_circuit_target) {
      // Validate remaining operands so binding/schema errors in skipped
      // branches are still surfaced, without draining their rows.
      for (size_t rest = term_rows.size(); rest < terms.size(); ++rest) {
        result_column_names_.clear();
        result_column_types_.clear();
        StatusOr<Executor> skipped = PrepareStatement(
            ctx, std::make_unique<SelectStatement>(*terms[rest]));
        if (!skipped.HasValue()) {
          return skipped.GetStatus();
        }
      }
      // NOLINTNEXTLINE(readability-container-size-empty) size comparison is
      // intentional
      pair_kinds.resize(!term_rows.empty() ? term_rows.size() - 1 : 0);
      break;
    }
  }

  const auto apply_pair =
      [](std::vector<Row> left, std::vector<Row> right,
         SetOperationKind operation) -> StatusOr<std::vector<Row>> {
    // T4751: no set-op fold can emit more rows than both inputs combined
    // (UNION ALL hits the bound exactly); reserve it up front instead of
    // regrowing per 1024-row batch.
    const size_t fold_row_bound = left.size() + right.size();
    SetOperationExecutor operation_executor(
        {std::make_shared<ConstantExecutor>(std::move(left)),
         std::make_shared<ConstantExecutor>(std::move(right))},
        operation);
    std::vector<Row> folded;
    folded.reserve(fold_row_bound);
    DataChunk batch;
    while (operation_executor.NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        folded.push_back(batch.RowAt(i));
      }
    }
    // A fold that aborted mid-materialization (incompatible branch types,
    // spill I/O failure, child executor error) must fail the whole set
    // operation: NextBatch returns 0 after FailWith, so without this check
    // the partial rows would masquerade as a successful result -- the same
    // contract the per-operand GetStatus check above enforces.
    const Status fold_status = operation_executor.GetStatus();
    if (fold_status != Status::kSuccess) {
      return fold_status;
    }
    return folded;
  };
  std::vector<Row> combined;
  {
    ScopedEagerExecutionTimer eager_timer(*this);
    std::vector<std::vector<Row>> folded_terms;
    folded_terms.reserve(term_rows.size());
    std::vector<SetOperationKind> low_ops;
    low_ops.reserve(term_rows.size());
    folded_terms.push_back(std::move(term_rows.front()));
    for (size_t i = 0; i + 1 < term_rows.size(); ++i) {
      const SetOperationKind operation = pair_kinds[i];
      const bool intersects = operation == SetOperationKind::kIntersect ||
                              operation == SetOperationKind::kIntersectAll;
      if (intersects) {
        ASSIGN_OR_RETURN(std::vector<Row>, intersected,
                         apply_pair(std::move(folded_terms.back()),
                                    std::move(term_rows[i + 1]), operation));
        folded_terms.back() = std::move(intersected);
      } else {
        low_ops.push_back(operation);
        folded_terms.push_back(std::move(term_rows[i + 1]));
      }
    }
    combined = std::move(folded_terms.front());
    for (size_t j = 1; j < folded_terms.size(); ++j) {
      ASSIGN_OR_RETURN(std::vector<Row>, next_combined,
                       apply_pair(std::move(combined),
                                  std::move(folded_terms[j]), low_ops[j - 1]));
      combined = std::move(next_combined);
    }
  }

  // The operand types collected above are only the FIRST branch's
  // declarations. SetOperationExecutor folds every operand to each column's
  // common type (INT64+DOUBLE -> DOUBLE, numeric+STRING -> VARCHAR), so the
  // rows in `combined` already carry the type actually emitted. Publish that
  // type: pgwire builds RowDescription from result_column_types_, and claiming
  // INT8 for a DOUBLE row makes typed clients misparse it. All non-NULL cells
  // of one column share the folded type; when the fold emitted no non-NULL
  // cell at all we keep the type captured from the operand rows above, so an
  // empty or all-NULL result still has a resolved column type. kNull remains
  // only when every branch was an untyped NULL.
  for (const Row& row : combined) {
    const size_t columns = std::min(output_types.size(), row.values_.size());
    for (size_t column = 0; column < columns; ++column) {
      const Value& value = row.values_[column];
      if (!value.IsNull()) {
        output_types[column] = value.type;
      }
    }
  }
  // The recursive operand prepares above clobbered result_column_names_;
  // restore the outer statement's labels.  PostgreSQL derives set-operation
  // output names from the FIRST branch, and Execute() publishes this member
  // in the QueryResult (pgwire RowDescription follows it).
  result_column_names_ = output_names;
  result_column_types_ = std::move(output_types);
  result_columns_.clear();

  Executor executor = std::make_shared<ConstantExecutor>(std::move(combined));
  if (!select.OrderBy().empty()) {
    std::vector<Column> columns;
    columns.reserve(output_names.size());
    for (const std::string& name : output_names) {
      columns.emplace_back(name, ValueType::kNull);
    }
    const Schema combined_schema("", std::move(columns));
    std::vector<SortExecutor::Key> keys;
    keys.reserve(select.OrderBy().size());
    for (const auto& term : select.OrderBy()) {
      Expression key = term.expression;
      // GoogleSQL: an integer ORDER BY item sorts by the SELECT-list
      // ordinal, not by the constant itself.  The combined schema carries
      // the first branch's output names, so bind the key to that output
      // column (a bare constant would encode identically for every row and
      // the sort would silently do nothing). Negative values, including
      // `-1` (a unary-minus expression), are rejected as out of range.
      if (const std::optional<int64_t> ordinal_value =
              ConstantIntegerOrdinal(key);
          ordinal_value.has_value()) {
        if (*ordinal_value < 1 ||
            std::cmp_greater(*ordinal_value, output_names.size())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        const auto ordinal = static_cast<size_t>(*ordinal_value);
        // `ORDER BY 1 COLLATE 'und:ci'` collates the SELECT-list item, not
        // the ordinal constant, so the clause survives the substitution.
        key = ReapplyCollation(
            ColumnValueExp(ColumnName(output_names[ordinal - 1])), key);
      } else if (const std::optional<CollatedOrdinal> collated =
                     AsCollatedOrdinal(key);
                 collated.has_value()) {
        if (collated->ordinal < 1 ||
            std::cmp_greater(collated->ordinal, output_names.size())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        const auto ordinal = static_cast<size_t>(collated->ordinal);
        key = ApplyCollationSpec(
            ColumnValueExp(ColumnName(output_names[ordinal - 1])),
            collated->spec);
      }
      auto collation = CollationOfExpression(key);
      keys.push_back(SortExecutor::Key{.expression = std::move(key),
                                       .ascending = term.ascending,
                                       .nulls_first = term.nulls_first,
                                       .collation = collation});
    }
    if (select.WithTies()) {
      const size_t ties_limit = select.HasLimit()
                                    ? select.Limit()
                                    : std::numeric_limits<size_t>::max();
      std::vector<TopNExecutor::Key> topn_keys;
      topn_keys.reserve(keys.size());
      for (SortExecutor::Key& key : keys) {
        topn_keys.push_back(
            TopNExecutor::Key{.expression = std::move(key.expression),
                              .ascending = key.ascending,
                              .nulls_first = key.nulls_first,
                              .collation = key.collation});
      }
      executor = std::make_shared<TopNExecutor>(
          std::move(executor), combined_schema, std::move(topn_keys),
          ties_limit, select.Offset(), true);
      return executor;
    }
    if (select.HasLimit()) {
      const size_t capacity =
          select.Limit() > std::numeric_limits<size_t>::max() - select.Offset()
              ? std::numeric_limits<size_t>::max()
              : select.Limit() + select.Offset();
      const bool fits_topn_budget =
          capacity <= std::numeric_limits<size_t>::max() / 160 &&
          QueryMemoryBudget::Global().CanReserve(capacity * 160);
      if (fits_topn_budget) {
        std::vector<TopNExecutor::Key> topn_keys;
        topn_keys.reserve(keys.size());
        for (SortExecutor::Key& key : keys) {
          topn_keys.push_back(
              TopNExecutor::Key{.expression = std::move(key.expression),
                                .ascending = key.ascending,
                                .nulls_first = key.nulls_first,
                                .collation = key.collation});
        }
        return std::make_shared<TopNExecutor>(
            std::move(executor), combined_schema, std::move(topn_keys),
            select.Limit(), select.Offset());
      }
    }
    executor = std::make_shared<SortExecutor>(std::move(executor),
                                              combined_schema, std::move(keys));
  } else if (select.WithTies()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  }
  if (select.HasLimit() || select.Offset() != 0) {
    executor = std::make_shared<LimitExecutor>(std::move(executor),
                                               select.Limit(), select.Offset());
  }
  return executor;
}

namespace {

// Fingerprint of the grouped FROM+WHERE core, excluding the projection.
// Empty means "do not share" (lifted CTE rows are data, not a plan key).
std::string GroupingCoreFingerprint(const QueryData& core) {
  if (!core.lifted_ctes_.cells.empty() ||
      !core.lifted_ctes_.recursive.empty() || !core.derived_plans_.empty() ||
      !core.order_expressions_.empty()) {
    return {};
  }
  std::ostringstream out;
  out << "pos=" << core.require_row_position_ << '\n';
  for (const std::string& relation : core.from_) {
    out << relation << '\n';
  }
  std::vector<std::pair<std::string, std::string>> aliases(
      core.aliases_.begin(), core.aliases_.end());
  std::sort(aliases.begin(), aliases.end());
  for (const auto& [alias, table] : aliases) {
    out << alias << '=' << table << '\n';
  }
  out << (core.where_ ? core.where_->ToString() : "") << '\n';
  if (core.qualify_) {
    out << core.qualify_->ToString() << '\n';
  }
  for (const QueryData::OuterJoinEdge& edge : core.outer_joins_) {
    out << edge.right_index << ',' << static_cast<int>(edge.join_kind) << ',';
    if (edge.on_condition) {
      out << edge.on_condition->ToString();
    }
    out << '\n';
  }
  return out.str();
}

bool SchemaHasColumn(const Schema& schema, const ColumnName& name) {
  if (name.name.empty() || name.name == "*") {
    return true;
  }
  int bare_matches = 0;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    if (!name.schema.empty()) {
      if (IdentifierEquals(candidate.schema, name.schema) &&
          IdentifierEquals(candidate.name, name.name)) {
        return true;
      }
    } else if (IdentifierEquals(candidate.name, name.name)) {
      ++bare_matches;
    }
  }
  return name.schema.empty() && bare_matches == 1;
}

// A cached core plan is reusable when every column this branch's grouping
// finish reads is already in the plan output. Constant projections (the
// COUNT(*) placeholder, NULL-padded keys) do not need a matching column.
// Extra columns in the cached plan do not change the row set.
bool GroupingCoreCovers(const Schema& schema,
                        const std::vector<NamedExpression>& select) {
  if (schema.ColumnCount() == 0 || select.empty()) {
    return false;
  }
  return std::ranges::all_of(select, [&](const NamedExpression& item) {
    if (!item.expression ||
        item.expression->Type() == TypeTag::kConstantValue) {
      return true;
    }
    return item.expression->Type() == TypeTag::kColumnValue &&
           SchemaHasColumn(schema,
                           item.expression->AsColumnValue().GetColumnName());
  });
}

bool IsUniqueNotNullKey(const Column& col) {
  const Constraint::ConstraintType ctype = col.GetConstraint().ctype;
  return ctype == Constraint::kPrimaryKey ||
         (ctype == Constraint::kUnique && col.IsNotNull());
}

bool IsSafeTrivialSingleRowAgg(const AggregateExpression& agg,
                               const Schema& table_schema) {
  const AggregationType kind = agg.GetType();
  if (kind != AggregationType::kMin && kind != AggregationType::kMax &&
      kind != AggregationType::kAnyValue) {
    return false;
  }
  if (!agg.Child() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
      agg.HasInnerGroupBy() || !agg.InnerOrderBy().empty() ||
      agg.InnerLimit().has_value() ||
      agg.Having() != AggregateHavingModifier::kNone ||
      agg.SecondaryArg() != nullptr || !agg.TrailingArgs().empty() ||
      relational_detail::ContainsAggregate(agg.Child()) ||
      ContainsQueryExpression(agg.Child()) ||
      ExpressionContainsWindow(agg.Child())) {
    return false;
  }
  if (kind == AggregationType::kAnyValue) {
    return true;
  }
  const Expression& child = agg.Child();
  if (child->Type() == TypeTag::kArrayExp) {
    return false;
  }
  if (child->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = child->AsColumnValue().GetColumnName();
    const int off = table_schema.Offset(ColumnName("", col.name));
    if (off < 0 || std::cmp_greater_equal(off, table_schema.ColumnCount())) {
      return false;
    }
    const ValueType vt =
        table_schema.GetColumn(static_cast<size_t>(off)).Type();
    return vt != ValueType::kArray && vt != ValueType::kStruct &&
           vt != ValueType::kNull;
  }
  if (child->Type() == TypeTag::kFunctionCallExp) {
    const std::string lower =
        AsciiToLower(child->AsFunctionCallExpression().FuncName());
    if (lower == "struct" || lower == "named_struct" ||
        lower == "__struct_json__" || lower == "array") {
      return false;
    }
  }
  try {
    const Type rt = child->ResultType(table_schema);
    switch (rt.GetType()) {
      case TypeTag::kInteger:
      case TypeTag::kBigInt:
      case TypeTag::kDouble:
      case TypeTag::kVarChar:
      case TypeTag::kDate:
      case TypeTag::kBytes:
      case TypeTag::kNumeric:
        return true;
      default:
        return false;
    }
  } catch (...) {
    return false;
  }
}

Expression RewriteTrivialSingleRowAggs(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& qualified_schema, bool* saw_agg,
    bool* ok) {
  if (!*ok || !expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kWindowFunctionExp) {
    *ok = false;
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (!IsSafeTrivialSingleRowAgg(agg, qualified_schema)) {
      *ok = false;
      return expr;
    }
    *saw_agg = true;
    return agg.Child();
  }
  std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  bool changed = false;
  for (Expression& child : children) {
    Expression next =
        RewriteTrivialSingleRowAggs(child, qualified_schema, saw_agg, ok);
    if (!*ok) {
      return expr;
    }
    if (next != child) {
      changed = true;
      child = std::move(next);
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}

// Reduces single-table `GROUP BY <PK/UNIQUE NOT NULL>` whose aggregates are all
// trivial single-row identities (MIN/MAX/ANY_VALUE without FILTER/HAVING/inner
// modifiers) directly into a plain non-grouped projection so Cascades plans a
// scan/projection with zero Aggregate operator.
bool TryEliminatePrimaryKeyGroupBy(SelectStatement* select,
                                   TransactionContext& ctx) {
  if (select == nullptr || select->Sources().size() != 1 ||
      select->GroupBy().empty() || select->IsGroupAll() ||
      select->IsGroupByAll() || select->Having() != nullptr ||
      select->Qualify() != nullptr || select->AsStruct() ||
      select->HasDistinctOn() || select->WithTies() ||
      !select->WithQueries().empty() || !select->UnionAll().empty() ||
      select->GetSetOperationTree() != nullptr || select->ForUpdate() ||
      relational_detail::HasWindowFunctions(*select)) {
    return false;
  }
  const SelectSource& src = select->Sources().front();
  if (src.table.empty() || src.query != nullptr || src.unnest ||
      src.is_lateral || src.sample.has_value() || !src.using_columns.empty() ||
      src.from_nested_join) {
    return false;
  }
  StatusOr<std::shared_ptr<Table>> tbl_or = ctx.GetTable(src.table);
  if (!tbl_or.HasValue() || !tbl_or.Value()) {
    return false;
  }
  const Table& table = *tbl_or.Value();
  const Schema& schema = table.GetSchema();
  const std::string relation = src.alias.empty() ? src.table : src.alias;
  const Schema qualified_schema = schema.WithName(relation);

  std::unordered_set<slot_t> grouped_slots;
  grouped_slots.reserve(select->GroupBy().size());
  for (const Expression& key : select->GroupBy()) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& col = key->AsColumnValue().GetColumnName();
    if (!col.schema.empty() && !IdentifierEquals(col.schema, src.table) &&
        (src.alias.empty() || !IdentifierEquals(col.schema, src.alias))) {
      return false;
    }
    const int off = schema.Offset(ColumnName("", col.name));
    if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
      return false;
    }
    grouped_slots.insert(static_cast<slot_t>(off));
  }

  bool covers_unique_not_null_key = false;
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& idx = table.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.empty()) {
      continue;
    }
    const bool valid_key = std::ranges::all_of(idx.sc_.key_, [&](slot_t k) {
      if (!grouped_slots.contains(k) ||
          std::cmp_greater_equal(k, schema.ColumnCount())) {
        return false;
      }
      const Column& c = schema.GetColumn(k);
      return c.IsNotNull() && c.Type() != ValueType::kDouble;
    });
    if (valid_key) {
      covers_unique_not_null_key = true;
      break;
    }
  }
  if (!covers_unique_not_null_key) {
    return false;
  }

  bool saw_agg = false;
  bool ok = true;
  std::vector<NamedExpression> new_select;
  new_select.reserve(select->SelectList().size());
  for (const NamedExpression& item : select->SelectList()) {
    if (!item.expression || item.star_modifiers != nullptr) {
      return false;
    }
    if (item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      return false;
    }
    NamedExpression updated = item;
    updated.expression = RewriteTrivialSingleRowAggs(
        item.expression, qualified_schema, &saw_agg, &ok);
    if (!ok) {
      return false;
    }
    new_select.push_back(std::move(updated));
  }

  std::vector<SelectStatement::OrderByTerm> new_order;
  new_order.reserve(select->OrderBy().size());
  for (const SelectStatement::OrderByTerm& term : select->OrderBy()) {
    SelectStatement::OrderByTerm updated = term;
    updated.expression = RewriteTrivialSingleRowAggs(
        term.expression, qualified_schema, &saw_agg, &ok);
    if (!ok) {
      return false;
    }
    new_order.push_back(std::move(updated));
  }
  if (!saw_agg) {
    return false;
  }

  select->SetGroupBy({});
  select->SetGroupByOrdinals({});
  select->SetSelectList(std::move(new_select));
  select->SetOrderBy(std::move(new_order));
  return true;
}

bool PlanTreeHasSort(const Plan& plan) {  // NOLINT(misc-no-recursion)
  if (!plan) {
    return false;
  }
  switch (plan->NodeKind()) {
    case PlanKind::kSort:
    case PlanKind::kIncrementalSort:
    case PlanKind::kTopN:
      return true;
    case PlanKind::kProjection:
      return PlanTreeHasSort(
          static_cast<const ProjectionPlan*>(plan.get())->GetSource());
    case PlanKind::kSelection:
      return PlanTreeHasSort(
          static_cast<const SelectionPlan*>(plan.get())->Src());
    case PlanKind::kRelationRename:
      return PlanTreeHasSort(
          static_cast<const RelationRenamePlan*>(plan.get())->GetSource());
    case PlanKind::kLimit:
      return PlanTreeHasSort(static_cast<const LimitPlan*>(plan.get())->Src());
    case PlanKind::kDistinct:
      return PlanTreeHasSort(
          static_cast<const DistinctPlan*>(plan.get())->Child());
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
    case PlanKind::kIndexSkipScan:
    case PlanKind::kFullScan:
    case PlanKind::kValues:
    case PlanKind::kEmpty:
    case PlanKind::kDummyScan:
      return false;
    default:
      return true;
  }
}

bool TryAttachIndexGroupOrderToCore(
    const SelectStatement& select, TransactionContext& ctx,
    const std::function<Expression(const Expression&)>& resolve_group_alias,
    const std::function<Expression(const Expression&)>& resolve_order_alias,
    QueryData* core) {
  if (core == nullptr || core->from_.size() != 1 ||
      !core->lifted_ctes_.cells.empty() ||
      !core->lifted_ctes_.recursive.empty() || !core->derived_plans_.empty() ||
      select.Sources().size() != 1 || select.GroupBy().empty() ||
      select.IsGroupAll() || select.IsGroupByAll() || select.Distinct() ||
      select.WithTies() || select.OrderBy().empty() ||
      select.OrderBy().size() > select.GroupBy().size()) {
    return false;
  }
  const SelectSource& src = select.Sources().front();
  if (src.table.empty() || src.query != nullptr || src.unnest ||
      src.is_lateral || src.sample.has_value() || !src.using_columns.empty() ||
      src.from_nested_join) {
    return false;
  }
  StatusOr<std::shared_ptr<Table>> tbl_or = ctx.GetTable(src.table);
  if (!tbl_or.HasValue() || !tbl_or.Value()) {
    return false;
  }
  const Table& table = *tbl_or.Value();
  if (table.IndexCount() == 0) {
    return false;
  }
  const Schema& tbl_schema = table.GetSchema();
  const std::string& rel = core->from_.front();

  auto resolve_slot = [&](const Expression& expr) -> std::optional<slot_t> {
    if (!expr || expr->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    if (!col.schema.empty() && !IdentifierEquals(col.schema, src.table) &&
        (src.alias.empty() || !IdentifierEquals(col.schema, src.alias))) {
      return std::nullopt;
    }
    const int off = tbl_schema.Offset(ColumnName("", col.name));
    if (off < 0 || std::cmp_greater_equal(off, tbl_schema.ColumnCount())) {
      return std::nullopt;
    }
    return static_cast<slot_t>(off);
  };

  std::vector<slot_t> group_slots;
  std::unordered_set<slot_t> seen_slots;
  std::vector<Expression> group_order_exprs;
  group_slots.reserve(select.GroupBy().size());
  group_order_exprs.reserve(select.GroupBy().size());
  for (const Expression& g : select.GroupBy()) {
    const Expression resolved = resolve_group_alias(g);
    const std::optional<slot_t> slot = resolve_slot(resolved);
    if (!slot.has_value() || !seen_slots.insert(*slot).second) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(*slot);
    if (col.IsInterval()) {
      return false;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kVarChar:
      case ValueType::kBytes:
      case ValueType::kNumeric:
        break;
      default:
        return false;
    }
    group_slots.push_back(*slot);
    group_order_exprs.push_back(
        ColumnValueExp(ColumnName(rel, col.Name().name)));
  }

  bool has_matching_index = false;
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& idx = table.GetIndex(i);
    if (idx.sc_.key_.size() < group_slots.size()) {
      continue;
    }
    bool prefix_ok = true;
    for (size_t k = 0; k < group_slots.size(); ++k) {
      if (idx.sc_.key_[k] != group_slots[k]) {
        prefix_ok = false;
        break;
      }
    }
    if (prefix_ok) {
      has_matching_index = true;
      break;
    }
  }
  if (!has_matching_index) {
    return false;
  }

  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const SelectStatement::OrderByTerm& term = select.OrderBy()[i];
    if (!term.ascending) {
      return false;
    }
    const Expression resolved = resolve_order_alias(term.expression);
    const std::optional<slot_t> slot = resolve_slot(resolved);
    if (!slot.has_value() || *slot != group_slots[i]) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(*slot);
    if (!term.nulls_first.value_or(true) && !col.IsNotNull()) {
      return false;
    }
    const Collation term_coll = CollationOfExpression(term.expression);
    const auto col_coll = static_cast<Collation>(col.GetCollation());
    const bool coll_ok = (col_coll == Collation::kCaseInsensitive)
                             ? (term_coll == Collation::kCaseInsensitive ||
                                term_coll == Collation::kNone)
                             : (term_coll != Collation::kCaseInsensitive);
    if (!coll_ok) {
      return false;
    }
  }

  core->order_expressions_ = std::move(group_order_exprs);
  core->order_ascending_.assign(core->order_expressions_.size(), true);
  core->order_nulls_first_.assign(core->order_expressions_.size(), true);
  return true;
}

Status ValidateGroupedSelectColumns(
    const SelectStatement& select, TransactionContext& ctx,
    const LiftedCtes* lifted,
    const std::unordered_map<std::string, Plan>* derived_plans = nullptr) {
  const bool grouped =
      !select.GroupBy().empty() || select.IsGroupAll() ||
      select.IsGroupByAll() ||
      std::ranges::any_of(
          select.SelectList(),
          [](const NamedExpression& item) {
            return relational_detail::ContainsAggregate(item.expression);
          }) ||
      relational_detail::ContainsAggregate(select.Having()) ||
      relational_detail::ContainsAggregate(select.Qualify()) ||
      std::ranges::any_of(
          select.OrderBy(), [](const SelectStatement::OrderByTerm& term) {
            return relational_detail::ContainsAggregate(term.expression);
          });
  if (!grouped || select.Sources().empty()) {
    return Status::kSuccess;
  }

  std::vector<Column> combined_columns;
  for (const SelectSource& source : select.Sources()) {
    const std::string qualifier =
        source.alias.empty() ? source.table : source.alias;
    const Schema* source_schema = nullptr;
    std::shared_ptr<Table> table_holder;
    if (derived_plans != nullptr && !source.alias.empty()) {
      if (const auto der = derived_plans->find(source.alias);
          der != derived_plans->end() && der->second != nullptr) {
        source_schema = &der->second->GetSchema();
      }
    }
    if (source_schema == nullptr &&
        (source.table.empty() || source.query != nullptr || source.unnest ||
         source.is_lateral || source.from_nested_join)) {
      return Status::kSuccess;
    }
    if (lifted != nullptr) {
      if (const auto cell = lifted->cells.find(source.table);
          cell != lifted->cells.end() && cell->second != nullptr) {
        source_schema = &cell->second->schema;
      } else if (const auto rec = lifted->recursive.find(source.table);
                 rec != lifted->recursive.end()) {
        source_schema = &rec->second.output_schema;
      }
    }
    if (source_schema == nullptr) {
      StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
      if (!table.HasValue() || table.Value() == nullptr) {
        return Status::kSuccess;
      }
      table_holder = table.MoveValue();
      source_schema = &table_holder->GetSchema();
    }
    const Schema qualified =
        qualifier.empty()
            ? *source_schema
            : relational_detail::QualifySchema(*source_schema, qualifier);
    for (size_t i = 0; i < qualified.ColumnCount(); ++i) {
      combined_columns.push_back(qualified.GetColumn(i));
    }
  }
  const Schema input_schema("", std::move(combined_columns));

  const auto resolve_select_alias = [&](std::string_view name) -> Expression {
    for (const NamedExpression& proj : select.SelectList()) {
      if (!proj.name.empty() && IdentifierEquals(proj.name, name) &&
          proj.expression) {
        return proj.expression;
      }
    }
    return nullptr;
  };
  const std::function<Expression(const Expression&)> normalize_expr =
      [&](const Expression& node) -> Expression {
    if (!node) {
      return node;
    }
    if (node->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = node->AsColumnValue().GetColumnName();
      if (col.name.empty() || col.name == "*") {
        return node;
      }
      if (std::optional<slot_t> slot =
              relational_detail::LocalColumnOffset(input_schema, col);
          slot.has_value()) {
        return ColumnValueExp(ColumnName("", "$slot_" + std::to_string(*slot)));
      }
      return ColumnValueExp(
          ColumnName(AsciiToLower(col.schema), AsciiToLower(col.name)));
    }
    std::vector<Expression> children = ExpressionChildren(node);
    if (children.empty()) {
      return node;
    }
    bool changed = false;
    for (Expression& child : children) {
      Expression next = normalize_expr(child);
      if (next.get() != child.get()) {
        changed = true;
        child = std::move(next);
      }
    }
    return changed ? WithExpressionChildren(node, std::move(children)) : node;
  };
  const auto canonicalize_expr = [&](const Expression& expr) -> std::string {
    if (!expr) {
      return {};
    }
    Expression normalized = normalize_expr(expr);
    return normalized ? normalized->ToString() : expr->ToString();
  };
  const std::function<Expression(const Expression&,
                                 std::unordered_set<std::string>&, bool)>
      substitute_aliases = [&](const Expression& expr,
                               std::unordered_set<std::string>& visited,
                               bool prefer_schema) -> Expression {
    if (!expr || expr->Type() == TypeTag::kAggregateExp ||
        expr->Type() == TypeTag::kQueryExp) {
      return expr;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        if (prefer_schema &&
            relational_detail::LocalColumnOffset(input_schema, col)
                .has_value()) {
          return expr;
        }
        const std::string lower = AsciiToLower(col.name);
        if (!visited.contains(lower)) {
          if (Expression alias_expr = resolve_select_alias(col.name)) {
            visited.insert(lower);
            Expression replaced =
                substitute_aliases(alias_expr, visited, prefer_schema);
            visited.erase(lower);
            return replaced;
          }
        }
      }
      return expr;
    }
    std::vector<Expression> children = ExpressionChildren(expr);
    if (children.empty()) {
      return expr;
    }
    bool changed = false;
    for (Expression& child : children) {
      Expression next = substitute_aliases(child, visited, prefer_schema);
      if (next.get() != child.get()) {
        changed = true;
        child = std::move(next);
      }
    }
    return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
  };

  std::unordered_set<slot_t> grouped_slots;
  std::unordered_set<std::string> grouped_expr_strings;
  std::unordered_set<std::string> pk_grouped_relations;

  const std::function<void(const Expression&)> register_group_expr =
      [&](const Expression& g) {
        if (!g) {
          return;
        }
        grouped_expr_strings.insert(g->ToString());
        grouped_expr_strings.insert(canonicalize_expr(g));
        if (g->Type() == TypeTag::kFunctionCallExp) {
          const FunctionCallExpression& call = g->AsFunctionCallExpression();
          if (IdentifierEquals(call.FuncName(), "collate") &&
              call.Args().size() == 2 && call.Args()[0]) {
            register_group_expr(call.Args()[0]);
          }
        }
        if (g->Type() == TypeTag::kColumnValue) {
          const ColumnName& gcol = g->AsColumnValue().GetColumnName();
          if (std::optional<slot_t> slot =
                  relational_detail::LocalColumnOffset(input_schema, gcol);
              slot.has_value()) {
            grouped_slots.insert(*slot);
            const Column& col_meta = input_schema.GetColumn(*slot);
            if (IsUniqueNotNullKey(col_meta)) {
              pk_grouped_relations.insert(AsciiToLower(col_meta.Name().schema));
            }
          } else if (gcol.schema.empty()) {
            const bool is_using_col = std::ranges::any_of(
                select.Sources(), [&](const SelectSource& src) {
                  return std::ranges::any_of(
                      src.using_columns, [&](const std::string& uc) {
                        return IdentifierEquals(uc, gcol.name);
                      });
                });
            if (is_using_col) {
              for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
                if (IdentifierEquals(input_schema.GetColumn(i).Name().name,
                                     gcol.name)) {
                  grouped_slots.insert(i);
                }
              }
            }
            for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
              if (IdentifierEquals(input_schema.GetColumn(i).Name().schema,
                                   gcol.name)) {
                pk_grouped_relations.insert(AsciiToLower(gcol.name));
                break;
              }
            }
          }
        }
      };

  const auto unwrap_star = [](const Expression& expr) -> Expression {
    if (expr && expr->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = expr->AsFunctionCallExpression();
      if ((call.FuncName() == "__value_table_value" ||
           call.FuncName() == "__proto_new") &&
          call.Args().size() == 1 && call.Args()[0] &&
          call.Args()[0]->Type() == TypeTag::kColumnValue &&
          call.Args()[0]->AsColumnValue().GetColumnName().name == "*") {
        return call.Args()[0];
      }
    }
    return expr;
  };
  if (!select.IsGroupAll()) {
    for (const Expression& g : select.GroupBy()) {
      if (!g) {
        continue;
      }
      register_group_expr(g);
      Expression unwrapped = g;
      while (unwrapped && unwrapped->Type() == TypeTag::kFunctionCallExp) {
        const FunctionCallExpression& call =
            unwrapped->AsFunctionCallExpression();
        if (IdentifierEquals(call.FuncName(), "collate") &&
            call.Args().size() == 2 && call.Args()[0]) {
          unwrapped = call.Args()[0];
        } else {
          break;
        }
      }
      if (unwrapped && unwrapped->Type() == TypeTag::kColumnValue) {
        const ColumnName& gcol = unwrapped->AsColumnValue().GetColumnName();
        if (gcol.schema.empty()) {
          if (Expression alias_expr = resolve_select_alias(gcol.name)) {
            register_group_expr(alias_expr);
          }
        }
      }
    }
    if (select.IsGroupByAll()) {
      for (const NamedExpression& proj : select.SelectList()) {
        if (!proj.expression ||
            relational_detail::ContainsAggregate(proj.expression) ||
            proj.expression->Type() == TypeTag::kWindowFunctionExp) {
          continue;
        }
        const Expression star_expr = unwrap_star(proj.expression);
        if (star_expr->Type() == TypeTag::kColumnValue &&
            star_expr->AsColumnValue().GetColumnName().name == "*") {
          const std::string& qual =
              star_expr->AsColumnValue().GetColumnName().schema;
          for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
            if (qual.empty() ||
                IdentifierEquals(input_schema.GetColumn(i).Name().schema,
                                 qual)) {
              grouped_slots.insert(i);
            }
          }
        } else {
          register_group_expr(proj.expression);
        }
      }
    }
  }

  const std::function<Status(const Expression&, std::string_view,
                             const StarModifiers*)>
      validate_expr = [&](const Expression& expr, std::string_view clause_name,
                          const StarModifiers* star_mods) -> Status {
    if (!expr || expr->Type() == TypeTag::kAggregateExp) {
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kWindowFunctionExp) {
      const auto& window = expr->AsWindowFunctionCallExpression();
      for (const Expression& arg : window.args) {
        if (arg && arg->Type() == TypeTag::kColumnValue &&
            arg->AsColumnValue().GetColumnName().name == "*") {
          continue;
        }
        RETURN_IF_FAIL(validate_expr(arg, clause_name, nullptr));
      }
      RETURN_IF_FAIL(validate_expr(window.where_filter, clause_name, nullptr));
      for (const auto& term : window.inner_order_by) {
        RETURN_IF_FAIL(validate_expr(term.expression, clause_name, nullptr));
      }
      for (const Expression& p : window.partition_by) {
        RETURN_IF_FAIL(validate_expr(p, clause_name, nullptr));
      }
      for (const auto& term : window.order_by) {
        RETURN_IF_FAIL(validate_expr(term.expression, clause_name, nullptr));
      }
      RETURN_IF_FAIL(
          validate_expr(window.frame_start.offset, clause_name, nullptr));
      RETURN_IF_FAIL(
          validate_expr(window.frame_end.offset, clause_name, nullptr));
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kQueryExp) {
      return validate_expr(expr->AsQueryExpression().Test(), clause_name,
                           nullptr);
    }
    if (grouped_expr_strings.contains(expr->ToString()) ||
        grouped_expr_strings.contains(canonicalize_expr(expr))) {
      return Status::kSuccess;
    }
    const Expression check_expr = unwrap_star(expr);
    if (check_expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = check_expr->AsColumnValue().GetColumnName();
      if (col.name.empty()) {
        return Status::kSuccess;
      }
      if (col.name == "*") {
        for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
          const Column& c = input_schema.GetColumn(i);
          if (!col.schema.empty() &&
              !IdentifierEquals(c.Name().schema, col.schema)) {
            continue;
          }
          if (star_mods != nullptr) {
            const bool excluded = std::ranges::any_of(
                star_mods->except_columns, [&](const std::string& ex) {
                  return IdentifierEquals(ex, c.Name().name);
                });
            if (excluded) {
              continue;
            }
          }
          if (!grouped_slots.contains(i) &&
              !pk_grouped_relations.contains(AsciiToLower(c.Name().schema))) {
            return StatusError(
                StatusCode::kInvalidArgument,
                std::string(clause_name) + " expression references column " +
                    c.Name().name + " which is neither grouped nor aggregated");
          }
        }
        return Status::kSuccess;
      }
      const std::optional<slot_t> slot =
          relational_detail::LocalColumnOffset(input_schema, col);
      if (!slot.has_value()) {
        return Status::kSuccess;
      }
      if (grouped_slots.contains(*slot) ||
          pk_grouped_relations.contains(
              AsciiToLower(input_schema.GetColumn(*slot).Name().schema))) {
        return Status::kSuccess;
      }
      const std::string col_display =
          col.schema.empty() ? col.name : (col.schema + "." + col.name);
      return StatusError(StatusCode::kInvalidArgument,
                         std::string(clause_name) +
                             " expression references column " + col_display +
                             " which is neither grouped nor aggregated");
    }
    for (const Expression& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(validate_expr(child, clause_name, nullptr));
    }
    return Status::kSuccess;
  };

  for (const NamedExpression& proj : select.SelectList()) {
    RETURN_IF_FAIL(validate_expr(proj.expression, "SELECT list",
                                 proj.star_modifiers.get()));
  }
  if (select.Having()) {
    std::unordered_set<std::string> visited;
    Expression having_resolved =
        substitute_aliases(select.Having(), visited, /*prefer_schema=*/true);
    RETURN_IF_FAIL(validate_expr(having_resolved, "HAVING", nullptr));
  }
  if (select.Qualify()) {
    std::unordered_set<std::string> visited;
    Expression qualify_resolved =
        substitute_aliases(select.Qualify(), visited, /*prefer_schema=*/false);
    RETURN_IF_FAIL(validate_expr(qualify_resolved, "QUALIFY", nullptr));
  }
  for (const auto& term : select.OrderBy()) {
    std::unordered_set<std::string> visited;
    Expression order_resolved =
        substitute_aliases(term.expression, visited, /*prefer_schema=*/false);
    RETURN_IF_FAIL(validate_expr(order_resolved, "ORDER BY", nullptr));
  }
  return Status::kSuccess;
}

}  // namespace

StatusOr<Executor> SqlEngine::ExecuteGroupedSelect(
    const SelectStatement& select, TransactionContext& ctx,
    const LiftedCtes* lifted,
    const std::unordered_map<std::string, Plan>* derived_plans,
    Plan* derived_plan_out) {
  if (Status group_check =
          ValidateGroupedSelectColumns(select, ctx, lifted, derived_plans);
      !group_check.ok()) {
    last_error_ = group_check.GetMessage();
    return group_check;
  }
  // Core: FROM + WHERE (+ join conditions) optimized by Cascades.  The
  // projection carries every base column the grouping pipeline needs
  // (select list, GROUP BY, HAVING, ORDER BY); Project re-resolves the real
  // select list against this core output.
  QueryData core;
  if (lifted != nullptr) {
    core.lifted_ctes_ = *lifted;
  }
  if (derived_plans != nullptr) {
    core.derived_plans_ = *derived_plans;
  }
  Expression where = select.WhereClause();
  std::unordered_set<std::string> seen_relations;
  seen_relations.reserve(select.Sources().size());
  for (const SelectSource& source : select.Sources()) {
    const std::string relation =
        source.alias.empty() ? source.table : source.alias;
    if (!seen_relations.insert(AsciiToLower(relation)).second) {
      last_error_ = "duplicate FROM relation; use distinct aliases";
      return Status::kInvalidArgument;
    }
    core.from_.push_back(relation);
    if (!source.alias.empty() && source.alias != source.table) {
      core.aliases_.emplace(source.alias, source.table);
    }
    if (source.join_condition) {
      // M6-bridge: outer joins keep their ON predicate on the join itself
      // (folding it into WHERE would move null-supplying-side filtering past
      // the NULL padding and silently drop preserved rows). The routing gate
      // (outer_bridge_slice) admits only memo-representable edges; inner and
      // cross conditions fold into WHERE exactly as before.
      if (source.join_type == JoinType::kLeft ||
          source.join_type == JoinType::kRight ||
          source.join_type == JoinType::kFull) {
        QueryData::OuterJoinEdge edge;
        edge.right_index = core.from_.size() - 1;
        edge.join_kind = source.join_type == JoinType::kLeft    ? 0
                         : source.join_type == JoinType::kRight ? 1
                                                                : 2;
        edge.on_condition = source.join_condition;
        core.outer_joins_.push_back(std::move(edge));
      } else {
        where = where ? BinaryExpressionExp(where, BinaryOperation::kAnd,
                                            source.join_condition)
                      : source.join_condition;
      }
    }
  }
  core.where_ = where ? where : ConstantValueExp(Value(true));

  std::vector<NamedExpression> required;
  const auto add_required_col = [&required](const ColumnName& column) {
    if (column.name == "*" || column.name.empty()) {
      return;
    }
    const bool already = std::ranges::any_of(required, [&](const auto& item) {
      return item.expression->AsColumnValue().GetColumnName() == column;
    });
    if (!already) {
      required.emplace_back("", ColumnValueExp(column));
    }
  };
  const auto require_star_columns = [&](const std::string& qualifier) {
    for (const SelectSource& source : select.Sources()) {
      const std::string relation =
          source.alias.empty() ? source.table : source.alias;
      if (!qualifier.empty() && !IdentifierEquals(relation, qualifier) &&
          !IdentifierEquals(source.table, qualifier)) {
        continue;
      }
      const Schema* source_schema = nullptr;
      std::shared_ptr<Table> table_holder;
      if (derived_plans != nullptr && !source.alias.empty()) {
        if (const auto der = derived_plans->find(source.alias);
            der != derived_plans->end() && der->second != nullptr) {
          source_schema = &der->second->GetSchema();
        }
      }
      if (source_schema == nullptr && lifted != nullptr) {
        if (const auto cell = lifted->cells.find(source.table);
            cell != lifted->cells.end() && cell->second != nullptr) {
          source_schema = &cell->second->schema;
        } else if (const auto rec = lifted->recursive.find(source.table);
                   rec != lifted->recursive.end()) {
          source_schema = &rec->second.output_schema;
        }
      }
      if (source_schema == nullptr && !source.table.empty()) {
        StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
        if (table.HasValue() && table.Value() != nullptr) {
          table_holder = table.MoveValue();
          source_schema = &table_holder->GetSchema();
        }
      }
      if (source_schema != nullptr) {
        for (size_t i = 0; i < source_schema->ColumnCount(); ++i) {
          add_required_col(
              ColumnName(relation, source_schema->GetColumn(i).Name().name));
        }
      }
    }
  };
  const auto require = [&](const Expression& expression) {
    if (!expression) {
      return;
    }
    if (expression->Type() == TypeTag::kColumnValue &&
        expression->AsColumnValue().GetColumnName().name == "*") {
      require_star_columns(expression->AsColumnValue().GetColumnName().schema);
      return;
    }
    if (expression->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = expression->AsFunctionCallExpression();
      if ((call.FuncName() == "__value_table_value" ||
           call.FuncName() == "__proto_new") &&
          call.Args().size() == 1 && call.Args()[0] &&
          call.Args()[0]->Type() == TypeTag::kColumnValue &&
          call.Args()[0]->AsColumnValue().GetColumnName().name == "*") {
        require_star_columns(
            call.Args()[0]->AsColumnValue().GetColumnName().schema);
        return;
      }
    }
    for (const ColumnName& column : expression->TouchedColumns()) {
      add_required_col(column);
    }
  };
  for (const NamedExpression& item : select.SelectList()) {
    require(item.expression);
  }
  // GROUP BY / HAVING / ORDER BY may reference SELECT-list aliases at any
  // expression depth; the core query knows nothing of output aliases, so
  // collect the aliased expressions' base columns instead of the alias
  // names themselves. GROUP BY and HAVING resolve FROM-clause base columns
  // before SELECT aliases (schema-first), while ORDER BY and QUALIFY resolve
  // SELECT aliases first.
  const auto has_base_column = [&](std::string_view col_name) -> bool {
    for (const SelectSource& source : select.Sources()) {
      const Schema* source_schema = nullptr;
      std::shared_ptr<Table> table_holder;
      if (derived_plans != nullptr && !source.alias.empty()) {
        if (const auto der = derived_plans->find(source.alias);
            der != derived_plans->end() && der->second != nullptr) {
          source_schema = &der->second->GetSchema();
        }
      }
      if (source_schema == nullptr && lifted != nullptr) {
        if (const auto cell = lifted->cells.find(source.table);
            cell != lifted->cells.end() && cell->second != nullptr) {
          source_schema = &cell->second->schema;
        } else if (const auto rec = lifted->recursive.find(source.table);
                   rec != lifted->recursive.end()) {
          source_schema = &rec->second.output_schema;
        }
      }
      if (source_schema == nullptr && !source.table.empty()) {
        StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
        if (table.HasValue() && table.Value() != nullptr) {
          table_holder = table.MoveValue();
          source_schema = &table_holder->GetSchema();
        }
      }
      if (source_schema != nullptr &&
          source_schema->Offset(ColumnName("", std::string(col_name))) >= 0) {
        return true;
      }
    }
    return false;
  };
  const std::function<Expression(const Expression&, bool)>
      substitute_aliases_impl =
          [&](const Expression& expression, bool prefer_schema) -> Expression {
    if (!expression) {
      return expression;
    }
    if (expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = expression->AsColumnValue().GetColumnName();
      if (!name.schema.empty()) {
        return expression;
      }
      if (prefer_schema && has_base_column(name.name)) {
        return expression;
      }
      for (const NamedExpression& item : select.SelectList()) {
        if (!item.name.empty() && IdentifierEquals(item.name, name.name)) {
          return item.expression;
        }
      }
      return expression;
    }
    std::vector<Expression> rewritten;
    for (const Expression& child : ExpressionChildren(expression)) {
      rewritten.push_back(substitute_aliases_impl(child, prefer_schema));
    }
    return WithExpressionChildren(expression, std::move(rewritten));
  };
  const auto substitute_aliases = [&](const Expression& expression) {
    return substitute_aliases_impl(expression, /*prefer_schema=*/false);
  };
  const auto substitute_aliases_schema_first =
      [&](const Expression& expression) {
        return substitute_aliases_impl(expression, /*prefer_schema=*/true);
      };
  for (const Expression& expression : select.GroupBy()) {
    require(substitute_aliases_schema_first(expression));
  }
  require(substitute_aliases_schema_first(select.Having()));
  require(substitute_aliases(select.Qualify()));
  for (const auto& term : select.OrderBy()) {
    require(substitute_aliases(term.expression));
  }
  if (required.empty()) {
    // Aggregates over no columns (COUNT(*)): a constant source column keeps
    // the core projection valid while carrying every input row.
    required.emplace_back("", ConstantValueExp(Value(true)));
  }
  core.select_ = std::move(required);

  Status rewrite_status = core.Rewrite(ctx);
  if (rewrite_status == Status::kAmbiguousQuery) {
    last_error_ = core.ambiguous_column_.empty()
                      ? "ambiguous column reference"
                      : "ambiguous column " + core.ambiguous_column_;
    return rewrite_status;
  }
  RETURN_IF_FAIL(rewrite_status);
  {
    // Whole-row table references (e.g. `SELECT r, rs FROM rs GROUP BY ...`)
    // rewrite inside `core.Rewrite(ctx)` to `__struct_json__(...)` function
    // calls. Flatten any composite expression in `core.select_` into its
    // constituent `ColumnValue`s so the core plan projects every underlying
    // table column with its qualified schema name for `GroupedFinishExecutor`.
    std::vector<NamedExpression> flat_core_select;
    flat_core_select.reserve(core.select_.size());
    auto push_unique_col = [&](const ColumnName& col) {
      if (col.name == "*" || col.name.empty()) {
        return;
      }
      const bool already =
          std::ranges::any_of(flat_core_select, [&](const NamedExpression& e) {
            return e.expression &&
                   e.expression->Type() == TypeTag::kColumnValue &&
                   e.expression->AsColumnValue().GetColumnName() == col;
          });
      if (!already) {
        flat_core_select.emplace_back("", ColumnValueExp(col));
      }
    };
    // Preserve whole-row `__struct_json__` column order (table definition
    // order) before collecting bare/other expressions: otherwise a query like
    // `SELECT c, rs, SUM(n) FROM rs GROUP BY ROLLUP (c, rs)` puts `c` ahead of
    // `r`, causing Cascades's projection schema to reorder `rs`'s JSON fields.
    const std::function<void(const Expression&)> collect_in_order =
        [&](const Expression& expr) {
          if (!expr) {
            return;
          }
          if (expr->Type() == TypeTag::kColumnValue) {
            push_unique_col(expr->AsColumnValue().GetColumnName());
            return;
          }
          for (const Expression& child : ExpressionChildren(expr)) {
            collect_in_order(child);
          }
        };
    for (const NamedExpression& item : core.select_) {
      if (item.expression &&
          item.expression->Type() == TypeTag::kFunctionCallExp &&
          item.expression->AsFunctionCallExpression().FuncName() ==
              "__struct_json__") {
        collect_in_order(item.expression);
      }
    }
    for (const NamedExpression& item : core.select_) {
      if (!item.expression) {
        continue;
      }
      if (item.expression->Type() == TypeTag::kColumnValue) {
        push_unique_col(item.expression->AsColumnValue().GetColumnName());
      } else if (item.expression->Type() == TypeTag::kConstantValue) {
        flat_core_select.push_back(item);
      } else {
        collect_in_order(item.expression);
      }
    }
    if (flat_core_select.empty()) {
      flat_core_select.emplace_back("", ConstantValueExp(Value(true)));
    }
    core.select_ = std::move(flat_core_select);
  }
  auto statement = std::make_shared<SelectStatement>(select);
  std::vector<Column> output_columns;
  output_columns.reserve(result_column_names_.size());
  for (const std::string& name : result_column_names_) {
    output_columns.emplace_back(name, ValueType::kNull);
  }
  // GROUPING SETS / ROLLUP / CUBE expands to UNION ALL of the same
  // FROM+WHERE with a narrower projection on later branches. Plan that core
  // once and reuse it when the cached schema still has every column this
  // branch aggregates.
  const std::string core_fingerprint = GroupingCoreFingerprint(core);
  Plan shared_core;
  if (!core_fingerprint.empty()) {
    for (const SharedGroupingCore& cached : shared_grouping_cores_) {
      if (cached.fingerprint == core_fingerprint &&
          GroupingCoreCovers(cached.plan->GetSchema(), core.select_)) {
        shared_core = cached.plan;
        break;
      }
    }
  }
  // The hand-rolled relational route (scan projections, runtime filters,
  // typed folds, grouped-join fusion) is the default for grouped statements.
  // History: the Cascades-first order originally won because the relational
  // heuristic lacked OR-branch equijoin inference (TPC-DS q13 degraded to
  // nested loops); SynthesizeDisjunctEqualityPredicates
  // (planning_heuristics.cpp) resolved that 2026-10-06, and the 2026-10-07
  // route-agnostic audit ran the full ctest suite under the relational route
  // (3797/3799; the one route-attributable failure, a fused grouped join
  // LEFT-join row loss with residual-rejected pairs, was root-fixed in
  // TryFusedGroupedJoin).  TINYLAMB_GROUPED_ROUTE=cascades restores the
  // old Cascades-first order.
  const char* route = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const bool explicit_cascades_route =
      force_cascades_grouped_route_ ||
      (route != nullptr && std::string_view(route) == "cascades");
  const bool grouped_route_relational = [&] {
    if (force_cascades_grouped_route_) {
      return false;
    }
    if (route == nullptr || route[0] == '\0' ||
        std::string_view(route) == "cascades") {
      return false;
    }
    if (std::string_view(route) == "relational") {
      return true;
    }
    LOG(LogLevel::kWarn) << "unknown TINYLAMB_GROUPED_ROUTE=" << route
                         << ", using cascades default";
    return false;
  }();
  const bool force_ooc_pipeline =
      PipelineEngineEnabled() && !force_relational_fallback_ &&
      !GroupedPipelineDisabled() &&
      OocGroupedPipelinePressureActive(explicit_cascades_route);
  const bool single_table_non_tlcs_default =
      PipelineEngineEnabled() && !force_relational_fallback_ &&
      !GroupedPipelineDisabled() && !grouped_route_relational &&
      SingleTableSupportsDefaultGroupedPipeline(select, ctx,
                                                /*check_order_by=*/false);
  const bool grouped_pipeline_enabled =
      force_ooc_pipeline || single_table_non_tlcs_default;
  // Bare non-grouped columns outside aggregates evaluate against the group
  // representative row, whose identity is not stable across access-path
  // choices (e.g. IndexScan vs FullScan). Route such queries through the
  // relational grouping pipeline even under TINYLAMB_GROUPED_ROUTE=cascades.
  const bool depends_on_representative_row = [&]() {
    if (grouped_route_relational && !grouped_pipeline_enabled) {
      return false;
    }
    const auto resolve_col = [&](const ColumnName& col) -> ColumnName {
      if (!col.schema.empty()) {
        return {AsciiToLower(col.schema), AsciiToLower(col.name)};
      }
      for (const NamedExpression& item : core.select_) {
        if (!item.expression ||
            item.expression->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const ColumnName& cand =
            item.expression->AsColumnValue().GetColumnName();
        if (IdentifierEquals(cand.name, col.name)) {
          return {AsciiToLower(cand.schema), AsciiToLower(cand.name)};
        }
      }
      return {"", AsciiToLower(col.name)};
    };
    std::unordered_set<ColumnName> grouped_columns;
    grouped_columns.reserve(select.GroupBy().size());
    std::unordered_set<std::string> grouped_expr_strings;
    grouped_expr_strings.reserve(select.GroupBy().size());
    if (!select.IsGroupAll()) {
      for (const Expression& g : select.GroupBy()) {
        const Expression resolved_g = substitute_aliases_schema_first(g);
        if (!resolved_g) {
          continue;
        }
        grouped_expr_strings.insert(resolved_g->ToString());
        if (resolved_g->Type() == TypeTag::kColumnValue) {
          grouped_columns.insert(
              resolve_col(resolved_g->AsColumnValue().GetColumnName()));
        }
      }
    }
    const std::function<bool(const Expression&)> has_ungrouped_column =
        [&](const Expression& expr) -> bool {
      if (!expr || expr->Type() == TypeTag::kAggregateExp ||
          expr->Type() == TypeTag::kQueryExp) {
        return false;
      }
      if (grouped_expr_strings.contains(expr->ToString())) {
        return false;
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const ColumnName& col = expr->AsColumnValue().GetColumnName();
        if (col.name == "*" || col.name.empty()) {
          return false;
        }
        return !grouped_columns.contains(resolve_col(col));
      }
      return std::ranges::any_of(ExpressionChildren(expr),
                                 has_ungrouped_column);
    };
    for (const NamedExpression& item : select.SelectList()) {
      if (has_ungrouped_column(item.expression)) {
        return true;
      }
    }
    if (has_ungrouped_column(
            substitute_aliases_schema_first(select.Having()))) {
      return true;
    }
    return std::ranges::any_of(select.OrderBy(), [&](const auto& term) {
      return has_ungrouped_column(substitute_aliases(term.expression));
    });
  }();
  auto emit_relational =
      [&](std::string fallback_reason = {}) -> StatusOr<Executor> {
    StatusOr<Plan> optimized = Optimizer::OptimizeRelational(
        statement, Schema("", output_columns), ctx);
    if (!optimized.HasValue()) {
      return optimized.GetStatus();
    }
    Plan relational_plan = std::move(optimized.Value());
    if (relational_plan == nullptr) {
      last_error_ = "relational optimizer produced no plan";
      return StatusError(StatusCode::kUnknown, last_error_);
    }
    // Sequenced: emit while the plan is alive, then hand both to the
    // explain wrapper so the plan tree outlives the executor.
    ASSIGN_OR_RETURN(Executor, rel_exec,
                     LowerOptimizedPlanToExecutor(
                         relational_plan, ctx, capture_pipeline_explain_,
                         MakeSubqueryExecutor(), fallback_reason));
    return WithPlanExplain(std::move(rel_exec), std::move(relational_plan),
                           &result_column_types_, &result_columns_);
  };
  std::optional<size_t> finite_limit;
  if (select.HasLimit() && !select.WithTies() &&
      select.Offset() <= std::numeric_limits<size_t>::max() - select.Limit()) {
    finite_limit = select.Offset() + select.Limit();
  }
  if (grouped_pipeline_enabled && !depends_on_representative_row &&
      derived_plan_out == nullptr && !shared_core) {
    (void)TryAttachIndexGroupOrderToCore(select, ctx,
                                         substitute_aliases_schema_first,
                                         substitute_aliases, &core);
  }
  OptimizerOptions core_opt_options = OptimizerOptions::Default();
  core_opt_options.allow_snapshot_proof_scans = allow_snapshot_proof_scans_;
  std::optional<StatusOr<Plan>> cached_core_plan;
  const auto optimize_core_once = [&]() -> const StatusOr<Plan>& {
    if (!cached_core_plan.has_value()) {
      StatusOr<Plan> res =
          shared_core ? StatusOr<Plan>(shared_core)
                      : Optimizer::Optimize(core, ctx, core_opt_options);
      if (!shared_core && !core.order_expressions_.empty() &&
          (!res.HasValue() || PlanTreeHasSort(res.Value()))) {
        QueryData unordered_core = core;
        unordered_core.order_expressions_.clear();
        unordered_core.order_ascending_.clear();
        unordered_core.order_nulls_first_.clear();
        res = Optimizer::Optimize(unordered_core, ctx, core_opt_options);
      }
      if (!res.HasValue()) {
        WarnOnUnexpectedOptimizerFailure(res.GetStatus(),
                                         "Optimizer::Optimize");
      } else if (!shared_core && !core_fingerprint.empty() &&
                 core.order_expressions_.empty() &&
                 shared_grouping_cores_.size() < 8 &&
                 GroupingCoreCovers(res.Value()->GetSchema(), core.select_)) {
        shared_grouping_cores_.push_back(SharedGroupingCore{
            .fingerprint = core_fingerprint, .plan = res.Value()});
      }
      cached_core_plan.emplace(std::move(res));
    }
    return *cached_core_plan;
  };
  auto try_build_grouped_pipeline =
      [&](const std::shared_ptr<const SelectStatement>& stmt,
          const Plan& plan_core,
          const Plan& target_plan) -> StatusOr<Executor> {
    auto pipe_slot = std::make_shared<std::weak_ptr<PipelineExecutor>>();
    std::function<std::string()> explain_producer;
    if (capture_pipeline_explain_) {
      explain_producer = [pipe_slot, stmt, plan_core, &ctx]() {
        std::ostringstream oss;
        oss << "GroupedPipeline (OOC)\n";
        if (std::shared_ptr<PipelineExecutor> pipe = pipe_slot->lock()) {
          std::ostringstream pipe_dump;
          pipe->Dump(pipe_dump, 2);
          std::string dump_text = pipe_dump.str();
          // Strip Dump()'s trailing runtime summary line so EXPLAIN stays
          // purely structural and EXPLAIN ANALYZE does not emit a second
          // "Pipeline: " metrics line ahead of the Runtime: section.
          if (const size_t nl_metrics = dump_text.rfind("\n  Pipeline: ");
              nl_metrics != std::string::npos) {
            dump_text.erase(nl_metrics);
          } else if (dump_text.rfind("  Pipeline: ", 0) == 0) {
            dump_text.clear();
          }
          if (!dump_text.empty()) {
            oss << dump_text;
            if (dump_text.back() != '\n') {
              oss << '\n';
            }
          }
        }
        oss << "  Relational Physical Plan (heuristic estimate; not "
               "selected)\n";
        relational_detail::WriteEstimatedPhysicalPlan(ctx, *stmt, oss, 2);
        oss << "\n  Selected Cascades Core (FROM + WHERE)\n";
        plan_core->Dump(oss, 2);
        return oss.str();
      };
    }
    ASSIGN_OR_RETURN(std::optional<PipelineGraph>, grouped_graph,
                     TryLowerGroupedStatementToPipeline(
                         *stmt, plan_core, ctx, std::move(explain_producer),
                         substitute_aliases, capture_pipeline_explain_));
    if (!grouped_graph.has_value()) {
      return Executor{};
    }
    grouped_graph->subquery_executor = MakeSubqueryExecutor();
    Plan explain_plan = target_plan;
    if (explain_plan == nullptr) {
      explain_plan = std::make_shared<GroupByPlan>(
          plan_core, stmt, Schema("", output_columns),
          !select.GroupBy().empty(), finite_limit);
      explain_plan->SetExplainInfo(plan_core->ExplainInfo());
    }
    auto exec =
        std::make_shared<PipelineExecutor>(&ctx, std::move(*grouped_graph));
    *pipe_slot = exec;
    return WithPlanExplain(std::move(exec), std::move(explain_plan),
                           &result_column_types_, &result_columns_);
  };
  if (derived_plan_out != nullptr) {
    const StatusOr<Plan>& core_plan_or = optimize_core_once();
    if (!core_plan_or.HasValue()) {
      return Status::kNotImplemented;
    }
    Plan core_plan = core_plan_or.Value();
    if (core.from_.size() == 1 && !select.GroupBy().empty() &&
        !select.Having() && !select.Qualify() && select.OrderBy().empty() &&
        !select.HasLimit() && !select.Distinct()) {
      auto grouped = Optimizer::OptimizeGrouping(
          core, core_plan, select.GroupBy(), select.SelectList(), ctx,
          core_opt_options);
      if (grouped.HasValue() && grouped.Value() != nullptr) {
        *derived_plan_out = std::move(grouped.Value());
        return Executor{};
      }
    }
    return Status::kNotImplemented;
  }
  bool tried_grouped_pipeline = false;
  if (grouped_pipeline_enabled && !depends_on_representative_row) {
    const StatusOr<Plan>& pipe_core = optimize_core_once();
    if (pipe_core.HasValue()) {
      tried_grouped_pipeline = true;
      ASSIGN_OR_RETURN(
          Executor, grouped_exec,
          try_build_grouped_pipeline(statement, pipe_core.Value(), Plan{}));
      if (grouped_exec != nullptr) {
        return grouped_exec;
      }
    }
  }
  if (grouped_route_relational || depends_on_representative_row) {
    StatusOr<Executor> relational_executor = emit_relational();
    if (relational_executor.HasValue()) {
      return relational_executor.MoveValue();
    }
  }
  const StatusOr<Plan>& core_plan_or = optimize_core_once();
  if (!core_plan_or.HasValue()) {
    StatusOr<Executor> optimized =
        emit_relational(FormatOptimizerFallbackReason(
            "Optimizer::Optimize", core_plan_or.GetStatus()));
    if (!optimized.HasValue()) {
      std::ostringstream error;
      error << "relational optimizer failed: " << optimized.GetStatus();
      last_error_ = error.str();
      return optimized.GetStatus();
    }
    return optimized.MoveValue();
  }
  Plan core_plan = core_plan_or.Value();
  // Simple grouped SQL uses the same costed hash/sort/stream alternatives
  // as the memo API. Rich finish semantics keep the established bridge.
  if (core.from_.size() == 1 && !select.GroupBy().empty() && !select.Having() &&
      !select.Qualify() && select.OrderBy().empty() && !select.HasLimit() &&
      !select.Distinct()) {
    auto grouped =
        Optimizer::OptimizeGrouping(core, core_plan, select.GroupBy(),
                                    select.SelectList(), ctx, core_opt_options);
    if (!grouped.HasValue()) {
      WarnOnUnexpectedOptimizerFailure(grouped.GetStatus(),
                                       "Optimizer::OptimizeGrouping");
    } else {
      Plan plan = std::move(grouped.Value());
      ASSIGN_OR_RETURN(
          Executor, grouped_exec,
          LowerOptimizedPlanToExecutor(plan, ctx, capture_pipeline_explain_,
                                       MakeSubqueryExecutor()));
      return WithPlanExplain(std::move(grouped_exec), std::move(plan),
                             &result_column_types_, &result_columns_);
    }
  }
  Plan finish = std::make_shared<GroupByPlan>(
      core_plan, std::move(statement), Schema("", std::move(output_columns)),
      !select.GroupBy().empty(), finite_limit);
  finish->SetExplainInfo(core_plan->ExplainInfo());
  if (PipelineEngineEnabled()) {
    const auto* gb = dynamic_cast<const GroupByPlan*>(finish.get());
    if (!tried_grouped_pipeline && !GroupedPipelineDisabled() &&
        gb != nullptr && gb->Statement() != nullptr) {
      ASSIGN_OR_RETURN(
          Executor, grouped_exec,
          try_build_grouped_pipeline(gb->Statement(), core_plan, finish));
      if (grouped_exec != nullptr) {
        return grouped_exec;
      }
    }
  }
  ASSIGN_OR_RETURN(
      Executor, finish_exec,
      LowerOptimizedPlanToExecutor(finish, ctx, capture_pipeline_explain_,
                                   MakeSubqueryExecutor()));
  return WithPlanExplain(std::move(finish_exec), std::move(finish),
                         &result_column_types_, &result_columns_);
}

namespace {
// Mirrors the runtime UNNEST relation layout (see UnnestValueToRelation in
// executor/detail/scan_filter.cpp) for a constant-folded array argument so
// the Cascades Unnest node declares the schema the UnnestExecutor actually
// emits: STRUCT elements flatten one level, an explicit alias keeps the
// element column beside the members, WITH OFFSET appends the counter.
// Returns an empty schema when the array is not a foldable constant.
bool StaticallyConstantArray(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    return true;
  }
  if (expression->Type() != TypeTag::kArrayExp) {
    return false;
  }
  return std::ranges::all_of(
      ExpressionChildren(expression), [](const Expression& child) {
        return child && child->Type() == TypeTag::kConstantValue;
      });
}

Schema InferUnnestOutputSchema(const SelectSource& source,
                               TransactionContext& ctx) {
  if (!source.unnest || !StaticallyConstantArray(source.unnest)) {
    return {"", {}};
  }
  StatusOr<Value> evaluated = relational_detail::TryEvaluate(
      source.unnest, relational_detail::Scope{}, nullptr, ctx, {});
  if (!evaluated.HasValue()) {
    return {"", {}};
  }
  Value array_val = evaluated.MoveValue();
  if (!array_val.IsArray()) {
    return {"", {}};
  }
  const std::string rel_name = source.alias.empty() ? "unnest" : source.alias;
  SelectSource shape;
  shape.alias = rel_name;
  shape.offset_alias = source.offset_alias;
  const relational_detail::Relation rel =
      relational_detail::UnnestValueToRelation(shape, array_val);
  std::vector<Column> cols;
  cols.reserve(rel.schema.ColumnCount());
  for (size_t i = 0; i < rel.schema.ColumnCount(); ++i) {
    cols.emplace_back(ColumnName(rel_name, rel.schema.GetColumn(i).Name().name),
                      rel.schema.GetColumn(i).Type());
  }
  return {rel_name, std::move(cols)};
}
}  // namespace

StatusOr<Executor> SqlEngine::ExecuteUnnestSelect(const SelectStatement& select,
                                                  TransactionContext& ctx) {
  std::vector<std::string> table_relations;
  table_relations.reserve(select.Sources().size());
  std::unordered_map<std::string, std::string> table_aliases;
  for (const SelectSource& source : select.Sources()) {
    if (!source.unnest && !source.query && !source.table.empty() &&
        !select.IsRecursiveWith(source.table)) {
      if (select.WithQueries().contains(source.table)) {
        return StatusError(StatusCode::kNotImplemented,
                           "non-recursive CTE " + source.table +
                               " needs the relational route");
      }
      const std::string relation =
          source.alias.empty() ? source.table : source.alias;
      table_relations.push_back(relation);
      if (!source.alias.empty() && source.alias != source.table) {
        table_aliases.emplace(source.alias, source.table);
      }
    }
  }

  cascades::Memo memo;
  cascades::GroupId current_group = cascades::kInvalidGroup;
  std::vector<std::string> current_relations;
  if (!table_relations.empty()) {
    current_relations = table_relations;
    current_group = memo.Build(table_relations);
  }

  size_t unnest_idx = 0;
  size_t apply_idx = 0;
  size_t rec_cte_idx = 0;
  for (const SelectSource& source : select.Sources()) {
    if (source.unnest) {
      if (!select.WithQueries().empty() &&
          relational_detail::ContainsQuery(source.unnest)) {
        return StatusError(StatusCode::kNotImplemented,
                           "UNNEST subquery with outer CTEs needs the "
                           "relational route");
      }
      if (current_group == cascades::kInvalidGroup) {
        current_group = memo.EnsureDerivedGroup({}, "dummy");
        memo.AddExpression(
            current_group,
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kDummyScan,
            });
      }
      const std::string unnest_tag = "unnest_" + std::to_string(unnest_idx++);
      const cascades::GroupId next_group =
          memo.EnsureDerivedGroup(current_relations, unnest_tag);
      cascades::LogicalExpression logical{
          .operation = cascades::LogicalOperator::kUnnest,
          .children = {current_group},
          .predicate = source.unnest,
          .unnest_alias = source.alias.empty() ? "unnest" : source.alias,
          .offset_alias = source.offset_alias,
      };
      Schema unnest_output = InferUnnestOutputSchema(source, ctx);
      if (unnest_output.ColumnCount() > 0) {
        logical.output_schema = std::move(unnest_output);
      }
      memo.AddExpression(next_group, std::move(logical));
      current_group = next_group;
    } else if (source.query) {
      if (!select.WithQueries().empty()) {
        // ApplyExecutor runs derived sources with an empty CTE map, so any
        // outer WITH/WITH RECURSIVE entry would be invisible (or silently
        // shadowed by a same-named base table). Fall back to the
        // dependency-ordered relational route, which threads the CTE map
        // through derived FROM subqueries (including nested ones).
        return StatusError(StatusCode::kNotImplemented,
                           "derived source with outer CTEs needs the "
                           "relational route");
      }
      if (current_group == cascades::kInvalidGroup) {
        current_group = memo.EnsureDerivedGroup({}, "dummy");
        memo.AddExpression(
            current_group,
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kDummyScan,
            });
      }
      const std::string apply_tag = "apply_" + std::to_string(apply_idx++);
      const cascades::GroupId next_group =
          memo.EnsureDerivedGroup(current_relations, apply_tag);
      JoinKind join_kind = JoinKind::kInner;
      switch (source.join_type) {
        case JoinType::kCross:
        case JoinType::kInner:
          join_kind = JoinKind::kInner;
          break;
        case JoinType::kLeft:
          join_kind = JoinKind::kLeftOuter;
          break;
        case JoinType::kRight:
          join_kind = JoinKind::kRightOuter;
          break;
        case JoinType::kFull:
          join_kind = JoinKind::kFullOuter;
          break;
      }
      const std::string alias =
          source.alias.empty() ? "subquery" : source.alias;
      std::vector<Column> inner_cols;
      inner_cols.reserve(source.query->SelectList().size());
      for (const NamedExpression& item : source.query->SelectList()) {
        inner_cols.emplace_back(ColumnName(alias, item.name), ValueType::kNull);
      }
      Schema inner_schema(alias, std::move(inner_cols));
      memo.AddExpression(next_group,
                         cascades::LogicalExpression{
                             .operation = cascades::LogicalOperator::kApply,
                             .children = {current_group},
                             .table = alias,
                             .predicate = source.join_condition,
                             .join_type = static_cast<uint8_t>(join_kind),
                             .relational_statement = source.query,
                             .output_schema = std::move(inner_schema),
                         });
      current_group = next_group;
    } else if (select.IsRecursiveWith(source.table)) {
      const std::string cte_name = source.table;
      const std::string alias = source.alias.empty() ? cte_name : source.alias;
      const auto it = select.WithQueries().find(cte_name);
      if (it == select.WithQueries().end()) {
        return Status::kUnknown;
      }
      // The leaf runs the body through the work-table driver with no sibling
      // CTE in scope and one site to serve, so a body that reads another CTE
      // of the same statement must keep the relational route -- only that one
      // resolves the whole WITH list in dependency order.  The memo lift
      // applies the same gate before minting an opaque leaf, and a rejected
      // statement falls through to the relational route below.
      if (!RecursiveCteLiftable(select, cte_name)) {
        return StatusError(StatusCode::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " needs the dependency-ordered route");
      }
      const std::shared_ptr<SelectStatement>& rec_body = it->second;
      const RecursiveDepthSpec* depth_spec = select.RecursiveDepthOf(cte_name);

      std::vector<Column> cols;
      cols.reserve(rec_body->SelectList().size());
      for (const NamedExpression& item : rec_body->SelectList()) {
        cols.emplace_back(ColumnName(alias, item.name), ValueType::kNull);
      }
      if (depth_spec != nullptr) {
        cols.emplace_back(ColumnName(alias, depth_spec->column),
                          ValueType::kInt64);
      }
      Schema cte_schema(alias, std::move(cols));

      std::optional<RecursiveDepthSpec> opt_depth;
      if (depth_spec != nullptr) {
        opt_depth = *depth_spec;
      }

      if (current_group == cascades::kInvalidGroup) {
        const std::string rec_cte_tag =
            "rec_cte_" + std::to_string(rec_cte_idx++);
        current_group = memo.EnsureDerivedGroup(current_relations, rec_cte_tag);
        memo.AddExpression(
            current_group,
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kRecursiveCte,
                .children = {},
                .table = alias,
                .relational_statement = rec_body,
                .output_schema = cte_schema,
                .cte_name = cte_name,
                .depth_limit = depth_spec != nullptr && depth_spec->upper > 0
                                   ? static_cast<size_t>(depth_spec->upper)
                                   : 0,
                .depth_spec = opt_depth,
            });
      } else {
        // RecursiveCtePlan::EmitExecutor and GetSchema() do not join with a
        // child plan; fall back to the relational route when a recursive CTE
        // is combined with other FROM sources.
        return StatusError(StatusCode::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " joined with other sources needs the "
                               "relational route");
      }
    }
  }
  if (current_group == cascades::kInvalidGroup) {
    current_group = memo.EnsureDerivedGroup({}, "dummy");
    memo.AddExpression(current_group,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kDummyScan,
                       });
  }

  Expression filter_pred = select.WhereClause();
  for (const SelectSource& source : select.Sources()) {
    if (source.join_condition) {
      filter_pred =
          filter_pred ? BinaryExpressionExp(filter_pred, BinaryOperation::kAnd,
                                            source.join_condition)
                      : source.join_condition;
    }
  }
  if (filter_pred) {
    const cascades::GroupId sel_group =
        memo.EnsureDerivedGroup(current_relations, "selection");
    memo.AddExpression(sel_group,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kSelection,
                           .children = {current_group},
                           .predicate = filter_pred,
                       });
    current_group = sel_group;
  }

  const bool has_grouping =
      !select.GroupBy().empty() ||
      std::ranges::any_of(
          select.SelectList(),
          [](const NamedExpression& item) {
            return relational_detail::ContainsAggregate(item.expression);
          }) ||
      relational_detail::ContainsAggregate(select.Having());

  if (has_grouping) {
    cascades::RuleContext rule_context;
    rule_context.transaction = &ctx;
    for (const std::string& relation : table_relations) {
      const auto aliased = table_aliases.find(relation);
      const std::string& physical =
          aliased == table_aliases.end() ? relation : aliased->second;
      const StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
      const StatusOr<std::shared_ptr<TableStatistics>> found_stats =
          ctx.GetStats(physical);
      if (found.HasValue()) {
        rule_context.tables.emplace(relation, found.Value());
      }
      if (found_stats.HasValue()) {
        rule_context.statistics.emplace(relation, found_stats.Value());
      }
    }
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    const std::optional<cascades::BestPlan> best =
        search.Optimize(current_group, cascades::PhysicalProperties{},
                        DefaultImplementationRules(), rule_context);
    if (!best) {
      last_error_ = "cascades unnest core optimization failed";
      return Status::kNotImplemented;
    }
    Plan core_plan = best->plan;
    auto statement = std::make_shared<SelectStatement>(select);
    std::vector<Column> output_columns;
    output_columns.reserve(result_column_names_.size());
    for (const std::string& name : result_column_names_) {
      output_columns.emplace_back(name, ValueType::kNull);
    }
    std::optional<size_t> finite_limit;
    if (select.HasLimit() && !select.WithTies() &&
        select.Offset() <=
            std::numeric_limits<size_t>::max() - select.Limit()) {
      finite_limit = select.Offset() + select.Limit();
    }
    Plan finish = std::make_shared<GroupByPlan>(
        core_plan, std::move(statement), Schema("", std::move(output_columns)),
        !select.GroupBy().empty(), finite_limit);
    finish->SetExplainInfo(core_plan->ExplainInfo());
    PlanBase& finish_ref = *finish;
    return WithPlanExplain(finish_ref.EmitExecutor(ctx), std::move(finish),
                           &result_column_types_, &result_columns_);
  }

  bool has_star = false;
  for (const NamedExpression& item : select.SelectList()) {
    if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      has_star = true;
      break;
    }
  }

  std::vector<NamedExpression> projection_items;
  projection_items.reserve(select.Sources().size());
  if (has_star) {
    for (const SelectSource& source : select.Sources()) {
      if (source.unnest) {
        const std::string unnest_name =
            source.alias.empty() ? "unnest" : source.alias;
        const Schema shape = InferUnnestOutputSchema(source, ctx);
        if (shape.ColumnCount() > 0) {
          for (size_t i = 0; i < shape.ColumnCount(); ++i) {
            const std::string& column_name = shape.GetColumn(i).Name().name;
            projection_items.emplace_back(
                column_name,
                ColumnValueExp(ColumnName(unnest_name, column_name)));
          }
        } else {
          projection_items.emplace_back(
              unnest_name,
              ColumnValueExp(ColumnName(unnest_name, unnest_name)));
          if (!source.offset_alias.empty()) {
            projection_items.emplace_back(
                source.offset_alias,
                ColumnValueExp(ColumnName(unnest_name, source.offset_alias)));
          }
        }
      } else if (select.IsRecursiveWith(source.table)) {
        const std::string relation =
            source.alias.empty() ? source.table : source.alias;
        const auto it = select.WithQueries().find(source.table);
        if (it != select.WithQueries().end()) {
          for (const NamedExpression& q_item : it->second->SelectList()) {
            projection_items.emplace_back(
                q_item.name, ColumnValueExp(ColumnName(relation, q_item.name)));
          }
          const RecursiveDepthSpec* depth_spec =
              select.RecursiveDepthOf(source.table);
          if (depth_spec != nullptr) {
            projection_items.emplace_back(
                depth_spec->column,
                ColumnValueExp(ColumnName(relation, depth_spec->column)));
          }
        }
      } else if (!source.table.empty()) {
        const std::string relation =
            source.alias.empty() ? source.table : source.alias;
        const auto aliased = table_aliases.find(relation);
        const std::string& physical =
            aliased == table_aliases.end() ? relation : aliased->second;
        const StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
        if (found.HasValue()) {
          const Schema& s = found.Value()->GetSchema();
          for (size_t i = 0; i < s.ColumnCount(); ++i) {
            const std::string& col_name = s.GetColumn(i).Name().name;
            projection_items.emplace_back(
                col_name, ColumnValueExp(ColumnName(relation, col_name)));
          }
        }
      } else if (source.query) {
        const std::string relation =
            source.alias.empty() ? "subquery" : source.alias;
        for (const NamedExpression& q_item : source.query->SelectList()) {
          projection_items.emplace_back(
              q_item.name, ColumnValueExp(ColumnName(relation, q_item.name)));
        }
      }
    }
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    result_column_names_.reserve(projection_items.size());
    for (const NamedExpression& item : projection_items) {
      result_column_names_.push_back(item.name);
    }
  } else {
    projection_items = select.SelectList();
  }

  // Field references into an UNNEST alias (`nrv.nested_int64` where `nrv`
  // unnests an array of protos/structs) cannot resolve as plain columns: the
  // unnest output carries one element column named `alias`.  Rewrite them to
  // the null-safe field accessor over that element column, which handles
  // both JSON-encoded structs and proto-text cells.
  // ORDER BY terms are rewritten exactly like the select list (alias field
  // references become safe accessors); the sort keys below must consume the
  // rewritten form or they reference columns the projection never emits.
  std::vector<Expression> rewritten_order_expressions;
  {
    struct UnnestAliasInfo {
      std::string alias;
      std::string offset_alias;
      std::vector<std::string> direct_columns;
      bool has_flattened_struct{false};
    };
    std::vector<UnnestAliasInfo> unnest_aliases;
    for (const SelectSource& source : select.Sources()) {
      if (source.unnest) {
        UnnestAliasInfo info;
        info.alias = source.alias.empty() ? "unnest" : source.alias;
        info.offset_alias = source.offset_alias;
        const Schema shape = InferUnnestOutputSchema(source, ctx);
        bool has_dotted = false;
        bool has_field_col = false;
        for (size_t i = 0; i < shape.ColumnCount(); ++i) {
          const std::string& col = shape.GetColumn(i).Name().name;
          info.direct_columns.push_back(col);
          if (col.find('.') != std::string::npos) {
            has_dotted = true;
          } else if (!IdentifierEquals(col, info.alias) &&
                     (info.offset_alias.empty() ||
                      !IdentifierEquals(col, info.offset_alias))) {
            has_field_col = true;
          }
        }
        info.has_flattened_struct = !has_dotted && has_field_col;
        unnest_aliases.push_back(std::move(info));
      }
    }
    if (!unnest_aliases.empty()) {
      const std::function<Expression(const Expression&)> rewrite =
          [&](const Expression& expression) -> Expression {
        if (!expression) {
          return expression;
        }
        if (expression->Type() == TypeTag::kColumnValue) {
          const ColumnName& column =
              expression->AsColumnValue().GetColumnName();
          const UnnestAliasInfo* matched_alias = nullptr;
          if (!column.schema.empty() && column.schema != "*" &&
              column.name != "*") {
            for (const UnnestAliasInfo& info : unnest_aliases) {
              if (!IdentifierEquals(info.alias, column.schema) ||
                  IdentifierEquals(info.alias, column.name) ||
                  (!info.offset_alias.empty() &&
                   IdentifierEquals(info.offset_alias, column.name))) {
                continue;
              }
              const bool is_direct = std::any_of(
                  info.direct_columns.begin(), info.direct_columns.end(),
                  [&](const std::string& name) {
                    return IdentifierEquals(name, column.name);
                  });
              if (!is_direct) {
                matched_alias = &info;
                break;
              }
            }
          }
          if (matched_alias != nullptr) {
            // For a flattened STRUCT UNNEST whose fields are already known,
            // missing fields must error (matching WHERE and direct struct
            // access) rather than silently evaluating to NULL. Dynamic/proto
            // UNNESTs keep __get_field_safe so unset proto fields stay NULL.
            const char* accessor = matched_alias->has_flattened_struct
                                       ? "get_field"
                                       : "__get_field_safe";
            return FunctionCallExp(
                accessor,
                {ColumnValueExp(ColumnName(column.schema, column.schema)),
                 ConstantValueExp(Value(std::string(column.name)))});
          }
        }
        std::vector<Expression> children = ExpressionChildren(expression);
        bool changed = false;
        for (Expression& child : children) {
          Expression mapped = rewrite(child);
          changed |= child->ToString() != mapped->ToString();
          child = std::move(mapped);
        }
        return changed ? WithExpressionChildren(expression, std::move(children))
                       : expression;
      };
      for (NamedExpression& item : projection_items) {
        item.expression = rewrite(item.expression);
      }
      for (const SelectStatement::OrderByTerm& order : select.OrderBy()) {
        rewritten_order_expressions.push_back(rewrite(order.expression));
      }
    }
  }

  // ORDER BY keys are evaluated by the Sort/TopN node ABOVE the projection,
  // so a key that is not already a select-list output gets a hidden
  // projection column ($order<i>); the trim projection below strips it from
  // the client-visible result.  Without this, sorting by a source column the
  // select list omits (e.g. the WITH OFFSET pseudo-column) cannot resolve.
  const size_t visible_columns = projection_items.size();
  bool needs_hidden_order_columns = false;
  std::vector<NamedExpression> sort_keys;
  std::vector<bool> sort_ascending;
  std::vector<std::optional<bool>> sort_nulls_first;
  if (!select.OrderBy().empty()) {
    sort_keys.reserve(select.OrderBy().size());
    sort_ascending.reserve(select.OrderBy().size());
    sort_nulls_first.reserve(select.OrderBy().size());
    for (size_t term_index = 0; term_index < select.OrderBy().size();
         ++term_index) {
      const auto& term = select.OrderBy()[term_index];
      Expression order_expression =
          rewritten_order_expressions.empty()
              ? term.expression
              : rewritten_order_expressions[term_index];
      // A bare integer in ORDER BY is a SELECT-list ordinal. Resolve it
      // before matching output expressions so duplicate output aliases do
      // not make a positional reference ambiguous or leave a constant key.
      if (!term.ordinal_resolved) {
        if (const std::optional<int64_t> ordinal =
                ConstantIntegerOrdinal(order_expression);
            ordinal.has_value()) {
          if (*ordinal < 1 || std::cmp_greater(*ordinal, visible_columns)) {
            last_error_ = "ORDER BY ordinal out of range";
            return Status::kInvalidArgument;
          }
          order_expression =
              projection_items[static_cast<size_t>(*ordinal - 1)].expression;
        } else if (const std::optional<CollatedOrdinal> collated =
                       AsCollatedOrdinal(order_expression);
                   collated.has_value()) {
          if (collated->ordinal < 1 ||
              std::cmp_greater(collated->ordinal, visible_columns) ||
              !projection_items[static_cast<size_t>(collated->ordinal - 1)]
                   .expression) {
            last_error_ = "ORDER BY ordinal out of range";
            return Status::kInvalidArgument;
          }
          order_expression = ApplyCollationSpec(
              projection_items[static_cast<size_t>(collated->ordinal - 1)]
                  .expression,
              collated->spec);
        }
      }
      sort_ascending.push_back(term.ascending);
      sort_nulls_first.push_back(term.nulls_first);
      if (has_grouping) {
        sort_keys.emplace_back("", order_expression);
        continue;
      }
      NamedExpression* matched = nullptr;
      for (NamedExpression& item : projection_items) {
        if (item.expression &&
            item.expression->ToString() == order_expression->ToString()) {
          matched = &item;
          break;
        }
        if (order_expression->Type() == TypeTag::kColumnValue &&
            !item.name.empty()) {
          const ColumnName& order_name =
              order_expression->AsColumnValue().GetColumnName();
          if (order_name.schema.empty() &&
              IdentifierEquals(item.name, order_name.name)) {
            matched = &item;
            break;
          }
        }
      }
      if (matched != nullptr && !matched->name.empty() &&
          std::ranges::count_if(projection_items, [&](const auto& item) {
            return IdentifierEquals(item.name, matched->name);
          }) > 1) {
        matched->name = "$sort" + std::to_string(static_cast<size_t>(
                                      matched - projection_items.data()));
      }
      // An anonymous select item (`MOD(x, 2)` with no alias) has no output
      // name to bind to, so it takes the hidden-column path even though the
      // projection below already computes it: referencing the expression
      // itself would re-evaluate it against the projection OUTPUT, where the
      // source columns it reads (e.g. the UNNEST value column) no longer
      // exist.
      if (matched == nullptr || matched->name.empty()) {
        const std::string hidden = "$order" + std::to_string(sort_keys.size());
        projection_items.emplace_back(hidden, order_expression);
        sort_keys.emplace_back("", ColumnValueExp(ColumnName(hidden)));
        needs_hidden_order_columns = true;
        continue;
      }
      // The sort consumes the projection OUTPUT, whose columns carry the
      // select-list names; bind a matched key to that output name.
      sort_keys.emplace_back("", ColumnValueExp(ColumnName(matched->name)));
    }
  }

  if (select.Distinct() && needs_hidden_order_columns) {
    // Memo kDistinct deduplicates over the full projection schema, which would
    // include the hidden `$order*` carriers and leave duplicate visible rows.
    return Status::kNotImplemented;
  }

  const cascades::GroupId proj_group =
      memo.EnsureDerivedGroup(current_relations, "projection");
  memo.AddExpression(proj_group,
                     cascades::LogicalExpression{
                         .operation = cascades::LogicalOperator::kProjection,
                         .children = {current_group},
                         .target_list = projection_items,
                     });
  current_group = proj_group;

  if (select.Distinct()) {
    const cascades::GroupId distinct_group =
        memo.EnsureDerivedGroup(current_relations, "distinct");
    memo.AddExpression(distinct_group,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kDistinct,
                           .children = {current_group},
                       });
    current_group = distinct_group;
  }

  if (!select.OrderBy().empty()) {
    if (select.HasLimit() && select.Limit() != 0) {
      const cascades::GroupId topn_group =
          memo.EnsureDerivedGroup(current_relations, "topn");
      memo.AddExpression(topn_group,
                         cascades::LogicalExpression{
                             .operation = cascades::LogicalOperator::kTopN,
                             .children = {current_group},
                             .target_list = std::move(sort_keys),
                             .sort_ascending = std::move(sort_ascending),
                             .sort_nulls_first = std::move(sort_nulls_first),
                             .limit_count = select.Limit(),
                             .limit_offset = select.Offset(),
                             .with_ties = select.WithTies(),
                         });
      current_group = topn_group;
    } else {
      const cascades::GroupId sort_group =
          memo.EnsureDerivedGroup(current_relations, "sort");
      memo.AddExpression(sort_group,
                         cascades::LogicalExpression{
                             .operation = cascades::LogicalOperator::kSort,
                             .children = {current_group},
                             .target_list = std::move(sort_keys),
                             .sort_ascending = std::move(sort_ascending),
                             .sort_nulls_first = std::move(sort_nulls_first),
                         });
      current_group = sort_group;
    }
  }

  if (select.HasLimit() && select.Limit() == 0) {
    // LimitPlan treats limit_count == 0 as the "no limit (OFFSET only)"
    // sentinel; fall back to the relational route so LIMIT 0 returns 0 rows.
    return Status::kNotImplemented;
  }

  if ((select.HasLimit() || select.Offset() != 0) &&
      (!select.HasLimit() || select.OrderBy().empty() || select.Limit() == 0)) {
    const cascades::GroupId limit_group =
        memo.EnsureDerivedGroup(current_relations, "limit");
    memo.AddExpression(limit_group,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kLimit,
                           .children = {current_group},
                           .limit_count = select.Limit(),
                           .limit_offset = select.Offset(),
                       });
    current_group = limit_group;
  }

  cascades::RuleContext rule_context;
  rule_context.transaction = &ctx;
  for (const std::string& relation : table_relations) {
    const auto aliased = table_aliases.find(relation);
    const std::string& physical =
        aliased == table_aliases.end() ? relation : aliased->second;
    const StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
    const StatusOr<std::shared_ptr<TableStatistics>> found_stats =
        ctx.GetStats(physical);
    if (found.HasValue()) {
      rule_context.tables.emplace(relation, found.Value());
    }
    if (found_stats.HasValue()) {
      rule_context.statistics.emplace(relation, found_stats.Value());
    }
  }

  cascades::SearchEngine search(std::move(memo), cascades::RuleSet::Default());
  const std::optional<cascades::BestPlan> best =
      search.Optimize(current_group, cascades::PhysicalProperties{},
                      DefaultImplementationRules(), rule_context);
  if (!best) {
    last_error_ = "cascades unnest optimization failed";
    return Status::kNotImplemented;
  }
  Plan explain_plan = best->plan;
  Executor executor;
  if (PipelineEngineEnabled()) {
    PipelineLoweringOptions opts;
    opts.requested_dop = PipelineRequestedDopForPlan(explain_plan);
    opts.capture_explain = capture_pipeline_explain_;
    opts.subquery_executor = MakeSubqueryExecutor();
    if (needs_hidden_order_columns) {
      const Schema& schema = best->plan->GetSchema();
      std::vector<Column> vis_cols;
      vis_cols.reserve(visible_columns);
      opts.post_projection.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns && i < schema.ColumnCount(); ++i) {
        opts.post_projection.emplace_back(schema.GetColumn(i).Name());
        vis_cols.push_back(schema.GetColumn(i));
      }
      opts.post_projection_schema = Schema("", std::move(vis_cols));
    }
    StatusOr<Executor> pipe_or =
        PipelineLowering::LowerToExecutor(explain_plan, ctx, opts);
    RETURN_IF_FAIL(pipe_or.GetStatus());
    executor = pipe_or.MoveValue();
  } else {
    executor = explain_plan->EmitExecutor(ctx);
    if (needs_hidden_order_columns) {
      const Schema& schema = best->plan->GetSchema();
      std::vector<NamedExpression> visible;
      visible.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns && i < schema.ColumnCount(); ++i) {
        visible.emplace_back(schema.GetColumn(i).Name());
      }
      executor = std::make_shared<Projection>(std::move(visible), schema,
                                              std::move(executor));
    }
  }
  return WithPlanExplain(std::move(executor), std::move(explain_plan),
                         &result_column_types_, &result_columns_);
}

StatusOr<Executor> SqlEngine::PrepareStatement(
    TransactionContext& ctx, std::unique_ptr<Statement> statement) {
  last_statement_type_ = statement->Type();
  // UPDATE ... FROM runs on the MERGE machinery after desugaring; the user
  // statement is an UPDATE, so diagnostics and server tags report UPDATE.
  if (statement->Type() == StatementType::kMerge &&
      dynamic_cast<const MergeStatement&>(*statement).DesugaredFromUpdate()) {
    last_statement_type_ = StatementType::kUpdate;
  }

  switch (statement->Type()) {
    case StatementType::kCreateTable:
      return ExecuteCreateTable(
          ctx, dynamic_cast<const CreateTableStatement&>(*statement));
    case StatementType::kInsert:
      return ExecuteInsert(ctx, dynamic_cast<InsertStatement&>(*statement));
    case StatementType::kSelect: {
      auto* select_ptr = dynamic_cast<SelectStatement*>(statement.get());
      if (select_ptr == nullptr) {
        last_error_ = "statement marked kSelect is not a SelectStatement";
        return Status::kUnknown;
      }
      return ExecuteSelect(
          ctx,
          std::unique_ptr<SelectStatement>(dynamic_cast<SelectStatement*>(
              statement
                  .release())));  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
    }
    case StatementType::kUpdate:
      return ExecuteUpdate(ctx, dynamic_cast<UpdateStatement&>(*statement));
    case StatementType::kMerge:
      return ExecuteMerge(ctx, dynamic_cast<const MergeStatement&>(*statement));
    case StatementType::kDelete:
      return ExecuteDelete(ctx,
                           dynamic_cast<const DeleteStatement&>(*statement));
    case StatementType::kDropTable:
      return ExecuteDropTable(
          ctx, dynamic_cast<const DropTableStatement&>(*statement));
    case StatementType::kCreateMaterializedView:
      return ExecuteCreateMaterializedView(
          ctx,
          dynamic_cast<const CreateMaterializedViewStatement&>(*statement));
    case StatementType::kDropMaterializedView:
      return ExecuteDropMaterializedView(
          ctx, dynamic_cast<const DropMaterializedViewStatement&>(*statement));
    case StatementType::kCreateView:
      return ExecuteCreateView(
          ctx, dynamic_cast<const CreateViewStatement&>(*statement));
    case StatementType::kCreateFunction:
    case StatementType::kCreateConstant:
      // T2552: the visitor parsed the declaration but deferred the
      // thread_local registry write into the statement; executing it now
      // means EXPLAIN and failed prepares never register the object.
      return ExecuteCreateObject(
          ctx, dynamic_cast<const CreateObjectStatement&>(*statement));
    case StatementType::kDropView:
      return ExecuteDropView(
          ctx, dynamic_cast<const DropViewStatement&>(*statement));
    case StatementType::kCreateIndex:
      return ExecuteCreateIndex(
          ctx, dynamic_cast<const CreateIndexStatement&>(*statement));
    case StatementType::kDropIndex:
      return ExecuteDropIndex(
          ctx, dynamic_cast<const DropIndexStatement&>(*statement));
    case StatementType::kAlterTable:
      return ExecuteAlterTable(
          ctx, dynamic_cast<const AlterTableStatement&>(*statement));
    case StatementType::kAnalyze:
      last_error_ = "ANALYZE is handled before statement binding";
      return Status::kNotImplemented;
  }
  return Status::kNotImplemented;
}

Status SqlEngine::BuildSelectPlan(TransactionContext& ctx,
                                  std::unique_ptr<SelectStatement> select,
                                  Plan* plan_out) {
  if (plan_out == nullptr) {
    return Status::kInvalidArgument;
  }
  plan_out->reset();
  return ExecuteSelectImpl(ctx, std::move(select), plan_out).GetStatus();
}

StatusOr<Executor> SqlEngine::ExecuteSelect(
    TransactionContext& ctx,
    std::unique_ptr<SelectStatement> select_statement) {
  return ExecuteSelectImpl(ctx, std::move(select_statement),
                           /*derived_plan_out=*/nullptr);
}

StatusOr<Executor> SqlEngine::ExecuteSelectImpl(
    TransactionContext& ctx, std::unique_ptr<SelectStatement> select_statement,
    Plan* derived_plan_out) {
  if (select_statement->WithTies() && select_statement->OrderBy().empty()) {
    last_error_ = "FETCH/LIMIT WITH TIES requires an ORDER BY clause";
    return StatusError(StatusCode::kInvalidArgument, last_error_);
  }
  if (std::ranges::any_of(select_statement->OrderBy(), [](const auto& order) {
        return !order.expression;
      })) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  {
    const Status cycle =
        relational_detail::ValidateCteDependencies(*select_statement);
    if (cycle != Status::kSuccess) {
      last_error_ = cycle.GetMessage();
      return cycle.GetCode();
    }
  }
  auto select = std::shared_ptr<SelectStatement>(std::move(select_statement));
  auto expr_contains_vector_search = [](const auto& self_stmt,
                                        const Expression& expr) -> bool {
    bool found = false;
    select_rewrite_detail::VisitExpressionQueryNodes(
        expr, [&](const SelectStatement* sub) {
          if (!found && self_stmt(self_stmt, *sub)) {
            found = true;
          }
        });
    return found;
  };
  auto stmt_contains_vector_search = [&expr_contains_vector_search](
                                         const auto& self_stmt,
                                         const SelectStatement& stmt) -> bool {
    auto check_expr = [&](const Expression& e) -> bool {
      return expr_contains_vector_search(self_stmt, e);
    };
    for (const SelectSource& s : stmt.Sources()) {
      if (s.vector_search.has_value() || check_expr(s.join_condition) ||
          check_expr(s.unnest)) {
        return true;
      }
    }
    bool found = false;
    select_rewrite_detail::ForEachDirectChildStatement(
        stmt, /*include_with=*/true, [&](const SelectStatement& child) {
          if (!found && &child != &stmt && self_stmt(self_stmt, child)) {
            found = true;
          }
        });
    if (!found) {
      select_rewrite_detail::VisitStatementClauses(
          stmt, [&](const Expression& clause) {
            if (!found && check_expr(clause)) {
              found = true;
            }
          });
    }
    return found;
  };
  if (select->Sources().size() == 1 &&
      select->Sources().front().vector_search.has_value()) {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    const SelectSource& src = select->Sources().front();
    const bool has_aggregate =
        std::ranges::any_of(
            select->SelectList(),
            [](const NamedExpression& item) {
              return relational_detail::ContainsAggregate(item.expression);
            }) ||
        relational_detail::ContainsAggregate(select->WhereClause()) ||
        relational_detail::ContainsAggregate(select->Having()) ||
        std::ranges::any_of(select->OrderBy(), [](const auto& ord) {
          return relational_detail::ContainsAggregate(ord.expression);
        });
    if (select->Distinct() || select->HasDistinctOn() ||
        !select->GroupBy().empty() || select->IsGroupAll() ||
        select->IsGroupByAll() || select->Having() != nullptr ||
        select->Qualify() != nullptr || !select->UnionAll().empty() ||
        select->GetSetOperationTree() != nullptr || select->ForUpdate() ||
        select->WithTies() || !select->WithQueries().empty() ||
        select->AsStruct() || src.sample.has_value() || has_aggregate ||
        relational_detail::HasWindowFunctions(*select)) {
      last_error_ =
          "VECTOR_SEARCH does not support DISTINCT, DISTINCT ON, GROUP BY, "
          "HAVING, QUALIFY, aggregates, window functions, set operations, "
          "FOR UPDATE, WITH TIES, WITH CTEs, AS STRUCT, or TABLESAMPLE";
      return StatusError(StatusCode::kNotImplemented, last_error_);
    }
    auto check_expr = [&](const Expression& e) -> bool {
      return expr_contains_vector_search(stmt_contains_vector_search, e);
    };
    if (check_expr(select->WhereClause()) ||
        std::ranges::any_of(select->SelectList(),
                            [&](const NamedExpression& item) {
                              return check_expr(item.expression);
                            }) ||
        std::ranges::any_of(select->OrderBy(), [&](const auto& ord) {
          return check_expr(ord.expression);
        })) {
      last_error_ =
          "VECTOR_SEARCH must be the top-level FROM source (nested "
          "VECTOR_SEARCH in subqueries is not supported)";
      return StatusError(StatusCode::kNotImplemented, last_error_);
    }
    const VectorSearchSpec& spec = *src.vector_search;
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, table_ptr,
                     ctx.GetTable(spec.table));
    const Table& table = *table_ptr;
    const Schema& base_schema = table.GetSchema();
    int col_idx = -1;
    for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
      if (AsciiToLower(base_schema.GetColumn(i).Name().name) ==
          AsciiToLower(spec.column)) {
        col_idx = static_cast<int>(i);
        break;
      }
    }
    if (col_idx < 0) {
      last_error_ = "VECTOR_SEARCH: column not found: " + spec.column;
      return StatusError(StatusCode::kNotExists, last_error_);
    }
    const Column& vec_col = base_schema.GetColumn(col_idx);
    if (!vec_col.IsVector()) {
      last_error_ = "VECTOR_SEARCH: column is not VECTOR: " + spec.column;
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    std::string index_name = spec.index_name;
    if (index_name.empty()) {
      const auto* found = table.FindVectorIndexForColumn(col_idx);
      if (found == nullptr) {
        last_error_ = "VECTOR_SEARCH: no vector index found on " + spec.table +
                      "(" + spec.column + ")";
        return StatusError(StatusCode::kNotExists, last_error_);
      }
      index_name = found->sc.name_;
    } else {
      const auto* found = table.FindVectorIndex(index_name);
      if (found == nullptr) {
        last_error_ = "VECTOR_SEARCH: vector index not found: " + index_name;
        return StatusError(StatusCode::kNotExists, last_error_);
      }
      if (found->sc.key_.size() != 1 ||
          found->sc.key_[0] != static_cast<slot_t>(col_idx)) {
        last_error_ = "VECTOR_SEARCH: vector index " + index_name +
                      " does not index column " + spec.column;
        return StatusError(StatusCode::kInvalidArgument, last_error_);
      }
    }

    Value q_val;
    try {
      q_val = spec.query->Evaluate(Row{}, Schema("", {}));
    } catch (const std::exception& e) {
      last_error_ = std::string("VECTOR_SEARCH query error: ") + e.what();
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    if (q_val.IsNull() || !q_val.IsVector()) {
      last_error_ = "VECTOR_SEARCH query must evaluate to a non-NULL VECTOR";
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    uint16_t q_dim = 0;
    RETURN_IF_FAIL(PeekVectorDimension(q_val.value.varchar_value, &q_dim));
    if (q_dim != vec_col.VectorDimension()) {
      last_error_ = "VECTOR_SEARCH query dimension mismatch";
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }

    Value k_val;
    try {
      k_val = spec.top_k->Evaluate(Row{}, Schema("", {}));
    } catch (const std::exception& e) {
      last_error_ = std::string("VECTOR_SEARCH top_k error: ") + e.what();
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    if (k_val.IsNull() || k_val.type != ValueType::kInt64 ||
        k_val.value.int_value < 1) {
      last_error_ = "VECTOR_SEARCH top_k must be a positive integer";
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    Value ef_val;
    try {
      ef_val = spec.ef_search->Evaluate(Row{}, Schema("", {}));
    } catch (const std::exception& e) {
      last_error_ = std::string("VECTOR_SEARCH ef_search error: ") + e.what();
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    if (ef_val.IsNull() || ef_val.type != ValueType::kInt64 ||
        ef_val.value.int_value < 0) {
      last_error_ = "VECTOR_SEARCH ef_search must be a non-negative integer";
      return StatusError(StatusCode::kInvalidArgument, last_error_);
    }
    const auto top_k = static_cast<size_t>(k_val.value.int_value);
    const auto ef_search = static_cast<size_t>(ef_val.value.int_value);

    std::vector<Column> source_cols;
    source_cols.reserve(base_schema.ColumnCount() + 1);
    for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
      source_cols.push_back(base_schema.GetColumn(i));
    }
    source_cols.emplace_back("distance", ValueType::kDouble);
    Schema source_schema(src.alias.empty() ? spec.table : src.alias,
                         std::move(source_cols));

    auto expr_references_distance = [&](const auto& self,
                                        const Expression& e) -> bool {
      if (!e) {
        return false;
      }
      if (e->Type() == TypeTag::kColumnValue) {
        return AsciiToLower(e->AsColumnValue().GetColumnName().name) ==
               "distance";
      }
      return std::ranges::any_of(ExpressionChildren(e), [&](const auto& ch) {
        return self(self, ch);
      });
    };

    Expression pushed_where;
    Expression post_where;
    if (select->WhereClause()) {
      if (expr_references_distance(expr_references_distance,
                                   select->WhereClause())) {
        post_where = select->WhereClause();
      } else {
        pushed_where = select->WhereClause();
      }
    }

    // Eagerly run the vector index search while `ctx.txn_` is alive so the
    // returned Executor owns only materialized rows and never retains a raw
    // `Transaction*` across deferred drains after TransactionContext teardown.
    Status pred_error = Status::kSuccess;
    std::function<bool(const Row&)> pred_fn;
    if (pushed_where) {
      const Schema& tbl_schema = table.GetSchema();
      pred_fn = [&pushed_where, &tbl_schema,
                 &pred_error](const Row& row) -> bool {
        if (!pred_error.ok()) {
          return false;
        }
        try {
          const Value v = pushed_where->Evaluate(row, tbl_schema);
          return !v.IsNull() && v.type == ValueType::kInt64 &&
                 v.value.int_value != 0;
        } catch (const std::exception& e) {
          pred_error = StatusError(StatusCode::kInvalidArgument, e.what());
          return false;
        }
      };
    }
    auto hits_or = [&] {
      ScopedEagerExecutionTimer eager_timer(*this);
      return table.VectorSearch(ctx.txn_, index_name, q_val.value.varchar_value,
                                top_k, ef_search, pred_fn);
    }();
    if (!pred_error.ok() || !hits_or.HasValue()) {
      const Status err = !pred_error.ok() ? pred_error : hits_or.GetStatus();
      last_error_ = err.GetMessage();
      return err;
    }
    const size_t base_cols = table.GetSchema().ColumnCount();
    std::vector<Row> search_rows;
    QueryMemoryCharge search_charge;
    search_rows.reserve(hits_or.Value().size());
    for (auto& [row, dist] : hits_or.Value()) {
      row.values_.resize(base_cols + 1);
      row.values_[base_cols] = Value(dist);
      if (!search_charge.TryAdd(EstimateRowBytes(row))) {
        last_error_ = "VECTOR_SEARCH result exceeds query memory budget";
        return StatusError(StatusCode::kMemoryLimitExceeded, last_error_);
      }
      search_rows.emplace_back(std::move(row));
    }

    class VectorIndexScanExecutor final : public ExecutorBase {
     public:
      VectorIndexScanExecutor(std::string dump_label, Schema output_schema,
                              std::vector<Row> rows,
                              QueryMemoryCharge memory_charge)
          : dump_label_(std::move(dump_label)),
            output_schema_(std::move(output_schema)),
            rows_(std::move(rows)),
            memory_charge_(std::move(memory_charge)) {}

      size_t NextBatch(DataChunk* destination, size_t max_rows) override {
        destination->Reset(output_schema_);
        if (max_rows == 0) {
          return 0;
        }
        size_t count = 0;
        while (cursor_ < rows_.size() && count < max_rows) {
          destination->Append(rows_[cursor_++]);
          ++count;
        }
        if (cursor_ >= rows_.size() && !rows_.empty()) {
          std::vector<Row>{}.swap(rows_);
          cursor_ = 0;
          memory_charge_.ReleaseAll();
        }
        return count;
      }

      void Dump(std::ostream& o, int indent) const override {
        o << Indent(indent) << dump_label_;
      }

     private:
      std::string dump_label_;
      Schema output_schema_;
      std::vector<Row> rows_;
      QueryMemoryCharge memory_charge_;
      size_t cursor_{0};
    };

    Executor exec = std::make_shared<VectorIndexScanExecutor>(
        "VectorIndexScan(table=" + spec.table + ", index=" + index_name +
            ", column=" + spec.column + ", top_k=" + std::to_string(top_k) +
            ", ef_search=" + std::to_string(ef_search) + ", approx=true)",
        source_schema, std::move(search_rows), std::move(search_charge));

    if (post_where) {
      exec = std::make_shared<Selection>(post_where, source_schema,
                                         std::move(exec));
    }

    const auto is_star_item = [&](const NamedExpression& item) -> bool {
      if (!item.expression) {
        return true;
      }
      if (item.expression->Type() == TypeTag::kColumnValue) {
        const ColumnName& cn = item.expression->AsColumnValue().GetColumnName();
        if (cn.name == "*") {
          return cn.schema.empty() ||
                 IdentifierEquals(cn.schema, source_schema.Name()) ||
                 IdentifierEquals(cn.schema, spec.table);
        }
      }
      return false;
    };

    std::vector<NamedExpression> proj_exprs;
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();

    const auto append_expanded_source =
        [&](const NamedExpression* star_item) -> Status {
      if (star_item != nullptr && star_item->star_modifiers) {
        std::unordered_set<std::string> resolved_except;
        std::unordered_set<std::string> resolved_replace;
        const size_t before = proj_exprs.size();
        ExpandStarWithModifiers(*star_item, std::string(source_schema.Name()),
                                source_schema, &proj_exprs, &resolved_except,
                                &resolved_replace);
        if (resolved_except.size() !=
                star_item->star_modifiers->except_columns.size() ||
            resolved_replace.size() !=
                star_item->star_modifiers->replace_items.size()) {
          last_error_ = "star modifier column not present in any FROM relation";
          return Status::kInvalidArgument;
        }
        for (size_t idx = before; idx < proj_exprs.size(); ++idx) {
          const NamedExpression& expanded = proj_exprs[idx];
          Column out_col(expanded.name, ValueType::kNull);
          for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
            if (IdentifierEquals(source_schema.GetColumn(i).Name().name,
                                 expanded.name)) {
              out_col = source_schema.GetColumn(i);
              break;
            }
          }
          result_column_names_.push_back(expanded.name);
          result_column_types_.push_back(out_col.Type());
          result_columns_.push_back(out_col);
        }
        return Status::kSuccess;
      }
      for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
        const Column& c = source_schema.GetColumn(i);
        proj_exprs.emplace_back(c.Name().name);
        result_column_names_.push_back(c.Name().name);
        result_column_types_.push_back(c.Type());
        result_columns_.push_back(c);
      }
      return Status::kSuccess;
    };

    bool identity_projection = false;
    if (select->SelectList().empty() ||
        (select->SelectList().size() == 1 &&
         is_star_item(select->SelectList().front()) &&
         !select->SelectList().front().star_modifiers)) {
      RETURN_IF_FAIL(append_expanded_source(nullptr));
      identity_projection = true;
    } else {
      for (const NamedExpression& item : select->SelectList()) {
        if (is_star_item(item)) {
          RETURN_IF_FAIL(append_expanded_source(&item));
          continue;
        }
        proj_exprs.push_back(item);
        std::string out_name = item.name;
        ValueType out_type = ValueType::kNull;
        Column out_col(out_name, ValueType::kNull);
        if (item.expression->Type() == TypeTag::kColumnValue) {
          const std::string col_ref =
              item.expression->AsColumnValue().GetColumnName().name;
          if (out_name.empty()) {
            out_name = col_ref;
          }
          for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
            if (AsciiToLower(source_schema.GetColumn(i).Name().name) ==
                AsciiToLower(col_ref)) {
              out_col = source_schema.GetColumn(i);
              out_type = out_col.Type();
              break;
            }
          }
        } else {
          if (const std::optional<uint16_t> dim =
                  ExtractCastVectorDimension(item.expression);
              dim.has_value()) {
            out_type = ValueType::kBytes;
            out_col = Column(out_name, ValueType::kBytes);
            out_col.SetVectorDimension(*dim);
          } else {
            try {
              switch (item.expression->ResultType(source_schema).GetType()) {
                case TypeTag::kInteger:
                case TypeTag::kBigInt:
                  out_type = ValueType::kInt64;
                  break;
                case TypeTag::kDouble:
                  out_type = ValueType::kDouble;
                  break;
                case TypeTag::kNumeric:
                  out_type = ValueType::kNumeric;
                  break;
                case TypeTag::kVarChar:
                  out_type = ValueType::kVarChar;
                  break;
                case TypeTag::kBytes:
                  out_type = ValueType::kBytes;
                  break;
                case TypeTag::kDate:
                  out_type = ValueType::kDate;
                  break;
                case TypeTag::kArray:
                  out_type = ValueType::kArray;
                  break;
                default:
                  out_type = ValueType::kNull;
                  break;
              }
            } catch (const std::exception&) {
              out_type = ValueType::kNull;
            }
            out_col = Column(out_name, out_type);
          }
        }
        result_column_names_.push_back(out_name);
        result_column_types_.push_back(out_type);
        result_columns_.push_back(out_col);
      }
    }

    if (!select->OrderBy().empty()) {
      auto resolve_alias_in_expr = [&](const auto& self,
                                       const Expression& e) -> Expression {
        if (!e) {
          return e;
        }
        if (e->Type() == TypeTag::kColumnValue) {
          const ColumnName& cn = e->AsColumnValue().GetColumnName();
          if (cn.schema.empty()) {
            bool in_source = false;
            for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
              if (IdentifierEquals(source_schema.GetColumn(i).Name().name,
                                   cn.name)) {
                in_source = true;
                break;
              }
            }
            if (!in_source) {
              for (const NamedExpression& item : proj_exprs) {
                if (!item.name.empty() &&
                    IdentifierEquals(item.name, cn.name) && item.expression) {
                  return item.expression;
                }
              }
            }
          }
          return e;
        }
        if (e->Type() == TypeTag::kFunctionCallExp) {
          const auto& fn = e->AsFunctionCallExpression();
          std::vector<Expression> args;
          args.reserve(fn.Args().size());
          bool changed = false;
          for (const Expression& arg : fn.Args()) {
            Expression resolved = self(self, arg);
            if (resolved.get() != arg.get()) {
              changed = true;
            }
            args.push_back(std::move(resolved));
          }
          if (changed) {
            return FunctionCallExp(fn.FuncName(), std::move(args));
          }
        }
        return e;
      };

      std::vector<SortExecutor::Key> keys;
      keys.reserve(select->OrderBy().size());
      for (const auto& ord : select->OrderBy()) {
        Expression expr = ord.expression;
        if (!ord.ordinal_resolved) {
          if (const std::optional<int64_t> ordinal_value =
                  ConstantIntegerOrdinal(expr);
              ordinal_value.has_value()) {
            if (*ordinal_value < 1 ||
                std::cmp_greater(*ordinal_value, proj_exprs.size())) {
              last_error_ = "ORDER BY ordinal out of range";
              return Status::kInvalidArgument;
            }
            expr =
                proj_exprs[static_cast<size_t>(*ordinal_value - 1)].expression;
          } else if (const std::optional<CollatedOrdinal> collated =
                         AsCollatedOrdinal(expr);
                     collated.has_value()) {
            if (collated->ordinal < 1 ||
                std::cmp_greater(collated->ordinal, proj_exprs.size())) {
              last_error_ = "ORDER BY ordinal out of range";
              return Status::kInvalidArgument;
            }
            expr = ApplyCollationSpec(
                proj_exprs[static_cast<size_t>(collated->ordinal - 1)]
                    .expression,
                collated->spec);
          }
        }
        expr = resolve_alias_in_expr(resolve_alias_in_expr, expr);
        SortExecutor::Key k;
        k.expression = std::move(expr);
        k.ascending = ord.ascending;
        k.nulls_first = ord.nulls_first;
        keys.push_back(std::move(k));
      }
      exec = std::make_shared<SortExecutor>(std::move(exec), source_schema,
                                            std::move(keys));
    }

    if (!identity_projection) {
      exec = std::make_shared<Projection>(std::move(proj_exprs), source_schema,
                                          std::move(exec));
    }

    if (select->HasLimit() || select->Offset() > 0) {
      const size_t lim = select->HasLimit()
                             ? select->Limit()
                             : std::numeric_limits<size_t>::max();
      exec = std::make_shared<LimitExecutor>(std::move(exec), lim,
                                             select->Offset());
    }

    last_statement_type_ = StatementType::kSelect;
    return exec;
  }
  if (stmt_contains_vector_search(stmt_contains_vector_search, *select)) {
    last_error_ =
        "VECTOR_SEARCH must be the top-level FROM source (nested "
        "VECTOR_SEARCH in subqueries, CTEs, joins, or set operations is not "
        "supported)";
    return StatusError(StatusCode::kNotImplemented, last_error_);
  }
  // SELECT ... FOR UPDATE locks the rows its scan visits, which is the DML
  // source contract (`require_row_position` -> scan `lock_rows`): one base
  // table, no join, no aggregate/window/set-op/CTE/derived source.  A join
  // or an aggregate has no single row position to lock per output row, and
  // the relational route does not carry positions at all, so the shape is
  // refused up front instead of silently running an unlocked read.
  const bool for_update = select->ForUpdate();
  if (for_update) {
    const SelectSource* only_source =
        select->Sources().size() == 1 ? &select->Sources().front() : nullptr;
    const bool has_aggregate =
        std::ranges::any_of(
            select->SelectList(),
            [](const NamedExpression& item) {
              return relational_detail::ContainsAggregate(item.expression);
            }) ||
        relational_detail::ContainsAggregate(select->Having());
    if (only_source == nullptr || only_source->query != nullptr ||
        only_source->unnest || only_source->is_lateral ||
        only_source->table.empty() || only_source->sample.has_value() ||
        !select->WithQueries().empty() || !select->UnionAll().empty() ||
        select->GetSetOperationTree() != nullptr || select->Distinct() ||
        select->HasDistinctOn() || !select->GroupBy().empty() ||
        has_aggregate || select->Having() || select->Qualify() ||
        relational_detail::HasWindowFunctions(*select)) {
      last_error_ =
          "SELECT ... FOR UPDATE requires a single base table with no "
          "join, aggregate, DISTINCT, GROUP BY, HAVING, QUALIFY, "
          "window function, set operation, UNNEST, LATERAL, sampled source, "
          "or CTE";
      return Status(Status::kInvalidArgument, last_error_);
    }
  }
  // M4: inline singly-referenced non-recursive CTEs into derived
  // sources, then lift the remaining layer (shared eager cells plus
  // opaque recursive leaves) when atomic; M5 flattens the single-table
  // derived sources last. All rewrites preserve the row multiset;
  // anything they reject keeps the existing materialized/relational
  // path untouched.
  // Lean-proven TPC-DS AST rewrites
  // (lean/TinylambOpt/UnionAndJoinRewrites.lean): skipped under
  // `force_relational_fallback_` so differential oracle tests cross-check the
  // rewritten plans against the unrewritten interpreter.
  if (!force_relational_fallback_) {
    uint32_t features = ComputeStatementFeatures(*select);
    bool structural_rewritten = false;
    bool volatile_rewritten = false;
    if (features & StatementFeatures::kHasNot) {
      (void)CanonicalizeTwoValuedNegations(select.get());
    }
    if (features & StatementFeatures::kHasGroupBy) {
      structural_rewritten |= CanonicalizeSelectAliasGroupBy(select.get(), ctx);
      structural_rewritten |= PruneRedundantGroupByKeys(select.get());
    }
    if ((features & (StatementFeatures::kHasMultiSource |
                     StatementFeatures::kHasOuterJoin)) ==
        (StatementFeatures::kHasMultiSource |
         StatementFeatures::kHasOuterJoin)) {
      if (PullInnerJoinsBeforeLeftJoins(select.get(), ctx)) {
        ++inner_prefix_pullups_;
        structural_rewritten = true;
      }
    }
    if ((features &
         (StatementFeatures::kHasMultiSource | StatementFeatures::kHasUnion)) ==
        (StatementFeatures::kHasMultiSource | StatementFeatures::kHasUnion)) {
      volatile_rewritten |=
          RewriteDistributeJoinOverUnionAll(select.get(), ctx);
    }
    if (features & StatementFeatures::kHasQualify) {
      structural_rewritten |= PushPartitionOnlyQualifyToWhere(select.get());
    }
    if (features & StatementFeatures::kHasSubquery) {
      volatile_rewritten |=
          RewriteCorrelatedPositiveCountToInSubquery(select.get(), ctx);
    }
    if (volatile_rewritten) {
      dml_fold_applied_ = true;
    }
    if (volatile_rewritten || structural_rewritten) {
      clear_plan_cache_candidate();
    }
  }
  uint32_t features = ComputeStatementFeatures(*select);
  if (features & StatementFeatures::kHasGroupBy) {
    (void)ReduceGroupByFunctionalDependencies(select.get(), ctx);
  }
  if (features & StatementFeatures::kHasWith) {
    (void)InlineSingleUseGroupedCtes(select.get(), ctx);
    (void)InlineSingleUseCtes(select.get());
    features = ComputeStatementFeatures(*select);
  }
  // Hoist identical expensive derived subqueries into a shared CTE before
  // CTE restriction pushdown and materialization.
  if ((features & StatementFeatures::kHasDerivedSource) &&
      HoistDuplicateDerivedTablesToCte(select.get())) {
    clear_plan_cache_candidate();
    features |= StatementFeatures::kHasWith;
  }
  // A CTE that stays shared cannot take one consumer's filter, but it can
  // take the disjunction of every consumer's restriction: that keeps every
  // row any reference can emit and drops the rest before the cell is
  // built. The estimate decides whether the narrower cell is worth it.
  if (features & StatementFeatures::kHasWith) {
    cte_restriction_pushdowns_ += PushSharedCteRestrictions(select.get(), ctx);
  }
  LiftedCtes lifted;
  if (features & StatementFeatures::kHasWith) {
    const size_t cte_attempts_before = cte_materialization_attempts_;
    ScopedEagerExecutionTimer cte_timer(*this, /*auto_commit=*/false);
    MaterializeCtes(select.get(), ctx, &lifted);
    if (cte_materialization_attempts_ > cte_attempts_before) {
      cte_timer.Commit();
    }
    LiftRecursiveCtes(select.get(), &lifted);
  } else {
    lifted.fully_covered = true;
  }
  if (features & StatementFeatures::kHasDerivedSource) {
    (void)FlattenDerivedSources(select.get(), ctx, &lifted);
    // M5+: single-table equality LATERALs become decorrelated joins (the
    // proven flattener above consumes them once uncorrelated).
    (void)DecorrelateSingleTableLaterals(select.get(), ctx);
  }
  if (features & StatementFeatures::kHasDistinct) {
    (void)StripIdempotentDistinctAggregates(select.get());
  }
  // Sibling derived tables over one base table sharing a GROUP BY key
  // fold into a single aggregation (TPC-H Q21's `multi`/`only_late`).
  if ((features & (StatementFeatures::kHasDerivedSource |
                   StatementFeatures::kHasMultiSource)) ==
      (StatementFeatures::kHasDerivedSource |
       StatementFeatures::kHasMultiSource)) {
    if (const size_t fused = FuseSiblingDerivedAggregates(select.get());
        fused > 0) {
      fused_sibling_aggregates_ += fused;
      plan_cache_fingerprint_.clear();
      plan_cache_parameters_.clear();
    }
  }
  // Push HAVING MAX(col) > c / MIN(col) < c bounds into WHERE before
  // outer-join reduction so newly inferred null-rejecting WHERE bounds can
  // demote outer joins too (Lean Theorems 4-2 & 4-2').
  if (features & StatementFeatures::kHasHaving) {
    (void)PushHavingExtremumBounds(select.get(), ctx);
  }
  if (features & StatementFeatures::kHasOuterJoin) {
    // A WHERE (or HAVING) conjunct that rejects the NULL padding of an outer
    // join makes the outer join's padded rows unreachable; planning it as an
    // inner join is exact and unlocks hash-join fast paths (Lean 4-3).
    ReduceOuterJoins(select.get(), &ctx);
    // Unused LEFT JOINs under SELECT DISTINCT or multiplicity-insensitive
    // aggregates drop without requiring UNIQUE/PK (Lean Theorem 3-4).
    (void)EliminateUnusedOuterJoinsForIdempotentResult(select.get(), ctx);
  }
  if (!force_relational_fallback_) {
    features = ComputeStatementFeatures(*select);
    if ((features & (StatementFeatures::kHasGroupBy |
                     StatementFeatures::kHasDerivedSource |
                     StatementFeatures::kHasUnion)) ==
            (StatementFeatures::kHasGroupBy |
             StatementFeatures::kHasDerivedSource |
             StatementFeatures::kHasUnion) &&
        BypassDisjointUnionGroupBy(select.get())) {
      dml_fold_applied_ = true;
      plan_cache_fingerprint_.clear();
      plan_cache_parameters_.clear();
    }
    bool post_volatile = false;
    if (features & StatementFeatures::kHasOr) {
      post_volatile |= FactorAndEnvelopeDisjunctiveWhere(select.get(), ctx);
    }
    if (features & StatementFeatures::kHasSubquery) {
      post_volatile |= DecorrelateCorrelatedSumComparisons(select.get(), ctx);
      post_volatile |=
          RewriteCorrelatedPositiveCountToInSubquery(select.get(), ctx);
    }
    if (features & StatementFeatures::kHasMultiSource) {
      post_volatile |= SynthesizeTransitiveEquijoins(select.get(), ctx);
    }
    if (post_volatile) {
      dml_fold_applied_ = true;
      clear_plan_cache_candidate();
    }
  }
  // A qualified star naming no FROM relation must be rejected up front:
  // the per-route expanders below would otherwise silently drop the item
  // (or expand it over unrelated relations) instead of erroring.
  {
    const auto matches_source = [&](std::string_view qualifier) {
      return std::ranges::any_of(
          select->Sources(), [&](const SelectSource& source) {
            return (!source.alias.empty() &&
                    IdentifierEquals(source.alias, qualifier)) ||
                   (!source.table.empty() &&
                    IdentifierEquals(source.table, qualifier));
          });
    };
    // `rel.*` select items reach the engine either bare or wrapped in a
    // value-table/proto constructor by the AST visitor; unwrap one level
    // so the qualifier is validated in both shapes.
    const auto star_qualifier =
        [](const Expression& expression) -> std::string {
      Expression candidate = expression;
      if (candidate->Type() == TypeTag::kFunctionCallExp) {
        const auto& function = candidate->AsFunctionCallExpression();
        if ((function.FuncName() == "__value_table_value" ||
             function.FuncName() == "__proto_new") &&
            function.Args().size() == 1) {
          candidate = function.Args()[0];
        }
      }
      if (!candidate || candidate->Type() != TypeTag::kColumnValue) {
        return {};
      }
      const ColumnName& column = candidate->AsColumnValue().GetColumnName();
      if (column.name != "*" || column.schema.empty()) {
        return {};
      }
      return column.schema;
    };
    for (const NamedExpression& item : select->SelectList()) {
      if (!item.expression) {
        continue;
      }
      const std::string qualifier = star_qualifier(item.expression);
      if (!qualifier.empty() && !matches_source(qualifier)) {
        last_error_ = "unknown relation in select list: " + qualifier + ".*";
        return StatusError(StatusCode::kNotExists, last_error_);
      }
    }
  }
  // Bind every base relation up front, including those nested in IN,
  // EXISTS, scalar subqueries, and CTE definitions. Lazy expression
  // evaluation must not let a missing table go unnoticed merely because
  // an outer predicate produced no rows.
  std::unordered_map<std::string, size_t> referenced_tables;
  relational_detail::CountStatementTables(*select, &referenced_tables);
  for (const auto& [table_name, count] : referenced_tables) {
    (void)count;
    StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(table_name);
    if (!table.HasValue()) {
      last_error_ = "table " + table_name + " not found";
      return table.GetStatus();
    }
  }
  // Drop empty `* EXCEPT(...)` items on single-base-table queries/branches when
  // the EXCEPT list covers every column of the table and other select items
  // remain (e.g. UNPIVOT consuming all input columns). Without this, the
  // relational star expander rejects the 0-column star as an unknown relation.
  {
    const auto prune_full_except_stars = [&](auto& self,
                                             SelectStatement* stmt) -> void {
      if (stmt == nullptr) {
        return;
      }
      if (stmt->Sources().size() == 1 && stmt->SelectList().size() > 1) {
        const SelectSource& src = stmt->Sources()[0];
        if (!src.table.empty() && src.query == nullptr && !src.unnest) {
          StatusOr<std::shared_ptr<Table>> tbl = ctx.GetTable(src.table);
          if (tbl.HasValue()) {
            const Schema& schema = tbl.Value()->GetSchema();
            std::unordered_set<std::string> schema_cols;
            schema_cols.reserve(schema.ColumnCount());
            for (size_t i = 0; i < schema.ColumnCount(); ++i) {
              schema_cols.insert(AsciiToLower(schema.GetColumn(i).Name().name));
            }
            bool modified = false;
            std::vector<NamedExpression> kept;
            kept.reserve(stmt->SelectList().size());
            for (const NamedExpression& item : stmt->SelectList()) {
              bool drop_empty_star = false;
              if (item.name.empty() && item.expression &&
                  item.expression->Type() == TypeTag::kColumnValue &&
                  item.expression->AsColumnValue().GetColumnName().name ==
                      "*" &&
                  item.expression->AsColumnValue()
                      .GetColumnName()
                      .schema.empty() &&
                  item.star_modifiers &&
                  item.star_modifiers->replace_items.empty() &&
                  !item.star_modifiers->except_columns.empty() &&
                  !schema_cols.empty()) {
                std::unordered_set<std::string> matched_except;
                bool all_except_valid = true;
                for (const std::string& ex :
                     item.star_modifiers->except_columns) {
                  const std::string lower_ex = AsciiToLower(ex);
                  if (!schema_cols.contains(lower_ex)) {
                    all_except_valid = false;
                    break;
                  }
                  matched_except.insert(lower_ex);
                }
                if (all_except_valid &&
                    matched_except.size() == schema_cols.size()) {
                  drop_empty_star = true;
                }
              }
              if (drop_empty_star) {
                modified = true;
              } else {
                kept.push_back(item);
              }
            }
            if (modified && !kept.empty()) {
              stmt->SetSelectList(std::move(kept));
            }
          }
        }
      }
      for (const SelectSource& src : stmt->Sources()) {
        if (src.query != nullptr) {
          self(self, src.query.get());
        }
      }
      for (const std::shared_ptr<SelectStatement>& branch : stmt->UnionAll()) {
        self(self, branch.get());
      }
      if (const auto& tree = stmt->GetSetOperationTree(); tree != nullptr) {
        self(self, tree->first.get());
        for (const std::shared_ptr<SelectStatement>& branch : tree->branches) {
          self(self, branch.get());
        }
      }
    };
    prune_full_except_stars(prune_full_except_stars, select.get());
  }
  // Unwrap bare `*`, `rel.*`, or visitor-wrapped `__value_table_value(rel.*)`
  // when `rel` names a FROM source (genuine proto value tables have no matching
  // FROM source and keep their wrapper).
  const auto unwrap_source_star =
      [&](const Expression& expr) -> std::optional<ColumnName> {
    if (!expr) {
      return std::nullopt;
    }
    Expression candidate = expr;
    bool wrapped = false;
    if (candidate->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = candidate->AsFunctionCallExpression();
      if ((call.FuncName() == "__value_table_value" ||
           call.FuncName() == "__proto_new") &&
          call.Args().size() == 1 && call.Args()[0]) {
        candidate = call.Args()[0];
        wrapped = true;
      }
    }
    if (candidate->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& col = candidate->AsColumnValue().GetColumnName();
    if (col.name != "*") {
      return std::nullopt;
    }
    if (wrapped && !col.schema.empty()) {
      const bool matches = std::ranges::any_of(
          select->Sources(), [&](const SelectSource& source) {
            return (!source.alias.empty() &&
                    IdentifierEquals(source.alias, col.schema)) ||
                   (!source.table.empty() &&
                    IdentifierEquals(source.table, col.schema));
          });
      if (!matches) {
        return std::nullopt;
      }
    }
    return col;
  };
  // Grouped SELECT with an unexpanded `*` / `rel.*` (including `GROUP BY ALL`
  // and explicit `GROUP BY <pk>` / `GROUP BY k, g, x`): expand the star
  // against bound FROM schemas here so validation, core projection, and
  // execution see the real columns. For `GROUP BY ALL`, also populate GroupBy
  // with every non-aggregate, non-window, non-constant output item.
  const bool select_has_star = std::ranges::any_of(
      select->SelectList(), [&](const NamedExpression& item) {
        return unwrap_source_star(item.expression).has_value();
      });
  const bool expand_grouped_stars =
      !select->Sources().empty() &&
      (select->IsGroupByAll() ||
       ((!select->GroupBy().empty() || select->IsGroupAll()) &&
        select_has_star));
  if (expand_grouped_stars) {
    const bool has_using = std::ranges::any_of(
        select->Sources(),
        [](const SelectSource& s) { return !s.using_columns.empty(); });
    const bool has_unqualified_star = std::ranges::any_of(
        select->SelectList(), [&](const NamedExpression& item) {
          auto star = unwrap_source_star(item.expression);
          return star.has_value() && star->schema.empty();
        });
    const bool all_plain_tables =
        std::ranges::all_of(select->Sources(), [&](const SelectSource& source) {
          if (source.table.empty() || source.query != nullptr ||
              source.unnest) {
            return false;
          }
          const std::string physical =
              ResolveSessionTempTable(database_->CatalogInstanceId(),
                                      source.table)
                  .value_or(source.table);
          if (LookupProtoValueTable(database_->CatalogInstanceId(), physical)
                  .has_value()) {
            return false;
          }
          for (const auto& [cte_name, cte_stmt] : select->WithQueries()) {
            if (IdentifierEquals(cte_name, source.table) && cte_stmt &&
                !ExtractProtoValueTableTypeFromSelect(
                     *cte_stmt, database_->CatalogInstanceId())
                     .empty()) {
              return false;
            }
          }
          return true;
        });
    if (all_plain_tables && !(has_using && has_unqualified_star)) {
      const bool single_source = select->Sources().size() == 1;
      std::vector<NamedExpression> expanded;
      bool expansion_ok = true;
      for (const NamedExpression& item : select->SelectList()) {
        if (auto star = unwrap_source_star(item.expression)) {
          const std::string& qualifier = star->schema;
          std::unordered_set<std::string> resolved_except;
          std::unordered_set<std::string> resolved_replace;
          bool matched_any_source = false;
          for (const SelectSource& source : select->Sources()) {
            const std::string& relation =
                source.alias.empty() ? source.table : source.alias;
            if (!qualifier.empty() && !IdentifierEquals(relation, qualifier) &&
                !IdentifierEquals(source.table, qualifier)) {
              continue;
            }
            StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(source.table);
            if (!table.HasValue()) {
              expansion_ok = false;
              break;
            }
            matched_any_source = true;
            const Schema& source_schema = table.Value()->GetSchema();
            if (item.star_modifiers) {
              ExpandStarWithModifiers(item, relation, source_schema, &expanded,
                                      &resolved_except, &resolved_replace);
            } else {
              for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
                const std::string& col_name =
                    source_schema.GetColumn(i).Name().name;
                expanded.emplace_back(
                    col_name,
                    ColumnValueExp(single_source
                                       ? ColumnName(col_name)
                                       : ColumnName(relation, col_name)));
              }
            }
          }
          if (!expansion_ok || !matched_any_source) {
            expansion_ok = false;
            break;
          }
          if (item.star_modifiers &&
              (resolved_except.size() !=
                   item.star_modifiers->except_columns.size() ||
               resolved_replace.size() !=
                   item.star_modifiers->replace_items.size())) {
            last_error_ =
                "star modifier column not present in any FROM relation";
            return Status::kInvalidArgument;
          }
          continue;
        }
        expanded.push_back(item);
      }
      if (expansion_ok && !expanded.empty()) {
        if (select->IsGroupByAll()) {
          std::vector<Expression> group_keys;
          group_keys.reserve(expanded.size());
          for (const NamedExpression& item : expanded) {
            if (item.expression &&
                !relational_detail::ContainsAggregate(item.expression) &&
                item.expression->Type() != TypeTag::kWindowFunctionExp &&
                item.expression->Type() != TypeTag::kConstantValue) {
              group_keys.push_back(item.expression);
            }
          }
          select->SetGroupBy(std::move(group_keys));
          select->SetGroupByAll(false);
        }
        select->SetSelectList(std::move(expanded));
        if (!select->OrderBy().empty()) {
          auto resolved_orders = select->OrderBy();
          bool orders_changed = false;
          for (SelectStatement::OrderByTerm& order : resolved_orders) {
            if (order.ordinal_resolved ||
                dynamic_cast<const ParameterSlot*>(order.expression.get()) !=
                    nullptr) {
              continue;
            }
            if (const std::optional<int64_t> ordinal_value =
                    ConstantIntegerOrdinal(order.expression);
                ordinal_value.has_value()) {
              if (*ordinal_value < 1 ||
                  std::cmp_greater(*ordinal_value,
                                   select->SelectList().size())) {
                last_error_ = "ORDER BY ordinal out of range";
                return Status::kInvalidArgument;
              }
              const auto ordinal = static_cast<size_t>(*ordinal_value);
              const Expression& target =
                  select->SelectList()[ordinal - 1].expression;
              if (target) {
                order.expression = target;
                order.ordinal_resolved = true;
                order.resolved_ordinal = ordinal;
                orders_changed = true;
              }
              continue;
            }
            if (const std::optional<CollatedOrdinal> collated =
                    AsCollatedOrdinal(order.expression);
                collated.has_value()) {
              if (collated->ordinal < 1 ||
                  std::cmp_greater(collated->ordinal,
                                   select->SelectList().size())) {
                last_error_ = "ORDER BY ordinal out of range";
                return Status::kInvalidArgument;
              }
              const auto ordinal = static_cast<size_t>(collated->ordinal);
              const Expression& target =
                  select->SelectList()[ordinal - 1].expression;
              if (target) {
                order.expression = ApplyCollationSpec(target, collated->spec);
                order.ordinal_resolved = true;
                order.resolved_ordinal = ordinal;
                orders_changed = true;
              }
            }
          }
          if (orders_changed) {
            select->SetOrderBy(std::move(resolved_orders));
          }
        }
      }
    }
  }
  result_column_names_.reserve(select->SelectList().size());
  std::vector<std::optional<size_t>> result_column_select_index;
  std::vector<Expression> raw_column_name_expressions;
  result_column_select_index.reserve(select->SelectList().size());
  raw_column_name_expressions.reserve(select->SelectList().size());
  for (size_t select_idx = 0; select_idx < select->SelectList().size();
       ++select_idx) {
    const NamedExpression& item = select->SelectList()[select_idx];
    // Expand `*` (and `t.*`, respecting `EXCEPT` modifiers) to the resolved
    // source column names here so pgwire RowDescription sees the real N
    // column names rather than a single `*` / `?column?`. Falls back to
    // literal `*` only when no source columns can be resolved up front
    // (e.g., derived tables or CTEs expanded later in PrepareStatement).
    if (auto star = unwrap_source_star(item.expression)) {
      const std::string& qualifier = star->schema;
      const size_t before = result_column_names_.size();
      const auto eq_ci = [](std::string_view a, std::string_view b) {
        if (a.size() != b.size()) {
          return false;
        }
        for (size_t i = 0; i < a.size(); ++i) {
          if (std::tolower(static_cast<unsigned char>(a[i])) !=
              std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
          }
        }
        return true;
      };
      for (const SelectSource& source : select->Sources()) {
        const std::string name = source.table;
        if (name.empty()) {
          continue;
        }
        if (!qualifier.empty() && !eq_ci(qualifier, source.alias) &&
            !eq_ci(qualifier, name)) {
          continue;
        }
        StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(name);
        if (!table.HasValue()) {
          continue;
        }
        const Schema& s = table.Value()->GetSchema();
        const std::string& rel = !source.alias.empty() ? source.alias : name;
        for (size_t i = 0; i < s.ColumnCount(); ++i) {
          const std::string& col_name = s.GetColumn(i).Name().name;
          if (item.star_modifiers) {
            bool excluded = false;
            for (const std::string& ex : item.star_modifiers->except_columns) {
              const size_t dot = ex.find('.');
              if (dot != std::string::npos) {
                if (eq_ci(std::string_view(ex).substr(0, dot), rel) &&
                    eq_ci(std::string_view(ex).substr(dot + 1), col_name)) {
                  excluded = true;
                  break;
                }
              } else if (eq_ci(ex, col_name)) {
                excluded = true;
                break;
              }
            }
            if (excluded) {
              continue;
            }
          }
          result_column_names_.push_back(col_name);
          result_column_select_index.emplace_back(std::nullopt);
          raw_column_name_expressions.emplace_back();
          // NOLINTNEXTLINE(modernize-use-emplace) explicit construction is
          // clear
        }
      }
      if (result_column_names_.size() == before) {
        result_column_names_.push_back("*");  // NOLINT(modernize-use-emplace)
        result_column_select_index.emplace_back(std::nullopt);
        raw_column_name_expressions.emplace_back();
      }
    } else {
      result_column_names_.push_back(
          !item.name.empty()
              ? item.name
              : (item.expression ? item.expression->ToString() : "?"));
      if (item.name.empty() && item.expression) {
        result_column_select_index.emplace_back(select_idx);
        raw_column_name_expressions.push_back(
            (!plan_cache_fingerprint_.empty() &&
             !plan_cache_parameters_.empty())
                ? CloneColumnValuesForDisplay(item.expression)
                : Expression{});
      } else {
        result_column_select_index.emplace_back(std::nullopt);
        raw_column_name_expressions.emplace_back();
      }
    }
  }
  const auto declared_cast_type = [&](size_t column) {
    if (result_column_names_.size() != select->SelectList().size()) {
      return ValueType::kNull;
    }
    const Expression& expression = select->SelectList()[column].expression;
    return expression && expression->Type() == TypeTag::kCastExp
               ? expression->AsCastExpression().TargetValueType()
               : ValueType::kNull;
  };
  const bool has_table_sample = std::ranges::any_of(
      select->Sources(),
      [](const SelectSource& source) { return source.sample.has_value(); });
  const auto emit_relational =
      [&](std::string fallback_reason = {}) -> StatusOr<Executor> {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    if (for_update) {
      last_error_ =
          "SELECT ... FOR UPDATE cannot run on the relational route: this "
          "query shape has no row positions to lock (a plain single-table "
          "WHERE/ORDER BY/LIMIT shape is supported)";
      return Status(Status::kInvalidArgument, last_error_);
    }
    std::vector<Column> columns;
    columns.reserve(result_column_names_.size());
    std::shared_ptr<Table> single_tbl;
    if (select->Sources().size() == 1 &&
        !select->Sources().front().table.empty()) {
      auto tbl_or = ctx.GetTable(select->Sources().front().table);
      if (tbl_or.HasValue()) {
        single_tbl = tbl_or.MoveValue();
      }
    }
    for (size_t i = 0; i < result_column_names_.size(); ++i) {
      // Relational plans have no bound projection schema at this point,
      // but a CAST declares its output type even when the value is NULL.
      columns.emplace_back(result_column_names_[i], declared_cast_type(i));
      if (result_column_names_.size() == select->SelectList().size()) {
        const Expression& expr = select->SelectList()[i].expression;
        if (const std::optional<uint16_t> dim =
                ExtractCastVectorDimension(expr);
            dim.has_value()) {
          columns.back().SetType(ValueType::kBytes);
          columns.back().SetVectorDimension(*dim);
        } else if (single_tbl != nullptr && expr != nullptr &&
                   expr->Type() == TypeTag::kColumnValue) {
          const std::string col_ref =
              expr->AsColumnValue().GetColumnName().name;
          const Schema& tbl_schema = single_tbl->GetSchema();
          for (size_t c = 0; c < tbl_schema.ColumnCount(); ++c) {
            if (AsciiToLower(tbl_schema.GetColumn(c).Name().name) ==
                AsciiToLower(col_ref)) {
              columns.back() = tbl_schema.GetColumn(c);
              break;
            }
          }
        }
      }
    }
    StatusOr<Plan> optimized = Optimizer::OptimizeRelational(
        select, Schema("", std::move(columns)), ctx);
    if (!optimized.HasValue()) {
      std::ostringstream error;
      error << "relational optimizer failed: " << optimized.GetStatus();
      last_error_ = error.str();
      return optimized.GetStatus();
    }
    Plan relational_plan = std::move(optimized.Value());
    if (relational_plan == nullptr) {
      last_error_ = "relational optimizer produced no plan";
      return StatusError(StatusCode::kUnknown, last_error_);
    }
    ASSIGN_OR_RETURN(Executor, rel_exec,
                     LowerOptimizedPlanToExecutor(
                         relational_plan, ctx, capture_pipeline_explain_,
                         MakeSubqueryExecutor(), fallback_reason));
    return WithPlanExplain(std::move(rel_exec), std::move(relational_plan),
                           &result_column_types_, &result_columns_);
  };
  const bool sampled_relational_source =
      std::ranges::any_of(select->Sources(), [](const SelectSource& source) {
        return source.sample.has_value() &&
               (source.query != nullptr || source.unnest ||
                source.table.empty());
      });
  if (sampled_relational_source) {
    return emit_relational();
  }
  if (select->HasLimit() && select->Limit() == 0) {
    const SelectSource* source =
        select->Sources().size() == 1 ? &select->Sources().front() : nullptr;
    const bool for_update_zero_limit_ok =
        !for_update ||
        (!select->Distinct() && select->GroupBy().empty() &&
         !select->Having() && !select->Qualify() &&
         select->WithQueries().empty() && !select->HasDistinctOn() &&
         select->UnionAll().empty() &&
         select->GetSetOperationTree() == nullptr);
    if (source != nullptr && !source->table.empty() && !source->sample &&
        !source->join_condition && for_update_zero_limit_ok &&
        !select->IsGroupAll() && !select->AsStruct() &&
        !PostRewriteNeedsRelational(*select) &&
        CanBindZeroLimitExpression(select->WhereClause()) &&
        std::ranges::all_of(select->SelectList(),
                            [](const auto& item) {
                              return CanBindZeroLimitExpression(
                                  item.expression);
                            }) &&
        std::ranges::all_of(select->OrderBy(), [](const auto& term) {
          return CanBindZeroLimitExpression(term.expression);
        })) {
      // Bind names and infer projection types without opening the input. In
      // particular, a predicate may be valid to bind but fail on actual rows.
      const std::string& relation =
          source->alias.empty() ? source->table : source->alias;
      QueryData query({relation}, select->WhereClause(), select->SelectList());
      query.aliases_.emplace(relation, source->table);
      const uint64_t db_id = database_->CatalogInstanceId();
      const std::string physical =
          ResolveSessionTempTable(db_id, source->table).value_or(source->table);
      if (const std::optional<std::string> proto_type =
              LookupProtoValueTable(db_id, physical);
          proto_type.has_value()) {
        query.proto_value_table_types_.emplace(relation, *proto_type);
      }
      for (const auto& term : select->OrderBy()) {
        query.order_expressions_.push_back(term.expression);
      }
      RETURN_IF_FAIL(query.Rewrite(ctx));
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, table,
                       ctx.GetTable(source->table));
      Plan input = std::make_shared<ValuesPlan>(
          table->GetSchema().WithName(relation), std::vector<Row>{});
      Plan plan = std::make_shared<EmptyPlan>(std::make_shared<ProjectionPlan>(
          std::move(input), std::move(query.select_)));
      if (derived_plan_out != nullptr) {
        *derived_plan_out = std::move(plan);
        return Executor{};
      }
      const Schema& output = plan->GetSchema();
      if (result_column_names_.size() != output.ColumnCount()) {
        result_column_names_.clear();
        for (size_t i = 0; i < output.ColumnCount(); ++i) {
          result_column_names_.push_back(output.GetColumn(i).Name().name);
        }
      }
      Executor empty = plan->EmitExecutor(ctx);
      Executor wrapped =
          WithPlanExplain(std::move(empty), std::move(plan),
                          &result_column_types_, &result_columns_);
      if (result_column_names_.size() == select->SelectList().size() &&
          result_columns_.size() == select->SelectList().size() &&
          result_column_types_.size() == select->SelectList().size()) {
        std::shared_ptr<Table> single_tbl;
        if (select->Sources().size() == 1 &&
            !select->Sources().front().table.empty()) {
          auto tbl_or = ctx.GetTable(select->Sources().front().table);
          if (tbl_or.HasValue()) {
            single_tbl = tbl_or.MoveValue();
          }
        }
        for (size_t i = 0; i < select->SelectList().size(); ++i) {
          const Expression& expr = select->SelectList()[i].expression;
          if (!result_columns_[i].IsVector()) {
            if (const std::optional<uint16_t> dim =
                    ExtractCastVectorDimension(expr);
                dim.has_value()) {
              result_column_types_[i] = ValueType::kBytes;
              result_columns_[i].SetType(ValueType::kBytes);
              result_columns_[i].SetVectorDimension(*dim);
            } else if (single_tbl != nullptr && expr != nullptr &&
                       expr->Type() == TypeTag::kColumnValue) {
              const std::string col_ref =
                  expr->AsColumnValue().GetColumnName().name;
              const Schema& tbl_schema = single_tbl->GetSchema();
              for (size_t c = 0; c < tbl_schema.ColumnCount(); ++c) {
                if (AsciiToLower(tbl_schema.GetColumn(c).Name().name) ==
                    AsciiToLower(col_ref)) {
                  result_columns_[i] = tbl_schema.GetColumn(c);
                  result_column_types_[i] = tbl_schema.GetColumn(c).Type();
                  break;
                }
              }
            }
          }
        }
      }
      return wrapped;
    }

    ASSIGN_OR_RETURN(Executor, validated, emit_relational());
    // The relational interpreter binds names when it opens, not when the
    // executor is built: pull once so an unknown column still fails here.
    if (validated) {
      Row probe;
      (void)validated->Next(&probe);
      if (Status status = validated->GetStatus(); !status.ok()) {
        if (last_error_.empty()) {
          last_error_ = ToString(status);
        }
        return status;
      }
    }
    return Executor(std::make_shared<ConstantExecutor>(std::vector<Row>{}));
  }
  const bool has_unnest = std::any_of(
      select->Sources().begin(), select->Sources().end(),
      [](const SelectSource& s) { return static_cast<bool>(s.unnest); });
  // UNNEST sources that participate in an outer join, an ON condition, or
  // a USING clause need real join semantics (per-pair matching plus
  // NULL-extended preservation of unmatched rows).  The memo route chains
  // unnests as lateral cross products and can only post-filter, which
  // drops LEFT-preserved rows and turns USING into a trivially-true
  // `col = col`; the relational interpreter implements the exact
  // semantics (LateralExpandRelation / Join), so route there instead.
  const bool unnest_join_needs_relational =
      has_unnest &&
      std::any_of(select->Sources().begin(), select->Sources().end(),
                  [](const SelectSource& s) {
                    return s.join_type == JoinType::kLeft ||
                           s.join_type == JoinType::kRight ||
                           s.join_type == JoinType::kFull ||
                           !s.using_columns.empty() ||
                           (!s.unnest && s.join_condition != nullptr) ||
                           s.from_nested_join;
                  });
  const bool has_lateral =
      std::any_of(select->Sources().begin(), select->Sources().end(),
                  [](const SelectSource& s) { return s.is_lateral; });
  const bool lateral_join_needs_relational =
      has_lateral &&
      std::any_of(select->Sources().begin(), select->Sources().end(),
                  [](const SelectSource& s) {
                    return !s.using_columns.empty() ||
                           s.join_type == JoinType::kLeft ||
                           s.join_type == JoinType::kRight ||
                           s.join_type == JoinType::kFull ||
                           s.join_condition != nullptr || s.from_nested_join;
                  });
  const bool has_recursive_cte = std::any_of(
      select->WithQueries().begin(), select->WithQueries().end(),
      [&](const auto& pair) { return select->IsRecursiveWith(pair.first); });
  const bool recursive_join_needs_relational =
      has_recursive_cte &&
      std::any_of(select->Sources().begin(), select->Sources().end(),
                  [](const SelectSource& s) {
                    return !s.using_columns.empty() ||
                           s.join_type == JoinType::kLeft ||
                           s.join_type == JoinType::kRight ||
                           s.join_type == JoinType::kFull ||
                           s.join_condition != nullptr || s.from_nested_join;
                  });
  const bool can_decorrelate_subqueries =
      CanUseDecorrelatedSubqueryOptimizer(*select);
  const bool simple_count_star =
      select->Sources().size() == 1 && !select->Sources()[0].query &&
      !select->Sources()[0].unnest &&
      select->Sources()[0].join_type == JoinType::kCross &&
      select->Sources()[0].join_condition == nullptr &&
      select->WithQueries().empty() && select->GroupBy().empty() &&
      !select->Having() && !select->Qualify() && select->OrderBy().empty() &&
      !select->Distinct() && select->SelectList().size() == 1 &&
      select->SelectList()[0].expression &&
      select->SelectList()[0].expression->Type() == TypeTag::kAggregateExp &&
      select->SelectList()[0].expression->AsAggregateExpression().GetType() ==
          AggregationType::kCount &&
      !select->SelectList()[0].expression->AsAggregateExpression().Distinct() &&
      select->SelectList()[0].expression->AsAggregateExpression().Child() &&
      select->SelectList()[0]
              .expression->AsAggregateExpression()
              .Child()
              ->Type() == TypeTag::kColumnValue &&
      select->SelectList()[0]
              .expression->AsAggregateExpression()
              .Child()
              ->AsColumnValue()
              .GetColumnName()
              .name == "*" &&
      (!select->WhereClause() ||
       select->WhereClause()->Type() == TypeTag::kConstantValue);
  // Value-table operands (SELECT AS VALUE / AS <proto>) need the
  // relational interpreter's proto-field ORDER BY resolution; their rows
  // are folded single-column payloads, not plain projections.
  const bool has_value_table_operand = std::any_of(
      select->SelectList().begin(), select->SelectList().end(),
      [](const NamedExpression& item) {
        return item.expression &&
               item.expression->Type() == TypeTag::kFunctionCallExp &&
               (item.expression->AsFunctionCallExpression().FuncName() ==
                    "__value_table_value" ||
                item.expression->AsFunctionCallExpression().FuncName() ==
                    "__proto_new");
      });
  // M6: the grouped bridge folds every inner ON condition into WHERE,
  // which is exact only for inner joins. Outer joins keep their ON
  // predicates on the join itself as QueryData::OuterJoinEdge payloads
  // (see outer_bridge_slice below); anything beyond that slice stays
  // relational until the memo models the remaining grouped shapes.
  // M6-bridge slice: LEFT edges are admitted from source 1 onward;
  // RIGHT/FULL only in the M6+1 two-source shape (plain inner/cross
  // first source); every outer ON condition must be memo-representable
  // and no USING / nested-join sugar may remain on any source.
  const bool outer_bridge_slice = [&] {
    for (size_t i = 0; i < select->Sources().size(); ++i) {
      const SelectSource& source = select->Sources()[i];
      if (!source.using_columns.empty() || source.from_nested_join) {
        return false;
      }
      const bool outer_type = source.join_type == JoinType::kLeft ||
                              source.join_type == JoinType::kRight ||
                              source.join_type == JoinType::kFull;
      if (!source.join_condition || !outer_type) {
        continue;
      }
      if (i == 0) {
        return false;
      }
      // M6+1 admits only the single RIGHT/FULL edge over a plain
      // inner/cross first source.
      const bool m61_shape =
          select->Sources().size() == 2 && i == 1 &&
          (select->Sources()[0].join_type == JoinType::kCross ||
           select->Sources()[0].join_type == JoinType::kInner);
      if (source.join_type != JoinType::kLeft && !m61_shape) {
        return false;
      }
      if (NeedsRelationalEvaluation(source.join_condition)) {
        return false;
      }
    }
    return true;
  }();
  // Set operations fold independently planned operands, so a FROM-side
  // UNNEST is fine: each operand routes through its own statement
  // planning.  Subquery sources and LATERAL stay on the other paths.
  const bool sources_setop_safe =
      std::all_of(select->Sources().begin(), select->Sources().end(),
                  [](const SelectSource& source) {
                    return source.query == nullptr && !source.is_lateral;
                  });
  // M-union: merge same-table UNION ALL / UNION DISTINCT branches into
  // one scan before operand planning (the merged shape routes through
  // the normal single-query paths below).
  (void)MergeCompatibleUnionBranches(select.get(), ctx);
  if (!select->UnionAll().empty() && !has_value_table_operand &&
      select->WithQueries().empty() && sources_setop_safe) {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    bool has_non_positional_match = select->UnionByName();
    for (size_t i = 0;
         !has_non_positional_match && i < select->UnionAll().size(); ++i) {
      const SetOperationMatch match = select->MatchFor(i);
      if (match.by_name || match.corresponding || !match.columns.empty()) {
        has_non_positional_match = true;
      }
    }
    if (!has_non_positional_match && select->GetSetOperationTree() != nullptr) {
      for (const SetOperationMatch& match :
           select->GetSetOperationTree()->matches) {
        if (match.by_name || match.corresponding || !match.columns.empty()) {
          has_non_positional_match = true;
          break;
        }
      }
    }
    if (has_non_positional_match) {
      return emit_relational();
    }
    return ExecuteSetOperation(*select, ctx);
  }
  // Search-index predicates (SEARCH_SUBSTRING, LIKE) are read only by the
  // relational route's scan source; route them there before the grouped
  // bridge and the Cascades paths below take the statement.
  if (!force_relational_fallback_ && !for_update && !has_table_sample &&
      !select->AsStruct() && WhereUsesSearchIndex(*select, ctx)) {
    return emit_relational();
  }
  std::unordered_map<std::string, Plan> derived_plans;
  if (!force_relational_fallback_ && select->WithQueries().empty() &&
      select->UnionAll().empty() && select->GetSetOperationTree() == nullptr &&
      !has_table_sample && !for_update && database_ != nullptr) {
    for (const SelectSource& source : select->Sources()) {
      if (source.query == nullptr || source.alias.empty() ||
          !source.table.empty() || source.unnest || source.is_lateral ||
          source.sample || !source.using_columns.empty() ||
          source.from_nested_join) {
        continue;
      }
      SqlEngine derived_engine(*database_);
      derived_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      Plan inner_plan;
      auto copy = std::make_unique<SelectStatement>(*source.query);
      const Status st =
          derived_engine.BuildSelectPlan(ctx, std::move(copy), &inner_plan);
      if (!st.ok() || inner_plan == nullptr) {
        continue;
      }
      const Schema& schema = inner_plan->GetSchema();
      if (schema.ColumnCount() == 0) {
        continue;
      }
      std::unordered_set<std::string> seen_cols;
      bool schema_ok = true;
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        const std::string& cname = schema.GetColumn(i).Name().name;
        if (cname.empty() || !seen_cols.insert(AsciiToLower(cname)).second ||
            (cname.rfind("$col", 0) == 0 &&
             (i >= derived_engine.result_column_names_.size() ||
              derived_engine.result_column_names_[i] != cname))) {
          schema_ok = false;
          break;
        }
      }
      if (schema_ok) {
        derived_plans.emplace(source.alias,
                              std::make_shared<RelationRenamePlan>(
                                  std::move(inner_plan), source.alias,
                                  /*physical=*/""));
      }
    }
    if (!derived_plans.empty()) {
      clear_plan_cache_candidate();
    }
  }
  const bool sources_effectively_plain = std::all_of(
      select->Sources().begin(), select->Sources().end(),
      [&](const SelectSource& source) {
        const bool lifted_derived = source.query != nullptr &&
                                    !source.alias.empty() &&
                                    derived_plans.contains(source.alias);
        return (source.query == nullptr || lifted_derived) && !source.unnest &&
               !source.is_lateral && (!source.table.empty() || lifted_derived);
      });
  if (select->WithQueries().empty() && sources_effectively_plain) {
    if (Status group_check =
            ValidateGroupedSelectColumns(*select, ctx, &lifted, &derived_plans);
        !group_check.ok()) {
      last_error_ = group_check.GetMessage();
      return group_check;
    }
  }
  if (!force_relational_fallback_ &&
      TryEliminatePrimaryKeyGroupBy(select.get(), ctx)) {
    clear_plan_cache_candidate();
  }
  // Self-joins expose the same base relation under two aliases.
  // GROUP BY / HAVING / aggregate statements: the Cascades-optimized
  // FROM + WHERE core (join ordering, access paths, filter pushdown)
  // feeds the proven relational grouping finish pipeline (GroupByPlan).
  const auto touches_query_expression =
      [](const Expression& expression) -> bool {
    return expression && relational_detail::ContainsQuery(expression);
  };
  bool grouped_expressions_correlate =
      touches_query_expression(select->Having());
  for (const Expression& expression : select->GroupBy()) {
    grouped_expressions_correlate =
        grouped_expressions_correlate || touches_query_expression(expression);
  }
  for (const NamedExpression& item : select->SelectList()) {
    grouped_expressions_correlate = grouped_expressions_correlate ||
                                    touches_query_expression(item.expression);
  }
  {
    const bool has_grouping =
        !select->GroupBy().empty() || select->Having() ||
        std::ranges::any_of(
            select->SelectList(), [](const NamedExpression& item) {
              return relational_detail::ContainsAggregate(item.expression);
            });
    // The bridge executes multi-relation and single-relation grouped
    // queries through the Cascades core (join ordering, access paths,
    // filter pushdown), feeding the grouping finish pipeline (GroupByPlan).
    // Routing reads the post-rewrite shape: flattened/inlined inputs are
    // plain by now, while genuinely complex shapes stay relational.
    const bool simple_grouped_memo =
        select->Sources().size() == 1 && !select->GroupBy().empty() &&
        !select->Having() && select->OrderBy().empty() && !select->HasLimit() &&
        !select->Distinct() &&
        Optimizer::SupportsGrouping(select->GroupBy(), select->SelectList());
    const char* route = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
    const bool grouped_route_relational_only =
        !force_cascades_grouped_route_ && route != nullptr &&
        std::string_view(route) == "relational" &&
        !OocGroupedPipelinePressureActive(false);
    const bool single_table_grouped_pipeline =
        PipelineEngineEnabled() && !GroupedPipelineDisabled() &&
        (!grouped_route_relational_only ||
         OocGroupedPipelinePressureActive(force_cascades_grouped_route_)) &&
        select->Sources().size() == 1 && !select->GroupBy().empty() &&
        !select->AsStruct() && !select->IsGroupByAll() &&
        SingleTableSupportsDefaultGroupedPipeline(*select, ctx,
                                                  /*check_order_by=*/true);
    const bool can_decorrelate_grouped_where =
        touches_query_expression(select->WhereClause()) &&
        CanDecorrelateWhereSources(*select);
    if (!force_relational_fallback_ && !has_table_sample &&
        (select->Sources().size() > 1 || simple_grouped_memo ||
         single_table_grouped_pipeline || derived_plan_out != nullptr) &&
        has_grouping && !simple_count_star && !select->Qualify() &&
        !relational_detail::HasWindowFunctions(*select) &&
        select->WithQueries().empty() && sources_effectively_plain &&
        outer_bridge_slice &&
        // The bridge's requirement collector skips star columns; a
        // modifier star must expand through the generic path instead.
        std::ranges::none_of(select->SelectList(),
                             [](const NamedExpression& item) {
                               return item.star_modifiers != nullptr;
                             }) &&
        (!PostRewriteNeedsRelational(*select, &lifted,
                                     /*include_grouping=*/false,
                                     &derived_plans) ||
         can_decorrelate_subqueries || can_decorrelate_grouped_where) &&
        (!touches_query_expression(select->WhereClause()) ||
         can_decorrelate_grouped_where) &&
        !grouped_expressions_correlate) {
      return ExecuteGroupedSelect(*select, ctx, &lifted, &derived_plans,
                                  derived_plan_out);
    }
  }
  const bool touches_query =
      touches_query_expression(select->WhereClause()) ||
      std::ranges::any_of(select->SelectList(),
                          [&](const NamedExpression& item) {
                            return touches_query_expression(item.expression);
                          });
  const bool has_plain_cte = std::any_of(
      select->WithQueries().begin(), select->WithQueries().end(),
      [&](const auto& pair) { return !select->IsRecursiveWith(pair.first); });
  // ARRAY(SELECT ...) select items need the relational interpreter's
  // scope chain (see ContainsArrayQueryExpression); the unnest and
  // vectorized routes evaluate projections without it.  A SQL UDF whose
  // body contains a subquery needs it too: invoking the body through a
  // plain Projection would throw.
  const auto touches_relational_subquery = [](const Expression& expression) {
    return ContainsArrayQueryExpression(expression) ||
           ContainsQueryUdfCall(expression);
  };
  const bool touches_array_subquery =
      std::ranges::any_of(select->SelectList(),
                          [&](const NamedExpression& item) {
                            return touches_relational_subquery(item.expression);
                          }) ||
      std::ranges::any_of(select->OrderBy(),
                          [&](const SelectStatement::OrderByTerm& term) {
                            return touches_relational_subquery(term.expression);
                          });
  // A subquery inside the select list itself projects per-row through
  // Projection::Evaluate, which cannot run subqueries; only the
  // relational interpreter's scope chain can evaluate that shape.
  const bool select_list_touches_query =
      std::ranges::any_of(select->SelectList(),
                          [](const NamedExpression& item) {
                            return ContainsQueryExpression(item.expression);
                          }) ||
      std::ranges::any_of(select->OrderBy(),
                          [](const SelectStatement::OrderByTerm& term) {
                            return ContainsQueryExpression(term.expression);
                          });
  if ((has_unnest || has_lateral ||
       (has_recursive_cte && !has_plain_cte && !touches_query)) &&
      !unnest_join_needs_relational && !lateral_join_needs_relational &&
      !recursive_join_needs_relational && !select_list_touches_query &&
      !select->Qualify() && !select->HasDistinctOn() && !select->WithTies() &&
      !relational_detail::HasWindowFunctions(*select)) {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    StatusOr<Executor> unnest_exec = ExecuteUnnestSelect(*select, ctx);
    if (unnest_exec.HasValue()) {
      return unnest_exec;
    }
    if (unnest_exec.GetStatus() != Status::kNotImplemented) {
      std::ostringstream msg;
      msg << unnest_exec.GetStatus();
      last_error_ = msg.str();
      return unnest_exec.GetStatus();
    }
  }
  // Routing reads the post-rewrite shape (see PostRewriteNeedsRelational):
  // statements whose derived/CTE complexity the rewrites eliminated flow
  // to the cost-based planner; the optimizer's kNotImplemented fallback
  // still catches anything beyond its slices.
  if (force_relational_fallback_ ||
      (PostRewriteNeedsRelational(*select, &lifted,
                                  /*include_grouping=*/true, &derived_plans) &&
       !can_decorrelate_subqueries) ||
      select->Sources().empty() || has_unnest || has_lateral ||
      touches_array_subquery ||
      (has_recursive_cte && !has_plain_cte && !touches_query)) {
    if (simple_count_star && !force_relational_fallback_) {
      // COUNT(*) over one plain table is fully representable by the
      // Cascades single-relation path, including a covering index-only
      // scan. Let that path handle the query even if the visitor marked
      // the aggregate as relational for another reason.
    } else {
      return emit_relational();
    }
  }
  if (PostRewriteNeedsRelational(*select, &lifted,
                                 /*include_grouping=*/true, &derived_plans) &&
      !simple_count_star && !can_decorrelate_subqueries) {
    return emit_relational();
  }

  const bool multi_relation = select->Sources().size() > 1;
  const bool has_aggregate =
      std::ranges::any_of(
          select->SelectList(),
          [](const NamedExpression& item) {
            return relational_detail::ContainsAggregate(item.expression);
          }) ||
      relational_detail::ContainsAggregate(select->Having());
  if (multi_relation && has_aggregate && !has_table_sample &&
      (select->Qualify() != nullptr ||
       relational_detail::HasWindowFunctions(*select) ||
       !select->WithQueries().empty() || !sources_effectively_plain ||
       !outer_bridge_slice || has_value_table_operand || select->AsStruct() ||
       select->HasDistinctOn() || select->WithTies() ||
       grouped_expressions_correlate ||
       (touches_query_expression(select->WhereClause()) &&
        !CanDecorrelateWhereSources(*select)) ||
       std::ranges::any_of(select->SelectList(),
                           [](const NamedExpression& item) {
                             return item.star_modifiers != nullptr;
                           }) ||
       PostRewriteNeedsRelational(*select, &lifted,
                                  /*include_grouping=*/false,
                                  &derived_plans))) {
    return emit_relational();
  }

  // Post-projection ORDER BY scope: the adapter normalizes computed keys
  // and SELECT aliases to projection-output names (sort_expressions) and
  // a post-plan SortExecutor covers plans that do not enforce ordering,
  // so computed ordering no longer forces the relational path.
  QueryData query;
  // FOR UPDATE reuses the DML source contract: scans reserve a write
  // intent (and a row lock) on every row they visit, and the transaction
  // holds them until commit/abort.  Positions also have to survive the
  // projection for the plan to be accepted.
  query.require_row_position_ = for_update;
  if (for_update) {
    query.wait_for_write_intent_ =
        for_update_wait_mode_ != ForUpdateWaitMode::kNoWait;
  }
  // Stamp literals in SQL-text order before the optimizer sorts
  // conjuncts. Identical values (warehouse 1 AND district 1) would
  // otherwise be numbered by plan-tree position and bind swapped.
  SqlLiteralSlots literal_slots;
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && select->WithQueries().empty() &&
      !select->HasDistinctOn() && select->UnionAll().empty() &&
      select->GetSetOperationTree() == nullptr) {
    literal_slots.parameters = &plan_cache_parameters_;
  }
  std::vector<Expression> slotted_select;
  std::vector<size_t> slotted_select_cursor_start;
  slotted_select.reserve(select->SelectList().size());
  slotted_select_cursor_start.reserve(select->SelectList().size());
  for (const NamedExpression& item : select->SelectList()) {
    slotted_select_cursor_start.push_back(literal_slots.cursor);
    slotted_select.push_back(literal_slots.Apply(item.expression));
  }
  std::vector<Expression> slotted_joins;
  slotted_joins.reserve(select->Sources().size());
  std::vector<std::optional<TableSampleSpec>> slotted_samples;
  slotted_samples.reserve(select->Sources().size());
  for (const SelectSource& source : select->Sources()) {
    if (source.query != nullptr) {
      literal_slots.ok = false;
    }
    if (source.sample) {
      TableSampleSpec sample = *source.sample;
      sample.size = literal_slots.Apply(sample.size);
      for (Expression& partition : sample.partition_by) {
        partition = literal_slots.Apply(partition);
      }
      if (sample.repeatable_seed) {
        sample.repeatable_seed = literal_slots.Apply(*sample.repeatable_seed);
      }
      slotted_samples.emplace_back(std::move(sample));
    } else {
      slotted_samples.emplace_back(std::nullopt);
    }
    slotted_joins.push_back(literal_slots.Apply(source.join_condition));
  }
  const Expression slotted_where = literal_slots.Apply(select->WhereClause());
  const auto& group_ordinals = select->GroupByOrdinals();
  for (size_t i = 0; i < select->GroupBy().size(); ++i) {
    const size_t ord = i < group_ordinals.size() ? group_ordinals[i] : 0;
    if (ord > 0) {
      if (literal_slots.ok && literal_slots.parameters != nullptr) {
        if (literal_slots.cursor < literal_slots.parameters->size() &&
            (*literal_slots.parameters)[literal_slots.cursor].type ==
                ValueType::kInt64 &&
            std::cmp_equal((*literal_slots.parameters)[literal_slots.cursor]
                               .value.int_value,
                           ord)) {
          ++literal_slots.cursor;
        } else {
          literal_slots.ok = false;
        }
      }
      continue;
    }
    (void)literal_slots.Apply(select->GroupBy()[i]);
  }
  (void)literal_slots.Apply(select->Having());
  const Expression slotted_qualify = literal_slots.Apply(select->Qualify());
  std::vector<Expression> slotted_order;
  slotted_order.reserve(select->OrderBy().size());
  for (const auto& term : select->OrderBy()) {
    if (term.ordinal_resolved && term.resolved_ordinal > 0) {
      if (literal_slots.ok && literal_slots.parameters != nullptr) {
        if (literal_slots.cursor < literal_slots.parameters->size() &&
            (*literal_slots.parameters)[literal_slots.cursor].type ==
                ValueType::kInt64 &&
            std::cmp_equal((*literal_slots.parameters)[literal_slots.cursor]
                               .value.int_value,
                           term.resolved_ordinal) &&
            term.resolved_ordinal <= slotted_select.size()) {
          ++literal_slots.cursor;
          slotted_order.push_back(slotted_select[term.resolved_ordinal - 1]);
          continue;
        }
        literal_slots.ok = false;
      }
      slotted_order.push_back(term.expression);
      continue;
    }
    slotted_order.push_back(literal_slots.Apply(term.expression));
  }
  const bool use_sql_slots = literal_slots.Complete();
  Expression where = use_sql_slots ? slotted_where : select->WhereClause();
  std::unordered_set<std::string> seen_relations;
  {
    const uint64_t db_id = database_->CatalogInstanceId();
    std::unordered_map<std::string, std::string> cte_protos;
    for (const auto& [cte_name, cte_stmt] : select->WithQueries()) {
      if (!cte_stmt) {
        continue;
      }
      std::string proto_type =
          ExtractProtoValueTableTypeFromSelect(*cte_stmt, db_id, &cte_protos);
      if (!proto_type.empty()) {
        cte_protos[AsciiToLower(cte_name)] = std::move(proto_type);
      }
    }
    for (const SelectSource& source : select->Sources()) {
      const std::string& rel =
          source.alias.empty() ? source.table : source.alias;
      if (rel.empty()) {
        continue;
      }
      if (source.query != nullptr) {
        std::string proto_type = ExtractProtoValueTableTypeFromSelect(
            *source.query, db_id, &cte_protos);
        if (!proto_type.empty()) {
          query.proto_value_table_types_.emplace(rel, std::move(proto_type));
        }
        continue;
      }
      if (source.table.empty()) {
        continue;
      }
      const std::string table_lower = AsciiToLower(source.table);
      if (const auto it = cte_protos.find(table_lower);
          it != cte_protos.end()) {
        query.proto_value_table_types_.emplace(rel, it->second);
        query.proto_value_table_types_.emplace(table_lower, it->second);
        continue;
      }
      const std::string physical =
          ResolveSessionTempTable(db_id, source.table).value_or(source.table);
      if (const std::optional<std::string> reg =
              LookupProtoValueTable(db_id, physical);
          reg.has_value()) {
        query.proto_value_table_types_.emplace(rel, *reg);
        query.proto_value_table_types_.emplace(AsciiToLower(physical), *reg);
      }
    }
  }
  for (size_t i = 0; i < select->Sources().size(); ++i) {
    const SelectSource& source = select->Sources()[i];
    const std::string& relation =
        source.alias.empty() ? source.table : source.alias;
    if (!seen_relations.insert(AsciiToLower(relation)).second) {
      last_error_ = "duplicate FROM relation; use distinct aliases";
      return Status::kInvalidArgument;
    }
    query.from_.push_back(relation);
    if (!source.alias.empty() && source.alias != source.table) {
      query.aliases_.emplace(source.alias, source.table);
    }
    if (use_sql_slots && slotted_samples[i]) {
      query.samples_.emplace(relation, std::move(*slotted_samples[i]));
    } else if (source.sample) {
      query.samples_.emplace(relation, *source.sample);
    }
    const Expression join_condition =
        use_sql_slots ? slotted_joins[i] : source.join_condition;
    if (join_condition) {
      // M6+1: a LEFT/RIGHT/FULL ON condition rides the outer-join
      // predicate, never WHERE (ON filters before NULL padding, WHERE
      // after). Anything beyond the optimizer's outer slice was already
      // routed to the relational path; reaching it here is a programming
      // error, so fall back rather than folding it unsoundly.
      if (source.join_type == JoinType::kLeft ||
          source.join_type == JoinType::kRight ||
          source.join_type == JoinType::kFull) {
        if (i == 0) {
          return emit_relational();
        }
        QueryData::OuterJoinEdge edge;
        edge.right_index = query.from_.size() - 1;
        edge.join_kind = source.join_type == JoinType::kLeft    ? 0
                         : source.join_type == JoinType::kRight ? 1
                                                                : 2;
        edge.on_condition = join_condition;
        query.outer_joins_.push_back(std::move(edge));
      } else {
        where = where ? BinaryExpressionExp(where, BinaryOperation::kAnd,
                                            join_condition)
                      : join_condition;
      }
    }
  }
  query.where_ = where ? where : ConstantValueExp(Value(true));
  query.lifted_ctes_ = lifted;
  query.derived_plans_ = std::move(derived_plans);
  query.qualify_ = use_sql_slots ? slotted_qualify : select->Qualify();
  query.select_.reserve(select->SelectList().size());
  for (size_t item_index = 0; item_index < select->SelectList().size();
       ++item_index) {
    const NamedExpression& item = select->SelectList()[item_index];
    NamedExpression copied = item;
    if (use_sql_slots) {
      copied.expression = slotted_select[item_index];
    }
    // The SQL visitor gives an unaliased `o.key` projection the display
    // name `key`.  QueryData's ProjectionPlan interprets a non-empty name
    // as a new unqualified schema column, which would hide `o.key` from
    // the decorrelated semi/anti join key contract. Keep the expression
    // name for internal binding and let result_column_names_ provide the
    // client-facing label.
    if (copied.expression &&
        copied.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& column =
          copied.expression->AsColumnValue().GetColumnName();
      if (copied.name == column.name) {
        copied.name.clear();
      }
    }
    query.select_.push_back(std::move(copied));
  }
  // Expand "*" projections here so the visible output width is the
  // expanded width; the optimizer's internal expansion would otherwise
  // disagree with visible_columns and truncate the final projection.
  {
    std::vector<NamedExpression> expanded;
    bool has_star = false;
    std::string unknown_star_qualifier;
    for (const NamedExpression& item : query.select_) {
      Expression star_expression = item.expression;
      if (star_expression &&
          star_expression->Type() == TypeTag::kFunctionCallExp) {
        const auto& call = star_expression->AsFunctionCallExpression();
        if (call.FuncName() == "__value_table_value" &&
            call.Args().size() == 1) {
          star_expression = call.Args()[0];
        }
      }
      if (star_expression && star_expression->Type() == TypeTag::kColumnValue) {
        const ColumnName& column =
            star_expression->AsColumnValue().GetColumnName();
        if (column.name == "*") {
          if (item.star_modifiers && star_expression != item.expression) {
            // `SELECT AS VALUE * EXCEPT/REPLACE` would need the modifier
            // columns folded into a single value; reject instead of
            // spilling several columns into the value context.
            last_error_ =
                "SELECT * EXCEPT/REPLACE cannot be combined with "
                "SELECT AS VALUE";
            return Status::kInvalidArgument;
          }
          has_star = true;
          bool matched_relation = false;
          std::unordered_set<std::string> resolved_except;
          std::unordered_set<std::string> resolved_replace;
          for (const std::string& relation : query.from_) {
            const auto aliased = query.aliases_.find(relation);
            const std::string& physical =
                aliased == query.aliases_.end() ? relation : aliased->second;
            const auto sample_source = std::ranges::find_if(
                select->Sources(), [&](const SelectSource& source) {
                  return source.alias == relation;
                });
            const TableSampleSpec* sample_spec =
                sample_source != select->Sources().end() &&
                        sample_source->sample
                    ? &*sample_source->sample
                    : nullptr;
            if (!column.schema.empty() && column.schema != relation &&
                column.schema != physical) {
              continue;
            }
            // Derived subquery plans, unnested relations, and lifted CTE
            // leaves expand from their leaf schemas without catalog lookup.
            const Schema* leaf_schema = nullptr;
            if (const auto der = query.derived_plans_.find(relation);
                der != query.derived_plans_.end() && der->second != nullptr) {
              leaf_schema = &der->second->GetSchema();
            } else {
              const SelectSource* derived_source = nullptr;
              for (const SelectSource& src : select->Sources()) {
                if (src.alias == relation) {
                  derived_source = &src;
                  break;
                }
              }
              if (derived_source != nullptr &&
                  (derived_source->query != nullptr ||
                   derived_source->unnest != nullptr)) {
                matched_relation = true;
                expanded.push_back(item);
                continue;
              }
              const auto cell = lifted.cells.find(relation);
              if (cell != lifted.cells.end() && cell->second != nullptr) {
                leaf_schema = &cell->second->schema;
              } else {
                const auto rec = lifted.recursive.find(relation);
                if (rec != lifted.recursive.end()) {
                  leaf_schema = &rec->second.output_schema;
                }
              }
            }
            if (leaf_schema != nullptr) {
              matched_relation = true;
              const Schema& source_schema = *leaf_schema;
              if (item.star_modifiers) {
                ExpandStarWithModifiers(item, relation, source_schema,
                                        &expanded, &resolved_except,
                                        &resolved_replace);
                continue;
              }
              for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
                expanded.emplace_back(ColumnName(
                    relation, source_schema.GetColumn(i).Name().name));
              }
              if (sample_spec != nullptr && sample_spec->with_weight) {
                expanded.emplace_back(
                    sample_spec->weight_alias,
                    ColumnValueExp(
                        ColumnName(relation, sample_spec->weight_alias)));
              }
              continue;
            }
            StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
            if (!found.HasValue()) {
              continue;
            }
            matched_relation = true;
            const Schema& source_schema = found.Value()->GetSchema();
            const std::vector<ProtoFieldSchema>* expand_proto_fields = nullptr;
            if (source_schema.ColumnCount() == 1) {
              std::string proto_type;
              if (const auto it = query.proto_value_table_types_.find(relation);
                  it != query.proto_value_table_types_.end()) {
                proto_type = it->second;
              } else if (const auto phys_it =
                             query.proto_value_table_types_.find(
                                 AsciiToLower(physical));
                         phys_it != query.proto_value_table_types_.end()) {
                proto_type = phys_it->second;
              } else if (const std::optional<std::string> reg =
                             LookupProtoValueTable(
                                 database_->CatalogInstanceId(), physical);
                         reg.has_value()) {
                proto_type = *reg;
              }
              if (!proto_type.empty()) {
                const std::vector<ProtoFieldSchema>* candidate =
                    FindProtoMessageFields(proto_type);
                if (candidate != nullptr && !candidate->empty() &&
                    std::ranges::none_of(*candidate,
                                         &ProtoFieldSchema::is_message)) {
                  expand_proto_fields = candidate;
                }
              }
            }
            if (expand_proto_fields != nullptr) {
              if (item.star_modifiers) {
                last_error_ =
                    "SELECT * EXCEPT/REPLACE over this table is not "
                    "supported";
                return Status::kInvalidArgument;
              }
              const ColumnName base(relation,
                                    source_schema.GetColumn(0).Name().name);
              for (const ProtoFieldSchema& field : *expand_proto_fields) {
                expanded.emplace_back(
                    field.name,
                    FunctionCallExp(
                        "__get_field_safe",
                        {ColumnValueExp(base),
                         ConstantValueExp(Value(std::string(field.name)))}));
              }
              if (sample_spec != nullptr && sample_spec->with_weight) {
                expanded.emplace_back(
                    sample_spec->weight_alias,
                    ColumnValueExp(
                        ColumnName(relation, sample_spec->weight_alias)));
              }
              continue;
            }
            if (item.star_modifiers) {
              ExpandStarWithModifiers(item, relation, source_schema, &expanded,
                                      &resolved_except, &resolved_replace);
            } else {
              for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
                expanded.emplace_back(ColumnName(
                    relation, source_schema.GetColumn(i).Name().name));
              }
            }
            if (sample_spec != nullptr && sample_spec->with_weight) {
              expanded.emplace_back(sample_spec->weight_alias,
                                    ColumnValueExp(ColumnName(
                                        relation, sample_spec->weight_alias)));
            }
          }
          // Modifier names that matched no FROM relation would silently
          // keep (REPLACE) or drop their effect (EXCEPT); reject them
          // like unknown columns.
          if (item.star_modifiers &&
              (resolved_except.size() !=
                   item.star_modifiers->except_columns.size() ||
               resolved_replace.size() !=
                   item.star_modifiers->replace_items.size())) {
            last_error_ =
                "star modifier column not present in any FROM "
                "relation";
            return Status::kInvalidArgument;
          }
          // A qualified star that matches no FROM relation would
          // otherwise silently disappear from the select list; reject it
          // like an unknown column instead.
          if (!column.schema.empty() && !matched_relation &&
              unknown_star_qualifier.empty()) {
            unknown_star_qualifier = column.schema;
          }
          continue;
        }
      }
      expanded.push_back(item);
    }
    if (!unknown_star_qualifier.empty()) {
      last_error_ =
          "unknown relation in select list: " + unknown_star_qualifier;
      return StatusError(StatusCode::kNotExists, last_error_);
    }
    if (has_star && !expanded.empty()) {
      query.select_ = std::move(expanded);
      result_column_names_.clear();
      if (has_table_sample) {
        result_column_types_.clear();
        result_columns_.clear();
      }
      result_column_names_.reserve(query.select_.size());
      for (const NamedExpression& item : query.select_) {
        if (!item.name.empty()) {
          result_column_names_.push_back(item.name);
        } else if (item.expression &&
                   item.expression->Type() == TypeTag::kColumnValue) {
          result_column_names_.push_back(
              item.expression->AsColumnValue().GetColumnName().name);
        } else {
          result_column_names_.push_back(
              item.expression ? item.expression->ToString() : "?");
        }
      }
    }
  }
  // GoogleSQL: a bare integer ORDER BY item is a SELECT-list ordinal.
  // The AST visitor defers it when the select list still contained an
  // unexpanded star; the list is expanded into query.select_ by now.
  // Rewrite the statement's terms in place so every downstream consumer
  // (required ordering, post-plan sort, safety-net sort) sees the
  // resolved output column instead of a constant that sorts identically
  // on every row.
  std::vector<bool> resolved_ordinal_here(select->OrderBy().size(), false);
  if (!select->OrderBy().empty()) {
    auto resolved_orders = select->OrderBy();
    bool orders_changed = false;
    for (size_t i = 0; i < resolved_orders.size(); ++i) {
      SelectStatement::OrderByTerm& order = resolved_orders[i];
      if (order.ordinal_resolved) {
        continue;
      }
      const Expression& expression = order.expression;
      if (dynamic_cast<const ParameterSlot*>(expression.get()) != nullptr) {
        continue;
      }
      // `-1` parses as UnaryExp(kMinus, 1) rather than a ConstantValue, so
      // recognize the constant unary form as an ordinal too and reject it
      // instead of leaving a no-op sort key.
      const std::optional<int64_t> ordinal_value =
          ConstantIntegerOrdinal(expression);
      if (!ordinal_value.has_value()) {
        if (const std::optional<CollatedOrdinal> collated =
                AsCollatedOrdinal(expression);
            collated.has_value()) {
          if (collated->ordinal < 1 ||
              static_cast<size_t>(collated->ordinal) > query.select_.size()) {
            last_error_ = "ORDER BY ordinal out of range";
            return Status::kInvalidArgument;
          }
          const Expression& target =
              query.select_[static_cast<size_t>(collated->ordinal - 1)]
                  .expression;
          if (target && (target->Type() != TypeTag::kColumnValue ||
                         target->AsColumnValue().GetColumnName().name != "*")) {
            order.expression = ApplyCollationSpec(target, collated->spec);
            order.ordinal_resolved = true;
            resolved_ordinal_here[i] = true;
            orders_changed = true;
          }
        }
        continue;
      }
      if (*ordinal_value < 1) {
        // A bare constant ordinal here would survive as a no-op sort key;
        // the visitor/relational paths reject it, so do the same here.
        last_error_ = "ORDER BY ordinal out of range";
        return Status::kInvalidArgument;
      }
      const auto ordinal = static_cast<size_t>(*ordinal_value);
      const Expression& target = ordinal <= query.select_.size()
                                     ? query.select_[ordinal - 1].expression
                                     : nullptr;
      // A star cannot expand here (single-source shapes expand above;
      // anything else stays unsupported), so leave the constant for the
      // per-term check below to report.
      if (!target || (target->Type() == TypeTag::kColumnValue &&
                      target->AsColumnValue().GetColumnName().name == "*")) {
        continue;
      }
      order.expression = target;
      order.ordinal_resolved = true;
      resolved_ordinal_here[i] = true;
      orders_changed = true;
    }
    if (orders_changed) {
      select->SetOrderBy(std::move(resolved_orders));
    }
  }
  const size_t visible_columns = query.select_.size();
  std::vector<Expression> sort_expressions;
  std::vector<bool> sort_ascending;
  bool order_needs_projection_binding = false;
  sort_expressions.reserve(select->OrderBy().size());
  for (size_t i = 0; i < select->OrderBy().size(); ++i) {
    auto order = select->OrderBy()[i];
    if (use_sql_slots && !resolved_ordinal_here[i]) {
      order.expression = slotted_order[i];
    }
    if (!order.expression) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ORDER BY item requires an expression");
    }
    // GoogleSQL: a bare integer ORDER BY item is a SELECT-list ordinal.
    // The AST visitor defers it when the select list still contained an
    // unexpanded star; the list is expanded here, so swap the constant
    // for the ordinal's source expression and let the normal binding
    // below handle aliases and output naming.
    if (!order.ordinal_resolved) {
      if (const std::optional<int64_t> ordinal_value =
              ConstantIntegerOrdinal(order.expression);
          ordinal_value.has_value() && *ordinal_value >= 1) {
        const auto ordinal = static_cast<size_t>(*ordinal_value);
        if (ordinal > query.select_.size() ||
            !query.select_[ordinal - 1].expression) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        // A COLLATE clause on the ordinal applies to the SELECT-list item
        // it names, so it must survive the substitution.
        order.expression = ReapplyCollation(
            query.select_[ordinal - 1].expression, order.expression);
        order.ordinal_resolved = true;
      } else if (const std::optional<CollatedOrdinal> collated =
                     AsCollatedOrdinal(order.expression);
                 collated.has_value()) {
        // `ORDER BY 1 COLLATE 'und:ci'`: the ordinal is a constant wrapped in
        // the collator, so it never looks like an ordinal above. Resolving
        // it here keeps the clause on the SELECT-list item it names —
        // leaving the constant in place would sort on a value every row
        // shares and silently order nothing. An out-of-range collated
        // ordinal gets the same error as the bare-integer form; without
        // this check it degrades to a constant sort key on routes that
        // never reach ApplyOrderBy's own ordinal validation.
        const bool in_range =
            collated->ordinal >= 1 &&
            static_cast<size_t>(collated->ordinal) <= query.select_.size() &&
            query.select_[static_cast<size_t>(collated->ordinal - 1)]
                .expression;
        if (!in_range) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        order.expression = ApplyCollationSpec(
            query.select_[static_cast<size_t>(collated->ordinal - 1)]
                .expression,
            collated->spec);
        order.ordinal_resolved = true;
      }
    }
    order_needs_projection_binding =
        order_needs_projection_binding ||
        order.expression->Type() != TypeTag::kColumnValue;
    query.order_expressions_.push_back(order.expression);
    query.order_ascending_.push_back(order.ascending);
    auto selected = std::ranges::find_if(query.select_, [&](const auto& item) {
      if (item.expression->ToString() == order.expression->ToString()) {
        return true;
      }
      if (order.expression->Type() != TypeTag::kColumnValue ||
          item.name.empty()) {
        return false;
      }
      const ColumnName& order_name =
          order.expression->AsColumnValue().GetColumnName();
      return order_name.schema.empty() &&
             IdentifierEquals(item.name, order_name.name);
    });
    if (selected != query.select_.end()) {
      // Client labels were captured before physical planning. Give a
      // duplicated output name a unique internal binding so ordering the
      // second projection cannot resolve to the first one.
      if (!selected->name.empty() &&
          std::ranges::count_if(query.select_, [&](const auto& item) {
            return IdentifierEquals(item.name, selected->name);
          }) > 1) {
        selected->name = "$sort" + std::to_string(std::distance(
                                       query.select_.begin(), selected));
      }
      // Keep the optimizer's required ordering in terms of the selected
      // expression itself.  A bare ORDER BY alias is an output-schema
      // name, not an input column, and retaining it here would make the
      // lower projection attempt to resolve a column that does not exist
      // in its child schema.
      if (order.expression->Type() == TypeTag::kColumnValue &&
          order.expression->AsColumnValue().GetColumnName().schema.empty() &&
          selected->expression->ToString() != order.expression->ToString()) {
        query.order_expressions_.back() = selected->expression;
        // The logical key and the sort key now name different things
        // (source expression vs output column); bind both to the
        // projection output so the post-plan ordering check compares
        // like with like instead of stacking a second sort.
        order_needs_projection_binding = true;
      }
      // Sorting consumes the plan OUTPUT, whose columns are named by the
      // select list; normalize the key to that name so qualifiers
      // (table aliases) cannot break resolution after projection.
      if (!selected->name.empty()) {
        sort_expressions.push_back(ColumnValueExp(ColumnName(selected->name)));
        // An earlier ORDER BY term may have introduced this hidden output.
        // Repeated computed keys must use the same binding in the memo.
        if (std::distance(query.select_.begin(), selected) >=
            static_cast<ptrdiff_t>(visible_columns)) {
          query.order_expressions_.back() = sort_expressions.back();
        }
        // The sort key is the output column, so the logical ordering
        // must be checked against the same name: leaving the source
        // expression here makes the post-plan IsOrderedBy comparison
        // fail and stack a second sort above one the plan already
        // declared.
        order_needs_projection_binding = true;
      } else if (selected->expression &&
                 selected->expression->Type() != TypeTag::kColumnValue) {
        // An unnamed computed projection has no output name to bind: the
        // source form would evaluate against output rows that no longer
        // expose the source columns. Name the projection output
        // deterministically (client labels were captured before this
        // runs, and the trim below is positional) so every layer keys on
        // the output column instead; the plan side resolves it through
        // the same name.
        const std::string sort_name =
            "$sort" +
            std::to_string(std::distance(query.select_.begin(), selected));
        selected->name = sort_name;
        sort_expressions.push_back(ColumnValueExp(ColumnName(sort_name)));
        order_needs_projection_binding = true;
      } else {
        sort_expressions.push_back(order.expression);
      }
    } else {
      const std::string hidden_name = "$order" + std::to_string(i);
      query.select_.emplace_back(hidden_name, order.expression);
      // ORDER BY a non-selected input is evaluated through this hidden
      // projection column. Keep the logical ordering key on that output
      // name so a pushed-down TopN never resolves against a child that
      // intentionally does not expose the source column.
      query.order_expressions_.back() = ColumnValueExp(hidden_name);
      sort_expressions.push_back(ColumnValueExp(hidden_name));
    }
    sort_ascending.push_back(order.ascending);
    query.order_nulls_first_.push_back(order.nulls_first);
  }
  // ORDER BY keys are kept in SOURCE-column form for the plan's own
  // SortPlan/TopN. But when a key is a bare SELECT-list ALIAS (e.g.
  // `ORDER BY other_id` where other_id is `p2.id AS other_id`), the plan
  // builds its ordering around the projected output name and pushes that
  // Sort BELOW the projection that produces it, so the alias column is not
  // yet resolvable. In that case drop the plan-side ordering entirely and
  // let the post-plan SortExecutor below apply `sort_expressions` over the
  // plan OUTPUT schema. Computed keys (`a * b`) keep their plan-side
  // ordering so a TopN can still be pushed down.
  const bool order_by_output_alias = std::ranges::any_of(
      select->OrderBy(), [&](const SelectStatement::OrderByTerm& term) {
        if (!term.expression ||
            term.expression->Type() != TypeTag::kColumnValue ||
            !term.expression->AsColumnValue().GetColumnName().schema.empty()) {
          return false;
        }
        return std::ranges::any_of(
            select->SelectList(), [&](const NamedExpression& item) {
              return !item.name.empty() && item.expression &&
                     item.expression->ToString() !=
                         term.expression->ToString() &&
                     IdentifierEquals(
                         item.name,
                         term.expression->AsColumnValue().GetColumnName().name);
            });
      });
  if (order_by_output_alias) {
    query.order_expressions_.clear();
    query.order_ascending_.clear();
    query.order_nulls_first_.clear();
    order_needs_projection_binding = true;
  } else if (order_needs_projection_binding) {
    query.order_ascending_ = sort_ascending;
  }
  // Let the memo compare hash, sort and index-skip DISTINCT over the
  // visible projection. Hidden ORDER BY columns still use the finishing
  // path below because they are not part of the duplicate key.
  query.distinct_ =
      select->Distinct() && visible_columns == query.select_.size();
  // DISTINCT must see every row before truncation, so the optimizer is
  // not told about LIMIT here; Distinct -> Sort -> Limit stays in this
  // order above an untruncated plan (D6 soundness).
  // The alias-ordered shape needs the identical treatment for the identical
  // reason: order_by_output_alias above drops the optimizer's ordering and
  // leaves the post-plan SortExecutor to order the projection output (see
  // LowerSelectPlanExecutor). A LIMIT the optimizer can still see then
  // folds a bare kLimit directly onto the scan (`limit` implementation
  // rule), truncating the input before the sort ever reads it: `SELECT
  // x+1 AS y, z FROM t ORDER BY y LIMIT 3` answered from the first three
  // rows of t instead of its smallest three (SortExecutor only ordered the
  // already-truncated rows). Hiding the LIMIT keeps the tail's Sort ->
  // Limit order sound.
  const bool hide_limit_from_optimizer =
      select->Distinct() || order_by_output_alias;
  query.limit_count_ = hide_limit_from_optimizer ? 0 : select->Limit();
  query.limit_offset_ = hide_limit_from_optimizer ? 0 : select->Offset();
  Status rewrite_status = query.Rewrite(ctx);
  if (rewrite_status == Status::kAmbiguousQuery) {
    last_error_ = query.ambiguous_column_.empty()
                      ? "ambiguous column reference"
                      : "ambiguous column " + query.ambiguous_column_;
    return rewrite_status;
  }
  RETURN_IF_FAIL(rewrite_status);
  // Sampled before optimizing as well as before storing: a clustered index
  // order is a revocable proof, so a plan that may have elided a sort (or
  // folded a LIMIT / an incremental sort) on it must not outlive the
  // statement in the compiled-plan cache.
  const bool clustered_order_before = AnyResolvedTableHasClusteredOrder(ctx);
  OptimizerOptions opt_options = OptimizerOptions::Default();
  opt_options.allow_snapshot_proof_scans = allow_snapshot_proof_scans_;
  StatusOr<Plan> plan_or = Optimizer::Optimize(query, ctx, opt_options);
  if (!plan_or.HasValue()) {
    WarnOnUnexpectedOptimizerFailure(plan_or.GetStatus(),
                                     "Optimizer::Optimize");
    return emit_relational(FormatOptimizerFallbackReason("Optimizer::Optimize",
                                                         plan_or.GetStatus()));
  }
  Plan plan = std::move(plan_or.Value());
  const bool needs_distinct =
      select->Distinct() &&
      !ProjectionContainsUniqueKey(plan, query.select_, visible_columns) &&
      !plan->EnforcesDistinct();
  if (derived_plan_out != nullptr) {
    if ((select->WithTies() && (select->HasLimit() || select->Offset() != 0)) ||
        (needs_distinct && visible_columns != query.select_.size())) {
      return Status::kNotImplemented;
    }
    Plan result = std::move(plan);
    if (needs_distinct) {
      result = std::make_shared<DistinctPlan>(std::move(result));
    }
    const std::vector<Expression>& ordering_keys =
        order_needs_projection_binding ? sort_expressions
                                       : query.order_expressions_;
    if (!select->OrderBy().empty() &&
        !result->IsOrderedBy(ordering_keys, query.order_ascending_,
                             query.order_nulls_first_)) {
      std::vector<SortKey> keys;
      keys.reserve(select->OrderBy().size());
      for (size_t i = 0; i < select->OrderBy().size(); ++i) {
        keys.push_back(SortKey{
            .expression = sort_expressions[i],
            .ascending = static_cast<bool>(sort_ascending[i]),
            .nulls_first = select->OrderBy()[i].nulls_first,
            .collation = CollationOfExpression(sort_expressions[i]),
        });
      }
      result = std::make_shared<SortPlan>(std::move(result), std::move(keys));
    }
    if ((select->HasLimit() || select->Offset() != 0) &&
        !result->EnforcesLimit(select->Limit(), select->Offset())) {
      result = std::make_shared<LimitPlan>(std::move(result), select->Limit(),
                                           select->Offset());
    }
    if (visible_columns != query.select_.size()) {
      std::vector<NamedExpression> visible;
      visible.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        visible.emplace_back(result->GetSchema().GetColumn(i).Name());
      }
      result = std::make_shared<ProjectionPlan>(std::move(result),
                                                std::move(visible));
    }
    *derived_plan_out = std::move(result);
    return Executor{};
  }
  Executor executor;
  bool skip_scan = false;
  if (needs_distinct) {
    Plan scan_plan = plan;
    std::vector<NamedExpression> distinct_items;
    while (true) {
      const auto* projection = dynamic_cast<const ProjectionPlan*>(&*scan_plan);
      if (projection == nullptr) {
        break;
      }
      distinct_items = projection->Columns();
      scan_plan = projection->GetSource();
    }
    if (distinct_items.empty()) {
      distinct_items = select->SelectList();
    }
    const auto* index_only =
        dynamic_cast<const IndexOnlyScanPlan*>(&*scan_plan);
    const Table* scan_table =
        index_only != nullptr ? index_only->ScanSource() : nullptr;
    if (index_only != nullptr && scan_table != nullptr &&
        !index_only->GetIndex().RetainsDeletedEntries() &&
        !ctx.txn_.IndexKeysMayBeStale(index_only->GetIndex().Root()) &&
        index_only->GetIndex().sc_.key_.size() == 1 &&
        index_only->BeginKey().empty() && index_only->EndKey().empty() &&
        distinct_items.size() == 1 && distinct_items[0].expression &&
        distinct_items[0].expression->Type() == TypeTag::kColumnValue) {
      const ColumnName distinct_column =
          distinct_items[0].expression->AsColumnValue().GetColumnName();
      const int offset = scan_table->GetSchema().Offset(distinct_column);
      if (offset >= 0 && index_only->GetIndex().sc_.key_.front() ==
                             static_cast<slot_t>(offset)) {
        // IndexOnlyScanPlan carries no projection of its own; synthesize the
        // distinct key as the skip-scan output item.
        std::vector<NamedExpression> select_items;
        select_items.emplace_back(distinct_column.name,
                                  ColumnValueExp(distinct_column));
        Executor skip_scan_executor = std::make_shared<SkipScanDistinct>(
            ctx.txn_, *scan_table, index_only->GetIndex(), std::vector<Value>{},
            std::vector<Value>{}, index_only->IsAscending(),
            ConstantValueExp(Value(true)), scan_table->GetSchema(), 0);
        executor = std::make_shared<Projection>(std::move(select_items),
                                                scan_table->GetSchema(),
                                                std::move(skip_scan_executor));
        skip_scan = true;
      }
    }
  }
  const std::vector<Expression>& ordering_keys = order_needs_projection_binding
                                                     ? sort_expressions
                                                     : query.order_expressions_;
  std::vector<OocSortSink::KeySpec> post_sort_keys;
  post_sort_keys.reserve(select->OrderBy().size());
  for (size_t i = 0; i < select->OrderBy().size(); ++i) {
    post_sort_keys.push_back(OocSortSink::KeySpec{
        .expression = sort_expressions[i],
        .ascending = static_cast<bool>(sort_ascending[i]),
        .nulls_first = select->OrderBy()[i].nulls_first,
        .collation = CollationOfExpression(sort_expressions[i]),
    });
  }
  if (skip_scan) {
    if (!select->OrderBy().empty() &&
        !plan->IsOrderedBy(ordering_keys, query.order_ascending_,
                           query.order_nulls_first_)) {
      std::vector<SortExecutor::Key> keys;
      keys.reserve(select->OrderBy().size());
      for (size_t i = 0; i < select->OrderBy().size(); ++i) {
        keys.push_back({sort_expressions[i], sort_ascending[i],
                        select->OrderBy()[i].nulls_first});
      }
      executor = std::make_shared<SortExecutor>(
          std::move(executor), plan->GetSchema(), std::move(keys));
    }
    if ((select->HasLimit() || select->Offset() != 0) &&
        !plan->EnforcesLimit(select->Limit(), select->Offset())) {
      executor = std::make_shared<LimitExecutor>(
          std::move(executor), select->Limit(), select->Offset());
    }
    if (visible_columns != query.select_.size()) {
      std::vector<NamedExpression> visible;
      visible.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        visible.emplace_back(plan->GetSchema().GetColumn(i).Name());
      }
      executor = std::make_shared<Projection>(
          std::move(visible), plan->GetSchema(), std::move(executor));
    }
  } else {
    StatusOr<Executor> pipe_or = LowerSelectPlanExecutor(
        plan, ctx, needs_distinct, ordering_keys, query.order_ascending_,
        query.order_nulls_first_, post_sort_keys, select->HasLimit(),
        select->Limit(), select->Offset(), select->WithTies(), visible_columns,
        query.select_.size(), /*keep_plan_explain_text=*/false,
        capture_pipeline_explain_, MakeSubqueryExecutor());
    RETURN_IF_FAIL(pipe_or.GetStatus());
    executor = pipe_or.MoveValue();
  }
  result_column_types_ = SchemaColumnTypes(plan->GetSchema());
  result_columns_ = SchemaColumns(plan->GetSchema());
  if (result_column_types_.size() > visible_columns) {
    result_column_types_.resize(visible_columns);
  }
  if (result_columns_.size() > visible_columns) {
    result_columns_.resize(visible_columns);
  }
  if (result_column_types_.size() == result_column_names_.size()) {
    for (size_t column = 0; column < result_column_types_.size(); ++column) {
      if (result_column_types_[column] == ValueType::kNull) {
        // Keep the declaration even if the optimizer folded CAST(NULL)
        // or a failing SAFE_CAST to an untyped NULL.
        result_column_types_[column] = declared_cast_type(column);
      }
      if (result_column_names_.size() == select->SelectList().size() &&
          column < result_columns_.size() &&
          !result_columns_[column].IsVector()) {
        if (const std::optional<uint16_t> dim = ExtractCastVectorDimension(
                select->SelectList()[column].expression);
            dim.has_value()) {
          result_column_types_[column] = ValueType::kBytes;
          result_columns_[column].SetType(ValueType::kBytes);
          result_columns_[column].SetVectorDimension(*dim);
        }
      }
    }
  }
  // Compiled-plan fill: capture the compiled plan plus the executor-shape
  // metadata so identical-parameter repeats skip parse/bind/rewrite/
  // optimize entirely. Only optimizer-route statements reach this point.
  if (!plan_cache_fingerprint_.empty() && !multi_relation &&
      query.derived_plans_.empty() && !clustered_order_before &&
      !AnyResolvedTableHasClusteredOrder(ctx)) {
    auto shape = std::make_shared<CompiledPlan::SelectShape>();
    shape->column_names = result_column_names_;
    if (slotted_select.size() == select->SelectList().size()) {
      std::vector<Expression> name_exprs(result_column_names_.size());
      bool any_parametric = false;
      for (size_t i = 0; i < result_column_select_index.size() &&
                         i < result_column_names_.size();
           ++i) {
        if (result_column_select_index[i].has_value()) {
          const size_t idx = *result_column_select_index[i];
          if (idx < slotted_select.size() && slotted_select[idx] &&
              ContainsParameterSlot(slotted_select[idx])) {
            Expression candidate;
            if (i < raw_column_name_expressions.size() &&
                raw_column_name_expressions[i] &&
                idx < slotted_select_cursor_start.size()) {
              size_t cursor = slotted_select_cursor_start[idx];
              bool ok = true;
              candidate =
                  SlotizeLiterals(raw_column_name_expressions[i], &cursor, &ok,
                                  &plan_cache_parameters_, nullptr);
              if (!ok || !ContainsParameterSlot(candidate)) {
                candidate.reset();
              }
            }
            if (!candidate) {
              candidate = slotted_select[idx];
            }
            name_exprs[i] = std::move(candidate);
            any_parametric = true;
          }
        }
      }
      if (any_parametric) {
        shape->column_name_expressions = std::move(name_exprs);
      }
    }
    shape->column_types = result_column_types_;
    shape->columns = result_columns_;
    // The ordering must be captured from the values the executor tail was
    // actually built from (`ordering_keys`, the same reference
    // LowerSelectPlanExecutor received above), not from the optimizer's
    // logical keys. For `ORDER BY <SELECT-list alias>` those were cleared
    // because the sort is delegated to the post-plan SortExecutor over the
    // projection output; an empty key vector makes the replay's
    // `need_sort = !order_expressions.empty() && ...` false, so the cached
    // plan silently answered in scan order. The projection-bound keys plus
    // their directions and NULLS placement reproduce the first execution.
    shape->order_expressions = ordering_keys;
    if (order_by_output_alias) {
      shape->order_ascending = sort_ascending;
      shape->order_nulls_first.clear();
      shape->order_nulls_first.reserve(select->OrderBy().size());
      for (const SelectStatement::OrderByTerm& term : select->OrderBy()) {
        shape->order_nulls_first.push_back(term.nulls_first);
      }
    } else {
      shape->order_ascending = query.order_ascending_;
      shape->order_nulls_first = query.order_nulls_first_;
    }
    shape->sort_keys.reserve(sort_expressions.size());
    for (size_t i = 0; i < sort_expressions.size(); ++i) {
      shape->sort_keys.emplace_back(sort_expressions[i],
                                    static_cast<bool>(sort_ascending[i]));
    }
    shape->distinct = needs_distinct;
    shape->has_limit = select->HasLimit();
    shape->with_ties = select->WithTies();
    shape->limit = select->Limit();
    shape->offset = select->Offset();
    shape->visible_columns = visible_columns;
    shape->final_select_size = query.select_.size();
    auto compiled = std::make_shared<CompiledPlan>();
    compiled->kind = CompiledPlan::Kind::kSelect;
    compiled->database = database_;
    compiled->epoch = database_->SchemaEpoch();
    const bool snapshot_current =
        ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp();
    if (!snapshot_current) {
      return WithPlanExplain(std::move(executor), std::move(plan));
    }
    compiled->opt_bits = CurrentPlanOptToggleBits();
    compiled->parameters = plan_cache_parameters_;
    if (!dml_fold_applied_) {
      compiled->parameter_slots =
          InstallPlanSlots(plan, plan_cache_parameters_);
      if (!compiled->parameter_slots.empty() &&
          !shape->column_name_expressions.empty()) {
        for (Expression& expr : shape->column_name_expressions) {
          if (expr) {
            (void)CollectParameterSlots(&expr, &compiled->parameter_slots);
          }
        }
      }
    }
    compiled->plan = plan;
    // The plan tree borrows fill-time Tables (and their indexes) that only
    // this transaction context owns; pin them so cache hits after this
    // transaction ends do not replay freed memory.
    compiled->retained_tables.reserve(ctx.tables_.size());
    for (const auto& entry : ctx.tables_) {
      compiled->retained_tables.push_back(entry.second);
    }
    compiled->retained_stats.reserve(ctx.stats_.size());
    for (const auto& entry : ctx.stats_) {
      compiled->retained_stats.push_back(entry.second);
    }
    compiled->select_shape = std::move(shape);
    // SQL requests can land on different workers. Immutable bounded
    // column reads do not need eight independent cold optimizations.
    // Bound slots stay thread-local; LIMIT/OFFSET literals remain in the
    // fingerprint, and any expression parameters must match exactly.
    const auto bare_column = [](const Expression& expression) {
      return expression && expression->Type() == TypeTag::kColumnValue;
    };
    if (!dml_fold_applied_ && !query.require_row_position_ &&
        select->Sources().size() == 1 && plan->ScanSource() != nullptr &&
        plan->ScanSource()->GetSchema().Name() == select->Sources()[0].table &&
        !select->Sources()[0].query && !select->Sources()[0].unnest &&
        !select->Sources()[0].sample && !select->Sources()[0].join_condition &&
        !select->AsStruct() && !select->Distinct() &&
        !select->HasDistinctOn() && !select->WithTies() &&
        !select->ForUpdate() && select->WithQueries().empty() &&
        select->GroupBy().empty() && !select->Having() && !select->Qualify() &&
        std::ranges::all_of(select->SelectList(),
                            [&](const NamedExpression& item) {
                              return bare_column(item.expression);
                            }) &&
        compiled->parameter_slots.empty() && !plan->ContainsParameterSlots() &&
        select->HasLimit() && !query.order_expressions_.empty() &&
        query.grouping_keys_.empty() &&
        (!query.where_ ||
         (query.where_->Type() == TypeTag::kConstantValue &&
          query.where_->AsConstantValue().GetValue().Truthy())) &&
        std::ranges::all_of(query.order_expressions_, bare_column) &&
        std::ranges::all_of(query.select_, [&](const NamedExpression& item) {
          return bare_column(item.expression);
        })) {
      compiled->immutable_exact_read = true;
      StoreCompiledPlan(plan_cache_fingerprint_, compiled);
    }
    // Literal-free scalar aggregates have no binding state either. Each
    // replay still emits fresh executors and reads the current snapshot;
    // only the immutable plan is shared, never an aggregate result.
    const auto scalar_read_expression =
        [&](auto&& self, const Expression& expression) -> bool {
      if (!expression) {
        return true;
      }
      switch (expression->Type()) {
        case TypeTag::kColumnValue:
        case TypeTag::kConstantValue:
        case TypeTag::kBinaryExp:
        case TypeTag::kUnaryExp:
          break;
        case TypeTag::kAggregateExp: {
          const auto& aggregate = expression->AsAggregateExpression();
          if (aggregate.HasWhereFilter() || aggregate.NeedsGroupContext() ||
              aggregate.HasInnerGroupBy()) {
            return false;
          }
          const auto kind = aggregate.GetType();
          if (kind != AggregationType::kCount &&
              kind != AggregationType::kSum && kind != AggregationType::kMin &&
              kind != AggregationType::kMax && kind != AggregationType::kAvg) {
            return false;
          }
          break;
        }
        default:
          return false;
      }
      return std::ranges::all_of(
          ExpressionChildren(expression),
          [&](const Expression& child) { return self(self, child); });
    };
    if (!compiled->immutable_exact_read && has_aggregate &&
        !dml_fold_applied_ && !query.require_row_position_ &&
        compiled->parameters.empty() && compiled->parameter_slots.empty() &&
        !plan->ContainsParameterSlots() && select->Sources().size() == 1 &&
        plan->ScanSource() != nullptr &&
        plan->ScanSource()->GetSchema().Name() == select->Sources()[0].table &&
        !select->Sources()[0].query && !select->Sources()[0].unnest &&
        !select->Sources()[0].sample && !select->Sources()[0].join_condition &&
        !select->AsStruct() && !select->Distinct() &&
        !select->HasDistinctOn() && !select->WithTies() &&
        !select->ForUpdate() && select->WithQueries().empty() &&
        select->GroupBy().empty() && !select->Having() && !select->Qualify() &&
        !select->HasLimit() && select->Offset() == 0 &&
        query.order_expressions_.empty() &&
        (!query.where_ ||
         (query.where_->Type() == TypeTag::kConstantValue &&
          query.where_->AsConstantValue().GetValue().Truthy())) &&
        std::ranges::all_of(select->SelectList(),
                            [&](const NamedExpression& item) {
                              return scalar_read_expression(
                                  scalar_read_expression, item.expression);
                            })) {
      compiled->immutable_exact_read = true;
      StoreCompiledPlan(plan_cache_fingerprint_, compiled);
    }
    if (!compiled->parameter_slots.empty()) {
      executor = RetainCompiledPlan(std::move(executor), compiled);
    }
    StoreThreadCompiledPlan(plan_cache_fingerprint_, std::move(compiled));
  }
  return WithPlanExplain(std::move(executor), std::move(plan));
}

std::optional<Executor> SqlEngine::ServeFromPlanCache(
    TransactionContext& ctx, const std::string& fingerprint,
    const std::vector<Value>& parameters, bool require_immutable_exact_read) {
  if (HasSessionLocalDefinitions() || IsVolatileSpecializedPlan(fingerprint)) {
    return std::nullopt;
  }
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  bool from_global_cache = false;
  CompiledPlanPtr compiled = FindThreadCompiledPlan(
      fingerprint, database_, database_->SchemaEpoch(), opt_bits);
  if (!compiled) {
    compiled = PreparedPlanCache::Instance().Find(
        fingerprint, database_, database_->SchemaEpoch(), opt_bits);
    from_global_cache = (compiled != nullptr);
  }
  if (!compiled) {
    return std::nullopt;
  }
  if (require_immutable_exact_read && !compiled->immutable_exact_read) {
    return std::nullopt;
  }
  if (compiled->retired.load(std::memory_order_relaxed)) {
    ForgetThreadCompiledPlan(fingerprint, opt_bits);
    if (from_global_cache) {
      PreparedPlanCache::Instance().Erase(fingerprint, opt_bits);
    }
    return std::nullopt;
  }
  if (CompliancePrimaryKeyMode() &&
      (compiled->kind == CompiledPlan::Kind::kInsert ||
       compiled->kind == CompiledPlan::Kind::kUpdate)) {
    return std::nullopt;
  }
  // #1100: identity check against the per-database incarnation map — a
  // catalog GetTable per retained table per cache hit (LSM read + full
  // Table deserialization) used to undo the point of the plan cache.
  const auto same_incarnation = [&](const Table& expected) {
    return database_ != nullptr &&
           database_->IsCurrentIncarnation(expected.GetSchema().Name(),
                                           expected.IncarnationState());
  };
  bool valid = true;
  for (const auto& table : compiled->retained_tables) {
    if (table == nullptr || !same_incarnation(*table)) {
      valid = false;
      break;
    }
  }
  if (compiled->table != nullptr && !same_incarnation(*compiled->table)) {
    valid = false;
  }
  if (compiled->insert_shape != nullptr &&
      compiled->insert_shape->table != nullptr &&
      !same_incarnation(*compiled->insert_shape->table)) {
    valid = false;
  }
  if (!valid) {
    PlanCacheStats().epoch_invalidations.fetch_add(1,
                                                   std::memory_order_relaxed);
    ForgetThreadCompiledPlan(fingerprint, opt_bits);
    if (from_global_cache) {
      PreparedPlanCache::Instance().Erase(fingerprint, opt_bits);
    }
    return std::nullopt;
  }
  if (compiled->kind != CompiledPlan::Kind::kInsert &&
      !compiled->parameter_slots.empty()) {
    if (AreParameterSlotsImmutable(*compiled) &&
        (compiled->plan == nullptr ||
         !compiled->plan->ContainsParameterSlots())) {
      // Immutable PreparedValues-backed ParameterSlots (outside compiled->plan)
      // are safe to serve across sessions and concurrent live executors by
      // binding a fresh execution clone without mutating `compiled`.
      CompiledPlanPtr exec_compiled =
          CloneCompiledPlanForExecution(*compiled, parameters);
      if (!exec_compiled) {
        return std::nullopt;
      }
      if (from_global_cache) {
        RememberThreadCompiledPlan(fingerprint, compiled);
        from_global_cache = false;
      }
      compiled = std::move(exec_compiled);
    } else {
      // ParameterSlot::Bind() mutates the slots embedded in `compiled->plan`
      // in place. Never mutate a plan retrieved from the process-global cache
      // or one still borrowed by another live executor.
      if (from_global_cache ||
          compiled->active_executors.load(std::memory_order_acquire) > 0) {
        return std::nullopt;
      }
      if (!RebindPlanParameters(*compiled, parameters)) {
        return std::nullopt;
      }
    }
  } else if (compiled->kind != CompiledPlan::Kind::kInsert &&
             compiled->parameters != parameters) {
    // The shape could not keep its slots. Recompile and replace the entry;
    // do not retire the fingerprint after a few mismatches.
    PlanCacheStats().parameter_mismatches.fetch_add(1,
                                                    std::memory_order_relaxed);
    return std::nullopt;
  }
  if (from_global_cache) {
    RememberThreadCompiledPlan(fingerprint, compiled);
  }
  try {
    switch (compiled->kind) {
      case CompiledPlan::Kind::kSelect: {
        std::optional<Executor> served = ServeCompiledSelect(
            ctx, *compiled, capture_pipeline_explain_, MakeSubqueryExecutor());
        if (!served) {
          return std::nullopt;
        }
        last_statement_type_ = StatementType::kSelect;
        result_column_names_ = compiled->select_shape->column_names;
        result_column_types_ = compiled->select_shape->column_types;
        result_columns_ = compiled->select_shape->columns;
        const auto& name_exprs =
            compiled->select_shape->column_name_expressions;
        for (size_t i = 0;
             i < name_exprs.size() && i < result_column_names_.size(); ++i) {
          if (name_exprs[i]) {
            result_column_names_[i] = name_exprs[i]->ToString();
            if (i < result_columns_.size()) {
              result_columns_[i].Name().name = result_column_names_[i];
            }
          }
        }
        PlanCacheStats().replays.fetch_add(1, std::memory_order_relaxed);
        Executor timed = std::make_shared<TimedSelectReuse>(
            std::move(*served), fingerprint, compiled);
        return RetainCompiledPlan(std::move(timed), compiled);
      }
      case CompiledPlan::Kind::kInsert: {
        std::optional<Executor> served =
            ServeCompiledInsert(ctx, *compiled, parameters);
        if (!served) {
          // Keep the entry: bad literal types must reach the legacy path for
          // its precise diagnostics, while valid combinations keep hitting.
          return std::nullopt;
        }
        last_statement_type_ = StatementType::kInsert;
        if (compiled->insert_shape) {
          last_dml_table_ = compiled->insert_shape->schema.Name();
        }
        PlanCacheStats().replays.fetch_add(1, std::memory_order_relaxed);
        return RetainCompiledPlan(std::move(*served), compiled);
      }
      case CompiledPlan::Kind::kUpdate: {
        last_statement_type_ = StatementType::kUpdate;
        last_dml_table_ = compiled->table->GetSchema().Name();
        StatusOr<std::vector<ForeignKeyCheck>> fk_checks =
            ResolveForeignKeyChecks(ctx, *compiled->table);
        StatusOr<std::vector<ReferencedByCheck>> ref_checks =
            ResolveReferencedByChecks(database_, ctx, *compiled->table);
        if (!fk_checks.HasValue() || !ref_checks.HasValue()) {
          break;
        }
        Executor executor = std::make_shared<Update>(
            ctx.txn_, compiled->table.get(), compiled->plan->EmitExecutor(ctx),
            /*assert_rows_modified=*/-1, /*enforce_primary_key=*/false,
            fk_checks.MoveValue(), ref_checks.MoveValue());
        PlanCacheStats().replays.fetch_add(1, std::memory_order_relaxed);
        return RetainCompiledPlan(std::move(executor), compiled);
      }
      case CompiledPlan::Kind::kDelete: {
        last_statement_type_ = StatementType::kDelete;
        last_dml_table_ = compiled->table->GetSchema().Name();
        StatusOr<std::vector<ReferencedByCheck>> ref_checks =
            ResolveReferencedByChecks(database_, ctx, *compiled->table);
        if (!ref_checks.HasValue()) {
          break;
        }
        Executor executor = std::make_shared<DeleteExecutor>(
            ctx.txn_, *compiled->table, compiled->plan->EmitExecutor(ctx),
            /*assert_rows_modified=*/-1, ref_checks.MoveValue());
        PlanCacheStats().replays.fetch_add(1, std::memory_order_relaxed);
        return RetainCompiledPlan(std::move(executor), compiled);
      }
    }
  } catch (const std::exception&) {
    // Any failure inside the cached-plan fast path (schema drift, dropped
    // table, ...) degrades to planning the statement from scratch.
    return std::nullopt;
  }
  return std::nullopt;
}

void SqlEngine::ClearTemplateCacheForTest() {
  TemplateCacheState& state = TemplateCacheState::Instance();
  state.Clear();
  ThreadLocalTemplateCache& local = LocalTemplateCache();
  LocalTemplateOpGuard guard(state, local);
  if (guard.active) {
    local.map.Clear();
  }
}

size_t SqlEngine::TemplateCacheBytesForTest() {
  TemplateCacheState& state = TemplateCacheState::Instance();
  ThreadLocalTemplateCache& local = LocalTemplateCache();
  LocalTemplateOpGuard guard(state, local);
  const size_t local_bytes = guard.active ? local.map.ChargedBytes() : 0;
  return state.ChargedBytes() + local_bytes;
}

size_t SqlEngine::TemplateCacheCountForTest() {
  TemplateCacheState& state = TemplateCacheState::Instance();
  ThreadLocalTemplateCache& local = LocalTemplateCache();
  LocalTemplateOpGuard guard(state, local);
  const size_t local_count = guard.active ? local.map.Size() : 0;
  return state.CachedCount() + local_count;
}

uint32_t ComputeStatementFeatures(  // NOLINT(misc-no-recursion)
    const SelectStatement& select) {
  uint32_t flags = 0;
  auto mark_expr = [&](auto& self, const Expression& e) -> void {
    if (!e) {
      return;
    }
    switch (e->Type()) {
      case TypeTag::kQueryExp: {
        flags |= StatementFeatures::kHasSubquery;
        const auto& q = e->AsQueryExpression();
        self(self, q.Test());
        if (q.Query() != nullptr) {
          flags |= ComputeStatementFeatures(*q.Query());
        }
        return;
      }
      case TypeTag::kWindowFunctionExp:
        flags |= StatementFeatures::kHasWindow;
        break;
      case TypeTag::kAggregateExp:
        if (e->AsAggregateExpression().Distinct()) {
          flags |= StatementFeatures::kHasDistinct;
        }
        break;
      case TypeTag::kUnaryExp:
        if (e->AsUnaryExpression().Op() == UnaryOperation::kNot) {
          flags |= StatementFeatures::kHasNot;
        }
        break;
      case TypeTag::kBinaryExp:
        if (e->AsBinaryExpression().Op() == BinaryOperation::kOr) {
          flags |= StatementFeatures::kHasOr;
        }
        break;
      default:
        break;
    }
    for (const Expression& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  if (!select.WithQueries().empty()) {
    flags |= StatementFeatures::kHasWith;
    for (const auto& [name, body] : select.WithQueries()) {
      (void)name;
      if (body != nullptr) {
        flags |= ComputeStatementFeatures(*body);
      }
    }
  }
  if (!select.UnionAll().empty() || select.GetSetOperationTree() != nullptr) {
    flags |= StatementFeatures::kHasUnion;
    for (const auto& br : select.UnionAll()) {
      if (br != nullptr) {
        flags |= ComputeStatementFeatures(*br);
      }
    }
    if (const auto& tree = select.GetSetOperationTree(); tree != nullptr) {
      if (tree->first != nullptr) {
        flags |= ComputeStatementFeatures(*tree->first);
      }
      for (const auto& br : tree->branches) {
        if (br != nullptr) {
          flags |= ComputeStatementFeatures(*br);
        }
      }
    }
  }
  if (select.Sources().size() > 1) {
    flags |= StatementFeatures::kHasMultiSource;
  }
  for (const SelectSource& src : select.Sources()) {
    if (src.join_type == JoinType::kLeft || src.join_type == JoinType::kRight ||
        src.join_type == JoinType::kFull) {
      flags |= StatementFeatures::kHasOuterJoin;
    }
    mark_expr(mark_expr, src.join_condition);
    mark_expr(mark_expr, src.unnest);
    if (src.query != nullptr) {
      flags |= StatementFeatures::kHasDerivedSource;
      flags |= ComputeStatementFeatures(*src.query);
    }
  }
  if (!select.GroupBy().empty()) {
    flags |= StatementFeatures::kHasGroupBy;
  }
  if (select.Having() != nullptr) {
    flags |= StatementFeatures::kHasHaving;
  }
  if (select.Qualify() != nullptr) {
    flags |= StatementFeatures::kHasQualify | StatementFeatures::kHasWindow;
  }
  if (select.Distinct() || select.HasDistinctOn()) {
    flags |= StatementFeatures::kHasDistinct;
  }
  mark_expr(mark_expr, select.WhereClause());
  mark_expr(mark_expr, select.Having());
  mark_expr(mark_expr, select.Qualify());
  for (const NamedExpression& item : select.SelectList()) {
    mark_expr(mark_expr, item.expression);
  }
  for (const Expression& expr : select.DistinctOn()) {
    mark_expr(mark_expr, expr);
  }
  for (const Expression& expr : select.GroupBy()) {
    mark_expr(mark_expr, expr);
  }
  for (const auto& term : select.OrderBy()) {
    mark_expr(mark_expr, term.expression);
  }
  return flags;
}

void SqlEngine::MaterializeCtes(SelectStatement* outer, TransactionContext& ctx,
                                LiftedCtes* lifted) {
  constexpr size_t kMaxMaterializedCteRows = 1024;
  if (outer == nullptr || lifted == nullptr || outer->WithQueries().empty() ||
      force_relational_fallback_) {
    return;
  }
  if (!outer->GroupBy().empty() || outer->Having()) {
    return;
  }
  bool outer_has_aggregate = false;
  for (const NamedExpression& item : outer->SelectList()) {
    if (relational_detail::ContainsAggregate(item.expression)) {
      outer_has_aggregate = true;
      break;
    }
  }
  if (outer_has_aggregate) {
    return;
  }
  for (const SelectSource& source : outer->Sources()) {
    if (source.unnest || source.is_lateral || !source.using_columns.empty() ||
        source.from_nested_join || source.join_type == JoinType::kRight ||
        source.join_type == JoinType::kFull ||
        NeedsRelationalEvaluation(source.join_condition)) {
      return;
    }
  }
  for (const NamedExpression& item : outer->SelectList()) {
    if (NeedsRelationalEvaluation(item.expression)) {
      return;
    }
    if (item.expression &&
        item.expression->Type() == TypeTag::kFunctionCallExp &&
        (item.expression->AsFunctionCallExpression().FuncName() ==
             "__value_table_value" ||
         item.expression->AsFunctionCallExpression().FuncName() ==
             "__proto_new")) {
      return;
    }
  }
  if (NeedsRelationalEvaluation(outer->WhereClause()) ||
      relational_detail::HasWindowFunctions(*outer) || outer->Qualify() ||
      !outer->UnionAll().empty() || outer->GetSetOperationTree() != nullptr ||
      outer->HasDistinctOn() || outer->WithTies()) {
    return;
  }
  for (const auto& term : outer->OrderBy()) {
    if (NeedsRelationalEvaluation(term.expression)) {
      return;
    }
  }
  std::vector<std::string> names;
  names.reserve(outer->WithQueries().size());
  for (const std::string& name : outer->WithQueryOrder()) {
    if (outer->WithQueries().contains(name)) {
      names.push_back(name);
    }
  }
  for (const auto& [name, body] : outer->WithQueries()) {
    (void)body;
    if (!outer->IsRecursiveWith(name) &&
        std::ranges::find(names, name) == names.end()) {
      names.push_back(name);
    }
  }
  std::vector<std::string> plain_names;
  for (const std::string& name : names) {
    if (!outer->IsRecursiveWith(name)) {
      plain_names.push_back(name);
    }
  }
  if (plain_names.empty()) {
    return;
  }
  std::unordered_set<std::string> name_set(names.begin(), names.end());
  std::unordered_map<std::string, size_t> total_refs;
  select_rewrite_detail::CountCteReferencesInStatement(*outer, name_set,
                                                       &total_refs);
  std::unordered_map<std::string, std::vector<size_t>> top_sites;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const std::string& table = outer->Sources()[i].table;
    if (name_set.contains(table)) {
      top_sites[table].push_back(i);
    }
  }
  size_t top_total = 0;
  for (const auto& [name, sites] : top_sites) {
    (void)name;
    top_total += sites.size();
  }
  size_t grand_total = 0;
  for (const auto& [name, count] : total_refs) {
    (void)name;
    grand_total += count;
  }
  if (top_total != grand_total) {
    return;
  }
  std::unordered_set<std::string> all_site_aliases;
  for (const std::string& name : plain_names) {
    const auto sites_it = top_sites.find(name);
    if (sites_it == top_sites.end() || sites_it->second.empty()) {
      return;
    }
    for (size_t index : sites_it->second) {
      const std::string& alias = outer->Sources()[index].alias;
      std::string lowered = alias.empty() ? name : alias;
      for (char& c : lowered) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      if (!all_site_aliases.insert(std::move(lowered)).second) {
        return;
      }
    }
    const auto body_it = outer->WithQueries().find(name);
    if (body_it == outer->WithQueries().end() || body_it->second == nullptr) {
      return;
    }
    {
      const SelectStatement& body = *body_it->second;
      if (!body.UnionAll().empty() || body.GetSetOperationTree() != nullptr) {
        return;
      }
    }
    std::unordered_map<std::string, size_t> body_refs;
    select_rewrite_detail::CountCteReferencesInStatement(*body_it->second,
                                                         name_set, &body_refs);
    for (const auto& [ref, count] : body_refs) {
      (void)ref;
      if (count > 0) {
        return;
      }
    }
    std::unordered_set<std::string> output_names;
    for (const NamedExpression& item : body_it->second->SelectList()) {
      if (item.name.empty()) {
        return;
      }
      std::string lowered = item.name;
      for (char& c : lowered) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      }
      if (!output_names.insert(std::move(lowered)).second) {
        return;
      }
    }
    if (output_names.empty()) {
      return;
    }
  }
  static const bool cost_guard_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_EAGER_CTE_COST_GUARD") !=
      nullptr;
  if (!cost_guard_disabled) {
    for (const auto& name : plain_names) {
      const auto& body = *outer->WithQueries().at(name);
      const bool bounded_limit = body.HasLimit() && !body.WithTies() &&
                                 body.Limit() <= kMaxMaterializedCteRows;
      const bool scalar =
          body.GroupBy().empty() &&
          std::ranges::any_of(
              body.SelectList(), [](const NamedExpression& item) {
                return relational_detail::ContainsAggregate(item.expression);
              });
      if (bounded_limit || scalar) {
        continue;
      }
      std::unordered_map<std::string, size_t> tables;
      relational_detail::CountStatementTables(body, &tables);
      size_t estimated_rows = 0;
      for (const auto& [table, references] : tables) {
        const auto stats = ctx.GetStats(table);
        if (!stats.HasValue()) {
          continue;
        }
        const size_t rows = stats.Value()->Rows();
        if (references != 0 &&
            rows > (kMaxMaterializedCteRows - estimated_rows) / references) {
          return;
        }
        estimated_rows += rows * references;
      }
    }
  }
  SqlEngine body_engine(*database_);
  struct LiftedRows {
    std::string name;
    std::vector<std::string> labels;
    std::vector<Row> rows;
  };
  std::vector<LiftedRows> lifted_rows;
  lifted_rows.reserve(plain_names.size());
  for (const std::string& name : plain_names) {
    const auto body_it = outer->WithQueries().find(name);
    if (body_it == outer->WithQueries().end() || body_it->second == nullptr) {
      return;
    }
    auto restricted =
        relational_detail::PushSingleUseCtePredicates(ctx, *outer, name);
    if (!restricted) {
      restricted =
          relational_detail::PushSharedGroupedCtePredicates(ctx, *outer, name);
    }
    if (!restricted) {
      restricted =
          relational_detail::PushGroupedCteJoinDomains(ctx, *outer, name, {});
    }
    if (!restricted) {
      restricted = relational_detail::GroupPresenceOnlyCte(*outer, name, &ctx);
    }
    auto body_copy = std::make_unique<SelectStatement>(
        restricted ? *restricted : *body_it->second);
    {
      std::vector<std::string> site_aliases;
      for (const SelectSource& source : outer->Sources()) {
        if (source.table == name) {
          site_aliases.push_back(source.alias.empty() ? name : source.alias);
        }
      }
      TryNarrowCteBody(body_copy.get(), *outer, site_aliases);
    }
    ++cte_materialization_attempts_;
    StatusOr<Executor> planned =
        body_engine.PrepareStatement(ctx, std::move(body_copy));
    if (!planned.HasValue()) {
      return;
    }
    const std::vector<std::string>& labels = body_engine.ResultColumnNames();
    if (labels.empty()) {
      return;
    }
    LiftedRows lifted_body;
    lifted_body.name = name;
    lifted_body.labels = labels;
    DataChunk batch;
    size_t drained = 0;
    while (planned.Value()->NextBatch(&batch) != 0) {
      if (ctx.txn_.HasStatementTimeout() &&
          !ctx.txn_.CheckStatementTimeout().ok()) {
        return;
      }
      for (size_t i = 0; i < batch.Size(); ++i) {
        Row row = batch.RowAt(i);
        if (row.values_.size() != labels.size()) {
          return;
        }
        if (++drained > kMaxMaterializedCteRows) {
          return;
        }
        lifted_body.rows.push_back(std::move(row));
      }
    }
    if (planned.Value()->GetStatus() != Status::kSuccess) {
      return;
    }
    lifted_rows.push_back(std::move(lifted_body));
  }
  std::unordered_map<std::string, std::shared_ptr<MaterializedCte>> cells;
  std::vector<SelectSource> sources = outer->Sources();
  for (LiftedRows& lifted_body : lifted_rows) {
    std::vector<ValueType> column_types(lifted_body.labels.size(),
                                        ValueType::kNull);
    for (const Row& row : lifted_body.rows) {
      for (size_t i = 0; i < row.values_.size() && i < column_types.size();
           ++i) {
        if (!row.values_[i].IsNull() && column_types[i] == ValueType::kNull) {
          column_types[i] = row.values_[i].type;
        }
      }
    }
    auto shared_rows =
        std::make_shared<const std::vector<Row>>(std::move(lifted_body.rows));
    for (SelectSource& source : sources) {
      if (source.table != lifted_body.name) {
        continue;
      }
      const std::string alias =
          source.alias.empty() ? lifted_body.name : source.alias;
      source.alias = alias;
      std::vector<Column> columns;
      columns.reserve(lifted_body.labels.size());
      for (size_t c = 0; c < lifted_body.labels.size(); ++c) {
        columns.emplace_back(ColumnName(alias, lifted_body.labels[c]),
                             column_types[c]);
      }
      auto cell = std::make_shared<MaterializedCte>();
      cell->schema = Schema(alias, std::move(columns));
      cell->rows = shared_rows;
      if (!cells.emplace(alias, std::move(cell)).second) {
        return;
      }
    }
  }
  outer->SetSources(std::move(sources));
  lifted->cells = std::move(cells);
  for (const auto& [name, body] : outer->WithQueries()) {
    (void)body;
    if (!outer->IsRecursiveWith(name)) {
      lifted->covered.insert(name);
    }
  }
  if (!lifted->cells.empty()) {
    plan_cache_fingerprint_.clear();
    plan_cache_parameters_.clear();
  }
}

void SqlEngine::LiftRecursiveCtes(SelectStatement* outer, LiftedCtes* lifted) {
  auto seal_coverage = [&] {
    if (lifted == nullptr) {
      return;
    }
    lifted->fully_covered = true;
    if (outer != nullptr) {
      for (const auto& [name, body] : outer->WithQueries()) {
        (void)body;
        if (!lifted->covered.contains(name)) {
          lifted->fully_covered = false;
          break;
        }
      }
    }
  };
  if (outer == nullptr || lifted == nullptr || outer->WithQueries().empty() ||
      force_relational_fallback_) {
    seal_coverage();
    return;
  }
  for (const auto& [name, body] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name) || body == nullptr) {
      continue;
    }
    if (!RecursiveCteLiftable(*outer, name)) {
      continue;
    }
    for (SelectSource& source :
         const_cast<std::vector<SelectSource>&>(outer->Sources())) {
      if (source.table == name && source.alias.empty()) {
        source.alias = name;
      }
    }
    std::string alias;
    for (const SelectSource& source : outer->Sources()) {
      if (source.table == name) {
        alias = source.alias.empty() ? name : source.alias;
        break;
      }
    }
    if (alias.empty()) {
      continue;
    }
    if (alias != name &&
        select_rewrite_detail::StatementQualifiesName(*outer, name)) {
      continue;
    }
    std::vector<Column> columns;
    columns.reserve(body->SelectList().size());
    for (const NamedExpression& item : body->SelectList()) {
      columns.emplace_back(ColumnName(alias, item.name), ValueType::kNull);
    }
    RecursiveCteRef ref;
    ref.body = body;
    ref.output_schema = Schema(alias, std::move(columns));
    if (const RecursiveDepthSpec* depth = outer->RecursiveDepthOf(name)) {
      ref.depth_spec = *depth;
    }
    lifted->recursive.emplace(alias, std::move(ref));
    lifted->covered.insert(name);
  }
  seal_coverage();
}

}  // namespace tinylamb
