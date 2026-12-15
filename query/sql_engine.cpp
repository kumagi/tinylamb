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
#include "executor/executor_base.hpp"
#include "executor/insert.hpp"
#include "executor/limit.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/projection.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "executor/selection.hpp"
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
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/grouped_pipeline_lowering.hpp"
#include "query/join_reduction.hpp"
#include "query/plan_cache.hpp"
#include "query/query_data.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_normalizer.hpp"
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

std::optional<uint16_t> ExtractCastVectorDimension(const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const auto& call = expr->AsFunctionCallExpression();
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

uint64_t ElapsedNs(std::chrono::steady_clock::time_point started) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now() - started)
          .count());
}

bool IsCatalogClean(const TransactionContext& ctx, const Database& db) {
  return !ctx.txn_.IsCatalogDirty() &&
         ctx.txn_.SnapshotTimestamp() >= db.LastCatalogCommitTimestamp();
}

// kNotImplemented is the routine "outside optimizer slice" signal; log others.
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

// Caches are keyed by Database + epoch, so keep them alive across short-lived
// SqlEngine wrappers; stale entries are evicted lazily on lookup.
SqlEngine::SqlEngine(Database& database) : database_(&database) {}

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
  // T4494: drain buffered Next() rows first when mixing Next with batches.
  while (const size_t count = executor_->NextBatchDraining(&chunk)) {
    for (size_t i = 0; i < count; ++i) {
      sink(chunk.RowAt(i));
    }
    rows += count;
  }
  return rows;
}

size_t QueryResult::Drain() {
  if (!executor_) {
    return 0;
  }
  size_t rows = 0;
  DataChunk chunk;
  while (const size_t count = executor_->NextBatchDraining(&chunk)) {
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
    tls_sql_runtime_stats.collect_ns += ElapsedNs(started);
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
  struct EmptyCatalogStamp {
    uint64_t db_id{0};
    uint64_t epoch{0};
    bool valid{false};
  };
  static thread_local EmptyCatalogStamp empty_catalog;
  const bool stamp_matches = empty_catalog.valid &&
                             empty_catalog.db_id == db_id &&
                             empty_catalog.epoch == epoch;
  const bool catalog_clean = IsCatalogClean(ctx, *database_);
  if (catalog_clean) {
    if (stamp_matches) {
      const auto* existing = FindViewRegistry();
      if ((existing == nullptr) ||
          std::ranges::all_of(
              *existing, [](const auto& kv) { return kv.second.is_temp; })) {
        return Status::kSuccess;
      }
    }
    if (ViewRegistryRegisteredAt(db_id, epoch)) {
      return Status::kSuccess;
    }
  }
  // Clear before mutating so dirty/old-snapshot views cannot poison the stamp.
  ClearViewRegistryRegisteredStamp();
  if (stamp_matches && !catalog_clean) {
    empty_catalog = {};
  }
  ASSIGN_OR_RETURN(std::vector<std::string>, names,
                   database_->ListViewDefinitions(ctx));
  if (names.empty()) {
    if (FindViewRegistry() != nullptr) {
      std::erase_if(ViewRegistry(),
                    [](const auto& kv) { return !kv.second.is_temp; });
      EraseViewRegistryIfEmpty();
    }
    if (catalog_clean) {
      empty_catalog = {.db_id = db_id, .epoch = epoch, .valid = true};
      SetViewRegistryRegisteredStamp(db_id, epoch);
    }
    return Status::kSuccess;
  }
  if (stamp_matches) {
    empty_catalog = {};
  }
  auto& registry = ViewRegistry();
  std::unordered_set<std::string> live;
  live.reserve(names.size());
  for (const std::string& name : names) {
    live.insert(AsciiToLower(name));
  }
  std::erase_if(registry, [&](const auto& kv) {
    return !kv.second.is_temp && !live.contains(kv.first);
  });
  bool complete = true;
  for (const std::string& name : names) {
    const std::string lowered = AsciiToLower(name);
    if (auto it = registry.find(lowered);
        it != registry.end() && it->second.is_temp) {
      continue;  // Session-local TEMP view shadows persistent view.
    }
    // Keep failed lookups explicit so the visitor cannot bind a table instead.
    registry.insert_or_assign(lowered, StoredViewDefinition{});
    auto fail = [&](std::string msg) {
      complete = false;
      registry[lowered].load_error = std::move(msg);
    };
    StatusOr<std::string> text = database_->GetViewDefinition(ctx, name);
    if (!text.HasValue()) {
      fail("definition read failed: " + text.GetStatus().GetMessage());
      continue;
    }
    const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(text.Value());
    if (!parsed.ok) {
      fail("definition parse failed: " +
           (parsed.error.empty() ? "unknown parser error" : parsed.error));
      continue;
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue() || !ast.Value()) {
      fail(!ast.HasValue()
               ? "definition AST parse failed: " + ast.GetStatus().GetMessage()
               : "definition AST parse failed: parser returned no tree");
      continue;
    }
    const GoogleSqlAstNode* query = ast.Value()->Child("Query");
    if (query == nullptr) {
      fail("definition AST parse failed: no Query node");
      continue;
    }
    RegisterViewDefinition(name, *query, text.Value());
  }
  // T485: only stamp when complete and catalog is clean (no uncommitted DDL).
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
      tls_sql_runtime_stats.prepare_ns += ElapsedNs(started);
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

std::string ParamTypesSignature(const std::vector<Value>& parameters) {
  auto tag = [](const Value& v) noexcept -> char {
    if (v.IsNull()) {
      return 'N';
    }
    switch (v.type) {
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
        return v.IsVector() ? 'V' : 'B';
      case ValueType::kNumeric:
        return 'U';
      case ValueType::kArray:
        return 'A';
      case ValueType::kStruct:
        return 'T';
    }
    return '?';
  };
  std::string sig;
  sig.reserve(parameters.size());
  for (const Value& value : parameters) {
    sig.push_back(tag(value));
  }
  return sig;
}

class ParameterizedSpecLruCache {
 public:
  static constexpr size_t kMaxEntries = 256;
  static constexpr size_t kMaxKeyBytes = 1ULL << 20;

  struct Key {
    std::string sql;
    std::string sig;
    SqlEngine::ForUpdateWaitMode wait_mode{SqlEngine::ForUpdateWaitMode::kWait};
  };
  struct KeyView {
    std::string_view sql;
    std::string_view sig;
    SqlEngine::ForUpdateWaitMode wait_mode{SqlEngine::ForUpdateWaitMode::kWait};
    bool operator==(const KeyView&) const = default;
  };
  struct KeyHash {
    size_t operator()(const KeyView& k) const noexcept {
      size_t h = std::hash<std::string_view>{}(k.sql);
      h ^= std::hash<std::string_view>{}(k.sig) * 0x9e3779b97f4a7c15ULL;
      return h ^ (static_cast<size_t>(k.wait_mode) + 0x517cc1b727220a95ULL);
    }
  };

  const ParameterizedTemplatePlan* FindAndTouch(
      std::string_view sql, std::string_view sig,
      SqlEngine::ForUpdateWaitMode wait_mode) {
    const auto it =
        index_.find(KeyView{.sql = sql, .sig = sig, .wait_mode = wait_mode});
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
    if (const auto it = index_.find(
            KeyView{.sql = sql, .sig = sig, .wait_mode = wait_mode});
        it != index_.end()) {
      it->second->plan = std::move(plan);
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    while (!lru_.empty() && (lru_.size() >= kMaxEntries ||
                             key_bytes_ + key_size > kMaxKeyBytes)) {
      const auto last = std::prev(lru_.end());
      const Key& vk = last->key;
      key_bytes_ -= std::min(key_bytes_, vk.sql.size() + vk.sig.size());
      index_.erase(
          KeyView{.sql = vk.sql, .sig = vk.sig, .wait_mode = vk.wait_mode});
      lru_.erase(last);
    }
    lru_.push_front(Entry{.key = Key{.sql = std::string(sql),
                                     .sig = std::string(sig),
                                     .wait_mode = wait_mode},
                          .plan = std::move(plan)});
    key_bytes_ += key_size;
    const Key& fk = lru_.front().key;
    index_.emplace(
        KeyView{.sql = fk.sql, .sig = fk.sig, .wait_mode = fk.wait_mode},
        lru_.begin());
  }

 private:
  struct Entry {
    Key key;
    ParameterizedTemplatePlan plan;
  };
  using List = std::list<Entry>;
  List lru_;
  std::unordered_map<KeyView, List::iterator, KeyHash> index_;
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

// Snapshots the deadline (no raw Transaction*) because Executors may outlive
// the TransactionContext during deferred server drains.
class StatementTimeoutExecutor final : public ExecutorBase {
 public:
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

  void Dump(std::ostream& o, int i) const override { inner_->Dump(o, i); }
  void Explain(std::ostream& o, int i) const override { inner_->Explain(o, i); }
  bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>& g,
                           slot_t col, ValueType type) override {
    return inner_->AttachRuntimeFilter(g, col, type);
  }
  [[nodiscard]] Status GetStatus() const override {
    const Status s = ExecutorBase::GetStatus();
    return s != Status::kSuccess ? s : inner_->GetStatus();
  }

 private:
  Status CheckDeadline() const {
    if (cancel_signal_ && cancel_signal_->load(std::memory_order_acquire)) {
      return StatusError(StatusCode::kQueryCanceled, "query canceled");
    }
    if (deadline_ns_ == 0) {
      return Status::kSuccess;
    }
    const int64_t now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    return now_ns >= deadline_ns_ ? StatusError(StatusCode::kQueryCanceled,
                                                "statement timeout exceeded")
                                  : Status::kSuccess;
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
  const bool check = txn.HasStatementTimeout() || txn.IsCanceled();
  if (check) {
    if (const Status ts = txn.CheckStatementTimeout(); ts != Status::kSuccess) {
      if (wrote_during_prepare) {
        txn.MarkFailed();
      }
      if (last_error != nullptr) {
        *last_error = ts.GetMessage();
      }
      return ts;
    }
  }
  if (wrote_during_prepare) {
    return exec;
  }
  return Executor(std::make_shared<StatementTimeoutExecutor>(
      exec.MoveValue(), check ? txn.StatementDeadlineNs() : 0,
      txn.CancelSignal()));
}

using select_rewrite_detail::AnyExpressionNode;
using select_rewrite_detail::ContainsQueryExpression;
using select_rewrite_detail::IsPlainTableSource;
using select_rewrite_detail::IsStarColumn;
using select_rewrite_detail::MapExpression;
using select_rewrite_detail::SourceEffectiveName;

bool HasAnySelectAggregate(const SelectStatement& s) {
  return std::ranges::any_of(s.SelectList(), [](const NamedExpression& item) {
    return relational_detail::ContainsAggregate(item.expression);
  });
}

bool IsValueTableCall(const Expression& e) {
  if (!e || e->Type() != TypeTag::kFunctionCallExp) {
    return false;
  }
  const auto& fn = e->AsFunctionCallExpression().FuncName();
  return fn == "__value_table_value" || fn == "__proto_new";
}

Expression UnwrapValueTableStar(const Expression& e,
                                bool allow_proto_new = true,
                                bool* wrapped = nullptr) {
  if (wrapped != nullptr) {
    *wrapped = false;
  }
  if (e && e->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = e->AsFunctionCallExpression();
    if ((call.FuncName() == "__value_table_value" ||
         (allow_proto_new && call.FuncName() == "__proto_new")) &&
        call.Args().size() == 1 && IsStarColumn(call.Args()[0])) {
      if (wrapped != nullptr) {
        *wrapped = true;
      }
      return call.Args()[0];
    }
  }
  return e;
}

bool SourceMatchesQualifier(const SelectSource& s, std::string_view q) {
  return (!s.alias.empty() && IdentifierEquals(s.alias, q)) ||
         (!s.table.empty() && IdentifierEquals(s.table, q));
}

bool ContainsQueryUdfCall(const Expression& expression) {
  return AnyExpressionNode(expression, [](const Expression& node) {
    if (node->Type() != TypeTag::kFunctionCallExp) {
      return false;
    }
    const auto udf = FindSqlScalarFunction(
        AsciiToLower(node->AsFunctionCallExpression().FuncName()));
    return udf && udf->body && ContainsQueryExpression(udf->body);
  });
}

bool ContainsArrayQueryExpression(const Expression& expression) {
  return AnyExpressionNode(expression, [](const Expression& node) {
    if (node->Type() != TypeTag::kQueryExp) {
      return false;
    }
    const auto& q = node->AsQueryExpression();
    return q.ArrayResult() || (q.Query() && !q.Query()->WithQueries().empty());
  });
}

bool CanDecorrelateWhereSources(const SelectStatement& statement) {
  if (statement.Sources().empty() || !statement.WithQueries().empty() ||
      statement.Qualify() || statement.HasDistinctOn() ||
      statement.HasLimit() || statement.Offset() != 0) {
    return false;
  }
  std::unordered_set<std::string> outer_names;
  outer_names.reserve(statement.Sources().size() * 2);
  for (const SelectSource& s : statement.Sources()) {
    if (s.query || s.unnest ||
        (s.join_type != JoinType::kCross && s.join_type != JoinType::kInner) ||
        (s.join_condition &&
         relational_detail::ContainsQuery(s.join_condition))) {
      return false;
    }
    outer_names.insert(s.table);
    if (!s.alias.empty()) {
      outer_names.insert(s.alias);
    }
  }
  return CanDecorrelateWhereClause(statement.WhereClause(), outer_names);
}

template <typename Pred>
bool AnySelectOrOrderExpr(const SelectStatement& s, Pred&& pred) {
  return std::ranges::any_of(
             s.SelectList(),
             [&](const auto& i) { return pred(i.expression); }) ||
         std::ranges::any_of(s.OrderBy(),
                             [&](const auto& t) { return pred(t.expression); });
}

bool CanUseDecorrelatedSubqueryOptimizer(const SelectStatement& s) {
  if (!s.GroupBy().empty() || s.Having() || HasAnySelectAggregate(s) ||
      AnySelectOrOrderExpr(s, ContainsQueryExpression)) {
    return false;
  }
  return CanDecorrelateWhereSources(s);
}

bool ExpressionContainsWindow(const Expression& expression) {
  return AnyExpressionNode(
      expression,
      [](const Expression& n) {
        return n->Type() == TypeTag::kWindowFunctionExp;
      },
      /*descend_query=*/false);
}

bool WindowCallComponentsClean(const Expression& call) {
  if (!call || call->Type() != TypeTag::kWindowFunctionExp) {
    return false;
  }
  return std::ranges::all_of(ExpressionChildren(call), [](const Expression& c) {
    return !c || !NeedsRelationalEvaluation(c);
  });
}

bool WindowItemRoutable(const Expression& expression) {
  if (!expression || !ExpressionContainsWindow(expression)) {
    return false;
  }
  size_t counter = 0;
  std::unordered_map<std::string, size_t> dedup;
  auto extracted = ExtractWindowCalls(expression, &counter, &dedup);
  return extracted && !NeedsRelationalEvaluation(extracted->first) &&
         std::ranges::all_of(extracted->second, [](const ExtractedWindow& s) {
           return WindowCallComponentsClean(s.call);
         });
}

bool StatementWindowRoutable(const SelectStatement& select) {
  bool found = false;
  const auto check = [&](const Expression& e) {
    if (!e) {
      return true;
    }
    if (relational_detail::ContainsAggregate(e)) {
      return false;
    }
    if (!ExpressionContainsWindow(e)) {
      return true;
    }
    found = true;
    return WindowItemRoutable(e);
  };
  return !AnySelectOrOrderExpr(
             select, [&](const Expression& e) { return !check(e); }) &&
         check(select.Qualify()) && found;
}

bool StatisticalAggregateOnlyRelational(const Expression& e) {
  if (!e) {
    return true;
  }
  const TypeTag t = e->Type();
  if (t == TypeTag::kAggregateExp) {
    const auto k = e->AsAggregateExpression().GetType();
    if (IsExtendedAggregate(k) && !IsStatisticalAggregate(k)) {
      return false;
    }
  } else if (t == TypeTag::kQueryExp || t == TypeTag::kIntervalExp ||
             t == TypeTag::kFunctionCallExp ||
             t == TypeTag::kWindowFunctionExp) {
    return false;
  } else if (t == TypeTag::kColumnValue) {
    const ColumnName& c = e->AsColumnValue().GetColumnName();
    return c.name != "*" && c.schema.find('.') == std::string::npos &&
           c.name.find('.') == std::string::npos;
  }
  return std::ranges::all_of(ExpressionChildren(e),
                             StatisticalAggregateOnlyRelational);
}

// Shape-only check (independent of bound pattern / disable env) so compiled
// plan cache keys never replay a full-scan Cascades plan for a search index.
bool WhereUsesSearchIndex(const SelectStatement& select,
                          TransactionContext& ctx) {
  if (!select.WhereClause() || select.Sources().empty()) {
    return false;
  }
  for (const Expression& conjunct : SplitConjuncts(select.WhereClause())) {
    const auto matched = relational_detail::MatchSearchIndexPredicate(
        conjunct, /*shape_only=*/true);
    if (!matched) {
      continue;
    }
    for (const SelectSource& src : select.Sources()) {
      if (src.table.empty() || src.query || src.unnest) {
        continue;
      }
      if (!matched->column.schema.empty() &&
          !SourceMatchesQualifier(src, matched->column.schema)) {
        continue;
      }
      auto table = ctx.GetTable(src.table);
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

// Post-rewrite routing predicate; keep in sync with googlesql_ast_visitor.cpp
// and MaterializeCtes.
bool PostRewriteNeedsRelational(
    const SelectStatement& select, const LiftedCtes* lifted = nullptr,
    bool include_grouping = true,
    const std::unordered_map<std::string, Plan>* derived_plans = nullptr) {
  auto is_lifted = [&](const SelectSource& s) {
    return derived_plans && !s.alias.empty() &&
           derived_plans->contains(s.alias);
  };
  auto is_plain_edge = [](const SelectSource& s) {
    return !s.unnest && !s.is_lateral && s.using_columns.empty() &&
           !s.from_nested_join && !NeedsRelationalEvaluation(s.join_condition);
  };
  bool single_right_full_slice = false;
  if (select.Sources().size() == 2) {
    const SelectSource& a = select.Sources()[0];
    const SelectSource& b = select.Sources()[1];
    single_right_full_slice =
        (!a.query || is_lifted(a)) && is_plain_edge(a) &&
        (a.join_type == JoinType::kCross || a.join_type == JoinType::kInner) &&
        (b.join_type == JoinType::kRight || b.join_type == JoinType::kFull) &&
        !b.query && b.join_condition && is_plain_edge(b);
  }
  static const bool trace_route =
      ::tinylamb::platform::GetEnv("TINYLAMB_TRACE_ROUTE") != nullptr;
  for (const SelectSource& s : select.Sources()) {
    const bool bad_rf =
        (s.join_type == JoinType::kRight || s.join_type == JoinType::kFull) &&
        !single_right_full_slice;
    if ((s.query && !is_lifted(s)) || !is_plain_edge(s) || bad_rf) {
      if (trace_route) {
        LOG(INFO) << "route:relational source query=" << (s.query != nullptr)
                  << " unnest=" << s.unnest << " lateral=" << s.is_lateral
                  << " nested=" << s.from_nested_join;
      }
      return true;
    }
  }
  if (!select.WithQueries().empty() &&
      ((lifted == nullptr) || !lifted->fully_covered)) {
    return true;
  }
  const bool window_routed = StatementWindowRoutable(select);
  const auto expr_blocked = [&](const Expression& e) {
    if (!NeedsRelationalEvaluation(e)) {
      return false;
    }
    if (window_routed && ExpressionContainsWindow(e) && WindowItemRoutable(e)) {
      return false;
    }
    return include_grouping || !StatisticalAggregateOnlyRelational(e);
  };
  for (const NamedExpression& item : select.SelectList()) {
    if (expr_blocked(item.expression)) {
      return true;
    }
    bool ordinary_star = false;
    (void)UnwrapValueTableStar(item.expression, /*allow_proto_new=*/false,
                               &ordinary_star);
    if (!ordinary_star && IsValueTableCall(item.expression)) {
      return true;
    }
  }
  if (NeedsRelationalEvaluation(select.WhereClause()) ||
      (NeedsRelationalEvaluation(select.Having()) &&
       (include_grouping ||
        !StatisticalAggregateOnlyRelational(select.Having())))) {
    return true;
  }
  for (const auto& term : select.OrderBy()) {
    if (expr_blocked(term.expression)) {
      return true;
    }
  }
  const bool qualify_routed = window_routed && select.Qualify() &&
                              !ContainsQueryExpression(select.Qualify()) &&
                              (!ExpressionContainsWindow(select.Qualify()) ||
                               WindowItemRoutable(select.Qualify()));
  return (relational_detail::HasWindowFunctions(select) && !window_routed) ||
         (select.Qualify() && !qualify_routed) ||
         (include_grouping && (!select.GroupBy().empty() || select.Having())) ||
         !select.UnionAll().empty() ||
         select.GetSetOperationTree() != nullptr || select.HasDistinctOn() ||
         select.WithTies();
}

// Nullable unique keys allow duplicate NULLs, so require NOT NULL on every key.
bool ProjectionContainsUniqueKey(const Plan& plan,
                                 const std::vector<NamedExpression>& columns,
                                 size_t visible_columns) {
  const Table* table = plan->ScanSource();
  if (table == nullptr) {
    return false;
  }
  const size_t count = std::min(visible_columns, columns.size());
  std::unordered_set<slot_t> projected;
  projected.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const Expression& e = columns[i].expression;
    if (!e || e->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const int off =
        table->GetSchema().Offset(e->AsColumnValue().GetColumnName());
    if (off >= 0) {
      projected.insert(static_cast<slot_t>(off));
    }
  }
  for (size_t i = 0; i < table->IndexCount(); ++i) {
    const Index& idx = table->GetIndex(i);
    if (idx.IsUnique() && std::ranges::all_of(idx.sc_.key_, [&](slot_t k) {
          return table->GetSchema().GetColumn(k).IsNotNull() &&
                 projected.contains(k);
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
  void Dump(std::ostream& o, int i) const override { inner_->Dump(o, i); }
  void Explain(std::ostream& o, int i) const override { inner_->Explain(o, i); }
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
  // Destroy inner_ before releasing the lease and retained artifact.
  CompiledPlanPtr retained_;
  ActiveExecutorLease active_lease_;
  Executor inner_;
};

// Retires a cached SELECT plan after 3 consecutive errors or a replay >50ms
// and >=8x its first successful non-empty completion.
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
  void Dump(std::ostream& o, int i) const override { inner_->Dump(o, i); }
  void Explain(std::ostream& o, int i) const override { inner_->Explain(o, i); }
  Status GetStatus() const override { return inner_->GetStatus(); }

 private:
  void Retire() const {
    plan_->retired.store(true, std::memory_order_relaxed);
    ForgetThreadCompiledPlan(fingerprint_, plan_->opt_bits,
                             plan_->memory_settings);
    PreparedPlanCache::Instance().Erase(fingerprint_, plan_->opt_bits,
                                        plan_->memory_settings);
  }
  void Finish(bool exhausted) {
    if (finished_) {
      return;
    }
    finished_ = true;
    if (!exhausted) {
      return;  // Partial consumption must not train baseline.
    }
    if (inner_->GetStatus() != Status::kSuccess) {
      if (plan_->reuse_error_streak.fetch_add(1, std::memory_order_relaxed) +
              1 >=
          3U) {
        Retire();
      }
      return;
    }
    plan_->reuse_error_streak.store(0, std::memory_order_relaxed);
    if (rows_ == 0) {
      return;
    }
    const uint64_t elapsed = ElapsedNs(started_);
    uint64_t baseline =
        plan_->reuse_baseline_ns.load(std::memory_order_relaxed);
    if (baseline == 0 && plan_->reuse_baseline_ns.compare_exchange_strong(
                             baseline, elapsed, std::memory_order_relaxed)) {
      return;
    }
    if (SelectReuseExceededThreshold(elapsed, baseline)) {
      Retire();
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
constexpr size_t kMaxShardCachedTemplateKeyBytes = 4ULL << 20;
constexpr size_t kMaxLocalCachedTemplateKeyBytes = 4ULL << 20;

// BindSelect drops the explicit-zero LIMIT marker, so never cache LIMIT 0.
bool IsExplicitZeroLimit(const Statement& statement) {
  if (statement.Type() != StatementType::kSelect) {
    return false;
  }
  const auto& select = dynamic_cast<const SelectStatement&>(statement);
  return select.HasLimit() && select.Limit() == 0;
}

bool CanBindZeroLimitExpression(const Expression& e) {
  if (!e) {
    return true;
  }
  const TypeTag t = e->Type();
  if (t == TypeTag::kColumnValue || t == TypeTag::kConstantValue) {
    return true;
  }
  if (t != TypeTag::kBinaryExp && t != TypeTag::kUnaryExp &&
      t != TypeTag::kCastExp) {
    return false;
  }
  return std::ranges::all_of(ExpressionChildren(e), CanBindZeroLimitExpression);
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
        (void)EraseIterator(it);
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

  size_t EvictOldest() noexcept { return lru_.empty() ? 0 : EraseBack(); }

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

  size_t EraseIterator(Index::iterator it) noexcept {
    const List::iterator node = it->second;
    const size_t freed = node->charged_bytes;
    key_bytes_ -= std::min(key_bytes_, node->key.size());
    charged_bytes_ -= std::min(charged_bytes_, freed);
    index_.erase(it);
    lru_.erase(node);
    ReleaseTemplateBudgetBytes(freed);
    return freed;
  }

  size_t EraseBack() noexcept {
    return EraseIterator(index_.find(std::string_view(lru_.back().key)));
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

  void SyncLocalCache(ThreadLocalTemplateCache& local) const noexcept {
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
    auto drain = [&](TemplateLruMap& map, bool count_stat) {
      while (freed < target_bytes) {
        const size_t evicted = map.EvictOldest();
        if (evicted == 0) {
          break;
        }
        freed += evicted;
        if (count_stat) {
          PlanCacheStats().template_evictions.fetch_add(
              1, std::memory_order_relaxed);
        }
      }
    };
    const size_t start =
        reclaim_cursor_.fetch_add(1, std::memory_order_relaxed) %
        kTemplateCacheShards;
    for (size_t i = 0; i < kTemplateCacheShards && freed < target_bytes; ++i) {
      TemplateShard& shard = shards_[(start + i) % kTemplateCacheShards];
      std::unique_lock<std::mutex> lock(shard.mutex, std::try_to_lock);
      if (lock.owns_lock()) {
        drain(shard.cache, true);
      }
    }
    if (freed < target_bytes) {
      ThreadLocalTemplateCache& local = LocalTemplateCache();
      if (!local.in_op) {
        local.in_op = true;
        drain(local.map, false);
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
    return SumShards([](const TemplateLruMap& m) { return m.ChargedBytes(); });
  }
  [[nodiscard]] size_t CachedCount() {
    return SumShards([](const TemplateLruMap& m) { return m.Size(); });
  }

 private:
  template <typename Fn>
  size_t SumShards(Fn&& fn) {
    size_t total = 0;
    for (TemplateShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += fn(shard.cache);
    }
    return total;
  }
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

class PreparedExecutorPlan final : public PlanBase {
 public:
  PreparedExecutorPlan(Executor executor, Schema schema,
                       std::string label = "SetOpBranch")
      : executor_(std::move(executor)),
        schema_(std::move(schema)),
        stats_(TableStatistics(schema_)),
        label_(std::move(label)) {}
  Executor EmitExecutor(TransactionContext& /*ctx*/) const override {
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
    if (executor_) {
      executor_->Dump(o, indent);
    } else {
      o << Indent(static_cast<size_t>(indent)) << label_ << '\n';
    }
  }
  [[nodiscard]] std::string ToString() const override { return label_; }
  [[nodiscard]] const Executor& GetExecutor() const { return executor_; }

 private:
  Executor executor_;
  Schema schema_;
  TableStatistics stats_;
  std::string label_;
};

CustomPlanLowerer MakePreparedExecutorLowerer() {
  return MakeGroupedPlanLowerer([](const Plan& plan, TransactionContext&,
                                   PipelineGraph*,
                                   LoweredStream* out) -> StatusOr<bool> {
    const auto* wrapped = dynamic_cast<const PreparedExecutorPlan*>(plan.get());
    if (!wrapped) {
      return false;
    }
    out->source = std::make_shared<StreamingExecutorSource>(
        wrapped->GetExecutor(), wrapped->ToString());
    out->operators.clear();
    out->schema = wrapped->GetSchema();
    out->scan_origin.reset();
    return true;
  });
}

void AppendVisiblePostProjection(PipelineLoweringOptions* opts,
                                 const Schema& schema, size_t visible_columns) {
  const size_t n = std::min<size_t>(visible_columns, schema.ColumnCount());
  std::vector<Column> cols;
  cols.reserve(n);
  opts->post_projection.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    opts->post_projection.emplace_back(schema.GetColumn(i).Name());
    cols.push_back(schema.GetColumn(i));
  }
  opts->post_projection_schema = Schema("", std::move(cols));
}

std::vector<TopNKey> ToTopNKeys(const std::vector<OocSortSink::KeySpec>& keys) {
  std::vector<TopNKey> out;
  out.reserve(keys.size());
  for (const auto& k : keys) {
    out.push_back(TopNKey{.expression = k.expression,
                          .ascending = k.ascending,
                          .nulls_first = k.nulls_first,
                          .collation = k.collation});
  }
  return out;
}

StatusOr<Executor> LowerExecutorWithSort(
    Executor exec, const Schema& schema,
    std::vector<OocSortSink::KeySpec> sort_keys, TransactionContext& ctx,
    bool capture_explain, PipelineContext::SubqueryExecuteFn subquery_executor,
    std::string label) {
  Plan root = std::make_shared<PreparedExecutorPlan>(std::move(exec), schema,
                                                     std::move(label));
  PipelineLoweringOptions opts;
  opts.requested_dop = 1;
  opts.capture_explain = capture_explain;
  opts.subquery_executor = std::move(subquery_executor);
  opts.custom_plan_lowerer = MakePreparedExecutorLowerer();
  opts.post_sort_keys = std::move(sort_keys);
  return PipelineLowering::LowerToExecutor(root, ctx, opts);
}

OocSortSink::KeySpec MakeSortKeySpec(
    Expression expr, bool ascending, std::optional<bool> nulls_first,
    std::optional<size_t> slot = std::nullopt) {
  const Collation coll = CollationOfExpression(expr);
  return OocSortSink::KeySpec{.expression = std::move(expr),
                              .ascending = ascending,
                              .nulls_first = nulls_first,
                              .collation = coll,
                              .column_slot = slot};
}

bool IsOuterJoinType(JoinType jt) noexcept {
  return jt == JoinType::kLeft || jt == JoinType::kRight ||
         jt == JoinType::kFull;
}

uint8_t OuterJoinKindCode(JoinType jt) noexcept {
  return jt == JoinType::kLeft ? 0 : (jt == JoinType::kRight ? 1 : 2);
}

void AddJoinCondition(QueryData* q, const SelectSource& src,
                      const Expression& cond, Expression* where) {
  if (!cond) {
    return;
  }
  if (IsOuterJoinType(src.join_type)) {
    QueryData::OuterJoinEdge edge;
    edge.right_index = q->from_.size() - 1;
    edge.join_kind = OuterJoinKindCode(src.join_type);
    edge.on_condition = cond;
    q->outer_joins_.push_back(std::move(edge));
  } else {
    *where = *where ? BinaryExpressionExp(*where, BinaryOperation::kAnd, cond)
                    : cond;
  }
}

std::vector<Column> MakeNullColumns(const std::vector<std::string>& names) {
  std::vector<Column> cols;
  cols.reserve(names.size());
  for (const std::string& name : names) {
    cols.emplace_back(name, ValueType::kNull);
  }
  return cols;
}

Schema MakeQualifiedNullSchema(const std::string& alias,
                               const std::vector<NamedExpression>& items,
                               const RecursiveDepthSpec* depth = nullptr) {
  std::vector<Column> cols;
  cols.reserve(items.size() + ((depth != nullptr) ? 1 : 0));
  for (const NamedExpression& item : items) {
    cols.emplace_back(ColumnName(alias, item.name), ValueType::kNull);
  }
  if (depth != nullptr) {
    cols.emplace_back(ColumnName(alias, depth->column), ValueType::kInt64);
  }
  return {alias, std::move(cols)};
}

std::optional<size_t> FiniteLimit(const SelectStatement& s) {
  if (s.HasLimit() && !s.WithTies() &&
      s.Offset() <= std::numeric_limits<size_t>::max() - s.Limit()) {
    return s.Offset() + s.Limit();
  }
  return std::nullopt;
}

Expression FindSelectAlias(const std::vector<NamedExpression>& items,
                           std::string_view name) {
  for (const NamedExpression& item : items) {
    if (!item.name.empty() && IdentifierEquals(item.name, name) &&
        item.expression) {
      return item.expression;
    }
  }
  return nullptr;
}

bool StarModifiersComplete(const StarModifiers& mods,
                           const std::unordered_set<std::string>& ex,
                           const std::unordered_set<std::string>& rep) {
  return ex.size() == mods.except_columns.size() &&
         rep.size() == mods.replace_items.size();
}

std::optional<std::string> LookupProtoTypeForTable(
    uint64_t db_id, const std::string& table, std::string* phys_out = nullptr) {
  std::string phys = ResolveSessionTempTable(db_id, table).value_or(table);
  auto res = LookupProtoValueTable(db_id, phys);
  if (phys_out != nullptr) {
    *phys_out = std::move(phys);
  }
  return res;
}

std::optional<slot_t> ResolveTableSlot(const SelectSource& src,
                                       const Schema& schema,
                                       const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const ColumnName& col = expr->AsColumnValue().GetColumnName();
  if (!col.schema.empty() && !SourceMatchesQualifier(src, col.schema)) {
    return std::nullopt;
  }
  const int off = schema.Offset(ColumnName("", col.name));
  if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
    return std::nullopt;
  }
  return static_cast<slot_t>(off);
}

bool IsSimpleGroupedMemoShape(const SelectStatement& s, size_t from_size) {
  return from_size == 1 && !s.GroupBy().empty() && !s.Having() &&
         !s.Qualify() && s.OrderBy().empty() && !s.HasLimit() && !s.Distinct();
}

Status RewriteQueryData(QueryData* q, TransactionContext& ctx,
                        std::string* last_error) {
  Status st = q->Rewrite(ctx);
  if (st == Status::kAmbiguousQuery) {
    *last_error = q->ambiguous_column_.empty()
                      ? "ambiguous column reference"
                      : "ambiguous column " + q->ambiguous_column_;
  }
  return st;
}

// Finds a projection matching `order_expr` by text or bare output alias, and
// gives duplicated output names a unique `$sort<idx>` internal binding.
NamedExpression* MatchProjectionForOrder(std::vector<NamedExpression>& items,
                                         const Expression& order_expr) {
  const std::string target = order_expr->ToString();
  const bool bare_col =
      order_expr->Type() == TypeTag::kColumnValue &&
      order_expr->AsColumnValue().GetColumnName().schema.empty();
  const auto it = std::ranges::find_if(items, [&](const NamedExpression& item) {
    if (item.expression && item.expression->ToString() == target) {
      return true;
    }
    return bare_col && !item.name.empty() &&
           IdentifierEquals(item.name,
                            order_expr->AsColumnValue().GetColumnName().name);
  });
  if (it == items.end()) {
    return nullptr;
  }
  if (!it->name.empty() && std::ranges::count_if(items, [&](const auto& item) {
                             return IdentifierEquals(item.name, it->name);
                           }) > 1) {
    it->name = "$sort" + std::to_string(std::distance(items.begin(), it));
  }
  return &*it;
}

const Column* FindColumnCi(const Schema& schema, std::string_view name) {
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
      return &schema.GetColumn(i);
    }
  }
  return nullptr;
}

const Schema* ResolveSourceSchema(
    const SelectSource& source, TransactionContext& ctx,
    const LiftedCtes* lifted,
    const std::unordered_map<std::string, Plan>* derived_plans,
    std::shared_ptr<Table>* table_holder) {
  if ((derived_plans != nullptr) && !source.alias.empty()) {
    if (auto it = derived_plans->find(source.alias);
        it != derived_plans->end() && it->second) {
      return &it->second->GetSchema();
    }
  }
  if (lifted != nullptr) {
    if (auto it = lifted->cells.find(source.table);
        it != lifted->cells.end() && it->second) {
      return &it->second->schema;
    }
    if (auto it = lifted->recursive.find(source.table);
        it != lifted->recursive.end()) {
      return &it->second.output_schema;
    }
  }
  if (!source.table.empty()) {
    if (auto tbl = ctx.GetTable(source.table); tbl.HasValue() && tbl.Value()) {
      *table_holder = tbl.MoveValue();
      return &(*table_holder)->GetSchema();
    }
  }
  return nullptr;
}

void EnrichColumnFromExpr(const Expression& expr, const Table* single_tbl,
                          Column* col, ValueType* type_out = nullptr) {
  if (col->IsVector()) {
    return;
  }
  if (auto dim = ExtractCastVectorDimension(expr)) {
    col->SetType(ValueType::kBytes);
    col->SetVectorDimension(*dim);
    if (type_out != nullptr) {
      *type_out = ValueType::kBytes;
    }
  } else if ((single_tbl != nullptr) && expr &&
             expr->Type() == TypeTag::kColumnValue) {
    if (const Column* found =
            FindColumnCi(single_tbl->GetSchema(),
                         expr->AsColumnValue().GetColumnName().name)) {
      *col = *found;
      if (type_out != nullptr) {
        *type_out = found->Type();
      }
    }
  }
}

size_t PipelineRequestedDopForPlan(const Plan& plan) {
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.AlwaysSpillEnabled() ||
      (plan && dynamic_cast<const EmptyPlan*>(plan.get()) != nullptr)) {
    return 1;
  }
  const size_t work_rows =
      plan ? std::max(plan->AccessRowCount(), plan->EmitRowCount()) : 0;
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
  if ((route != nullptr) && std::string_view(route) == "cascades") {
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
  if (!check_order_by) {
    return true;
  }
  const Schema& tbl_schema = tbl_or.Value()->GetSchema();
  for (const auto& ord : select.OrderBy()) {
    if (!ord.expression) {
      return false;
    }
    for (const ColumnName& col : ord.expression->TouchedColumns()) {
      if (tbl_schema.Offset(col) >= 0) {
        continue;
      }
      if (!col.schema.empty()) {
        if (SourceMatchesQualifier(src, col.schema) &&
            tbl_schema.Offset(ColumnName("", col.name)) >= 0) {
          continue;
        }
        return false;
      }
      if (!std::ranges::any_of(select.SelectList(), [&](const auto& item) {
            return !item.name.empty() && IdentifierEquals(item.name, col.name);
          })) {
        return false;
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
  PipelineLoweringOptions opts;
  opts.requested_dop = PipelineRequestedDopForPlan(plan);
  opts.capture_explain = capture_explain;
  opts.subquery_executor = std::move(subquery_executor);
  opts.custom_plan_lowerer = MakeGroupedPlanLowerer(std::move(custom_lowerer));
  return PipelineLowering::LowerToExecutor(plan, ctx, opts);
}

StatusOr<Executor> OptimizeAndLowerRelational(
    const std::shared_ptr<SelectStatement>& stmt, std::vector<Column> columns,
    TransactionContext& ctx, bool capture_explain,
    PipelineContext::SubqueryExecuteFn subquery_executor,
    const std::string& fallback_reason, std::string* last_error,
    std::vector<ValueType>* out_types, std::vector<Column>* out_cols,
    bool format_failure) {
  StatusOr<Plan> opt =
      Optimizer::OptimizeRelational(stmt, Schema("", std::move(columns)), ctx);
  if (!opt.HasValue()) {
    if (format_failure) {
      std::ostringstream err;
      err << "relational optimizer failed: " << opt.GetStatus();
      *last_error = err.str();
    }
    return opt.GetStatus();
  }
  Plan rel_plan = std::move(opt.Value());
  if (!rel_plan) {
    *last_error = "relational optimizer produced no plan";
    return StatusError(StatusCode::kUnknown, *last_error);
  }
  ASSIGN_OR_RETURN(Executor, rel_exec,
                   LowerOptimizedPlanToExecutor(rel_plan, ctx, capture_explain,
                                                std::move(subquery_executor),
                                                fallback_reason));
  return WithPlanExplain(std::move(rel_exec), std::move(rel_plan), out_types,
                         out_cols);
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

  Plan effective = plan;
  PipelineLoweringOptions opts;
  opts.requested_dop = PipelineRequestedDopForPlan(plan);
  opts.keep_plan_explain_text = keep_plan_explain_text;
  opts.capture_explain = capture_explain;
  opts.subquery_executor = std::move(subquery_executor);
  opts.custom_plan_lowerer = MakeGroupedPlanLowerer();
  if (with_ties && need_limit && !sort_keys.empty()) {
    if (need_distinct) {
      std::vector<Expression> distinct_on;
      if (need_proj) {
        const Schema& schema = effective->GetSchema();
        for (size_t c = 0; c < visible_columns && c < schema.ColumnCount();
             ++c) {
          distinct_on.push_back(ColumnValueExp(schema.GetColumn(c).Name()));
        }
      }
      effective = std::make_shared<DistinctPlan>(std::move(effective),
                                                 std::move(distinct_on));
    }
    effective = std::make_shared<TopNPlan>(std::move(effective),
                                           ToTopNKeys(sort_keys), limit, offset,
                                           /*with_ties=*/true);
  } else {
    opts.apply_post_distinct = need_distinct;
    if (need_distinct && need_proj) {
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
  }
  if (need_proj) {
    AppendVisiblePostProjection(&opts, plan->GetSchema(), visible_columns);
  }
  return PipelineLowering::LowerToExecutor(effective, ctx, opts);
}

std::optional<Executor> ServeCompiledSelect(
    TransactionContext& ctx, const CompiledPlan& compiled,
    bool capture_explain = false,
    PipelineContext::SubqueryExecuteFn subquery_executor = {}) {
  const CompiledPlan::SelectShape& shape = *compiled.select_shape;
  std::vector<OocSortSink::KeySpec> sort_keys;
  sort_keys.reserve(shape.sort_keys.size());
  for (size_t i = 0; i < shape.sort_keys.size(); ++i) {
    const auto nf = i < shape.order_nulls_first.size()
                        ? shape.order_nulls_first[i]
                        : std::nullopt;
    sort_keys.push_back(MakeSortKeySpec(shape.sort_keys[i].first,
                                        shape.sort_keys[i].second, nf));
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
    if (query.Mode() != QuantifierMode::kIn &&
        (query.Mode() != QuantifierMode::kAny ||
         query.Op() != BinaryOperation::kEquals)) {
      return false;
    }
    const SelectStatement* sub = query.Query().get();
    if ((sub == nullptr) || (!query.Exists() && !query.Test()) ||
        sub->Sources().size() != 1 || !sub->GroupBy().empty() ||
        sub->Having() || sub->Qualify() || sub->HasLimit() ||
        sub->Offset() != 0 || sub->Distinct() ||
        ContainsQueryExpression(sub->WhereClause())) {
      return false;
    }
    const SelectSource& isrc = sub->Sources()[0];
    if (isrc.table.empty() || isrc.query || isrc.unnest || isrc.sample ||
        isrc.join_condition) {
      return false;
    }
    std::unordered_set<std::string> inner_names{isrc.table};
    if (!isrc.alias.empty()) {
      inner_names.insert(isrc.alias);
    }
    const auto is_outer_col = [&](const ColumnName& c) {
      return !c.schema.empty() && outer_names.contains(c.schema) &&
             !inner_names.contains(c.schema);
    };
    bool correlated = false;
    for (const Expression& ic : SplitConjuncts(sub->WhereClause())) {
      if (!std::ranges::any_of(ic->TouchedColumns(), is_outer_col)) {
        continue;
      }
      correlated = true;
      // Correlated NOT IN has tuple-valued UNKNOWN semantics; only single
      // cross-scope column = column equalities are supported by TryDecorrelate.
      if ((!query.Exists() && query.Negated()) ||
          ic->Type() != TypeTag::kBinaryExp) {
        return false;
      }
      const auto& bin = ic->AsBinaryExpression();
      if (bin.Op() != BinaryOperation::kEquals ||
          bin.Left()->Type() != TypeTag::kColumnValue ||
          bin.Right()->Type() != TypeTag::kColumnValue ||
          is_outer_col(bin.Left()->AsColumnValue().GetColumnName()) ==
              is_outer_col(bin.Right()->AsColumnValue().GetColumnName())) {
        return false;
      }
    }
    if (!query.Exists()) {
      if (query.Test()->Type() != TypeTag::kColumnValue) {
        return false;
      }
      correlated |= is_outer_col(query.Test()->AsColumnValue().GetColumnName());
    }
    if (!correlated) {
      return false;
    }
    found_correlated = true;
  }
  return found_correlated;
}

namespace {

void SkipSqlQuoted(std::string_view sql, size_t& i) {
  const char quote = sql[i++];
  while (i < sql.size()) {
    if (sql[i] == '\\' && quote != '`' && i + 1 < sql.size()) {
      i += 2;
    } else if (sql[i++] == quote) {
      break;
    }
  }
}

bool IsWordChar(char c) {
  return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_';
}

size_t MatchKeyword(std::string_view sql, size_t pos, std::string_view word) {
  if (pos + word.size() > sql.size()) {
    return std::string_view::npos;
  }
  if (pos > 0 && IsWordChar(sql[pos - 1])) {
    return std::string_view::npos;
  }
  if (pos + word.size() < sql.size() && IsWordChar(sql[pos + word.size()])) {
    return std::string_view::npos;
  }
  for (size_t k = 0; k < word.size(); ++k) {
    if (static_cast<char>(std::toupper(
            static_cast<unsigned char>(sql[pos + k]))) != word[k]) {
      return std::string_view::npos;
    }
  }
  return pos + word.size();
}

size_t SkipBlanks(std::string_view sql, size_t pos) {
  while (pos < sql.size()) {
    if (std::isspace(static_cast<unsigned char>(sql[pos])) != 0) {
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

bool SkipQuoteOrComment(std::string_view sql, size_t& i,
                        bool* was_quote = nullptr) {
  const char c = sql[i];
  if (c == '\'' || c == '"' || c == '`') {
    SkipSqlQuoted(sql, i);
    if (was_quote != nullptr) {
      *was_quote = true;
    }
    return true;
  }
  if ((c == '-' && sql.compare(i, 2, "--") == 0) ||
      (c == '/' && sql.compare(i, 2, "/*") == 0)) {
    i = SkipBlanks(sql, i);
    if (was_quote != nullptr) {
      *was_quote = false;
    }
    return true;
  }
  return false;
}

// T3834: bare integer ORDER BY items select output columns, so mix them into
// the template fingerprint so `ORDER BY 1` and `ORDER BY 2` never collide.
std::string OrderByOrdinalFingerprintSuffix(std::string_view sql) {
  std::string suffix;
  for (size_t i = 0; i < sql.size();) {
    if (SkipQuoteOrComment(sql, i)) {
      continue;
    }
    const size_t after_order = MatchKeyword(sql, i, "ORDER");
    if (after_order == std::string_view::npos) {
      ++i;
      continue;
    }
    const size_t after_by =
        MatchKeyword(sql, SkipBlanks(sql, after_order), "BY");
    if (after_by == std::string_view::npos) {
      i = after_order;
      continue;
    }
    size_t paren_depth = 0;
    bool key_start = true;
    std::string ordinals;
    for (size_t end = after_by; end < sql.size() && sql[end] != ';';) {
      bool was_quote = false;
      if (SkipQuoteOrComment(sql, end, &was_quote)) {
        if (was_quote) {
          key_start = false;
        }
        continue;
      }
      const char e = sql[end];
      if (e == '(' || e == ')') {
        if (e == '(') {
          ++paren_depth;
        } else if (paren_depth > 0) {
          --paren_depth;
        }
        key_start = false;
        ++end;
      } else if (e == ',') {
        if (paren_depth == 0) {
          key_start = true;
        }
        ++end;
      } else if (std::isdigit(static_cast<unsigned char>(e)) != 0 &&
                 !IsWordChar(sql[end - 1]) && sql[end - 1] != '.') {
        size_t de = end;
        while (de < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[de])) != 0) {
          ++de;
        }
        if (de == sql.size() || !IsWordChar(sql[de])) {
          if (paren_depth == 0 && key_start) {
            if (!ordinals.empty()) {
              ordinals.push_back(',');
            }
            ordinals.append(sql.substr(end, de - end));
          }
          key_start = false;
        }
        end = de;
      } else {
        if (std::isspace(static_cast<unsigned char>(e)) == 0) {
          key_start = false;
        }
        ++end;
      }
    }
    if (!ordinals.empty()) {
      suffix.append(ordinals);
      suffix.push_back('\n');
    }
    i = after_by;
  }
  return suffix;
}

bool ContainsStructOrProtoKeyword(std::string_view sql) {
  for (size_t i = 0; i < sql.size();) {
    if (SkipQuoteOrComment(sql, i)) {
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

bool ContainsForUpdateClause(std::string_view sql) {
  for (size_t i = 0; i < sql.size();) {
    if (SkipQuoteOrComment(sql, i)) {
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

void AppendTemplateFingerprintSuffixes(std::string_view sql, bool add_ordinals,
                                       SqlEngine::ForUpdateWaitMode wait_mode,
                                       std::string* fingerprint) {
  if (add_ordinals) {
    if (std::string s = OrderByOrdinalFingerprintSuffix(sql); !s.empty()) {
      *fingerprint += "\n--order-by-ordinal:" + s;
    }
  }
  if (wait_mode == SqlEngine::ForUpdateWaitMode::kNoWait &&
      ContainsForUpdateClause(sql)) {
    fingerprint->append("\n-- for-update-nowait");
  }
}

// Unwraps constant unary minus so `-1` hits the ordinal range check.
std::optional<int64_t> ConstantIntegerOrdinal(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    return (v.type == ValueType::kInt64 && !v.IsNull())
               ? std::optional<int64_t>(v.value.int_value)
               : std::nullopt;
  }
  if (expr->Type() == TypeTag::kUnaryExp) {
    const auto& u = expr->AsUnaryExpression();
    if (u.Op() != UnaryOperation::kMinus) {
      return std::nullopt;
    }
    const auto child = ConstantIntegerOrdinal(u.Child());
    if (!child || *child == std::numeric_limits<int64_t>::min()) {
      return std::nullopt;
    }
    return -*child;
  }
  return std::nullopt;
}

struct ParsedOrdinal {
  int64_t ordinal{0};
  std::optional<std::string> collation_spec;
  [[nodiscard]] bool InRange(size_t count) const noexcept {
    return ordinal >= 1 && std::cmp_less_equal(ordinal, count);
  }
  [[nodiscard]] size_t Index() const noexcept {
    return static_cast<size_t>(ordinal - 1);
  }
  [[nodiscard]] Expression Apply(Expression target,
                                 const Expression& orig = nullptr) const {
    if (collation_spec) {
      return ApplyCollationSpec(std::move(target), *collation_spec);
    }
    return orig ? ReapplyCollation(std::move(target), orig) : target;
  }
};

std::optional<ParsedOrdinal> ParseOrderByOrdinal(const Expression& expr) {
  if (auto ov = ConstantIntegerOrdinal(expr)) {
    return ParsedOrdinal{.ordinal = *ov, .collation_spec = {}};
  }
  if (auto col = AsCollatedOrdinal(expr)) {
    return ParsedOrdinal{.ordinal = col->ordinal,
                         .collation_spec = std::move(col->spec)};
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
    if (expr->Type() == TypeTag::kAggregateExp) {
      // ExpressionChildren only exposes Child() for aggregates; fold modifiers.
      const auto& agg = expr->AsAggregateExpression();
      bool any = false;
      Expression child = RewriteExpr(agg.Child(), &any);
      Expression sec = RewriteExpr(agg.SecondaryArg(), &any);
      auto trailing = agg.TrailingArgs();
      for (auto& e : trailing) {
        e = RewriteExpr(e, &any);
      }
      Expression wf =
          agg.HasWhereFilter() ? RewriteExpr(agg.WhereFilter(), &any) : nullptr;
      Expression hc = agg.Having() != AggregateHavingModifier::kNone
                          ? RewriteExpr(agg.HavingCondition(), &any)
                          : nullptr;
      auto order = agg.InnerOrderBy();
      for (auto& t : order) {
        t.expression = RewriteExpr(t.expression, &any);
      }
      auto inner_gb = agg.InnerGroupBy();
      for (auto& k : inner_gb) {
        k = RewriteExpr(k, &any);
      }
      if (!any) {
        return expr;
      }
      *changed = true;
      auto rb = std::make_shared<AggregateExpression>(
          agg.GetType(), std::move(child), agg.Distinct());
      rb->SetNullHandling(agg.GetNullHandling());
      if (sec) {
        rb->SetSecondaryArg(std::move(sec));
      }
      if (!trailing.empty()) {
        rb->SetTrailingArgs(std::move(trailing));
      }
      if (wf) {
        rb->SetWhereFilter(std::move(wf));
      }
      if (agg.Having() != AggregateHavingModifier::kNone) {
        rb->SetHaving(agg.Having(), std::move(hc));
      }
      if (!order.empty()) {
        rb->SetInnerOrderBy(std::move(order));
      }
      if (agg.InnerLimit()) {
        rb->SetInnerLimit(agg.InnerLimit());
      }
      if (!inner_gb.empty()) {
        rb->SetInnerGroupBy(std::move(inner_gb));
      }
      rb->SetArrayElementSqlType(agg.ArrayElementSqlType());
      return Expression{std::move(rb)};
    }
    if (expr->Type() == TypeTag::kLambdaExp) {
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
    if (expr->Type() == TypeTag::kQueryExp) {
      if (const auto& q = expr->AsQueryExpression().Query()) {
        FoldSelect(*q);
      }
    }
    auto children = ExpressionChildren(expr);
    bool any = false;
    for (auto& c : children) {
      c = RewriteExpr(c, &any);
    }
    if (expr->Type() == TypeTag::kFunctionCallExp) {
      const std::string& fn = expr->AsFunctionCallExpression().FuncName();
      const bool is_safe = fn.starts_with("safe.");
      const std::string_view base =
          is_safe ? std::string_view(fn).substr(5) : std::string_view(fn);
      auto mark = [&] {
        *changed = true;
        folded_any_ = true;
      };
      if (base == "current_timestamp" && children.empty()) {
        EnsurePinned();
        if (!pinned_utc_ts_.empty()) {
          mark();
          return ConstantValueExp(Value(std::string(pinned_utc_ts_)));
        }
      } else if ((base == "current_datetime" || base == "current_date" ||
                  base == "current_time") &&
                 children.size() <= 1) {
        EnsurePinned();
        if (!pinned_utc_ts_.empty()) {
          const std::string ef =
              base == "current_datetime"
                  ? "extract_datetime"
                  : (base == "current_date" ? "extract_date" : "extract_time");
          if (children.empty() ||
              (children[0] && children[0]->Type() == TypeTag::kConstantValue)) {
            Value tz = children.empty()
                           ? Value(GetDefaultTimeZone())
                           : children[0]->AsConstantValue().GetValue();
            if (auto val = ExecuteFunction(
                    ef, {Value(std::string(pinned_utc_ts_)), std::move(tz)});
                val.HasValue()) {
              mark();
              return ConstantValueExp(val.MoveValue());
            }
            if (!children.empty() && is_safe) {
              mark();
              return ConstantValueExp(Value());
            }
          } else if (children[0]) {
            mark();
            Expression ext = FunctionCallExp(
                ef, {ConstantValueExp(Value(std::string(pinned_utc_ts_))),
                     std::move(children[0])});
            return is_safe ? FunctionCallExp("nulliferror", {std::move(ext)})
                           : ext;
          }
        }
      }
    }
    if (!any) {
      return expr;
    }
    *changed = true;
    return WithExpressionChildren(expr, std::move(children));
  }

  void FoldNamed(NamedExpression& item, bool* any) {
    bool c = false;
    Expression orig = item.expression;
    Expression next = RewriteExpr(item.expression, &c);
    if (c) {
      if (item.name.empty() && orig) {
        item.name = orig->ToString();
      }
      item.expression = std::move(next);
      *any = true;
    }
  }

  void FoldSelect(SelectStatement& s) {
    if (!visited_.insert(&s).second) {
      return;
    }
    bool any = false;
    auto items = s.SelectList();
    for (auto& item : items) {
      FoldNamed(item, &any);
      if (item.star_modifiers && !item.star_modifiers->replace_items.empty()) {
        bool sc = false;
        StarModifiers upd = *item.star_modifiers;
        for (auto& r : upd.replace_items) {
          r.expression = RewriteExpr(r.expression, &sc);
        }
        if (sc) {
          item.star_modifiers =
              std::make_shared<const StarModifiers>(std::move(upd));
          any = true;
        }
      }
    }
    if (any) {
      s.SetSelectList(std::move(items));
    }
    auto fold_one = [&](const Expression& cur, auto setter) {
      bool c = false;
      if (Expression n = RewriteExpr(cur, &c); c) {
        (s.*setter)(std::move(n));
      }
    };
    fold_one(s.WhereClause(), &SelectStatement::SetWhereClause);
    fold_one(s.Having(), &SelectStatement::SetHaving);
    fold_one(s.Qualify(), &SelectStatement::SetQualify);
    auto fold_vec = [&](auto vec, auto setter) {
      bool c = false;
      for (auto& e : vec) {
        e = RewriteExpr(e, &c);
      }
      if (c) {
        (s.*setter)(std::move(vec));
      }
    };
    fold_vec(s.GroupBy(), &SelectStatement::SetGroupBy);
    fold_vec(s.DistinctOn(), &SelectStatement::SetDistinctOn);
    {
      bool c = false;
      auto ob = s.OrderBy();
      for (auto& t : ob) {
        t.expression = RewriteExpr(t.expression, &c);
      }
      if (c) {
        s.SetOrderBy(std::move(ob));
      }
    }
    {
      bool c = false;
      auto srcs = s.Sources();
      for (auto& src : srcs) {
        src.join_condition = RewriteExpr(src.join_condition, &c);
        src.unnest = RewriteExpr(src.unnest, &c);
        if (src.sample) {
          src.sample->size = RewriteExpr(src.sample->size, &c);
          if (src.sample->repeatable_seed) {
            *src.sample->repeatable_seed =
                RewriteExpr(*src.sample->repeatable_seed, &c);
          }
          for (auto& p : src.sample->partition_by) {
            p = RewriteExpr(p, &c);
          }
        }
      }
      if (c) {
        s.SetSources(std::move(srcs));
      }
    }
    select_rewrite_detail::ForEachDirectChildStatement(
        s, /*include_with=*/true, [&](const SelectStatement& ch) {
          FoldSelect(const_cast<SelectStatement&>(ch));
        });
  }

  void FoldInsert(InsertStatement& insert) {
    bool unused = false;
    for (auto& row : insert.MutableValues()) {
      for (Expression& val : row) {
        val = RewriteExpr(val, &unused);
      }
    }
    if (insert.Query()) {
      FoldSelect(*insert.Query());
    }
    auto& conflict = insert.MutableOnConflict();
    for (auto& [col, expr] : conflict.conflict_updates) {
      expr = RewriteExpr(expr, &unused);
    }
    conflict.conflict_where = RewriteExpr(conflict.conflict_where, &unused);
    for (NamedExpression& ret : insert.MutableReturning()) {
      FoldNamed(ret, &unused);
    }
  }

  void FoldUpdate(std::unique_ptr<Statement>& statement) {
    auto& upd = dynamic_cast<UpdateStatement&>(*statement);
    bool unused = false;
    for (auto& [col, expr] : upd.MutableSetClause()) {
      expr = RewriteExpr(expr, &unused);
    }
    if (upd.HasNestedDml()) {
      bool any = false;
      auto items = upd.NestedItems();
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
    bool wc = false;
    if (Expression nw = RewriteExpr(upd.WhereClause(), &wc); wc) {
      auto rb = std::make_unique<UpdateStatement>(
          upd.TableName(), upd.SetClause(), std::move(nw));
      rb->SetAlias(upd.Alias());
      rb->SetNestedItems(upd.NestedItems());
      rb->SetAssertRowsModified(upd.AssertRowsModified());
      statement = std::move(rb);
    }
  }

  void FoldDelete(std::unique_ptr<Statement>& statement) {
    auto& del = dynamic_cast<DeleteStatement&>(*statement);
    bool wc = false;
    if (Expression nw = RewriteExpr(del.WhereClause(), &wc); wc) {
      auto rb =
          std::make_unique<DeleteStatement>(del.TableName(), std::move(nw));
      rb->SetAlias(del.Alias());
      rb->SetAssertRowsModified(del.AssertRowsModified());
      statement = std::move(rb);
    }
  }

  void FoldMerge(std::unique_ptr<Statement>& statement) {
    auto& merge = dynamic_cast<MergeStatement&>(*statement);
    if (merge.Source()) {
      FoldSelect(*merge.Source());
    }
    bool any = false;
    auto clauses = merge.Clauses();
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
    bool oc = false;
    if (Expression no = RewriteExpr(merge.OnCondition(), &oc); oc) {
      auto rb =
          std::make_unique<MergeStatement>(merge.TargetTable(), merge.Source(),
                                           merge.SourceAlias(), std::move(no));
      rb->SetTargetAlias(merge.TargetAlias());
      rb->SetDesugaredFromUpdate(merge.DesugaredFromUpdate());
      rb->SetClauses(merge.Clauses());
      statement = std::move(rb);
    }
  }

  std::string pinned_utc_ts_;
  bool folded_any_{false};
  std::unordered_set<const SelectStatement*> visited_;
};

Expression CloneColumnValuesForDisplay(const Expression& expr) {
  return select_rewrite_detail::MapExpression(
      expr,
      [](const Expression& e) {
        const auto t = e->Type();
        return t == TypeTag::kBinaryExp || t == TypeTag::kUnaryExp ||
               t == TypeTag::kFunctionCallExp || t == TypeTag::kCaseExp ||
               t == TypeTag::kInExp || t == TypeTag::kArrayExp;
      },
      [](const Expression& e) -> Expression {
        return e->Type() == TypeTag::kColumnValue
                   ? ColumnValueExp(e->AsColumnValue().GetColumnName())
                   : e;
      });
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
  if (ParseExplain(sql_with_dollar_params).has_value() ||
      ContainsStructOrProtoKeyword(expanded.parse_sql)) {
    expanded.templatable = false;
  }
  if (!expanded.templatable) {
    return PrepareImpl(ctx, expanded.expanded_sql, /*begin_timer=*/true);
  }
  AppendTemplateFingerprintSuffixes(expanded.parse_sql, /*add_ordinals=*/true,
                                    for_update_wait_mode_,
                                    &expanded.fingerprint);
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
      // P3555: publish declared types so 0-row ANALYZE stays typed for JDBC.
      result_column_types_ = {ValueType::kVarChar, ValueType::kVarChar,
                              ValueType::kInt64};
      result_columns_.clear();
      try {
        StatusOr<Executor> executed = ExecuteAnalyze(*database_, ctx, *analyze);
        if (!executed.HasValue()) {
          const Status& failure = executed.GetStatus();
          if (!failure.GetMessage().empty()) {
            last_error_ = "ANALYZE failed: " + failure.GetMessage();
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

  std::unique_ptr<Statement> statement;
  bool cache_hit = false;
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
    if (ContainsStructOrProtoKeyword(query_sql)) {
      templated.templatable = false;
    }
    AppendTemplateFingerprintSuffixes(query_sql, templated.templatable,
                                      for_update_wait_mode_,
                                      &templated.fingerprint);
  }
  const bool catalog_clean = IsCatalogClean(ctx, *database_);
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
  // Read before parsing so a template is never stamped newer than its schema.
  const uint64_t template_epoch = database_->SchemaEpoch();
  if (!explain && templated.templatable && catalog_clean &&
      !has_session_local_defs && !bypass_template_cache_) {
    if (const auto cached =
            FindTemplate(templated.fingerprint, template_epoch)) {
      if (auto rebound = BindStatementLiterals(*cached, templated.parameters);
          rebound.HasValue()) {
        statement = rebound.MoveValue();
        cache_hit = true;
        PlanCacheStats().template_hits.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }
  static const bool plan_profile =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  auto log_profile = [](std::string_view label, auto begin) {
    if (plan_profile) {
      LOG(INFO) << "plan-profile: " << label << "="
                << std::chrono::duration<double, std::milli>(
                       std::chrono::steady_clock::now() - begin)
                       .count()
                << "ms";
    }
  };
  if (!statement) {
    const auto parse_begin = std::chrono::steady_clock::now();
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(query_sql);
    log_profile("parse-subprocess", parse_begin);
    if (!parsed.ok) {
      last_error_ = std::move(parsed.error);
      last_parse_failure_retryable_ = parsed.retryable;
      last_parse_input_offset_ =
          explain ? static_cast<size_t>(query_sql.data() - sql.data()) : 0;
      return finish(parsed.not_implemented ? Status::kNotImplemented
                                           : Status::kInvalidArgument);
    }
    try {
      auto ast = GoogleSqlAstParser::Parse(parsed.ast);
      if (!ast.HasValue()) {
        last_error_ = ast.GetStatus().GetMessage();
        return finish(ast.GetStatus());
      }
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
    if (const auto* sp =
            dynamic_cast<const SelectStatement*>(statement.get())) {
      const auto literal = [](const auto& self, const Expression& e) -> bool {
        if (!e) {
          return false;
        }
        if (e->Type() == TypeTag::kConstantValue) {
          return true;
        }
        if (e->Type() != TypeTag::kBinaryExp &&
            e->Type() != TypeTag::kUnaryExp) {
          return false;
        }
        return std::ranges::all_of(ExpressionChildren(e), [&](const auto& c) {
          return self(self, c);
        });
      };
      last_query_is_literal_constant_ =
          sp->Sources().empty() && sp->WithQueries().empty() &&
          sp->UnionAll().empty() && !sp->GetSetOperationTree() &&
          !sp->WhereClause() && sp->GroupBy().empty() && !sp->Having() &&
          !sp->Qualify() && sp->OrderBy().empty() && !sp->Distinct() &&
          !sp->HasDistinctOn() && !sp->HasLimit() && sp->Offset() == 0 &&
          !sp->WithTies() && !sp->ForUpdate() && !sp->AsStruct() &&
          !sp->SelectList().empty() &&
          std::ranges::all_of(sp->SelectList(), [&](const auto& item) {
            return literal(literal, item.expression);
          });
    }
  }
  if (explain) {
    // ExecuteExplain enforces statement timeouts itself; do not wrap in
    // finish().
    try {
      return ExecuteExplain(ctx, query_sql, *explain, std::move(statement),
                            explain_planning_start);
    } catch (const std::exception& error) {
      last_error_ = error.what();
      return finish(Status::kUnknown);
    }
  }

  if ((statement->Type() == StatementType::kUpdate &&
       dynamic_cast<const UpdateStatement&>(*statement).HasNestedDml()) ||
      (statement->Type() == StatementType::kSelect &&
       std::ranges::any_of(
           dynamic_cast<const SelectStatement&>(*statement).Sources(),
           [](const SelectSource& s) {
             return s.vector_search.has_value();
           }))) {
    templated.templatable = false;
  }
  if (templated.templatable && !cache_hit && catalog_clean &&
      !has_session_local_defs &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp() &&
      database_->SchemaEpoch() == template_epoch &&
      !force_relational_fallback_ && !bypass_template_cache_ &&
      !IsExplicitZeroLimit(*statement)) {
    if (auto rebound = BindStatementLiterals(*statement, templated.parameters);
        rebound.HasValue()) {
      RememberTemplate(templated.fingerprint, rebound.MoveValue(),
                       template_epoch);
      PlanCacheStats().template_fills.fetch_add(1, std::memory_order_relaxed);
    }
  }
  if (bind_parsed_literals && !cache_hit) {
    auto rebound = BindStatementLiterals(*statement, templated.parameters);
    if (!rebound.HasValue()) {
      last_error_ = rebound.GetStatus().GetMessage();
      return finish(rebound.GetStatus());
    }
    statement = rebound.MoveValue();
  }
  dml_fold_applied_ = false;
  ScopedFoldFingerprint fold_guard(templated.fingerprint, dml_fold_applied_);
  if (use_compiled_cache) {
    set_plan_cache_candidate(templated.fingerprint, templated.parameters);
  }
  PlanCacheCandidateGuard candidate_guard{this};
  if (StatementClockFolder clock_folder; clock_folder.Fold(statement)) {
    dml_fold_applied_ = true;
    plan_cache_fingerprint_.clear();
  }
  const auto prepare_stmt_begin = std::chrono::steady_clock::now();
  try {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        ctx.txn_.StatementDeadlineNs());
    StatusOr<Executor> result = PrepareStatement(ctx, std::move(statement));
    log_profile("prepare-statement", prepare_stmt_begin);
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
  const auto append_branches = [&](const auto& branches, const auto& kinds) {
    for (size_t i = 0; i < branches.size(); ++i) {
      terms.push_back(branches[i]);
      pair_kinds.push_back(i < kinds.size() ? kinds[i]
                                            : SetOperationKind::kUnionAll);
    }
  };
  if (tree != nullptr && tree->grouped) {
    terms.push_back(tree->first);
    append_branches(tree->branches, tree->kinds);
  } else {
    auto head = std::make_shared<SelectStatement>(select);
    head->ClearUnionAll();
    head->SetOrderBy({});
    head->SetLimit(std::nullopt);
    head->SetOffset(0);
    head->SetWithTies(false);
    terms.push_back(std::move(head));
    append_branches(select.UnionAll(), select.SetOperationKinds());
  }

  // Capture outer output names and disarm plan-cache fill before recursing.
  const std::vector<std::string> output_names = result_column_names_;
  clear_plan_cache_candidate();

  const bool can_short_circuit_disjoint_limit =
      tree != nullptr && tree->grouped && tree->disjoint_ordered_by_head &&
      !select.UnionDistinct() && FiniteLimit(select).has_value() &&
      std::ranges::all_of(pair_kinds, [](SetOperationKind k) {
        return k == SetOperationKind::kUnionAll;
      });
  const auto unify_setop_type = [](ValueType l,
                                   ValueType r) -> StatusOr<ValueType> {
    if (l == ValueType::kNull) {
      return r;
    }
    if (r == ValueType::kNull || l == r) {
      return l;
    }
    if ((l == ValueType::kInt64 && r == ValueType::kDouble) ||
        (l == ValueType::kDouble && r == ValueType::kInt64)) {
      return ValueType::kDouble;
    }
    if ((l == ValueType::kDate && r == ValueType::kVarChar) ||
        (r == ValueType::kDate && l == ValueType::kVarChar)) {
      return ValueType::kDate;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "set operation inputs have incompatible types");
  };
  const auto infer_expr_type = [](const auto& self,
                                  const Expression& expr) -> ValueType {
    if (!expr) {
      return ValueType::kNull;
    }
    if (expr->Type() == TypeTag::kConstantValue) {
      return expr->AsConstantValue().GetValue().type;
    }
    if (expr->Type() == TypeTag::kCastExp) {
      return expr->AsCastExpression().TargetValueType();
    }
    if (expr->Type() == TypeTag::kUnaryExp &&
        expr->AsUnaryExpression().Op() == UnaryOperation::kMinus) {
      return self(self, expr->AsUnaryExpression().Child());
    }
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& b = expr->AsBinaryExpression();
      const ValueType lt = self(self, b.Left());
      const ValueType rt = self(self, b.Right());
      if (lt == ValueType::kDouble || rt == ValueType::kDouble) {
        return ValueType::kDouble;
      }
      if (lt == ValueType::kInt64 && rt == ValueType::kInt64) {
        return ValueType::kInt64;
      }
    }
    return ValueType::kNull;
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
    ASSIGN_OR_RETURN(
        Executor, prepared,
        PrepareStatement(ctx, std::make_unique<SelectStatement>(*terms[i])));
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
    if (terms[i] && terms[i]->SelectList().size() == btypes.size()) {
      for (size_t c = 0; c < btypes.size(); ++c) {
        if (btypes[c] == ValueType::kNull) {
          btypes[c] = infer_expr_type(infer_expr_type,
                                      terms[i]->SelectList()[c].expression);
        }
      }
    }
    branch_executors.push_back(std::move(prepared));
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

  if (can_short_circuit_disjoint_limit) {
    const size_t target = select.Limit() + select.Offset();
    size_t accumulated = 0;
    std::vector<Executor> kept_execs;
    std::vector<std::vector<ValueType>> kept_types;
    ScopedEagerExecutionTimer eager_timer(*this);
    for (size_t i = 0; i < branch_executors.size(); ++i) {
      std::vector<Row> rows;
      DataChunk batch;
      while (branch_executors[i]->NextBatch(&batch) != 0) {
        if (ctx.txn_.HasStatementTimeout()) {
          RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        }
        for (size_t r = 0; r < batch.Size(); ++r) {
          Row row = batch.RowAt(r);
          for (size_t c = 0;
               c < std::min(unified_types.size(), row.values_.size()); ++c) {
            if (unified_types[c] == ValueType::kNull &&
                !row.values_[c].IsNull()) {
              unified_types[c] = row.values_[c].type;
            }
          }
          rows.push_back(std::move(row));
        }
      }
      RETURN_IF_FAIL(branch_executors[i]->GetStatus());
      accumulated += rows.size();
      kept_execs.push_back(std::make_shared<ConstantExecutor>(std::move(rows)));
      kept_types.push_back(std::move(branch_types[i]));
      if (accumulated >= target) {
        break;
      }
    }
    branch_executors = std::move(kept_execs);
    branch_types = std::move(kept_types);
    pair_kinds.resize(branch_executors.empty() ? 0
                                               : branch_executors.size() - 1);
  }

  std::vector<Plan> branch_plans;
  branch_plans.reserve(branch_executors.size());
  for (size_t i = 0; i < branch_executors.size(); ++i) {
    std::vector<Column> cols;
    cols.reserve(schema_width);
    for (size_t c = 0; c < schema_width; ++c) {
      cols.emplace_back(resolved_names[c], c < branch_types[i].size()
                                               ? branch_types[i][c]
                                               : ValueType::kNull);
    }
    branch_plans.push_back(std::make_shared<PreparedExecutorPlan>(
        std::move(branch_executors[i]), Schema("", std::move(cols))));
  }

  // INTERSECT binds tighter than UNION / EXCEPT.
  std::vector<Plan> folded_plans;
  std::vector<SetOperationKind> low_ops;
  folded_plans.reserve(branch_plans.size());
  low_ops.reserve(pair_kinds.size());
  folded_plans.push_back(std::move(branch_plans.front()));
  for (size_t i = 0; i + 1 < branch_plans.size(); ++i) {
    const SetOperationKind op = pair_kinds[i];
    if (op == SetOperationKind::kIntersect ||
        op == SetOperationKind::kIntersectAll) {
      folded_plans.back() = std::make_shared<SetOperationPlan>(
          std::vector<Plan>{std::move(folded_plans.back()),
                            std::move(branch_plans[i + 1])},
          op);
    } else {
      low_ops.push_back(op);
      folded_plans.push_back(std::move(branch_plans[i + 1]));
    }
  }
  Plan root_plan = std::move(folded_plans.front());
  for (size_t j = 1; j < folded_plans.size();) {
    const SetOperationKind op = low_ops[j - 1];
    std::vector<Plan> children{std::move(root_plan),
                               std::move(folded_plans[j++])};
    while (op == SetOperationKind::kUnionAll && j < folded_plans.size() &&
           low_ops[j - 1] == SetOperationKind::kUnionAll) {
      children.push_back(std::move(folded_plans[j++]));
    }
    root_plan = std::make_shared<SetOperationPlan>(std::move(children), op);
  }

  PipelineLoweringOptions opts;
  opts.capture_explain = capture_pipeline_explain_;
  opts.subquery_executor = MakeSubqueryExecutor();
  opts.custom_plan_lowerer = MakePreparedExecutorLowerer();
  auto apply_limit = [&] {
    if (select.HasLimit()) {
      opts.post_limit = select.Limit();
    }
    opts.post_offset = select.Offset();
  };
  if (!select.OrderBy().empty()) {
    std::vector<OocSortSink::KeySpec> sort_keys;
    sort_keys.reserve(select.OrderBy().size());
    for (const auto& term : select.OrderBy()) {
      Expression key = term.expression;
      std::optional<size_t> key_slot;
      if (auto ord = ParseOrderByOrdinal(key)) {
        if (!ord->InRange(resolved_names.size())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        const size_t idx = ord->Index();
        key = ord->Apply(ColumnValueExp(ColumnName(resolved_names[idx])), key);
        if (!ord->collation_spec &&
            CollationOfExpression(key) == Collation::kNone) {
          key_slot = idx;
        }
      }
      sort_keys.push_back(MakeSortKeySpec(std::move(key), term.ascending,
                                          term.nulls_first, key_slot));
    }
    if (select.WithTies()) {
      const size_t ties_limit = select.HasLimit()
                                    ? select.Limit()
                                    : std::numeric_limits<size_t>::max();
      root_plan = std::make_shared<TopNPlan>(
          std::move(root_plan), ToTopNKeys(sort_keys), ties_limit,
          select.Offset(), /*with_ties=*/true);
    } else {
      opts.post_sort_keys = std::move(sort_keys);
      apply_limit();
    }
  } else if (select.WithTies()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  } else if (select.HasLimit() || select.Offset() > 0) {
    apply_limit();
  }

  result_column_names_ = resolved_names;
  result_column_types_ = unified_types;
  result_columns_.clear();
  opts.requested_dop = PipelineRequestedDopForPlan(root_plan);
  return PipelineLowering::LowerToExecutor(root_plan, ctx, opts);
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
  for (const std::string& r : core.from_) {
    out << r << '\n';
  }
  std::vector<std::pair<std::string, std::string>> aliases(
      core.aliases_.begin(), core.aliases_.end());
  std::ranges::sort(aliases);
  for (const auto& [a, t] : aliases) {
    out << a << '=' << t << '\n';
  }
  out << (core.where_ ? core.where_->ToString() : "") << '\n';
  if (core.qualify_) {
    out << core.qualify_->ToString() << '\n';
  }
  for (const auto& e : core.outer_joins_) {
    out << e.right_index << ',' << static_cast<int>(e.join_kind) << ','
        << (e.on_condition ? e.on_condition->ToString() : "") << '\n';
  }
  return out.str();
}

bool SchemaHasColumn(const Schema& schema, const ColumnName& name) {
  if (name.name.empty() || name.name == "*") {
    return true;
  }
  int bare_matches = 0;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& c = schema.GetColumn(i).Name();
    if (!name.schema.empty()) {
      if (IdentifierEquals(c.schema, name.schema) &&
          IdentifierEquals(c.name, name.name)) {
        return true;
      }
    } else if (IdentifierEquals(c.name, name.name)) {
      ++bare_matches;
    }
  }
  return name.schema.empty() && bare_matches == 1;
}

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
    const int off = table_schema.Offset(
        ColumnName("", child->AsColumnValue().GetColumnName().name));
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
    const TypeTag t = child->ResultType(table_schema).GetType();
    return t == TypeTag::kInteger || t == TypeTag::kBigInt ||
           t == TypeTag::kDouble || t == TypeTag::kVarChar ||
           t == TypeTag::kDate || t == TypeTag::kBytes ||
           t == TypeTag::kNumeric;
  } catch (...) {
    return false;
  }
}

Expression RewriteTrivialSingleRowAggs(const Expression& expr,
                                       const Schema& qualified_schema,
                                       bool* saw_agg, bool* ok) {
  return MapExpression(
      expr, [&](const Expression&) { return *ok; },
      [&](const Expression& n) -> Expression {
        if (!*ok) {
          return n;
        }
        if (n->Type() == TypeTag::kQueryExp ||
            n->Type() == TypeTag::kWindowFunctionExp) {
          *ok = false;
          return n;
        }
        if (n->Type() == TypeTag::kAggregateExp) {
          const auto& agg = n->AsAggregateExpression();
          if (!IsSafeTrivialSingleRowAgg(agg, qualified_schema)) {
            *ok = false;
            return n;
          }
          *saw_agg = true;
          return agg.Child();
        }
        return n;
      });
}

// Reduces single-table `GROUP BY <PK/UNIQUE NOT NULL>` with only trivial
// single-row aggregates (MIN/MAX/ANY_VALUE) to a plain projection.
bool TryEliminatePrimaryKeyGroupBy(SelectStatement* select,
                                   TransactionContext& ctx) {
  if ((select == nullptr) || select->Sources().size() != 1 ||
      select->GroupBy().empty() || select->IsGroupAll() ||
      select->IsGroupByAll() || select->Having() || select->Qualify() ||
      select->AsStruct() || select->HasDistinctOn() || select->WithTies() ||
      !select->WithQueries().empty() || !select->UnionAll().empty() ||
      select->GetSetOperationTree() || select->ForUpdate() ||
      relational_detail::HasWindowFunctions(*select)) {
    return false;
  }
  const SelectSource& src = select->Sources().front();
  if (!IsPlainTableSource(src)) {
    return false;
  }
  auto tbl_or = ctx.GetTable(src.table);
  if (!tbl_or.HasValue() || !tbl_or.Value()) {
    return false;
  }
  const Table& table = *tbl_or.Value();
  const Schema& schema = table.GetSchema();
  const Schema qualified_schema = schema.WithName(SourceEffectiveName(src));

  std::unordered_set<slot_t> grouped_slots;
  grouped_slots.reserve(select->GroupBy().size());
  for (const Expression& key : select->GroupBy()) {
    const auto slot = ResolveTableSlot(src, schema, key);
    if (!slot) {
      return false;
    }
    grouped_slots.insert(*slot);
  }
  bool covers_unique_not_null_key = false;
  for (size_t i = 0; i < table.IndexCount() && !covers_unique_not_null_key;
       ++i) {
    const Index& idx = table.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.empty()) {
      continue;
    }
    covers_unique_not_null_key =
        std::ranges::all_of(idx.sc_.key_, [&](slot_t k) {
          if (!grouped_slots.contains(k) ||
              std::cmp_greater_equal(k, schema.ColumnCount())) {
            return false;
          }
          const Column& c = schema.GetColumn(k);
          return c.IsNotNull() && c.Type() != ValueType::kDouble;
        });
  }
  if (!covers_unique_not_null_key) {
    return false;
  }

  bool saw_agg = false;
  bool ok = true;
  auto new_select = select->SelectList();
  for (NamedExpression& item : new_select) {
    if (!item.expression || item.star_modifiers ||
        IsStarColumn(item.expression)) {
      return false;
    }
    item.expression = RewriteTrivialSingleRowAggs(
        item.expression, qualified_schema, &saw_agg, &ok);
    if (!ok) {
      return false;
    }
  }
  auto new_order = select->OrderBy();
  for (auto& term : new_order) {
    term.expression = RewriteTrivialSingleRowAggs(
        term.expression, qualified_schema, &saw_agg, &ok);
    if (!ok) {
      return false;
    }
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
          dynamic_cast<const ProjectionPlan&>(*plan).GetSource());
    case PlanKind::kSelection:
      return PlanTreeHasSort(dynamic_cast<const SelectionPlan&>(*plan).Src());
    case PlanKind::kRelationRename:
      return PlanTreeHasSort(
          dynamic_cast<const RelationRenamePlan&>(*plan).GetSource());
    case PlanKind::kLimit:
      return PlanTreeHasSort(dynamic_cast<const LimitPlan&>(*plan).Src());
    case PlanKind::kDistinct:
      return PlanTreeHasSort(dynamic_cast<const DistinctPlan&>(*plan).Child());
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
  if (!IsPlainTableSource(src)) {
    return false;
  }
  auto tbl_or = ctx.GetTable(src.table);
  if (!tbl_or.HasValue() || !tbl_or.Value()) {
    return false;
  }
  const Table& table = *tbl_or.Value();
  if (table.IndexCount() == 0) {
    return false;
  }
  const Schema& tbl_schema = table.GetSchema();
  const std::string& rel = core->from_.front();

  std::vector<slot_t> group_slots;
  std::unordered_set<slot_t> seen_slots;
  std::vector<Expression> group_order_exprs;
  group_slots.reserve(select.GroupBy().size());
  group_order_exprs.reserve(select.GroupBy().size());
  for (const Expression& g : select.GroupBy()) {
    const auto slot = ResolveTableSlot(src, tbl_schema, resolve_group_alias(g));
    if (!slot || !seen_slots.insert(*slot).second) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(*slot);
    const ValueType vt = col.Type();
    if (col.IsInterval() ||
        (vt != ValueType::kInt64 && vt != ValueType::kDate &&
         vt != ValueType::kVarChar && vt != ValueType::kBytes &&
         vt != ValueType::kNumeric)) {
      return false;
    }
    group_slots.push_back(*slot);
    group_order_exprs.push_back(
        ColumnValueExp(ColumnName(rel, col.Name().name)));
  }

  bool has_matching_index = false;
  for (size_t i = 0; i < table.IndexCount() && !has_matching_index; ++i) {
    const auto& key = table.GetIndex(i).sc_.key_;
    has_matching_index =
        key.size() >= group_slots.size() &&
        std::equal(group_slots.begin(), group_slots.end(), key.begin());
  }
  if (!has_matching_index) {
    return false;
  }

  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const auto& term = select.OrderBy()[i];
    if (!term.ascending) {
      return false;
    }
    const auto slot =
        ResolveTableSlot(src, tbl_schema, resolve_order_alias(term.expression));
    if (!slot || *slot != group_slots[i]) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(*slot);
    if (!term.nulls_first.value_or(true) && !col.IsNotNull()) {
      return false;
    }
    const Collation tc = CollationOfExpression(term.expression);
    const auto cc = static_cast<Collation>(col.GetCollation());
    const bool coll_ok =
        cc == Collation::kCaseInsensitive
            ? (tc == Collation::kCaseInsensitive || tc == Collation::kNone)
            : (tc != Collation::kCaseInsensitive);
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
      AnySelectOrOrderExpr(select, relational_detail::ContainsAggregate) ||
      relational_detail::ContainsAggregate(select.Having()) ||
      relational_detail::ContainsAggregate(select.Qualify());
  if (!grouped || select.Sources().empty()) {
    return Status::kSuccess;
  }

  std::vector<Column> combined_columns;
  for (const SelectSource& source : select.Sources()) {
    const bool is_derived = (derived_plans != nullptr) &&
                            !source.alias.empty() &&
                            derived_plans->contains(source.alias) &&
                            derived_plans->at(source.alias) != nullptr;
    if (!is_derived && (source.table.empty() || source.query || source.unnest ||
                        source.is_lateral || source.from_nested_join)) {
      return Status::kSuccess;
    }
    std::shared_ptr<Table> table_holder;
    const Schema* src_schema =
        ResolveSourceSchema(source, ctx, lifted, derived_plans, &table_holder);
    if (src_schema == nullptr) {
      return Status::kSuccess;
    }
    const std::string qualifier = SourceEffectiveName(source);
    const Schema qualified =
        qualifier.empty()
            ? *src_schema
            : relational_detail::QualifySchema(*src_schema, qualifier);
    for (size_t i = 0; i < qualified.ColumnCount(); ++i) {
      combined_columns.push_back(qualified.GetColumn(i));
    }
  }
  const Schema input_schema("", std::move(combined_columns));

  const auto canonicalize_expr = [&](const Expression& expr) -> std::string {
    if (!expr) {
      return {};
    }
    Expression norm = MapExpression(
        expr, [](const Expression&) { return true; },
        [&](const Expression& n) -> Expression {
          if (n->Type() != TypeTag::kColumnValue) {
            return n;
          }
          const ColumnName& col = n->AsColumnValue().GetColumnName();
          if (col.name.empty() || col.name == "*") {
            return n;
          }
          if (auto slot =
                  relational_detail::LocalColumnOffset(input_schema, col)) {
            return ColumnValueExp(
                ColumnName("", "$slot_" + std::to_string(*slot)));
          }
          return ColumnValueExp(
              ColumnName(AsciiToLower(col.schema), AsciiToLower(col.name)));
        });
    return (norm ? norm : expr)->ToString();
  };
  const std::function<Expression(const Expression&,
                                 std::unordered_set<std::string>&, bool)>
      substitute_aliases = [&](const Expression& expr,
                               std::unordered_set<std::string>& visited,
                               bool prefer_schema) -> Expression {
    return MapExpression(
        expr,
        [](const Expression& n) {
          return n->Type() != TypeTag::kAggregateExp &&
                 n->Type() != TypeTag::kQueryExp;
        },
        [&](const Expression& n) -> Expression {
          if (n->Type() != TypeTag::kColumnValue) {
            return n;
          }
          const ColumnName& col = n->AsColumnValue().GetColumnName();
          if (!col.schema.empty() ||
              (prefer_schema &&
               relational_detail::LocalColumnOffset(input_schema, col))) {
            return n;
          }
          const std::string lower = AsciiToLower(col.name);
          if (visited.contains(lower)) {
            return n;
          }
          Expression alias = FindSelectAlias(select.SelectList(), col.name);
          if (!alias) {
            return n;
          }
          visited.insert(lower);
          Expression replaced =
              substitute_aliases(alias, visited, prefer_schema);
          visited.erase(lower);
          return replaced;
        });
  };
  const auto unwrap_collate_once = [](const Expression& e) -> Expression {
    if (e && e->Type() == TypeTag::kFunctionCallExp) {
      const auto& call = e->AsFunctionCallExpression();
      if (IdentifierEquals(call.FuncName(), "collate") &&
          call.Args().size() == 2 && call.Args()[0]) {
        return call.Args()[0];
      }
    }
    return nullptr;
  };

  std::unordered_set<slot_t> grouped_slots;
  std::unordered_set<std::string> grouped_expr_strings;
  std::unordered_set<std::string> pk_grouped_relations;
  const auto register_group_expr = [&](const auto& self,
                                       const Expression& g) -> void {
    if (!g) {
      return;
    }
    grouped_expr_strings.insert(g->ToString());
    grouped_expr_strings.insert(canonicalize_expr(g));
    if (Expression inner = unwrap_collate_once(g)) {
      self(self, inner);
    }
    if (g->Type() != TypeTag::kColumnValue) {
      return;
    }
    const ColumnName& gcol = g->AsColumnValue().GetColumnName();
    if (auto slot = relational_detail::LocalColumnOffset(input_schema, gcol)) {
      grouped_slots.insert(*slot);
      const Column& meta = input_schema.GetColumn(*slot);
      if (IsUniqueNotNullKey(meta)) {
        pk_grouped_relations.insert(AsciiToLower(meta.Name().schema));
      }
      return;
    }
    if (!gcol.schema.empty()) {
      return;
    }
    const bool is_using =
        std::ranges::any_of(select.Sources(), [&](const SelectSource& src) {
          return std::ranges::any_of(src.using_columns, [&](const auto& uc) {
            return IdentifierEquals(uc, gcol.name);
          });
        });
    for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
      const ColumnName& cn = input_schema.GetColumn(i).Name();
      if (is_using && IdentifierEquals(cn.name, gcol.name)) {
        grouped_slots.insert(i);
      }
      if (IdentifierEquals(cn.schema, gcol.name)) {
        pk_grouped_relations.insert(AsciiToLower(gcol.name));
      }
    }
  };

  if (!select.IsGroupAll()) {
    for (const Expression& g : select.GroupBy()) {
      if (!g) {
        continue;
      }
      register_group_expr(register_group_expr, g);
      Expression u = g;
      while (Expression inner = unwrap_collate_once(u)) {
        u = std::move(inner);
      }
      if (u && u->Type() == TypeTag::kColumnValue &&
          u->AsColumnValue().GetColumnName().schema.empty()) {
        if (Expression alias = FindSelectAlias(
                select.SelectList(), u->AsColumnValue().GetColumnName().name)) {
          register_group_expr(register_group_expr, alias);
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
        const Expression star = UnwrapValueTableStar(proj.expression);
        if (IsStarColumn(star)) {
          const std::string& qual =
              star->AsColumnValue().GetColumnName().schema;
          for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
            if (qual.empty() ||
                IdentifierEquals(input_schema.GetColumn(i).Name().schema,
                                 qual)) {
              grouped_slots.insert(i);
            }
          }
        } else {
          register_group_expr(register_group_expr, proj.expression);
        }
      }
    }
  }

  const auto is_slot_grouped = [&](slot_t s) {
    return grouped_slots.contains(s) ||
           pk_grouped_relations.contains(
               AsciiToLower(input_schema.GetColumn(s).Name().schema));
  };
  const auto ungrouped_err = [](std::string_view clause,
                                const std::string& col) {
    return StatusError(StatusCode::kInvalidArgument,
                       std::string(clause) + " expression references column " +
                           col + " which is neither grouped nor aggregated");
  };
  const std::function<Status(const Expression&, std::string_view,
                             const StarModifiers*)>
      validate_expr = [&](const Expression& expr, std::string_view clause,
                          const StarModifiers* star_mods) -> Status {
    if (!expr || expr->Type() == TypeTag::kAggregateExp) {
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kWindowFunctionExp) {
      for (const Expression& c : ExpressionChildren(expr)) {
        if (!IsStarColumn(c)) {
          RETURN_IF_FAIL(validate_expr(c, clause, nullptr));
        }
      }
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kQueryExp) {
      return validate_expr(expr->AsQueryExpression().Test(), clause, nullptr);
    }
    if (grouped_expr_strings.contains(expr->ToString()) ||
        grouped_expr_strings.contains(canonicalize_expr(expr))) {
      return Status::kSuccess;
    }
    const Expression check = UnwrapValueTableStar(expr);
    if (check->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = check->AsColumnValue().GetColumnName();
      if (col.name.empty()) {
        return Status::kSuccess;
      }
      if (col.name == "*") {
        for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
          const ColumnName& cn = input_schema.GetColumn(i).Name();
          if (!col.schema.empty() && !IdentifierEquals(cn.schema, col.schema)) {
            continue;
          }
          if (star_mods && std::ranges::any_of(
                               star_mods->except_columns, [&](const auto& ex) {
                                 return IdentifierEquals(ex, cn.name);
                               })) {
            continue;
          }
          if (!is_slot_grouped(i)) {
            return ungrouped_err(clause, cn.name);
          }
        }
        return Status::kSuccess;
      }
      const auto slot = relational_detail::LocalColumnOffset(input_schema, col);
      if (!slot || is_slot_grouped(*slot)) {
        return Status::kSuccess;
      }
      return ungrouped_err(
          clause, col.schema.empty() ? col.name : col.schema + "." + col.name);
    }
    for (const Expression& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(validate_expr(child, clause, nullptr));
    }
    return Status::kSuccess;
  };

  for (const NamedExpression& proj : select.SelectList()) {
    RETURN_IF_FAIL(validate_expr(proj.expression, "SELECT list",
                                 proj.star_modifiers.get()));
  }
  const auto validate_clause = [&](const Expression& e, std::string_view name,
                                   bool prefer_schema) -> Status {
    if (!e) {
      return Status::kSuccess;
    }
    std::unordered_set<std::string> visited;
    return validate_expr(substitute_aliases(e, visited, prefer_schema), name,
                         nullptr);
  };
  RETURN_IF_FAIL(validate_clause(select.Having(), "HAVING", true));
  RETURN_IF_FAIL(validate_clause(select.Qualify(), "QUALIFY", false));
  for (const auto& term : select.OrderBy()) {
    RETURN_IF_FAIL(validate_clause(term.expression, "ORDER BY", false));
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
    const std::string relation = SourceEffectiveName(source);
    if (!seen_relations.insert(AsciiToLower(relation)).second) {
      last_error_ = "duplicate FROM relation; use distinct aliases";
      return Status::kInvalidArgument;
    }
    core.from_.push_back(relation);
    if (!source.alias.empty() && source.alias != source.table) {
      core.aliases_.emplace(source.alias, source.table);
    }
    AddJoinCondition(&core, source, source.join_condition, &where);
  }
  core.where_ = where ? where : ConstantValueExp(Value(true));

  const auto push_unique_col = [](std::vector<NamedExpression>& out,
                                  const ColumnName& col) {
    if (col.name == "*" || col.name.empty()) {
      return;
    }
    if (std::ranges::none_of(out, [&](const NamedExpression& e) {
          return e.expression &&
                 e.expression->Type() == TypeTag::kColumnValue &&
                 e.expression->AsColumnValue().GetColumnName() == col;
        })) {
      out.emplace_back("", ColumnValueExp(col));
    }
  };
  std::vector<NamedExpression> required;
  const auto require = [&](const Expression& expr) {
    if (!expr) {
      return;
    }
    if (const Expression star = UnwrapValueTableStar(expr);
        IsStarColumn(star)) {
      const std::string& qual = star->AsColumnValue().GetColumnName().schema;
      for (const SelectSource& src : select.Sources()) {
        if (!qual.empty() && !SourceMatchesQualifier(src, qual)) {
          continue;
        }
        std::shared_ptr<Table> holder;
        const Schema* s =
            ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
        if (!s) {
          continue;
        }
        const std::string rel = SourceEffectiveName(src);
        for (size_t i = 0; i < s->ColumnCount(); ++i) {
          push_unique_col(required,
                          ColumnName(rel, s->GetColumn(i).Name().name));
        }
      }
      return;
    }
    for (const ColumnName& col : expr->TouchedColumns()) {
      push_unique_col(required, col);
    }
  };
  for (const NamedExpression& item : select.SelectList()) {
    require(item.expression);
  }
  // GROUP BY/HAVING resolve FROM columns before SELECT aliases; ORDER
  // BY/QUALIFY resolve SELECT aliases first.
  const auto has_base_column = [&](std::string_view col_name) {
    const ColumnName probe("", std::string(col_name));
    return std::ranges::any_of(select.Sources(), [&](const SelectSource& src) {
      std::shared_ptr<Table> holder;
      const Schema* s =
          ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
      return s && s->Offset(probe) >= 0;
    });
  };
  const auto sub_aliases = [&](const Expression& expr, bool prefer_schema) {
    return MapExpression(
        expr, [](const Expression&) { return true; },
        [&](const Expression& n) -> Expression {
          if (n->Type() != TypeTag::kColumnValue) {
            return n;
          }
          const ColumnName& name = n->AsColumnValue().GetColumnName();
          if (!name.schema.empty() ||
              (prefer_schema && has_base_column(name.name))) {
            return n;
          }
          for (const NamedExpression& item : select.SelectList()) {
            if (!item.name.empty() && IdentifierEquals(item.name, name.name)) {
              return item.expression;
            }
          }
          return n;
        });
  };
  const auto substitute_aliases = [&](const Expression& e) {
    return sub_aliases(e, false);
  };
  const auto substitute_aliases_schema_first = [&](const Expression& e) {
    return sub_aliases(e, true);
  };
  for (const Expression& e : select.GroupBy()) {
    require(substitute_aliases_schema_first(e));
  }
  require(substitute_aliases_schema_first(select.Having()));
  require(substitute_aliases(select.Qualify()));
  for (const auto& term : select.OrderBy()) {
    require(substitute_aliases(term.expression));
  }
  if (required.empty()) {
    required.emplace_back("", ConstantValueExp(Value(true)));
  }
  core.select_ = std::move(required);

  RETURN_IF_FAIL(RewriteQueryData(&core, ctx, &last_error_));
  {
    // Flatten whole-row `__struct_json__` expressions first so table column
    // definition order is preserved for GroupedFinishExecutor.
    std::vector<NamedExpression> flat;
    flat.reserve(core.select_.size());
    const auto collect = [&](const auto& self, const Expression& e) -> void {
      if (!e) {
        return;
      }
      if (e->Type() == TypeTag::kColumnValue) {
        push_unique_col(flat, e->AsColumnValue().GetColumnName());
        return;
      }
      for (const Expression& ch : ExpressionChildren(e)) {
        self(self, ch);
      }
    };
    for (const NamedExpression& item : core.select_) {
      if (item.expression &&
          item.expression->Type() == TypeTag::kFunctionCallExp &&
          item.expression->AsFunctionCallExpression().FuncName() ==
              "__struct_json__") {
        collect(collect, item.expression);
      }
    }
    for (const NamedExpression& item : core.select_) {
      if (!item.expression) {
        continue;
      }
      if (item.expression->Type() == TypeTag::kConstantValue) {
        flat.push_back(item);
      } else {
        collect(collect, item.expression);
      }
    }
    if (flat.empty()) {
      flat.emplace_back("", ConstantValueExp(Value(true)));
    }
    core.select_ = std::move(flat);
  }
  auto statement = std::make_shared<SelectStatement>(select);
  std::vector<Column> output_columns = MakeNullColumns(result_column_names_);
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
  const char* route = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
  const std::string_view route_sv =
      (route != nullptr) ? std::string_view(route) : "";
  const bool explicit_cascades_route =
      force_cascades_grouped_route_ || route_sv == "cascades";
  const bool grouped_route_relational = [&] {
    if (force_cascades_grouped_route_ || route_sv.empty() ||
        route_sv == "cascades") {
      return false;
    }
    if (route_sv == "relational") {
      return true;
    }
    LOG(LogLevel::kWarn) << "unknown TINYLAMB_GROUPED_ROUTE=" << route
                         << ", using cascades default";
    return false;
  }();
  const bool grouped_pipeline_enabled =
      !force_relational_fallback_ && !GroupedPipelineDisabled() &&
      (OocGroupedPipelinePressureActive(explicit_cascades_route) ||
       (!grouped_route_relational &&
        SingleTableSupportsDefaultGroupedPipeline(select, ctx,
                                                  /*check_order_by=*/false)));
  // Bare non-grouped columns outside aggregates depend on the representative
  // row, which varies by access path; keep them on the relational route.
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
    std::unordered_set<ColumnName> grouped_cols;
    std::unordered_set<std::string> grouped_strs;
    if (!select.IsGroupAll()) {
      for (const Expression& g : select.GroupBy()) {
        const Expression rg = substitute_aliases_schema_first(g);
        if (!rg) {
          continue;
        }
        grouped_strs.insert(rg->ToString());
        if (rg->Type() == TypeTag::kColumnValue) {
          grouped_cols.insert(resolve_col(rg->AsColumnValue().GetColumnName()));
        }
      }
    }
    const auto has_ungrouped = [&](const auto& self,
                                   const Expression& e) -> bool {
      if (!e || e->Type() == TypeTag::kAggregateExp ||
          e->Type() == TypeTag::kQueryExp ||
          grouped_strs.contains(e->ToString())) {
        return false;
      }
      if (e->Type() == TypeTag::kColumnValue) {
        const ColumnName& col = e->AsColumnValue().GetColumnName();
        return col.name != "*" && !col.name.empty() &&
               !grouped_cols.contains(resolve_col(col));
      }
      return std::ranges::any_of(ExpressionChildren(e),
                                 [&](const auto& c) { return self(self, c); });
    };
    return std::ranges::any_of(select.SelectList(),
                               [&](const auto& i) {
                                 return has_ungrouped(has_ungrouped,
                                                      i.expression);
                               }) ||
           has_ungrouped(has_ungrouped,
                         substitute_aliases_schema_first(select.Having())) ||
           std::ranges::any_of(select.OrderBy(), [&](const auto& t) {
             return has_ungrouped(has_ungrouped,
                                  substitute_aliases(t.expression));
           });
  }();
  auto emit_relational = [&](const std::string& reason = {},
                             bool format_failure = false) {
    return OptimizeAndLowerRelational(
        statement, output_columns, ctx, capture_pipeline_explain_,
        MakeSubqueryExecutor(), reason, &last_error_, &result_column_types_,
        &result_columns_, format_failure);
  };
  const std::optional<size_t> finite_limit = FiniteLimit(select);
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
          } else if (dump_text.starts_with("  Pipeline: ")) {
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
    if (!core_plan_or.HasValue() ||
        !IsSimpleGroupedMemoShape(select, core.from_.size())) {
      return Status::kNotImplemented;
    }
    auto grouped = Optimizer::OptimizeGrouping(
        core, core_plan_or.Value(), select.GroupBy(), select.SelectList(), ctx,
        core_opt_options);
    if (grouped.HasValue() && grouped.Value()) {
      *derived_plan_out = std::move(grouped.Value());
      return Executor{};
    }
    return Status::kNotImplemented;
  }
  bool tried_grouped_pipeline = false;
  if (grouped_pipeline_enabled && !depends_on_representative_row) {
    if (const StatusOr<Plan>& pipe_core = optimize_core_once();
        pipe_core.HasValue()) {
      tried_grouped_pipeline = true;
      ASSIGN_OR_RETURN(
          Executor, grouped_exec,
          try_build_grouped_pipeline(statement, pipe_core.Value(), Plan{}));
      if (grouped_exec) {
        return grouped_exec;
      }
    }
  }
  if (grouped_route_relational || depends_on_representative_row) {
    if (auto rel = emit_relational(); rel.HasValue()) {
      return rel.MoveValue();
    }
  }
  const StatusOr<Plan>& core_plan_or = optimize_core_once();
  if (!core_plan_or.HasValue()) {
    return emit_relational(FormatOptimizerFallbackReason(
                               "Optimizer::Optimize", core_plan_or.GetStatus()),
                           /*format_failure=*/true);
  }
  Plan core_plan = core_plan_or.Value();
  if (IsSimpleGroupedMemoShape(select, core.from_.size())) {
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
  if (const auto* gb = dynamic_cast<const GroupByPlan*>(finish.get());
      !tried_grouped_pipeline && !GroupedPipelineDisabled() && gb != nullptr &&
      gb->Statement() != nullptr) {
    ASSIGN_OR_RETURN(
        Executor, grouped_exec,
        try_build_grouped_pipeline(gb->Statement(), core_plan, finish));
    if (grouped_exec != nullptr) {
      return grouped_exec;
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
bool StaticallyConstantArray(const Expression& e) {
  if (!e) {
    return false;
  }
  if (e->Type() == TypeTag::kConstantValue) {
    return true;
  }
  return e->Type() == TypeTag::kArrayExp &&
         std::ranges::all_of(ExpressionChildren(e), [](const Expression& c) {
           return c && c->Type() == TypeTag::kConstantValue;
         });
}

// Mirrors UnnestValueToRelation for constant-folded arrays; empty otherwise.
Schema InferUnnestOutputSchema(const SelectSource& source,
                               TransactionContext& ctx) {
  if (!source.unnest || !StaticallyConstantArray(source.unnest)) {
    return {"", {}};
  }
  auto evaluated = relational_detail::TryEvaluate(
      source.unnest, relational_detail::Scope{}, nullptr, ctx, {});
  if (!evaluated.HasValue() || !evaluated.Value().IsArray()) {
    return {"", {}};
  }
  const std::string rel_name = source.alias.empty() ? "unnest" : source.alias;
  SelectSource shape;
  shape.alias = rel_name;
  shape.offset_alias = source.offset_alias;
  const auto rel =
      relational_detail::UnnestValueToRelation(shape, evaluated.Value());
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
  for (const SelectSource& src : select.Sources()) {
    if (src.unnest || src.query || src.table.empty() ||
        select.IsRecursiveWith(src.table)) {
      continue;
    }
    if (select.WithQueries().contains(src.table)) {
      return StatusError(
          StatusCode::kNotImplemented,
          "non-recursive CTE " + src.table + " needs the relational route");
    }
    table_relations.push_back(SourceEffectiveName(src));
    if (!src.alias.empty() && src.alias != src.table) {
      table_aliases.emplace(src.alias, src.table);
    }
  }

  cascades::Memo memo;
  cascades::GroupId current_group = cascades::kInvalidGroup;
  std::vector<std::string> current_relations;
  if (!table_relations.empty()) {
    current_relations = table_relations;
    current_group = memo.Build(table_relations);
  }
  const auto ensure_dummy = [&] {
    if (current_group != cascades::kInvalidGroup) {
      return;
    }
    current_group = memo.EnsureDerivedGroup({}, "dummy");
    memo.AddExpression(current_group,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kDummyScan});
  };
  const auto push_node = [&](const std::string& tag,
                             cascades::LogicalExpression expr) {
    current_group = memo.EnsureDerivedGroup(current_relations, tag);
    memo.AddExpression(current_group, std::move(expr));
  };

  size_t unnest_idx = 0, apply_idx = 0, rec_cte_idx = 0;
  for (const SelectSource& src : select.Sources()) {
    if (src.unnest) {
      if (!select.WithQueries().empty() &&
          relational_detail::ContainsQuery(src.unnest)) {
        return StatusError(StatusCode::kNotImplemented,
                           "UNNEST subquery with outer CTEs needs the "
                           "relational route");
      }
      ensure_dummy();
      cascades::LogicalExpression logical{
          .operation = cascades::LogicalOperator::kUnnest,
          .children = {current_group},
          .predicate = src.unnest,
          .unnest_alias = src.alias.empty() ? "unnest" : src.alias,
          .offset_alias = src.offset_alias,
      };
      if (Schema out = InferUnnestOutputSchema(src, ctx);
          out.ColumnCount() > 0) {
        logical.output_schema = std::move(out);
      }
      push_node("unnest_" + std::to_string(unnest_idx++), std::move(logical));
    } else if (src.query) {
      // ApplyExecutor runs with an empty CTE map; keep outer CTEs relational.
      if (!select.WithQueries().empty()) {
        return StatusError(StatusCode::kNotImplemented,
                           "derived source with outer CTEs needs the "
                           "relational route");
      }
      ensure_dummy();
      const JoinKind jk =
          src.join_type == JoinType::kLeft    ? JoinKind::kLeftOuter
          : src.join_type == JoinType::kRight ? JoinKind::kRightOuter
          : src.join_type == JoinType::kFull  ? JoinKind::kFullOuter
                                              : JoinKind::kInner;
      const std::string alias = src.alias.empty() ? "subquery" : src.alias;
      push_node("apply_" + std::to_string(apply_idx++),
                cascades::LogicalExpression{
                    .operation = cascades::LogicalOperator::kApply,
                    .children = {current_group},
                    .table = alias,
                    .predicate = src.join_condition,
                    .join_type = static_cast<uint8_t>(jk),
                    .relational_statement = src.query,
                    .output_schema =
                        MakeQualifiedNullSchema(alias, src.query->SelectList()),
                });
    } else if (select.IsRecursiveWith(src.table)) {
      const std::string& cte_name = src.table;
      const std::string alias = SourceEffectiveName(src);
      const auto it = select.WithQueries().find(cte_name);
      if (it == select.WithQueries().end()) {
        return Status::kUnknown;
      }
      if (!RecursiveCteLiftable(select, cte_name)) {
        return StatusError(StatusCode::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " needs the dependency-ordered route");
      }
      if (current_group != cascades::kInvalidGroup) {
        return StatusError(StatusCode::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " joined with other sources needs the "
                               "relational route");
      }
      const RecursiveDepthSpec* depth = select.RecursiveDepthOf(cte_name);
      push_node(
          "rec_cte_" + std::to_string(rec_cte_idx++),
          cascades::LogicalExpression{
              .operation = cascades::LogicalOperator::kRecursiveCte,
              .children = {},
              .table = alias,
              .relational_statement = it->second,
              .output_schema = MakeQualifiedNullSchema(
                  alias, it->second->SelectList(), depth),
              .cte_name = cte_name,
              .depth_limit = (depth != nullptr) && depth->upper > 0
                                 ? static_cast<size_t>(depth->upper)
                                 : 0,
              .depth_spec = (depth != nullptr)
                                ? std::optional<RecursiveDepthSpec>(*depth)
                                : std::nullopt,
          });
    }
  }
  ensure_dummy();

  Expression filter_pred = select.WhereClause();
  for (const SelectSource& src : select.Sources()) {
    if (src.join_condition) {
      filter_pred =
          filter_pred ? BinaryExpressionExp(filter_pred, BinaryOperation::kAnd,
                                            src.join_condition)
                      : src.join_condition;
    }
  }
  if (filter_pred) {
    push_node("selection",
              cascades::LogicalExpression{
                  .operation = cascades::LogicalOperator::kSelection,
                  .children = {current_group},
                  .predicate = filter_pred});
  }

  const auto optimize_memo = [&]() -> std::optional<cascades::BestPlan> {
    cascades::RuleContext rc;
    rc.transaction = &ctx;
    for (const std::string& rel : table_relations) {
      const auto it = table_aliases.find(rel);
      const std::string& phys = it == table_aliases.end() ? rel : it->second;
      if (auto t = ctx.GetTable(phys); t.HasValue()) {
        rc.tables.emplace(rel, t.Value());
      }
      if (auto s = ctx.GetStats(phys); s.HasValue()) {
        rc.statistics.emplace(rel, s.Value());
      }
    }
    cascades::SearchEngine search(std::move(memo),
                                  cascades::RuleSet::Default());
    return search.Optimize(current_group, cascades::PhysicalProperties{},
                           DefaultImplementationRules(), rc);
  };

  if (!select.GroupBy().empty() || HasAnySelectAggregate(select) ||
      relational_detail::ContainsAggregate(select.Having())) {
    const auto best = optimize_memo();
    if (!best) {
      last_error_ = "cascades unnest core optimization failed";
      return Status::kNotImplemented;
    }
    Plan finish = std::make_shared<GroupByPlan>(
        best->plan, std::make_shared<SelectStatement>(select),
        Schema("", MakeNullColumns(result_column_names_)),
        !select.GroupBy().empty(), FiniteLimit(select));
    finish->SetExplainInfo(best->plan->ExplainInfo());
    PlanBase& finish_ref = *finish;
    return WithPlanExplain(finish_ref.EmitExecutor(ctx), std::move(finish),
                           &result_column_types_, &result_columns_);
  }

  const bool has_star = std::ranges::any_of(
      select.SelectList(),
      [](const NamedExpression& i) { return IsStarColumn(i.expression); });
  std::vector<NamedExpression> projection_items;
  if (has_star) {
    auto add_col = [&](const std::string& rel, const std::string& name) {
      projection_items.emplace_back(name,
                                    ColumnValueExp(ColumnName(rel, name)));
    };
    for (const SelectSource& src : select.Sources()) {
      if (src.unnest) {
        const std::string name = src.alias.empty() ? "unnest" : src.alias;
        if (Schema shape = InferUnnestOutputSchema(src, ctx);
            shape.ColumnCount() > 0) {
          for (size_t i = 0; i < shape.ColumnCount(); ++i) {
            add_col(name, shape.GetColumn(i).Name().name);
          }
        } else {
          add_col(name, name);
          if (!src.offset_alias.empty()) {
            add_col(name, src.offset_alias);
          }
        }
      } else if (select.IsRecursiveWith(src.table)) {
        const std::string rel = SourceEffectiveName(src);
        if (auto it = select.WithQueries().find(src.table);
            it != select.WithQueries().end()) {
          for (const auto& q : it->second->SelectList()) {
            add_col(rel, q.name);
          }
          if (const auto* d = select.RecursiveDepthOf(src.table)) {
            add_col(rel, d->column);
          }
        }
      } else if (!src.table.empty()) {
        const std::string rel = SourceEffectiveName(src);
        const auto it = table_aliases.find(rel);
        const std::string& phys = it == table_aliases.end() ? rel : it->second;
        if (auto found = ctx.GetTable(phys); found.HasValue()) {
          const Schema& s = found.Value()->GetSchema();
          for (size_t i = 0; i < s.ColumnCount(); ++i) {
            add_col(rel, s.GetColumn(i).Name().name);
          }
        }
      } else if (src.query) {
        const std::string rel = src.alias.empty() ? "subquery" : src.alias;
        for (const auto& q : src.query->SelectList()) {
          add_col(rel, q.name);
        }
      }
    }
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    result_column_names_.reserve(projection_items.size());
    for (const auto& item : projection_items) {
      result_column_names_.push_back(item.name);
    }
  } else {
    projection_items = select.SelectList();
  }

  // Rewrite `alias.field` references into UNNEST struct/proto element columns.
  std::vector<Expression> rewritten_order_expressions;
  {
    struct UnnestAliasInfo {
      std::string alias;
      std::string offset_alias;
      std::vector<std::string> direct_columns;
      bool has_flattened_struct{false};
    };
    std::vector<UnnestAliasInfo> unnest_aliases;
    for (const SelectSource& src : select.Sources()) {
      if (!src.unnest) {
        continue;
      }
      UnnestAliasInfo info{.alias = src.alias.empty() ? "unnest" : src.alias,
                           .offset_alias = src.offset_alias,
                           .direct_columns = {},
                           .has_flattened_struct = false};
      const Schema shape = InferUnnestOutputSchema(src, ctx);
      bool has_dotted = false, has_field = false;
      for (size_t i = 0; i < shape.ColumnCount(); ++i) {
        const std::string& col = shape.GetColumn(i).Name().name;
        info.direct_columns.push_back(col);
        if (col.find('.') != std::string::npos) {
          has_dotted = true;
        } else if (!IdentifierEquals(col, info.alias) &&
                   (info.offset_alias.empty() ||
                    !IdentifierEquals(col, info.offset_alias))) {
          has_field = true;
        }
      }
      info.has_flattened_struct = !has_dotted && has_field;
      unnest_aliases.push_back(std::move(info));
    }
    if (!unnest_aliases.empty()) {
      const auto rewrite = [&](const Expression& expr) {
        return MapExpression(
            expr, [](const Expression&) { return true; },
            [&](const Expression& n) -> Expression {
              if (n->Type() != TypeTag::kColumnValue) {
                return n;
              }
              const ColumnName& c = n->AsColumnValue().GetColumnName();
              if (c.schema.empty() || c.schema == "*" || c.name == "*") {
                return n;
              }
              for (const UnnestAliasInfo& info : unnest_aliases) {
                if (!IdentifierEquals(info.alias, c.schema) ||
                    IdentifierEquals(info.alias, c.name) ||
                    (!info.offset_alias.empty() &&
                     IdentifierEquals(info.offset_alias, c.name)) ||
                    std::ranges::any_of(info.direct_columns,
                                        [&](const auto& d) {
                                          return IdentifierEquals(d, c.name);
                                        })) {
                  continue;
                }
                // Known flattened STRUCTs error on missing fields;
                // dynamic/proto UNNESTs keep __get_field_safe so unset fields
                // stay NULL.
                return FunctionCallExp(
                    info.has_flattened_struct ? "get_field"
                                              : "__get_field_safe",
                    {ColumnValueExp(ColumnName(c.schema, c.schema)),
                     ConstantValueExp(Value(std::string(c.name)))});
              }
              return n;
            });
      };
      for (auto& item : projection_items) {
        item.expression = rewrite(item.expression);
      }
      for (const auto& ord : select.OrderBy()) {
        rewritten_order_expressions.push_back(rewrite(ord.expression));
      }
    }
  }

  const size_t visible_columns = projection_items.size();
  bool needs_hidden_order_columns = false;
  std::vector<NamedExpression> sort_keys;
  std::vector<bool> sort_ascending;
  std::vector<std::optional<bool>> sort_nulls_first;
  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const auto& term = select.OrderBy()[i];
    Expression ord_expr = rewritten_order_expressions.empty()
                              ? term.expression
                              : rewritten_order_expressions[i];
    if (!term.ordinal_resolved) {
      if (auto ord = ParseOrderByOrdinal(ord_expr)) {
        if (!ord->InRange(visible_columns) ||
            (ord->collation_spec &&
             !projection_items[ord->Index()].expression)) {
          last_error_ = "ORDER BY ordinal out of range";
          return Status::kInvalidArgument;
        }
        ord_expr = ord->Apply(projection_items[ord->Index()].expression);
      }
    }
    sort_ascending.push_back(term.ascending);
    sort_nulls_first.push_back(term.nulls_first);
    NamedExpression* matched =
        MatchProjectionForOrder(projection_items, ord_expr);
    if ((matched == nullptr) || matched->name.empty()) {
      const std::string hidden = "$order" + std::to_string(sort_keys.size());
      projection_items.emplace_back(hidden, ord_expr);
      sort_keys.emplace_back("", ColumnValueExp(ColumnName(hidden)));
      needs_hidden_order_columns = true;
    } else {
      sort_keys.emplace_back("", ColumnValueExp(ColumnName(matched->name)));
    }
  }
  if (select.Distinct() && needs_hidden_order_columns) {
    return Status::kNotImplemented;
  }

  push_node("projection",
            cascades::LogicalExpression{
                .operation = cascades::LogicalOperator::kProjection,
                .children = {current_group},
                .target_list = projection_items});
  if (select.Distinct()) {
    push_node("distinct", cascades::LogicalExpression{
                              .operation = cascades::LogicalOperator::kDistinct,
                              .children = {current_group}});
  }
  if (!select.OrderBy().empty()) {
    const bool use_topn = select.HasLimit() && select.Limit() != 0;
    cascades::LogicalExpression node{
        .operation = use_topn ? cascades::LogicalOperator::kTopN
                              : cascades::LogicalOperator::kSort,
        .children = {current_group},
        .target_list = std::move(sort_keys),
        .sort_ascending = std::move(sort_ascending),
        .sort_nulls_first = std::move(sort_nulls_first),
    };
    if (use_topn) {
      node.limit_count = select.Limit();
      node.limit_offset = select.Offset();
      node.with_ties = select.WithTies();
    }
    push_node(use_topn ? "topn" : "sort", std::move(node));
  }
  // LimitPlan treats limit_count == 0 as OFFSET-only; let relational handle it.
  if (select.HasLimit() && select.Limit() == 0) {
    return Status::kNotImplemented;
  }
  if ((select.HasLimit() || select.Offset() != 0) &&
      (!select.HasLimit() || select.OrderBy().empty())) {
    push_node("limit", cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kLimit,
                           .children = {current_group},
                           .limit_count = select.Limit(),
                           .limit_offset = select.Offset()});
  }

  const auto best = optimize_memo();
  if (!best) {
    last_error_ = "cascades unnest optimization failed";
    return Status::kNotImplemented;
  }
  Plan explain_plan = best->plan;
  PipelineLoweringOptions opts;
  opts.requested_dop = PipelineRequestedDopForPlan(explain_plan);
  opts.capture_explain = capture_pipeline_explain_;
  opts.subquery_executor = MakeSubqueryExecutor();
  if (needs_hidden_order_columns) {
    AppendVisiblePostProjection(&opts, best->plan->GetSchema(),
                                visible_columns);
  }
  ASSIGN_OR_RETURN(Executor, executor,
                   PipelineLowering::LowerToExecutor(explain_plan, ctx, opts));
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
  auto stmt_contains_vector_search = [](const auto& self,
                                        const SelectStatement& stmt) -> bool {
    bool found = false;
    auto check_expr = [&](const Expression& e) {
      if (found || !e) {
        return;
      }
      select_rewrite_detail::VisitExpressionQueryNodes(
          e, [&](const SelectStatement* sub) {
            if (!found && self(self, *sub)) {
              found = true;
            }
          });
    };
    for (const SelectSource& s : stmt.Sources()) {
      if (s.vector_search.has_value()) {
        return true;
      }
      check_expr(s.join_condition);
      check_expr(s.unnest);
      if (found) {
        return true;
      }
    }
    select_rewrite_detail::ForEachDirectChildStatement(
        stmt, /*include_with=*/true, [&](const SelectStatement& child) {
          if (!found && &child != &stmt && self(self, child)) {
            found = true;
          }
        });
    if (!found) {
      select_rewrite_detail::VisitStatementClauses(stmt, check_expr);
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
        AnySelectOrOrderExpr(*select, relational_detail::ContainsAggregate) ||
        relational_detail::ContainsAggregate(select->WhereClause()) ||
        relational_detail::ContainsAggregate(select->Having());
    if (select->Distinct() || select->HasDistinctOn() ||
        !select->GroupBy().empty() || select->IsGroupAll() ||
        select->IsGroupByAll() || select->Having() || select->Qualify() ||
        !select->UnionAll().empty() || select->GetSetOperationTree() ||
        select->ForUpdate() || select->WithTies() ||
        !select->WithQueries().empty() || select->AsStruct() || src.sample ||
        has_aggregate || relational_detail::HasWindowFunctions(*select)) {
      last_error_ =
          "VECTOR_SEARCH does not support DISTINCT, DISTINCT ON, GROUP BY, "
          "HAVING, QUALIFY, aggregates, window functions, set operations, "
          "FOR UPDATE, WITH TIES, WITH CTEs, AS STRUCT, or TABLESAMPLE";
      return StatusError(StatusCode::kNotImplemented, last_error_);
    }
    auto has_nested_vs = [&](const Expression& e) {
      bool found = false;
      select_rewrite_detail::VisitExpressionQueryNodes(
          e, [&](const SelectStatement* sub) {
            if (!found && stmt_contains_vector_search(
                              stmt_contains_vector_search, *sub)) {
              found = true;
            }
          });
      return found;
    };
    if (has_nested_vs(select->WhereClause()) ||
        AnySelectOrOrderExpr(*select, has_nested_vs)) {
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
      if (IdentifierEquals(base_schema.GetColumn(i).Name().name, spec.column)) {
        col_idx = static_cast<int>(i);
        break;
      }
    }
    auto fail = [&](StatusCode code, std::string msg) -> Status {
      last_error_ = std::move(msg);
      return StatusError(code, last_error_);
    };
    if (col_idx < 0) {
      return fail(StatusCode::kNotExists,
                  "VECTOR_SEARCH: column not found: " + spec.column);
    }
    const Column& vec_col = base_schema.GetColumn(col_idx);
    if (!vec_col.IsVector()) {
      return fail(StatusCode::kInvalidArgument,
                  "VECTOR_SEARCH: column is not VECTOR: " + spec.column);
    }
    std::string index_name = spec.index_name;
    if (index_name.empty()) {
      const auto* found = table.FindVectorIndexForColumn(col_idx);
      if (found == nullptr) {
        return fail(StatusCode::kNotExists,
                    "VECTOR_SEARCH: no vector index found on " + spec.table +
                        "(" + spec.column + ")");
      }
      index_name = found->sc.name_;
    } else {
      const auto* found = table.FindVectorIndex(index_name);
      if (found == nullptr) {
        return fail(StatusCode::kNotExists,
                    "VECTOR_SEARCH: vector index not found: " + index_name);
      }
      if (found->sc.key_.size() != 1 ||
          found->sc.key_[0] != static_cast<slot_t>(col_idx)) {
        return fail(StatusCode::kInvalidArgument,
                    "VECTOR_SEARCH: vector index " + index_name +
                        " does not index column " + spec.column);
      }
    }

    auto eval_const = [&](const Expression& e,
                          const char* label) -> StatusOr<Value> {
      try {
        return e->Evaluate(Row{}, Schema("", {}));
      } catch (const std::exception& ex) {
        return fail(
            StatusCode::kInvalidArgument,
            std::string("VECTOR_SEARCH ") + label + " error: " + ex.what());
      }
    };
    ASSIGN_OR_RETURN(Value, q_val, eval_const(spec.query, "query"));
    if (q_val.IsNull() || !q_val.IsVector()) {
      return fail(StatusCode::kInvalidArgument,
                  "VECTOR_SEARCH query must evaluate to a non-NULL VECTOR");
    }
    uint16_t q_dim = 0;
    RETURN_IF_FAIL(PeekVectorDimension(q_val.value.varchar_value, &q_dim));
    if (q_dim != vec_col.VectorDimension()) {
      return fail(StatusCode::kInvalidArgument,
                  "VECTOR_SEARCH query dimension mismatch");
    }
    ASSIGN_OR_RETURN(Value, k_val, eval_const(spec.top_k, "top_k"));
    if (k_val.IsNull() || k_val.type != ValueType::kInt64 ||
        k_val.value.int_value < 1) {
      return fail(StatusCode::kInvalidArgument,
                  "VECTOR_SEARCH top_k must be a positive integer");
    }
    ASSIGN_OR_RETURN(Value, ef_val, eval_const(spec.ef_search, "ef_search"));
    if (ef_val.IsNull() || ef_val.type != ValueType::kInt64 ||
        ef_val.value.int_value < 0) {
      return fail(StatusCode::kInvalidArgument,
                  "VECTOR_SEARCH ef_search must be a non-negative integer");
    }
    const auto top_k = static_cast<size_t>(k_val.value.int_value);
    const auto ef_search = static_cast<size_t>(ef_val.value.int_value);

    std::vector<Column> source_cols = SchemaColumns(base_schema);
    source_cols.emplace_back("distance", ValueType::kDouble);
    Schema source_schema(src.alias.empty() ? spec.table : src.alias,
                         std::move(source_cols));

    const bool refs_distance = AnyExpressionNode(
        select->WhereClause(),
        [](const Expression& n) {
          return n->Type() == TypeTag::kColumnValue &&
                 IdentifierEquals(n->AsColumnValue().GetColumnName().name,
                                  "distance");
        },
        /*descend_query=*/false);
    const Expression pushed_where =
        refs_distance ? Expression{} : select->WhereClause();
    const Expression post_where =
        refs_distance ? select->WhereClause() : Expression{};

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

    const auto is_star_item = [&](const NamedExpression& item) {
      if (!item.expression) {
        return true;
      }
      if (!IsStarColumn(item.expression)) {
        return false;
      }
      const std::string& q =
          item.expression->AsColumnValue().GetColumnName().schema;
      return q.empty() || IdentifierEquals(q, source_schema.Name()) ||
             IdentifierEquals(q, spec.table);
    };

    std::vector<NamedExpression> proj_exprs;
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    const auto push_result_col = [&](const std::string& name, const Column& c) {
      result_column_names_.push_back(name);
      result_column_types_.push_back(c.Type());
      result_columns_.push_back(c);
    };
    const auto append_expanded_source =
        [&](const NamedExpression* star_item) -> Status {
      if (star_item && star_item->star_modifiers) {
        std::unordered_set<std::string> res_ex, res_rep;
        const size_t before = proj_exprs.size();
        ExpandStarWithModifiers(*star_item, std::string(source_schema.Name()),
                                source_schema, &proj_exprs, &res_ex, &res_rep);
        if (!StarModifiersComplete(*star_item->star_modifiers, res_ex,
                                   res_rep)) {
          last_error_ = "star modifier column not present in any FROM relation";
          return Status::kInvalidArgument;
        }
        for (size_t idx = before; idx < proj_exprs.size(); ++idx) {
          const std::string& nm = proj_exprs[idx].name;
          const Column* fc = FindColumnCi(source_schema, nm);
          push_result_col(nm, fc ? *fc : Column(nm, ValueType::kNull));
        }
        return Status::kSuccess;
      }
      for (size_t i = 0; i < source_schema.ColumnCount(); ++i) {
        const Column& c = source_schema.GetColumn(i);
        proj_exprs.emplace_back(c.Name().name);
        push_result_col(c.Name().name, c);
      }
      return Status::kSuccess;
    };

    const bool identity_projection =
        select->SelectList().empty() ||
        (select->SelectList().size() == 1 &&
         is_star_item(select->SelectList().front()) &&
         !select->SelectList().front().star_modifiers);
    if (identity_projection) {
      RETURN_IF_FAIL(append_expanded_source(nullptr));
    } else {
      for (const NamedExpression& item : select->SelectList()) {
        if (is_star_item(item)) {
          RETURN_IF_FAIL(append_expanded_source(&item));
          continue;
        }
        proj_exprs.push_back(item);
        std::string out_name = item.name;
        Column out_col(out_name, ValueType::kNull);
        if (item.expression->Type() == TypeTag::kColumnValue) {
          const std::string& ref =
              item.expression->AsColumnValue().GetColumnName().name;
          if (out_name.empty()) {
            out_name = ref;
          }
          if (const Column* fc = FindColumnCi(source_schema, ref)) {
            out_col = *fc;
          }
        } else if (auto dim = ExtractCastVectorDimension(item.expression)) {
          out_col = Column(out_name, ValueType::kBytes);
          out_col.SetVectorDimension(*dim);
        } else {
          ValueType vt = ValueType::kNull;
          try {
            switch (item.expression->ResultType(source_schema).GetType()) {
              case TypeTag::kInteger:
              case TypeTag::kBigInt:
                vt = ValueType::kInt64;
                break;
              case TypeTag::kDouble:
                vt = ValueType::kDouble;
                break;
              case TypeTag::kNumeric:
                vt = ValueType::kNumeric;
                break;
              case TypeTag::kVarChar:
                vt = ValueType::kVarChar;
                break;
              case TypeTag::kBytes:
                vt = ValueType::kBytes;
                break;
              case TypeTag::kDate:
                vt = ValueType::kDate;
                break;
              case TypeTag::kArray:
                vt = ValueType::kArray;
                break;
              default:
                break;
            }
          } catch (const std::exception&) {
            vt = ValueType::kNull;
          }
          out_col = Column(out_name, vt);
        }
        push_result_col(out_name, out_col);
      }
    }

    if (!select->OrderBy().empty()) {
      std::vector<OocSortSink::KeySpec> keys;
      keys.reserve(select->OrderBy().size());
      for (const auto& ord : select->OrderBy()) {
        Expression expr = ord.expression;
        if (!ord.ordinal_resolved) {
          if (auto po = ParseOrderByOrdinal(expr)) {
            if (!po->InRange(proj_exprs.size())) {
              last_error_ = "ORDER BY ordinal out of range";
              return Status::kInvalidArgument;
            }
            expr = po->Apply(proj_exprs[po->Index()].expression);
          }
        }
        expr = MapExpression(
            expr,
            [](const Expression& n) {
              return n->Type() == TypeTag::kFunctionCallExp;
            },
            [&](const Expression& n) -> Expression {
              if (n->Type() != TypeTag::kColumnValue) {
                return n;
              }
              const ColumnName& cn = n->AsColumnValue().GetColumnName();
              if (!cn.schema.empty() || FindColumnCi(source_schema, cn.name)) {
                return n;
              }
              Expression alias = FindSelectAlias(proj_exprs, cn.name);
              return alias ? alias : n;
            });
        keys.push_back(
            MakeSortKeySpec(std::move(expr), ord.ascending, ord.nulls_first));
      }
      ASSIGN_OR_RETURN(
          Executor, sorted_exec,
          LowerExecutorWithSort(std::move(exec), source_schema, std::move(keys),
                                ctx, capture_pipeline_explain_,
                                MakeSubqueryExecutor(), "VectorIndexScan"));
      exec = std::move(sorted_exec);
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
  // FOR UPDATE requires a single base table so every row has a lockable pos.
  const bool for_update = select->ForUpdate();
  if (for_update) {
    const SelectSource* only =
        select->Sources().size() == 1 ? &select->Sources().front() : nullptr;
    if ((only == nullptr) || only->query || only->unnest || only->is_lateral ||
        only->table.empty() || only->sample || !select->WithQueries().empty() ||
        !select->UnionAll().empty() || select->GetSetOperationTree() ||
        select->Distinct() || select->HasDistinctOn() ||
        !select->GroupBy().empty() || HasAnySelectAggregate(*select) ||
        select->Having() || select->Qualify() ||
        relational_detail::HasWindowFunctions(*select)) {
      last_error_ =
          "SELECT ... FOR UPDATE requires a single base table with no "
          "join, aggregate, DISTINCT, GROUP BY, HAVING, QUALIFY, "
          "window function, set operation, UNNEST, LATERAL, sampled source, "
          "or CTE";
      return Status(Status::kInvalidArgument, last_error_);
    }
  }
  using SF = StatementFeatures;
  const auto has_all = [](uint32_t f, uint32_t mask) {
    return (f & mask) == mask;
  };
  // Skip AST rewrites under force_relational_fallback_ for differential tests.
  if (!force_relational_fallback_) {
    const uint32_t f = ComputeStatementFeatures(*select);
    bool structural = false, vol = false;
    if ((f & SF::kHasNot) != 0U) {
      (void)CanonicalizeTwoValuedNegations(select.get());
    }
    if ((f & SF::kHasGroupBy) != 0U) {
      structural |= CanonicalizeSelectAliasGroupBy(select.get(), ctx);
      structural |= PruneRedundantGroupByKeys(select.get());
    }
    if (has_all(f, SF::kHasMultiSource | SF::kHasOuterJoin) &&
        PullInnerJoinsBeforeLeftJoins(select.get(), ctx)) {
      ++inner_prefix_pullups_;
      structural = true;
    }
    if (has_all(f, SF::kHasMultiSource | SF::kHasUnion)) {
      vol |= RewriteDistributeJoinOverUnionAll(select.get(), ctx);
    }
    if ((f & SF::kHasQualify) != 0U) {
      structural |= PushPartitionOnlyQualifyToWhere(select.get());
    }
    if ((f & SF::kHasSubquery) != 0U) {
      vol |= RewriteCorrelatedPositiveCountToInSubquery(select.get(), ctx);
    }
    if (vol) {
      dml_fold_applied_ = true;
    }
    if (vol || structural) {
      clear_plan_cache_candidate();
    }
  }
  uint32_t features = ComputeStatementFeatures(*select);
  if ((features & SF::kHasGroupBy) != 0U) {
    (void)ReduceGroupByFunctionalDependencies(select.get(), ctx);
  }
  if ((features & SF::kHasWith) != 0U) {
    (void)InlineSingleUseGroupedCtes(select.get(), ctx);
    (void)InlineSingleUseCtes(select.get());
    features = ComputeStatementFeatures(*select);
  }
  if (((features & SF::kHasDerivedSource) != 0U) &&
      HoistDuplicateDerivedTablesToCte(select.get())) {
    clear_plan_cache_candidate();
    features |= SF::kHasWith;
  }
  LiftedCtes lifted;
  if ((features & SF::kHasWith) != 0U) {
    cte_restriction_pushdowns_ += PushSharedCteRestrictions(select.get(), ctx);
    const size_t before = cte_materialization_attempts_;
    ScopedEagerExecutionTimer cte_timer(*this, /*auto_commit=*/false);
    MaterializeCtes(select.get(), ctx, &lifted);
    if (cte_materialization_attempts_ > before) {
      cte_timer.Commit();
    }
    LiftRecursiveCtes(select.get(), &lifted);
  } else {
    lifted.fully_covered = true;
  }
  if ((features & SF::kHasDerivedSource) != 0U) {
    (void)FlattenDerivedSources(select.get(), ctx, &lifted);
    (void)DecorrelateSingleTableLaterals(select.get(), ctx);
  }
  if ((features & SF::kHasDistinct) != 0U) {
    (void)StripIdempotentDistinctAggregates(select.get());
  }
  if (has_all(features, SF::kHasDerivedSource | SF::kHasMultiSource)) {
    if (const size_t fused = FuseSiblingDerivedAggregates(select.get());
        fused > 0) {
      fused_sibling_aggregates_ += fused;
      clear_plan_cache_candidate();
    }
  }
  if ((features & SF::kHasHaving) != 0U) {
    (void)PushHavingExtremumBounds(select.get(), ctx);
  }
  if ((features & SF::kHasOuterJoin) != 0U) {
    ReduceOuterJoins(select.get(), &ctx);
    (void)EliminateUnusedOuterJoinsForIdempotentResult(select.get(), ctx);
  }
  if (!force_relational_fallback_) {
    features = ComputeStatementFeatures(*select);
    bool post_vol = has_all(features, SF::kHasGroupBy | SF::kHasDerivedSource |
                                          SF::kHasUnion) &&
                    BypassDisjointUnionGroupBy(select.get());
    if ((features & SF::kHasOr) != 0U) {
      post_vol |= FactorAndEnvelopeDisjunctiveWhere(select.get(), ctx);
    }
    if ((features & SF::kHasSubquery) != 0U) {
      post_vol |= DecorrelateCorrelatedSumComparisons(select.get(), ctx);
      post_vol |= RewriteCorrelatedPositiveCountToInSubquery(select.get(), ctx);
    }
    if ((features & SF::kHasMultiSource) != 0U) {
      post_vol |= SynthesizeTransitiveEquijoins(select.get(), ctx);
    }
    if (post_vol) {
      dml_fold_applied_ = true;
      clear_plan_cache_candidate();
    }
  }
  const auto matches_source = [&](std::string_view qualifier) {
    return std::ranges::any_of(select->Sources(), [&](const SelectSource& s) {
      return SourceMatchesQualifier(s, qualifier);
    });
  };
  for (const NamedExpression& item : select->SelectList()) {
    const Expression cand = UnwrapValueTableStar(item.expression);
    if (!IsStarColumn(cand)) {
      continue;
    }
    const std::string& q = cand->AsColumnValue().GetColumnName().schema;
    if (!q.empty() && !matches_source(q)) {
      last_error_ = "unknown relation in select list: " + q + ".*";
      return StatusError(StatusCode::kNotExists, last_error_);
    }
  }
  // Bind every referenced base table up front, including nested subqueries.
  std::unordered_map<std::string, size_t> referenced_tables;
  relational_detail::CountStatementTables(*select, &referenced_tables);
  for (const auto& [table_name, _] : referenced_tables) {
    if (auto table = ctx.GetTable(table_name); !table.HasValue()) {
      last_error_ = "table " + table_name + " not found";
      return table.GetStatus();
    }
  }
  // Drop `* EXCEPT(...)` covering every column of a single base table when
  // other select items remain (e.g. UNPIVOT consuming all input columns).
  {
    const auto prune = [&](auto& self, SelectStatement* stmt) -> void {
      if (!stmt) {
        return;
      }
      if (stmt->Sources().size() == 1 && stmt->SelectList().size() > 1) {
        const SelectSource& src = stmt->Sources()[0];
        auto tbl = (!src.table.empty() && !src.query && !src.unnest)
                       ? ctx.GetTable(src.table)
                       : StatusOr<std::shared_ptr<Table>>(Status::kNotExists);
        if (tbl.HasValue() && tbl.Value()->GetSchema().ColumnCount() > 0) {
          const Schema& schema = tbl.Value()->GetSchema();
          std::unordered_set<std::string> cols;
          cols.reserve(schema.ColumnCount());
          for (size_t i = 0; i < schema.ColumnCount(); ++i) {
            cols.insert(AsciiToLower(schema.GetColumn(i).Name().name));
          }
          std::vector<NamedExpression> kept;
          kept.reserve(stmt->SelectList().size());
          for (const NamedExpression& item : stmt->SelectList()) {
            bool drop = false;
            if (item.name.empty() && IsStarColumn(item.expression) &&
                item.expression->AsColumnValue()
                    .GetColumnName()
                    .schema.empty() &&
                item.star_modifiers &&
                item.star_modifiers->replace_items.empty() &&
                !item.star_modifiers->except_columns.empty()) {
              std::unordered_set<std::string> matched;
              bool valid = true;
              for (const std::string& ex :
                   item.star_modifiers->except_columns) {
                std::string le = AsciiToLower(ex);
                if (!cols.contains(le)) {
                  valid = false;
                  break;
                }
                matched.insert(std::move(le));
              }
              drop = valid && matched.size() == cols.size();
            }
            if (!drop) {
              kept.push_back(item);
            }
          }
          if (!kept.empty() && kept.size() < stmt->SelectList().size()) {
            stmt->SetSelectList(std::move(kept));
          }
        }
      }
      select_rewrite_detail::ForEachDirectChildStatement(
          *stmt, /*include_with=*/false, [&](const SelectStatement& ch) {
            self(self, const_cast<SelectStatement*>(&ch));
          });
    };
    prune(prune, select.get());
  }
  const auto unwrap_source_star =
      [&](const Expression& expr) -> std::optional<ColumnName> {
    bool wrapped = false;
    const Expression cand = UnwrapValueTableStar(expr, true, &wrapped);
    if (!IsStarColumn(cand)) {
      return std::nullopt;
    }
    const ColumnName& col = cand->AsColumnValue().GetColumnName();
    if (wrapped && !col.schema.empty() && !matches_source(col.schema)) {
      return std::nullopt;
    }
    return col;
  };
  const bool select_has_star = std::ranges::any_of(
      select->SelectList(), [&](const NamedExpression& item) {
        return unwrap_source_star(item.expression).has_value();
      });
  if (!select->Sources().empty() &&
      (select->IsGroupByAll() ||
       ((!select->GroupBy().empty() || select->IsGroupAll()) &&
        select_has_star))) {
    const bool has_using = std::ranges::any_of(
        select->Sources(),
        [](const SelectSource& s) { return !s.using_columns.empty(); });
    const bool has_unqual_star = std::ranges::any_of(
        select->SelectList(), [&](const NamedExpression& item) {
          auto star = unwrap_source_star(item.expression);
          return star && star->schema.empty();
        });
    const uint64_t db_id = database_->CatalogInstanceId();
    const bool all_plain_tables =
        std::ranges::all_of(select->Sources(), [&](const SelectSource& s) {
          if (s.table.empty() || s.query || s.unnest ||
              LookupProtoTypeForTable(db_id, s.table)) {
            return false;
          }
          return std::ranges::none_of(
              select->WithQueries(), [&](const auto& kv) {
                return IdentifierEquals(kv.first, s.table) && kv.second &&
                       !ExtractProtoValueTableTypeFromSelect(*kv.second, db_id)
                            .empty();
              });
        });
    if (all_plain_tables && !(has_using && has_unqual_star)) {
      const bool single_source = select->Sources().size() == 1;
      std::vector<NamedExpression> expanded;
      bool ok = true;
      for (const NamedExpression& item : select->SelectList()) {
        auto star = unwrap_source_star(item.expression);
        if (!star) {
          expanded.push_back(item);
          continue;
        }
        std::unordered_set<std::string> res_ex, res_rep;
        bool matched = false;
        for (const SelectSource& s : select->Sources()) {
          if (!star->schema.empty() &&
              !SourceMatchesQualifier(s, star->schema)) {
            continue;
          }
          auto table = ctx.GetTable(s.table);
          if (!table.HasValue()) {
            ok = false;
            break;
          }
          matched = true;
          const std::string rel = SourceEffectiveName(s);
          const Schema& sc = table.Value()->GetSchema();
          if (item.star_modifiers) {
            ExpandStarWithModifiers(item, rel, sc, &expanded, &res_ex,
                                    &res_rep);
          } else {
            for (size_t i = 0; i < sc.ColumnCount(); ++i) {
              const std::string& cn = sc.GetColumn(i).Name().name;
              expanded.emplace_back(
                  cn, ColumnValueExp(single_source ? ColumnName(cn)
                                                   : ColumnName(rel, cn)));
            }
          }
        }
        if (!ok || !matched) {
          ok = false;
          break;
        }
        if (item.star_modifiers &&
            !StarModifiersComplete(*item.star_modifiers, res_ex, res_rep)) {
          last_error_ = "star modifier column not present in any FROM relation";
          return Status::kInvalidArgument;
        }
      }
      if (ok && !expanded.empty()) {
        if (select->IsGroupByAll()) {
          std::vector<Expression> keys;
          keys.reserve(expanded.size());
          for (const NamedExpression& item : expanded) {
            if (item.expression &&
                !relational_detail::ContainsAggregate(item.expression) &&
                item.expression->Type() != TypeTag::kWindowFunctionExp &&
                item.expression->Type() != TypeTag::kConstantValue) {
              keys.push_back(item.expression);
            }
          }
          select->SetGroupBy(std::move(keys));
          select->SetGroupByAll(false);
        }
        select->SetSelectList(std::move(expanded));
        if (!select->OrderBy().empty()) {
          auto orders = select->OrderBy();
          bool changed = false;
          for (auto& order : orders) {
            if (order.ordinal_resolved ||
                (dynamic_cast<const ParameterSlot*>(order.expression.get()) !=
                 nullptr)) {
              continue;
            }
            auto po = ParseOrderByOrdinal(order.expression);
            if (!po) {
              continue;
            }
            if (!po->InRange(select->SelectList().size())) {
              last_error_ = "ORDER BY ordinal out of range";
              return Status::kInvalidArgument;
            }
            if (const Expression& t =
                    select->SelectList()[po->Index()].expression) {
              order.expression = po->Apply(t);
              order.ordinal_resolved = true;
              order.resolved_ordinal = po->Index() + 1;
              changed = true;
            }
          }
          if (changed) {
            select->SetOrderBy(std::move(orders));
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
  const auto push_name = [&](std::string name, std::optional<size_t> idx = {},
                             Expression raw = {}) {
    result_column_names_.push_back(std::move(name));
    result_column_select_index.push_back(idx);
    raw_column_name_expressions.push_back(std::move(raw));
  };
  for (size_t select_idx = 0; select_idx < select->SelectList().size();
       ++select_idx) {
    const NamedExpression& item = select->SelectList()[select_idx];
    if (auto star = unwrap_source_star(item.expression)) {
      const size_t before = result_column_names_.size();
      for (const SelectSource& src : select->Sources()) {
        if (src.table.empty() || (!star->schema.empty() &&
                                  !SourceMatchesQualifier(src, star->schema))) {
          continue;
        }
        auto table = ctx.GetTable(src.table);
        if (!table.HasValue()) {
          continue;
        }
        const Schema& s = table.Value()->GetSchema();
        const std::string rel = SourceEffectiveName(src);
        for (size_t i = 0; i < s.ColumnCount(); ++i) {
          const std::string& cn = s.GetColumn(i).Name().name;
          const bool excluded =
              item.star_modifiers &&
              std::ranges::any_of(
                  item.star_modifiers->except_columns, [&](const auto& ex) {
                    const size_t dot = ex.find('.');
                    return dot == std::string::npos
                               ? IdentifierEquals(ex, cn)
                               : (IdentifierEquals(
                                      std::string_view(ex).substr(0, dot),
                                      rel) &&
                                  IdentifierEquals(
                                      std::string_view(ex).substr(dot + 1),
                                      cn));
                  });
          if (!excluded) {
            push_name(cn);
          }
        }
      }
      if (result_column_names_.size() == before) {
        push_name("*");
      }
    } else if (item.name.empty() && item.expression) {
      push_name(
          item.expression->ToString(), select_idx,
          (!plan_cache_fingerprint_.empty() && !plan_cache_parameters_.empty())
              ? CloneColumnValuesForDisplay(item.expression)
              : Expression{});
    } else {
      push_name(!item.name.empty() ? item.name : "?");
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
      [&](const std::string& fallback_reason = {}) -> StatusOr<Executor> {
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
    std::shared_ptr<Table> single_tbl;
    if (select->Sources().size() == 1 &&
        !select->Sources().front().table.empty()) {
      if (auto t = ctx.GetTable(select->Sources().front().table);
          t.HasValue()) {
        single_tbl = t.MoveValue();
      }
    }
    std::vector<Column> columns;
    columns.reserve(result_column_names_.size());
    const bool same_width =
        result_column_names_.size() == select->SelectList().size();
    for (size_t i = 0; i < result_column_names_.size(); ++i) {
      columns.emplace_back(result_column_names_[i], declared_cast_type(i));
      if (same_width) {
        EnrichColumnFromExpr(select->SelectList()[i].expression,
                             single_tbl.get(), &columns.back());
      }
    }
    return OptimizeAndLowerRelational(
        select, std::move(columns), ctx, capture_pipeline_explain_,
        MakeSubqueryExecutor(), fallback_reason, &last_error_,
        &result_column_types_, &result_columns_, /*format_failure=*/true);
  };
  if (std::ranges::any_of(select->Sources(), [](const SelectSource& s) {
        return s.sample && (s.query || s.unnest || s.table.empty());
      })) {
    return emit_relational();
  }
  if (select->HasLimit() && select->Limit() == 0) {
    const SelectSource* source =
        select->Sources().size() == 1 ? &select->Sources().front() : nullptr;
    const bool for_update_ok =
        !for_update ||
        (!select->Distinct() && select->GroupBy().empty() &&
         !select->Having() && !select->Qualify() &&
         select->WithQueries().empty() && !select->HasDistinctOn() &&
         select->UnionAll().empty() && !select->GetSetOperationTree());
    if ((source != nullptr) && !source->table.empty() && !source->sample &&
        !source->join_condition && for_update_ok && !select->IsGroupAll() &&
        !select->AsStruct() && !PostRewriteNeedsRelational(*select) &&
        CanBindZeroLimitExpression(select->WhereClause()) &&
        !AnySelectOrOrderExpr(*select, [](const Expression& e) {
          return !CanBindZeroLimitExpression(e);
        })) {
      const std::string relation = SourceEffectiveName(*source);
      QueryData query({relation}, select->WhereClause(), select->SelectList());
      query.aliases_.emplace(relation, source->table);
      if (auto pt = LookupProtoTypeForTable(database_->CatalogInstanceId(),
                                            source->table)) {
        query.proto_value_table_types_.emplace(relation, *pt);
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
      const size_t n = select->SelectList().size();
      if (result_column_names_.size() == n && result_columns_.size() == n &&
          result_column_types_.size() == n) {
        for (size_t i = 0; i < n; ++i) {
          EnrichColumnFromExpr(select->SelectList()[i].expression, table.get(),
                               &result_columns_[i], &result_column_types_[i]);
        }
      }
      return wrapped;
    }
    ASSIGN_OR_RETURN(Executor, validated, emit_relational());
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
  const auto has_complex_join = [&](bool allow_unnest_on) {
    return std::ranges::any_of(select->Sources(), [&](const SelectSource& s) {
      return IsOuterJoinType(s.join_type) || !s.using_columns.empty() ||
             s.from_nested_join ||
             (s.join_condition != nullptr && !(allow_unnest_on && s.unnest));
    });
  };
  const bool has_unnest = std::ranges::any_of(
      select->Sources(),
      [](const SelectSource& s) { return static_cast<bool>(s.unnest); });
  const bool has_lateral = std::ranges::any_of(
      select->Sources(), [](const SelectSource& s) { return s.is_lateral; });
  const bool has_recursive_cte = std::ranges::any_of(
      select->WithQueries(),
      [&](const auto& kv) { return select->IsRecursiveWith(kv.first); });
  const bool unnest_join_needs_relational =
      has_unnest && has_complex_join(true);
  const bool lateral_or_rec_needs_relational =
      (has_lateral || has_recursive_cte) && has_complex_join(false);
  const bool can_decorrelate_subqueries =
      CanUseDecorrelatedSubqueryOptimizer(*select);
  const bool simple_count_star = [&] {
    if (select->Sources().size() != 1 || select->SelectList().size() != 1) {
      return false;
    }
    const SelectSource& s0 = select->Sources()[0];
    const Expression& e0 = select->SelectList()[0].expression;
    if (s0.query || s0.unnest || s0.join_type != JoinType::kCross ||
        s0.join_condition || !select->WithQueries().empty() ||
        !select->GroupBy().empty() || select->Having() || select->Qualify() ||
        !select->OrderBy().empty() || select->Distinct() || !e0 ||
        e0->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& agg = e0->AsAggregateExpression();
    return agg.GetType() == AggregationType::kCount && !agg.Distinct() &&
           IsStarColumn(agg.Child()) &&
           (!select->WhereClause() ||
            select->WhereClause()->Type() == TypeTag::kConstantValue);
  }();
  const bool has_value_table_operand = std::ranges::any_of(
      select->SelectList(),
      [](const NamedExpression& i) { return IsValueTableCall(i.expression); });
  const bool outer_bridge_slice = [&] {
    for (size_t i = 0; i < select->Sources().size(); ++i) {
      const SelectSource& s = select->Sources()[i];
      if (!s.using_columns.empty() || s.from_nested_join) {
        return false;
      }
      if (!s.join_condition || !IsOuterJoinType(s.join_type)) {
        continue;
      }
      const bool m61 = select->Sources().size() == 2 && i == 1 &&
                       !IsOuterJoinType(select->Sources()[0].join_type);
      if (i == 0 || (s.join_type != JoinType::kLeft && !m61) ||
          NeedsRelationalEvaluation(s.join_condition)) {
        return false;
      }
    }
    return true;
  }();
  const bool sources_setop_safe = std::ranges::all_of(
      select->Sources(),
      [](const SelectSource& s) { return !s.query && !s.is_lateral; });
  (void)MergeCompatibleUnionBranches(select.get(), ctx);
  if (!select->UnionAll().empty() && !has_value_table_operand &&
      select->WithQueries().empty() && sources_setop_safe) {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    const auto non_pos = [](const SetOperationMatch& m) {
      return m.by_name || m.corresponding || !m.columns.empty();
    };
    bool has_non_pos = select->UnionByName();
    for (size_t i = 0; !has_non_pos && i < select->UnionAll().size(); ++i) {
      has_non_pos = non_pos(select->MatchFor(i));
    }
    if (!has_non_pos && select->GetSetOperationTree()) {
      has_non_pos =
          std::ranges::any_of(select->GetSetOperationTree()->matches, non_pos);
    }
    return has_non_pos ? emit_relational() : ExecuteSetOperation(*select, ctx);
  }
  if (!force_relational_fallback_ && !for_update && !has_table_sample &&
      !select->AsStruct() && WhereUsesSearchIndex(*select, ctx)) {
    return emit_relational();
  }
  std::unordered_map<std::string, Plan> derived_plans;
  if (!force_relational_fallback_ && select->WithQueries().empty() &&
      select->UnionAll().empty() && !select->GetSetOperationTree() &&
      !has_table_sample && !for_update && database_ != nullptr) {
    for (const SelectSource& s : select->Sources()) {
      if (!s.query || s.alias.empty() || !s.table.empty() || s.unnest ||
          s.is_lateral || s.sample || !s.using_columns.empty() ||
          s.from_nested_join) {
        continue;
      }
      SqlEngine derived_engine(*database_);
      derived_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      Plan inner_plan;
      if (!derived_engine
               .BuildSelectPlan(ctx,
                                std::make_unique<SelectStatement>(*s.query),
                                &inner_plan)
               .ok() ||
          !inner_plan || inner_plan->GetSchema().ColumnCount() == 0) {
        continue;
      }
      const Schema& sc = inner_plan->GetSchema();
      std::unordered_set<std::string> seen_cols;
      bool ok = true;
      for (size_t i = 0; i < sc.ColumnCount() && ok; ++i) {
        const std::string& cn = sc.GetColumn(i).Name().name;
        ok = !cn.empty() && seen_cols.insert(AsciiToLower(cn)).second &&
             (!cn.starts_with("$col") ||
              (i < derived_engine.result_column_names_.size() &&
               derived_engine.result_column_names_[i] == cn));
      }
      if (ok) {
        derived_plans.emplace(s.alias, std::make_shared<RelationRenamePlan>(
                                           std::move(inner_plan), s.alias, ""));
      }
    }
    if (!derived_plans.empty()) {
      clear_plan_cache_candidate();
    }
  }
  const bool sources_effectively_plain =
      std::ranges::all_of(select->Sources(), [&](const SelectSource& s) {
        const bool ld =
            s.query && !s.alias.empty() && derived_plans.contains(s.alias);
        return (!s.query || ld) && !s.unnest && !s.is_lateral &&
               (!s.table.empty() || ld);
      });
  if (select->WithQueries().empty() && sources_effectively_plain) {
    if (Status gc =
            ValidateGroupedSelectColumns(*select, ctx, &lifted, &derived_plans);
        !gc.ok()) {
      last_error_ = gc.GetMessage();
      return gc;
    }
  }
  if (!force_relational_fallback_ &&
      TryEliminatePrimaryKeyGroupBy(select.get(), ctx)) {
    clear_plan_cache_candidate();
  }
  const auto touches_query_expr = [](const Expression& e) {
    return e && relational_detail::ContainsQuery(e);
  };
  const bool grouped_expressions_correlate =
      touches_query_expr(select->Having()) ||
      std::ranges::any_of(select->GroupBy(), touches_query_expr) ||
      std::ranges::any_of(select->SelectList(), [&](const auto& i) {
        return touches_query_expr(i.expression);
      });
  const bool has_star_modifiers = std::ranges::any_of(
      select->SelectList(),
      [](const NamedExpression& i) { return i.star_modifiers != nullptr; });
  const bool where_has_query = touches_query_expr(select->WhereClause());
  const bool can_decorrelate_grouped_where =
      where_has_query && CanDecorrelateWhereSources(*select);
  const bool has_windows = relational_detail::HasWindowFunctions(*select);
  const bool select_has_agg = HasAnySelectAggregate(*select);
  {
    const bool has_grouping =
        !select->GroupBy().empty() || select->Having() || select_has_agg;
    const bool simple_grouped_memo =
        IsSimpleGroupedMemoShape(*select, select->Sources().size()) &&
        Optimizer::SupportsGrouping(select->GroupBy(), select->SelectList());
    const char* route = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
    const bool grouped_route_rel_only =
        !force_cascades_grouped_route_ && route != nullptr &&
        std::string_view(route) == "relational" &&
        !OocGroupedPipelinePressureActive(false);
    const bool single_table_grouped_pipeline =
        !GroupedPipelineDisabled() &&
        (!grouped_route_rel_only ||
         OocGroupedPipelinePressureActive(force_cascades_grouped_route_)) &&
        select->Sources().size() == 1 && !select->GroupBy().empty() &&
        !select->AsStruct() && !select->IsGroupByAll() &&
        SingleTableSupportsDefaultGroupedPipeline(*select, ctx,
                                                  /*check_order_by=*/true);
    if (!force_relational_fallback_ && !has_table_sample &&
        (select->Sources().size() > 1 || simple_grouped_memo ||
         single_table_grouped_pipeline || derived_plan_out != nullptr) &&
        has_grouping && !simple_count_star && !select->Qualify() &&
        !has_windows && select->WithQueries().empty() &&
        sources_effectively_plain && outer_bridge_slice &&
        !has_star_modifiers &&
        (!PostRewriteNeedsRelational(*select, &lifted,
                                     /*include_grouping=*/false,
                                     &derived_plans) ||
         can_decorrelate_subqueries || can_decorrelate_grouped_where) &&
        (!where_has_query || can_decorrelate_grouped_where) &&
        !grouped_expressions_correlate) {
      return ExecuteGroupedSelect(*select, ctx, &lifted, &derived_plans,
                                  derived_plan_out);
    }
  }
  const bool touches_query =
      where_has_query ||
      std::ranges::any_of(select->SelectList(), [&](const auto& i) {
        return touches_query_expr(i.expression);
      });
  const bool has_plain_cte = std::ranges::any_of(
      select->WithQueries(),
      [&](const auto& kv) { return !select->IsRecursiveWith(kv.first); });
  const bool touches_array_subquery =
      AnySelectOrOrderExpr(*select, [](const Expression& e) {
        return ContainsArrayQueryExpression(e) || ContainsQueryUdfCall(e);
      });
  const bool select_list_touches_query =
      AnySelectOrOrderExpr(*select, ContainsQueryExpression);
  const bool pure_recursive =
      has_recursive_cte && !has_plain_cte && !touches_query;
  if ((has_unnest || has_lateral || pure_recursive) &&
      !unnest_join_needs_relational && !lateral_or_rec_needs_relational &&
      !select_list_touches_query && !select->Qualify() &&
      !select->HasDistinctOn() && !select->WithTies() && !has_windows) {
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
  const bool needs_rel = PostRewriteNeedsRelational(
      *select, &lifted, /*include_grouping=*/true, &derived_plans);
  if (force_relational_fallback_ ||
      (!simple_count_star &&
       ((needs_rel && !can_decorrelate_subqueries) ||
        select->Sources().empty() || has_unnest || has_lateral ||
        touches_array_subquery || pure_recursive))) {
    return emit_relational();
  }

  const bool multi_relation = select->Sources().size() > 1;
  const bool has_aggregate =
      select_has_agg || relational_detail::ContainsAggregate(select->Having());
  if (multi_relation && has_aggregate && !has_table_sample &&
      (select->Qualify() || has_windows || !select->WithQueries().empty() ||
       !sources_effectively_plain || !outer_bridge_slice ||
       has_value_table_operand || select->AsStruct() ||
       select->HasDistinctOn() || select->WithTies() ||
       grouped_expressions_correlate ||
       (where_has_query && !can_decorrelate_grouped_where) ||
       has_star_modifiers ||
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
  const auto consume_ordinal = [&](size_t ord, bool extra_ok) {
    if (!literal_slots.ok || literal_slots.parameters == nullptr) {
      return false;
    }
    const auto& params = *literal_slots.parameters;
    if (extra_ok && literal_slots.cursor < params.size() &&
        params[literal_slots.cursor].type == ValueType::kInt64 &&
        std::cmp_equal(params[literal_slots.cursor].value.int_value, ord)) {
      ++literal_slots.cursor;
      return true;
    }
    literal_slots.ok = false;
    return false;
  };
  const auto& group_ordinals = select->GroupByOrdinals();
  for (size_t i = 0; i < select->GroupBy().size(); ++i) {
    const size_t ord = i < group_ordinals.size() ? group_ordinals[i] : 0;
    if (ord > 0) {
      (void)consume_ordinal(ord, true);
    } else {
      (void)literal_slots.Apply(select->GroupBy()[i]);
    }
  }
  (void)literal_slots.Apply(select->Having());
  const Expression slotted_qualify = literal_slots.Apply(select->Qualify());
  std::vector<Expression> slotted_order;
  slotted_order.reserve(select->OrderBy().size());
  for (const auto& term : select->OrderBy()) {
    if (term.ordinal_resolved && term.resolved_ordinal > 0) {
      const bool ok =
          consume_ordinal(term.resolved_ordinal,
                          term.resolved_ordinal <= slotted_select.size());
      slotted_order.push_back(ok ? slotted_select[term.resolved_ordinal - 1]
                                 : term.expression);
    } else {
      slotted_order.push_back(literal_slots.Apply(term.expression));
    }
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
      if (std::string pt = ExtractProtoValueTableTypeFromSelect(
              *cte_stmt, db_id, &cte_protos);
          !pt.empty()) {
        cte_protos[AsciiToLower(cte_name)] = std::move(pt);
      }
    }
    for (const SelectSource& src : select->Sources()) {
      const std::string rel = SourceEffectiveName(src);
      if (rel.empty()) {
        continue;
      }
      if (src.query) {
        if (std::string pt = ExtractProtoValueTableTypeFromSelect(
                *src.query, db_id, &cte_protos);
            !pt.empty()) {
          query.proto_value_table_types_.emplace(rel, std::move(pt));
        }
        continue;
      }
      if (src.table.empty()) {
        continue;
      }
      const std::string lower = AsciiToLower(src.table);
      if (const auto it = cte_protos.find(lower); it != cte_protos.end()) {
        query.proto_value_table_types_.emplace(rel, it->second);
        query.proto_value_table_types_.emplace(lower, it->second);
        continue;
      }
      std::string phys;
      if (auto reg = LookupProtoTypeForTable(db_id, src.table, &phys)) {
        query.proto_value_table_types_.emplace(rel, *reg);
        query.proto_value_table_types_.emplace(AsciiToLower(phys), *reg);
      }
    }
  }
  for (size_t i = 0; i < select->Sources().size(); ++i) {
    const SelectSource& src = select->Sources()[i];
    const std::string relation = SourceEffectiveName(src);
    if (!seen_relations.insert(AsciiToLower(relation)).second) {
      last_error_ = "duplicate FROM relation; use distinct aliases";
      return Status::kInvalidArgument;
    }
    query.from_.push_back(relation);
    if (!src.alias.empty() && src.alias != src.table) {
      query.aliases_.emplace(src.alias, src.table);
    }
    if (use_sql_slots && slotted_samples[i]) {
      query.samples_.emplace(relation, std::move(*slotted_samples[i]));
    } else if (src.sample) {
      query.samples_.emplace(relation, *src.sample);
    }
    const Expression jc = use_sql_slots ? slotted_joins[i] : src.join_condition;
    if (jc && IsOuterJoinType(src.join_type) && i == 0) {
      return emit_relational();
    }
    AddJoinCondition(&query, src, jc, &where);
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
  // Expand "*" here so visible_columns matches the expanded output width.
  {
    std::vector<NamedExpression> expanded;
    bool has_star = false;
    std::string unknown_star_qualifier;
    for (const NamedExpression& item : query.select_) {
      bool wrapped = false;
      const Expression star_expr = UnwrapValueTableStar(
          item.expression, /*allow_proto_new=*/false, &wrapped);
      if (!IsStarColumn(star_expr)) {
        expanded.push_back(item);
        continue;
      }
      if (item.star_modifiers && wrapped) {
        last_error_ =
            "SELECT * EXCEPT/REPLACE cannot be combined with SELECT AS VALUE";
        return Status::kInvalidArgument;
      }
      const ColumnName& column = star_expr->AsColumnValue().GetColumnName();
      has_star = true;
      bool matched_relation = false;
      std::unordered_set<std::string> res_ex, res_rep;
      for (const std::string& relation : query.from_) {
        const auto aliased = query.aliases_.find(relation);
        const std::string& physical =
            aliased == query.aliases_.end() ? relation : aliased->second;
        if (!column.schema.empty() && column.schema != relation &&
            column.schema != physical) {
          continue;
        }
        const auto src_it = std::ranges::find_if(
            select->Sources(),
            [&](const SelectSource& s) { return s.alias == relation; });
        const SelectSource* matched_src =
            src_it != select->Sources().end() ? &*src_it : nullptr;
        const TableSampleSpec* sample_spec =
            (matched_src != nullptr) && matched_src->sample
                ? &*matched_src->sample
                : nullptr;
        const auto append_weight = [&] {
          if (sample_spec && sample_spec->with_weight) {
            expanded.emplace_back(sample_spec->weight_alias,
                                  ColumnValueExp(ColumnName(
                                      relation, sample_spec->weight_alias)));
          }
        };
        const Schema* src_schema = nullptr;
        bool is_leaf = false;
        std::shared_ptr<Table> table_holder;
        if (const auto der = query.derived_plans_.find(relation);
            der != query.derived_plans_.end() && der->second) {
          src_schema = &der->second->GetSchema();
          is_leaf = true;
        } else if ((matched_src != nullptr) &&
                   (matched_src->query || matched_src->unnest)) {
          matched_relation = true;
          expanded.push_back(item);
          continue;
        } else if (const auto cell = lifted.cells.find(relation);
                   cell != lifted.cells.end() && cell->second) {
          src_schema = &cell->second->schema;
          is_leaf = true;
        } else if (const auto rec = lifted.recursive.find(relation);
                   rec != lifted.recursive.end()) {
          src_schema = &rec->second.output_schema;
          is_leaf = true;
        } else if (auto found = ctx.GetTable(physical); found.HasValue()) {
          table_holder = found.MoveValue();
          src_schema = &table_holder->GetSchema();
        } else {
          continue;
        }
        matched_relation = true;
        if (!is_leaf && src_schema->ColumnCount() == 1) {
          std::string proto_type;
          if (auto it = query.proto_value_table_types_.find(relation);
              it != query.proto_value_table_types_.end()) {
            proto_type = it->second;
          } else if (auto pit = query.proto_value_table_types_.find(
                         AsciiToLower(physical));
                     pit != query.proto_value_table_types_.end()) {
            proto_type = pit->second;
          } else if (auto reg = LookupProtoValueTable(
                         database_->CatalogInstanceId(), physical)) {
            proto_type = *reg;
          }
          const auto* fields =
              proto_type.empty() ? nullptr : FindProtoMessageFields(proto_type);
          if ((fields != nullptr) && !fields->empty() &&
              std::ranges::none_of(*fields, &ProtoFieldSchema::is_message)) {
            if (item.star_modifiers) {
              last_error_ =
                  "SELECT * EXCEPT/REPLACE over this table is not supported";
              return Status::kInvalidArgument;
            }
            const ColumnName base(relation,
                                  src_schema->GetColumn(0).Name().name);
            for (const ProtoFieldSchema& field : *fields) {
              expanded.emplace_back(
                  field.name,
                  FunctionCallExp(
                      "__get_field_safe",
                      {ColumnValueExp(base),
                       ConstantValueExp(Value(std::string(field.name)))}));
            }
            append_weight();
            continue;
          }
        }
        if (item.star_modifiers) {
          ExpandStarWithModifiers(item, relation, *src_schema, &expanded,
                                  &res_ex, &res_rep);
          if (is_leaf) {
            continue;
          }
        } else {
          for (size_t i = 0; i < src_schema->ColumnCount(); ++i) {
            expanded.emplace_back(
                ColumnName(relation, src_schema->GetColumn(i).Name().name));
          }
        }
        append_weight();
      }
      if (item.star_modifiers &&
          !StarModifiersComplete(*item.star_modifiers, res_ex, res_rep)) {
        last_error_ = "star modifier column not present in any FROM relation";
        return Status::kInvalidArgument;
      }
      if (!column.schema.empty() && !matched_relation &&
          unknown_star_qualifier.empty()) {
        unknown_star_qualifier = column.schema;
      }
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
  // Resolve deferred ORDER BY ordinals now that `*` is expanded.
  std::vector<bool> resolved_ordinal_here(select->OrderBy().size(), false);
  if (!select->OrderBy().empty()) {
    auto orders = select->OrderBy();
    bool changed = false;
    for (size_t i = 0; i < orders.size(); ++i) {
      auto& order = orders[i];
      if (order.ordinal_resolved || (dynamic_cast<const ParameterSlot*>(
                                         order.expression.get()) != nullptr)) {
        continue;
      }
      auto po = ParseOrderByOrdinal(order.expression);
      if (!po) {
        continue;
      }
      if (po->ordinal < 1 ||
          (po->collation_spec && !po->InRange(query.select_.size()))) {
        last_error_ = "ORDER BY ordinal out of range";
        return Status::kInvalidArgument;
      }
      if (!po->InRange(query.select_.size())) {
        continue;
      }
      const Expression& target = query.select_[po->Index()].expression;
      if (target && !IsStarColumn(target)) {
        order.expression = po->Apply(target);
        order.ordinal_resolved = true;
        resolved_ordinal_here[i] = true;
        changed = true;
      }
    }
    if (changed) {
      select->SetOrderBy(std::move(orders));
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
    if (!order.ordinal_resolved) {
      if (auto po = ParseOrderByOrdinal(order.expression);
          po && (po->collation_spec || po->ordinal >= 1)) {
        if (!po->InRange(query.select_.size()) ||
            !query.select_[po->Index()].expression) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        order.expression =
            po->Apply(query.select_[po->Index()].expression, order.expression);
        order.ordinal_resolved = true;
      }
    }
    order_needs_projection_binding =
        order_needs_projection_binding ||
        order.expression->Type() != TypeTag::kColumnValue;
    query.order_expressions_.push_back(order.expression);
    query.order_ascending_.push_back(order.ascending);
    if (NamedExpression* selected =
            MatchProjectionForOrder(query.select_, order.expression)) {
      const auto sel_idx = static_cast<size_t>(selected - query.select_.data());
      if (order.expression->Type() == TypeTag::kColumnValue &&
          order.expression->AsColumnValue().GetColumnName().schema.empty() &&
          selected->expression->ToString() != order.expression->ToString()) {
        query.order_expressions_.back() = selected->expression;
        order_needs_projection_binding = true;
      }
      if (!selected->name.empty()) {
        sort_expressions.push_back(ColumnValueExp(ColumnName(selected->name)));
        if (sel_idx >= visible_columns) {
          query.order_expressions_.back() = sort_expressions.back();
        }
        order_needs_projection_binding = true;
      } else if (selected->expression &&
                 selected->expression->Type() != TypeTag::kColumnValue) {
        selected->name = "$sort" + std::to_string(sel_idx);
        sort_expressions.push_back(ColumnValueExp(ColumnName(selected->name)));
        order_needs_projection_binding = true;
      } else {
        sort_expressions.push_back(order.expression);
      }
    } else {
      const std::string hidden = "$order" + std::to_string(i);
      query.select_.emplace_back(hidden, order.expression);
      query.order_expressions_.back() = ColumnValueExp(hidden);
      sort_expressions.push_back(ColumnValueExp(hidden));
    }
    sort_ascending.push_back(order.ascending);
    query.order_nulls_first_.push_back(order.nulls_first);
  }
  // Drop plan-side ordering for bare SELECT-list aliases so Sort is not pushed
  // below the projection that defines the alias; also hide LIMIT in that case
  // (and for DISTINCT) so truncation never precedes dedup/sort.
  const bool order_by_output_alias = std::ranges::any_of(
      select->OrderBy(), [&](const SelectStatement::OrderByTerm& term) {
        if (!term.expression ||
            term.expression->Type() != TypeTag::kColumnValue ||
            !term.expression->AsColumnValue().GetColumnName().schema.empty()) {
          return false;
        }
        const std::string& tname =
            term.expression->AsColumnValue().GetColumnName().name;
        const std::string tstr = term.expression->ToString();
        return std::ranges::any_of(
            select->SelectList(), [&](const NamedExpression& item) {
              return !item.name.empty() && item.expression &&
                     item.expression->ToString() != tstr &&
                     IdentifierEquals(item.name, tname);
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
  query.distinct_ =
      select->Distinct() && visible_columns == query.select_.size();
  const bool hide_limit = select->Distinct() || order_by_output_alias;
  query.limit_count_ = hide_limit ? 0 : select->Limit();
  query.limit_offset_ = hide_limit ? 0 : select->Offset();
  RETURN_IF_FAIL(RewriteQueryData(&query, ctx, &last_error_));
  // Clustered order is a revocable proof; never cache plans that may rely on
  // it.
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
  Plan exec_plan = plan;
  if (needs_distinct) {
    Plan scan_plan = plan;
    std::vector<NamedExpression> distinct_items;
    while (const auto* proj =
               dynamic_cast<const ProjectionPlan*>(scan_plan.get())) {
      distinct_items = proj->Columns();
      scan_plan = proj->GetSource();
    }
    if (distinct_items.empty()) {
      distinct_items = select->SelectList();
    }
    const auto* index_only =
        dynamic_cast<const IndexOnlyScanPlan*>(scan_plan.get());
    const Table* scan_table =
        (index_only != nullptr) ? index_only->ScanSource() : nullptr;
    if ((index_only != nullptr) && (scan_table != nullptr) &&
        plan->GetSchema().ColumnCount() == 1 &&
        !index_only->GetIndex().RetainsDeletedEntries() &&
        !ctx.txn_.IndexKeysMayBeStale(index_only->GetIndex().Root()) &&
        index_only->GetIndex().sc_.key_.size() == 1 &&
        index_only->BeginKey().empty() && index_only->EndKey().empty() &&
        distinct_items.size() == 1 && distinct_items[0].expression &&
        distinct_items[0].expression->Type() == TypeTag::kColumnValue) {
      const ColumnName dcol =
          distinct_items[0].expression->AsColumnValue().GetColumnName();
      const int offset = scan_table->GetSchema().Offset(dcol);
      if (offset >= 0 && index_only->GetIndex().sc_.key_.front() ==
                             static_cast<slot_t>(offset)) {
        std::vector<NamedExpression> items;
        items.emplace_back(dcol.name, ColumnValueExp(dcol));
        exec_plan = std::make_shared<SkipScanDistinctPlan>(
            *scan_table, index_only->GetIndex(), index_only->GetStats(),
            index_only->IsAscending(), std::move(items), plan->GetSchema());
      }
    }
  }
  const std::vector<Expression>& ordering_keys = order_needs_projection_binding
                                                     ? sort_expressions
                                                     : query.order_expressions_;
  std::vector<OocSortSink::KeySpec> post_sort_keys;
  post_sort_keys.reserve(select->OrderBy().size());
  for (size_t i = 0; i < select->OrderBy().size(); ++i) {
    post_sort_keys.push_back(MakeSortKeySpec(
        sort_expressions[i], static_cast<bool>(sort_ascending[i]),
        select->OrderBy()[i].nulls_first));
  }
  ASSIGN_OR_RETURN(
      Executor, executor,
      LowerSelectPlanExecutor(
          exec_plan, ctx, needs_distinct && exec_plan == plan, ordering_keys,
          query.order_ascending_, query.order_nulls_first_, post_sort_keys,
          select->HasLimit(), select->Limit(), select->Offset(),
          select->WithTies(), visible_columns, query.select_.size(),
          /*keep_plan_explain_text=*/false, capture_pipeline_explain_,
          MakeSubqueryExecutor()));
  result_column_types_ = SchemaColumnTypes(plan->GetSchema());
  result_columns_ = SchemaColumns(plan->GetSchema());
  if (result_column_types_.size() > visible_columns) {
    result_column_types_.resize(visible_columns);
  }
  if (result_columns_.size() > visible_columns) {
    result_columns_.resize(visible_columns);
  }
  if (result_column_types_.size() == result_column_names_.size()) {
    const bool same_width =
        result_column_names_.size() == select->SelectList().size();
    for (size_t c = 0; c < result_column_types_.size(); ++c) {
      if (result_column_types_[c] == ValueType::kNull) {
        result_column_types_[c] = declared_cast_type(c);
      }
      if (same_width && c < result_columns_.size()) {
        EnrichColumnFromExpr(select->SelectList()[c].expression, nullptr,
                             &result_columns_[c], &result_column_types_[c]);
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
    // Share immutable bounded column reads and literal-free scalar aggregates
    // across workers (only the plan is shared; replays read current snapshots).
    const bool plain_single_table_read =
        !dml_fold_applied_ && !query.require_row_position_ &&
        compiled->parameter_slots.empty() && !plan->ContainsParameterSlots() &&
        select->Sources().size() == 1 && plan->ScanSource() != nullptr &&
        plan->ScanSource()->GetSchema().Name() == select->Sources()[0].table &&
        !select->Sources()[0].query && !select->Sources()[0].unnest &&
        !select->Sources()[0].sample && !select->Sources()[0].join_condition &&
        !select->AsStruct() && !select->Distinct() &&
        !select->HasDistinctOn() && !select->WithTies() &&
        !select->ForUpdate() && select->WithQueries().empty() &&
        select->GroupBy().empty() && !select->Having() && !select->Qualify() &&
        (!query.where_ ||
         (query.where_->Type() == TypeTag::kConstantValue &&
          query.where_->AsConstantValue().GetValue().Truthy()));
    const auto bare_col = [](const Expression& e) {
      return e && e->Type() == TypeTag::kColumnValue;
    };
    const auto bare_item = [&](const NamedExpression& i) {
      return bare_col(i.expression);
    };
    const auto scalar_read_expr = [](auto&& self, const Expression& e) -> bool {
      if (!e) {
        return true;
      }
      const TypeTag t = e->Type();
      if (t == TypeTag::kAggregateExp) {
        const auto& a = e->AsAggregateExpression();
        const auto k = a.GetType();
        if (a.HasWhereFilter() || a.NeedsGroupContext() ||
            a.HasInnerGroupBy() ||
            (k != AggregationType::kCount && k != AggregationType::kSum &&
             k != AggregationType::kMin && k != AggregationType::kMax &&
             k != AggregationType::kAvg)) {
          return false;
        }
      } else if (t != TypeTag::kColumnValue && t != TypeTag::kConstantValue &&
                 t != TypeTag::kBinaryExp && t != TypeTag::kUnaryExp) {
        return false;
      }
      return std::ranges::all_of(ExpressionChildren(e),
                                 [&](const auto& c) { return self(self, c); });
    };
    const bool is_bounded_read =
        select->HasLimit() && !query.order_expressions_.empty() &&
        query.grouping_keys_.empty() &&
        std::ranges::all_of(select->SelectList(), bare_item) &&
        std::ranges::all_of(query.order_expressions_, bare_col) &&
        std::ranges::all_of(query.select_, bare_item);
    const bool is_scalar_agg =
        has_aggregate && compiled->parameters.empty() && !select->HasLimit() &&
        select->Offset() == 0 && query.order_expressions_.empty() &&
        std::ranges::all_of(select->SelectList(), [&](const auto& i) {
          return scalar_read_expr(scalar_read_expr, i.expression);
        });
    if (plain_single_table_read && (is_bounded_read || is_scalar_agg)) {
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
  if (!compiled ||
      (require_immutable_exact_read && !compiled->immutable_exact_read)) {
    return std::nullopt;
  }
  const auto evict = [&] {
    ForgetThreadCompiledPlan(fingerprint, opt_bits);
    if (from_global_cache) {
      PreparedPlanCache::Instance().Erase(fingerprint, opt_bits);
    }
  };
  if (compiled->retired.load(std::memory_order_relaxed)) {
    evict();
    return std::nullopt;
  }
  if (CompliancePrimaryKeyMode() &&
      (compiled->kind == CompiledPlan::Kind::kInsert ||
       compiled->kind == CompiledPlan::Kind::kUpdate)) {
    return std::nullopt;
  }
  const auto same_incarnation = [&](const Table& expected) {
    return database_ != nullptr &&
           database_->IsCurrentIncarnation(expected.GetSchema().Name(),
                                           expected.IncarnationState());
  };
  const bool valid =
      std::ranges::all_of(compiled->retained_tables,
                          [&](const auto& t) {
                            return t != nullptr && same_incarnation(*t);
                          }) &&
      (!compiled->table || same_incarnation(*compiled->table)) &&
      (!compiled->insert_shape || !compiled->insert_shape->table ||
       same_incarnation(*compiled->insert_shape->table));
  if (!valid) {
    PlanCacheStats().epoch_invalidations.fetch_add(1,
                                                   std::memory_order_relaxed);
    evict();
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
  using F = StatementFeatures;
  uint32_t flags = 0;
  auto mark = [&](auto& self, const Expression& e) -> void {
    if (!e) {
      return;
    }
    switch (e->Type()) {
      case TypeTag::kQueryExp: {
        flags |= F::kHasSubquery;
        const auto& q = e->AsQueryExpression();
        self(self, q.Test());
        if (q.Query()) {
          flags |= ComputeStatementFeatures(*q.Query());
        }
        return;
      }
      case TypeTag::kWindowFunctionExp:
        flags |= F::kHasWindow;
        break;
      case TypeTag::kAggregateExp:
        if (e->AsAggregateExpression().Distinct()) {
          flags |= F::kHasDistinct;
        }
        break;
      case TypeTag::kUnaryExp:
        if (e->AsUnaryExpression().Op() == UnaryOperation::kNot) {
          flags |= F::kHasNot;
        }
        break;
      case TypeTag::kBinaryExp:
        if (e->AsBinaryExpression().Op() == BinaryOperation::kOr) {
          flags |= F::kHasOr;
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
    flags |= F::kHasWith;
  }
  if (!select.UnionAll().empty() || select.GetSetOperationTree()) {
    flags |= F::kHasUnion;
  }
  if (select.Sources().size() > 1) {
    flags |= F::kHasMultiSource;
  }
  if (!select.GroupBy().empty()) {
    flags |= F::kHasGroupBy;
  }
  if (select.Having()) {
    flags |= F::kHasHaving;
  }
  if (select.Qualify()) {
    flags |= F::kHasQualify | F::kHasWindow;
  }
  if (select.Distinct() || select.HasDistinctOn()) {
    flags |= F::kHasDistinct;
  }
  for (const SelectSource& src : select.Sources()) {
    if (IsOuterJoinType(src.join_type)) {
      flags |= F::kHasOuterJoin;
    }
    if (src.query) {
      flags |= F::kHasDerivedSource;
    }
    mark(mark, src.join_condition);
    mark(mark, src.unnest);
  }
  select_rewrite_detail::VisitStatementClauses(
      select, [&](const Expression& e) { mark(mark, e); });
  select_rewrite_detail::ForEachDirectChildStatement(
      select, /*include_with=*/true, [&](const SelectStatement& ch) {
        flags |= ComputeStatementFeatures(ch);
      });
  return flags;
}

void SqlEngine::MaterializeCtes(SelectStatement* outer, TransactionContext& ctx,
                                LiftedCtes* lifted) {
  constexpr size_t kMaxMaterializedCteRows = 1024;
  if ((outer == nullptr) || (lifted == nullptr) ||
      outer->WithQueries().empty() || force_relational_fallback_ ||
      !outer->GroupBy().empty() || outer->Having() ||
      HasAnySelectAggregate(*outer) ||
      NeedsRelationalEvaluation(outer->WhereClause()) ||
      relational_detail::HasWindowFunctions(*outer) || outer->Qualify() ||
      !outer->UnionAll().empty() || outer->GetSetOperationTree() ||
      outer->HasDistinctOn() || outer->WithTies() ||
      AnySelectOrOrderExpr(
          *outer,
          [](const Expression& e) { return NeedsRelationalEvaluation(e); }) ||
      std::ranges::any_of(
          outer->SelectList(),
          [](const auto& i) { return IsValueTableCall(i.expression); }) ||
      std::ranges::any_of(outer->Sources(), [](const SelectSource& s) {
        return s.unnest || s.is_lateral || !s.using_columns.empty() ||
               s.from_nested_join || s.join_type == JoinType::kRight ||
               s.join_type == JoinType::kFull ||
               NeedsRelationalEvaluation(s.join_condition);
      })) {
    return;
  }
  std::vector<std::string> names;
  names.reserve(outer->WithQueries().size());
  for (const std::string& name : outer->WithQueryOrder()) {
    if (outer->WithQueries().contains(name)) {
      names.push_back(name);
    }
  }
  for (const auto& [name, _] : outer->WithQueries()) {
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
  size_t top_total = 0;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const std::string& table = outer->Sources()[i].table;
    if (name_set.contains(table)) {
      top_sites[table].push_back(i);
      ++top_total;
    }
  }
  size_t grand_total = 0;
  for (const auto& [_, count] : total_refs) {
    grand_total += count;
  }
  if (top_total != grand_total) {
    return;
  }
  std::unordered_set<std::string> all_site_aliases;
  for (const std::string& name : plain_names) {
    const auto sites_it = top_sites.find(name);
    const auto body_it = outer->WithQueries().find(name);
    if (sites_it == top_sites.end() || sites_it->second.empty() ||
        body_it == outer->WithQueries().end() || !body_it->second ||
        !body_it->second->UnionAll().empty() ||
        body_it->second->GetSetOperationTree() ||
        body_it->second->SelectList().empty()) {
      return;
    }
    for (size_t index : sites_it->second) {
      const std::string& alias = outer->Sources()[index].alias;
      if (!all_site_aliases.insert(AsciiToLower(alias.empty() ? name : alias))
               .second) {
        return;
      }
    }
    std::unordered_map<std::string, size_t> body_refs;
    select_rewrite_detail::CountCteReferencesInStatement(*body_it->second,
                                                         name_set, &body_refs);
    if (std::ranges::any_of(body_refs,
                            [](const auto& kv) { return kv.second > 0; })) {
      return;
    }
    std::unordered_set<std::string> output_names;
    for (const NamedExpression& item : body_it->second->SelectList()) {
      if (item.name.empty() ||
          !output_names.insert(AsciiToLower(item.name)).second) {
        return;
      }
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
      if (bounded_limit ||
          (body.GroupBy().empty() && HasAnySelectAggregate(body))) {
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
  for (const auto& [name, _] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name)) {
      lifted->covered.insert(name);
    }
  }
  if (!lifted->cells.empty()) {
    clear_plan_cache_candidate();
  }
}

void SqlEngine::LiftRecursiveCtes(SelectStatement* outer, LiftedCtes* lifted) {
  auto seal_coverage = [&] {
    if (!lifted) {
      return;
    }
    lifted->fully_covered =
        !outer ||
        std::ranges::all_of(outer->WithQueries(), [&](const auto& kv) {
          return lifted->covered.contains(kv.first);
        });
  };
  if ((outer == nullptr) || (lifted == nullptr) ||
      outer->WithQueries().empty() || force_relational_fallback_) {
    seal_coverage();
    return;
  }
  for (const auto& [name, body] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name) || !body ||
        !RecursiveCteLiftable(*outer, name)) {
      continue;
    }
    std::string alias;
    for (SelectSource& source :
         const_cast<std::vector<SelectSource>&>(outer->Sources())) {
      if (source.table != name) {
        continue;
      }
      if (source.alias.empty()) {
        source.alias = name;
      }
      if (alias.empty()) {
        alias = source.alias;
      }
    }
    if (alias.empty() ||
        (alias != name &&
         select_rewrite_detail::StatementQualifiesName(*outer, name))) {
      continue;
    }
    RecursiveCteRef ref;
    ref.body = body;
    ref.output_schema = MakeQualifiedNullSchema(alias, body->SelectList());
    if (const RecursiveDepthSpec* depth = outer->RecursiveDepthOf(name)) {
      ref.depth_spec = *depth;
    }
    lifted->recursive.emplace(alias, std::move(ref));
    lifted->covered.insert(name);
  }
  seal_coverage();
}

}  // namespace tinylamb
