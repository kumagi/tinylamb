/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/sql_engine.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <ratio>
#include <sstream>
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
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/delete.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/query_memory.hpp"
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
#include "executor/selection.hpp"
#include "executor/update.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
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
#include "plan/query_data.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/grouped_pipeline_lowering.hpp"
#include "query/join_reduction.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_normalizer.hpp"
#include "query/sql_template.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {

thread_local std::unordered_map<std::string, CompiledPlanPtr>
    thread_compiled_plans;

namespace {
namespace cas = cascades;
namespace pl = ::tinylamb::platform;
namespace rd = relational_detail;
namespace rg = std::ranges;
namespace sr = select_rewrite_detail;
using plan_cache_detail::Bump;
using sr::AnyExpressionNode;
using sr::ContainsQueryExpression;
using sr::IsPlainTableSource;
using sr::IsStarColumn;
using sr::MapExpression;
using sr::SourceEffectiveName;
using std::function, std::make_shared, std::make_unique, std::nullopt,
    std::optional, std::pair, std::shared_ptr, std::string, std::string_view,
    std::to_string, std::unique_ptr, std::unordered_map, std::unordered_set,
    std::vector;
using AT = AggregationType;
using BO = BinaryOperation;
using CN = ColumnName;
using Expr = Expression;
using JT = JoinType;
using KeySpec = OocSortSink::KeySpec;
using LE = cas::LogicalExpression;
using LO = cas::LogicalOperator;
using NamedExpr = NamedExpression;
using POpts = PipelineLoweringOptions;
using SC = StatusCode;
using SelSrc = SelectSource;
using SelStmt = SelectStatement;
using ST = StatementType;
using SubqFn = PipelineContext::SubqueryExecuteFn;
using TT = TypeTag;
using TxnCtx = TransactionContext;
using UO = UnaryOperation;
using VT = ValueType;
using SteadyClock = std::chrono::steady_clock;
constexpr size_t kNoLimit = std::numeric_limits<size_t>::max();
constexpr size_t kNpos = string_view::npos;
constexpr auto kRelaxed = std::memory_order_relaxed;
const CN& AsCol(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
const auto& AsFn(const Expr& e) { return e->AsFunctionCallExpression(); }
const auto& AsAgg(const Expr& e) { return e->AsAggregateExpression(); }
const Value& AsConst(const Expr& e) { return e->AsConstantValue().GetValue(); }
bool EqCi(string_view a, string_view b) { return IdentifierEquals(a, b); }

thread_local uint64_t tls_sql_execution_count = 0;
thread_local bool tls_sql_runtime_profiling = false;
thread_local SqlRuntimeStats tls_sql_runtime_stats;
thread_local bool compliance_primary_key_mode = false;

bool IsKind(const Expr& e, TT t) noexcept { return e && e->Type() == t; }
bool IsCol(const Expr& e) noexcept { return IsKind(e, TT::kColumnValue); }
bool IsConst(const Expr& e) noexcept { return IsKind(e, TT::kConstantValue); }
bool IsFn(const Expr& e) noexcept { return IsKind(e, TT::kFunctionCallExp); }
bool IsRightOrFull(JT jt) noexcept {
  return jt == JT::kRight || jt == JT::kFull;
}
SteadyClock::time_point NowIf(bool on) noexcept {
  return on ? SteadyClock::now() : SteadyClock::time_point{};
}
Status Fail(string* err, SC code, string msg) {
  *err = std::move(msg);
  return StatusError(code, *err);
}
Status FailCode(string* err, Status code, string msg) {
  *err = std::move(msg);
  return code;
}
template <typename T>
Status ErrOf(string* err, const StatusOr<T>& r) {
  *err = r.GetStatus().GetMessage();
  return r.GetStatus();
}
bool HasSetOps(const SelStmt& s) {
  return !s.UnionAll().empty() || s.GetSetOperationTree() != nullptr;
}
bool HasOuterClauses(const SelStmt& s) {
  return s.Having() || s.Qualify() || s.HasDistinctOn() ||
         !s.WithQueries().empty() || HasSetOps(s);
}
bool IsStrictFlat(const SelStmt& s) {
  return !HasOuterClauses(s) && !s.AsStruct() && !s.WithTies() &&
         !s.ForUpdate();
}
void ClearResultMeta(vector<string>& names, vector<VT>& types,
                     vector<Column>& cols) {
  names.clear();
  types.clear();
  cols.clear();
}
void ResetPrepareMeta(string& last_error, string& last_dml_table,
                      optional<size_t>& parse_off, bool& parse_retryable,
                      optional<StatementType>& stmt_type, bool& literal_const,
                      vector<string>& names, vector<VT>& types,
                      vector<Column>& cols) {
  last_error.clear();
  last_dml_table.clear();
  parse_off.reset();
  parse_retryable = false;
  stmt_type.reset();
  literal_const = false;
  ClearResultMeta(names, types, cols);
}
void ClearOrder(QueryData& q) {
  q.order_expressions_.clear();
  q.order_ascending_.clear();
  q.order_nulls_first_.clear();
}
string StrOf(const Status& s) {
  std::ostringstream oss;
  oss << s;
  return oss.str();
}
Status DrainBatches(ExecutorBase& exec, Transaction* txn, vector<Row>& out,
                    vector<VT>* infer_types = nullptr,
                    size_t expected_width = 0, size_t max_rows = 0,
                    bool* aborted = nullptr) {
  DataChunk batch;
  size_t drained = 0;
  while (exec.NextBatch(&batch) != 0) {
    if (txn != nullptr && txn->HasStatementTimeout()) {
      RETURN_IF_FAIL(txn->CheckStatementTimeout());
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      Row row = batch.RowAt(i);
      if ((expected_width > 0 && row.values_.size() != expected_width) ||
          (max_rows > 0 && ++drained > max_rows)) {
        if (aborted != nullptr) {
          *aborted = true;
        }
        return Status::kSuccess;
      }
      if (infer_types != nullptr) {
        const size_t n = std::min(infer_types->size(), row.values_.size());
        for (size_t c = 0; c < n; ++c) {
          if ((*infer_types)[c] == VT::kNull && !row.values_[c].IsNull()) {
            (*infer_types)[c] = row.values_[c].type;
          }
        }
      }
      out.push_back(std::move(row));
    }
  }
  return exec.GetStatus();
}
template <typename Map>
auto CollectMapValues(const Map& m) {
  vector<typename Map::mapped_type> out;
  out.reserve(m.size());
  for (const auto& [_, v] : m) {
    out.push_back(v);
  }
  return out;
}
template <typename Exprs>
bool HasUniqueNotNullIndex(const Table& table, const Exprs& slots,
                           bool forbid_double) {
  const Schema& sc = table.GetSchema();
  for (size_t i = 0; i < table.IndexCount(); ++i) {
    const Index& idx = table.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.empty()) {
      continue;
    }
    if (rg::all_of(idx.sc_.key_, [&](slot_t k) {
          if (!slots.contains(k) ||
              std::cmp_greater_equal(k, sc.ColumnCount())) {
            return false;
          }
          const Column& c = sc.GetColumn(k);
          return c.IsNotNull() && (!forbid_double || c.Type() != VT::kDouble);
        })) {
      return true;
    }
  }
  return false;
}
bool IsPlainJoinEdge(const SelSrc& s) {
  return !s.unnest && !s.is_lateral && s.using_columns.empty() &&
         !s.from_nested_join && !NeedsRelationalEvaluation(s.join_condition);
}
bool CheckStarModifiers(const StarModifiers& mods,
                        const unordered_set<string>& ex,
                        const unordered_set<string>& rep, string* last_error) {
  if (ex.size() == mods.except_columns.size() &&
      rep.size() == mods.replace_items.size()) {
    return true;
  }
  *last_error = "star modifier column not present in any FROM relation";
  return false;
}
VT TypeTagToValueType(TT t) noexcept {
  switch (t) {
    case TT::kInteger:
    case TT::kBigInt:
      return VT::kInt64;
    case TT::kDouble:
      return VT::kDouble;
    case TT::kNumeric:
      return VT::kNumeric;
    case TT::kVarChar:
      return VT::kVarChar;
    case TT::kBytes:
      return VT::kBytes;
    case TT::kDate:
      return VT::kDate;
    case TT::kArray:
      return VT::kArray;
    default:
      return VT::kNull;
  }
}

optional<uint16_t> ExtractCastVectorDimension(const Expr& expr) {
  if (!IsFn(expr)) {
    return nullopt;
  }
  const auto& call = AsFn(expr);
  if ((call.FuncName() != "__cast_vector" &&
       call.FuncName() != "__safe_cast_vector") ||
      call.Args().size() != 2 || !IsConst(call.Args()[1])) {
    return nullopt;
  }
  const Value& v = call.Args()[1]->AsConstantValue().GetValue();
  if (v.type != VT::kInt64 || v.value.int_value < 1 ||
      std::cmp_greater(v.value.int_value, kMaxVectorDimension)) {
    return nullopt;
  }
  return static_cast<uint16_t>(v.value.int_value);
}

uint64_t ElapsedNs(SteadyClock::time_point started) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(SteadyClock::now() -
                                                           started)
          .count());
}

bool IsCatalogClean(const TxnCtx& ctx, const Database& db) {
  return !ctx.txn_.IsCatalogDirty() &&
         ctx.txn_.SnapshotTimestamp() >= db.LastCatalogCommitTimestamp();
}

void WarnOnUnexpectedOptimizerFailure(const Status& status,
                                      string_view optimizer) {
  if (status.GetCode() != SC::kNotImplemented) {
    LOG(WARN) << optimizer << " failed: " << ToString(status)
              << "; falling back to relational route";
  }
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

size_t QueryResult::ForEach(const function<void(const Row&)>& sink) {
  if (!executor_) {
    return 0;
  }
  size_t rows = 0;
  DataChunk chunk;
  while (const size_t n = executor_->NextBatchDraining(&chunk)) {
    for (size_t i = 0; i < n; ++i) {
      sink(chunk.RowAt(i));
    }
    rows += n;
  }
  return rows;
}

size_t QueryResult::Drain() {
  if (!executor_) {
    return 0;
  }
  size_t rows = 0;
  DataChunk chunk;
  while (const size_t n = executor_->NextBatchDraining(&chunk)) {
    rows += n;
  }
  return rows;
}

vector<Row> QueryResult::Collect() {
  const auto started = NowIf(tls_sql_runtime_profiling);
  vector<Row> rows;
  ForEach([&](const Row& row) { rows.push_back(row); });
  if (tls_sql_runtime_profiling) {
    tls_sql_runtime_stats.collect_ns += ElapsedNs(started);
  }
  return rows;
}

int64_t QueryResult::AffectedRows() {
  Row row;
  return (Next(&row) && row.values_.size() >= 2 && row[1].type == VT::kInt64)
             ? row[1].value.int_value
             : 0;
}

void QueryResult::Dump(std::ostream& output, int indent) const {
  if (executor_) {
    executor_->Dump(output, indent);
  }
}

Status SqlEngine::EnsureViewsRegistered(TxnCtx& ctx) {
  const uint64_t db_id = database_->CatalogInstanceId();
  const uint64_t epoch = database_->SchemaEpoch();
  static thread_local struct {
    uint64_t db_id{0}, epoch{0};
    bool valid{false};
  } empty_catalog;
  const bool stamp_matches = empty_catalog.valid &&
                             empty_catalog.db_id == db_id &&
                             empty_catalog.epoch == epoch;
  const bool clean = IsCatalogClean(ctx, *database_);
  if (clean) {
    if (stamp_matches) {
      const auto* existing = FindViewRegistry();
      if (existing == nullptr || rg::all_of(*existing, [](const auto& kv) {
            return kv.second.is_temp;
          })) {
        return Status::kSuccess;
      }
    }
    if (ViewRegistryRegisteredAt(db_id, epoch)) {
      return Status::kSuccess;
    }
  }
  ClearViewRegistryRegisteredStamp();
  if (stamp_matches && !clean) {
    empty_catalog = {};
  }
  ASSIGN_OR_RETURN(vector<string>, names, database_->ListViewDefinitions(ctx));
  if (names.empty()) {
    if (FindViewRegistry() != nullptr) {
      std::erase_if(ViewRegistry(),
                    [](const auto& kv) { return !kv.second.is_temp; });
      EraseViewRegistryIfEmpty();
    }
    if (clean) {
      empty_catalog = {.db_id = db_id, .epoch = epoch, .valid = true};
      SetViewRegistryRegisteredStamp(db_id, epoch);
    }
    return Status::kSuccess;
  }
  if (stamp_matches) {
    empty_catalog = {};
  }
  auto& registry = ViewRegistry();
  unordered_set<string> live;
  live.reserve(names.size());
  for (const string& name : names) {
    live.insert(AsciiToLower(name));
  }
  std::erase_if(registry, [&](const auto& kv) {
    return !kv.second.is_temp && !live.contains(kv.first);
  });
  bool complete = true;
  for (const string& name : names) {
    const string lowered = AsciiToLower(name);
    if (auto it = registry.find(lowered);
        it != registry.end() && it->second.is_temp) {
      continue;
    }
    registry.insert_or_assign(lowered, StoredViewDefinition{});
    auto fail = [&](string msg) {
      complete = false;
      registry[lowered].load_error = std::move(msg);
    };
    auto text = database_->GetViewDefinition(ctx, name);
    if (!text.HasValue()) {
      fail("definition read failed: " + text.GetStatus().GetMessage());
      continue;
    }
    const auto parsed = GoogleSqlFrontend::Parse(text.Value());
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
    if (const auto* q = ast.Value()->Child("Query")) {
      RegisterViewDefinition(name, *q, text.Value());
    } else {
      fail("definition AST parse failed: no Query node");
    }
  }
  if (complete && clean) {
    SetViewRegistryRegisteredStamp(db_id, epoch);
  }
  return Status::kSuccess;
}

namespace {

template <typename PrepareFn>
StatusOr<QueryResult> ExecutePreparedQuery(
    string_view trace_sql, string* last_error,
    optional<StatementType>* last_type, vector<string>* names,
    vector<VT>* types, vector<Column>* cols, size_t* fused, size_t* cte_push,
    size_t* inner_pull, size_t* cte_mat, PrepareFn&& prepare_fn) {
  static const bool kTraceFuzzSql =
      pl::GetEnv("TINYLAMB_FUZZ_TRACE_SQL") != nullptr;
  if (kTraceFuzzSql) {
    std::cerr << "[fuzz-sql] " << trace_sql << "\n" << std::flush;
  }
  ++tls_sql_execution_count;
  *fused = *cte_push = *inner_pull = *cte_mat = 0;
  const auto started = NowIf(tls_sql_runtime_profiling);
  try {
    StatusOr<Executor> prepared = prepare_fn();
    if (tls_sql_runtime_profiling) {
      tls_sql_runtime_stats.prepare_ns += ElapsedNs(started);
    }
    if (!prepared.HasValue()) {
      return prepared.GetStatus();
    }
    return QueryResult(std::move(prepared.Value()), *last_type, *names, *types,
                       *cols);
  } catch (const std::exception& e) {
    *last_error = e.what();
    return Status(Status::kUnknown, *last_error);
  }
}

string ParamTypesSignature(const vector<Value>& parameters) {
  string sig;
  sig.reserve(parameters.size());
  for (const Value& v : parameters) {
    char c = '?';
    if (v.IsNull()) {
      c = 'N';
    } else if (v.type == VT::kBytes) {
      c = v.IsVector() ? 'V' : 'B';
    } else {
      static constexpr std::array<pair<VT, char>, 8> kTags = {{
          {VT::kNull, 'N'},
          {VT::kInt64, 'I'},
          {VT::kDouble, 'D'},
          {VT::kVarChar, 'S'},
          {VT::kDate, 'd'},
          {VT::kNumeric, 'U'},
          {VT::kArray, 'A'},
          {VT::kStruct, 'T'},
      }};
      for (const auto& [vt, ch] : kTags) {
        if (v.type == vt) {
          c = ch;
          break;
        }
      }
    }
    sig.push_back(c);
  }
  return sig;
}

class ParameterizedSpecLruCache {
 public:
  static constexpr size_t kMaxEntries = 256;
  static constexpr size_t kMaxKeyBytes = 1ULL << 20;
  using WaitMode = SqlEngine::ForUpdateWaitMode;
  template <typename S>
  struct KeyT {
    S sql;
    S sig;
    WaitMode wait_mode{WaitMode::kWait};
    bool operator==(const KeyT&) const = default;
  };
  using Key = KeyT<string>;
  using KeyView = KeyT<string_view>;
  static KeyView ViewOf(const Key& k) noexcept {
    return {k.sql, k.sig, k.wait_mode};
  }
  struct KeyHash {
    size_t operator()(const KeyView& k) const noexcept {
      size_t h = std::hash<string_view>{}(k.sql);
      h ^= std::hash<string_view>{}(k.sig) * 0x9e3779b97f4a7c15ULL;
      return h ^ (static_cast<size_t>(k.wait_mode) + 0x517cc1b727220a95ULL);
    }
  };
  const ParameterizedTemplatePlan* FindAndTouch(string_view sql,
                                                string_view sig,
                                                WaitMode mode) {
    const auto it = index_.find({sql, sig, mode});
    if (it == index_.end()) {
      return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return &it->second->plan;
  }
  void Put(string_view sql, string_view sig, WaitMode mode,
           ParameterizedTemplatePlan plan) {
    const size_t key_size = sql.size() + sig.size();
    if (!plan.templatable || key_size > kMaxKeyBytes) {
      return;
    }
    if (const auto it = index_.find({sql, sig, mode}); it != index_.end()) {
      it->second->plan = std::move(plan);
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    while (!lru_.empty() && (lru_.size() >= kMaxEntries ||
                             key_bytes_ + key_size > kMaxKeyBytes)) {
      const auto last = std::prev(lru_.end());
      key_bytes_ -=
          std::min(key_bytes_, last->key.sql.size() + last->key.sig.size());
      index_.erase(ViewOf(last->key));
      lru_.erase(last);
    }
    lru_.push_front({{string(sql), string(sig), mode}, std::move(plan)});
    key_bytes_ += key_size;
    index_.emplace(ViewOf(lru_.front().key), lru_.begin());
  }

 private:
  struct Entry {
    Key key;
    ParameterizedTemplatePlan plan;
  };
  using List = std::list<Entry>;
  List lru_;
  unordered_map<KeyView, List::iterator, KeyHash> index_;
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

StatusOr<QueryResult> SqlEngine::Execute(TxnCtx& ctx, string_view sql) {
  return ExecutePreparedQuery(
      sql, &last_error_, &last_statement_type_, &result_column_names_,
      &result_column_types_, &result_columns_, &fused_sibling_aggregates_,
      &cte_restriction_pushdowns_, &inner_prefix_pullups_,
      &cte_materialization_attempts_, [&]() { return Prepare(ctx, sql); });
}

namespace {

bool LookupOuterScopeValue(const CN& col, const rd::Scope* outer, Value* out) {
  for (const rd::Scope* cur = outer; cur != nullptr; cur = cur->outer) {
    if (cur->schema == nullptr || cur->row == nullptr) {
      continue;
    }
    const int off = cur->schema->Offset(col);
    if (off >= 0 && static_cast<size_t>(off) < cur->row->Count()) {
      *out = (*cur->row)[static_cast<size_t>(off)];
      return true;
    }
    if (!col.schema.empty()) {
      for (slot_t i = 0; i < cur->schema->ColumnCount(); ++i) {
        const CN& sc = cur->schema->GetColumn(i).Name();
        if ((EqCi(sc.schema, col.schema) ||
             EqCi(cur->schema->Name(), col.schema)) &&
            EqCi(sc.name, col.name) && i < cur->row->Count()) {
          *out = (*cur->row)[i];
          return true;
        }
      }
    } else {
      for (slot_t i = 0; i < cur->schema->ColumnCount(); ++i) {
        const CN& sc = cur->schema->GetColumn(i).Name();
        if (EqCi(sc.name, col.name) && i < cur->row->Count()) {
          *out = (*cur->row)[i];
          return true;
        }
      }
      // Single-column value-table relation reference (e.g. `SELECT p` where
      // `p` is a proto/value-table alias in the outer FROM scope).
      size_t rel_matches = 0;
      slot_t rel_slot = 0;
      for (slot_t i = 0; i < cur->schema->ColumnCount(); ++i) {
        const CN& sc = cur->schema->GetColumn(i).Name();
        if (EqCi(sc.schema, col.name) || EqCi(cur->schema->Name(), col.name)) {
          ++rel_matches;
          rel_slot = i;
        }
      }
      if (rel_matches == 1 && rel_slot < cur->row->Count()) {
        *out = (*cur->row)[rel_slot];
        return true;
      }
    }
  }
  return false;
}

void BindOuterScopeInStatement(  // NOLINT(misc-no-recursion)
    TxnCtx& ctx, SelStmt* stmt, const rd::Scope* outer,
    const unordered_set<string>& shadow_rels,
    const unordered_set<string>& shadow_cols,
    const unordered_map<string, Plan>* inherited_ctes = nullptr) {
  if (stmt == nullptr || outer == nullptr) {
    return;
  }
  unordered_set<string> inner_rels = shadow_rels;
  unordered_set<string> inner_cols = shadow_cols;
  for (const auto& [cte_name, cte_body] : stmt->WithQueries()) {
    inner_rels.insert(AsciiToLower(cte_name));
    if (cte_body) {
      for (const NamedExpr& ne : cte_body->SelectList()) {
        if (!ne.name.empty()) {
          inner_cols.insert(AsciiToLower(ne.name));
        }
      }
    }
  }
  for (const SelSrc& s : stmt->Sources()) {
    if (!s.alias.empty()) {
      inner_rels.insert(AsciiToLower(s.alias));
    } else if (!s.table.empty()) {
      inner_rels.insert(AsciiToLower(s.table));
    }
    if (!s.table.empty()) {
      if (auto tbl = ctx.GetTable(s.table); tbl.HasValue() && tbl.Value()) {
        const Schema& sc = tbl.Value()->GetSchema();
        for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
          inner_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
        }
      } else if (inherited_ctes != nullptr) {
        if (auto cit = inherited_ctes->find(s.table);
            cit != inherited_ctes->end() && cit->second) {
          const Schema& sc = cit->second->GetSchema();
          for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
            inner_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
          }
        }
      }
    }
    if (s.unnest || (!s.table.empty() && s.table.find('.') != string::npos)) {
      if (!s.alias.empty()) {
        inner_cols.insert(AsciiToLower(s.alias));
      }
      if (!s.offset_alias.empty()) {
        inner_cols.insert(AsciiToLower(s.offset_alias));
      }
    }
    if (s.query) {
      for (const NamedExpr& ne : s.query->SelectList()) {
        if (!ne.name.empty()) {
          inner_cols.insert(AsciiToLower(ne.name));
        }
      }
    }
  }
  auto bind_expr = [&](auto&& self, const Expr& e) -> Expr {
    if (!e) {
      return e;
    }
    if (e->Type() == TT::kColumnValue) {
      const CN& c = AsCol(e);
      if (c.name == "*") {
        return e;
      }
      if (!c.schema.empty()) {
        if (inner_rels.contains(AsciiToLower(c.schema))) {
          return e;
        }
      } else if (inner_cols.contains(AsciiToLower(c.name))) {
        return e;
      }
      Value v;
      if (LookupOuterScopeValue(c, outer, &v)) {
        return ConstantValueExp(std::move(v));
      }
      if (const size_t dot = c.name.find('.'); dot != string::npos) {
        const CN base(c.schema, c.name.substr(0, dot));
        if (LookupOuterScopeValue(base, outer, &v)) {
          Expr cur = ConstantValueExp(std::move(v));
          string_view tail = string_view(c.name).substr(dot + 1);
          while (!tail.empty()) {
            const size_t next = tail.find('.');
            const string_view seg =
                next == string_view::npos ? tail : tail.substr(0, next);
            if (!seg.empty()) {
              cur = FunctionCallExp(
                  "__get_field_safe",
                  {std::move(cur), ConstantValueExp(Value(string(seg)))});
            }
            if (next == string_view::npos) {
              break;
            }
            tail.remove_prefix(next + 1);
          }
          return cur;
        }
      }
      if (!c.schema.empty() &&
          LookupOuterScopeValue(CN("", c.schema), outer, &v)) {
        Expr cur = ConstantValueExp(std::move(v));
        string_view tail = c.name;
        while (!tail.empty()) {
          const size_t next = tail.find('.');
          const string_view seg =
              next == string_view::npos ? tail : tail.substr(0, next);
          if (!seg.empty()) {
            cur = FunctionCallExp(
                "__get_field_safe",
                {std::move(cur), ConstantValueExp(Value(string(seg)))});
          }
          if (next == string_view::npos) {
            break;
          }
          tail.remove_prefix(next + 1);
        }
        return cur;
      }
      return e;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& qe = e->AsQueryExpression();
      Expr new_test = qe.Test() ? self(self, qe.Test()) : qe.Test();
      shared_ptr<SelStmt> new_sub = qe.Query();
      if (new_sub) {
        auto sub_copy = make_shared<SelStmt>(*new_sub);
        BindOuterScopeInStatement(ctx, sub_copy.get(), outer, inner_rels,
                                  inner_cols, inherited_ctes);
        new_sub = std::move(sub_copy);
      }
      auto cloned = make_shared<QueryExpression>(
          std::move(new_sub), std::move(new_test), qe.Exists(), qe.Negated(),
          qe.Op(), qe.Mode());
      if (qe.ArrayResult()) {
        cloned->SetArrayResult(true);
        cloned->SetArrayElementSqlType(qe.ArrayElementSqlType());
      }
      return cloned;
    }
    vector<Expr> kids = ExpressionChildren(e);
    bool ch = false;
    for (Expr& k : kids) {
      Expr nk = self(self, k);
      if (nk != k) {
        k = std::move(nk);
        ch = true;
      }
    }
    return ch ? WithExpressionChildren(e, std::move(kids)) : e;
  };
  if (stmt->WhereClause()) {
    stmt->SetWhereClause(bind_expr(bind_expr, stmt->WhereClause()));
  }
  if (stmt->Having()) {
    stmt->SetHaving(bind_expr(bind_expr, stmt->Having()));
  }
  if (stmt->Qualify()) {
    stmt->SetQualify(bind_expr(bind_expr, stmt->Qualify()));
  }
  if (!stmt->SelectList().empty()) {
    vector<NamedExpr> sl = stmt->SelectList();
    for (NamedExpr& ne : sl) {
      ne.expression = bind_expr(bind_expr, ne.expression);
    }
    stmt->SetSelectList(std::move(sl));
  }
  if (!stmt->GroupBy().empty()) {
    vector<Expr> gb = stmt->GroupBy();
    for (Expr& g : gb) {
      g = bind_expr(bind_expr, g);
    }
    stmt->SetGroupBy(std::move(gb));
  }
  if (!stmt->OrderBy().empty()) {
    vector<SelStmt::OrderByTerm> ob = stmt->OrderBy();
    for (auto& t : ob) {
      Expr ne = bind_expr(bind_expr, t.expression);
      if (ne != t.expression) {
        t.expression = std::move(ne);
        t.ordinal_resolved = true;
      }
    }
    stmt->SetOrderBy(std::move(ob));
  }
  if (!stmt->Sources().empty()) {
    vector<SelSrc> srcs = stmt->Sources();
    for (SelSrc& s : srcs) {
      if (!s.unnest && !s.query && !s.table.empty()) {
        if (const size_t dot = s.table.find('.'); dot != string::npos) {
          const string head = s.table.substr(0, dot);
          const string rest = s.table.substr(dot + 1);
          if (!inner_rels.contains(AsciiToLower(head)) &&
              !inner_cols.contains(AsciiToLower(head))) {
            const size_t dot2 = rest.find('.');
            const string seg1 =
                dot2 == string::npos ? rest : rest.substr(0, dot2);
            string_view tail = dot2 == string_view::npos
                                   ? string_view{}
                                   : string_view(rest).substr(dot2 + 1);
            Value v;
            Expr bound_path;
            if (LookupOuterScopeValue(CN(head, seg1), outer, &v)) {
              bound_path = ConstantValueExp(std::move(v));
            } else if (LookupOuterScopeValue(CN("", head), outer, &v)) {
              bound_path = ConstantValueExp(std::move(v));
              tail = rest;
            }
            if (bound_path) {
              while (!tail.empty()) {
                const size_t next = tail.find('.');
                const string_view seg =
                    next == string_view::npos ? tail : tail.substr(0, next);
                if (!seg.empty()) {
                  bound_path =
                      FunctionCallExp("__get_field_safe",
                                      {std::move(bound_path),
                                       ConstantValueExp(Value(string(seg)))});
                }
                if (next == string_view::npos) {
                  break;
                }
                tail.remove_prefix(next + 1);
              }
              if (s.alias.empty()) {
                const size_t last_dot = s.table.rfind('.');
                s.alias = last_dot == string::npos
                              ? s.table
                              : s.table.substr(last_dot + 1);
              }
              s.unnest = std::move(bound_path);
              s.table.clear();
            }
          }
        }
      }
      if (s.join_condition) {
        s.join_condition = bind_expr(bind_expr, s.join_condition);
      }
      if (s.unnest) {
        s.unnest = bind_expr(bind_expr, s.unnest);
      }
      if (s.query) {
        auto qcopy = make_shared<SelStmt>(*s.query);
        BindOuterScopeInStatement(ctx, qcopy.get(), outer, inner_rels,
                                  inner_cols, inherited_ctes);
        s.query = std::move(qcopy);
      }
    }
    stmt->SetSources(std::move(srcs));
  }
  if (!stmt->UnionAll().empty()) {
    vector<shared_ptr<SelStmt>> new_branches;
    new_branches.reserve(stmt->UnionAll().size());
    for (const auto& br : stmt->UnionAll()) {
      if (br) {
        auto copy = make_shared<SelStmt>(*br);
        BindOuterScopeInStatement(ctx, copy.get(), outer, shadow_rels,
                                  shadow_cols, inherited_ctes);
        new_branches.push_back(std::move(copy));
      } else {
        new_branches.push_back(nullptr);
      }
    }
    const auto kinds = stmt->SetOperationKinds();
    const auto matches = stmt->Matches();
    stmt->ClearUnionAll();
    for (size_t i = 0; i < new_branches.size(); ++i) {
      stmt->AddSetOperation(
          i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll,
          std::move(new_branches[i]),
          i < matches.size() ? matches[i] : SetOperationMatch{});
    }
  }
  if (!stmt->WithQueries().empty()) {
    vector<pair<string, shared_ptr<SelStmt>>> copied_ctes;
    copied_ctes.reserve(stmt->WithQueries().size());
    for (const string& cte_name : stmt->WithQueryOrder()) {
      auto it = stmt->WithQueries().find(cte_name);
      if (it == stmt->WithQueries().end() || !it->second) {
        continue;
      }
      auto copy = make_shared<SelStmt>(*it->second);
      BindOuterScopeInStatement(ctx, copy.get(), outer, shadow_rels,
                                shadow_cols);
      copied_ctes.emplace_back(cte_name, std::move(copy));
    }
    for (const auto& [cte_name, cte_body] : stmt->WithQueries()) {
      if (!cte_body || rg::any_of(copied_ctes, [&](const auto& kv) {
            return kv.first == cte_name;
          })) {
        continue;
      }
      auto copy = make_shared<SelStmt>(*cte_body);
      BindOuterScopeInStatement(ctx, copy.get(), outer, shadow_rels,
                                shadow_cols);
      copied_ctes.emplace_back(cte_name, std::move(copy));
    }
    unordered_set<string> rec_names;
    unordered_map<string, RecursiveDepthSpec> depth_specs;
    for (const auto& [cte_name, _] : copied_ctes) {
      if (stmt->IsRecursiveWith(cte_name)) {
        rec_names.insert(cte_name);
      }
      if (const auto* ds = stmt->RecursiveDepthOf(cte_name)) {
        depth_specs.emplace(cte_name, *ds);
      }
    }
    stmt->ClearWithQueries();
    for (auto& [cte_name, copy] : copied_ctes) {
      if (rec_names.contains(cte_name)) {
        stmt->AddRecursiveWithQuery(cte_name, std::move(copy));
      } else {
        stmt->AddWithQuery(cte_name, std::move(copy));
      }
      if (auto dit = depth_specs.find(cte_name); dit != depth_specs.end()) {
        stmt->SetRecursiveDepth(cte_name, dit->second);
      }
    }
  }
}

}  // namespace

SubqFn SqlEngine::MakeSubqueryExecutor() const {
  return [db = database_, allow_snapshot_proof = allow_snapshot_proof_scans_,
          captured_ctes = inherited_shared_ctes_](
             TxnCtx& sub_ctx, const SelStmt& stmt, const rd::Scope* outer,
             const rd::CteMap& inherited_ctes) -> StatusOr<rd::Relation> {
    if (db == nullptr) {
      return StatusError(SC::kRuntimeError,
                         "subquery execution requires an active Database");
    }
    SqlEngine sub_engine(*db);
    sub_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof;
    sub_engine.inherited_shared_ctes_ = captured_ctes;
    // Never let a recursive CTE's body re-bind to its own RecursiveCtePlan or
    // shadow inner WITH definitions.
    for (auto it = sub_engine.inherited_shared_ctes_.begin();
         it != sub_engine.inherited_shared_ctes_.end();) {
      const bool self_rec =
          it->second && it->second->NodeKind() == PlanKind::kRecursiveCte &&
          static_cast<const RecursiveCtePlan*>(it->second.get())
                  ->Body()
                  .get() == &stmt;
      if (self_rec || stmt.WithQueries().contains(it->first)) {
        it = sub_engine.inherited_shared_ctes_.erase(it);
      } else {
        ++it;
      }
    }
    for (const auto& [cte_name, cte_rel] : inherited_ctes) {
      if (!cte_rel) {
        continue;
      }
      vector<Row> cte_rows;
      if (!cte_rel->HasSpill()) {
        cte_rows = cte_rel->rows;
      } else {
        RETURN_IF_FAIL(
            cte_rel->ForEachRow([&](const Row& r) { cte_rows.push_back(r); }));
      }
      sub_engine.RegisterPrebuiltCte(cte_name, std::move(cte_rows),
                                     cte_rel->schema);
    }
    auto bound = make_unique<SelStmt>(stmt);
    if (outer != nullptr) {
      BindOuterScopeInStatement(sub_ctx, bound.get(), outer, {}, {},
                                &sub_engine.inherited_shared_ctes_);
    }
    ASSIGN_OR_RETURN(Executor, exec,
                     sub_engine.PrepareStatement(sub_ctx, std::move(bound)));
    const auto& names = sub_engine.result_column_names_;
    const auto& types = sub_engine.result_column_types_;
    const auto& col_defs = sub_engine.result_columns_;
    vector<Column> cols;
    cols.reserve(names.size());
    for (size_t i = 0; i < names.size(); ++i) {
      if (col_defs.size() == names.size()) {
        Column c = col_defs[i];
        c.Name() = CN("", names[i]);
        cols.push_back(std::move(c));
      } else {
        cols.emplace_back(names[i], i < types.size() ? types[i] : VT::kNull);
      }
    }
    rd::Relation rel;
    rel.schema = Schema("", std::move(cols));
    RETURN_IF_FAIL(DrainBatches(*exec, nullptr, rel.rows));
    return rel;
  };
}

StatusOr<QueryResult> SqlEngine::ExecuteParameterized(
    TxnCtx& ctx, string_view sql_with_dollar_params,
    const vector<Value>& parameters) {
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
  StatementTimeoutExecutor(Executor inner, int64_t deadline_ns,
                           shared_ptr<const std::atomic<bool>> cancel = nullptr)
      : inner_(std::move(inner)),
        deadline_ns_(deadline_ns),
        cancel_signal_(std::move(cancel)) {}
  size_t NextBatch(DataChunk* dst,
                   size_t max_rows = kDefaultVectorSize) override {
    if (FailedDeadline()) {
      return 0;
    }
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns_,
                                                     cancel_signal_.get());
    const size_t n = inner_->NextBatch(dst, max_rows);
    return (FailWithChildOf(*inner_) || FailedDeadline()) ? 0 : n;
  }
  void Dump(std::ostream& o, int i) const override { inner_->Dump(o, i); }
  void Explain(std::ostream& o, int i) const override { inner_->Explain(o, i); }
  bool AttachRuntimeFilter(const shared_ptr<const RuntimeFilterGroup>& g,
                           slot_t col, VT type) override {
    return inner_->AttachRuntimeFilter(g, col, type);
  }
  [[nodiscard]] Status GetStatus() const override {
    const Status s = ExecutorBase::GetStatus();
    return s != Status::kSuccess ? s : inner_->GetStatus();
  }

 private:
  bool FailedDeadline() {
    Status s = Status::kSuccess;
    if (cancel_signal_ && cancel_signal_->load(std::memory_order_acquire)) {
      s = StatusError(SC::kQueryCanceled, "query canceled");
    } else if (deadline_ns_ != 0 &&
               std::chrono::duration_cast<std::chrono::nanoseconds>(
                   SteadyClock::now().time_since_epoch())
                       .count() >= deadline_ns_) {
      s = StatusError(SC::kQueryCanceled, "statement timeout exceeded");
    }
    if (s != Status::kSuccess) {
      FailWith(s);
      return true;
    }
    return false;
  }
  Executor inner_;
  int64_t deadline_ns_{0};
  shared_ptr<const std::atomic<bool>> cancel_signal_;
};

StatusOr<Executor> FinishPrepareWithTimeout(Transaction& txn,
                                            StatusOr<Executor> exec,
                                            bool wrote_during_prepare,
                                            string* last_error) {
  auto mark_if_wrote = [&] {
    if (wrote_during_prepare) {
      txn.MarkFailed();
    }
  };
  if (!exec.HasValue()) {
    mark_if_wrote();
    return exec;
  }
  const bool check = txn.HasStatementTimeout() || txn.IsCanceled();
  if (check) {
    if (const Status ts = txn.CheckStatementTimeout(); ts != Status::kSuccess) {
      mark_if_wrote();
      if (last_error != nullptr) {
        *last_error = ts.GetMessage();
      }
      return ts;
    }
  }
  if (wrote_during_prepare) {
    return exec;
  }
  return Executor(make_shared<StatementTimeoutExecutor>(
      exec.MoveValue(), check ? txn.StatementDeadlineNs() : 0,
      txn.CancelSignal()));
}

bool HasAnySelectAggregate(const SelStmt& s) {
  return rg::any_of(s.SelectList(), [](const auto& item) {
    return rd::ContainsAggregate(item.expression);
  });
}

bool IsValueTableCall(const Expr& e) {
  if (!IsFn(e)) {
    return false;
  }
  const auto& fn = AsFn(e).FuncName();
  return fn == "__value_table_value" || fn == "__proto_new";
}

Expr UnwrapValueTableStar(const Expr& e, bool allow_proto_new = true,
                          bool* wrapped = nullptr) {
  if (wrapped != nullptr) {
    *wrapped = false;
  }
  if (IsFn(e)) {
    const auto& call = AsFn(e);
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

bool SourceMatchesQualifier(const SelSrc& s, string_view q) {
  return (!s.alias.empty() && EqCi(s.alias, q)) ||
         (!s.table.empty() && EqCi(s.table, q));
}

template <typename Pred>
bool AnySelectOrOrderExpr(const SelStmt& s, Pred&& pred) {
  return rg::any_of(s.SelectList(),
                    [&](const auto& i) { return pred(i.expression); }) ||
         rg::any_of(s.OrderBy(),
                    [&](const auto& t) { return pred(t.expression); });
}

bool ExpressionContainsWindow(const Expr& e) {
  return AnyExpressionNode(
      e, [](const Expr& n) { return n->Type() == TT::kWindowFunctionExp; },
      /*descend_query=*/false);
}

bool WindowItemRoutable(const Expr& e) {
  if (!ExpressionContainsWindow(e)) {
    return false;
  }
  size_t counter = 0;
  unordered_map<string, size_t> dedup;
  auto ex = ExtractWindowCalls(e, &counter, &dedup);
  return ex && !NeedsRelationalEvaluation(ex->first) &&
         rg::all_of(ex->second, [](const ExtractedWindow& s) {
           return IsKind(s.call, TT::kWindowFunctionExp) &&
                  rg::all_of(ExpressionChildren(s.call), [](const Expr& c) {
                    return !c || !NeedsRelationalEvaluation(c);
                  });
         });
}

bool StatementWindowRoutable(const SelStmt& select) {
  bool found = false;
  const auto check = [&](const Expr& e) {
    if (!e) {
      return true;
    }
    if (rd::ContainsAggregate(e)) {
      return false;
    }
    if (!ExpressionContainsWindow(e)) {
      return true;
    }
    found = true;
    return WindowItemRoutable(e);
  };
  return !AnySelectOrOrderExpr(select,
                               [&](const Expr& e) { return !check(e); }) &&
         check(select.Qualify()) && found;
}

bool StatisticalAggregateOnlyRelational(const Expr& e) {
  if (!e) {
    return true;
  }
  const TT t = e->Type();
  if (t == TT::kAggregateExp) {
    const auto& agg = AsAgg(e);
    const auto k = agg.GetType();
    if (IsExtendedAggregate(k) && !IsStatisticalAggregate(k)) {
      return false;
    }
    if (k == AggregationType::kCount && agg.Child() &&
        IsStarColumn(agg.Child())) {
      return true;
    }
  } else if (t == TT::kQueryExp || t == TT::kIntervalExp ||
             t == TT::kWindowFunctionExp) {
    return false;
  } else if (t == TT::kFunctionCallExp) {
    const auto& fn = AsFn(e);
    if (fn.FuncName() == "__value_table_value") {
      return !NeedsRelationalEvaluation(e);
    }
    if (NeedsRelationalEvaluation(FunctionCallExp(fn.FuncName(), {}))) {
      return false;
    }
  } else if (t == TT::kColumnValue) {
    const CN& c = AsCol(e);
    return c.name != "*" && c.schema.find('.') == kNpos &&
           c.name.find('.') == kNpos;
  }
  return rg::all_of(ExpressionChildren(e), StatisticalAggregateOnlyRelational);
}

optional<size_t> FindColumnIdxCi(const Schema& schema, string_view name) {
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (EqCi(schema.GetColumn(i).Name().name, name)) {
      return i;
    }
  }
  return nullopt;
}

const Column* FindColumnCi(const Schema& schema, string_view name) {
  auto idx = FindColumnIdxCi(schema, name);
  return idx ? &schema.GetColumn(*idx) : nullptr;
}

bool PostRewriteNeedsRelational(
    const SelStmt& select, const LiftedCtes* lifted = nullptr,
    bool include_grouping = true,
    const unordered_map<string, Plan>* derived_plans = nullptr) {
  auto is_lifted = [&](const SelSrc& s) {
    return derived_plans != nullptr && !s.alias.empty() &&
           derived_plans->contains(s.alias);
  };
  bool single_rf = false;
  if (select.Sources().size() == 2) {
    const auto& [a, b] = pair<const SelSrc&, const SelSrc&>(
        select.Sources()[0], select.Sources()[1]);
    single_rf = (!a.query || is_lifted(a)) && IsPlainJoinEdge(a) &&
                (a.join_type == JT::kCross || a.join_type == JT::kInner) &&
                IsRightOrFull(b.join_type) && (!b.query || is_lifted(b)) &&
                b.join_condition && IsPlainJoinEdge(b);
  }
  static const bool trace_route = pl::GetEnv("TINYLAMB_TRACE_ROUTE") != nullptr;
  for (const SelSrc& s : select.Sources()) {
    if ((s.query && !is_lifted(s)) || !IsPlainJoinEdge(s) ||
        (IsRightOrFull(s.join_type) && !single_rf)) {
      if (trace_route) {
        LOG(INFO) << "route:relational source query=" << (s.query != nullptr)
                  << " unnest=" << s.unnest << " lateral=" << s.is_lateral
                  << " nested=" << s.from_nested_join;
      }
      return true;
    }
  }
  if (!select.WithQueries().empty() &&
      (lifted == nullptr || !lifted->fully_covered)) {
    return true;
  }
  const bool window_routed = StatementWindowRoutable(select);
  const auto expr_blocked = [&](const Expr& e) {
    if (!NeedsRelationalEvaluation(e) ||
        (window_routed && ExpressionContainsWindow(e) &&
         WindowItemRoutable(e))) {
      return false;
    }
    return include_grouping || !StatisticalAggregateOnlyRelational(e);
  };
  for (const NamedExpr& item : select.SelectList()) {
    if (expr_blocked(item.expression)) {
      return true;
    }
    bool ordinary_star = false;
    (void)UnwrapValueTableStar(item.expression, false, &ordinary_star);
    if (!ordinary_star && IsValueTableCall(item.expression)) {
      return true;
    }
  }
  if (NeedsRelationalEvaluation(select.WhereClause()) ||
      (NeedsRelationalEvaluation(select.Having()) &&
       (include_grouping ||
        !StatisticalAggregateOnlyRelational(select.Having()))) ||
      rg::any_of(select.OrderBy(),
                 [&](const auto& t) { return expr_blocked(t.expression); })) {
    return true;
  }
  const bool qualify_routed = window_routed && select.Qualify() &&
                              !ContainsQueryExpression(select.Qualify()) &&
                              (!ExpressionContainsWindow(select.Qualify()) ||
                               WindowItemRoutable(select.Qualify()));
  const bool distinct_on_blocked =
      select.HasDistinctOn() &&
      (select.WithTies() || rg::any_of(select.DistinctOn(), [&](const Expr& e) {
         return !e || expr_blocked(e) || rd::ContainsAggregate(e);
       }));
  return (rd::HasWindowFunctions(select) && !window_routed) ||
         (select.Qualify() && !qualify_routed) ||
         (include_grouping && (!select.GroupBy().empty() || select.Having())) ||
         !select.UnionAll().empty() ||
         select.GetSetOperationTree() != nullptr || distinct_on_blocked;
}

bool ProjectionContainsUniqueKey(const Plan& plan,
                                 const vector<NamedExpr>& columns,
                                 size_t visible_columns) {
  const Table* table = plan->ScanSource();
  if (table == nullptr) {
    return false;
  }
  const size_t count = std::min(visible_columns, columns.size());
  unordered_set<slot_t> projected;
  projected.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (IsCol(columns[i].expression)) {
      if (const int off =
              table->GetSchema().Offset(AsCol(columns[i].expression));
          off >= 0) {
        projected.insert(static_cast<slot_t>(off));
      }
    }
  }
  return HasUniqueNotNullIndex(*table, projected, /*forbid_double=*/false);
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
  TimedSelectReuse(Executor inner, string fingerprint, CompiledPlanPtr plan)
      : inner_(std::move(inner)),
        fingerprint_(std::move(fingerprint)),
        plan_(std::move(plan)),
        started_(SteadyClock::now()) {}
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
    plan_->retired.store(true, kRelaxed);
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
      if (plan_->reuse_error_streak.fetch_add(1, kRelaxed) + 1 >= 3U) {
        Retire();
      }
      return;
    }
    plan_->reuse_error_streak.store(0, kRelaxed);
    if (rows_ == 0) {
      return;
    }
    const uint64_t elapsed = ElapsedNs(started_);
    uint64_t baseline = plan_->reuse_baseline_ns.load(kRelaxed);
    if (baseline == 0 && plan_->reuse_baseline_ns.compare_exchange_strong(
                             baseline, elapsed, kRelaxed)) {
      return;
    }
    if (SelectReuseExceededThreshold(elapsed, baseline)) {
      Retire();
    }
  }
  Executor inner_;
  string fingerprint_;
  CompiledPlanPtr plan_;
  SteadyClock::time_point started_;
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
  if (statement.Type() != ST::kSelect) {
    return false;
  }
  const auto& select = dynamic_cast<const SelStmt&>(statement);
  return select.HasLimit() && select.Limit() == 0;
}

bool CanBindZeroLimitExpression(const Expr& e) {
  if (!e) {
    return true;
  }
  const TypeTag t = e->Type();
  if (t == TT::kColumnValue || t == TT::kConstantValue) {
    return true;
  }
  if (t != TT::kBinaryExp && t != TT::kUnaryExp && t != TT::kCastExp) {
    return false;
  }
  return rg::all_of(ExpressionChildren(e), CanBindZeroLimitExpression);
}

struct TemplateLruEntry {
  string key;
  shared_ptr<Statement> statement;
  uint64_t epoch{0};
  size_t charged_bytes{0};
};

// A template is the parsed AST, which has views expanded inline, so it is only
// valid for the schema generation it was parsed under.  Database epochs start
// from a per-database range (next_database_epoch_base), so the stamp also
// identifies the database; a view DDL bumps it and orphans stale entries.
constexpr size_t kTemplateEntryFixedBytes = 512U;

size_t EstimateTemplateEntryBytes(string_view key) noexcept {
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
  shared_ptr<Statement> FindAndTouch(string_view key, uint64_t epoch,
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
  size_t Put(const string& key, shared_ptr<Statement> statement, uint64_t epoch,
             size_t max_entries, size_t max_key_bytes) {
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
      index_.emplace(string_view(lru_.front().key), lru_.begin());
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
  using Index = unordered_map<string_view, List::iterator>;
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
    return EraseIterator(index_.find(string_view(lru_.back().key)));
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
  TemplateShard& ShardFor(string_view fingerprint) {
    return shards_[std::hash<string_view>{}(fingerprint) %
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
          Bump(PlanCacheStats().template_evictions);
        }
      }
    };
    const size_t start =
        reclaim_cursor_.fetch_add(1, kRelaxed) % kTemplateCacheShards;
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

template <typename Fn>
auto WithLocalTemplate(TemplateCacheState& state, Fn&& fn,
                       decltype(fn(std::declval<TemplateLruMap&>())) fallback) {
  ThreadLocalTemplateCache& local = LocalTemplateCache();
  LocalTemplateOpGuard guard(state, local);
  return guard.active ? fn(local.map) : std::move(fallback);
}

bool IsBareCol(const Expr& e) noexcept {
  return IsCol(e) && AsCol(e).schema.empty();
}

void RememberLocalTemplate(const string& fp, shared_ptr<Statement> stmt,
                           uint64_t epoch) {
  (void)WithLocalTemplate(
      TemplateCacheState::Instance(),
      [&](TemplateLruMap& m) {
        return m.Put(fp, std::move(stmt), epoch, kMaxCachedTemplates,
                     kMaxLocalCachedTemplateKeyBytes);
      },
      size_t{0});
}

void RememberTemplate(const string& fp, unique_ptr<Statement> stmt,
                      uint64_t epoch) {
  if (fp.size() > kMaxShardCachedTemplateKeyBytes) {
    return;
  }
  auto& state = TemplateCacheState::Instance();
  shared_ptr<Statement> shared(std::move(stmt));
  RememberLocalTemplate(fp, shared, epoch);
  size_t evicted = 0;
  {
    auto& shard = state.ShardFor(fp);
    std::scoped_lock lock(shard.mutex);
    evicted = shard.cache.Put(fp, std::move(shared), epoch,
                              kMaxCachedTemplatesPerShard,
                              kMaxShardCachedTemplateKeyBytes);
  }
  if (evicted > 0) {
    PlanCacheStats().template_evictions.fetch_add(evicted, kRelaxed);
  }
}

shared_ptr<Statement> FindTemplate(const string& fp, uint64_t epoch) {
  auto& state = TemplateCacheState::Instance();
  if (auto hit = WithLocalTemplate(
          state,
          [&](TemplateLruMap& m) { return m.FindAndTouch(fp, epoch, true); },
          shared_ptr<Statement>{})) {
    return hit;
  }
  shared_ptr<Statement> shared_hit;
  {
    auto& shard = state.ShardFor(fp);
    std::scoped_lock lock(shard.mutex);
    shared_hit = shard.cache.FindAndTouch(fp, epoch, false);
  }
  if (shared_hit != nullptr) {
    RememberLocalTemplate(fp, shared_hit, epoch);
  }
  return shared_hit;
}

class PreparedExecutorPlan final : public PlanBase {
 public:
  PreparedExecutorPlan(Executor executor, Schema schema,
                       string label = "SetOpBranch")
      : executor_(std::move(executor)),
        schema_(std::move(schema)),
        stats_(TableStatistics(schema_)),
        label_(std::move(label)) {}
  Executor EmitExecutor(TxnCtx& /*ctx*/) const override { return executor_; }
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
  [[nodiscard]] string ToString() const override { return label_; }
  [[nodiscard]] const Executor& GetExecutor() const { return executor_; }

 private:
  Executor executor_;
  Schema schema_;
  TableStatistics stats_;
  string label_;
};

CustomPlanLowerer MakePreparedExecutorLowerer() {
  return MakeGroupedPlanLowerer([](const Plan& plan, TxnCtx&, PipelineGraph*,
                                   LoweredStream* out) -> StatusOr<bool> {
    const auto* wrapped = dynamic_cast<const PreparedExecutorPlan*>(plan.get());
    if (!wrapped) {
      return false;
    }
    out->source = make_shared<StreamingExecutorSource>(wrapped->GetExecutor(),
                                                       wrapped->ToString());
    out->operators.clear();
    out->schema = wrapped->GetSchema();
    out->scan_origin.reset();
    return true;
  });
}

void AppendVisiblePostProjection(POpts* opts, const Schema& schema,
                                 size_t visible_columns) {
  const size_t n = std::min<size_t>(visible_columns, schema.ColumnCount());
  vector<Column> cols;
  cols.reserve(n);
  opts->post_projection.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    opts->post_projection.emplace_back(schema.GetColumn(i).Name());
    cols.push_back(schema.GetColumn(i));
  }
  opts->post_projection_schema = Schema("", std::move(cols));
}

vector<TopNKey> ToTopNKeys(const vector<KeySpec>& keys) {
  vector<TopNKey> out;
  out.reserve(keys.size());
  for (const auto& k : keys) {
    out.push_back(TopNKey{.expression = k.expression,
                          .ascending = k.ascending,
                          .nulls_first = k.nulls_first,
                          .collation = k.collation});
  }
  return out;
}

POpts MakePipeOpts(size_t dop, bool capture_explain, SubqFn subq,
                   CustomPlanLowerer custom = {},
                   bool keep_explain_text = false) {
  POpts o;
  o.requested_dop = dop;
  o.keep_plan_explain_text = keep_explain_text;
  o.capture_explain = capture_explain;
  o.subquery_executor = std::move(subq);
  o.custom_plan_lowerer = std::move(custom);
  return o;
}

StatusOr<Executor> LowerExecutorWithSort(Executor exec, const Schema& schema,
                                         vector<KeySpec> sort_keys, TxnCtx& ctx,
                                         bool capture_explain, SubqFn subq,
                                         string label) {
  Plan root = make_shared<PreparedExecutorPlan>(std::move(exec), schema,
                                                std::move(label));
  auto opts = MakePipeOpts(1, capture_explain, std::move(subq),
                           MakePreparedExecutorLowerer());
  opts.post_sort_keys = std::move(sort_keys);
  return PipelineLowering::LowerToExecutor(root, ctx, opts);
}

KeySpec MakeSortKeySpec(Expr expr, bool ascending, optional<bool> nulls_first,
                        optional<size_t> slot = nullopt) {
  const Collation coll = CollationOfExpression(expr);
  return KeySpec{.expression = std::move(expr),
                 .ascending = ascending,
                 .nulls_first = nulls_first,
                 .collation = coll,
                 .column_slot = slot};
}

bool IsOuterJoinType(JoinType jt) noexcept {
  return jt == JT::kLeft || jt == JT::kRight || jt == JT::kFull;
}

uint8_t OuterJoinKindCode(JoinType jt) noexcept {
  return jt == JT::kLeft ? 0 : (jt == JT::kRight ? 1 : 2);
}

void AddJoinCondition(QueryData* q, const SelSrc& src, const Expr& cond,
                      Expr* where, bool followed_by_right_or_full = false) {
  if (!cond) {
    return;
  }
  if (IsOuterJoinType(src.join_type)) {
    QueryData::OuterJoinEdge edge;
    edge.right_index = q->from_.size() - 1;
    edge.join_kind = OuterJoinKindCode(src.join_type);
    edge.on_condition = cond;
    q->outer_joins_.push_back(std::move(edge));
  } else if (followed_by_right_or_full) {
    QueryData::OuterJoinEdge edge;
    edge.right_index = q->from_.size() - 1;
    edge.join_kind = 3;  // INNER join preceding a RIGHT/FULL outer join.
    edge.on_condition = cond;
    q->outer_joins_.push_back(std::move(edge));
  } else {
    *where = *where ? BinaryExpressionExp(*where, BO::kAnd, cond) : cond;
  }
}

vector<Column> MakeNullColumns(const vector<string>& names) {
  vector<Column> cols;
  cols.reserve(names.size());
  for (const string& name : names) {
    cols.emplace_back(name, VT::kNull);
  }
  return cols;
}

Schema MakeQualifiedNullSchema(const string& alias,
                               const vector<NamedExpr>& items,
                               const RecursiveDepthSpec* depth = nullptr) {
  vector<Column> cols;
  cols.reserve(items.size() + ((depth != nullptr) ? 1 : 0));
  for (const NamedExpr& item : items) {
    cols.emplace_back(CN(alias, item.name), VT::kNull);
  }
  if (depth != nullptr) {
    cols.emplace_back(CN(alias, depth->column), VT::kInt64);
  }
  return {alias, std::move(cols)};
}

optional<size_t> FiniteLimit(const SelStmt& s) {
  if (s.HasLimit() && !s.WithTies() && s.Offset() <= kNoLimit - s.Limit()) {
    return s.Offset() + s.Limit();
  }
  return nullopt;
}

Expr FindSelectAlias(const vector<NamedExpr>& items, string_view name) {
  for (const NamedExpr& item : items) {
    if (!item.name.empty() && EqCi(item.name, name) && item.expression) {
      return item.expression;
    }
  }
  return nullptr;
}

Status PopulateFromSources(
    QueryData* q, const SelStmt& s, Expr* where, string* last_error,
    const vector<Expr>* slotted_joins = nullptr,
    vector<optional<TableSampleSpec>>* slotted_samples = nullptr,
    bool* outer_first = nullptr) {
  unordered_set<string> seen;
  seen.reserve(s.Sources().size());
  for (size_t i = 0; i < s.Sources().size(); ++i) {
    const SelSrc& src = s.Sources()[i];
    const string rel = SourceEffectiveName(src);
    if (!seen.insert(AsciiToLower(rel)).second) {
      *last_error = "duplicate FROM relation; use distinct aliases";
      return Status::kInvalidArgument;
    }
    q->from_.push_back(rel);
    if (!src.alias.empty() && src.alias != src.table) {
      q->aliases_.emplace(src.alias, src.table);
    }
    if (auto* ss =
            slotted_samples != nullptr ? &(*slotted_samples)[i] : nullptr;
        ss != nullptr && ss->has_value()) {
      q->samples_.emplace(rel, std::move(ss->value()));
    } else if (src.sample.has_value()) {
      q->samples_.emplace(rel, src.sample.value());
    }
    const Expr jc =
        slotted_joins != nullptr ? (*slotted_joins)[i] : src.join_condition;
    if (outer_first != nullptr && jc && IsOuterJoinType(src.join_type) &&
        i == 0) {
      *outer_first = true;
      return Status::kSuccess;
    }
    bool followed_by_right_or_full = false;
    for (size_t j = i + 1; j < s.Sources().size(); ++j) {
      if (s.Sources()[j].join_type == JT::kRight ||
          s.Sources()[j].join_type == JT::kFull) {
        followed_by_right_or_full = true;
        break;
      }
    }
    AddJoinCondition(q, src, jc, where, followed_by_right_or_full);
  }
  return Status::kSuccess;
}

optional<string> LookupProtoTypeForTable(uint64_t db_id, const string& table,
                                         string* phys_out = nullptr) {
  string phys = ResolveSessionTempTable(db_id, table).value_or(table);
  auto res = LookupProtoValueTable(db_id, phys);
  if (phys_out != nullptr) {
    *phys_out = std::move(phys);
  }
  return res;
}

optional<slot_t> ResolveTableSlot(const SelSrc& src, const Schema& schema,
                                  const Expr& expr) {
  if (!expr || expr->Type() != TT::kColumnValue) {
    return nullopt;
  }
  const CN& col = AsCol(expr);
  if (!col.schema.empty() && !SourceMatchesQualifier(src, col.schema)) {
    return nullopt;
  }
  const int off = schema.Offset(CN("", col.name));
  if (off < 0 || std::cmp_greater_equal(off, schema.ColumnCount())) {
    return nullopt;
  }
  return static_cast<slot_t>(off);
}

bool IsSimpleGroupedMemoShape(const SelStmt& s, size_t from_size) {
  return from_size == 1 && !s.GroupBy().empty() && !s.Having() &&
         !s.Qualify() && s.OrderBy().empty() && !s.HasLimit() && !s.Distinct();
}

Status RewriteQueryData(QueryData* q, TxnCtx& ctx, string* last_error) {
  Status st = q->Rewrite(ctx);
  if (st == Status::kAmbiguousQuery) {
    *last_error = q->ambiguous_column_.empty()
                      ? "ambiguous column reference"
                      : "ambiguous column " + q->ambiguous_column_;
  } else if (st == Status::kNotExists && last_error->empty()) {
    for (const string& rel : q->from_) {
      if (q->derived_plans_.contains(rel) ||
          q->lifted_ctes_.cells.contains(rel) ||
          q->lifted_ctes_.recursive.contains(rel)) {
        continue;
      }
      const auto ait = q->aliases_.find(rel);
      const string& phys = ait == q->aliases_.end() ? rel : ait->second;
      if (!ctx.GetTable(phys).HasValue()) {
        *last_error = "table " + phys + " not found";
        break;
      }
    }
  }
  return st;
}

// Finds a projection matching `order_expr` by text or bare output alias, and
// gives duplicated output names a unique `$sort<idx>` internal binding.
NamedExpr* MatchProjectionForOrder(vector<NamedExpr>& items,
                                   const Expr& order_expr) {
  const string target = order_expr->ToString();
  const bool bare_col = IsBareCol(order_expr);
  const auto it = rg::find_if(items, [&](const NamedExpr& item) {
    if (item.expression && item.expression->ToString() == target) {
      return true;
    }
    return bare_col && !item.name.empty() &&
           EqCi(item.name, AsCol(order_expr).name);
  });
  if (it == items.end()) {
    return nullptr;
  }
  if (!it->name.empty() && rg::count_if(items, [&](const auto& item) {
                             return EqCi(item.name, it->name);
                           }) > 1) {
    it->name = "$sort" + to_string(std::distance(items.begin(), it));
  }
  return &*it;
}

const Schema* ResolveSourceSchema(
    const SelSrc& source, TxnCtx& ctx, const LiftedCtes* lifted,
    const unordered_map<string, Plan>* derived_plans,
    shared_ptr<Table>* table_holder) {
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

void EnrichColumnFromExpr(const Expr& expr, const Table* single_tbl,
                          Column* col, ValueType* type_out = nullptr) {
  if (col->IsVector()) {
    return;
  }
  if (auto dim = ExtractCastVectorDimension(expr)) {
    col->SetType(VT::kBytes);
    col->SetVectorDimension(*dim);
    if (type_out != nullptr) {
      *type_out = VT::kBytes;
    }
  } else if (expr && expr->Type() == TT::kCastExp) {
    const string target =
        AsciiToUpper(expr->AsCastExpression().TargetTypeName());
    if (target == "INT8" || target == "TINYINT") {
      col->SetType(VT::kInt64);
      col->SetIntegerBits(8);
    } else if (target == "INT16" || target == "SMALLINT") {
      col->SetType(VT::kInt64);
      col->SetIntegerBits(16);
    } else if (target == "INT32") {
      col->SetType(VT::kInt64);
      col->SetIntegerBits(32);
    } else if (target == "UINT8") {
      col->SetType(VT::kInt64);
      col->SetUnsigned(true);
      col->SetIntegerBits(8);
    } else if (target == "UINT16") {
      col->SetType(VT::kInt64);
      col->SetUnsigned(true);
      col->SetIntegerBits(16);
    } else if (target == "UINT32") {
      col->SetType(VT::kInt64);
      col->SetUnsigned(true);
      col->SetIntegerBits(32);
    } else if (target == "UINT64") {
      col->SetType(VT::kInt64);
      col->SetUnsigned(true);
    } else if (target == "BOOL" || target == "BOOLEAN") {
      col->SetType(VT::kInt64);
      col->SetBool(true);
    } else if (target == "INTERVAL") {
      col->SetType(VT::kVarChar);
      col->SetInterval(true);
    } else if (target == "BIGNUMERIC") {
      col->SetType(VT::kNumeric);
      col->SetDeclaredNumericKind(DeclaredNumericKind::kBigNumeric);
    } else if (target == "NUMERIC") {
      col->SetType(VT::kNumeric);
      col->SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
    }
    if (type_out != nullptr) {
      *type_out = col->Type();
    }
  } else if (expr && (expr->Type() == TT::kIntervalExp ||
                      (expr->Type() == TT::kConstantValue &&
                       AsConst(expr).IsInterval()))) {
    col->SetType(VT::kVarChar);
    col->SetInterval(true);
    if (type_out != nullptr) {
      *type_out = VT::kVarChar;
    }
  } else if ((single_tbl != nullptr) && expr &&
             expr->Type() == TT::kColumnValue) {
    if (const Column* found =
            FindColumnCi(single_tbl->GetSchema(), AsCol(expr).name)) {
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
  const size_t dop_tasks =
      work_rows == 0 ? kNoLimit : std::max<size_t>(1, work_rows / 4096);
  size_t requested = ParallelWorkerCount(dop_tasks);
  if (budget.OpMemoryOverrideBytes() > 0) {
    requested = QueryMemoryGrant::ComputeEffectiveDop(
        requested, budget.OpMemoryOverrideBytes(), size_t{64} << 10);
  }
  return std::max<size_t>(1, requested);
}

enum class GroupedRoute { kDefault, kCascades, kRelational };

GroupedRoute ReadGroupedRoute(bool force_cascades, bool warn_unknown = false) {
  if (force_cascades) {
    return GroupedRoute::kCascades;
  }
  const char* route = pl::GetEnv("TINYLAMB_GROUPED_ROUTE");
  if (route == nullptr || route[0] == '\0') {
    return GroupedRoute::kDefault;
  }
  const string_view sv(route);
  if (sv == "cascades") {
    return GroupedRoute::kCascades;
  }
  if (sv == "relational") {
    return GroupedRoute::kRelational;
  }
  if (warn_unknown) {
    LOG(LogLevel::kWarn) << "unknown TINYLAMB_GROUPED_ROUTE=" << route
                         << ", using cascades default";
  }
  return GroupedRoute::kDefault;
}

bool GroupedPipelineDisabled() noexcept {
  return pl::EnvTruthy("TINYLAMB_DISABLE_GROUPED_PIPELINE");
}

StatusOr<Executor> LowerOptimizedPlanToExecutor(
    const Plan& plan, TxnCtx& ctx, bool capture_explain, SubqFn subq,
    const string& fallback_reason = {}, CustomPlanLowerer custom_lowerer = {}) {
  if (!fallback_reason.empty() && plan != nullptr) {
    PlanExplainInfo info = plan->ExplainInfo();
    info.fallback_reason = fallback_reason;
    plan->SetExplainInfo(std::move(info));
  }
  return PipelineLowering::LowerToExecutor(
      plan, ctx,
      MakePipeOpts(PipelineRequestedDopForPlan(plan), capture_explain,
                   std::move(subq),
                   MakeGroupedPlanLowerer(std::move(custom_lowerer))));
}

StatusOr<Executor> LowerAndWrap(Plan plan, TxnCtx& ctx, bool capture_explain,
                                SubqFn subq, vector<VT>* out_types,
                                vector<Column>* out_cols,
                                const string& fallback_reason = {}) {
  ASSIGN_OR_RETURN(
      Executor, exec,
      LowerOptimizedPlanToExecutor(plan, ctx, capture_explain, std::move(subq),
                                   fallback_reason));
  return WithPlanExplain(std::move(exec), std::move(plan), out_types, out_cols);
}

vector<NamedExpr> BuildAsStructProjection(const Schema& schema,
                                          size_t visible_columns,
                                          const vector<string>& names) {
  const size_t n = std::min<size_t>(visible_columns, schema.ColumnCount());
  vector<Expr> args;
  args.reserve(n * 2);
  for (size_t i = 0; i < n; ++i) {
    const CN& col_name = schema.GetColumn(i).Name();
    string field =
        (i < names.size() && !names[i].empty()) ? names[i] : col_name.name;
    args.push_back(ConstantValueExp(Value(std::move(field))));
    args.push_back(ColumnValueExp(col_name));
  }
  return {NamedExpr("", FunctionCallExp("__struct_json__", std::move(args)))};
}

StatusOr<Executor> LowerSelectPlanExecutor(
    const Plan& plan, TxnCtx& ctx, bool distinct,
    const vector<Expr>& order_expressions, const vector<bool>& order_ascending,
    const vector<optional<bool>>& order_nulls_first,
    const vector<KeySpec>& sort_keys, bool has_limit, size_t limit,
    size_t offset, bool with_ties, size_t visible_columns,
    size_t final_select_size, bool keep_plan_explain_text = false,
    bool capture_explain = false, SubqFn subquery_executor = {},
    const vector<Expr>& distinct_on = {}, bool wrap_as_struct = false,
    const vector<string>& as_struct_names = {}) {
  if (rg::any_of(order_expressions, [](const Expr& expr) { return !expr; }) ||
      rg::any_of(sort_keys, [](const auto& key) { return !key.expression; })) {
    return StatusError(SC::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  const bool need_distinct = distinct && !plan->EnforcesDistinct();
  const bool need_sort =
      !order_expressions.empty() &&
      !plan->IsOrderedBy(order_expressions, order_ascending, order_nulls_first);
  const bool need_limit =
      (has_limit && limit == 0) ||
      ((has_limit || offset != 0) && !plan->EnforcesLimit(limit, offset));
  const bool need_proj = visible_columns != final_select_size;
  Plan effective = plan;
  auto opts = MakePipeOpts(PipelineRequestedDopForPlan(plan), capture_explain,
                           std::move(subquery_executor),
                           MakeGroupedPlanLowerer(), keep_plan_explain_text);
  if (!distinct_on.empty()) {
    if (need_sort && !sort_keys.empty()) {
      vector<SortKey> skeys;
      skeys.reserve(sort_keys.size());
      for (const KeySpec& ks : sort_keys) {
        skeys.push_back(SortKey{
            .expression = ks.expression,
            .ascending = ks.ascending,
            .nulls_first = ks.nulls_first,
            .collation = ks.collation,
        });
      }
      effective = make_shared<SortPlan>(std::move(effective), std::move(skeys));
    }
    effective = make_shared<DistinctPlan>(std::move(effective), distinct_on);
    if (need_limit) {
      if (has_limit) {
        opts.post_limit = limit;
      }
      opts.post_offset = offset;
    }
  } else if (with_ties && need_limit && !sort_keys.empty()) {
    if (need_distinct) {
      vector<Expr> vis_distinct_on;
      if (need_proj) {
        const Schema& schema = effective->GetSchema();
        for (size_t c = 0; c < visible_columns && c < schema.ColumnCount();
             ++c) {
          vis_distinct_on.push_back(ColumnValueExp(schema.GetColumn(c).Name()));
        }
      }
      effective = make_shared<DistinctPlan>(std::move(effective),
                                            std::move(vis_distinct_on));
    }
    effective = make_shared<TopNPlan>(std::move(effective),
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
  if (wrap_as_struct) {
    opts.post_projection = BuildAsStructProjection(
        plan->GetSchema(), visible_columns, as_struct_names);
    opts.post_projection_schema = Schema("", {Column("", VT::kStruct)});
  } else if (need_proj) {
    AppendVisiblePostProjection(&opts, plan->GetSchema(), visible_columns);
  }
  return PipelineLowering::LowerToExecutor(effective, ctx, opts);
}

optional<Executor> ServeCompiledSelect(TxnCtx& ctx,
                                       const CompiledPlan& compiled,
                                       bool capture_explain = false,
                                       SubqFn subquery_executor = {}) {
  const CompiledPlan::SelectShape& shape = *compiled.select_shape;
  vector<KeySpec> sort_keys;
  sort_keys.reserve(shape.sort_keys.size());
  for (size_t i = 0; i < shape.sort_keys.size(); ++i) {
    const auto nf = i < shape.order_nulls_first.size()
                        ? shape.order_nulls_first[i]
                        : nullopt;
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
    return nullopt;
  }
  return exec_or.MoveValue();
}

}  // namespace

Executor RetainCompiledPlan(Executor executor, const CompiledPlanPtr& plan) {
  return make_shared<RetainedExecutor>(std::move(executor), plan);
}

bool CanDecorrelateWhereClause(const Expr& where_clause,
                               const unordered_set<string>& outer_names,
                               TxnCtx* ctx) {
  bool found_correlated = false;
  vector<shared_ptr<Table>> outer_tables;
  bool outer_tables_loaded = false;
  const auto load_outer_tables = [&]() {
    if (outer_tables_loaded || ctx == nullptr) {
      return;
    }
    outer_tables_loaded = true;
    for (const string& name : outer_names) {
      if (auto tbl = ctx->GetTable(name); tbl.HasValue() && tbl.Value()) {
        outer_tables.push_back(tbl.MoveValue());
      }
    }
  };
  for (const Expr& raw_conjunct : SplitConjuncts(where_clause)) {
    Expr conjunct = raw_conjunct;
    bool outer_not = false;
    while (conjunct && conjunct->Type() == TT::kUnaryExp &&
           conjunct->AsUnaryExpression().Op() == UO::kNot) {
      outer_not = !outer_not;
      conjunct = conjunct->AsUnaryExpression().Child();
    }
    if (!conjunct || conjunct->Type() != TT::kQueryExp) {
      if (ContainsQueryExpression(raw_conjunct)) {
        return false;
      }
      continue;
    }
    const QueryExpression& query = conjunct->AsQueryExpression();
    const bool eff_negated = outer_not != query.Negated();
    if (query.Mode() != QuantifierMode::kIn &&
        (query.Mode() != QuantifierMode::kAny || query.Op() != BO::kEquals)) {
      return false;
    }
    const SelStmt* sub = query.Query().get();
    const bool limit_ok =
        sub != nullptr &&
        (!sub->HasLimit() ||
         (query.Exists() && sub->Offset() == 0 && sub->Limit() > 0));
    if ((sub == nullptr) || (!query.Exists() && !query.Test()) ||
        sub->Sources().empty() || sub->Having() || sub->Qualify() ||
        !limit_ok || sub->Offset() != 0 ||
        ContainsQueryExpression(sub->WhereClause())) {
      return false;
    }
    unordered_set<string> inner_names;
    vector<string> inner_table_names;
    vector<Expr> sub_conjs = SplitConjuncts(sub->WhereClause());
    for (const SelSrc& isrc : sub->Sources()) {
      if (isrc.table.empty() || isrc.query || isrc.unnest || isrc.sample ||
          (isrc.join_type != JT::kCross && isrc.join_type != JT::kInner) ||
          (isrc.join_condition &&
           ContainsQueryExpression(isrc.join_condition))) {
        return false;
      }
      inner_names.insert(isrc.table);
      inner_table_names.push_back(isrc.table);
      if (!isrc.alias.empty()) {
        inner_names.insert(isrc.alias);
      }
      if (isrc.join_condition) {
        for (Expr& jc : SplitConjuncts(isrc.join_condition)) {
          sub_conjs.push_back(std::move(jc));
        }
      }
    }
    vector<shared_ptr<Table>> inner_tables;
    bool inner_tables_loaded = false;
    const auto load_inner_tables = [&]() {
      if (inner_tables_loaded || ctx == nullptr) {
        return;
      }
      inner_tables_loaded = true;
      for (const string& tname : inner_table_names) {
        if (auto tbl = ctx->GetTable(tname); tbl.HasValue() && tbl.Value()) {
          inner_tables.push_back(tbl.MoveValue());
        }
      }
    };
    const auto is_outer_col = [&](const CN& c) {
      if (!c.schema.empty()) {
        return outer_names.contains(c.schema) &&
               !inner_names.contains(c.schema);
      }
      if (ctx == nullptr || c.name.empty() || c.name == "*") {
        return false;
      }
      load_inner_tables();
      if (rg::any_of(inner_tables, [&](const shared_ptr<Table>& t) {
            return t && t->GetSchema().Offset(CN("", c.name)) >= 0;
          })) {
        return false;
      }
      load_outer_tables();
      return rg::any_of(outer_tables, [&](const shared_ptr<Table>& t) {
        return t && t->GetSchema().Offset(CN("", c.name)) >= 0;
      });
    };
    const auto resolve_col_type = [&](const CN& c, bool is_outer) -> ValueType {
      if (ctx == nullptr || c.name.empty() || c.name == "*") {
        return VT::kNull;
      }
      if (!is_outer) {
        load_inner_tables();
        for (const shared_ptr<Table>& t : inner_tables) {
          if (!t) {
            continue;
          }
          const int off = t->GetSchema().Offset(CN("", c.name));
          if (off >= 0) {
            return t->GetSchema().GetColumn(static_cast<size_t>(off)).Type();
          }
        }
        return VT::kNull;
      }
      load_outer_tables();
      for (const shared_ptr<Table>& t : outer_tables) {
        if (!t) {
          continue;
        }
        const int off = t->GetSchema().Offset(CN("", c.name));
        if (off >= 0) {
          return t->GetSchema().GetColumn(static_cast<size_t>(off)).Type();
        }
      }
      return VT::kNull;
    };
    bool correlated = false;
    bool has_correlated_equi = false;
    for (const Expr& ic : sub_conjs) {
      if (!rg::any_of(ic->TouchedColumns(), is_outer_col)) {
        continue;
      }
      correlated = true;
      // Correlated NOT IN has tuple-valued UNKNOWN semantics; only single
      // cross-scope column = column equalities are supported by TryDecorrelate.
      if (!query.Exists() && eff_negated) {
        return false;
      }
      bool is_equi = false;
      if (ic->Type() == TT::kBinaryExp) {
        const auto& bin = ic->AsBinaryExpression();
        if (bin.Op() == BO::kEquals && bin.Left()->Type() == TT::kColumnValue &&
            bin.Right()->Type() == TT::kColumnValue &&
            is_outer_col(bin.Left()->AsColumnValue().GetColumnName()) !=
                is_outer_col(bin.Right()->AsColumnValue().GetColumnName())) {
          const CN& lc = bin.Left()->AsColumnValue().GetColumnName();
          const CN& rc = bin.Right()->AsColumnValue().GetColumnName();
          const VT lt = resolve_col_type(lc, is_outer_col(lc));
          const VT rt = resolve_col_type(rc, is_outer_col(rc));
          if (lt != VT::kNull && rt != VT::kNull && lt != rt) {
            return false;
          }
          is_equi = true;
          has_correlated_equi = true;
        }
      }
      if (!is_equi) {
        if (!(query.Exists() && !eff_negated) ||
            rg::all_of(ic->TouchedColumns(), is_outer_col)) {
          return false;
        }
      }
    }
    if (query.Exists() && !has_correlated_equi) {
      return false;
    }
    if (!query.Exists()) {
      if (query.Test()->Type() != TT::kColumnValue) {
        return false;
      }
      const CN& tc = query.Test()->AsColumnValue().GetColumnName();
      const bool test_in_outer =
          !tc.schema.empty()
              ? outer_names.contains(tc.schema)
              : (load_outer_tables(),
                 rg::any_of(outer_tables, [&](const shared_ptr<Table>& t) {
                   return t && t->GetSchema().Offset(CN("", tc.name)) >= 0;
                 }));
      correlated |= test_in_outer;
      if (sub->SelectList().size() != 1 || !sub->SelectList()[0].expression ||
          sub->SelectList()[0].expression->Type() != TT::kColumnValue) {
        return false;
      }
      const VT tt = resolve_col_type(tc, true);
      const VT it = resolve_col_type(
          sub->SelectList()[0].expression->AsColumnValue().GetColumnName(),
          false);
      if (tt != VT::kNull && it != VT::kNull && tt != it) {
        return false;
      }
    }
    if (!correlated) {
      return false;
    }
    found_correlated = true;
  }
  return found_correlated;
}

namespace {

void SkipSqlQuoted(string_view sql, size_t& i) {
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

size_t MatchKeyword(string_view sql, size_t pos, string_view word) {
  if (pos + word.size() > sql.size() || (pos > 0 && IsWordChar(sql[pos - 1])) ||
      (pos + word.size() < sql.size() && IsWordChar(sql[pos + word.size()])) ||
      !EqCi(sql.substr(pos, word.size()), word)) {
    return kNpos;
  }
  return pos + word.size();
}

size_t SkipBlanks(string_view sql, size_t pos) {
  while (pos < sql.size()) {
    if (std::isspace(static_cast<unsigned char>(sql[pos])) != 0) {
      ++pos;
    } else if (sql.substr(pos, 2) == "--") {
      pos = sql.find_first_of("\r\n", pos);
    } else if (sql.substr(pos, 2) == "/*") {
      pos = sql.find("*/", pos + 2);
      if (pos != kNpos) {
        pos += 2;
      }
    } else {
      break;
    }
    if (pos == kNpos) {
      return sql.size();
    }
  }
  return pos;
}

bool SkipQuoteOrComment(string_view sql, size_t& i, bool* was_quote = nullptr) {
  const char c = sql[i];
  if (c == '\'' || c == '"' || c == '`') {
    SkipSqlQuoted(sql, i);
    if (was_quote != nullptr) {
      *was_quote = true;
    }
    return true;
  }
  if (sql.substr(i, 2) == "--" || sql.substr(i, 2) == "/*") {
    i = SkipBlanks(sql, i);
    if (was_quote != nullptr) {
      *was_quote = false;
    }
    return true;
  }
  return false;
}

size_t MatchKeywordPair(string_view sql, size_t pos, string_view w1,
                        string_view w2) {
  const size_t a = MatchKeyword(sql, pos, w1);
  return a == kNpos ? a : MatchKeyword(sql, SkipBlanks(sql, a), w2);
}

string OrderByOrdinalFingerprintSuffix(string_view sql) {
  string suffix;
  for (size_t i = 0; i < sql.size();) {
    if (SkipQuoteOrComment(sql, i)) {
      continue;
    }
    const size_t after_by = MatchKeywordPair(sql, i, "ORDER", "BY");
    if (after_by == kNpos) {
      ++i;
      continue;
    }
    size_t depth = 0;
    bool key_start = true;
    string ordinals;
    for (size_t end = after_by; end < sql.size() && sql[end] != ';';) {
      bool was_quote = false;
      if (SkipQuoteOrComment(sql, end, &was_quote)) {
        key_start = key_start && !was_quote;
        continue;
      }
      const char e = sql[end];
      if (e == '(' || e == ')') {
        depth += (e == '(') ? 1 : (depth > 0 ? ~size_t{0} : 0);
        key_start = false;
        ++end;
      } else if (e == ',') {
        key_start = key_start || depth == 0;
        ++end;
      } else if (std::isdigit(static_cast<unsigned char>(e)) != 0 &&
                 !IsWordChar(sql[end - 1]) && sql[end - 1] != '.') {
        size_t de = end;
        while (de < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[de])) != 0) {
          ++de;
        }
        if (de == sql.size() || !IsWordChar(sql[de])) {
          if (depth == 0 && key_start) {
            if (!ordinals.empty()) {
              ordinals.push_back(',');
            }
            ordinals.append(sql.substr(end, de - end));
          }
          key_start = false;
        }
        end = de;
      } else {
        key_start =
            key_start && std::isspace(static_cast<unsigned char>(e)) != 0;
        ++end;
      }
    }
    if (!ordinals.empty()) {
      suffix += ordinals + '\n';
    }
    i = after_by;
  }
  return suffix;
}

template <typename Pred>
bool ScanUnquotedSql(string_view sql, Pred&& pred) {
  for (size_t i = 0; i < sql.size();) {
    if (SkipQuoteOrComment(sql, i)) {
      continue;
    }
    if (pred(i)) {
      return true;
    }
    ++i;
  }
  return false;
}

bool ContainsStructOrProtoKeyword(string_view sql) {
  return ScanUnquotedSql(sql, [&](size_t i) {
    return MatchKeyword(sql, i, "STRUCT") != kNpos ||
           MatchKeyword(sql, i, "PROTO") != kNpos;
  });
}

bool ContainsForUpdateClause(string_view sql) {
  return ScanUnquotedSql(sql, [&](size_t i) {
    return MatchKeywordPair(sql, i, "FOR", "UPDATE") != kNpos;
  });
}

void AppendTemplateFingerprintSuffixes(string_view sql, bool add_ordinals,
                                       SqlEngine::ForUpdateWaitMode wait_mode,
                                       string* fingerprint) {
  if (add_ordinals) {
    if (string s = OrderByOrdinalFingerprintSuffix(sql); !s.empty()) {
      *fingerprint += "\n--order-by-ordinal:" + s;
    }
  }
  if (wait_mode == SqlEngine::ForUpdateWaitMode::kNoWait &&
      ContainsForUpdateClause(sql)) {
    fingerprint->append("\n-- for-update-nowait");
  }
}

// Unwraps constant unary minus so `-1` hits the ordinal range check.
optional<int64_t> ConstantIntegerOrdinal(  // NOLINT(misc-no-recursion)
    const Expr& expr) {
  if (!expr) {
    return nullopt;
  }
  if (expr->Type() == TT::kConstantValue) {
    const Value& v = AsConst(expr);
    return (v.type == VT::kInt64 && !v.IsNull())
               ? optional<int64_t>(v.value.int_value)
               : nullopt;
  }
  if (expr->Type() == TT::kUnaryExp) {
    const auto& u = expr->AsUnaryExpression();
    if (u.Op() != UO::kMinus) {
      return nullopt;
    }
    const auto child = ConstantIntegerOrdinal(u.Child());
    if (!child || *child == std::numeric_limits<int64_t>::min()) {
      return nullopt;
    }
    return -*child;
  }
  return nullopt;
}

struct ParsedOrdinal {
  int64_t ordinal{0};
  optional<string> collation_spec;
  [[nodiscard]] bool InRange(size_t count) const noexcept {
    return ordinal >= 1 && std::cmp_less_equal(ordinal, count);
  }
  [[nodiscard]] size_t Index() const noexcept {
    return static_cast<size_t>(ordinal - 1);
  }
  [[nodiscard]] Expr Apply(Expr target, const Expr& orig = nullptr) const {
    if (collation_spec) {
      return ApplyCollationSpec(std::move(target), *collation_spec);
    }
    return orig ? ReapplyCollation(std::move(target), orig) : target;
  }
};

optional<ParsedOrdinal> ParseOrderByOrdinal(const Expr& expr) {
  if (auto ov = ConstantIntegerOrdinal(expr)) {
    return ParsedOrdinal{.ordinal = *ov, .collation_spec = {}};
  }
  if (auto col = AsCollatedOrdinal(expr)) {
    return ParsedOrdinal{.ordinal = col->ordinal,
                         .collation_spec = std::move(col->spec)};
  }
  return nullopt;
}

// Pins CURRENT_{TIMESTAMP,DATETIME,DATE,TIME} to one UTC instant per statement.
class StatementClockFolder {
 public:
  bool Fold(unique_ptr<Statement>& stmt) {
    if (!stmt) {
      return false;
    }
    switch (stmt->Type()) {
      case ST::kSelect:
        FoldSelect(dynamic_cast<SelStmt&>(*stmt));
        break;
      case ST::kInsert:
        FoldInsert(dynamic_cast<InsertStatement&>(*stmt));
        break;
      case ST::kUpdate:
        FoldUpdate(stmt);
        break;
      case ST::kDelete: {
        auto& d = dynamic_cast<DeleteStatement&>(*stmt);
        bool wc = false;
        if (Expr nw = RewriteExpr(d.WhereClause(), &wc); wc) {
          auto rb = make_unique<DeleteStatement>(d.TableName(), std::move(nw));
          rb->SetAlias(d.Alias());
          rb->SetAssertRowsModified(d.AssertRowsModified());
          stmt = std::move(rb);
        }
        break;
      }
      case ST::kMerge:
        FoldMerge(stmt);
        break;
      case ST::kCreateTable:
        FoldOpt(dynamic_cast<CreateTableStatement&>(*stmt).AsQuery().get());
        break;
      case ST::kCreateMaterializedView:
        FoldOpt(dynamic_cast<CreateMaterializedViewStatement&>(*stmt)
                    .Query()
                    .get());
        break;
      default:
        break;
    }
    return folded_any_;
  }

 private:
  void FoldOpt(SelStmt* s) {
    if (s != nullptr) {
      FoldSelect(*s);
    }
  }
  void Rw(Expr& e, bool* c) { e = RewriteExpr(e, c); }
  void RwVec(vector<Expr>& v, bool* c) {
    for (Expr& e : v) {
      Rw(e, c);
    }
  }
  template <typename Pairs>
  void RwPairs(Pairs& ps, bool* c) {
    for (auto& [_, e] : ps) {
      Rw(e, c);
    }
  }
  void RwRows(vector<vector<Expr>>& rows, bool* c) {
    for (auto& r : rows) {
      RwVec(r, c);
    }
  }
  void EnsurePinned() {
    if (!pinned_utc_ts_.empty()) {
      return;
    }
    const std::time_t now =
        std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::tm utc{};
    pl::GmTime(static_cast<int64_t>(now), &utc);
    std::array<char, 32> buf{};
    if (std::strftime(buf.data(), buf.size(), "%Y-%m-%d %H:%M:%S", &utc) > 0) {
      pinned_utc_ts_ = string(buf.data()) + "+00";
    }
  }
  Expr RewriteExpr(const Expr& expr, bool* changed) {
    if (!expr) {
      return expr;
    }
    if (expr->Type() == TT::kAggregateExp) {
      bool any = false;
      Expr rb = RebuildAggregateAttributes(
          expr, [&](const Expr& c) { return RewriteExpr(c, &any); }, nullptr);
      if (any) {
        *changed = true;
        return rb;
      }
      return expr;
    }
    if (expr->Type() == TT::kLambdaExp) {
      const auto& lam = expr->AsLambdaExpression();
      bool bc = false;
      Expr body = RewriteExpr(lam.Body(), &bc);
      if (!bc) {
        return expr;
      }
      *changed = true;
      return make_shared<LambdaExpression>(lam.Parameters(), std::move(body));
    }
    if (expr->Type() == TT::kQueryExp) {
      FoldOpt(expr->AsQueryExpression().Query().get());
    }
    auto children = ExpressionChildren(expr);
    bool any = false;
    RwVec(children, &any);
    if (expr->Type() == TT::kFunctionCallExp) {
      const string& fn = AsFn(expr).FuncName();
      const bool safe = fn.starts_with("safe.");
      const string_view base =
          safe ? string_view(fn).substr(5) : string_view(fn);
      auto mark = [&] {
        *changed = true;
        folded_any_ = true;
      };
      if (base == "current_timestamp" && children.empty()) {
        EnsurePinned();
        if (!pinned_utc_ts_.empty()) {
          mark();
          return ConstantValueExp(Value(string(pinned_utc_ts_)));
        }
      } else if ((base == "current_datetime" || base == "current_date" ||
                  base == "current_time") &&
                 children.size() <= 1) {
        EnsurePinned();
        if (!pinned_utc_ts_.empty()) {
          const string ef = "extract_" + string(base.substr(8));
          if (children.empty() || IsConst(children[0])) {
            Value tz = children.empty()
                           ? Value(GetDefaultTimeZone())
                           : children[0]->AsConstantValue().GetValue();
            if (auto val = ExecuteFunction(
                    ef, {Value(string(pinned_utc_ts_)), std::move(tz)});
                val.HasValue()) {
              mark();
              return ConstantValueExp(val.MoveValue());
            }
            if (!children.empty() && safe) {
              mark();
              return ConstantValueExp(Value());
            }
          } else if (children[0]) {
            mark();
            Expr ext = FunctionCallExp(
                ef, {ConstantValueExp(Value(string(pinned_utc_ts_))),
                     std::move(children[0])});
            return safe ? FunctionCallExp("nulliferror", {std::move(ext)})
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
  void FoldNamed(NamedExpr& item, bool* any) {
    bool c = false;
    Expr orig = item.expression;
    Expr next = RewriteExpr(item.expression, &c);
    if (c) {
      if (item.name.empty() && orig) {
        item.name = orig->ToString();
      }
      item.expression = std::move(next);
      *any = true;
    }
  }
  void FoldSelect(SelStmt& s) {
    if (!visited_.insert(&s).second) {
      return;
    }
    auto apply = [&](auto copy, auto setter, auto&& fn) {
      bool c = false;
      fn(copy, &c);
      if (c) {
        (s.*setter)(std::move(copy));
      }
    };
    apply(s.SelectList(), &SelStmt::SetSelectList, [&](auto& items, bool* any) {
      for (auto& item : items) {
        FoldNamed(item, any);
        if (item.star_modifiers &&
            !item.star_modifiers->replace_items.empty()) {
          bool sc = false;
          StarModifiers upd = *item.star_modifiers;
          for (auto& r : upd.replace_items) {
            Rw(r.expression, &sc);
          }
          if (sc) {
            item.star_modifiers =
                make_shared<const StarModifiers>(std::move(upd));
            *any = true;
          }
        }
      }
    });
    auto fold_one = [&](const Expr& cur, auto setter) {
      bool c = false;
      if (Expr n = RewriteExpr(cur, &c); c) {
        (s.*setter)(std::move(n));
      }
    };
    fold_one(s.WhereClause(), &SelStmt::SetWhereClause);
    fold_one(s.Having(), &SelStmt::SetHaving);
    fold_one(s.Qualify(), &SelStmt::SetQualify);
    auto rw_vec = [&](auto& v, bool* c) { RwVec(v, c); };
    apply(s.GroupBy(), &SelStmt::SetGroupBy, rw_vec);
    apply(s.DistinctOn(), &SelStmt::SetDistinctOn, rw_vec);
    apply(s.OrderBy(), &SelStmt::SetOrderBy, [&](auto& ob, bool* c) {
      for (auto& t : ob) {
        Rw(t.expression, c);
      }
    });
    apply(s.Sources(), &SelStmt::SetSources, [&](auto& srcs, bool* c) {
      for (auto& src : srcs) {
        Rw(src.join_condition, c);
        Rw(src.unnest, c);
        if (src.sample) {
          Rw(src.sample->size, c);
          if (src.sample->repeatable_seed) {
            Rw(*src.sample->repeatable_seed, c);
          }
          RwVec(src.sample->partition_by, c);
        }
      }
    });
    sr::ForEachDirectChildStatement(s, true, [&](const SelStmt& ch) {
      FoldSelect(const_cast<SelStmt&>(ch));
    });
  }
  void FoldInsert(InsertStatement& ins) {
    bool u = false;
    RwRows(ins.MutableValues(), &u);
    FoldOpt(ins.Query().get());
    auto& cf = ins.MutableOnConflict();
    RwPairs(cf.conflict_updates, &u);
    Rw(cf.conflict_where, &u);
    for (auto& ret : ins.MutableReturning()) {
      FoldNamed(ret, &u);
    }
  }
  void FoldUpdate(unique_ptr<Statement>& stmt) {
    auto& upd = dynamic_cast<UpdateStatement&>(*stmt);
    bool u = false;
    RwPairs(upd.MutableSetClause(), &u);
    if (upd.HasNestedDml()) {
      bool any = false;
      auto items = upd.NestedItems();
      for (auto& item : items) {
        Rw(item.predicate, &any);
        Rw(item.set_value, &any);
        RwRows(item.insert_values, &any);
        FoldOpt(item.insert_query.get());
      }
      if (any) {
        upd.SetNestedItems(std::move(items));
      }
    }
    bool wc = false;
    if (Expr nw = RewriteExpr(upd.WhereClause(), &wc); wc) {
      auto rb = make_unique<UpdateStatement>(upd.TableName(), upd.SetClause(),
                                             std::move(nw));
      rb->SetAlias(upd.Alias());
      rb->SetNestedItems(upd.NestedItems());
      rb->SetAssertRowsModified(upd.AssertRowsModified());
      stmt = std::move(rb);
    }
  }
  void FoldMerge(unique_ptr<Statement>& stmt) {
    auto& m = dynamic_cast<MergeStatement&>(*stmt);
    FoldOpt(m.Source().get());
    bool any = false;
    auto clauses = m.Clauses();
    for (auto& cl : clauses) {
      Rw(cl.condition, &any);
      RwPairs(cl.action.set_clause, &any);
      RwVec(cl.action.insert_values, &any);
    }
    if (any) {
      m.SetClauses(std::move(clauses));
    }
    bool oc = false;
    if (Expr no = RewriteExpr(m.OnCondition(), &oc); oc) {
      auto rb = make_unique<MergeStatement>(m.TargetTable(), m.Source(),
                                            m.SourceAlias(), std::move(no));
      rb->SetTargetAlias(m.TargetAlias());
      rb->SetDesugaredFromUpdate(m.DesugaredFromUpdate());
      rb->SetClauses(m.Clauses());
      stmt = std::move(rb);
    }
  }
  string pinned_utc_ts_;
  bool folded_any_{false};
  unordered_set<const SelStmt*> visited_;
};

Expr CloneColumnValuesForDisplay(const Expr& expr) {
  return sr::MapExpression(
      expr,
      [](const Expr& e) {
        const auto t = e->Type();
        return t == TT::kBinaryExp || t == TT::kUnaryExp ||
               t == TT::kFunctionCallExp || t == TT::kCaseExp ||
               t == TT::kInExp || t == TT::kArrayExp;
      },
      [](const Expr& e) -> Expr {
        return e->Type() == TT::kColumnValue ? ColumnValueExp(AsCol(e)) : e;
      });
}

}  // namespace

StatusOr<Executor> SqlEngine::Prepare(TxnCtx& ctx, string_view sql) {
  return PrepareImpl(ctx, sql, /*begin_timer=*/true);
}

StatusOr<Executor> SqlEngine::PrepareParameterized(
    TxnCtx& ctx, string_view sql_with_dollar_params,
    const vector<Value>& parameters) {
  ResetPrepareMeta(last_error_, last_dml_table_, last_parse_input_offset_,
                   last_parse_failure_retryable_, last_statement_type_,
                   last_query_is_literal_constant_, result_column_names_,
                   result_column_types_, result_columns_);

  const auto bind_and_prepare =
      [&](const ParameterizedTemplatePlan& spec, const string& parse_sql,
          bool rebind, const auto& on_ready) -> StatusOr<Executor> {
    auto slots = BindParameterizedSlots(spec, parameters);
    if (!slots.HasValue()) {
      return ErrOf(&last_error_, slots);
    }
    const PrecomputedTemplateArg arg{
        .templated = {.fingerprint = spec.fingerprint,
                      .parameters = slots.MoveValue(),
                      .templatable = true},
        .bind_parsed_literals = rebind};
    on_ready();
    return PrepareImpl(ctx, parse_sql, /*begin_timer=*/true, &arg);
  };
  const string types_sig = ParamTypesSignature(parameters);
  auto& spec_cache = ThreadParameterizedSpecCache();
  if (const auto* cached = spec_cache.FindAndTouch(
          sql_with_dollar_params, types_sig, for_update_wait_mode_)) {
    return bind_and_prepare(*cached, cached->parse_sql, true, [] {});
  }
  auto expanded_or = ExpandDollarParameters(sql_with_dollar_params, parameters);
  if (!expanded_or.HasValue()) {
    return ErrOf(&last_error_, expanded_or);
  }
  auto expanded = expanded_or.MoveValue();
  if (ParseExplain(sql_with_dollar_params).has_value() ||
      ContainsStructOrProtoKeyword(expanded.parse_sql)) {
    expanded.templatable = false;
  }
  if (!expanded.templatable) {
    return PrepareImpl(ctx, expanded.expanded_sql, /*begin_timer=*/true);
  }
  AppendTemplateFingerprintSuffixes(
      expanded.parse_sql, true, for_update_wait_mode_, &expanded.fingerprint);
  const bool need_rebind = expanded.parse_sql != expanded.expanded_sql;
  const string parse_sql = expanded.parse_sql;
  return bind_and_prepare(expanded, parse_sql, need_rebind, [&] {
    spec_cache.Put(sql_with_dollar_params, types_sig, for_update_wait_mode_,
                   std::move(expanded));
  });
}

StatusOr<Executor> SqlEngine::PrepareImpl(
    TxnCtx& ctx, string_view sql, bool begin_timer,
    const PrecomputedTemplateArg* precomputed_template) {
  ResetPrepareMeta(last_error_, last_dml_table_, last_parse_input_offset_,
                   last_parse_failure_retryable_, last_statement_type_,
                   last_query_is_literal_constant_, result_column_names_,
                   result_column_types_, result_columns_);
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
  const auto run_guarded = [&](auto&& fn) -> StatusOr<Executor> {
    try {
      return fn();
    } catch (const std::exception& e) {
      last_error_ = e.what();
      return finish(Status::kUnknown);
    }
  };
  if (const Status vs = EnsureViewsRegistered(ctx); vs != Status::kSuccess) {
    return finish(Fail(&last_error_, vs.GetCode(),
                       "failed to read the view catalog: " + vs.GetMessage()));
  }
  const auto explain = ParseExplain(sql);
  if (explain && !explain->error.empty()) {
    return finish(Fail(&last_error_, SC::kInvalidArgument, explain->error));
  }
  const string_view query_sql = explain ? explain->query : sql;
  if (explain && query_sql.empty()) {
    return finish(
        Fail(&last_error_, SC::kInvalidArgument, "EXPLAIN requires a query"));
  }
  const auto explain_planning_start = SteadyClock::now();
  if (!explain) {
    if (const auto analyze = ParseAnalyze(sql)) {
      last_statement_type_ = ST::kAnalyze;
      result_column_names_ = {"command", "table", "rows"};
      result_column_types_ = {VT::kVarChar, VT::kVarChar, VT::kInt64};
      result_columns_.clear();
      return run_guarded([&] {
        auto executed = ExecuteAnalyze(*database_, ctx, *analyze);
        if (!executed.HasValue()) {
          const Status& f = executed.GetStatus();
          last_error_ = "ANALYZE failed: " +
                        (f.GetMessage().empty() ? StrOf(f) : f.GetMessage());
        }
        return finish(std::move(executed));
      });
    }
  }

  unique_ptr<Statement> statement;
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
  const bool use_compiled_cache = !force_cascades_grouped_route_ &&
                                  catalog_clean && !has_session_local_defs;
  if (!explain && use_compiled_cache &&
      (templated.templatable || templated.parameters.empty())) {
    if (optional<Executor> served =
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
        Bump(PlanCacheStats().template_hits);
      }
    }
  }
  static const bool plan_profile =
      pl::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  auto log_profile = [](string_view label, auto begin) {
    if (plan_profile) {
      LOG(INFO) << "plan-profile: " << label << "="
                << std::chrono::duration<double, std::milli>(
                       SteadyClock::now() - begin)
                       .count()
                << "ms";
    }
  };
  if (!statement) {
    const auto parse_begin = SteadyClock::now();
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
      const string_view visit_sql = parsed.source_sql.empty()
                                        ? query_sql
                                        : string_view(parsed.source_sql);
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
  if (!explain && statement->Type() == ST::kSelect) {
    if (const auto* sp = dynamic_cast<const SelStmt*>(statement.get())) {
      const auto literal = [](const auto& self, const Expr& e) -> bool {
        if (!e) {
          return false;
        }
        if (e->Type() == TT::kConstantValue) {
          return true;
        }
        if (e->Type() != TT::kBinaryExp && e->Type() != TT::kUnaryExp) {
          return false;
        }
        return rg::all_of(ExpressionChildren(e),
                          [&](const auto& c) { return self(self, c); });
      };
      last_query_is_literal_constant_ =
          sp->Sources().empty() && sp->WithQueries().empty() &&
          sp->UnionAll().empty() && !sp->GetSetOperationTree() &&
          !sp->WhereClause() && sp->GroupBy().empty() && !sp->Having() &&
          !sp->Qualify() && sp->OrderBy().empty() && !sp->Distinct() &&
          !sp->HasDistinctOn() && !sp->HasLimit() && sp->Offset() == 0 &&
          !sp->WithTies() && !sp->ForUpdate() && !sp->AsStruct() &&
          !sp->SelectList().empty() &&
          rg::all_of(sp->SelectList(), [&](const auto& item) {
            return literal(literal, item.expression);
          });
    }
  }
  if (explain) {
    return run_guarded([&] {
      return ExecuteExplain(ctx, query_sql, *explain, std::move(statement),
                            explain_planning_start);
    });
  }

  if ((statement->Type() == ST::kUpdate &&
       dynamic_cast<const UpdateStatement&>(*statement).HasNestedDml()) ||
      (statement->Type() == ST::kSelect &&
       rg::any_of(
           dynamic_cast<const SelStmt&>(*statement).Sources(),
           [](const SelSrc& s) { return s.vector_search.has_value(); }))) {
    templated.templatable = false;
  }
  if (templated.templatable && !cache_hit && catalog_clean &&
      !has_session_local_defs &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp() &&
      database_->SchemaEpoch() == template_epoch && !bypass_template_cache_ &&
      !IsExplicitZeroLimit(*statement)) {
    if (auto rebound = BindStatementLiterals(*statement, templated.parameters);
        rebound.HasValue()) {
      RememberTemplate(templated.fingerprint, rebound.MoveValue(),
                       template_epoch);
      Bump(PlanCacheStats().template_fills);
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
  const auto prepare_stmt_begin = SteadyClock::now();
  return run_guarded([&] {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        ctx.txn_.StatementDeadlineNs());
    auto result = PrepareStatement(ctx, std::move(statement));
    log_profile("prepare-statement", prepare_stmt_begin);
    return finish(std::move(result));
  });
}

StatusOr<Executor> SqlEngine::ExecuteSetOperation(const SelStmt& select,
                                                  TxnCtx& ctx) {
  vector<shared_ptr<SelStmt>> terms;
  vector<SetOperationKind> pair_kinds;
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
    auto head = make_shared<SelStmt>(select);
    head->ClearUnionAll();
    head->SetOrderBy({});
    head->SetLimit(nullopt);
    head->SetOffset(0);
    head->SetWithTies(false);
    terms.push_back(std::move(head));
    append_branches(select.UnionAll(), select.SetOperationKinds());
  }

  // Capture outer output names and disarm plan-cache fill before recursing.
  const vector<string> output_names = result_column_names_;
  clear_plan_cache_candidate();

  const bool can_short_circuit_disjoint_limit =
      tree != nullptr && tree->grouped && tree->disjoint_ordered_by_head &&
      !select.UnionDistinct() && FiniteLimit(select).has_value() &&
      rg::all_of(pair_kinds, [](SetOperationKind k) {
        return k == SetOperationKind::kUnionAll;
      });
  const auto unify_setop_type = [](ValueType l,
                                   ValueType r) -> StatusOr<ValueType> {
    if (l == VT::kNull) {
      return r;
    }
    if (r == VT::kNull || l == r) {
      return l;
    }
    if ((l == VT::kInt64 && r == VT::kDouble) ||
        (l == VT::kDouble && r == VT::kInt64)) {
      return VT::kDouble;
    }
    if ((l == VT::kInt64 && r == VT::kNumeric) ||
        (l == VT::kNumeric && r == VT::kInt64)) {
      return VT::kNumeric;
    }
    if ((l == VT::kNumeric && r == VT::kDouble) ||
        (l == VT::kDouble && r == VT::kNumeric)) {
      return VT::kDouble;
    }
    if ((l == VT::kDate && r == VT::kVarChar) ||
        (r == VT::kDate && l == VT::kVarChar)) {
      return VT::kDate;
    }
    if ((l == VT::kStruct && r == VT::kVarChar) ||
        (r == VT::kStruct && l == VT::kVarChar)) {
      return VT::kStruct;
    }
    return StatusError(SC::kInvalidArgument,
                       "set operation inputs have incompatible types");
  };
  const auto infer_expr_type = [](const auto& self,
                                  const Expr& expr) -> ValueType {
    if (!expr) {
      return VT::kNull;
    }
    if (expr->Type() == TT::kAggregateExp) {
      if (const auto kind = CanonicalAggregateResultKind(AsAgg(expr).GetType());
          kind.has_value()) {
        return *kind;
      }
    }
    if (expr->Type() == TT::kConstantValue) {
      return AsConst(expr).type;
    }
    if (expr->Type() == TT::kCastExp) {
      return expr->AsCastExpression().TargetValueType();
    }
    if (expr->Type() == TT::kUnaryExp &&
        expr->AsUnaryExpression().Op() == UO::kMinus) {
      return self(self, expr->AsUnaryExpression().Child());
    }
    if (expr->Type() == TT::kBinaryExp) {
      const auto& b = expr->AsBinaryExpression();
      const ValueType lt = self(self, b.Left());
      const ValueType rt = self(self, b.Right());
      if (lt == VT::kDouble || rt == VT::kDouble) {
        return VT::kDouble;
      }
      if (lt == VT::kInt64 && rt == VT::kInt64) {
        return VT::kInt64;
      }
    }
    return VT::kNull;
  };

  unordered_map<string, Plan> preplanned_ctes = inherited_shared_ctes_;
  shared_ptr<unordered_map<string, optional<Value>>> shared_cte_scalars =
      inherited_cte_scalars_;
  if (!select.WithQueries().empty() && database_ != nullptr) {
    if (!shared_cte_scalars) {
      shared_cte_scalars =
          make_shared<unordered_map<string, optional<Value>>>();
    }
    vector<string> ordered_names;
    for (const string& wn : select.WithQueryOrder()) {
      if (select.WithQueries().contains(wn)) {
        ordered_names.push_back(wn);
      }
    }
    for (const auto& [wn, body] : select.WithQueries()) {
      if (body && !select.IsRecursiveWith(wn) &&
          rg::find(ordered_names, wn) == ordered_names.end()) {
        ordered_names.push_back(wn);
      }
    }
    for (size_t wi = 0; wi < ordered_names.size(); ++wi) {
      const string& wn = ordered_names[wi];
      if (preplanned_ctes.contains(wn)) {
        continue;
      }
      const auto& body = select.WithQueries().at(wn);
      if (!body || select.IsRecursiveWith(wn)) {
        continue;
      }
      auto body_copy = make_unique<SelStmt>(*body);
      if (!body_copy->UnionAll().empty() && body_copy->WithQueries().empty()) {
        for (size_t pi = 0; pi < wi; ++pi) {
          const string& prev = ordered_names[pi];
          if (auto pit = select.WithQueries().find(prev);
              pit != select.WithQueries().end() && pit->second) {
            body_copy->AddWithQuery(prev, pit->second);
          }
        }
      }
      SqlEngine cte_engine(*database_);
      cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      cte_engine.inherited_shared_ctes_ = preplanned_ctes;
      cte_engine.inherited_cte_scalars_ = shared_cte_scalars;
      Plan cte_plan;
      if (cte_engine.BuildSelectPlan(ctx, std::move(body_copy), &cte_plan)
              .ok() &&
          cte_plan && cte_plan->GetSchema().ColumnCount() > 0) {
        preplanned_ctes[wn] = std::move(cte_plan);
      }
    }
  }

  const auto branch_match_at = [&](size_t idx) -> SetOperationMatch {
    if (const SetOperationTree* tree = select.GetSetOperationTree().get();
        tree != nullptr && tree->grouped && idx < tree->matches.size()) {
      return tree->matches[idx];
    }
    return select.MatchFor(idx);
  };
  bool any_by_name = select.UnionByName();
  for (size_t i = 0; i + 1 < terms.size(); ++i) {
    const SetOperationMatch m = branch_match_at(i);
    if (m.corresponding || !m.columns.empty()) {
      return StatusError(
          SC::kInvalidArgument,
          "CORRESPONDING/ON set operation match is not supported");
    }
    any_by_name = any_by_name || m.by_name;
  }

  vector<Executor> branch_executors;
  vector<Plan> direct_branch_plans;
  vector<vector<ValueType>> branch_types;
  vector<vector<ValueType>> branch_declared_types;
  vector<vector<Column>> branch_columns;
  vector<vector<string>> branch_names;
  vector<vector<size_t>> branch_alignments;
  branch_executors.reserve(terms.size());
  direct_branch_plans.reserve(terms.size());
  branch_types.reserve(terms.size());
  branch_declared_types.reserve(terms.size());
  branch_columns.reserve(terms.size());
  branch_names.reserve(terms.size());
  branch_alignments.reserve(terms.size());
  vector<string> resolved_names = output_names;
  size_t expected_width = 0;

  for (size_t i = 0; i < terms.size(); ++i) {
    ClearResultMeta(result_column_names_, result_column_types_,
                    result_columns_);
    auto term_copy = make_unique<SelStmt>(*terms[i]);
    if (!select.WithQueries().empty() && term_copy->WithQueries().empty()) {
      for (const string& wn : select.WithQueryOrder()) {
        if (auto it = select.WithQueries().find(wn);
            it != select.WithQueries().end() && it->second) {
          if (select.IsRecursiveWith(wn)) {
            term_copy->AddRecursiveWithQuery(wn, it->second);
            if (const auto* ds = select.RecursiveDepthOf(wn)) {
              term_copy->SetRecursiveDepth(wn, *ds);
            }
          } else {
            term_copy->AddWithQuery(wn, it->second);
          }
        }
      }
      for (const auto& [wn, body] : select.WithQueries()) {
        if (body && !term_copy->WithQueries().contains(wn)) {
          if (select.IsRecursiveWith(wn)) {
            term_copy->AddRecursiveWithQuery(wn, body);
            if (const auto* ds = select.RecursiveDepthOf(wn)) {
              term_copy->SetRecursiveDepth(wn, *ds);
            }
          } else {
            term_copy->AddWithQuery(wn, body);
          }
        }
      }
    }
    Plan direct_plan;
    Executor prepared;
    if (!can_short_circuit_disjoint_limit && database_ != nullptr &&
        !select.WithQueries().empty()) {
      SqlEngine branch_engine(*database_);
      branch_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      branch_engine.inherited_shared_ctes_ = preplanned_ctes;
      for (const auto& [wn, unused_body] : select.WithQueries()) {
        (void)unused_body;
        if (preplanned_ctes.contains(wn)) {
          branch_engine.preplanned_from_setop_.insert(wn);
        }
      }
      branch_engine.inherited_cte_scalars_ = shared_cte_scalars;
      Plan cand_plan;
      if (branch_engine
              .BuildSelectPlan(ctx, make_unique<SelStmt>(*term_copy),
                               &cand_plan)
              .ok() &&
          cand_plan) {
        direct_plan = std::move(cand_plan);
        result_column_names_ = std::move(branch_engine.result_column_names_);
        result_column_types_ = std::move(branch_engine.result_column_types_);
        result_columns_ = std::move(branch_engine.result_columns_);
        if (result_column_names_.empty() && result_column_types_.empty()) {
          const Schema& sc = direct_plan->GetSchema();
          for (size_t c = 0; c < sc.ColumnCount(); ++c) {
            result_column_names_.push_back(sc.GetColumn(c).Name().name);
            result_column_types_.push_back(sc.GetColumn(c).Type());
          }
        }
      }
    }
    if (!direct_plan) {
      ASSIGN_OR_RETURN(Executor, exec,
                       PrepareStatement(ctx, std::move(term_copy)));
      prepared = std::move(exec);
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
        if (i > 0 && branch_match_at(i - 1).by_name &&
            !resolved_names.empty() && !result_column_names_.empty()) {
          for (const string& bn : result_column_names_) {
            if (rg::none_of(resolved_names,
                            [&](const string& rn) { return EqCi(rn, bn); })) {
              return StatusError(SC::kInvalidArgument,
                                 "BY NAME branch produces column " + bn +
                                     " that the working table does not name");
            }
          }
        }
        return StatusError(
            SC::kInvalidArgument,
            "set operation inputs must have the same column count");
      }
    }
    vector<ValueType> btypes = result_column_types_;
    if (btypes.size() < width) {
      btypes.resize(width, VT::kNull);
    }
    vector<ValueType> bdeclared = btypes;
    if (terms[i] && terms[i]->SelectList().size() == btypes.size()) {
      for (size_t c = 0; c < btypes.size(); ++c) {
        const Expr& item_expr = terms[i]->SelectList()[c].expression;
        if ((item_expr && item_expr->Type() == TT::kCastExp &&
             item_expr->AsCastExpression().Child() &&
             item_expr->AsCastExpression().Child()->Type() ==
                 TT::kConstantValue &&
             AsConst(item_expr->AsCastExpression().Child()).IsNull()) ||
            (item_expr && item_expr->Type() == TT::kFunctionCallExp &&
             (AsFn(item_expr).FuncName() == "__get_field_safe" ||
              AsFn(item_expr).FuncName() == "get_field"))) {
          // Typed NULL literal or dynamically-typed struct/proto field read:
          // defer type unification to runtime values / other branches.
          if (item_expr->Type() == TT::kCastExp) {
            bdeclared[c] = item_expr->AsCastExpression().TargetValueType();
          }
          btypes[c] = VT::kNull;
        } else if (btypes[c] == VT::kNull) {
          btypes[c] = infer_expr_type(infer_expr_type, item_expr);
          bdeclared[c] = btypes[c];
        }
      }
    }
    vector<string> bnames = result_column_names_;
    if (bnames.size() < width && terms[i]) {
      bnames.resize(width);
      for (size_t c = 0; c < width && c < terms[i]->SelectList().size(); ++c) {
        if (bnames[c].empty()) {
          bnames[c] = terms[i]->SelectList()[c].name;
        }
      }
    }
    vector<size_t> alignment;
    if (i > 0 && branch_match_at(i - 1).by_name) {
      size_t seg_head = 0;
      if (pair_kinds[i - 1] == SetOperationKind::kIntersect ||
          pair_kinds[i - 1] == SetOperationKind::kIntersectAll) {
        seg_head = i - 1;
        while (seg_head > 0 &&
               (pair_kinds[seg_head - 1] == SetOperationKind::kIntersect ||
                pair_kinds[seg_head - 1] == SetOperationKind::kIntersectAll)) {
          --seg_head;
        }
      }
      const vector<string>& target_names =
          seg_head > 0 ? branch_names[seg_head] : resolved_names;
      if (result_column_names_.empty() || target_names.empty() ||
          rg::any_of(bnames,
                     [](const string& n) { return n.empty() || n == "*"; }) ||
          rg::any_of(target_names,
                     [](const string& n) { return n.empty() || n == "*"; })) {
        return Status::kNotImplemented;
      }
      alignment.reserve(target_names.size());
      for (const string& wanted : target_names) {
        size_t found = bnames.size();
        for (size_t c = 0; c < bnames.size(); ++c) {
          if (!EqCi(bnames[c], wanted)) {
            continue;
          }
          if (found != bnames.size()) {
            return StatusError(SC::kInvalidArgument,
                               "BY NAME set operation produces duplicate "
                               "column " +
                                   wanted);
          }
          found = c;
        }
        if (found == bnames.size()) {
          return StatusError(
              SC::kInvalidArgument,
              "BY NAME set operation has no column named " + wanted);
        }
        alignment.push_back(found);
      }
    }
    branch_executors.push_back(std::move(prepared));
    direct_branch_plans.push_back(std::move(direct_plan));
    branch_types.push_back(std::move(btypes));
    branch_declared_types.push_back(std::move(bdeclared));
    branch_columns.push_back(result_columns_);
    branch_names.push_back(std::move(bnames));
    branch_alignments.push_back(std::move(alignment));
  }

  if (expected_width > 0 && !terms.empty() && terms[0] &&
      terms[0]->AsStruct() && resolved_names.size() > expected_width &&
      !branch_names.empty()) {
    resolved_names = branch_names[0];
  }
  const size_t schema_width = std::max(expected_width, resolved_names.size());
  if (resolved_names.size() < schema_width) {
    resolved_names.resize(schema_width);
  }
  vector<ValueType> unified_types(schema_width, VT::kNull);
  for (size_t i = 0; i < branch_types.size(); ++i) {
    const auto& btypes = branch_types[i];
    const bool has_align =
        i < branch_alignments.size() && !branch_alignments[i].empty();
    for (size_t c = 0; c < schema_width; ++c) {
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src >= btypes.size()) {
        continue;
      }
      ASSIGN_OR_RETURN(ValueType, common,
                       unify_setop_type(unified_types[c], btypes[src]));
      unified_types[c] = common;
    }
  }
  for (size_t c = 0; c < schema_width; ++c) {
    if (unified_types[c] != VT::kNull) {
      continue;
    }
    for (size_t i = 0; i < branch_declared_types.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src < branch_declared_types[i].size() &&
          branch_declared_types[i][src] != VT::kNull) {
        unified_types[c] = branch_declared_types[i][src];
        break;
      }
    }
  }

  if (can_short_circuit_disjoint_limit && !any_by_name) {
    const size_t target = select.Limit() + select.Offset();
    size_t accumulated = 0;
    vector<Executor> kept_execs;
    vector<vector<ValueType>> kept_types;
    ScopedEagerExecutionTimer eager_timer(*this);
    for (size_t i = 0; i < branch_executors.size(); ++i) {
      vector<Row> rows;
      RETURN_IF_FAIL(
          DrainBatches(*branch_executors[i], &ctx.txn_, rows, &unified_types));
      accumulated += rows.size();
      kept_execs.push_back(make_shared<ConstantExecutor>(std::move(rows)));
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

  vector<Plan> branch_plans;
  branch_plans.reserve(branch_executors.size());
  for (size_t i = 0; i < branch_executors.size(); ++i) {
    Plan bp;
    if (i < direct_branch_plans.size() && direct_branch_plans[i]) {
      bp = std::move(direct_branch_plans[i]);
    } else {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      vector<Column> cols;
      cols.reserve(schema_width);
      for (size_t c = 0; c < schema_width; ++c) {
        const string cname = (has_align && c < branch_names[i].size())
                                 ? branch_names[i][c]
                                 : resolved_names[c];
        cols.emplace_back(CN("", cname), c < branch_types[i].size()
                                             ? branch_types[i][c]
                                             : VT::kNull);
      }
      bp = make_shared<PreparedExecutorPlan>(std::move(branch_executors[i]),
                                             Schema("", std::move(cols)));
    }
    if (i < branch_alignments.size() && !branch_alignments[i].empty()) {
      const auto& align = branch_alignments[i];
      bool identity = align.size() == bp->GetSchema().ColumnCount();
      for (size_t c = 0; c < align.size() && identity; ++c) {
        identity = align[c] == c;
      }
      if (!identity) {
        const Schema& in_sc = bp->GetSchema();
        vector<NamedExpr> proj_items;
        proj_items.reserve(align.size());
        for (size_t c = 0; c < align.size(); ++c) {
          const size_t src_idx = align[c];
          const CN col_name =
              src_idx < in_sc.ColumnCount()
                  ? in_sc.GetColumn(static_cast<slot_t>(src_idx)).Name()
                  : CN("", resolved_names[c]);
          proj_items.emplace_back(resolved_names[c], ColumnValueExp(col_name));
        }
        bp = make_shared<ProjectionPlan>(std::move(bp), std::move(proj_items));
      }
    }
    branch_plans.push_back(std::move(bp));
  }

  // INTERSECT binds tighter than UNION / EXCEPT.
  vector<Plan> folded_plans;
  vector<SetOperationKind> low_ops;
  folded_plans.reserve(branch_plans.size());
  low_ops.reserve(pair_kinds.size());
  folded_plans.push_back(std::move(branch_plans.front()));
  for (size_t i = 0; i + 1 < branch_plans.size(); ++i) {
    const SetOperationKind op = pair_kinds[i];
    if (op == SetOperationKind::kIntersect ||
        op == SetOperationKind::kIntersectAll) {
      folded_plans.back() = make_shared<SetOperationPlan>(
          vector<Plan>{std::move(folded_plans.back()),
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
    vector<Plan> children{std::move(root_plan), std::move(folded_plans[j++])};
    while (op == SetOperationKind::kUnionAll && j < folded_plans.size() &&
           low_ops[j - 1] == SetOperationKind::kUnionAll) {
      children.push_back(std::move(folded_plans[j++]));
    }
    root_plan = make_shared<SetOperationPlan>(std::move(children), op);
  }

  auto opts = MakePipeOpts(0, capture_pipeline_explain_, MakeSubqueryExecutor(),
                           MakePreparedExecutorLowerer());
  auto apply_limit = [&] {
    if (select.HasLimit()) {
      opts.post_limit = select.Limit();
    }
    opts.post_offset = select.Offset();
  };
  if (!select.OrderBy().empty()) {
    const string setop_proto_type =
        resolved_names.size() == 1
            ? ExtractProtoValueTableTypeFromSelect(
                  select,
                  database_ != nullptr ? database_->CatalogInstanceId() : 0)
            : string();
    const auto bind_proto_order_fields = [&](auto& self,
                                             const Expr& e) -> Expr {
      if (!e || setop_proto_type.empty()) {
        return e;
      }
      if (e->Type() == TT::kColumnValue) {
        const CN& col = e->AsColumnValue().GetColumnName();
        if (col.schema.empty() && col.name != "*" &&
            !EqCi(col.name, resolved_names[0])) {
          return FunctionCallExp("__get_field_safe",
                                 {ColumnValueExp(CN("", resolved_names[0])),
                                  ConstantValueExp(Value(string(col.name)))});
        }
        return e;
      }
      auto children = ExpressionChildren(e);
      bool changed = false;
      for (Expr& ch : children) {
        Expr next = self(self, ch);
        if (next.get() != ch.get()) {
          ch = std::move(next);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(e, std::move(children)) : e;
    };
    vector<KeySpec> sort_keys;
    sort_keys.reserve(select.OrderBy().size());
    for (const auto& term : select.OrderBy()) {
      Expr key = term.expression;
      optional<size_t> key_slot;
      if (auto ord = ParseOrderByOrdinal(key)) {
        if (!ord->InRange(resolved_names.size())) {
          return StatusError(SC::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        const size_t idx = ord->Index();
        key = ord->Apply(ColumnValueExp(CN("", resolved_names[idx])), key);
        if (!ord->collation_spec &&
            CollationOfExpression(key) == Collation::kNone) {
          key_slot = idx;
        }
      } else if (!setop_proto_type.empty()) {
        key = bind_proto_order_fields(bind_proto_order_fields, key);
      }
      sort_keys.push_back(MakeSortKeySpec(std::move(key), term.ascending,
                                          term.nulls_first, key_slot));
    }
    if (select.WithTies()) {
      const size_t ties_limit = select.HasLimit() ? select.Limit() : kNoLimit;
      root_plan = make_shared<TopNPlan>(std::move(root_plan),
                                        ToTopNKeys(sort_keys), ties_limit,
                                        select.Offset(), /*with_ties=*/true);
    } else {
      opts.post_sort_keys = std::move(sort_keys);
      apply_limit();
    }
  } else if (select.WithTies()) {
    return StatusError(SC::kInvalidArgument,
                       "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  } else if (select.HasLimit() || select.Offset() > 0) {
    apply_limit();
  }

  result_column_names_ = resolved_names;
  result_column_types_ = unified_types;
  result_columns_.clear();
  result_columns_.reserve(schema_width);
  for (size_t c = 0; c < schema_width; ++c) {
    Column col(CN("", resolved_names[c]), unified_types[c]);
    for (size_t i = 0; i < branch_columns.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src >= branch_columns[i].size()) {
        continue;
      }
      const Column& bc = branch_columns[i][src];
      if (bc.Type() == unified_types[c]) {
        if (bc.IntegerBits() != 64 && col.IntegerBits() == 64) {
          col.SetIntegerBits(bc.IntegerBits());
        }
        if (bc.IsUnsigned()) {
          col.SetUnsigned(true);
        }
        if (bc.IsBool() && col.IntegerBits() == 64 && !col.IsUnsigned()) {
          col.SetBool(true);
        }
        if (bc.IsInterval()) {
          col.SetInterval(true);
        }
        if (bc.GetCollation() != 0 && col.GetCollation() == 0) {
          col.SetCollation(bc.GetCollation());
        }
        if (bc.GetDeclaredNumericKind() != DeclaredNumericKind::kNone &&
            col.GetDeclaredNumericKind() == DeclaredNumericKind::kNone) {
          col.SetDeclaredNumericKind(bc.GetDeclaredNumericKind());
        }
      }
    }
    result_columns_.push_back(std::move(col));
  }
  opts.requested_dop = PipelineRequestedDopForPlan(root_plan);
  return PipelineLowering::LowerToExecutor(root_plan, ctx, opts);
}

namespace {

// Fingerprint of the grouped FROM+WHERE core, excluding the projection.
// Empty means "do not share" (lifted CTE rows are data, not a plan key).
string GroupingCoreFingerprint(const QueryData& core) {
  if (!core.lifted_ctes_.cells.empty() ||
      !core.lifted_ctes_.recursive.empty() || !core.derived_plans_.empty() ||
      !core.order_expressions_.empty()) {
    return {};
  }
  std::ostringstream out;
  out << "pos=" << core.require_row_position_ << '\n';
  for (const string& r : core.from_) {
    out << r << '\n';
  }
  vector<pair<string, string>> aliases(core.aliases_.begin(),
                                       core.aliases_.end());
  rg::sort(aliases);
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

bool SchemaHasColumn(const Schema& schema, const CN& name) {
  if (name.name.empty() || name.name == "*") {
    return true;
  }
  int bare_matches = 0;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const CN& c = schema.GetColumn(i).Name();
    if (!name.schema.empty()) {
      if (EqCi(c.schema, name.schema) && EqCi(c.name, name.name)) {
        return true;
      }
    } else if (EqCi(c.name, name.name)) {
      ++bare_matches;
    }
  }
  return name.schema.empty() && bare_matches == 1;
}

bool GroupingCoreCovers(const Schema& schema, const vector<NamedExpr>& select) {
  if (schema.ColumnCount() == 0 || select.empty()) {
    return false;
  }
  return rg::all_of(select, [&](const NamedExpr& item) {
    if (!item.expression || item.expression->Type() == TT::kConstantValue) {
      return true;
    }
    return item.expression->Type() == TT::kColumnValue &&
           SchemaHasColumn(schema, AsCol(item.expression));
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
  if (kind != AT::kMin && kind != AT::kMax && kind != AT::kAnyValue) {
    return false;
  }
  if (!agg.Child() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
      agg.HasInnerGroupBy() || !agg.InnerOrderBy().empty() ||
      agg.InnerLimit().has_value() ||
      agg.Having() != AggregateHavingModifier::kNone ||
      agg.SecondaryArg() != nullptr || !agg.TrailingArgs().empty() ||
      rd::ContainsAggregate(agg.Child()) ||
      ContainsQueryExpression(agg.Child()) ||
      ExpressionContainsWindow(agg.Child())) {
    return false;
  }
  if (kind == AT::kAnyValue) {
    return true;
  }
  const Expr& child = agg.Child();
  if (child->Type() == TT::kArrayExp) {
    return false;
  }
  if (child->Type() == TT::kColumnValue) {
    const int off = table_schema.Offset(CN("", AsCol(child).name));
    if (off < 0 || std::cmp_greater_equal(off, table_schema.ColumnCount())) {
      return false;
    }
    const ValueType vt =
        table_schema.GetColumn(static_cast<size_t>(off)).Type();
    return vt != VT::kArray && vt != VT::kStruct && vt != VT::kNull;
  }
  if (child->Type() == TT::kFunctionCallExp) {
    const string lower = AsciiToLower(AsFn(child).FuncName());
    if (lower == "struct" || lower == "named_struct" ||
        lower == "__struct_json__" || lower == "array") {
      return false;
    }
  }
  try {
    const TypeTag t = child->ResultType(table_schema).GetType();
    return t == TT::kInteger || t == TT::kBigInt || t == TT::kDouble ||
           t == TT::kVarChar || t == TT::kDate || t == TT::kBytes ||
           t == TT::kNumeric;
  } catch (...) {
    return false;
  }
}

Expr RewriteTrivialSingleRowAggs(const Expr& expr,
                                 const Schema& qualified_schema, bool* saw_agg,
                                 bool* ok) {
  return MapExpression(
      expr, [&](const Expr&) { return *ok; },
      [&](const Expr& n) -> Expr {
        if (!*ok) {
          return n;
        }
        if (n->Type() == TT::kQueryExp || n->Type() == TT::kWindowFunctionExp) {
          *ok = false;
          return n;
        }
        if (n->Type() == TT::kAggregateExp) {
          const auto& agg = AsAgg(n);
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
bool TryEliminatePrimaryKeyGroupBy(SelStmt* select, TxnCtx& ctx) {
  if ((select == nullptr) || select->Sources().size() != 1 ||
      select->GroupBy().empty() || select->IsGroupAll() ||
      select->IsGroupByAll() || !IsStrictFlat(*select) ||
      rd::HasWindowFunctions(*select)) {
    return false;
  }
  const SelSrc& src = select->Sources().front();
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
  unordered_set<slot_t> grouped_slots;
  grouped_slots.reserve(select->GroupBy().size());
  for (const Expr& key : select->GroupBy()) {
    const auto slot = ResolveTableSlot(src, schema, key);
    if (!slot) {
      return false;
    }
    grouped_slots.insert(*slot);
  }
  if (!HasUniqueNotNullIndex(table, grouped_slots, /*forbid_double=*/true)) {
    return false;
  }
  bool saw_agg = false;
  bool ok = true;
  auto new_select = select->SelectList();
  for (NamedExpr& item : new_select) {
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
    const SelStmt& select, TxnCtx& ctx,
    const function<Expr(const Expr&)>& resolve_group_alias,
    const function<Expr(const Expr&)>& resolve_order_alias, QueryData* core) {
  if (core == nullptr || core->from_.size() != 1 ||
      !core->lifted_ctes_.cells.empty() ||
      !core->lifted_ctes_.recursive.empty() || !core->derived_plans_.empty() ||
      select.Sources().size() != 1 || select.GroupBy().empty() ||
      select.IsGroupAll() || select.IsGroupByAll() || select.Distinct() ||
      select.WithTies() || select.OrderBy().empty() ||
      select.OrderBy().size() > select.GroupBy().size()) {
    return false;
  }
  const SelSrc& src = select.Sources().front();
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
  const string& rel = core->from_.front();
  vector<slot_t> group_slots;
  unordered_set<slot_t> seen_slots;
  vector<Expr> group_order_exprs;
  group_slots.reserve(select.GroupBy().size());
  group_order_exprs.reserve(select.GroupBy().size());
  for (const Expr& g : select.GroupBy()) {
    const auto slot = ResolveTableSlot(src, tbl_schema, resolve_group_alias(g));
    if (!slot || !seen_slots.insert(*slot).second) {
      return false;
    }
    const Column& col = tbl_schema.GetColumn(*slot);
    const ValueType vt = col.Type();
    if (col.IsInterval() ||
        (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kVarChar &&
         vt != VT::kBytes && vt != VT::kNumeric)) {
      return false;
    }
    group_slots.push_back(*slot);
    group_order_exprs.push_back(ColumnValueExp(CN(rel, col.Name().name)));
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
    const SelStmt& select, TxnCtx& ctx, const LiftedCtes* lifted,
    const unordered_map<string, Plan>* derived_plans = nullptr) {
  const bool grouped = !select.GroupBy().empty() || select.IsGroupAll() ||
                       select.IsGroupByAll() ||
                       AnySelectOrOrderExpr(select, rd::ContainsAggregate) ||
                       rd::ContainsAggregate(select.Having()) ||
                       rd::ContainsAggregate(select.Qualify());
  if (!grouped || select.Sources().empty()) {
    return Status::kSuccess;
  }
  vector<Column> combined_columns;
  for (const SelSrc& source : select.Sources()) {
    const bool is_derived = (derived_plans != nullptr) &&
                            !source.alias.empty() &&
                            derived_plans->contains(source.alias) &&
                            derived_plans->at(source.alias) != nullptr;
    if (!is_derived && (source.table.empty() || source.query || source.unnest ||
                        source.is_lateral || source.from_nested_join)) {
      return Status::kSuccess;
    }
    shared_ptr<Table> table_holder;
    const Schema* src_schema =
        ResolveSourceSchema(source, ctx, lifted, derived_plans, &table_holder);
    if (src_schema == nullptr) {
      return Status::kSuccess;
    }
    const string qualifier = SourceEffectiveName(source);
    const Schema qualified = qualifier.empty()
                                 ? *src_schema
                                 : rd::QualifySchema(*src_schema, qualifier);
    for (size_t i = 0; i < qualified.ColumnCount(); ++i) {
      combined_columns.push_back(qualified.GetColumn(i));
    }
  }
  const Schema input_schema("", std::move(combined_columns));
  const auto canonicalize_expr = [&](const Expr& expr) -> string {
    if (!expr) {
      return {};
    }
    Expr norm = MapExpression(
        expr, [](const Expr&) { return true; },
        [&](const Expr& n) -> Expr {
          if (n->Type() != TT::kColumnValue) {
            return n;
          }
          const CN& col = AsCol(n);
          if (col.name.empty() || col.name == "*") {
            return n;
          }
          if (auto slot = rd::LocalColumnOffset(input_schema, col)) {
            return ColumnValueExp(CN("", "$slot_" + to_string(*slot)));
          }
          return ColumnValueExp(
              CN(AsciiToLower(col.schema), AsciiToLower(col.name)));
        });
    return (norm ? norm : expr)->ToString();
  };
  const function<Expr(const Expr&, unordered_set<string>&, bool)>
      substitute_aliases = [&](const Expr& expr, unordered_set<string>& visited,
                               bool prefer_schema) -> Expr {
    return MapExpression(
        expr,
        [](const Expr& n) {
          return n->Type() != TT::kAggregateExp && n->Type() != TT::kQueryExp;
        },
        [&](const Expr& n) -> Expr {
          if (n->Type() != TT::kColumnValue) {
            return n;
          }
          const CN& col = AsCol(n);
          if (!col.schema.empty() ||
              (prefer_schema && rd::LocalColumnOffset(input_schema, col))) {
            return n;
          }
          const string lower = AsciiToLower(col.name);
          if (visited.contains(lower)) {
            return n;
          }
          Expr alias = FindSelectAlias(select.SelectList(), col.name);
          if (!alias) {
            return n;
          }
          visited.insert(lower);
          Expr replaced = substitute_aliases(alias, visited, prefer_schema);
          visited.erase(lower);
          return replaced;
        });
  };
  const auto unwrap_collate = [](const Expr& e) -> Expr {
    if (!IsFn(e)) {
      return nullptr;
    }
    const auto& call = AsFn(e);
    return (EqCi(call.FuncName(), "collate") && call.Args().size() == 2 &&
            call.Args()[0])
               ? call.Args()[0]
               : nullptr;
  };
  unordered_set<slot_t> grouped_slots;
  unordered_set<string> grouped_expr_strings;
  unordered_set<string> pk_grouped_relations;
  const auto register_group_expr = [&](const auto& self,
                                       const Expr& g) -> void {
    if (!g) {
      return;
    }
    grouped_expr_strings.insert(g->ToString());
    grouped_expr_strings.insert(canonicalize_expr(g));
    if (Expr inner = unwrap_collate(g)) {
      self(self, inner);
    }
    if (g->Type() != TT::kColumnValue) {
      return;
    }
    const CN& gcol = AsCol(g);
    if (auto slot = rd::LocalColumnOffset(input_schema, gcol)) {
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
    const bool is_using = rg::any_of(select.Sources(), [&](const SelSrc& src) {
      return rg::any_of(src.using_columns,
                        [&](const auto& uc) { return EqCi(uc, gcol.name); });
    });
    for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
      const CN& cn = input_schema.GetColumn(i).Name();
      if (is_using && EqCi(cn.name, gcol.name)) {
        grouped_slots.insert(i);
      }
      if (EqCi(cn.schema, gcol.name)) {
        pk_grouped_relations.insert(AsciiToLower(gcol.name));
      }
    }
  };
  if (!select.IsGroupAll()) {
    for (const Expr& g : select.GroupBy()) {
      if (!g) {
        continue;
      }
      register_group_expr(register_group_expr, g);
      Expr u = g;
      while (Expr inner = unwrap_collate(u)) {
        u = std::move(inner);
      }
      if (IsBareCol(u)) {
        if (Expr alias = FindSelectAlias(select.SelectList(), AsCol(u).name)) {
          register_group_expr(register_group_expr, alias);
        }
      }
    }
    if (select.IsGroupByAll()) {
      for (const NamedExpr& proj : select.SelectList()) {
        if (!proj.expression || rd::ContainsAggregate(proj.expression) ||
            proj.expression->Type() == TT::kWindowFunctionExp) {
          continue;
        }
        const Expr star = UnwrapValueTableStar(proj.expression);
        if (IsStarColumn(star)) {
          const string& qual = AsCol(star).schema;
          for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
            if (qual.empty() ||
                EqCi(input_schema.GetColumn(i).Name().schema, qual)) {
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
  const auto ungrouped_err = [](string_view clause, const string& col) {
    return StatusError(SC::kInvalidArgument,
                       string(clause) + " expression references column " + col +
                           " which is neither grouped nor aggregated");
  };
  const function<Status(const Expr&, string_view, const StarModifiers*)>
      validate_expr = [&](const Expr& expr, string_view clause,
                          const StarModifiers* star_mods) -> Status {
    if (!expr || expr->Type() == TT::kAggregateExp) {
      return Status::kSuccess;
    }
    if (expr->Type() == TT::kWindowFunctionExp) {
      for (const Expr& c : ExpressionChildren(expr)) {
        if (!IsStarColumn(c)) {
          RETURN_IF_FAIL(validate_expr(c, clause, nullptr));
        }
      }
      return Status::kSuccess;
    }
    if (expr->Type() == TT::kQueryExp) {
      return validate_expr(expr->AsQueryExpression().Test(), clause, nullptr);
    }
    if (grouped_expr_strings.contains(expr->ToString()) ||
        grouped_expr_strings.contains(canonicalize_expr(expr))) {
      return Status::kSuccess;
    }
    const Expr check = UnwrapValueTableStar(expr);
    if (check->Type() == TT::kColumnValue) {
      const CN& col = AsCol(check);
      if (col.name.empty()) {
        return Status::kSuccess;
      }
      if (col.name == "*") {
        for (size_t i = 0; i < input_schema.ColumnCount(); ++i) {
          const CN& cn = input_schema.GetColumn(i).Name();
          if (!col.schema.empty() && !EqCi(cn.schema, col.schema)) {
            continue;
          }
          if (star_mods &&
              rg::any_of(star_mods->except_columns,
                         [&](const auto& ex) { return EqCi(ex, cn.name); })) {
            continue;
          }
          if (!is_slot_grouped(i)) {
            return ungrouped_err(clause, cn.name);
          }
        }
        return Status::kSuccess;
      }
      const auto slot = rd::LocalColumnOffset(input_schema, col);
      if (!slot) {
        if (clause == "ORDER BY" && col.name != "*" &&
            !FindSelectAlias(select.SelectList(), col.name)) {
          const bool is_rel =
              rg::any_of(select.Sources(), [&](const SelSrc& s) {
                return EqCi(SourceEffectiveName(s), col.name) ||
                       EqCi(s.table, col.name);
              });
          if (!is_rel) {
            return StatusError(
                SC::kInvalidArgument,
                "column not found: " + (col.schema.empty()
                                            ? col.name
                                            : col.schema + "." + col.name));
          }
        }
        return Status::kSuccess;
      }
      if (is_slot_grouped(*slot)) {
        return Status::kSuccess;
      }
      return ungrouped_err(
          clause, col.schema.empty() ? col.name : col.schema + "." + col.name);
    }
    for (const Expr& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(validate_expr(child, clause, nullptr));
    }
    return Status::kSuccess;
  };
  for (const NamedExpr& proj : select.SelectList()) {
    RETURN_IF_FAIL(validate_expr(proj.expression, "SELECT list",
                                 proj.star_modifiers.get()));
  }
  const auto validate_clause = [&](const Expr& e, string_view name,
                                   bool prefer_schema) -> Status {
    if (!e) {
      return Status::kSuccess;
    }
    unordered_set<string> visited;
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
    const SelStmt& select, TxnCtx& ctx, const LiftedCtes* lifted,
    const unordered_map<string, Plan>* derived_plans, Plan* derived_plan_out) {
  if (rd::ContainsQuery(select.WhereClause()) ||
      rd::ContainsQuery(select.Having()) ||
      rg::any_of(select.SelectList(), [](const NamedExpr& i) {
        return i.expression && rd::ContainsQuery(i.expression);
      })) {
    clear_plan_cache_candidate();
  }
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
  Expr where = select.WhereClause();
  RETURN_IF_FAIL(PopulateFromSources(&core, select, &where, &last_error_));
  core.where_ = where ? where : ConstantValueExp(Value(true));

  const auto push_unique_col = [](vector<NamedExpr>& out, const CN& col) {
    if (col.name == "*" || col.name.empty()) {
      return;
    }
    if (rg::none_of(out, [&](const NamedExpr& e) {
          return e.expression && e.expression->Type() == TT::kColumnValue &&
                 AsCol(e.expression) == col;
        })) {
      out.emplace_back("", ColumnValueExp(col));
    }
  };
  vector<NamedExpr> required;
  const auto require = [&](const Expr& expr) {
    if (!expr) {
      return;
    }
    if (const Expr star = UnwrapValueTableStar(expr); IsStarColumn(star)) {
      const string& qual = AsCol(star).schema;
      for (const SelSrc& src : select.Sources()) {
        if (!qual.empty() && !SourceMatchesQualifier(src, qual)) {
          continue;
        }
        shared_ptr<Table> holder;
        const Schema* s =
            ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
        if (!s) {
          continue;
        }
        const string rel = SourceEffectiveName(src);
        for (size_t i = 0; i < s->ColumnCount(); ++i) {
          push_unique_col(required, CN(rel, s->GetColumn(i).Name().name));
        }
      }
      return;
    }
    if (rd::ContainsQuery(expr)) {
      for (const SelSrc& src : select.Sources()) {
        shared_ptr<Table> holder;
        const Schema* s =
            ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
        if (!s) {
          continue;
        }
        const string rel = SourceEffectiveName(src);
        for (size_t i = 0; i < s->ColumnCount(); ++i) {
          push_unique_col(required, CN(rel, s->GetColumn(i).Name().name));
        }
      }
    }
    for (const CN& col : expr->TouchedColumns()) {
      push_unique_col(required, col);
    }
  };
  for (const NamedExpr& item : select.SelectList()) {
    require(item.expression);
  }
  // GROUP BY/HAVING resolve FROM columns before SELECT aliases; ORDER
  // BY/QUALIFY resolve SELECT aliases first.
  const auto has_base_column = [&](string_view col_name) {
    const CN probe("", string(col_name));
    return rg::any_of(select.Sources(), [&](const SelSrc& src) {
      shared_ptr<Table> holder;
      const Schema* s =
          ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
      return s && s->Offset(probe) >= 0;
    });
  };
  const auto sub_aliases = [&](const Expr& expr, bool prefer_schema) {
    return MapExpression(
        expr, [](const Expr&) { return true; },
        [&](const Expr& n) -> Expr {
          if (!IsBareCol(n)) {
            return n;
          }
          const string& name = AsCol(n).name;
          if (prefer_schema && has_base_column(name)) {
            return n;
          }
          Expr alias = FindSelectAlias(select.SelectList(), name);
          return alias ? alias : n;
        });
  };
  const auto substitute_aliases = [&](const Expr& e) {
    return sub_aliases(e, false);
  };
  const auto substitute_aliases_schema_first = [&](const Expr& e) {
    return sub_aliases(e, true);
  };
  for (const Expr& e : select.GroupBy()) {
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
    vector<NamedExpr> flat;
    flat.reserve(core.select_.size());
    const auto collect = [&](const auto& self, const Expr& e) -> void {
      if (!e) {
        return;
      }
      if (e->Type() == TT::kColumnValue) {
        push_unique_col(flat, AsCol(e));
        return;
      }
      for (const Expr& ch : ExpressionChildren(e)) {
        self(self, ch);
      }
    };
    for (const NamedExpr& item : core.select_) {
      if (item.expression && item.expression->Type() == TT::kFunctionCallExp &&
          AsFn(item.expression).FuncName() == "__struct_json__") {
        collect(collect, item.expression);
      }
    }
    for (const NamedExpr& item : core.select_) {
      if (!item.expression) {
        continue;
      }
      if (item.expression->Type() == TT::kConstantValue) {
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
  auto statement = make_shared<SelStmt>(select);
  vector<Column> output_columns = MakeNullColumns(result_column_names_);
  const string core_fingerprint = GroupingCoreFingerprint(core);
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
  const GroupedRoute route =
      ReadGroupedRoute(force_cascades_grouped_route_, /*warn_unknown=*/true);
  const bool grouped_route_relational = route == GroupedRoute::kRelational;
  const bool grouped_pipeline_enabled = !GroupedPipelineDisabled();
  // Bare non-grouped columns outside aggregates depend on the representative
  // row, which varies by access path; keep them on the relational route.
  const bool depends_on_representative_row = [&]() {
    if (grouped_route_relational && !grouped_pipeline_enabled) {
      return false;
    }
    const auto resolve_col = [&](const CN& col) -> CN {
      if (!col.schema.empty()) {
        return {AsciiToLower(col.schema), AsciiToLower(col.name)};
      }
      for (const NamedExpr& item : core.select_) {
        if (!item.expression || item.expression->Type() != TT::kColumnValue) {
          continue;
        }
        const CN& cand = AsCol(item.expression);
        if (EqCi(cand.name, col.name)) {
          return {AsciiToLower(cand.schema), AsciiToLower(cand.name)};
        }
      }
      return {"", AsciiToLower(col.name)};
    };
    unordered_set<CN> grouped_cols;
    unordered_set<string> grouped_strs;
    if (!select.IsGroupAll()) {
      for (const Expr& g : select.GroupBy()) {
        const Expr rg = substitute_aliases_schema_first(g);
        if (!rg) {
          continue;
        }
        grouped_strs.insert(rg->ToString());
        if (rg->Type() == TT::kColumnValue) {
          grouped_cols.insert(resolve_col(AsCol(rg)));
        }
      }
    }
    const auto has_ungrouped = [&](const auto& self, const Expr& e) -> bool {
      if (!e || e->Type() == TT::kAggregateExp || e->Type() == TT::kQueryExp ||
          grouped_strs.contains(e->ToString())) {
        return false;
      }
      if (e->Type() == TT::kColumnValue) {
        const CN& col = AsCol(e);
        return col.name != "*" && !col.name.empty() &&
               !grouped_cols.contains(resolve_col(col));
      }
      return rg::any_of(ExpressionChildren(e),
                        [&](const auto& c) { return self(self, c); });
    };
    return rg::any_of(select.SelectList(),
                      [&](const auto& i) {
                        return has_ungrouped(has_ungrouped, i.expression);
                      }) ||
           has_ungrouped(has_ungrouped,
                         substitute_aliases_schema_first(select.Having())) ||
           rg::any_of(select.OrderBy(), [&](const auto& t) {
             return has_ungrouped(has_ungrouped,
                                  substitute_aliases(t.expression));
           });
  }();
  const optional<size_t> finite_limit = FiniteLimit(select);
  if (grouped_pipeline_enabled && !depends_on_representative_row &&
      derived_plan_out == nullptr && !shared_core) {
    (void)TryAttachIndexGroupOrderToCore(select, ctx,
                                         substitute_aliases_schema_first,
                                         substitute_aliases, &core);
  }
  OptimizerOptions core_opt_options = OptimizerOptions::Default();
  core_opt_options.allow_snapshot_proof_scans = allow_snapshot_proof_scans_;
  const bool can_thread_cache_core =
      !shared_core && !core_fingerprint.empty() && database_ != nullptr &&
      !rd::ContainsQuery(core.where_) && !HasSessionLocalDefinitions() &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp() &&
      !AnyResolvedTableHasClusteredOrder(ctx);
  string core_cache_key;
  if (can_thread_cache_core) {
    std::ostringstream ks;
    ks << "grouped_core:" << (allow_snapshot_proof_scans_ ? '1' : '0') << '\n'
       << core_fingerprint << "sel=";
    for (const NamedExpr& item : core.select_) {
      ks << item.name << ':'
         << (item.expression ? item.expression->ToString() : "") << ';';
    }
    if (!core.order_expressions_.empty()) {
      ks << "\nord=";
      for (const Expr& oe : core.order_expressions_) {
        ks << (oe ? oe->ToString() : "") << ';';
      }
    }
    core_cache_key = ks.str();
  }
  optional<StatusOr<Plan>> cached_core_plan;
  const auto optimize_core_once = [&]() -> const StatusOr<Plan>& {
    if (!cached_core_plan.has_value()) {
      Plan thread_cached_core;
      if (can_thread_cache_core && !core_cache_key.empty()) {
        if (CompiledPlanPtr hit = FindThreadCompiledPlan(
                core_cache_key, database_, database_->SchemaEpoch());
            hit != nullptr && hit->plan != nullptr &&
            GroupingCoreCovers(hit->plan->GetSchema(), core.select_)) {
          thread_cached_core = hit->plan;
        }
      }
      StatusOr<Plan> res =
          shared_core
              ? StatusOr<Plan>(shared_core)
              : (thread_cached_core
                     ? StatusOr<Plan>(thread_cached_core)
                     : Optimizer::Optimize(core, ctx, core_opt_options));
      if (!shared_core && !thread_cached_core &&
          !core.order_expressions_.empty() &&
          (!res.HasValue() || PlanTreeHasSort(res.Value()))) {
        QueryData unordered_core = core;
        ClearOrder(unordered_core);
        res = Optimizer::Optimize(unordered_core, ctx, core_opt_options);
      }
      if (!res.HasValue()) {
        WarnOnUnexpectedOptimizerFailure(res.GetStatus(),
                                         "Optimizer::Optimize");
      } else {
        if (!shared_core && !core_fingerprint.empty() &&
            core.order_expressions_.empty() &&
            shared_grouping_cores_.size() < 8 &&
            GroupingCoreCovers(res.Value()->GetSchema(), core.select_)) {
          shared_grouping_cores_.push_back(SharedGroupingCore{
              .fingerprint = core_fingerprint, .plan = res.Value()});
        }
        if (can_thread_cache_core && !thread_cached_core &&
            !core_cache_key.empty() && !res.Value()->ContainsParameterSlots() &&
            !AnyResolvedTableHasClusteredOrder(ctx)) {
          auto compiled = make_shared<CompiledPlan>();
          compiled->kind = CompiledPlan::Kind::kSelect;
          compiled->database = database_;
          compiled->epoch = database_->SchemaEpoch();
          compiled->opt_bits = CurrentPlanOptToggleBits();
          compiled->plan = res.Value();
          compiled->retained_tables = CollectMapValues(ctx.tables_);
          compiled->retained_stats = CollectMapValues(ctx.stats_);
          StoreThreadCompiledPlan(core_cache_key, std::move(compiled));
        }
      }
      cached_core_plan.emplace(std::move(res));
    }
    return *cached_core_plan;
  };
  auto try_build_grouped_pipeline =
      [&](const shared_ptr<const SelStmt>& stmt, const Plan& plan_core,
          const Plan& target_plan) -> StatusOr<Executor> {
    auto pipe_slot = make_shared<std::weak_ptr<PipelineExecutor>>();
    function<string()> explain_producer;
    if (capture_pipeline_explain_) {
      explain_producer = [pipe_slot, stmt, plan_core, &ctx]() {
        std::ostringstream oss;
        oss << "GroupedPipeline (OOC)\n";
        if (shared_ptr<PipelineExecutor> pipe = pipe_slot->lock()) {
          std::ostringstream pipe_dump;
          pipe->Dump(pipe_dump, 2);
          string dump_text = pipe_dump.str();
          // Drop trailing runtime metrics line so EXPLAIN stays structural.
          if (const size_t nl_metrics = dump_text.rfind("\n  Pipeline: ");
              nl_metrics != kNpos) {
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
        rd::WriteEstimatedPhysicalPlan(ctx, *stmt, oss, 2);
        oss << "\n  Selected Cascades Core (FROM + WHERE)\n";
        plan_core->Dump(oss, 2);
        return oss.str();
      };
    }
    ASSIGN_OR_RETURN(optional<PipelineGraph>, grouped_graph,
                     TryLowerGroupedStatementToPipeline(
                         *stmt, plan_core, ctx, std::move(explain_producer),
                         substitute_aliases, capture_pipeline_explain_));
    if (!grouped_graph.has_value()) {
      return Executor{};
    }
    grouped_graph->subquery_executor = MakeSubqueryExecutor();
    auto infer_grouped_cols = [&](const Schema& csc) -> vector<Column> {
      vector<Column> cols;
      cols.reserve(select.SelectList().size());
      for (size_t i = 0; i < select.SelectList().size(); ++i) {
        const string col_name = i < result_column_names_.size()
                                    ? result_column_names_[i]
                                    : ("$col" + to_string(i));
        const Expr& e = select.SelectList()[i].expression;
        Column col(col_name, VT::kNull);
        if (e && e->Type() == TT::kColumnValue) {
          const CN& cn = AsCol(e);
          int off = csc.Offset(cn);
          if (off < 0) {
            for (slot_t c = 0; c < csc.ColumnCount(); ++c) {
              if (EqCi(csc.GetColumn(c).Name().name, cn.name) &&
                  (cn.schema.empty() ||
                   EqCi(csc.GetColumn(c).Name().schema, cn.schema))) {
                off = static_cast<int>(c);
                break;
              }
            }
          }
          if (off >= 0 && std::cmp_less(off, csc.ColumnCount())) {
            col = csc.GetColumn(static_cast<slot_t>(off));
            col.Name() = CN("", col_name);
          }
        } else if (e) {
          try {
            const Type rt = e->ResultType(csc);
            switch (rt.GetType()) {
              case TT::kBigInt:
                col.SetType(VT::kInt64);
                break;
              case TT::kDouble:
                col.SetType(VT::kDouble);
                break;
              case TT::kNumeric:
                col.SetType(VT::kNumeric);
                break;
              case TT::kVarChar:
                col.SetType(VT::kVarChar);
                break;
              case TT::kBytes:
                col.SetType(VT::kBytes);
                break;
              case TT::kDate:
                col.SetType(VT::kDate);
                break;
              case TT::kArray:
                col.SetType(VT::kArray);
                break;
              default:
                break;
            }
          } catch (const std::exception&) {
          }
        }
        cols.push_back(std::move(col));
      }
      return cols;
    };
    Plan explain_plan = target_plan;
    if (explain_plan == nullptr) {
      explain_plan = make_shared<GroupByPlan>(
          plan_core, stmt,
          Schema("", infer_grouped_cols(plan_core->GetSchema())),
          !select.GroupBy().empty(), finite_limit);
      explain_plan->SetExplainInfo(plan_core->ExplainInfo());
    }
    auto exec = make_shared<PipelineExecutor>(&ctx, std::move(*grouped_graph));
    *pipe_slot = exec;
    return WithPlanExplain(std::move(exec), std::move(explain_plan),
                           &result_column_types_, &result_columns_);
  };
  if (derived_plan_out != nullptr) {
    const StatusOr<Plan>& core_plan_or = optimize_core_once();
    if (!core_plan_or.HasValue() || !core_plan_or.Value()) {
      return Status::kNotImplemented;
    }
    const Plan& core_plan = core_plan_or.Value();
    if (IsSimpleGroupedMemoShape(select, core.from_.size())) {
      auto grouped = Optimizer::OptimizeGrouping(
          core, core_plan, select.GroupBy(), select.SelectList(), ctx,
          core_opt_options);
      if (grouped.HasValue() && grouped.Value()) {
        *derived_plan_out = std::move(grouped.Value());
        return Executor{};
      }
    }
    if ((!select.GroupBy().empty() || HasAnySelectAggregate(select)) &&
        !select.Qualify() && select.OrderBy().empty() && !select.HasLimit() &&
        !select.Distinct() && !select.IsGroupByAll() && !select.AsStruct() &&
        !depends_on_representative_row) {
      const Schema& in_sc = core_plan->GetSchema();
      unordered_set<string> used_names;
      unordered_map<int, string> key_by_off;
      unordered_map<string, string> key_by_str;
      vector<NamedExpr> group_keys;
      bool ok = true;
      for (const Expr& raw_key : select.GroupBy()) {
        Expr key = substitute_aliases_schema_first(raw_key);
        if (!key || rd::ContainsAggregate(key) || rd::ContainsQuery(key)) {
          ok = false;
          break;
        }
        const auto touched = key->TouchedColumns();
        if (rg::any_of(touched,
                       [&](const CN& c) { return in_sc.Offset(c) < 0; })) {
          ok = false;
          break;
        }
        const string ks = key->ToString();
        if (key_by_str.contains(ks)) {
          continue;
        }
        int col_off = -1;
        string kname;
        if (key->Type() == TT::kColumnValue) {
          col_off = in_sc.Offset(AsCol(key));
          if (col_off < 0) {
            ok = false;
            break;
          }
          if (key_by_off.contains(col_off)) {
            continue;
          }
          const CN& cn = in_sc.GetColumn(static_cast<size_t>(col_off)).Name();
          key = ColumnValueExp(cn);
          kname = cn.name;
        }
        if (kname.empty() || !used_names.insert(AsciiToLower(kname)).second) {
          kname = "$group_key_" + to_string(group_keys.size());
          while (!used_names.insert(AsciiToLower(kname)).second) {
            kname += "_";
          }
        }
        if (col_off >= 0) {
          key_by_off.emplace(col_off, kname);
        }
        key_by_str.emplace(ks, kname);
        key_by_str.emplace(key->ToString(), kname);
        group_keys.emplace_back(kname, std::move(key));
      }
      vector<NamedExpr> aggs;
      unordered_map<string, string> agg_by_str;
      const auto rewrite_post = [&](const Expr& root) -> Expr {
        if (!root) {
          return nullptr;
        }
        return MapExpression(
            root,
            [&](const Expr& n) {
              if (!ok || !n) {
                return false;
              }
              if (n->Type() == TT::kAggregateExp ||
                  n->Type() == TT::kQueryExp) {
                return false;
              }
              return !key_by_str.contains(n->ToString());
            },
            [&](const Expr& n) -> Expr {
              if (!ok || !n) {
                return n;
              }
              if (n->Type() == TT::kQueryExp) {
                ok = false;
                return n;
              }
              if (n->Type() == TT::kAggregateExp) {
                const auto& ae = n->AsAggregateExpression();
                if (ae.HasInnerGroupBy() ||
                    (ae.Child() && (rd::ContainsAggregate(ae.Child()) ||
                                    rd::ContainsQuery(ae.Child())))) {
                  ok = false;
                  return n;
                }
                const AT at = ae.GetType();
                if (rg::any_of(n->TouchedColumns(), [&](const CN& c) {
                      return (at != AT::kCount || c.name != "*") &&
                             in_sc.Offset(c) < 0;
                    })) {
                  ok = false;
                  return n;
                }
                const string as = n->ToString();
                if (auto it = agg_by_str.find(as); it != agg_by_str.end()) {
                  return ColumnValueExp(CN("", it->second));
                }
                string aname = "$group_aggregate_" + to_string(aggs.size());
                while (!used_names.insert(AsciiToLower(aname)).second) {
                  aname += "_";
                }
                agg_by_str.emplace(as, aname);
                aggs.emplace_back(aname, n);
                return ColumnValueExp(CN("", aname));
              }
              if (auto it = key_by_str.find(n->ToString());
                  it != key_by_str.end()) {
                return ColumnValueExp(CN("", it->second));
              }
              if (n->Type() == TT::kColumnValue) {
                const int off = in_sc.Offset(AsCol(n));
                if (auto it = key_by_off.find(off);
                    off >= 0 && it != key_by_off.end()) {
                  return ColumnValueExp(CN("", it->second));
                }
                ok = false;
              }
              return n;
            });
      };
      Expr rewritten_having;
      if (ok && select.Having()) {
        rewritten_having =
            rewrite_post(substitute_aliases_schema_first(select.Having()));
      }
      vector<NamedExpr> proj_items;
      proj_items.reserve(select.SelectList().size());
      for (const NamedExpr& item : select.SelectList()) {
        if (!ok || !item.expression || item.star_modifiers != nullptr) {
          ok = false;
          break;
        }
        Expr rewritten = rewrite_post(item.expression);
        if (!ok || !rewritten) {
          ok = false;
          break;
        }
        string out_name = item.name;
        if (out_name.empty() && item.expression->Type() == TT::kColumnValue) {
          out_name = AsCol(item.expression).name;
        }
        if (out_name.empty()) {
          ok = false;
          break;
        }
        proj_items.emplace_back(std::move(out_name), std::move(rewritten));
      }
      if (ok && !proj_items.empty()) {
        AggregatePayload payload;
        payload.group_keys = std::move(group_keys);
        payload.aggregates = std::move(aggs);
        payload.having = std::move(rewritten_having);
        const double in_rows = static_cast<double>(core_plan->EmitRowCount());
        double est_groups = payload.group_keys.empty()
                                ? 1.0
                                : (in_rows > 0.0 ? in_rows * 0.25 : 1.0);
        if (payload.group_keys.size() == 1 &&
            payload.group_keys[0].expression &&
            payload.group_keys[0].expression->Type() == TT::kColumnValue) {
          const int koff =
              in_sc.Offset(AsCol(payload.group_keys[0].expression));
          const TableStatistics& in_stats = core_plan->GetStats();
          if (koff >= 0 && std::cmp_less(koff, in_stats.Columns()) &&
              !in_stats.Column(static_cast<size_t>(koff)).Unmeasured() &&
              in_stats.Column(static_cast<size_t>(koff)).Distinct() > 1) {
            const double ndv = static_cast<double>(
                in_stats.Column(static_cast<size_t>(koff)).Distinct());
            est_groups = in_rows > 0.0 ? std::min(in_rows, ndv) : ndv;
          }
        }
        if (payload.having != nullptr) {
          est_groups *= 0.5;
        }
        payload.estimated_groups = std::max(1.0, est_groups);
        Plan agg_plan = make_shared<AggregationPlan>(
            core_plan, std::move(payload), AggregationStrategy::kHash);
        *derived_plan_out = make_shared<ProjectionPlan>(std::move(agg_plan),
                                                        std::move(proj_items));
        return Executor{};
      }
    }
    vector<string> gb_names;
    gb_names.reserve(select.SelectList().size());
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      const auto& item = select.SelectList()[i];
      gb_names.push_back(item.name.empty() ? ("$col" + to_string(i))
                                           : item.name);
    }
    const Schema& csc = core_plan->GetSchema();
    vector<Column> gb_cols;
    gb_cols.reserve(select.SelectList().size());
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      const Expr& e = select.SelectList()[i].expression;
      Column col(gb_names[i], VT::kNull);
      if (e && e->Type() == TT::kColumnValue) {
        const CN& cn = AsCol(e);
        int off = csc.Offset(cn);
        if (off < 0) {
          for (slot_t c = 0; c < csc.ColumnCount(); ++c) {
            if (EqCi(csc.GetColumn(c).Name().name, cn.name) &&
                (cn.schema.empty() ||
                 EqCi(csc.GetColumn(c).Name().schema, cn.schema))) {
              off = static_cast<int>(c);
              break;
            }
          }
        }
        if (off >= 0 && std::cmp_less(off, csc.ColumnCount())) {
          col = csc.GetColumn(static_cast<slot_t>(off));
          col.Name() = CN("", gb_names[i]);
        }
      } else if (e) {
        try {
          const Type rt = e->ResultType(csc);
          switch (rt.GetType()) {
            case TT::kBigInt:
              col.SetType(VT::kInt64);
              break;
            case TT::kDouble:
              col.SetType(VT::kDouble);
              break;
            case TT::kNumeric:
              col.SetType(VT::kNumeric);
              break;
            case TT::kVarChar:
              col.SetType(VT::kVarChar);
              break;
            case TT::kBytes:
              col.SetType(VT::kBytes);
              break;
            case TT::kDate:
              col.SetType(VT::kDate);
              break;
            case TT::kArray:
              col.SetType(VT::kArray);
              break;
            default:
              break;
          }
        } catch (const std::exception&) {
        }
      }
      gb_cols.push_back(std::move(col));
    }
    *derived_plan_out = make_shared<GroupByPlan>(
        core_plan, make_shared<SelStmt>(select), Schema("", std::move(gb_cols)),
        !select.GroupBy().empty(), FiniteLimit(select));
    return Executor{};
  }
  bool tried_grouped_pipeline = false;
  if (grouped_pipeline_enabled) {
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
  const StatusOr<Plan>& core_plan_or = optimize_core_once();
  if (!core_plan_or.HasValue()) {
    last_error_ =
        "Optimizer::Optimize failed: " + StrOf(core_plan_or.GetStatus());
    return core_plan_or.GetStatus();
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
      return LowerAndWrap(std::move(grouped.Value()), ctx,
                          capture_pipeline_explain_, MakeSubqueryExecutor(),
                          &result_column_types_, &result_columns_);
    }
  }
  Plan finish = make_shared<GroupByPlan>(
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
  return LowerAndWrap(std::move(finish), ctx, capture_pipeline_explain_,
                      MakeSubqueryExecutor(), &result_column_types_,
                      &result_columns_);
}

namespace {
bool StaticallyConstantArray(const Expr& e) {
  if (!e) {
    return false;
  }
  if (e->Type() == TT::kConstantValue) {
    return true;
  }
  return e->Type() == TT::kArrayExp &&
         rg::all_of(ExpressionChildren(e), [](const Expr& c) {
           return c && c->Type() == TT::kConstantValue;
         });
}

// Mirrors UnnestValueToRelation for constant-folded arrays; empty otherwise.
Schema InferUnnestOutputSchema(const SelSrc& source, TxnCtx& ctx) {
  if (!source.unnest || !StaticallyConstantArray(source.unnest)) {
    return {"", {}};
  }
  auto evaluated =
      rd::TryEvaluate(source.unnest, rd::Scope{}, nullptr, ctx, {});
  if (!evaluated.HasValue() || !evaluated.Value().IsArray()) {
    return {"", {}};
  }
  const string rel_name = source.alias.empty() ? "unnest" : source.alias;
  SelSrc shape;
  shape.alias = rel_name;
  shape.offset_alias = source.offset_alias;
  const auto rel = rd::UnnestValueToRelation(shape, evaluated.Value());
  vector<Column> cols;
  cols.reserve(rel.schema.ColumnCount());
  for (size_t i = 0; i < rel.schema.ColumnCount(); ++i) {
    cols.emplace_back(CN(rel_name, rel.schema.GetColumn(i).Name().name),
                      rel.schema.GetColumn(i).Type());
  }
  return {rel_name, std::move(cols)};
}
}  // namespace

StatusOr<Executor> SqlEngine::ExecuteUnnestSelect(const SelStmt& select,
                                                  TxnCtx& ctx,
                                                  Plan* derived_plan_out) {
  vector<string> table_relations;
  table_relations.reserve(select.Sources().size());
  unordered_map<string, string> table_aliases;
  for (const SelSrc& src : select.Sources()) {
    if (src.unnest || src.query || src.table.empty() ||
        select.IsRecursiveWith(src.table)) {
      continue;
    }
    if (select.WithQueries().contains(src.table)) {
      return StatusError(
          SC::kNotImplemented,
          "non-recursive CTE " + src.table + " needs the relational route");
    }
    table_relations.push_back(SourceEffectiveName(src));
    if (!src.alias.empty() && src.alias != src.table) {
      table_aliases.emplace(src.alias, src.table);
    }
  }

  cas::Memo memo;
  cas::GroupId current_group = cas::kInvalidGroup;
  vector<string> current_relations;
  if (!table_relations.empty()) {
    current_relations = table_relations;
    current_group = memo.Build(table_relations);
    for (const string& rel : table_relations) {
      const auto ait = table_aliases.find(rel);
      const string& phys = ait == table_aliases.end() ? rel : ait->second;
      if (const auto cit = inherited_shared_ctes_.find(phys);
          cit != inherited_shared_ctes_.end() && cit->second) {
        memo.AddExpression(memo.EnsureGroup({rel}),
                           LE{.operation = LO::kDerivedPlan,
                              .table = rel,
                              .derived_plan = make_shared<RelationRenamePlan>(
                                  cit->second, rel, "")});
      }
    }
  }
  const auto ensure_dummy = [&] {
    if (current_group != cas::kInvalidGroup) {
      return;
    }
    current_group = memo.EnsureDerivedGroup({}, "dummy");
    memo.AddExpression(current_group, LE{.operation = LO::kDummyScan});
  };
  const auto push_node = [&](const string& tag, LE expr) {
    current_group = memo.EnsureDerivedGroup(current_relations, tag);
    memo.AddExpression(current_group, std::move(expr));
  };

  size_t unnest_idx = 0, apply_idx = 0, rec_cte_idx = 0;
  for (const SelSrc& src : select.Sources()) {
    if (src.unnest) {
      if (!select.WithQueries().empty() && rd::ContainsQuery(src.unnest)) {
        return StatusError(SC::kNotImplemented,
                           "UNNEST subquery with outer CTEs needs the "
                           "relational route");
      }
      ensure_dummy();
      LE logical{
          .operation = LO::kUnnest,
          .children = {current_group},
          .predicate = src.unnest,
          .join_type = static_cast<uint8_t>(src.join_type == JT::kLeft
                                                ? JoinKind::kLeftOuter
                                                : JoinKind::kInner),
          .unnest_alias = src.alias.empty() ? "unnest" : src.alias,
          .offset_alias = src.offset_alias,
      };
      if (Schema out = InferUnnestOutputSchema(src, ctx);
          out.ColumnCount() > 0) {
        logical.output_schema = std::move(out);
      }
      push_node("unnest_" + to_string(unnest_idx++), std::move(logical));
    } else if (src.query) {
      // ApplyExecutor runs with an empty CTE map; keep outer CTEs relational.
      if (!select.WithQueries().empty()) {
        return StatusError(SC::kNotImplemented,
                           "derived source with outer CTEs needs the "
                           "relational route");
      }
      ensure_dummy();
      const JoinKind jk = src.join_type == JT::kLeft    ? JoinKind::kLeftOuter
                          : src.join_type == JT::kRight ? JoinKind::kRightOuter
                          : src.join_type == JT::kFull  ? JoinKind::kFullOuter
                                                        : JoinKind::kInner;
      const string alias = src.alias.empty() ? "subquery" : src.alias;
      push_node("apply_" + to_string(apply_idx++),
                LE{
                    .operation = LO::kApply,
                    .children = {current_group},
                    .table = alias,
                    .predicate = src.join_condition,
                    .join_type = static_cast<uint8_t>(jk),
                    .relational_statement = src.query,
                    .output_schema =
                        MakeQualifiedNullSchema(alias, src.query->SelectList()),
                });
    } else if (select.IsRecursiveWith(src.table)) {
      const string& cte_name = src.table;
      const string alias = SourceEffectiveName(src);
      const auto it = select.WithQueries().find(cte_name);
      if (it == select.WithQueries().end()) {
        return Status::kUnknown;
      }
      if (!RecursiveCteLiftable(select, cte_name)) {
        return StatusError(SC::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " needs the dependency-ordered route");
      }
      if (current_group != cas::kInvalidGroup) {
        return StatusError(SC::kNotImplemented,
                           "recursive CTE " + cte_name +
                               " joined with other sources needs the "
                               "relational route");
      }
      const RecursiveDepthSpec* depth = select.RecursiveDepthOf(cte_name);
      push_node("rec_cte_" + to_string(rec_cte_idx++),
                LE{
                    .operation = LO::kRecursiveCte,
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
                                      ? optional<RecursiveDepthSpec>(*depth)
                                      : nullopt,
                });
    }
  }
  ensure_dummy();

  Expr filter_pred = select.WhereClause();
  for (const SelSrc& src : select.Sources()) {
    if (src.join_condition && !src.query) {
      filter_pred = filter_pred ? BinaryExpressionExp(filter_pred, BO::kAnd,
                                                      src.join_condition)
                                : src.join_condition;
    }
  }
  if (filter_pred) {
    push_node("selection", LE{.operation = LO::kSelection,
                              .children = {current_group},
                              .predicate = filter_pred});
  }

  const auto optimize_memo = [&]() -> optional<cas::BestPlan> {
    cas::RuleContext rc;
    rc.transaction = &ctx;
    for (const string& rel : table_relations) {
      const auto it = table_aliases.find(rel);
      const string& phys = it == table_aliases.end() ? rel : it->second;
      if (auto t = ctx.GetTable(phys); t.HasValue()) {
        rc.tables.emplace(rel, t.Value());
      }
      if (auto s = ctx.GetStats(phys); s.HasValue()) {
        rc.statistics.emplace(rel, s.Value());
      }
    }
    cas::SearchEngine search(std::move(memo), cas::RuleSet::Default());
    return search.Optimize(current_group, cas::PhysicalProperties{},
                           DefaultImplementationRules(), rc);
  };

  if (rd::HasWindowFunctions(select) || select.Qualify() != nullptr ||
      select.HasDistinctOn()) {
    const auto best = optimize_memo();
    if (!best || !best->plan) {
      return FailCode(&last_error_, Status::kNotImplemented,
                      "cascades unnest core optimization failed");
    }
    const string core_alias =
        select.Sources().size() == 1
            ? (select.Sources()[0].alias.empty()
                   ? (select.Sources()[0].unnest
                          ? "unnest"
                          : SourceEffectiveName(select.Sources()[0]))
                   : select.Sources()[0].alias)
            : "__tinylamb_unnest_core";
    SelStmt outer(select);
    outer.SetWhereClause(nullptr);
    SelSrc core_src;
    core_src.table = core_alias;
    core_src.alias = core_alias;
    outer.SetSources({std::move(core_src)});
    auto prev_ctes = inherited_shared_ctes_;
    inherited_shared_ctes_[core_alias] =
        make_shared<RelationRenamePlan>(best->plan, core_alias, "");
    StatusOr<Executor> res = ExecuteSelectImpl(
        ctx, make_unique<SelStmt>(std::move(outer)), derived_plan_out);
    inherited_shared_ctes_ = std::move(prev_ctes);
    return res;
  }

  if (!select.GroupBy().empty() || HasAnySelectAggregate(select) ||
      rd::ContainsAggregate(select.Having())) {
    const auto best = optimize_memo();
    if (!best) {
      return FailCode(&last_error_, Status::kNotImplemented,
                      "cascades unnest core optimization failed");
    }
    const Schema& core_sc = best->plan->GetSchema();
    SelStmt gb_stmt(select);
    bool expanded_star = false;
    vector<NamedExpr> gb_sel;
    gb_sel.reserve(select.SelectList().size());
    for (const NamedExpr& item : select.SelectList()) {
      if (item.expression && item.star_modifiers == nullptr &&
          IsStarColumn(item.expression)) {
        const string& qual = AsCol(item.expression).schema;
        for (slot_t c = 0; c < core_sc.ColumnCount(); ++c) {
          const CN& cn = core_sc.GetColumn(c).Name();
          if (!qual.empty() && !EqCi(cn.schema, qual) &&
              !EqCi(core_sc.Name(), qual)) {
            continue;
          }
          gb_sel.emplace_back(cn.name, ColumnValueExp(cn));
        }
        expanded_star = true;
      } else {
        gb_sel.push_back(item);
      }
    }
    if (expanded_star) {
      gb_stmt.SetSelectList(std::move(gb_sel));
    }
    vector<string> gb_names = result_column_names_;
    if (gb_names.size() != gb_stmt.SelectList().size()) {
      gb_names.clear();
      gb_names.reserve(gb_stmt.SelectList().size());
      for (size_t i = 0; i < gb_stmt.SelectList().size(); ++i) {
        const auto& item = gb_stmt.SelectList()[i];
        gb_names.push_back(item.name.empty() ? ("$col" + to_string(i))
                                             : item.name);
      }
    }
    const Schema& bsc = best->plan->GetSchema();
    vector<Column> gb_cols;
    gb_cols.reserve(gb_names.size());
    for (size_t i = 0; i < gb_names.size(); ++i) {
      Column col(gb_names[i], VT::kNull);
      if (i < gb_stmt.SelectList().size() &&
          gb_stmt.SelectList()[i].expression) {
        const Expr& e = gb_stmt.SelectList()[i].expression;
        if (e->Type() == TT::kAggregateExp) {
          if (const auto kind =
                  CanonicalAggregateResultKind(AsAgg(e).GetType());
              kind.has_value()) {
            col.SetType(*kind);
          }
        }
        if (col.Type() == VT::kNull) {
          try {
            const Type rt = e->ResultType(bsc);
            col.SetType(TypeTagToValueType(rt.GetType()));
          } catch (const std::exception&) {
          }
        }
      }
      gb_cols.push_back(std::move(col));
    }
    Plan finish = make_shared<GroupByPlan>(
        best->plan, make_shared<SelStmt>(std::move(gb_stmt)),
        Schema("", std::move(gb_cols)), !select.GroupBy().empty(),
        FiniteLimit(select));
    finish->SetExplainInfo(best->plan->ExplainInfo());
    if (derived_plan_out != nullptr) {
      *derived_plan_out = std::move(finish);
      return Executor{};
    }
    return LowerAndWrap(std::move(finish), ctx, capture_pipeline_explain_,
                        MakeSubqueryExecutor(), &result_column_types_,
                        &result_columns_);
  }

  const bool has_star = rg::any_of(select.SelectList(), [](const NamedExpr& i) {
    return IsStarColumn(i.expression);
  });
  vector<NamedExpr> projection_items;
  if (has_star) {
    auto add_col = [&](const string& rel, const string& name) {
      projection_items.emplace_back(name, ColumnValueExp(CN(rel, name)));
    };
    for (const SelSrc& src : select.Sources()) {
      if (src.unnest) {
        const string name = src.alias.empty() ? "unnest" : src.alias;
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
        const string rel = SourceEffectiveName(src);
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
        const string rel = SourceEffectiveName(src);
        const auto it = table_aliases.find(rel);
        const string& phys = it == table_aliases.end() ? rel : it->second;
        if (auto found = ctx.GetTable(phys); found.HasValue()) {
          const Schema& s = found.Value()->GetSchema();
          for (size_t i = 0; i < s.ColumnCount(); ++i) {
            add_col(rel, s.GetColumn(i).Name().name);
          }
        }
      } else if (src.query) {
        const string rel = src.alias.empty() ? "subquery" : src.alias;
        for (const auto& q : src.query->SelectList()) {
          add_col(rel, q.name);
        }
      }
    }
    ClearResultMeta(result_column_names_, result_column_types_,
                    result_columns_);
    result_column_names_.reserve(projection_items.size());
    for (const auto& item : projection_items) {
      result_column_names_.push_back(item.name);
    }
  } else {
    projection_items = select.SelectList();
  }

  // Rewrite `alias.field` references into UNNEST struct/proto element columns.
  vector<Expr> rewritten_order_expressions;
  {
    struct UnnestAliasInfo {
      string alias;
      string offset_alias;
      vector<string> direct_columns;
      bool has_flattened_struct{false};
    };
    vector<UnnestAliasInfo> unnest_aliases;
    for (const SelSrc& src : select.Sources()) {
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
        const string& col = shape.GetColumn(i).Name().name;
        info.direct_columns.push_back(col);
        if (col.find('.') != kNpos) {
          has_dotted = true;
        } else if (!EqCi(col, info.alias) && (info.offset_alias.empty() ||
                                              !EqCi(col, info.offset_alias))) {
          has_field = true;
        }
      }
      info.has_flattened_struct = !has_dotted && has_field;
      unnest_aliases.push_back(std::move(info));
    }
    if (!unnest_aliases.empty()) {
      const auto rewrite = [&](const Expr& expr) {
        return MapExpression(
            expr, [](const Expr&) { return true; },
            [&](const Expr& n) -> Expr {
              if (n->Type() != TT::kColumnValue) {
                return n;
              }
              const CN& c = AsCol(n);
              if (c.schema.empty() || c.schema == "*" || c.name == "*") {
                return n;
              }
              for (const UnnestAliasInfo& info : unnest_aliases) {
                if (!EqCi(info.alias, c.schema) || EqCi(info.alias, c.name) ||
                    (!info.offset_alias.empty() &&
                     EqCi(info.offset_alias, c.name)) ||
                    rg::any_of(info.direct_columns, [&](const auto& d) {
                      return EqCi(d, c.name);
                    })) {
                  continue;
                }
                // Flattened STRUCTs error on missing fields; dynamic/proto stay
                // NULL.
                return FunctionCallExp(
                    info.has_flattened_struct ? "get_field"
                                              : "__get_field_safe",
                    {ColumnValueExp(CN(c.schema, c.schema)),
                     ConstantValueExp(Value(string(c.name)))});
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
  vector<NamedExpr> sort_keys;
  vector<bool> sort_ascending;
  vector<optional<bool>> sort_nulls_first;
  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const auto& term = select.OrderBy()[i];
    Expr ord_expr = rewritten_order_expressions.empty()
                        ? term.expression
                        : rewritten_order_expressions[i];
    if (!term.ordinal_resolved) {
      if (auto ord = ParseOrderByOrdinal(ord_expr)) {
        if (!ord->InRange(visible_columns) ||
            (ord->collation_spec &&
             !projection_items[ord->Index()].expression)) {
          return FailCode(&last_error_, Status::kInvalidArgument,
                          "ORDER BY ordinal out of range");
        }
        ord_expr = ord->Apply(projection_items[ord->Index()].expression);
      }
    }
    sort_ascending.push_back(term.ascending);
    sort_nulls_first.push_back(term.nulls_first);
    NamedExpr* matched = MatchProjectionForOrder(projection_items, ord_expr);
    if (matched == nullptr) {
      const string hidden = "$order" + to_string(sort_keys.size());
      projection_items.emplace_back(hidden, ord_expr);
      sort_keys.emplace_back("", ColumnValueExp(CN(hidden)));
      needs_hidden_order_columns = true;
    } else if (matched->name.empty()) {
      const string vis_name =
          "$vis" + to_string(static_cast<size_t>(
                       std::distance(projection_items.data(), matched)));
      matched->name = vis_name;
      sort_keys.emplace_back("", ColumnValueExp(CN(vis_name)));
    } else {
      sort_keys.emplace_back("", ColumnValueExp(CN(matched->name)));
    }
  }
  const bool distinct_over_hidden_order =
      select.Distinct() && needs_hidden_order_columns;

  push_node("projection", LE{.operation = LO::kProjection,
                             .children = {current_group},
                             .target_list = projection_items});
  if (select.Distinct() && !distinct_over_hidden_order) {
    push_node("distinct",
              LE{.operation = LO::kDistinct, .children = {current_group}});
  }
  if (!select.OrderBy().empty()) {
    const bool use_topn =
        !distinct_over_hidden_order && select.HasLimit() && select.Limit() != 0;
    LE node{
        .operation = use_topn ? LO::kTopN : LO::kSort,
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
    if (distinct_over_hidden_order) {
      vector<NamedExpr> strip;
      strip.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        const string& nm = projection_items[i].name;
        strip.emplace_back(nm, ColumnValueExp(CN(nm)));
      }
      push_node("strip_order", LE{.operation = LO::kProjection,
                                  .children = {current_group},
                                  .target_list = std::move(strip)});
      push_node("distinct",
                LE{.operation = LO::kDistinct, .children = {current_group}});
      needs_hidden_order_columns = false;
    }
  }
  if (select.HasLimit() && select.Limit() == 0) {
    const auto best = optimize_memo();
    if (!best || !best->plan) {
      return FailCode(&last_error_, Status::kNotImplemented,
                      "cascades unnest optimization failed");
    }
    Plan empty_plan = make_shared<EmptyPlan>(best->plan);
    if (derived_plan_out != nullptr) {
      *derived_plan_out = std::move(empty_plan);
      return Executor{};
    }
    Executor empty = empty_plan->EmitExecutor(ctx);
    return WithPlanExplain(std::move(empty), std::move(empty_plan),
                           &result_column_types_, &result_columns_);
  }
  if ((select.HasLimit() || select.Offset() != 0) &&
      (!select.HasLimit() || select.OrderBy().empty())) {
    push_node("limit", LE{.operation = LO::kLimit,
                          .children = {current_group},
                          .limit_count = select.Limit(),
                          .limit_offset = select.Offset()});
  }

  const auto best = optimize_memo();
  if (!best) {
    return FailCode(&last_error_, Status::kNotImplemented,
                    "cascades unnest optimization failed");
  }
  Plan explain_plan = best->plan;
  if (derived_plan_out != nullptr) {
    if (needs_hidden_order_columns) {
      vector<NamedExpr> vis;
      vis.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        vis.emplace_back(explain_plan->GetSchema().GetColumn(i).Name());
      }
      explain_plan =
          make_shared<ProjectionPlan>(std::move(explain_plan), std::move(vis));
    }
    *derived_plan_out = std::move(explain_plan);
    return Executor{};
  }
  auto opts = MakePipeOpts(PipelineRequestedDopForPlan(explain_plan),
                           capture_pipeline_explain_, MakeSubqueryExecutor());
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
    TxnCtx& ctx, unique_ptr<Statement> statement) {
  last_statement_type_ = statement->Type();
  // UPDATE ... FROM runs on the MERGE machinery after desugaring; the user
  // statement is an UPDATE, so diagnostics and server tags report UPDATE.
  if (statement->Type() == ST::kMerge &&
      dynamic_cast<const MergeStatement&>(*statement).DesugaredFromUpdate()) {
    last_statement_type_ = ST::kUpdate;
  }

  switch (statement->Type()) {
    case ST::kCreateTable:
      return ExecuteCreateTable(
          ctx, dynamic_cast<const CreateTableStatement&>(*statement));
    case ST::kInsert:
      return ExecuteInsert(ctx, dynamic_cast<InsertStatement&>(*statement));
    case ST::kSelect: {
      auto* select_ptr = dynamic_cast<SelStmt*>(statement.get());
      if (select_ptr == nullptr) {
        return FailCode(&last_error_, Status::kUnknown,
                        "statement marked kSelect is not a SelectStatement");
      }
      return ExecuteSelect(
          ctx,
          unique_ptr<SelStmt>(dynamic_cast<SelStmt*>(statement.release())));
    }
    case ST::kUpdate:
      return ExecuteUpdate(ctx, dynamic_cast<UpdateStatement&>(*statement));
    case ST::kMerge:
      return ExecuteMerge(ctx, dynamic_cast<const MergeStatement&>(*statement));
    case ST::kDelete:
      return ExecuteDelete(ctx,
                           dynamic_cast<const DeleteStatement&>(*statement));
    case ST::kDropTable:
      return ExecuteDropTable(
          ctx, dynamic_cast<const DropTableStatement&>(*statement));
    case ST::kCreateMaterializedView:
      return ExecuteCreateMaterializedView(
          ctx,
          dynamic_cast<const CreateMaterializedViewStatement&>(*statement));
    case ST::kDropMaterializedView:
      return ExecuteDropMaterializedView(
          ctx, dynamic_cast<const DropMaterializedViewStatement&>(*statement));
    case ST::kCreateView:
      return ExecuteCreateView(
          ctx, dynamic_cast<const CreateViewStatement&>(*statement));
    case ST::kCreateFunction:
    case ST::kCreateConstant:
      return ExecuteCreateObject(
          ctx, dynamic_cast<const CreateObjectStatement&>(*statement));
    case ST::kDropView:
      return ExecuteDropView(
          ctx, dynamic_cast<const DropViewStatement&>(*statement));
    case ST::kCreateIndex:
      return ExecuteCreateIndex(
          ctx, dynamic_cast<const CreateIndexStatement&>(*statement));
    case ST::kDropIndex:
      return ExecuteDropIndex(
          ctx, dynamic_cast<const DropIndexStatement&>(*statement));
    case ST::kAlterTable:
      return ExecuteAlterTable(
          ctx, dynamic_cast<const AlterTableStatement&>(*statement));
    case ST::kAnalyze:
      return FailCode(&last_error_, Status::kNotImplemented,
                      "ANALYZE is handled before statement binding");
  }
  return Status::kNotImplemented;
}

void SqlEngine::RegisterPrebuiltCte(string name, vector<Row> rows,
                                    Schema schema) {
  inherited_shared_ctes_[std::move(name)] =
      make_shared<ValuesPlan>(std::move(schema), std::move(rows));
}

Status SqlEngine::BuildSelectPlan(TxnCtx& ctx, unique_ptr<SelStmt> select,
                                  Plan* plan_out) {
  if (plan_out == nullptr) {
    return Status::kInvalidArgument;
  }
  plan_out->reset();
  return ExecuteSelectImpl(ctx, std::move(select), plan_out).GetStatus();
}

StatusOr<Executor> SqlEngine::ExecuteSelect(
    TxnCtx& ctx, unique_ptr<SelStmt> select_statement) {
  return ExecuteSelectImpl(ctx, std::move(select_statement),
                           /*derived_plan_out=*/nullptr);
}

StatusOr<Executor> SqlEngine::ExecuteSelectImpl(
    TxnCtx& ctx, unique_ptr<SelStmt> select_statement, Plan* derived_plan_out) {
  if (select_statement->WithTies() && select_statement->OrderBy().empty()) {
    return Fail(&last_error_, SC::kInvalidArgument,
                "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  }
  if (rg::any_of(select_statement->OrderBy(),
                 [](const auto& order) { return !order.expression; })) {
    return StatusError(SC::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  {
    const Status cycle = rd::ValidateCteDependencies(*select_statement);
    if (cycle != Status::kSuccess) {
      last_error_ = cycle.GetMessage();
      return cycle.GetCode();
    }
  }
  auto select = shared_ptr<SelStmt>(std::move(select_statement));
  SelStmt& sel = *select;
  auto stmt_contains_vector_search = [](const auto& self,
                                        const SelStmt& stmt) -> bool {
    bool found = false;
    auto check_expr = [&](const Expr& e) {
      if (found || !e) {
        return;
      }
      sr::VisitExpressionQueryNodes(e, [&](const SelStmt* sub) {
        if (!found && self(self, *sub)) {
          found = true;
        }
      });
    };
    for (const SelSrc& s : stmt.Sources()) {
      if (s.vector_search.has_value()) {
        return true;
      }
      check_expr(s.join_condition);
      check_expr(s.unnest);
      if (found) {
        return true;
      }
    }
    sr::ForEachDirectChildStatement(
        stmt, /*include_with=*/true, [&](const SelStmt& child) {
          if (!found && &child != &stmt && self(self, child)) {
            found = true;
          }
        });
    if (!found) {
      sr::VisitStatementClauses(stmt, check_expr);
    }
    return found;
  };
  if (sel.Sources().size() == 1 &&
      sel.Sources().front().vector_search.has_value()) {
    if (derived_plan_out != nullptr) {
      return Status::kNotImplemented;
    }
    const SelSrc& src = sel.Sources().front();
    const bool has_aggregate =
        AnySelectOrOrderExpr(sel, rd::ContainsAggregate) ||
        rd::ContainsAggregate(sel.WhereClause()) ||
        rd::ContainsAggregate(sel.Having());
    if (sel.Distinct() || !sel.GroupBy().empty() || sel.IsGroupAll() ||
        sel.IsGroupByAll() || !IsStrictFlat(sel) || src.sample ||
        has_aggregate || rd::HasWindowFunctions(sel)) {
      return Fail(
          &last_error_, SC::kNotImplemented,
          "VECTOR_SEARCH does not support DISTINCT, DISTINCT ON, GROUP BY, "
          "HAVING, QUALIFY, aggregates, window functions, set operations, "
          "FOR UPDATE, WITH TIES, WITH CTEs, AS STRUCT, or TABLESAMPLE");
    }
    auto has_nested_vs = [&](const Expr& e) {
      bool found = false;
      sr::VisitExpressionQueryNodes(e, [&](const SelStmt* sub) {
        if (!found &&
            stmt_contains_vector_search(stmt_contains_vector_search, *sub)) {
          found = true;
        }
      });
      return found;
    };
    if (has_nested_vs(sel.WhereClause()) ||
        AnySelectOrOrderExpr(sel, has_nested_vs)) {
      return Fail(&last_error_, SC::kNotImplemented,
                  "VECTOR_SEARCH must be the top-level FROM source (nested "
                  "VECTOR_SEARCH in subqueries is not supported)");
    }
    const VectorSearchSpec& spec = *src.vector_search;
    ASSIGN_OR_RETURN(shared_ptr<Table>, table_ptr, ctx.GetTable(spec.table));
    const Table& table = *table_ptr;
    const Schema& base_schema = table.GetSchema();
    const auto col_opt = FindColumnIdxCi(base_schema, spec.column);
    auto fail = [&](SC code, string msg) {
      return Fail(&last_error_, code, std::move(msg));
    };
    if (!col_opt) {
      return fail(SC::kNotExists,
                  "VECTOR_SEARCH: column not found: " + spec.column);
    }
    const size_t col_idx = *col_opt;
    const Column& vec_col = base_schema.GetColumn(col_idx);
    if (!vec_col.IsVector()) {
      return fail(SC::kInvalidArgument,
                  "VECTOR_SEARCH: column is not VECTOR: " + spec.column);
    }
    string index_name = spec.index_name;
    if (index_name.empty()) {
      const auto* found = table.FindVectorIndexForColumn(col_idx);
      if (found == nullptr) {
        return fail(SC::kNotExists, "VECTOR_SEARCH: no vector index found on " +
                                        spec.table + "(" + spec.column + ")");
      }
      index_name = found->sc.name_;
    } else {
      const auto* found = table.FindVectorIndex(index_name);
      if (found == nullptr) {
        return fail(SC::kNotExists,
                    "VECTOR_SEARCH: vector index not found: " + index_name);
      }
      if (found->sc.key_.size() != 1 ||
          found->sc.key_[0] != static_cast<slot_t>(col_idx)) {
        return fail(SC::kInvalidArgument,
                    "VECTOR_SEARCH: vector index " + index_name +
                        " does not index column " + spec.column);
      }
    }
    auto eval_const = [&](const Expr& e, const char* label) -> StatusOr<Value> {
      try {
        return e->Evaluate(Row{}, Schema("", {}));
      } catch (const std::exception& ex) {
        return fail(SC::kInvalidArgument,
                    string("VECTOR_SEARCH ") + label + " error: " + ex.what());
      }
    };
    ASSIGN_OR_RETURN(Value, q_val, eval_const(spec.query, "query"));
    if (q_val.IsNull() || !q_val.IsVector()) {
      return fail(SC::kInvalidArgument,
                  "VECTOR_SEARCH query must evaluate to a non-NULL VECTOR");
    }
    uint16_t q_dim = 0;
    RETURN_IF_FAIL(PeekVectorDimension(q_val.value.varchar_value, &q_dim));
    if (q_dim != vec_col.VectorDimension()) {
      return fail(SC::kInvalidArgument,
                  "VECTOR_SEARCH query dimension mismatch");
    }
    auto eval_int = [&](const Expr& e, const char* label, int64_t min_val,
                        const char* msg) -> StatusOr<size_t> {
      ASSIGN_OR_RETURN(Value, v, eval_const(e, label));
      if (v.IsNull() || v.type != VT::kInt64 || v.value.int_value < min_val) {
        return fail(SC::kInvalidArgument, msg);
      }
      return static_cast<size_t>(v.value.int_value);
    };
    ASSIGN_OR_RETURN(
        size_t, top_k,
        eval_int(spec.top_k, "top_k", 1,
                 "VECTOR_SEARCH top_k must be a positive integer"));
    ASSIGN_OR_RETURN(
        size_t, ef_search,
        eval_int(spec.ef_search, "ef_search", 0,
                 "VECTOR_SEARCH ef_search must be a non-negative integer"));
    vector<Column> source_cols = SchemaColumns(base_schema);
    source_cols.emplace_back("distance", VT::kDouble);
    Schema source_schema(src.alias.empty() ? spec.table : src.alias,
                         std::move(source_cols));
    const bool refs_distance = AnyExpressionNode(
        sel.WhereClause(),
        [](const Expr& n) {
          return n->Type() == TT::kColumnValue &&
                 EqCi(AsCol(n).name, "distance");
        },
        /*descend_query=*/false);
    const Expr pushed_where = refs_distance ? Expr{} : sel.WhereClause();
    const Expr post_where = refs_distance ? sel.WhereClause() : Expr{};
    // Eagerly evaluate while ctx.txn_ is alive (no raw Transaction* retained).
    Status pred_error = Status::kSuccess;
    function<bool(const Row&)> pred_fn;
    if (pushed_where) {
      const Schema& tbl_schema = table.GetSchema();
      pred_fn = [&pushed_where, &tbl_schema,
                 &pred_error](const Row& row) -> bool {
        if (!pred_error.ok()) {
          return false;
        }
        try {
          const Value v = pushed_where->Evaluate(row, tbl_schema);
          return !v.IsNull() && v.type == VT::kInt64 && v.value.int_value != 0;
        } catch (const std::exception& e) {
          pred_error = StatusError(SC::kInvalidArgument, e.what());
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
    vector<Row> search_rows;
    QueryMemoryCharge search_charge;
    search_rows.reserve(hits_or.Value().size());
    for (auto& [row, dist] : hits_or.Value()) {
      row.values_.resize(base_cols + 1);
      row.values_[base_cols] = Value(dist);
      if (!search_charge.TryAdd(EstimateRowBytes(row))) {
        return Fail(&last_error_, SC::kMemoryLimitExceeded,
                    "VECTOR_SEARCH result exceeds query memory budget");
      }
      search_rows.emplace_back(std::move(row));
    }
    class VectorIndexScanExecutor final : public ExecutorBase {
     public:
      VectorIndexScanExecutor(string dump_label, Schema output_schema,
                              vector<Row> rows, QueryMemoryCharge memory_charge)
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
          vector<Row>{}.swap(rows_);
          cursor_ = 0;
          memory_charge_.ReleaseAll();
        }
        return count;
      }
      void Dump(std::ostream& o, int indent) const override {
        o << Indent(indent) << dump_label_;
      }

     private:
      string dump_label_;
      Schema output_schema_;
      vector<Row> rows_;
      QueryMemoryCharge memory_charge_;
      size_t cursor_{0};
    };
    Executor exec = make_shared<VectorIndexScanExecutor>(
        "VectorIndexScan(table=" + spec.table + ", index=" + index_name +
            ", column=" + spec.column + ", top_k=" + to_string(top_k) +
            ", ef_search=" + to_string(ef_search) + ", approx=true)",
        source_schema, std::move(search_rows), std::move(search_charge));
    if (post_where) {
      exec = make_shared<Selection>(post_where, source_schema, std::move(exec));
    }
    const auto is_star_item = [&](const NamedExpr& item) {
      if (!item.expression) {
        return true;
      }
      if (!IsStarColumn(item.expression)) {
        return false;
      }
      const string& q = AsCol(item.expression).schema;
      return q.empty() || EqCi(q, source_schema.Name()) || EqCi(q, spec.table);
    };
    vector<NamedExpr> proj_exprs;
    ClearResultMeta(result_column_names_, result_column_types_,
                    result_columns_);
    const auto push_result_col = [&](const string& name, const Column& c) {
      result_column_names_.push_back(name);
      result_column_types_.push_back(c.Type());
      result_columns_.push_back(c);
    };
    const auto append_expanded_source =
        [&](const NamedExpr* star_item) -> Status {
      if (star_item && star_item->star_modifiers) {
        unordered_set<string> res_ex, res_rep;
        const size_t before = proj_exprs.size();
        ExpandStarWithModifiers(*star_item, string(source_schema.Name()),
                                source_schema, &proj_exprs, &res_ex, &res_rep);
        if (!CheckStarModifiers(*star_item->star_modifiers, res_ex, res_rep,
                                &last_error_)) {
          return Status::kInvalidArgument;
        }
        for (size_t idx = before; idx < proj_exprs.size(); ++idx) {
          const string& nm = proj_exprs[idx].name;
          const Column* fc = FindColumnCi(source_schema, nm);
          push_result_col(nm, fc ? *fc : Column(nm, VT::kNull));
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
        sel.SelectList().empty() || (sel.SelectList().size() == 1 &&
                                     is_star_item(sel.SelectList().front()) &&
                                     !sel.SelectList().front().star_modifiers);
    if (identity_projection) {
      RETURN_IF_FAIL(append_expanded_source(nullptr));
    } else {
      for (const NamedExpr& item : sel.SelectList()) {
        if (is_star_item(item)) {
          RETURN_IF_FAIL(append_expanded_source(&item));
          continue;
        }
        proj_exprs.push_back(item);
        string out_name = item.name;
        Column out_col(out_name, VT::kNull);
        if (item.expression->Type() == TT::kColumnValue) {
          const string& ref = AsCol(item.expression).name;
          if (out_name.empty()) {
            out_name = ref;
          }
          if (const Column* fc = FindColumnCi(source_schema, ref)) {
            out_col = *fc;
          }
        } else if (auto dim = ExtractCastVectorDimension(item.expression)) {
          out_col = Column(out_name, VT::kBytes);
          out_col.SetVectorDimension(*dim);
        } else {
          VT vt = VT::kNull;
          try {
            vt = TypeTagToValueType(
                item.expression->ResultType(source_schema).GetType());
          } catch (const std::exception&) {
            vt = VT::kNull;
          }
          out_col = Column(out_name, vt);
        }
        push_result_col(out_name, out_col);
      }
    }
    if (!sel.OrderBy().empty()) {
      vector<KeySpec> keys;
      keys.reserve(sel.OrderBy().size());
      for (const auto& ord : sel.OrderBy()) {
        Expr expr = ord.expression;
        if (!ord.ordinal_resolved) {
          if (auto po = ParseOrderByOrdinal(expr)) {
            if (!po->InRange(proj_exprs.size())) {
              return FailCode(&last_error_, Status::kInvalidArgument,
                              "ORDER BY ordinal out of range");
            }
            expr = po->Apply(proj_exprs[po->Index()].expression);
          }
        }
        expr = MapExpression(
            expr,
            [](const Expr& n) { return n->Type() == TT::kFunctionCallExp; },
            [&](const Expr& n) -> Expr {
              if (n->Type() != TT::kColumnValue) {
                return n;
              }
              const CN& cn = AsCol(n);
              if (!cn.schema.empty() || FindColumnCi(source_schema, cn.name)) {
                return n;
              }
              Expr alias = FindSelectAlias(proj_exprs, cn.name);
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
      exec = make_shared<Projection>(std::move(proj_exprs), source_schema,
                                     std::move(exec));
    }
    if (sel.HasLimit() || sel.Offset() > 0) {
      const size_t lim = sel.HasLimit() ? sel.Limit() : kNoLimit;
      exec = make_shared<LimitExecutor>(std::move(exec), lim, sel.Offset());
    }
    last_statement_type_ = ST::kSelect;
    return exec;
  }
  if (stmt_contains_vector_search(stmt_contains_vector_search, sel)) {
    return Fail(
        &last_error_, SC::kNotImplemented,
        "VECTOR_SEARCH must be the top-level FROM source (nested "
        "VECTOR_SEARCH in subqueries, CTEs, joins, or set operations is not "
        "supported)");
  }
  // FOR UPDATE requires a single base table so every row has a lockable pos.
  const bool for_update = sel.ForUpdate();
  if (for_update) {
    const SelSrc* only =
        sel.Sources().size() == 1 ? &sel.Sources().front() : nullptr;
    if ((only == nullptr) || only->query || only->unnest || only->is_lateral ||
        only->table.empty() || only->sample || HasOuterClauses(sel) ||
        sel.Distinct() || !sel.GroupBy().empty() ||
        HasAnySelectAggregate(sel) || rd::HasWindowFunctions(sel)) {
      return Fail(
          &last_error_, SC::kInvalidArgument,
          "SELECT ... FOR UPDATE requires a single base table with no "
          "join, aggregate, DISTINCT, GROUP BY, HAVING, QUALIFY, "
          "window function, set operation, UNNEST, LATERAL, sampled source, "
          "or CTE");
    }
  }
  using SF = StatementFeatures;
  const auto has_all = [](uint32_t f, uint32_t mask) {
    return (f & mask) == mask;
  };
  // Skip AST rewrites under force_relational_fallback_ for differential tests.
  if (true) {
    const uint32_t f = ComputeStatementFeatures(sel);
    bool structural = false, vol = false;
    if ((f & SF::kHasNot) != 0U) {
      (void)CanonicalizeTwoValuedNegations(&sel);
    }
    if ((f & SF::kHasGroupBy) != 0U) {
      structural |= CanonicalizeSelectAliasGroupBy(&sel, ctx);
      structural |= PruneRedundantGroupByKeys(&sel);
    }
    if (has_all(f, SF::kHasMultiSource | SF::kHasOuterJoin) &&
        PullInnerJoinsBeforeLeftJoins(&sel, ctx)) {
      ++inner_prefix_pullups_;
      structural = true;
    }
    if (has_all(f, SF::kHasMultiSource | SF::kHasUnion)) {
      vol |= RewriteDistributeJoinOverUnionAll(&sel, ctx);
    }
    if ((f & SF::kHasQualify) != 0U) {
      structural |= PushPartitionOnlyQualifyToWhere(&sel);
    }
    if ((f & SF::kHasSubquery) != 0U) {
      vol |= RewriteCorrelatedPositiveCountToInSubquery(&sel, ctx);
    }
    if (vol) {
      dml_fold_applied_ = true;
    }
    if (vol || structural) {
      clear_plan_cache_candidate();
    }
  }
  uint32_t features = ComputeStatementFeatures(sel);
  if ((features & SF::kHasGroupBy) != 0U) {
    (void)ReduceGroupByFunctionalDependencies(&sel, ctx);
  }
  if ((features & SF::kHasWith) != 0U) {
    (void)InlineSingleUseGroupedCtes(&sel, ctx);
    (void)InlineSingleUseCtes(&sel);
    (void)SpecializeDiscriminatedUnionAllCtes(&sel);
    features = ComputeStatementFeatures(sel);
  }
  if (((features & SF::kHasDerivedSource) != 0U) &&
      HoistDuplicateDerivedTablesToCte(&sel)) {
    clear_plan_cache_candidate();
    features |= SF::kHasWith;
  }
  LiftedCtes lifted;
  if ((features & SF::kHasWith) != 0U) {
    cte_restriction_pushdowns_ += PushSharedCteRestrictions(&sel, ctx);
    const size_t before = cte_materialization_attempts_;
    ScopedEagerExecutionTimer cte_timer(*this, /*auto_commit=*/false);
    MaterializeCtes(&sel, ctx, &lifted);
    if (cte_materialization_attempts_ > before) {
      cte_timer.Commit();
    }
    LiftRecursiveCtes(&sel, &lifted);
  } else {
    lifted.fully_covered = true;
  }
  if ((features & (SF::kHasSubquery | SF::kHasDerivedSource | SF::kHasWith)) !=
          0U &&
      !sel.ForUpdate()) {
    auto is_pure_uncorr_scalar_agg = [&](const SelStmt& sub) -> bool {
      if (sub.AsStruct() || !sub.WithQueries().empty() || HasSetOps(sub) ||
          sub.Qualify() || sub.Offset() != 0 || sub.SelectList().size() != 1 ||
          sub.Sources().empty()) {
        return false;
      }
      const Expr& se = sub.SelectList()[0].expression;
      if (!se || rd::ContainsQuery(se) || ContainsVolatileCall(se)) {
        return false;
      }
      const bool has_agg = HasAnySelectAggregate(sub);
      const bool has_limit_one =
          sub.HasLimit() && !sub.WithTies() && sub.Limit() <= 1;
      if (!has_agg && !has_limit_one && sub.Sources().size() != 1) {
        return false;
      }
      if (sub.Having() && (rd::ContainsQuery(sub.Having()) ||
                           ContainsVolatileCall(sub.Having()))) {
        return false;
      }
      if (sub.WhereClause() && (rd::ContainsQuery(sub.WhereClause()) ||
                                ContainsVolatileCall(sub.WhereClause()))) {
        return false;
      }
      vector<pair<string, string>> src_names;
      vector<Schema> src_schemas;
      src_names.reserve(sub.Sources().size());
      src_schemas.reserve(sub.Sources().size());
      for (const SelSrc& ss : sub.Sources()) {
        if (ss.query || ss.unnest || ss.is_lateral || ss.table.empty()) {
          return false;
        }
        if (ss.join_condition && rd::ContainsQuery(ss.join_condition)) {
          return false;
        }
        auto tbl_or = ctx.GetTable(ss.table);
        if (!tbl_or.HasValue() || !tbl_or.Value()) {
          return false;
        }
        const string eff = ss.alias.empty() ? ss.table : ss.alias;
        src_names.emplace_back(eff, ss.table);
        src_schemas.push_back(tbl_or.Value()->GetSchema());
      }
      auto col_ok = [&](const CN& c) {
        if (c.name == "*") {
          return true;
        }
        for (size_t i = 0; i < src_names.size(); ++i) {
          if ((c.schema.empty() || EqCi(c.schema, src_names[i].first) ||
               EqCi(c.schema, src_names[i].second)) &&
              src_schemas[i].Offset(CN("", c.name)) >= 0) {
            return true;
          }
        }
        return false;
      };
      for (const SelSrc& ss : sub.Sources()) {
        if (ss.join_condition &&
            !rg::all_of(ss.join_condition->TouchedColumns(), col_ok)) {
          return false;
        }
      }
      if (sub.WhereClause() &&
          !rg::all_of(sub.WhereClause()->TouchedColumns(), col_ok)) {
        return false;
      }
      for (const Expr& g : sub.GroupBy()) {
        if (!g || rd::ContainsQuery(g) ||
            !rg::all_of(g->TouchedColumns(), col_ok)) {
          return false;
        }
      }
      if (sub.Having() && !rg::all_of(sub.Having()->TouchedColumns(), col_ok)) {
        return false;
      }
      return rg::all_of(se->TouchedColumns(), col_ok);
    };
    unordered_map<string, optional<Value>> scalar_subq_cache;
    auto eval_scalar_subq = [&](const SelStmt& sub) -> optional<Value> {
      std::ostringstream key_oss;
      sub.Dump(key_oss);
      const string cache_key = key_oss.str();
      if (auto it = scalar_subq_cache.find(cache_key);
          it != scalar_subq_cache.end()) {
        return it->second;
      }
      SqlEngine sub_engine(*database_);
      auto sub_copy = make_unique<SelStmt>(sub);
      StatusOr<Executor> planned =
          sub_engine.PrepareStatement(ctx, std::move(sub_copy));
      if (!planned.HasValue()) {
        scalar_subq_cache.emplace(cache_key, nullopt);
        return nullopt;
      }
      vector<Row> rows;
      vector<VT> types(1, VT::kNull);
      bool aborted = false;
      if (!DrainBatches(*planned.Value(), &ctx.txn_, rows, &types, 1, 2,
                        &aborted)
               .ok() ||
          aborted || rows.size() > 1) {
        scalar_subq_cache.emplace(cache_key, nullopt);
        return nullopt;
      }
      optional<Value> result =
          rows.empty()
              ? optional<Value>(Value())
              : (rows[0].Count() == 1 ? optional<Value>(rows[0][0]) : nullopt);
      scalar_subq_cache.emplace(cache_key, result);
      return result;
    };
    auto eval_small_in_subq =
        [&](const SelStmt& sub) -> optional<vector<Value>> {
      constexpr size_t kMaxFoldInRows = 64;
      SqlEngine sub_engine(*database_);
      auto sub_copy = make_unique<SelStmt>(sub);
      StatusOr<Executor> planned =
          sub_engine.PrepareStatement(ctx, std::move(sub_copy));
      if (!planned.HasValue()) {
        return nullopt;
      }
      vector<Row> rows;
      vector<VT> types(1, VT::kNull);
      bool aborted = false;
      if (!DrainBatches(*planned.Value(), &ctx.txn_, rows, &types, 1,
                        kMaxFoldInRows + 1, &aborted)
               .ok() ||
          aborted || rows.size() > kMaxFoldInRows) {
        return nullopt;
      }
      vector<Value> vals;
      vals.reserve(rows.size());
      for (const Row& r : rows) {
        if (r.Count() != 1) {
          return nullopt;
        }
        vals.push_back(r[0]);
      }
      return vals;
    };
    bool folded_scalar = false;
    std::function<bool(SelStmt*, int)> fold_stmt_fn;
    auto fold_expr = [&](auto&& self, const Expr& e, int depth) -> Expr {
      if (!e || !rd::ContainsQuery(e)) {
        return e;
      }
      if (e->Type() == TT::kQueryExp) {
        const auto& qe = e->AsQueryExpression();
        if (!qe.Exists() && !qe.Test() && !qe.Negated() && !qe.ArrayResult() &&
            qe.Query() && is_pure_uncorr_scalar_agg(*qe.Query())) {
          if (auto val = eval_scalar_subq(*qe.Query()); val.has_value()) {
            folded_scalar = true;
            return ConstantValueExp(std::move(*val));
          }
        }
        if (qe.Query() && !qe.ArrayResult() && depth < 4 && fold_stmt_fn) {
          auto sub_copy = make_shared<SelStmt>(*qe.Query());
          const bool sub_changed = fold_stmt_fn(sub_copy.get(), depth + 1);
          Expr ntest = qe.Test() ? self(self, qe.Test(), depth) : qe.Test();
          if (!qe.Exists() && ntest && !qe.Negated() &&
              qe.Mode() == QuantifierMode::kIn &&
              !ContainsVolatileCall(ntest) &&
              is_pure_uncorr_scalar_agg(*sub_copy)) {
            if (auto vals = eval_small_in_subq(*sub_copy); vals.has_value()) {
              folded_scalar = true;
              if (vals->empty()) {
                return ConstantValueExp(Value(false));
              }
              vector<Expr> in_list;
              in_list.reserve(vals->size());
              for (Value& v : *vals) {
                in_list.push_back(ConstantValueExp(std::move(v)));
              }
              return InExpressionExp(std::move(ntest), std::move(in_list));
            }
          }
          if (sub_changed || ntest != qe.Test()) {
            if (!qe.Exists() && !ntest && !qe.Negated() &&
                is_pure_uncorr_scalar_agg(*sub_copy)) {
              if (auto val = eval_scalar_subq(*sub_copy); val.has_value()) {
                folded_scalar = true;
                return ConstantValueExp(std::move(*val));
              }
            }
            return QueryExpressionExp(std::move(sub_copy), std::move(ntest),
                                      qe.Exists(), qe.Negated(), qe.Op(),
                                      qe.Mode());
          }
        }
        return e;
      }
      if (e->Type() == TT::kCaseExp) {
        const auto& ce = e->AsCaseExpression();
        bool changed = false;
        vector<pair<Expr, Expr>> whens;
        whens.reserve(ce.when_clauses_.size());
        for (const auto& [cond, res] : ce.when_clauses_) {
          Expr ncond = self(self, cond, depth);
          if (ncond != cond) {
            changed = true;
          }
          if (ncond && !rd::ContainsQuery(ncond) &&
              ncond->TouchedColumns().empty()) {
            StatusOr<Value> cv = ncond->TryEvaluate(Row{}, Schema{});
            if (cv.HasValue()) {
              if (!cv.Value().IsNull() && cv.Value().Truthy()) {
                Expr nres = self(self, res, depth);
                folded_scalar = true;
                return nres;
              }
              changed = true;
              continue;
            }
          }
          Expr nres = self(self, res, depth);
          if (nres != res) {
            changed = true;
          }
          whens.emplace_back(std::move(ncond), std::move(nres));
        }
        Expr nelse = self(self, ce.else_clause_, depth);
        if (nelse != ce.else_clause_) {
          changed = true;
        }
        if (whens.empty()) {
          folded_scalar = true;
          return nelse ? nelse : ConstantValueExp(Value());
        }
        if (!changed) {
          return e;
        }
        return CaseExpressionExp(std::move(whens), std::move(nelse));
      }
      vector<Expr> kids = ExpressionChildren(e);
      bool changed = false;
      for (Expr& c : kids) {
        Expr nc = self(self, c, depth);
        if (nc != c) {
          changed = true;
          c = std::move(nc);
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    fold_stmt_fn = [&](SelStmt* target, int depth) -> bool {
      if (target == nullptr || depth > 4) {
        return false;
      }
      bool stmt_changed = false;
      vector<NamedExpr> new_sl = target->SelectList();
      bool sl_changed = false;
      for (NamedExpr& item : new_sl) {
        Expr nf = fold_expr(fold_expr, item.expression, depth);
        if (nf != item.expression) {
          item.expression = std::move(nf);
          sl_changed = true;
        }
      }
      if (sl_changed) {
        target->SetSelectList(std::move(new_sl));
        stmt_changed = true;
      }
      if (target->Having() && rd::ContainsQuery(target->Having())) {
        Expr nh = fold_expr(fold_expr, target->Having(), depth);
        if (nh != target->Having()) {
          target->SetHaving(std::move(nh));
          stmt_changed = true;
        }
      }
      if (target->WhereClause() && rd::ContainsQuery(target->WhereClause())) {
        Expr nw = fold_expr(fold_expr, target->WhereClause(), depth);
        if (nw != target->WhereClause()) {
          target->SetWhereClause(std::move(nw));
          stmt_changed = true;
        }
      }
      bool src_changed = false;
      vector<SelSrc> srcs = target->Sources();
      for (SelSrc& s : srcs) {
        if (s.query && !s.is_lateral) {
          auto copied = make_shared<SelStmt>(*s.query);
          if (fold_stmt_fn(copied.get(), depth + 1)) {
            s.query = std::move(copied);
            src_changed = true;
          }
        }
      }
      if (src_changed) {
        target->SetSources(std::move(srcs));
        stmt_changed = true;
      }
      if (!target->WithQueries().empty()) {
        vector<string> wnames = target->WithQueryOrder();
        for (const auto& [wn, _] : target->WithQueries()) {
          if (rg::find(wnames, wn) == wnames.end()) {
            wnames.push_back(wn);
          }
        }
        for (const string& wn : wnames) {
          if (target->IsRecursiveWith(wn)) {
            continue;
          }
          auto wit = target->WithQueries().find(wn);
          if (wit == target->WithQueries().end() || !wit->second) {
            continue;
          }
          auto copied = make_shared<SelStmt>(*wit->second);
          if (fold_stmt_fn(copied.get(), depth + 1)) {
            target->ReplaceWithQuery(wn, std::move(copied));
            stmt_changed = true;
          }
        }
      }
      return stmt_changed;
    };
    (void)fold_stmt_fn(&sel, 0);
    if (folded_scalar) {
      dml_fold_applied_ = true;
      clear_plan_cache_candidate();
      features = ComputeStatementFeatures(sel);
    }
  }
  if ((features & SF::kHasDerivedSource) != 0U) {
    (void)FlattenDerivedSources(&sel, ctx, &lifted);
    (void)DecorrelateSingleTableLaterals(&sel, ctx);
  }
  if ((features & SF::kHasDistinct) != 0U) {
    (void)StripIdempotentDistinctAggregates(&sel);
  }
  if (has_all(features, SF::kHasDerivedSource | SF::kHasMultiSource)) {
    if (const size_t fused = FuseSiblingDerivedAggregates(&sel); fused > 0) {
      fused_sibling_aggregates_ += fused;
      clear_plan_cache_candidate();
    }
  }
  if ((features & SF::kHasHaving) != 0U) {
    (void)PushHavingExtremumBounds(&sel, ctx);
  }
  if ((features & SF::kHasOuterJoin) != 0U) {
    ReduceOuterJoins(&sel, &ctx);
    (void)EliminateUnusedOuterJoinsForIdempotentResult(&sel, ctx);
  }
  if (true) {
    features = ComputeStatementFeatures(sel);
    bool post_vol = has_all(features, SF::kHasGroupBy | SF::kHasDerivedSource |
                                          SF::kHasUnion) &&
                    BypassDisjointUnionGroupBy(&sel);
    if ((features & SF::kHasOr) != 0U) {
      post_vol |= FactorAndEnvelopeDisjunctiveWhere(&sel, ctx);
    }
    if ((features & SF::kHasSubquery) != 0U) {
      post_vol |= DecorrelateCorrelatedSumComparisons(&sel, ctx);
      post_vol |= RewriteCorrelatedPositiveCountToInSubquery(&sel, ctx);
      post_vol |= DecorrelateDisjunctiveExistsToDerivedJoin(&sel, ctx);
    }
    if ((features & SF::kHasMultiSource) != 0U) {
      post_vol |= SynthesizeTransitiveEquijoins(&sel, ctx);
    }
    if (post_vol) {
      dml_fold_applied_ = true;
      clear_plan_cache_candidate();
    }
  }
  const auto matches_source = [&](string_view qualifier) {
    return rg::any_of(sel.Sources(), [&](const SelSrc& s) {
      return SourceMatchesQualifier(s, qualifier);
    });
  };
  for (const NamedExpr& item : sel.SelectList()) {
    const Expr cand = UnwrapValueTableStar(item.expression);
    if (!IsStarColumn(cand)) {
      continue;
    }
    const string& q = AsCol(cand).schema;
    if (!q.empty() && !matches_source(q)) {
      return Fail(&last_error_, SC::kNotExists,
                  "unknown relation in select list: " + q + ".*");
    }
  }
  // Bind every referenced base table up front, including nested subqueries.
  unordered_map<string, size_t> referenced_tables;
  rd::CountStatementTables(sel, &referenced_tables);
  for (const auto& [table_name, _] : referenced_tables) {
    if (inherited_shared_ctes_.contains(table_name)) {
      continue;
    }
    if (auto table = ctx.GetTable(table_name); !table.HasValue()) {
      last_error_ = "table " + table_name + " not found";
      return table.GetStatus();
    }
  }
  // Drop `* EXCEPT(...)` covering every column of a single base table when
  // other select items remain (e.g. UNPIVOT consuming all input columns).
  {
    const auto prune = [&](auto& self, SelStmt* stmt) -> void {
      if (!stmt) {
        return;
      }
      if (stmt->Sources().size() == 1 && stmt->SelectList().size() > 1) {
        const SelSrc& src = stmt->Sources()[0];
        auto tbl = (!src.table.empty() && !src.query && !src.unnest)
                       ? ctx.GetTable(src.table)
                       : StatusOr<shared_ptr<Table>>(Status::kNotExists);
        if (tbl.HasValue() && tbl.Value()->GetSchema().ColumnCount() > 0) {
          const Schema& schema = tbl.Value()->GetSchema();
          unordered_set<string> cols;
          cols.reserve(schema.ColumnCount());
          for (size_t i = 0; i < schema.ColumnCount(); ++i) {
            cols.insert(AsciiToLower(schema.GetColumn(i).Name().name));
          }
          vector<NamedExpr> kept;
          kept.reserve(stmt->SelectList().size());
          for (const NamedExpr& item : stmt->SelectList()) {
            bool drop = false;
            if (item.name.empty() && IsStarColumn(item.expression) &&
                item.expression->AsColumnValue()
                    .GetColumnName()
                    .schema.empty() &&
                item.star_modifiers &&
                item.star_modifiers->replace_items.empty() &&
                !item.star_modifiers->except_columns.empty()) {
              unordered_set<string> matched;
              bool valid = true;
              for (const string& ex : item.star_modifiers->except_columns) {
                string le = AsciiToLower(ex);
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
      sr::ForEachDirectChildStatement(
          *stmt, /*include_with=*/false,
          [&](const SelStmt& ch) { self(self, const_cast<SelStmt*>(&ch)); });
    };
    prune(prune, &sel);
  }
  const auto unwrap_source_star = [&](const Expr& expr) -> optional<CN> {
    bool wrapped = false;
    const Expr cand = UnwrapValueTableStar(expr, true, &wrapped);
    if (!IsStarColumn(cand)) {
      return nullopt;
    }
    const CN& col = AsCol(cand);
    if (wrapped && !col.schema.empty() && !matches_source(col.schema)) {
      return nullopt;
    }
    return col;
  };
  const bool select_has_star =
      rg::any_of(sel.SelectList(), [&](const NamedExpr& item) {
        return unwrap_source_star(item.expression).has_value();
      });
  if (!sel.Sources().empty() &&
      (sel.IsGroupByAll() ||
       ((!sel.GroupBy().empty() || sel.IsGroupAll()) && select_has_star))) {
    const bool has_using = rg::any_of(sel.Sources(), [](const SelSrc& s) {
      return !s.using_columns.empty();
    });
    const bool has_unqual_star =
        rg::any_of(sel.SelectList(), [&](const NamedExpr& item) {
          auto star = unwrap_source_star(item.expression);
          return star && star->schema.empty();
        });
    const uint64_t db_id = database_->CatalogInstanceId();
    const bool all_plain_tables =
        rg::all_of(sel.Sources(), [&](const SelSrc& s) {
          if (s.table.empty() || s.query || s.unnest ||
              LookupProtoTypeForTable(db_id, s.table)) {
            return false;
          }
          return rg::none_of(sel.WithQueries(), [&](const auto& kv) {
            return EqCi(kv.first, s.table) && kv.second &&
                   !ExtractProtoValueTableTypeFromSelect(*kv.second, db_id)
                        .empty();
          });
        });
    if (all_plain_tables && !(has_using && has_unqual_star)) {
      const bool single_source = sel.Sources().size() == 1;
      vector<NamedExpr> expanded;
      bool ok = true;
      for (const NamedExpr& item : sel.SelectList()) {
        auto star = unwrap_source_star(item.expression);
        if (!star) {
          expanded.push_back(item);
          continue;
        }
        unordered_set<string> res_ex, res_rep;
        bool matched = false;
        for (const SelSrc& s : sel.Sources()) {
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
          const string rel = SourceEffectiveName(s);
          const Schema& sc = table.Value()->GetSchema();
          if (item.star_modifiers) {
            ExpandStarWithModifiers(item, rel, sc, &expanded, &res_ex,
                                    &res_rep);
          } else {
            for (size_t i = 0; i < sc.ColumnCount(); ++i) {
              const string& cn = sc.GetColumn(i).Name().name;
              expanded.emplace_back(
                  cn, ColumnValueExp(single_source ? CN(cn) : CN(rel, cn)));
            }
          }
        }
        if (!ok || !matched) {
          ok = false;
          break;
        }
        if (item.star_modifiers &&
            !CheckStarModifiers(*item.star_modifiers, res_ex, res_rep,
                                &last_error_)) {
          return Status::kInvalidArgument;
        }
      }
      if (ok && !expanded.empty()) {
        if (sel.IsGroupByAll()) {
          vector<Expr> keys;
          keys.reserve(expanded.size());
          for (const NamedExpr& item : expanded) {
            if (item.expression && !rd::ContainsAggregate(item.expression) &&
                item.expression->Type() != TT::kWindowFunctionExp &&
                item.expression->Type() != TT::kConstantValue) {
              keys.push_back(item.expression);
            }
          }
          sel.SetGroupBy(std::move(keys));
          sel.SetGroupByAll(false);
        }
        sel.SetSelectList(std::move(expanded));
        if (!sel.OrderBy().empty()) {
          auto orders = sel.OrderBy();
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
            if (!po->InRange(sel.SelectList().size())) {
              return FailCode(&last_error_, Status::kInvalidArgument,
                              "ORDER BY ordinal out of range");
            }
            if (const Expr& t = sel.SelectList()[po->Index()].expression) {
              order.expression = po->Apply(t);
              order.ordinal_resolved = true;
              order.resolved_ordinal = po->Index() + 1;
              changed = true;
            }
          }
          if (changed) {
            sel.SetOrderBy(std::move(orders));
          }
        }
      }
    }
  }
  result_column_names_.reserve(sel.SelectList().size());
  vector<optional<size_t>> result_column_select_index;
  vector<Expr> raw_column_name_expressions;
  result_column_select_index.reserve(sel.SelectList().size());
  raw_column_name_expressions.reserve(sel.SelectList().size());
  const auto push_name = [&](string name, optional<size_t> idx = {},
                             Expr raw = {}) {
    result_column_names_.push_back(std::move(name));
    result_column_select_index.push_back(idx);
    raw_column_name_expressions.push_back(std::move(raw));
  };
  for (size_t select_idx = 0; select_idx < sel.SelectList().size();
       ++select_idx) {
    const NamedExpr& item = sel.SelectList()[select_idx];
    if (auto star = unwrap_source_star(item.expression)) {
      const size_t before = result_column_names_.size();
      for (const SelSrc& src : sel.Sources()) {
        if (src.table.empty() || (!star->schema.empty() &&
                                  !SourceMatchesQualifier(src, star->schema))) {
          continue;
        }
        auto table = ctx.GetTable(src.table);
        if (!table.HasValue()) {
          continue;
        }
        const Schema& s = table.Value()->GetSchema();
        const string rel = SourceEffectiveName(src);
        for (size_t i = 0; i < s.ColumnCount(); ++i) {
          const string& cn = s.GetColumn(i).Name().name;
          const bool excluded =
              item.star_modifiers &&
              rg::any_of(
                  item.star_modifiers->except_columns, [&](const auto& ex) {
                    const size_t dot = ex.find('.');
                    return dot == kNpos
                               ? EqCi(ex, cn)
                               : (EqCi(string_view(ex).substr(0, dot), rel) &&
                                  EqCi(string_view(ex).substr(dot + 1), cn));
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
              : Expr{});
    } else {
      push_name(!item.name.empty() ? item.name : "?");
    }
  }
  const auto declared_cast_type = [&](size_t column) {
    if (result_column_names_.size() != sel.SelectList().size()) {
      return VT::kNull;
    }
    const Expr& expression = sel.SelectList()[column].expression;
    return expression && expression->Type() == TT::kCastExp
               ? expression->AsCastExpression().TargetValueType()
               : VT::kNull;
  };
  const bool has_table_sample = rg::any_of(
      sel.Sources(),
      [](const SelSrc& source) { return source.sample.has_value(); });
  optional<SelStmt> pre_lazy_cte_sel;
  if (sel.HasLimit() && sel.Limit() == 0) {
    const SelSrc* source =
        sel.Sources().size() == 1 ? &sel.Sources().front() : nullptr;
    const bool for_update_ok =
        !for_update ||
        (!sel.Distinct() && sel.GroupBy().empty() && !HasOuterClauses(sel));
    if ((source != nullptr) && !source->table.empty() && !source->sample &&
        !source->join_condition && for_update_ok && !sel.IsGroupAll() &&
        !sel.AsStruct() && !PostRewriteNeedsRelational(sel) &&
        CanBindZeroLimitExpression(sel.WhereClause()) &&
        !AnySelectOrOrderExpr(sel, [](const Expr& e) {
          return !CanBindZeroLimitExpression(e);
        })) {
      const string relation = SourceEffectiveName(*source);
      QueryData query({relation}, sel.WhereClause(), sel.SelectList());
      query.aliases_.emplace(relation, source->table);
      if (auto pt = LookupProtoTypeForTable(database_->CatalogInstanceId(),
                                            source->table)) {
        query.proto_value_table_types_.emplace(relation, *pt);
      }
      for (const auto& term : sel.OrderBy()) {
        query.order_expressions_.push_back(term.expression);
      }
      RETURN_IF_FAIL(query.Rewrite(ctx));
      ASSIGN_OR_RETURN(shared_ptr<Table>, table, ctx.GetTable(source->table));
      Plan input = make_shared<ValuesPlan>(
          table->GetSchema().WithName(relation), vector<Row>{});
      Plan plan = make_shared<EmptyPlan>(make_shared<ProjectionPlan>(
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
      const size_t n = sel.SelectList().size();
      if (result_column_names_.size() == n && result_columns_.size() == n &&
          result_column_types_.size() == n) {
        for (size_t i = 0; i < n; ++i) {
          EnrichColumnFromExpr(sel.SelectList()[i].expression, table.get(),
                               &result_columns_[i], &result_column_types_[i]);
        }
      }
      return wrapped;
    }
  }
  // Rewrite correlated dotted-path FROM sources (e.g.
  // `FROM Table1 t LEFT JOIN t.value.nested_repeated_value nrv`) into UNNEST.
  if (rg::any_of(sel.Sources(), [](const SelSrc& s) {
        return !s.unnest && !s.query && !s.table.empty() &&
               s.table.find('.') != string::npos;
      })) {
    vector<SelSrc> path_srcs = sel.Sources();
    unordered_set<string> seen_rels;
    bool rewrote_path = false;
    for (SelSrc& s : path_srcs) {
      if (!s.unnest && !s.query && !s.table.empty()) {
        if (const size_t dot = s.table.find('.'); dot != string::npos) {
          const string head = s.table.substr(0, dot);
          if (seen_rels.contains(AsciiToLower(head))) {
            const string rest = s.table.substr(dot + 1);
            const size_t dot2 = rest.find('.');
            const string col1 =
                dot2 == string::npos ? rest : rest.substr(0, dot2);
            string_view tail = dot2 == string::npos
                                   ? string_view{}
                                   : string_view(rest).substr(dot2 + 1);
            // If `head` is an earlier UNNEST alias, reference `head.head` and
            // treat `col1` as a field read; otherwise `head.col1` is a table
            // column.
            const bool head_is_unnest =
                rg::any_of(path_srcs, [&](const SelSrc& prev) {
                  return &prev < &s && prev.unnest &&
                         EqCi(prev.alias.empty() ? "unnest" : prev.alias, head);
                });
            Expr cur =
                head_is_unnest
                    ? FunctionCallExp("__get_field_safe",
                                      {ColumnValueExp(CN(head, head)),
                                       ConstantValueExp(Value(string(col1)))})
                    : ColumnValueExp(CN(head, col1));
            while (!tail.empty()) {
              const size_t next = tail.find('.');
              const string_view seg =
                  next == string_view::npos ? tail : tail.substr(0, next);
              if (!seg.empty()) {
                cur = FunctionCallExp(
                    "__get_field_safe",
                    {std::move(cur), ConstantValueExp(Value(string(seg)))});
              }
              if (next == string_view::npos) {
                break;
              }
              tail.remove_prefix(next + 1);
            }
            if (s.alias.empty()) {
              const size_t last = s.table.rfind('.');
              s.alias =
                  last == string::npos ? s.table : s.table.substr(last + 1);
            }
            s.unnest = std::move(cur);
            s.table.clear();
            rewrote_path = true;
          }
        }
      }
      if (!s.alias.empty()) {
        seen_rels.insert(AsciiToLower(s.alias));
      } else if (!s.table.empty()) {
        seen_rels.insert(AsciiToLower(s.table));
      }
    }
    if (rewrote_path) {
      sel.SetSources(std::move(path_srcs));
      clear_plan_cache_candidate();
    }
  }
  {
    vector<SelSrc> unnest_srcs = sel.Sources();
    bool rewrote_left_unnest_on = false;
    for (SelSrc& s : unnest_srcs) {
      if (!s.unnest || s.join_type != JT::kLeft ||
          s.join_condition == nullptr || !s.using_columns.empty() ||
          s.from_nested_join) {
        continue;
      }
      const string u_alias = s.alias.empty() ? "unnest" : s.alias;
      bool refs_unnest = false;
      (void)MapExpression(
          s.join_condition, [](const Expr&) { return true; },
          [&](const Expr& node) {
            if (node->Type() == TT::kColumnValue) {
              const CN& cn = AsCol(node);
              if ((!cn.schema.empty() && EqCi(cn.schema, u_alias)) ||
                  (cn.schema.empty() && (EqCi(cn.name, u_alias) ||
                                         (!s.offset_alias.empty() &&
                                          EqCi(cn.name, s.offset_alias))))) {
                refs_unnest = true;
              }
            }
            return node;
          });
      if (!refs_unnest) {
        s.unnest = CaseExpressionExp({{s.join_condition, s.unnest}},
                                     ConstantValueExp(Value()));
        s.join_condition.reset();
        rewrote_left_unnest_on = true;
      }
    }
    if (rewrote_left_unnest_on) {
      sel.SetSources(std::move(unnest_srcs));
      clear_plan_cache_candidate();
    }
  }
  {
    vector<SelSrc> lat_srcs = sel.Sources();
    bool cleared_uncorr_lat = false;
    unordered_set<string> prev_rels;
    unordered_set<string> prev_cols;
    for (size_t i = 0; i < lat_srcs.size(); ++i) {
      SelSrc& s = lat_srcs[i];
      if (s.is_lateral && s.query && !s.unnest &&
          !rd::StatementContainsVolatileFunction(*s.query)) {
        unordered_set<string> sub_rels;
        unordered_set<string> sub_cols;
        auto collect_sub = [&](const SelStmt& st) -> void {
          for (const auto& [wn, _] : st.WithQueries()) {
            sub_rels.insert(AsciiToLower(wn));
          }
          for (const SelSrc& ss : st.Sources()) {
            if (!ss.alias.empty()) {
              sub_rels.insert(AsciiToLower(ss.alias));
            } else if (!ss.table.empty()) {
              sub_rels.insert(AsciiToLower(ss.table));
            }
            if (!ss.table.empty()) {
              if (auto tbl = ctx.GetTable(ss.table);
                  tbl.HasValue() && tbl.Value()) {
                const Schema& sc = tbl.Value()->GetSchema();
                for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
                  sub_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
                }
              }
            }
            if (ss.unnest) {
              if (!ss.alias.empty()) {
                sub_cols.insert(AsciiToLower(ss.alias));
              }
              if (!ss.offset_alias.empty()) {
                sub_cols.insert(AsciiToLower(ss.offset_alias));
              }
            }
            if (ss.query) {
              for (const NamedExpr& ne : ss.query->SelectList()) {
                if (!ne.name.empty()) {
                  sub_cols.insert(AsciiToLower(ne.name));
                }
              }
            }
          }
        };
        bool correlated = false;
        auto check_stmt = [&](auto&& self_s, const SelStmt& st) -> void {
          collect_sub(st);
          auto check_expr = [&](const Expr& root) {
            if (!root || correlated) {
              return;
            }
            (void)MapExpression(
                root, [](const Expr&) { return true; },
                [&](const Expr& node) -> Expr {
                  if (correlated || !node) {
                    return node;
                  }
                  if (node->Type() == TT::kColumnValue) {
                    const CN& cn = AsCol(node);
                    if (cn.name == "*") {
                      return node;
                    }
                    if (!cn.schema.empty()) {
                      const string low = AsciiToLower(cn.schema);
                      if (prev_rels.contains(low) && !sub_rels.contains(low)) {
                        correlated = true;
                      }
                    } else {
                      const string low = AsciiToLower(cn.name);
                      if (prev_cols.contains(low) && !sub_cols.contains(low)) {
                        correlated = true;
                      }
                    }
                  } else if (node->Type() == TT::kQueryExp &&
                             node->AsQueryExpression().Query()) {
                    self_s(self_s, *node->AsQueryExpression().Query());
                  }
                  return node;
                });
          };
          for (const NamedExpr& ne : st.SelectList()) {
            check_expr(ne.expression);
          }
          check_expr(st.WhereClause());
          check_expr(st.Having());
          check_expr(st.Qualify());
          for (const Expr& g : st.GroupBy()) {
            check_expr(g);
          }
          for (const auto& t : st.OrderBy()) {
            check_expr(t.expression);
          }
          for (const SelSrc& ss : st.Sources()) {
            check_expr(ss.unnest);
            check_expr(ss.join_condition);
            if (ss.query) {
              self_s(self_s, *ss.query);
            }
          }
          for (const auto& br : st.UnionAll()) {
            if (br) {
              self_s(self_s, *br);
            }
          }
        };
        check_stmt(check_stmt, *s.query);
        if (!correlated) {
          s.is_lateral = false;
          cleared_uncorr_lat = true;
        }
      }
      if (!s.alias.empty()) {
        prev_rels.insert(AsciiToLower(s.alias));
      } else if (!s.table.empty()) {
        prev_rels.insert(AsciiToLower(s.table));
      }
      if (!s.table.empty()) {
        if (auto tbl = ctx.GetTable(s.table); tbl.HasValue() && tbl.Value()) {
          const Schema& sc = tbl.Value()->GetSchema();
          for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
            prev_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
          }
        }
      }
      if (s.query) {
        for (const NamedExpr& ne : s.query->SelectList()) {
          if (!ne.name.empty()) {
            prev_cols.insert(AsciiToLower(ne.name));
          }
        }
      }
    }
    if (cleared_uncorr_lat) {
      sel.SetSources(std::move(lat_srcs));
      clear_plan_cache_candidate();
    }
  }
  bool has_unnest = rg::any_of(sel.Sources(), [](const SelSrc& s) {
    return static_cast<bool>(s.unnest);
  });
  const bool has_lateral =
      rg::any_of(sel.Sources(), [](const SelSrc& s) { return s.is_lateral; });
  const bool has_recursive_cte =
      rg::any_of(sel.WithQueries(),
                 [&](const auto& kv) { return sel.IsRecursiveWith(kv.first); });
  bool unnest_join_needs_relational =
      has_unnest && rg::any_of(sel.Sources(), [](const SelSrc& s) {
        if (s.unnest && s.join_type == JT::kLeft &&
            s.join_condition == nullptr && s.using_columns.empty() &&
            !s.from_nested_join) {
          return false;
        }
        return IsOuterJoinType(s.join_type) || s.from_nested_join ||
               !s.using_columns.empty();
      });
  const bool lateral_or_rec_needs_relational =
      (has_lateral || has_recursive_cte) &&
      rg::any_of(sel.Sources(), [](const SelSrc& s) {
        if (s.is_lateral && s.query && !s.from_nested_join &&
            s.using_columns.empty()) {
          return false;
        }
        return IsOuterJoinType(s.join_type) || !s.using_columns.empty() ||
               s.from_nested_join || s.join_condition != nullptr;
      });
  const bool simple_count_star = [&] {
    if (derived_plan_out != nullptr || sel.Sources().size() != 1 ||
        sel.SelectList().empty()) {
      return false;
    }
    const SelSrc& s0 = sel.Sources()[0];
    if (s0.query || s0.unnest || s0.sample || s0.is_lateral ||
        s0.join_type != JT::kCross || s0.join_condition ||
        !s0.using_columns.empty() || s0.from_nested_join ||
        inherited_shared_ctes_.contains(s0.table) ||
        !sel.WithQueries().empty() || !sel.GroupBy().empty() ||
        sel.IsGroupAll() || sel.Having() || sel.Qualify() ||
        !sel.OrderBy().empty() || sel.Distinct() || sel.HasDistinctOn() ||
        sel.HasLimit() || sel.Offset() != 0 || HasSetOps(sel) ||
        rd::HasWindowFunctions(sel)) {
      return false;
    }
    if (sel.WhereClause() && (sel.WhereClause()->Type() != TT::kConstantValue ||
                              !AsConst(sel.WhereClause()).Truthy())) {
      return false;
    }
    auto is_simple_scalar_agg_expr = [](const Expr& e) -> bool {
      if (!e || e->Type() != TT::kAggregateExp) {
        return false;
      }
      const auto& a = AsAgg(e);
      const auto k = a.GetType();
      if (a.HasWhereFilter() || a.NeedsGroupContext() || a.HasInnerGroupBy() ||
          (k != AT::kCount && k != AT::kSum && k != AT::kMin && k != AT::kMax &&
           k != AT::kAvg)) {
        return false;
      }
      return !a.Child() || a.Child()->Type() == TT::kColumnValue ||
             a.Child()->Type() == TT::kConstantValue;
    };
    return rg::all_of(sel.SelectList(), [&](const NamedExpr& i) {
      return is_simple_scalar_agg_expr(i.expression);
    });
  }();
  // Inline small-use non-recursive CTEs before set-operation lowering when all
  // references are plain FROM sources or subqueries in WHERE/HAVING, so they
  // lower directly into the OOC pipeline.
  if (ReadGroupedRoute(force_cascades_grouped_route_) !=
          GroupedRoute::kRelational &&
      !sel.WithQueries().empty() && sel.WithQueries().size() <= 8 &&
      !has_table_sample && !for_update && database_ != nullptr &&
      rg::none_of(sel.WithQueries(), [&](const auto& kv) {
        return sel.IsRecursiveWith(kv.first) || !kv.second ||
               !kv.second->WithQueries().empty() ||
               rd::StatementContainsVolatileFunction(*kv.second);
      })) {
    unordered_set<string> cte_names;
    for (const auto& [name, _] : sel.WithQueries()) {
      cte_names.insert(name);
    }
    auto count_refs_stmt = [&](const auto& self, const SelStmt& st,
                               unordered_map<string, size_t>* counts) -> void {
      for (const SelSrc& s : st.Sources()) {
        if (s.query) {
          self(self, *s.query, counts);
        } else if (!s.table.empty() && cte_names.contains(s.table)) {
          ++(*counts)[s.table];
        }
      }
      auto count_expr = [&](const Expr& root) {
        if (!root) {
          return;
        }
        (void)MapExpression(
            root, [](const Expr&) { return true; },
            [&](const Expr& n) -> Expr {
              if (n && n->Type() == TT::kQueryExp &&
                  n->AsQueryExpression().Query()) {
                self(self, *n->AsQueryExpression().Query(), counts);
              }
              return n;
            });
      };
      count_expr(st.WhereClause());
      count_expr(st.Having());
      if (const auto& tree = st.GetSetOperationTree(); tree && tree->grouped) {
        if (tree->first) {
          self(self, *tree->first, counts);
        }
        for (const auto& br : tree->branches) {
          if (br) {
            self(self, *br, counts);
          }
        }
      } else {
        for (const auto& br : st.UnionAll()) {
          if (br) {
            self(self, *br, counts);
          }
        }
      }
    };
    unordered_map<string, size_t> total_refs;
    count_refs_stmt(count_refs_stmt, sel, &total_refs);
    for (const auto& [_, cte_ptr] : sel.WithQueries()) {
      count_refs_stmt(count_refs_stmt, *cte_ptr, &total_refs);
    }
    const bool has_where_subquery =
        sel.WhereClause() && rd::ContainsQuery(sel.WhereClause());
    const bool outer_has_setops =
        HasSetOps(sel) || rg::any_of(sel.Sources(), [](const SelSrc& s) {
          return s.query && HasSetOps(*s.query);
        });
    const bool any_setop =
        outer_has_setops || rg::any_of(sel.WithQueries(), [](const auto& kv) {
          return kv.second && HasSetOps(*kv.second);
        });
    const bool all_small_refs = rg::all_of(total_refs, [&](const auto& kv) {
      if (inherited_shared_ctes_.contains(kv.first)) {
        return false;
      }
      const auto it = sel.WithQueries().find(kv.first);
      if (it == sel.WithQueries().end() || !it->second) {
        return false;
      }
      const SelStmt& cte = *it->second;
      const bool cte_has_setops = HasSetOps(cte);
      const bool cte_is_grouped_or_agg =
          !cte.GroupBy().empty() || HasAnySelectAggregate(cte) ||
          rg::any_of(cte.Sources(),
                     [](const SelSrc& s) { return s.query != nullptr; });
      if (outer_has_setops) {
        return !cte_has_setops && kv.second <= 4;
      }
      if (cte_is_grouped_or_agg) {
        return kv.second <= (any_setop ? 4U : (has_where_subquery ? 2U : 1U));
      }
      if (cte_has_setops) {
        return kv.second <= 1;
      }
      return has_where_subquery && kv.second <= 2;
    });
    if (all_small_refs) {
      unordered_map<string, shared_ptr<SelStmt>> resolved_with;
      resolved_with.reserve(sel.WithQueries().size());
      for (const auto& [name, ptr] : sel.WithQueries()) {
        resolved_with.emplace(name, make_shared<SelStmt>(*ptr));
      }
      auto inline_stmt =
          [&](const auto& self, SelStmt* target,
              const unordered_map<string, shared_ptr<SelStmt>>& env) -> void {
        const unordered_map<string, shared_ptr<SelStmt>>* active_env = &env;
        unordered_map<string, shared_ptr<SelStmt>> local_env;
        if (!target->WithQueries().empty()) {
          local_env = env;
          bool with_changed = false;
          const vector<string> order = target->WithQueryOrder();
          for (const string& wn : order) {
            const auto it = target->WithQueries().find(wn);
            if (it == target->WithQueries().end() || !it->second) {
              local_env.erase(wn);
              continue;
            }
            if (target->IsRecursiveWith(wn)) {
              local_env.erase(wn);
            }
            auto wcopy = make_shared<SelStmt>(*it->second);
            self(self, wcopy.get(), local_env);
            target->ReplaceWithQuery(wn, std::move(wcopy));
            local_env.erase(wn);
            with_changed = true;
          }
          (void)with_changed;
          active_env = &local_env;
        }
        vector<SelSrc> srcs = target->Sources();
        bool changed = false;
        for (SelSrc& s : srcs) {
          if (s.query) {
            auto qcopy = make_shared<SelStmt>(*s.query);
            self(self, qcopy.get(), *active_env);
            s.query = std::move(qcopy);
            changed = true;
          } else if (!s.table.empty()) {
            if (auto it = active_env->find(s.table);
                it != active_env->end() && it->second) {
              s.query = make_shared<SelStmt>(*it->second);
              if (s.alias.empty()) {
                s.alias = s.table;
              }
              s.table.clear();
              changed = true;
            }
          }
        }
        if (changed) {
          target->SetSources(std::move(srcs));
        }
        auto inline_expr = [&](const Expr& root) -> Expr {
          return MapExpression(
              root, [](const Expr&) { return true; },
              [&](const Expr& n) -> Expr {
                if (!n || n->Type() != TT::kQueryExp) {
                  return n;
                }
                const auto& qe = n->AsQueryExpression();
                if (!qe.Query() || qe.Exists() || qe.Test() ||
                    qe.ArrayResult()) {
                  return n;
                }
                auto sub_copy = make_shared<SelStmt>(*qe.Query());
                self(self, sub_copy.get(), *active_env);
                return QueryExpressionExp(std::move(sub_copy));
              });
        };
        if (target->WhereClause()) {
          target->SetWhereClause(inline_expr(target->WhereClause()));
        }
        if (target->Having()) {
          target->SetHaving(inline_expr(target->Having()));
        }
        auto orig_tree = target->GetSetOperationTree();
        if (!target->UnionAll().empty()) {
          vector<shared_ptr<SelStmt>> new_brs;
          new_brs.reserve(target->UnionAll().size());
          for (const auto& br : target->UnionAll()) {
            if (br) {
              auto bcopy = make_shared<SelStmt>(*br);
              self(self, bcopy.get(), *active_env);
              new_brs.push_back(std::move(bcopy));
            } else {
              new_brs.push_back(nullptr);
            }
          }
          const auto kinds = target->SetOperationKinds();
          const bool udist = target->UnionDistinct();
          const bool ubyname = target->UnionByName();
          vector<SetOperationMatch> matches;
          matches.reserve(new_brs.size());
          for (size_t i = 0; i < new_brs.size(); ++i) {
            matches.push_back(target->MatchFor(i));
          }
          target->ClearUnionAll();
          for (size_t i = 0; i < new_brs.size(); ++i) {
            target->AddSetOperation(
                i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll,
                std::move(new_brs[i]), matches[i]);
          }
          if (udist) {
            target->MarkUnionDistinct(ubyname);
          }
        }
        if (orig_tree) {
          auto tcopy = make_shared<SetOperationTree>(*orig_tree);
          if (tcopy->first) {
            tcopy->first = make_shared<SelStmt>(*tcopy->first);
            self(self, tcopy->first.get(), env);
          }
          for (auto& br : tcopy->branches) {
            if (br) {
              br = make_shared<SelStmt>(*br);
              self(self, br.get(), env);
            }
          }
          target->SetSetOperationTree(std::move(tcopy));
        }
      };
      // Resolve chained non-recursive CTEs bottom-up in topological order.
      unordered_map<string, shared_ptr<SelStmt>> ready_env;
      for (size_t round = 0; round < resolved_with.size(); ++round) {
        bool progressed = false;
        for (auto& [name, ptr] : resolved_with) {
          if (ready_env.contains(name)) {
            continue;
          }
          if (!ready_env.empty()) {
            inline_stmt(inline_stmt, ptr.get(), ready_env);
          }
          unordered_map<string, size_t> inner_refs;
          sr::CountCteReferencesInStatement(*ptr, cte_names, &inner_refs);
          if (rg::all_of(inner_refs,
                         [](const auto& kv) { return kv.second == 0; })) {
            ready_env.emplace(name, ptr);
            progressed = true;
          }
        }
        if (!progressed || ready_env.size() == resolved_with.size()) {
          break;
        }
      }
      if (ready_env.size() == resolved_with.size()) {
        SelStmt cand = sel;
        inline_stmt(inline_stmt, &cand, ready_env);
        unordered_map<string, size_t> remaining_refs;
        sr::CountCteReferencesInStatement(cand, cte_names, &remaining_refs);
        if (rg::all_of(remaining_refs,
                       [](const auto& kv) { return kv.second == 0; })) {
          cand.ClearWithQueries();
          sel = std::move(cand);
          if (sel.WhereClause() && rd::ContainsQuery(sel.WhereClause())) {
            (void)DecorrelateCorrelatedSumComparisons(&sel, ctx);
          }
          clear_plan_cache_candidate();
        }
      }
    }
  }
  const bool sources_setop_safe =
      rg::all_of(sel.Sources(), [](const SelSrc& s) { return !s.is_lateral; });
  (void)MergeCompatibleUnionBranches(&sel, ctx);
  const bool setop_with_ok =
      sel.WithQueries().empty() ||
      (!for_update && !has_table_sample &&
       rg::all_of(sel.WithQueries(), [&](const auto& kv) {
         return static_cast<bool>(kv.second);
       }));
  if (!sel.UnionAll().empty() && setop_with_ok && sources_setop_safe) {
    const auto non_pos = [](const SetOperationMatch& m) {
      return m.by_name || m.corresponding || !m.columns.empty();
    };
    bool has_non_pos = sel.UnionByName();
    for (size_t i = 0; !has_non_pos && i < sel.UnionAll().size(); ++i) {
      has_non_pos = non_pos(sel.MatchFor(i));
    }
    if (!has_non_pos && sel.GetSetOperationTree()) {
      has_non_pos = rg::any_of(sel.GetSetOperationTree()->matches, non_pos);
    }
    if (derived_plan_out != nullptr) {
      if (has_non_pos || sel.WithTies()) {
        return Status::kNotImplemented;
      }
      vector<shared_ptr<SelStmt>> terms;
      optional<SetOperationKind> uniform_kind;
      bool kind_ok = true;
      auto accept_kind = [&](SetOperationKind k) {
        if (sel.UnionDistinct() && k == SetOperationKind::kUnionAll) {
          k = SetOperationKind::kUnion;
        }
        if (k != SetOperationKind::kUnionAll && k != SetOperationKind::kUnion &&
            k != SetOperationKind::kIntersect &&
            k != SetOperationKind::kIntersectAll &&
            k != SetOperationKind::kExcept &&
            k != SetOperationKind::kExceptAll) {
          return false;
        }
        if (!uniform_kind) {
          uniform_kind = k;
          return true;
        }
        return *uniform_kind == k;
      };
      if (const SetOperationTree* tree = sel.GetSetOperationTree().get();
          tree != nullptr && tree->grouped) {
        if (!tree->first) {
          return Status::kNotImplemented;
        }
        terms.push_back(tree->first);
        for (size_t i = 0; i < tree->branches.size(); ++i) {
          const SetOperationKind k = i < tree->kinds.size()
                                         ? tree->kinds[i]
                                         : SetOperationKind::kUnionAll;
          if (!accept_kind(k)) {
            kind_ok = false;
            break;
          }
          terms.push_back(tree->branches[i]);
        }
      } else {
        auto head = make_shared<SelStmt>(sel);
        head->ClearUnionAll();
        head->SetSetOperationTree(nullptr);
        head->SetOrderBy({});
        head->SetLimit(nullopt);
        head->SetOffset(0);
        head->SetWithTies(false);
        terms.push_back(std::move(head));
        const auto& kinds = sel.SetOperationKinds();
        for (size_t i = 0; i < sel.UnionAll().size(); ++i) {
          const SetOperationKind k =
              i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll;
          if (!accept_kind(k)) {
            kind_ok = false;
            break;
          }
          terms.push_back(sel.UnionAll()[i]);
        }
      }
      if (!kind_ok || !uniform_kind || terms.size() < 2) {
        return Status::kNotImplemented;
      }
      vector<Plan> branch_plans;
      branch_plans.reserve(terms.size());
      size_t width = 0;
      for (const auto& t : terms) {
        if (!t) {
          return Status::kNotImplemented;
        }
        auto t_copy = make_unique<SelStmt>(*t);
        if (!sel.WithQueries().empty() && t_copy->WithQueries().empty()) {
          for (const string& wn : sel.WithQueryOrder()) {
            if (auto wit = sel.WithQueries().find(wn);
                wit != sel.WithQueries().end() && wit->second) {
              t_copy->AddWithQuery(wn, wit->second);
            }
          }
          for (const auto& [wn, body] : sel.WithQueries()) {
            if (body && !t_copy->WithQueries().contains(wn)) {
              t_copy->AddWithQuery(wn, body);
            }
          }
        }
        if (!branch_plans.empty() && !t_copy->SelectList().empty()) {
          vector<NamedExpr> t_sel = t_copy->SelectList();
          bool stripped_null_cast = false;
          for (size_t c = 0; c < t_sel.size(); ++c) {
            const Expr& e = t_sel[c].expression;
            if (e && e->Type() == TT::kCastExp &&
                e->AsCastExpression().Child() &&
                e->AsCastExpression().Child()->Type() == TT::kConstantValue &&
                AsConst(e->AsCastExpression().Child()).IsNull() &&
                c < branch_plans[0]->GetSchema().ColumnCount() &&
                branch_plans[0]->GetSchema().GetColumn(c).Type() ==
                    VT::kVarChar &&
                e->AsCastExpression().TargetValueType() == VT::kBytes) {
              t_sel[c].expression = ConstantValueExp(Value());
              stripped_null_cast = true;
            }
          }
          if (stripped_null_cast) {
            t_copy->SetSelectList(std::move(t_sel));
          }
        }
        Plan bp;
        StatusOr<Executor> st = ExecuteSelectImpl(ctx, std::move(t_copy), &bp);
        if (!st.HasValue() || !bp) {
          return Status::kNotImplemented;
        }
        if (width == 0) {
          width = bp->GetSchema().ColumnCount();
        } else if (bp->GetSchema().ColumnCount() != width) {
          return Status::kNotImplemented;
        }
        branch_plans.push_back(std::move(bp));
      }
      Plan set_plan =
          make_shared<SetOperationPlan>(std::move(branch_plans), *uniform_kind);
      if (!sel.OrderBy().empty()) {
        const Schema& sc = set_plan->GetSchema();
        vector<SortKey> skeys;
        skeys.reserve(sel.OrderBy().size());
        for (const auto& term : sel.OrderBy()) {
          Expr oe = term.expression;
          if (!oe) {
            return Status::kNotImplemented;
          }
          if (!term.ordinal_resolved) {
            if (auto po = ParseOrderByOrdinal(oe); po && po->ordinal >= 1) {
              if (!po->InRange(sc.ColumnCount())) {
                return StatusError(SC::kInvalidArgument,
                                   "ORDER BY ordinal out of range");
              }
              oe = po->Apply(ColumnValueExp(sc.GetColumn(po->Index()).Name()),
                             oe);
            }
          }
          skeys.push_back(SortKey{.expression = std::move(oe),
                                  .ascending = term.ascending,
                                  .nulls_first = term.nulls_first});
        }
        set_plan = make_shared<SortPlan>(std::move(set_plan), std::move(skeys));
      }
      if (sel.HasLimit() && sel.Limit() == 0) {
        set_plan = make_shared<EmptyPlan>(std::move(set_plan));
      } else if (sel.HasLimit() || sel.Offset() != 0) {
        set_plan = make_shared<LimitPlan>(std::move(set_plan),
                                          sel.HasLimit() ? sel.Limit() : 0,
                                          sel.Offset());
      }
      *derived_plan_out = std::move(set_plan);
      return Executor{};
    }
    if (has_non_pos) {
      return ExecuteSetOperation(sel, ctx);
    }
    return ExecuteSetOperation(sel, ctx);
  }
  // Lift uncorrelated scalar-aggregate subqueries in WHERE or HAVING
  // (guaranteed to produce exactly 1 row) to a derived CROSS JOIN so Cascades
  // + OOC pipeline execute them directly.
  if (ReadGroupedRoute(force_cascades_grouped_route_) !=
          GroupedRoute::kRelational &&
      sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && database_ != nullptr &&
      (sel.WhereClause() || (sel.Having() && !sel.GroupBy().empty())) &&
      !sel.Sources().empty() &&
      rg::all_of(sel.Sources(),
                 [](const SelSrc& s) {
                   return !s.unnest && !s.is_lateral &&
                          (s.join_type == JT::kCross ||
                           s.join_type == JT::kInner);
                 }) &&
      rg::none_of(sel.SelectList(), [](const NamedExpr& i) {
        return i.expression && IsStarColumn(UnwrapValueTableStar(i.expression));
      })) {
    vector<SelSrc> scalar_sources;
    bool rewrote_scalar = false;
    auto lift_scalar_in = [&](const Expr& root, bool wrap_min) -> Expr {
      return MapExpression(
          root, [](const Expr& n) { return !n || n->Type() != TT::kQueryExp; },
          [&](const Expr& n) -> Expr {
            if (!n || n->Type() != TT::kQueryExp) {
              return n;
            }
            const auto& qe = n->AsQueryExpression();
            if (qe.Exists() || qe.Test() || qe.ArrayResult() || !qe.Query()) {
              return n;
            }
            const SelStmt* sub = qe.Query().get();
            if (sub->AsStruct() || !sub->WithQueries().empty() ||
                HasSetOps(*sub) || !sub->GroupBy().empty() || sub->Having() ||
                sub->Qualify() || sub->HasLimit() || sub->Offset() != 0 ||
                sub->Distinct() || sub->HasDistinctOn() ||
                sub->SelectList().size() != 1 || !HasAnySelectAggregate(*sub) ||
                rd::HasWindowFunctions(*sub) || sub->Sources().empty()) {
              return n;
            }
            const NamedExpr& sub_out = sub->SelectList()[0];
            if (!sub_out.expression || sub_out.star_modifiers != nullptr) {
              return n;
            }
            // Verify `sub` is uncorrelated (all columns resolve inside `sub`).
            vector<std::pair<string, Schema>> sub_schemas;
            for (const SelSrc& ss : sub->Sources()) {
              if (ss.unnest || ss.is_lateral) {
                return n;
              }
              if (ss.query) {
                if (ss.query->Sources().empty() || HasSetOps(*ss.query)) {
                  return n;
                }
                vector<Column> dcols;
                for (const NamedExpr& item : ss.query->SelectList()) {
                  string cn = item.name;
                  if (cn.empty() && item.expression &&
                      item.expression->Type() == TT::kColumnValue) {
                    cn = AsCol(item.expression).name;
                  }
                  if (cn.empty()) {
                    return n;
                  }
                  dcols.emplace_back(cn, VT::kNull);
                }
                sub_schemas.emplace_back(ss.alias, Schema(ss.alias, dcols));
              } else if (!ss.table.empty()) {
                auto tbl = ctx.GetTable(ss.table);
                if (!tbl.HasValue() || !tbl.Value()) {
                  return n;
                }
                const string eff = ss.alias.empty() ? ss.table : ss.alias;
                sub_schemas.emplace_back(eff, tbl.Value()->GetSchema());
              } else {
                return n;
              }
            }
            const auto col_in_sub = [&](const CN& c) {
              if (c.name == "*") {
                return true;
              }
              return rg::any_of(sub_schemas, [&](const auto& kv) {
                if (!c.schema.empty() && !EqCi(c.schema, kv.first)) {
                  return false;
                }
                return kv.second.Offset(CN("", c.name)) >= 0;
              });
            };
            const auto expr_uncorr = [&](const Expr& e) {
              return !e || (!rd::ContainsQuery(e) &&
                            rg::all_of(e->TouchedColumns(), col_in_sub));
            };
            if (!expr_uncorr(sub->WhereClause()) ||
                !expr_uncorr(sub_out.expression)) {
              return n;
            }
            const string alias =
                "__tinylamb_scalar_" + to_string(scalar_sources.size());
            const string col_alias = "__sc_v";
            auto sub_copy = make_shared<SelStmt>(*sub);
            vector<NamedExpr> sub_sel = sub_copy->SelectList();
            sub_sel[0].name = col_alias;
            sub_copy->SetSelectList(std::move(sub_sel));
            SelSrc ds;
            ds.query = std::move(sub_copy);
            ds.alias = alias;
            ds.join_type = JT::kCross;
            scalar_sources.push_back(std::move(ds));
            rewrote_scalar = true;
            Expr col_ref = ColumnValueExp(CN(alias, col_alias));
            return wrap_min ? AggregateExpressionExp(AggregationType::kMin,
                                                     std::move(col_ref))
                            : col_ref;
          });
    };
    if (sel.WhereClause()) {
      Expr new_where = lift_scalar_in(sel.WhereClause(), /*wrap_min=*/false);
      if (rewrote_scalar) {
        sel.SetWhereClause(std::move(new_where));
      }
    }
    if (sel.Having() && !sel.GroupBy().empty()) {
      const bool prev = rewrote_scalar;
      rewrote_scalar = false;
      Expr new_having = lift_scalar_in(sel.Having(), /*wrap_min=*/true);
      if (rewrote_scalar) {
        sel.SetHaving(std::move(new_having));
      }
      rewrote_scalar = prev || rewrote_scalar;
    }
    if (rewrote_scalar) {
      vector<SelSrc> new_sources = sel.Sources();
      for (SelSrc& ds : scalar_sources) {
        new_sources.push_back(std::move(ds));
      }
      sel.SetSources(std::move(new_sources));
      clear_plan_cache_candidate();
    }
  }
  // Split SELECT <agg + window-over-agg> FROM ... GROUP BY ... into an outer
  // pure-Window query over a pure-Grouped derived table so both stages run on
  // the 16-thread OOC pipeline (GroupAgg -> OocWindowSink).
  auto expr_has_window = [](const auto& self, const Expr& e) -> bool {
    if (!e) {
      return false;
    }
    if (e->Type() == TT::kWindowFunctionExp) {
      return true;
    }
    return rg::any_of(ExpressionChildren(e),
                      [&](const Expr& c) { return self(self, c); });
  };
  if (ReadGroupedRoute(force_cascades_grouped_route_) !=
          GroupedRoute::kRelational &&
      sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && !sel.GroupBy().empty() && rd::HasWindowFunctions(sel) &&
      !sel.Qualify() && !sel.HasDistinctOn() && !sel.AsStruct() &&
      !sel.IsGroupByAll() && !sel.Distinct() && !sel.Sources().empty() &&
      (!sel.Having() || !expr_has_window(expr_has_window, sel.Having())) &&
      rg::none_of(sel.SelectList(), [](const NamedExpr& i) {
        return !i.expression || i.star_modifiers != nullptr ||
               IsStarColumn(UnwrapValueTableStar(i.expression));
      })) {
    const string wg_alias = "__tinylamb_wg";
    vector<NamedExpr> inner_select;
    unordered_map<string, string> expr_to_col;
    bool split_ok = true;
    auto register_inner = [&](const Expr& e, const string& prefix) -> string {
      const string key = e->ToString();
      if (auto it = expr_to_col.find(key); it != expr_to_col.end()) {
        return it->second;
      }
      const string cname = prefix + to_string(inner_select.size());
      expr_to_col.emplace(key, cname);
      inner_select.push_back(NamedExpr{cname, e});
      return cname;
    };
    for (const Expr& g : sel.GroupBy()) {
      if (!g || expr_has_window(expr_has_window, g) || rd::ContainsQuery(g)) {
        split_ok = false;
        break;
      }
      register_inner(g, "__wg_k");
    }
    auto rewrite_outer = [&](const auto& self, const Expr& e) -> Expr {
      if (!e || !split_ok) {
        return e;
      }
      if (auto it = expr_to_col.find(e->ToString()); it != expr_to_col.end()) {
        return ColumnValueExp(CN(wg_alias, it->second));
      }
      if (e->Type() == TT::kAggregateExp) {
        if (expr_has_window(expr_has_window, e) || rd::ContainsQuery(e)) {
          split_ok = false;
          return e;
        }
        return ColumnValueExp(CN(wg_alias, register_inner(e, "__wg_a")));
      }
      if (e->Type() == TT::kColumnValue) {
        split_ok = false;
        return e;
      }
      if (e->Type() == TT::kQueryExp) {
        split_ok = false;
        return e;
      }
      vector<Expr> kids = ExpressionChildren(e);
      bool changed = false;
      for (Expr& c : kids) {
        Expr nc = self(self, c);
        if (nc != c) {
          changed = true;
          c = std::move(nc);
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    if (split_ok) {
      vector<NamedExpr> outer_sel;
      outer_sel.reserve(sel.SelectList().size());
      unordered_map<string, string> select_alias_map;
      for (const NamedExpr& item : sel.SelectList()) {
        Expr re = rewrite_outer(rewrite_outer, item.expression);
        if (!split_ok) {
          break;
        }
        string out_name = item.name;
        if (out_name.empty() && item.expression->Type() == TT::kColumnValue) {
          out_name = AsCol(item.expression).name;
        }
        if (!out_name.empty()) {
          select_alias_map.emplace(AsciiToLower(out_name), out_name);
        }
        outer_sel.push_back(NamedExpr{out_name, std::move(re)});
      }
      auto outer_ord = sel.OrderBy();
      if (split_ok) {
        for (auto& ob : outer_ord) {
          if (ob.expression && ob.expression->Type() == TT::kColumnValue &&
              AsCol(ob.expression).schema.empty() &&
              select_alias_map.contains(
                  AsciiToLower(AsCol(ob.expression).name))) {
            continue;
          }
          ob.expression = rewrite_outer(rewrite_outer, ob.expression);
          if (!split_ok) {
            break;
          }
        }
      }
      if (split_ok && !inner_select.empty()) {
        auto inner = make_shared<SelStmt>(sel);
        if (inner->Having()) {
          unordered_map<string, Expr> orig_select_aliases;
          for (const NamedExpr& ne : sel.SelectList()) {
            if (!ne.name.empty() && ne.expression &&
                !ExpressionContainsWindow(ne.expression)) {
              orig_select_aliases.emplace(AsciiToLower(ne.name), ne.expression);
            }
          }
          if (!orig_select_aliases.empty()) {
            auto expand_having_alias = [&](auto&& self, const Expr& e) -> Expr {
              if (!e || e->Type() == TT::kQueryExp) {
                return e;
              }
              if (e->Type() == TT::kColumnValue && AsCol(e).schema.empty() &&
                  AsCol(e).name != "*") {
                if (auto it =
                        orig_select_aliases.find(AsciiToLower(AsCol(e).name));
                    it != orig_select_aliases.end()) {
                  return it->second;
                }
              }
              vector<Expr> kids = ExpressionChildren(e);
              bool ch = false;
              for (Expr& k : kids) {
                Expr nk = self(self, k);
                if (nk != k) {
                  k = std::move(nk);
                  ch = true;
                }
              }
              return ch ? WithExpressionChildren(e, std::move(kids)) : e;
            };
            inner->SetHaving(
                expand_having_alias(expand_having_alias, inner->Having()));
          }
        }
        inner->SetSelectList(std::move(inner_select));
        inner->SetOrderBy({});
        inner->SetLimit(nullopt);
        inner->SetOffset(0);
        inner->SetWithTies(false);
        SelSrc ds;
        ds.query = std::move(inner);
        ds.alias = wg_alias;
        ds.join_type = JT::kCross;
        sel.SetSources({std::move(ds)});
        sel.SetWhereClause(nullptr);
        sel.SetGroupBy({});
        sel.SetHaving(nullptr);
        sel.SetSelectList(std::move(outer_sel));
        sel.SetOrderBy(std::move(outer_ord));
        clear_plan_cache_candidate();
      }
    }
  }
  if (ReadGroupedRoute(force_cascades_grouped_route_) !=
          GroupedRoute::kRelational &&
      sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && database_ != nullptr && sel.WhereClause() &&
      !sel.Sources().empty() &&
      rg::all_of(sel.Sources(),
                 [](const SelSrc& s) {
                   return !s.unnest && !s.is_lateral &&
                          (s.join_type == JT::kCross ||
                           s.join_type == JT::kInner);
                 }) &&
      rg::none_of(sel.SelectList(), [](const NamedExpr& i) {
        return i.expression && IsStarColumn(UnwrapValueTableStar(i.expression));
      })) {
    vector<Expr> conjs = SplitConjuncts(sel.WhereClause());
    vector<SelSrc> added_sources;
    bool rewrote_in = false;
    for (Expr& conj : conjs) {
      if (!conj || conj->Type() != TT::kQueryExp) {
        continue;
      }
      const auto& qe = conj->AsQueryExpression();
      if (qe.Exists() || qe.Negated() ||
          (qe.Mode() != QuantifierMode::kIn &&
           (qe.Mode() != QuantifierMode::kAny || qe.Op() != BO::kEquals)) ||
          !qe.Test() || rd::ContainsQuery(qe.Test()) ||
          rd::ContainsAggregate(qe.Test())) {
        continue;
      }
      const SelStmt* sub = qe.Query().get();
      if (sub == nullptr || !sub->WithQueries().empty() || HasSetOps(*sub) ||
          sub->Qualify() || sub->HasLimit() || sub->Offset() != 0 ||
          sub->HasDistinctOn() || sub->SelectList().size() != 1 ||
          sub->Sources().empty()) {
        continue;
      }
      const NamedExpr& sub_out = sub->SelectList()[0];
      if (!sub_out.expression || sub_out.star_modifiers != nullptr) {
        continue;
      }
      const bool unique_out =
          sub->Distinct() ||
          (sub->GroupBy().size() == 1 && sub->GroupBy()[0] &&
           sub_out.expression->ToString() == sub->GroupBy()[0]->ToString());
      const bool add_distinct = !unique_out && sub->GroupBy().empty() &&
                                !sub->Having() &&
                                !rd::ContainsAggregate(sub_out.expression);
      if (!unique_out && !add_distinct) {
        continue;
      }
      string out_col = sub_out.name;
      if (out_col.empty() && sub_out.expression->Type() == TT::kColumnValue) {
        out_col = AsCol(sub_out.expression).name;
      }
      if (out_col.empty()) {
        continue;
      }
      vector<std::pair<string, shared_ptr<Table>>> sub_tables;
      vector<std::pair<string, vector<string>>> sub_derived;
      bool sub_plain = true;
      for (const SelSrc& ss : sub->Sources()) {
        if (ss.unnest || ss.is_lateral) {
          sub_plain = false;
          break;
        }
        if (ss.query) {
          if (ss.alias.empty() || !ss.query->WithQueries().empty() ||
              HasSetOps(*ss.query) ||
              rd::ContainsQuery(ss.query->WhereClause()) ||
              rd::ContainsQuery(ss.query->Having())) {
            sub_plain = false;
            break;
          }
          vector<string> dcols;
          for (const NamedExpr& ne : ss.query->SelectList()) {
            if (!ne.expression || IsStarColumn(ne.expression) ||
                rd::ContainsQuery(ne.expression)) {
              sub_plain = false;
              break;
            }
            string cn = ne.name;
            if (cn.empty() && ne.expression->Type() == TT::kColumnValue) {
              cn = AsCol(ne.expression).name;
            }
            if (cn.empty()) {
              sub_plain = false;
              break;
            }
            dcols.push_back(std::move(cn));
          }
          if (!sub_plain) {
            break;
          }
          // Ensure derived query itself only references its own base tables.
          vector<std::pair<string, shared_ptr<Table>>> d_tables;
          for (const SelSrc& ds : ss.query->Sources()) {
            if (ds.query || ds.unnest || ds.is_lateral || ds.table.empty()) {
              sub_plain = false;
              break;
            }
            auto dt = ctx.GetTable(ds.table);
            if (!dt.HasValue() || !dt.Value()) {
              sub_plain = false;
              break;
            }
            d_tables.emplace_back(ds.alias.empty() ? ds.table : ds.alias,
                                  dt.MoveValue());
          }
          if (!sub_plain) {
            break;
          }
          auto d_col_ok = [&](const CN& c) {
            if (c.name == "*") {
              return true;
            }
            return rg::any_of(d_tables, [&](const auto& kv) {
              return (c.schema.empty() || EqCi(c.schema, kv.first)) &&
                     kv.second->GetSchema().Offset(CN("", c.name)) >= 0;
            });
          };
          auto d_expr_ok = [&](const Expr& e) {
            return !e || rg::all_of(e->TouchedColumns(), d_col_ok);
          };
          if (!d_expr_ok(ss.query->WhereClause()) ||
              !d_expr_ok(ss.query->Having()) ||
              !rg::all_of(ss.query->GroupBy(), d_expr_ok) ||
              !rg::all_of(ss.query->SelectList(), [&](const NamedExpr& ne) {
                return d_expr_ok(ne.expression);
              })) {
            sub_plain = false;
            break;
          }
          sub_derived.emplace_back(ss.alias, std::move(dcols));
          continue;
        }
        if (ss.table.empty()) {
          sub_plain = false;
          break;
        }
        auto tbl = ctx.GetTable(ss.table);
        if (!tbl.HasValue() || !tbl.Value()) {
          sub_plain = false;
          break;
        }
        const string eff = ss.alias.empty() ? ss.table : ss.alias;
        sub_tables.emplace_back(eff, tbl.MoveValue());
      }
      if (!sub_plain) {
        continue;
      }
      const auto col_in_sub = [&](const CN& c) {
        if (c.name == "*") {
          return true;
        }
        if (rg::any_of(sub_tables, [&](const auto& kv) {
              if (!c.schema.empty() && !EqCi(c.schema, kv.first)) {
                return false;
              }
              return kv.second->GetSchema().Offset(CN("", c.name)) >= 0;
            })) {
          return true;
        }
        return rg::any_of(sub_derived, [&](const auto& kv) {
          if (!c.schema.empty() && !EqCi(c.schema, kv.first)) {
            return false;
          }
          return rg::any_of(
              kv.second, [&](const string& col) { return EqCi(col, c.name); });
        });
      };
      const auto expr_uncorrelated = [&](const Expr& e) {
        if (!e) {
          return true;
        }
        if (rd::ContainsQuery(e)) {
          return false;
        }
        return rg::all_of(e->TouchedColumns(), col_in_sub);
      };
      if (!expr_uncorrelated(sub->WhereClause()) ||
          !expr_uncorrelated(sub->Having()) ||
          !expr_uncorrelated(sub_out.expression) ||
          !rg::all_of(sub->GroupBy(), expr_uncorrelated)) {
        continue;
      }
      // Require matching column ValueTypes for hash-join equality semantics
      // (mixed INT64 vs DOUBLE `IN` relies on promotion in the relational
      // path).
      if (qe.Test()->Type() == TT::kColumnValue &&
          sub_out.expression->Type() == TT::kColumnValue) {
        const CN& tc = AsCol(qe.Test());
        const CN& ic = AsCol(sub_out.expression);
        VT tt = VT::kNull;
        for (const SelSrc& os : sel.Sources()) {
          if (os.table.empty()) {
            continue;
          }
          if (!tc.schema.empty() && !SourceMatchesQualifier(os, tc.schema)) {
            continue;
          }
          if (auto ot = ctx.GetTable(os.table); ot.HasValue() && ot.Value()) {
            const int off = ot.Value()->GetSchema().Offset(CN("", tc.name));
            if (off >= 0) {
              tt = ot.Value()
                       ->GetSchema()
                       .GetColumn(static_cast<size_t>(off))
                       .Type();
              break;
            }
          }
        }
        VT it = VT::kNull;
        for (const auto& [eff, stbl] : sub_tables) {
          if (!ic.schema.empty() && !EqCi(ic.schema, eff)) {
            continue;
          }
          const int off = stbl->GetSchema().Offset(CN("", ic.name));
          if (off >= 0) {
            it = stbl->GetSchema().GetColumn(static_cast<size_t>(off)).Type();
            break;
          }
        }
        if (tt != VT::kNull && it != VT::kNull && tt != it) {
          continue;
        }
      }
      const string alias =
          "__tinylamb_in_sub_" + to_string(added_sources.size());
      const string out_alias = "__in_k";
      auto sub_copy = make_shared<SelStmt>(*sub);
      if (add_distinct) {
        sub_copy->SetDistinct(true);
      }
      vector<NamedExpr> sub_sel = sub_copy->SelectList();
      sub_sel[0].name = out_alias;
      sub_copy->SetSelectList(std::move(sub_sel));
      SelSrc derived_src;
      derived_src.query = std::move(sub_copy);
      derived_src.alias = alias;
      derived_src.join_type = JT::kCross;
      added_sources.push_back(std::move(derived_src));
      conj = BinaryExpressionExp(qe.Test(), BO::kEquals,
                                 ColumnValueExp(CN(alias, out_alias)));
      rewrote_in = true;
    }
    if (rewrote_in) {
      vector<SelSrc> new_sources = sel.Sources();
      for (SelSrc& ds : added_sources) {
        new_sources.push_back(std::move(ds));
      }
      sel.SetSources(std::move(new_sources));
      Expr combined = conjs[0];
      for (size_t i = 1; i < conjs.size(); ++i) {
        combined = BinaryExpressionExp(std::move(combined), BO::kAnd, conjs[i]);
      }
      sel.SetWhereClause(std::move(combined));
      clear_plan_cache_candidate();
    }
  }
  // General Yan-Larson count-scaled eager aggregation pushdown:
  // For `SELECT <A_keys>, SUM/MIN/MAX/COUNT(...) FROM A INNER JOIN B ON a.k =
  // b.k
  //      WHERE ... GROUP BY <A_keys>` where `b.k` is non-unique (not
  //      PK/UNIQUE),
  // pre-aggregate `B` by `b.k` into `(k, COUNT(*) AS __eag_cnt, ...)` before
  // the join so many-to-many joins collapse to N:1 (e.g. 24M rows -> 200K
  // rows).
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && !sel.GroupBy().empty() && !sel.Having() &&
      !sel.Qualify() && !rd::HasWindowFunctions(sel) && !sel.Distinct() &&
      !sel.HasDistinctOn() && sel.Sources().size() == 2 &&
      database_ != nullptr) {
    const SelSrc& s0 = sel.Sources()[0];
    const SelSrc& s1 = sel.Sources()[1];
    const bool plain0 = !s0.query && !s0.unnest && !s0.is_lateral &&
                        !s0.sample && s0.using_columns.empty() &&
                        !s0.from_nested_join && !s0.table.empty();
    const bool plain1 =
        !s1.query && !s1.unnest && !s1.is_lateral && !s1.sample &&
        s1.using_columns.empty() && !s1.from_nested_join && !s1.table.empty() &&
        (s1.join_type == JT::kInner || s1.join_type == JT::kCross);
    if (plain0 && plain1 && !rd::ContainsQuery(sel.WhereClause()) &&
        !rd::ContainsQuery(s1.join_condition)) {
      auto t0_or = ctx.GetTable(s0.table);
      auto t1_or = ctx.GetTable(s1.table);
      const string eff0 = s0.alias.empty() ? s0.table : s0.alias;
      const string eff1 = s1.alias.empty() ? s1.table : s1.alias;
      if (t0_or.HasValue() && t0_or.Value() && t1_or.HasValue() &&
          t1_or.Value() && !EqCi(eff0, eff1)) {
        const Schema& sc0 = t0_or.Value()->GetSchema();
        const Schema& sc1 = t1_or.Value()->GetSchema();
        auto resolve_side = [&](const CN& c) -> int {
          const bool m0 = (c.schema.empty() || EqCi(c.schema, eff0) ||
                           EqCi(c.schema, s0.table)) &&
                          sc0.Offset(CN("", c.name)) >= 0;
          const bool m1 = (c.schema.empty() || EqCi(c.schema, eff1) ||
                           EqCi(c.schema, s1.table)) &&
                          sc1.Offset(CN("", c.name)) >= 0;
          if (m0 && !m1) {
            return 0;
          }
          if (m1 && !m0) {
            return 1;
          }
          return -1;
        };
        auto expr_side_mask = [&](const Expr& e) -> int {
          if (!e) {
            return 0;
          }
          int mask = 0;
          for (const CN& c : e->TouchedColumns()) {
            if (c.name == "*") {
              continue;
            }
            const int s = resolve_side(c);
            if (s < 0) {
              return -1;
            }
            mask |= (1 << s);
          }
          return mask;
        };
        vector<Expr> conjs;
        auto split_and = [&](auto&& self, const Expr& e) -> void {
          if (!e) {
            return;
          }
          if (e->Type() == TT::kBinaryExp &&
              e->AsBinaryExpression().Op() == BO::kAnd) {
            self(self, e->AsBinaryExpression().Left());
            self(self, e->AsBinaryExpression().Right());
            return;
          }
          conjs.push_back(e);
        };
        split_and(split_and, sel.WhereClause());
        split_and(split_and, s1.join_condition);
        vector<Expr> local_preds[2];
        optional<pair<CN, CN>> equi_key;  // (col on side 0, col on side 1)
        bool preds_ok = true;
        for (const Expr& c : conjs) {
          const int m = expr_side_mask(c);
          if (m < 0) {
            preds_ok = false;
            break;
          }
          if (m == 1) {
            local_preds[0].push_back(c);
          } else if (m == 2) {
            local_preds[1].push_back(c);
          } else if (m == 3) {
            if (equi_key.has_value() || c->Type() != TT::kBinaryExp ||
                c->AsBinaryExpression().Op() != BO::kEquals ||
                !IsCol(c->AsBinaryExpression().Left()) ||
                !IsCol(c->AsBinaryExpression().Right())) {
              preds_ok = false;
              break;
            }
            const CN& lc = AsCol(c->AsBinaryExpression().Left());
            const CN& rc = AsCol(c->AsBinaryExpression().Right());
            const int ls = resolve_side(lc);
            const int rs = resolve_side(rc);
            if ((ls == 0 && rs == 1) || (ls == 1 && rs == 0)) {
              equi_key =
                  (ls == 0) ? std::make_pair(lc, rc) : std::make_pair(rc, lc);
            } else {
              preds_ok = false;
              break;
            }
          }
        }
        int gb_mask = 0;
        for (const Expr& g : sel.GroupBy()) {
          const int m = expr_side_mask(g);
          if (m <= 0) {
            gb_mask = -1;
            break;
          }
          gb_mask |= m;
        }
        // Only push onto a side `b_side` that has ZERO columns in GROUP BY.
        int b_side = -1;
        if (preds_ok && equi_key.has_value() &&
            (gb_mask == 1 || gb_mask == 2)) {
          b_side = (gb_mask == 1) ? 1 : 0;
        }
        if (b_side >= 0) {
          const int a_side = 1 - b_side;
          const SelSrc& b_src = (b_side == 0) ? s0 : s1;
          const Schema& b_sc = (b_side == 0) ? sc0 : sc1;
          const Schema& a_sc = (a_side == 0) ? sc0 : sc1;
          const string& b_eff = (b_side == 0) ? eff0 : eff1;
          const CN& b_key = (b_side == 0) ? equi_key->first : equi_key->second;
          const CN& a_key = (a_side == 0) ? equi_key->first : equi_key->second;
          const int b_koff = b_sc.Offset(CN("", b_key.name));
          const int a_koff = a_sc.Offset(CN("", a_key.name));
          bool key_ok = (b_koff >= 0 && a_koff >= 0);
          if (key_ok) {
            const Column& b_col = b_sc.GetColumn(static_cast<size_t>(b_koff));
            const Column& a_col = a_sc.GetColumn(static_cast<size_t>(a_koff));
            const auto ct = b_col.GetConstraint().ctype;
            if (ct == Constraint::kPrimaryKey || ct == Constraint::kUnique ||
                b_col.Type() != a_col.Type() ||
                b_col.IsUnsigned() != a_col.IsUnsigned()) {
              key_ok = false;
            }
            if (key_ok) {
              if (auto st_or = ctx.GetStats(b_src.table);
                  st_or.HasValue() && st_or.Value() &&
                  st_or.Value()->Rows() > 0 &&
                  static_cast<size_t>(b_koff) < st_or.Value()->Columns()) {
                const auto rows = st_or.Value()->Rows();
                const auto ndv = st_or.Value()
                                     ->Column(static_cast<size_t>(b_koff))
                                     .Distinct();
                if (ndv > 0 && rows < ndv * 2) {
                  key_ok = false;
                }
              }
            }
          }
          // Check ORDER BY doesn't reference B columns directly.
          for (const auto& ob : sel.OrderBy()) {
            if (ob.expression &&
                expr_side_mask(ob.expression) == (1 << b_side)) {
              key_ok = false;
              break;
            }
          }
          if (key_ok) {
            vector<NamedExpr> b_sub_sel;
            b_sub_sel.emplace_back(b_key.name,
                                   ColumnValueExp(CN(b_eff, b_key.name)));
            b_sub_sel.emplace_back(
                "__eag_cnt",
                AggregateExpressionExp(AggregationType::kCount,
                                       ColumnValueExp(CN("", "*"))));
            vector<NamedExpr> new_outer_sel;
            new_outer_sel.reserve(sel.SelectList().size());
            bool items_ok = true;
            for (const NamedExpr& item : sel.SelectList()) {
              const Expr& e = item.expression;
              if (!e || rd::ContainsQuery(e)) {
                items_ok = false;
                break;
              }
              if (e->Type() == TT::kAggregateExp) {
                const auto& agg = AsAgg(e);
                if (agg.Distinct() || agg.HasWhereFilter() ||
                    agg.NeedsGroupContext() || agg.HasInnerGroupBy()) {
                  items_ok = false;
                  break;
                }
                const auto at = agg.GetType();
                if (at == AggregationType::kCount &&
                    (!agg.Child() || IsStarColumn(agg.Child()))) {
                  new_outer_sel.emplace_back(
                      item.name, AggregateExpressionExp(
                                     AggregationType::kSum,
                                     ColumnValueExp(CN(b_eff, "__eag_cnt"))));
                  continue;
                }
                if (!agg.Child() || !IsCol(agg.Child())) {
                  items_ok = false;
                  break;
                }
                const CN& cc = AsCol(agg.Child());
                const int cs = resolve_side(cc);
                if (cs == a_side) {
                  if (at == AggregationType::kSum) {
                    const int coff = a_sc.Offset(CN("", cc.name));
                    if (coff < 0 || a_sc.GetColumn(static_cast<size_t>(coff))
                                        .IsUnsigned()) {
                      items_ok = false;
                      break;
                    }
                    Expr scaled = BinaryExpressionExp(
                        agg.Child(), BO::kMultiply,
                        ColumnValueExp(CN(b_eff, "__eag_cnt")));
                    new_outer_sel.emplace_back(
                        item.name, AggregateExpressionExp(AggregationType::kSum,
                                                          std::move(scaled)));
                  } else if (at == AggregationType::kMin ||
                             at == AggregationType::kMax) {
                    new_outer_sel.push_back(item);
                  } else {
                    items_ok = false;
                    break;
                  }
                } else if (cs == b_side) {
                  bool b_sum_ok = true;
                  if (at == AggregationType::kSum) {
                    const int bcoff = b_sc.Offset(CN("", cc.name));
                    if (bcoff < 0 ||
                        b_sc.GetColumn(static_cast<size_t>(bcoff)).Type() ==
                            VT::kInt64) {
                      b_sum_ok = false;
                    }
                  }
                  if ((at == AggregationType::kSum && b_sum_ok) ||
                      at == AggregationType::kCount ||
                      at == AggregationType::kMin ||
                      at == AggregationType::kMax) {
                    const string col_alias =
                        "__eag_" + to_string(b_sub_sel.size());
                    b_sub_sel.emplace_back(
                        col_alias, AggregateExpressionExp(
                                       at, ColumnValueExp(CN(b_eff, cc.name))));
                    const AggregationType outer_at =
                        (at == AggregationType::kCount) ? AggregationType::kSum
                                                        : at;
                    new_outer_sel.emplace_back(
                        item.name,
                        AggregateExpressionExp(
                            outer_at, ColumnValueExp(CN(b_eff, col_alias))));
                  } else {
                    items_ok = false;
                    break;
                  }
                } else {
                  items_ok = false;
                  break;
                }
              } else {
                const int em = expr_side_mask(e);
                if (em != (1 << a_side) && em != 0) {
                  items_ok = false;
                  break;
                }
                new_outer_sel.push_back(item);
              }
            }
            if (items_ok) {
              auto b_sub = make_shared<SelStmt>();
              SelSrc b_inner = b_src;
              b_inner.join_type = JT::kCross;
              b_inner.join_condition = nullptr;
              b_sub->SetSources({std::move(b_inner)});
              b_sub->SetSelectList(std::move(b_sub_sel));
              b_sub->SetGroupBy({ColumnValueExp(CN(b_eff, b_key.name))});
              Expr b_where =
                  UnaryExpressionExp(ColumnValueExp(CN(b_eff, b_key.name)),
                                     UnaryOperation::kIsNotNull);
              for (const Expr& lp : local_preds[b_side]) {
                b_where = BinaryExpressionExp(std::move(b_where), BO::kAnd, lp);
              }
              b_sub->SetWhereClause(std::move(b_where));

              vector<SelSrc> new_srcs = sel.Sources();
              new_srcs[static_cast<size_t>(b_side)].query = std::move(b_sub);
              new_srcs[static_cast<size_t>(b_side)].alias = b_eff;
              new_srcs[static_cast<size_t>(b_side)].table.clear();
              new_srcs[1].join_type = JT::kInner;
              new_srcs[1].join_condition = BinaryExpressionExp(
                  ColumnValueExp(CN((a_side == 0) ? eff0 : eff1, a_key.name)),
                  BO::kEquals, ColumnValueExp(CN(b_eff, b_key.name)));
              Expr a_where;
              for (const Expr& lp : local_preds[a_side]) {
                a_where = a_where ? BinaryExpressionExp(std::move(a_where),
                                                        BO::kAnd, lp)
                                  : lp;
              }
              sel.SetSources(std::move(new_srcs));
              sel.SetSelectList(std::move(new_outer_sel));
              sel.SetWhereClause(std::move(a_where));
              clear_plan_cache_candidate();
            }
          }
        }
      }
    }
  }
  unordered_map<string, Plan> derived_plans;
  const bool wrap_as_struct = false;
  if (sel.AsStruct() && !HasSetOps(sel)) {
    sel.SetAsStruct(false);
    clear_plan_cache_candidate();
  }
  if (sel.Sources().empty() && !HasSetOps(sel)) {
    if (rg::any_of(sel.SelectList(), [](const NamedExpr& item) {
          return item.expression &&
                 IsStarColumn(UnwrapValueTableStar(item.expression));
        })) {
      return Fail(&last_error_, SC::kInvalidArgument,
                  "SELECT * requires a FROM clause");
    }
    derived_plans.emplace(
        "__tinylamb_dual",
        make_shared<ValuesPlan>(
            Schema("__tinylamb_dual",
                   {Column("__tinylamb_dual_col", VT::kInt64)}),
            vector<Row>{Row({Value(int64_t{1})})}));
    SelSrc dual;
    dual.alias = "__tinylamb_dual";
    dual.query = make_shared<SelStmt>();
    sel.SetSources({std::move(dual)});
    clear_plan_cache_candidate();
  }
  // Bind any FROM references to inherited Shared-CTE plans passed from a
  // parent statement (multi-stage CTEs or nested derived tables over CTEs).
  // Skip when ExecuteUnnestSelect will resolve inherited CTEs directly.
  if (!inherited_shared_ctes_.empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && !has_unnest && !has_lateral) {
    bool bound_any = false;
    vector<SelSrc> updated_sources = sel.Sources();
    for (SelSrc& s : updated_sources) {
      if (s.query || s.unnest || s.is_lateral || s.sample ||
          !s.using_columns.empty() || s.from_nested_join || s.table.empty()) {
        continue;
      }
      if (sel.WithQueries().contains(s.table)) {
        continue;
      }
      auto it = inherited_shared_ctes_.find(s.table);
      if (it == inherited_shared_ctes_.end() || !it->second) {
        continue;
      }
      const string eff = s.alias.empty() ? s.table : s.alias;
      if (derived_plans.contains(eff)) {
        continue;
      }
      auto rp = make_shared<RelationRenamePlan>(it->second, eff, "");
      rp->SetSharedCte(true);
      derived_plans.emplace(eff, std::move(rp));
      s.query = make_shared<SelStmt>();
      s.alias = eff;
      s.table.clear();
      bound_any = true;
    }
    if (bound_any) {
      sel.SetSources(std::move(updated_sources));
      clear_plan_cache_candidate();
    }
  }
  // Phase 3B+: Lazy Multi-Stage & Nested Shared-CTE DAG lowering. Plan
  // non-recursive CTE bodies once in WithQueryOrder() without speculative
  // execution, sharing one OocSharedCteSink across all FROM references
  // (top-level, later CTEs, and nested derived tables).
  if (!sel.WithQueries().empty() && !lifted.fully_covered &&
      lifted.cells.empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && database_ != nullptr) {
    bool can_lazy_share = true;
    unordered_set<string> cte_names;
    vector<string> ordered_names;
    for (const string& name : sel.WithQueryOrder()) {
      if (sel.WithQueries().contains(name)) {
        ordered_names.push_back(name);
      }
    }
    for (const auto& [name, body] : sel.WithQueries()) {
      if (sel.IsRecursiveWith(name) || !body) {
        can_lazy_share = false;
        break;
      }
      cte_names.insert(name);
      if (rg::find(ordered_names, name) == ordered_names.end()) {
        ordered_names.push_back(name);
      }
    }
    // Ensure no CTE is referenced inside an expression subquery (WHERE/HAVING/
    // SELECT/ON); FROM references (top-level, later CTEs, derived tables) are
    // all supported via inherited_shared_ctes_.
    auto expr_uses_cte = [&](auto&& self, const Expr& e) -> bool {
      if (!e || !rd::ContainsQuery(e)) {
        return false;
      }
      if (e->Type() == TT::kQueryExp) {
        const auto& qe = e->AsQueryExpression();
        if (qe.Query()) {
          unordered_map<string, size_t> sub_refs;
          sr::CountCteReferencesInStatement(*qe.Query(), cte_names, &sub_refs);
          if (rg::any_of(sub_refs,
                         [](const auto& kv) { return kv.second > 0; })) {
            return true;
          }
        }
        return self(self, qe.Test());
      }
      for (const Expr& c : ExpressionChildren(e)) {
        if (self(self, c)) {
          return true;
        }
      }
      return false;
    };
    auto stmt_expr_uses_cte = [&](auto&& self, const SelStmt& st) -> bool {
      if (expr_uses_cte(expr_uses_cte, st.WhereClause()) ||
          expr_uses_cte(expr_uses_cte, st.Having()) ||
          expr_uses_cte(expr_uses_cte, st.Qualify())) {
        return true;
      }
      for (const NamedExpr& ne : st.SelectList()) {
        if (expr_uses_cte(expr_uses_cte, ne.expression)) {
          return true;
        }
      }
      for (const SelSrc& s : st.Sources()) {
        if (expr_uses_cte(expr_uses_cte, s.join_condition) ||
            expr_uses_cte(expr_uses_cte, s.unnest)) {
          return true;
        }
        if (s.query && self(self, *s.query)) {
          return true;
        }
      }
      for (const auto& br : st.UnionAll()) {
        if (br && self(self, *br)) {
          return true;
        }
      }
      return false;
    };
    // Rewrite uncorrelated `x IN (SELECT col FROM ...)` referencing a CTE in
    // `cte_names` into an INNER JOIN against `(SELECT DISTINCT col ...)`.
    auto rewrite_cte_in_where = [&](SelStmt* target) -> bool {
      if (target == nullptr || !target->WhereClause() ||
          target->Sources().empty()) {
        return false;
      }
      for (const SelSrc& s : target->Sources()) {
        if (s.join_type != JT::kCross && s.join_type != JT::kInner) {
          return false;
        }
      }
      unordered_set<string> used_aliases;
      for (const SelSrc& s : target->Sources()) {
        if (!s.table.empty()) {
          used_aliases.insert(AsciiToLower(s.table));
        }
        if (!s.alias.empty()) {
          used_aliases.insert(AsciiToLower(s.alias));
        }
      }
      vector<Expr> conjs = SplitConjuncts(target->WhereClause());
      vector<Expr> new_conjs;
      new_conjs.reserve(conjs.size());
      vector<SelSrc> added;
      size_t seq = 0;
      bool changed = false;
      for (const Expr& c : conjs) {
        if (!c || c->Type() != TT::kQueryExp) {
          new_conjs.push_back(c);
          continue;
        }
        const auto& qe = c->AsQueryExpression();
        if (qe.Exists() || qe.Negated() || qe.ArrayResult() ||
            qe.Mode() != QuantifierMode::kIn || !qe.Test() ||
            qe.Test()->Type() != TT::kColumnValue || !qe.Query()) {
          new_conjs.push_back(c);
          continue;
        }
        const SelStmt& sub = *qe.Query();
        unordered_map<string, size_t> sub_refs;
        sr::CountCteReferencesInStatement(sub, cte_names, &sub_refs);
        const bool uses_cte =
            rg::any_of(sub_refs, [](const auto& kv) { return kv.second > 0; });
        if (!uses_cte || !sub.WithQueries().empty() || HasSetOps(sub) ||
            !sub.GroupBy().empty() || sub.Having() || sub.Qualify() ||
            sub.HasLimit() || sub.Offset() != 0 ||
            sub.SelectList().size() != 1 || sub.Sources().empty() ||
            !sub.SelectList()[0].expression ||
            sub.SelectList()[0].expression->Type() != TT::kColumnValue ||
            (sub.WhereClause() && rd::ContainsQuery(sub.WhereClause()))) {
          new_conjs.push_back(c);
          continue;
        }
        unordered_set<string> inner_rels;
        bool sub_ok = true;
        for (const SelSrc& isrc : sub.Sources()) {
          if (isrc.query || isrc.unnest || isrc.sample ||
              (isrc.join_type != JT::kCross && isrc.join_type != JT::kInner)) {
            sub_ok = false;
            break;
          }
          if (!isrc.table.empty()) {
            inner_rels.insert(AsciiToLower(isrc.table));
          }
          if (!isrc.alias.empty()) {
            inner_rels.insert(AsciiToLower(isrc.alias));
          }
        }
        if (sub_ok && sub.WhereClause()) {
          for (const CN& col : sub.WhereClause()->TouchedColumns()) {
            if (!col.schema.empty() &&
                !inner_rels.contains(AsciiToLower(col.schema))) {
              sub_ok = false;
              break;
            }
          }
        }
        if (!sub_ok) {
          new_conjs.push_back(c);
          continue;
        }
        string alias;
        do {
          alias = "__in_cte_" + to_string(seq++);
        } while (!used_aliases.insert(alias).second);
        const string key_name = "__in_cte_k";
        const Expr sel_col = sub.SelectList()[0].expression;
        auto derived_stmt = make_shared<SelStmt>();
        derived_stmt->SetDistinct(true);
        derived_stmt->SetSources(sub.Sources());
        derived_stmt->SetSelectList({NamedExpr(key_name, sel_col)});
        vector<Expr> w = sub.WhereClause() ? SplitConjuncts(sub.WhereClause())
                                           : vector<Expr>{};
        w.push_back(UnaryExpressionExp(sel_col, UO::kIsNotNull));
        derived_stmt->SetWhereClause(CombineConjuncts(w));
        SelSrc ds;
        ds.alias = alias;
        ds.query = std::move(derived_stmt);
        ds.join_type = JT::kCross;
        added.push_back(std::move(ds));
        new_conjs.push_back(BinaryExpressionExp(
            qe.Test(), BO::kEquals, ColumnValueExp(CN(alias, key_name))));
        changed = true;
      }
      if (!changed) {
        return false;
      }
      vector<SelSrc> srcs = target->Sources();
      for (SelSrc& ds : added) {
        srcs.push_back(std::move(ds));
      }
      target->SetSources(std::move(srcs));
      target->SetWhereClause(CombineConjuncts(new_conjs));
      return true;
    };
    SelStmt candidate = sel;
    if (can_lazy_share && !cte_names.empty()) {
      (void)rewrite_cte_in_where(&candidate);
      vector<SelSrc> rw_srcs = candidate.Sources();
      bool rw_src_changed = false;
      for (SelSrc& s : rw_srcs) {
        if (s.query && !s.is_lateral) {
          auto copied = make_shared<SelStmt>(*s.query);
          bool sub_rw = rewrite_cte_in_where(copied.get());
          for (const auto& br : copied->UnionAll()) {
            if (br && rewrite_cte_in_where(const_cast<SelStmt*>(br.get()))) {
              sub_rw = true;
            }
          }
          if (sub_rw) {
            s.query = std::move(copied);
            rw_src_changed = true;
          }
        }
      }
      if (rw_src_changed) {
        candidate.SetSources(std::move(rw_srcs));
      }
    }
    // Check if any remaining CTE reference in HAVING (top-level or inside
    // derived FROM / UNION ALL branches) is a pure uncorrelated scalar
    // subquery (e.g. `HAVING SUM(x) > (SELECT AVG(x) FROM cte)`).
    auto stmt_non_having_uses_cte = [&](auto&& self,
                                        const SelStmt& st) -> bool {
      if (expr_uses_cte(expr_uses_cte, st.WhereClause()) ||
          expr_uses_cte(expr_uses_cte, st.Qualify())) {
        return true;
      }
      for (const NamedExpr& ne : st.SelectList()) {
        if (expr_uses_cte(expr_uses_cte, ne.expression)) {
          return true;
        }
      }
      for (const SelSrc& s : st.Sources()) {
        if (expr_uses_cte(expr_uses_cte, s.join_condition) ||
            expr_uses_cte(expr_uses_cte, s.unnest) ||
            (s.query && self(self, *s.query))) {
          return true;
        }
      }
      for (const auto& br : st.UnionAll()) {
        if (br && self(self, *br)) {
          return true;
        }
      }
      return false;
    };
    auto stmt_having_uses_cte = [&](auto&& self, const SelStmt& st) -> bool {
      if (st.Having() && expr_uses_cte(expr_uses_cte, st.Having())) {
        return true;
      }
      for (const SelSrc& s : st.Sources()) {
        if (s.query && self(self, *s.query)) {
          return true;
        }
      }
      for (const auto& br : st.UnionAll()) {
        if (br && self(self, *br)) {
          return true;
        }
      }
      return false;
    };
    const bool fold_cte_having =
        can_lazy_share && !cte_names.empty() &&
        stmt_having_uses_cte(stmt_having_uses_cte, candidate) &&
        !stmt_non_having_uses_cte(stmt_non_having_uses_cte, candidate);
    if (can_lazy_share && !cte_names.empty() &&
        (!stmt_expr_uses_cte(stmt_expr_uses_cte, candidate) ||
         fold_cte_having)) {
      unordered_set<string> site_aliases;
      for (const SelSrc& s : candidate.Sources()) {
        if (!s.table.empty() && cte_names.contains(s.table)) {
          if (s.query || s.unnest || s.is_lateral || s.sample ||
              !s.using_columns.empty() || s.from_nested_join) {
            can_lazy_share = false;
            break;
          }
          const string eff = s.alias.empty() ? s.table : s.alias;
          if (!site_aliases.insert(AsciiToLower(eff)).second) {
            can_lazy_share = false;
            break;
          }
        }
      }
      if (can_lazy_share) {
        unordered_map<string, Plan> planned_ctes = inherited_shared_ctes_;
        unordered_map<string, Plan> local_ctes;
        for (const string& name : ordered_names) {
          if (preplanned_from_setop_.contains(name)) {
            if (auto it = inherited_shared_ctes_.find(name);
                it != inherited_shared_ctes_.end() && it->second) {
              planned_ctes[name] = it->second;
              local_ctes.emplace(name, it->second);
              continue;
            }
          }
          const auto& body = sel.WithQueries().at(name);
          if (stmt_expr_uses_cte(stmt_expr_uses_cte, *body)) {
            can_lazy_share = false;
            break;
          }
          SqlEngine cte_engine(*database_);
          cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
          cte_engine.inherited_shared_ctes_ = planned_ctes;
          Plan cte_plan;
          if (!cte_engine
                   .BuildSelectPlan(ctx, make_unique<SelStmt>(*body), &cte_plan)
                   .ok() ||
              !cte_plan || cte_plan->GetSchema().ColumnCount() == 0) {
            can_lazy_share = false;
            break;
          }
          const Schema& sc = cte_plan->GetSchema();
          unordered_set<string> seen_cols;
          for (size_t i = 0; i < sc.ColumnCount() && can_lazy_share; ++i) {
            const string& cn = sc.GetColumn(i).Name().name;
            can_lazy_share = !cn.empty() &&
                             seen_cols.insert(AsciiToLower(cn)).second &&
                             (!cn.starts_with("$col") ||
                              (i < cte_engine.result_column_names_.size() &&
                               cte_engine.result_column_names_[i] == cn));
          }
          if (!can_lazy_share) {
            break;
          }
          planned_ctes[name] = cte_plan;
          local_ctes.emplace(name, std::move(cte_plan));
        }
        Expr folded_having_expr;
        if (can_lazy_share && fold_cte_having) {
          unordered_map<string, optional<Value>> local_cte_scalar_cache;
          auto& cte_scalar_cache = inherited_cte_scalars_
                                       ? *inherited_cte_scalars_
                                       : local_cte_scalar_cache;
          auto fold_cte_expr = [&](auto&& self, const Expr& e) -> Expr {
            if (!e || !rd::ContainsQuery(e)) {
              return e;
            }
            if (e->Type() == TT::kQueryExp) {
              const auto& qe = e->AsQueryExpression();
              if (!qe.Exists() && !qe.Test() && !qe.Negated() &&
                  !qe.ArrayResult() && qe.Query() && !qe.Query()->AsStruct() &&
                  qe.Query()->SelectList().size() == 1 &&
                  !qe.Query()->Sources().empty()) {
                std::ostringstream key_oss;
                qe.Query()->Dump(key_oss);
                const string cache_key = key_oss.str();
                if (auto it = cte_scalar_cache.find(cache_key);
                    it != cte_scalar_cache.end()) {
                  return it->second.has_value() ? ConstantValueExp(*it->second)
                                                : e;
                }
                SqlEngine sub_engine(*database_);
                sub_engine.allow_snapshot_proof_scans_ =
                    allow_snapshot_proof_scans_;
                sub_engine.inherited_shared_ctes_ = planned_ctes;
                auto sub_copy = make_unique<SelStmt>(*qe.Query());
                StatusOr<Executor> planned =
                    sub_engine.PrepareStatement(ctx, std::move(sub_copy));
                if (planned.HasValue()) {
                  vector<Row> rows;
                  vector<VT> types(1, VT::kNull);
                  bool aborted = false;
                  if (DrainBatches(*planned.Value(), &ctx.txn_, rows, &types, 1,
                                   2, &aborted)
                          .ok() &&
                      !aborted && rows.size() <= 1 &&
                      (rows.empty() || rows[0].Count() == 1)) {
                    Value val = rows.empty() ? Value() : rows[0][0];
                    cte_scalar_cache.emplace(cache_key, val);
                    return ConstantValueExp(std::move(val));
                  }
                }
                cte_scalar_cache.emplace(cache_key, nullopt);
              }
              return e;
            }
            vector<Expr> kids = ExpressionChildren(e);
            bool ch = false;
            for (Expr& k : kids) {
              Expr nk = self(self, k);
              if (nk != k) {
                k = std::move(nk);
                ch = true;
              }
            }
            return ch ? WithExpressionChildren(e, std::move(kids)) : e;
          };
          auto fold_stmt_having = [&](auto&& self, SelStmt* st) -> void {
            if (st == nullptr || !can_lazy_share) {
              return;
            }
            if (st->Having() && expr_uses_cte(expr_uses_cte, st->Having())) {
              Expr fh = fold_cte_expr(fold_cte_expr, st->Having());
              if (expr_uses_cte(expr_uses_cte, fh)) {
                can_lazy_share = false;
                return;
              }
              st->SetHaving(std::move(fh));
            }
            vector<SelSrc> srcs = st->Sources();
            bool src_ch = false;
            for (SelSrc& s : srcs) {
              if (s.query && !s.is_lateral &&
                  stmt_having_uses_cte(stmt_having_uses_cte, *s.query)) {
                auto copied = make_shared<SelStmt>(*s.query);
                self(self, copied.get());
                s.query = std::move(copied);
                src_ch = true;
              }
            }
            if (src_ch) {
              st->SetSources(std::move(srcs));
            }
            for (const auto& br : st->UnionAll()) {
              if (br) {
                self(self, const_cast<SelStmt*>(br.get()));
              }
            }
          };
          fold_stmt_having(fold_stmt_having, &candidate);
        }
        // If any derived table in sel.Sources() references a local CTE, plan
        // it now with `planned_ctes` so we only clear WithQueries() when every
        // reference is resolved.
        unordered_map<string, Plan> cte_derived_plans;
        if (can_lazy_share && !local_ctes.empty()) {
          vector<SelSrc> cand_srcs = candidate.Sources();
          bool aliased_cand = false;
          for (size_t si = 0; si < cand_srcs.size(); ++si) {
            if (cand_srcs[si].query && cand_srcs[si].alias.empty() &&
                cand_srcs[si].table.empty() && !cand_srcs[si].unnest &&
                !cand_srcs[si].is_lateral) {
              cand_srcs[si].alias = "__tinylamb_derived_" + to_string(si);
              aliased_cand = true;
            }
          }
          if (aliased_cand) {
            candidate.SetSources(std::move(cand_srcs));
          }
          for (const SelSrc& s : candidate.Sources()) {
            if (!s.query || s.alias.empty() || !s.table.empty()) {
              continue;
            }
            unordered_map<string, size_t> d_refs;
            sr::CountCteReferencesInStatement(*s.query, cte_names, &d_refs);
            if (rg::none_of(d_refs,
                            [](const auto& kv) { return kv.second > 0; })) {
              continue;
            }
            if (s.unnest || s.is_lateral || s.sample ||
                !s.using_columns.empty() || s.from_nested_join) {
              can_lazy_share = false;
              break;
            }
            SqlEngine derived_engine(*database_);
            derived_engine.allow_snapshot_proof_scans_ =
                allow_snapshot_proof_scans_;
            derived_engine.inherited_shared_ctes_ = planned_ctes;
            Plan inner_plan;
            if (!derived_engine
                     .BuildSelectPlan(ctx, make_unique<SelStmt>(*s.query),
                                      &inner_plan)
                     .ok() ||
                !inner_plan || inner_plan->GetSchema().ColumnCount() == 0) {
              can_lazy_share = false;
              break;
            }
            cte_derived_plans.emplace(
                s.alias, make_shared<RelationRenamePlan>(std::move(inner_plan),
                                                         s.alias, ""));
          }
        }
        if (can_lazy_share && !local_ctes.empty()) {
          pre_lazy_cte_sel = sel;
          sel = std::move(candidate);
          vector<SelSrc> updated_sources = sel.Sources();
          for (SelSrc& s : updated_sources) {
            auto pit = local_ctes.find(s.table);
            if (pit == local_ctes.end()) {
              continue;
            }
            const string eff = s.alias.empty() ? s.table : s.alias;
            auto rp = make_shared<RelationRenamePlan>(pit->second, eff, "");
            rp->SetSharedCte(true);
            derived_plans.emplace(eff, std::move(rp));
            s.query = sel.WithQueries().at(s.table);
            s.alias = eff;
            s.table.clear();
          }
          for (auto& [alias, plan] : cte_derived_plans) {
            derived_plans.emplace(alias, std::move(plan));
          }
          if (folded_having_expr) {
            sel.SetHaving(std::move(folded_having_expr));
          }
          sel.SetSources(std::move(updated_sources));
          sel.ClearWithQueries();
          (void)SynthesizeTransitiveEquijoins(&sel, ctx);
          clear_plan_cache_candidate();
        }
      }
    }
  }
  struct SharedCteScopeGuard {
    unordered_map<string, Plan>* slot;
    unordered_map<string, Plan> saved;
    bool active{false};
    ~SharedCteScopeGuard() {
      if (active && slot != nullptr) {
        *slot = std::move(saved);
      }
    }
  } shared_cte_guard{&inherited_shared_ctes_, {}, false};
  if (!sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && database_ != nullptr) {
    unordered_set<string> cte_names;
    vector<string> decl_order;
    for (const string& name : sel.WithQueryOrder()) {
      if (sel.WithQueries().contains(name)) {
        decl_order.push_back(name);
      }
    }
    for (const auto& [name, body] : sel.WithQueries()) {
      cte_names.insert(name);
      if (rg::find(decl_order, name) == decl_order.end()) {
        decl_order.push_back(name);
      }
    }
    // Topological sort so CTEs referenced by sibling (including recursive)
    // CTEs are planned first regardless of declaration order.
    unordered_map<string, unordered_set<string>> deps;
    for (const string& name : decl_order) {
      const auto& body = sel.WithQueries().at(name);
      if (!body) {
        continue;
      }
      unordered_map<string, size_t> refs;
      sr::CountCteReferencesInStatement(*body, cte_names, &refs);
      for (const auto& [ref_name, cnt] : refs) {
        if (cnt > 0 && ref_name != name) {
          deps[name].insert(ref_name);
        }
      }
    }
    vector<string> topo;
    unordered_set<string> visited;
    auto visit_cte = [&](auto&& self, const string& name) -> void {
      if (!visited.insert(name).second) {
        return;
      }
      if (auto dit = deps.find(name); dit != deps.end()) {
        for (const string& dep : dit->second) {
          self(self, dep);
        }
      }
      topo.push_back(name);
    };
    for (const string& name : decl_order) {
      visit_cte(visit_cte, name);
    }
    unordered_map<string, Plan> planned_ctes = inherited_shared_ctes_;
    for (const auto& [name, unused_body] : sel.WithQueries()) {
      (void)unused_body;
      if (sel.IsRecursiveWith(name)) {
        planned_ctes.erase(name);
      }
    }
    unordered_map<string, Plan> local_planned;
    bool all_planned = true;
    for (const string& name : topo) {
      const auto& body = sel.WithQueries().at(name);
      if (!body) {
        all_planned = false;
        break;
      }
      if (sel.IsRecursiveWith(name)) {
        const RecursiveDepthSpec* depth = sel.RecursiveDepthOf(name);
        optional<RecursiveDepthSpec> depth_opt =
            depth != nullptr ? optional<RecursiveDepthSpec>(*depth) : nullopt;
        Plan rp = make_shared<RecursiveCtePlan>(
            nullptr, name, body, depth_opt,
            MakeQualifiedNullSchema(name, body->SelectList(), depth));
        planned_ctes[name] = rp;
        local_planned[name] = std::move(rp);
      } else {
        SqlEngine cte_engine(*database_);
        cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
        cte_engine.inherited_shared_ctes_ = planned_ctes;
        Plan cte_plan;
        if (!cte_engine
                 .BuildSelectPlan(ctx, make_unique<SelStmt>(*body), &cte_plan)
                 .ok() ||
            !cte_plan || cte_plan->GetSchema().ColumnCount() == 0) {
          all_planned = false;
          break;
        }
        planned_ctes[name] = cte_plan;
        local_planned[name] = std::move(cte_plan);
      }
    }
    if (all_planned && !local_planned.empty()) {
      shared_cte_guard.saved = std::move(inherited_shared_ctes_);
      shared_cte_guard.active = true;
      inherited_shared_ctes_ = std::move(planned_ctes);
      vector<SelSrc> updated_sources = sel.Sources();
      for (SelSrc& s : updated_sources) {
        if (s.query || s.unnest || s.is_lateral || s.sample ||
            s.from_nested_join || s.table.empty()) {
          continue;
        }
        auto pit = local_planned.find(s.table);
        if (pit == local_planned.end()) {
          continue;
        }
        const string eff = s.alias.empty() ? s.table : s.alias;
        if (derived_plans.contains(eff)) {
          continue;
        }
        auto rp = make_shared<RelationRenamePlan>(pit->second, eff, "");
        rp->SetSharedCte(true);
        derived_plans.emplace(eff, std::move(rp));
        s.query = sel.WithQueries().at(s.table);
        s.alias = eff;
        s.table.clear();
      }
      sel.SetSources(std::move(updated_sources));
      sel.ClearWithQueries();
      clear_plan_cache_candidate();
    }
  }
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !for_update &&
      database_ != nullptr) {
    bool aliased_any = false;
    vector<SelSrc> named_srcs = sel.Sources();
    for (size_t si = 0; si < named_srcs.size(); ++si) {
      if (named_srcs[si].query && named_srcs[si].alias.empty() &&
          named_srcs[si].table.empty() && !named_srcs[si].unnest &&
          !named_srcs[si].is_lateral) {
        named_srcs[si].alias = "__tinylamb_derived_" + to_string(si);
        aliased_any = true;
      }
    }
    if (aliased_any) {
      sel.SetSources(std::move(named_srcs));
    }
    vector<SelSrc> sampled_srcs = sel.Sources();
    bool cleared_derived_sample = false;
    for (SelSrc& s : sampled_srcs) {
      if (!s.query || s.alias.empty() || !s.table.empty() || s.unnest ||
          s.is_lateral || s.from_nested_join ||
          derived_plans.contains(s.alias)) {
        continue;
      }
      SqlEngine derived_engine(*database_);
      derived_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      derived_engine.inherited_shared_ctes_ = inherited_shared_ctes_;
      Plan inner_plan;
      if (!derived_engine
               .BuildSelectPlan(ctx, make_unique<SelStmt>(*s.query),
                                &inner_plan)
               .ok() ||
          !inner_plan || inner_plan->GetSchema().ColumnCount() == 0) {
        continue;
      }
      if (s.sample.has_value()) {
        inner_plan = make_shared<SamplePlan>(std::move(inner_plan), *s.sample);
        s.sample.reset();
        cleared_derived_sample = true;
      }
      const Schema& sc = inner_plan->GetSchema();
      if (sc.ColumnCount() > 0) {
        derived_plans.emplace(s.alias, make_shared<RelationRenamePlan>(
                                           std::move(inner_plan), s.alias, ""));
      }
    }
    if (cleared_derived_sample) {
      sel.SetSources(std::move(sampled_srcs));
    }
    // Lift uncorrelated UNNEST sources with outer/USING joins into derived
    // UnnestPlan nodes so Cascades + USING rewrite handles LEFT/RIGHT/FULL
    // array joins natively.
    if (unnest_join_needs_relational) {
      vector<SelSrc> u_srcs = sel.Sources();
      bool lifted_any_unnest = false;
      for (size_t ui = 0; ui < u_srcs.size(); ++ui) {
        SelSrc& s = u_srcs[ui];
        if (!s.unnest || s.from_nested_join ||
            !s.unnest->TouchedColumns().empty()) {
          continue;
        }
        const string col_alias =
            s.alias.empty() ? ("__tinylamb_unnest_" + to_string(ui)) : s.alias;
        string eff = col_alias;
        if (derived_plans.contains(eff)) {
          eff = col_alias + "__" + to_string(ui);
        }
        SelSrc shape_src = s;
        shape_src.alias = col_alias;
        Schema out_sc = InferUnnestOutputSchema(shape_src, ctx);
        Plan uplan = make_shared<UnnestPlan>(make_shared<DummyScanPlan>(),
                                             s.unnest, col_alias,
                                             s.offset_alias, std::move(out_sc));
        derived_plans.emplace(
            eff, make_shared<RelationRenamePlan>(std::move(uplan), eff, ""));
        s.query = make_shared<SelStmt>();
        s.alias = eff;
        s.unnest = nullptr;
        s.offset_alias.clear();
        lifted_any_unnest = true;
      }
      if (lifted_any_unnest) {
        sel.SetSources(std::move(u_srcs));
        has_unnest = rg::any_of(sel.Sources(), [](const SelSrc& s) {
          return static_cast<bool>(s.unnest);
        });
        unnest_join_needs_relational = false;
        clear_plan_cache_candidate();
      }
    }
    if (!derived_plans.empty()) {
      clear_plan_cache_candidate();
    }
  }
  if (rg::any_of(sel.Sources(),
                 [](const SelSrc& s) { return !s.using_columns.empty(); }) &&
      rg::none_of(sel.Sources(), [](const SelSrc& s) {
        return s.unnest || s.is_lateral || s.from_nested_join;
      })) {
    vector<SelSrc> srcs = sel.Sources();
    vector<shared_ptr<Table>> holders(srcs.size());
    vector<const Schema*> schemas(srcs.size(), nullptr);
    bool all_resolved = true;
    for (size_t i = 0; i < srcs.size(); ++i) {
      schemas[i] = ResolveSourceSchema(srcs[i], ctx, &lifted, &derived_plans,
                                       &holders[i]);
      if (schemas[i] == nullptr) {
        all_resolved = false;
        break;
      }
    }
    if (all_resolved) {
      const auto find_col_in_schema =
          [](const Schema& sc, const string& name) -> optional<string> {
        for (size_t c = 0; c < sc.ColumnCount(); ++c) {
          if (EqCi(sc.GetColumn(c).Name().name, name)) {
            return sc.GetColumn(c).Name().name;
          }
        }
        return nullopt;
      };
      // Map lowercase USING column name -> current coalesced expression.
      unordered_map<string, Expr> using_coalesced;
      unordered_map<string, unordered_set<size_t>> using_key_sources;
      vector<pair<string, Expr>> using_order;
      bool using_ok = true;
      for (size_t i = 1; i < srcs.size() && using_ok; ++i) {
        if (srcs[i].using_columns.empty()) {
          continue;
        }
        const string r_rel = SourceEffectiveName(srcs[i]);
        Expr new_cond;
        for (const string& ucol : srcs[i].using_columns) {
          const string key = AsciiToLower(ucol);
          auto r_exact = find_col_in_schema(*schemas[i], ucol);
          if (!r_exact) {
            using_ok = false;
            break;
          }
          Expr lhs;
          if (auto it = using_coalesced.find(key);
              it != using_coalesced.end()) {
            lhs = it->second;
          } else {
            for (size_t j = 0; j < i; ++j) {
              if (auto l_exact = find_col_in_schema(*schemas[j], ucol)) {
                lhs =
                    ColumnValueExp(CN(SourceEffectiveName(srcs[j]), *l_exact));
                using_key_sources[key].insert(j);
                break;
              }
            }
          }
          if (!lhs) {
            using_ok = false;
            break;
          }
          using_key_sources[key].insert(i);
          Expr rhs = ColumnValueExp(CN(r_rel, *r_exact));
          Expr eq = BinaryExpressionExp(lhs, BO::kEquals, rhs);
          new_cond = new_cond ? BinaryExpressionExp(std::move(new_cond),
                                                    BO::kAnd, std::move(eq))
                              : std::move(eq);
          Expr coalesced;
          if (srcs[i].join_type == JT::kRight) {
            coalesced = rhs;
          } else if (srcs[i].join_type == JT::kFull) {
            coalesced = FunctionCallExp("COALESCE", {lhs, rhs});
          } else {
            coalesced = lhs;
          }
          if (!using_coalesced.contains(key)) {
            using_order.emplace_back(ucol, coalesced);
          } else {
            for (auto& [nm, ex] : using_order) {
              if (EqCi(nm, ucol)) {
                ex = coalesced;
                break;
              }
            }
          }
          using_coalesced[key] = std::move(coalesced);
        }
        if (using_ok) {
          srcs[i].join_condition = std::move(new_cond);
          srcs[i].using_columns.clear();
        }
      }
      if (using_ok && !using_coalesced.empty()) {
        unordered_set<string> ambiguous_using_keys;
        for (const auto& [key, coalesced_srcs] : using_key_sources) {
          for (size_t s_idx = 0; s_idx < srcs.size(); ++s_idx) {
            if (coalesced_srcs.contains(s_idx) || schemas[s_idx] == nullptr) {
              continue;
            }
            if (find_col_in_schema(*schemas[s_idx], key).has_value()) {
              ambiguous_using_keys.insert(key);
              break;
            }
          }
        }
        auto rw_using = [&](auto&& self, const Expr& e) -> Expr {
          if (!e) {
            return e;
          }
          if (e->Type() == TT::kColumnValue) {
            const CN& cn = e->AsColumnValue().GetColumnName();
            if (cn.schema.empty()) {
              const string lk = AsciiToLower(cn.name);
              if (!ambiguous_using_keys.contains(lk)) {
                if (auto it = using_coalesced.find(lk);
                    it != using_coalesced.end()) {
                  return it->second;
                }
              }
            }
            return e;
          }
          if (e->Type() == TT::kAggregateExp) {
            return RebuildAggregateAttributes(
                e, [&](const Expr& c) { return self(self, c); }, nullptr);
          }
          if (e->Type() == TT::kQueryExp) {
            return e;
          }
          vector<Expr> ch = ExpressionChildren(e);
          bool any = false;
          for (Expr& c : ch) {
            Expr nc = self(self, c);
            if (nc != c) {
              c = std::move(nc);
              any = true;
            }
          }
          return any ? WithExpressionChildren(e, std::move(ch)) : e;
        };
        vector<NamedExpr> new_sel;
        for (const NamedExpr& item : sel.SelectList()) {
          if (item.expression &&
              IsStarColumn(UnwrapValueTableStar(item.expression)) &&
              item.expression->Type() == TT::kColumnValue &&
              item.expression->AsColumnValue().GetColumnName().schema.empty() &&
              !item.star_modifiers) {
            for (const auto& [nm, ex] : using_order) {
              new_sel.emplace_back(nm, ex);
            }
            for (size_t i = 0; i < srcs.size(); ++i) {
              const string rel = SourceEffectiveName(srcs[i]);
              for (size_t c = 0; c < schemas[i]->ColumnCount(); ++c) {
                const string& cname = schemas[i]->GetColumn(c).Name().name;
                if (using_coalesced.contains(AsciiToLower(cname))) {
                  continue;
                }
                new_sel.emplace_back(cname, ColumnValueExp(CN(rel, cname)));
              }
            }
          } else {
            NamedExpr copy = item;
            if (copy.name.empty() && copy.expression &&
                copy.expression->Type() == TT::kColumnValue &&
                copy.expression->AsColumnValue()
                    .GetColumnName()
                    .schema.empty() &&
                using_coalesced.contains(AsciiToLower(
                    copy.expression->AsColumnValue().GetColumnName().name))) {
              copy.name = copy.expression->AsColumnValue().GetColumnName().name;
            }
            copy.expression = rw_using(rw_using, copy.expression);
            new_sel.push_back(std::move(copy));
          }
        }
        sel.SetSelectList(std::move(new_sel));
        sel.SetWhereClause(rw_using(rw_using, sel.WhereClause()));
        sel.SetHaving(rw_using(rw_using, sel.Having()));
        sel.SetQualify(rw_using(rw_using, sel.Qualify()));
        vector<Expr> gb = sel.GroupBy();
        for (Expr& g : gb) {
          g = rw_using(rw_using, g);
        }
        sel.SetGroupBy(std::move(gb));
        auto ob = sel.OrderBy();
        for (auto& t : ob) {
          t.expression = rw_using(rw_using, t.expression);
        }
        sel.SetOrderBy(std::move(ob));
        sel.SetSources(std::move(srcs));
        clear_plan_cache_candidate();
      }
    }
  }
  const bool outer_bridge_slice_eff = [&] {
    for (size_t i = 0; i < sel.Sources().size(); ++i) {
      const SelSrc& s = sel.Sources()[i];
      if (!s.using_columns.empty() || s.from_nested_join) {
        return false;
      }
      if (!s.join_condition || !IsOuterJoinType(s.join_type)) {
        continue;
      }
      if (i == 0 || NeedsRelationalEvaluation(s.join_condition)) {
        return false;
      }
    }
    return true;
  }();
  const bool sources_effectively_plain =
      rg::all_of(sel.Sources(), [&](const SelSrc& s) {
        const bool ld =
            s.query && !s.alias.empty() && derived_plans.contains(s.alias);
        return (!s.query || ld) && !s.unnest && !s.is_lateral &&
               (!s.table.empty() || ld);
      });
  if (sel.WithQueries().empty() && sources_effectively_plain) {
    if (Status gc =
            ValidateGroupedSelectColumns(sel, ctx, &lifted, &derived_plans);
        !gc.ok()) {
      last_error_ = gc.GetMessage();
      return gc;
    }
  }
  if (TryEliminatePrimaryKeyGroupBy(&sel, ctx)) {
    clear_plan_cache_candidate();
  }
  const auto touches_query_expr = [](const Expr& e) {
    return e && rd::ContainsQuery(e);
  };
  const bool has_star_modifiers = rg::any_of(
      sel.SelectList(),
      [](const NamedExpr& i) { return i.star_modifiers != nullptr; });
  const bool where_has_query = touches_query_expr(sel.WhereClause());
  if (where_has_query) {
    clear_plan_cache_candidate();
  }
  const bool has_windows = rd::HasWindowFunctions(sel);
  const bool select_has_agg = HasAnySelectAggregate(sel);
  {
    const bool has_grouping =
        !sel.GroupBy().empty() || sel.Having() || select_has_agg;
    if (has_grouping && has_windows && !has_table_sample &&
        sel.WithQueries().empty() && sources_effectively_plain &&
        outer_bridge_slice_eff && !has_star_modifiers && database_ != nullptr) {
      SelStmt inner_agg;
      inner_agg.SetSources(sel.Sources());
      inner_agg.SetWhereClause(sel.WhereClause());
      inner_agg.SetGroupBy(sel.GroupBy());
      Expr inner_having = sel.Having();
      if (inner_having) {
        unordered_map<string, Expr> raw_aliases;
        for (const NamedExpr& ne : sel.SelectList()) {
          if (!ne.name.empty() && ne.expression &&
              !ExpressionContainsWindow(ne.expression)) {
            raw_aliases.emplace(AsciiToLower(ne.name), ne.expression);
          }
        }
        auto subst_having = [&](auto&& self, const Expr& e) -> Expr {
          if (!e || e->Type() == TT::kQueryExp) {
            return e;
          }
          if (e->Type() == TT::kColumnValue && AsCol(e).schema.empty() &&
              AsCol(e).name != "*") {
            if (auto it = raw_aliases.find(AsciiToLower(AsCol(e).name));
                it != raw_aliases.end()) {
              return it->second;
            }
          }
          vector<Expr> kids = ExpressionChildren(e);
          bool ch = false;
          for (Expr& k : kids) {
            Expr nk = self(self, k);
            if (nk != k) {
              k = std::move(nk);
              ch = true;
            }
          }
          return ch ? WithExpressionChildren(e, std::move(kids)) : e;
        };
        inner_having = subst_having(subst_having, inner_having);
      }
      inner_agg.SetHaving(std::move(inner_having));
      inner_agg.SetGroupAll(sel.IsGroupAll());
      vector<NamedExpr> inner_select;
      unordered_map<string, string> expr_to_alias;
      auto intern_inner = [&](const Expr& e, const char* prefix) -> Expr {
        const string key = e->ToString();
        auto [it, ins] = expr_to_alias.emplace(key, string{});
        if (ins) {
          it->second = string(prefix) + to_string(inner_select.size());
          inner_select.emplace_back(it->second, e);
        }
        return ColumnValueExp(CN("__tinylamb_agg_win", it->second));
      };
      auto rewrite_for_win = [&](auto&& self, const Expr& e) -> Expr {
        if (!e || e->Type() == TT::kQueryExp) {
          return e;
        }
        if (e->Type() == TT::kAggregateExp) {
          return intern_inner(e, "__tinylamb_gw_agg_");
        }
        if (e->Type() == TT::kColumnValue) {
          if (AsCol(e).name == "*") {
            return e;
          }
          return intern_inner(e, "__tinylamb_gw_col_");
        }
        vector<Expr> kids = ExpressionChildren(e);
        bool ch = false;
        for (Expr& k : kids) {
          Expr nk = self(self, k);
          if (nk != k) {
            k = std::move(nk);
            ch = true;
          }
        }
        return ch ? WithExpressionChildren(e, std::move(kids)) : e;
      };
      unordered_map<string, Expr> rewritten_select_aliases;
      vector<NamedExpr> outer_sel = sel.SelectList();
      for (NamedExpr& ne : outer_sel) {
        ne.expression = rewrite_for_win(rewrite_for_win, ne.expression);
        if (!ne.name.empty() && ne.expression) {
          rewritten_select_aliases.emplace(AsciiToLower(ne.name),
                                           ne.expression);
        }
      }
      auto rewrite_outer_clause = [&](auto&& self, const Expr& e) -> Expr {
        if (!e || e->Type() == TT::kQueryExp) {
          return e;
        }
        if (e->Type() == TT::kColumnValue && AsCol(e).schema.empty() &&
            AsCol(e).name != "*") {
          if (auto it =
                  rewritten_select_aliases.find(AsciiToLower(AsCol(e).name));
              it != rewritten_select_aliases.end()) {
            return it->second;
          }
        }
        if (e->Type() == TT::kAggregateExp) {
          return intern_inner(e, "__tinylamb_gw_agg_");
        }
        if (e->Type() == TT::kColumnValue) {
          if (AsCol(e).name == "*") {
            return e;
          }
          return intern_inner(e, "__tinylamb_gw_col_");
        }
        vector<Expr> kids = ExpressionChildren(e);
        bool ch = false;
        for (Expr& k : kids) {
          Expr nk = self(self, k);
          if (nk != k) {
            k = std::move(nk);
            ch = true;
          }
        }
        return ch ? WithExpressionChildren(e, std::move(kids)) : e;
      };
      Expr outer_qual = sel.Qualify() ? rewrite_outer_clause(
                                            rewrite_outer_clause, sel.Qualify())
                                      : Expr{};
      vector<SelStmt::OrderByTerm> outer_ord = sel.OrderBy();
      for (auto& t : outer_ord) {
        t.expression = rewrite_outer_clause(rewrite_outer_clause, t.expression);
      }
      if (inner_select.empty()) {
        inner_select.emplace_back("__tinylamb_gw_dummy",
                                  ConstantValueExp(Value(int64_t{1})));
      }
      if (!inner_select.empty()) {
        if (inner_agg.Having()) {
          unordered_map<string, Expr> orig_select_aliases;
          for (const NamedExpr& ne : sel.SelectList()) {
            if (!ne.name.empty() && ne.expression &&
                !ExpressionContainsWindow(ne.expression)) {
              orig_select_aliases.emplace(AsciiToLower(ne.name), ne.expression);
            }
          }
          if (!orig_select_aliases.empty()) {
            auto expand_having_alias = [&](auto&& self, const Expr& e) -> Expr {
              if (!e || e->Type() == TT::kQueryExp) {
                return e;
              }
              if (e->Type() == TT::kColumnValue && AsCol(e).schema.empty() &&
                  AsCol(e).name != "*") {
                if (auto it =
                        orig_select_aliases.find(AsciiToLower(AsCol(e).name));
                    it != orig_select_aliases.end()) {
                  return it->second;
                }
              }
              vector<Expr> kids = ExpressionChildren(e);
              bool ch = false;
              for (Expr& k : kids) {
                Expr nk = self(self, k);
                if (nk != k) {
                  k = std::move(nk);
                  ch = true;
                }
              }
              return ch ? WithExpressionChildren(e, std::move(kids)) : e;
            };
            inner_agg.SetHaving(
                expand_having_alias(expand_having_alias, inner_agg.Having()));
          }
        }
        inner_agg.SetSelectList(std::move(inner_select));
        SqlEngine agg_engine(*database_);
        agg_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
        agg_engine.inherited_shared_ctes_ = inherited_shared_ctes_;
        for (const auto& [da, dp] : derived_plans) {
          if (dp) {
            agg_engine.inherited_shared_ctes_[da] = dp;
          }
        }
        vector<SelSrc> agg_srcs = inner_agg.Sources();
        for (SelSrc& s : agg_srcs) {
          if (s.query && !s.alias.empty() && derived_plans.contains(s.alias)) {
            s.table = s.alias;
            s.query.reset();
          }
        }
        inner_agg.SetSources(std::move(agg_srcs));
        Plan agg_plan;
        if (agg_engine
                .BuildSelectPlan(ctx, make_unique<SelStmt>(inner_agg),
                                 &agg_plan)
                .ok() &&
            agg_plan != nullptr) {
          derived_plans.clear();
          derived_plans.emplace(
              "__tinylamb_agg_win",
              make_shared<RelationRenamePlan>(std::move(agg_plan),
                                              "__tinylamb_agg_win", ""));
          SelSrc agg_src;
          agg_src.alias = "__tinylamb_agg_win";
          agg_src.query = make_shared<SelStmt>();
          sel.SetSources({std::move(agg_src)});
          sel.SetWhereClause(nullptr);
          sel.SetGroupBy({});
          sel.SetHaving(nullptr);
          sel.SetGroupAll(false);
          sel.SetSelectList(std::move(outer_sel));
          sel.SetQualify(std::move(outer_qual));
          sel.SetOrderBy(std::move(outer_ord));
          clear_plan_cache_candidate();
        }
      }
    }
    const bool remaining_table_sample = rg::any_of(
        sel.Sources(), [](const SelSrc& s) { return s.sample.has_value(); });
    if (!remaining_table_sample && has_grouping && !simple_count_star &&
        !has_windows && sel.WithQueries().empty() &&
        sources_effectively_plain && outer_bridge_slice_eff &&
        !has_star_modifiers) {
      if (rg::none_of(sel.Sources(), [](const SelSrc& s) {
            return IsOuterJoinType(s.join_type);
          })) {
        vector<NamedExpr> sel_items = sel.SelectList();
        bool rewrote_nn_count = false;
        for (NamedExpr& item : sel_items) {
          if (!item.expression ||
              item.expression->Type() != TT::kAggregateExp) {
            continue;
          }
          const auto& agg = AsAgg(item.expression);
          if (agg.GetType() != AggregationType::kCount || agg.Distinct() ||
              agg.HasWhereFilter() || agg.HasInnerGroupBy() ||
              agg.NeedsGroupContext() || !agg.Child() || !IsCol(agg.Child())) {
            continue;
          }
          const CN& col = AsCol(agg.Child());
          if (col.name.empty() || col.name == "*") {
            continue;
          }
          int matches = 0;
          bool is_not_null = false;
          for (const SelSrc& src : sel.Sources()) {
            if (!col.schema.empty() &&
                !SourceMatchesQualifier(src, col.schema)) {
              continue;
            }
            shared_ptr<Table> holder;
            const Schema* s =
                ResolveSourceSchema(src, ctx, &lifted, &derived_plans, &holder);
            if (!s) {
              continue;
            }
            const int off = s->Offset(CN("", col.name));
            if (off >= 0) {
              ++matches;
              is_not_null = s->GetColumn(static_cast<size_t>(off)).IsNotNull();
            }
          }
          if (matches == 1 && is_not_null) {
            item.expression =
                AggregateExpressionExp(AggregationType::kCount, Expr{});
            rewrote_nn_count = true;
          }
        }
        if (rewrote_nn_count) {
          sel.SetSelectList(std::move(sel_items));
        }
      }
      return ExecuteGroupedSelect(sel, ctx, &lifted, &derived_plans,
                                  derived_plan_out);
    }
  }
  const bool touches_query =
      where_has_query || rg::any_of(sel.SelectList(), [&](const auto& i) {
        return touches_query_expr(i.expression);
      });
  if (touches_query) {
    clear_plan_cache_candidate();
  }
  const bool has_plain_cte = rg::any_of(sel.WithQueries(), [&](const auto& kv) {
    return !sel.IsRecursiveWith(kv.first);
  });
  const bool pure_recursive = !sel.WithQueries().empty() && has_recursive_cte &&
                              !has_plain_cte && !touches_query;
  if ((has_unnest || has_lateral || pure_recursive) &&
      !unnest_join_needs_relational && !lateral_or_rec_needs_relational) {
    StatusOr<Executor> unnest_exec =
        ExecuteUnnestSelect(sel, ctx, derived_plan_out);
    if (unnest_exec.HasValue()) {
      return unnest_exec;
    }
    if (unnest_exec.GetStatus() != Status::kNotImplemented) {
      last_error_ = StrOf(unnest_exec.GetStatus());
      return unnest_exec.GetStatus();
    }
  }
  const bool multi_relation = sel.Sources().size() > 1;
  const bool has_aggregate =
      select_has_agg || rd::ContainsAggregate(sel.Having());

  QueryData query;
  query.require_row_position_ = for_update;
  if (for_update) {
    query.wait_for_write_intent_ =
        for_update_wait_mode_ != ForUpdateWaitMode::kNoWait;
  }
  // Stamp literals in SQL-text order before conjunct reordering.
  SqlLiteralSlots literal_slots;
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && sel.WithQueries().empty() &&
      !sel.HasDistinctOn() && !HasSetOps(sel)) {
    literal_slots.parameters = &plan_cache_parameters_;
  }
  vector<Expr> slotted_select;
  vector<size_t> slotted_select_cursor_start;
  slotted_select.reserve(sel.SelectList().size());
  slotted_select_cursor_start.reserve(sel.SelectList().size());
  for (const NamedExpr& item : sel.SelectList()) {
    slotted_select_cursor_start.push_back(literal_slots.cursor);
    slotted_select.push_back(literal_slots.Apply(item.expression));
  }
  vector<Expr> slotted_joins;
  slotted_joins.reserve(sel.Sources().size());
  vector<optional<TableSampleSpec>> slotted_samples;
  slotted_samples.reserve(sel.Sources().size());
  for (const SelSrc& source : sel.Sources()) {
    if (source.query != nullptr) {
      literal_slots.ok = false;
    }
    if (source.sample) {
      TableSampleSpec sample = *source.sample;
      sample.size = literal_slots.Apply(sample.size);
      for (Expr& partition : sample.partition_by) {
        partition = literal_slots.Apply(partition);
      }
      if (sample.repeatable_seed) {
        sample.repeatable_seed = literal_slots.Apply(*sample.repeatable_seed);
      }
      slotted_samples.emplace_back(std::move(sample));
    } else {
      slotted_samples.emplace_back(nullopt);
    }
    slotted_joins.push_back(literal_slots.Apply(source.join_condition));
  }
  const Expr slotted_where = literal_slots.Apply(sel.WhereClause());
  const auto consume_ordinal = [&](size_t ord, bool extra_ok) {
    if (!literal_slots.ok || literal_slots.parameters == nullptr) {
      return false;
    }
    const auto& params = *literal_slots.parameters;
    if (extra_ok && literal_slots.cursor < params.size() &&
        params[literal_slots.cursor].type == VT::kInt64 &&
        std::cmp_equal(params[literal_slots.cursor].value.int_value, ord)) {
      ++literal_slots.cursor;
      return true;
    }
    literal_slots.ok = false;
    return false;
  };
  const auto& group_ordinals = sel.GroupByOrdinals();
  for (size_t i = 0; i < sel.GroupBy().size(); ++i) {
    const size_t ord = i < group_ordinals.size() ? group_ordinals[i] : 0;
    if (ord > 0) {
      (void)consume_ordinal(ord, true);
    } else {
      (void)literal_slots.Apply(sel.GroupBy()[i]);
    }
  }
  (void)literal_slots.Apply(sel.Having());
  const Expr slotted_qualify = literal_slots.Apply(sel.Qualify());
  vector<Expr> slotted_order;
  slotted_order.reserve(sel.OrderBy().size());
  for (const auto& term : sel.OrderBy()) {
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
  Expr where = use_sql_slots ? slotted_where : sel.WhereClause();
  {
    const uint64_t db_id = database_->CatalogInstanceId();
    unordered_map<string, string> cte_protos;
    unordered_set<string> cte_scalars;
    for (const auto& [cte_name, cte_stmt] : sel.WithQueries()) {
      if (!cte_stmt) {
        continue;
      }
      if (string pt = ExtractProtoValueTableTypeFromSelect(*cte_stmt, db_id,
                                                           &cte_protos);
          !pt.empty()) {
        cte_protos[AsciiToLower(cte_name)] = std::move(pt);
      } else if (IsScalarValueTableSelect(*cte_stmt)) {
        cte_scalars.insert(AsciiToLower(cte_name));
      }
    }
    for (const SelSrc& src : sel.Sources()) {
      const string rel = SourceEffectiveName(src);
      if (rel.empty()) {
        continue;
      }
      if (src.query) {
        if (string pt = ExtractProtoValueTableTypeFromSelect(*src.query, db_id,
                                                             &cte_protos);
            !pt.empty()) {
          query.proto_value_table_types_.emplace(rel, std::move(pt));
        } else if (IsScalarValueTableSelect(*src.query)) {
          query.scalar_value_relations_.insert(rel);
        }
        continue;
      }
      if (src.table.empty()) {
        continue;
      }
      const string lower = AsciiToLower(src.table);
      if (const auto it = cte_protos.find(lower); it != cte_protos.end()) {
        query.proto_value_table_types_.emplace(rel, it->second);
        query.proto_value_table_types_.emplace(lower, it->second);
        continue;
      }
      if (cte_scalars.contains(lower)) {
        query.scalar_value_relations_.insert(rel);
        continue;
      }
      string phys;
      if (auto reg = LookupProtoTypeForTable(db_id, src.table, &phys)) {
        query.proto_value_table_types_.emplace(rel, *reg);
        query.proto_value_table_types_.emplace(AsciiToLower(phys), *reg);
      }
    }
  }
  bool outer_first = false;
  RETURN_IF_FAIL(PopulateFromSources(&query, sel, &where, &last_error_,
                                     use_sql_slots ? &slotted_joins : nullptr,
                                     use_sql_slots ? &slotted_samples : nullptr,
                                     &outer_first));
  if (outer_first) {
    return Fail(&last_error_, SC::kInvalidArgument,
                "first FROM source cannot have an outer JOIN condition");
  }
  query.where_ = where ? where : ConstantValueExp(Value(true));
  query.lifted_ctes_ = lifted;
  query.derived_plans_ = std::move(derived_plans);
  query.qualify_ = use_sql_slots ? slotted_qualify : sel.Qualify();
  query.select_.reserve(sel.SelectList().size());
  for (size_t item_index = 0; item_index < sel.SelectList().size();
       ++item_index) {
    const NamedExpr& item = sel.SelectList()[item_index];
    NamedExpr copied = item;
    if (use_sql_slots) {
      copied.expression = slotted_select[item_index];
    }
    // Clear unaliased `o.key` name so ProjectionPlan preserves qualification.
    if (IsCol(copied.expression) &&
        copied.name == AsCol(copied.expression).name) {
      copied.name.clear();
    }
    query.select_.push_back(std::move(copied));
  }
  // Expand "*" here so visible_columns matches the expanded output width.
  {
    vector<NamedExpr> expanded;
    bool has_star = false;
    string unknown_star_qualifier;
    for (const NamedExpr& item : query.select_) {
      bool wrapped = false;
      const Expr star_expr = UnwrapValueTableStar(
          item.expression, /*allow_proto_new=*/false, &wrapped);
      if (!IsStarColumn(star_expr)) {
        expanded.push_back(item);
        continue;
      }
      if (item.star_modifiers && wrapped) {
        return FailCode(
            &last_error_, Status::kInvalidArgument,
            "SELECT * EXCEPT/REPLACE cannot be combined with SELECT AS VALUE");
      }
      const CN& column = AsCol(star_expr);
      has_star = true;
      bool matched_relation = false;
      unordered_set<string> res_ex, res_rep;
      for (const string& relation : query.from_) {
        const auto aliased = query.aliases_.find(relation);
        const string& physical =
            aliased == query.aliases_.end() ? relation : aliased->second;
        if (!column.schema.empty() && column.schema != relation &&
            column.schema != physical) {
          continue;
        }
        const auto src_it = rg::find_if(sel.Sources(), [&](const SelSrc& s) {
          return s.alias == relation;
        });
        const SelSrc* matched_src =
            src_it != sel.Sources().end() ? &*src_it : nullptr;
        const TableSampleSpec* sample_spec =
            (matched_src != nullptr) && matched_src->sample
                ? &*matched_src->sample
                : nullptr;
        const auto append_weight = [&] {
          if (sample_spec && sample_spec->with_weight) {
            expanded.emplace_back(
                sample_spec->weight_alias,
                ColumnValueExp(CN(relation, sample_spec->weight_alias)));
          }
        };
        const Schema* src_schema = nullptr;
        bool is_leaf = false;
        shared_ptr<Table> table_holder;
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
        if (src_schema->ColumnCount() == 1) {
          string proto_type;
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
              rg::none_of(*fields, &ProtoFieldSchema::is_message)) {
            if (item.star_modifiers) {
              return FailCode(
                  &last_error_, Status::kInvalidArgument,
                  "SELECT * EXCEPT/REPLACE over this table is not supported");
            }
            const CN base(relation, src_schema->GetColumn(0).Name().name);
            for (const ProtoFieldSchema& field : *fields) {
              expanded.emplace_back(
                  field.name,
                  FunctionCallExp(
                      "__get_field_safe",
                      {ColumnValueExp(base),
                       ConstantValueExp(Value(string(field.name)))}));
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
                CN(relation, src_schema->GetColumn(i).Name().name));
          }
        }
        append_weight();
      }
      if (item.star_modifiers &&
          !CheckStarModifiers(*item.star_modifiers, res_ex, res_rep,
                              &last_error_)) {
        return Status::kInvalidArgument;
      }
      if (!column.schema.empty() && !matched_relation &&
          unknown_star_qualifier.empty()) {
        unknown_star_qualifier = column.schema;
      }
    }
    if (!unknown_star_qualifier.empty()) {
      return Fail(&last_error_, SC::kNotExists,
                  "unknown relation in select list: " + unknown_star_qualifier);
    }
    if (has_star && !expanded.empty()) {
      query.select_ = std::move(expanded);
      result_column_names_.clear();
      if (has_table_sample) {
        result_column_types_.clear();
        result_columns_.clear();
      }
      result_column_names_.reserve(query.select_.size());
      for (const NamedExpr& item : query.select_) {
        if (!item.name.empty()) {
          result_column_names_.push_back(item.name);
        } else if (item.expression &&
                   item.expression->Type() == TT::kColumnValue) {
          result_column_names_.push_back(AsCol(item.expression).name);
        } else {
          result_column_names_.push_back(
              item.expression ? item.expression->ToString() : "?");
        }
      }
    }
  }
  // Resolve deferred ORDER BY ordinals now that `*` is expanded.
  vector<bool> resolved_ordinal_here(sel.OrderBy().size(), false);
  if (!sel.OrderBy().empty()) {
    auto orders = sel.OrderBy();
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
        return FailCode(&last_error_, Status::kInvalidArgument,
                        "ORDER BY ordinal out of range");
      }
      if (!po->InRange(query.select_.size())) {
        continue;
      }
      const Expr& target = query.select_[po->Index()].expression;
      if (target && !IsStarColumn(target)) {
        order.expression = po->Apply(target);
        order.ordinal_resolved = true;
        resolved_ordinal_here[i] = true;
        changed = true;
      }
    }
    if (changed) {
      sel.SetOrderBy(std::move(orders));
    }
  }
  const size_t visible_columns = query.select_.size();
  vector<Expr> sort_expressions;
  vector<bool> sort_ascending;
  bool order_needs_projection_binding = false;
  sort_expressions.reserve(sel.OrderBy().size());
  for (size_t i = 0; i < sel.OrderBy().size(); ++i) {
    auto order = sel.OrderBy()[i];
    if (use_sql_slots && !resolved_ordinal_here[i]) {
      order.expression = slotted_order[i];
    }
    if (!order.expression) {
      return StatusError(SC::kInvalidArgument,
                         "ORDER BY item requires an expression");
    }
    if (!order.ordinal_resolved) {
      if (auto po = ParseOrderByOrdinal(order.expression);
          po && (po->collation_spec || po->ordinal >= 1)) {
        if (!po->InRange(query.select_.size()) ||
            !query.select_[po->Index()].expression) {
          return StatusError(SC::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        order.expression =
            po->Apply(query.select_[po->Index()].expression, order.expression);
        order.ordinal_resolved = true;
      }
    }
    if (order.expression->Type() != TT::kColumnValue) {
      order.expression = MapExpression(
          order.expression, [](const Expr&) { return true; },
          [&](const Expr& n) -> Expr {
            if (!n || n->Type() != TT::kColumnValue) {
              return n;
            }
            const CN& cn = AsCol(n);
            if (!cn.schema.empty() || cn.name == "*") {
              return n;
            }
            for (const auto& [rel_k, tbl_v] : ctx.tables_) {
              (void)rel_k;
              if (tbl_v && tbl_v->GetSchema().Offset(cn) >= 0) {
                return n;
              }
            }
            for (const auto& [der_k, der_p] : query.derived_plans_) {
              (void)der_k;
              if (der_p && der_p->GetSchema().Offset(cn) >= 0) {
                return n;
              }
            }
            for (const NamedExpr& item : query.select_) {
              if (!item.name.empty() && EqCi(item.name, cn.name) &&
                  item.expression) {
                return item.expression;
              }
            }
            return n;
          });
    }
    order_needs_projection_binding =
        order_needs_projection_binding ||
        order.expression->Type() != TT::kColumnValue;
    query.order_expressions_.push_back(order.expression);
    query.order_ascending_.push_back(order.ascending);
    if (NamedExpr* selected =
            MatchProjectionForOrder(query.select_, order.expression)) {
      const auto sel_idx = static_cast<size_t>(selected - query.select_.data());
      if (order.expression->Type() == TT::kColumnValue &&
          AsCol(order.expression).schema.empty() &&
          selected->expression->ToString() != order.expression->ToString()) {
        query.order_expressions_.back() = selected->expression;
        order_needs_projection_binding = true;
      }
      if (!selected->name.empty()) {
        sort_expressions.push_back(ColumnValueExp(CN(selected->name)));
        if (sel_idx >= visible_columns) {
          query.order_expressions_.back() = sort_expressions.back();
        }
        order_needs_projection_binding = true;
      } else if (selected->expression &&
                 selected->expression->Type() != TT::kColumnValue) {
        selected->name = "$sort" + to_string(sel_idx);
        sort_expressions.push_back(ColumnValueExp(CN(selected->name)));
        order_needs_projection_binding = true;
      } else {
        sort_expressions.push_back(order.expression);
      }
    } else {
      const string hidden = "$order" + to_string(i);
      query.select_.emplace_back(hidden, order.expression);
      query.order_expressions_.back() = ColumnValueExp(hidden);
      sort_expressions.push_back(ColumnValueExp(hidden));
    }
    sort_ascending.push_back(order.ascending);
    query.order_nulls_first_.push_back(order.nulls_first);
  }
  vector<Expr> distinct_on_exprs;
  if (sel.HasDistinctOn()) {
    unordered_map<string, Expr> alias_map;
    for (size_t i = 0; i < visible_columns && i < query.select_.size(); ++i) {
      if (!query.select_[i].name.empty() && query.select_[i].expression) {
        alias_map.emplace(AsciiToLower(query.select_[i].name),
                          query.select_[i].expression);
      }
    }
    auto subst_aliases = [&](auto&& self, const Expr& e) -> Expr {
      if (!e) {
        return e;
      }
      if (IsBareCol(e)) {
        if (auto it = alias_map.find(AsciiToLower(AsCol(e).name));
            it != alias_map.end()) {
          return it->second;
        }
        return e;
      }
      vector<Expr> kids = ExpressionChildren(e);
      bool ch = false;
      for (Expr& k : kids) {
        Expr nk = self(self, k);
        if (nk != k) {
          k = std::move(nk);
          ch = true;
        }
      }
      return ch ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    distinct_on_exprs.reserve(sel.DistinctOn().size());
    for (size_t i = 0; i < sel.DistinctOn().size(); ++i) {
      Expr don = sel.DistinctOn()[i];
      if (NamedExpr* selected = MatchProjectionForOrder(query.select_, don)) {
        if (!selected->name.empty()) {
          distinct_on_exprs.push_back(ColumnValueExp(CN(selected->name)));
        } else if (IsCol(selected->expression)) {
          distinct_on_exprs.push_back(selected->expression);
        } else {
          const auto sel_idx =
              static_cast<size_t>(selected - query.select_.data());
          selected->name = "$don" + to_string(sel_idx);
          distinct_on_exprs.push_back(ColumnValueExp(CN(selected->name)));
        }
      } else {
        Expr bound = subst_aliases(subst_aliases, don);
        const string hidden = "$don" + to_string(i);
        query.select_.emplace_back(hidden, std::move(bound));
        distinct_on_exprs.push_back(ColumnValueExp(CN(hidden)));
      }
    }
  }
  // Drop plan-side ordering for bare SELECT-list aliases so Sort is not pushed
  // below the projection that defines the alias; also hide LIMIT in that case
  // (and for DISTINCT / WITH TIES / DISTINCT ON) so truncation never precedes
  // dedup/sort.
  const bool order_by_output_alias =
      rg::any_of(sel.OrderBy(), [&](const SelStmt::OrderByTerm& term) {
        if (!IsBareCol(term.expression)) {
          return false;
        }
        const string& tname = AsCol(term.expression).name;
        const string tstr = term.expression->ToString();
        return rg::any_of(sel.SelectList(), [&](const NamedExpr& item) {
          return !item.name.empty() && item.expression &&
                 item.expression->ToString() != tstr && EqCi(item.name, tname);
        });
      });
  if (order_by_output_alias || sel.HasDistinctOn()) {
    ClearOrder(query);
    order_needs_projection_binding = true;
  } else if (order_needs_projection_binding) {
    query.order_ascending_ = sort_ascending;
  }
  query.distinct_ = sel.Distinct() && visible_columns == query.select_.size();
  const bool hide_limit = sel.Distinct() || order_by_output_alias ||
                          sel.WithTies() || sel.HasDistinctOn() ||
                          (sel.HasLimit() && sel.Limit() == 0);
  query.limit_count_ = hide_limit ? 0 : sel.Limit();
  query.limit_offset_ = hide_limit ? 0 : sel.Offset();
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
    last_error_ = "Optimizer::Optimize failed: " + StrOf(plan_or.GetStatus());
    return plan_or.GetStatus();
  }
  Plan plan = std::move(plan_or.Value());
  const bool needs_distinct =
      sel.Distinct() &&
      !ProjectionContainsUniqueKey(plan, query.select_, visible_columns) &&
      !plan->EnforcesDistinct();
  if (derived_plan_out != nullptr) {
    if ((sel.WithTies() && (sel.HasLimit() || sel.Offset() != 0)) ||
        (needs_distinct && visible_columns != query.select_.size())) {
      return Status::kNotImplemented;
    }
    Plan result = std::move(plan);
    if (needs_distinct && !sel.HasDistinctOn()) {
      result = make_shared<DistinctPlan>(std::move(result));
    }
    const vector<Expr>& ordering_keys = order_needs_projection_binding
                                            ? sort_expressions
                                            : query.order_expressions_;
    if (!sel.OrderBy().empty() &&
        !result->IsOrderedBy(ordering_keys, query.order_ascending_,
                             query.order_nulls_first_)) {
      vector<SortKey> keys;
      keys.reserve(sel.OrderBy().size());
      for (size_t i = 0; i < sel.OrderBy().size(); ++i) {
        keys.push_back(SortKey{
            .expression = sort_expressions[i],
            .ascending = static_cast<bool>(sort_ascending[i]),
            .nulls_first = sel.OrderBy()[i].nulls_first,
            .collation = CollationOfExpression(sort_expressions[i]),
        });
      }
      result = make_shared<SortPlan>(std::move(result), std::move(keys));
    }
    if (sel.HasDistinctOn()) {
      result = make_shared<DistinctPlan>(std::move(result), sel.DistinctOn());
    }
    if ((sel.HasLimit() || sel.Offset() != 0) &&
        !result->EnforcesLimit(sel.Limit(), sel.Offset())) {
      result =
          make_shared<LimitPlan>(std::move(result), sel.Limit(), sel.Offset());
    }
    if (wrap_as_struct) {
      result = make_shared<ProjectionPlan>(
          std::move(result),
          BuildAsStructProjection(result->GetSchema(), visible_columns,
                                  result_column_names_));
    } else if (visible_columns != query.select_.size()) {
      vector<NamedExpr> visible;
      visible.reserve(visible_columns);
      for (size_t i = 0; i < visible_columns; ++i) {
        visible.emplace_back(result->GetSchema().GetColumn(i).Name());
      }
      result =
          make_shared<ProjectionPlan>(std::move(result), std::move(visible));
    }
    *derived_plan_out = std::move(result);
    return Executor{};
  }
  Plan exec_plan = plan;
  if (needs_distinct) {
    Plan scan_plan = plan;
    vector<NamedExpr> distinct_items;
    while (const auto* proj =
               dynamic_cast<const ProjectionPlan*>(scan_plan.get())) {
      distinct_items = proj->Columns();
      scan_plan = proj->GetSource();
    }
    if (distinct_items.empty()) {
      distinct_items = sel.SelectList();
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
        distinct_items[0].expression->Type() == TT::kColumnValue) {
      const CN dcol = AsCol(distinct_items[0].expression);
      const int offset = scan_table->GetSchema().Offset(dcol);
      if (offset >= 0 && index_only->GetIndex().sc_.key_.front() ==
                             static_cast<slot_t>(offset)) {
        vector<NamedExpr> items;
        items.emplace_back(dcol.name, ColumnValueExp(dcol));
        exec_plan = make_shared<SkipScanDistinctPlan>(
            *scan_table, index_only->GetIndex(), index_only->GetStats(),
            index_only->IsAscending(), std::move(items), plan->GetSchema());
      }
    }
  }
  const vector<Expr>& ordering_keys = order_needs_projection_binding
                                          ? sort_expressions
                                          : query.order_expressions_;
  vector<KeySpec> post_sort_keys;
  post_sort_keys.reserve(sel.OrderBy().size());
  for (size_t i = 0; i < sel.OrderBy().size(); ++i) {
    post_sort_keys.push_back(MakeSortKeySpec(
        sort_expressions[i], static_cast<bool>(sort_ascending[i]),
        sel.OrderBy()[i].nulls_first));
  }
  ASSIGN_OR_RETURN(
      Executor, executor,
      LowerSelectPlanExecutor(
          exec_plan, ctx, needs_distinct && exec_plan == plan, ordering_keys,
          query.order_ascending_, query.order_nulls_first_, post_sort_keys,
          sel.HasLimit(), sel.Limit(), sel.Offset(), sel.WithTies(),
          visible_columns, query.select_.size(),
          /*keep_plan_explain_text=*/false, capture_pipeline_explain_,
          MakeSubqueryExecutor(), distinct_on_exprs, wrap_as_struct,
          result_column_names_));
  if (wrap_as_struct) {
    result_column_names_ = {""};
    result_column_types_ = {VT::kStruct};
    result_columns_ = {Column("", VT::kStruct)};
  } else {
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
          result_column_names_.size() == sel.SelectList().size();
      for (size_t c = 0; c < result_column_types_.size(); ++c) {
        if (result_column_types_[c] == VT::kNull) {
          result_column_types_[c] = declared_cast_type(c);
        }
        if (same_width && c < result_columns_.size()) {
          EnrichColumnFromExpr(sel.SelectList()[c].expression, nullptr,
                               &result_columns_[c], &result_column_types_[c]);
        }
      }
    }
  }
  if (!plan_cache_fingerprint_.empty() && !multi_relation &&
      query.derived_plans_.empty() && !clustered_order_before &&
      !AnyResolvedTableHasClusteredOrder(ctx)) {
    auto shape = make_shared<CompiledPlan::SelectShape>();
    shape->column_names = result_column_names_;
    if (slotted_select.size() == sel.SelectList().size()) {
      vector<Expr> name_exprs(result_column_names_.size());
      bool any_parametric = false;
      for (size_t i = 0; i < result_column_select_index.size() &&
                         i < result_column_names_.size();
           ++i) {
        if (result_column_select_index[i].has_value()) {
          const size_t idx = *result_column_select_index[i];
          if (idx < slotted_select.size() && slotted_select[idx] &&
              ContainsParameterSlot(slotted_select[idx])) {
            Expr candidate;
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
    // Capture effective ordering_keys (not cleared logical keys) for replay.
    shape->order_expressions = ordering_keys;
    if (order_by_output_alias) {
      shape->order_ascending = sort_ascending;
      shape->order_nulls_first.clear();
      shape->order_nulls_first.reserve(sel.OrderBy().size());
      for (const SelStmt::OrderByTerm& term : sel.OrderBy()) {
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
    shape->has_limit = sel.HasLimit();
    shape->with_ties = sel.WithTies();
    shape->limit = sel.Limit();
    shape->offset = sel.Offset();
    shape->visible_columns = visible_columns;
    shape->final_select_size = query.select_.size();
    auto compiled = make_shared<CompiledPlan>();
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
        for (Expr& expr : shape->column_name_expressions) {
          if (expr) {
            (void)CollectParameterSlots(&expr, &compiled->parameter_slots);
          }
        }
      }
    }
    compiled->plan = plan;
    compiled->retained_tables = CollectMapValues(ctx.tables_);
    compiled->retained_stats = CollectMapValues(ctx.stats_);
    compiled->select_shape = std::move(shape);
    // Share immutable bounded column reads and literal-free scalar aggregates
    // across workers (only the plan is shared; replays read current snapshots).
    const bool plain_single_table_read =
        !dml_fold_applied_ && !query.require_row_position_ &&
        compiled->parameter_slots.empty() && !plan->ContainsParameterSlots() &&
        sel.Sources().size() == 1 && plan->ScanSource() != nullptr &&
        plan->ScanSource()->GetSchema().Name() == sel.Sources()[0].table &&
        !sel.Sources()[0].query && !sel.Sources()[0].unnest &&
        !sel.Sources()[0].sample && !sel.Sources()[0].join_condition &&
        IsStrictFlat(sel) && !sel.Distinct() && sel.GroupBy().empty() &&
        (!query.where_ || (query.where_->Type() == TT::kConstantValue &&
                           AsConst(query.where_).Truthy()));
    const auto bare_col = [](const Expr& e) {
      return e && e->Type() == TT::kColumnValue;
    };
    const auto bare_item = [&](const NamedExpr& i) {
      return bare_col(i.expression);
    };
    const auto scalar_read_expr = [](auto&& self, const Expr& e) -> bool {
      if (!e) {
        return true;
      }
      const TypeTag t = e->Type();
      if (t == TT::kAggregateExp) {
        const auto& a = AsAgg(e);
        const auto k = a.GetType();
        if (a.HasWhereFilter() || a.NeedsGroupContext() ||
            a.HasInnerGroupBy() ||
            (k != AT::kCount && k != AT::kSum && k != AT::kMin &&
             k != AT::kMax && k != AT::kAvg)) {
          return false;
        }
      } else if (t != TT::kColumnValue && t != TT::kConstantValue &&
                 t != TT::kBinaryExp && t != TT::kUnaryExp) {
        return false;
      }
      return rg::all_of(ExpressionChildren(e),
                        [&](const auto& c) { return self(self, c); });
    };
    const bool is_bounded_read =
        sel.HasLimit() && !query.order_expressions_.empty() &&
        query.grouping_keys_.empty() &&
        rg::all_of(sel.SelectList(), bare_item) &&
        rg::all_of(query.order_expressions_, bare_col) &&
        rg::all_of(query.select_, bare_item);
    const bool is_scalar_agg =
        has_aggregate && compiled->parameters.empty() && !sel.HasLimit() &&
        sel.Offset() == 0 && query.order_expressions_.empty() &&
        rg::all_of(sel.SelectList(), [&](const auto& i) {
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

optional<Executor> SqlEngine::ServeFromPlanCache(
    TxnCtx& ctx, const string& fingerprint, const vector<Value>& parameters,
    bool require_immutable_exact_read) {
  if (HasSessionLocalDefinitions() || IsVolatileSpecializedPlan(fingerprint)) {
    return nullopt;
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
    return nullopt;
  }
  const auto evict = [&] {
    ForgetThreadCompiledPlan(fingerprint, opt_bits);
    if (from_global_cache) {
      PreparedPlanCache::Instance().Erase(fingerprint, opt_bits);
    }
  };
  if (compiled->retired.load(kRelaxed)) {
    evict();
    return nullopt;
  }
  if (CompliancePrimaryKeyMode() &&
      (compiled->kind == CompiledPlan::Kind::kInsert ||
       compiled->kind == CompiledPlan::Kind::kUpdate)) {
    return nullopt;
  }
  const auto same_incarnation = [&](const Table& expected) {
    return database_ != nullptr &&
           database_->IsCurrentIncarnation(expected.GetSchema().Name(),
                                           expected.IncarnationState());
  };
  const bool valid =
      rg::all_of(compiled->retained_tables,
                 [&](const auto& t) {
                   return t != nullptr && same_incarnation(*t);
                 }) &&
      (!compiled->table || same_incarnation(*compiled->table)) &&
      (!compiled->insert_shape || !compiled->insert_shape->table ||
       same_incarnation(*compiled->insert_shape->table));
  if (!valid) {
    Bump(PlanCacheStats().epoch_invalidations);
    evict();
    return nullopt;
  }
  if (compiled->kind != CompiledPlan::Kind::kInsert &&
      !compiled->parameter_slots.empty()) {
    if (AreParameterSlotsImmutable(*compiled) &&
        (compiled->plan == nullptr ||
         !compiled->plan->ContainsParameterSlots())) {
      // Clone immutable PreparedValues-backed slots instead of mutating.
      CompiledPlanPtr exec_compiled =
          CloneCompiledPlanForExecution(*compiled, parameters);
      if (!exec_compiled) {
        return nullopt;
      }
      if (from_global_cache) {
        RememberThreadCompiledPlan(fingerprint, compiled);
        from_global_cache = false;
      }
      compiled = std::move(exec_compiled);
    } else {
      // Never mutate embedded slots from global cache or live executors.
      if (from_global_cache ||
          compiled->active_executors.load(std::memory_order_acquire) > 0) {
        return nullopt;
      }
      if (!RebindPlanParameters(*compiled, parameters)) {
        return nullopt;
      }
    }
  } else if (compiled->kind != CompiledPlan::Kind::kInsert &&
             compiled->parameters != parameters) {
    Bump(PlanCacheStats().parameter_mismatches);
    return nullopt;
  }
  if (from_global_cache) {
    RememberThreadCompiledPlan(fingerprint, compiled);
  }
  auto finish_replay = [&](Executor exec) {
    Bump(PlanCacheStats().replays);
    return RetainCompiledPlan(std::move(exec), compiled);
  };
  try {
    switch (compiled->kind) {
      case CompiledPlan::Kind::kSelect: {
        auto served = ServeCompiledSelect(
            ctx, *compiled, capture_pipeline_explain_, MakeSubqueryExecutor());
        if (!served) {
          return nullopt;
        }
        last_statement_type_ = ST::kSelect;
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
        return finish_replay(make_shared<TimedSelectReuse>(
            std::move(*served), fingerprint, compiled));
      }
      case CompiledPlan::Kind::kInsert: {
        auto served = ServeCompiledInsert(ctx, *compiled, parameters);
        if (!served) {
          return nullopt;
        }
        last_statement_type_ = ST::kInsert;
        if (compiled->insert_shape) {
          last_dml_table_ = compiled->insert_shape->schema.Name();
        }
        return finish_replay(std::move(*served));
      }
      case CompiledPlan::Kind::kUpdate: {
        last_statement_type_ = ST::kUpdate;
        last_dml_table_ = compiled->table->GetSchema().Name();
        auto fk = ResolveForeignKeyChecks(ctx, *compiled->table);
        auto ref = ResolveReferencedByChecks(database_, ctx, *compiled->table);
        if (!fk.HasValue() || !ref.HasValue()) {
          break;
        }
        return finish_replay(make_shared<Update>(
            ctx.txn_, compiled->table.get(), compiled->plan->EmitExecutor(ctx),
            -1, false, fk.MoveValue(), ref.MoveValue()));
      }
      case CompiledPlan::Kind::kDelete: {
        last_statement_type_ = ST::kDelete;
        last_dml_table_ = compiled->table->GetSchema().Name();
        auto ref = ResolveReferencedByChecks(database_, ctx, *compiled->table);
        if (!ref.HasValue()) {
          break;
        }
        return finish_replay(make_shared<DeleteExecutor>(
            ctx.txn_, *compiled->table, compiled->plan->EmitExecutor(ctx), -1,
            ref.MoveValue()));
      }
    }
  } catch (const std::exception&) {
    return nullopt;
  }
  return nullopt;
}

void SqlEngine::ClearTemplateCacheForTest() {
  auto& state = TemplateCacheState::Instance();
  state.Clear();
  (void)WithLocalTemplate(
      state,
      [](TemplateLruMap& m) {
        m.Clear();
        return 0;
      },
      0);
}

size_t SqlEngine::TemplateCacheBytesForTest() {
  auto& state = TemplateCacheState::Instance();
  return state.ChargedBytes() +
         WithLocalTemplate(
             state, [](TemplateLruMap& m) { return m.ChargedBytes(); },
             size_t{0});
}

size_t SqlEngine::TemplateCacheCountForTest() {
  auto& state = TemplateCacheState::Instance();
  return state.CachedCount() +
         WithLocalTemplate(
             state, [](TemplateLruMap& m) { return m.Size(); }, size_t{0});
}

uint32_t ComputeStatementFeatures(  // NOLINT(misc-no-recursion)
    const SelStmt& select) {
  using F = StatementFeatures;
  uint32_t flags = 0;
  auto mark = [&](auto& self, const Expr& e) -> void {
    if (!e) {
      return;
    }
    switch (e->Type()) {
      case TT::kQueryExp: {
        flags |= F::kHasSubquery;
        const auto& q = e->AsQueryExpression();
        self(self, q.Test());
        if (q.Query()) {
          flags |= ComputeStatementFeatures(*q.Query());
        }
        return;
      }
      case TT::kWindowFunctionExp:
        flags |= F::kHasWindow;
        break;
      case TT::kAggregateExp:
        if (AsAgg(e).Distinct()) {
          flags |= F::kHasDistinct;
        }
        break;
      case TT::kUnaryExp:
        if (e->AsUnaryExpression().Op() == UO::kNot) {
          flags |= F::kHasNot;
        }
        break;
      case TT::kBinaryExp:
        if (e->AsBinaryExpression().Op() == BO::kOr) {
          flags |= F::kHasOr;
        }
        break;
      default:
        break;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  auto set = [&](bool cond, uint32_t bit) {
    if (cond) {
      flags |= bit;
    }
  };
  set(!select.WithQueries().empty(), F::kHasWith);
  set(HasSetOps(select), F::kHasUnion);
  set(select.Sources().size() > 1, F::kHasMultiSource);
  set(!select.GroupBy().empty(), F::kHasGroupBy);
  set(static_cast<bool>(select.Having()), F::kHasHaving);
  set(static_cast<bool>(select.Qualify()), F::kHasQualify | F::kHasWindow);
  set(select.Distinct() || select.HasDistinctOn(), F::kHasDistinct);
  for (const SelSrc& src : select.Sources()) {
    set(IsOuterJoinType(src.join_type), F::kHasOuterJoin);
    set(static_cast<bool>(src.query), F::kHasDerivedSource);
    mark(mark, src.join_condition);
    mark(mark, src.unnest);
  }
  sr::VisitStatementClauses(select, [&](const Expr& e) { mark(mark, e); });
  sr::ForEachDirectChildStatement(
      select, /*include_with=*/true,
      [&](const SelStmt& ch) { flags |= ComputeStatementFeatures(ch); });
  return flags;
}

void SqlEngine::MaterializeCtes(SelStmt* outer, TxnCtx& ctx,
                                LiftedCtes* lifted) {
  constexpr size_t kMaxMaterializedCteRows = 1024;
  if ((outer == nullptr) || (lifted == nullptr) ||
      outer->WithQueries().empty() || !outer->GroupBy().empty() ||
      HasAnySelectAggregate(*outer) ||
      NeedsRelationalEvaluation(outer->WhereClause()) ||
      rd::HasWindowFunctions(*outer) || outer->Having() || outer->Qualify() ||
      HasSetOps(*outer) || outer->HasDistinctOn() || outer->WithTies() ||
      AnySelectOrOrderExpr(
          *outer, [](const Expr& e) { return NeedsRelationalEvaluation(e); }) ||
      rg::any_of(
          outer->SelectList(),
          [](const auto& i) { return IsValueTableCall(i.expression); }) ||
      rg::any_of(outer->Sources(), [](const SelSrc& s) {
        return !IsPlainJoinEdge(s) || IsRightOrFull(s.join_type);
      })) {
    return;
  }
  vector<string> names;
  names.reserve(outer->WithQueries().size());
  for (const string& name : outer->WithQueryOrder()) {
    if (outer->WithQueries().contains(name)) {
      names.push_back(name);
    }
  }
  for (const auto& [name, _] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name) && rg::find(names, name) == names.end()) {
      names.push_back(name);
    }
  }
  vector<string> plain_names;
  for (const string& name : names) {
    if (!outer->IsRecursiveWith(name)) {
      plain_names.push_back(name);
    }
  }
  if (plain_names.empty()) {
    return;
  }
  unordered_set<string> name_set(names.begin(), names.end());
  unordered_map<string, size_t> total_refs;
  sr::CountCteReferencesInStatement(*outer, name_set, &total_refs);
  unordered_map<string, vector<size_t>> top_sites;
  size_t top_total = 0;
  for (size_t i = 0; i < outer->Sources().size(); ++i) {
    const string& table = outer->Sources()[i].table;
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
  unordered_set<string> all_site_aliases;
  for (const string& name : plain_names) {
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
      const string& alias = outer->Sources()[index].alias;
      if (!all_site_aliases.insert(AsciiToLower(alias.empty() ? name : alias))
               .second) {
        return;
      }
    }
    unordered_map<string, size_t> body_refs;
    sr::CountCteReferencesInStatement(*body_it->second, name_set, &body_refs);
    if (rg::any_of(body_refs, [](const auto& kv) { return kv.second > 0; })) {
      return;
    }
    unordered_set<string> output_names;
    for (const NamedExpr& item : body_it->second->SelectList()) {
      if (item.name.empty() ||
          !output_names.insert(AsciiToLower(item.name)).second) {
        return;
      }
    }
  }
  static const bool cost_guard_disabled =
      pl::GetEnv("TINYLAMB_DISABLE_EAGER_CTE_COST_GUARD") != nullptr;
  if (!cost_guard_disabled) {
    for (const auto& name : plain_names) {
      const auto& body = *outer->WithQueries().at(name);
      const bool bounded_limit = body.HasLimit() && !body.WithTies() &&
                                 body.Limit() <= kMaxMaterializedCteRows;
      if (bounded_limit ||
          (body.GroupBy().empty() && HasAnySelectAggregate(body))) {
        continue;
      }
      unordered_map<string, size_t> tables;
      rd::CountStatementTables(body, &tables);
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
    string name;
    vector<string> labels;
    vector<VT> column_types;
    vector<Row> rows;
  };
  vector<LiftedRows> lifted_rows;
  lifted_rows.reserve(plain_names.size());
  for (const string& name : plain_names) {
    const auto body_it = outer->WithQueries().find(name);
    if (body_it == outer->WithQueries().end() || body_it->second == nullptr) {
      return;
    }
    auto restricted = rd::PushSingleUseCtePredicates(ctx, *outer, name);
    restricted = restricted
                     ? restricted
                     : rd::PushSharedGroupedCtePredicates(ctx, *outer, name);
    restricted = restricted
                     ? restricted
                     : rd::PushGroupedCteJoinDomains(ctx, *outer, name, {});
    restricted =
        restricted ? restricted : rd::GroupPresenceOnlyCte(*outer, name, &ctx);
    auto body_copy =
        make_unique<SelStmt>(restricted ? *restricted : *body_it->second);
    {
      vector<string> site_aliases;
      for (const SelSrc& source : outer->Sources()) {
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
    const vector<string>& labels = body_engine.ResultColumnNames();
    if (labels.empty()) {
      return;
    }
    LiftedRows lifted_body;
    lifted_body.name = name;
    lifted_body.labels = labels;
    lifted_body.column_types.assign(labels.size(), VT::kNull);
    bool aborted = false;
    if (!DrainBatches(*planned.Value(), &ctx.txn_, lifted_body.rows,
                      &lifted_body.column_types, labels.size(),
                      kMaxMaterializedCteRows, &aborted)
             .ok() ||
        aborted) {
      return;
    }
    lifted_rows.push_back(std::move(lifted_body));
  }
  unordered_map<string, shared_ptr<MaterializedCte>> cells;
  vector<SelSrc> sources = outer->Sources();
  for (LiftedRows& lb : lifted_rows) {
    auto shared_rows = make_shared<const vector<Row>>(std::move(lb.rows));
    for (SelSrc& source : sources) {
      if (source.table != lb.name) {
        continue;
      }
      const string alias = source.alias.empty() ? lb.name : source.alias;
      source.alias = alias;
      vector<Column> columns;
      columns.reserve(lb.labels.size());
      for (size_t c = 0; c < lb.labels.size(); ++c) {
        columns.emplace_back(CN(alias, lb.labels[c]), lb.column_types[c]);
      }
      auto cell = make_shared<MaterializedCte>();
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

void SqlEngine::LiftRecursiveCtes(SelStmt* outer, LiftedCtes* lifted) {
  auto seal_coverage = [&] {
    if (!lifted) {
      return;
    }
    lifted->fully_covered =
        !outer || rg::all_of(outer->WithQueries(), [&](const auto& kv) {
          return lifted->covered.contains(kv.first);
        });
  };
  if ((outer == nullptr) || (lifted == nullptr) ||
      outer->WithQueries().empty()) {
    seal_coverage();
    return;
  }
  for (const auto& [name, body] : outer->WithQueries()) {
    if (!outer->IsRecursiveWith(name) || !body ||
        !RecursiveCteLiftable(*outer, name)) {
      continue;
    }
    string alias;
    for (SelSrc& source : const_cast<vector<SelSrc>&>(outer->Sources())) {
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
        (alias != name && sr::StatementQualifiesName(*outer, name))) {
      continue;
    }
    RecursiveCteRef ref;
    ref.body = body;
    const RecursiveDepthSpec* depth = outer->RecursiveDepthOf(name);
    ref.output_schema =
        MakeQualifiedNullSchema(alias, body->SelectList(), depth);
    if (depth != nullptr) {
      ref.depth_spec = *depth;
    }
    lifted->recursive.emplace(alias, std::move(ref));
    lifted->covered.insert(name);
  }
  seal_coverage();
}

}  // namespace tinylamb
