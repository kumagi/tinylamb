/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/sql_engine.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <ranges>
#include <ratio>
#include <span>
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
#include "common/scope_exit.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/delete.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/search_predicate.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/executor_base.hpp"
#include "executor/high_ir.hpp"
#include "executor/insert.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/update.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/proto_schema.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/optimizer.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/unnest_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/grouped_pipeline_lowering.hpp"
#include "query/join_reduction.hpp"
#include "query/logical_plan_builder.hpp"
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

using CaptureColumnMap = unordered_map<size_t, Column>;
thread_local uint64_t tls_sql_execution_count = 0;
thread_local SqlRuntimeStats tls_sql_runtime_stats;
thread_local bool compliance_primary_key_mode = false;
// Stack-scoped map of outer-region ParameterSlot index -> declared Column
// metadata while binding a correlated subquery or Apply region.
thread_local const CaptureColumnMap* tls_capture_columns = nullptr;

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
bool IsImmutableReadExpr(const Expr& e) {
  if (!e) {
    return true;
  }
  const TypeTag t = e->Type();
  if (t == TT::kAggregateExp) {
    const auto& a = AsAgg(e);
    const auto k = a.GetType();
    if (a.HasWhereFilter() || a.NeedsGroupContext() || a.HasInnerGroupBy() ||
        (k != AT::kCount && k != AT::kSum && k != AT::kMin && k != AT::kMax &&
         k != AT::kAvg)) {
      return false;
    }
  } else if (t != TT::kColumnValue && t != TT::kConstantValue &&
             t != TT::kBinaryExp && t != TT::kUnaryExp) {
    return false;
  }
  return rg::all_of(ExpressionChildren(e), IsImmutableReadExpr);
}
bool IsStrictFlat(const SelStmt& s) {
  return !HasOuterClauses(s) && !s.AsStruct() && !s.WithTies() &&
         !s.ForUpdate();
}
// Relations of a FROM list in text order: a parenthesized join contributes
// its operands, not itself.
void AppendLeafSources(const vector<SelSrc>& sources,
                       vector<const SelSrc*>* leaves) {
  for (const SelSrc& s : sources) {
    if (s.nested_sources.empty()) {
      leaves->push_back(&s);
    } else {
      AppendLeafSources(s.nested_sources, leaves);
    }
  }
}

vector<const SelSrc*> LeafSources(const SelStmt& stmt) {
  vector<const SelSrc*> leaves;
  leaves.reserve(stmt.Sources().size());
  AppendLeafSources(stmt.Sources(), &leaves);
  return leaves;
}

bool StmtContainsVectorSearch(const SelStmt& stmt) {
  bool found = false;
  auto check_expr = [&](const Expr& e) {
    if (found || !e) {
      return;
    }
    sr::VisitExpressionQueryNodes(e, [&](const SelStmt* sub) {
      if (!found && StmtContainsVectorSearch(*sub)) {
        found = true;
      }
    });
  };
  sr::ForEachSource(stmt.Sources(), [&](const SelSrc& s) {
    found = found || s.vector_search.has_value();
    check_expr(s.join_condition);
    check_expr(s.unnest);
  });
  if (found) {
    return true;
  }
  sr::ForEachDirectChildStatement(
      stmt, /*include_with=*/true, [&](const SelStmt& child) {
        if (!found && &child != &stmt && StmtContainsVectorSearch(child)) {
          found = true;
        }
      });
  if (!found) {
    sr::VisitStatementClauses(stmt, check_expr);
  }
  return found;
}

bool StmtContainsTableSample(const SelStmt& stmt) {
  bool found = false;
  auto check_expr = [&](const Expr& e) {
    if (found || !e) {
      return;
    }
    sr::VisitExpressionQueryNodes(e, [&](const SelStmt* sub) {
      if (!found && StmtContainsTableSample(*sub)) {
        found = true;
      }
    });
  };
  sr::ForEachSource(stmt.Sources(), [&](const SelSrc& s) {
    found = found || s.sample.has_value();
    check_expr(s.join_condition);
    check_expr(s.unnest);
  });
  if (found) {
    return true;
  }
  sr::ForEachDirectChildStatement(
      stmt, /*include_with=*/true, [&](const SelStmt& child) {
        if (!found && &child != &stmt && StmtContainsTableSample(child)) {
          found = true;
        }
      });
  if (!found) {
    sr::VisitStatementClauses(stmt, check_expr);
  }
  return found;
}

bool StmtContainsRecursiveWith(const SelStmt& stmt) {
  if (rg::any_of(stmt.WithQueries(), [&](const auto& kv) {
        return stmt.IsRecursiveWith(kv.first);
      })) {
    return true;
  }
  bool found = false;
  auto check_expr = [&](const Expr& e) {
    if (found || !e) {
      return;
    }
    sr::VisitExpressionQueryNodes(e, [&](const SelStmt* sub) {
      if (!found && StmtContainsRecursiveWith(*sub)) {
        found = true;
      }
    });
  };
  sr::ForEachSource(stmt.Sources(), [&](const SelSrc& s) {
    check_expr(s.join_condition);
    check_expr(s.unnest);
  });
  if (found) {
    return true;
  }
  sr::ForEachDirectChildStatement(
      stmt, /*include_with=*/true, [&](const SelStmt& child) {
        if (!found && &child != &stmt && StmtContainsRecursiveWith(child)) {
          found = true;
        }
      });
  if (!found) {
    sr::VisitStatementClauses(stmt, check_expr);
  }
  return found;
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
    case TT::kTimestamp:
      return VT::kTimestamp;
    case TT::kDatetime:
      return VT::kDatetime;
    case TT::kTime:
      return VT::kTime;
    case TT::kInterval:
      return VT::kInterval;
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
  return !ctx.txn_.IsCatalogDirty() && !ctx.HasUncommittedStatsUpdate() &&
         ctx.txn_.SnapshotTimestamp() >= db.LastCatalogCommitTimestamp();
}

vector<pair<string, uint64_t>> SnapshotTableStatsEpochs(const Database& db,
                                                        const QueryData& query,
                                                        const TxnCtx& ctx) {
  unordered_set<string> seen;
  vector<pair<string, uint64_t>> out;
  auto add = [&](string_view name) {
    if (name.empty()) {
      return;
    }
    string lower = AsciiToLower(name);
    if (seen.insert(lower).second) {
      out.emplace_back(lower, db.TableStatsEpoch(lower));
    }
  };
  for (const string& rel : query.from_) {
    const auto ait = query.aliases_.find(rel);
    add(ait != query.aliases_.end() ? ait->second : rel);
  }
  for (const auto& [name, tbl] : ctx.tables_) {
    add(tbl ? string_view(tbl->GetSchema().Name()) : string_view(name));
  }
  rg::sort(out, [](const auto& a, const auto& b) { return a.first < b.first; });
  return out;
}

bool IsValidPspValue(const Value& v) noexcept {
  if (v.IsNull()) {
    return false;
  }
  return v.type != VT::kDouble || std::isfinite(v.value.double_value);
}

optional<double> EstimatePspPredicateSelectivity(const TableStatistics& stats,
                                                 const Schema& sc,
                                                 const PspPredicateInfo& pred,
                                                 const vector<Value>& params) {
  if (!stats.IsMeasured() || stats.Rows() == 0 ||
      pred.param_index >= params.size()) {
    return nullopt;
  }
  const int off = sc.Offset(CN("", pred.column));
  if (off < 0 || static_cast<size_t>(off) >= stats.Columns()) {
    return nullopt;
  }
  const ColumnStats& cs = stats.Column(static_cast<size_t>(off));
  if (!cs.IsMeasured()) {
    return nullopt;
  }
  double est = 0.0;
  switch (pred.op) {
    case PspPredicateInfo::Op::kEq:
    case PspPredicateInfo::Op::kLt:
    case PspPredicateInfo::Op::kLe:
    case PspPredicateInfo::Op::kGt:
    case PspPredicateInfo::Op::kGe: {
      const Value& param = params[pred.param_index];
      if (!IsValidPspValue(param)) {
        return nullopt;
      }
      if (pred.op == PspPredicateInfo::Op::kEq) {
        est = cs.EstimateEqual(param);
      } else if (pred.op == PspPredicateInfo::Op::kLt) {
        est = cs.EstimateRange(nullopt, false, param, false);
      } else if (pred.op == PspPredicateInfo::Op::kLe) {
        est = cs.EstimateRange(nullopt, false, param, true);
      } else if (pred.op == PspPredicateInfo::Op::kGt) {
        est = cs.EstimateRange(param, false, nullopt, false);
      } else {
        est = cs.EstimateRange(param, true, nullopt, false);
      }
      break;
    }
    case PspPredicateInfo::Op::kRange: {
      const Value* lo = nullptr;
      const Value* hi = nullptr;
      if (pred.fixed_bound.has_value()) {
        if (pred.fixed_is_upper) {
          lo = &params[pred.param_index];
          hi = &*pred.fixed_bound;
        } else {
          lo = &*pred.fixed_bound;
          hi = &params[pred.param_index];
        }
      } else {
        if (pred.upper_param_index >= params.size()) {
          return nullopt;
        }
        lo = &params[pred.param_index];
        hi = &params[pred.upper_param_index];
      }
      if (!IsValidPspValue(*lo) || !IsValidPspValue(*hi)) {
        return nullopt;
      }
      if (lo->type == hi->type && lo->IsUnsigned() == hi->IsUnsigned() &&
          lo->Collation() == hi->Collation()) {
        if (*hi < *lo ||
            (*lo == *hi && !(pred.lower_inclusive && pred.upper_inclusive))) {
          return 0.0;
        }
      }
      est = cs.EstimateRange(*lo, pred.lower_inclusive, *hi,
                             pred.upper_inclusive);
      break;
    }
    case PspPredicateInfo::Op::kInList: {
      if (1 + pred.extra_params.size() > kMaxPspInListParams) {
        return nullopt;
      }
      const Value& first = params[pred.param_index];
      if (!IsValidPspValue(first)) {
        return nullopt;
      }
      const double first_est = cs.EstimateEqual(first);
      if (!std::isfinite(first_est) || first_est < 0.0) {
        return nullopt;
      }
      est = first_est;
      for (size_t idx : pred.extra_params) {
        if (idx >= params.size() || !IsValidPspValue(params[idx])) {
          return nullopt;
        }
        const double item_est = cs.EstimateEqual(params[idx]);
        if (!std::isfinite(item_est) || item_est < 0.0) {
          return nullopt;
        }
        est += item_est;
      }
      break;
    }
  }
  if (!std::isfinite(est) || est < 0.0) {
    return nullopt;
  }
  // Only map 0 to bucket 0 when real MCV/histogram/range stats prove it.
  if (est == 0.0 && cs.Histogram().empty() && cs.MostCommonValues().empty() &&
      cs.LowestValues().empty() && cs.HighestValues().empty()) {
    return nullopt;
  }
  return std::clamp(est / static_cast<double>(stats.Rows()), 0.0, 1.0);
}

optional<uint16_t> ComputePspBucketKey(TxnCtx& ctx,
                                       const vector<PspPredicateInfo>& preds,
                                       const vector<Value>& params) {
  if (preds.empty() || preds.size() > kMaxPspPredicates) {
    return nullopt;
  }
  uint16_t packed = 0;
  for (size_t i = 0; i < preds.size(); ++i) {
    const PspPredicateInfo& p = preds[i];
    if (p.param_index >= params.size()) {
      return nullopt;
    }
    auto tbl_or = ctx.GetTable(p.table);
    auto st_or = ctx.GetStats(p.table);
    if (!tbl_or.HasValue() || !tbl_or.Value() || !st_or.HasValue() ||
        !st_or.Value()) {
      return nullopt;
    }
    const optional<double> sel = EstimatePspPredicateSelectivity(
        *st_or.Value(), tbl_or.Value()->GetSchema(), p, params);
    if (!sel.has_value()) {
      return nullopt;
    }
    packed = static_cast<uint16_t>(
        packed |
        (static_cast<uint16_t>(PspSelectivityBucket(*sel)) << (2U * i)));
  }
  return packed;
}

vector<PspPredicateInfo> ExtractPspPredicates(const QueryData& query,
                                              TxnCtx& ctx,
                                              const vector<Value>& params) {
  if (query.from_.empty() || params.empty() ||
      (!query.where_ && query.outer_joins_.empty() &&
       query.join_tree_ == nullptr)) {
    return {};
  }
  struct ResolvedCol {
    string phys_tbl;
    string rel_alias;
    string column;
  };
  const auto resolve_col = [&](const CN& cn) -> optional<ResolvedCol> {
    string phys_tbl;
    string rel_alias;
    bool unique = true;
    for (const string& rel : query.from_) {
      const auto ait = query.aliases_.find(rel);
      const string& phys = ait != query.aliases_.end() ? ait->second : rel;
      if (!cn.schema.empty() && !EqCi(cn.schema, rel) &&
          !(ait == query.aliases_.end() && EqCi(cn.schema, phys))) {
        continue;
      }
      auto tbl_or = ctx.GetTable(phys);
      if (!tbl_or.HasValue() || !tbl_or.Value()) {
        continue;
      }
      if (tbl_or.Value()->GetSchema().Offset(CN("", cn.name)) >= 0) {
        if (!phys_tbl.empty()) {
          unique = false;
          break;
        }
        phys_tbl = AsciiToLower(tbl_or.Value()->GetSchema().Name());
        rel_alias = rel;
      }
    }
    if (!unique || phys_tbl.empty()) {
      return nullopt;
    }
    return ResolvedCol{.phys_tbl = std::move(phys_tbl),
                       .rel_alias = std::move(rel_alias),
                       .column = cn.name};
  };

  struct ScopedConjunct {
    Expr expr;
    optional<string> allowed_lower_alias;
  };
  vector<ScopedConjunct> scoped;
  const auto push_expr = [&](const Expr& e, optional<string> allowed) {
    if (!e) {
      return;
    }
    for (const Expr& conj : SplitConjuncts(e)) {
      if (conj) {
        scoped.push_back(
            ScopedConjunct{.expr = conj, .allowed_lower_alias = allowed});
      }
    }
  };
  push_expr(query.where_, nullopt);
  for (const auto& edge : query.outer_joins_) {
    if (!edge.on_condition || edge.right_index >= query.from_.size()) {
      continue;
    }
    if (edge.join_kind == 0) {
      push_expr(edge.on_condition, AsciiToLower(query.from_[edge.right_index]));
    } else if (edge.join_kind == 1 && edge.right_index == 1) {
      push_expr(edge.on_condition, AsciiToLower(query.from_[0]));
    }
  }
  const auto walk_join_tree = [&](const auto& self,
                                  const QueryData::JoinTreeNode* node) -> void {
    if (node == nullptr) {
      return;
    }
    if (node->on_condition) {
      if (node->join_kind == 3 || node->join_kind == 4) {
        push_expr(node->on_condition, nullopt);
      } else if (node->join_kind == 0 && node->right != nullptr &&
                 node->right->left == nullptr &&
                 node->right->right == nullptr &&
                 node->right->from_index < query.from_.size()) {
        push_expr(node->on_condition,
                  AsciiToLower(query.from_[node->right->from_index]));
      } else if (node->join_kind == 1 && node->left != nullptr &&
                 node->left->left == nullptr && node->left->right == nullptr &&
                 node->left->from_index < query.from_.size()) {
        push_expr(node->on_condition,
                  AsciiToLower(query.from_[node->left->from_index]));
      }
    }
    self(self, node->left.get());
    self(self, node->right.get());
  };
  walk_join_tree(walk_join_tree, query.join_tree_.get());

  struct RangeBound {
    optional<size_t> param_index;
    optional<Value> fixed;
    bool inclusive{true};
  };
  struct RangeBucket {
    string phys_tbl;
    string rel_alias;
    string column;
    optional<RangeBound> lower;
    optional<RangeBound> upper;
  };
  vector<RangeBucket> range_buckets;
  unordered_map<string, size_t> range_index;
  vector<PspPredicateInfo> raw_preds;

  for (const ScopedConjunct& sc_conj : scoped) {
    const Expr& conj = sc_conj.expr;
    const auto allowed_ok = [&](const ResolvedCol& rc) {
      return !sc_conj.allowed_lower_alias.has_value() ||
             AsciiToLower(rc.rel_alias) == *sc_conj.allowed_lower_alias;
    };
    if (conj->Type() == TT::kInExp) {
      const auto& in = conj->AsInExpression();
      if (!IsCol(in.child_) || in.list_.empty() ||
          in.list_.size() > kMaxPspInListParams) {
        continue;
      }
      vector<size_t> idxs;
      idxs.reserve(in.list_.size());
      bool all_slots = true;
      for (const Expr& item : in.list_) {
        const auto* slot = dynamic_cast<const ParameterSlot*>(item.get());
        if (slot == nullptr || slot->Index() >= params.size()) {
          all_slots = false;
          break;
        }
        idxs.push_back(slot->Index());
      }
      if (!all_slots) {
        continue;
      }
      auto rc = resolve_col(AsCol(in.child_));
      if (!rc.has_value() || !allowed_ok(*rc)) {
        continue;
      }
      PspPredicateInfo info;
      info.table = std::move(rc->phys_tbl);
      info.relation_alias = std::move(rc->rel_alias);
      info.column = std::move(rc->column);
      info.param_index = idxs[0];
      if (idxs.size() > 1) {
        info.op = PspPredicateInfo::Op::kInList;
        info.extra_params.assign(idxs.begin() + 1, idxs.end());
      } else {
        info.op = PspPredicateInfo::Op::kEq;
      }
      raw_preds.push_back(std::move(info));
      continue;
    }
    if (conj->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& bin = conj->AsBinaryExpression();
    if (!bin.Left() || !bin.Right()) {
      continue;
    }
    const Expr* col_e = nullptr;
    const Expr* val_e = nullptr;
    bool flipped = false;
    if (IsCol(bin.Left()) && bin.Right()->Type() == TT::kConstantValue) {
      col_e = &bin.Left();
      val_e = &bin.Right();
    } else if (IsCol(bin.Right()) && bin.Left()->Type() == TT::kConstantValue) {
      col_e = &bin.Right();
      val_e = &bin.Left();
      flipped = true;
    } else {
      continue;
    }
    const auto* slot = dynamic_cast<const ParameterSlot*>(val_e->get());
    if (slot != nullptr && slot->Index() >= params.size()) {
      continue;
    }
    optional<PspPredicateInfo::Op> op;
    switch (bin.Op()) {
      case BO::kEquals:
        op = PspPredicateInfo::Op::kEq;
        break;
      case BO::kLessThan:
        op = flipped ? PspPredicateInfo::Op::kGt : PspPredicateInfo::Op::kLt;
        break;
      case BO::kLessThanEquals:
        op = flipped ? PspPredicateInfo::Op::kGe : PspPredicateInfo::Op::kLe;
        break;
      case BO::kGreaterThan:
        op = flipped ? PspPredicateInfo::Op::kLt : PspPredicateInfo::Op::kGt;
        break;
      case BO::kGreaterThanEquals:
        op = flipped ? PspPredicateInfo::Op::kLe : PspPredicateInfo::Op::kGe;
        break;
      default:
        break;
    }
    if (!op.has_value()) {
      continue;
    }
    auto rc = resolve_col(AsCol(*col_e));
    if (!rc.has_value() || !allowed_ok(*rc)) {
      continue;
    }
    if (*op == PspPredicateInfo::Op::kEq) {
      if (slot == nullptr) {
        continue;
      }
      PspPredicateInfo info;
      info.table = std::move(rc->phys_tbl);
      info.relation_alias = std::move(rc->rel_alias);
      info.column = std::move(rc->column);
      info.param_index = slot->Index();
      info.op = PspPredicateInfo::Op::kEq;
      raw_preds.push_back(std::move(info));
      continue;
    }
    RangeBound bound;
    if (slot != nullptr) {
      bound.param_index = slot->Index();
    } else {
      const Value& lit = AsConst(*val_e);
      if (!IsValidPspValue(lit)) {
        continue;
      }
      bound.fixed = lit;
    }
    bound.inclusive =
        (*op == PspPredicateInfo::Op::kGe || *op == PspPredicateInfo::Op::kLe);
    const bool is_lower =
        (*op == PspPredicateInfo::Op::kGe || *op == PspPredicateInfo::Op::kGt);
    const string rkey =
        AsciiToLower(rc->rel_alias) + '\x1f' + AsciiToLower(rc->column);
    auto [it, inserted] = range_index.emplace(rkey, range_buckets.size());
    if (inserted) {
      range_buckets.push_back(RangeBucket{.phys_tbl = std::move(rc->phys_tbl),
                                          .rel_alias = std::move(rc->rel_alias),
                                          .column = std::move(rc->column),
                                          .lower = nullopt,
                                          .upper = nullopt});
    }
    RangeBucket& bucket = range_buckets[it->second];
    optional<RangeBound>& dst = is_lower ? bucket.lower : bucket.upper;
    if (!dst.has_value() ||
        (!dst->param_index.has_value() && bound.param_index.has_value())) {
      dst = std::move(bound);
    }
  }

  for (RangeBucket& b : range_buckets) {
    const bool has_lo = b.lower.has_value();
    const bool has_hi = b.upper.has_value();
    const bool lo_param = has_lo && b.lower->param_index.has_value();
    const bool hi_param = has_hi && b.upper->param_index.has_value();
    if (!lo_param && !hi_param) {
      continue;
    }
    PspPredicateInfo info;
    info.table = std::move(b.phys_tbl);
    info.relation_alias = std::move(b.rel_alias);
    info.column = std::move(b.column);
    if (has_lo && has_hi) {
      info.op = PspPredicateInfo::Op::kRange;
      info.lower_inclusive = b.lower->inclusive;
      info.upper_inclusive = b.upper->inclusive;
      if (lo_param && hi_param) {
        info.param_index = *b.lower->param_index;
        info.upper_param_index = *b.upper->param_index;
      } else if (lo_param) {
        info.param_index = *b.lower->param_index;
        info.fixed_bound = std::move(b.upper->fixed);
        info.fixed_is_upper = true;
      } else {
        info.param_index = *b.upper->param_index;
        info.fixed_bound = std::move(b.lower->fixed);
        info.fixed_is_upper = false;
      }
    } else if (lo_param) {
      info.param_index = *b.lower->param_index;
      info.op = b.lower->inclusive ? PspPredicateInfo::Op::kGe
                                   : PspPredicateInfo::Op::kGt;
    } else {
      info.param_index = *b.upper->param_index;
      info.op = b.upper->inclusive ? PspPredicateInfo::Op::kLe
                                   : PspPredicateInfo::Op::kLt;
    }
    raw_preds.push_back(std::move(info));
  }

  struct Cand {
    PspPredicateInfo info;
    double score{0.0};
  };
  vector<Cand> cands;
  cands.reserve(raw_preds.size());
  for (PspPredicateInfo& info : raw_preds) {
    auto tbl_or = ctx.GetTable(info.table);
    auto st_or = ctx.GetStats(info.table);
    if (!tbl_or.HasValue() || !tbl_or.Value() || !st_or.HasValue() ||
        !st_or.Value()) {
      continue;
    }
    const Table& tbl = *tbl_or.Value();
    const TableStatistics& st = *st_or.Value();
    const Schema& sc = tbl.GetSchema();
    const optional<double> sel =
        EstimatePspPredicateSelectivity(st, sc, info, params);
    if (!sel.has_value()) {
      continue;
    }
    const int off = sc.Offset(CN("", info.column));
    const ColumnStats& cs = st.Column(static_cast<size_t>(off));
    const double rows = static_cast<double>(st.Rows());
    double max_mcv_frac = 0.0;
    for (const ValueFrequency& vf : cs.MostCommonValues()) {
      max_mcv_frac =
          std::max(max_mcv_frac, static_cast<double>(vf.count) / rows);
    }
    const double avg_frac =
        1.0 / std::max(1.0, static_cast<double>(cs.Distinct()));
    const double skew =
        max_mcv_frac > 0.0 ? std::max(1.0, max_mcv_frac / avg_frac) : 1.0;
    bool indexed = false;
    for (size_t ii = 0; ii < tbl.IndexCount(); ++ii) {
      const auto& key = tbl.GetIndex(ii).sc_.key_;
      if (!key.empty() && static_cast<int>(key[0]) == off) {
        indexed = true;
        break;
      }
    }
    const double range_bonus =
        (info.op == PspPredicateInfo::Op::kRange) ? 1.5 : 0.0;
    const double index_bonus = indexed ? 1.0 : 0.0;
    const double score =
        std::log2(skew) + range_bonus + index_bonus + (1.0 - *sel);
    cands.push_back(Cand{.info = std::move(info), .score = score});
  }
  rg::stable_sort(cands, [](const Cand& a, const Cand& b) {
    if (a.score != b.score) {
      return a.score > b.score;
    }
    if (a.info.table != b.info.table) {
      return a.info.table < b.info.table;
    }
    if (a.info.relation_alias != b.info.relation_alias) {
      return a.info.relation_alias < b.info.relation_alias;
    }
    return a.info.column < b.info.column;
  });
  vector<PspPredicateInfo> out;
  const size_t keep = std::min(cands.size(), kMaxPspPredicates);
  out.reserve(keep);
  for (size_t i = 0; i < keep; ++i) {
    out.push_back(std::move(cands[i].info));
  }
  return out;
}

bool HighQueryHasBakedParameterHints(const HighQuery& q) {
  return rg::any_of(q.program.Instructions(), [](const LambOp& n) {
    if (n.op == HighOp::kEmpty || n.op == HighOp::kApply) {
      return true;
    }
    if (n.reduced_filter != nullptr &&
        (n.reduced_filter->contradiction ||
         ContainsParameterSlot(n.reduced_filter->original))) {
      return true;
    }
    if (const auto& scan = n.Scan(); scan != nullptr) {
      if (scan->search_index.has_value() || scan->vector_search.has_value() ||
          !scan->ranges.empty()) {
        return true;
      }
    }
    return false;
  });
}

class PlanCacheOorTracker {
 public:
  static constexpr size_t kMaxEntries = 4096;

  static PlanCacheOorTracker& Instance() {
    static PlanCacheOorTracker instance;
    return instance;
  }

  void Record(const string& key, const Database* database,
              uint64_t catalog_instance_id, uint64_t schema_epoch,
              const vector<pair<string, uint64_t>>& table_stats_epochs,
              const TxnCtx& ctx) {
    if (database == nullptr || key.empty() || table_stats_epochs.empty()) {
      return;
    }
    Entry entry;
    entry.database = database;
    entry.catalog_instance_id = catalog_instance_id;
    entry.schema_epoch = schema_epoch;
    entry.dml_epoch = database->DmlMutationEpoch();
    entry.table_oor_mods.reserve(table_stats_epochs.size());
    for (const auto& [tbl, _] : table_stats_epochs) {
      const CatalogReader::PendingMutationCounts pending =
          database->TablePendingMutationCounts(tbl);
      const uint64_t oor =
          pending.committed_mutations >= pending.committed_deleted_mutations
              ? (pending.committed_mutations -
                 pending.committed_deleted_mutations)
              : 0;
      uint64_t base_rows = 0;
      if (auto it = ctx.stats_.find(tbl);
          it != ctx.stats_.end() && it->second != nullptr) {
        base_rows = static_cast<uint64_t>(it->second->Rows());
      }
      entry.table_oor_mods.emplace_back(tbl, oor, base_rows);
    }
    const string scoped_key = ScopedKey(catalog_instance_id, key);
    std::scoped_lock lock(mu_);
    if (auto it = index_.find(scoped_key); it != index_.end()) {
      it->second->second = std::move(entry);
      lru_.splice(lru_.begin(), lru_, it->second);
      return;
    }
    if (lru_.size() >= kMaxEntries) {
      index_.erase(lru_.back().first);
      lru_.pop_back();
    }
    lru_.emplace_front(scoped_key, std::move(entry));
    index_[lru_.front().first] = lru_.begin();
  }

  bool IsFresh(const string& key, const Database* database,
               uint64_t catalog_instance_id, uint64_t schema_epoch) {
    if (database == nullptr || key.empty()) {
      return true;
    }
    const string scoped_key = ScopedKey(catalog_instance_id, key);
    Entry snap;
    {
      std::scoped_lock lock(mu_);
      auto it = index_.find(scoped_key);
      if (it == index_.end()) {
        return true;
      }
      if (it->second->second.database != database ||
          it->second->second.catalog_instance_id != catalog_instance_id ||
          it->second->second.schema_epoch != schema_epoch) {
        return true;
      }
      if (database->DmlMutationEpoch() == it->second->second.dml_epoch) {
        lru_.splice(lru_.begin(), lru_, it->second);
        return true;
      }
      snap = it->second->second;
      lru_.splice(lru_.begin(), lru_, it->second);
    }
    for (const auto& [tbl, base_oor, base_rows] : snap.table_oor_mods) {
      const CatalogReader::PendingMutationCounts pending =
          database->TablePendingMutationCounts(tbl);
      const uint64_t cur_oor =
          pending.committed_mutations >= pending.committed_deleted_mutations
              ? (pending.committed_mutations -
                 pending.committed_deleted_mutations)
              : 0;
      if (cur_oor <= base_oor) {
        continue;
      }
      const uint64_t delta = cur_oor - base_oor;
      const uint64_t base_thresh =
          base_rows > 0
              ? std::max<uint64_t>(64, std::min<uint64_t>(256, base_rows / 5))
              : uint64_t{64};
      const uint64_t thresh = std::max(base_thresh, base_oor);
      if (delta >= thresh) {
        return false;
      }
    }
    return true;
  }

  void Erase(const string& key, uint64_t catalog_instance_id) {
    const string scoped_key = ScopedKey(catalog_instance_id, key);
    std::scoped_lock lock(mu_);
    if (auto it = index_.find(scoped_key); it != index_.end()) {
      lru_.erase(it->second);
      index_.erase(it);
    }
  }

 private:
  static string ScopedKey(uint64_t catalog_instance_id, const string& key) {
    string out = std::to_string(catalog_instance_id);
    out.push_back('\x1f');
    out.append(key);
    return out;
  }
  struct Entry {
    const Database* database{nullptr};
    uint64_t catalog_instance_id{0};
    uint64_t schema_epoch{0};
    uint64_t dml_epoch{0};
    vector<std::tuple<string, uint64_t, uint64_t>> table_oor_mods;
  };
  using List = std::list<pair<string, Entry>>;
  std::mutex mu_;
  List lru_;
  std::unordered_map<string, List::iterator> index_;
};

bool CanShareCompiledPlanGlobally(const TxnCtx& ctx, const Database* database,
                                  const CompiledPlan& compiled,
                                  bool allow_global_share) {
  if (!allow_global_share || database == nullptr ||
      database->CatalogInstanceId() == 0 || compiled.database != database ||
      compiled.catalog_instance_id != database->CatalogInstanceId() ||
      compiled.epoch != database->SchemaEpoch() ||
      !IsCatalogClean(ctx, *database) || HasSessionLocalDefinitions() ||
      !IsImmutableProgramPlan(compiled) || compiled.table != nullptr) {
    return false;
  }
  const HighQuery& query = *compiled.program;
  if (!query.CanRetain()) {
    return false;
  }
  const bool has_slots = !compiled.parameter_slots.empty();
  if (has_slots && HighQueryHasBakedParameterHints(query)) {
    return false;
  }
  for (const Expr& expr : compiled.parameter_slots) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get());
    if (slot == nullptr || slot->Index() >= compiled.parameters.size()) {
      return false;
    }
  }
  for (const auto& t : compiled.retained_tables) {
    if (t == nullptr || IsTempTablePhysicalName(t->GetSchema().Name()) ||
        !database->IsCurrentIncarnation(t->GetSchema().Name(),
                                        t->IncarnationState())) {
      return false;
    }
  }
  for (const auto& [tbl, ep] : compiled.table_stats_epochs) {
    if (IsTempTablePhysicalName(tbl) || database->TableStatsEpoch(tbl) != ep) {
      return false;
    }
  }
  const auto retains_table = [&](const Table* ptr) noexcept {
    return ptr == nullptr ||
           rg::any_of(compiled.retained_tables,
                      [ptr](const auto& t) { return t.get() == ptr; });
  };
  const auto slots_in_bounds = [&](const Expr& e) {
    if (!e) {
      return true;
    }
    return !sr::AnyExpressionNode(e, [&](const Expr& node) {
      const auto* slot = dynamic_cast<const ParameterSlot*>(node.get());
      if (slot == nullptr) {
        return false;
      }
      return !has_slots || slot->Index() >= compiled.parameters.size();
    });
  };
  const auto expr_ok = [&](const Expr& e) {
    return !e || (!ContainsNonDeterministicCall(e) && slots_in_bounds(e));
  };
  const auto named_ok = [&](const NamedExpr& item) {
    return expr_ok(item.expression);
  };
  const auto& shape = *compiled.select_shape;
  for (const Expr& e : shape.column_name_expressions) {
    if (!expr_ok(e)) {
      return false;
    }
  }
  if (shape.ce_feedback.has_value()) {
    for (const Expr& c : shape.ce_feedback->conjuncts) {
      if (!c || !expr_ok(c)) {
        return false;
      }
    }
  }
  for (const auto& node : shape.ce_feedback_nodes) {
    for (const Expr& c : node.spec.conjuncts) {
      if (!c || !expr_ok(c)) {
        return false;
      }
    }
  }
  for (const LambOp& n : query.program.Instructions()) {
    switch (n.op) {
      case HighOp::kInvalid:
      case HighOp::kCommand:
      case HighOp::kApply:
      case HighOp::kRecursiveCte:
      case HighOp::kSample:
      case HighOp::kVectorScan:
      case HighOp::kPublishedInput:
      case HighOp::kDelta:
        return false;
      default:
        break;
    }
    if (!n.regions.empty() || n.Published() != nullptr || n.Loop() != nullptr ||
        n.bound_effects.volatile_call) {
      return false;
    }
    if (!has_slots && n.ContainsParameterSlots()) {
      return false;
    }
    if (!expr_ok(n.predicate) || !rg::all_of(n.columns, named_ok)) {
      return false;
    }
    if (n.reduced_filter != nullptr && (!expr_ok(n.reduced_filter->original) ||
                                        !expr_ok(n.reduced_filter->residual))) {
      return false;
    }
    for (const HighOrderKey& key : n.OrderKeys()) {
      if (!expr_ok(key.expression)) {
        return false;
      }
    }
    for (const HighOrderKey& key : n.SuffixKeys()) {
      if (!expr_ok(key.expression)) {
        return false;
      }
    }
    if (const auto* distinct = n.Distinct();
        distinct != nullptr && !rg::all_of(distinct->Readers(), expr_ok)) {
      return false;
    }
    if (const auto* window = n.Window();
        window != nullptr && window->spec != nullptr &&
        !rg::all_of(window->spec->outputs, named_ok)) {
      return false;
    }
    if (const auto red = n.Reduction(); red != nullptr) {
      if (!expr_ok(red->final_filter) || !rg::all_of(red->finalizers, named_ok))
        return false;
      for (const auto& t : red->transitions) {
        if (!expr_ok(t.aggregate)) {
          return false;
        }
      }
    } else if (const auto bare_spec = n.ReduceSpec();
               bare_spec != nullptr && has_slots) {
      // LambExecutionFrame::Instantiate only rebinds n.Reduction(), not a bare
      // LambReduceSpec payload.
      if (ContainsParameterSlot(bare_spec->having) ||
          rg::any_of(bare_spec->outputs,
                     [](const NamedExpr& item) {
                       return ContainsParameterSlot(item.expression);
                     }) ||
          rg::any_of(bare_spec->groups, [](const NamedExpr& item) {
            return ContainsParameterSlot(item.expression);
          })) {
        return false;
      }
    }
    if (const auto spec = n.ReduceSpec(); spec != nullptr) {
      if (!expr_ok(spec->having) || !rg::all_of(spec->outputs, named_ok) ||
          !rg::all_of(spec->groups, named_ok)) {
        return false;
      }
    }
    if (const auto& scan = n.Scan(); scan != nullptr) {
      if (!retains_table(scan->table) || scan->lock_rows ||
          scan->emit_row_position || scan->reports_order ||
          scan->vector_search.has_value() || !expr_ok(scan->where) ||
          !rg::all_of(scan->select, named_ok)) {
        return false;
      }
      if (has_slots &&
          (scan->search_index.has_value() || !scan->ranges.empty() ||
           ((!scan->begin.empty() || !scan->end.empty() ||
             !scan->points.empty()) &&
            !ContainsParameterSlot(scan->where)))) {
        return false;
      }
    }
    if (const auto& join = n.Join(); join != nullptr) {
      if (!retains_table(join->table) || !expr_ok(join->ie_left_expr2) ||
          !expr_ok(join->ie_right_expr2)) {
        return false;
      }
      for (const auto& g : join->safe_key_guards) {
        if (!expr_ok(g.orig_side_expr)) {
          return false;
        }
        // LambExecutionFrame::Instantiate does not rebind safe_key_guards.
        if (has_slots && ContainsParameterSlot(g.orig_side_expr)) {
          return false;
        }
      }
      // LambExecutionFrame::Instantiate does not rebind IE-join secondary
      // exprs.
      if (has_slots && (ContainsParameterSlot(join->ie_left_expr2) ||
                        ContainsParameterSlot(join->ie_right_expr2))) {
        return false;
      }
    }
  }
  return true;
}

// True when `compiled` is a single-table full scan over a table with zero
// indexes (no LSM/search/vector index) and no joins, set-ops, subqueries, or
// windows whose access path or join order could flip under OOR row-count drift.
bool IsSingleTableIndexFreeScanPlan(const CompiledPlan& compiled) {
  if ((compiled.kind != CompiledPlan::Kind::kSelect &&
       compiled.kind != CompiledPlan::Kind::kGroupedSelect) ||
      compiled.program == nullptr || !compiled.program->transfers.empty() ||
      !compiled.program->CanRetain()) {
    return false;
  }
  size_t scan_count = 0;
  for (const LambOp& n : compiled.program->program.Instructions()) {
    if (!n.regions.empty() || n.shared_cte != 0) {
      return false;
    }
    switch (n.op) {
      case HighOp::kScan: {
        const auto& scan = n.Scan();
        if (scan == nullptr || scan->table == nullptr || scan->lock_rows ||
            scan->search_index.has_value() || scan->vector_search.has_value() ||
            scan->table->IndexCount() != 0 ||
            scan->table->SearchIndexCount() != 0 ||
            scan->table->VectorIndexCount() != 0) {
          return false;
        }
        ++scan_count;
        break;
      }
      case HighOp::kFilter:
      case HighOp::kMap:
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kReduce:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent:
      case HighOp::kTopN:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
        break;
      default:
        return false;
    }
  }
  return scan_count == 1;
}

void StoreCompiledPlanWithPsp(
    TxnCtx& ctx, const Database* database, const string& fingerprint,
    uint64_t fill_catalog_id, uint64_t fill_epoch,
    const vector<pair<string, uint64_t>>& fill_stats_epochs,
    const QueryData& query, const vector<Value>& parameters, bool enable_psp,
    bool allow_global_share, CompiledPlanPtr compiled) {
  if (compiled == nullptr || fingerprint.empty()) {
    return;
  }
  const PlanMemorySettings mem = compiled->memory_settings;
  const uint64_t opt_bits = compiled->opt_bits;
  const bool share_global = CanShareCompiledPlanGlobally(
      ctx, database, *compiled, allow_global_share);
  const bool skip_oor_tracking = IsSingleTableIndexFreeScanPlan(*compiled);
  const string meta_key = PlanCacheKeyWithSettings(fingerprint, opt_bits, mem);
  string store_fp = fingerprint;
  bool store_thread_plan = true;
  optional<PspTemplateMeta> shared_psp_meta;
  if (enable_psp && !compiled->parameter_slots.empty()) {
    auto& psp_reg = CurrentPspTemplates();
    psp_reg.SyncIfPlansCleared(CurrentCompiledPlans());
    PspTemplateMeta* meta = psp_reg.Find(meta_key);
    if (meta == nullptr && share_global && database != nullptr &&
        fill_catalog_id != 0) {
      if (auto shared = PreparedPlanCache::Instance().FindPspTemplate(
              fill_catalog_id, meta_key, database, fill_epoch)) {
        if (shared->table_stats_epochs == fill_stats_epochs &&
            PlanCacheOorTracker::Instance().IsFresh(
                meta_key, database, fill_catalog_id, fill_epoch)) {
          meta = &psp_reg.Put(meta_key, std::move(*shared));
        } else {
          PreparedPlanCache::Instance().ErasePspTemplate(fill_catalog_id,
                                                         meta_key);
        }
      }
    }
    const bool meta_valid =
        meta != nullptr && meta->database == database &&
        meta->catalog_instance_id == fill_catalog_id &&
        meta->schema_epoch == fill_epoch &&
        meta->table_stats_epochs == fill_stats_epochs &&
        PlanCacheOorTracker::Instance().IsFresh(meta_key, database,
                                                fill_catalog_id, fill_epoch);
    optional<uint16_t> psp_bucket;
    if (meta_valid) {
      // Reuse the stored predicate order so fills and lookups agree on bit
      // positions even when this binding's selectivities flip order.
      psp_bucket = ComputePspBucketKey(ctx, meta->predicates, parameters);
      if (!psp_bucket.has_value()) {
        // ServeFromPlanCache rejects unbucketable bindings (e.g. NULL/NaN)
        // while a valid PspTemplateMeta exists; avoid a dead bare-key fill.
        store_thread_plan = false;
      }
    } else {
      if (meta != nullptr) {
        const uint64_t stale_cid = meta->catalog_instance_id;
        const Database* stale_db = meta->database;
        for (uint16_t b : meta->variant_buckets) {
          const string bfp = PlanCacheKeyWithPspBucket(fingerprint, b);
          ForgetThreadCompiledPlan(bfp, opt_bits, mem);
          if (stale_db == database) {
            PreparedPlanCache::Instance().Erase(bfp, opt_bits, mem);
          }
          PlanCacheOorTracker::Instance().Erase(
              PlanCacheKeyWithSettings(bfp, opt_bits, mem), stale_cid);
        }
        psp_reg.Erase(meta_key);
        PlanCacheOorTracker::Instance().Erase(meta_key, stale_cid);
        PreparedPlanCache::Instance().ErasePspTemplate(stale_cid, meta_key);
        meta = nullptr;
      }
      vector<PspPredicateInfo> psp_preds =
          ExtractPspPredicates(query, ctx, parameters);
      psp_bucket = ComputePspBucketKey(ctx, psp_preds, parameters);
      if (psp_bucket.has_value()) {
        PspTemplateMeta fresh;
        fresh.database = database;
        fresh.catalog_instance_id = fill_catalog_id;
        fresh.schema_epoch = fill_epoch;
        fresh.table_stats_epochs = fill_stats_epochs;
        fresh.predicates = std::move(psp_preds);
        meta = &psp_reg.Put(meta_key, std::move(fresh));
        if (!skip_oor_tracking) {
          SqlEngine::RecordPlanCacheOorBaseline(meta_key, database,
                                                fill_catalog_id, fill_epoch,
                                                fill_stats_epochs, ctx);
        }
      }
    }
    if (psp_bucket.has_value()) {
      if (const optional<uint16_t> evicted =
              PspTemplateRegistry::TouchVariantAndEvictOverflow(meta,
                                                                *psp_bucket)) {
        const string efp = PlanCacheKeyWithPspBucket(fingerprint, *evicted);
        ForgetThreadCompiledPlan(efp, opt_bits, mem);
        PlanCacheOorTracker::Instance().Erase(
            PlanCacheKeyWithSettings(efp, opt_bits, mem), fill_catalog_id);
      }
      store_fp = PlanCacheKeyWithPspBucket(fingerprint, *psp_bucket);
      if (share_global && meta != nullptr) {
        shared_psp_meta = *meta;
      }
    }
  } else if (enable_psp && !parameters.empty()) {
    auto& psp_reg = CurrentPspTemplates();
    psp_reg.SyncIfPlansCleared(CurrentCompiledPlans());
    PspTemplateMeta* meta = psp_reg.Find(meta_key);
    if (meta != nullptr && meta->database == database &&
        meta->catalog_instance_id == fill_catalog_id &&
        meta->schema_epoch == fill_epoch &&
        meta->table_stats_epochs == fill_stats_epochs &&
        PlanCacheOorTracker::Instance().IsFresh(meta_key, database,
                                                fill_catalog_id, fill_epoch)) {
      store_thread_plan = false;
    }
  }
  if (store_thread_plan) {
    if (!skip_oor_tracking) {
      if (compiled->immutable_exact_read) {
        SqlEngine::RecordPlanCacheOorBaseline(
            PlanCacheKeyWithSettings(fingerprint, opt_bits, mem), database,
            fill_catalog_id, fill_epoch, fill_stats_epochs, ctx);
      }
      SqlEngine::RecordPlanCacheOorBaseline(
          PlanCacheKeyWithSettings(store_fp, opt_bits, mem), database,
          fill_catalog_id, fill_epoch, fill_stats_epochs, ctx);
    }
    if (share_global) {
      // Publish the OOR baseline and compiled plan before the shared PSP
      // descriptor so concurrent readers resolving the bucket see the plan.
      // StoreThreadCompiledPlan below accounts for the single fill bump.
      PreparedPlanCache::Instance().Store(store_fp, compiled,
                                          /*count_fill=*/false);
      if (shared_psp_meta.has_value()) {
        PreparedPlanCache::Instance().StorePspTemplate(meta_key,
                                                       *shared_psp_meta);
      }
    }
    StoreThreadCompiledPlan(store_fp, std::move(compiled));
  }
}

void WarnOnUnexpectedOptimizerFailure(const Status& status,
                                      string_view optimizer) {
  if (status.GetCode() != SC::kNotImplemented) {
    LOG(WARN) << optimizer << " failed: " << ToString(status)
              << "; falling back to relational route";
  }
}

}  // namespace

namespace {

using SharedCeMetaMap = std::unordered_map<
    std::string, std::tuple<page_id_t, uint64_t, uint64_t, int64_t, uint64_t>>;

void ExportCeFeedbackToDatabase(Database* db,
                                const feedback::CeFeedbackCache* cache,
                                const SharedCeMetaMap& metas) {
  if (db == nullptr || cache == nullptr) {
    return;
  }
  const feedback::CeFeedbackSnapshot src = cache->ExportSnapshot();
  if (src.exact_entries.empty() && src.template_entries.empty()) {
    return;
  }
  Database::SharedCeFeedbackSnapshot dst;
  dst.has_schema_epoch = true;
  dst.schema_epoch =
      src.has_schema_epoch ? src.schema_epoch : db->SchemaEpoch();
  dst.table_metas.reserve(metas.size());
  for (const auto& [name, info] : metas) {
    dst.table_metas.push_back(
        Database::SharedCeFeedbackTableMeta{.table = name,
                                            .first_pid = std::get<0>(info),
                                            .layout_epoch = std::get<1>(info),
                                            .stats_epoch = std::get<2>(info),
                                            .analyzed_at_ms = std::get<3>(info),
                                            .drift_epoch = std::get<4>(info)});
  }
  dst.exact_entries.reserve(src.exact_entries.size());
  for (const auto& e : src.exact_entries) {
    dst.exact_entries.push_back(Database::SharedCeFeedbackExactEntry{
        .plan_signature = e.key.plan_signature,
        .layout_generation = e.key.layout_generation,
        .observed_rows = e.obs.observed_rows,
        .estimated_rows = e.obs.estimated_rows,
        .sample_count = e.obs.sample_count,
        .tables = e.tables});
  }
  dst.template_entries.reserve(src.template_entries.size());
  for (const auto& e : src.template_entries) {
    dst.template_entries.push_back(Database::SharedCeFeedbackTemplateEntry{
        .plan_signature = e.key.plan_signature,
        .layout_generation = e.key.layout_generation,
        .log_ratio_ema = e.obs.log_ratio_ema,
        .sample_count = e.obs.sample_count,
        .tables = e.tables});
  }
  db->MergeSharedCeFeedback(dst);
}

}  // namespace

// Caches are keyed by Database + epoch, so keep them alive across short-lived
// SqlEngine wrappers; stale entries are evicted lazily on lookup.
SqlEngine::SqlEngine(Database& database) : database_(&database) {
  EnsureExprStatCompilerRegistered(*database_);
  (void)ce_feedback_->SyncSchemaEpoch(database_->SchemaEpoch());
  const Database::SharedCeFeedbackSnapshot shared =
      database_->ExportSharedCeFeedback();
  if (!shared.exact_entries.empty() || !shared.template_entries.empty()) {
    feedback::CeFeedbackSnapshot dst;
    dst.has_schema_epoch = shared.has_schema_epoch;
    dst.schema_epoch = shared.schema_epoch;
    dst.exact_entries.reserve(shared.exact_entries.size());
    for (const auto& e : shared.exact_entries) {
      dst.exact_entries.push_back(feedback::CeFeedbackSnapshot::ExactEntry{
          .key = feedback::FeedbackKey{e.plan_signature, e.layout_generation},
          .obs =
              feedback::CardinalityObservation{
                  .observed_rows = e.observed_rows,
                  .estimated_rows = e.estimated_rows,
                  .sample_count = e.sample_count},
          .tables = e.tables});
    }
    dst.template_entries.reserve(shared.template_entries.size());
    for (const auto& e : shared.template_entries) {
      dst.template_entries.push_back(
          feedback::CeFeedbackSnapshot::TemplateEntry{
              .key =
                  feedback::FeedbackKey{e.plan_signature, e.layout_generation},
              .obs =
                  feedback::TemplateObservation{
                      .log_ratio_ema = e.log_ratio_ema,
                      .sample_count = e.sample_count},
              .tables = e.tables});
    }
    const bool has_drift_events = database_->CeFeedbackDriftEvents() != 0;
    for (const auto& m : shared.table_metas) {
      if (m.drift_epoch != 0 || has_drift_events) {
        (void)ce_feedback_->SyncTableDriftEpoch(m.table, m.drift_epoch);
      }
    }
    if (ce_feedback_->ImportSnapshot(dst)) {
      std::unordered_set<std::string> drifted;
      if (database_->CeFeedbackDriftEvents() != 0) {
        for (const auto& m : shared.table_metas) {
          const uint64_t live_drift =
              database_->TableCeFeedbackDriftEpoch(m.table);
          if (live_drift != m.drift_epoch) {
            (void)ce_feedback_->InvalidateTable(m.table);
            (void)ce_feedback_->SyncTableDriftEpoch(m.table, live_drift);
            drifted.insert(m.table);
          }
        }
      }
      std::scoped_lock lock(*ce_feedback_meta_mu_);
      for (const auto& m : shared.table_metas) {
        if (drifted.contains(m.table)) {
          continue;
        }
        (*ce_feedback_table_metas_)[m.table] =
            std::make_tuple(m.first_pid, m.layout_epoch, m.stats_epoch,
                            m.analyzed_at_ms, m.drift_epoch);
      }
    }
  }
}

SqlEngine::SqlEngine(
    Database& database,
    std::shared_ptr<feedback::CeFeedbackCache> shared_ce_feedback)
    : database_(&database),
      ce_feedback_(std::move(shared_ce_feedback)),
      ce_feedback_owner_(false) {
  EnsureExprStatCompilerRegistered(*database_);
}

SqlEngine::~SqlEngine() {
  if (ce_feedback_owner_ && !suppress_ce_feedback_record_ &&
      ce_feedback_dirty_txns_->load(std::memory_order_acquire) == 0) {
    FlushCeFeedbackToDatabase();
  }
}

void SqlEngine::FlushCeFeedbackToDatabase() const {
  if (database_ == nullptr || ce_feedback_ == nullptr) {
    return;
  }
  SharedCeMetaMap copy;
  {
    std::scoped_lock lock(*ce_feedback_meta_mu_);
    copy = *ce_feedback_table_metas_;
  }
  ExportCeFeedbackToDatabase(database_, ce_feedback_.get(), copy);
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
  const auto started = NowIf(PipelineExecutor::ThreadRuntimeProfiling());
  vector<Row> rows;
  ForEach([&](const Row& row) { rows.push_back(row); });
  if (PipelineExecutor::ThreadRuntimeProfiling()) {
    tls_sql_runtime_stats.collect_ns += ElapsedNs(started);
  }
  return rows;
}

int64_t QueryResult::AffectedRows() {
  Row row;
  const int64_t count =
      (Next(&row) && row.values_.size() >= 2 && row[1].type == VT::kInt64)
          ? row[1].value.int_value
          : 0;
  if (statement_type_.has_value() &&
      (*statement_type_ == StatementType::kInsert ||
       *statement_type_ == StatementType::kUpdate ||
       *statement_type_ == StatementType::kDelete ||
       *statement_type_ == StatementType::kMerge)) {
    Row extra;
    while (Next(&extra)) {
    }
  }
  return count;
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
    PrepareFn&& prepare_fn) {
  static const bool kTraceFuzzSql =
      pl::GetEnv("TINYLAMB_FUZZ_TRACE_SQL") != nullptr;
  if (kTraceFuzzSql) {
    std::cerr << "[fuzz-sql] " << trace_sql << "\n" << std::flush;
  }
  ++tls_sql_execution_count;
  *fused = *cte_push = 0;
  const auto started = NowIf(PipelineExecutor::ThreadRuntimeProfiling());
  try {
    StatusOr<Executor> prepared = prepare_fn();
    if (PipelineExecutor::ThreadRuntimeProfiling()) {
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
      static constexpr std::array<pair<VT, char>, 12> kTags = {{
          {VT::kNull, 'N'},
          {VT::kInt64, 'I'},
          {VT::kDouble, 'D'},
          {VT::kVarChar, 'S'},
          {VT::kDate, 'd'},
          {VT::kTimestamp, 'P'},
          {VT::kDatetime, 'M'},
          {VT::kTime, 't'},
          {VT::kInterval, 'v'},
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

struct CeFeedbackNodeTarget {
  uint64_t resource_id{0};
  feedback::FeedbackKey key{};
  optional<feedback::FeedbackKey> template_key;
  double estimated_rows{0.0};
  optional<double> raw_estimated_rows;
  vector<string> tables;
};

// Returns the pre-feedback raw base estimated row count for `p`, preferring
// `PlanBase::RawEstimatedRows()` populated by Cascades before CE feedback or
// template-multiplier overrides.
optional<double> PlanRawEstimatedRows(const PlanBase& p) noexcept {
  if (const auto raw = p.RawEstimatedRows();
      raw.has_value() && std::isfinite(*raw) && *raw >= 0.0) {
    return *raw;
  }
  const auto& est = p.ExplainInfo().estimated_rows;
  if (est.has_value() && std::isfinite(*est) && *est >= 0.0) {
    return *est;
  }
  return static_cast<double>(p.EmitRowCount());
}

class CeFeedbackObserverExecutor final : public ExecutorBase {
 public:
  CeFeedbackObserverExecutor(
      Executor inner, std::shared_ptr<feedback::CeFeedbackCache> cache,
      optional<feedback::FeedbackKey> key, double estimated_rows,
      optional<double> raw_estimated_rows, uint64_t expected_generation,
      std::shared_ptr<const std::atomic<bool>> cancel_signal,
      vector<string> tables = {},
      vector<CeFeedbackNodeTarget> node_targets = {},
      optional<feedback::FeedbackKey> template_key = nullopt,
      std::shared_ptr<UnprunedFactCollector> unpruned_facts = nullptr)
      : inner_(std::move(inner)),
        cache_(std::move(cache)),
        key_(key),
        template_key_(template_key),
        estimated_rows_(estimated_rows),
        raw_estimated_rows_(raw_estimated_rows),
        expected_generation_(expected_generation),
        cancel_signal_(std::move(cancel_signal)),
        tables_(std::move(tables)),
        node_targets_(std::move(node_targets)),
        unpruned_facts_(std::move(unpruned_facts)) {}

  size_t NextBatch(DataChunk* dst, size_t max_rows) override {
    const size_t n = inner_->NextBatch(dst, max_rows);
    if (inner_->GetStatus() != Status::kSuccess || IsCanceled()) {
      aborted_ = true;
      return n;
    }
    if (n > 0) {
      observed_rows_ += n;
    } else if (max_rows > 0) {
      // A zero-row pull request does not prove EOF (docs/ir/74-lambir.md
      // §4.12).
      RecordOnCleanEof();
    }
    return n;
  }

  [[nodiscard]] Status GetStatus() const override {
    return inner_->GetStatus();
  }
  void Dump(std::ostream& o, int indent) const override {
    inner_->Dump(o, indent);
  }
  void Explain(std::ostream& o, int indent) const override {
    inner_->Explain(o, indent);
  }
  [[nodiscard]] ExecutorBase* Inner() const noexcept { return inner_.get(); }

 private:
  [[nodiscard]] bool IsCanceled() const noexcept {
    return cancel_signal_ != nullptr &&
           cancel_signal_->load(std::memory_order_acquire);
  }

  void RecordOnCleanEof() {
    if (!recorded_ && !aborted_ && cache_ != nullptr &&
        inner_->GetStatus() == Status::kSuccess && !IsCanceled() &&
        Transaction::CheckThreadStatementTimeout().ok()) {
      recorded_ = true;
      const ExecutorBase* cur = inner_.get();
      while (const auto* w =
                 dynamic_cast<const CeFeedbackObserverExecutor*>(cur)) {
        cur = w->Inner();
      }
      const auto* l1b = dynamic_cast<const AdaptiveWaveBoundaryExecutor*>(cur);
      const auto* pipe = l1b != nullptr
                             ? l1b->ActivePipeline()
                             : dynamic_cast<const PipelineExecutor*>(cur);
      const bool root_ext_pruned =
          l1b != nullptr
              ? l1b->RootExternallyRuntimeFilterPruned()
              : (pipe != nullptr && pipe->RootExternallyRuntimeFilterPruned());
      if (key_.has_value() && !root_ext_pruned) {
        cache_->RecordIfGeneration(
            *key_, raw_estimated_rows_.value_or(estimated_rows_),
            static_cast<double>(observed_rows_), expected_generation_,
            feedback::ObservationKind::kComplete, tables_);
        if (template_key_.has_value() && raw_estimated_rows_.has_value()) {
          cache_->RecordTemplateIfGeneration(
              *template_key_, *raw_estimated_rows_,
              static_cast<double>(observed_rows_), expected_generation_,
              feedback::ObservationKind::kComplete, tables_);
        }
      }
      if (!node_targets_.empty() && (l1b != nullptr || pipe != nullptr)) {
        const auto facts = l1b != nullptr ? l1b->CollectRuntimeFacts()
                                          : pipe->CollectRuntimeFacts();
        unordered_map<uint64_t, const RuntimeFacts*> by_rid;
        by_rid.reserve(facts.size());
        for (const RuntimeFacts& f : facts) {
          by_rid.emplace(f.plan_resource_id, &f);
        }
        for (const CeFeedbackNodeTarget& t : node_targets_) {
          optional<uint64_t> unpruned_rows;
          const auto it = by_rid.find(t.resource_id);
          if (it != by_rid.end()) {
            const RuntimeFacts& f = *it->second;
            if (f.kind == feedback::ObservationKind::kComplete) {
              if (!f.pruned_by_external_runtime_filter) {
                unpruned_rows = f.output_rows;
              } else if (!root_ext_pruned && unpruned_facts_ != nullptr &&
                         unpruned_facts_->IsInternalOnlyRptNode(
                             t.resource_id)) {
                unpruned_rows = f.output_rows;
              }
            }
          }
          if (!unpruned_rows.has_value() && !root_ext_pruned &&
              unpruned_facts_ != nullptr) {
            unpruned_rows =
                unpruned_facts_->FindUnprunedTransferRows(t.resource_id);
          }
          if (!unpruned_rows.has_value()) {
            continue;
          }
          cache_->RecordIfGeneration(
              t.key, t.raw_estimated_rows.value_or(t.estimated_rows),
              static_cast<double>(*unpruned_rows), expected_generation_,
              feedback::ObservationKind::kComplete, t.tables);
          if (t.template_key.has_value() && t.raw_estimated_rows.has_value()) {
            cache_->RecordTemplateIfGeneration(
                *t.template_key, *t.raw_estimated_rows,
                static_cast<double>(*unpruned_rows), expected_generation_,
                feedback::ObservationKind::kComplete, t.tables);
          }
        }
      }
    }
  }

  Executor inner_;
  std::shared_ptr<feedback::CeFeedbackCache> cache_;
  optional<feedback::FeedbackKey> key_;
  optional<feedback::FeedbackKey> template_key_;
  double estimated_rows_{0.0};
  optional<double> raw_estimated_rows_;
  uint64_t expected_generation_{0};
  std::shared_ptr<const std::atomic<bool>> cancel_signal_;
  vector<string> tables_;
  vector<CeFeedbackNodeTarget> node_targets_;
  std::shared_ptr<UnprunedFactCollector> unpruned_facts_;
  size_t observed_rows_{0};
  bool recorded_{false};
  bool aborted_{false};
};

const ExecutorBase* UnwrapCeFeedbackObserver(
    const ExecutorBase* exec) noexcept {
  if (const auto* w = dynamic_cast<const CeFeedbackObserverExecutor*>(exec)) {
    return w->Inner();
  }
  return nullptr;
}

namespace {
class CeFeedbackAbortClearHook final : public TransactionFinishHook {
 public:
  explicit CeFeedbackAbortClearHook(
      std::weak_ptr<feedback::CeFeedbackCache> cache,
      std::weak_ptr<std::atomic<uint64_t>> dirty_txns = {},
      vector<string> tables_only = {})
      : cache_(std::move(cache)),
        dirty_txns_(std::move(dirty_txns)),
        tables_only_(std::move(tables_only)) {}

  void OnTransactionFinished(TransactionStatus status) noexcept override {
    if (auto dt = dirty_txns_.lock()) {
      const uint64_t cur = dt->load(std::memory_order_relaxed);
      if (cur > 0) {
        dt->fetch_sub(1, std::memory_order_release);
      }
    }
    if (status != TransactionStatus::kCommitted) {
      if (auto c = cache_.lock()) {
        if (tables_only_.empty()) {
          c->Clear();
        } else {
          for (const string& t : tables_only_) {
            (void)c->InvalidateTable(t);
          }
        }
      }
    }
  }

 private:
  std::weak_ptr<feedback::CeFeedbackCache> cache_;
  std::weak_ptr<std::atomic<uint64_t>> dirty_txns_;
  vector<string> tables_only_;
};

class CeFeedbackCommitFlushHook final : public TransactionFinishHook {
 public:
  CeFeedbackCommitFlushHook(Database* db,
                            std::weak_ptr<feedback::CeFeedbackCache> cache,
                            std::weak_ptr<SharedCeMetaMap> metas,
                            std::weak_ptr<std::mutex> meta_mu,
                            std::weak_ptr<std::atomic<uint64_t>> dirty_txns)
      : db_(db),
        cache_(std::move(cache)),
        metas_(std::move(metas)),
        meta_mu_(std::move(meta_mu)),
        dirty_txns_(std::move(dirty_txns)) {}

  void OnTransactionFinished(TransactionStatus status) noexcept override {
    if (status != TransactionStatus::kCommitted || db_ == nullptr) {
      return;
    }
    if (auto dt = dirty_txns_.lock();
        dt != nullptr && dt->load(std::memory_order_acquire) != 0) {
      return;
    }
    auto c = cache_.lock();
    auto m = metas_.lock();
    auto mu = meta_mu_.lock();
    if (!c || !m || !mu) {
      return;
    }
    SharedCeMetaMap copy;
    {
      std::scoped_lock lock(*mu);
      copy = *m;
    }
    ExportCeFeedbackToDatabase(db_, c.get(), copy);
  }

 private:
  Database* db_;
  std::weak_ptr<feedback::CeFeedbackCache> cache_;
  std::weak_ptr<SharedCeMetaMap> metas_;
  std::weak_ptr<std::mutex> meta_mu_;
  std::weak_ptr<std::atomic<uint64_t>> dirty_txns_;
};

}  // namespace

void SqlEngine::RegisterCeFeedbackMetadataAndHooks(
    TxnCtx& ctx, const vector<string>& tables) {
  if (database_ != nullptr && ce_feedback_owner_) {
    for (const string& tname : tables) {
      const string lower = AsciiToLower(tname);
      auto tbl_or = ctx.GetTable(lower);
      if (!tbl_or.HasValue() || tbl_or.Value() == nullptr) {
        continue;
      }
      const page_id_t fpid = tbl_or.Value()->FirstPageId();
      const uint64_t layout_ep = database_->TableLayoutEpoch(fpid);
      const uint64_t stats_ep = database_->TableStatsEpoch(lower);
      const int64_t analyzed_ms = database_->TablePersistedAnalyzedAtMs(lower);
      const uint64_t drift_ep =
          database_->CeFeedbackDriftEvents() != 0
              ? database_->TableCeFeedbackDriftEpoch(lower)
              : 0;
      if (ce_feedback_ != nullptr && drift_ep != 0) {
        (void)ce_feedback_->SyncTableDriftEpoch(lower, drift_ep);
      }
      std::scoped_lock lock(*ce_feedback_meta_mu_);
      (*ce_feedback_table_metas_)[lower] =
          std::make_tuple(fpid, layout_ep, stats_ep, analyzed_ms, drift_ep);
    }
  }
  const txn_id_t tid = ctx.txn_.ID();
  if (ctx.txn_.WriteEpoch() != 0 || ctx.txn_.IsCatalogDirty() ||
      ctx.txn_.IsStatsDirty()) {
    if (tid == 0 || ce_feedback_abort_hook_txn_ != tid) {
      ce_feedback_dirty_txns_->fetch_add(1, std::memory_order_release);
      ctx.txn_.AddFinishHook(make_shared<CeFeedbackAbortClearHook>(
          ce_feedback_, ce_feedback_dirty_txns_));
      if (tid != 0) {
        ce_feedback_abort_hook_txn_ = tid;
      }
    }
  } else if (ce_feedback_owner_ && database_ != nullptr &&
             !suppress_ce_feedback_record_ &&
             (tid == 0 || ce_feedback_flush_hook_txn_ != tid)) {
    ctx.txn_.AddFinishHook(make_shared<CeFeedbackCommitFlushHook>(
        database_, ce_feedback_, ce_feedback_table_metas_, ce_feedback_meta_mu_,
        ce_feedback_dirty_txns_));
    if (tid != 0) {
      ce_feedback_flush_hook_txn_ = tid;
    }
  }
}

namespace {

class CeFeedbackCommitInvalidateHook final : public TransactionFinishHook {
 public:
  CeFeedbackCommitInvalidateHook(Database* db, string table_name)
      : db_(db), table_name_(std::move(table_name)) {}

  void OnTransactionFinished(TransactionStatus status) noexcept override {
    if (status == TransactionStatus::kCommitted && db_ != nullptr &&
        !table_name_.empty()) {
      db_->InvalidateSharedCeFeedbackTable(table_name_, /*exact_only=*/false);
      db_->BumpTableCeFeedbackDriftEpoch(table_name_);
    }
  }

 private:
  Database* db_;
  string table_name_;
};

void SyncTableCeFeedbackEpochs(feedback::CeFeedbackCache* cache,
                               const Database* db, string_view lower,
                               uint64_t stats_epoch) {
  if (cache == nullptr) {
    return;
  }
  (void)cache->SyncTableStatsEpoch(lower, stats_epoch);
  if (db != nullptr && db->CeFeedbackDriftEvents() != 0) {
    (void)cache->SyncTableDriftEpoch(lower,
                                     db->TableCeFeedbackDriftEpoch(lower));
  }
}

void InvalidateCeFeedbackForTable(feedback::CeFeedbackCache* cache,
                                  const Database* db, string_view table,
                                  bool exact_only = false) {
  if (cache == nullptr) {
    return;
  }
  if (table.empty()) {
    cache->Clear();
    return;
  }
  const auto drop_one = [cache, exact_only](string_view name) {
    if (exact_only) {
      (void)cache->InvalidateTableExact(name);
    } else {
      (void)cache->InvalidateTable(name);
    }
  };
  const string lower = AsciiToLower(table);
  drop_one(lower);
  if (db != nullptr) {
    if (const auto phys =
            ResolveSessionTempTable(db->CatalogInstanceId(), table);
        phys.has_value()) {
      const string phys_lower = AsciiToLower(*phys);
      if (phys_lower != lower) {
        drop_one(phys_lower);
      }
    }
  }
}

bool IsUnconditionalDelete(const Statement& stmt) {
  if (stmt.Type() != ST::kDelete) {
    return false;
  }
  const Expr& where = dynamic_cast<const DeleteStatement&>(stmt).WhereClause();
  return !where || feedback::detail::IsConstTrueLiteral(where);
}

bool IsUnconditionalDeletePlan(const PlanBase* plan) noexcept {
  if (plan == nullptr) {
    return true;
  }
  const PlanBase* cur = plan;
  while (cur != nullptr && cur->NodeKind() == PlanKind::kRelationRename) {
    cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
  }
  if (cur == nullptr || cur->NodeKind() != PlanKind::kFullScan) {
    return false;
  }
  const auto& scan = static_cast<const FullScanPlan&>(*cur);
  return scan.PeekCompares().empty() &&
         scan.MaxRows() == std::numeric_limits<size_t>::max() &&
         !scan.SearchIndex().has_value();
}

// Returns the sole mutated target table for single-table DML (foreign keys in
// tinylamb are NO ACTION only, so DML never cascades into other tables).
string_view SingleTableDmlTarget(const Statement& stmt) {
  switch (stmt.Type()) {
    case ST::kInsert:
      return dynamic_cast<const InsertStatement&>(stmt).TableName();
    case ST::kUpdate: {
      const auto& upd = dynamic_cast<const UpdateStatement&>(stmt);
      return upd.HasNestedDml() ? string_view{} : string_view(upd.TableName());
    }
    case ST::kDelete:
      return dynamic_cast<const DeleteStatement&>(stmt).TableName();
    case ST::kMerge:
      return dynamic_cast<const MergeStatement&>(stmt).TargetTable();
    default:
      return {};
  }
}

optional<feedback::FeedbackKey> TryBuildCeFeedbackKey(
    const QueryData& query, TxnCtx& ctx, const OptimizerOptions& opt_options,
    const unordered_map<string, Plan>& inherited_shared_ctes,
    optional<CompiledPlan::SelectShape::CeFeedbackSpec>* spec_out = nullptr,
    vector<string>* phys_tables_out = nullptr,
    optional<feedback::FeedbackKey>* template_key_out = nullptr) {
  if (query.from_.empty()) {
    return nullopt;
  }
  vector<feedback::RelationInstance> instances;
  instances.reserve(query.from_.size());
  Schema in_sc;
  unordered_map<string, Schema> rel_schemas;
  for (const string& rel : query.from_) {
    const auto ait = query.aliases_.find(rel);
    const string& phys = ait != query.aliases_.end() ? ait->second : rel;
    if (inherited_shared_ctes.contains(phys) ||
        inherited_shared_ctes.contains(rel)) {
      return nullopt;
    }
    auto tbl_or = ctx.GetTable(phys);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return nullopt;
    }
    const Table& tbl = *tbl_or.Value();
    const string tbl_name(tbl.GetSchema().Name());
    instances.push_back(feedback::RelationInstance{
        .alias = rel,
        .physical_table = tbl_name,
        .layout_generation = ctx.TableLayoutEpoch(tbl),
    });
    in_sc = in_sc + rd::QualifySchema(tbl.GetSchema(), rel);
    rel_schemas.try_emplace(rel, tbl.GetSchema());
  }

  vector<Expr> kept_conjuncts;
  bool slots_preserved = true;
  if (query.where_) {
    const Expr& raw = query.where_;
    if (rd::ContainsQuery(raw) || rd::ContainsAggregate(raw) ||
        ContainsVolatileCall(raw)) {
      return nullopt;
    }
    const bool has_window_or_prepared_slot =
        sr::AnyExpressionNode(raw, [](const Expr& n) {
          if (n != nullptr && n->Type() == TT::kWindowFunctionExp) {
            return true;
          }
          const auto* ps = dynamic_cast<const ParameterSlot*>(n.get());
          return ps != nullptr && ps->UsesPreparedValues();
        });
    if (has_window_or_prepared_slot) {
      return nullopt;
    }
    const ScopedActiveRewriteSchema schema_guard(&in_sc);
    const auto rewrite_once = [&](const Expr& e) -> StatusOr<Expr> {
      ExpressionRewriter rw(opt_options.expression_rules);
      rw.set_schema(&in_sc);
      return rw.TryRewrite(e, RewriteContext::kPredicate);
    };
    auto rw1 = rewrite_once(raw);
    if (!rw1.HasValue() || !rw1.Value()) {
      return nullopt;
    }
    auto rw2 = rewrite_once(rw1.Value());
    if (!rw2.HasValue() || !rw2.Value()) {
      return nullopt;
    }
    const Expr rewritten = RewriteTypedArithmetic(rw2.Value(), in_sc);
    if (!rewritten) {
      return nullopt;
    }
    for (const Expr& c : SplitConjuncts(rewritten)) {
      if (!c) {
        continue;
      }
      if (c->Type() == TT::kConstantValue && !ContainsParameterSlot(c) &&
          !c->AsConstantValue().GetValue().IsNull() &&
          c->AsConstantValue().GetValue().Truthy()) {
        continue;
      }
      // Zero-relation conjuncts (e.g. WHERE false) stay in a root kSelection
      // rather than a scan/join group's pushed filter.
      if (c->TouchedColumns().empty()) {
        return nullopt;
      }
      kept_conjuncts.push_back(c);
    }
    // The optimizer closes inner-join equivalence classes
    // (`tree_equivalence_propagate`) and looks feedback up by the closed
    // conjunct set, so record under the same closure.
    if (query.outer_joins_.empty() && query.join_tree_ == nullptr) {
      for (Expr& eq :
           normalize::TransitiveEquiJoinClosure(kept_conjuncts, rel_schemas)) {
        kept_conjuncts.push_back(std::move(eq));
      }
    }
    if (spec_out != nullptr) {
      auto collect_slots = [](const Expr& e, unordered_set<size_t>* out) {
        (void)sr::AnyExpressionNode(e, [&](const Expr& n) {
          if (const auto* ps = dynamic_cast<const ParameterSlot*>(n.get())) {
            out->insert(ps->Index());
          }
          return false;
        });
      };
      unordered_set<size_t> raw_slots;
      unordered_set<size_t> kept_slots;
      collect_slots(raw, &raw_slots);
      for (const Expr& c : kept_conjuncts) {
        collect_slots(c, &kept_slots);
      }
      // Only reuse rewritten conjuncts across parametric replays when no
      // ParameterSlot was folded away into a fill-time literal.
      slots_preserved = (raw_slots == kept_slots);
    }
  }
  const uint8_t root_op = static_cast<uint8_t>(
      instances.size() == 1 ? cascades::LogicalOperator::kScan
                            : cascades::LogicalOperator::kJoin);
  vector<string> canon_phys_tables;
  const optional<feedback::FeedbackKey> key =
      feedback::BuildCanonicalFeedbackKey(root_op, instances, kept_conjuncts,
                                          &canon_phys_tables);
  if (!key.has_value()) {
    return nullopt;
  }
  if (template_key_out != nullptr) {
    *template_key_out =
        feedback::BuildTemplateFeedbackKey(root_op, instances, kept_conjuncts);
  }
  if (phys_tables_out != nullptr) {
    *phys_tables_out = std::move(canon_phys_tables);
  }
  if (spec_out != nullptr && slots_preserved) {
    vector<string> spec_aliases;
    vector<string> spec_phys;
    spec_aliases.reserve(instances.size());
    spec_phys.reserve(instances.size());
    for (const auto& inst : instances) {
      spec_aliases.push_back(inst.alias);
      spec_phys.push_back(inst.physical_table);
    }
    *spec_out = CompiledPlan::SelectShape::CeFeedbackSpec{
        .root_op = root_op,
        .aliases = std::move(spec_aliases),
        .phys_tables = std::move(spec_phys),
        .conjuncts = std::move(kept_conjuncts),
        .estimated_rows = 0.0,
    };
  }
  return key;
}

// Reserved `CeFeedbackSpec::root_op` sentinel encoding a compositional
// `feedback::FeedbackNode` tree (outer/semi/anti joins and GROUP BY
// aggregations) inside `CeFeedbackSpec::conjuncts` using plain INT64
// `ConstantValueExp` header tokens interleaved with real `Expression` nodes so
// `CloneSelectShapeForExecution` and `frame->bind` automatically rebind all
// `ParameterSlot`s without modifying `CompiledPlan::SelectShape`.
constexpr uint8_t kCeFeedbackSpecTreeTag = 0x80;

void CollectParamSlotIndices(const Expr& e, unordered_set<size_t>* out) {
  if (!e || out == nullptr) {
    return;
  }
  (void)sr::AnyExpressionNode(e, [&](const Expr& n) {
    if (const auto* ps = dynamic_cast<const ParameterSlot*>(n.get())) {
      out->insert(ps->Index());
    }
    return false;
  });
}

bool EncodeFeedbackTreeToSpec(const feedback::FeedbackNode& root,
                              vector<string>* aliases_out,
                              vector<string>* phys_tables_out,
                              vector<Expr>* tokens_out) {
  if (aliases_out == nullptr || phys_tables_out == nullptr ||
      tokens_out == nullptr) {
    return false;
  }
  aliases_out->clear();
  phys_tables_out->clear();
  tokens_out->clear();
  unordered_map<string, int64_t> alias_to_idx;
  auto push_int = [&](int64_t v) {
    tokens_out->push_back(ConstantValueExp(Value(v)));
  };
  auto emit = [&](auto&& self, const feedback::FeedbackNode& node,
                  uint32_t depth) -> bool {
    if (depth > feedback::detail::kMaxFeedbackTreeDepth) {
      return false;
    }
    switch (node.kind) {
      case feedback::FeedbackNode::Kind::kLeafSpj: {
        push_int(0);
        push_int(static_cast<int64_t>(node.instances.size()));
        for (const feedback::RelationInstance& inst : node.instances) {
          const string low_alias = AsciiToLower(inst.alias);
          if (low_alias.empty() || inst.physical_table.empty()) {
            return false;
          }
          auto it = alias_to_idx.find(low_alias);
          int64_t idx = 0;
          if (it != alias_to_idx.end()) {
            if (!IdentifierEquals(
                    (*phys_tables_out)[static_cast<size_t>(it->second)],
                    inst.physical_table)) {
              return false;
            }
            idx = it->second;
          } else {
            idx = static_cast<int64_t>(aliases_out->size());
            aliases_out->push_back(inst.alias);
            phys_tables_out->push_back(inst.physical_table);
            alias_to_idx.emplace(low_alias, idx);
          }
          push_int(idx);
        }
        push_int(static_cast<int64_t>(node.conjuncts.size()));
        for (const Expr& c : node.conjuncts) {
          if (!c) {
            return false;
          }
          tokens_out->push_back(c);
        }
        return true;
      }
      case feedback::FeedbackNode::Kind::kKindedJoin: {
        if (!node.left || !node.right ||
            !feedback::IsSupportedFeedbackJoinKind(node.join_kind)) {
          return false;
        }
        push_int(1);
        push_int(static_cast<int64_t>(static_cast<uint8_t>(node.join_kind)));
        if (!self(self, *node.left, depth + 1) ||
            !self(self, *node.right, depth + 1)) {
          return false;
        }
        push_int(static_cast<int64_t>(node.on_conjuncts.size()));
        for (const Expr& c : node.on_conjuncts) {
          if (!c) {
            return false;
          }
          tokens_out->push_back(c);
        }
        return true;
      }
      case feedback::FeedbackNode::Kind::kAggregation: {
        if (!node.child) {
          return false;
        }
        push_int(2);
        if (!self(self, *node.child, depth + 1)) {
          return false;
        }
        push_int(static_cast<int64_t>(node.group_keys.size()));
        for (const Expr& gk : node.group_keys) {
          if (!gk) {
            return false;
          }
          tokens_out->push_back(gk);
        }
        return true;
      }
    }
    return false;
  };
  return emit(emit, root, 0) && !aliases_out->empty();
}

std::shared_ptr<const feedback::FeedbackNode> DecodeFeedbackTreeFromSpec(
    const vector<feedback::RelationInstance>& instances,
    const vector<Expr>& raw_tokens, const vector<Expr>& bound_tokens) {
  if (raw_tokens.size() != bound_tokens.size() || bound_tokens.empty()) {
    return nullptr;
  }
  size_t cursor = 0;
  auto read_int = [&](int64_t* out) -> bool {
    if (cursor >= bound_tokens.size()) {
      return false;
    }
    const Expr& raw = raw_tokens[cursor];
    const Expr& tok = bound_tokens[cursor];
    if (!raw || !tok ||
        dynamic_cast<const ParameterSlot*>(raw.get()) != nullptr ||
        tok->Type() != TT::kConstantValue) {
      return false;
    }
    const Value& v = tok->AsConstantValue().GetValue();
    if (v.IsNull() || v.type != VT::kInt64 || v.IsUnsigned()) {
      return false;
    }
    *out = v.value.int_value;
    ++cursor;
    return true;
  };
  auto read_exprs = [&](vector<Expr>* out) -> bool {
    int64_t count = 0;
    if (!read_int(&count) || count < 0 ||
        static_cast<size_t>(count) > bound_tokens.size() - cursor) {
      return false;
    }
    out->clear();
    out->reserve(static_cast<size_t>(count));
    for (int64_t i = 0; i < count; ++i) {
      const Expr& e = bound_tokens[cursor++];
      if (!e) {
        return false;
      }
      out->push_back(e);
    }
    return true;
  };
  auto parse =
      [&](auto&& self,
          uint32_t depth) -> std::shared_ptr<const feedback::FeedbackNode> {
    if (depth > feedback::detail::kMaxFeedbackTreeDepth) {
      return nullptr;
    }
    int64_t tag = -1;
    if (!read_int(&tag)) {
      return nullptr;
    }
    if (tag == 0) {
      int64_t rel_count = 0;
      if (!read_int(&rel_count) || rel_count <= 0 ||
          static_cast<size_t>(rel_count) > bound_tokens.size() - cursor) {
        return nullptr;
      }
      vector<feedback::RelationInstance> insts;
      insts.reserve(static_cast<size_t>(rel_count));
      for (int64_t i = 0; i < rel_count; ++i) {
        int64_t idx = -1;
        if (!read_int(&idx) || idx < 0 ||
            static_cast<size_t>(idx) >= instances.size()) {
          return nullptr;
        }
        insts.push_back(instances[static_cast<size_t>(idx)]);
      }
      vector<Expr> conjs;
      if (!read_exprs(&conjs)) {
        return nullptr;
      }
      return feedback::FeedbackNode::Spj(std::move(insts), std::move(conjs));
    }
    if (tag == 1) {
      int64_t raw_jk = -1;
      if (!read_int(&raw_jk) || raw_jk < 0 ||
          static_cast<size_t>(raw_jk) >= kJoinKindCount) {
        return nullptr;
      }
      const auto jk = static_cast<JoinKind>(static_cast<uint8_t>(raw_jk));
      if (!feedback::IsSupportedFeedbackJoinKind(jk)) {
        return nullptr;
      }
      auto left = self(self, depth + 1);
      auto right = self(self, depth + 1);
      vector<Expr> on_conjs;
      if (!left || !right || !read_exprs(&on_conjs)) {
        return nullptr;
      }
      return feedback::FeedbackNode::KindedJoin(
          jk, std::move(left), std::move(right), std::move(on_conjs));
    }
    if (tag == 2) {
      auto child = self(self, depth + 1);
      vector<Expr> gkeys;
      if (!child || !read_exprs(&gkeys)) {
        return nullptr;
      }
      return feedback::FeedbackNode::Aggregation(std::move(child),
                                                 std::move(gkeys));
    }
    return nullptr;
  };
  auto root = parse(parse, 0);
  return (root && cursor == bound_tokens.size()) ? root : nullptr;
}

optional<feedback::FeedbackKey> TryBuildReplayedCeFeedbackKey(
    const CompiledPlan::SelectShape::CeFeedbackSpec& spec, TxnCtx& ctx,
    const optional<LambExecutionFrame>& frame, size_t param_count,
    optional<feedback::FeedbackKey>* template_key_out = nullptr) {
  if (spec.aliases.empty() || spec.aliases.size() != spec.phys_tables.size()) {
    return nullopt;
  }
  vector<feedback::RelationInstance> instances;
  instances.reserve(spec.aliases.size());
  for (size_t i = 0; i < spec.aliases.size(); ++i) {
    auto tbl_or = ctx.GetTable(spec.phys_tables[i]);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return nullopt;
    }
    instances.push_back(feedback::RelationInstance{
        .alias = spec.aliases[i],
        .physical_table = spec.phys_tables[i],
        .layout_generation = ctx.TableLayoutEpoch(*tbl_or.Value()),
    });
  }
  vector<Expr> bound_conjuncts;
  bound_conjuncts.reserve(spec.conjuncts.size());
  for (const Expr& c : spec.conjuncts) {
    if (!c) {
      return nullopt;
    }
    if (frame.has_value()) {
      const bool bad_slot = sr::AnyExpressionNode(c, [&](const Expr& n) {
        const auto* ps = dynamic_cast<const ParameterSlot*>(n.get());
        return ps != nullptr && ps->Index() >= param_count;
      });
      if (bad_slot) {
        return nullopt;
      }
    }
    const Expr bound = (frame.has_value() && frame->bind) ? frame->bind(c) : c;
    if (!bound) {
      return nullopt;
    }
    const bool has_prepared = sr::AnyExpressionNode(bound, [](const Expr& n) {
      const auto* ps = dynamic_cast<const ParameterSlot*>(n.get());
      return ps != nullptr && ps->UsesPreparedValues();
    });
    if (has_prepared) {
      return nullopt;
    }
    bound_conjuncts.push_back(bound);
  }
  if (spec.root_op == kCeFeedbackSpecTreeTag) {
    auto root =
        DecodeFeedbackTreeFromSpec(instances, spec.conjuncts, bound_conjuncts);
    if (!root) {
      return nullopt;
    }
    if (template_key_out != nullptr) {
      const bool is_empty_agg =
          root->kind == feedback::FeedbackNode::Kind::kAggregation &&
          root->group_keys.empty();
      *template_key_out = is_empty_agg
                              ? nullopt
                              : feedback::BuildTemplateFeedbackTreeKey(*root);
    }
    return feedback::BuildCanonicalFeedbackTreeKey(*root);
  }
  if (template_key_out != nullptr) {
    *template_key_out = feedback::BuildTemplateFeedbackKey(
        spec.root_op, instances, bound_conjuncts);
  }
  return feedback::BuildCanonicalFeedbackKey(spec.root_op, instances,
                                             bound_conjuncts);
}

struct CeFeedbackRelEntry {
  string alias;
  string phys;
  uint64_t layout_generation{0};
};

// Canonical key builder for intermediate RuntimeFacts targets; delegates to
// BuildCanonicalFeedbackKey so intermediate observations match optimizer lookup
// and root observations.
optional<feedback::FeedbackKey> BuildCeFeedbackKeyFromParts(
    uint8_t op_tag, std::span<const CeFeedbackRelEntry> rels,
    std::span<const Expr> conjuncts, vector<string>* lower_tables_out,
    optional<feedback::FeedbackKey>* template_key_out = nullptr) {
  vector<feedback::RelationInstance> instances;
  instances.reserve(rels.size());
  for (const CeFeedbackRelEntry& r : rels) {
    instances.push_back(
        feedback::RelationInstance{.alias = r.alias,
                                   .physical_table = r.phys,
                                   .layout_generation = r.layout_generation});
  }
  vector<string> canon_phys;
  auto key = feedback::BuildCanonicalFeedbackKey(op_tag, instances, conjuncts,
                                                 &canon_phys);
  if (!key.has_value()) {
    return nullopt;
  }
  if (template_key_out != nullptr) {
    *template_key_out =
        feedback::BuildTemplateFeedbackKey(op_tag, instances, conjuncts);
  }
  if (lower_tables_out != nullptr) {
    lower_tables_out->clear();
    lower_tables_out->reserve(canon_phys.size());
    for (const string& t : canon_phys) {
      lower_tables_out->push_back(AsciiToLower(t));
    }
  }
  return key;
}

// Extracts the preserved-side inner-join base tables and subquery-free
// predicates touching only those tables so analytical queries (GROUP BY,
// aggregates, HAVING, DISTINCT, WINDOW, WITH, LEFT OUTER JOIN, WHERE
// subqueries) can safely collect intermediate Scan/InnerJoin RuntimeFacts.
bool BuildIntermediateCeFeedbackQuery(
    const SelStmt& sel, TxnCtx& ctx,
    const unordered_map<string, Plan>& inherited_shared_ctes,
    QueryData* out_query) {
  if (out_query == nullptr || sel.Sources().empty()) {
    return false;
  }
  unordered_set<string> cte_names;
  for (const auto& [cte_name, _] : sel.WithQueries()) {
    cte_names.insert(AsciiToLower(cte_name));
  }
  for (const SelSrc& src : sel.Sources()) {
    if (src.from_nested_join || !src.nested_sources.empty() ||
        src.sample.has_value() || src.vector_search.has_value() ||
        !src.using_columns.empty() || src.join_type == JT::kRight ||
        src.join_type == JT::kFull) {
      return false;
    }
  }
  unordered_set<string> seen_aliases;
  vector<Expr> join_and_where;
  for (size_t i = 0; i < sel.Sources().size(); ++i) {
    const SelSrc& src = sel.Sources()[i];
    if (i > 0 && src.join_type == JT::kLeft) {
      break;
    }
    if (src.query || src.unnest || src.is_lateral || src.table.empty()) {
      continue;
    }
    const string low_tbl = AsciiToLower(src.table);
    if (cte_names.contains(low_tbl) ||
        inherited_shared_ctes.contains(src.table)) {
      continue;
    }
    const string rel = !src.alias.empty() ? src.alias : src.table;
    if (!seen_aliases.insert(AsciiToLower(rel)).second) {
      return false;
    }
    auto tbl_or = ctx.GetTable(src.table);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return false;
    }
    out_query->from_.push_back(rel);
    if (!src.alias.empty() && src.alias != src.table) {
      out_query->aliases_.emplace(src.alias, src.table);
    }
    if (i > 0 && src.join_condition &&
        !ContainsQueryExpression(src.join_condition)) {
      for (const Expr& c : SplitConjuncts(src.join_condition)) {
        if (c && !ContainsQueryExpression(c)) {
          join_and_where.push_back(c);
        }
      }
    }
  }
  if (out_query->from_.empty()) {
    return false;
  }
  vector<Schema> included_schemas;
  included_schemas.reserve(out_query->from_.size());
  for (const string& rel : out_query->from_) {
    const auto ait = out_query->aliases_.find(rel);
    const string& phys = ait != out_query->aliases_.end() ? ait->second : rel;
    auto tbl_or = ctx.GetTable(phys);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      return false;
    }
    included_schemas.push_back(tbl_or.Value()->GetSchema());
  }
  auto col_in_included = [&](const CN& cn) -> bool {
    if (!cn.schema.empty()) {
      return rg::any_of(out_query->from_, [&](const string& r) {
        return IdentifierEquals(r, cn.schema);
      });
    }
    size_t matches = 0;
    for (const Schema& sc : included_schemas) {
      if (sc.Offset(cn) >= 0) {
        ++matches;
      }
    }
    return matches == 1;
  };
  auto expr_only_included = [&](const Expr& c) -> bool {
    if (!c || ContainsQueryExpression(c)) {
      return false;
    }
    const auto touched = c->TouchedColumns();
    if (touched.empty()) {
      return false;
    }
    return rg::all_of(touched, col_in_included);
  };
  vector<Expr> kept;
  for (const Expr& c : join_and_where) {
    if (expr_only_included(c)) {
      kept.push_back(c);
    }
  }
  if (sel.WhereClause()) {
    for (const Expr& c : SplitConjuncts(sel.WhereClause())) {
      if (expr_only_included(c)) {
        kept.push_back(c);
      }
    }
  }
  if (!kept.empty()) {
    Expr combined = kept[0];
    for (size_t i = 1; i < kept.size(); ++i) {
      combined = BinaryExpressionExp(std::move(combined), BinaryOperation::kAnd,
                                     kept[i]);
    }
    out_query->where_ = std::move(combined);
  }
  return true;
}

bool IsSupportedFeedbackAggPlan(const AggregationPlan& agg) {
  if (agg.Having() != nullptr) {
    return false;
  }
  size_t agg_count = 0;
  bool has_partial = false;
  auto inspect = [&](auto&& self, const Expr& e) -> void {
    if (!e || has_partial) {
      return;
    }
    if (e->Type() == TT::kAggregateExp) {
      const auto pm = e->AsAggregateExpression().GetPartialMode();
      if (pm == PartialAggMode::kPartial || pm == PartialAggMode::kCombine) {
        has_partial = true;
        return;
      }
      ++agg_count;
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  for (const NamedExpr& ne : agg.Aggregates()) {
    if (ne.name.starts_with("$pre_agg_")) {
      return false;
    }
    inspect(inspect, ne.expression);
    if (has_partial) {
      return false;
    }
  }
  return agg_count > 0;
}

using CeFeedbackColRenameMap = unordered_map<string, CN>;

bool TryComposeCeFeedbackProjectionRenames(
    const vector<NamedExpr>& cols, const CeFeedbackColRenameMap& child_renames,
    CeFeedbackColRenameMap* out_renames) {
  if (cols.empty()) {
    return false;
  }
  bool all_identity = true;
  CeFeedbackColRenameMap composed;
  composed.reserve(cols.size());
  for (const NamedExpr& ne : cols) {
    if (!ne.expression || ne.expression->Type() != TT::kColumnValue) {
      return false;
    }
    CN src = AsCol(ne.expression);
    if (src.name.empty() || src.name == "*") {
      return false;
    }
    const string_view out_name =
        ne.name.empty() ? string_view(src.name) : string_view(ne.name);
    if (out_name.empty() || out_name == "*") {
      return false;
    }
    if (!ne.name.empty() && !IdentifierEquals(ne.name, src.name)) {
      all_identity = false;
    }
    if (src.schema.empty() && !child_renames.empty()) {
      if (const auto it = child_renames.find(AsciiToLower(src.name));
          it != child_renames.end()) {
        if (it->second.name.empty()) {
          return false;
        }
        src = it->second;
      }
    }
    if (!composed.emplace(AsciiToLower(out_name), std::move(src)).second) {
      return false;
    }
  }
  *out_renames = all_identity && child_renames.empty()
                     ? CeFeedbackColRenameMap{}
                     : std::move(composed);
  return true;
}

CeFeedbackColRenameMap MergeCeFeedbackColRenames(
    const CeFeedbackColRenameMap& left, const CeFeedbackColRenameMap& right) {
  if (left.empty()) return right;
  if (right.empty()) return left;
  CeFeedbackColRenameMap merged = left;
  for (const auto& [k, v] : right) {
    auto [it, inserted] = merged.emplace(k, v);
    if (!inserted) {
      it->second = CN{};
    }
  }
  return merged;
}

void CollectSelectPredParamSlots(const SelStmt& sel,
                                 unordered_set<size_t>* out) {
  if (out == nullptr) {
    return;
  }
  CollectParamSlotIndices(sel.WhereClause(), out);
  for (const SelSrc& src : sel.Sources()) {
    CollectParamSlotIndices(src.join_condition, out);
  }
}

bool SelectHasJoinOrWhereSubquery(const SelStmt& sel) {
  if (ContainsQueryExpression(sel.WhereClause())) {
    return true;
  }
  return rg::any_of(sel.Sources(), [](const SelSrc& src) {
    return ContainsQueryExpression(src.join_condition);
  });
}

bool SelectAllowsExtendedCeFeedbackTree(const SelStmt& sel) {
  return sel.WithQueries().empty() &&
         rg::none_of(sel.Sources(), [](const SelSrc& s) {
           return s.from_nested_join || !s.nested_sources.empty() ||
                  s.sample.has_value() || s.vector_search.has_value() ||
                  s.query || s.unnest || s.is_lateral;
         });
}

vector<CeFeedbackNodeTarget> CollectIntermediateCeFeedbackTargets(
    const Plan& plan, const QueryData& query, TxnCtx& ctx,
    const OptimizerOptions& opt_options,
    const unordered_map<string, Plan>& inherited_shared_ctes,
    optional<feedback::FeedbackKey> root_key,
    const vector<Expr>* pre_rewritten_where = nullptr,
    bool allow_agg_descent = false, bool allow_limit_above_agg = false,
    vector<CompiledPlan::SelectShape::CeFeedbackNodeSpec>* specs_out = nullptr,
    bool slots_preserved = true, bool allow_agg_emit = false,
    bool allow_tree_emit = false,
    const unordered_set<size_t>* raw_pred_slots = nullptr) {
  const bool allow_extended = allow_agg_emit || allow_tree_emit;
  const bool allow_single_rel = !root_key.has_value();
  if (!plan || (query.from_.empty() && !allow_extended) ||
      (!allow_single_rel && !allow_extended && query.from_.size() <= 1) ||
      !query.samples_.empty() || !query.outer_joins_.empty() ||
      query.join_tree_ != nullptr || !query.derived_plans_.empty() ||
      !query.lifted_ctes_.recursive.empty()) {
    return {};
  }
  vector<CeFeedbackRelEntry> rels;
  rels.reserve(query.from_.size());
  vector<Schema> rel_schemas;
  rel_schemas.reserve(query.from_.size());
  unordered_map<string, Schema> rel_schema_map;
  Schema in_sc;
  for (const string& rel : query.from_) {
    const auto ait = query.aliases_.find(rel);
    const string& phys = ait != query.aliases_.end() ? ait->second : rel;
    if (inherited_shared_ctes.contains(phys) ||
        inherited_shared_ctes.contains(rel)) {
      if (!allow_extended) return {};
      rels.clear();
      rel_schemas.clear();
      rel_schema_map.clear();
      in_sc = Schema();
      break;
    }
    if (rg::any_of(rels, [&](const CeFeedbackRelEntry& e) {
          return IdentifierEquals(e.alias, rel);
        })) {
      if (!allow_extended) return {};
      rels.clear();
      rel_schemas.clear();
      rel_schema_map.clear();
      in_sc = Schema();
      break;
    }
    auto tbl_or = ctx.GetTable(phys);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      if (!allow_extended) return {};
      rels.clear();
      rel_schemas.clear();
      rel_schema_map.clear();
      in_sc = Schema();
      break;
    }
    const Table& tbl = *tbl_or.Value();
    rels.push_back(
        {rel, string(tbl.GetSchema().Name()), ctx.TableLayoutEpoch(tbl)});
    rel_schemas.push_back(tbl.GetSchema());
    rel_schema_map.try_emplace(rel, tbl.GetSchema());
    in_sc = in_sc + rd::QualifySchema(tbl.GetSchema(), rel);
  }
  auto has_disallowed_expr = [](const Expr& e) {
    if (!e) return false;
    if (rd::ContainsQuery(e) || rd::ContainsAggregate(e) ||
        ContainsVolatileCall(e)) {
      return true;
    }
    return sr::AnyExpressionNode(e, [](const Expr& n) {
      if (n != nullptr && n->Type() == TT::kWindowFunctionExp) return true;
      const auto* ps = dynamic_cast<const ParameterSlot*>(n.get());
      return ps != nullptr && ps->UsesPreparedValues();
    });
  };
  auto rewrite_conjuncts_for = [&](const Expr& raw,
                                   const Schema& sc) -> optional<vector<Expr>> {
    if (!raw) return vector<Expr>{};
    if (has_disallowed_expr(raw)) return nullopt;
    const ScopedActiveRewriteSchema schema_guard(&sc);
    const auto rewrite_once = [&](const Expr& e) -> StatusOr<Expr> {
      ExpressionRewriter rw(opt_options.expression_rules);
      rw.set_schema(&sc);
      return rw.TryRewrite(e, RewriteContext::kPredicate);
    };
    auto rw1 = rewrite_once(raw);
    if (!rw1.HasValue() || !rw1.Value()) return nullopt;
    auto rw2 = rewrite_once(rw1.Value());
    if (!rw2.HasValue() || !rw2.Value()) return nullopt;
    const Expr rewritten = RewriteTypedArithmetic(rw2.Value(), sc);
    if (!rewritten) return nullopt;
    vector<Expr> out;
    for (const Expr& c : SplitConjuncts(rewritten)) {
      if (!c) continue;
      if (c->Type() == TT::kConstantValue && !ContainsParameterSlot(c) &&
          !c->AsConstantValue().GetValue().IsNull() &&
          c->AsConstantValue().GetValue().Truthy()) {
        continue;
      }
      out.push_back(c);
    }
    return out;
  };
  auto rewrite_conjuncts = [&](const Expr& raw) -> optional<vector<Expr>> {
    return rewrite_conjuncts_for(raw, in_sc);
  };
  auto map_col_rel = [&](const CN& col) -> optional<size_t> {
    if (!col.schema.empty()) {
      optional<size_t> found;
      for (size_t i = 0; i < rels.size(); ++i) {
        if (IdentifierEquals(rels[i].alias, col.schema)) {
          if (found.has_value()) return nullopt;
          found = i;
        }
      }
      return found;
    }
    optional<size_t> found;
    for (size_t i = 0; i < rel_schemas.size(); ++i) {
      if (rel_schemas[i].Offset(col) >= 0) {
        if (found.has_value()) return nullopt;
        found = i;
      }
    }
    return found;
  };
  struct ExpectedConj {
    Expr expr;
    string text;
    vector<size_t> rel_ids;
  };
  // Sound strictly because the entry guard (ce_feedback_eligible,
  // outer_joins_.empty(), join_tree_ == nullptr) and the JoinKind::kInner
  // check exclude outer-join null-supplying sides; Schema::operator+ above
  // relies on the same guard so NOT NULL bits cannot be invalidated by padding.
  auto is_tautological_not_null = [&](const Expr& c) -> bool {
    const auto* u = dynamic_cast<const UnaryExpression*>(c.get());
    if (u == nullptr || u->Op() != UnaryOperation::kIsNotNull || !u->Child() ||
        u->Child()->Type() != TT::kColumnValue) {
      return false;
    }
    const CN& cn = AsCol(u->Child());
    const auto rid = map_col_rel(cn);
    if (!rid.has_value()) return false;
    const int off = rel_schemas[*rid].Offset(CN("", cn.name));
    return off >= 0 &&
           rel_schemas[*rid].GetColumn(static_cast<size_t>(off)).IsNotNull();
  };
  vector<ExpectedConj> expected_conjs;
  unordered_set<string> expected_all;
  bool effective_slots_preserved = slots_preserved;
  if (query.where_ && !rels.empty()) {
    optional<vector<Expr>> owned_conjs;
    const vector<Expr>* conjs = pre_rewritten_where;
    if (conjs == nullptr) {
      owned_conjs = rewrite_conjuncts(query.where_);
      if (!owned_conjs.has_value()) {
        if (!allow_extended) return {};
        rels.clear();
        rel_schemas.clear();
        rel_schema_map.clear();
        in_sc = Schema();
      } else {
        for (Expr& eq : normalize::TransitiveEquiJoinClosure(*owned_conjs,
                                                             rel_schema_map)) {
          owned_conjs->push_back(std::move(eq));
        }
        if (specs_out != nullptr && effective_slots_preserved) {
          unordered_set<size_t> raw_slots;
          unordered_set<size_t> kept_slots;
          CollectParamSlotIndices(query.where_, &raw_slots);
          for (const Expr& c : *owned_conjs) {
            CollectParamSlotIndices(c, &kept_slots);
          }
          effective_slots_preserved = (raw_slots == kept_slots);
        }
        conjs = &*owned_conjs;
      }
    }
    if (!rels.empty() && conjs != nullptr) {
      bool expected_ok = true;
      for (const Expr& c : *conjs) {
        if (!c || is_tautological_not_null(c)) continue;
        const auto touched = c->TouchedColumns();
        if (touched.empty()) {
          expected_ok = false;
          break;
        }
        vector<size_t> rids;
        for (const CN& cn : touched) {
          const auto rid = map_col_rel(cn);
          if (!rid.has_value()) {
            expected_ok = false;
            break;
          }
          rids.push_back(*rid);
        }
        if (!expected_ok) break;
        rg::sort(rids);
        rids.erase(std::unique(rids.begin(), rids.end()), rids.end());
        string txt = c->ToString();
        expected_all.insert(txt);
        expected_conjs.push_back({c, std::move(txt), std::move(rids)});
      }
      if (!expected_ok) {
        if (!allow_extended) return {};
        rels.clear();
        rel_schemas.clear();
        rel_schema_map.clear();
        expected_conjs.clear();
        expected_all.clear();
        in_sc = Schema();
      }
    }
  }
  auto is_subset = [](const vector<size_t>& sub, const vector<size_t>& sup) {
    return std::includes(sup.begin(), sup.end(), sub.begin(), sub.end());
  };
  auto expected_for = [&](const vector<size_t>& rids, vector<Expr>* exprs_out) {
    unordered_set<string> texts;
    if (exprs_out != nullptr) exprs_out->clear();
    for (const ExpectedConj& ec : expected_conjs) {
      if (is_subset(ec.rel_ids, rids)) {
        if (texts.insert(ec.text).second && exprs_out != nullptr) {
          exprs_out->push_back(ec.expr);
        }
      }
    }
    return texts;
  };
  auto requalify_single = [&](const Expr& e, size_t rel_id) -> Expr {
    if (!e) return e;
    const string& alias = rels[rel_id].alias;
    const string& phys = rels[rel_id].phys;
    return sr::MapExpression(
        e, [](const Expr&) { return true; },
        [&](const Expr& node) -> Expr {
          if (node && node->Type() == TT::kColumnValue) {
            const CN& cn = AsCol(node);
            if (cn.schema.empty() || IdentifierEquals(cn.schema, phys)) {
              return ColumnValueExp(CN(alias, cn.name));
            }
          }
          return node;
        });
  };
  auto add_expr_preds = [&](const Expr& e, optional<size_t> single_rel,
                            unordered_set<string>* applied,
                            vector<Expr>* applied_exprs = nullptr) -> bool {
    if (!e) return true;
    const Expr norm = single_rel ? requalify_single(e, *single_rel) : e;
    for (const Expr& piece : SplitConjuncts(norm)) {
      if (!piece) continue;
      if (has_disallowed_expr(piece)) return false;
      if (is_tautological_not_null(piece)) continue;
      if (piece->Type() == TT::kConstantValue &&
          !ContainsParameterSlot(piece) &&
          !piece->AsConstantValue().GetValue().IsNull() &&
          piece->AsConstantValue().GetValue().Truthy()) {
        continue;
      }
      string raw_txt = piece->ToString();
      if (expected_all.contains(raw_txt)) {
        applied->insert(std::move(raw_txt));
        if (applied_exprs != nullptr) applied_exprs->push_back(piece);
        continue;
      }
      auto conjs = rewrite_conjuncts(piece);
      if (!conjs.has_value()) return false;
      for (const Expr& c : *conjs) {
        if (is_tautological_not_null(c)) continue;
        applied->insert(c->ToString());
        if (applied_exprs != nullptr) applied_exprs->push_back(c);
      }
    }
    return true;
  };
  auto resolve_scan_rel = [&](const PlanBase& p,
                              optional<size_t> active_rel) -> optional<size_t> {
    if (active_rel.has_value()) return active_rel;
    const string_view sname = p.ScanSource() != nullptr
                                  ? p.ScanSource()->GetSchema().Name()
                                  : p.GetSchema().Name();
    if (sname.empty()) return nullopt;
    optional<size_t> found;
    for (size_t i = 0; i < rels.size(); ++i) {
      if (IdentifierEquals(rels[i].alias, sname) ||
          IdentifierEquals(rels[i].phys, sname)) {
        if (found.has_value()) return nullopt;
        found = i;
      }
    }
    return found;
  };
  auto node_est_rows = [](const PlanBase& p) -> double {
    const auto& est = p.ExplainInfo().estimated_rows;
    if (est.has_value() && std::isfinite(*est) && *est >= 0.0) return *est;
    return static_cast<double>(p.EmitRowCount());
  };
  using TreeSchemaMap = unordered_map<string, pair<string, Schema>>;
  struct SubtreeInfo {
    bool eligible{false};
    vector<size_t> rel_ids;
    unordered_set<string> applied;
    vector<Expr> applied_exprs;
    std::shared_ptr<const feedback::FeedbackNode> tree;
    TreeSchemaMap tree_schemas;
    CeFeedbackColRenameMap tree_col_renames;
    unordered_set<string> tree_peek_texts;
    bool tree_non_peek_slots_lost{false};

    [[nodiscard]] bool TreeSlotsLost() const noexcept {
      return tree_non_peek_slots_lost || !tree_peek_texts.empty();
    }
  };
  auto resolve_tree_table = [&](const PlanBase& p) -> const Table* {
    const Table* tbl = p.ScanSource();
    if (tbl == nullptr || tbl->GetSchema().Name().empty()) {
      return nullptr;
    }
    const string phys(tbl->GetSchema().Name());
    if (inherited_shared_ctes.contains(phys)) {
      return nullptr;
    }
    auto tbl_or = ctx.GetTable(phys);
    if (!tbl_or.HasValue() || !tbl_or.Value() ||
        tbl_or.Value()->FirstPageId() != tbl->FirstPageId()) {
      return nullptr;
    }
    return tbl;
  };
  auto build_tree_combined_schema = [](const TreeSchemaMap& schemas) {
    vector<string> keys;
    keys.reserve(schemas.size());
    for (const auto& [k, _] : schemas) {
      keys.push_back(k);
    }
    rg::sort(keys);
    Schema out;
    for (const string& k : keys) {
      const auto& [alias, sc] = schemas.at(k);
      out = out + rd::QualifySchema(sc, alias);
    }
    return out;
  };
  auto qualify_tree_expr = [&](const Expr& e, const TreeSchemaMap& schemas,
                               const CeFeedbackColRenameMap& renames,
                               bool* ok_out = nullptr) -> Expr {
    if (!e || schemas.empty()) {
      return e;
    }
    return sr::MapExpression(
        e, [](const Expr&) { return true; },
        [&](const Expr& node) -> Expr {
          if (!node || node->Type() != TT::kColumnValue) {
            return node;
          }
          CN cn = AsCol(node);
          bool replaced = false;
          if (cn.schema.empty() && !renames.empty()) {
            if (const auto it = renames.find(AsciiToLower(cn.name));
                it != renames.end()) {
              if (it->second.name.empty()) {
                if (ok_out != nullptr) *ok_out = false;
                return node;
              }
              cn = it->second;
              replaced = true;
            }
          }
          if (cn.schema.empty()) {
            string matched;
            size_t hits = 0;
            for (const auto& [_, entry] : schemas) {
              if (entry.second.Offset(CN("", cn.name)) >= 0) {
                matched = entry.first;
                if (++hits > 1) break;
              }
            }
            if (hits == 1) {
              return ColumnValueExp(CN(std::move(matched), cn.name));
            }
          } else {
            const string low_s = AsciiToLower(cn.schema);
            if (!schemas.contains(low_s)) {
              string matched;
              size_t hits = 0;
              for (const auto& [_, entry] : schemas) {
                if (IdentifierEquals(entry.second.Name(), cn.schema)) {
                  matched = entry.first;
                  if (++hits > 1) break;
                }
              }
              if (hits == 1) {
                return ColumnValueExp(CN(std::move(matched), cn.name));
              }
            }
          }
          return replaced ? ColumnValueExp(std::move(cn)) : node;
        });
  };
  auto append_tree_pred = [&](const Expr& raw, const TreeSchemaMap& schemas,
                              const CeFeedbackColRenameMap& renames,
                              bool strip_taut_nn, vector<Expr>* conjs_out,
                              bool* slots_lost_out) -> bool {
    if (!raw) return true;
    bool q_ok = true;
    const Expr qualified = qualify_tree_expr(raw, schemas, renames, &q_ok);
    if (!q_ok) {
      return false;
    }
    const Schema sc = build_tree_combined_schema(schemas);
    auto rw = rewrite_conjuncts_for(qualified, sc);
    if (!rw.has_value()) {
      return false;
    }
    unordered_set<size_t> before_slots;
    unordered_set<size_t> after_slots;
    CollectParamSlotIndices(qualified, &before_slots);
    for (const Expr& c : *rw) {
      if (!c) continue;
      if (strip_taut_nn && c->Type() == TT::kUnaryExp) {
        const auto& u = c->AsUnaryExpression();
        if (u.Op() == UnaryOperation::kIsNotNull && u.Child() &&
            u.Child()->Type() == TT::kColumnValue) {
          const CN& cn = AsCol(u.Child());
          const auto sit = schemas.find(AsciiToLower(cn.schema));
          if (sit != schemas.end()) {
            const int off = sit->second.second.Offset(CN("", cn.name));
            if (off >= 0 &&
                sit->second.second.GetColumn(static_cast<size_t>(off))
                    .IsNotNull()) {
              continue;
            }
          }
        }
      }
      CollectParamSlotIndices(c, &after_slots);
      conjs_out->push_back(c);
    }
    if (before_slots != after_slots && slots_lost_out != nullptr) {
      *slots_lost_out = true;
    }
    return true;
  };
  auto verify_index_bounds =
      [](const PlanBase& p, const Index& idx, const vector<Value>& beg,
         const vector<Value>& end,
         const vector<pair<vector<Value>, vector<Value>>>& pts,
         size_t skip_prefix, const Expr& scan_pred, const Schema& sc,
         string_view alias) -> bool {
    (void)p;
    const bool has_bounds =
        !beg.empty() || !end.empty() || !pts.empty() || skip_prefix > 0;
    if (!has_bounds) {
      return true;
    }
    if (!scan_pred || feedback::detail::IsConstTrueLiteral(scan_pred)) {
      return false;
    }
    const Expr phys_pred = sr::MapExpression(
        scan_pred, [](const Expr&) { return true; },
        [&](const Expr& node) -> Expr {
          if (node && node->Type() == TT::kColumnValue) {
            const CN& cn = AsCol(node);
            if (!cn.schema.empty() && IdentifierEquals(cn.schema, alias)) {
              return ColumnValueExp(CN(string(sc.Name()), cn.name));
            }
          }
          return node;
        });
    unordered_map<slot_t, vector<Value>> pt_sets;
    vector<Expr> disjs, rpreds;
    const plan_detail::FilterRangeMap ranges = plan_detail::ExtractFilterBounds(
        phys_pred, sc, &pt_sets, &disjs, &rpreds);
    const auto vals_exact_eq = [](const vector<Value>& a,
                                  const vector<Value>& b) -> bool {
      if (a.size() != b.size()) return false;
      for (size_t i = 0; i < a.size(); ++i) {
        if (a[i].IsNull() != b[i].IsNull()) return false;
        if (a[i].IsNull()) continue;
        if (a[i].type != b[i].type || a[i].IsUnsigned() != b[i].IsUnsigned() ||
            a[i].Collation() != b[i].Collation()) {
          return false;
        }
        if (CompareForOrderBy(a[i], b[i]) != 0) return false;
      }
      return true;
    };
    const auto ranges_exact_eq =
        [&](const vector<pair<vector<Value>, vector<Value>>>& a,
            const vector<pair<vector<Value>, vector<Value>>>& b) {
          if (a.size() != b.size()) return false;
          for (size_t i = 0; i < a.size(); ++i) {
            if (!vals_exact_eq(a[i].first, b[i].first) ||
                !vals_exact_eq(a[i].second, b[i].second)) {
              return false;
            }
          }
          return true;
        };
    if (!pts.empty()) {
      if (beg.empty() && end.empty() && skip_prefix == 0) {
        const auto exp_pts_false = plan_detail::BuildIndexPointRanges(
            idx, ranges, pt_sets, /*allow_range_overlap=*/false);
        const auto exp_pts_true = plan_detail::BuildIndexPointRanges(
            idx, ranges, pt_sets, /*allow_range_overlap=*/true);
        return ranges_exact_eq(pts, exp_pts_false) ||
               ranges_exact_eq(pts, exp_pts_true);
      }
      return false;
    }
    if (skip_prefix == 0) {
      vector<Value> exp_beg, exp_end;
      for (const slot_t s : idx.sc_.key_) {
        const auto rit = ranges.find(s);
        if (rit == ranges.end() ||
            (!rit->second.min && !rit->second.max && exp_beg.empty())) {
          break;
        }
        if (rit->second.min) exp_beg.push_back(*rit->second.min);
        if (rit->second.max) exp_end.push_back(*rit->second.max);
        if (!rit->second.IsEq()) break;
      }
      return vals_exact_eq(beg, exp_beg) && vals_exact_eq(end, exp_end);
    }
    if (skip_prefix == 1 && idx.sc_.key_.size() >= 2) {
      const auto rit = ranges.find(idx.sc_.key_[1]);
      if (rit != ranges.end()) {
        vector<Value> exp_beg, exp_end;
        if (rit->second.min) exp_beg.push_back(*rit->second.min);
        if (rit->second.max) exp_end.push_back(*rit->second.max);
        return vals_exact_eq(beg, exp_beg) && vals_exact_eq(end, exp_end);
      }
    }
    return false;
  };
  vector<CeFeedbackNodeTarget> targets;
  unordered_set<feedback::FeedbackKey, feedback::FeedbackKeyHash> seen_keys;
  if (root_key.has_value()) {
    seen_keys.insert(*root_key);
  }
  auto maybe_emit_tree = [&](const PlanBase& p,
                             const feedback::FeedbackNode& node,
                             bool tree_slots_lost) {
    if (node.kind != feedback::FeedbackNode::Kind::kKindedJoin &&
        node.kind != feedback::FeedbackNode::Kind::kAggregation) {
      return;
    }
    vector<string> lower_tbls;
    const optional<feedback::FeedbackKey> key =
        feedback::BuildCanonicalFeedbackTreeKey(node, &lower_tbls);
    if (!key.has_value() || !seen_keys.insert(*key).second) {
      return;
    }
    const bool is_empty_agg =
        node.kind == feedback::FeedbackNode::Kind::kAggregation &&
        node.group_keys.empty();
    const optional<feedback::FeedbackKey> tkey =
        is_empty_agg ? nullopt : feedback::BuildTemplateFeedbackTreeKey(node);
    const uint64_t rid = p.ResourceId();
    const double est = node_est_rows(p);
    const optional<double> raw_est = PlanRawEstimatedRows(p);
    if (specs_out != nullptr && rid != 0) {
      vector<string> spec_aliases;
      vector<string> spec_phys;
      vector<Expr> spec_tokens;
      if (EncodeFeedbackTreeToSpec(node, &spec_aliases, &spec_phys,
                                   &spec_tokens)) {
        bool node_exact_only = tree_slots_lost || !effective_slots_preserved ||
                               raw_pred_slots == nullptr;
        if (!node_exact_only) {
          unordered_set<size_t> kept_slots;
          for (const Expr& tok : spec_tokens) {
            CollectParamSlotIndices(tok, &kept_slots);
          }
          node_exact_only = (kept_slots != *raw_pred_slots);
        }
        specs_out->push_back(CompiledPlan::SelectShape::CeFeedbackNodeSpec{
            .resource_id = rid,
            .spec =
                CompiledPlan::SelectShape::CeFeedbackSpec{
                    .root_op = kCeFeedbackSpecTreeTag,
                    .aliases = std::move(spec_aliases),
                    .phys_tables = std::move(spec_phys),
                    .conjuncts = std::move(spec_tokens),
                    .estimated_rows = est,
                    .raw_estimated_rows = raw_est,
                },
            .exact_params_only = node_exact_only,
        });
      }
    }
    targets.push_back(CeFeedbackNodeTarget{
        .resource_id = rid,
        .key = *key,
        .template_key = tkey,
        .estimated_rows = est,
        .raw_estimated_rows = raw_est,
        .tables = std::move(lower_tbls),
    });
  };
  auto maybe_emit = [&](const PlanBase& p, const SubtreeInfo& info) {
    if (!info.eligible || info.rel_ids.empty()) {
      return;
    }
    vector<Expr> exp_exprs;
    const auto exp_texts = expected_for(info.rel_ids, &exp_exprs);
    // For single-table analytical queries (no root key), skip unfiltered base
    // scans so plain SELECT COUNT(*)/GROUP BY/DISTINCT without WHERE do not
    // record trivial table-size entries.
    if (!root_key.has_value() && info.rel_ids.size() == 1 &&
        exp_exprs.empty()) {
      return;
    }
    bool preds_match = (info.applied == exp_texts);
    if (!preds_match && info.rel_ids.size() >= 3 &&
        info.applied.size() < exp_texts.size()) {
      unordered_set<string> closed = info.applied;
      for (const Expr& eq : normalize::TransitiveEquiJoinClosure(
               info.applied_exprs, rel_schema_map)) {
        if (eq) {
          closed.insert(eq->ToString());
        }
      }
      preds_match = (closed == exp_texts);
    }
    if (!preds_match) return;
    vector<CeFeedbackRelEntry> sub_rels;
    sub_rels.reserve(info.rel_ids.size());
    for (size_t idx : info.rel_ids) sub_rels.push_back(rels[idx]);
    const uint8_t op_tag = static_cast<uint8_t>(
        sub_rels.size() == 1 ? cascades::LogicalOperator::kScan
                             : cascades::LogicalOperator::kJoin);
    vector<string> lower_tbls;
    optional<feedback::FeedbackKey> tkey;
    const optional<feedback::FeedbackKey> key = BuildCeFeedbackKeyFromParts(
        op_tag, sub_rels, exp_exprs, &lower_tbls, &tkey);
    if (key.has_value() && seen_keys.insert(*key).second) {
      const uint64_t rid = p.ResourceId();
      const double est = node_est_rows(p);
      const optional<double> raw_est = PlanRawEstimatedRows(p);
      if (specs_out != nullptr && rid != 0) {
        vector<string> spec_aliases;
        vector<string> spec_phys;
        spec_aliases.reserve(sub_rels.size());
        spec_phys.reserve(sub_rels.size());
        for (const CeFeedbackRelEntry& r : sub_rels) {
          spec_aliases.push_back(r.alias);
          spec_phys.push_back(r.phys);
        }
        specs_out->push_back(CompiledPlan::SelectShape::CeFeedbackNodeSpec{
            .resource_id = rid,
            .spec =
                CompiledPlan::SelectShape::CeFeedbackSpec{
                    .root_op = op_tag,
                    .aliases = std::move(spec_aliases),
                    .phys_tables = std::move(spec_phys),
                    .conjuncts = exp_exprs,
                    .estimated_rows = est,
                    .raw_estimated_rows = raw_est,
                },
            .exact_params_only = !effective_slots_preserved,
        });
      }
      targets.push_back(CeFeedbackNodeTarget{
          .resource_id = rid,
          .key = *key,
          .template_key = tkey,
          .estimated_rows = est,
          .raw_estimated_rows = raw_est,
          .tables = std::move(lower_tbls),
      });
    }
  };
  struct VisitCtx {
    optional<size_t> active_rel;
    string active_tree_alias;
    bool legacy_blocked{false};
    bool allow_limit_descent{false};
    bool under_limit{false};
    bool allow_legacy_emit{true};
    bool local_agg_emit{false};
    bool local_tree_emit{false};
  };
  auto visit = [&](auto&& self, const PlanBase* p,
                   const VisitCtx& vc) -> SubtreeInfo {
    if (p == nullptr) return {};
    switch (p->NodeKind()) {
      case PlanKind::kRelationRename: {
        const auto& rn = static_cast<const RelationRenamePlan&>(*p);
        if (rn.IsSharedCte()) {
          return {};
        }
        VisitCtx next = vc;
        next.allow_limit_descent = false;
        if (!rn.RelationName().empty()) {
          next.active_tree_alias = rn.RelationName();
          optional<size_t> matched_rel;
          for (size_t i = 0; i < rels.size(); ++i) {
            if (IdentifierEquals(rels[i].alias, rn.RelationName())) {
              matched_rel = i;
              break;
            }
          }
          if (matched_rel.has_value()) {
            next.active_rel = matched_rel;
          } else {
            if (!allow_extended) {
              return {};
            }
            next.active_rel = nullopt;
            next.legacy_blocked = true;
          }
        }
        SubtreeInfo sub = self(self, rn.GetSource().get(), next);
        if (vc.allow_legacy_emit && !vc.under_limit) {
          maybe_emit(*p, sub);
        }
        return sub;
      }
      case PlanKind::kProjection: {
        const auto& pr = static_cast<const ProjectionPlan&>(*p);
        SubtreeInfo sub = self(self, pr.GetSource().get(), vc);
        if (vc.allow_legacy_emit && !vc.under_limit) {
          maybe_emit(*p, sub);
        }
        if (sub.tree) {
          CeFeedbackColRenameMap composed;
          if (TryComposeCeFeedbackProjectionRenames(
                  pr.Columns(), sub.tree_col_renames, &composed)) {
            sub.tree_col_renames = std::move(composed);
          } else {
            sub.tree.reset();
            sub.tree_schemas.clear();
            sub.tree_col_renames.clear();
            sub.tree_peek_texts.clear();
          }
        }
        return sub;
      }
      case PlanKind::kFullScan: {
        const auto& fs = static_cast<const FullScanPlan&>(*p);
        if (fs.MaxRows() != std::numeric_limits<size_t>::max()) {
          return {};
        }
        SubtreeInfo info;
        const optional<size_t> rid =
            vc.legacy_blocked ? nullopt : resolve_scan_rel(*p, vc.active_rel);
        if (rid.has_value()) {
          bool peek_ok = true;
          for (const IntegerPeekCompare& pc : fs.PeekCompares()) {
            if (pc.column >= rel_schemas[*rid].ColumnCount()) {
              peek_ok = false;
              break;
            }
            const Column& col = rel_schemas[*rid].GetColumn(pc.column);
            if (col.IsUnsigned() || col.Type() != VT::kInt64) {
              peek_ok = false;
              break;
            }
            const Expr peek_expr = BinaryExpressionExp(
                ColumnValueExp(CN(rels[*rid].alias, col.Name().name)), pc.op,
                ConstantValueExp(Value(pc.constant)));
            if (!add_expr_preds(peek_expr, *rid, &info.applied)) {
              peek_ok = false;
              break;
            }
          }
          if (peek_ok) {
            info.eligible = true;
            info.rel_ids = {*rid};
            if (vc.allow_legacy_emit && !vc.under_limit &&
                fs.PeekCompares().empty()) {
              maybe_emit(*p, info);
            }
          } else {
            info.applied.clear();
          }
        }
        if (allow_extended) {
          if (const Table* tbl = resolve_tree_table(*p)) {
            const Schema& sc = tbl->GetSchema();
            const string phys(sc.Name());
            const string alias =
                !vc.active_tree_alias.empty() ? vc.active_tree_alias : phys;
            vector<Expr> peek_conjs;
            unordered_set<string> peek_texts;
            bool peek_ok = true;
            for (const IntegerPeekCompare& pc : fs.PeekCompares()) {
              if (pc.column >= sc.ColumnCount()) {
                peek_ok = false;
                break;
              }
              const Column& col = sc.GetColumn(pc.column);
              if (col.IsUnsigned() || col.Type() != VT::kInt64) {
                peek_ok = false;
                break;
              }
              const Expr peek_expr = BinaryExpressionExp(
                  ColumnValueExp(CN(alias, col.Name().name)), pc.op,
                  ConstantValueExp(Value(pc.constant)));
              auto rw = rewrite_conjuncts_for(peek_expr,
                                              rd::QualifySchema(sc, alias));
              if (!rw.has_value()) {
                peek_ok = false;
                break;
              }
              for (const Expr& c : *rw) {
                if (!c) continue;
                peek_texts.insert(c->ToString());
                peek_conjs.push_back(c);
              }
            }
            if (peek_ok) {
              info.tree = feedback::FeedbackNode::Spj(
                  {feedback::RelationInstance{
                      .alias = alias,
                      .physical_table = phys,
                      .layout_generation = ctx.TableLayoutEpoch(*tbl)}},
                  std::move(peek_conjs));
              info.tree_schemas.emplace(AsciiToLower(alias),
                                        std::make_pair(alias, sc));
              info.tree_peek_texts = std::move(peek_texts);
            }
          }
        }
        return info;
      }
      case PlanKind::kIndexScan:
      case PlanKind::kIndexOnlyScan: {
        const bool is_idx = p->NodeKind() == PlanKind::kIndexScan;
        const Index& idx =
            is_idx ? static_cast<const IndexScanPlan&>(*p).GetIndex()
                   : static_cast<const IndexOnlyScanPlan&>(*p).GetIndex();
        const auto& beg =
            is_idx ? static_cast<const IndexScanPlan&>(*p).BeginKey()
                   : static_cast<const IndexOnlyScanPlan&>(*p).BeginKey();
        const auto& end =
            is_idx ? static_cast<const IndexScanPlan&>(*p).EndKey()
                   : static_cast<const IndexOnlyScanPlan&>(*p).EndKey();
        const auto& pts =
            is_idx ? static_cast<const IndexScanPlan&>(*p).PointRanges()
                   : static_cast<const IndexOnlyScanPlan&>(*p).PointRanges();
        const size_t skip_prefix =
            is_idx ? static_cast<const IndexScanPlan&>(*p).SkipPrefixCols() : 0;
        const Expr& scan_pred =
            is_idx ? static_cast<const IndexScanPlan&>(*p).ScanPredicate()
                   : static_cast<const IndexOnlyScanPlan&>(*p).ScanPredicate();
        SubtreeInfo info;
        const optional<size_t> rid =
            vc.legacy_blocked ? nullopt : resolve_scan_rel(*p, vc.active_rel);
        if (rid.has_value()) {
          if (verify_index_bounds(*p, idx, beg, end, pts, skip_prefix,
                                  scan_pred, rel_schemas[*rid],
                                  rels[*rid].alias)) {
            if (add_expr_preds(scan_pred, *rid, &info.applied)) {
              info.eligible = true;
              info.rel_ids = {*rid};
              if (vc.allow_legacy_emit && !vc.under_limit) {
                maybe_emit(*p, info);
              }
            } else {
              info.applied.clear();
            }
          }
        }
        if (allow_extended) {
          if (const Table* tbl = resolve_tree_table(*p)) {
            const Schema& sc = tbl->GetSchema();
            const string phys(sc.Name());
            const string alias =
                !vc.active_tree_alias.empty() ? vc.active_tree_alias : phys;
            if (verify_index_bounds(*p, idx, beg, end, pts, skip_prefix,
                                    scan_pred, sc, alias)) {
              TreeSchemaMap tsm;
              tsm.emplace(AsciiToLower(alias), std::make_pair(alias, sc));
              vector<Expr> conjs;
              bool slots_lost = false;
              if (append_tree_pred(scan_pred, tsm, CeFeedbackColRenameMap{},
                                   /*strip_taut_nn=*/false, &conjs,
                                   &slots_lost)) {
                info.tree = feedback::FeedbackNode::Spj(
                    {feedback::RelationInstance{
                        .alias = alias,
                        .physical_table = phys,
                        .layout_generation = ctx.TableLayoutEpoch(*tbl)}},
                    std::move(conjs));
                info.tree_schemas = std::move(tsm);
                info.tree_non_peek_slots_lost = slots_lost;
              }
            }
          }
        }
        return info;
      }
      case PlanKind::kSelection: {
        const auto& sp = static_cast<const SelectionPlan&>(*p);
        SubtreeInfo sub = self(self, sp.Src().get(), vc);
        if (sub.eligible) {
          const optional<size_t> single =
              sub.rel_ids.size() == 1 ? optional<size_t>(sub.rel_ids.front())
                                      : nullopt;
          if (!add_expr_preds(sp.Predicate(), single, &sub.applied,
                              &sub.applied_exprs)) {
            sub.eligible = false;
            sub.rel_ids.clear();
            sub.applied.clear();
            sub.applied_exprs.clear();
          } else if (vc.allow_legacy_emit && !vc.under_limit) {
            maybe_emit(*p, sub);
          }
        }
        if (sub.tree) {
          if (sub.tree->kind == feedback::FeedbackNode::Kind::kLeafSpj) {
            vector<Expr> added;
            bool slots_lost = sub.tree_non_peek_slots_lost;
            if (!append_tree_pred(sp.Predicate(), sub.tree_schemas,
                                  sub.tree_col_renames, /*strip_taut_nn=*/false,
                                  &added, &slots_lost)) {
              sub.tree.reset();
              sub.tree_schemas.clear();
              sub.tree_peek_texts.clear();
            } else {
              unordered_set<string> added_texts;
              for (const Expr& c : added) {
                if (c) added_texts.insert(c->ToString());
              }
              vector<Expr> merged;
              merged.reserve(sub.tree->conjuncts.size() + added.size());
              for (const Expr& existing : sub.tree->conjuncts) {
                if (!existing) continue;
                const string txt = existing->ToString();
                // Prefer the SelectionPlan conjunct over a baked FullScan
                // IntegerPeekCompare literal so ParameterSlots survive replay.
                if (sub.tree_peek_texts.contains(txt) &&
                    added_texts.contains(txt)) {
                  sub.tree_peek_texts.erase(txt);
                  continue;
                }
                merged.push_back(existing);
              }
              for (Expr& c : added) {
                merged.push_back(std::move(c));
              }
              sub.tree = feedback::FeedbackNode::Spj(sub.tree->instances,
                                                     std::move(merged));
              sub.tree_non_peek_slots_lost = slots_lost;
            }
          } else {
            sub.tree.reset();
            sub.tree_schemas.clear();
            sub.tree_peek_texts.clear();
          }
        }
        return sub;
      }
      case PlanKind::kProduct:
      case PlanKind::kMergeJoin: {
        const bool is_prod = p->NodeKind() == PlanKind::kProduct;
        const PlanBase* lp =
            is_prod ? static_cast<const ProductPlan&>(*p).Left().get()
                    : static_cast<const MergeJoinPlan&>(*p).Left().get();
        const PlanBase* rp =
            is_prod ? static_cast<const ProductPlan&>(*p).Right().get()
                    : static_cast<const MergeJoinPlan&>(*p).Right().get();
        const JoinKind jk = is_prod
                                ? static_cast<const ProductPlan&>(*p).Kind()
                                : static_cast<const MergeJoinPlan&>(*p).Kind();
        const bool is_lookup =
            is_prod &&
            (static_cast<const ProductPlan&>(*p).Lookup().has_value() ||
             static_cast<const ProductPlan&>(*p).RightTable() != nullptr);
        if (jk == JoinKind::kSingle || jk == JoinKind::kMark) {
          if (lp != nullptr) {
            VisitCtx lctx = vc;
            lctx.active_rel = nullopt;
            lctx.active_tree_alias.clear();
            lctx.legacy_blocked = false;
            lctx.allow_limit_descent = false;
            lctx.local_agg_emit = false;
            (void)self(self, lp, lctx);
          }
          return {};
        }
        const auto& lkeys =
            is_prod ? static_cast<const ProductPlan&>(*p).LeftKeys()
                    : static_cast<const MergeJoinPlan&>(*p).LeftKeys();
        const auto& rkeys =
            is_prod ? static_cast<const ProductPlan&>(*p).RightKeys()
                    : static_cast<const MergeJoinPlan&>(*p).RightKeys();
        const auto& null_safe_vec =
            is_prod ? static_cast<const ProductPlan&>(*p).KeyNullSafe()
                    : static_cast<const MergeJoinPlan&>(*p).KeyNullSafe();
        const Expr residual =
            is_prod ? static_cast<const ProductPlan&>(*p).ResidualNote()
                    : static_cast<const MergeJoinPlan&>(*p).Residual();
        auto build_join_tree_preds =
            [&](const TreeSchemaMap& merged_schemas,
                const CeFeedbackColRenameMap& merged_renames,
                vector<Expr>* preds_out, bool* slots_lost_out) -> bool {
          if (lkeys.size() != rkeys.size()) {
            return false;
          }
          for (size_t ki = 0; ki < lkeys.size(); ++ki) {
            const bool ns = ki < null_safe_vec.size() && null_safe_vec[ki];
            const Expr eq =
                BinaryExpressionExp(ColumnValueExp(lkeys[ki]),
                                    ns ? BinaryOperation::kIsNotDistinctFrom
                                       : BinaryOperation::kEquals,
                                    ColumnValueExp(rkeys[ki]));
            bool q_ok = true;
            preds_out->push_back(
                qualify_tree_expr(eq, merged_schemas, merged_renames, &q_ok));
            if (!q_ok) {
              return false;
            }
          }
          if (residual) {
            return append_tree_pred(residual, merged_schemas, merged_renames,
                                    /*strip_taut_nn=*/false, preds_out,
                                    slots_lost_out);
          }
          return true;
        };
        if (feedback::IsSupportedFeedbackJoinKind(jk)) {
          VisitCtx lctx = vc;
          lctx.active_rel = nullopt;
          lctx.active_tree_alias.clear();
          lctx.legacy_blocked = false;
          lctx.allow_limit_descent = false;
          lctx.local_agg_emit = false;
          lctx.allow_legacy_emit =
              vc.allow_legacy_emit &&
              (jk != JoinKind::kRightOuter && jk != JoinKind::kFullOuter);
          VisitCtx rctx = lctx;
          rctx.allow_legacy_emit =
              vc.allow_legacy_emit && jk == JoinKind::kRightOuter && !is_lookup;
          rctx.local_tree_emit = vc.local_tree_emit && !is_lookup;
          SubtreeInfo left;
          SubtreeInfo right;
          if (lp != nullptr && (lctx.allow_legacy_emit || allow_extended)) {
            left = self(self, lp, lctx);
          }
          if (rp != nullptr && (rctx.allow_legacy_emit || allow_extended)) {
            right = self(self, rp, rctx);
          }
          if (!allow_extended || is_lookup || !left.tree || !right.tree ||
              left.tree->kind == feedback::FeedbackNode::Kind::kAggregation ||
              right.tree->kind == feedback::FeedbackNode::Kind::kAggregation) {
            return {};
          }
          TreeSchemaMap merged_schemas = left.tree_schemas;
          for (const auto& [k, v] : right.tree_schemas) {
            if (!merged_schemas.emplace(k, v).second) {
              return {};
            }
          }
          CeFeedbackColRenameMap merged_renames = MergeCeFeedbackColRenames(
              left.tree_col_renames, right.tree_col_renames);
          vector<Expr> on_conjs;
          bool slots_lost = left.TreeSlotsLost() || right.TreeSlotsLost();
          if (!build_join_tree_preds(merged_schemas, merged_renames, &on_conjs,
                                     &slots_lost)) {
            return {};
          }
          auto join_node = feedback::FeedbackNode::KindedJoin(
              jk, left.tree, right.tree, std::move(on_conjs));
          if (vc.local_tree_emit && !vc.under_limit) {
            maybe_emit_tree(*p, *join_node, slots_lost);
          }
          SubtreeInfo out;
          out.tree = std::move(join_node);
          if (IsSemiOrAntiJoinKind(jk)) {
            out.tree_schemas = std::move(left.tree_schemas);
            out.tree_col_renames = std::move(left.tree_col_renames);
          } else {
            out.tree_schemas = std::move(merged_schemas);
            out.tree_col_renames = std::move(merged_renames);
          }
          out.tree_non_peek_slots_lost = slots_lost;
          return out;
        }
        if (jk != JoinKind::kInner) {
          return {};
        }
        VisitCtx lctx = vc;
        lctx.active_rel = nullopt;
        lctx.active_tree_alias.clear();
        lctx.legacy_blocked = false;
        lctx.allow_limit_descent = false;
        lctx.local_agg_emit = false;
        VisitCtx rctx = lctx;
        rctx.allow_legacy_emit = vc.allow_legacy_emit && !is_lookup;
        rctx.local_tree_emit = vc.local_tree_emit && !is_lookup;
        SubtreeInfo left = lp != nullptr ? self(self, lp, lctx) : SubtreeInfo{};
        SubtreeInfo right =
            rp != nullptr ? self(self, rp, rctx) : SubtreeInfo{};
        SubtreeInfo joined;
        if (lp != nullptr && rp != nullptr && left.eligible && right.eligible) {
          joined.rel_ids.reserve(left.rel_ids.size() + right.rel_ids.size());
          std::merge(left.rel_ids.begin(), left.rel_ids.end(),
                     right.rel_ids.begin(), right.rel_ids.end(),
                     std::back_inserter(joined.rel_ids));
          bool legacy_ok =
              std::adjacent_find(joined.rel_ids.begin(),
                                 joined.rel_ids.end()) == joined.rel_ids.end();
          if (legacy_ok) {
            joined.applied = std::move(left.applied);
            joined.applied.insert(right.applied.begin(), right.applied.end());
            joined.applied_exprs = std::move(left.applied_exprs);
            joined.applied_exprs.insert(joined.applied_exprs.end(),
                                        right.applied_exprs.begin(),
                                        right.applied_exprs.end());
            const auto* null_safe = is_prod ? &null_safe_vec : nullptr;
            const auto exp_texts = expected_for(joined.rel_ids, nullptr);
            auto add_eq_if_expected = [&](const CN& a, const CN& b) {
              const Expr eq = BinaryExpressionExp(ColumnValueExp(a),
                                                  BinaryOperation::kEquals,
                                                  ColumnValueExp(b));
              string raw_txt = eq->ToString();
              if (exp_texts.contains(raw_txt)) {
                joined.applied.insert(std::move(raw_txt));
                joined.applied_exprs.push_back(eq);
                return true;
              }
              auto conjs = rewrite_conjuncts(eq);
              if (!conjs.has_value() || conjs->size() != 1) return false;
              string txt = conjs->front()->ToString();
              if (exp_texts.contains(txt)) {
                joined.applied.insert(std::move(txt));
                joined.applied_exprs.push_back(conjs->front());
                return true;
              }
              return false;
            };
            for (size_t ki = 0; ki < lkeys.size() && ki < rkeys.size(); ++ki) {
              if (null_safe != nullptr && ki < null_safe->size() &&
                  (*null_safe)[ki]) {
                legacy_ok = false;
                break;
              }
              if (!add_eq_if_expected(lkeys[ki], rkeys[ki]) &&
                  !add_eq_if_expected(rkeys[ki], lkeys[ki])) {
                legacy_ok = false;
                break;
              }
            }
            if (legacy_ok && residual &&
                !add_expr_preds(residual, nullopt, &joined.applied,
                                &joined.applied_exprs)) {
              legacy_ok = false;
            }
          }
          if (legacy_ok) {
            joined.eligible = true;
            if (vc.allow_legacy_emit && !vc.under_limit) {
              maybe_emit(*p, joined);
            }
          } else {
            joined.rel_ids.clear();
            joined.applied.clear();
            joined.applied_exprs.clear();
          }
        }
        if (allow_extended && !is_lookup && left.tree && right.tree &&
            left.tree->kind == feedback::FeedbackNode::Kind::kLeafSpj &&
            right.tree->kind == feedback::FeedbackNode::Kind::kLeafSpj) {
          TreeSchemaMap merged_schemas = left.tree_schemas;
          bool disjoint = true;
          for (const auto& [k, v] : right.tree_schemas) {
            if (!merged_schemas.emplace(k, v).second) {
              disjoint = false;
              break;
            }
          }
          if (disjoint) {
            vector<feedback::RelationInstance> insts;
            insts.reserve(left.tree->instances.size() +
                          right.tree->instances.size());
            insts.insert(insts.end(), left.tree->instances.begin(),
                         left.tree->instances.end());
            insts.insert(insts.end(), right.tree->instances.begin(),
                         right.tree->instances.end());
            vector<Expr> conjs;
            conjs.reserve(left.tree->conjuncts.size() +
                          right.tree->conjuncts.size() + lkeys.size() + 2);
            conjs.insert(conjs.end(), left.tree->conjuncts.begin(),
                         left.tree->conjuncts.end());
            conjs.insert(conjs.end(), right.tree->conjuncts.begin(),
                         right.tree->conjuncts.end());
            CeFeedbackColRenameMap merged_renames = MergeCeFeedbackColRenames(
                left.tree_col_renames, right.tree_col_renames);
            bool slots_lost = left.TreeSlotsLost() || right.TreeSlotsLost();
            if (build_join_tree_preds(merged_schemas, merged_renames, &conjs,
                                      &slots_lost)) {
              if (insts.size() >= 3) {
                unordered_map<string, Schema> sm;
                for (const auto& [_, entry] : merged_schemas) {
                  sm.try_emplace(entry.first, entry.second);
                }
                for (Expr& eq :
                     normalize::TransitiveEquiJoinClosure(conjs, sm)) {
                  conjs.push_back(std::move(eq));
                }
              }
              joined.tree = feedback::FeedbackNode::Spj(std::move(insts),
                                                        std::move(conjs));
              joined.tree_schemas = std::move(merged_schemas);
              joined.tree_col_renames = std::move(merged_renames);
              joined.tree_non_peek_slots_lost = slots_lost;
            }
          }
        }
        return joined;
      }
      case PlanKind::kEmpty:
        return {};
      case PlanKind::kLimit:
      case PlanKind::kTopN: {
        // Limit/TopN above a blocking outer aggregation does not truncate
        // Scan/InnerJoin inputs below the aggregation; any Limit/TopN without
        // an outer aggregation (or beneath an aggregation/subquery) stops.
        // Mark `under_limit` so the aggregation itself (or anything above it)
        // is never emitted while truncated or subject to a TopKHint.
        if (vc.allow_limit_descent) {
          const PlanBase* ch =
              p->NodeKind() == PlanKind::kLimit
                  ? static_cast<const LimitPlan&>(*p).Src().get()
                  : static_cast<const TopNPlan&>(*p).Child().get();
          VisitCtx next = vc;
          next.active_rel = nullopt;
          next.active_tree_alias.clear();
          next.legacy_blocked = false;
          next.allow_limit_descent = true;
          next.under_limit = true;
          (void)self(self, ch, next);
        }
        return {};
      }
      case PlanKind::kSort: {
        VisitCtx next = vc;
        next.active_rel = nullopt;
        next.active_tree_alias.clear();
        next.legacy_blocked = false;
        SubtreeInfo sub =
            self(self, static_cast<const SortPlan&>(*p).Child().get(), next);
        sub.eligible = false;
        sub.rel_ids.clear();
        sub.applied.clear();
        sub.applied_exprs.clear();
        return sub;
      }
      case PlanKind::kIncrementalSort: {
        VisitCtx next = vc;
        next.active_rel = nullopt;
        next.active_tree_alias.clear();
        next.legacy_blocked = false;
        SubtreeInfo sub = self(
            self, static_cast<const IncrementalSortPlan&>(*p).Child().get(),
            next);
        sub.eligible = false;
        sub.rel_ids.clear();
        sub.applied.clear();
        sub.applied_exprs.clear();
        return sub;
      }
      case PlanKind::kSetOperation:
        for (const Plan& ch :
             static_cast<const SetOperationPlan&>(*p).Children()) {
          VisitCtx next = vc;
          next.active_rel = nullopt;
          next.active_tree_alias.clear();
          next.legacy_blocked = false;
          next.allow_limit_descent = false;
          next.local_agg_emit = false;
          next.local_tree_emit = false;
          (void)self(self, ch.get(), next);
        }
        return {};
      case PlanKind::kAggregation: {
        // Descend into the aggregation input only when the outer query itself
        // aggregates (never into lifted scalar-subquery aggregations); always
        // return ineligible so post-aggregation joins/HAVING never emit as raw
        // Scan/Join observations.
        if (!allow_agg_descent) {
          return {};
        }
        const auto& agg = static_cast<const AggregationPlan&>(*p);
        VisitCtx child_ctx = vc;
        child_ctx.active_rel = nullopt;
        child_ctx.active_tree_alias.clear();
        child_ctx.legacy_blocked = false;
        child_ctx.allow_limit_descent = false;
        // Descend with `under_limit = false` so complete Scan/Join inputs below
        // an outer aggregation remain eligible (even under an enclosing TopN or
        // LIMIT; if a streaming aggregation stops early, RuntimeFactCounter
        // stays kPartial and CeFeedbackObserverExecutor skips it).
        child_ctx.under_limit = false;
        child_ctx.local_agg_emit = false;
        SubtreeInfo child = self(self, agg.Child().get(), child_ctx);
        if (vc.local_agg_emit && !vc.under_limit && child.tree &&
            child.tree->kind != feedback::FeedbackNode::Kind::kAggregation &&
            IsSupportedFeedbackAggPlan(agg)) {
          vector<Expr> gkeys;
          gkeys.reserve(agg.GroupKeys().size());
          bool gk_ok = true;
          for (const NamedExpr& gk : agg.GroupKeys()) {
            if (!gk.expression || has_disallowed_expr(gk.expression)) {
              gk_ok = false;
              break;
            }
            bool q_ok = true;
            gkeys.push_back(qualify_tree_expr(gk.expression, child.tree_schemas,
                                              child.tree_col_renames, &q_ok));
            if (!q_ok) {
              gk_ok = false;
              break;
            }
          }
          if (gk_ok) {
            auto agg_node = feedback::FeedbackNode::Aggregation(
                child.tree, std::move(gkeys));
            maybe_emit_tree(*p, *agg_node, child.TreeSlotsLost());
          }
        }
        return {};
      }
      case PlanKind::kApply: {
        VisitCtx next = vc;
        next.active_rel = nullopt;
        next.active_tree_alias.clear();
        next.legacy_blocked = false;
        next.allow_limit_descent = false;
        next.local_agg_emit = false;
        (void)self(self, static_cast<const ApplyPlan&>(*p).Child().get(), next);
        return {};
      }
      case PlanKind::kDistinct:
      case PlanKind::kSortDistinct:
      case PlanKind::kWindow:
      case PlanKind::kGroupBy:
        for (const PlanBase* ch : p->PlanChildren()) {
          VisitCtx next = vc;
          next.active_rel = nullopt;
          next.active_tree_alias.clear();
          next.legacy_blocked = false;
          next.allow_limit_descent = false;
          if (p->NodeKind() == PlanKind::kGroupBy) {
            next.local_agg_emit = false;
          }
          (void)self(self, ch, next);
        }
        return {};
      default:
        return {};
    }
  };
  VisitCtx root_ctx;
  root_ctx.allow_limit_descent = allow_limit_above_agg;
  root_ctx.local_agg_emit = allow_agg_emit;
  root_ctx.local_tree_emit = allow_tree_emit;
  (void)visit(visit, plan.get(), root_ctx);
  return targets;
}
}  // namespace

StatusOr<QueryResult> SqlEngine::Execute(TxnCtx& ctx, string_view sql) {
  return ExecutePreparedQuery(
      sql, &last_error_, &last_statement_type_, &result_column_names_,
      &result_column_types_, &result_columns_, &fused_sibling_aggregates_,
      &cte_restriction_pushdowns_, [&]() { return Prepare(ctx, sql); });
}

namespace {

bool BindCapture(const CN& col, HighRegion& region, Expr* out) {
  const auto& schema = region.outer;
  const auto width = schema.ColumnCount();
  auto read = [&](size_t slot) -> Expr {
    auto& slots = region.captures;
    const auto it = rg::find(slots, slot);
    const size_t param = static_cast<size_t>(it - slots.begin());
    if (it == slots.end()) slots.push_back(static_cast<slot_t>(slot));
    return make_shared<ParameterSlot>(region.capture_base + param,
                                      schema.GetColumn(slot).Type(), nullptr);
  };
  const int off = schema.Offset(col);
  if (off >= 0 && static_cast<size_t>(off) < width) {
    *out = read(static_cast<size_t>(off));
    return true;
  }
  if (!col.schema.empty()) {
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const CN& sc = schema.GetColumn(i).Name();
      if ((EqCi(sc.schema, col.schema) || EqCi(schema.Name(), col.schema)) &&
          EqCi(sc.name, col.name) && i < width) {
        *out = read(i);
        return true;
      }
    }
  } else {
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const CN& sc = schema.GetColumn(i).Name();
      if (EqCi(sc.name, col.name) && i < width) {
        *out = read(i);
        return true;
      }
    }
    // Single-column value-table relation reference (e.g. `SELECT p` where
    // `p` is a proto/value-table alias in the outer FROM scope).
    size_t rel_matches = 0;
    slot_t rel_slot = 0;
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const CN& sc = schema.GetColumn(i).Name();
      if (EqCi(sc.schema, col.name) || EqCi(schema.Name(), col.name)) {
        ++rel_matches;
        rel_slot = i;
      }
    }
    if (rel_matches == 1 && rel_slot < width) {
      *out = read(rel_slot);
      return true;
    }
  }
  return false;
}

// Resolves a column of an enclosing scope; false when that scope lacks it.
using OuterCapture = std::function<bool(const CN&, Expr*)>;

// Reads the dotted `path` out of struct-valued `base`.
Expr FieldPath(Expr base, string_view path) {
  while (!path.empty()) {
    const size_t next = path.find('.');
    const string_view seg =
        next == string_view::npos ? path : path.substr(0, next);
    if (!seg.empty()) {
      base = FunctionCallExp(
          "__get_field_safe",
          {std::move(base), ConstantValueExp(Value(string(seg)))});
    }
    if (next == string_view::npos) {
      break;
    }
    path.remove_prefix(next + 1);
  }
  return base;
}

// Binds `c` or, for a struct field path, the column the path starts from.
Expr BindOuterColumn(const CN& c, const OuterCapture& capture) {
  Expr v;
  if (capture(c, &v)) {
    return v;
  }
  if (const size_t dot = c.name.find('.');
      dot != string::npos && capture(CN(c.schema, c.name.substr(0, dot)), &v)) {
    return FieldPath(std::move(v), string_view(c.name).substr(dot + 1));
  }
  if (!c.schema.empty() && capture(CN("", c.schema), &v)) {
    return FieldPath(std::move(v), c.name);
  }
  return nullptr;
}

void CollectUnnamedUnnestShadowCols(const SelSrc& s, TxnCtx& ctx,
                                    unordered_set<string>* cols);

// True when `items` exposes a unique output column named `name` backed by an
// explicit non-identity alias (i.e. NOT a bare column `SELECT name`).
bool HasNonIdentitySelectAlias(const vector<NamedExpr>& items,
                               string_view name) {
  const NamedExpr* hit = nullptr;
  for (const NamedExpr& item : items) {
    if (EqCi(sr::ExplicitOrColumnOutputName(item), name)) {
      if (hit != nullptr) {
        return false;
      }
      hit = &item;
    }
  }
  if (hit == nullptr || hit->name.empty() || !hit->expression) {
    return false;
  }
  return !(IsCol(hit->expression) && AsCol(hit->expression).schema.empty() &&
           EqCi(AsCol(hit->expression).name, name));
}

constexpr bool IsGuaranteedStringScalarFunction(ScalarFunctionId id) noexcept {
  using enum ScalarFunctionId;
  switch (id) {
    case kChr:
    case kCodePointsToString:
    case kCurrentUser:
    case kFormat:
    case kFormatDate:
    case kFormatDatetime:
    case kFormatTime:
    case kFormatTimestamp:
    case kGenerateUuid:
    case kInitcap:
    case kJsonExtractScalar:
    case kJsonType:
    case kJsonValue:
    case kLaxString:
    case kNormalize:
    case kNormalizeAndCasefold:
    case kSafeConvertBytesToString:
    case kSessionUser:
    case kSoundex:
    case kSplitSubstr:
    case kString:
    case kToBase32:
    case kToBase64:
    case kToHex:
    case kToJsonString:
    case kUser:
    case kUtf8Left:
    case kUtf8Right:
      return true;
    default:
      return false;
  }
}

// True when `expr`'s static `ResultType` depends on a `get_field` /
// `__get_field_safe` read whose placeholder type (`kVarChar`, or a heuristic
// proto match) can differ from its runtime `ValueType` (for instance, `u.k * 2`
// yields placeholder `kInterval` via `kVarChar * kBigInt`). Default-propagates
// through operators and functions unless a node fixes its output type
// regardless of operand types (casts, predicates, fixed-kind builtins/aggs,
// arrays, structs).
bool IsDynamicFieldType(const Expr& expr,  // NOLINT(misc-no-recursion)
                        int depth = 0) {
  if (!expr || depth > 64) {
    return false;
  }
  switch (expr->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
    case TT::kIntervalExp:
    case TT::kLambdaExp:
    case TT::kCastExp:
    case TT::kInExp:
    case TT::kArrayExp:
      return false;
    case TT::kUnaryExp: {
      const UO op = expr->AsUnaryExpression().Op();
      return (op == UO::kMinus || op == UO::kBitwiseNot) &&
             IsDynamicFieldType(expr->AsUnaryExpression().Child(), depth + 1);
    }
    case TT::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      const BO op = b.Op();
      if (IsComparisonBinaryOp(op) || op == BO::kAnd || op == BO::kOr ||
          op == BO::kXor || op == BO::kLike || op == BO::kNotLike ||
          op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom) {
        return false;
      }
      return IsDynamicFieldType(b.Left(), depth + 1) ||
             IsDynamicFieldType(b.Right(), depth + 1);
    }
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      return IsDynamicFieldType(ce.else_clause_, depth + 1) ||
             rg::any_of(ce.when_clauses_, [&](const auto& wc) {
               return IsDynamicFieldType(wc.second, depth + 1);
             });
    }
    case TT::kAggregateExp: {
      const auto& a = AsAgg(expr);
      if (a.GetPartialMode() != PartialAggMode::kNone) {
        return false;
      }
      // `AVG(NUMERIC)` returns `NUMERIC`, overriding canonical `kDouble`.
      if (CanonicalAggregateResultKind(a.GetType()).has_value() &&
          a.GetType() != AT::kAvg) {
        return false;
      }
      return IsDynamicFieldType(a.Child(), depth + 1);
    }
    case TT::kWindowFunctionExp: {
      const auto& w = expr->AsWindowFunctionCallExpression();
      const string fn = AsciiToUpper(w.function);
      if (fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK" ||
          fn == "NTILE" || fn == "COUNT" || fn == "COUNTIF" ||
          fn == "APPROX_COUNT_DISTINCT" || fn == "REGR_COUNT" ||
          fn == "LOGICAL_AND" || fn == "LOGICAL_OR" || fn == "PERCENT_RANK" ||
          fn == "CUME_DIST" || fn == "PERCENTILE_CONT" || fn == "STDDEV_SAMP" ||
          fn == "STDDEV_POP" || fn == "VAR_SAMP" || fn == "VAR_POP" ||
          fn == "STDDEV" || fn == "VARIANCE" || fn == "COVAR_SAMP" ||
          fn == "COVAR_POP" || fn == "CORR" || fn.starts_with("REGR_") ||
          fn == "ARRAY_AGG" || fn == "ARRAY_CONCAT_AGG" ||
          fn == "APPROX_TOP_COUNT" || fn == "APPROX_TOP_SUM" ||
          fn == "APPROX_QUANTILES" || fn == "ELEMENTWISE_SUM" ||
          fn == "ELEMENTWISE_AVG") {
        return false;
      }
      return rg::any_of(w.args, [&](const Expr& arg) {
        return IsDynamicFieldType(arg, depth + 1);
      });
    }
    case TT::kQueryExp: {
      const auto& q = expr->AsQueryExpression();
      if (q.Exists() || q.Test() || q.ArrayResult() || !q.Query() ||
          HasSetOps(*q.Query()) || q.Query()->SelectList().size() != 1) {
        return false;
      }
      return IsDynamicFieldType(q.Query()->SelectList()[0].expression,
                                depth + 1);
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      const ScalarFunctionId id = fn.FuncId();
      if (id == ScalarFunctionId::kGetField ||
          id == ScalarFunctionId::kInternalGetFieldSafe) {
        return true;
      }
      if (id == ScalarFunctionId::kInternalStructJson) {
        return false;
      }
      if (id == ScalarFunctionId::kIf && fn.Args().size() >= 3) {
        return IsDynamicFieldType(fn.Args()[1], depth + 1) ||
               IsDynamicFieldType(fn.Args()[2], depth + 1);
      }
      // `kVarChar` is the default `ScalarResultKind` for unannotated builtins
      // (such as `offset`, `ordinal`, `__pipe_concat`, and `collate`), so only
      // an explicit non-`kVarChar`, non-`kCustom` kind or a guaranteed-STRING
      // builtin fixes the output type independently of dynamic operands.
      const ScalarResultKind sk = ScalarFunctionStaticResult(id);
      if ((sk != ScalarResultKind::kCustom &&
           sk != ScalarResultKind::kVarChar) ||
          IsGuaranteedStringScalarFunction(id)) {
        return false;
      }
      return rg::any_of(fn.Args(), [&](const Expr& arg) {
        return IsDynamicFieldType(arg, depth + 1);
      });
    }
    default:
      return false;
  }
}

enum class StaticBoolVal : uint8_t { kUnknown = 0, kTrue, kFalseOrNull };

StaticBoolVal TryEvalStaticBool(const Expr& expr,
                                int depth = 0) {  // NOLINT(misc-no-recursion)
  if (!expr || depth > 8) return StaticBoolVal::kUnknown;
  switch (expr->Type()) {
    case TT::kConstantValue: {
      if (!sr::IsNonParamConstant(expr)) return StaticBoolVal::kUnknown;
      const Value& v = AsConst(expr);
      if (v.IsNull()) return StaticBoolVal::kFalseOrNull;
      return v.Truthy() ? StaticBoolVal::kTrue : StaticBoolVal::kFalseOrNull;
    }
    case TT::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      if (u.Op() != UO::kNot) return StaticBoolVal::kUnknown;
      if (!u.Child() || !sr::IsNonParamConstant(u.Child())) {
        return StaticBoolVal::kUnknown;
      }
      const Value& v = AsConst(u.Child());
      if (v.IsNull()) return StaticBoolVal::kFalseOrNull;
      return v.Truthy() ? StaticBoolVal::kFalseOrNull : StaticBoolVal::kTrue;
    }
    case TT::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      if (b.Op() == BO::kAnd) {
        const StaticBoolVal l = TryEvalStaticBool(b.Left(), depth + 1);
        const StaticBoolVal r = TryEvalStaticBool(b.Right(), depth + 1);
        if (l == StaticBoolVal::kFalseOrNull ||
            r == StaticBoolVal::kFalseOrNull) {
          return StaticBoolVal::kFalseOrNull;
        }
        return (l == StaticBoolVal::kTrue && r == StaticBoolVal::kTrue)
                   ? StaticBoolVal::kTrue
                   : StaticBoolVal::kUnknown;
      }
      if (b.Op() == BO::kOr) {
        const StaticBoolVal l = TryEvalStaticBool(b.Left(), depth + 1);
        const StaticBoolVal r = TryEvalStaticBool(b.Right(), depth + 1);
        if (l == StaticBoolVal::kTrue || r == StaticBoolVal::kTrue) {
          return StaticBoolVal::kTrue;
        }
        return (l == StaticBoolVal::kFalseOrNull &&
                r == StaticBoolVal::kFalseOrNull)
                   ? StaticBoolVal::kFalseOrNull
                   : StaticBoolVal::kUnknown;
      }
      if (!b.Left() || !b.Right() || !sr::IsNonParamConstant(b.Left()) ||
          !sr::IsNonParamConstant(b.Right())) {
        return StaticBoolVal::kUnknown;
      }
      const Value& lv = AsConst(b.Left());
      const Value& rv = AsConst(b.Right());
      if (lv.IsNull() || rv.IsNull()) {
        return IsComparison(b.Op()) ? StaticBoolVal::kFalseOrNull
                                    : StaticBoolVal::kUnknown;
      }
      if (lv.type != VT::kInt64 || rv.type != VT::kInt64 ||
          lv.IsUnsigned() != rv.IsUnsigned()) {
        return StaticBoolVal::kUnknown;
      }
      auto run_cmp = [&](auto op) {
        return lv.IsUnsigned() ? op(static_cast<uint64_t>(lv.value.int_value),
                                    static_cast<uint64_t>(rv.value.int_value))
                               : op(lv.value.int_value, rv.value.int_value);
      };
      bool res = false;
      switch (b.Op()) {
        case BO::kEquals:
          res = run_cmp(std::equal_to<>{});
          break;
        case BO::kNotEquals:
          res = run_cmp(std::not_equal_to<>{});
          break;
        case BO::kLessThan:
          res = run_cmp(std::less<>{});
          break;
        case BO::kLessThanEquals:
          res = run_cmp(std::less_equal<>{});
          break;
        case BO::kGreaterThan:
          res = run_cmp(std::greater<>{});
          break;
        case BO::kGreaterThanEquals:
          res = run_cmp(std::greater_equal<>{});
          break;
        default:
          return StaticBoolVal::kUnknown;
      }
      return res ? StaticBoolVal::kTrue : StaticBoolVal::kFalseOrNull;
    }
    default:
      return StaticBoolVal::kUnknown;
  }
}

bool IsProvablyNullExpr(const Expr& expr,
                        int depth = 0) {  // NOLINT(misc-no-recursion)
  if (!expr || depth > 16) return false;
  switch (expr->Type()) {
    case TT::kConstantValue:
      return sr::IsNonParamConstant(expr) && AsConst(expr).IsNull();
    case TT::kCastExp:
      return IsProvablyNullExpr(expr->AsCastExpression().Child(), depth + 1);
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      bool guaranteed_when = false;
      for (const auto& [cond, res] : ce.when_clauses_) {
        const StaticBoolVal cb = TryEvalStaticBool(cond);
        if (cb == StaticBoolVal::kFalseOrNull) {
          continue;
        }
        if (!IsProvablyNullExpr(res, depth + 1)) {
          return false;
        }
        if (cb == StaticBoolVal::kTrue) {
          guaranteed_when = true;
          break;
        }
      }
      if (guaranteed_when || !ce.else_clause_) {
        return true;
      }
      return IsProvablyNullExpr(ce.else_clause_, depth + 1);
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      const auto& args = fn.Args();
      switch (fn.FuncId()) {
        case ScalarFunctionId::kIf: {
          if (args.size() != 3) return false;
          const StaticBoolVal cb = TryEvalStaticBool(args[0]);
          if (cb == StaticBoolVal::kTrue) {
            return IsProvablyNullExpr(args[1], depth + 1);
          }
          if (cb == StaticBoolVal::kFalseOrNull) {
            return IsProvablyNullExpr(args[2], depth + 1);
          }
          return IsProvablyNullExpr(args[1], depth + 1) &&
                 IsProvablyNullExpr(args[2], depth + 1);
        }
        case ScalarFunctionId::kCoalesce:
          return !args.empty() && rg::all_of(args, [&](const Expr& a) {
            return IsProvablyNullExpr(a, depth + 1);
          });
        case ScalarFunctionId::kIfnull:
          return args.size() == 2 && IsProvablyNullExpr(args[0], depth + 1) &&
                 IsProvablyNullExpr(args[1], depth + 1);
        case ScalarFunctionId::kNullif:
          return args.size() == 2 && IsProvablyNullExpr(args[0], depth + 1);
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

Expr PlanOutputExprAt(const Plan& plan, size_t col) {
  const PlanBase* cur = plan.get();
  for (int depth = 0; cur != nullptr && depth < 16; ++depth) {
    switch (cur->NodeKind()) {
      case PlanKind::kRelationRename:
        cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        continue;
      case PlanKind::kProjection: {
        const auto& cols = static_cast<const ProjectionPlan*>(cur)->Columns();
        if (col >= cols.size()) {
          return {};
        }
        const Expr& expr = cols[col].expression;
        if (IsCol(expr)) {
          const auto kids = cur->PlanChildren();
          if (kids.size() == 1 && kids.front() != nullptr) {
            const int off = kids.front()->GetSchema().Offset(AsCol(expr));
            if (off >= 0) {
              col = static_cast<size_t>(off);
              cur = kids.front();
              continue;
            }
          }
        }
        return expr;
      }
      case PlanKind::kGroupBy: {
        const auto& st = static_cast<const GroupByPlan*>(cur)->Statement();
        return (st && col < st->SelectList().size())
                   ? st->SelectList()[col].expression
                   : Expr{};
      }
      case PlanKind::kAggregation: {
        const auto* agg = static_cast<const AggregationPlan*>(cur);
        const auto& keys = agg->GroupKeys();
        if (col < keys.size()) {
          return keys[col].expression;
        }
        const size_t aidx = col - keys.size();
        const auto& aggs = agg->Aggregates();
        return aidx < aggs.size() ? aggs[aidx].expression : Expr{};
      }
      case PlanKind::kLimit:
      case PlanKind::kSort:
      case PlanKind::kIncrementalSort:
      case PlanKind::kTopN:
      case PlanKind::kDistinct:
      case PlanKind::kSortDistinct:
      case PlanKind::kSelection:
      case PlanKind::kEmpty: {
        const auto kids = cur->PlanChildren();
        cur = kids.size() == 1 ? kids.front() : nullptr;
        continue;
      }
      default:
        return {};
    }
  }
  return {};
}

void BindOuterScopeInStatement(  // NOLINT(misc-no-recursion)
    TxnCtx& ctx, SelStmt* stmt, const OuterCapture& outer,
    const unordered_set<string>& shadow_rels,
    const unordered_set<string>& shadow_cols,
    const unordered_map<string, Plan>* inherited_ctes) {
  if (stmt == nullptr) {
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
        } else if (ne.expression && ne.expression->Type() == TT::kColumnValue &&
                   AsCol(ne.expression).name != "*") {
          inner_cols.insert(AsciiToLower(AsCol(ne.expression).name));
        }
      }
    }
  }
  const auto add_source_shadow = [&](const SelSrc& s,
                                     unordered_set<string>* rels,
                                     unordered_set<string>* cols) {
    if (!s.alias.empty()) {
      rels->insert(AsciiToLower(s.alias));
    } else if (!s.table.empty()) {
      rels->insert(AsciiToLower(s.table));
    }
    if (!s.table.empty()) {
      if (auto tbl = ctx.GetTable(s.table); tbl.HasValue() && tbl.Value()) {
        const Schema& sc = tbl.Value()->GetSchema();
        for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
          cols->insert(AsciiToLower(sc.GetColumn(c).Name().name));
        }
      } else if (inherited_ctes != nullptr) {
        if (auto cit = inherited_ctes->find(s.table);
            cit != inherited_ctes->end() && cit->second) {
          const Schema& sc = cit->second->GetSchema();
          for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
            cols->insert(AsciiToLower(sc.GetColumn(c).Name().name));
          }
        }
      }
    }
    if (s.unnest || (!s.table.empty() && s.table.find('.') != string::npos)) {
      if (!s.alias.empty()) {
        cols->insert(AsciiToLower(s.alias));
      } else if (s.unnest) {
        CollectUnnamedUnnestShadowCols(s, ctx, cols);
      }
      if (!s.offset_alias.empty()) {
        cols->insert(AsciiToLower(s.offset_alias));
      }
    }
    if (s.query) {
      const auto collect_query_cols = [&](auto&& self, const SelStmt& q,
                                          unordered_set<string>* out,
                                          int depth) -> void {
        if (depth > 8) {
          return;
        }
        for (const NamedExpr& ne : q.SelectList()) {
          if (ne.expression && IsStarColumn(ne.expression)) {
            const string& qual = AsCol(ne.expression).schema;
            const auto is_excepted = [&](const string& rel, const string& col) {
              if (!ne.star_modifiers) {
                return false;
              }
              return rg::any_of(
                  ne.star_modifiers->except_columns, [&](const string& ex) {
                    const size_t dot = ex.find('.');
                    return dot == kNpos
                               ? EqCi(ex, col)
                               : (EqCi(string_view(ex).substr(0, dot), rel) &&
                                  EqCi(string_view(ex).substr(dot + 1), col));
                  });
            };
            for (const SelSrc* leaf : LeafSources(q)) {
              const string lrel =
                  leaf->unnest || leaf->is_lateral
                      ? (leaf->alias.empty() ? "unnest" : leaf->alias)
                      : SourceEffectiveName(*leaf);
              if (!qual.empty() && !EqCi(lrel, qual) &&
                  (leaf->table.empty() || !EqCi(leaf->table, qual))) {
                continue;
              }
              if (leaf->query && !leaf->unnest) {
                unordered_set<string> nested;
                self(self, *leaf->query, &nested, depth + 1);
                for (const string& col : nested) {
                  if (!is_excepted(lrel, col)) {
                    out->insert(col);
                  }
                }
              } else if (leaf->unnest) {
                if (!leaf->alias.empty() && !is_excepted(lrel, leaf->alias)) {
                  out->insert(AsciiToLower(leaf->alias));
                }
                if (!leaf->offset_alias.empty() &&
                    !is_excepted(lrel, leaf->offset_alias)) {
                  out->insert(AsciiToLower(leaf->offset_alias));
                }
              } else if (!leaf->table.empty()) {
                const auto add_schema = [&](const Schema& sc) {
                  for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
                    const string& cn = sc.GetColumn(c).Name().name;
                    if (!is_excepted(lrel, cn)) {
                      out->insert(AsciiToLower(cn));
                    }
                  }
                };
                if (auto tbl = ctx.GetTable(leaf->table);
                    tbl.HasValue() && tbl.Value()) {
                  add_schema(tbl.Value()->GetSchema());
                } else if (inherited_ctes != nullptr) {
                  if (auto cit = inherited_ctes->find(leaf->table);
                      cit != inherited_ctes->end() && cit->second) {
                    add_schema(cit->second->GetSchema());
                  }
                }
              }
            }
          } else if (!ne.name.empty()) {
            out->insert(AsciiToLower(ne.name));
          } else if (ne.expression &&
                     ne.expression->Type() == TT::kColumnValue &&
                     AsCol(ne.expression).name != "*") {
            out->insert(AsciiToLower(AsCol(ne.expression).name));
          }
        }
      };
      collect_query_cols(collect_query_cols, *s.query, cols, 0);
    }
  };
  for (const SelSrc* s : LeafSources(*stmt)) {
    add_source_shadow(*s, &inner_rels, &inner_cols);
  }
  const vector<NamedExpr> orig_sl = stmt->SelectList();
  auto bind_expr = [&](auto&& self, const Expr& e,
                       bool respect_alias = false) -> Expr {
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
      } else if (inner_cols.contains(AsciiToLower(c.name)) ||
                 (respect_alias &&
                  HasNonIdentitySelectAlias(orig_sl, c.name))) {
        return e;
      }
      const Expr bound = BindOuterColumn(c, outer);
      return bound ? bound : e;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& qe = e->AsQueryExpression();
      Expr new_test =
          qe.Test() ? self(self, qe.Test(), respect_alias) : qe.Test();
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
      Expr nk = self(self, k, respect_alias);
      if (nk != k) {
        k = std::move(nk);
        ch = true;
      }
    }
    return ch ? WithExpressionChildren(e, std::move(kids)) : e;
  };
  if (stmt->WhereClause()) {
    stmt->SetWhereClause(bind_expr(bind_expr, stmt->WhereClause(), false));
  }
  if (stmt->Having()) {
    stmt->SetHaving(bind_expr(bind_expr, stmt->Having(), true));
  }
  if (stmt->Qualify()) {
    stmt->SetQualify(bind_expr(bind_expr, stmt->Qualify(), true));
  }
  if (!orig_sl.empty()) {
    vector<NamedExpr> sl = orig_sl;
    for (NamedExpr& ne : sl) {
      const Expr before = ne.expression;
      ne.expression = bind_expr(bind_expr, before, false);
      if (ne.name.empty() && ne.expression.get() != before.get() &&
          IsCol(before) && AsCol(before).schema.empty() &&
          AsCol(before).name != "*") {
        ne.name = AsCol(before).name;
      }
      if (ne.star_modifiers && !ne.star_modifiers->replace_items.empty()) {
        StarModifiers mods = *ne.star_modifiers;
        bool mod_changed = false;
        for (StarReplaceItem& r : mods.replace_items) {
          const Expr next = bind_expr(bind_expr, r.expression, false);
          if (next.get() != r.expression.get()) {
            r.expression = next;
            mod_changed = true;
          }
        }
        if (mod_changed) {
          ne.star_modifiers = make_shared<const StarModifiers>(std::move(mods));
        }
      }
    }
    stmt->SetSelectList(std::move(sl));
  }
  if (stmt->HasDistinctOn()) {
    vector<Expr> on = stmt->DistinctOn();
    for (Expr& e : on) {
      e = bind_expr(bind_expr, e, true);
    }
    stmt->SetDistinctOn(std::move(on));
  }
  if (!stmt->GroupBy().empty()) {
    const vector<size_t> ordinals = stmt->GroupByOrdinals();
    vector<Expr> gb = stmt->GroupBy();
    for (Expr& g : gb) {
      g = bind_expr(bind_expr, g, true);
    }
    stmt->SetGroupBy(std::move(gb));
    if (!ordinals.empty()) {
      stmt->SetGroupByOrdinals(ordinals);
    }
  }
  if (!stmt->GroupingSetKeys().empty()) {
    vector<Expr> gsk = stmt->GroupingSetKeys();
    for (Expr& g : gsk) {
      g = bind_expr(bind_expr, g, true);
    }
    auto sets = stmt->GroupingSets();
    stmt->SetGroupingSets(std::move(gsk), std::move(sets));
  }
  if (!stmt->OrderBy().empty()) {
    vector<SelStmt::OrderByTerm> ob = stmt->OrderBy();
    for (auto& t : ob) {
      Expr ne = bind_expr(bind_expr, t.expression, true);
      if (ne != t.expression) {
        t.expression = std::move(ne);
        t.ordinal_resolved = true;
      }
    }
    stmt->SetOrderBy(std::move(ob));
  }
  if (!stmt->Sources().empty()) {
    vector<SelSrc> srcs = stmt->Sources();
    unordered_set<string> prior_rels = shadow_rels;
    unordered_set<string> prior_cols = shadow_cols;
    for (const auto& [cte_name, _] : stmt->WithQueries()) {
      prior_rels.insert(AsciiToLower(cte_name));
    }
    const auto bind_sources = [&](auto& self, vector<SelSrc>* list) -> void {
      for (SelSrc& s : *list) {
        if (!s.unnest && !s.query && !s.table.empty()) {
          if (const size_t dot = s.table.find('.'); dot != string::npos) {
            const string head = s.table.substr(0, dot);
            const string rest = s.table.substr(dot + 1);
            if (!inner_rels.contains(AsciiToLower(head)) &&
                !inner_cols.contains(AsciiToLower(head))) {
              const size_t dot2 = rest.find('.');
              const string seg1 =
                  dot2 == string::npos ? rest : rest.substr(0, dot2);
              const string_view tail = dot2 == string_view::npos
                                           ? string_view{}
                                           : string_view(rest).substr(dot2 + 1);
              Expr v;
              Expr bound_path;
              if (outer(CN(head, seg1), &v)) {
                bound_path = FieldPath(std::move(v), tail);
              } else if (outer(CN("", head), &v)) {
                bound_path = FieldPath(std::move(v), rest);
              }
              if (bound_path) {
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
          // Derived tables never see their own alias or following FROM items;
          // LATERAL (including AST-inferred outer-referencing subqueries) sees
          // only preceding FROM items, and non-lateral sees only enclosing
          // scopes.
          BindOuterScopeInStatement(
              ctx, qcopy.get(), outer, s.is_lateral ? prior_rels : shadow_rels,
              s.is_lateral ? prior_cols : shadow_cols, inherited_ctes);
          s.query = std::move(qcopy);
        }
        if (!s.nested_sources.empty()) {
          self(self, &s.nested_sources);
          continue;
        }
        add_source_shadow(s, &prior_rels, &prior_cols);
      }
    };
    bind_sources(bind_sources, &srcs);
    stmt->SetSources(std::move(srcs));
  }
  const shared_ptr<SetOperationTree> orig_setop_tree =
      stmt->GetSetOperationTree();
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
  if (orig_setop_tree != nullptr && orig_setop_tree->grouped) {
    auto tcopy = make_shared<SetOperationTree>(*orig_setop_tree);
    if (tcopy->first) {
      auto fcopy = make_shared<SelStmt>(*tcopy->first);
      BindOuterScopeInStatement(ctx, fcopy.get(), outer, shadow_rels,
                                shadow_cols, inherited_ctes);
      tcopy->first = std::move(fcopy);
    }
    for (auto& br : tcopy->branches) {
      if (br) {
        auto bcopy = make_shared<SelStmt>(*br);
        BindOuterScopeInStatement(ctx, bcopy.get(), outer, shadow_rels,
                                  shadow_cols, inherited_ctes);
        br = std::move(bcopy);
      }
    }
    stmt->SetSetOperationTree(std::move(tcopy));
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
                                shadow_cols, inherited_ctes);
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
                                shadow_cols, inherited_ctes);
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

// WITH names are case-insensitive identifiers, but every CTE map downstream is
// keyed by exact spelling and many schema lookups probe the catalog by name.
// Respell each reference as its declaration, and rename a CTE that hides a
// catalog relation (its references keep the written name as their alias), so
// no later lookup can reach the hidden base table.
class CteNameCanonicalizer {
 public:
  explicit CteNameCanonicalizer(TxnCtx& ctx) : ctx_(ctx) {}

  void Run(SelStmt* root) {
    if (NeedsRewrite(*root, {})) {
      Rewrite(root, {});
    }
  }

 private:
  // Lowercase name -> spelling in the rewritten statement.
  using Scope = unordered_map<string, string>;

  bool HidesRelation(const string& name) {
    return ctx_.GetTable(name).HasValue();
  }

  // Returns the scope of `stmt`'s main body and records declared -> new names.
  Scope Enter(const SelStmt& stmt, const Scope& outer, Scope* declared) {
    Scope scope = outer;
    unordered_set<string> seen;
    for (const string& name : stmt.WithQueryOrder()) {
      if (declared->contains(name)) {
        continue;
      }
      const string lower = AsciiToLower(name);
      string target = name;
      if (HidesRelation(name)) {
        do {
          target = name + "$cte" + to_string(next_id_++);
        } while (HidesRelation(target));
      }
      if (!seen.insert(lower).second) {
        scope.erase(lower);  // Ambiguous duplicate: keep exact spellings.
        target = name;
      } else {
        scope[lower] = target;
      }
      declared->emplace(name, std::move(target));
    }
    return scope;
  }

  // A non-recursive body sees the entries before it and the enclosing scope,
  // never its own name or a later sibling's.
  static Scope BodyScope(const SelStmt& stmt, const string& name,
                         const Scope& inner, const Scope& outer) {
    if (stmt.IsRecursiveWith(name)) {
      return inner;
    }
    Scope scope = outer;
    for (const string& earlier : stmt.WithQueryOrder()) {
      if (earlier == name) {
        break;
      }
      const string lower = AsciiToLower(earlier);
      if (const auto it = inner.find(lower); it != inner.end()) {
        scope[lower] = it->second;
      } else {
        scope.erase(lower);
      }
    }
    return scope;
  }

  static const string* Respelled(const SelSrc& s, const Scope& scope) {
    if (scope.empty() || s.table.empty() || s.query || s.unnest ||
        s.vector_search.has_value()) {
      return nullptr;
    }
    const auto it = scope.find(AsciiToLower(s.table));
    return it != scope.end() && it->second != s.table ? &it->second : nullptr;
  }

  // NOLINTNEXTLINE(misc-no-recursion)
  bool NeedsRewrite(const SelStmt& stmt, const Scope& outer) {
    // Past this check Enter() renames nothing, so Rewrite() numbers from 0.
    if (rg::any_of(stmt.WithQueryOrder(),
                   [&](const string& name) { return HidesRelation(name); })) {
      return true;
    }
    Scope declared;
    const Scope scope = Enter(stmt, outer, &declared);
    for (const auto& [name, body] : stmt.WithQueries()) {
      if (body && NeedsRewrite(*body, BodyScope(stmt, name, scope, outer))) {
        return true;
      }
    }
    bool found = false;
    const auto visit_expr = [&](const Expr& e) {
      sr::VisitExpressionQueryNodes(e, [&](const SelStmt* q) {
        found = found || NeedsRewrite(*q, scope);
      });
    };
    const auto visit_sources = [&](auto& self,
                                   const vector<SelSrc>& srcs) -> void {
      for (const SelSrc& s : srcs) {
        found = found || Respelled(s, scope) != nullptr;
        visit_expr(s.join_condition);
        visit_expr(s.unnest);
        self(self, s.nested_sources);
      }
    };
    visit_sources(visit_sources, stmt.Sources());
    sr::VisitStatementClauses(stmt, visit_expr);
    sr::ForEachDirectChildStatement(
        stmt, /*include_with=*/false, [&](const SelStmt& child) {
          found = found || NeedsRewrite(child, scope);
        });
    return found;
  }

  // NOLINTNEXTLINE(misc-no-recursion)
  shared_ptr<SelStmt> Copy(const shared_ptr<SelStmt>& stmt,
                           const Scope& scope) {
    if (!stmt) {
      return stmt;
    }
    auto copy = make_shared<SelStmt>(*stmt);
    Rewrite(copy.get(), scope);
    return copy;
  }

  Expr RewriteExpr(const Expr& e,  // NOLINT(misc-no-recursion)
                   const Scope& scope) {
    if (!e || !ContainsQueryExpression(e)) {
      return e;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& qe = e->AsQueryExpression();
      auto cloned = make_shared<QueryExpression>(
          Copy(qe.Query(), scope), RewriteExpr(qe.Test(), scope), qe.Exists(),
          qe.Negated(), qe.Op(), qe.Mode());
      if (qe.ArrayResult()) {
        cloned->SetArrayResult(true);
        cloned->SetArrayElementSqlType(qe.ArrayElementSqlType());
      }
      return cloned;
    }
    vector<Expr> kids = ExpressionChildren(e);
    for (Expr& k : kids) {
      k = RewriteExpr(k, scope);
    }
    return WithExpressionChildren(e, std::move(kids));
  }

  void RewriteSources(vector<SelSrc>* srcs,  // NOLINT(misc-no-recursion)
                      const Scope& scope) {
    for (SelSrc& s : *srcs) {
      if (const string* target = Respelled(s, scope)) {
        if (s.alias.empty()) {
          s.alias = s.table;
        }
        s.table = *target;
      }
      s.query = Copy(s.query, scope);
      s.join_condition = RewriteExpr(s.join_condition, scope);
      s.unnest = RewriteExpr(s.unnest, scope);
      RewriteSources(&s.nested_sources, scope);
    }
  }

  // NOLINTNEXTLINE(misc-no-recursion)
  void Rewrite(SelStmt* stmt, const Scope& outer) {
    Scope declared;
    const Scope scope = Enter(*stmt, outer, &declared);
    if (!stmt->WithQueries().empty()) {
      const SelStmt orig = *stmt;
      stmt->ClearWithQueries();
      for (const string& name : orig.WithQueryOrder()) {
        const auto it = orig.WithQueries().find(name);
        if (it == orig.WithQueries().end()) {
          continue;
        }
        auto body = Copy(it->second, BodyScope(orig, name, scope, outer));
        const string& target = declared.at(name);
        if (orig.IsRecursiveWith(name)) {
          stmt->AddRecursiveWithQuery(target, std::move(body));
        } else {
          stmt->AddWithQuery(target, std::move(body));
        }
        if (const auto* depth = orig.RecursiveDepthOf(name)) {
          stmt->SetRecursiveDepth(target, *depth);
        }
      }
    }
    const auto rewrite_all = [&](vector<Expr> exprs) {
      for (Expr& e : exprs) {
        e = RewriteExpr(e, scope);
      }
      return exprs;
    };
    if (!stmt->Sources().empty()) {
      vector<SelSrc> srcs = stmt->Sources();
      RewriteSources(&srcs, scope);
      stmt->SetSources(std::move(srcs));
    }
    if (rg::any_of(stmt->SelectList(), [](const NamedExpr& ne) {
          return ContainsQueryExpression(ne.expression);
        })) {
      vector<NamedExpr> items = stmt->SelectList();
      for (NamedExpr& ne : items) {
        ne.expression = RewriteExpr(ne.expression, scope);
      }
      stmt->SetSelectList(std::move(items));
    }
    if (ContainsQueryExpression(stmt->WhereClause())) {
      stmt->SetWhereClause(RewriteExpr(stmt->WhereClause(), scope));
    }
    if (ContainsQueryExpression(stmt->Having())) {
      stmt->SetHaving(RewriteExpr(stmt->Having(), scope));
    }
    if (ContainsQueryExpression(stmt->Qualify())) {
      stmt->SetQualify(RewriteExpr(stmt->Qualify(), scope));
    }
    if (rg::any_of(stmt->DistinctOn(), ContainsQueryExpression)) {
      stmt->SetDistinctOn(rewrite_all(stmt->DistinctOn()));
    }
    if (rg::any_of(stmt->GroupBy(), ContainsQueryExpression)) {
      stmt->SetGroupBy(rewrite_all(stmt->GroupBy()));
    }
    if (rg::any_of(stmt->OrderBy(), [](const SelStmt::OrderByTerm& t) {
          return ContainsQueryExpression(t.expression);
        })) {
      vector<SelStmt::OrderByTerm> terms = stmt->OrderBy();
      for (auto& t : terms) {
        t.expression = RewriteExpr(t.expression, scope);
      }
      stmt->SetOrderBy(std::move(terms));
    }
    RewriteSetOperations(stmt, scope);
  }

  void RewriteSetOperations(SelStmt* stmt,  // NOLINT(misc-no-recursion)
                            const Scope& scope) {
    const shared_ptr<SetOperationTree> tree = stmt->GetSetOperationTree();
    if (stmt->UnionAll().empty() && tree == nullptr) {
      return;
    }
    // The flat branch list and the tree share operand nodes; keep them shared.
    unordered_map<const SelStmt*, shared_ptr<SelStmt>> copies;
    const auto copy_once = [&](const shared_ptr<SelStmt>& operand) {
      auto [it, inserted] = copies.try_emplace(operand.get());
      if (inserted) {
        it->second = Copy(operand, scope);
      }
      return it->second;
    };
    const auto branches = stmt->UnionAll();
    const auto kinds = stmt->SetOperationKinds();
    const auto matches = stmt->Matches();
    stmt->ClearUnionAll();
    for (size_t i = 0; i < branches.size(); ++i) {
      stmt->AddSetOperation(
          i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll,
          copy_once(branches[i]),
          i < matches.size() ? matches[i] : SetOperationMatch{});
    }
    if (tree != nullptr) {
      auto copied = make_shared<SetOperationTree>(*tree);
      copied->first = copy_once(copied->first);
      for (auto& branch : copied->branches) {
        branch = copy_once(branch);
      }
      stmt->SetSetOperationTree(std::move(copied));
    }
  }

  TxnCtx& ctx_;
  size_t next_id_{0};
};

}  // namespace

SubqFn SqlEngine::MakeSubqueryExecutor(
    const unordered_map<string, Plan>* scope) const {
  using Bindings = unordered_map<string, Plan>;
  const auto& bindings = scope ? *scope : inherited_shared_ctes_;
  auto captured = bindings.empty() ? shared_ptr<const Bindings>{}
                                   : make_shared<const Bindings>(bindings);
  auto visible = [](const SelStmt& stmt, const string& name, const Plan& plan) {
    return plan && !stmt.WithQueries().contains(name) &&
           (plan->NodeKind() != PlanKind::kRecursiveCte ||
            static_cast<const RecursiveCtePlan*>(plan.get())->Body().get() !=
                &stmt);
  };
  SubqFn fn;
  if (captured) {
    fn.inherited_schema = [captured, visible](
                              const SelStmt& stmt,
                              const string& name) -> const Schema* {
      auto it = captured->find(name);
      return it != captured->end() && visible(stmt, name, it->second)
                 ? &it->second->GetSchema()
                 : nullptr;
    };
  }
  fn.bind = [db = database_, captured, visible,
             proof = allow_snapshot_proof_scans_,
             ce_fb = std::weak_ptr<feedback::CeFeedbackCache>(ce_feedback_)](
                TxnCtx& ctx, const SelStmt& stmt, HighRegion& region,
                const Schema& work_schema,
                HighRegionScope& nested) -> StatusOr<shared_ptr<HighProgram>> {
    if (!db) return Status::kInvalidArgument;
    SqlEngine binder(*db);
    binder.allow_snapshot_proof_scans_ = proof;
    if (auto fb = ce_fb.lock()) {
      binder.ce_feedback_ = std::move(fb);
    }
    if (captured) {
      for (const auto& [name, plan] : *captured)
        if (visible(stmt, name, plan))
          binder.inherited_shared_ctes_.emplace(name, plan);
    }
    const auto& work_name = region.work_table;
    if (!work_name.empty() && !stmt.WithQueries().contains(work_name)) {
      LambOp delta;
      delta.op = HighOp::kDelta;
      delta.label = work_name;
      delta.schema = work_schema;
      binder.inherited_shared_ctes_[work_name] =
          BindHighInput({}, {std::move(delta)});
    }
    auto body = make_unique<SelStmt>(stmt);
    if (region.outer.ColumnCount())
      BindOuterScopeInStatement(
          ctx, body.get(),
          [&](const CN& c, Expr* out) { return BindCapture(c, region, out); },
          {}, {}, &binder.inherited_shared_ctes_);
    CaptureColumnMap capture_cols;
    if (tls_capture_columns != nullptr) {
      capture_cols = *tls_capture_columns;
    }
    for (size_t i = 0; i < region.captures.size(); ++i) {
      const slot_t outer_slot = region.captures[i];
      if (outer_slot < region.outer.ColumnCount()) {
        const Column& col = region.outer.GetColumn(outer_slot);
        if (col.HasNestedType()) {
          capture_cols.insert_or_assign(region.capture_base + i, col);
        }
      }
    }
    const CaptureColumnMap* prev_captures = tls_capture_columns;
    if (!capture_cols.empty()) {
      tls_capture_columns = &capture_cols;
    }
    const ScopeExit restore_captures(
        [&] { tls_capture_columns = prev_captures; });
    Plan plan;
    auto status = binder.BuildSelectPlan(ctx, std::move(body), &plan);
    tls_capture_columns = prev_captures;
    if (!status.ok())
      return binder.LastError().empty()
                 ? status
                 : StatusError(status.GetCode(), binder.LastError());
    if (!plan) return Status::kNotImplemented;
    if (!binder.inherited_shared_ctes_.empty() || captured)
      nested.bind = binder.MakeSubqueryExecutor().bind;
    if (!capture_cols.empty()) {
      auto inner_bind = nested.bind ? std::move(nested.bind)
                                    : binder.MakeSubqueryExecutor().bind;
      auto shared_cols = make_shared<CaptureColumnMap>(std::move(capture_cols));
      nested.bind = [inner_bind = std::move(inner_bind),
                     shared_cols = std::move(shared_cols)](
                        TxnCtx& nctx, const SelStmt& nstmt, HighRegion& nregion,
                        const Schema& nwork, HighRegionScope& nnested) {
        const CaptureColumnMap* prev = tls_capture_columns;
        tls_capture_columns = shared_cols.get();
        const ScopeExit restore([&] { tls_capture_columns = prev; });
        return inner_bind(nctx, nstmt, nregion, nwork, nnested);
      };
    }
    HighProgram::Tail tail;
    const auto& names = binder.result_column_names_;
    if (!names.empty() && names.size() == plan->GetSchema().ColumnCount()) {
      vector<Column> columns;
      for (size_t i = 0; i < names.size(); ++i) {
        auto col = binder.result_columns_.size() == names.size()
                       ? binder.result_columns_[i]
                       : plan->GetSchema().GetColumn(i);
        col.Name() = CN("", names[i]);
        columns.push_back(std::move(col));
      }
      auto& alias = tail.emplace_back();
      alias.op = HighOp::kAlias;
      alias.attrs = make_shared<HighSource>();
      alias.schema = Schema("", std::move(columns));
    }
    auto high = make_shared<HighProgram>(
        ImportHigh(plan, std::move(tail), MakeGroupedBinder()));
    if (high->Valid() && !high->Instructions().empty() && region.cacheable &&
        !region.capture_base && region.captures.empty())
      region.requested_dop =
          high->Cardinality(high->Output().producer).RequestedDop();
    return high;
  };
  return fn;
}

StatusOr<QueryResult> SqlEngine::ExecuteParameterized(
    TxnCtx& ctx, string_view sql_with_dollar_params,
    const vector<Value>& parameters) {
  return ExecutePreparedQuery(
      sql_with_dollar_params, &last_error_, &last_statement_type_,
      &result_column_names_, &result_column_types_, &result_columns_,
      &fused_sibling_aggregates_, &cte_restriction_pushdowns_, [&]() {
        return PrepareParameterized(ctx, sql_with_dollar_params, parameters);
      });
}

uint64_t SqlEngine::ThreadExecutionCount() { return tls_sql_execution_count; }

void SqlEngine::SetThreadRuntimeProfiling(bool enabled) {
  PipelineExecutor::SetThreadRuntimeProfiling(enabled);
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
      : reclaim_hook_(ReclaimStage::kQueryMetadataCache,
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

// Evaluated per row of the FROM items before it.
bool IsDependentSource(const SelSrc* s) { return s->unnest || s->is_lateral; }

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

string TrailingFieldSegment(string_view raw) {
  const size_t dot = raw.rfind('.');
  return dot != kNpos && dot + 1 < raw.size() ? string(raw.substr(dot + 1))
                                              : string(raw);
}

// Hidden sort columns are dropped by a projection that reads the visible ones
// by name, so give each visible item an output name no earlier one has.
void SeparateVisibleNames(vector<NamedExpr>* items, size_t visible_columns) {
  unordered_set<string> seen;
  for (size_t i = 0; i < visible_columns; ++i) {
    NamedExpr& item = (*items)[i];
    const string name = sr::ExplicitOrColumnOutputName(item);
    if (!seen.insert(AsciiToLower(CN(name).name)).second &&
        !item.name.empty()) {
      item.name = "$vis" + to_string(i);
    }
  }
}

// Reads the leading columns of `schema`, restoring the written `names` of those
// that planning renamed.
vector<NamedExpr> VisibleProjection(const Schema& schema,
                                    size_t visible_columns,
                                    const vector<string>& names) {
  const size_t n = std::min<size_t>(visible_columns, schema.ColumnCount());
  vector<NamedExpr> items;
  items.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    items.emplace_back(schema.GetColumn(i).Name());
    const CN& column = AsCol(items.back().expression);
    if (column.schema.empty() && column.name.starts_with('$') &&
        i < names.size()) {
      items.back().name = names[i];
    }
  }
  return items;
}

void AppendVisiblePostProjection(POpts* opts, const Schema& schema,
                                 size_t visible_columns,
                                 const vector<string>& names) {
  opts->post_projection = VisibleProjection(schema, visible_columns, names);
  const size_t n = opts->post_projection.size();
  vector<Column> cols;
  cols.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    cols.push_back(schema.GetColumn(i));
    if (const string& name = opts->post_projection[i].name; !name.empty()) {
      cols.back().Name() = CN(name);
    }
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
                   HighBinder custom = {}, bool keep_explain_text = false) {
  POpts o;
  o.requested_dop = dop;
  o.keep_plan_explain_text = keep_explain_text;
  o.capture_explain = capture_explain;
  o.subquery_executor = std::move(subq);
  o.bind_high = std::move(custom);
  return o;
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
    Column depth_col(CN(alias, depth->column), VT::kInt64);
    depth_col.SetNotNull(true);
    cols.push_back(std::move(depth_col));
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

// Tells the optimizer which subquery FROM names are CTEs, not catalog tables.
void RecordShadowedCtes(const SelStmt& stmt,
                        const unordered_map<string, Plan>& inherited,
                        const LiftedCtes* lifted, QueryData* q) {
  auto& names = q->shadowed_cte_names_;
  for (const auto& [name, _] : inherited) {
    names.insert(AsciiToLower(name));
  }
  for (const auto& [name, _] : stmt.WithQueries()) {
    names.insert(AsciiToLower(name));
  }
  if (lifted != nullptr) {
    for (const string& name : lifted->covered) {
      names.insert(AsciiToLower(name));
    }
  }
}

Status PopulateFromSources(
    QueryData* q, const SelStmt& s, Expr* where, string* last_error,
    const vector<Expr>* slotted_joins = nullptr,
    vector<optional<TableSampleSpec>>* slotted_samples = nullptr,
    bool* outer_first = nullptr) {
  auto has_nested_subtree = [](auto& self, const vector<SelSrc>& srcs) -> bool {
    for (const SelSrc& src : srcs) {
      if (!src.nested_sources.empty() || self(self, src.nested_sources)) {
        return true;
      }
    }
    return false;
  };
  if (has_nested_subtree(has_nested_subtree, s.Sources())) {
    unordered_set<string> seen;
    auto join_kind_code = [](JoinType jt) -> uint8_t {
      switch (jt) {
        case JT::kLeft:
          return 0;
        case JT::kRight:
          return 1;
        case JT::kFull:
          return 2;
        case JT::kInner:
          return 3;
        case JT::kCross:
        default:
          return 4;
      }
    };
    auto build_list =
        [&](auto& self, const vector<SelSrc>& srcs,
            bool is_root) -> StatusOr<shared_ptr<QueryData::JoinTreeNode>> {
      if (srcs.empty()) {
        return Status::kInvalidArgument;
      }
      shared_ptr<QueryData::JoinTreeNode> acc;
      for (size_t i = 0; i < srcs.size(); ++i) {
        const SelSrc& src = srcs[i];
        shared_ptr<QueryData::JoinTreeNode> node;
        if (!src.nested_sources.empty()) {
          ASSIGN_OR_RETURN(shared_ptr<QueryData::JoinTreeNode>, sub,
                           self(self, src.nested_sources, false));
          node = std::move(sub);
        } else {
          const string rel = SourceEffectiveName(src);
          if (!seen.insert(AsciiToLower(rel)).second) {
            *last_error = "duplicate FROM relation; use distinct aliases";
            return Status::kInvalidArgument;
          }
          const size_t idx = q->from_.size();
          q->from_.push_back(rel);
          if (!src.alias.empty() && src.alias != src.table) {
            q->aliases_.emplace(src.alias, src.table);
          }
          if (src.sample.has_value()) {
            q->samples_.emplace(rel, src.sample.value());
          }
          node = make_shared<QueryData::JoinTreeNode>();
          node->from_index = idx;
        }
        if (i == 0) {
          if (is_root && outer_first != nullptr && src.join_condition &&
              IsOuterJoinType(src.join_type)) {
            *outer_first = true;
            return node;
          }
          acc = std::move(node);
        } else {
          auto jn = make_shared<QueryData::JoinTreeNode>();
          jn->join_kind = join_kind_code(src.join_type);
          jn->on_condition = src.join_condition;
          jn->left = std::move(acc);
          jn->right = std::move(node);
          acc = std::move(jn);
        }
      }
      return acc;
    };
    ASSIGN_OR_RETURN(shared_ptr<QueryData::JoinTreeNode>, tree,
                     build_list(build_list, s.Sources(), true));
    q->join_tree_ = std::move(tree);
    return Status::kSuccess;
  }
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
  if (from_size < 1 || s.Qualify() || s.HasDistinctOn() || s.IsGroupAll() ||
      s.IsGroupByAll()) {
    return false;
  }
  if (s.GroupBy().empty() && !HasAnySelectAggregate(s)) {
    return false;
  }
  if (s.WithTies() &&
      (!s.HasLimit() || s.Limit() == 0 || s.OrderBy().empty())) {
    return false;
  }
  // Constant-only GROUP BY (e.g. GROUP BY () / GROUPING SETS (())) has
  // grand-total empty-input semantics handled by the grouping-sets path.
  if (rg::any_of(s.GroupBy(), [](const Expr& k) {
        return !k || k->TouchedColumns().empty();
      })) {
    return false;
  }
  return true;
}

GroupingTailSpec BuildGroupingTailSpec(const SelStmt& s) {
  GroupingTailSpec tail;
  tail.having = s.Having();
  tail.distinct = s.Distinct();
  tail.has_limit = s.HasLimit();
  if (s.HasLimit()) {
    tail.limit_count = s.Limit();
  }
  tail.limit_offset = s.Offset();
  tail.with_ties = s.WithTies();
  tail.order_expressions.reserve(s.OrderBy().size());
  tail.order_ascending.reserve(s.OrderBy().size());
  tail.order_nulls_first.reserve(s.OrderBy().size());
  for (const auto& term : s.OrderBy()) {
    tail.order_expressions.push_back(term.expression);
    tail.order_ascending.push_back(term.ascending);
    tail.order_nulls_first.push_back(term.nulls_first);
  }
  return tail;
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
                                   const Expr& order_expr, size_t ordinal = 0) {
  // GoogleSQL: the item the term's ordinal names, then the SELECT-list alias
  // a bare name spells, then an item with the same expression (`SELECT a AS
  // b, b AS a ... ORDER BY a` sorts by the second item).
  const string target = order_expr->ToString();
  const auto same = [&](const NamedExpr& item) {
    return item.expression && item.expression->ToString() == target;
  };
  auto it = items.end();
  if (ordinal >= 1 && ordinal <= items.size() && same(items[ordinal - 1])) {
    it = items.begin() + static_cast<std::ptrdiff_t>(ordinal - 1);
  }
  if (it == items.end() && IsBareCol(order_expr)) {
    auto first = items.end();
    size_t hits = 0;
    for (auto cur = items.begin(); cur != items.end(); ++cur) {
      if (!cur->name.empty() && EqCi(cur->name, AsCol(order_expr).name)) {
        first = cur;
        ++hits;
      }
    }
    if (hits == 1) {
      it = first;
    }
  }
  if (it == items.end()) {
    it = rg::find_if(items, same);
  }
  if (it == items.end()) {
    return nullptr;
  }
  const string it_unqual = CN(it->name).name;
  if (!it->name.empty() &&
      rg::count_if(items, [&](const auto& item) {
        return EqCi(CN(sr::ExplicitOrColumnOutputName(item)).name, it_unqual);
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
    } else if (target == "TIMESTAMP") {
      col->SetType(VT::kTimestamp);
    } else if (target == "DATETIME") {
      col->SetType(VT::kDatetime);
    } else if (target == "TIME") {
      col->SetType(VT::kTime);
    } else if (target == "INTERVAL") {
      col->SetType(VT::kInterval);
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
    col->SetType(VT::kInterval);
    if (type_out != nullptr) {
      *type_out = VT::kInterval;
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

bool GroupedPipelineDisabled() noexcept {
  return pl::EnvTruthy("TINYLAMB_DISABLE_GROUPED_PIPELINE");
}

bool PlanHasIncompleteSearch(const Plan& root) {
  if (!root) {
    return false;
  }
  unordered_set<const PlanBase*> visited;
  vector<const PlanBase*> stack{root.get()};
  while (!stack.empty()) {
    const PlanBase* node = stack.back();
    stack.pop_back();
    if (node == nullptr || !visited.insert(node).second) {
      continue;
    }
    if (node->SearchIncomplete() ||
        !node->ExplainInfo().truncation_reason.empty()) {
      return true;
    }
    for (const PlanBase* child : node->PlanChildren()) {
      stack.push_back(child);
    }
  }
  return false;
}

struct PlanCacheAuditResult {
  bool unsafe{false};
  bool search_incomplete{false};
  bool search_exact_only{false};
};

void AuditPlanForCache(const Plan& root, PlanCacheAuditResult* out) {
  if (!root || out == nullptr || (out->unsafe && out->search_incomplete)) {
    return;
  }
  unordered_set<const PlanBase*> visited;
  vector<const PlanBase*> stack{root.get()};
  while (!stack.empty()) {
    const PlanBase* node = stack.back();
    stack.pop_back();
    if (node == nullptr || !visited.insert(node).second) {
      continue;
    }
    const PlanKind kind = node->NodeKind();
    if (kind == PlanKind::kRecursiveCte || kind == PlanKind::kSample ||
        kind == PlanKind::kVectorSearch || node->OrderIsMeasured() ||
        node->DependsOnClusteredOrder() || node->DependsOnSnapshotProof() ||
        node->ContainsParameterSlots()) {
      out->unsafe = true;
    }
    const auto& info = node->ExplainInfo();
    if (node->SearchIncomplete() || !info.truncation_reason.empty()) {
      if (IsBoundedExplorationTruncation(info)) {
        out->search_exact_only = true;
      } else {
        out->search_incomplete = true;
      }
    }
    for (const PlanBase* child : node->PlanChildren()) {
      stack.push_back(child);
    }
  }
}

bool HighQueryHasUnsafeCacheOp(const HighQuery& q) {
  return !q.CanRetain() ||
         rg::any_of(q.program.Instructions(), [](const LambOp& op) {
           return op.op == HighOp::kRecursiveCte || op.op == HighOp::kSample ||
                  op.op == HighOp::kVectorScan || op.Published() || op.Loop() ||
                  op.op == HighOp::kDelta;
         });
}

bool AllCtxTablesSnapshotted(const TxnCtx& ctx,
                             const unordered_set<string>& table_set) {
  return rg::all_of(ctx.tables_, [&](const auto& kv) {
    const string_view nm = kv.second
                               ? string_view(kv.second->GetSchema().Name())
                               : string_view(kv.first);
    return nm.empty() || table_set.contains(AsciiToLower(nm));
  });
}

function<void()> MakeL1bEvictCallback(const string& fingerprint) {
  return [fp = fingerprint, opt_bits = CurrentPlanOptToggleBits(),
          mem = PlanMemorySettings::Current()] {
    ForgetThreadCompiledPlan(fp, opt_bits, mem);
    PreparedPlanCache::Instance().Erase(fp, opt_bits, mem);
  };
}

StatusOr<Executor> LowerAndWrap(Plan plan, TxnCtx& ctx, bool capture_explain,
                                SubqFn subq, vector<VT>* out_types,
                                vector<Column>* out_cols,
                                const string& fallback_reason = {},
                                optional<HighQuery>* prepared = nullptr,
                                function<void()> on_l1b_triggered = {}) {
  if (!fallback_reason.empty() && plan != nullptr) {
    PlanExplainInfo info = plan->ExplainInfo();
    info.fallback_reason = fallback_reason;
    plan->SetExplainInfo(std::move(info));
  }
  auto opts = MakePipeOpts(POpts::kAutoDop, capture_explain, std::move(subq),
                           MakeGroupedBinder());
  opts.on_l1b_triggered = std::move(on_l1b_triggered);
  ASSIGN_OR_RETURN(
      Executor, exec,
      PipelineLowering::LowerToExecutor(plan, ctx, std::move(opts), prepared));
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
    const vector<string>& column_names = {}, Plan* output = nullptr,
    optional<HighQuery>* prepared = nullptr, bool collect_runtime_facts = false,
    std::shared_ptr<UnprunedFactCollector> unpruned_facts = nullptr,
    function<void()> on_l1b_triggered = {}) {
  if (rg::any_of(order_expressions, [](const Expr& expr) { return !expr; }) ||
      rg::any_of(sort_keys, [](const auto& key) { return !key.expression; })) {
    return StatusError(SC::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  const bool need_distinct = distinct && !plan->EnforcesDistinct();
  const bool need_sort =
      !order_expressions.empty() &&
      !plan->SatisfiesOrder(order_expressions, order_ascending,
                            order_nulls_first);
  const bool need_limit =
      (has_limit && limit == 0) ||
      ((has_limit || offset != 0) && !plan->EnforcesLimit(limit, offset));
  const bool need_proj = visible_columns != final_select_size;
  Plan effective = plan;
  auto opts = MakePipeOpts(POpts::kAutoDop, capture_explain,
                           std::move(subquery_executor), MakeGroupedBinder(),
                           keep_plan_explain_text);
  opts.collect_runtime_facts = collect_runtime_facts;
  opts.unpruned_facts = std::move(unpruned_facts);
  opts.on_l1b_triggered = std::move(on_l1b_triggered);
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
        plan->GetSchema(), visible_columns, column_names);
    opts.post_projection_schema = Schema("", {Column("", VT::kStruct)});
  } else if (need_proj) {
    AppendVisiblePostProjection(&opts, plan->GetSchema(), visible_columns,
                                column_names);
  }
  if (output) {
    // Keep physical projection properties available to the parent optimizer.
    auto tail = PipelineLowering::BindOutput(effective, opts);
    if (!tail.empty() && tail.back().op == HighOp::kMap && !wrap_as_struct) {
      auto columns = std::move(tail.back().columns);
      tail.pop_back();
      *output = make_shared<ProjectionPlan>(
          BindHighInput(effective, std::move(tail), MakeGroupedBinder()),
          std::move(columns));
    } else
      *output = BindHighInput(effective, std::move(tail), MakeGroupedBinder());
    if (PlanHasIncompleteSearch(effective)) {
      (*output)->MarkSearchIncomplete();
    }
    return Executor{};
  }
  return PipelineLowering::LowerToExecutor(effective, ctx, opts, prepared);
}

optional<Executor> ServeCompiledSelect(
    TxnCtx& ctx, const CompiledPlan& compiled, const LambExecutionFrame* frame,
    bool capture_explain = false, SubqFn subquery_executor = {},
    bool collect_runtime_facts = false,
    UnprunedFactCollector* unpruned_facts = nullptr) {
  if (!compiled.select_shape || !compiled.program) return nullopt;
  const auto& query = *compiled.program;
  PipelineGraph graph;
  graph.capture_explain = capture_explain;
  graph.collect_runtime_facts = collect_runtime_facts;
  graph.subquery_executor = std::move(subquery_executor);
  graph.SetAutoDop(query.memory);
  const Status st =
      unpruned_facts != nullptr
          ? PipelineLowering::LowerHighWithUnprunedFacts(query, ctx, &graph,
                                                         unpruned_facts, frame)
          : PipelineLowering::LowerHigh(query, ctx, &graph, frame);
  if (!st.ok()) return nullopt;
  return make_shared<PipelineExecutor>(&ctx, std::move(graph));
}

}  // namespace

// Infers a recursive CTE's output schema from its anchor term (and widens any
// kNull anchor columns from recursive terms when they agree). Non-depth
// columns drop PK/UNIQUE/NOT NULL because recursive terms may emit duplicates
// or NULLs; the WITH DEPTH column is always INT64 NOT NULL. Falls back to
// MakeQualifiedNullSchema if the anchor cannot be safely planned.
Schema SqlEngine::InferRecursiveCteAnchorSchema(
    TxnCtx& ctx, const string& cte_name, const string& alias,
    const SelStmt& body, const RecursiveDepthSpec* depth,
    const unordered_map<string, Plan>& preplanned_ctes,
    const unordered_map<string, shared_ptr<SelStmt>>* sibling_with,
    const SelStmt* outer_for_rec_check) const {
  Schema fallback = MakeQualifiedNullSchema(alias, body.SelectList(), depth);
  if (database_ == nullptr) {
    return fallback;
  }
  const auto& tree = body.GetSetOperationTree();
  unique_ptr<SelStmt> anchor;
  vector<shared_ptr<SelStmt>> rec_branches;
  if (tree && tree->grouped && tree->first) {
    anchor = make_unique<SelStmt>(*tree->first);
    rec_branches = tree->branches;
  } else if (!body.UnionAll().empty() || tree) {
    anchor = make_unique<SelStmt>(body);
    rec_branches = tree ? tree->branches : body.UnionAll();
    anchor->ClearUnionAll();
    anchor->SetSetOperationTree(nullptr);
    anchor->ClearUnionDistinct();
    anchor->SetOrderBy({});
    anchor->SetLimit(nullopt);
    anchor->SetOffset(0);
    anchor->SetWithTies(false);
  } else {
    return fallback;
  }
  if (!anchor || anchor->IsRecursiveWith(cte_name)) {
    return fallback;
  }
  const unordered_set<string> self_set{cte_name};
  unordered_map<string, size_t> self_refs;
  sr::CountCteReferencesInStatement(*anchor, self_set, &self_refs);
  if (self_refs[cte_name] > 0) {
    return fallback;
  }
  if (sibling_with != nullptr) {
    for (const auto& [sn, sbody] : *sibling_with) {
      if (sn == cte_name || !sbody || preplanned_ctes.contains(sn) ||
          anchor->WithQueries().contains(sn) ||
          (outer_for_rec_check != nullptr &&
           outer_for_rec_check->IsRecursiveWith(sn))) {
        continue;
      }
      unordered_map<string, size_t> sib_self_refs;
      sr::CountCteReferencesInStatement(*sbody, self_set, &sib_self_refs);
      if (sib_self_refs[cte_name] == 0) {
        anchor->AddWithQuery(sn, sbody);
      }
    }
  }
  SqlEngine anchor_engine(*database_, nullptr);
  anchor_engine.allow_snapshot_proof_scans_ = false;
  anchor_engine.inherited_shared_ctes_ = preplanned_ctes;
  anchor_engine.inherited_shared_ctes_.erase(cte_name);
  const bool has_star = sr::SelectListHasStarOrModifiers(*anchor);
  Plan anchor_plan;
  if (!anchor_engine.BuildSelectPlan(ctx, std::move(anchor), &anchor_plan)
           .ok() ||
      !anchor_plan || anchor_plan->GetSchema().ColumnCount() == 0) {
    return fallback;
  }
  const Schema& asc = anchor_plan->GetSchema();
  if (!has_star && !body.SelectList().empty() &&
      asc.ColumnCount() != body.SelectList().size()) {
    return fallback;
  }
  vector<Column> cols;
  cols.reserve(asc.ColumnCount() + ((depth != nullptr) ? 1 : 0));
  vector<bool> was_null(asc.ColumnCount(), false);
  bool any_null = false;
  for (size_t i = 0; i < asc.ColumnCount(); ++i) {
    const Column& src = asc.GetColumn(i);
    const string col_name = (!has_star && i < body.SelectList().size() &&
                             !body.SelectList()[i].name.empty())
                                ? body.SelectList()[i].name
                                : src.Name().name;
    cols.push_back(src.Projected(CN(alias, col_name)));
    if (cols.back().Type() == VT::kNull) {
      was_null[i] = true;
      any_null = true;
    }
  }
  if (any_null && !rec_branches.empty()) {
    Schema probe_schema(alias, cols);
    auto base_env = preplanned_ctes;
    base_env[cte_name] = make_shared<ValuesPlan>(probe_schema, vector<Row>{});
    auto widen_type = [](VT a, VT b) -> optional<VT> {
      if (a == VT::kNull) return b;
      if (b == VT::kNull || a == b) return a;
      if ((a == VT::kInt64 && b == VT::kDouble) ||
          (a == VT::kDouble && b == VT::kInt64) ||
          (a == VT::kNumeric && b == VT::kDouble) ||
          (a == VT::kDouble && b == VT::kNumeric)) {
        return VT::kDouble;
      }
      if ((a == VT::kInt64 && b == VT::kNumeric) ||
          (a == VT::kNumeric && b == VT::kInt64)) {
        return VT::kNumeric;
      }
      for (const VT tv : {VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime,
                          VT::kInterval}) {
        if ((a == tv && b == VT::kVarChar) || (b == tv && a == VT::kVarChar)) {
          return tv;
        }
      }
      return nullopt;
    };
    for (const auto& br : rec_branches) {
      if (!br) {
        continue;
      }
      auto br_copy = make_unique<SelStmt>(*br);
      SqlEngine rec_engine(*database_, nullptr);
      rec_engine.allow_snapshot_proof_scans_ = false;
      rec_engine.inherited_shared_ctes_ = base_env;
      Plan br_plan;
      if (!rec_engine.BuildSelectPlan(ctx, std::move(br_copy), &br_plan).ok() ||
          !br_plan || br_plan->GetSchema().ColumnCount() != cols.size()) {
        continue;
      }
      const Schema& bsc = br_plan->GetSchema();
      for (size_t i = 0; i < cols.size(); ++i) {
        if (!was_null[i]) {
          continue;
        }
        const Column& bc = bsc.GetColumn(i);
        if (bc.Type() == VT::kNull) {
          continue;
        }
        if (cols[i].Type() == VT::kNull) {
          cols[i] = bc.Projected(cols[i].Name());
        } else if (const auto w = widen_type(cols[i].Type(), bc.Type())) {
          if (*w == bc.Type()) {
            cols[i] = bc.Projected(cols[i].Name());
          } else if (*w != cols[i].Type()) {
            cols[i] = Column(cols[i].Name(), *w);
          }
        } else {
          cols[i] = Column(cols[i].Name(), VT::kNull);
          was_null[i] = false;
        }
      }
    }
  }
  if (depth != nullptr) {
    Column depth_col(CN(alias, depth->column), VT::kInt64);
    depth_col.SetNotNull(true);
    cols.push_back(std::move(depth_col));
  }
  return {alias, std::move(cols)};
}

Executor RetainCompiledPlan(Executor executor, const CompiledPlanPtr& plan) {
  return make_shared<RetainedExecutor>(std::move(executor), plan);
}

// Predicts whether TryDecorrelate (plan/optimizer.cpp) turns every WHERE
// subquery into a join; keep its rejections in sync. A caller that drops its
// subquery executor on `true` must still verify the optimized plan.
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
        sub->Sources().empty() || !sub->WithQueries().empty() ||
        HasSetOps(*sub) || sub->Having() || sub->Qualify() ||
        !sub->GroupingSets().empty() || !sub->GroupingSetKeys().empty() ||
        sub->IsGroupAll() || sub->IsGroupByAll() || sub->HasDistinctOn() ||
        sub->WithTies() || (query.Exists() && query.Test()) ||
        (!query.Exists() && !sub->GroupBy().empty()) || !limit_ok ||
        sub->Offset() != 0 || ContainsQueryExpression(sub->WhereClause()) ||
        rg::any_of(sub->SelectList(),
                   [&](const NamedExpr& ne) {
                     return ContainsQueryExpression(ne.expression) ||
                            ExpressionContainsWindow(ne.expression) ||
                            // An ungrouped aggregate always yields a row.
                            (sub->GroupBy().empty() &&
                             rd::ContainsAggregate(ne.expression));
                   }) ||
        rg::any_of(sub->GroupBy(), ContainsQueryExpression) ||
        rg::any_of(sub->OrderBy(), [](const SelStmt::OrderByTerm& t) {
          return ContainsQueryExpression(t.expression);
        })) {
      return false;
    }
    unordered_set<string> inner_names;
    vector<string> inner_table_names;
    vector<string> inner_rel_names;
    vector<Expr> sub_conjs = SplitConjuncts(sub->WhereClause());
    for (const SelSrc& isrc : sub->Sources()) {
      if (isrc.table.empty() || isrc.query || isrc.unnest || isrc.sample ||
          isrc.vector_search.has_value() || isrc.is_lateral ||
          isrc.from_nested_join || !isrc.nested_sources.empty() ||
          !isrc.using_columns.empty() ||
          (isrc.join_type != JT::kCross && isrc.join_type != JT::kInner) ||
          (isrc.join_condition &&
           ContainsQueryExpression(isrc.join_condition))) {
        return false;
      }
      inner_table_names.push_back(isrc.table);
      inner_rel_names.push_back(isrc.alias.empty() ? isrc.table : isrc.alias);
      inner_names.insert(inner_rel_names.back());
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
    if (rg::any_of(sub->GroupBy(),
                   [&](const Expr& g) {
                     return g && rg::any_of(g->TouchedColumns(), is_outer_col);
                   }) ||
        (!query.Exists() &&
         rg::any_of(sub->SelectList(), [&](const NamedExpr& ne) {
           return ne.expression &&
                  rg::any_of(ne.expression->TouchedColumns(), is_outer_col);
         }))) {
      return false;
    }
    // A join evaluates inner and residual conjuncts on rows the nested-loop
    // order may never reach, so TryDecorrelate requires them not to raise.
    vector<Column> pair_columns;
    const auto add_columns = [&](const vector<shared_ptr<Table>>& tables,
                                 const vector<string>& names) {
      for (size_t i = 0; i < tables.size(); ++i) {
        const Schema& sc = tables[i]->GetSchema();
        for (size_t c = 0; c < sc.ColumnCount(); ++c) {
          pair_columns.push_back(sc.GetColumn(c));
          pair_columns.back().Name().schema = names[i];
        }
      }
    };
    load_inner_tables();
    load_outer_tables();
    if (inner_tables.size() == inner_table_names.size() &&
        outer_tables.size() == outer_names.size()) {
      add_columns(inner_tables, inner_rel_names);
      add_columns(outer_tables, {outer_names.begin(), outer_names.end()});
      const Schema pair_schema("", std::move(pair_columns));
      const ScopedActiveRewriteSchema guard(&pair_schema);
      if (!rg::all_of(sub_conjs, [](const Expr& c) {
            const auto is_col = [](const Expr& e) {
              return e && e->Type() == TT::kColumnValue;
            };
            // Column equalities become join keys, checked by type below.
            if (c && c->Type() == TT::kBinaryExp &&
                c->AsBinaryExpression().Op() == BO::kEquals &&
                is_col(c->AsBinaryExpression().Left()) &&
                is_col(c->AsBinaryExpression().Right())) {
              return true;
            }
            return !ContainsVolatileCall(c) &&
                   ExpressionCannotThrowForPlanner(c);
          })) {
        return false;
      }
    }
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
    if (pinned_utc_ts_.has_value()) {
      return;
    }
    const std::time_t now =
        std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    if (auto ts = TryMakeTimestamp(static_cast<int64_t>(now), 0);
        ts.HasValue()) {
      pinned_utc_ts_ = ts.Value();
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
        if (pinned_utc_ts_.has_value()) {
          mark();
          return ConstantValueExp(Value::Timestamp(*pinned_utc_ts_));
        }
      } else if ((base == "current_datetime" || base == "current_date" ||
                  base == "current_time") &&
                 children.size() <= 1) {
        EnsurePinned();
        if (pinned_utc_ts_.has_value()) {
          const string ef = "extract_" + string(base.substr(8));
          if (children.empty() || IsConst(children[0])) {
            Value tz = children.empty()
                           ? Value(GetDefaultTimeZone())
                           : children[0]->AsConstantValue().GetValue();
            if (auto val = ExecuteFunction(
                    ef, {Value::Timestamp(*pinned_utc_ts_), std::move(tz)});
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
                ef, {ConstantValueExp(Value::Timestamp(*pinned_utc_ts_)),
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
    const auto rw_sources = [&](auto& self, vector<SelSrc>& srcs,
                                bool* c) -> void {
      for (SelSrc& src : srcs) {
        self(self, src.nested_sources, c);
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
    };
    apply(s.Sources(), &SelStmt::SetSources,
          [&](auto& srcs, bool* c) { rw_sources(rw_sources, srcs, c); });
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
  optional<TimestampValue> pinned_utc_ts_;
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

namespace {
class DmlFreshnessCommitHook final : public TransactionFinishHook {
 public:
  DmlFreshnessCommitHook(Database* db, string table_name,
                         std::shared_ptr<std::atomic<uint64_t>> pending_rows,
                         bool is_delete = false)
      : db_(db),
        table_name_(std::move(table_name)),
        pending_rows_(std::move(pending_rows)),
        is_delete_(is_delete) {}

  void OnTransactionFinished(TransactionStatus status) noexcept override {
    if (status != TransactionStatus::kCommitted || db_ == nullptr ||
        pending_rows_ == nullptr) {
      return;
    }
    const uint64_t rows = pending_rows_->load(std::memory_order_acquire);
    if (rows > 0) {
      db_->RecordTableDmlCommitted(table_name_, rows, is_delete_);
    }
  }

 private:
  Database* db_;
  string table_name_;
  std::shared_ptr<std::atomic<uint64_t>> pending_rows_;
  bool is_delete_{false};
};

class DmlFreshnessTrackerExecutor final : public ExecutorBase {
 public:
  DmlFreshnessTrackerExecutor(
      Executor inner, Database* db, TxnCtx* ctx, string table_name,
      std::shared_ptr<feedback::CeFeedbackCache> ce_feedback = nullptr,
      bool has_returning = false,
      std::weak_ptr<const Insert> returning_insert = {}, bool is_delete = false,
      std::optional<uint64_t> merge_deleted_rows = std::nullopt)
      : inner_(std::move(inner)),
        db_(db),
        ctx_(ctx),
        table_name_(std::move(table_name)),
        ce_feedback_(std::move(ce_feedback)),
        returning_insert_(std::move(returning_insert)),
        has_returning_(has_returning),
        is_delete_(is_delete),
        merge_deleted_rows_(merge_deleted_rows) {}

  size_t NextBatch(DataChunk* dst,
                   size_t max_rows = kDefaultVectorSize) override {
    const size_t n = inner_->NextBatch(dst, max_rows);
    if (n > 0) {
      // Standard non-RETURNING DML emits a single 2-column summary row
      // ("<Op> Rows", int64_count). RETURNING emits the actual affected rows,
      // so never parse its payload as a summary count.
      bool is_summary_row = false;
      if (!has_returning_ && batches_seen_ == 0 && n == 1 && dst != nullptr &&
          dst->ColumnCount() == 2 &&
          dst->ColumnAt(0).Type() == ValueType::kVarChar &&
          dst->ColumnAt(1).Type() == ValueType::kInt64) {
        const Value label = dst->ColumnAt(0).ValueAt(0);
        if (!label.IsNull() && label.type == ValueType::kVarChar &&
            label.AsStringView().ends_with(" Rows")) {
          is_summary_row = true;
          const Value v = dst->ColumnAt(1).ValueAt(0);
          if (!v.IsNull() && v.type == ValueType::kInt64 &&
              v.value.int_value > 0) {
            mutated_rows_ += static_cast<uint64_t>(v.value.int_value);
          }
        }
      }
      if (!is_summary_row) {
        if (const auto ins =
                has_returning_ ? returning_insert_.lock() : nullptr;
            ins != nullptr) {
          // Insert eagerly executes and buffers all RETURNING rows on the first
          // NextBatch call (and is wrapped by PipelineGraph::ExecuteCommand's
          // StreamingExecutorSource); record the full count immediately so
          // early-stop callers do not undercount and later batches do not
          // double-count.
          mutated_rows_ = std::max(
              mutated_rows_, static_cast<uint64_t>(ins->ReturningRowCount()));
        } else {
          mutated_rows_ += n;
        }
      }
      if (mutated_rows_ > feedback_recorded_rows_ && ce_feedback_ != nullptr) {
        const uint64_t new_delta = mutated_rows_ - feedback_recorded_rows_;
        feedback_recorded_rows_ = mutated_rows_;
        if (!resolved_baseline_rows_) {
          resolved_baseline_rows_ = true;
          if (db_ != nullptr) {
            baseline_rows_ = db_->TableAnalyzedRows(table_name_);
          }
        }
        ForEachDmlDelta(new_delta, [&](uint64_t rows, bool is_delete) {
          (void)ce_feedback_->RecordTableDml(table_name_, rows, baseline_rows_,
                                             is_delete);
          if (db_ != nullptr) {
            if (const auto phys = ResolveSessionTempTable(
                    db_->CatalogInstanceId(), table_name_);
                phys.has_value()) {
              const string phys_lower = AsciiToLower(*phys);
              if (phys_lower != table_name_) {
                (void)ce_feedback_->RecordTableDml(
                    phys_lower, rows, db_->TableAnalyzedRows(phys_lower),
                    is_delete);
              }
            }
          }
        });
      }
      // Record each newly observed batch delta immediately so early-stop
      // RETURNING callers (including those committing before EOF or executor
      // destruction) still persist committed_mutations without double-counting,
      // coalesced into a single finish hook per statement execution.
      RecordPendingDelta();
      ++batches_seen_;
    } else if (max_rows > 0) {
      RecordPendingDelta();
    }
    return n;
  }

  void Dump(std::ostream& o, int indent) const override {
    inner_->Dump(o, indent);
  }
  void Explain(std::ostream& o, int indent) const override {
    inner_->Explain(o, indent);
  }
  [[nodiscard]] Status GetStatus() const override {
    if (!mv_stale_error_.ok()) {
      return mv_stale_error_;
    }
    return inner_->GetStatus();
  }

 private:
  // MERGE emits a single summary. Apply the same split to session feedback
  // and committed statistics without changing the SQL affected-row count.
  template <class Record>
  void ForEachDmlDelta(uint64_t delta, Record record) const {
    if (!merge_deleted_rows_) {
      record(delta, is_delete_);
      return;
    }
    const uint64_t deleted = std::min(delta, *merge_deleted_rows_);
    if (deleted > 0) {
      record(deleted, true);
    }
    if (delta > deleted) {
      record(delta - deleted, false);
    }
  }

  void RecordPendingDelta() {
    if (!inner_->ok() || mutated_rows_ <= recorded_rows_ || db_ == nullptr ||
        ctx_ == nullptr || table_name_.empty() || ctx_->txn_.IsFinished()) {
      return;
    }
    const uint64_t delta = mutated_rows_ - recorded_rows_;
    recorded_rows_ = mutated_rows_;
    if (!resolved_first_pid_) {
      resolved_first_pid_ = true;
      if (auto tbl_or = ctx_->GetTable(table_name_);
          tbl_or.HasValue() && tbl_or.Value() != nullptr) {
        first_pid_ = tbl_or.Value()->FirstPageId();
      }
    }
    if (!mv_epoch_bumped_ && first_pid_ != 0 &&
        db_->IsMvWatchedTable(first_pid_)) {
      mv_epoch_bumped_ = true;
      const Status st = db_->BumpTableDataEpochInTxn(*ctx_, first_pid_);
      if (!st.ok() && mv_stale_error_.ok()) {
        mv_stale_error_ = st;
      }
    }
    if (merge_deleted_rows_) {
      ForEachDmlDelta(delta, [&](uint64_t rows, bool is_delete) {
        db_->RecordTableDmlOnCommit(*ctx_, table_name_, rows, is_delete);
      });
      return;
    }
    if (first_pid_ != 0) {
      ctx_->txn_.NoteTableMutationDelta(first_pid_, delta,
                                        is_delete_ ? delta : 0);
    }
    if (pending_commit_rows_ == nullptr) {
      pending_commit_rows_ = make_shared<std::atomic<uint64_t>>(delta);
      ctx_->txn_.AddFinishHook(make_shared<DmlFreshnessCommitHook>(
          db_, AsciiToLower(table_name_), pending_commit_rows_, is_delete_));
      return;
    }
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
    const uint64_t cur = pending_commit_rows_->load(std::memory_order_relaxed);
    const uint64_t next = cur > kMax - delta ? kMax : cur + delta;
    pending_commit_rows_->store(next, std::memory_order_release);
  }

  Executor inner_;
  Database* db_{nullptr};
  TxnCtx* ctx_{nullptr};
  string table_name_;
  std::shared_ptr<feedback::CeFeedbackCache> ce_feedback_;
  std::weak_ptr<const Insert> returning_insert_;
  std::shared_ptr<std::atomic<uint64_t>> pending_commit_rows_;
  page_id_t first_pid_{0};
  bool resolved_first_pid_{false};
  bool mv_epoch_bumped_{false};
  Status mv_stale_error_{Status::kSuccess};
  bool has_returning_{false};
  bool is_delete_{false};
  std::optional<uint64_t> merge_deleted_rows_;
  bool resolved_baseline_rows_{false};
  uint64_t baseline_rows_{0};
  uint64_t mutated_rows_{0};
  uint64_t recorded_rows_{0};
  uint64_t feedback_recorded_rows_{0};
  size_t batches_seen_{0};
};

// Collects distinct lowercased catalog table names referenced anywhere inside
// `root` (including CTEs, derived sources, nested joins, subqueries, and set
// operation branches), excluding lexically shadowed CTE references.
vector<string> CollectReferencedPhysicalTables(const SelStmt& root) {
  vector<string> out;
  unordered_set<string> seen_tbls;
  unordered_set<const SelStmt*> seen_stmts;
  auto add_tbl = [&](string_view name) {
    if (name.empty()) {
      return;
    }
    string lower = AsciiToLower(name);
    if (seen_tbls.insert(lower).second) {
      out.push_back(std::move(lower));
    }
  };
  auto walk_stmt = [&](auto&& self, const SelStmt& st,
                       const unordered_set<string>& outer_ctes) -> void {
    if (!seen_stmts.insert(&st).second) {
      return;
    }
    unordered_set<string> local_ctes = outer_ctes;
    for (const auto& [cte_name, _] : st.WithQueries()) {
      local_ctes.insert(AsciiToLower(cte_name));
    }
    for (const auto& [cte_name, body] : st.WithQueries()) {
      if (!body) {
        continue;
      }
      const string low_name = AsciiToLower(cte_name);
      if (st.IsRecursiveWith(cte_name) || outer_ctes.contains(low_name)) {
        self(self, *body, local_ctes);
      } else {
        unordered_set<string> body_ctes = local_ctes;
        body_ctes.erase(low_name);
        self(self, *body, body_ctes);
      }
    }
    auto walk_expr = [&](const Expr& expr) {
      if (!expr) {
        return;
      }
      (void)AnyExpressionNode(expr, [&](const Expr& node) {
        if (node && node->Type() == TT::kQueryExp &&
            node->AsQueryExpression().Query()) {
          self(self, *node->AsQueryExpression().Query(), local_ctes);
        }
        return false;
      });
    };
    auto walk_src = [&](auto&& self_src, const SelSrc& ss) -> void {
      if (!ss.table.empty() && !local_ctes.contains(AsciiToLower(ss.table))) {
        add_tbl(ss.table);
      }
      if (ss.query) {
        self(self, *ss.query, local_ctes);
      }
      for (const SelSrc& ns : ss.nested_sources) {
        self_src(self_src, ns);
      }
      walk_expr(ss.unnest);
      walk_expr(ss.join_condition);
    };
    for (const SelSrc& ss : st.Sources()) {
      walk_src(walk_src, ss);
    }
    for (const NamedExpr& ne : st.SelectList()) {
      walk_expr(ne.expression);
    }
    walk_expr(st.WhereClause());
    walk_expr(st.Having());
    walk_expr(st.Qualify());
    for (const Expr& g : st.GroupBy()) {
      walk_expr(g);
    }
    for (const Expr& d : st.DistinctOn()) {
      walk_expr(d);
    }
    for (const auto& o : st.OrderBy()) {
      walk_expr(o.expression);
    }
    for (const auto& br : st.UnionAll()) {
      if (br) {
        self(self, *br, local_ctes);
      }
    }
    if (const auto& tree = st.GetSetOperationTree()) {
      if (tree->first) {
        self(self, *tree->first, local_ctes);
      }
      for (const auto& br : tree->branches) {
        if (br) {
          self(self, *br, local_ctes);
        }
      }
    }
  };
  walk_stmt(walk_stmt, root, {});
  return out;
}
}  // namespace

Executor SqlEngine::MaybeWrapDmlFreshnessTracker(TxnCtx& ctx, Executor exec) {
  std::weak_ptr<const Insert> returning_insert =
      std::exchange(last_dml_returning_insert_, {});
  const auto merge_deleted_rows =
      std::exchange(last_merge_deleted_rows_, std::nullopt);
  if (exec && database_ != nullptr && !last_dml_table_.empty() &&
      last_statement_type_.has_value() &&
      (*last_statement_type_ == StatementType::kInsert ||
       *last_statement_type_ == StatementType::kUpdate ||
       *last_statement_type_ == StatementType::kDelete ||
       *last_statement_type_ == StatementType::kMerge)) {
    const bool is_delete = *last_statement_type_ == StatementType::kDelete;
    return Executor(make_shared<DmlFreshnessTrackerExecutor>(
        std::move(exec), database_, &ctx, AsciiToLower(last_dml_table_),
        ce_feedback_, last_dml_has_returning_, std::move(returning_insert),
        is_delete, merge_deleted_rows));
  }
  return exec;
}

StatusOr<Executor> SqlEngine::Prepare(TxnCtx& ctx, string_view sql) {
  auto res = PrepareImpl(ctx, sql, /*begin_timer=*/true);
  if (res.HasValue()) {
    return MaybeWrapDmlFreshnessTracker(ctx, std::move(res.Value()));
  }
  return res;
}

StatusOr<Executor> SqlEngine::PrepareParameterized(
    TxnCtx& ctx, string_view sql_with_dollar_params,
    const vector<Value>& parameters) {
  ResetPrepareMeta(last_error_, last_dml_table_, last_parse_input_offset_,
                   last_parse_failure_retryable_, last_statement_type_,
                   last_query_is_literal_constant_, result_column_names_,
                   result_column_types_, result_columns_);
  last_dml_has_returning_ = false;
  last_merge_deleted_rows_.reset();
  last_dml_returning_insert_.reset();

  const auto wrap_res = [&](StatusOr<Executor> res) -> StatusOr<Executor> {
    if (res.HasValue()) {
      return MaybeWrapDmlFreshnessTracker(ctx, std::move(res.Value()));
    }
    return res;
  };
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
    return wrap_res(PrepareImpl(ctx, parse_sql, /*begin_timer=*/true, &arg));
  };
  const string types_sig = ParamTypesSignature(parameters);
  auto& spec_cache = ThreadParameterizedSpecCache();
  if (!bypass_plan_cache_) {
    if (const auto* cached = spec_cache.FindAndTouch(
            sql_with_dollar_params, types_sig, for_update_wait_mode_)) {
      return bind_and_prepare(*cached, cached->parse_sql, true, [] {});
    }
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
    return wrap_res(
        PrepareImpl(ctx, expanded.expanded_sql, /*begin_timer=*/true));
  }
  AppendTemplateFingerprintSuffixes(
      expanded.parse_sql, true, for_update_wait_mode_, &expanded.fingerprint);
  const bool need_rebind = expanded.parse_sql != expanded.expanded_sql;
  const string parse_sql = expanded.parse_sql;
  return bind_and_prepare(expanded, parse_sql, need_rebind, [&] {
    if (!bypass_plan_cache_) {
      spec_cache.Put(sql_with_dollar_params, types_sig, for_update_wait_mode_,
                     std::move(expanded));
    }
  });
}

StatusOr<Executor> SqlEngine::PrepareImpl(
    TxnCtx& ctx, string_view sql, bool begin_timer,
    const PrecomputedTemplateArg* precomputed_template) {
  ResetPrepareMeta(last_error_, last_dml_table_, last_parse_input_offset_,
                   last_parse_failure_retryable_, last_statement_type_,
                   last_query_is_literal_constant_, result_column_names_,
                   result_column_types_, result_columns_);
  last_dml_has_returning_ = false;
  last_merge_deleted_rows_.reset();
  last_dml_returning_insert_.reset();
  fused_sibling_aggregates_ = 0;
  cte_restriction_pushdowns_ = 0;
  if (begin_timer) {
    ctx.txn_.BeginStatementTimer();
  }
  if (database_ != nullptr && ce_feedback_ != nullptr) {
    (void)ce_feedback_->SyncSchemaEpoch(database_->SchemaEpoch());
  }
  const uint64_t write_epoch = ctx.txn_.WriteEpoch();
  const lsn_t log_end = ctx.txn_.PrevRecordEndLSN();
  const bool catalog_was_dirty = ctx.txn_.IsCatalogDirty();
  const bool stats_was_dirty = ctx.txn_.IsStatsDirty();
  bool analyze_invalidation_handled = false;
  const auto finish = [&](StatusOr<Executor> result) {
    const bool catalog_dirtied =
        ctx.txn_.IsCatalogDirty() && !catalog_was_dirty;
    const bool stats_dirtied = ctx.txn_.IsStatsDirty() && !stats_was_dirty;
    const bool wrote_during_prepare =
        ctx.txn_.WriteEpoch() != write_epoch ||
        ctx.txn_.PrevRecordEndLSN() != log_end || catalog_dirtied ||
        (stats_dirtied && !analyze_invalidation_handled);
    if (wrote_during_prepare && !analyze_invalidation_handled &&
        ce_feedback_ != nullptr) {
      const bool scoped_single_table_dml =
          !catalog_dirtied && !stats_dirtied && !last_dml_table_.empty() &&
          last_statement_type_.has_value() &&
          (*last_statement_type_ == ST::kInsert ||
           *last_statement_type_ == ST::kUpdate ||
           *last_statement_type_ == ST::kDelete ||
           *last_statement_type_ == ST::kMerge);
      if (scoped_single_table_dml) {
        InvalidateCeFeedbackForTable(ce_feedback_.get(), database_,
                                     last_dml_table_, /*exact_only=*/true);
      } else {
        ce_feedback_->Clear();
        if (database_ != nullptr) {
          (void)ce_feedback_->SyncSchemaEpoch(database_->SchemaEpoch());
        }
      }
    }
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
  const auto reject_command = [&] {
    return finish(Fail(&last_error_, SC::kInvalidArgument, "expected SELECT"));
  };
  const auto explain = ParseExplain(sql);
  if (select_only_ && explain) return reject_command();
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
    if (const auto ext_stat = ParseCreateDropStatistics(sql)) {
      if (select_only_) return reject_command();
      if (!ext_stat->error.empty()) {
        return finish(
            Fail(&last_error_, SC::kInvalidArgument, ext_stat->error));
      }
      last_statement_type_ = ST::kAnalyze;
      result_column_names_ = {"command", "statistics"};
      result_column_types_ = {VT::kVarChar, VT::kVarChar};
      result_columns_.clear();
      return run_guarded([&] {
        string affected;
        auto executed =
            PipelineGraph::ExecuteCommand({ST::kAnalyze}, ctx, [&](ST) {
              return ExecuteCreateDropStatistics(*database_, ctx, *ext_stat,
                                                 &affected);
            });
        if (ce_feedback_ != nullptr && !affected.empty()) {
          const string lower = AsciiToLower(affected);
          (void)ce_feedback_->InvalidateTable(lower);
          ctx.txn_.AddFinishHook(make_shared<CeFeedbackAbortClearHook>(
              ce_feedback_, std::weak_ptr<std::atomic<uint64_t>>{},
              vector<string>{lower}));
          analyze_invalidation_handled = true;
        }
        return executed;
      });
    }
    {
      string refresh_err;
      if (auto refresh = ParseRefreshMaterializedView(sql, &refresh_err)) {
        if (select_only_) return reject_command();
        if (!refresh_err.empty()) {
          return finish(Fail(&last_error_, SC::kInvalidArgument, refresh_err));
        }
        return run_guarded([&] {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              ctx.txn_.StatementDeadlineNs());
          return finish(PrepareStatement(ctx, std::move(refresh)));
        });
      }
    }
    if (const auto analyze = ParseAnalyze(sql)) {
      if (select_only_) return reject_command();
      if (!analyze->error.empty()) {
        return finish(Fail(&last_error_, SC::kInvalidArgument, analyze->error));
      }
      last_statement_type_ = ST::kAnalyze;
      result_column_names_ = {"command", "table", "rows"};
      result_column_types_ = {VT::kVarChar, VT::kVarChar, VT::kInt64};
      result_columns_.clear();
      return run_guarded([&] {
        auto executed = PipelineGraph::ExecuteCommand(
            {ST::kAnalyze}, ctx,
            [&](ST) { return ExecuteAnalyze(*database_, ctx, *analyze); });
        if (ce_feedback_ != nullptr) {
          vector<string> lower_tables;
          lower_tables.reserve(analyze->tables.size());
          for (const string& t : analyze->tables) {
            string lower = AsciiToLower(t);
            (void)ce_feedback_->InvalidateTable(lower);
            lower_tables.push_back(std::move(lower));
          }
          if (lower_tables.empty()) {
            ce_feedback_->Clear();
          } else {
            ctx.txn_.AddFinishHook(make_shared<CeFeedbackAbortClearHook>(
                ce_feedback_, std::weak_ptr<std::atomic<uint64_t>>{},
                lower_tables));
          }
          if (database_ != nullptr) {
            (void)ce_feedback_->SyncSchemaEpoch(database_->SchemaEpoch());
          }
          analyze_invalidation_handled = true;
        }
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
  // A published input can shadow a cached catalog table of the same name.
  const bool has_session_local_defs =
      !inherited_shared_ctes_.empty() || HasSessionLocalDefinitions();
  const bool use_compiled_cache = !bypass_plan_cache_ &&
                                  allow_snapshot_proof_scans_ &&
                                  catalog_clean && !has_session_local_defs;
  // A prepared parameter template can have identical parser text across
  // bindings. Only original statement text can identify an exact replay.
  const string_view source_sql = !precomputed_template && templated.templatable
                                     ? query_sql
                                     : string_view{};
  if (!explain && use_compiled_cache &&
      (templated.templatable || templated.parameters.empty())) {
    if (optional<Executor> served =
            ServeFromPlanCache(ctx, templated.fingerprint, templated.parameters,
                               !templated.templatable, source_sql)) {
      return finish(std::move(*served));
    }
  }
  // Read before parsing so a template is never stamped newer than its schema.
  const uint64_t template_epoch = database_->SchemaEpoch();
  if (!explain && templated.templatable && catalog_clean &&
      !has_session_local_defs && !bypass_template_cache_ &&
      !bypass_plan_cache_) {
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
  // Both freshly parsed and rebound templates pass through this gate.
  if (select_only_ && statement->Type() != ST::kSelect) return reject_command();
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
      return PipelineGraph::ExecuteCommand(
          {statement->Type(), HighCommand::Mode::kExplain}, ctx, [&](ST) {
            return ExecuteExplain(ctx, query_sql, *explain,
                                  std::move(statement), explain_planning_start);
          });
    });
  }

  if ((statement->Type() == ST::kUpdate &&
       dynamic_cast<const UpdateStatement&>(*statement).HasNestedDml()) ||
      (statement->Type() == ST::kSelect &&
       StmtContainsVectorSearch(dynamic_cast<const SelStmt&>(*statement)))) {
    templated.templatable = false;
  }
  if (templated.templatable && !cache_hit && catalog_clean &&
      !has_session_local_defs &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp() &&
      database_->SchemaEpoch() == template_epoch && !bypass_template_cache_ &&
      !bypass_plan_cache_ && !IsExplicitZeroLimit(*statement)) {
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
  if (use_compiled_cache &&
      (templated.templatable || templated.parameters.empty())) {
    set_plan_cache_candidate(templated.fingerprint, templated.parameters,
                             source_sql);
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
                                                  TxnCtx& ctx, Plan* output) {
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

  // Capture outer output names and snapshot catalog/stats epochs before
  // planning child CTEs and branches. Derived set-ops and ineligible shapes
  // disarm the candidate immediately; eligible top-level set-ops cache their
  // retained HighQuery for exact-parameter replay only (no ParameterSlots).
  const vector<string> output_names = result_column_names_;
  bool may_cache_setop =
      output == nullptr && !plan_cache_fingerprint_.empty() &&
      !dml_fold_applied_ && allow_snapshot_proof_scans_ &&
      database_ != nullptr && IsCatalogClean(ctx, *database_) &&
      !HasSessionLocalDefinitions() && inherited_shared_ctes_.empty() &&
      !capture_pipeline_explain_ && !select.ForUpdate() &&
      !StmtContainsRecursiveWith(select) && !StmtContainsVectorSearch(select) &&
      !StmtContainsTableSample(select);
  if (!may_cache_setop) {
    clear_plan_cache_candidate();
  }
  uint64_t setop_fill_catalog_id = 0;
  uint64_t setop_fill_epoch = 0;
  vector<pair<string, uint64_t>> setop_fill_stats_epochs;
  unordered_set<string> setop_fill_table_set;
  if (may_cache_setop) {
    setop_fill_catalog_id = database_->CatalogInstanceId();
    setop_fill_epoch = database_->SchemaEpoch();
    auto add_tbl = [&](string_view name) {
      if (name.empty()) {
        return;
      }
      string lower = AsciiToLower(name);
      if (setop_fill_table_set.insert(lower).second) {
        setop_fill_stats_epochs.emplace_back(lower,
                                             database_->TableStatsEpoch(lower));
      }
    };
    for (const string& tbl : CollectReferencedPhysicalTables(select)) {
      add_tbl(tbl);
    }
    for (const auto& [name, tbl] : ctx.tables_) {
      add_tbl(tbl ? string_view(tbl->GetSchema().Name()) : string_view(name));
    }
    rg::sort(setop_fill_stats_epochs,
             [](const auto& a, const auto& b) { return a.first < b.first; });
  }
  PlanCacheAuditResult setop_audit;
  auto audit_setop_plan = [&](const Plan& root) {
    AuditPlanForCache(root, &setop_audit);
  };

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
    for (const VT tv :
         {VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kInterval}) {
      if ((l == tv && r == VT::kVarChar) || (r == tv && l == VT::kVarChar)) {
        return tv;
      }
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
      const auto& agg = AsAgg(expr);
      if (agg.GetPartialMode() == PartialAggMode::kPartial ||
          agg.GetPartialMode() == PartialAggMode::kCombine) {
        return VT::kBytes;
      }
      if (agg.GetPartialMode() == PartialAggMode::kFinal) {
        const string& elem = agg.ArrayElementSqlType();
        if (agg.GetType() == AT::kSum) {
          if (elem == "FLOAT64" || elem == "DOUBLE") {
            return VT::kDouble;
          }
          if (elem == "NUMERIC" || elem == "BIGNUMERIC") {
            return VT::kNumeric;
          }
          return VT::kInt64;
        }
        if (agg.GetType() == AT::kAvg) {
          return (elem == "NUMERIC" || elem == "BIGNUMERIC") ? VT::kNumeric
                                                             : VT::kDouble;
        }
      }
      if (agg.GetType() == AT::kAvg && agg.Child()) {
        const ValueType ct = self(self, agg.Child());
        if (ct == VT::kNumeric) {
          return VT::kNumeric;
        }
        if (ct == VT::kNull) {
          // Defer to sibling branches / runtime when the child type is not
          // syntactically known so AVG(NUMERIC) is not mis-typed as DOUBLE.
          return VT::kNull;
        }
      }
      if (const auto kind = CanonicalAggregateResultKind(agg.GetType());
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
      if (((lt == VT::kNumeric && (rt == VT::kNumeric || rt == VT::kInt64)) ||
           (rt == VT::kNumeric && lt == VT::kInt64)) &&
          (b.Op() == BO::kAdd || b.Op() == BO::kSubtract ||
           b.Op() == BO::kMultiply || b.Op() == BO::kDivide)) {
        return VT::kNumeric;
      }
      if (lt == VT::kInt64 && rt == VT::kInt64) {
        return VT::kInt64;
      }
    }
    return VT::kNull;
  };

  unordered_map<string, Plan> preplanned_ctes = inherited_shared_ctes_;
  if (!select.WithQueries().empty() && database_ != nullptr) {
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
      SqlEngine cte_engine(*database_, ce_feedback_);
      cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
      cte_engine.search_step_budget_for_test_ = search_step_budget_for_test_;
      cte_engine.inherited_shared_ctes_ = preplanned_ctes;
      Plan cte_plan;
      if (cte_engine.BuildSelectPlan(ctx, std::move(body_copy), &cte_plan)
              .ok() &&
          cte_plan && cte_plan->GetSchema().ColumnCount() > 0) {
        if (cte_engine.dml_fold_applied_) {
          dml_fold_applied_ = true;
          setop_audit.unsafe = true;
        }
        setop_audit.unsafe |= cte_engine.local_cte_cache_.unsafe;
        setop_audit.search_incomplete |=
            cte_engine.local_cte_cache_.search_incomplete;
        setop_audit.search_exact_only |=
            cte_engine.local_cte_cache_.search_exact_only;
        audit_setop_plan(cte_plan);
        preplanned_ctes[wn] = std::move(cte_plan);
      }
    }
  }

  bool ordered_concat =
      tree && tree->disjoint_ordered_by_head && tree->grouped &&
      !select.UnionDistinct() && !select.UnionByName() &&
      FiniteLimit(select).has_value() && rg::all_of(pair_kinds, [](auto kind) {
        return kind == SetOperationKind::kUnionAll;
      });
  const auto branch_match_at = [&](size_t idx) -> SetOperationMatch {
    if (const SetOperationTree* tree = select.GetSetOperationTree().get();
        tree != nullptr && tree->grouped && idx < tree->matches.size()) {
      return tree->matches[idx];
    }
    return select.MatchFor(idx);
  };
  for (size_t i = 0; i + 1 < terms.size(); ++i) {
    const SetOperationMatch m = branch_match_at(i);
    if (m.by_name) ordered_concat = false;
    if (m.corresponding || !m.columns.empty()) {
      return StatusError(
          SC::kInvalidArgument,
          "CORRESPONDING/ON set operation match is not supported");
    }
  }

  vector<Plan> direct_branch_plans;
  vector<vector<ValueType>> branch_types;
  vector<vector<ValueType>> branch_declared_types;
  vector<vector<uint8_t>> branch_typed_null_casts;
  vector<vector<uint8_t>> branch_provably_null;
  vector<vector<Column>> branch_columns;
  vector<vector<string>> branch_names;
  vector<vector<size_t>> branch_alignments;
  direct_branch_plans.reserve(terms.size());
  branch_types.reserve(terms.size());
  branch_declared_types.reserve(terms.size());
  branch_typed_null_casts.reserve(terms.size());
  branch_provably_null.reserve(terms.size());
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
    // Bind every operand before importing any of them. All branches share
    // the enclosing statement's CTE identities and execute under one graph.
    SqlEngine branch_engine(*database_, ce_feedback_);
    branch_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
    branch_engine.search_step_budget_for_test_ = search_step_budget_for_test_;
    branch_engine.inherited_shared_ctes_ = preplanned_ctes;
    for (const auto& [wn, body] : select.WithQueries()) {
      if (preplanned_ctes.contains(wn))
        branch_engine.preplanned_from_setop_.insert(wn);
    }
    Plan direct_plan;
    auto status =
        branch_engine.BuildSelectPlan(ctx, std::move(term_copy), &direct_plan);
    if (!status.ok() || !direct_plan) {
      last_error_ = branch_engine.LastError();
      return status.ok() ? Status::kNotImplemented : status;
    }
    if (branch_engine.dml_fold_applied_) {
      dml_fold_applied_ = true;
      setop_audit.unsafe = true;
    }
    setop_audit.unsafe |= branch_engine.local_cte_cache_.unsafe;
    setop_audit.search_incomplete |=
        branch_engine.local_cte_cache_.search_incomplete;
    setop_audit.search_exact_only |=
        branch_engine.local_cte_cache_.search_exact_only;
    audit_setop_plan(direct_plan);
    result_column_names_ = std::move(branch_engine.result_column_names_);
    result_column_types_ = std::move(branch_engine.result_column_types_);
    result_columns_ = std::move(branch_engine.result_columns_);
    const Schema& declared = direct_plan->GetSchema();
    if (result_column_types_.empty())
      result_column_types_ = SchemaColumnTypes(declared);
    if (result_columns_.empty()) result_columns_ = SchemaColumns(declared);
    if (result_column_names_.size() != declared.ColumnCount() ||
        rg::find(result_column_names_, "*") != result_column_names_.end()) {
      result_column_names_.clear();
      for (size_t c = 0; c < declared.ColumnCount(); ++c)
        result_column_names_.push_back(declared.GetColumn(c).Name().name);
    }
    if (i == 0 &&
        (resolved_names.empty() ||
         rg::find(resolved_names, "*") != resolved_names.end()) &&
        !result_column_names_.empty()) {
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
    vector<uint8_t> btyped_null(btypes.size(), 0);
    vector<uint8_t> bprovably_null(btypes.size(), 0);
    const bool has_select_list =
        terms[i] && terms[i]->SelectList().size() == btypes.size();
    for (size_t c = 0; c < btypes.size(); ++c) {
      const Expr item_expr =
          has_select_list ? terms[i]->SelectList()[c].expression : Expr{};
      const Expr plan_out_expr = PlanOutputExprAt(direct_plan, c);
      const bool is_typed_null_cast =
          item_expr && item_expr->Type() == TT::kCastExp &&
          item_expr->AsCastExpression().Child() &&
          sr::IsNonParamConstant(item_expr->AsCastExpression().Child()) &&
          AsConst(item_expr->AsCastExpression().Child()).IsNull();
      const bool is_provably_null_expr =
          IsProvablyNullExpr(item_expr) ||
          ((!item_expr || btypes[c] == VT::kNull) &&
           IsProvablyNullExpr(plan_out_expr));
      const bool is_dynamic_field =
          IsDynamicFieldType(item_expr) || IsDynamicFieldType(plan_out_expr);
      if (is_typed_null_cast || is_dynamic_field) {
        // Typed NULL literal or dynamically-typed struct/proto field read:
        // defer strict type unification to runtime values / other branches
        // so unknown enum/proto/range cast targets and placeholder `get_field`
        // types do not spuriously fail; compatible typed-NULL casts still widen
        // the common type below.
        if (is_typed_null_cast) {
          bdeclared[c] = item_expr->AsCastExpression().TargetValueType();
          btyped_null[c] = 1;
          bprovably_null[c] = 1;
        } else {
          bdeclared[c] = VT::kNull;
          if (is_provably_null_expr) {
            bprovably_null[c] = 1;
          }
        }
        btypes[c] = VT::kNull;
      } else if (btypes[c] == VT::kNull) {
        if (item_expr) {
          btypes[c] = infer_expr_type(infer_expr_type, item_expr);
          bdeclared[c] = btypes[c];
        }
        if (btypes[c] == VT::kNull && is_provably_null_expr) {
          bprovably_null[c] = 1;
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
    direct_branch_plans.push_back(std::move(direct_plan));
    branch_types.push_back(std::move(btypes));
    branch_declared_types.push_back(std::move(bdeclared));
    branch_typed_null_casts.push_back(std::move(btyped_null));
    branch_provably_null.push_back(std::move(bprovably_null));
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
    const bool all_null = unified_types[c] == VT::kNull;
    for (size_t i = 0; i < branch_declared_types.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src >= branch_declared_types[i].size() ||
          branch_declared_types[i][src] == VT::kNull) {
        continue;
      }
      const bool typed_null = i < branch_typed_null_casts.size() &&
                              src < branch_typed_null_casts[i].size() &&
                              branch_typed_null_casts[i][src] != 0;
      if (!all_null && !typed_null) {
        continue;
      }
      if (auto common =
              unify_setop_type(unified_types[c], branch_declared_types[i][src]);
          common.HasValue()) {
        unified_types[c] = common.Value();
      }
    }
    // Reflect compatible typed-NULL declared types onto their branch alias
    // schemas so SetOperationPlan and OocConcatSource preserve typed-NULL
    // widening (e.g. 1 UNION ALL CAST(NULL AS NUMERIC) emits kNumeric;
    // CAST(NULL AS INT32) UNION ALL f32 widens to FLOAT64 rather than FLOAT32).
    // Untyped NULL branches stay VT::kNull here so they never pollute
    // unified_int_bits, SetOperationPlan::GenerateSchema, same_domain, or
    // result_columns_; kUnionAll adopts the merged domain schema below so
    // static NULL-padded unions stay zero-copy streaming.
    if (unified_types[c] != VT::kNull) {
      for (size_t i = 0; i < branch_types.size(); ++i) {
        const bool has_align =
            i < branch_alignments.size() && !branch_alignments[i].empty();
        const size_t src = has_align ? branch_alignments[i][c] : c;
        if (src < branch_types[i].size() && branch_types[i][src] == VT::kNull &&
            i < branch_typed_null_casts.size() &&
            src < branch_typed_null_casts[i].size() &&
            branch_typed_null_casts[i][src] != 0 &&
            src < branch_declared_types[i].size() &&
            branch_declared_types[i][src] != VT::kNull) {
          if (auto common = unify_setop_type(unified_types[c],
                                             branch_declared_types[i][src]);
              common.HasValue() && common.Value() == unified_types[c]) {
            branch_types[i][src] = branch_declared_types[i][src];
          }
        }
      }
    }
  }

  // Columns with a genuinely dynamic (non-provably-NULL) VT::kNull branch and
  // a widenable static common type can widen at runtime (e.g. INT64 -> DOUBLE
  // or NUMERIC). Keep the outer set-op schema at VT::kNull for those columns
  // so downstream Sort/GroupAgg/Projection/CTAS do not lock onto a narrower
  // type before OocConcatSource / OocSetOpCoordinator produces uniform tiles.
  vector<uint8_t> col_may_widen(schema_width, 0);
  bool any_may_widen = false;
  for (size_t c = 0; c < schema_width; ++c) {
    const VT ut = unified_types[c];
    if (ut != VT::kInt64 && ut != VT::kNumeric && ut != VT::kVarChar) {
      continue;
    }
    for (size_t i = 0; i < branch_types.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src < branch_types[i].size() && branch_types[i][src] == VT::kNull &&
          (i >= branch_provably_null.size() ||
           src >= branch_provably_null[i].size() ||
           branch_provably_null[i][src] == 0)) {
        col_may_widen[c] = 1;
        any_may_widen = true;
        break;
      }
    }
  }

  vector<uint8_t> unified_int_bits(schema_width, 64);
  for (size_t c = 0; c < schema_width; ++c) {
    if (unified_types[c] != VT::kInt64) {
      continue;
    }
    bool saw_int = false;
    bool first_unsigned = false;
    bool mixed_sign = false;
    uint8_t max_bits = 8;
    for (size_t i = 0; i < branch_types.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src >= branch_types[i].size() || branch_types[i][src] != VT::kInt64 ||
          i >= branch_columns.size() || src >= branch_columns[i].size()) {
        continue;
      }
      const Column& bcol = branch_columns[i][src];
      if (!saw_int) {
        saw_int = true;
        first_unsigned = bcol.IsUnsigned();
        max_bits = bcol.IntegerBits();
      } else {
        if (bcol.IsUnsigned() != first_unsigned) {
          mixed_sign = true;
        }
        max_bits = std::max(max_bits, bcol.IntegerBits());
      }
    }
    if (saw_int) {
      unified_int_bits[c] = mixed_sign ? uint8_t{64} : max_bits;
    }
  }

  vector<Plan> branch_plans;
  branch_plans.reserve(direct_branch_plans.size());
  for (size_t i = 0; i < direct_branch_plans.size(); ++i) {
    Plan bp = std::move(direct_branch_plans[i]);
    if (branch_types[i].size() != schema_width ||
        bp->GetSchema().ColumnCount() != schema_width) {
      return StatusError(
          SC::kInvalidArgument,
          "set operation inputs must have the same column count");
    }
    // Public SQL output names and declared types need not match internal
    // projection names (notably anonymous columns and typed NULLs).
    const bool aligned = !branch_alignments[i].empty();
    vector<Column> cols;
    cols.reserve(schema_width);
    for (size_t c = 0; c < schema_width; ++c) {
      const auto& name = aligned ? branch_names[i][c] : resolved_names[c];
      Column col = c < branch_columns[i].size() ? branch_columns[i][c]
                                                : Column(name, VT::kNull);
      col.Name() = CN("", name);
      col.SetType(branch_types[i][c]);
      cols.push_back(std::move(col));
    }
    for (size_t c = 0; c < schema_width; ++c) {
      const size_t src = aligned ? branch_alignments[i][c] : c;
      if (src < cols.size() && cols[src].Type() == VT::kInt64 &&
          unified_types[c] == VT::kInt64) {
        cols[src].SetIntegerBits(unified_int_bits[c]);
      }
    }
    LambOp alias;
    alias.op = HighOp::kAlias;
    alias.attrs = make_shared<HighSource>();
    alias.schema = Schema("", std::move(cols));
    bp = BindHighInput(bp, {std::move(alias)}, MakeGroupedBinder());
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
  // Only combine siblings of this left fold. In particular, A EXCEPT
  // (B EXCEPT C) keeps its right operand intact. A later widening or
  // collation change must never affect an earlier equality test.
  const auto same_domain = [](const Schema& left, const Schema& right) {
    if (left.ColumnCount() != right.ColumnCount()) return false;
    for (size_t i = 0; i < left.ColumnCount(); ++i) {
      const auto& a = left.GetColumn(i);
      const auto& b = right.GetColumn(i);
      if (a.Type() == VT::kNull || a.Type() == VT::kStruct ||
          a.Type() == VT::kArray || a.Projected({}) != b.Projected({}))
        return false;
    }
    return true;
  };
  // An EXCEPT key removed from the first operand cannot be recovered if a
  // subsequent dynamic value changes the equality domain. Only admit extra
  // subtrahends with direct, statically typed scalar outputs.
  const auto fixed_difference_input = [&](size_t index) {
    if (terms.size() != folded_plans.size()) return false;
    const auto& term = *terms[index];
    return term.UnionAll().empty() && term.WithQueries().empty() &&
           rg::none_of(LeafSources(term),
                       [&](const SelSrc* src) {
                         return src->query || src->unnest ||
                                preplanned_ctes.contains(src->table);
                       }) &&
           rg::all_of(term.SelectList(), [](const NamedExpr& item) {
             return IsCol(item.expression) || IsConst(item.expression);
           });
  };
  Plan root_plan = std::move(folded_plans.front());
  for (size_t j = 1; j < folded_plans.size();) {
    const SetOperationKind op = low_ops[j - 1];
    vector<Plan> children{std::move(root_plan), std::move(folded_plans[j++])};
    const auto& first = children.front()->GetSchema();
    // Flatten all unparenthesized UNION [ALL] siblings into one N-ary set
    // operation (INTERSECT precedence and explicit parentheses were already
    // isolated above) so collation resolution across branches is order-
    // independent. EXCEPT DISTINCT keeps the stricter same-domain guard so a
    // later widening or collation change cannot alter an earlier subtraction.
    const bool distinct_except =
        op == SetOperationKind::kExcept &&
        same_domain(first, children.back()->GetSchema());
    while (
        j < folded_plans.size() && low_ops[j - 1] == op &&
        (op == SetOperationKind::kUnionAll || op == SetOperationKind::kUnion ||
         (distinct_except && same_domain(first, folded_plans[j]->GetSchema()) &&
          fixed_difference_input(j)))) {
      children.push_back(std::move(folded_plans[j++]));
    }
    root_plan = make_shared<SetOperationPlan>(std::move(children), op);
  }
  if (any_may_widen && root_plan) {
    const Schema& rsc = root_plan->GetSchema();
    vector<Column> wcols;
    wcols.reserve(rsc.ColumnCount());
    for (size_t c = 0; c < rsc.ColumnCount(); ++c) {
      Column col = rsc.GetColumn(static_cast<slot_t>(c));
      if (c < col_may_widen.size() && col_may_widen[c] != 0) {
        col.SetType(VT::kNull);
        unified_types[c] = VT::kNull;
      }
      wcols.push_back(std::move(col));
    }
    LambOp alias;
    alias.op = HighOp::kAlias;
    alias.attrs = make_shared<HighSource>();
    alias.schema = Schema(rsc.Name(), std::move(wcols));
    root_plan = BindHighInput(std::move(root_plan), {std::move(alias)},
                              MakeGroupedBinder());
  }

  auto opts =
      MakePipeOpts(POpts::kAutoDop, capture_pipeline_explain_,
                   MakeSubqueryExecutor(&preplanned_ctes), MakeGroupedBinder());
  auto apply_limit = [&] {
    if (select.HasLimit()) {
      opts.post_limit = select.Limit();
    }
    opts.post_offset = select.Offset();
  };
  const auto is_fatal_setop_opt = [](const Status& st) {
    return st.GetCode() == SC::kQueryCanceled ||
           st.GetCode() == SC::kMemoryLimitExceeded ||
           st.GetCode() == SC::kNoSpace;
  };
  OptimizerOptions setop_opt_opts = BuildOptimizerOptions();
  {
    const vector<string> q_phys = CollectReferencedPhysicalTables(select);
    bool has_any_mv = false;
    PopulateMatViewCandidates(ctx, q_phys, &setop_opt_opts, &has_any_mv);
    if (has_any_mv) {
      clear_plan_cache_candidate();
    }
  }
  const auto try_opt_setop_body = [&]() -> StatusOr<bool> {
    if (ordered_concat || (select.HasLimit() && select.Limit() == 0)) {
      return false;
    }
    auto opt_plan =
        TryOptimizeSetOperationPlan(root_plan, {}, ctx, setop_opt_opts);
    if (opt_plan.HasValue() && opt_plan.Value() != nullptr) {
      root_plan = opt_plan.MoveValue();
      return true;
    }
    if (!opt_plan.HasValue() && is_fatal_setop_opt(opt_plan.GetStatus())) {
      return opt_plan.GetStatus();
    }
    return false;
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
      if (term.ordinal_resolved && term.resolved_ordinal >= 1) {
        if (term.resolved_ordinal > resolved_names.size()) {
          return StatusError(SC::kInvalidArgument,
                             "ORDER BY ordinal out of range");
        }
        const size_t idx = term.resolved_ordinal - 1;
        key =
            ReapplyCollation(ColumnValueExp(CN("", resolved_names[idx])), key);
        if (CollationOfExpression(key) == Collation::kNone) {
          key_slot = idx;
        }
      } else if (auto ord = ParseOrderByOrdinal(key)) {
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
    const auto try_opt_setop_with_order = [&]() -> StatusOr<bool> {
      if (ordered_concat || (select.HasLimit() && select.Limit() == 0)) {
        return false;
      }
      if (select.WithTies() && !select.HasLimit()) {
        return false;
      }
      const Schema& sc = root_plan->GetSchema();
      SetOpTailSpec tail;
      tail.order_expressions.reserve(sort_keys.size());
      tail.order_ascending.reserve(sort_keys.size());
      tail.order_nulls_first.reserve(sort_keys.size());
      tail.order_collations.reserve(sort_keys.size());
      for (const KeySpec& ks : sort_keys) {
        if (!ks.expression || ks.expression->Type() != TT::kColumnValue) {
          return false;
        }
        const CN& cn = ks.expression->AsColumnValue().GetColumnName();
        const int off = sc.Offset(cn);
        if (off < 0 || (ks.column_slot.has_value() &&
                        static_cast<size_t>(off) != *ks.column_slot)) {
          return false;
        }
        tail.order_expressions.push_back(ks.expression);
        tail.order_ascending.push_back(ks.ascending);
        tail.order_nulls_first.push_back(ks.nulls_first);
        tail.order_collations.emplace_back(CollationName(
            CollationOfExpression(ks.expression) != Collation::kNone
                ? CollationOfExpression(ks.expression)
                : CollationOfOrdering({ks.expression}, sc)));
      }
      if (select.HasLimit()) {
        tail.limit_count = select.Limit();
      }
      tail.limit_offset = select.Offset();
      tail.with_ties = select.WithTies();
      auto opt_plan =
          TryOptimizeSetOperationPlan(root_plan, tail, ctx, setop_opt_opts);
      if (opt_plan.HasValue() && opt_plan.Value() != nullptr) {
        root_plan = opt_plan.MoveValue();
        return true;
      }
      if (!opt_plan.HasValue() && is_fatal_setop_opt(opt_plan.GetStatus())) {
        return opt_plan.GetStatus();
      }
      return false;
    };
    ASSIGN_OR_RETURN(bool, order_in_memo, try_opt_setop_with_order());
    if (order_in_memo) {
      // Set-op + ORDER BY / LIMIT / WITH TIES planned inside OptimizeLogical.
    } else if (select.WithTies()) {
      ASSIGN_OR_RETURN(bool, body_ok, try_opt_setop_body());
      (void)body_ok;
      const size_t ties_limit = select.HasLimit() ? select.Limit() : kNoLimit;
      root_plan = make_shared<TopNPlan>(std::move(root_plan),
                                        ToTopNKeys(sort_keys), ties_limit,
                                        select.Offset(), /*with_ties=*/true);
    } else if (!ordered_concat) {
      ASSIGN_OR_RETURN(bool, body_ok, try_opt_setop_body());
      (void)body_ok;
      opts.post_sort_keys = std::move(sort_keys);
      apply_limit();
    } else {
      // A disjoint leading key and ordered inputs prove the concatenated
      // order. A normal slice can stop before opening the remaining inputs.
      apply_limit();
    }
  } else if (select.WithTies()) {
    return StatusError(SC::kInvalidArgument,
                       "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  } else {
    bool memo_ok = false;
    if (!ordered_concat && (!select.HasLimit() || select.Limit() > 0)) {
      SetOpTailSpec tail;
      if (select.HasLimit()) {
        tail.limit_count = select.Limit();
      }
      tail.limit_offset = select.Offset();
      auto opt_plan =
          TryOptimizeSetOperationPlan(root_plan, tail, ctx, setop_opt_opts);
      if (opt_plan.HasValue() && opt_plan.Value() != nullptr) {
        root_plan = opt_plan.MoveValue();
        memo_ok = true;
      } else if (!opt_plan.HasValue() &&
                 is_fatal_setop_opt(opt_plan.GetStatus())) {
        return opt_plan.GetStatus();
      }
    }
    if (!memo_ok && (select.HasLimit() || select.Offset() > 0)) {
      apply_limit();
    }
  }

  result_column_names_ = resolved_names;
  result_column_types_ = unified_types;
  result_columns_.clear();
  result_columns_.reserve(schema_width);
  const auto extract_int_literal = [](const Expr& e) -> optional<Value> {
    if (!e) {
      return nullopt;
    }
    if (e->Type() == TT::kConstantValue) {
      const Value& v = AsConst(e);
      if (!v.IsNull() && v.type == VT::kInt64) {
        return v;
      }
      return nullopt;
    }
    if (e->Type() == TT::kUnaryExp &&
        e->AsUnaryExpression().Op() == UO::kMinus) {
      const Expr& ch = e->AsUnaryExpression().Child();
      if (ch && ch->Type() == TT::kConstantValue) {
        const Value& v = AsConst(ch);
        if (!v.IsNull() && v.type == VT::kInt64) {
          if (!v.IsUnsigned() && v.value.int_value >= 0) {
            return Value(-v.value.int_value);
          }
          if (v.IsUnsigned() &&
              static_cast<uint64_t>(v.value.int_value) == (uint64_t{1} << 63)) {
            return Value(std::numeric_limits<int64_t>::min());
          }
        }
      }
    }
    return nullopt;
  };
  vector<uint8_t> branch_direct_select(branch_columns.size(), 0);
  for (size_t i = 0; i < branch_columns.size(); ++i) {
    if (i < terms.size() && terms[i] && !terms[i]->AsStruct() &&
        terms[i]->UnionAll().empty() &&
        terms[i]->SelectList().size() == branch_columns[i].size() &&
        rg::none_of(
            terms[i]->SelectList(),
            [](const NamedExpr& item) {
              return !item.expression || IsStarColumn(item.expression);
            })) {
      branch_direct_select[i] = 1;
    }
  }
  const Schema& root_sc = root_plan->GetSchema();
  for (size_t c = 0; c < schema_width; ++c) {
    Column col =
        (c < root_sc.ColumnCount() &&
         root_sc.GetColumn(static_cast<slot_t>(c)).Type() == unified_types[c])
            ? root_sc.GetColumn(static_cast<slot_t>(c))
                  .Projected(CN("", resolved_names[c]))
            : Column(CN("", resolved_names[c]), unified_types[c]);
    bool saw_int = false;
    bool any_signed = false;
    bool any_unsigned = false;
    bool all_bool = true;
    uint8_t max_signed_bits = 0;
    uint8_t max_unsigned_bits = 0;
    vector<Value> int_literals;
    bool saw_double = false;
    bool all_float32 = true;
    bool saw_non_double = false;
    bool any_bignumeric = false;
    SetCollationResolver coll_resolver;
    const auto fold_int = [&](bool is_unsigned, uint8_t bits, bool is_bool) {
      saw_int = true;
      all_bool = all_bool && is_bool;
      if (is_unsigned) {
        any_unsigned = true;
        max_unsigned_bits = std::max(max_unsigned_bits, bits);
      } else {
        any_signed = true;
        max_signed_bits = std::max(max_signed_bits, bits);
      }
    };
    for (size_t i = 0; i < branch_columns.size(); ++i) {
      const bool has_align =
          i < branch_alignments.size() && !branch_alignments[i].empty();
      const size_t src = has_align ? branch_alignments[i][c] : c;
      if (src >= branch_columns[i].size()) {
        continue;
      }
      const Column& bc = branch_columns[i][src];
      const ValueType btype =
          bc.Type() != VT::kNull
              ? bc.Type()
              : (i < branch_types.size() && src < branch_types[i].size()
                     ? branch_types[i][src]
                     : VT::kNull);
      if (btype == VT::kNull) {
        continue;
      }
      if (unified_types[c] == VT::kDouble && btype != VT::kDouble) {
        saw_non_double = true;
      }
      if (btype != unified_types[c]) {
        continue;
      }
      if (unified_types[c] == VT::kInt64) {
        if (branch_direct_select[i] != 0 && !bc.IsBool()) {
          if (auto lit =
                  extract_int_literal(terms[i]->SelectList()[src].expression)) {
            int_literals.push_back(*lit);
            continue;
          }
        }
        fold_int(bc.IsUnsigned(), bc.IntegerBits(), bc.IsBool());
      } else if (unified_types[c] == VT::kDouble) {
        saw_double = true;
        all_float32 = all_float32 && bc.IsFloat32();
      } else if (unified_types[c] == VT::kNumeric) {
        any_bignumeric = any_bignumeric || bc.GetDeclaredNumericKind() ==
                                               DeclaredNumericKind::kBigNumeric;
      }
      coll_resolver.Add(bc.GetCollation());
    }
    if (unified_types[c] == VT::kVarChar) {
      col.SetCollation(static_cast<uint8_t>(coll_resolver.Resolve()));
    }
    if (unified_types[c] == VT::kInt64 && (saw_int || !int_literals.empty())) {
      const auto apply_int_domain = [&]() {
        col.SetBool(false);
        col.SetUnsigned(false);
        col.SetIntegerBits(64);
        if (all_bool) {
          col.SetBool(true);
        } else if (any_unsigned && !any_signed) {
          col.SetUnsigned(true);
          col.SetIntegerBits(max_unsigned_bits);
        } else if (any_signed && !any_unsigned) {
          col.SetIntegerBits(max_signed_bits);
        } else {
          // Mixed signed and unsigned integers widen to a signed domain
          // (matching SetOperationPlan::GenerateSchema); unsigned width W
          // requires 2*W signed bits (capped at 64).
          const uint8_t widened_unsigned =
              max_unsigned_bits >= 32
                  ? uint8_t{64}
                  : static_cast<uint8_t>(max_unsigned_bits * 2);
          col.SetIntegerBits(std::max(max_signed_bits, widened_unsigned));
        }
      };
      if (!saw_int) {
        for (const Value& lit : int_literals) {
          fold_int(lit.IsUnsigned(), 64, false);
        }
        apply_int_domain();
      } else {
        // GoogleSQL literal coercion: bare integer literals that fit in the
        // typed branches' common integer domain do not widen it (e.g.
        // CAST(10 AS INT32) UNION ALL 20 stays INT32; CAST(10 AS UINT32)
        // UNION ALL 20 stays UINT32). Process unsigned literals before signed
        // ones so the widened domain is independent of branch order.
        apply_int_domain();
        for (const bool want_unsigned : {true, false}) {
          bool widened = false;
          for (const Value& lit : int_literals) {
            if (lit.IsUnsigned() == want_unsigned &&
                (all_bool || !col.IntegerValueFits(lit))) {
              fold_int(lit.IsUnsigned(), 64, false);
              widened = true;
            }
          }
          if (widened) {
            apply_int_domain();
          }
        }
      }
    } else if (unified_types[c] == VT::kDouble) {
      if (saw_double && all_float32 && !saw_non_double) {
        col.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
      } else if (col.IsFloat32()) {
        col.SetDeclaredNumericKind(DeclaredNumericKind::kNone);
      }
    } else if (unified_types[c] == VT::kNumeric && any_bignumeric) {
      col.SetDeclaredNumericKind(DeclaredNumericKind::kBigNumeric);
    }
    result_columns_.push_back(std::move(col));
  }
  if (output) {
    audit_setop_plan(root_plan);
    local_cte_cache_.unsafe |= setop_audit.unsafe;
    local_cte_cache_.search_incomplete |= setop_audit.search_incomplete;
    local_cte_cache_.search_exact_only |= setop_audit.search_exact_only;
    inherited_shared_ctes_ = std::move(preplanned_ctes);
    *output =
        BindHighInput(root_plan, PipelineLowering::BindOutput(root_plan, opts),
                      MakeGroupedBinder());
    if (setop_audit.search_incomplete || setop_audit.search_exact_only) {
      (*output)->MarkSearchIncomplete();
    }
    return Executor{};
  }
  audit_setop_plan(root_plan);
  const bool can_cache_setop =
      may_cache_setop && !plan_cache_fingerprint_.empty() &&
      !dml_fold_applied_ && !setop_audit.unsafe &&
      !setop_audit.search_incomplete &&
      (!setop_audit.search_exact_only || !plan_cache_source_sql_.empty()) &&
      root_plan != nullptr && database_ != nullptr &&
      IsCatalogClean(ctx, *database_) &&
      database_->CatalogInstanceId() == setop_fill_catalog_id &&
      database_->SchemaEpoch() == setop_fill_epoch;
  if (!can_cache_setop) {
    clear_plan_cache_candidate();
  } else {
    opts.on_l1b_triggered = MakeL1bEvictCallback(plan_cache_fingerprint_);
  }
  optional<HighQuery> prepared_setop;
  ASSIGN_OR_RETURN(
      Executor, exec,
      PipelineLowering::LowerToExecutor(
          root_plan, ctx, opts, can_cache_setop ? &prepared_setop : nullptr));
  if (can_cache_setop && prepared_setop &&
      !HighQueryHasUnsafeCacheOp(*prepared_setop) &&
      IsCatalogClean(ctx, *database_) &&
      database_->CatalogInstanceId() == setop_fill_catalog_id &&
      database_->SchemaEpoch() == setop_fill_epoch) {
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    if (AllCtxTablesSnapshotted(ctx, setop_fill_table_set)) {
      auto shape = make_shared<CompiledPlan::SelectShape>();
      if (setop_audit.search_exact_only) {
        shape->bounded_search_sql = plan_cache_source_sql_;
      }
      shape->is_literal_constant = last_query_is_literal_constant_;
      shape->column_names = result_column_names_;
      shape->column_types = result_column_types_;
      shape->columns = result_columns_;
      auto compiled = make_shared<CompiledPlan>();
      compiled->kind = CompiledPlan::Kind::kSelect;
      compiled->database = database_;
      compiled->catalog_instance_id = setop_fill_catalog_id;
      compiled->epoch = setop_fill_epoch;
      compiled->table_stats_epochs = std::move(setop_fill_stats_epochs);
      compiled->opt_bits = CurrentPlanOptToggleBits();
      compiled->parameters = plan_cache_parameters_;
      compiled->program =
          make_shared<const HighQuery>(std::move(*prepared_setop));
      compiled->retained_tables = CollectMapValues(ctx.tables_);
      compiled->retained_stats = CollectMapValues(ctx.stats_);
      compiled->select_shape = std::move(shape);
      const bool allow_global_share =
          inherited_shared_ctes_.empty() && search_step_budget_for_test_ == 0 &&
          !dml_fold_applied_ && allow_snapshot_proof_scans_ &&
          !capture_pipeline_explain_ && !CompliancePrimaryKeyMode() &&
          !setop_audit.search_exact_only;
      StoreCompiledPlanWithPsp(ctx, database_, plan_cache_fingerprint_,
                               setop_fill_catalog_id, setop_fill_epoch,
                               compiled->table_stats_epochs, QueryData{},
                               plan_cache_parameters_, /*enable_psp=*/false,
                               allow_global_share, std::move(compiled));
    }
  }
  const bool root_rows_exact = !opts.apply_post_distinct &&
                               !opts.post_limit.has_value() &&
                               opts.post_offset == 0;
  return WithPlanExplain(std::move(exec), std::move(root_plan), nullptr,
                         nullptr, root_rows_exact);
}

bool IsBoundedExplorationTruncation(const PlanExplainInfo& search) noexcept {
  if (search.truncation_reason.empty() || !search.cumulative_cost.has_value()) {
    return false;
  }
  string_view rem = search.truncation_reason;
  bool saw_any = false;
  while (!rem.empty()) {
    const size_t comma = rem.find(',');
    const string_view tag =
        comma == string_view::npos ? rem : rem.substr(0, comma);
    if (tag == "step_budget_exhausted") {
      if (search.step_budget.value_or(0) == 0 ||
          search.consumed_steps != search.step_budget) {
        return false;
      }
    } else if (tag != "pattern_match_truncated") {
      return false;
    }
    saw_any = true;
    if (comma == string_view::npos) {
      break;
    }
    rem.remove_prefix(comma + 1);
    if (rem.empty()) {
      return false;
    }
  }
  return saw_any;
}

namespace {

enum class SearchReuse { kComplete, kExact, kNever };

SearchReuse SearchReuseFor(const Plan& plan, string_view source_sql) {
  if (!plan) return SearchReuse::kNever;
  // Deterministic logical-exploration caps (rule-step budget and the per-rule
  // nested pattern-match binding cap) limit exploration, not the legality of
  // the selected physical implementation. Preserve their status through
  // wrappers that copy ExplainInfo. Unknown or physical search cutoffs remain
  // ineligible.
  const auto& search = plan->ExplainInfo();
  const bool incomplete =
      plan->SearchIncomplete() || !search.truncation_reason.empty();
  if (!incomplete) return SearchReuse::kComplete;
  const bool bounded =
      !source_sql.empty() && IsBoundedExplorationTruncation(search);
  return bounded && !plan->DependsOnSnapshotProof() ? SearchReuse::kExact
                                                    : SearchReuse::kNever;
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
      agg.GetPartialMode() != PartialAggMode::kNone ||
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
           t == TT::kVarChar || t == TT::kDate || t == TT::kTimestamp ||
           t == TT::kDatetime || t == TT::kTime || t == TT::kInterval ||
           t == TT::kBytes || t == TT::kNumeric;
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
  for (const SelSrc* leaf : LeafSources(select)) {
    const SelSrc& source = *leaf;
    const bool is_derived = (derived_plans != nullptr) &&
                            !source.alias.empty() &&
                            derived_plans->contains(source.alias) &&
                            derived_plans->at(source.alias) != nullptr;
    if (!is_derived && (source.table.empty() || source.query || source.unnest ||
                        source.is_lateral)) {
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
    bool is_using = false;
    sr::ForEachSource(select.Sources(), [&](const SelSrc& src) {
      is_using |= rg::any_of(src.using_columns, [&](const auto& uc) {
        return EqCi(uc, gcol.name);
      });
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
              rg::any_of(LeafSources(select), [&](const SelSrc* s) {
                return EqCi(SourceEffectiveName(*s), col.name) ||
                       EqCi(s->table, col.name);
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

bool ExprContainsOr(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e || e->Type() == TT::kQueryExp) {
    return false;
  }
  if (e->Type() == TT::kBinaryExp && e->AsBinaryExpression().Op() == BO::kOr) {
    return true;
  }
  return rg::any_of(ExpressionChildren(e), ExprContainsOr);
}

// Disjunctive factoring and envelope rules (factor_or_common_and,
// or_varchar_in_envelope, SargSet, and Cascades OR envelopes) require concrete
// literals and skip ParameterSlots (and repeated literals across OR branches
// become distinct slots). Keep grouped and multi-table disjunctive predicates
// unslotted so join keys and branch envelopes still factor out of OR.
bool HasDisjunctivePredicate(const SelStmt& s) {
  bool found = ExprContainsOr(s.WhereClause()) || ExprContainsOr(s.Having());
  sr::ForEachSource(s.Sources(), [&](const SelSrc& src) {
    found = found || ExprContainsOr(src.join_condition);
  });
  return found;
}

}  // namespace

OptimizerOptions SqlEngine::BuildOptimizerOptions() const {
  OptimizerOptions opts = OptimizerOptions::Default();
  opts.query_memory_budget_bytes =
      QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  const size_t configured_dop = PlanMemorySettings::ConfiguredEffectiveDop();
  // Pin 1 when configured for single-threaded execution; otherwise keep 0 so
  // EffectivePlannerDop scales parallelism by work size instead of forcing
  // full configured_dop onto tiny inputs or collapsing to 1 during transient
  // multi-reader contention.
  opts.effective_dop = (configured_dop == 1) ? size_t{1} : size_t{0};
  opts.search_step_budget = search_step_budget_for_test_;
  for (const string& rule : disabled_relational_rules_for_test_) {
    opts.relational_rules.Remove(rule);
  }
  opts.allow_snapshot_proof_scans = allow_snapshot_proof_scans_;
  opts.ce_feedback = ce_feedback_.get();
  return opts;
}

void SqlEngine::PopulateMatViewCandidates(TxnCtx& ctx,
                                          const vector<string>& physical_tables,
                                          OptimizerOptions* opts,
                                          bool* has_any_mv_out) const {
  if (has_any_mv_out != nullptr) {
    *has_any_mv_out = false;
  }
  if (database_ == nullptr || opts == nullptr ||
      !database_->HasAnyMaterializedViews()) {
    return;
  }
  StatusOr<vector<string>> mv_names =
      database_->ListMaterializedViewDefinitions(ctx);
  if (!mv_names.HasValue() || mv_names.Value().empty()) {
    return;
  }
  // Mark before the empty-FROM early return so 0-FROM outer queries with
  // MV-rewritten scalar subqueries never retain a stale plan-cache candidate
  // across NestedPrepareState save/restore.
  if (has_any_mv_out != nullptr) {
    *has_any_mv_out = true;
  }
  if (physical_tables.empty()) {
    return;
  }
  std::unordered_set<string> q_tables;
  for (const string& t : physical_tables) {
    q_tables.insert(AsciiToLower(t));
  }
  auto split_and = [](const Expr& e, vector<Expr>* out) {
    vector<Expr> st;
    if (e) st.push_back(e);
    while (!st.empty()) {
      Expr cur = std::move(st.back());
      st.pop_back();
      if (!cur) continue;
      if (cur->Type() == TT::kBinaryExp &&
          cur->AsBinaryExpression().Op() == BO::kAnd) {
        st.push_back(cur->AsBinaryExpression().Right());
        st.push_back(cur->AsBinaryExpression().Left());
      } else {
        out->push_back(std::move(cur));
      }
    }
  };
  using TableSharedPtr = std::shared_ptr<Table>;
  auto resolve_mv_col =
      [](const CN& raw, const vector<pair<string, TableSharedPtr>>& alias_tbls)
      -> optional<CN> {
    if (raw.name.empty() || raw.name == "*") return nullopt;
    if (!raw.schema.empty()) {
      const string ls = AsciiToLower(raw.schema);
      for (const auto& [al, _] : alias_tbls) {
        if (al == ls) return CN(ls, AsciiToLower(raw.name));
      }
      return nullopt;
    }
    optional<CN> hit;
    for (const auto& [al, tbl] : alias_tbls) {
      if (tbl != nullptr && tbl->GetSchema().Offset(CN("", raw.name)) >= 0) {
        if (hit.has_value()) return nullopt;
        hit = CN(al, AsciiToLower(raw.name));
      }
    }
    return hit;
  };
  auto canonicalize_expr =
      [&](const Expr& expr,
          const vector<pair<string, TableSharedPtr>>& alias_tbls,
          bool* ok) -> Expr {
    auto walk = [&](auto&& self, const Expr& e) -> Expr {
      if (!e || !*ok) return e;
      if (e->Type() == TT::kColumnValue) {
        auto r = resolve_mv_col(e->AsColumnValue().GetColumnName(), alias_tbls);
        if (!r.has_value()) {
          *ok = false;
          return e;
        }
        return ColumnValueExp(*r);
      }
      vector<Expr> kids = ExpressionChildren(e);
      bool changed = false;
      for (Expr& k : kids) {
        Expr nk = self(self, k);
        if (!*ok) return e;
        if (nk != k) {
          k = std::move(nk);
          changed = true;
        }
      }
      return changed ? WithExpressionChildren(e, std::move(kids)) : e;
    };
    return walk(walk, expr);
  };

  for (const string& mv_name : mv_names.Value()) {
    const string mv_low = AsciiToLower(mv_name);
    if (q_tables.contains(mv_low) ||
        ctx.ResolveTempTableName(mv_name).has_value()) {
      continue;
    }
    Database::MaterializedViewMeta meta;
    StatusOr<bool> fresh_or =
        database_->IsMaterializedViewFresh(ctx, mv_name, &meta);
    if (!fresh_or.HasValue() || !fresh_or.Value()) {
      continue;
    }
    std::unordered_map<string, page_id_t> dep_pids;
    bool overlaps = false;
    for (const auto& dep : meta.base_deps) {
      dep_pids.emplace(dep.table_name, dep.first_pid);
      if (q_tables.contains(dep.table_name)) {
        overlaps = true;
      }
    }
    if (!overlaps) {
      continue;
    }
    StatusOr<string> def_or =
        database_->GetMaterializedViewDefinition(ctx, mv_name);
    if (!def_or.HasValue()) {
      continue;
    }
    const auto parsed = GoogleSqlFrontend::Parse(def_or.Value());
    if (!parsed.ok) {
      continue;
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue() || !ast.Value()) {
      continue;
    }
    auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), def_or.Value());
    if (!visited.HasValue() || !visited.Value() ||
        visited.Value()->Type() != ST::kSelect) {
      continue;
    }
    const auto& mv_sel = dynamic_cast<const SelectStatement&>(*visited.Value());
    if (!mv_sel.WithQueries().empty() || !mv_sel.UnionAll().empty() ||
        mv_sel.UnionDistinct() || mv_sel.GetSetOperationTree() != nullptr ||
        mv_sel.Distinct() || mv_sel.HasDistinctOn() ||
        mv_sel.Having() != nullptr || mv_sel.Qualify() != nullptr ||
        !mv_sel.OrderBy().empty() || mv_sel.HasLimit() ||
        mv_sel.Offset() != 0 || mv_sel.WithTies() || mv_sel.IsGroupAll() ||
        mv_sel.IsGroupByAll() || !mv_sel.GroupByOrdinals().empty() ||
        !mv_sel.GroupingSets().empty() || !mv_sel.GroupingSetKeys().empty() ||
        mv_sel.Sources().empty()) {
      continue;
    }
    StatusOr<TableSharedPtr> mv_tbl_or = ctx.GetTable(mv_name);
    if (!mv_tbl_or.HasValue() || mv_tbl_or.Value() == nullptr ||
        mv_tbl_or.Value()->FirstPageId() != meta.self_first_pid) {
      continue;
    }
    const Schema& mv_schema = mv_tbl_or.Value()->GetSchema();
    if (mv_schema.ColumnCount() != mv_sel.SelectList().size()) {
      continue;
    }
    {
      std::unordered_set<string> seen_out_cols;
      bool dup_out = false;
      for (size_t i = 0; i < mv_schema.ColumnCount(); ++i) {
        if (!seen_out_cols
                 .insert(AsciiToLower(mv_schema.GetColumn(i).Name().name))
                 .second) {
          dup_out = true;
          break;
        }
      }
      if (dup_out) {
        continue;
      }
    }
    plan_ir::MatViewCandidate cand;
    cand.mv_name = mv_low;
    cand.mv_schema = mv_schema;
    vector<pair<string, TableSharedPtr>> alias_tbls;
    std::unordered_set<string> seen_aliases;
    vector<Expr> raw_conj;
    bool valid = true;
    for (const SelectSource& ss : mv_sel.Sources()) {
      if (ss.query != nullptr || ss.sample.has_value() ||
          ss.unnest != nullptr || ss.table.empty() ||
          !ss.using_columns.empty() || ss.from_nested_join ||
          !ss.nested_sources.empty() || ss.is_lateral ||
          ss.vector_search.has_value() || !ss.offset_alias.empty() ||
          ctx.ResolveTempTableName(ss.table).has_value() ||
          (ss.join_type != JoinType::kInner &&
           ss.join_type != JoinType::kCross)) {
        valid = false;
        break;
      }
      StatusOr<TableSharedPtr> bt_or = ctx.GetTable(ss.table);
      if (!bt_or.HasValue() || bt_or.Value() == nullptr) {
        valid = false;
        break;
      }
      const string al = AsciiToLower(ss.alias.empty() ? ss.table : ss.alias);
      if (!seen_aliases.insert(al).second) {
        valid = false;
        break;
      }
      const string phys = AsciiToLower(bt_or.Value()->GetSchema().Name());
      const auto dep_it = dep_pids.find(phys);
      if (dep_it == dep_pids.end() ||
          dep_it->second != bt_or.Value()->FirstPageId()) {
        valid = false;
        break;
      }
      cand.base_tables.emplace_back(al, phys);
      alias_tbls.emplace_back(al, bt_or.Value());
      split_and(ss.join_condition, &raw_conj);
    }
    if (!valid) {
      continue;
    }
    auto lookup_mv_col_meta = [&](const CN& canon) -> const Column* {
      for (const auto& [al, tbl] : alias_tbls) {
        if (al != canon.schema || tbl == nullptr) continue;
        const int off = tbl->GetSchema().Offset(CN("", canon.name));
        if (off >= 0 &&
            static_cast<size_t>(off) < tbl->GetSchema().ColumnCount()) {
          return &tbl->GetSchema().GetColumn(static_cast<size_t>(off));
        }
      }
      return nullptr;
    };
    split_and(mv_sel.WhereClause(), &raw_conj);
    for (const Expr& raw_p : raw_conj) {
      const EffectSummary eff = SummarizeEffects(raw_p);
      if (eff.volatility != Volatility::kImmutable || eff.has_query ||
          eff.has_lambda || eff.has_window || eff.has_param_slot ||
          rd::ContainsQuery(raw_p)) {
        valid = false;
        break;
      }
      bool ok = true;
      Expr norm = canonicalize_expr(raw_p, alias_tbls, &ok);
      if (!ok) {
        valid = false;
        break;
      }
      bool is_equi = false;
      if (norm && norm->Type() == TT::kBinaryExp &&
          norm->AsBinaryExpression().Op() == BO::kEquals &&
          norm->AsBinaryExpression().Left() &&
          norm->AsBinaryExpression().Right() &&
          norm->AsBinaryExpression().Left()->Type() == TT::kColumnValue &&
          norm->AsBinaryExpression().Right()->Type() == TT::kColumnValue) {
        const CN& lc =
            norm->AsBinaryExpression().Left()->AsColumnValue().GetColumnName();
        const CN& rc =
            norm->AsBinaryExpression().Right()->AsColumnValue().GetColumnName();
        const Column* lm = lookup_mv_col_meta(lc);
        const Column* rm = lookup_mv_col_meta(rc);
        if (lc != rc && lm != nullptr && rm != nullptr &&
            lm->Type() == rm->Type() && lm->IsUnsigned() == rm->IsUnsigned() &&
            lm->IsBool() == rm->IsBool() &&
            lm->GetCollation() == rm->GetCollation() &&
            lm->GetCollation() == static_cast<uint8_t>(Collation::kNone) &&
            lm->NumericPrecision() == rm->NumericPrecision() &&
            lm->NumericScale() == rm->NumericScale() &&
            lm->Type() != VT::kDouble) {
          is_equi = true;
        }
      }
      if (is_equi) {
        cand.equi_join_preds.push_back(std::move(norm));
      } else {
        cand.residual_preds.push_back(std::move(norm));
      }
    }
    if (!valid) {
      continue;
    }
    // An SPJ view (no GROUP BY, no aggregate) is a bag of base-join rows; its
    // plain column outputs are listed in group_by_cols/group_by_output_cols.
    const bool is_spj =
        mv_sel.GroupBy().empty() && !HasAnySelectAggregate(mv_sel);
    std::unordered_map<string, size_t> gb_key_to_idx;
    for (const Expr& g : mv_sel.GroupBy()) {
      if (!g || g->Type() != TT::kColumnValue) {
        valid = false;
        break;
      }
      auto rc = resolve_mv_col(g->AsColumnValue().GetColumnName(), alias_tbls);
      if (!rc.has_value()) {
        valid = false;
        break;
      }
      const string gkey = rc->schema + "." + rc->name;
      if (!gb_key_to_idx.contains(gkey)) {
        gb_key_to_idx.emplace(gkey, cand.group_by_cols.size());
        cand.group_by_cols.push_back(*rc);
        cand.group_by_output_cols.emplace_back();
      }
    }
    if (!valid) {
      continue;
    }
    bool saw_agg = false;
    for (size_t i = 0; i < mv_sel.SelectList().size(); ++i) {
      const Expr& e = mv_sel.SelectList()[i].expression;
      const string out_col = mv_schema.GetColumn(i).Name().name;
      if (!e) {
        valid = false;
        break;
      }
      const EffectSummary eff = SummarizeEffects(e);
      if (eff.volatility != Volatility::kImmutable || eff.has_query ||
          eff.has_lambda || eff.has_window || eff.has_param_slot ||
          rd::ContainsQuery(e)) {
        valid = false;
        break;
      }
      if (e->Type() == TT::kColumnValue) {
        auto rc =
            resolve_mv_col(e->AsColumnValue().GetColumnName(), alias_tbls);
        if (!rc.has_value()) {
          valid = false;
          break;
        }
        const string ckey = rc->schema + "." + rc->name;
        const auto git = gb_key_to_idx.find(ckey);
        if (git != gb_key_to_idx.end()) {
          cand.group_by_output_cols[git->second] = out_col;
        } else if (is_spj) {
          gb_key_to_idx.emplace(ckey, cand.group_by_cols.size());
          cand.group_by_cols.push_back(*rc);
          cand.group_by_output_cols.push_back(out_col);
        } else {
          valid = false;
          break;
        }
      } else if (is_spj) {
        // A computed SPJ output is simply not exposed to matching.
        continue;
      } else if (e->Type() == TT::kAggregateExp) {
        const auto& a = e->AsAggregateExpression();
        if (a.Distinct() || a.NeedsGroupContext() || a.HasWhereFilter() ||
            a.HasInnerGroupBy() ||
            a.GetPartialMode() != PartialAggMode::kNone || a.IgnoreNulls() ||
            a.RespectNulls() ||
            (a.GetType() != AggregationType::kSum &&
             a.GetType() != AggregationType::kCount &&
             a.GetType() != AggregationType::kMin &&
             a.GetType() != AggregationType::kMax)) {
          valid = false;
          break;
        }
        saw_agg = true;
        const bool is_star =
            a.GetType() == AggregationType::kCount &&
            (!a.Child() ||
             (a.Child()->Type() == TT::kColumnValue &&
              a.Child()->AsColumnValue().GetColumnName().name == "*"));
        Expr arg_norm;
        if (!is_star) {
          bool ok = true;
          arg_norm = canonicalize_expr(a.Child(), alias_tbls, &ok);
          if (!ok || !arg_norm) {
            valid = false;
            break;
          }
        }
        cand.agg_outputs.push_back({.agg_type = a.GetType(),
                                    .is_star = is_star,
                                    .input_expr = std::move(arg_norm),
                                    .output_col = out_col});
      } else {
        valid = false;
        break;
      }
    }
    if (!valid || (!saw_agg && cand.group_by_cols.empty())) {
      continue;
    }
    for (const string& go : cand.group_by_output_cols) {
      if (go.empty()) {
        valid = false;
        break;
      }
    }
    if (!valid) {
      continue;
    }
    cand.is_grouped = !is_spj;
    opts->matview_candidates.push_back(std::move(cand));
  }
}

StatusOr<Executor> SqlEngine::ExecuteGroupedSelect(
    const SelStmt& raw_select, TxnCtx& ctx, const LiftedCtes* lifted,
    const unordered_map<string, Plan>* derived_plans, Plan* derived_plan_out) {
  if (rd::ContainsQuery(raw_select.WhereClause()) ||
      rd::ContainsQuery(raw_select.Having()) ||
      rg::any_of(raw_select.SelectList(), [](const NamedExpr& i) {
        return i.expression && rd::ContainsQuery(i.expression);
      })) {
    plan_cache_exact_only_ = true;
  }
  if (Status group_check =
          ValidateGroupedSelectColumns(raw_select, ctx, lifted, derived_plans);
      !group_check.ok()) {
    last_error_ = group_check.GetMessage();
    return group_check;
  }
  SelStmt work_select = raw_select;
  bool use_group_slots = false;
  if (derived_plan_out == nullptr && !plan_cache_fingerprint_.empty() &&
      !plan_cache_exact_only_ && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && raw_select.WithQueries().empty() &&
      (lifted == nullptr || lifted->recursive.empty()) &&
      (derived_plans == nullptr || derived_plans->empty()) &&
      !raw_select.HasLimit() && raw_select.Offset() == 0 &&
      !raw_select.HasDistinctOn() && !raw_select.ForUpdate() &&
      raw_select.Qualify() == nullptr && !HasSetOps(raw_select) &&
      !raw_select.Sources().empty() && !HasDisjunctivePredicate(raw_select) &&
      IsSimpleGroupedMemoShape(raw_select, raw_select.Sources().size()) &&
      rg::all_of(raw_select.Sources(),
                 [](const SelSrc& s) {
                   return !s.table.empty() && !s.query && !s.unnest &&
                          !s.is_lateral && !s.sample.has_value() &&
                          !s.vector_search.has_value() &&
                          s.nested_sources.empty();
                 }) &&
      rg::all_of(raw_select.GroupByOrdinals(),
                 [](size_t ord) { return ord == 0; }) &&
      rg::all_of(raw_select.OrderBy(), [](const SelStmt::OrderByTerm& t) {
        return !t.ordinal_resolved && t.resolved_ordinal == 0;
      })) {
    SqlLiteralSlots glots{.parameters = &plan_cache_parameters_};
    bool disallow_group_slots = false;
    vector<NamedExpr> new_sel = raw_select.SelectList();
    for (NamedExpr& item : new_sel) {
      const size_t before = glots.cursor;
      item.expression = glots.Apply(item.expression);
      if (glots.cursor != before && item.name.empty()) {
        disallow_group_slots = true;
      }
    }
    vector<SelSrc> new_srcs = raw_select.Sources();
    for (SelSrc& src : new_srcs) {
      src.join_condition = glots.Apply(src.join_condition);
    }
    Expr new_where = glots.Apply(raw_select.WhereClause());
    for (const Expr& g : raw_select.GroupBy()) {
      const size_t before = glots.cursor;
      (void)glots.Apply(g);
      if (glots.cursor != before) {
        disallow_group_slots = true;
      }
    }
    Expr new_having = glots.Apply(raw_select.Having());
    for (const auto& term : raw_select.OrderBy()) {
      const size_t before = glots.cursor;
      (void)glots.Apply(term.expression);
      if (glots.cursor != before) {
        disallow_group_slots = true;
      }
    }
    if (glots.Complete() && !disallow_group_slots) {
      work_select.SetSelectList(std::move(new_sel));
      work_select.SetSources(std::move(new_srcs));
      work_select.SetWhereClause(std::move(new_where));
      if (raw_select.Having() != nullptr) {
        work_select.SetHaving(std::move(new_having));
      }
      use_group_slots = true;
    }
  }
  const SelStmt& select = use_group_slots ? work_select : raw_select;
  QueryData core;
  RecordShadowedCtes(select, inherited_shared_ctes_, lifted, &core);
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
      for (const SelSrc* leaf : LeafSources(select)) {
        const SelSrc& src = *leaf;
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
      for (const SelSrc* leaf : LeafSources(select)) {
        const SelSrc& src = *leaf;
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
    return rg::any_of(LeafSources(select), [&](const SelSrc* src) {
      shared_ptr<Table> holder;
      const Schema* s =
          ResolveSourceSchema(*src, ctx, lifted, derived_plans, &holder);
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
  const bool grouped_pipeline_enabled = !GroupedPipelineDisabled();
  const optional<size_t> finite_limit = FiniteLimit(select);
  const uint64_t core_fill_catalog_id =
      database_ != nullptr ? database_->CatalogInstanceId() : 0;
  const uint64_t core_fill_epoch =
      database_ != nullptr ? database_->SchemaEpoch() : 0;
  const vector<pair<string, uint64_t>> core_fill_stats_epochs =
      database_ != nullptr ? SnapshotTableStatsEpochs(*database_, core, ctx)
                           : vector<pair<string, uint64_t>>{};
  OptimizerOptions core_opt_options = BuildOptimizerOptions();
  {
    vector<string> q_phys;
    q_phys.reserve(core.from_.size());
    for (const string& rel : core.from_) {
      const auto ait = core.aliases_.find(rel);
      q_phys.push_back(ait != core.aliases_.end() ? ait->second : rel);
    }
    bool has_any_mv = false;
    PopulateMatViewCandidates(ctx, q_phys, &core_opt_options, &has_any_mv);
    if (has_any_mv) {
      clear_plan_cache_candidate();
    }
  }
  if (ce_feedback_ != nullptr && database_ != nullptr &&
      !ctx.HasUncommittedStatsUpdate()) {
    for (const auto& [tbl, ep] : core_fill_stats_epochs) {
      SyncTableCeFeedbackEpochs(ce_feedback_.get(), database_, tbl, ep);
    }
  }
  optional<StatusOr<Plan>> cached_core_plan;
  const auto optimize_core_once = [&]() -> const StatusOr<Plan>& {
    if (!cached_core_plan.has_value()) {
      StatusOr<Plan> res = Optimizer::Optimize(core, ctx, core_opt_options);
      if (!res.HasValue()) {
        WarnOnUnexpectedOptimizerFailure(res.GetStatus(),
                                         "Optimizer::Optimize");
      }
      cached_core_plan.emplace(std::move(res));
    }
    return *cached_core_plan;
  };
  auto infer_grouped_cols = [&](const Schema& csc) -> vector<Column> {
    vector<Column> cols;
    cols.reserve(select.SelectList().size());
    for (size_t i = 0; i < select.SelectList().size(); ++i) {
      const string col_name = i < result_column_names_.size()
                                  ? result_column_names_[i]
                                  : ("$col" + to_string(i));
      const Expr& e = select.SelectList()[i].expression;
      Column col(col_name, VT::kNull);
      const Expr* col_src = nullptr;
      bool from_any_value = false;
      if (e && e->Type() == TT::kColumnValue) {
        col_src = &e;
      } else if (e && e->Type() == TT::kAggregateExp &&
                 AsAgg(e).GetType() == AggregationType::kAnyValue &&
                 AsAgg(e).Child() &&
                 AsAgg(e).Child()->Type() == TT::kColumnValue) {
        col_src = &AsAgg(e).Child();
        from_any_value = true;
      }
      if (col_src != nullptr) {
        const CN& cn = AsCol(*col_src);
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
          const Column& src_col = csc.GetColumn(static_cast<slot_t>(off));
          if (from_any_value) {
            // ANY_VALUE over an empty group or filtered aggregate yields NULL;
            // strip NOT NULL, constraints, and DEFAULT while keeping type meta.
            col = src_col.Projected(CN("", col_name));
          } else {
            col = src_col;
            col.Name() = CN("", col_name);
          }
        }
      } else if (e && !IsDynamicFieldType(e)) {
        try {
          const Type rt = e->ResultType(csc);
          switch (rt.GetType()) {
            case TT::kBigInt:
              col.SetType(VT::kInt64);
              if (e->Type() == TT::kAggregateExp &&
                  AsAgg(e).GetPartialMode() == PartialAggMode::kFinal &&
                  AsAgg(e).GetType() == AT::kSum &&
                  AsAgg(e).ArrayElementSqlType() == "UINT64") {
                col.SetUnsigned(true);
              }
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
            case TT::kTimestamp:
              col.SetType(VT::kTimestamp);
              break;
            case TT::kDatetime:
              col.SetType(VT::kDatetime);
              break;
            case TT::kTime:
              col.SetType(VT::kTime);
              break;
            case TT::kInterval:
              col.SetType(VT::kInterval);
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
  optional<HighQuery> prepared_group;
  auto try_build_grouped_pipeline =
      [&](const shared_ptr<const SelStmt>& stmt, const Plan& plan_core,
          const Plan& target_plan) -> StatusOr<Executor> {
    shared_ptr<std::weak_ptr<PipelineExecutor>> pipe_slot;
    function<string()> explain_producer;
    if (capture_pipeline_explain_) {
      pipe_slot = make_shared<std::weak_ptr<PipelineExecutor>>();
      // Snapshot optimizer metadata before lowering. Only operator counters
      // depend on the eventual execution.
      std::ostringstream plan_text;
      plan_text << "  Selected Cascades Core (FROM + WHERE)\n";
      plan_core->Dump(plan_text, 2);
      explain_producer = [pipe_slot, text = std::move(plan_text).str()]() {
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
        oss << text;
        return oss.str();
      };
    }
    ASSIGN_OR_RETURN(
        optional<PipelineGraph>, grouped_graph,
        TryLowerGroupedStatementToPipeline(
            *stmt, plan_core, ctx, std::move(explain_producer),
            substitute_aliases, capture_pipeline_explain_,
            MakeSubqueryExecutor(),
            plan_cache_fingerprint_.empty() ? nullptr : &prepared_group));
    if (!grouped_graph.has_value()) {
      return Executor{};
    }
    Plan explain_plan = target_plan;
    if (explain_plan == nullptr) {
      explain_plan = make_shared<GroupByPlan>(
          plan_core, stmt,
          Schema("", infer_grouped_cols(plan_core->GetSchema())),
          !select.GroupBy().empty(), finite_limit);
      explain_plan->SetExplainInfo(plan_core->ExplainInfo());
    }
    auto exec = make_shared<PipelineExecutor>(&ctx, std::move(*grouped_graph));
    if (pipe_slot) *pipe_slot = exec;
    return WithPlanExplain(std::move(exec), std::move(explain_plan),
                           &result_column_types_, &result_columns_);
  };
  // Qualify unambiguous bare columns inside aggregate arguments before
  // single-memo OptimizeGrouping: register_agg keeps aggregate expressions
  // verbatim, and Stage 1b LookupMemoCol (e.g. simplify_aggregates'
  // having_extremum_bound_pushdown) requires a non-empty relation qualifier.
  const auto qualify_bare_col = [&](const Expr& n) -> Expr {
    if (!IsBareCol(n)) {
      return n;
    }
    const string& name = AsCol(n).name;
    if (name.empty() || name == "*") {
      return n;
    }
    string matched_rel;
    string matched_col;
    size_t matches = 0;
    for (const SelSrc* leaf : LeafSources(select)) {
      const SelSrc& src = *leaf;
      if (src.unnest) {
        return n;
      }
      shared_ptr<Table> holder;
      const Schema* s =
          ResolveSourceSchema(src, ctx, lifted, derived_plans, &holder);
      if (!s) {
        return n;
      }
      for (slot_t ci = 0; ci < s->ColumnCount(); ++ci) {
        const string& cname = s->GetColumn(ci).Name().name;
        if (EqCi(cname, name)) {
          if (++matches > 1) {
            return n;
          }
          matched_rel = SourceEffectiveName(src);
          matched_col = cname;
        }
      }
    }
    if (matches != 1 || matched_rel.empty() ||
        rg::find(core.from_, matched_rel) == core.from_.end()) {
      return n;
    }
    return ColumnValueExp(CN(std::move(matched_rel), std::move(matched_col)));
  };
  const auto qualify_agg_exprs = [&](const Expr& expr) -> Expr {
    if (!expr) {
      return expr;
    }
    return MapExpression(
        expr,
        [](const Expr& n) {
          return n && n->Type() != TT::kQueryExp &&
                 n->Type() != TT::kLambdaExp &&
                 n->Type() != TT::kWindowFunctionExp &&
                 n->Type() != TT::kAggregateExp;
        },
        [&](const Expr& n) -> Expr {
          if (!n || n->Type() != TT::kAggregateExp) {
            return n;
          }
          return MapExpression(
              n,
              [](const Expr& inner) {
                return inner && inner->Type() != TT::kQueryExp &&
                       inner->Type() != TT::kLambdaExp &&
                       inner->Type() != TT::kWindowFunctionExp;
              },
              qualify_bare_col);
        });
  };
  const auto optimize_grouping_single_memo = [&]() -> StatusOr<Plan> {
    vector<NamedExpr> q_select = select.SelectList();
    for (NamedExpr& ne : q_select) {
      ne.expression = qualify_agg_exprs(ne.expression);
    }
    GroupingTailSpec tail = BuildGroupingTailSpec(select);
    tail.having = qualify_agg_exprs(tail.having);
    for (Expr& ord : tail.order_expressions) {
      ord = qualify_agg_exprs(ord);
    }
    return Optimizer::OptimizeGrouping(core, Plan{}, select.GroupBy(), q_select,
                                       ctx, core_opt_options, tail.having,
                                       tail);
  };
  if (derived_plan_out != nullptr) {
    if (IsSimpleGroupedMemoShape(select, core.from_.size()) &&
        select.WithQueries().empty()) {
      if (auto grouped = optimize_grouping_single_memo();
          grouped.HasValue() && grouped.Value() != nullptr) {
        *derived_plan_out = grouped.Value();
        const Schema& gsc = (*derived_plan_out)->GetSchema();
        result_columns_.clear();
        result_columns_.reserve(gsc.ColumnCount());
        for (slot_t i = 0; i < gsc.ColumnCount(); ++i) {
          Column col = gsc.GetColumn(i);
          if (i < result_column_names_.size() &&
              !result_column_names_[i].empty()) {
            col.Name() = CN("", result_column_names_[i]);
          }
          result_columns_.push_back(std::move(col));
        }
        result_column_types_ = SchemaColumnTypes(Schema("", result_columns_));
        return Executor{};
      }
    }
    const StatusOr<Plan>& core_plan_or = optimize_core_once();
    if (!core_plan_or.HasValue() || !core_plan_or.Value()) {
      return Status::kNotImplemented;
    }
    const Plan& core_plan = core_plan_or.Value();
    auto group = BindGroupedTail(select, core_plan, ctx, MakeSubqueryExecutor(),
                                 substitute_aliases);
    if (!group) return Status::kNotImplemented;
    result_columns_ = infer_grouped_cols(core_plan->GetSchema());
    LambOp alias;
    alias.op = HighOp::kAlias;
    alias.attrs = make_shared<HighSource>();
    alias.schema = Schema("", result_columns_);
    result_column_types_ = SchemaColumnTypes(alias.schema);
    group->push_back(std::move(alias));
    *derived_plan_out =
        BindHighInput(core_plan, std::move(*group), MakeGroupedBinder());
    if (PlanHasIncompleteSearch(core_plan)) {
      (*derived_plan_out)->MarkSearchIncomplete();
    }
    return Executor{};
  }
  const auto remember_group = [&](const Plan& plan,
                                  bool from_single_memo) -> CompiledPlanPtr {
    const auto reuse = SearchReuseFor(plan, plan_cache_source_sql_);
    const auto has_post_core_subquery = [&](const SelStmt& s) {
      return rg::any_of(s.SelectList(),
                        [](const NamedExpr& item) {
                          return ContainsQueryExpression(item.expression);
                        }) ||
             ContainsQueryExpression(s.Having()) ||
             ContainsQueryExpression(s.Qualify()) ||
             rg::any_of(s.OrderBy(), [](const SelStmt::OrderByTerm& term) {
               return ContainsQueryExpression(term.expression);
             });
    };
    const bool use_cte_snap = local_cte_cache_.active;
    PlanCacheAuditResult group_audit;
    if (use_cte_snap && plan != nullptr) {
      AuditPlanForCache(plan, &group_audit);
    }
    const bool bounded_cte =
        use_cte_snap &&
        (local_cte_cache_.search_exact_only || group_audit.search_exact_only);
    const bool cte_ok =
        (inherited_shared_ctes_.empty() ||
         (use_cte_snap && !local_cte_cache_.has_outer_inherited)) &&
        (!use_cte_snap ||
         (!local_cte_cache_.unsafe && !local_cte_cache_.search_incomplete &&
          !group_audit.unsafe && !group_audit.search_incomplete &&
          (!bounded_cte || !plan_cache_source_sql_.empty())));
    const bool allow_group_param = from_single_memo && use_group_slots &&
                                   !plan_cache_exact_only_ && !use_cte_snap &&
                                   reuse == SearchReuse::kComplete;
    if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
        allow_snapshot_proof_scans_ && database_ != nullptr &&
        IsCatalogClean(ctx, *database_) && !HasSessionLocalDefinitions() &&
        cte_ok && core.lifted_ctes_.recursive.empty() && !select.ForUpdate() &&
        ((select.WithQueries().empty() && !use_cte_snap) ||
         !has_post_core_subquery(select)) &&
        plan != nullptr && !capture_pipeline_explain_ &&
        reuse != SearchReuse::kNever && !plan->OrderIsMeasured() &&
        !plan->DependsOnClusteredOrder() && !plan->DependsOnSnapshotProof() &&
        (use_group_slots || !plan->ContainsParameterSlots()) &&
        prepared_group &&
        (!use_cte_snap || !HighQueryHasUnsafeCacheOp(*prepared_group))) {
      const uint64_t eff_catalog_id =
          use_cte_snap ? local_cte_cache_.catalog_id : core_fill_catalog_id;
      const uint64_t eff_epoch =
          use_cte_snap ? local_cte_cache_.schema_epoch : core_fill_epoch;
      const auto& eff_stats_epochs = use_cte_snap
                                         ? local_cte_cache_.table_stats_epochs
                                         : core_fill_stats_epochs;
      if (use_cte_snap &&
          (database_->CatalogInstanceId() != eff_catalog_id ||
           database_->SchemaEpoch() != eff_epoch ||
           !AllCtxTablesSnapshotted(ctx, local_cte_cache_.table_set))) {
        return nullptr;
      }
      vector<Expr> installed_slots;
      if (allow_group_param) {
        installed_slots = InstallPlanSlots(plan, plan_cache_parameters_);
        if (!installed_slots.empty() &&
            HighQueryHasBakedParameterHints(*prepared_group)) {
          installed_slots.clear();
        }
      }
      auto shape = make_shared<CompiledPlan::SelectShape>();
      if (reuse == SearchReuse::kExact || bounded_cte) {
        shape->bounded_search_sql = plan_cache_source_sql_;
      }
      shape->is_literal_constant = last_query_is_literal_constant_;
      shape->column_names = result_column_names_;
      shape->column_types = result_column_types_;
      shape->columns = result_columns_;
      auto compiled = make_shared<CompiledPlan>();
      compiled->kind = CompiledPlan::Kind::kGroupedSelect;
      compiled->database = database_;
      compiled->catalog_instance_id = eff_catalog_id;
      compiled->epoch = eff_epoch;
      compiled->table_stats_epochs = eff_stats_epochs;
      compiled->opt_bits = CurrentPlanOptToggleBits();
      compiled->parameters = plan_cache_parameters_;
      compiled->parameter_slots = std::move(installed_slots);
      if (!compiled->parameter_slots.empty()) {
        prepared_group->program.DiscardStatementHints();
      }
      // Literal-free statements do not necessarily have a SQL template.
      // Audit every expression before allowing exact replay in this
      // session.
      const auto safe_item = [](const auto& item) {
        return IsImmutableReadExpr(item.expression);
      };
      compiled->immutable_exact_read =
          !use_cte_snap && reuse == SearchReuse::kComplete &&
          compiled->parameters.empty() && IsStrictFlat(select) &&
          select.Sources().size() == 1 && !select.Sources()[0].query &&
          !select.Sources()[0].sample && !select.Sources()[0].unnest &&
          !select.Sources()[0].join_condition &&
          IsImmutableReadExpr(select.WhereClause()) &&
          rg::all_of(select.GroupBy(), IsImmutableReadExpr) &&
          rg::all_of(select.SelectList(), safe_item) &&
          rg::all_of(select.OrderBy(), safe_item);
      compiled->program =
          make_shared<const HighQuery>(std::move(*prepared_group));
      compiled->retained_tables = CollectMapValues(ctx.tables_);
      compiled->retained_stats = CollectMapValues(ctx.stats_);
      compiled->select_shape = std::move(shape);
      const bool allow_global_share =
          !use_cte_snap && inherited_shared_ctes_.empty() &&
          search_step_budget_for_test_ == 0 && !dml_fold_applied_ &&
          allow_snapshot_proof_scans_ && !capture_pipeline_explain_ &&
          !CompliancePrimaryKeyMode() && reuse == SearchReuse::kComplete &&
          !bounded_cte;
      StoreCompiledPlanWithPsp(ctx, database_, plan_cache_fingerprint_,
                               eff_catalog_id, eff_epoch, eff_stats_epochs,
                               core, plan_cache_parameters_, allow_group_param,
                               allow_global_share, compiled);
      return compiled;
    }
    return nullptr;
  };
  const auto lower_memo_group = [&](const Plan& plan) -> StatusOr<Executor> {
    ASSIGN_OR_RETURN(
        Executor, exec,
        LowerAndWrap(
            plan, ctx, capture_pipeline_explain_, MakeSubqueryExecutor(),
            &result_column_types_, &result_columns_, {},
            plan_cache_fingerprint_.empty() ? nullptr : &prepared_group,
            plan_cache_fingerprint_.empty()
                ? function<void()>{}
                : MakeL1bEvictCallback(plan_cache_fingerprint_)));
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    if (CompiledPlanPtr stored =
            remember_group(plan, /*from_single_memo=*/true);
        stored != nullptr && !stored->parameter_slots.empty()) {
      exec = RetainCompiledPlan(std::move(exec), stored);
    }
    return exec;
  };
  // Phase 10.1a/10.1b: plan single-table and multi-table grouped queries
  // (including global aggregates, expression keys, HAVING, ORDER BY,
  // LIMIT/OFFSET, DISTINCT, and TABLESAMPLE) directly in ONE Cascades Memo
  // without double optimizing the core first.
  if (IsSimpleGroupedMemoShape(select, core.from_.size()) &&
      select.WithQueries().empty()) {
    auto grouped = optimize_grouping_single_memo();
    if (grouped.HasValue()) {
      return lower_memo_group(grouped.Value());
    }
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
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        (void)remember_group(pipe_core.Value(), /*from_single_memo=*/false);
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
    const GroupingTailSpec tail = BuildGroupingTailSpec(select);
    auto grouped = Optimizer::OptimizeGrouping(
        core, core_plan, select.GroupBy(), select.SelectList(), ctx,
        core_opt_options, select.Having(), tail);
    if (!grouped.HasValue()) {
      WarnOnUnexpectedOptimizerFailure(grouped.GetStatus(),
                                       "Optimizer::OptimizeGrouping");
    } else {
      return lower_memo_group(grouped.Value());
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
  if (sr::IsNonParamConstant(e)) {
    return true;
  }
  return e->Type() == TT::kArrayExp &&
         rg::all_of(ExpressionChildren(e), sr::IsNonParamConstant);
}

// Mirrors UnnestValueToRelation for constant-folded arrays; empty otherwise.
Schema InferUnnestOutputSchema(const SelSrc& source, TxnCtx& ctx) {
  constexpr size_t kMaxStaticUnnestInferElements = 4096;
  if (!source.unnest || !StaticallyConstantArray(source.unnest)) {
    return {"", {}};
  }
  if (source.unnest->Type() == TT::kArrayExp &&
      ExpressionChildren(source.unnest).size() >
          kMaxStaticUnnestInferElements) {
    return {"", {}};
  }
  auto evaluated =
      rd::TryEvaluate(source.unnest, rd::Scope{}, nullptr, ctx, {});
  if (!evaluated.HasValue() || !evaluated.Value().IsArray()) {
    return {"", {}};
  }
  const auto& elems = evaluated.Value().ArrayElements();
  if (elems.size() > kMaxStaticUnnestInferElements) {
    return {"", {}};
  }
  Value sample_arr = evaluated.Value();
  if (elems.size() > 1) {
    Value chosen = elems.front();
    for (const Value& elem : elems) {
      if (!elem.IsNull()) {
        chosen = elem;
        break;
      }
    }
    sample_arr = Value::Array({std::move(chosen)},
                              evaluated.Value().ArrayElementSqlType());
  }
  const string rel_name = source.alias.empty() ? "unnest" : source.alias;
  SelSrc shape;
  shape.alias = rel_name;
  shape.offset_alias = source.offset_alias;
  const auto rel = rd::UnnestValueToRelation(shape, sample_arr);
  vector<Column> cols;
  cols.reserve(rel.schema.ColumnCount());
  for (size_t i = 0; i < rel.schema.ColumnCount(); ++i) {
    cols.emplace_back(CN(rel_name, rel.schema.GetColumn(i).Name().name),
                      rel.schema.GetColumn(i).Type());
  }
  return {rel_name, std::move(cols)};
}

string DependentSourceName(const SelSrc& src) {
  if (!src.alias.empty()) {
    return src.alias;
  }
  return src.unnest ? "unnest" : "subquery";
}

bool IsUnnamedUnnest(const SelSrc& src) {
  return src.unnest && EqCi(DependentSourceName(src), "unnest");
}

// `*` over an UNNEST of structs reads the fields through the element, which
// only an UNNEST with an alias keeps.
void NameStructUnnest(SelSrc* src, size_t id) {
  src->alias = "$unnest" + to_string(id);
}

// Columns of an UNNEST or LATERAL source, qualified by its relation name.
Schema DependentSourceSchema(const SelSrc& src, TxnCtx& ctx) {
  const string rel = DependentSourceName(src);
  if (!src.unnest) {
    return MakeQualifiedNullSchema(rel, src.query->SelectList());
  }
  Schema shape = InferUnnestOutputSchema(src, ctx);
  if (shape.ColumnCount() > 0) {
    return shape;
  }
  vector<Column> cols{Column(CN(rel, rel), VT::kNull)};
  if (!src.offset_alias.empty()) {
    cols.emplace_back(CN(rel, src.offset_alias), VT::kInt64);
  }
  return {rel, std::move(cols)};
}

void CollectUnnamedUnnestShadowCols(const SelSrc& s, TxnCtx& ctx,
                                    unordered_set<string>* cols) {
  const Schema inferred = InferUnnestOutputSchema(s, ctx);
  for (size_t i = 0; i < inferred.ColumnCount(); ++i) {
    const string& name = inferred.GetColumn(i).Name().name;
    if (!name.empty()) {
      cols->insert(AsciiToLower(name));
    }
  }
}

struct UnnestTypeEnv {
  TxnCtx* ctx{nullptr};
  const unordered_map<string, Plan>* inherited_ctes{nullptr};
  const unordered_map<string, Plan>* derived_plans{nullptr};
  const vector<pair<string, const SelStmt*>>* source_queries{nullptr};
};

const Column* DescendStructColumn(const Column* base, string_view path) {
  const Column* cur = base;
  while (cur != nullptr && !path.empty()) {
    if (cur->Type() != VT::kStruct || !cur->HasNestedType()) {
      return nullptr;
    }
    const size_t dot = path.find('.');
    const string_view seg = dot == kNpos ? path : path.substr(0, dot);
    const Column* match = nullptr;
    for (const Column& field : cur->NestedColumns()) {
      if (!EqCi(field.Name().name, seg)) {
        continue;
      }
      if (match != nullptr) {
        return nullptr;
      }
      match = &field;
    }
    cur = match;
    if (dot == kNpos) {
      break;
    }
    path.remove_prefix(dot + 1);
  }
  return cur;
}

// Declared column metadata for `expr` when it names a column of `inputs`
// (including dot-separated struct field paths such as `tn.s.items` or
// `s.items`), a captured outer ParameterSlot with nested type, or a field
// extraction from one; nullptr otherwise.
const Column* DeclaredColumnOf(  // NOLINT(misc-no-recursion)
    const Expr& expr, std::span<const Schema> inputs) {
  if (!expr) {
    return nullptr;
  }
  if (const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get())) {
    if (tls_capture_columns == nullptr) {
      return nullptr;
    }
    const auto it = tls_capture_columns->find(slot->Index());
    return it != tls_capture_columns->end() ? &it->second : nullptr;
  }
  if (IsCol(expr)) {
    const CN& array = AsCol(expr);
    const auto find_unique = [&](string_view schema,
                                 string_view name) -> const Column* {
      const Column* column = nullptr;
      for (const Schema& input : inputs) {
        for (size_t i = 0; i < input.ColumnCount(); ++i) {
          const Column& candidate = input.GetColumn(i);
          const CN& cname = candidate.Name();
          if (!EqCi(cname.name, name) ||
              (!schema.empty() && !EqCi(cname.schema, schema) &&
               !EqCi(input.Name(), schema))) {
            continue;
          }
          if (column != nullptr) {
            return nullptr;
          }
          column = &candidate;
        }
      }
      return column;
    };
    if (const Column* exact = find_unique(array.schema, array.name)) {
      return exact;
    }
    if (const size_t dot = array.name.find('.'); dot != string::npos) {
      const string_view head = string_view(array.name).substr(0, dot);
      const string_view tail = string_view(array.name).substr(dot + 1);
      if (const Column* base = find_unique(array.schema, head)) {
        if (const Column* nested = DescendStructColumn(base, tail)) {
          return nested;
        }
      }
    }
    if (!array.schema.empty()) {
      const bool schema_is_relation =
          rg::any_of(inputs, [&](const Schema& input) {
            if (EqCi(input.Name(), array.schema)) {
              return true;
            }
            for (size_t i = 0; i < input.ColumnCount(); ++i) {
              if (EqCi(input.GetColumn(i).Name().schema, array.schema)) {
                return true;
              }
            }
            return false;
          });
      if (!schema_is_relation) {
        if (const Column* base = find_unique("", array.schema)) {
          return DescendStructColumn(base, array.name);
        }
      }
    }
    return nullptr;
  }
  if (IsFn(expr)) {
    const auto& fn = AsFn(expr);
    if ((fn.FuncName() == "get_field" || fn.FuncName() == "__get_field_safe") &&
        fn.Args().size() == 2 && sr::IsNonParamConstant(fn.Args()[1])) {
      const Value& key = AsConst(fn.Args()[1]);
      if (key.type != VT::kVarChar) {
        return nullptr;
      }
      return DescendStructColumn(DeclaredColumnOf(fn.Args()[0], inputs),
                                 key.value.varchar_value);
    }
  }
  return nullptr;
}

bool IsNullOrEmptyArrayExpr(const Expr& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return true;
  }
  if (sr::IsNonParamConstant(expr)) {
    const Value& v = AsConst(expr);
    if (v.IsNull()) {
      return true;
    }
    return v.IsArray() && v.ArrayElements().empty() &&
           !AsciiToUpper(v.ArrayElementSqlType()).starts_with("STRUCT<");
  }
  if (expr->Type() == TT::kArrayExp) {
    const auto& arr = expr->AsArrayExpression();
    return arr.Elements().empty() &&
           !AsciiToUpper(arr.ElementSqlType()).starts_with("STRUCT<");
  }
  if (expr->Type() == TT::kCastExp) {
    const auto& cast = expr->AsCastExpression();
    return !AsciiToUpper(cast.TargetTypeName()).starts_with("ARRAY<STRUCT<") &&
           IsNullOrEmptyArrayExpr(cast.Child());
  }
  return false;
}

bool MergeDeclaredFields(vector<Column>* found, vector<Column> fields) {
  if (fields.empty() || rg::any_of(fields, [](const Column& f) {
        return f.Name().name.empty();
      })) {
    return false;
  }
  if (found->empty()) {
    *found = std::move(fields);
    return true;
  }
  if (found->size() != fields.size()) {
    return false;
  }
  for (size_t i = 0; i < found->size(); ++i) {
    if (!EqCi((*found)[i].Name().name, fields[i].Name().name)) {
      return false;
    }
    if ((*found)[i].Type() == VT::kNull) {
      (*found)[i].SetType(fields[i].Type());
    } else if (fields[i].Type() != VT::kNull &&
               (*found)[i].Type() != fields[i].Type()) {
      return false;
    }
  }
  return true;
}

vector<Column> ParseStructSqlTypeFields(string_view struct_sql_type) {
  if (!AsciiToUpper(string(struct_sql_type)).starts_with("STRUCT<")) {
    return {};
  }
  if (auto parsed = Column::OfRuntimeSqlTypeName(struct_sql_type);
      parsed.has_value() && parsed->Type() == VT::kStruct &&
      parsed->HasNestedType()) {
    vector<Column> fields = parsed->NestedColumns();
    if (rg::none_of(fields,
                    [](const Column& f) { return f.Name().name.empty(); })) {
      return fields;
    }
    return {};
  }
  SelSrc tmp;
  tmp.alias = "$infer";
  const auto rel =
      rd::UnnestValueToRelation(tmp, Value::Array({}, string(struct_sql_type)));
  if (rel.schema.ColumnCount() <= 1) {
    return {};
  }
  vector<Column> fields;
  fields.reserve(rel.schema.ColumnCount() - 1);
  for (size_t i = 0; i + 1 < rel.schema.ColumnCount(); ++i) {
    const Column& c = rel.schema.GetColumn(i);
    if (c.Name().name.empty()) {
      return {};
    }
    fields.push_back(c);
  }
  return fields;
}

vector<Column> StructFieldsFromValue(  // NOLINT(misc-no-recursion)
    const Value& val, int depth = 0) {
  if (val.IsNull() || val.type != VT::kStruct || depth > 16) {
    return {};
  }
  const auto& sfields = val.StructFields();
  if (sfields.empty()) {
    return {};
  }
  vector<Column> fields;
  fields.reserve(sfields.size());
  for (const auto& [fname, fval] : sfields) {
    if (fname.empty()) {
      return {};
    }
    Column fcol(CN("", fname), fval.type);
    if (fval.type == VT::kInt64) {
      fcol.SetUnsigned(fval.IsUnsigned());
    } else if (fval.type == VT::kVarChar && fval.Collation() != 0) {
      fcol.SetCollation(fval.Collation());
    } else if (fval.type == VT::kStruct) {
      if (vector<Column> nested = StructFieldsFromValue(fval, depth + 1);
          !nested.empty()) {
        (void)fcol.SetNestedColumns(std::move(nested));
      }
    }
    fields.push_back(std::move(fcol));
  }
  return fields;
}

const PlanBase* FindNamedPlan(const UnnestTypeEnv& env, string_view name) {
  const auto lookup =
      [&](const unordered_map<string, Plan>* map) -> const PlanBase* {
    if (map == nullptr) {
      return nullptr;
    }
    for (const auto& [k, p] : *map) {
      if (p && EqCi(k, name)) {
        return p.get();
      }
    }
    return nullptr;
  };
  if (const PlanBase* p = lookup(env.derived_plans)) {
    return p;
  }
  return lookup(env.inherited_ctes);
}

pair<Expr, Schema> ResolvePlanColumnExpr(const PlanBase* plan,
                                         string_view col_name) {
  const PlanBase* cur = plan;
  for (int depth = 0; cur != nullptr && depth < 16; ++depth) {
    switch (cur->NodeKind()) {
      case PlanKind::kRelationRename:
        cur = static_cast<const RelationRenamePlan*>(cur)->GetSource().get();
        continue;
      case PlanKind::kProjection: {
        const auto* proj = static_cast<const ProjectionPlan*>(cur);
        const auto& cols = proj->Columns();
        const Schema& sc = proj->GetSchema();
        const Schema child_sc =
            proj->GetSource() ? proj->GetSource()->GetSchema() : Schema("", {});
        for (size_t i = 0; i < cols.size(); ++i) {
          const string out_name = i < sc.ColumnCount()
                                      ? sc.GetColumn(i).Name().name
                                      : sr::ExplicitOrColumnOutputName(cols[i]);
          if (EqCi(out_name, col_name)) {
            return {cols[i].expression, child_sc};
          }
        }
        return {{}, Schema("", {})};
      }
      case PlanKind::kGroupBy: {
        const auto* gb = static_cast<const GroupByPlan*>(cur);
        const auto& st = gb->Statement();
        const Schema& sc = gb->GetSchema();
        const Schema child_sc =
            gb->Child() ? gb->Child()->GetSchema() : Schema("", {});
        if (!st) {
          return {{}, Schema("", {})};
        }
        for (size_t i = 0; i < st->SelectList().size(); ++i) {
          const string out_name =
              i < sc.ColumnCount()
                  ? sc.GetColumn(i).Name().name
                  : sr::ExplicitOrColumnOutputName(st->SelectList()[i]);
          if (EqCi(out_name, col_name)) {
            return {st->SelectList()[i].expression, child_sc};
          }
        }
        return {{}, Schema("", {})};
      }
      case PlanKind::kAggregation: {
        const auto* agg = static_cast<const AggregationPlan*>(cur);
        const Schema child_sc =
            agg->Child() ? agg->Child()->GetSchema() : Schema("", {});
        for (const auto& item : agg->GroupKeys()) {
          if (EqCi(sr::ExplicitOrColumnOutputName(item), col_name)) {
            return {item.expression, child_sc};
          }
        }
        for (const auto& item : agg->Aggregates()) {
          if (EqCi(sr::ExplicitOrColumnOutputName(item), col_name)) {
            return {item.expression, child_sc};
          }
        }
        return {{}, Schema("", {})};
      }
      case PlanKind::kLimit:
      case PlanKind::kSort:
      case PlanKind::kTopN:
      case PlanKind::kDistinct:
      case PlanKind::kSelection: {
        const auto kids = cur->PlanChildren();
        cur = kids.size() == 1 ? kids.front() : nullptr;
        continue;
      }
      default:
        return {{}, Schema("", {})};
    }
  }
  return {{}, Schema("", {})};
}

vector<Column> DeclaredStructFieldsOfExpr(  // NOLINT(misc-no-recursion)
    const Expr& expr, std::span<const Schema> inputs, const UnnestTypeEnv& env,
    int depth = 0) {
  if (!expr || depth > 16) {
    return {};
  }
  if (sr::IsNonParamConstant(expr)) {
    return StructFieldsFromValue(AsConst(expr));
  }
  if (expr->Type() == TT::kCastExp) {
    const string target =
        AsciiToUpper(expr->AsCastExpression().TargetTypeName());
    if (target.starts_with("STRUCT<")) {
      return ParseStructSqlTypeFields(target);
    }
    if (target == "STRUCT") {
      return DeclaredStructFieldsOfExpr(expr->AsCastExpression().Child(),
                                        inputs, env, depth + 1);
    }
    return {};
  }
  if (expr->Type() == TT::kCaseExp) {
    const auto& ce = expr->AsCaseExpression();
    vector<Column> found;
    const auto check = [&](const Expr& b) {
      if (!b || (sr::IsNonParamConstant(b) && AsConst(b).IsNull())) {
        return true;
      }
      return MergeDeclaredFields(
          &found, DeclaredStructFieldsOfExpr(b, inputs, env, depth + 1));
    };
    for (const auto& [_, res] : ce.when_clauses_) {
      if (!check(res)) {
        return {};
      }
    }
    return check(ce.else_clause_) ? found : vector<Column>{};
  }
  if (IsFn(expr)) {
    const auto& fn = AsFn(expr);
    const string& name = fn.FuncName();
    if (name == "__struct_json__") {
      const auto& args = fn.Args();
      size_t stride = 0;
      if (!args.empty() && args.size() % 3 == 0) {
        stride = 3;
        for (size_t i = 2; i < args.size(); i += 3) {
          if (!sr::IsNonParamConstant(args[i]) ||
              AsConst(args[i]).type != VT::kInt64) {
            stride = 0;
            break;
          }
        }
      }
      if (stride == 0 && !args.empty() && args.size() % 2 == 0) {
        stride = 2;
      }
      if (stride == 0) {
        return {};
      }
      vector<Column> fields;
      fields.reserve(args.size() / stride);
      for (size_t i = 0; i < args.size(); i += stride) {
        if (!sr::IsNonParamConstant(args[i]) ||
            AsConst(args[i]).type != VT::kVarChar ||
            AsConst(args[i]).value.varchar_value.empty()) {
          return {};
        }
        const string fname(AsConst(args[i]).value.varchar_value);
        const Expr& val = args[i + 1];
        if (sr::IsNonParamConstant(val)) {
          const Value& cv = AsConst(val);
          Column fcol(CN("", fname), cv.type);
          if (cv.type == VT::kInt64) {
            fcol.SetUnsigned(cv.IsUnsigned());
          } else if (cv.type == VT::kVarChar && cv.Collation() != 0) {
            fcol.SetCollation(cv.Collation());
          } else if (cv.type == VT::kStruct) {
            if (vector<Column> nested = StructFieldsFromValue(cv);
                !nested.empty()) {
              (void)fcol.SetNestedColumns(std::move(nested));
            }
          }
          fields.push_back(std::move(fcol));
          continue;
        }
        if (const Column* col = DeclaredColumnOf(val, inputs)) {
          fields.push_back(col->Projected(CN("", fname)));
          continue;
        }
        if (vector<Column> nested =
                DeclaredStructFieldsOfExpr(val, inputs, env, depth + 1);
            !nested.empty()) {
          Column fcol(CN("", fname), VT::kStruct);
          (void)fcol.SetNestedColumns(std::move(nested));
          fields.push_back(std::move(fcol));
          continue;
        }
        if (val && val->Type() == TT::kCastExp) {
          fields.emplace_back(fname, val->AsCastExpression().TargetValueType());
          continue;
        }
        VT ftype = VT::kNull;
        if (val && !IsDynamicFieldType(val)) {
          vector<Column> in_cols;
          for (const Schema& sc : inputs) {
            for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
              in_cols.push_back(sc.GetColumn(ci));
            }
          }
          try {
            ftype = TypeTagToValueType(
                val->ResultType(Schema("", std::move(in_cols))).GetType());
          } catch (const std::exception&) {
          }
        }
        fields.emplace_back(fname, ftype);
      }
      return fields;
    }
    const auto merge_args = [&](size_t begin, size_t end) {
      vector<Column> found;
      for (size_t i = begin; i < end; ++i) {
        const Expr& b = fn.Args()[i];
        if (!b || (sr::IsNonParamConstant(b) && AsConst(b).IsNull())) {
          continue;
        }
        if (!MergeDeclaredFields(&found, DeclaredStructFieldsOfExpr(
                                             b, inputs, env, depth + 1))) {
          return vector<Column>{};
        }
      }
      return found;
    };
    if (EqCi(name, "if") && fn.Args().size() == 3) {
      return merge_args(1, 3);
    }
    if ((EqCi(name, "ifnull") || EqCi(name, "iferror")) &&
        fn.Args().size() == 2) {
      return merge_args(0, 2);
    }
    if (EqCi(name, "coalesce") && !fn.Args().empty()) {
      return merge_args(0, fn.Args().size());
    }
    if ((EqCi(name, "nullif") && fn.Args().size() == 2) ||
        (EqCi(name, "nulliferror") && fn.Args().size() == 1) ||
        (EqCi(name, "array_reverse") && fn.Args().size() == 1) ||
        (EqCi(name, "array_slice") && fn.Args().size() >= 2)) {
      return merge_args(0, 1);
    }
  }
  if (const Column* col = DeclaredColumnOf(expr, inputs)) {
    if (col->Type() == VT::kStruct && col->HasNestedType()) {
      vector<Column> fields = col->NestedColumns();
      if (rg::none_of(fields,
                      [](const Column& f) { return f.Name().name.empty(); })) {
        return fields;
      }
    }
  }
  return {};
}

// Declared columns of the STRUCT elements of `unnest` (a column of `inputs`,
// dotted struct path, captured outer ParameterSlot, struct field extraction,
// conditional over matching branches ignoring NULL / empty `[]`, constant or
// constructor `ARRAY<STRUCT>`, `ARRAY_AGG(STRUCT(...))`, scalar or `ARRAY`
// subquery, or derived/CTE plan column); empty unless every field has a name.
vector<Column> DeclaredElementFields(  // NOLINT(misc-no-recursion)
    const Expr& unnest, std::span<const Schema> inputs,
    const UnnestTypeEnv& env = {}, int depth = 0) {
  if (!unnest || depth > 16) {
    return {};
  }
  const auto check_branch = [&](vector<Column>* found, const Expr& branch) {
    if (IsNullOrEmptyArrayExpr(branch)) {
      return true;
    }
    return MergeDeclaredFields(
        found, DeclaredElementFields(branch, inputs, env, depth + 1));
  };
  if (unnest->Type() == TT::kCaseExp) {
    const auto& ce = unnest->AsCaseExpression();
    vector<Column> found;
    for (const auto& [cond, result] : ce.when_clauses_) {
      (void)cond;
      if (!check_branch(&found, result)) {
        return {};
      }
    }
    return check_branch(&found, ce.else_clause_) ? found : vector<Column>{};
  }
  if (IsFn(unnest)) {
    const auto& fn = AsFn(unnest);
    const string& name = fn.FuncName();
    const auto merge_args = [&](size_t begin, size_t end) {
      vector<Column> found;
      for (size_t i = begin; i < end; ++i) {
        if (!check_branch(&found, fn.Args()[i])) {
          return vector<Column>{};
        }
      }
      return found;
    };
    if (EqCi(name, "if") && fn.Args().size() == 3) {
      return merge_args(1, 3);
    }
    if ((EqCi(name, "ifnull") || EqCi(name, "iferror")) &&
        fn.Args().size() == 2) {
      return merge_args(0, 2);
    }
    if ((EqCi(name, "coalesce") || EqCi(name, "array_concat")) &&
        !fn.Args().empty()) {
      return merge_args(0, fn.Args().size());
    }
    if ((EqCi(name, "nullif") && fn.Args().size() == 2) ||
        (EqCi(name, "nulliferror") && fn.Args().size() == 1) ||
        (EqCi(name, "array_reverse") && fn.Args().size() == 1) ||
        (EqCi(name, "array_slice") && fn.Args().size() >= 2)) {
      return merge_args(0, 1);
    }
  }
  if (sr::IsNonParamConstant(unnest)) {
    const Value& val = AsConst(unnest);
    if (!val.IsArray()) {
      return {};
    }
    for (const Value& elem : val.ArrayElements()) {
      if (!elem.IsNull()) {
        vector<Column> fields = StructFieldsFromValue(elem);
        if (!fields.empty()) {
          return fields;
        }
        break;
      }
    }
    return ParseStructSqlTypeFields(val.ArrayElementSqlType());
  }
  if (unnest->Type() == TT::kArrayExp) {
    const auto& arr = unnest->AsArrayExpression();
    if (vector<Column> from_type =
            ParseStructSqlTypeFields(arr.ElementSqlType());
        !from_type.empty()) {
      return from_type;
    }
    vector<Column> found;
    for (const Expr& elem : arr.Elements()) {
      if (!elem || (sr::IsNonParamConstant(elem) && AsConst(elem).IsNull())) {
        continue;
      }
      if (!MergeDeclaredFields(&found, DeclaredStructFieldsOfExpr(
                                           elem, inputs, env, depth + 1))) {
        return {};
      }
    }
    return found;
  }
  if (unnest->Type() == TT::kAggregateExp) {
    const auto& agg = AsAgg(unnest);
    if (agg.GetType() == AT::kArrayAgg) {
      return DeclaredStructFieldsOfExpr(agg.Child(), inputs, env, depth + 1);
    }
    return {};
  }
  if (unnest->Type() == TT::kCastExp) {
    const string target =
        AsciiToUpper(unnest->AsCastExpression().TargetTypeName());
    if (target.starts_with("ARRAY<STRUCT<") && target.ends_with(">")) {
      return ParseStructSqlTypeFields(
          string_view(target).substr(6, target.size() - 7));
    }
    if (target == "ARRAY<STRUCT>" || target == "ARRAY") {
      return DeclaredElementFields(unnest->AsCastExpression().Child(), inputs,
                                   env, depth + 1);
    }
    return {};
  }
  if (unnest->Type() == TT::kQueryExp) {
    const auto& q = unnest->AsQueryExpression();
    if (q.Exists() || !q.Query()) {
      return {};
    }
    const SelStmt& sub = *q.Query();
    const auto collect_sub_inputs = [&](const SelStmt& branch) {
      vector<Schema> sub_inputs;
      unordered_set<string> sub_rels;
      for (const SelSrc* leaf : LeafSources(branch)) {
        if (leaf->query || leaf->unnest || leaf->table.empty()) {
          continue;
        }
        const string rel = SourceEffectiveName(*leaf);
        sub_rels.insert(AsciiToLower(rel));
        if (branch.WithQueries().contains(leaf->table) ||
            sub.WithQueries().contains(leaf->table)) {
          continue;
        }
        if (env.inherited_ctes != nullptr) {
          if (const auto it = env.inherited_ctes->find(leaf->table);
              it != env.inherited_ctes->end() && it->second) {
            sub_inputs.push_back(
                rd::QualifySchema(it->second->GetSchema(), rel));
            continue;
          }
        }
        if (env.ctx != nullptr) {
          if (auto tbl = env.ctx->GetTable(leaf->table);
              tbl.HasValue() && tbl.Value()) {
            sub_inputs.push_back(
                rd::QualifySchema(tbl.Value()->GetSchema(), rel));
          }
        }
      }
      for (const Schema& outer_sc : inputs) {
        if (!sub_rels.contains(AsciiToLower(outer_sc.Name()))) {
          sub_inputs.push_back(outer_sc);
        }
      }
      return sub_inputs;
    };
    const UnnestTypeEnv sub_env{.ctx = env.ctx,
                                .inherited_ctes = env.inherited_ctes,
                                .derived_plans = nullptr};
    const auto infer_branch_col = [&](const Expr& expr, string fname,
                                      const vector<Schema>& sub_inputs,
                                      const Schema& combined_sub) -> Column {
      if (sr::IsNonParamConstant(expr)) {
        const Value& cv = AsConst(expr);
        Column fcol(CN("", std::move(fname)), cv.type);
        if (cv.type == VT::kInt64) {
          fcol.SetUnsigned(cv.IsUnsigned());
        } else if (cv.type == VT::kVarChar && cv.Collation() != 0) {
          fcol.SetCollation(cv.Collation());
        } else if (cv.type == VT::kStruct) {
          if (vector<Column> nested = StructFieldsFromValue(cv);
              !nested.empty()) {
            (void)fcol.SetNestedColumns(std::move(nested));
          }
        }
        return fcol;
      }
      if (const Column* col = DeclaredColumnOf(expr, sub_inputs)) {
        return col->Projected(CN("", std::move(fname)));
      }
      if (vector<Column> nested =
              DeclaredStructFieldsOfExpr(expr, sub_inputs, sub_env, depth + 1);
          !nested.empty()) {
        Column fcol(CN("", std::move(fname)), VT::kStruct);
        (void)fcol.SetNestedColumns(std::move(nested));
        return fcol;
      }
      if (expr && expr->Type() == TT::kCastExp) {
        return Column(CN("", std::move(fname)),
                      expr->AsCastExpression().TargetValueType());
      }
      VT ftype = VT::kNull;
      if (expr && !IsDynamicFieldType(expr)) {
        try {
          ftype = TypeTagToValueType(expr->ResultType(combined_sub).GetType());
        } catch (const std::exception&) {
        }
      }
      return Column(CN("", std::move(fname)), ftype);
    };
    const SelStmt& head =
        (sub.GetSetOperationTree() && sub.GetSetOperationTree()->first)
            ? *sub.GetSetOperationTree()->first
            : sub;
    const bool is_as_struct = head.AsStruct() || sub.AsStruct();
    if (q.ArrayResult() && is_as_struct) {
      if (head.SelectList().empty()) {
        return {};
      }
      const vector<Schema> head_inputs = collect_sub_inputs(head);
      if (head.SelectList().size() == 1 && head.SelectList()[0].expression &&
          !HasSetOps(sub)) {
        if (vector<Column> inner_struct =
                DeclaredStructFieldsOfExpr(head.SelectList()[0].expression,
                                           head_inputs, sub_env, depth + 1);
            !inner_struct.empty()) {
          return inner_struct;
        }
      }
      vector<Column> head_combined_cols;
      for (const Schema& sc : head_inputs) {
        for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
          head_combined_cols.push_back(sc.GetColumn(ci));
        }
      }
      const Schema head_combined("", std::move(head_combined_cols));
      vector<Column> fields;
      fields.reserve(head.SelectList().size());
      for (const NamedExpr& item : head.SelectList()) {
        if (!item.expression || IsStarColumn(item.expression)) {
          return {};
        }
        string fname;
        if (!item.name.empty()) {
          fname = (IsCol(item.expression) &&
                   item.name == AsCol(item.expression).name)
                      ? TrailingFieldSegment(item.name)
                      : item.name;
        } else if (IsCol(item.expression) &&
                   !AsCol(item.expression).name.empty() &&
                   AsCol(item.expression).name != "*") {
          fname = TrailingFieldSegment(AsCol(item.expression).name);
        }
        if (fname.empty()) {
          return {};
        }
        fields.push_back(infer_branch_col(item.expression, std::move(fname),
                                          head_inputs, head_combined));
      }
      if (!HasSetOps(sub)) {
        return fields;
      }
      const vector<shared_ptr<SelStmt>>& branches =
          sub.GetSetOperationTree() ? sub.GetSetOperationTree()->branches
                                    : sub.UnionAll();
      for (const shared_ptr<SelStmt>& branch : branches) {
        if (!branch || branch->SelectList().size() != fields.size()) {
          return {};
        }
        const vector<Schema> b_inputs = collect_sub_inputs(*branch);
        vector<Column> b_combined_cols;
        for (const Schema& sc : b_inputs) {
          for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
            b_combined_cols.push_back(sc.GetColumn(ci));
          }
        }
        const Schema b_combined("", std::move(b_combined_cols));
        for (size_t c = 0; c < fields.size(); ++c) {
          const Expr& be = branch->SelectList()[c].expression;
          if (!be || IsStarColumn(be)) {
            return {};
          }
          const Column bcol =
              infer_branch_col(be, fields[c].Name().name, b_inputs, b_combined);
          const VT ft = fields[c].Type();
          const VT bt = bcol.Type();
          if (bt == VT::kNull) {
            continue;
          }
          if (ft == VT::kNull) {
            fields[c] = bcol.Projected(fields[c].Name());
          } else if (ft != bt) {
            if ((ft == VT::kInt64 && bt == VT::kDouble) ||
                (ft == VT::kDouble && bt == VT::kInt64) ||
                (ft == VT::kNumeric && bt == VT::kDouble) ||
                (ft == VT::kDouble && bt == VT::kNumeric)) {
              fields[c].SetType(VT::kDouble);
            } else if ((ft == VT::kInt64 && bt == VT::kNumeric) ||
                       (ft == VT::kNumeric && bt == VT::kInt64)) {
              fields[c].SetType(VT::kNumeric);
            } else {
              fields[c].SetType(VT::kNull);
            }
          }
        }
      }
      return fields;
    }
    if (HasSetOps(sub)) {
      if (!q.ArrayResult() || head.SelectList().size() != 1) {
        return {};
      }
      vector<Column> found;
      const vector<Schema> h_inputs = collect_sub_inputs(head);
      if (!MergeDeclaredFields(&found, DeclaredStructFieldsOfExpr(
                                           head.SelectList()[0].expression,
                                           h_inputs, sub_env, depth + 1))) {
        return {};
      }
      const vector<shared_ptr<SelStmt>>& branches =
          sub.GetSetOperationTree() ? sub.GetSetOperationTree()->branches
                                    : sub.UnionAll();
      for (const shared_ptr<SelStmt>& branch : branches) {
        if (!branch || branch->SelectList().size() != 1) {
          return {};
        }
        const vector<Schema> b_inputs = collect_sub_inputs(*branch);
        if (!MergeDeclaredFields(&found, DeclaredStructFieldsOfExpr(
                                             branch->SelectList()[0].expression,
                                             b_inputs, sub_env, depth + 1))) {
          return {};
        }
      }
      return found;
    }
    if (sub.SelectList().size() != 1) {
      return {};
    }
    const vector<Schema> sub_inputs = collect_sub_inputs(sub);
    const Expr& sel_expr = sub.SelectList()[0].expression;
    return q.ArrayResult() ? DeclaredStructFieldsOfExpr(sel_expr, sub_inputs,
                                                        sub_env, depth + 1)
                           : DeclaredElementFields(sel_expr, sub_inputs,
                                                   sub_env, depth + 1);
  }
  const Column* column = DeclaredColumnOf(unnest, inputs);
  if (column != nullptr && column->Type() == VT::kArray &&
      column->HasNestedType() &&
      column->NestedColumns().front().Type() == VT::kStruct) {
    vector<Column> fields = column->NestedColumns().front().NestedColumns();
    if (rg::any_of(fields,
                   [](const Column& f) { return f.Name().name.empty(); })) {
      fields.clear();
    }
    return fields;
  }
  if (IsCol(unnest) && env.source_queries != nullptr) {
    const CN& c = AsCol(unnest);
    if (c.name.find('.') == string::npos) {
      const SelStmt* matched_q = nullptr;
      Expr matched_expr;
      bool ambiguous_match = false;
      for (const auto& [qrel, qstmt] : *env.source_queries) {
        if (ambiguous_match || qstmt == nullptr ||
            qstmt->SelectList().empty() || HasSetOps(*qstmt) ||
            (!c.schema.empty() && !EqCi(qrel, c.schema))) {
          continue;
        }
        for (const NamedExpr& ne : qstmt->SelectList()) {
          if (ne.expression && !IsStarColumn(ne.expression) &&
              EqCi(sr::ExplicitOrColumnOutputName(ne), c.name)) {
            if (matched_q != nullptr) {
              matched_q = nullptr;
              matched_expr.reset();
              ambiguous_match = true;
              break;
            }
            matched_q = qstmt;
            matched_expr = ne.expression;
          }
        }
      }
      if (!ambiguous_match && matched_q != nullptr && matched_expr) {
        vector<Schema> sub_inputs;
        for (const SelSrc* leaf : LeafSources(*matched_q)) {
          if (leaf->query || leaf->unnest || leaf->table.empty() ||
              matched_q->WithQueries().contains(leaf->table)) {
            continue;
          }
          const string lrel = SourceEffectiveName(*leaf);
          if (env.inherited_ctes != nullptr) {
            if (const auto it = env.inherited_ctes->find(leaf->table);
                it != env.inherited_ctes->end() && it->second) {
              sub_inputs.push_back(
                  rd::QualifySchema(it->second->GetSchema(), lrel));
              continue;
            }
          }
          if (env.ctx != nullptr) {
            if (auto tbl = env.ctx->GetTable(leaf->table);
                tbl.HasValue() && tbl.Value()) {
              sub_inputs.push_back(
                  rd::QualifySchema(tbl.Value()->GetSchema(), lrel));
            }
          }
        }
        UnnestTypeEnv sub_env{.ctx = env.ctx,
                              .inherited_ctes = env.inherited_ctes,
                              .derived_plans = nullptr,
                              .source_queries = nullptr};
        if (vector<Column> fields = DeclaredElementFields(
                matched_expr, sub_inputs, sub_env, depth + 1);
            !fields.empty()) {
          return fields;
        }
      }
    }
  }
  if (IsCol(unnest) &&
      (env.derived_plans != nullptr || env.inherited_ctes != nullptr)) {
    const CN& c = AsCol(unnest);
    const size_t dot = c.name.find('.');
    const string_view head = dot == string::npos
                                 ? string_view(c.name)
                                 : string_view(c.name).substr(0, dot);
    const PlanBase* plan = nullptr;
    if (!c.schema.empty()) {
      plan = FindNamedPlan(env, c.schema);
    } else if (env.derived_plans != nullptr) {
      for (const auto& [_, p] : *env.derived_plans) {
        if (p && FindColumnCi(p->GetSchema(), head) != nullptr) {
          if (plan != nullptr) {
            return {};
          }
          plan = p.get();
        }
      }
    }
    if (plan != nullptr && dot == string::npos) {
      auto [col_expr, child_sc] = ResolvePlanColumnExpr(plan, head);
      if (col_expr) {
        UnnestTypeEnv child_env{.ctx = env.ctx,
                                .inherited_ctes = env.inherited_ctes,
                                .derived_plans = nullptr};
        const Schema child_arr[] = {std::move(child_sc)};
        return DeclaredElementFields(col_expr, child_arr, child_env, depth + 1);
      }
    }
  }
  return {};
}

string UniqueUnnestSlot(const string& base, string_view suffix,
                        const vector<string>& used) {
  const auto taken = [&](string_view candidate) {
    return rg::any_of(used,
                      [&](const string& u) { return EqCi(u, candidate); });
  };
  if (!taken(base)) {
    return base;
  }
  string slot = base + string(suffix);
  for (size_t n = 2; taken(slot); ++n) {
    slot = base + string(suffix) + to_string(n);
  }
  return slot;
}

bool MatchesUnnestSlot(string_view name, string_view base, string_view suffix) {
  if (EqCi(name, base)) {
    return true;
  }
  if (name.size() < base.size() + suffix.size() ||
      !EqCi(name.substr(0, base.size()), base) ||
      !EqCi(name.substr(base.size(), suffix.size()), suffix)) {
    return false;
  }
  const string_view tail = name.substr(base.size() + suffix.size());
  return rg::all_of(tail,
                    [](unsigned char ch) { return std::isdigit(ch) != 0; });
}

struct UnnestShapeSlots {
  optional<size_t> element;
  optional<size_t> offset;
  bool is_proto{false};
};

UnnestShapeSlots LocateUnnestShapeSlots(const SelSrc& src,
                                        const Schema& shape) {
  UnnestShapeSlots slots;
  const size_t n = shape.ColumnCount();
  if (n == 0) {
    return slots;
  }
  const string rel = DependentSourceName(src);
  if (!src.offset_alias.empty() &&
      MatchesUnnestSlot(shape.GetColumn(n - 1).Name().name, src.offset_alias,
                        "$offset")) {
    slots.offset = n - 1;
  }
  const size_t values = slots.offset ? *slots.offset : n;
  if (values == 0) {
    return slots;
  }
  if (values == 1) {
    if (MatchesUnnestSlot(shape.GetColumn(0).Name().name, rel, "$elem")) {
      slots.element = 0;
    }
    return slots;
  }
  if (rel == "unnest") {
    return slots;
  }
  bool proto = EqCi(shape.GetColumn(0).Name().name, rel);
  for (size_t i = 1; proto && i < values; ++i) {
    const string_view cname = shape.GetColumn(i).Name().name;
    proto = cname.size() > rel.size() + 1 && cname[rel.size()] == '.' &&
            EqCi(cname.substr(0, rel.size()), rel);
  }
  if (proto) {
    slots.is_proto = true;
    slots.element = 0;
  } else if (MatchesUnnestSlot(shape.GetColumn(values - 1).Name().name, rel,
                               "$elem")) {
    slots.element = values - 1;
  }
  return slots;
}

bool IsKnownScalarUnnest(  // NOLINT(misc-no-recursion)
    const Expr& unnest, std::span<const Schema> inputs,
    const UnnestTypeEnv& env, const Schema& inferred,
    const UnnestShapeSlots& slots, int depth = 0) {
  if (!unnest || depth > 16) {
    return false;
  }
  if (inferred.ColumnCount() > 0) {
    if (slots.is_proto) {
      return false;
    }
    const size_t expected =
        (slots.element ? 1U : 0U) + (slots.offset ? 1U : 0U);
    if (inferred.ColumnCount() != expected) {
      return false;
    }
    if (slots.element &&
        inferred.GetColumn(*slots.element).Type() == VT::kStruct) {
      return false;
    }
    return true;
  }
  const Schema empty_sc("", {});
  const UnnestShapeSlots empty_slots;
  const auto all_scalar_branches = [&](auto&& visit) {
    bool saw = false;
    bool ok = true;
    visit([&](const Expr& b) {
      if (!ok || IsNullOrEmptyArrayExpr(b)) {
        return;
      }
      saw = true;
      ok =
          IsKnownScalarUnnest(b, inputs, env, empty_sc, empty_slots, depth + 1);
    });
    return saw && ok;
  };
  if (unnest->Type() == TT::kCaseExp) {
    const auto& ce = unnest->AsCaseExpression();
    return all_scalar_branches([&](auto&& fn) {
      for (const auto& [_, r] : ce.when_clauses_) {
        fn(r);
      }
      fn(ce.else_clause_);
    });
  }
  if (IsFn(unnest)) {
    const auto& fn = AsFn(unnest);
    const string& name = fn.FuncName();
    if (EqCi(name, "generate_array") || EqCi(name, "generate_date_array") ||
        EqCi(name, "generate_timestamp_array") ||
        EqCi(name, "generate_series") || EqCi(name, "split") ||
        EqCi(name, "regexp_extract_all")) {
      return true;
    }
    if (EqCi(name, "if") && fn.Args().size() == 3) {
      return all_scalar_branches([&](auto&& cb) {
        cb(fn.Args()[1]);
        cb(fn.Args()[2]);
      });
    }
    if ((EqCi(name, "ifnull") || EqCi(name, "iferror")) &&
        fn.Args().size() == 2) {
      return all_scalar_branches([&](auto&& cb) {
        cb(fn.Args()[0]);
        cb(fn.Args()[1]);
      });
    }
    if (EqCi(name, "coalesce") && !fn.Args().empty()) {
      return all_scalar_branches([&](auto&& cb) {
        for (const Expr& a : fn.Args()) {
          cb(a);
        }
      });
    }
    if ((EqCi(name, "nullif") && fn.Args().size() == 2) ||
        (EqCi(name, "nulliferror") && fn.Args().size() == 1) ||
        (EqCi(name, "array_reverse") && fn.Args().size() == 1) ||
        (EqCi(name, "array_slice") && fn.Args().size() >= 2)) {
      return all_scalar_branches([&](auto&& cb) { cb(fn.Args()[0]); });
    }
    return false;
  }
  if (unnest->Type() == TT::kArrayExp) {
    const auto& arr = unnest->AsArrayExpression();
    const string upper = AsciiToUpper(arr.ElementSqlType());
    if (!upper.empty() && upper != "STRUCT" && !upper.starts_with("STRUCT<") &&
        upper != "JSON" && upper != "PROTO" && upper != "INT64") {
      return true;
    }
    bool saw = false;
    for (const Expr& elem : arr.Elements()) {
      if (!elem || (sr::IsNonParamConstant(elem) && AsConst(elem).IsNull())) {
        continue;
      }
      saw = true;
      if (sr::IsNonParamConstant(elem)) {
        const Value& v = AsConst(elem);
        if (v.type == VT::kStruct ||
            (v.type == VT::kVarChar && v.value.varchar_value.size() >= 2 &&
             v.value.varchar_value.front() == '{' &&
             v.value.varchar_value.back() == '}')) {
          return false;
        }
        continue;
      }
      if (const Column* col = DeclaredColumnOf(elem, inputs)) {
        if (col->Type() == VT::kStruct || col->Type() == VT::kNull ||
            col->Type() == VT::kVarChar) {
          return false;
        }
        continue;
      }
      return false;
    }
    return saw;
  }
  if (const Column* col = DeclaredColumnOf(unnest, inputs)) {
    if (col->Type() == VT::kArray && col->HasNestedType()) {
      const VT elem_vt = col->NestedColumns().front().Type();
      return elem_vt != VT::kStruct && elem_vt != VT::kNull;
    }
  }
  return false;
}

struct UnnestDeclaredStructMap {
  struct Entry {
    string alias;
    string elem_slot;
    Column struct_col;
  };
  vector<Entry> entries;

  const Column* Find(string_view schema, string_view slot) const {
    const Column* hit = nullptr;
    for (const Entry& e : entries) {
      if ((schema.empty() || EqCi(e.alias, schema)) &&
          EqCi(e.elem_slot, slot)) {
        if (hit != nullptr) {
          return nullptr;
        }
        hit = &e.struct_col;
      }
    }
    return hit;
  }
};

const Column* ResolveFieldReadColumn(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Schema& base_schema,
    const UnnestDeclaredStructMap& umap, int depth = 0) {
  if (!expr || depth > 32) {
    return nullptr;
  }
  if (IsCol(expr)) {
    const CN& cn = AsCol(expr);
    if (const Column* ucol = umap.Find(cn.schema, cn.name)) {
      return ucol;
    }
    if (const int off = base_schema.Offset(cn); off >= 0) {
      return &base_schema.GetColumn(static_cast<slot_t>(off));
    }
    return nullptr;
  }
  if (IsFn(expr)) {
    const auto& fn = AsFn(expr);
    const ScalarFunctionId id = fn.FuncId();
    if ((id == ScalarFunctionId::kGetField ||
         id == ScalarFunctionId::kInternalGetFieldSafe) &&
        fn.Args().size() == 2 && sr::IsNonParamConstant(fn.Args()[1]) &&
        AsConst(fn.Args()[1]).type == VT::kVarChar) {
      return DescendStructColumn(
          ResolveFieldReadColumn(fn.Args()[0], base_schema, umap, depth + 1),
          AsConst(fn.Args()[1]).value.varchar_value);
    }
  }
  return nullptr;
}

// Infers the static Column type/metadata of an expression over UNNEST declared
// struct fields (and declared table STRUCT columns). Returns nullopt if the
// expression still depends on any unresolved dynamic field.
optional<Column> InferStaticExprColumn(const Expr& expr,
                                       const Schema& base_schema,
                                       const UnnestDeclaredStructMap& umap) {
  if (!expr) {
    return nullopt;
  }
  if (IsFn(expr)) {
    const ScalarFunctionId id = AsFn(expr).FuncId();
    if (id == ScalarFunctionId::kGetField ||
        id == ScalarFunctionId::kInternalGetFieldSafe) {
      const Column* direct = ResolveFieldReadColumn(expr, base_schema, umap);
      if (direct != nullptr && direct->Type() != VT::kNull) {
        return *direct;
      }
      return nullopt;
    }
  }
  vector<Column> typing_cols = SchemaColumns(base_schema);
  size_t synth_id = 0;
  const Expr substituted = MapExpression(
      expr, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
      [&](const Expr& n) -> Expr {
        if (!IsFn(n)) {
          return n;
        }
        const ScalarFunctionId id = AsFn(n).FuncId();
        if (id != ScalarFunctionId::kGetField &&
            id != ScalarFunctionId::kInternalGetFieldSafe) {
          return n;
        }
        const Column* col = ResolveFieldReadColumn(n, base_schema, umap);
        if (col == nullptr || col->Type() == VT::kNull ||
            col->Type() == VT::kStruct) {
          return n;
        }
        const string synth = "$tf" + to_string(synth_id++);
        typing_cols.push_back(col->Projected(CN("", synth)));
        return ColumnValueExp(CN("", synth));
      });
  if (IsDynamicFieldType(substituted)) {
    return nullopt;
  }
  const Schema typing_schema("", std::move(typing_cols));
  if (IsCol(substituted)) {
    if (const int off = typing_schema.Offset(AsCol(substituted)); off >= 0) {
      const Column& c = typing_schema.GetColumn(static_cast<slot_t>(off));
      if (c.Type() != VT::kNull) {
        return c;
      }
    }
    return nullopt;
  }
  try {
    VT vt = VT::kNull;
    if (substituted->Type() == TT::kAggregateExp) {
      const auto& agg = AsAgg(substituted);
      if (agg.GetPartialMode() == PartialAggMode::kNone) {
        if (const auto kind = CanonicalAggregateResultKind(agg.GetType());
            kind.has_value() && agg.GetType() != AT::kAvg) {
          vt = *kind;
        } else {
          vt = TypeTagToValueType(
              substituted->ResultType(typing_schema).GetType());
        }
        if (vt != VT::kNull && agg.Child() && IsCol(agg.Child())) {
          if (const int off = typing_schema.Offset(AsCol(agg.Child()));
              off >= 0) {
            const Column& cc =
                typing_schema.GetColumn(static_cast<slot_t>(off));
            if ((agg.GetType() == AT::kMin || agg.GetType() == AT::kMax ||
                 agg.GetType() == AT::kAnyValue) &&
                cc.Type() == vt) {
              return cc;
            }
            if (agg.GetType() == AT::kSum && vt == VT::kInt64 &&
                cc.IsUnsigned()) {
              Column out("", VT::kInt64);
              out.SetUnsigned(true);
              return out;
            }
          }
        }
      }
    }
    if (vt == VT::kNull) {
      vt = TypeTagToValueType(substituted->ResultType(typing_schema).GetType());
    }
    if (vt == VT::kNull) {
      return nullopt;
    }
    Column out("", vt);
    if (vt == VT::kVarChar) {
      if (const Collation coll =
              CollationOfExpression(substituted, typing_schema);
          coll != Collation::kNone) {
        out.SetCollation(static_cast<uint8_t>(coll));
      }
    }
    return out;
  } catch (const std::exception&) {
    return nullopt;
  }
}

// Planned schema of an UNNEST source, giving the element and WITH OFFSET slots
// distinct names whenever they would collide with a struct field name (or, when
// `isolate_unknown` is true, when the element shape is not statically known and
// might be a STRUCT whose fields collide with the alias or offset alias).
Schema MakeUnnestPlannedSchema(const SelSrc& src, TxnCtx& ctx,
                               const vector<Column>& declared_fields,
                               bool isolate_unknown = false) {
  Schema shape = InferUnnestOutputSchema(src, ctx);
  if (shape.ColumnCount() > 0) {
    return shape;
  }
  const string rel = DependentSourceName(src);
  vector<string> used;
  used.reserve(declared_fields.size() + 4);
  for (const Column& f : declared_fields) {
    used.push_back(f.Name().name);
  }
  if (isolate_unknown) {
    if (!IsUnnamedUnnest(src)) {
      used.push_back(rel);
    }
    if (!src.offset_alias.empty()) {
      used.push_back(src.offset_alias);
    }
  }
  const string elem_slot = UniqueUnnestSlot(rel, "$elem", used);
  used.push_back(elem_slot);
  vector<Column> cols{Column(CN(rel, elem_slot), VT::kNull)};
  if (!src.offset_alias.empty()) {
    cols.emplace_back(
        CN(rel, UniqueUnnestSlot(src.offset_alias, "$offset", used)),
        VT::kInt64);
  }
  return {rel, std::move(cols)};
}

// The columns `*` takes from an UNNEST: the fields of a STRUCT element instead
// of the element, whose value `shape` carries in `slots.element`.
Schema UnnestStarSchema(const SelSrc& src, const Schema& shape,
                        const vector<Column>& declared_fields) {
  const string rel = DependentSourceName(src);
  const UnnestShapeSlots slots = LocateUnnestShapeSlots(src, shape);
  vector<Column> cols;
  cols.reserve(shape.ColumnCount());
  for (size_t i = 0; i < shape.ColumnCount(); ++i) {
    cols.push_back(shape.GetColumn(i));
  }
  const size_t values = slots.offset ? *slots.offset : cols.size();
  if (values > 1 && slots.element && !slots.is_proto) {
    cols.erase(cols.begin() + static_cast<ptrdiff_t>(*slots.element));
  } else if (values == 1 && !declared_fields.empty() && slots.element) {
    vector<Column> fields = declared_fields;
    for (Column& field : fields) {
      field.Name() = CN(rel, field.Name().name);
    }
    cols.insert(
        cols.erase(cols.begin() + static_cast<ptrdiff_t>(*slots.element)),
        fields.begin(), fields.end());
  }
  return {rel, std::move(cols)};
}

// Columns of a star; one without a name is `rel.*` of an unknown relation.
// nullopt: USING merges columns of such a relation.
using Star = optional<vector<NamedExpr>>;

// Turns `star`, the columns of `*` over the left side of join `s`, into those
// of the join: the merged USING columns first, then the rest of either side.
void JoinStar(const SelSrc& s, Star right, Star* star) {
  if (!*star || !right) {
    star->reset();
    return;
  }
  vector<NamedExpr> merged;
  const auto opaque = [](const NamedExpr& c) { return c.name.empty(); };
  if (!s.using_columns.empty() &&
      (rg::any_of(**star, opaque) || rg::any_of(*right, opaque))) {
    star->reset();
    return;
  }
  const auto take = [](vector<NamedExpr>* from, const string& name) -> Expr {
    const auto it = rg::find_if(
        *from, [&](const NamedExpr& c) { return EqCi(c.name, name); });
    if (it == from->end()) {
      return nullptr;
    }
    Expr value = it->expression;
    from->erase(it);
    return value;
  };
  for (const string& name : s.using_columns) {
    const Expr l = take(&**star, name);
    const Expr r = take(&*right, name);
    if (!l || !r) {
      star->reset();
      return;
    }
    merged.emplace_back(name, s.join_type == JT::kRight ? r
                              : s.join_type == JT::kFull
                                  ? FunctionCallExp("COALESCE", {l, r})
                                  : l);
  }
  merged.insert(merged.end(), (*star)->begin(), (*star)->end());
  merged.insert(merged.end(), right->begin(), right->end());
  *star = std::move(merged);
}

// Applies EXCEPT and REPLACE to the columns of a star over a USING join;
// nullopt if a modifier names no column, or names it by relation.
Star ModifyStar(const StarModifiers& modifiers, Star star) {
  if (!star ||
      rg::any_of(*star, [](const NamedExpr& c) { return c.name.empty(); })) {
    return nullopt;
  }
  for (const string& name : modifiers.except_columns) {
    if (std::erase_if(*star, [&](const NamedExpr& c) {
          return EqCi(c.name, name);
        }) == 0) {
      return nullopt;
    }
  }
  for (const StarReplaceItem& item : modifiers.replace_items) {
    bool found = false;
    for (NamedExpr& c : *star) {
      if (EqCi(c.name, item.column)) {
        c.expression = item.expression;
        found = true;
      }
    }
    if (!found) {
      return nullopt;
    }
  }
  if (!modifiers.column_aliases.empty()) {
    if (star->size() != modifiers.column_aliases.size()) {
      return nullopt;
    }
    for (size_t i = 0; i < star->size(); ++i) {
      (*star)[i].name = modifiers.column_aliases[i];
    }
  }
  return star;
}

// A relation resolves its columns by name, so every `*` over a derived table or
// CTE that repeats a name would read the first such column again. Separate them
// before planning: the body gives the later ones internal names, and each star
// that reads one is spelled out under the written names. Naming a repeated
// column is ambiguous.
class RepeatedColumnSeparator {
 public:
  RepeatedColumnSeparator(TxnCtx& ctx, uint64_t catalog_id,
                          const unordered_map<string, Plan>& inherited_ctes)
      : ctx_(ctx), catalog_id_(catalog_id), inherited_ctes_(inherited_ctes) {}

  // Returns whether `root` changed.
  StatusOr<bool> Run(SelStmt* root) {
    if (!MayNeedSpelling(*root)) {
      return false;
    }
    const bool changed = Visit(root, {}, nullptr, /*separate=*/false, nullptr);
    if (!ambiguous_.empty()) {
      return StatusError(SC::kAmbiguousQuery, "ambiguous column " + ambiguous_);
    }
    return changed;
  }

 private:
  // The name a query sees and the one the planned relation resolves.
  struct OutputColumn {
    string name;
    string slot;
    // True for an UNNEST WITH OFFSET column, which stays distinct from a
    // same-named struct field of the same UNNEST.
    bool is_offset{false};
  };
  // nullopt: only planning tells the columns.
  using Columns = optional<vector<OutputColumn>>;
  using CteScope = unordered_map<string, Columns>;
  struct Relation {
    string name;
    string table;
    Columns columns;
    Schema schema;  // Of a base table, for the types of its columns.
    // Non-empty when an UNNEST element slot was renamed away from `name`.
    string element_slot;
    bool is_unnest{false};
    // A constant UNNEST of structs, planned with the element behind its fields.
    bool carries_element{false};

    // Whether `*` over the planned relation would yield other columns.
    [[nodiscard]] bool NeedsSpelling() const {
      return columns && (carries_element ||
                         rg::any_of(*columns, [](const OutputColumn& c) {
                           return c.name != c.slot;
                         }));
    }
  };
  // The FROM relations of a statement in text order, inside those of `outer`.
  struct Frame {
    vector<Relation> relations;
    const Frame* outer{nullptr};

    // The table name of an aliased relation answers unless it is an alias too.
    [[nodiscard]] bool Covers(string_view qualifier, const Relation& r) const {
      return EqCi(r.name, qualifier) ||
             (!r.table.empty() && EqCi(r.table, qualifier) &&
              rg::none_of(relations, [&](const Relation& other) {
                return EqCi(other.name, qualifier);
              }));
    }
  };

  // NOLINTNEXTLINE(misc-no-recursion)
  static bool MayNeedSpelling(const SelStmt& stmt) {
    bool found = !stmt.WithQueries().empty();
    const auto visit_expr = [&](const Expr& e) {
      sr::VisitExpressionQueryNodes(
          e, [&](const SelStmt* q) { found = found || MayNeedSpelling(*q); });
    };
    sr::ForEachSource(stmt.Sources(), [&](const SelSrc& s) {
      found = found || s.query != nullptr ||
              (s.unnest && stmt.Sources().size() > 1);
      visit_expr(s.join_condition);
      visit_expr(s.unnest);
    });
    sr::VisitStatementClauses(stmt, visit_expr);
    for (const NamedExpr& item : stmt.SelectList()) {
      if (item.star_modifiers) {
        for (const StarReplaceItem& r : item.star_modifiers->replace_items) {
          visit_expr(r.expression);
        }
      }
    }
    for (const Expr& key : stmt.GroupingSetKeys()) {
      visit_expr(key);
    }
    for (const auto& branch : stmt.UnionAll()) {
      found = found || (branch && MayNeedSpelling(*branch));
    }
    if (const auto& tree = stmt.GetSetOperationTree()) {
      found = found || (tree->first && tree->first.get() != &stmt &&
                        MayNeedSpelling(*tree->first));
      for (const auto& branch : tree->branches) {
        found = found || (branch && MayNeedSpelling(*branch));
      }
    }
    return found;
  }

  static string OutputName(const NamedExpr& item) {
    if (IsCol(item.expression) && !AsCol(item.expression).name.empty() &&
        AsCol(item.expression).name != "*" &&
        (item.name.empty() || item.name == AsCol(item.expression).name)) {
      return TrailingFieldSegment(AsCol(item.expression).name);
    }
    const string name = sr::ExplicitOrColumnOutputName(item);
    return name.empty() && item.expression ? item.expression->ToString() : name;
  }

  static size_t CountNamed(const vector<string>& names, string_view name) {
    const string unqual = CN(name).name;
    return static_cast<size_t>(rg::count_if(
        names, [&](const string& n) { return EqCi(CN(n).name, unqual); }));
  }

  void CheckReference(const CN& c, const Frame& innermost,
                      const vector<NamedExpr>* outputs) {
    for (const Frame* frame = &innermost; frame != nullptr;
         frame = frame->outer) {
      bool visible = false;
      for (const Relation& r : frame->relations) {
        if (!c.schema.empty() && !frame->Covers(c.schema, r)) {
          continue;
        }
        visible |= !c.schema.empty() || !r.columns;
        size_t uses = 0;
        bool has_offset = false;
        if (r.columns) {
          for (const auto& column : *r.columns) {
            if (!EqCi(column.name, c.name)) {
              continue;
            }
            if (column.is_offset) {
              has_offset = true;
            } else {
              ++uses;
            }
          }
        }
        visible |= uses > 0 || has_offset;
        if (uses > 1 && (!c.schema.empty() || outputs == nullptr ||
                         !FindSelectAlias(*outputs, c.name))) {
          ambiguous_ = c.ToString();
        }
      }
      if (visible) {
        return;
      }
      outputs = nullptr;
    }
  }

  // Checks the references of `e` and visits its subqueries. `outputs`, if any,
  // are SELECT items whose aliases a bare name may mean.
  bool VisitExpr(Expr* e, const CteScope& ctes,  // NOLINT(misc-no-recursion)
                 const Frame& frame,
                 const vector<NamedExpr>* outputs = nullptr) {
    const Expr before = *e;
    *e = MapExpression(
        before, [](const Expr&) { return true; },
        [&](const Expr& n) -> Expr {  // NOLINT(misc-no-recursion)
          if (IsCol(n) && AsCol(n).name != "*") {
            CheckReference(AsCol(n), frame, outputs);
          }
          if (n->Type() != TT::kQueryExp) {
            return n;
          }
          const auto& q = n->AsQueryExpression();
          shared_ptr<SelStmt> body = q.Query();
          if (!VisitChild(&body, ctes, &frame, /*separate=*/false, nullptr)) {
            return n;
          }
          Expr test = q.Test();
          (void)VisitExpr(&test, ctes, frame, outputs);
          auto copy = make_shared<QueryExpression>(
              std::move(body), std::move(test), q.Exists(), q.Negated(), q.Op(),
              q.Mode());
          copy->SetArrayResult(q.ArrayResult());
          copy->SetArrayElementSqlType(q.ArrayElementSqlType());
          return copy;
        });
    return *e != before;
  }

  bool VisitChild(shared_ptr<SelStmt>* stmt,  // NOLINT(misc-no-recursion)
                  const CteScope& ctes, const Frame* outer, bool separate,
                  Columns* out) {
    if (!*stmt) {
      return false;
    }
    auto copy = make_shared<SelStmt>(**stmt);
    if (!Visit(copy.get(), ctes, outer, separate, out)) {
      return false;
    }
    *stmt = std::move(copy);
    return true;
  }

  [[nodiscard]] bool IsValueTable(const SelStmt& body) const {
    return IsScalarValueTableSelect(body) ||
           !ExtractProtoValueTableTypeFromSelect(body, catalog_id_).empty();
  }

  bool VisitCtes(SelStmt* stmt, CteScope* ctes,  // NOLINT(misc-no-recursion)
                 const Frame* outer) {
    const SelStmt written = *stmt;
    vector<pair<string, shared_ptr<SelStmt>>> bodies;
    bool changed = false;
    for (const string& name : written.WithQueryOrder()) {
      const auto it = written.WithQueries().find(name);
      if (it == written.WithQueries().end()) {
        continue;
      }
      if (written.IsRecursiveWith(name)) {
        (*ctes)[AsciiToLower(name)] = nullopt;
      }
      auto body = it->second;
      Columns columns;
      changed |= VisitChild(&body, *ctes, outer, /*separate=*/true, &columns);
      if (body && IsValueTable(*body)) {
        columns.reset();
      }
      if (const auto* depth = written.RecursiveDepthOf(name);
          depth != nullptr && columns) {
        columns->push_back({depth->column, depth->column});
      }
      (*ctes)[AsciiToLower(name)] = std::move(columns);
      bodies.emplace_back(name, std::move(body));
    }
    if (!changed) {
      return false;
    }
    stmt->ClearWithQueries();
    for (auto& [name, body] : bodies) {
      if (written.IsRecursiveWith(name)) {
        stmt->AddRecursiveWithQuery(name, std::move(body));
      } else {
        stmt->AddWithQuery(name, std::move(body));
      }
      if (const auto* depth = written.RecursiveDepthOf(name)) {
        stmt->SetRecursiveDepth(name, *depth);
      }
    }
    return true;
  }

  static Columns NamesOf(const Schema& schema) {
    vector<OutputColumn> columns;
    columns.reserve(schema.ColumnCount());
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const string& name = schema.GetColumn(i).Name().name;
      columns.push_back({name, name});
    }
    return columns;
  }

  void ResolveTable(const SelSrc& s, const CteScope& ctes, Relation* rel) {
    if (s.vector_search.has_value() || s.table.find('.') != string::npos) {
      return;
    }
    if (const auto cte = ctes.find(AsciiToLower(s.table)); cte != ctes.end()) {
      rel->columns = cte->second;
    } else if (const auto it = inherited_ctes_.find(s.table);
               it != inherited_ctes_.end()) {
      if (it->second) {
        rel->columns = NamesOf(it->second->GetSchema());
      }
    } else if (!LookupProtoTypeForTable(catalog_id_, s.table)) {
      if (const auto table = ctx_.GetTable(s.table); table.HasValue()) {
        rel->schema = rd::QualifySchema(table.Value()->GetSchema(), rel->name);
        rel->columns = NamesOf(rel->schema);
      }
    }
  }

  void ResolveUnnest(const SelSrc& s, const Frame& frame, Relation* rel) {
    rel->is_unnest = true;
    vector<Schema> inputs;
    inputs.reserve(frame.relations.size());
    for (const Relation& r : frame.relations) {
      inputs.push_back(r.schema);
    }
    const UnnestTypeEnv env{.ctx = &ctx_,
                            .inherited_ctes = &inherited_ctes_,
                            .derived_plans = nullptr,
                            .source_queries = nullptr};
    const Schema inferred = InferUnnestOutputSchema(s, ctx_);
    const UnnestShapeSlots inferred_slots = LocateUnnestShapeSlots(s, inferred);
    const vector<Column> fields = DeclaredElementFields(s.unnest, inputs, env);
    const bool known_scalar =
        fields.empty() &&
        IsKnownScalarUnnest(s.unnest, inputs, env, inferred, inferred_slots);
    const bool known_shape =
        inferred.ColumnCount() > 0 || !fields.empty() || known_scalar;
    // Leave unknown dynamic UNNESTs for ExecuteUnnestSelect (which has
    // derived_plans and isolates their slots). Also skip unnamed struct
    // UNNESTs, which ExecuteUnnestSelect renames.
    if (known_shape && (fields.empty() || !IsUnnamedUnnest(s))) {
      const Schema planned = MakeUnnestPlannedSchema(s, ctx_, fields);
      const UnnestShapeSlots pslots = LocateUnnestShapeSlots(s, planned);
      if (pslots.element &&
          !EqCi(planned.GetColumn(*pslots.element).Name().name, rel->name)) {
        rel->element_slot = planned.GetColumn(*pslots.element).Name().name;
      }
      rel->columns = NamesOf(UnnestStarSchema(s, planned, fields));
      if (!s.offset_alias.empty() && !rel->columns->empty()) {
        OutputColumn& off = rel->columns->back();
        off.name = s.offset_alias;
        off.is_offset = true;
      }
      rel->carries_element = rel->columns->size() < planned.ColumnCount();
    }
  }

  static bool Starred(const SelStmt& stmt, const SelSrc& s) {
    return rg::any_of(stmt.SelectList(), [&](const NamedExpr& item) {
      const Expr star = UnwrapValueTableStar(item.expression, false);
      return IsStarColumn(star) &&
             (AsCol(star).schema.empty() ||
              SourceMatchesQualifier(s, AsCol(star).schema));
    });
  }

  bool VisitRelation(const SelStmt& stmt,  // NOLINT(misc-no-recursion)
                     SelSrc* s, const CteScope& ctes, Frame* frame) {
    Relation rel{.name = s->unnest || s->is_lateral ? DependentSourceName(*s)
                                                    : SourceEffectiveName(*s),
                 .table = s->table,
                 .columns = nullopt,
                 .schema = {},
                 .element_slot = {},
                 .is_unnest = false,
                 .carries_element = false};
    bool changed = false;
    if (s->unnest) {
      changed = VisitExpr(&s->unnest, ctes, *frame);
      ResolveUnnest(*s, *frame, &rel);
    } else if (s->query) {
      changed =
          VisitChild(&s->query, ctes, s->is_lateral ? frame : frame->outer,
                     Starred(stmt, *s), &rel.columns);
      if (IsValueTable(*s->query)) {
        rel.columns.reset();
      }
      if (s->alias.empty()) {
        rel.name = "__tinylamb_repeated_" + to_string(next_alias_++);
      }
    } else {
      ResolveTable(*s, ctes, &rel);
    }
    if (s->sample.has_value() && s->sample->with_weight) {
      rel.columns.reset();
    }
    frame->relations.push_back(std::move(rel));
    return changed;
  }

  static void AppendStar(const Relation& rel, vector<NamedExpr>* star) {
    if (!rel.columns) {
      star->emplace_back("", ColumnValueExp(CN(rel.name, "*")));
      return;
    }
    for (const OutputColumn& c : *rel.columns) {
      star->emplace_back(c.name, ColumnValueExp(CN(rel.name, c.slot)));
    }
  }

  bool VisitSources(const SelStmt& stmt,  // NOLINT(misc-no-recursion)
                    vector<SelSrc>* list, const CteScope& ctes, Frame* frame,
                    Star* star) {
    bool changed = false;
    const size_t list_begin = frame->relations.size();
    for (SelSrc& s : *list) {
      Star right = vector<NamedExpr>{};
      if (s.nested_sources.empty()) {
        changed |= VisitRelation(stmt, &s, ctes, frame);
        AppendStar(frame->relations.back(), &*right);
      } else {
        changed |= VisitSources(stmt, &s.nested_sources, ctes, frame, &right);
      }
      if (s.using_columns.empty()) {
        changed |= VisitExpr(&s.join_condition, ctes, *frame);
      } else {
        for (const string& name : s.using_columns) {
          for (size_t i = list_begin; i < frame->relations.size(); ++i) {
            const Relation& r = frame->relations[i];
            if (r.columns &&
                rg::count_if(*r.columns, [&](const OutputColumn& c) {
                  return EqCi(c.name, name);
                }) > 1) {
              ambiguous_ = name;
            }
          }
        }
      }
      JoinStar(s, std::move(right), star);
    }
    return changed;
  }

  // Expands `item`, a star with EXCEPT or REPLACE; nullopt if a relation it
  // covers is unknown or a modifier names no column.
  static Star ExpandModifiedStar(const NamedExpr& item, const string& qualifier,
                                 const Frame& frame) {
    vector<NamedExpr> out;
    unordered_set<string> except, replace;
    for (const Relation& rel : frame.relations) {
      if (!qualifier.empty() && !frame.Covers(qualifier, rel)) {
        continue;
      }
      if (!rel.columns) {
        return nullopt;
      }
      // A modifier applies to every column of the name.
      StarModifiers modifiers = *item.star_modifiers;
      vector<Column> slots;
      unordered_map<string, string> names;
      for (const OutputColumn& c : *rel.columns) {
        slots.emplace_back(c.slot);
        names.emplace(c.slot, c.name);
        if (c.slot == c.name) {
          continue;
        }
        for (const string& target : item.star_modifiers->except_columns) {
          const size_t dot = target.find('.');
          const string prefix =
              dot == kNpos ? string() : target.substr(0, dot + 1);
          if (EqCi(string_view(target).substr(prefix.size()), c.name)) {
            modifiers.except_columns.push_back(prefix + c.slot);
          }
        }
        for (const StarReplaceItem& target :
             item.star_modifiers->replace_items) {
          if (EqCi(target.column, c.name)) {
            modifiers.replace_items.push_back({c.slot, target.expression});
          }
        }
      }
      NamedExpr slot_item = item;
      slot_item.star_modifiers =
          make_shared<const StarModifiers>(std::move(modifiers));
      const size_t begin = out.size();
      ExpandStarWithModifiers(slot_item, rel.name,
                              Schema(rel.name, std::move(slots)), &out, &except,
                              &replace);
      for (size_t i = begin; i < out.size(); ++i) {
        out[i].name = names.at(sr::ExplicitOrColumnOutputName(out[i]));
      }
    }
    const auto unmatched = [](const unordered_set<string>& resolved) {
      return [&](const string& name) {
        return !resolved.contains(AsciiToLower(name));
      };
    };
    if (rg::any_of(item.star_modifiers->except_columns, unmatched(except)) ||
        rg::any_of(item.star_modifiers->replace_items, unmatched(replace),
                   &StarReplaceItem::column) ||
        !ApplyStarColumnAliases(*item.star_modifiers, 0, &out).ok()) {
      return nullopt;
    }
    return out;
  }

  // Spells out the stars that need it, or all of them to separate the output of
  // `stmt` itself, and reports that output.
  bool RewriteSelectList(SelStmt* stmt, const Frame& frame, const Star& star,
                         bool merges_columns, bool separate, Columns* out) {
    vector<NamedExpr> spelled, kept;
    bool known = true, needs_spelling = false;
    for (const NamedExpr& item : stmt->SelectList()) {
      const Expr written = UnwrapValueTableStar(item.expression, false);
      if (!IsStarColumn(written)) {
        spelled.push_back(item);
        kept.push_back(item);
        continue;
      }
      const string& qualifier = AsCol(written).schema;
      const auto covers = [&](const Relation& rel) {
        return qualifier.empty() || frame.Covers(qualifier, rel);
      };
      Star expansion;
      if (item.star_modifiers) {
        NamedExpr bound_item = item;
        if (!item.star_modifiers->replace_items.empty()) {
          struct RenamedSlot {
            string rel;
            string slot;
            string display;
            bool ambiguous{false};
          };
          unordered_set<string> using_cols;
          sr::ForEachSource(stmt->Sources(), [&](const SelSrc& s) {
            for (const string& ucol : s.using_columns) {
              using_cols.insert(AsciiToLower(ucol));
            }
          });
          unordered_map<string, RenamedSlot> renamed_bare;
          unordered_set<string> unnest_rels;
          const auto record = [&](const string& written, const string& rel_name,
                                  const string& slot) {
            const string key = AsciiToLower(written);
            if (written.empty() || EqCi(written, slot) ||
                using_cols.contains(key)) {
              return;
            }
            auto [it, inserted] = renamed_bare.try_emplace(
                key,
                RenamedSlot{.rel = rel_name, .slot = slot, .display = written});
            if (!inserted) {
              it->second.ambiguous = true;
            }
          };
          for (const Relation& r : frame.relations) {
            if (!r.is_unnest) {
              continue;
            }
            unnest_rels.insert(AsciiToLower(r.name));
            if (!r.element_slot.empty()) {
              record(r.name, r.name, r.element_slot);
            }
            if (r.columns) {
              for (const OutputColumn& c : *r.columns) {
                if (c.is_offset) {
                  record(c.name, r.name, c.slot);
                }
              }
            }
          }
          if (!renamed_bare.empty()) {
            for (const Relation& other : frame.relations) {
              if (!other.columns) {
                for (auto& [_, entry] : renamed_bare) {
                  if (!EqCi(other.name, entry.rel)) {
                    entry.ambiguous = true;
                  }
                }
                continue;
              }
              for (auto& [_, entry] : renamed_bare) {
                if (entry.ambiguous || EqCi(other.name, entry.rel)) {
                  continue;
                }
                const bool has_col =
                    (other.is_unnest && EqCi(other.name, entry.display)) ||
                    rg::any_of(*other.columns, [&](const OutputColumn& c) {
                      return EqCi(c.name, entry.display);
                    });
                if (has_col) {
                  entry.ambiguous = true;
                }
              }
            }
            const OuterCapture cap = [&](const CN& c, Expr* out) {
              if (!c.schema.empty()) {
                if (unnest_rels.contains(AsciiToLower(c.schema))) {
                  *out = ColumnValueExp(c);
                  return true;
                }
                return false;
              }
              const auto it = renamed_bare.find(AsciiToLower(c.name));
              if (it == renamed_bare.end() || it->second.ambiguous) {
                return false;
              }
              *out = ColumnValueExp(CN(it->second.rel, it->second.slot));
              return true;
            };
            const auto bind_rep = [&](auto& self, const Expr& e) -> Expr {
              return MapExpression(
                  e, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
                  [&](const Expr& n) -> Expr {
                    if (n->Type() == TT::kQueryExp) {
                      const auto& q = n->AsQueryExpression();
                      shared_ptr<SelStmt> body = q.Query();
                      if (body) {
                        auto copy = make_shared<SelStmt>(*body);
                        BindOuterScopeInStatement(ctx_, copy.get(), cap, {}, {},
                                                  &inherited_ctes_);
                        body = std::move(copy);
                      }
                      auto cloned = make_shared<QueryExpression>(
                          std::move(body), self(self, q.Test()), q.Exists(),
                          q.Negated(), q.Op(), q.Mode());
                      cloned->SetArrayResult(q.ArrayResult());
                      cloned->SetArrayElementSqlType(q.ArrayElementSqlType());
                      return cloned;
                    }
                    if (!IsBareCol(n)) {
                      return n;
                    }
                    const string& name = AsCol(n).name;
                    const auto it = renamed_bare.find(AsciiToLower(name));
                    if (it == renamed_bare.end()) {
                      return n;
                    }
                    if (it->second.ambiguous) {
                      if (rg::all_of(frame.relations, [](const Relation& r) {
                            return r.columns.has_value();
                          })) {
                        ambiguous_ = name;
                      }
                      return n;
                    }
                    return ColumnValueExp(CN(it->second.rel, it->second.slot));
                  });
            };
            StarModifiers mods = *item.star_modifiers;
            bool changed = false;
            for (StarReplaceItem& r : mods.replace_items) {
              const Expr next = bind_rep(bind_rep, r.expression);
              if (next.get() != r.expression.get()) {
                r.expression = next;
                changed = true;
              }
            }
            if (changed) {
              bound_item.star_modifiers =
                  make_shared<const StarModifiers>(std::move(mods));
            }
          }
        }
        expansion = merges_columns && qualifier.empty()
                        ? ModifyStar(*bound_item.star_modifiers, star)
                        : ExpandModifiedStar(bound_item, qualifier, frame);
      } else if (qualifier.empty()) {
        expansion = star;
      } else {
        expansion.emplace();
        for (const Relation& rel :
             frame.relations | std::views::filter(covers)) {
          AppendStar(rel, &*expansion);
        }
      }
      if (!expansion) {
        known = false;
        spelled.push_back(item);
        kept.push_back(item);
        continue;
      }
      known &= rg::none_of(*expansion,
                           [](const NamedExpr& c) { return c.name.empty(); });
      if (rg::any_of(frame.relations, [&](const Relation& rel) {
            return covers(rel) && rel.NeedsSpelling();
          })) {
        needs_spelling = true;
        kept.insert(kept.end(), expansion->begin(), expansion->end());
      } else {
        kept.push_back(item);
      }
      spelled.insert(spelled.end(), std::make_move_iterator(expansion->begin()),
                     std::make_move_iterator(expansion->end()));
    }
    vector<string> names;
    for (const NamedExpr& item : spelled) {
      names.push_back(OutputName(item));
    }
    const auto by_name = [](const SetOperationMatch& m) {
      return m.by_name || m.corresponding;
    };
    if (known && separate && rg::none_of(stmt->Matches(), by_name) &&
        rg::any_of(names,
                   [&](const string& n) { return CountNamed(names, n) > 1; })) {
      for (const auto& term : stmt->OrderBy()) {
        if (!HasSetOps(*stmt) && !term.ordinal_resolved &&
            IsBareCol(term.expression) &&
            CountNamed(names, AsCol(term.expression).name) > 1) {
          ambiguous_ = AsCol(term.expression).name;
        }
      }
      vector<string> taken = names;
      vector<OutputColumn> columns;
      unordered_set<string> seen;
      for (size_t i = 0; i < names.size(); ++i) {
        const string base = CN(names[i]).name;
        string slot = base;
        if (!seen.insert(AsciiToLower(slot)).second) {
          for (size_t n = 2; CountNamed(taken, slot) > 0; ++n) {
            slot = base + "$" + to_string(n);
          }
          taken.push_back(slot);
        }
        spelled[i].name = slot;
        columns.push_back({names[i], std::move(slot)});
      }
      stmt->SetSelectList(std::move(spelled));
      *out = std::move(columns);
      return true;
    }
    if (out != nullptr && known &&
        // An unnamed expression is named by its plan.
        rg::none_of(spelled, [](const NamedExpr& item) {
          return sr::ExplicitOrColumnOutputName(item).empty();
        })) {
      out->emplace();
      for (string& name : names) {
        (*out)->push_back({name, name});
      }
    }
    if (needs_spelling) {
      stmt->SetSelectList(std::move(kept));
    }
    return needs_spelling;
  }

  bool VisitClauses(SelStmt* stmt, const CteScope& ctes,
                    const Frame& frame) {  // NOLINT(misc-no-recursion)
    bool any_changed = false;
    const auto visit = [&](auto exprs, auto member, auto set,
                           const vector<NamedExpr>* outputs) {
      bool changed = false;
      for (auto& e : exprs) {
        changed |= VisitExpr(&member(e), ctes, frame, outputs);
      }
      if (changed) {
        set(std::move(exprs));
        any_changed = true;
      }
    };
    const auto self = [](Expr& e) -> Expr& { return e; };
    const auto item_expr = [](auto& item) -> Expr& { return item.expression; };
    vector<NamedExpr> outputs = stmt->SelectList();
    bool select_changed = false;
    for (NamedExpr& item : outputs) {
      select_changed |= VisitExpr(&item.expression, ctes, frame, nullptr);
      if (item.star_modifiers) {
        StarModifiers modifiers = *item.star_modifiers;
        bool mod_changed = false;
        for (StarReplaceItem& r : modifiers.replace_items) {
          mod_changed |= VisitExpr(&r.expression, ctes, frame);
        }
        if (mod_changed) {
          item.star_modifiers =
              make_shared<const StarModifiers>(std::move(modifiers));
          select_changed = true;
        }
      }
    }
    if (select_changed) {
      stmt->SetSelectList(outputs);
      any_changed = true;
    }
    const auto visit_one = [&](const Expr& e, auto set,
                               const vector<NamedExpr>* names) {
      visit(
          vector<Expr>{e}, self,
          [&](vector<Expr> v) { set(std::move(v.front())); }, names);
    };
    visit_one(
        stmt->WhereClause(),
        [&](Expr e) { stmt->SetWhereClause(std::move(e)); }, nullptr);
    visit_one(
        stmt->Having(), [&](Expr e) { stmt->SetHaving(std::move(e)); },
        &outputs);
    visit_one(
        stmt->Qualify(), [&](Expr e) { stmt->SetQualify(std::move(e)); },
        &outputs);
    visit(
        stmt->DistinctOn(), self,
        [&](auto v) { stmt->SetDistinctOn(std::move(v)); }, &outputs);
    const vector<size_t> group_ordinals = stmt->GroupByOrdinals();
    visit(
        stmt->GroupBy(), self,
        [&](auto v) {
          stmt->SetGroupBy(std::move(v));
          if (!group_ordinals.empty()) {
            stmt->SetGroupByOrdinals(group_ordinals);
          }
        },
        &outputs);
    visit(
        stmt->GroupingSetKeys(), self,
        [&](auto v) {
          stmt->SetGroupingSets(std::move(v), stmt->GroupingSets());
        },
        &outputs);
    if (!HasSetOps(*stmt)) {
      visit(
          stmt->OrderBy(), item_expr,
          [&](auto v) { stmt->SetOrderBy(std::move(v)); }, &outputs);
    }
    return any_changed;
  }

  // Set operations take their column names from the first operand, which both
  // `stmt` and the tree hold.
  bool VisitOperands(SelStmt* stmt,  // NOLINT(misc-no-recursion)
                     const CteScope& ctes, const Frame* outer, bool separate) {
    const shared_ptr<SetOperationTree> tree = stmt->GetSetOperationTree();
    unordered_map<const SelStmt*, shared_ptr<SelStmt>> visited;
    bool changed = false;
    const auto visit = [&](shared_ptr<SelStmt>* operand, bool names_output) {
      const auto [it, inserted] = visited.try_emplace(operand->get(), *operand);
      if (inserted) {
        Columns unused;
        changed |= VisitChild(&it->second, ctes, outer, names_output, &unused);
      }
      *operand = it->second;
    };
    auto branches = stmt->UnionAll();
    for (auto& branch : branches) {
      visit(&branch, false);
    }
    auto copy = tree ? make_shared<SetOperationTree>(*tree)
                     : shared_ptr<SetOperationTree>();
    if (copy) {
      visit(&copy->first, separate && rg::none_of(copy->matches, [](auto& m) {
                            return m.by_name || m.corresponding;
                          }));
      for (auto& branch : copy->branches) {
        visit(&branch, false);
      }
    }
    if (!changed) {
      return false;
    }
    const auto kinds = stmt->SetOperationKinds();
    const auto matches = stmt->Matches();
    stmt->ClearUnionAll();
    for (size_t i = 0; i < branches.size(); ++i) {
      stmt->AddSetOperation(
          i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll,
          std::move(branches[i]),
          i < matches.size() ? matches[i] : SetOperationMatch{});
    }
    if (copy) {
      stmt->SetSetOperationTree(std::move(copy));
    }
    return true;
  }

  // Returns whether `stmt` changed. With `separate`, repeated output names of
  // `stmt` get distinct slots; `out`, if any, receives its output columns.
  bool Visit(SelStmt* stmt,
             const CteScope& outer_ctes,  // NOLINT(misc-no-recursion)
             const Frame* outer, bool separate, Columns* out) {
    CteScope ctes = outer_ctes;
    bool changed =
        !stmt->WithQueries().empty() && VisitCtes(stmt, &ctes, outer);
    Frame frame{.relations = {}, .outer = outer};
    Star star = vector<NamedExpr>{};
    vector<SelSrc> sources = stmt->Sources();
    bool sources_changed = VisitSources(*stmt, &sources, ctes, &frame, &star);
    changed |= VisitClauses(stmt, ctes, frame);
    bool merges_columns = false;
    sr::ForEachSource(sources, [&](const SelSrc& s) {
      merges_columns |= !s.using_columns.empty();
    });
    Columns first_out;
    Columns* report_out = out;
    if (HasSetOps(*stmt) && !stmt->OrderBy().empty() && report_out == nullptr) {
      report_out = &first_out;
    }
    if (RewriteSelectList(stmt, frame, star, merges_columns, separate,
                          report_out)) {
      changed = true;
      // The spelled-out columns name every relation.
      vector<const SelSrc*> leaves;
      AppendLeafSources(sources, &leaves);
      for (size_t i = 0; i < leaves.size(); ++i) {
        if (leaves[i]->query && leaves[i]->alias.empty()) {
          const_cast<SelSrc*>(leaves[i])->alias = frame.relations[i].name;
          sources_changed = true;
        }
      }
    }
    if (sources_changed) {
      stmt->SetSources(std::move(sources));
    }
    if (HasSetOps(*stmt)) {
      changed |= VisitOperands(stmt, ctes, outer, separate);
      if (!stmt->OrderBy().empty()) {
        // Set-operation ORDER BY sees the first operand's output, not its FROM.
        const Frame order_frame{
            .relations = {Relation{.name = "",
                                   .table = "",
                                   .columns = *report_out,
                                   .schema = {},
                                   .element_slot = {},
                                   .is_unnest = false,
                                   .carries_element = false}},
            .outer = outer};
        auto order_by = stmt->OrderBy();
        bool order_changed = false;
        for (auto& term : order_by) {
          order_changed |= VisitExpr(&term.expression, ctes, order_frame);
        }
        if (order_changed) {
          stmt->SetOrderBy(std::move(order_by));
          changed = true;
        }
      }
    }
    return changed || sources_changed;
  }

  TxnCtx& ctx_;
  uint64_t catalog_id_;
  const unordered_map<string, Plan>& inherited_ctes_;
  string ambiguous_;
  size_t next_alias_{0};
};
}  // namespace

StatusOr<Executor> SqlEngine::ExecuteUnnestSelect(
    const SelStmt& select, TxnCtx& ctx,
    const unordered_map<string, Plan>& derived_plans, Plan* derived_plan_out) {
  if (HasSetOps(select)) {
    return StatusError(
        SC::kNotImplemented,
        "set operations are not supported in ExecuteUnnestSelect");
  }
  // Sources already planned by the caller (CTE references, derived tables and
  // samples) join as opaque leaves; the statement no longer describes them.
  const auto planned_source = [&](const SelSrc& src) -> Plan {
    if (!src.query || src.unnest || src.is_lateral) {
      return nullptr;
    }
    const auto it = derived_plans.find(src.alias);
    return it != derived_plans.end() ? it->second : nullptr;
  };
  const auto relation_name = [](const SelSrc& src) {
    return src.unnest || src.query ? DependentSourceName(src)
                                   : SourceEffectiveName(src);
  };
  // Columns each FROM leaf contributes, qualified by its relation.
  const auto leaf_schema = [&](const SelSrc& src,
                               const vector<Column>& declared_fields,
                               bool isolate_unknown) -> Schema {
    const string rel = relation_name(src);
    if (const Plan planned = planned_source(src)) {
      return rd::QualifySchema(planned->GetSchema(), rel);
    }
    if (src.unnest) {
      return MakeUnnestPlannedSchema(src, ctx, declared_fields,
                                     isolate_unknown);
    }
    if (src.query) {
      return DependentSourceSchema(src, ctx);
    }
    if (select.IsRecursiveWith(src.table)) {
      const auto it = select.WithQueries().find(src.table);
      return it == select.WithQueries().end()
                 ? Schema(rel, {})
                 : MakeQualifiedNullSchema(rel, it->second->SelectList(),
                                           select.RecursiveDepthOf(src.table));
    }
    const auto found = ctx.GetTable(src.table);
    return found.HasValue() ? rd::QualifySchema(found.Value()->GetSchema(), rel)
                            : Schema(rel, {});
  };
  vector<SelSrc> sources = select.Sources();
  vector<const SelSrc*> leaves;
  AppendLeafSources(sources, &leaves);
  vector<Schema> leaf_schemas;
  leaf_schemas.reserve(leaves.size());
  vector<vector<Column>> leaf_declared_fields;
  leaf_declared_fields.reserve(leaves.size());
  vector<bool> leaf_isolate_unknown;
  leaf_isolate_unknown.reserve(leaves.size());
  vector<bool> leaf_was_unnamed;
  leaf_was_unnamed.reserve(leaves.size());
  vector<pair<string, const SelStmt*>> leaf_source_queries;
  leaf_source_queries.reserve(leaves.size());
  const UnnestTypeEnv unnest_env{.ctx = &ctx,
                                 .inherited_ctes = &inherited_shared_ctes_,
                                 .derived_plans = &derived_plans,
                                 .source_queries = &leaf_source_queries};
  unordered_set<string> seen_relations;
  for (const SelSrc* leaf : leaves) {
    if (leaf->sample.has_value()) {
      return StatusError(SC::kNotImplemented,
                         "TABLESAMPLE on this source is not supported in a "
                         "query with UNNEST or LATERAL");
    }
    const bool was_unnamed =
        leaf->unnest &&
        (IsUnnamedUnnest(*leaf) || leaf->alias.starts_with("$unnest"));
    vector<Column> declared =
        leaf->unnest
            ? DeclaredElementFields(leaf->unnest, leaf_schemas, unnest_env)
            : vector<Column>{};
    if (IsUnnamedUnnest(*leaf) && !declared.empty()) {
      NameStructUnnest(const_cast<SelSrc*>(leaf), leaf_schemas.size());
    }
    bool isolate_unknown = false;
    if (leaf->unnest && declared.empty()) {
      const Schema inferred = InferUnnestOutputSchema(*leaf, ctx);
      if (inferred.ColumnCount() == 0) {
        const UnnestShapeSlots islots = LocateUnnestShapeSlots(*leaf, inferred);
        isolate_unknown = !IsKnownScalarUnnest(leaf->unnest, leaf_schemas,
                                               unnest_env, inferred, islots);
      }
    }
    // Unaliased UNNESTs all go by "unnest"; only naming one is ambiguous.
    const string rel = relation_name(*leaf);
    if (!seen_relations.insert(AsciiToLower(rel)).second &&
        !(leaf->unnest && EqCi(rel, "unnest"))) {
      return StatusError(SC::kAmbiguousQuery,
                         "duplicate relation identity: " + rel);
    }
    leaf_schemas.push_back(leaf_schema(*leaf, declared, isolate_unknown));
    if (!leaf->unnest && leaf->query && !leaf->query->SelectList().empty()) {
      leaf_source_queries.emplace_back(rel, leaf->query.get());
    }
    leaf_declared_fields.push_back(std::move(declared));
    leaf_isolate_unknown.push_back(isolate_unknown);
    leaf_was_unnamed.push_back(was_unnamed);
  }

  // Rewrites `alias.field` references into UNNEST struct/proto element columns.
  struct UnnestAliasInfo {
    size_t leaf_index{0};
    string alias;
    string offset_alias;
    string element_slot;
    string offset_slot;
    Schema planned_schema;
    vector<string> direct_columns;
    vector<string> declared_fields;
    bool has_element{false};
    bool has_flattened_struct{false};
    bool unknown_element_shape{false};
    bool was_unnamed{false};
  };
  vector<UnnestAliasInfo> unnest_aliases;
  for (size_t li = 0; li < leaves.size(); ++li) {
    const SelSrc* src = leaves[li];
    if (!src->unnest) {
      continue;
    }
    const Schema inferred = InferUnnestOutputSchema(*src, ctx);
    const Schema& shape = leaf_schemas[li];
    const UnnestShapeSlots slots = LocateUnnestShapeSlots(*src, shape);
    UnnestAliasInfo info{
        .leaf_index = li,
        .alias = relation_name(*src),
        .offset_alias = src->offset_alias,
        .element_slot = slots.element
                            ? shape.GetColumn(*slots.element).Name().name
                            : relation_name(*src),
        .offset_slot = slots.offset ? shape.GetColumn(*slots.offset).Name().name
                                    : src->offset_alias,
        .planned_schema = Schema("", {}),
        .direct_columns = {},
        .declared_fields = {},
        .has_element = slots.element.has_value(),
        .has_flattened_struct = false,
        .unknown_element_shape = leaf_isolate_unknown[li],
        .was_unnamed = leaf_was_unnamed[li],
    };
    const bool renamed =
        (info.has_element && !EqCi(info.element_slot, info.alias)) ||
        (!info.offset_alias.empty() &&
         !EqCi(info.offset_slot, info.offset_alias));
    info.planned_schema = inferred.ColumnCount() > 0
                              ? inferred
                              : (renamed ? shape : Schema("", {}));
    if (inferred.ColumnCount() > 0) {
      for (size_t i = 0; i < inferred.ColumnCount(); ++i) {
        if ((slots.element && i == *slots.element) ||
            (slots.offset && i == *slots.offset)) {
          continue;
        }
        info.direct_columns.push_back(inferred.GetColumn(i).Name().name);
      }
      info.has_flattened_struct =
          !slots.is_proto && !info.direct_columns.empty();
    } else {
      for (const Column& f : leaf_declared_fields[li]) {
        info.declared_fields.push_back(f.Name().name);
      }
    }
    unnest_aliases.push_back(std::move(info));
  }
  vector<const UnnestAliasInfo*> leaf_unnest(leaves.size(), nullptr);
  UnnestDeclaredStructMap unnest_declared_map;
  for (const UnnestAliasInfo& info : unnest_aliases) {
    leaf_unnest[info.leaf_index] = &info;
    if (info.has_element && !leaf_declared_fields[info.leaf_index].empty()) {
      Column sc_col(CN(info.alias, info.element_slot), VT::kStruct);
      if (sc_col.SetNestedColumns(leaf_declared_fields[info.leaf_index]).ok()) {
        unnest_declared_map.entries.push_back(
            {.alias = info.alias,
             .elem_slot = info.element_slot,
             .struct_col = std::move(sc_col)});
      }
    }
  }
  const auto find_unnest_info =
      [&](string_view alias) -> const UnnestAliasInfo* {
    for (const UnnestAliasInfo& info : unnest_aliases) {
      if (EqCi(info.alias, alias)) {
        return &info;
      }
    }
    return nullptr;
  };
  const auto find_unnest_for_schema =
      [&](string_view schema, size_t first,
          size_t last) -> const UnnestAliasInfo* {
    for (const UnnestAliasInfo& info : unnest_aliases) {
      if (info.leaf_index >= first && info.leaf_index < last &&
          EqCi(info.alias, schema)) {
        return &info;
      }
    }
    if (EqCi(schema, "unnest")) {
      const UnnestAliasInfo* hit = nullptr;
      for (const UnnestAliasInfo& info : unnest_aliases) {
        if (info.leaf_index >= first && info.leaf_index < last &&
            info.was_unnamed) {
          if (hit != nullptr) {
            return nullptr;
          }
          hit = &info;
        }
      }
      return hit;
    }
    return nullptr;
  };
  const auto rewrite_unnest_col = [&](const CN& c, size_t first,
                                      size_t last) -> Expr {
    if (c.schema.empty() || c.schema == "*" || c.name == "*") {
      return nullptr;
    }
    const UnnestAliasInfo* info_ptr =
        find_unnest_for_schema(c.schema, first, last);
    if (info_ptr == nullptr) {
      return nullptr;
    }
    const UnnestAliasInfo& info = *info_ptr;
    const bool qualifier_remapped = !EqCi(c.schema, info.alias);
    if (rg::any_of(info.direct_columns,
                   [&](const auto& d) { return EqCi(d, c.name); })) {
      return qualifier_remapped ? ColumnValueExp(CN(info.alias, c.name))
                                : Expr{};
    }
    if (rg::any_of(info.declared_fields,
                   [&](const auto& f) { return EqCi(f, c.name); })) {
      return FunctionCallExp("__get_field_safe",
                             {ColumnValueExp(CN(info.alias, info.element_slot)),
                              ConstantValueExp(Value(string(c.name)))});
    }
    // Never turn a reference to the actual element or offset slot into a
    // struct-field read — including un-renamed unnamed `unnest.unnest` slots
    // emitted by `SELECT *` when `MakeUnnestPlannedSchema` skips isolating
    // `IsUnnamedUnnest`.
    if ((info.has_element && EqCi(info.element_slot, c.name)) ||
        (!info.offset_alias.empty() && EqCi(info.offset_slot, c.name))) {
      return qualifier_remapped ? ColumnValueExp(CN(info.alias, c.name))
                                : Expr{};
    }
    if (!info.unknown_element_shape) {
      if (info.has_element && (EqCi(info.alias, c.name) ||
                               (info.was_unnamed && EqCi("unnest", c.name)))) {
        return ColumnValueExp(CN(info.alias, info.element_slot));
      }
      if (!info.offset_alias.empty() && EqCi(info.offset_alias, c.name)) {
        return ColumnValueExp(CN(info.alias, info.offset_slot));
      }
    }
    // Flattened STRUCTs error on missing fields; dynamic/proto/unknown stay
    // `__get_field_safe` so `u.<offset>` and `k.<alias>` read struct fields
    // rather than hijacking the offset or whole-element slot. Split dotted
    // paths (e.g. `u.sub.k`) into nested accesses to match grouped lowering.
    const char* fn_name =
        info.has_flattened_struct ? "get_field" : "__get_field_safe";
    Expr cur = ColumnValueExp(CN(info.alias, info.element_slot));
    if (c.name.find('.') == kNpos) {
      return FunctionCallExp(
          fn_name, {std::move(cur), ConstantValueExp(Value(string(c.name)))});
    }
    string_view tail = c.name;
    while (!tail.empty()) {
      const size_t dot = tail.find('.');
      const string_view seg = dot == kNpos ? tail : tail.substr(0, dot);
      if (!seg.empty()) {
        cur = FunctionCallExp(
            fn_name, {std::move(cur), ConstantValueExp(Value(string(seg)))});
      }
      if (dot == kNpos) {
        break;
      }
      tail.remove_prefix(dot + 1);
    }
    return cur;
  };
  const auto rewrite_unnest_fields_range = [&](const Expr& expr, size_t first,
                                               size_t last) {
    return MapExpression(
        expr, [](const Expr&) { return true; },
        [&](const Expr& n) -> Expr {
          if (n->Type() != TT::kColumnValue) {
            return n;
          }
          Expr rw = rewrite_unnest_col(AsCol(n), first, last);
          return rw ? std::move(rw) : n;
        });
  };
  const auto rewrite_unnest_fields = [&](const Expr& expr) {
    return rewrite_unnest_fields_range(expr, 0, leaves.size());
  };

  // Names resolve to their first match from here on: qualify the bare ones that
  // one FROM item in [first, last) declares and reject those that several do.
  // `outputs`, if any, are the SELECT items whose names the clause may refer to
  // instead.
  struct BareResolution {
    optional<CN> owner;
    bool renamed{false};
    bool repeated{false};
  };
  const auto resolve_bare = [&](const string& name, size_t first,
                                size_t last) -> BareResolution {
    // GoogleSQL (name_scope.cc:278-299): a unique UNNEST range variable
    // (`WITH OFFSET` alias or explicit element alias) overrides implicit
    // value-table struct fields in either FROM order, while range-var vs
    // range-var, range-var vs regular column, regular column vs implicit
    // field, and implicit field vs implicit field stay ambiguous.
    size_t range_count = 0;
    optional<CN> range_owner;
    bool range_renamed = false;
    size_t regular_count = 0;
    optional<CN> regular_owner;
    bool regular_renamed = false;
    size_t implicit_count = 0;
    optional<CN> implicit_owner;
    bool implicit_renamed = false;
    for (size_t i = first; i < last; ++i) {
      if (const UnnestAliasInfo* info = leaf_unnest[i]) {
        if (!info->offset_alias.empty() && EqCi(info->offset_alias, name)) {
          ++range_count;
          range_owner = CN(info->alias, info->offset_slot);
          range_renamed = !EqCi(info->offset_slot, info->offset_alias);
        } else if (info->has_element && !info->was_unnamed &&
                   EqCi(info->alias, name)) {
          ++range_count;
          range_owner = CN(info->alias, info->element_slot);
          range_renamed = !EqCi(info->element_slot, info->alias);
        } else if (info->has_element && info->was_unnamed &&
                   EqCi(info->alias, name)) {
          ++regular_count;
          regular_owner = CN(info->alias, info->element_slot);
          regular_renamed = !EqCi(info->element_slot, info->alias);
        } else if (const Column* column = FindColumnCi(leaf_schemas[i], name)) {
          const string& found = column->Name().name;
          const bool internal_elem = info->has_element &&
                                     !EqCi(info->element_slot, info->alias) &&
                                     EqCi(found, info->element_slot);
          const bool internal_off =
              !info->offset_alias.empty() &&
              !EqCi(info->offset_slot, info->offset_alias) &&
              EqCi(found, info->offset_slot);
          if (!internal_elem && !internal_off) {
            if (info->has_flattened_struct) {
              ++implicit_count;
              implicit_owner = column->Name();
              implicit_renamed = false;
            } else {
              ++regular_count;
              regular_owner = column->Name();
              regular_renamed = false;
            }
          }
        } else if (info->has_element && !info->declared_fields.empty()) {
          size_t field_hits = 0;
          string matched_field;
          for (const string& f : info->declared_fields) {
            if (EqCi(f, name)) {
              ++field_hits;
              matched_field = f;
            }
          }
          if (field_hits > 0) {
            implicit_count += field_hits;
            if (field_hits == 1) {
              implicit_owner = CN(info->alias, std::move(matched_field));
              implicit_renamed = true;
            }
          }
        }
      } else if (const Column* column = FindColumnCi(leaf_schemas[i], name)) {
        ++regular_count;
        regular_owner = column->Name();
        regular_renamed = false;
      }
    }
    BareResolution res;
    if (range_count == 1 && regular_count == 0) {
      res.owner = std::move(range_owner);
      res.renamed = range_renamed || implicit_count > 0;
    } else if (range_count + regular_count + implicit_count == 1) {
      if (regular_count == 1) {
        res.owner = std::move(regular_owner);
        res.renamed = regular_renamed;
      } else {
        res.owner = std::move(implicit_owner);
        res.renamed = implicit_renamed;
      }
    } else if (range_count + regular_count + implicit_count > 1) {
      res.repeated = true;
    }
    return res;
  };
  const auto make_outer_unnest_capture = [&](size_t first,
                                             size_t last) -> OuterCapture {
    return [&, first, last](const CN& c, Expr* out) -> bool {
      if (!c.schema.empty()) {
        if (find_unnest_for_schema(c.schema, first, last) != nullptr) {
          Expr rw = rewrite_unnest_col(c, first, last);
          *out = rw ? std::move(rw) : ColumnValueExp(c);
          return true;
        }
        return false;
      }
      const BareResolution res = resolve_bare(c.name, first, last);
      if (!res.repeated && res.owner && res.renamed) {
        Expr rw = rewrite_unnest_col(*res.owner, first, last);
        *out = rw ? std::move(rw) : ColumnValueExp(*res.owner);
        return true;
      }
      return false;
    };
  };
  string ambiguous;
  const auto bind_bare_names = [&](const Expr& root, size_t first, size_t last,
                                   const vector<NamedExpr>* outputs,
                                   bool rewrite_all = true) -> Expr {
    const auto visit = [&](auto& self, const Expr& e) -> Expr {
      return MapExpression(
          e, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
          [&](const Expr& n) -> Expr {
            if (n->Type() == TT::kQueryExp) {
              const auto& q = n->AsQueryExpression();
              Expr new_test = self(self, q.Test());
              shared_ptr<SelStmt> body = q.Query();
              if (body && !unnest_aliases.empty()) {
                auto copy = make_shared<SelStmt>(*body);
                BindOuterScopeInStatement(
                    ctx, copy.get(), make_outer_unnest_capture(first, last), {},
                    {}, &inherited_shared_ctes_);
                body = std::move(copy);
              }
              if (body.get() == q.Query().get() &&
                  new_test.get() == q.Test().get()) {
                return n;
              }
              auto cloned = make_shared<QueryExpression>(
                  std::move(body), std::move(new_test), q.Exists(), q.Negated(),
                  q.Op(), q.Mode());
              cloned->SetArrayResult(q.ArrayResult());
              cloned->SetArrayElementSqlType(q.ArrayElementSqlType());
              return cloned;
            }
            if (!IsBareCol(n) || AsCol(n).name == "*") {
              return n;
            }
            const string& name = AsCol(n).name;
            const BareResolution res = resolve_bare(name, first, last);
            if (!res.repeated) {
              if (!res.owner || (!rewrite_all && !res.renamed)) {
                return n;
              }
              if (!rewrite_all && outputs != nullptr &&
                  HasNonIdentitySelectAlias(*outputs, name)) {
                return n;
              }
              if (Expr rw = rewrite_unnest_col(*res.owner, first, last)) {
                return rw;
              }
              return ColumnValueExp(*res.owner);
            }
            if (outputs == nullptr ||
                rg::count_if(*outputs, [&](const NamedExpr& item) {
                  return EqCi(sr::ExplicitOrColumnOutputName(item), name);
                }) != 1) {
              ambiguous = name;
            }
            return n;
          });
    };
    return visit(visit, root);
  };
  const auto bind_from = [&](auto& self, vector<SelSrc>* list,
                             size_t* next) -> void {
    const size_t first = *next;
    for (SelSrc& src : *list) {
      if (src.nested_sources.empty()) {
        if (src.unnest) {
          if (!unnest_aliases.empty()) {
            src.unnest = rewrite_unnest_fields_range(src.unnest, first, *next);
          }
          src.unnest = bind_bare_names(src.unnest, first, *next, nullptr);
        } else if (src.is_lateral && src.query && !planned_source(src) &&
                   !unnest_aliases.empty()) {
          auto qcopy = make_shared<SelStmt>(*src.query);
          BindOuterScopeInStatement(ctx, qcopy.get(),
                                    make_outer_unnest_capture(first, *next), {},
                                    {}, &inherited_shared_ctes_);
          src.query = std::move(qcopy);
        }
        ++*next;
      } else {
        self(self, &src.nested_sources, next);
      }
      if (!unnest_aliases.empty()) {
        src.join_condition =
            rewrite_unnest_fields_range(src.join_condition, 0, *next);
      }
      src.join_condition =
          bind_bare_names(src.join_condition, first, *next, nullptr);
    }
  };
  const auto ambiguous_name = [&] {
    return StatusError(SC::kAmbiguousQuery, "ambiguous column " + ambiguous);
  };
  size_t bound_leaves = 0;
  bind_from(bind_from, &sources, &bound_leaves);
  leaves.clear();
  AppendLeafSources(sources, &leaves);
  Expr bound_where = bind_bare_names(select.WhereClause(), 0, leaves.size(),
                                     nullptr, /*rewrite_all=*/false);
  if (!ambiguous.empty()) {
    return ambiguous_name();
  }

  LogicalPlanBuilder builder;
  size_t unnest_idx = 0, apply_idx = 0, rec_cte_idx = 0;
  // Relations readable without a row of the preceding FROM items.
  const auto is_plain_leaf = [&](const SelSrc& src) {
    return !src.unnest && (!src.query || planned_source(src)) &&
           !select.IsRecursiveWith(src.table);
  };
  const auto build_plain_leaf = [&](const SelSrc& src) -> LogicalNodePtr {
    const string rel = relation_name(src);
    if (const Plan planned = planned_source(src)) {
      return builder.Derived(rel, planned);
    }
    return builder.Scan(rel, src.table);
  };
  // Appends a source that is evaluated per row of `current`.
  const auto append_dependent =
      [&](LogicalNodePtr current,
          const SelSrc& src) -> StatusOr<LogicalNodePtr> {
    const string rel = relation_name(src);
    if (src.unnest) {
      if (!select.WithQueries().empty() && rd::ContainsQuery(src.unnest)) {
        return StatusError(SC::kNotImplemented,
                           "UNNEST subquery over an unplanned CTE");
      }
      if (IsRightOrFull(src.join_type)) {
        return StatusError(SC::kNotImplemented,
                           "RIGHT/FULL JOIN of a correlated UNNEST");
      }
      if (!current) {
        current = builder.DummyScan();
      }
      const UnnestAliasInfo* uinfo = find_unnest_info(rel);
      const string elem_slot = uinfo != nullptr ? uinfo->element_slot : rel;
      const string off_slot =
          uinfo != nullptr ? uinfo->offset_slot : src.offset_alias;
      if (src.join_type == JT::kLeft && src.join_condition) {
        // The condition selects elements before NULL extension.
        const string inner_rel = "$apply_elem";
        const string inner_off = "$apply_offset";
        SelSrc elements = src;
        elements.alias = inner_rel;
        elements.offset_alias = src.offset_alias.empty() ? "" : inner_off;
        elements.join_type = JT::kCross;
        elements.join_condition = nullptr;
        auto body = make_shared<SelStmt>();
        vector<NamedExpr> items{
            NamedExpr(elem_slot, ColumnValueExp(CN(inner_rel)))};
        if (!src.offset_alias.empty()) {
          items.emplace_back(off_slot, ColumnValueExp(CN(inner_off)));
        }
        Schema output = MakeQualifiedNullSchema(rel, items);
        body->SetSelectList(std::move(items));
        body->SetSources({std::move(elements)});
        Expr apply_cond = src.join_condition;
        // HighOp::kApply exposes only the outer row to predicate subqueries,
        // so push a subquery-bearing ON condition into `body`'s WHERE where
        // `$apply_elem` and `$apply_offset` are in scope before LEFT NULL pad.
        if (rd::ContainsQuery(apply_cond)) {
          const OuterCapture map_to_inner = [&](const CN& c,
                                                Expr* out) -> bool {
            if (c.schema.empty() || !EqCi(c.schema, rel)) {
              return false;
            }
            if (!src.offset_alias.empty() && EqCi(c.name, off_slot)) {
              *out = ColumnValueExp(CN("", inner_off));
              return true;
            }
            if (EqCi(c.name, elem_slot)) {
              *out = ColumnValueExp(CN("", inner_rel));
              return true;
            }
            return false;
          };
          const auto map_expr = [&](auto& self, const Expr& e) -> Expr {
            return MapExpression(
                e, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
                [&](const Expr& n) -> Expr {
                  if (n->Type() == TT::kQueryExp) {
                    const auto& q = n->AsQueryExpression();
                    Expr new_test = self(self, q.Test());
                    shared_ptr<SelStmt> qbody = q.Query();
                    if (qbody) {
                      auto copy = make_shared<SelStmt>(*qbody);
                      BindOuterScopeInStatement(ctx, copy.get(), map_to_inner,
                                                {}, {},
                                                &inherited_shared_ctes_);
                      qbody = std::move(copy);
                    }
                    auto cloned = make_shared<QueryExpression>(
                        std::move(qbody), std::move(new_test), q.Exists(),
                        q.Negated(), q.Op(), q.Mode());
                    cloned->SetArrayResult(q.ArrayResult());
                    cloned->SetArrayElementSqlType(q.ArrayElementSqlType());
                    return cloned;
                  }
                  if (IsCol(n)) {
                    Expr mapped;
                    if (map_to_inner(AsCol(n), &mapped)) {
                      return mapped;
                    }
                  }
                  return n;
                });
          };
          body->SetWhereClause(map_expr(map_expr, apply_cond));
          apply_cond.reset();
        }
        return builder.Apply(std::move(current), rel, JoinKind::kLeftOuter,
                             std::move(apply_cond), std::move(body),
                             std::move(output),
                             "apply_" + to_string(apply_idx++));
      }
      return builder.Unnest(std::move(current), src.unnest,
                            src.join_type == JT::kLeft, rel, src.offset_alias,
                            uinfo != nullptr
                                ? uinfo->planned_schema
                                : InferUnnestOutputSchema(src, ctx),
                            "unnest_" + to_string(unnest_idx++));
    }
    if (src.query) {
      // ApplyExecutor runs with an empty CTE map.
      if (!select.WithQueries().empty()) {
        return StatusError(SC::kNotImplemented,
                           "derived source over an unplanned CTE");
      }
      if (!current) {
        current = builder.DummyScan();
      }
      const JoinKind jk = src.join_type == JT::kLeft    ? JoinKind::kLeftOuter
                          : src.join_type == JT::kRight ? JoinKind::kRightOuter
                          : src.join_type == JT::kFull  ? JoinKind::kFullOuter
                                                        : JoinKind::kInner;
      return builder.Apply(
          std::move(current), rel, jk, src.join_condition, src.query,
          MakeQualifiedNullSchema(rel, src.query->SelectList()),
          "apply_" + to_string(apply_idx++));
    }
    const string& cte_name = src.table;
    const auto it = select.WithQueries().find(cte_name);
    if (it == select.WithQueries().end()) {
      return Status::kUnknown;
    }
    if (current != nullptr || !RecursiveCteLiftable(select, cte_name)) {
      return StatusError(
          SC::kNotImplemented,
          "recursive CTE " + cte_name + " needs the dependency-ordered route");
    }
    const RecursiveDepthSpec* depth = select.RecursiveDepthOf(cte_name);
    return builder.RecursiveCte(
        rel, cte_name, it->second,
        InferRecursiveCteAnchorSchema(ctx, cte_name, rel, *it->second, depth,
                                      inherited_shared_ctes_,
                                      &select.WithQueries(), &select),
        depth != nullptr ? optional<RecursiveDepthSpec>(*depth) : nullopt,
        "rec_cte_" + to_string(rec_cte_idx++));
  };
  // Joins a FROM list left to right, as its text associates.
  const auto build_in_order =
      [&](auto& self, const vector<SelSrc>& srcs) -> StatusOr<LogicalNodePtr> {
    LogicalNodePtr current;
    for (const SelSrc& src : srcs) {
      const bool nested = !src.nested_sources.empty();
      if (!nested && !is_plain_leaf(src)) {
        StatusOr<LogicalNodePtr> appended =
            append_dependent(std::move(current), src);
        if (!appended.HasValue()) {
          return appended.GetStatus();
        }
        current = appended.MoveValue();
        if (src.unnest && src.join_type != JT::kLeft && src.join_condition) {
          current = builder.Select(std::move(current), src.join_condition);
        }
        continue;
      }
      LogicalNodePtr right;
      if (nested) {
        StatusOr<LogicalNodePtr> built = self(self, src.nested_sources);
        if (!built.HasValue()) {
          return built.GetStatus();
        }
        right = built.MoveValue();
      } else {
        right = build_plain_leaf(src);
      }
      if (!current) {
        current = std::move(right);
        continue;
      }
      const Expr& on = src.join_condition;
      if (IsOuterJoinType(src.join_type)) {
        current = builder.Join(std::move(current), std::move(right),
                               cascades::LogicalOperator::kOuterJoin,
                               OuterJoinKindCode(src.join_type),
                               on ? on : ConstantValueExp(Value(true)));
      } else if (on) {
        current = builder.Join(std::move(current), std::move(right),
                               cascades::LogicalOperator::kJoin, 0, on);
      } else {
        current = builder.CrossJoin(std::move(current), std::move(right));
      }
    }
    return current;
  };

  bool has_using = false;
  sr::ForEachSource(select.Sources(), [&](const SelSrc& src) {
    has_using |= !src.using_columns.empty();
  });
  if (has_using) {
    return StatusError(SC::kNotImplemented,
                       "USING join over this UNNEST or LATERAL shape");
  }
  for (const SelSrc* leaf : leaves) {
    if (is_plain_leaf(*leaf) && !planned_source(*leaf) &&
        select.WithQueries().contains(leaf->table)) {
      return StatusError(SC::kNotImplemented,
                         "CTE " + leaf->table + " could not be planned");
    }
  }
  // Inner joins commute with the dependent sources that follow them, so join
  // the plain relations first and leave their ON conditions to the filter,
  // where join enumeration sees them. Other shapes keep the written order.
  const bool written_order = rg::any_of(sources, [&](const SelSrc& src) {
    return !src.nested_sources.empty() || IsRightOrFull(src.join_type) ||
           (src.join_type == JT::kLeft && is_plain_leaf(src));
  });
  LogicalNodePtr current;
  Expr filter_pred = rewrite_unnest_fields(bound_where);
  if (written_order) {
    StatusOr<LogicalNodePtr> built = build_in_order(build_in_order, sources);
    if (!built.HasValue()) {
      return built.GetStatus();
    }
    current = built.MoveValue();
  } else {
    for (const SelSrc* leaf : leaves) {
      if (is_plain_leaf(*leaf)) {
        LogicalNodePtr node = build_plain_leaf(*leaf);
        current = current
                      ? builder.CrossJoin(std::move(current), std::move(node))
                      : std::move(node);
      }
    }
    for (const SelSrc* leaf : leaves) {
      if (!is_plain_leaf(*leaf)) {
        StatusOr<LogicalNodePtr> appended =
            append_dependent(std::move(current), *leaf);
        if (!appended.HasValue()) {
          return appended.GetStatus();
        }
        current = appended.MoveValue();
      }
      const bool applied_on =
          leaf->unnest ? leaf->join_type == JT::kLeft : !is_plain_leaf(*leaf);
      if (leaf->join_condition && !applied_on) {
        filter_pred = filter_pred ? BinaryExpressionExp(filter_pred, BO::kAnd,
                                                        leaf->join_condition)
                                  : leaf->join_condition;
      }
    }
  }
  if (!current) {
    current = builder.DummyScan();
  }
  if (filter_pred) {
    current =
        builder.Select(std::move(current), std::move(filter_pred), "selection");
  }

  const auto optimize_logical = [&]() -> StatusOr<Plan> {
    OptimizerOptions opt_options = BuildOptimizerOptions();
    {
      vector<string> q_phys;
      q_phys.reserve(builder.BaseTables().size());
      for (const auto& [rel, phys] : builder.BaseTables()) {
        (void)rel;
        q_phys.push_back(phys);
      }
      bool has_any_mv = false;
      PopulateMatViewCandidates(ctx, q_phys, &opt_options, &has_any_mv);
      if (has_any_mv) {
        clear_plan_cache_candidate();
      }
    }
    // All callers may wrap the resulting plan in enclosing Projection/GroupBy/
    // Window/QUALIFY/DISTINCT ON outside the Memo; disable outer_to_anti
    // because AncestorsAllowAntiJoin treats empty ancestors as allowing it.
    opt_options.disabled_rbo_passes.insert("outer_to_anti");
    if (ce_feedback_ != nullptr && database_ != nullptr &&
        !ctx.HasUncommittedStatsUpdate()) {
      for (const auto& [rel, phys] : builder.BaseTables()) {
        (void)rel;
        if (auto t = ctx.GetTable(phys); t.HasValue() && t.Value() != nullptr) {
          const string lower = AsciiToLower(t.Value()->GetSchema().Name());
          SyncTableCeFeedbackEpochs(ce_feedback_.get(), database_, lower,
                                    database_->TableStatsEpoch(lower));
        }
      }
    }
    LogicalQuery lq = builder.Finish(std::move(current));
    lq.root_required.access_method = opt_options.access_method;
    auto res = Optimizer::OptimizeLogical(std::move(lq), ctx, opt_options);
    if (!res.HasValue()) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      const Status& st = res.GetStatus();
      if (st.GetCode() == SC::kQueryCanceled ||
          st.GetCode() == SC::kMemoryLimitExceeded ||
          st.GetCode() == SC::kNoSpace || st.GetCode() == SC::kNotExists ||
          st.GetCode() == SC::kAmbiguousQuery) {
        return st;
      }
      LOG(WARN) << "OptimizeLogical (unnest) failed: " << ToString(st);
      return Status::kNotImplemented;
    }
    return std::move(res.Value().plan);
  };
  const auto fail_optimize = [&](const Status& st, const char* fallback_msg) {
    if (st.GetCode() != SC::kNotImplemented) {
      last_error_ = st.GetMessage().empty() ? StrOf(st) : st.GetMessage();
      return st;
    }
    return FailCode(&last_error_, Status::kNotImplemented, fallback_msg);
  };

  // Expand `*` and `rel.*` in FROM order; other items keep their places.
  vector<NamedExpr> select_items;
  if (rg::none_of(select.SelectList(), [](const NamedExpr& i) {
        return IsStarColumn(UnwrapValueTableStar(i.expression, false));
      })) {
    select_items = select.SelectList();
  } else {
    vector<Schema> star_schemas = leaf_schemas;
    for (size_t i = 0; i < leaves.size(); ++i) {
      if (leaves[i]->unnest) {
        star_schemas[i] = UnnestStarSchema(*leaves[i], leaf_schemas[i],
                                           leaf_declared_fields[i]);
      }
    }
    for (const NamedExpr& item : select.SelectList()) {
      const Expr star = UnwrapValueTableStar(item.expression, false);
      if (!IsStarColumn(star)) {
        select_items.push_back(item);
        continue;
      }
      const string& qualifier = AsCol(star).schema;
      NamedExpr bound_item = item;
      if (item.star_modifiers && !item.star_modifiers->replace_items.empty()) {
        StarModifiers bound_mods = *item.star_modifiers;
        bool mods_changed = false;
        for (StarReplaceItem& target : bound_mods.replace_items) {
          const Expr next = bind_bare_names(target.expression, 0, leaves.size(),
                                            nullptr, /*rewrite_all=*/false);
          if (next.get() != target.expression.get()) {
            target.expression = next;
            mods_changed = true;
          }
        }
        if (!ambiguous.empty()) {
          return ambiguous_name();
        }
        if (mods_changed) {
          bound_item.star_modifiers =
              make_shared<const StarModifiers>(std::move(bound_mods));
        }
      }
      const size_t star_begin = select_items.size();
      unordered_set<string> resolved_except, resolved_replace;
      for (size_t i = 0; i < leaves.size(); ++i) {
        if (!qualifier.empty() && !EqCi(relation_name(*leaves[i]), qualifier) &&
            !SourceMatchesQualifier(*leaves[i], qualifier)) {
          continue;
        }
        const UnnestAliasInfo* uinfo = leaf_unnest[i];
        const bool has_off = leaves[i]->unnest &&
                             !leaves[i]->offset_alias.empty() &&
                             star_schemas[i].ColumnCount() > 0;
        const size_t off_idx =
            has_off ? star_schemas[i].ColumnCount() - 1 : kNpos;
        const string off_slot =
            has_off ? star_schemas[i].GetColumn(off_idx).Name().name : string();
        const bool renamed_off =
            has_off && !EqCi(off_slot, leaves[i]->offset_alias);
        const size_t elem_idx =
            (uinfo != nullptr && uinfo->has_element &&
             !uinfo->has_flattened_struct && uinfo->declared_fields.empty() &&
             star_schemas[i].ColumnCount() > 0 &&
             EqCi(star_schemas[i].GetColumn(0).Name().name,
                  uinfo->element_slot))
                ? 0
                : kNpos;
        const string elem_slot =
            elem_idx != kNpos ? uinfo->element_slot : string();
        const bool renamed_elem =
            elem_idx != kNpos && !EqCi(elem_slot, uinfo->alias);
        if (bound_item.star_modifiers) {
          NamedExpr slot_item = bound_item;
          vector<pair<string, string>> mirrored_except, mirrored_replace;
          if (renamed_off || renamed_elem) {
            StarModifiers modifiers = *bound_item.star_modifiers;
            const auto mirror = [&](const string& written, const string& slot) {
              for (const string& target :
                   bound_item.star_modifiers->except_columns) {
                const size_t dot = target.find('.');
                const string prefix =
                    dot == kNpos ? string() : target.substr(0, dot + 1);
                if (EqCi(string_view(target).substr(prefix.size()), written)) {
                  modifiers.except_columns.push_back(prefix + slot);
                  mirrored_except.emplace_back(AsciiToLower(prefix + slot),
                                               AsciiToLower(target));
                }
              }
              for (const StarReplaceItem& target :
                   bound_item.star_modifiers->replace_items) {
                if (EqCi(target.column, written)) {
                  modifiers.replace_items.push_back({slot, target.expression});
                  mirrored_replace.emplace_back(AsciiToLower(slot),
                                                AsciiToLower(target.column));
                }
              }
            };
            if (renamed_off) {
              mirror(leaves[i]->offset_alias, off_slot);
            }
            if (renamed_elem) {
              mirror(uinfo->alias, elem_slot);
            }
            slot_item.star_modifiers =
                make_shared<const StarModifiers>(std::move(modifiers));
          }
          const size_t begin = select_items.size();
          ExpandStarWithModifiers(slot_item, relation_name(*leaves[i]),
                                  star_schemas[i], &select_items,
                                  &resolved_except, &resolved_replace);
          for (const auto& [synth, orig] : mirrored_except) {
            if (resolved_except.erase(synth) > 0) {
              resolved_except.insert(orig);
            }
          }
          for (const auto& [synth, orig] : mirrored_replace) {
            if (resolved_replace.erase(synth) > 0) {
              resolved_replace.insert(orig);
            }
          }
          // Reading an element field would lose the name.
          for (size_t k = begin; k < select_items.size(); ++k) {
            select_items[k].name =
                sr::ExplicitOrColumnOutputName(select_items[k]);
            if (renamed_off && EqCi(select_items[k].name, off_slot)) {
              select_items[k].name = leaves[i]->offset_alias;
            } else if (renamed_elem && EqCi(select_items[k].name, elem_slot)) {
              select_items[k].name = uinfo->alias;
            }
          }
          continue;
        }
        for (size_t c = 0; c < star_schemas[i].ColumnCount(); ++c) {
          const CN& name = star_schemas[i].GetColumn(c).Name();
          const string& display =
              c == off_idx
                  ? leaves[i]->offset_alias
                  : (c == elem_idx && renamed_elem ? uinfo->alias : name.name);
          select_items.emplace_back(display, ColumnValueExp(name));
        }
      }
      if (item.star_modifiers) {
        if (!CheckStarModifiers(*item.star_modifiers, resolved_except,
                                resolved_replace, &last_error_)) {
          return Status::kInvalidArgument;
        }
        if (const Status st = ApplyStarColumnAliases(*item.star_modifiers,
                                                     star_begin, &select_items);
            !st.ok()) {
          last_error_ = st.GetMessage();
          return st;
        }
      }
    }
    ClearResultMeta(result_column_names_, result_column_types_,
                    result_columns_);
    result_column_names_.reserve(select_items.size());
    for (const NamedExpr& item : select_items) {
      result_column_names_.push_back(item.name.empty() && item.expression
                                         ? item.expression->ToString()
                                         : item.name);
    }
  }

  if (rd::HasWindowFunctions(select) || select.Qualify() != nullptr ||
      select.HasDistinctOn()) {
    const StatusOr<Plan> core_plan_or = optimize_logical();
    if (!core_plan_or.HasValue()) {
      return fail_optimize(core_plan_or.GetStatus(),
                           "cascades unnest core optimization failed");
    }
    const Plan& core_plan = core_plan_or.Value();
    const Schema& core_schema = core_plan->GetSchema();
    string core_alias = "__tinylamb_unnest_core";
    while (inherited_shared_ctes_.contains(core_alias)) {
      core_alias.push_back('_');
    }
    // The core becomes a single relation, so columns that shared a name across
    // FROM items need distinct ones; references are respelled to match.
    unordered_map<string, size_t> name_uses;
    for (size_t i = 0; i < core_schema.ColumnCount(); ++i) {
      ++name_uses[AsciiToLower(core_schema.GetColumn(i).Name().name)];
    }
    vector<string> core_names;
    core_names.reserve(core_schema.ColumnCount());
    vector<NamedExpr> core_items;
    core_items.reserve(core_schema.ColumnCount());
    unordered_set<string> projected;
    for (size_t i = 0; i < core_schema.ColumnCount(); ++i) {
      const CN& cn = core_schema.GetColumn(i).Name();
      core_names.push_back(name_uses[AsciiToLower(cn.name)] > 1
                               ? cn.name + "$" + to_string(i)
                               : cn.name);
      // No reference can tell two columns of one full name apart.
      if (projected.insert(AsciiToLower(cn.ToString())).second) {
        core_items.emplace_back(core_names.back(), ColumnValueExp(cn));
      }
    }
    const bool has_duplicate_names =
        name_uses.size() < core_schema.ColumnCount();
    const auto count_core_matches = [&](const CN& c, size_t* hit) {
      size_t matches = 0;
      for (size_t i = 0; i < core_schema.ColumnCount(); ++i) {
        const CN& cn = core_schema.GetColumn(i).Name();
        if (EqCi(cn.name, c.name) &&
            (c.schema.empty() ||
             EqCi(cn.schema.empty() ? core_schema.Name() : cn.schema,
                  c.schema))) {
          *hit = i;
          ++matches;
        }
      }
      return matches;
    };
    const OuterCapture core_column = [&](const CN& c, Expr* out) {
      size_t hit = 0;
      if (count_core_matches(c, &hit) != 1) {
        return false;
      }
      *out = ColumnValueExp(CN(core_alias, core_names[hit]));
      return true;
    };
    const vector<NamedExpr> original_window_select_items = select_items;
    const auto respell = [&](const Expr& root, bool sees_aliases) -> Expr {
      const auto visit = [&](auto& self, const Expr& e) -> Expr {
        return MapExpression(
            e, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
            [&](const Expr& n) -> Expr {
              if (n->Type() == TT::kQueryExp) {
                const auto& q = n->AsQueryExpression();
                auto body = q.Query() ? make_shared<SelStmt>(*q.Query())
                                      : shared_ptr<SelStmt>();
                BindOuterScopeInStatement(ctx, body.get(), core_column, {}, {},
                                          &inherited_shared_ctes_);
                auto bound = make_shared<QueryExpression>(
                    std::move(body), self(self, q.Test()), q.Exists(),
                    q.Negated(), q.Op(), q.Mode());
                bound->SetArrayResult(q.ArrayResult());
                bound->SetArrayElementSqlType(q.ArrayElementSqlType());
                return bound;
              }
              if (n->Type() != TT::kColumnValue || AsCol(n).name == "*") {
                return n;
              }
              const CN& c = AsCol(n);
              if (c.schema.empty() && c.name.find('.') == kNpos) {
                size_t hit = 0;
                if (count_core_matches(c, &hit) > 1 &&
                    (!sees_aliases ||
                     !FindSelectAlias(select.SelectList(), c.name))) {
                  ambiguous = c.name;
                }
                return n;
              }
              const Expr bound = BindOuterColumn(c, core_column);
              return bound ? bound : n;
            });
      };
      return visit(visit,
                   bind_bare_names(
                       rewrite_unnest_fields(root), 0, leaves.size(),
                       sees_aliases ? &original_window_select_items : nullptr,
                       /*rewrite_all=*/false));
    };

    SelStmt outer(select);
    // Name items before respelling them so output names stay as written.
    const bool display_names =
        derived_plan_out == nullptr &&
        result_column_names_.size() == select_items.size();
    for (size_t i = 0; i < select_items.size(); ++i) {
      NamedExpr& item = select_items[i];
      if (item.name.empty()) {
        item.name = display_names ? result_column_names_[i]
                                  : sr::ExplicitOrColumnOutputName(item);
      }
      item.expression = respell(item.expression, false);
    }
    outer.SetSelectList(std::move(select_items));
    outer.SetWhereClause(nullptr);
    outer.SetHaving(respell(select.Having(), true));
    outer.SetQualify(respell(select.Qualify(), true));
    const auto respell_all = [&](vector<Expr> exprs) {
      for (Expr& e : exprs) {
        e = respell(e, true);
      }
      return exprs;
    };
    if (!select.GroupBy().empty()) {
      outer.SetGroupBy(respell_all(select.GroupBy()));
      outer.SetGroupByOrdinals(select.GroupByOrdinals());
    }
    if (!select.GroupingSetKeys().empty()) {
      outer.SetGroupingSets(respell_all(select.GroupingSetKeys()),
                            select.GroupingSets());
    }
    if (select.HasDistinctOn()) {
      outer.SetDistinctOn(respell_all(select.DistinctOn()));
    }
    auto order_by = select.OrderBy();
    for (auto& term : order_by) {
      term.expression = respell(term.expression, true);
    }
    outer.SetOrderBy(std::move(order_by));
    if (!ambiguous.empty()) {
      return ambiguous_name();
    }
    SelSrc core_src;
    core_src.table = core_alias;
    core_src.alias = core_alias;
    outer.SetSources({std::move(core_src)});
    const vector<NamedExpr> window_select = outer.SelectList();
    UnnestDeclaredStructMap window_umap;
    vector<Column> window_typing_cols;
    window_typing_cols.reserve(core_schema.ColumnCount());
    for (size_t i = 0; i < core_schema.ColumnCount(); ++i) {
      const Column& orig_col = core_schema.GetColumn(static_cast<slot_t>(i));
      const CN& cn = orig_col.Name();
      window_typing_cols.push_back(
          orig_col.Projected(CN(core_alias, core_names[i])));
      if (const Column* ucol = unnest_declared_map.Find(cn.schema, cn.name)) {
        window_umap.entries.push_back(
            {.alias = core_alias,
             .elem_slot = core_names[i],
             .struct_col = ucol->Projected(CN(core_alias, core_names[i]))});
      }
    }
    const Schema window_typing_schema("", std::move(window_typing_cols));
    ClearResultMeta(result_column_names_, result_column_types_,
                    result_columns_);
    auto prev_ctes = inherited_shared_ctes_;
    inherited_shared_ctes_[core_alias] = make_shared<RelationRenamePlan>(
        has_duplicate_names
            ? make_shared<ProjectionPlan>(core_plan, std::move(core_items))
            : core_plan,
        core_alias, "");
    StatusOr<Executor> res = ExecuteSelectImpl(
        ctx, make_unique<SelStmt>(std::move(outer)), derived_plan_out);
    inherited_shared_ctes_ = std::move(prev_ctes);
    if (res.HasValue() && !unnest_aliases.empty()) {
      if (derived_plan_out != nullptr && *derived_plan_out) {
        const Schema& sc = (*derived_plan_out)->GetSchema();
        bool wrap = false;
        vector<Column> cols;
        cols.reserve(sc.ColumnCount());
        for (size_t i = 0; i < sc.ColumnCount(); ++i) {
          Column col = sc.GetColumn(static_cast<slot_t>(i));
          if (i < window_select.size() &&
              IsDynamicFieldType(window_select[i].expression)) {
            if (auto resolved =
                    InferStaticExprColumn(window_select[i].expression,
                                          window_typing_schema, window_umap)) {
              col = resolved->Projected(col.Name());
              wrap = true;
            } else if (col.Type() != VT::kNull) {
              col.SetType(VT::kNull);
              wrap = true;
            }
          }
          cols.push_back(std::move(col));
        }
        if (wrap) {
          LambOp alias;
          alias.op = HighOp::kAlias;
          alias.attrs = make_shared<HighSource>();
          alias.schema = Schema(sc.Name(), std::move(cols));
          const bool incomplete = PlanHasIncompleteSearch(*derived_plan_out);
          *derived_plan_out =
              BindHighInput(std::move(*derived_plan_out), {std::move(alias)},
                            MakeGroupedBinder());
          if (incomplete) {
            (*derived_plan_out)->MarkSearchIncomplete();
          }
        }
      } else {
        for (size_t i = 0; i < window_select.size(); ++i) {
          if (!IsDynamicFieldType(window_select[i].expression)) {
            continue;
          }
          if (auto resolved =
                  InferStaticExprColumn(window_select[i].expression,
                                        window_typing_schema, window_umap)) {
            if (i < result_column_types_.size()) {
              result_column_types_[i] = resolved->Type();
            }
            if (i < result_columns_.size()) {
              result_columns_[i] =
                  resolved->Projected(result_columns_[i].Name());
            }
          } else {
            if (i < result_column_types_.size()) {
              result_column_types_[i] = VT::kNull;
            }
            if (i < result_columns_.size()) {
              result_columns_[i].SetType(VT::kNull);
            }
          }
        }
      }
    }
    return res;
  }

  const vector<NamedExpr> original_select_items = select_items;
  for (NamedExpr& item : select_items) {
    const Expr before = item.expression;
    item.expression = bind_bare_names(before, 0, leaves.size(), nullptr,
                                      /*rewrite_all=*/false);
    if (item.name.empty() && item.expression.get() != before.get() &&
        IsBareCol(before)) {
      item.name = AsCol(before).name;
    }
  }
  vector<Expr> bound_group_by = select.GroupBy();
  for (Expr& key : bound_group_by) {
    key = bind_bare_names(key, 0, leaves.size(), &original_select_items,
                          /*rewrite_all=*/false);
  }
  vector<Expr> bound_grouping_set_keys = select.GroupingSetKeys();
  for (Expr& key : bound_grouping_set_keys) {
    key = bind_bare_names(key, 0, leaves.size(), &original_select_items,
                          /*rewrite_all=*/false);
  }
  Expr bound_having =
      bind_bare_names(select.Having(), 0, leaves.size(), &original_select_items,
                      /*rewrite_all=*/false);
  vector<Expr> bound_order_expressions;
  bound_order_expressions.reserve(select.OrderBy().size());
  for (const auto& term : select.OrderBy()) {
    bound_order_expressions.push_back(bind_bare_names(
        term.expression, 0, leaves.size(), &original_select_items,
        /*rewrite_all=*/false));
  }
  if (!ambiguous.empty()) {
    return ambiguous_name();
  }

  if (!select.GroupBy().empty() || !select.GroupingSetKeys().empty() ||
      HasAnySelectAggregate(select) || rd::ContainsAggregate(select.Having())) {
    const StatusOr<Plan> core_plan_or = optimize_logical();
    if (!core_plan_or.HasValue()) {
      return fail_optimize(core_plan_or.GetStatus(),
                           "cascades unnest core optimization failed");
    }
    const Plan& core_plan = core_plan_or.Value();
    SelStmt gb_stmt(select);
    if (!unnest_aliases.empty()) {
      for (NamedExpr& item : select_items) {
        const Expr before = item.expression;
        item.expression = rewrite_unnest_fields(before);
        if (item.expression.get() != before.get() && IsCol(before) &&
            AsCol(before).name != "*" &&
            (item.name.empty() || item.name == AsCol(before).name)) {
          item.name = TrailingFieldSegment(AsCol(before).name);
        }
      }
      if (!bound_group_by.empty()) {
        for (Expr& key : bound_group_by) {
          key = rewrite_unnest_fields(key);
        }
        gb_stmt.SetGroupBy(std::move(bound_group_by));
        gb_stmt.SetGroupByOrdinals(select.GroupByOrdinals());
      }
      if (!bound_grouping_set_keys.empty()) {
        for (Expr& key : bound_grouping_set_keys) {
          key = rewrite_unnest_fields(key);
        }
        gb_stmt.SetGroupingSets(std::move(bound_grouping_set_keys),
                                select.GroupingSets());
      }
      if (bound_having) {
        gb_stmt.SetHaving(rewrite_unnest_fields(bound_having));
      }
      auto gb_order = select.OrderBy();
      for (size_t i = 0; i < gb_order.size(); ++i) {
        gb_order[i].expression =
            rewrite_unnest_fields(bound_order_expressions[i]);
      }
      gb_stmt.SetOrderBy(std::move(gb_order));
    }
    gb_stmt.SetSelectList(std::move(select_items));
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
    const Schema& bsc = core_plan->GetSchema();
    vector<Column> gb_cols;
    gb_cols.reserve(gb_names.size());
    bool gb_resolved_dynamic = false;
    for (size_t i = 0; i < gb_names.size(); ++i) {
      const string& col_name = (i < gb_stmt.SelectList().size() &&
                                !gb_stmt.SelectList()[i].name.empty())
                                   ? gb_stmt.SelectList()[i].name
                                   : gb_names[i];
      Column col(col_name, VT::kNull);
      if (i < gb_stmt.SelectList().size() &&
          gb_stmt.SelectList()[i].expression) {
        const Expr& e = gb_stmt.SelectList()[i].expression;
        const bool dynamic = IsDynamicFieldType(e);
        if (dynamic) {
          if (auto resolved =
                  InferStaticExprColumn(e, bsc, unnest_declared_map)) {
            col = resolved->Projected(col.Name());
            gb_resolved_dynamic = true;
          }
        } else {
          if (e->Type() == TT::kAggregateExp) {
            const auto& agg = AsAgg(e);
            if (const auto kind = CanonicalAggregateResultKind(agg.GetType());
                kind.has_value() &&
                agg.GetPartialMode() == PartialAggMode::kNone) {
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
      }
      gb_cols.push_back(std::move(col));
    }
    Plan finish = make_shared<GroupByPlan>(
        core_plan, make_shared<SelStmt>(std::move(gb_stmt)),
        Schema("", std::move(gb_cols)), !select.GroupBy().empty(),
        FiniteLimit(select));
    finish->SetExplainInfo(core_plan->ExplainInfo());
    if (derived_plan_out != nullptr) {
      if (gb_resolved_dynamic) {
        LambOp alias;
        alias.op = HighOp::kAlias;
        alias.attrs = make_shared<HighSource>();
        alias.schema = finish->GetSchema();
        const bool incomplete = PlanHasIncompleteSearch(finish);
        finish = BindHighInput(std::move(finish), {std::move(alias)},
                               MakeGroupedBinder());
        if (incomplete) {
          finish->MarkSearchIncomplete();
        }
      }
      *derived_plan_out = std::move(finish);
      return Executor{};
    }
    return LowerAndWrap(std::move(finish), ctx, capture_pipeline_explain_,
                        MakeSubqueryExecutor(), &result_column_types_,
                        &result_columns_);
  }

  vector<NamedExpr> projection_items = std::move(select_items);
  vector<Expr> rewritten_order_expressions;
  if (!unnest_aliases.empty()) {
    for (NamedExpr& item : projection_items) {
      const Expr before = item.expression;
      item.expression = rewrite_unnest_fields(before);
      if (item.expression.get() != before.get() && IsCol(before) &&
          AsCol(before).name != "*" &&
          (item.name.empty() || item.name == AsCol(before).name)) {
        item.name = TrailingFieldSegment(AsCol(before).name);
      }
    }
    for (const Expr& ord : bound_order_expressions) {
      rewritten_order_expressions.push_back(rewrite_unnest_fields(ord));
    }
  }

  const size_t visible_columns = projection_items.size();
  vector<string> visible_names;
  for (const NamedExpr& item : projection_items) {
    visible_names.push_back(sr::ExplicitOrColumnOutputName(item));
  }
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
    NamedExpr* matched = MatchProjectionForOrder(
        projection_items, ord_expr,
        term.ordinal_resolved ? term.resolved_ordinal : 0);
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
  if (needs_hidden_order_columns) {
    SeparateVisibleNames(&projection_items, visible_columns);
  }
  if (distinct_over_hidden_order) {
    unordered_set<string> used_names;
    for (size_t i = visible_columns; i < projection_items.size(); ++i) {
      used_names.insert(AsciiToLower(projection_items[i].name));
    }
    for (size_t i = 0; i < visible_columns; ++i) {
      string& nm = projection_items[i].name;
      if (nm.empty() || !used_names.insert(AsciiToLower(nm)).second) {
        string synth = "$vis" + to_string(i);
        while (!used_names.insert(AsciiToLower(synth)).second) {
          synth.push_back('_');
        }
        nm = std::move(synth);
      }
    }
  }

  current = builder.Project(std::move(current), projection_items, "projection");
  if (select.Distinct() && !distinct_over_hidden_order) {
    current = builder.Distinct(std::move(current), "distinct");
  }
  vector<TopNKey> hidden_topn_keys;
  if (!select.OrderBy().empty()) {
    const bool use_topn =
        !distinct_over_hidden_order && select.HasLimit() && select.Limit() != 0;
    if (distinct_over_hidden_order && select.HasLimit() &&
        select.Limit() != 0 && select.WithTies()) {
      hidden_topn_keys.reserve(sort_keys.size());
      for (size_t i = 0; i < sort_keys.size(); ++i) {
        Collation coll = Collation::kNone;
        if (sort_keys[i].expression &&
            sort_keys[i].expression->Type() == TT::kColumnValue) {
          const string& kn = AsCol(sort_keys[i].expression).name;
          for (const auto& pi : projection_items) {
            if (EqCi(pi.name, kn)) {
              coll = CollationOfExpression(pi.expression);
              break;
            }
          }
        }
        hidden_topn_keys.push_back(TopNKey{
            .expression = sort_keys[i].expression,
            .ascending = sort_ascending[i],
            .nulls_first = sort_nulls_first[i],
            .collation = coll,
        });
      }
    }
    if (use_topn) {
      current = builder.TopN(std::move(current), std::move(sort_keys),
                             std::move(sort_ascending),
                             std::move(sort_nulls_first), select.Limit(),
                             select.Offset(), select.WithTies(), "topn");
    } else {
      current = builder.Sort(std::move(current), std::move(sort_keys),
                             std::move(sort_ascending),
                             std::move(sort_nulls_first), "sort");
    }
  }
  vector<Column> unnest_typing_cols;
  for (const Schema& lsc : leaf_schemas) {
    for (size_t ci = 0; ci < lsc.ColumnCount(); ++ci) {
      unnest_typing_cols.push_back(lsc.GetColumn(static_cast<slot_t>(ci)));
    }
  }
  const Schema unnest_typing_schema("", std::move(unnest_typing_cols));
  const auto resolve_dynamic_plan_types = [&](Plan plan) -> Plan {
    if (!plan || unnest_aliases.empty()) {
      return plan;
    }
    const Schema& sc = plan->GetSchema();
    bool wrap = false;
    vector<Column> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      Column col = sc.GetColumn(static_cast<slot_t>(i));
      if (i < visible_columns && i < projection_items.size() &&
          IsDynamicFieldType(projection_items[i].expression)) {
        if (auto resolved = InferStaticExprColumn(
                projection_items[i].expression, unnest_typing_schema,
                unnest_declared_map)) {
          col = resolved->Projected(col.Name());
          wrap = true;
        } else if (col.Type() != VT::kNull) {
          col.SetType(VT::kNull);
          wrap = true;
        }
      }
      cols.push_back(std::move(col));
    }
    if (!wrap) {
      return plan;
    }
    LambOp alias;
    alias.op = HighOp::kAlias;
    alias.attrs = make_shared<HighSource>();
    alias.schema = Schema(sc.Name(), std::move(cols));
    const bool incomplete = PlanHasIncompleteSearch(plan);
    Plan wrapped =
        BindHighInput(std::move(plan), {std::move(alias)}, MakeGroupedBinder());
    if (incomplete) {
      wrapped->MarkSearchIncomplete();
    }
    return wrapped;
  };
  const auto resolve_dynamic_result_types = [&] {
    if (unnest_aliases.empty()) {
      return;
    }
    const size_t n = std::min(visible_columns, projection_items.size());
    for (size_t i = 0; i < n; ++i) {
      if (!IsDynamicFieldType(projection_items[i].expression)) {
        continue;
      }
      if (auto resolved = InferStaticExprColumn(projection_items[i].expression,
                                                unnest_typing_schema,
                                                unnest_declared_map)) {
        if (i < result_column_types_.size()) {
          result_column_types_[i] = resolved->Type();
        }
        if (i < result_columns_.size()) {
          result_columns_[i] = resolved->Projected(result_columns_[i].Name());
        }
      } else {
        if (i < result_column_types_.size()) {
          result_column_types_[i] = VT::kNull;
        }
        if (i < result_columns_.size()) {
          result_columns_[i].SetType(VT::kNull);
        }
      }
    }
  };
  if (select.HasLimit() && select.Limit() == 0) {
    const StatusOr<Plan> base_plan_or = optimize_logical();
    if (!base_plan_or.HasValue()) {
      return fail_optimize(base_plan_or.GetStatus(),
                           "cascades unnest optimization failed");
    }
    Plan base_plan = base_plan_or.Value();
    if (distinct_over_hidden_order) {
      vector<NamedExpr> vis = VisibleProjection(base_plan->GetSchema(),
                                                visible_columns, visible_names);
      base_plan =
          make_shared<ProjectionPlan>(std::move(base_plan), std::move(vis));
    }
    Plan empty_plan = make_shared<EmptyPlan>(std::move(base_plan));
    if (derived_plan_out != nullptr) {
      *derived_plan_out = resolve_dynamic_plan_types(std::move(empty_plan));
      return Executor{};
    }
    ASSIGN_OR_RETURN(Executor, empty,
                     PipelineLowering::LowerToExecutor(
                         empty_plan, ctx,
                         MakePipeOpts(1, capture_pipeline_explain_,
                                      MakeSubqueryExecutor())));
    Executor wrapped = WithPlanExplain(std::move(empty), std::move(empty_plan),
                                       &result_column_types_, &result_columns_);
    resolve_dynamic_result_types();
    return wrapped;
  }
  if (!distinct_over_hidden_order &&
      (select.HasLimit() || select.Offset() != 0) &&
      (!select.HasLimit() || select.OrderBy().empty())) {
    current = builder.Limit(
        std::move(current),
        select.HasLimit() ? std::optional<size_t>(select.Limit()) : nullopt,
        select.Offset(), "limit");
  }

  const StatusOr<Plan> opt_plan_or = optimize_logical();
  if (!opt_plan_or.HasValue()) {
    return fail_optimize(opt_plan_or.GetStatus(),
                         "cascades unnest optimization failed");
  }
  const Plan opt_plan = opt_plan_or.Value();
  Plan explain_plan = opt_plan;
  if (distinct_over_hidden_order) {
    // Apply DISTINCT on the visible columns while hidden order columns are
    // still present so HighProgram::AnalyzeOrder preserves sort order, then
    // apply WITH TIES / LIMIT / OFFSET before stripping hidden columns.
    vector<Expr> vis_keys;
    vis_keys.reserve(visible_columns);
    for (size_t i = 0; i < visible_columns; ++i) {
      vis_keys.push_back(ColumnValueExp(CN(projection_items[i].name)));
    }
    if (!vis_keys.empty()) {
      explain_plan = make_shared<DistinctPlan>(std::move(explain_plan),
                                               std::move(vis_keys));
    }
    if (select.HasLimit() && select.Limit() != 0 && select.WithTies()) {
      const Schema& topn_schema = explain_plan->GetSchema();
      for (TopNKey& k : hidden_topn_keys) {
        if (k.collation == Collation::kNone && k.expression) {
          k.collation = CollationOfExpression(k.expression, topn_schema);
        }
      }
      explain_plan = make_shared<TopNPlan>(
          std::move(explain_plan), std::move(hidden_topn_keys), select.Limit(),
          select.Offset(), /*with_ties=*/true);
    } else if (select.HasLimit() || select.Offset() != 0) {
      explain_plan = make_shared<LimitPlan>(
          std::move(explain_plan), select.HasLimit() ? select.Limit() : 0,
          select.Offset());
    }
  }
  if (derived_plan_out != nullptr) {
    if (needs_hidden_order_columns) {
      vector<NamedExpr> vis = VisibleProjection(explain_plan->GetSchema(),
                                                visible_columns, visible_names);
      explain_plan =
          make_shared<ProjectionPlan>(std::move(explain_plan), std::move(vis));
    }
    *derived_plan_out = resolve_dynamic_plan_types(std::move(explain_plan));
    return Executor{};
  }
  auto opts = MakePipeOpts(POpts::kAutoDop, capture_pipeline_explain_,
                           MakeSubqueryExecutor());
  if (needs_hidden_order_columns) {
    AppendVisiblePostProjection(&opts, opt_plan->GetSchema(), visible_columns,
                                visible_names);
  }
  ASSIGN_OR_RETURN(Executor, executor,
                   PipelineLowering::LowerToExecutor(explain_plan, ctx, opts));
  Executor wrapped =
      WithPlanExplain(std::move(executor), std::move(explain_plan),
                      &result_column_types_, &result_columns_);
  resolve_dynamic_result_types();
  return wrapped;
}

StatusOr<Executor> SqlEngine::PrepareStatement(
    TxnCtx& ctx, unique_ptr<Statement> statement) {
  last_statement_type_ = statement->Type();
  last_merge_deleted_rows_.reset();
  // UPDATE ... FROM runs on the MERGE machinery after desugaring; the user
  // statement is an UPDATE, so diagnostics and server tags report UPDATE.
  if (statement->Type() == ST::kMerge) {
    const auto& merge = dynamic_cast<const MergeStatement&>(*statement);
    if (merge.DesugaredFromUpdate()) {
      last_statement_type_ = ST::kUpdate;
    }
  }

  const HighCommand command{statement->Type()};
  if (command.opcode != ST::kSelect && ce_feedback_ != nullptr) {
    const string_view dml_target = SingleTableDmlTarget(*statement);
    const bool uncond_delete = IsUnconditionalDelete(*statement);
    InvalidateCeFeedbackForTable(ce_feedback_.get(), database_, dml_target,
                                 !dml_target.empty() && !uncond_delete);
    if (!dml_target.empty() && uncond_delete && database_ != nullptr) {
      ctx.txn_.AddFinishHook(make_shared<CeFeedbackCommitInvalidateHook>(
          database_, AsciiToLower(dml_target)));
    }
  }
  auto inputs =
      command.opcode == ST::kSelect ? SubqFn{} : MakeSubqueryExecutor();
  return PipelineGraph::ExecuteCommand(
      command, ctx,
      [&](ST opcode) -> StatusOr<Executor> {
        switch (opcode) {
          case ST::kCreateTable:
            return ExecuteCreateTable(
                ctx, dynamic_cast<const CreateTableStatement&>(*statement),
                inputs);
          case ST::kInsert:
            return ExecuteInsert(
                ctx, dynamic_cast<InsertStatement&>(*statement), inputs);
          case ST::kSelect: {
            auto* select_ptr = dynamic_cast<SelStmt*>(statement.get());
            if (select_ptr == nullptr) {
              return FailCode(
                  &last_error_, Status::kUnknown,
                  "statement marked kSelect is not a SelectStatement");
            }
            return ExecuteSelect(
                ctx, unique_ptr<SelStmt>(
                         dynamic_cast<SelStmt*>(statement.release())));
          }
          case ST::kUpdate:
            return ExecuteUpdate(
                ctx, dynamic_cast<UpdateStatement&>(*statement), inputs);
          case ST::kMerge:
            return ExecuteMerge(
                ctx, dynamic_cast<const MergeStatement&>(*statement), inputs);
          case ST::kDelete:
            return ExecuteDelete(
                ctx, dynamic_cast<const DeleteStatement&>(*statement), inputs);
          case ST::kDropTable:
            return ExecuteDropTable(
                ctx, dynamic_cast<const DropTableStatement&>(*statement));
          case ST::kCreateMaterializedView:
            return ExecuteCreateMaterializedView(
                ctx,
                dynamic_cast<const CreateMaterializedViewStatement&>(
                    *statement),
                inputs);
          case ST::kDropMaterializedView:
            return ExecuteDropMaterializedView(
                ctx,
                dynamic_cast<const DropMaterializedViewStatement&>(*statement));
          case ST::kRefreshMaterializedView:
            return ExecuteRefreshMaterializedView(
                ctx,
                dynamic_cast<const RefreshMaterializedViewStatement&>(
                    *statement),
                inputs);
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
      },
      &inputs);
}

Status SqlEngine::RegisterPrebuiltCte(
    string name, shared_ptr<const OocSharedCteState> state) {
  ASSIGN_OR_RETURN(
      LambOp, leaf,
      MakePublishedInput("PublishedInput(" + name + ")", std::move(state)));
  inherited_shared_ctes_[std::move(name)] =
      BindHighInput({}, {std::move(leaf)});
  return Status::kSuccess;
}

Status SqlEngine::BuildSelectPlan(TxnCtx& ctx, unique_ptr<SelStmt> select,
                                  Plan* plan_out) {
  if (plan_out == nullptr) {
    return Status::kInvalidArgument;
  }
  plan_out->reset();
  local_cte_cache_ = {};
  return ExecuteSelectImpl(ctx, std::move(select), plan_out).GetStatus();
}

StatusOr<Executor> SqlEngine::ExecuteSelect(
    TxnCtx& ctx, unique_ptr<SelStmt> select_statement) {
  return ExecuteSelectImpl(ctx, std::move(select_statement),
                           /*derived_plan_out=*/nullptr);
}

StatusOr<Executor> SqlEngine::ExecuteSelectImpl(
    TxnCtx& ctx, unique_ptr<SelStmt> select_statement, Plan* derived_plan_out) {
  const bool has_outer_inherited_ctes = !inherited_shared_ctes_.empty();
  struct LocalCteCacheGuard {
    LocalCteCacheSnapshot* slot;
    bool active{false};
    ~LocalCteCacheGuard() {
      if (active && slot != nullptr) {
        *slot = {};
      }
    }
  } local_cte_cache_guard{&local_cte_cache_, derived_plan_out == nullptr};
  if (derived_plan_out == nullptr) {
    local_cte_cache_ = {};
    local_cte_cache_.has_outer_inherited = has_outer_inherited_ctes;
  } else {
    local_cte_cache_.active = false;
  }
  if (select_statement->WithTies() && select_statement->OrderBy().empty()) {
    return Fail(&last_error_, SC::kInvalidArgument,
                "FETCH/LIMIT WITH TIES requires an ORDER BY clause");
  }
  if (rg::any_of(select_statement->OrderBy(),
                 [](const auto& order) { return !order.expression; })) {
    return StatusError(SC::kInvalidArgument,
                       "ORDER BY item requires an expression");
  }
  CteNameCanonicalizer(ctx).Run(select_statement.get());
  {
    const Status cycle = rd::ValidateCteDependencies(*select_statement);
    if (cycle != Status::kSuccess) {
      last_error_ = cycle.GetMessage();
      return cycle.GetCode();
    }
  }
  if (database_ != nullptr) {
    const StatusOr<bool> separated =
        RepeatedColumnSeparator(ctx, database_->CatalogInstanceId(),
                                inherited_shared_ctes_)
            .Run(select_statement.get());
    if (!separated.HasValue()) {
      last_error_ = separated.GetStatus().GetMessage();
      return separated.GetStatus();
    }
    plan_cache_exact_only_ |= separated.Value();
  }
  {
    const Status gset = ExpandStoredGroupingSets(select_statement.get(), &ctx,
                                                 &inherited_shared_ctes_);
    if (gset != Status::kSuccess) {
      last_error_ = gset.GetMessage();
      return gset.GetCode();
    }
  }
  auto select = shared_ptr<SelStmt>(std::move(select_statement));
  SelStmt& sel = *select;
  if (derived_plan_out == nullptr && !select_only_ &&
      !suppress_ce_feedback_record_ && database_ != nullptr &&
      database_->IsAutoAnalyzeEnabled() && database_->HasPendingAutoAnalyze() &&
      ctx.txn_.WriteSetEmpty() && !ctx.txn_.IsCatalogDirty() &&
      !ctx.txn_.IsStatsDirty() && !ctx.txn_.IsFinished()) {
    unordered_set<string> cte_names;
    for (const auto& [cte_name, cte_body] : sel.WithQueries()) {
      (void)cte_body;
      cte_names.insert(AsciiToLower(cte_name));
    }
    vector<string> aa_tables;
    for (const SelSrc* leaf : LeafSources(sel)) {
      const SelSrc& src = *leaf;
      if (src.query || src.unnest || src.vector_search.has_value() ||
          src.table.empty()) {
        continue;
      }
      if (cte_names.contains(AsciiToLower(src.table))) {
        continue;
      }
      aa_tables.push_back(src.table);
    }
    if (!aa_tables.empty()) {
      (void)database_->MaybeTriggerAutoAnalyzeForTables(ctx, aa_tables, 2);
    }
  }
  const bool has_vector_search = StmtContainsVectorSearch(sel);
  if (has_vector_search) {
    // Keep baked-in query vectors / top_k out of templated plan reuse.
    plan_cache_exact_only_ = true;
    if (rg::any_of(LeafSources(sel), [](const SelSrc* s) {
          return s->vector_search.has_value() && s->sample.has_value();
        })) {
      return Fail(&last_error_, SC::kNotImplemented,
                  "TABLESAMPLE is not valid directly on VECTOR_SEARCH");
    }
  }
  // FOR UPDATE requires a single base table so every row has a lockable pos.
  const bool for_update = sel.ForUpdate();
  if (for_update) {
    const SelSrc* only =
        sel.Sources().size() == 1 ? &sel.Sources().front() : nullptr;
    if ((only == nullptr) || only->query || only->unnest || only->is_lateral ||
        only->table.empty() || only->sample ||
        only->vector_search.has_value() || HasOuterClauses(sel) ||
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
  const uint32_t f = ComputeStatementFeatures(sel);
  bool structural = false;
  if ((f & SF::kHasGroupBy) != 0U) {
    structural |= CanonicalizeSelectAliasGroupBy(&sel, ctx);
  }
  if (has_all(f, SF::kHasMultiSource | SF::kHasUnion)) {
    structural |= RewriteDistributeJoinOverUnionAll(&sel, ctx);
  }
  if (structural) {
    plan_cache_exact_only_ = true;
  }
  uint32_t features = ComputeStatementFeatures(sel);
  if ((features & SF::kHasWith) != 0U) {
    // ExecuteSetOperation already ran single-use inlining across the full
    // set-op before preplanning its
    // shared CTEs; keep them shared instead of re-inlining into individual
    // branches whose local refcount is 1 (e.g. a 1-key ROLLUP lattice).
    const bool has_preplanned_with = rg::any_of(
        preplanned_from_setop_,
        [&](const string& n) { return sel.WithQueries().contains(n); });
    if (!has_preplanned_with) {
      (void)InlineSingleUseGroupedCtes(&sel, ctx);
      (void)InlineSingleUseCtes(&sel);
    }
    features = ComputeStatementFeatures(sel);
  }
  if (((features & SF::kHasDerivedSource) != 0U) &&
      HoistDuplicateDerivedTablesToCte(&sel)) {
    plan_cache_exact_only_ = true;
    features |= SF::kHasWith;
  }
  LiftedCtes lifted;
  if ((features & SF::kHasWith) != 0U) {
    size_t restricted = 0;
    if (const size_t pushed = PushSharedCteRestrictions(&sel, ctx, &restricted);
        pushed > 0) {
      cte_restriction_pushdowns_ += restricted;
      plan_cache_exact_only_ = true;
    }
    LiftRecursiveCtes(ctx, &sel, &lifted);
  } else {
    lifted.fully_covered = true;
  }
  if ((features & SF::kHasDerivedSource) != 0U) {
    (void)FlattenDerivedSources(&sel, ctx, &lifted);
    (void)DecorrelateSingleTableLaterals(&sel, ctx);
  }
  if (has_all(features, SF::kHasDerivedSource | SF::kHasMultiSource)) {
    if (const size_t fused = FuseSiblingDerivedAggregates(&sel); fused > 0) {
      fused_sibling_aggregates_ += fused;
      plan_cache_exact_only_ = true;
    }
  }
  features = ComputeStatementFeatures(sel);
  bool post_vol = false;
  if ((features & SF::kHasOr) != 0U) {
    post_vol |= FactorAndEnvelopeDisjunctiveWhere(&sel, ctx);
  }
  if ((features & SF::kHasSubquery) != 0U) {
    post_vol |= LiftArraySubqueries(&sel, ctx);
  }
  if (post_vol) {
    plan_cache_exact_only_ = true;
  }
  const auto matches_source = [&](string_view qualifier) {
    return rg::any_of(LeafSources(sel), [&](const SelSrc* s) {
      return SourceMatchesQualifier(*s, qualifier);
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
    const vector<const SelSrc*> leaves = LeafSources(sel);
    bool has_using = false;
    sr::ForEachSource(sel.Sources(), [&](const SelSrc& s) {
      has_using |= !s.using_columns.empty();
    });
    const bool has_unqual_star =
        rg::any_of(sel.SelectList(), [&](const NamedExpr& item) {
          auto star = unwrap_source_star(item.expression);
          return star && star->schema.empty();
        });
    const uint64_t db_id = database_->CatalogInstanceId();
    const bool all_plain_tables = rg::all_of(leaves, [&](const SelSrc* leaf) {
      const SelSrc& s = *leaf;
      if (s.table.empty() || s.query || s.unnest ||
          LookupProtoTypeForTable(db_id, s.table)) {
        return false;
      }
      return rg::none_of(sel.WithQueries(), [&](const auto& kv) {
        return EqCi(kv.first, s.table) && kv.second &&
               !ExtractProtoValueTableTypeFromSelect(*kv.second, db_id).empty();
      });
    });
    if (all_plain_tables && !(has_using && has_unqual_star)) {
      const bool single_source = leaves.size() == 1;
      vector<NamedExpr> expanded;
      bool ok = true;
      for (const NamedExpr& item : sel.SelectList()) {
        auto star = unwrap_source_star(item.expression);
        if (!star) {
          expanded.push_back(item);
          continue;
        }
        const size_t star_begin = expanded.size();
        unordered_set<string> res_ex, res_rep;
        bool matched = false;
        for (const SelSrc* leaf : leaves) {
          const SelSrc& s = *leaf;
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
        if (item.star_modifiers) {
          if (!CheckStarModifiers(*item.star_modifiers, res_ex, res_rep,
                                  &last_error_)) {
            return Status::kInvalidArgument;
          }
          if (const Status st = ApplyStarColumnAliases(*item.star_modifiers,
                                                       star_begin, &expanded);
              !st.ok()) {
            last_error_ = st.GetMessage();
            return st;
          }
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
      for (const SelSrc* leaf : LeafSources(sel)) {
        const SelSrc& src = *leaf;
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
      LeafSources(sel),
      [](const SelSrc* source) { return source->sample.has_value(); });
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
      ASSIGN_OR_RETURN(Executor, empty,
                       PipelineLowering::LowerToExecutor(
                           plan, ctx,
                           MakePipeOpts(1, capture_pipeline_explain_,
                                        MakeSubqueryExecutor())));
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
  // Leave LEFT JOIN UNNEST ... ON intact. Only the logical plan builder
  // has the qualified input schema to prove a CASE fold safe; otherwise
  // ExecuteUnnestSelect evaluates ON per element before NULL extension.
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
          for (const SelSrc* leaf : LeafSources(st)) {
            const SelSrc& ss = *leaf;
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
          sr::ForEachSource(st.Sources(), [&](const SelSrc& ss) {
            check_expr(ss.unnest);
            check_expr(ss.join_condition);
          });
          sr::ForEachDirectChildStatement(
              st, /*include_with=*/true,
              [&](const SelStmt& child) { self_s(self_s, child); });
        };
        check_stmt(check_stmt, *s.query);
        if (!correlated) {
          s.is_lateral = false;
          cleared_uncorr_lat = true;
        }
      }
      sr::ForEachSource({s}, [&](const SelSrc& prev) {
        if (!prev.alias.empty()) {
          prev_rels.insert(AsciiToLower(prev.alias));
        } else if (!prev.table.empty()) {
          prev_rels.insert(AsciiToLower(prev.table));
        }
        if (!prev.table.empty()) {
          if (auto tbl = ctx.GetTable(prev.table);
              tbl.HasValue() && tbl.Value()) {
            const Schema& sc = tbl.Value()->GetSchema();
            for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
              prev_cols.insert(AsciiToLower(sc.GetColumn(c).Name().name));
            }
          }
        }
        if (prev.unnest) {
          prev_cols.insert(
              AsciiToLower(prev.alias.empty() ? "unnest" : prev.alias));
          if (!prev.offset_alias.empty()) {
            prev_cols.insert(AsciiToLower(prev.offset_alias));
          }
        }
        if (prev.query) {
          for (const NamedExpr& ne : prev.query->SelectList()) {
            if (!ne.name.empty()) {
              prev_cols.insert(AsciiToLower(ne.name));
            }
          }
        }
      });
    }
    if (cleared_uncorr_lat) {
      sel.SetSources(std::move(lat_srcs));
      clear_plan_cache_candidate();
    }
  }
  const bool simple_count_star = [&] {
    if (derived_plan_out != nullptr || sel.Sources().size() != 1 ||
        sel.SelectList().empty()) {
      return false;
    }
    const SelSrc& s0 = sel.Sources()[0];
    if (s0.query || s0.unnest || s0.sample || s0.is_lateral ||
        s0.vector_search.has_value() || s0.join_type != JT::kCross ||
        s0.join_condition || !s0.using_columns.empty() || s0.from_nested_join ||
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
          a.GetPartialMode() != PartialAggMode::kNone ||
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
  // Single canonical entry for standard SELECT / JOIN / GROUP BY / WITH /
  // derived / subquery / set-operation queries through one Cascades Memo via
  // OptimizeLogical, with clean fail-closed fallback only for constructs
  // LowerSelectToLogicalNode does not yet lower.
  auto try_optimize_logical_select = [&]() -> optional<StatusOr<Executor>> {
    auto uses_inherited_cte = [&]() -> bool {
      if (inherited_shared_ctes_.empty()) {
        return false;
      }
      auto matches_cte = [&](const string& name) -> bool {
        if (name.empty()) {
          return false;
        }
        for (const auto& [k, _] : inherited_shared_ctes_) {
          if (IdentifierEquals(k, name)) {
            return true;
          }
        }
        return false;
      };
      auto check_stmt = [&](auto&& self, const SelStmt& st) -> bool {
        if (ContainsQueryExpression(st.WhereClause()) ||
            ContainsQueryExpression(st.Having()) ||
            ContainsQueryExpression(st.Qualify())) {
          return true;
        }
        for (const NamedExpr& ne : st.SelectList()) {
          if (ContainsQueryExpression(ne.expression)) {
            return true;
          }
        }
        for (const auto& t : st.OrderBy()) {
          if (ContainsQueryExpression(t.expression)) {
            return true;
          }
        }
        for (const auto& [_, wq] : st.WithQueries()) {
          if (wq && self(self, *wq)) {
            return true;
          }
        }
        auto check_src = [&](auto&& self_src, const SelSrc& s) -> bool {
          if (!s.vector_search.has_value() && matches_cte(s.table)) {
            return true;
          }
          if (ContainsQueryExpression(s.join_condition) ||
              ContainsQueryExpression(s.unnest)) {
            return true;
          }
          if (s.query && self(self, *s.query)) {
            return true;
          }
          for (const SelSrc& ns : s.nested_sources) {
            if (self_src(self_src, ns)) {
              return true;
            }
          }
          return false;
        };
        for (const SelSrc& s : st.Sources()) {
          if (check_src(check_src, s)) {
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
      return check_stmt(check_stmt, sel);
    };
    if (has_table_sample || for_update || uses_inherited_cte() ||
        database_ == nullptr) {
      return nullopt;
    }
    const uint64_t db_id = database_->CatalogInstanceId();
    auto has_proto_or_scalar_value_src = [&](auto&& self,
                                             const SelStmt& st) -> bool {
      for (const auto& [_, wq] : st.WithQueries()) {
        if (wq && (!ExtractProtoValueTableTypeFromSelect(*wq, db_id).empty() ||
                   IsScalarValueTableSelect(*wq) || self(self, *wq))) {
          return true;
        }
      }
      for (const SelSrc* leaf : LeafSources(st)) {
        const SelSrc& s = *leaf;
        if (!s.table.empty() && LookupProtoTypeForTable(db_id, s.table)) {
          return true;
        }
        if (s.query &&
            (!ExtractProtoValueTableTypeFromSelect(*s.query, db_id).empty() ||
             IsScalarValueTableSelect(*s.query) || self(self, *s.query))) {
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
    if (has_proto_or_scalar_value_src(has_proto_or_scalar_value_src, sel)) {
      return nullopt;
    }
    bool may_cache_logical =
        derived_plan_out == nullptr && !plan_cache_fingerprint_.empty() &&
        !dml_fold_applied_ && allow_snapshot_proof_scans_ &&
        IsCatalogClean(ctx, *database_) && !HasSessionLocalDefinitions() &&
        !capture_pipeline_explain_ && !sel.ForUpdate() && !has_vector_search;
    const bool has_outer_agg_or_group_logical =
        rg::any_of(sel.SelectList(),
                   [](const NamedExpr& ne) {
                     return rd::ContainsAggregate(ne.expression);
                   }) ||
        !sel.GroupBy().empty() || sel.IsGroupAll() || sel.IsGroupByAll() ||
        !sel.GroupingSets().empty() || !sel.GroupingSetKeys().empty() ||
        static_cast<bool>(sel.Having());
    const bool ce_feedback_base_logical =
        derived_plan_out == nullptr && !suppress_ce_feedback_record_ &&
        ce_feedback_ != nullptr && !dml_fold_applied_ &&
        !ctx.HasUncommittedStatsUpdate() && !sel.Sources().empty();
    const bool ce_feedback_eligible_logical =
        ce_feedback_base_logical && !sel.Distinct() && !sel.HasDistinctOn() &&
        !sel.HasLimit() && sel.Offset() == 0 && !sel.WithTies() &&
        !has_outer_agg_or_group_logical && !sel.Qualify() &&
        !rd::HasWindowFunctions(sel) && !HasSetOps(sel) &&
        sel.WithQueries().empty() &&
        !ContainsQueryExpression(sel.WhereClause()) &&
        rg::all_of(sel.Sources(), [](const SelSrc& s) {
          return !s.table.empty() && !s.query && !s.unnest && !s.is_lateral &&
                 !s.sample.has_value() && !s.vector_search.has_value() &&
                 s.using_columns.empty() && !s.from_nested_join &&
                 s.nested_sources.empty() && !IsOuterJoinType(s.join_type) &&
                 !ContainsQueryExpression(s.join_condition);
        });
    const bool logical_has_limit =
        sel.HasLimit() || sel.Offset() != 0 || sel.WithTies();
    const bool logical_limit_zero = sel.HasLimit() && sel.Limit() == 0;
    const bool ce_feedback_intermediate_eligible_logical =
        ce_feedback_base_logical && !logical_limit_zero &&
        !sel.HasDistinctOn() && !HasSetOps(sel) &&
        (!logical_has_limit || has_outer_agg_or_group_logical) &&
        rg::none_of(sel.Sources(), [](const SelSrc& s) {
          return s.sample.has_value() || s.vector_search.has_value();
        });
    uint64_t logical_fill_catalog_id = 0;
    uint64_t logical_fill_epoch = 0;
    vector<pair<string, uint64_t>> logical_fill_stats_epochs;
    const bool need_logical_tables =
        may_cache_logical ||
        (ce_feedback_ != nullptr && !ctx.HasUncommittedStatsUpdate()) ||
        database_->HasAnyMaterializedViews();
    vector<string> logical_phys_tables;
    if (need_logical_tables) {
      logical_phys_tables = CollectReferencedPhysicalTables(sel);
    }
    OptimizerOptions logical_opt_opts = BuildOptimizerOptions();
    {
      bool has_any_mv = false;
      PopulateMatViewCandidates(ctx, logical_phys_tables, &logical_opt_opts,
                                &has_any_mv);
      if (has_any_mv) {
        clear_plan_cache_candidate();
        may_cache_logical = false;
      }
    }
    if (may_cache_logical ||
        (ce_feedback_ != nullptr && !ctx.HasUncommittedStatsUpdate())) {
      logical_fill_catalog_id = database_->CatalogInstanceId();
      logical_fill_epoch = database_->SchemaEpoch();
      unordered_set<string> seen_tbls;
      auto add_tbl = [&](string_view name) {
        if (name.empty()) {
          return;
        }
        string lower = AsciiToLower(name);
        if (seen_tbls.insert(lower).second) {
          logical_fill_stats_epochs.emplace_back(
              lower, database_->TableStatsEpoch(lower));
        }
      };
      for (const string& tbl : logical_phys_tables) {
        add_tbl(tbl);
      }
      for (const auto& [name, tbl] : ctx.tables_) {
        add_tbl(tbl ? string_view(tbl->GetSchema().Name()) : string_view(name));
      }
      rg::sort(logical_fill_stats_epochs,
               [](const auto& a, const auto& b) { return a.first < b.first; });
      if (ce_feedback_ != nullptr && !ctx.HasUncommittedStatsUpdate()) {
        for (const auto& [tbl, ep] : logical_fill_stats_epochs) {
          SyncTableCeFeedbackEpochs(ce_feedback_.get(), database_, tbl, ep);
        }
      }
    }
    SelStmt work_sel = sel;
    bool use_logical_slots = false;
    QueryData psp_query;
    vector<Expr> logical_slotted_select;
    vector<size_t> logical_slotted_select_cursor_start;
    const bool has_logical_grouping =
        !sel.GroupBy().empty() || sel.IsGroupAll() || sel.Having() != nullptr ||
        rg::any_of(sel.SelectList(), [](const NamedExpr& ne) {
          return rd::ContainsAggregate(ne.expression);
        });
    const bool logical_all_plain_sources =
        !sel.Sources().empty() &&
        rg::all_of(sel.Sources(), [](const SelSrc& s) {
          return !s.table.empty() && !s.query && !s.unnest && !s.is_lateral &&
                 !s.sample.has_value() && !s.vector_search.has_value() &&
                 s.using_columns.empty() && !s.from_nested_join &&
                 s.nested_sources.empty();
        });
    const bool logical_skip_disj_slots =
        (sel.Sources().size() > 1 || has_logical_grouping) &&
        HasDisjunctivePredicate(sel);
    // Keep HAVING concrete unless it only compares aggregates against non-bool,
    // non-null constants so pushable predicates cannot hide errors as $n slots.
    const auto having_only_agg_comparisons = [](auto&& self,
                                                const Expr& h) -> bool {
      if (!h) {
        return true;
      }
      if (h->Type() != TT::kBinaryExp) {
        return false;
      }
      const auto& b = h->AsBinaryExpression();
      if (b.Op() == BO::kAnd) {
        return self(self, b.Left()) && self(self, b.Right());
      }
      if (!IsComparisonBinaryOp(b.Op()) && b.Op() != BO::kIsDistinctFrom &&
          b.Op() != BO::kIsNotDistinctFrom) {
        return false;
      }
      const auto is_plain_const = [](const Expr& e) {
        if (!e || e->Type() != TT::kConstantValue) {
          return false;
        }
        return !AsConst(e).IsNull();
      };
      const bool l_agg = b.Left() && b.Left()->Type() == TT::kAggregateExp;
      const bool r_agg = b.Right() && b.Right()->Type() == TT::kAggregateExp;
      return (l_agg && (r_agg || is_plain_const(b.Right()))) ||
             (r_agg && is_plain_const(b.Left()));
    };
    if (may_cache_logical && !plan_cache_exact_only_ &&
        !plan_cache_parameters_.empty() && sel.WithQueries().empty() &&
        !HasSetOps(sel) && !sel.HasDistinctOn() && !sel.AsStruct() &&
        !sel.HasLimit() && sel.Offset() == 0 && !sel.WithTies() &&
        !sel.IsGroupByAll() && sel.GroupingSets().empty() &&
        sel.GroupingSetKeys().empty() && sel.Qualify() == nullptr &&
        having_only_agg_comparisons(having_only_agg_comparisons,
                                    sel.Having()) &&
        logical_all_plain_sources && !logical_skip_disj_slots &&
        rg::all_of(sel.GroupByOrdinals(),
                   [](size_t ord) { return ord == 0; }) &&
        rg::all_of(sel.OrderBy(), [](const SelStmt::OrderByTerm& t) {
          return !t.ordinal_resolved && t.resolved_ordinal == 0;
        })) {
      SqlLiteralSlots lslots{.parameters = &plan_cache_parameters_};
      bool disallow_slots = false;
      const bool has_star_select = sr::SelectListHasStarOrModifiers(sel);
      vector<NamedExpr> new_sel = sel.SelectList();
      logical_slotted_select.reserve(new_sel.size());
      logical_slotted_select_cursor_start.reserve(new_sel.size());
      for (NamedExpr& item : new_sel) {
        const size_t before = lslots.cursor;
        logical_slotted_select_cursor_start.push_back(before);
        item.expression = lslots.Apply(item.expression);
        logical_slotted_select.push_back(item.expression);
        if (lslots.cursor != before && item.name.empty() && has_star_select) {
          disallow_slots = true;
        }
      }
      vector<SelSrc> new_srcs = sel.Sources();
      for (SelSrc& src : new_srcs) {
        src.join_condition = lslots.Apply(src.join_condition);
      }
      Expr new_where = lslots.Apply(sel.WhereClause());
      for (const Expr& g : sel.GroupBy()) {
        const size_t before = lslots.cursor;
        (void)lslots.Apply(g);
        if (lslots.cursor != before) {
          disallow_slots = true;
        }
      }
      Expr new_having = lslots.Apply(sel.Having());
      for (const auto& term : sel.OrderBy()) {
        const size_t before = lslots.cursor;
        (void)lslots.Apply(term.expression);
        if (lslots.cursor != before) {
          disallow_slots = true;
        }
      }
      if (lslots.Complete() && !disallow_slots) {
        work_sel.SetSelectList(std::move(new_sel));
        work_sel.SetSources(std::move(new_srcs));
        work_sel.SetWhereClause(std::move(new_where));
        if (sel.Having() != nullptr) {
          work_sel.SetHaving(std::move(new_having));
        }
        Expr psp_where = work_sel.WhereClause();
        string psp_err;
        if (PopulateFromSources(&psp_query, work_sel, &psp_where, &psp_err)
                .ok()) {
          psp_query.where_ = std::move(psp_where);
          use_logical_slots = true;
        }
      }
    }
    const SelStmt& active_sel = use_logical_slots ? work_sel : sel;
    auto plan_or = TryOptimizeLogicalSelect(
        active_sel, database_, ce_feedback_.get(), ctx, logical_opt_opts);
    if (plan_or.HasValue() && plan_or.Value() != nullptr) {
      Plan logical_plan = plan_or.MoveValue();
      if (derived_plan_out != nullptr) {
        clear_plan_cache_candidate();
        *derived_plan_out = std::move(logical_plan);
        return StatusOr<Executor>(Executor{});
      }
      const Schema& out_sc = logical_plan->GetSchema();
      if (sr::SelectListHasStarOrModifiers(sel) ||
          result_column_names_.size() != out_sc.ColumnCount() ||
          rg::find(result_column_names_, "*") != result_column_names_.end()) {
        result_column_names_.clear();
        result_column_names_.reserve(out_sc.ColumnCount());
        for (size_t i = 0; i < out_sc.ColumnCount(); ++i) {
          result_column_names_.push_back(out_sc.GetColumn(i).Name().name);
        }
      }
      const auto reuse = SearchReuseFor(logical_plan, plan_cache_source_sql_);
      const bool allow_logical_param =
          use_logical_slots && reuse == SearchReuse::kComplete;
      const bool can_cache_logical =
          may_cache_logical && reuse != SearchReuse::kNever &&
          !logical_plan->OrderIsMeasured() &&
          !logical_plan->DependsOnClusteredOrder() &&
          !logical_plan->DependsOnSnapshotProof() &&
          (use_logical_slots || !logical_plan->ContainsParameterSlots());
      if (!can_cache_logical) {
        clear_plan_cache_candidate();
      }
      const auto& logical_info_est = logical_plan->ExplainInfo().estimated_rows;
      const double logical_est_rows =
          (logical_info_est.has_value() && std::isfinite(*logical_info_est) &&
           *logical_info_est >= 0.0)
              ? *logical_info_est
              : static_cast<double>(logical_plan->EmitRowCount());
      const optional<double> logical_raw_est_rows =
          PlanRawEstimatedRows(*logical_plan);
      struct LocalLogicalPendingCeFeedback {
        feedback::FeedbackKey key{};
        optional<feedback::FeedbackKey> template_key;
        double estimated_rows{0.0};
        optional<double> raw_estimated_rows;
        uint64_t generation{0};
        vector<string> tables;
      };
      optional<LocalLogicalPendingCeFeedback> pending_ce_feedback;
      optional<CompiledPlan::SelectShape::CeFeedbackSpec>
          pending_ce_feedback_spec;
      vector<CeFeedbackNodeTarget> intermediate_ce_targets;
      vector<CompiledPlan::SelectShape::CeFeedbackNodeSpec>
          intermediate_ce_specs;
      uint64_t intermediate_ce_generation = 0;
      if (ce_feedback_eligible_logical) {
        QueryData fb_query;
        Expr fb_where = active_sel.WhereClause();
        string fb_err;
        if (PopulateFromSources(&fb_query, active_sel, &fb_where, &fb_err)
                .ok()) {
          fb_query.where_ = std::move(fb_where);
          OptimizerOptions fb_opt_opts = logical_opt_opts;
          fb_opt_opts.expression_rules.Remove("inner_join_not_null_inference");
          optional<CompiledPlan::SelectShape::CeFeedbackSpec> local_spec;
          vector<string> fb_phys_tables;
          optional<feedback::FeedbackKey> fb_template_key;
          if (auto key = TryBuildCeFeedbackKey(
                  fb_query, ctx, fb_opt_opts, inherited_shared_ctes_,
                  &local_spec, &fb_phys_tables, &fb_template_key)) {
            vector<string> lower_tbls;
            lower_tbls.reserve(fb_phys_tables.size());
            for (const string& t : fb_phys_tables) {
              lower_tbls.push_back(AsciiToLower(t));
            }
            if (local_spec.has_value() && can_cache_logical) {
              local_spec->estimated_rows = logical_est_rows;
              local_spec->raw_estimated_rows = logical_raw_est_rows;
              pending_ce_feedback_spec = std::move(local_spec);
            }
            if (fb_query.from_.size() > 1) {
              const vector<Expr>* pre_where =
                  pending_ce_feedback_spec.has_value()
                      ? &pending_ce_feedback_spec->conjuncts
                      : (local_spec.has_value() ? &local_spec->conjuncts
                                                : nullptr);
              intermediate_ce_targets = CollectIntermediateCeFeedbackTargets(
                  logical_plan, fb_query, ctx, fb_opt_opts,
                  inherited_shared_ctes_, *key, pre_where,
                  /*allow_agg_descent=*/false,
                  /*allow_limit_above_agg=*/false,
                  can_cache_logical ? &intermediate_ce_specs : nullptr,
                  /*slots_preserved=*/pending_ce_feedback_spec.has_value() ||
                      local_spec.has_value());
            }
            intermediate_ce_generation = ce_feedback_->Generation();
            pending_ce_feedback = LocalLogicalPendingCeFeedback{
                .key = *key,
                .template_key = fb_template_key,
                .estimated_rows = logical_est_rows,
                .raw_estimated_rows = logical_raw_est_rows,
                .generation = intermediate_ce_generation,
                .tables = std::move(lower_tbls),
            };
          }
        }
      } else if (ce_feedback_intermediate_eligible_logical) {
        QueryData fb_query;
        const bool has_base_fb_query = BuildIntermediateCeFeedbackQuery(
            active_sel, ctx, inherited_shared_ctes_, &fb_query);
        if (!has_base_fb_query) {
          fb_query = QueryData{};
        }
        const bool allow_ext_tree =
            SelectAllowsExtendedCeFeedbackTree(active_sel);
        const bool allow_ext_agg =
            allow_ext_tree && has_outer_agg_or_group_logical &&
            active_sel.GroupingSets().empty() &&
            active_sel.GroupingSetKeys().empty() && !active_sel.IsGroupByAll();
        if (has_base_fb_query || allow_ext_tree || allow_ext_agg) {
          OptimizerOptions fb_opt_opts = logical_opt_opts;
          fb_opt_opts.expression_rules.Remove("inner_join_not_null_inference");
          unordered_set<size_t> raw_pred_slots;
          const bool track_pred_slots =
              use_logical_slots && !SelectHasJoinOrWhereSubquery(active_sel);
          if (track_pred_slots) {
            CollectSelectPredParamSlots(active_sel, &raw_pred_slots);
          }
          intermediate_ce_targets = CollectIntermediateCeFeedbackTargets(
              logical_plan, fb_query, ctx, fb_opt_opts, inherited_shared_ctes_,
              nullopt, nullptr,
              /*allow_agg_descent=*/has_outer_agg_or_group_logical,
              /*allow_limit_above_agg=*/has_outer_agg_or_group_logical &&
                  !logical_limit_zero,
              can_cache_logical ? &intermediate_ce_specs : nullptr,
              /*slots_preserved=*/use_logical_slots,
              /*allow_agg_emit=*/allow_ext_agg,
              /*allow_tree_emit=*/allow_ext_tree,
              track_pred_slots ? &raw_pred_slots : nullptr);
          if (!intermediate_ce_targets.empty()) {
            intermediate_ce_generation = ce_feedback_->Generation();
          }
        }
      }
      vector<Expr> installed_slots;
      if (can_cache_logical && allow_logical_param) {
        installed_slots =
            InstallPlanSlots(logical_plan, plan_cache_parameters_);
      }
      std::shared_ptr<UnprunedFactCollector> logical_unpruned_facts;
      POpts pipe_opts =
          MakePipeOpts(POpts::kAutoDop, capture_pipeline_explain_,
                       MakeSubqueryExecutor(), MakeGroupedBinder());
      pipe_opts.collect_runtime_facts = !intermediate_ce_targets.empty();
      if (pipe_opts.collect_runtime_facts) {
        logical_unpruned_facts = make_shared<UnprunedFactCollector>();
        pipe_opts.unpruned_facts = logical_unpruned_facts;
      }
      if (can_cache_logical && !plan_cache_fingerprint_.empty()) {
        pipe_opts.on_l1b_triggered = [fp = plan_cache_fingerprint_,
                                      opt_bits = CurrentPlanOptToggleBits(),
                                      mem = PlanMemorySettings::Current()] {
          ForgetThreadCompiledPlan(fp, opt_bits, mem);
          PreparedPlanCache::Instance().Erase(fp, opt_bits, mem);
        };
      }
      optional<HighQuery> prepared_logical;
      auto exec_or = PipelineLowering::LowerToExecutor(
          logical_plan, ctx, std::move(pipe_opts),
          can_cache_logical ? &prepared_logical : nullptr);
      if (!exec_or.HasValue()) {
        return exec_or;
      }
      Executor exec = exec_or.MoveValue();
      if (has_vector_search && derived_plan_out == nullptr &&
          !capture_pipeline_explain_) {
        bool has_vs_leaf = false;
        bool has_non_vs_table_leaf = false;
        auto inspect_leaves = [&](auto&& self, const PlanBase* p) -> void {
          if (p == nullptr) {
            return;
          }
          if (p->NodeKind() == PlanKind::kVectorSearch) {
            has_vs_leaf = true;
            return;
          }
          const auto kids = p->PlanChildren();
          if (kids.empty()) {
            if (p->ScanSource() != nullptr) {
              has_non_vs_table_leaf = true;
            }
            return;
          }
          for (const PlanBase* c : kids) {
            self(self, c);
          }
        };
        inspect_leaves(inspect_leaves, logical_plan.get());
        if (has_vs_leaf && !has_non_vs_table_leaf) {
          // #39665: post-filter VECTOR_SEARCH already materialized HNSW hits in
          // OpenVectorScan during Prepare; drain now while `ctx` is live so the
          // returned Executor never dereferences `ctx.txn_` after teardown.
          vector<Row> drained;
          QueryMemoryCharge drain_charge;
          const Status drain_st = RunExceptionSafe(
              [&]() -> Status {
                RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
                DataChunk batch;
                while (exec->NextBatch(&batch, kDefaultVectorSize) > 0) {
                  RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
                  for (size_t i = 0; i < batch.Size(); ++i) {
                    Row row = batch.RowAt(i);
                    if (!drain_charge.TryAdd(EstimateRowBytes(row))) {
                      return StatusError(
                          SC::kMemoryLimitExceeded,
                          "VECTOR_SEARCH result exceeds query memory budget");
                    }
                    drained.push_back(std::move(row));
                  }
                }
                RETURN_IF_FAIL(exec->GetStatus());
                return ctx.txn_.CheckStatementTimeout();
              },
              "VECTOR_SEARCH result exceeds query memory budget");
          if (!drain_st.ok()) {
            return Fail(&last_error_, drain_st.GetCode(),
                        drain_st.GetMessage());
          }
          exec.reset();
          class MaterializedVectorSearchExecutor final : public ExecutorBase {
           public:
            MaterializedVectorSearchExecutor(vector<Row> rows,
                                             QueryMemoryCharge charge)
                : inner_(std::move(rows)), charge_(std::move(charge)) {}
            size_t NextBatch(DataChunk* dst, size_t max_rows) override {
              const size_t n = inner_.NextBatch(dst, max_rows);
              if (const Status s = inner_.GetStatus(); s != Status::kSuccess) {
                FailWith(s);
              }
              if (n == 0 && max_rows > 0) {
                charge_.ReleaseAll();
              }
              return n;
            }
            void Dump(std::ostream& o, int indent) const override {
              o << Indent(indent) << "MaterializedVectorSearch";
            }

           private:
            ValuesExecutor inner_;
            QueryMemoryCharge charge_;
          };
          exec = Executor(make_shared<MaterializedVectorSearchExecutor>(
              std::move(drained), std::move(drain_charge)));
        }
      }
      result_column_types_ = SchemaColumnTypes(logical_plan->GetSchema());
      result_columns_ = SchemaColumns(logical_plan->GetSchema());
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
      if ((pending_ce_feedback.has_value() ||
           !intermediate_ce_targets.empty()) &&
          exec) {
        vector<string> ce_tables;
        if (pending_ce_feedback.has_value()) {
          ce_tables.insert(ce_tables.end(), pending_ce_feedback->tables.begin(),
                           pending_ce_feedback->tables.end());
        }
        for (const CeFeedbackNodeTarget& tgt : intermediate_ce_targets) {
          ce_tables.insert(ce_tables.end(), tgt.tables.begin(),
                           tgt.tables.end());
        }
        RegisterCeFeedbackMetadataAndHooks(ctx, ce_tables);
        exec = make_shared<CeFeedbackObserverExecutor>(
            std::move(exec), ce_feedback_,
            pending_ce_feedback.has_value()
                ? optional<feedback::FeedbackKey>(pending_ce_feedback->key)
                : nullopt,
            pending_ce_feedback.has_value()
                ? pending_ce_feedback->estimated_rows
                : 0.0,
            pending_ce_feedback.has_value()
                ? pending_ce_feedback->raw_estimated_rows
                : nullopt,
            pending_ce_feedback.has_value() ? pending_ce_feedback->generation
                                            : intermediate_ce_generation,
            ctx.txn_.CancelSignal(),
            pending_ce_feedback.has_value()
                ? std::move(pending_ce_feedback->tables)
                : vector<string>{},
            std::move(intermediate_ce_targets),
            pending_ce_feedback.has_value() ? pending_ce_feedback->template_key
                                            : nullopt,
            std::move(logical_unpruned_facts));
      }
      if (can_cache_logical && prepared_logical &&
          IsCatalogClean(ctx, *database_)) {
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        if (!installed_slots.empty() &&
            HighQueryHasBakedParameterHints(*prepared_logical)) {
          installed_slots.clear();
        }
        auto shape = make_shared<CompiledPlan::SelectShape>();
        if (reuse == SearchReuse::kExact) {
          shape->bounded_search_sql = plan_cache_source_sql_;
        }
        shape->is_literal_constant = last_query_is_literal_constant_;
        shape->column_names = result_column_names_;
        if (allow_logical_param && !installed_slots.empty() &&
            logical_slotted_select.size() == sel.SelectList().size()) {
          vector<Expr> name_exprs(result_column_names_.size());
          bool any_parametric = false;
          for (size_t i = 0; i < result_column_select_index.size() &&
                             i < result_column_names_.size();
               ++i) {
            if (result_column_select_index[i].has_value()) {
              const size_t idx = *result_column_select_index[i];
              if (idx < logical_slotted_select.size() &&
                  logical_slotted_select[idx] &&
                  ContainsParameterSlot(logical_slotted_select[idx])) {
                Expr candidate;
                if (i < raw_column_name_expressions.size() &&
                    raw_column_name_expressions[i] &&
                    idx < logical_slotted_select_cursor_start.size()) {
                  size_t cursor = logical_slotted_select_cursor_start[idx];
                  bool ok = true;
                  candidate =
                      SlotizeLiterals(raw_column_name_expressions[i], &cursor,
                                      &ok, &plan_cache_parameters_, nullptr);
                  if (!ok || !ContainsParameterSlot(candidate)) {
                    candidate.reset();
                  }
                }
                if (!candidate) {
                  candidate = logical_slotted_select[idx];
                }
                name_exprs[i] = std::move(candidate);
                any_parametric = true;
              }
            }
          }
          if (any_parametric) {
            for (Expr& expr : name_exprs) {
              if (expr) {
                (void)CollectParameterSlots(&expr, &installed_slots);
              }
            }
            shape->column_name_expressions = std::move(name_exprs);
          }
        }
        shape->column_types = result_column_types_;
        shape->columns = result_columns_;
        if (pending_ce_feedback_spec.has_value()) {
          shape->ce_feedback = std::move(pending_ce_feedback_spec);
        }
        if (!intermediate_ce_specs.empty()) {
          shape->ce_feedback_nodes = std::move(intermediate_ce_specs);
        }
        auto compiled = make_shared<CompiledPlan>();
        compiled->kind = has_logical_grouping
                             ? CompiledPlan::Kind::kGroupedSelect
                             : CompiledPlan::Kind::kSelect;
        compiled->database = database_;
        compiled->catalog_instance_id = logical_fill_catalog_id;
        compiled->epoch = logical_fill_epoch;
        compiled->table_stats_epochs = std::move(logical_fill_stats_epochs);
        compiled->opt_bits = CurrentPlanOptToggleBits();
        compiled->parameters = plan_cache_parameters_;
        compiled->parameter_slots = std::move(installed_slots);
        if (!compiled->parameter_slots.empty()) {
          prepared_logical->program.DiscardStatementHints();
        }
        compiled->program =
            make_shared<const HighQuery>(std::move(*prepared_logical));
        compiled->retained_tables = CollectMapValues(ctx.tables_);
        compiled->retained_stats = CollectMapValues(ctx.stats_);
        compiled->select_shape = std::move(shape);
        // Share immutable bounded column reads and literal-free scalar
        // aggregates across workers. Each replay reads the current snapshot.
        const bool plain_single_table_read =
            !dml_fold_applied_ && compiled->parameter_slots.empty() &&
            !logical_plan->ContainsParameterSlots() &&
            sel.Sources().size() == 1 &&
            logical_plan->ScanSource() != nullptr &&
            logical_plan->ScanSource()->GetSchema().Name() ==
                sel.Sources()[0].table &&
            !sel.Sources()[0].query && !sel.Sources()[0].unnest &&
            !sel.Sources()[0].sample && !sel.Sources()[0].join_condition &&
            IsStrictFlat(sel) && !sel.Distinct() && sel.GroupBy().empty() &&
            (!sel.WhereClause() ||
             (sel.WhereClause()->Type() == TT::kConstantValue &&
              AsConst(sel.WhereClause()).Truthy()));
        const auto bare_col = [](const Expr& e) {
          return e && e->Type() == TT::kColumnValue;
        };
        const auto bare_item = [&](const NamedExpr& i) {
          return bare_col(i.expression);
        };
        const auto bare_order = [&](const SelStmt::OrderByTerm& t) {
          return bare_col(t.expression);
        };
        const bool is_bounded_read = sel.HasLimit() && !sel.OrderBy().empty() &&
                                     !has_logical_grouping &&
                                     rg::all_of(sel.SelectList(), bare_item) &&
                                     rg::all_of(sel.OrderBy(), bare_order);
        const bool is_scalar_agg =
            has_logical_grouping && compiled->parameters.empty() &&
            !sel.HasLimit() && sel.Offset() == 0 && sel.OrderBy().empty() &&
            sel.Having() == nullptr &&
            rg::all_of(sel.SelectList(), [&](const auto& i) {
              return IsImmutableReadExpr(i.expression);
            });
        const auto safe_item = [](const auto& item) {
          return IsImmutableReadExpr(item.expression);
        };
        const bool is_immutable_grouped_read =
            has_logical_grouping && compiled->parameters.empty() &&
            !dml_fold_applied_ && compiled->parameter_slots.empty() &&
            !logical_plan->ContainsParameterSlots() && IsStrictFlat(sel) &&
            sel.Sources().size() == 1 && !sel.Sources()[0].query &&
            !sel.Sources()[0].sample && !sel.Sources()[0].unnest &&
            !sel.Sources()[0].join_condition &&
            IsImmutableReadExpr(sel.WhereClause()) &&
            IsImmutableReadExpr(sel.Having()) &&
            rg::all_of(sel.GroupBy(), IsImmutableReadExpr) &&
            rg::all_of(sel.SelectList(), safe_item) &&
            rg::all_of(sel.OrderBy(), safe_item);
        if (reuse == SearchReuse::kComplete &&
            ((plain_single_table_read && (is_bounded_read || is_scalar_agg)) ||
             is_immutable_grouped_read)) {
          compiled->immutable_exact_read = true;
          StoreCompiledPlan(plan_cache_fingerprint_, compiled);
        }
        if (!compiled->parameter_slots.empty()) {
          exec = RetainCompiledPlan(std::move(exec), compiled);
        }
        const bool allow_global_share =
            inherited_shared_ctes_.empty() &&
            search_step_budget_for_test_ == 0 && !dml_fold_applied_ &&
            allow_snapshot_proof_scans_ && !capture_pipeline_explain_ &&
            !CompliancePrimaryKeyMode() && reuse == SearchReuse::kComplete;
        StoreCompiledPlanWithPsp(ctx, database_, plan_cache_fingerprint_,
                                 logical_fill_catalog_id, logical_fill_epoch,
                                 compiled->table_stats_epochs, psp_query,
                                 plan_cache_parameters_, allow_logical_param,
                                 allow_global_share, std::move(compiled));
      }
      return StatusOr<Executor>(
          WithPlanExplain(std::move(exec), std::move(logical_plan)));
    }
    if (!plan_or.HasValue()) {
      const SC code = plan_or.GetStatus().GetCode();
      if (code == SC::kQueryCanceled || code == SC::kMemoryLimitExceeded ||
          code == SC::kNoSpace || code == SC::kInvalidArgument ||
          code == SC::kAmbiguousQuery ||
          (has_vector_search && code == SC::kNotExists)) {
        last_error_ = plan_or.GetStatus().GetMessage();
        return StatusOr<Executor>(plan_or.GetStatus());
      }
    }
    return nullopt;
  };
  const bool plain_direct_sources =
      sel.WithQueries().empty() && !HasSetOps(sel) && !sel.Sources().empty() &&
      rg::all_of(sel.Sources(), [](const SelSrc& s) {
        return !s.table.empty() && !s.query && !s.unnest && !s.is_lateral &&
               !s.vector_search.has_value() && s.using_columns.empty() &&
               s.nested_sources.empty();
      });
  if (plain_direct_sources) {
    if (Status gc = ValidateGroupedSelectColumns(sel, ctx, &lifted, nullptr);
        !gc.ok()) {
      last_error_ = gc.GetMessage();
      return gc;
    }
  }
  bool tried_logical_select = false;
  if (sel.UnionAll().empty() || !sel.WithQueries().empty()) {
    tried_logical_select = true;
    if (auto res = try_optimize_logical_select(); res.has_value()) {
      return std::move(*res);
    }
  }
  const bool has_setop =
      !sel.UnionAll().empty() || (sel.GetSetOperationTree() != nullptr &&
                                  sel.GetSetOperationTree()->grouped);
  const bool had_union_all =
      !sel.UnionAll().empty() &&
      (sel.SetOperationKinds().size() < sel.UnionAll().size() ||
       rg::any_of(sel.SetOperationKinds(), [](SetOperationKind k) {
         return k == SetOperationKind::kUnionAll;
       }));
  const bool merged_union_branches = MergeCompatibleUnionBranches(&sel, ctx);
  if (merged_union_branches && had_union_all) {
    plan_cache_exact_only_ = true;
  }
  const bool setop_with_ok =
      sel.WithQueries().empty() ||
      (!for_update && !has_table_sample &&
       rg::all_of(sel.WithQueries(), [&](const auto& kv) {
         return static_cast<bool>(kv.second);
       }));
  if (has_setop && setop_with_ok) {
    if (!tried_logical_select || merged_union_branches) {
      if (auto res = try_optimize_logical_select(); res.has_value()) {
        return std::move(*res);
      }
    }
    return ExecuteSetOperation(sel, ctx, derived_plan_out);
  }
  if (has_setop) {
    return FailCode(&last_error_, Status::kNotImplemented,
                    "set operation with this clause combination is not "
                    "supported");
  }
  if (has_vector_search) {
    // Fallback only when a non-VECTOR_SEARCH construct in the enclosing SELECT
    // was declined by LowerSelectToLogicalNode: lift each VECTOR_SEARCH leaf
    // into a flat derived subquery so the inner query still optimizes natively
    // in Cascades. Guard against re-wrapping an already-bare single-source
    // VECTOR_SEARCH derived subquery.
    const bool is_bare_single_vs =
        sel.Sources().size() == 1 &&
        sel.Sources()[0].vector_search.has_value() &&
        sel.Sources()[0].nested_sources.empty() && sel.WithQueries().empty() &&
        !HasSetOps(sel) && !sel.WhereClause() && sel.GroupBy().empty() &&
        !sel.Having() && !sel.Qualify() && sel.OrderBy().empty() &&
        !sel.HasLimit() && sel.Offset() == 0 && !sel.Distinct() &&
        !sel.HasDistinctOn();
    if (derived_plan_out != nullptr && is_bare_single_vs) {
      return Fail(&last_error_, SC::kNotImplemented,
                  "VECTOR_SEARCH lowering failed");
    }
    bool rewrote_vs = false;
    auto rewrite_vs_src = [&](auto& self, SelSrc& s) -> void {
      if (s.vector_search.has_value()) {
        const string eff_alias =
            s.alias.empty() ? s.vector_search->table : s.alias;
        auto inner = make_shared<SelStmt>();
        SelSrc inner_src;
        inner_src.table = s.vector_search->table;
        inner_src.alias = eff_alias;
        inner_src.vector_search = std::move(s.vector_search);
        s.vector_search.reset();
        inner->SetSources({std::move(inner_src)});
        inner->SetSelectList(
            {NamedExpr("", ColumnValueExp(CN(eff_alias, "*")))});
        s.query = std::move(inner);
        s.table.clear();
        s.alias = eff_alias;
        rewrote_vs = true;
        return;
      }
      for (SelSrc& ns : s.nested_sources) {
        self(self, ns);
      }
    };
    vector<SelSrc> updated_vs_sources = sel.Sources();
    for (SelSrc& s : updated_vs_sources) {
      rewrite_vs_src(rewrite_vs_src, s);
    }
    if (rewrote_vs) {
      sel.SetSources(std::move(updated_vs_sources));
    }
  }
  const auto is_uncorr_vector_search = [](const SelSrc& s) -> bool {
    if (!s.vector_search.has_value()) {
      return true;
    }
    const auto is_closed = [](const Expr& e) {
      return !e || (!rd::ContainsQuery(e) && e->TouchedColumns().empty());
    };
    const auto& vs = *s.vector_search;
    return is_closed(vs.query) && is_closed(vs.top_k) &&
           is_closed(vs.ef_search);
  };
  const auto is_plain_uncorr_derived = [&](const SelStmt& dq,
                                           vector<string>* out_cols) -> bool {
    if (dq.Sources().empty() || !dq.WithQueries().empty() || HasSetOps(dq) ||
        dq.Qualify() || dq.HasDistinctOn() || !dq.GroupingSets().empty() ||
        !dq.GroupingSetKeys().empty()) {
      return false;
    }
    vector<string> dcols;
    dcols.reserve(dq.SelectList().size());
    for (const NamedExpr& ne : dq.SelectList()) {
      if (!ne.expression || ne.star_modifiers != nullptr ||
          IsStarColumn(UnwrapValueTableStar(ne.expression)) ||
          rd::ContainsQuery(ne.expression)) {
        return false;
      }
      string cn = ne.name;
      if (cn.empty() && ne.expression->Type() == TT::kColumnValue) {
        cn = AsCol(ne.expression).name;
      }
      if (cn.empty()) {
        return false;
      }
      dcols.push_back(std::move(cn));
    }
    vector<std::pair<string, shared_ptr<Table>>> d_tables;
    d_tables.reserve(dq.Sources().size());
    for (const SelSrc& ds : dq.Sources()) {
      if (ds.query || ds.unnest || ds.is_lateral || ds.sample.has_value() ||
          !is_uncorr_vector_search(ds) || ds.table.empty()) {
        return false;
      }
      auto dt = ctx.GetTable(ds.table);
      if (!dt.HasValue() || !dt.Value()) {
        return false;
      }
      d_tables.emplace_back(ds.alias.empty() ? ds.table : ds.alias,
                            dt.MoveValue());
    }
    const auto d_col_ok = [&](const CN& c) {
      if (c.name == "*") {
        return c.schema.empty() || rg::any_of(d_tables, [&](const auto& kv) {
                 return EqCi(c.schema, kv.first);
               });
      }
      return rg::any_of(d_tables, [&](const auto& kv) {
        return (c.schema.empty() || EqCi(c.schema, kv.first)) &&
               kv.second->GetSchema().Offset(CN("", c.name)) >= 0;
      });
    };
    const auto d_expr_ok = [&](const Expr& e) {
      return !e || (!rd::ContainsQuery(e) &&
                    rg::all_of(e->TouchedColumns(), d_col_ok));
    };
    if (!d_expr_ok(dq.WhereClause()) || !d_expr_ok(dq.Having()) ||
        !rg::all_of(dq.GroupBy(), d_expr_ok) ||
        !rg::all_of(dq.OrderBy(),
                    [&](const SelStmt::OrderByTerm& t) {
                      return d_expr_ok(t.expression);
                    }) ||
        !rg::all_of(
            dq.Sources(),
            [&](const SelSrc& ds) { return d_expr_ok(ds.join_condition); }) ||
        !rg::all_of(dq.SelectList(), [&](const NamedExpr& ne) {
          return d_expr_ok(ne.expression);
        })) {
      return false;
    }
    *out_cols = std::move(dcols);
    return true;
  };
  // Lift uncorrelated scalar-aggregate subqueries in WHERE or HAVING
  // (guaranteed to produce exactly 1 row) to a derived CROSS JOIN so Cascades
  // + OOC pipeline execute them directly.
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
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
    const auto can_hoist_through = [](const Expr& n) -> bool {
      if (!n) {
        return false;
      }
      switch (n->Type()) {
        case TT::kQueryExp:
        case TT::kCaseExp:
        case TT::kLambdaExp:
        case TT::kWindowFunctionExp:
        case TT::kAggregateExp:
        case TT::kInExp:
          return false;
        case TT::kBinaryExp:
          return n->AsBinaryExpression().Op() != BO::kOr;
        case TT::kFunctionCallExp: {
          const string up =
              AsciiToUpper(n->AsFunctionCallExpression().FuncName());
          return up != "IF" && up != "IIF" && up != "IFNULL" && up != "NVL" &&
                 up != "NVL2" && up != "COALESCE" && up != "IFERROR" &&
                 up != "ISERROR" && up != "NULLIFERROR";
        }
        default:
          return true;
      }
    };
    auto lift_scalar_in = [&](const Expr& root, bool wrap_min) -> Expr {
      return MapExpression(root, can_hoist_through, [&](const Expr& n) -> Expr {
        if (!n || n->Type() != TT::kQueryExp) {
          return n;
        }
        const auto& qe = n->AsQueryExpression();
        if (qe.Exists() || qe.Test() || qe.ArrayResult() || !qe.Query()) {
          return n;
        }
        const SelStmt* sub = qe.Query().get();
        if (sub->AsStruct() || !sub->WithQueries().empty() || HasSetOps(*sub) ||
            !sub->GroupBy().empty() || !sub->GroupingSets().empty() ||
            !sub->GroupingSetKeys().empty() || sub->Having() ||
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
          if (ss.unnest || ss.is_lateral || ss.sample.has_value() ||
              !is_uncorr_vector_search(ss)) {
            return n;
          }
          if (ss.query) {
            vector<string> dnames;
            if (ss.alias.empty() ||
                !is_plain_uncorr_derived(*ss.query, &dnames)) {
              return n;
            }
            vector<Column> dcols;
            dcols.reserve(dnames.size());
            for (const string& cn : dnames) {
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
            return c.schema.empty() ||
                   rg::any_of(sub_schemas, [&](const auto& kv) {
                     return EqCi(c.schema, kv.first);
                   });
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
            !expr_uncorr(sub_out.expression) ||
            !rg::all_of(sub->Sources(),
                        [&](const SelSrc& ss) {
                          return expr_uncorr(ss.join_condition);
                        }) ||
            !rg::all_of(sub->OrderBy(), [&](const SelStmt::OrderByTerm& t) {
              return expr_uncorr(t.expression);
            })) {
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
      plan_cache_exact_only_ = true;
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
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
      !for_update && !sel.GroupBy().empty() && rd::HasWindowFunctions(sel) &&
      !ShouldDeferGroupedWindowAstSplit(sel) && !sel.Qualify() &&
      !sel.HasDistinctOn() && !sel.AsStruct() && !sel.IsGroupByAll() &&
      !sel.Distinct() && !sel.Sources().empty() &&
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
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !has_table_sample &&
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
          !sub->GroupingSets().empty() || !sub->GroupingSetKeys().empty() ||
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
        if (ss.unnest || ss.is_lateral || ss.sample.has_value() ||
            !is_uncorr_vector_search(ss)) {
          sub_plain = false;
          break;
        }
        if (ss.query) {
          vector<string> dcols;
          if (ss.alias.empty() || !is_plain_uncorr_derived(*ss.query, &dcols)) {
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
          return c.schema.empty() ||
                 rg::any_of(sub_tables,
                            [&](const auto& kv) {
                              return EqCi(c.schema, kv.first);
                            }) ||
                 rg::any_of(sub_derived, [&](const auto& kv) {
                   return EqCi(c.schema, kv.first);
                 });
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
          !rg::all_of(sub->GroupBy(), expr_uncorrelated) ||
          !rg::all_of(sub->OrderBy(),
                      [&](const SelStmt::OrderByTerm& t) {
                        return expr_uncorrelated(t.expression);
                      }) ||
          !rg::all_of(sub->Sources(), [&](const SelSrc& ss) {
            return expr_uncorrelated(ss.join_condition);
          })) {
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
        for (const SelSrc* leaf : LeafSources(sel)) {
          const SelSrc& os = *leaf;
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
      plan_cache_exact_only_ = true;
    }
  }
  unordered_map<string, Plan> derived_plans;
  struct LiftedUnnestStar {
    Schema star_schema;
    string offset_alias;
    string offset_slot;
  };
  unordered_map<string, LiftedUnnestStar> lifted_unnest_stars;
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
  // Binds FROM references to CTEs in `ctes` to their shared plans.
  const auto bind_cte_sources = [&](auto& self,
                                    const unordered_map<string, Plan>& ctes,
                                    vector<SelSrc>* srcs) -> bool {
    bool bound_any = false;
    for (SelSrc& s : *srcs) {
      // Operands of a parenthesized join are references like any other.
      bound_any |= self(self, ctes, &s.nested_sources);
      if (s.query || s.unnest || s.is_lateral || s.table.empty()) {
        continue;
      }
      const auto it = ctes.find(s.table);
      if (it == ctes.end() || !it->second) {
        continue;
      }
      const auto local = sel.WithQueries().find(s.table);
      if (&ctes == &inherited_shared_ctes_ &&
          local != sel.WithQueries().end()) {
        continue;
      }
      const string eff = s.alias.empty() ? s.table : s.alias;
      if (derived_plans.contains(eff)) {
        continue;
      }
      auto shared = make_shared<RelationRenamePlan>(it->second, eff, "");
      shared->SetSharedCte(true);
      Plan bound = std::move(shared);
      if (s.sample.has_value()) {
        bound = make_shared<RelationRenamePlan>(
            make_shared<SamplePlan>(std::move(bound), *s.sample), eff, "");
        s.sample.reset();
      }
      derived_plans.emplace(eff, std::move(bound));
      s.query = local != sel.WithQueries().end() ? local->second
                                                 : make_shared<SelStmt>();
      s.alias = eff;
      s.table.clear();
      bound_any = true;
    }
    return bound_any;
  };
  // Bind any FROM references to inherited Shared-CTE plans passed from a
  // parent statement (multi-stage CTEs or nested derived tables over CTEs).
  if (!inherited_shared_ctes_.empty() && !HasSetOps(sel) && !for_update) {
    vector<SelSrc> updated_sources = sel.Sources();
    if (bind_cte_sources(bind_cte_sources, inherited_shared_ctes_,
                         &updated_sources)) {
      sel.SetSources(std::move(updated_sources));
      clear_plan_cache_candidate();
    }
  }
  // Phase 3B+: Lazy Multi-Stage & Nested Shared-CTE DAG lowering. Plan
  // non-recursive CTE bodies once in WithQueryOrder() without speculative
  // execution, sharing one OocSharedCteSink across all FROM references
  // (top-level, later CTEs, and nested derived tables).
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
  // Snapshot catalog/stats epochs before planning local CTEs (and before
  // ClearWithQueries strips their definitions) so top-level queries whose
  // inherited_shared_ctes_ is populated strictly by local CTEs can still cache
  // exact-parameter plans safely.
  LocalCteCacheSnapshot pending_cte_snapshot;
  bool pending_cte_snapshot_ok = false;
  if (derived_plan_out == nullptr && !plan_cache_fingerprint_.empty() &&
      !has_outer_inherited_ctes && !sel.WithQueries().empty() &&
      !HasSetOps(sel) && !for_update && database_ != nullptr) {
    bool has_any_mv = false;
    if (database_->HasAnyMaterializedViews()) {
      OptimizerOptions mv_opts;
      PopulateMatViewCandidates(ctx, {}, &mv_opts, &has_any_mv);
    }
    if (has_any_mv) {
      clear_plan_cache_candidate();
    } else if (!dml_fold_applied_ && allow_snapshot_proof_scans_ &&
               IsCatalogClean(ctx, *database_) &&
               !HasSessionLocalDefinitions() && !capture_pipeline_explain_ &&
               !has_vector_search && !StmtContainsRecursiveWith(sel) &&
               !StmtContainsTableSample(sel)) {
      pending_cte_snapshot.catalog_id = database_->CatalogInstanceId();
      pending_cte_snapshot.schema_epoch = database_->SchemaEpoch();
      auto add_tbl = [&](string_view name) {
        if (name.empty()) {
          return;
        }
        string lower = AsciiToLower(name);
        if (pending_cte_snapshot.table_set.insert(lower).second) {
          pending_cte_snapshot.table_stats_epochs.emplace_back(
              lower, database_->TableStatsEpoch(lower));
        }
      };
      for (const string& tbl : CollectReferencedPhysicalTables(sel)) {
        add_tbl(tbl);
      }
      for (const auto& [name, tbl] : ctx.tables_) {
        add_tbl(tbl ? string_view(tbl->GetSchema().Name()) : string_view(name));
      }
      rg::sort(pending_cte_snapshot.table_stats_epochs,
               [](const auto& a, const auto& b) { return a.first < b.first; });
      pending_cte_snapshot_ok = true;
    }
  }
  const auto record_subplan_engine = [](const SqlEngine& sub,
                                        const Plan& sub_plan, bool* fold_out,
                                        PlanCacheAuditResult* audit_out) {
    if (sub.dml_fold_applied_) {
      *fold_out = true;
      audit_out->unsafe = true;
    }
    audit_out->unsafe |= sub.local_cte_cache_.unsafe;
    audit_out->search_incomplete |= sub.local_cte_cache_.search_incomplete;
    audit_out->search_exact_only |= sub.local_cte_cache_.search_exact_only;
    AuditPlanForCache(sub_plan, audit_out);
  };
  const auto activate_local_cte_cache =
      [&](bool local_fold, const PlanCacheAuditResult& local_audit) {
        if (local_fold) {
          dml_fold_applied_ = true;
        }
        if (derived_plan_out != nullptr) {
          local_cte_cache_.unsafe |= local_audit.unsafe || local_fold;
          local_cte_cache_.search_incomplete |= local_audit.search_incomplete;
          local_cte_cache_.search_exact_only |= local_audit.search_exact_only;
        } else if (pending_cte_snapshot_ok && !dml_fold_applied_ &&
                   !plan_cache_fingerprint_.empty()) {
          local_cte_cache_ = pending_cte_snapshot;
          local_cte_cache_.active = true;
          local_cte_cache_.unsafe |= local_audit.unsafe || local_fold;
          local_cte_cache_.search_incomplete |= local_audit.search_incomplete;
          local_cte_cache_.search_exact_only |= local_audit.search_exact_only;
        } else {
          clear_plan_cache_candidate();
        }
      };
  if (!sel.WithQueries().empty() && !lifted.fully_covered && !HasSetOps(sel) &&
      !has_table_sample && !for_update && database_ != nullptr) {
    bool lazy_dml_fold = false;
    PlanCacheAuditResult lazy_audit;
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
      const auto sources_use_cte = [&](auto& self_srcs,
                                       const vector<SelSrc>& srcs) -> bool {
        return rg::any_of(srcs, [&](const SelSrc& s) {
          return expr_uses_cte(expr_uses_cte, s.join_condition) ||
                 expr_uses_cte(expr_uses_cte, s.unnest) ||
                 (s.query && self(self, *s.query)) ||
                 self_srcs(self_srcs, s.nested_sources);
        });
      };
      if (sources_use_cte(sources_use_cte, st.Sources())) {
        return true;
      }
      for (const auto& br : st.UnionAll()) {
        if (br && self(self, *br)) {
          return true;
        }
      }
      return false;
    };
    unordered_map<string, Plan> planned_ctes = inherited_shared_ctes_;
    unordered_map<string, Plan> local_ctes;
    bool ctes_planned = false;
    bool ctes_plan_ok = false;
    auto ensure_planned_ctes = [&]() -> bool {
      if (ctes_planned) {
        return ctes_plan_ok;
      }
      ctes_planned = true;
      for (const string& name : ordered_names) {
        if (preplanned_from_setop_.contains(name)) {
          if (auto it = inherited_shared_ctes_.find(name);
              it != inherited_shared_ctes_.end() && it->second) {
            continue;
          }
        }
        const auto& body = sel.WithQueries().at(name);
        if (stmt_expr_uses_cte(stmt_expr_uses_cte, *body)) {
          return false;
        }
      }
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
        SqlEngine cte_engine(*database_);
        cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
        cte_engine.search_step_budget_for_test_ = search_step_budget_for_test_;
        cte_engine.ce_feedback_ = ce_feedback_;
        cte_engine.inherited_shared_ctes_ = planned_ctes;
        Plan cte_plan;
        if (!cte_engine
                 .BuildSelectPlan(ctx, make_unique<SelStmt>(*body), &cte_plan)
                 .ok() ||
            !cte_plan || cte_plan->GetSchema().ColumnCount() == 0) {
          return false;
        }
        record_subplan_engine(cte_engine, cte_plan, &lazy_dml_fold,
                              &lazy_audit);
        const Schema& sc = cte_plan->GetSchema();
        unordered_set<string> seen_cols;
        for (size_t i = 0; i < sc.ColumnCount(); ++i) {
          const string& cn = sc.GetColumn(i).Name().name;
          if (cn.empty() || !seen_cols.insert(AsciiToLower(cn)).second ||
              (cn.starts_with("$col") &&
               (i >= cte_engine.result_column_names_.size() ||
                cte_engine.result_column_names_[i] != cn))) {
            return false;
          }
        }
        planned_ctes[name] = cte_plan;
        local_ctes.emplace(name, std::move(cte_plan));
      }
      ctes_plan_ok = true;
      return true;
    };
    auto lookup_rel_schema = [&](const string& table_name) -> optional<Schema> {
      if (table_name.empty()) {
        return nullopt;
      }
      if (auto it = planned_ctes.find(table_name);
          it != planned_ctes.end() && it->second) {
        return it->second->GetSchema();
      }
      for (const auto& [k, p] : planned_ctes) {
        if (p && EqCi(k, table_name)) {
          return p->GetSchema();
        }
      }
      if (auto tbl = ctx.GetTable(table_name); tbl.HasValue() && tbl.Value()) {
        return tbl.Value()->GetSchema();
      }
      return nullopt;
    };
    auto resolve_source_col =
        [&](const vector<pair<string, optional<Schema>>>& rels,
            const CN& col) -> optional<Column> {
      if (col.name.empty() || col.name == "*") {
        return nullopt;
      }
      optional<Column> found;
      if (!col.schema.empty()) {
        const string qual = AsciiToLower(col.schema);
        for (const auto& [eff, sc] : rels) {
          if (eff != qual) {
            continue;
          }
          if (!sc.has_value()) {
            return nullopt;
          }
          for (size_t i = 0; i < sc->ColumnCount(); ++i) {
            const Column& c = sc->GetColumn(static_cast<slot_t>(i));
            if (EqCi(c.Name().name, col.name)) {
              if (found.has_value()) {
                return nullopt;
              }
              found = c;
            }
          }
        }
        return found;
      }
      for (const auto& [eff, sc] : rels) {
        (void)eff;
        if (!sc.has_value()) {
          return nullopt;
        }
        for (size_t i = 0; i < sc->ColumnCount(); ++i) {
          const Column& c = sc->GetColumn(static_cast<slot_t>(i));
          if (EqCi(c.Name().name, col.name)) {
            if (found.has_value()) {
              return nullopt;
            }
            found = c;
          }
        }
      }
      return found;
    };
    const auto cte_in_key_compatible = [](const Column& a, const Column& b) {
      if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
          a.IsBool() != b.IsBool() || a.IsVector() || b.IsVector() ||
          a.GetCollation() != b.GetCollation()) {
        return false;
      }
      if (a.Type() == VT::kVarChar &&
          static_cast<Collation>(a.GetCollation()) != Collation::kNone) {
        return false;
      }
      const VT t = a.Type();
      return t == VT::kInt64 || t == VT::kDouble || t == VT::kNumeric ||
             t == VT::kDate || t == VT::kTimestamp || t == VT::kDatetime ||
             t == VT::kTime || t == VT::kVarChar || t == VT::kBytes;
    };
    // Rewrite uncorrelated `x IN (SELECT col FROM ...)` referencing a CTE in
    // `cte_names` into an INNER JOIN against `(SELECT DISTINCT col ...)`.
    auto rewrite_cte_in_where = [&](SelStmt* target) -> bool {
      if (target == nullptr || !target->WhereClause() ||
          target->Sources().empty() || target->ForUpdate()) {
        return false;
      }
      for (const NamedExpr& ne : target->SelectList()) {
        const Expr star = UnwrapValueTableStar(ne.expression);
        if (IsStarColumn(star) && AsCol(star).schema.empty()) {
          return false;
        }
      }
      for (const SelSrc& s : target->Sources()) {
        if ((s.join_type != JT::kCross && s.join_type != JT::kInner) ||
            s.from_nested_join || !s.using_columns.empty()) {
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
      optional<vector<pair<string, optional<Schema>>>> outer_rels;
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
            qe.Test()->Type() != TT::kColumnValue || IsStarColumn(qe.Test()) ||
            !qe.Query()) {
          new_conjs.push_back(c);
          continue;
        }
        const SelStmt& sub = *qe.Query();
        unordered_map<string, size_t> sub_refs;
        sr::CountCteReferencesInStatement(sub, cte_names, &sub_refs);
        const bool uses_cte =
            rg::any_of(sub_refs, [](const auto& kv) { return kv.second > 0; });
        if (!uses_cte || !sub.WithQueries().empty() || HasSetOps(sub) ||
            !sub.GroupBy().empty() || !sub.GroupingSets().empty() ||
            !sub.GroupingSetKeys().empty() || sub.IsGroupAll() ||
            sub.IsGroupByAll() || sub.HasDistinctOn() || sub.Having() ||
            sub.Qualify() || sub.HasLimit() || sub.Offset() != 0 ||
            sub.SelectList().size() != 1 || sub.Sources().empty() ||
            !sub.SelectList()[0].expression ||
            sub.SelectList()[0].expression->Type() != TT::kColumnValue ||
            IsStarColumn(sub.SelectList()[0].expression) ||
            rd::StatementContainsVolatileFunction(sub) ||
            (sub.WhereClause() && rd::ContainsQuery(sub.WhereClause()))) {
          new_conjs.push_back(c);
          continue;
        }
        if (!ensure_planned_ctes()) {
          new_conjs.push_back(c);
          continue;
        }
        if (!outer_rels.has_value()) {
          outer_rels.emplace();
          outer_rels->reserve(target->Sources().size());
          for (const SelSrc& s : target->Sources()) {
            const string eff = AsciiToLower(SourceEffectiveName(s));
            optional<Schema> sc;
            if (!s.query && !s.unnest && !s.table.empty()) {
              sc = lookup_rel_schema(s.table);
            }
            outer_rels->emplace_back(eff, std::move(sc));
          }
        }
        unordered_set<string> inner_eff_names;
        vector<pair<string, optional<Schema>>> inner_rels;
        inner_rels.reserve(sub.Sources().size());
        bool sub_ok = true;
        for (const SelSrc& isrc : sub.Sources()) {
          if (isrc.query || isrc.unnest || isrc.sample ||
              isrc.vector_search.has_value() || isrc.is_lateral ||
              isrc.from_nested_join || !isrc.using_columns.empty() ||
              isrc.table.empty() ||
              (isrc.join_type != JT::kCross && isrc.join_type != JT::kInner) ||
              (isrc.join_condition && rd::ContainsQuery(isrc.join_condition))) {
            sub_ok = false;
            break;
          }
          const string eff = AsciiToLower(SourceEffectiveName(isrc));
          if (eff.empty() || !inner_eff_names.insert(eff).second) {
            sub_ok = false;
            break;
          }
          optional<Schema> sc = lookup_rel_schema(isrc.table);
          if (!sc.has_value()) {
            sub_ok = false;
            break;
          }
          inner_rels.emplace_back(eff, std::move(sc));
        }
        const auto all_cols_inner = [&](const Expr& e) {
          if (!e) {
            return true;
          }
          for (const CN& col : e->TouchedColumns()) {
            if (!resolve_source_col(inner_rels, col).has_value()) {
              return false;
            }
          }
          return true;
        };
        if (sub_ok && !all_cols_inner(sub.WhereClause())) {
          sub_ok = false;
        }
        for (const SelSrc& isrc : sub.Sources()) {
          if (!sub_ok) {
            break;
          }
          if (!all_cols_inner(isrc.join_condition)) {
            sub_ok = false;
          }
        }
        // derived_stmt drops sub.OrderBy() (no LIMIT/OFFSET), so only hoist
        // when every ORDER BY term is inner-only, pure, non-throwing, and not
        // an out-of-range integer ordinal (SelectList size is 1).
        for (const auto& term : sub.OrderBy()) {
          if (!sub_ok) {
            break;
          }
          if (!term.expression || rd::ContainsQuery(term.expression) ||
              !all_cols_inner(term.expression) ||
              !SafeToReduceEvaluationCount(term.expression)) {
            sub_ok = false;
            break;
          }
          if (term.expression->Type() == TT::kConstantValue &&
              !ContainsParameterSlot(term.expression) &&
              AsConst(term.expression).type == VT::kInt64 &&
              !AsConst(term.expression).IsNull() &&
              AsConst(term.expression).value.int_value != 1) {
            sub_ok = false;
          }
        }
        const Expr sel_col = sub.SelectList()[0].expression;
        optional<Column> rhs_col =
            sub_ok ? resolve_source_col(inner_rels, AsCol(sel_col)) : nullopt;
        optional<Column> lhs_col =
            rhs_col.has_value()
                ? resolve_source_col(*outer_rels, AsCol(qe.Test()))
                : nullopt;
        if (!sub_ok || !lhs_col.has_value() || !rhs_col.has_value() ||
            !cte_in_key_compatible(*lhs_col, *rhs_col)) {
          new_conjs.push_back(c);
          continue;
        }
        string alias;
        do {
          alias = "__in_cte_" + to_string(seq++);
        } while (!used_aliases.insert(alias).second);
        const string key_name = "__in_cte_k";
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
        if (s.query && !s.is_lateral && s.query->WithQueries().empty()) {
          auto copied = make_shared<SelStmt>(*s.query);
          const auto old_flat = copied->UnionAll();
          const auto old_kinds = copied->SetOperationKinds();
          const auto old_matches = copied->Matches();
          const auto old_tree = copied->GetSetOperationTree();
          if (old_tree != nullptr && (old_tree->first == nullptr ||
                                      !old_tree->first->WithQueries().empty() ||
                                      old_tree->branches != old_flat)) {
            continue;
          }
          bool sub_rw = rewrite_cte_in_where(copied.get());
          vector<shared_ptr<SelStmt>> new_flat;
          new_flat.reserve(old_flat.size());
          bool br_rw = false;
          for (const auto& br : old_flat) {
            if (br && br->WithQueries().empty()) {
              auto br_copy = make_shared<SelStmt>(*br);
              if (rewrite_cte_in_where(br_copy.get())) {
                new_flat.push_back(std::move(br_copy));
                br_rw = true;
                continue;
              }
            }
            new_flat.push_back(br);
          }
          if (br_rw) {
            copied->ClearUnionAll();
            for (size_t bi = 0; bi < new_flat.size(); ++bi) {
              copied->AddSetOperation(
                  bi < old_kinds.size() ? old_kinds[bi]
                                        : SetOperationKind::kUnionAll,
                  new_flat[bi],
                  bi < old_matches.size() ? old_matches[bi]
                                          : SetOperationMatch{});
            }
            sub_rw = true;
          }
          if (old_tree != nullptr && sub_rw) {
            auto new_tree = make_shared<SetOperationTree>(*old_tree);
            auto first_copy = make_shared<SelStmt>(*old_tree->first);
            (void)rewrite_cte_in_where(first_copy.get());
            new_tree->first = std::move(first_copy);
            new_tree->branches = copied->UnionAll();
            copied->SetSetOperationTree(std::move(new_tree));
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
    if (can_lazy_share && !cte_names.empty() &&
        !stmt_expr_uses_cte(stmt_expr_uses_cte, candidate)) {
      unordered_set<string> site_aliases;
      const auto names_cte = [&](auto& self, const SelSrc& s) -> bool {
        unordered_map<string, size_t> refs;
        if (s.query) {
          sr::CountCteReferencesInStatement(*s.query, cte_names, &refs);
        }
        return cte_names.contains(s.table) ||
               rg::any_of(refs, [](const auto& kv) { return kv.second > 0; }) ||
               rg::any_of(s.nested_sources,
                          [&](const SelSrc& ns) { return self(self, ns); });
      };
      for (const SelSrc& s : candidate.Sources()) {
        if (rg::any_of(s.nested_sources, [&](const SelSrc& ns) {
              return names_cte(names_cte, ns);
            })) {
          can_lazy_share = false;
          break;
        }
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
        can_lazy_share = ensure_planned_ctes();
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
            derived_engine.search_step_budget_for_test_ =
                search_step_budget_for_test_;
            derived_engine.ce_feedback_ = ce_feedback_;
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
            record_subplan_engine(derived_engine, inner_plan, &lazy_dml_fold,
                                  &lazy_audit);
            cte_derived_plans.emplace(
                s.alias, make_shared<RelationRenamePlan>(std::move(inner_plan),
                                                         s.alias, ""));
          }
        }
        if (can_lazy_share && !local_ctes.empty()) {
          shared_cte_guard.saved = std::move(inherited_shared_ctes_);
          shared_cte_guard.active = derived_plan_out == nullptr;
          inherited_shared_ctes_ = std::move(planned_ctes);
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
          sel.SetSources(std::move(updated_sources));
          sel.ClearWithQueries();
          activate_local_cte_cache(lazy_dml_fold, lazy_audit);
          plan_cache_exact_only_ = true;
        }
      }
    }
  }
  if (!sel.WithQueries().empty() && !HasSetOps(sel) && !for_update &&
      database_ != nullptr) {
    bool topo_dml_fold = false;
    PlanCacheAuditResult topo_audit;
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
        topo_audit.unsafe = true;
        const RecursiveDepthSpec* depth = sel.RecursiveDepthOf(name);
        optional<RecursiveDepthSpec> depth_opt =
            depth != nullptr ? optional<RecursiveDepthSpec>(*depth) : nullopt;
        Plan rp = make_shared<RecursiveCtePlan>(
            nullptr, name, body, depth_opt,
            InferRecursiveCteAnchorSchema(ctx, name, name, *body, depth,
                                          planned_ctes, &sel.WithQueries(),
                                          &sel));
        planned_ctes[name] = rp;
        local_planned[name] = std::move(rp);
      } else {
        SqlEngine cte_engine(*database_);
        cte_engine.allow_snapshot_proof_scans_ = allow_snapshot_proof_scans_;
        cte_engine.search_step_budget_for_test_ = search_step_budget_for_test_;
        cte_engine.ce_feedback_ = ce_feedback_;
        cte_engine.inherited_shared_ctes_ = planned_ctes;
        Plan cte_plan;
        if (!cte_engine
                 .BuildSelectPlan(ctx, make_unique<SelStmt>(*body), &cte_plan)
                 .ok() ||
            !cte_plan || cte_plan->GetSchema().ColumnCount() == 0) {
          all_planned = false;
          break;
        }
        record_subplan_engine(cte_engine, cte_plan, &topo_dml_fold,
                              &topo_audit);
        planned_ctes[name] = cte_plan;
        local_planned[name] = std::move(cte_plan);
      }
    }
    if (all_planned && !local_planned.empty()) {
      shared_cte_guard.saved = std::move(inherited_shared_ctes_);
      shared_cte_guard.active = derived_plan_out == nullptr;
      inherited_shared_ctes_ = std::move(planned_ctes);
      vector<SelSrc> updated_sources = sel.Sources();
      (void)bind_cte_sources(bind_cte_sources, local_planned, &updated_sources);
      sel.SetSources(std::move(updated_sources));
      sel.ClearWithQueries();
      activate_local_cte_cache(topo_dml_fold, topo_audit);
      plan_cache_exact_only_ = true;
    }
  }
  if (sel.WithQueries().empty() && !HasSetOps(sel) && !for_update &&
      database_ != nullptr) {
    const auto name_derived = [](auto& self, const string& prefix,
                                 vector<SelSrc>* srcs) -> bool {
      bool named_any = false;
      for (size_t si = 0; si < srcs->size(); ++si) {
        SelSrc& s = (*srcs)[si];
        const string name = prefix + to_string(si);
        if (s.query && s.alias.empty() && s.table.empty() && !s.unnest &&
            !s.is_lateral) {
          s.alias = name;
          named_any = true;
        }
        named_any |= self(self, name + "_", &s.nested_sources);
      }
      return named_any;
    };
    const bool has_dependent_source =
        rg::any_of(LeafSources(sel), IsDependentSource);
    const auto plan_derived = [&](auto& self, vector<SelSrc>* srcs) -> bool {
      bool changed = false;
      for (SelSrc& s : *srcs) {
        changed |= self(self, &s.nested_sources);
        shared_ptr<SelStmt> body = s.query;
        string sampled_alias;
        // ExecuteUnnestSelect scans base tables itself and cannot sample them.
        if (s.sample.has_value() && !s.query && !s.table.empty() &&
            !s.vector_search.has_value() && has_dependent_source &&
            !derived_plans.contains(SourceEffectiveName(s))) {
          SelSrc sampled;
          sampled.table = s.table;
          sampled.alias = SourceEffectiveName(s);
          sampled.sample = s.sample;
          auto scan = make_shared<SelStmt>();
          scan->SetSelectList(
              {NamedExpr("*", ColumnValueExp(CN(sampled.alias, "*")))});
          sampled_alias = sampled.alias;
          scan->SetSources({std::move(sampled)});
          body = std::move(scan);
        } else if (!s.query || s.alias.empty() || !s.table.empty() ||
                   s.unnest || s.is_lateral ||
                   derived_plans.contains(s.alias)) {
          continue;
        }
        SqlEngine derived_engine(*database_);
        derived_engine.allow_snapshot_proof_scans_ =
            allow_snapshot_proof_scans_;
        derived_engine.search_step_budget_for_test_ =
            search_step_budget_for_test_;
        derived_engine.ce_feedback_ = ce_feedback_;
        derived_engine.inherited_shared_ctes_ = inherited_shared_ctes_;
        Plan inner_plan;
        if (!derived_engine
                 .BuildSelectPlan(ctx, make_unique<SelStmt>(*body), &inner_plan)
                 .ok() ||
            !inner_plan || inner_plan->GetSchema().ColumnCount() == 0) {
          continue;
        }
        if (derived_engine.dml_fold_applied_) {
          dml_fold_applied_ = true;
        }
        if (!sampled_alias.empty()) {
          // Only a planned body may replace the sampled table.
          s.sample.reset();
          s.alias = std::move(sampled_alias);
          s.table.clear();
          s.query = std::move(body);
          changed = true;
        } else if (s.sample.has_value()) {
          inner_plan =
              make_shared<SamplePlan>(std::move(inner_plan), *s.sample);
          s.sample.reset();
          changed = true;
        }
        if (derived_plan_out != nullptr || local_cte_cache_.active) {
          PlanCacheAuditResult da;
          bool df = false;
          record_subplan_engine(derived_engine, inner_plan, &df, &da);
          local_cte_cache_.unsafe |= da.unsafe || df;
          local_cte_cache_.search_incomplete |= da.search_incomplete;
          local_cte_cache_.search_exact_only |= da.search_exact_only;
        }
        derived_plans.emplace(s.alias, make_shared<RelationRenamePlan>(
                                           std::move(inner_plan), s.alias, ""));
      }
      return changed;
    };
    vector<SelSrc> planned_srcs = sel.Sources();
    const bool named_any =
        name_derived(name_derived, "__tinylamb_derived_", &planned_srcs);
    if (plan_derived(plan_derived, &planned_srcs) || named_any) {
      sel.SetSources(std::move(planned_srcs));
    }
    // An uncorrelated UNNEST under an outer or USING join is a relation of its
    // own; lift it so every join type applies to it.
    bool lift_unnest = false;
    sr::ForEachSource(sel.Sources(), [&](const SelSrc& s) {
      lift_unnest |= !s.using_columns.empty() || IsRightOrFull(s.join_type) ||
                     (s.join_type == JT::kLeft &&
                      (!s.unnest || s.join_condition != nullptr));
    });
    if (lift_unnest) {
      vector<SelSrc> u_srcs = sel.Sources();
      bool lifted_any_unnest = false;
      struct RenamedBareSlot {
        string rel;
        string slot;
        string display;
        bool ambiguous{false};
      };
      unordered_map<string, RenamedBareSlot> renamed_bare;
      unordered_set<string> lifted_rels;
      const auto record_renamed = [&](const string& written, const string& rel,
                                      const string& slot) {
        if (written.empty() || EqCi(written, slot)) {
          return;
        }
        auto [it, inserted] = renamed_bare.try_emplace(
            AsciiToLower(written),
            RenamedBareSlot{.rel = rel, .slot = slot, .display = written});
        if (!inserted) {
          it->second.ambiguous = true;
        }
      };
      size_t ui = 0;
      sr::ForEachSource(u_srcs, [&](const SelSrc& src) {
        const size_t index = ui++;
        // A LEFT JOIN without ON has no predicate an ordinary join could
        // carry, and a subquery may be correlated; both stay dependent unless
        // the join type rules that out.
        const bool dependent_form =
            !IsRightOrFull(src.join_type) && src.using_columns.empty() &&
            src.unnest &&
            (rd::ContainsQuery(src.unnest) ||
             ContainsParameterSlot(src.unnest) ||
             (src.join_type == JT::kLeft && !src.join_condition));
        if (!src.unnest || !src.unnest->TouchedColumns().empty() ||
            dependent_form) {
          return;
        }
        SelSrc& s = const_cast<SelSrc&>(src);
        const string col_alias = s.alias.empty()
                                     ? ("__tinylamb_unnest_" + to_string(index))
                                     : s.alias;
        string eff = col_alias;
        if (derived_plans.contains(eff)) {
          eff = col_alias + "__" + to_string(index);
        }
        SelSrc shape_src = s;
        shape_src.alias = col_alias;
        Schema out_sc = InferUnnestOutputSchema(shape_src, ctx);
        const UnnestShapeSlots slots =
            LocateUnnestShapeSlots(shape_src, out_sc);
        if (slots.offset) {
          record_renamed(s.offset_alias, eff,
                         out_sc.GetColumn(*slots.offset).Name().name);
        }
        if (slots.element && !s.alias.empty()) {
          record_renamed(s.alias, eff,
                         out_sc.GetColumn(*slots.element).Name().name);
        }
        if (out_sc.ColumnCount() > 0) {
          const Schema star_sc = UnnestStarSchema(shape_src, out_sc, {});
          const string off_slot =
              slots.offset ? out_sc.GetColumn(*slots.offset).Name().name
                           : string();
          const bool needs_star =
              star_sc.ColumnCount() != out_sc.ColumnCount() ||
              (!s.offset_alias.empty() && !EqCi(off_slot, s.offset_alias));
          if (needs_star) {
            lifted_unnest_stars.emplace(
                eff, LiftedUnnestStar{.star_schema = star_sc,
                                      .offset_alias = s.offset_alias,
                                      .offset_slot = off_slot});
          }
        }
        lifted_rels.insert(AsciiToLower(eff));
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
      });
      if (lifted_any_unnest) {
        if (!renamed_bare.empty()) {
          sr::ForEachSource(u_srcs, [&](const SelSrc& src) {
            for (const string& ucol : src.using_columns) {
              if (auto it = renamed_bare.find(AsciiToLower(ucol));
                  it != renamed_bare.end()) {
                it->second.ambiguous = true;
              }
            }
            if (!src.nested_sources.empty()) {
              return;
            }
            const string rel = IsDependentSource(&src)
                                   ? DependentSourceName(src)
                                   : SourceEffectiveName(src);
            shared_ptr<Table> holder;
            const Schema* sc =
                IsDependentSource(&src)
                    ? nullptr
                    : ResolveSourceSchema(src, ctx, &lifted, &derived_plans,
                                          &holder);
            Schema dep_sc("", {});
            if (sc == nullptr && IsDependentSource(&src)) {
              dep_sc = DependentSourceSchema(src, ctx);
              sc = &dep_sc;
            }
            if (sc == nullptr) {
              return;
            }
            for (auto& [key, entry] : renamed_bare) {
              if (!entry.ambiguous && !EqCi(rel, entry.rel) &&
                  FindColumnCi(*sc, entry.display) != nullptr) {
                entry.ambiguous = true;
              }
            }
          });
          std::erase_if(renamed_bare,
                        [](const auto& kv) { return kv.second.ambiguous; });
        }
        if (!renamed_bare.empty()) {
          const auto orig_select = sel.SelectList();
          const auto make_lifted_capture =
              [&](const unordered_set<string>* allowed_rels) -> OuterCapture {
            return [&, allowed_rels](const CN& c, Expr* out) -> bool {
              if (!c.schema.empty()) {
                if (lifted_rels.contains(AsciiToLower(c.schema))) {
                  *out = ColumnValueExp(c);
                  return true;
                }
                return false;
              }
              const auto it = renamed_bare.find(AsciiToLower(c.name));
              if (it == renamed_bare.end()) {
                return false;
              }
              if (allowed_rels != nullptr &&
                  !allowed_rels->contains(AsciiToLower(it->second.rel))) {
                return false;
              }
              *out = ColumnValueExp(CN(it->second.rel, it->second.slot));
              return true;
            };
          };
          const auto rw_bare = [&](const Expr& e, bool respect_alias,
                                   const unordered_set<string>* allowed_rels =
                                       nullptr) -> Expr {
            const auto visit = [&](auto& self, const Expr& cur) -> Expr {
              return MapExpression(
                  cur, [](const Expr& n) { return n->Type() != TT::kQueryExp; },
                  [&](const Expr& n) -> Expr {
                    if (n->Type() == TT::kQueryExp) {
                      const auto& q = n->AsQueryExpression();
                      Expr new_test = self(self, q.Test());
                      shared_ptr<SelStmt> body = q.Query();
                      if (body) {
                        auto copy = make_shared<SelStmt>(*body);
                        BindOuterScopeInStatement(
                            ctx, copy.get(), make_lifted_capture(allowed_rels),
                            {}, {}, &inherited_shared_ctes_);
                        body = std::move(copy);
                      }
                      if (body.get() == q.Query().get() &&
                          new_test.get() == q.Test().get()) {
                        return n;
                      }
                      auto cloned = make_shared<QueryExpression>(
                          std::move(body), std::move(new_test), q.Exists(),
                          q.Negated(), q.Op(), q.Mode());
                      cloned->SetArrayResult(q.ArrayResult());
                      cloned->SetArrayElementSqlType(q.ArrayElementSqlType());
                      return cloned;
                    }
                    if (!IsBareCol(n)) {
                      return n;
                    }
                    const string& name = AsCol(n).name;
                    const auto it = renamed_bare.find(AsciiToLower(name));
                    if (it == renamed_bare.end()) {
                      return n;
                    }
                    if (allowed_rels != nullptr &&
                        !allowed_rels->contains(AsciiToLower(it->second.rel))) {
                      return n;
                    }
                    if (respect_alias &&
                        HasNonIdentitySelectAlias(orig_select, name)) {
                      return n;
                    }
                    return ColumnValueExp(CN(it->second.rel, it->second.slot));
                  });
            };
            return visit(visit, e);
          };
          unordered_set<string> seen_lifted_rels;
          const auto rw_sources = [&](auto& self,
                                      vector<SelSrc>* list) -> void {
            for (SelSrc& s : *list) {
              if (s.nested_sources.empty()) {
                if (s.unnest) {
                  s.unnest = rw_bare(s.unnest, false, &seen_lifted_rels);
                } else if (s.is_lateral && s.query &&
                           !derived_plans.contains(s.alias)) {
                  auto qcopy = make_shared<SelStmt>(*s.query);
                  BindOuterScopeInStatement(
                      ctx, qcopy.get(), make_lifted_capture(&seen_lifted_rels),
                      {}, {}, &inherited_shared_ctes_);
                  s.query = std::move(qcopy);
                }
                if (lifted_rels.contains(AsciiToLower(s.alias))) {
                  seen_lifted_rels.insert(AsciiToLower(s.alias));
                }
              } else {
                self(self, &s.nested_sources);
              }
              s.join_condition =
                  rw_bare(s.join_condition, false, &seen_lifted_rels);
            }
          };
          rw_sources(rw_sources, &u_srcs);
          vector<NamedExpr> new_sel = orig_select;
          for (NamedExpr& item : new_sel) {
            const Expr before = item.expression;
            item.expression = rw_bare(before, false);
            if (item.name.empty() && item.expression.get() != before.get() &&
                IsBareCol(before)) {
              item.name = AsCol(before).name;
            }
            if (item.star_modifiers) {
              StarModifiers mods = *item.star_modifiers;
              bool changed = false;
              for (StarReplaceItem& r : mods.replace_items) {
                const Expr next = rw_bare(r.expression, false);
                if (next.get() != r.expression.get()) {
                  r.expression = next;
                  changed = true;
                }
              }
              if (changed) {
                item.star_modifiers =
                    make_shared<const StarModifiers>(std::move(mods));
              }
            }
          }
          sel.SetSelectList(std::move(new_sel));
          sel.SetWhereClause(rw_bare(sel.WhereClause(), false));
          if (sel.Having()) {
            sel.SetHaving(rw_bare(sel.Having(), true));
          }
          if (sel.Qualify()) {
            sel.SetQualify(rw_bare(sel.Qualify(), true));
          }
          if (sel.HasDistinctOn()) {
            vector<Expr> don = sel.DistinctOn();
            for (Expr& d : don) {
              d = rw_bare(d, true);
            }
            sel.SetDistinctOn(std::move(don));
          }
          if (!sel.GroupBy().empty()) {
            const auto ordinals = sel.GroupByOrdinals();
            vector<Expr> gb = sel.GroupBy();
            for (Expr& g : gb) {
              g = rw_bare(g, true);
            }
            sel.SetGroupBy(std::move(gb));
            if (!ordinals.empty()) {
              sel.SetGroupByOrdinals(ordinals);
            }
          }
          if (!sel.GroupingSetKeys().empty()) {
            vector<Expr> gsk = sel.GroupingSetKeys();
            for (Expr& g : gsk) {
              g = rw_bare(g, true);
            }
            sel.SetGroupingSets(std::move(gsk), sel.GroupingSets());
          }
          auto ob = sel.OrderBy();
          for (auto& t : ob) {
            t.expression = rw_bare(t.expression, true);
          }
          sel.SetOrderBy(std::move(ob));
        }
        sel.SetSources(std::move(u_srcs));
        clear_plan_cache_candidate();
      }
    }
    if (!derived_plans.empty()) {
      plan_cache_exact_only_ = true;
    }
  }
  auto has_any_using = [](auto& self, const vector<SelSrc>& list) -> bool {
    return rg::any_of(list, [&](const SelSrc& s) {
      return !s.using_columns.empty() ||
             (!s.nested_sources.empty() && self(self, s.nested_sources));
    });
  };
  if (has_any_using(has_any_using, sel.Sources())) {
    vector<SelSrc> srcs = sel.Sources();
    vector<shared_ptr<Table>> holders;
    std::deque<Schema> dependent_schemas;
    const auto find_col_in_schema = [](const Schema& sc,
                                       const string& name) -> optional<string> {
      for (size_t c = 0; c < sc.ColumnCount(); ++c) {
        if (EqCi(sc.GetColumn(c).Name().name, name)) {
          return sc.GetColumn(c).Name().name;
        }
      }
      return nullopt;
    };
    struct UsingSubtree {
      unordered_map<string, Expr> coalesced;
      unordered_map<string, Expr> qualified_coalesced;
      Star star = vector<NamedExpr>{};
      vector<pair<string, const Schema*>> leaves;
      unordered_set<string> ambiguous;
      // Some leaf's columns are only known at run time.
      bool open{false};
    };
    Status using_error = Status::kSuccess;
    auto resolve_using_list = [&](auto& self, vector<SelSrc>& list,
                                  UsingSubtree* out) -> bool {
      const auto add_leaf = [](const string& rel, const Schema& star,
                               UsingSubtree* part) {
        for (size_t c = 0; c < star.ColumnCount(); ++c) {
          const string& name = star.GetColumn(c).Name().name;
          part->star->emplace_back(name, ColumnValueExp(CN(rel, name)));
        }
      };
      vector<UsingSubtree> parts(list.size());
      for (size_t i = 0; i < list.size(); ++i) {
        if (!list[i].nested_sources.empty()) {
          if (!self(self, list[i].nested_sources, &parts[i])) {
            return false;
          }
        } else if (IsDependentSource(&list[i])) {
          parts[i].leaves.emplace_back(
              DependentSourceName(list[i]),
              &dependent_schemas.emplace_back(
                  DependentSourceSchema(list[i], ctx)));
          parts[i].open =
              list[i].unnest
                  ? InferUnnestOutputSchema(list[i], ctx).ColumnCount() == 0
                  : sr::SelectListHasStarOrModifiers(*list[i].query);
          Schema star = dependent_schemas.back();
          if (list[i].unnest) {
            vector<Schema> inputs;
            for (size_t j = 0; j < i; ++j) {
              for (const auto& [rel, sc] : parts[j].leaves) {
                inputs.push_back(rd::QualifySchema(*sc, rel));
              }
            }
            const UnnestTypeEnv uenv{.ctx = &ctx,
                                     .inherited_ctes = &inherited_shared_ctes_,
                                     .derived_plans = &derived_plans,
                                     .source_queries = nullptr};
            const vector<Column> fields =
                DeclaredElementFields(list[i].unnest, inputs, uenv);
            if (IsUnnamedUnnest(list[i]) && !fields.empty()) {
              NameStructUnnest(&list[i], dependent_schemas.size());
              parts[i].leaves.back().first = list[i].alias;
            }
            bool isolate_unknown = false;
            const Schema inferred = InferUnnestOutputSchema(list[i], ctx);
            if (fields.empty() && inferred.ColumnCount() == 0) {
              const UnnestShapeSlots islots =
                  LocateUnnestShapeSlots(list[i], inferred);
              isolate_unknown = !IsKnownScalarUnnest(list[i].unnest, inputs,
                                                     uenv, inferred, islots);
            }
            dependent_schemas.back() = star =
                MakeUnnestPlannedSchema(list[i], ctx, fields, isolate_unknown);
            star = UnnestStarSchema(list[i], star, fields);
            add_leaf(DependentSourceName(list[i]), star, &parts[i]);
            if (parts[i].star && !parts[i].star->empty()) {
              if (!list[i].offset_alias.empty()) {
                parts[i].star->back().name = list[i].offset_alias;
              }
              const string rel_name = DependentSourceName(list[i]);
              if (isolate_unknown &&
                  MatchesUnnestSlot(parts[i].star->front().name, rel_name,
                                    "$elem")) {
                parts[i].star->front().name = rel_name;
              }
            }
          } else {
            add_leaf(DependentSourceName(list[i]), star, &parts[i]);
          }
        } else {
          holders.emplace_back();
          const Schema* sc = ResolveSourceSchema(
              list[i], ctx, &lifted, &derived_plans, &holders.back());
          if (sc == nullptr) {
            return false;
          }
          parts[i].leaves.emplace_back(SourceEffectiveName(list[i]), sc);
          add_leaf(SourceEffectiveName(list[i]), *sc, &parts[i]);
        }
      }
      unordered_map<string, Expr> coalesced = parts[0].coalesced;
      Star star = parts[0].star;
      unordered_map<string, unordered_set<size_t>> key_sources;
      for (const auto& [k, _] : parts[0].coalesced) {
        key_sources[k].insert(0);
      }
      auto find_in_part = [&](const UsingSubtree& p,
                              const string& ucol) -> Expr {
        const string key = AsciiToLower(ucol);
        if (auto it = p.coalesced.find(key); it != p.coalesced.end()) {
          return it->second;
        }
        for (const auto& [rel, sc] : p.leaves) {
          if (auto exact = find_col_in_schema(*sc, ucol)) {
            return ColumnValueExp(CN(rel, *exact));
          }
        }
        for (const auto& [rel, sc] : p.leaves) {
          if (EqCi(rel, ucol)) {
            if (auto exact = find_col_in_schema(*sc, ucol + "$elem")) {
              return ColumnValueExp(CN(rel, *exact));
            }
          }
          if (auto exact = find_col_in_schema(*sc, ucol + "$offset")) {
            return ColumnValueExp(CN(rel, *exact));
          }
        }
        return nullptr;
      };
      const auto has_duplicate_in_part = [](const UsingSubtree& p,
                                            const string& ucol) {
        return rg::any_of(p.leaves, [&](const auto& leaf) {
          size_t count = 0;
          for (size_t c = 0; c < leaf.second->ColumnCount(); ++c) {
            if (EqCi(leaf.second->GetColumn(c).Name().name, ucol) &&
                ++count > 1) {
              return true;
            }
          }
          return false;
        });
      };
      const auto missing = [&](const string& ucol, const char* side,
                               std::span<const UsingSubtree> searched) {
        if (rg::none_of(searched, &UsingSubtree::open)) {
          using_error = StatusError(SC::kInvalidArgument,
                                    "column " + ucol +
                                        " in USING clause not found on the " +
                                        side + " side of the join");
        }
        return false;
      };
      for (size_t i = 1; i < list.size(); ++i) {
        if (IsDependentSource(&list[i]) && !coalesced.empty()) {
          // A bare merged column names the merge of the joins before it.
          const OuterCapture merged = [&](const CN& c, Expr* bound) {
            const auto it = c.schema.empty()
                                ? coalesced.find(AsciiToLower(c.name))
                                : coalesced.end();
            if (it == coalesced.end()) {
              return false;
            }
            *bound = it->second;
            return true;
          };
          SelStmt scope;
          scope.SetSources({list[i]});
          BindOuterScopeInStatement(ctx, &scope, merged, {}, {},
                                    &inherited_shared_ctes_);
          list[i] = scope.Sources().front();
        }
        JoinStar(list[i], parts[i].star, &star);
        if (list[i].using_columns.empty()) {
          for (const auto& [k, ex] : parts[i].coalesced) {
            if (!coalesced.contains(k)) {
              coalesced.emplace(k, ex);
              key_sources[k].insert(i);
            }
          }
          // ON reads a bare merged column unless another operand has one too.
          list[i].join_condition = MapExpression(
              list[i].join_condition, [](const Expr&) { return true; },
              [&](const Expr& n) -> Expr {
                if (!IsBareCol(n)) {
                  return n;
                }
                const auto it = coalesced.find(AsciiToLower(AsCol(n).name));
                if (it == coalesced.end()) {
                  return n;
                }
                const auto& merged_parts = key_sources[it->first];
                for (size_t j = 0; j <= i; ++j) {
                  if (!merged_parts.contains(j) &&
                      find_in_part(parts[j], it->first) != nullptr) {
                    return n;
                  }
                }
                return it->second;
              });
          continue;
        }
        Expr new_cond;
        for (const string& ucol : list[i].using_columns) {
          if (has_duplicate_in_part(parts[i], ucol) ||
              rg::any_of(std::span(parts).first(i), [&](const UsingSubtree& p) {
                return has_duplicate_in_part(p, ucol);
              })) {
            using_error =
                StatusError(SC::kAmbiguousQuery, "ambiguous column " + ucol);
            return false;
          }
          const string key = AsciiToLower(ucol);
          Expr rhs = find_in_part(parts[i], ucol);
          if (!rhs) {
            return missing(ucol, "right", std::span(parts).subspan(i, 1));
          }
          Expr lhs;
          if (auto it = coalesced.find(key); it != coalesced.end()) {
            lhs = it->second;
          } else {
            for (size_t j = 0; j < i; ++j) {
              lhs = find_in_part(parts[j], ucol);
              if (lhs) {
                key_sources[key].insert(j);
                break;
              }
            }
          }
          if (!lhs) {
            return missing(ucol, "left", std::span(parts).first(i));
          }
          key_sources[key].insert(i);
          Expr eq = BinaryExpressionExp(lhs, BO::kEquals, rhs);
          new_cond = new_cond ? BinaryExpressionExp(std::move(new_cond),
                                                    BO::kAnd, std::move(eq))
                              : std::move(eq);
          Expr merged;
          if (list[i].join_type == JT::kRight) {
            merged = rhs;
          } else if (list[i].join_type == JT::kFull) {
            merged = FunctionCallExp("COALESCE", {lhs, rhs});
          } else {
            merged = lhs;
          }
          if (!list[i].using_alias.empty()) {
            out->qualified_coalesced[AsciiToLower(list[i].using_alias) + "." +
                                     key] = merged;
          }
          coalesced[key] = std::move(merged);
        }
        list[i].join_condition = std::move(new_cond);
        list[i].using_columns.clear();
        list[i].using_alias.clear();
      }
      out->coalesced = std::move(coalesced);
      out->star = std::move(star);
      for (const auto& [k, coalesced_srcs] : key_sources) {
        for (size_t s_idx = 0; s_idx < parts.size(); ++s_idx) {
          if (coalesced_srcs.contains(s_idx)) {
            continue;
          }
          if (find_in_part(parts[s_idx], k) != nullptr) {
            out->ambiguous.insert(k);
            break;
          }
        }
      }
      for (auto& p : parts) {
        out->open |= p.open;
        out->ambiguous.insert(p.ambiguous.begin(), p.ambiguous.end());
        for (auto& [qk, ex] : p.qualified_coalesced) {
          out->qualified_coalesced.emplace(qk, std::move(ex));
        }
        out->leaves.insert(out->leaves.end(), p.leaves.begin(), p.leaves.end());
      }
      return true;
    };
    UsingSubtree resolved;
    const bool using_resolved =
        resolve_using_list(resolve_using_list, srcs, &resolved);
    if (!using_error.ok()) {
      last_error_ = using_error.GetMessage();
      return using_error;
    }
    if (using_resolved && !resolved.coalesced.empty()) {
      const auto& using_coalesced = resolved.coalesced;
      const auto& ambiguous_using_keys = resolved.ambiguous;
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
          } else if (!resolved.qualified_coalesced.empty()) {
            const string qk =
                AsciiToLower(cn.schema) + "." + AsciiToLower(cn.name);
            if (auto it = resolved.qualified_coalesced.find(qk);
                it != resolved.qualified_coalesced.end()) {
              return it->second;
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
        Star star;
        if (IsBareCol(item.expression) && IsStarColumn(item.expression)) {
          star = item.star_modifiers
                     ? ModifyStar(*item.star_modifiers, resolved.star)
                     : resolved.star;
        }
        if (star) {
          for (NamedExpr& column : *star) {
            new_sel.emplace_back(column.name,
                                 rw_using(rw_using, column.expression));
          }
        } else {
          NamedExpr copy = item;
          if (copy.name.empty() && copy.expression &&
              copy.expression->Type() == TT::kColumnValue &&
              copy.expression->AsColumnValue().GetColumnName().schema.empty() &&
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
  const bool outer_bridge_slice_eff = [&] {
    auto check_sources = [&](auto& self, const vector<SelSrc>& srcs) -> bool {
      for (size_t i = 0; i < srcs.size(); ++i) {
        const SelSrc& s = srcs[i];
        if (!s.using_columns.empty()) {
          return false;
        }
        if (!s.nested_sources.empty()) {
          if (i == 0 && s.join_condition && IsOuterJoinType(s.join_type)) {
            return false;
          }
          if (s.join_condition && NeedsRelationalEvaluation(s.join_condition)) {
            return false;
          }
          if (!self(self, s.nested_sources)) {
            return false;
          }
          continue;
        }
        if (!s.join_condition || !IsOuterJoinType(s.join_type)) {
          continue;
        }
        if (i == 0 || NeedsRelationalEvaluation(s.join_condition)) {
          return false;
        }
      }
      return true;
    };
    return check_sources(check_sources, sel.Sources());
  }();
  auto sources_plain_rec = [&](auto& self, const vector<SelSrc>& srcs) -> bool {
    return rg::all_of(srcs, [&](const SelSrc& s) {
      if (!s.nested_sources.empty()) {
        return !s.unnest && !s.is_lateral && self(self, s.nested_sources);
      }
      const bool ld =
          s.query && !s.alias.empty() && derived_plans.contains(s.alias);
      return (!s.query || ld) && !s.unnest && !s.is_lateral &&
             (!s.table.empty() || ld);
    });
  };
  const bool sources_effectively_plain =
      sources_plain_rec(sources_plain_rec, sel.Sources());
  if (sel.WithQueries().empty() && sources_effectively_plain) {
    if (Status gc =
            ValidateGroupedSelectColumns(sel, ctx, &lifted, &derived_plans);
        !gc.ok()) {
      last_error_ = gc.GetMessage();
      return gc;
    }
  }
  if (TryEliminatePrimaryKeyGroupBy(&sel, ctx)) {
    plan_cache_exact_only_ = true;
  }
  const auto touches_query_expr = [](const Expr& e) {
    return e && rd::ContainsQuery(e);
  };
  const bool has_star_modifiers = rg::any_of(
      sel.SelectList(),
      [](const NamedExpr& i) { return i.star_modifiers != nullptr; });
  const bool where_has_query = touches_query_expr(sel.WhereClause());
  if (where_has_query) {
    plan_cache_exact_only_ = true;
  }
  const bool has_windows = rd::HasWindowFunctions(sel);
  const bool select_has_agg = HasAnySelectAggregate(sel);
  {
    const bool has_grouping =
        !sel.GroupBy().empty() || sel.Having() || select_has_agg;
    if (has_grouping && has_windows && !has_table_sample && !for_update &&
        sel.WithQueries().empty() && !HasSetOps(sel) &&
        sources_effectively_plain && outer_bridge_slice_eff &&
        !has_star_modifiers && database_ != nullptr) {
      OptimizerOptions gw_opt_opts = BuildOptimizerOptions();
      {
        const vector<string> q_phys = CollectReferencedPhysicalTables(sel);
        bool has_any_mv = false;
        PopulateMatViewCandidates(ctx, q_phys, &gw_opt_opts, &has_any_mv);
        if (has_any_mv) {
          clear_plan_cache_candidate();
        }
      }
      auto gw_plan_or = TryOptimizeGroupedWindowSelect(
          sel, derived_plans, database_, ce_feedback_.get(), ctx, gw_opt_opts);
      if (gw_plan_or.HasValue() && gw_plan_or.Value() != nullptr) {
        clear_plan_cache_candidate();
        Plan gw_plan = gw_plan_or.MoveValue();
        if (derived_plan_out != nullptr) {
          *derived_plan_out = std::move(gw_plan);
          return Executor{};
        }
        return LowerAndWrap(std::move(gw_plan), ctx, capture_pipeline_explain_,
                            MakeSubqueryExecutor(), &result_column_types_,
                            &result_columns_);
      }
      if (!gw_plan_or.HasValue()) {
        const SC code = gw_plan_or.GetStatus().GetCode();
        if (code == SC::kQueryCanceled || code == SC::kMemoryLimitExceeded ||
            code == SC::kNoSpace) {
          return gw_plan_or.GetStatus();
        }
      }
    }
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
        agg_engine.search_step_budget_for_test_ = search_step_budget_for_test_;
        agg_engine.ce_feedback_ = ce_feedback_;
        agg_engine.inherited_shared_ctes_ = inherited_shared_ctes_;
        // Bind under a name no SQL identifier can spell: a derived alias is
        // not in scope for the FROM clause of an expression subquery.
        const auto derived_name = [](const string& alias) {
          return "$derived$" + alias;
        };
        for (const auto& [da, dp] : derived_plans) {
          if (dp) {
            agg_engine.inherited_shared_ctes_[derived_name(da)] = dp;
          }
        }
        vector<SelSrc> agg_srcs = inner_agg.Sources();
        for (SelSrc& s : agg_srcs) {
          if (s.query && !s.alias.empty() && derived_plans.contains(s.alias)) {
            s.table = derived_name(s.alias);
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
          if (agg_engine.dml_fold_applied_) {
            dml_fold_applied_ = true;
          }
          if (derived_plan_out != nullptr) {
            PlanCacheAuditResult aa;
            bool af = false;
            record_subplan_engine(agg_engine, agg_plan, &af, &aa);
            local_cte_cache_.unsafe |= aa.unsafe || af;
            local_cte_cache_.search_incomplete |= aa.search_incomplete;
            local_cte_cache_.search_exact_only |= aa.search_exact_only;
          }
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
    if (has_grouping && !simple_count_star && !has_windows &&
        sel.WithQueries().empty() && sources_effectively_plain &&
        outer_bridge_slice_eff && !has_star_modifiers) {
      if (HasSetOps(sel) ||
          !IsSimpleGroupedMemoShape(sel, sel.Sources().size())) {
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
                agg.NeedsGroupContext() || !agg.Child() ||
                !IsCol(agg.Child())) {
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
              const Schema* s = ResolveSourceSchema(src, ctx, &lifted,
                                                    &derived_plans, &holder);
              if (!s) {
                continue;
              }
              const int off = s->Offset(CN("", col.name));
              if (off >= 0) {
                ++matches;
                is_not_null =
                    s->GetColumn(static_cast<size_t>(off)).IsNotNull();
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
    plan_cache_exact_only_ = true;
  }
  const bool has_plain_cte = rg::any_of(sel.WithQueries(), [&](const auto& kv) {
    return !sel.IsRecursiveWith(kv.first);
  });
  const bool has_dependent_source =
      rg::any_of(LeafSources(sel), IsDependentSource);
  const bool pure_recursive =
      !sel.WithQueries().empty() && !has_plain_cte && !touches_query &&
      rg::none_of(sel.Sources(), [](const SelSrc& s) {
        return IsOuterJoinType(s.join_type) || !s.using_columns.empty() ||
               s.from_nested_join || s.join_condition != nullptr;
      });
  if (has_dependent_source || pure_recursive) {
    StatusOr<Executor> unnest_exec =
        ExecuteUnnestSelect(sel, ctx, derived_plans, derived_plan_out);
    if (unnest_exec.HasValue()) {
      return unnest_exec;
    }
    const Status st = unnest_exec.GetStatus();
    // No other route evaluates a dependent source.
    if (has_dependent_source || st.GetCode() != SC::kNotImplemented) {
      if (!st.GetMessage().empty() || last_error_.empty()) {
        last_error_ = StrOf(st);
      }
      return st;
    }
  }
  if (!sel.GroupBy().empty() || sel.Having() != nullptr || sel.IsGroupAll() ||
      sel.IsGroupByAll()) {
    return FailCode(
        &last_error_, Status::kNotImplemented,
        "GROUP BY / HAVING clause is not supported on this query shape");
  }
  const bool multi_relation = sel.Sources().size() > 1;
  const bool has_aggregate =
      select_has_agg || rd::ContainsAggregate(sel.Having());

  QueryData query;
  RecordShadowedCtes(sel, inherited_shared_ctes_, &lifted, &query);
  query.require_row_position_ = for_update;
  if (for_update) {
    query.wait_for_write_intent_ =
        for_update_wait_mode_ != ForUpdateWaitMode::kNoWait;
  }
  // Stamp literals in SQL-text order before conjunct reordering.
  const bool all_plain_sources = rg::all_of(sel.Sources(), [](const SelSrc& s) {
    return !s.table.empty() && !s.query && !s.unnest && !s.is_lateral &&
           !s.vector_search.has_value() && s.nested_sources.empty();
  });
  const bool multi_rel_has_or = multi_relation && HasDisjunctivePredicate(sel);
  SqlLiteralSlots literal_slots;
  if (!plan_cache_fingerprint_.empty() && !plan_cache_exact_only_ &&
      !dml_fold_applied_ && !plan_cache_parameters_.empty() &&
      sel.WithQueries().empty() && !sel.HasDistinctOn() && !HasSetOps(sel) &&
      (sel.Sources().size() <= 1 || (all_plain_sources && !multi_rel_has_or)) &&
      derived_plans.empty()) {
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
    if (source.query != nullptr || !source.nested_sources.empty()) {
      literal_slots.ok = false;
      plan_cache_exact_only_ = true;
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
    for (const SelSrc* leaf : LeafSources(sel)) {
      const SelSrc& src = *leaf;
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
    const vector<const SelSrc*> leaves = LeafSources(sel);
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
      const size_t star_begin = expanded.size();
      unordered_set<string> res_ex, res_rep;
      for (const string& relation : query.from_) {
        const auto aliased = query.aliases_.find(relation);
        const string& physical =
            aliased == query.aliases_.end() ? relation : aliased->second;
        if (!column.schema.empty() && column.schema != relation &&
            column.schema != physical) {
          continue;
        }
        const auto src_it = rg::find_if(
            leaves, [&](const SelSrc* s) { return s->alias == relation; });
        const SelSrc* matched_src = src_it != leaves.end() ? *src_it : nullptr;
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
        const auto lifted_it = is_leaf ? lifted_unnest_stars.find(relation)
                                       : lifted_unnest_stars.end();
        const LiftedUnnestStar* lifted_star =
            lifted_it != lifted_unnest_stars.end() ? &lifted_it->second
                                                   : nullptr;
        const Schema& expand_schema =
            lifted_star != nullptr ? lifted_star->star_schema : *src_schema;
        const bool renamed_lifted_off =
            lifted_star != nullptr && !lifted_star->offset_alias.empty() &&
            !EqCi(lifted_star->offset_slot, lifted_star->offset_alias);
        if (item.star_modifiers) {
          NamedExpr slot_item = item;
          vector<pair<string, string>> mirrored_ex, mirrored_rep;
          if (renamed_lifted_off) {
            StarModifiers mods = *item.star_modifiers;
            for (const string& target : item.star_modifiers->except_columns) {
              const size_t dot = target.find('.');
              const string prefix =
                  dot == kNpos ? string() : target.substr(0, dot + 1);
              if (EqCi(string_view(target).substr(prefix.size()),
                       lifted_star->offset_alias)) {
                mods.except_columns.push_back(prefix +
                                              lifted_star->offset_slot);
                mirrored_ex.emplace_back(
                    AsciiToLower(prefix + lifted_star->offset_slot),
                    AsciiToLower(target));
              }
            }
            for (const StarReplaceItem& target :
                 item.star_modifiers->replace_items) {
              if (EqCi(target.column, lifted_star->offset_alias)) {
                mods.replace_items.push_back(
                    {lifted_star->offset_slot, target.expression});
                mirrored_rep.emplace_back(
                    AsciiToLower(lifted_star->offset_slot),
                    AsciiToLower(target.column));
              }
            }
            slot_item.star_modifiers =
                make_shared<const StarModifiers>(std::move(mods));
          }
          const size_t begin = expanded.size();
          ExpandStarWithModifiers(slot_item, relation, expand_schema, &expanded,
                                  &res_ex, &res_rep);
          for (const auto& [synth, orig] : mirrored_ex) {
            if (res_ex.erase(synth) > 0) {
              res_ex.insert(orig);
            }
          }
          for (const auto& [synth, orig] : mirrored_rep) {
            if (res_rep.erase(synth) > 0) {
              res_rep.insert(orig);
            }
          }
          if (renamed_lifted_off) {
            for (size_t k = begin; k < expanded.size(); ++k) {
              const string out_name =
                  sr::ExplicitOrColumnOutputName(expanded[k]);
              if (EqCi(out_name, lifted_star->offset_slot)) {
                expanded[k].name = lifted_star->offset_alias;
              }
            }
          }
          if (is_leaf) {
            continue;
          }
        } else {
          for (size_t i = 0; i < expand_schema.ColumnCount(); ++i) {
            const string& cn = expand_schema.GetColumn(i).Name().name;
            if (renamed_lifted_off && EqCi(cn, lifted_star->offset_slot)) {
              expanded.emplace_back(lifted_star->offset_alias,
                                    ColumnValueExp(CN(relation, cn)));
            } else {
              expanded.emplace_back(CN(relation, cn));
            }
          }
        }
        append_weight();
      }
      if (item.star_modifiers) {
        if (!CheckStarModifiers(*item.star_modifiers, res_ex, res_rep,
                                &last_error_)) {
          return Status::kInvalidArgument;
        }
        if (const Status st = ApplyStarColumnAliases(*item.star_modifiers,
                                                     star_begin, &expanded);
            !st.ok()) {
          last_error_ = st.GetMessage();
          return st;
        }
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
    // A bare name more than one output column carries is ambiguous. The AST
    // visitor reports explicit duplicates; those a `*` expansion brings in
    // (`SELECT *, b AS a ... ORDER BY a`) are only visible here.
    if (IsBareCol(order.expression) &&
        rg::any_of(sel.SelectList(), [](const auto& item) {
          return item.expression &&
                 item.expression->Type() == TT::kColumnValue &&
                 AsCol(item.expression).name == "*";
        })) {
      const string& order_name = AsCol(order.expression).name;
      size_t carriers = 0;
      for (size_t c = 0; c < visible_columns; ++c) {
        const NamedExpr& item = query.select_[c];
        const bool column =
            item.expression && item.expression->Type() == TT::kColumnValue;
        const string name = !item.name.empty() ? string(item.name)
                            : column           ? AsCol(item.expression).name
                                               : string();
        carriers += !name.empty() && EqCi(name, order_name) ? 1 : 0;
      }
      if (carriers > 1) {
        last_error_ = "Column name " + order_name + " is ambiguous";
        return StatusError(SC::kInvalidArgument, last_error_);
      }
    }
    order_needs_projection_binding =
        order_needs_projection_binding ||
        order.expression->Type() != TT::kColumnValue;
    query.order_expressions_.push_back(order.expression);
    query.order_ascending_.push_back(order.ascending);
    if (NamedExpr* selected = MatchProjectionForOrder(
            query.select_, order.expression,
            order.ordinal_resolved ? order.resolved_ordinal : 0)) {
      const auto sel_idx = static_cast<size_t>(selected - query.select_.data());
      if (order.expression->Type() == TT::kColumnValue &&
          AsCol(order.expression).schema.empty() &&
          selected->expression->ToString() != order.expression->ToString()) {
        query.order_expressions_.back() = selected->expression;
        const bool same_qualified_col =
            selected->name.empty() && IsCol(selected->expression) &&
            EqCi(AsCol(selected->expression).name,
                 AsCol(order.expression).name) &&
            (AsCol(selected->expression).schema.empty() ||
             matches_source(AsCol(selected->expression).schema));
        if (!same_qualified_col) {
          order_needs_projection_binding = true;
        }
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
  if (query.select_.size() > visible_columns) {
    SeparateVisibleNames(&query.select_, visible_columns);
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
          if (item.name.empty() || !item.expression ||
              item.expression->ToString() == tstr || !EqCi(item.name, tname)) {
            return false;
          }
          // An unambiguous alias of a source column or immutable scalar
          // expression (e.g. `SELECT id AS x FROM d ORDER BY x LIMIT 5`,
          // `SELECT id + 1 AS x FROM d ORDER BY x LIMIT 5`, or
          // `SELECT a AS b, b AS a FROM t ORDER BY a`) is already substituted
          // into `query.order_expressions_` above, and
          // Optimizer::NormalizeOrdering maps it back to the output alias above
          // ProjectionPlan. Keep ORDER BY / LIMIT visible to Cascades; leave
          // volatile, aggregate, window, subquery, lambda, and outer-qualified
          // aliases on the post-projection path.
          const bool safe_alias_expr =
              sr::DerivedExpressionIsImmutable(item.expression) &&
              !AnyExpressionNode(
                  item.expression,
                  [](const Expr& e) { return e->Type() == TT::kLambdaExp; }) &&
              rg::all_of(item.expression->TouchedColumns(), [&](const CN& cn) {
                return !cn.name.empty() && cn.name != "*" &&
                       (cn.schema.empty() || matches_source(cn.schema));
              });
          if (safe_alias_expr) {
            size_t carriers = 0;
            for (size_t c = 0; c < visible_columns && c < query.select_.size();
                 ++c) {
              const NamedExpr& other = query.select_[c];
              const string oname =
                  !other.name.empty() ? string(other.name)
                  : (other.expression && IsCol(other.expression))
                      ? AsCol(other.expression).name
                      : string();
              if (!oname.empty() && EqCi(oname, tname)) {
                ++carriers;
              }
            }
            const auto sel_alias_hits =
                rg::count_if(sel.SelectList(), [&](const NamedExpr& other) {
                  return !other.name.empty() && EqCi(other.name, tname);
                });
            if (carriers == 1 && sel_alias_hits == 1) {
              return false;
            }
          }
          return true;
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
  query.limit_count_ = (!hide_limit && sel.HasLimit())
                           ? std::optional<size_t>(sel.Limit())
                           : std::nullopt;
  query.limit_offset_ = hide_limit ? 0 : sel.Offset();
  RETURN_IF_FAIL(RewriteQueryData(&query, ctx, &last_error_));
  // Snapshot (CatalogInstanceId, SchemaEpoch, per-table TableStatsEpoch) before
  // planning so a concurrent ANALYZE causes at most one extra invalidation.
  const uint64_t fill_catalog_id =
      database_ != nullptr ? database_->CatalogInstanceId() : 0;
  const uint64_t fill_epoch =
      database_ != nullptr ? database_->SchemaEpoch() : 0;
  const vector<pair<string, uint64_t>> fill_stats_epochs =
      database_ != nullptr ? SnapshotTableStatsEpochs(*database_, query, ctx)
                           : vector<pair<string, uint64_t>>{};
  // Clustered order is a revocable proof; never cache plans that rely on it.
  OptimizerOptions opt_options = BuildOptimizerOptions();
  {
    vector<string> q_phys;
    q_phys.reserve(query.from_.size());
    for (const string& rel : query.from_) {
      const auto ait = query.aliases_.find(rel);
      q_phys.push_back(ait != query.aliases_.end() ? ait->second : rel);
    }
    bool has_any_mv = false;
    PopulateMatViewCandidates(ctx, q_phys, &opt_options, &has_any_mv);
    if (has_any_mv) {
      clear_plan_cache_candidate();
    }
  }
  if (ce_feedback_ != nullptr && database_ != nullptr &&
      !ctx.HasUncommittedStatsUpdate()) {
    for (const auto& [tbl, ep] : fill_stats_epochs) {
      SyncTableCeFeedbackEpochs(ce_feedback_.get(), database_, tbl, ep);
    }
  }
  vector<Expr> deferred_unsafe_where;
  vector<NamedExpr> deferred_select;
  const bool can_defer_fallback_where =
      query.where_ != nullptr && !query.from_.empty() && !has_aggregate &&
      sel.GroupBy().empty() && !sel.IsGroupAll() && !sel.Having() &&
      !sel.Qualify() && !query.qualify_ && !rd::HasWindowFunctions(sel) &&
      !sel.Distinct() && !sel.HasDistinctOn() && !sel.HasLimit() &&
      sel.Offset() == 0 && !sel.WithTies() && sel.OrderBy().empty() &&
      rg::none_of(query.select_, [](const NamedExpr& ne) {
        return ne.star_modifiers != nullptr || IsStarColumn(ne.expression);
      });
  if (can_defer_fallback_where) {
    const vector<Expr> conjs = SplitConjuncts(query.where_);
    const bool any_subq = rg::any_of(
        conjs, [](const Expr& c) { return ContainsQueryExpression(c); });
    if (any_subq) {
      Schema combined_sc;
      bool schema_ok =
          query.outer_joins_.empty() && query.join_tree_ == nullptr;
      if (schema_ok) {
        for (const string& rel : query.from_) {
          Schema rel_sc;
          if (const auto dit = query.derived_plans_.find(rel);
              dit != query.derived_plans_.end() && dit->second != nullptr) {
            rel_sc = dit->second->GetSchema();
          } else {
            const auto ait = query.aliases_.find(rel);
            const string& phys =
                ait != query.aliases_.end() ? ait->second : rel;
            auto tbl_or = ctx.GetTable(phys);
            if (!tbl_or.HasValue() || tbl_or.Value() == nullptr) {
              schema_ok = false;
              break;
            }
            rel_sc = tbl_or.Value()->GetSchema();
          }
          rel_sc = rel_sc.WithName(rel);
          combined_sc = combined_sc.ColumnCount() == 0 ? std::move(rel_sc)
                                                       : (combined_sc + rel_sc);
        }
      }
      vector<Expr> kept_where;
      vector<Expr> unsafe_where;
      for (const Expr& c : conjs) {
        if (!ContainsQueryExpression(c) &&
            !(schema_ok ? SafeToReduceEvaluationCountWithSchema(c, combined_sc)
                        : SafeToReduceEvaluationCount(c))) {
          unsafe_where.push_back(c);
        } else {
          kept_where.push_back(c);
        }
      }
      if (!unsafe_where.empty() && !kept_where.empty()) {
        const bool any_select_query =
            rg::any_of(query.select_, [](const NamedExpr& ne) {
              return ContainsQueryExpression(ne.expression);
            });
        auto normalize_out_name = [](const NamedExpr& ne) -> string {
          return (ne.name.empty() && ne.expression &&
                  ne.expression->Type() == TT::kColumnValue)
                     ? AsCol(ne.expression).name
                     : ne.name;
        };
        if (schema_ok && combined_sc.ColumnCount() > 0) {
          // Pass base columns with empty aliases (preserving exact relation
          // qualifiers) so deferred WHERE/SELECT expressions, lambdas, and
          // scalar subqueries evaluate strictly above EXISTS without user-alias
          // collisions or duplicate-alias collapse.
          vector<NamedExpr> pass_cols;
          pass_cols.reserve(combined_sc.ColumnCount());
          for (size_t ci = 0; ci < combined_sc.ColumnCount(); ++ci) {
            pass_cols.emplace_back(
                "", ColumnValueExp(combined_sc.GetColumn(ci).Name()));
          }
          deferred_select.reserve(query.select_.size());
          for (const NamedExpr& ne : query.select_) {
            deferred_select.emplace_back(normalize_out_name(ne), ne.expression);
          }
          deferred_unsafe_where = std::move(unsafe_where);
          query.select_ = std::move(pass_cols);
          query.where_ = CombineConjuncts(kept_where);
          clear_plan_cache_candidate();
        } else if (!any_select_query) {
          bool rewrite_ok = true;
          unordered_map<CN, string> col_to_synth;
          vector<NamedExpr> pass_cols;
          auto rewrite_cols = [&](auto&& self, const Expr& e) -> Expr {
            if (!rewrite_ok || !e) {
              return e;
            }
            const TT tt = e->Type();
            if (tt == TT::kLambdaExp || tt == TT::kQueryExp) {
              rewrite_ok = false;
              return e;
            }
            if (tt == TT::kColumnValue) {
              const CN& cn = AsCol(e);
              if (cn.name == "*") {
                rewrite_ok = false;
                return e;
              }
              auto [it, inserted] = col_to_synth.emplace(cn, string{});
              if (inserted) {
                it->second = "__r3_def_" + to_string(col_to_synth.size() - 1);
                pass_cols.emplace_back(it->second, ColumnValueExp(cn));
              }
              return ColumnValueExp(CN("", it->second));
            }
            vector<Expr> kids = ExpressionChildren(e);
            bool ch = false;
            for (Expr& k : kids) {
              Expr nk = self(self, k);
              if (!rewrite_ok) {
                return e;
              }
              if (nk != k) {
                k = std::move(nk);
                ch = true;
              }
            }
            return ch ? WithExpressionChildren(e, std::move(kids)) : e;
          };
          vector<Expr> rw_unsafe;
          rw_unsafe.reserve(unsafe_where.size());
          for (const Expr& c : unsafe_where) {
            rw_unsafe.push_back(rewrite_cols(rewrite_cols, c));
          }
          vector<NamedExpr> rw_select;
          rw_select.reserve(query.select_.size());
          for (const NamedExpr& ne : query.select_) {
            rw_select.emplace_back(normalize_out_name(ne),
                                   rewrite_cols(rewrite_cols, ne.expression));
          }
          if (rewrite_ok) {
            if (pass_cols.empty()) {
              pass_cols.emplace_back("__r3_def_0",
                                     ConstantValueExp(Value(int64_t{1})));
            }
            deferred_unsafe_where = std::move(rw_unsafe);
            deferred_select = std::move(rw_select);
            query.select_ = std::move(pass_cols);
            query.where_ = CombineConjuncts(kept_where);
            clear_plan_cache_candidate();
          }
        }
      }
    }
  }
  StatusOr<Plan> plan_or = Optimizer::Optimize(query, ctx, opt_options);
  if (!plan_or.HasValue()) {
    WarnOnUnexpectedOptimizerFailure(plan_or.GetStatus(),
                                     "Optimizer::Optimize");
    last_error_ = "Optimizer::Optimize failed: " + StrOf(plan_or.GetStatus());
    return plan_or.GetStatus();
  }
  Plan plan = std::move(plan_or.Value());
  if (!deferred_unsafe_where.empty()) {
    const auto orig_explain = plan->ExplainInfo();
    const bool snap_proof = plan->DependsOnSnapshotProof();
    const bool search_inc = plan->SearchIncomplete();
    auto sel_plan = make_shared<SelectionPlan>(
        std::move(plan), CombineConjuncts(deferred_unsafe_where),
        plan->GetStats());
    sel_plan->SetExplainInfo(orig_explain);
    if (snap_proof) {
      sel_plan->MarkDependsOnSnapshotProof();
    }
    if (search_inc) {
      sel_plan->MarkSearchIncomplete();
    }
    // Restore query.select_ width to visible_columns so line 13857 does not
    // append a second name-based ProjectionPlan that collapses duplicate output
    // aliases (e.g., `AS k, AS k`).
    query.select_ = deferred_select;
    auto proj_plan = make_shared<ProjectionPlan>(std::move(sel_plan),
                                                 std::move(deferred_select));
    proj_plan->SetExplainInfo(orig_explain);
    if (snap_proof) {
      proj_plan->MarkDependsOnSnapshotProof();
    }
    if (search_inc) {
      proj_plan->MarkSearchIncomplete();
    }
    plan = std::move(proj_plan);
  }
  struct LocalPendingCeFeedback {
    feedback::FeedbackKey key{};
    optional<feedback::FeedbackKey> template_key;
    double estimated_rows{0.0};
    optional<double> raw_estimated_rows;
    uint64_t generation{0};
    vector<string> tables;
  };
  optional<LocalPendingCeFeedback> pending_ce_feedback;
  optional<CompiledPlan::SelectShape::CeFeedbackSpec> pending_ce_feedback_spec;
  const bool select_has_outer_agg_or_group =
      has_aggregate || !sel.GroupBy().empty() || sel.IsGroupAll() ||
      static_cast<bool>(sel.Having());
  const bool ce_feedback_base_select =
      deferred_unsafe_where.empty() && derived_plan_out == nullptr &&
      !suppress_ce_feedback_record_ && ce_feedback_ != nullptr &&
      !dml_fold_applied_ && !ctx.HasUncommittedStatsUpdate() &&
      !query.from_.empty() && query.samples_.empty() &&
      query.lifted_ctes_.recursive.empty();
  const bool ce_feedback_eligible =
      ce_feedback_base_select && !sel.Distinct() && !sel.HasDistinctOn() &&
      !sel.HasLimit() && sel.Offset() == 0 && !sel.WithTies() &&
      !select_has_outer_agg_or_group && !sel.Qualify() && !query.qualify_ &&
      !rd::HasWindowFunctions(sel) && query.outer_joins_.empty() &&
      query.join_tree_ == nullptr && query.derived_plans_.empty() &&
      rg::all_of(sel.Sources(), [](const SelSrc& s) {
        return !s.table.empty() && !s.query && !s.unnest && !s.is_lateral &&
               !s.sample.has_value() && !s.vector_search.has_value() &&
               !IsOuterJoinType(s.join_type);
      });
  const bool select_has_limit =
      sel.HasLimit() || sel.Offset() != 0 || sel.WithTies();
  const bool select_limit_zero = sel.HasLimit() && sel.Limit() == 0;
  const bool ce_feedback_intermediate_eligible =
      ce_feedback_base_select && !select_limit_zero && !sel.HasDistinctOn() &&
      !HasSetOps(sel) && (!select_has_limit || select_has_outer_agg_or_group) &&
      rg::none_of(sel.Sources(), [](const SelSrc& s) {
        return s.sample.has_value() || s.vector_search.has_value();
      });
  vector<CeFeedbackNodeTarget> intermediate_ce_targets;
  vector<CompiledPlan::SelectShape::CeFeedbackNodeSpec> intermediate_ce_specs;
  uint64_t select_intermediate_ce_generation = 0;
  if (ce_feedback_eligible) {
    optional<CompiledPlan::SelectShape::CeFeedbackSpec> local_spec;
    vector<string> fb_phys_tables;
    optional<feedback::FeedbackKey> fb_template_key;
    if (auto key = TryBuildCeFeedbackKey(query, ctx, opt_options,
                                         inherited_shared_ctes_, &local_spec,
                                         &fb_phys_tables, &fb_template_key)) {
      const auto& info_est = plan->ExplainInfo().estimated_rows;
      const double est_rows =
          (info_est.has_value() && std::isfinite(*info_est) && *info_est >= 0.0)
              ? *info_est
              : static_cast<double>(plan->EmitRowCount());
      const optional<double> raw_est_rows = PlanRawEstimatedRows(*plan);
      vector<string> lower_tbls;
      lower_tbls.reserve(fb_phys_tables.size());
      for (const string& t : fb_phys_tables) {
        lower_tbls.push_back(AsciiToLower(t));
      }
      if (local_spec.has_value() && !plan_cache_fingerprint_.empty()) {
        local_spec->estimated_rows = est_rows;
        local_spec->raw_estimated_rows = raw_est_rows;
        pending_ce_feedback_spec = std::move(local_spec);
      }
      if (query.from_.size() > 1) {
        const vector<Expr>* pre_where =
            pending_ce_feedback_spec.has_value()
                ? &pending_ce_feedback_spec->conjuncts
                : (local_spec.has_value() ? &local_spec->conjuncts : nullptr);
        intermediate_ce_targets = CollectIntermediateCeFeedbackTargets(
            plan, query, ctx, opt_options, inherited_shared_ctes_, *key,
            pre_where, /*allow_agg_descent=*/false,
            /*allow_limit_above_agg=*/false,
            !plan_cache_fingerprint_.empty() ? &intermediate_ce_specs : nullptr,
            /*slots_preserved=*/pending_ce_feedback_spec.has_value() ||
                local_spec.has_value());
      }
      select_intermediate_ce_generation = ce_feedback_->Generation();
      pending_ce_feedback = LocalPendingCeFeedback{
          .key = *key,
          .template_key = fb_template_key,
          .estimated_rows = est_rows,
          .raw_estimated_rows = raw_est_rows,
          .generation = select_intermediate_ce_generation,
          .tables = std::move(lower_tbls),
      };
    }
  } else if (ce_feedback_intermediate_eligible) {
    QueryData fb_query;
    const bool has_base_fb_query = BuildIntermediateCeFeedbackQuery(
        sel, ctx, inherited_shared_ctes_, &fb_query);
    if (!has_base_fb_query) {
      fb_query = QueryData{};
    }
    const bool allow_ext_tree = SelectAllowsExtendedCeFeedbackTree(sel);
    const bool allow_ext_agg =
        allow_ext_tree && select_has_outer_agg_or_group &&
        sel.GroupingSets().empty() && sel.GroupingSetKeys().empty() &&
        !sel.IsGroupByAll();
    if (has_base_fb_query || allow_ext_tree || allow_ext_agg) {
      intermediate_ce_targets = CollectIntermediateCeFeedbackTargets(
          plan, fb_query, ctx, opt_options, inherited_shared_ctes_, nullopt,
          nullptr,
          /*allow_agg_descent=*/select_has_outer_agg_or_group,
          /*allow_limit_above_agg=*/select_has_outer_agg_or_group &&
              !select_limit_zero,
          !plan_cache_fingerprint_.empty() ? &intermediate_ce_specs : nullptr,
          /*slots_preserved=*/false,
          /*allow_agg_emit=*/allow_ext_agg,
          /*allow_tree_emit=*/allow_ext_tree, nullptr);
      if (!intermediate_ce_targets.empty()) {
        select_intermediate_ce_generation = ce_feedback_->Generation();
      }
    }
  }
  const bool needs_distinct =
      sel.Distinct() &&
      !ProjectionContainsUniqueKey(plan, query.select_, visible_columns) &&
      !plan->EnforcesDistinct();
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
  const auto reuse = SearchReuseFor(plan, plan_cache_source_sql_);
  const bool use_cte_snap = local_cte_cache_.active;
  PlanCacheAuditResult select_audit;
  if (use_cte_snap && plan != nullptr) {
    AuditPlanForCache(plan, &select_audit);
  }
  const bool bounded_cte =
      use_cte_snap &&
      (local_cte_cache_.search_exact_only || select_audit.search_exact_only);
  const bool bounded = reuse == SearchReuse::kExact || bounded_cte;
  const bool cte_ok =
      (inherited_shared_ctes_.empty() ||
       (use_cte_snap && !local_cte_cache_.has_outer_inherited)) &&
      (!use_cte_snap ||
       (!local_cte_cache_.unsafe && !local_cte_cache_.search_incomplete &&
        !select_audit.unsafe && !select_audit.search_incomplete &&
        (!bounded_cte || !plan_cache_source_sql_.empty()) &&
        database_ != nullptr && IsCatalogClean(ctx, *database_) &&
        database_->CatalogInstanceId() == local_cte_cache_.catalog_id &&
        database_->SchemaEpoch() == local_cte_cache_.schema_epoch));
  const bool multi_rel_exact_only =
      multi_relation &&
      (!all_plain_sources || multi_rel_has_or || dml_fold_applied_ ||
       !allow_snapshot_proof_scans_ || !distinct_on_exprs.empty() ||
       wrap_as_struct || sel.ForUpdate());
  const bool exact_only_select_cache = bounded || plan_cache_exact_only_ ||
                                       use_cte_snap || multi_rel_exact_only ||
                                       !query.derived_plans_.empty();
  const bool can_cache_select_plan =
      !derived_plan_out && !plan_cache_fingerprint_.empty() &&
      reuse != SearchReuse::kNever && !plan->OrderIsMeasured() &&
      !plan->DependsOnClusteredOrder() && !plan->DependsOnSnapshotProof() &&
      cte_ok && query.lifted_ctes_.recursive.empty() &&
      (!exact_only_select_cache ||
       (!dml_fold_applied_ && allow_snapshot_proof_scans_ &&
        distinct_on_exprs.empty() && !wrap_as_struct &&
        !plan->ContainsParameterSlots() && !sel.ForUpdate()));
  std::shared_ptr<UnprunedFactCollector> select_unpruned_facts;
  if (!intermediate_ce_targets.empty()) {
    select_unpruned_facts = make_shared<UnprunedFactCollector>();
  }
  optional<HighQuery> prepared_select;
  ASSIGN_OR_RETURN(
      Executor, executor,
      LowerSelectPlanExecutor(
          plan, ctx, needs_distinct, ordering_keys, query.order_ascending_,
          query.order_nulls_first_, post_sort_keys, sel.HasLimit(), sel.Limit(),
          sel.Offset(), sel.WithTies(), visible_columns, query.select_.size(),
          /*keep_plan_explain_text=*/false, capture_pipeline_explain_,
          MakeSubqueryExecutor(), distinct_on_exprs, wrap_as_struct,
          result_column_names_, derived_plan_out,
          can_cache_select_plan ? &prepared_select : nullptr,
          /*collect_runtime_facts=*/!intermediate_ce_targets.empty(),
          select_unpruned_facts,
          (can_cache_select_plan && !plan_cache_fingerprint_.empty())
              ? MakeL1bEvictCallback(plan_cache_fingerprint_)
              : function<void()>{}));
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
  if (derived_plan_out) {
    return Executor{};
  }
  if ((pending_ce_feedback.has_value() || !intermediate_ce_targets.empty()) &&
      executor) {
    vector<string> ce_tables;
    if (pending_ce_feedback.has_value()) {
      ce_tables.insert(ce_tables.end(), pending_ce_feedback->tables.begin(),
                       pending_ce_feedback->tables.end());
    }
    for (const CeFeedbackNodeTarget& tgt : intermediate_ce_targets) {
      ce_tables.insert(ce_tables.end(), tgt.tables.begin(), tgt.tables.end());
    }
    RegisterCeFeedbackMetadataAndHooks(ctx, ce_tables);
    executor = make_shared<CeFeedbackObserverExecutor>(
        std::move(executor), ce_feedback_,
        pending_ce_feedback.has_value()
            ? optional<feedback::FeedbackKey>(pending_ce_feedback->key)
            : nullopt,
        pending_ce_feedback.has_value() ? pending_ce_feedback->estimated_rows
                                        : 0.0,
        pending_ce_feedback.has_value()
            ? pending_ce_feedback->raw_estimated_rows
            : nullopt,
        pending_ce_feedback.has_value() ? pending_ce_feedback->generation
                                        : select_intermediate_ce_generation,
        ctx.txn_.CancelSignal(),
        pending_ce_feedback.has_value() ? std::move(pending_ce_feedback->tables)
                                        : vector<string>{},
        std::move(intermediate_ce_targets),
        pending_ce_feedback.has_value() ? pending_ce_feedback->template_key
                                        : nullopt,
        std::move(select_unpruned_facts));
  }
  const bool explain_root_rows_exact =
      !(needs_distinct && !plan->EnforcesDistinct()) &&
      distinct_on_exprs.empty() && !(sel.HasLimit() && sel.Limit() == 0) &&
      !((sel.HasLimit() || sel.Offset() != 0) &&
        !plan->EnforcesLimit(sel.Limit(), sel.Offset()));
  auto wrap_select_explain = [&](Executor ex) {
    return WithPlanExplain(std::move(ex), plan, nullptr, nullptr,
                           explain_root_rows_exact);
  };
  if (prepared_select) {
    auto shape = make_shared<CompiledPlan::SelectShape>();
    if (bounded) {
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      shape->bounded_search_sql = plan_cache_source_sql_;
    }
    shape->is_literal_constant = last_query_is_literal_constant_;
    shape->column_names = result_column_names_;
    if (!exact_only_select_cache &&
        slotted_select.size() == sel.SelectList().size()) {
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
    if (pending_ce_feedback_spec.has_value() && !dml_fold_applied_) {
      shape->ce_feedback = std::move(pending_ce_feedback_spec);
    }
    if (!intermediate_ce_specs.empty() && !dml_fold_applied_) {
      shape->ce_feedback_nodes = std::move(intermediate_ce_specs);
    }
    const uint64_t eff_fill_catalog_id =
        use_cte_snap ? local_cte_cache_.catalog_id : fill_catalog_id;
    const uint64_t eff_fill_epoch =
        use_cte_snap ? local_cte_cache_.schema_epoch : fill_epoch;
    const auto& eff_fill_stats_epochs =
        use_cte_snap ? local_cte_cache_.table_stats_epochs : fill_stats_epochs;
    if (database_ == nullptr || !IsCatalogClean(ctx, *database_)) {
      return wrap_select_explain(std::move(executor));
    }
    if (use_cte_snap) {
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      if (database_->CatalogInstanceId() != eff_fill_catalog_id ||
          database_->SchemaEpoch() != eff_fill_epoch ||
          HighQueryHasUnsafeCacheOp(*prepared_select) ||
          !AllCtxTablesSnapshotted(ctx, local_cte_cache_.table_set)) {
        return wrap_select_explain(std::move(executor));
      }
    }
    auto compiled = make_shared<CompiledPlan>();
    compiled->kind = CompiledPlan::Kind::kSelect;
    compiled->database = database_;
    compiled->catalog_instance_id = eff_fill_catalog_id;
    compiled->epoch = eff_fill_epoch;
    compiled->table_stats_epochs = eff_fill_stats_epochs;
    compiled->opt_bits = CurrentPlanOptToggleBits();
    compiled->parameters = plan_cache_parameters_;
    if (!dml_fold_applied_ && !exact_only_select_cache) {
      compiled->parameter_slots =
          InstallPlanSlots(plan, plan_cache_parameters_);
      if (!compiled->parameter_slots.empty() &&
          HighQueryHasBakedParameterHints(*prepared_select)) {
        compiled->parameter_slots.clear();
      }
      if (!compiled->parameter_slots.empty() &&
          !shape->column_name_expressions.empty()) {
        for (Expr& expr : shape->column_name_expressions) {
          if (expr) {
            (void)CollectParameterSlots(&expr, &compiled->parameter_slots);
          }
        }
      }
    }
    if (!compiled->parameter_slots.empty()) {
      // These optional bounds may contain the fill execution's slot values.
      prepared_select->program.DiscardStatementHints();
    }
    compiled->program =
        make_shared<const HighQuery>(std::move(*prepared_select));
    compiled->retained_tables = CollectMapValues(ctx.tables_);
    compiled->retained_stats = CollectMapValues(ctx.stats_);
    compiled->select_shape = std::move(shape);
    // Share immutable bounded column reads and literal-free scalar aggregates
    // across workers. Each replay reads the current snapshot.
    const bool plain_single_table_read =
        !use_cte_snap && !dml_fold_applied_ && !query.require_row_position_ &&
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
    const bool is_bounded_read =
        sel.HasLimit() && !query.order_expressions_.empty() &&
        query.grouping_keys_.empty() &&
        rg::all_of(sel.SelectList(), bare_item) &&
        rg::all_of(query.order_expressions_, bare_col) &&
        rg::all_of(query.select_, bare_item);
    const bool is_scalar_agg = has_aggregate && compiled->parameters.empty() &&
                               !sel.HasLimit() && sel.Offset() == 0 &&
                               query.order_expressions_.empty() &&
                               rg::all_of(sel.SelectList(), [&](const auto& i) {
                                 return IsImmutableReadExpr(i.expression);
                               });
    if (!bounded && plain_single_table_read &&
        (is_bounded_read || is_scalar_agg)) {
      compiled->immutable_exact_read = true;
      StoreCompiledPlan(plan_cache_fingerprint_, compiled);
    }
    if (!compiled->parameter_slots.empty()) {
      executor = RetainCompiledPlan(std::move(executor), compiled);
    }
    const bool allow_global_share =
        !use_cte_snap && inherited_shared_ctes_.empty() &&
        search_step_budget_for_test_ == 0 && !dml_fold_applied_ &&
        allow_snapshot_proof_scans_ && !capture_pipeline_explain_ &&
        !CompliancePrimaryKeyMode() && !bounded;
    StoreCompiledPlanWithPsp(
        ctx, database_, plan_cache_fingerprint_, eff_fill_catalog_id,
        eff_fill_epoch, eff_fill_stats_epochs, query, plan_cache_parameters_,
        !dml_fold_applied_ && !exact_only_select_cache && !bounded,
        allow_global_share, std::move(compiled));
  }
  return wrap_select_explain(std::move(executor));
}

optional<Executor> SqlEngine::ServeFromPlanCache(
    TxnCtx& ctx, const string& fingerprint, const vector<Value>& parameters,
    bool require_immutable_exact_read, string_view source_sql) {
  if (HasSessionLocalDefinitions() || IsVolatileSpecializedPlan(fingerprint)) {
    return nullopt;
  }
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  const PlanMemorySettings mem = PlanMemorySettings::Current();
  string effective_fp = fingerprint;
  PspTemplateMeta* psp_meta = nullptr;
  optional<uint16_t> psp_bucket;
  {
    auto& psp_reg = CurrentPspTemplates();
    psp_reg.SyncIfPlansCleared(CurrentCompiledPlans());
    const string meta_key =
        PlanCacheKeyWithSettings(fingerprint, opt_bits, mem);
    psp_meta = psp_reg.Find(meta_key);
    bool from_shared_psp = false;
    if (psp_meta == nullptr && database_ != nullptr) {
      const uint64_t cid = database_->CatalogInstanceId();
      const uint64_t epoch = database_->SchemaEpoch();
      if (auto shared = PreparedPlanCache::Instance().FindPspTemplate(
              cid, meta_key, database_, epoch)) {
        const bool shared_ok = rg::all_of(shared->table_stats_epochs,
                                          [&](const auto& kv) {
                                            return database_->TableStatsEpoch(
                                                       kv.first) == kv.second;
                                          }) &&
                               PlanCacheOorTracker::Instance().IsFresh(
                                   meta_key, database_, cid, epoch);
        if (shared_ok) {
          psp_meta = &psp_reg.Put(meta_key, std::move(*shared));
          from_shared_psp = true;
        } else {
          PreparedPlanCache::Instance().ErasePspTemplate(cid, meta_key);
        }
      }
    }
    if (psp_meta != nullptr) {
      const bool meta_ok =
          from_shared_psp ||
          (database_ != nullptr && psp_meta->database == database_ &&
           psp_meta->catalog_instance_id == database_->CatalogInstanceId() &&
           psp_meta->schema_epoch == database_->SchemaEpoch() &&
           rg::all_of(psp_meta->table_stats_epochs,
                      [&](const auto& kv) {
                        return database_->TableStatsEpoch(kv.first) ==
                               kv.second;
                      }) &&
           PlanCacheOorTracker::Instance().IsFresh(
               meta_key, database_, database_->CatalogInstanceId(),
               database_->SchemaEpoch()));
      if (!meta_ok) {
        const uint64_t stale_cid = psp_meta->catalog_instance_id;
        const Database* stale_db = psp_meta->database;
        for (uint16_t b : psp_meta->variant_buckets) {
          const string bfp = PlanCacheKeyWithPspBucket(fingerprint, b);
          ForgetThreadCompiledPlan(bfp, opt_bits, mem);
          if (stale_db == database_) {
            PreparedPlanCache::Instance().Erase(bfp, opt_bits, mem);
          }
          PlanCacheOorTracker::Instance().Erase(
              PlanCacheKeyWithSettings(bfp, opt_bits, mem), stale_cid);
        }
        psp_reg.Erase(meta_key);
        PlanCacheOorTracker::Instance().Erase(meta_key, stale_cid);
        PreparedPlanCache::Instance().ErasePspTemplate(stale_cid, meta_key);
        psp_meta = nullptr;
        Bump(PlanCacheStats().epoch_invalidations);
      } else {
        psp_bucket = ComputePspBucketKey(ctx, psp_meta->predicates, parameters);
        if (!psp_bucket.has_value()) {
          return nullopt;
        }
        effective_fp = PlanCacheKeyWithPspBucket(fingerprint, *psp_bucket);
      }
    }
  }
  bool from_global_cache = false;
  CompiledPlanPtr compiled = FindThreadCompiledPlan(
      effective_fp, database_, database_->SchemaEpoch(), opt_bits, mem);
  if (!compiled) {
    compiled = PreparedPlanCache::Instance().Find(
        effective_fp, database_, database_->SchemaEpoch(), opt_bits, mem);
    from_global_cache = (compiled != nullptr);
  }
  if (!compiled ||
      (require_immutable_exact_read && !compiled->immutable_exact_read)) {
    return nullopt;
  }
  const string oor_key = PlanCacheKeyWithSettings(effective_fp, opt_bits, mem);
  const auto evict = [&] {
    ForgetThreadCompiledPlan(effective_fp, opt_bits, mem);
    PlanCacheOorTracker::Instance().Erase(oor_key,
                                          compiled->catalog_instance_id);
    if (from_global_cache ||
        (database_ != nullptr && compiled->database == database_ &&
         compiled->catalog_instance_id == database_->CatalogInstanceId())) {
      PreparedPlanCache::Instance().Erase(effective_fp, opt_bits, mem);
    }
  };
  if (compiled->select_shape &&
      !compiled->select_shape->bounded_search_sql.empty() &&
      compiled->select_shape->bounded_search_sql != source_sql) {
    Bump(PlanCacheStats().parameter_mismatches);
    return nullopt;
  }
  // A compiled DML command can execute during replay, before the caller
  // gets an executor. Decline it before binding any mutable parameter slots.
  if (select_only_ && compiled->kind != CompiledPlan::Kind::kSelect &&
      compiled->kind != CompiledPlan::Kind::kGroupedSelect)
    return nullopt;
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
  const bool catalog_id_ok =
      compiled->catalog_instance_id == 0 ||
      (database_ != nullptr &&
       compiled->catalog_instance_id == database_->CatalogInstanceId());
  if ((compiled->kind == CompiledPlan::Kind::kSelect ||
       compiled->kind == CompiledPlan::Kind::kGroupedSelect) &&
      !select_only_ && !suppress_ce_feedback_record_ && database_ != nullptr &&
      database_->IsAutoAnalyzeEnabled() && database_->HasPendingAutoAnalyze()) {
    vector<string> aa_tables;
    aa_tables.reserve(compiled->retained_tables.size());
    for (const auto& t : compiled->retained_tables) {
      if (t != nullptr) {
        aa_tables.emplace_back(t->GetSchema().Name());
      }
    }
    if (!aa_tables.empty()) {
      (void)database_->MaybeTriggerAutoAnalyzeForTables(ctx, aa_tables, 2);
    }
  }
  const bool stats_epochs_ok =
      database_ != nullptr &&
      rg::all_of(compiled->table_stats_epochs, [&](const auto& kv) {
        return database_->TableStatsEpoch(kv.first) == kv.second;
      });
  const bool oor_mods_ok =
      database_ != nullptr &&
      PlanCacheOorTracker::Instance().IsFresh(oor_key, database_,
                                              database_->CatalogInstanceId(),
                                              database_->SchemaEpoch());
  const bool valid =
      catalog_id_ok && stats_epochs_ok && oor_mods_ok &&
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
  optional<LambExecutionFrame> frame;
  if (compiled->kind != CompiledPlan::Kind::kInsert &&
      !compiled->parameter_slots.empty()) {
    if (compiled->program) {
      if (parameters.size() != compiled->parameters.size()) return nullopt;
      for (const auto& expr : compiled->parameter_slots) {
        if (!plan_cache_detail::ValidateSlotBinding(
                dynamic_cast<const ParameterSlot*>(expr.get()), *compiled,
                parameters, false))
          return nullopt;
      }
      frame.emplace().bind = [values = make_shared<const PreparedValues>(
                                  parameters)](const Expr& expr) {
        return CloneWithPreparedValues(expr, values, /*bind_literal=*/true);
      };
    } else if (AreParameterSlotsImmutable(*compiled) &&
               (compiled->plan == nullptr ||
                !compiled->plan->ContainsParameterSlots())) {
      // Clone immutable PreparedValues-backed slots instead of mutating.
      CompiledPlanPtr exec_compiled =
          CloneCompiledPlanForExecution(*compiled, parameters);
      if (!exec_compiled) {
        return nullopt;
      }
      if (from_global_cache) {
        RememberThreadCompiledPlan(effective_fp, compiled);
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
             !plan_cache_detail::ExactParametersMatch(compiled->parameters,
                                                      parameters)) {
    Bump(PlanCacheStats().parameter_mismatches);
    return nullopt;
  }
  if (psp_meta != nullptr && psp_bucket.has_value() &&
      ce_feedback_ != nullptr && compiled->select_shape &&
      compiled->select_shape->ce_feedback.has_value()) {
    const auto& fb_spec = *compiled->select_shape->ce_feedback;
    if (auto fb_key = TryBuildReplayedCeFeedbackKey(fb_spec, ctx, frame,
                                                    parameters.size())) {
      if (const auto obs = ce_feedback_->Peek(*fb_key)) {
        const auto lit = psp_meta->bucket_last_rows.find(*psp_bucket);
        const double baseline = lit != psp_meta->bucket_last_rows.end()
                                    ? lit->second
                                    : fb_spec.estimated_rows;
        if (!psp_meta->replanned_buckets.contains(*psp_bucket) &&
            ShouldSwitchPspPlan(baseline, obs->observed_rows)) {
          psp_meta->bucket_last_rows[*psp_bucket] = obs->observed_rows;
          psp_meta->replanned_buckets.insert(*psp_bucket);
          evict();
          return nullopt;
        }
      }
    }
  }
  if (psp_meta != nullptr && psp_bucket.has_value()) {
    if (const optional<uint16_t> evicted =
            PspTemplateRegistry::TouchVariantAndEvictOverflow(psp_meta,
                                                              *psp_bucket)) {
      ForgetThreadCompiledPlan(PlanCacheKeyWithPspBucket(fingerprint, *evicted),
                               opt_bits, mem);
    }
  }
  if (from_global_cache) {
    RememberThreadCompiledPlan(effective_fp, compiled);
  }
  auto finish_replay = [&](Executor exec) {
    Bump(PlanCacheStats().replays);
    return RetainCompiledPlan(std::move(exec), compiled);
  };
  const auto replay = [&](ST opcode, auto&& bind) -> optional<Executor> {
    auto result =
        PipelineGraph::ExecuteCommand({opcode, HighCommand::Mode::kReplay}, ctx,
                                      [&](ST) -> StatusOr<Executor> {
                                        auto executor = bind();
                                        if (!executor)
                                          return Status::kNotExists;
                                        return std::move(*executor);
                                      });
    if (!result.HasValue()) return nullopt;
    return result.MoveValue();
  };
  try {
    switch (compiled->kind) {
      case CompiledPlan::Kind::kGroupedSelect:
      case CompiledPlan::Kind::kSelect:
        return replay(ST::kSelect, [&]() -> optional<Executor> {
          const bool has_root_fb =
              compiled->kind == CompiledPlan::Kind::kSelect &&
              compiled->select_shape->ce_feedback.has_value();
          const bool has_node_fb =
              !compiled->select_shape->ce_feedback_nodes.empty();
          const bool want_fb =
              !suppress_ce_feedback_record_ && ce_feedback_ != nullptr &&
              !ctx.HasUncommittedStatsUpdate() &&
              (has_root_fb || has_node_fb) &&
              (compiled->parameter_slots.empty() || frame.has_value());
          bool same_params = false;
          optional<feedback::FeedbackKey> fb_key;
          optional<feedback::FeedbackKey> fb_template_key;
          vector<CeFeedbackNodeTarget> replayed_node_targets;
          std::shared_ptr<UnprunedFactCollector> replay_unpruned_facts;
          if (want_fb) {
            // Only feed template CE feedback when replaying with the compiled
            // parameter values (exact raw estimate match); cross-parameter PSP
            // replays still record exact `observed_rows` for PSP hysteresis
            // without contaminating template ratios with est(p1) vs obs(p2).
            same_params = compiled->parameter_slots.empty() ||
                          plan_cache_detail::ExactParametersMatch(
                              compiled->parameters, parameters);
            if (has_root_fb) {
              fb_key = TryBuildReplayedCeFeedbackKey(
                  *compiled->select_shape->ce_feedback, ctx, frame,
                  parameters.size(), same_params ? &fb_template_key : nullptr);
            }
            if (has_node_fb) {
              unordered_set<feedback::FeedbackKey, feedback::FeedbackKeyHash>
                  seen_keys;
              if (fb_key.has_value()) {
                seen_keys.insert(*fb_key);
              }
              replayed_node_targets.reserve(
                  compiled->select_shape->ce_feedback_nodes.size());
              for (const auto& node :
                   compiled->select_shape->ce_feedback_nodes) {
                if (node.resource_id == 0 ||
                    (node.exact_params_only && !same_params)) {
                  continue;
                }
                optional<feedback::FeedbackKey> node_tkey;
                auto node_key = TryBuildReplayedCeFeedbackKey(
                    node.spec, ctx, frame, parameters.size(),
                    same_params ? &node_tkey : nullptr);
                if (!node_key.has_value() ||
                    !seen_keys.insert(*node_key).second) {
                  continue;
                }
                vector<string> node_tbls;
                node_tbls.reserve(node.spec.phys_tables.size());
                for (const string& t : node.spec.phys_tables) {
                  node_tbls.push_back(AsciiToLower(t));
                }
                rg::sort(node_tbls);
                node_tbls.erase(std::unique(node_tbls.begin(), node_tbls.end()),
                                node_tbls.end());
                replayed_node_targets.push_back(CeFeedbackNodeTarget{
                    .resource_id = node.resource_id,
                    .key = *node_key,
                    .template_key = same_params ? node_tkey : nullopt,
                    .estimated_rows = node.spec.estimated_rows,
                    .raw_estimated_rows =
                        same_params ? node.spec.raw_estimated_rows : nullopt,
                    .tables = std::move(node_tbls),
                });
              }
              if (!replayed_node_targets.empty() && compiled->program &&
                  !compiled->program->transfers.empty()) {
                replay_unpruned_facts = make_shared<UnprunedFactCollector>();
              }
            }
          }
          auto served = ServeCompiledSelect(
              ctx, *compiled, frame ? &*frame : nullptr,
              capture_pipeline_explain_, MakeSubqueryExecutor(),
              /*collect_runtime_facts=*/!replayed_node_targets.empty(),
              replay_unpruned_facts.get());
          if (!served) {
            return nullopt;
          }
          last_statement_type_ = ST::kSelect;
          last_query_is_literal_constant_ =
              compiled->select_shape->is_literal_constant;
          result_column_names_ = compiled->select_shape->column_names;
          result_column_types_ = compiled->select_shape->column_types;
          result_columns_ = compiled->select_shape->columns;
          const auto& name_exprs =
              compiled->select_shape->column_name_expressions;
          for (size_t i = 0;
               i < name_exprs.size() && i < result_column_names_.size(); ++i) {
            if (name_exprs[i]) {
              const auto name =
                  frame ? frame->bind(name_exprs[i]) : name_exprs[i];
              result_column_names_[i] = name->ToString();
              if (i < result_columns_.size()) {
                result_columns_[i].Name().name = result_column_names_[i];
              }
            }
          }
          Executor out_exec = std::move(*served);
          if (fb_key.has_value() || !replayed_node_targets.empty()) {
            vector<string> root_tbls;
            vector<string> all_tbls;
            if (fb_key.has_value()) {
              const auto& fb_spec = *compiled->select_shape->ce_feedback;
              root_tbls.reserve(fb_spec.phys_tables.size());
              for (const string& t : fb_spec.phys_tables) {
                root_tbls.push_back(AsciiToLower(t));
              }
              rg::sort(root_tbls);
              root_tbls.erase(std::unique(root_tbls.begin(), root_tbls.end()),
                              root_tbls.end());
              all_tbls = root_tbls;
            }
            for (const CeFeedbackNodeTarget& tgt : replayed_node_targets) {
              all_tbls.insert(all_tbls.end(), tgt.tables.begin(),
                              tgt.tables.end());
            }
            rg::sort(all_tbls);
            all_tbls.erase(std::unique(all_tbls.begin(), all_tbls.end()),
                           all_tbls.end());
            if (database_ != nullptr && !ctx.HasUncommittedStatsUpdate()) {
              for (const string& lower : all_tbls) {
                SyncTableCeFeedbackEpochs(ce_feedback_.get(), database_, lower,
                                          database_->TableStatsEpoch(lower));
              }
            }
            RegisterCeFeedbackMetadataAndHooks(ctx, all_tbls);
            out_exec = make_shared<CeFeedbackObserverExecutor>(
                std::move(out_exec), ce_feedback_, fb_key,
                fb_key.has_value()
                    ? compiled->select_shape->ce_feedback->estimated_rows
                    : 0.0,
                (fb_key.has_value() && same_params)
                    ? compiled->select_shape->ce_feedback->raw_estimated_rows
                    : nullopt,
                ce_feedback_->Generation(), ctx.txn_.CancelSignal(),
                std::move(root_tbls), std::move(replayed_node_targets),
                (fb_key.has_value() && same_params) ? fb_template_key : nullopt,
                std::move(replay_unpruned_facts));
          }
          return finish_replay(make_shared<TimedSelectReuse>(
              std::move(out_exec), effective_fp, compiled));
        });
      case CompiledPlan::Kind::kInsert:
        return replay(ST::kInsert, [&]() -> optional<Executor> {
          auto served = ServeCompiledInsert(ctx, *compiled, parameters);
          if (!served) {
            return nullopt;
          }
          last_statement_type_ = ST::kInsert;
          if (compiled->insert_shape) {
            last_dml_table_ = compiled->insert_shape->schema.Name();
          }
          InvalidateCeFeedbackForTable(ce_feedback_.get(), database_,
                                       last_dml_table_, /*exact_only=*/true);
          return finish_replay(std::move(*served));
        });
      case CompiledPlan::Kind::kUpdate:
        return replay(ST::kUpdate, [&]() -> optional<Executor> {
          last_statement_type_ = ST::kUpdate;
          last_dml_table_ = compiled->table->GetSchema().Name();
          InvalidateCeFeedbackForTable(ce_feedback_.get(), database_,
                                       last_dml_table_, /*exact_only=*/true);
          auto fk = ResolveForeignKeyChecks(ctx, *compiled->table);
          auto ref =
              ResolveReferencedByChecks(database_, ctx, *compiled->table);
          auto checks = DecodeTableCheckConstraints(*compiled->table);
          if (!fk.HasValue() || !ref.HasValue() || !checks.HasValue()) {
            return nullopt;
          }
          auto input =
              PipelineLowering::LowerToExecutor(compiled->plan, ctx, {});
          if (!input.HasValue()) return nullopt;
          return finish_replay(make_shared<Update>(
              ctx.txn_, compiled->table.get(), input.MoveValue(), -1, false,
              fk.MoveValue(), ref.MoveValue(), checks.MoveValue()));
        });
      case CompiledPlan::Kind::kDelete:
        return replay(ST::kDelete, [&]() -> optional<Executor> {
          last_statement_type_ = ST::kDelete;
          last_dml_table_ = compiled->table->GetSchema().Name();
          const bool uncond_del =
              IsUnconditionalDeletePlan(compiled->plan.get());
          InvalidateCeFeedbackForTable(ce_feedback_.get(), database_,
                                       last_dml_table_, !uncond_del);
          if (uncond_del && database_ != nullptr && !last_dml_table_.empty()) {
            ctx.txn_.AddFinishHook(make_shared<CeFeedbackCommitInvalidateHook>(
                database_, AsciiToLower(last_dml_table_)));
          }
          auto ref =
              ResolveReferencedByChecks(database_, ctx, *compiled->table);
          if (!ref.HasValue()) {
            return nullopt;
          }
          auto input =
              PipelineLowering::LowerToExecutor(compiled->plan, ctx, {});
          if (!input.HasValue()) return nullopt;
          return finish_replay(make_shared<DeleteExecutor>(
              ctx.txn_, *compiled->table, input.MoveValue(), -1,
              ref.MoveValue()));
        });
    }
  } catch (const std::exception&) {
    return nullopt;
  }
  return nullopt;
}

void SqlEngine::RecordPlanCacheOorBaseline(
    const string& settings_key, const Database* database,
    uint64_t catalog_instance_id, uint64_t schema_epoch,
    const vector<pair<string, uint64_t>>& table_stats_epochs,
    const TxnCtx& ctx) {
  PlanCacheOorTracker::Instance().Record(settings_key, database,
                                         catalog_instance_id, schema_epoch,
                                         table_stats_epochs, ctx);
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
  sr::ForEachSource(select.Sources(), [&](const SelSrc& src) {
    set(IsOuterJoinType(src.join_type), F::kHasOuterJoin);
    set(static_cast<bool>(src.query), F::kHasDerivedSource);
    mark(mark, src.join_condition);
    mark(mark, src.unnest);
  });
  sr::VisitStatementClauses(select, [&](const Expr& e) { mark(mark, e); });
  sr::ForEachDirectChildStatement(
      select, /*include_with=*/true,
      [&](const SelStmt& ch) { flags |= ComputeStatementFeatures(ch); });
  return flags;
}

void SqlEngine::LiftRecursiveCtes(TxnCtx& ctx, SelStmt* outer,
                                  LiftedCtes* lifted) {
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
    ref.output_schema = InferRecursiveCteAnchorSchema(
        ctx, name, alias, *body, depth, inherited_shared_ctes_,
        &outer->WithQueries(), outer);
    if (depth != nullptr) {
      ref.depth_spec = *depth;
    }
    lifted->recursive.emplace(alias, std::move(ref));
    lifted->covered.insert(name);
  }
  seal_coverage();
}

}  // namespace tinylamb
