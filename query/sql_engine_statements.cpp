/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <array>
#include <bit>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <iomanip>
#include <limits>
#include <map>
#include <mutex>
#include <numeric>
#include <shared_mutex>
#include <span>
#include <sstream>
#include <tuple>
#include <unordered_set>
#include <utility>

#include "common/constants.hpp"
#include "common/json_string.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/scope_exit.hpp"
#include "common/spill/spill_store.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/constant_executor.hpp"
#include "executor/delete.hpp"
#include "executor/detail/ce_feedback.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/insert.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/update.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "page/page_manager.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/optimizer.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/logical_plan_builder.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/interval.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {
namespace rd = relational_detail;
namespace rg = std::ranges;
namespace av = ast_visitor_detail;
using rd::ContainsQuery, rd::Scope;
using std::make_shared, std::nullopt, std::optional, std::string,
    std::string_view, std::to_string, std::vector;
using SC = StatusCode;
using TT = TypeTag;
using VT = ValueType;
using CN = ColumnName;
using NE = NamedExpression;
using Expr = Expression;
using Txn = TransactionContext;
using SV = string_view;
using Str = string;
using TablePtr = std::shared_ptr<Table>;
using ExecOr = StatusOr<Executor>;
using FK = ForeignKeyCheck;
using RefFK = ReferencedByCheck;
using ST = StatementType;
using std::pair;
using FkEdgeMap =
    std::unordered_map<Str,
                       vector<std::tuple<Str, vector<size_t>, vector<size_t>>>>;
constexpr size_t kNpos = SV::npos;
constexpr auto kOk = Status::kSuccess;
constexpr auto& IdEq = IdentifierEquals;
Str Low(SV s) { return AsciiToLower(s); }
constexpr SV kUnsupportedExplainMsg =
    "EXPLAIN currently supports SELECT, WITH, INSERT, UPDATE, DELETE, and "
    "MERGE statements";
constexpr SV kMixedUpdateSetMsg =
    "UPDATE cannot mix dotted STRUCT field targets with plain column targets "
    "in one SET clause";
bool In(const auto& v, const auto&... xs) { return ((v == xs) || ...); }
unsigned char U8(char c) noexcept { return static_cast<unsigned char>(c); }
bool IsSpace(char c) noexcept { return std::isspace(U8(c)) != 0; }
bool IsWord(char c) noexcept { return std::isalnum(U8(c)) != 0 || c == '_'; }
Status InvArg(Str msg) { return {SC::kInvalidArgument, std::move(msg)}; }
Status Fail(Str* err, SC code, Str msg) {
  if (err != nullptr) {
    *err = msg;
  }
  return StatusError(code, std::move(msg));
}
Status FailCode(Str* err, SC code, Str msg) {
  *err = std::move(msg);
  return code;
}
Status FailInv(Str* err, Str msg) {
  return Fail(err, SC::kInvalidArgument, std::move(msg));
}
Status FailInvCode(Str* err, Str msg) {
  return FailCode(err, SC::kInvalidArgument, std::move(msg));
}
Status PropagateErr(Str* err, const Status& st) {
  *err = st.GetMessage();
  return st;
}
// Preserve resource-exhaustion codes (53100/53200) while setting last_error_.
Status MaterializeFailure(const Status& st, Str* err) {
  if (err != nullptr) {
    *err = st.GetMessage().empty() ? ToString(st) : st.GetMessage();
  }
  return st;
}
Executor TagResult(SV tag, int64_t count = 0) {
  return make_shared<ConstantExecutor>(Row({Value(Str(tag)), Value(count)}));
}
ExecOr TagOrFail(bool ok, SV tag, Str* err, SC code, Str msg,
                 bool with_msg = true) {
  return ok ? ExecOr(TagResult(tag))
            : ExecOr(with_msg ? Fail(err, code, std::move(msg))
                              : FailCode(err, code, std::move(msg)));
}
Status CheckAssertRows(bool has, int64_t expected, int64_t actual) {
  return (!has || actual == expected)
             ? kOk
             : InvArg("ASSERT_ROWS_MODIFIED was specified with " +
                      to_string(expected) + " rows, but " + to_string(actual) +
                      " rows were modified");
}
// Preserve storage/MVCC status codes (retryable conflicts, no-space).
Status UpdateRowOrErr(Table* t, Transaction& txn, const RowPosition& pos,
                      const Row& row) {
  if (!t->EnforcedCheckConstraints().empty()) {
    ASSIGN_OR_RETURN(vector<CheckConstraintCheck>, checks,
                     DecodeTableCheckConstraints(*t));
    RETURN_IF_FAIL(EvaluateCheckConstraints(checks, row, t->GetSchema(),
                                            t->GetSchema().Name()));
  }
  Status st = t->Update(txn, pos, row).GetStatus();
  return st == kOk ? st
                   : StatusError(st.GetCode(), "update failed on table " +
                                                   Str(t->GetSchema().Name()) +
                                                   ": " + ToString(st));
}
Status MergeFkError(SV op, SV tbl, SV rel, SV other) {
  return {SC::kConflicts, Str(op) + " on table " + Str(tbl) +
                              " violates foreign key constraint (" + Str(rel) +
                              " " + Str(other) + ")"};
}
Status MergeOpError(SV op, SV tbl, const Status& st) {
  const Str& m = st.GetMessage();
  return {st.GetCode(), Str(op) + " failed on table " + Str(tbl) +
                            (m.empty() ? Str() : ": " + m)};
}
StatusOr<TablePtr> GetTableOrErr(Txn& ctx, const Str& name, Str* err,
                                 bool prefer_msg = false) {
  auto tbl = ctx.GetTable(name);
  if (tbl) {
    return tbl.MoveValue();
  }
  Status st = tbl.GetStatus();
  if (prefer_msg) {
    *err = st.GetMessage();
  }
  if ((!prefer_msg || err->empty()) && st == SC::kNotExists) {
    *err = "table " + name + " not found";
  }
  return st;
}
StatusOr<Table> GetDbTableOrErr(Database& db, Txn& ctx, SV phys,
                                const Str& display, Str* err) {
  auto tbl = db.GetTable(ctx, phys);
  if (!tbl && tbl.GetStatus() == SC::kNotExists) {
    return Fail(err, SC::kNotExists, "table " + display + " not found");
  }
  return tbl;
}
int FindCol(const Schema& schema, SV name) {
  return schema.Offset(CN("", name));
}
bool IsColDefault(const Expr& e) {
  return e && e->Type() == TT::kFunctionCallExp &&
         e->AsFunctionCallExpression().FuncName() == "__column_default";
}
bool IsStarExpr(const Expr& e) {
  return e && e->Type() == TT::kColumnValue &&
         e->AsColumnValue().GetColumnName().name == "*";
}
Scope MakeScope(const Row* r, const Schema* s, const Scope* outer = nullptr) {
  return {.row = r, .schema = s, .outer = outer};
}
StatusOr<Value> EvalExpr(const Expr& e, const Scope& sc, Txn& ctx) {
  return rd::TryEvaluate(e, sc, nullptr, ctx, rd::CteMap{});
}
StatusOr<bool> EvalCond(const Expr& e, const Scope& sc, Txn& ctx) {
  if (!e) {
    return true;
  }
  ASSIGN_OR_RETURN(Value, v, EvalExpr(e, sc, ctx));
  return rd::Truthy(v);
}
Value ColDefault(const Column& c) { return c.DefaultValue().value_or(Value()); }
vector<Value> SeedDefaultRow(const Schema& s) {
  vector<Value> row(s.ColumnCount());
  for (size_t i = 0; i < row.size(); ++i) {
    row[i] = ColDefault(s.GetColumn(i));
  }
  return row;
}
vector<Value> ReorderWithDefaults(const Schema& schema,
                                  const vector<size_t>& offsets,
                                  const vector<Value>& vals) {
  vector<Value> out = SeedDefaultRow(schema);
  for (size_t i = 0; i < offsets.size(); ++i) {
    out[offsets[i]] = vals[i];
  }
  return out;
}
Status CoerceColValue(const Column& col, Value* val, bool check_type = false,
                      Str* err = nullptr) {
  const VT expected = col.Type();
  if (!val->IsNull() && val->type == VT::kVarChar) {
    const SV raw = val->value.varchar_value;
    auto fail_parse = [&](SV kind, SV detail) -> Status {
      Str msg = "invalid " + Str(kind) + " value for column " + col.Name().name;
      if (!detail.empty()) {
        msg += ": " + Str(detail);
      }
      return err != nullptr ? FailInv(err, std::move(msg))
                            : StatusError(SC::kInvalidArgument, std::move(msg));
    };
    if (expected == VT::kDate) {
      auto parsed = Value::TryDate(raw);
      if (!parsed) {
        return err == nullptr
                   ? parsed.GetStatus()
                   : fail_parse("DATE", parsed.GetStatus().GetMessage());
      }
      *val = parsed.MoveValue();
    } else if (expected == VT::kTimestamp && !val->IsJson()) {
      auto parsed = ParseTimestampText(raw);
      if (!parsed) {
        return fail_parse("TIMESTAMP", {});
      }
      *val = Value::Timestamp(*parsed);
    } else if (expected == VT::kDatetime && !val->IsJson()) {
      auto parsed = ParseDatetimeText(raw);
      if (!parsed) {
        return fail_parse("DATETIME", {});
      }
      *val = Value::Datetime(*parsed);
    } else if (expected == VT::kTime && !val->IsJson()) {
      auto parsed = ParseTimeText(raw);
      if (!parsed) {
        return fail_parse("TIME", {});
      }
      *val = Value::TimeFromNanos(*parsed);
    } else if (expected == VT::kInterval && !val->IsJson()) {
      auto parsed = IntervalValue::TryParse(raw);
      if (!parsed) {
        return err == nullptr
                   ? parsed.GetStatus()
                   : fail_parse("INTERVAL", parsed.GetStatus().GetMessage());
      }
      *val = Value::Interval(parsed.Value());
    }
  }
  if (Status st = col.ValidateAndCoerceValue(val); st != kOk) {
    return err != nullptr ? PropagateErr(err, st) : st;
  }
  if (check_type && !val->IsNull() && val->type != expected) {
    return err != nullptr
               ? FailInvCode(
                     err, "INSERT type mismatch for column " + col.Name().name)
               : Status(SC::kInvalidArgument);
  }
  return kOk;
}
// Dedupe by resolved offset so Schema::Offset's case/qualifier rules apply.
StatusOr<size_t> ResolveUniqueCol(const Schema& schema, const Str& name,
                                  SV kind, SC missing, bool with_msg,
                                  vector<size_t>* seen, Str* err,
                                  bool bare = false, SV dup = "duplicate") {
  auto emit = [&](SC c, Str m) {
    return with_msg ? Fail(err, c, std::move(m))
                    : FailCode(err, c, std::move(m));
  };
  const int off = schema.Offset(bare ? CN("", name) : CN(name));
  if (off < 0) {
    return emit(missing, "unknown " + Str(kind) + " column: " + name);
  }
  const auto u = static_cast<size_t>(off);
  if (rg::find(*seen, u) != seen->end()) {
    return emit(SC::kInvalidArgument,
                Str(dup) + " " + Str(kind) + " column: " + name);
  }
  seen->push_back(u);
  return u;
}
Status ResolveUniqueCols(const Schema& schema, const vector<Str>& names,
                         SV kind, SC missing, bool with_msg,
                         vector<size_t>* out, Str* err, bool bare = false,
                         SV dup = "duplicate") {
  out->reserve(names.size());
  for (const Str& name : names) {
    RETURN_IF_FAIL(ResolveUniqueCol(schema, name, kind, missing, with_msg, out,
                                    err, bare, dup)
                       .GetStatus());
  }
  return kOk;
}
vector<Str> SplitDotted(SV text) {
  vector<Str> parts;
  for (size_t start = 0, pos = 0; pos <= text.size(); ++pos) {
    if (pos == text.size() || text[pos] == '.') {
      parts.emplace_back(text.substr(start, pos - start));
      start = pos + 1;
    }
  }
  return parts;
}
CN SplitAtFirstDot(SV name) {
  const size_t dot = name.find('.');
  return dot == kNpos ? CN(Str(), Str(name))
                      : CN(Str(name.substr(0, dot)), Str(name.substr(dot + 1)));
}
CN StripRelQual(CN t, SV table, SV alias) {
  if (!t.schema.empty() && !t.name.empty() &&
      (IdEq(t.schema, table) || (!alias.empty() && IdEq(t.schema, alias)))) {
    return SplitAtFirstDot(t.name);
  }
  return t;
}
template <typename Fn>
Expr MapColExpr(const Expr& expr, const Fn& fn) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    return fn(expr, expr->AsColumnValue().GetColumnName());
  }
  auto children = ExpressionChildren(expr);
  bool changed = false;
  for (Expr& child : children) {
    if (Expr m = MapColExpr(child, fn); m.get() != child.get()) {
      child = std::move(m);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}
template <typename Fn>
StatusOr<Expr> TryMapChildren(const Expr& expr, const Fn& fn,
                              bool cmp_text = false) {
  auto children = ExpressionChildren(expr);
  bool changed = false;
  for (Expr& child : children) {
    ASSIGN_OR_RETURN(Expr, m, fn(child));
    if (m.get() != child.get() &&
        (!cmp_text || m->ToString() != child->ToString())) {
      child = std::move(m);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}
bool MatchesVtAlias(const CN& n, SV alias) {
  return (n.schema.empty() || IdEq(n.schema, alias)) && IdEq(n.name, alias);
}
Expr BindVtAlias(const Expr& root, SV table, SV alias, const CN& only_col) {
  return MapColExpr(root, [&](const Expr& e, const CN& n) {
    return MatchesVtAlias(n, alias) ? ColumnValueExp(only_col)
           : (!n.schema.empty() && IdEq(n.schema, alias))
               ? ColumnValueExp(CN(Str(table), n.name))
               : e;
  });
}
Expr BindAliasQual(const Expr& root, SV alias, bool split_dot = true) {
  if (!root || alias.empty()) {
    return root;
  }
  return MapColExpr(root, [&](const Expr& e, const CN& n) {
    return (!n.schema.empty() && IdEq(n.schema, alias))
               ? ColumnValueExp(split_dot ? SplitAtFirstDot(n.name)
                                          : CN(Str(), n.name))
               : e;
  });
}
Expr GetFieldSafe(Expr base, SV field) {
  return FunctionCallExp(
      "__get_field_safe",
      {std::move(base), ConstantValueExp(Value(Str(field)))});
}
Expr BindStructOrProto(const Expr& root, const Schema& schema, const Str& table,
                       bool bind_dotted) {
  const bool single = schema.ColumnCount() == 1;
  return MapColExpr(root, [&](const Expr& e, const CN& n) {
    if (n.name.empty() || n.name == "*") {
      return e;
    }
    if (bind_dotted && !n.schema.empty() && n.schema != table) {
      if (const int base = FindCol(schema, n.schema); base >= 0) {
        const auto& col = schema.GetColumn(static_cast<size_t>(base));
        return GetFieldSafe(ColumnValueExp(CN(table, col.Name().name)), n.name);
      }
    }
    if (single && n.schema.empty() &&
        !IdEq(n.name, schema.GetColumn(0).Name().name)) {
      return GetFieldSafe(
          ColumnValueExp(CN(table, schema.GetColumn(0).Name().name)), n.name);
    }
    return e;
  });
}
vector<NE> AllColSelect(const Str& table, const Schema& schema,
                        bool explicit_alias = false) {
  vector<NE> out;
  out.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Str& col = schema.GetColumn(i).Name().name;
    out.push_back(explicit_alias ? NE(col, ColumnValueExp(CN(table, col)))
                                 : NE(CN(table, col)));
  }
  return out;
}
StatusOr<Plan> OptimizeDmlSource(Txn& ctx, const Str& table, Expr where,
                                 vector<NE> select, bool wait, Str* err,
                                 const OptimizerOptions& opt_options,
                                 bool require_pos = true) {
  QueryData q;
  q.from_ = {table};
  q.where_ = where ? std::move(where) : ConstantValueExp(Value(true));
  q.select_ = std::move(select);
  q.require_row_position_ = require_pos;
  q.wait_for_write_intent_ = wait;
  if (Status st = q.Rewrite(ctx); st != kOk) {
    if (st == SC::kNotExists && st.GetMessage().empty()) {
      return err == nullptr ? StatusError(SC::kNotExists, "column not found")
                            : FailCode(err, SC::kNotExists, "column not found");
    }
    return st;
  }
  if (ContainsQuery(q.where_)) {
    return Optimizer::Optimize(q, ctx, opt_options);
  }
  LogicalPlanBuilder builder;
  LogicalNodePtr root = builder.Scan(table, table);
  if (q.where_ != nullptr) {
    root = builder.Select(std::move(root), std::move(q.where_), "dml_where");
  }
  if (!q.select_.empty()) {
    root =
        builder.Project(std::move(root), std::move(q.select_), "dml_project");
  }
  auto& req = builder.MutableRootRequired();
  req.require_row_position = require_pos;
  req.wait_for_write_intent = wait;
  req.access_method = opt_options.access_method;
  ASSIGN_OR_RETURN(LogicalOptimizeResult, res,
                   Optimizer::OptimizeLogical(builder.Finish(std::move(root)),
                                              ctx, opt_options));
  return std::move(res.plan);
}
std::shared_ptr<CompiledPlan> MakeCompiledPlan(CompiledPlan::Kind kind,
                                               const Database* db,
                                               uint64_t epoch,
                                               vector<Value> params) {
  auto c = make_shared<CompiledPlan>();
  c->kind = kind;
  c->database = db;
  c->catalog_instance_id = db != nullptr ? db->CatalogInstanceId() : 0;
  c->epoch = epoch;
  c->opt_bits = CurrentPlanOptToggleBits();
  c->parameters = std::move(params);
  return c;
}
struct CachedRefBy {
  std::shared_mutex mu;
  const Database* db{nullptr};
  uint64_t db_id{0}, epoch{0};
  FkEdgeMap edges;
};
CachedRefBy& RefByCache() {
  static CachedRefBy cache;
  return cache;
}
Status AppendChildFkEdges(Table* child, const Schema& target,
                          vector<RefFK>* checks) {
  const Schema& csc = child->GetSchema();
  for (const TableForeignKey& fk : child->EnforcedForeignKeys()) {
    if (!IdEq(fk.parent_table, target.Name())) {
      continue;
    }
    vector<size_t> coffs, poffs;
    coffs.reserve(fk.child_columns.size());
    poffs.reserve(fk.parent_columns.size());
    bool ok = fk.child_columns.size() == fk.parent_columns.size() &&
              !fk.child_columns.empty();
    for (size_t i = 0; ok && i < fk.child_columns.size(); ++i) {
      const int co = csc.Offset(CN("", fk.child_columns[i]));
      const int po = target.Offset(CN("", fk.parent_columns[i]));
      if (co < 0 || po < 0) {
        ok = false;
      } else {
        coffs.push_back(static_cast<size_t>(co));
        poffs.push_back(static_cast<size_t>(po));
      }
    }
    if (ok) {
      RefFK edge;
      edge.child = child;
      edge.child_offset = coffs[0];
      edge.parent_offset = poffs[0];
      if (coffs.size() > 1) {
        edge.child_offsets = std::move(coffs);
        edge.parent_offsets = std::move(poffs);
      }
      checks->push_back(std::move(edge));
    }
  }
  return kOk;
}
Status AppendCachedFkEdges(Txn& ctx, const FkEdgeMap& edges,
                           const Str& target_lower, vector<RefFK>* checks) {
  const auto it = edges.find(target_lower);
  if (it == edges.end()) {
    return kOk;
  }
  for (const auto& [name, coffs, poffs] : it->second) {
    ASSIGN_OR_RETURN(TablePtr, ch, ctx.GetTable(name));
    RefFK edge;
    edge.child = ch.get();
    edge.child_offset = coffs[0];
    edge.parent_offset = poffs[0];
    if (coffs.size() > 1) {
      edge.child_offsets = coffs;
      edge.parent_offsets = poffs;
    }
    checks->push_back(std::move(edge));
  }
  return kOk;
}
bool IsBraced(SV s) {
  return (s.front() == '{' && s.back() == '}') ||
         (s.front() == '[' && s.back() == ']');
}
bool IsJsonObject(const Value& v) {
  return v.type == VT::kVarChar && v.value.varchar_value.size() >= 2 &&
         v.value.varchar_value.front() == '{' &&
         v.value.varchar_value.back() == '}';
}
bool IsNonJsonVarChar(const Value& v) {
  return v.type == VT::kVarChar && !SV(v.value.varchar_value).starts_with("{");
}
auto SplitJsonBody(const Value& v) {
  const SV j = v.value.varchar_value;
  return SplitJsonObjectMembers(Str(j.substr(1, j.size() - 2)));
}
size_t FindTopLevel(SV s, char delim, size_t start = 0) {
  int depth = 0;
  char quote = '\0';
  for (size_t i = start; i < s.size(); ++i) {
    const char c = s[i];
    if (quote != '\0') {
      if (c == '\\') {
        ++i;
      } else if (c == quote) {
        quote = '\0';
      }
    } else if (c == '"' || c == '\'') {
      quote = c;
    } else if (In(c, '{', '[', '(')) {
      ++depth;
    } else if (In(c, '}', ']', ')')) {
      --depth;
    } else if (c == delim && depth == 0) {
      return i;
    }
  }
  return kNpos;
}
bool ExpandStructInsertValue(const Value& single, size_t width,
                             vector<Value>* out) {
  if (width <= 1) {
    return false;
  }
  if (single.IsNull()) {
    *out = vector<Value>(width);
    return true;
  }
  if (single.type == VT::kStruct) {
    const auto& fields = single.StructFields();
    if (fields.size() != width) {
      return false;
    }
    out->clear();
    out->reserve(width);
    for (const auto& [name, val] : fields) {
      out->push_back(val);
    }
    return true;
  }
  if (!IsJsonObject(single)) {
    return false;
  }
  const SV text = single.value.varchar_value;
  const SV body = text.substr(1, text.size() - 2);
  vector<Value> expanded;
  expanded.reserve(width);
  for (size_t pos = 0; pos < body.size();) {
    const size_t comma = FindTopLevel(body, ',', pos);
    const SV m =
        comma == kNpos ? body.substr(pos) : body.substr(pos, comma - pos);
    const size_t colon = FindTopLevel(m, ':');
    const SV t = TrimAsciiWhitespace(colon == kNpos ? m : m.substr(colon + 1));
    Value parsed;
    if (expanded.size() >= width || t.empty() || t.starts_with("ARRAY<")) {
      return false;
    }
    if (IsBraced(t)) {
      parsed = Value(Str(t));
    } else if (!JsonTextToValue(t, &parsed)) {
      return false;
    }
    expanded.push_back(std::move(parsed));
    if (comma == kNpos) {
      break;
    }
    pos = comma + 1;
  }
  if (expanded.size() != width) {
    return false;
  }
  *out = std::move(expanded);
  return true;
}
struct PlanNodeExplain {
  size_t depth{0};
  uint64_t resource_id{0};
  Str label;
  size_t est_rows{0};
  optional<double> local_cost;
  optional<double> cumulative_cost;
  optional<bool> build_left;
  bool dynamic_filter{false};
  vector<Str> join_keys;
  bool row_preserving_unary{false};
  bool shares_root_rows{false};
  Str truncation_reason;
  Str fallback_reason;
};
Str FormatExplainCost(double v) {
  if (!std::isfinite(v)) {
    return "n/a";
  }
  std::ostringstream oss;
  oss << v;
  return oss.str();
}
Str FormatQError(size_t est_rows, uint64_t actual_rows) {
  if (est_rows == 0 && actual_rows == 0) {
    return "0/0";
  }
  if (est_rows == 0) {
    return "zero_est(0/" + to_string(actual_rows) + ")";
  }
  if (actual_rows == 0) {
    return "zero_actual(" + to_string(est_rows) + "/0)";
  }
  const double e = static_cast<double>(est_rows);
  const double a = static_cast<double>(actual_rows);
  const double q = std::max(e / a, a / e);
  if (!std::isfinite(q)) {
    return "overflow";
  }
  std::ostringstream oss;
  oss << std::fixed << std::setprecision(2) << q;
  return oss.str();
}
// Keep labels aligned with present operator kinds only (avoiding "Filter",
// "ValuesExecutor", "EmptyResult", "SubqueryScan", and table/predicate text)
// so EXPLAIN [plan_not_contains=...] checks stay exact.
SV PlanNodeExplainLabel(const PlanBase& p) {
  switch (p.NodeKind()) {
    case PlanKind::kFullScan:
      return "FullScan";
    case PlanKind::kIndexScan:
      return "IndexScan";
    case PlanKind::kIndexOnlyScan:
      return "IndexOnlyScan";
    case PlanKind::kBitmapScan:
      return "BitmapScan";
    case PlanKind::kMultiIndexCoveringScan:
      return "MultiIndexCoveringScan";
    case PlanKind::kMinMaxIndex:
      return "MinMaxIndex";
    case PlanKind::kVectorSearch:
      return "VectorIndexScan";
    case PlanKind::kValues:
      return "Values";
    case PlanKind::kDummyScan:
      return "DummyScan";
    case PlanKind::kEmpty:
      return "Empty";
    case PlanKind::kSelection:
      return "Selection";
    case PlanKind::kProjection:
      return "Projection";
    case PlanKind::kRelationRename:
      return "Rename";
    case PlanKind::kLimit:
      return "Limit";
    case PlanKind::kSort:
      return "Sort";
    case PlanKind::kIncrementalSort:
      return "IncrementalSort";
    case PlanKind::kTopN:
      return "TopN";
    case PlanKind::kDistinct:
      return "Distinct";
    case PlanKind::kSortDistinct:
      return "SortDistinct";
    case PlanKind::kSkipScanDistinct:
      return "SkipScanDistinct";
    case PlanKind::kAggregation:
      return "Aggregate";
    case PlanKind::kWindow:
      return "Window";
    case PlanKind::kProduct: {
      const auto& prod = static_cast<const ProductPlan&>(p);
      if (prod.Right() == nullptr) {
        return "LookupJoin";
      }
      if (!prod.LeftKeys().empty()) {
        return "HashJoin";
      }
      return prod.PrefersBatchNestedLoop() ? "BatchNestedLoopJoin"
                                           : "NestedLoopJoin";
    }
    case PlanKind::kMergeJoin:
      return "MergeJoin";
    case PlanKind::kBandJoin:
      return "BandJoin";
    case PlanKind::kLateMaterializationJoin:
      return "LateMaterializationJoin";
    case PlanKind::kFreeJoin:
      return "FreeJoin";
    case PlanKind::kSetOperation:
      return "SetOperation";
    case PlanKind::kSample:
      return "Sample";
    case PlanKind::kUnnest:
      return "Unnest";
    case PlanKind::kApply:
      return "Apply";
    case PlanKind::kRecursiveCte:
      return "RecursiveCte";
    case PlanKind::kGroupBy:
      return "GroupBy";
    case PlanKind::kDerivedInput:
      return "DerivedInput";
    case PlanKind::kOther:
      return "PlanNode";
  }
  return "PlanNode";
}
vector<const PlanBase*> CollectPlanExplainChildren(const PlanBase& p) {
  vector<const PlanBase*> out;
  auto push = [&](const Plan& c) {
    if (c != nullptr) {
      out.push_back(c.get());
    }
  };
  switch (p.NodeKind()) {
    case PlanKind::kEmpty:
      // EmptyPlan retains its child strictly for schema metadata; it is never
      // executed, so do not expose eliminated subtrees in EXPLAIN.
      return out;
    case PlanKind::kProduct: {
      const auto& n = static_cast<const ProductPlan&>(p);
      push(n.Left());
      push(n.Right());
      return out;
    }
    case PlanKind::kSelection:
      push(static_cast<const SelectionPlan&>(p).Src());
      return out;
    case PlanKind::kProjection:
      push(static_cast<const ProjectionPlan&>(p).GetSource());
      return out;
    case PlanKind::kRelationRename:
      push(static_cast<const RelationRenamePlan&>(p).GetSource());
      return out;
    case PlanKind::kLimit:
      push(static_cast<const LimitPlan&>(p).Src());
      return out;
    case PlanKind::kSort:
      push(static_cast<const SortPlan&>(p).Child());
      return out;
    case PlanKind::kIncrementalSort:
      push(static_cast<const IncrementalSortPlan&>(p).Child());
      return out;
    case PlanKind::kTopN:
      push(static_cast<const TopNPlan&>(p).Child());
      return out;
    case PlanKind::kMergeJoin: {
      const auto& n = static_cast<const MergeJoinPlan&>(p);
      push(n.Left());
      push(n.Right());
      return out;
    }
    case PlanKind::kSetOperation:
      for (const Plan& c : static_cast<const SetOperationPlan&>(p).Children()) {
        push(c);
      }
      return out;
    default:
      for (const PlanBase* c : p.PlanChildren()) {
        if (c != nullptr) {
          out.push_back(c);
        }
      }
      return out;
  }
}
size_t ExplainEstimatedRows(const PlanBase& p) {
  // GroupByPlan and WrapPlan-created EmptyPlan copy their child's
  // PlanExplainInfo outside Cascades, so keep their own EmitRowCount().
  if (p.NodeKind() != PlanKind::kGroupBy && p.NodeKind() != PlanKind::kEmpty) {
    const auto& est = p.ExplainInfo().estimated_rows;
    if (est.has_value() && std::isfinite(*est)) {
      if (*est <= 0.0) {
        return 0;
      }
      // 2^digits is exact in IEEE-754 double; comparing strictly below avoids
      // UB when converting values that round up to SIZE_MAX + 1.
      const double limit = std::ldexp(1.0, std::numeric_limits<size_t>::digits);
      const double rounded = std::round(*est);
      if (rounded >= limit) {
        return std::numeric_limits<size_t>::max();
      }
      return static_cast<size_t>(rounded);
    }
  }
  return p.EmitRowCount();
}
vector<PlanNodeExplain> SnapshotPlanNodes(const PlanBase* root,
                                          bool root_rows_exact) {
  constexpr size_t kMaxDepth = 64;
  constexpr size_t kMaxNodes = 256;
  vector<PlanNodeExplain> nodes;
  if (root == nullptr) {
    return nodes;
  }
  struct Frame {
    const PlanBase* node;
    size_t depth;
    bool shares_root;
  };
  vector<Frame> stack;
  stack.push_back({root, 0, root_rows_exact});
  while (!stack.empty() && nodes.size() < kMaxNodes) {
    const Frame f = stack.back();
    stack.pop_back();
    const PlanBase& p = *f.node;
    const auto& pi = p.ExplainInfo();
    const PlanKind kind = p.NodeKind();
    PlanNodeExplain entry;
    entry.depth = f.depth;
    entry.resource_id = p.ResourceId();
    entry.label = Str(PlanNodeExplainLabel(p));
    if (kind == PlanKind::kVectorSearch) {
      entry.label = p.ToString();
    } else if (kind == PlanKind::kTopN) {
      const auto& topn = static_cast<const TopNPlan&>(p);
      if (!topn.ExplainLabel().empty()) {
        entry.label += " " + topn.ExplainLabel();
      }
    }
    entry.est_rows = ExplainEstimatedRows(p);
    entry.local_cost = pi.local_cost;
    entry.cumulative_cost = pi.cumulative_cost;
    auto append_join_keys = [&](const vector<ColumnName>& left,
                                const vector<ColumnName>& right,
                                const vector<bool>* null_safe) {
      if (left.empty() || left.size() != right.size()) {
        return;
      }
      entry.join_keys.reserve(left.size());
      for (size_t i = 0; i < left.size(); ++i) {
        const bool is_ns =
            null_safe != nullptr && i < null_safe->size() && (*null_safe)[i];
        entry.join_keys.push_back(left[i].ToString() + (is_ns ? "<=>" : "=") +
                                  right[i].ToString());
      }
    };
    if (kind == PlanKind::kProduct) {
      const auto& prod = static_cast<const ProductPlan&>(p);
      if (prod.Right() != nullptr && !prod.LeftKeys().empty()) {
        entry.build_left = prod.BuildLeft();
      }
      entry.dynamic_filter = prod.PrefersDynamicFilter();
      append_join_keys(prod.LeftKeys(), prod.RightKeys(), &prod.KeyNullSafe());
    } else if (kind == PlanKind::kMergeJoin) {
      const auto& mj = static_cast<const MergeJoinPlan&>(p);
      append_join_keys(mj.LeftKeys(), mj.RightKeys(), nullptr);
    }
    entry.row_preserving_unary =
        kind == PlanKind::kProjection || kind == PlanKind::kRelationRename ||
        kind == PlanKind::kSort || kind == PlanKind::kIncrementalSort ||
        (kind == PlanKind::kWindow &&
         !static_cast<const WindowPlan&>(p).RankingLimit().has_value());
    entry.shares_root_rows = f.shares_root;
    entry.truncation_reason = pi.truncation_reason;
    entry.fallback_reason = pi.fallback_reason;
    const bool preserve = entry.row_preserving_unary;
    nodes.push_back(std::move(entry));
    if (f.depth + 1 >= kMaxDepth) {
      continue;
    }
    const vector<const PlanBase*> children = CollectPlanExplainChildren(p);
    const bool child_shares = f.shares_root && preserve && children.size() == 1;
    for (size_t i = children.size(); i > 0; --i) {
      stack.push_back({children[i - 1], f.depth + 1, child_shares});
    }
  }
  return nodes;
}
class PlannedExplainExecutor final : public ExecutorBase {
 public:
  PlannedExplainExecutor(Executor inner, PlanExplainInfo info, size_t rows,
                         vector<PlanNodeExplain> nodes = {},
                         bool search_incomplete = false,
                         bool root_rows_exact = true)
      : info_(std::move(info)),
        rows_(rows),
        nodes_(std::move(nodes)),
        search_incomplete_(search_incomplete),
        root_rows_exact_(root_rows_exact),
        inner_(std::move(inner)) {}
  size_t NextBatch(DataChunk* dst, size_t max_rows) override {
    return inner_->NextBatch(dst, max_rows);
  }
  void Dump(std::ostream& out, int indent) const override {
    inner_->Dump(out, indent);
  }
  void Explain(std::ostream& out, int indent) const override {
    inner_->Explain(out, indent);
    const auto& info = info_;
    const Str pad(static_cast<size_t>(std::max(indent, 0)), ' ');
    out << "\n"
        << pad << "Rule: " << info.rule_name << "\n"
        << pad << "Physical operator: " << info.physical_operator << "\n"
        << pad << "Required properties: " << info.required_properties << "\n"
        << pad << "Provided properties: " << info.provided_properties;
    if (!info.applied_rules.empty()) {
      out << "\n" << pad << "Applied rules: " << info.applied_rules;
    }
    out << "\n" << pad << "Estimated rows: rows~" << rows_;
    if (info.local_cost.has_value() || info.cumulative_cost.has_value()) {
      out << "\n" << pad << "Cost:";
      if (info.local_cost.has_value()) {
        out << " local=" << FormatExplainCost(*info.local_cost);
      }
      if (info.cumulative_cost.has_value()) {
        out << " cumulative=" << FormatExplainCost(*info.cumulative_cost);
      }
    }
    if (info.memo_groups.has_value() || info.consumed_steps.has_value() ||
        !info.truncation_reason.empty() || search_incomplete_) {
      out << "\n" << pad << "Search:";
      if (info.memo_groups.has_value()) {
        out << " groups=" << *info.memo_groups;
      }
      if (info.pruned_branches.has_value()) {
        out << " pruned=" << *info.pruned_branches;
      }
      if (info.consumed_steps.has_value()) {
        out << " steps=" << *info.consumed_steps;
        if (info.step_budget.has_value()) {
          out << "/" << *info.step_budget;
        }
      } else if (info.step_budget.has_value()) {
        out << " budget=" << *info.step_budget;
      }
      if (info.query_complexity_score.has_value()) {
        out << " complexity=" << *info.query_complexity_score;
      }
      if (!info.truncation_reason.empty()) {
        out << " truncated=" << info.truncation_reason;
      }
      if (!info.fallback_reason.empty()) {
        out << " degraded=" << info.fallback_reason;
      } else if (search_incomplete_) {
        out << " degraded=true";
      }
    }
    if (!info.fallback_reason.empty()) {
      out << "\n" << pad << "Optimizer fallback: " << info.fallback_reason;
    }
    // Emit per-node stats after Rule:/Search:/Optimizer fallback: so callers
    // that truncate before "Rule:" keep counting only the main plan tree.
    if (!nodes_.empty()) {
      out << "\n" << pad << "Plan nodes:";
      for (size_t ni = 0; ni < nodes_.size(); ++ni) {
        const PlanNodeExplain& n = nodes_[ni];
        out << "\n"
            << pad << "  " << Str(n.depth * 2, ' ') << n.label
            << " est_rows=" << n.est_rows;
        if (n.local_cost.has_value() || n.cumulative_cost.has_value()) {
          out << " cost="
              << (n.local_cost.has_value() ? FormatExplainCost(*n.local_cost)
                                           : "n/a")
              << "/"
              << (n.cumulative_cost.has_value()
                      ? FormatExplainCost(*n.cumulative_cost)
                      : "n/a");
        }
        if (n.build_left.has_value()) {
          out << " build_side=" << (*n.build_left ? "left" : "right");
        }
        if (n.dynamic_filter) {
          out << " dynamic_filter=true";
        }
        if (!n.join_keys.empty()) {
          out << " join_keys=[";
          for (size_t ki = 0; ki < n.join_keys.size(); ++ki) {
            if (ki > 0) {
              out << ',';
            }
            out << n.join_keys[ki];
          }
          out << ']';
        }
        if (observed_root_rows_.has_value()) {
          if (const auto obs = ObservedNode(ni); obs.has_value()) {
            out << " actual_rows=" << obs->rows << " q_error="
                << (obs->exact_for_q_error ? FormatQError(n.est_rows, obs->rows)
                                           : Str("n/a"));
          } else {
            out << " actual_rows=n/a q_error=n/a";
          }
        }
        if (!n.truncation_reason.empty()) {
          out << " truncated=" << n.truncation_reason;
        }
        if (!n.fallback_reason.empty()) {
          out << " degraded=" << n.fallback_reason;
        }
      }
    }
  }
  Status GetStatus() const override { return inner_->GetStatus(); }
  [[nodiscard]] const Executor& Inner() const noexcept { return inner_; }
  [[nodiscard]] const PlanExplainInfo& Info() const noexcept { return info_; }
  [[nodiscard]] size_t EstimatedRows() const noexcept { return rows_; }
  [[nodiscard]] const vector<PlanNodeExplain>& Nodes() const noexcept {
    return nodes_;
  }
  [[nodiscard]] bool SearchIncomplete() const noexcept {
    return search_incomplete_;
  }
  [[nodiscard]] bool RootRowsExact() const noexcept { return root_rows_exact_; }
  struct ObservedNodeRows {
    uint64_t rows{0};
    bool exact_for_q_error{false};
  };
  void SetObservedRootRows(uint64_t rows) const noexcept {
    observed_root_rows_ = rows;
  }
  void SetObservedNodeFacts(std::span<const RuntimeFacts> facts) const {
    observed_node_rows_.assign(nodes_.size(), nullopt);
    if (!facts.empty()) {
      std::unordered_map<uint64_t, const RuntimeFacts*> by_rid;
      by_rid.reserve(facts.size());
      for (const RuntimeFacts& f : facts) {
        by_rid.emplace(f.plan_resource_id, &f);
      }
      for (size_t i = 0; i < nodes_.size(); ++i) {
        if (const auto it = by_rid.find(nodes_[i].resource_id);
            it != by_rid.end()) {
          const RuntimeFacts& f = *it->second;
          observed_node_rows_[i] = ObservedNodeRows{
              .rows = f.output_rows,
              .exact_for_q_error =
                  f.kind == feedback::ObservationKind::kComplete &&
                  !f.pruned_by_external_runtime_filter,
          };
        }
      }
    }
    if (observed_root_rows_.has_value()) {
      for (size_t i = 0; i < nodes_.size(); ++i) {
        if (nodes_[i].shares_root_rows) {
          observed_node_rows_[i] = ObservedNodeRows{
              .rows = *observed_root_rows_,
              .exact_for_q_error = true,
          };
        }
      }
    }
    auto unique_child = [&](size_t i) -> optional<size_t> {
      const size_t next = i + 1;
      if (next >= nodes_.size() || nodes_[next].depth != nodes_[i].depth + 1) {
        return nullopt;
      }
      for (size_t j = next + 1; j < nodes_.size(); ++j) {
        if (nodes_[j].depth <= nodes_[i].depth) break;
        if (nodes_[j].depth == nodes_[i].depth + 1) return nullopt;
      }
      return next;
    };
    for (size_t i = nodes_.size(); i > 0; --i) {
      const size_t idx = i - 1;
      if (!observed_node_rows_[idx].has_value() &&
          nodes_[idx].row_preserving_unary) {
        if (const auto child = unique_child(idx);
            child.has_value() && observed_node_rows_[*child].has_value()) {
          observed_node_rows_[idx] = observed_node_rows_[*child];
        }
      }
    }
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (observed_node_rows_[i].has_value() &&
          nodes_[i].row_preserving_unary) {
        if (const auto child = unique_child(i);
            child.has_value() && !observed_node_rows_[*child].has_value()) {
          observed_node_rows_[*child] = observed_node_rows_[i];
        }
      }
    }
  }
  [[nodiscard]] optional<ObservedNodeRows> ObservedNode(
      size_t index) const noexcept {
    if (index < observed_node_rows_.size() &&
        observed_node_rows_[index].has_value()) {
      return observed_node_rows_[index];
    }
    if (observed_root_rows_.has_value() && index < nodes_.size() &&
        nodes_[index].shares_root_rows) {
      return ObservedNodeRows{
          .rows = *observed_root_rows_,
          .exact_for_q_error = true,
      };
    }
    return nullopt;
  }

 private:
  PlanExplainInfo info_;
  size_t rows_;
  vector<PlanNodeExplain> nodes_;
  bool search_incomplete_{false};
  bool root_rows_exact_{true};
  mutable optional<uint64_t> observed_root_rows_;
  mutable vector<optional<ObservedNodeRows>> observed_node_rows_;
  Executor inner_;
};
const PlannedExplainExecutor* FindPlannedExplain(const ExecutorBase* exec) {
  while (exec != nullptr) {
    if (const auto* w = dynamic_cast<const PlannedExplainExecutor*>(exec)) {
      return w;
    }
    if (const ExecutorBase* inner = UnwrapCeFeedbackObserver(exec)) {
      exec = inner;
      continue;
    }
    break;
  }
  return nullptr;
}
const AdaptiveWaveBoundaryExecutor* FindAdaptiveWaveBoundary(
    const ExecutorBase* exec) {
  while (exec != nullptr) {
    if (const auto* l1b =
            dynamic_cast<const AdaptiveWaveBoundaryExecutor*>(exec)) {
      return l1b;
    }
    if (const auto* w = dynamic_cast<const PlannedExplainExecutor*>(exec)) {
      exec = w->Inner().get();
      continue;
    }
    if (const ExecutorBase* inner = UnwrapCeFeedbackObserver(exec)) {
      exec = inner;
      continue;
    }
    break;
  }
  return nullptr;
}
const PipelineExecutor* UnwrapPipeline(const ExecutorBase* exec) {
  while (exec != nullptr) {
    if (const auto* w = dynamic_cast<const PlannedExplainExecutor*>(exec)) {
      exec = w->Inner().get();
      continue;
    }
    if (const ExecutorBase* inner = UnwrapCeFeedbackObserver(exec)) {
      exec = inner;
      continue;
    }
    if (const auto* l1b =
            dynamic_cast<const AdaptiveWaveBoundaryExecutor*>(exec)) {
      return l1b->ActivePipeline();
    }
    break;
  }
  return dynamic_cast<const PipelineExecutor*>(exec);
}
// Strip leading whitespace/SQL comments (incl. nested /* */) and trailing WS.
SV TrimSql(SV v) {
  for (;;) {
    while (!v.empty() && IsSpace(v.front())) {
      v.remove_prefix(1);
    }
    if (v.starts_with("--") || v.starts_with("#")) {
      const size_t nl = v.find_first_of("\r\n");
      if (nl == kNpos) {
        return {};
      }
      v.remove_prefix(nl + 1);
      continue;
    }
    if (v.starts_with("/*")) {
      size_t pos = 2;
      int depth = 1;
      while (pos + 1 < v.size() && depth > 0) {
        const SV two = v.substr(pos, 2);
        const int d = two == "/*" ? 1 : (two == "*/" ? -1 : 0);
        depth += d;
        pos += d != 0 ? 2 : 1;
      }
      if (depth > 0) {
        return {};
      }
      v.remove_prefix(pos);
      continue;
    }
    break;
  }
  while (!v.empty() && IsSpace(v.back())) {
    v.remove_suffix(1);
  }
  return v;
}
SV ReadWord(SV* in) {
  size_t len = 0;
  while (len < in->size() && IsWord((*in)[len])) {
    ++len;
  }
  const SV w = in->substr(0, len);
  in->remove_prefix(len);
  return w;
}
bool ConsumeKeyword(SV* in, SV kw, bool allow_lparen = false) {
  *in = TrimSql(*in);
  if (in->size() < kw.size() || !IdEq(in->substr(0, kw.size()), kw)) {
    return false;
  }
  if (in->size() != kw.size()) {
    const SV tail = in->substr(kw.size());
    const char c = tail.front();
    const bool comment =
        c == '#' || tail.starts_with("/*") || tail.starts_with("--");
    if (!IsSpace(c) && c != ';' && (!allow_lparen || c != '(') && !comment) {
      return false;
    }
  }
  in->remove_prefix(kw.size());
  return true;
}

// Lowers a DML source whose WHERE or projection keeps subqueries: they stay in
// the same filter/map instructions as SELECT. Only the scan locks rows, and the
// projection retains their positions.
ExecOr LowerDmlWithSubqueries(Txn& ctx, const Table& table, const Str& alias,
                              Expr where, vector<NE> select, bool wait,
                              PipelineContext::SubqueryExecuteFn subquery) {
  const Schema& schema = table.GetSchema();
  Plan scan =
      make_shared<FullScanPlan>(table, TableStatistics(schema),
                                std::numeric_limits<size_t>::max(), true, wait);
  HighProgram::Tail tail;
  if (where) {
    auto& filter = tail.emplace_back();
    filter.op = HighOp::kFilter;
    filter.predicate = std::move(where);
    filter.schema = schema;
  }
  if (!select.empty()) {
    auto& map = tail.emplace_back();
    map.op = HighOp::kMap;
    map.columns = std::move(select);
    map.schema = schema;
  }
  if (!alias.empty() && !IdEq(alias, schema.Name())) {
    subquery.outer_alias = schema.WithName(alias);
  }
  PipelineGraph graph;
  graph.subquery_executor = std::move(subquery);
  auto query = PipelineLowering::Bind(scan, ctx, {}, std::move(tail),
                                      graph.subquery_executor);
  RETURN_IF_FAIL(PipelineLowering::LowerHigh(query, ctx, &graph));
  return Executor(make_shared<PipelineExecutor>(&ctx, std::move(graph)));
}
// True when `plan` still holds a query expression, i.e. the optimizer declined
// to decorrelate a WHERE subquery. Binding is authoritative: every query
// expression, wherever the plan keeps it, becomes a bound region.
bool PlanKeepsSubquery(const Plan& plan, Txn& ctx,
                       const PipelineContext::SubqueryExecuteFn& subquery) {
  const HighQuery bound = PipelineLowering::Bind(plan, ctx, {}, {}, subquery);
  return !bound.program.Valid() ||
         rg::any_of(bound.program.Instructions(),
                    [](const auto& op) { return !op.regions.empty(); });
}

ExecOr ExecuteNestedArrayUpdate(
    Txn& ctx, const UpdateStatement& update, Table* table,
    const PipelineContext::SubqueryExecuteFn& subq_exec,
    const OptimizerOptions& opt_options) {
  const Schema& schema = table->GetSchema();
  struct ResolvedItem {
    size_t offset;
    Str elem_name;
    vector<Str> proto_path;
    const NestedDmlItem* item;
  };
  vector<ResolvedItem> resolved;
  resolved.reserve(update.NestedItems().size());
  for (const NestedDmlItem& item : update.NestedItems()) {
    vector<Str> path = SplitDotted(item.target_path);
    const int off = (path.empty() || path.front().empty())
                        ? -1
                        : schema.Offset(CN(path.front()));
    if (off < 0) {
      return InvArg("nested DML target not found: " + item.target_path);
    }
    resolved.push_back({static_cast<size_t>(off), path.back(),
                        vector<Str>(path.begin() + 1, path.end()), &item});
  }
  auto build_source = [&]() -> ExecOr {
    auto select = AllColSelect(update.TableName(), schema, true);
    if (ContainsQuery(update.WhereClause())) {
      return LowerDmlWithSubqueries(ctx, *table, update.Alias(),
                                    update.WhereClause(), std::move(select),
                                    true, subq_exec);
    }
    ASSIGN_OR_RETURN(
        Plan, plan,
        OptimizeDmlSource(ctx, update.TableName(), update.WhereClause(),
                          std::move(select), true, nullptr, opt_options));
    return PipelineLowering::LowerToExecutor(plan, ctx, {});
  };
  ASSIGN_OR_RETURN(Executor, source, build_source());
  // Sibling nested UPDATEs read from `baseline` and reject double-edits.
  struct EditState {
    vector<Value> working, baseline;
    vector<bool> touched;
  };
  int64_t modified = 0;
  Row new_row;
  RowPosition pos;
  while (source->Next(&new_row, &pos)) {
    std::unordered_map<size_t, EditState> states;
    for (const ResolvedItem& entry : resolved) {
      const NestedDmlItem& item = *entry.item;
      Value& cell = new_row.values_[entry.offset];
      const bool is_proto = !entry.proto_path.empty();
      Value array_cell;
      Str proto_type;
      if (is_proto) {
        if (cell.IsNull() || cell.type != VT::kVarChar) {
          return InvArg("Cannot execute nested DML on a NULL protocol message");
        }
        proto_type =
            InferProtoTypeName(SV(cell.value.varchar_value), entry.proto_path);
        ASSIGN_OR_RETURN(
            bool, found,
            TryProtoTextGetFieldPath(cell.value.varchar_value, entry.proto_path,
                                     &array_cell));
        if (!found || !array_cell.IsArray()) {
          return InvArg("nested DML target is not a repeated protocol field: " +
                        item.target_path);
        }
      }
      Value& edit = is_proto ? array_cell : cell;
      const char* op = item.kind == NestedDmlItem::Kind::kDelete   ? "DELETE"
                       : item.kind == NestedDmlItem::Kind::kUpdate ? "UPDATE"
                                                                   : "INSERT";
      if (edit.IsNull()) {
        return InvArg(Str("Cannot execute a nested ") + op +
                      " statement on a NULL array value");
      }
      if (!edit.IsArray()) {
        return InvArg(Str("nested ") + op +
                      " requires an ARRAY value in column " + item.target_path);
      }
      const auto& elems = edit.ArrayElements();
      const auto nn =
          rg::find_if(elems, [](const Value& el) { return !el.IsNull(); });
      const VT elem_type = nn != elems.end() ? nn->type : VT::kNull;
      Schema elem_schema("", {Column(CN("", entry.elem_name), elem_type)});
      const Scope outer = MakeScope(&new_row, &schema);
      auto eval_el = [&](const Expr& e, const Value& el) -> StatusOr<Value> {
        if (!e) {
          return Value(true);
        }
        Row r({el});
        return EvalExpr(e, MakeScope(&r, &elem_schema, &outer), ctx);
      };
      auto [sit, inserted] = states.try_emplace(entry.offset);
      EditState& st = sit->second;
      if (inserted) {
        st.working = st.baseline = edit.ArrayElements();
        st.touched.assign(st.working.size(), false);
      }
      int64_t touched = 0;
      switch (item.kind) {
        case NestedDmlItem::Kind::kDelete: {
          vector<Value> kept;
          kept.reserve(st.working.size());
          for (Value& el : st.working) {
            ASSIGN_OR_RETURN(Value, m, eval_el(item.predicate, el));
            if (!m.IsNull() && rd::Truthy(m)) {
              ++touched;
            } else {
              kept.push_back(std::move(el));
            }
          }
          st.working = st.baseline = std::move(kept);
          st.touched.assign(st.working.size(), false);
          break;
        }
        case NestedDmlItem::Kind::kUpdate:
          for (size_t i = 0; i < st.working.size(); ++i) {
            ASSIGN_OR_RETURN(Value, m, eval_el(item.predicate, st.baseline[i]));
            if (m.IsNull() || !rd::Truthy(m)) {
              continue;
            }
            if (i < st.touched.size() && st.touched[i]) {
              return InvArg(
                  "Attempted to modify an array element with multiple nested "
                  "UPDATE statements");
            }
            ++touched;
            if (i < st.touched.size()) {
              st.touched[i] = true;
            }
            ASSIGN_OR_RETURN(Value, v, eval_el(item.set_value, st.baseline[i]));
            st.working[i] = std::move(v);
          }
          break;
        case NestedDmlItem::Kind::kInsert:
          if (item.insert_query) {
            auto produced = subq_exec(ctx, *item.insert_query, &outer);
            if (!produced) {
              return InvArg(produced.GetStatus().GetMessage());
            }
            RETURN_IF_FAIL(produced.MoveValue().ForEachRow([&](const Row& r) {
              if (!r.values_.empty()) {
                st.working.push_back(r.values_.front());
                ++touched;
              }
            }));
          } else {
            for (const auto& vals : item.insert_values) {
              if (vals.empty()) {
                continue;
              }
              ASSIGN_OR_RETURN(Value, v, EvalExpr(vals.front(), outer, ctx));
              st.working.push_back(std::move(v));
              ++touched;
            }
          }
          st.baseline = st.working;
          break;
      }
      if (item.assert_rows_modified >= 0 &&
          touched != item.assert_rows_modified) {
        return InvArg("ASSERT_ROWS_MODIFIED expected " +
                      to_string(item.assert_rows_modified) +
                      " array elements modified, but found " +
                      to_string(touched));
      }
      edit = Value::Array(st.working, edit.ArrayElementSqlType());
      if (is_proto) {
        ASSIGN_OR_RETURN(
            optional<Str>, rewritten,
            TryProtoTextSetField(Str(cell.value.varchar_value),
                                 entry.proto_path, edit, proto_type));
        if (!rewritten) {
          return InvArg(
              "failed to write nested DML update to protocol field: " +
              item.target_path);
        }
        cell = Value(Str(*rewritten));
        continue;
      }
      // Coerce as INSERT does (DATE text, nested COLLATE tags), and let later
      // items of this statement see the coerced elements.
      RETURN_IF_FAIL(
          schema.GetColumn(entry.offset).ValidateAndCoerceValue(&cell));
      st.working = cell.ArrayElements();
      if (item.kind == NestedDmlItem::Kind::kInsert) {
        st.baseline = st.working;
      }
    }
    RETURN_IF_FAIL(UpdateRowOrErr(table, ctx.txn_, pos, new_row));
    ++modified;
  }
  RETURN_IF_FAIL(source->GetStatus());
  RETURN_IF_FAIL(CheckAssertRows(update.HasAssert(),
                                 update.AssertRowsModified(), modified));
  return TagResult("Update Rows", modified);
}
template <typename Entries>
int FindNamedEntry(const Entries& entries, SV name) {
  for (size_t i = 0; i < entries.size(); ++i) {
    if (IdEq(entries[i].first, name)) {
      return static_cast<int>(i);
    }
  }
  return -1;
}
// Unwrap legacy quoted raw JSON objects/arrays before decoding.
Value DecodeStructMember(SV text) {
  const SV t = TrimAsciiWhitespace(text);
  if (t.empty()) {
    return {};
  }
  if (t.size() >= 4 && t.front() == '"' && t.back() == '"') {
    const SV inner = t.substr(1, t.size() - 2);
    if (IsBraced(inner)) {
      return Value(Str(inner));
    }
  }
  Value parsed;
  return JsonTextToValue(t, &parsed) ? parsed : Value(Str(t));
}
optional<vector<int>> FindStructPathOrdinals(const Value& root,
                                             const vector<Str>& segs) {
  vector<int> ordinals;
  ordinals.reserve(segs.size());
  Value cur = root;
  for (const Str& seg : segs) {
    if (cur.IsNull()) {
      return nullopt;
    }
    int idx = -1;
    Value decoded;
    if (cur.type == VT::kStruct) {
      const auto& fields = cur.StructFields();
      idx = FindNamedEntry(fields, seg);
      if (idx >= 0) {
        decoded = fields[static_cast<size_t>(idx)].second;
      }
    } else if (IsJsonObject(cur)) {
      const auto members = SplitJsonBody(cur);
      idx = FindNamedEntry(members, seg);
      if (idx >= 0) {
        decoded = DecodeStructMember(members[static_cast<size_t>(idx)].second);
      }
    }
    if (idx < 0 || decoded.IsNull()) {
      return nullopt;
    }
    ordinals.push_back(idx);
    if (IsNonJsonVarChar(decoded)) {
      ordinals.resize(segs.size(), -1);  // Remaining path is proto TEXT.
      return ordinals;
    }
    cur = std::move(decoded);
  }
  return ordinals;
}
StatusOr<optional<Value>> SetStructPathByOrdinals(const Value& cur,
                                                  const vector<Str>& segs,
                                                  const vector<int>& ordinals,
                                                  size_t depth,
                                                  const Value& new_val) {
  if (cur.IsNull()) {
    return InvArg("Cannot set field of NULL STRUCT");
  }
  auto resolve = [&](const auto& entries) -> int {
    const int idx = ordinals[depth];
    return idx < 0 ? FindNamedEntry(entries, segs[depth])
                   : (static_cast<size_t>(idx) < entries.size() ? idx : -1);
  };
  auto update_nested = [&](const Value& nv) -> StatusOr<optional<Value>> {
    if (!IsNonJsonVarChar(nv)) {
      return SetStructPathByOrdinals(nv, segs, ordinals, depth + 1, new_val);
    }
    vector<Str> ppath(segs.begin() + static_cast<std::ptrdiff_t>(depth + 1),
                      segs.end());
    const SV ptext(nv.value.varchar_value);
    ASSIGN_OR_RETURN(optional<Str>, proto,
                     TryProtoTextSetField(ptext, ppath, new_val,
                                          InferProtoTypeName(ptext, ppath)));
    return proto ? optional<Value>(Value(Str(*proto))) : nullopt;
  };
  if (cur.type == VT::kStruct) {
    auto fields = cur.StructFields();
    const int idx = resolve(fields);
    if (idx < 0) {
      return nullopt;
    }
    Value& target = fields[static_cast<size_t>(idx)].second;
    if (depth + 1 == segs.size()) {
      target = new_val;
    } else {
      ASSIGN_OR_RETURN(optional<Value>, nested, update_nested(target));
      if (nested) {
        target = std::move(*nested);
      }
    }
    return Value::Struct(std::move(fields));
  }
  if (!IsJsonObject(cur)) {
    return InvArg(depth == 0 ? "Cannot set field of non-STRUCT column"
                             : "Cannot set field of NULL STRUCT");
  }
  const auto members = SplitJsonBody(cur);
  const int idx = resolve(members);
  if (idx < 0) {
    return nullopt;
  }
  Str rebuilt = "{";
  for (size_t i = 0; i < members.size(); ++i) {
    if (i > 0) {
      rebuilt += ',';
    }
    json_text::AppendJsonString(rebuilt, members[i].first);
    rebuilt += ':';
    if (!std::cmp_equal(i, idx)) {
      rebuilt += members[i].second;
      continue;
    }
    const Value* to_encode = &new_val;
    optional<Value> nested;
    if (depth + 1 != segs.size()) {
      ASSIGN_OR_RETURN(optional<Value>, nv,
                       update_nested(DecodeStructMember(members[i].second)));
      nested = std::move(nv);
      if (!nested || IsJsonObject(*nested)) {
        rebuilt +=
            nested ? SV(nested->value.varchar_value) : SV(members[i].second);
        continue;
      }
      to_encode = &*nested;
    }
    ASSIGN_OR_RETURN(Str, enc, TryEncodeStructMemberJson(*to_encode));
    rebuilt += enc;
  }
  rebuilt += '}';
  return Value(std::move(rebuilt));
}

// Every DML target is a positioned pipeline input. Locking scans keep
// their original wait policy, including subqueries in predicates and SET.
ExecOr ScanDmlTarget(Txn& ctx, const Table& table, bool lock_rows = false,
                     bool wait = true, optional<slot_t> column = {}) {
  auto scan = make_shared<FullScanPlan>(
      table, TableStatistics(table.GetSchema()),
      std::numeric_limits<size_t>::max(), lock_rows, wait);
  if (column) scan = make_shared<FullScanPlan>(*scan, vector<slot_t>{*column});
  return PipelineLowering::LowerToExecutor(scan, ctx, {});
}

ExecOr ExecuteStructFieldUpdate(Txn& ctx, const UpdateStatement& update,
                                Table* table) {
  const Schema& schema = table->GetSchema();
  const Str& tname = update.TableName();
  const Str& alias = update.Alias();
  struct FieldTarget {
    size_t offset;
    vector<Str> segs;
    Expr value;
    vector<int> ordinals;
  };
  vector<FieldTarget> targets;
  targets.reserve(update.SetClause().size());
  optional<Str> first_plain;
  for (const auto& [target, expr] : update.SetClause()) {
    const int base = (!target.schema.empty() && !target.name.empty())
                         ? FindCol(schema, target.schema)
                         : -1;
    if (base >= 0) {
      targets.push_back(
          {static_cast<size_t>(base), SplitDotted(target.name), expr, {}});
      continue;
    }
    const int off = target.name.empty() ? -1 : FindCol(schema, target.name);
    if (off < 0) {
      return InvArg("UPDATE SET target not found: " + target.ToString());
    }
    if (!first_plain) {
      first_plain =
          CN(tname, schema.GetColumn(static_cast<size_t>(off)).Name().name)
              .ToString();
    }
  }
  if (first_plain) {
    return InvArg("UPDATE SET target not found: " + *first_plain);
  }
  auto map_expr = [&](const Expr& root) {
    return MapColExpr(root, [&](const Expr& e, const CN& orig) {
      CN n = orig;
      if (!n.schema.empty() &&
          ((!alias.empty() && IdEq(n.schema, alias)) ||
           (IdEq(n.schema, tname) && FindCol(schema, n.name) < 0 &&
            n.name.find('.') != kNpos))) {
        n = SplitAtFirstDot(n.name);
      }
      if (!n.schema.empty() && !IdEq(n.schema, tname) && !n.name.empty() &&
          n.name != "*") {
        const size_t dot = n.schema.find('.');
        const SV head = SV(n.schema).substr(0, dot);
        if (const int base = FindCol(schema, head); base >= 0) {
          Expr cur = ColumnValueExp(CN(
              tname, schema.GetColumn(static_cast<size_t>(base)).Name().name));
          for (SV p : {dot != kNpos ? SV(n.schema).substr(dot + 1) : SV{},
                       SV(n.name)}) {
            for (const Str& part : SplitDotted(p)) {
              if (!part.empty()) {
                cur = GetFieldSafe(std::move(cur), part);
              }
            }
          }
          return cur;
        }
      }
      return (n.schema != orig.schema || n.name != orig.name)
                 ? ColumnValueExp(n)
                 : e;
    });
  };
  const Expr where = map_expr(update.WhereClause());
  for (auto& t : targets) {
    t.value = map_expr(t.value);
  }
  vector<pair<Row, RowPosition>> pending;
  ASSIGN_OR_RETURN(Executor, src, ScanDmlTarget(ctx, *table));
  DataChunk targets_batch;
  while (src->NextBatch(&targets_batch)) {
    for (size_t i = 0; i < targets_batch.Size(); ++i) {
      Row row = targets_batch.RowAt(i);
      ASSIGN_OR_RETURN(bool, ok,
                       EvalCond(where, MakeScope(&row, &schema), ctx));
      if (ok) {
        pending.emplace_back(std::move(row), targets_batch.PositionAt(i));
      }
    }
  }
  RETURN_IF_FAIL(src->GetStatus());
  // Resolve fallback ordinals from any matched row with explicit field names.
  for (auto& t : targets) {
    t.ordinals.assign(t.segs.size(), -1);
    for (const auto& [cand, pos] : pending) {
      if (auto found = FindStructPathOrdinals(cand.values_[t.offset], t.segs)) {
        t.ordinals = std::move(*found);
        break;
      }
    }
  }
  int64_t modified = 0;
  for (auto& [unused_row, row_pos] : pending) {
    ASSIGN_OR_RETURN(Row, new_row,
                     table->Read(ctx.txn_, row_pos, /*resolve_head=*/true));
    for (const auto& t : targets) {
      Value& cell = new_row.values_[t.offset];
      const bool is_vc = !cell.IsNull() && cell.type == VT::kVarChar;
      const bool is_json =
          is_vc && SV(cell.value.varchar_value).starts_with('{');
      const bool is_struct =
          !cell.IsNull() && (cell.type == VT::kStruct || is_json);
      const SV payload = is_vc && !is_json ? SV(cell.value.varchar_value) : "";
      const Str ptype = (is_struct || (!cell.IsNull() && !is_vc))
                            ? Str()
                            : InferProtoTypeName(payload, t.segs);
      const bool is_proto = !ptype.empty();
      if (cell.IsNull()) {
        return InvArg(is_proto ? "Cannot set field of NULL `" + ptype + "`"
                               : "Cannot set field of NULL STRUCT");
      }
      ASSIGN_OR_RETURN(Value, assigned,
                       EvalExpr(t.value, MakeScope(&new_row, &schema), ctx));
      if (is_proto) {
        RETURN_IF_FAIL(TryValidateEnumFieldValue(
            ptype, t.segs.empty() ? Str() : t.segs.back(), assigned));
        ASSIGN_OR_RETURN(
            optional<Str>, rw,
            TryProtoTextSetField(payload, t.segs, assigned, ptype));
        if (rw) {
          auto norm = NormalizeProtoText(*rw);
          cell = Value(std::move(norm ? *norm : *rw));
        }
        continue;
      }
      const auto own = FindStructPathOrdinals(cell, t.segs);
      ASSIGN_OR_RETURN(optional<Value>, rw,
                       SetStructPathByOrdinals(
                           cell, t.segs, own ? *own : t.ordinals, 0, assigned));
      if (rw) {
        cell = std::move(*rw);
        // Coerce the field as INSERT does, including its declared COLLATE.
        RETURN_IF_FAIL(
            schema.GetColumn(t.offset).ValidateAndCoerceValue(&cell));
      }
    }
    RETURN_IF_FAIL(UpdateRowOrErr(table, ctx.txn_, row_pos, new_row));
    ++modified;
  }
  RETURN_IF_FAIL(CheckAssertRows(update.HasAssert(),
                                 update.AssertRowsModified(), modified));
  return TagResult("Update Rows", modified);
}
ExecOr BuildDmlSource(Txn& ctx, const Database* db, const TablePtr& table,
                      const Str& tname, const Str& alias, Expr where,
                      vector<NE> select, bool wait,
                      const PipelineContext::SubqueryExecuteFn& subquery,
                      bool force_subquery, bool cache_ok, const Str& fp,
                      uint64_t epoch, const vector<Value>& params,
                      CompiledPlan::Kind kind, CompiledPlanPtr* cached,
                      Str* err, const OptimizerOptions& opt_options,
                      feedback::CeFeedbackCache* ce_feedback) {
  if (force_subquery) {
    return LowerDmlWithSubqueries(ctx, *table, alias, std::move(where),
                                  std::move(select), wait, subquery);
  }
  if (select.empty()) {
    select = AllColSelect(tname, table->GetSchema());
  }
  // Snapshot per-table TableStatsEpoch before planning so ANALYZE on the
  // target (or a decorrelated subquery table) invalidates cached DML plans.
  vector<pair<Str, uint64_t>> fill_stats_epochs;
  auto record_stats_epoch = [&](SV name) {
    if (db == nullptr || name.empty()) {
      return;
    }
    Str lower = AsciiToLower(name);
    if (rg::none_of(fill_stats_epochs,
                    [&](const auto& kv) { return kv.first == lower; })) {
      fill_stats_epochs.emplace_back(lower, db->TableStatsEpoch(lower));
    }
  };
  const bool where_has_subq = ContainsQuery(where);
  auto has_stats_epoch = [&](SV name) {
    const Str lower = AsciiToLower(name);
    return rg::any_of(fill_stats_epochs,
                      [&](const auto& kv) { return kv.first == lower; });
  };
  const bool sync_fb = ce_feedback != nullptr && db != nullptr &&
                       !ctx.HasUncommittedStatsUpdate();
  if ((cache_ok || sync_fb) && db != nullptr) {
    record_stats_epoch(table ? SV(table->GetSchema().Name()) : SV(tname));
    record_stats_epoch(tname);
    if (where_has_subq) {
      std::unordered_map<Str, size_t> subq_tables;
      select_rewrite_detail::VisitExpressionQueryNodes(
          where, [&](const SelectStatement* q) {
            if (q != nullptr) {
              rd::CountStatementTables(*q, &subq_tables);
            }
          });
      for (const auto& [st_name, _] : subq_tables) {
        if (auto st_tbl = ctx.GetTable(st_name);
            st_tbl.HasValue() && st_tbl.Value() != nullptr) {
          record_stats_epoch(st_tbl.Value()->GetSchema().Name());
          record_stats_epoch(st_name);
        }
      }
      if (cache_ok) {
        for (const auto& [k, v] : ctx.tables_) {
          record_stats_epoch(v ? SV(v->GetSchema().Name()) : SV(k));
        }
      }
    }
    if (sync_fb) {
      for (const auto& [tbl, ep] : fill_stats_epochs) {
        (void)ce_feedback->SyncTableStatsEpoch(tbl, ep);
      }
    }
  }
  // DmlWhereNeedsSubqueryExecutor only predicts whether the optimizer
  // decorrelates every subquery; keep the inputs so a wrong guess can rebuild
  // the source (uncached) with the subquery executor attached.
  const Expr orig_where = where_has_subq ? where : Expr{};
  const vector<NE> orig_select = where_has_subq ? select : vector<NE>{};
  ASSIGN_OR_RETURN(
      Plan, plan,
      OptimizeDmlSource(ctx, tname, std::move(where), std::move(select), wait,
                        err, opt_options));
  if (where_has_subq && PlanKeepsSubquery(plan, ctx, subquery)) {
    return LowerDmlWithSubqueries(ctx, *table, alias, orig_where, orig_select,
                                  wait, subquery);
  }
  if (cache_ok && !plan->SearchIncomplete() && !plan->OrderIsMeasured() &&
      !plan->DependsOnClusteredOrder() && !plan->DependsOnSnapshotProof()) {
    auto slots = fp.empty() ? vector<Expr>{} : InstallPlanSlots(plan, params);
    // Refuse to cache if planning resolved a subquery table whose stats epoch
    // was not already snapshotted before OptimizeDmlSource (closes the
    // concurrent-ANALYZE window).
    const bool subq_epochs_complete =
        !where_has_subq || rg::all_of(ctx.tables_, [&](const auto& kv) {
          const SV nm =
              kv.second ? SV(kv.second->GetSchema().Name()) : SV(kv.first);
          return has_stats_epoch(nm);
        });
    if (db->SchemaEpoch() == epoch && subq_epochs_complete) {
      rg::sort(fill_stats_epochs,
               [](const auto& a, const auto& b) { return a.first < b.first; });
      *cached = RememberSpecializedPlan(fp, epoch, params, kind, plan, table,
                                        db, ctx, std::move(slots),
                                        std::move(fill_stats_epochs));
    }
  }
  return PipelineLowering::LowerToExecutor(plan, ctx, {});
}
template <typename A, typename B>
struct PairHash {
  size_t operator()(const pair<A, B>& k) const noexcept {
    return std::hash<A>{}(k.first) ^
           (std::hash<B>{}(k.second) * 0x9e3779b97f4a7c15ULL);
  }
};
struct UndoHookRegistry {
  using TxnKey = pair<uint64_t, txn_id_t>;
  using EntryKey = pair<uint64_t, Str>;
  using EntryMap =
      std::unordered_map<EntryKey, std::weak_ptr<TransactionFinishHook>,
                         PairHash<uint64_t, Str>>;
  std::mutex mu;
  std::unordered_map<TxnKey, EntryMap, PairHash<uint64_t, txn_id_t>> by_txn;
};
template <bool kView>
UndoHookRegistry& SharedUndoHooks() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): avoid teardown-order race.
  static auto* r = new UndoHookRegistry();
  return *r;
}
template <typename Fn>
class TxnUndoHook final : public TransactionFinishHook {
 public:
  TxnUndoHook(UndoHookRegistry& reg, Database* db, UndoHookRegistry::TxnKey tk,
              UndoHookRegistry::EntryKey ek, Fn on_abort)
      : reg_(reg),
        db_(db),
        db_alive_(db != nullptr ? db->AliveToken()
                                : std::weak_ptr<const uint8_t>{}),
        tk_(std::move(tk)),
        ek_(std::move(ek)),
        on_abort_(std::move(on_abort)) {}
  void OnTransactionFinished(TransactionStatus status) noexcept override {
    try {
      if (status == TransactionStatus::kAborted) {
        on_abort_();
        if (db_ != nullptr && !db_alive_.expired()) {
          db_->BumpSchemaEpoch();
        }
      }
    } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
    }
    try {
      std::scoped_lock lk(reg_.mu);
      if (auto tit = reg_.by_txn.find(tk_); tit != reg_.by_txn.end()) {
        if (auto kit = tit->second.find(ek_); kit != tit->second.end()) {
          if (auto p = kit->second.lock(); !p || p.get() == this) {
            tit->second.erase(kit);
          }
        }
        if (tit->second.empty()) {
          reg_.by_txn.erase(tit);
        }
      }
    } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
    }
  }

 private:
  UndoHookRegistry& reg_;
  Database* db_;
  std::weak_ptr<const uint8_t> db_alive_;
  UndoHookRegistry::TxnKey tk_;
  UndoHookRegistry::EntryKey ek_;
  Fn on_abort_;
};
template <typename Fn>
void RegisterTxnUndoHook(UndoHookRegistry& reg, Database* db, Transaction& txn,
                         uint64_t db_id, uint64_t scope, const Str& key,
                         Fn on_abort) {
  const UndoHookRegistry::TxnKey tk{db_id, txn.ID()};
  const UndoHookRegistry::EntryKey ek{scope, key};
  std::shared_ptr<TransactionFinishHook> hook;
  {
    std::scoped_lock lk(reg.mu);
    auto& per_txn = reg.by_txn[tk];
    if (auto it = per_txn.find(ek); it != per_txn.end()) {
      if (!it->second.expired()) {
        return;  // Keep first pre-image in txn.
      }
      per_txn.erase(it);
    }
    hook = make_shared<TxnUndoHook<Fn>>(reg, db, tk, ek, std::move(on_abort));
    per_txn.emplace(ek, hook);
    if (reg.by_txn.size() >= 64) {
      std::erase_if(reg.by_txn, [](auto& e) {
        std::erase_if(e.second,
                      [](const auto& kv) { return kv.second.expired(); });
        return e.second.empty();
      });
    }
  }
  txn.AddFinishHook(std::move(hook));
}
void RegisterTempTableTxnUndo(Database* db, Transaction& txn, uint64_t db_id,
                              const Str& lowered, optional<Str> prev) {
  const uint64_t scope = TempTableSessionScope();
  auto zero = scope == 0 ? CaptureZeroScopeTempRegistry() : nullptr;
  RegisterTxnUndoHook(SharedUndoHooks<false>(), db, txn, db_id, scope, lowered,
                      [scope, zero = std::move(zero), db_id, key = lowered,
                       orig = std::move(prev)] {
                        if (scope == 0 && orig) {
                          SetZeroScopeTempTable(zero, db_id, key, *orig);
                        } else if (scope == 0) {
                          EraseZeroScopeTempTable(zero, db_id, key);
                        } else if (orig) {
                          SetSessionTempTable(scope, db_id, key, *orig);
                        } else {
                          EraseSessionTempTable(scope, db_id, key);
                        }
                      });
}
void RegisterTempViewTxnUndo(Database* db, Transaction& txn, const Str& lowered,
                             optional<StoredViewDefinition> prev) {
  const uint64_t db_id = db != nullptr ? db->CatalogInstanceId() : 0;
  const uint64_t scope = UdfSessionScope();
  RegisterTxnUndoHook(
      SharedUndoHooks<true>(), db, txn, db_id, scope, lowered,
      [scope, key = lowered, orig = std::move(prev)] {
        const uint64_t saved = UdfSessionScope();
        SetUdfSessionScope(scope);
        const ScopeExit restore([saved] { SetUdfSessionScope(saved); });
        if (orig) {
          ViewRegistry()[key] = *orig;
        } else if (FindViewRegistry() != nullptr) {
          ViewRegistry().erase(key);
          EraseViewRegistryIfEmpty();
        }
      });
}
bool HasTempView(const Str& lowered) {
  const auto* views = FindViewRegistry();
  if (views == nullptr) {
    return false;
  }
  const auto it = views->find(lowered);
  return it != views->end() && it->second.is_temp;
}
Status CheckNotReservedTempName(SV lowered, Str* err) {
  return !IsTempTablePhysicalName(lowered)
             ? kOk
             : FailInv(err, "table name prefix " +
                                Str(kTempTablePhysicalPrefix) +
                                " is reserved for internal temporary tables");
}
Status ViewRefConflict(SV action, SV display, SV view, Str* err) {
  return Fail(err, SC::kConflicts,
              "cannot " + Str(action) + " " + Str(display) + " because view " +
                  Str(view) + " references it");
}
Status CheckTempViewsNoRef(SV action, SV display, SV lowered_table, Str* err) {
  if (const auto* views = FindViewRegistry()) {
    for (const auto& [vname, def] : *views) {
      if (def.is_temp && def.query != nullptr &&
          av::AstReferencesTable(*def.query, lowered_table)) {
        return ViewRefConflict(action, display, vname, err);
      }
    }
  }
  return kOk;
}
Status CheckNoDependentViewsForDrop(Database& db, Txn& ctx, SV kind, SV display,
                                    SV canonical_lower, Str* err) {
  const Str action = "drop " + Str(kind);
  RETURN_IF_FAIL(CheckTempViewsNoRef(action, display, canonical_lower, err));
  ASSIGN_OR_RETURN(vector<Str>, names, db.ListViewDefinitions(ctx));
  for (const Str& vname : names) {
    const auto def = db.GetViewDefinition(ctx, vname);
    if (def.GetStatus() == SC::kNotExists) {
      continue;
    }
    if (!def) {
      return def.GetStatus();
    }
    const auto parsed = GoogleSqlFrontend::Parse(def.Value());
    if (!parsed.ok) {
      return Fail(
          err, SC::kRuntimeError,
          "cannot verify view dependencies for " + vname + ": " + parsed.error);
    }
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast || ast.Value() == nullptr) {
      return Fail(err, ast ? SC::kCorrupt : ast.GetStatus().GetCode(),
                  "cannot parse AST for view " + vname + ": " +
                      (ast ? Str("empty AST") : ast.GetStatus().GetMessage()));
    }
    if (const auto* q = ast.Value()->Child("Query");
        q != nullptr && av::AstReferencesTable(*q, canonical_lower)) {
      return ViewRefConflict(action, display, vname, err);
    }
  }
  return kOk;
}
Status DropTempTable(Database* db, Txn& ctx, uint64_t db_id, const Str& logical,
                     const Str& lowered, const Str& phys, bool unreg_proto) {
  RETURN_IF_FAIL(db->DropTable(ctx, phys));
  if (unreg_proto) {
    UnregisterProtoValueTable(db_id, phys);
  }
  RegisterTempTableTxnUndo(db, ctx.txn_, db_id, lowered, phys);
  EraseSessionTempTable(db_id, lowered);
  ctx.EraseCachedRelation(logical);
  ctx.EraseCachedRelation(phys);
  return kOk;
}
Status DropPersistentTable(Database* db, Txn& ctx, uint64_t db_id,
                           const Str& name, bool unreg_proto) {
  RETURN_IF_FAIL(db->DropTable(ctx, name));
  if (unreg_proto) {
    UnregisterProtoValueTable(db_id, name);
  }
  RETURN_IF_FAIL(db->DeleteMaterializedViewDefinition(ctx, name));
  ctx.EraseCachedRelation(name);
  return kOk;
}
bool CatalogRelationExists(Database& db, Txn& ctx, const Str& name) {
  return db.GetTable(ctx, name).HasValue() ||
         db.GetViewDefinition(ctx, name).HasValue() ||
         db.GetMaterializedViewDefinition(ctx, name).HasValue();
}
bool TableHasIndex(const Table& tbl, SV lowered) {
  auto any = [&](size_t n, auto name_at) {
    for (size_t i = 0; i < n; ++i) {
      if (Low(name_at(i)) == lowered) {
        return true;
      }
    }
    return false;
  };
  return any(tbl.IndexCount(),
             [&](size_t i) { return tbl.GetIndex(i).sc_.name_; }) ||
         any(tbl.SearchIndexCount(),
             [&](size_t i) { return tbl.GetSearchIndex(i).sc_.name_; }) ||
         any(tbl.VectorIndexCount(),
             [&](size_t i) { return tbl.GetVectorIndex(i).sc.name_; });
}
// Gives the STRUCT parts of `part` the field names `v` spells (engine type
// names upper-case them or leave them out).
void NameFieldsLike(Column* part, const Value& v) {
  if (v.IsNull() || !part->HasNestedType()) {
    return;
  }
  vector<Column> kids = part->NestedColumns();
  if (part->Type() == VT::kArray && v.IsArray()) {
    for (const Value& e : v.ArrayElements()) {
      if (!e.IsNull()) {
        NameFieldsLike(&kids[0], e);
        break;
      }
    }
  } else if (part->Type() == VT::kStruct && v.IsStruct() &&
             v.StructFields().size() == kids.size()) {
    for (size_t i = 0; i < kids.size(); ++i) {
      kids[i].Name().name = v.StructFields()[i].first;
      NameFieldsLike(&kids[i], v.StructFields()[i].second);
    }
  } else {
    return;
  }
  (void)part->SetNestedColumns(std::move(kids));  // same shape: cannot fail
}

// Type and collation observed at each position of a derived column. NULLs and
// empty arrays say nothing.
struct ObservedShape {
  VT type{VT::kNull};
  uint8_t tag{};  // Value::Collation(): collation, or UINT64/BOOL/JSON marker.
  Str name, element;
  // Array values disagree on `element`. NULLs name it by default, so the parts
  // may still agree.
  bool element_conflict{};
  bool type_conflict{}, mixed_collation{};
  vector<ObservedShape> parts;

  void Observe(const Value& v) {  // NOLINT(misc-no-recursion)
    if (v.IsNull() || (v.IsArray() && v.ArrayElements().empty())) return;
    const uint8_t seen = v.IsArray() || v.IsStruct() ? 0 : v.Collation();
    if (type == VT::kNull) {
      type = v.type;
      tag = seen;
      if (v.IsArray()) {
        element = v.ArrayElementSqlType();
        parts.resize(1);
      } else if (v.IsStruct()) {
        for (const auto& [field, _] : v.StructFields()) {
          parts.emplace_back().name = field;
        }
      }
    }
    if (type != v.type || v.IsJson() != (type == VT::kVarChar && tag == 5)) {
      type_conflict = true;
      return;
    }
    if (tag != seen)
      (type == VT::kVarChar ? mixed_collation : type_conflict) = true;
    if (v.IsArray()) {
      element_conflict |= element != v.ArrayElementSqlType();
      for (const Value& e : v.ArrayElements()) {
        // Elements share one type, so one scalar speaks for all of them unless
        // it can carry a collation.
        parts[0].Observe(e);
        if (!In(parts[0].type, VT::kNull, VT::kVarChar, VT::kStruct)) break;
      }
    } else if (v.IsStruct()) {
      const auto& fields = v.StructFields();
      type_conflict |= fields.size() != parts.size();
      for (size_t i = 0; i < std::min(fields.size(), parts.size()); ++i) {
        parts[i].Observe(fields[i].second);
      }
    }
  }
  [[nodiscard]] bool Mixed() const {  // NOLINT(misc-no-recursion)
    return mixed_collation ||
           rg::any_of(parts, [](const auto& p) { return p.Mixed(); });
  }
  [[nodiscard]] bool Collated() const {  // NOLINT(misc-no-recursion)
    return mixed_collation ||
           (type == VT::kVarChar && In(tag, uint8_t{1}, uint8_t{2})) ||
           rg::any_of(parts, [](const auto& p) { return p.Collated(); });
  }
  // Declares the observed collations wherever `part` has none of its own.
  Status Declare(Column* part) const {  // NOLINT(misc-no-recursion)
    if (part->Type() == VT::kVarChar && type == VT::kVarChar && tag != 5 &&
        part->GetCollation() == 0 && !mixed_collation) {
      part->SetCollation(tag);
    }
    if (!part->HasNestedType() || type != part->Type()) return kOk;
    vector<Column> kids = part->NestedColumns();
    for (size_t i = 0; i < std::min(kids.size(), parts.size()); ++i) {
      RETURN_IF_FAIL(parts[i].Declare(&kids[i]));
    }
    return part->SetNestedColumns(std::move(kids));
  }
  // The declared type every observed value conforms to, or nullopt when a
  // position is untyped (all NULL), inconsistent, or not a declarable part.
  [[nodiscard]] optional<Column> ToColumn()
      const {  // NOLINT(misc-no-recursion)
    if (type == VT::kNull || type_conflict || element_conflict ||
        mixed_collation || (tag == 5 && In(type, VT::kVarChar, VT::kBytes))) {
      return nullopt;
    }
    if (type == VT::kArray) {
      auto array = Column::OfRuntimeSqlTypeName("ARRAY<" + element + ">");
      if (!array || parts[0].Mixed() || Declare(&*array) != kOk) return nullopt;
      array->Name() = CN("", name);
      return array;
    }
    Column out(CN("", name), type);
    if (type == VT::kInt64) {
      out.SetUnsigned(tag == 3);
      out.SetBool(tag == 4);
    }
    out.SetCollation(tag);
    if (type == VT::kStruct) {
      vector<Column> kids;
      for (const ObservedShape& p : parts) {
        auto kid = p.ToColumn();
        if (!kid) return nullopt;
        kids.push_back(std::move(*kid));
      }
      if (out.SetNestedColumns(std::move(kids)) != kOk) return nullopt;
    }
    return out;
  }
};

// O(columns) facts for CTAS and materialized views. Keep field names from
// the first populated array, never the array's elements or a sample row.
struct DerivedColumnFacts {
  VT first_nn{VT::kNull};
  bool saw_num{}, saw_dbl{}, any_u{}, any_s{}, any_u_high{}, any_neg{};
  bool populated{}, incompatible{};
  optional<Str> element;
  optional<Column> array_type;
  ObservedShape shape;

  void Observe(const Value& v) {
    if (v.IsNull()) return;
    if (v.type == VT::kInt64) {
      if (v.IsUnsigned()) {
        any_u = true;
        any_u_high |=
            static_cast<uint64_t>(v.value.int_value) >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
      } else {
        any_s = true;
        any_neg |= v.value.int_value < 0;
      }
    }
    if (first_nn == VT::kNull) first_nn = v.type;
    saw_num |= v.type == VT::kNumeric;
    saw_dbl |= v.type == VT::kDouble;
    shape.Observe(v);
    if (!v.IsArray() || incompatible) return;
    // Empty literals can advertise a default type. Prefer the first
    // non-empty array and require all later non-empty arrays to agree.
    const bool filled = !v.ArrayElements().empty();
    if (!filled && element) return;
    if (populated) {
      incompatible = *element != v.ArrayElementSqlType();
      if (incompatible) array_type.reset();
      return;
    }
    populated = filled;
    element = v.ArrayElementSqlType();
    array_type = Column::OfRuntimeSqlTypeName("ARRAY<" + *element + ">");
    if (filled && array_type) NameFieldsLike(&*array_type, v);
  }
};

struct DerivedTableInput {
  Schema schema;
  vector<DerivedColumnFacts> facts;
  Executor source;
  int64_t rows{};

  Status Stage(Txn& ctx, const SelectStatement& query,
               const PipelineContext::SubqueryExecuteFn& inputs, bool infer,
               Str* err) {
    auto staged = StageInputAsDataChunk(
        inputs, ctx, query,
        [&](DataChunk& batch) -> Status {
          if (!infer) return kOk;
          if (facts.empty()) facts.resize(schema.ColumnCount());
          for (size_t c = 0; c < std::min(facts.size(), batch.ColumnCount());
               ++c) {
            const auto& col = batch.ColumnAt(c);
            for (size_t r = 0; r < batch.Size(); ++r)
              facts[c].Observe(col.ValueAt(batch.MapRowIndex(r)));
          }
          return kOk;
        },
        &schema);
    if (!staged) return MaterializeFailure(staged.GetStatus(), err);
    source = staged.MoveValue();
    if (infer && facts.empty()) facts.resize(schema.ColumnCount());
    return kOk;
  }

  Status InsertInto(Table& table, Transaction& txn, bool skip_null, Str* err) {
    const Schema& sc = table.GetSchema();
    ASSIGN_OR_RETURN(vector<CheckConstraintCheck>, checks,
                     DecodeTableCheckConstraints(table));
    DataChunk batch;
    while (source->NextBatch(&batch)) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        if ((r & 255U) == 0) RETURN_IF_FAIL(txn.CheckStatementTimeout());
        Row row = batch.RowAt(r);
        for (size_t i = 0; i < row.Count() && i < sc.ColumnCount(); ++i) {
          const Column& col = sc.GetColumn(i);
          if (skip_null && (row[i].IsNull() || col.Type() == VT::kNull))
            continue;
          if (Status st = CoerceColValue(col, &row[i], false, err); st != kOk)
            return st;
        }
        if (!checks.empty()) {
          RETURN_IF_FAIL(EvaluateCheckConstraints(checks, row, sc, sc.Name()));
        }
        RETURN_IF_FAIL(table.Insert(txn, row).GetStatus());
        ++rows;
      }
    }
    return source->GetStatus();
  }
};

StatusOr<vector<Column>> InferDerivedColumns(
    const DerivedTableInput& input, bool first_col_pk, Str* err,
    const SelectStatement* query = nullptr) {
  const auto& src_schema = input.schema;
  vector<Column> cols;
  cols.reserve(src_schema.ColumnCount());
  std::unordered_set<Str> seen;
  for (size_t i = 0; i < src_schema.ColumnCount(); ++i) {
    const Column& src = src_schema.GetColumn(i);
    Str name = src.Name().name;
    if (name.empty() || name == "*") {
      name = "col_" + to_string(i);
    }
    if (!seen.insert(Low(name)).second) {
      return FailInv(err, "duplicate column name: " + name);
    }
    const auto& fact = input.facts[i];
    const VT first_nn = fact.first_nn;
    VT vt = src.Type();
    if (vt == VT::kNull) {
      vt = first_nn == VT::kNull ? VT::kVarChar : first_nn;
    } else if (vt == VT::kDouble && fact.saw_num && !fact.saw_dbl) {
      vt = VT::kNumeric;
    }
    if ((vt == VT::kInt64 || vt == VT::kNumeric) && fact.saw_dbl) {
      vt = VT::kDouble;
    } else if (vt == VT::kInt64 && fact.saw_num) {
      vt = VT::kNumeric;
    }
    if (vt == VT::kVarChar) {
      if (first_nn == VT::kStruct) {
        vt = VT::kStruct;
      } else if (first_nn == VT::kNull && query != nullptr &&
                 !query->AsStruct() && i < query->SelectList().size()) {
        const Expr& item_expr = query->SelectList()[i].expression;
        if (item_expr &&
            ((item_expr->Type() == TT::kConstantValue &&
              item_expr->AsConstantValue().GetValue().type == VT::kStruct) ||
             (item_expr->Type() == TT::kFunctionCallExp &&
              item_expr->AsFunctionCallExpression().FuncName() ==
                  "__struct_json__"))) {
          vt = VT::kStruct;
        }
      }
    }
    Column& dst = cols.emplace_back(
        CN("", name), vt,
        Constraint(first_col_pk && i == 0 ? Constraint::kPrimaryKey
                                          : Constraint::kNothing));
    dst.SetIntegerBits(src.IntegerBits());
    dst.SetUnsigned(
        src.IsUnsigned() ||
        (fact.any_u && (!fact.any_s || (fact.any_u_high && !fact.any_neg))));
    dst.SetDeclaredNumericKind(src.GetDeclaredNumericKind());
    dst.SetNumericParameters(src.NumericPrecision(), src.NumericScale());
    if (vt == VT::kVarChar) {
      dst.SetCollation(src.GetCollation());
      // An untyped expression still yields tagged strings.
      RETURN_IF_FAIL(fact.shape.Declare(&dst));
    }
    dst.SetBool(src.IsBool());
    dst.SetMaxLength(src.MaxLength());
    if (src.IsVector()) {
      dst.SetVectorDimension(src.VectorDimension());
    }
    if (!In(vt, VT::kArray, VT::kStruct) || fact.shape.Mixed()) {
      continue;  // Mixed collations leave the parts undeclared.
    }
    if (src.HasNestedType() && vt == src.Type()) {
      RETURN_IF_FAIL(dst.SetNestedColumns(src.NestedColumns()));
    } else if (vt == VT::kArray && fact.array_type) {
      RETURN_IF_FAIL(dst.SetNestedColumns(fact.array_type->NestedColumns()));
    } else if (vt == VT::kStruct && fact.shape.Collated()) {
      if (const auto typed = fact.shape.ToColumn()) {
        RETURN_IF_FAIL(dst.SetNestedColumns(typed->NestedColumns()));
      }
    }
    RETURN_IF_FAIL(fact.shape.Declare(&dst));
  }
  return cols;
}
Status CheckMergeWhenClauses(const vector<MergeWhenClause>& clauses,
                             const MergeWhenClause** ins_out,
                             const MergeWhenClause** src_out,
                             Str* err = nullptr) {
  using MT = MergeWhenClause::MatchType;
  const MergeWhenClause *ins = nullptr, *by_src = nullptr;
  for (const MergeWhenClause& c : clauses) {
    const bool is_tgt = c.match_type == MT::kNotMatchedByTarget;
    if (!is_tgt && c.match_type != MT::kNotMatchedBySource) {
      continue;
    }
    const MergeWhenClause*& slot = is_tgt ? ins : by_src;
    if (slot != nullptr) {
      Str msg = Str("MERGE allows at most one WHEN NOT MATCHED ") +
                (is_tgt ? "[BY TARGET]" : "BY SOURCE") + " clause";
      return err != nullptr ? FailInvCode(err, std::move(msg))
                            : InvArg(std::move(msg));
    }
    slot = &c;
  }
  if (ins_out != nullptr) {
    *ins_out = ins;
  }
  if (src_out != nullptr) {
    *src_out = by_src;
  }
  return kOk;
}
Expr BindDmlAliasExpr(const Schema& schema, const Str& tname, const Str& alias,
                      Expr expr) {
  const bool single_vt = schema.ColumnCount() == 1 &&
                         !IdEq(schema.GetColumn(0).Name().name, alias);
  if (!alias.empty() && single_vt) {
    return BindVtAlias(expr, tname, alias,
                       CN(tname, schema.GetColumn(0).Name().name));
  }
  if (!alias.empty() && schema.ColumnCount() > 1) {
    return BindAliasQual(expr, alias);
  }
  return expr;
}

// CanDecorrelateWhereClause checks only coarse ValueType and misses
// TryDecorrelate rejections (unsigned/bool/vector/collation or nested
// STRUCT/ARRAY mismatches); retain SubqueryExecuteFn whenever physical join
// types do not match so UPDATE/DELETE never drop it.
bool DmlWhereNeedsSubqueryExecutor(Txn& ctx, const Str& tname,
                                   const Schema& schema,
                                   const Expr& dec_where) {
  if (!ContainsQuery(dec_where)) {
    return false;
  }
  if (!CanDecorrelateWhereClause(dec_where, {tname}, &ctx)) {
    return true;
  }
  auto split_and = [](auto&& self, const Expr& e, vector<Expr>* out) -> void {
    if (!e) return;
    if (e->Type() == TT::kBinaryExp &&
        e->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
      self(self, e->AsBinaryExpression().Left(), out);
      self(self, e->AsBinaryExpression().Right(), out);
      return;
    }
    out->push_back(e);
  };
  auto resolve_on_schema = [](const Schema& sc, const CN& cn) -> const Column* {
    const int off = sc.Offset(CN("", cn.name));
    return off >= 0 ? &sc.GetColumn(static_cast<size_t>(off)) : nullptr;
  };
  vector<Expr> top_conjs;
  split_and(split_and, dec_where, &top_conjs);
  for (const Expr& raw : top_conjs) {
    Expr c = raw;
    while (c && c->Type() == TT::kUnaryExp &&
           c->AsUnaryExpression().Op() == UnaryOperation::kNot) {
      c = c->AsUnaryExpression().Child();
    }
    if (!c || c->Type() != TT::kQueryExp) continue;
    const QueryExpression& qe = c->AsQueryExpression();
    const SelectStatement* sub = qe.Query().get();
    if (sub == nullptr) {
      return true;
    }
    vector<pair<Str, TablePtr>> inner_tbls;
    inner_tbls.reserve(sub->Sources().size());
    for (const SelectSource& isrc : sub->Sources()) {
      auto tbl = ctx.GetTable(isrc.table);
      if (!tbl.HasValue() || !tbl.Value()) {
        return true;
      }
      const Str rel = isrc.alias.empty() ? isrc.table : isrc.alias;
      inner_tbls.emplace_back(rel, tbl.MoveValue());
    }
    auto is_inner_rel = [&](SV rel) {
      return rg::any_of(inner_tbls,
                        [&](const auto& p) { return IdEq(p.first, rel); });
    };
    auto resolve_outer = [&](const CN& cn) -> const Column* {
      if (!cn.schema.empty()) {
        if (is_inner_rel(cn.schema) ||
            (!IdEq(cn.schema, tname) && !IdEq(cn.schema, schema.Name()))) {
          return nullptr;
        }
      }
      return resolve_on_schema(schema, cn);
    };
    auto resolve_inner = [&](const CN& cn) -> const Column* {
      const Column* found = nullptr;
      for (const auto& [rel, tbl] : inner_tbls) {
        if (!cn.schema.empty() && !IdEq(cn.schema, rel) &&
            !IdEq(cn.schema, tbl->GetSchema().Name())) {
          continue;
        }
        if (const Column* col = resolve_on_schema(tbl->GetSchema(), cn)) {
          if (found != nullptr) return nullptr;
          found = col;
        }
      }
      return found;
    };
    if (!qe.Exists()) {
      if (!qe.Test() || qe.Test()->Type() != TT::kColumnValue ||
          sub->SelectList().size() != 1 || !sub->SelectList()[0].expression ||
          sub->SelectList()[0].expression->Type() != TT::kColumnValue) {
        return true;
      }
      const Column* ocol =
          resolve_outer(qe.Test()->AsColumnValue().GetColumnName());
      const Column* icol = resolve_inner(
          sub->SelectList()[0].expression->AsColumnValue().GetColumnName());
      if (!ocol || !icol || !SamePhysicalJoinColumn(*ocol, *icol)) {
        return true;
      }
    }
    vector<Expr> sub_conjs;
    split_and(split_and, sub->WhereClause(), &sub_conjs);
    for (const SelectSource& isrc : sub->Sources()) {
      split_and(split_and, isrc.join_condition, &sub_conjs);
    }
    for (const Expr& sc : sub_conjs) {
      if (!sc || sc->Type() != TT::kBinaryExp ||
          sc->AsBinaryExpression().Op() != BinaryOperation::kEquals ||
          sc->AsBinaryExpression().Left()->Type() != TT::kColumnValue ||
          sc->AsBinaryExpression().Right()->Type() != TT::kColumnValue) {
        continue;
      }
      const CN& lc =
          sc->AsBinaryExpression().Left()->AsColumnValue().GetColumnName();
      const CN& rc =
          sc->AsBinaryExpression().Right()->AsColumnValue().GetColumnName();
      const Column* lo_in = resolve_inner(lc);
      const Column* ro_in = resolve_inner(rc);
      const Column* lo_out = lo_in ? nullptr : resolve_outer(lc);
      const Column* ro_out = ro_in ? nullptr : resolve_outer(rc);
      if ((lo_out && ro_in) || (lo_in && ro_out)) {
        const Column* ocol = lo_out ? lo_out : ro_out;
        const Column* icol = lo_in ? lo_in : ro_in;
        if (!SamePhysicalJoinColumn(*ocol, *icol)) {
          return true;
        }
      }
    }
  }
  return false;
}
}  // namespace

StatusOr<vector<FK>> ResolveForeignKeyChecks(Txn& ctx, const Table& target) {
  vector<FK> checks;
  const Schema& schema = target.GetSchema();
  const auto& fks = target.EnforcedForeignKeys();
  checks.reserve(fks.size());
  for (const TableForeignKey& fk : fks) {
    auto* parent = const_cast<Table*>(&target);
    if (!IdEq(fk.parent_table, schema.Name())) {
      ASSIGN_OR_RETURN(TablePtr, hp, ctx.GetTable(fk.parent_table));
      parent = hp.get();
      // Keep canonical-name cache entry alive for the statement lifetime.
      (void)ctx.GetTable(parent->GetSchema().Name());
    }
    vector<size_t> coffs, poffs;
    bool ok = fk.child_columns.size() == fk.parent_columns.size() &&
              !fk.child_columns.empty();
    for (size_t i = 0; ok && i < fk.child_columns.size(); ++i) {
      const int co = schema.Offset(CN("", fk.child_columns[i]));
      const int po = parent->GetSchema().Offset(CN("", fk.parent_columns[i]));
      if (co < 0 || po < 0) {
        ok = false;
      } else {
        coffs.push_back(static_cast<size_t>(co));
        poffs.push_back(static_cast<size_t>(po));
      }
    }
    if (ok) {
      FK chk;
      chk.child_offset = coffs[0];
      chk.parent = parent;
      chk.parent_offset = poffs[0];
      if (coffs.size() > 1) {
        chk.child_offsets = std::move(coffs);
        chk.parent_offsets = std::move(poffs);
      }
      checks.push_back(std::move(chk));
    }
  }
  return checks;
}
StatusOr<vector<RefFK>> ResolveReferencedByChecks(Database* database, Txn& ctx,
                                                  const Table& target) {
  if (database == nullptr) {
    return InvArg("foreign key checks require a database");
  }
  vector<RefFK> checks;
  const Schema& target_schema = target.GetSchema();
  const uint64_t db_id = database->CatalogInstanceId();
  if (!ctx.txn_.IsCatalogDirty() &&
      ctx.txn_.SnapshotTimestamp() >= database->LastCatalogCommitTimestamp()) {
    const uint64_t epoch = database->SchemaEpoch();
    const Str target_lower = Low(target_schema.Name());
    auto& cache = RefByCache();
    bool hit = false;
    {
      std::shared_lock lock(cache.mu);
      if (cache.db == database && cache.db_id == db_id &&
          cache.epoch == epoch) {
        RETURN_IF_FAIL(
            AppendCachedFkEdges(ctx, cache.edges, target_lower, &checks));
        hit = true;
      }
    }
    if (!hit) {
      ASSIGN_OR_RETURN(vector<Str>, names, database->TryListTables(ctx));
      FkEdgeMap built;
      for (const Str& name : names) {
        ASSIGN_OR_RETURN(TablePtr, hc, ctx.GetTable(name));
        const Schema& sc = hc->GetSchema();
        for (const TableForeignKey& fk : hc->EnforcedForeignKeys()) {
          ASSIGN_OR_RETURN(TablePtr, hp, ctx.GetTable(fk.parent_table));
          vector<size_t> coffs, poffs;
          bool ok = fk.child_columns.size() == fk.parent_columns.size() &&
                    !fk.child_columns.empty();
          for (size_t i = 0; ok && i < fk.child_columns.size(); ++i) {
            const int co = sc.Offset(CN("", fk.child_columns[i]));
            const int po = hp->GetSchema().Offset(CN("", fk.parent_columns[i]));
            if (co < 0 || po < 0) {
              ok = false;
            } else {
              coffs.push_back(static_cast<size_t>(co));
              poffs.push_back(static_cast<size_t>(po));
            }
          }
          if (ok) {
            built[Low(fk.parent_table)].emplace_back(
                Str(sc.Name()), std::move(coffs), std::move(poffs));
          }
        }
      }
      RETURN_IF_FAIL(AppendCachedFkEdges(ctx, built, target_lower, &checks));
      if (database->SchemaEpoch() == epoch) {
        std::unique_lock lock(cache.mu);
        cache.db = database;
        cache.db_id = db_id;
        cache.epoch = epoch;
        cache.edges = std::move(built);
      }
    }
  } else {
    ASSIGN_OR_RETURN(vector<Str>, names, database->TryListTables(ctx));
    for (const Str& name : names) {
      ASSIGN_OR_RETURN(TablePtr, hc, ctx.GetTable(name));
      (void)ctx.GetTable(hc->GetSchema().Name());
      RETURN_IF_FAIL(AppendChildFkEdges(hc.get(), target_schema, &checks));
    }
  }
  // Session-local TEMP tables must never enter the global RefByCache.
  for (const auto& [logical, phys] : SnapshotSessionTempTables(db_id)) {
    auto hc = ctx.GetTable(phys);
    if (!hc) {
      if (hc.GetStatus() == SC::kNotExists) {
        continue;
      }
      return hc.GetStatus();
    }
    RETURN_IF_FAIL(
        AppendChildFkEdges(hc.Value().get(), target_schema, &checks));
  }
  return checks;
}
Status ValidateNarrowInteger(const Column& column, const Value& value) {
  return column.IntegerValueFits(value)
             ? kOk
             : InvArg("assignment out of range for column " +
                      column.Name().name);
}
vector<VT> SchemaColumnTypes(const Schema& schema) {
  vector<VT> types;
  types.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    types.push_back(schema.GetColumn(i).Type());
  }
  return types;
}
vector<Column> SchemaColumns(const Schema& schema) {
  vector<Column> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    cols.push_back(schema.GetColumn(i));
  }
  return cols;
}
Executor WithPlanExplain(Executor executor, Plan plan, vector<VT>* output_types,
                         vector<Column>* output_columns, bool root_rows_exact) {
  if (!executor || !plan) {
    return executor;
  }
  if (output_types != nullptr) {
    *output_types = SchemaColumnTypes(plan->GetSchema());
  }
  if (output_columns != nullptr) {
    *output_columns = SchemaColumns(plan->GetSchema());
  }
  const auto& info = plan->ExplainInfo();
  if (info.rule_name.empty() && info.physical_operator.empty() &&
      info.required_properties.empty() && info.provided_properties.empty() &&
      info.applied_rules.empty() && info.fallback_reason.empty() &&
      info.truncation_reason.empty() && !info.local_cost.has_value() &&
      !info.cumulative_cost.has_value() && !plan->SearchIncomplete()) {
    return executor;
  }
  const size_t rows = ExplainEstimatedRows(*plan);
  const bool search_incomplete = plan->SearchIncomplete();
  vector<PlanNodeExplain> nodes =
      SnapshotPlanNodes(plan.get(), root_rows_exact);
  return make_shared<PlannedExplainExecutor>(
      std::move(executor), info, rows, std::move(nodes), search_incomplete,
      root_rows_exact);
}
optional<ExplainRequest> ParseExplain(SV sql) {
  SV rem = sql;
  if (!ConsumeKeyword(&rem, "EXPLAIN", true)) {
    return nullopt;
  }
  auto err = [](Str m) {
    return ExplainRequest{.query = {}, .error = std::move(m)};
  };
  bool analyze = false, pipeline = false, ir = false, format_json = false,
       paren_opts = false;
  rem = TrimSql(rem);
  // Distinguish EXPLAIN (ANALYZE ...) from EXPLAIN (SELECT ...) / ((SELECT)).
  if (rem.starts_with('(')) {
    SV inner = TrimSql(rem.substr(1));
    SV peek = inner;
    const Str first = AsciiToUpper(ReadWord(&peek));
    if (!inner.starts_with('(') && first != "SELECT" && first != "WITH") {
      paren_opts = true;
      if (inner.starts_with(')')) {
        return err("empty EXPLAIN option list");
      }
      for (;;) {
        if (inner.empty()) {
          return err("unterminated EXPLAIN option list");
        }
        const Str opt = AsciiToUpper(ReadWord(&inner));
        if (opt.empty()) {
          return err("invalid EXPLAIN option list");
        }
        if (opt == "FORMAT") {
          inner = TrimSql(inner);
          const Str fmt = AsciiToUpper(ReadWord(&inner));
          if (fmt == "JSON") {
            format_json = true;
          } else if (fmt == "TEXT") {
            format_json = false;
          } else {
            return err("EXPLAIN FORMAT '" + fmt + "' is not supported");
          }
        } else {
          bool* dst = opt == "ANALYZE"    ? &analyze
                      : opt == "PIPELINE" ? &pipeline
                      : opt == "IR"       ? &ir
                                          : nullptr;
          if (dst == nullptr) {
            return err("EXPLAIN option '" + opt + "' is not supported");
          }
          inner = TrimSql(inner);
          bool flag = true;
          if (!inner.empty() && inner.front() != ',' && inner.front() != ')') {
            const Str val = AsciiToUpper(ReadWord(&inner));
            if (In(val, "FALSE", "OFF", "0")) {
              flag = false;
            } else if (!In(val, "TRUE", "ON", "1")) {
              return err("invalid boolean value for EXPLAIN option '" + opt +
                         "'");
            }
          }
          *dst = flag;
        }
        inner = TrimSql(inner);
        if (inner.starts_with(')')) {
          rem = inner.substr(1);
          break;
        }
        if (!inner.starts_with(',')) {
          return err("invalid EXPLAIN option list");
        }
        inner = TrimSql(inner.substr(1));
      }
    }
  }
  if (!paren_opts) {
    analyze = ConsumeKeyword(&rem, "ANALYZE", true);
    pipeline = ConsumeKeyword(&rem, "PIPELINE", true);
    analyze = analyze || (pipeline && ConsumeKeyword(&rem, "ANALYZE", true));
  }
  return ExplainRequest{.analyze = analyze,
                        .pipeline = pipeline,
                        .ir = ir,
                        .format_json = format_json,
                        .query = TrimSql(rem),
                        .error = {}};
}
vector<Row> ExplainRows(SV plan) {
  vector<Row> rows;
  for (size_t b = 0; b <= plan.size();) {
    const size_t e = plan.find('\n', b);
    const SV line = e == kNpos ? plan.substr(b) : plan.substr(b, e - b);
    if (!line.empty()) {
      rows.emplace_back(vector<Value>{Value(Str(line))});
    }
    if (e == kNpos) {
      break;
    }
    b = e + 1;
  }
  return rows;
}
namespace {

SV StripTrailingCommentsAndSemicolons(SV rem) {
  for (;;) {
    rem = TrimSql(rem);
    char quote = '\0';
    size_t line_comment = kNpos;
    for (size_t i = 0; i < rem.size(); ++i) {
      const char c = rem[i], next = i + 1 < rem.size() ? rem[i + 1] : '\0';
      if (quote != '\0') {
        if (c == '\\') {
          ++i;
        } else if (c == quote) {
          quote = '\0';
        }
      } else if (In(c, '\'', '"', '`')) {
        quote = c;
      } else if (c == '/' && next == '*') {
        const size_t end = rem.find("*/", i + 2);
        if (end == kNpos) {
          break;
        }
        i = end + 1;
      } else if ((c == '-' && next == '-') || c == '#') {
        const size_t nl = rem.find_first_of("\r\n", i + 1);
        if (nl == kNpos) {
          line_comment = i;
          break;
        }
        i = nl - 1;
      }
    }
    if (line_comment != kNpos) {
      rem.remove_suffix(rem.size() - line_comment);
    } else if (rem.ends_with("*/")) {
      const size_t open = rem.rfind("/*", rem.size() - 2);
      if (open == kNpos) {
        break;
      }
      rem.remove_suffix(rem.size() - open);
    } else if (rem.ends_with(';')) {
      rem.remove_suffix(1);
    } else {
      break;
    }
  }
  return TrimSql(rem);
}

optional<Str> ReadSqlIdentToken(SV* rem) {
  *rem = TrimSql(*rem);
  if (rem->empty()) {
    return nullopt;
  }
  if (rem->front() == '`') {
    size_t pos = 1;
    Str unquoted;
    bool closed = false;
    while (pos < rem->size()) {
      const char ch = (*rem)[pos++];
      if (ch == '`') {
        closed = true;
        break;
      }
      unquoted.push_back(ch == '\\' && pos < rem->size() ? (*rem)[pos++] : ch);
    }
    if (!closed || unquoted.empty()) {
      return nullopt;
    }
    rem->remove_prefix(pos);
    return unquoted;
  }
  if (std::isalpha(U8(rem->front())) == 0 && rem->front() != '_') {
    return nullopt;
  }
  return Str(ReadWord(rem));
}

size_t FindMatchingParenEnd(SV s) {
  if (s.empty() || s.front() != '(') {
    return kNpos;
  }
  int depth = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char ch = s[i];
    if (ch == '\'' || ch == '"' || ch == '`') {
      const char q = ch;
      ++i;
      while (i < s.size()) {
        if (s[i] == '\\' && q != '"' && i + 1 < s.size()) {
          ++i;
        } else if (s[i] == q) {
          if (i + 1 < s.size() && s[i + 1] == q) {
            ++i;
          } else {
            break;
          }
        }
        ++i;
      }
      if (i >= s.size()) {
        return kNpos;
      }
      continue;
    }
    if (ch == '-' && i + 1 < s.size() && s[i + 1] == '-') {
      i += 2;
      while (i < s.size() && s[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (ch == '/' && i + 1 < s.size() && s[i + 1] == '*') {
      const size_t end = s.find("*/", i + 2);
      if (end == kNpos) {
        return kNpos;
      }
      i = end + 1;
      continue;
    }
    if (ch == '(') {
      ++depth;
    } else if (ch == ')') {
      --depth;
      if (depth == 0) {
        return i;
      }
    }
  }
  return kNpos;
}

optional<vector<SV>> SplitTopLevelCommaList(SV s) {
  s = TrimSql(s);
  if (s.empty()) {
    return nullopt;
  }
  vector<SV> out;
  int depth = 0;
  size_t item_start = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char ch = s[i];
    if (ch == '\'' || ch == '"' || ch == '`') {
      const char q = ch;
      ++i;
      while (i < s.size()) {
        if (s[i] == '\\' && q != '"' && i + 1 < s.size()) {
          ++i;
        } else if (s[i] == q) {
          if (i + 1 < s.size() && s[i + 1] == q) {
            ++i;
          } else {
            break;
          }
        }
        ++i;
      }
      if (i >= s.size()) {
        return nullopt;
      }
      continue;
    }
    if (ch == '-' && i + 1 < s.size() && s[i + 1] == '-') {
      i += 2;
      while (i < s.size() && s[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (ch == '/' && i + 1 < s.size() && s[i + 1] == '*') {
      const size_t end = s.find("*/", i + 2);
      if (end == kNpos) {
        return nullopt;
      }
      i = end + 1;
      continue;
    }
    if (ch == '(') {
      ++depth;
    } else if (ch == ')') {
      if (depth == 0) {
        return nullopt;
      }
      --depth;
    } else if (ch == ',' && depth == 0) {
      SV item = TrimSql(s.substr(item_start, i - item_start));
      if (item.empty()) {
        return nullopt;
      }
      out.push_back(item);
      item_start = i + 1;
    }
  }
  if (depth != 0) {
    return nullopt;
  }
  SV last = TrimSql(s.substr(item_start));
  if (last.empty()) {
    return nullopt;
  }
  out.push_back(last);
  return out;
}

SV StripOuterMatchingParens(SV s, bool* stripped_any = nullptr) {
  s = TrimSql(s);
  if (stripped_any != nullptr) {
    *stripped_any = false;
  }
  while (s.size() >= 2 && s.front() == '(' &&
         FindMatchingParenEnd(s) == s.size() - 1) {
    if (stripped_any != nullptr) {
      *stripped_any = true;
    }
    s = TrimSql(s.substr(1, s.size() - 2));
  }
  return s;
}

bool ScanUntilTopLevelFrom(SV s, SV* before_from, SV* after_from) {
  const auto is_word = [](unsigned char c) noexcept {
    return std::isalnum(c) != 0 || c == '_';
  };
  int depth = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    const char ch = s[i];
    if (ch == '\'' || ch == '"' || ch == '`') {
      const char q = ch;
      ++i;
      while (i < s.size()) {
        if (s[i] == '\\' && q != '"' && i + 1 < s.size()) {
          ++i;
        } else if (s[i] == q) {
          if (i + 1 < s.size() && s[i + 1] == q) {
            ++i;
          } else {
            break;
          }
        }
        ++i;
      }
      if (i >= s.size()) {
        return false;
      }
      continue;
    }
    if (ch == '-' && i + 1 < s.size() && s[i + 1] == '-') {
      i += 2;
      while (i < s.size() && s[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (ch == '/' && i + 1 < s.size() && s[i + 1] == '*') {
      const size_t end = s.find("*/", i + 2);
      if (end == kNpos) {
        return false;
      }
      i = end + 1;
      continue;
    }
    if (ch == '(') {
      ++depth;
    } else if (ch == ')') {
      if (depth == 0) {
        return false;
      }
      --depth;
    } else if (depth == 0 && i + 4 <= s.size() &&
               (i == 0 || !is_word(U8(s[i - 1]))) &&
               (i + 4 == s.size() || !is_word(U8(s[i + 4]))) &&
               AsciiToLower(s[i]) == 'f' && AsciiToLower(s[i + 1]) == 'r' &&
               AsciiToLower(s[i + 2]) == 'o' && AsciiToLower(s[i + 3]) == 'm') {
      *before_from = TrimSql(s.substr(0, i));
      *after_from = TrimSql(s.substr(i + 4));
      return true;
    }
  }
  return false;
}

optional<Str> TryReadSingleBareIdent(SV item) {
  SV probe = TrimSql(item);
  auto tok = ReadSqlIdentToken(&probe);
  if (!tok.has_value() || !TrimSql(probe).empty()) {
    return nullopt;
  }
  return tok;
}

Str BacktickQuoteIdent(SV ident) {
  Str out;
  out.reserve(ident.size() + 2);
  out.push_back('`');
  for (const char c : ident) {
    if (c == '`' || c == '\\') {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  out.push_back('`');
  return out;
}

StatusOr<Expression> CompileAndValidateStatsExpression(
    const Schema& schema, SV expr_sql, Str* canon_key_out = nullptr,
    vector<Str>* ref_cols_out = nullptr) {
  const SV trimmed = TrimSql(expr_sql);
  if (trimmed.empty() || trimmed.size() > kMaxExpressionStatExprBytes) {
    return StatusError(SC::kInvalidArgument,
                       "invalid expression length in CREATE STATISTICS");
  }
  const Str syn =
      "SELECT (" + Str(trimmed) + ") FROM " + BacktickQuoteIdent(schema.Name());
  const auto parsed = GoogleSqlFrontend::Parse(syn);
  if (!parsed.ok) {
    return StatusError(
        SC::kInvalidArgument,
        "invalid expression in CREATE STATISTICS: " + parsed.error);
  }
  ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                   GoogleSqlAstParser::Parse(parsed.ast));
  if (ast == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "empty AST for CREATE STATISTICS expression");
  }
  ASSIGN_OR_RETURN(std::unique_ptr<Statement>, stmt,
                   GoogleSqlAstVisitor::Visit(*ast, syn));
  if (stmt == nullptr || stmt->Type() != StatementType::kSelect) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics target must be a scalar "
                       "expression");
  }
  const auto& sel = static_cast<const SelectStatement&>(*stmt);
  if (sel.SelectList().size() != 1 ||
      sel.SelectList()[0].expression == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics target must be a single scalar "
                       "expression");
  }
  Expression expr = sel.SelectList()[0].expression;
  if (expr->Type() == TT::kColumnValue) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics target must be a scalar "
                       "expression, not a bare column");
  }
  if (ContainsParameterSlot(expr)) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics cannot contain query parameters");
  }
  if (ContainsQuery(expr)) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics cannot contain subqueries");
  }
  if (!expr->IsSafeForSampleEval(16)) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics require a deterministic pure "
                       "scalar expression");
  }
  const auto touched = expr->TouchedColumns();
  if (touched.empty()) {
    return StatusError(SC::kInvalidArgument,
                       "expression statistics target must reference at least "
                       "one column");
  }
  vector<Str> refs;
  refs.reserve(touched.size());
  for (const CN& cn : touched) {
    if (!cn.schema.empty() && !IdentifierEquals(cn.schema, schema.Name())) {
      return StatusError(SC::kNotExists,
                         "unknown table qualifier " + cn.schema +
                             " in CREATE STATISTICS expression");
    }
    const int off = schema.Offset(CN("", cn.name));
    if (off < 0) {
      return StatusError(
          SC::kNotExists,
          "column " + cn.name + " not found in " + Str(schema.Name()));
    }
    const Column& col = schema.GetColumn(static_cast<size_t>(off));
    if (col.IsVector()) {
      return StatusError(
          SC::kInvalidArgument,
          "CREATE STATISTICS does not support VECTOR column " + cn.name);
    }
    const Str col_canon(col.Name().name);
    if (rg::none_of(refs, [&](const Str& prev) {
          return IdentifierEquals(prev, col_canon);
        })) {
      refs.push_back(col_canon);
    }
  }
  const auto canon = TableStatistics::CanonicalizeExpressionKey(schema, expr);
  if (!canon.has_value() || canon->empty()) {
    return StatusError(SC::kInvalidArgument,
                       "unsupported expression in CREATE STATISTICS");
  }
  if (canon_key_out != nullptr) {
    *canon_key_out = *canon;
  }
  if (ref_cols_out != nullptr) {
    *ref_cols_out = std::move(refs);
  }
  return expr;
}

}  // namespace

void EnsureExprStatCompilerRegistered(Database& database) {
  if (database.HasExprStatCompiler()) {
    return;
  }
  database.SetExprStatCompiler(
      [](const Schema& schema, SV expr_sql) -> StatusOr<Expression> {
        return CompileAndValidateStatsExpression(schema, expr_sql);
      });
}

optional<CreateDropStatisticsRequest> ParseCreateDropStatistics(SV sql) {
  SV rem = sql;
  bool is_drop = false;
  if (ConsumeKeyword(&rem, "CREATE")) {
    is_drop = false;
  } else if (ConsumeKeyword(&rem, "DROP")) {
    is_drop = true;
  } else {
    return nullopt;
  }
  if (!ConsumeKeyword(&rem, "STATISTICS")) {
    return nullopt;
  }
  CreateDropStatisticsRequest req;
  req.is_drop = is_drop;
  rem = StripTrailingCommentsAndSemicolons(rem);
  auto fail = [&](Str msg) {
    req.error = std::move(msg);
    return req;
  };
  if (is_drop) {
    if (ConsumeKeyword(&rem, "IF")) {
      if (!ConsumeKeyword(&rem, "EXISTS")) {
        return fail("expected EXISTS after IF in DROP STATISTICS");
      }
      req.if_exists_or_not_exists = true;
    }
    auto name = ReadSqlIdentToken(&rem);
    if (!name.has_value()) {
      return fail("expected statistics name in DROP STATISTICS");
    }
    req.stat_name = std::move(*name);
    if (!TrimSql(rem).empty()) {
      return fail("unexpected trailing tokens in DROP STATISTICS");
    }
    return req;
  }
  if (ConsumeKeyword(&rem, "IF")) {
    if (!ConsumeKeyword(&rem, "NOT") || !ConsumeKeyword(&rem, "EXISTS")) {
      return fail("expected NOT EXISTS after IF in CREATE STATISTICS");
    }
    req.if_exists_or_not_exists = true;
  }
  auto name = ReadSqlIdentToken(&rem);
  if (!name.has_value()) {
    return fail("expected statistics name in CREATE STATISTICS");
  }
  req.stat_name = std::move(*name);
  rem = TrimSql(rem);
  if (!rem.empty() && rem.front() == '(') {
    rem.remove_prefix(1);
    uint8_t mask = 0;
    for (;;) {
      auto kind = ReadSqlIdentToken(&rem);
      if (!kind.has_value()) {
        return fail("expected statistics kind inside ()");
      }
      const Str lk = Low(*kind);
      if (lk == "ndistinct") {
        mask |= kExtStatKindNdv;
      } else if (lk == "dependencies") {
        mask |= kExtStatKindDeps;
      } else if (lk == "mcv") {
        mask |= kExtStatKindMcv;
      } else {
        return fail("unknown statistics kind: " + *kind);
      }
      rem = TrimSql(rem);
      if (!rem.empty() && rem.front() == ',') {
        rem.remove_prefix(1);
        continue;
      }
      if (!rem.empty() && rem.front() == ')') {
        rem.remove_prefix(1);
        break;
      }
      return fail("expected ',' or ')' in CREATE STATISTICS kind list");
    }
    req.kinds_mask = mask;
  } else {
    req.kinds_mask = kExtStatKindAll;
  }
  if (!ConsumeKeyword(&rem, "ON")) {
    return fail("expected ON in CREATE STATISTICS");
  }
  rem = TrimSql(rem);
  // Form A: CREATE STATISTICS name [(kinds)] ON table ((expr1) [, ...])
  {
    SV probe = rem;
    if (auto maybe_tbl = ReadSqlIdentToken(&probe); maybe_tbl.has_value()) {
      probe = TrimSql(probe);
      if (!probe.empty() && probe.front() == '(') {
        const size_t close = FindMatchingParenEnd(probe);
        if (close != kNpos && TrimSql(probe.substr(close + 1)).empty()) {
          const SV inner = TrimSql(probe.substr(1, close - 1));
          auto items = SplitTopLevelCommaList(inner);
          if (!items.has_value()) {
            return fail("expected target list inside ON table (...)");
          }
          req.table = std::move(*maybe_tbl);
          bool all_unparenthesized_bare = items->size() >= 2;
          vector<Str> bare_cols;
          for (const SV raw_item : *items) {
            bool had_parens = false;
            const SV peeled = StripOuterMatchingParens(raw_item, &had_parens);
            if (had_parens) {
              all_unparenthesized_bare = false;
            }
            if (all_unparenthesized_bare) {
              if (auto id = TryReadSingleBareIdent(peeled)) {
                bare_cols.push_back(std::move(*id));
              } else {
                all_unparenthesized_bare = false;
              }
            }
          }
          if (all_unparenthesized_bare) {
            req.columns = std::move(bare_cols);
          } else {
            req.expressions.reserve(items->size());
            for (const SV raw_item : *items) {
              const SV peeled = StripOuterMatchingParens(raw_item);
              if (peeled.empty()) {
                return fail("empty expression target in CREATE STATISTICS");
              }
              req.expressions.emplace_back(peeled);
            }
          }
          return req;
        }
      }
    }
  }
  // Form B: CREATE STATISTICS name [(kinds)] ON col1, col2 FROM table
  //      or CREATE STATISTICS name [(kinds)] ON (expr1) [, ...] FROM table
  SV targets_sv;
  SV after_from;
  if (!ScanUntilTopLevelFrom(rem, &targets_sv, &after_from)) {
    return fail("expected FROM in CREATE STATISTICS");
  }
  auto items = SplitTopLevelCommaList(targets_sv);
  if (!items.has_value()) {
    return fail("expected column or expression list in CREATE STATISTICS ON");
  }
  auto tbl = ReadSqlIdentToken(&after_from);
  if (!tbl.has_value()) {
    return fail("expected table name in CREATE STATISTICS");
  }
  if (!TrimSql(after_from).empty()) {
    return fail("unexpected trailing tokens in CREATE STATISTICS");
  }
  req.table = std::move(*tbl);
  bool all_bare = true;
  vector<Str> bare_cols;
  bare_cols.reserve(items->size());
  for (const SV raw_item : *items) {
    bool had_parens = false;
    (void)StripOuterMatchingParens(raw_item, &had_parens);
    if (had_parens) {
      all_bare = false;
      break;
    }
    if (auto id = TryReadSingleBareIdent(raw_item)) {
      bare_cols.push_back(std::move(*id));
    } else {
      all_bare = false;
      break;
    }
  }
  if (all_bare) {
    req.columns = std::move(bare_cols);
  } else {
    req.expressions.reserve(items->size());
    for (const SV raw_item : *items) {
      const SV peeled = StripOuterMatchingParens(raw_item);
      if (peeled.empty()) {
        return fail("empty expression target in CREATE STATISTICS");
      }
      req.expressions.emplace_back(peeled);
    }
  }
  return req;
}

ExecOr ExecuteCreateDropStatistics(Database& database, Txn& ctx,
                                   const CreateDropStatisticsRequest& request,
                                   Str* affected_table_out) {
  if (!request.error.empty()) {
    return StatusError(SC::kInvalidArgument, request.error);
  }
  EnsureExprStatCompilerRegistered(database);
  if (request.is_drop) {
    ASSIGN_OR_RETURN(
        Str, affected,
        database.DropExtendedStatistics(ctx, request.stat_name,
                                        request.if_exists_or_not_exists));
    if (affected_table_out != nullptr) {
      *affected_table_out = affected;
    }
    return Executor(make_shared<ConstantExecutor>(vector<Row>{
        Row({Value(Str("DROP STATISTICS")), Value(Str(request.stat_name))})}));
  }
  const auto tp =
      ResolveSessionTempTable(database.CatalogInstanceId(), request.table);
  const Str phys = tp ? *tp : request.table;
  ExtendedStatDefinition def{
      .stat_name = request.stat_name,
      .table_canonical = phys,
      .kinds_mask = request.kinds_mask,
      .col_names = request.columns,
  };
  if (!request.expressions.empty()) {
    if (request.expressions.size() > 16) {
      return StatusError(SC::kInvalidArgument,
                         "CREATE STATISTICS supports at most 16 expressions");
    }
    ASSIGN_OR_RETURN(Table, tbl, database.GetTable(ctx, phys));
    const Schema& schema = tbl.GetSchema();
    def.expr_defs.reserve(request.expressions.size());
    for (const Str& expr_sql : request.expressions) {
      Str canon_key;
      vector<Str> ref_cols;
      ASSIGN_OR_RETURN(Expression, compiled,
                       CompileAndValidateStatsExpression(
                           schema, expr_sql, &canon_key, &ref_cols));
      def.expr_defs.push_back(ExpressionStatDef{
          .expr_sql = expr_sql,
          .canonical_key = std::move(canon_key),
          .ref_cols = std::move(ref_cols),
          .compiled_expr = std::move(compiled),
      });
    }
  }
  RETURN_IF_FAIL(database.CreateExtendedStatistics(
      ctx, def, request.if_exists_or_not_exists));
  if (affected_table_out != nullptr) {
    *affected_table_out = phys;
  }
  return Executor(make_shared<ConstantExecutor>(vector<Row>{
      Row({Value(Str("CREATE STATISTICS")), Value(Str(request.stat_name))})}));
}

std::unique_ptr<RefreshMaterializedViewStatement> ParseRefreshMaterializedView(
    SV sql, Str* error_out) {
  SV rem = sql;
  if (!ConsumeKeyword(&rem, "REFRESH")) {
    return nullptr;
  }
  auto fail = [&](Str msg) {
    if (error_out != nullptr) {
      *error_out = std::move(msg);
    }
    return std::make_unique<RefreshMaterializedViewStatement>("", false);
  };
  if (!ConsumeKeyword(&rem, "MATERIALIZED") || !ConsumeKeyword(&rem, "VIEW")) {
    return fail("expected REFRESH MATERIALIZED VIEW [IF EXISTS] <name>");
  }
  rem = StripTrailingCommentsAndSemicolons(rem);
  bool if_exists = false;
  if (ConsumeKeyword(&rem, "IF")) {
    if (!ConsumeKeyword(&rem, "EXISTS")) {
      return fail("expected EXISTS after IF in REFRESH MATERIALIZED VIEW");
    }
    if_exists = true;
  }
  auto name = ReadSqlIdentToken(&rem);
  if (!name.has_value() || name->empty()) {
    return fail("expected materialized view name");
  }
  rem = TrimSql(rem);
  if (!rem.empty()) {
    return fail("unexpected trailing tokens in REFRESH MATERIALIZED VIEW");
  }
  return std::make_unique<RefreshMaterializedViewStatement>(std::move(*name),
                                                            if_exists);
}

optional<AnalyzeRequest> ParseAnalyze(SV sql) {
  SV rem = sql;
  if (!ConsumeKeyword(&rem, "ANALYZE")) {
    return nullopt;
  }
  rem = StripTrailingCommentsAndSemicolons(rem);
  // A bare TABLE may itself be the requested relation.
  if (SV after = rem; ConsumeKeyword(&after, "TABLE")) {
    if (const SV t = TrimSql(after); !t.empty() && !t.starts_with(',')) {
      rem = t;
    }
  }
  AnalyzeRequest req;
  auto fail = [&](Str msg) {
    req.error = std::move(msg);
    return req;
  };
  auto is_opt_start = [](SV s) {
    SV probe = s;
    return ConsumeKeyword(&probe, "WITH") ||
           ConsumeKeyword(&probe, "TABLESAMPLE");
  };
  while (!rem.empty() && !is_opt_start(rem)) {
    auto tbl = ReadSqlIdentToken(&rem);
    if (!tbl.has_value()) {
      return nullopt;
    }
    AnalyzeTarget target;
    target.table = *tbl;
    rem = TrimSql(rem);
    if (!rem.empty() && rem.front() == '(') {
      rem.remove_prefix(1);
      for (;;) {
        auto col = ReadSqlIdentToken(&rem);
        if (!col.has_value()) {
          return fail("expected column name in ANALYZE column list");
        }
        target.columns.push_back(std::move(*col));
        rem = TrimSql(rem);
        if (!rem.empty() && rem.front() == ',') {
          rem.remove_prefix(1);
          continue;
        }
        if (!rem.empty() && rem.front() == ')') {
          rem.remove_prefix(1);
          break;
        }
        return fail("expected ',' or ')' in ANALYZE column list");
      }
      rem = TrimSql(rem);
    }
    req.tables.push_back(std::move(*tbl));
    req.targets.push_back(std::move(target));
    if (rem.empty() || is_opt_start(rem)) {
      break;
    }
    if (rem.front() != ',') {
      return nullopt;
    }
    rem = TrimSql(rem.substr(1));
    if (rem.empty()) {
      return nullopt;
    }
  }
  auto read_val_token = [](SV* s) -> SV {
    *s = TrimSql(*s);
    size_t i = 0;
    while (i < s->size() && std::isspace(U8((*s)[i])) == 0 &&
           !In((*s)[i], ',', ')', '(')) {
      ++i;
    }
    SV tok = s->substr(0, i);
    s->remove_prefix(i);
    return tok;
  };
  while (!rem.empty()) {
    if (ConsumeKeyword(&rem, "WITH")) {
      rem = TrimSql(rem);
      if (rem.empty() || rem.front() != '(') {
        return fail("expected '(' after ANALYZE WITH");
      }
      rem.remove_prefix(1);
      for (;;) {
        auto key = ReadSqlIdentToken(&rem);
        if (!key.has_value()) {
          return fail("expected option name in ANALYZE WITH");
        }
        rem = TrimSql(rem);
        if (rem.empty() || rem.front() != '=') {
          return fail("expected '=' after ANALYZE WITH option " + *key);
        }
        rem.remove_prefix(1);
        const Str val_str(read_val_token(&rem));
        if (val_str.empty()) {
          return fail("expected value for ANALYZE WITH option " + *key);
        }
        const Str lk = Low(*key);
        if (lk == "sample_rate") {
          char* end = nullptr;
          const double r = std::strtod(val_str.c_str(), &end);
          if (end != val_str.c_str() + val_str.size() || !std::isfinite(r) ||
              r <= 0.0 || r > 1.0) {
            return fail("ANALYZE SAMPLE_RATE must be in (0.0, 1.0]");
          }
          req.sample_rate = r;
          if (r == 1.0) req.full_scan = true;
        } else if (lk == "sample_rows") {
          char* end = nullptr;
          const unsigned long long n = std::strtoull(val_str.c_str(), &end, 10);
          if (val_str[0] == '-' || end != val_str.c_str() + val_str.size() ||
              n < 32 || n > kMaxRowSampleRows) {
            return fail("ANALYZE SAMPLE_ROWS must be in [32, 4096]");
          }
          req.sample_rows = static_cast<size_t>(n);
        } else if (lk == "full_scan") {
          const Str lv = Low(val_str);
          if (lv == "true" || lv == "1") {
            req.full_scan = true;
          } else if (lv == "false" || lv == "0") {
            req.full_scan = false;
          } else {
            return fail("ANALYZE FULL_SCAN must be true or false");
          }
        } else {
          return fail("unknown ANALYZE WITH option: " + *key);
        }
        rem = TrimSql(rem);
        if (!rem.empty() && rem.front() == ',') {
          rem.remove_prefix(1);
          continue;
        }
        if (!rem.empty() && rem.front() == ')') {
          rem.remove_prefix(1);
          break;
        }
        return fail("expected ',' or ')' in ANALYZE WITH");
      }
      rem = TrimSql(rem);
    } else if (ConsumeKeyword(&rem, "TABLESAMPLE") ||
               (Low(TrimSql(rem).substr(0, 11)) == "tablesample" &&
                TrimSql(rem).size() > 11 && TrimSql(rem)[11] == '(')) {
      if (!ConsumeKeyword(&rem, "TABLESAMPLE") && TrimSql(rem).size() > 11 &&
          TrimSql(rem)[11] == '(') {
        rem = TrimSql(rem).substr(11);
      }
      rem = TrimSql(rem);
      if (rem.empty() || rem.front() != '(') {
        return fail("expected '(' after TABLESAMPLE");
      }
      rem.remove_prefix(1);
      const Str pct_str(read_val_token(&rem));
      const auto pct_kw = ReadSqlIdentToken(&rem);
      if (pct_str.empty() || !pct_kw.has_value() ||
          !IdentifierEquals(*pct_kw, "PERCENT")) {
        return fail("expected '<pct> PERCENT' in ANALYZE TABLESAMPLE");
      }
      char* end = nullptr;
      const double pct = std::strtod(pct_str.c_str(), &end);
      if (end != pct_str.c_str() + pct_str.size() || !std::isfinite(pct) ||
          pct <= 0.0 || pct > 100.0) {
        return fail("ANALYZE TABLESAMPLE percentage must be in (0, 100]");
      }
      rem = TrimSql(rem);
      if (rem.empty() || rem.front() != ')') {
        return fail("expected ')' in ANALYZE TABLESAMPLE");
      }
      rem.remove_prefix(1);
      rem = TrimSql(rem);
      req.sample_rate = pct / 100.0;
      if (pct == 100.0) req.full_scan = true;
    } else {
      return nullopt;
    }
  }
  return req;
}

ExecOr ExecuteAnalyze(Database& database, Txn& ctx,
                      const AnalyzeRequest& request) {
  if (!request.error.empty()) {
    return StatusError(SC::kInvalidArgument, request.error);
  }
  vector<AnalyzeTarget> targets = request.targets;
  if (targets.empty() && !request.tables.empty()) {
    for (const Str& t : request.tables) {
      targets.push_back(AnalyzeTarget{.table = t, .columns = {}});
    }
  }
  if (targets.empty()) {
    ASSIGN_OR_RETURN(vector<Str>, all, database.TryListTables(ctx));
    for (Str& t : all) {
      targets.push_back(AnalyzeTarget{.table = std::move(t), .columns = {}});
    }
  }
  if (targets.empty()) {
    return Executor(make_shared<ConstantExecutor>(vector<Row>{}));
  }
  vector<Row> rows;
  rows.reserve(targets.size());
  {
    optional<QueryMemoryGrant> owned_grant;
    OocQueryMetrics ooc_metrics;
    optional<OocQueryScope> ooc_scope;
    if (OocQueryScope* cur = OocQueryScope::CurrentScope();
        cur == nullptr || cur->Grant() == nullptr) {
      constexpr size_t kAnalyzePreferredGrantBytes = size_t{256} << 20;
      constexpr size_t kAnalyzeMinGrantBytes = size_t{64} << 10;
      const size_t preferred =
          PipelineGrantRequestBytes(kAnalyzePreferredGrantBytes);
      optional<uint64_t> wait_ms;
      if (const int64_t deadline_ns = ctx.txn_.StatementDeadlineNs();
          deadline_ns != 0) {
        const int64_t now_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count();
        const uint64_t rem_ns =
            deadline_ns > now_ns ? static_cast<uint64_t>(deadline_ns - now_ns)
                                 : 0U;
        const uint64_t rem_ms =
            rem_ns > 0 ? ((rem_ns - 1U) / 1'000'000U) + 1U : 0U;
        wait_ms =
            std::min(rem_ms, QueryMemoryCoordinator::WaitTimeoutMsFromEnv());
      }
      auto acquired = QueryMemoryCoordinator::Global().AcquireGrant(
          preferred, kAnalyzeMinGrantBytes, wait_ms);
      if (!acquired.HasValue()) {
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        return acquired.GetStatus();
      }
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      owned_grant.emplace(acquired.MoveValue());
      ooc_scope.emplace(&ooc_metrics, &*owned_grant);
    }
    EnsureExprStatCompilerRegistered(database);
    for (const AnalyzeTarget& target : targets) {
      const Str& table = target.table;
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      const auto tp =
          ResolveSessionTempTable(database.CatalogInstanceId(), table);
      const Str& phys = tp ? *tp : table;
      const bool skip_compact =
          !target.columns.empty() ||
          (request.sample_rate.has_value() && *request.sample_rate < 1.0 &&
           !request.full_scan);
      // AutoCompactTableForAnalyze already checkpoints via
      // CompactTableImpl(..., write_checkpoint=true) before dropping backups.
      if (!tp && !skip_compact) {
        (void)database.AutoCompactTableForAnalyze(ctx, phys);
      }
      AnalyzeOptions opts{
          .ext_stats_defs = {},
          .columns = target.columns,
          .sample_rate = request.sample_rate,
          .sample_rows = request.sample_rows,
          .full_scan = request.full_scan,
      };
      if (const Status st = database.RefreshStatistics(ctx, phys, opts);
          st != kOk) {
        return (st == SC::kNotExists && st.GetMessage().empty())
                   ? StatusError(SC::kNotExists,
                                 "table " + table + " not found")
                   : st;
      }
      ctx.EraseCachedRelation(table);
      if (tp) {
        ctx.EraseCachedRelation(phys);
      }
      ASSIGN_OR_RETURN(std::shared_ptr<TableStatistics>, stats,
                       ctx.GetStats(table));
      rows.emplace_back(
          vector<Value>{Value(Str("ANALYZE")), Value(Str(table)),
                        Value(static_cast<int64_t>(stats->Rows()))});
    }
  }
  return Executor(make_shared<ConstantExecutor>(std::move(rows)));
}
optional<Executor> ServeCompiledInsert(Txn& ctx, const CompiledPlan& compiled,
                                       vector<Value> parameters) {
  const auto& shape = *compiled.insert_shape;
  std::shared_ptr<const PreparedValues> values;
  const Row empty_row;
  const Schema empty_schema;
  vector<Row> rows;
  rows.reserve(shape.cells.size());
  for (const auto& cells : shape.cells) {
    vector<Value> eval;
    eval.reserve(cells.size());
    for (const Expr& cell : cells) {
      if (!cell) {
        return nullopt;
      }
      if (cell->Type() == TypeTag::kConstantValue) {
        if (const auto* slot = dynamic_cast<const ParameterSlot*>(cell.get());
            slot != nullptr && slot->UsesPreparedValues()) {
          if (slot->Index() >= parameters.size()) {
            return nullopt;
          }
          eval.push_back(parameters[slot->Index()]);
        } else {
          eval.push_back(cell->AsConstantValue().GetValue());
        }
        continue;
      }
      if (!values) {
        values = make_shared<const PreparedValues>(parameters);
      }
      auto v = CloneWithPreparedValues(cell, values)
                   ->TryEvaluate(empty_row, empty_schema);
      if (!v) {
        return nullopt;  // Slow path surfaces the diagnostic.
      }
      eval.push_back(v.MoveValue());
    }
    if (shape.has_named_columns) {
      eval = ReorderWithDefaults(shape.schema, shape.reorder, eval);
    }
    for (size_t i = 0; i < eval.size(); ++i) {
      if (CoerceColValue(shape.schema.GetColumn(i), &eval[i], true) != kOk) {
        return nullopt;
      }
    }
    rows.emplace_back(std::move(eval));
  }
  auto fks = ResolveForeignKeyChecks(ctx, *shape.table);
  auto checks = DecodeTableCheckConstraints(*shape.table);
  if (!fks || !checks) {
    return nullopt;
  }
  auto input = PipelineLowering::LowerToExecutor(
      make_shared<ValuesPlan>(shape.schema, std::move(rows)), ctx, {});
  if (!input.HasValue()) return nullopt;
  return Executor(make_shared<Insert>(
      ctx.txn_, shape.table.get(), input.MoveValue(),
      InsertExecutionMode::kDefault, false, vector<size_t>{}, -1,
      fks.MoveValue(), vector<RefFK>{}, OnConflictConfig{}, vector<NE>{},
      checks.MoveValue()));
}
vector<Expr> InstallPlanSlots(const Plan& plan,
                              const vector<Value>& parameters) {
  if (!plan || parameters.empty()) {
    return {};
  }
  vector<Expr> slots;
  size_t cursor = 0;
  if (!plan->InstallParameterSlots(parameters, &cursor, &slots)) {
    return {};
  }
  vector<char> seen(parameters.size(), 0);
  for (const Expr& expr : slots) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get());
    if (slot == nullptr || slot->Index() >= parameters.size()) {
      return {};
    }
    const Value& sv = slot->GetValue();
    const Value& pv = parameters[slot->Index()];
    if (sv.type != pv.type || sv.Collation() != pv.Collation() ||
        (sv.type == ValueType::kNumeric &&
         sv.value.numeric_value.Scale() != pv.value.numeric_value.Scale()) ||
        sv != pv) {
      return {};
    }
    seen[slot->Index()] = 1;
  }
  return rg::find(seen, 0) != seen.end() ? vector<Expr>{} : slots;
}

CompiledPlanPtr RememberSpecializedPlan(
    const Str& fingerprint, uint64_t epoch, vector<Value> parameters,
    CompiledPlan::Kind kind, Plan plan, TablePtr table,
    const Database* database, const Txn& ctx, vector<Expr> slots,
    vector<pair<Str, uint64_t>> table_stats_epochs) {
  if (fingerprint.empty()) {
    return nullptr;
  }
  if (!slots.empty() && (!plan || !plan->ContainsParameterSlots())) {
    slots.clear();
  }
  auto c = MakeCompiledPlan(kind, database, epoch, std::move(parameters));
  c->table_stats_epochs = std::move(table_stats_epochs);
  c->parameter_slots = std::move(slots);
  c->plan = std::move(plan);
  c->table = std::move(table);
  // Pin fill-time Tables/TableStatistics borrowed by the plan tree.
  c->retained_tables.reserve(ctx.tables_.size());
  for (const auto& [k, v] : ctx.tables_) {
    c->retained_tables.push_back(v);
  }
  c->retained_stats.reserve(ctx.stats_.size());
  for (const auto& [k, v] : ctx.stats_) {
    c->retained_stats.push_back(v);
  }
  if (database != nullptr && !c->table_stats_epochs.empty()) {
    SqlEngine::RecordPlanCacheOorBaseline(
        PlanCacheKeyWithSettings(fingerprint, c->opt_bits, c->memory_settings),
        database, c->catalog_instance_id, epoch, c->table_stats_epochs, ctx);
  }
  StoreThreadCompiledPlan(fingerprint, c);
  return c;
}

class DmlEvaluationContext final : public EvaluationContext {
 public:
  DmlEvaluationContext(Txn& txn, PipelineContext::SubqueryExecuteFn fn)
      : txn_(txn), fn_(std::move(fn)) {}

  StatusOr<std::vector<Value>> RunSubquery(const SelectStatement& statement,
                                           const Row* outer_row) override {
    ASSIGN_OR_RETURN(SubqueryResult, res,
                     RunSubqueryWithSchema(statement, outer_row, nullptr));
    return std::move(res.values);
  }

  StatusOr<SubqueryResult> RunSubqueryWithSchema(
      const SelectStatement& statement, const Row* outer_row,
      const Schema* outer_schema) override {
    rd::Scope outer_scope;
    const rd::Scope* outer_ptr = nullptr;
    if (outer_row != nullptr && outer_schema != nullptr) {
      outer_scope.row = outer_row;
      outer_scope.schema = outer_schema;
      outer_ptr = &outer_scope;
    }
    ASSIGN_OR_RETURN(rd::Relation, rel, fn_(txn_, statement, outer_ptr));
    SubqueryResult out;
    out.column_count = rel.schema.ColumnCount();
    const bool as_struct = statement.AsStruct();
    RETURN_IF_FAIL(rel.ForEachRow([&](const Row& r) {
      const bool already_packed =
          as_struct && r.Count() == 1 && r[0].IsStruct();
      if (r.Count() > 1 || (as_struct && !already_packed)) {
        std::vector<std::pair<std::string, Value>> fields;
        fields.reserve(r.Count());
        for (size_t c = 0; c < r.Count(); ++c) {
          std::string fname = c < rel.schema.ColumnCount()
                                  ? rel.schema.GetColumn(c).Name().name
                                  : "";
          fields.emplace_back(std::move(fname), r[c]);
        }
        out.values.push_back(Value::Struct(std::move(fields)));
      } else if (r.Count() == 1) {
        out.values.push_back(r[0]);
      } else {
        out.values.emplace_back();
      }
    }));
    return out;
  }

  [[nodiscard]] const AggregateResultMap* CurrentAggregates() const override {
    return nullptr;
  }

  Status GetOrAddFunction(std::string_view /*function_name*/,
                          int /*argument_count*/) override {
    return Status::kNotImplemented;
  }

 private:
  Txn& txn_;
  PipelineContext::SubqueryExecuteFn fn_;
};

Row EncodeDeletePosRow(const RowPosition& pos) {
  return Row({Value(std::bit_cast<int64_t>(pos.page_id)),
              Value(static_cast<int64_t>(pos.slot))});
}

SpillableStore::Options MakeMergeStoreOptions(SpillStore* spill_store,
                                              QueryMemoryGrant* grant,
                                              size_t budget_bytes,
                                              bool force_spill) {
  return SpillableStore::Options{
      .spill_store = spill_store,
      .memory_budget_bytes = budget_bytes,
      .grant = grant,
      .io_buffer_bytes = SpillStore::kBlockSize,
      .force_spill = force_spill,
      .register_consumer_guard = false,
  };
}

Str UniqueInternalColName(Str base, const Schema& tgt_schema,
                          const Schema& src_schema) {
  while (FindCol(tgt_schema, base) >= 0 || FindCol(src_schema, base) >= 0) {
    base.push_back('_');
  }
  return base;
}

ExecOr SqlEngine::ExecuteMerge(
    Txn& ctx, const MergeStatement& merge,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  DmlEvaluationContext dml_eval_ctx(ctx, inputs);
  ScopedThreadEvaluationContext eval_guard(&dml_eval_ctx);
  const auto& clauses = merge.Clauses();
  const MergeWhenClause *ins_clause = nullptr, *by_src_clause = nullptr;
  RETURN_IF_FAIL(CheckMergeWhenClauses(clauses, &ins_clause, &by_src_clause));
  ASSIGN_OR_RETURN(TablePtr, table, ctx.GetTable(merge.TargetTable()));
  const Schema& schema = table->GetSchema();
  last_dml_table_ = merge.TargetTable();
  ScopedEagerExecutionTimer eager_timer(*this);
  const Str& tgt_qual =
      merge.TargetAlias().empty() ? merge.TargetTable() : merge.TargetAlias();

  optional<QueryMemoryGrant> owned_grant;
  OocQueryMetrics ooc_metrics;
  optional<OocQueryScope> ooc_scope;
  QueryMemoryGrant* grant = nullptr;
  if (OocQueryScope* cur = OocQueryScope::CurrentScope();
      cur != nullptr && cur->Grant() != nullptr) {
    grant = cur->Grant();
  } else {
    constexpr size_t kMergePreferredGrantBytes = size_t{256} << 20;
    constexpr size_t kMergeMinGrantBytes = size_t{64} << 10;
    const size_t preferred =
        PipelineGrantRequestBytes(kMergePreferredGrantBytes);
    optional<uint64_t> wait_ms;
    if (const int64_t deadline_ns = ctx.txn_.StatementDeadlineNs();
        deadline_ns != 0) {
      const int64_t now_ns =
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now().time_since_epoch())
              .count();
      const uint64_t rem_ns = deadline_ns > now_ns
                                  ? static_cast<uint64_t>(deadline_ns - now_ns)
                                  : 0U;
      const uint64_t rem_ms =
          rem_ns > 0 ? ((rem_ns - 1U) / 1'000'000U) + 1U : 0U;
      wait_ms =
          std::min(rem_ms, QueryMemoryCoordinator::WaitTimeoutMsFromEnv());
    }
    auto acquired = QueryMemoryCoordinator::Global().AcquireGrant(
        preferred, kMergeMinGrantBytes, wait_ms);
    if (!acquired.HasValue()) {
      RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
      return Fail(&last_error_, acquired.GetStatus().GetCode(),
                  acquired.GetStatus().GetMessage());
    }
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    owned_grant.emplace(acquired.MoveValue());
    ooc_scope.emplace(&ooc_metrics, &*owned_grant);
    grant = &*owned_grant;
  }
  const auto consumer_guard = grant->TrackActiveConsumer();
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const size_t store_budget =
      std::max<size_t>(size_t{16} << 10, grant->OperatorBudgetBytes() / 4);
  SpillStore spill_store;

  Plan src_plan;
  {
    NestedPrepareState nested(*this);
    RETURN_IF_FAIL(BuildSelectPlan(
        ctx, std::make_unique<SelectStatement>(*merge.Source()), &src_plan));
  }
  if (src_plan == nullptr) {
    return StatusError(SC::kInvalidArgument, "MERGE source produced no plan");
  }
  const Schema& raw_src_schema = src_plan->GetSchema();
  const Str src_alias = !merge.SourceAlias().empty() ? merge.SourceAlias()
                        : IdEq(tgt_qual, "__merge_source")
                            ? "__merge_source_src"
                            : "__merge_source";
  const Schema src_schema = rd::QualifySchema(raw_src_schema, src_alias);
  // Keep source-qualified refs; strip target qualifier; reject ambiguous refs.
  std::function<StatusOr<Expr>(const Expr&)> rebind =
      [&](const Expr& e) -> StatusOr<Expr> {
    if (!e) {
      return e;
    }
    if (e->Type() != TT::kColumnValue) {
      return TryMapChildren(e, rebind);
    }
    const CN& n = e->AsColumnValue().GetColumnName();
    if (!n.schema.empty()) {
      const bool is_s = IdEq(n.schema, src_alias),
                 is_t = IdEq(n.schema, tgt_qual);
      if (is_s && is_t) {
        return InvArg("MERGE column qualifier " + n.schema +
                      " is ambiguous (matches both the target and the source)");
      }
      return (!is_s && is_t) ? ColumnValueExp(CN("", n.name)) : e;
    }
    if (n.name.empty()) {
      return e;
    }
    const int si = FindCol(src_schema, n.name), ti = FindCol(schema, n.name);
    if (si >= 0 && ti >= 0) {
      return InvArg("MERGE condition column " + n.name +
                    " is ambiguous (present in both the target and the "
                    "source)");
    }
    return si >= 0 ? ColumnValueExp(CN(src_alias, n.name)) : e;
  };
  ASSIGN_OR_RETURN(Expr, on_cond, rebind(merge.OnCondition()));
  vector<MergeWhenClause> bound_clauses;
  bound_clauses.reserve(clauses.size());
  bool has_matched_write = false;
  for (const MergeWhenClause& c : clauses) {
    MergeWhenClause b;
    b.match_type = c.match_type;
    if (c.match_type == MergeWhenClause::MatchType::kMatched &&
        In(c.action.kind, MergeActionKind::kUpdate, MergeActionKind::kDelete)) {
      has_matched_write = true;
    }
    ASSIGN_OR_RETURN(Expr, bc, rebind(c.condition));
    b.condition = std::move(bc);
    b.action.kind = c.action.kind;
    b.action.insert_columns = c.action.insert_columns;
    vector<bool> seen(schema.ColumnCount(), false);
    for (const auto& [tgt, val] : c.action.set_clause) {
      const int ti = FindCol(schema, tgt.name);
      if (ti < 0) {
        return Status(SC::kNotExists,
                      "MERGE UPDATE SET target not found: " + tgt.name);
      }
      if (seen[static_cast<size_t>(ti)]) {
        return InvArg("UPDATE SET target appears more than once: " + tgt.name);
      }
      seen[static_cast<size_t>(ti)] = true;
      ASSIGN_OR_RETURN(Expr, bv, rebind(val));
      b.action.set_clause.emplace_back(
          CN("", schema.GetColumn(static_cast<size_t>(ti)).Name().name),
          std::move(bv));
    }
    for (const Expr& val : c.action.insert_values) {
      ASSIGN_OR_RETURN(Expr, bv, rebind(val));
      b.action.insert_values.push_back(std::move(bv));
    }
    bound_clauses.push_back(std::move(b));
  }

  auto merge_oom = [&] {
    return Fail(&last_error_, SC::kMemoryLimitExceeded,
                "MERGE exceeds query memory budget");
  };
  SpillableStore pending_upd(
      MakeMergeStoreOptions(&spill_store, grant, store_budget, force_spill));
  SpillableStore pending_del(
      MakeMergeStoreOptions(&spill_store, grant, store_budget, force_spill));
  SpillableStore pending_ins(
      MakeMergeStoreOptions(&spill_store, grant, store_budget, force_spill));
  auto queue_action = [&](const Row& cur, const RowPosition& pos,
                          const MergeAction& act, const Scope& sc) -> Status {
    if (act.kind == MergeActionKind::kDelete) {
      return pending_del.AppendRow(EncodeDeletePosRow(pos), pos);
    }
    if (act.kind != MergeActionKind::kUpdate) {
      return kOk;
    }
    Row upd = cur;
    for (const auto& [col_name, expr] : act.set_clause) {
      const auto ti = static_cast<size_t>(FindCol(schema, col_name.name));
      const Column& col = schema.GetColumn(static_cast<slot_t>(ti));
      if (IsColDefault(expr)) {
        upd.values_[ti] = ColDefault(col);
        continue;
      }
      ASSIGN_OR_RETURN(Value, val, EvalExpr(expr, sc, ctx));
      RETURN_IF_FAIL(CoerceColValue(col, &val));
      upd.values_[ti] = std::move(val);
    }
    return pending_upd.AppendRow(upd, pos);
  };
  auto build_ins = [&](const MergeAction& act,
                       const Scope& sc) -> StatusOr<Row> {
    const auto& cols = act.insert_columns;
    if (!cols.empty() && cols.size() != act.insert_values.size()) {
      return InvArg("MERGE INSERT column list and VALUES count differ");
    }
    if (cols.size() > schema.ColumnCount()) {
      return InvArg("MERGE INSERT column list exceeds the target schema");
    }
    if (cols.empty() && act.insert_values.size() > schema.ColumnCount()) {
      return InvArg("MERGE INSERT value count exceeds the target schema");
    }
    vector<Value> vals = SeedDefaultRow(schema);
    vector<bool> spec(schema.ColumnCount(), false);
    for (size_t i = 0; i < act.insert_values.size(); ++i) {
      size_t off = i;
      if (!cols.empty()) {
        const int ti = FindCol(schema, cols[i]);
        if (ti < 0) {
          return Status(SC::kNotExists,
                        "MERGE INSERT target column not found: " + cols[i]);
        }
        off = static_cast<size_t>(ti);
        if (spec[off]) {
          return InvArg("duplicate MERGE INSERT column: " + cols[i]);
        }
      }
      ASSIGN_OR_RETURN(Value, val, EvalExpr(act.insert_values[i], sc, ctx));
      RETURN_IF_FAIL(
          CoerceColValue(schema.GetColumn(static_cast<slot_t>(off)), &val));
      vals[off] = std::move(val);
      spec[off] = true;
    }
    return Row(std::move(vals));
  };
  auto queue_insert_if_eligible = [&](const Row& src_row) -> Status {
    if (ins_clause == nullptr) {
      return kOk;
    }
    const Scope ss = MakeScope(&src_row, &src_schema);
    ASSIGN_OR_RETURN(bool, ok, EvalCond(ins_clause->condition, ss, ctx));
    if (!ok) {
      return kOk;
    }
    ASSIGN_OR_RETURN(Row, ins, build_ins(ins_clause->action, ss));
    return pending_ins.AppendRow(ins);
  };
  auto queue_by_source_if_eligible = [&](const Row& tgt_row,
                                         const RowPosition& pos) -> Status {
    if (by_src_clause == nullptr) {
      return kOk;
    }
    const Scope ts = MakeScope(&tgt_row, &schema);
    ASSIGN_OR_RETURN(bool, ok, EvalCond(by_src_clause->condition, ts, ctx));
    return ok ? queue_action(tgt_row, pos, by_src_clause->action, ts) : kOk;
  };
  auto multi_match_err = [&] {
    return InvArg(
        merge.DesugaredFromUpdate()
            ? "UPDATE ... FROM attempted to update the same target row "
              "more than once (matched multiple source rows)"
            : "MERGE attempted to UPDATE or DELETE the same target row "
              "more than once (matched multiple source rows)");
  };

  // Lower MERGE matching as a canonical join (+ sort by target RowPosition for
  // multi-match detection) through OptimizeLogical + PipelineLowering.
  const Str pid_col =
      UniqueInternalColName("__merge_tgt_pid", schema, raw_src_schema);
  const Str slot_col =
      UniqueInternalColName("__merge_tgt_slot", schema, raw_src_schema);
  const Str src_present_col =
      UniqueInternalColName("__merge_src_present", schema, raw_src_schema);
  TableStatistics tgt_stats(schema);
  if (database_ != nullptr) {
    if (auto st = database_->GetStatistics(ctx, merge.TargetTable());
        st.HasValue()) {
      tgt_stats = st.Value();
    }
  }
  auto tgt_scan = make_shared<FullScanPlan>(
      *table, std::move(tgt_stats), std::numeric_limits<size_t>::max(),
      /*lock_rows=*/true, /*wait_for_write_intent=*/true);
  tgt_scan->SetEmitRowPositionColumns(pid_col, slot_col);

  vector<NE> src_proj;
  src_proj.reserve(raw_src_schema.ColumnCount() + 1);
  for (size_t i = 0; i < raw_src_schema.ColumnCount(); ++i) {
    const CN& col_cn = raw_src_schema.GetColumn(i).Name();
    src_proj.emplace_back(col_cn.name, ColumnValueExp(col_cn));
  }
  src_proj.emplace_back(src_present_col, ConstantValueExp(Value(int64_t{1})));
  Plan src_with_present =
      make_shared<ProjectionPlan>(std::move(src_plan), std::move(src_proj));

  std::function<StatusOr<Expr>(const Expr&)> qualify_join =
      [&](const Expr& e) -> StatusOr<Expr> {
    if (!e) {
      return e;
    }
    if (e->Type() != TT::kColumnValue) {
      return TryMapChildren(e, qualify_join);
    }
    const CN& n = e->AsColumnValue().GetColumnName();
    if (n.schema.empty() && !n.name.empty()) {
      return ColumnValueExp(CN(tgt_qual, n.name));
    }
    return e;
  };
  ASSIGN_OR_RETURN(Expr, join_on, qualify_join(on_cond));
  if (!join_on) {
    join_on = ConstantValueExp(Value(true));
  }

  const size_t tgt_w = schema.ColumnCount();
  const size_t src_w = raw_src_schema.ColumnCount();
  Plan tgt_plan = make_shared<RelationRenamePlan>(std::move(tgt_scan), tgt_qual,
                                                  Str(schema.Name()));
  Plan src_named_plan = make_shared<RelationRenamePlan>(
      std::move(src_with_present), src_alias, Str(raw_src_schema.Name()));

  LogicalPlanBuilder builder;
  LogicalNodePtr tgt_node = builder.Derived(tgt_qual, std::move(tgt_plan));
  LogicalNodePtr src_node =
      builder.Derived(src_alias, std::move(src_named_plan));
  const bool need_tgt = (ins_clause != nullptr);
  const bool need_src = (by_src_clause != nullptr);
  const cascades::LogicalOperator jop =
      (need_tgt || need_src) ? cascades::LogicalOperator::kOuterJoin
                             : cascades::LogicalOperator::kJoin;
  const uint8_t jtype = (need_tgt && need_src) ? 2 : need_tgt ? 1 : 0;
  LogicalNodePtr root = builder.Join(std::move(tgt_node), std::move(src_node),
                                     jop, jtype, std::move(join_on));
  // Fix output column order regardless of join commutativity or
  // normalize_right_outer_join rewriting RIGHT OUTER to LEFT OUTER.
  vector<NE> out_proj;
  out_proj.reserve(tgt_w + 2 + src_w + 1);
  for (size_t i = 0; i < tgt_w; ++i) {
    const Str& name = schema.GetColumn(i).Name().name;
    out_proj.emplace_back(name, ColumnValueExp(CN(tgt_qual, name)));
  }
  out_proj.emplace_back(pid_col, ColumnValueExp(CN(tgt_qual, pid_col)));
  out_proj.emplace_back(slot_col, ColumnValueExp(CN(tgt_qual, slot_col)));
  for (size_t i = 0; i < src_w; ++i) {
    const Str& name = raw_src_schema.GetColumn(i).Name().name;
    out_proj.emplace_back(name, ColumnValueExp(CN(src_alias, name)));
  }
  out_proj.emplace_back(src_present_col,
                        ColumnValueExp(CN(src_alias, src_present_col)));
  root = builder.Project(std::move(root), std::move(out_proj), "merge_project");
  if (has_matched_write) {
    root = builder.Sort(std::move(root),
                        {{pid_col, ColumnValueExp(CN("", pid_col))},
                         {slot_col, ColumnValueExp(CN("", slot_col))}},
                        {true, true}, {false, false});
  }
  ASSIGN_OR_RETURN(LogicalOptimizeResult, opt_res,
                   Optimizer::OptimizeLogical(builder.Finish(std::move(root)),
                                              ctx, BuildOptimizerOptions()));
  PipelineLoweringOptions pipe_opts;
  pipe_opts.requested_dop = PipelineLoweringOptions::kAutoDop;
  pipe_opts.capture_explain = capture_pipeline_explain_;
  pipe_opts.subquery_executor = inputs;
  ASSIGN_OR_RETURN(
      Executor, join_exec,
      PipelineLowering::LowerToExecutor(opt_res.plan, ctx, pipe_opts));

  const size_t pid_idx = tgt_w;
  const size_t slot_idx = tgt_w + 1;
  const size_t src_start = tgt_w + 2;
  const size_t src_present_idx = src_start + src_w;
  const size_t expected_width = src_present_idx + 1;
  bool has_prev_pos = false;
  RowPosition prev_pos;
  bool prev_acted = false;
  DataChunk batch;
  while (join_exec->NextBatch(&batch) != 0) {
    RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
    if (batch.ColumnCount() != expected_width) {
      return StatusError(SC::kCorrupt, "unexpected MERGE join output width");
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      Row full = batch.RowAt(i);
      const bool tgt_present =
          !full.values_[pid_idx].IsNull() && !full.values_[slot_idx].IsNull();
      const bool src_present = !full.values_[src_present_idx].IsNull();
      if (!tgt_present) {
        vector<Value> svals;
        svals.reserve(src_w);
        for (size_t c = 0; c < src_w; ++c) {
          svals.push_back(std::move(full.values_[src_start + c]));
        }
        RETURN_IF_FAIL(queue_insert_if_eligible(Row(std::move(svals))));
        continue;
      }
      const RowPosition pos(
          std::bit_cast<uint64_t>(full.values_[pid_idx].value.int_value),
          static_cast<slot_t>(full.values_[slot_idx].value.int_value));
      vector<Value> tvals;
      tvals.reserve(tgt_w);
      for (size_t c = 0; c < tgt_w; ++c) {
        tvals.push_back(std::move(full.values_[c]));
      }
      const Row tgt_row(std::move(tvals));
      if (!src_present) {
        RETURN_IF_FAIL(queue_by_source_if_eligible(tgt_row, pos));
        continue;
      }
      if (!has_prev_pos || pos != prev_pos) {
        has_prev_pos = true;
        prev_pos = pos;
        prev_acted = false;
      }
      vector<Value> svals;
      svals.reserve(src_w);
      for (size_t c = 0; c < src_w; ++c) {
        svals.push_back(std::move(full.values_[src_start + c]));
      }
      const Row src_row(std::move(svals));
      const Scope ss = MakeScope(&src_row, &src_schema);
      const Scope ts = MakeScope(&tgt_row, &schema, &ss);
      for (const MergeWhenClause& c : bound_clauses) {
        if (c.match_type != MergeWhenClause::MatchType::kMatched) {
          continue;
        }
        ASSIGN_OR_RETURN(bool, ok, EvalCond(c.condition, ts, ctx));
        if (!ok) {
          continue;
        }
        if (In(c.action.kind, MergeActionKind::kUpdate,
               MergeActionKind::kDelete)) {
          if (prev_acted) {
            return multi_match_err();
          }
          prev_acted = true;
          RETURN_IF_FAIL(queue_action(tgt_row, pos, c.action, ts));
        }
        break;
      }
    }
  }
  RETURN_IF_FAIL(join_exec->GetStatus());

  RETURN_IF_FAIL(pending_del.Seal());
  RETURN_IF_FAIL(pending_upd.Seal());
  RETURN_IF_FAIL(pending_ins.Seal());

  // Apply deletes, then updates, then inserts, enforcing FK NO ACTION edges.
  ASSIGN_OR_RETURN(vector<RefFK>, ref_checks,
                   ResolveReferencedByChecks(database_, ctx, *table));
  ASSIGN_OR_RETURN(vector<FK>, fk_checks, ResolveForeignKeyChecks(ctx, *table));
  ASSIGN_OR_RETURN(vector<CheckConstraintCheck>, check_checks,
                   DecodeTableCheckConstraints(*table));
  const Str tgt_lower = Low(schema.Name());
  auto is_self = [&](const Table* o) {
    return o != nullptr &&
           (o == table.get() || Low(o->GetSchema().Name()) == tgt_lower);
  };
  const bool has_self_fk =
      rg::any_of(fk_checks, [&](const FK& chk) { return is_self(chk.parent); });
  const bool need_pre_images = !ref_checks.empty() || has_self_fk;

  vector<ForeignKeyCounts> fk_counts(fk_checks.size());
  auto seed_fks = [&](bool self_only) -> Status {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const auto& chk = fk_checks[c];
      if (self_only && !is_self(chk.parent)) {
        continue;
      }
      const auto poffs =
          EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
      ASSIGN_OR_RETURN(ForeignKeyCounts, cnt,
                       BuildForeignKeyCounts(*chk.parent, ctx.txn_, poffs));
      fk_counts[c] = std::move(cnt);
    }
    return kOk;
  };
  auto adjust_fk = [&](size_t c, const Row& r, bool inc) -> Status {
    const auto poffs = EffectiveFkOffsets(fk_checks[c].parent_offset,
                                          fk_checks[c].parent_offsets);
    if (!FkOffsetsInRange(poffs, r.Count())) {
      return kOk;
    }
    const Value k = ForeignKeyTupleValue(r, poffs);
    return k.IsNull() ? kOk
                      : (inc ? fk_counts[c].IncrementKey(k)
                             : fk_counts[c].DecrementKey(k));
  };
  auto check_child_fks = [&](SV op, const Row& r,
                             bool allow_self_key) -> Status {
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      const auto& chk = fk_checks[c];
      const auto coffs =
          EffectiveFkOffsets(chk.child_offset, chk.child_offsets);
      const auto poffs =
          EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
      if (!FkOffsetsInRange(coffs, r.Count())) {
        continue;
      }
      const Value key = ForeignKeyTupleValue(r, coffs);
      if (allow_self_key && is_self(chk.parent) && !key.IsNull() &&
          FkOffsetsInRange(poffs, r.Count())) {
        const Value pk = ForeignKeyTupleValue(r, poffs);
        if (!pk.IsNull() && ForeignKeyString(pk) == ForeignKeyString(key)) {
          continue;
        }
      }
      ASSIGN_OR_RETURN(bool, viol, IsForeignKeyViolation(fk_counts[c], key));
      if (viol) {
        return MergeFkError(op, schema.Name(), "references",
                            chk.parent->GetSchema().Name());
      }
    }
    return kOk;
  };

  int64_t deleted_rows = 0;
  int64_t non_delete_rows = 0;
  const auto merge_result = [&] {
    last_merge_deleted_rows_ = static_cast<uint64_t>(deleted_rows);
    return TagResult(merge.DesugaredFromUpdate() ? "Update Rows" : "Merge Rows",
                     deleted_rows + non_delete_rows);
  };
  if (!need_pre_images) {
    DataChunk scratch;
    if (!pending_del.Empty()) {
      RETURN_IF_FAIL(pending_del.ResetCursor());
      while (true) {
        const DataChunk* chunk = nullptr;
        ASSIGN_OR_RETURN(bool, got,
                         pending_del.NextChunkView(&chunk, &scratch));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        for (size_t i = 0; i < chunk->Size(); ++i) {
          if (Status st = table->Delete(ctx.txn_, chunk->PositionAt(i));
              st != kOk) {
            return MergeOpError("MERGE DELETE", schema.Name(), st);
          }
          ++deleted_rows;
        }
      }
      pending_del.Reset();
    }
    RETURN_IF_FAIL(seed_fks(false));
    if (!pending_upd.Empty()) {
      RETURN_IF_FAIL(pending_upd.ResetCursor());
      while (true) {
        const DataChunk* chunk = nullptr;
        ASSIGN_OR_RETURN(bool, got,
                         pending_upd.NextChunkView(&chunk, &scratch));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        for (size_t i = 0; i < chunk->Size(); ++i) {
          const Row upd = chunk->RowAt(i);
          if (!check_checks.empty()) {
            RETURN_IF_FAIL(EvaluateCheckConstraints(check_checks, upd, schema,
                                                    schema.Name()));
          }
          RETURN_IF_FAIL(check_child_fks("MERGE UPDATE", upd, false));
          if (auto res = table->Update(ctx.txn_, chunk->PositionAt(i), upd);
              !res) {
            return MergeOpError("MERGE UPDATE", schema.Name(), res.GetStatus());
          }
          ++non_delete_rows;
        }
      }
      pending_upd.Reset();
    }
    if (!pending_ins.Empty()) {
      RETURN_IF_FAIL(pending_ins.ResetCursor());
      while (true) {
        const DataChunk* chunk = nullptr;
        ASSIGN_OR_RETURN(bool, got,
                         pending_ins.NextChunkView(&chunk, &scratch));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(ctx.txn_.CheckStatementTimeout());
        for (size_t i = 0; i < chunk->Size(); ++i) {
          const Row ins = chunk->RowAt(i);
          if (!check_checks.empty()) {
            RETURN_IF_FAIL(EvaluateCheckConstraints(check_checks, ins, schema,
                                                    schema.Name()));
          }
          RETURN_IF_FAIL(check_child_fks("MERGE INSERT", ins, true));
          RETURN_IF_FAIL(table->Insert(ctx.txn_, ins).GetStatus());
          ++non_delete_rows;
        }
      }
      pending_ins.Reset();
    }
    return merge_result();
  }

  QueryMemoryGrant::LocalBatchCache fk_charge(
      grant,
      std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                       std::max<size_t>(size_t{64} << 10, store_budget)));
  vector<RowPosition> del_vec;
  vector<pair<RowPosition, Row>> upd_vec;
  vector<Row> ins_vec;
  DataChunk fk_scratch;
  if (!pending_del.Empty()) {
    RETURN_IF_FAIL(pending_del.ResetCursor());
    while (true) {
      const DataChunk* chunk = nullptr;
      ASSIGN_OR_RETURN(bool, got,
                       pending_del.NextChunkView(&chunk, &fk_scratch));
      if (!got) {
        break;
      }
      for (size_t i = 0; i < chunk->Size(); ++i) {
        if (!fk_charge.Reserve(sizeof(RowPosition))) {
          return merge_oom();
        }
        del_vec.push_back(chunk->PositionAt(i));
      }
    }
    pending_del.Reset();
  }
  if (!pending_upd.Empty()) {
    RETURN_IF_FAIL(pending_upd.ResetCursor());
    while (true) {
      const DataChunk* chunk = nullptr;
      ASSIGN_OR_RETURN(bool, got,
                       pending_upd.NextChunkView(&chunk, &fk_scratch));
      if (!got) {
        break;
      }
      for (size_t i = 0; i < chunk->Size(); ++i) {
        Row upd = chunk->RowAt(i);
        if (!fk_charge.Reserve(sizeof(RowPosition) + EstimateRowBytes(upd))) {
          return merge_oom();
        }
        upd_vec.emplace_back(chunk->PositionAt(i), std::move(upd));
      }
    }
    pending_upd.Reset();
  }
  if (!pending_ins.Empty()) {
    RETURN_IF_FAIL(pending_ins.ResetCursor());
    while (true) {
      const DataChunk* chunk = nullptr;
      ASSIGN_OR_RETURN(bool, got,
                       pending_ins.NextChunkView(&chunk, &fk_scratch));
      if (!got) {
        break;
      }
      for (size_t i = 0; i < chunk->Size(); ++i) {
        Row ins = chunk->RowAt(i);
        if (!fk_charge.Reserve(EstimateRowBytes(ins))) {
          return merge_oom();
        }
        ins_vec.push_back(std::move(ins));
      }
    }
    pending_ins.Reset();
  }

  auto read_pre_rows = [&](const auto& positions, vector<Row>* out) -> Status {
    for (const auto& item : positions) {
      const RowPosition& pos = [&]() -> const RowPosition& {
        if constexpr (std::is_same_v<std::decay_t<decltype(item)>,
                                     RowPosition>) {
          return item;
        } else {
          return item.first;
        }
      }();
      ASSIGN_OR_RETURN(Row, cur, table->Read(ctx.txn_, pos, true));
      if (!fk_charge.Reserve(EstimateRowBytes(cur))) {
        return merge_oom();
      }
      out->push_back(std::move(cur));
    }
    return kOk;
  };
  vector<Row> upd_pre;
  RETURN_IF_FAIL(read_pre_rows(upd_vec, &upd_pre));
  auto check_rev_fk = [&](SV op, bool is_del,
                          const vector<Row>& pre) -> Status {
    for (const RefFK& chk : ref_checks) {
      const auto poffs =
          EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
      const auto coffs =
          EffectiveFkOffsets(chk.child_offset, chk.child_offsets);
      std::unordered_set<Str> supplied;
      std::unordered_map<Str, int64_t> vacated;
      auto record_keys = [&](const auto& rows, bool supply) {
        for (const auto& item : rows) {
          const Row& r = [&]() -> const Row& {
            if constexpr (std::is_same_v<std::decay_t<decltype(item)>, Row>) {
              return item;
            } else {
              return item.second;
            }
          }();
          if (FkOffsetsInRange(poffs, r.Count())) {
            const Value k = ForeignKeyTupleValue(r, poffs);
            if (!k.IsNull()) {
              if (supply) {
                supplied.insert(ForeignKeyString(k));
              } else {
                ++vacated[ForeignKeyString(k)];
              }
            }
          }
        }
      };
      if (is_del) {
        record_keys(pre, false);
      }
      record_keys(upd_vec, true);
      if (!is_del) {
        for (size_t i = 0; i < upd_vec.size(); ++i) {
          const Row& upd = upd_vec[i].second;
          if (FkOffsetsInRange(poffs, upd.Count()) &&
              FkOffsetsInRange(poffs, pre[i].Count())) {
            const Value ok = ForeignKeyTupleValue(pre[i], poffs);
            if (!ok.IsNull() && !(ForeignKeyTupleValue(upd, poffs) == ok)) {
              ++vacated[ForeignKeyString(ok)];
            }
          }
        }
      }
      record_keys(ins_vec, true);
      std::erase_if(
          vacated, [&](const auto& kv) { return supplied.contains(kv.first); });
      if (vacated.empty()) {
        continue;
      }
      if (!FkOffsetsInRange(poffs, schema.ColumnCount())) {
        return StatusError(SC::kCorrupt,
                           "referenced key offset exceeds target schema width");
      }
      if (!ParentKeyIsUnique(*table, poffs)) {
        if (is_del) {
          for (const Row& r : upd_pre) {
            if (FkOffsetsInRange(poffs, r.Count())) {
              const Value k = ForeignKeyTupleValue(r, poffs);
              if (!k.IsNull()) {
                if (auto it = vacated.find(ForeignKeyString(k));
                    it != vacated.end()) {
                  ++it->second;
                }
              }
            }
          }
        }
        RETURN_IF_FAIL(
            CancelVacatedKeysByTableScan(*table, ctx.txn_, poffs, &vacated));
        if (vacated.empty()) {
          continue;
        }
      }
      const bool self_ref = is_self(chk.child);
      ASSIGN_OR_RETURN(
          optional<Str>, ref,
          FindReferencedParentKey(
              *chk.child, ctx.txn_, coffs,
              [&](const auto& emit) -> Status {
                for (size_t i = 0; i < pre.size(); ++i) {
                  if (!is_del &&
                      !FkOffsetsInRange(poffs, upd_vec[i].second.Count())) {
                    continue;
                  }
                  if (FkOffsetsInRange(poffs, pre[i].Count())) {
                    const Value k = ForeignKeyTupleValue(pre[i], poffs);
                    if (!k.IsNull() && vacated.contains(ForeignKeyString(k))) {
                      RETURN_IF_FAIL(emit(k));
                    }
                  }
                }
                return kOk;
              },
              [&](const auto& emit) -> Status {
                if (is_del) {
                  for (const RowPosition& p : del_vec) {
                    RETURN_IF_FAIL(emit(p));
                  }
                }
                if (self_ref) {
                  for (const auto& [p, u] : upd_vec) {
                    RETURN_IF_FAIL(emit(p));
                  }
                }
                return kOk;
              }));
      auto hits = [&](const Row& r) {
        if (!FkOffsetsInRange(coffs, r.Count())) {
          return false;
        }
        const Value ck = ForeignKeyTupleValue(r, coffs);
        return !ck.IsNull() && vacated.contains(ForeignKeyString(ck));
      };
      if (ref || (self_ref &&
                  (rg::any_of(upd_vec,
                              [&](const auto& p) { return hits(p.second); }) ||
                   (is_del && rg::any_of(ins_vec, hits))))) {
        return MergeFkError(op, schema.Name(), "referenced by",
                            chk.child->GetSchema().Name());
      }
    }
    return kOk;
  };
  if (!del_vec.empty()) {
    if (!ref_checks.empty()) {
      vector<Row> del_pre;
      RETURN_IF_FAIL(read_pre_rows(del_vec, &del_pre));
      RETURN_IF_FAIL(check_rev_fk("MERGE DELETE", true, del_pre));
    }
    for (const RowPosition& pos : del_vec) {
      if (Status st = table->Delete(ctx.txn_, pos); st != kOk) {
        return MergeOpError("MERGE DELETE", schema.Name(), st);
      }
      ++deleted_rows;
    }
  }
  RETURN_IF_FAIL(seed_fks(false));
  if (!upd_vec.empty()) {
    if (!ref_checks.empty()) {
      RETURN_IF_FAIL(check_rev_fk("MERGE UPDATE", false, upd_pre));
    }
    // Adjust self-FK multisets to statement-end state; re-seed post-update.
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      if (!is_self(fk_checks[c].parent)) {
        continue;
      }
      for (size_t i = 0; i < upd_vec.size(); ++i) {
        RETURN_IF_FAIL(adjust_fk(c, upd_pre[i], false));
        RETURN_IF_FAIL(adjust_fk(c, upd_vec[i].second, true));
      }
      for (const Row& ins : ins_vec) {
        RETURN_IF_FAIL(adjust_fk(c, ins, true));
      }
    }
    for (auto& [pos, upd] : upd_vec) {
      if (!check_checks.empty()) {
        RETURN_IF_FAIL(
            EvaluateCheckConstraints(check_checks, upd, schema, schema.Name()));
      }
      RETURN_IF_FAIL(check_child_fks("MERGE UPDATE", upd, false));
      if (auto res = table->Update(ctx.txn_, pos, upd); !res) {
        return MergeOpError("MERGE UPDATE", schema.Name(), res.GetStatus());
      }
      ++non_delete_rows;
    }
    RETURN_IF_FAIL(seed_fks(true));
  }
  for (const Row& ins : ins_vec) {
    if (!check_checks.empty()) {
      RETURN_IF_FAIL(
          EvaluateCheckConstraints(check_checks, ins, schema, schema.Name()));
    }
    RETURN_IF_FAIL(check_child_fks("MERGE INSERT", ins, true));
    RETURN_IF_FAIL(table->Insert(ctx.txn_, ins).GetStatus());
    ++non_delete_rows;
    for (size_t c = 0; c < fk_checks.size(); ++c) {
      if (is_self(fk_checks[c].parent)) {
        RETURN_IF_FAIL(adjust_fk(c, ins, true));
      }
    }
  }
  return merge_result();
}
StatusOr<Expr> SqlEngine::DecorateDmlWhere(Txn& ctx, const Expr& expr) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() != TT::kQueryExp) {
    return TryMapChildren(
        expr, [&](const Expr& c) { return DecorateDmlWhere(ctx, c); },
        /*cmp_text=*/true);
  }
  const QueryExpression& q = expr->AsQueryExpression();
  if (q.Query() && !q.Query()->WithQueries().empty()) {
    return StatusError(
        SC::kNotImplemented,
        "WITH clauses under subquery in DML statement are not supported");
  }
  return expr;
}

ExecOr SqlEngine::ExecuteCreateTable(
    Txn& ctx, const CreateTableStatement& create,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  const Str& name = create.TableName();
  last_dml_table_ = name;
  const Str lowered = Low(name);
  RETURN_IF_FAIL(CheckNotReservedTempName(lowered, &last_error_));
  const uint64_t db_id = database_->CatalogInstanceId();
  const bool is_temp = create.IsTemp();
  const Str target =
      is_temp ? MakeTempTablePhysicalName(TempTableSessionScope(), name) : name;
  const optional<Str> prev_temp =
      is_temp ? ResolveSessionTempTable(db_id, name) : nullopt;
  auto drop_target = [&](bool unreg_proto) {
    return prev_temp
               ? DropTempTable(database_, ctx, db_id, name, lowered, *prev_temp,
                               unreg_proto)
               : DropPersistentTable(database_, ctx, db_id, name, unreg_proto);
  };
  // Defer OR REPLACE drop for CTAS so self-referencing CTAS reads the old rows.
  bool replace = false;
  if (is_temp) {
    if (HasTempView(lowered)) {
      return TagOrFail(create.IfNotExists(), "CREATE TABLE", &last_error_,
                       SC::kAlreadyExists, "view " + name + " already exists");
    }
    if (prev_temp && (create.IfNotExists() || !create.OrReplace())) {
      return TagOrFail(create.IfNotExists(), "CREATE TABLE", &last_error_,
                       SC::kAlreadyExists, "table " + name + " already exists");
    }
    replace = prev_temp.has_value();
  } else if (create.IfNotExists() || create.OrReplace()) {
    const bool has_tbl = database_->GetTable(ctx, name).HasValue();
    if (create.IfNotExists() &&
        (has_tbl || database_->GetViewDefinition(ctx, name).HasValue())) {
      return TagResult("CREATE TABLE");
    }
    replace = has_tbl;
  }
  const bool drop_existing = replace && create.IsAsSelect();
  if (replace && !drop_existing) {
    RETURN_IF_FAIL(drop_target(false));
  }
  DerivedTableInput input;
  vector<Column> columns =
      create.IsAsSelect() ? vector<Column>{} : create.Columns();
  if (create.IsAsSelect()) {
    RETURN_IF_FAIL(input.Stage(ctx, *create.AsQuery(), inputs,
                               create.Columns().empty(), &last_error_));
    const auto& mat_schema = input.schema;
    if (!create.Columns().empty()) {
      if (mat_schema.ColumnCount() != create.Columns().size()) {
        return FailInvCode(&last_error_,
                           "CREATE TABLE column count (" +
                               to_string(create.Columns().size()) +
                               ") does not match SELECT column count (" +
                               to_string(mat_schema.ColumnCount()) + ")");
      }
      columns = create.Columns();
      if (CompliancePrimaryKeyMode() &&
          columns[0].GetConstraint().ctype == Constraint::kNothing) {
        columns[0] =
            columns[0].WithConstraint(Constraint(Constraint::kPrimaryKey));
      }
    } else {
      ASSIGN_OR_RETURN(
          vector<Column>, inferred,
          InferDerivedColumns(input, CompliancePrimaryKeyMode(), &last_error_,
                              create.AsQuery().get()));
      columns = std::move(inferred);
    }
  }
  vector<TableForeignKey> resolved_fks;
  resolved_fks.reserve(create.ForeignKeys().size());
  for (const ForeignKeyDef& fk : create.ForeignKeys()) {
    Str pt = fk.parent_table;
    if (!is_temp) {
      if (ResolveSessionTempTable(db_id, pt)) {
        return FailInv(&last_error_,
                       "persistent table cannot have FOREIGN KEY referencing "
                       "temporary table " +
                           pt);
      }
    } else {
      if (Low(pt) == lowered) {
        pt = target;
      } else if (const auto tp = ResolveSessionTempTable(db_id, pt)) {
        pt = *tp;
      }
    }
    resolved_fks.push_back(TableForeignKey{
        .name = fk.name,
        .child_columns = fk.child_columns,
        .parent_table = std::move(pt),
        .parent_columns = fk.parent_columns,
        .enforced = fk.enforced,
    });
  }
  if (!resolved_fks.empty()) {
    const Schema preview_schema(target, columns);
    for (const TableForeignKey& fk : resolved_fks) {
      const Schema* parent_sc = &preview_schema;
      TablePtr parent_holder;
      if (!IdEq(fk.parent_table, target)) {
        auto p_or = ctx.GetTable(fk.parent_table);
        if (!p_or.HasValue()) {
          if (p_or.GetStatus() == Status::kNotExists) {
            return FailInvCode(
                &last_error_,
                "FOREIGN KEY references missing table " + fk.parent_table);
          }
          last_error_ = Str(p_or.GetStatus().GetMessage());
          return p_or.GetStatus();
        }
        if (!p_or.Value()) {
          return FailInvCode(
              &last_error_,
              "FOREIGN KEY references missing table " + fk.parent_table);
        }
        parent_holder = p_or.MoveValue();
        parent_sc = &parent_holder->GetSchema();
      }
      if (fk.child_columns.size() != fk.parent_columns.size()) {
        return FailInvCode(&last_error_,
                           "FOREIGN KEY column count mismatch on " + target);
      }
      for (size_t i = 0; i < fk.child_columns.size(); ++i) {
        const int coff = preview_schema.Offset(CN(fk.child_columns[i]));
        const int poff = parent_sc->Offset(CN(fk.parent_columns[i]));
        if (coff < 0) {
          return FailInvCode(&last_error_, "FOREIGN KEY on unknown column " +
                                               fk.child_columns[i]);
        }
        if (poff < 0) {
          return FailInvCode(&last_error_,
                             "FOREIGN KEY references missing column " +
                                 fk.parent_table + "." + fk.parent_columns[i]);
        }
        const Column& cc = preview_schema.GetColumn(static_cast<slot_t>(coff));
        const Column& pc = parent_sc->GetColumn(static_cast<slot_t>(poff));
        if (pc.Type() != cc.Type()) {
          return FailInvCode(&last_error_,
                             "FOREIGN KEY has a type mismatch with " +
                                 fk.parent_table + "." + fk.parent_columns[i]);
        }
        if (pc.IsUnsigned() != cc.IsUnsigned()) {
          return FailInvCode(&last_error_,
                             "FOREIGN KEY has a signedness mismatch with " +
                                 fk.parent_table + "." + fk.parent_columns[i]);
        }
        if (pc.GetCollation() != cc.GetCollation()) {
          return FailInvCode(&last_error_,
                             "FOREIGN KEY has a collation mismatch with " +
                                 fk.parent_table + "." + fk.parent_columns[i]);
        }
      }
    }
  }
  vector<TableCheckConstraint> resolved_checks;
  if (!create.CheckConstraints().empty()) {
    const Schema preview_schema(create.TableName(), columns);
    resolved_checks.reserve(create.CheckConstraints().size());
    for (const CheckConstraintDef& ck : create.CheckConstraints()) {
      if (ck.name.size() > 256 || ck.expr_sql.empty() ||
          ck.expr_sql.size() > 8192) {
        return FailInvCode(&last_error_, "invalid CHECK constraint on table " +
                                             create.TableName());
      }
      StatusOr<Str> blob = EncodeCheckExpression(ck.expr, preview_schema);
      if (!blob) {
        last_error_ = Str(blob.GetStatus().GetMessage());
        return blob.GetStatus();
      }
      if (ck.enforced) {
        resolved_checks.push_back(TableCheckConstraint{
            .name = ck.name,
            .expr_sql = ck.expr_sql,
            .expr_blob = blob.MoveValue(),
        });
      }
    }
    if (resolved_checks.size() > kMaxCheckConstraintsPerTable) {
      return FailInvCode(&last_error_, "too many CHECK constraints on table " +
                                           create.TableName());
    }
  }
  if (drop_existing) {
    RETURN_IF_FAIL(drop_target(true));
  }
  ASSIGN_OR_RETURN(Table, table,
                   database_->CreateTable(ctx, Schema(target, columns)));
  if (create.PrimaryKeyColumns().size() > 1) {
    vector<slot_t> pk_slots;
    pk_slots.reserve(create.PrimaryKeyColumns().size());
    for (const Str& cn : create.PrimaryKeyColumns()) {
      const int off = table.GetSchema().Offset(CN(cn));
      if (off < 0) {
        return FailInvCode(&last_error_, "PRIMARY KEY column not found: " + cn);
      }
      pk_slots.push_back(static_cast<slot_t>(off));
    }
    RETURN_IF_FAIL(database_->CreateIndex(
        ctx, target,
        IndexSchema("__pk_" + target, std::move(pk_slots), {},
                    IndexMode::kUnique)));
  }
  for (size_t ui = 0; ui < create.UniqueConstraints().size(); ++ui) {
    const UniqueConstraintDef& uc = create.UniqueConstraints()[ui];
    vector<slot_t> u_slots;
    u_slots.reserve(uc.columns.size());
    for (const Str& cn : uc.columns) {
      const int off = table.GetSchema().Offset(CN(cn));
      if (off < 0) {
        (void)database_->DropTable(ctx, target);
        return FailInvCode(&last_error_, "UNIQUE column not found: " + cn);
      }
      u_slots.push_back(static_cast<slot_t>(off));
    }
    const Str idx_name =
        uc.name.empty() ? ("__uniq_" + target + "_" + to_string(ui)) : uc.name;
    if (const Status st = database_->CreateIndex(
            ctx, target,
            IndexSchema(idx_name, std::move(u_slots), {}, IndexMode::kUnique));
        !st.ok()) {
      (void)database_->DropTable(ctx, target);
      last_error_ = Str(st.GetMessage());
      return st;
    }
  }
  if (!resolved_fks.empty()) {
    if (const Status st = database_->SetTableForeignKeys(
            ctx, target, std::move(resolved_fks));
        !st.ok()) {
      (void)database_->DropTable(ctx, target);
      last_error_ = Str(st.GetMessage());
      return st;
    }
  }
  if (!resolved_checks.empty()) {
    RETURN_IF_FAIL(
        database_->SetTableCheckConstraints(ctx, target, resolved_checks));
    table.SetEnforcedCheckConstraints(std::move(resolved_checks));
  }
  if (create.IsAsSelect()) {
    RETURN_IF_FAIL(input.InsertInto(table, ctx.txn_, true, &last_error_));
    if (input.rows != 0) {
      table.RebuildLSTableStore(ctx.txn_);
      if (!is_temp) {
        table.AddPendingColumnarRows(static_cast<uint64_t>(input.rows));
        ctx.NoteBulkInsertTable(target);
        database_->RecordTableDmlOnCommit(ctx, target,
                                          static_cast<uint64_t>(input.rows));
      }
    }
    if (columns.size() == 1 && create.AsQuery() != nullptr) {
      if (const Str ptype =
              ExtractProtoValueTableTypeFromSelect(*create.AsQuery(), db_id);
          !ptype.empty()) {
        RegisterProtoValueTable(db_id, target, ptype);
      }
    }
  }
  if (is_temp) {
    RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, lowered, prev_temp);
    SetSessionTempTable(db_id, lowered, target);
    ctx.EraseCachedRelation(name);
    ctx.EraseCachedRelation(target);
  }
  return TagResult("CREATE TABLE", input.rows);
}

ExecOr SqlEngine::ExecuteInsert(
    Txn& ctx, InsertStatement& insert,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  DmlEvaluationContext dml_eval_ctx(ctx, inputs);
  ScopedThreadEvaluationContext eval_guard(&dml_eval_ctx);
  ASSIGN_OR_RETURN(TablePtr, table,
                   GetTableOrErr(ctx, insert.TableName(), &last_error_));
  last_dml_table_ = insert.TableName();
  last_dml_has_returning_ = insert.HasReturning();
  last_dml_returning_insert_.reset();
  const Schema& schema = table->GetSchema();
  ctx.NoteBulkInsertTable(schema.Name());
  const size_t width = schema.ColumnCount();
  const bool named = !insert.Columns().empty();
  vector<size_t> offsets;
  RETURN_IF_FAIL(ResolveUniqueCols(schema, insert.Columns(), "INSERT",
                                   SC::kNotExists, false, &offsets,
                                   &last_error_));
  auto check_width = [&](size_t n, bool allow_struct) -> Status {
    if (named && n != offsets.size()) {
      return FailInvCode(&last_error_, "INSERT column/value count mismatch");
    }
    if (!named && n != width && (!allow_struct || n != 1)) {
      return FailInvCode(
          &last_error_, "INSERT value count does not match table schema (got " +
                            to_string(n) + ", expected " + to_string(width) +
                            ")");
    }
    return kOk;
  };
  for (const auto& vr : insert.Values()) {
    RETURN_IF_FAIL(check_width(vr.size(), true));
  }
  for (auto& vr : insert.MutableValues()) {
    for (Expr& v : vr) {
      ASSIGN_OR_RETURN(Expr, folded, DecorateDmlWhere(ctx, v));
      v = std::move(folded);
    }
  }
  ScopedEagerExecutionTimer eager_timer(*this);
  // Apply defaults and coercions in destination order. VALUES and SELECT
  // differ only in their physical input and output vectors.
  vector<size_t> source(width, kNpos);
  if (named) {
    for (size_t i = 0; i < offsets.size(); ++i) source[offsets[i]] = i;
  } else {
    std::iota(source.begin(), source.end(), size_t{0});
  }
  auto convert = [&](size_t n, auto get, auto put) -> Status {
    RETURN_IF_FAIL(check_width(n, true));
    vector<Value> expanded;
    if (!named && n == 1 && width > 1 &&
        !ExpandStructInsertValue(get(0), width, &expanded))
      return check_width(n, false);
    for (size_t c = 0; c < width; ++c) {
      const auto& col = schema.GetColumn(c);
      Value v = !expanded.empty()    ? std::move(expanded[c])
                : source[c] == kNpos ? ColDefault(col)
                                     : get(source[c]);
      RETURN_IF_FAIL(CoerceColValue(col, &v, true, &last_error_));
      put(c, std::move(v));
    }
    return kOk;
  };
  Executor input;
  vector<Row> rows;
  if (insert.Query()) {
    // Reject obvious static-arity mismatches before materializing the SELECT.
    if (const auto* sel = insert.Query().get();
        sel->Type() == ST::kSelect && !sel->AsStruct() &&
        sel->UnionAll().empty() && sel->GetSetOperationTree() == nullptr &&
        rg::none_of(sel->SelectList(), [](const auto& item) {
          const Expr* p = &item.expression;
          if (*p && (*p)->Type() == TT::kFunctionCallExp &&
              !(*p)->AsFunctionCallExpression().Args().empty() &&
              (*p)->AsFunctionCallExpression().FuncName() ==
                  "__value_table_value") {
            p = &(*p)->AsFunctionCallExpression().Args().front();
          }
          return IsStarExpr(*p);
        })) {
      RETURN_IF_FAIL(check_width(sel->SelectList().size(), true));
    }
    clear_plan_cache_candidate();
    auto staged = StageInputAsDataChunk(
        inputs, ctx, *insert.Query(), [&](DataChunk& batch) -> Status {
          vector<ColumnVector> columns;
          columns.reserve(width);
          for (size_t c = 0; c < width; ++c)
            columns.emplace_back(schema.GetColumn(c).Type(), batch.Size());
          for (size_t i = 0; i < batch.Size(); ++i) {
            const auto row = batch.MapRowIndex(i);
            auto st = convert(
                batch.ColumnCount(),
                [&](size_t c) { return batch.ColumnAt(c).ValueAt(row); },
                [&](size_t c, Value v) { columns[c].Append(std::move(v)); });
            if (!st.ok())
              return st.GetMessage().empty() && !last_error_.empty()
                         ? StatusError(st.GetCode(), last_error_)
                         : st;
          }
          batch.AdoptColumns(std::move(columns), batch.Size());
          return kOk;
        });
    if (!staged) return MaterializeFailure(staged.GetStatus(), &last_error_);
    input = staged.MoveValue();
  } else {
    if (insert.Values().empty()) {
      return FailInvCode(&last_error_,
                         "INSERT requires at least one VALUES row or a query");
    }
    rows.reserve(insert.Values().size());
    for (const auto& vals : insert.Values()) {
      vector<Value> row;
      row.reserve(vals.size());
      for (size_t c = 0; c < vals.size(); ++c) {
        if (IsColDefault(vals[c])) {
          row.push_back(ColDefault(schema.GetColumn(named ? offsets[c] : c)));
          continue;
        }
        // Use the relational evaluator so batch-only builtins work in VALUES.
        auto item = EvalExpr(vals[c], Scope{}, ctx);
        if (!item) {
          return PropagateErr(&last_error_, item.GetStatus());
        }
        row.push_back(item.MoveValue());
      }
      rows.emplace_back(std::move(row));
    }
    for (Row& row : rows) {
      vector<Value> result(width);
      RETURN_IF_FAIL(convert(
          row.Count(), [&](size_t c) { return std::move(row[c]); },
          [&](size_t c, Value v) { result[c] = std::move(v); }));
      row = Row(std::move(result));
    }
  }
  // Fill parametric INSERT cache for plain, deterministic, non-folded VALUES.
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      insert.Mode() == InsertMode::kDefault && !insert.HasAssert() &&
      !insert.HasOnConflict() && !insert.HasReturning() &&
      !CompliancePrimaryKeyMode() &&
      ctx.txn_.SnapshotTimestamp() >= database_->LastCatalogCommitTimestamp()) {
    auto shape = [&]() -> std::shared_ptr<CompiledPlan::InsertShape> {
      auto s = make_shared<CompiledPlan::InsertShape>();
      bool ok = true;
      size_t cursor = 0;
      s->cells.reserve(insert.Values().size());
      for (const auto& vals : insert.Values()) {
        if (!named && vals.size() == 1 && width > 1) {
          return nullptr;
        }
        vector<Expr> cells;
        cells.reserve(vals.size());
        for (const Expr& v : vals) {
          if (ContainsNonDeterministicCall(v) || IsColDefault(v)) {
            return nullptr;
          }
          cells.push_back(SlotizeLiterals(v, &cursor, &ok));
          if (!ok) {
            return nullptr;
          }
        }
        s->cells.push_back(std::move(cells));
      }
      return cursor == plan_cache_parameters_.size() ? s : nullptr;
    }();
    if (shape) {
      shape->table = table;
      shape->schema = schema;
      shape->has_named_columns = named;
      if (named) {
        shape->reorder = offsets;
      }
      auto c =
          MakeCompiledPlan(CompiledPlan::Kind::kInsert, database_,
                           database_->SchemaEpoch(), plan_cache_parameters_);
      c->insert_shape = std::move(shape);
      StoreCompiledPlan(plan_cache_fingerprint_, std::move(c));
    }
  }
  const InsertExecutionMode exec_mode =
      insert.Mode() == InsertMode::kIgnore    ? InsertExecutionMode::kIgnore
      : insert.Mode() == InsertMode::kUpdate  ? InsertExecutionMode::kUpsert
      : insert.Mode() == InsertMode::kReplace ? InsertExecutionMode::kReplace
                                              : InsertExecutionMode::kDefault;
  OnConflictConfig oc_cfg;
  if (insert.HasOnConflict() || insert.HasReturning()) {
    oc_cfg.eval_ctx = &ctx;
  }
  if (insert.HasOnConflict()) {
    vector<size_t> pk;
    vector<vector<size_t>> uniques;
    if (CompliancePrimaryKeyMode()) {
      pk.push_back(0);
    }
    for (size_t i = 0; i < width; ++i) {
      const auto ct = schema.GetColumn(i).GetConstraint().ctype;
      if (!CompliancePrimaryKeyMode() && ct == Constraint::kPrimaryKey) {
        pk.push_back(i);
      } else if (ct == Constraint::kUnique) {
        uniques.push_back({i});
      }
    }
    for (size_t i = 0; i < table->IndexCount(); ++i) {
      const Index& idx = table->GetIndex(i);
      if (idx.IsUnique()) {
        uniques.emplace_back(idx.sc_.key_.begin(), idx.sc_.key_.end());
      }
    }
    auto sorted = [](vector<size_t> v) {
      rg::sort(v);
      return v;
    };
    auto& oc = insert.MutableOnConflict();
    if (!oc.conflict_columns.empty()) {
      vector<size_t> req;
      RETURN_IF_FAIL(ResolveUniqueCols(schema, oc.conflict_columns,
                                       "ON CONFLICT", SC::kInvalidArgument,
                                       true, &req, &last_error_));
      const auto sreq = sorted(req);
      if (!pk.empty() && sorted(pk) == sreq) {
        oc_cfg.target_offsets = pk;
        oc_cfg.target_is_primary_key = true;
      } else if (auto it = rg::find_if(
                     uniques, [&](const auto& c) { return sorted(c) == sreq; });
                 it != uniques.end()) {
        oc_cfg.target_offsets = *it;
        oc_cfg.target_is_primary_key = false;
      } else {
        return FailInv(
            &last_error_,
            "there is no unique or exclusion constraint matching the "
            "ON CONFLICT specification");
      }
    } else if (oc.action == OnConflictAction::kDoUpdate) {
      if (pk.empty()) {
        return FailInv(&last_error_,
                       "ON CONFLICT DO UPDATE requires a conflict target or a "
                       "PRIMARY KEY");
      }
      oc_cfg.target_offsets = pk;
      oc_cfg.target_is_primary_key = true;
    }
    if (oc.action == OnConflictAction::kDoNothing) {
      oc_cfg.action = OnConflictExecAction::kDoNothing;
    } else if (oc.action == OnConflictAction::kDoUpdate) {
      oc_cfg.action = OnConflictExecAction::kDoUpdate;
      if (oc.conflict_updates.empty()) {
        return FailInv(
            &last_error_,
            "ON CONFLICT DO UPDATE requires at least one assignment");
      }
      vector<size_t> seen;
      seen.reserve(oc.conflict_updates.size());
      oc_cfg.updates.reserve(oc.conflict_updates.size());
      for (auto& [cn, ve] : oc.conflict_updates) {
        ASSIGN_OR_RETURN(
            size_t, off,
            ResolveUniqueCol(schema, cn, "ON CONFLICT DO UPDATE",
                             SC::kNotExists, true, &seen, &last_error_));
        ASSIGN_OR_RETURN(Expr, folded, DecorateDmlWhere(ctx, ve));
        oc_cfg.updates.emplace_back(off, std::move(folded));
      }
      ASSIGN_OR_RETURN(Expr, fw, DecorateDmlWhere(ctx, oc.conflict_where));
      oc_cfg.where_clause = std::move(fw);
    }
  }
  vector<NE> returning;
  if (insert.HasReturning()) {
    constexpr std::array<pair<TT, VT>, 12> kMap{{
        {TT::kInteger, VT::kInt64},
        {TT::kBigInt, VT::kInt64},
        {TT::kDouble, VT::kDouble},
        {TT::kNumeric, VT::kNumeric},
        {TT::kVarChar, VT::kVarChar},
        {TT::kBytes, VT::kBytes},
        {TT::kDate, VT::kDate},
        {TT::kTimestamp, VT::kTimestamp},
        {TT::kDatetime, VT::kDatetime},
        {TT::kTime, VT::kTime},
        {TT::kInterval, VT::kInterval},
        {TT::kArray, VT::kArray},
    }};
    result_column_names_.clear();
    result_column_types_.clear();
    result_columns_.clear();
    auto push = [&](const Str& n, Column col, Expr e) {
      result_column_names_.push_back(n);
      result_column_types_.push_back(col.Type());
      result_columns_.push_back(std::move(col));
      returning.emplace_back(n, std::move(e));
    };
    for (NE& item : insert.MutableReturning()) {
      if (IsStarExpr(item.expression)) {
        const Str& q = item.expression->AsColumnValue().GetColumnName().schema;
        if (!q.empty() && !IdEq(q, schema.Name())) {
          return Fail(&last_error_, SC::kNotExists,
                      "unknown table qualifier in THEN RETURN: " + q);
        }
        for (size_t c = 0; c < width; ++c) {
          const Column& col = schema.GetColumn(c);
          push(col.Name().name, col,
               ColumnValueExp(CN(Str(schema.Name()), col.Name().name)));
        }
        continue;
      }
      ASSIGN_OR_RETURN(Expr, folded, DecorateDmlWhere(ctx, item.expression));
      Str out_name = !item.name.empty() ? item.name : folded->ToString();
      Column out_col(CN(out_name), VT::kNull);
      if (folded && folded->Type() == TT::kColumnValue) {
        if (int off = schema.Offset(folded->AsColumnValue().GetColumnName());
            off >= 0) {
          out_col = schema.GetColumn(static_cast<size_t>(off));
        }
      } else if (folded) {
        VT vt = VT::kNull;
        try {
          const TT tag = folded->ResultType(schema).GetType();
          for (const auto& [k, v] : kMap) {
            if (k == tag) {
              vt = v;
            }
          }
        } catch (const std::exception&) {
          vt = VT::kNull;
        }
        out_col = Column(CN(out_name), vt);
      }
      push(out_name, std::move(out_col), std::move(folded));
    }
  }
  ASSIGN_OR_RETURN(vector<FK>, fks, ResolveForeignKeyChecks(ctx, *table));
  ASSIGN_OR_RETURN(vector<CheckConstraintCheck>, checks,
                   DecodeTableCheckConstraints(*table));
  vector<RefFK> refs;
  if (In(exec_mode, InsertExecutionMode::kUpsert,
         InsertExecutionMode::kReplace) ||
      oc_cfg.action == OnConflictExecAction::kDoUpdate) {
    ASSIGN_OR_RETURN(vector<RefFK>, r,
                     ResolveReferencedByChecks(database_, ctx, *table));
    refs = std::move(r);
  }
  if (!input) {
    ASSIGN_OR_RETURN(
        Executor, values,
        PipelineLowering::LowerToExecutor(
            make_shared<ValuesPlan>(schema, std::move(rows)), ctx, {}));
    input = std::move(values);
  }
  auto ins = make_shared<Insert>(ctx.txn_, table.get(), std::move(input),
                                 exec_mode, CompliancePrimaryKeyMode(), offsets,
                                 insert.AssertRowsModified(), std::move(fks),
                                 std::move(refs), std::move(oc_cfg),
                                 std::move(returning), std::move(checks));
  if (last_dml_has_returning_) {
    last_dml_returning_insert_ = ins;
  }
  return Executor(std::move(ins));
}

ExecOr SqlEngine::ExecuteUpdate(
    Txn& ctx, UpdateStatement& update,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  DmlEvaluationContext dml_eval_ctx(ctx, inputs);
  ScopedThreadEvaluationContext eval_guard(&dml_eval_ctx);
  const uint64_t fill_epoch = database_->SchemaEpoch();
  const Str& tname = update.TableName();
  const Str& alias = update.Alias();
  ASSIGN_OR_RETURN(TablePtr, table, GetTableOrErr(ctx, tname, &last_error_));
  last_dml_table_ = tname;
  if (update.HasNestedDml()) {
    if (ce_feedback_ != nullptr && database_ != nullptr &&
        !ctx.HasUncommittedStatsUpdate()) {
      const Str lower = AsciiToLower(table->GetSchema().Name());
      (void)ce_feedback_->SyncTableStatsEpoch(
          lower, database_->TableStatsEpoch(lower));
    }
    return ExecuteNestedArrayUpdate(ctx, update, table.get(), inputs,
                                    BuildOptimizerOptions());
  }
  const Schema& schema = table->GetSchema();
  const bool single = schema.ColumnCount() == 1;
  bool dotted = false, plain = false;
  for (auto& [target, value] : update.MutableSetClause()) {
    ASSIGN_OR_RETURN(Expr, folded, DecorateDmlWhere(ctx, value));
    value = std::move(folded);
    target = StripRelQual(std::move(target), tname, alias);
    // Dotted STRUCT fields carry no declared default and resolve to NULL.
    if (IsColDefault(value)) {
      const int off =
          target.schema.empty() ? schema.Offset(CN(target.name)) : -1;
      value = ConstantValueExp(
          off >= 0 ? ColDefault(schema.GetColumn(static_cast<slot_t>(off)))
                   : Value());
    }
    (!target.schema.empty() && !target.name.empty() ? dotted : plain) = true;
  }
  if (dotted && plain) {
    return InvArg(Str(kMixedUpdateSetMsg));
  }
  if (dotted) {
    return ExecuteStructFieldUpdate(ctx, update, table.get());
  }
  auto set_clause = update.SetClause();
  const bool single_vt =
      single && !IdEq(schema.GetColumn(0).Name().name, alias);
  for (auto& [target, expr] : set_clause) {
    if (!alias.empty() && single_vt && MatchesVtAlias(target, alias)) {
      target = CN(target.schema, schema.GetColumn(0).Name().name);
    }
    expr = BindDmlAliasExpr(schema, tname, alias, expr);
  }
  Expr where = BindDmlAliasExpr(schema, tname, alias, update.WhereClause());
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && !update.HasAssert()) {
    SqlLiteralSlots slots{.parameters = &plan_cache_parameters_};
    vector<Expr> ssets;
    ssets.reserve(set_clause.size());
    for (const auto& [t, e] : set_clause) {
      ssets.push_back(slots.Apply(e));
    }
    const Expr swhere = slots.Apply(where);
    if (slots.Complete()) {
      for (size_t i = 0; i < set_clause.size(); ++i) {
        set_clause[i].second = std::move(ssets[i]);
      }
      where = swhere;
    }
  }
  where = BindStructOrProto(where, schema, tname, true);
  vector<NE> output;
  output.reserve(schema.ColumnCount());
  vector<bool> applied(set_clause.size(), false);
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    Expr expr = ColumnValueExp(CN(tname, col.Name().name));
    for (size_t j = 0; j < set_clause.size(); ++j) {
      const CN& t = set_clause[j].first;
      if (IdEq(t.name, col.Name().name) &&
          (t.schema.empty() || t.schema == tname)) {
        expr = set_clause[j].second;
        // A scalar subquery can supply an integer to a FLOAT64 slot.
        // Convert before the write sees the target's physical schema.
        if (col.NeedsWriteValidation() || col.Type() == VT::kDouble) {
          expr = make_shared<CastExpression>(std::move(expr),
                                             col.CastTargetTypeName(), false);
        }
        applied[j] = true;
        break;
      }
    }
    output.emplace_back(col.Name().name, std::move(expr));
  }
  for (size_t j = 0; j < applied.size(); ++j) {
    if (applied[j]) {
      continue;
    }
    const CN& t = set_clause[j].first;
    const bool named = (t.schema.empty() || t.schema == tname) &&
                       !t.name.empty() && t.name != "*";
    const Str shown = t.schema.empty() ? t.name : t.ToString();
    if (named && FindCol(schema, t.name) >= 0) {
      return FailInvCode(&last_error_,
                         "UPDATE SET target appears more than once: " + shown);
    }
    if (single && named) {
      Str path = t.schema.empty() ? t.name : t.schema + "." + t.name;
      output[0].expression = FunctionCallExp(
          "__proto_set",
          {std::move(output[0].expression),
           ConstantValueExp(Value(std::move(path))), set_clause[j].second});
      continue;
    }
    return FailCode(&last_error_, SC::kNotExists,
                    "UPDATE SET target not found: " + shown);
  }
  ASSIGN_OR_RETURN(Expr, dec_where, DecorateDmlWhere(ctx, where));
  const bool has_subq =
      DmlWhereNeedsSubqueryExecutor(ctx, tname, schema, dec_where) ||
      rg::any_of(output,
                 [](const NE& e) { return ContainsQuery(e.expression); });
  const bool touches_pk = CompliancePrimaryKeyMode() &&
                          rg::any_of(update.SetClause(), [&](const auto& kv) {
                            return schema.Offset(CN(kv.first.name)) == 0;
                          });
  ASSIGN_OR_RETURN(vector<FK>, fks, ResolveForeignKeyChecks(ctx, *table));
  ASSIGN_OR_RETURN(vector<RefFK>, refs,
                   ResolveReferencedByChecks(database_, ctx, *table));
  ASSIGN_OR_RETURN(vector<CheckConstraintCheck>, checks,
                   DecodeTableCheckConstraints(*table));
  CompiledPlanPtr cached;
  // A subquery carries a statement-local lexical environment.
  ASSIGN_OR_RETURN(
      Executor, src,
      BuildDmlSource(ctx, database_, table, tname, alias, std::move(dec_where),
                     std::move(output), true, inputs, has_subq,
                     !has_subq && !update.HasAssert() && !dml_fold_applied_ &&
                         !CompliancePrimaryKeyMode(),
                     plan_cache_fingerprint_, fill_epoch,
                     plan_cache_parameters_, CompiledPlan::Kind::kUpdate,
                     &cached, &last_error_, BuildOptimizerOptions(),
                     ce_feedback_.get()));
  Executor exec = make_shared<Update>(
      ctx.txn_, table.get(), std::move(src), update.AssertRowsModified(),
      touches_pk, std::move(fks), std::move(refs), std::move(checks));
  return cached ? RetainCompiledPlan(std::move(exec), cached) : exec;
}

ExecOr SqlEngine::ExecuteDelete(
    Txn& ctx, const DeleteStatement& remove,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  DmlEvaluationContext dml_eval_ctx(ctx, inputs);
  ScopedThreadEvaluationContext eval_guard(&dml_eval_ctx);
  const uint64_t fill_epoch = database_->SchemaEpoch();
  const Str& tname = remove.TableName();
  const Str& alias = remove.Alias();
  ASSIGN_OR_RETURN(TablePtr, table, GetTableOrErr(ctx, tname, &last_error_));
  last_dml_table_ = tname;
  const Schema& schema = table->GetSchema();
  Expr where = BindDmlAliasExpr(schema, tname, alias, remove.WhereClause());
  if (where && schema.ColumnCount() == 1 &&
      !IdEq(schema.GetColumn(0).Name().name, alias)) {
    where = BindStructOrProto(where, schema, tname, false);
  }
  if (!plan_cache_fingerprint_.empty() && !dml_fold_applied_ &&
      !plan_cache_parameters_.empty() && !remove.HasAssert()) {
    SqlLiteralSlots slots{.parameters = &plan_cache_parameters_};
    if (const Expr s = slots.Apply(where); slots.Complete()) {
      where = s;
    }
  }
  ASSIGN_OR_RETURN(Expr, dec_where, DecorateDmlWhere(ctx, where));
  ASSIGN_OR_RETURN(vector<RefFK>, refs,
                   ResolveReferencedByChecks(database_, ctx, *table));
  const bool has_subq =
      DmlWhereNeedsSubqueryExecutor(ctx, tname, schema, dec_where);
  CompiledPlanPtr cached;
  // wait=false: DELETE holds the index read guard; try-lock avoids split stall.
  ASSIGN_OR_RETURN(
      Executor, src,
      BuildDmlSource(ctx, database_, table, tname, alias, std::move(dec_where),
                     {}, false, inputs, has_subq,
                     !has_subq && !remove.HasAssert() && !dml_fold_applied_,
                     plan_cache_fingerprint_, fill_epoch,
                     plan_cache_parameters_, CompiledPlan::Kind::kDelete,
                     &cached, &last_error_, BuildOptimizerOptions(),
                     ce_feedback_.get()));
  Executor exec =
      make_shared<DeleteExecutor>(ctx.txn_, *table, std::move(src),
                                  remove.AssertRowsModified(), std::move(refs));
  return cached ? RetainCompiledPlan(std::move(exec), cached) : exec;
}

ExecOr SqlEngine::ExecuteDropTable(Txn& ctx, const DropTableStatement& drop) {
  const Str& name = drop.TableName();
  last_dml_table_ = name;
  const uint64_t db_id = database_->CatalogInstanceId();
  const Str lowered = Low(name);
  if (const auto tp = ResolveSessionTempTable(db_id, name)) {
    RETURN_IF_FAIL(
        CheckTempViewsNoRef("drop table", name, lowered, &last_error_));
    RETURN_IF_FAIL(
        DropTempTable(database_, ctx, db_id, name, lowered, *tp, true));
    return TagResult("DROP TABLE");
  }
  const auto existing = database_->GetTable(ctx, name);
  if (!existing) {
    if (existing.GetStatus() != SC::kNotExists) {
      return existing.GetStatus();
    }
    return TagOrFail(drop.IfExists(), "DROP TABLE", &last_error_,
                     SC::kNotExists, "table " + name + " not found");
  }
  const Str canon = Low(existing.Value().GetSchema().Name());
  RETURN_IF_FAIL(CheckNoDependentViewsForDrop(*database_, ctx, "table", name,
                                              canon, &last_error_));
  Status st = database_->DropTable(ctx, name);
  if (st == kOk) {
    UnregisterProtoValueTable(db_id, name);
    UnregisterProtoValueTable(db_id, canon);
  } else if (drop.IfExists() && st == SC::kNotExists) {
    st = kOk;
  }
  RETURN_IF_FAIL(st);
  RETURN_IF_FAIL(database_->DeleteMaterializedViewDefinition(ctx, name));
  ctx.EraseCachedRelation(name);
  return TagResult("DROP TABLE");
}

namespace {

Status CollectMvBaseDeps(Database& db, Txn& ctx, const SelectStatement& root,
                         const GoogleSqlAstNode* raw_ast,
                         vector<Database::MaterializedViewBaseDep>* deps_out,
                         bool* all_persistent_out) {
  deps_out->clear();
  *all_persistent_out = true;
  const uint64_t db_id = db.CatalogInstanceId();
  if (raw_ast == nullptr) {
    *all_persistent_out = false;
    return kOk;
  }
  if (av::FirstSessionLocalUdfReference(*raw_ast).has_value() ||
      av::FirstSessionLocalConstantReference(*raw_ast).has_value() ||
      av::FirstSessionTempViewReference(*raw_ast).has_value() ||
      av::FirstSessionTempTableReference(*raw_ast, db_id).has_value()) {
    *all_persistent_out = false;
    return kOk;
  }
  Status view_check_st = kOk;
  if (av::FirstUnshadowedTableRefMatch(*raw_ast, [&](const Str& low) {
        if (HasTempView(low) ||
            ResolveSessionTempTable(db_id, low).has_value()) {
          return true;
        }
        StatusOr<Str> view_def = db.GetViewDefinition(ctx, low);
        if (view_def.HasValue()) {
          return true;
        }
        if (view_def.GetStatus() != SC::kNotExists) {
          view_check_st = view_def.GetStatus();
          return true;
        }
        return false;
      }).has_value()) {
    RETURN_IF_FAIL(view_check_st);
    *all_persistent_out = false;
    return kOk;
  }
  std::map<Str, page_id_t> base_pids;
  std::unordered_set<const SelectStatement*> visited_stmts;
  auto walk_stmt = [&](auto&& self, const SelectStatement& st,
                       const std::unordered_set<Str>& outer_ctes) -> Status {
    if (!*all_persistent_out || !visited_stmts.insert(&st).second) {
      return kOk;
    }
    // Non-recursive CTE bodies see only outer CTEs and earlier declarations,
    // so a self-named non-recursive reference still resolves to the base table.
    std::unordered_set<Str> prev_ctes = outer_ctes;
    std::unordered_set<Str> rec_ctes;
    for (const auto& [cte_name, _] : st.WithQueries()) {
      if (st.IsRecursiveWith(cte_name)) {
        rec_ctes.insert(Low(cte_name));
      }
    }
    vector<Str> ordered_ctes;
    ordered_ctes.reserve(st.WithQueries().size());
    std::unordered_set<Str> seen_order;
    for (const Str& cte_name : st.WithQueryOrder()) {
      if (st.WithQueries().contains(cte_name) &&
          seen_order.insert(cte_name).second) {
        ordered_ctes.push_back(cte_name);
      }
    }
    for (const auto& [cte_name, _] : st.WithQueries()) {
      if (seen_order.insert(cte_name).second) {
        ordered_ctes.push_back(cte_name);
      }
    }
    for (const Str& cte_name : ordered_ctes) {
      const auto it = st.WithQueries().find(cte_name);
      if (it == st.WithQueries().end() || it->second == nullptr) {
        continue;
      }
      if (st.IsRecursiveWith(cte_name)) {
        std::unordered_set<Str> rec_scope = prev_ctes;
        rec_scope.insert(rec_ctes.begin(), rec_ctes.end());
        RETURN_IF_FAIL(self(self, *it->second, rec_scope));
      } else {
        RETURN_IF_FAIL(self(self, *it->second, prev_ctes));
      }
      prev_ctes.insert(Low(cte_name));
    }
    const std::unordered_set<Str>& scope_ctes = prev_ctes;
    auto record_table = [&](const Str& table_name) -> Status {
      const Str low = Low(table_name);
      if (scope_ctes.contains(low)) {
        return kOk;
      }
      if (HasTempView(low) || ResolveSessionTempTable(db_id, low).has_value()) {
        *all_persistent_out = false;
        return kOk;
      }
      StatusOr<Str> view_def = db.GetViewDefinition(ctx, low);
      if (view_def.HasValue()) {
        // Regular views are not yet tracked for CREATE OR REPLACE VIEW
        // invalidation; keep MVs referencing them conservatively stale.
        *all_persistent_out = false;
        return kOk;
      }
      if (view_def.GetStatus() != SC::kNotExists) {
        return view_def.GetStatus();
      }
      StatusOr<TablePtr> tbl = ctx.GetTable(table_name);
      if (!tbl.HasValue() || tbl.Value() == nullptr) {
        *all_persistent_out = false;
        return kOk;
      }
      const Str canon = Low(tbl.Value()->GetSchema().Name());
      base_pids.emplace(canon, tbl.Value()->FirstPageId());
      return kOk;
    };
    auto walk_expr = [&](const Expr& expr) -> Status {
      if (!expr || !*all_persistent_out) {
        return kOk;
      }
      if (SummarizeEffects(expr).volatility != Volatility::kImmutable) {
        *all_persistent_out = false;
        return kOk;
      }
      vector<Expr> stack{expr};
      while (!stack.empty() && *all_persistent_out) {
        Expr node = std::move(stack.back());
        stack.pop_back();
        if (!node) {
          continue;
        }
        if (node->Type() == TT::kQueryExp &&
            node->AsQueryExpression().Query()) {
          RETURN_IF_FAIL(
              self(self, *node->AsQueryExpression().Query(), scope_ctes));
        }
        for (const Expr& child : ExpressionChildren(node)) {
          if (child) {
            stack.push_back(child);
          }
        }
      }
      return kOk;
    };
    auto walk_src = [&](auto&& self_src, const SelectSource& ss) -> Status {
      if (!*all_persistent_out) {
        return kOk;
      }
      if (ss.sample.has_value()) {
        *all_persistent_out = false;
        return kOk;
      }
      if (ss.query != nullptr) {
        RETURN_IF_FAIL(self(self, *ss.query, scope_ctes));
      } else if (!ss.table.empty()) {
        RETURN_IF_FAIL(record_table(ss.table));
      }
      for (const SelectSource& nested : ss.nested_sources) {
        RETURN_IF_FAIL(self_src(self_src, nested));
      }
      if (ss.vector_search.has_value()) {
        if (!ss.vector_search->table.empty()) {
          RETURN_IF_FAIL(record_table(ss.vector_search->table));
        }
        RETURN_IF_FAIL(walk_expr(ss.vector_search->query));
        RETURN_IF_FAIL(walk_expr(ss.vector_search->top_k));
        RETURN_IF_FAIL(walk_expr(ss.vector_search->ef_search));
      }
      RETURN_IF_FAIL(walk_expr(ss.unnest));
      RETURN_IF_FAIL(walk_expr(ss.join_condition));
      return kOk;
    };
    for (const SelectSource& ss : st.Sources()) {
      RETURN_IF_FAIL(walk_src(walk_src, ss));
    }
    for (const NE& ne : st.SelectList()) {
      RETURN_IF_FAIL(walk_expr(ne.expression));
    }
    RETURN_IF_FAIL(walk_expr(st.WhereClause()));
    RETURN_IF_FAIL(walk_expr(st.Having()));
    RETURN_IF_FAIL(walk_expr(st.Qualify()));
    for (const Expr& g : st.GroupBy()) {
      RETURN_IF_FAIL(walk_expr(g));
    }
    for (const Expr& g : st.GroupingSetKeys()) {
      RETURN_IF_FAIL(walk_expr(g));
    }
    for (const Expr& d : st.DistinctOn()) {
      RETURN_IF_FAIL(walk_expr(d));
    }
    for (const auto& o : st.OrderBy()) {
      RETURN_IF_FAIL(walk_expr(o.expression));
    }
    for (const auto& br : st.UnionAll()) {
      if (br != nullptr) {
        RETURN_IF_FAIL(self(self, *br, scope_ctes));
      }
    }
    if (const auto& tree = st.GetSetOperationTree()) {
      if (tree->first != nullptr) {
        RETURN_IF_FAIL(self(self, *tree->first, scope_ctes));
      }
      for (const auto& br : tree->branches) {
        if (br != nullptr) {
          RETURN_IF_FAIL(self(self, *br, scope_ctes));
        }
      }
    }
    return kOk;
  };
  RETURN_IF_FAIL(walk_stmt(walk_stmt, root, {}));
  if (!*all_persistent_out || base_pids.size() > Database::kMaxMvBaseDeps) {
    *all_persistent_out = false;
    return kOk;
  }
  deps_out->reserve(base_pids.size());
  for (const auto& [name, pid] : base_pids) {
    ASSIGN_OR_RETURN(uint64_t, ep, db.GetTableDataEpoch(ctx, pid));
    deps_out->push_back(Database::MaterializedViewBaseDep{
        .table_name = name, .first_pid = pid, .data_epoch = ep});
  }
  return kOk;
}

// Whether any ARRAY element or STRUCT field below `col` declares a collation.
bool HasNestedCollation(const Column& col) {  // NOLINT(misc-no-recursion)
  return col.HasNestedType() &&
         rg::any_of(col.NestedColumns(), [](const Column& kid) {
           return kid.GetCollation() != 0 || HasNestedCollation(kid);
         });
}

bool RefreshColumnChanged(const Column& got, const Column& want,
                          const Column* src, const ObservedShape* shape,
                          size_t depth = 0);

// Compares the rows' parts with the declared ones where `shape` cannot name a
// whole type, e.g. because a STRUCT field or an ARRAY's only element is NULL.
// Unobserved parts are free; every observed one must match in type, name and
// collation.
bool ObservedShapeChanged(const ObservedShape& shape, const Column& want,
                          size_t depth) {  // NOLINT(misc-no-recursion)
  if (shape.type == VT::kNull) {
    return false;
  }
  if (depth > Value::kMaxArrayNestingDepth || shape.type != want.Type() ||
      shape.type_conflict || shape.mixed_collation) {
    return true;
  }
  if (const auto typed = shape.ToColumn()) {
    return RefreshColumnChanged(*typed, want, nullptr, &shape, depth);
  }
  if (!want.HasNestedType()) {
    return !In(shape.type, VT::kArray, VT::kStruct) || shape.Collated();
  }
  const auto& kids = want.NestedColumns();
  if (shape.parts.size() != kids.size()) {
    return true;
  }
  for (size_t i = 0; i < kids.size(); ++i) {
    if ((shape.type == VT::kStruct &&
         !IdEq(shape.parts[i].name, kids[i].Name().name)) ||
        ObservedShapeChanged(shape.parts[i], kids[i], depth + 1)) {
      return true;
    }
  }
  return false;
}

// Compares derived vs existing column definitions for REFRESH MATERIALIZED
// VIEW, recursing into ARRAY/STRUCT nested types up to kMaxArrayNestingDepth.
bool RefreshColumnChanged(const Column& got, const Column& want,
                          const Column* src, const ObservedShape* shape,
                          size_t depth) {  // NOLINT(misc-no-recursion)
  if (depth > Value::kMaxArrayNestingDepth) {
    return true;
  }
  const bool observed = shape != nullptr && shape->type != VT::kNull;
  const bool src_collated = src != nullptr && src->GetCollation() != 0;
  // A collation known only from the rows says nothing when there are none,
  // and a view first filled without rows never declared it. For nested
  // columns, any observed collation mismatch fails closed so InsertInto never
  // stamps or strips a conflicting tag.
  const bool collation_changed =
      got.GetCollation() != want.GetCollation() &&
      (src_collated || (want.GetCollation() != 0 && observed) ||
       (depth > 0 && observed));
  if (got.Type() != want.Type() || got.IsUnsigned() != want.IsUnsigned() ||
      got.IsBool() != want.IsBool() ||
      got.IntegerBits() != want.IntegerBits() ||
      got.GetDeclaredNumericKind() != want.GetDeclaredNumericKind() ||
      got.IsVector() != want.IsVector() ||
      got.VectorDimension() != want.VectorDimension() || collation_changed ||
      got.NumericPrecision() != want.NumericPrecision() ||
      got.NumericScale() != want.NumericScale()) {
    return true;
  }
  if (!In(got.Type(), VT::kArray, VT::kStruct)) {
    return false;
  }
  const bool src_nested =
      src != nullptr && src->Type() == got.Type() && src->HasNestedType();
  if (!want.HasNestedType()) {
    // The view never learned its parts, typically because it was created
    // without rows. Its column strips nested collations, so accept only rows
    // that have none to lose. Check `shape` too because a partial NULL sibling
    // leaves `ObservedShape::ToColumn()` empty and `got` untyped.
    return (observed || src_nested) &&
           (HasNestedCollation(got) || (shape != nullptr && shape->Collated()));
  }
  if (!got.HasNestedType()) {
    return shape != nullptr && ObservedShapeChanged(*shape, want, depth);
  }
  const auto& got_kids = got.NestedColumns();
  const auto& want_kids = want.NestedColumns();
  if (got_kids.size() != want_kids.size()) {
    return true;
  }
  for (size_t j = 0; j < got_kids.size(); ++j) {
    const Column* src_kid = (src_nested && j < src->NestedColumns().size())
                                ? &src->NestedColumns()[j]
                                : nullptr;
    const ObservedShape* shape_kid =
        (shape != nullptr && shape->type == got.Type() &&
         j < shape->parts.size())
            ? &shape->parts[j]
            : nullptr;
    if (got.Type() == VT::kStruct && (observed || src_nested) &&
        !IdEq(got_kids[j].Name().name, want_kids[j].Name().name)) {
      return true;
    }
    // Values alone name this part, and NULLs name it by default ("INT64").
    if (src_kid == nullptr && shape_kid != nullptr &&
        shape_kid->type == VT::kNull) {
      continue;
    }
    if (RefreshColumnChanged(got_kids[j], want_kids[j], src_kid, shape_kid,
                             depth + 1)) {
      return true;
    }
  }
  return false;
}

}  // namespace

ExecOr SqlEngine::ExecuteCreateMaterializedView(
    Txn& ctx, const CreateMaterializedViewStatement& create,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  const Str& name = create.ViewName();
  last_dml_table_ = name;
  clear_plan_cache_candidate();
  if (CatalogRelationExists(*database_, ctx, name)) {
    return TagOrFail(create.IfNotExists(), "CREATE MATERIALIZED VIEW",
                     &last_error_, SC::kAlreadyExists,
                     "materialized view " + name + " already exists", false);
  }
  if (create.Query() == nullptr) {
    return FailCode(&last_error_, SC::kInvalidArgument,
                    "CREATE MATERIALIZED VIEW requires a SELECT query");
  }
  vector<Database::MaterializedViewBaseDep> base_deps;
  bool all_persistent = false;
  std::unique_ptr<GoogleSqlAstNode> raw_ast;
  if (!create.QueryText().empty()) {
    const auto parsed = GoogleSqlFrontend::Parse(create.QueryText());
    if (parsed.ok) {
      auto ast = GoogleSqlAstParser::Parse(parsed.ast);
      if (ast.HasValue()) {
        raw_ast = ast.MoveValue();
      }
    }
  }
  RETURN_IF_FAIL(CollectMvBaseDeps(*database_, ctx, *create.Query(),
                                   raw_ast.get(), &base_deps, &all_persistent));
  DerivedTableInput input;
  RETURN_IF_FAIL(input.Stage(ctx, *create.Query(), inputs, true, &last_error_));
  ASSIGN_OR_RETURN(
      vector<Column>, cols,
      InferDerivedColumns(input, false, &last_error_, create.Query().get()));
  ASSIGN_OR_RETURN(Table, table,
                   database_->CreateTable(ctx, Schema(name, std::move(cols))));
  RETURN_IF_FAIL(input.InsertInto(table, ctx.txn_, false, &last_error_));
  // Persist defining text last so a failed CREATE leaves the name free.
  RETURN_IF_FAIL(
      database_->PutMaterializedViewDefinition(ctx, name, create.QueryText()));
  if (all_persistent) {
    ASSIGN_OR_RETURN(uint64_t, self_epoch,
                     database_->GetTableDataEpoch(ctx, table.FirstPageId()));
    Database::MaterializedViewMeta meta{
        .self_first_pid = table.FirstPageId(),
        .self_data_epoch = self_epoch,
        .base_deps = std::move(base_deps),
    };
    RETURN_IF_FAIL(database_->PutMaterializedViewMeta(ctx, name, meta));
  }
  if (input.rows != 0) {
    database_->RecordTableDmlOnCommit(ctx, name,
                                      static_cast<uint64_t>(input.rows));
  }
  return TagResult("CREATE MATERIALIZED VIEW", input.rows);
}

ExecOr SqlEngine::ExecuteRefreshMaterializedView(
    Txn& ctx, const RefreshMaterializedViewStatement& refresh,
    const PipelineContext::SubqueryExecuteFn& inputs) {
  const Str& name = refresh.ViewName();
  last_dml_table_ = name;
  clear_plan_cache_candidate();
  const auto def = database_->GetMaterializedViewDefinition(ctx, name);
  if (!def) {
    return (refresh.IfExists() && def.GetStatus() == SC::kNotExists)
               ? ExecOr(TagResult("REFRESH MATERIALIZED VIEW"))
               : ExecOr(PropagateErr(&last_error_, def.GetStatus()));
  }
  const auto parsed = GoogleSqlFrontend::Parse(def.Value());
  if (!parsed.ok) {
    return FailCode(
        &last_error_, SC::kCorrupt,
        "REFRESH MATERIALIZED VIEW: cannot parse definition: " + parsed.error);
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast || !ast.Value()) {
    return FailCode(&last_error_, SC::kCorrupt,
                    "REFRESH MATERIALIZED VIEW: invalid definition AST");
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), def.Value());
  if (!visited || !visited.Value() || visited.Value()->Type() != ST::kSelect) {
    return FailCode(&last_error_, SC::kCorrupt,
                    "REFRESH MATERIALIZED VIEW: definition is not a SELECT");
  }
  auto select = std::unique_ptr<SelectStatement>(
      dynamic_cast<SelectStatement*>(visited.MoveValue().release()));
  ASSIGN_OR_RETURN(Table, table, database_->GetTable(ctx, name));
  vector<Database::MaterializedViewBaseDep> base_deps;
  bool all_persistent = false;
  RETURN_IF_FAIL(CollectMvBaseDeps(*database_, ctx, *select, ast.Value().get(),
                                   &base_deps, &all_persistent));
  DerivedTableInput input;
  RETURN_IF_FAIL(input.Stage(ctx, *select, inputs, true, &last_error_));
  ASSIGN_OR_RETURN(
      vector<Column>, cols,
      InferDerivedColumns(input, false, &last_error_, select.get()));
  const Schema& existing = table.GetSchema();
  if (cols.size() != existing.ColumnCount()) {
    return FailCode(
        &last_error_, SC::kConflicts,
        "REFRESH MATERIALIZED VIEW column count changed for " + name);
  }
  for (size_t i = 0; i < cols.size(); ++i) {
    if (i < input.schema.ColumnCount() && i < input.facts.size() &&
        input.schema.GetColumn(i).Type() == VT::kNull &&
        input.facts[i].first_nn == VT::kNull) {
      continue;
    }
    const Column& got = cols[i];
    const Column& want = existing.GetColumn(i);
    const Column* src =
        i < input.schema.ColumnCount() ? &input.schema.GetColumn(i) : nullptr;
    const ObservedShape* shape =
        i < input.facts.size() ? &input.facts[i].shape : nullptr;
    if (RefreshColumnChanged(got, want, src, shape)) {
      return FailCode(
          &last_error_, SC::kConflicts,
          "REFRESH MATERIALIZED VIEW column type changed for " + name);
    }
  }
  int64_t deleted_rows = 0;
  {
    NestedPrepareState nested(*this);
    ASSIGN_OR_RETURN(Executor, del_exec,
                     PrepareStatement(ctx, std::make_unique<DeleteStatement>(
                                               name, nullptr)));
    DataChunk chunk;
    while (const size_t n = del_exec->NextBatch(&chunk)) {
      if (n == 1 && chunk.ColumnCount() == 2 &&
          chunk.ColumnAt(1).Type() == VT::kInt64) {
        const Value v = chunk.ColumnAt(1).ValueAt(0);
        if (!v.IsNull() && v.type == VT::kInt64 && v.value.int_value > 0) {
          deleted_rows += v.value.int_value;
        }
      }
      chunk.Reset();
    }
    RETURN_IF_FAIL(del_exec->GetStatus());
  }
  RETURN_IF_FAIL(input.InsertInto(table, ctx.txn_, false, &last_error_));
  if (database_->IsMvWatchedTable(table.FirstPageId())) {
    RETURN_IF_FAIL(
        database_->BumpTableDataEpochInTxn(ctx, table.FirstPageId()));
  }
  if (all_persistent) {
    ASSIGN_OR_RETURN(uint64_t, self_epoch,
                     database_->GetTableDataEpoch(ctx, table.FirstPageId()));
    Database::MaterializedViewMeta meta{
        .self_first_pid = table.FirstPageId(),
        .self_data_epoch = self_epoch,
        .base_deps = std::move(base_deps),
    };
    RETURN_IF_FAIL(database_->PutMaterializedViewMeta(ctx, name, meta));
  }
  if (deleted_rows != 0) {
    database_->RecordTableDmlOnCommit(ctx, name,
                                      static_cast<uint64_t>(deleted_rows),
                                      /*is_delete=*/true);
  }
  if (input.rows != 0) {
    database_->RecordTableDmlOnCommit(ctx, name,
                                      static_cast<uint64_t>(input.rows),
                                      /*is_delete=*/false);
  }
  if (ce_feedback_ != nullptr) {
    ce_feedback_->InvalidateTable(Low(name));
  }
  ctx.EraseCachedRelation(name);
  return TagResult("REFRESH MATERIALIZED VIEW", input.rows);
}

ExecOr SqlEngine::ExecuteDropMaterializedView(
    Txn& ctx, const DropMaterializedViewStatement& drop) {
  const Str& name = drop.ViewName();
  last_dml_table_ = name;
  clear_plan_cache_candidate();
  const auto def = database_->GetMaterializedViewDefinition(ctx, name);
  if (!def) {
    return (drop.IfExists() && def.GetStatus() == SC::kNotExists)
               ? ExecOr(TagResult("DROP MATERIALIZED VIEW"))
               : ExecOr(PropagateErr(&last_error_, def.GetStatus()));
  }
  const auto backing = database_->GetTable(ctx, name);
  const Str canon =
      Low(backing ? backing.Value().GetSchema().Name() : SV(name));
  RETURN_IF_FAIL(CheckNoDependentViewsForDrop(
      *database_, ctx, "materialized view", name, canon, &last_error_));
  RETURN_IF_FAIL(DropPersistentTable(
      database_, ctx, database_->CatalogInstanceId(), name, false));
  return TagResult("DROP MATERIALIZED VIEW");
}

ExecOr SqlEngine::ExecuteCreateView(Txn& ctx,
                                    const CreateViewStatement& create) {
  const Str& name = create.ViewName();
  last_dml_table_ = name;
  clear_plan_cache_candidate();
  if (create.IfNotExists() && CatalogRelationExists(*database_, ctx, name)) {
    return TagResult("CREATE VIEW");
  }
  const auto parsed = GoogleSqlFrontend::Parse(create.QueryText());
  if (!parsed.ok) {
    return InvArg("CREATE VIEW: cannot parse query body: " + parsed.error);
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast || !ast.Value()) {
    return InvArg("CREATE VIEW: invalid query body AST");
  }
  const GoogleSqlAstNode* qnode = ast.Value()->Child("Query");
  if (qnode == nullptr) {
    return InvArg("CREATE VIEW: query body has no Query node");
  }
  // Persistent views must not capture session-local UDFs or TEMP objects.
  if (!create.IsTemp()) {
    auto reject = [&](const optional<Str>& ref, SV noun, SV label) -> Status {
      return !ref ? kOk
                  : FailInv(&last_error_,
                            "CREATE VIEW: " + Str(noun) + " " + *ref +
                                " is a session-local " + Str(label) +
                                "; a persistent view cannot reference it");
    };
    RETURN_IF_FAIL(reject(av::FirstSessionLocalUdfReference(*qnode), "function",
                          "SQL UDF"));
    RETURN_IF_FAIL(reject(av::FirstSessionLocalConstantReference(*qnode),
                          "constant", "constant"));
    RETURN_IF_FAIL(
        reject(av::FirstSessionTempViewReference(*qnode), "view", "TEMP view"));
    RETURN_IF_FAIL(reject(av::FirstSessionTempTableReference(
                              *qnode, database_->CatalogInstanceId()),
                          "table", "TEMP table"));
  }
  if (!create.QueryText().empty()) {
    SqlEngine validator(*database_);
    if (auto v = validator.PrepareImpl(ctx, create.QueryText(), false); !v) {
      last_error_ = validator.LastError().empty() ? v.GetStatus().GetMessage()
                                                  : validator.LastError();
      return v.GetStatus();
    }
  }
  const Str lowered = Low(name);
  if (!create.IsTemp()) {
    const Status st = database_->PutViewDefinition(
        ctx, name, create.QueryText(), create.OrReplace());
    if (st == SC::kAlreadyExists) {
      last_error_ = "view " + name + " already exists";
    }
    RETURN_IF_FAIL(st);
    if (!HasTempView(lowered)) {
      RegisterViewDefinition(name, *qnode, create.QueryText());
    }
    return TagResult("CREATE VIEW");
  }
  if (ResolveSessionTempTable(database_->CatalogInstanceId(), name)) {
    return TagOrFail(create.IfNotExists(), "CREATE VIEW", &last_error_,
                     SC::kAlreadyExists, "table " + name + " already exists");
  }
  auto& reg = ViewRegistry();
  optional<StoredViewDefinition> prev;
  if (auto it = reg.find(lowered); it != reg.end()) {
    if (it->second.is_temp && (create.IfNotExists() || !create.OrReplace())) {
      return TagOrFail(create.IfNotExists(), "CREATE VIEW", &last_error_,
                       SC::kAlreadyExists, "view " + name + " already exists",
                       false);
    }
    prev = it->second;
  }
  RegisterTempViewTxnUndo(database_, ctx.txn_, lowered, std::move(prev));
  RegisterViewDefinition(name, *qnode, create.QueryText(), /*is_temp=*/true);
  database_->BumpSchemaEpoch();
  return TagResult("CREATE VIEW");
}

ExecOr SqlEngine::ExecuteCreateObject(Txn& /*ctx*/,
                                      const CreateObjectStatement& create) {
  clear_plan_cache_candidate();
  RETURN_IF_FAIL(create.RunSideEffect());
  database_->BumpSchemaEpoch();
  vector<Value> cells;
  result_column_names_.clear();
  for (const NE& item : create.ResultProjection()) {
    result_column_names_.push_back(item.name);
    cells.push_back(
        (item.expression && item.expression->Type() == TT::kConstantValue)
            ? item.expression->AsConstantValue().GetValue()
            : Value());
  }
  return Executor(make_shared<ConstantExecutor>(Row(std::move(cells))));
}

ExecOr SqlEngine::ExecuteDropView(Txn& ctx, const DropViewStatement& drop) {
  const Str& name = drop.ViewName();
  last_dml_table_ = name;
  clear_plan_cache_candidate();
  const Str lowered = Low(name);
  auto& reg = ViewRegistry();
  if (auto it = reg.find(lowered); it != reg.end() && it->second.is_temp) {
    RegisterTempViewTxnUndo(database_, ctx.txn_, lowered, it->second);
    reg.erase(it);
    database_->BumpSchemaEpoch();
    return TagResult("DROP VIEW");
  }
  const auto def = database_->GetViewDefinition(ctx, name);
  if (!def) {
    if (def.GetStatus() != SC::kNotExists) {
      return PropagateErr(&last_error_, def.GetStatus());
    }
    return TagOrFail(drop.IfExists(), "DROP VIEW", &last_error_, SC::kNotExists,
                     "view " + name + " does not exist", false);
  }
  RETURN_IF_FAIL(database_->DeleteViewDefinition(ctx, name));
  reg.erase(lowered);
  return TagResult("DROP VIEW");
}

ExecOr SqlEngine::ExecuteCreateIndex(Txn& ctx,
                                     const CreateIndexStatement& create) {
  last_dml_table_ = create.TableName();
  clear_plan_cache_candidate();
  ASSIGN_OR_RETURN(TablePtr, table,
                   GetTableOrErr(ctx, create.TableName(), &last_error_, true));
  const SV tag = create.Vector()   ? "CREATE VECTOR INDEX"
                 : create.Search() ? "CREATE SEARCH INDEX"
                                   : "CREATE INDEX";
  if (TableHasIndex(*table, Low(create.Name()))) {
    return TagOrFail(create.IfNotExists(), tag, &last_error_,
                     SC::kAlreadyExists,
                     "index already exists: " + create.Name());
  }
  vector<size_t> k_off, s_off;
  RETURN_IF_FAIL(ResolveUniqueCols(table->GetSchema(), create.Keys(), "index",
                                   SC::kInvalidArgument, true, &k_off,
                                   &last_error_, true, "repeated"));
  RETURN_IF_FAIL(ResolveUniqueCols(table->GetSchema(), create.Storing(),
                                   "index", SC::kInvalidArgument, true, &s_off,
                                   &last_error_, true, "repeated"));
  const Str phys(table->GetSchema().Name());
  const IndexMode mode = create.Vector()   ? IndexMode::kNonUnique
                         : create.Search() ? IndexMode::kSearchBigram
                         : create.Unique() ? IndexMode::kUnique
                                           : IndexMode::kNonUnique;
  IndexSchema is(create.Name(), vector<slot_t>(k_off.begin(), k_off.end()),
                 vector<slot_t>(s_off.begin(), s_off.end()), mode);
  const Status st = create.Vector()
                        ? database_->CreateVectorIndex(ctx, phys, is)
                        : database_->CreateIndex(ctx, phys, is);
  if (!st.ok()) {
    return PropagateErr(&last_error_, st);
  }
  ctx.EraseCachedRelation(create.TableName());
  return TagResult(tag);
}

ExecOr SqlEngine::ExecuteDropIndex(Txn& ctx, const DropIndexStatement& drop) {
  last_dml_table_ =
      drop.TableName().empty() ? drop.IndexName() : drop.TableName();
  clear_plan_cache_candidate();
  const Str lowered = Low(drop.IndexName());
  if (lowered.starts_with("__pk_")) {
    return FailInv(&last_error_, "cannot drop internal primary key index: " +
                                     drop.IndexName());
  }
  const uint64_t db_id = database_->CatalogInstanceId();
  Str target = drop.TableName();
  if (!target.empty()) {
    target = ResolveSessionTempTable(db_id, target).value_or(target);
  } else {
    // Search persistent tables first, then this session's TEMP tables only.
    ASSIGN_OR_RETURN(vector<Str>, persistent, database_->TryListTables(ctx));
    vector<Str> matched;
    auto probe = [&](const Str& tn) {
      if (const auto t = database_->GetTable(ctx, tn);
          t && TableHasIndex(t.Value(), lowered)) {
        matched.push_back(tn);
      }
    };
    rg::for_each(persistent, probe);
    if (matched.empty()) {
      for (const auto& [l, p] : SnapshotSessionTempTables(db_id)) {
        probe(p);
      }
    }
    if (matched.empty()) {
      return TagOrFail(drop.IfExists(), "DROP INDEX", &last_error_,
                       SC::kNotExists,
                       "index " + drop.IndexName() + " does not exist");
    }
    if (matched.size() > 1) {
      return Fail(&last_error_, SC::kConflicts,
                  "index " + drop.IndexName() + " exists on multiple tables");
    }
    target = std::move(matched[0]);
  }
  const Status st = database_->DropIndex(ctx, drop.IndexName(), target);
  if (st == SC::kNotExists && drop.IfExists()) {
    return TagResult("DROP INDEX");
  }
  if (!st.ok()) {
    return PropagateErr(&last_error_, st);
  }
  ctx.EraseCachedRelation(drop.TableName().empty() ? target : drop.TableName());
  return TagResult("DROP INDEX");
}

ExecOr SqlEngine::ExecuteAlterTable(Txn& ctx,
                                    const AlterTableStatement& alter) {
  const AlterTableAction& act = alter.Action();
  const Str& tname = alter.TableName();
  last_dml_table_ =
      act.kind == AlterTableAction::Kind::kRenameTo ? act.new_name : tname;
  const uint64_t db_id = database_->CatalogInstanceId();
  const auto tp = ResolveSessionTempTable(db_id, tname);
  const Str& phys = tp ? *tp : tname;
  switch (act.kind) {
    case AlterTableAction::Kind::kRenameTo: {
      const Str old_l = Low(tname), new_l = Low(act.new_name);
      RETURN_IF_FAIL(CheckNotReservedTempName(new_l, nullptr));
      RETURN_IF_FAIL(GetDbTableOrErr(*database_, ctx, phys, tname, &last_error_)
                         .GetStatus());
      if (HasTempView(new_l)) {
        return StatusError(SC::kAlreadyExists,
                           "view " + act.new_name + " already exists");
      }
      RETURN_IF_FAIL(
          CheckTempViewsNoRef("rename table", tname, old_l, nullptr));
      if (tp) {
        if (new_l == old_l) {
          return TagResult("ALTER TABLE");
        }
        if (ResolveSessionTempTable(db_id, act.new_name)) {
          return StatusError(SC::kAlreadyExists,
                             "table " + act.new_name + " already exists");
        }
        const Str new_phys =
            MakeTempTablePhysicalName(TempTableSessionScope(), act.new_name);
        RETURN_IF_FAIL(database_->RenameTable(ctx, *tp, new_phys));
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, old_l, tp);
        RegisterTempTableTxnUndo(database_, ctx.txn_, db_id, new_l, nullopt);
        EraseSessionTempTable(db_id, old_l);
        SetSessionTempTable(db_id, new_l, new_phys);
        for (const Str& r : {tname, act.new_name, *tp, new_phys}) {
          ctx.EraseCachedRelation(r);
        }
        return TagResult("ALTER TABLE");
      }
      RETURN_IF_FAIL(database_->RenameTable(ctx, tname, act.new_name));
      ctx.EraseCachedRelation(tname);
      return TagResult("ALTER TABLE");
    }
    case AlterTableAction::Kind::kRenameColumn: {
      ASSIGN_OR_RETURN(
          Table, tbl,
          GetDbTableOrErr(*database_, ctx, phys, tname, &last_error_));
      if (act.if_exists && tbl.GetSchema().Offset(CN("", act.old_column)) < 0) {
        return TagResult("ALTER TABLE");
      }
      if (Low(act.old_column) != Low(act.new_name)) {
        RETURN_IF_FAIL(CheckTempViewsNoRef("rename column", act.old_column,
                                           Low(tname), nullptr));
      }
      RETURN_IF_FAIL(
          database_->RenameColumn(ctx, phys, act.old_column, act.new_name));
      ctx.EraseCachedRelation(tname);
      if (tp) {
        ctx.EraseCachedRelation(*tp);
      }
      return TagResult("ALTER TABLE");
    }
    case AlterTableAction::Kind::kAddColumn: {
      if (!act.added_column.has_value()) {
        return FailInvCode(&last_error_, "ADD COLUMN requires a column");
      }
      RETURN_IF_FAIL(GetDbTableOrErr(*database_, ctx, phys, tname, &last_error_)
                         .GetStatus());
      if (const Status st = database_->AddColumn(ctx, phys, *act.added_column,
                                                 act.if_not_exists);
          !st.ok()) {
        return PropagateErr(&last_error_, st);
      }
      ctx.EraseCachedRelation(tname);
      if (tp) {
        ctx.EraseCachedRelation(*tp);
      }
      return TagResult("ALTER TABLE");
    }
  }
  return FailCode(&last_error_, SC::kNotImplemented,
                  "unsupported ALTER TABLE action");
}

Status SqlEngine::ExplainDmlPlanOnly(Txn& ctx, const Statement& statement,
                                     Str* plan_text, bool* has_pipeline,
                                     Str* pipeline_text, Str* ir_text) {
  std::ostringstream oss;
  auto render_select = [&](const SelectStatement& src, int indent) -> Status {
    NestedPrepareState nested(*this);
    ASSIGN_OR_RETURN(
        Executor, exec,
        PrepareStatement(ctx, std::make_unique<SelectStatement>(src)));
    exec->Explain(oss, indent);
    if (const auto* pipe = (pipeline_text != nullptr || ir_text != nullptr)
                               ? UnwrapPipeline(exec.get())
                               : nullptr) {
      if (pipeline_text != nullptr) {
        *pipeline_text = pipe->ExplainPipeline();
      }
      if (ir_text != nullptr) {
        *ir_text = pipe->ExplainIr();
      }
      if (has_pipeline != nullptr) {
        *has_pipeline = true;
      }
    }
    return kOk;
  };
  auto render_scan = [&](const Str& tname, const Str& alias,
                         const Schema& schema, Expr where) {
    if (ContainsQuery(where)) {
      oss << "\n  Filter: " << (where ? where->ToString() : "TRUE");
    } else {
      if (where && !alias.empty() && schema.ColumnCount() > 1) {
        where = BindAliasQual(where, alias, false);
      }
      if (ce_feedback_ != nullptr && database_ != nullptr &&
          !ctx.HasUncommittedStatsUpdate()) {
        const Str lower =
            AsciiToLower(schema.Name().empty() ? SV(tname) : SV(schema.Name()));
        (void)ce_feedback_->SyncTableStatsEpoch(
            lower, database_->TableStatsEpoch(lower));
      }
      if (auto plan = OptimizeDmlSource(
              ctx, tname, std::move(where), AllColSelect(tname, schema), true,
              nullptr, BuildOptimizerOptions(), true)) {
        oss << "\n";
        plan.Value()->Explain(oss, 2);
      } else {
        oss << "\n  FullScan (table=" << tname << ")";
      }
    }
  };
  switch (statement.Type()) {
    case ST::kInsert: {
      const auto& ins = dynamic_cast<const InsertStatement&>(statement);
      ASSIGN_OR_RETURN(TablePtr, table, ctx.GetTable(ins.TableName()));
      const Schema& schema = table->GetSchema();
      vector<size_t> seen;
      RETURN_IF_FAIL(ResolveUniqueCols(schema, ins.Columns(), "INSERT",
                                       SC::kNotExists, false, &seen,
                                       &last_error_));
      if (!ins.Query() && ins.Values().empty()) {
        return FailInvCode(
            &last_error_, "INSERT requires at least one VALUES row or a query");
      }
      const size_t expected =
          ins.Columns().empty() ? schema.ColumnCount() : seen.size();
      for (const auto& vr : ins.Values()) {
        if (vr.size() != expected &&
            (!ins.Columns().empty() || vr.size() != 1)) {
          return FailInvCode(&last_error_,
                             "INSERT value count does not match table schema");
        }
      }
      oss << "Insert (table=" << ins.TableName();
      if (!ins.Columns().empty()) {
        oss << ", columns=" << ins.Columns().size();
      }
      oss << ")";
      if (ins.Query()) {
        oss << "\n";
        RETURN_IF_FAIL(render_select(*ins.Query(), 2));
      } else {
        oss << "\n  Values (rows=" << ins.Values().size() << ")";
      }
      break;
    }
    case ST::kUpdate: {
      const auto& upd = dynamic_cast<const UpdateStatement&>(statement);
      ASSIGN_OR_RETURN(TablePtr, table, ctx.GetTable(upd.TableName()));
      const Schema& schema = table->GetSchema();
      oss << "Update (table=" << upd.TableName()
          << ", assignments=" << upd.SetClause().size() << ")";
      if (upd.HasNestedDml()) {
        oss << "\n  NestedArrayUpdate";
        break;
      }
      const Str& alias = upd.Alias();
      bool dotted = false, plain = false;
      vector<bool> seen(schema.ColumnCount(), false);
      for (const auto& [raw, expr] : upd.SetClause()) {
        const CN t = StripRelQual(raw, upd.TableName(), alias);
        if (!t.schema.empty() && !t.name.empty()) {
          dotted = true;
          continue;
        }
        plain = true;
        if (schema.ColumnCount() == 1 && !alias.empty() &&
            IdEq(t.name, alias)) {
          seen[0] = true;
          continue;
        }
        const int off = schema.Offset(CN(t.name));
        if (off < 0) {
          return FailCode(&last_error_, SC::kNotExists,
                          "unknown UPDATE column: " + t.name);
        }
        if (seen[static_cast<size_t>(off)]) {
          return FailInvCode(
              &last_error_,
              "UPDATE SET target appears more than once: " + t.name);
        }
        seen[static_cast<size_t>(off)] = true;
      }
      if (dotted && plain) {
        return FailInvCode(&last_error_, Str(kMixedUpdateSetMsg));
      }
      if (dotted) {
        oss << "\n  StructFieldUpdate";
      } else {
        render_scan(upd.TableName(), alias, schema, upd.WhereClause());
      }
      break;
    }
    case ST::kDelete: {
      const auto& rem = dynamic_cast<const DeleteStatement&>(statement);
      ASSIGN_OR_RETURN(TablePtr, table, ctx.GetTable(rem.TableName()));
      oss << "Delete (table=" << rem.TableName() << ")";
      render_scan(rem.TableName(), rem.Alias(), table->GetSchema(),
                  rem.WhereClause());
      break;
    }
    case ST::kMerge: {
      const auto& m = dynamic_cast<const MergeStatement&>(statement);
      RETURN_IF_FAIL(ctx.GetTable(m.TargetTable()).GetStatus());
      RETURN_IF_FAIL(
          CheckMergeWhenClauses(m.Clauses(), nullptr, nullptr, &last_error_));
      oss << "Merge (target=" << m.TargetTable()
          << ", clauses=" << m.Clauses().size() << ")";
      if (m.Source()) {
        oss << "\n  Source:\n";
        RETURN_IF_FAIL(render_select(*m.Source(), 4));
      }
      break;
    }
    default:
      return FailCode(&last_error_, SC::kNotImplemented,
                      Str(kUnsupportedExplainMsg));
  }
  *plan_text = oss.str();
  return kOk;
}

ExecOr SqlEngine::ExecuteExplain(
    Txn& ctx, SV /*sql*/, const ExplainRequest& explain,
    std::unique_ptr<Statement> statement,
    std::chrono::steady_clock::time_point planning_start) {
  const ST st_type = statement->Type();
  const bool is_dml =
      In(st_type, ST::kInsert, ST::kUpdate, ST::kDelete, ST::kMerge);
  if (st_type != ST::kSelect && !is_dml) {
    return FailCode(&last_error_, SC::kNotImplemented,
                    Str(kUnsupportedExplainMsg));
  }
  last_statement_type_ = ST::kSelect;
  last_dml_table_.clear();
  last_dml_has_returning_ = false;
  last_dml_returning_insert_.reset();
  // Track non-outer, non-CTE base tables (by alias) for JoinElimination tag.
  vector<Str> base_tables;
  bool has_inner = false;
  if (const auto* sel = dynamic_cast<const SelectStatement*>(statement.get())) {
    std::unordered_set<Str> ctes;
    for (const auto& [cn, cq] : sel->WithQueries()) {
      ctes.insert(Low(cn));
    }
    for (const SelectSource& s : sel->Sources()) {
      if (s.table.empty() || s.unnest || s.query ||
          In(s.join_type, JoinType::kLeft, JoinType::kRight, JoinType::kFull) ||
          ctes.contains(Low(s.table))) {
        continue;
      }
      auto exists = ctx.TableExists(s.table);
      if (!exists) {
        last_error_ = "failed to check table " + s.table + ": " +
                      exists.GetStatus().GetMessage();
        return exists.GetStatus();
      }
      if (!exists.Value()) {
        continue;
      }
      has_inner |= s.join_type == JoinType::kInner;
      base_tables.push_back(s.alias.empty() ? s.table : s.alias);
    }
  }
  auto finish = [&](SV text) -> Executor {
    last_statement_type_ = ST::kSelect;
    last_dml_table_.clear();
    last_dml_has_returning_ = false;
    last_dml_returning_insert_.reset();
    result_column_names_ = {"QUERY PLAN"};
    result_column_types_ = {VT::kVarChar};
    result_columns_.clear();
    return make_shared<ConstantExecutor>(ExplainRows(text));
  };
  auto append_pipe = [](std::ostringstream& out, bool has, SV text) {
    out << "\n"
        << (has ? text : "Pipeline: (not lowered to pipeline executor)");
  };
  // PipelineExecutor::Explain and Dump both emit graph_.column_flow directly;
  // strip those embedded copies when EXPLAIN (IR) prints the dedicated IR:
  // section so Rules fired: / downgrade= lines are not double-counted and IR
  // tokens cannot collide with JoinElimination alias matching.
  auto strip_embedded_ir = [](Str* rendered, SV ir_text) {
    if (ir_text.empty()) {
      return;
    }
    for (size_t p = rendered->find(ir_text); p != kNpos;
         p = rendered->find(ir_text, p)) {
      rendered->erase(p, ir_text.size());
    }
  };
  auto append_ir = [](std::ostringstream& out, bool has, SV text) {
    if (!has) {
      out << "\nIR: (not lowered to pipeline executor)";
      return;
    }
    while (!text.empty() && text.back() == '\n') {
      text.remove_suffix(1);
    }
    if (text.empty()) {
      out << "\nIR: (empty)";
      return;
    }
    out << "\nIR:\n" << text;
  };
  auto to_ms = [](auto dur) {
    return std::chrono::duration<double, std::milli>(dur).count();
  };
  OocQueryMetrics ooc_metrics;
  eager_execution_duration_ = std::chrono::steady_clock::duration::zero();
  eager_execution_depth_ = 0;
  auto run_scoped = [&](const std::atomic<bool>* cancel, bool cap_pipe,
                        auto&& fn) {
    OocQueryScope ooc_scope(&ooc_metrics);
    const bool prev = CapturePipelineExplain();
    const bool prev_suppress_fb = suppress_ce_feedback_record_;
    if (cap_pipe) {
      SetCapturePipelineExplain(true);
    }
    // EXPLAIN [ANALYZE] may read session CE feedback for inspection, but must
    // not record new observations into it.
    suppress_ce_feedback_record_ = true;
    const ScopeExit restore([&] {
      if (cap_pipe) {
        SetCapturePipelineExplain(prev);
      }
      suppress_ce_feedback_record_ = prev_suppress_fb;
    });
    Transaction::ScopedThreadStatementDeadline dl(
        ctx.txn_.StatementDeadlineNs(), cancel);
    return fn();
  };
  auto check_dl = [&]() -> Status {
    return (ctx.txn_.HasStatementTimeout() || ctx.txn_.IsCanceled())
               ? ctx.txn_.CheckStatementTimeout()
               : kOk;
  };
  if (!explain.analyze && is_dml) {
    Str dml_plan, dml_pipe, dml_ir;
    bool has_pipe = false;
    RETURN_IF_FAIL(run_scoped(nullptr, true, [&]() -> Status {
      RETURN_IF_FAIL(ExplainDmlPlanOnly(ctx, *statement, &dml_plan, &has_pipe,
                                        explain.pipeline ? &dml_pipe : nullptr,
                                        explain.ir ? &dml_ir : nullptr));
      return check_dl();
    }));
    const auto plan_end = std::chrono::steady_clock::now();
    if (explain.ir && has_pipe) {
      strip_embedded_ir(&dml_plan, dml_ir);
    }
    std::ostringstream out;
    out << dml_plan;
    if (explain.pipeline) {
      append_pipe(out, has_pipe, dml_pipe);
    }
    if (explain.ir) {
      append_ir(out, has_pipe, dml_ir);
    }
    out << "\nPlanning Time: " << to_ms(plan_end - planning_start) << " ms";
    return finish(out.str());
  }
  const auto cancel = ctx.txn_.CancelSignal();
  ExecOr prepared = run_scoped(cancel.get(), true, [&]() -> ExecOr {
    auto res = PrepareStatement(ctx, std::move(statement));
    RETURN_IF_FAIL(check_dl());
    return res;
  });
  const auto plan_end = std::chrono::steady_clock::now();
  if (!prepared) {
    return prepared.GetStatus();
  }
  PageManager* pm = ctx.txn_.GetPageManager();
  auto read_cache = [&]() -> pair<uint64_t, uint64_t> {
    return pm != nullptr ? pair{pm->CacheHits(), pm->CacheMisses()}
           : database_ != nullptr
               ? pair{database_->CacheHits(), database_->CacheMisses()}
               : pair<uint64_t, uint64_t>{0, 0};
  };
  const auto [init_hits, init_misses] = read_cache();
  uint64_t rows = 0;
  auto exec_end = plan_end;
  if (explain.analyze) {
    // Wrap only the drained handle so UnwrapPipeline / PlannedExplainExecutor
    // still inspect the underlying executor directly.
    Executor run_exec =
        is_dml ? MaybeWrapDmlFreshnessTracker(ctx, prepared.Value())
               : prepared.Value();
    // EXPLAIN bypasses FinishPrepareWithTimeout; enforce deadline per batch.
    RETURN_IF_FAIL(run_scoped(cancel.get(), false, [&]() -> Status {
      DataChunk chunk;
      while (run_exec->NextBatch(&chunk) != 0) {
        rows += chunk.Size();
        RETURN_IF_FAIL(check_dl());
      }
      return run_exec->GetStatus();
    }));
    exec_end = std::chrono::steady_clock::now();
  }
  const PlannedExplainExecutor* planned_explain =
      FindPlannedExplain(prepared.Value().get());
  const AdaptiveWaveBoundaryExecutor* l1b_exec =
      explain.analyze ? FindAdaptiveWaveBoundary(prepared.Value().get())
                      : nullptr;
  const auto* pipe = (explain.analyze || explain.pipeline || explain.ir)
                         ? UnwrapPipeline(prepared.Value().get())
                         : nullptr;
  if (explain.analyze && planned_explain != nullptr) {
    planned_explain->SetObservedRootRows(rows);
    if (l1b_exec != nullptr) {
      planned_explain->SetObservedNodeFacts(l1b_exec->CollectRuntimeFacts());
    } else if (pipe != nullptr) {
      planned_explain->SetObservedNodeFacts(pipe->CollectRuntimeFacts());
    }
  }
  const Str ir_text =
      (explain.ir && pipe != nullptr) ? pipe->ExplainIr() : Str{};
  std::ostringstream out;
  {
    std::ostringstream plan_oss;
    prepared.Value()->Explain(plan_oss, 0);
    Str plan_str = plan_oss.str();
    if (explain.ir) {
      strip_embedded_ir(&plan_str, ir_text);
    }
    out << plan_str;
  }
  if (explain.pipeline) {
    append_pipe(out, pipe != nullptr,
                pipe != nullptr ? pipe->ExplainPipeline() : "");
  }
  // Exclude the "Plan nodes:" summary from JoinElimination token matching so
  // tokens like "n/a" or "cost" cannot collide with short table aliases.
  Str body = out.str();
  if (const size_t pn = body.find("\nPlan nodes:"); pn != kNpos) {
    const size_t pipe_pos = body.find("\nPipeline:", pn);
    body.erase(pn, pipe_pos == kNpos ? kNpos : pipe_pos - pn);
  }
  constexpr std::array<SV, 4> kScans{"FullScan", "SeqScan", "IndexScan",
                                     "IndexOnlyScan"};
  if (has_inner &&
      rg::any_of(kScans, [&](SV s) { return body.find(s) != kNpos; })) {
    const Str body_l = Low(body);
    auto present = [&](SV id) {
      if (id.empty()) {
        return false;
      }
      auto is_id = [](char c) { return IsWord(c) || c == '$'; };
      for (size_t p = 0; (p = body_l.find(id, p)) != kNpos; ++p) {
        const size_t e = p + id.size();
        if ((p == 0 || !is_id(body_l[p - 1])) &&
            (e == body_l.size() || !is_id(body_l[e]))) {
          return true;
        }
      }
      return false;
    };
    bool survives = false, eliminated = false;
    for (const Str& t : base_tables) {
      (present(Low(t)) ? survives : eliminated) = true;
    }
    if (eliminated && survives) {
      out << "\nJoinElimination";
    }
  }
  if (explain.ir) {
    append_ir(out, pipe != nullptr, ir_text);
  }
  if (explain.analyze) {
    std::ostringstream dump_oss;
    prepared.Value()->Dump(dump_oss, 0);
    Str dump_str = dump_oss.str();
    if (explain.ir) {
      strip_embedded_ir(&dump_str, ir_text);
    }
    out << "\nRuntime: " << dump_str;
  }
  const auto total_prep = plan_end - planning_start;
  const auto eager = std::min(eager_execution_duration_, total_prep);
  out << "\nPlanning Time: " << to_ms(total_prep - eager) << " ms";
  if (explain.analyze) {
    out << "\nActual Rows: " << rows;
    if (planned_explain != nullptr && planned_explain->RootRowsExact()) {
      out << "\nQ-Error: "
          << FormatQError(planned_explain->EstimatedRows(), rows);
    }
    out << "\nExecution Time: " << to_ms((exec_end - plan_end) + eager)
        << " ms";
    if (pm != nullptr || database_ != nullptr) {
      const auto [hits, misses] = read_cache();
      out << "\nBuffer Pool: " << (hits - init_hits) << " hits, "
          << (misses - init_misses) << " misses";
    }
    const auto& mem = ProcessMemoryBudget::Global();
    const uint64_t rss = platform::CurrentProcessRssBytes();
    const uint64_t tracked = mem.TotalUsed();
    const auto ooc = ooc_metrics.Snapshot();
    out << "\nMemory: tracked=" << tracked
        << "B peak_tracked=" << mem.TotalPeak() << "B rss=" << rss
        << "B unaccounted_rss=" << (rss > tracked ? rss - tracked : 0)
        << "B pools(storage=" << mem.StorageUsed()
        << "B, columnar=" << mem.ColumnarUsed()
        << "B, query=" << mem.QueryUsed() << "B, tx=" << mem.TxUsed()
        << "B)\nOOC: op_peak=" << ooc.op_peak_bytes
        << "B spill_bytes=" << ooc.spill_bytes
        << "B spill_ops=" << ooc.spill_ops
        << " max_depth=" << ooc.max_partition_depth
        << " skew_fallbacks=" << ooc.skew_fallbacks
        << " reclaim_calls=" << ooc.reclaim_calls;
    ooc.ExplainPressure(out);
  }
  if (explain.format_json) {
    auto json_escape = [](SV s) {
      Str res;
      res.reserve(s.size() + 8);
      for (const char c : s) {
        switch (c) {
          case '"':
            res += "\\\"";
            break;
          case '\\':
            res += "\\\\";
            break;
          case '\n':
            res += "\\n";
            break;
          case '\r':
            res += "\\r";
            break;
          case '\t':
            res += "\\t";
            break;
          default:
            res.push_back(c);
            break;
        }
      }
      return res;
    };
    const Str text = out.str();
    std::ostringstream js;
    js << std::setprecision(std::numeric_limits<double>::digits10);
    js << "{\"format\":\"json\",\"planning_ms\":" << to_ms(total_prep - eager);
    if (explain.analyze) {
      js << ",\"execution_ms\":" << to_ms((exec_end - plan_end) + eager)
         << ",\"actual_rows\":" << rows;
    }
    if (const auto* pe = planned_explain) {
      const auto& pi = pe->Info();
      js << ",\"rule\":\"" << json_escape(pi.rule_name)
         << "\",\"physical_operator\":\"" << json_escape(pi.physical_operator)
         << "\",\"estimated_rows\":" << pe->EstimatedRows();
      if (explain.analyze && pe->RootRowsExact()) {
        js << ",\"q_error\":\""
           << json_escape(FormatQError(pe->EstimatedRows(), rows)) << "\"";
      }
      if (pi.local_cost.has_value() && std::isfinite(*pi.local_cost)) {
        js << ",\"local_cost\":" << *pi.local_cost;
      }
      if (pi.cumulative_cost.has_value() &&
          std::isfinite(*pi.cumulative_cost)) {
        js << ",\"cumulative_cost\":" << *pi.cumulative_cost;
      }
      if (pi.consumed_steps.has_value()) {
        js << ",\"consumed_steps\":" << *pi.consumed_steps;
      }
      if (pi.step_budget.has_value()) {
        js << ",\"step_budget\":" << *pi.step_budget;
      }
      js << ",\"search_incomplete\":"
         << (pe->SearchIncomplete() ? "true" : "false");
      if (!pi.truncation_reason.empty()) {
        js << ",\"truncation_reason\":\"" << json_escape(pi.truncation_reason)
           << "\"";
      }
      if (!pi.fallback_reason.empty()) {
        js << ",\"fallback_reason\":\"" << json_escape(pi.fallback_reason)
           << "\"";
      }
      js << ",\"nodes\":[";
      for (size_t ni = 0; ni < pe->Nodes().size(); ++ni) {
        const PlanNodeExplain& n = pe->Nodes()[ni];
        if (ni > 0) js << ',';
        js << "{\"depth\":" << n.depth << ",\"resource_id\":" << n.resource_id
           << ",\"operator\":\"" << json_escape(n.label)
           << "\",\"est_rows\":" << n.est_rows;
        if (n.local_cost.has_value() && std::isfinite(*n.local_cost)) {
          js << ",\"local_cost\":" << *n.local_cost;
        }
        if (n.cumulative_cost.has_value() &&
            std::isfinite(*n.cumulative_cost)) {
          js << ",\"cumulative_cost\":" << *n.cumulative_cost;
        }
        if (n.build_left.has_value()) {
          js << ",\"build_side\":\"" << (*n.build_left ? "left" : "right")
             << "\"";
        }
        if (n.dynamic_filter) {
          js << ",\"dynamic_filter\":true";
        }
        if (!n.join_keys.empty()) {
          js << ",\"join_keys\":[";
          for (size_t ki = 0; ki < n.join_keys.size(); ++ki) {
            if (ki > 0) js << ',';
            js << '"' << json_escape(n.join_keys[ki]) << '"';
          }
          js << ']';
        }
        if (explain.analyze) {
          if (const auto obs = pe->ObservedNode(ni); obs.has_value()) {
            js << ",\"actual_rows\":" << obs->rows;
            if (obs->exact_for_q_error) {
              js << ",\"q_error\":\""
                 << json_escape(FormatQError(n.est_rows, obs->rows)) << "\"";
            } else {
              js << ",\"q_error\":null";
            }
          } else {
            js << ",\"actual_rows\":null,\"q_error\":null";
          }
        }
        if (!n.truncation_reason.empty()) {
          js << ",\"truncation_reason\":\"" << json_escape(n.truncation_reason)
             << "\"";
        }
        if (!n.fallback_reason.empty()) {
          js << ",\"fallback_reason\":\"" << json_escape(n.fallback_reason)
             << "\"";
        }
        js << '}';
      }
      js << ']';
    }
    js << ",\"plan_lines\":[";
    bool first = true;
    size_t pos = 0;
    while (pos <= text.size()) {
      const size_t nl = text.find('\n', pos);
      const SV line =
          nl == kNpos ? SV(text).substr(pos) : SV(text).substr(pos, nl - pos);
      if (!first) js << ',';
      first = false;
      js << '"' << json_escape(line) << '"';
      if (nl == kNpos) break;
      pos = nl + 1;
    }
    js << "]}";
    return finish(js.str());
  }
  return finish(out.str());
}

// NOLINTNEXTLINE(misc-use-internal-linkage): used by sql_engine_extra_test.cpp
size_t ActiveTempTableUndoHookCountForTest() {
  auto& reg = SharedUndoHooks<false>();
  std::scoped_lock lk(reg.mu);
  return reg.by_txn.size();
}
}  // namespace tinylamb
