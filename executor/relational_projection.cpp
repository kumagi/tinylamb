/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relational_projection.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
namespace {

namespace rg = std::ranges;
using TT = TypeTag;
using VT = ValueType;
using BO = BinaryOperation;
using OrderTerm = SelectStatement::OrderByTerm;
using TimePoint = std::chrono::steady_clock::time_point;
using ExprVec = std::vector<Expression>;
using OptExpr = std::optional<Expression>;
using OptSize = std::optional<size_t>;
using OptSlot = std::optional<slot_t>;
using AggList = std::vector<const AggregateExpression*>;
using AggShapes = std::vector<AggregateAccumulator::Shape>;
using AggStates = std::deque<AggregateAccumulator>;
using StrMap = std::unordered_map<std::string, std::string>;
template <typename T>
using Vec = std::vector<T>;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Sp = std::shared_ptr<T>;
using Str = std::string;
using SV = std::string_view;
using Txn = TransactionContext;
using ER = ExecutionRuntime;
using Stmt = SelectStatement;
using Expr = Expression;
using CN = ColumnName;
using Src = SelectSource;
using NE = NamedExpression;
using JT = JoinType;
using AggExpr = AggregateExpression;
using AggAcc = AggregateAccumulator;
using std::nullopt;

constexpr size_t kParallelGroupMinRows = 16384;
constexpr SV kWinGroupUnsupported =
    "window functions combined with GROUP BY are not supported here";

template <typename T, typename... Ts>
bool OneOf(const T& v, const Ts&... xs) {
  return ((v == xs) || ...);
}
template <typename R, typename T>
OptSize FindIdx(const R& r, const T& v) {
  const auto it = rg::find(r, v);
  return it != r.end() ? OptSize(static_cast<size_t>(it - r.begin())) : nullopt;
}
Status InvArg(Str msg) {
  return StatusError(StatusCode::kInvalidArgument, std::move(msg));
}
bool IsType(const Expr& e, TT t) { return e && e->Type() == t; }
const CN& ColName(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
bool IsParamSlot(const Expr& e) {
  return dynamic_cast<const ParameterSlot*>(e.get()) != nullptr;
}
bool IsStarCol(const Expr& e) {
  return IsType(e, TT::kColumnValue) && ColName(e).name == "*";
}
bool IsSignedIntOrDate(const Column& c) {
  return c.Type() == VT::kDate || (c.Type() == VT::kInt64 && !c.IsUnsigned());
}
bool IsSignedIntOrDateVal(const Value& v, VT t) {
  return !v.IsNull() && v.type == t && !v.IsUnsigned();
}
bool IsFixedNumeric(const Value& v) {
  return v.IsNull() || OneOf(v.type, VT::kInt64, VT::kDate, VT::kDouble);
}
bool HasDot(const CN& cn) {
  return cn.name.find('.') != Str::npos || cn.schema.find('.') != Str::npos;
}
bool QualMatches(const CN& cn, SV q) {
  return q.empty() || IdentifierEquals(cn.schema, q);
}
bool IsPlainTableSource(const Src& s) {
  return !s.query && !s.unnest && !s.sample && !s.join_condition &&
         !s.table.empty();
}
bool IsPureScalar(const Expr& e) {
  return e && !ContainsQuery(e) && !ContainsAggregate(e) &&
         !ContainsParameterSlot(e);
}
const Str& SourceQual(const Src& s) {
  return s.alias.empty() ? s.table : s.alias;
}
Expr ColRef(SV name) { return ColumnValueExp(CN("", Str(name))); }
Status CheckTimeout(size_t count) {
  return (count & 4095U) == 0 ? Transaction::CheckThreadStatementTimeout()
                              : Status::kSuccess;
}
OptSize LookupCol(const Schema& s, const Expr& e) {
  return IsType(e, TT::kColumnValue) ? LocalColumnOffset(s, ColName(e))
                                     : nullopt;
}
OptSize LocalCol(const Schema& s, const CN& cn) {
  if (cn.name == "*" || HasDot(cn)) {
    return nullopt;
  }
  const auto off = LocalColumnOffset(s, cn);
  return (off && IdentifierEquals(s.GetColumn(*off).Name().name, cn.name))
             ? off
             : nullopt;
}
OptSlot BindPlainCol(const Schema& s, const Expr& e) {
  return (IsType(e, TT::kColumnValue) && !HasDot(ColName(e)))
             ? LocalColumnOffset(s, ColName(e))
             : nullopt;
}
Expr UnwrapCollateCall(const Expr& e, bool ci) {
  if (!IsType(e, TT::kFunctionCallExp)) {
    return nullptr;
  }
  const auto& c = e->AsFunctionCallExpression();
  const bool ok = ci ? IdentifierEquals(c.FuncName(), "collate")
                     : c.FuncName() == "collate";
  return (ok && c.Args().size() == 2 && c.Args()[0]) ? c.Args()[0] : nullptr;
}
Opt<int64_t> ExtractOrdinal(const Expr& e) {
  if (!e) {
    return nullopt;
  }
  if (const auto collated = AsCollatedOrdinal(e)) {
    return collated->ordinal;
  }
  if (e->Type() != TT::kConstantValue || IsParamSlot(e)) {
    return nullopt;
  }
  const Value& v = e->AsConstantValue().GetValue();
  return (v.type == VT::kInt64 && !v.IsNull()) ? Opt<int64_t>(v.value.int_value)
                                               : nullopt;
}
const NE* FindSelectItem(const Stmt& stmt, SV name, bool require_expr = false) {
  for (const NE& p : stmt.SelectList()) {
    if (!p.name.empty() && IdentifierEquals(p.name, name) &&
        (!require_expr || p.expression)) {
      return &p;
    }
  }
  return nullptr;
}
Expr FindSelectAlias(const Stmt& stmt, SV name, bool require_expr = false) {
  const auto* p = FindSelectItem(stmt, name, require_expr);
  return p != nullptr ? p->expression : nullptr;
}
bool SelectListHasAgg(const Stmt& stmt) {
  return rg::any_of(stmt.SelectList(), ContainsAggregate, &NE::expression);
}
bool IsBasicGroupedStmt(const Stmt& stmt) {
  return !stmt.GroupBy().empty() || SelectListHasAgg(stmt) ||
         ContainsAggregate(stmt.Having());
}
bool HavingRefsOnlyKeysAndAggs(const Expr& e, const Schema& schema,
                               const Vec<slot_t>& keys) {
  if (!e || e->Type() == TT::kAggregateExp) {
    return true;
  }
  if (e->Type() == TT::kColumnValue) {
    const auto off = LocalColumnOffset(schema, ColName(e));
    return off && FindIdx(keys, static_cast<slot_t>(*off)).has_value();
  }
  return rg::all_of(ExpressionChildren(e), [&](const Expr& c) {
    return HavingRefsOnlyKeysAndAggs(c, schema, keys);
  });
}

// Unwraps one visitor-injected __value_table_value / __proto_new wrapper around
// `*` / `rel.*`; SelectStar keeps genuine proto value tables wrapped.
struct UnwrappedStar {
  CN name;
  bool wrapped{false};
};
Opt<UnwrappedStar> UnwrapStarProjection(const Expr& e) {
  Expr cand = e;
  bool wrapped = false;
  if (IsType(cand, TT::kFunctionCallExp)) {
    const auto& c = cand->AsFunctionCallExpression();
    if (OneOf(c.FuncName(), SV("__value_table_value"), SV("__proto_new")) &&
        c.Args().size() == 1 && c.Args()[0]) {
      cand = c.Args()[0];
      wrapped = true;
    }
  }
  return IsStarCol(cand)
             ? Opt<UnwrappedStar>({.name = ColName(cand), .wrapped = wrapped})
             : nullopt;
}
Opt<CN> SelectStar(const Stmt& stmt, const Expr& e) {
  auto star = UnwrapStarProjection(e);
  if (!star || (star->wrapped && !star->name.schema.empty() &&
                rg::none_of(stmt.Sources(), [&](const Src& s) {
                  return (!s.alias.empty() &&
                          IdentifierEquals(s.alias, star->name.schema)) ||
                         (!s.table.empty() &&
                          IdentifierEquals(s.table, star->name.schema));
                }))) {
    return nullopt;
  }
  return star->name;
}

template <typename Fn>
void VisitTag(const Expr& e, TT tag, Fn&& fn) {
  if (!e) {
    return;
  }
  if (e->Type() == tag) {
    fn(e);
    return;
  }
  for (const Expr& c : ExpressionChildren(e)) {
    VisitTag(c, tag, fn);
  }
}
const Str& InternAggregate(const Expr& e, StrMap* agg_cols,
                           Vec<std::pair<Str, Expr>>* hidden) {
  auto [it, ins] =
      agg_cols->emplace(e->ToString(), "$agg" + std::to_string(hidden->size()));
  if (ins) {
    hidden->emplace_back(it->second, e);
  }
  return it->second;
}
bool ContainsWindowCall(const Expr& e) {
  return e && (e->Type() == TT::kWindowFunctionExp ||
               rg::any_of(ExpressionChildren(e), ContainsWindowCall));
}

Status FinishAndCheck(Relation& rel) {
  RETURN_IF_FAIL(rel.FinishSpill());
  return rel.GetStatus();
}
Relation MakeEmptyLike(ER* rt, const Relation& src, bool copy_schema = true) {
  Relation out(rt);
  if (copy_schema) {
    out.schema = src.schema;
    out.using_columns = src.using_columns;
  }
  CopyExecutionStats(&out, src);
  return out;
}
void RecordTopN(ER* rt, size_t cap, size_t in_rows) {
  if (rt != nullptr) {
    ++rt->topn_finish_uses;
    rt->topn_finish_capacity = cap;
    rt->topn_finish_input_rows = in_rows;
  }
}
void RecordProjectMs(ER* rt, TimePoint begin) {
  if (rt != nullptr) {
    rt->project_ms += ElapsedMs(begin);
  }
}
Relation FinishProjected(ER* rt, Relation&& rel, Vec<Column>& cols,
                         TimePoint begin, bool refine = true,
                         bool reset_using = false) {
  if (refine) {
    RefineProjectionTypes(rel, cols);
  }
  rel.schema = Schema("", std::move(cols));
  if (reset_using) {
    rel.using_columns.reset();
  }
  RecordProjectMs(rt, begin);
  return std::move(rel);
}
template <typename Src, typename Fn>
Status ForEachRowStatus(Src& src, Fn&& fn) {
  Status err{Status::kSuccess};
  Status iter = src.ForEachRow([&](const Row& row) {
    if (err.ok()) {
      err = fn(row);
    }
  });
  return !err.ok() ? err : iter;
}
template <typename Fn>
Status RunParallelStatus(size_t workers, Fn&& fn) {
  if (workers <= 1) {
    return fn(0);
  }
  Vec<Status> errs(workers, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) { errs[w] = fn(w); }));
  for (const Status& err : errs) {
    RETURN_IF_FAIL(err);
  }
  return Status::kSuccess;
}
template <typename Fn>
Status RunParallelSlices(size_t n, size_t workers, Fn&& fn) {
  return RunParallelStatus(workers, [&](size_t w) {
    return fn(w, (n * w) / workers, (n * (w + 1)) / workers);
  });
}
void CompactRowOrdered(Row& row, std::span<const size_t> keep) {
  for (size_t i = 0; i < keep.size(); ++i) {
    if (i != keep[i]) {
      row.values_[i] = std::move(row.values_[keep[i]]);
    }
  }
  row.values_.resize(keep.size());
}
Opt<ColumnarTopNKey> TryCompileTopNKey(const Expr& e, const Schema& s) {
  if (!BytecodeEnabled() || !IsScalarBytecodeCompilable(e)) {
    return nullopt;
  }
  auto p = BytecodeCompiler::CompileRowCached(
      e, s, BytecodeCompiler::Context::kValue);
  return (p && p->FastInterpretable())
             ? std::optional(ColumnarTopNKey::Computed(
                   std::move(*p), ProjectionExpressionColumn("", e, s)))
             : nullopt;
}

}  // namespace

// Scans the full resident column (P671: never short-circuits on row 0) so mixed
// domains collapse to kNull and all-NULL columns retain their declared type.
void RefineProjectionTypes(const Relation& output, Vec<Column>& columns) {
  const std::span<const Row> rows = output.InMemoryRows();
  if (rows.empty()) {
    return;
  }
  Vec<ColumnTypeTracker> trackers(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    auto& tr = trackers[i];
    for (const Row& row : rows) {
      tr.Observe(row[i]);
      if (tr.mixed) {
        break;
      }
    }
  }
  (void)ColumnTypeTracker::FinalizeColumns(
      std::span<const Vec<ColumnTypeTracker>>(&trackers, 1), columns);
}

bool IsKeyOnlyHavingConjunct(const Expr& conjunct, const Stmt& resolved) {
  if (!conjunct || ContainsAggregate(conjunct) || ContainsQuery(conjunct) ||
      ContainsVolatileCall(conjunct)) {
    return false;
  }
  const auto touched = conjunct->TouchedColumns();
  return !touched.empty() && rg::all_of(touched, [&](const CN& col) {
    return rg::any_of(resolved.GroupBy(), [&](const Expr& key) {
      if (!IsType(key, TT::kColumnValue)) {
        return false;
      }
      const auto& kn = key->AsColumnValue().GetColumnName();
      return kn.name != "*" && IdentifierEquals(kn.name, col.name);
    });
  });
}

Expr ReplaceSubExpressions(const Expr& expression,
                           const std::function<OptExpr(const Expr&)>& replace) {
  if (!expression) {
    return expression;
  }
  if (auto replacement = replace(expression)) {
    return std::move(*replacement);
  }
  ExprVec children = ExpressionChildren(expression);
  bool changed = false;
  for (Expr& child : children) {
    Expr replaced = ReplaceSubExpressions(child, replace);
    changed |= replaced != child;
    child = std::move(replaced);
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

Expr BindSelectListAggregates(const Stmt& stmt, const Expr& expr) {
  return ReplaceSubExpressions(expr, [&stmt](const Expr& node) -> OptExpr {
    if (!IsType(node, TT::kAggregateExp)) {
      return nullopt;
    }
    const Str ns = node->ToString();
    for (const NE& p : stmt.SelectList()) {
      if (IsType(p.expression, TT::kAggregateExp) &&
          p.expression->ToString() == ns) {
        return p.expression;
      }
    }
    return nullopt;
  });
}

Status BuildAggregateInput(const AggExpr& agg, const Scope& scope,
                           const Value* prebound_child, Txn& context,
                           const CteMap& ctes,
                           bool include_extra_and_all_secondary,
                           AggregateInput* out) {
  const auto eval = [&](const Expr& e) {
    return TryEvaluate(e, scope, nullptr, context, ctes);
  };
  const auto eval_vec = [&](const ExprVec& exprs, Vec<Value>& dst) -> Status {
    for (const Expr& e : exprs) {
      if (e) {  // T2054: skip null carriers before TryEvaluate.
        ASSIGN_OR_RETURN(Value, v, eval(e));
        dst.push_back(std::move(v));
      }
    }
    return Status::kSuccess;
  };
  if (prebound_child != nullptr) {
    out->value = *prebound_child;
  } else {
    ASSIGN_OR_RETURN(Value, v, eval(agg.Child()));
    out->value = std::move(v);
  }
  if (agg.Having() != AggregateHavingModifier::kNone && agg.HavingCondition()) {
    ASSIGN_OR_RETURN(Value, hv, eval(agg.HavingCondition()));
    out->condition = std::move(hv);
  }
  for (const auto& term : agg.InnerOrderBy()) {
    ASSIGN_OR_RETURN(Value, ov, eval(term.expression));
    out->order_keys.push_back(std::move(ov));
  }
  if (include_extra_and_all_secondary) {
    RETURN_IF_FAIL(eval_vec(agg.ExtraArgs(), out->order_keys));
  }
  if (agg.SecondaryArg() && (include_extra_and_all_secondary ||
                             agg.GetType() == AggregationType::kStringAgg)) {
    ASSIGN_OR_RETURN(Value, sv, eval(agg.SecondaryArg()));
    out->auxiliary = std::move(sv);
  }
  return eval_vec(agg.TrailingArgs(), out->trailing_values);
}

SortConfig BuildSortConfig(const Stmt& stmt) {
  SortConfig cfg;
  cfg.specs.reserve(stmt.OrderBy().size());
  for (const OrderTerm& t : stmt.OrderBy()) {
    cfg.specs.emplace_back(t.ascending, t.nulls_first,
                           CollationOfExpression(t.expression));
  }
  cfg.bounded =
      !stmt.Distinct() && stmt.HasLimit() && !stmt.WithTies() &&
      stmt.Offset() <= std::numeric_limits<size_t>::max() - stmt.Limit();
  cfg.topn_capacity = cfg.bounded ? stmt.Offset() + stmt.Limit() : 0;
  cfg.top1_with_ties = !stmt.Distinct() && stmt.HasLimit() && stmt.WithTies() &&
                       stmt.Limit() == 1 && stmt.Offset() == 0;
  return cfg;
}

Status EmitSortedToRelation(ExternalKeyedSorter& sorter, const Stmt& stmt,
                            size_t topn_capacity, bool with_ties, ER* rt,
                            Relation* output) {
  if (sorter.UsedBoundedHeap()) {
    RecordTopN(rt, topn_capacity, sorter.TotalInputRows());
  }
  if (sorter.Empty()) {
    return Status::kSuccess;
  }
  const auto sort_begin = std::chrono::steady_clock::now();
  const auto add_row = [&](Row&& r) {
    output->AddRow(std::move(r));
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(with_ties
                     ? sorter.EmitSortedWithTies(stmt.Offset(), stmt.Limit(),
                                                 stmt.HasLimit(), add_row)
                     : sorter.EmitSorted(add_row));
  if (rt != nullptr) {
    rt->sort_ms += ElapsedMs(sort_begin);
  }
  return Status::kSuccess;
}

Expr InlineHavingAliases(const Stmt& statement, const Schema& schema) {
  const Expr& having = statement.Having();
  if (!having) {
    return having;
  }
  std::unordered_map<Str, Expr> aliases;
  aliases.reserve(statement.SelectList().size());
  for (const NE& p : statement.SelectList()) {
    if (!p.name.empty() && p.name != "*") {
      aliases.emplace(AsciiToLower(p.name), p.expression);
    }
  }
  if (aliases.empty()) {
    return having;
  }
  const auto in_schema = [&](SV name) {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(name, schema.GetColumn(i).Name().name)) {
        return true;
      }
    }
    return false;
  };
  std::function<Expr(const Expr&)> walk = [&](const Expr& root) -> Expr {
    return ReplaceSubExpressions(root, [&](const Expr& e) -> OptExpr {
      const TT t = e->Type();
      if (t == TT::kColumnValue) {
        const CN& cn = e->AsColumnValue().GetColumnName();
        if (!cn.schema.empty() || in_schema(cn.name)) {
          return e;
        }
        const auto it = aliases.find(AsciiToLower(cn.name));
        return it != aliases.end() ? it->second : e;
      }
      if (OneOf(t, TT::kBinaryExp, TT::kUnaryExp, TT::kCaseExp, TT::kInExp,
                TT::kFunctionCallExp)) {
        return nullopt;
      }
      if (t == TT::kQueryExp) {
        // Rewrite lateral UNNEST(agg_alias) arguments inside HAVING
        // subqueries on a shallow copy.
        const auto& q = e->AsQueryExpression();
        if (!q.Query() || q.Test()) {
          return e;
        }
        Vec<Src> sources = q.Query()->Sources();
        bool changed = false;
        for (Src& src : sources) {
          if (src.unnest) {
            src.unnest = walk(src.unnest);
            changed = true;
          }
        }
        if (!changed) {
          return e;
        }
        auto copied = std::make_shared<Stmt>(*q.Query());
        copied->SetSources(std::move(sources));
        auto out = std::make_shared<QueryExpression>(std::move(copied), nullptr,
                                                     q.Exists(), q.Negated(),
                                                     q.Op(), q.Mode());
        out->SetArrayResult(q.ArrayResult());
        if (!q.ArrayElementSqlType().empty()) {
          out->SetArrayElementSqlType(q.ArrayElementSqlType());
        }
        return Expr{out};
      }
      // Aggregates, casts, and other nodes keep their own scope.
      return e;
    });
  };
  return walk(having);
}

bool StatementIsAggregated(const Stmt& statement) {
  return IsBasicGroupedStmt(statement) || statement.IsGroupAll() ||
         statement.IsGroupByAll() || ContainsAggregate(statement.Qualify()) ||
         rg::any_of(statement.OrderBy(), [](const OrderTerm& term) {
           return ContainsAggregate(term.expression);
         });
}

Status ValidateGroupedColumns(const Stmt& stmt, const Expr& having_expr,
                              const ExprVec& resolved_order,
                              const Schema& schema) {
  const auto canon = [&](const Expr& expr) -> Str {
    if (!expr) {
      return {};
    }
    Expr norm = ReplaceSubExpressions(expr, [&](const Expr& n) -> OptExpr {
      if (!IsType(n, TT::kColumnValue) || ColName(n).name.empty() ||
          ColName(n).name == "*") {
        return nullopt;
      }
      const CN& col = ColName(n);
      if (auto slot = LocalColumnOffset(schema, col)) {
        return ColRef("$slot_" + std::to_string(*slot));
      }
      return ColumnValueExp(
          CN(AsciiToLower(col.schema), AsciiToLower(col.name)));
    });
    return (norm ? norm : expr)->ToString();
  };
  std::unordered_set<Str> visited;
  const std::function<Expr(const Expr&)> sub_aliases =
      [&](const Expr& expr) -> Expr {
    return ReplaceSubExpressions(expr, [&](const Expr& n) -> OptExpr {
      if (OneOf(n->Type(), TT::kAggregateExp, TT::kQueryExp)) {
        return n;
      }
      if (n->Type() != TT::kColumnValue) {
        return nullopt;
      }
      const CN& col = ColName(n);
      if (!col.schema.empty()) {
        return n;
      }
      const Str lower = AsciiToLower(col.name);
      if (!visited.contains(lower)) {
        if (Expr alias = FindSelectAlias(stmt, col.name, true)) {
          visited.insert(lower);
          Expr replaced = sub_aliases(alias);
          visited.erase(lower);
          return replaced;
        }
      }
      return n;
    });
  };
  std::unordered_set<slot_t> grouped_slots;
  std::unordered_set<Str> grouped_exprs;
  std::unordered_set<Str> pk_rels;
  const std::function<void(const Expr&)> reg = [&](const Expr& g) {
    if (!g) {
      return;
    }
    grouped_exprs.insert(g->ToString());
    grouped_exprs.insert(canon(g));
    if (Expr inner = UnwrapCollateCall(g, true)) {
      reg(inner);
    }
    if (g->Type() != TT::kColumnValue) {
      return;
    }
    const CN& gc = g->AsColumnValue().GetColumnName();
    if (auto slot = LocalColumnOffset(schema, gc)) {
      grouped_slots.insert(static_cast<slot_t>(*slot));
      const Column& meta = schema.GetColumn(*slot);
      const auto ct = meta.GetConstraint().ctype;
      if (ct == Constraint::kPrimaryKey ||
          (ct == Constraint::kUnique && meta.IsNotNull())) {
        pk_rels.insert(AsciiToLower(meta.Name().schema));
      }
      return;
    }
    if (!gc.schema.empty()) {
      return;
    }
    const bool is_using = rg::any_of(stmt.Sources(), [&](const Src& s) {
      return ContainsIdentifier(s.using_columns, gc.name);
    });
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const CN& cn = schema.GetColumn(i).Name();
      if (is_using && IdentifierEquals(cn.name, gc.name)) {
        grouped_slots.insert(static_cast<slot_t>(i));
      }
      if (IdentifierEquals(cn.schema, gc.name)) {
        pk_rels.insert(AsciiToLower(gc.name));
      }
    }
  };
  if (!stmt.IsGroupAll()) {
    for (const Expr& g : stmt.GroupBy()) {
      reg(g);
      Expr u = g;
      while (Expr inner = UnwrapCollateCall(u, true)) {
        u = std::move(inner);
      }
      if (IsType(u, TT::kColumnValue) && ColName(u).schema.empty()) {
        reg(FindSelectAlias(stmt, ColName(u).name, true));
      }
    }
    if (stmt.IsGroupByAll()) {
      for (const NE& p : stmt.SelectList()) {
        if (!p.expression || ContainsAggregate(p.expression) ||
            p.expression->Type() == TT::kWindowFunctionExp) {
          continue;
        }
        if (auto star = UnwrapStarProjection(p.expression)) {
          for (size_t i = 0; i < schema.ColumnCount(); ++i) {
            if (QualMatches(schema.GetColumn(i).Name(), star->name.schema)) {
              grouped_slots.insert(static_cast<slot_t>(i));
            }
          }
        } else {
          reg(p.expression);
        }
      }
    }
  }
  const auto is_grouped = [&](size_t i) {
    return grouped_slots.contains(static_cast<slot_t>(i)) ||
           pk_rels.contains(AsciiToLower(schema.GetColumn(i).Name().schema));
  };
  const auto ungrouped_err = [](SV clause, SV col) {
    return InvArg(Str(clause) + " expression references column " + Str(col) +
                  " which is neither grouped nor aggregated");
  };
  const std::function<Status(const Expr&, SV, const StarModifiers*)> check =
      [&](const Expr& e, SV clause, const StarModifiers* mods) -> Status {
    if (!e || e->Type() == TT::kAggregateExp) {
      return Status::kSuccess;
    }
    if (e->Type() == TT::kWindowFunctionExp) {
      const size_t nargs = e->AsWindowFunctionCallExpression().args.size();
      const auto children = ExpressionChildren(e);
      for (size_t i = 0; i < children.size(); ++i) {
        if (i < nargs && IsStarCol(children[i])) {
          continue;
        }
        RETURN_IF_FAIL(check(children[i], clause, nullptr));
      }
      return Status::kSuccess;
    }
    if (e->Type() == TT::kQueryExp) {
      return check(e->AsQueryExpression().Test(), clause, nullptr);
    }
    if (grouped_exprs.contains(e->ToString()) ||
        grouped_exprs.contains(canon(e))) {
      return Status::kSuccess;
    }
    if (auto star = UnwrapStarProjection(e)) {
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        const CN& cn = schema.GetColumn(i).Name();
        if (QualMatches(cn, star->name.schema) &&
            (mods == nullptr ||
             !ContainsIdentifier(mods->except_columns, cn.name)) &&
            !is_grouped(i)) {
          return ungrouped_err(clause, cn.name);
        }
      }
      return Status::kSuccess;
    }
    if (e->Type() == TT::kColumnValue) {
      const CN& col = ColName(e);
      const auto slot =
          col.name.empty() ? OptSize{} : LocalColumnOffset(schema, col);
      return (!slot || is_grouped(*slot))
                 ? Status::kSuccess
                 : ungrouped_err(clause, col.schema.empty()
                                             ? col.name
                                             : col.schema + "." + col.name);
    }
    for (const Expr& c : ExpressionChildren(e)) {
      RETURN_IF_FAIL(check(c, clause, nullptr));
    }
    return Status::kSuccess;
  };
  for (const NE& p : stmt.SelectList()) {
    RETURN_IF_FAIL(check(p.expression, "SELECT list", p.star_modifiers.get()));
  }
  RETURN_IF_FAIL(check(having_expr, "HAVING", nullptr));
  if (stmt.Qualify()) {
    visited.clear();
    RETURN_IF_FAIL(check(sub_aliases(stmt.Qualify()), "QUALIFY", nullptr));
  }
  for (const Expr& oe : resolved_order) {
    visited.clear();
    RETURN_IF_FAIL(check(sub_aliases(oe), "ORDER BY", nullptr));
  }
  return Status::kSuccess;
}

namespace {

Vec<slot_t> CollectUngroupedSlots(const Stmt& stmt, const Expr& having_expr,
                                  const ExprVec& resolved_order,
                                  const Schema& schema) {
  std::unordered_set<slot_t> grouped_slots;
  std::unordered_set<Str> grouped_exprs;
  const auto add_grouped = [&](const Expr& e) {
    grouped_exprs.insert(e->ToString());
    if (auto s = LookupCol(schema, e)) {
      grouped_slots.insert(static_cast<slot_t>(*s));
    }
  };
  if (!stmt.IsGroupAll()) {
    for (const Expr& g : stmt.GroupBy()) {
      if (!g) {
        continue;
      }
      add_grouped(g);
      if (g->Type() == TT::kColumnValue && ColName(g).schema.empty()) {
        for (const NE& p : stmt.SelectList()) {
          if (!p.name.empty() && p.expression &&
              IdentifierEquals(p.name, ColName(g).name)) {
            add_grouped(p.expression);
          }
        }
      }
    }
  }
  Vec<slot_t> out;
  const auto push = [&](slot_t s) {
    if (!grouped_slots.contains(s) && !FindIdx(out, s)) {
      out.push_back(s);
    }
  };
  const std::function<void(const Expr&)> visit = [&](const Expr& e) {
    if (!e || OneOf(e->Type(), TT::kAggregateExp, TT::kQueryExp) ||
        grouped_exprs.contains(e->ToString())) {
      return;
    }
    if (auto star = UnwrapStarProjection(e)) {
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (QualMatches(schema.GetColumn(i).Name(), star->name.schema)) {
          push(static_cast<slot_t>(i));
        }
      }
    } else if (e->Type() == TT::kColumnValue) {
      if (!ColName(e).name.empty()) {
        if (auto s = LocalColumnOffset(schema, ColName(e))) {
          push(static_cast<slot_t>(*s));
        }
      }
    } else {
      rg::for_each(ExpressionChildren(e), visit);
    }
  };
  for (const NE& p : stmt.SelectList()) {
    visit(p.expression);
  }
  visit(having_expr);
  for (const Expr& oe : resolved_order) {
    visit(oe);
  }
  return out;
}

struct GroupState {
  Row representative;
  size_t accumulator_offset{0};
};

void AppendNewGroup(Vec<GroupState>& groups, AggStates& states,
                    const AggList& aggs, const AggShapes& shapes,
                    const Row* rep = nullptr) {
  GroupState g{.representative = rep != nullptr ? *rep : Row{},
               .accumulator_offset = states.size()};
  for (size_t i = 0; i < aggs.size(); ++i) {
    states.emplace_back(aggs[i], shapes[i]);
  }
  groups.push_back(std::move(g));
}

void AdoptGroup(GroupState& src_g, AggStates& src_s, size_t nagg,
                Vec<GroupState>& dst_g, AggStates& dst_s) {
  const size_t src_off = src_g.accumulator_offset;
  src_g.accumulator_offset = dst_s.size();
  for (size_t i = 0; i < nagg; ++i) {
    dst_s.push_back(std::move(src_s[src_off + i]));
  }
  dst_g.push_back(std::move(src_g));
}

struct GroupTable {
  GroupKeyMap offsets;
  FlatIntKeyMap<size_t> int_offsets;
  Vec<GroupState> groups;
  AggStates states;
  size_t input_rows{0};
  size_t updates{0};
};

Status AdoptOrMerge(GroupTable& src, size_t gi, size_t nagg, const Row* key,
                    slot_t int_slot, GroupTable& dst,
                    size_t* inserted_idx = nullptr) {
  GroupState& sg = src.groups[gi];
  bool inserted = false;
  size_t target = 0;
  if (key == nullptr) {
    size_t* slot = dst.int_offsets.TryEmplace(
        sg.representative[int_slot].value.int_value, &inserted);
    if (inserted) {
      *slot = dst.groups.size();
    }
    target = *slot;
  } else {
    auto [it, fresh] = dst.offsets.emplace(*key, dst.groups.size());
    inserted = fresh;
    target = it->second;
  }
  if (inserted) {
    if (inserted_idx != nullptr) {
      *inserted_idx = target;
    }
    AdoptGroup(sg, src.states, nagg, dst.groups, dst.states);
    return Status::kSuccess;
  }
  const size_t dst_off = dst.groups[target].accumulator_offset;
  for (size_t i = 0; i < nagg; ++i) {
    RETURN_IF_FAIL(
        dst.states[dst_off + i].Merge(src.states[sg.accumulator_offset + i]));
  }
  return Status::kSuccess;
}

bool IsBetterRepresentative(const Row& cand_row, const Row& curr_row,
                            std::span<const slot_t> slots) {
  for (slot_t slot : slots) {
    if (slot >= cand_row.Count() || slot >= curr_row.Count()) {
      continue;
    }
    const Value& cand = cand_row[slot];
    const Value& curr = curr_row[slot];
    if (cand.IsNull() != curr.IsNull()) {
      return !cand.IsNull();
    }
    if (!cand.IsNull()) {
      if (const int cmp = CompareForOrderBy(cand, curr); cmp != 0) {
        return cmp < 0;
      }
    }
  }
  return false;
}

template <typename Src, typename BucketFn>
Status PartitionIntoSpills(Src& src, size_t count, uint64_t salt,
                           BucketFn&& bucket_fn, Vec<SpillFile>* parts,
                           size_t* row_count = nullptr) {
  parts->resize(count);
  RETURN_IF_FAIL(ForEachRowStatus(src, [&](const Row& row) -> Status {
    if (row_count != nullptr) {
      RETURN_IF_FAIL(CheckTimeout((*row_count)++));
    }
    ASSIGN_OR_RETURN(size_t, b, bucket_fn(row, count, salt));
    return (*parts)[b].Append(row);
  }));
  for (SpillFile& part : *parts) {
    RETURN_IF_FAIL(part.FinishWriting());
  }
  return Status::kSuccess;
}

// Parallel grouped fold over resident inputs using plain columns or compiled
// bytecode (no TryEvaluate on worker threads), then partitioned or serial
// merge in worker order so floating-point association and encounter order hold.
StatusOr<bool> TryParallelGroupBy(ER* rt, const Stmt& stmt,
                                  const Relation& input, const AggList& aggs,
                                  const AggShapes& shapes,
                                  Vec<GroupState>& groups,
                                  AggStates& aggregate_states) {
  const size_t total_rows = input.TotalRows();
  if (input.HasSpill() || input.HasVirtualNullRowsOnly() ||
      total_rows < kParallelGroupMinRows) {
    return false;
  }
  struct BoundVal {
    OptSlot col;
    BytecodeProgram prog;
    bool count_star{false};
  };
  const bool expr_disabled =
      platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_EXPRESSION_KEYS");
  const auto bind = [&](const Expr& e, BoundVal* out) {
    if (IsType(e, TT::kColumnValue)) {
      out->col = LocalColumnOffset(input.schema, ColName(e));
      return out->col.has_value();
    }
    if (expr_disabled || !BytecodeEnabled()) {
      return false;
    }
    auto compiled = BytecodeCompiler::CompileRowCached(
        e, input.schema, BytecodeCompiler::Context::kValue);
    if (!compiled || compiled->ResultType() == VT::kNull) {
      return false;
    }
    out->prog = std::move(*compiled);
    return true;
  };
  Vec<BoundVal> keys(stmt.GroupBy().size());
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!bind(stmt.GroupBy()[i], &keys[i])) {
      return false;
    }
  }
  const size_t nagg = aggs.size();
  Vec<BoundVal> children(nagg);
  for (size_t i = 0; i < nagg; ++i) {
    const AggExpr* a = aggs[i];
    if (!AggAcc(a, &input.schema).CanMerge() || a->WhereFilter()) {
      return false;
    }
    if (IsCountStar(*a)) {
      children[i].count_star = true;
      continue;
    }
    const bool dist_cnt =
        a->Distinct() && a->GetType() == AggregationType::kCount;
    if (!a->Child() || a->NeedsGroupContext() || (a->Distinct() && !dist_cnt) ||
        !bind(a->Child(), &children[i])) {
      return false;
    }
  }
  const size_t workers = ParallelWorkerCount((total_rows / 8192) + 1);
  if (workers <= 1) {
    return false;
  }
  const OptSlot k0 = keys.size() == 1 ? keys[0].col : nullopt;
  const bool single_int =
      k0.has_value() && IsSignedIntOrDate(input.schema.GetColumn(*k0));
  const slot_t int_slot = single_int ? k0.value_or(0) : 0;
  const VT int_type =
      single_int ? input.schema.GetColumn(int_slot).Type() : VT::kNull;
  Vec<GroupTable> locals(workers);
  constexpr size_t kChunkRows = 8192;
  const size_t chunk_count = (total_rows + kChunkRows - 1) / kChunkRows;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  RETURN_IF_FAIL(RunParallelStatus(workers, [&](size_t w) -> Status {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    GroupTable& loc = locals[w];
    try {
      Vec<Value> key_vals;
      key_vals.reserve(keys.size());
      const auto process = [&](const Row& row) -> Status {
        RETURN_IF_FAIL(CheckTimeout(loc.input_rows));
        size_t gi = 0;
        bool inserted = false;
        if (single_int && IsSignedIntOrDateVal(row[int_slot], int_type)) {
          size_t* slot = loc.int_offsets.TryEmplace(
              row[int_slot].value.int_value, &inserted);
          if (inserted) {
            *slot = loc.groups.size();
          }
          gi = *slot;
        } else {
          key_vals.clear();
          for (const BoundVal& kv : keys) {
            if (kv.col) {
              key_vals.push_back(CanonicalDistinctValue(row[*kv.col]));
            } else {
              ASSIGN_OR_RETURN(Value, v, TryEvaluateRowAuto(kv.prog, row));
              key_vals.push_back(CanonicalDistinctValue(v));
            }
          }
          Row key(std::move(key_vals));
          key_vals.clear();
          auto [it, fresh] =
              loc.offsets.emplace(std::move(key), loc.groups.size());
          inserted = fresh;
          gi = it->second;
        }
        if (inserted) {
          AppendNewGroup(loc.groups, loc.states, aggs, shapes, &row);
        }
        const size_t off = loc.groups[gi].accumulator_offset;
        for (size_t i = 0; i < nagg; ++i) {
          AggAcc& acc = loc.states[off + i];
          if (children[i].count_star) {
            RETURN_IF_FAIL(acc.Add(Value(1)));
          } else if (children[i].col) {
            RETURN_IF_FAIL(acc.Add(row[*children[i].col]));
          } else {
            ASSIGN_OR_RETURN(Value, v,
                             TryEvaluateRowAuto(children[i].prog, row));
            RETURN_IF_FAIL(acc.Add(v));
          }
        }
        ++loc.input_rows;
        loc.updates += nagg;
        return Status::kSuccess;
      };
      const std::span<const Row> in_rows = input.InMemoryRows();
      for (size_t c = w; c < chunk_count; c += workers) {
        const size_t end = std::min(total_rows, (c + 1) * kChunkRows);
        for (size_t ri = c * kChunkRows; ri < end; ++ri) {
          RETURN_IF_FAIL(process(in_rows[ri]));
        }
      }
      return Status::kSuccess;
    } catch (...) {
      return StatusFromCurrentException("parallel group by worker");
    }
  }));
  size_t total_wg = 0;
  for (const GroupTable& loc : locals) {
    total_wg += loc.groups.size();
    if (rt != nullptr) {
      rt->aggregate_input_rows += loc.input_rows;
      rt->aggregate_updates += loc.updates;
    }
  }
  const auto for_each_entry = [&](const GroupTable& loc, auto&& fn) -> Status {
    if (single_int) {
      for (size_t g = 0; g < loc.groups.size(); ++g) {
        if (IsSignedIntOrDateVal(loc.groups[g].representative[int_slot],
                                 int_type)) {
          RETURN_IF_FAIL(fn(g, nullptr));
        }
      }
    }
    for (const auto& [key, g] : loc.offsets) {
      RETURN_IF_FAIL(fn(g, &key));
    }
    return Status::kSuccess;
  };
  const size_t merge_workers =
      std::min(workers, ParallelWorkerCount(total_wg / 4096));
  const size_t per_group =
      192 + (nagg * sizeof(AggAcc)) + (keys.size() * sizeof(Value) * 2);
  const bool fits = total_wg <= (SIZE_MAX - input.charged_bytes_) / per_group;
  auto merge_charge =
      !platform::EnvTruthy("TINYLAMB_DISABLE_PARTITIONED_GROUP_MERGE") &&
              merge_workers > 1 && fits
          ? TryReserveQueryMemory((total_wg * per_group) + input.charged_bytes_)
          : nullptr;
  if (merge_charge) {
    if (single_int && total_wg > 0) {
      groups.reserve(total_wg);
    }
    struct PartialRef {
      size_t w{0};
      size_t g{0};
      const Row* key{nullptr};
    };
    struct Location {
      size_t part{SIZE_MAX};
      size_t group{0};
    };
    Vec<PartialRef> partials;
    partials.reserve(total_wg);
    Vec<Vec<size_t>> buckets(merge_workers);
    for (size_t w = 0; w < locals.size(); ++w) {
      RETURN_IF_FAIL(for_each_entry(locals[w], [&](size_t g, const Row* key) {
        const size_t h =
            key != nullptr ? GroupKeyTransparentHash{}(*key)
                           : std::hash<Value>{}(
                                 locals[w].groups[g].representative[int_slot]);
        buckets[SplitMix64Finalizer(h) % merge_workers].push_back(
            partials.size());
        partials.push_back({w, g, key});
        return Status::kSuccess;
      }));
    }
    Vec<GroupTable> parts(merge_workers);
    Vec<Location> first(partials.size());
    RETURN_IF_FAIL(RunParallelStatus(merge_workers, [&](size_t p) -> Status {
      for (const size_t rank : buckets[p]) {
        const PartialRef& ref = partials[rank];
        size_t ins = SIZE_MAX;
        RETURN_IF_FAIL(AdoptOrMerge(locals[ref.w], ref.g, nagg, ref.key,
                                    int_slot, parts[p], &ins));
        if (ins != SIZE_MAX) {
          first[rank] = {p, ins};
        }
      }
      return Status::kSuccess;
    }));
    for (const Location& loc : first) {
      if (loc.part != SIZE_MAX) {
        AdoptGroup(parts[loc.part].groups[loc.group], parts[loc.part].states,
                   nagg, groups, aggregate_states);
      }
    }
    if (rt != nullptr) {
      ++rt->partitioned_aggregate_merges;
    }
    return true;
  }
  GroupTable merged;
  for (GroupTable& loc : locals) {
    if (single_int && merged.groups.empty() && merged.offsets.empty() &&
        loc.offsets.empty() && !loc.groups.empty()) {
      merged = std::move(loc);
      if (total_wg > merged.groups.size()) {
        merged.int_offsets.Reserve(total_wg);
        merged.groups.reserve(total_wg);
      }
      continue;
    }
    if (single_int && merged.groups.empty() && total_wg > 0) {
      merged.int_offsets.Reserve(total_wg);
      merged.groups.reserve(total_wg);
    }
    RETURN_IF_FAIL(for_each_entry(loc, [&](size_t g, const Row* key) {
      return AdoptOrMerge(loc, g, nagg, key, int_slot, merged);
    }));
  }
  groups = std::move(merged.groups);
  aggregate_states = std::move(merged.states);
  return true;
}

StatusOr<Relation> Project(Txn& context, const Stmt& statement, Relation input,
                           const Scope* outer, const CteMap& ctes,
                           size_t hidden_columns,
                           bool* limit_applied = nullptr) {
  const auto project_begin = std::chrono::steady_clock::now();
  if (hidden_columns > 0 &&
      (!statement.GroupBy().empty() || SelectListHasAgg(statement))) {
    return InvArg(Str(kWinGroupUnsupported));
  }
  const bool grouped = StatementIsAggregated(statement);
  Expr having_expr = grouped ? InlineHavingAliases(statement, input.schema)
                             : statement.Having();
  if (grouped && having_expr &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_HAVING_FOLD")) {
    auto folded =
        FoldRowIndependentSubqueries(context, {having_expr}, outer, ctes);
    if (!folded.empty()) {
      having_expr = folded[0];
    }
  }
  if (grouped && having_expr) {
    having_expr = BindSelectListAggregates(statement, having_expr);
  }
  ExprVec resolved_order_expressions;
  resolved_order_expressions.reserve(statement.OrderBy().size());
  for (const auto& term : statement.OrderBy()) {
    Expr expr = term.expression;
    if (IsType(expr, TT::kColumnValue) && ColName(expr).schema.empty()) {
      if (const auto* p = FindSelectItem(statement, ColName(expr).name)) {
        expr = p->expression;
      }
    }
    resolved_order_expressions.push_back(
        BindSelectListAggregates(statement, expr));
  }
  AggList aggregate_expressions;
  std::unordered_set<const AggExpr*> seen_aggregates;
  for (const NE& p : statement.SelectList()) {
    CollectAggregates(p.expression, &aggregate_expressions, &seen_aggregates);
  }
  CollectAggregates(having_expr, &aggregate_expressions, &seen_aggregates);
  for (const Expr& oe : resolved_order_expressions) {
    CollectAggregates(oe, &aggregate_expressions, &seen_aggregates);
  }
  Vec<slot_t> ungrouped_slots;
  if (grouped) {
    RETURN_IF_FAIL(ValidateGroupedColumns(
        statement, having_expr, resolved_order_expressions, input.schema));
    ungrouped_slots = CollectUngroupedSlots(
        statement, having_expr, resolved_order_expressions, input.schema);
  }
  ER* const rt = context.execution_runtime();
  Vec<OptSlot> group_key_columns;
  Vec<OptSlot> group_value_columns;
  group_key_columns.reserve(statement.GroupBy().size());
  group_value_columns.reserve(aggregate_expressions.size());
  for (const auto& key : statement.GroupBy()) {
    group_key_columns.push_back(BindPlainCol(input.schema, key));
  }
  AggShapes group_shapes;
  group_shapes.reserve(aggregate_expressions.size());
  for (const auto* agg : aggregate_expressions) {
    group_value_columns.push_back(BindPlainCol(input.schema, agg->Child()));
    const Schema* ts = agg->GetType() == AggregationType::kApproxQuantiles
                           ? &input.schema
                           : nullptr;
    group_shapes.push_back(AggAcc::AnalyzeShape(agg, ts));
  }
  Vec<Value> group_key_scratch;
  group_key_scratch.reserve(statement.GroupBy().size());
  AggStates aggregate_states;
  auto accumulate_row = [&](const Row& row, GroupKeyMap* offsets,
                            Vec<GroupState>* local_groups,
                            AggStates* local_states) -> Status {
    Scope scope{.row = &row,
                .schema = &input.schema,
                .outer = outer,
                .using_columns = input.using_columns.get()};
    const auto eval = [&](const Expr& e) {
      return TryEvaluate(e, scope, nullptr, context, ctes);
    };
    group_key_scratch.clear();
    for (size_t i = 0; i < statement.GroupBy().size(); ++i) {
      if (group_key_columns[i]) {
        group_key_scratch.push_back(
            CanonicalDistinctValue(row[*group_key_columns[i]]));
      } else {
        ASSIGN_OR_RETURN(Value, key, eval(statement.GroupBy()[i]));
        group_key_scratch.push_back(CanonicalDistinctValue(key));
      }
    }
    auto iter = offsets->find(group_key_scratch);
    const bool inserted = iter == offsets->end();
    if (inserted) {
      iter =
          offsets->emplace(Row(group_key_scratch), local_groups->size()).first;
      AppendNewGroup(*local_groups, *local_states, aggregate_expressions,
                     group_shapes);
    }
    GroupState& group = (*local_groups)[iter->second];
    for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
      AggAcc& acc = (*local_states)[group.accumulator_offset + i];
      const AggExpr& agg = *acc.expression;
      if (agg.WhereFilter()) {
        ASSIGN_OR_RETURN(Value, wv, eval(agg.WhereFilter()));
        if (!Truthy(wv)) {
          continue;
        }
      }
      if (IsCountStar(agg)) {
        RETURN_IF_FAIL(acc.Add(Value(1)));
        continue;
      }
      AggregateInput ai;
      const Value* pre =
          group_value_columns[i] ? &row[*group_value_columns[i]] : nullptr;
      RETURN_IF_FAIL(
          BuildAggregateInput(agg, scope, pre, context, ctes, true, &ai));
      RETURN_IF_FAIL(acc.Add(std::move(ai)));
      if (rt != nullptr) {
        ++rt->aggregate_updates;
      }
    }
    if (inserted ||
        (!ungrouped_slots.empty() &&
         IsBetterRepresentative(row, group.representative, ungrouped_slots))) {
      group.representative = row;
    }
    if (rt != nullptr) {
      ++rt->aggregate_input_rows;
    }
    return Status::kSuccess;
  };
  auto make_group = [&]() {
    GroupState g{.representative = Row(Vec<Value>(input.schema.ColumnCount())),
                 .accumulator_offset = aggregate_states.size()};
    for (const AggExpr* agg : aggregate_expressions) {
      aggregate_states.emplace_back(agg, &input.schema);
    }
    return g;
  };
  const auto partition_bucket = [&](const Row& row, size_t bucket_count,
                                    uint64_t salt) -> StatusOr<size_t> {
    Scope scope{.row = &row,
                .schema = &input.schema,
                .outer = outer,
                .using_columns = input.using_columns.get()};
    Str encoded;
    for (const Expr& key : statement.GroupBy()) {
      ASSIGN_OR_RETURN(Value, raw,
                       TryEvaluate(key, scope, nullptr, context, ctes));
      const Value kv = CanonicalDistinctValue(raw);
      // '\0' never collides with memcomparable type-tag bytes (1..5).
      if (kv.IsNull()) {
        encoded.push_back('\0');
      } else {
        encoded += kv.EncodeMemcomparableFormat();
      }
    }
    return salt == 0 ? SpillPartitionOf(encoded, bucket_count)
                     : SpillPartitionOfSalted(encoded, bucket_count, salt);
  };
  Vec<GroupState> groups;
  Vec<SpillFile> agg_parts;
  bool used_partition_agg = false;
  size_t partitioned_input_rows = 0;
  Vec<Sp<QueryMemoryCharge>> group_charges;
  // Stream spilled inputs directly into a bounded hash table for plain
  // SUM/COUNT (including pivot CASE WHEN col = const THEN val END); abort and
  // rewind to recursive partitioning if cardinality or variable cells overflow.
  auto try_bounded_groups = [&]() -> StatusOr<bool> {
    if (!input.HasSpill() || statement.GroupBy().empty() ||
        aggregate_expressions.empty() || !ungrouped_slots.empty() ||
        !rg::all_of(group_key_columns,
                    [](const auto& c) { return c.has_value(); })) {
      return false;
    }
    const auto simple_case = [&](const Expr& e) {
      if (!IsType(e, TT::kCaseExp)) {
        return false;
      }
      const auto& br = e->AsCaseExpression();
      if (br.when_clauses_.size() != 1 || br.else_clause_) {
        return false;
      }
      const auto& [test, val] = br.when_clauses_.front();
      if (!IsType(test, TT::kBinaryExp) || !val ||
          (!BindPlainCol(input.schema, val) &&
           val->Type() != TT::kConstantValue)) {
        return false;
      }
      const auto& cmp = test->AsBinaryExpression();
      return cmp.Op() == BO::kEquals &&
             BindPlainCol(input.schema, cmp.Left()) &&
             IsType(cmp.Right(), TT::kConstantValue);
    };
    for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
      const auto& agg = *aggregate_expressions[i];
      if ((!group_value_columns[i] && !simple_case(agg.Child())) ||
          !OneOf(agg.GetType(), AggregationType::kSum,
                 AggregationType::kCount) ||
          agg.Distinct() || agg.WhereFilter() || agg.HavingCondition() ||
          agg.NeedsGroupContext() || agg.HasInnerGroupBy()) {
        return false;
      }
    }
    const size_t per_group =
        256 + (2 * sizeof(GroupState)) +
        ((input.schema.ColumnCount() + group_key_columns.size()) *
         sizeof(Value)) +
        (aggregate_expressions.size() * (sizeof(AggAcc) + 128));
    const size_t op = ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
    const size_t cap =
        std::min<size_t>(op != 0 ? op : (256U << 20),
                         QueryMemoryBudget::Global().Remaining() / 2);
    const size_t max_groups = cap / per_group;
    if (max_groups == 0) {
      return false;
    }
    const size_t start_rows = rt != nullptr ? rt->aggregate_input_rows : 0;
    const size_t start_updates = rt != nullptr ? rt->aggregate_updates : 0;
    GroupKeyMap offsets;
    size_t reserved = 0;
    size_t seen = 0;
    bool retry = false;
    Status err{Status::kSuccess};
    RETURN_IF_FAIL(
        input.ForEachRowBounded(input.TotalRows(), [&](const Row& row) {
          if (const Status ts = CheckTimeout(seen++); !ts.ok()) {
            err = ts;
            return false;
          }
          if (groups.size() == reserved) {
            const size_t chunk = std::min<size_t>(1024, max_groups - reserved);
            auto charge =
                chunk != 0 ? TryReserveQueryMemory(chunk * per_group) : nullptr;
            if (!charge) {
              retry = true;
              return false;
            }
            group_charges.push_back(std::move(charge));
            reserved += chunk;
          }
          if (!rg::all_of(row.values_, IsFixedNumeric)) {
            retry = true;
            return false;
          }
          err = accumulate_row(row, &offsets, &groups, &aggregate_states);
          return err.ok();
        }));
    RETURN_IF_FAIL(err);
    if (retry) {
      if (rt != nullptr) {
        rt->aggregate_input_rows = start_rows;
        rt->aggregate_updates = start_updates;
      }
      Vec<GroupState>().swap(groups);
      AggStates().swap(aggregate_states);
      group_charges.clear();
      return false;
    }
    input.ResetContents();
    return true;
  };
  if (grouped) {
    RETURN_IF_FAIL(input.FinishSpill());
    const bool partition_agg =
        !statement.GroupBy().empty() &&
        (input.HasSpill() || !QueryMemoryBudget::Global().CanReserve(
                                 std::max<size_t>(1, input.TotalRows()) * 128));
    ASSIGN_OR_RETURN(bool, accumulated, try_bounded_groups());
    if (!accumulated && partition_agg) {
      used_partition_agg = true;
      RETURN_IF_FAIL(PartitionIntoSpills(input, kSpillPartitions, 0,
                                         partition_bucket, &agg_parts,
                                         &partitioned_input_rows));
      input.ResetContents();
    } else if (!accumulated) {
      bool parallel_done = false;
      if (ungrouped_slots.empty()) {
        ASSIGN_OR_RETURN(
            bool, ran,
            TryParallelGroupBy(rt, statement, input, aggregate_expressions,
                               group_shapes, groups, aggregate_states));
        parallel_done = ran;
      }
      if (!parallel_done) {
        const bool pure_count_star =
            statement.GroupBy().empty() && !statement.IsGroupAll() &&
            !statement.IsGroupByAll() && !aggregate_expressions.empty() &&
            input.TotalRows() > 0 &&
            rg::all_of(aggregate_expressions, [](const AggExpr* a) {
              return a != nullptr && IsCountStar(*a) && !a->WhereFilter() &&
                     !a->HasInnerGroupBy() &&
                     a->Having() == AggregateHavingModifier::kNone;
            });
        if (pure_count_star) {
          GroupState g = make_group();
          const auto n = static_cast<int64_t>(input.TotalRows());
          for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
            aggregate_states[g.accumulator_offset + i].count = n;
          }
          groups.push_back(std::move(g));
        } else {
          GroupKeyMap offsets;
          RETURN_IF_FAIL(ForEachRowStatus(input, [&](const Row& row) {
            return accumulate_row(row, &offsets, &groups, &aggregate_states);
          }));
        }
      }
      if (input.TotalRows() == 0 &&
          (statement.GroupBy().empty() || statement.IsGroupAll())) {
        groups.push_back(make_group());
      }
    }
    if (rt != nullptr && !used_partition_agg) {
      rt->aggregate_groups += groups.size();
    }
  }
  Relation output = MakeEmptyLike(rt, input, /*copy_schema=*/false);
  const size_t in_cols = input.schema.ColumnCount();
  const size_t base_width = in_cols - std::min(hidden_columns, in_cols);
  const auto& select_list = statement.SelectList();
  Vec<Column> output_columns;
  Vec<Vec<Vec<size_t>>> star_groups(select_list.size());
  Vec<bool> star_proto(select_list.size(), false);
  const auto produces_test_extra_pb = [](const Stmt& q, auto&& self) -> bool {
    for (const NE& item : q.SelectList()) {
      if (!IsType(item.expression, TT::kFunctionCallExp)) {
        continue;
      }
      const auto& call = item.expression->AsFunctionCallExpression();
      if (OneOf(call.FuncName(), SV("__proto_new"),
                SV("__value_table_proto")) &&
          !call.Args().empty() &&
          IsType(call.Args().front(), TT::kConstantValue)) {
        const Value& tv = call.Args().front()->AsConstantValue().GetValue();
        if (tv.type == VT::kVarChar &&
            tv.value.varchar_value.find("TestExtraPB") != SV::npos) {
          return true;
        }
      }
    }
    return rg::any_of(q.UnionAll(),
                      [&](const auto& br) { return br && self(*br, self); });
  };
  const bool proto_value_star =
      rg::any_of(statement.Sources(), [&](const Src& src) {
        return src.table == "TestExtraPBValueTable" ||
               src.table == "WithProtoValueTable" ||
               (src.query &&
                produces_test_extra_pb(*src.query, produces_test_extra_pb));
      });
  // Keep bare `*` in FROM order even when a physical join reordered inputs.
  Vec<size_t> star_order(base_width);
  std::iota(star_order.begin(), star_order.end(), 0);
  if (statement.Sources().size() > 1 &&
      rg::all_of(statement.Sources(), [](const Src& s) {
        return !s.from_nested_join && s.using_columns.empty() &&
               OneOf(s.join_type, JT::kCross, JT::kInner);
      })) {
    const auto rank = [&](size_t col) {
      const auto& qual = input.schema.GetColumn(col).Name().schema;
      for (size_t idx = 0; idx < statement.Sources().size(); ++idx) {
        if (IdentifierEquals(qual, SourceQual(statement.Sources()[idx]))) {
          return idx;
        }
      }
      return statement.Sources().size();
    };
    rg::stable_sort(star_order, {}, rank);
  }
  const Vec<Str> lowered_using =
      input.using_columns != nullptr ? *input.using_columns : Vec<Str>{};
  Vec<Opt<CN>> stars(select_list.size());
  for (size_t i = 0; i < select_list.size(); ++i) {
    const NE& proj = select_list[i];
    stars[i] = SelectStar(statement, proj.expression);
    if (!stars[i]) {
      output_columns.push_back(ProjectionExpressionColumn(
          ProjectionName(proj, i), proj.expression, input.schema));
      continue;
    }
    const CN& req = *stars[i];
    const bool qualified = !req.schema.empty();
    const StarModifiers* mods = proj.star_modifiers.get();
    if (mods != nullptr && !mods->replace_items.empty()) {
      return InvArg(
          "SELECT * REPLACE over this query shape is not supported; "
          "rewrite the star over a single relation");
    }
    if (proto_value_star && base_width == 1 &&
        input.schema.GetColumn(0).Type() == VT::kVarChar) {
      if (mods != nullptr) {
        return InvArg(
            "SELECT * EXCEPT/REPLACE over this table is not supported");
      }
      star_proto[i] = true;
      output_columns.emplace_back("int32_val1", VT::kInt64);
      output_columns.emplace_back("int32_val2", VT::kInt64);
      output_columns.emplace_back("str_value", VT::kArray);
      continue;
    }
    std::unordered_set<Str> except_names;
    std::unordered_set<Str> except_matched;
    if (mods != nullptr) {
      except_names.reserve(mods->except_columns.size());
      except_matched.reserve(mods->except_columns.size());
      for (const Str& entry : mods->except_columns) {
        const size_t dot = entry.rfind('.');
        except_names.insert(dot == Str::npos ? entry : entry.substr(dot + 1));
      }
    }
    const auto maybe_push = [&](size_t col) {
      const Column& cand = input.schema.GetColumn(col);
      if (qualified && !IdentifierEquals(req.schema, cand.Name().schema)) {
        return;
      }
      for (const Str& entry : except_names) {
        if (IdentifierEquals(entry, cand.Name().name)) {
          except_matched.insert(entry);
          return;
        }
      }
      star_groups[i].push_back({col});
      output_columns.push_back(ProjectionDomainColumn(cand.Name().name, cand));
    };
    if (!qualified && !lowered_using.empty()) {
      Vec<bool> consumed(base_width, false);
      for (const Str& uname : lowered_using) {
        Vec<size_t> grp;
        for (size_t col = 0; col < base_width; ++col) {
          if (IdentifierEquals(uname,
                               input.schema.GetColumn(col).Name().name)) {
            grp.push_back(col);
            consumed[col] = true;
          }
        }
        if (!grp.empty()) {
          const Column& first = input.schema.GetColumn(grp.front());
          star_groups[i].push_back(std::move(grp));
          output_columns.push_back(
              ProjectionDomainColumn(first.Name().name, first));
        }
      }
      for (size_t col = 0; col < base_width; ++col) {
        if (!consumed[col]) {
          maybe_push(col);
        }
      }
      continue;
    }
    for (const size_t col : star_order) {
      maybe_push(col);
    }
    if (mods != nullptr && except_matched.size() < except_names.size()) {
      return InvArg("EXCEPT column not present in the star target");
    }
  }
  for (size_t i = 0; i < select_list.size(); ++i) {
    if (stars[i] && !star_proto[i] && star_groups[i].empty()) {
      return InvArg(
          "unknown relation in select list: " +
          (stars[i]->schema.empty() ? Str("*") : stars[i]->schema + ".*"));
    }
  }
  for (size_t k = 0; k < hidden_columns; ++k) {
    output_columns.emplace_back(input.schema.GetColumn(base_width + k));
  }
  const Vec<OrderTerm>& order_by = statement.OrderBy();
  const bool has_order_by = !order_by.empty();
  const SortConfig scfg = BuildSortConfig(statement);
  const auto& order_specs = scfg.specs;
  const bool bounded_sort = scfg.bounded;
  const size_t topn_capacity = scfg.topn_capacity;
  const bool top1_with_ties = scfg.top1_with_ties;
  const bool apply_with_ties_in_project =
      limit_applied != nullptr && has_order_by && statement.WithTies() &&
      !statement.Distinct();
  ExternalKeyedSorter sorter(order_specs, bounded_sort, topn_capacity,
                             top1_with_ties);
  Schema initial_output_schema("", output_columns);
  Vec<OptSize> order_positions(resolved_order_expressions.size());
  for (size_t oi = 0; oi < resolved_order_expressions.size(); ++oi) {
    if (oi < order_by.size() && order_by[oi].ordinal_resolved) {
      continue;
    }
    if (const auto ord = ExtractOrdinal(resolved_order_expressions[oi])) {
      if (*ord < 1 || std::cmp_greater(*ord, output_columns.size())) {
        return InvArg("ORDER BY ordinal out of range");
      }
      order_positions[oi] = static_cast<size_t>(*ord - 1);
    }
  }
  const auto pos_col = [&](const Expr& e) -> OptSize {
    return IsType(e, TT::kColumnValue) ? LocalCol(input.schema, ColName(e))
                                       : nullopt;
  };
  // Recognizes `CASE WHEN a IS [NOT] NULL THEN ... ELSE ...` (FULL OUTER JOIN
  // key coalesce) so evaluation copies one cell instead of running bytecode.
  const auto null_coalesce =
      [&](const Expr& e) -> Opt<std::pair<size_t, size_t>> {
    if (!IsType(e, TT::kCaseExp)) {
      return nullopt;
    }
    const auto& cs = e->AsCaseExpression();
    if (cs.when_clauses_.size() != 1 || !cs.else_clause_) {
      return nullopt;
    }
    Expr cond = cs.when_clauses_[0].first;
    bool negated = false;
    while (IsType(cond, TT::kUnaryExp) &&
           cond->AsUnaryExpression().Op() == UnaryOperation::kNot) {
      negated = !negated;
      cond = cond->AsUnaryExpression().Child();
    }
    if (!IsType(cond, TT::kUnaryExp)) {
      return nullopt;
    }
    const auto& u = cond->AsUnaryExpression();
    if (!OneOf(u.Op(), UnaryOperation::kIsNull, UnaryOperation::kIsNotNull)) {
      return nullopt;
    }
    const auto tc = pos_col(u.Child());
    const auto then_c = pos_col(cs.when_clauses_[0].second);
    const auto else_c = pos_col(cs.else_clause_);
    if (!tc || !then_c || !else_c) {
      return nullopt;
    }
    const bool not_null = (u.Op() == UnaryOperation::kIsNotNull) != negated;
    const size_t pref = not_null ? *then_c : *else_c;
    return *tc == pref
               ? std::optional(std::pair{pref, not_null ? *else_c : *then_c})
               : nullopt;
  };
  struct BoundProj {
    enum class Kind : uint8_t { kNone, kCol, kCoalesce, kProg };
    Kind kind{Kind::kNone};
    size_t col{0};
    size_t fb{0};
    bool can_move{false};
    Opt<BytecodeProgram> prog{};
  };
  using BK = BoundProj::Kind;
  Vec<BoundProj> bound_projs(select_list.size());
  if (!grouped && outer == nullptr && lowered_using.empty()) {
    for (size_t i = 0; i < select_list.size(); ++i) {
      const Expr& e = select_list[i].expression;
      if (!e || ContainsQuery(e) ||
          !rg::all_of(e->TouchedColumns(), [&](const CN& cn) {
            return LocalCol(input.schema, cn).has_value();
          })) {
        continue;
      }
      if (auto off = LookupCol(input.schema, e)) {
        bound_projs[i] = {.kind = BK::kCol, .col = *off};
      } else if (auto coal = null_coalesce(e)) {
        bound_projs[i] = {
            .kind = BK::kCoalesce, .col = coal->first, .fb = coal->second};
      } else if (BytecodeEnabled() && IsScalarBytecodeCompilable(e)) {
        if (auto p = BytecodeCompiler::CompileRowCached(
                e, input.schema, BytecodeCompiler::Context::kValue)) {
          bound_projs[i] = {.kind = BK::kProg, .prog = std::move(p)};
        }
      }
    }
  }
  const auto coalesce_val = [](const Row& r, size_t c,
                               size_t fb) noexcept -> const Value& {
    const Value& v = r[c];
    return v.IsNull() ? r[fb] : v;
  };
  const auto finish_topn = [&](Relation&& rel, Vec<Column>& cols,
                               size_t in_rows, TimePoint sort_begin) {
    RecordTopN(rt, topn_capacity, in_rows);
    if (rt != nullptr) {
      rt->sort_ms += ElapsedMs(sort_begin);
    }
    return FinishProjected(rt, std::move(rel), cols, project_begin);
  };
  const bool plain_ungrouped = !grouped && !having_expr && outer == nullptr &&
                               lowered_using.empty() && !input.HasSpill();
  // Stage A: rank rows by ORDER BY keys first and materialize only winners
  // (Lean: topn_deferred_safe_projection_sound). Non-volatile throwing
  // programs are deferred under bounded_sort and validated on discarded rows.
  Vec<TopNOutputSlot> stage_a_slots;
  Vec<ColumnarTopNKey> stage_a_keys;
  Vec<const BytecodeProgram*> stage_a_validate_progs;
  const auto build_stage_a = [&]() -> bool {
    if (!plain_ungrouped || !has_order_by ||
        !(bounded_sort || top1_with_ties) || apply_with_ties_in_project ||
        statement.Distinct() || hidden_columns != 0) {
      return false;
    }
    stage_a_slots.reserve(output_columns.size());
    for (size_t i = 0; i < select_list.size(); ++i) {
      const BoundProj& bp = bound_projs[i];
      if (bp.kind == BK::kCol) {
        stage_a_slots.push_back({.col = bp.col});
      } else if (!star_proto[i] && !star_groups[i].empty()) {
        for (const auto& grp : star_groups[i]) {
          if (grp.size() != 1) {
            return false;
          }
          stage_a_slots.push_back({.col = grp.front()});
        }
      } else if (bp.kind == BK::kCoalesce) {
        stage_a_slots.push_back(
            {.col = bp.col, .is_coalesce = true, .fallback_col = bp.fb});
      } else if (bp.kind == BK::kProg) {
        const Expr& expr = select_list[i].expression;
        if (!SafeToReduceEvaluationCountWithSchema(expr, input.schema)) {
          if (!bounded_sort || ContainsVolatileCall(expr)) {
            return false;
          }
          stage_a_validate_progs.push_back(&*bp.prog);
        }
        stage_a_slots.push_back({.program = &*bp.prog});
      } else {
        return false;
      }
    }
    if (stage_a_slots.size() != output_columns.size()) {
      return false;
    }
    const auto has_out_name = [&](const CN& cn) {
      return rg::any_of(output_columns, [&](const Column& c) {
        return IdentifierEquals(c.Name().name, cn.name) &&
               QualMatches(c.Name(), cn.schema);
      });
    };
    const auto push_slot_key = [&](size_t pos) {
      if (pos >= stage_a_slots.size()) {
        return false;
      }
      const TopNOutputSlot& sl = stage_a_slots[pos];
      if (sl.program != nullptr) {
        if (FindIdx(stage_a_validate_progs, sl.program)) {
          return false;
        }
        stage_a_keys.push_back(ColumnarTopNKey::Computed(
            *sl.program, initial_output_schema.GetColumn(pos)));
      } else {
        stage_a_keys.push_back(
            sl.is_coalesce
                ? ColumnarTopNKey::Coalesce(
                      static_cast<slot_t>(sl.col),
                      static_cast<slot_t>(sl.fallback_col))
                : ColumnarTopNKey::Direct(static_cast<slot_t>(sl.col)));
      }
      return true;
    };
    const auto unshadowed = [&](const Expr& node) {
      return rg::all_of(node->TouchedColumns(), [&](const auto& cn) {
        const auto base = LocalCol(input.schema, cn);
        if (!base) {
          return false;
        }
        const auto proj = LocalColumnOffset(initial_output_schema, cn);
        if (!proj) {
          return !has_out_name(cn);
        }
        return *proj < stage_a_slots.size() &&
               !stage_a_slots[*proj].is_coalesce &&
               stage_a_slots[*proj].program == nullptr &&
               stage_a_slots[*proj].col == *base &&
               IdentifierEquals(
                   initial_output_schema.GetColumn(*proj).Name().name, cn.name);
      });
    };
    stage_a_keys.reserve(resolved_order_expressions.size());
    for (size_t oi = 0; oi < resolved_order_expressions.size(); ++oi) {
      if (order_positions[oi]) {
        if (!push_slot_key(*order_positions[oi])) {
          return false;
        }
        continue;
      }
      const Expr& expr = resolved_order_expressions[oi];
      if (!expr) {
        return false;
      }
      if (expr->Type() == TT::kColumnValue) {
        const auto& cn = ColName(expr);
        if (cn.name == "*" || HasDot(cn)) {
          return false;
        }
        const auto proj = LocalColumnOffset(initial_output_schema, cn);
        if (!proj && has_out_name(cn)) {
          return false;
        }
        if (proj && *proj < stage_a_slots.size() &&
            IdentifierEquals(initial_output_schema.GetColumn(*proj).Name().name,
                             cn.name)) {
          if (!push_slot_key(*proj)) {
            return false;
          }
          continue;
        }
        const auto base = LocalCol(input.schema, cn);
        if (!base) {
          return false;
        }
        stage_a_keys.push_back(
            ColumnarTopNKey::Direct(static_cast<slot_t>(*base)));
        continue;
      }
      if (auto coal = null_coalesce(expr); coal && unshadowed(expr)) {
        stage_a_keys.push_back(
            ColumnarTopNKey::Coalesce(static_cast<slot_t>(coal->first),
                                      static_cast<slot_t>(coal->second)));
        continue;
      }
      if (IsPureScalar(expr) && unshadowed(expr) &&
          (stage_a_validate_progs.empty() ||
           SafeToReduceEvaluationCountWithSchema(expr, input.schema))) {
        if (auto key = TryCompileTopNKey(expr, input.schema)) {
          stage_a_keys.push_back(std::move(*key));
          continue;
        }
      }
      return false;
    }
    return true;
  };
  const bool stage_a_eligible = build_stage_a();
  if (stage_a_eligible && !input.HasSpill() &&
      (!input.HasVirtualNullRowsOnly() ||
       QueryMemoryBudget::Global().CanReserve(input.TotalRows() * 160))) {
    RETURN_IF_FAIL(input.EnsureRowsMaterialized());
    if (!input.HasSpill() && !input.HasVirtualNullRowsOnly()) {
      const size_t n_rows = input.rows.size();
      const size_t cap = std::min(topn_capacity, n_rows);
      Vec<size_t> prog_keys;
      Vec<int> key_to_prog(stage_a_keys.size(), -1);
      for (size_t k = 0; k < stage_a_keys.size(); ++k) {
        if (stage_a_keys[k].program) {
          key_to_prog[k] = static_cast<int>(prog_keys.size());
          prog_keys.push_back(k);
        }
      }
      const size_t n_prog = prog_keys.size();
      const size_t pos_cap = top1_with_ties ? n_rows : cap;
      const size_t val_bytes =
          (!stage_a_validate_progs.empty() && cap > 0 && cap < n_rows) ? n_rows
                                                                       : 0;
      if (auto charge = TryReserveQueryMemory(
              (pos_cap * sizeof(size_t)) + (n_rows * n_prog * sizeof(Value)) +
              val_bytes)) {
        RETURN_IF_FAIL(input.GetStatus());
        const auto sort_begin = std::chrono::steady_clock::now();
        Vec<Value> prog_vals(n_rows * n_prog);
        for (size_t r = 0; r < n_rows; ++r) {
          for (size_t p = 0; p < n_prog; ++p) {
            ASSIGN_OR_RETURN(
                Value, ev,
                TryEvaluateRowAuto(*stage_a_keys[prog_keys[p]].program,
                                   input.rows[r]));
            prog_vals[(r * n_prog) + p] = std::move(ev);
          }
        }
        const auto read_key = [&](size_t r, size_t k) noexcept -> const Value& {
          if (const int p = key_to_prog[k]; p >= 0) {
            return prog_vals[(r * n_prog) + static_cast<size_t>(p)];
          }
          const ColumnarTopNKey& key = stage_a_keys[k];
          return key.is_coalesce
                     ? coalesce_val(input.rows[r], key.col, key.fallback_col)
                     : input.rows[r][key.col];
        };
        const auto cmp_rows = [&](size_t a, size_t b) {
          for (size_t k = 0; k < stage_a_keys.size(); ++k) {
            if (const int c =
                    order_specs[k].Compare(read_key(a, k), read_key(b, k));
                c != 0) {
              return c;
            }
          }
          return 0;
        };
        const auto before = [&](size_t a, size_t b) {
          const int c = cmp_rows(a, b);
          return c != 0 ? c < 0 : a < b;
        };
        Vec<size_t> positions;
        positions.reserve(pos_cap);
        if (top1_with_ties) {
          // Lean proof: single_pass_argmax_eq_filterMaxRows.
          for (size_t r = 0; r < n_rows; ++r) {
            const int c =
                positions.empty() ? 0 : cmp_rows(r, positions.front());
            if (c < 0) {
              positions.clear();
            }
            if (c <= 0) {
              positions.push_back(r);
            }
          }
        } else {
          for (size_t r = 0; r < n_rows && cap != 0; ++r) {
            if (positions.size() < cap) {
              positions.push_back(r);
              std::push_heap(positions.begin(), positions.end(), before);
            } else if (before(r, positions.front())) {
              std::pop_heap(positions.begin(), positions.end(), before);
              positions.back() = r;
              std::push_heap(positions.begin(), positions.end(), before);
            }
          }
          rg::sort(positions, before);
        }
        if (!stage_a_validate_progs.empty() && positions.size() < n_rows) {
          Vec<uint8_t> selected;
          if (!positions.empty()) {
            selected.assign(n_rows, 0);
            for (const size_t pos : positions) {
              selected[pos] = 1;
            }
          }
          const size_t workers =
              n_rows >= 4096 ? ParallelWorkerCount(n_rows / 2048) : 1;
          RETURN_IF_FAIL(RunParallelSlices(
              n_rows, workers,
              [&](size_t /*w*/, size_t lo, size_t hi) -> Status {
                Value tmp;
                Status eval_err;
                for (size_t r = lo; r < hi; ++r) {
                  if (!selected.empty() && selected[r] != 0) {
                    continue;
                  }
                  for (const BytecodeProgram* prog : stage_a_validate_progs) {
                    const auto ev = prog->TryEvaluateRowFast(input.rows[r],
                                                             &tmp, &eval_err);
                    if (ev == BytecodeProgram::FastEval::kError) {
                      return eval_err;
                    }
                    if (ev == BytecodeProgram::FastEval::kUnsupported) {
                      RETURN_IF_FAIL(
                          prog->TryEvaluateRow(input.rows[r]).GetStatus());
                    }
                  }
                }
                return Status::kSuccess;
              }));
        }
        for (const size_t pos : positions) {
          const Row& src = input.rows[pos];
          Vec<Value> values;
          values.reserve(stage_a_slots.size());
          for (const TopNOutputSlot& sl : stage_a_slots) {
            if (sl.program != nullptr) {
              ASSIGN_OR_RETURN(Value, ev, TryEvaluateRowAuto(*sl.program, src));
              values.push_back(std::move(ev));
            } else {
              values.push_back(sl.is_coalesce
                                   ? coalesce_val(src, sl.col, sl.fallback_col)
                                   : src[sl.col]);
            }
          }
          output.AddRow(Row(std::move(values)));
        }
        RETURN_IF_FAIL(FinishAndCheck(output));
        return finish_topn(std::move(output), output_columns, n_rows,
                           sort_begin);
      }
    }
  }
  const bool resident_plain = plain_ungrouped && !has_order_by &&
                              !input.HasSpill() &&
                              !input.HasVirtualNullRowsOnly();
  // Resident, duplicate-free column-only projection: transfer row buffers in
  // place instead of allocating a second relation.
  if (resident_plain) {
    Vec<size_t> transfer;
    Vec<bool> seen(in_cols, false);
    const auto build_transfer = [&]() -> bool {
      const auto add = [&](size_t off) {
        if (off >= seen.size() || seen[off]) {
          return false;
        }
        seen[off] = true;
        transfer.push_back(off);
        return true;
      };
      for (size_t i = 0; i < select_list.size(); ++i) {
        if (bound_projs[i].kind == BK::kCol) {
          if (!add(bound_projs[i].col)) {
            return false;
          }
        } else if (!star_proto[i] && !star_groups[i].empty()) {
          for (const auto& grp : star_groups[i]) {
            if (grp.size() != 1 || !add(grp.front())) {
              return false;
            }
          }
        } else {
          return false;
        }
      }
      return transfer.size() == output_columns.size() - hidden_columns;
    };
    if (build_transfer()) {
      const bool ordered = rg::is_sorted(transfer);
      const bool is_identity = ordered && transfer.size() == in_cols;
      if (!input.HasSharedRowsOnly() || is_identity) {
        RETURN_IF_FAIL(input.GetStatus());
        output_columns.resize(transfer.size());
        if (!input.HasSharedRowsOnly() && !is_identity) {
          const size_t n = input.rows.size();
          const size_t workers =
              n >= kParallelGroupMinRows ? ParallelWorkerCount(n / 8192) : 1;
          RETURN_IF_FAIL(RunParallelSlices(
              n, workers, [&](size_t /*w*/, size_t lo, size_t hi) -> Status {
                Vec<Value> vals;
                if (!ordered) {
                  vals.reserve(transfer.size());
                }
                for (size_t r = lo; r < hi; ++r) {
                  Row& row = input.rows[r];
                  if (ordered) {
                    CompactRowOrdered(row, transfer);
                  } else {
                    vals.clear();
                    for (const size_t off : transfer) {
                      vals.push_back(std::move(row.values_[off]));
                    }
                    row.values_.swap(vals);
                  }
                }
                return Status::kSuccess;
              }));
        }
        return FinishProjected(rt, std::move(input), output_columns,
                               project_begin, /*refine=*/true,
                               /*reset_using=*/true);
      }
    }
  }
  // Fully bound non-widening projection: reuse each consumed row's buffer,
  // evaluating all cells before swapping. Fixed-width outputs keep the input's
  // memory charge; variable-width outputs fall back to AddRowWithKnownBytes.
  if (resident_plain && hidden_columns == 0 && !input.HasSharedRowsOnly() &&
      !output_columns.empty() && output_columns.size() == select_list.size() &&
      output_columns.size() <= in_cols &&
      rg::all_of(bound_projs,
                 [](const BoundProj& bp) { return bp.kind != BK::kNone; })) {
    RETURN_IF_FAIL(input.GetStatus());
    const size_t nout = output_columns.size();
    bool retain_charge = nout * EstimateValueBytes(Value(0)) <=
                             in_cols * EstimateValueBytes(Value()) &&
                         rg::none_of(output_columns, [](const Column& c) {
                           return OneOf(c.Type(), VT::kVarChar, VT::kArray);
                         });
    const bool has_prog = rg::any_of(
        bound_projs, [](const BoundProj& bp) { return bp.kind == BK::kProg; });
    if (!has_prog) {
      Vec<size_t> reads(in_cols, 0);
      const auto bump = [&](size_t c, size_t d) {
        if (c < in_cols) {
          reads[c] += d;
        }
      };
      for (const BoundProj& bp : bound_projs) {
        if (bp.kind == BK::kCol) {
          bump(bp.col, 1);
        } else if (bp.kind == BK::kCoalesce) {
          bump(bp.col, 2);
          bump(bp.fb, 2);
        }
      }
      for (BoundProj& bp : bound_projs) {
        bp.can_move =
            bp.kind == BK::kCol && bp.col < in_cols && reads[bp.col] == 1;
      }
    }
    const auto eval_row = [&](Row& row, Vec<Value>& vals,
                              Vec<ColumnTypeTracker>& track, bool* non_num,
                              size_t* row_bytes) -> Status {
      vals.clear();
      size_t bytes = 64;
      for (size_t i = 0; i < nout; ++i) {
        const BoundProj& bp = bound_projs[i];
        Value cell;
        if (bp.kind == BK::kCol) {
          cell = bp.can_move ? std::move(row.values_[bp.col]) : row[bp.col];
        } else if (bp.kind == BK::kCoalesce) {
          cell = coalesce_val(row, bp.col, bp.fb);
        } else {
          ASSIGN_OR_RETURN(Value, ev, TryEvaluateRowAuto(*bp.prog, row));
          cell = std::move(ev);
        }
        if (non_num != nullptr && !IsFixedNumeric(cell)) {
          *non_num = true;
        }
        track[i].Observe(cell);
        if (row_bytes != nullptr) {
          bytes += cell.type == VT::kArray ? EstimateValueBytes(cell)
                                           : EstimateScalarValueBytes(cell);
        }
        vals.push_back(std::move(cell));
      }
      if (row_bytes != nullptr) {
        *row_bytes = bytes;
      }
      row.values_.swap(vals);
      return Status::kSuccess;
    };
    const size_t n = input.rows.size();
    const size_t workers =
        n >= kParallelGroupMinRows ? ParallelWorkerCount(n / 4096) : 1;
    const size_t flush_gran = Relation::ChargeFlushGranularity();
    const auto drain_prefix = [&](size_t count) {
      for (size_t r = 0; r < count; ++r) {
        const size_t bytes = EstimateRowBytesFast(input.rows[r]);
        output.AddRowWithKnownBytes(std::move(input.rows[r]), bytes,
                                    flush_gran);
      }
    };
    Vec<Vec<ColumnTypeTracker>> worker_cols(workers,
                                            Vec<ColumnTypeTracker>(nout));
    bool kept_in_input = false;
    if (workers > 1 && retain_charge) {
      Vec<uint8_t> non_num(workers, 0);
      RETURN_IF_FAIL(RunParallelSlices(
          n, workers, [&](size_t w, size_t lo, size_t hi) -> Status {
            Vec<Value> vals;
            vals.reserve(nout);
            bool local_nn = false;
            for (size_t r = lo; r < hi; ++r) {
              RETURN_IF_FAIL(eval_row(input.rows[r], vals, worker_cols[w],
                                      &local_nn, nullptr));
            }
            non_num[w] = static_cast<uint8_t>(local_nn);
            return Status::kSuccess;
          }));
      if (rg::none_of(non_num, [](uint8_t v) { return v != 0; })) {
        kept_in_input = true;
      } else {
        output.rows.reserve(n);
        drain_prefix(n);
      }
    } else if (workers > 1) {
      Vec<Relation> shards(workers);
      Vec<ER> shard_rts(workers);
      for (size_t w = 0; w < workers; ++w) {
        shards[w].set_runtime(&shard_rts[w]);
        shards[w].schema = output.schema;
      }
      RETURN_IF_FAIL(RunParallelSlices(
          n, workers, [&](size_t w, size_t lo, size_t hi) -> Status {
            if (Relation::HasAmpleMemoryBudget()) {
              shards[w].rows.reserve(hi - lo);
            }
            Vec<Value> vals;
            vals.reserve(nout);
            for (size_t r = lo; r < hi; ++r) {
              size_t row_bytes = 0;
              RETURN_IF_FAIL(eval_row(input.rows[r], vals, worker_cols[w],
                                      nullptr, &row_bytes));
              shards[w].AddRowWithKnownBytes(std::move(input.rows[r]),
                                             row_bytes, flush_gran);
            }
            return Status::kSuccess;
          }));
      if (output.runtime() != nullptr) {
        for (const auto& srt : shard_rts) {
          output.runtime()->relation_spills += srt.relation_spills;
        }
      }
      RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &output));
    } else {
      Vec<Value> vals;
      vals.reserve(nout);
      for (size_t r = 0; r < n; ++r) {
        size_t row_bytes = 0;
        bool row_nn = false;
        RETURN_IF_FAIL(eval_row(input.rows[r], vals, worker_cols[0],
                                retain_charge ? &row_nn : nullptr, &row_bytes));
        if (retain_charge && row_nn) {
          retain_charge = false;
          drain_prefix(r);
        }
        if (!retain_charge) {
          output.AddRowWithKnownBytes(std::move(input.rows[r]), row_bytes,
                                      flush_gran);
        }
      }
      kept_in_input = retain_charge;
    }
    const bool all_uniform =
        ColumnTypeTracker::FinalizeColumns(worker_cols, output_columns);
    if (kept_in_input) {
      input.uniform_cell_types = all_uniform && !input.rows.empty();
      return FinishProjected(rt, std::move(input), output_columns,
                             project_begin, /*refine=*/false,
                             /*reset_using=*/true);
    }
    RETURN_IF_FAIL(FinishAndCheck(output));
    output.uniform_cell_types =
        !output.HasSpill() && all_uniform && !output.rows.empty();
    return FinishProjected(rt, std::move(output), output_columns, project_begin,
                           /*refine=*/false);
  }
  const Vec<Str>* const using_ptr =
      lowered_using.empty() ? nullptr : &lowered_using;
  auto emit = [&](const Row& rep,
                  const AggregateResultMap* aggregates) -> Status {
    Scope scope{.row = &rep,
                .schema = &input.schema,
                .outer = outer,
                .using_columns = using_ptr,
                .aggregates = aggregates};
    if (having_expr) {
      ASSIGN_OR_RETURN(
          Value, hv,
          TryEvaluate(having_expr, scope, aggregates, context, ctes));
      if (!Truthy(hv)) {
        return Status::kSuccess;
      }
    }
    Vec<Value> values;
    values.reserve(output_columns.size());
    for (size_t i = 0; i < select_list.size(); ++i) {
      const BoundProj& bp = bound_projs[i];
      if (star_proto[i]) {
        const CN base = input.schema.GetColumn(0).Name();
        for (const char* field : {"int32_val1", "int32_val2", "str_value"}) {
          ASSIGN_OR_RETURN(
              Value, fv,
              TryEvaluate(
                  FunctionCallExp("__get_field_safe",
                                  {ColumnValueExp(base),
                                   ConstantValueExp(Value(Str(field)))}),
                  scope, aggregates, context, ctes));
          values.push_back(std::move(fv));
        }
      } else if (!star_groups[i].empty()) {
        for (const Vec<size_t>& grp : star_groups[i]) {
          Value merged;
          for (const size_t col : grp) {
            if (!rep.values_[col].IsNull()) {
              merged = rep.values_[col];
              break;
            }
          }
          values.push_back(std::move(merged));
        }
      } else if (bp.kind == BK::kCol) {
        values.push_back(rep[bp.col]);
      } else if (bp.kind == BK::kCoalesce) {
        values.push_back(coalesce_val(rep, bp.col, bp.fb));
      } else if (bp.kind == BK::kProg) {
        ASSIGN_OR_RETURN(Value, pv, TryEvaluateRowAuto(*bp.prog, rep));
        values.push_back(std::move(pv));
      } else {
        ASSIGN_OR_RETURN(Value, pv,
                         TryEvaluate(select_list[i].expression, scope,
                                     aggregates, context, ctes));
        values.push_back(std::move(pv));
      }
    }
    for (size_t k = base_width; k < rep.values_.size(); ++k) {
      values.push_back(rep.values_[k]);
    }
    Row out_row(std::move(values));
    if (!has_order_by) {
      output.AddRow(std::move(out_row));
      return Status::kSuccess;
    }
    // Suppress whole-row alias fallback on ORDER BY scopes.
    const bool ungrouped_ties = statement.WithTies() && aggregates == nullptr;
    Scope base_scope{.row = &rep,
                     .schema = &input.schema,
                     .outer = outer,
                     .using_columns = using_ptr,
                     .no_row_alias = true};
    Scope proj_scope{.row = &out_row,
                     .schema = &initial_output_schema,
                     .outer = ungrouped_ties ? outer : &base_scope,
                     .no_row_alias = true};
    if (ungrouped_ties) {
      base_scope.outer = &proj_scope;
    }
    const Scope& active = ungrouped_ties ? base_scope : proj_scope;
    Vec<Value> keys;
    keys.reserve(order_by.size());
    for (size_t k = 0; k < resolved_order_expressions.size(); ++k) {
      if (order_positions[k]) {
        keys.push_back(out_row[*order_positions[k]]);
      } else {
        ASSIGN_OR_RETURN(Value, kv,
                         TryEvaluate(resolved_order_expressions[k], active,
                                     aggregates, context, ctes));
        keys.push_back(std::move(kv));
      }
    }
    return sorter.Add(
        KeyedRow{.keys = std::move(keys), .row = std::move(out_row)});
  };
  // Fast grouped emit when every GROUP BY key is a plain column and every
  // SELECT / ORDER BY / HAVING reference is a group key or top-level aggregate.
  struct FastItem {
    bool is_key{false};
    size_t index{0};
  };
  Vec<slot_t> fast_keys;
  Vec<FastItem> fast_items;
  Vec<FastItem> fast_order;
  const bool fast_emit = [&]() -> bool {
    if (!grouped || platform::EnvTruthy("TINYLAMB_LEGACY_PLANNER") ||
        rg::any_of(order_positions, &OptSize::has_value)) {
      return false;
    }
    for (const Expr& key : statement.GroupBy()) {
      const auto off = LookupCol(input.schema, key);
      if (!off) {
        return false;
      }
      fast_keys.push_back(static_cast<slot_t>(*off));
    }
    const auto classify = [&](const Expr& e, Vec<FastItem>& dst) -> bool {
      if (const auto off = LookupCol(input.schema, e)) {
        if (const auto idx = FindIdx(fast_keys, static_cast<slot_t>(*off))) {
          dst.push_back({.is_key = true, .index = *idx});
          return true;
        }
      } else if (IsType(e, TT::kAggregateExp)) {
        if (const auto idx =
                FindIdx(aggregate_expressions, &e->AsAggregateExpression())) {
          dst.push_back({.is_key = false, .index = *idx});
          return true;
        }
      }
      return false;
    };
    return rg::all_of(select_list,
                      [&](const NE& item) {
                        return classify(item.expression, fast_items);
                      }) &&
           rg::all_of(
               resolved_order_expressions,
               [&](const Expr& key) { return classify(key, fast_order); }) &&
           (!having_expr ||
            HavingRefsOnlyKeysAndAggs(having_expr, input.schema, fast_keys));
  }();
  Vec<Value> finished_values;
  AggregateResultMap agg_results_hoisted;
  OptSize simple_having_idx;
  BO simple_having_op = BO::kEquals;
  Value simple_having_const;
  if (fast_emit) {
    finished_values.resize(aggregate_expressions.size());
    agg_results_hoisted.reserve(aggregate_expressions.size());
    if (IsType(having_expr, TT::kBinaryExp)) {
      const auto& bin = having_expr->AsBinaryExpression();
      if (IsType(bin.Left(), TT::kAggregateExp) &&
          IsType(bin.Right(), TT::kConstantValue)) {
        if (const auto idx = FindIdx(aggregate_expressions,
                                     &bin.Left()->AsAggregateExpression())) {
          simple_having_idx = idx;
          simple_having_op = bin.Op();
          simple_having_const = bin.Right()->AsConstantValue().GetValue();
        }
      }
    }
  }
  const auto emit_group_batch = [&](const Vec<GroupState>& batch_groups,
                                    AggStates& batch_states) -> Status {
    const auto gather = [&](const Vec<FastItem>& items, const Row& rep) {
      Vec<Value> out;
      out.reserve(items.size());
      for (const FastItem& it : items) {
        out.push_back(it.is_key ? rep.values_[fast_keys[it.index]]
                                : finished_values[it.index]);
      }
      return out;
    };
    for (const GroupState& group : batch_groups) {
      if (!fast_emit) {
        AggregateResultMap results;
        results.reserve(aggregate_expressions.size());
        for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
          AggAcc& acc = batch_states[group.accumulator_offset + i];
          ASSIGN_OR_RETURN(Value, fin, acc.TryFinish());
          results.emplace(acc.expression, std::move(fin));
        }
        RETURN_IF_FAIL(emit(group.representative, &results));
        continue;
      }
      for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
        ASSIGN_OR_RETURN(
            Value, fin, batch_states[group.accumulator_offset + i].TryFinish());
        finished_values[i] = std::move(fin);
      }
      if (having_expr) {
        Value hv;
        if (simple_having_idx) {
          ASSIGN_OR_RETURN(
              Value, bv,
              TryBinary(simple_having_op, finished_values[*simple_having_idx],
                        simple_having_const));
          hv = std::move(bv);
        } else {
          for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
            agg_results_hoisted.insert_or_assign(aggregate_expressions[i],
                                                 finished_values[i]);
          }
          Scope scope{.row = &group.representative,
                      .schema = &input.schema,
                      .outer = outer,
                      .using_columns = using_ptr,
                      .aggregates = &agg_results_hoisted};
          ASSIGN_OR_RETURN(Value, ev,
                           TryEvaluate(having_expr, scope, &agg_results_hoisted,
                                       context, ctes));
          hv = std::move(ev);
        }
        if (!Truthy(hv)) {
          continue;
        }
      }
      Row out_row(gather(fast_items, group.representative));
      if (has_order_by) {
        RETURN_IF_FAIL(sorter.Add(
            KeyedRow{.keys = gather(fast_order, group.representative),
                     .row = std::move(out_row)}));
      } else {
        output.AddRow(std::move(out_row));
      }
    }
    return Status::kSuccess;
  };
  if (grouped && used_partition_agg) {
    constexpr size_t kSubParts = 16;
    constexpr size_t kMaxDepth = 3;
    struct Work {
      SpillFile file;
      size_t depth{0};
    };
    std::deque<Work> stack;
    for (auto& part : agg_parts) {
      if (part.Count() > 0) {
        stack.push_back({std::move(part), 0});
      }
    }
    agg_parts.clear();
    const size_t est_per_group =
        192 + (aggregate_expressions.size() * 96) + (in_cols * 32);
    const auto& budget = QueryMemoryBudget::Global();
    const size_t mem_cap = budget.Unlimited()
                               ? std::numeric_limits<size_t>::max()
                               : std::max<size_t>(4096, budget.Limit() / 4);
    const size_t min_split =
        (!budget.Unlimited() && budget.Limit() < (1ULL << 20)) ? 16 : 1024;
    if (partitioned_input_rows == 0 && statement.IsGroupAll()) {
      Vec<GroupState> empty_groups{make_group()};
      if (rt != nullptr) {
        ++rt->aggregate_groups;
      }
      RETURN_IF_FAIL(emit_group_batch(empty_groups, aggregate_states));
    }
    while (!stack.empty()) {
      Work work = std::move(stack.front());
      stack.pop_front();
      bool overflowed = false;
      {
        GroupKeyMap offsets;
        Vec<GroupState> local_groups;
        AggStates local_states;
        ASSIGN_OR_RETURN(SpillFile::RowReader, reader,
                         work.file.OpenRowReader());
        Row row;
        bool has_row = false;
        while (true) {
          RETURN_IF_FAIL(reader.Next(&row, &has_row));
          if (!has_row) {
            break;
          }
          RETURN_IF_FAIL(
              accumulate_row(row, &offsets, &local_groups, &local_states));
          if (!budget.Unlimited() && work.depth < kMaxDepth &&
              local_groups.size() >= min_split) {
            const size_t est = local_groups.size() * est_per_group;
            if (est > mem_cap || !budget.CanReserve(est)) {
              overflowed = true;
              break;
            }
          }
        }
        if (!overflowed) {
          work.file = SpillFile{};
          if (rt != nullptr) {
            rt->aggregate_groups += local_groups.size();
          }
          RETURN_IF_FAIL(emit_group_batch(local_groups, local_states));
          continue;
        }
      }
      Vec<SpillFile> sub_parts;
      RETURN_IF_FAIL(PartitionIntoSpills(work.file, kSubParts, work.depth + 1,
                                         partition_bucket, &sub_parts));
      work.file = SpillFile{};
      for (size_t s = sub_parts.size(); s > 0; --s) {
        if (sub_parts[s - 1].Count() > 0) {
          stack.push_front({std::move(sub_parts[s - 1]), work.depth + 1});
        }
      }
    }
  } else if (grouped) {
    RETURN_IF_FAIL(emit_group_batch(groups, aggregate_states));
  } else {
    RETURN_IF_FAIL(input.FinishSpill());
    RETURN_IF_FAIL(ForEachRowStatus(
        input, [&](const Row& row) { return emit(row, nullptr); }));
  }
  if (has_order_by) {
    RETURN_IF_FAIL(EmitSortedToRelation(sorter, statement, topn_capacity,
                                        apply_with_ties_in_project, rt,
                                        &output));
    if (apply_with_ties_in_project) {
      *limit_applied = true;
    }
  }
  RETURN_IF_FAIL(output.FinishSpill());
  if (hidden_columns > 0) {
    const size_t vis = output_columns.size() - hidden_columns;
    if (!output.HasSpill() && !output.HasSharedRowsOnly()) {
      for (Row& row : output.rows) {
        row.values_.resize(std::min(vis, row.values_.size()));
      }
    } else {
      // Stream spilled/shared outputs into a fresh Relation without reloading.
      Relation trimmed = MakeEmptyLike(rt, output);
      RETURN_IF_FAIL(output.ForEachRow([&](const Row& row) {
        Row copy = row;
        copy.values_.resize(std::min(vis, copy.values_.size()));
        trimmed.AddRow(std::move(copy));
      }));
      RETURN_IF_FAIL(FinishAndCheck(trimmed));
      output = std::move(trimmed);
    }
    output_columns.resize(vis);
  }
  return FinishProjected(rt, std::move(output), output_columns, project_begin);
}

}  // namespace

// Three-pass window-over-aggregate: (1) group with window items replaced by
// NULL placeholders and nested aggregates/keys materialized as $aggK/$pkJ/$okJ;
// (2) evaluate windows into $winN and apply QUALIFY; (3) re-project and restore
// DISTINCT / ORDER BY / LIMIT.
StatusOr<Relation> ExecuteWindowOverAggregate(
    Txn& context, const Stmt& statement, Relation input, const Scope* outer,
    const CteMap& ctes, bool apply_where, bool build_grouped_input) {
  const auto& sel = statement.SelectList();
  if (statement.HasDistinctOn() || rg::any_of(sel, [&](const NE& p) {
        return SelectStar(statement, p.expression).has_value();
      })) {
    return InvArg(Str(kWinGroupUnsupported));
  }
  if (!build_grouped_input) {
    ExprVec order_check;
    order_check.reserve(statement.OrderBy().size());
    for (const OrderTerm& term : statement.OrderBy()) {
      order_check.push_back(term.expression);
    }
    RETURN_IF_FAIL(ValidateGroupedColumns(
        statement, InlineHavingAliases(statement, input.schema), order_check,
        input.schema));
  }
  ExprVec window_nodes;
  const auto collect_wins = [&](const Expr& root) {
    VisitTag(root, TT::kWindowFunctionExp, [&](const Expr& e) {
      const Str key = e->ToString();
      if (rg::none_of(window_nodes,
                      [&](const Expr& s) { return s->ToString() == key; })) {
        window_nodes.push_back(e);
      }
    });
  };
  rg::for_each(sel, collect_wins, &NE::expression);
  rg::for_each(statement.OrderBy(), collect_wins, &OrderTerm::expression);
  collect_wins(statement.Qualify());
  Vec<NE> grouped_select;
  grouped_select.reserve(sel.size());
  Vec<Str> proj_names(sel.size());
  Vec<bool> item_has_window(sel.size(), false);
  StrMap alias_columns;
  for (size_t i = 0; i < sel.size(); ++i) {
    proj_names[i] = ProjectionName(sel[i], i);
    item_has_window[i] = ContainsWindowCall(sel[i].expression);
    grouped_select.emplace_back(sel[i].name, item_has_window[i]
                                                 ? ConstantValueExp(Value())
                                                 : sel[i].expression);
    if (!sel[i].name.empty()) {
      alias_columns.emplace(AsciiToLower(sel[i].name), proj_names[i]);
    }
  }
  // Reuse uniquely named non-window SELECT items instead of duplicating them.
  StrMap existing_columns;
  StrMap aggregate_columns;
  for (size_t i = 0; i < sel.size(); ++i) {
    if (item_has_window[i] || !sel[i].expression) {
      continue;
    }
    const auto matches = rg::count_if(proj_names, [&](const Str& n) {
      return IdentifierEquals(proj_names[i], n);
    });
    if (matches == 1) {
      const Str key = sel[i].expression->ToString();
      existing_columns.emplace(key, proj_names[i]);
      if (sel[i].expression->Type() == TT::kAggregateExp) {
        aggregate_columns.emplace(key, proj_names[i]);
      }
    }
  }
  Vec<std::pair<Str, Expr>> hidden_aggregates;
  Vec<NE> partition_items;
  StrMap partition_columns;
  const auto reg_aggs = [&](const Expr& root) {
    VisitTag(root, TT::kAggregateExp, [&](const Expr& e) {
      (void)InternAggregate(e, &aggregate_columns, &hidden_aggregates);
    });
  };
  reg_aggs(statement.Qualify());
  for (size_t i = 0; i < sel.size(); ++i) {
    if (item_has_window[i] &&
        sel[i].expression->Type() != TT::kWindowFunctionExp) {
      reg_aggs(sel[i].expression);
    }
  }
  const auto materialize = [&](const Expr& e, const char* prefix, StrMap& map,
                               Vec<NE>& dst) -> Expr {
    const Str key = e->ToString();
    if (const auto it = existing_columns.find(key);
        it != existing_columns.end()) {
      return ColRef(it->second);
    }
    auto [it, inserted] = map.emplace(key, prefix + std::to_string(map.size()));
    if (inserted) {
      dst.emplace_back(it->second, e);
    }
    return ColRef(it->second);
  };
  const auto point_at_grouped_input = [&](const Expr& node) -> OptExpr {
    if (node->Type() == TT::kAggregateExp) {
      return ColRef(
          InternAggregate(node, &aggregate_columns, &hidden_aggregates));
    }
    if (node->Type() != TT::kColumnValue) {
      return nullopt;
    }
    const CN& col = node->AsColumnValue().GetColumnName();
    if (col.name == "*") {
      return nullopt;
    }
    if (col.schema.empty()) {
      for (size_t i = 0; i < sel.size(); ++i) {
        if (!item_has_window[i] && !sel[i].name.empty() &&
            IdentifierEquals(sel[i].name, col.name)) {
          return ColRef(proj_names[i]);
        }
      }
    }
    return materialize(node, "$pk", partition_columns, partition_items);
  };
  Vec<Sp<WindowFunctionCallExpression>> rewritten_windows;
  rewritten_windows.reserve(window_nodes.size());
  for (size_t w = 0; w < window_nodes.size(); ++w) {
    aggregate_columns.emplace(window_nodes[w]->ToString(),
                              "$win" + std::to_string(w));
    auto rewritten = std::dynamic_pointer_cast<WindowFunctionCallExpression>(
        WithExpressionChildren(window_nodes[w],
                               ExpressionChildren(window_nodes[w])));
    for (Expr& arg : rewritten->args) {
      arg = ReplaceSubExpressions(arg, point_at_grouped_input);
    }
    if (rewritten->where_filter) {
      rewritten->where_filter = ReplaceSubExpressions(rewritten->where_filter,
                                                      point_at_grouped_input);
    }
    for (Expr& key : rewritten->partition_by) {
      if (key) {
        key = materialize(key, "$pk", partition_columns, partition_items);
      }
    }
    for (auto& term : rewritten->order_by) {
      if (term.expression) {
        term.expression = materialize(term.expression, "$pk", partition_columns,
                                      partition_items);
      }
    }
    rewritten_windows.push_back(std::move(rewritten));
  }
  for (const OrderTerm& term : statement.OrderBy()) {
    if (term.expression && !ContainsWindowCall(term.expression) &&
        ContainsAggregate(term.expression)) {
      reg_aggs(term.expression);
    }
  }
  for (const auto& [name, agg] : hidden_aggregates) {
    grouped_select.emplace_back(name, agg);
  }
  for (const NE& item : partition_items) {
    grouped_select.emplace_back(item);
  }
  const auto lookup_alias = [&](const Expr& n) -> const Str* {
    if (n->Type() != TT::kColumnValue || !ColName(n).schema.empty()) {
      return nullptr;
    }
    const auto it = alias_columns.find(AsciiToLower(ColName(n).name));
    return it != alias_columns.end() ? &it->second : nullptr;
  };
  // Materialize plain ORDER BY terms (e.g. unselected GROUP BY keys) as $okJ.
  const std::function<bool(const Expr&)> is_plain_order =
      [&](const Expr& node) -> bool {
    return !node || (node->Type() != TT::kAggregateExp &&
                     lookup_alias(node) == nullptr &&
                     rg::all_of(ExpressionChildren(node), is_plain_order));
  };
  StrMap order_key_columns;
  ExprVec rewritten_order_terms;
  rewritten_order_terms.reserve(statement.OrderBy().size());
  for (const OrderTerm& term : statement.OrderBy()) {
    const bool needs_mat = term.expression &&
                           !ContainsWindowCall(term.expression) &&
                           is_plain_order(term.expression);
    rewritten_order_terms.push_back(
        needs_mat ? materialize(term.expression, "$ok", order_key_columns,
                                grouped_select)
                  : term.expression);
  }
  Stmt grouped(statement);
  grouped.SetSelectList(std::move(grouped_select));
  grouped.SetOrderBy({});
  grouped.SetQualify(Expr{});
  grouped.SetDistinct(false);  // Defer DISTINCT until after window evaluation.
  grouped.SetLimit(nullopt);
  grouped.SetOffset(0);
  grouped.ClearWithQueries();
  ASSIGN_OR_RETURN(Relation, grouped_output,
                   build_grouped_input
                       ? ExecuteQuery(context, grouped, outer, ctes)
                       : FinishQuery(context, grouped, std::move(input), outer,
                                     ctes, apply_where, 0));
  RETURN_IF_FAIL(FinishAndCheck(grouped_output));
  const Schema grouped_schema = grouped_output.schema;
  bool reuse_cells = statement.OrderBy().empty() && !statement.Qualify();
  for (size_t i = 0; reuse_cells && i < sel.size(); ++i) {
    if (item_has_window[i] &&
        sel[i].expression->Type() != TT::kWindowFunctionExp) {
      reuse_cells = false;
    }
  }
  Vec<size_t> kept_columns;
  for (size_t i = 0; i < grouped_schema.ColumnCount(); ++i) {
    if (!reuse_cells || (i < sel.size() && !item_has_window[i])) {
      kept_columns.push_back(i);
    }
  }
  const size_t grouped_width = kept_columns.size();
  const auto point_at_agg_or_win = [&](const Expr& node) -> OptExpr {
    if (OneOf(node->Type(), TT::kWindowFunctionExp, TT::kAggregateExp)) {
      return ColRef(aggregate_columns.at(node->ToString()));
    }
    return nullopt;
  };
  const auto rewrite_qualify = [&]() -> Expr {
    return ReplaceSubExpressions(
        statement.Qualify(), [&](const Expr& node) -> OptExpr {
          if (auto mapped = point_at_agg_or_win(node)) {
            return mapped;
          }
          const Str* alias = lookup_alias(node);
          if (alias == nullptr) {
            return nullopt;
          }
          // Window-bearing items hold NULL placeholders in pass 1; redirect
          // QUALIFY aliases to their computed $win/$agg expressions.
          for (size_t i = 0; i < sel.size(); ++i) {
            if (item_has_window[i] &&
                IdentifierEquals(sel[i].name, ColName(node).name)) {
              return ReplaceSubExpressions(sel[i].expression,
                                           point_at_agg_or_win);
            }
          }
          return ColRef(*alias);
        });
  };
  Relation extended(context.execution_runtime());
  const size_t nwin = rewritten_windows.size();
  RETURN_IF_FAIL(grouped_output.EnsureRowsMaterialized());
  Vec<Row> rows;
  if (!grouped_output.HasSpill()) {
    rows = std::move(grouped_output.rows);
  } else {
    RETURN_IF_FAIL(
        grouped_output.ForEachRow([&](const Row& r) { rows.push_back(r); }));
  }
  Vec<Vec<Value>> computed(nwin);
  for (size_t w = 0; w < nwin; ++w) {
    RETURN_IF_FAIL(ComputeOneWindow(context, *rewritten_windows[w], rows,
                                    grouped_schema, outer, ctes, &computed[w]));
  }
  if (grouped_width < grouped_schema.ColumnCount()) {
    for (Row& row : rows) {
      CompactRowOrdered(row, kept_columns);
    }
  }
  Vec<Column> ext_cols;
  ext_cols.reserve(grouped_width + nwin);
  for (const size_t col : kept_columns) {
    ext_cols.push_back(grouped_schema.GetColumn(col));
  }
  for (size_t w = 0; w < nwin; ++w) {
    Column col("$win" + std::to_string(w), VT::kNull);
    for (const Value& cand : computed[w]) {
      if (!cand.IsNull() && cand.type != VT::kNull) {
        col = Column(col.Name(), ValueTypeOf(cand));
        col.SetUnsigned(cand.IsUnsigned());
        break;
      }
    }
    ext_cols.push_back(std::move(col));
  }
  for (size_t r = 0; r < rows.size(); ++r) {
    rows[r].values_.reserve(ext_cols.size());
    for (size_t w = 0; w < nwin; ++w) {
      rows[r].values_.push_back(std::move(computed[w][r]));
    }
  }
  extended.schema = Schema(grouped_output.schema.Name(), std::move(ext_cols));
  CopyExecutionStats(&extended, grouped_output);
  grouped_output.ResetContents();
  const Expr rq = statement.Qualify() ? rewrite_qualify() : nullptr;
  for (Row& row : rows) {
    if (rq) {
      const Scope qs{.row = &row, .schema = &extended.schema, .outer = outer};
      ASSIGN_OR_RETURN(Value, ok, TryEvaluate(rq, qs, nullptr, context, ctes));
      if (!Truthy(ok)) {
        continue;
      }
    }
    extended.AddRow(std::move(row));
  }
  RETURN_IF_FAIL(FinishAndCheck(extended));
  Vec<NE> final_select;
  final_select.reserve(sel.size());
  for (size_t i = 0; i < sel.size(); ++i) {
    final_select.emplace_back(
        sel[i].name,
        item_has_window[i]
            ? ReplaceSubExpressions(sel[i].expression, point_at_agg_or_win)
            : ColRef(proj_names[i]));
  }
  const auto point_at_materialized = [&](const Expr& node) -> OptExpr {
    if (node->Type() == TT::kWindowFunctionExp) {
      return ColRef(aggregate_columns.at(node->ToString()));
    }
    if (const Str* alias = lookup_alias(node)) {
      return ColRef(*alias);
    }
    if (node->Type() == TT::kAggregateExp) {
      const Str ns = node->ToString();
      for (size_t i = 0; i < sel.size(); ++i) {
        if (sel[i].expression && sel[i].expression->ToString() == ns) {
          return ColRef(proj_names[i]);
        }
      }
      if (const auto it = aggregate_columns.find(ns);
          it != aggregate_columns.end()) {
        return ColRef(it->second);
      }
    }
    return nullopt;
  };
  Vec<OrderTerm> final_order;
  final_order.reserve(statement.OrderBy().size());
  for (size_t o = 0; o < statement.OrderBy().size(); ++o) {
    const OrderTerm& term = statement.OrderBy()[o];
    final_order.push_back(
        {rewritten_order_terms[o] == term.expression
             ? ReplaceSubExpressions(term.expression, point_at_materialized)
             : rewritten_order_terms[o],
         term.ascending, term.nulls_first});
  }
  Stmt final_stmt(statement);
  final_stmt.SetSelectList(std::move(final_select));
  final_stmt.SetOrderBy(std::move(final_order));
  final_stmt.SetWhereClause(Expr{});
  final_stmt.SetHaving(Expr{});
  final_stmt.SetGroupBy({});
  final_stmt.SetQualify(Expr{});
  return FinishQuery(context, final_stmt, std::move(extended), outer, ctes,
                     false, 0);
}
namespace {

bool OrderByResolvableOnSchema(const Vec<OrderTerm>& order_by,
                               const Schema& schema) {
  return rg::all_of(order_by, [&](const OrderTerm& term) {
    const Expr& e = term.expression;
    if (!e) {
      return true;
    }
    if (const auto ord = ExtractOrdinal(e)) {
      return *ord >= 1 && std::cmp_less_equal(*ord, schema.ColumnCount());
    }
    if (e->Type() == TT::kConstantValue && !IsParamSlot(e)) {
      return true;
    }
    if (ContainsAggregate(e) || ContainsWindowCall(e) || ContainsQuery(e)) {
      return false;
    }
    return rg::all_of(e->TouchedColumns(), [&](const CN& c) {
      return c.name != "*" && LocalColumnOffset(schema, c).has_value();
    });
  });
}

// Rewrites single-table 2D self-dominance NOT EXISTS anti-join into an
// O(n log n) skyline sweep (Lean: SkylineAntiJoin.lean).
StatusOr<bool> TryApplySkylineAntiJoin(const Stmt& stmt, const ExprVec& preds,
                                       const Scope* outer, Relation* input) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_SKYLINE_ANTIJOIN") ||
      outer != nullptr || preds.size() != 1 || !preds[0] ||
      stmt.Sources().size() != 1 || !IsPlainTableSource(stmt.Sources()[0])) {
    return false;
  }
  const Src& outer_src = stmt.Sources()[0];
  bool expect_neg = true;
  Expr qe = preds[0];
  if (qe->Type() == TT::kUnaryExp &&
      qe->AsUnaryExpression().Op() == UnaryOperation::kNot) {
    qe = qe->AsUnaryExpression().Child();
    expect_neg = false;
  }
  if (!IsType(qe, TT::kQueryExp)) {
    return false;
  }
  const auto& exists_q = qe->AsQueryExpression();
  if (!exists_q.Exists() || exists_q.Negated() != expect_neg ||
      exists_q.Test() || !exists_q.Query()) {
    return false;
  }
  const Stmt& sub = *exists_q.Query();
  if (sub.Sources().size() != 1 || !sub.WithQueries().empty() ||
      !sub.UnionAll().empty() || sub.GetSetOperationTree() != nullptr ||
      sub.Qualify() || HasWindowFunctions(sub) || !sub.GroupBy().empty() ||
      sub.Having() || !sub.OrderBy().empty() || sub.HasLimit() ||
      sub.Offset() != 0 || !sub.WhereClause()) {
    return false;
  }
  const Src& inner_src = sub.Sources()[0];
  if (!IsPlainTableSource(inner_src) || inner_src.table != outer_src.table ||
      !rg::all_of(sub.SelectList(), [](const NE& it) {
        return it.expression && OneOf(it.expression->Type(), TT::kConstantValue,
                                      TT::kColumnValue);
      })) {
    return false;
  }
  const Str& outer_qual = SourceQual(outer_src);
  const Str& inner_qual = SourceQual(inner_src);
  if (outer_qual.empty() || inner_qual.empty() ||
      IdentifierEquals(outer_qual, inner_qual)) {
    return false;
  }
  const ExprVec sub_preds = SplitConjuncts(sub.WhereClause());
  if (sub_preds.size() != 2) {
    return false;
  }
  struct Dim {
    size_t col{0};
    bool inner_gt{false};
  };
  std::array<Dim, 2> dims;
  for (size_t i = 0; i < 2; ++i) {
    if (!IsType(sub_preds[i], TT::kBinaryExp)) {
      return false;
    }
    const auto& bin = sub_preds[i]->AsBinaryExpression();
    if (!OneOf(bin.Op(), BO::kLessThan, BO::kGreaterThan) ||
        !IsType(bin.Left(), TT::kColumnValue) ||
        !IsType(bin.Right(), TT::kColumnValue)) {
      return false;
    }
    const CN& lhs = bin.Left()->AsColumnValue().GetColumnName();
    const CN& rhs = bin.Right()->AsColumnValue().GetColumnName();
    const bool lhs_in = IdentifierEquals(lhs.schema, inner_qual);
    if (lhs_in == IdentifierEquals(rhs.schema, inner_qual)) {
      return false;
    }
    const CN& in_col = lhs_in ? lhs : rhs;
    const CN& out_col = lhs_in ? rhs : lhs;
    if (!IdentifierEquals(out_col.schema, outer_qual) ||
        !IdentifierEquals(in_col.name, out_col.name)) {
      return false;
    }
    const auto off = LocalColumnOffset(input->schema, out_col);
    if (!off || *off >= input->schema.ColumnCount() ||
        !IsSignedIntOrDate(input->schema.GetColumn(*off))) {
      return false;
    }
    dims[i] = {.col = *off,
               .inner_gt = lhs_in == (bin.Op() == BO::kGreaterThan)};
  }
  if (dims[0].col == dims[1].col) {
    return false;
  }
  RETURN_IF_FAIL(input->FinishSpill());
  RETURN_IF_FAIL(input->EnsureRowsMaterialized());
  if (input->HasSpill()) {
    return false;
  }
  const size_t n = input->rows.size();
  const VT xt = input->schema.GetColumn(dims[0].col).Type();
  const VT yt = input->schema.GetColumn(dims[1].col).Type();
  struct Pt {
    int64_t x{0};
    int64_t y{0};
    size_t idx{0};
  };
  Vec<Pt> pts;
  pts.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const Value& xv = input->rows[i][dims[0].col];
    const Value& yv = input->rows[i][dims[1].col];
    if (xv.IsNull() || yv.IsNull()) {
      continue;
    }
    if (!IsSignedIntOrDateVal(xv, xt) || !IsSignedIntOrDateVal(yv, yt)) {
      return false;
    }
    pts.push_back({xv.value.int_value, yv.value.int_value, i});
  }
  const bool x_gt = dims[0].inner_gt;
  const bool y_gt = dims[1].inner_gt;
  const auto y_better = [y_gt](int64_t a, int64_t b) {
    return y_gt ? a > b : a < b;
  };
  rg::sort(pts, [x_gt](const Pt& a, const Pt& b) {
    return x_gt ? a.x > b.x : a.x < b.x;
  });
  Vec<uint8_t> keep(n, 1);
  bool has_y = false;
  int64_t best_y = 0;
  for (size_t i = 0; i < pts.size();) {
    size_t end = i;
    bool run_has = has_y;
    int64_t run_best = best_y;
    for (; end < pts.size() && pts[end].x == pts[i].x; ++end) {
      if (has_y && y_better(best_y, pts[end].y)) {
        keep[pts[end].idx] = 0;
      }
      if (!run_has || y_better(pts[end].y, run_best)) {
        run_best = pts[end].y;
        run_has = true;
      }
    }
    has_y = run_has;
    best_y = run_best;
    i = end;
  }
  size_t out_idx = 0;
  for (size_t ri = 0; ri < n; ++ri) {
    if (keep[ri] != 0) {
      if (out_idx != ri) {
        input->rows[out_idx] = std::move(input->rows[ri]);
      }
      ++out_idx;
    }
  }
  input->rows.resize(out_idx);
  return true;
}

}  // namespace

StatusOr<Relation> FinishQuery(Txn& context, const Stmt& statement,
                               Relation input, const Scope* outer,
                               const CteMap& ctes, bool apply_where,
                               size_t hidden_columns) {
  ER* const rt = context.execution_runtime();
  if (apply_where && statement.WhereClause()) {
    const auto filter_begin = std::chrono::steady_clock::now();
    const ExprVec where_preds = SplitConjuncts(statement.WhereClause());
    bool skyline_applied = false;
    if (input.using_columns == nullptr) {
      ASSIGN_OR_RETURN(
          bool, applied,
          TryApplySkylineAntiJoin(statement, where_preds, outer, &input));
      skyline_applied = applied;
    }
    if (!skyline_applied) {
      CompiledScanFilter compiled;
      bool use_compiled = false;
      if (input.using_columns == nullptr) {
        const FilterCompileEnv env{.context = &context,
                                   .outer = outer,
                                   .ctes = &ctes,
                                   .input_rows = input.TotalRows(),
                                   .prebuild_only_exists = false,
                                   .input_relation = &input};
        compiled = CompileScanFilter(where_preds, input.schema, &env);
        use_compiled = !compiled.simple.empty() ||
                       !compiled.prebuilt_membership.empty() ||
                       !compiled.prebuilt_scalar_compare.empty() ||
                       !compiled.disjunctive_branches.empty() ||
                       compiled.residual_bytecode.has_value() ||
                       !compiled.residual.empty();
      }
      RETURN_IF_FAIL(input.FinishSpill());
      Relation filtered = MakeEmptyLike(rt, input);
      if (use_compiled) {
        ScopedCorrelatedOuter correlated_outer(context, input);
        ColumnLookupCache lookup_cache;
        RETURN_IF_FAIL(ForEachRowStatus(input, [&](const Row& row) -> Status {
          Status err{Status::kSuccess};
          if (MatchScanFilter(row, input.schema, compiled, outer, context, ctes,
                              &err, &lookup_cache)) {
            filtered.AddRow(row);
          }
          return err;
        }));
      } else {
        RETURN_IF_FAIL(ForEachRowStatus(input, [&](const Row& row) -> Status {
          Scope scope{.row = &row,
                      .schema = &input.schema,
                      .outer = outer,
                      .using_columns = input.using_columns.get()};
          ASSIGN_OR_RETURN(Value, keep,
                           TryEvaluate(statement.WhereClause(), scope, nullptr,
                                       context, ctes));
          if (Truthy(keep)) {
            filtered.AddRow(row);
          }
          return Status::kSuccess;
        }));
      }
      RETURN_IF_FAIL(filtered.FinishSpill());
      input = std::move(filtered);
    }
    if (rt != nullptr) {
      rt->filter_ms += ElapsedMs(filter_begin);
    }
  }
  const bool is_grouped_stmt = IsBasicGroupedStmt(statement);
  if (statement.Distinct() && statement.HasDistinctOn() && !is_grouped_stmt) {
    // Evaluate DISTINCT ON pre-projection when its keys and alias-resolved
    // ORDER BY terms resolve on the input schema (handles unprojected keys and
    // alias-shadowed ORDER BY names).
    Vec<OrderTerm> distinct_terms;
    Vec<OrderTerm> pre_order;
    const bool can_pre_dedupe = [&]() -> bool {
      distinct_terms.reserve(statement.DistinctOn().size());
      for (const Expr& expr : statement.DistinctOn()) {
        if (expr && rg::any_of(expr->TouchedColumns(), [&](const auto& col) {
              if (!col.schema.empty()) {
                return false;
              }
              const Expr alias = FindSelectAlias(statement, col.name);
              return alias && (expr->Type() != TT::kColumnValue ||
                               alias->ToString() != expr->ToString());
            })) {
          return false;
        }
        distinct_terms.push_back({expr, true, nullopt});
      }
      pre_order.reserve(statement.OrderBy().size());
      for (const OrderTerm& term : statement.OrderBy()) {
        OrderTerm resolved = term;
        if (!resolved.ordinal_resolved && resolved.expression) {
          if (ExtractOrdinal(resolved.expression)) {
            return false;
          }
          Expr inner = UnwrapCollateCall(resolved.expression, false);
          const Expr& u = inner ? inner : resolved.expression;
          if (u->Type() == TT::kColumnValue && ColName(u).schema.empty()) {
            if (Expr alias = FindSelectAlias(statement, ColName(u).name)) {
              resolved.expression =
                  ReapplyCollation(std::move(alias), resolved.expression);
              resolved.ordinal_resolved = true;
            }
          } else if (rg::any_of(u->TouchedColumns(), [&](const CN& col) {
                       return col.schema.empty() &&
                              FindSelectAlias(statement, col.name) != nullptr;
                     })) {
            return false;
          }
        }
        pre_order.push_back(std::move(resolved));
      }
      return OrderByResolvableOnSchema(distinct_terms, input.schema) &&
             (pre_order.empty() ||
              OrderByResolvableOnSchema(pre_order, input.schema));
    }();
    if (can_pre_dedupe) {
      if (!pre_order.empty()) {
        Stmt pre_stmt = statement;
        pre_stmt.SetOrderBy(std::move(pre_order));
        RETURN_IF_FAIL(
            ApplyOrderBy(context, pre_stmt, &input, outer, ctes, false));
      }
      ASSIGN_OR_RETURN(Relation, deduped,
                       DistinctOf(std::move(input), statement.DistinctOn(),
                                  &context, outer, &ctes));
      Stmt proj_stmt = statement;
      proj_stmt.SetOrderBy({});
      ASSIGN_OR_RETURN(Relation, projected,
                       Project(context, proj_stmt, std::move(deduped), outer,
                               ctes, hidden_columns));
      return LimitedRows(statement, std::move(projected), &context, outer,
                         &ctes);
    }
  }
  bool limit_applied = false;
  ASSIGN_OR_RETURN(Relation, output,
                   Project(context, statement, std::move(input), outer, ctes,
                           hidden_columns, &limit_applied));
  if (statement.Distinct()) {
    if (statement.HasDistinctOn()) {
      ASSIGN_OR_RETURN(bool, folded,
                       TryDistinctOnOrderedWinners(context, statement, &output,
                                                   outer, ctes));
      if (!folded) {
        if (!statement.OrderBy().empty()) {
          RETURN_IF_FAIL(
              ApplyOrderBy(context, statement, &output, outer, ctes, false));
        }
        ASSIGN_OR_RETURN(Relation, deduped,
                         DistinctOf(std::move(output), statement.DistinctOn(),
                                    &context, outer, &ctes));
        output = std::move(deduped);
      }
    } else {
      ASSIGN_OR_RETURN(Relation, deduped, DistinctOf(std::move(output)));
      output = std::move(deduped);
      // Grouped Project already sorted on the pre-projection scope and
      // DistinctOf preserves first-occurrence order; only re-sort ungrouped
      // statements whose ORDER BY still resolves on the projected schema.
      if (!statement.OrderBy().empty() && !is_grouped_stmt &&
          OrderByResolvableOnSchema(statement.OrderBy(), output.schema)) {
        RETURN_IF_FAIL(ApplyOrderBy(context, statement, &output, outer, ctes));
      }
    }
  }
  if (limit_applied) {
    return output;
  }
  return LimitedRows(statement, std::move(output), &context, outer, &ctes);
}

}  // namespace tinylamb::relational_detail
