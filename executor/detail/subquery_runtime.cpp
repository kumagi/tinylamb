/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/subquery_runtime.hpp"

#include "common/constants.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "table/table.hpp"

namespace tinylamb::relational_detail {
namespace {

namespace rg = std::ranges;
using std::nullopt;
using BO = BinaryOperation;
using Col = ColumnName;
using Expr = Expression;
using Exprs = std::vector<Expression>;
using RT = ExecutionRuntime;
using Src = SelectSource;
using Stmt = SelectStatement;
using StmtPtr = std::shared_ptr<SelectStatement>;
using Str = std::string;
using StrSet = std::unordered_set<std::string>;
using SV = std::string_view;
using TT = TypeTag;
using Txn = TransactionContext;
using VT = ValueType;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Vec = std::vector<T>;

template <typename T, typename... Ts>
bool OneOf(T v, Ts... xs) {
  return ((v == xs) || ...);
}

const Col* AsCol(const Expr& e) {
  return (e != nullptr && e->Type() == TT::kColumnValue)
             ? &e->AsColumnValue().GetColumnName()
             : nullptr;
}

const BinaryExpression* AsBin(const Expr& e) {
  return (e != nullptr && e->Type() == TT::kBinaryExp)
             ? &e->AsBinaryExpression()
             : nullptr;
}

const BinaryExpression* AsEq(const Expr& e) {
  const auto* b = AsBin(e);
  return (b != nullptr && b->Op() == BO::kEquals) ? b : nullptr;
}

}  // namespace

Value ProjectSubqueryRow(const Row& row, bool as_struct, const Schema* schema) {
  if (row.values_.empty() ||
      (as_struct && row.values_.size() == 1 && row.values_[0].IsNull())) {
    return {};
  }
  if (!as_struct) {
    return row[0];
  }
  Vec<std::pair<Str, Value>> fields;
  fields.reserve(row.Count());
  for (size_t i = 0; i < row.Count(); ++i) {
    Str fn = (schema != nullptr && i < schema->ColumnCount())
                 ? schema->GetColumn(i).Name().name
                 : Str{};
    if (fn.empty() || fn.starts_with("$expr")) {
      fn = "f" + std::to_string(i + 1);
    }
    fields.emplace_back(std::move(fn), row[i]);
  }
  return Value::Struct(std::move(fields));
}

double ElapsedMs(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - begin)
      .count();
}

namespace {

const Str& SrcQual(const Src& s) { return s.alias.empty() ? s.table : s.alias; }
bool IsSignedInt64(const Column& c) {
  return c.Type() == VT::kInt64 && !c.IsUnsigned();
}
bool IsSignedInt64Val(const Value& v) {
  return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned();
}
bool IsPlainSource(const Src& s) {
  return !s.unnest && !s.sample && !s.is_lateral && !s.from_nested_join &&
         s.using_columns.empty();
}
bool IsInnerOrCross(JoinType t) {
  return t == JoinType::kInner || t == JoinType::kCross;
}
bool NoSetOp(const Stmt& s) {
  return s.UnionAll().empty() && s.GetSetOperationTree() == nullptr;
}
bool IsPlainBody(const Stmt& s) {
  return !s.HasLimit() && s.Offset() == 0 && !s.HasDistinctOn() &&
         !s.Qualify() && !s.IsGroupAll() && !HasWindowFunctions(s);
}
bool HasSelectAgg(const Stmt& s) {
  return rg::any_of(s.SelectList(), [](const auto& it) {
    return ContainsAggregate(it.expression);
  });
}

template <typename Fn>
bool AllStmtExprs(const Stmt& s, bool join_cond, bool extra_src, Fn&& fn,
                  bool distinct_on = true) {
  const auto ok = [&](const Expr& e) { return e == nullptr || fn(e); };
  const auto ok_item = [&](const auto& it) { return ok(it.expression); };
  if (!ok(s.WhereClause()) || !ok(s.Having()) || !ok(s.Qualify()) ||
      !rg::all_of(s.SelectList(), ok_item) || !rg::all_of(s.GroupBy(), ok) ||
      (distinct_on && !rg::all_of(s.DistinctOn(), ok)) ||
      !rg::all_of(s.OrderBy(), ok_item)) {
    return false;
  }
  if (!join_cond && !extra_src) {
    return true;
  }
  return rg::all_of(s.Sources(), [&](const Src& src) {
    if (join_cond && !ok(src.join_condition)) {
      return false;
    }
    if (!extra_src) {
      return true;
    }
    if (!ok(src.unnest)) {
      return false;
    }
    if (src.sample &&
        (!ok(src.sample->size) ||
         (src.sample->repeatable_seed && !ok(*src.sample->repeatable_seed)) ||
         !rg::all_of(src.sample->partition_by, ok))) {
      return false;
    }
    if (const auto& vs = src.vector_search;
        vs && (!ok(vs->query) || !ok(vs->top_k) || !ok(vs->ef_search))) {
      return false;
    }
    return true;
  });
}

bool HasClauseSubquery(const Stmt& s) {
  return !AllStmtExprs(
      s, false, false, [](const Expr& e) { return !ContainsQuery(e); }, false);
}

template <typename Fn>
bool ForEachSetOp(const Stmt& s, Fn&& fn,
                  std::unordered_set<const Stmt*>* seen = nullptr) {
  const auto visit = [&](const StmtPtr& op) {
    return op == nullptr ||
           (seen != nullptr && !seen->insert(op.get()).second) || fn(*op);
  };
  if (!rg::all_of(s.UnionAll(), visit)) {
    return false;
  }
  const auto& tree = s.GetSetOperationTree();
  return tree == nullptr || ((tree->first.get() == &s || visit(tree->first)) &&
                             rg::all_of(tree->branches, [&](const StmtPtr& b) {
                               return b.get() == &s || visit(b);
                             }));
}

Schema QualifySrc(const Src& s, const Schema& raw) {
  const Str& q = SrcQual(s);
  return q.empty() ? raw : QualifySchema(raw, q);
}

Opt<Schema> LoadBaseSchema(Txn& ctx, const Src& s) {
  auto t = ctx.GetTable(s.table);
  return t.HasValue() ? Opt<Schema>(QualifySrc(s, t.Value()->GetSchema()))
                      : nullopt;
}

Opt<Schema> ResolveDerivedSchema(const Stmt& d, SV single_alias = {}) {
  Vec<Column> cols;
  cols.reserve(d.SelectList().size());
  for (size_t i = 0; i < d.SelectList().size(); ++i) {
    const NamedExpression& it = d.SelectList()[i];
    const auto* cn = AsCol(it.expression);
    if (it.expression == nullptr || (cn != nullptr && cn->name == "*")) {
      return nullopt;
    }
    Str nm =
        (!single_alias.empty() && d.SelectList().size() == 1 && it.name.empty())
            ? Str(single_alias)
            : ProjectionName(it, i);
    cols.emplace_back(std::move(nm), VT::kNull);
  }
  return Schema("", std::move(cols));
}

Opt<std::pair<size_t, size_t>> ResolveUniqueOwner(const Vec<Schema>& schemas,
                                                  const Col& col) {
  Opt<std::pair<size_t, size_t>> res;
  for (size_t i = 0; i < schemas.size(); ++i) {
    if (const auto slot = LocalColumnOffset(schemas[i], col)) {
      if (res.has_value()) {
        return nullopt;
      }
      res = std::pair{i, *slot};
    }
  }
  return res;
}

bool IsCteRefBySibling(const Stmt& consumer, const Str& name) {
  return rg::any_of(consumer.WithQueries(), [&](const auto& kv) {
    StrSet refs;
    CollectCteBodyOuterRefs(consumer, kv.first, &refs);
    return refs.contains(name);
  });
}

void WalkStatementTableRefs(const Stmt& stmt, const StrSet& shadowed,
                            std::unordered_map<Str, size_t>* counts,
                            StrSet* names) {
  StrSet local = shadowed;
  local.reserve(shadowed.size() + stmt.WithQueries().size());
  for (const auto& [cte_name, _] : stmt.WithQueries()) {
    local.insert(cte_name);
  }
  const auto record = [&](const Str& t) {
    if (t.empty() || local.contains(t)) {
      return;
    }
    if (counts != nullptr) {
      ++(*counts)[t];
    }
    if (names != nullptr) {
      names->insert(t);
    }
  };
  const auto walk_expr = [&](auto& self, const Expr& e) -> void {
    if (e == nullptr) {
      return;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& q = e->AsQueryExpression();
      if (q.Query() != nullptr) {
        WalkStatementTableRefs(*q.Query(), local, counts, names);
      }
      self(self, q.Test());
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  for (const Src& src : stmt.Sources()) {
    if (names != nullptr || (src.query == nullptr && src.unnest == nullptr)) {
      record(src.table);
    }
    if (src.query != nullptr) {
      WalkStatementTableRefs(*src.query, local, counts, names);
    }
    if (src.table.empty() && src.vector_search.has_value()) {
      record(src.vector_search->table);
    }
  }
  AllStmtExprs(stmt, true, true, [&](const Expr& e) {
    walk_expr(walk_expr, e);
    return true;
  });
  ForEachSetOp(stmt, [&](const Stmt& op) {
    WalkStatementTableRefs(op, local, counts, names);
    return true;
  });
  for (const auto& [cte_name, body] : stmt.WithQueries()) {
    if (body == nullptr) {
      continue;
    }
    auto scope = local;
    if (names != nullptr && !stmt.IsRecursiveWith(cte_name) &&
        !shadowed.contains(cte_name)) {
      scope.erase(cte_name);
    }
    WalkStatementTableRefs(*body, scope, counts, names);
  }
}

}  // namespace

void CountStatementTables(const Stmt& statement,
                          std::unordered_map<Str, size_t>* counts) {
  WalkStatementTableRefs(statement, {}, counts, nullptr);
}

namespace {

bool IsSimpleCteBody(const Stmt& b) {
  return IsPlainBody(b) && NoSetOp(b) && b.WithQueries().empty() &&
         !ContainsQuery(b.WhereClause()) &&
         !StatementContainsVolatileFunction(b);
}
Opt<size_t> CountCteConsumerUses(const Stmt& consumer, const Str& name,
                                 bool allow_left) {
  size_t uses = 0;
  for (const Src& s : consumer.Sources()) {
    const bool join_ok =
        allow_left ? !OneOf(s.join_type, JoinType::kFull, JoinType::kRight)
                   : IsInnerOrCross(s.join_type);
    if (s.query || !IsPlainSource(s) || !join_ok ||
        ContainsQuery(s.join_condition) ||
        !consumer.WithQueries().contains(s.table)) {
      return nullopt;
    }
    uses += s.table == name ? 1U : 0U;
  }
  return uses;
}

bool IsUniqueBaseSignedInt64(Txn& ctx, const Vec<Src>& sources, const Col& col,
                             const Stmt& consumer, const Stmt* local_stmt,
                             bool strict) {
  size_t matches = 0;
  bool is_int = false;
  for (const Src& src : sources) {
    const bool bad = src.query != nullptr || src.unnest != nullptr ||
                     consumer.WithQueries().contains(src.table) ||
                     (local_stmt != nullptr &&
                      local_stmt->WithQueries().contains(src.table));
    auto schema = bad ? nullopt : LoadBaseSchema(ctx, src);
    if (!schema) {
      if (strict) {
        return false;
      }
      continue;
    }
    if (const auto off = LocalColumnOffset(*schema, col)) {
      ++matches;
      is_int = IsSignedInt64(schema->GetColumn(*off));
    }
  }
  return matches == 1 && is_int;
}

}  // namespace

StmtPtr PushSingleUseCtePredicates(Txn& context, const Stmt& consumer,
                                   const Str& name) {
  if (!consumer.WhereClause() || consumer.HasDistinctOn() ||
      !NoSetOp(consumer) || consumer.IsRecursiveWith(name) ||
      HasClauseSubquery(consumer)) {
    return nullptr;
  }
  if (CountCteConsumerUses(consumer, name, true) != 1U ||
      IsCteRefBySibling(consumer, name) ||
      rg::any_of(consumer.WithQueries(), [](const auto& kv) {
        return !ResolveDerivedSchema(*kv.second).has_value();
      })) {
    return nullptr;
  }
  const Stmt& body = *consumer.WithQueries().at(name);
  if (body.Having() || !IsSimpleCteBody(body)) {
    return nullptr;
  }
  struct Output {
    size_t source;
    Col name;
    Expr input;
    bool integer;
  };
  Vec<Output> outputs;
  for (size_t s = 0; s < consumer.Sources().size(); ++s) {
    const Src& src = consumer.Sources()[s];
    const Stmt& q = *consumer.WithQueries().at(src.table);
    const Str& qual = SrcQual(src);
    for (size_t i = 0; i < q.SelectList().size(); ++i) {
      const NamedExpression& it = q.SelectList()[i];
      const auto* cn = AsCol(it.expression);
      const bool is_int =
          cn != nullptr && IsUniqueBaseSignedInt64(context, q.Sources(), *cn,
                                                   consumer, &q, false);
      outputs.push_back(
          {s, Col(qual, ProjectionName(it, i)), it.expression, is_int});
    }
  }
  const auto resolve = [&](const Expr& e) -> Opt<size_t> {
    const auto* cn = AsCol(e);
    if (cn == nullptr) {
      return nullopt;
    }
    Opt<size_t> hit;
    for (size_t i = 0; i < outputs.size(); ++i) {
      const Col& c = outputs[i].name;
      if (IdentifierEquals(c.name, cn->name) &&
          (cn->schema.empty() || IdentifierEquals(c.schema, cn->schema))) {
        if (hit) {
          return nullopt;
        }
        hit = i;
      }
    }
    return (hit && outputs[*hit].integer) ? hit : nullopt;
  };
  Vec<Opt<Value>> consts(outputs.size());
  Vec<std::pair<size_t, size_t>> edges;
  const auto gather = [&](const Expr& pred, Opt<size_t> join) {
    for (const Expr& conj : SplitConjuncts(pred)) {
      const auto* bin = AsEq(conj);
      if (bin == nullptr) {
        continue;
      }
      auto l = resolve(bin->Left()), r = resolve(bin->Right());
      if (l && r) {
        if (!join) {
          edges.emplace_back(*l, *r);
          edges.emplace_back(*r, *l);
          continue;
        }
        if (outputs[*l].source == *join) {
          std::swap(l, r);
        }
        if (outputs[*l].source < *join && outputs[*r].source == *join) {
          edges.emplace_back(*l, *r);
          if (consumer.Sources()[*join].join_type == JoinType::kInner) {
            edges.emplace_back(*r, *l);
          }
        }
      } else if (!join && (l || r)) {
        const Expr& lit = l ? bin->Right() : bin->Left();
        if (lit->Type() == TT::kConstantValue &&
            IsSignedInt64Val(lit->AsConstantValue().GetValue())) {
          consts[l ? *l : *r] = lit->AsConstantValue().GetValue();
        }
      }
    }
  };
  gather(consumer.WhereClause(), nullopt);
  for (size_t i = 1; i < consumer.Sources().size(); ++i) {
    gather(consumer.Sources()[i].join_condition, i);
  }
  for (size_t pass = 0; pass < outputs.size(); ++pass) {
    bool chg = false;
    for (const auto& [from, to] : edges) {
      if (consts[from] && !consts[to]) {
        consts[to] = consts[from];
        chg = true;
      }
    }
    if (!chg) {
      break;
    }
  }
  Vec<Schema> body_schemas;
  bool schemas_ok = true;
  for (const Src& src : body.Sources()) {
    auto sc =
        (src.query || src.unnest || consumer.WithQueries().contains(src.table))
            ? nullopt
            : LoadBaseSchema(context, src);
    if (!sc) {
      schemas_ok = false;
      break;
    }
    body_schemas.push_back(std::move(*sc));
  }
  const auto body_col = [&](const Col& c) -> Opt<std::pair<size_t, size_t>> {
    auto o = schemas_ok ? ResolveUniqueOwner(body_schemas, c) : nullopt;
    return (o && IdentifierEquals(
                     body_schemas[o->first].GetColumn(o->second).Name().name,
                     c.name))
               ? o
               : nullopt;
  };
  Exprs preds = SplitConjuncts(body.WhereClause());
  const size_t orig = preds.size();
  const bool grouped = !body.GroupBy().empty();
  const bool ungrouped_agg = !grouped && HasSelectAgg(body);
  for (size_t i = 0; i < outputs.size(); ++i) {
    const Output& o = outputs[i];
    const Opt<Value>& cv = consts[i];
    if (!cv.has_value() || consumer.Sources()[o.source].table != name ||
        ungrouped_agg) {
      continue;
    }
    const Col& rhs = o.input->AsColumnValue().GetColumnName();
    if (grouped && rg::none_of(body.GroupBy(), [&](const Expr& k) {
          const auto* lhs = AsCol(k);
          if (lhs == nullptr) {
            return false;
          }
          if (*lhs == rhs) {
            return true;
          }
          const auto own = body_col(*lhs);
          return own && own == body_col(rhs);
        })) {
      continue;
    }
    preds.push_back(
        BinaryExpressionExp(o.input, BO::kEquals, ConstantValueExp(*cv)));
  }
  if (preds.size() == orig) {
    return nullptr;
  }
  auto res = std::make_shared<Stmt>(body);
  res->SetWhereClause(CombineConjuncts(preds));
  return res;
}

bool ExpressionContainsVolatile(const Expr& e) {
  if (e == nullptr) {
    return false;
  }
  if (e->Type() == TT::kFunctionCallExp &&
      GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
          Volatility::kVolatile) {
    return true;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    return (q.Query() && StatementContainsVolatileFunction(*q.Query())) ||
           ExpressionContainsVolatile(q.Test());
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    return ExpressionContainsVolatile(a.Child()) ||
           ExpressionContainsVolatile(a.HavingCondition()) ||
           ExpressionContainsVolatile(a.SecondaryArg()) ||
           ExpressionContainsVolatile(a.WhereFilter()) ||
           rg::any_of(a.TrailingArgs(), ExpressionContainsVolatile) ||
           rg::any_of(a.InnerOrderBy(),
                      [](const auto& t) {
                        return ExpressionContainsVolatile(t.expression);
                      }) ||
           rg::any_of(a.InnerGroupBy(), ExpressionContainsVolatile);
  }
  return rg::any_of(ExpressionChildren(e), ExpressionContainsVolatile);
}

bool StatementVolatileImpl(const Stmt& s,
                           std::unordered_set<const Stmt*>* visited) {
  return !AllStmtExprs(
             s, true, true,
             [](const Expr& e) { return !ExpressionContainsVolatile(e); }) ||
         rg::any_of(
             s.Sources(),
             [&](const Src& src) {
               return src.sample ||
                      (src.query && StatementVolatileImpl(*src.query, visited));
             }) ||
         rg::any_of(s.WithQueries(),
                    [&](const auto& kv) {
                      return kv.second &&
                             StatementVolatileImpl(*kv.second, visited);
                    }) ||
         !ForEachSetOp(
             s,
             [&](const Stmt& op) {
               return !StatementVolatileImpl(op, visited);
             },
             visited);
}

bool StatementContainsVolatileFunction(const Stmt& statement) {
  std::unordered_set<const Stmt*> visited;
  return StatementVolatileImpl(statement, &visited);
}

bool StatementContainsVolatileFunctionCached(RT* runtime,
                                             const Stmt& statement) {
  if (runtime == nullptr) {
    return StatementContainsVolatileFunction(statement);
  }
  const uint64_t id = statement.RuntimeId();
  auto [it, ins] = runtime->volatile_memo.try_emplace(&statement, id, false);
  if (ins || it->second.first != id) {
    it->second = {id, StatementContainsVolatileFunction(statement)};
  }
  return it->second.second;
}

void CollectStatementTableRefs(const Stmt& statement, const StrSet& shadowed,
                               StrSet* names) {
  WalkStatementTableRefs(statement, shadowed, nullptr, names);
}

void CollectCteBodyOuterRefs(const Stmt& statement, const Str& entry_name,
                             StrSet* names) {
  const auto it = statement.WithQueries().find(entry_name);
  if (it != statement.WithQueries().end() && it->second != nullptr) {
    CollectStatementTableRefs(*it->second, {}, names);
    names->erase(entry_name);
  }
}

Status CteCycleStatus(Vec<Str> names) {
  rg::sort(names);
  Str listed;
  for (const Str& n : names) {
    if (!listed.empty()) {
      listed += ", ";
    }
    listed += n;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "cyclic CTE reference among " + listed +
                         "; mutual references have no dependency order");
}

Status ValidateCteDependencies(const Stmt& statement) {
  StrSet pending;
  for (const auto& [name, _] : statement.WithQueries()) {
    pending.insert(name);
  }
  while (!pending.empty()) {
    const size_t erased = std::erase_if(pending, [&](const Str& name) {
      StrSet refs;
      CollectCteBodyOuterRefs(statement, name, &refs);
      return rg::none_of(refs,
                         [&](const Str& t) { return pending.contains(t); });
    });
    if (erased == 0) {
      return CteCycleStatus({pending.begin(), pending.end()});
    }
  }
  return Status::kSuccess;
}

bool ContainsQuery(const Expression& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ContainsQuery);
}

}  // namespace tinylamb::relational_detail
