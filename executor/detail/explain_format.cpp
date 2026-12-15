/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/explain_format.hpp"

#include <algorithm>
#include <array>
#include <iomanip>
#include <map>
#include <sstream>
#include <tuple>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/set_operation.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/query_memory.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/query_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "index/index.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::relational_detail {

std::string IndentLines(std::string_view text, int spaces) {
  std::string out;
  const auto n = static_cast<size_t>(spaces);
  for (size_t i = 0; i < text.size();) {
    const size_t nl = text.find('\n', i);
    out.append(n, ' ');
    if (nl == std::string_view::npos) {
      return out.append(text.substr(i));
    }
    out.append(text.substr(i, nl - i + 1));
    i = nl + 1;
  }
  return out;
}

std::string FormatBytes(size_t bytes) {
  std::ostringstream out;
  constexpr std::array<std::pair<size_t, const char*>, 3> kUnits = {
      {{size_t{1} << 30, "GiB"}, {size_t{1} << 20, "MiB"}, {1024, "KiB"}}};
  for (auto [unit, label] : kUnits) {
    if (bytes >= unit) {
      out << std::fixed << std::setprecision(1)
          << (static_cast<double>(bytes) / static_cast<double>(unit)) << label;
      return out.str();
    }
  }
  return std::to_string(bytes) + "B";
}

namespace {

using TT = TypeTag;
using Op = BinaryOperation;
using AT = AggregationType;
using JT = JoinType;
using SOK = SetOperationKind;
using Expr = Expression;
using Stmt = SelectStatement;
using Src = SelectSource;

template <typename R, typename P>
bool Any(const R& r, P&& p) {
  return std::ranges::any_of(r, p);
}
template <typename R, typename P>
bool All(const R& r, P&& p) {
  return std::ranges::all_of(r, p);
}
const BinaryExpression* AsBin(const Expr& e) {
  return e != nullptr && e->Type() == TT::kBinaryExp ? &e->AsBinaryExpression()
                                                     : nullptr;
}
const BinaryExpression* AsBin(const Expr& e, Op op) {
  const auto* b = AsBin(e);
  return b != nullptr && b->Op() == op ? b : nullptr;
}
const ColumnName* AsCol(const Expr& e) {
  return e != nullptr && e->Type() == TT::kColumnValue
             ? &e->AsColumnValue().GetColumnName()
             : nullptr;
}
const Value* AsConst(const Expr& e) {
  return e != nullptr && e->Type() == TT::kConstantValue
             ? &e->AsConstantValue().GetValue()
             : nullptr;
}
const QueryExpression* AsQuery(const Expr& e) {
  return e != nullptr && e->Type() == TT::kQueryExp ? &e->AsQueryExpression()
                                                    : nullptr;
}
const WindowFunctionCallExpression* AsWin(const Expr& e) {
  return e != nullptr && e->Type() == TT::kWindowFunctionExp
             ? dynamic_cast<const WindowFunctionCallExpression*>(e.get())
             : nullptr;
}
std::optional<int64_t> AsInt64(const Expr& e) {
  const Value* v = AsConst(e);
  return v != nullptr && v->type == ValueType::kInt64
             ? std::optional{v->value.int_value}
             : std::nullopt;
}
std::string StripParens(std::string s) {
  return s.size() >= 2 && s.front() == '(' && s.back() == ')'
             ? s.substr(1, s.size() - 2)
             : s;
}
std::string CleanPred(const Expr& e) {
  return e != nullptr ? StripParens(e->ToString()) : std::string();
}
const std::string& QualOf(const Src& s) {
  return s.alias.empty() ? s.table : s.alias;
}
Schema MaybeQualify(const Schema& s, const std::string& q) {
  return q.empty() ? s : QualifySchema(s, q);
}
const Src* SingleSrc(const Stmt& st) {
  return st.Sources().size() == 1 ? st.Sources().data() : nullptr;
}
const Src* SingleBase(const Stmt& st) {
  const auto* s = SingleSrc(st);
  return s != nullptr && !s->query && !s->unnest && !s->table.empty() ? s
                                                                      : nullptr;
}
const ColumnName* FindOutCol(const Stmt& st, std::string_view name) {
  for (const auto& it : st.SelectList()) {
    const auto* c = AsCol(it.expression);
    if (c != nullptr && (it.name.empty() ? c->name : it.name) == name) {
      return c;
    }
  }
  return nullptr;
}
std::optional<std::pair<ColumnName, ColumnName>> AsEqCols(const Expr& e) {
  const auto* b = AsBin(e, Op::kEquals);
  const auto* l = b != nullptr ? AsCol(b->Left()) : nullptr;
  const auto* r = b != nullptr ? AsCol(b->Right()) : nullptr;
  return l != nullptr && r != nullptr ? std::optional{std::pair{*l, *r}}
                                      : std::nullopt;
}
template <typename Fn>
void ForEachExpr(const Expr& e, Fn&& fn) {
  if (!e) {
    return;
  }
  fn(e);
  for (const Expr& c : ExpressionChildren(e)) {
    ForEachExpr(c, fn);
  }
}
template <typename Fn>
void ForEachStmtExpr(const Stmt& st, bool with_wq, Fn&& fn) {
  for (const auto& i : st.SelectList()) {
    fn(i.expression);
  }
  if (with_wq) {
    fn(st.WhereClause());
  }
  fn(st.Having());
  if (with_wq) {
    fn(st.Qualify());
  }
  for (const auto& t : st.OrderBy()) {
    fn(t.expression);
  }
}
template <typename P>
bool AllSelectAggs(const Stmt& st, P&& pred) {
  return All(st.SelectList(), [&](const auto& it) {
    bool ok = true;
    if (it.expression && ContainsAggregate(it.expression)) {
      ForEachExpr(it.expression, [&](const Expr& e) {
        ok = ok && (e->Type() != TT::kAggregateExp ||
                    pred(e->AsAggregateExpression()));
      });
    }
    return ok;
  });
}
bool ExprEq(const Expr& a, const Expr& b) {
  return a && b && a->ToString() == b->ToString();
}
template <typename R, typename Fn>
std::string JoinStr(const R& items, std::string_view sep, Fn&& fn) {
  std::ostringstream os;
  bool first = true;
  for (const auto& item : items) {
    if (!first) {
      os << sep;
    }
    fn(os, item);
    first = false;
  }
  return os.str();
}
struct PlanOut {
  std::ostream& out;
  std::string pad;
  template <typename... A>
  void Line(const A&... a) {
    out << pad;
    (out << ... << a) << '\n';
  }
  template <typename... A>
  void LineIf(bool cond, const A&... a) {
    if (cond) {
      Line(a...);
    }
  }
};

void EmitQueryMemoryLine(PlanOut& p) {
  const char* env = platform::GetEnv("TINYLAMB_EXEC_ENGINE");
  const bool pipe =
      env == nullptr || env[0] == '\0' || std::string_view(env) != "legacy";
  const auto& proc = ProcessMemoryBudget::Global();
  const auto& leg = QueryMemoryBudget::Global();
  const bool unlim = pipe ? proc.Unlimited() : leg.Unlimited();
  const size_t lim = pipe ? proc.Limit() : leg.Limit();
  const size_t soft = pipe ? proc.SoftLimit() : (lim / 5 * 4);
  p.Line(
      "QueryMemory limit=",
      unlim ? std::string("unlimited")
            : FormatBytes(lim) + " soft=" + FormatBytes(soft),
      pipe ? " (process; per-query grants are smaller)" : " (legacy global)");
}

std::string TopnWork(const SelectStatement& st) {
  const std::string off =
      st.Offset() != 0 ? " offset=" + std::to_string(st.Offset()) : "";
  return off + (st.WithTies() ? " with_ties(full_sort)"
                              : " heap=" + std::to_string(SaturatingAdd(
                                               st.Offset(), st.Limit())));
}

struct PlanNode {
  Schema schema;
  size_t rows{0};
  bool rows_known{false};
  std::string text;
};
std::string FmtRows(const PlanNode& n) {
  return n.rows_known ? std::to_string(n.rows) : "unknown";
}

PlanNode MakeScanNode(TransactionContext& ctx, const SelectSource& src) {
  PlanNode n;
  const std::string& q = QualOf(src);
  if (src.query) {
    n.text = "SubqueryScan AS " + q + " rows~unknown";
    std::vector<Column> cols;
    cols.reserve(src.query->SelectList().size());
    for (size_t i = 0; i < src.query->SelectList().size(); ++i) {
      cols.emplace_back(ProjectionName(src.query->SelectList()[i], i),
                        ValueType::kNull);
    }
    n.schema = MaybeQualify(Schema("", std::move(cols)), q);
    return n;
  }
  auto tbl = ctx.GetTable(src.table);
  if (!tbl.HasValue()) {
    n.text = "CteOrMissingScan " + src.table + " rows~unknown";
    return n;
  }
  n.schema = MaybeQualify(tbl.Value()->GetSchema(), q);
  if (auto st = ctx.GetStats(src.table); st.HasValue()) {
    n.rows = st.Value()->Rows();
    n.rows_known = n.rows > 0;
  }
  n.text =
      "SeqScan " + src.table +
      (!src.alias.empty() && src.alias != src.table ? " AS " + src.alias : "") +
      " rows~" + FmtRows(n);
  return n;
}

PlanNode MakeJoinNode(const PlanNode& l, const PlanNode& r,
                      const std::vector<Expr>& preds, std::string_view kind) {
  const auto keys = EqualityKeys(l.schema, r.schema, preds);
  const bool known = l.rows_known && r.rows_known;
  const size_t bytes = r.rows * kHashJoinRowBytesEstimate;
  PlanNode out{
      .schema = l.schema + r.schema,
      .rows = known ? (keys.empty() ? SaturatingMul(l.rows, r.rows)
                                    : std::min(l.rows, r.rows))
                    : 0,
      .rows_known = known,
      .text = {},
  };
  std::ostringstream h;
  const std::string kstr = kind.empty() ? "" : " type=" + std::string(kind);
  if (keys.empty()) {
    h << "NestedLoopJoin" << kstr;
  } else {
    const bool hyb = r.rows_known ? PreferHybridHashJoin(bytes)
                                  : !QueryMemoryBudget::Global().Unlimited();
    h << (hyb ? "HybridHashJoin" : "HashJoin");
    if (!hyb) {
      h << (Any(keys, [](const auto& k) { return k.null_safe; })
                ? " null_safe=true"
                : "");
      h << (keys.size() != 1 ? " keys=" + std::to_string(keys.size()) : "");
    }
    h << kstr << " build~" << FmtRows(r)
      << (r.rows_known ? " (~" + FormatBytes(bytes) + ")" : "");
  }
  h << " rows~" << FmtRows(out);
  bool first = true;
  for (const Expr& p : ResidualJoinPredicates(l.schema, r.schema, preds)) {
    if (p) {
      h << (first ? " residual: " : ", ") << CleanPred(p);
      first = false;
    }
  }
  out.text =
      h.str() + "\n" + IndentLines(l.text, 2) + "\n" + IndentLines(r.text, 2);
  return out;
}

bool IsTrivialDerived(const Stmt& in) {
  return SingleBase(in) != nullptr && !in.WhereClause() && !in.Having() &&
         !in.Qualify() && in.GroupBy().empty() && in.OrderBy().empty() &&
         in.UnionAll().empty() && !in.Distinct() && !in.HasLimit() &&
         in.Offset() == 0 && !in.SelectList().empty() &&
         All(in.SelectList(), [](const auto& it) {
           const auto* c = AsCol(it.expression);
           return c != nullptr && c->name != "*" &&
                  (it.name.empty() || it.name == c->name);
         });
}

bool CanPushToDerived(const Expr& pred, const Stmt& in,
                      std::string_view alias) {
  if (!pred || pred->Type() == TT::kQueryExp) {
    return false;
  }
  const auto touched = pred->TouchedColumns();
  return !touched.empty() && All(touched, [&](const ColumnName& c) {
    return c.name != "*" && (c.schema.empty() || c.schema == alias) &&
           FindOutCol(in, c.name) != nullptr;
  });
}

bool AffineOnCol(const Expr& e, std::string_view name, int64_t* mult) {
  if (const auto* c = AsCol(e)) {
    return c->name == name;
  }
  const auto* b = AsBin(e);
  const auto rhs = b != nullptr ? AsInt64(b->Right()) : std::nullopt;
  return rhs && AffineOnCol(b->Left(), name, mult) &&
         (b->Op() == Op::kMultiply
              ? !__builtin_mul_overflow(*mult, *rhs, mult)
              : (b->Op() == Op::kAdd || b->Op() == Op::kSubtract));
}

bool CanStreamIndexOrder(TransactionContext& ctx, const Stmt& st) {
  const auto* s = SingleSrc(st);
  if (s == nullptr || st.OrderBy().empty() || s->query || s->unnest) {
    return false;
  }
  auto tbl = ctx.GetTable(s->table);
  if (!tbl.HasValue() || tbl.Value()->IndexCount() == 0 ||
      tbl.Value()->GetIndex(0).sc_.key_.size() != 1) {
    return false;
  }
  const auto& key = tbl.Value()
                        ->GetSchema()
                        .GetColumn(tbl.Value()->GetIndex(0).sc_.key_[0])
                        .Name()
                        .name;
  return All(st.OrderBy(), [&](const auto& term) {
    Expr ord = term.expression;
    if (const auto* c = AsCol(ord)) {
      if (auto it = std::ranges::find_if(
              st.SelectList(),
              [&](const auto& x) { return x.name == c->name; });
          it != st.SelectList().end()) {
        ord = it->expression;
      }
    }
    int64_t m = 1;
    return AffineOnCol(ord, key, &m) && m != 0;
  });
}

bool TryEmitAffineGe(const Expr& lhs, const Expr& rhs, PlanOut& p) {
  const auto* af = AsBin(lhs, Op::kMultiply);
  const auto* col = af != nullptr ? AsCol(af->Left()) : nullptr;
  const auto m = af != nullptr ? AsInt64(af->Right()) : std::nullopt;
  const auto t = AsInt64(rhs);
  const bool ok = col != nullptr && m && t && *m > 0 && *t % *m == 0;
  if (ok) {
    p.Line("Filter ", col->name, " >= ", *t / *m, " below Project");
  }
  return ok;
}

void EmitAffineFilters(const Stmt& st, PlanOut& p) {
  const auto conjs = SplitConjuncts(st.WhereClause());
  if (const auto* s = SingleSrc(st); s != nullptr && s->query) {
    for (const Expr& c : conjs) {
      const auto* b = AsBin(c, Op::kGreaterThanEquals);
      const auto* col = b != nullptr && AsConst(b->Right()) != nullptr
                            ? AsCol(b->Left())
                            : nullptr;
      if (col != nullptr) {
        Any(s->query->SelectList(), [&](const auto& it) {
          return it.name == col->name &&
                 TryEmitAffineGe(it.expression, b->Right(), p);
        });
        break;
      }
    }
  }
  Any(conjs, [&](const Expr& c) {
    const auto* b = AsBin(c, Op::kGreaterThanEquals);
    return b != nullptr && TryEmitAffineGe(b->Left(), b->Right(), p);
  });
}

bool IsProvenEmpty(TransactionContext& ctx, const Stmt& st,
                   const CteMap& ctes) {
  const Expr& w = st.WhereClause();
  const Value* wc = AsConst(w);
  if ((st.HasLimit() && st.Limit() == 0) ||
      (wc != nullptr && (wc->IsNull() || !wc->Truthy()))) {
    return true;
  }
  if (!st.UnionAll().empty()) {
    Stmt head = st;
    head.ClearUnionAll();
    return IsProvenEmpty(ctx, head, ctes) &&
           All(st.UnionAll(), [&](const auto& pt) {
             return pt && IsProvenEmpty(ctx, *pt, ctes);
           });
  }
  const auto* s = w ? SingleBase(st) : nullptr;
  if (s == nullptr) {
    return false;
  }
  auto tbl = ctx.GetTable(s->table);
  auto stats = ctx.GetStats(s->table);
  if (!tbl.HasValue() || !stats.HasValue() || stats.Value()->Rows() == 0) {
    return false;
  }
  const Schema qs = MaybeQualify(tbl.Value()->GetSchema(), s->alias);
  return Any(SplitConjuncts(w), [&](const Expr& c) {
    return !ContainsQuery(c) && !c->TouchedColumns().empty() &&
           stats.Value()->EstimateSelectivity(qs, c) == 0.0;
  });
}

std::optional<std::string> CorrelationKey(const Stmt& in) {
  std::unordered_set<std::string> locs;
  for (const auto& s : in.Sources()) {
    locs.insert(s.table);
    locs.insert(QualOf(s));
  }
  for (const Expr& c : SplitConjuncts(in.WhereClause())) {
    if (const auto eq = AsEqCols(c)) {
      const bool li =
          !eq->first.schema.empty() && locs.contains(eq->first.schema);
      const bool ri =
          !eq->second.schema.empty() && locs.contains(eq->second.schema);
      const ColumnName& o = li ? eq->second : eq->first;
      if (li != ri && !o.schema.empty()) {
        return o.schema + "." + o.name;
      }
    }
  }
  return std::nullopt;
}

std::optional<size_t> EstDistinctCorr(TransactionContext& ctx, const Stmt& out,
                                      std::string_view key) {
  const size_t sep = key.find('.');
  if (sep == std::string_view::npos || sep == 0 || sep + 1 >= key.size()) {
    return std::nullopt;
  }
  const std::string q(key.substr(0, sep)), col(key.substr(sep + 1));
  for (const auto& s : out.Sources()) {
    if (QualOf(s) == q && !s.table.empty() && !s.query && !s.unnest) {
      auto st = ctx.GetStats(s.table);
      auto tbl = ctx.GetTable(s.table);
      if (!st.HasValue() || !tbl.HasValue()) {
        return std::nullopt;
      }
      const auto off = LocalColumnOffset(
          QualifySchema(tbl.Value()->GetSchema(), q), ColumnName(q, col));
      const size_t d = off && *off < st.Value()->Columns()
                           ? st.Value()->Column(*off).Distinct()
                           : 0;
      return d != 0 ? std::optional{d} : std::nullopt;
    }
  }
  return std::nullopt;
}

std::optional<std::pair<Expr, bool>> ExtractQualifyTopN(const Expr& q) {
  const auto* b = AsBin(q);
  if (b == nullptr) {
    return std::nullopt;
  }
  const Op op = b->Op();
  auto chk = [&](const Expr& we, const Expr& lim, Op le,
                 Op lt) -> std::optional<std::pair<Expr, bool>> {
    const auto* wf = (op == le || op == lt) ? AsWin(we) : nullptr;
    return wf != nullptr && wf->function == "ROW_NUMBER"
               ? std::optional{std::pair{lim, op == lt}}
               : std::nullopt;
  };
  auto r = chk(b->Left(), b->Right(), Op::kLessThanEquals, Op::kLessThan);
  return r ? r
           : chk(b->Right(), b->Left(), Op::kGreaterThanEquals,
                 Op::kGreaterThan);
}

bool RefsCte(const std::shared_ptr<Stmt>& s, std::string_view name) {
  return s && (Any(s->Sources(),
                   [&](const auto& x) {
                     return x.table == name || x.alias == name;
                   }) ||
               Any(s->UnionAll(),
                   [&](const auto& pt) { return RefsCte(pt, name); }));
}

void EmitSingleUseCteFilters(const Stmt& st, const Stmt& cte, PlanOut& p) {
  if (cte.Sources().size() <= 1 || !st.WhereClause()) {
    return;
  }
  std::vector<std::pair<ColumnName, ColumnName>> edges;
  std::unordered_map<std::string, std::string> a2t;
  for (const auto& s : cte.Sources()) {
    if (!s.table.empty()) {
      a2t[QualOf(s)] = s.table;
    }
    if (auto eq = AsEqCols(s.join_condition)) {
      edges.push_back(std::move(*eq));
    }
  }
  auto ceq = [](const ColumnName& a, const ColumnName& b) {
    return IdentifierEquals(a.name, b.name) &&
           (a.schema.empty() || b.schema.empty() ||
            IdentifierEquals(a.schema, b.schema));
  };
  std::unordered_set<std::string> emitted;
  for (const Expr& conj : SplitConjuncts(st.WhereClause())) {
    const auto* b = AsBin(conj, Op::kEquals);
    const auto* lc = b != nullptr ? AsCol(b->Left()) : nullptr;
    const Value* rv = b != nullptr ? AsConst(b->Right()) : nullptr;
    const ColumnName* base =
        lc != nullptr && rv != nullptr ? FindOutCol(cte, lc->name) : nullptr;
    if (base == nullptr) {
      continue;
    }
    auto add = [&](ColumnName c) {
      if (auto it = a2t.find(c.schema); it != a2t.end()) {
        c.schema = it->second;
      }
      const std::string t = "Filter " + CleanPred(BinaryExpressionExp(
                                            ColumnValueExp(c), Op::kEquals,
                                            ConstantValueExp(*rv)));
      p.LineIf(emitted.insert(t).second, t);
    };
    add(*base);
    for (const auto& [l, r] : edges) {
      if (ceq(l, *base) || ceq(r, *base)) {
        add(ceq(l, *base) ? r : l);
      }
    }
  }
}

void EmitSourcesAndJoins(TransactionContext& ctx, const Stmt& st, int indent,
                         PlanOut& p) {
  if (st.Sources().empty()) {
    p.Line("Result rows~1");
    return;
  }
  const auto& srcs = st.Sources();
  std::vector<PlanNode> nodes;
  nodes.reserve(srcs.size());
  for (const Src& src : srcs) {
    Src eff = src.query && IsTrivialDerived(*src.query)
                  ? src.query->Sources()[0]
                  : src;
    eff.alias = src.alias.empty() ? eff.alias : src.alias;
    eff.join_type = src.join_type;
    eff.join_condition = src.join_condition;
    nodes.push_back(MakeScanNode(ctx, eff));
    if (src.query && !src.query->UnionAll().empty()) {
      const Stmt& uq = *src.query;
      if (st.Limit() > 0 && (!st.OrderBy().empty() || !st.UnionDistinct())) {
        p.Line(!st.OrderBy().empty()
                   ? std::string("MergeAppend")
                   : "Limit count=" + std::to_string(st.Limit()) +
                         " under Append" + (st.WithTies() ? " with_ties" : ""));
      }
      const std::string da = src.alias.empty() ? "u" : src.alias;
      for (const Expr& c : SplitConjuncts(st.WhereClause())) {
        p.LineIf(CanPushToDerived(c, uq, da), "PredicatePushdown ",
                 CleanPred(c), " branches=", uq.UnionAll().size() + 1);
      }
    }
  }
  const bool ordered =
      std::any_of(srcs.begin() + 1, srcs.end(), [](const Src& s) {
        return s.join_type == JT::kLeft || s.join_type == JT::kRight ||
               s.join_type == JT::kFull || !s.using_columns.empty();
      });
  PlanNode plan;
  if (ordered || nodes.size() == 1) {
    plan = std::move(nodes.front());
    constexpr std::array<std::pair<JT, const char*>, 4> kKinds = {
        {{JT::kInner, "inner"},
         {JT::kLeft, "left"},
         {JT::kRight, "right"},
         {JT::kFull, "full"}}};
    for (size_t i = 1; i < nodes.size(); ++i) {
      const auto* const it = std::ranges::find_if(
          kKinds, [&](auto kv) { return kv.first == srcs[i].join_type; });
      plan =
          MakeJoinNode(plan, nodes[i], SplitConjuncts(srcs[i].join_condition),
                       it == kKinds.end() ? "cross" : it->second);
    }
  } else {
    std::vector<Expr> all = SplitConjuncts(st.WhereClause());
    for (size_t i = 1; i < srcs.size(); ++i) {
      if (srcs[i].join_condition != nullptr) {
        all.push_back(srcs[i].join_condition);
      }
    }
    std::vector<Relation> rels(nodes.size());
    size_t first = 0;
    for (size_t i = 0; i < nodes.size(); ++i) {
      rels[i].schema = nodes[i].schema;
      first = nodes[i].rows < nodes[first].rows ? i : first;
    }
    const auto preds =
        AnalyzePredicates(all.empty() ? Expr() : CombineConjuncts(all), rels);
    plan = std::move(nodes[first]);
    std::vector<bool> used(nodes.size(), false);
    used[first] = true;
    auto app_for = [&](size_t cand) {
      std::vector<Expr> app;
      for (const auto& pr : preds) {
        if (pr.resolved && !pr.contains_query && pr.sources.size() >= 2 &&
            pr.sources.contains(cand) &&
            All(pr.sources, [&](size_t s) { return used[s] || s == cand; })) {
          app.push_back(pr.expression);
        }
      }
      return app;
    };
    for (size_t step = 1; step < nodes.size(); ++step) {
      size_t next = nodes.size();
      auto best = std::tuple(true, std::numeric_limits<size_t>::max(),
                             std::numeric_limits<size_t>::max());
      for (size_t c = 0; c < nodes.size(); ++c) {
        if (used[c]) {
          continue;
        }
        const auto app = app_for(c);
        const size_t est =
            !EqualityKeys(plan.schema, nodes[c].schema, app).empty()
                ? std::min(plan.rows, nodes[c].rows)
                : SaturatingMul(plan.rows, nodes[c].rows);
        // Break ties toward the later source index (matching the prior
        // reverse-insertion iteration order of the remaining set).
        if (const auto k = std::tuple(app.empty(), est, nodes[c].rows);
            next == nodes.size() || k <= best) {
          next = c;
          best = k;
        }
      }
      plan = MakeJoinNode(plan, nodes[next], app_for(next), "inner");
      used[next] = true;
    }
  }
  p.LineIf(nodes.size() > 1, "HeuristicJoinOrder=",
           ordered ? "syntactic (outer/using joins present)"
                   : "greedy_table_rows (equality=hash|hybrid, "
                     "fallback=nested_loop)");
  p.out << IndentLines(plan.text, indent) << '\n';
  if (const auto* s = SingleSrc(st); s != nullptr && s->query) {
    const auto& d = *s->query;
    p.LineIf(d.HasLimit() && d.Limit() > 0 && d.Offset() == 0 &&
                 !st.SelectList().empty(),
             "Limit count=", d.Limit(), " below Project",
             d.WithTies() ? " with_ties" : "");
  } else if (const auto* bs = SingleBase(st); bs != nullptr) {
    if (auto tbl = ctx.GetTable(bs->table); tbl.HasValue()) {
      const Schema& ts = tbl.Value()->GetSchema();
      const auto req = RequiredColumns(st, MaybeQualify(ts, QualOf(*bs)));
      p.LineIf(!req.empty() && req.size() < ts.ColumnCount(), "ScanColumns ",
               JoinStr(req, ",", [&](std::ostream& os, size_t c) {
                 os << ts.GetColumn(c).Name().name;
               }));
    }
  }
}

void EmitWindows(const Stmt& st,
                 const std::vector<const WindowFunctionCallExpression*>& wfs,
                 PlanOut& p) {
  using Layout = std::pair<std::vector<std::string>,
                           std::vector<std::pair<std::string, bool>>>;
  std::vector<Layout> layouts;
  layouts.reserve(wfs.size());
  for (const auto* wf : wfs) {
    Layout k;
    for (const auto& e : wf->partition_by) {
      k.first.push_back(e != nullptr ? e->ToString() : "");
    }
    for (const auto& t : wf->order_by) {
      k.second.emplace_back(
          t.expression != nullptr ? t.expression->ToString() : "", t.ascending);
    }
    layouts.push_back(std::move(k));
  }
  auto uniq = layouts;
  std::ranges::sort(uniq);
  const size_t sorts =
      static_cast<size_t>(std::ranges::unique(uniq).begin() - uniq.begin());
  p.LineIf(sorts > 1, "WindowGroup sorts=", sorts);
  bool peer = false;
  for (size_t i = 0; i < wfs.size() && !peer; ++i) {
    for (size_t j = i + 1; j < wfs.size(); ++j) {
      const auto &fi = wfs[i]->function, &fj = wfs[j]->function;
      peer = peer || (layouts[i] == layouts[j] && fi != fj &&
                      (fi == "RANK" || fi == "DENSE_RANK") &&
                      (fj == "RANK" || fj == "DENSE_RANK"));
    }
  }
  p.LineIf(peer, "WindowPeerGroups shared=true");
  const auto pt = ExtractQualifyTopN(st.Qualify());
  if (pt) {
    const auto v = AsInt64(pt->first);
    p.Line("PartitionTopN limit=",
           v && *v >= 0 ? (pt->second ? std::max<int64_t>(0, *v - 1) : *v) : 0);
  }
  size_t lags = 0, leads = 0, slide = 0;
  bool run_pfx = false, bounded = false;
  for (const auto* wf : wfs) {
    lags += wf->function == "LAG" ? 1U : 0U;
    leads += wf->function == "LEAD" ? 1U : 0U;
    if (wf->has_frame &&
        wf->frame_end.type == WindowFrameBoundType::kCurrentRow) {
      run_pfx = run_pfx || wf->frame_start.type ==
                               WindowFrameBoundType::kUnboundedPreceding;
      if (wf->frame_start.type == WindowFrameBoundType::kOffsetPreceding &&
          wf->frame_unit == WindowFrameUnit::kRows) {
        bounded = true;
        const auto ov = AsInt64(wf->frame_start.offset);
        slide = ov && *ov >= 0 ? static_cast<size_t>(*ov) : slide;
      }
    }
  }
  p.LineIf(lags > 0, "WindowOffset lag=", lags);
  p.LineIf(leads > 0, "WindowOffset lead=", leads);
  const auto* w0 = wfs[0];
  if (!w0->partition_by.empty() &&
      w0->partition_by.size() < st.OrderBy().size()) {
    bool inc = true;
    for (size_t i = 0; i < w0->partition_by.size(); ++i) {
      inc = inc && ExprEq(w0->partition_by[i], st.OrderBy()[i].expression);
    }
    p.LineIf(inc, "IncrementalSort presorted=",
             inc ? w0->partition_by[0]->ToString() : "");
  }
  if (run_pfx || bounded) {
    p.Line(run_pfx ? std::string("WindowFrame running_prefix")
                   : "WindowFrame sliding rows=" + std::to_string(slide + 1));
  }
  for (size_t i = 0; i < wfs.size(); ++i) {
    std::string fused;
    size_t cnt = 0;
    bool diff = false;
    for (size_t k = 0; k < wfs.size(); ++k) {
      if (layouts[k] == layouts[i]) {
        if (!fused.empty()) {
          fused += ',';
        }
        fused += wfs[k]->function;
        ++cnt;
        diff = diff || wfs[k]->function != wfs[i]->function;
      }
    }
    if (diff && cnt >= 2) {
      p.Line("WindowAggregate fused=", fused);
      break;
    }
  }
  p.LineIf(!pt, "Window functions=", wfs.size(), " sorts=", sorts);
  bool reuse = st.Limit() > 0 && !w0->order_by.empty() &&
               w0->order_by.size() == st.OrderBy().size();
  for (size_t i = 0; i < w0->order_by.size() && reuse; ++i) {
    reuse = ExprEq(w0->order_by[i].expression, st.OrderBy()[i].expression) &&
            w0->order_by[i].ascending == st.OrderBy()[i].ascending;
  }
  p.LineIf(reuse, "TopN limit=", st.Limit(), TopnWork(st),
           " reuses_window_order=true");
}

bool EmitAggregates(TransactionContext& ctx, const Stmt& st, PlanOut& p) {
  const bool has_gb = !st.GroupBy().empty(), has_hav = st.Having() != nullptr;
  auto has_agg = [](const Expr& e) {
    return e != nullptr && ContainsAggregate(e);
  };
  bool has_aggs = false;
  ForEachStmtExpr(st, false,
                  [&](const Expr& e) { has_aggs = has_aggs || has_agg(e); });
  if (!has_gb && !has_hav && !has_aggs) {
    return false;
  }
  bool pk_elim = false;
  const auto* s0 = SingleSrc(st);
  if (has_gb && !has_hav && s0 != nullptr && !s0->query && !s0->table.empty() &&
      AllSelectAggs(st, [](const auto& a) {
        const AT t = a.GetType();
        return t == AT::kMin || t == AT::kMax || t == AT::kAnyValue;
      })) {
    if (auto tbl = ctx.GetTable(s0->table); tbl.HasValue() && tbl.Value()) {
      const Schema& ts = tbl.Value()->GetSchema();
      std::unordered_set<std::string> pk;
      for (size_t i = 0; i < ts.ColumnCount(); ++i) {
        if (ts.GetColumn(i).GetConstraint().ctype == Constraint::kPrimaryKey) {
          pk.insert(ts.GetColumn(i).Name().name);
        }
      }
      pk_elim = !pk.empty() && All(st.GroupBy(), [&](const Expr& k) {
        const auto* cn = AsCol(k);
        return cn != nullptr && pk.contains(cn->name) &&
               (cn->schema.empty() || cn->schema == s0->table ||
                cn->schema == s0->alias);
      });
    }
  }
  if (s0 != nullptr && s0->query && s0->query->WhereClause()) {
    for (const Expr& c : SplitConjuncts(s0->query->WhereClause())) {
      p.LineIf(c != nullptr, "Filter ", CleanPred(c), " below Aggregate");
    }
  }
  const auto& srcs = st.Sources();
  if (srcs.size() > 1 &&
      std::all_of(srcs.begin() + 1, srcs.end(), [](const Src& s) {
        return s.join_type == JT::kInner || s.join_type == JT::kCross;
      })) {
    p.Line("Aggregate below Join");
    std::unordered_map<std::string, std::string> r2t;
    for (const auto& s : srcs) {
      if (!s.table.empty()) {
        r2t[QualOf(s)] = r2t[s.table] = s.table;
      }
    }
    std::string shared;
    bool single = true;
    for (const auto& it : st.SelectList()) {
      if (single && has_agg(it.expression)) {
        for (const ColumnName& c : it.expression->TouchedColumns()) {
          const auto f = r2t.find(c.schema);
          single = single && f != r2t.end() &&
                   (shared.empty() || shared == f->second);
          if (single) {
            shared = f->second;
          }
        }
      }
    }
    p.LineIf(single && !shared.empty(), "Aggregate input=", shared);
  }
  if (pk_elim) {
    return false;
  }
  bool stream = has_gb && st.OrderBy().size() == st.GroupBy().size();
  for (size_t i = 0; i < st.OrderBy().size() && stream; ++i) {
    stream = ExprEq(st.OrderBy()[i].expression, st.GroupBy()[i]);
  }
  if (!has_gb) {
    std::vector<std::string> aggs;
    std::unordered_set<std::string> seen;
    ForEachStmtExpr(st, false, [&](const Expr& e) {
      ForEachExpr(e, [&](const Expr& n) {
        if (n->Type() == TT::kAggregateExp) {
          std::string s = n->AsAggregateExpression().ToString();
          if (seen.insert(s).second) {
            aggs.push_back(std::move(s));
          }
        }
      });
    });
    p.Line("Aggregate",
           aggs.empty()
               ? ""
               : " expressions=" +
                     JoinStr(aggs, ",",
                             [](std::ostream& os, const auto& s) { os << s; }),
           " strategy=scalar");
  } else {
    if (All(st.GroupBy(),
            [](const Expr& k) { return AsConst(k) != nullptr; })) {
      p.Line("Aggregate strategy=scalar");
    } else {
      p.Line(stream ? "StreamAggregate" : "HashAggregate", " group_keys=",
             JoinStr(st.GroupBy(), ",", [](std::ostream& os, const Expr& k) {
               os << k->ToString();
             }));
    }
    const bool two_phase =
        !has_hav && has_aggs && AllSelectAggs(st, [](const auto& a) {
          const AT t = a.GetType();
          return !a.Distinct() && !a.WhereFilter() &&
                 (t == AT::kSum || t == AT::kCount || t == AT::kMin ||
                  t == AT::kMax);
        });
    p.LineIf(two_phase, "PartialAggregate");
    p.LineIf(two_phase, "FinalAggregate");
  }
  std::unordered_map<std::string, int> dcnt;
  for (const auto& it : st.SelectList()) {
    ForEachExpr(it.expression, [&](const Expr& n) {
      if (n->Type() == TT::kAggregateExp) {
        const auto& a = n->AsAggregateExpression();
        if (a.Distinct() && a.GetType() == AT::kCount) {
          if (const auto* c = AsCol(a.Child()); c != nullptr) {
            ++dcnt[c->name];
          }
        }
      }
    });
  }
  p.LineIf(!dcnt.empty(), "TwoPhaseDistinctAggregate");
  for (const auto& [c, n] : dcnt) {
    p.LineIf(n >= 2, "SharedDistinctSet ", c);
  }
  if (has_hav) {
    p.Line(!ContainsAggregate(st.Having()) && has_gb
               ? "Filter " + StripParens(st.Having()->ToString())
               : "having=true");
  }
  return stream;
}

}  // namespace

void WriteEstimatedPhysicalPlan(TransactionContext& context,
                                const SelectStatement& st, std::ostream& out,
                                int indent) {
  PlanOut p{.out = out, .pad = std::string(static_cast<size_t>(indent), ' ')};
  const CteMap empty_ctes;

  std::map<std::string, std::pair<size_t, TT>> cse;
  for (const auto& it : st.SelectList()) {
    ForEachExpr(it.expression, [&](const Expr& e) {
      if (e->Type() == TT::kBinaryExp || e->Type() == TT::kCaseExp) {
        ++cse.try_emplace(e->ToString(), 0, e->Type()).first->second.first;
      }
    });
  }
  size_t cse_slots = 0, cse_uses = 0, case_uses = 0;
  for (const auto& [k, v] : cse) {
    if (v.first >= 2) {
      ++cse_slots;
      cse_uses += v.first;
      if (v.second == TT::kCaseExp && case_uses == 0) {
        case_uses = v.first;
      }
    }
  }
  if (case_uses > 0) {
    p.Line("ComputeScalar CASE uses=", case_uses);
  } else {
    p.LineIf(cse_slots > 0, "ComputeScalar slots=", cse_slots,
             " uses=", cse_uses);
  }

  size_t cse_slot = 0;
  for (const auto& t : st.OrderBy()) {
    if (t.expression && AsCol(t.expression) == nullptr) {
      const std::string target = t.expression->ToString();
      if (Any(st.SelectList(), [&](const auto& it) {
            return it.expression && it.expression->ToString() == target;
          })) {
        const std::string slot = "$cse" + IntegerToString(cse_slot++);
        p.Line("TopN key=", StripParens(target), " slot=", slot);
        p.Line("ComputeScalar ", slot, " once");
      }
    }
  }

  const bool idx_ord = CanStreamIndexOrder(context, st);
  p.LineIf(idx_ord, "IndexScan: ", idx_ord ? st.Sources()[0].table : "");
  EmitAffineFilters(st, p);

  auto is_uncorr = [&](const Stmt& q) {
    return StatementUsesOnlyScopes(context, q, {}, empty_ctes);
  };
  size_t uncorr_scalars = 0;
  ForEachStmtExpr(st, true, [&](const Expr& e) {
    ForEachExpr(e, [&](const Expr& n) {
      const auto* qe = AsQuery(n);
      if (qe == nullptr || !qe->Query() || qe->Exists() || qe->Test()) {
        return;
      }
      if (is_uncorr(*qe->Query())) {
        ++uncorr_scalars;
      } else if (const auto key = st.SelectList().empty()
                                      ? std::nullopt
                                      : CorrelationKey(*qe->Query())) {
        p.Line("Apply cache=parameterized cache_key=", *key);
        const auto ex = EstDistinctCorr(context, st, *key);
        p.Line("ParameterizedCache key=", *key,
               ex ? " executions~" + std::to_string(*ex) : "");
      }
    });
  });
  p.LineIf(uncorr_scalars > 0, "InitPlan executions=1",
           uncorr_scalars > 1 ? " uses=" + std::to_string(uncorr_scalars) : "");

  auto uncorr_empty = [&](const QueryExpression* q, bool exists) {
    return q != nullptr && q->Query() && q->Exists() == exists &&
           (exists ? !q->Negated() : !q->Test()) && is_uncorr(*q->Query()) &&
           IsProvenEmpty(context, *q->Query(), empty_ctes);
  };
  for (const Expr& c : SplitConjuncts(st.WhereClause())) {
    const auto* b = AsBin(c);
    const bool cmp = b != nullptr && IsComparisonBinaryOp(b->Op()) &&
                     b->Op() != Op::kLike && b->Op() != Op::kNotLike &&
                     b->Op() != Op::kIsDistinctFrom &&
                     b->Op() != Op::kIsNotDistinctFrom;
    if (uncorr_empty(AsQuery(c), true) ||
        (cmp && (uncorr_empty(AsQuery(b->Left()), false) ||
                 uncorr_empty(AsQuery(b->Right()), false)))) {
      p.Line("EmptyResult");
      EmitQueryMemoryLine(p);
      return;
    }
  }

  for (const auto& [name, cte] : st.WithQueries()) {
    if (st.IsRecursiveWith(name) || RefsCte(cte, name)) {
      p.Line("RecursiveUnion");
      p.Line("WorkTableScan");
      continue;
    }
    const std::string cte_name = name;
    const auto uses = static_cast<size_t>(
        std::ranges::count_if(st.Sources(), [&](const auto& s) {
          return s.table == cte_name || s.alias == cte_name;
        }));
    p.Line(uses <= 1 ? "CteInline uses=1"
                     : "CteMaterialize uses=" + std::to_string(uses));
    if (uses <= 1 && cte) {
      EmitSingleUseCteFilters(st, *cte, p);
    }
    p.LineIf(uses > 1, "CteScan");
  }

  if (!st.UnionAll().empty()) {
    constexpr std::array<std::pair<SOK, const char*>, 4> kOps = {
        {{SOK::kIntersect, "SemiHashJoin"},
         {SOK::kIntersectAll, "IntersectAllHash"},
         {SOK::kExcept, "AntiHashJoin"},
         {SOK::kExceptAll, "ExceptAllHash"}}};
    const auto* const it = std::ranges::find_if(kOps, [&](auto kv) {
      return std::ranges::find(st.SetOperationKinds(), kv.first) !=
             st.SetOperationKinds().end();
    });
    if (it != kOps.end()) {
      p.Line(it->second);
    } else {
      p.LineIf(st.UnionDistinct(), "HashDistinct");
      p.Line("Append");
    }
  }

  EmitSourcesAndJoins(context, st, indent, p);

  std::string where_text;
  if (st.WhereClause()) {
    std::vector<Expr> plain, res;
    const auto* s0 = SingleSrc(st);
    const bool push =
        s0 != nullptr && s0->query && !IsTrivialDerived(*s0->query);
    const std::string da = push ? (s0->alias.empty() ? "d" : s0->alias) : "";
    for (const Expr& c : SplitConjuncts(st.WhereClause())) {
      if (!c) {
        continue;
      }
      const bool is_not = c->Type() == TT::kUnaryExp &&
                          c->AsUnaryExpression().Op() == UnaryOperation::kNot;
      const auto* qe = AsQuery(is_not ? c->AsUnaryExpression().Child() : c);
      if (qe != nullptr && (qe->Exists() || (qe->Test() && qe->Test()->Type() !=
                                                               TT::kInvalid))) {
        const bool neg = qe->Negated() != is_not;
        p.Line(!neg
                   ? "SemiHashJoin"
                   : (qe->Exists() ? "AntiHashJoin" : "NullAwareAntiHashJoin"));
        p.LineIf(qe->Exists() && !neg && qe->Query() && qe->Query()->Distinct(),
                 "DistinctBuild eliminated=true");
      } else {
        plain.push_back(c);
      }
    }
    for (const Expr& c : plain) {
      if (push && CanPushToDerived(c, *s0->query, da)) {
        p.Line("Filter ", CleanPred(c), " below SubqueryScan");
      } else {
        res.push_back(c);
      }
    }
    if (Expr w = res.empty() ? Expr() : CombineConjuncts(res)) {
      const auto* b = AsBin(w);
      if (b != nullptr && (b->Op() == Op::kIsDistinctFrom ||
                           b->Op() == Op::kIsNotDistinctFrom)) {
        p.Line(b->Op() == Op::kIsDistinctFrom ? "NullSafeNotEqual"
                                              : "NullSafeEqual");
      } else {
        where_text = w->ToString();
      }
    }
  }

  std::vector<const WindowFunctionCallExpression*> wfs;
  auto push_win = [&](const Expr& e) {
    if (const auto* wf = AsWin(e); wf != nullptr) {
      wfs.push_back(wf);
    }
  };
  for (const auto& it : st.SelectList()) {
    push_win(it.expression);
  }
  if (st.Qualify()) {
    if (!ExtractQualifyTopN(st.Qualify())) {
      p.Line("Filter ", *st.Qualify(), " above Window");
    }
    if (const auto* b = AsBin(st.Qualify()); b != nullptr) {
      push_win(b->Left());
      push_win(b->Right());
    }
  }
  if (!wfs.empty()) {
    EmitWindows(st, wfs, p);
  } else {
    p.LineIf(!st.OrderBy().empty() && st.Limit() > 0, "TopN limit=", st.Limit(),
             TopnWork(st), " reuses_window_order=false");
  }
  if (!where_text.empty()) {
    p.Line("Filter ", StripParens(std::move(where_text)),
           wfs.empty() ? "" : " below Window");
  }

  const bool stream_agg = EmitAggregates(context, st, p);
  p.LineIf(st.Distinct(),
           st.OrderBy().empty() ? "HashDistinct" : "SortDistinct");
  p.Line("Project columns=", st.SelectList().size(), " distinct=false");
  p.LineIf(!st.OrderBy().empty() && !idx_ord && !stream_agg && !st.Distinct(),
           "Sort keys=", st.OrderBy().size(), ": ",
           JoinStr(st.OrderBy(), ", ", [](std::ostream& os, const auto& t) {
             os << (t.expression ? t.expression->ToString() : "<expr>")
                << (t.ascending ? " ASC" : " DESC")
                << (t.nulls_first
                        ? (*t.nulls_first ? " NULLS FIRST" : " NULLS LAST")
                        : "");
           }));
  p.LineIf(st.HasLimit() || st.Offset() != 0,
           "Limit count=", st.HasLimit() ? std::to_string(st.Limit()) : "all",
           " offset=", st.Offset(), st.WithTies() ? " with_ties" : "");
  EmitQueryMemoryLine(p);
}

}  // namespace tinylamb::relational_detail
