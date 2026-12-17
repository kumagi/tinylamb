// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_planner.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <filesystem>
#include <functional>
#include <limits>
#include <set>
#include <string>
#include <string_view>

#include "cloud/flock/catalog_worker.hpp"
#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/unary_expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"

namespace tinylamb::flock {

namespace {
constexpr const char* kExchangeTable = "tlflock_exchange";
using SelectItem = NamedExpression;
using OrderByTerm = SelectStatement::OrderByTerm;
using SelPtr = std::shared_ptr<SelectStatement>;
using T = TypeTag;
using A = AggregationType;

Status Inv(std::string m) {
  return StatusError(StatusCode::kInvalidArgument, std::move(m));
}
Status Require(bool ok, const char* m) {
  return ok ? Status::kSuccess : Inv(m);
}

std::string QuoteWith(std::string_view s, char q) {
  std::string out(1, q);
  out.reserve(s.size() + 2);
  for (char c : s) {
    if (c == '\\' || c == q) {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  return out += q;
}

std::string QuoteIdent(std::string_view id) { return QuoteWith(id, '`'); }

template <typename Range, typename Fn = std::identity>
std::string JoinWith(const Range& items, std::string_view sep, Fn fn = {}) {
  std::string out;
  bool first = true;
  for (const auto& item : items) {
    if (!first) {
      out.append(sep);
    }
    first = false;
    out.append(fn(item));
  }
  return out;
}

std::string BuildShardScanSql(const std::string& table,
                              const std::string& alias,
                              const std::vector<std::string>& cols,
                              const std::vector<std::string>& preds = {}) {
  std::string sql =
      "SELECT " +
      JoinWith(cols, ", ", [](const std::string& c) { return QuoteIdent(c); }) +
      " FROM " + QuoteIdent("tlflock_shard_" + table);
  if (!alias.empty()) {
    sql += " AS " + QuoteIdent(alias);
  }
  if (!preds.empty()) {
    sql += " WHERE " + JoinWith(preds, " AND ", [](const std::string& p) {
             return "(" + p + ")";
           });
  }
  return sql;
}

proto::QueryPlan InitPlan(const std::string& sql, const std::string& drive,
                          const char* strat) {
  proto::QueryPlan p;
  p.set_sql(sql);
  p.set_drive_table(drive);
  p.set_strategy(strat);
  return p;
}

void AddField(proto::QueryPlan* p, const std::string& t, const std::string& c,
              const std::string& lbl) {
  auto* f = p->add_fields();
  f->set_table(t);
  f->set_column(c);
  f->set_label(lbl);
}

StatusOr<std::string> ReplaceTableInSql(const std::string& sql,
                                        const std::string& target,
                                        const std::string& alias,
                                        const std::string& repl_table) {
  static constexpr std::array<std::string_view, 14> kEnds{
      "where",     "group",  "order",   "having", "limit",  "offset", "union",
      "intersect", "except", "qualify", "window", "select", "set",    "values"};
  const std::string ls = AsciiToLower(sql), lt = AsciiToLower(target);
  auto is_id = [](unsigned char c) { return std::isalnum(c) != 0 || c == '_'; };
  uint64_t from_mask = 0;
  int depth = 0;
  bool expect = false;
  for (size_t i = 0; i < ls.size();) {
    const char c = ls[i];
    if (c == '\'') {
      for (++i; i < ls.size() && ls[i] != '\''; ++i) {
        if (ls[i] == '\\') {
          ++i;
        }
      }
      i += (i < ls.size() ? 1 : 0);
    } else if (c == '(' || c == ')') {
      if (c == '(') {
        depth = std::min(62, depth + 1);
      } else if (depth > 0) {
        from_mask &= ~(uint64_t{1} << depth);
        --depth;
      }
      expect = false;
      ++i;
    } else if (c == ',') {
      expect = ((from_mask >> depth) & 1U) != 0;
      ++i;
    } else if (c == '`' || is_id(static_cast<unsigned char>(c))) {
      const size_t tok = i, ns = (c == '`') ? ++i : i;
      while (i < ls.size() && is_id(static_cast<unsigned char>(ls[i]))) {
        ++i;
      }
      const std::string_view w(ls.data() + ns, i - ns);
      i += (c == '`' && i < ls.size() && ls[i] == '`') ? 1 : 0;
      if (c != '`' && (w == "from" || w == "join")) {
        expect = true;
        if (w == "from") {
          from_mask |= (uint64_t{1} << depth);
        }
      } else if (c != '`' && std::ranges::find(kEnds, w) != kEnds.end()) {
        from_mask &= ~(uint64_t{1} << depth);
        expect = false;
      } else if (expect) {
        expect = false;
        if (w == lt) {
          const size_t lk = ls.find_first_not_of(" \t\r\n\v\f", i);
          const bool has_as = lk != std::string::npos && lk + 2 <= ls.size() &&
                              ls.compare(lk, 2, "as") == 0 &&
                              (lk + 2 == ls.size() ||
                               !is_id(static_cast<unsigned char>(ls[lk + 2])));
          const bool has_alias =
              (!alias.empty() && AsciiToLower(alias) != lt) || has_as;
          std::string repl = repl_table;
          if (!has_alias) {
            repl += " AS " + QuoteIdent(alias.empty() ? target : alias);
          }
          return sql.substr(0, tok) + repl + sql.substr(i);
        }
      }
    } else {
      ++i;
    }
  }
  return StatusError(StatusCode::kNotExists, "table not in SQL: " + target);
}

std::string FormatSqlExpr(const Expression& expr) {
  if (!expr) {
    return "";
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      return v.IsNull()       ? "NULL"
             : v.IsInterval() ? "INTERVAL " + v.AsString()
             : v.type == ValueType::kDate
                 ? "DATE " + QuoteWith(v.AsString(), '\'')
             : v.type == ValueType::kVarChar ? QuoteWith(v.AsStringView(), '\'')
                                             : v.AsString();
    }
    case TypeTag::kColumnValue: {
      const auto& cn = expr->AsColumnValue().GetColumnName();
      return cn.name == "*" ? "*"
             : cn.schema.empty()
                 ? QuoteIdent(cn.name)
                 : QuoteIdent(cn.schema) + "." + QuoteIdent(cn.name);
    }
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      return "(" + FormatSqlExpr(b.Left()) + " " +
             std::string(ToString(b.Op())) + " " + FormatSqlExpr(b.Right()) +
             ")";
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      using U = UnaryOperation;
      static constexpr std::array<std::tuple<U, const char*, const char*>, 9>
          kOps{{{U::kIsNull, "(", " IS NULL)"},
                {U::kIsNotNull, "(", " IS NOT NULL)"},
                {U::kIsTrue, "(", " IS TRUE)"},
                {U::kIsNotTrue, "(", " IS NOT TRUE)"},
                {U::kIsFalse, "(", " IS FALSE)"},
                {U::kIsNotFalse, "(", " IS NOT FALSE)"},
                {U::kNot, "(NOT ", ")"},
                {U::kMinus, "(-", ")"},
                {U::kBitwiseNot, "(~", ")"}}};
      for (const auto& [op, pre, suf] : kOps) {
        if (u.Op() == op) {
          return std::string(pre) + FormatSqlExpr(u.Child()) + suf;
        }
      }
      return expr->ToString();
    }
    case TypeTag::kFunctionCallExp: {
      const auto& f = expr->AsFunctionCallExpression();
      const auto& a = f.Args();
      return (AsciiToLower(f.FuncName()) == "__between" && a.size() == 3)
                 ? "(" + FormatSqlExpr(a[0]) + " BETWEEN " +
                       FormatSqlExpr(a[1]) + " AND " + FormatSqlExpr(a[2]) + ")"
                 : f.FuncName() + "(" + JoinWith(a, ", ", FormatSqlExpr) + ")";
    }
    case TypeTag::kIntervalExp: {
      const auto& iv = expr->AsIntervalExpression();
      return "INTERVAL " +
             (iv.RawAmount().empty() ? std::to_string(iv.Amount())
                                     : QuoteWith(iv.RawAmount(), '\'')) +
             " " + iv.Unit();
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      return "(" + FormatSqlExpr(in.child_) + " IN (" +
             JoinWith(in.list_, ", ", FormatSqlExpr) + "))";
    }
    default:
      return expr->ToString();
  }
}

void SplitConjuncts(const Expression& expr, std::vector<Expression>& out) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    SplitConjuncts(expr->AsBinaryExpression().Left(), out);
    SplitConjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  out.push_back(expr);
}

bool HasSubquery(const Expression& e) {
  return e && (e->Type() == TypeTag::kQueryExp ||
               std::ranges::any_of(ExpressionChildren(e), HasSubquery));
}

bool IsCountStar(const Expression& e) {
  if (!e || e->Type() != TypeTag::kAggregateExp) {
    return false;
  }
  const auto& a = e->AsAggregateExpression();
  return a.GetType() == AggregationType::kCount &&
         (!a.Child() ||
          (a.Child()->Type() == TypeTag::kColumnValue &&
           a.Child()->AsColumnValue().GetColumnName().name == "*"));
}

bool HasColumn(const proto::TableMeta& m, const std::string& col,
               std::string* canon = nullptr) {
  const std::string lc = AsciiToLower(col);
  auto it = std::ranges::find_if(
      m.columns(), [&](const std::string& c) { return AsciiToLower(c) == lc; });
  if (it == m.columns().end()) {
    return false;
  }
  if (canon != nullptr) {
    *canon = *it;
  }
  return true;
}

struct ScopeEntry {
  std::string alias;
  const proto::TableMeta* meta;
};
struct ResolvedCol {
  size_t scope_idx{0};
  std::string alias, table, col;
};

Status BuildTableScope(const std::vector<SelectSource>& sources,
                       const FlockPlanner::TableMap& tables, bool strict_joins,
                       std::vector<ScopeEntry>* scope) {
  scope->reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    const auto& s = sources[i];
    RETURN_IF_FAIL(Require(
        !s.query && !s.table.empty() &&
            (!strict_joins || (!HasSubquery(s.join_condition) &&
                               (i == 0 || s.join_type == JoinType::kInner ||
                                s.join_type == JoinType::kCross))),
        "unsupported FROM source"));
    auto it = tables.find(AsciiToLower(s.table));
    if (it == tables.end()) {
      return StatusError(StatusCode::kNotExists, "unknown: " + s.table);
    }
    scope->push_back({s.alias.empty() ? s.table : s.alias, &it->second});
  }
  return Status::kSuccess;
}

StatusOr<ResolvedCol> ResolveCol(const ColumnName& cn,
                                 const std::vector<ScopeEntry>& scope) {
  RETURN_IF_FAIL(Require(cn.name != "*", "unexpected '*'"));
  ResolvedCol out;
  int matches = 0;
  for (size_t i = 0; i < scope.size(); ++i) {
    if (!cn.schema.empty() && !IdentifierEquals(cn.schema, scope[i].alias)) {
      continue;
    }
    if (std::string canon; HasColumn(*scope[i].meta, cn.name, &canon)) {
      out = ResolvedCol{.scope_idx = i,
                        .alias = scope[i].alias,
                        .table = scope[i].meta->name(),
                        .col = std::move(canon)};
      ++matches;
    }
  }
  return matches == 1
             ? StatusOr<ResolvedCol>(std::move(out))
             : StatusError(StatusCode::kInvalidArgument, "bad col: " + cn.name);
}

StatusOr<std::pair<ResolvedCol, ResolvedCol>> ParseEquijoinCols(
    const Expression& cond, const std::vector<ScopeEntry>& scope,
    const char* ctx) {
  if (!cond || cond->Type() != T::kBinaryExp ||
      cond->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
    return Inv(std::string(ctx) + ": equijoin");
  }
  const auto &l = cond->AsBinaryExpression().Left(),
             &r = cond->AsBinaryExpression().Right();
  if (l->Type() != T::kColumnValue || r->Type() != T::kColumnValue) {
    return Inv(std::string(ctx) + ": col=col");
  }
  ASSIGN_OR_RETURN(ResolvedCol, lr,
                   ResolveCol(l->AsColumnValue().GetColumnName(), scope));
  ASSIGN_OR_RETURN(ResolvedCol, rr,
                   ResolveCol(r->AsColumnValue().GetColumnName(), scope));
  return std::pair{std::move(lr), std::move(rr)};
}

using ColPair = std::pair<ResolvedCol, ResolvedCol>;

Status ParseScopedSelect(const std::string& sql,
                         const FlockPlanner::TableMap& tables, size_t min_src,
                         size_t max_src, const char* err, SelPtr* stmt,
                         std::vector<ScopeEntry>* scope) {
  ASSIGN_OR_RETURN(SelPtr, parsed, FlockPlanner::ParseSelect(sql));
  *stmt = std::move(parsed);
  const size_t n = (*stmt)->Sources().size();
  RETURN_IF_FAIL(Require(n >= min_src && n <= max_src, err));
  return BuildTableScope((*stmt)->Sources(), tables, false, scope);
}

size_t ResolveSelectOrdinal(const OrderByTerm& term,
                            const std::vector<SelectItem>& list) {
  if (term.resolved_ordinal != 0 || !term.expression) {
    return term.resolved_ordinal;
  }
  const std::string t = AsciiToLower(term.expression->ToString());
  auto it = std::ranges::find_if(list, [&](const SelectItem& x) {
    return (x.expression && AsciiToLower(x.expression->ToString()) == t) ||
           (!x.name.empty() && AsciiToLower(x.name) == t);
  });
  return it == list.end() ? 0 : static_cast<size_t>(it - list.begin()) + 1;
}

struct RefScanner {
  explicit RefScanner(const FlockPlanner::TableMap& t) : tables(t) {}
  const FlockPlanner::TableMap& tables;
  const SelectSource* drive_src{nullptr};
  const proto::TableMeta* drive_meta{nullptr};
  std::set<std::string> ref_cols;
  bool has_star{false};

  void VisitOpt(const SelPtr& q) {
    if (q) {
      Visit(*q);
    }
  }
  void VisitExpr(const Expression& e) {
    if (!e || IsCountStar(e)) {
      return;
    }
    if (e->Type() == T::kColumnValue) {
      const auto& n = e->AsColumnValue().GetColumnName().name;
      if (n == "*") {
        has_star = true;
      } else {
        ref_cols.insert(AsciiToLower(n));
      }
      return;
    }
    if (e->Type() == T::kQueryExp) {
      const auto& q = e->AsQueryExpression();
      VisitExpr(q.Test());
      VisitOpt(q.Query());
      return;
    }
    for (const auto& ch : ExpressionChildren(e)) {
      VisitExpr(ch);
    }
  }
  void Visit(const SelectStatement& s) {
    for (const auto& src : s.Sources()) {
      if (!src.table.empty() && !src.query) {
        if (auto it = tables.find(AsciiToLower(src.table));
            it != tables.end() &&
            (drive_meta == nullptr || it->second.rows() > drive_meta->rows())) {
          drive_src = &src;
          drive_meta = &it->second;
        }
      }
      VisitExpr(src.join_condition);
      VisitOpt(src.query);
    }
    for (const auto& it : s.SelectList()) {
      VisitExpr(it.expression);
    }
    VisitExpr(s.WhereClause());
    for (const auto& g : s.GroupBy()) {
      VisitExpr(g);
    }
    for (const auto& o : s.OrderBy()) {
      VisitExpr(o.expression);
    }
    VisitExpr(s.Having());
    for (const auto& [_, cte] : s.WithQueries()) {
      VisitOpt(cte);
    }
    for (const auto& u : s.UnionAll()) {
      VisitOpt(u);
    }
  }
};

bool TryCompilePartialAggregate(const std::string& sql,
                                const SelectStatement& stmt,
                                const SelectSource& drive_src,
                                const proto::TableMeta& drive_meta,
                                const FlockPlanner::TableMap& tables,
                                const PlannerOptions& options,
                                proto::QueryPlan* out_plan) {
  std::vector<ScopeEntry> scope;
  if (stmt.Distinct() || stmt.Having() || stmt.Qualify() ||
      !stmt.WithQueries().empty() || !stmt.UnionAll().empty() ||
      HasSubquery(stmt.WhereClause()) ||
      !BuildTableScope(stmt.Sources(), tables, true, &scope).ok()) {
    return false;
  }
  auto resolve = [&](const Expression& e, ResolvedCol* out) {
    if (!e || e->Type() != T::kColumnValue) {
      return false;
    }
    auto res = ResolveCol(e->AsColumnValue().GetColumnName(), scope);
    return res.HasValue() ? (*out = res.MoveValue(), true) : false;
  };
  std::unordered_map<std::string, bool> gkeys;
  for (const auto& g : stmt.GroupBy()) {
    ResolvedCol rc;
    if (!resolve(g, &rc)) {
      return false;
    }
    gkeys.emplace(AsciiToLower(g->ToString()), false);
  }
  proto::QueryPlan plan =
      InitPlan(sql, drive_meta.name(),
               stmt.Sources().size() > 1 ? "partial-join-aggregate"
                                         : "partial-aggregate");
  std::string map_cols, red_cols, red_gb, first_key;
  auto add_col = [](std::string& dst, std::string_view v) {
    if (!dst.empty()) {
      dst += ", ";
    }
    dst += v;
  };
  bool first_is_key = false, second_is_cstar = false;
  int n_aggs = 0;
  for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
    const auto& expr = stmt.SelectList()[i].expression;
    if (!expr) {
      return false;
    }
    const std::string lbl = "tlc" + std::to_string(i);
    ResolvedCol rc;
    if (auto git = gkeys.find(AsciiToLower(expr->ToString()));
        resolve(expr, &rc) && git != gkeys.end()) {
      git->second = true;
      add_col(red_gb, lbl);
      add_col(map_cols, expr->ToString() + " AS " + lbl);
      add_col(red_cols, lbl);
      AddField(&plan, rc.table, rc.col, lbl);
      if (i == 0) {
        first_is_key = true;
        first_key = rc.col;
      }
      continue;
    }
    if (expr->Type() != T::kAggregateExp) {
      return false;
    }
    const auto& agg = expr->AsAggregateExpression();
    const auto kind = agg.GetType();
    const char* fn = kind == A::kCount ? "COUNT"
                     : kind == A::kSum ? "SUM"
                     : kind == A::kMin ? "MIN"
                     : kind == A::kMax ? "MAX"
                                       : nullptr;
    const bool is_star = IsCountStar(expr);
    if (fn == nullptr || agg.Distinct() || agg.NeedsGroupContext() ||
        agg.HasWhereFilter() || (!is_star && !resolve(agg.Child(), &rc))) {
      return false;
    }
    add_col(map_cols, std::string(fn) + "(" +
                          (is_star ? "*" : agg.Child()->ToString()) + ") AS " +
                          lbl);
    add_col(red_cols,
            std::string(kind == A::kCount ? "SUM" : fn) + "(" + lbl + ")");
    AddField(&plan, is_star ? "-" : rc.table, is_star ? "-" : rc.col, lbl);
    second_is_cstar |= (i == 1 && is_star);
    ++n_aggs;
  }
  if (n_aggs == 0 ||
      std::ranges::any_of(gkeys, [](const auto& kv) { return !kv.second; })) {
    return false;
  }
  std::string map_sql = "SELECT " + map_cols + " FROM ";
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    const auto& src = stmt.Sources()[i];
    map_sql +=
        (i == 0 ? ""
                : (src.join_type == JoinType::kInner ? " INNER JOIN " : ", "));
    const bool is_drive = IdentifierEquals(src.table, drive_src.table) &&
                          IdentifierEquals(src.alias, drive_src.alias);
    map_sql += QuoteIdent(is_drive ? "tlflock_shard_" + drive_meta.name()
                                   : src.table) +
               " AS " + QuoteIdent(src.alias.empty() ? src.table : src.alias);
    if (i > 0 && src.join_condition) {
      map_sql += " ON " + FormatSqlExpr(src.join_condition);
    }
  }
  if (stmt.WhereClause()) {
    map_sql += " WHERE " + FormatSqlExpr(stmt.WhereClause());
  }
  if (!stmt.GroupBy().empty()) {
    map_sql += " GROUP BY " + JoinWith(stmt.GroupBy(), ", ", FormatSqlExpr);
  }
  std::string red_sql = "SELECT " + red_cols + " FROM " + kExchangeTable;
  if (!red_gb.empty()) {
    red_sql += " GROUP BY " + red_gb;
  }
  if (!stmt.OrderBy().empty()) {
    red_sql += " ORDER BY ";
    for (size_t i = 0; i < stmt.OrderBy().size(); ++i) {
      const size_t ord =
          ResolveSelectOrdinal(stmt.OrderBy()[i], stmt.SelectList());
      if (ord == 0) {
        return false;
      }
      red_sql += (i > 0 ? ", " : "") + std::to_string(ord) +
                 (stmt.OrderBy()[i].ascending ? " ASC" : " DESC");
    }
  }
  if (stmt.HasLimit()) {
    red_sql += " LIMIT " + std::to_string(stmt.Limit());
  }
  if (stmt.Offset() > 0) {
    red_sql += " OFFSET " + std::to_string(stmt.Offset());
  }
  plan.set_map_sql(std::move(map_sql));
  plan.set_reduce_sql(std::move(red_sql));
  if ((options.group_shuffle || options.count_threshold) &&
      stmt.Sources().size() == 1 && stmt.SelectList().size() == 2 &&
      first_is_key && second_is_cstar && stmt.OrderBy().size() == 1 &&
      !stmt.OrderBy()[0].ascending && stmt.HasLimit() && stmt.Limit() >= 1 &&
      stmt.Limit() <= 1024 && stmt.Offset() == 0 &&
      ResolveSelectOrdinal(stmt.OrderBy()[0], stmt.SelectList()) == 2 &&
      std::ranges::any_of(drive_meta.shuffle_key_columns(), [&](const auto& k) {
        return IdentifierEquals(k, first_key);
      })) {
    if (options.count_threshold) {
      plan.set_strategy("count-threshold-top-k");
      plan.set_count_threshold_limit(static_cast<uint32_t>(stmt.Limit()));
      plan.set_count_prefix(true);
    } else {
      plan.set_strategy("hash-shuffle-top-k");
      plan.set_group_shuffle_limit(static_cast<uint32_t>(stmt.Limit()));
    }
  }
  *out_plan = std::move(plan);
  return true;
}

}  // namespace

FlockPlanner::TableMap FlockPlanner::BuildTableMap(
    const std::vector<proto::TableMeta>& metas) {
  TableMap out;
  for (const auto& m : metas) {
    out[AsciiToLower(m.name())] = m;
  }
  return out;
}

StatusOr<std::shared_ptr<SelectStatement>> FlockPlanner::ParseSelect(
    const std::string& sql) {
  auto parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return Inv("SQL: " + parsed.error);
  }
  ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                   GoogleSqlAstParser::Parse(parsed.ast));
  ASSIGN_OR_RETURN(
      std::unique_ptr<Statement>, stmt,
      GoogleSqlAstVisitor::Visit(
          *ast, parsed.source_sql.empty() ? sql : parsed.source_sql));
  auto select = std::dynamic_pointer_cast<SelectStatement>(
      std::shared_ptr<Statement>(std::move(stmt)));
  return select ? StatusOr<SelPtr>(std::move(select)) : Inv("expected SELECT");
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileCatalogPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  ASSIGN_OR_RETURN(SelPtr, stmt, ParseSelect(sql));
  RefScanner scan{tables};
  scan.Visit(*stmt);
  RETURN_IF_FAIL(
      Require(scan.drive_meta != nullptr && scan.drive_src != nullptr,
              "no partitionable table"));
  proto::QueryPlan plan;
  if (TryCompilePartialAggregate(sql, *stmt, *scan.drive_src, *scan.drive_meta,
                                 tables, options, &plan)) {
    return plan;
  }

  std::vector<std::string> used_cols;
  for (const auto& c : scan.drive_meta->columns()) {
    if (scan.has_star || scan.ref_cols.contains(AsciiToLower(c))) {
      used_cols.push_back(c);
    }
  }
  if (used_cols.empty() && scan.drive_meta->columns_size() > 0) {
    used_cols.push_back(scan.drive_meta->columns(0));
  }

  const std::string alias = scan.drive_src->alias.empty()
                                ? scan.drive_meta->name()
                                : scan.drive_src->alias;
  plan = InitPlan(sql, scan.drive_meta->name(), "partitioned-scan");
  for (const auto& c : used_cols) {
    AddField(&plan, scan.drive_meta->name(), c, c);
  }
  ASSIGN_OR_RETURN(
      std::string, red_sql,
      ReplaceTableInSql(sql, scan.drive_meta->name(), alias, kExchangeTable));
  plan.set_reduce_sql(std::move(red_sql));

  std::vector<std::string> pushed;
  bool top_k = false;
  if (stmt->Sources().size() == 1 &&
      IdentifierEquals(stmt->Sources()[0].table, scan.drive_meta->name()) &&
      stmt->WithQueries().empty() && stmt->UnionAll().empty()) {
    std::vector<Expression> conjuncts;
    SplitConjuncts(stmt->WhereClause(), conjuncts);
    for (const auto& c : conjuncts) {
      if (!HasSubquery(c)) {
        pushed.push_back(FormatSqlExpr(c));
      }
    }
    top_k =
        pushed.size() == conjuncts.size() && stmt->HasLimit() &&
        !stmt->OrderBy().empty() && stmt->GroupBy().empty() &&
        !stmt->Having() && !stmt->Distinct() && !stmt->Qualify() &&
        std::ranges::all_of(stmt->OrderBy(), [&](const OrderByTerm& t) {
          return t.expression &&
                 t.expression->Type() == TypeTag::kColumnValue &&
                 HasColumn(*scan.drive_meta,
                           t.expression->AsColumnValue().GetColumnName().name);
        });
  }
  std::string map_sql =
      BuildShardScanSql(scan.drive_meta->name(), alias, used_cols, pushed);
  if (top_k) {
    map_sql += " ORDER BY " +
               JoinWith(stmt->OrderBy(), ", ",
                        [](const OrderByTerm& t) {
                          return FormatSqlExpr(t.expression) +
                                 (t.ascending ? " ASC" : " DESC");
                        }) +
               " LIMIT " + std::to_string(stmt->Limit() + stmt->Offset());
  }
  plan.set_strategy(
      top_k ? "local-top-k"
            : (!pushed.empty() ? "filtered-scan" : "partitioned-scan"));
  plan.set_map_sql(std::move(map_sql));
  return plan;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileJoinPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  std::shared_ptr<SelectStatement> stmt;
  std::vector<ScopeEntry> scope;
  RETURN_IF_FAIL(ParseScopedSelect(sql, tables, 2, 2,
                                   "CompileJoinPlan: 2 tables", &stmt, &scope));
  const Expression cond = stmt->Sources()[1].join_condition
                              ? stmt->Sources()[1].join_condition
                              : stmt->WhereClause();
  ASSIGN_OR_RETURN(ColPair, eq,
                   ParseEquijoinCols(cond, scope, "CompileJoinPlan"));
  RETURN_IF_FAIL(Require(eq.first.scope_idx != eq.second.scope_idx,
                         "join keys same table"));
  std::array<std::vector<std::string>, 2> cols;
  cols[eq.first.scope_idx].push_back(eq.first.col);
  cols[eq.second.scope_idx].push_back(eq.second.col);

  const bool count_only =
      stmt->SelectList().size() == 1 && stmt->SelectList()[0].expression &&
      stmt->SelectList()[0].expression->Type() == T::kAggregateExp &&
      stmt->SelectList()[0].expression->AsAggregateExpression().GetType() ==
          A::kCount;
  std::vector<std::pair<size_t, std::string>> proj_refs;
  if (!count_only) {
    for (const auto& item : stmt->SelectList()) {
      RETURN_IF_FAIL(
          Require(item.expression && item.expression->Type() == T::kColumnValue,
                  "bad join projection"));
      ASSIGN_OR_RETURN(
          ResolvedCol, rc,
          ResolveCol(item.expression->AsColumnValue().GetColumnName(), scope));
      proj_refs.emplace_back(rc.scope_idx, rc.col);
      if (auto& v = cols[rc.scope_idx];
          std::ranges::find(v, rc.col) == v.end()) {
        v.push_back(rc.col);
      }
    }
  }

  std::array<uint64_t, 2> bytes{};
  std::array<std::string, 2> types;
  for (size_t idx = 0; idx < 2; ++idx) {
    uint64_t per_row = 0;
    for (const auto& c : cols[idx]) {
      std::string canon;
      const auto& m = *scope[idx].meta;
      const bool is_str = HasColumn(m, c, &canon) &&
                          m.column_types().contains(canon) &&
                          m.column_types().at(canon) == "S";
      per_row += is_str ? 32 : 8;
      types[idx].push_back(is_str ? 'S' : 'I');
    }
    bytes[idx] = scope[idx].meta->rows() * per_row;
  }
  const size_t build_idx = (bytes[0] <= bytes[1]) ? 0 : 1,
               probe_idx = 1 - build_idx;
  const auto &bm = *scope[build_idx].meta, &pm = *scope[probe_idx].meta;
  std::array<std::vector<std::string>, 2> side_preds;
  if (stmt->Sources()[1].join_condition && stmt->WhereClause()) {
    std::vector<Expression> conjuncts;
    SplitConjuncts(stmt->WhereClause(), conjuncts);
    for (const auto& c : conjuncts) {
      RETURN_IF_FAIL(
          Require(!HasSubquery(c), "CompileJoinPlan: subquery in WHERE"));
      std::set<size_t> touched;
      for (const auto& cn : c->TouchedColumns()) {
        ASSIGN_OR_RETURN(ResolvedCol, rc, ResolveCol(cn, scope));
        touched.insert(rc.scope_idx);
      }
      if (touched.empty()) {
        side_preds[probe_idx].push_back(FormatSqlExpr(c));
      } else if (touched.size() == 1) {
        side_preds[*touched.begin()].push_back(FormatSqlExpr(c));
      } else {
        return Inv("CompileJoinPlan: unsupported cross-table WHERE predicate");
      }
    }
  }
  const uint64_t n = std::max<uint32_t>(1, options.world_size);
  const bool bcast =
      n > 1 && options.broadcast_budget_bytes > 0 &&
      bytes[build_idx] <= options.broadcast_budget_bytes &&
      bytes[build_idx] * (n - 1) <= (bytes[0] + bytes[1]) * (n - 1) / n;

  proto::QueryPlan plan = InitPlan(sql, pm.name(), "shards-join");
  auto* jp = plan.mutable_join_plan();
  jp->set_build_table(bm.name());
  jp->set_probe_table(pm.name());
  jp->set_build_sql(BuildShardScanSql(
      bm.name(), side_preds[build_idx].empty() ? "" : scope[build_idx].alias,
      cols[build_idx], side_preds[build_idx]));
  jp->set_probe_sql(BuildShardScanSql(
      pm.name(), side_preds[probe_idx].empty() ? "" : scope[probe_idx].alias,
      cols[probe_idx], side_preds[probe_idx]));
  jp->set_build_types(types[build_idx]);
  jp->set_probe_types(types[probe_idx]);
  jp->set_strategy(bcast ? "broadcast" : "shuffle");
  jp->set_count_only(count_only);
  jp->set_estimated_build_bytes(
      bytes[build_idx] + ((96 + (32 * cols[build_idx].size())) * bm.rows()));
  jp->set_build_rows(bm.rows());
  jp->set_probe_rows(pm.rows());
  for (const auto& [side, col] : proj_refs) {
    const auto& sc = cols[side];
    const auto pos =
        static_cast<uint32_t>(std::ranges::find(sc, col) - sc.begin());
    jp->add_projection(side == probe_idx
                           ? pos
                           : static_cast<uint32_t>(cols[probe_idx].size()) +
                                 pos);
  }
  return plan;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileTransferPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  std::shared_ptr<SelectStatement> stmt;
  std::vector<ScopeEntry> scope;
  RETURN_IF_FAIL(
      ParseScopedSelect(sql, tables, 2, std::numeric_limits<size_t>::max(),
                        "CompileTransferPlan: >=2 tables", &stmt, &scope));
  proto::QueryPlan plan =
      InitPlan(sql, scope[0].meta->name(), "sharded-transfer");
  auto* tp = plan.mutable_transfer_plan();
  tp->set_root_alias(scope[0].alias);
  tp->set_mode(options.transfer_mode);

  std::unordered_map<std::string, std::vector<std::string>> needed_cols;
  auto add_col = [&](const std::string& alias, const std::string& col) {
    if (auto& v = needed_cols[alias]; std::ranges::find(v, col) == v.end()) {
      v.push_back(col);
    }
  };
  for (size_t i = 1; i < stmt->Sources().size(); ++i) {
    ASSIGN_OR_RETURN(ColPair, eq,
                     ParseEquijoinCols(stmt->Sources()[i].join_condition, scope,
                                       "CompileTransferPlan"));
    const bool rc = IdentifierEquals(eq.second.alias, scope[i].alias);
    RETURN_IF_FAIL(
        Require(rc || IdentifierEquals(eq.first.alias, scope[i].alias),
                "ON missing child"));
    const auto &p = rc ? eq.first : eq.second, &c = rc ? eq.second : eq.first;
    auto* edge = tp->add_edges();
    edge->set_parent_alias(p.alias);
    edge->set_parent_col(p.col);
    edge->set_child_alias(c.alias);
    edge->set_child_col(c.col);
    add_col(p.alias, p.col);
    add_col(c.alias, c.col);
  }

  for (const auto& item : stmt->SelectList()) {
    RETURN_IF_FAIL(
        Require(item.expression && item.expression->Type() == T::kAggregateExp,
                "expected COUNT/SUM"));
    const auto& agg = item.expression->AsAggregateExpression();
    auto* ta = tp->add_aggregates();
    if (agg.GetType() == A::kCount) {
      ta->set_kind("count");
    } else if (agg.GetType() == A::kSum) {
      RETURN_IF_FAIL(
          Require(agg.Child() && agg.Child()->Type() == T::kColumnValue,
                  "SUM needs column"));
      ASSIGN_OR_RETURN(
          ResolvedCol, sc,
          ResolveCol(agg.Child()->AsColumnValue().GetColumnName(), scope));
      ta->set_kind("sum");
      ta->set_alias(sc.alias);
      ta->set_column(sc.col);
      add_col(sc.alias, sc.col);
    } else {
      return Inv("unsupported agg");
    }
  }

  std::unordered_map<std::string, std::vector<std::string>> table_preds;
  std::vector<Expression> conjuncts;
  SplitConjuncts(stmt->WhereClause(), conjuncts);
  for (const auto& c : conjuncts) {
    std::set<std::string> touched;
    for (const auto& cn : c->TouchedColumns()) {
      ASSIGN_OR_RETURN(ResolvedCol, rc, ResolveCol(cn, scope));
      touched.insert(rc.alias);
    }
    if (touched.size() == 1) {
      table_preds[*touched.begin()].push_back(FormatSqlExpr(c));
    }
  }
  for (const auto& e : scope) {
    auto& cols = needed_cols[e.alias];
    if (cols.empty() && e.meta->columns_size() > 0) {
      cols.push_back(e.meta->columns(0));
    }
    auto& sl = (*tp->mutable_columns())[e.alias];
    for (const auto& c : cols) {
      sl.add_items(c);
    }
    auto pit = table_preds.find(e.alias);
    (*tp->mutable_scans())[e.alias] = BuildShardScanSql(
        e.meta->name(), e.alias, cols,
        pit != table_preds.end() ? pit->second : std::vector<std::string>{});
  }
  return plan;
}

Status FlockPlanner::BuildShardedDatabase(
    const std::filesystem::path& source_prefix,
    const std::filesystem::path& target_prefix, uint32_t rank,
    uint32_t world_size, const std::vector<std::string>& shard_tables,
    const std::vector<std::pair<std::string, std::string>>& key_shards) {
  namespace fs = std::filesystem;
  std::error_code ec;
  auto chk = [&](const char* op) {
    return ec ? StatusError(StatusCode::kIOError,
                            std::string(op) + ec.message())
              : Status::kSuccess;
  };
  fs::create_directories(target_prefix.parent_path(), ec);
  RETURN_IF_FAIL(chk("mkdir: "));
  const std::string src_stem = source_prefix.filename().string(),
                    dst_stem = target_prefix.filename().string();
  auto dir = fs::directory_iterator(source_prefix.parent_path(), ec);
  RETURN_IF_FAIL(chk("dir: "));
  for (const auto& e : dir) {
    const std::string fn = e.path().filename().string();
    if (e.is_regular_file() && fn.starts_with(src_stem + ".")) {
      fs::copy_file(
          e.path(),
          target_prefix.parent_path() / (dst_stem + fn.substr(src_stem.size())),
          fs::copy_options::overwrite_existing, ec);
      RETURN_IF_FAIL(chk("copy: "));
    }
  }
  using DbPtr = std::unique_ptr<Database>;
  ASSIGN_OR_RETURN(DbPtr, source, Database::Create(source_prefix.string()));
  ASSIGN_OR_RETURN(DbPtr, target, Database::Create(target_prefix.string()));
  for (const auto& t : shard_tables) {
    RETURN_IF_FAIL(AddShard(*target, *source, t, rank, world_size));
  }
  for (const auto& [t, key] : key_shards) {
    RETURN_IF_FAIL(AddShard(*target, *source, t, rank, world_size, key));
  }
  return target->WriteCheckpoint(false).GetStatus();
}

}  // namespace tinylamb::flock
