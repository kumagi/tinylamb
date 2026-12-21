// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_planner.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cmath>
#include <filesystem>
#include <functional>
#include <limits>
#include <optional>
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
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/distribution.hpp"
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

std::string BuildScanSql(const std::string& table, const std::string& alias,
                         const std::vector<std::string>& cols,
                         const std::vector<std::string>& preds = {}) {
  std::string sql =
      "SELECT " +
      JoinWith(cols, ", ", [](const std::string& c) { return QuoteIdent(c); }) +
      " FROM " + QuoteIdent(table);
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
             : v.IsInterval() ? "INTERVAL " + QuoteWith(v.AsString(), '\'') +
                                    " YEAR TO SECOND"
             : v.type == ValueType::kDate
                 ? "DATE " + QuoteWith(v.AsString(), '\'')
             : v.type == ValueType::kTimestamp
                 ? "TIMESTAMP " + QuoteWith(v.AsString(), '\'')
             : v.type == ValueType::kDatetime
                 ? "DATETIME " + QuoteWith(v.AsString(), '\'')
             : v.type == ValueType::kTime
                 ? "TIME " + QuoteWith(v.AsString(), '\'')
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
  return a.GetType() == AggregationType::kCount && !a.Distinct() &&
         !a.HasWhereFilter() && !a.NeedsGroupContext() &&
         !a.HasInnerGroupBy() &&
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
                       const FlockPlanner::TableMap& tables,
                       std::vector<ScopeEntry>* scope) {
  scope->reserve(sources.size());
  for (size_t i = 0; i < sources.size(); ++i) {
    const auto& s = sources[i];
    RETURN_IF_FAIL(Require(!s.query && !s.table.empty() && !s.sample &&
                               !s.vector_search && !s.is_lateral &&
                               s.using_columns.empty() &&
                               (!HasSubquery(s.join_condition) &&
                                (i == 0 || s.join_type == JoinType::kInner ||
                                 s.join_type == JoinType::kCross)),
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

Status BindScope(const SelPtr& parsed, const FlockPlanner::TableMap& tables,
                 size_t min_src, size_t max_src, const char* err,
                 std::vector<ScopeEntry>* scope) {
  const size_t n = parsed->Sources().size();
  RETURN_IF_FAIL(Require(n >= min_src && n <= max_src, err));
  RETURN_IF_FAIL(Require(!parsed->Distinct() && parsed->GroupBy().empty() &&
                             !parsed->IsGroupByAll() && !parsed->Having() &&
                             !parsed->Qualify() && parsed->OrderBy().empty() &&
                             !parsed->HasLimit() && parsed->Offset() == 0 &&
                             parsed->WithQueries().empty() &&
                             parsed->UnionAll().empty(),
                         "unsupported distributed join clauses"));
  RETURN_IF_FAIL(BuildTableScope(parsed->Sources(), tables, scope));
  for (const auto& src : *scope) {
    if (!src.meta->sharded() && src.meta->hash_keys().empty() &&
        !src.meta->replicated())
      return Inv("no verified placement for " + src.meta->name());
  }
  return Status::kSuccess;
}

// Every conjunct must reach a scan. A column-free predicate can run on
// the probe/root of an inner join. There is no residual filter after exchange.
using ScanFilters = std::vector<std::vector<std::string>>;
StatusOr<ScanFilters> JoinFilters(const Expression& where,
                                  const std::vector<ScopeEntry>& scope,
                                  size_t root) {
  ScanFilters filters(scope.size());
  std::vector<Expression> conjuncts;
  SplitConjuncts(where, conjuncts);
  for (const auto& c : conjuncts) {
    RETURN_IF_FAIL(
        Require(!HasSubquery(c), "unsupported subquery in JOIN filter"));
    std::optional<size_t> side;
    for (const auto& cn : c->TouchedColumns()) {
      ASSIGN_OR_RETURN(ResolvedCol, rc, ResolveCol(cn, scope));
      RETURN_IF_FAIL(Require(!side || *side == rc.scope_idx,
                             "unsupported cross-table WHERE predicate"));
      side = rc.scope_idx;
    }
    filters[side.value_or(root)].push_back(FormatSqlExpr(c));
  }
  return filters;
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

using D = cascades::Distribution;
using DI = cascades::DistributedInput;

bool HasKey(const auto& keys, const std::string& col) {
  return std::ranges::find(keys, col) != keys.end();
}

std::string ScanName(const proto::TableMeta& meta,
                     const std::string& key = {}) {
  if (meta.replicated()) return meta.name();
  if (HasKey(meta.hash_keys(), key)) return ShardName(meta.name(), key);
  if (!meta.sharded() && !meta.hash_keys().empty())
    return ShardName(meta.name(), meta.hash_keys(0));
  return ShardName(meta.name());
}

DI InputFor(const ScopeEntry& src, const std::vector<std::string>& cols,
            const std::string& key) {
  const auto& meta = *src.meta;
  DI in;
  in.alias = src.alias;
  in.key = key;
  in.placement = meta.replicated()               ? D::kReplicated
                 : HasKey(meta.hash_keys(), key) ? D::kHash
                                                 : D::kPartitioned;
  in.rows = static_cast<double>(meta.rows());
  in.hashable = HasKey(meta.shuffle_key_columns(), key);
  if (meta.value_types().contains(key))
    in.key_type = static_cast<ValueType>(meta.value_types().at(key));
  for (const auto& c : cols)
    in.row_bytes +=
        meta.column_types().contains(c) && meta.column_types().at(c) == "I"
            ? 8
            : 32;
  in.build_row_bytes =
      in.row_bytes + 96 + 32 * static_cast<double>(cols.size());
  return in;
}

proto::Motion WireMotion(cascades::Motion motion) {
  switch (motion) {
    case cascades::Motion::kLocal:
      return proto::LOCAL;
    case cascades::Motion::kShuffle:
      return proto::SHUFFLE;
    case cascades::Motion::kBroadcast:
      return proto::BROADCAST;
    case cascades::Motion::kGather:
      return proto::GATHER;
  }
  return proto::UNSPECIFIED;
}

void EncodeChoice(const cascades::ExchangeChoice& choice, size_t build,
                  proto::ExchangePlan* ex) {
  using R = cascades::Reduction;
  switch (choice.reduction) {
    case R::kNone:
      break;
    case R::kFinal:
      ex->set_reduction(proto::FINAL_AGGREGATE);
      break;
    case R::kPartial:
      ex->set_reduction(proto::PARTIAL_AGGREGATE);
      break;
    case R::kLocalTopK:
      ex->set_reduction(proto::LOCAL_TOP_K);
      break;
    case R::kThreshold:
      ex->set_reduction(proto::COUNT_THRESHOLD);
      break;
  }
  for (size_t side = 0; side < 2; ++side) {
    if (choice.group_by[side].empty()) continue;
    auto* group =
        side == build ? ex->mutable_build_group() : ex->mutable_probe_group();
    for (const auto& key : choice.group_by[side])
      group->add_keys(key.schema + "." + key.name);
    for (const auto& op : choice.folds[side]) {
      auto name = op.column.schema + "." + op.column.name;
      if (op.use == cascades::AggregateUse::kMin)
        group->add_minima(name);
      else
        group->add_maxima(name);
    }
  }
  ex->set_strategy(choice.rule);
  ex->set_single_rank(choice.output == D::kSingle);
  ex->set_build(WireMotion(choice.motion[build]));
  ex->set_probe(WireMotion(choice.motion[1 - build]));
  ex->set_network_bytes(choice.network_bytes);
  ex->set_cost(choice.cost);
}

struct RefScanner {
  explicit RefScanner(const FlockPlanner::TableMap& t) : tables(t) {}
  const FlockPlanner::TableMap& tables;
  const SelectSource* drive_src{nullptr};
  const proto::TableMeta* drive_meta{nullptr};
  std::set<std::string> ref_cols;
  bool has_star{false};
  bool stable{true};
  bool nested{};
  double nested_rows{};
  size_t depth{};

  void VisitOpt(const SelPtr& q) {
    if (q) {
      nested = true;
      ++depth;
      Visit(*q);
      --depth;
    }
  }
  void VisitExpr(const Expression& e) {
    if (!e || IsCountStar(e)) {
      return;
    }
    if (e->Type() == T::kFunctionCallExp &&
        GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) !=
            Volatility::kImmutable)
      stable = false;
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
      if (src.sample) stable = false;
      if (!src.table.empty() && !src.query) {
        if (depth) {
          auto it = tables.find(AsciiToLower(src.table));
          if (it != tables.end())
            nested_rows += static_cast<double>(it->second.rows());
        }
        if (auto it = tables.find(AsciiToLower(src.table));
            it != tables.end() &&
            (it->second.sharded() || !it->second.hash_keys().empty()) &&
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
    VisitExpr(s.Qualify());
    for (const auto& [_, cte] : s.WithQueries()) {
      VisitOpt(cte);
    }
    for (const auto& u : s.UnionAll()) {
      VisitOpt(u);
    }
  }
};

// Keep parser spans instead of printing expressions or searching for table
// names. A nested FROM can legally bind the same name as the partition owner.
using Node = GoogleSqlAstNode;
struct Block {
  std::string source;
  std::unique_ptr<Node> ast;
  const Node* from{};
  const Node* select{};
  // Keep both lowerings alive until the distributed memo chooses a cut.
  struct Lowering {
    std::string projection;
    proto::QueryPlan plan;
  };
  Lowering partial, projected;
  bool rows_only{};
  size_t map_end{};
  std::vector<const Node*> paths;
  std::vector<const Node*> columns;
  void Tables(const Node& n) {
    if (n.kind == "TablePathExpression") paths.push_back(&n);
    if (n.kind == "Join" || n.kind == "FromClause")
      for (auto& child : n.children) Tables(*child);
  }
  bool Bind(const SelectStatement& stmt) {
    auto* q = ast->Child("Query");
    select = q ? q->Child("Select") : nullptr;
    if (!select || select->end > source.size() || select->Child("SelectAs"))
      return false;
    map_end = select->end;
    from = select->Child("FromClause");
    auto* list = select->Child("SelectList");
    if (!from || !list) return false;
    Tables(*from);
    columns = list->Children("SelectColumn");
    if (paths.size() != stmt.Sources().size() ||
        columns.size() != stmt.SelectList().size())
      return false;
    for (auto* path : paths) {
      auto* name = path->Child("PathExpression");
      if (!name || name->children.size() != 1 || name->start < from->start ||
          name->end > select->end)
        return false;
    }
    for (auto* col : columns)
      if (col->children.empty() || col->end > source.size()) return false;
    return true;
  }
  std::string Text(const Node& n) const {
    return source.substr(n.start, n.end - n.start);
  }
  std::string Map(size_t owner, const ScopeEntry& entry,
                  const std::string& projection, size_t end) const {
    auto& table = *paths[owner];
    auto& name = *table.Child("PathExpression");
    std::string replacement = QuoteIdent(ScanName(*entry.meta));
    if (!table.Child("Alias")) replacement += " AS " + QuoteIdent(entry.alias);
    return "SELECT " + projection + " " +
           source.substr(from->start, name.start - from->start) + replacement +
           source.substr(name.end, end - name.end);
  }
};

StatusOr<SelPtr> ParseBlock(const std::string& sql, Block& block) {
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
  block.source = parsed.source_sql.empty() ? sql : parsed.source_sql;
  block.ast = std::move(ast);
  return select ? StatusOr<SelPtr>(std::move(select)) : Inv("expected SELECT");
}

void BindLateProjection(const SelPtr& stmt,
                        const FlockPlanner::TableMap& tables,
                        const RefScanner& scan, Block& block) {
  const auto& sql = block.source;
  // A non-decomposable aggregate may still distribute the entire FROM
  // and WHERE. Preserve the original aggregate (including DISTINCT)
  // and its argument types by projecting only the referenced columns.
  // For an unqualified namespace use the original SQL above the cut.
  if (!stmt->Distinct() && !stmt->Having() && !stmt->Qualify() &&
      stmt->WithQueries().empty() && stmt->UnionAll().empty() &&
      !stmt->IsGroupByAll() && !stmt->WithTies() && !scan.has_star) {
    std::vector<ScopeEntry> scope;
    std::set<std::string> needed;
    auto collect = [&](const Expression& e) {
      if (!e || HasSubquery(e)) return false;
      for (const auto& col : e->TouchedColumns()) {
        if (col.name == "*") continue;
        if (!col.schema.empty()) return false;
        auto resolved = ResolveCol(col, scope);
        if (!resolved.HasValue()) return false;
        needed.insert(resolved.Value().col);
      }
      return true;
    };
    if (BuildTableScope(stmt->Sources(), tables, &scope).ok() &&
        std::ranges::all_of(
            stmt->SelectList(),
            [&](const auto& it) { return collect(it.expression); }) &&
        std::ranges::all_of(stmt->GroupBy(), collect) &&
        std::ranges::all_of(
            stmt->OrderBy(),
            [&](const auto& term) {
              return (!term.expression ||
                      std::ranges::all_of(
                          term.expression->TouchedColumns(),
                          [](const auto& c) { return c.schema.empty(); })) &&
                     ResolveSelectOrdinal(term, stmt->SelectList()) != 0;
            }) &&
        !needed.empty()) {
      auto* group = block.select->Child("GroupBy");
      if (group) block.map_end = group->start;
      auto projected =
          InitPlan(sql, scan.drive_meta->name(), "partitioned-project");
      for (auto& name : needed) AddField(&projected, "", name, name);
      projected.set_reduce_sql(block.source.substr(0, block.from->start) +
                               " FROM " + kExchangeTable + " " +
                               block.source.substr(block.map_end));
      block.projected = {JoinWith(needed, ", ", QuoteIdent),
                         std::move(projected)};
    }
  }
}

// Split only at the outer query boundary. Joins and correlated expressions
// remain visible to the ordinary local optimizer, including its decorrelator.
StatusOr<proto::QueryPlan> PlanBlock(const std::string& sql,
                                     const SelectStatement& stmt,
                                     const FlockPlanner::TableMap& tables,
                                     const PlannerOptions& options,
                                     const RefScanner& scan, Block& block) {
  auto& partial = block.partial;
  auto& projected = block.projected;
  const bool rows_only = block.rows_only;
  cascades::ReductionSpec spec;
  auto& f = spec.fragment.emplace();
  f.nested_rows = scan.nested_rows;
  std::vector<ScopeEntry> scope;
  const bool legal =
      (!partial.projection.empty() || !projected.projection.empty()) &&
      scan.stable && BuildTableScope(stmt.Sources(), tables, &scope).ok();
  double largest = 0;
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    auto it = tables.find(AsciiToLower(stmt.Sources()[i].table));
    if (it == tables.end()) continue;
    const auto& m = it->second;
    double rows = static_cast<double>(m.rows());
    f.input_rows += rows;
    largest = std::max(largest, rows);
    if (legal && (m.sharded() || !m.hash_keys().empty()))
      f.owners.push_back({i, rows});
  }
  f.partial = !partial.projection.empty();
  spec.state_bytes = 8. * std::max(1, partial.plan.fields_size());
  f.projected_bytes = 8. * projected.plan.fields_size();
  // Use the same filter prior as the distributed join search when the
  // outer predicate has no measured selectivity.
  f.projected_rows = largest * (stmt.WhereClause() ? 0.25 : 1.);
  spec.groups = rows_only ? f.projected_rows : 1;
  spec.rows_only = rows_only;
  if (!rows_only)
    for (const auto& g : stmt.GroupBy()) {
      double ndv = std::sqrt(largest);
      if (legal && g && g->Type() == T::kColumnValue) {
        auto col = ResolveCol(g->AsColumnValue().GetColumnName(), scope);
        if (col.HasValue()) {
          const auto& key = col.Value();
          const auto& counts = scope[key.scope_idx].meta->distinct_counts();
          if (counts.contains(key.col))
            ndv = static_cast<double>(counts.at(key.col));
          if (const auto& types = scope[key.scope_idx].meta->column_types();
              types.contains(key.col) && types.at(key.col) == "S")
            spec.state_bytes += 24;
        }
      }
      spec.groups = std::min(largest, spec.groups * ndv);
    }
  const auto& m = *scan.drive_meta;
  auto in = InputFor({m.name(), &m}, {m.columns().begin(), m.columns().end()},
                     m.columns(0));
  ASSIGN_OR_RETURN(cascades::ExchangeChoice, choice,
                   cascades::OptimizeDistributedReduction(
                       in, options.world_size, spec, stmt.SelectList()));
  proto::QueryPlan plan;
  if (choice.owner) {
    const bool early = choice.reduction == cascades::Reduction::kPartial;
    auto& lowering = early ? partial : projected;
    auto& src = scope[*choice.owner];
    plan = std::move(lowering.plan);
    plan.set_drive_table(src.meta->name());
    plan.set_map_sql(block.Map(*choice.owner, src, lowering.projection,
                               early ? block.select->end : block.map_end));
  } else
    plan = InitPlan(sql, m.name(), "snapshot-local");
  plan.set_strategy(choice.rule);
  EncodeChoice(choice, 1, plan.mutable_group_exchange());
  plan.mutable_group_exchange()->clear_build();
  return plan;
}

// Use the same expression typing as local execution. A partial integer sum
// could overflow before a cancelling contribution from another partition.
bool FloatingArgument(const Expression& arg,
                      const std::vector<ScopeEntry>& scope) {
  if (!arg || HasSubquery(arg)) return false;
  std::vector<Column> cols;
  for (const auto& ref : arg->TouchedColumns()) {
    auto resolved = ResolveCol(ref, scope);
    if (!resolved.HasValue()) return false;
    const auto& c = resolved.Value();
    auto& types = scope[c.scope_idx].meta->value_types();
    if (!types.contains(c.col)) return false;
    ColumnName name(c.alias, c.col);
    if (std::ranges::none_of(
            cols, [&](const auto& col) { return col.Name() == name; }))
      cols.emplace_back(name, static_cast<ValueType>(types.at(c.col)));
  }
  try {
    return arg->ResultType(Schema("", std::move(cols))).GetType() == T::kDouble;
  } catch (const std::runtime_error&) {
    // Unbound expressions still go through the original SQL binder.
    return false;
  }
}

StatusOr<bool> TryCompileReduction(const std::string& sql,
                                   const SelectStatement& stmt,
                                   const SelectSource& drive_src,
                                   const proto::TableMeta& drive_meta,
                                   const FlockPlanner::TableMap& tables,
                                   const PlannerOptions& options,
                                   proto::QueryPlan* out_plan, Block* block) {
  std::vector<ScopeEntry> scope;
  if (stmt.WithTies() || stmt.IsGroupByAll() || stmt.Distinct() ||
      stmt.Having() || stmt.Qualify() || !stmt.WithQueries().empty() ||
      !stmt.UnionAll().empty() || (!block && HasSubquery(stmt.WhereClause())) ||
      !BuildTableScope(stmt.Sources(), tables, &scope).ok()) {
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
  std::string map_cols, red_cols, red_gb;
  auto add_col = [](std::string& dst, std::string_view v) {
    if (!dst.empty()) {
      dst += ", ";
    }
    dst += v;
  };
  const bool project =
      block && stmt.GroupBy().empty() &&
      std::ranges::all_of(stmt.SelectList(), [](const auto& item) {
        return item.expression && item.expression->Type() == T::kColumnValue;
      });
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
        resolve(expr, &rc) && (project || git != gkeys.end())) {
      if (!project) {
        git->second = true;
        add_col(red_gb, lbl);
      }
      add_col(map_cols, FormatSqlExpr(expr) + " AS " + lbl);
      add_col(red_cols, lbl);
      AddField(&plan, rc.table, rc.col, lbl);
      if (i == 0) {
        first_is_key = true;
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
    const bool avg = block && kind == A::kAvg;
    if ((!avg && fn == nullptr) || agg.Distinct() || agg.NeedsGroupContext() ||
        agg.HasInnerGroupBy() || agg.HasWhereFilter() ||
        (!is_star && !block && !resolve(agg.Child(), &rc))) {
      return false;
    }
    if (block) {
      auto& call = *block->columns[i]->children.front();
      if (call.kind != "FunctionCall" || call.children.size() != 2)
        return false;
      if (!is_star) resolve(agg.Child(), &rc);
      if ((avg || kind == A::kSum) && !FloatingArgument(agg.Child(), scope))
        return false;
      if (avg) {
        // AVG is a pair of states. Never average the per-rank averages.
        auto arg = block->Text(*call.children[1]);
        add_col(map_cols, "SUM(" + arg + ") AS " + lbl + ", COUNT(" + arg +
                              ") AS " + lbl + "n");
        add_col(red_cols, "SUM(" + lbl + ") / NULLIF(SUM(" + lbl + "n), 0)");
        AddField(&plan, rc.table, rc.col, lbl);
        AddField(&plan, rc.table, rc.col, lbl + "n");
        ++n_aggs;
        continue;
      }
      add_col(map_cols, block->Text(call) + " AS " + lbl);
    } else {
      add_col(map_cols, std::string(fn) + "(" +
                            (is_star ? "*" : agg.Child()->ToString()) +
                            ") AS " + lbl);
    }
    add_col(red_cols,
            std::string(kind == A::kCount ? "SUM" : fn) + "(" + lbl + ")");
    AddField(&plan, rc.col.empty() ? "-" : rc.table,
             rc.col.empty() ? "-" : rc.col, lbl);
    second_is_cstar |= (i == 1 && is_star);
    ++n_aggs;
  }
  if (!project && !n_aggs && (!block || gkeys.empty())) return false;
  // A group key need not appear in SELECT. It still identifies states in
  // the global merge, including when different groups project equal values.
  for (const auto& g : stmt.GroupBy()) {
    auto& present = gkeys.at(AsciiToLower(g->ToString()));
    if (present) continue;
    if (!block) return false;
    ResolvedCol rc;
    if (!resolve(g, &rc)) return false;
    std::string lbl = "tlhidden" + std::to_string(plan.fields_size());
    add_col(red_gb, lbl);
    add_col(map_cols, FormatSqlExpr(g) + " AS " + lbl);
    AddField(&plan, rc.table, rc.col, lbl);
    present = true;
  }
  std::string scan_key;
  uint64_t prefix = 0;
  const bool bounded =
      !stmt.OrderBy().empty() && stmt.HasLimit() && stmt.Limit() > 0 &&
      stmt.Limit() <= std::numeric_limits<size_t>::max() - stmt.Offset();
  if (bounded) prefix = stmt.Limit() + stmt.Offset();
  if (!block && stmt.Sources().size() == 1) {
    std::vector<std::string> cols;
    for (const auto& field : plan.fields()) {
      if (field.column() != "-" && !HasKey(cols, field.column()))
        cols.push_back(field.column());
    }
    if (cols.empty()) cols.push_back(drive_meta.columns(0));
    if (stmt.GroupBy().size() == 1) {
      ResolvedCol key;
      if (!resolve(stmt.GroupBy().front(), &key)) return false;
      scan_key = key.col;
      for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
        if (stmt.SelectList()[i].expression->Type() == T::kColumnValue) {
          plan.set_group_key_slot(static_cast<uint32_t>(i));
          break;
        }
      }
    }
    auto input = InputFor(scope.front(), cols,
                          scan_key.empty() ? cols.front() : scan_key);
    cascades::ReductionSpec spec;
    spec.state_bytes = 8. * n_aggs;
    for (const auto& g : stmt.GroupBy()) {
      ResolvedCol key;
      if (!resolve(g, &key)) return false;
      spec.state_bytes += InputFor(scope.front(), {key.col}, key.col).row_bytes;
    }
    spec.groups = stmt.GroupBy().empty() ? 1 : input.rows;
    if (!scan_key.empty()) {
      spec.groups =
          drive_meta.distinct_counts().contains(scan_key)
              ? std::min(input.rows,
                         static_cast<double>(
                             drive_meta.distinct_counts().at(scan_key)))
              : std::sqrt(input.rows);
    }
    spec.partitionable =
        !scan_key.empty() && (bounded || (stmt.OrderBy().empty() &&
                                          !stmt.HasLimit() && !stmt.Offset()));
    spec.prefix = prefix;
    spec.threshold =
        bounded && stmt.SelectList().size() == 2 && first_is_key &&
        second_is_cstar && stmt.OrderBy().size() == 1 &&
        !stmt.OrderBy()[0].ascending &&
        prefix <= std::numeric_limits<uint32_t>::max() &&
        ResolveSelectOrdinal(stmt.OrderBy()[0], stmt.SelectList()) == 2;
    spec.force_threshold = spec.threshold && options.count_threshold;
    spec.force_shuffle = bounded && spec.partitionable && input.hashable &&
                         options.group_shuffle;
    ASSIGN_OR_RETURN(cascades::ExchangeChoice, choice,
                     cascades::OptimizeDistributedReduction(
                         input, options.world_size, spec, stmt.SelectList()));
    EncodeChoice(choice, 1, plan.mutable_group_exchange());
    plan.mutable_group_exchange()->clear_build();
    if (choice.reduction == cascades::Reduction::kFinal) {
      *out_plan->mutable_group_exchange() = plan.group_exchange();
      return false;
    }
    if (choice.reduction == cascades::Reduction::kThreshold) {
      plan.set_strategy("count-threshold-top-k");
      plan.set_count_threshold_limit(static_cast<uint32_t>(prefix));
    } else if (choice.motion[0] != cascades::Motion::kGather) {
      plan.set_strategy(bounded ? (choice.motion[0] == cascades::Motion::kLocal
                                       ? "colocated-top-k"
                                       : "hash-shuffle-top-k")
                                : "group-" + choice.rule);
    }
  }
  std::string map_sql;
  if (!block) {
    map_sql = "SELECT " + map_cols + " FROM ";
    for (size_t i = 0; i < stmt.Sources().size(); ++i) {
      const auto& src = stmt.Sources()[i];
      map_sql += (i == 0 ? ""
                         : (src.join_type == JoinType::kInner ? " INNER JOIN "
                                                              : ", "));
      const bool is_drive = IdentifierEquals(src.table, drive_src.table) &&
                            IdentifierEquals(src.alias, drive_src.alias);
      map_sql +=
          QuoteIdent(is_drive ? ScanName(drive_meta, scan_key) : src.table) +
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
  }
  std::string red_sql = "SELECT " + red_cols + " FROM " + kExchangeTable;
  if (!red_gb.empty()) {
    red_sql += " GROUP BY " + red_gb;
  }
  const auto order_start = red_sql.size();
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
      if (stmt.OrderBy()[i].nulls_first)
        red_sql +=
            *stmt.OrderBy()[i].nulls_first ? " NULLS FIRST" : " NULLS LAST";
    }
  }
  if (prefix && plan.has_group_exchange()) {
    const auto limit = " LIMIT " + std::to_string(prefix);
    if (plan.group_exchange().probe() == proto::SHUFFLE)
      plan.set_local_reduce_sql(red_sql + limit);
    if (plan.group_exchange().probe() == proto::LOCAL)
      map_sql += red_sql.substr(order_start) + limit;
  }
  if (stmt.HasLimit()) {
    red_sql += " LIMIT " + std::to_string(stmt.Limit());
  }
  if (stmt.Offset() > 0) {
    red_sql += " OFFSET " + std::to_string(stmt.Offset());
  }
  plan.set_map_sql(std::move(map_sql));
  plan.set_reduce_sql(std::move(red_sql));
  if (block) {
    block->rows_only = project;
    auto& out = project ? block->projected : block->partial;
    out = {std::move(map_cols), std::move(plan)};
  } else
    *out_plan = std::move(plan);
  return true;
}

StatusOr<proto::QueryPlan> BindJoin(const std::string& sql, const SelPtr& stmt,
                                    const FlockPlanner::TableMap& tables,
                                    const PlannerOptions& options) {
  std::vector<ScopeEntry> scope;
  RETURN_IF_FAIL(BindScope(stmt, tables, 2, 2, "expected two tables", &scope));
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

  const bool count_only = stmt->SelectList().size() == 1 &&
                          IsCountStar(stmt->SelectList().front().expression);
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

  const std::vector inputs{InputFor(scope[0], cols[0], cols[0].front()),
                           InputFor(scope[1], cols[1], cols[1].front())};
  ASSIGN_OR_RETURN(
      cascades::ExchangeChoice, choice,
      cascades::OptimizeDistributedJoin(
          {inputs, options.world_size, options.broadcast_budget_bytes}));
  const size_t build_idx = choice.build, probe_idx = 1 - build_idx;
  const auto &bm = *scope[build_idx].meta, &pm = *scope[probe_idx].meta;
  // Without ON, the WHERE itself was consumed as the equijoin key.
  ASSIGN_OR_RETURN(
      ScanFilters, side_preds,
      JoinFilters(stmt->Sources()[1].join_condition ? stmt->WhereClause()
                                                    : Expression{},
                  scope, probe_idx));
  proto::QueryPlan plan = InitPlan(sql, pm.name(), "shards-join");
  auto* jp = plan.mutable_join_plan();
  jp->set_build_table(bm.name());
  jp->set_probe_table(pm.name());
  auto scan = [&](size_t i) {
    return BuildScanSql(ScanName(*scope[i].meta, inputs[i].key), scope[i].alias,
                        cols[i], side_preds[i]);
  };
  jp->set_build_sql(scan(build_idx));
  jp->set_probe_sql(scan(probe_idx));
  EncodeChoice(choice, build_idx, jp->mutable_exchange());
  jp->set_count_only(count_only);
  const double estimate =
      inputs[build_idx].build_row_bytes * inputs[build_idx].rows;
  jp->set_estimated_build_bytes(estimate >= static_cast<double>(UINT64_MAX)
                                    ? UINT64_MAX
                                    : static_cast<uint64_t>(estimate));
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

StatusOr<proto::QueryPlan> BindTransfer(const std::string& sql,
                                        const SelPtr& stmt,
                                        const FlockPlanner::TableMap& tables,
                                        const PlannerOptions& options) {
  std::vector<ScopeEntry> scope;
  RETURN_IF_FAIL(BindScope(stmt, tables, 2, std::numeric_limits<size_t>::max(),
                           "expected two or more tables", &scope));
  proto::QueryPlan plan =
      InitPlan(sql, scope[0].meta->name(), "sharded-transfer");
  auto* tp = plan.mutable_transfer_plan();
  tp->set_root_alias(scope[0].alias);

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
    RETURN_IF_FAIL(
        Require(p.scope_idx < i && c.scope_idx == i &&
                    HasKey(scope[p.scope_idx].meta->integer_columns(), p.col) &&
                    HasKey(scope[c.scope_idx].meta->integer_columns(), c.col),
                "transfer requires a prior parent and signed INT64 keys"));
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
                "expected decomposable aggregate"));
    const auto& agg = item.expression->AsAggregateExpression();
    if (agg.Distinct() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
        agg.HasInnerGroupBy()) {
      return Status::kNotImplemented;
    }
    auto* ta = tp->add_aggregates();
    switch (agg.GetType()) {
      case A::kCount:
        ta->set_kind("count");
        break;
      case A::kMin:
        ta->set_kind("min");
        break;
      case A::kMax:
        ta->set_kind("max");
        break;
      case A::kSum:
        ta->set_kind("sum");
        break;
      default:
        return Status::kNotImplemented;
    }
    if (IsCountStar(item.expression)) continue;
    if (!agg.Child() || agg.Child()->Type() != T::kColumnValue)
      return Status::kNotImplemented;
    ASSIGN_OR_RETURN(
        ResolvedCol, sc,
        ResolveCol(agg.Child()->AsColumnValue().GetColumnName(), scope));
    if (agg.GetType() != A::kSum &&
        !HasKey(scope[sc.scope_idx].meta->integer_columns(), sc.col))
      return Status::kNotImplemented;
    ta->set_alias(sc.alias);
    ta->set_column(sc.col);
    add_col(sc.alias, sc.col);
  }

  ASSIGN_OR_RETURN(ScanFilters, filters,
                   JoinFilters(stmt->WhereClause(), scope, 0));
  cascades::DistributedStage stage;
  using Mode = cascades::TransferMode;
  if (options.transfer_mode == "auto")
    stage.transfer = Mode::kAuto;
  else if (options.transfer_mode == "forward")
    stage.transfer = Mode::kForward;
  else if (options.transfer_mode == "both")
    stage.transfer = Mode::kBoth;
  else if (options.transfer_mode != "off")
    return Inv("invalid transfer mode");
  stage.aggregates = tp->aggregates_size();
  // Aggregates are bound to columns here. Only exact equality classes
  // can be used to represent multiple identical aggregate inputs.
  stage.aggregate_operands.emplace();
  for (const auto& agg : tp->aggregates()) {
    if (agg.column().empty()) continue;
    auto src = std::ranges::find(scope, agg.alias(), &ScopeEntry::alias);
    if (src == scope.end() ||
        !HasKey(src->meta->integer_columns(), agg.column())) {
      stage.aggregate_operands.reset();
      break;
    }
    const auto& ndv = src->meta->distinct_counts();
    using Use = cascades::AggregateUse;
    auto use = agg.kind() == "sum"   ? Use::kSum
               : agg.kind() == "min" ? Use::kMin
               : agg.kind() == "max" ? Use::kMax
                                     : Use::kCount;
    stage.aggregate_operands->push_back(
        {ColumnName(agg.alias(), agg.column()),
         ndv.contains(agg.column()) ? static_cast<double>(ndv.at(agg.column()))
                                    : 0.,
         use});
  }
  stage.inputs.reserve(scope.size());
  stage.ranks = options.world_size;
  stage.broadcast_budget = options.broadcast_budget_bytes;
  for (size_t i = 0; i < scope.size(); ++i) {
    const auto& e = scope[i];
    auto& cols = needed_cols[e.alias];
    if (cols.empty() && e.meta->columns_size() > 0) {
      cols.push_back(e.meta->columns(0));
    }
    auto& sl = (*tp->mutable_columns())[e.alias];
    for (const auto& c : cols) {
      sl.add_items(c);
    }
    std::string key =
        i == 0 ? tp->edges(0).parent_col() : tp->edges(i - 1).child_col();
    auto input = InputFor(e, cols, key);
    if (!filters[i].empty()) input.selectivity = 0.25;
    input.hash_keys.assign(e.meta->hash_keys().begin(),
                           e.meta->hash_keys().end());
    stage.inputs.push_back(std::move(input));
    if (i) {
      const auto& edge = tp->edges(i - 1);
      auto parent =
          std::ranges::find(scope, edge.parent_alias(), &ScopeEntry::alias);
      auto ndv = [](const auto& table, const auto& col) -> double {
        const auto& counts = table.meta->distinct_counts();
        return counts.contains(col) ? static_cast<double>(counts.at(col)) : 0;
      };
      stage.edges.push_back({static_cast<size_t>(parent - scope.begin()), i,
                             edge.parent_col(), edge.child_col(),
                             ndv(*parent, edge.parent_col()),
                             ndv(e, edge.child_col())});
    }
  }
  ASSIGN_OR_RETURN(cascades::DistributedTree, tree,
                   cascades::OptimizeDistributedTree(std::move(stage)));
  for (size_t i = 0; i < scope.size(); ++i) {
    const auto& e = scope[i];
    (*tp->mutable_scans())[e.alias] =
        BuildScanSql(ScanName(*e.meta, tree.scan_keys[i]), e.alias,
                     needed_cols.at(e.alias), filters[i]);
  }
  const auto mode = tree.steps.back().exchange.transfer;
  tp->set_mode(mode == Mode::kBoth      ? "both"
               : mode == Mode::kForward ? "forward"
                                        : "off");
  for (const auto& step : tree.steps) {
    tp->add_join_order(static_cast<uint32_t>(step.edge));
    EncodeChoice(step.exchange, 1,
                 tp->mutable_edges(step.edge)->mutable_exchange());
  }
  return plan;
}

// An attached rank can contain a separately populated shard. In that
// case the base table need not represent the data assigned to this rank.
bool LocalSnapshot(const FlockPlanner::TableMap& tables,
                   const PlannerOptions& options) {
  return options.world_size == 1 &&
         std::ranges::none_of(tables, [](const auto& t) {
           return t.second.sharded() || !t.second.hash_keys().empty();
         });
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

StatusOr<SelPtr> FlockPlanner::ParseSelect(const std::string& sql) {
  Block block;
  return ParseBlock(sql, block);
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileCatalogPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  // No distributed binding for a single owner. The executing rank checks
  // the statement kind with the same parser cache used by SqlEngine.
  if (LocalSnapshot(tables, options))
    return InitPlan(sql, "", "snapshot-local");
  Block block;
  ASSIGN_OR_RETURN(SelPtr, stmt, ParseBlock(sql, block));
  if (stmt->Sources().size() >= 2 && !stmt->SelectList().empty() &&
      stmt->SelectList().front().expression &&
      stmt->SelectList().front().expression->Type() == T::kAggregateExp) {
    auto transfer = BindTransfer(sql, stmt, tables, options);
    if (transfer.HasValue() ||
        (transfer.GetStatus().GetCode() != StatusCode::kInvalidArgument &&
         transfer.GetStatus().GetCode() != StatusCode::kNotImplemented))
      return transfer;
  }
  if (stmt->Sources().size() == 2) {
    auto join = BindJoin(sql, stmt, tables, options);
    if (join.HasValue() ||
        join.GetStatus().GetCode() != StatusCode::kInvalidArgument)
      return join;
  }
  RefScanner scan{tables};
  scan.Visit(*stmt);
  RETURN_IF_FAIL(
      Require(scan.drive_meta != nullptr && scan.drive_src != nullptr,
              "no partitionable table"));
  bool complex =
      scan.nested || stmt->Sources().size() > 1 || stmt->GroupBy().size() > 1;
  for (const auto& item : stmt->SelectList()) {
    if (!item.expression || item.expression->Type() != T::kAggregateExp)
      continue;
    auto& agg = item.expression->AsAggregateExpression();
    complex |= agg.GetType() == A::kAvg ||
               (agg.Child() && agg.Child()->Type() != T::kColumnValue);
  }
  const bool snapshot =
      complex && std::ranges::all_of(tables, [](const auto& entry) {
        return entry.second.full_snapshot();
      });
  const bool can_split =
      snapshot && block.Bind(*stmt) && stmt->GroupByOrdinals().empty();
  proto::QueryPlan plan;
  if (!snapshot || can_split) {
    ASSIGN_OR_RETURN(bool, partial,
                     TryCompileReduction(sql, *stmt, *scan.drive_src,
                                         *scan.drive_meta, tables, options,
                                         &plan, can_split ? &block : nullptr));
    if (partial && !snapshot) {
      return plan;
    }
  }
  if (snapshot) {
    if (can_split && !block.rows_only)
      BindLateProjection(stmt, tables, scan, block);
    return PlanBlock(sql, *stmt, tables, options, scan, block);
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
  auto raw = InitPlan(sql, scan.drive_meta->name(), "partitioned-scan");
  if (plan.has_group_exchange()) {
    raw.mutable_group_exchange()->Swap(plan.mutable_group_exchange());
    if (raw.group_exchange().probe() == proto::SHUFFLE) {
      const auto& key =
          stmt->GroupBy().front()->AsColumnValue().GetColumnName().name;
      auto it = std::ranges::find_if(
          used_cols, [&](const auto& c) { return IdentifierEquals(key, c); });
      if (it == used_cols.end()) return Inv("missing shuffle key");
      raw.set_group_key_slot(static_cast<uint32_t>(it - used_cols.begin()));
    }
  }
  plan = std::move(raw);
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
    // Only plain projections commute with local truncation. In particular,
    // a window nested anywhere in a SELECT expression needs the full input.
    top_k =
        !stmt->WithTies() && !stmt->IsGroupByAll() &&
        stmt->Limit() <= std::numeric_limits<size_t>::max() - stmt->Offset() &&
        std::ranges::all_of(stmt->SelectList(),
                            [](const SelectItem& item) {
                              return item.expression &&
                                     item.expression->Type() == T::kColumnValue;
                            }) &&
        pushed.size() == conjuncts.size() && stmt->HasLimit() &&
        stmt->Limit() > 0 && !stmt->OrderBy().empty() &&
        stmt->GroupBy().empty() && !stmt->Having() && !stmt->Distinct() &&
        !stmt->Qualify() &&
        std::ranges::all_of(stmt->OrderBy(), [&](const OrderByTerm& t) {
          return !t.nulls_first.has_value() && t.expression &&
                 t.expression->Type() == TypeTag::kColumnValue &&
                 HasColumn(*scan.drive_meta,
                           t.expression->AsColumnValue().GetColumnName().name);
        });
  }
  std::string map_sql =
      BuildScanSql(ScanName(*scan.drive_meta), alias, used_cols, pushed);
  if (top_k) {
    auto input =
        InputFor({alias, scan.drive_meta}, used_cols, used_cols.front());
    cascades::ReductionSpec spec{.groups = input.rows,
                                 .state_bytes = input.row_bytes,
                                 .prefix = stmt->Limit() + stmt->Offset(),
                                 .rows_only = true};
    std::vector<NamedExpression> keys;
    for (const auto& term : stmt->OrderBy()) {
      keys.emplace_back("", term.expression);
      spec.ascending.push_back(term.ascending);
    }
    ASSIGN_OR_RETURN(cascades::ExchangeChoice, choice,
                     cascades::OptimizeDistributedReduction(
                         input, options.world_size, spec, keys));
    EncodeChoice(choice, 1, plan.mutable_group_exchange());
    plan.mutable_group_exchange()->clear_build();
    top_k = choice.reduction == cascades::Reduction::kLocalTopK;
  }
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
  if (plan.has_group_exchange() &&
      plan.group_exchange().probe() == proto::SHUFFLE)
    plan.set_strategy("group-shuffle-final");
  plan.set_map_sql(std::move(map_sql));
  return plan;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileJoinPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  if (LocalSnapshot(tables, options))
    return InitPlan(sql, "", "snapshot-local");
  ASSIGN_OR_RETURN(SelPtr, stmt, ParseSelect(sql));
  if (std::ranges::any_of(stmt->SelectList(), [](const SelectItem& item) {
        return item.expression && item.expression->Type() == T::kAggregateExp &&
               !IsCountStar(item.expression);
      }))
    return CompileCatalogPlan(sql, tables, options);
  return BindJoin(sql, stmt, tables, options);
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileTransferPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  if (LocalSnapshot(tables, options))
    return InitPlan(sql, "", "snapshot-local");
  ASSIGN_OR_RETURN(SelPtr, stmt, ParseSelect(sql));
  auto bound = BindTransfer(sql, stmt, tables, options);
  if (!bound.HasValue() &&
      bound.GetStatus().GetCode() == StatusCode::kNotImplemented)
    return CompileCatalogPlan(sql, tables, options);
  return bound;
}

StatusOr<std::unique_ptr<Database>> FlockPlanner::BuildShardedDatabase(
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
  DbPtr source;
  if (world_size != 1) {
    ASSIGN_OR_RETURN(DbPtr, opened, Database::Create(source_prefix.string()));
    source = std::move(opened);
  }
  ASSIGN_OR_RETURN(DbPtr, target, Database::Create(target_prefix.string()));
  Database& input = source ? *source : *target;
  for (const auto& t : shard_tables) {
    RETURN_IF_FAIL(AddShard(*target, input, t, rank, world_size));
  }
  for (const auto& [t, key] : key_shards) {
    RETURN_IF_FAIL(AddShard(*target, input, t, rank, world_size, key));
  }
  if (world_size != 1)
    RETURN_IF_FAIL(target->WriteCheckpoint(false).GetStatus());
  return target;
}

}  // namespace tinylamb::flock
