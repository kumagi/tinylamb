// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_planner.hpp"

#include <algorithm>
#include <cctype>
#include <filesystem>
#include <set>
#include <sstream>
#include <string>
#include <string_view>

#include "cloud/flock/catalog_worker.hpp"
#include "common/constants.hpp"
#include "common/status_or.hpp"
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

std::string ToLower(std::string_view s) {
  std::string out(s);
  std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return out;
}

std::string QuoteIdent(std::string_view id) {
  std::string out;
  out.reserve(id.size() + 2);
  out.push_back('`');
  for (char c : id) {
    if (c == '\\' || c == '`') {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  out.push_back('`');
  return out;
}

// Find and replace the first SQL table identifier occurrence in a FROM / JOIN
// clause (including comma-separated table lists and subqueries).
StatusOr<std::string> ReplaceTableInSql(const std::string& sql,
                                        const std::string& target_table,
                                        const std::string& alias,
                                        const std::string& replacement_table) {
  const std::string lower_sql = ToLower(sql);
  const std::string lower_target = ToLower(target_table);
  auto is_ident_char = [](char c) {
    return std::isalnum(static_cast<unsigned char>(c)) || c == '_';
  };
  auto is_clause_end = [](const std::string& w) {
    return w == "where" || w == "group" || w == "order" || w == "having" ||
           w == "limit" || w == "offset" || w == "union" || w == "intersect" ||
           w == "except" || w == "qualify" || w == "window" || w == "select" ||
           w == "set" || w == "values";
  };
  std::vector<bool> in_from_stack{false};
  bool expect_table = false;
  size_t i = 0;
  while (i < lower_sql.size()) {
    char c = lower_sql[i];
    if (c == '\'') {
      ++i;
      while (i < lower_sql.size()) {
        if (lower_sql[i] == '\\' && i + 1 < lower_sql.size()) {
          i += 2;
          continue;
        }
        if (lower_sql[i] == '\'') {
          ++i;
          break;
        }
        ++i;
      }
      continue;
    }
    if (std::isspace(static_cast<unsigned char>(c)) != 0) {
      ++i;
      continue;
    }
    if (c == '(') {
      in_from_stack.push_back(false);
      expect_table = false;
      ++i;
      continue;
    }
    if (c == ')') {
      if (in_from_stack.size() > 1) {
        in_from_stack.pop_back();
      }
      expect_table = false;
      ++i;
      continue;
    }
    if (c == ',') {
      if (in_from_stack.back()) {
        expect_table = true;
      }
      ++i;
      continue;
    }
    if (c == '`' || is_ident_char(c)) {
      size_t token_start = i;
      bool backticked = false;
      if (c == '`') {
        backticked = true;
        ++i;
      }
      size_t name_start = i;
      while (i < lower_sql.size() && is_ident_char(lower_sql[i])) {
        ++i;
      }
      std::string word = lower_sql.substr(name_start, i - name_start);
      if (backticked && i < lower_sql.size() && lower_sql[i] == '`') {
        ++i;
      }
      size_t token_end = i;
      if (!backticked && word == "from") {
        in_from_stack.back() = true;
        expect_table = true;
        continue;
      }
      if (!backticked && word == "join") {
        expect_table = true;
        continue;
      }
      if (!backticked && is_clause_end(word)) {
        in_from_stack.back() = false;
        expect_table = false;
        continue;
      }
      if (expect_table) {
        expect_table = false;
        if (word == lower_target) {
          size_t look = token_end;
          while (look < lower_sql.size() &&
                 (std::isspace(static_cast<unsigned char>(lower_sql[look])) !=
                  0)) {
            ++look;
          }
          const bool has_alias =
              (!alias.empty() && ToLower(alias) != lower_target) ||
              (look + 2 <= lower_sql.size() &&
               lower_sql.compare(look, 2, "as") == 0 &&
               (look + 2 == lower_sql.size() ||
                !is_ident_char(lower_sql[look + 2])));
          std::string repl = replacement_table;
          if (!has_alias) {
            repl += " AS " + QuoteIdent(alias.empty() ? target_table : alias);
          }
          return sql.substr(0, token_start) + repl + sql.substr(token_end);
        }
      }
      continue;
    }
    ++i;
  }
  return StatusError(
      StatusCode::kNotExists,
      "could not locate physical table '" + target_table + "' in SQL");
}

void CollectSelectColumns(const SelectStatement& stmt,
                          std::set<std::string>& names, bool& has_star);

void CollectReferencedColumns(const Expression& expr,
                              std::set<std::string>& names, bool& has_star) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto& cn = expr->AsColumnValue().GetColumnName();
    if (cn.name == "*") {
      has_star = true;
    } else {
      names.insert(ToLower(cn.name));
    }
    return;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (agg.Child()) {
      // COUNT(*) does not require all columns.
      if (agg.GetType() == AggregationType::kCount &&
          agg.Child()->Type() == TypeTag::kColumnValue &&
          agg.Child()->AsColumnValue().GetColumnName().name == "*") {
        return;
      }
      CollectReferencedColumns(agg.Child(), names, has_star);
    }
    if (agg.WhereFilter()) {
      CollectReferencedColumns(agg.WhereFilter(), names, has_star);
    }
    return;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression();
    if (q.Test()) {
      CollectReferencedColumns(q.Test(), names, has_star);
    }
    if (q.Query()) {
      CollectSelectColumns(*q.Query(), names, has_star);
    }
    return;
  }
  for (const auto& child : ExpressionChildren(expr)) {
    CollectReferencedColumns(child, names, has_star);
  }
}

void CollectSelectColumns(const SelectStatement& stmt,
                          std::set<std::string>& names, bool& has_star) {
  for (const auto& item : stmt.SelectList()) {
    CollectReferencedColumns(item.expression, names, has_star);
  }
  CollectReferencedColumns(stmt.WhereClause(), names, has_star);
  for (const auto& src : stmt.Sources()) {
    CollectReferencedColumns(src.join_condition, names, has_star);
    if (src.query) {
      CollectSelectColumns(*src.query, names, has_star);
    }
  }
  for (const auto& g : stmt.GroupBy()) {
    CollectReferencedColumns(g, names, has_star);
  }
  CollectReferencedColumns(stmt.Having(), names, has_star);
  for (const auto& o : stmt.OrderBy()) {
    CollectReferencedColumns(o.expression, names, has_star);
  }
  for (const auto& [_, cte] : stmt.WithQueries()) {
    if (cte) {
      CollectSelectColumns(*cte, names, has_star);
    }
  }
  for (const auto& u : stmt.UnionAll()) {
    if (u) {
      CollectSelectColumns(*u, names, has_star);
    }
  }
}

std::string QuoteSqlString(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 2);
  out.push_back('\'');
  for (char c : s) {
    if (c == '\\' || c == '\'') {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

std::string FormatSqlExpr(const Expression& expr) {
  if (!expr) {
    return "";
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return "NULL";
      }
      if (v.IsInterval()) {
        return "INTERVAL " + v.AsString();
      }
      if (v.type == ValueType::kDate) {
        return "DATE " + QuoteSqlString(v.AsString());
      }
      if (v.type == ValueType::kVarChar) {
        return QuoteSqlString(v.AsStringView());
      }
      return v.AsString();
    }
    case TypeTag::kColumnValue: {
      const auto& cn = expr->AsColumnValue().GetColumnName();
      if (cn.name == "*") {
        return "*";
      }
      if (!cn.schema.empty()) {
        return QuoteIdent(cn.schema) + "." + QuoteIdent(cn.name);
      }
      return QuoteIdent(cn.name);
    }
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      return "(" + FormatSqlExpr(b.Left()) + " " +
             std::string(ToString(b.Op())) + " " + FormatSqlExpr(b.Right()) +
             ")";
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      const std::string c = FormatSqlExpr(u.Child());
      switch (u.Op()) {
        case UnaryOperation::kIsNull:
          return "(" + c + " IS NULL)";
        case UnaryOperation::kIsNotNull:
          return "(" + c + " IS NOT NULL)";
        case UnaryOperation::kIsTrue:
          return "(" + c + " IS TRUE)";
        case UnaryOperation::kIsNotTrue:
          return "(" + c + " IS NOT TRUE)";
        case UnaryOperation::kIsFalse:
          return "(" + c + " IS FALSE)";
        case UnaryOperation::kIsNotFalse:
          return "(" + c + " IS NOT FALSE)";
        case UnaryOperation::kNot:
          return "(NOT " + c + ")";
        case UnaryOperation::kMinus:
          return "(-" + c + ")";
        case UnaryOperation::kBitwiseNot:
          return "(~" + c + ")";
      }
      return expr->ToString();
    }
    case TypeTag::kFunctionCallExp: {
      const auto& f = expr->AsFunctionCallExpression();
      const auto& args = f.Args();
      if (ToLower(f.FuncName()) == "__between" && args.size() == 3) {
        return "(" + FormatSqlExpr(args[0]) + " BETWEEN " +
               FormatSqlExpr(args[1]) + " AND " + FormatSqlExpr(args[2]) + ")";
      }
      std::ostringstream ss;
      ss << f.FuncName() << "(";
      for (size_t i = 0; i < args.size(); ++i) {
        if (i > 0) {
          ss << ", ";
        }
        ss << FormatSqlExpr(args[i]);
      }
      ss << ")";
      return ss.str();
    }
    case TypeTag::kIntervalExp: {
      const auto& iv = expr->AsIntervalExpression();
      if (!iv.RawAmount().empty()) {
        return "INTERVAL " + QuoteSqlString(iv.RawAmount()) + " " + iv.Unit();
      }
      return "INTERVAL " + std::to_string(iv.Amount()) + " " + iv.Unit();
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      std::ostringstream ss;
      ss << "(" << FormatSqlExpr(in.child_) << " IN (";
      for (size_t i = 0; i < in.list_.size(); ++i) {
        if (i > 0) {
          ss << ", ";
        }
        ss << FormatSqlExpr(in.list_[i]);
      }
      ss << "))";
      return ss.str();
    }
    default:
      return expr->ToString();
  }
}

// Extract top-level AND conjuncts.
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

bool HasSubquery(const Expression& expr) {
  if (!expr) {
    return false;
  }
  return expr->Type() == TypeTag::kQueryExp ||
         std::ranges::any_of(ExpressionChildren(expr), HasSubquery);
}

bool IsShuffleKeyColumn(const proto::TableMeta& meta, const std::string& col) {
  const std::string lc = ToLower(col);
  return std::ranges::any_of(meta.shuffle_key_columns(), [&](const auto& key) {
    return ToLower(key) == lc;
  });
}

bool HasColumn(const proto::TableMeta& meta, const std::string& col,
               std::string* canonical = nullptr) {
  const std::string lc = ToLower(col);
  const auto& columns = meta.columns();
  const auto match = std::ranges::find_if(
      columns, [&](const auto& c) { return ToLower(c) == lc; });
  if (match == columns.end()) {
    return false;
  }
  if (canonical != nullptr) {
    *canonical = *match;
  }
  return true;
}

std::string FindColumnType(const proto::TableMeta& meta,
                           const std::string& col) {
  std::string canon;
  if (!HasColumn(meta, col, &canon)) {
    return "I";
  }
  auto it = meta.column_types().find(canon);
  return it != meta.column_types().end() ? it->second : "I";
}

// Attempt to compile a partial-aggregate / partial-join-aggregate plan.
bool TryCompilePartialAggregate(const std::string& sql,
                                const SelectStatement& stmt,
                                const SelectSource& drive_src,
                                const proto::TableMeta& drive_meta,
                                const FlockPlanner::TableMap& tables,
                                const PlannerOptions& options,
                                proto::QueryPlan* out_plan) {
  if (stmt.Distinct() || stmt.Having() || stmt.Qualify() ||
      !stmt.WithQueries().empty() || !stmt.UnionAll().empty() ||
      HasSubquery(stmt.WhereClause())) {
    return false;
  }
  // Verify all sources are physical tables with inner/cross joins.
  std::unordered_map<std::string, const proto::TableMeta*> scope_tables;
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    const auto& src = stmt.Sources()[i];
    if (src.query || src.table.empty() || HasSubquery(src.join_condition)) {
      return false;
    }
    if (i > 0 && src.join_type != JoinType::kInner &&
        src.join_type != JoinType::kCross) {
      return false;
    }
    auto it = tables.find(ToLower(src.table));
    if (it == tables.end()) {
      return false;
    }
    std::string alias = src.alias.empty() ? src.table : src.alias;
    scope_tables[ToLower(alias)] = &it->second;
  }

  auto resolve_col = [&](const Expression& expr, std::string* out_table,
                         std::string* out_col) -> bool {
    if (!expr || expr->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const auto& cn = expr->AsColumnValue().GetColumnName();
    if (cn.name == "*") {
      return false;
    }
    int matches = 0;
    for (const auto& [alias, meta] : scope_tables) {
      if (!cn.schema.empty() && ToLower(cn.schema) != alias) {
        continue;
      }
      std::string canon;
      if (HasColumn(*meta, cn.name, &canon)) {
        *out_table = meta->name();
        *out_col = canon;
        ++matches;
      }
    }
    return matches == 1;
  };

  // Validate GROUP BY columns.
  std::set<std::string> group_keys;
  for (const auto& g : stmt.GroupBy()) {
    std::string t, c;
    if (!resolve_col(g, &t, &c)) {
      return false;
    }
    group_keys.insert(ToLower(g->ToString()));
  }

  struct OutputSpec {
    std::string label;
    std::string map_expr;
    std::string reduce_expr;
    std::string field_table;
    std::string field_col;
    bool is_group_key{false};
    bool is_count_star{false};
  };
  std::vector<OutputSpec> outputs;
  std::vector<std::string> reduce_group_labels;
  std::set<std::string> seen_group_keys;
  int n_aggs = 0;

  for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
    const auto& item = stmt.SelectList()[i];
    const auto& expr = item.expression;
    if (!expr) {
      return false;
    }
    const std::string label = "tlc" + std::to_string(i);
    std::string t, c;
    if (resolve_col(expr, &t, &c) &&
        group_keys.contains(ToLower(expr->ToString()))) {
      seen_group_keys.insert(ToLower(expr->ToString()));
      reduce_group_labels.push_back(label);
      outputs.push_back(
          {label, expr->ToString() + " AS " + label, label, t, c, true, false});
      continue;
    }
    if (expr->Type() == TypeTag::kAggregateExp) {
      const auto& agg = expr->AsAggregateExpression();
      if (agg.Distinct() || agg.NeedsGroupContext() || agg.HasWhereFilter()) {
        return false;
      }
      const auto kind = agg.GetType();
      if (kind == AggregationType::kCount) {
        bool is_star =
            !agg.Child() ||
            (agg.Child()->Type() == TypeTag::kColumnValue &&
             agg.Child()->AsColumnValue().GetColumnName().name == "*");
        if (!is_star && !resolve_col(agg.Child(), &t, &c)) {
          return false;
        }
        std::string map_e = "COUNT(";
        map_e += is_star ? "*" : agg.Child()->ToString();
        map_e += ") AS ";
        map_e += label;
        outputs.push_back(
            {label, map_e, "SUM(" + label + ")", "-", "-", false, is_star});
        ++n_aggs;
        continue;
      }
      if (kind == AggregationType::kSum || kind == AggregationType::kMin ||
          kind == AggregationType::kMax) {
        if (!resolve_col(agg.Child(), &t, &c)) {
          return false;
        }
        std::string fn = (kind == AggregationType::kSum)
                             ? "SUM"
                             : (kind == AggregationType::kMin ? "MIN" : "MAX");
        std::string mapped = fn;
        mapped.append("(")
            .append(agg.Child()->ToString())
            .append(") AS ")
            .append(label);
        std::string reduced = fn;
        reduced.append("(").append(label).append(")");
        outputs.push_back(
            {label, std::move(mapped), std::move(reduced), t, c, false, false});
        ++n_aggs;
        continue;
      }
      return false;
    }
    return false;
  }

  if (n_aggs == 0 || seen_group_keys != group_keys) {
    return false;
  }

  // Build map SQL on tlflock_shard_<drive>.
  const std::string shard_table = "tlflock_shard_" + drive_meta.name();
  std::ostringstream map_sql;
  map_sql << "SELECT ";
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (i > 0) {
      map_sql << ", ";
    }
    map_sql << outputs[i].map_expr;
  }
  map_sql << " FROM ";
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    const auto& src = stmt.Sources()[i];
    if (i > 0) {
      map_sql << (src.join_type == JoinType::kInner ? " INNER JOIN " : ", ");
    }
    const bool is_drive = (ToLower(src.table) == ToLower(drive_src.table) &&
                           ToLower(src.alias) == ToLower(drive_src.alias));
    map_sql << QuoteIdent(is_drive ? shard_table : src.table);
    std::string alias = src.alias.empty() ? src.table : src.alias;
    map_sql << " AS " << QuoteIdent(alias);
    if (i > 0 && src.join_condition) {
      map_sql << " ON " << FormatSqlExpr(src.join_condition);
    }
  }
  if (stmt.WhereClause()) {
    map_sql << " WHERE " << FormatSqlExpr(stmt.WhereClause());
  }
  if (!stmt.GroupBy().empty()) {
    map_sql << " GROUP BY ";
    for (size_t i = 0; i < stmt.GroupBy().size(); ++i) {
      if (i > 0) {
        map_sql << ", ";
      }
      map_sql << FormatSqlExpr(stmt.GroupBy()[i]);
    }
  }

  // Build reduce SQL over tlflock_exchange.
  std::ostringstream reduce_sql;
  reduce_sql << "SELECT ";
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (i > 0) {
      reduce_sql << ", ";
    }
    reduce_sql << outputs[i].reduce_expr;
  }
  reduce_sql << " FROM " << kExchangeTable;
  if (!reduce_group_labels.empty()) {
    reduce_sql << " GROUP BY ";
    for (size_t i = 0; i < reduce_group_labels.size(); ++i) {
      if (i > 0) {
        reduce_sql << ", ";
      }
      reduce_sql << reduce_group_labels[i];
    }
  }
  if (!stmt.OrderBy().empty()) {
    reduce_sql << " ORDER BY ";
    for (size_t i = 0; i < stmt.OrderBy().size(); ++i) {
      if (i > 0) {
        reduce_sql << ", ";
      }
      const auto& term = stmt.OrderBy()[i];
      size_t ordinal = term.resolved_ordinal;
      if (ordinal == 0 && term.expression) {
        const std::string tstr = ToLower(term.expression->ToString());
        for (size_t j = 0; j < stmt.SelectList().size(); ++j) {
          const auto& item = stmt.SelectList()[j];
          if ((item.expression &&
               ToLower(item.expression->ToString()) == tstr) ||
              (!item.name.empty() && ToLower(item.name) == tstr)) {
            ordinal = j + 1;
            break;
          }
        }
      }
      if (ordinal == 0) {
        return false;
      }
      reduce_sql << ordinal << (term.ascending ? " ASC" : " DESC");
    }
  }
  if (stmt.HasLimit()) {
    reduce_sql << " LIMIT " << stmt.Limit();
  }
  if (stmt.Offset() > 0) {
    reduce_sql << " OFFSET " << stmt.Offset();
  }

  out_plan->set_sql(sql);
  out_plan->set_drive_table(drive_meta.name());
  out_plan->set_strategy(stmt.Sources().size() > 1 ? "partial-join-aggregate"
                                                   : "partial-aggregate");
  out_plan->set_map_sql(map_sql.str());
  out_plan->set_reduce_sql(reduce_sql.str());
  for (const auto& o : outputs) {
    auto* f = out_plan->add_fields();
    f->set_table(o.field_table);
    f->set_column(o.field_col);
    f->set_label(o.label);
  }

  // Detect grouped COUNT(*) Top-K for hash-shuffle-top-k /
  // count-threshold-top-k.
  if ((options.group_shuffle || options.count_threshold) &&
      stmt.Sources().size() == 1 && outputs.size() == 2 &&
      outputs[0].is_group_key && outputs[1].is_count_star &&
      IsShuffleKeyColumn(drive_meta, outputs[0].field_col) &&
      stmt.OrderBy().size() == 1 && !stmt.OrderBy()[0].ascending &&
      stmt.HasLimit() && stmt.Limit() >= 1 && stmt.Limit() <= 1024 &&
      stmt.Offset() == 0) {
    size_t ord = stmt.OrderBy()[0].resolved_ordinal;
    bool order_is_count =
        (ord == 2) ||
        (stmt.OrderBy()[0].expression &&
         ToLower(stmt.OrderBy()[0].expression->ToString()) ==
             ToLower(stmt.SelectList()[1].expression->ToString())) ||
        (!stmt.SelectList()[1].name.empty() && stmt.OrderBy()[0].expression &&
         ToLower(stmt.OrderBy()[0].expression->ToString()) ==
             ToLower(stmt.SelectList()[1].name));
    if (order_is_count) {
      if (options.count_threshold) {
        out_plan->set_strategy("count-threshold-top-k");
        out_plan->set_count_threshold_limit(
            static_cast<uint32_t>(stmt.Limit()));
        out_plan->set_count_prefix(true);
      } else {
        out_plan->set_strategy("hash-shuffle-top-k");
        out_plan->set_group_shuffle_limit(static_cast<uint32_t>(stmt.Limit()));
      }
    }
  }
  return true;
}

}  // namespace

FlockPlanner::TableMap FlockPlanner::BuildTableMap(
    const std::vector<proto::TableMeta>& metas) {
  TableMap out;
  for (const auto& m : metas) {
    out[ToLower(m.name())] = m;
  }
  return out;
}

StatusOr<std::shared_ptr<SelectStatement>> FlockPlanner::ParseSelect(
    const std::string& sql) {
  auto parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SQL parse error: " + parsed.error);
  }
  ASSIGN_OR_RETURN(std::unique_ptr<AstNode>, ast,
                   GoogleSqlAstParser::Parse(parsed.ast));
  ASSIGN_OR_RETURN(
      std::shared_ptr<Statement>, stmt,
      GoogleSqlAstVisitor::Visit(
          *ast, parsed.source_sql.empty() ? sql : parsed.source_sql));
  auto select = std::dynamic_pointer_cast<SelectStatement>(stmt);
  if (!select) {
    return StatusError(StatusCode::kInvalidArgument,
                       "expected SELECT statement");
  }
  return select;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileCatalogPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, stmt, ParseSelect(sql));

  // Pick largest physical table in the query as the drive table.
  const SelectSource* drive_src = nullptr;
  const proto::TableMeta* drive_meta = nullptr;
  std::function<void(const SelectStatement&)> find_drive;
  std::function<void(const Expression&)> find_drive_expr =
      [&](const Expression& e) {
        if (!e) {
          return;
        }
        if (e->Type() == TypeTag::kQueryExp) {
          const auto& q = e->AsQueryExpression();
          if (q.Test()) {
            find_drive_expr(q.Test());
          }
          if (q.Query()) {
            find_drive(*q.Query());
          }
          return;
        }
        for (const auto& c : ExpressionChildren(e)) {
          find_drive_expr(c);
        }
      };
  find_drive = [&](const SelectStatement& s) {
    for (const auto& src : s.Sources()) {
      if (!src.table.empty() && !src.query) {
        auto it = tables.find(ToLower(src.table));
        if (it != tables.end()) {
          if (!drive_meta || it->second.rows() > drive_meta->rows()) {
            drive_src = &src;
            drive_meta = &it->second;
          }
        }
      }
      if (src.query) {
        find_drive(*src.query);
      }
      if (src.join_condition) {
        find_drive_expr(src.join_condition);
      }
    }
    for (const auto& item : s.SelectList()) {
      find_drive_expr(item.expression);
    }
    find_drive_expr(s.WhereClause());
    find_drive_expr(s.Having());
    for (const auto& [_, cte] : s.WithQueries()) {
      if (cte) {
        find_drive(*cte);
      }
    }
    for (const auto& u : s.UnionAll()) {
      if (u) {
        find_drive(*u);
      }
    }
  };
  find_drive(*stmt);
  if ((drive_meta == nullptr) || (drive_src == nullptr)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "no physical relation to partition in SQL");
  }

  proto::QueryPlan plan;
  // 1. Try Partial Aggregate / Group-Shuffle Top-K / Count-Threshold Top-K.
  if (TryCompilePartialAggregate(sql, *stmt, *drive_src, *drive_meta, tables,
                                 options, &plan)) {
    return plan;
  }

  // 2. Collect referenced columns of the drive table.
  std::set<std::string> ref_cols;
  bool has_star = false;
  CollectSelectColumns(*stmt, ref_cols, has_star);
  std::vector<std::string> used_cols;
  for (const auto& c : drive_meta->columns()) {
    if (has_star || ref_cols.contains(ToLower(c))) {
      used_cols.push_back(c);
    }
  }
  if (used_cols.empty() && drive_meta->columns_size() > 0) {
    used_cols.push_back(drive_meta->columns(0));
  }

  const std::string shard_table = "tlflock_shard_" + drive_meta->name();
  const std::string drive_alias =
      drive_src->alias.empty() ? drive_meta->name() : drive_src->alias;

  // Build base projection list for map query.
  std::ostringstream proj;
  for (size_t i = 0; i < used_cols.size(); ++i) {
    if (i > 0) {
      proj << ", ";
    }
    proj << QuoteIdent(used_cols[i]);
  }

  plan.set_sql(sql);
  plan.set_drive_table(drive_meta->name());
  for (const auto& c : used_cols) {
    auto* f = plan.add_fields();
    f->set_table(drive_meta->name());
    f->set_column(c);
    f->set_label(c);
  }
  ASSIGN_OR_RETURN(
      std::string, reduce_sql,
      ReplaceTableInSql(sql, drive_meta->name(), drive_alias, kExchangeTable));
  plan.set_reduce_sql(std::move(reduce_sql));

  // 3. Single-table filtered-scan / local-top-k pushdown.
  const bool single_table_top =
      stmt->Sources().size() == 1 &&
      ToLower(stmt->Sources()[0].table) == ToLower(drive_meta->name()) &&
      stmt->WithQueries().empty() && stmt->UnionAll().empty();
  if (single_table_top) {
    std::vector<Expression> conjuncts;
    SplitConjuncts(stmt->WhereClause(), conjuncts);
    std::vector<Expression> pushed;
    for (const auto& c : conjuncts) {
      if (!HasSubquery(c)) {
        pushed.push_back(c);
      }
    }
    bool all_pushed = (pushed.size() == conjuncts.size());

    // Check if local Top-K pushdown is legal.
    bool can_local_top_k = all_pushed && stmt->HasLimit() &&
                           !stmt->OrderBy().empty() &&
                           stmt->GroupBy().empty() && !stmt->Having() &&
                           !stmt->Distinct() && !stmt->Qualify();
    if (can_local_top_k) {
      for (const auto& term : stmt->OrderBy()) {
        if (!term.expression ||
            term.expression->Type() != TypeTag::kColumnValue) {
          can_local_top_k = false;
          break;
        }
        std::string canon;
        if (!HasColumn(*drive_meta,
                       term.expression->AsColumnValue().GetColumnName().name,
                       &canon)) {
          can_local_top_k = false;
          break;
        }
      }
    }

    if (can_local_top_k || !pushed.empty()) {
      std::ostringstream map_sql;
      map_sql << "SELECT " << proj.str() << " FROM " << QuoteIdent(shard_table)
              << " AS " << QuoteIdent(drive_alias);
      if (!pushed.empty()) {
        map_sql << " WHERE ";
        for (size_t i = 0; i < pushed.size(); ++i) {
          if (i > 0) {
            map_sql << " AND ";
          }
          map_sql << "(" << FormatSqlExpr(pushed[i]) << ")";
        }
      }
      if (can_local_top_k) {
        map_sql << " ORDER BY ";
        for (size_t i = 0; i < stmt->OrderBy().size(); ++i) {
          if (i > 0) {
            map_sql << ", ";
          }
          map_sql << FormatSqlExpr(stmt->OrderBy()[i].expression)
                  << (stmt->OrderBy()[i].ascending ? " ASC" : " DESC");
        }
        map_sql << " LIMIT " << (stmt->Limit() + stmt->Offset());
        plan.set_strategy("local-top-k");
      } else {
        plan.set_strategy("filtered-scan");
      }
      plan.set_map_sql(map_sql.str());
      return plan;
    }
  }

  // 4. General partitioned-scan fallback (handles CTEs, joins, subqueries,
  // window functions, etc. by gathering projected shard rows into
  // tlflock_exchange and running the original query over it).
  std::ostringstream map_sql;
  map_sql << "SELECT " << proj.str() << " FROM " << QuoteIdent(shard_table)
          << " AS " << QuoteIdent(drive_alias);
  plan.set_strategy("partitioned-scan");
  plan.set_map_sql(map_sql.str());
  return plan;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileJoinPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, stmt, ParseSelect(sql));
  if (stmt->Sources().size() != 2 || stmt->Sources()[0].query ||
      stmt->Sources()[1].query) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CompileJoinPlan expects a 2-table join");
  }
  const auto& s0 = stmt->Sources()[0];
  const auto& s1 = stmt->Sources()[1];
  auto it0 = tables.find(ToLower(s0.table));
  auto it1 = tables.find(ToLower(s1.table));
  if (it0 == tables.end() || it1 == tables.end()) {
    return StatusError(StatusCode::kNotExists, "unknown join table");
  }
  const auto& m0 = it0->second;
  const auto& m1 = it1->second;
  const std::string a0 = ToLower(s0.alias.empty() ? s0.table : s0.alias);
  const std::string a1 = ToLower(s1.alias.empty() ? s1.table : s1.alias);

  // Extract equijoin predicate `col0 = col1` from ON or WHERE.
  Expression cond = s1.join_condition ? s1.join_condition : stmt->WhereClause();
  if (!cond || cond->Type() != TypeTag::kBinaryExp ||
      cond->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CompileJoinPlan requires equijoin predicate");
  }
  const auto& lhs = cond->AsBinaryExpression().Left();
  const auto& rhs = cond->AsBinaryExpression().Right();
  if (lhs->Type() != TypeTag::kColumnValue ||
      rhs->Type() != TypeTag::kColumnValue) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CompileJoinPlan requires column = column ON");
  }

  auto bind_side =
      [&](const ColumnName& cn) -> StatusOr<std::pair<int, std::string>> {
    std::string c0, c1;
    bool in0 = (cn.schema.empty() || ToLower(cn.schema) == a0) &&
               HasColumn(m0, cn.name, &c0);
    bool in1 = (cn.schema.empty() || ToLower(cn.schema) == a1) &&
               HasColumn(m1, cn.name, &c1);
    if (in0 && !in1) {
      return std::pair<int, std::string>{0, c0};
    }
    if (in1 && !in0) {
      return std::pair<int, std::string>{1, c1};
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "ambiguous or unknown join key column: " + cn.name);
  };
  using SideCol = std::pair<int, std::string>;
  ASSIGN_OR_RETURN(SideCol, l_bound,
                   bind_side(lhs->AsColumnValue().GetColumnName()));
  ASSIGN_OR_RETURN(SideCol, r_bound,
                   bind_side(rhs->AsColumnValue().GetColumnName()));
  auto [side_l, col_l] = l_bound;
  auto [side_r, col_r] = r_bound;
  if (side_l == side_r) {
    return StatusError(StatusCode::kInvalidArgument,
                       "join key columns must belong to distinct tables");
  }
  std::string key0 = (side_l == 0) ? col_l : col_r;
  std::string key1 = (side_l == 1) ? col_l : col_r;

  // Determine projection & count-only mode.
  bool count_only = false;
  std::vector<std::pair<int, std::string>> proj_refs;
  if (stmt->SelectList().size() == 1 && stmt->SelectList()[0].expression &&
      stmt->SelectList()[0].expression->Type() == TypeTag::kAggregateExp &&
      stmt->SelectList()[0].expression->AsAggregateExpression().GetType() ==
          AggregationType::kCount) {
    count_only = true;
  } else {
    for (const auto& item : stmt->SelectList()) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported join projection expression");
      }
      ASSIGN_OR_RETURN(
          SideCol, bound,
          bind_side(item.expression->AsColumnValue().GetColumnName()));
      proj_refs.push_back(std::move(bound));
    }
  }

  // Build column lists for each table (join key ALWAYS at slot 0).
  std::vector<std::string> cols0{key0};
  std::vector<std::string> cols1{key1};
  for (const auto& [side, col] : proj_refs) {
    auto& vec = (side == 0) ? cols0 : cols1;
    if (std::find(vec.begin(), vec.end(), col) == vec.end()) {
      vec.push_back(col);
    }
  }

  auto estimate_bytes = [](const proto::TableMeta& meta,
                           const std::vector<std::string>& cols) -> uint64_t {
    uint64_t per_row = 0;
    for (const auto& c : cols) {
      per_row += (FindColumnType(meta, c) == "S") ? 32 : 8;
    }
    return meta.rows() * per_row;
  };
  const uint64_t bytes0 = estimate_bytes(m0, cols0);
  const uint64_t bytes1 = estimate_bytes(m1, cols1);

  // Pick smaller side as build.
  const int build_idx = (bytes0 <= bytes1) ? 0 : 1;
  const int probe_idx = 1 - build_idx;
  const auto& build_meta = (build_idx == 0) ? m0 : m1;
  const auto& probe_meta = (probe_idx == 0) ? m0 : m1;
  const auto& build_cols = (build_idx == 0) ? cols0 : cols1;
  const auto& probe_cols = (probe_idx == 0) ? cols0 : cols1;
  const uint64_t build_bytes = (build_idx == 0) ? bytes0 : bytes1;
  const uint64_t probe_bytes = (probe_idx == 0) ? bytes0 : bytes1;

  // Choose broadcast when build side fits budget and broadcasting moves less
  // traffic than shuffling both tables.
  const uint64_t n = std::max<uint32_t>(1, options.world_size);
  const bool use_broadcast =
      (n > 1) && (options.broadcast_budget_bytes > 0) &&
      (build_bytes <= options.broadcast_budget_bytes) &&
      (build_bytes * (n - 1) <= (build_bytes + probe_bytes) * (n - 1) / n);

  auto make_scan_sql = [](const std::string& table,
                          const std::vector<std::string>& cols) {
    std::ostringstream ss;
    ss << "SELECT ";
    for (size_t i = 0; i < cols.size(); ++i) {
      if (i > 0) {
        ss << ", ";
      }
      ss << QuoteIdent(cols[i]);
    }
    ss << " FROM " << QuoteIdent("tlflock_shard_" + table);
    return ss.str();
  };
  auto make_types = [](const proto::TableMeta& meta,
                       const std::vector<std::string>& cols) {
    std::string t;
    for (const auto& c : cols) {
      t.push_back(FindColumnType(meta, c) == "S" ? 'S' : 'I');
    }
    return t;
  };

  proto::QueryPlan plan;
  plan.set_sql(sql);
  plan.set_drive_table(probe_meta.name());
  plan.set_strategy("shards-join");
  auto* jp = plan.mutable_join_plan();
  jp->set_build_table(build_meta.name());
  jp->set_probe_table(probe_meta.name());
  jp->set_build_sql(make_scan_sql(build_meta.name(), build_cols));
  jp->set_probe_sql(make_scan_sql(probe_meta.name(), probe_cols));
  jp->set_build_types(make_types(build_meta, build_cols));
  jp->set_probe_types(make_types(probe_meta, probe_cols));
  jp->set_strategy(use_broadcast ? "broadcast" : "shuffle");
  jp->set_count_only(count_only);
  jp->set_estimated_build_bytes(
      build_bytes + ((96 + 32 * build_cols.size()) * build_meta.rows()));
  jp->set_build_rows(build_meta.rows());
  jp->set_probe_rows(probe_meta.rows());

  // Output schema of OocHashJoin is probe_cols + build_cols.
  if (!count_only) {
    for (const auto& [side, col] : proj_refs) {
      if (side == probe_idx) {
        auto pos = std::find(probe_cols.begin(), probe_cols.end(), col) -
                   probe_cols.begin();
        jp->add_projection(static_cast<uint32_t>(pos));
      } else {
        auto pos = std::find(build_cols.begin(), build_cols.end(), col) -
                   build_cols.begin();
        jp->add_projection(static_cast<uint32_t>(probe_cols.size() + pos));
      }
    }
  }
  return plan;
}

StatusOr<proto::QueryPlan> FlockPlanner::CompileTransferPlan(
    const std::string& sql, const TableMap& tables,
    const PlannerOptions& options) {
  ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, stmt, ParseSelect(sql));
  if (stmt->Sources().size() < 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CompileTransferPlan requires at least 2 tables");
  }
  std::unordered_map<std::string, const proto::TableMeta*> alias_meta;
  std::vector<std::string> alias_order;
  for (const auto& src : stmt->Sources()) {
    if (src.query || src.table.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "CompileTransferPlan requires base tables");
    }
    auto it = tables.find(ToLower(src.table));
    if (it == tables.end()) {
      return StatusError(StatusCode::kNotExists,
                         "unknown transfer table: " + src.table);
    }
    std::string alias = src.alias.empty() ? src.table : src.alias;
    alias_meta[ToLower(alias)] = &it->second;
    alias_order.push_back(alias);
  }

  using AliasCol = std::pair<std::string, std::string>;
  auto resolve_alias_col = [&](const ColumnName& cn) -> StatusOr<AliasCol> {
    std::string matched_alias, matched_col;
    int matches = 0;
    for (const auto& alias : alias_order) {
      const auto* meta = alias_meta.at(ToLower(alias));
      if (!cn.schema.empty() && ToLower(cn.schema) != ToLower(alias)) {
        continue;
      }
      std::string canon;
      if (HasColumn(*meta, cn.name, &canon)) {
        matched_alias = alias;
        matched_col = canon;
        ++matches;
      }
    }
    if (matches != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "cannot uniquely bind transfer column: " + cn.name);
    }
    return AliasCol{matched_alias, matched_col};
  };

  proto::QueryPlan plan;
  plan.set_sql(sql);
  plan.set_drive_table(alias_meta.at(ToLower(alias_order[0]))->name());
  plan.set_strategy("sharded-transfer");
  auto* tp = plan.mutable_transfer_plan();
  tp->set_root_alias(alias_order[0]);
  tp->set_mode(options.transfer_mode);

  std::unordered_map<std::string, std::vector<std::string>> needed_cols;
  auto add_col = [&](const std::string& alias, const std::string& col) {
    auto& vec = needed_cols[alias];
    if (std::find(vec.begin(), vec.end(), col) == vec.end()) {
      vec.push_back(col);
    }
  };

  // Extract join edges from ON clauses.
  for (size_t i = 1; i < stmt->Sources().size(); ++i) {
    const auto& src = stmt->Sources()[i];
    if (!src.join_condition ||
        src.join_condition->Type() != TypeTag::kBinaryExp ||
        src.join_condition->AsBinaryExpression().Op() !=
            BinaryOperation::kEquals) {
      return StatusError(StatusCode::kInvalidArgument,
                         "CompileTransferPlan expects equijoin ON");
    }
    const auto& l = src.join_condition->AsBinaryExpression().Left();
    const auto& r = src.join_condition->AsBinaryExpression().Right();
    if (l->Type() != TypeTag::kColumnValue ||
        r->Type() != TypeTag::kColumnValue) {
      return StatusError(StatusCode::kInvalidArgument,
                         "CompileTransferPlan expects column = column");
    }
    ASSIGN_OR_RETURN(AliasCol, l_resolved,
                     resolve_alias_col(l->AsColumnValue().GetColumnName()));
    ASSIGN_OR_RETURN(AliasCol, r_resolved,
                     resolve_alias_col(r->AsColumnValue().GetColumnName()));
    const auto& [al, cl] = l_resolved;
    const auto& [ar, cr] = r_resolved;
    const std::string& child_alias = alias_order[i];
    if (ToLower(ar) == ToLower(child_alias)) {
      auto* edge = tp->add_edges();
      edge->set_parent_alias(al);
      edge->set_parent_col(cl);
      edge->set_child_alias(ar);
      edge->set_child_col(cr);
    } else if (ToLower(al) == ToLower(child_alias)) {
      auto* edge = tp->add_edges();
      edge->set_parent_alias(ar);
      edge->set_parent_col(cr);
      edge->set_child_alias(al);
      edge->set_child_col(cl);
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "join ON does not reference child alias");
    }
    add_col(al, cl);
    add_col(ar, cr);
  }

  // Extract aggregates (COUNT(*) or SUM(col)).
  for (const auto& item : stmt->SelectList()) {
    if (!item.expression || item.expression->Type() != TypeTag::kAggregateExp) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "CompileTransferPlan expects COUNT/SUM aggregate outputs");
    }
    const auto& agg = item.expression->AsAggregateExpression();
    auto* ta = tp->add_aggregates();
    if (agg.GetType() == AggregationType::kCount) {
      ta->set_kind("count");
    } else if (agg.GetType() == AggregationType::kSum) {
      if (!agg.Child() || agg.Child()->Type() != TypeTag::kColumnValue) {
        return StatusError(StatusCode::kInvalidArgument,
                           "SUM argument must be a column");
      }
      ASSIGN_OR_RETURN(
          AliasCol, sum_col,
          resolve_alias_col(agg.Child()->AsColumnValue().GetColumnName()));
      const auto& [a, c] = sum_col;
      ta->set_kind("sum");
      ta->set_alias(a);
      ta->set_column(c);
      add_col(a, c);
    } else {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported transfer aggregate");
    }
  }

  // Push single-table WHERE conjuncts into each table's scan.
  std::unordered_map<std::string, std::vector<std::string>> table_preds;
  std::vector<Expression> conjuncts;
  SplitConjuncts(stmt->WhereClause(), conjuncts);
  for (const auto& c : conjuncts) {
    std::set<std::string> touched_aliases;
    for (const auto& cn : c->TouchedColumns()) {
      ASSIGN_OR_RETURN(AliasCol, resolved, resolve_alias_col(cn));
      touched_aliases.insert(resolved.first);
    }
    if (touched_aliases.size() == 1) {
      table_preds[*touched_aliases.begin()].push_back(FormatSqlExpr(c));
    }
  }

  for (const auto& alias : alias_order) {
    const auto* meta = alias_meta.at(ToLower(alias));
    auto& cols = needed_cols[alias];
    if (cols.empty() && meta->columns_size() > 0) {
      cols.push_back(meta->columns(0));
    }
    auto& sl = (*tp->mutable_columns())[alias];
    std::ostringstream scan;
    scan << "SELECT ";
    for (size_t i = 0; i < cols.size(); ++i) {
      if (i > 0) {
        scan << ", ";
      }
      scan << QuoteIdent(cols[i]);
      sl.add_items(cols[i]);
    }
    scan << " FROM " << QuoteIdent("tlflock_shard_" + meta->name()) << " AS "
         << QuoteIdent(alias);
    auto pit = table_preds.find(alias);
    if (pit != table_preds.end() && !pit->second.empty()) {
      scan << " WHERE ";
      for (size_t i = 0; i < pit->second.size(); ++i) {
        if (i > 0) {
          scan << " AND ";
        }
        scan << "(" << pit->second[i] << ")";
      }
    }
    (*tp->mutable_scans())[alias] = scan.str();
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
  fs::create_directories(target_prefix.parent_path(), ec);
  if (ec) {
    return StatusError(StatusCode::kIOError,
                       "create_directories failed: " + ec.message());
  }
  const std::string src_stem = source_prefix.filename().string();
  const std::string dst_stem = target_prefix.filename().string();
  for (const auto& entry :
       fs::directory_iterator(source_prefix.parent_path(), ec)) {
    if (ec) {
      return StatusError(StatusCode::kIOError,
                         "directory_iterator failed: " + ec.message());
    }
    if (!entry.is_regular_file()) {
      continue;
    }
    const std::string fname = entry.path().filename().string();
    if (fname.starts_with(src_stem + ".")) {
      std::string suffix = fname.substr(src_stem.size());
      fs::copy_file(entry.path(),
                    target_prefix.parent_path() / (dst_stem + suffix),
                    fs::copy_options::overwrite_existing, ec);
      if (ec) {
        return StatusError(StatusCode::kIOError,
                           "copy_file failed: " + ec.message());
      }
    }
  }
  ASSIGN_OR_RETURN(std::unique_ptr<Database>, source,
                   Database::Create(source_prefix.string()));
  ASSIGN_OR_RETURN(std::unique_ptr<Database>, target,
                   Database::Create(target_prefix.string()));
  for (const auto& t : shard_tables) {
    RETURN_IF_FAIL(AddShard(*target, *source, t, rank, world_size));
  }
  for (const auto& [t, key] : key_shards) {
    RETURN_IF_FAIL(AddShard(*target, *source, t, rank, world_size, key));
  }
  return target->WriteCheckpoint(false).GetStatus();
}

}  // namespace tinylamb::flock
