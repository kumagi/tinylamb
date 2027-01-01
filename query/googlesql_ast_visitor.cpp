/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/googlesql_ast_visitor.hpp"

#include <array>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <functional>
#include <limits>
#include <mutex>
#include <set>
#include <system_error>

#include "common/constants.hpp"
#include "common/scope_exit.hpp"
#include "common/set_operation.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/proto_schema.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "type/column_name.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

using namespace ast_visitor_detail;

namespace ast_visitor_detail {

// Original SQL text for slicing tokens omitted from the AST dump (e.g. set-op
// operators, TABLESAMPLE units, LATERAL, CREATE INDEX modifiers, LockMode).
thread_local const std::string* t_visit_source = nullptr;
thread_local const CteNameScope* t_cte_scope = nullptr;

class VisitSourceScope {
 public:
  explicit VisitSourceScope(std::string source)
      : previous_(t_visit_source), owned_source_(std::move(source)) {
    t_visit_source = &owned_source_;
  }
  ~VisitSourceScope() { t_visit_source = previous_; }
  VisitSourceScope(const VisitSourceScope&) = delete;
  VisitSourceScope& operator=(const VisitSourceScope&) = delete;
  VisitSourceScope(VisitSourceScope&&) = delete;
  VisitSourceScope& operator=(VisitSourceScope&&) = delete;

 private:
  const std::string* previous_;
  std::string owned_source_;
};

std::string SliceSource(const GoogleSqlAstNode* node) {
  if (node == nullptr || t_visit_source == nullptr || node->end < node->start ||
      node->end > t_visit_source->size()) {
    return {};
  }
  return t_visit_source->substr(node->start, node->end - node->start);
}

void SkipSqlTrivia(std::string_view text, size_t* position) {
  for (;;) {
    while (*position < text.size() &&
           std::isspace(static_cast<unsigned char>(text[*position])) != 0) {
      ++*position;
    }
    if (*position < text.size() &&
        (text[*position] == '#' ||
         (*position + 1 < text.size() && text[*position] == '-' &&
          text[*position + 1] == '-'))) {
      const size_t end = text.find_first_of("\r\n", *position + 1);
      *position = end == std::string_view::npos ? text.size() : end + 1;
      continue;
    }
    if (*position + 1 < text.size() && text[*position] == '/' &&
        text[*position + 1] == '*') {
      const size_t end = text.find("*/", *position + 2);
      *position = end == std::string_view::npos ? text.size() : end + 2;
      continue;
    }
    return;
  }
}

namespace {

using Node = GoogleSqlAstNode;
using SelectPtr = std::shared_ptr<SelectStatement>;
using StmtPtr = std::unique_ptr<Statement>;
using Expr = Expression;
using ExprVec = std::vector<Expr>;
using StrVec = std::vector<std::string>;
using StrSet = std::unordered_set<std::string>;
using SV = std::string_view;
using std::string;
using NamedVec = std::vector<NamedExpression>;
using OrderTerm = SelectStatement::OrderByTerm;
using ExprMap = std::unordered_map<string, Expr>;
constexpr size_t kNpos = SV::npos;

bool IsLimitOffsetSkip(SV kind) {
  return kind == "Limit" || IsTriviaOrHint(kind) || kind == "WithTies";
}

const Node* ChildOr(const Node& a, const Node* b, SV kind) {
  const Node* c = a.Child(kind);
  return (c == nullptr && b != nullptr) ? b->Child(kind) : c;
}

bool HasWithTies(const Node& limit_offset) {
  return limit_offset.Child("WithTies") != nullptr ||
         HasDetail(limit_offset, "with_ties") ||
         HasDetail(limit_offset, "WITH TIES");
}

string StripBackticksAndCollapseSpaces(SV text) {
  string out;
  out.reserve(text.size());
  for (char c : text) {
    if (c == '`') {
      c = ' ';
    }
    if (c != ' ' || (!out.empty() && out.back() != ' ')) {
      out.push_back(c);
    }
  }
  return out;
}

Expr BoolLiteralStringExpr(SV detail) {
  return StrConst(UpperCopy(detail) == "TRUE" ? "true" : "false");
}

bool HasExplicitLateral(const Node& table_subquery, const Node& query) {
  constexpr SV kLateral = "LATERAL";
  if (t_visit_source == nullptr || table_subquery.start > query.start ||
      table_subquery.end < table_subquery.start || query.end < query.start ||
      table_subquery.end > t_visit_source->size() ||
      query.end > t_visit_source->size()) {
    return false;
  }
  const SV prefix(t_visit_source->data() + table_subquery.start,
                  query.start - table_subquery.start);
  size_t pos = 0;
  SkipSqlTrivia(prefix, &pos);
  if (pos < prefix.size() && prefix[pos] == '(') {
    ++pos;
    SkipSqlTrivia(prefix, &pos);
  }
  if (pos + kLateral.size() > prefix.size() ||
      !IdentifierEquals(prefix.substr(pos, kLateral.size()), kLateral)) {
    return false;
  }
  pos += kLateral.size();
  if (pos < prefix.size() && IsLateralIdentifierChar(prefix[pos])) {
    return false;
  }
  SkipSqlTrivia(prefix, &pos);
  return pos < prefix.size() && prefix[pos] == '(';
}

// Detects unqualified ORDER BY references matching multiple SELECT output
// names.
std::optional<string> AmbiguousOrderByName(const NamedVec& projections,
                                           const Expr& order_expression) {
  std::unordered_map<string, size_t> output_names;
  for (const NamedExpression& item : projections) {
    if (const string name = ProjectionOutputName(item);
        !name.empty() && name != "*") {
      ++output_names[Lower(name)];
    }
  }
  ExprVec work{order_expression};
  while (!work.empty()) {
    Expr e = std::move(work.back());
    work.pop_back();
    if (!e || e->Type() == TypeTag::kQueryExp ||
        e->Type() == TypeTag::kLambdaExp) {
      continue;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        if (const auto it = output_names.find(Lower(col.name));
            it != output_names.end() && it->second > 1) {
          return col.name;
        }
      }
      continue;
    }
    const ExprVec kids = ExpressionChildren(e);
    work.insert(work.end(), kids.begin(), kids.end());
  }
  return std::nullopt;
}

bool IsUnexpandedStar(const Expression& expression) {
  if (!expression) {
    return false;
  }
  const Expression* star = &expression;
  if ((*star)->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = (*star)->AsFunctionCallExpression();
    if (call.FuncName() != "__value_table_value" || call.Args().size() != 1 ||
        !call.Args().front()) {
      return false;
    }
    star = &call.Args().front();
  }
  return (*star)->Type() == TypeTag::kColumnValue &&
         (*star)->AsColumnValue().GetColumnName().name == "*";
}

bool HasUnexpandedStar(const NamedVec& items) {
  return std::ranges::any_of(items, [](const NamedExpression& item) {
    return IsUnexpandedStar(item.expression);
  });
}

// GoogleSQL resolves an unqualified name in ORDER BY to the SELECT-list
// alias of that name before the FROM clause's columns, at any depth: inside
// arithmetic, CASE, aggregate arguments and window specifications alike
// (`SELECT b AS a FROM t ORDER BY -a` sorts by -b; `... GROUP BY b ORDER BY
// SUM(a)` sums b).  A bare name is left as it is: every route resolves a
// lone ORDER BY name against the output names first.  A compound term is
// rewritten here, once, so no route can bind the name to the input column.
// Subqueries and lambdas keep their own scopes.
Expression SubstituteOrderByAliases(
    const std::vector<NamedExpression>& projections,
    const Expression& order_expression) {
  if (order_expression == nullptr ||
      order_expression->Type() == TypeTag::kColumnValue) {
    return order_expression;
  }
  const auto alias_of = [&](const std::string& name) -> const Expression* {
    for (const NamedExpression& item : projections) {
      if (!item.name.empty() && item.expression != nullptr &&
          AsciiToLower(item.name) == AsciiToLower(name)) {
        return &item.expression;
      }
    }
    return nullptr;
  };
  std::function<Expression(const Expression&)> rewrite =
      [&](const Expression& e) -> Expression {
    if (e == nullptr) {
      return e;
    }
    switch (e->Type()) {
      case TypeTag::kQueryExp:
      case TypeTag::kLambdaExp:
        return e;
      case TypeTag::kColumnValue: {
        const ColumnName& col = e->AsColumnValue().GetColumnName();
        if (!col.schema.empty()) {
          return e;
        }
        const Expression* alias = alias_of(col.name);
        return alias != nullptr ? *alias : e;
      }
      default:
        break;
    }
    std::vector<Expression> children;
    bool changed = false;
    for (const Expression& child : ExpressionChildren(e)) {
      children.push_back(rewrite(child));
      changed = changed || children.back().get() != child.get();
    }
    return changed ? WithExpressionChildren(e, std::move(children)) : e;
  };
  return rewrite(order_expression);
}

// The SELECT-list item a bare ORDER BY name (possibly under COLLATE) names
// as its alias, when exactly one item carries that alias, no `*` hides
// further output names, and another item spells the name as its expression.
std::optional<size_t> BareOrderByAliasItem(
    const std::vector<NamedExpression>& projections,
    const Expression& order_expression) {
  const Expression* bare = &order_expression;
  if (*bare && (*bare)->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = (*bare)->AsFunctionCallExpression();
    if (call.FuncName() != "collate" || call.Args().size() != 2 ||
        !call.Args()[0]) {
      return std::nullopt;
    }
    bare = &call.Args()[0];
  }
  if (!*bare || (*bare)->Type() != TypeTag::kColumnValue ||
      !(*bare)->AsColumnValue().GetColumnName().schema.empty()) {
    return std::nullopt;
  }
  const std::string name =
      AsciiToLower((*bare)->AsColumnValue().GetColumnName().name);
  std::optional<size_t> found;
  for (size_t i = 0; i < projections.size(); ++i) {
    const NamedExpression& item = projections[i];
    if (IsUnexpandedStar(item.expression)) {
      return std::nullopt;
    }
    if (!item.name.empty() && item.expression != nullptr &&
        AsciiToLower(item.name) == name) {
      if (found.has_value()) {
        return std::nullopt;
      }
      found = i;
    }
  }
  if (!found.has_value()) {
    return std::nullopt;
  }
  // Only where another item spells the name itself (`SELECT a AS b, b AS a
  // ... ORDER BY a`): there a route that matches the term's expression first
  // would take that item. Elsewhere the bare name already resolves to the
  // alias on every route, and the name keeps the shapes the planner's
  // pattern matchers look for.
  const std::string spelled = (*bare)->ToString();
  for (size_t i = 0; i < projections.size(); ++i) {
    if (i != *found && projections[i].expression != nullptr &&
        projections[i].expression->ToString() == spelled) {
      return found;
    }
  }
  return std::nullopt;
}

constexpr size_t kMaxUdfExpansionDepth = 64;
constexpr size_t kMaxSubstitutionDepth = 512;
constexpr size_t kMaxViewExpansionDepth = 16;
thread_local size_t tls_udf_expansion_depth = 0;
thread_local size_t tls_substitution_depth = 0;
thread_local size_t tls_view_expansion_depth = 0;

Expression SubstituteParameters(const Expression& expression,
                                const ExprMap& bindings);
SelectPtr SubstituteInSelect(const SelectStatement& select,
                             const ExprMap& bindings);

ExprVec SubstituteExprList(const ExprVec& exprs, const ExprMap& bindings) {
  ExprVec out;
  out.reserve(exprs.size());
  for (const Expression& e : exprs) {
    out.push_back(SubstituteParameters(e, bindings));
  }
  return out;
}

Expression SubstituteParameters(const Expression& expression,
                                const ExprMap& bindings) {
  const ScopedDepthGuard depth_guard(tls_substitution_depth,
                                     kMaxSubstitutionDepth);
  if (!expression || depth_guard.failed()) {
    return expression;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& col = expression->AsColumnValue().GetColumnName();
      if (!col.schema.empty() || col.name == "*") {
        return expression;
      }
      const auto found = bindings.find(Lower(col.name));
      return found == bindings.end() ? expression : found->second;
    }
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCaseExp:
    case TypeTag::kInExp:
    case TypeTag::kFunctionCallExp:
    case TypeTag::kArrayExp:
    case TypeTag::kCastExp:
      return WithExpressionChildren(
          expression,
          SubstituteExprList(ExpressionChildren(expression), bindings));
    case TypeTag::kAggregateExp:
      return RebuildAggregateAttributes(
          expression,
          [&](const Expression& e) {
            return SubstituteParameters(e, bindings);
          },
          nullptr);
    case TypeTag::kQueryExp: {
      const auto& q = expression->AsQueryExpression();
      auto rebuilt = std::make_shared<QueryExpression>(
          SubstituteInSelect(*q.Query(), bindings),
          SubstituteParameters(q.Test(), bindings), q.Exists(), q.Negated(),
          q.Op(), q.Mode());
      rebuilt->SetArrayResult(q.ArrayResult());
      if (!q.ArrayElementSqlType().empty()) {
        rebuilt->SetArrayElementSqlType(q.ArrayElementSqlType());
      }
      return {rebuilt};
    }
    default:
      return expression;
  }
}

SelectPtr SubstituteInSelect(const SelectStatement& select,
                             const ExprMap& bindings) {
  const ScopedDepthGuard depth_guard(tls_substitution_depth,
                                     kMaxSubstitutionDepth);
  if (depth_guard.failed()) {
    return nullptr;
  }
  auto sub = [&](const Expr& e) { return SubstituteParameters(e, bindings); };
  auto result = std::make_shared<SelectStatement>(select);
  result->ClearUnionAll();
  result->ClearWithQueries();

  NamedVec items = select.SelectList();
  for (NamedExpression& item : items) {
    item.expression = sub(item.expression);
    if (item.star_modifiers) {
      auto mods = std::make_shared<StarModifiers>(*item.star_modifiers);
      for (StarReplaceItem& replace : mods->replace_items) {
        replace.expression = sub(replace.expression);
      }
      item.star_modifiers = std::move(mods);
    }
  }
  result->SetSelectList(std::move(items));
  result->SetWhereClause(sub(select.WhereClause()));

  std::vector<SelectSource> sources = select.Sources();
  for (SelectSource& src : sources) {
    if (src.query) {
      src.query = SubstituteInSelect(*src.query, bindings);
    }
    src.unnest = sub(src.unnest);
    if (src.sample) {
      src.sample->size = sub(src.sample->size);
      if (src.sample->repeatable_seed) {
        src.sample->repeatable_seed = sub(*src.sample->repeatable_seed);
      }
      src.sample->partition_by =
          SubstituteExprList(src.sample->partition_by, bindings);
    }
    src.join_condition = sub(src.join_condition);
  }
  result->SetSources(std::move(sources));

  if (!select.GroupBy().empty()) {
    result->SetGroupBy(SubstituteExprList(select.GroupBy(), bindings));
    if (!select.GroupByOrdinals().empty()) {
      result->SetGroupByOrdinals(select.GroupByOrdinals());
    }
  }
  result->SetHaving(sub(select.Having()));
  result->SetQualify(sub(select.Qualify()));
  if (!select.OrderBy().empty()) {
    auto order = select.OrderBy();
    for (OrderTerm& term : order) {
      term.expression = sub(term.expression);
    }
    result->SetOrderBy(std::move(order));
  }
  if (select.HasDistinctOn()) {
    result->SetDistinctOn(SubstituteExprList(select.DistinctOn(), bindings));
  }
  const auto& flat = select.UnionAll();
  for (size_t i = 0; i < flat.size(); ++i) {
    const auto kind = i < select.SetOperationKinds().size()
                          ? select.SetOperationKinds()[i]
                          : SetOperationKind::kUnionAll;
    const auto match =
        i < select.Matches().size() ? select.Matches()[i] : SetOperationMatch{};
    result->AddSetOperation(kind, SubstituteInSelect(*flat[i], bindings),
                            match);
  }
  if (const auto& st = select.GetSetOperationTree()) {
    auto tree = std::make_shared<SetOperationTree>(*st);
    if (st->first) {
      tree->first = SubstituteInSelect(*st->first, bindings);
    }
    if (st->first && !flat.empty() && st->branches == flat) {
      tree->branches = result->UnionAll();
    } else {
      for (auto& branch : tree->branches) {
        branch = branch ? SubstituteInSelect(*branch, bindings) : nullptr;
      }
    }
    result->SetSetOperationTree(std::move(tree));
  }
  for (const auto& [name, query] : select.WithQueries()) {
    auto bound = SubstituteInSelect(*query, bindings);
    if (select.IsRecursiveWith(name)) {
      result->AddRecursiveWithQuery(name, std::move(bound));
      if (const RecursiveDepthSpec* depth = select.RecursiveDepthOf(name)) {
        result->SetRecursiveDepth(name, *depth);
      }
    } else {
      result->AddWithQuery(name, std::move(bound));
    }
  }
  return result;
}

void CollectSelectFromAliases(const Node& select_or_query, StrSet* bound) {
  const Node* from = select_or_query.Child("FromClause");
  if (from == nullptr) {
    return;
  }
  CollectFromBoundNames(*from, bound);
  std::vector<const Node*> stack{from};
  while (!stack.empty()) {
    const Node* cur = stack.back();
    stack.pop_back();
    if (cur->kind == "TablePathExpression" || cur->kind == "TableSubquery") {
      if (const Node* a = cur->Child("Alias")) {
        if (const Node* id = a->Child("Identifier")) {
          if (auto nm = Identifier(*id); nm.HasValue()) {
            bound->insert(Lower(nm.Value()));
          }
        }
      } else if (cur->kind == "TablePathExpression") {
        if (const Node* p = cur->Child("PathExpression")) {
          if (auto nm = Path(*p); nm.HasValue()) {
            bound->insert(Lower(nm.Value()));
          }
        }
      }
      continue;
    }
    for (const auto& ch : cur->children) {
      stack.push_back(ch.get());
    }
  }
}

std::optional<string> FirstWrappedQualifierRef(const Node& node,
                                               const StrSet& lowered_names) {
  if (lowered_names.empty() ||
      In(node.kind, {"StarExceptList", "SimpleType", "SelectAs", "Hint"})) {
    return std::nullopt;
  }
  if (node.kind == "Select" || node.kind == "Query") {
    StrSet bound;
    CollectSelectFromAliases(node, &bound);
    if (!bound.empty()) {
      StrSet remaining;
      for (const string& nm : lowered_names) {
        if (!bound.contains(nm)) {
          remaining.insert(nm);
        }
      }
      for (const auto& child : node.children) {
        if (auto hit = FirstWrappedQualifierRef(*child, remaining)) {
          return hit;
        }
      }
      return std::nullopt;
    }
  }
  if (node.kind == "PathExpression" && node.children.size() >= 2 &&
      node.children.front()->kind == "Identifier") {
    if (auto id = Identifier(*node.children.front());
        id.HasValue() && lowered_names.contains(Lower(id.Value()))) {
      auto full = Path(node);
      return full.HasValue() ? full.Value() : id.Value();
    }
  }
  const bool skip_direct_path =
      node.kind == "TablePathExpression" || node.kind == "TableClause";
  const Node* callee =
      (node.kind == "FunctionCall" && !node.children.empty() &&
       node.children.front()->kind == "PathExpression")
          ? node.children.front().get()
          : (node.kind == "TVF" ? node.Child("PathExpression") : nullptr);
  for (const auto& child : node.children) {
    if ((skip_direct_path && child->kind == "PathExpression") ||
        child.get() == callee) {
      continue;
    }
    if (auto hit = FirstWrappedQualifierRef(*child, lowered_names)) {
      return hit;
    }
  }
  return std::nullopt;
}

std::unique_ptr<Node> CloneAstNode(const Node& node, SV rebind_from = {},
                                   SV rebind_to = {}) {
  auto clone = std::make_unique<Node>();
  clone->kind = node.kind;
  clone->detail = node.detail;
  clone->start = node.start;
  clone->end = node.end;
  clone->children.reserve(node.children.size());
  if (rebind_from.empty() ||
      In(node.kind, {"StarExceptList", "SimpleType", "SelectAs", "Hint"})) {
    for (const auto& child : node.children) {
      clone->children.push_back(CloneAstNode(*child));
    }
    return clone;
  }
  if (node.kind == "Select" || node.kind == "Query") {
    StrSet bound;
    CollectSelectFromAliases(node, &bound);
    if (bound.contains(Lower(rebind_from))) {
      for (const auto& child : node.children) {
        clone->children.push_back(CloneAstNode(*child));
      }
      return clone;
    }
  }
  const bool skip_direct_path =
      node.kind == "TablePathExpression" || node.kind == "TableClause";
  const Node* callee =
      (node.kind == "FunctionCall" && !node.children.empty() &&
       node.children.front()->kind == "PathExpression")
          ? node.children.front().get()
          : (node.kind == "TVF" ? node.Child("PathExpression") : nullptr);
  for (const auto& child : node.children) {
    const bool skip = (skip_direct_path && child->kind == "PathExpression") ||
                      child.get() == callee;
    clone->children.push_back(
        skip ? CloneAstNode(*child)
             : CloneAstNode(*child, rebind_from, rebind_to));
  }
  if (node.kind == "PathExpression" && clone->children.size() >= 2 &&
      clone->children.front()->kind == "Identifier") {
    if (auto id = Identifier(*clone->children.front());
        id.HasValue() && IdentifierEquals(id.Value(), rebind_from)) {
      clone->children.front()->detail = string(rebind_to);
    }
  }
  return clone;
}

void AnalyzeUdfBody(const Node& node,
                    const std::vector<std::pair<string, bool>>& parameters,
                    std::vector<size_t>* counts, bool* simple) {
  static const StrSet kAggregateNames = {
      "count",   "sum",       "avg",        "min",         "max",
      "countif", "array_agg", "string_agg", "logical_and", "logical_or"};
  if (node.kind == "Query" || node.kind == "ExpressionSubquery" ||
      node.kind == "TableSubquery" || node.kind == "AnalyticFunctionCall") {
    *simple = false;
    return;
  }
  if (node.kind == "PathExpression" && node.children.size() == 1 &&
      node.children[0]->kind == "Identifier") {
    auto id_or = Identifier(*node.children[0]);
    if (!id_or.HasValue()) {
      *simple = false;
      return;
    }
    const string lower = Lower(id_or.Value());
    for (size_t i = 0; i < parameters.size(); ++i) {
      if (parameters[i].first == lower) {
        ++(*counts)[i];
      }
    }
    return;
  }
  if (node.kind == "FunctionCall" && !node.children.empty() &&
      node.children.front()->kind == "PathExpression") {
    auto fn_or = Path(*node.children.front());
    if (!fn_or.HasValue() || kAggregateNames.contains(Lower(fn_or.Value()))) {
      *simple = false;
    }
  }
  for (const auto& child : node.children) {
    AnalyzeUdfBody(*child, parameters, counts, simple);
  }
}

// Qualified hints (engine.name) are ignored; unqualified hints are rejected.
Status RejectUnsupportedHints(const Node& node) {
  if (node.kind == "HintEntry") {
    size_t leading_ids = 0;
    for (const auto& child : node.children) {
      if (child->kind != "Identifier") {
        break;
      }
      ++leading_ids;
    }
    if (leading_ids <= 1) {
      string hint_name;
      if (!node.children.empty()) {
        auto hint_id = Identifier(*node.children.front());
        hint_name = hint_id.HasValue() ? hint_id.MoveValue()
                                       : hint_id.GetStatus().GetMessage();
      }
      return AstStatus("Unsupported hint: " + hint_name);
    }
  }
  for (const auto& child : node.children) {
    RETURN_IF_FAIL(RejectUnsupportedHints(*child));
  }
  return Status::kSuccess;
}

JoinType ParseJoinType(SV detail) {
  static constexpr std::array<std::pair<SV, JoinType>, 4> kMap = {{
      {"COMMA", JoinType::kCross},
      {"LEFT", JoinType::kLeft},
      {"RIGHT", JoinType::kRight},
      {"FULL", JoinType::kFull},
  }};
  return Lookup(kMap, detail).value_or(JoinType::kInner);
}

StatusOr<Expr> BuildUsingCondition(const Node& using_clause, StrVec* using_cols,
                                   SV error_message) {
  ASSIGN_OR_RETURN(StrVec, cols, CollectIdentifiers(using_clause));
  ExprVec eqs;
  eqs.reserve(cols.size());
  for (const string& col : cols) {
    eqs.push_back(BinaryExpressionExp(
        ColumnValueExp(col), BinaryOperation::kEquals, ColumnValueExp(col)));
  }
  Expr condition = FoldBinary(std::move(eqs), BinaryOperation::kAnd);
  if (!condition) {
    return AstStatus(string(error_message));
  }
  *using_cols = std::move(cols);
  return condition;
}

Status ParseJoinClauses(const Node& join, const Node** on,
                        const Node** using_clause,
                        std::vector<const Node*>* operands = nullptr) {
  if (join.detail.starts_with("NATURAL")) {
    return AstErr("unsupported NATURAL join");
  }
  for (const auto& child : join.children) {
    const SV k = child->kind;
    if (operands != nullptr && In(k, {"TablePathExpression", "TableSubquery",
                                      "Join", "ParenthesizedJoin", "TVF"})) {
      operands->push_back(child.get());
    } else if (k == "OnClause") {
      *on = child.get();
    } else if (*using_clause == nullptr && k.starts_with("Using")) {
      *using_clause = child.get();
    }
  }
  return Status::kSuccess;
}

SetOperationKind ParseSetOpKind(SV type_text, SV mode_text) {
  const bool is_all = Contains(mode_text, "ALL");
  if (Contains(type_text, "INTERSECT")) {
    return is_all ? SetOperationKind::kIntersectAll
                  : SetOperationKind::kIntersect;
  }
  if (Contains(type_text, "EXCEPT")) {
    return is_all ? SetOperationKind::kExceptAll : SetOperationKind::kExcept;
  }
  return (is_all && !Contains(mode_text, "DISTINCT"))
             ? SetOperationKind::kUnionAll
             : SetOperationKind::kUnion;
}

StatusOr<SetOperationMatch> ParseSetOpMatch(const Node& metadata) {
  SetOperationMatch match;
  const Node* match_node = metadata.Child("SetOperationColumnMatchMode");
  if (match_node == nullptr) {
    return match;
  }
  const string t = UpperCopy(SliceSource(match_node));
  match.corresponding = Contains(t, "CORRESPONDING") &&
                        !Contains(t, "STRICT") && !Contains(t, "BY NAME");
  match.by_name = !match.corresponding;
  if (const Node* list_node = metadata.Child("ExpressionList")) {
    RETURN_IF_FAIL(SetFrom(CollectIdentifiers(*list_node), &match.columns));
  }
  return match;
}

using SetOpMeta = std::optional<std::pair<SetOperationKind, SetOperationMatch>>;

StatusOr<SetOpMeta> ParseSetOpMetadata(const Node& metadata, bool skip_empty) {
  const string type_text =
      UpperCopy(SliceSource(metadata.Child("SetOperationType")));
  const string mode_text =
      UpperCopy(SliceSource(metadata.Child("SetOperationAllOrDistinct")));
  if (skip_empty && type_text.empty() && mode_text.empty()) {
    return SetOpMeta{};
  }
  ASSIGN_OR_RETURN(SetOperationMatch, match, ParseSetOpMatch(metadata));
  return SetOpMeta(
      std::make_pair(ParseSetOpKind(type_text, mode_text), std::move(match)));
}

std::vector<const Node*> CollectSetOpOperands(const Node& node) {
  std::vector<const Node*> operands;
  operands.reserve(node.children.size());
  for (const auto& child : node.children) {
    if (child->kind == "Query" || child->kind == "Select" ||
        child->kind == "SetOperation") {
      operands.push_back(child.get());
    }
  }
  return operands;
}

StatusOr<std::vector<OrderTerm>> ParseSelectOrderBy(const Node& order) {
  ASSIGN_OR_RETURN(std::vector<WindowOrderTerm>, parsed,
                   ParseOrderingList(&order));
  std::vector<OrderTerm> terms;
  terms.reserve(parsed.size());
  for (WindowOrderTerm& term : parsed) {
    terms.push_back(
        {std::move(term.expression), term.ascending, term.nulls_first});
  }
  return terms;
}

Status ApplyRecursiveDepthFromAliased(SelectStatement* statement,
                                      const Node& aliased,
                                      const string& cte_name) {
  const Node* modifiers = aliased.Child("AliasedQueryModifiers");
  const Node* depth_modifier = modifiers != nullptr
                                   ? modifiers->Child("RecursionDepthModifier")
                                   : nullptr;
  if (depth_modifier == nullptr) {
    return Status::kSuccess;
  }
  RecursiveDepthSpec spec;
  ASSIGN_OR_RETURN(string, depth_column, Alias(*depth_modifier));
  if (!depth_column.empty()) {
    spec.column = std::move(depth_column);
  }
  const auto bounds = depth_modifier->Children("IntOrUnbounded");
  auto bound_value = [&](size_t index, int64_t fallback,
                         bool* is_literal) -> StatusOr<int64_t> {
    *is_literal = false;
    if (index >= bounds.size()) {
      return fallback;
    }
    if (const Node* lit = bounds[index]->Child("IntLiteral")) {
      ASSIGN_OR_RETURN(uint64_t, parsed_bound, ParseUnsignedLiteral(*lit));
      if (!std::in_range<int64_t>(parsed_bound)) {
        return AstStatus("WITH DEPTH bound is outside the supported range");
      }
      *is_literal = true;
      return static_cast<int64_t>(parsed_bound);
    }
    return fallback;
  };
  ASSIGN_OR_RETURN(int64_t, lower, bound_value(0, 0, &spec.lower_is_literal));
  ASSIGN_OR_RETURN(int64_t, upper,
                   bound_value(1, std::numeric_limits<int64_t>::max(),
                               &spec.upper_is_literal));
  spec.lower = lower;
  spec.upper = upper;
  statement->SetRecursiveDepth(cte_name, std::move(spec));
  return Status::kSuccess;
}

struct WithEntry {
  const Node* aliased;
  const Node* name;
  const Node* body;
};

std::vector<WithEntry> WithEntries(const Node& with) {
  std::vector<WithEntry> entries;
  for (const Node* entry : with.Children("WithClauseEntry")) {
    const Node* aliased = entry->Child("AliasedQuery");
    const Node* name =
        aliased != nullptr ? aliased->Child("Identifier") : nullptr;
    const Node* body = aliased != nullptr ? aliased->Child("Query") : nullptr;
    if (name != nullptr && body != nullptr) {
      entries.push_back({.aliased = aliased, .name = name, .body = body});
    }
  }
  return entries;
}

// Definition a call to `lowered` expands. SAFE.<fn> expands <fn>.
const SqlUdf* FindCalledUdf(const string& lowered) {
  constexpr SV kSafe = "safe.";
  const SqlUdf* udf = FindUdf(lowered);
  return udf == nullptr && lowered.starts_with(kSafe)
             ? FindUdf(lowered.substr(kSafe.size()))
             : udf;
}

// Lowercase name of the relation `node` reads or calls, empty if none.
string LoweredPath(const Node& node) {
  const Node* path = node.Child("PathExpression");
  const auto name = path != nullptr ? Path(*path) : StatusOr<string>("");
  return name.HasValue() ? Lower(name.Value()) : string();
}

bool NamesTable(const Node& node) {
  return node.kind == "TablePathExpression" || node.kind == "TableClause";
}

// Calls `visit(node, in_definition)` for every node of `root` and of the view
// and SQL function definitions it expands, directly or through others.
template <typename Fn>
void VisitWithDefinitions(const Node& root, const Fn& visit) {
  const auto* views = FindViewRegistry();
  std::unordered_set<const Node*> expanded;
  std::vector<std::pair<const Node*, bool>> pending{{&root, false}};
  const auto expand = [&](const Node* definition) {
    if (definition != nullptr && expanded.insert(definition).second) {
      pending.emplace_back(definition, true);
    }
  };
  while (!pending.empty()) {
    const auto [node, in_definition] = pending.back();
    pending.pop_back();
    visit(*node, in_definition);
    if (node->kind == "TVF" || node->kind == "FunctionCall") {
      if (const SqlUdf* udf = FindCalledUdf(LoweredPath(*node))) {
        expand(udf->body);
        for (const auto& default_value : udf->default_values) {
          expand(default_value.get());
        }
      }
    } else if (node->kind == "TablePathExpression" && views != nullptr) {
      if (const auto view = views->find(LoweredPath(*node));
          view != views->end()) {
        expand(view->second.query.get());
      }
    }
    for (const auto& child : node->children) {
      pending.emplace_back(child.get(), in_definition);
    }
  }
}

// Lowercase names of the tables read inside the views and SQL functions
// `query` expands, directly or through other definitions.
StrSet TablesReadByExpandedDefinitions(const Node& query) {
  StrSet tables;
  const auto* views = FindViewRegistry();
  if ((views == nullptr || views->empty()) &&
      !HasUdfDefinitionsForCurrentScope()) {
    return tables;
  }
  VisitWithDefinitions(query, [&](const Node& node, bool in_definition) {
    if (in_definition && NamesTable(node)) {
      tables.insert(LoweredPath(node));
    }
  });
  return tables;
}

// Outermost query being visited.
struct RootQuery {
  const Node* node{nullptr};
  // Lowercase names a generated CTE name must avoid: every relation the whole
  // statement declares or reads, and the names generated so far.
  std::optional<StrSet> used_names;
};
thread_local RootQuery* t_root_query = nullptr;

string UnusedCteName(const string& cte_name) {
  std::optional<StrSet>& used = t_root_query->used_names;
  if (!used.has_value()) {
    used.emplace();
    VisitWithDefinitions(*t_root_query->node, [&](const Node& node, bool) {
      if (NamesTable(node)) {
        used->insert(LoweredPath(node));
      } else if (node.kind == "AliasedQuery") {
        const Node* id = node.Child("Identifier");
        if (const auto name =
                id != nullptr ? Identifier(*id) : StatusOr<string>("");
            name.HasValue()) {
          used->insert(Lower(name.Value()));
        }
      }
    });
  }
  const string base = cte_name + "$with";
  string candidate = base;
  for (size_t i = 0; !used->insert(Lower(candidate)).second; ++i) {
    candidate = base + std::to_string(i);
  }
  return candidate;
}

const string* FindVisibleCte(SV name) {
  const string lowered = Lower(name);
  for (const auto* scope = t_cte_scope; scope != nullptr;
       scope = scope->outer) {
    if (const auto it = scope->names.find(lowered); it != scope->names.end()) {
      return &it->second;
    }
  }
  return nullptr;
}

// Scope of the main body of `query`: every WITH name is visible. Expanding a
// definition splices its table names into `query`, so a CTE with one of those
// names is renamed to keep the spliced reference on the catalog. So is one
// that hides an outer CTE, and every CTE of a `hoisted` query: the statement
// that carries them, or that the planner lifts them to, holds other text too.
StatusOr<CteNameScope> DeclareCteNames(const Node& query, const Node& with,
                                       bool hoisted) {
  CteNameScope scope{.outer = t_cte_scope, .names = {}};
  const StrSet spliced = TablesReadByExpandedDefinitions(query);
  for (const WithEntry& entry : WithEntries(with)) {
    ASSIGN_OR_RETURN(string, cte_name, Identifier(*entry.name));
    string lowered = Lower(cte_name);
    const bool rename = hoisted || spliced.contains(lowered) ||
                        FindVisibleCte(lowered) != nullptr;
    string target = rename ? UnusedCteName(cte_name) : "";
    scope.names.try_emplace(std::move(lowered), std::move(target));
  }
  return scope;
}

// Appends the WITH entries of `from` to those of `to`.
void MoveWithQueries(SelectStatement* from, SelectStatement* to) {
  for (const string& name : from->WithQueryOrder()) {
    const auto it = from->WithQueries().find(name);
    if (it == from->WithQueries().end()) {
      continue;
    }
    if (from->IsRecursiveWith(name)) {
      to->AddRecursiveWithQuery(name, it->second);
    } else {
      to->AddWithQuery(name, it->second);
    }
    if (const auto* depth = from->RecursiveDepthOf(name)) {
      to->SetRecursiveDepth(name, *depth);
    }
  }
  from->ClearWithQueries();
}

// Requires `t_cte_scope` to be the scope DeclareCteNames built for `query`.
Status ApplyWithClause(const Node& query, SelectStatement* statement) {
  const Node* with = query.Child("WithClause");
  if (with == nullptr) {
    return Status::kSuccess;
  }
  const bool recursive = Lower(with->detail).find("recursive") != kNpos;
  // Entries hoisted from a parenthesized query may read the ones declared here.
  SelectStatement hoisted;
  MoveWithQueries(statement, &hoisted);
  const CteNameScope& declared = *t_cte_scope;
  // A non-recursive body sees only the entries before it, never itself.
  CteNameScope earlier{.outer = declared.outer, .names = {}};
  const ScopedCteNames body_scope(recursive ? &declared : &earlier);
  for (const auto& [aliased, name, body] : WithEntries(*with)) {
    ASSIGN_OR_RETURN(string, cte_name, Identifier(*name));
    ASSIGN_OR_RETURN(SelectPtr, cte_query, VisitQuery(*body));
    const auto declaration = declared.names.find(Lower(cte_name));
    if (declaration != declared.names.end()) {
      earlier.names.insert(*declaration);
      if (!declaration->second.empty()) {
        cte_name = declaration->second;
      }
    }
    if (recursive) {
      statement->AddRecursiveWithQuery(cte_name, std::move(cte_query));
      RETURN_IF_FAIL(
          ApplyRecursiveDepthFromAliased(statement, *aliased, cte_name));
    } else {
      statement->AddWithQuery(cte_name, std::move(cte_query));
    }
  }
  MoveWithQueries(&hoisted, statement);
  return Status::kSuccess;
}

StatusOr<std::optional<int64_t>> TryEvalFoldedInt64(const Node& node,
                                                    bool eval_expr,
                                                    bool check_reduce,
                                                    bool strict_offset) {
  auto folded_or = VisitExpression(node);
  if (!folded_or.HasValue()) {
    if (strict_offset) {
      return folded_or.GetStatus();
    }
    return std::optional<int64_t>{};
  }
  Expr folded = folded_or.MoveValue();
  std::optional<Value> constant;
  if (folded && !eval_expr && folded->Type() == TypeTag::kConstantValue) {
    constant = folded->AsConstantValue().GetValue();
  } else if (folded && eval_expr && folded->TouchedColumns().empty() &&
             (!check_reduce || SafeToReduceEvaluationCount(folded))) {
    RETURN_IF_FAIL(SetFrom(folded->TryEvaluate(Row(), Schema()), &constant));
  } else if (strict_offset) {
    return AstStatus("OFFSET requires a constant integer");
  }
  if (!constant.has_value()) {
    return std::optional<int64_t>{};
  }
  if (constant->type == ValueType::kInt64 && !constant->IsNull() &&
      constant->value.int_value >= 0) {
    return std::optional<int64_t>(constant->value.int_value);
  }
  if (strict_offset) {
    return AstStatus("OFFSET requires a non-negative integer");
  }
  return std::optional<int64_t>{};
}

Status ValidateSelectLimitOperand(const Node& operand, SV clause) {
  if (operand.kind == "NullLiteral") {
    return AstStatus(string(clause) + " must not be NULL");
  }
  if (operand.kind == "UnaryExpression" && operand.detail == "-" &&
      !operand.children.empty() &&
      operand.children.front()->kind == "IntLiteral") {
    return AstStatus(string(clause) + " must be non-negative");
  }
  return Status::kSuccess;
}

StatusOr<size_t> ParseWrapperBound(const Node& node, SV clause,
                                   bool strict_offset, bool eval_expr = true) {
  const string range_err = string(clause) + " is outside the supported range";
  if (node.kind == "IntLiteral") {
    ASSIGN_OR_RETURN(uint64_t, parsed, ParseUnsignedLiteral(node));
    if (!std::in_range<size_t>(parsed)) {
      return AstStatus(range_err);
    }
    return static_cast<size_t>(parsed);
  }
  ASSIGN_OR_RETURN(std::optional<int64_t>, val,
                   TryEvalFoldedInt64(node, eval_expr, true, strict_offset));
  if (val.has_value()) {
    if (!std::in_range<size_t>(*val)) {
      return AstStatus(range_err);
    }
    return static_cast<size_t>(*val);
  }
  return AstStatus(string(clause) +
                   " requires an integer literal in this engine");
}

Status ApplyWrapperLimitOffset(const Node& lo, SelectStatement* s) {
  if (HasWithTies(lo)) {
    s->SetWithTies(true);
  }
  if (const Node* limit_node = lo.Child("Limit")) {
    if (const Node* c = FirstChildExcept(*limit_node, {"Location", "Hint"});
        c != nullptr && c->kind != "LimitAll") {
      ASSIGN_OR_RETURN(size_t, lim, ParseWrapperBound(*c, "LIMIT", false));
      s->SetLimit(lim);
    }
  }
  for (const auto& c : lo.children) {
    if (IsLimitOffsetSkip(c->kind)) {
      continue;
    }
    if (c->kind == "Offset") {
      for (const auto& sub : c->children) {
        if (!IsAstTrivia(sub->kind)) {
          ASSIGN_OR_RETURN(size_t, off,
                           ParseWrapperBound(*sub, "OFFSET", true));
          s->SetOffset(off);
        }
      }
      continue;
    }
    ASSIGN_OR_RETURN(size_t, off, ParseWrapperBound(*c, "OFFSET", false));
    s->SetOffset(off);
  }
  return Status::kSuccess;
}

Status ValidateSelectAsProjections(
    const string& message_name,
    const std::vector<std::pair<string, const Node*>>& named,
    NamedVec* projections);

StatusOr<TableSampleSpec> VisitTableSample(const Node& sc) {
  const Node* mn = sc.Child("Identifier");
  const Node* sn = sc.Child("SampleSize");
  if (mn == nullptr || sn == nullptr) {
    return AstErr("incomplete TABLESAMPLE clause");
  }
  ASSIGN_OR_RETURN(string, raw_m, Identifier(*mn));
  const string mname = UpperCopy(raw_m);
  static constexpr std::array<std::pair<SV, TableSampleMethod>, 3> kMethods = {{
      {"BERNOULLI", TableSampleMethod::kBernoulli},
      {"RESERVOIR", TableSampleMethod::kReservoir},
      {"SYSTEM", TableSampleMethod::kSystem},
  }};
  const auto m = Lookup(kMethods, mname);
  if (!m) {
    return AstStatus("unsupported TABLESAMPLE method " + mname);
  }
  TableSampleSpec sample;
  sample.method = *m;
  // Strip comments (outside single-quoted strings) before detecting the unit.
  string st = UpperCopy(SliceSource(sn));
  for (size_t i = 0; i + 1 < st.size();) {
    if (st[i] == '\'') {
      const size_t e = st.find('\'', i + 1);
      i = e == kNpos ? st.size() : e + 1;
    } else if (st[i] == '/' && st[i + 1] == '*') {
      const size_t e = st.find("*/", i + 2);
      if (e == kNpos) {
        break;
      }
      st.erase(i, e + 2 - i);
    } else if (st[i] == '-' && st[i + 1] == '-') {
      const size_t e = st.find('\n', i + 2);
      st.erase(i, e == kNpos ? e : e - i);
    } else {
      ++i;
    }
  }
  if (Contains(st, "PERCENT")) {
    sample.unit = TableSampleUnit::kPercent;
  } else if (Contains(st, "ROWS")) {
    sample.unit = TableSampleUnit::kRows;
  } else {
    return AstStatus("TABLESAMPLE unit requires the original SQL source");
  }
  if ((sample.method == TableSampleMethod::kReservoir) !=
      (sample.unit == TableSampleUnit::kRows)) {
    return AstStatus("TABLESAMPLE method and unit are incompatible");
  }
  const Node* se = FirstChildExcept(*sn, {"PartitionBy", "Location"});
  if (se == nullptr) {
    return AstStatus("TABLESAMPLE clause has no size");
  }
  RETURN_IF_FAIL(VisitInto(*se, &sample.size));
  if (const Node* part = sn->Child("PartitionBy")) {
    if (sample.method != TableSampleMethod::kReservoir) {
      return AstStatus("PARTITION BY is only valid for RESERVOIR TABLESAMPLE");
    }
    for (const auto& c : part->children) {
      if (c->kind == "ExpressionList") {
        for (const auto& item : c->children) {
          if (item->kind != "Location") {
            RETURN_IF_FAIL(VisitPush(*item, &sample.partition_by));
          }
        }
      } else if (c->kind != "Location") {
        RETURN_IF_FAIL(VisitPush(*c, &sample.partition_by));
      }
    }
    if (sample.partition_by.empty()) {
      return AstStatus("TABLESAMPLE PARTITION BY is empty");
    }
  }
  const Node* suffix = sc.Child("SampleSuffix");
  if (const Node* ww = ChildOr(sc, suffix, "WithWeight")) {
    sample.with_weight = true;
    if (const Node* alias = ww->Child("Alias")) {
      if (const Node* id = alias->Child("Identifier")) {
        RETURN_IF_FAIL(SetFrom(Identifier(*id), &sample.weight_alias));
      }
    }
  }
  if (sample.weight_alias.empty()) {
    return AstStatus("TABLESAMPLE weight alias is empty");
  }
  if (const Node* rep = ChildOr(sc, suffix, "RepeatableClause")) {
    const Node* seed = FirstChildExcept(*rep, {"Location"});
    if (seed == nullptr) {
      return AstStatus("TABLESAMPLE REPEATABLE has no seed");
    }
    RETURN_IF_FAIL(SetFrom(VisitExpression(*seed), &sample.repeatable_seed));
  }
  return sample;
}

struct ParsedTvfArg {
  string name;
  const Node* value{nullptr};
};

StatusOr<ParsedTvfArg> ParseTvfArg(const Node& argument, SV label,
                                   SV missing_name_err) {
  const Node* arg_node = FirstChildExcept(argument, {"Location"});
  if (arg_node == nullptr) {
    return AstStatus(string(label) + " has an empty argument");
  }
  ParsedTvfArg out;
  if (arg_node->kind == "NamedArgument") {
    ASSIGN_OR_RETURN(string, pname, ReqIdent(*arg_node, missing_name_err));
    out.name = Lower(pname);
    out.value = FirstChildExcept(*arg_node, {"Location", "Identifier"});
    if (out.value == nullptr) {
      return AstStatus(string(label) + " argument " + out.name + " is empty");
    }
  } else {
    out.value = arg_node;
  }
  return out;
}

Status VisitVectorSearchTvf(const Node& node, SelectSource* source) {
  if (node.Child("SampleClause") != nullptr) {
    return AstStatus("TABLESAMPLE is not valid directly on VECTOR_SEARCH");
  }
  VectorSearchSpec spec;
  size_t positional = 0;
  bool seen_named = false;
  StrSet seen;
  auto get_str = [](const Node& n, string* dst) -> Status {
    if (n.kind != "StringLiteral") {
      return AstStatus("VECTOR_SEARCH expected string literal");
    }
    ASSIGN_OR_RETURN(Expr, e, VisitExpression(n));
    const Value* v = ConstOf(e, ValueType::kVarChar);
    if (v == nullptr) {
      return AstStatus("VECTOR_SEARCH expected string literal");
    }
    *dst = string(v->value.varchar_value);
    return Status::kSuccess;
  };
  enum ArgSlot {
    kBase = 0,
    kCol = 1,
    kQuery = 2,
    kTopK = 3,
    kEf = 4,
    kIdx = 5
  };
  static constexpr std::array<SV, 6> kCanon = {
      "base_table", "column_to_search", "query_value",
      "top_k",      "ef_search",        "index_name"};
  static constexpr std::array<std::pair<SV, ArgSlot>, 9> kArgMap = {{
      {"base_table", kBase},
      {"column_to_search", kCol},
      {"column", kCol},
      {"query_value", kQuery},
      {"query", kQuery},
      {"top_k", kTopK},
      {"ef_search", kEf},
      {"index_name", kIdx},
      {"index", kIdx},
  }};
  for (const Node* a : node.Children("TVFArgument")) {
    ASSIGN_OR_RETURN(ParsedTvfArg, arg,
                     ParseTvfArg(*a, "VECTOR_SEARCH",
                                 "VECTOR_SEARCH named argument without name"));
    const bool is_pos = arg.name.empty();
    if (!is_pos) {
      seen_named = true;
    } else if (seen_named) {
      return AstStatus(
          "VECTOR_SEARCH positional argument cannot follow a named argument");
    }
    ArgSlot slot = kBase;
    if (is_pos) {
      const size_t pos = positional++;
      if (pos >= 5) {
        return AstStatus(
            "VECTOR_SEARCH unexpected extra positional argument at position " +
            std::to_string(pos + 1));
      }
      slot = static_cast<ArgSlot>(pos);
    } else if (auto found = Lookup(kArgMap, arg.name)) {
      slot = *found;
    } else {
      return AstStatus("VECTOR_SEARCH unknown argument: " + arg.name);
    }
    if (!seen.emplace(kCanon[slot]).second) {
      return AstStatus("VECTOR_SEARCH duplicate argument: " +
                       (is_pos ? string(kCanon[slot]) : arg.name));
    }
    if (slot == kBase) {
      if (arg.value->kind != "TableClause") {
        return AstStatus(
            "VECTOR_SEARCH first argument must be TABLE <table_name>");
      }
      RETURN_IF_FAIL(
          SetFrom(ReqPath(*arg.value,
                          "VECTOR_SEARCH TABLE argument missing table name"),
                  &spec.table));
    } else if (slot == kCol || slot == kIdx) {
      RETURN_IF_FAIL(
          get_str(*arg.value, slot == kCol ? &spec.column : &spec.index_name));
    } else {
      Expr* dst = slot == kQuery
                      ? &spec.query
                      : (slot == kTopK ? &spec.top_k : &spec.ef_search);
      RETURN_IF_FAIL(VisitInto(*arg.value, dst));
    }
  }
  if (spec.table.empty() || spec.column.empty() || spec.query == nullptr) {
    return AstStatus(
        "VECTOR_SEARCH requires (TABLE <table>, '<column>', <query>)");
  }
  if (!spec.top_k) {
    spec.top_k = IntConst(10);
  }
  if (!spec.ef_search) {
    spec.ef_search = IntConst(0);
  }
  source->table = spec.table;
  source->vector_search = std::move(spec);
  return Status::kSuccess;
}

Status VisitGenerateSeriesTvf(const Node& node, const string& fn,
                              SelectSource* source) {
  if (node.Child("SampleClause") != nullptr) {
    return AstStatus("TABLESAMPLE is not valid directly on a table function");
  }
  static constexpr std::array<SV, 3> kParams = {"start", "stop", "step"};
  std::array<Expr, 3> args;
  std::array<bool, 3> bound{false, false, false};
  size_t next_pos = 0;
  const string label = "table function " + fn;
  for (const Node* a : node.Children("TVFArgument")) {
    ASSIGN_OR_RETURN(
        ParsedTvfArg, arg,
        ParseTvfArg(*a, label, label + " has a named argument without a name"));
    size_t idx = 0;
    if (!arg.name.empty()) {
      const auto* it = std::ranges::find(kParams, arg.name);
      if (it == kParams.end()) {
        return AstStatus(label + " has no argument named " + arg.name);
      }
      idx = static_cast<size_t>(it - kParams.begin());
    } else {
      idx = next_pos++;
      if (idx >= kParams.size()) {
        return AstStatus("too many arguments for " + label);
      }
    }
    if (bound[idx]) {
      return AstStatus("duplicate argument " + string(kParams[idx]) + " for " +
                       label);
    }
    RETURN_IF_FAIL(VisitInto(*arg.value, &args[idx]));
    bound[idx] = true;
  }
  if (!bound[0] || !bound[1]) {
    return AstStatus(label + " requires START and STOP arguments");
  }
  ExprVec call_args{std::move(args[0]), std::move(args[1])};
  if (bound[2]) {
    call_args.push_back(std::move(args[2]));
  }
  source->unnest = FunctionCallExp("generate_series", std::move(call_args));
  if (source->alias.empty()) {
    source->alias = "value";
  }
  return Status::kSuccess;
}

Status VisitUserTvf(const Node& node, const string& function_name,
                    const string& lower_fn, SelectSource* source) {
  const SqlUdf* tvf = FindUdf(lower_fn);
  if (tvf == nullptr) {
    return AstStatus("unknown table function " + function_name);
  }
  if (tvf->body == nullptr) {
    return AstStatus("table function " + function_name + " has no body");
  }
  auto eval_const = [&](const Expr& e, SV err) -> StatusOr<Expr> {
    StatusOr<Value> c = ContainsNonImmutableCall(e)
                            ? StatusOr<Value>(Status::kInvalidArgument)
                            : e->TryEvaluate(Row(), Schema());
    if (!c.HasValue()) {
      return AstStatus(string(err) + function_name);
    }
    return ConstantValueExp(c.MoveValue());
  };
  ExprMap bindings;
  size_t arg_index = 0;
  for (const Node* argument : node.Children("TVFArgument")) {
    if (arg_index >= tvf->parameters.size()) {
      return AstStatus("too many arguments for table function " +
                       function_name);
    }
    const Node* expr_node = FirstChildExcept(*argument, {"Location"});
    if (expr_node == nullptr) {
      return AstStatus("table function " + function_name + " argument " +
                       std::to_string(arg_index) + " is empty");
    }
    ASSIGN_OR_RETURN(Expr, arg_expr, VisitExpression(*expr_node));
    RETURN_IF_FAIL(SetFrom(
        eval_const(arg_expr, "table function arguments must be constant: "),
        &bindings[tvf->parameters[arg_index++].first]));
  }
  const ScopedCteNames definition_scope(nullptr);
  for (; arg_index < tvf->parameters.size(); ++arg_index) {
    const auto& default_expr = tvf->default_values[arg_index];
    if (default_expr == nullptr) {
      return AstStatus("missing argument " + tvf->parameters[arg_index].first +
                       " for table function " + function_name);
    }
    const VisitSourceScope defining_source(tvf->table_function_source);
    ASSIGN_OR_RETURN(Expr, def_expr, VisitExpression(*default_expr));
    RETURN_IF_FAIL(SetFrom(
        eval_const(def_expr,
                   "table function DEFAULT arguments must be constant: "),
        &bindings[tvf->parameters[arg_index].first]));
  }
  const ScopedDepthGuard tvf_guard(tls_udf_expansion_depth,
                                   kMaxUdfExpansionDepth);
  if (tvf_guard.failed()) {
    return AstStatus("table function expansion too deep: " + function_name);
  }
  SelectPtr body_stmt;
  {
    const VisitSourceScope defining_source(tvf->table_function_source);
    RETURN_IF_FAIL(SetFrom(VisitQuery(*tvf->body), &body_stmt));
  }
  if (source->alias.empty()) {
    source->alias = lower_fn;
  }
  source->query = SubstituteInSelect(*body_stmt, bindings);
  return Status::kSuccess;
}

StatusOr<SelectSource> VisitTableSource(const Node& node, JoinType join_type,
                                        Expression join_condition) {
  // Suspend the innermost UDF bound-name mask while resolving FROM sources.
  std::optional<StrSet> restored_mask;
  if (!t_udf_frames.empty() && !t_udf_bound_masks.empty()) {
    restored_mask = std::move(t_udf_bound_masks.back());
    t_udf_bound_masks.pop_back();
  }
  const ScopeExit restore_mask([&] {
    if (restored_mask.has_value()) {
      t_udf_bound_masks.push_back(std::move(*restored_mask));
    }
  });

  SelectSource source;
  source.join_type = join_type;
  source.join_condition = std::move(join_condition);
  RETURN_IF_FAIL(SetFrom(Alias(node), &source.alias));

  auto capture_offset_alias = [&]() -> Status {
    const Node* with_offset = node.Child("WithOffset");
    if (with_offset == nullptr) {
      with_offset = node.Child("WithOffsetClause");
    }
    if (with_offset == nullptr) {
      for (const auto& child : node.children) {
        if (child->kind.find("Offset") != kNpos) {
          with_offset = child.get();
          break;
        }
      }
    }
    if (with_offset != nullptr) {
      ASSIGN_OR_RETURN(string, off_alias, Alias(*with_offset));
      source.offset_alias = off_alias.empty() ? "offset" : std::move(off_alias);
    }
    return Status::kSuccess;
  };
  auto apply_pivot_or_unpivot = [&](SelectSource s) -> StatusOr<SelectSource> {
    if (const Node* pivot = node.Child("PivotClause")) {
      return ExpandPivotSource(std::move(s), *pivot);
    }
    if (const Node* unpivot = node.Child("UnpivotClause")) {
      return ExpandUnpivotSource(s, *unpivot);
    }
    return s;
  };

  if (node.kind == "TablePathExpression") {
    auto finish_unnest = [&](SV def_alias) -> StatusOr<SelectSource> {
      RETURN_IF_FAIL(capture_offset_alias());
      if (source.alias.empty()) {
        source.alias = string(def_alias);
      }
      return apply_pivot_or_unpivot(std::move(source));
    };
    if (const Node* unnest = node.Child("UnnestExpression")) {
      if (node.Child("SampleClause") != nullptr) {
        return AstStatus("TABLESAMPLE is not valid directly on UNNEST");
      }
      size_t unnest_expr_count = 0;
      for (const auto& child : unnest->children) {
        if (child->kind != "ExpressionWithOptAlias") {
          continue;
        }
        if (++unnest_expr_count > 1) {
          return AstStatus("UNNEST with multiple arrays is not supported");
        }
        if (const Node* ec = FirstChildExcept(*child, {"Location", "Alias"})) {
          RETURN_IF_FAIL(VisitInto(*ec, &source.unnest));
        }
        if (source.alias.empty()) {
          RETURN_IF_FAIL(SetFrom(Alias(*child), &source.alias));
        }
      }
      return finish_unnest("unnest");
    }
    ASSIGN_OR_RETURN(const Node*, path,
                     ReqChildAst(node, "PathExpression", "table without path"));
    ASSIGN_OR_RETURN(StrVec, path_parts, PathParts(*path));
    if (path_parts.size() > 1) {
      if (node.Child("SampleClause") != nullptr) {
        return AstStatus("TABLESAMPLE is not valid directly on an array path");
      }
      RETURN_IF_FAIL(VisitInto(*path, &source.unnest));
      return finish_unnest(path_parts.back());
    }
    const string dotted = std::move(path_parts.front());
    source.table = dotted;
    if (source.alias.empty()) {
      source.alias = source.table;
    }
    const string* cte = FindVisibleCte(dotted);
    if (cte != nullptr && !cte->empty()) {
      source.table = *cte;
    }
    if (const auto* views = FindViewRegistry();
        cte == nullptr && views != nullptr) {
      const auto found_view = views->find(Lower(dotted));
      const bool shadowed_by_temp_table =
          found_view != views->end() && !found_view->second.is_temp &&
          ActiveTempTableDatabaseId() != 0 &&
          ResolveSessionTempTable(ActiveTempTableDatabaseId(), dotted)
              .has_value();
      if (found_view != views->end() && !shadowed_by_temp_table) {
        if (found_view->second.query == nullptr) {
          string msg = "view definition could not be loaded: " + dotted;
          if (!found_view->second.load_error.empty()) {
            msg += " (" + found_view->second.load_error + ")";
          }
          return StatusError(StatusCode::kCorrupt, std::move(msg));
        }
        const ScopedDepthGuard view_guard(tls_view_expansion_depth,
                                          kMaxViewExpansionDepth);
        if (view_guard.failed()) {
          return AstStatus("view expansion too deep: " + dotted);
        }
        const VisitSourceScope defining_source(found_view->second.source);
        const ScopedCteNames definition_scope(nullptr);
        RETURN_IF_FAIL(
            SetFrom(VisitQuery(*found_view->second.query), &source.query));
        source.table.clear();
        if (source.alias.empty()) {
          source.alias = Lower(dotted);
        }
      }
    }
  } else if (node.kind == "TVF") {
    ASSIGN_OR_RETURN(string, function_name,
                     ReqPathAst(node, "table function without name"));
    const string lower_fn = Lower(function_name);
    if (lower_fn == "generate_series") {
      RETURN_IF_FAIL(VisitGenerateSeriesTvf(node, function_name, &source));
      return apply_pivot_or_unpivot(std::move(source));
    }
    if (lower_fn == "vector_search") {
      RETURN_IF_FAIL(VisitVectorSearchTvf(node, &source));
      return apply_pivot_or_unpivot(std::move(source));
    }
    RETURN_IF_FAIL(VisitUserTvf(node, function_name, lower_fn, &source));
  } else if (node.kind == "TableSubquery") {
    ASSIGN_OR_RETURN(
        const Node*, query,
        ReqChildAst(node, "Query", "table subquery missing query"));
    RETURN_IF_FAIL(SetFrom(VisitQuery(*query), &source.query));
    if (HasDetail(node, "lateral") || HasDetail(node, "LATERAL") ||
        HasExplicitLateral(node, *query)) {
      source.is_lateral = true;
    } else if (source.query && source.query->WhereClause()) {
      StrSet local_tables;
      local_tables.reserve(source.query->Sources().size());
      for (const auto& s : source.query->Sources()) {
        if (!s.alias.empty()) {
          local_tables.insert(s.alias);
        }
        if (!s.table.empty()) {
          local_tables.insert(s.table);
        }
      }
      source.is_lateral = std::ranges::any_of(
          source.query->WhereClause()->TouchedColumns(), [&](const auto& col) {
            return !col.schema.empty() && !local_tables.contains(col.schema);
          });
    }
  } else {
    return AstErr("unsupported table source " + node.kind);
  }

  ASSIGN_OR_RETURN(SelectSource, updated,
                   apply_pivot_or_unpivot(std::move(source)));
  if (const Node* sample = node.Child("SampleClause")) {
    RETURN_IF_FAIL(SetFrom(VisitTableSample(*sample), &updated.sample));
  }
  if (const Node* alias_node = node.Child("Alias")) {
    if (const Node* cal = alias_node->Child("ColumnAliasList")) {
      ASSIGN_OR_RETURN(StrVec, col_aliases, CollectIdentifiers(*cal));
      if (!col_aliases.empty()) {
        SelectSource inner = std::move(updated);
        const JoinType outer_join = inner.join_type;
        Expression outer_cond = std::move(inner.join_condition);
        const bool outer_lateral = inner.is_lateral;
        const string outer_alias = inner.alias;
        inner.join_type = JoinType::kCross;
        inner.join_condition = nullptr;
        inner.is_lateral = false;
        inner.alias = inner.table.empty() ? "__col_alias_src" : inner.table;

        auto mods = std::make_shared<StarModifiers>();
        mods->column_aliases = std::move(col_aliases);
        NamedExpression star_item(ColumnName("*"));
        star_item.star_modifiers = std::move(mods);
        auto wrapped_sel = std::make_shared<SelectStatement>();
        wrapped_sel->SetSelectList(NamedVec{std::move(star_item)});
        wrapped_sel->SetSources(std::vector<SelectSource>{std::move(inner)});
        updated = SelectSource(string{}, outer_alias, std::move(wrapped_sel),
                               outer_join, std::move(outer_cond));
        updated.is_lateral = outer_lateral;
      }
    }
  }
  return updated;
}

Status AppendSources(const Node& node, JoinType incoming, Expression condition,
                     std::vector<SelectSource>* sources) {
  if (node.kind == "ParenthesizedJoin") {
    if (node.Child("SampleClause") != nullptr) {
      return AstStatus("TABLESAMPLE on a parenthesized JOIN is not supported");
    }
    ASSIGN_OR_RETURN(const Node*, nested,
                     ReqChildAst(node, "Join", "empty parenthesized join"));
    if (!sources->empty()) {
      SelectSource nested_src;
      nested_src.join_type = incoming;
      nested_src.join_condition = std::move(condition);
      nested_src.from_nested_join = true;
      RETURN_IF_FAIL(AppendSources(*nested, JoinType::kCross, nullptr,
                                   &nested_src.nested_sources));
      sources->push_back(std::move(nested_src));
      return Status::kSuccess;
    }
    const size_t nested_begin = sources->size();
    RETURN_IF_FAIL(
        AppendSources(*nested, incoming, std::move(condition), sources));
    for (size_t i = nested_begin; i < sources->size(); ++i) {
      (*sources)[i].from_nested_join = true;
    }
    return Status::kSuccess;
  }
  if (node.kind != "Join") {
    ASSIGN_OR_RETURN(SelectSource, src,
                     VisitTableSource(node, incoming, std::move(condition)));
    sources->push_back(std::move(src));
    return Status::kSuccess;
  }
  std::vector<const Node*> operands;
  operands.reserve(node.children.size());
  const Node* on = nullptr;
  const Node* using_clause = nullptr;
  RETURN_IF_FAIL(ParseJoinClauses(node, &on, &using_clause, &operands));
  if (operands.size() != 2) {
    return AstErr("join arity");
  }
  RETURN_IF_FAIL(
      AppendSources(*operands[0], incoming, std::move(condition), sources));
  Expression join_expr;
  StrVec using_columns;
  string using_alias;
  if (on != nullptr && !on->children.empty()) {
    RETURN_IF_FAIL(VisitInto(*on->children[0], &join_expr));
  } else if (using_clause != nullptr) {
    RETURN_IF_FAIL(SetFrom(
        BuildUsingCondition(*using_clause, &using_columns,
                            "GoogleSQL AST: unsupported join USING clause"),
        &join_expr));
    if (const Node* ua = using_clause->Child("UsingAlias")) {
      using_alias = ua->detail;
    }
  }
  const size_t right_idx = sources->size();
  RETURN_IF_FAIL(AppendSources(*operands[1], ParseJoinType(node.detail),
                               std::move(join_expr), sources));
  if (!using_columns.empty() && right_idx < sources->size()) {
    (*sources)[right_idx].using_columns = std::move(using_columns);
    if (!using_alias.empty()) {
      (*sources)[right_idx].using_alias = std::move(using_alias);
    }
  }
  return Status::kSuccess;
}

bool IsPlainStar(const NamedExpression& item) {
  return !item.star_modifiers && item.expression != nullptr &&
         item.expression->Type() == TypeTag::kColumnValue &&
         item.expression->AsColumnValue().GetColumnName() == ColumnName("*");
}

bool HasRowLimit(const SelectStatement& s) {
  return s.HasLimit() || s.Offset() != 0 || s.WithTies();
}

bool IsSetOperation(const SelectStatement& s) {
  return !s.UnionAll().empty() || s.GetSetOperationTree() != nullptr;
}

// `SELECT * FROM ...` with at most WHERE, ORDER BY and LIMIT: the output is
// that of the FROM clause, whose range variables are still in scope.
bool IsBareInput(const SelectStatement& s) {
  return s.SelectList().size() == 1 && IsPlainStar(s.SelectList().front()) &&
         !s.Sources().empty() && !IsSetOperation(s) && !s.Distinct() &&
         !s.AsStruct() && !s.ForUpdate() && s.GroupBy().empty() &&
         !s.IsGroupAll() && !s.IsGroupByAll() && s.GroupingSets().empty() &&
         !s.Having() && !s.Qualify();
}

// Whether `e` means the same wherever its range variables are visible.
bool ReadsOnlyQualifiedColumns(const Expr& e) {
  if (!e || ExpressionContainsQuery(e) || ContainsNonImmutableCall(e)) {
    return false;
  }
  const auto columns = e->TouchedColumns();
  return !columns.empty() &&
         std::ranges::none_of(
             columns, [](const ColumnName& c) { return c.schema.empty(); });
}

// Gives the items of `list` distinct names and returns the SELECT list that
// reads them back from `alias` under the original ones. Returns nullopt if no
// name is repeated.
std::optional<NamedVec> SeparateRepeatedNames(const string& alias,
                                              NamedVec* list) {
  StrSet names;
  bool repeated = false;
  for (const NamedExpression& item : *list) {
    const string name = ProjectionOutputName(item);
    repeated |= !name.empty() && !names.insert(Lower(name)).second;
  }
  if (!repeated) {
    return std::nullopt;
  }
  NamedVec outer;
  outer.reserve(list->size());
  StrSet seen;
  for (NamedExpression& item : *list) {
    const string name = ProjectionOutputName(item);
    string slot = name;
    if (name.empty() || !seen.insert(Lower(name)).second) {
      for (size_t n = 1; slot.empty() || !names.insert(Lower(slot)).second;) {
        slot = name + "$" + std::to_string(++n);
      }
    }
    item.name = slot;
    outer.emplace_back(name, ColumnValueExp(ColumnName(alias, slot)));
  }
  return outer;
}

// `SELECT * FROM (input) AS alias`. A derived table resolves columns by name,
// so repeated names of an explicit SELECT list travel under distinct ones.
SelectPtr WrapPipeInput(SelectPtr input, const string& alias) {
  std::optional<NamedVec> outer;
  if (!IsSetOperation(*input) && !input->AsStruct() && !input->Having() &&
      !input->Qualify() && !HasUnexpandedStar(input->SelectList())) {
    NamedVec inner = input->SelectList();
    outer = SeparateRepeatedNames(alias, &inner);
    if (outer.has_value()) {
      input->SetSelectList(std::move(inner));
    }
  }
  auto wrapper = std::make_shared<SelectStatement>();
  SelectSource source;
  source.query = std::move(input);
  source.alias = alias;
  source.join_type = JoinType::kCross;
  wrapper->SetSources({std::move(source)});
  wrapper->SetSelectList(outer.has_value()
                             ? std::move(*outer)
                             : NamedVec{{"*", ColumnValueExp("*")}});
  return wrapper;
}

// Marks shapes that need relational evaluation.
void MarkRelationalShapes(SelectStatement* stmt) {
  const auto need_rel = [](const Expr& e) {
    return NeedsRelationalEvaluation(e);
  };
  for (const SelectSource& s : stmt->Sources()) {
    const bool plain_left = s.join_type == JoinType::kLeft && !s.query &&
                            !s.from_nested_join && !s.unnest &&
                            s.using_columns.empty() && s.join_condition &&
                            !need_rel(s.join_condition);
    if (!plain_left &&
        (s.query || s.join_type == JoinType::kLeft ||
         s.join_type == JoinType::kRight || s.join_type == JoinType::kFull ||
         s.from_nested_join || s.unnest || !s.using_columns.empty() ||
         need_rel(s.join_condition))) {
      stmt->MarkComplex();
    }
  }
  if (std::ranges::any_of(
          stmt->SelectList(),
          [&](const NamedExpression& p) { return need_rel(p.expression); }) ||
      need_rel(stmt->WhereClause()) || need_rel(stmt->Having()) ||
      std::ranges::any_of(stmt->OrderBy(), [&](const auto& t) {
        return need_rel(t.expression);
      })) {
    stmt->MarkComplex();
  }
}

// Turns `carrier` into `carrier <kinds[0]> branches[0] ...`. The WITH entries
// of `carrier` then cover every operand.
void CombineSetOperands(SelectStatement* carrier,
                        std::vector<SelectPtr> branches,
                        std::vector<SetOperationKind> kinds,
                        std::vector<SetOperationMatch> matches) {
  const auto needs_scope = [](const SelectPtr& o) {
    return o != nullptr && (IsSetOperation(*o) || !o->GroupingSets().empty() ||
                            HasRowLimit(*o) || !o->OrderBy().empty());
  };
  auto tree = std::make_shared<SetOperationTree>();
  tree->first = std::make_shared<SelectStatement>(*carrier);
  tree->first->ClearWithQueries();
  tree->grouped =
      needs_scope(tree->first) || std::ranges::any_of(branches, needs_scope);
  for (size_t i = 0; i < branches.size(); ++i) {
    carrier->AddSetOperation(
        kinds[i], branches[i],
        i < matches.size() ? matches[i] : SetOperationMatch{});
  }
  carrier->SetExplicitMatches(true);
  carrier->SetLimit(std::nullopt);
  carrier->SetOffset(0);
  carrier->SetOrderBy({});
  carrier->SetWithTies(false);
  tree->branches = std::move(branches);
  tree->kinds = std::move(kinds);
  tree->matches = std::move(matches);
  carrier->SetSetOperationTree(std::move(tree));
}

StatusOr<NamedExpression> VisitNamedSelectExpr(const Node& col,
                                               const Node& expr_n, SV err) {
  ASSIGN_OR_RETURN(Expression, expr, VisitExpression(expr_n));
  if (!expr) {
    return AstErr(err);
  }
  ASSIGN_OR_RETURN(string, name, Alias(col));
  if (name.empty() && expr->Type() == TypeTag::kColumnValue) {
    name = expr->AsColumnValue().GetColumnName().name;
  }
  return NamedExpression(std::move(name), std::move(expr));
}

StatusOr<NamedVec> VisitPipeSelectList(const Node& select_list) {
  const auto cols = select_list.Children("SelectColumn");
  NamedVec items;
  items.reserve(cols.size());
  for (const Node* column : cols) {
    const Node* expr_node = FirstChildExcept(*column, {"Alias"});
    if (expr_node == nullptr) {
      return AstErr("empty pipe select item");
    }
    RETURN_IF_FAIL(
        PushFrom(VisitNamedSelectExpr(*column, *expr_node,
                                      "missing pipe SELECT expression"),
                 &items));
  }
  if (items.empty()) {
    return AstErr("empty pipe select list");
  }
  return items;
}

StatusOr<uint64_t> ParsePipeOffset(const Node& operand) {
  RETURN_IF_FAIL(ValidateSelectLimitOperand(operand, "OFFSET"));
  if (operand.kind == "IntLiteral") {
    return ParseUnsignedLiteral(operand);
  }
  ASSIGN_OR_RETURN(std::optional<int64_t>, val,
                   TryEvalFoldedInt64(operand, true, false, false));
  if (val.has_value()) {
    return static_cast<uint64_t>(*val);
  }
  return AstStatus("OFFSET requires an integer literal in this engine");
}

void CollectSourceNames(const std::vector<SelectSource>& sources, StrVec* out) {
  for (const SelectSource& s : sources) {
    if (!s.nested_sources.empty()) {
      CollectSourceNames(s.nested_sources, out);
    } else {
      const string& name = s.alias.empty() ? s.table : s.alias;
      if (!name.empty()) {
        out->push_back(name);
      }
    }
  }
}

// Each operator extends the statement built so far where one SELECT can say
// the same, which keeps the FROM clause's range variables and repeated column
// names apart, and otherwise reads it as a derived table.
StatusOr<SelectPtr> FoldPipeOperators(const Node& query, SelectPtr stmt) {
  if (std::ranges::none_of(query.children, [](const auto& c) {
        return c->kind.starts_with("Pipe");
      })) {
    return stmt;
  }
  // WITH covers the pipe operators too, so it belongs to the outermost query.
  SelectStatement with_entries;
  MoveWithQueries(stmt.get(), &with_entries);
  size_t pipe_idx = 0;
  // True while `stmt`'s SELECT list emits its FROM clause's columns verbatim
  // (either `*`, or a 1-to-1 pass-through created by SeparateRepeatedNames and
  // extended with `<rhs>.*` on subsequent PipeJoins), with no blocking clause.
  bool bare_output = IsBareInput(*stmt);
  // True when a synthetic one-row INNER JOIN gate carries a pre-RIGHT/FULL
  // WHERE clause and must stay hidden from bare `* EXCEPT/REPLACE`.
  bool has_hidden_source = false;
  // True when WrapPipeInput expanded the SELECT list via SeparateRepeatedNames
  // (as opposed to expanding `*` to `rel.*` solely to hide `$pipe_w`).
  bool separated_repeated_names = false;
  // User-visible range variables of `stmt`'s FROM clause when `bare_output`.
  StrVec in_names;
  if (bare_output) {
    CollectSourceNames(stmt->Sources(), &in_names);
  }
  string pending_alias;
  const auto is_open = [&] {
    return pending_alias.empty() && bare_output && !HasRowLimit(*stmt);
  };
  const auto wrap_input = [&](StrVec* next_names, bool force_synthetic = false,
                              bool* next_separated = nullptr) {
    const bool has_pending = !pending_alias.empty();
    const bool one_table =
        !force_synthetic && bare_output && stmt->Sources().size() == 1 &&
        !stmt->Sources().front().unnest &&
        stmt->Sources().front().nested_sources.empty() && in_names.size() == 1;
    string alias = has_pending ? std::exchange(pending_alias, {})
                   : one_table ? in_names.front()
                               : "$pipe" + std::to_string(pipe_idx);
    if (next_names != nullptr) {
      if (has_pending || one_table) {
        *next_names = {alias};
      } else {
        next_names->clear();
      }
    }
    SelectPtr wrapper = WrapPipeInput(stmt, alias);
    if (next_separated != nullptr) {
      *next_separated = !wrapper->SelectList().empty() &&
                        !IsPlainStar(wrapper->SelectList().front());
    }
    return wrapper;
  };
  for (const auto& c : query.children) {
    if (!c->kind.starts_with("Pipe")) {
      continue;
    }
    const Node& p = *c;
    SelectPtr w;
    StrVec next_names;
    bool wrapped = false;
    bool next_separated = false;
    if (p.kind == "PipeAs") {
      const Node* alias = p.Child("Alias");
      const Node* id =
          alias != nullptr ? alias->Child("Identifier") : p.Child("Identifier");
      if (id == nullptr) {
        return AstErr("pipe AS without a name");
      }
      RETURN_IF_FAIL(SetFrom(Identifier(*id), &pending_alias));
      w = stmt;
    } else if (p.kind == "PipeWhere") {
      const Node* wh = p.Child("WhereClause");
      if (wh == nullptr || wh->children.empty()) {
        return AstErr("pipe WHERE without a predicate");
      }
      ASSIGN_OR_RETURN(Expr, pred, VisitExpression(*wh->children.front()));
      if (is_open()) {
        w = stmt;
      } else {
        w = wrap_input(&next_names, false, &next_separated);
        wrapped = true;
      }
      if (w->WhereClause()) {
        pred = BinaryExpressionExp(w->WhereClause(), BinaryOperation::kAnd,
                                   std::move(pred));
      }
      w->SetWhereClause(std::move(pred));
    } else if (p.kind == "PipeSelect" || p.kind == "PipeAggregate") {
      const Node* sn = p.Child("Select");
      if (sn == nullptr) {
        sn = &p;
      }
      ASSIGN_OR_RETURN(
          const Node*, sl,
          ReqChildAst(*sn, "SelectList", "pipe select without a list"));
      ASSIGN_OR_RETURN(NamedVec, items, VisitPipeSelectList(*sl));
      const bool distinct = Contains(UpperCopy(sn->detail), "DISTINCT");
      const bool plain = p.kind == "PipeSelect" && !distinct;
      if (plain && items.size() == 1 && IsPlainStar(items.front())) {
        continue;
      }
      // An ORDER BY of the same SELECT would resolve a bare name to an alias.
      const bool keeps_order =
          plain && std::ranges::all_of(stmt->OrderBy(), [](const auto& term) {
            return ReadsOnlyQualifiedColumns(term.expression);
          });
      if (is_open() && (stmt->OrderBy().empty() || keeps_order)) {
        w = stmt;
      } else {
        w = wrap_input(&next_names, false, &next_separated);
        wrapped = true;
      }
      w->SetDistinct(distinct);
      NamedVec projected;
      for (NamedExpression& item : items) {
        if (IsPlainStar(item)) {
          projected.insert(projected.end(), w->SelectList().begin(),
                           w->SelectList().end());
        } else {
          projected.push_back(std::move(item));
        }
      }
      w->SetSelectList(std::move(projected));
      bare_output = false;
      has_hidden_source = false;
      separated_repeated_names = false;
      in_names.clear();
      next_names.clear();
      wrapped = false;
      if (const Node* grp =
              p.kind == "PipeAggregate" ? sn->Child("GroupBy") : nullptr) {
        ExprVec keys;
        for (const Node* item : grp->Children("GroupingItem")) {
          if (ChildAny(*item, {"GroupingSetList", "Rollup", "Cube"}) !=
              nullptr) {
            return AstStatus(
                "GROUPING SETS / ROLLUP / CUBE inside pipe AGGREGATE is "
                "not supported");
          }
          if (const Node* kn = FirstChildExcept(*item, {"Location"})) {
            RETURN_IF_FAIL(VisitPush(*kn, &keys));
          }
        }
        if (!keys.empty()) {
          w->SetGroupBy(std::move(keys));
        }
      }
    } else if (p.kind == "PipeOrderBy") {
      ASSIGN_OR_RETURN(const Node*, ord,
                       ReqChildAst(p, "OrderBy", "pipe ORDER BY without keys"));
      ASSIGN_OR_RETURN(std::vector<OrderTerm>, terms, ParseSelectOrderBy(*ord));
      if (is_open()) {
        w = stmt;
      } else {
        w = wrap_input(&next_names, false, &next_separated);
        wrapped = true;
      }
      w->SetOrderBy(std::move(terms));
    } else if (p.kind == "PipeLimitOffset") {
      ASSIGN_OR_RETURN(
          const Node*, lo,
          ReqChildAst(p, "LimitOffset", "pipe LIMIT without a clause"));
      if (HasRowLimit(*stmt)) {
        w = wrap_input(&next_names, false, &next_separated);
        wrapped = true;
      } else {
        w = stmt;
      }
      if (const Node* limit_node = lo->Child("Limit")) {
        if (const Node* sub =
                FirstChildExcept(*limit_node, {"Location", "Hint"});
            sub != nullptr && sub->kind != "LimitAll") {
          ASSIGN_OR_RETURN(size_t, lim,
                           ParseWrapperBound(*sub, "pipe LIMIT", false, false));
          w->SetLimit(lim);
        }
      }
      size_t offset = 0;
      bool has_off = false;
      for (const auto& sub : lo->children) {
        if (IsLimitOffsetSkip(sub->kind)) {
          continue;
        }
        if (has_off) {
          return AstStatus("pipe OFFSET accepts one operand");
        }
        has_off = true;
        const Node* op = sub.get();
        if (sub->kind == "Offset") {
          op = nullptr;
          for (const auto& inner : sub->children) {
            if (IsTriviaOrHint(inner->kind)) {
              continue;
            }
            if (op != nullptr) {
              return AstStatus("pipe OFFSET accepts one operand");
            }
            op = inner.get();
          }
        }
        if (op == nullptr) {
          return AstStatus("pipe OFFSET requires an operand");
        }
        ASSIGN_OR_RETURN(uint64_t, po, ParsePipeOffset(*op));
        if (!std::in_range<size_t>(po)) {
          return AstStatus("OFFSET exceeds the supported range");
        }
        offset = static_cast<size_t>(po);
      }
      w->SetOffset(offset);
    } else if (p.kind == "PipeJoin") {
      ASSIGN_OR_RETURN(const Node*, join,
                       ReqChildAst(p, "Join", "pipe JOIN without a join node"));
      if (join->detail.starts_with("NATURAL")) {
        return AstErr("unsupported NATURAL pipe join");
      }
      const Node* rhs = nullptr;
      const Node* on = nullptr;
      const Node* uc = nullptr;
      RETURN_IF_FAIL(ParseJoinClauses(*join, &on, &uc));
      for (const auto& sub : join->children) {
        if (sub->kind != "Location" && sub->kind != "PipeJoinLhsPlaceholder" &&
            sub->kind != "OnClause" && !sub->kind.starts_with("Using")) {
          rhs = sub.get();
          break;
        }
      }
      if (rhs == nullptr || rhs->kind != "TablePathExpression") {
        return AstStatus("pipe JOIN supports plain table references only");
      }
      const JoinType join_type = ParseJoinType(join->detail);
      ASSIGN_OR_RETURN(string, rhs_name, Alias(*rhs));
      if (rhs_name.empty()) {
        rhs_name = LoweredPath(*rhs);
      }
      const bool name_taken =
          std::ranges::any_of(stmt->Sources(),
                              [&](const SelectSource& s) {
                                return IdentifierEquals(s.alias, rhs_name);
                              }) ||
          std::ranges::any_of(in_names, [&](const string& n) {
            return IdentifierEquals(n, rhs_name);
          });
      const bool has_where = stmt->WhereClause() != nullptr;
      const bool qualified_where =
          has_where && !ExpressionContainsQuery(stmt->WhereClause()) &&
          !ContainsNonImmutableCall(stmt->WhereClause()) &&
          std::ranges::none_of(
              stmt->WhereClause()->TouchedColumns(),
              [](const ColumnName& c) { return c.schema.empty(); });
      const bool right_or_full =
          join_type == JoinType::kRight || join_type == JoinType::kFull;
      const bool must_wrap_for_using =
          has_hidden_source && !separated_repeated_names && uc != nullptr;
      // WHERE commutes with a join that keeps the rows of its left side.
      const bool keeps_where =
          !must_wrap_for_using &&
          (!has_where || (!right_or_full && qualified_where));
      const auto can_fold_into_tail = [&] {
        if (must_wrap_for_using || !has_where || !right_or_full ||
            !qualified_where || stmt->Sources().size() < 2) {
          return false;
        }
        const SelectSource& tail = stmt->Sources().back();
        return (tail.join_type == JoinType::kInner ||
                tail.join_type == JoinType::kCross) &&
               tail.using_columns.empty() && !tail.from_nested_join &&
               tail.nested_sources.empty() && !tail.is_lateral &&
               !tail.unnest && !tail.sample && !tail.vector_search;
      };
      const auto can_insert_where_gate = [&] {
        if (!has_where || !right_or_full || !qualified_where ||
            stmt->Sources().size() < 2 || uc != nullptr) {
          return false;
        }
        return std::ranges::all_of(stmt->Sources(), [](const SelectSource& s) {
          return s.using_columns.empty() && !s.from_nested_join &&
                 s.nested_sources.empty() && !s.is_lateral && !s.unnest &&
                 !s.sample && !s.vector_search &&
                 !(s.alias.empty() && s.table.empty());
        });
      };
      const bool had_pending_alias = !pending_alias.empty();
      const StrVec prev_in_names = in_names;
      if (is_open() && stmt->OrderBy().empty() && !name_taken && keeps_where) {
        w = stmt;
      } else if (is_open() && stmt->OrderBy().empty() && !name_taken &&
                 can_fold_into_tail()) {
        auto folded = stmt->Sources();
        SelectSource& tail = folded.back();
        tail.join_type = JoinType::kInner;
        tail.join_condition =
            tail.join_condition
                ? BinaryExpressionExp(std::move(tail.join_condition),
                                      BinaryOperation::kAnd,
                                      stmt->WhereClause())
                : stmt->WhereClause();
        stmt->SetSources(std::move(folded));
        stmt->SetWhereClause(nullptr);
        w = stmt;
      } else if (is_open() && stmt->OrderBy().empty() && !name_taken &&
                 can_insert_where_gate()) {
        if (!stmt->SelectList().empty() &&
            IsPlainStar(stmt->SelectList().front())) {
          NamedVec expanded;
          expanded.reserve(stmt->Sources().size());
          for (const SelectSource& s : stmt->Sources()) {
            const string& rel = s.alias.empty() ? s.table : s.alias;
            expanded.emplace_back("*", ColumnValueExp(ColumnName(rel, "*")));
          }
          stmt->SetSelectList(std::move(expanded));
        }
        // A one-row NULL projection avoids consuming a SqlTemplate literal slot
        // while keeping every prior range variable and duplicate column apart.
        auto one = std::make_shared<SelectStatement>();
        one->SetSelectList({NamedExpression("$pipe_ok", NullConst())});
        SelectSource gate;
        gate.query = std::move(one);
        gate.alias = "$pipe_w" + std::to_string(pipe_idx);
        gate.join_type = JoinType::kInner;
        gate.join_condition = stmt->WhereClause();
        auto gated = stmt->Sources();
        gated.push_back(std::move(gate));
        stmt->SetSources(std::move(gated));
        stmt->SetWhereClause(nullptr);
        has_hidden_source = true;
        w = stmt;
      } else {
        w = wrap_input(&next_names, name_taken && pending_alias.empty(),
                       &next_separated);
        wrapped = true;
      }
      Expression cond;
      StrVec ucols;
      if (on != nullptr && !on->children.empty()) {
        const string& wrap_alias = w->Sources().front().alias;
        StrSet rebind_targets;
        if (wrapped && !had_pending_alias) {
          for (const string& nm : prev_in_names) {
            if (!IdentifierEquals(nm, rhs_name) &&
                !IdentifierEquals(nm, wrap_alias)) {
              rebind_targets.insert(Lower(nm));
            }
          }
        }
        if (prev_in_names.size() >= 2 && !rebind_targets.empty()) {
          // A wrapped multi-table star has no catalog schema here, so rewriting
          // `t2.col` to `$pipeN.col` would silently bind to the first `col`.
          if (auto hit = FirstWrappedQualifierRef(*on->children.front(),
                                                  rebind_targets)) {
            return StatusError(
                StatusCode::kAmbiguousQuery,
                "cannot preserve qualified reference " + *hit +
                    " across a wrapped multi-table pipe input; add |> AS "
                    "<alias> or |> SELECT explicit columns before joining");
          }
          RETURN_IF_FAIL(VisitInto(*on->children.front(), &cond));
        } else if (rebind_targets.size() == 1) {
          const auto rebound = CloneAstNode(*on->children.front(),
                                            prev_in_names.front(), wrap_alias);
          RETURN_IF_FAIL(VisitInto(*rebound, &cond));
        } else {
          RETURN_IF_FAIL(VisitInto(*on->children.front(), &cond));
        }
      } else if (uc != nullptr) {
        RETURN_IF_FAIL(
            SetFrom(BuildUsingCondition(
                        *uc, &ucols,
                        "GoogleSQL AST: unsupported pipe join USING clause"),
                    &cond));
      }
      ASSIGN_OR_RETURN(SelectSource, rhs_src,
                       VisitTableSource(*rhs, join_type, std::move(cond)));
      const bool is_separated =
          wrapped ? next_separated : separated_repeated_names;
      if (!IsPlainStar(w->SelectList().front())) {
        if (!ucols.empty() && is_separated) {
          return AstStatus(
              "pipe JOIN USING over repeated column names is not supported; "
              "alias them first");
        }
        NamedVec items = w->SelectList();
        items.emplace_back("*", ColumnValueExp(ColumnName(rhs_src.alias, "*")));
        w->SetSelectList(std::move(items));
      }
      const string rhs_range =
          rhs_src.alias.empty() ? rhs_src.table : rhs_src.alias;
      rhs_src.using_columns = std::move(ucols);
      auto srcs = w->Sources();
      srcs.push_back(std::move(rhs_src));
      w->SetSources(std::move(srcs));
      if (wrapped) {
        bare_output = true;
        has_hidden_source = false;
        separated_repeated_names = next_separated;
        in_names = std::move(next_names);
        wrapped = false;
      }
      if (!rhs_range.empty()) {
        in_names.push_back(rhs_range);
      }
    } else if (p.kind == "PipeSetOperation") {
      const auto ops = CollectSetOpOperands(p);
      if (ops.size() != 1) {
        return AstStatus(
            "pipe set operations combine the pipe input with one operand");
      }
      SetOperationKind kind = SetOperationKind::kUnionAll;
      SetOperationMatch match;
      if (const Node* md = p.Child("SetOperationMetadata")) {
        ASSIGN_OR_RETURN(SetOpMeta, parsed, ParseSetOpMetadata(*md, false));
        if (parsed.has_value()) {
          kind = parsed->first;
          match = std::move(parsed->second);
        }
      }
      ASSIGN_OR_RETURN(SelectPtr, branch, VisitQuery(*ops[0]));
      w = stmt;
      CombineSetOperands(w.get(), {std::move(branch)}, {kind},
                         {std::move(match)});
      pending_alias.clear();
      bare_output = false;
      has_hidden_source = false;
      separated_repeated_names = false;
      in_names.clear();
    } else if (In(p.kind, {"PipeDrop", "PipeRename", "PipeSet", "PipeExtend",
                           "PipeCall", "PipePivot", "PipeTablesample"})) {
      return AstStatus("pipe operator " + p.kind.substr(4) +
                       " is parsed but not supported yet");
    } else {
      return AstErr("unsupported pipe operator " + p.kind);
    }
    if (wrapped) {
      bare_output = true;
      has_hidden_source = false;
      separated_repeated_names = next_separated;
      in_names = std::move(next_names);
    }
    stmt = std::move(w);
    MarkRelationalShapes(stmt.get());
    ++pipe_idx;
  }
  MoveWithQueries(&with_entries, stmt.get());
  return stmt;
}

StatusOr<SelectPtr> FinishQueryWrapper(const Node& query, SelectPtr statement) {
  if (const Node* limit_offset = query.Child("LimitOffset")) {
    RETURN_IF_FAIL(ApplyWrapperLimitOffset(*limit_offset, statement.get()));
  }
  if (const Node* order = query.Child("OrderBy")) {
    ASSIGN_OR_RETURN(std::vector<OrderTerm>, order_by,
                     ParseSelectOrderBy(*order));
    statement->SetOrderBy(std::move(order_by));
  }
  RETURN_IF_FAIL(ApplyWithClause(query, statement.get()));
  return query.kind != "Select" ? FoldPipeOperators(query, std::move(statement))
                                : StatusOr<SelectPtr>(std::move(statement));
}

// 64-shard session registry: scope 0 stays thread-local; named scopes live in
// a shared map with a per-thread pin to survive concurrent disconnect erasure.
template <typename Entry>
class SharedSessionRegistry {
  static constexpr size_t kShards = 64;
  struct alignas(64) Shard {
    std::mutex mu;
    std::unordered_map<uint64_t, std::shared_ptr<Entry>> by_session;
  };
  struct Pinned {
    uint64_t scope{0};
    std::shared_ptr<Entry> entry;
  };
  static std::array<Shard, kShards>& Shards() {
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory) immortal across TLS exit
    static auto* shards = new std::array<Shard, kShards>();
    return *shards;
  }
  static Shard& ShardFor(uint64_t scope) {
    uint64_t h = scope * 0x9e3779b97f4a7c15ULL;
    h ^= h >> 30U;
    return Shards()[static_cast<size_t>(h % kShards)];
  }
  static std::optional<Entry>& DefaultEntry() {
    static thread_local std::optional<Entry> entry;
    return entry;
  }
  static Pinned& ThreadPinned() {
    static thread_local Pinned pinned;
    return pinned;
  }
  static Entry* Access(uint64_t scope, bool create) {
    if (scope == 0) {
      auto& def = DefaultEntry();
      if (create && !def) {
        def.emplace();
      }
      return def ? &*def : nullptr;
    }
    std::shared_ptr<Entry> entry;
    {
      Shard& shard = ShardFor(scope);
      std::scoped_lock lk(shard.mu);
      if (create) {
        auto& slot = shard.by_session[scope];
        if (!slot) {
          slot = std::make_shared<Entry>();
        }
        entry = slot;
      } else if (const auto it = shard.by_session.find(scope);
                 it != shard.by_session.end()) {
        entry = it->second;
      }
    }
    if (!entry) {
      return nullptr;
    }
    Pinned& p = ThreadPinned();
    p.scope = scope;
    p.entry = std::move(entry);
    return p.entry.get();
  }

 public:
  static Entry* Find(uint64_t scope) { return Access(scope, false); }
  static Entry& GetOrCreate(uint64_t scope) { return *Access(scope, true); }
  static void Erase(uint64_t scope) {
    if (scope == 0) {
      DefaultEntry().reset();
      return;
    }
    std::shared_ptr<Entry> dropped;
    {
      Shard& shard = ShardFor(scope);
      std::scoped_lock lk(shard.mu);
      if (auto it = shard.by_session.find(scope);
          it != shard.by_session.end()) {
        dropped = std::move(it->second);
        shard.by_session.erase(it);
      }
    }
    if (ThreadPinned().scope == scope) {
      ResetPin();
    }
  }
  static void ResetPin() noexcept {
    Pinned& p = ThreadPinned();
    p.entry.reset();
    p.scope = 0;
  }
  static size_t ActiveSharedCount() {
    size_t total = 0;
    for (Shard& shard : Shards()) {
      std::scoped_lock lk(shard.mu);
      total += shard.by_session.size();
    }
    return total;
  }
};

using UdfMap = std::unordered_map<string, SqlUdf>;
using ViewRegistryMap = std::unordered_map<string, StoredViewDefinition>;

bool HasTempView(const ViewRegistryMap* views) {
  return views != nullptr && std::ranges::any_of(*views, [](const auto& kv) {
           return kv.second.is_temp;
         });
}

struct SessionViewEntry {
  ViewRegistryMap views;
  uint64_t registered_db_id{0};
  uint64_t registered_epoch{0};
  bool has_registered_stamp{false};
};

using ConstExprReg = SharedSessionRegistry<ExprMap>;
using UdfReg = SharedSessionRegistry<UdfMap>;
using ViewReg = SharedSessionRegistry<SessionViewEntry>;

thread_local uint64_t tls_udf_session_scope = 0;

template <typename Pred>
std::optional<string> FirstUnshadowedTableRef(const Node& node,
                                              StrSet* shadowed_ctes,
                                              const Pred& pred) {
  if (node.kind == "Query") {
    if (const Node* with = node.Child("WithClause")) {
      const bool recursive = Lower(with->detail).find("recursive") != kNpos;
      StrSet newly_added;
      const ScopeExit cleanup([&] {
        for (const string& name : newly_added) {
          shadowed_ctes->erase(name);
        }
      });
      const auto declare = [&](const Node& entry) {
        const Node* aliased = entry.Child("AliasedQuery");
        const Node* id =
            aliased != nullptr ? aliased->Child("Identifier") : nullptr;
        if (id == nullptr) {
          return;
        }
        if (auto parsed = Identifier(*id); parsed.HasValue()) {
          string name = Lower(parsed.Value());
          if (shadowed_ctes->insert(name).second) {
            newly_added.insert(std::move(name));
          }
        }
      };
      const auto entries = with->Children("WithClauseEntry");
      if (recursive) {
        for (const Node* entry : entries) {
          declare(*entry);
        }
      }
      for (const Node* entry : entries) {
        if (auto hit = FirstUnshadowedTableRef(*entry, shadowed_ctes, pred)) {
          return hit;
        }
        // A non-recursive CTE is visible only after its own definition.
        if (!recursive) {
          declare(*entry);
        }
      }
      for (const auto& child : node.children) {
        if (child.get() == with) {
          continue;
        }
        if (auto hit = FirstUnshadowedTableRef(*child, shadowed_ctes, pred)) {
          return hit;
        }
      }
      return std::nullopt;
    }
  }
  if (NamesTable(node)) {
    if (const Node* path = node.Child("PathExpression")) {
      if (auto name = Path(*path); name.HasValue()) {
        string lowered = Lower(name.Value());
        if (!shadowed_ctes->contains(lowered) && pred(lowered)) {
          return lowered;
        }
      }
    }
  }
  for (const auto& child : node.children) {
    if (auto hit = FirstUnshadowedTableRef(*child, shadowed_ctes, pred)) {
      return hit;
    }
  }
  return std::nullopt;
}

std::optional<int64_t> FoldLimitInt(const Node& node) {
  if (node.kind == "IntLiteral") {
    auto parsed = ParseIntLiteral(node);
    return parsed.HasValue() ? std::optional<int64_t>(parsed.Value())
                             : std::nullopt;
  }
  if (IsTriviaOrHint(node.kind)) {
    return std::nullopt;
  }
  if (In(node.kind, {"Offset", "Limit", "ExpressionList", "Expression"})) {
    for (const auto& sub : node.children) {
      if (auto found = FoldLimitInt(*sub)) {
        return found;
      }
    }
    return std::nullopt;
  }
  auto res = TryEvalFoldedInt64(node, true, false, false);
  return res.HasValue() ? res.Value() : std::nullopt;
}

// Names the visitor rewrites before it consults the UDF registry.
bool IsRewrittenBeforeUdfRegistry(const string& lowered) {
  static const StrSet kRewrittenBeforeRegistry = {
      "ucase",          "lcase",          "median",          "safe.ucase",
      "safe.lcase",     "safe.median",    "array_transform", "array_filter",
      "array_includes", "generate_series"};
  return kRewrittenBeforeRegistry.contains(lowered);
}

bool IsDatePartKeywordArg(const string& bare, size_t arg_index,
                          const Node& arg) {
  if (arg.kind != "PathExpression" && arg.kind != "Identifier") {
    return false;
  }
  if ((arg_index == 1 && In(bare, {"time_trunc", "date_trunc", "datetime_trunc",
                                   "timestamp_trunc"})) ||
      (arg_index == 2 && In(bare, {"time_diff", "date_diff", "datetime_diff",
                                   "timestamp_diff"}))) {
    return true;
  }
  if (arg_index == 0 && bare == "week") {
    auto name = arg.kind == "Identifier" ? Identifier(arg) : Path(arg);
    return name.HasValue() &&
           In(Lower(name.Value()), {"sunday", "monday", "tuesday", "wednesday",
                                    "thursday", "friday", "saturday"});
  }
  return false;
}

template <typename HasConst>
std::optional<string> FirstSessionLocalConstantRef(
    const Node& node, const StrSet& bound_params,
    std::unordered_set<const Node*>* visited_defs, const HasConst& has_const) {
  if (In(node.kind, {"StarExceptList", "SimpleType", "SelectAs", "Hint"})) {
    return std::nullopt;
  }
  if (node.kind == "PathExpression") {
    auto name = Path(node);
    if (!name.HasValue()) {
      return std::nullopt;
    }
    string lowered = Lower(name.Value());
    const size_t dot = lowered.find('.');
    if (bound_params.contains(lowered.substr(0, dot))) {
      return std::nullopt;
    }
    return has_const(lowered) ? std::optional<string>(std::move(lowered))
                              : std::nullopt;
  }
  if (node.kind == "Lambda") {
    StrSet inner = bound_params;
    const auto bind_param = [&](const Node& p) {
      if (auto name = Path(p); name.HasValue()) {
        inner.insert(Lower(name.Value()));
      }
    };
    for (size_t i = 0; i + 1 < node.children.size(); ++i) {
      const Node& h = *node.children[i];
      if (h.kind == "PathExpression") {
        bind_param(h);
      } else if (h.kind == "StructConstructorWithParens") {
        for (const Node* sub : h.Children("PathExpression")) {
          bind_param(*sub);
        }
      }
    }
    return node.children.empty()
               ? std::nullopt
               : FirstSessionLocalConstantRef(*node.children.back(), inner,
                                              visited_defs, has_const);
  }
  if (node.kind == "ExtractExpression") {
    for (size_t i = 1; i < node.children.size(); ++i) {
      if (auto hit = FirstSessionLocalConstantRef(
              *node.children[i], bound_params, visited_defs, has_const)) {
        return hit;
      }
    }
    return std::nullopt;
  }
  if (node.kind == "FunctionCall" || node.kind == "TVF") {
    const Node* callee =
        node.kind == "TVF"
            ? node.Child("PathExpression")
            : (!node.children.empty() &&
                       node.children.front()->kind == "PathExpression"
                   ? node.children.front().get()
                   : nullptr);
    string lowered;
    string bare;
    bool safe = false;
    if (callee != nullptr) {
      if (auto name = Path(*callee); name.HasValue()) {
        lowered = Lower(name.Value());
        constexpr SV kSafe = "safe.";
        safe = lowered.starts_with(kSafe) && lowered.size() > kSafe.size();
        bare = safe ? lowered.substr(kSafe.size()) : lowered;
      }
    }
    if (!lowered.empty() && !IsRewrittenBeforeUdfRegistry(lowered)) {
      if (const SqlUdf* udf = FindCalledUdf(lowered)) {
        if (udf->body != nullptr && visited_defs->insert(udf->body).second) {
          StrSet udf_params;
          for (const auto& [param, _] : udf->parameters) {
            udf_params.insert(param);
          }
          if (auto hit = FirstSessionLocalConstantRef(
                  *udf->body, udf_params, visited_defs, has_const)) {
            return hit;
          }
        }
        const StrSet empty_params;
        for (const auto& def : udf->default_values) {
          if (def != nullptr && visited_defs->insert(def.get()).second) {
            if (auto hit = FirstSessionLocalConstantRef(
                    *def, empty_params, visited_defs, has_const)) {
              return hit;
            }
          }
        }
      }
    }
    size_t arg_index = 0;
    for (const auto& child : node.children) {
      if (child.get() == callee || IsTriviaOrHint(child->kind)) {
        continue;
      }
      const bool is_clause =
          In(child->kind, {"WhereClause", "HavingModifier", "OrderBy",
                           "LimitOffset", "WindowSpecification", "OverClause"});
      if (!is_clause && node.kind == "FunctionCall") {
        const size_t idx = arg_index++;
        if (!(safe && bare == "week") &&
            IsDatePartKeywordArg(bare, idx, *child)) {
          continue;
        }
      }
      if (auto hit = FirstSessionLocalConstantRef(*child, bound_params,
                                                  visited_defs, has_const)) {
        return hit;
      }
    }
    return std::nullopt;
  }
  const bool skip_direct_path = NamesTable(node) || node.kind == "DotStar" ||
                                node.kind == "DotStarWithModifiers";
  for (const auto& child : node.children) {
    if (skip_direct_path && child->kind == "PathExpression") {
      continue;
    }
    if (auto hit = FirstSessionLocalConstantRef(*child, bound_params,
                                                visited_defs, has_const)) {
      return hit;
    }
  }
  return std::nullopt;
}

}  // namespace

ExprMap& SessionConstantExpressions() {
  return ConstExprReg::GetOrCreate(UdfSessionScope());
}

const ExprMap* FindSessionConstantExpressions() {
  return ConstExprReg::Find(UdfSessionScope());
}

void ClearSessionConstantExpressionsForScope(uint64_t session_id) {
  ConstExprReg::Erase(session_id);
}

void SetUdfSessionScope(uint64_t session_id) {
  tls_udf_session_scope = session_id;
  ViewReg::ResetPin();
  ConstExprReg::ResetPin();
  UdfReg::ResetPin();
  SetSessionConstantScope(session_id);
  SetTempTableSessionScope(session_id);
}

uint64_t UdfSessionScope() { return tls_udf_session_scope; }

void RegisterUdf(SqlUdf udf) {
  const uint64_t scope = UdfSessionScope();
  udf.owner_session = scope;
  string key = udf.name;
  UdfReg::GetOrCreate(scope).insert_or_assign(std::move(key), std::move(udf));
}

SqlUdf* FindUdf(const string& name) {
  UdfMap* defs = UdfReg::Find(UdfSessionScope());
  if (defs == nullptr) {
    return nullptr;
  }
  const auto found = defs->find(name);
  return found == defs->end() ? nullptr : &found->second;
}

bool HasUdfDefinitionsForCurrentScope() {
  const UdfMap* defs = UdfReg::Find(UdfSessionScope());
  return defs != nullptr && !defs->empty();
}

std::optional<string> FirstSessionLocalUdfReference(const Node& node) {
  if (node.kind == "FunctionCall" || node.kind == "TVF") {
    const Node* path =
        node.kind == "TVF"
            ? node.Child("PathExpression")
            : (!node.children.empty() &&
                       node.children.front()->kind == "PathExpression"
                   ? node.children.front().get()
                   : nullptr);
    if (path != nullptr) {
      if (auto name = Path(*path); name.HasValue()) {
        string lowered = Lower(name.Value());
        if (!IsRewrittenBeforeUdfRegistry(lowered) &&
            FindCalledUdf(lowered) != nullptr) {
          return lowered;
        }
      }
    }
  }
  for (const auto& child : node.children) {
    if (auto hit = FirstSessionLocalUdfReference(*child)) {
      return hit;
    }
  }
  return std::nullopt;
}

std::optional<string> FirstSessionLocalConstantReference(const Node& node) {
  const auto* constants = FindSessionConstantExpressions();
  const auto has_const = [&](const string& lowered) {
    return (constants != nullptr && constants->contains(lowered)) ||
           HasSessionConstant(lowered);
  };
  const StrSet empty_params;
  std::unordered_set<const Node*> visited_defs;
  return FirstSessionLocalConstantRef(node, empty_params, &visited_defs,
                                      has_const);
}

std::optional<string> FirstSessionTempViewReference(const Node& node) {
  const auto* views = FindViewRegistry();
  if (!HasTempView(views)) {
    return std::nullopt;
  }
  StrSet shadowed_ctes;
  return FirstUnshadowedTableRef(
      node, &shadowed_ctes, [&](const string& lowered) {
        auto it = views->find(lowered);
        return it != views->end() && it->second.is_temp;
      });
}

std::optional<string> FirstSessionTempTableReference(const Node& node,
                                                     uint64_t db_instance_id) {
  const TempTableRegistryMap temp_tables =
      SnapshotSessionTempTables(db_instance_id);
  if (temp_tables.empty()) {
    return std::nullopt;
  }
  StrSet shadowed_ctes;
  return FirstUnshadowedTableRef(
      node, &shadowed_ctes,
      [&](const string& lowered) { return temp_tables.contains(lowered); });
}

bool AstReferencesTable(const Node& node, SV lowered_table) {
  StrSet shadowed_ctes;
  return FirstUnshadowedTableRef(
             node, &shadowed_ctes,
             [&](const string& lowered) { return lowered == lowered_table; })
      .has_value();
}

std::optional<string> FirstUnshadowedTableRefMatch(
    const Node& node, const std::function<bool(const string&)>& pred) {
  if (!pred) {
    return std::nullopt;
  }
  StrSet shadowed_ctes;
  return FirstUnshadowedTableRef(node, &shadowed_ctes, pred);
}

void PurgeUdfSessionDefinitions(uint64_t session_id) {
  UdfReg::Erase(session_id);
}

namespace {

// VisitQuery for a query whose statement, WITH entries included, becomes that
// of an enclosing one. `hoisted` is false if that one adds no text of its own.
StatusOr<SelectPtr> VisitHoistedQuery(const Node& query, bool hoisted = true);

StatusOr<SelectPtr> VisitSetOperation(const Node& query, const Node& set_op) {
  const auto operands = CollectSetOpOperands(set_op);
  if (operands.empty()) {
    return SelectPtr{};
  }
  ASSIGN_OR_RETURN(SelectPtr, first_stmt, VisitHoistedQuery(*operands[0]));
  bool union_by_name = false;
  std::vector<SetOperationKind> per_pair;
  std::vector<SetOperationMatch> per_pair_match;
  per_pair.reserve(operands.size());
  per_pair_match.reserve(operands.size());
  const string set_detail = UpperCopy(set_op.detail);
  const SetOperationKind head_kind = ParseSetOpKind(set_detail, set_detail);
  if (const Node* metadata_list = set_op.Child("SetOperationMetadataList")) {
    for (const Node* metadata :
         metadata_list->Children("SetOperationMetadata")) {
      ASSIGN_OR_RETURN(SetOpMeta, parsed, ParseSetOpMetadata(*metadata, true));
      if (!parsed.has_value()) {
        continue;
      }
      auto& [kind, match] = *parsed;
      per_pair.push_back(kind);
      union_by_name = union_by_name || match.by_name || match.corresponding ||
                      !match.columns.empty();
      per_pair_match.push_back(std::move(match));
    }
  }
  while (per_pair.size() + 1 < operands.size()) {
    per_pair.push_back(head_kind);
  }
  if (Contains(set_detail, "DISTINCT")) {
    first_stmt->MarkUnionDistinct(union_by_name);
  }
  std::vector<SelectPtr> branches;
  branches.reserve(operands.size() - 1);
  for (size_t i = 1; i < operands.size(); ++i) {
    RETURN_IF_FAIL(PushFrom(VisitQuery(*operands[i]), &branches));
  }
  CombineSetOperands(first_stmt.get(), std::move(branches), std::move(per_pair),
                     std::move(per_pair_match));
  return FinishQueryWrapper(query, std::move(first_stmt));
}

Status ExpandDotStarCall(const Node& en, NamedVec* projs,
                         std::vector<const Node*>* pnodes) {
  ASSIGN_OR_RETURN(const Node*, call,
                   ReqChildAst(en, "FunctionCall", "malformed DotStar"));
  ASSIGN_OR_RETURN(Expr, base, VisitExpression(*call));
  const auto fields = StructProjectionFields(base);
  if (!fields) {
    return AstErr("cannot infer fields for function result .* expansion");
  }
  const ExprVec* jargs = nullptr;
  if (base->Type() == TypeTag::kFunctionCallExp &&
      base->AsFunctionCallExpression().FuncName() == "__struct_json__") {
    jargs = &base->AsFunctionCallExpression().Args();
  }
  for (const string& f : *fields) {
    Expr proj;
    if (jargs != nullptr) {
      for (size_t si = 0; si + 2 < jargs->size(); si += 3) {
        const Value* kv = ConstOf((*jargs)[si], ValueType::kVarChar);
        const Value* fv = ConstOf((*jargs)[si + 2], ValueType::kInt64);
        if (kv == nullptr || fv == nullptr || !(*jargs)[si + 1] ||
            !IdentifierEquals(kv->AsStringView(), f)) {
          continue;
        }
        Value parsed;
        const Value* vv = ConstOf((*jargs)[si + 1], ValueType::kVarChar);
        if (vv != nullptr && fv->value.int_value == 0 &&
            JsonTextToValue(vv->AsStringView(), &parsed)) {
          proj = ConstantValueExp(parsed);
        } else {
          proj = (*jargs)[si + 1];
        }
        break;
      }
    }
    if (!proj) {
      proj = FunctionCallExp("__get_field_safe", {base, StrConst(f)});
    }
    projs->emplace_back(f, std::move(proj));
    pnodes->push_back(&en);
  }
  return Status::kSuccess;
}

Status VisitStarWithModifiers(const Node& col, const Node& en, NamedVec* projs,
                              std::vector<const Node*>* pnodes) {
  const Node* spath = nullptr;
  if (en.kind == "DotStarWithModifiers") {
    RETURN_IF_FAIL(SetFrom(
        ReqChildAst(en, "PathExpression", "malformed DotStarWithModifiers"),
        &spath));
  }
  ASSIGN_OR_RETURN(const Node*, smods,
                   ReqChildAst(en, "StarModifiers", "malformed " + en.kind));
  ASSIGN_OR_RETURN(string, salias, Alias(col));
  if (!salias.empty()) {
    return AstErr("a star with EXCEPT/REPLACE cannot take an alias");
  }
  Expr star = ColumnValueExp("*");
  if (spath != nullptr) {
    ASSIGN_OR_RETURN(string, prefix, Path(*spath));
    star = ColumnValueExp(ColumnName(std::move(prefix), "*"));
  }
  auto mods = std::make_shared<StarModifiers>();
  StrSet seen_ex, seen_rep;
  for (const Node* ex : smods->Children("StarExceptList")) {
    for (const Node* list : ex->Children("ExpressionList")) {
      for (const auto& entry : list->children) {
        if (entry->kind != "Identifier" && entry->kind != "PathExpression") {
          return AstErr("EXCEPT entries must be column names");
        }
        ASSIGN_OR_RETURN(
            string, nm,
            entry->kind == "Identifier" ? Identifier(*entry) : Path(*entry));
        if (!seen_ex.insert(Lower(nm)).second) {
          return AstErr("duplicate column in EXCEPT list: " + nm);
        }
        mods->except_columns.push_back(std::move(nm));
      }
    }
  }
  for (const Node* rep : smods->Children("StarReplaceItem")) {
    if (rep->children.size() != 2) {
      return AstErr("malformed REPLACE item");
    }
    const Node* vn = rep->children[0].get();
    const Node* nn = rep->children[1].get();
    if (nn->kind != "Identifier") {
      std::swap(vn, nn);
    }
    if (nn->kind != "Identifier") {
      return AstErr("malformed REPLACE item");
    }
    ASSIGN_OR_RETURN(Expr, re, VisitExpression(*vn));
    ASSIGN_OR_RETURN(string, rn, Identifier(*nn));
    if (!seen_rep.insert(Lower(rn)).second) {
      return AstErr("duplicate column in REPLACE list: " + rn);
    }
    mods->replace_items.push_back(
        {.column = std::move(rn), .expression = std::move(re)});
  }
  NamedExpression item{"*", std::move(star)};
  item.star_modifiers = std::move(mods);
  projs->push_back(std::move(item));
  pnodes->push_back(&en);
  return Status::kSuccess;
}

Status VisitGroupByClause(const Node& group, SelectStatement* stmt,
                          std::vector<ExprVec>* pending_gs) {
  if (group.Child("GroupByAll") != nullptr) {
    ExprVec exprs;
    if (HasUnexpandedStar(stmt->SelectList())) {
      stmt->SetGroupByAll(true);
    } else {
      exprs.reserve(stmt->SelectList().size());
      for (const NamedExpression& n : stmt->SelectList()) {
        if (n.expression && !ContainsAggregate(n.expression) &&
            n.expression->Type() != TypeTag::kWindowFunctionExp &&
            n.expression->Type() != TypeTag::kConstantValue) {
          exprs.push_back(n.expression);
        }
      }
    }
    stmt->SetGroupBy(std::move(exprs));
    return Status::kSuccess;
  }
  auto resolve = [&](const Node& n) -> StatusOr<Expr> {
    if (n.kind == "IntLiteral") {
      ASSIGN_OR_RETURN(uint64_t, ord, ParseUnsignedLiteral(n));
      if (ord == 0 || ord > stmt->SelectList().size() ||
          !stmt->SelectList()[static_cast<size_t>(ord - 1)].expression) {
        return AstErr("GROUP BY ordinal out of range");
      }
      return stmt->SelectList()[static_cast<size_t>(ord - 1)].expression;
    }
    return VisitExpression(n);
  };
  auto expand_rc = [&](const Node& term) -> StatusOr<std::vector<ExprVec>> {
    if (term.kind == "Cube" && term.children.size() >= 8) {
      return AstStatus(
          "GROUP BY CUBE supports at most 7 columns in this engine");
    }
    ExprVec keys;
    keys.reserve(term.children.size());
    for (const auto& kn : term.children) {
      RETURN_IF_FAIL(PushFrom(resolve(*kn), &keys));
    }
    std::vector<ExprVec> sets;
    sets.reserve(keys.size() + 1);
    if (term.kind == "Rollup") {
      for (size_t len = keys.size(); len > 0; --len) {
        sets.emplace_back(keys.begin(),
                          keys.begin() + static_cast<ptrdiff_t>(len));
      }
      sets.emplace_back();
      return sets;
    }
    const size_t total = size_t{1} << keys.size();
    for (size_t pop = keys.size() + 1; pop-- > 0;) {
      for (size_t mask = total; mask-- > 0;) {
        if (std::cmp_not_equal(__builtin_popcountll(mask), pop)) {
          continue;
        }
        ExprVec set;
        set.reserve(pop);
        for (size_t i = 0; i < keys.size(); ++i) {
          if ((mask & (size_t{1} << i)) != 0) {
            set.push_back(keys[i]);
          }
        }
        sets.push_back(std::move(set));
      }
    }
    return sets;
  };
  const auto items = group.Children("GroupingItem");
  ExprVec plain;
  std::vector<size_t> ords;
  plain.reserve(items.size());
  ords.reserve(items.size());
  std::vector<std::vector<ExprVec>> csets;
  for (const Node* item : items) {
    if (item->children.empty()) {
      continue;
    }
    const Node& term = *item->children[0];
    if (term.kind == "Rollup" || term.kind == "Cube") {
      RETURN_IF_FAIL(PushFrom(expand_rc(term), &csets));
      continue;
    }
    if (term.kind == "GroupingSetList") {
      std::vector<ExprVec> sets;
      for (const Node* gs : term.Children("GroupingSet")) {
        if (gs->children.size() == 1 && (gs->children[0]->kind == "Rollup" ||
                                         gs->children[0]->kind == "Cube")) {
          ASSIGN_OR_RETURN(std::vector<ExprVec>, exp,
                           expand_rc(*gs->children[0]));
          sets.insert(sets.end(), exp.begin(), exp.end());
          continue;
        }
        ExprVec set;
        for (const auto& el : gs->children) {
          if (el->kind == "StructConstructorWithParens") {
            for (const auto& inner : el->children) {
              RETURN_IF_FAIL(PushFrom(resolve(*inner), &set));
            }
          } else if (el->kind != "Location") {
            RETURN_IF_FAIL(PushFrom(resolve(*el), &set));
          }
        }
        sets.push_back(std::move(set));
      }
      if (sets.empty()) {
        return AstErr("GROUPING SETS requires at least one set");
      }
      csets.push_back(std::move(sets));
      continue;
    }
    size_t ord = 0;
    if (term.kind == "IntLiteral") {
      ASSIGN_OR_RETURN(uint64_t, ov, ParseUnsignedLiteral(term));
      ord = static_cast<size_t>(ov);
    }
    RETURN_IF_FAIL(PushFrom(resolve(term), &plain));
    ords.push_back(ord);
  }
  if (!csets.empty()) {
    constexpr size_t kMaxBranches = 64;
    size_t branches = 1;
    for (const auto& sets : csets) {
      branches *= sets.size();
      if (branches > kMaxBranches) {
        return AstStatus("GROUPING SETS expansion exceeds " +
                         std::to_string(kMaxBranches) + " branches");
      }
    }
    std::vector<ExprVec> combined = {plain};
    for (const auto& sets : csets) {
      std::vector<ExprVec> next;
      next.reserve(combined.size() * sets.size());
      for (const auto& prefix : combined) {
        for (const auto& set : sets) {
          ExprVec merged = prefix;
          merged.insert(merged.end(), set.begin(), set.end());
          next.push_back(std::move(merged));
        }
      }
      combined = std::move(next);
    }
    *pending_gs = std::move(combined);
    return Status::kSuccess;
  }
  if (plain.empty()) {
    plain.push_back(IntConst(0));
    stmt->SetGroupAll(true);
  }
  stmt->SetGroupBy(std::move(plain));
  if (std::ranges::any_of(ords, [](size_t o) { return o > 0; })) {
    stmt->SetGroupByOrdinals(std::move(ords));
  }
  return Status::kSuccess;
}

StatusOr<SelectPtr> VisitQueryBody(const Node& query, bool hoisted) {
  const Node* sel = (query.kind == "Select") ? &query : query.Child("Select");
  if (sel == nullptr) {
    if (const Node* set_op = (query.kind == "SetOperation")
                                 ? &query
                                 : query.Child("SetOperation")) {
      ASSIGN_OR_RETURN(SelectPtr, res, VisitSetOperation(query, *set_op));
      if (res != nullptr) {
        return res;
      }
    }
    if (const Node* iq = query.Child("Query")) {
      const bool has_siblings =
          std::ranges::any_of(query.children, [&](const auto& c) {
            return c.get() != iq && !IsAstTrivia(c->kind);
          });
      ASSIGN_OR_RETURN(SelectPtr, nested,
                       VisitHoistedQuery(*iq, hoisted || has_siblings));
      if ((query.Child("OrderBy") != nullptr ||
           query.Child("LimitOffset") != nullptr) &&
          (nested->HasLimit() || nested->Offset() > 0 || nested->WithTies())) {
        nested = WrapPipeInput(std::move(nested), "__paren");
      }
      return FinishQueryWrapper(query, std::move(nested));
    }
    if (const Node* fq = query.Child("FromQuery")) {
      if (const Node* fc = fq->Child("FromClause")) {
        std::vector<SelectSource> srcs;
        bool ok = true;
        for (const auto& c : fc->children) {
          if (!IsTriviaOrHint(c->kind) &&
              AppendSources(*c, JoinType::kCross, Expr{}, &srcs) !=
                  Status::kSuccess) {
            ok = false;
            break;
          }
        }
        if (ok && !srcs.empty()) {
          auto base = std::make_shared<SelectStatement>();
          base->SetSources(std::move(srcs));
          base->SetSelectList({NamedExpression{"*", ColumnValueExp("*")}});
          RETURN_IF_FAIL(ApplyWithClause(query, base.get()));
          return FoldPipeOperators(query, std::move(base));
        }
      }
    }
    return AstErr("query without SELECT");
  }

  ASSIGN_OR_RETURN(const Node*, sl,
                   ReqChildAst(*sel, "SelectList", "SELECT without list"));

  std::unordered_map<string, NamedWindowParts> prev_wins;
  prev_wins.swap(t_named_windows);
  const ScopeExit restore_wins([&] { t_named_windows.swap(prev_wins); });
  if (const Node* wc = ChildOr(*sel, &query, "WindowClause")) {
    for (const Node* def : wc->Children("WindowDefinition")) {
      const Node* nm = def->Child("Identifier");
      const Node* sp = def->Child("WindowSpecification");
      if (nm == nullptr || sp == nullptr) {
        continue;
      }
      ASSIGN_OR_RETURN(NamedWindowParts, parts, ParseWindowSpecification(*sp));
      ASSIGN_OR_RETURN(string, wname, Identifier(*nm));
      if (!t_named_windows.emplace(Lower(wname), std::move(parts)).second) {
        return AstStatus("duplicate named window: " + wname);
      }
    }
  }

  StrSet bnames;
  if (!t_udf_frames.empty()) {
    if (const Node* fc = sel->Child("FromClause")) {
      for (const auto& c : fc->children) {
        CollectFromBoundNames(*c, &bnames);
      }
    }
  }
  t_udf_bound_masks.push_back(std::move(bnames));
  const ScopeExit pop_mask([] {
    if (!t_udf_bound_masks.empty()) {
      t_udf_bound_masks.pop_back();
    }
  });

  const auto scols = sl->Children("SelectColumn");
  NamedVec projs;
  std::vector<const Node*> pnodes;
  projs.reserve(scols.size());
  pnodes.reserve(scols.size());
  for (const Node* col : scols) {
    const Node* en = FirstChildExcept(*col, {"Alias", "StarColumnAliasList"});
    if (en == nullptr) {
      return AstErr("empty column");
    }
    const size_t before_push = projs.size();
    if (en->kind == "DotStar" && en->Child("PathExpression") == nullptr) {
      RETURN_IF_FAIL(ExpandDotStarCall(*en, &projs, &pnodes));
    } else if (en->kind == "StarWithModifiers" ||
               en->kind == "DotStarWithModifiers") {
      RETURN_IF_FAIL(VisitStarWithModifiers(*col, *en, &projs, &pnodes));
    } else {
      RETURN_IF_FAIL(
          PushFrom(VisitNamedSelectExpr(*col, *en, "missing SELECT expression"),
                   &projs));
      pnodes.push_back(en);
    }
    if (const Node* scal = col->Child("StarColumnAliasList");
        scal != nullptr && projs.size() == before_push + 1) {
      ASSIGN_OR_RETURN(StrVec, col_aliases, CollectIdentifiers(*scal));
      if (!col_aliases.empty()) {
        auto mods =
            projs.back().star_modifiers
                ? std::make_shared<StarModifiers>(*projs.back().star_modifiers)
                : std::make_shared<StarModifiers>();
        mods->column_aliases = std::move(col_aliases);
        projs.back().star_modifiers = std::move(mods);
      }
    }
  }

  const string u_sel = UpperCopy(sel->detail);
  const Node* sa = sel->Child("SelectAs");
  const string u_as = sa != nullptr ? UpperCopy(sa->detail) : string{};
  const bool as_struct =
      Contains(u_as, "STRUCT") || sel->Child("AsStruct") != nullptr;
  const bool as_val = Contains(u_as, "VALUE");
  if (as_val && projs.size() != 1) {
    return AstStatus("SELECT AS VALUE requires exactly one expression");
  }
  const bool vstar =
      !as_val && projs.size() == 1 && pnodes.size() == 1 &&
      !projs.front().star_modifiers && pnodes.front()->kind == "DotStar" &&
      projs.front().expression->Type() == TypeTag::kColumnValue &&
      projs.front().expression->AsColumnValue().GetColumnName().name == "*";
  if (as_val || (vstar && !as_struct)) {
    projs.front().expression =
        FunctionCallExp("__value_table_value", {projs.front().expression});
  }
  if (!as_struct && !as_val && sa != nullptr) {
    if (const Node* ap = sa->Child("PathExpression")) {
      const size_t n = std::min(projs.size(), pnodes.size());
      std::vector<std::pair<string, const Node*>> named;
      named.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        named.emplace_back(projs[i].name, pnodes[i]);
      }
      ASSIGN_OR_RETURN(string, msg_name, Path(*ap));
      RETURN_IF_FAIL(ValidateSelectAsProjections(msg_name, named, &projs));
    }
  }
  if (!as_struct && !as_val &&
      (sa != nullptr ||
       (Contains(u_sel, "AS_MODE=") && !Contains(u_sel, "AS_MODE=VALUE")))) {
    string tname;
    if (sa != nullptr) {
      for (const auto& c : sa->children) {
        if (c->kind == "PathExpression" || c->kind == "SimpleType") {
          ASSIGN_OR_RETURN(
              string, cand,
              c->kind == "PathExpression" ? Path(*c) : SqlTypeFromAst(*c));
          if (string col = StripBackticksAndCollapseSpaces(cand);
              !col.empty()) {
            tname = std::move(col);
            break;
          }
        }
      }
    }
    auto slice_attr = [](const string& t, size_t start) {
      const size_t end = t.find_first_of(", ", start);
      return t.substr(start, end == kNpos ? kNpos : end - start);
    };
    if (tname.empty()) {
      if (const size_t mode = u_sel.find("AS_MODE="); mode != kNpos) {
        tname = slice_attr(sel->detail, mode + 8);
      } else if (sa != nullptr && sa->detail.size() > 5) {
        if (const size_t eq = sa->detail.find("path="); eq != kNpos) {
          tname = slice_attr(sa->detail, eq + 5);
        }
      }
    }
    if (!tname.empty()) {
      if (vstar) {
        projs = {NamedExpression(
            "", FunctionCallExp(
                    "__value_table_proto",
                    {StrConst(std::move(tname)), projs.front().expression}))};
      } else {
        const size_t n = std::min(projs.size(), pnodes.size());
        ExprVec args;
        args.reserve(1 + (2 * n));
        args.push_back(StrConst(std::move(tname)));
        for (size_t i = 0; i < n; ++i) {
          string fn = projs[i].name.empty() ? ("f" + std::to_string(i + 1))
                                            : projs[i].name;
          const Node& vn = *pnodes[i];
          args.push_back(vn.kind == "BooleanLiteral"
                             ? BoolLiteralStringExpr(vn.detail)
                             : projs[i].expression);
          args.push_back(StrConst(std::move(fn)));
        }
        projs = {NamedExpression(
            "", FunctionCallExp("__proto_new", std::move(args)))};
      }
    }
  }

  std::vector<SelectSource> srcs;
  StrVec tbls;
  if (const Node* from = sel->Child("FromClause")) {
    for (const auto& c : from->children) {
      RETURN_IF_FAIL(AppendSources(*c, JoinType::kCross, nullptr, &srcs));
    }
    tbls.reserve(srcs.size());
    for (const SelectSource& s : srcs) {
      if (!s.table.empty()) {
        tbls.push_back(s.alias.empty() ? s.table : s.alias);
      }
    }
  }

  Expr where;
  RETURN_IF_FAIL(VisitFirstChild(sel->Child("WhereClause"), &where));

  std::vector<OrderTerm> order_by;
  if (const Node* ord_node = query.Child("OrderBy")) {
    for (const Node* term : ord_node->Children("OrderingExpression")) {
      ASSIGN_OR_RETURN(WindowOrderTerm, p, ParseOrderingTerm(term));
      if (!p.expression) {
        continue;
      }
      std::optional<int64_t> ord_opt;
      std::optional<string> cspec;
      if (p.expression->Type() == TypeTag::kConstantValue) {
        const Value& v = p.expression->AsConstantValue().GetValue();
        if (v.type == ValueType::kInt64 && v.value.int_value >= 0) {
          ord_opt = v.value.int_value;
        }
      } else if (const auto col = AsCollatedOrdinal(p.expression)) {
        ord_opt = col->ordinal;
        cspec = col->spec;
      }
      if (ord_opt.has_value()) {
        if (!HasUnexpandedStar(projs)) {
          if (*ord_opt < 1 || static_cast<size_t>(*ord_opt) > projs.size() ||
              !projs[static_cast<size_t>(*ord_opt - 1)].expression) {
            return AstErr("ORDER BY ordinal out of range");
          }
          const auto ord = static_cast<size_t>(*ord_opt);
          const Expr& target = projs[ord - 1].expression;
          if (!AmbiguousOrderByName(projs, target).has_value()) {
            Expr res = cspec.has_value()
                           ? ApplyCollationSpec(target, *cspec)
                           : ReapplyCollation(target, p.expression);
            order_by.push_back({std::move(res), p.ascending, p.nulls_first,
                                /*ordinal_resolved=*/true,
                                /*resolved_ordinal=*/ord});
            continue;
          }
        }
      } else if (const auto nm = AmbiguousOrderByName(projs, p.expression)) {
        return AstStatus("Column name " + *nm + " is ambiguous");
      }
      // A bare name that is one SELECT-list alias sorts by that item, as its
      // ordinal would: every route honours a resolved ordinal, while some
      // resolve a bare name against the input columns first.
      if (const std::optional<size_t> item =
              BareOrderByAliasItem(projs, p.expression);
          item.has_value()) {
        order_by.push_back(
            {ReapplyCollation(projs[*item].expression, p.expression),
             p.ascending, p.nulls_first, /*ordinal_resolved=*/true,
             /*resolved_ordinal=*/*item + 1});
        continue;
      }
      order_by.push_back({SubstituteOrderByAliases(projs, p.expression),
                          p.ascending, p.nulls_first});
    }
  }

  std::optional<size_t> lim;
  size_t off = 0;
  const Node* lo = query.Child("LimitOffset");
  if (lo != nullptr) {
    auto pb = [](const Node& c, SV cl, bool allow_empty,
                 std::optional<size_t>* out) -> Status {
      RETURN_IF_FAIL(ValidateSelectLimitOperand(c, cl));
      if (c.kind == "IntLiteral") {
        ASSIGN_OR_RETURN(uint64_t, val, ParseUnsignedLiteral(c));
        *out = static_cast<size_t>(val);
        return Status::kSuccess;
      }
      if (auto folded = FoldLimitInt(c)) {
        if (*folded < 0) {
          return AstStatus(string(cl) + " must be non-negative");
        }
        *out = static_cast<size_t>(*folded);
        return Status::kSuccess;
      }
      if (allow_empty && c.kind == "Offset") {
        return Status::kSuccess;
      }
      return AstStatus(string(cl) +
                       " requires an integer literal in this engine");
    };
    if (const Node* limit_node = lo->Child("Limit")) {
      for (const auto& c : limit_node->children) {
        if (IsTriviaOrHint(c->kind)) {
          continue;
        }
        if (c->kind == "LimitAll") {
          lim.reset();
        } else {
          RETURN_IF_FAIL(pb(*c, "LIMIT", false, &lim));
        }
      }
    }
    for (const auto& c : lo->children) {
      if (!IsLimitOffsetSkip(c->kind)) {
        std::optional<size_t> po;
        RETURN_IF_FAIL(pb(*c, "OFFSET", true, &po));
        off = po.value_or(off);
      }
    }
  }

  auto stmt = std::make_shared<SelectStatement>(
      std::move(projs), std::move(tbls), std::move(where), std::move(order_by),
      lim.value_or(0), off, HasDetail(*sel, "distinct=true"));
  stmt->SetLimit(lim);
  stmt->SetSources(std::move(srcs));
  for (const SelectSource& s : stmt->Sources()) {
    if (!s.table.empty() && !s.alias.empty() && s.alias != s.table) {
      stmt->AddAlias(s.alias, s.table);
    }
  }

  if (const Node* don = ChildAny(*sel, {"DistinctOn", "DistinctOnClause"})) {
    const bool is_don = don->kind == "DistinctOn";
    ExprVec exprs;
    for (const auto& c : don->children) {
      if (is_don &&
          (c->kind == "ExpressionList" || c->kind == "GroupingItem")) {
        for (const auto& gc : c->children) {
          RETURN_IF_FAIL(VisitPush(*gc, &exprs));
        }
      } else {
        const Node& target = (c->kind == "SelectColumn" && !c->children.empty())
                                 ? *c->children[0]
                                 : *c;
        RETURN_IF_FAIL(VisitPush(target, &exprs));
      }
    }
    if (!exprs.empty()) {
      stmt->SetDistinctOn(std::move(exprs));
    }
  }
  if ((lo != nullptr && HasWithTies(*lo)) ||
      query.Child("WithTies") != nullptr) {
    stmt->SetWithTies(true);
  }

  std::vector<ExprVec> pgs;
  if (const Node* grp = sel->Child("GroupBy")) {
    RETURN_IF_FAIL(VisitGroupByClause(*grp, stmt.get(), &pgs));
  }
  Expr having, qualify;
  RETURN_IF_FAIL(VisitFirstChild(sel->Child("Having"), &having));
  if (having) {
    stmt->SetHaving(std::move(having));
  }
  RETURN_IF_FAIL(VisitFirstChild(ChildOr(*sel, &query, "Qualify"), &qualify));
  if (qualify) {
    stmt->SetQualify(std::move(qualify));
  }
  RETURN_IF_FAIL(ApplyWithClause(query, stmt.get()));

  MarkRelationalShapes(stmt.get());
  if (as_val && !stmt->Sources().empty()) {
    stmt->MarkComplex();
  }
  stmt->SetAsStruct(as_struct && !as_val);
  if (!pgs.empty()) {
    RETURN_IF_FAIL(SetFrom(ExpandGroupingSets(std::move(stmt), pgs), &stmt));
  }
  return query.kind != "Select" ? FoldPipeOperators(query, std::move(stmt))
                                : StatusOr<SelectPtr>(std::move(stmt));
}

StatusOr<SelectPtr> VisitHoistedQuery(const Node& query, bool hoisted) {
  RootQuery root{.node = &query, .used_names = {}};
  RootQuery* const enclosing_root = t_root_query;
  if (enclosing_root == nullptr) {
    t_root_query = &root;
  }
  const ScopeExit restore_root([&] { t_root_query = enclosing_root; });
  const Node* with = query.Child("WithClause");
  if (with == nullptr) {
    return VisitQueryBody(query, hoisted);
  }
  ASSIGN_OR_RETURN(CteNameScope, scope, DeclareCteNames(query, *with, hoisted));
  const ScopedCteNames cte_names(&scope);
  return VisitQueryBody(query, hoisted);
}

}  // namespace

StatusOr<SelectPtr> VisitQuery(const Node& query) {
  return VisitHoistedQuery(query, false);
}

namespace {

const Node* FindSqlFunctionBody(const Node& root) {
  const Node* body = root.Child("SqlFunctionBody");
  return body != nullptr ? FirstChildExcept(*body, {"Location"}) : nullptr;
}

StatusOr<StmtPtr> VisitCreateFunction(const Node& root) {
  ASSIGN_OR_RETURN(
      const Node*, decl,
      ReqChildAst(root, "FunctionDeclaration", "function declaration missing"));
  ASSIGN_OR_RETURN(string, fn_name, ReqPathAst(*decl, "function without name"));
  SqlUdf udf;
  udf.name = Lower(fn_name);
  udf.is_aggregate = HasDetail(root, "is_aggregate=true");
  if (const Node* params = decl->Child("FunctionParameters")) {
    for (const Node* p : params->Children("FunctionParameter")) {
      ASSIGN_OR_RETURN(string, pname,
                       ReqIdentAst(*p, "function parameter without name"));
      udf.parameters.emplace_back(Lower(pname),
                                  HasDetail(*p, "is_not_aggregate=true"));
      const Node* def = FirstChildExcept(
          *p,
          {"Identifier", "SimpleType", "ArrayType", "StructType", "RangeType",
           "MapType", "FunctionType", "TemplatedParameterType", "Location"});
      udf.default_values.push_back(def != nullptr ? CloneAstNode(*def)
                                                  : nullptr);
    }
  }
  bool has_pending_udf = false;
  if (root.kind != "CreateTableFunctionStatement") {
    if (FindSqlFunctionBody(root) != nullptr) {
      udf.root = CloneAstNode(root);
      udf.body = FindSqlFunctionBody(*udf.root);
      udf.parameter_counts.assign(udf.parameters.size(), 0);
      AnalyzeUdfBody(*udf.body, udf.parameters, &udf.parameter_counts,
                     &udf.simple_body);
      has_pending_udf = true;
    }
  } else {
    if (t_visit_source != nullptr) {
      udf.table_function_source = *t_visit_source;
    }
    if (root.Child("Query") == nullptr) {
      return AstErr("CREATE TABLE FUNCTION requires a query body");
    }
    udf.root = CloneAstNode(root);
    udf.body = udf.root->Child("Query");
    udf.parameter_counts.assign(udf.parameters.size(), 0);
    has_pending_udf = true;
  }
  NamedVec projection{NamedExpression("", ConstantValueExp(Value(int64_t{0})))};
  if (!has_pending_udf) {
    return std::make_unique<SelectStatement>(std::move(projection), StrVec{},
                                             Expression{});
  }
  return std::make_unique<CreateObjectStatement>(
      StatementType::kCreateFunction,
      [pending = std::move(udf)]() mutable {
        RegisterUdf(std::move(pending));
        return Status::kSuccess;
      },
      std::move(projection));
}

StatusOr<string> ConstructorTypeFullName(const Node& node,
                                         bool prefer_direct_path = false) {
  const Node* simple = node.Child("SimpleType");
  const Node* simple_path =
      simple != nullptr ? simple->Child("PathExpression") : nullptr;
  const Node* direct_path = node.Child("PathExpression");
  const Node* chosen =
      prefer_direct_path ? (direct_path != nullptr ? direct_path : simple_path)
                         : (simple_path != nullptr ? simple_path : direct_path);
  return chosen != nullptr ? Path(*chosen) : StatusOr<string>(string{});
}

const ProtoFieldSchema* FindProtoField(
    const std::vector<ProtoFieldSchema>& fields, SV name) {
  for (const ProtoFieldSchema& field : fields) {
    if (IdentifierEquals(field.name, name)) {
      return &field;
    }
  }
  return nullptr;
}

Status ValidateEnumLiteralValue(const string& message_name,
                                const string& field_name,
                                const string& enum_type_name,
                                const Node& expr) {
  const string enum_short_name(ShortTypeName(enum_type_name));
  if (!IsKnownEnum(enum_short_name)) {
    return Status::kSuccess;
  }
  auto reject = [&](const string& message) {
    return AstStatus("Could not store value into proto field " + message_name +
                     "." + field_name + ": " + message);
  };
  if (expr.kind == "StringLiteral") {
    ASSIGN_OR_RETURN(string, value, DecodeString(expr));
    int64_t ordinal = 0;
    if (!EnumValueForMember(enum_short_name, value, &ordinal)) {
      return reject("Out of range cast of string '" + value +
                    "' to enum type " + enum_short_name);
    }
  } else if (expr.kind == "IntLiteral") {
    const string& digits = expr.detail;
    uint64_t magnitude = 0;
    const auto [ptr, ec] = std::from_chars(
        digits.data(), digits.data() + digits.size(), magnitude);
    if (ec != std::errc() || ptr != digits.data() + digits.size() ||
        magnitude > static_cast<uint64_t>(2147483647LL)) {
      return reject("Out of range cast of integer " + digits +
                    " to enum type " + enum_short_name);
    }
    const auto ordinal = static_cast<int64_t>(magnitude);
    if (!EnumMemberForValue(enum_short_name, ordinal).has_value() &&
        !EnumIsOpen(enum_short_name)) {
      return reject("Out of range cast of integer " + std::to_string(ordinal) +
                    " to enum type " + enum_short_name);
    }
  }
  return Status::kSuccess;
}

Status ValidateProtoFieldAssignment(const string& message_name,
                                    const ProtoFieldSchema& field,
                                    const Node& expr) {
  if (expr.kind == "NullLiteral") {
    if (field.required) {
      return AstStatus(
          "Cannot encode a null value in required protocol message field " +
          message_name + "." + field.name);
    }
    return Status::kSuccess;
  }
  if (field.is_enum && !field.repeated &&
      (expr.kind == "StringLiteral" || expr.kind == "IntLiteral")) {
    return ValidateEnumLiteralValue(message_name, field.name, field.type_name,
                                    expr);
  }
  if (field.repeated && expr.kind == "ArrayConstructor") {
    for (const auto& element : expr.children) {
      if (element->kind == "NullLiteral") {
        return AstStatus(
            "Cannot encode a null value in repeated protocol message field " +
            message_name + "." + field.name);
      }
    }
  }
  return Status::kSuccess;
}

Status RequireProtoFieldsPresent(const string& message_name,
                                 const std::vector<ProtoFieldSchema>& fields,
                                 const std::set<string>& assigned) {
  for (const ProtoFieldSchema& field : fields) {
    if (field.required &&
        std::ranges::none_of(assigned, [&](const string& name) {
          return IdentifierEquals(name, field.name);
        })) {
      return AstStatus("Required protocol message field " + message_name + "." +
                       field.name + " is not assigned");
    }
  }
  return Status::kSuccess;
}

Status ValidateProtoAssignments(
    const string& message_name, const std::vector<ProtoFieldSchema>& fields,
    const std::vector<std::pair<string, const Node*>>& assignments) {
  std::set<string> assigned;
  for (const auto& [name, expr_node] : assignments) {
    assigned.insert(name);
    if (const ProtoFieldSchema* field = FindProtoField(fields, name)) {
      RETURN_IF_FAIL(
          ValidateProtoFieldAssignment(message_name, *field, *expr_node));
    }
  }
  return RequireProtoFieldsPresent(message_name, fields, assigned);
}

Status ValidateSelectAsProjections(
    const string& message_name,
    const std::vector<std::pair<string, const Node*>>& named,
    NamedVec* projections) {
  const auto* fields = FindProtoMessageFields(message_name);
  if (fields == nullptr) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(ValidateProtoAssignments(message_name, *fields, named));
  for (size_t i = 0; i < named.size(); ++i) {
    const ProtoFieldSchema* field = FindProtoField(*fields, named[i].first);
    const string& kind = named[i].second->kind;
    if (field == nullptr || kind == "NullLiteral" || kind == "StringLiteral" ||
        kind == "IntLiteral" || !field->is_enum || field->repeated) {
      continue;
    }
    ASSIGN_OR_RETURN(Expr, val, VisitExpression(*named[i].second));
    (*projections)[i] = NamedExpression(
        (*projections)[i].name,
        FunctionCallExp("$proto_enum_guard",
                        {std::move(val), StrConst(string(field->type_name))}));
  }
  return Status::kSuccess;
}

StatusOr<StmtPtr> VisitCreateIndex(const Node& root) {
  const auto paths = root.Children("PathExpression");
  const auto* items = root.Child("IndexItemList");
  if (paths.size() != 2 || items == nullptr || items->children.empty() ||
      (!root.detail.empty() &&
       !In(root.detail, {"UNIQUE", "SEARCH", "VECTOR"}))) {
    return AstStatus("CREATE INDEX requires an ordinary column index");
  }
  for (const auto& child : root.children) {
    if (!In(child->kind, {"PathExpression", "IndexItemList",
                          "IndexStoringExpressionList"})) {
      return AstStatus("unsupported CREATE INDEX clause " + child->kind);
    }
  }
  // The dump omits IF NOT EXISTS / OR REPLACE; inspect the keyword prefix.
  const string stmt_source = SliceSource(&root);
  if (stmt_source.empty() || paths[0]->start < root.start ||
      paths[0]->start - root.start > stmt_source.size()) {
    return AstStatus("CREATE INDEX requires its SQL source");
  }
  const string header =
      UpperCopy(stmt_source.substr(0, paths[0]->start - root.start));
  StrVec words;
  for (size_t i = 0; i < header.size();) {
    if (std::isspace(static_cast<unsigned char>(header[i])) != 0) {
      ++i;
    } else if (header[i] == '#' || header.compare(i, 2, "--") == 0) {
      const size_t end = header.find_first_of("\r\n", i + 1);
      i = end == kNpos ? header.size() : end;
    } else if (header.compare(i, 2, "/*") == 0) {
      int depth = 1;
      for (i += 2; i < header.size() && depth > 0;) {
        if (header.compare(i, 2, "/*") == 0) {
          ++depth;
          i += 2;
        } else if (header.compare(i, 2, "*/") == 0) {
          --depth;
          i += 2;
        } else {
          ++i;
        }
      }
    } else {
      const size_t begin = i;
      while (i < header.size() &&
             std::isalpha(static_cast<unsigned char>(header[i])) != 0) {
        ++i;
      }
      if (i == begin) {
        return AstStatus("unsupported CREATE INDEX modifier");
      }
      words.push_back(header.substr(begin, i - begin));
    }
  }
  const bool unique = root.detail == "UNIQUE";
  const bool search = root.detail == "SEARCH";
  const bool vector = root.detail == "VECTOR";
  StrVec expected = {"CREATE"};
  if (!root.detail.empty()) {
    expected.push_back(root.detail);
  }
  expected.emplace_back("INDEX");
  const bool if_not_exists = words.size() == expected.size() + 3;
  if (if_not_exists) {
    expected.insert(expected.end(), {"IF", "NOT", "EXISTS"});
  }
  if (words != expected) {
    return AstStatus(
        "unsupported CREATE INDEX modifier (OR REPLACE is unavailable)");
  }
  auto col_name = [](const Node* path) -> StatusOr<string> {
    if (path == nullptr || path->kind != "PathExpression" ||
        path->children.size() != 1 || path->children[0]->kind != "Identifier") {
      return AstStatus("CREATE INDEX supports plain column names only");
    }
    return Path(*path);
  };
  StrVec keys, storing;
  keys.reserve(items->children.size());
  for (const auto& item : items->children) {
    if (item->kind != "OrderingExpression" || HasDetail(*item, "DESC") ||
        item->children.size() != 1) {
      return AstStatus("CREATE INDEX supports ascending keys only");
    }
    RETURN_IF_FAIL(PushFrom(col_name(item->Child("PathExpression")), &keys));
  }
  if (const auto* includes = root.Child("IndexStoringExpressionList")) {
    storing.reserve(includes->children.size());
    for (const auto& item : includes->children) {
      RETURN_IF_FAIL(PushFrom(col_name(item.get()), &storing));
    }
  }
  if ((search || vector) && (keys.size() != 1 || !storing.empty())) {
    return AstStatus(string("CREATE ") + (search ? "SEARCH" : "VECTOR") +
                     " INDEX supports exactly one column");
  }
  ASSIGN_OR_RETURN(string, name, Path(*paths[0]));
  ASSIGN_OR_RETURN(string, table, Path(*paths[1]));
  auto stmt = std::make_unique<CreateIndexStatement>(
      std::move(name), std::move(table), std::move(keys), std::move(storing),
      unique, if_not_exists, search);
  if (vector) {
    stmt->SetVector(true);
  }
  return stmt;
}

template <typename Stmt>
StatusOr<StmtPtr> VisitDropByPath(const Node& root, const char* err_msg) {
  ASSIGN_OR_RETURN(string, name, ReqPathAst(root, err_msg));
  return std::make_unique<Stmt>(std::move(name),
                                HasDetail(root, "is_if_exists"));
}

}  // namespace

StatusOr<Expression> BuildNewConstructor(const Node& node) {
  ASSIGN_OR_RETURN(string, message_name, ConstructorTypeFullName(node));
  const auto* fields =
      message_name.empty() ? nullptr : FindProtoMessageFields(message_name);
  ASSIGN_OR_RETURN(string, raw_type, ConstructorTypeFullName(node, true));
  std::vector<std::pair<string, const Node*>> assignments;
  ExprVec args{StrConst(StripBackticksAndCollapseSpaces(raw_type))};
  for (const auto& c : node.children) {
    if (c->kind != "NewConstructorArg" || c->children.size() < 2) {
      continue;
    }
    const Node& vn = *c->children[0];
    const Node& nn = *c->children[1];
    ASSIGN_OR_RETURN(string, fn, Identifier(nn));
    if (fields != nullptr && !fn.empty()) {
      assignments.emplace_back(fn, &vn);
    }
    if (fn.empty()) {
      RETURN_IF_FAIL(SetFrom(Path(nn), &fn));
    }
    if (!fn.empty() && fn.front() != '[' && fn.find('.') != kNpos) {
      fn.insert(fn.begin(), '[');
      fn.push_back(']');
    }
    args.push_back(vn.kind == "BooleanLiteral"
                       ? BoolLiteralStringExpr(vn.detail)
                       : Expr{});
    if (!args.back()) {
      RETURN_IF_FAIL(SetFrom(VisitExpression(vn), &args.back()));
    }
    args.push_back(StrConst(std::move(fn)));
  }
  if (fields != nullptr) {
    RETURN_IF_FAIL(
        ValidateProtoAssignments(message_name, *fields, assignments));
  }
  return FunctionCallExp("__proto_new", std::move(args));
}

}  // namespace ast_visitor_detail

std::unordered_map<string, StoredViewDefinition>& ViewRegistry() {
  return ViewReg::GetOrCreate(tinylamb::UdfSessionScope()).views;
}

const std::unordered_map<string, StoredViewDefinition>* FindViewRegistry() {
  const auto* entry = ViewReg::Find(tinylamb::UdfSessionScope());
  return entry == nullptr ? nullptr : &entry->views;
}

bool ViewRegistryRegisteredAt(uint64_t catalog_instance_id, uint64_t epoch) {
  const auto* entry = ViewReg::Find(tinylamb::UdfSessionScope());
  return entry != nullptr && entry->has_registered_stamp &&
         entry->registered_db_id == catalog_instance_id &&
         entry->registered_epoch == epoch;
}

void SetViewRegistryRegisteredStamp(uint64_t catalog_instance_id,
                                    uint64_t epoch) {
  if (auto* entry = ViewReg::Find(tinylamb::UdfSessionScope())) {
    entry->registered_db_id = catalog_instance_id;
    entry->registered_epoch = epoch;
    entry->has_registered_stamp = true;
  }
}

void ClearViewRegistryRegisteredStamp() {
  if (auto* entry = ViewReg::Find(tinylamb::UdfSessionScope())) {
    entry->has_registered_stamp = false;
    entry->registered_db_id = 0;
    entry->registered_epoch = 0;
  }
}

void EraseViewRegistryIfEmpty() {
  const uint64_t scope = tinylamb::UdfSessionScope();
  if (const auto* entry = ViewReg::Find(scope);
      entry != nullptr && entry->views.empty()) {
    ViewReg::Erase(scope);
  }
}

size_t ActiveSharedViewRegistryCountForTest() {
  return ViewReg::ActiveSharedCount();
}

bool HasSessionLocalDefinitions() {
  if (HasTempView(FindViewRegistry()) ||
      ast_visitor_detail::HasUdfDefinitionsForCurrentScope()) {
    return true;
  }
  const auto* constants = ast_visitor_detail::FindSessionConstantExpressions();
  return (constants != nullptr && !constants->empty()) ||
         HasAnySessionTempTables();
}

void RegisterViewDefinition(SV name, const Node& query, SV source,
                            bool is_temp) {
  ViewRegistry()[ast_visitor_detail::Lower(name)] = {
      .query = ast_visitor_detail::CloneAstNode(query),
      .source = string(source),
      .load_error = {},
      .is_temp = is_temp};
}

StatusOr<StmtPtr> GoogleSqlAstVisitor::Visit(const Node& root, SV source) {
  // Iterative depth check so hand-built ASTs cannot overflow the native stack.
  std::vector<std::pair<const Node*, size_t>> pending{{&root, 0}};
  while (!pending.empty()) {
    const auto [node, depth] = pending.back();
    pending.pop_back();
    if (depth >= kMaxGoogleSqlAstDepth) {
      return AstStatus("GoogleSQL AST depth limit exceeded");
    }
    for (const auto& child : node->children) {
      pending.emplace_back(child.get(), depth + 1);
    }
  }
  std::optional<VisitSourceScope> scope;
  if (!source.empty()) {
    scope.emplace(string(source));
  }
  RETURN_IF_FAIL(RejectUnsupportedHints(root));

  if (root.kind == "HintedStatement") {
    if (const Node* body = FirstChildExcept(root, {"Hint", "Location"})) {
      return Visit(*body);
    }
    return AstErr("hinted statement without body");
  }
  if (root.kind == "QueryStatement") {
    ASSIGN_OR_RETURN(const Node*, q,
                     ReqChildAst(root, "Query", "missing query"));
    ASSIGN_OR_RETURN(SelectPtr, stmt, VisitQuery(*q));
    if (const Node* lm = q->Child("LockMode")) {
      if (!Contains(UpperCopy(SliceSource(lm)), "UPDATE")) {
        return AstErr("unsupported LockMode (only FOR UPDATE exists)");
      }
      stmt->SetForUpdate(true);
    }
    return std::make_unique<SelectStatement>(*stmt);
  }
  if (root.kind == "CreateConstantStatement") {
    ASSIGN_OR_RETURN(string, cname, ReqPathAst(root, "bad CREATE CONSTANT"));
    const Node* vn = FirstChildExcept(root, {"PathExpression", "Location"});
    if (vn == nullptr) {
      return AstErr("CREATE CONSTANT is missing its value expression");
    }
    ASSIGN_OR_RETURN(Expression, expr, VisitExpression(*vn));
    string cval;
    Expression entry;
    if (StatusOr<Value> v_or = expr->TryEvaluate(Row(), Schema());
        v_or.HasValue()) {
      Value v = v_or.MoveValue();
      cval = v.type == ValueType::kVarChar ? string(v.value.varchar_value)
                                           : v.AsString();
      entry = ConstantValueExp(Value(std::move(v)));
    } else if (vn->kind == "StringLiteral") {
      RETURN_IF_FAIL(SetFrom(DecodeString(*vn), &cval));
      entry = ConstantValueExp(Value(string(cval)));
    } else {
      entry = std::move(expr);
    }
    NamedVec proj{
        NamedExpression("constant", ConstantValueExp(Value(string(cname))))};
    string key = Lower(cname);
    return std::make_unique<CreateObjectStatement>(
        StatementType::kCreateConstant,
        [key = std::move(key), entry = std::move(entry), nm = std::move(cname),
         val = std::move(cval)]() mutable {
          SessionConstantExpressions()[key] = std::move(entry);
          SetSessionConstant(nm, val);
          return Status::kSuccess;
        },
        std::move(proj));
  }
  using VisitFn = StatusOr<StmtPtr> (*)(const Node&);
  static constexpr std::array<std::pair<SV, VisitFn>, 9> kDispatch = {{
      {"CreateTableStatement", VisitCreate},
      {"CreateFunctionStatement", VisitCreateFunction},
      {"CreateTableFunctionStatement", VisitCreateFunction},
      {"CreateIndexStatement", VisitCreateIndex},
      {"InsertStatement", VisitInsert},
      {"UpdateStatement", VisitUpdate},
      {"DeleteStatement", VisitDelete},
      {"MergeStatement", VisitMerge},
      {"AlterTableStatement", VisitAlterTable},
  }};
  if (auto fn = Lookup(kDispatch, SV(root.kind))) {
    return (*fn)(root);
  }
  if (root.kind == "CreateViewStatement" ||
      root.kind == "CreateMaterializedViewStatement") {
    const bool mat = root.kind == "CreateMaterializedViewStatement";
    const Node* path = root.Child("PathExpression");
    const Node* query = root.Child("Query");
    if (path == nullptr || query == nullptr) {
      return AstErr(mat ? "bad CREATE MATERIALIZED VIEW" : "bad CREATE VIEW");
    }
    const bool ine = HasDetail(root, "is_if_not_exists");
    ASSIGN_OR_RETURN(string, name, Path(*path));
    ASSIGN_OR_RETURN(SelectPtr, body, VisitQuery(*query));
    if (mat) {
      return std::make_unique<CreateMaterializedViewStatement>(
          std::move(name), ine, std::move(body), SliceSource(query));
    }
    return std::make_unique<CreateViewStatement>(
        std::move(name), HasDetail(root, "is_or_replace"), SliceSource(query),
        ine, HasDetail(root, "is_temp"));
  }
  if (root.kind == "TruncateStatement") {
    ASSIGN_OR_RETURN(string, table, ReqPathAst(root, "bad TRUNCATE"));
    return std::make_unique<DeleteStatement>(std::move(table),
                                             ConstantValueExp(Value(true)));
  }
  if (root.kind == "DropSearchIndexStatement" ||
      root.kind == "DropVectorIndexStatement") {
    const auto paths = root.Children("PathExpression");
    if (paths.size() != 2) {
      return AstErr("bad " + root.kind);
    }
    ASSIGN_OR_RETURN(string, idx_name, Path(*paths[0]));
    ASSIGN_OR_RETURN(string, tbl_name, Path(*paths[1]));
    return std::make_unique<DropIndexStatement>(std::move(idx_name),
                                                HasDetail(root, "is_if_exists"),
                                                std::move(tbl_name));
  }
  if (root.kind == "DropMaterializedViewStatement") {
    return VisitDropByPath<DropMaterializedViewStatement>(
        root, "bad DROP MATERIALIZED VIEW");
  }
  if (root.kind == "DropStatement INDEX") {
    return VisitDropByPath<DropIndexStatement>(root, "bad DROP INDEX");
  }
  if (root.kind == "DropStatement VIEW") {
    return VisitDropByPath<DropViewStatement>(root, "bad DROP VIEW");
  }
  if (root.kind == "DropStatement" || root.kind == "DropStatement TABLE") {
    return VisitDropByPath<DropTableStatement>(root, "bad DROP");
  }
  return AstErr("unsupported statement " + root.kind);
}

void SetUdfSessionScope(uint64_t session_id) {
  ast_visitor_detail::SetUdfSessionScope(session_id);
}

uint64_t UdfSessionScope() { return ast_visitor_detail::UdfSessionScope(); }

void PurgeUdfSessionDefinitions(uint64_t session_id) {
  ast_visitor_detail::PurgeUdfSessionDefinitions(session_id);
}

void ClearSessionRegistries() {
  const uint64_t scope = ast_visitor_detail::UdfSessionScope();
  ast_visitor_detail::PurgeUdfSessionDefinitions(scope);
  ViewReg::Erase(scope);
  ast_visitor_detail::ClearSessionConstantExpressionsForScope(scope);
  t_named_windows.clear();
  t_udf_frames.clear();
  t_udf_bound_masks.clear();
  ClearSessionConstants();
  ClearSessionTempTables();
}

}  // namespace tinylamb
