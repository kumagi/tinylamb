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
#include "type/value_type.hpp"

namespace tinylamb {

using namespace ast_visitor_detail;

namespace ast_visitor_detail {

// Original SQL text for slicing tokens omitted from the AST dump (e.g. set-op
// operators, TABLESAMPLE units, LATERAL, CREATE INDEX modifiers, LockMode).
thread_local const std::string* t_visit_source = nullptr;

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
using ExprVec = std::vector<Expression>;
using StrVec = std::vector<std::string>;
using StrSet = std::unordered_set<std::string>;
using SV = std::string_view;
using std::string;
using NamedVec = std::vector<NamedExpression>;
using OrderTerm = SelectStatement::OrderByTerm;
using ExprMap = std::unordered_map<string, Expression>;
constexpr size_t kNpos = SV::npos;

bool IsLimitOffsetSkip(SV kind) {
  return kind == "Limit" || IsTriviaOrHint(kind) || kind == "WithTies";
}

const Node* ChildOr(const Node& a, const Node* b, SV kind) {
  const Node* c = a.Child(kind);
  return (c == nullptr && b != nullptr) ? b->Child(kind) : c;
}

Status VisitFirstChild(const Node* clause, Expression* out) {
  return (clause != nullptr && !clause->children.empty())
             ? VisitInto(*clause->children[0], out)
             : Status::kSuccess;
}

bool HasWithTies(const Node& limit_offset) {
  return limit_offset.Child("WithTies") != nullptr ||
         HasDetail(limit_offset, "with_ties") ||
         HasDetail(limit_offset, "WITH TIES");
}

string StripBackticksAndCollapseSpaces(SV text) {
  string collapsed;
  collapsed.reserve(text.size());
  for (char c : text) {
    if (c == '`') {
      c = ' ';
    }
    if (c != ' ' || (!collapsed.empty() && collapsed.back() != ' ')) {
      collapsed.push_back(c);
    }
  }
  return collapsed;
}

Expression BoolLiteralStringExpr(SV detail) {
  return ConstantValueExp(
      Value(UpperCopy(detail) == "TRUE" ? string("true") : string("false")));
}

string ProjectionOutputName(const NamedExpression& item) {
  if (!item.name.empty()) {
    return item.name;
  }
  if (item.expression && item.expression->Type() == TypeTag::kColumnValue) {
    return item.expression->AsColumnValue().GetColumnName().name;
  }
  return {};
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
                                           const Expression& order_expression) {
  std::unordered_map<string, size_t> output_names;
  for (const NamedExpression& item : projections) {
    const string name = ProjectionOutputName(item);
    if (!name.empty() && name != "*") {
      ++output_names[AsciiToLower(name)];
    }
  }
  std::optional<string> ambiguous;
  std::function<void(const Expression&)> visit = [&](const Expression& e) {
    if (e == nullptr || ambiguous.has_value() ||
        e->Type() == TypeTag::kQueryExp || e->Type() == TypeTag::kLambdaExp) {
      return;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      if (col.schema.empty()) {
        if (const auto it = output_names.find(AsciiToLower(col.name));
            it != output_names.end() && it->second > 1) {
          ambiguous = col.name;
        }
      }
      return;
    }
    for (const Expression& child : ExpressionChildren(e)) {
      visit(child);
    }
  };
  visit(order_expression);
  return ambiguous;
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
      const auto& query = expression->AsQueryExpression();
      auto rebuilt = std::make_shared<QueryExpression>(
          SubstituteInSelect(*query.Query(), bindings),
          SubstituteParameters(query.Test(), bindings), query.Exists(),
          query.Negated(), query.Op(), query.Mode());
      rebuilt->SetArrayResult(query.ArrayResult());
      if (!query.ArrayElementSqlType().empty()) {
        rebuilt->SetArrayElementSqlType(query.ArrayElementSqlType());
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
  auto sub = [&](const Expression& e) {
    return SubstituteParameters(e, bindings);
  };
  auto result = std::make_shared<SelectStatement>(select);
  result->SetOrderedPrefixTrial(nullptr);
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
    if (src.unnest) {
      src.unnest = sub(src.unnest);
    }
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
  if (select.Having()) {
    result->SetHaving(sub(select.Having()));
  }
  if (select.Qualify()) {
    result->SetQualify(sub(select.Qualify()));
  }
  if (!select.OrderBy().empty()) {
    std::vector<OrderTerm> order = select.OrderBy();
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
    const SetOperationKind kind = i < select.SetOperationKinds().size()
                                      ? select.SetOperationKinds()[i]
                                      : SetOperationKind::kUnionAll;
    const SetOperationMatch match =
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

std::unique_ptr<Node> CloneAstNode(const Node& node, SV rebind_from = {},
                                   SV rebind_to = {}) {
  auto clone = std::make_unique<Node>();
  clone->kind = node.kind;
  clone->detail = node.detail;
  clone->start = node.start;
  clone->end = node.end;
  clone->children.reserve(node.children.size());
  for (const auto& child : node.children) {
    clone->children.push_back(CloneAstNode(*child, rebind_from, rebind_to));
  }
  if (!rebind_from.empty() && node.kind == "PathExpression" &&
      !clone->children.empty() &&
      clone->children.front()->kind == "Identifier" &&
      clone->children.front()->detail == rebind_from) {
    clone->children.front()->detail = string(rebind_to);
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
  return detail == "COMMA"   ? JoinType::kCross
         : detail == "LEFT"  ? JoinType::kLeft
         : detail == "RIGHT" ? JoinType::kRight
         : detail == "FULL"  ? JoinType::kFull
                             : JoinType::kInner;
}

StatusOr<Expression> BuildUsingCondition(const Node& using_clause,
                                         StrVec* using_cols, SV error_message) {
  ASSIGN_OR_RETURN(StrVec, cols, CollectIdentifiers(using_clause));
  Expression condition;
  for (const string& col : cols) {
    Expression eq = BinaryExpressionExp(
        ColumnValueExp(col), BinaryOperation::kEquals, ColumnValueExp(col));
    condition = condition
                    ? BinaryExpressionExp(std::move(condition),
                                          BinaryOperation::kAnd, std::move(eq))
                    : std::move(eq);
  }
  if (!condition) {
    return AstStatus(string(error_message));
  }
  *using_cols = std::move(cols);
  return condition;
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

Status ApplyWithClause(const Node& query, SelectStatement* statement) {
  const Node* with = query.Child("WithClause");
  if (with == nullptr) {
    return Status::kSuccess;
  }
  const bool recursive = Lower(with->detail).find("recursive") != kNpos;
  for (const Node* entry : with->Children("WithClauseEntry")) {
    const Node* aliased = entry->Child("AliasedQuery");
    const Node* name =
        aliased != nullptr ? aliased->Child("Identifier") : nullptr;
    const Node* body = aliased != nullptr ? aliased->Child("Query") : nullptr;
    if (name == nullptr || body == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(string, cte_name, Identifier(*name));
    ASSIGN_OR_RETURN(SelectPtr, cte_query, VisitQuery(*body));
    if (recursive) {
      statement->AddRecursiveWithQuery(cte_name, std::move(cte_query));
      RETURN_IF_FAIL(
          ApplyRecursiveDepthFromAliased(statement, *aliased, cte_name));
    } else {
      statement->AddWithQuery(cte_name, std::move(cte_query));
    }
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
  auto folded_or = VisitExpression(node);
  if (strict_offset && !folded_or.HasValue()) {
    return folded_or.GetStatus();
  }
  if (folded_or.HasValue()) {
    Expression folded = folded_or.MoveValue();
    std::optional<Value> constant;
    if (folded && !eval_expr && folded->Type() == TypeTag::kConstantValue) {
      constant = folded->AsConstantValue().GetValue();
    } else if (folded && eval_expr && folded->TouchedColumns().empty() &&
               SafeToReduceEvaluationCount(folded)) {
      RETURN_IF_FAIL(SetFrom(folded->TryEvaluate(Row(), Schema()), &constant));
    } else if (strict_offset) {
      return AstStatus("OFFSET requires a constant integer");
    }
    if (constant.has_value()) {
      if (constant->type == ValueType::kInt64 && !constant->IsNull() &&
          constant->value.int_value >= 0) {
        if (!std::in_range<size_t>(constant->value.int_value)) {
          return AstStatus(range_err);
        }
        return static_cast<size_t>(constant->value.int_value);
      }
      if (strict_offset) {
        return AstStatus("OFFSET requires a non-negative integer");
      }
    }
  }
  return AstStatus(string(clause) +
                   " requires an integer literal in this engine");
}

Status ApplyWrapperLimitOffset(const Node& limit_offset,
                               SelectStatement* statement) {
  if (HasWithTies(limit_offset)) {
    statement->SetWithTies(true);
  }
  if (const Node* limit_node = limit_offset.Child("Limit")) {
    if (const Node* child = FirstChildExcept(*limit_node, {"Location", "Hint"});
        child != nullptr && child->kind != "LimitAll") {
      ASSIGN_OR_RETURN(size_t, lim, ParseWrapperBound(*child, "LIMIT", false));
      statement->SetLimit(lim);
    }
  }
  for (const auto& child : limit_offset.children) {
    if (IsLimitOffsetSkip(child->kind)) {
      continue;
    }
    if (child->kind == "Offset") {
      for (const auto& sub : child->children) {
        if (!IsAstTrivia(sub->kind)) {
          ASSIGN_OR_RETURN(size_t, off,
                           ParseWrapperBound(*sub, "OFFSET", true));
          statement->SetOffset(off);
        }
      }
      continue;
    }
    ASSIGN_OR_RETURN(size_t, off, ParseWrapperBound(*child, "OFFSET", false));
    statement->SetOffset(off);
  }
  return Status::kSuccess;
}

Status ValidateSelectAsProjections(
    const string& message_name,
    const std::vector<std::pair<string, const Node*>>& named,
    NamedVec* projections);

StatusOr<TableSampleSpec> VisitTableSample(const Node& sample_clause) {
  const Node* method_node = sample_clause.Child("Identifier");
  const Node* size_node = sample_clause.Child("SampleSize");
  if (method_node == nullptr || size_node == nullptr) {
    return AstErr("incomplete TABLESAMPLE clause");
  }
  ASSIGN_OR_RETURN(string, raw_method, Identifier(*method_node));
  const string method_name = UpperCopy(raw_method);
  TableSampleSpec sample;
  if (method_name == "BERNOULLI") {
    sample.method = TableSampleMethod::kBernoulli;
  } else if (method_name == "RESERVOIR") {
    sample.method = TableSampleMethod::kReservoir;
  } else if (method_name == "SYSTEM") {
    sample.method = TableSampleMethod::kSystem;
  } else {
    return AstStatus("unsupported TABLESAMPLE method " + method_name);
  }

  // Strip comments (outside single-quoted strings) before detecting the unit.
  string size_text = UpperCopy(SliceSource(size_node));
  for (size_t i = 0; i + 1 < size_text.size();) {
    if (size_text[i] == '\'') {
      const size_t end = size_text.find('\'', i + 1);
      if (end == kNpos) {
        break;
      }
      i = end + 1;
    } else if (size_text[i] == '/' && size_text[i + 1] == '*') {
      const size_t end = size_text.find("*/", i + 2);
      if (end == kNpos) {
        break;
      }
      size_text.erase(i, end + 2 - i);
    } else if (size_text[i] == '-' && size_text[i + 1] == '-') {
      const size_t end = size_text.find('\n', i + 2);
      size_text.erase(i, end == kNpos ? end : end - i);
    } else {
      ++i;
    }
  }
  if (size_text.find("PERCENT") != kNpos) {
    sample.unit = TableSampleUnit::kPercent;
  } else if (size_text.find("ROWS") != kNpos) {
    sample.unit = TableSampleUnit::kRows;
  } else {
    return AstStatus("TABLESAMPLE unit requires the original SQL source");
  }
  if ((sample.method == TableSampleMethod::kReservoir) !=
      (sample.unit == TableSampleUnit::kRows)) {
    return AstStatus("TABLESAMPLE method and unit are incompatible");
  }

  const Node* size_expr =
      FirstChildExcept(*size_node, {"PartitionBy", "Location"});
  if (size_expr == nullptr) {
    return AstStatus("TABLESAMPLE clause has no size");
  }
  RETURN_IF_FAIL(VisitInto(*size_expr, &sample.size));

  if (const Node* partition = size_node->Child("PartitionBy")) {
    if (sample.method != TableSampleMethod::kReservoir) {
      return AstStatus("PARTITION BY is only valid for RESERVOIR TABLESAMPLE");
    }
    auto add_part = [&](const Node& item) -> Status {
      if (item.kind == "Location") {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(PushFrom(VisitExpression(item), &sample.partition_by));
      return Status::kSuccess;
    };
    for (const auto& child : partition->children) {
      if (child->kind == "ExpressionList") {
        for (const auto& item : child->children) {
          RETURN_IF_FAIL(add_part(*item));
        }
      } else {
        RETURN_IF_FAIL(add_part(*child));
      }
    }
    if (sample.partition_by.empty()) {
      return AstStatus("TABLESAMPLE PARTITION BY is empty");
    }
  }

  const Node* suffix = sample_clause.Child("SampleSuffix");
  if (const Node* with_weight = ChildOr(sample_clause, suffix, "WithWeight")) {
    sample.with_weight = true;
    if (const Node* alias = with_weight->Child("Alias")) {
      if (const Node* id = alias->Child("Identifier")) {
        RETURN_IF_FAIL(SetFrom(Identifier(*id), &sample.weight_alias));
      }
    }
  }
  if (sample.weight_alias.empty()) {
    return AstStatus("TABLESAMPLE weight alias is empty");
  }

  if (const Node* repeatable =
          ChildOr(sample_clause, suffix, "RepeatableClause")) {
    const Node* seed = FirstChildExcept(*repeatable, {"Location"});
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
        if (const Node* expr_child =
                FirstChildExcept(*child, {"Location", "Alias"})) {
          RETURN_IF_FAIL(VisitInto(*expr_child, &source.unnest));
        }
        if (source.alias.empty()) {
          RETURN_IF_FAIL(SetFrom(Alias(*child), &source.alias));
        }
      }
      RETURN_IF_FAIL(capture_offset_alias());
      if (source.alias.empty()) {
        source.alias = "unnest";
      }
      return apply_pivot_or_unpivot(std::move(source));
    }
    ASSIGN_OR_RETURN(
        const Node*, path,
        ReqChild(node, "PathExpression", "GoogleSQL AST: table without path"));
    ASSIGN_OR_RETURN(StrVec, path_parts, PathParts(*path));
    if (path_parts.size() > 1) {
      if (node.Child("SampleClause") != nullptr) {
        return AstStatus("TABLESAMPLE is not valid directly on an array path");
      }
      RETURN_IF_FAIL(VisitInto(*path, &source.unnest));
      if (source.alias.empty()) {
        source.alias = path_parts.back();
      }
      RETURN_IF_FAIL(capture_offset_alias());
      return apply_pivot_or_unpivot(std::move(source));
    }
    const string dotted = std::move(path_parts.front());
    source.table = dotted;
    if (source.alias.empty()) {
      source.alias = source.table;
    }
    if (const auto* views = FindViewRegistry(); views != nullptr) {
      const auto found_view = views->find(Lower(dotted));
      const bool shadowed_by_temp_table =
          found_view != views->end() && !found_view->second.is_temp &&
          ActiveTempTableDatabaseId() != 0 &&
          ResolveSessionTempTable(ActiveTempTableDatabaseId(), dotted)
              .has_value();
      if (found_view != views->end() && !shadowed_by_temp_table) {
        if (found_view->second.query == nullptr) {
          string message = "view definition could not be loaded: " + dotted;
          if (!found_view->second.load_error.empty()) {
            message += " (" + found_view->second.load_error + ")";
          }
          return StatusError(StatusCode::kCorrupt, std::move(message));
        }
        const ScopedDepthGuard view_guard(tls_view_expansion_depth,
                                          kMaxViewExpansionDepth);
        if (view_guard.failed()) {
          return AstStatus("view expansion too deep: " + dotted);
        }
        const VisitSourceScope defining_source(found_view->second.source);
        ASSIGN_OR_RETURN(SelectPtr, view_query,
                         VisitQuery(*found_view->second.query));
        source.table.clear();
        source.query = std::move(view_query);
        if (source.alias.empty()) {
          source.alias = Lower(dotted);
        }
      }
    }
  } else if (node.kind == "TVF") {
    ASSIGN_OR_RETURN(
        string, function_name,
        ReqPath(node, "GoogleSQL AST: table function without name"));
    const string lower_fn = Lower(function_name);
    if (lower_fn == "generate_series") {
      if (node.Child("SampleClause") != nullptr) {
        return AstStatus(
            "TABLESAMPLE is not valid directly on a table function");
      }
      static constexpr std::array<SV, 3> kParameters = {"start", "stop",
                                                        "step"};
      std::array<Expression, 3> arguments;
      std::array<bool, 3> bound{false, false, false};
      size_t next_positional = 0;
      const string label = "table function " + function_name;
      for (const Node* argument : node.Children("TVFArgument")) {
        ASSIGN_OR_RETURN(
            ParsedTvfArg, arg,
            ParseTvfArg(*argument, label,
                        label + " has a named argument without a name"));
        size_t idx = 0;
        if (!arg.name.empty()) {
          while (idx < kParameters.size() && kParameters[idx] != arg.name) {
            ++idx;
          }
          if (idx == kParameters.size()) {
            return AstStatus(label + " has no argument named " + arg.name);
          }
        } else {
          idx = next_positional++;
          if (idx >= kParameters.size()) {
            return AstStatus("too many arguments for " + label);
          }
        }
        if (bound[idx]) {
          return AstStatus("duplicate argument " + string(kParameters[idx]) +
                           " for " + label);
        }
        RETURN_IF_FAIL(VisitInto(*arg.value, &arguments[idx]));
        bound[idx] = true;
      }
      if (!bound[0] || !bound[1]) {
        return AstStatus(label + " requires START and STOP arguments");
      }
      ExprVec call_args{std::move(arguments[0]), std::move(arguments[1])};
      if (bound[2]) {
        call_args.push_back(std::move(arguments[2]));
      }
      source.unnest = FunctionCallExp("generate_series", std::move(call_args));
      if (source.alias.empty()) {
        source.alias = "value";
      }
      return apply_pivot_or_unpivot(std::move(source));
    }
    if (lower_fn == "vector_search") {
      if (node.Child("SampleClause") != nullptr) {
        return AstStatus("TABLESAMPLE is not valid directly on VECTOR_SEARCH");
      }
      VectorSearchSpec spec;
      size_t positional = 0;
      bool seen_named = false;
      StrSet seen_params;
      auto extract_string = [](const Node& n) -> StatusOr<string> {
        if (n.kind != "StringLiteral") {
          return AstStatus("VECTOR_SEARCH expected string literal");
        }
        ASSIGN_OR_RETURN(Expression, e, VisitExpression(n));
        if (!e || e->Type() != TypeTag::kConstantValue ||
            e->AsConstantValue().GetValue().type != ValueType::kVarChar) {
          return AstStatus("VECTOR_SEARCH expected string literal");
        }
        return string(e->AsConstantValue().GetValue().value.varchar_value);
      };
      for (const Node* argument : node.Children("TVFArgument")) {
        ASSIGN_OR_RETURN(
            ParsedTvfArg, arg,
            ParseTvfArg(*argument, "VECTOR_SEARCH",
                        "VECTOR_SEARCH named argument without name"));
        const bool is_pos = arg.name.empty();
        if (!is_pos) {
          seen_named = true;
        } else if (seen_named) {
          return AstStatus(
              "VECTOR_SEARCH positional argument cannot follow a named "
              "argument");
        }
        auto claim = [&](const char* canonical) -> Status {
          if (!seen_params.insert(canonical).second) {
            return AstStatus("VECTOR_SEARCH duplicate argument: " +
                             (is_pos ? string(canonical) : arg.name));
          }
          return Status::kSuccess;
        };
        auto set_str = [&](const char* canonical, string* dst) -> Status {
          RETURN_IF_FAIL(claim(canonical));
          ASSIGN_OR_RETURN(string, s, extract_string(*arg.value));
          *dst = std::move(s);
          return Status::kSuccess;
        };
        auto set_expr = [&](const char* canonical, Expression* dst) -> Status {
          RETURN_IF_FAIL(claim(canonical));
          return VisitInto(*arg.value, dst);
        };
        if (arg.name == "base_table" || (is_pos && positional == 0)) {
          RETURN_IF_FAIL(claim("base_table"));
          if (arg.value->kind != "TableClause") {
            return AstStatus(
                "VECTOR_SEARCH first argument must be TABLE <table_name>");
          }
          RETURN_IF_FAIL(SetFrom(
              ReqPath(*arg.value,
                      "VECTOR_SEARCH TABLE argument missing table name"),
              &spec.table));
        } else if (arg.name == "column_to_search" || arg.name == "column" ||
                   (is_pos && positional == 1)) {
          RETURN_IF_FAIL(set_str("column_to_search", &spec.column));
        } else if (arg.name == "query_value" || arg.name == "query" ||
                   (is_pos && positional == 2)) {
          RETURN_IF_FAIL(set_expr("query_value", &spec.query));
        } else if (arg.name == "top_k" || (is_pos && positional == 3)) {
          RETURN_IF_FAIL(set_expr("top_k", &spec.top_k));
        } else if (arg.name == "ef_search" || (is_pos && positional == 4)) {
          RETURN_IF_FAIL(set_expr("ef_search", &spec.ef_search));
        } else if (arg.name == "index_name" || arg.name == "index") {
          RETURN_IF_FAIL(set_str("index_name", &spec.index_name));
        } else if (is_pos) {
          return AstStatus(
              "VECTOR_SEARCH unexpected extra positional argument at "
              "position " +
              std::to_string(positional + 1));
        } else {
          return AstStatus("VECTOR_SEARCH unknown argument: " + arg.name);
        }
        if (is_pos) {
          ++positional;
        }
      }
      if (spec.table.empty() || spec.column.empty() || spec.query == nullptr) {
        return AstStatus(
            "VECTOR_SEARCH requires (TABLE <table>, '<column>', <query>)");
      }
      if (!spec.top_k) {
        spec.top_k = ConstantValueExp(Value(int64_t{10}));
      }
      if (!spec.ef_search) {
        spec.ef_search = ConstantValueExp(Value(int64_t{0}));
      }
      source.table = spec.table;
      source.vector_search = std::move(spec);
      return apply_pivot_or_unpivot(std::move(source));
    }
    const SqlUdf* tvf = FindUdf(lower_fn);
    if (tvf == nullptr) {
      return AstStatus("unknown table function " + function_name);
    }
    if (tvf->body == nullptr) {
      return AstStatus("table function " + function_name + " has no body");
    }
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
      ASSIGN_OR_RETURN(Expression, arg_expr, VisitExpression(*expr_node));
      StatusOr<Value> constant = ContainsNonImmutableCall(arg_expr)
                                     ? StatusOr<Value>(Status::kInvalidArgument)
                                     : arg_expr->TryEvaluate(Row(), Schema());
      if (!constant.HasValue()) {
        return AstStatus("table function arguments must be constant: " +
                         function_name);
      }
      bindings[tvf->parameters[arg_index++].first] =
          ConstantValueExp(constant.MoveValue());
    }
    for (; arg_index < tvf->parameters.size(); ++arg_index) {
      const auto& default_expr = tvf->default_values[arg_index];
      if (default_expr == nullptr) {
        return AstStatus("missing argument " +
                         tvf->parameters[arg_index].first +
                         " for table function " + function_name);
      }
      const VisitSourceScope defining_source(tvf->table_function_source);
      ASSIGN_OR_RETURN(Expression, def_expr, VisitExpression(*default_expr));
      StatusOr<Value> constant = def_expr->TryEvaluate(Row(), Schema());
      if (!constant.HasValue()) {
        return AstStatus("table function DEFAULT arguments must be constant: " +
                         function_name);
      }
      bindings[tvf->parameters[arg_index].first] =
          ConstantValueExp(constant.MoveValue());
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
    if (source.alias.empty()) {
      source.alias = lower_fn;
    }
    source.query = SubstituteInSelect(*body_stmt, bindings);
  } else if (node.kind == "TableSubquery") {
    ASSIGN_OR_RETURN(
        const Node*, query,
        ReqChild(node, "Query", "GoogleSQL AST: table subquery missing query"));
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

  RETURN_IF_FAIL(SetFrom(apply_pivot_or_unpivot(std::move(source)), &source));
  if (const Node* sample = node.Child("SampleClause")) {
    RETURN_IF_FAIL(SetFrom(VisitTableSample(*sample), &source.sample));
  }
  return source;
}

Status AppendSources(const Node& node, JoinType incoming, Expression condition,
                     std::vector<SelectSource>* sources) {
  if (node.kind == "ParenthesizedJoin") {
    if (node.Child("SampleClause") != nullptr) {
      return AstStatus("TABLESAMPLE on a parenthesized JOIN is not supported");
    }
    ASSIGN_OR_RETURN(
        const Node*, nested,
        ReqChild(node, "Join", "GoogleSQL AST: empty parenthesized join"));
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
  for (const auto& child : node.children) {
    if (child->kind == "TablePathExpression" ||
        child->kind == "TableSubquery" || child->kind == "Join" ||
        child->kind == "ParenthesizedJoin" || child->kind == "TVF") {
      operands.push_back(child.get());
    } else if (child->kind == "OnClause") {
      on = child.get();
    } else if (using_clause == nullptr && child->kind.starts_with("Using")) {
      using_clause = child.get();
    }
  }
  if (operands.size() != 2) {
    return AstErr("join arity");
  }
  if (node.detail.starts_with("NATURAL")) {
    return AstErr("unsupported NATURAL join");
  }
  RETURN_IF_FAIL(
      AppendSources(*operands[0], incoming, std::move(condition), sources));
  Expression join_expr;
  StrVec using_columns;
  if (on != nullptr && !on->children.empty()) {
    RETURN_IF_FAIL(VisitInto(*on->children[0], &join_expr));
  } else if (using_clause != nullptr) {
    RETURN_IF_FAIL(SetFrom(
        BuildUsingCondition(*using_clause, &using_columns,
                            "GoogleSQL AST: unsupported join USING clause"),
        &join_expr));
  }
  const size_t right_idx = sources->size();
  RETURN_IF_FAIL(AppendSources(*operands[1], ParseJoinType(node.detail),
                               std::move(join_expr), sources));
  if (!using_columns.empty() && right_idx < sources->size()) {
    (*sources)[right_idx].using_columns = std::move(using_columns);
  }
  return Status::kSuccess;
}

SelectPtr WrapPipeInput(SelectPtr input, string alias) {
  auto wrapper = std::make_shared<SelectStatement>();
  SelectSource source;
  source.query = std::move(input);
  source.alias = std::move(alias);
  source.join_type = JoinType::kCross;
  wrapper->SetSources({std::move(source)});
  wrapper->SetSelectList({NamedExpression{"*", ColumnValueExp("*")}});
  return wrapper;
}

StatusOr<NamedExpression> VisitNamedSelectExpr(const Node& column,
                                               const Node& expr_node, SV err) {
  ASSIGN_OR_RETURN(Expression, expr, VisitExpression(expr_node));
  if (!expr) {
    return AstStatus(string(err));
  }
  ASSIGN_OR_RETURN(string, name, Alias(column));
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
    RETURN_IF_FAIL(PushFrom(
        VisitNamedSelectExpr(*column, *expr_node,
                             "GoogleSQL AST: missing pipe SELECT expression"),
        &items));
  }
  if (items.empty()) {
    return AstErr("empty pipe select list");
  }
  return items;
}

StatusOr<NamedVec> ResolvePipeInputItems(const SelectPtr& input,
                                         const string& wrapper_alias,
                                         int depth) {
  if (depth > 64 || !input || input->Sources().size() != 1) {
    return AstStatus(
        "pipe set operation over this input shape is not supported");
  }
  NamedVec items;
  for (const NamedExpression& item : input->SelectList()) {
    if (IsUnexpandedStar(item.expression)) {
      const SelectSource& source = input->Sources().front();
      if (!source.query || source.alias.empty()) {
        return AstStatus(
            "pipe set operation over this input shape is not supported");
      }
      ASSIGN_OR_RETURN(
          NamedVec, expanded,
          ResolvePipeInputItems(source.query, source.alias, depth + 1));
      for (NamedExpression& sub : expanded) {
        items.push_back(std::move(sub));
      }
      continue;
    }
    string name = ProjectionOutputName(item);
    if (name.empty()) {
      return AstStatus(
          "pipe set operation needs named input columns; alias the pipe "
          "AGGREGATE / SELECT items first");
    }
    Expression col = ColumnValueExp(ColumnName(wrapper_alias, name));
    items.emplace_back(std::move(name), std::move(col));
  }
  if (items.empty()) {
    return AstStatus("pipe set operation over an empty input");
  }
  return items;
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

StatusOr<uint64_t> ParsePipeOffset(const Node& operand) {
  RETURN_IF_FAIL(ValidateSelectLimitOperand(operand, "OFFSET"));
  if (operand.kind == "IntLiteral") {
    return ParseUnsignedLiteral(operand);
  }
  const auto folded = VisitExpression(operand);
  if (folded.HasValue() && folded.Value() &&
      folded.Value()->Type() == TypeTag::kConstantValue) {
    const Value& constant = folded.Value()->AsConstantValue().GetValue();
    if (constant.IsNull()) {
      return AstStatus("OFFSET must not be NULL");
    }
    if (constant.type == ValueType::kInt64) {
      if (!constant.IsUnsigned() && constant.value.int_value < 0) {
        return AstStatus("OFFSET must be non-negative");
      }
      return static_cast<uint64_t>(constant.value.int_value);
    }
  }
  return AstStatus("OFFSET requires an integer literal in this engine");
}

StatusOr<SelectPtr> FoldPipeOperators(const Node& query, SelectPtr statement) {
  size_t pipe_index = 0;
  string input_name;
  if (!statement->Sources().empty()) {
    const SelectSource& first = statement->Sources().front();
    input_name = first.alias.empty() ? first.table : first.alias;
  }
  string pending_alias;
  auto wrapper_alias = [&]() {
    return pending_alias.empty() ? "$pipe" + std::to_string(pipe_index)
                                 : std::exchange(pending_alias, string{});
  };
  for (const auto& child : query.children) {
    if (!child->kind.starts_with("Pipe")) {
      continue;
    }
    const Node& pipe = *child;
    if (pipe.kind == "PipeAs") {
      const Node* alias = pipe.Child("Alias");
      const Node* id = alias != nullptr ? alias->Child("Identifier") : nullptr;
      if (id == nullptr) {
        id = pipe.Child("Identifier");
      }
      if (id == nullptr) {
        return AstErr("pipe AS without a name");
      }
      RETURN_IF_FAIL(SetFrom(Identifier(*id), &pending_alias));
      ++pipe_index;
      continue;
    }
    auto wrapper = WrapPipeInput(statement, wrapper_alias());
    bool update_input_name = true;
    if (pipe.kind == "PipeWhere") {
      const Node* where = pipe.Child("WhereClause");
      if (where == nullptr || where->children.empty()) {
        return AstErr("pipe WHERE without a predicate");
      }
      ASSIGN_OR_RETURN(Expression, pred,
                       VisitExpression(*where->children.front()));
      wrapper->SetWhereClause(std::move(pred));
    } else if (pipe.kind == "PipeSelect" || pipe.kind == "PipeAggregate") {
      const Node* select_node = pipe.Child("Select");
      if (select_node == nullptr) {
        select_node = &pipe;
      }
      ASSIGN_OR_RETURN(const Node*, select_list,
                       ReqChild(*select_node, "SelectList",
                                "GoogleSQL AST: pipe select without a list"));
      ASSIGN_OR_RETURN(NamedVec, items, VisitPipeSelectList(*select_list));
      if (Contains(UpperCopy(select_node->detail), "DISTINCT")) {
        wrapper->SetDistinct(true);
      }
      wrapper->SetSelectList(std::move(items));
      if (const Node* group = pipe.kind == "PipeAggregate"
                                  ? select_node->Child("GroupBy")
                                  : nullptr) {
        const auto group_items = group->Children("GroupingItem");
        ExprVec keys;
        keys.reserve(group_items.size());
        for (const Node* item : group_items) {
          if (item->Child("GroupingSetList") != nullptr ||
              item->Child("Rollup") != nullptr ||
              item->Child("Cube") != nullptr) {
            return AstStatus(
                "GROUPING SETS / ROLLUP / CUBE inside pipe AGGREGATE is "
                "not supported");
          }
          if (const Node* key_node = FirstChildExcept(*item, {"Location"})) {
            RETURN_IF_FAIL(PushFrom(VisitExpression(*key_node), &keys));
          }
        }
        if (!keys.empty()) {
          wrapper->SetGroupBy(std::move(keys));
        }
      }
    } else if (pipe.kind == "PipeOrderBy") {
      ASSIGN_OR_RETURN(const Node*, order,
                       ReqChild(pipe, "OrderBy",
                                "GoogleSQL AST: pipe ORDER BY without keys"));
      ASSIGN_OR_RETURN(std::vector<OrderTerm>, terms,
                       ParseSelectOrderBy(*order));
      wrapper->SetOrderBy(std::move(terms));
    } else if (pipe.kind == "PipeLimitOffset") {
      ASSIGN_OR_RETURN(const Node*, limit_offset,
                       ReqChild(pipe, "LimitOffset",
                                "GoogleSQL AST: pipe LIMIT without a clause"));
      if (const Node* limit_node = limit_offset->Child("Limit")) {
        if (const Node* sub =
                FirstChildExcept(*limit_node, {"Location", "Hint"});
            sub != nullptr && sub->kind != "LimitAll") {
          ASSIGN_OR_RETURN(size_t, lim,
                           ParseWrapperBound(*sub, "pipe LIMIT", false,
                                             /*eval_expr=*/false));
          wrapper->SetLimit(lim);
        }
      }
      size_t offset = 0;
      bool has_offset = false;
      for (const auto& sub : limit_offset->children) {
        if (IsLimitOffsetSkip(sub->kind)) {
          continue;
        }
        if (has_offset) {
          return AstStatus("pipe OFFSET accepts one operand");
        }
        has_offset = true;
        const Node* operand = sub.get();
        if (sub->kind == "Offset") {
          operand = nullptr;
          for (const auto& inner : sub->children) {
            if (IsTriviaOrHint(inner->kind)) {
              continue;
            }
            if (operand != nullptr) {
              return AstStatus("pipe OFFSET accepts one operand");
            }
            operand = inner.get();
          }
        }
        if (operand == nullptr) {
          return AstStatus("pipe OFFSET requires an operand");
        }
        ASSIGN_OR_RETURN(uint64_t, parsed_offset, ParsePipeOffset(*operand));
        if (std::cmp_greater(parsed_offset,
                             std::numeric_limits<size_t>::max())) {
          return AstStatus("OFFSET exceeds the supported range");
        }
        offset = static_cast<size_t>(parsed_offset);
      }
      wrapper->SetOffset(offset);
    } else if (pipe.kind == "PipeJoin") {
      ASSIGN_OR_RETURN(
          const Node*, join,
          ReqChild(pipe, "Join",
                   "GoogleSQL AST: pipe JOIN without a join node"));
      if (join->detail.starts_with("NATURAL")) {
        return AstErr("unsupported NATURAL pipe join");
      }
      const Node* rhs = nullptr;
      const Node* on = nullptr;
      const Node* using_clause = nullptr;
      for (const auto& sub : join->children) {
        if (sub->kind == "Location" || sub->kind == "PipeJoinLhsPlaceholder") {
          continue;
        }
        if (sub->kind == "OnClause") {
          on = sub.get();
        } else if (using_clause == nullptr && sub->kind.starts_with("Using")) {
          using_clause = sub.get();
        } else if (rhs == nullptr) {
          rhs = sub.get();
        }
      }
      if (rhs == nullptr || rhs->kind != "TablePathExpression") {
        return AstStatus("pipe JOIN supports plain table references only");
      }
      Expression condition;
      StrVec using_columns;
      if (on != nullptr && !on->children.empty()) {
        auto rebound = CloneAstNode(*on->children.front(), input_name,
                                    wrapper->Sources().front().alias);
        RETURN_IF_FAIL(VisitInto(*rebound, &condition));
      } else if (using_clause != nullptr) {
        RETURN_IF_FAIL(
            SetFrom(BuildUsingCondition(
                        *using_clause, &using_columns,
                        "GoogleSQL AST: unsupported pipe join USING clause"),
                    &condition));
      }
      ASSIGN_OR_RETURN(SelectSource, rhs_src,
                       VisitTableSource(*rhs, ParseJoinType(join->detail),
                                        std::move(condition)));
      rhs_src.using_columns = std::move(using_columns);
      std::vector<SelectSource> wrapper_sources = wrapper->Sources();
      wrapper_sources.push_back(std::move(rhs_src));
      wrapper->SetSources(std::move(wrapper_sources));
    } else if (pipe.kind == "PipeSetOperation") {
      const auto operands = CollectSetOpOperands(pipe);
      if (operands.size() != 1) {
        return AstStatus(
            "pipe set operations combine the pipe input with one operand");
      }
      SetOperationKind kind = SetOperationKind::kUnionAll;
      SetOperationMatch match;
      if (const Node* metadata = pipe.Child("SetOperationMetadata")) {
        ASSIGN_OR_RETURN(SetOpMeta, parsed,
                         ParseSetOpMetadata(*metadata, false));
        if (parsed.has_value()) {
          kind = parsed->first;
          match = std::move(parsed->second);
        }
      }
      ASSIGN_OR_RETURN(SelectPtr, branch, VisitQuery(*operands[0]));
      ASSIGN_OR_RETURN(NamedVec, items,
                       ResolvePipeInputItems(
                           statement, wrapper->Sources().front().alias, 0));
      wrapper->SetSelectList(std::move(items));
      wrapper->AddSetOperation(kind, std::move(branch), std::move(match));
      wrapper->SetExplicitMatches(true);
      update_input_name = false;
    } else if (pipe.kind == "PipeDrop" || pipe.kind == "PipeRename" ||
               pipe.kind == "PipeSet" || pipe.kind == "PipeExtend" ||
               pipe.kind == "PipeCall" || pipe.kind == "PipePivot" ||
               pipe.kind == "PipeTablesample") {
      return AstStatus("pipe operator " + pipe.kind.substr(4) +
                       " is parsed but not supported yet");
    } else {
      return AstErr("unsupported pipe operator " + pipe.kind);
    }
    if (update_input_name) {
      input_name = wrapper->Sources().front().alias;
    }
    statement = std::move(wrapper);
    ++pipe_index;
  }
  return statement;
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

// 64-shard session registry: scope 0 stays thread-local for CLI/tests; named
// scopes live in a shared map with a per-thread pin to survive concurrent
// disconnect erasure until SetUdfSessionScope / Erase clears the pin.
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
      if (create && !def.has_value()) {
        def.emplace();
      }
      return def.has_value() ? &*def : nullptr;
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
    Pinned& pinned = ThreadPinned();
    pinned.scope = scope;
    pinned.entry = std::move(entry);
    return pinned.entry.get();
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
    Pinned& pinned = ThreadPinned();
    pinned.entry.reset();
    pinned.scope = 0;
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
      const auto raw_entries = with->Children("WithClauseEntry");
      std::vector<std::pair<const Node*, string>> entries;
      entries.reserve(raw_entries.size());
      StrSet newly_added;
      const ScopeExit cleanup([&] {
        for (const string& name : newly_added) {
          shadowed_ctes->erase(name);
        }
      });
      for (const Node* entry : raw_entries) {
        string cte_name;
        if (const Node* aliased = entry->Child("AliasedQuery")) {
          if (const Node* id = aliased->Child("Identifier")) {
            if (auto parsed = Identifier(*id); parsed.HasValue()) {
              cte_name = Lower(parsed.Value());
            }
          }
        }
        if (!cte_name.empty() && shadowed_ctes->insert(cte_name).second) {
          newly_added.insert(cte_name);
        }
        entries.emplace_back(entry, std::move(cte_name));
      }
      for (const auto& [entry, cte_name] : entries) {
        // Non-recursive CTEs are not visible inside their own definition.
        const bool unshadow =
            !recursive && !cte_name.empty() && newly_added.contains(cte_name);
        if (unshadow) {
          shadowed_ctes->erase(cte_name);
        }
        auto hit = FirstUnshadowedTableRef(*entry, shadowed_ctes, pred);
        if (unshadow) {
          shadowed_ctes->insert(cte_name);
        }
        if (hit.has_value()) {
          return hit;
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
  if (node.kind == "TablePathExpression") {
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
  if (node.kind == "Offset" || node.kind == "Limit" ||
      node.kind == "ExpressionList" || node.kind == "Expression") {
    for (const auto& sub : node.children) {
      if (auto found = FoldLimitInt(*sub)) {
        return found;
      }
    }
    return std::nullopt;
  }
  auto folded_or = VisitExpression(node);
  if (!folded_or.HasValue() || !folded_or.Value()) {
    return std::nullopt;
  }
  Expression folded = folded_or.MoveValue();
  Value constant;
  if (folded->Type() == TypeTag::kConstantValue) {
    constant = folded->AsConstantValue().GetValue();
  } else if (folded->TouchedColumns().empty()) {
    StatusOr<Value> evaluated = folded->TryEvaluate(Row(), Schema());
    if (!evaluated.HasValue()) {
      return std::nullopt;
    }
    constant = evaluated.MoveValue();
  } else {
    return std::nullopt;
  }
  return (constant.type == ValueType::kInt64 && !constant.IsNull())
             ? std::optional<int64_t>(constant.value.int_value)
             : std::nullopt;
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
  static const StrSet kRewrittenBeforeRegistry = {
      "ucase",        "lcase",          "median",         "array_transform",
      "array_filter", "array_includes", "generate_series"};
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
        if (!kRewrittenBeforeRegistry.contains(lowered) &&
            FindUdf(lowered) != nullptr) {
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

void PurgeUdfSessionDefinitions(uint64_t session_id) {
  UdfReg::Erase(session_id);
}

StatusOr<SelectPtr> VisitQuery(const Node& query) {
  const Node* select =
      (query.kind == "Select") ? &query : query.Child("Select");
  if (select == nullptr) {
    const Node* set_op =
        (query.kind == "SetOperation") ? &query : query.Child("SetOperation");
    if (set_op != nullptr) {
      const auto operands = CollectSetOpOperands(*set_op);
      if (!operands.empty()) {
        ASSIGN_OR_RETURN(SelectPtr, first_stmt, VisitQuery(*operands[0]));
        bool union_by_name = false;
        std::vector<SetOperationKind> per_pair;
        std::vector<SetOperationMatch> per_pair_match;
        per_pair.reserve(operands.size());
        per_pair_match.reserve(operands.size());
        const string set_detail = UpperCopy(set_op->detail);
        const SetOperationKind head_kind =
            ParseSetOpKind(set_detail, set_detail);
        if (const Node* metadata_list =
                set_op->Child("SetOperationMetadataList")) {
          for (const Node* metadata :
               metadata_list->Children("SetOperationMetadata")) {
            ASSIGN_OR_RETURN(SetOpMeta, parsed,
                             ParseSetOpMetadata(*metadata, true));
            if (!parsed.has_value()) {
              continue;
            }
            auto& [kind, match] = *parsed;
            per_pair.push_back(kind);
            union_by_name = union_by_name || match.by_name ||
                            match.corresponding || !match.columns.empty();
            per_pair_match.push_back(std::move(match));
          }
        }
        while (per_pair.size() + 1 < operands.size()) {
          per_pair.push_back(head_kind);
        }
        if (set_detail.find("DISTINCT") != kNpos) {
          first_stmt->MarkUnionDistinct(union_by_name);
        }
        const auto first_operand =
            std::make_shared<SelectStatement>(*first_stmt);
        std::vector<SelectPtr> branches;
        branches.reserve(operands.size() - 1);
        for (size_t i = 1; i < operands.size(); ++i) {
          const SetOperationKind kind =
              i - 1 < per_pair.size() ? per_pair[i - 1] : head_kind;
          ASSIGN_OR_RETURN(SelectPtr, branch, VisitQuery(*operands[i]));
          const SetOperationMatch match = i - 1 < per_pair_match.size()
                                              ? per_pair_match[i - 1]
                                              : SetOperationMatch{};
          branches.push_back(branch);
          first_stmt->AddSetOperation(kind, std::move(branch), match);
        }
        first_stmt->SetExplicitMatches(true);
        const auto needs_scope = [](const SelectStatement& operand) {
          return operand.GetSetOperationTree() != nullptr ||
                 !operand.UnionAll().empty() || operand.HasLimit() ||
                 operand.Offset() != 0 || !operand.OrderBy().empty() ||
                 operand.WithTies();
        };
        const bool has_grouped_operand =
            needs_scope(*first_operand) ||
            std::ranges::any_of(branches, [&](const auto& b) {
              return b != nullptr && needs_scope(*b);
            });
        first_stmt->SetLimit(std::nullopt);
        first_stmt->SetOffset(0);
        first_stmt->SetOrderBy({});
        first_stmt->SetWithTies(false);
        auto tree = std::make_shared<SetOperationTree>();
        tree->first = first_operand;
        tree->branches = std::move(branches);
        tree->kinds = per_pair;
        tree->matches = std::move(per_pair_match);
        tree->grouped = has_grouped_operand;
        first_stmt->SetSetOperationTree(std::move(tree));
        return FinishQueryWrapper(query, std::move(first_stmt));
      }
    }
    if (const Node* inner_query = query.Child("Query")) {
      ASSIGN_OR_RETURN(SelectPtr, nested, VisitQuery(*inner_query));
      if ((query.Child("OrderBy") != nullptr ||
           query.Child("LimitOffset") != nullptr) &&
          (nested->HasLimit() || nested->Offset() > 0 || nested->WithTies())) {
        nested = WrapPipeInput(std::move(nested), "__paren");
      }
      return FinishQueryWrapper(query, std::move(nested));
    }
    if (const Node* from_query = query.Child("FromQuery")) {
      if (const Node* from_clause = from_query->Child("FromClause")) {
        std::vector<SelectSource> sources;
        bool sources_ok = true;
        for (const auto& child : from_clause->children) {
          if (IsTriviaOrHint(child->kind)) {
            continue;
          }
          if (AppendSources(*child, JoinType::kCross, Expression{}, &sources) !=
              Status::kSuccess) {
            sources_ok = false;
            break;
          }
        }
        if (sources_ok && !sources.empty()) {
          auto base = std::make_shared<SelectStatement>();
          base->SetSources(std::move(sources));
          base->SetSelectList({NamedExpression{"*", ColumnValueExp("*")}});
          return FoldPipeOperators(query, std::move(base));
        }
      }
    }
    return AstErr("query without SELECT");
  }

  ASSIGN_OR_RETURN(
      const Node*, select_list,
      ReqChild(*select, "SelectList", "GoogleSQL AST: SELECT without list"));

  std::unordered_map<string, NamedWindowParts> prev_windows;
  prev_windows.swap(t_named_windows);
  const ScopeExit restore_windows([&] { t_named_windows.swap(prev_windows); });
  if (const Node* window_clause = ChildOr(*select, &query, "WindowClause")) {
    for (const Node* def : window_clause->Children("WindowDefinition")) {
      const Node* name_node = def->Child("Identifier");
      const Node* spec = def->Child("WindowSpecification");
      if (name_node == nullptr || spec == nullptr) {
        continue;
      }
      ASSIGN_OR_RETURN(NamedWindowParts, parts,
                       ParseWindowSpecification(*spec));
      ASSIGN_OR_RETURN(string, win_name, Identifier(*name_node));
      if (!t_named_windows.emplace(Lower(win_name), std::move(parts)).second) {
        return AstStatus("duplicate named window: " + win_name);
      }
    }
  }

  StrSet bound_names;
  if (!t_udf_frames.empty()) {
    if (const Node* from_clause = select->Child("FromClause")) {
      for (const auto& child : from_clause->children) {
        CollectFromBoundNames(*child, &bound_names);
      }
    }
  }
  t_udf_bound_masks.push_back(std::move(bound_names));
  const ScopeExit pop_bound_mask([] {
    if (!t_udf_bound_masks.empty()) {
      t_udf_bound_masks.pop_back();
    }
  });

  const auto select_cols = select_list->Children("SelectColumn");
  NamedVec projections;
  std::vector<const Node*> projection_nodes;
  projections.reserve(select_cols.size());
  projection_nodes.reserve(select_cols.size());
  for (const Node* column : select_cols) {
    const Node* expr_node = FirstChildExcept(*column, {"Alias"});
    if (expr_node == nullptr) {
      return AstErr("empty column");
    }
    if (expr_node->kind == "DotStar" &&
        expr_node->Child("PathExpression") == nullptr) {
      ASSIGN_OR_RETURN(const Node*, call,
                       ReqChild(*expr_node, "FunctionCall",
                                "GoogleSQL AST: malformed DotStar"));
      ASSIGN_OR_RETURN(Expression, base, VisitExpression(*call));
      const auto fields = StructProjectionFields(base);
      if (!fields) {
        return AstErr(
            "cannot infer fields for function result .* "
            "expansion");
      }
      for (const string& field : *fields) {
        Expression projected;
        if (base->Type() == TypeTag::kFunctionCallExp &&
            base->AsFunctionCallExpression().FuncName() == "__struct_json__") {
          const auto& sargs = base->AsFunctionCallExpression().Args();
          for (size_t si = 0; si + 2 < sargs.size(); si += 3) {
            if (!sargs[si] || sargs[si]->Type() != TypeTag::kConstantValue ||
                !sargs[si + 1] || !sargs[si + 2] ||
                sargs[si + 2]->Type() != TypeTag::kConstantValue) {
              continue;
            }
            const SV key =
                sargs[si]->AsConstantValue().GetValue().AsStringView();
            if (!IdentifierEquals(key, field)) {
              continue;
            }
            const int64_t flag =
                sargs[si + 2]->AsConstantValue().GetValue().value.int_value;
            Value parsed;
            if (sargs[si + 1]->Type() == TypeTag::kConstantValue && flag == 0 &&
                JsonTextToValue(
                    sargs[si + 1]->AsConstantValue().GetValue().AsStringView(),
                    &parsed)) {
              projected = ConstantValueExp(parsed);
            } else {
              projected = sargs[si + 1];
            }
            break;
          }
        }
        if (!projected) {
          projected =
              FunctionCallExp("__get_field_safe",
                              {base, ConstantValueExp(Value(string(field)))});
        }
        projections.emplace_back(field, std::move(projected));
        projection_nodes.push_back(expr_node);
      }
      continue;
    }
    if (expr_node->kind == "StarWithModifiers" ||
        expr_node->kind == "DotStarWithModifiers") {
      const Node* star_path = nullptr;
      if (expr_node->kind == "DotStarWithModifiers") {
        RETURN_IF_FAIL(
            SetFrom(ReqChild(*expr_node, "PathExpression",
                             "GoogleSQL AST: malformed DotStarWithModifiers"),
                    &star_path));
      }
      ASSIGN_OR_RETURN(const Node*, star_modifiers,
                       ReqChild(*expr_node, "StarModifiers",
                                "GoogleSQL AST: malformed " + expr_node->kind));
      ASSIGN_OR_RETURN(string, star_alias, Alias(*column));
      if (!star_alias.empty()) {
        return AstErr("a star with EXCEPT/REPLACE cannot take an alias");
      }
      Expression star_expr = ColumnValueExp("*");
      if (star_path != nullptr) {
        ASSIGN_OR_RETURN(string, prefix, Path(*star_path));
        star_expr = ColumnValueExp(ColumnName(std::move(prefix), "*"));
      }
      auto modifiers = std::make_shared<StarModifiers>();
      StrSet seen_except;
      StrSet seen_replace;
      for (const Node* except_list :
           star_modifiers->Children("StarExceptList")) {
        for (const Node* list : except_list->Children("ExpressionList")) {
          for (const auto& entry : list->children) {
            if (entry->kind != "Identifier" &&
                entry->kind != "PathExpression") {
              return AstErr("EXCEPT entries must be column names");
            }
            ASSIGN_OR_RETURN(string, entry_name,
                             entry->kind == "Identifier" ? Identifier(*entry)
                                                         : Path(*entry));
            if (!seen_except.insert(Lower(entry_name)).second) {
              return AstErr("duplicate column in EXCEPT list: " + entry_name);
            }
            modifiers->except_columns.push_back(std::move(entry_name));
          }
        }
      }
      for (const Node* replace : star_modifiers->Children("StarReplaceItem")) {
        if (replace->children.size() != 2) {
          return AstErr("malformed REPLACE item");
        }
        const Node* value_node = replace->children[0].get();
        const Node* name_node = replace->children[1].get();
        if (name_node->kind != "Identifier") {
          std::swap(value_node, name_node);
        }
        if (name_node->kind != "Identifier") {
          return AstErr("malformed REPLACE item");
        }
        ASSIGN_OR_RETURN(Expression, replace_expr,
                         VisitExpression(*value_node));
        ASSIGN_OR_RETURN(string, replace_name, Identifier(*name_node));
        if (!seen_replace.insert(Lower(replace_name)).second) {
          return AstErr("duplicate column in REPLACE list: " + replace_name);
        }
        modifiers->replace_items.push_back(
            StarReplaceItem{.column = std::move(replace_name),
                            .expression = std::move(replace_expr)});
      }
      NamedExpression star_item{"*", std::move(star_expr)};
      star_item.star_modifiers = std::move(modifiers);
      projections.push_back(std::move(star_item));
      projection_nodes.push_back(expr_node);
      continue;
    }
    RETURN_IF_FAIL(PushFrom(
        VisitNamedSelectExpr(*column, *expr_node,
                             "GoogleSQL AST: missing SELECT expression"),
        &projections));
    projection_nodes.push_back(expr_node);
  }

  const string upper_select_detail = UpperCopy(select->detail);
  const Node* select_as = select->Child("SelectAs");
  const string upper_as_detail =
      select_as != nullptr ? UpperCopy(select_as->detail) : string{};
  const bool is_as_struct = Contains(upper_as_detail, "STRUCT") ||
                            select->Child("AsStruct") != nullptr;
  const bool as_value = Contains(upper_as_detail, "VALUE");
  if (as_value && projections.size() != 1) {
    return AstStatus("SELECT AS VALUE requires exactly one expression");
  }
  const bool selects_value_table_star =
      !as_value && projections.size() == 1 && projection_nodes.size() == 1 &&
      projection_nodes.front()->kind == "DotStar" &&
      projections.front().expression->Type() == TypeTag::kColumnValue &&
      projections.front().expression->AsColumnValue().GetColumnName().name ==
          "*";
  if (as_value || (selects_value_table_star && !is_as_struct)) {
    projections.front().expression = FunctionCallExp(
        "__value_table_value", {projections.front().expression});
  }
  if (!is_as_struct && !as_value && select_as != nullptr) {
    if (const Node* as_path = select_as->Child("PathExpression")) {
      const size_t count =
          std::min(projections.size(), projection_nodes.size());
      std::vector<std::pair<string, const Node*>> named;
      named.reserve(count);
      for (size_t i = 0; i < count; ++i) {
        named.emplace_back(projections[i].name, projection_nodes[i]);
      }
      ASSIGN_OR_RETURN(string, msg_name, Path(*as_path));
      RETURN_IF_FAIL(
          ValidateSelectAsProjections(msg_name, named, &projections));
    }
  }
  if (!is_as_struct && !as_value &&
      (select_as != nullptr ||
       (upper_select_detail.find("AS_MODE=") != kNpos &&
        upper_select_detail.find("AS_MODE=VALUE") == kNpos))) {
    string type_name;
    if (select_as != nullptr) {
      for (const auto& child : select_as->children) {
        if (child->kind == "PathExpression" || child->kind == "SimpleType") {
          ASSIGN_OR_RETURN(string, candidate,
                           child->kind == "PathExpression"
                               ? Path(*child)
                               : SqlTypeFromAst(*child));
          string collapsed = StripBackticksAndCollapseSpaces(candidate);
          if (!collapsed.empty()) {
            type_name = std::move(collapsed);
            break;
          }
        }
      }
    }
    auto slice_attr = [](const string& text, size_t start) {
      const size_t end = text.find_first_of(", ", start);
      return text.substr(start, end == kNpos ? kNpos : end - start);
    };
    if (type_name.empty()) {
      if (const size_t mode = upper_select_detail.find("AS_MODE=");
          mode != kNpos) {
        type_name = slice_attr(select->detail, mode + 8);
      } else if (select_as != nullptr && select_as->detail.size() > 5) {
        if (const size_t eq = select_as->detail.find("path="); eq != kNpos) {
          type_name = slice_attr(select_as->detail, eq + 5);
        }
      }
    }
    if (!type_name.empty()) {
      if (selects_value_table_star) {
        projections = {NamedExpression(
            "", FunctionCallExp("__value_table_proto",
                                {ConstantValueExp(Value(std::move(type_name))),
                                 projections.front().expression}))};
      } else {
        const size_t count =
            std::min(projections.size(), projection_nodes.size());
        ExprVec args;
        args.reserve(1 + (2 * count));
        args.emplace_back(ConstantValueExp(Value(std::move(type_name))));
        for (size_t i = 0; i < count; ++i) {
          string fname = projections[i].name.empty()
                             ? ("f" + std::to_string(i + 1))
                             : projections[i].name;
          const Node& val_node = *projection_nodes[i];
          args.push_back(val_node.kind == "BooleanLiteral"
                             ? BoolLiteralStringExpr(val_node.detail)
                             : projections[i].expression);
          args.emplace_back(ConstantValueExp(Value(std::move(fname))));
        }
        projections = {NamedExpression(
            "", FunctionCallExp("__proto_new", std::move(args)))};
      }
    }
  }

  std::vector<SelectSource> sources;
  StrVec tables;
  if (const Node* from = select->Child("FromClause")) {
    for (const auto& child : from->children) {
      RETURN_IF_FAIL(
          AppendSources(*child, JoinType::kCross, nullptr, &sources));
    }
    tables.reserve(sources.size());
    for (const SelectSource& source : sources) {
      if (!source.table.empty()) {
        tables.push_back(source.alias.empty() ? source.table : source.alias);
      }
    }
  }

  Expression where;
  RETURN_IF_FAIL(VisitFirstChild(select->Child("WhereClause"), &where));

  std::vector<OrderTerm> order_by;
  if (const Node* order = query.Child("OrderBy")) {
    for (const Node* term : order->Children("OrderingExpression")) {
      ASSIGN_OR_RETURN(WindowOrderTerm, parsed, ParseOrderingTerm(term));
      if (!parsed.expression) {
        continue;
      }
      std::optional<int64_t> ordinal_opt;
      std::optional<string> collated_spec;
      if (parsed.expression->Type() == TypeTag::kConstantValue) {
        const Value& val = parsed.expression->AsConstantValue().GetValue();
        if (val.type == ValueType::kInt64 && val.value.int_value >= 0) {
          ordinal_opt = val.value.int_value;
        }
      } else if (const auto collated = AsCollatedOrdinal(parsed.expression)) {
        ordinal_opt = collated->ordinal;
        collated_spec = collated->spec;
      }
      if (ordinal_opt.has_value()) {
        if (!HasUnexpandedStar(projections)) {
          if (*ordinal_opt < 1 ||
              static_cast<size_t>(*ordinal_opt) > projections.size() ||
              !projections[static_cast<size_t>(*ordinal_opt - 1)].expression) {
            return AstErr("ORDER BY ordinal out of range");
          }
          const auto ordinal = static_cast<size_t>(*ordinal_opt);
          const Expression& target = projections[ordinal - 1].expression;
          if (!AmbiguousOrderByName(projections, target).has_value()) {
            Expression resolved =
                collated_spec.has_value()
                    ? ApplyCollationSpec(target, *collated_spec)
                    : ReapplyCollation(target, parsed.expression);
            order_by.push_back({std::move(resolved), parsed.ascending,
                                parsed.nulls_first, /*ordinal_resolved=*/true,
                                /*resolved_ordinal=*/ordinal});
            continue;
          }
        }
      } else if (const auto name =
                     AmbiguousOrderByName(projections, parsed.expression)) {
        return AstStatus("Column name " + *name + " is ambiguous");
      }
      order_by.push_back(
          {std::move(parsed.expression), parsed.ascending, parsed.nulls_first});
    }
  }

  std::optional<size_t> limit;
  size_t offset = 0;
  const Node* limit_offset = query.Child("LimitOffset");
  if (limit_offset != nullptr) {
    auto parse_bound = [](const Node& child, SV clause, bool allow_empty_offset,
                          std::optional<size_t>* out) -> Status {
      RETURN_IF_FAIL(ValidateSelectLimitOperand(child, clause));
      if (child.kind == "IntLiteral") {
        ASSIGN_OR_RETURN(uint64_t, val, ParseUnsignedLiteral(child));
        *out = static_cast<size_t>(val);
        return Status::kSuccess;
      }
      if (auto folded = FoldLimitInt(child)) {
        if (*folded < 0) {
          return AstStatus(string(clause) + " must be non-negative");
        }
        *out = static_cast<size_t>(*folded);
        return Status::kSuccess;
      }
      if (allow_empty_offset && child.kind == "Offset") {
        return Status::kSuccess;
      }
      return AstStatus(string(clause) +
                       " requires an integer literal in this engine");
    };
    if (const Node* limit_node = limit_offset->Child("Limit")) {
      for (const auto& child : limit_node->children) {
        if (IsTriviaOrHint(child->kind)) {
          continue;
        }
        if (child->kind == "LimitAll") {
          limit.reset();
          continue;
        }
        RETURN_IF_FAIL(parse_bound(*child, "LIMIT", false, &limit));
      }
    }
    for (const auto& child : limit_offset->children) {
      if (IsLimitOffsetSkip(child->kind)) {
        continue;
      }
      std::optional<size_t> parsed_offset;
      RETURN_IF_FAIL(parse_bound(*child, "OFFSET", true, &parsed_offset));
      if (parsed_offset.has_value()) {
        offset = *parsed_offset;
      }
    }
  }

  auto statement = std::make_shared<SelectStatement>(
      std::move(projections), std::move(tables), std::move(where),
      std::move(order_by), limit.value_or(0), offset,
      HasDetail(*select, "distinct=true"));
  statement->SetLimit(limit);
  statement->SetSources(std::move(sources));
  for (const SelectSource& source : statement->Sources()) {
    if (!source.table.empty() && !source.alias.empty() &&
        source.alias != source.table) {
      statement->AddAlias(source.alias, source.table);
    }
  }

  const Node* distinct_on = select->Child("DistinctOn");
  const bool is_distinct_on_node = distinct_on != nullptr;
  if (distinct_on == nullptr) {
    distinct_on = select->Child("DistinctOnClause");
  }
  if (distinct_on != nullptr) {
    ExprVec distinct_on_exprs;
    for (const auto& child : distinct_on->children) {
      if (is_distinct_on_node &&
          (child->kind == "ExpressionList" || child->kind == "GroupingItem")) {
        for (const auto& grandchild : child->children) {
          RETURN_IF_FAIL(
              PushFrom(VisitExpression(*grandchild), &distinct_on_exprs));
        }
      } else {
        const Node& target =
            (child->kind == "SelectColumn" && !child->children.empty())
                ? *child->children[0]
                : *child;
        RETURN_IF_FAIL(PushFrom(VisitExpression(target), &distinct_on_exprs));
      }
    }
    if (!distinct_on_exprs.empty()) {
      statement->SetDistinctOn(std::move(distinct_on_exprs));
    }
  }

  if ((limit_offset != nullptr && HasWithTies(*limit_offset)) ||
      query.Child("WithTies") != nullptr) {
    statement->SetWithTies(true);
  }

  std::vector<ExprVec> pending_grouping_sets;
  if (const Node* group = select->Child("GroupBy")) {
    if (group->Child("GroupByAll") != nullptr) {
      ExprVec expressions;
      if (HasUnexpandedStar(statement->SelectList())) {
        statement->SetGroupByAll(true);
      } else {
        expressions.reserve(statement->SelectList().size());
        for (const NamedExpression& named : statement->SelectList()) {
          if (named.expression && !ContainsAggregate(named.expression) &&
              named.expression->Type() != TypeTag::kWindowFunctionExp &&
              named.expression->Type() != TypeTag::kConstantValue) {
            expressions.push_back(named.expression);
          }
        }
      }
      statement->SetGroupBy(std::move(expressions));
    } else {
      const auto resolve_grouping_term =
          [&](const Node& node) -> StatusOr<Expression> {
        if (node.kind == "IntLiteral") {
          ASSIGN_OR_RETURN(uint64_t, ord, ParseUnsignedLiteral(node));
          if (ord == 0 || ord > statement->SelectList().size() ||
              !statement->SelectList()[static_cast<size_t>(ord - 1)]
                   .expression) {
            return AstErr("GROUP BY ordinal out of range");
          }
          return statement->SelectList()[static_cast<size_t>(ord - 1)]
              .expression;
        }
        return VisitExpression(node);
      };
      const auto expand_rollup_or_cube =
          [&](const Node& term) -> StatusOr<std::vector<ExprVec>> {
        if (term.kind == "Cube" && term.children.size() >= 8) {
          return AstStatus(
              "GROUP BY CUBE supports at most 7 columns in this engine");
        }
        ExprVec keys;
        keys.reserve(term.children.size());
        for (const auto& key_node : term.children) {
          RETURN_IF_FAIL(PushFrom(resolve_grouping_term(*key_node), &keys));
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
            if (static_cast<size_t>(__builtin_popcountll(mask)) != pop) {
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

      const auto group_items = group->Children("GroupingItem");
      ExprVec plain_expressions;
      std::vector<size_t> plain_ordinals;
      plain_expressions.reserve(group_items.size());
      plain_ordinals.reserve(group_items.size());
      std::vector<std::vector<ExprVec>> constructor_sets;
      for (const Node* item : group_items) {
        if (item->children.empty()) {
          continue;
        }
        const Node& term = *item->children[0];
        if (term.kind == "Rollup" || term.kind == "Cube") {
          RETURN_IF_FAIL(
              PushFrom(expand_rollup_or_cube(term), &constructor_sets));
          continue;
        }
        if (term.kind == "GroupingSetList") {
          std::vector<ExprVec> sets;
          for (const Node* gs : term.Children("GroupingSet")) {
            if (gs->children.size() == 1 &&
                (gs->children[0]->kind == "Rollup" ||
                 gs->children[0]->kind == "Cube")) {
              ASSIGN_OR_RETURN(std::vector<ExprVec>, expanded,
                               expand_rollup_or_cube(*gs->children[0]));
              sets.insert(sets.end(), expanded.begin(), expanded.end());
              continue;
            }
            ExprVec set;
            for (const auto& el : gs->children) {
              if (el->kind == "StructConstructorWithParens") {
                for (const auto& inner : el->children) {
                  RETURN_IF_FAIL(PushFrom(resolve_grouping_term(*inner), &set));
                }
              } else if (el->kind != "Location") {
                RETURN_IF_FAIL(PushFrom(resolve_grouping_term(*el), &set));
              }
            }
            sets.push_back(std::move(set));
          }
          if (sets.empty()) {
            return AstErr("GROUPING SETS requires at least one set");
          }
          constructor_sets.push_back(std::move(sets));
          continue;
        }
        size_t resolved_ordinal = 0;
        if (term.kind == "IntLiteral") {
          ASSIGN_OR_RETURN(uint64_t, ord_val, ParseUnsignedLiteral(term));
          resolved_ordinal = static_cast<size_t>(ord_val);
        }
        RETURN_IF_FAIL(
            PushFrom(resolve_grouping_term(term), &plain_expressions));
        plain_ordinals.push_back(resolved_ordinal);
      }
      if (!constructor_sets.empty()) {
        constexpr size_t kMaxGroupingSetBranches = 64;
        size_t branch_count = 1;
        for (const auto& sets : constructor_sets) {
          branch_count *= sets.size();
          if (branch_count > kMaxGroupingSetBranches) {
            return AstStatus("GROUPING SETS expansion exceeds " +
                             std::to_string(kMaxGroupingSetBranches) +
                             " branches");
          }
        }
        std::vector<ExprVec> combined = {plain_expressions};
        for (const auto& sets : constructor_sets) {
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
        pending_grouping_sets = std::move(combined);
      } else {
        if (plain_expressions.empty()) {
          plain_expressions.push_back(ConstantValueExp(Value(int64_t{0})));
          statement->SetGroupAll(true);
        }
        statement->SetGroupBy(std::move(plain_expressions));
        if (std::ranges::any_of(plain_ordinals,
                                [](size_t ord) { return ord > 0; })) {
          statement->SetGroupByOrdinals(std::move(plain_ordinals));
        }
      }
    }
  }

  Expression having_expr, qualify_expr;
  RETURN_IF_FAIL(VisitFirstChild(select->Child("Having"), &having_expr));
  if (having_expr) {
    statement->SetHaving(std::move(having_expr));
  }
  RETURN_IF_FAIL(
      VisitFirstChild(ChildOr(*select, &query, "Qualify"), &qualify_expr));
  if (qualify_expr) {
    statement->SetQualify(std::move(qualify_expr));
  }
  RETURN_IF_FAIL(ApplyWithClause(query, statement.get()));

  // Phase 8 routing: mark shapes requiring the relational interpreter.
  for (const SelectSource& source : statement->Sources()) {
    const bool plain_left_join =
        source.join_type == JoinType::kLeft && !source.query &&
        !source.from_nested_join && !source.unnest &&
        source.using_columns.empty() && source.join_condition &&
        !NeedsRelationalEvaluation(source.join_condition);
    if (plain_left_join) {
      continue;
    }
    if (source.query || source.join_type == JoinType::kLeft ||
        source.join_type == JoinType::kRight ||
        source.join_type == JoinType::kFull || source.from_nested_join ||
        source.unnest || !source.using_columns.empty() ||
        NeedsRelationalEvaluation(source.join_condition)) {
      statement->MarkComplex();
    }
  }
  if (std::ranges::any_of(statement->SelectList(),
                          [](const NamedExpression& p) {
                            return NeedsRelationalEvaluation(p.expression);
                          }) ||
      NeedsRelationalEvaluation(statement->WhereClause()) ||
      NeedsRelationalEvaluation(statement->Having()) ||
      (as_value && !statement->Sources().empty()) ||
      std::ranges::any_of(statement->OrderBy(), [](const auto& term) {
        return NeedsRelationalEvaluation(term.expression);
      })) {
    statement->MarkComplex();
  }
  statement->SetAsStruct(is_as_struct && !as_value);

  if (!pending_grouping_sets.empty()) {
    RETURN_IF_FAIL(
        SetFrom(ExpandGroupingSets(std::move(statement), pending_grouping_sets),
                &statement));
  }
  return query.kind != "Select" ? FoldPipeOperators(query, std::move(statement))
                                : StatusOr<SelectPtr>(std::move(statement));
}

namespace {

const Node* FindSqlFunctionBody(const Node& root) {
  const Node* body = root.Child("SqlFunctionBody");
  return body != nullptr ? FirstChildExcept(*body, {"Location"}) : nullptr;
}

StatusOr<StmtPtr> VisitCreateFunction(const Node& root) {
  ASSIGN_OR_RETURN(const Node*, decl,
                   ReqChild(root, "FunctionDeclaration",
                            "GoogleSQL AST: function declaration missing"));
  ASSIGN_OR_RETURN(string, fn_name,
                   ReqPath(*decl, "GoogleSQL AST: function without name"));
  SqlUdf udf;
  udf.name = Lower(fn_name);
  udf.is_aggregate = HasDetail(root, "is_aggregate=true");
  if (const Node* params = decl->Child("FunctionParameters")) {
    for (const Node* param : params->Children("FunctionParameter")) {
      ASSIGN_OR_RETURN(
          string, pname,
          ReqIdent(*param, "GoogleSQL AST: function parameter without name"));
      udf.parameters.emplace_back(Lower(pname),
                                  HasDetail(*param, "is_not_aggregate=true"));
      const Node* def = FirstChildExcept(
          *param,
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

Status ValidateSelectAsProjections(
    const string& message_name,
    const std::vector<std::pair<string, const Node*>>& named,
    NamedVec* projections) {
  const auto* fields = FindProtoMessageFields(message_name);
  if (fields == nullptr) {
    return Status::kSuccess;
  }
  std::set<string> assigned;
  for (const auto& [name, expr_node] : named) {
    assigned.insert(name);
    if (const ProtoFieldSchema* field = FindProtoField(*fields, name)) {
      RETURN_IF_FAIL(
          ValidateProtoFieldAssignment(message_name, *field, *expr_node));
    }
  }
  RETURN_IF_FAIL(RequireProtoFieldsPresent(message_name, *fields, assigned));
  for (size_t i = 0; i < named.size(); ++i) {
    const ProtoFieldSchema* field = FindProtoField(*fields, named[i].first);
    const string& kind = named[i].second->kind;
    if (field == nullptr || kind == "NullLiteral" || kind == "StringLiteral" ||
        kind == "IntLiteral" || !field->is_enum || field->repeated) {
      continue;
    }
    ASSIGN_OR_RETURN(Expression, val, VisitExpression(*named[i].second));
    (*projections)[i] = NamedExpression(
        (*projections)[i].name,
        FunctionCallExp("$proto_enum_guard",
                        {std::move(val),
                         ConstantValueExp(Value(string(field->type_name)))}));
  }
  return Status::kSuccess;
}

template <typename Stmt>
StatusOr<StmtPtr> VisitDropByPath(const Node& root, const char* err_msg) {
  ASSIGN_OR_RETURN(string, name, ReqPath(root, err_msg));
  return std::make_unique<Stmt>(std::move(name),
                                HasDetail(root, "is_if_exists"));
}

}  // namespace

StatusOr<Expression> BuildNewConstructor(const Node& node) {
  ASSIGN_OR_RETURN(string, message_name, ConstructorTypeFullName(node));
  const auto* fields =
      message_name.empty() ? nullptr : FindProtoMessageFields(message_name);
  std::set<string> assigned;
  for (const auto& child : node.children) {
    if (child->kind != "NewConstructorArg" || child->children.size() < 2) {
      continue;
    }
    ASSIGN_OR_RETURN(string, field_name, Identifier(*child->children[1]));
    if (field_name.empty()) {
      continue;
    }
    assigned.insert(field_name);
    if (fields != nullptr) {
      if (const ProtoFieldSchema* field = FindProtoField(*fields, field_name)) {
        RETURN_IF_FAIL(ValidateProtoFieldAssignment(message_name, *field,
                                                    *child->children[0]));
      }
    }
  }
  if (fields != nullptr) {
    RETURN_IF_FAIL(RequireProtoFieldsPresent(message_name, *fields, assigned));
  }
  ASSIGN_OR_RETURN(string, raw_type,
                   ConstructorTypeFullName(node, /*prefer_direct_path=*/true));
  ExprVec args;
  args.emplace_back(
      ConstantValueExp(Value(StripBackticksAndCollapseSpaces(raw_type))));
  for (const auto& child : node.children) {
    if (child->kind != "NewConstructorArg" || child->children.size() < 2) {
      continue;
    }
    const Node& value_node = *child->children[0];
    const Node& name_node = *child->children[1];
    ASSIGN_OR_RETURN(string, field_name, Identifier(name_node));
    if (field_name.empty()) {
      RETURN_IF_FAIL(SetFrom(Path(name_node), &field_name));
    }
    if (!field_name.empty() && field_name.front() != '[' &&
        field_name.find('.') != kNpos) {
      field_name.insert(field_name.begin(), '[');
      field_name.push_back(']');
    }
    if (value_node.kind == "BooleanLiteral") {
      args.push_back(BoolLiteralStringExpr(value_node.detail));
    } else {
      RETURN_IF_FAIL(PushFrom(VisitExpression(value_node), &args));
    }
    args.emplace_back(ConstantValueExp(Value(std::move(field_name))));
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
    ASSIGN_OR_RETURN(const Node*, query,
                     ReqChild(root, "Query", "GoogleSQL AST: missing query"));
    ASSIGN_OR_RETURN(SelectPtr, statement, VisitQuery(*query));
    if (const Node* lock_mode = query->Child("LockMode")) {
      if (!Contains(UpperCopy(SliceSource(lock_mode)), "UPDATE")) {
        return AstErr("unsupported LockMode (only FOR UPDATE exists)");
      }
      statement->SetForUpdate(true);
    }
    return std::make_unique<SelectStatement>(*statement);
  }
  if (root.kind == "CreateConstantStatement") {
    ASSIGN_OR_RETURN(string, const_name,
                     ReqPath(root, "GoogleSQL AST: bad CREATE CONSTANT"));
    const Node* val_node =
        FirstChildExcept(root, {"PathExpression", "Location"});
    if (val_node == nullptr) {
      return AstErr("CREATE CONSTANT is missing its value expression");
    }
    ASSIGN_OR_RETURN(Expression, expr, VisitExpression(*val_node));
    string const_val;
    Expression pending_entry;
    if (StatusOr<Value> v_or = expr->TryEvaluate(Row(), Schema());
        v_or.HasValue()) {
      Value v = v_or.MoveValue();
      const_val = v.type == ValueType::kVarChar ? string(v.value.varchar_value)
                                                : v.AsString();
      pending_entry = ConstantValueExp(Value(std::move(v)));
    } else if (val_node->kind == "StringLiteral") {
      RETURN_IF_FAIL(SetFrom(DecodeString(*val_node), &const_val));
      pending_entry = ConstantValueExp(Value(string(const_val)));
    } else {
      pending_entry = std::move(expr);
    }
    NamedVec proj{NamedExpression("constant",
                                  ConstantValueExp(Value(string(const_name))))};
    string const_key = Lower(const_name);
    return std::make_unique<CreateObjectStatement>(
        StatementType::kCreateConstant,
        [key = std::move(const_key), entry = std::move(pending_entry),
         name = std::move(const_name), val = std::move(const_val)]() mutable {
          SessionConstantExpressions()[key] = std::move(entry);
          SetSessionConstant(name, val);
          return Status::kSuccess;
        },
        std::move(proj));
  }
  using VisitFn = StatusOr<StmtPtr> (*)(const Node&);
  static constexpr std::array<std::pair<SV, VisitFn>, 8> kDispatch = {{
      {"CreateTableStatement", VisitCreate},
      {"CreateFunctionStatement", VisitCreateFunction},
      {"CreateTableFunctionStatement", VisitCreateFunction},
      {"InsertStatement", VisitInsert},
      {"UpdateStatement", VisitUpdate},
      {"DeleteStatement", VisitDelete},
      {"MergeStatement", VisitMerge},
      {"AlterTableStatement", VisitAlterTable},
  }};
  for (const auto& [kind, fn] : kDispatch) {
    if (root.kind == kind) {
      return fn(root);
    }
  }
  if (root.kind == "CreateIndexStatement") {
    const auto paths = root.Children("PathExpression");
    const auto* items = root.Child("IndexItemList");
    if (paths.size() != 2 || items == nullptr || items->children.empty() ||
        (!root.detail.empty() && root.detail != "UNIQUE" &&
         root.detail != "SEARCH" && root.detail != "VECTOR")) {
      return AstStatus("CREATE INDEX requires an ordinary column index");
    }
    for (const auto& child : root.children) {
      if (child->kind != "PathExpression" && child->kind != "IndexItemList" &&
          child->kind != "IndexStoringExpressionList") {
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
        i += 2;
        while (i < header.size() && depth > 0) {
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
    const auto column_name = [](const Node* path) -> StatusOr<string> {
      if (path == nullptr || path->kind != "PathExpression" ||
          path->children.size() != 1 ||
          path->children[0]->kind != "Identifier") {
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
      RETURN_IF_FAIL(
          PushFrom(column_name(item->Child("PathExpression")), &keys));
    }
    if (const auto* includes = root.Child("IndexStoringExpressionList")) {
      storing.reserve(includes->children.size());
      for (const auto& item : includes->children) {
        RETURN_IF_FAIL(PushFrom(column_name(item.get()), &storing));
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
  if (root.kind == "CreateViewStatement" ||
      root.kind == "CreateMaterializedViewStatement") {
    const bool is_mat = root.kind == "CreateMaterializedViewStatement";
    const Node* path = root.Child("PathExpression");
    const Node* query = root.Child("Query");
    if (path == nullptr || query == nullptr) {
      return AstStatus(is_mat ? "GoogleSQL AST: bad CREATE MATERIALIZED VIEW"
                              : "GoogleSQL AST: bad CREATE VIEW");
    }
    const bool if_not_exists = HasDetail(root, "is_if_not_exists");
    if (is_mat) {
      ASSIGN_OR_RETURN(SelectPtr, body, VisitQuery(*query));
      ASSIGN_OR_RETURN(string, name, Path(*path));
      return std::make_unique<CreateMaterializedViewStatement>(
          std::move(name), if_not_exists, std::move(body), SliceSource(query));
    }
    ASSIGN_OR_RETURN(string, name, Path(*path));
    ASSIGN_OR_RETURN(SelectPtr, body, VisitQuery(*query));
    static_cast<void>(body);
    return std::make_unique<CreateViewStatement>(
        std::move(name), HasDetail(root, "is_or_replace"), SliceSource(query),
        if_not_exists, HasDetail(root, "is_temp"));
  }
  if (root.kind == "TruncateStatement") {
    ASSIGN_OR_RETURN(string, table,
                     ReqPath(root, "GoogleSQL AST: bad TRUNCATE"));
    return std::make_unique<DeleteStatement>(std::move(table),
                                             ConstantValueExp(Value(true)));
  }
  if (root.kind == "DropMaterializedViewStatement") {
    return VisitDropByPath<DropMaterializedViewStatement>(
        root, "GoogleSQL AST: bad DROP MATERIALIZED VIEW");
  }
  if (root.kind == "DropStatement INDEX") {
    return VisitDropByPath<DropIndexStatement>(root,
                                               "GoogleSQL AST: bad DROP INDEX");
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
  if (root.kind == "DropStatement VIEW") {
    return VisitDropByPath<DropViewStatement>(root,
                                              "GoogleSQL AST: bad DROP VIEW");
  }
  if (root.kind == "DropStatement" || root.kind == "DropStatement TABLE") {
    return VisitDropByPath<DropTableStatement>(root, "GoogleSQL AST: bad DROP");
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
