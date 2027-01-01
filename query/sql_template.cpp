/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_template.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <ranges>
#include <utility>

#include "common/literal_like_pattern.hpp"
#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {
using std::make_shared, std::nullopt, std::optional, std::to_string,
    std::vector;
using TT = TypeTag;
using VT = ValueType;
using BO = BinaryOperation;
using Expr = Expression;
using Stmt = SelectStatement;
using Src = SelectSource;
using NE = NamedExpression;
using Str = std::string;
using SV = std::string_view;
using SelectPtr = std::shared_ptr<Stmt>;
constexpr size_t kNpos = SV::npos;
constexpr auto kOk = Status::kSuccess;

unsigned char U8(char c) { return static_cast<unsigned char>(c); }
bool IsSpace(char c) { return std::isspace(U8(c)) != 0; }
bool IsDigit(char c) { return std::isdigit(U8(c)) != 0; }
bool IsAlpha(char c) { return std::isalpha(U8(c)) != 0; }
bool IsAlnum(char c) { return std::isalnum(U8(c)) != 0; }
bool IsIdentChar(char c) { return IsAlnum(c) || c == '_' || c == '$'; }

Status InvArg(Str msg) { return {Status::kInvalidArgument, std::move(msg)}; }
Status ParamOutOfRange(SV idx, size_t have) {
  return InvArg("parameter index $" + Str(idx) + " out of range (have " +
                to_string(have) + ")");
}

bool TryParseDouble(SV tok, double* out) {
  Str buf(tok);
  char* end = nullptr;
  errno = 0;
  *out = std::strtod(buf.c_str(), &end);
  return !tok.empty() && errno != ERANGE && end == buf.c_str() + buf.size();
}

template <typename T>
bool TryParseInt(SV tok, T* out) {
  const auto [ptr, ec] =
      std::from_chars(tok.data(), tok.data() + tok.size(), *out);
  return ec == std::errc{} && ptr == tok.data() + tok.size();
}

bool KeywordAt(SV sql, size_t pos, SV kw) {
  if (pos + kw.size() > sql.size() || (pos > 0 && IsIdentChar(sql[pos - 1])) ||
      (pos + kw.size() < sql.size() && IsIdentChar(sql[pos + kw.size()]))) {
    return false;
  }
  return std::equal(kw.begin(), kw.end(), sql.data() + pos,
                    [](char k, char s) { return AsciiToUpper(s) == k; });
}

// Sorted subset of unconditionally reserved GoogleSQL keywords (cannot be used
// as unquoted column names, table names, or aliases outside `.field`).
constexpr auto kReservedKeywords = std::to_array<SV>({
    "ALL",
    "AND",
    "ANY",
    "ARRAY",
    "AS",
    "ASC",
    "ASSERT_ROWS_MODIFIED",
    "BETWEEN",
    "BY",
    "CASE",
    "CAST",
    "COLLATE",
    "CREATE",
    "CROSS",
    "DEFAULT",
    "DESC",
    "DISTINCT",
    "ELSE",
    "END",
    "ESCAPE",
    "EXCEPT",
    "EXISTS",
    "EXTRACT",
    "FALSE",
    "FETCH",
    "FOR",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "IN",
    "INNER",
    "INTERSECT",
    "INTERVAL",
    "INTO",
    "IS",
    "JOIN",
    "LATERAL",
    "LEFT",
    "LIKE",
    "LIMIT",
    "MERGE",
    "NATURAL",
    "NOT",
    "NULL",
    "NULLS",
    "ON",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "PARTITION",
    "QUALIFY",
    "RECURSIVE",
    "RIGHT",
    "ROWS",
    "SELECT",
    "SET",
    "SOME",
    "STRUCT",
    "TABLESAMPLE",
    "THEN",
    "TRUE",
    "UNBOUNDED",
    "UNION",
    "UNNEST",
    "USING",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
});
static_assert(std::ranges::is_sorted(kReservedKeywords));

bool IsReservedSqlKeyword(SV up) noexcept {
  return !up.empty() && std::ranges::binary_search(kReservedKeywords, up);
}

// Rebinds template constants strictly in SQL text order so parameter positions
// match ExtractSqlTemplate.
struct Binder {
  const vector<Value>& params;
  size_t index{0};

  [[nodiscard]] Status Underflow(bool detailed = true) const {
    return InvArg(detailed ? "SQL template parameter underflow at index " +
                                 to_string(index) + " (parameters size " +
                                 to_string(params.size()) + ")"
                           : "SQL template parameter underflow");
  }

  Status Bind(Expr& expr) {
    if (!expr) {
      return kOk;
    }
    const size_t saved = index;
    StatusOr<Expr> res = BindExprImpl(expr);
    if (!res.HasValue()) {
      index = saved;
      return res.GetStatus();
    }
    expr = res.MoveValue();
    return kOk;
  }
  Status Bind(optional<Expr>& expr) { return expr ? Bind(*expr) : kOk; }
  Status Bind(optional<TableSampleSpec>& s) {
    return s ? Bind(s->size, s->partition_by, s->repeatable_seed) : kOk;
  }
  Status Bind(SelectPtr& q) {
    if (!q) {
      return kOk;
    }
    ASSIGN_OR_RETURN(SelectPtr, b, BindSelect(*q));
    q = std::move(b);
    return kOk;
  }
  Status Bind(NE& item) {
    RETURN_IF_FAIL(Bind(item.expression));
    if (item.star_modifiers) {
      auto mods = make_shared<StarModifiers>(*item.star_modifiers);
      for (StarReplaceItem& rep : mods->replace_items) {
        RETURN_IF_FAIL(Bind(rep.expression));
      }
      item.star_modifiers = std::move(mods);
    }
    return kOk;
  }
  template <typename K>
  Status Bind(std::pair<K, Expr>& pair) {
    return Bind(pair.second);
  }
  template <typename T>
  Status Bind(vector<T>& vec) {
    for (T& elem : vec) {
      RETURN_IF_FAIL(Bind(elem));
    }
    return kOk;
  }
  template <typename A, typename B, typename... Rest>
  Status Bind(A& a, B& b, Rest&... rest) {
    RETURN_IF_FAIL(Bind(a));
    return Bind(b, rest...);
  }

  StatusOr<Expr> BindExprImpl(const Expr& expr) {
    switch (expr->Type()) {
      case TT::kConstantValue: {
        const auto& cv = expr->AsConstantValue();
        if (cv.IsBoolLiteral()) {
          return expr;
        }
        const Value cur = cv.GetValue();
        if (cur.IsNull() ||
            (!IsBindableLiteral(cur) && !cur.IsBytes() &&
             cur.type != VT::kTimestamp && cur.type != VT::kDatetime &&
             cur.type != VT::kTime && cur.type != VT::kNumeric)) {
          return expr;
        }
        if (index >= params.size()) {
          return Underflow();
        }
        Value param = params[index++];
        // Keep temporal and numeric domains exact without exceptions across
        // StatusOr.
        if (cur.type == VT::kDate) {
          if (param.type == VT::kVarChar) {
            ASSIGN_OR_RETURN(Value, d,
                             Value::TryDate(param.value.varchar_value));
            param = std::move(d);
          } else if (param.type != VT::kDate) {
            return InvArg(
                "SQL template literal type mismatch: expected DATE literal");
          }
        } else if (cur.type == VT::kTimestamp) {
          if (param.type == VT::kVarChar) {
            const auto ts = ParseTimestampText(param.value.varchar_value);
            if (!ts.has_value()) {
              return InvArg("SQL template invalid TIMESTAMP literal");
            }
            param = Value::Timestamp(*ts);
          } else if (param.type != VT::kTimestamp) {
            return InvArg(
                "SQL template literal type mismatch: expected timestamp "
                "literal");
          }
        } else if (cur.type == VT::kDatetime) {
          if (param.type != VT::kDatetime) {
            return InvArg(
                "SQL template literal type mismatch: expected DATETIME "
                "literal");
          }
        } else if (cur.type == VT::kTime) {
          if (param.type != VT::kTime) {
            return InvArg(
                "SQL template literal type mismatch: expected TIME literal");
          }
        } else if (cur.type == VT::kNumeric) {
          if (param.type != VT::kNumeric) {
            return InvArg(
                "SQL template literal type mismatch: expected NUMERIC literal");
          }
          if (param.value.numeric_value.Scale() !=
              cur.value.numeric_value.Scale()) {
            return InvArg(
                "SQL template literal scale mismatch for NUMERIC slot");
          }
        } else if (cur.IsBytes() != param.IsBytes()) {
          return InvArg("SQL template literal type mismatch: bytes/non-bytes");
        } else if (cur.type != param.type) {
          return InvArg("SQL template literal type mismatch");
        } else if (cur.type == VT::kInt64 &&
                   (cur.IsUnsigned() != param.IsUnsigned() ||
                    cur.Collation() != param.Collation())) {
          return InvArg("SQL template integer metadata mismatch");
        } else if (cur.type == VT::kVarChar && cur.IsJson() &&
                   !param.IsJson()) {
          if (param.Collation() != 0) {
            return InvArg("SQL template JSON metadata mismatch");
          }
          param.SetJson();
        }
        return make_shared<ConstantValue>(std::move(param), cv.FromColumn());
      }
      case TT::kColumnValue:
        return ColumnValueExp(expr->AsColumnValue().GetColumnName());
      case TT::kBinaryExp: {
        const auto& bin = expr->AsBinaryExpression();
        const BO op = bin.Op();
        const bool is_like = op == BO::kLike || op == BO::kNotLike;
        optional<bool> orig_has_underscore;
        if (is_like && bin.Right() &&
            bin.Right()->Type() == TT::kConstantValue) {
          const Value& orig_pat = bin.Right()->AsConstantValue().GetValue();
          if (!orig_pat.IsNull() && orig_pat.type == VT::kVarChar) {
            orig_has_underscore =
                HasUnescapedLikeUnderscore(orig_pat.value.varchar_value);
          }
        }
        auto children = ExpressionChildren(expr);
        RETURN_IF_FAIL(Bind(children));
        if (is_like && children.size() == 2 && children[1] &&
            children[1]->Type() == TT::kConstantValue) {
          const Value& pat = children[1]->AsConstantValue().GetValue();
          if (!pat.IsNull() && pat.type == VT::kVarChar &&
              (HasTrailingUnescapedBackslash(pat.value.varchar_value) ||
               !orig_has_underscore.has_value() ||
               HasUnescapedLikeUnderscore(pat.value.varchar_value) !=
                   *orig_has_underscore)) {
            return InvArg("SQL template LIKE pattern requires parsing");
          }
        }
        return WithExpressionChildren(expr, std::move(children));
      }
      case TT::kUnaryExp:
      case TT::kCaseExp:
      case TT::kInExp:
      case TT::kArrayExp:
      case TT::kCastExp:
      case TT::kWindowFunctionExp: {
        auto children = ExpressionChildren(expr);
        RETURN_IF_FAIL(Bind(children));
        return WithExpressionChildren(expr, std::move(children));
      }
      case TT::kAggregateExp: {
        const auto& agg = expr->AsAggregateExpression();
        const bool bind_inner_limit =
            agg.InnerLimit().has_value() && *agg.InnerLimit() > 0;
        if (bind_inner_limit && agg.HasInnerGroupBy()) {
          return InvArg(
              "SQL template aggregate with LIMIT and GROUP BY requires "
              "parsing");
        }
        Status err = kOk;
        bool ok = true;
        Expr out = RebuildAggregateAttributes(
            expr,
            [&](Expr inner) {
              err = Bind(inner);
              ok = err.ok();
              return inner;
            },
            &ok);
        if (!ok) {
          return err;
        }
        if (bind_inner_limit) {
          size_t lim = 0;
          RETURN_IF_FAIL(BindPositiveBound("LIMIT", &lim));
          dynamic_cast<AggregateExpression&>(*out).SetInnerLimit(lim);
        }
        return out;
      }
      case TT::kFunctionCallExp: {
        const auto& call = expr->AsFunctionCallExpression();
        auto args = call.Args();
        const size_t w = StructJsonFieldWidth(call);
        for (size_t k = 0; k < args.size(); ++k) {
          if (!IsStructuralCallArg(call.FuncName(), k, w)) {
            RETURN_IF_FAIL(Bind(args[k]));
          }
        }
        return FunctionCallExp(call.FuncName(), std::move(args));
      }
      case TT::kQueryExp: {
        const auto& q = expr->AsQueryExpression();
        auto test = q.Test();
        auto sub = q.Query();
        RETURN_IF_FAIL(Bind(test, sub));
        auto bound = make_shared<QueryExpression>(
            std::move(sub), std::move(test), q.Exists(), q.Negated(), q.Op(),
            q.Mode());
        bound->SetArrayResult(q.ArrayResult());
        bound->SetArrayElementSqlType(q.ArrayElementSqlType());
        return Expr{std::move(bound)};
      }
      case TT::kIntervalExp: {
        const auto& iv = expr->AsIntervalExpression();
        return IntervalExpressionExp(iv.Amount(), iv.Unit(), iv.RawAmount());
      }
      case TT::kLambdaExp: {
        const auto& lam = expr->AsLambdaExpression();
        auto body = lam.Body();
        RETURN_IF_FAIL(Bind(body));
        return make_shared<LambdaExpression>(lam.Parameters(), std::move(body));
      }
      default:
        return expr;
    }
  }

  Status BindOrdinal(size_t ord, const vector<NE>& items, const char* clause,
                     Expr& out) {
    if (index >= params.size()) {
      return Underflow(false);
    }
    const Value& p = params[index++];
    if (p.type != VT::kInt64 || std::cmp_not_equal(p.value.int_value, ord) ||
        ord > items.size() || !items[ord - 1].expression) {
      return {Status::kNotImplemented,
              Str(clause) + " ordinal mismatch in SQL template"};
    }
    out = items[ord - 1].expression;
    return kOk;
  }

  Status BindPositiveBound(const char* clause, size_t* out) {
    if (index >= params.size()) {
      return Underflow();
    }
    const Value& p = params[index++];
    if (p.type != VT::kInt64 || p.IsUnsigned() || p.Collation() != 0 ||
        p.value.int_value <= 0 || !std::in_range<size_t>(p.value.int_value)) {
      return InvArg(Str("SQL template ") + clause +
                    " bound must be a positive integer");
    }
    *out = static_cast<size_t>(p.value.int_value);
    return kOk;
  }

  Status BindDepthBound(bool is_literal, int64_t& val) {
    if (!is_literal) {
      return kOk;
    }
    if (index >= params.size()) {
      return Underflow();
    }
    const Value& p = params[index++];
    if (p.type != VT::kInt64) {
      return InvArg("SQL template WITH DEPTH bound is not an integer");
    }
    val = p.value.int_value;
    return kOk;
  }

  // Text order: WITH (+ DEPTH) -> DISTINCT ON -> SELECT -> FROM/JOIN/SAMPLE/
  // UNNEST -> WHERE -> GROUP BY -> HAVING -> QUALIFY -> set ops -> ORDER BY.
  StatusOr<SelectPtr> BindSelect(const Stmt& select) {
    auto result = make_shared<Stmt>(select);
    result->ClearWithQueries();
    result->ClearUnionAll();

    if (const auto& wq = select.WithQueries(); !wq.empty()) {
      vector<Str> names = select.WithQueryOrder();
      std::erase_if(names, [&](const Str& n) { return !wq.contains(n); });
      const size_t ordered = names.size();
      for (const auto& [name, _] : wq) {
        if (std::find(names.begin(), names.end(), name) == names.end()) {
          names.push_back(name);
        }
      }
      std::sort(names.begin() + static_cast<std::ptrdiff_t>(ordered),
                names.end());
      for (const Str& name : names) {
        const auto it = wq.find(name);
        if (it == wq.end() || it->second == nullptr) {
          return InvArg("SQL template CTE has no body: " + name);
        }
        ASSIGN_OR_RETURN(SelectPtr, body, BindSelect(*it->second));
        if (select.IsRecursiveWith(name)) {
          result->AddRecursiveWithQuery(name, std::move(body));
        } else {
          result->AddWithQuery(name, std::move(body));
        }
        if (const RecursiveDepthSpec* d = select.RecursiveDepthOf(name)) {
          RecursiveDepthSpec rd = *d;
          RETURN_IF_FAIL(BindDepthBound(d->lower_is_literal, rd.lower));
          RETURN_IF_FAIL(BindDepthBound(d->upper_is_literal, rd.upper));
          result->SetRecursiveDepth(name, std::move(rd));
        }
      }
    }

    const size_t head_begin = index;
    if (select.HasDistinctOn()) {
      auto distinct_on = select.DistinctOn();
      RETURN_IF_FAIL(Bind(distinct_on));
      result->SetDistinctOn(std::move(distinct_on));
    }
    auto items = select.SelectList();
    RETURN_IF_FAIL(Bind(items));
    auto bind_source = [&](auto& self, Src& s) -> Status {
      for (Src& child : s.nested_sources) {
        RETURN_IF_FAIL(self(self, child));
      }
      return Bind(s.query, s.sample, s.unnest, s.join_condition);
    };
    auto sources = select.Sources();
    for (Src& s : sources) {
      RETURN_IF_FAIL(bind_source(bind_source, s));
    }
    result->SetSources(std::move(sources));
    auto where = select.WhereClause();
    RETURN_IF_FAIL(Bind(where));
    result->SetWhereClause(std::move(where));
    if (!select.GroupBy().empty()) {
      auto group = select.GroupBy();
      const auto& ords = select.GroupByOrdinals();
      for (size_t k = 0; k < group.size(); ++k) {
        if (select.IsGroupAll()) {
          group[k] = ConstantValueExp(Value(int64_t{0}));
        } else if (const size_t ord = k < ords.size() ? ords[k] : 0; ord > 0) {
          RETURN_IF_FAIL(BindOrdinal(ord, items, "GROUP BY", group[k]));
        } else {
          RETURN_IF_FAIL(Bind(group[k]));
        }
      }
      result->SetGroupBy(std::move(group));
      result->SetGroupByOrdinals(ords);
    }
    if (!select.GroupingSets().empty()) {
      auto keys = select.GroupingSetKeys();
      for (Expr& key : keys) {
        RETURN_IF_FAIL(Bind(key));
      }
      result->SetGroupingSets(std::move(keys), select.GroupingSets());
    }
    if (auto having = select.Having()) {
      RETURN_IF_FAIL(Bind(having));
      result->SetHaving(std::move(having));
    }
    if (auto qualify = select.Qualify()) {
      RETURN_IF_FAIL(Bind(qualify));
      result->SetQualify(std::move(qualify));
    }
    const size_t head_end = index;
    const auto& flat = select.UnionAll();
    const auto& kinds = select.SetOperationKinds();
    const auto& matches = select.Matches();
    const auto& st = select.GetSetOperationTree();
    const bool shared_tree = st != nullptr && st->first != nullptr &&
                             !flat.empty() && st->branches == flat;
    SelectPtr bound_tree_first;
    if (shared_tree) {
      // Rebind `first` from the head parameter slice before `flat` so literals
      // in a parenthesized first-branch ORDER BY are consumed in SQL text order
      // ahead of later branches (while reusing already-bound `flat` branches).
      Binder head{.params = params, .index = head_begin};
      auto first = head.BindSelect(*st->first);
      const bool has_first_tail =
          !st->first->OrderBy().empty() ||
          (st->first->HasLimit() && st->first->Limit() > 0) ||
          st->first->Offset() > 0;
      if (!first.HasValue() ||
          (has_first_tail ? head.index < head_end : head.index != head_end)) {
        return InvArg("SQL template cannot re-bind the set operation tree");
      }
      bound_tree_first = first.MoveValue();
      index = head.index;
    }
    for (size_t b = 0; b < flat.size(); ++b) {
      ASSIGN_OR_RETURN(SelectPtr, br, BindSelect(*flat[b]));
      result->AddSetOperation(
          b < kinds.size() ? kinds[b] : SetOperationKind::kUnionAll,
          std::move(br), b < matches.size() ? matches[b] : SetOperationMatch{});
    }
    if (st != nullptr) {
      auto tree = make_shared<SetOperationTree>(*st);
      if (shared_tree) {
        tree->first = std::move(bound_tree_first);
        tree->branches = result->UnionAll();
      } else if (st->first != nullptr) {
        RETURN_IF_FAIL(Bind(tree->first, tree->branches));
      } else {
        tree->branches.clear();
      }
      result->SetSetOperationTree(std::move(tree));
    }
    // Outer ORDER BY appears after all set-operation branches in SQL text
    // (GoogleSqlAstVisitor attaches it to the outer/first SelectStatement).
    auto order = select.OrderBy();
    for (auto& term : order) {
      RETURN_IF_FAIL(term.ordinal_resolved && term.resolved_ordinal > 0
                         ? BindOrdinal(term.resolved_ordinal, items, "ORDER BY",
                                       term.expression)
                         : Bind(term.expression));
    }
    result->SetSelectList(std::move(items));
    result->SetOrderBy(std::move(order));
    if (select.HasLimit() && select.Limit() > 0) {
      size_t lim = 0;
      RETURN_IF_FAIL(BindPositiveBound("LIMIT", &lim));
      result->SetLimit(lim);
    }
    if (select.Offset() > 0) {
      size_t off = 0;
      RETURN_IF_FAIL(BindPositiveBound("OFFSET", &off));
      result->SetOffset(off);
    }
    return result;
  }
};

size_t DollarQuoteDelimiterEnd(SV sql, size_t pos) {
  if (pos + 1 >= sql.size() ||
      (sql[pos + 1] != '$' && !IsAlpha(sql[pos + 1]) && sql[pos + 1] != '_')) {
    return pos;
  }
  size_t j = pos + 1;
  while (j < sql.size() && sql[j] != '$' && IsIdentChar(sql[j])) {
    ++j;
  }
  return j < sql.size() && sql[j] == '$' ? j + 1 : pos;
}

Str QuoteSqlLiteral(SV text, bool is_bytes) {
  static constexpr SV kHex = "0123456789abcdef";
  Str out(is_bytes ? "b'" : "'");
  out.reserve(text.size() + 3U);
  for (const unsigned char ch : text) {
    if (ch == '\'' || ch == '\\') {
      out.append({'\\', static_cast<char>(ch)});
    } else if (!is_bytes ? ch != '\0' : (ch >= 0x20U && ch <= 0x7eU)) {
      out.push_back(static_cast<char>(ch));
    } else {
      out.append({'\\', 'x', kHex[ch >> 4U], kHex[ch & 0x0fU]});
    }
  }
  out.push_back('\'');
  return out;
}

Str FormatValueAsSqlLiteral(const Value& value) {
  if (value.IsNull() || value.type == VT::kNull) {
    return "NULL";
  }
  switch (value.type) {
    case VT::kNull:
      return "NULL";
    case VT::kInt64:
      if (value.IsUnsigned()) {
        return "CAST('" +
               to_string(static_cast<uint64_t>(value.value.int_value)) +
               "' AS UINT64)";
      }
      if (value.Collation() == 4) {
        return value.value.int_value != 0 ? "TRUE" : "FALSE";
      }
      return to_string(value.value.int_value);
    case VT::kDouble: {
      const double d = value.value.double_value;
      if (!std::isfinite(d)) {
        return std::isnan(d) ? "CAST('NaN' AS FLOAT64)"
                             : (d > 0 ? "CAST('Infinity' AS FLOAT64)"
                                      : "CAST('-Infinity' AS FLOAT64)");
      }
      std::array<char, 64> buf{};
      const auto [ptr, ec] = std::to_chars(buf.data(), buf.data() + buf.size(),
                                           d, std::chars_format::general);
      Str out = ec == std::errc{} ? Str(buf.data(), ptr) : "0.0";
      return out.find_first_of(".eE") == kNpos ? out + ".0" : out;
    }
    case VT::kVarChar: {
      const Str lit = QuoteSqlLiteral(value.value.varchar_value, false);
      switch (value.Collation()) {
        case 1:
          return "COLLATE(" + lit + ", 'binary')";
        case 2:
          return "COLLATE(" + lit + ", 'und:ci')";
        case 5:
          return "PARSE_JSON(" + lit + ")";
        default:
          return lit;
      }
    }
    case VT::kBytes: {
      const SV raw = value.value.varchar_value;
      if (uint16_t dim = 0;
          value.IsVector() && PeekVectorDimension(raw, &dim) == kOk) {
        if (auto fmt = FormatVectorText(raw); fmt) {
          return "CAST(" + QuoteSqlLiteral(fmt.Value(), false) + " AS VECTOR(" +
                 to_string(dim) + "))";
        }
      }
      return QuoteSqlLiteral(raw, true);
    }
    case VT::kDate:
      return "DATE '" + value.AsString() + "'";
    case VT::kTimestamp:
      return "TIMESTAMP '" + value.AsString() + "'";
    case VT::kDatetime:
      return "DATETIME '" + value.AsString() + "'";
    case VT::kTime:
      return "TIME '" + value.AsString() + "'";
    case VT::kInterval:
      return "INTERVAL '" + value.AsString() + "' YEAR TO SECOND";
    case VT::kNumeric:
      return "NUMERIC '" + value.AsString() + "'";
    case VT::kArray: {
      Str out = "[";
      for (const Value& e : value.ArrayElements()) {
        out += (out.size() > 1 ? ", " : "") + FormatValueAsSqlLiteral(e);
      }
      return out + ']';
    }
    case VT::kStruct: {
      Str out = "STRUCT(";
      for (const auto& [name, val] : value.StructFields()) {
        out += (out.size() > 7 ? ", " : "") + FormatValueAsSqlLiteral(val);
        if (!name.empty()) {
          out += " AS `";
          for (const char ch : name) {
            out.append(ch == '`' ? 2U : 1U, ch);
          }
          out.push_back('`');
        }
      }
      return out + ')';
    }
  }
  return "NULL";
}

struct SqlScanner {
  SV sql;
  const vector<Value>* dollar_params;
  ParameterizedTemplatePlan out{};
  size_t i{0};
  size_t last_non_trivia_end{0};
  bool at_stmt_start{true};
  bool saw_offset{false};
  bool saw_param_limit{false};
  // Tracks `SELECT [ALL|DISTINCT] [AS]` so typed proto value tables
  // (`SELECT AS pkg.Msg ...`, whose AST visitor emits synthetic StrConst type
  // and field-name args) stay out of the template cache while `SELECT AS VALUE`
  // remains eligible: 0 = outside, 1 = after SELECT [ALL|DISTINCT], 2 = after
  // SELECT [ALL|DISTINCT] AS.
  uint8_t select_as_stage{0};
  // Tracks `(CAST|SAFE_CAST) '('+ ['+'|'-']* (number|$param) ')'* AS` so
  // direct numeric-literal casts to DECIMAL/NUMERIC (which the AST visitor
  // stores as StrConst to keep exact decimal text and unary sign) stay out of
  // the template cache.
  uint8_t dec_cast_stage{0};
  // Tracks LIKE/ILIKE RHS so throwing or collation-sensitive patterns (and
  // user `$N` slots, which would otherwise enter ThreadParameterizedSpecCache
  // without re-checking the pattern on replay) stay out of the template cache:
  // 0 = outside, 1 = immediately after LIKE/ILIKE [ANY|ALL|SOME], 2 = inside
  // parenthesized RHS with nesting depth `like_paren_depth`.
  uint8_t like_stage{0};
  size_t like_paren_depth{0};

  void FinishDirectLikeRhs() noexcept {
    if (like_stage == 1) {
      like_stage = 0;
    }
  }

  void EmitRaw(SV sv) {
    if (dollar_params != nullptr) {
      out.expanded_sql.append(sv);
      out.parse_sql.append(sv);
    }
  }
  void Emit(SV sv) {
    out.fingerprint.append(sv);
    EmitRaw(sv);
  }
  template <typename Pred>
  void AdvanceWhile(Pred pred) {
    while (i < sql.size() && pred(sql[i])) {
      ++i;
    }
  }
  void EmitSepSpace() {
    if (!out.fingerprint.empty() && out.fingerprint.back() != ' ') {
      out.fingerprint.push_back(' ');
    }
  }
  void EmitSpaces() {
    const size_t start = i;
    AdvanceWhile(IsSpace);
    if (i > start) {
      EmitRaw(sql.substr(start, i - start));
      EmitSepSpace();
    }
  }
  bool TryConsumeComment() {
    if (i + 1 >= sql.size()) {
      return false;
    }
    const char ch = sql[i], next = sql[i + 1];
    if (ch == '-' && next == '-') {
      const size_t pos = sql.find('\n', i + 2);
      const size_t stop = pos == kNpos ? sql.size() : pos;
      const SV body = sql.substr(i + 2, stop - (i + 2));
      const size_t cr = body.find('\r');
      const bool bare_cr =
          cr != kNpos && !(pos != kNpos && cr + 1 == body.size());
      if (bare_cr || body.find('\0') != kNpos) {
        out.templatable = false;
        Emit(sql.substr(i, stop - i));
      } else {
        EmitRaw(sql.substr(i, stop - i));
        EmitSepSpace();
      }
      i = stop;
      return true;
    }
    if (ch == '/' && next == '*') {
      const size_t pos = sql.find("*/", i + 2);
      if (pos == kNpos) {
        out.templatable = false;
        Emit(sql.substr(i));
        i = sql.size();
        return true;
      }
      const SV body = sql.substr(i + 2, pos - (i + 2));
      if (body.find("/*") != kNpos || body.find('\0') != kNpos) {
        out.templatable = false;
        Emit(sql.substr(i, pos + 2 - i));
      } else if (!body.empty() && body.front() == '+') {
        Emit(sql.substr(i, pos + 2 - i));
      } else {
        EmitRaw(sql.substr(i, pos + 2 - i));
        EmitSepSpace();
      }
      i = pos + 2;
      return true;
    }
    return false;
  }
  void EmitTrivia() {
    while (i < sql.size()) {
      if (IsSpace(sql[i])) {
        EmitSpaces();
      } else if (!TryConsumeComment()) {
        break;
      }
    }
  }
  [[nodiscard]] size_t PeekNextNonTrivia(size_t pos) const noexcept {
    while (pos < sql.size()) {
      if (IsSpace(sql[pos])) {
        ++pos;
      } else if (pos + 1 < sql.size() && sql[pos] == '-' &&
                 sql[pos + 1] == '-') {
        const size_t nl = sql.find('\n', pos + 2);
        pos = nl == kNpos ? sql.size() : nl + 1;
      } else if (pos + 1 < sql.size() && sql[pos] == '/' &&
                 sql[pos + 1] == '*') {
        const size_t end = sql.find("*/", pos + 2);
        if (end == kNpos) {
          return sql.size();
        }
        pos = end + 2;
      } else {
        break;
      }
    }
    return pos;
  }
  [[nodiscard]] bool StartsWithBindableStringAt(size_t pos) const noexcept {
    if (pos >= sql.size()) {
      return false;
    }
    if (sql[pos] == '\'') {
      return true;
    }
    if (sql[pos] == '"') {
      const size_t run =
          std::min(sql.find_first_not_of('"', pos), sql.size()) - pos;
      return run == 3 || run >= 6;
    }
    return false;
  }
  void AdvanceQuoted(char quote, bool backslash_escapes) {
    ++i;
    while (i < sql.size()) {
      if (backslash_escapes && sql[i] == '\\' && i + 1 < sql.size()) {
        i += 2;
      } else if (sql[i++] == quote) {
        if (i < sql.size() && sql[i] == quote) {
          ++i;
        } else {
          break;
        }
      }
    }
  }
  void AppendInline(Value val, SV fp) {
    out.base_parameters.push_back(std::move(val));
    out.dollar_slot_indices.emplace_back(nullopt);
    out.fingerprint.append(fp);
  }
  [[nodiscard]] bool EndsWithKeyword(size_t end, SV kw) const {
    return kw.size() <= end && KeywordAt(sql, end - kw.size(), kw) &&
           (end == kw.size() || sql[end - kw.size() - 1] != '.');
  }
  [[nodiscard]] bool EndsWithAnyKeyword(size_t end,
                                        std::initializer_list<SV> kws) const {
    return std::any_of(kws.begin(), kws.end(),
                       [&](SV kw) { return EndsWithKeyword(end, kw); });
  }

  StatusOr<bool> TryConsumeDollarParam(bool allow_slot) {
    if (dollar_params == nullptr || i + 1 >= sql.size() || sql[i] != '$' ||
        !IsDigit(sql[i + 1]) || (i > 0 && IsIdentChar(sql[i - 1]))) {
      return false;
    }
    size_t end = i + 1;
    while (end < sql.size() && IsDigit(sql[end])) {
      ++end;
    }
    if (end < sql.size() && IsIdentChar(sql[end])) {
      return false;
    }
    size_t num = 0;
    const SV digits = sql.substr(i + 1, end - i - 1);
    if (!TryParseInt(digits, &num) || num == 0) {
      return InvArg("there is no parameter $" + Str(digits));
    }
    if (num > dollar_params->size()) {
      return ParamOutOfRange(digits, dollar_params->size());
    }
    out.required_parameter_count = std::max(out.required_parameter_count, num);
    const Value& val = (*dollar_params)[num - 1];
    const bool is_typed_kw_arg =
        val.type == VT::kVarChar &&
        EndsWithAnyKeyword(last_non_trivia_end,
                           {"DATE", "TIMESTAMP", "DATETIME", "TIME", "NUMERIC",
                            "DECIMAL", "BIGNUMERIC", "BIGDECIMAL", "JSON"});
    const Str expanded_lit =
        is_typed_kw_arg ? QuoteSqlLiteral(val.value.varchar_value, false)
                        : FormatValueAsSqlLiteral(val);
    Str parse_lit_buf;
    SV parse_lit = expanded_lit, fp_lit = expanded_lit;
    optional<Value> bind_default;
    const bool can_bind =
        allow_slot && like_stage == 0 && !val.IsNull() &&
        val.type != VT::kNull &&
        !EndsWithAnyKeyword(last_non_trivia_end,
                            {"DATETIME", "TIME", "NUMERIC", "DECIMAL",
                             "BIGNUMERIC", "BIGDECIMAL", "JSON"});
    if (can_bind) {
      if (val.type == VT::kInt64 && !val.IsUnsigned() && val.Collation() == 0) {
        parse_lit = val.value.int_value < 0 ? "0" : parse_lit;
        fp_lit = "0";
        bind_default = Value(int64_t{0});
      } else if (val.type == VT::kDouble &&
                 std::isfinite(val.value.double_value)) {
        parse_lit = std::signbit(val.value.double_value) ? "0.0" : parse_lit;
        fp_lit = "0.0";
        bind_default = Value(0.0);
      } else if (val.type == VT::kVarChar) {
        const SV sv = val.value.varchar_value;
        if (sv.find('\0') == kNpos &&
            (!EndsWithKeyword(last_non_trivia_end, "TIMESTAMP") ||
             ParseTimestampText(sv).has_value())) {
          if (val.Collation() != 0 && !is_typed_kw_arg) {
            parse_lit_buf = QuoteSqlLiteral(sv, false);
            parse_lit = parse_lit_buf;
          }
          fp_lit = "'?'";
          bind_default = Value(Str());
        }
      } else if (val.type == VT::kBytes && !val.IsVector()) {
        fp_lit = "'?'";
        bind_default = Value::Bytes(Str());
      } else if (val.type == VT::kDate) {
        fp_lit = "DATE '?'";
        bind_default = val;
      } else if (val.type == VT::kTimestamp) {
        fp_lit = "TIMESTAMP '?'";
        bind_default = val;
      } else if (val.type == VT::kDatetime) {
        if (const auto rt = ParseDatetimeText(val.AsString());
            rt.has_value() && *rt == val.AsDatetime()) {
          fp_lit = "DATETIME '?'";
          bind_default = val;
        }
      } else if (val.type == VT::kTime) {
        if (const auto rt = ParseTimeText(val.AsString());
            rt.has_value() && *rt == val.AsTimeNanos()) {
          fp_lit = "TIME '?'";
          bind_default = val;
        }
      }
    }
    if (bind_default) {
      out.base_parameters.push_back(std::move(*bind_default));
      out.dollar_slot_indices.emplace_back(num - 1);
    } else {
      out.templatable = false;
    }
    out.fingerprint.append(fp_lit);
    for (auto [dst, lit] : {std::pair{&out.expanded_sql, SV(expanded_lit)},
                            std::pair{&out.parse_sql, parse_lit}}) {
      if (lit.starts_with('-') && dst->ends_with('-')) {
        dst->push_back(' ');
      }
      dst->append(lit);
    }
    i = last_non_trivia_end = end;
    dec_cast_stage = (dec_cast_stage == 2 || dec_cast_stage == 3) ? 4 : 0;
    select_as_stage = 0;
    FinishDirectLikeRhs();
    return true;
  }

  // Consumes optional `(p[, s])` precision/scale digits after `AS DECIMAL` /
  // `AS NUMERIC` verbatim into the fingerprint without creating parameter
  // slots.
  bool TryConsumeDecimalTypeParams() {
    size_t p = i;
    const auto skip_ws = [&] {
      while (p < sql.size() && IsSpace(sql[p])) {
        ++p;
      }
    };
    const auto read_digits = [&] {
      const size_t d0 = p;
      while (p < sql.size() && IsDigit(sql[p])) {
        ++p;
      }
      return p > d0;
    };
    skip_ws();
    if (p < sql.size() && sql[p] == ')') {
      return true;
    }
    if (p >= sql.size() || sql[p] != '(') {
      return false;
    }
    ++p;
    skip_ws();
    if (!read_digits()) {
      return false;
    }
    skip_ws();
    if (p < sql.size() && sql[p] == ',') {
      ++p;
      skip_ws();
      if (!read_digits()) {
        return false;
      }
      skip_ws();
    }
    if (p >= sql.size() || sql[p] != ')') {
      return false;
    }
    ++p;
    Emit(sql.substr(i, p - i));
    i = p;
    return true;
  }

  Status ConsumeStructuralArg(bool allow_sign_dot, bool allow_quoted_interval) {
    EmitTrivia();
    ASSIGN_OR_RETURN(bool, handled, TryConsumeDollarParam(false));
    if (handled) {
      return kOk;
    }
    const size_t start = i;
    AdvanceWhile([&](char c) {
      return IsDigit(c) ||
             (allow_sign_dot && (c == '.' || c == '-' || c == '+'));
    });
    if (allow_quoted_interval && i < sql.size() && sql[i] == '\'') {
      AdvanceQuoted('\'', true);
    }
    if (i > start) {
      Emit(sql.substr(start, i - start));
      last_non_trivia_end = i;
    }
    return kOk;
  }

  Status ConsumeLimitOffsetArg(bool is_fetch, bool is_offset) {
    EmitTrivia();
    ASSIGN_OR_RETURN(bool, handled, TryConsumeDollarParam(false));
    if (handled) {
      if (is_offset) {
        saw_offset = true;
      }
      return kOk;
    }
    if (i >= sql.size()) {
      if (is_fetch) {
        out.templatable = false;
      }
      return kOk;
    }
    const char c = sql[i];
    if (IsDigit(c)) {
      if (is_offset) {
        saw_offset = true;
      }
      const size_t start = i;
      AdvanceWhile(IsDigit);
      const bool pure_int =
          i == sql.size() || (!IsIdentChar(sql[i]) && sql[i] != '.');
      if (!pure_int) {
        AdvanceWhile([](char x) {
          return IsIdentChar(x) || x == '.' || x == '+' || x == '-';
        });
        out.templatable = false;
        Emit(sql.substr(start, i - start));
        last_non_trivia_end = i;
        return kOk;
      }
      const SV tok = sql.substr(start, i - start);
      const size_t next_nt = PeekNextNonTrivia(i);
      const bool followed_by_op =
          next_nt < sql.size() &&
          SV("+-*/%&|^<>~!=[(:`#").find(sql[next_nt]) != kNpos;
      const bool followed_by_percent =
          is_fetch && KeywordAt(sql, next_nt, "PERCENT");
      EmitRaw(tok);
      int64_t val = 0;
      if (followed_by_op || followed_by_percent || !TryParseInt(tok, &val)) {
        out.templatable = false;
        out.fingerprint.append(tok);
      } else if (val == 0) {
        // Keep 0 verbatim so LIMIT 0 / OFFSET 0 stay distinct from positive
        // parameterized bounds (SelectStatement carries no has_offset_ flag).
        out.fingerprint.append(tok);
      } else {
        if (!is_offset && !is_fetch) {
          saw_param_limit = true;
        }
        AppendInline(Value(val), "?");
      }
      last_non_trivia_end = i;
      return kOk;
    }
    if (c == '+' || c == '-' || c == '(' || c == '.' || c == '#' || c == '~' ||
        c == '\'' || c == '"' || c == '`') {
      if (is_offset) {
        saw_offset = true;
      }
      out.templatable = false;
      if (c == '+' || c == '-' || c == '.') {
        const size_t start = i;
        AdvanceWhile([](char x) {
          return IsDigit(x) || x == '.' || x == '+' || x == '-';
        });
        Emit(sql.substr(start, i - start));
        last_non_trivia_end = i;
      }
      return kOk;
    }
    if (is_fetch) {
      // Omitted count (e.g. `FETCH FIRST ROW ONLY`) lowers to LIMIT 1 without
      // a literal token in SQL text.
      out.templatable = false;
      return kOk;
    }
    if (!is_offset) {
      if ((IsAlpha(c) || c == '_') && !KeywordAt(sql, i, "ALL")) {
        out.templatable = false;
      }
      return kOk;
    }
    if (IsAlpha(c) || c == '_') {
      if (KeywordAt(sql, i, "ROWS") || KeywordAt(sql, i, "ROW") ||
          KeywordAt(sql, i, "CAST") || KeywordAt(sql, i, "SAFE_CAST") ||
          KeywordAt(sql, i, "CASE")) {
        out.templatable = false;
      } else {
        size_t p = i;
        while (p < sql.size() && IsIdentChar(sql[p])) {
          ++p;
        }
        p = PeekNextNonTrivia(p);
        if (p < sql.size() && sql[p] == '(') {
          out.templatable = false;
        }
      }
    }
    return kOk;
  }

  void ScanStringLiteral(bool is_triple, char quote) {
    const size_t quote_pos = i;
    bool is_raw = false, is_bytes = false;
    size_t p = quote_pos;
    for (; quote_pos - p < 3 && p > 0; --p) {
      const char c = AsciiToUpper(sql[p - 1]);
      if (c != 'B' && c != 'R') {
        break;
      }
      (c == 'B' ? is_bytes : is_raw) = true;
    }
    if (p > 0 && (IsAlnum(sql[p - 1]) || sql[p - 1] == '_')) {
      is_bytes = is_raw = false;
    }
    const SV delim = sql.substr(quote_pos, is_triple ? 3 : 1);
    i += delim.size();
    Str literal;
    bool closed = false;
    while (i < sql.size()) {
      if (!is_raw && sql[i] == '\\' && i + 1 < sql.size()) {
        literal.append(sql.substr(i, 2));
        i += 2;
      } else if (sql.substr(i).starts_with(delim)) {
        i += delim.size();
        if (!is_triple && i < sql.size() && sql[i] == '\'') {
          literal.push_back('\'');
          ++i;
        } else {
          closed = true;
          break;
        }
      } else {
        literal.push_back(sql[i++]);
      }
    }
    out.templatable = out.templatable && closed;
    EmitRaw(sql.substr(quote_pos, i - quote_pos));
    bool decode_ok = true;
    if (!is_raw) {
      if (auto dec = DecodeStringEscapes(literal, is_bytes, is_triple, quote)) {
        literal = dec.MoveValue();
      } else {
        out.templatable = decode_ok = false;
      }
    }
    optional<TimestampValue> parsed_ts;
    optional<TimestampValue> parsed_dt;
    optional<int64_t> parsed_time;
    optional<Numeric128> parsed_num;
    if (decode_ok) {
      const size_t kw_end = (is_raw || is_bytes) ? 0 : last_non_trivia_end;
      if (EndsWithKeyword(kw_end, "TIMESTAMP")) {
        parsed_ts = ParseTimestampText(literal);
        if (!parsed_ts.has_value()) {
          out.templatable = false;
        }
      } else if (EndsWithKeyword(kw_end, "DATETIME")) {
        parsed_dt = ParseDatetimeText(literal);
        if (!parsed_dt.has_value()) {
          out.templatable = false;
        }
      } else if (EndsWithKeyword(kw_end, "TIME")) {
        parsed_time = ParseTimeText(literal);
        if (!parsed_time.has_value()) {
          out.templatable = false;
        }
      } else if (EndsWithAnyKeyword(kw_end, {"NUMERIC", "DECIMAL"})) {
        if (auto num = Numeric128::Parse(literal, Numeric128::kDefaultPrecision,
                                         Numeric128::kDefaultScale);
            num.HasValue()) {
          parsed_num = num.MoveValue();
        } else {
          out.templatable = false;
        }
      }
      last_non_trivia_end = i;
    }
    const bool is_typed_literal =
        parsed_ts.has_value() || parsed_dt.has_value() ||
        parsed_time.has_value() || parsed_num.has_value();
    SV fp = "'?'";
    if (like_stage != 0) {
      if (!decode_ok || is_bytes || is_typed_literal ||
          HasTrailingUnescapedBackslash(literal)) {
        out.templatable = false;
      } else if (HasUnescapedLikeUnderscore(literal)) {
        // Isolate unescaped '_' patterns from safe '%'/'literal' LIKE slots so
        // they cannot reuse a pushed-down plan that throws under `und:ci`.
        fp = "'?_'";
      }
      // Keep like_stage == 1 across adjacent string literals (GoogleSQL
      // concatenates e.g. `LIKE 'a' 'bad\\'`); any following keyword,
      // operator, or delimiter resets it.
    }
    Value inline_val =
        parsed_ts.has_value()     ? Value::Timestamp(*parsed_ts)
        : parsed_dt.has_value()   ? Value::Datetime(*parsed_dt)
        : parsed_time.has_value() ? Value::TimeFromNanos(*parsed_time)
        : parsed_num.has_value()  ? Value::Numeric(*parsed_num)
        : (decode_ok && is_bytes) ? Value::Bytes(std::move(literal))
                                  : Value(std::move(literal));
    AppendInline(std::move(inline_val), fp);
    dec_cast_stage = 0;
    select_as_stage = 0;
  }

  Status ScanWord(bool was_stmt_start) {
    const size_t prev_end = last_non_trivia_end;
    const bool after_dot = prev_end > 0 && sql[prev_end - 1] == '.';
    const bool after_lbracket = prev_end > 0 && sql[prev_end - 1] == '[';
    const bool after_with = EndsWithKeyword(prev_end, "WITH");
    const bool after_as = EndsWithKeyword(prev_end, "AS");
    const size_t start = i;
    const bool start_ok = start == 0 || !IsIdentChar(sql[start - 1]);
    while (i < sql.size() && IsIdentChar(sql[i]) &&
           (sql[i] != '$' || DollarQuoteDelimiterEnd(sql, i) <= i + 1)) {
      ++i;
    }
    const SV raw = sql.substr(start, i - start);
    std::array<char, 24> up_buf{};
    SV up;
    if (!after_dot && start_ok && (i == sql.size() || !IsIdentChar(sql[i])) &&
        raw.size() <= up_buf.size()) {
      for (size_t k = 0; k < raw.size(); ++k) {
        up_buf[k] = AsciiToUpper(raw[k]);
      }
      up = {up_buf.data(), raw.size()};
    }
    if (select_as_stage == 2 && up != "VALUE") {
      out.templatable = false;
    }
    if (up == "SELECT") {
      select_as_stage = 1;
    } else if (select_as_stage == 1 && (up == "ALL" || up == "DISTINCT")) {
      select_as_stage = 1;
    } else if (select_as_stage == 1 && up == "AS") {
      select_as_stage = 2;
    } else {
      select_as_stage = 0;
    }
    const bool after_lit_as = (dec_cast_stage == 5);
    if (up == "CAST" || up == "SAFE_CAST") {
      dec_cast_stage = 1;
    } else if (up == "AS") {
      dec_cast_stage = (dec_cast_stage == 4) ? 5 : 0;
    } else {
      dec_cast_stage = 0;
    }
    const bool is_str_prefix =
        (up == "R" || up == "B" || up == "RB" || up == "BR") &&
        i < sql.size() && (sql[i] == '\'' || sql[i] == '"');
    if (is_str_prefix &&
        EndsWithAnyKeyword(prev_end, {"DATETIME", "TIME", "TIMESTAMP",
                                      "NUMERIC", "DECIMAL"})) {
      out.templatable = false;
    }
    if (like_stage != 2) {
      if (up == "LIKE" || up == "ILIKE") {
        like_stage = 1;
        like_paren_depth = 0;
      } else if (like_stage == 1 && up != "ANY" && up != "ALL" &&
                 up != "SOME" && !is_str_prefix) {
        like_stage = 0;
      }
    }
    const bool is_decimal_kw = up == "NUMERIC" || up == "DECIMAL";
    const bool is_typed_lit_kw = is_decimal_kw || up == "DATE" ||
                                 up == "TIMESTAMP" || up == "DATETIME" ||
                                 up == "TIME";
    const bool is_filter_after_limit = saw_param_limit && up == "FILTER";
    const size_t next_nt = (is_typed_lit_kw || is_filter_after_limit ||
                            (up == "OFFSET" && !after_lbracket && !after_with))
                               ? PeekNextNonTrivia(i)
                               : kNpos;
    if (is_filter_after_limit &&
        ((prev_end > 0 && sql[prev_end - 1] == ')') ||
         (next_nt < sql.size() &&
          (sql[next_nt] == '(' || sql[next_nt] == '#')))) {
      // ISO `FILTER (WHERE ...)` is rewritten ahead of aggregate-local LIMIT
      // in GoogleSQL frontend normalization, reordering literals vs SQL text.
      out.templatable = false;
    }
    const bool followed_by_str =
        is_typed_lit_kw && StartsWithBindableStringAt(next_nt);
    const bool is_offset_clause = up == "OFFSET" && !after_lbracket &&
                                  !after_with && next_nt < sql.size() &&
                                  IsDigit(sql[next_nt]);
    const bool is_stmt_lead_kw =
        was_stmt_start && (up == "INSERT" || up == "UPDATE" || up == "DELETE" ||
                           up == "DROP" || up == "TRUNCATE" || up == "ALTER");
    const bool should_upper =
        !up.empty() &&
        ((IsReservedSqlKeyword(up) && !after_as) || is_stmt_lead_kw ||
         followed_by_str || is_offset_clause || up == "ASSERT_ROWS_MODIFIED");
    out.fingerprint.append(should_upper ? up : raw);
    EmitRaw(raw);
    last_non_trivia_end = i;
    if (up == "FETCH") {
      EmitTrivia();
      const size_t n = KeywordAt(sql, i, "FIRST")  ? 5
                       : KeywordAt(sql, i, "NEXT") ? 4
                                                   : 0;
      if (n == 5) {
        out.fingerprint.append("FIRST");
        EmitRaw(sql.substr(i, 5));
        i += 5;
        last_non_trivia_end = i;
      } else if (n == 4) {
        out.fingerprint.append("NEXT");
        EmitRaw(sql.substr(i, 4));
        i += 4;
        last_non_trivia_end = i;
      }
      if (saw_offset) {
        out.templatable = false;
      }
      RETURN_IF_FAIL(ConsumeLimitOffsetArg(/*is_fetch=*/true,
                                           /*is_offset=*/false));
    } else if (up == "LIMIT") {
      RETURN_IF_FAIL(ConsumeLimitOffsetArg(/*is_fetch=*/false,
                                           /*is_offset=*/false));
    } else if (up == "OFFSET" && !after_lbracket && !after_with) {
      RETURN_IF_FAIL(ConsumeLimitOffsetArg(/*is_fetch=*/false,
                                           /*is_offset=*/true));
    } else if (up == "INTERVAL" || up == "ASSERT_ROWS_MODIFIED") {
      RETURN_IF_FAIL(
          ConsumeStructuralArg(up != "ASSERT_ROWS_MODIFIED", up == "INTERVAL"));
    } else if (is_decimal_kw) {
      if (after_as) {
        if (after_lit_as || !TryConsumeDecimalTypeParams()) {
          out.templatable = false;
        } else {
          last_non_trivia_end = i;
        }
      } else if (!followed_by_str) {
        out.templatable = false;
      }
    } else if (up == "BIGNUMERIC" || up == "BIGDECIMAL" ||
               (up == "NEW" && !after_as) ||
               (was_stmt_start && (up == "CREATE" || up == "DROP"))) {
      out.templatable = false;
    }
    return kOk;
  }

  void ScanNumber() {
    if (sql[i] == '0' && i + 1 < sql.size() &&
        AsciiToUpper(sql[i + 1]) == 'X') {
      size_t h = i + 2;
      while (h < sql.size() && std::isxdigit(U8(sql[h])) != 0) {
        ++h;
      }
      if (h > i + 2) {
        out.templatable = false;
        Emit(sql.substr(i, h - i));
        i = last_non_trivia_end = h;
        dec_cast_stage = 0;
        select_as_stage = 0;
        FinishDirectLikeRhs();
        return;
      }
    }
    const size_t begin = i;
    AdvanceWhile(IsDigit);
    bool is_float = (i < sql.size() && sql[i] == '.');
    if (is_float) {
      ++i;
      AdvanceWhile(IsDigit);
    }
    if (i < sql.size() && AsciiToUpper(sql[i]) == 'E') {
      is_float = true;
      i += (i + 1 < sql.size() && (sql[i + 1] == '+' || sql[i + 1] == '-')) ? 2
                                                                            : 1;
      AdvanceWhile(IsDigit);
    }
    const SV token = sql.substr(begin, i - begin);
    EmitRaw(token);
    double d = 0;
    int64_t v = 0;
    if (is_float ? TryParseDouble(token, &d) : TryParseInt(token, &v)) {
      AppendInline(is_float ? Value(d) : Value(v), is_float ? "0.0" : "0");
    } else {
      out.templatable = false;
      out.fingerprint.append(token);
    }
    last_non_trivia_end = i;
    dec_cast_stage = (dec_cast_stage == 2 || dec_cast_stage == 3) ? 4 : 0;
    select_as_stage = 0;
    FinishDirectLikeRhs();
  }

  StatusOr<ParameterizedTemplatePlan> Run() {
    out.fingerprint.reserve(sql.size());
    if (dollar_params != nullptr) {
      out.expanded_sql.reserve(sql.size());
      out.parse_sql.reserve(sql.size());
    }
    out.templatable = true;
    while (i < sql.size()) {
      const char ch = sql[i], next = i + 1 < sql.size() ? sql[i + 1] : '\0';
      if (IsSpace(ch)) {
        EmitSpaces();
        continue;
      }
      if (TryConsumeComment()) {
        continue;
      }
      if (ch == '#' && (like_stage != 0 || select_as_stage != 0)) {
        // GoogleSQL `# ... \n` line comments are not stripped above; fail
        // closed whenever `#` appears inside a LIKE/ILIKE RHS or SELECT AS
        // prefix so it cannot hide or prematurely terminate tracked tokens.
        out.templatable = false;
      }
      if (ch == '@' && next == '{' && select_as_stage != 0) {
        out.templatable = false;
      }
      const bool was_stmt_start = std::exchange(at_stmt_start, false);
      const size_t dbl_run =
          ch == '"' ? std::min(sql.find_first_not_of('"', i), sql.size()) - i
                    : 0;
      const bool triple_double = dbl_run == 3 || dbl_run >= 6;
      if (ch == '\'' || triple_double) {
        ScanStringLiteral(sql.substr(i).starts_with("'''") || triple_double,
                          triple_double ? '"' : '\'');
        continue;
      }
      if (ch == '"' || ch == '`') {
        if (select_as_stage == 2) {
          out.templatable = false;
        }
        if (ch == '"' &&
            (like_stage != 0 ||
             EndsWithAnyKeyword(last_non_trivia_end,
                                {"DATETIME", "TIME", "NUMERIC", "DECIMAL"}))) {
          // GoogleSQL double-quoted strings concatenate with adjacent single-
          // quoted strings (e.g. `LIKE "" 'bad\\'`) and can carry typed
          // literal payloads; fail closed instead of leaving them unbound.
          out.templatable = false;
        }
        const size_t start = i;
        AdvanceQuoted(ch, false);
        Emit(sql.substr(start, i - start));
        last_non_trivia_end = i;
        dec_cast_stage = 0;
        select_as_stage = 0;
        FinishDirectLikeRhs();
        continue;
      }
      if (ch == '$') {
        if (const size_t d_end = DollarQuoteDelimiterEnd(sql, i);
            d_end > i + 1) {
          const SV delim = sql.substr(i, d_end - i);
          const size_t close = sql.find(delim, d_end);
          const size_t next_i =
              close == kNpos ? sql.size() : close + delim.size();
          EmitRaw(sql.substr(i, next_i - i));
          Str dq(sql.substr(d_end, std::min(close, sql.size()) - d_end));
          SV fp = "'?'";
          if (like_stage != 0) {
            if (close == kNpos || HasTrailingUnescapedBackslash(dq)) {
              out.templatable = false;
            } else if (HasUnescapedLikeUnderscore(dq)) {
              fp = "'?_'";
            }
          }
          AppendInline(Value(std::move(dq)), fp);
          i = last_non_trivia_end = next_i;
          dec_cast_stage = 0;
          select_as_stage = 0;
          continue;
        }
        ASSIGN_OR_RETURN(bool, handled, TryConsumeDollarParam(true));
        if (handled) {
          continue;
        }
      }
      if (IsAlpha(ch) || ch == '_') {
        RETURN_IF_FAIL(ScanWord(was_stmt_start));
        continue;
      }
      if ((IsDigit(ch) || (ch == '.' && IsDigit(next))) &&
          (i == 0 || !IsIdentChar(sql[i - 1]))) {
        ScanNumber();
        continue;
      }
      if (ch == '|' && next == '>') {
        // Pipe operators wrap earlier clauses (e.g. `|> LIMIT 5 |> SELECT ...`)
        // into derived tables, reversing literal order relative to SQL text.
        out.templatable = false;
      }
      select_as_stage = 0;
      at_stmt_start = (ch == ';');
      if (ch == '(') {
        dec_cast_stage = (dec_cast_stage == 1 || dec_cast_stage == 2) ? 2
                         : (dec_cast_stage == 3)                      ? 3
                                                                      : 0;
      } else if (ch == '+' || ch == '-') {
        dec_cast_stage = (dec_cast_stage == 2 || dec_cast_stage == 3) ? 3 : 0;
      } else if (ch == ')') {
        dec_cast_stage = (dec_cast_stage == 4) ? 4 : 0;
      } else {
        dec_cast_stage = 0;
      }
      if (ch == ';') {
        like_stage = 0;
        like_paren_depth = 0;
        saw_offset = false;
        saw_param_limit = false;
      } else if (ch == '(') {
        if (like_stage == 1) {
          like_stage = 2;
          like_paren_depth = 1;
        } else if (like_stage == 2) {
          ++like_paren_depth;
        }
      } else if (ch == ')') {
        if (like_stage == 2) {
          if (like_paren_depth > 1) {
            --like_paren_depth;
          } else {
            like_paren_depth = 0;
            like_stage = 0;
          }
        } else {
          FinishDirectLikeRhs();
        }
      } else {
        FinishDirectLikeRhs();
      }
      Emit(sql.substr(i++, 1));
      last_non_trivia_end = i;
    }
    while (!out.fingerprint.empty() && out.fingerprint.back() == ' ') {
      out.fingerprint.pop_back();
    }
    out.templatable = out.templatable && !out.base_parameters.empty();
    return std::move(out);
  }
};

}  // namespace

SqlTemplate ExtractSqlTemplate(SV sql) {
  if (auto s = SqlScanner{.sql = sql, .dollar_params = nullptr}.Run();
      s.HasValue()) {
    auto p = s.MoveValue();
    return {.fingerprint = std::move(p.fingerprint),
            .parameters = std::move(p.base_parameters),
            .templatable = p.templatable};
  }
  return {};
}

StatusOr<ParameterizedTemplatePlan> ExpandDollarParameters(
    SV sql, const vector<Value>& parameters) {
  return SqlScanner{.sql = sql, .dollar_params = &parameters}.Run();
}

StatusOr<vector<Value>> BindParameterizedSlots(
    const ParameterizedTemplatePlan& plan, const vector<Value>& parameters) {
  if (parameters.size() < plan.required_parameter_count) {
    return ParamOutOfRange(to_string(plan.required_parameter_count),
                           parameters.size());
  }
  vector<Value> bound = plan.base_parameters;
  for (size_t i = 0; i < plan.dollar_slot_indices.size(); ++i) {
    if (const auto slot = plan.dollar_slot_indices[i]) {
      if (*slot >= parameters.size()) {
        return InvArg("parameter index $" + to_string(*slot + 1) +
                      " out of range");
      }
      bound[i] = parameters[*slot];
    }
  }
  return bound;
}

StatusOr<std::unique_ptr<Statement>> BindStatementLiterals(
    const Statement& statement, const vector<Value>& parameters) {
  Binder binder{.params = parameters};
  std::unique_ptr<Statement> bound;
  switch (statement.Type()) {
    case StatementType::kSelect: {
      ASSIGN_OR_RETURN(SelectPtr, sel,
                       binder.BindSelect(dynamic_cast<const Stmt&>(statement)));
      bound = std::make_unique<Stmt>(std::move(*sel));
      break;
    }
    case StatementType::kInsert: {
      auto out = std::make_unique<InsertStatement>(
          dynamic_cast<const InsertStatement&>(statement));
      RETURN_IF_FAIL(binder.Bind(out->MutableValues()));
      if (auto q = out->Query(); q != nullptr) {
        RETURN_IF_FAIL(binder.Bind(q));
        out->SetQuery(std::move(q));
      }
      if (out->HasOnConflict()) {
        auto& oc = out->MutableOnConflict();
        RETURN_IF_FAIL(binder.Bind(oc.conflict_updates, oc.conflict_where));
      }
      RETURN_IF_FAIL(binder.Bind(out->MutableReturning()));
      bound = std::move(out);
      break;
    }
    case StatementType::kUpdate: {
      const auto& upd = dynamic_cast<const UpdateStatement&>(statement);
      auto sets = upd.SetClause();
      auto where = upd.WhereClause();
      RETURN_IF_FAIL(binder.Bind(sets, where));
      auto out = std::make_unique<UpdateStatement>(
          upd.TableName(), std::move(sets), std::move(where));
      out->SetAssertRowsModified(upd.AssertRowsModified());
      out->SetAlias(upd.Alias());
      auto items = upd.NestedItems();
      for (auto& it : items) {
        RETURN_IF_FAIL(binder.Bind(it.predicate, it.set_value, it.insert_values,
                                   it.insert_query));
      }
      out->SetNestedItems(std::move(items));
      bound = std::move(out);
      break;
    }
    case StatementType::kDelete: {
      const auto& del = dynamic_cast<const DeleteStatement&>(statement);
      auto where = del.WhereClause();
      RETURN_IF_FAIL(binder.Bind(where));
      auto out =
          std::make_unique<DeleteStatement>(del.TableName(), std::move(where));
      out->SetAssertRowsModified(del.AssertRowsModified());
      out->SetAlias(del.Alias());
      bound = std::move(out);
      break;
    }
    case StatementType::kMerge: {
      const auto& m = dynamic_cast<const MergeStatement&>(statement);
      auto src = m.Source();
      auto on = m.OnCondition();
      RETURN_IF_FAIL(binder.Bind(src, on));
      auto out = std::make_unique<MergeStatement>(
          m.TargetTable(), std::move(src), m.SourceAlias(), std::move(on));
      out->SetTargetAlias(m.TargetAlias());
      auto clauses = m.Clauses();
      for (auto& cl : clauses) {
        RETURN_IF_FAIL(binder.Bind(cl.condition, cl.action.set_clause,
                                   cl.action.insert_values));
      }
      out->SetClauses(std::move(clauses));
      out->SetDesugaredFromUpdate(m.DesugaredFromUpdate());
      bound = std::move(out);
      break;
    }
    default:
      return InvArg("SQL template does not bind DDL");
  }
  if (binder.index != parameters.size()) {
    return InvArg("SQL template parameter count mismatch");
  }
  return bound;
}

}  // namespace tinylamb
