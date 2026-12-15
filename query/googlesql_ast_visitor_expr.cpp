/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <deque>
#include <exception>
#include <limits>
#include <system_error>

#include "common/platform/process.hpp"
#include "common/platform/time_format.hpp"
#include "common/platform/time_zone.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/expression_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/unary_expression.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace ast_visitor_detail {

thread_local std::vector<UdfExpansionFrame> t_udf_frames;
thread_local std::vector<std::unordered_set<std::string>> t_udf_bound_masks;
thread_local std::unordered_map<std::string, NamedWindowParts> t_named_windows;

namespace {

using AstNode = GoogleSqlAstNode;
using Expr = Expression;
using ExprOr = StatusOr<Expr>;
using StrOr = StatusOr<std::string>;
using SV = std::string_view;
using SelectPtr = std::shared_ptr<SelectStatement>;
using std::string;
using ExprVec = std::vector<Expr>;
using StrVec = std::vector<string>;

constexpr size_t kNpos = SV::npos;
// Kept well below the ~140-frame ASan stack limit on an 8 MiB stack.
constexpr size_t kMaxExpressionDepth = 64;
thread_local size_t t_expression_depth = 0;

unsigned char U8(char c) { return static_cast<unsigned char>(c); }
bool IsSpace(char c) { return std::isspace(U8(c)) != 0; }
bool IsDigit(char c) { return '0' <= c && c <= '9'; }
bool IsAlpha(char c) { return std::isalpha(U8(c)) != 0; }
bool IsAlnum(char c) { return std::isalnum(U8(c)) != 0; }
bool IsAllDigits(SV s) { return !s.empty() && std::ranges::all_of(s, IsDigit); }
bool IsHexPrefix(SV s) {
  return s.size() >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X');
}
bool IsUtcGmtOffset(SV s) {
  return s.starts_with("UTC+") || s.starts_with("UTC-") ||
         s.starts_with("GMT+") || s.starts_with("GMT-");
}
bool IsDecimalBase(SV b) {
  return In(b, {"NUMERIC", "DECIMAL", "BIGNUMERIC", "BIGDECIMAL"});
}
bool IsStringType(SV t) { return t == "STRING" || t == "VARCHAR"; }
bool IsAnyQuant(SV q) { return q == "ANY" || q == "SOME"; }
bool IsTrueLit(SV s) { return s == "TRUE" || s == "true"; }
Expr StrConst(string s) { return ConstantValueExp(Value(std::move(s))); }
Expr NullConst() { return ConstantValueExp(Value()); }
Expr IntConst(int64_t v) { return ConstantValueExp(Value(v)); }
Expr MaybeNegate(Expr e, bool neg) {
  return neg ? UnaryExpressionExp(std::move(e), UnaryOperation::kNot)
             : std::move(e);
}
Expr MaybeSafe(Expr e, bool safe) {
  return safe ? FunctionCallExp("nulliferror", {std::move(e)}) : std::move(e);
}
size_t ClampLimit(uint64_t v) {
  return static_cast<size_t>(std::min<uint64_t>(
      v, static_cast<uint64_t>(std::numeric_limits<size_t>::max())));
}

template <typename T, size_t N>
constexpr std::optional<T> Lookup(const std::array<std::pair<SV, T>, N>& table,
                                  SV key) {
  for (const auto& [k, v] : table) {
    if (k == key) {
      return v;
    }
  }
  return std::nullopt;
}

template <typename T>
Status SetFrom(T& dst, StatusOr<T> src) {
  if (!src.HasValue()) {
    return src.GetStatus();
  }
  dst = src.MoveValue();
  return Status::kSuccess;
}
Status VisitInto(Expr& dst, const AstNode& n) {
  return SetFrom(dst, VisitExpression(n));
}
Status VisitPush(ExprVec& dst, const AstNode& n) {
  ASSIGN_OR_RETURN(Expr, e, VisitExpression(n));
  dst.push_back(std::move(e));
  return Status::kSuccess;
}

const Value* ConstOf(const Expr& e, ValueType t) {
  if (!e || e->Type() != TypeTag::kConstantValue) {
    return nullptr;
  }
  const Value& v = e->AsConstantValue().GetValue();
  return v.type == t ? &v : nullptr;
}

template <typename Range>
StrVec ExtractKeys(const Range& pairs) {
  StrVec out;
  out.reserve(pairs.size());
  for (const auto& p : pairs) {
    out.push_back(p.first);
  }
  return out;
}

bool StripArrayWrapper(string& type) {
  if (type.starts_with("ARRAY<") && type.back() == '>') {
    type = type.substr(6, type.size() - 7);
    return true;
  }
  return false;
}

std::vector<const AstNode*> NonTrivia(const AstNode& node, size_t start = 0) {
  std::vector<const AstNode*> out;
  if (start < node.children.size()) {
    out.reserve(node.children.size() - start);
  }
  for (size_t i = start; i < node.children.size(); ++i) {
    if (!IsAstTrivia(node.children[i]->kind)) {
      out.push_back(node.children[i].get());
    }
  }
  return out;
}

StatusOr<ExprVec> VisitChildren(const AstNode& node, bool skip_trivia = true) {
  ExprVec out;
  out.reserve(node.children.size());
  for (const auto& c : node.children) {
    if (!skip_trivia || !IsAstTrivia(c->kind)) {
      RETURN_IF_FAIL(VisitPush(out, *c));
    }
  }
  return out;
}

const AstNode* UnnestInnerExpr(const AstNode& unnest,
                               bool* malformed = nullptr) {
  const AstNode* inner = unnest.Child("ExpressionWithOptAlias");
  if (inner == nullptr || inner->children.empty()) {
    if (malformed != nullptr) {
      *malformed = true;
    }
    return nullptr;
  }
  return FirstChildExcept(*inner, {"Location", "Identifier", "Alias"});
}

string JoinParts(const StrVec& parts, size_t start = 0) {
  size_t total = parts.size() > start ? parts.size() - start - 1 : 0;
  for (size_t i = start; i < parts.size(); ++i) {
    total += parts[i].size();
  }
  string out;
  out.reserve(total);
  for (size_t i = start; i < parts.size(); ++i) {
    if (i > start) {
      out += '.';
    }
    out += parts[i];
  }
  return out;
}

Expr MakeQuantified(Expr lhs, Expr arr, string op, string quant) {
  return FunctionCallExp("__quantified__",
                         {std::move(lhs), std::move(arr),
                          StrConst(std::move(op)), StrConst(std::move(quant))});
}

Expr MakeArrayQuery(SelectPtr query, string elem_type) {
  auto aq = std::make_shared<QueryExpression>(std::move(query), nullptr, false,
                                              false);
  aq->SetArrayResult(true);
  aq->SetArrayElementSqlType(std::move(elem_type));
  return aq;
}

// Binds expressions once in a 1-row derived table to avoid re-evaluation.
Expr WrapWithBoundRow(std::vector<NamedExpression> bindings, string alias,
                      bool is_lateral, Expr body) {
  SelectSource src;
  src.query =
      std::make_shared<SelectStatement>(std::move(bindings), StrVec{}, Expr{});
  src.alias = std::move(alias);
  src.is_lateral = is_lateral;
  auto outer = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("", std::move(body))},
      StrVec{}, Expr{});
  outer->SetSources({std::move(src)});
  outer->MarkComplex();
  return QueryExpressionExp(std::move(outer));
}

template <typename Fn>
Expr WrapSingleEval(Expr bound, const Fn& body_fn) {
  constexpr const char* kCol = "__eval_once_v";
  return WrapWithBoundRow({NamedExpression(kCol, std::move(bound))},
                          "__eval_once_src", /*is_lateral=*/true,
                          body_fn(ColumnValueExp(ColumnName("", kCol))));
}

bool ContainsSubqueryExp(const Expr& e) {
  return e && (e->Type() == TypeTag::kQueryExp ||
               std::ranges::any_of(ExpressionChildren(e), ContainsSubqueryExp));
}
bool NeedsSingleEval(const Expr& e) {
  return ContainsVolatileCall(e) || ContainsSubqueryExp(e);
}

StatusOr<uint64_t> ParseDigitsUint64(SV digits, int base, SV label,
                                     const string& raw) {
  auto is_hex = [](char c) {
    return IsDigit(c) || ('a' <= c && c <= 'f') || ('A' <= c && c <= 'F');
  };
  const bool ok = base == 16
                      ? (!digits.empty() && std::ranges::all_of(digits, is_hex))
                      : IsAllDigits(digits);
  if (!ok) {
    return AstErr("malformed " + string(label) + " literal " + raw);
  }
  uint64_t value = 0;
  const auto [ptr, ec] = std::from_chars(
      digits.data(), digits.data() + digits.size(), value, base);
  if (ec != std::errc() || ptr != digits.data() + digits.size()) {
    return AstErr(string(label) + " literal out of range " + raw);
  }
  return value;
}

// Leading integer (or rounded float) of an INTERVAL literal; TryParse governs.
int64_t ParseIntervalAmount(const string& raw) {
  const char* s = raw.c_str();
  auto at_end = [](const char* p) {
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' || *p == '\f' ||
           *p == '\v') {
      ++p;
    }
    return *p == '\0';
  };
  char* end = nullptr;
  errno = 0;
  const long long v = std::strtoll(s, &end, 10);
  if (end != s && errno != ERANGE && at_end(end)) {
    return static_cast<int64_t>(v);
  }
  errno = 0;
  const double dv = std::strtod(s, &end);
  const double r = std::round(dv);
  if (end == s || errno == ERANGE || !at_end(end) || !std::isfinite(r) ||
      r >= 9223372036854775808.0 || r < -9223372036854775808.0) {
    return 0;
  }
  return static_cast<int64_t>(r);
}

StatusOr<double> ParseFloatLiteral(const AstNode& node) {
  // strtod accepts subnormals even when setting ERANGE; reject only inf/junk.
  errno = 0;
  char* end = nullptr;
  const double v = std::strtod(node.detail.c_str(), &end);
  if (end == node.detail.c_str() || *end != '\0' || std::isinf(v)) {
    return AstErr("float literal out of range " + node.detail);
  }
  return v;
}

StrOr DecodeStringEscapesImpl(SV val, bool is_bytes, bool is_triple,
                              char quote) {
  constexpr SV kFrom = "abfnrtv", kTo = "\a\b\f\n\r\t\v";
  auto is_oct = [](char c) { return '0' <= c && c <= '7'; };
  auto parse_hex = [&](size_t pos, size_t n, uint32_t& out) {
    const char* b = val.data() + pos;
    const auto [e, ec] = std::from_chars(b, b + n, out, 16);
    return ec == std::errc{} && e == b + n;
  };
  string out;
  out.reserve(val.size());
  auto emit = [&](uint32_t cp) {
    if (is_bytes) {
      out.push_back(static_cast<char>(cp));
    } else {
      json_doc::AppendUtf8(out, cp);
    }
  };
  for (size_t i = 0; i < val.size(); ++i) {
    if (val[i] != '\\' || i + 1 >= val.size()) {
      out.push_back(val[i]);
      if (is_triple && val[i] == quote && i + 1 < val.size() &&
          val[i + 1] == quote) {
        ++i;
      }
      continue;
    }
    const char next = val[++i];
    if (const size_t pos = kFrom.find(next); pos != kNpos) {
      out.push_back(kTo[pos]);
    } else if (is_oct(next)) {
      if (i + 2 >= val.size() || !is_oct(val[i + 1]) || !is_oct(val[i + 2])) {
        return AstStatus("octal escape requires three digits");
      }
      const uint32_t b = (static_cast<uint32_t>(next - '0') << 6) |
                         (static_cast<uint32_t>(val[i + 1] - '0') << 3) |
                         static_cast<uint32_t>(val[i + 2] - '0');
      i += 2;
      if (is_bytes && b > 0xFF) {
        return AstStatus("octal byte escape exceeds 255");
      }
      emit(b);
    } else if (next == 'x' || next == 'X') {
      uint32_t b = 0;
      if (val.size() - i - 1 < 2 || !parse_hex(i + 1, 2, b)) {
        return AstStatus("invalid hex escape");
      }
      emit(b);
      i += 2;
    } else if (next == 'u' || next == 'U') {
      const size_t n = next == 'u' ? 4 : 8;
      if (is_bytes || val.size() - i - 1 < n) {
        return AstStatus("invalid Unicode escape");
      }
      uint32_t cp = 0;
      if (!parse_hex(i + 1, n, cp) || cp > 0x10FFFF ||
          (cp >= 0xD800 && cp <= 0xDFFF)) {
        return AstStatus("invalid Unicode scalar in escape");
      }
      json_doc::AppendUtf8(out, cp);
      i += n;
    } else {
      out.push_back(next);
    }
  }
  return out;
}

StrOr DecodeLiteralComponents(const AstNode& node, SV kind) {
  const auto parts = node.Children(kind);
  if (parts.size() <= 1) {
    return DecodeSingleComponent(parts.empty() ? node.detail
                                               : parts[0]->detail);
  }
  size_t total = 0;
  for (const AstNode* p : parts) {
    total += p->detail.size();
  }
  string out;
  out.reserve(total);
  for (const AstNode* p : parts) {
    ASSIGN_OR_RETURN(string, piece, DecodeSingleComponent(p->detail));
    out += piece;
  }
  return out;
}
StrOr DecodeBytes(const AstNode& n) {
  return DecodeLiteralComponents(n, "BytesLiteralComponent");
}

StrOr DateOrTimeUnitText(const AstNode& n) {
  if (const auto* id = n.Child("Identifier")) {
    return Identifier(*id);
  }
  return n.detail.starts_with("unit=") ? n.detail.substr(5) : n.detail;
}

StrOr UnqualifiedName(const AstNode& n) {
  if (n.kind == "Identifier") {
    return Identifier(n);
  }
  ASSIGN_OR_RETURN(string, p, Path(n));
  return Contains(p, ".") ? string{} : std::move(p);
}

// Normalizes WEEK(<weekday>) date-part syntax into "week(<weekday>)".
std::optional<string> WeekdayDatePartToken(const AstNode& node) {
  if (node.kind != "FunctionCall" || node.children.size() < 2) {
    return std::nullopt;
  }
  auto name = Path(*node.children.front());
  const auto args = NonTrivia(node, 1);
  if (!name.HasValue() || Lower(name.Value()) != "week" || args.size() != 1) {
    return std::nullopt;
  }
  const AstNode& a = *args[0];
  StrOr text = (a.kind == "Identifier" || a.kind == "PathExpression")
                   ? UnqualifiedName(a)
               : a.kind == "DateOrTimeUnit" ? DateOrTimeUnitText(a)
                                            : StrOr(string{});
  if (!text.HasValue()) {
    return std::nullopt;
  }
  const string lo = Lower(text.Value());
  if (In(lo, {"sunday", "monday", "tuesday", "wednesday", "thursday", "friday",
              "saturday"})) {
    return "week(" + lo + ")";
  }
  return std::nullopt;
}

// Recognizes `SELECT x FROM UNNEST(<expr>) [AS x]` with no extra clauses.
const AstNode* UnnestArrayOfQuantifiedSubquery(const AstNode& query) {
  const AstNode* sel = query.kind == "Select" ? &query : query.Child("Select");
  if ((sel == nullptr) || (FirstChildExcept(*sel, {"Location", "SelectList",
                                                   "FromClause"}) != nullptr)) {
    return nullptr;
  }
  const AstNode* sl = sel->Child("SelectList");
  const AstNode* from = sel->Child("FromClause");
  if ((sl == nullptr) || sl->children.size() != 1 || (from == nullptr) ||
      from->children.size() != 1) {
    return nullptr;
  }
  const AstNode* src = from->children.front().get();
  if ((src == nullptr) || src->kind != "TablePathExpression" ||
      (src->Child("WithOffset") != nullptr) ||
      (src->Child("WithOffsetClause") != nullptr)) {
    return nullptr;
  }
  const AstNode* unnest = src->Child("UnnestExpression");
  return (unnest != nullptr) ? UnnestInnerExpr(*unnest) : nullptr;
}

StatusOr<BinaryOperation> BinaryOp(SV detail) {
  using BO = BinaryOperation;
  static constexpr std::array<std::pair<SV, BO>, 18> kOps = {
      {{"+", BO::kAdd},
       {"-", BO::kSubtract},
       {"*", BO::kMultiply},
       {"/", BO::kDivide},
       {"%", BO::kModulo},
       {"<<", BO::kShiftLeft},
       {">>", BO::kShiftRight},
       {"=", BO::kEquals},
       {"!=", BO::kNotEquals},
       {"<>", BO::kNotEquals},
       {"<", BO::kLessThan},
       {"<=", BO::kLessThanEquals},
       {">", BO::kGreaterThan},
       {">=", BO::kGreaterThanEquals},
       {"LIKE", BO::kLike},
       {"NOT LIKE", BO::kNotLike},
       {"IS DISTINCT FROM", BO::kIsDistinctFrom},
       {"IS NOT DISTINCT FROM", BO::kIsNotDistinctFrom}}};
  if (auto op = Lookup(kOps, detail)) {
    return *op;
  }
  return AstErr("unsupported binary operator " + string(detail));
}

ExprOr FoldBoolean(const AstNode& node, BinaryOperation op) {
  Expr res;
  for (const AstNode* c : NonTrivia(node)) {
    ASSIGN_OR_RETURN(Expr, next, VisitExpression(*c));
    res = res ? BinaryExpressionExp(std::move(res), op, std::move(next))
              : std::move(next);
  }
  return res ? ExprOr(std::move(res)) : AstErr("empty boolean node");
}

bool IsBooleanAstNode(const AstNode& n) {
  if (In(n.kind, {"BooleanLiteral", "AndExpr", "OrExpr"}) ||
      (n.kind == "UnaryExpression" && n.detail == "NOT")) {
    return true;
  }
  if (n.kind == "BinaryExpression") {
    return In(n.detail,
              {"=", "!=", "<>", "<", "<=", ">", ">=", "LIKE", "NOT LIKE", "IS",
               "IS NOT", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"});
  }
  if (n.kind == "CastExpression" && n.children.size() >= 2) {
    auto t = SqlTypeFromAst(*n.children[1]);
    return t.HasValue() && (t.Value() == "BOOL" || t.Value() == "BOOLEAN");
  }
  return false;
}
bool IsPredicateAstNode(const AstNode& n) {
  return IsBooleanAstNode(n) ||
         In(n.kind, {"InExpression", "LikeExpression", "BetweenExpression",
                     "QuantifiedComparisonExpression"});
}

std::deque<SqlUdf>& LambdaFrameStorage() {
  static thread_local std::deque<SqlUdf> storage;
  return storage;
}

Expr SubstituteUdfParameter(const string& path_name) {
  if (t_udf_frames.empty()) {
    return nullptr;
  }
  const size_t dot = path_name.find('.');
  const string lower = Lower(SV(path_name).substr(0, dot));
  // Walk masks top-down so inner query-block bindings shadow outer parameters.
  size_t mask_pos = t_udf_bound_masks.size();
  for (size_t f = t_udf_frames.size(); f-- > 0;) {
    const UdfExpansionFrame& frame = t_udf_frames[f];
    while (mask_pos > frame.mask_depth) {
      if (t_udf_bound_masks[--mask_pos].contains(lower)) {
        return nullptr;
      }
    }
    if (frame.arguments == nullptr) {
      continue;
    }
    for (size_t i = 0; i < frame.udf->parameters.size(); ++i) {
      if (frame.udf->parameters[i].first != lower) {
        continue;
      }
      Expr base = (*frame.arguments)[i];
      if (dot == kNpos) {
        return base;
      }
      // Use __get_field_safe for anonymous single-member structs and protos.
      for (SV rem = SV(path_name).substr(dot + 1); !rem.empty();) {
        const size_t seg = rem.find('.');
        base = FunctionCallExp(
            "__get_field_safe",
            {std::move(base), StrConst(string(rem.substr(0, seg)))});
        if (seg == kNpos) {
          break;
        }
        rem.remove_prefix(seg + 1);
      }
      return base;
    }
  }
  return nullptr;
}

Expr WrapIfBoolean(Expr e, const AstNode& n) {
  return IsPredicateAstNode(n)
             ? CaseExpressionExp({{std::move(e), StrConst("true")}},
                                 StrConst("false"))
             : std::move(e);
}

bool IsBooleanForJsonAstNode(const AstNode& n) {
  if (IsPredicateAstNode(n)) {
    return true;
  }
  const AstNode* fp =
      n.kind == "FunctionCall" ? n.Child("PathExpression") : nullptr;
  if (fp == nullptr) {
    return false;
  }
  auto p = Path(*fp);
  return p.HasValue() &&
         In(Lower(p.Value()), {"bool", "lax_bool", "json_exists", "safe.bool",
                               "safe.lax_bool", "safe.json_exists"});
}

Expr WrapIfBooleanForJson(Expr e, const AstNode& n) {
  if (!IsBooleanForJsonAstNode(n)) {
    return e;
  }
  if (e && e->Type() == TypeTag::kConstantValue) {
    const Value& v = e->AsConstantValue().GetValue();
    return v.type == ValueType::kInt64
               ? ConstantValueExp(
                     Value(int64_t{v.value.int_value != 0}).WithCollation(4))
               : e;
  }
  return FunctionCallExp("__bool_tag__", {std::move(e)});
}

StrOr FirstNonEmptyChildType(const AstNode& node, SV skip = {},
                             bool ignore_errors = false) {
  for (const AstNode* c : NonTrivia(node)) {
    if (!skip.empty() && c->kind == skip) {
      continue;
    }
    auto t = SqlTypeFromAst(*c);
    if (!t.HasValue()) {
      if (ignore_errors) {
        continue;
      }
      return t.GetStatus();
    }
    if (!t.Value().empty()) {
      return t.MoveValue();
    }
  }
  return string{};
}

StrOr ResolveTypeFallback(const AstNode& type_node, bool ignore_errors) {
  if (const AstNode* path = type_node.Child("PathExpression")) {
    auto p = Path(*path);
    return (p.HasValue() || !ignore_errors) ? p : StrOr(string{});
  }
  return type_node.kind == "SimpleType"
             ? FirstNonEmptyChildType(type_node, {}, ignore_errors)
             : StrOr(string{});
}

// Statically validates coercibility for literal struct sources; defers others.
Status ValidateStructCastCoercibility(const AstNode& node) {
  if (node.children.size() < 2 || node.children[1]->kind != "StructType") {
    return Status::kSuccess;
  }
  const AstNode& src = *node.children[0];
  if (!In(src.kind,
          {"StructConstructorWithParens", "StructConstructorWithKeyword",
           "StructConstructorWithType"})) {
    return Status::kSuccess;
  }
  StrVec field_types;
  for (const AstNode* f : node.children[1]->Children("StructField")) {
    ASSIGN_OR_RETURN(string, ft, FirstNonEmptyChildType(*f, "Identifier"));
    field_types.push_back(std::move(ft));
  }
  std::vector<const AstNode*> elems;
  for (const AstNode* c : NonTrivia(src)) {
    const AstNode* e = c->kind == "StructConstructorArg"
                           ? FirstChildExcept(*c, {"Location"})
                           : c;
    if (e != nullptr) {
      elems.push_back(e);
    }
  }
  if (field_types.empty() || elems.size() != field_types.size()) {
    return Status::kSuccess;
  }
  Row row;
  Schema schema;
  for (size_t i = 0; i < elems.size(); ++i) {
    ASSIGN_OR_RETURN(Expr, expr, VisitExpression(*elems[i]));
    auto orig = expr->TryEvaluate(row, schema);
    if (!orig.HasValue()) {
      return Status::kSuccess;
    }
    if (orig.Value().IsNull() || field_types[i].empty()) {
      continue;
    }
    auto coerced =
        CastExpressionExp(expr, field_types[i], true)->TryEvaluate(row, schema);
    if (!coerced.HasValue()) {
      return Status::kSuccess;
    }
    if (coerced.Value().IsNull()) {
      return AstStatus("Cannot coerce struct field " + std::to_string(i + 1) +
                       " to " + field_types[i]);
    }
  }
  return Status::kSuccess;
}

bool IsBytesAstNode(const AstNode& n) {
  if (n.kind == "BytesLiteral") {
    return true;
  }
  if (n.kind == "CastExpression" && n.children.size() >= 2) {
    const AstNode& tn = *n.children[1];
    auto t = SqlTypeFromAst(tn);
    string name = t.HasValue() ? t.MoveValue() : string{};
    if (name.empty()) {
      name = ResolveTypeFallback(tn, /*ignore_errors=*/true).MoveValue();
    }
    return Contains(UpperCopy(name), "BYTES") || HasDetail(tn, "BYTES");
  }
  if (n.kind == "FunctionCall" && !n.children.empty() &&
      n.children.front()->kind == "PathExpression") {
    auto p = Path(*n.children.front());
    return p.HasValue() &&
           In(Lower(p.Value()),
              {"byte_substr", "b", "md5", "sha1", "sha256", "sha512",
               "from_base64", "from_base32", "from_hex"});
  }
  return false;
}

ExprOr MakeCollateCall(Expr key, const AstNode& collate) {
  const AstNode* spec = collate.Child("StringLiteral");
  if (spec == nullptr) {
    return key;
  }
  ASSIGN_OR_RETURN(string, name, DecodeString(*spec));
  return FunctionCallExp("collate",
                         {std::move(key), StrConst(std::move(name))});
}

string DateOrTimeSqlType(SV detail, SV fallback) {
  return string(
      In(detail, {"TYPE_DATE", "TYPE_TIMESTAMP", "TYPE_TIME", "TYPE_DATETIME"})
          ? detail.substr(5)
          : fallback);
}

// Shared literal/cast/predicate inference; callers add context-specific kinds.
StrOr InferCommonElementSqlType(const AstNode& n) {
  static constexpr std::array<std::pair<SV, SV>, 3> kLit = {
      {{"BooleanLiteral", "BOOL"},
       {"StringLiteral", "STRING"},
       {"BytesLiteral", "BYTES"}}};
  if (auto m = Lookup(kLit, n.kind)) {
    return string(*m);
  }
  if (n.kind == "CastExpression" && n.children.size() >= 2) {
    return SqlTypeFromAst(*n.children[1]);
  }
  // Predicates need a static BOOL tag because runtime values fold into kInt64.
  return IsPredicateAstNode(n) ? string("BOOL") : string{};
}

StrOr InferArrayElementSqlType(const AstNode& n) {
  static constexpr std::array<std::pair<SV, SV>, 8> kKinds = {
      {{"FloatLiteral", "FLOAT64"},
       {"JSONLiteral", "JSON"},
       {"NumericLiteral", "NUMERIC"},
       {"BigNumericLiteral", "BIGNUMERIC"},
       {"IntervalExpr", "INTERVAL"},
       {"NewConstructor", "PROTO"},
       {"StructConstructorWithParens", "STRUCT"},
       {"StructConstructorWithKeyword", "STRUCT"}}};
  if (auto m = Lookup(kKinds, n.kind)) {
    return string(*m);
  }
  if (n.kind == "DateOrTimeLiteral") {
    return DateOrTimeSqlType(n.detail, "STRING");
  }
  if (n.kind == "ConcatExpr") {
    string arr_t;
    for (const AstNode* c : NonTrivia(n)) {
      ASSIGN_OR_RETURN(string, t, InferArrayElementSqlType(*c));
      if (t.empty() || !t.starts_with("ARRAY<")) {
        return t.empty() ? string{} : string("STRING");
      }
      if (arr_t.empty()) {
        arr_t = std::move(t);
      }
    }
    return arr_t.empty() ? string("STRING") : arr_t;
  }
  if (n.kind == "ArrayConstructor") {
    string inner;
    for (const AstNode* c : NonTrivia(n)) {
      if (c->kind == "ArrayType") {
        RETURN_IF_FAIL(SetFrom(inner, SqlTypeFromAst(*c)));
        StripArrayWrapper(inner);
        break;
      }
      RETURN_IF_FAIL(SetFrom(inner, InferArrayElementSqlType(*c)));
      if (!inner.empty()) {
        break;
      }
    }
    return "ARRAY<" + (inner.empty() ? "INT64" : inner) + ">";
  }
  return InferCommonElementSqlType(n);
}

StrOr InferSubqueryArrayElementType(const AstNode& query_node) {
  const AstNode* sel = query_node.Child("Select");
  const AstNode* sl = (sel != nullptr) ? sel->Child("SelectList") : nullptr;
  if (sl == nullptr) {
    return string{};
  }
  const string ud = UpperCopy(sel->detail);
  const AstNode* sa = sel->Child("SelectAs");
  const bool as_val =
      (sa != nullptr) && Contains(UpperCopy(sa->detail), "VALUE");
  // SELECT AS STRUCT / <ProtoType> folds multiple columns into one value.
  if ((sel->Child("AsStruct") != nullptr) || ((sa != nullptr) && !as_val) ||
      (Contains(ud, "AS_MODE=") && !Contains(ud, "AS_MODE=VALUE"))) {
    return string{};
  }
  const auto cols = sl->Children("SelectColumn");
  if (cols.size() > 1) {
    return AstStatus("ARRAY subquery must produce exactly one column");
  }
  const AstNode* e =
      cols.empty() ? nullptr : FirstChildExcept(*cols[0], {"Alias"});
  if (e == nullptr) {
    return string{};
  }
  if (e->kind == "FloatLiteral" || e->kind == "IntLiteral") {
    return e->kind == "FloatLiteral" ? "FLOAT64" : "INT64";
  }
  return InferCommonElementSqlType(*e);
}

StrOr InferAggregateArrayElementType(const AstNode& n) {
  return n.kind == "DateOrTimeLiteral" ? StrOr(DateOrTimeSqlType(n.detail, ""))
                                       : InferCommonElementSqlType(n);
}

struct LambdaBinding {
  Expr body;
  string elem;
  string offset;
  size_t param_count{0};
};

StatusOr<LambdaBinding> BindLambdaBody(const AstNode& lambda) {
  StrVec params;
  auto add = [&](const AstNode& p) -> Status {
    ASSIGN_OR_RETURN(string, name, Path(p));
    params.push_back(Lower(name));
    return Status::kSuccess;
  };
  for (size_t i = 0; i + 1 < lambda.children.size(); ++i) {
    const AstNode& h = *lambda.children[i];
    if (h.kind == "PathExpression") {
      RETURN_IF_FAIL(add(h));
    } else if (h.kind == "StructConstructorWithParens") {
      for (const AstNode* sub : h.Children("PathExpression")) {
        RETURN_IF_FAIL(add(*sub));
      }
    }
  }
  const AstNode* body =
      lambda.children.empty() ? nullptr : lambda.children.back().get();
  if (params.empty() || params.size() > 2 || (body == nullptr)) {
    return AstErr("unsupported Lambda");
  }
  static thread_local size_t t_counter = 0;
  const string id = std::to_string(++t_counter);
  LambdaBinding res{.body = nullptr,
                    .elem = "__lambda_element_" + id,
                    .offset = "__lambda_offset_" + id,
                    .param_count = params.size()};
  // deque keeps SqlUdf addresses stable while nested lambdas expand.
  auto& udf = LambdaFrameStorage().emplace_back();
  udf.name = "__lambda";
  for (const string& p : params) {
    udf.parameters.emplace_back(p, false);
  }
  ExprVec bound{ColumnValueExp(ColumnName("", res.elem))};
  if (params.size() == 2) {
    bound.push_back(ColumnValueExp(ColumnName("", res.offset)));
  }
  t_udf_frames.push_back({.udf = &udf,
                          .arguments = &bound,
                          .mask_depth = t_udf_bound_masks.size()});
  ScopeExit pop([] {
    t_udf_frames.pop_back();
    LambdaFrameStorage().pop_back();
  });
  RETURN_IF_FAIL(VisitInto(res.body, *body));
  return res;
}

enum class LambdaKind : uint8_t { kTransform, kFilter, kIncludes };

ExprOr RewriteLambdaCall(const AstNode& arr_node, const AstNode& lambda,
                         LambdaKind kind) {
  constexpr const char* kCol = "__lambda_array_arg";
  auto arr_col = [] { return ColumnValueExp(ColumnName("", kCol)); };
  ASSIGN_OR_RETURN(Expr, arr_expr, VisitExpression(arr_node));
  ASSIGN_OR_RETURN(LambdaBinding, b, BindLambdaBody(lambda));
  const bool is_xform = kind == LambdaKind::kTransform;
  Expr proj =
      is_xform ? std::move(b.body) : ColumnValueExp(ColumnName("", b.elem));
  auto inner = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("", std::move(proj))},
      StrVec{}, is_xform ? Expr{} : std::move(b.body));
  SelectSource src;
  src.unnest = arr_col();
  src.alias = b.elem;
  if (b.param_count == 2) {
    src.offset_alias = b.offset;
  }
  inner->SetSources({std::move(src)});
  inner->MarkComplex();

  Expr is_null = UnaryExpressionExp(arr_col(), UnaryOperation::kIsNull);
  Expr guarded;
  if (kind == LambdaKind::kIncludes) {
    Expr exists = std::make_shared<QueryExpression>(std::move(inner), nullptr,
                                                    true, false);
    guarded = CaseExpressionExp(
        {{std::move(is_null), NullConst()}, {std::move(exists), IntConst(1)}},
        IntConst(0));
  } else {
    const AstNode& tsrc =
        is_xform ? (lambda.children.back() ? *lambda.children.back() : lambda)
                 : arr_node;
    ASSIGN_OR_RETURN(string, elem_sql, InferArrayElementSqlType(tsrc));
    if (!is_xform && !StripArrayWrapper(elem_sql)) {
      elem_sql.clear();
    }
    // UNNEST(NULL) is empty, so guard NULL outside the ARRAY subquery.
    guarded = CaseExpressionExp(
        {{std::move(is_null), NullConst()}},
        MakeArrayQuery(std::move(inner), std::move(elem_sql)));
  }
  return WrapWithBoundRow({NamedExpression(kCol, std::move(arr_expr))},
                          "__lambda_array_binding", /*is_lateral=*/true,
                          std::move(guarded));
}

void RecoverNullTreatment(const AstNode& call, bool* respect_nulls,
                          bool* ignore_nulls) {
  if ((t_visit_source == nullptr) || call.start > call.end ||
      call.end > t_visit_source->size()) {
    return;
  }
  string text = SliceSource(&call);
  for (const auto& c : call.children) {
    if (c->start >= call.start && c->end >= c->start && c->end <= call.end) {
      std::fill(
          text.begin() + static_cast<std::ptrdiff_t>(c->start - call.start),
          text.begin() + static_cast<std::ptrdiff_t>(c->end - call.start), ' ');
    }
  }
  string pending;
  for (size_t pos = 0; pos < text.size();) {
    SkipSqlTrivia(text, &pos);
    if (pos >= text.size()) {
      break;
    }
    if (!IsLateralIdentifierChar(text[pos])) {
      pending.clear();
      ++pos;
      continue;
    }
    const size_t begin = pos;
    while (pos < text.size() && IsLateralIdentifierChar(text[pos])) {
      ++pos;
    }
    string word = UpperCopy(SV(text).substr(begin, pos - begin));
    if (word == "IGNORE" || word == "RESPECT") {
      pending = std::move(word);
      continue;
    }
    if (word == "NULLS") {
      *ignore_nulls = *ignore_nulls || pending == "IGNORE";
      *respect_nulls = *respect_nulls || pending == "RESPECT";
    }
    pending.clear();
  }
}

ExprOr ExpandUdfCall(const string& name, ExprVec args) {
  SqlUdf* found = FindUdf(name);
  if (found == nullptr) {
    return Status(Status::kNotExists, "udf not registered");
  }
  SqlUdf& udf = *found;
  for (size_t i = args.size();
       i < udf.parameters.size() && i < udf.default_values.size() &&
       udf.default_values[i];
       ++i) {
    RETURN_IF_FAIL(VisitPush(args, *udf.default_values[i]));
  }
  if (args.size() != udf.parameters.size()) {
    return AstStatus("Function call arity mismatch: " + udf.name);
  }
  if (t_udf_frames.size() >= 32) {
    return AstStatus("SQL function recursion limit exceeded: " + udf.name);
  }
  if (!udf.is_aggregate && udf.simple_body &&
      std::ranges::any_of(udf.parameter_counts,
                          [](size_t c) { return c > 1; })) {
    // Evaluate each repeated SQL-function argument once via a 1-row subquery.
    t_udf_bound_masks.emplace_back();
    ScopeExit pop([] { t_udf_bound_masks.pop_back(); });
    std::vector<NamedExpression> bindings;
    bindings.reserve(args.size());
    for (size_t i = 0; i < args.size(); ++i) {
      bindings.emplace_back(udf.parameters[i].first, args[i]);
    }
    ASSIGN_OR_RETURN(Expr, body, VisitExpression(*udf.body));
    return WrapWithBoundRow(std::move(bindings), "__udf_args",
                            /*is_lateral=*/false, std::move(body));
  }
  Expr res;
  {
    t_udf_frames.push_back({.udf = &udf,
                            .arguments = &args,
                            .mask_depth = t_udf_bound_masks.size()});
    ScopeExit pop([] { t_udf_frames.pop_back(); });
    RETURN_IF_FAIL(VisitInto(res, *udf.body));
  }
  if (udf.is_aggregate && !relational_detail::ContainsAggregate(res)) {
    // Force the grouped path so an empty input still yields one group.
    Expr cond = BinaryExpressionExp(
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
        BinaryOperation::kGreaterThanEquals, IntConst(0));
    res = CaseExpressionExp({{std::move(cond), std::move(res)}}, nullptr);
  }
  return res;
}

ExprOr VisitNamedMakeInterval(const AstNode& node) {
  static constexpr std::array<SV, 6> kSlots = {"year", "month",  "day",
                                               "hour", "minute", "second"};
  std::array<Expr, 6> slots;
  size_t next_pos = 0;
  bool seen_named = false;
  for (const AstNode* c : NonTrivia(node, 1)) {
    if (c->kind == "NamedArgument") {
      seen_named = true;
      const AstNode* nn = c->Child("Identifier");
      if (nn == nullptr) {
        return AstErr("MAKE_INTERVAL named argument without a name");
      }
      ASSIGN_OR_RETURN(string, arg_name, Identifier(*nn));
      const auto* slot = std::ranges::find(kSlots, SV(arg_name));
      if (slot == kSlots.end()) {
        return AstErr("MAKE_INTERVAL unknown argument name " + arg_name);
      }
      const auto idx = static_cast<size_t>(slot - kSlots.begin());
      if (slots[idx]) {
        return AstErr("MAKE_INTERVAL argument " + arg_name + " given twice");
      }
      const AstNode* vn = FirstChildExcept(*c, {"Location", "Identifier"});
      if (vn == nullptr) {
        return AstErr("MAKE_INTERVAL argument " + arg_name + " has no value");
      }
      RETURN_IF_FAIL(VisitInto(slots[idx], *vn));
      continue;
    }
    if (seen_named) {
      return AstErr("MAKE_INTERVAL positional argument after a named argument");
    }
    if (next_pos >= kSlots.size()) {
      return AstErr("MAKE_INTERVAL takes at most 6 positional arguments");
    }
    RETURN_IF_FAIL(VisitInto(slots[next_pos++], *c));
  }
  Expr combined;
  for (size_t i = 0; i < kSlots.size(); ++i) {
    if (!slots[i]) {
      continue;
    }
    Expr part = FunctionCallExp(
        "make_interval", {std::move(slots[i]), StrConst(string(kSlots[i]))});
    combined = combined
                   ? BinaryExpressionExp(std::move(combined),
                                         BinaryOperation::kAdd, std::move(part))
                   : std::move(part);
  }
  return combined ? combined : IntervalExpressionExp(0, "second");
}

struct AggSpec {
  constexpr AggSpec(SV n, AggregationType t, uint8_t lo, uint8_t hi)
      : name(n), type(t), min_arity(lo), max_arity(hi) {}
  SV name;
  AggregationType type;
  uint8_t min_arity;
  uint8_t max_arity;
};

constexpr std::array<AggSpec, 49> kAggregates = [] {
  using AT = AggregationType;
  return std::array<AggSpec, 49>{
      {{"count", AT::kCount, 1, 1},
       {"sum", AT::kSum, 1, 1},
       {"avg", AT::kAvg, 1, 1},
       {"min", AT::kMin, 1, 1},
       {"max", AT::kMax, 1, 1},
       {"logical_and", AT::kLogicalAnd, 1, 1},
       {"logical_or", AT::kLogicalOr, 1, 1},
       {"array_agg", AT::kArrayAgg, 1, 1},
       {"string_agg", AT::kStringAgg, 1, 2},
       {"countif", AT::kCountIf, 1, 1},
       {"bit_and", AT::kBitAnd, 1, 1},
       {"bit_or", AT::kBitOr, 1, 1},
       {"bit_xor", AT::kBitXor, 1, 1},
       {"array_concat_agg", AT::kArrayConcatAgg, 1, 1},
       {"elementwise_sum", AT::kElementwiseSum, 1, 1},
       {"elementwise_avg", AT::kElementwiseAvg, 1, 1},
       {"any_value", AT::kAnyValue, 1, 1},
       {"mode", AT::kMode, 1, 1},
       {"var_samp", AT::kVarSamp, 1, 1},
       {"variance", AT::kVarSamp, 1, 1},
       {"var_pop", AT::kVarPop, 1, 1},
       {"stddev_samp", AT::kStddevSamp, 1, 1},
       {"stddev", AT::kStddevSamp, 1, 1},
       {"stddev_pop", AT::kStddevPop, 1, 1},
       {"covar_samp", AT::kCovarSamp, 2, 2},
       {"covar_pop", AT::kCovarPop, 2, 2},
       {"corr", AT::kCorr, 2, 2},
       {"regr_slope", AT::kRegrSlope, 2, 2},
       {"regr_intercept", AT::kRegrIntercept, 2, 2},
       {"regr_count", AT::kRegrCount, 2, 2},
       {"regr_r2", AT::kRegrR2, 2, 2},
       {"regr_avgx", AT::kRegrAvgX, 2, 2},
       {"regr_avgy", AT::kRegrAvgY, 2, 2},
       {"regr_sxx", AT::kRegrSxx, 2, 2},
       {"regr_syy", AT::kRegrSyy, 2, 2},
       {"regr_sxy", AT::kRegrSxy, 2, 2},
       {"approx_quantiles", AT::kApproxQuantiles, 2, 2},
       {"approx_top_count", AT::kApproxTopCount, 2, 2},
       {"approx_top_sum", AT::kApproxTopSum, 3, 3},
       {"hll_count.init", AT::kHllInit, 1, 2},
       {"hll_count.merge", AT::kHllMerge, 1, 1},
       {"hll_count.merge_partial", AT::kHllMergePartial, 1, 1},
       {"kll_quantiles.init_int64", AT::kKllInitInt64, 1, 2},
       {"kll_quantiles.init_uint64", AT::kKllInitUint64, 1, 2},
       {"kll_quantiles.init_double", AT::kKllInitDouble, 1, 2},
       {"kll_quantiles.merge_partial", AT::kKllMergePartial, 1, 1},
       {"percentile_cont", AT::kPercentileCont, 2, 2},
       {"percentile_disc", AT::kPercentileDisc, 2, 2},
       {"approx_count_distinct", AT::kApproxCountDistinct, 1, 1}}};
}();

ExprOr VisitFunction(const AstNode& node) {
  if (node.children.empty() ||
      node.children.front()->kind != "PathExpression") {
    return AstErr("function without name");
  }
  ASSIGN_OR_RETURN(string, raw_name, Path(*node.children.front()));
  string bare = Lower(raw_name);
  const bool is_safe = bare.starts_with("safe.") && bare.size() > 5;
  if (is_safe) {
    bare.erase(0, 5);
  }
  const bool median_alias = bare == "median";
  if (bare == "ucase" || bare == "lcase") {
    bare = bare == "ucase" ? "upper" : "lower";
  } else if (median_alias) {
    bare = "percentile_cont";
  }
  const auto raw_args = NonTrivia(node, 1);
  if (!is_safe &&
      In(bare, {"array_transform", "array_filter", "array_includes"})) {
    const AstNode* arr_arg = nullptr;
    const AstNode* lambda = nullptr;
    for (const AstNode* c : raw_args) {
      if (c->kind == "Lambda" && (lambda == nullptr)) {
        lambda = c;
      } else if (arr_arg == nullptr) {
        arr_arg = c;
      }
    }
    if ((lambda != nullptr) && (arr_arg != nullptr)) {
      const LambdaKind kind = bare == "array_includes" ? LambdaKind::kIncludes
                              : bare == "array_filter" ? LambdaKind::kFilter
                                                       : LambdaKind::kTransform;
      return RewriteLambdaCall(*arr_arg, *lambda, kind);
    }
  }
  if (!is_safe && bare == "collate" &&
      (raw_args.size() != 2 || raw_args[1]->kind != "StringLiteral")) {
    return AstStatus(
        "The second argument of COLLATE() must be a string literal");
  }
  if (node.children.size() > 1 && IsBytesAstNode(*node.children[1])) {
    if (bare == "substr" || bare == "substring") {
      bare = "byte_substr";
    } else if (In(bare, {"length", "char_length", "character_length"})) {
      bare = "byte_length";
    } else if (In(bare, {"reverse", "left", "right", "regexp_instr",
                         "regexp_extract_all", "regexp_match", "regexp_extract",
                         "regexp_replace", "strpos"})) {
      bare = "byte_" + bare;
    }
  }
  // One-argument date-part functions share the EXTRACT evaluator.
  if (raw_args.size() == 1 &&
      In(bare, {"day", "dayofweek", "dayofyear", "month", "quarter", "year",
                "isoyear", "isoweek", "week", "weekday"})) {
    if (!is_safe && bare == "week") {
      if (auto tok = WeekdayDatePartToken(node)) {
        return StrConst(std::move(*tok));
      }
    }
    if (FindUdf(bare) == nullptr) {
      bare = "extract_" + bare;
    }
  }
  if (!is_safe && bare == "make_interval" &&
      (node.Child("NamedArgument") != nullptr)) {
    return VisitNamedMakeInterval(node);
  }
  const string name = is_safe ? "safe." + bare : bare;
  const bool truncs = In(
      bare, {"time_trunc", "date_trunc", "datetime_trunc", "timestamp_trunc"});
  const bool diffs =
      In(bare, {"time_diff", "date_diff", "datetime_diff", "timestamp_diff"});

  ExprVec args;
  args.reserve(raw_args.size() + static_cast<size_t>(median_alias));
  const AstNode* first_arg = nullptr;
  AggregateHavingModifier having = AggregateHavingModifier::kNone;
  Expr having_cond, where_filter;
  std::vector<WindowOrderTerm> inner_order;
  std::optional<size_t> inner_limit;
  bool respect_nulls = false, ignore_nulls = false;
  RecoverNullTreatment(node, &respect_nulls, &ignore_nulls);

  for (const AstNode* cp : raw_args) {
    const AstNode& c = *cp;
    if (c.kind == "WhereClause") {
      if (!c.children.empty()) {
        RETURN_IF_FAIL(VisitInto(where_filter, *c.children[0]));
      }
      continue;
    }
    if (c.kind == "HavingModifier") {
      // Pinned parser may omit MIN/MAX in detail; recover it from source.
      string mod = UpperCopy(c.detail);
      if (!Contains(mod, "MIN") && !Contains(mod, "MAX")) {
        const string raw = SliceSource(&c);
        const size_t kw = UpperCopy(raw).find("HAVING");
        mod.clear();
        if (kw != kNpos) {
          size_t pos = kw + 6;
          SkipSqlTrivia(raw, &pos);
          mod = UpperCopy(raw.substr(pos, 3));
        }
      }
      having = Contains(mod, "MIN") ? AggregateHavingModifier::kMin
                                    : AggregateHavingModifier::kMax;
      if (const AstNode* gc = FirstChildExcept(c, {"Location"})) {
        RETURN_IF_FAIL(VisitInto(having_cond, *gc));
      }
      continue;
    }
    if (c.kind == "OrderBy") {
      RETURN_IF_FAIL(SetFrom(inner_order, ParseOrderingList(&c)));
      continue;
    }
    if (c.kind == "LimitOffset") {
      const AstNode* ln = c.Child("Limit");
      const AstNode* lc = (ln != nullptr)
                              ? FirstChildExcept(*ln, {"Location", "Hint"})
                              : nullptr;
      if ((lc != nullptr) && lc->kind == "IntLiteral") {
        ASSIGN_OR_RETURN(uint64_t, lv, ParseUnsignedLiteral(*lc));
        inner_limit = ClampLimit(lv);
      } else if (lc != nullptr) {
        ASSIGN_OR_RETURN(Expr, le, VisitExpression(*lc));
        if (!le || !le->TouchedColumns().empty() ||
            !SafeToReduceEvaluationCount(le)) {
          return AstStatus("aggregate LIMIT must be a constant integer");
        }
        ASSIGN_OR_RETURN(Value, cv, le->TryEvaluate(Row(), Schema()));
        if (cv.type != ValueType::kInt64 || cv.IsNull() ||
            cv.value.int_value < 0) {
          return AstStatus(
              "aggregate LIMIT must be a non-negative integer constant");
        }
        inner_limit = ClampLimit(static_cast<uint64_t>(cv.value.int_value));
      }
      for (const auto& lo : c.children) {
        if (lo && lo->kind != "Limit") {
          return AstStatus("aggregate OFFSET is not supported");
        }
      }
      continue;
    }
    if (first_arg == nullptr) {
      first_arg = cp;
    }
    // Date-part keywords are syntax, not column references.
    if (((truncs && args.size() == 1) || (diffs && args.size() == 2)) &&
        (c.kind == "PathExpression" || c.kind == "Identifier")) {
      ASSIGN_OR_RETURN(string, part, UnqualifiedName(c));
      if (!part.empty()) {
        args.push_back(StrConst(std::move(part)));
        continue;
      }
    }
    ASSIGN_OR_RETURN(Expr, arg, VisitExpression(c));
    if (bare == "concat") {
      arg = WrapIfBoolean(std::move(arg), c);
    } else if (args.empty() &&
               (bare == "to_json" || bare == "to_json_string")) {
      arg = WrapIfBooleanForJson(std::move(arg), c);
    }
    args.push_back(std::move(arg));
  }
  if (median_alias) {
    args.push_back(ConstantValueExp(Value(0.5)));
  }

  if (name == "pipeconcat" || name == "pipeconcatsep") {
    const size_t expected = name == "pipeconcat" ? 2 : 3;
    if (args.size() != expected) {
      return AstErr("aggregate arity");
    }
    Expr item = FunctionCallExp(
        "__struct_json__", {StrConst("a"), args[0], StrConst("b"), args[1]});
    Expr items = std::make_shared<AggregateExpression>(
        AggregationType::kArrayAgg, std::move(item), false);
    return FunctionCallExp(
        "__pipe_concat",
        {std::move(items), expected == 3 ? args[2] : StrConst("|")});
  }

  const auto* agg_it = std::ranges::find_if(
      kAggregates, [&](const AggSpec& s) { return s.name == bare; });
  if (agg_it != kAggregates.end()) {
    if (args.size() < agg_it->min_arity || args.size() > agg_it->max_arity) {
      return AstErr("aggregate arity");
    }
    const AggregationType type = agg_it->type;
    if ((!inner_order.empty() || inner_limit.has_value()) &&
        type != AggregationType::kArrayAgg &&
        type != AggregationType::kStringAgg &&
        type != AggregationType::kArrayConcatAgg) {
      return AstErr(
          "ORDER BY / LIMIT inside an aggregate function is only supported "
          "for ARRAY_AGG, STRING_AGG and ARRAY_CONCAT_AGG");
    }
    const bool is_distinct = HasDetail(node, "distinct=true");
    if (is_distinct && !inner_order.empty()) {
      for (const WindowOrderTerm& term : inner_order) {
        const string tt = term.expression->ToString();
        if (std::ranges::none_of(
                args, [&](const Expr& a) { return a->ToString() == tt; })) {
          return AstErr(
              "an aggregate function that has both DISTINCT and ORDER BY "
              "arguments can only ORDER BY expressions that are arguments to "
              "the function");
        }
      }
    }
    auto agg = std::make_shared<AggregateExpression>(
        type, args.empty() ? nullptr : args[0], is_distinct);
    agg->SetHaving(having, std::move(having_cond));
    agg->SetNullHandling(ignore_nulls    ? NullHandling::kIgnore
                         : respect_nulls ? NullHandling::kRespect
                                         : NullHandling::kDefault);
    agg->SetWhereFilter(std::move(where_filter));
    agg->SetInnerOrderBy(std::move(inner_order));
    agg->SetInnerLimit(inner_limit);
    if (args.size() > 1) {
      if (type == AggregationType::kStringAgg) {
        agg->SetSecondaryArg(args[1]);
      } else if (IsExtendedAggregate(type) ||
                 type == AggregationType::kApproxTopCount ||
                 type == AggregationType::kApproxTopSum) {
        agg->SetTrailingArgs({args.begin() + 1, args.end()});
      }
    }
    if (type == AggregationType::kArrayAgg && (first_arg != nullptr)) {
      ASSIGN_OR_RETURN(string, et, InferAggregateArrayElementType(*first_arg));
      agg->SetArrayElementSqlType(std::move(et));
    }
    return MaybeSafe(std::move(agg), is_safe);
  }

  if (FindUdf(name) != nullptr) {
    auto exp = ExpandUdfCall(name, args);
    if (exp.HasValue() || exp.GetStatus().GetCode() != StatusCode::kNotExists) {
      return exp;
    }
  }
  // Desugar SAFE.<fn>(...) into NULLIFERROR(<fn>(...)), expanding UDFs first.
  if (is_safe) {
    if (In(bare, {"cast", "extract", "if"})) {
      return AstErr("SAFE. prefix does not apply to " + name);
    }
    if (FindUdf(bare) != nullptr) {
      ASSIGN_OR_RETURN(Expr, exp, ExpandUdfCall(bare, std::move(args)));
      return FunctionCallExp("nulliferror", {std::move(exp)});
    }
    return FunctionCallExp("nulliferror",
                           {FunctionCallExp(bare, std::move(args))});
  }
  return FunctionCallExp(name, std::move(args));
}

StatusOr<WindowFrameBound> ParseFrameBound(const AstNode& node) {
  const string text = UpperCopy(node.detail);
  WindowFrameBound b;
  if (Contains(text, "CURRENT ROW")) {
    b.type = WindowFrameBoundType::kCurrentRow;
    return b;
  }
  const bool prec = Contains(text, "PRECEDING");
  if (Contains(text, "UNBOUNDED")) {
    b.type = prec ? WindowFrameBoundType::kUnboundedPreceding
                  : WindowFrameBoundType::kUnboundedFollowing;
    return b;
  }
  b.type = prec ? WindowFrameBoundType::kOffsetPreceding
                : WindowFrameBoundType::kOffsetFollowing;
  if (const AstNode* c = FirstChildExcept(node, {"Location"})) {
    RETURN_IF_FAIL(VisitInto(b.offset, *c));
  }
  return b;
}

ExprOr VisitAnalyticFunctionCall(const AstNode& node) {
  const AstNode* call = node.Child("FunctionCall");
  if ((call == nullptr) || call->children.empty()) {
    return AstErr("malformed analytic function call");
  }
  if (call->children[0]->kind != "PathExpression") {
    return AstErr("anonymous analytic function");
  }
  ASSIGN_OR_RETURN(string, raw_fn, Path(*call->children[0]));
  string fn = UpperCopy(raw_fn);
  const bool is_safe = fn.starts_with("SAFE.") && fn.size() > 5;
  if (is_safe) {
    fn.erase(0, 5);
    if (fn.starts_with("HLL_COUNT.")) {
      return AstStatus("Function calls with SAFE are not supported");
    }
  }
  auto win = std::make_shared<WindowFunctionCallExpression>();
  const bool median_alias = fn == "MEDIAN";
  win->function = median_alias ? "PERCENTILE_CONT" : std::move(fn);
  win->distinct = HasDetail(*call, "distinct=true");
  RecoverNullTreatment(*call, &win->respect_nulls, &win->ignore_nulls);

  win->args.reserve(call->children.size() + static_cast<size_t>(median_alias));
  for (const AstNode* c : NonTrivia(*call, 1)) {
    if (c->kind == "WhereClause") {
      if (c->children.empty()) {
        return AstErr("empty WhereClause in aggregate call");
      }
      RETURN_IF_FAIL(VisitInto(win->where_filter, *c->children[0]));
    } else if (c->kind == "OrderBy" || c->kind == "LimitOffset") {
      return AstErr(string(c->kind == "OrderBy" ? "ORDER BY" : "LIMIT") +
                    " inside an aggregate function is not allowed with "
                    "OVER (...)");
    } else {
      RETURN_IF_FAIL(VisitPush(win->args, *c));
    }
  }
  if (win->function == "COUNT" && win->args.size() != 1) {
    return AstErr("COUNT requires one argument");
  }
  if (median_alias) {
    win->args.push_back(ConstantValueExp(Value(0.5)));
  }
  if (const AstNode* spec = node.Child("WindowSpecification")) {
    ASSIGN_OR_RETURN(NamedWindowParts, p, ParseWindowSpecification(*spec));
    win->partition_by = std::move(p.partition_by);
    win->order_by = std::move(p.order_by);
    win->frame_unit = p.frame_unit;
    win->frame_start = std::move(p.frame_start);
    win->frame_end = std::move(p.frame_end);
    win->has_frame = p.has_frame;
    win->exclusion = p.exclusion;
  }
  if (win->has_frame &&
      In(win->function, {"ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK",
                         "CUME_DIST", "NTILE", "LAG", "LEAD"})) {
    return AstStatus(
        "Window framing clause is not allowed for analytic function " +
        Lower(win->function));
  }
  return MaybeSafe(std::move(win), is_safe);
}

// Normalizes a TIMESTAMP string to UTC ("...+00"); accepts leap second 60.
std::optional<string> NormalizeTimestampTextImpl(const string& text) {
  if (text.size() < 10) {
    return std::nullopt;
  }
  const size_t tz_pos = text.find_first_of("+-", 10);
  // Keep offset in seconds so sub-minute tzdata LMT offsets are preserved.
  int offset_secs = 0;
  bool has_tz = Contains(text, "UTC") || Contains(text, "utc") ||
                text.find_first_of("Zz") != kNpos;
  string base = text;
  if (tz_pos != kNpos) {
    base = text.substr(0, tz_pos);
    const SV tz = SV(text).substr(tz_pos + 1);
    const size_t colon = tz.find(':');
    SV h_sv, m_sv = "00";
    if (colon != kNpos) {
      h_sv = tz.substr(0, colon);
      m_sv = tz.substr(colon + 1);
    } else if (tz.size() == 4) {
      h_sv = tz.substr(0, 2);
      m_sv = tz.substr(2, 2);
    } else if (tz.size() <= 2) {
      h_sv = tz;
    }
    if (h_sv.size() > 2 || m_sv.size() != 2 || !IsAllDigits(h_sv) ||
        !IsAllDigits(m_sv)) {
      return std::nullopt;
    }
    int tz_h = 0, tz_m = 0;
    (void)std::from_chars(h_sv.data(), h_sv.data() + h_sv.size(), tz_h);
    (void)std::from_chars(m_sv.data(), m_sv.data() + m_sv.size(), tz_m);
    if (tz_h > 14 || tz_m > 59) {
      return std::nullopt;
    }
    offset_secs = (tz_h * 3600 + tz_m * 60) * (text[tz_pos] == '-' ? -1 : 1);
    has_tz = true;
  }
  if (base.size() > 10 && (base[10] == 'T' || base[10] == 't')) {
    base[10] = ' ';
  }
  int Y = 0, M = 0, D = 0, h = 0, m = 0, sec = 0, sec_end = 0;
  // NOLINTNEXTLINE(cert-err34-c) `matched` is checked below
  const int matched = std::sscanf(base.c_str(), "%d-%d-%d %d:%d:%2d%n", &Y, &M,
                                  &D, &h, &m, &sec, &sec_end);
  if (matched < 3 ||
      (matched == 6 && static_cast<size_t>(sec_end) < base.size() &&
       IsDigit(base[sec_end])) ||
      Y < 1 || Y > 9999 || M < 1 || M > 12 || h < 0 || h > 23 || m < 0 ||
      m > 59 || sec < 0 || sec > 60) {
    return std::nullopt;
  }
  const std::chrono::year_month_day ymd{
      std::chrono::year{Y}, std::chrono::month{static_cast<unsigned>(M)},
      std::chrono::day{static_cast<unsigned>(D)}};
  if (!ymd.ok()) {
    return std::nullopt;
  }
  string named_zone;
  for (size_t i = 11; i < base.size(); ++i) {
    if (!IsAlpha(base[i])) {
      continue;
    }
    string tail_raw = base.substr(i);
    const string tail = UpperCopy(tail_raw);
    const bool utc_marker =
        In(tail, {"Z", "UT", "UTC", "GMT"}) || IsUtcGmtOffset(tail);
    const bool known = !utc_marker && platform::IsKnownTimeZone(tail_raw);
    if (!utc_marker && !known &&
        !In(tail, {"ETC/GREENWICH", "ETC/UTC", "ETC/GMT"})) {
      return std::nullopt;
    }
    if (known) {
      named_zone = std::move(tail_raw);
      has_tz = true;
    }
    break;
  }
  if (!has_tz || !named_zone.empty()) {
    const string tz = has_tz ? named_zone : GetDefaultTimeZone();
    auto off = TryTimeZoneOffsetAtLocalTime(
        tz, Y, static_cast<unsigned>(M), static_cast<unsigned>(D), h, m, sec);
    offset_secs = off.HasValue() ? off.Value() : 0;
  }
  std::tm t{}, utc{};
  t.tm_year = Y - 1900;
  t.tm_mon = M - 1;
  t.tm_mday = D;
  t.tm_hour = h;
  t.tm_min = m;
  t.tm_sec = sec - offset_secs;
  platform::GmTime(platform::TimeGm(&t), &utc);

  int64_t nanos = 0;
  if (const size_t dot = base.find('.'); dot != kNpos) {
    size_t digits = 0;
    for (size_t p = dot + 1; p < base.size() && IsDigit(base[p]);
         ++p, ++digits) {
      if (digits < 9) {
        nanos = (nanos * 10) + (base[p] - '0');
      }
    }
    if (digits == 0) {
      return std::nullopt;
    }
    for (; digits < 9; ++digits) {
      nanos *= 10;
    }
  }
  // Canonicalize fractional precision to 0/3/6/9 digits to match CAST.
  std::array<char, 64> buf{};
  int len =
      std::snprintf(buf.data(), buf.size(), "%04d-%02d-%02d %02d:%02d:%02d",
                    utc.tm_year + 1900, utc.tm_mon + 1, utc.tm_mday,
                    utc.tm_hour, utc.tm_min, utc.tm_sec);
  if (len < 0 || static_cast<size_t>(len) >= buf.size()) {
    return std::nullopt;
  }
  if (nanos != 0) {
    const int w = nanos % 1000000 == 0 ? 3 : (nanos % 1000 == 0 ? 6 : 9);
    const int64_t div = w == 3 ? 1000000 : (w == 6 ? 1000 : 1);
    const size_t rem = buf.size() - static_cast<size_t>(len);
    const int fl = std::snprintf(buf.data() + len, rem, ".%0*ld", w,
                                 static_cast<long>(nanos / div));
    if (fl < 0 || static_cast<size_t>(fl) >= rem) {
      return std::nullopt;
    }
    len += fl;
  }
  return string(buf.data(), static_cast<size_t>(len)) + "+00";
}

ExprOr MakeTimestampConst(const string& text, SV err_msg) {
  auto norm = NormalizeTimestampTextImpl(text);
  if (!norm) {
    return AstErr(err_msg);
  }
  return std::make_shared<ConstantValue>(Value(std::move(*norm)),
                                         TextDomain::kTimestamp);
}

bool IsValidCivilClock(SV s, bool allow_leap) {
  size_t pos = 0;
  auto num = [&](int* out) {
    int v = 0;
    size_t d = 0;
    while (pos < s.size() && IsDigit(s[pos])) {
      if (++d > 9) {
        return false;
      }
      v = (v * 10) + (s[pos++] - '0');
    }
    *out = v;
    return d > 0;
  };
  auto take = [&](char ch) {
    if (pos < s.size() && s[pos] == ch) {
      ++pos;
      return true;
    }
    return false;
  };
  int h = 0, m = 0, sec = 0;
  if (!num(&h) || !take(':') || !num(&m) || !take(':') || !num(&sec)) {
    return false;
  }
  if ((h > 23 || m > 59 || sec > 59) &&
      (!allow_leap || h != 23 || m != 59 || sec != 60)) {
    return false;
  }
  return pos == s.size() || (take('.') && IsAllDigits(s.substr(pos)));
}

bool IsValidCivilTimeLiteral(const string& text, bool is_datetime) {
  if (!is_datetime) {
    return IsValidCivilClock(text, false);
  }
  if (TryParseDateDays(text).HasValue()) {
    return true;
  }
  const SV v(text);
  const size_t sep = v.find_first_of(" Tt");
  return sep == kNpos ? IsValidCivilClock(v, true)
                      : (TryParseDateDays(v.substr(0, sep)).HasValue() &&
                         IsValidCivilClock(v.substr(sep + 1), true));
}

bool SplitJsonObjectFields(SV json,
                           std::vector<std::pair<string, SV>>* fields) {
  if (json.size() < 2 || json.front() != '{' || json.back() != '}') {
    return false;
  }
  const SV body = json.substr(1, json.size() - 2);
  int depth = 0;
  char quote = '\0';
  size_t start = 0, sep = kNpos;
  auto flush = [&](size_t end) {
    if (sep == kNpos) {
      return;
    }
    SV key = body.substr(start, sep - start);
    while (!key.empty() && IsSpace(key.back())) {
      key.remove_suffix(1);
    }
    if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
      key = key.substr(1, key.size() - 2);
    }
    fields->emplace_back(string(key), body.substr(sep + 1, end - sep - 1));
  };
  for (size_t i = 0; i < body.size(); ++i) {
    const char c = body[i];
    if (quote != '\0') {
      if (c == '\\' && i + 1 < body.size()) {
        ++i;
      } else if (c == quote) {
        quote = '\0';
      }
    } else if (c == '"' || c == '\'') {
      quote = c;
    } else if (c == '{' || c == '[') {
      ++depth;
    } else if (c == '}' || c == ']') {
      --depth;
    } else if (depth == 0 && c == ':' && sep == kNpos) {
      sep = i;
    } else if (depth == 0 && c == ',') {
      flush(i);
      start = i + 1;
      sep = kNpos;
    }
  }
  flush(body.size());
  return true;
}

struct StructFieldSchema {
  string name;
  std::vector<StructFieldSchema> subfields;
  std::vector<StructFieldSchema> elem_subfields;
};
using FieldSchemaVec = std::vector<StructFieldSchema>;

StatusOr<FieldSchemaVec> CollectStructFieldSchema(const AstNode& st_node) {
  FieldSchemaVec res;
  for (const AstNode* f : st_node.Children("StructField")) {
    StructFieldSchema entry;
    if (const AstNode* id = f->Child("Identifier")) {
      RETURN_IF_FAIL(SetFrom(entry.name, Identifier(*id)));
    }
    for (const auto& part : f->children) {
      if (part->kind == "StructType") {
        RETURN_IF_FAIL(
            SetFrom(entry.subfields, CollectStructFieldSchema(*part)));
        break;
      }
      if (part->kind == "ArrayType") {
        if (const AstNode* es = part->Child("StructType")) {
          RETURN_IF_FAIL(
              SetFrom(entry.elem_subfields, CollectStructFieldSchema(*es)));
        }
        break;
      }
    }
    res.push_back(std::move(entry));
  }
  return res;
}

Value ApplySchemaToValue(const Value& val, const FieldSchemaVec& schema);

Value ApplySchemaToArray(const Value& val, const FieldSchemaVec& elem_schema) {
  std::vector<Value> elems;
  elems.reserve(val.ArrayElements().size());
  for (const Value& e : val.ArrayElements()) {
    elems.push_back(ApplySchemaToValue(e, elem_schema));
  }
  return Value::Array(std::move(elems), val.ArrayElementSqlType());
}

Value ApplySchemaToValue(const Value& val, const FieldSchemaVec& schema) {
  if (!val.IsStruct() || schema.empty() ||
      val.StructFields().size() != schema.size()) {
    return val;
  }
  const auto& sf = val.StructFields();
  std::vector<std::pair<string, Value>> rebuilt;
  rebuilt.reserve(sf.size());
  for (size_t i = 0; i < sf.size(); ++i) {
    Value fv = sf[i].second;
    if (!schema[i].subfields.empty() && fv.IsStruct()) {
      fv = ApplySchemaToValue(fv, schema[i].subfields);
    } else if (!schema[i].elem_subfields.empty() && fv.IsArray()) {
      fv = ApplySchemaToArray(fv, schema[i].elem_subfields);
    }
    rebuilt.emplace_back(schema[i].name.empty() ? sf[i].first : schema[i].name,
                         std::move(fv));
  }
  return Value::Struct(std::move(rebuilt));
}

Expr ApplySchemaToExpr(Expr expr, const FieldSchemaVec& schema);

Expr ApplyArraySchemaToExpr(Expr expr, const FieldSchemaVec& elem_schema) {
  if (!expr || elem_schema.empty()) {
    return expr;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    return v.IsArray() ? ConstantValueExp(ApplySchemaToArray(v, elem_schema))
                       : expr;
  }
  if (expr->Type() == TypeTag::kArrayExp) {
    const auto& arr = expr->AsArrayExpression();
    ExprVec elems;
    elems.reserve(arr.Elements().size());
    for (const Expr& e : arr.Elements()) {
      elems.push_back(ApplySchemaToExpr(e, elem_schema));
    }
    return ArrayExpressionExp(std::move(elems), arr.ElementSqlType());
  }
  return expr;
}

Expr ApplySchemaToExpr(Expr expr, const FieldSchemaVec& schema) {
  if (!expr || schema.empty()) {
    return expr;
  }
  if (const Value* v = ConstOf(expr, ValueType::kStruct)) {
    return ConstantValueExp(ApplySchemaToValue(*v, schema));
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    if (fn.FuncName() == "__struct_json__" &&
        fn.Args().size() == schema.size() * 3) {
      ExprVec args = fn.Args();
      for (size_t i = 0; i < schema.size(); ++i) {
        if (!schema[i].name.empty()) {
          args[i * 3] = StrConst(schema[i].name);
        }
        Expr& val = args[(i * 3) + 1];
        if (!schema[i].subfields.empty()) {
          val = ApplySchemaToExpr(std::move(val), schema[i].subfields);
        } else if (!schema[i].elem_subfields.empty()) {
          val =
              ApplyArraySchemaToExpr(std::move(val), schema[i].elem_subfields);
        }
      }
      return FunctionCallExp("__struct_json__", std::move(args));
    }
  }
  return expr;
}

void AlignAnonymousStructFieldNames(ExprVec* elems,
                                    const StrVec* declared = nullptr) {
  if (elems->size() < 2 && (declared == nullptr)) {
    return;
  }
  auto all_anon = [](const auto& seq, const auto& key_of) {
    for (size_t i = 0; i < seq.size(); ++i) {
      if (key_of(seq[i]) != "f" + std::to_string(i + 1)) {
        return false;
      }
    }
    return true;
  };
  auto first_of = [](const auto& p) -> const string& { return p.first; };
  StrVec head;
  if (declared != nullptr) {
    head = *declared;
  } else {
    if (const Value* hv = ConstOf((*elems)[0], ValueType::kStruct)) {
      head = ExtractKeys(hv->StructFields());
    } else {
      const Value* sv = ConstOf((*elems)[0], ValueType::kVarChar);
      std::vector<std::pair<string, SV>> hf;
      if ((sv == nullptr) ||
          !SplitJsonObjectFields(sv->value.varchar_value, &hf)) {
        return;
      }
      head = ExtractKeys(hf);
    }
    if (all_anon(head, [](const string& s) -> const auto& { return s; })) {
      return;
    }
  }
  for (size_t idx = (declared != nullptr) ? 0 : 1; idx < elems->size(); ++idx) {
    if (const Value* cv = ConstOf((*elems)[idx], ValueType::kStruct)) {
      const auto& sf = cv->StructFields();
      if (sf.size() != head.size() || !all_anon(sf, first_of)) {
        continue;
      }
      std::vector<std::pair<string, Value>> renamed;
      renamed.reserve(sf.size());
      for (size_t i = 0; i < sf.size(); ++i) {
        renamed.emplace_back(head[i], sf[i].second);
      }
      (*elems)[idx] = ConstantValueExp(Value::Struct(std::move(renamed)));
      continue;
    }
    const Value* sv = ConstOf((*elems)[idx], ValueType::kVarChar);
    std::vector<std::pair<string, SV>> fields;
    if ((sv == nullptr) ||
        !SplitJsonObjectFields(sv->value.varchar_value, &fields) ||
        fields.size() != head.size() || !all_anon(fields, first_of)) {
      continue;
    }
    string rebuilt = "{";
    for (size_t i = 0; i < fields.size(); ++i) {
      rebuilt += (i > 0 ? ",\"" : "\"") + head[i] + "\":";
      rebuilt.append(fields[i].second);
    }
    rebuilt += '}';
    (*elems)[idx] = StrConst(std::move(rebuilt));
  }
}

ExprOr VisitArrayConstructor(const AstNode& node) {
  const auto kids = NonTrivia(node);
  string elem_type;
  // Infer before visiting so [TIMESTAMP '...', '...'] coerces later strings.
  for (const AstNode* c : kids) {
    if (c->kind != "ArrayType") {
      RETURN_IF_FAIL(SetFrom(elem_type, InferArrayElementSqlType(*c)));
      if (!elem_type.empty()) {
        break;
      }
    }
  }
  FieldSchemaVec struct_schema;
  StrVec struct_names;
  ExprVec elems;
  elems.reserve(kids.size());
  constexpr SV kBadTs = "invalid TIMESTAMP array element";
  for (const AstNode* c : kids) {
    if (c->kind == "ArrayType") {
      for (const auto& nested : c->children) {
        if (nested->kind == "StructType") {
          RETURN_IF_FAIL(
              SetFrom(struct_schema, CollectStructFieldSchema(*nested)));
          for (const auto& f : struct_schema) {
            if (!f.name.empty()) {
              struct_names.push_back(f.name);
            }
          }
        }
        ASSIGN_OR_RETURN(string, parsed, SqlTypeFromAst(*nested));
        if (!parsed.empty()) {
          elem_type = std::move(parsed);
          break;
        }
      }
      continue;
    }
    if (UpperCopy(elem_type) == "TIMESTAMP" && c->kind == "StringLiteral") {
      ASSIGN_OR_RETURN(string, raw, DecodeString(*c));
      ASSIGN_OR_RETURN(Expr, ts, MakeTimestampConst(raw, kBadTs));
      elems.push_back(std::move(ts));
    } else {
      RETURN_IF_FAIL(VisitPush(elems, *c));
    }
  }
  if (elem_type.empty()) {
    for (const AstNode* c : kids) {
      const AstNode* iq =
          (c->kind == "ExpressionSubquery" && c->detail == "modifier=ARRAY")
              ? c->Child("Query")
              : nullptr;
      if (iq != nullptr) {
        RETURN_IF_FAIL(SetFrom(elem_type, InferSubqueryArrayElementType(*iq)));
        if (!elem_type.empty()) {
          break;
        }
      }
    }
  }
  if (UpperCopy(elem_type) == "TIMESTAMP") {
    for (Expr& e : elems) {
      const Value* v = ConstOf(e, ValueType::kVarChar);
      if ((v != nullptr) &&
          e->AsConstantValue().GetTextDomain() != TextDomain::kTimestamp) {
        RETURN_IF_FAIL(SetFrom(
            e, MakeTimestampConst(string(v->value.varchar_value), kBadTs)));
      }
    }
  }
  // Leave undeclared elem_type empty so TryBuildArray distinguishes it from
  // an explicit ARRAY<INT64>.
  if (elems.size() == 1 && elems[0]->Type() == TypeTag::kQueryExp) {
    const QueryExpression& q = elems[0]->AsQueryExpression();
    if (!q.Exists() && !q.Test()) {
      return MakeArrayQuery(q.Query(), std::move(elem_type));
    }
  }
  if (!struct_schema.empty()) {
    for (Expr& e : elems) {
      e = ApplySchemaToExpr(std::move(e), struct_schema);
    }
  }
  AlignAnonymousStructFieldNames(
      &elems, struct_names.empty() ? nullptr : &struct_names);
  return ArrayExpressionExp(std::move(elems), std::move(elem_type));
}

ExprOr VisitIntervalExpr(const AstNode& node) {
  const AstNode* val_node = nullptr;
  StrVec parts;
  auto push_unit = [&](const AstNode& u) -> Status {
    ASSIGN_OR_RETURN(string, id, Identifier(u));
    parts.push_back(Lower(id));
    return Status::kSuccess;
  };
  for (const AstNode* c : NonTrivia(node)) {
    if (c->kind == "Identifier" || c->kind == "DateOrTimeUnit") {
      RETURN_IF_FAIL(push_unit(*c));
    } else if (c->kind == "DateOrTimeUnitRange") {
      for (const auto& uc : c->children) {
        if (uc->kind == "Identifier" || uc->kind == "DateOrTimeUnit") {
          RETURN_IF_FAIL(push_unit(*uc));
        }
      }
    } else {
      val_node = c;
    }
  }
  if (val_node == nullptr) {
    return AstErr("unsupported interval");
  }
  string unit = parts.empty()       ? "second"
                : parts.size() == 1 ? parts[0]
                                    : parts[0] + " to " + parts[1];
  // Validate before constructing IntervalExpression so bad literals return
  // Status.
  auto from_str = [&](string s, SV label) -> ExprOr {
    const int64_t amt = ParseIntervalAmount(s);
    if (!IntervalValue::TryParse(s.empty() ? SV("0") : SV(s), unit)
             .HasValue()) {
      return AstStatus("unsupported INTERVAL literal: " + string(label));
    }
    return IntervalExpressionExp(amt, std::move(unit), std::move(s));
  };
  auto from_val = [&](const Value& v, SV il, SV sl) -> std::optional<ExprOr> {
    if (v.type == ValueType::kInt64) {
      if ((v.IsUnsigned() && v.value.int_value < 0) ||
          !IntervalValue::TryFromInteger(v.value.int_value, unit).HasValue()) {
        return ExprOr(AstStatus("unsupported INTERVAL literal: " + string(il)));
      }
      return ExprOr(IntervalExpressionExp(v.value.int_value, std::move(unit)));
    }
    if (v.type == ValueType::kVarChar) {
      return from_str(string(v.value.varchar_value), sl);
    }
    return std::nullopt;
  };
  if (val_node->kind == "StringLiteral") {
    ASSIGN_OR_RETURN(string, s, DecodeString(*val_node));
    const string label = "'" + s + "' " + unit;
    return from_str(std::move(s), label);
  }
  ASSIGN_OR_RETURN(Expr, expr, VisitExpression(*val_node));
  if (expr->Type() == TypeTag::kConstantValue) {
    if (auto r = from_val(expr->AsConstantValue().GetValue(),
                          "interval constant", "interval string constant")) {
      return std::move(*r);
    }
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const string& col = expr->AsColumnValue().GetColumnName().name;
    if (HasSessionConstant(col)) {
      return from_str(GetSessionConstant(col), "session-constant interval");
    }
  } else if (auto v = expr->TryEvaluate(Row(), Schema()); v.HasValue()) {
    if (auto r =
            from_val(v.Value(), "folded interval", "folded interval string")) {
      return std::move(*r);
    }
  }
  return FunctionCallExp("make_interval",
                         {std::move(expr), StrConst(std::move(unit))});
}

ExprOr VisitCastExpression(const AstNode& node) {
  if (node.children.size() < 2) {
    return AstErr("CAST without operand or type");
  }
  const AstNode& src = *node.children[0];
  const AstNode& dst = *node.children[1];
  const bool safe = HasDetail(node, "return_null_on_error=true");
  auto fail = [&](Status st) -> ExprOr {
    return safe ? ExprOr(NullConst()) : ExprOr(std::move(st));
  };
  if (const AstNode* tp =
          dst.kind == "SimpleType" ? dst.Child("PathExpression") : nullptr) {
    ASSIGN_OR_RETURN(string, pname, Path(*tp));
    if (UpperCopy(pname) == "VECTOR") {
      const AstNode* tpl = dst.Child("TypeParameterList");
      const auto params =
          (tpl != nullptr) ? NonTrivia(*tpl) : std::vector<const AstNode*>{};
      if (params.size() != 1 || params[0]->kind != "IntLiteral") {
        return AstErr(
            "VECTOR cast requires a single integer dimension VECTOR(n)");
      }
      ASSIGN_OR_RETURN(int64_t, dim, ParseIntLiteral(*params[0]));
      if (dim < 1 || std::cmp_greater(dim, kMaxVectorDimension)) {
        return AstErr("VECTOR dimension out of range (1.." +
                      std::to_string(kMaxVectorDimension) + ")");
      }
      ASSIGN_OR_RETURN(Expr, inner, VisitExpression(src));
      return FunctionCallExp(safe ? "__safe_cast_vector" : "__cast_vector",
                             {std::move(inner), IntConst(dim)});
    }
  }
  // Decimal integer literals above INT64_MAX are UINT64; reject narrowing
  // casts.
  if (src.kind == "IntLiteral" && !src.detail.empty()) {
    const string& d = src.detail;
    uint64_t mag = 0;
    if (std::from_chars(d.data(), d.data() + d.size(), mag).ec == std::errc() &&
        mag > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      ASSIGN_OR_RETURN(string, target, SqlTypeFromAst(dst));
      const string ut = UpperCopy(target.empty() ? "INT64" : target);
      if (ut == "UINT64" && d.front() != '-') {
        return ConstantValueExp(
            Value(static_cast<int64_t>(mag)).WithUnsigned());
      }
      if (!In(ut, {"STRING", "FLOAT64", "DOUBLE", "JSON"}) &&
          !IsDecimalBase(SV(ut).substr(0, ut.find('(')))) {
        return fail(AstStatus(ut + " out of range: " + d));
      }
    }
  }
  const AstNode* fmt = node.Child("FormatClause");
  string type_name;
  if (fmt == nullptr) {
    RETURN_IF_FAIL(SetFrom(type_name, SqlTypeFromAst(dst)));
    if (IsStringType(UpperCopy(type_name)) && IsBytesAstNode(src)) {
      ASSIGN_OR_RETURN(string, bytes, DecodeBytes(src));
      if (!IsValidUtf8Text(bytes)) {
        return fail(
            AstStatus("Cannot cast bytes with invalid UTF-8 to STRING"));
      }
    }
  }
  if (Status st = ValidateStructCastCoercibility(node); !st.ok()) {
    return fail(std::move(st));
  }
  if (fmt != nullptr) {
    RETURN_IF_FAIL(SetFrom(type_name, SqlTypeFromAst(dst)));
  }
  if (type_name.empty()) {
    RETURN_IF_FAIL(SetFrom(type_name, ResolveTypeFallback(dst, false)));
  }
  if (type_name.empty()) {
    type_name = "STRING";
  }
  const string ut = UpperCopy(type_name);
  const bool is_str = IsStringType(ut);
  // Preserve exact decimal literal text before strtod can lose precision.
  if (IsDecimalBase(SV(ut).substr(0, ut.find('(')))) {
    auto is_dec = [](const AstNode& n) {
      return n.kind == "FloatLiteral" ||
             (n.kind == "IntLiteral" && !IsHexPrefix(n.detail));
    };
    if (is_dec(src)) {
      return CastExpressionExp(StrConst(src.detail), std::move(type_name),
                               safe);
    }
    if (src.kind == "UnaryExpression" &&
        (src.detail == "-" || src.detail == "+") && src.children.size() == 1 &&
        is_dec(*src.children[0])) {
      return CastExpressionExp(StrConst(src.detail + src.children[0]->detail),
                               std::move(type_name), safe);
    }
  }
  ASSIGN_OR_RETURN(Expr, child, VisitExpression(src));
  if (fmt != nullptr) {
    const auto fp = NonTrivia(*fmt);
    if (fp.size() == 1 && fp[0]->kind == "StringLiteral") {
      ASSIGN_OR_RETURN(string, fs, DecodeString(*fp[0]));
      const string uf = UpperCopy(fs);
      if ((uf == "HEX" || uf == "BASE64") && (is_str || ut == "BYTES")) {
        return CastExpressionExp(
            std::move(child),
            (is_str ? "STRING FORMAT " : "BYTES FORMAT ") + uf, safe);
      }
    }
    return AstErr("unsupported CAST FORMAT clause for type " + ut);
  }
  if (ut == "UINT64" && src.kind == "UnaryExpression" && src.detail == "-") {
    if (const AstNode* lit = src.Child("IntLiteral");
        (lit != nullptr) && lit->detail != "0") {
      return fail(AstStatus("UINT64 out of range: -" + lit->detail));
    }
  }
  if (is_str && src.kind == "BooleanLiteral") {
    return StrConst(UpperCopy(src.detail) == "TRUE" ? "true" : "false");
  }
  if (ut == "JSON") {
    child = WrapIfBooleanForJson(std::move(child), src);
  }
  // Enum casts stay at runtime so template-cache replays do not leak values.
  return CastExpressionExp(std::move(child), std::move(type_name), safe);
}

ExprOr VisitStructConstructor(const AstNode& node) {
  FieldSchemaVec schema;
  if (const AstNode* st = node.Child("StructType")) {
    RETURN_IF_FAIL(SetFrom(schema, CollectStructFieldSchema(*st)));
  }
  struct FieldSpec {
    string name;
    Value folded;
    Expr deferred;
  };
  std::vector<FieldSpec> fields;
  fields.reserve(node.children.size());
  bool any_deferred = false;
  for (const AstNode* c : NonTrivia(node)) {
    if (c->kind == "StructType") {
      continue;
    }
    const size_t idx = fields.size();
    const AstNode* arg = c;
    string fname = idx < schema.size() ? schema[idx].name : "";
    if (c->kind == "StructConstructorArg") {
      if (fname.empty()) {
        const AstNode* id = c->Child("Identifier");
        if (id == nullptr) {
          const AstNode* al = c->Child("Alias");
          id = (al != nullptr) ? al->Child("Identifier") : nullptr;
        }
        if (id != nullptr) {
          RETURN_IF_FAIL(SetFrom(fname, Identifier(*id)));
        }
      }
      if (const AstNode* in =
              FirstChildExcept(*c, {"Location", "Identifier", "Alias"})) {
        arg = in;
      }
    }
    FieldSpec fs{.name = fname.empty() ? "f" + std::to_string(idx + 1)
                                       : std::move(fname),
                 .folded = Value(),
                 .deferred = {}};
    if (arg->kind == "BooleanLiteral") {
      fs.folded = Value(int64_t{IsTrueLit(arg->detail)}).WithCollation(4);
    } else if (arg->kind != "NullLiteral") {
      ASSIGN_OR_RETURN(Expr, ve, VisitExpression(*arg));
      if (ve) {
        // Defer volatile/stable and non-constant fields to runtime evaluation.
        auto v = ContainsNonImmutableCall(ve)
                     ? StatusOr<Value>(Status::kInvalidArgument)
                     : ve->TryEvaluate(Row(), Schema());
        if (v.HasValue()) {
          fs.folded = v.MoveValue();
          if (IsBooleanForJsonAstNode(*arg) &&
              fs.folded.type == ValueType::kInt64) {
            fs.folded.SetCollation(4);
          }
        } else {
          fs.deferred = WrapIfBooleanForJson(std::move(ve), *arg);
          any_deferred = true;
        }
      }
    }
    fields.push_back(std::move(fs));
  }
  if (any_deferred) {
    ExprVec args;
    args.reserve(fields.size() * 3);
    for (auto& f : fields) {
      args.push_back(StrConst(std::move(f.name)));
      args.push_back(f.deferred ? std::move(f.deferred)
                                : ConstantValueExp(f.folded));
      args.push_back(IntConst(1));
    }
    return ApplySchemaToExpr(
        FunctionCallExp("__struct_json__", std::move(args)), schema);
  }
  std::vector<std::pair<string, Value>> sf;
  sf.reserve(fields.size());
  for (auto& f : fields) {
    sf.emplace_back(std::move(f.name), std::move(f.folded));
  }
  return ConstantValueExp(
      ApplySchemaToValue(Value::Struct(std::move(sf)), schema));
}

struct QuantifiedParts {
  Expr lhs;
  const AstNode* any_op{nullptr};
  const AstNode* list{nullptr};
  const AstNode* query{nullptr};
  std::vector<const AstNode*> extra;
};

StatusOr<QuantifiedParts> ParseQuantifiedParts(const AstNode& node) {
  QuantifiedParts p;
  for (const AstNode* c : NonTrivia(node)) {
    if (c->kind == "AnySomeAllOp") {
      p.any_op = c;
    } else if (c->kind == "Query") {
      p.query = c;
    } else if (c->kind == "InList") {
      p.list = c;
    } else if (!p.lhs) {
      RETURN_IF_FAIL(VisitInto(p.lhs, *c));
    } else {
      p.extra.push_back(c);
    }
  }
  return p;
}

ExprOr VisitQuantifiedComparison(const AstNode& node) {
  ASSIGN_OR_RETURN(QuantifiedParts, p, ParseQuantifiedParts(node));
  string quant = (p.any_op != nullptr) ? UpperCopy(p.any_op->detail) : string{};
  if (!p.lhs || quant.empty()) {
    return AstErr("malformed quantified comparison");
  }
  ASSIGN_OR_RETURN(BinaryOperation, op, BinaryOp(node.detail));
  const QuantifierMode mode =
      IsAnyQuant(quant) ? QuantifierMode::kAny : QuantifierMode::kAll;
  if (p.query != nullptr) {
    if (const AstNode* arr_node = UnnestArrayOfQuantifiedSubquery(*p.query)) {
      ASSIGN_OR_RETURN(Expr, arr, VisitExpression(*arr_node));
      return MakeQuantified(std::move(p.lhs), std::move(arr), node.detail,
                            std::move(quant));
    }
  } else if (p.list != nullptr) {
    p.query = p.list->Child("Query");
  }
  if (p.query != nullptr) {
    ASSIGN_OR_RETURN(SelectPtr, q, VisitQuery(*p.query));
    return QueryExpressionExp(std::move(q), p.lhs, false, false, op, mode);
  }
  if (!p.extra.empty()) {
    ASSIGN_OR_RETURN(Expr, arr, VisitExpression(*p.extra[0]));
    return MakeQuantified(std::move(p.lhs), std::move(arr), node.detail,
                          std::move(quant));
  }
  if (p.list == nullptr) {
    return AstErr("malformed quantified comparison (missing list)");
  }
  ASSIGN_OR_RETURN(ExprVec, items, VisitChildren(*p.list));
  return MakeQuantified(std::move(p.lhs),
                        ArrayExpressionExp(std::move(items), ""), node.detail,
                        std::move(quant));
}

ExprOr VisitLikeExpression(const AstNode& node) {
  ASSIGN_OR_RETURN(QuantifiedParts, p, ParseQuantifiedParts(node));
  ExprVec operands;
  for (const AstNode* c : p.extra) {
    RETURN_IF_FAIL(VisitPush(operands, *c));
  }
  const bool neg = Contains(UpperCopy(node.detail), "NOT");
  const bool is_any =
      (p.any_op != nullptr) && IsAnyQuant(UpperCopy(p.any_op->detail));
  if ((p.any_op != nullptr) && (p.query != nullptr)) {
    ASSIGN_OR_RETURN(SelectPtr, q, VisitQuery(*p.query));
    return QueryExpressionExp(
        std::move(q), p.lhs, false, false,
        neg ? BinaryOperation::kNotLike : BinaryOperation::kLike,
        is_any ? QuantifierMode::kAny : QuantifierMode::kAll);
  }
  if ((p.any_op == nullptr) || (p.list == nullptr)) {
    if (operands.empty()) {
      return AstErr("malformed LIKE");
    }
    return MaybeNegate(
        BinaryExpressionExp(p.lhs, BinaryOperation::kLike, operands[0]), neg);
  }
  ASSIGN_OR_RETURN(ExprVec, pats, VisitChildren(*p.list));
  if (pats.empty()) {
    return AstErr("LIKE ANY/ALL requires at least one pattern");
  }
  // Flip the combiner under NOT by De Morgan's law.
  const BinaryOperation comb =
      (neg ? !is_any : is_any) ? BinaryOperation::kOr : BinaryOperation::kAnd;
  auto build = [&](const Expr& lhs_val) -> Expr {
    Expr chain;
    for (Expr& pat : pats) {
      Expr term = MaybeNegate(
          BinaryExpressionExp(lhs_val, BinaryOperation::kLike, pat), neg);
      if (chain) {
        chain = BinaryExpressionExp(std::move(chain), comb, std::move(term));
      } else {
        chain = std::move(term);
      }
    }
    return chain;
  };
  return (pats.size() >= 2 && NeedsSingleEval(p.lhs))
             ? WrapSingleEval(std::move(p.lhs), build)
             : build(p.lhs);
}

ExprOr VisitDateOrTimeLiteral(const AstNode& node) {
  const AstNode* lit = node.Child("StringLiteral");
  if (lit == nullptr) {
    return AstErr("invalid date/time literal");
  }
  ASSIGN_OR_RETURN(string, text, DecodeString(*lit));
  if (node.detail == "TYPE_DATE") {
    try {
      return ConstantValueExp(Value::Date(text));
    } catch (const std::exception& e) {
      return AstStatus(string("invalid DATE literal: ") + e.what());
    }
  }
  if (node.detail == "TYPE_DATETIME") {
    if (!IsValidCivilTimeLiteral(text, true)) {
      return AstErr("invalid DATETIME literal " + text);
    }
    if (Contains(text, ":59:60")) {
      if (text.size() > 10 && (text[10] == 'T' || text[10] == 't')) {
        text[10] = ' ';
      }
      int Y = 0, M = 0, D = 0, h = 0;
      // NOLINTNEXTLINE(cert-err34-c): outcome is checked via >= 4 below
      if (std::sscanf(text.c_str(), "%d-%d-%d %d", &Y, &M, &D, &h) >= 4) {
        ++h;
        const std::chrono::year_month_day ymd{
            std::chrono::year{Y}, std::chrono::month{static_cast<unsigned>(M)},
            std::chrono::day{static_cast<unsigned>(D)}};
        const int64_t days =
            std::chrono::sys_days{ymd}.time_since_epoch().count() + (h / 24);
        const std::chrono::year_month_day ny{
            std::chrono::sys_days{std::chrono::days{days}}};
        std::array<char, 64> buf{};
        (void)std::snprintf(buf.data(), buf.size(), "%04d-%02u-%02u %02d:00:00",
                            static_cast<int>(ny.year()),
                            static_cast<unsigned>(ny.month()),
                            static_cast<unsigned>(ny.day()), h % 24);
        text = buf.data();
      }
    }
    return StrConst(std::move(text));
  }
  if (node.detail == "TYPE_TIME") {
    if (!IsValidCivilTimeLiteral(text, false)) {
      return AstErr("invalid TIME literal " + text);
    }
    return StrConst(std::move(text));
  }
  return MakeTimestampConst(text, "invalid TIMESTAMP literal " + text);
}

ExprOr VisitBinaryExpression(const AstNode& node) {
  if (node.children.size() != 2) {
    return AstErr("binary expression arity");
  }
  const AstNode& rhs_node = *node.children[1];
  ASSIGN_OR_RETURN(Expr, left, VisitExpression(*node.children[0]));
  if (node.detail == "IS" || node.detail == "IS NOT") {
    using UO = UnaryOperation;
    const bool neg = node.detail == "IS NOT";
    string tag;
    if (rhs_node.kind == "NullLiteral") {
      tag = "null";
    } else if (rhs_node.kind == "BooleanLiteral") {
      tag = IsTrueLit(rhs_node.detail) ? "true" : "false";
    } else if (rhs_node.kind == "PathExpression" ||
               rhs_node.kind == "Identifier") {
      ASSIGN_OR_RETURN(string, raw, Path(rhs_node));
      tag = Lower(raw);
    }
    if (tag == "true") {
      return UnaryExpressionExp(std::move(left),
                                neg ? UO::kIsNotTrue : UO::kIsTrue);
    }
    if (tag == "false") {
      return UnaryExpressionExp(std::move(left),
                                neg ? UO::kIsNotFalse : UO::kIsFalse);
    }
    if (tag == "null" || tag == "unknown") {
      return UnaryExpressionExp(std::move(left),
                                neg ? UO::kIsNotNull : UO::kIsNull);
    }
  }
  if (In(node.detail, {"+", "-", "*", "/", "%"}) &&
      (node.children[0]->kind == "NullLiteral" ||
       rhs_node.kind == "NullLiteral")) {
    return AstErr("Operands of " + node.detail + " cannot be literal NULL");
  }
  ASSIGN_OR_RETURN(Expr, right, VisitExpression(rhs_node));
  static constexpr std::array<std::pair<SV, SV>, 5> kBitFns = {
      {{"&", "__bit_and"},
       {"|", "__bit_or"},
       {"^", "__bit_xor"},
       {"<<", "__shift_left"},
       {">>", "__shift_right"}}};
  if (auto fn = Lookup(kBitFns, node.detail)) {
    return FunctionCallExp(string(*fn), {std::move(left), std::move(right)});
  }
  ASSIGN_OR_RETURN(BinaryOperation, op, BinaryOp(node.detail));
  return BinaryExpressionExp(std::move(left), op, std::move(right));
}

ExprOr VisitUnaryExpression(const AstNode& node) {
  if (node.children.size() != 1) {
    return AstErr("unary expression arity");
  }
  const AstNode& c = *node.children[0];
  if (node.detail == "-" && c.kind == "IntLiteral" &&
      (c.detail.size() <= 2 || !IsHexPrefix(c.detail))) {
    ASSIGN_OR_RETURN(uint64_t, mag, ParseUnsignedLiteral(c));
    constexpr uint64_t kMinMag = uint64_t{1} << 63;
    if (mag == kMinMag) {
      return IntConst(std::numeric_limits<int64_t>::min());
    }
    if (mag > kMinMag) {
      return AstErr("negative integer literal out of INT64 range " + c.detail);
    }
  }
  if (node.detail == "NOT" &&
      (c.kind == "NullLiteral" ||
       (c.kind == "UnaryExpression" && c.detail == "NOT" &&
        !c.children.empty() && c.children[0] &&
        c.children[0]->kind == "NullLiteral"))) {
    return AstErr("Operands of NOT cannot be literal NULL");
  }
  ASSIGN_OR_RETURN(Expr, operand, VisitExpression(c));
  if (node.detail == "+") {
    return operand;
  }
  using UO = UnaryOperation;
  static constexpr std::array<std::pair<SV, UO>, 6> kOps = {
      {{"", UO::kMinus},
       {"-", UO::kMinus},
       {"NOT", UO::kNot},
       {"~", UO::kBitwiseNot},
       {"IS UNKNOWN", UO::kIsNull},
       {"IS NOT UNKNOWN", UO::kIsNotNull}}};
  if (auto op = Lookup(kOps, node.detail)) {
    return UnaryExpressionExp(std::move(operand), *op);
  }
  return StatusError(
      StatusCode::kNotImplemented,
      "GoogleSQL AST: unsupported unary operator " + node.detail);
}

ExprOr VisitCaseExpression(const AstNode& node) {
  if (node.children.empty()) {
    return AstErr("empty CASE");
  }
  const bool has_val = node.kind == "CaseValueExpression";
  const size_t start = has_val ? 1 : 0;
  Expr val_expr;
  if (has_val) {
    RETURN_IF_FAIL(VisitInto(val_expr, *node.children[0]));
  }
  size_t end = node.children.size();
  Expr otherwise = NullConst();
  if ((end - start) % 2 == 1) {
    RETURN_IF_FAIL(VisitInto(otherwise, *node.children.back()));
    --end;
  }
  std::vector<std::pair<Expr, Expr>> branches;
  branches.reserve((end - start) / 2);
  for (size_t i = start; i < end; i += 2) {
    ASSIGN_OR_RETURN(Expr, w, VisitExpression(*node.children[i]));
    ASSIGN_OR_RETURN(Expr, t, VisitExpression(*node.children[i + 1]));
    branches.emplace_back(std::move(w), std::move(t));
  }
  if (!has_val) {
    return CaseExpressionExp(std::move(branches), std::move(otherwise));
  }
  auto build = [&](const Expr& lhs) -> Expr {
    for (auto& br : branches) {
      br.first = BinaryExpressionExp(lhs, BinaryOperation::kEquals,
                                     std::move(br.first));
    }
    return CaseExpressionExp(std::move(branches), std::move(otherwise));
  };
  return (branches.size() >= 2 && NeedsSingleEval(val_expr))
             ? WrapSingleEval(std::move(val_expr), build)
             : build(val_expr);
}

ExprOr VisitInExpression(const AstNode& node) {
  if (node.children.empty()) {
    return AstErr("empty IN");
  }
  ASSIGN_OR_RETURN(Expr, test, VisitExpression(*node.children.front()));
  const bool neg = node.detail == "NOT IN";
  if (const AstNode* list = node.Child("InList")) {
    ASSIGN_OR_RETURN(ExprVec, vals,
                     VisitChildren(*list, /*skip_trivia=*/false));
    return MaybeNegate(InExpressionExp(std::move(test), std::move(vals)), neg);
  }
  if (const AstNode* query = node.Child("Query")) {
    ASSIGN_OR_RETURN(SelectPtr, q, VisitQuery(*query));
    return QueryExpressionExp(std::move(q), std::move(test), false, neg);
  }
  if (const AstNode* unnest = node.Child("UnnestExpression")) {
    bool malformed = false;
    const AstNode* ec = UnnestInnerExpr(*unnest, &malformed);
    if (malformed) {
      return AstErr("malformed UNNEST");
    }
    Expr arr;
    if (ec != nullptr) {
      RETURN_IF_FAIL(VisitInto(arr, *ec));
    }
    return MaybeNegate(
        MakeQuantified(std::move(test), std::move(arr), "=", "ANY"), neg);
  }
  return AstErr("IN without values");
}

ExprOr VisitArrayElement(const AstNode& node) {
  Expr base;
  const AstNode* idx_node = nullptr;
  string accessor;
  for (const AstNode* c : NonTrivia(node)) {
    if (c->kind == "FunctionCall" && !c->children.empty() &&
        c->children.front()->kind == "PathExpression") {
      ASSIGN_OR_RETURN(string, raw, Path(*c->children.front()));
      string up = UpperCopy(raw);
      if (In(up, {"OFFSET", "ORDINAL", "SAFE_OFFSET", "SAFE_ORDINAL"})) {
        accessor = std::move(up);
        const auto args = NonTrivia(*c, 1);
        if (!args.empty()) {
          idx_node = args[0];
        }
        continue;
      }
    }
    if (!base) {
      RETURN_IF_FAIL(VisitInto(base, *c));
    }
  }
  if (!base || (idx_node == nullptr)) {
    return AstErr("malformed array element");
  }
  ASSIGN_OR_RETURN(Expr, idx, VisitExpression(*idx_node));
  return FunctionCallExp("array_element_" + Lower(accessor),
                         {std::move(base), std::move(idx)});
}

}  // namespace

// Values above INT64_MAX (decimal or 0x hex) keep their two's-complement bits.
StatusOr<int64_t> ParseIntLiteral(const GoogleSqlAstNode& node) {
  const string& t = node.detail;
  const bool hex = t.size() > 2 && IsHexPrefix(t);
  ASSIGN_OR_RETURN(uint64_t, mag,
                   ParseDigitsUint64(hex ? SV(t).substr(2) : SV(t),
                                     hex ? 16 : 10, "integer", t));
  return static_cast<int64_t>(mag);
}

StatusOr<uint64_t> ParseUnsignedLiteral(const GoogleSqlAstNode& node) {
  return ParseDigitsUint64(node.detail, 10, "unsigned", node.detail);
}

StatusOr<string> Identifier(const GoogleSqlAstNode& node) {
  if (node.kind != "Identifier") {
    return AstErr("expected Identifier");
  }
  const string& v = node.detail;
  if (v.size() >= 2 && v.front() == '`' && v.back() == '`') {
    return DecodeSingleComponent("\"" + v.substr(1, v.size() - 2) + "\"");
  }
  return v;
}

StatusOr<StrVec> CollectIdentifiers(const GoogleSqlAstNode& list) {
  const auto ids = list.Children("Identifier");
  StrVec out;
  out.reserve(ids.size());
  for (const GoogleSqlAstNode* id : ids) {
    ASSIGN_OR_RETURN(string, name, Identifier(*id));
    out.push_back(std::move(name));
  }
  return out;
}

StatusOr<StrVec> PathParts(const GoogleSqlAstNode& path) {
  ASSIGN_OR_RETURN(StrVec, out, CollectIdentifiers(path));
  return out.empty() ? StatusOr<StrVec>(AstErr("empty path expression"))
                     : std::move(out);
}

StatusOr<string> Path(const GoogleSqlAstNode& path) {
  ASSIGN_OR_RETURN(StrVec, parts, PathParts(path));
  return JoinParts(parts);
}

StatusOr<string> Alias(const GoogleSqlAstNode& node) {
  const auto* a = node.Child("Alias");
  const auto* id = (a != nullptr) ? a->Child("Identifier") : nullptr;
  return (id != nullptr) ? Identifier(*id) : StrOr(string{});
}

StatusOr<string> DecodeSingleComponent(std::string_view value) {
  auto take = [&](char lo, char hi) {
    if (!value.empty() && (value.front() == lo || value.front() == hi)) {
      value.remove_prefix(1);
      return true;
    }
    return false;
  };
  bool is_raw = take('r', 'R');
  const bool is_bytes = take('b', 'B');
  is_raw = is_raw || take('r', 'R');
  bool is_triple = false;
  if (value.size() >= 6 &&
      ((value.starts_with(R"(""")") && value.ends_with(R"(""")")) ||
       (value.starts_with("'''") && value.ends_with("'''")))) {
    is_triple = true;
  } else if (value.size() < 2 || value.front() != value.back() ||
             (value.front() != '\'' && value.front() != '"')) {
    return string(value);
  }
  const char quote = value.front();
  const size_t pad = is_triple ? 3 : 1;
  value = value.substr(pad, value.size() - (2 * pad));
  return is_raw ? StrOr(string(value))
                : DecodeStringEscapesImpl(value, is_bytes, is_triple, quote);
}

StatusOr<string> DecodeString(const GoogleSqlAstNode& node) {
  return DecodeLiteralComponents(node, "StringLiteralComponent");
}

StatusOr<WindowOrderTerm> ParseOrderingTerm(const GoogleSqlAstNode* term) {
  WindowOrderTerm parsed;
  if ((term == nullptr) || term->children.empty()) {
    return parsed;
  }
  const AstNode* collate = nullptr;
  for (const AstNode* c : NonTrivia(*term)) {
    if (c->kind == "NullOrder") {
      const string t =
          UpperCopy(c->detail.empty() ? SliceSource(c) : c->detail);
      parsed.nulls_first = Contains(t, "FIRST");
    } else if (c->kind == "Collate") {
      collate = c;
    } else if (!parsed.expression) {
      RETURN_IF_FAIL(VisitInto(parsed.expression, *c));
    }
  }
  if (!term->detail.empty()) {
    parsed.ascending = !Contains(UpperCopy(term->detail), "DESC");
  } else {
    // Inspect only trailing keyword tokens so names like `description` stay
    // ASC.
    const string src = UpperCopy(SliceSource(term));
    auto pop_word = [](SV& sv) -> SV {
      while (!sv.empty() && IsSpace(sv.back())) {
        sv.remove_suffix(1);
      }
      size_t end = sv.size();
      while (end > 0 && (IsAlnum(sv[end - 1]) || sv[end - 1] == '_')) {
        --end;
      }
      if (end == sv.size() ||
          (end > 0 && SV(".`'\"").find(sv[end - 1]) != kNpos)) {
        return {};
      }
      const SV word = sv.substr(end);
      sv.remove_suffix(word.size());
      return word;
    };
    SV sv(src);
    SV last = pop_word(sv);
    if ((last == "FIRST" || last == "LAST") && pop_word(sv) == "NULLS") {
      last = pop_word(sv);
    }
    parsed.ascending = last != "DESC";
  }
  if ((collate != nullptr) && parsed.expression) {
    RETURN_IF_FAIL(
        SetFrom(parsed.expression,
                MakeCollateCall(std::move(parsed.expression), *collate)));
  }
  return parsed;
}

StatusOr<std::vector<WindowOrderTerm>> ParseOrderingList(
    const GoogleSqlAstNode* list) {
  std::vector<WindowOrderTerm> terms;
  if (list == nullptr) {
    return terms;
  }
  terms.reserve(list->children.size());
  for (const AstNode* t : list->Children("OrderingExpression")) {
    ASSIGN_OR_RETURN(WindowOrderTerm, parsed, ParseOrderingTerm(t));
    if (parsed.expression) {
      terms.push_back(std::move(parsed));
    }
  }
  return terms;
}

StatusOr<string> SqlTypeFromAst(const GoogleSqlAstNode& node) {
  if (IsAstTrivia(node.kind)) {
    return string{};
  }
  if (node.kind == "PathExpression") {
    ASSIGN_OR_RETURN(string, p, Path(node));
    return UpperCopy(p);
  }
  if (node.kind == "Identifier") {
    return UpperCopy(node.detail);
  }
  if (node.kind == "SimpleType") {
    string base;
    for (const auto& c : node.children) {
      if (c->kind == "PathExpression" || c->kind == "Identifier") {
        ASSIGN_OR_RETURN(string, p, Path(*c));
        base = UpperCopy(c->kind == "Identifier" ? c->detail : p);
        break;
      }
    }
    if (!base.empty()) {
      if (const auto* tpl = node.Child("TypeParameterList")) {
        string params;
        for (const auto& p : tpl->children) {
          if (p->kind != "MaxLiteral" &&
              !In(p->kind, {"IntLiteral", "Identifier", "StringLiteral"})) {
            continue;
          }
          params += params.empty() ? "" : ", ";
          params += p->kind == "MaxLiteral"   ? "MAX"
                    : p->kind == "IntLiteral" ? p->detail
                                              : UpperCopy(p->detail);
        }
        if (!params.empty()) {
          base += "(" + params + ")";
        }
      }
      return base;
    }
  }
  if (node.kind == "ArrayType") {
    ASSIGN_OR_RETURN(string, nested, FirstNonEmptyChildType(node));
    return "ARRAY<" + (nested.empty() ? "INT64" : nested) + ">";
  }
  if (node.kind == "StructType") {
    string fields;
    for (const auto* f : node.Children("StructField")) {
      string np;
      if (const auto* id = f->Child("Identifier")) {
        ASSIGN_OR_RETURN(string, parsed, Identifier(*id));
        np = UpperCopy(parsed);
      }
      ASSIGN_OR_RETURN(string, tp, FirstNonEmptyChildType(*f, "Identifier"));
      if (tp.empty()) {
        continue;
      }
      fields += fields.empty() ? "" : ", ";
      if (!np.empty()) {
        fields.append(np).push_back(' ');
      }
      fields += tp;
    }
    return "STRUCT<" + fields + ">";
  }
  return FirstNonEmptyChildType(node);
}

void CollectFromBoundNames(const GoogleSqlAstNode& node,
                           std::unordered_set<string>* names) {
  auto add_alias = [&](const AstNode& n, bool* added = nullptr) {
    auto a = Alias(n);
    if (!a.HasValue()) {
      return false;
    }
    if (!a.Value().empty()) {
      names->insert(Lower(a.Value()));
      if (added) {
        *added = true;
      }
    }
    return true;
  };
  auto add_offset = [&](const AstNode& owner, bool def_offset) {
    const auto* oa = owner.Child("Alias");
    if (!oa) {
      return true;
    }
    if (const auto* id = oa->Child("Identifier")) {
      auto parsed = Identifier(*id);
      if (!parsed.HasValue()) {
        return false;
      }
      names->insert(Lower(parsed.Value()));
    } else if (def_offset) {
      names->insert("offset");
    }
    return true;
  };
  if (node.kind == "TablePathExpression") {
    const auto* unnest =
        add_alias(node) ? node.Child("UnnestExpression") : nullptr;
    if (unnest == nullptr) {
      return;
    }
    if (const auto* ewa = unnest->Child("ExpressionWithOptAlias");
        (ewa != nullptr) && !add_alias(*ewa)) {
      return;
    }
    for (const auto& c : unnest->children) {
      if (Contains(c->kind, "Offset") && !add_offset(*c, false)) {
        return;
      }
    }
    if (const auto* wo = node.Child("WithOffset")) {
      (void)add_offset(*wo, true);
    }
    return;
  }
  if (node.kind == "TableSubquery") {
    const auto* q = node.Child("Query");
    const auto* sel = (q != nullptr) ? q->Child("Select") : nullptr;
    if (const auto* list =
            (sel != nullptr) ? sel->Child("SelectList") : nullptr) {
      for (const auto* col : list->Children("SelectColumn")) {
        bool added = false;
        if (!add_alias(*col, &added)) {
          return;
        }
        const auto* c =
            added ? nullptr : FirstChildExcept(*col, {"Location", "Alias"});
        if ((c != nullptr) && c->kind == "PathExpression" &&
            c->children.size() == 1) {
          auto id = Identifier(*c->children.back());
          if (!id.HasValue()) {
            return;
          }
          names->insert(Lower(id.Value()));
        }
      }
    }
    if (q != nullptr) {
      for (const auto& c : q->children) {
        CollectFromBoundNames(*c, names);
      }
    }
    return;
  }
  for (const auto& c : node.children) {
    CollectFromBoundNames(*c, names);
  }
}

StatusOr<NamedWindowParts> ParseWindowSpecification(
    const GoogleSqlAstNode& spec) {
  NamedWindowParts parts;
  const auto* part = spec.Child("PartitionBy");
  const auto* order = spec.Child("OrderBy");
  const auto* frame = spec.Child("WindowFrame");
  if (const auto* inh = spec.Child("Identifier")) {
    ASSIGN_OR_RETURN(string, name, Identifier(*inh));
    const auto it = t_named_windows.find(Lower(name));
    if (it == t_named_windows.end()) {
      return AstErr("unknown window " + name);
    }
    parts = it->second;
    // Named-window refinement may only add clauses the base window lacks.
    if (part != nullptr) {
      return AstErr("PARTITION BY cannot refine named window " + name);
    }
    if ((order != nullptr) && !parts.order_by.empty()) {
      return AstErr("ORDER BY cannot override named window " + name);
    }
    if (parts.has_frame && ((order != nullptr) || (frame != nullptr))) {
      return AstErr("named window " + name + " with a frame cannot be refined");
    }
  }
  if (part != nullptr) {
    RETURN_IF_FAIL(SetFrom(parts.partition_by, VisitChildren(*part)));
  }
  if (order != nullptr) {
    RETURN_IF_FAIL(SetFrom(parts.order_by, ParseOrderingList(order)));
  }
  if (frame == nullptr) {
    return parts;
  }
  const string ut = UpperCopy(frame->detail);
  parts.frame_unit = ut.starts_with("RANGE")    ? WindowFrameUnit::kRange
                     : ut.starts_with("GROUPS") ? WindowFrameUnit::kGroups
                                                : WindowFrameUnit::kRows;
  const auto bounds = frame->Children("WindowFrameExpr");
  if (bounds.empty()) {
    return AstErr("window frame has no bounds");
  }
  parts.has_frame = true;
  RETURN_IF_FAIL(SetFrom(parts.frame_start, ParseFrameBound(*bounds[0])));
  if (bounds.size() == 1) {
    if (parts.frame_start.type == WindowFrameBoundType::kOffsetFollowing ||
        parts.frame_start.type == WindowFrameBoundType::kUnboundedFollowing) {
      return AstErr("a single-bound window frame cannot start with FOLLOWING");
    }
    parts.frame_end = {.type = WindowFrameBoundType::kCurrentRow,
                       .offset = nullptr};
  } else {
    RETURN_IF_FAIL(SetFrom(parts.frame_end, ParseFrameBound(*bounds[1])));
  }
  const auto* en = frame->Child("WindowFrameExclusion");
  if (en == nullptr) {
    en = frame->Child("WindowFrameExclude");
  }
  const size_t ep = (en != nullptr) ? kNpos : ut.find("EXCLUDE");
  const string et = (en != nullptr) ? UpperCopy(en->detail)
                    : ep != kNpos   ? ut.substr(ep + 7)
                                    : string{};
  if (!et.empty()) {
    using WFE = WindowFrameExclusion;
    static constexpr std::array<std::pair<SV, WFE>, 6> kExcl = {
        {{"CURRENT ROW", WFE::kCurrentRow},
         {"CURRENT_ROW", WFE::kCurrentRow},
         {"GROUP", WFE::kGroup},
         {"TIES", WFE::kTies},
         {"NO OTHERS", WFE::kNone},
         {"NO_OTHERS", WFE::kNone}}};
    const SV trimmed = TrimAsciiWhitespace(et);
    auto excl = Lookup(kExcl, trimmed);
    if (!excl) {
      return AstErr("unsupported window frame exclusion " + string(trimmed));
    }
    parts.exclusion = *excl;
  }
  return parts;
}

std::optional<StrVec> StructProjectionFields(const Expression& expr,
                                             size_t depth) {
  if (!expr || depth >= 32) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    if (v.IsStruct()) {
      return ExtractKeys(v.StructFields());
    }
    const auto obj = v.type == ValueType::kVarChar
                         ? json_doc::ParseDocument(v.AsStringView())
                         : std::nullopt;
    return (obj && obj->type == json_doc::JVal::kObj)
               ? std::optional(ExtractKeys(obj->obj))
               : std::nullopt;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = expr->AsFunctionCallExpression();
    if (call.FuncName() != "__struct_json__") {
      return std::nullopt;
    }
    const auto& args = call.Args();
    StrVec names;
    names.reserve(args.size() / 3);
    for (size_t i = 0; i + 2 < args.size(); i += 3) {
      const Value* nv = ConstOf(args[i], ValueType::kVarChar);
      if (nv == nullptr) {
        return std::nullopt;
      }
      names.emplace_back(nv->AsStringView());
    }
    return names;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const auto& q = expr->AsQueryExpression().Query();
    if (!q) {
      return std::nullopt;
    }
    if (q->AsStruct()) {
      StrVec names;
      names.reserve(q->SelectList().size());
      for (const NamedExpression& f : q->SelectList()) {
        if (!f.name.empty()) {
          names.push_back(f.name);
        } else if (f.expression &&
                   f.expression->Type() == TypeTag::kColumnValue &&
                   f.expression->AsColumnValue().GetColumnName().name != "*") {
          names.push_back(f.expression->AsColumnValue().GetColumnName().name);
        } else {
          return std::nullopt;
        }
      }
      return names;
    }
    if (q->SelectList().size() == 1) {
      return StructProjectionFields(q->SelectList()[0].expression, depth + 1);
    }
  }
  return std::nullopt;
}

bool ContainsNonImmutableCall(const Expression& expr) {
  return expr &&
         ((expr->Type() == TypeTag::kFunctionCallExp &&
           GetFunctionVolatility(expr->AsFunctionCallExpression().FuncName()) !=
               Volatility::kImmutable) ||
          std::ranges::any_of(ExpressionChildren(expr),
                              ContainsNonImmutableCall));
}

StatusOr<Expression> VisitExpression(const GoogleSqlAstNode& node) {
  const ScopedDepthGuard guard(t_expression_depth, kMaxExpressionDepth);
  if (guard.failed()) {
    return AstErr("expression nesting exceeds " +
                  std::to_string(kMaxExpressionDepth));
  }
  const SV k = node.kind;
  using Handler = ExprOr (*)(const AstNode&);
  static constexpr std::array<std::pair<SV, Handler>, 17> kDispatch = {
      {{"DateOrTimeLiteral", VisitDateOrTimeLiteral},
       {"ArrayConstructor", VisitArrayConstructor},
       {"BinaryExpression", VisitBinaryExpression},
       {"UnaryExpression", VisitUnaryExpression},
       {"FunctionCall", VisitFunction},
       {"AnalyticFunctionCall", VisitAnalyticFunctionCall},
       {"ArrayElement", VisitArrayElement},
       {"CaseValueExpression", VisitCaseExpression},
       {"CaseNoValueExpression", VisitCaseExpression},
       {"InExpression", VisitInExpression},
       {"IntervalExpr", VisitIntervalExpr},
       {"CastExpression", VisitCastExpression},
       {"NewConstructor", BuildNewConstructor},
       {"StructConstructorWithKeyword", VisitStructConstructor},
       {"StructConstructorWithParens", VisitStructConstructor},
       {"QuantifiedComparisonExpression", VisitQuantifiedComparison},
       {"LikeExpression", VisitLikeExpression}}};
  if (auto fn = Lookup(kDispatch, k)) {
    return (*fn)(node);
  }
  if (k == "PathExpression") {
    ASSIGN_OR_RETURN(StrVec, parts, PathParts(node));
    const string pn = JoinParts(parts);
    if (Expr sub = SubstituteUdfParameter(pn)) {
      return sub;
    }
    if (const auto* cs = FindSessionConstantExpressions()) {
      if (const auto it = cs->find(Lower(pn)); it != cs->end()) {
        return it->second;
      }
    }
    if (HasSessionConstant(pn)) {
      return StrConst(GetSessionConstant(pn));
    }
    return ColumnValueExp(parts.size() == 1
                              ? ColumnName("", parts[0])
                              : ColumnName(parts[0], JoinParts(parts, 1)));
  }
  if (k == "Star") {
    return ColumnValueExp("*");
  }
  if (k == "NullLiteral") {
    return NullConst();
  }
  if (k == "DefaultLiteral") {
    return FunctionCallExp("__column_default", {});
  }
  if (k == "BooleanLiteral") {
    return ConstantValueExp(Value(UpperCopy(node.detail) == "TRUE"));
  }
  if (k == "IntLiteral") {
    // ParseIntLiteral rejects signs, so v < 0 iff magnitude > INT64_MAX.
    ASSIGN_OR_RETURN(int64_t, v, ParseIntLiteral(node));
    Value parsed(v);
    return ConstantValueExp(v < 0 ? parsed.WithUnsigned() : parsed);
  }
  if (k == "FloatLiteral") {
    ASSIGN_OR_RETURN(double, v, ParseFloatLiteral(node));
    return ConstantValueExp(Value(v));
  }
  if (k == "StringLiteral") {
    ASSIGN_OR_RETURN(string, s, DecodeString(node));
    if (!IsValidUtf8Text(s)) {
      return AstErr("invalid UTF-8 string literal");
    }
    return std::make_shared<ConstantValue>(Value(std::move(s)),
                                           TextDomain::kString);
  }
  if (k == "BytesLiteral") {
    ASSIGN_OR_RETURN(string, b, DecodeBytes(node));
    return ConstantValueExp(Value::Bytes(std::move(b)));
  }
  if (In(k, {"JSONLiteral", "NumericLiteral", "BigNumericLiteral"})) {
    const auto* lit = node.Child("StringLiteral");
    if (lit == nullptr) {
      return AstErr("malformed " + node.kind);
    }
    ASSIGN_OR_RETURN(string, text, DecodeString(*lit));
    if (k == "JSONLiteral") {
      return ConstantValueExp(Value(std::move(text)).WithJson());
    }
    ASSIGN_OR_RETURN(Numeric128, parsed,
                     Numeric128::Parse(text, Numeric128::kDefaultPrecision,
                                       Numeric128::kDefaultScale));
    return ConstantValueExp(Value::Numeric(parsed));
  }
  if (k == "AndExpr" || k == "OrExpr") {
    return FoldBoolean(
        node, k == "AndExpr" ? BinaryOperation::kAnd : BinaryOperation::kOr);
  }
  if (k == "BitwiseShiftExpression") {
    const auto ops = NonTrivia(node);
    if (ops.size() != 2) {
      return AstErr("bit shift arity");
    }
    ASSIGN_OR_RETURN(Expr, lhs, VisitExpression(*ops[0]));
    ASSIGN_OR_RETURN(BinaryOperation, op, BinaryOp(node.detail));
    ASSIGN_OR_RETURN(Expr, rhs, VisitExpression(*ops[1]));
    return BinaryExpressionExp(std::move(lhs), op, std::move(rhs));
  }
  if (k == "ConcatExpr") {
    ExprVec args;
    args.reserve(node.children.size());
    bool all_arrays = true;
    for (const AstNode* c : NonTrivia(node)) {
      ASSIGN_OR_RETURN(Expr, arg, VisitExpression(*c));
      bool is_arr = arg->Type() == TypeTag::kArrayExp;
      if (!is_arr) {
        try {
          is_arr = arg->ResultType(Schema()).GetType() == TypeTag::kArray;
        } catch (const std::exception&) {
          auto inf = InferArrayElementSqlType(*c);
          is_arr = inf.HasValue() && inf.Value().starts_with("ARRAY<");
        }
      }
      all_arrays = all_arrays && is_arr;
      args.push_back(WrapIfBoolean(std::move(arg), *c));
    }
    return FunctionCallExp(
        (all_arrays && args.size() >= 2) ? "array_concat" : "concat",
        std::move(args));
  }
  if (k == "ExpressionWithAlias") {
    const auto* in = FirstChildExcept(node, {"Location", "Alias"});
    return (in != nullptr) ? VisitExpression(*in)
                           : AstErr("empty aliased expression");
  }
  if (k == "DotStar") {
    const auto* path = node.Child("PathExpression");
    if (path == nullptr) {
      return AstErr("malformed DotStar");
    }
    ASSIGN_OR_RETURN(string, rel, Path(*path));
    return ColumnValueExp(ColumnName(std::move(rel), "*"));
  }
  if (k == "BetweenExpression") {
    const auto ops = NonTrivia(node);
    if (ops.size() != 3) {
      return AstErr("BETWEEN arity");
    }
    const bool neg = node.detail == "NOT BETWEEN";
    ASSIGN_OR_RETURN(Expr, probe, VisitExpression(*ops[0]));
    ASSIGN_OR_RETURN(Expr, lo, VisitExpression(*ops[1]));
    ASSIGN_OR_RETURN(Expr, hi, VisitExpression(*ops[2]));
    // Route volatile/subquery probes through __between so X evaluates once.
    if (NeedsSingleEval(probe)) {
      return MaybeNegate(
          FunctionCallExp("__between",
                          {std::move(probe), std::move(lo), std::move(hi)}),
          neg);
    }
    ASSIGN_OR_RETURN(Expr, probe_hi, VisitExpression(*ops[0]));
    return MaybeNegate(
        BinaryExpressionExp(
            BinaryExpressionExp(std::move(probe),
                                BinaryOperation::kGreaterThanEquals,
                                std::move(lo)),
            BinaryOperation::kAnd,
            BinaryExpressionExp(std::move(probe_hi),
                                BinaryOperation::kLessThanEquals,
                                std::move(hi))),
        neg);
  }
  if (k == "ExpressionSubquery") {
    const auto* query = node.Child("Query");
    if (query == nullptr) {
      return AstErr("subquery without query");
    }
    ASSIGN_OR_RETURN(SelectPtr, q, VisitQuery(*query));
    if (node.detail == "modifier=ARRAY") {
      ASSIGN_OR_RETURN(string, et, InferSubqueryArrayElementType(*query));
      return MakeArrayQuery(std::move(q), std::move(et));
    }
    return QueryExpressionExp(std::move(q), nullptr,
                              node.detail == "modifier=EXISTS", false);
  }
  if (k == "ExtractExpression") {
    if (node.children.size() < 2) {
      return AstErr("EXTRACT arity");
    }
    string part;
    if (auto tok = WeekdayDatePartToken(*node.children[0])) {
      part = std::move(*tok);
    } else {
      ASSIGN_OR_RETURN(string, raw, Path(*node.children[0]));
      part = Lower(raw);
    }
    ExprVec args;
    RETURN_IF_FAIL(VisitPush(args, *node.children[1]));
    if (node.children.size() >= 3) {
      RETURN_IF_FAIL(VisitPush(args, *node.children[2]));
    }
    return FunctionCallExp("extract_" + part, std::move(args));
  }
  if (k == "ParameterExpr") {
    const auto* id = node.Child("Identifier");
    return (id != nullptr) ? ExprOr(ColumnValueExp(id->detail))
                           : AstErr("invalid parameter expression");
  }
  if (k == "RangeLiteral") {
    if (const auto* s = node.Child("StringLiteral")) {
      ASSIGN_OR_RETURN(string, text, DecodeString(*s));
      return StrConst(std::move(text));
    }
    return StrConst(node.detail);
  }
  if (k == "DateOrTimeUnit") {
    ASSIGN_OR_RETURN(string, unit, DateOrTimeUnitText(node));
    return StrConst(std::move(unit));
  }
  if (k == "DotIdentifier") {
    if (node.children.size() < 2 || node.children[1]->kind != "Identifier") {
      return AstErr("invalid DotIdentifier");
    }
    ASSIGN_OR_RETURN(Expr, base, VisitExpression(*node.children[0]));
    ASSIGN_OR_RETURN(string, field, Identifier(*node.children[1]));
    return FunctionCallExp("get_field",
                           {std::move(base), StrConst(std::move(field))});
  }
  if (k == "UnnestExpression") {
    bool malformed = false;
    const AstNode* ec = UnnestInnerExpr(node, &malformed);
    if (malformed) {
      return AstErr("malformed UNNEST");
    }
    return (ec != nullptr) ? VisitExpression(*ec) : AstErr("empty UNNEST");
  }
  if (k == "DotGeneralizedField" && node.children.size() >= 2) {
    ASSIGN_OR_RETURN(Expr, base, VisitExpression(*node.children[0]));
    ASSIGN_OR_RETURN(string, ext, Path(*node.children.back()));
    return FunctionCallExp("__get_extension",
                           {std::move(base), StrConst(std::move(ext))});
  }
  return AstErr("unsupported expression " + node.kind);
}

}  // namespace ast_visitor_detail

bool NeedsRelationalEvaluation(const Expression& expression, bool top_level) {
  if (!expression) {
    return false;
  }
  const auto any_nested = [](const auto& range) {
    return std::ranges::any_of(range, [](const Expression& c) {
      return NeedsRelationalEvaluation(c, false);
    });
  };
  switch (expression->Type()) {
    case TypeTag::kQueryExp:
    case TypeTag::kIntervalExp:
    case TypeTag::kWindowFunctionExp:
      return true;
    case TypeTag::kAggregateExp: {
      const auto& agg = expression->AsAggregateExpression();
      return IsExtendedAggregate(agg.GetType()) || !top_level ||
             NeedsRelationalEvaluation(agg.Child());
    }
    // Intentionally excludes kCastExp (falls through to default false).
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCaseExp:
    case TypeTag::kInExp:
    case TypeTag::kArrayExp:
      return any_nested(ExpressionChildren(expression));
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      if (call.FuncName() == "__value_table_value") {
        return call.Args().size() != 1 || !call.Args()[0] ||
               call.Args()[0]->Type() != TypeTag::kColumnValue ||
               call.Args()[0]->AsColumnValue().GetColumnName().name != "*";
      }
      if (call.FuncName() == "__proto_new" ||
          FindSqlScalarFunction(ast_visitor_detail::Lower(call.FuncName()))
              .has_value() ||
          any_nested(call.Args())) {
        return true;
      }
      const char* hatch =
          ::tinylamb::platform::GetEnv("TINYLAMB_SCALAR_FN_CASCADES");
      return hatch == nullptr || std::string_view(hatch) != "1";
    }
    case TypeTag::kColumnValue: {
      const ColumnName& name = expression->AsColumnValue().GetColumnName();
      return name.name != "*" && (name.schema.find('.') != std::string::npos ||
                                  name.name.find('.') != std::string::npos);
    }
    default:
      return false;
  }
}

StatusOr<std::string> DecodeStringEscapes(std::string_view value, bool is_bytes,
                                          bool is_triple, char quote) {
  return ast_visitor_detail::DecodeStringEscapesImpl(value, is_bytes, is_triple,
                                                     quote);
}

std::optional<std::string> NormalizeTimestampText(const std::string& text) {
  return ast_visitor_detail::NormalizeTimestampTextImpl(text);
}

}  // namespace tinylamb
