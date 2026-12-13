/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/expression_eval.hpp"

#include "common/platform/process.hpp"

// The regexp_* branches below drive libstdc++'s <regex>, and under
// sanitizer-enabled -O2 inlining GCC 15 reports -Wmaybe-uninitialized for
// std::function state inside <regex_automaton.h>/<std_function.h> even though
// every std::regex object here is fully constructed before use. The false
// positive lives in the standard library, not in this file; suppress it for
// this translation unit only. The pragma must precede the includes it covers:
// the diagnostics are attributed to code instantiated from those headers.
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#if defined(__GNUC__) && !defined(__clang__)
// GCC 15 reports -Wmaybe-uninitialized inside <regex>'s NFA construction when
// instantiating std::regex in sanitizer builds; the library code is fine.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
#include <regex>
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/digest.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/math_utils.hpp"
#include "common/regex_guard.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/json_text.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/statement.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

// Single definition of truthiness: Value::Truthy is the semantic reference
// (AST evaluation, VectorizedExpression, and DataChunk all use it). The
// residual/scan-filter path must not diverge for DOUBLE 0.0 or "".
bool Truthy(const Value& value) { return value.Truthy(); }

size_t DistinctValueHash::operator()(const Value& value) const {
  return std::hash<Value>()(CanonicalDistinctValue(value));
}

bool DistinctValueEqual::operator()(const Value& left,
                                    const Value& right) const {
  if (left.type != right.type) {
    return false;
  }
  if (left.type == ValueType::kDouble) {
    const double x = left.value.double_value;
    const double y = right.value.double_value;
    if (std::isnan(x) && std::isnan(y)) {
      return true;
    }
    return x == y;
  }
  return left == right;
}

Value CanonicalDistinctValue(const Value& value) {
  // GROUP BY / DISTINCT / semi-anti key canonicalization. A case-insensitive
  // key is folded through the shared collation contract (type/collation.hpp)
  // so a grouped 'a'/'A' pair and an ORDER BY over the same key agree on
  // which rows are peers.
  if (CollationOf(value) == Collation::kCaseInsensitive) {
    return ApplyCollation(value, Collation::kCaseInsensitive);
  }
  if (value.type == ValueType::kDouble) {
    const double d = value.value.double_value;
    if (std::isnan(d)) {
      return Value(std::numeric_limits<double>::quiet_NaN());
    }
    if (d == 0.0) {
      return Value(0.0);  // -0.0 folds to +0.0
    }
  }
  return value;
}

namespace {
// Single source of truth for group-key cell equality (NaN peers, -0/+0).
bool GroupKeyCellEqual(const Value& x, const Value& y) {
  if (x.type != y.type) {
    return false;
  }
  if (x.type == ValueType::kDouble) {
    const double p = x.value.double_value;
    const double q = y.value.double_value;
    if (std::isnan(p) && std::isnan(q)) {
      return true;
    }
    return p == q;
  }
  return x == y;
}
}  // namespace

bool GroupKeyEqual::operator()(const Row& a, const Row& b) const {
  if (a.values_.size() != b.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < a.values_.size(); ++i) {
    if (!GroupKeyCellEqual(a.values_[i], b.values_[i])) {
      return false;
    }
  }
  return true;
}

size_t GroupKeyTransparentHash::operator()(
    const std::vector<Value>& values) const {
  // Reproduces std::hash<Row> bit-for-bit so a scratch key vector and the Row
  // it becomes probe the same bucket.
  uint64_t ret = 0x9e3779b97f4a7c15ULL;
  for (const auto& v : values) {
    ret = (ret << 7) | (ret >> 57);
    ret ^= std::hash<Value>()(v);
    ret *= 0x100000001b3ULL;
  }
  return ret;
}

bool GroupKeyTransparentEqual::operator()(const Row& a, const Row& b) const {
  return GroupKeyEqual{}(a, b);
}

bool GroupKeyTransparentEqual::operator()(const std::vector<Value>& a,
                                          const Row& b) const {
  if (a.size() != b.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!GroupKeyCellEqual(a[i], b.values_[i])) {
      return false;
    }
  }
  return true;
}

bool GroupKeyTransparentEqual::operator()(const Row& a,
                                          const std::vector<Value>& b) const {
  return (*this)(b, a);
}

namespace {

StatusOr<int> FindColumn(const Schema& schema, const ColumnName& name,
                         bool allow_bare_fallback = true) {
  int match = -1;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    const bool exact = !name.schema.empty() &&
                       IdentifierEquals(candidate.schema, name.schema) &&
                       IdentifierEquals(candidate.name, name.name);
    const bool unqualified =
        name.schema.empty() && IdentifierEquals(candidate.name, name.name);
    if (exact || unqualified) {
      if (match >= 0 && unqualified) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ambiguous column " + name.name);
      }
      match = static_cast<int>(i);
    }
  }
  if (match < 0 && !name.schema.empty() && allow_bare_fallback) {
    // Bare-name fallback for a qualified reference is only safe when this
    // schema carries no aliases at all (degraded metadata such as raw catalog
    // rows).  Once columns are aliased, a reference qualified by another
    // alias (`t1.x` seen from inside `... AS t2`) belongs to an outer scope;
    // capturing a same-named local column silently turns correlated
    // predicates into wrong local filters.  Callers resolve every scope
    // without this fallback first (Lookup below), so an inner projected
    // schema never steals a qualified reference from the tuple it names.
    bool any_qualified = false;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (!schema.GetColumn(i).Name().schema.empty()) {
        any_qualified = true;
        break;
      }
    }
    if (!any_qualified) {
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (IdentifierEquals(schema.GetColumn(i).Name().name, name.name)) {
          if (match >= 0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "ambiguous column " + name.name);
          }
          match = static_cast<int>(i);
        }
      }
    }
  }
  if (match < 0 && name.schema.empty()) {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (IdentifierEquals(schema.GetColumn(i).Name().schema, name.name)) {
        if (match >= 0) {
          return -1;
        }
        match = static_cast<int>(i);
      }
    }
  }
  return match;
}

StatusOr<int> FindColumnCached(const Schema& schema, const ColumnName& name,
                               bool allow_bare_fallback,
                               ColumnLookupCache* cache) {
  if (cache == nullptr) [[unlikely]] {
    return FindColumn(schema, name, allow_bare_fallback);
  }
  auto& entries = cache->schemas[schema.LookupIdentity()];
  auto [it, inserted] = entries.try_emplace(name);
  int& cached = allow_bare_fallback ? it->second.fallback : it->second.strict;
  if (inserted || cached == -2) [[unlikely]] {
    StatusOr<int> result = FindColumn(schema, name, allow_bare_fallback);
    if (result.HasValue()) {
      cached = result.Value();
      return result;
    }
    return result;
  }
  return cached;
}

// ---- Nested field resolution ----------------------------------------------
// GoogleSQL allows dotted references into STRUCT/PROTO values (`t.Info.x`,
// `t.Info.str_value`).  Base relations store such values as text: struct
// constructors produce JSON-like objects, proto constructors the proto text
// format.  The helpers below resolve remaining path segments against those
// encodings so a single Lookup covers plain columns and nested fields.

// Extracts `key` from a JSON object string using the canonical member splitter
// and decoder (case-insensitive identifier match, whitespace-tolerant, full
// JSON string unescaping).
StatusOr<bool> JsonExtractField(std::string_view json, std::string_view key,
                                Value* out) {
  if (json.size() < 2 || json.front() != '{' || json.back() != '}' ||
      LooksLikeProtoText(json)) {
    return false;
  }
  for (const auto& [member_key, text] :
       SplitJsonObjectMembers(std::string(json.substr(1, json.size() - 2)))) {
    if (!IdentifierEquals(member_key, key)) {
      continue;
    }
    Value parsed;
    if (!JsonTextToValue(text, &parsed)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "get_field: malformed member value");
    }
    *out = std::move(parsed);
    return true;
  }
  return false;
}

// Proto text field reads (scalar / repeated / nested / has_ pseudo fields,
// DATE/TIMESTAMP format annotations and enum defaults) live in the shared
// expression-layer helper; see expression/proto_text.hpp.

StatusOr<Value> TryResolveFieldPath(const Value& base,
                                    const std::vector<std::string>& fields) {
  Value current = base;
  for (const std::string& field : fields) {
    if (current.IsNull()) {
      return Value();
    }
    if (current.type == ValueType::kArray) {
      ASSIGN_OR_RETURN(
          Value, flattened,
          FunctionCallExp("get_field",
                          {ConstantValueExp(current),
                           ConstantValueExp(Value(std::string(field)))})
              ->TryEvaluate(Row(), Schema()));
      current = std::move(flattened);
      continue;
    }
    if (current.type == ValueType::kStruct) {
      const auto& struct_fields = current.StructFields();
      bool found = false;
      for (const auto& [key, val] : struct_fields) {
        if (IdentifierEquals(key, field)) {
          current = val;
          found = true;
          break;
        }
      }
      if (!found && struct_fields.size() == 1 &&
          struct_fields.front().first.empty()) {
        current = struct_fields.front().second;
        found = true;
      }
      if (!found) {
        return StatusError(StatusCode::kInvalidArgument,
                           "field " + field + " not found");
      }
      continue;
    }
    if (current.type != ValueType::kVarChar) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "cannot access field " + field + " of a non-struct value");
    }
    const std::string_view text(current.value.varchar_value);
    if (TryProtoTextGetField(text, field, &current)) {
      continue;
    }
    ASSIGN_OR_RETURN(bool, json_resolved,
                     JsonExtractField(text, field, &current));
    if (!json_resolved) {
      return StatusError(StatusCode::kInvalidArgument,
                         "field " + field + " not found");
    }
  }
  return current;
}

std::vector<std::string> SplitDottedName(const std::string& name) {
  std::vector<std::string> parts;
  size_t start = 0;
  while (true) {
    size_t dot = name.find('.', start);
    if (dot == std::string::npos) {
      parts.push_back(name.substr(start));
      break;
    }
    parts.push_back(name.substr(start, dot - start));
    start = dot + 1;
  }
  return parts;
}

// Encodes one row as a typed STRUCT Value keyed by column name.  Used to
// resolve a bare alias reference (`FROM (...) t ... SELECT t`) to the whole
// row, mirroring GoogleSQL's structural treatment of rows as structs.
Value RowAsStructValue(const Row& row, const Schema& schema) {
  std::vector<std::pair<std::string, Value>> fields;
  fields.reserve(row.values_.size());
  for (size_t i = 0; i < row.values_.size(); ++i) {
    std::string key;
    if (i < schema.ColumnCount()) {
      key = schema.GetColumn(i).Name().name;
    }
    if (key.empty()) {
      key.push_back('f');
      AppendInteger(key, i + 1);
    }
    fields.emplace_back(std::move(key), row.values_[i]);
  }
  return Value::Struct(std::move(fields));
}

// ---- Three-valued SQL equality over struct-encoded values ------------------
// Structs live as flat JSON objects (`{"f1":1,"f2":...}`); GoogleSQL compares
// them positionally with full three-valued logic (a NULL anywhere yields
// UNKNOWN, never FALSE), and field names are not part of identity.  Plain
// scalars keep ordinary equality.

bool LooksLikeStructJson(const Value& value) {
  return value.type == ValueType::kVarChar &&
         value.value.varchar_value.size() >= 2 &&
         value.value.varchar_value.front() == '{' &&
         value.value.varchar_value.back() == '}';
}

bool IsStructValue(const Value& value) {
  return value.type == ValueType::kStruct || LooksLikeStructJson(value);
}

// Splits a top-level JSON object into ordered raw field-value texts (names
// discarded: structural equality is positional).
bool JsonObjectFieldTexts(std::string_view json,
                          std::vector<std::string_view>* values) {
  if (json.size() < 2 || json.front() != '{' || json.back() != '}') {
    return false;
  }
  size_t i = 1;
  const size_t end = json.size() - 1;
  while (i < end) {
    // Field name.
    while (i < end &&
           (std::isspace(static_cast<unsigned char>(json[i])) != 0)) {
      ++i;
    }
    if (i < end && json[i] == '"') {
      ++i;
      while (i < end) {
        if (json[i] == '\\') {
          i += 2;
          continue;
        }
        if (json[i] == '"') {
          break;
        }
        ++i;
      }
      ++i;
    } else {
      return false;
    }
    while (i < end &&
           (std::isspace(static_cast<unsigned char>(json[i])) != 0)) {
      ++i;
    }
    if (i >= end || json[i] != ':') {
      return false;
    }
    ++i;
    while (i < end &&
           (std::isspace(static_cast<unsigned char>(json[i])) != 0)) {
      ++i;
    }
    // Raw value through the matching close.
    const size_t value_begin = i;
    // A string-encoded nested struct/array may appear either as strict JSON
    // ("{\"a\":1}", escapes keep quotes balanced) or in the legacy raw form
    // ("{"a":1}", inner quotes unescaped).  Detect the raw form by a quote
    // immediately followed by an opening bracket and scan to the matching
    // close bracket, ignoring quote state inside.
    const bool raw_embedded = i + 1 < end && json[i] == '"' &&
                              (json[i + 1] == '{' || json[i + 1] == '[');
    int depth = 0;
    bool in_string = false;
    if (raw_embedded) {
      ++i;  // opening quote
      while (i < end) {
        const char c = json[i];
        if (c == '{' || c == '[') {
          ++depth;
        } else if (c == '}' || c == ']') {
          --depth;
          if (depth == 0) {
            ++i;
            break;
          }
        }
        ++i;
      }
      if (i < end && json[i] == '"') {
        ++i;  // closing quote
      }
      values->emplace_back(json.substr(value_begin, i - value_begin));
      if (i < end && json[i] == ',') {
        ++i;
      }
      continue;
    }
    while (i < end) {
      const char c = json[i];
      if (in_string) {
        if (c == '\\') {
          ++i;
        } else if (c == '"') {
          in_string = false;
        }
      } else if (c == '"') {
        in_string = true;
      } else if (c == '{' || c == '[') {
        ++depth;
      } else if (c == '}' || c == ']') {
        --depth;
      } else if (c == ',' && depth == 0) {
        break;
      }
      ++i;
    }
    if (i == value_begin) {
      return false;
    }
    values->emplace_back(json.substr(value_begin, i - value_begin));
    if (i < end && json[i] == ',') {
      ++i;
    }
  }
  return true;
}

// 1 = TRUE, 0 = FALSE, -1 = UNKNOWN.
StatusOr<int> ThreeValuedEqualsImpl(const Value& left, const Value& right);

constexpr int kMaxEncodedFieldDepth = 128;

StatusOr<int> CompareEncodedField(std::string_view raw_left,
                                  std::string_view raw_right, int depth = 0) {
  if (depth >= kMaxEncodedFieldDepth) {
    return StatusError(StatusCode::kInvalidArgument,
                       "struct JSON comparison nesting depth exceeded");
  }
  auto trim = [](std::string_view s) {
    size_t b = 0;
    size_t e = s.size();
    while (b < e && std::isspace(static_cast<unsigned char>(s[b]))) {
      ++b;
    }
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) {
      --e;
    }
    return s.substr(b, e - b);
  };
  const std::string_view l = trim(raw_left);
  const std::string_view r = trim(raw_right);
  if (l.empty() || r.empty()) {
    return l == r ? 1 : 0;
  }
  // Match AST StructJsonCompare: only the unquoted JSON null token is SQL NULL;
  // quoted "\"null\"" is a regular string literal and compares normally below.
  if (l == "null" || r == "null") {
    return -1;
  }
  if (l.front() == '{' && l.back() == '}' && r.front() == '{' &&
      r.back() == '}') {
    std::vector<std::string_view> lv;
    std::vector<std::string_view> rv;
    if (!JsonObjectFieldTexts(l, &lv) || !JsonObjectFieldTexts(r, &rv)) {
      return l == r ? 1 : 0;
    }
    if (lv.size() != rv.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < lv.size(); ++i) {
      ASSIGN_OR_RETURN(int, field,
                       CompareEncodedField(lv[i], rv[i], depth + 1));
      if (field == 0) {
        return 0;
      }
      if (field < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  if (l.front() == '"' && l.back() == '"' && r.front() == '"' &&
      r.back() == '"') {
    // String values: compare contents.  Contents may themselves be encoded
    // structs (nested fields), so recurse after stripping the quotes.
    const std::string_view inner_l = l.substr(1, l.size() - 2);
    const std::string_view inner_r = r.substr(1, r.size() - 2);
    if (!inner_l.empty() && !inner_r.empty() && inner_l.front() == '{' &&
        inner_l.back() == '}' && inner_r.front() == '{' &&
        inner_r.back() == '}') {
      return CompareEncodedField(inner_l, inner_r, depth + 1);
    }
    return inner_l == inner_r ? 1 : 0;
  }
  if (l == r) {
    return 1;
  }
  // Numeric comparison so "1" vs "1.0" agrees with scalar semantics.
  try {
    const double ld = std::stod(std::string(l));
    const double rd = std::stod(std::string(r));
    return ld == rd ? 1 : 0;
  } catch (const std::exception&) {
    return 0;
  }
}

StatusOr<int> ThreeValuedEqualsImpl(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return -1;
  }
  if (left.type == ValueType::kArray && right.type == ValueType::kArray) {
    const auto& le = left.ArrayElements();
    const auto& re = right.ArrayElements();
    if (le.size() != re.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < le.size(); ++i) {
      ASSIGN_OR_RETURN(int, element, ThreeValuedEqualsImpl(le[i], re[i]));
      if (element == 0) {
        return 0;
      }
      if (element < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    const auto& lf = left.StructFields();
    const auto& rf = right.StructFields();
    if (lf.size() != rf.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < lf.size(); ++i) {
      ASSIGN_OR_RETURN(int, field,
                       ThreeValuedEqualsImpl(lf[i].second, rf[i].second));
      if (field == 0) {
        return 0;
      }
      if (field < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  if (LooksLikeStructJson(left) && LooksLikeStructJson(right)) {
    std::vector<std::string_view> lv;
    std::vector<std::string_view> rv;
    if (!JsonObjectFieldTexts(left.value.varchar_value, &lv) ||
        !JsonObjectFieldTexts(right.value.varchar_value, &rv)) {
      return left.value.varchar_value == right.value.varchar_value ? 1 : 0;
    }
    if (lv.size() != rv.size()) {
      return 0;
    }
    bool saw_unknown = false;
    for (size_t i = 0; i < lv.size(); ++i) {
      ASSIGN_OR_RETURN(int, field, CompareEncodedField(lv[i], rv[i], 1));
      if (field == 0) {
        return 0;
      }
      if (field < 0) {
        saw_unknown = true;
      }
    }
    return saw_unknown ? -1 : 1;
  }
  // Mixed types take the canonical `=` path: numeric promotion decides
  // INT64-vs-DOUBLE (1 IN (SELECT 1.0) is TRUE, mirroring `1 = 1.0`), and
  // genuinely incomparable operands retain their comparison error.
  {
    StatusOr<Value> eq = TryBinary(BinaryOperation::kEquals, left, right);
    if (!eq.HasValue()) {
      return eq.GetStatus();
    }
    if (eq.Value().IsNull()) {
      return -1;
    }
    return Truthy(eq.Value()) ? 1 : 0;
  }
}

}  // namespace

// Three-valued equality entry point for quantified comparisons
// (__quantified__ element tests): propagates comparison errors (e.g.
// collation conflicts or incomparable types) to match subquery IN/ANY/ALL.
// Struct-shaped operands take the positional JSON path; plain strings keep
// ordinary (never JSON-parsed) equality.
StatusOr<int> ThreeValuedEquals(const Value& left, const Value& right) {
  return ThreeValuedEqualsImpl(left, right);
}

StatusOr<Value> TryLookup(const ColumnName& name, const Scope& scope) {
  // The frontend can preserve a dotted reference entirely in the qualifier
  // (`outer_table.a.repeated_field`) instead of splitting it into
  // qualifier/name components.  Resolve the longest physical column prefix
  // first so nested correlated proto/STRUCT fields bind to the right scope.
  const bool has_nested_path = name.schema.find('.') != std::string::npos ||
                               name.name.find('.') != std::string::npos;
  if (has_nested_path) {
    std::string full_name = name.schema;
    if (!full_name.empty() && !name.name.empty()) {
      full_name += ".";
    }
    full_name += name.name;
    const std::vector<std::string> full_segments = SplitDottedName(full_name);
    if (full_segments.size() >= 2) {
      for (const Scope* current = &scope; current != nullptr;
           current = current->outer) {
        if (current->row == nullptr || current->schema == nullptr) {
          continue;
        }
        for (size_t column_index = 0;
             column_index < current->schema->ColumnCount(); ++column_index) {
          const ColumnName& candidate =
              current->schema->GetColumn(column_index).Name();
          std::vector<std::string> base_segments;
          if (!candidate.schema.empty()) {
            base_segments = SplitDottedName(candidate.schema);
          }
          for (std::string part : SplitDottedName(candidate.name)) {
            base_segments.push_back(std::move(part));
          }
          if (base_segments.empty() ||
              full_segments.size() <= base_segments.size() ||
              !std::equal(
                  base_segments.begin(), base_segments.end(),
                  full_segments.begin(),
                  [](const std::string& left, const std::string& right) {
                    return IdentifierEquals(left, right);
                  })) {
            continue;
          }
          return TryResolveFieldPath(
              (*current->row)[column_index],
              std::vector<std::string>(
                  full_segments.begin() +
                      static_cast<ptrdiff_t>(base_segments.size()),
                  full_segments.end()));
        }
      }
    }
  }
  for (const Scope* current = &scope; current != nullptr;
       current = current->outer) {
    if (current->row == nullptr || current->schema == nullptr) {
      continue;
    }
    // USING joins keep one merged column per declared name even though the
    // physical schema duplicates it: bare references coalesce every match
    // instead of raising ambiguity.  Qualified references still bind to a
    // single side.
    if (current->using_columns != nullptr && name.schema.empty() &&
        name.name.find('.') == std::string::npos) {
      std::vector<size_t> matches;
      matches.reserve(current->schema->ColumnCount());
      for (size_t i = 0; i < current->schema->ColumnCount(); ++i) {
        if (IdentifierEquals(current->schema->GetColumn(i).Name().name,
                             name.name)) {
          matches.push_back(i);
        }
      }
      const bool merged =
          matches.size() > 1 &&
          std::any_of(current->using_columns->begin(),
                      current->using_columns->end(),
                      [&](const std::string& using_name) {
                        return IdentifierEquals(using_name, name.name);
                      });
      if (merged) {
        for (const size_t index : matches) {
          const Value& candidate = (*current->row)[index];
          if (!candidate.IsNull()) {
            return candidate;
          }
        }
        return Value();
      }
    }
    ASSIGN_OR_RETURN(int, offset,
                     (FindColumnCached(*current->schema, name, false,
                                       (current->lookup_cache == nullptr
                                            ? active_lookup_cache
                                            : current->lookup_cache))));

    if (offset >= 0) {
      return (*current->row)[static_cast<size_t>(offset)];
    }
  }
  // Degraded-metadata pass: only after no scope bound the reference exactly
  // may a schema without any qualified column capture it by bare name.
  // Resolving inner projected schemas (ORDER BY keys see bare output columns
  // like `id`) before the outer scope would otherwise bind `p2.id` to the
  // inner `id` column of a different tuple.
  for (const Scope* current = &scope; current != nullptr;
       current = current->outer) {
    if (current->row == nullptr || current->schema == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(int, offset,
                     (FindColumnCached(*current->schema, name, true,
                                       (current->lookup_cache == nullptr
                                            ? active_lookup_cache
                                            : current->lookup_cache))));

    if (offset >= 0) {
      return (*current->row)[static_cast<size_t>(offset)];
    }
  }
  // A proto value table has one encoded message column.  In that shape the
  // qualified star denotes the value itself (it is later wrapped by SELECT
  // AS <proto>), rather than a physical column literally named "*".
  if (name.name == "*" && !name.schema.empty()) {
    for (const Scope* current = &scope; current != nullptr;
         current = current->outer) {
      if (current->row == nullptr || current->schema == nullptr ||
          current->schema->ColumnCount() != 1) {
        continue;
      }
      // Only a genuine proto/value table carries its payload in a single
      // VARCHAR column. A relation that happens to have been pruned to one
      // column must not be mistaken for one, otherwise a qualified star over
      // it silently returns that column instead of failing.
      if (current->schema->GetColumn(0).Type() != ValueType::kVarChar ||
          (*current->row)[0].type != ValueType::kVarChar) {
        continue;
      }
      const ColumnName& column = current->schema->GetColumn(0).Name();
      if (IdentifierEquals(column.schema, name.schema)) {
        return (*current->row)[0];
      }
    }
  }
  // Fast path for a one-column proto value table.  This is intentionally
  // independent of whether the parser kept `p.x` in the qualifier or in the
  // dotted column name; both spellings occur in the resolved AST.
  for (const Scope* current = &scope; current != nullptr;
       current = current->outer) {
    if (current->row == nullptr || current->schema == nullptr ||
        current->schema->ColumnCount() != 1 ||
        (*current->row)[0].type != ValueType::kVarChar) {
      continue;
    }
    const ColumnName& physical = current->schema->GetColumn(0).Name();
    const std::string qualifier =
        name.schema.empty() ? std::string() : name.schema;
    std::string field = name.name;
    if (name.schema.empty()) {
      const size_t dot = field.find('.');
      if (dot == std::string::npos) {
        if (IdentifierEquals(field, physical.schema)) {
          return (*current->row)[0];
        }
        continue;
      }
      field = field.substr(dot + 1);
    } else if (!IdentifierEquals(qualifier, physical.schema)) {
      continue;
    }
    Value decoded;
    if (TryProtoTextGetField((*current->row)[0].value.varchar_value, field,
                             &decoded)) {
      return decoded;
    }
  }
  // Dotted references (`t.Info.str_value`, `s.a`, `sub.ca.a`) may address
  // nested fields of a STRUCT/PROTO value rather than a plain column.  Split
  // the full path into segments and, per scope level (innermost outward),
  // try every split point: the leading segments form a (possibly qualified)
  // column reference and the trailing segments traverse encoded field values.
  std::vector<std::string> segments =
      name.schema.empty() ? SplitDottedName(name.name) : [&] {
        std::vector<std::string> parts = SplitDottedName(name.schema);
        for (std::string& part : SplitDottedName(name.name)) {
          parts.push_back(std::move(part));
        }
        return parts;
      }();
  if (segments.size() >= 2) {
    const std::vector<std::string> fields(segments.begin() + 1, segments.end());
    for (const Scope* current = &scope; current != nullptr;
         current = current->outer) {
      if (current->row == nullptr || current->schema == nullptr) {
        continue;
      }
      if (name.schema.empty() && current->schema->ColumnCount() == 1 &&
          (*current->row)[0].type == ValueType::kVarChar) {
        Value field;
        if (TryProtoTextGetField((*current->row)[0].value.varchar_value,
                                 fields.front(), &field)) {
          Value current_value = std::move(field);
          for (size_t i = 1; i < fields.size(); ++i) {
            ASSIGN_OR_RETURN(
                Value, next_value,
                (TryResolveFieldPath(current_value,
                                     std::vector<std::string>{fields[i]})));
            current_value = std::move(next_value);
          }
          return current_value;
        }
      }
      // Some frontend paths preserve the entire dotted base in
      // ColumnName::name (for example `outer_table.a.repeated_field`) while
      // others split it between schema and name.  Match the actual column's
      // full path before treating the qualifier as a value-table alias.
      for (size_t column_index = 0;
           column_index < current->schema->ColumnCount(); ++column_index) {
        const ColumnName& candidate =
            current->schema->GetColumn(column_index).Name();
        std::vector<std::string> base_parts;
        if (!candidate.schema.empty()) {
          base_parts = SplitDottedName(candidate.schema);
        }
        for (std::string part : SplitDottedName(candidate.name)) {
          base_parts.push_back(std::move(part));
        }
        if (base_parts.empty() || segments.size() <= base_parts.size() ||
            !std::equal(base_parts.begin(), base_parts.end(), segments.begin(),
                        [](const std::string& left, const std::string& right) {
                          return IdentifierEquals(left, right);
                        })) {
          continue;
        }
        return TryResolveFieldPath(
            (*current->row)[column_index],
            std::vector<std::string>(
                segments.begin() + static_cast<ptrdiff_t>(base_parts.size()),
                segments.end()));
      }
      // Value-table aliases expose the fields of their sole encoded proto
      // column as if they were columns of the relation (p.int32_val1).
      // There is no physical column named int32_val1 to find, so bind the
      // qualifier to the only column carrying that relation identity.
      ASSIGN_OR_RETURN(
          int, base_column_idx,
          (FindColumnCached(
              *current->schema, ColumnName(segments.front(), segments[1]), true,
              (current->lookup_cache == nullptr ? active_lookup_cache
                                                : current->lookup_cache))));
      const bool explicit_base_column =
          segments.size() >= 2 && base_column_idx >= 0;
      if (!name.schema.empty() && !explicit_base_column) {
        std::vector<size_t> owned;
        for (size_t i = 0; i < current->schema->ColumnCount(); ++i) {
          if (IdentifierEquals(current->schema->GetColumn(i).Name().schema,
                               segments.front())) {
            owned.push_back(i);
          }
        }
        if (owned.size() == 1) {
          const ValueType col_type =
              current->schema->GetColumn(owned.front()).Type();
          const Value& col_val = (*current->row)[owned.front()];
          if (col_type == ValueType::kVarChar ||
              col_type == ValueType::kStruct ||
              (col_type == ValueType::kNull &&
               (col_val.IsNull() || col_val.type == ValueType::kVarChar ||
                col_val.type == ValueType::kStruct))) {
            return TryResolveFieldPath(col_val, fields);
          }
        }
      }
      // Split point k: segments[0..k] form the base column reference
      // (qualifier = segments[0..k-1], bare name = segments[k]) and
      // segments[k+1..] traverse encoded field values.  Longest prefix
      // first so explicit qualifiers win over bare-name matches.
      for (size_t split = segments.size(); split-- > 0;) {
        std::string qualifier;
        qualifier.reserve(split);
        for (size_t i = 0; i < split; ++i) {
          if (!qualifier.empty()) {
            qualifier += '.';
          }
          qualifier += segments[i];
        }
        const ColumnName base(qualifier, segments[split]);
        ASSIGN_OR_RETURN(int, offset,
                         (FindColumnCached(*current->schema, base, true,
                                           (current->lookup_cache == nullptr
                                                ? active_lookup_cache
                                                : current->lookup_cache))));

        if (offset >= 0) {
          const Value& base_value =
              (*current->row)[static_cast<size_t>(offset)];
          const ValueType col_type =
              current->schema->GetColumn(static_cast<size_t>(offset)).Type();
          const bool traversable_base =
              col_type == ValueType::kVarChar ||
              col_type == ValueType::kStruct ||
              (col_type == ValueType::kNull &&
               (base_value.IsNull() || base_value.type == ValueType::kVarChar ||
                base_value.type == ValueType::kStruct));
          // Only textual STRUCT/PROTO values carry traversable fields; a
          // scalar match here came from a qualifier/alias fallback, so keep
          // searching other scopes instead of failing the whole lookup.
          // NULL bases (empty/unset protos) resolve to NULL field values
          // rather than aborting the lookup.
          if (traversable_base || split + 1 == segments.size()) {
            return TryResolveFieldPath(
                base_value,
                std::vector<std::string>(
                    segments.begin() + static_cast<ptrdiff_t>(split + 1),
                    segments.end()));
          }
        }
      }
      // First segment may be an alias whose whole row is the base value.
      if (name.schema.empty()) {
        bool any_match = false;
        size_t matched_index = 0;
        for (size_t i = 0; i < current->schema->ColumnCount(); ++i) {
          if (IdentifierEquals(current->schema->GetColumn(i).Name().schema,
                               segments.front())) {
            any_match = true;
            matched_index = i;
            break;
          }
        }
        if (any_match) {
          if (current->schema->ColumnCount() == 1) {
            return TryResolveFieldPath((*current->row)[matched_index], fields);
          }
          return TryResolveFieldPath(
              RowAsStructValue(*current->row, *current->schema), fields);
        }
      }
    }
  }
  // A bare alias (`SELECT t FROM (...) t`, `COUNT(t)`) denotes the row of the
  // source aliased `t`; GoogleSQL treats such rows as structs.  Collect the
  // columns that carry the alias as qualifier and encode them as a struct.
  if (name.schema.empty() && name.name != "*" &&
      name.name.find('.') == std::string::npos) {
    for (const Scope* current = &scope; current != nullptr;
         current = current->outer) {
      if (current->row == nullptr || current->schema == nullptr) {
        continue;
      }
      // A grouped-emission OUTPUT scope is not a source: its bare names are
      // output columns, aliases and aggregates only, so the whole-row
      // fallback must not fabricate a STRUCT out of an unresolvable name
      // (a typo'd ORDER BY key used to "sort" by the output row itself).
      if (current->no_row_alias) {
        continue;
      }
      const Schema& schema = *current->schema;
      if (schema.ColumnCount() == 0) {
        continue;
      }
      std::vector<size_t> owned;
      owned.reserve(schema.ColumnCount());
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        if (IdentifierEquals(schema.GetColumn(i).Name().schema, name.name)) {
          owned.push_back(i);
        }
      }
      if (owned.empty()) {
        // Relational-path scans (INSERT ... SELECT and other routes outside
        // the QueryData rewriter) carry no per-column relation identity.
        // Only fall back to whole-row STRUCT resolution when no column carries
        // a relation qualifier AND the schema name itself matches `name.name`.
        // Otherwise an unresolved identifier (e.g. a column dropped by a
        // derived table projection) must fail lookup instead of returning the
        // entire row as a STRUCT.
        bool any_qualified = false;
        for (size_t i = 0; i < schema.ColumnCount(); ++i) {
          if (!schema.GetColumn(i).Name().schema.empty()) {
            any_qualified = true;
            break;
          }
        }
        if (any_qualified || schema.Name().empty() ||
            !IdentifierEquals(schema.Name(), name.name)) {
          continue;
        }
        bool names_a_column = false;
        for (size_t i = 0; i < schema.ColumnCount(); ++i) {
          if (IdentifierEquals(schema.GetColumn(i).Name().name, name.name)) {
            names_a_column = true;
            break;
          }
        }
        if (!names_a_column && schema.ColumnCount() == 1) {
          const Value& candidate = (*current->row)[0];
          if (!candidate.IsNull() && candidate.type == ValueType::kVarChar) {
            Value field;
            if (TryProtoTextGetField(candidate.value.varchar_value, name.name,
                                     &field)) {
              return field;
            }
            // A one-column PROTO/value table's alias denotes the value itself
            // when the single cell is a proto-text scalar. A plain VARCHAR
            // column must still resolve as a one-field row STRUCT: returning
            // the raw cell lets `alias` silently substitute for `alias.col`.
            if (LooksLikeProtoText(candidate.value.varchar_value)) {
              return candidate;
            }
          }
        }
        if (!names_a_column && schema.ColumnCount() > 0) {
          return RowAsStructValue(*current->row, schema);
        }
        continue;
      }
      if (owned.size() == 1 && schema.ColumnCount() == 1) {
        return (*current->row)[owned.front()];
      }
      Row aliased;
      aliased.values_.reserve(owned.size());
      for (size_t i : owned) {
        aliased.values_.push_back((*current->row)[i]);
      }
      Schema owned_schema("", [&] {
        std::vector<Column> columns;
        columns.reserve(owned.size());
        for (size_t i : owned) {
          columns.push_back(schema.GetColumn(i));
        }
        return columns;
      }());
      return RowAsStructValue(aliased, owned_schema);
    }
  }
  // Bare references may also address fields of STRUCT-typed columns:
  // `FROM UNNEST([STRUCT(1 AS y, 2.0 AS x)])` keeps one encoded struct
  // column per element, yet GoogleSQL exposes its fields without a
  // qualifier.  After every plain-column strategy failed, probe JSON-
  // encoded struct values for a matching top-level field (innermost scope
  // first; leftmost column wins within a scope).
  if (name.schema.empty() && name.name != "*" &&
      name.name.find('.') == std::string::npos) {
    for (const Scope* current = &scope; current != nullptr;
         current = current->outer) {
      if (current->row == nullptr || current->schema == nullptr) {
        continue;
      }
      for (size_t i = 0; i < current->schema->ColumnCount(); ++i) {
        const Value& candidate = (*current->row)[i];
        if (candidate.IsNull()) {
          continue;
        }
        if (candidate.type == ValueType::kStruct) {
          for (const auto& [key, val] : candidate.StructFields()) {
            if (IdentifierEquals(key, name.name)) {
              return val;
            }
          }
          continue;
        }
        if (candidate.type != ValueType::kVarChar) {
          continue;
        }
        const std::string_view text(candidate.value.varchar_value);
        if (text.size() < 2 || text.front() != '{') {
          continue;
        }
        Value field;
        ASSIGN_OR_RETURN(bool, found,
                         JsonExtractField(text, name.name, &field));
        if (found) {
          return field;
        }
      }
    }
  }
  // A value table stores a proto message in one physical VARCHAR column.
  // Its top-level fields are nevertheless visible as ordinary bare names.
  if (name.schema.empty() && name.name != "*") {
    for (const Scope* current = &scope; current != nullptr;
         current = current->outer) {
      if (current->row == nullptr || current->schema == nullptr ||
          current->schema->ColumnCount() != 1) {
        continue;
      }
      const Value& candidate = (*current->row)[0];
      if (!candidate.IsNull() && candidate.type == ValueType::kVarChar) {
        Value field;
        if (TryProtoTextGetField(candidate.value.varchar_value, name.name,
                                 &field)) {
          return field;
        }
      }
    }
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "column " + name.ToString() + " not found");
}

bool Like(std::string_view value, std::string_view pattern) {
  // Lean proofs: lean/TinylambOpt/LikeSegmentChain.lean (anchored_chain_iff),
  //   lean/TinylambOpt/LikeUnderscore.lean (raw_like_fast_sound),
  //   lean/TinylambOpt/LikeShiftAnd.lean (shiftAnd_iff)
  return EscapedLikeMatch(value, pattern);
}

StatusOr<Value> TryBinary(BinaryOperation operation, const Value& left,
                          const Value& right) {
  // Canonical evaluation rules live in the AST evaluator (TryEvaluateBinary,
  // binary_expression.cpp): forwarding keeps SQL three-valued logic for
  // AND/OR/XOR, int64 overflow guards and mixed-type promotion identical
  // across the bytecode, AST and scan-filter paths.
  StatusOr<Value> result = TryEvaluateBinary(operation, left, right);
  if (!result.HasValue()) {
    // Message texts pinned by executor tests for this path; the semantics
    // above are already canonical.
    const std::string what = ToString(result.GetStatus());
    if (what == "LIKE requires strings") {
      return StatusError(StatusCode::kInvalidArgument,
                         "LIKE requires string operands");
    }
    if (what.find("Cannot do ") != std::string::npos) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported binary operation");
    }
  }
  return result;
}

namespace {

std::string ArrayUpper(std::string text) {
  for (char& c : text) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return text;
}

StatusOr<Value> TryCoerceArrayElement(Value value, std::string_view sql_type) {
  if (value.IsNull()) {
    return value;
  }
  const std::string type = ArrayUpper(std::string(sql_type));
  if (type == "BOOL" || type == "BOOLEAN") {
    if (value.type == ValueType::kInt64) {
      const int64_t v = value.value.int_value;
      if (v == 0 || v == 1) {
        return value;
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY<BOOL> element must be 0 or 1");
    }
    if (value.type == ValueType::kDouble) {
      const double d = value.value.double_value;
      if (d == 0.0 || d == 1.0) {
        return Value(static_cast<int64_t>(d));
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "ARRAY<BOOL> element must be 0 or 1");
    }
  }
  if (type == "FLOAT" || type == "FLOAT32" || type == "FLOAT64" ||
      type == "DOUBLE") {
    if (value.type == ValueType::kInt64) {
      return Value(value.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(value.value.int_value))
                       : static_cast<double>(value.value.int_value));
    }
    if (value.type == ValueType::kNumeric) {
      return Value(value.AsNumeric().ToDouble());
    }
  }
  if (type == "NUMERIC" || type == "DECIMAL" || type == "BIGNUMERIC" ||
      type == "BIGDECIMAL") {
    if (value.type == ValueType::kInt64) {
      return Value::Numeric(
          value.IsUnsigned()
              ? Numeric128::FromUint64(
                    static_cast<uint64_t>(value.value.int_value), 0)
              : Numeric128::FromInt64(value.value.int_value, 0));
    }
  }
  if (type == "DATE" && value.type == ValueType::kVarChar) {
    return Value::TryDate(value.value.varchar_value);
  }
  if (type.starts_with("ARRAY<") && value.IsArray()) {
    const size_t close = type.rfind('>');
    if (close != std::string::npos && close > 6) {
      const std::string inner = type.substr(6, close - 6);
      auto canonical_sql_elem = [](std::string_view s) -> std::string {
        std::string u = ArrayUpper(std::string(s));
        if (u == "FLOAT64" || u == "FLOAT" || u == "FLOAT32" || u == "REAL") {
          return "DOUBLE";
        }
        if (u == "BIGINT" || u == "INT64" || u == "INT" || u == "INTEGER") {
          return "INT64";
        }
        if (u == "VARCHAR" || u == "TEXT" || u == "CHAR") {
          return "STRING";
        }
        return u;
      };
      const std::string actual_element_type =
          ArrayUpper(value.ArrayElementSqlType());
      if (!actual_element_type.empty() &&
          canonical_sql_elem(actual_element_type) !=
              canonical_sql_elem(inner)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "array element type does not match the declared element type");
      }
      std::vector<Value> coerced_elements;
      coerced_elements.reserve(value.ArrayElements().size());
      for (const Value& elem : value.ArrayElements()) {
        ASSIGN_OR_RETURN(Value, coerced, TryCoerceArrayElement(elem, inner));
        coerced_elements.push_back(std::move(coerced));
      }
      return Value::Array(std::move(coerced_elements), inner);
    }
  }
  const std::string bare = type.substr(0, type.find('('));
  std::optional<ValueType> expected;
  if (bare == "INT64" || bare == "INT32" || bare == "INT" ||
      bare == "INTEGER" || bare == "INT16" || bare == "SMALLINT" ||
      bare == "INT8" || bare == "TINYINT" || bare == "BIGINT" ||
      bare == "BOOL" || bare == "BOOLEAN" || bare == "UINT64" ||
      bare == "UINT32" || bare == "UINT16" || bare == "UINT8") {
    expected = ValueType::kInt64;
  } else if (bare == "FLOAT64" || bare == "FLOAT" || bare == "FLOAT32" ||
             bare == "DOUBLE" || bare == "REAL") {
    expected = ValueType::kDouble;
  } else if (bare == "NUMERIC" || bare == "DECIMAL" || bare == "BIGNUMERIC" ||
             bare == "BIGDECIMAL") {
    expected = ValueType::kNumeric;
  } else if (bare == "BYTES") {
    expected = ValueType::kBytes;
  } else if (bare == "STRING" || bare == "VARCHAR" || bare == "TEXT" ||
             bare == "CHAR" || bare == "JSON" || bare == "TIMESTAMP" ||
             bare == "TIME" || bare == "DATETIME" || bare == "INTERVAL" ||
             bare == "PROTO") {
    expected = ValueType::kVarChar;
  } else if (type == "STRUCT" || type.starts_with("STRUCT<")) {
    expected = ValueType::kStruct;
  } else if (bare == "DATE") {
    expected = ValueType::kDate;
  } else if (bare.starts_with("ARRAY<")) {
    expected = ValueType::kArray;
  }
  if (expected.has_value() && value.type != *expected) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  if (bare == "INTERVAL" && !value.IsInterval()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  if ((bare == "STRING" || bare == "VARCHAR" || bare == "TEXT" ||
       bare == "CHAR") &&
      value.IsInterval()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "array element type does not match the declared element type");
  }
  return value;
}

std::optional<std::string> InferArrayValueSqlType(const Value& v,
                                                  size_t depth = 0) {
  if (v.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return std::nullopt;
  }
  switch (v.type) {
    case ValueType::kVarChar:
      if (v.IsInterval()) {
        return std::string("INTERVAL");
      }
      if (v.IsJson()) {
        return std::string("JSON");
      }
      return std::string("STRING");
    case ValueType::kBytes:
      return std::string("BYTES");
    case ValueType::kInt64:
      if (v.IsUnsigned()) {
        return std::string("UINT64");
      }
      if (v.Collation() == 4) {
        return std::string("BOOL");
      }
      return std::string("INT64");
    case ValueType::kNumeric:
      return std::string("NUMERIC");
    case ValueType::kDouble:
      return std::string("DOUBLE");
    case ValueType::kDate:
      return std::string("DATE");
    case ValueType::kArray:
      return "ARRAY<" + v.ArrayElementSqlType() + ">";
    case ValueType::kStruct: {
      const auto& fields = v.StructFields();
      std::string out = "STRUCT<";
      for (size_t i = 0; i < fields.size(); ++i) {
        auto ft = InferArrayValueSqlType(fields[i].second, depth + 1);
        if (!ft.has_value()) {
          return std::nullopt;
        }
        if (i != 0U) {
          out += ", ";
        }
        out += *ft;
      }
      out.push_back('>');
      return out;
    }
    case ValueType::kNull:
      return std::nullopt;
  }
  return std::nullopt;
}

StatusOr<Value> Aggregate(const AggregateExpression& aggregate,
                          const AggregateResultMap& aggregates) {
  const auto result = aggregates.find(&aggregate);
  if (result == aggregates.end()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate was not prepared");
  }
  return result->second;
}

}  // namespace

// Recursive descent over the expression tree is the intended evaluation
// strategy.
Status ValidateExpressionColumnsInScope(const Expression& expression,
                                        const Schema& schema,
                                        const Scope* outer) {
  if (!expression) {
    return Status::kSuccess;
  }
  if (outer != nullptr && outer->row == nullptr) {
    return Status::kSuccess;
  }
  const Row dummy_row(std::vector<Value>(schema.ColumnCount()));
  const Scope dummy_scope{.row = &dummy_row, .schema = &schema, .outer = outer};
  for (const ColumnName& name : expression->TouchedColumns()) {
    if (name.name == "*" && name.schema.empty()) {
      continue;
    }
    StatusOr<Value> lookup = TryLookup(name, dummy_scope);
    if (lookup.HasValue()) {
      continue;
    }
    // Date-part units of DATE_TRUNC/EXTRACT are turned into string literals by
    // TryEvaluateFunction before evaluation, so no name needs a special pass
    // here; an unresolved column is an error, exactly as in the AST evaluator.
    return lookup.GetStatus();
  }
  return Status::kSuccess;
}

// Rewrites can deepen expression trees past the parser bound; Bytecode/JIT
// reject overly deep trees, so the AST fallback must too.
constexpr size_t kMaxEvalDepth = 512;
thread_local size_t tls_eval_depth = 0;
struct EvalDepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  EvalDepthGuard() { ++tls_eval_depth; }
  ~EvalDepthGuard() { --tls_eval_depth; }
};

StatusOr<Value> TryEvaluate(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  if (tls_eval_depth >= kMaxEvalDepth) {
    return Status::kInvalidArgument;
  }
  EvalDepthGuard depth_guard;
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& name = expression->AsColumnValue().GetColumnName();
      if (name.name == "*" && name.schema.empty()) {
        return Value(1);
      }
      return TryLookup(name, scope);
    }
    case TypeTag::kConstantValue:
      return expression->AsConstantValue().GetValue();
    case TypeTag::kBinaryExp: {
      const auto& value = expression->AsBinaryExpression();
      // Canonical short-circuit dispatch (BinaryExpression::Evaluate): only a
      // non-NULL left operand that already decides the result skips the right
      // child; NULL falls through to the three-valued TryBinary() rules.
      if (value.Op() == BinaryOperation::kAnd ||
          value.Op() == BinaryOperation::kOr) {
        ASSIGN_OR_RETURN(
            Value, left,
            (TryEvaluate(value.Left(), scope, aggregates, context, ctes)));
        if (!left.IsNull() &&
            (left.type != ValueType::kInt64 || left.IsUnsigned() ||
             left.value.int_value < 0 || left.value.int_value > 1)) {
          return StatusError(StatusCode::kInvalidArgument,
                             value.Op() == BinaryOperation::kAnd
                                 ? "AND requires BOOL operands"
                                 : "OR requires BOOL operands");
        }
        if (!left.IsNull() &&
            left.Truthy() != (value.Op() == BinaryOperation::kAnd)) {
          return Value(value.Op() == BinaryOperation::kOr);
        }
        ASSIGN_OR_RETURN(
            Value, rhs,
            (TryEvaluate(value.Right(), scope, aggregates, context, ctes)));
        return TryBinary(value.Op(), left, rhs);
      }
      ASSIGN_OR_RETURN(
          Value, lhs,
          (TryEvaluate(value.Left(), scope, aggregates, context, ctes)));
      ASSIGN_OR_RETURN(
          Value, rhs,
          (TryEvaluate(value.Right(), scope, aggregates, context, ctes)));
      return TryBinary(value.Op(), lhs, rhs);
    }
    case TypeTag::kUnaryExp: {
      const auto& value = expression->AsUnaryExpression();
      // Canonical semantics via the AST evaluator: NOT NULL is NULL (three-
      // valued), IS [NOT] NULL never propagates NULL, minus guards overflow.
      ASSIGN_OR_RETURN(
          Value, child,
          (TryEvaluate(value.Child(), scope, aggregates, context, ctes)));
      return TryEvaluateUnary(value.Op(), child);
    }
    case TypeTag::kAggregateExp: {
      // Subqueries nested inside grouped queries have no explicit aggregate
      // map of their own; they inherit the enclosing group's values through
      // the scope chain so correlated references (UNNEST(agg_alias), ...)
      // resolve.
      const AggregateResultMap* resolved = aggregates;
      if (resolved == nullptr) {
        for (const Scope* s = &scope; s != nullptr && resolved == nullptr;
             s = s->outer) {
          resolved = s->aggregates;
        }
      }
      if (resolved == nullptr) {
        return StatusError(StatusCode::kInvalidArgument,
                           "aggregate outside grouping");
      }
      return Aggregate(expression->AsAggregateExpression(), *resolved);
    }
    case TypeTag::kCaseExp: {
      const auto& value = expression->AsCaseExpression();
      auto coerce_case = [&](StatusOr<Value> result) -> StatusOr<Value> {
        if (!result.HasValue()) {
          return result;
        }
        Value out = result.MoveValue();
        if (out.IsNull() || (out.type != ValueType::kInt64 &&
                             out.type != ValueType::kNumeric)) {
          return out;
        }
        try {
          static const Schema kEmptySchema;
          const Schema& inner =
              scope.schema != nullptr ? *scope.schema : kEmptySchema;
          const Scope* first_outer = scope.outer;
          while (first_outer != nullptr && first_outer->schema == nullptr) {
            first_outer = first_outer->outer;
          }
          Type case_type(TypeTag::kInvalid);
          if (first_outer == nullptr) {
            case_type = value.ResultType(inner);
          } else {
            const Scope* second_outer = first_outer->outer;
            while (second_outer != nullptr && second_outer->schema == nullptr) {
              second_outer = second_outer->outer;
            }
            if (second_outer == nullptr) {
              case_type = value.ResultType(inner, *first_outer->schema);
            } else {
              std::vector<Column> outer_cols;
              for (const Scope* cur = first_outer; cur != nullptr;
                   cur = cur->outer) {
                if (cur->schema == nullptr) {
                  continue;
                }
                for (size_t i = 0; i < cur->schema->ColumnCount(); ++i) {
                  outer_cols.push_back(cur->schema->GetColumn(i));
                }
              }
              const Schema combined_outer("", std::move(outer_cols));
              case_type = value.ResultType(inner, combined_outer);
            }
          }
          if (case_type.GetType() == TypeTag::kDouble) {
            if (out.type == ValueType::kInt64) {
              const double converted =
                  out.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                         out.value.int_value))
                                   : static_cast<double>(out.value.int_value);
              return Value(converted);
            }
            if (out.type == ValueType::kNumeric) {
              return Value(out.AsNumeric().ToDouble());
            }
          } else if (case_type.GetType() == TypeTag::kNumeric &&
                     out.type == ValueType::kInt64) {
            return Value::Numeric(
                out.IsUnsigned()
                    ? Numeric128::FromUint64(
                          static_cast<uint64_t>(out.value.int_value), 0)
                    : Numeric128::FromInt64(out.value.int_value, 0));
          }
        } catch (const std::exception& e) {
          // Subquery/aggregate branches may not resolve statically; keep the
          // uncoerced branch value.
          (void)e;
        }
        return out;
      };
      for (const auto& [condition, result] : value.when_clauses_) {
        ASSIGN_OR_RETURN(
            Value, when_value,
            (TryEvaluate(condition, scope, aggregates, context, ctes)));
        if (Truthy(when_value)) {
          return coerce_case(
              TryEvaluate(result, scope, aggregates, context, ctes));
        }
      }
      return value.else_clause_
                 ? coerce_case(TryEvaluate(value.else_clause_, scope,
                                           aggregates, context, ctes))
                 : Value();
    }
    case TypeTag::kInExp: {
      const auto& value = expression->AsInExpression();
      // Canonical three-valued membership (InExpression::Evaluate): a match
      // decides TRUE; otherwise any NULL (test value or list item) yields
      // UNKNOWN instead of FALSE.
      ASSIGN_OR_RETURN(
          Value, test,
          (TryEvaluate(value.child_, scope, aggregates, context, ctes)));
      if (std::optional<Value> fast = value.TryFastProbe(test);
          fast.has_value()) {
        return std::move(*fast);
      }

      bool found = false;
      bool saw_null = !value.list_.empty() && test.IsNull();
      for (const Expression& item : value.list_) {
        ASSIGN_OR_RETURN(Value, candidate,
                         (TryEvaluate(item, scope, aggregates, context, ctes)));

        if (HaveConflictingCollations(test, candidate)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Collation conflict between the IN operands");
        }
        saw_null = saw_null || candidate.IsNull();
        if (!found && !test.IsNull() && !candidate.IsNull()) {
          // The AST reference (InExpression::TryMembership -> TryMatches)
          // PROPAGATES a failed comparison (e.g. STRING vs INT64); swallowing
          // it here diverged from the ground truth (fuzz-found: `"" IN
          // (col_i, col_i)` threw in the AST but evaluated to FALSE here).
          ASSIGN_OR_RETURN(
              Value, eq,
              (TryBinary(BinaryOperation::kEquals, test, candidate)));
          if (eq.IsNull()) {
            saw_null = true;
          } else if (eq.Truthy()) {
            found = true;
          }
        }
        if (found) {
          // A match decides TRUE; remaining items cannot change the result
          // and a throwing item (e.g. a type-mismatched comparison) must not
          // fail an already-decided predicate (mirrors the subquery IN path).
          break;
        }
      }
      if (found) {
        return Value(true);
      }
      return saw_null ? Value() : Value(false);
    }
    case TypeTag::kFunctionCallExp:
      return TryEvaluateFunction(expression->AsFunctionCallExpression(), scope,
                                 aggregates, context, ctes);
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      const std::string& declared_type = array.ElementSqlType();
      std::vector<Value> elements;
      elements.reserve(array.Elements().size());
      std::string inferred_type = declared_type;
      const bool refine_bare_struct =
          declared_type.empty() || ArrayUpper(declared_type) == "STRUCT";
      for (const Expression& element : array.Elements()) {
        if (element == nullptr) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ARRAY element expression is null");
        }
        ASSIGN_OR_RETURN(
            Value, v, (TryEvaluate(element, scope, aggregates, context, ctes)));
        if (declared_type.empty() && !v.IsNull()) {
          if (v.type == ValueType::kVarChar) {
            if (inferred_type.empty()) {
              inferred_type = v.IsInterval() ? "INTERVAL" : "STRING";
            }
          } else if (v.type == ValueType::kBytes) {
            if (inferred_type.empty()) {
              inferred_type = "BYTES";
            }
          } else if (v.type == ValueType::kInt64) {
            if (inferred_type.empty()) {
              inferred_type = v.IsUnsigned() ? "UINT64" : "INT64";
            } else if (inferred_type == "INT64" && v.IsUnsigned()) {
              inferred_type = "UINT64";
            }
          } else if (v.type == ValueType::kNumeric) {
            if (inferred_type.empty() || inferred_type == "INT64" ||
                inferred_type == "UINT64") {
              inferred_type = "NUMERIC";
            }
          } else if (v.type == ValueType::kDouble) {
            if (inferred_type.empty() || inferred_type == "INT64" ||
                inferred_type == "UINT64" || inferred_type == "NUMERIC") {
              inferred_type = "DOUBLE";
            }
          } else if (v.type == ValueType::kDate) {
            if (inferred_type.empty()) {
              inferred_type = "DATE";
            }
          } else if (v.IsArray()) {
            if (inferred_type.empty()) {
              inferred_type = "ARRAY<" + v.ArrayElementSqlType() + ">";
            }
          } else if (v.type == ValueType::kStruct) {
            if (inferred_type.empty()) {
              auto refined = InferArrayValueSqlType(v);
              inferred_type = refined.value_or("STRUCT");
            }
          }
        } else if (refine_bare_struct &&
                   ArrayUpper(inferred_type) == "STRUCT" &&
                   v.type == ValueType::kStruct) {
          if (auto refined = InferArrayValueSqlType(v); refined.has_value()) {
            inferred_type = std::move(*refined);
          }
        }
        elements.push_back(std::move(v));
      }
      if (inferred_type.empty()) {
        inferred_type = "INT64";
      }
      for (auto& val : elements) {
        ASSIGN_OR_RETURN(Value, coerced,
                         TryCoerceArrayElement(std::move(val), inferred_type));
        val = std::move(coerced);
      }
      return Value::Array(std::move(elements), inferred_type);
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      ASSIGN_OR_RETURN(
          Value, val,
          (TryEvaluate(cast.Child(), scope, aggregates, context, ctes)));

      return CastExpressionExp(ConstantValueExp(val), cast.TargetTypeName(),
                               cast.ReturnNullOnError())
          ->TryEvaluate(Row(), Schema());
    }

    case TypeTag::kQueryExp: {
      const auto& value = expression->AsQueryExpression();
      // The runtime caches below key on the subquery statement's address;
      // retaining the owning shared_ptr keeps that address unique for as
      // long as the entry can be probed (statements otherwise die with
      // their prepared executor and the allocator would recycle them).
      if (context.execution_runtime() != nullptr) {
        auto& retained = context.execution_runtime()->retained_statements;
        // Evaluated once per outer row, a statement repeats in runs; scan in
        // reverse so repeats hit immediately while still deduplicating across
        // the whole list (avoiding unbounded growth when > 8 subqueries
        // rotate).
        bool already_retained = false;
        for (size_t k = retained.size(); k > 0; --k) {
          if (retained[k - 1] == value.Query()) {
            already_retained = true;
            break;
          }
        }
        if (!already_retained) {
          retained.push_back(value.Query());
        }
      }
      // Scalar uncorrelated subqueries re-enter this evaluator once per
      // outer row (TPC-H Q22: 61128 probes of two AVG subqueries); the
      // projected value is invariant across those probes, so a node-keyed
      // memo answers repeats with one map hit. Same liveness contract as
      // the membership cache: retained_statements pins the node address.
      if (ctes.empty() && context.execution_runtime() != nullptr &&
          !value.Exists() && value.Test() == nullptr && !value.ArrayResult()) {
        auto& scalar_memo =
            context.execution_runtime()->uncorrelated_scalar_by_node;
        if (const auto memo_hit = scalar_memo.find(expression.get());
            memo_hit != scalar_memo.end()) {
          // A memo hit served the evaluation from a cached result; keep the
          // uncorrelated_cache_hits telemetry (and the EXPLAIN line derived
          // from it) meaningful.
          ++context.execution_runtime()->uncorrelated_cache_hits;
          return memo_hit->second;
        }
      }
      // Subqueries carrying their own WITH clauses must run through
      // ExecuteQuery, which materializes the local CTEs first.
      const bool has_own_ctes = !value.Query()->WithQueries().empty();
      const bool want_scalar_only =
          !value.Exists() && !value.Test() && !value.ArrayResult();
      auto quantified_range_op = [](BinaryOperation op) {
        return op == BinaryOperation::kLessThan ||
               op == BinaryOperation::kLessThanEquals ||
               op == BinaryOperation::kGreaterThan ||
               op == BinaryOperation::kGreaterThanEquals;
      };
      const char* qrs_disable = ::tinylamb::platform::GetEnv(
          "TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY");
      const bool want_quantified_range =
          !has_own_ctes && !value.Exists() && value.Test() &&
          !value.ArrayResult() && !value.Negated() &&
          (value.Mode() == QuantifierMode::kAny ||
           value.Mode() == QuantifierMode::kAll) &&
          quantified_range_op(value.Op()) &&
          (qrs_disable == nullptr || qrs_disable[0] == '\0' ||
           qrs_disable[0] == '0');
      std::optional<Value> pre_evaluated_test;
      std::optional<QuantifiedProbeSpec> quantified_spec;
      if (want_quantified_range) {
        ASSIGN_OR_RETURN(
            Value, test_val,
            (TryEvaluate(value.Test(), scope, aggregates, context, ctes)));
        pre_evaluated_test = std::move(test_val);
        quantified_spec = QuantifiedProbeSpec{
            .op = value.Op(),
            .mode = value.Mode(),
            .test_value = *pre_evaluated_test,
        };
      }
      std::optional<bool> exists_answer;
      std::optional<Value> scalar_answer;
      std::optional<Value> quantified_answer;
      Status scalar_error = Status::kSuccess;
      std::optional<Relation> indexed =
          has_own_ctes
              ? std::nullopt
              : ExecuteCorrelatedSingleSource(
                    context, *value.Query(), scope, ctes, value.Exists(),
                    &exists_answer, want_scalar_only ? &scalar_answer : nullptr,
                    want_scalar_only ? &scalar_error : nullptr,
                    quantified_spec ? &*quantified_spec : nullptr,
                    quantified_spec ? &quantified_answer : nullptr);
      RETURN_IF_FAIL(scalar_error);
      if (exists_answer) {
        return Value(value.Negated() ? !*exists_answer : *exists_answer);
      }
      if (scalar_answer.has_value()) {
        return std::move(*scalar_answer);
      }
      if (quantified_answer.has_value()) {
        return std::move(*quantified_answer);
      }
      std::optional<Relation> executed;
      const Relation* relation = indexed ? &*indexed : nullptr;
      bool uncorrelated = false;
      RelationPtr correlated_apply_result;
      std::string correlated_apply_key;
      if (relation == nullptr && !has_own_ctes) {
        relation = ExecuteCachedUncorrelated(context, *value.Query(), ctes,
                                             value.Exists());
        uncorrelated = relation != nullptr;
      }
      if (relation == nullptr) {
        const bool apply_cacheable =
            ctes.empty() && scope.row != nullptr &&
            context.execution_runtime() != nullptr &&
            !StatementContainsVolatileFunctionCached(
                context.execution_runtime(), *value.Query());
        if (apply_cacheable) {
          ASSIGN_OR_RETURN(std::string, apply_cache_key,
                           (CorrelatedApplyCacheKey(*value.Query(), &scope,
                                                    ctes, value.Exists())));
          correlated_apply_key = std::move(apply_cache_key);
          const auto cached_apply =
              context.execution_runtime()->correlated_apply_results.find(
                  correlated_apply_key);
          if (cached_apply !=
              context.execution_runtime()->correlated_apply_results.end()) {
            correlated_apply_result = cached_apply->second;
            relation = correlated_apply_result.get();
            ++context.execution_runtime()->correlated_result_cache_hits;
          }
        }
      }
      if (relation == nullptr) {
        // The generic path also gets the EXISTS-only normalization used by
        // the indexed and uncorrelated fast paths. ORDER BY cannot affect an
        // EXISTS boolean; cap only when LIMIT 0 is not authoritative.
        std::shared_ptr<SelectStatement> exists_query;
        const SelectStatement* execution_query = value.Query().get();
        if (value.Exists()) {
          const bool needs_cap =
              !value.Query()->HasLimit() || value.Query()->Limit() > 1;
          if (needs_cap || !value.Query()->OrderBy().empty()) {
            exists_query = std::make_shared<SelectStatement>(*value.Query());
            exists_query->SetOrderBy({});
            if (needs_cap) {
              exists_query->SetLimit(1);
            }
            execution_query = exists_query.get();
          }
        }
        StatusOr<Relation> executed_query =
            ExecuteQuery(context, *execution_query, &scope, ctes);
        if (!executed_query.HasValue()) {
          return executed_query.GetStatus();
        }
        executed = executed_query.MoveValue();
        relation = &*executed;
        if (!correlated_apply_key.empty()) {
          correlated_apply_result =
              std::make_shared<Relation>(std::move(*executed));
          context.execution_runtime()->correlated_apply_results.emplace(
              correlated_apply_key, correlated_apply_result);
          relation = correlated_apply_result.get();
        }
      }
      // ForEachRow is const; no need to strip const here (the previous
      // const_cast disguised the hidden FinishSpill mutation instead of
      // serving any mutable call).
      const Relation& row_source = *relation;
      bool as_struct = value.Query()->AsStruct();
      if (!as_struct && value.Test() && value.Mode() == QuantifierMode::kIn &&
          relation->schema.ColumnCount() != 1) {
        // `(a, b) IN (SELECT x, y ...)` probes with an anonymous row value
        // (struct JSON) against each result row taken positionally.  A
        // scalar probe (including a decoded ARRAY) against a multi-column
        // result stays rejected: GoogleSQL requires the single output
        // column there.
        ASSIGN_OR_RETURN(
            Value, probe,
            TryEvaluate(value.Test(), scope, aggregates, context, ctes));
        if (IsStructValue(probe)) {
          // Positional fN keys line both sides up under the field-count
          // check in ThreeValuedEqualsImpl; declared names would hide a
          // width mismatch behind string inequality.
          as_struct = true;
        } else {
          return StatusError(
              StatusCode::kInvalidArgument,
              "Subquery of type IN must have only one output column");
        }
      }
      // Declared select-list names feed struct field keys; without them
      // SELECT AS STRUCT rows would carry positional fN keys.
      const Schema& subquery_schema = relation->schema;
      if (value.Exists()) {
        const bool exists = relation->TotalRows() > 0;
        return Value(value.Negated() ? !exists : exists);
      }
      if (value.Test()) {
        Value test;
        if (pre_evaluated_test.has_value()) {
          test = std::move(*pre_evaluated_test);
        } else {
          ASSIGN_OR_RETURN(
              Value, evaluated_test,
              (TryEvaluate(value.Test(), scope, aggregates, context, ctes)));
          test = std::move(evaluated_test);
        }

        if (value.Mode() != QuantifierMode::kIn) {
          std::vector<Value> candidates;
          candidates.reserve(relation->TotalRows());
          RETURN_IF_FAIL(row_source.ForEachRow([&](const Row& row) {
            candidates.push_back(
                ProjectSubqueryRow(row, as_struct, &subquery_schema));
          }));
          return TryEvaluateQuantifiedComparison(value.Op(), value.Mode(), test,
                                                 candidates);
        }
        // Canonical three-valued IN membership: a match decides TRUE, any
        // NULL (test value or row value) turns a miss into UNKNOWN.
        auto collation_conflict = [&](const Value& projected) {
          return HaveConflictingCollations(test, projected);
        };
        bool found = false;
        bool saw_null = test.IsNull();
        // True when the membership hash produced a final verdict (hit, or
        // miss with the build-time NULL flag); blocks the per-miss rescan.
        bool hash_decided = false;
        const bool structural_members =
            IsStructValue(test) || test.type == ValueType::kArray;
        // Hash membership is exact only when the probe sits in the build's
        // comparison domain (same type tag, same unsigned tag); a mixed
        // domain must take the rescan path where `=` promotion decides.
        auto same_domain = [](const Value& probe, const Value& stored) {
          return probe.type == stored.type &&
                 probe.IsUnsigned() == stored.IsUnsigned() &&
                 probe.Collation() == stored.Collation();
        };
        auto struct_domain_compatible = [](const Value& a, const Value& b) {
          if (a.type != b.type) {
            return false;
          }
          if (a.type != ValueType::kStruct) {
            return true;
          }
          const auto& af = a.StructFields();
          const auto& bf = b.StructFields();
          if (af.size() != bf.size()) {
            return false;
          }
          for (size_t i = 0; i < af.size(); ++i) {
            if (!af[i].second.IsNull() && !bf[i].second.IsNull() &&
                af[i].second.type != bf[i].second.type) {
              return false;
            }
          }
          return true;
        };
        auto try_extract_struct_key = [](const Value& v, std::string* key_out,
                                         bool* has_null_field) -> bool {
          if (v.IsNull() || v.IsCaseInsensitive() || v.Collation() != 0) {
            return false;
          }
          if (v.type == ValueType::kStruct) {
            const auto& fields = v.StructFields();
            if (fields.empty()) {
              return false;
            }
            *has_null_field = false;
            if (key_out != nullptr) {
              key_out->clear();
              key_out->push_back('S');
              key_out->append(std::to_string(fields.size()));
              key_out->push_back(':');
            }
            for (const auto& [_, field] : fields) {
              if (field.IsCaseInsensitive() || field.Collation() != 0) {
                return false;
              }
              switch (field.type) {
                case ValueType::kNull:
                  *has_null_field = true;
                  if (key_out != nullptr) {
                    key_out->append("N;");
                  }
                  break;
                case ValueType::kInt64:
                  if (field.IsUnsigned()) {
                    return false;
                  }
                  if (key_out != nullptr) {
                    key_out->push_back('I');
                    key_out->append(std::to_string(field.value.int_value));
                    key_out->push_back(';');
                  }
                  break;
                case ValueType::kDate:
                  if (key_out != nullptr) {
                    key_out->push_back('D');
                    key_out->append(std::to_string(field.value.int_value));
                    key_out->push_back(';');
                  }
                  break;
                case ValueType::kVarChar:
                  if (field.IsInterval() || LooksLikeStructJson(field)) {
                    return false;
                  }
                  if (key_out != nullptr) {
                    key_out->push_back('V');
                    key_out->append(
                        std::to_string(field.value.varchar_value.size()));
                    key_out->push_back('#');
                    key_out->append(field.value.varchar_value);
                    key_out->push_back(';');
                  }
                  break;
                case ValueType::kBytes:
                  if (key_out != nullptr) {
                    key_out->push_back('B');
                    key_out->append(
                        std::to_string(field.value.varchar_value.size()));
                    key_out->push_back('#');
                    key_out->append(field.value.varchar_value);
                    key_out->push_back(';');
                  }
                  break;
                default:
                  return false;
              }
            }
            return true;
          }
          if (!LooksLikeStructJson(v)) {
            return false;
          }
          std::vector<std::string_view> fields;
          if (!JsonObjectFieldTexts(v.value.varchar_value, &fields) ||
              fields.empty()) {
            return false;
          }
          *has_null_field = false;
          if (key_out != nullptr) {
            key_out->clear();
            key_out->append(std::to_string(fields.size()));
            key_out->push_back(':');
          }
          for (std::string_view raw : fields) {
            size_t b = 0;
            size_t e = raw.size();
            while (b < e && std::isspace(static_cast<unsigned char>(raw[b]))) {
              ++b;
            }
            while (e > b &&
                   std::isspace(static_cast<unsigned char>(raw[e - 1]))) {
              --e;
            }
            const std::string_view f = raw.substr(b, e - b);
            if (f.empty()) {
              return false;
            }
            if (f == "null") {
              *has_null_field = true;
            } else if (f.size() >= 2 && f.front() == '"' && f.back() == '"') {
              const std::string_view inner = f.substr(1, f.size() - 2);
              if (f == "\"null\"" || (!inner.empty() && inner.front() == '{' &&
                                      inner.back() == '}')) {
                return false;
              }
            } else {
              // Accept only canonical decimal integers within exact double
              // precision (<= 15 digits, i.e. < 10^15 < 2^53) so raw text
              // equality is guaranteed identical to CompareEncodedField's
              // std::stod comparison.
              size_t pos = 0;
              if (f[pos] == '-') {
                ++pos;
              }
              if (pos >= f.size() || (f.size() - pos) > 15) {
                return false;
              }
              if (f[pos] == '0' && (pos + 1 < f.size() || f[0] == '-')) {
                return false;
              }
              for (size_t i = pos; i < f.size(); ++i) {
                if (!std::isdigit(static_cast<unsigned char>(f[i]))) {
                  return false;
                }
              }
            }
            if (key_out != nullptr) {
              key_out->append(std::to_string(f.size()));
              key_out->push_back('#');
              key_out->append(f);
            }
          }
          return true;
        };
        if (relation->TotalRows() == 0) {
          // An empty candidate set is decisive: `x IN ()` is FALSE and
          // `x NOT IN ()` is TRUE even when x itself is NULL (no comparison
          // exists that could turn UNKNOWN).
          saw_null = false;
          found = false;
        } else if (uncorrelated && context.execution_runtime() != nullptr &&
                   structural_members && IsStructValue(test)) {
          const void* membership_node = expression.get();
          auto [cached, inserted] =
              context.execution_runtime()
                  ->uncorrelated_membership_by_node.try_emplace(
                      membership_node);
          if (inserted || !cached->second.struct_built ||
              cached->second.source_relation != relation) {
            cached->second.source_relation = relation;
            cached->second.struct_built = true;
            cached->second.struct_hash_eligible = true;
            cached->second.struct_exact_keys.clear();
            cached->second.struct_exact_rows.clear();
            cached->second.struct_null_rows.clear();
            cached->second.struct_null_probe_cache.clear();
            std::unordered_set<std::string> seen_null_keys;
            std::string row_key;
            const Status iterated = row_source.ForEachRow([&](const Row& row) {
              if (!cached->second.struct_hash_eligible || row.values_.empty()) {
                return;
              }
              const Value projected =
                  ProjectSubqueryRow(row, as_struct, &subquery_schema);
              bool row_has_null = false;
              if (!try_extract_struct_key(projected, &row_key, &row_has_null)) {
                cached->second.struct_hash_eligible = false;
                return;
              }
              const Value* sample =
                  !cached->second.struct_exact_rows.empty()
                      ? &cached->second.struct_exact_rows.front()
                      : (!cached->second.struct_null_rows.empty()
                             ? &cached->second.struct_null_rows.front()
                             : nullptr);
              if (sample != nullptr &&
                  !struct_domain_compatible(projected, *sample)) {
                cached->second.struct_hash_eligible = false;
                return;
              }
              if (row_has_null) {
                if (seen_null_keys.insert(row_key).second) {
                  cached->second.struct_null_rows.push_back(projected);
                }
              } else {
                if (cached->second.struct_exact_keys.insert(row_key).second) {
                  cached->second.struct_exact_rows.push_back(projected);
                }
              }
            });
            if (iterated != Status::kSuccess) {
              context.execution_runtime()
                  ->uncorrelated_membership_by_node.erase(cached);
              return iterated;
            }
            if (!cached->second.struct_hash_eligible) {
              cached->second.struct_exact_keys.clear();
              cached->second.struct_exact_rows.clear();
              cached->second.struct_null_rows.clear();
            } else {
              ++context.execution_runtime()->uncorrelated_hash_builds;
            }
          }
          std::string probe_key;
          bool probe_has_null = false;
          const bool probe_domain_ok =
              (cached->second.struct_exact_rows.empty() ||
               struct_domain_compatible(
                   test, cached->second.struct_exact_rows.front())) &&
              (cached->second.struct_null_rows.empty() ||
               struct_domain_compatible(
                   test, cached->second.struct_null_rows.front()));
          if (cached->second.struct_hash_eligible && probe_domain_ok &&
              try_extract_struct_key(test, &probe_key, &probe_has_null)) {
            ++context.execution_runtime()->uncorrelated_hash_probes;
            if (!probe_has_null) {
              if (cached->second.struct_exact_keys.contains(probe_key)) {
                found = true;
                hash_decided = true;
              } else {
                for (const Value& null_row : cached->second.struct_null_rows) {
                  const auto compared = ThreeValuedEqualsImpl(test, null_row);
                  if (!compared.HasValue()) {
                    return compared.GetStatus();
                  }
                  if (compared.Value() < 0) {
                    saw_null = true;
                    break;
                  }
                }
                hash_decided = true;
              }
            } else {
              // A probe tuple carrying at least one NULL field can never match
              // TRUE, only UNKNOWN or FALSE. Resolve once per distinct probe
              // key against the deduplicated build tuples and memoize.
              const auto cache_it =
                  cached->second.struct_null_probe_cache.find(probe_key);
              if (cache_it != cached->second.struct_null_probe_cache.end()) {
                saw_null = cache_it->second;
                hash_decided = true;
              } else {
                bool unknown_hit = false;
                auto check_rows =
                    [&](const std::vector<Value>& candidates) -> Status {
                  for (const Value& candidate : candidates) {
                    const auto compared =
                        ThreeValuedEqualsImpl(test, candidate);
                    if (!compared.HasValue()) {
                      return compared.GetStatus();
                    }
                    if (compared.Value() < 0) {
                      unknown_hit = true;
                      break;
                    }
                  }
                  return Status::kSuccess;
                };
                RETURN_IF_FAIL(check_rows(cached->second.struct_null_rows));
                if (!unknown_hit) {
                  RETURN_IF_FAIL(check_rows(cached->second.struct_exact_rows));
                }
                if (cached->second.struct_null_probe_cache.size() < 4096) {
                  cached->second.struct_null_probe_cache.emplace(probe_key,
                                                                 unknown_hit);
                }
                saw_null = unknown_hit;
                hash_decided = true;
              }
            }
          }
        } else if (uncorrelated && context.execution_runtime() != nullptr &&
                   !structural_members) {
          // Probe-side fast path: the membership build is keyed on the
          // kQueryExp node pointer (and validated against `relation`, which
          // uniquely identifies the cached uncorrelated result for the current
          // CTE bindings), so a repeat probe skips the fingerprint string
          // rebuild entirely. The node's statement outlives the runtime
          // (retained above and owned by the executor).
          const void* membership_node = expression.get();
          auto [cached, inserted] =
              context.execution_runtime()
                  ->uncorrelated_membership_by_node.try_emplace(
                      membership_node);
          if (inserted || cached->second.source_relation != relation) {
            cached->second.values.clear();
            cached->second.contains_null = false;
            cached->second.uniform_domain = true;
            cached->second.has_domain = false;
            cached->second.domain_sample = Value();
            cached->second.source_relation = relation;
            cached->second.values.reserve(relation->TotalRows());
            const Status iterated = row_source.ForEachRow([&](const Row& row) {
              const Value projected =
                  ProjectSubqueryRow(row, as_struct, &subquery_schema);
              if (projected.IsNull()) {
                cached->second.contains_null = true;
              } else {
                if (!cached->second.has_domain) {
                  cached->second.has_domain = true;
                  cached->second.domain_sample = projected;
                } else if (!same_domain(projected,
                                        cached->second.domain_sample)) {
                  cached->second.uniform_domain = false;
                }
                cached->second.values.insert(projected);
              }
            });
            if (iterated != Status::kSuccess) {
              context.execution_runtime()
                  ->uncorrelated_membership_by_node.erase(cached);
              return iterated;
            }
            if (cached->second.contains_null && value.Negated()) {
              context.execution_runtime()->null_aware_anti_build_contains_null =
                  true;
            }
            ++context.execution_runtime()->uncorrelated_hash_builds;
          }
          // Mixed numeric domains (INT64 test over a DOUBLE build and the
          // reverse) are legal SQL whose equality promotes to DOUBLE; the
          // type-strict hash would wrongly answer FALSE (or UNSIGNED-vs-
          // SIGNED would answer from raw bit patterns).  A differing
          // collation would likewise let `=` semantics (case folding)
          // disagree with the type-strict hash.  Those probes defer to the
          // canonical rescan path below.
          // When the hash IS exact, its verdict is final: a miss over a
          // null-containing build is UNKNOWN (contains_null was recorded at
          // build time) and a miss over a NULL-free build is FALSE.  Neither
          // may trigger the rescan -- Q22-sized builds make a per-miss rescan
          // quadratic (filter_ms 0.8s -> 246s at SF=1).
          // The hash set's operator== makes every NaN equal; SQL `=` (IEEE)
          // never matches NaN, so a NaN probe defers to the canonical path.
          const bool test_is_nan = test.type == ValueType::kDouble &&
                                   std::isnan(test.value.double_value);
          const bool hash_is_exact =
              !test_is_nan && cached->second.uniform_domain &&
              !test.IsCaseInsensitive() &&
              (test.IsNull() ||
               (cached->second.has_domain &&
                same_domain(test, cached->second.domain_sample) &&
                test.Collation() == cached->second.domain_sample.Collation()));
          if (hash_is_exact) {
            ++context.execution_runtime()->uncorrelated_hash_probes;
            found = !test.IsNull() && cached->second.values.contains(test);
            if (!found && !test.IsNull()) {
              // The hash build recorded NULL keys once; a miss over a
              // null-containing build is UNKNOWN without a rescan.
              saw_null = cached->second.contains_null;
            }
            hash_decided = true;
          }
        }
        if (!hash_decided && relation->TotalRows() != 0) {
          Status comparison_error = Status::kSuccess;
          RETURN_IF_FAIL(row_source.ForEachRow([&](const Row& row) {
            if (found || row.values_.empty() ||
                comparison_error != Status::kSuccess) {
              return;
            }
            const Value projected =
                ProjectSubqueryRow(row, as_struct, &subquery_schema);
            if (collation_conflict(projected)) {
              comparison_error =
                  StatusError(StatusCode::kInvalidArgument,
                              "Collation conflict between the IN "
                              "operands");
              return;
            }
            const auto compared = ThreeValuedEqualsImpl(test, projected);
            if (!compared.HasValue()) {
              comparison_error = compared.GetStatus();
              return;
            }
            const int tri = compared.Value();
            if (tri < 0) {
              saw_null = true;
            } else if (tri == 1) {
              found = true;
            }
          }));
          RETURN_IF_FAIL(comparison_error);
        }
        Value membership =
            found ? Value(true) : (saw_null ? Value() : Value(false));
        if (!value.Negated()) {
          return membership;
        }
        return membership.IsNull() ? Value() : Value(!membership.Truthy());
      }
      // ARRAY(SELECT ...): every projected row becomes one array element.
      // Empty subqueries produce an empty array, not NULL.
      if (value.ArrayResult()) {
        std::vector<Value> elements;
        elements.reserve(relation->TotalRows());
        RETURN_IF_FAIL(row_source.ForEachRow([&](const Row& row) {
          if (row.values_.empty()) {
            return;
          }
          elements.push_back(
              ProjectSubqueryRow(row, as_struct, &subquery_schema));
        }));
        std::string element_type = value.ArrayElementSqlType();
        if (element_type.empty()) {
          for (const Value& element : elements) {
            if (!element.IsNull()) {
              element_type = ElementSqlTypeName(element.type);
              break;
            }
          }
        }
        if (element_type.empty()) {
          if (relation->schema.ColumnCount() > 0) {
            element_type =
                ElementSqlTypeName(relation->schema.GetColumn(0).Type());
          }
          if (element_type.empty()) {
            element_type = "INT64";
          }
        }
        return Value::Array(std::move(elements), std::move(element_type));
      }
      std::optional<Row> first;
      size_t row_count = 0;
      RETURN_IF_FAIL(row_source.ForEachRow([&](const Row& row) {
        ++row_count;
        // Scalar subquery: only the first row matters.
        if (!first) {
          first = row;
        }
      }));
      if (row_count > 1) {
        // GoogleSQL: a scalar subquery must produce at most one row.
        return StatusError(StatusCode::kInvalidArgument,
                           "Scalar subquery produced more than one row");
      }
      Value scalar =
          (!first || first->values_.empty())
              ? Value()  // Empty subquery: scalar NULL.
              : ProjectSubqueryRow(*first, as_struct, &subquery_schema);
      // Memoize only uncorrelated results: the correlated-index path yields
      // row-dependent values. See the node-keyed memo lookup above.
      if (ctes.empty() && uncorrelated &&
          context.execution_runtime() != nullptr) {
        context.execution_runtime()->uncorrelated_scalar_by_node.emplace(
            expression.get(), scalar);
      }
      return scalar;
    }
    case TypeTag::kIntervalExp: {
      // Preserve the AST's interval domain through folding, batches and spills.
      return expression->TryEvaluate(Row(), Schema());
    }
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported expression type");
  }
}
Schema QualifySchema(const Schema& schema, std::string_view qualifier) {
  std::vector<Column> columns;
  columns.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& column = schema.GetColumn(i);
    std::string col_name = column.Name().name;
    if (col_name.empty() ||
        (col_name.starts_with("$expr") && schema.ColumnCount() == 1)) {
      col_name = std::string(qualifier);
    }
    Column qualified = column;
    qualified.Name() = ColumnName(qualifier, col_name);
    columns.push_back(std::move(qualified));
  }
  return {"", std::move(columns)};
}

// Mutual recursion with CollectStatementColumns below; the statement/expression
// nesting is bounded by query depth.
void CollectExpressionColumns(  // NOLINT(misc-no-recursion)
    const Expression& expression, std::unordered_set<ColumnName>* columns) {
  if (!expression) {
    return;
  }
  std::unordered_set<ColumnName> touched = expression->TouchedColumns();
  columns->merge(touched);
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    CollectExpressionColumns(query.Test(), columns);
    CollectStatementColumns(*query.Query(), columns);
    return;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    const AggregateExpression& agg = expression->AsAggregateExpression();
    CollectExpressionColumns(agg.Child(), columns);
    CollectExpressionColumns(agg.WhereFilter(), columns);
    CollectExpressionColumns(agg.HavingCondition(), columns);
    CollectExpressionColumns(agg.SecondaryArg(), columns);
    for (const Expression& arg : agg.TrailingArgs()) {
      CollectExpressionColumns(arg, columns);
    }
    for (const auto& term : agg.InnerOrderBy()) {
      CollectExpressionColumns(term.expression, columns);
    }
    for (const Expression& key : agg.InnerGroupBy()) {
      CollectExpressionColumns(key, columns);
    }
    return;
  }
  if (expression->Type() == TypeTag::kLambdaExp) {
    const LambdaExpression& lambda = expression->AsLambdaExpression();
    std::unordered_set<ColumnName> body_columns;
    CollectExpressionColumns(lambda.Body(), &body_columns);
    for (const ColumnName& col : body_columns) {
      const bool is_param =
          col.schema.empty() &&
          std::ranges::any_of(lambda.Parameters(), [&](const std::string& p) {
            return IdentifierEquals(p, col.name);
          });
      if (!is_param) {
        columns->insert(col);
      }
    }
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectExpressionColumns(child, columns);
  }
}

void CollectStatementColumns(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, std::unordered_set<ColumnName>* columns) {
  for (const NamedExpression& projection : statement.SelectList()) {
    CollectExpressionColumns(projection.expression, columns);
  }
  for (const Expression& key : statement.DistinctOn()) {
    CollectExpressionColumns(key, columns);
  }
  CollectExpressionColumns(statement.WhereClause(), columns);
  for (const Expression& key : statement.GroupBy()) {
    CollectExpressionColumns(key, columns);
  }
  CollectExpressionColumns(statement.Having(), columns);
  // QUALIFY predicates evaluate above the grouping/window passes but name
  // base columns: missing them pruned scan inputs down to a schema those
  // passes cannot resolve (aggregate children bound to the wrong column).
  CollectExpressionColumns(statement.Qualify(), columns);
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    if (term.expression && term.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = term.expression->AsColumnValue().GetColumnName();
      if (cn.schema.empty() &&
          std::ranges::any_of(statement.SelectList(),
                              [&](const NamedExpression& proj) {
                                return !proj.name.empty() &&
                                       IdentifierEquals(proj.name, cn.name);
                              })) {
        continue;
      }
    }
    CollectExpressionColumns(term.expression, columns);
  }
  for (const SelectSource& source : statement.Sources()) {
    CollectExpressionColumns(source.join_condition, columns);
    // UNNEST arguments may reference sibling sources of the same FROM clause
    // or outer scopes; their columns must survive projection pruning.
    CollectExpressionColumns(source.unnest, columns);
    if (source.sample) {
      CollectExpressionColumns(source.sample->size, columns);
      if (source.sample->repeatable_seed) {
        CollectExpressionColumns(*source.sample->repeatable_seed, columns);
      }
      for (const Expression& expression : source.sample->partition_by) {
        CollectExpressionColumns(expression, columns);
      }
    }
    if (source.query) {
      CollectStatementColumns(*source.query, columns);
    }
  }
  for (const auto& [name, query] : statement.WithQueries()) {
    (void)name;
    CollectStatementColumns(*query, columns);
  }
  for (const auto& branch : statement.UnionAll()) {
    if (branch != nullptr) {
      CollectStatementColumns(*branch, columns);
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      CollectStatementColumns(*tree->first, columns);
    }
    for (const auto& branch : tree->branches) {
      if (branch != nullptr) {
        CollectStatementColumns(*branch, columns);
      }
    }
  }
}

std::vector<slot_t> RequiredColumns(const SelectStatement& statement,
                                    const Schema& schema, bool ignore_star) {
  const bool selects_star =
      !ignore_star &&
      std::any_of(statement.SelectList().begin(), statement.SelectList().end(),
                  [](const NamedExpression& projection) {
                    return projection.expression->Type() ==
                               TypeTag::kColumnValue &&
                           projection.expression->AsColumnValue()
                                   .GetColumnName()
                                   .name == "*";
                  });
  std::unordered_set<ColumnName> referenced;
  CollectStatementColumns(statement, &referenced);
  // Deep field paths (`t.Info.str_value`) address nested fields of a base
  // column; every dotted prefix must survive projection pruning or the
  // enclosing value is lost from the scan.
  {
    std::unordered_set<ColumnName> expanded;
    expanded.reserve(referenced.size() * 2);
    for (const ColumnName& name : referenced) {
      expanded.insert(name);
      if (name.schema.find('.') == std::string::npos &&
          name.name.find('.') == std::string::npos) {
        continue;
      }
      std::vector<std::string> parts;
      for (std::string& part : SplitDottedName(name.schema)) {
        parts.push_back(std::move(part));
      }
      for (std::string& part : SplitDottedName(name.name)) {
        parts.push_back(std::move(part));
      }
      // Every proper prefix of the path is a potential base column: both as
      // an alias-qualified reference (`t`, `t.Info`) and as a bare name.
      for (size_t k = 0; k + 1 < parts.size(); ++k) {
        std::string qualifier;
        qualifier.reserve(k);
        for (size_t i = 0; i < k; ++i) {
          if (!qualifier.empty()) {
            qualifier += '.';
          }
          qualifier += parts[i];
        }
        expanded.insert(ColumnName(qualifier, parts[k]));
        expanded.insert(ColumnName("", parts[k]));
      }
    }
    referenced = std::move(expanded);
  }
  std::vector<slot_t> result;
  result.reserve(schema.ColumnCount());
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& candidate = schema.GetColumn(i).Name();
    const bool needed =
        selects_star || std::ranges::any_of(referenced, [&](const auto& name) {
          if (name.name == "*") {
            return false;
          }
          // A bare reference naming this relation's qualifier (`s` for an
          // aliased scan) is a whole-row struct read: keep every column.
          if (name.schema.empty() &&
              IdentifierEquals(name.name, candidate.schema)) {
            return true;
          }
          // GoogleSQL identifiers are case-insensitive; references may also
          // qualify this relation by table name or any alias.  Over-
          // projecting a scan is harmless; dropping a column some scope
          // reference needs breaks evaluation.
          return IdentifierEquals(name.name, candidate.name) &&
                 (name.schema.empty() ||
                  IdentifierEquals(name.schema, candidate.schema));
        });
    // Proto value tables expose fields of their single encoded `$expr0`
    // column as virtual columns.  A qualified/bare field reference must keep
    // that payload in the scan even though no physical column has that name.
    const bool virtual_value_field =
        schema.ColumnCount() == 1 &&
        (std::ranges::any_of(referenced, [&](const auto& name) {
          if (!name.schema.empty() &&
              !IdentifierEquals(name.schema, candidate.schema)) {
            return false;
          }
          return !IdentifierEquals(name.name, candidate.name);
        }));
    if (needed || virtual_value_field) {
      result.push_back(i);
    }
  }
  return result;
}
Schema ProjectSchema(const Schema& schema,
                     const std::vector<slot_t>& projection) {
  std::vector<Column> columns;
  columns.reserve(projection.size());
  for (slot_t offset : projection) {
    columns.push_back(schema.GetColumn(offset));
  }
  return {schema.Name(), std::move(columns)};
}

std::string BaseRelationCacheKey(std::string_view table,
                                 const std::vector<slot_t>* projection) {
  std::string key(table);
  if (projection == nullptr) {
    return key;
  }
  key.push_back('#');
  for (slot_t column : *projection) {
    key += std::to_string(column);
    key.push_back(',');
  }
  return key;
}

bool ReusesBaseRelation(TransactionContext& context,
                        const SelectSource& source) {
  return context.execution_runtime() != nullptr &&
         context.execution_runtime()->reusable_base_relations.contains(
             source.table);
}

ValueType ValueTypeOf(const Value& value) { return value.type; }

std::string ProjectionName(const NamedExpression& projection, size_t index) {
  if (!projection.name.empty()) {
    return projection.name;
  }
  if (projection.expression->Type() == TypeTag::kColumnValue) {
    return projection.expression->AsColumnValue().GetColumnName().name;
  }
  return "$expr" + IntegerToString(index);
}

}  // namespace tinylamb::relational_detail
