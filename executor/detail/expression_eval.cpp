/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/expression_eval.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/literal_like_pattern.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "query/statement.hpp"
#include "type/collation.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {
using OptVal = std::optional<Value>;

Status InvalidArg(const std::string& msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}

bool IsSpace(char c) noexcept {
  return std::isspace(static_cast<unsigned char>(c)) != 0;
}

bool HasDot(const ColumnName& cn) noexcept {
  return cn.schema.find('.') != std::string::npos ||
         cn.name.find('.') != std::string::npos;
}

bool HasScopeRow(const Scope* s) noexcept {
  return s->row != nullptr && s->schema != nullptr;
}

bool IsOneColVarChar(const Scope& s) noexcept {
  return s.schema->ColumnCount() == 1 &&
         (*s.row)[0].type == ValueType::kVarChar;
}

ColumnLookupCache* ScopeCache(const Scope& s) noexcept {
  return s.lookup_cache != nullptr ? s.lookup_cache : active_lookup_cache;
}

bool IsTraversable(ValueType ct, const Value& v) noexcept {
  auto ok = [](ValueType t) {
    return t == ValueType::kVarChar || t == ValueType::kStruct;
  };
  return ok(ct) || (ct == ValueType::kNull && (v.IsNull() || ok(v.type)));
}

}  // namespace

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
    const double x = left.value.double_value, y = right.value.double_value;
    return (std::isnan(x) && std::isnan(y)) || x == y;
  }
  return left == right;
}

Value CanonicalDistinctValue(const Value& value) {
  if (CollationOf(value) == Collation::kCaseInsensitive) {
    return ApplyCollation(value, Collation::kCaseInsensitive);
  }
  if (value.type == ValueType::kDouble) {
    const double d = value.value.double_value;
    if (std::isnan(d)) {
      return Value(std::numeric_limits<double>::quiet_NaN());
    }
    if (d == 0.0) {
      return Value(0.0);
    }
  }
  return value;
}

bool GroupKeyEqual::operator()(const Row& a, const Row& b) const {
  return std::ranges::equal(a.values_, b.values_, DistinctValueEqual{});
}

size_t GroupKeyTransparentHash::operator()(
    const std::vector<Value>& values) const {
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
  return std::ranges::equal(a, b.values_, DistinctValueEqual{});
}

bool GroupKeyTransparentEqual::operator()(const Row& a,
                                          const std::vector<Value>& b) const {
  return (*this)(b, a);
}

namespace {

std::vector<size_t> MatchingCols(const Schema& schema, std::string_view key,
                                 bool by_schema) {
  std::vector<size_t> out;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& cn = schema.GetColumn(i).Name();
    if (IdentifierEquals(by_schema ? cn.schema : cn.name, key)) {
      out.push_back(i);
    }
  }
  return out;
}

StatusOr<int> FindColumn(const Schema& schema, const ColumnName& name,
                         bool allow_bare_fallback = true) {
  const bool unqual = name.schema.empty();
  int match = -1;
  bool any_qual = false;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& c = schema.GetColumn(i).Name();
    any_qual |= !c.schema.empty();
    if (IdentifierEquals(c.name, name.name) &&
        (unqual || IdentifierEquals(c.schema, name.schema))) {
      if (match >= 0 && unqual) {
        return InvalidArg("ambiguous column " + name.name);
      }
      match = static_cast<int>(i);
    }
  }
  if (match < 0 && !unqual && allow_bare_fallback && !any_qual) {
    const auto hits = MatchingCols(schema, name.name, false);
    if (hits.size() > 1) {
      return InvalidArg("ambiguous column " + name.name);
    }
    if (hits.size() == 1) {
      return static_cast<int>(hits[0]);
    }
  }
  if (match < 0 && unqual) {
    const auto hits = MatchingCols(schema, name.name, true);
    if (hits.size() == 1) {
      return static_cast<int>(hits[0]);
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
  auto [it, inserted] =
      cache->schemas[schema.LookupIdentity()].try_emplace(name);
  int& cached = allow_bare_fallback ? it->second.fallback : it->second.strict;
  if (inserted || cached == -2) [[unlikely]] {
    ASSIGN_OR_RETURN(int, idx, FindColumn(schema, name, allow_bare_fallback));
    cached = idx;
  }
  return cached;
}

const Value* FindStructField(const Value& v, std::string_view key,
                             bool allow_anon_single) {
  const auto& sf = v.StructFields();
  for (const auto& [k, val] : sf) {
    if (IdentifierEquals(k, key)) {
      return &val;
    }
  }
  return (allow_anon_single && sf.size() == 1 && sf[0].first.empty())
             ? &sf[0].second
             : nullptr;
}

StatusOr<bool> JsonExtractField(std::string_view json, std::string_view key,
                                Value* out) {
  if (json.size() < 2 || json.front() != '{' || json.back() != '}' ||
      LooksLikeProtoText(json)) {
    return false;
  }
  for (const auto& [mk, text] :
       SplitJsonObjectMembers(std::string(json.substr(1, json.size() - 2)))) {
    if (!IdentifierEquals(mk, key)) {
      continue;
    }
    Value parsed;
    if (!JsonTextToValue(text, &parsed)) {
      return InvalidArg("get_field: malformed member value");
    }
    *out = std::move(parsed);
    return true;
  }
  return false;
}

StatusOr<Value> TryResolveFieldPath(const Value& base,
                                    std::span<const std::string> fields) {
  Value cur = base;
  for (const std::string& field : fields) {
    if (cur.IsNull()) {
      return Value();
    }
    if (cur.type == ValueType::kArray) {
      ASSIGN_OR_RETURN(
          Value, flat,
          FunctionCallExp("get_field",
                          {ConstantValueExp(cur),
                           ConstantValueExp(Value(std::string(field)))})
              ->TryEvaluate(Row(), Schema()));
      cur = std::move(flat);
      continue;
    }
    if (cur.type == ValueType::kStruct) {
      const Value* hit = FindStructField(cur, field, true);
      if (hit == nullptr) {
        return InvalidArg("field " + field + " not found");
      }
      cur = *hit;
      continue;
    }
    if (cur.type != ValueType::kVarChar) {
      return InvalidArg("cannot access field " + field +
                        " of a non-struct value");
    }
    const std::string_view text(cur.value.varchar_value);
    if (TryProtoTextGetField(text, field, &cur)) {
      continue;
    }
    ASSIGN_OR_RETURN(bool, ok, JsonExtractField(text, field, &cur));
    if (!ok) {
      return InvalidArg("field " + field + " not found");
    }
  }
  return cur;
}

std::vector<std::string> CombineDottedColumn(const ColumnName& cn) {
  std::vector<std::string> parts;
  auto push = [&](std::string_view s) {
    if (s.empty()) {
      return;
    }
    for (size_t pos = 0;;) {
      const size_t dot = s.find('.', pos);
      parts.emplace_back(s.substr(pos, dot - pos));
      if (dot == std::string_view::npos) {
        return;
      }
      pos = dot + 1;
    }
  };
  push(cn.schema);
  push(cn.name);
  return parts;
}

std::string JoinDotted(std::span<const std::string> parts) {
  std::string out;
  for (size_t i = 0; i < parts.size(); ++i) {
    if (i > 0) {
      out.push_back('.');
    }
    out += parts[i];
  }
  return out;
}

Value RowAsStructValue(const Row& row, const Schema& schema) {
  std::vector<std::pair<std::string, Value>> fields;
  fields.reserve(row.values_.size());
  for (size_t i = 0; i < row.values_.size(); ++i) {
    std::string key =
        i < schema.ColumnCount() ? schema.GetColumn(i).Name().name : "";
    if (key.empty()) {
      key = "f";
      AppendInteger(key, i + 1);
    }
    fields.emplace_back(std::move(key), row.values_[i]);
  }
  return Value::Struct(std::move(fields));
}

bool LooksLikeStructJson(const Value& v) {
  if (v.type != ValueType::kVarChar) {
    return false;
  }
  const std::string_view s = v.value.varchar_value;
  if (s.size() < 2 || s.front() != '{' || s.back() != '}') {
    return false;
  }
  size_t i = 1;
  while (i + 1 < s.size() && IsSpace(s[i])) {
    ++i;
  }
  return s[i] == '"' || s[i] == '}';
}

bool JsonObjectFieldTexts(std::string_view json,
                          std::vector<std::string_view>* values) {
  if (json.size() < 2 || json.front() != '{' || json.back() != '}') {
    return false;
  }
  size_t i = 1;
  const size_t end = json.size() - 1;
  auto skip_ws = [&]() {
    while (i < end && IsSpace(json[i])) {
      ++i;
    }
  };
  while (i < end) {
    skip_ws();
    if (i >= end || json[i] != '"') {
      return false;
    }
    for (++i; i < end && json[i] != '"'; i += json[i] == '\\' ? 2 : 1) {
    }
    ++i;
    skip_ws();
    if (i >= end || json[i] != ':') {
      return false;
    }
    ++i;
    skip_ws();
    const size_t begin = i;
    int depth = 0;
    if (i + 1 < end && json[i] == '"' &&
        (json[i + 1] == '{' || json[i + 1] == '[')) {
      for (++i; i < end; ++i) {
        if (json[i] == '{' || json[i] == '[') {
          ++depth;
        } else if ((json[i] == '}' || json[i] == ']') && --depth == 0) {
          ++i;
          break;
        }
      }
      if (i < end && json[i] == '"') {
        ++i;
      }
    } else {
      for (bool in_str = false; i < end; ++i) {
        const char c = json[i];
        if (in_str) {
          if (c == '\\') {
            ++i;
          } else {
            in_str = (c != '"');
          }
        } else if (c == ',' && depth == 0) {
          break;
        } else if (c == '"') {
          in_str = true;
        } else {
          depth +=
              (c == '{' || c == '[') ? 1 : ((c == '}' || c == ']') ? -1 : 0);
        }
      }
      if (i == begin) {
        return false;
      }
    }
    values->emplace_back(json.substr(begin, i - begin));
    if (i < end && json[i] == ',') {
      ++i;
    }
  }
  return true;
}

template <typename Seq, typename Get>
StatusOr<int> ThreeValuedSeqEq(const Seq& a, const Seq& b, Get get) {
  if (a.size() != b.size()) {
    return 0;
  }
  bool unk = false;
  for (size_t i = 0; i < a.size(); ++i) {
    ASSIGN_OR_RETURN(int, c, ThreeValuedEquals(*get(a[i]), *get(b[i])));
    if (c == 0) {
      return 0;
    }
    unk |= (c < 0);
  }
  return unk ? -1 : 1;
}

StatusOr<OptVal> ResolveDottedPrefix(const Scope& head,
                                     std::span<const std::string> segs) {
  for (const Scope* cur = &head; cur != nullptr; cur = cur->outer) {
    if (!HasScopeRow(cur)) {
      continue;
    }
    for (size_t ci = 0; ci < cur->schema->ColumnCount(); ++ci) {
      const auto base = CombineDottedColumn(cur->schema->GetColumn(ci).Name());
      if (base.empty() || segs.size() <= base.size() ||
          !std::equal(base.begin(), base.end(), segs.begin(),
                      IdentifierEquals)) {
        continue;
      }
      ASSIGN_OR_RETURN(
          Value, v,
          TryResolveFieldPath((*cur->row)[ci], segs.subspan(base.size())));
      return OptVal(std::move(v));
    }
  }
  return OptVal(std::nullopt);
}

bool TryResolveOneColProto(const Scope& cur, const ColumnName& name,
                           Value* out) {
  if (!HasScopeRow(&cur) || !IsOneColVarChar(cur)) {
    return false;
  }
  const std::string& phys = cur.schema->GetColumn(0).Name().schema;
  std::string_view field = name.name;
  if (name.schema.empty()) {
    const size_t dot = field.find('.');
    if (dot == std::string_view::npos) {
      if (!IdentifierEquals(field, phys)) {
        return false;
      }
      *out = (*cur.row)[0];
      return true;
    }
    field.remove_prefix(dot + 1);
  } else if (!IdentifierEquals(name.schema, phys)) {
    return false;
  }
  return TryProtoTextGetField((*cur.row)[0].value.varchar_value, field, out);
}

}  // namespace

StatusOr<int> ThreeValuedEquals(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return -1;
  }
  if (left.type == ValueType::kArray && right.type == ValueType::kArray) {
    return ThreeValuedSeqEq(left.ArrayElements(), right.ArrayElements(),
                            [](const Value& v) { return &v; });
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    return ThreeValuedSeqEq(left.StructFields(), right.StructFields(),
                            [](const auto& p) { return &p.second; });
  }
  ASSIGN_OR_RETURN(Value, eq, TryBinary(BinaryOperation::kEquals, left, right));
  return eq.IsNull() ? -1 : (Truthy(eq) ? 1 : 0);
}

StatusOr<Value> TryLookup(const ColumnName& name, const Scope& scope) {
  const bool dotted = HasDot(name);
  if (dotted) {
    const auto full = CombineDottedColumn(name);
    if (full.size() >= 2) {
      ASSIGN_OR_RETURN(OptVal, hit, ResolveDottedPrefix(scope, full));
      if (hit.has_value()) {
        return std::move(*hit);
      }
    }
  }
  const bool bare_simple =
      name.schema.empty() && name.name.find('.') == std::string::npos;
  for (const bool bare_fallback : {false, true}) {
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      if (!HasScopeRow(cur)) {
        continue;
      }
      if (!bare_fallback && cur->using_columns != nullptr && bare_simple) {
        const auto matches = MatchingCols(*cur->schema, name.name, false);
        if (matches.size() > 1 &&
            ContainsIdentifier(*cur->using_columns, name.name)) {
          for (const size_t idx : matches) {
            if (!(*cur->row)[idx].IsNull()) {
              return (*cur->row)[idx];
            }
          }
          return Value();
        }
      }
      ASSIGN_OR_RETURN(int, off,
                       FindColumnCached(*cur->schema, name, bare_fallback,
                                        ScopeCache(*cur)));
      if (off >= 0) {
        return (*cur->row)[static_cast<size_t>(off)];
      }
    }
  }
  if (name.name == "*" && !name.schema.empty()) {
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      if (HasScopeRow(cur) && IsOneColVarChar(*cur) &&
          cur->schema->GetColumn(0).Type() == ValueType::kVarChar &&
          IdentifierEquals(cur->schema->GetColumn(0).Name().schema,
                           name.schema)) {
        return (*cur->row)[0];
      }
    }
  }
  for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
    Value decoded;
    if (TryResolveOneColProto(*cur, name, &decoded)) {
      return decoded;
    }
  }
  if (const auto segs = CombineDottedColumn(name); segs.size() >= 2) {
    if (!dotted) {
      ASSIGN_OR_RETURN(OptVal, hit, ResolveDottedPrefix(scope, segs));
      if (hit.has_value()) {
        return std::move(*hit);
      }
    }
    const auto fields = std::span(segs).subspan(1);
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      if (!HasScopeRow(cur)) {
        continue;
      }
      if (name.schema.empty() && IsOneColVarChar(*cur)) {
        Value cur_val;
        if (TryProtoTextGetField((*cur->row)[0].value.varchar_value, fields[0],
                                 &cur_val)) {
          return TryResolveFieldPath(cur_val, fields.subspan(1));
        }
      }
      ColumnLookupCache* cache = ScopeCache(*cur);
      ASSIGN_OR_RETURN(
          int, base_idx,
          FindColumnCached(*cur->schema, ColumnName(segs[0], segs[1]), true,
                           cache));
      if (!name.schema.empty() && base_idx < 0) {
        const auto owned = MatchingCols(*cur->schema, segs[0], true);
        if (owned.size() == 1 &&
            IsTraversable(cur->schema->GetColumn(owned[0]).Type(),
                          (*cur->row)[owned[0]])) {
          return TryResolveFieldPath((*cur->row)[owned[0]], fields);
        }
      }
      for (size_t split = segs.size(); split-- > 0;) {
        ASSIGN_OR_RETURN(
            int, off,
            FindColumnCached(
                *cur->schema,
                ColumnName(JoinDotted(std::span(segs).first(split)),
                           segs[split]),
                true, cache));
        if (off >= 0) {
          const auto uoff = static_cast<size_t>(off);
          if (split + 1 == segs.size() ||
              IsTraversable(cur->schema->GetColumn(uoff).Type(),
                            (*cur->row)[uoff])) {
            return TryResolveFieldPath((*cur->row)[uoff],
                                       std::span(segs).subspan(split + 1));
          }
        }
      }
      if (name.schema.empty()) {
        if (const auto owned = MatchingCols(*cur->schema, segs[0], true);
            !owned.empty()) {
          return TryResolveFieldPath(
              cur->schema->ColumnCount() == 1
                  ? (*cur->row)[owned[0]]
                  : RowAsStructValue(*cur->row, *cur->schema),
              fields);
        }
      }
    }
  }
  if (bare_simple && name.name != "*") {
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      if (!HasScopeRow(cur) || cur->no_row_alias ||
          cur->schema->ColumnCount() == 0) {
        continue;
      }
      const Schema& s = *cur->schema;
      const auto owned = MatchingCols(s, name.name, true);
      if (owned.empty()) {
        bool any_qual = false, names_col = false;
        for (size_t i = 0; i < s.ColumnCount(); ++i) {
          any_qual |= !s.GetColumn(i).Name().schema.empty();
          names_col |= IdentifierEquals(s.GetColumn(i).Name().name, name.name);
        }
        if (any_qual || s.Name().empty() ||
            !IdentifierEquals(s.Name(), name.name) || names_col) {
          continue;
        }
        if (IsOneColVarChar(*cur)) {
          const Value& c = (*cur->row)[0];
          Value field;
          if (TryProtoTextGetField(c.value.varchar_value, name.name, &field)) {
            return field;
          }
          if (LooksLikeProtoText(c.value.varchar_value)) {
            return c;
          }
        }
        return RowAsStructValue(*cur->row, s);
      }
      if (owned.size() == 1 && s.ColumnCount() == 1) {
        return (*cur->row)[owned[0]];
      }
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(owned.size());
      for (const size_t i : owned) {
        std::string k = s.GetColumn(i).Name().name;
        if (k.empty()) {
          k = "f";
          AppendInteger(k, fields.size() + 1);
        }
        fields.emplace_back(std::move(k), (*cur->row)[i]);
      }
      return Value::Struct(std::move(fields));
    }
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      if (!HasScopeRow(cur)) {
        continue;
      }
      for (size_t i = 0; i < cur->schema->ColumnCount(); ++i) {
        const Value& c = (*cur->row)[i];
        if (c.type == ValueType::kStruct) {
          if (const Value* hit = FindStructField(c, name.name, false);
              hit != nullptr) {
            return *hit;
          }
        } else if (c.type == ValueType::kVarChar &&
                   c.value.varchar_value.size() >= 2 &&
                   c.value.varchar_value.front() == '{') {
          Value field;
          ASSIGN_OR_RETURN(
              bool, found,
              JsonExtractField(c.value.varchar_value, name.name, &field));
          if (found) {
            return field;
          }
        }
      }
    }
  }
  if (name.schema.empty() && name.name != "*") {
    for (const Scope* cur = &scope; cur != nullptr; cur = cur->outer) {
      Value field;
      if (HasScopeRow(cur) && IsOneColVarChar(*cur) &&
          TryProtoTextGetField((*cur->row)[0].value.varchar_value, name.name,
                               &field)) {
        return field;
      }
    }
  }
  return InvalidArg("column " + name.ToString() + " not found");
}

bool Like(std::string_view value, std::string_view pattern) {
  // Lean proofs: lean/TinylambOpt/LikeSegmentChain.lean (anchored_chain_iff),
  //   lean/TinylambOpt/LikeUnderscore.lean (raw_like_fast_sound),
  //   lean/TinylambOpt/LikeShiftAnd.lean (shiftAnd_iff)
  return EscapedLikeMatch(value, pattern);
}

StatusOr<Value> TryBinary(BinaryOperation operation, const Value& left,
                          const Value& right) {
  StatusOr<Value> result = TryEvaluateBinary(operation, left, right);
  if (!result.HasValue()) {
    const std::string what = ToString(result.GetStatus());
    if (what == "LIKE requires strings") {
      return InvalidArg("LIKE requires string operands");
    }
    if (what.find("Cannot do ") != std::string::npos) {
      return InvalidArg("unsupported binary operation");
    }
  }
  return result;
}

namespace {

void ApplyScopeCollations(const Scope& scope, const ExpressionBase* left,
                          const ExpressionBase* right, Value* lhs, Value* rhs) {
  for (const Scope* s = &scope;
       s != nullptr && HaveConflictingCollations(*lhs, *rhs); s = s->outer) {
    if (s->schema != nullptr) {
      ResolveComparisonOperandCollations(left, right, *s->schema, lhs, rhs);
    }
  }
}

bool StructDomainCompatible(const Value& a, const Value& b) {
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
}

bool TryExtractStructKey(const Value& v, std::string* key_out,
                         bool* has_null_field) {
  if (v.IsNull() || v.IsCaseInsensitive() || v.Collation() != 0) {
    return false;
  }
  auto write_hdr = [&](const char* pfx, size_t n) {
    *has_null_field = false;
    *key_out = pfx;
    AppendInteger(*key_out, n);
    key_out->push_back(':');
  };
  auto append_len = [&](char tag, std::string_view sv) {
    if (tag != 0) {
      key_out->push_back(tag);
    }
    AppendInteger(*key_out, sv.size());
    key_out->push_back('#');
    key_out->append(sv);
    if (tag != 0) {
      key_out->push_back(';');
    }
  };
  if (v.type == ValueType::kStruct) {
    const auto& fields = v.StructFields();
    if (fields.empty()) {
      return false;
    }
    write_hdr("S", fields.size());
    for (const auto& [_, f] : fields) {
      if (f.IsCaseInsensitive() || f.Collation() != 0) {
        return false;
      }
      if (f.type == ValueType::kNull) {
        *has_null_field = true;
        key_out->append("N;");
      } else if (f.type == ValueType::kInt64 || f.type == ValueType::kDate) {
        if (f.type == ValueType::kInt64 && f.IsUnsigned()) {
          return false;
        }
        key_out->push_back(f.type == ValueType::kDate ? 'D' : 'I');
        AppendInteger(*key_out, f.value.int_value);
        key_out->push_back(';');
      } else if (f.type == ValueType::kVarChar || f.type == ValueType::kBytes) {
        if (f.type == ValueType::kVarChar &&
            (f.IsInterval() || LooksLikeStructJson(f))) {
          return false;
        }
        append_len(f.type == ValueType::kVarChar ? 'V' : 'B',
                   f.value.varchar_value);
      } else {
        return false;
      }
    }
    return true;
  }
  std::vector<std::string_view> fields;
  if (!LooksLikeStructJson(v) ||
      !JsonObjectFieldTexts(v.value.varchar_value, &fields) || fields.empty()) {
    return false;
  }
  write_hdr("", fields.size());
  for (std::string_view raw : fields) {
    while (!raw.empty() && IsSpace(raw.front())) {
      raw.remove_prefix(1);
    }
    while (!raw.empty() && IsSpace(raw.back())) {
      raw.remove_suffix(1);
    }
    if (raw.empty()) {
      return false;
    }
    if (raw == "null") {
      *has_null_field = true;
    } else if (raw.size() >= 2 && raw.front() == '"' && raw.back() == '"') {
      const std::string_view in = raw.substr(1, raw.size() - 2);
      if (raw == "\"null\"" ||
          (!in.empty() && in.front() == '{' && in.back() == '}')) {
        return false;
      }
    } else {
      const size_t pos = raw[0] == '-' ? 1 : 0;
      if (pos >= raw.size() || (raw.size() - pos) > 15 ||
          (raw[pos] == '0' && (pos + 1 < raw.size() || raw[0] == '-')) ||
          std::ranges::any_of(raw.substr(pos), [](char c) {
            return std::isdigit(static_cast<unsigned char>(c)) == 0;
          })) {
        return false;
      }
    }
    append_len(0, raw);
  }
  return true;
}

StatusOr<bool> AnyThreeValuedUnknown(const Value& test,
                                     const std::vector<Value>& candidates) {
  for (const Value& c : candidates) {
    ASSIGN_OR_RETURN(int, cmp, ThreeValuedEquals(test, c));
    if (cmp < 0) {
      return true;
    }
  }
  return false;
}

StatusOr<bool> TryProbeUncorrelatedIn(
    const QueryExpression& value, const void* membership_node,
    const Relation* relation, const Schema& subquery_schema, bool as_struct,
    const Value& test, ExecutionRuntime* rt, bool* found, bool* saw_null) {
  if (rt == nullptr || test.type == ValueType::kArray) {
    return false;
  }
  auto [cached, inserted] =
      rt->uncorrelated_membership_by_node.try_emplace(membership_node);
  auto& e = cached->second;
  if (test.type == ValueType::kStruct) {
    if (inserted || !e.struct_built || e.source_relation != relation) {
      auto clear_struct = [&]() {
        e.struct_exact_keys.clear();
        e.struct_exact_rows.clear();
        e.struct_null_rows.clear();
      };
      e.source_relation = relation;
      e.struct_built = e.struct_hash_eligible = true;
      clear_struct();
      e.struct_null_probe_cache.clear();
      std::unordered_set<std::string> seen_null;
      std::string row_key;
      if (const Status st = relation->ForEachRow([&](const Row& row) {
            if (!e.struct_hash_eligible || row.values_.empty()) {
              return;
            }
            const Value proj =
                ProjectSubqueryRow(row, as_struct, &subquery_schema);
            bool has_null = false;
            const Value* sample =
                !e.struct_exact_rows.empty()
                    ? &e.struct_exact_rows.front()
                    : (!e.struct_null_rows.empty() ? &e.struct_null_rows.front()
                                                   : nullptr);
            if (!TryExtractStructKey(proj, &row_key, &has_null) ||
                (sample != nullptr && !StructDomainCompatible(proj, *sample))) {
              e.struct_hash_eligible = false;
              return;
            }
            if (has_null) {
              if (seen_null.insert(row_key).second) {
                e.struct_null_rows.push_back(proj);
              }
            } else if (e.struct_exact_keys.insert(row_key).second) {
              e.struct_exact_rows.push_back(proj);
            }
          });
          !st.ok()) {
        rt->uncorrelated_membership_by_node.erase(cached);
        return st;
      }
      if (!e.struct_hash_eligible) {
        clear_struct();
      } else {
        ++rt->uncorrelated_hash_builds;
      }
    }
    std::string probe_key;
    bool probe_null = false;
    const bool domain_ok =
        (e.struct_exact_rows.empty() ||
         StructDomainCompatible(test, e.struct_exact_rows.front())) &&
        (e.struct_null_rows.empty() ||
         StructDomainCompatible(test, e.struct_null_rows.front()));
    if (!e.struct_hash_eligible || !domain_ok ||
        !TryExtractStructKey(test, &probe_key, &probe_null)) {
      return false;
    }
    ++rt->uncorrelated_hash_probes;
    if (!probe_null && e.struct_exact_keys.contains(probe_key)) {
      *found = true;
      return true;
    }
    if (probe_null) {
      if (auto it = e.struct_null_probe_cache.find(probe_key);
          it != e.struct_null_probe_cache.end()) {
        *saw_null = it->second;
        return true;
      }
    }
    ASSIGN_OR_RETURN(bool, hit,
                     AnyThreeValuedUnknown(test, e.struct_null_rows));
    if (!probe_null) {
      *saw_null |= hit;
      return true;
    }
    if (!hit) {
      ASSIGN_OR_RETURN(bool, eh,
                       AnyThreeValuedUnknown(test, e.struct_exact_rows));
      hit = eh;
    }
    if (e.struct_null_probe_cache.size() < 4096) {
      e.struct_null_probe_cache.emplace(probe_key, hit);
    }
    *saw_null = hit;
    return true;
  }
  auto same_domain = [](const Value& a, const Value& b) {
    return a.type == b.type && a.IsUnsigned() == b.IsUnsigned() &&
           a.Collation() == b.Collation();
  };
  if (inserted || e.source_relation != relation) {
    e.values.clear();
    e.contains_null = e.has_domain = false;
    e.uniform_domain = true;
    e.domain_sample = Value();
    e.source_relation = relation;
    e.values.reserve(relation->TotalRows());
    if (const Status st = relation->ForEachRow([&](const Row& row) {
          const Value proj =
              ProjectSubqueryRow(row, as_struct, &subquery_schema);
          if (proj.IsNull()) {
            e.contains_null = true;
            return;
          }
          if (!e.has_domain) {
            e.has_domain = true;
            e.domain_sample = proj;
          } else {
            e.uniform_domain &= same_domain(proj, e.domain_sample);
          }
          e.values.insert(proj);
        });
        !st.ok()) {
      rt->uncorrelated_membership_by_node.erase(cached);
      return st;
    }
    rt->null_aware_anti_build_contains_null |=
        e.contains_null && value.Negated();
    ++rt->uncorrelated_hash_builds;
  }
  const bool is_nan =
      test.type == ValueType::kDouble && std::isnan(test.value.double_value);
  if (is_nan || !e.uniform_domain || test.IsCaseInsensitive() ||
      (!test.IsNull() &&
       (!e.has_domain || !same_domain(test, e.domain_sample)))) {
    return false;
  }
  ++rt->uncorrelated_hash_probes;
  *found = !test.IsNull() && e.values.contains(test);
  if (!*found && !test.IsNull()) {
    *saw_null = e.contains_null;
  }
  return true;
}

StatusOr<std::vector<Value>> CollectProjected(const Relation& rel,
                                              bool as_struct,
                                              const Schema& schema,
                                              bool skip_empty) {
  std::vector<Value> out;
  out.reserve(rel.TotalRows());
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& row) {
    if (!skip_empty || !row.values_.empty()) {
      out.push_back(ProjectSubqueryRow(row, as_struct, &schema));
    }
  }));
  return out;
}

StatusOr<Value> TryEvaluateQuery(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  const auto& value = expression->AsQueryExpression();
  auto eval = [&](const Expression& e) {
    return TryEvaluate(e, scope, aggregates, context, ctes);
  };
  ExecutionRuntime* rt = context.execution_runtime();
  if (rt != nullptr) {
    auto& retained = rt->retained_statements;
    const auto begin =
        retained.begin() +
        static_cast<ptrdiff_t>(retained.size() > 8 ? retained.size() - 8 : 0);
    if (std::ranges::find(begin, retained.end(), value.Query()) ==
        retained.end()) {
      retained.push_back(value.Query());
    }
    if (ctes.empty() && !value.Exists() && !value.Test() &&
        !value.ArrayResult()) {
      if (auto hit = rt->uncorrelated_scalar_by_node.find(expression.get());
          hit != rt->uncorrelated_scalar_by_node.end()) {
        ++rt->uncorrelated_cache_hits;
        return hit->second;
      }
    }
  }
  const bool has_own_ctes = !value.Query()->WithQueries().empty();
  const bool want_scalar =
      !value.Exists() && !value.Test() && !value.ArrayResult();
  const BinaryOperation op = value.Op();
  const bool is_range = op == BinaryOperation::kLessThan ||
                        op == BinaryOperation::kLessThanEquals ||
                        op == BinaryOperation::kGreaterThan ||
                        op == BinaryOperation::kGreaterThanEquals;
  OptVal pre_test;
  std::optional<QuantifiedProbeSpec> qspec;
  if (!has_own_ctes && !value.Exists() && value.Test() &&
      !value.ArrayResult() && !value.Negated() &&
      (value.Mode() == QuantifierMode::kAny ||
       value.Mode() == QuantifierMode::kAll) &&
      is_range &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY")) {
    ASSIGN_OR_RETURN(Value, tv, eval(value.Test()));
    pre_test = std::move(tv);
    qspec = QuantifiedProbeSpec{
        .op = op, .mode = value.Mode(), .test_value = *pre_test};
  }
  std::optional<bool> exists_ans;
  OptVal scalar_ans, quant_ans;
  Status scalar_err = Status::kSuccess;
  std::optional<Relation> indexed =
      has_own_ctes
          ? std::nullopt
          : ExecuteCorrelatedSingleSource(
                context, *value.Query(), scope, ctes, value.Exists(),
                &exists_ans, want_scalar ? &scalar_ans : nullptr,
                want_scalar ? &scalar_err : nullptr, qspec ? &*qspec : nullptr,
                qspec ? &quant_ans : nullptr);
  RETURN_IF_FAIL(scalar_err);
  if (exists_ans) {
    return Value(value.Negated() ? !*exists_ans : *exists_ans);
  }
  if (scalar_ans.has_value()) {
    return std::move(*scalar_ans);
  }
  if (quant_ans.has_value()) {
    return std::move(*quant_ans);
  }

  std::optional<Relation> executed;
  const Relation* rel = indexed ? &*indexed : nullptr;
  bool uncorrelated = false;
  RelationPtr apply_res;
  std::string apply_key;
  if (rel == nullptr && !has_own_ctes) {
    rel = ExecuteCachedUncorrelated(context, *value.Query(), ctes,
                                    value.Exists());
    uncorrelated = rel != nullptr;
  }
  if (rel == nullptr && ctes.empty() && scope.row != nullptr && rt != nullptr &&
      !StatementContainsVolatileFunctionCached(rt, *value.Query())) {
    ASSIGN_OR_RETURN(
        std::string, key,
        CorrelatedApplyCacheKey(*value.Query(), &scope, ctes, value.Exists()));
    apply_key = std::move(key);
    if (auto it = rt->correlated_apply_results.find(apply_key);
        it != rt->correlated_apply_results.end()) {
      apply_res = it->second;
      rel = apply_res.get();
      ++rt->correlated_result_cache_hits;
    }
  }
  if (rel == nullptr) {
    std::shared_ptr<SelectStatement> capped;
    const SelectStatement* exec_q = value.Query().get();
    if (value.Exists()) {
      const bool needs_cap = !exec_q->HasLimit() || exec_q->Limit() > 1;
      if (needs_cap || !exec_q->OrderBy().empty()) {
        capped = std::make_shared<SelectStatement>(*exec_q);
        capped->SetOrderBy({});
        if (needs_cap) {
          capped->SetLimit(1);
        }
        exec_q = capped.get();
      }
    }
    ASSIGN_OR_RETURN(Relation, eq,
                     ExecuteQuery(context, *exec_q, &scope, ctes));
    executed = std::move(eq);
    rel = &*executed;
    if (!apply_key.empty()) {
      apply_res = std::make_shared<Relation>(std::move(*executed));
      constexpr size_t kMaxCap = size_t{32} << 20;
      const auto& b = QueryMemoryBudget::Global();
      const size_t cap =
          b.Unlimited()
              ? kMaxCap
              : std::min(kMaxCap,
                         std::max(b.Limit() / 4,
                                  std::min(b.Limit(), size_t{16} << 10)));
      const size_t est = apply_key.size() + 64;
      if (rt->correlated_apply_results.size() <
              ExecutionRuntime::kMaxCorrelatedApplyEntries &&
          est <= cap && rt->correlated_apply_bytes + est <= cap &&
          rt->correlated_apply_charge.TryAdd(est)) {
        rt->correlated_apply_bytes += est;
        rt->correlated_apply_results.emplace(apply_key, apply_res);
      }
      rel = apply_res.get();
    }
  }
  bool as_struct = value.Query()->AsStruct();
  if (!as_struct && value.Test() && value.Mode() == QuantifierMode::kIn &&
      rel->schema.ColumnCount() != 1) {
    ASSIGN_OR_RETURN(Value, probe, eval(value.Test()));
    if (probe.type != ValueType::kStruct && !LooksLikeStructJson(probe)) {
      return InvalidArg("Subquery of type IN must have only one output column");
    }
    as_struct = true;
  }
  const Schema& sub_schema = rel->schema;
  if (value.Exists()) {
    const bool exists = rel->TotalRows() > 0;
    return Value(value.Negated() ? !exists : exists);
  }
  if (value.Test()) {
    Value test;
    if (pre_test.has_value()) {
      test = std::move(*pre_test);
    } else {
      ASSIGN_OR_RETURN(Value, tv, eval(value.Test()));
      test = std::move(tv);
    }
    if (value.Mode() != QuantifierMode::kIn) {
      ASSIGN_OR_RETURN(std::vector<Value>, cands,
                       CollectProjected(*rel, as_struct, sub_schema, false));
      return TryEvaluateQuantifiedComparison(op, value.Mode(), test, cands);
    }
    const bool non_empty = rel->TotalRows() != 0;
    bool found = false, saw_null = non_empty && test.IsNull(), decided = false;
    if (non_empty && uncorrelated) {
      ASSIGN_OR_RETURN(
          bool, d,
          TryProbeUncorrelatedIn(value, expression.get(), rel, sub_schema,
                                 as_struct, test, rt, &found, &saw_null));
      decided = d;
    }
    if (non_empty && !decided) {
      Status cmp_err = Status::kSuccess;
      RETURN_IF_FAIL(rel->ForEachRow([&](const Row& row) {
        if (found || row.values_.empty() || !cmp_err.ok()) {
          return;
        }
        const Value proj = ProjectSubqueryRow(row, as_struct, &sub_schema);
        if (HaveConflictingCollations(test, proj)) {
          cmp_err = InvalidArg("Collation conflict between the IN operands");
          return;
        }
        const auto cmp = ThreeValuedEquals(test, proj);
        if (!cmp.HasValue()) {
          cmp_err = cmp.GetStatus();
        } else if (cmp.Value() < 0) {
          saw_null = true;
        } else if (cmp.Value() == 1) {
          found = true;
        }
      }));
      RETURN_IF_FAIL(cmp_err);
    }
    const Value m = found ? Value(true) : (saw_null ? Value() : Value(false));
    return (!value.Negated() || m.IsNull()) ? m : Value(!m.Truthy());
  }
  if (value.ArrayResult()) {
    ASSIGN_OR_RETURN(std::vector<Value>, elems,
                     CollectProjected(*rel, as_struct, sub_schema, true));
    std::string elem_type = value.ArrayElementSqlType();
    if (elem_type.empty()) {
      for (const Value& el : elems) {
        if (!el.IsNull()) {
          elem_type = ElementSqlTypeName(el.type);
          break;
        }
      }
      if (elem_type.empty() && sub_schema.ColumnCount() > 0) {
        elem_type = ElementSqlTypeName(sub_schema.GetColumn(0).Type());
      }
      if (elem_type.empty()) {
        elem_type = "INT64";
      }
    }
    return Value::Array(std::move(elems), std::move(elem_type));
  }
  std::optional<Row> first;
  size_t count = 0;
  RETURN_IF_FAIL(rel->ForEachRow([&](const Row& row) {
    ++count;
    if (!first) {
      first = row;
    }
  }));
  if (count > 1) {
    return InvalidArg("Scalar subquery produced more than one row");
  }
  Value scalar = (!first || first->values_.empty())
                     ? Value()
                     : ProjectSubqueryRow(*first, as_struct, &sub_schema);
  if (ctes.empty() && uncorrelated && rt != nullptr) {
    rt->uncorrelated_scalar_by_node.emplace(expression.get(), scalar);
  }
  return scalar;
}

constexpr size_t kMaxEvalDepth = 512;
thread_local size_t tls_eval_depth = 0;
struct EvalDepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  EvalDepthGuard() { ++tls_eval_depth; }
  ~EvalDepthGuard() { --tls_eval_depth; }
};

}  // namespace

Status ValidateExpressionColumnsInScope(const Expression& expression,
                                        const Schema& schema,
                                        const Scope* outer) {
  if (!expression || (outer != nullptr && outer->row == nullptr)) {
    return Status::kSuccess;
  }
  const Row dummy_row(std::vector<Value>(schema.ColumnCount()));
  const Scope dummy_scope{.row = &dummy_row, .schema = &schema, .outer = outer};
  for (const ColumnName& name : expression->TouchedColumns()) {
    if (name.name != "*" || !name.schema.empty()) {
      if (auto lookup = TryLookup(name, dummy_scope); !lookup.HasValue()) {
        return lookup.GetStatus();
      }
    }
  }
  return Status::kSuccess;
}

StatusOr<Value> TryEvaluate(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Scope& scope,
    const AggregateResultMap* aggregates, TransactionContext& context,
    const CteMap& ctes) {
  if (tls_eval_depth >= kMaxEvalDepth) {
    return Status::kInvalidArgument;
  }
  EvalDepthGuard depth_guard;
  auto eval = [&](const Expression& e) {
    return TryEvaluate(e, scope, aggregates, context, ctes);
  };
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
      const auto& v = expression->AsBinaryExpression();
      ASSIGN_OR_RETURN(Value, lhs, eval(v.Left()));
      if (v.Op() == BinaryOperation::kAnd || v.Op() == BinaryOperation::kOr) {
        if (!lhs.IsNull() &&
            (lhs.type != ValueType::kInt64 || lhs.IsUnsigned() ||
             lhs.value.int_value < 0 || lhs.value.int_value > 1)) {
          return InvalidArg(v.Op() == BinaryOperation::kAnd
                                ? "AND requires BOOL operands"
                                : "OR requires BOOL operands");
        }
        if (!lhs.IsNull() &&
            lhs.Truthy() != (v.Op() == BinaryOperation::kAnd)) {
          return Value(v.Op() == BinaryOperation::kOr);
        }
        ASSIGN_OR_RETURN(Value, rhs, eval(v.Right()));
        return TryBinary(v.Op(), lhs, rhs);
      }
      ASSIGN_OR_RETURN(Value, rhs, eval(v.Right()));
      ApplyScopeCollations(scope, v.Left().get(), v.Right().get(), &lhs, &rhs);
      return TryBinary(v.Op(), lhs, rhs);
    }
    case TypeTag::kUnaryExp: {
      const auto& v = expression->AsUnaryExpression();
      ASSIGN_OR_RETURN(Value, child, eval(v.Child()));
      return TryEvaluateUnary(v.Op(), child);
    }
    case TypeTag::kAggregateExp: {
      const AggregateResultMap* resolved = aggregates;
      for (const Scope* s = &scope; s != nullptr && resolved == nullptr;
           s = s->outer) {
        resolved = s->aggregates;
      }
      if (resolved == nullptr) {
        return InvalidArg("aggregate outside grouping");
      }
      const auto it = resolved->find(&expression->AsAggregateExpression());
      if (it == resolved->end()) {
        return InvalidArg("aggregate was not prepared");
      }
      return it->second;
    }
    case TypeTag::kCaseExp: {
      const auto& v = expression->AsCaseExpression();
      auto coerce = [&](StatusOr<Value> r) -> StatusOr<Value> {
        if (!r.HasValue()) {
          return r;
        }
        Value out = r.MoveValue();
        if (out.type == ValueType::kInt64 || out.type == ValueType::kNumeric) {
          try {
            const TypeTag t = ResolveTypeTagInScope(v, scope);
            if (t == TypeTag::kDouble || t == TypeTag::kNumeric) {
              return NormalizeBranchValue(std::move(out), t);
            }
          } catch (const std::exception&) {  // NOLINT(bugprone-empty-catch)
          }
        }
        return out;
      };
      for (const auto& [cond, res] : v.when_clauses_) {
        ASSIGN_OR_RETURN(Value, w, eval(cond));
        if (Truthy(w)) {
          return coerce(eval(res));
        }
      }
      return v.else_clause_ ? coerce(eval(v.else_clause_)) : Value();
    }
    case TypeTag::kInExp: {
      const auto& v = expression->AsInExpression();
      ASSIGN_OR_RETURN(Value, test, eval(v.child_));
      if (OptVal fast = v.TryFastProbe(test); fast.has_value()) {
        return std::move(*fast);
      }
      bool found = false, saw_null = !v.list_.empty() && test.IsNull();
      for (const Expression& item : v.list_) {
        ASSIGN_OR_RETURN(Value, cand, eval(item));
        Value eff = test;
        ApplyScopeCollations(scope, v.child_.get(), item.get(), &eff, &cand);
        if (HaveConflictingCollations(eff, cand)) {
          return InvalidArg("Collation conflict between the IN operands");
        }
        saw_null |= cand.IsNull();
        if (!eff.IsNull() && !cand.IsNull()) {
          ASSIGN_OR_RETURN(Value, eq,
                           TryBinary(BinaryOperation::kEquals, eff, cand));
          saw_null |= eq.IsNull();
          found = !eq.IsNull() && eq.Truthy();
          if (found) {
            break;
          }
        }
      }
      return found ? Value(true) : (saw_null ? Value() : Value(false));
    }
    case TypeTag::kFunctionCallExp:
      return TryEvaluateFunction(expression->AsFunctionCallExpression(), scope,
                                 aggregates, context, ctes);
    case TypeTag::kArrayExp: {
      const auto& arr = expression->AsArrayExpression();
      std::vector<Expression> evaluated;
      evaluated.reserve(arr.Elements().size());
      for (const Expression& el : arr.Elements()) {
        if (el == nullptr) {
          return InvalidArg("ARRAY element expression is null");
        }
        ASSIGN_OR_RETURN(Value, v, eval(el));
        evaluated.push_back(ConstantValueExp(v));
      }
      return ArrayExpression(std::move(evaluated), arr.ElementSqlType())
          .TryEvaluate(Row(), Schema());
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      ASSIGN_OR_RETURN(Value, val, eval(cast.Child()));
      return CastExpressionExp(ConstantValueExp(val), cast.TargetTypeName(),
                               cast.ReturnNullOnError())
          ->TryEvaluate(Row(), Schema());
    }
    case TypeTag::kQueryExp:
      return TryEvaluateQuery(expression, scope, aggregates, context, ctes);
    case TypeTag::kIntervalExp:
      return expression->TryEvaluate(Row(), Schema());
    default:
      return InvalidArg("unsupported expression type");
  }
}

Schema QualifySchema(const Schema& schema, std::string_view qualifier) {
  std::vector<Column> columns;
  columns.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    Column qualified = schema.GetColumn(i);
    const std::string& cn = qualified.Name().name;
    qualified.Name() = ColumnName(
        qualifier,
        (cn.empty() || (cn.starts_with("$expr") && schema.ColumnCount() == 1))
            ? std::string_view(qualifier)
            : std::string_view(cn));
    columns.push_back(std::move(qualified));
  }
  return {"", std::move(columns)};
}

void CollectExpressionColumns(  // NOLINT(misc-no-recursion)
    const Expression& expression, std::unordered_set<ColumnName>* columns) {
  if (!expression) {
    return;
  }
  auto touched = expression->TouchedColumns();
  columns->merge(touched);
  if (expression->Type() == TypeTag::kQueryExp) {
    CollectStatementColumns(*expression->AsQueryExpression().Query(), columns);
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectExpressionColumns(child, columns);
  }
}

void CollectStatementColumns(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, std::unordered_set<ColumnName>* columns) {
  const auto& stmt = statement;
  auto add = [&](const Expression& e) { CollectExpressionColumns(e, columns); };
  auto add_all = [&](const auto& v) {
    for (const auto& e : v) {
      add(e);
    }
  };
  auto add_q = [&](const auto& q) {
    if (q != nullptr) {
      CollectStatementColumns(*q, columns);
    }
  };
  auto add_qs = [&](const auto& v) {
    for (const auto& q : v) {
      add_q(q);
    }
  };
  for (const NamedExpression& p : stmt.SelectList()) {
    add(p.expression);
  }
  add_all(stmt.DistinctOn());
  add(stmt.WhereClause());
  add_all(stmt.GroupBy());
  add(stmt.Having());
  add(stmt.Qualify());
  for (const auto& term : stmt.OrderBy()) {
    if (term.expression && term.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = term.expression->AsColumnValue().GetColumnName();
      if (cn.schema.empty() &&
          std::ranges::any_of(stmt.SelectList(), [&](const auto& p) {
            return !p.name.empty() && IdentifierEquals(p.name, cn.name);
          })) {
        continue;
      }
    }
    add(term.expression);
  }
  for (const SelectSource& s : stmt.Sources()) {
    add(s.join_condition);
    add(s.unnest);
    if (s.sample) {
      add(s.sample->size);
      if (s.sample->repeatable_seed) {
        add(*s.sample->repeatable_seed);
      }
      add_all(s.sample->partition_by);
    }
    add_q(s.query);
  }
  for (const auto& [_, q] : stmt.WithQueries()) {
    add_q(q);
  }
  add_qs(stmt.UnionAll());
  if (const auto& tree = stmt.GetSetOperationTree(); tree != nullptr) {
    add_q(tree->first);
    add_qs(tree->branches);
  }
}

std::vector<slot_t> RequiredColumns(const SelectStatement& statement,
                                    const Schema& schema, bool ignore_star) {
  const auto& stmt = statement;
  const bool selects_star =
      !ignore_star &&
      std::ranges::any_of(stmt.SelectList(), [](const NamedExpression& p) {
        return p.expression->Type() == TypeTag::kColumnValue &&
               p.expression->AsColumnValue().GetColumnName().name == "*";
      });
  std::unordered_set<ColumnName> referenced;
  CollectStatementColumns(stmt, &referenced);
  std::unordered_set<ColumnName> expanded;
  expanded.reserve(referenced.size() * 2);
  for (const ColumnName& name : referenced) {
    expanded.insert(name);
    if (!HasDot(name)) {
      continue;
    }
    const auto parts = CombineDottedColumn(name);
    for (size_t k = 0; k + 1 < parts.size(); ++k) {
      expanded.emplace(JoinDotted(std::span(parts).first(k)), parts[k]);
      expanded.emplace("", parts[k]);
    }
  }
  std::vector<slot_t> result;
  result.reserve(schema.ColumnCount());
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& cand = schema.GetColumn(i).Name();
    const bool needed =
        selects_star || std::ranges::any_of(expanded, [&](const auto& n) {
          if (n.name == "*") {
            return false;
          }
          if (n.schema.empty() && IdentifierEquals(n.name, cand.schema)) {
            return true;
          }
          return IdentifierEquals(n.name, cand.name) &&
                 (n.schema.empty() || IdentifierEquals(n.schema, cand.schema));
        });
    const bool virtual_field =
        schema.ColumnCount() == 1 &&
        std::ranges::any_of(expanded, [&](const auto& n) {
          return (n.schema.empty() ||
                  IdentifierEquals(n.schema, cand.schema)) &&
                 !IdentifierEquals(n.name, cand.name);
        });
    if (needed || virtual_field) {
      result.push_back(i);
    }
  }
  return result;
}

Schema ProjectSchema(const Schema& schema,
                     const std::vector<slot_t>& projection) {
  std::vector<Column> columns;
  columns.reserve(projection.size());
  for (const slot_t offset : projection) {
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
  for (const slot_t column : *projection) {
    AppendInteger(key, column);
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
