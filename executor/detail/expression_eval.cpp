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
namespace rg = std::ranges;
using TT = TypeTag;
using VT = ValueType;
using BO = BinaryOperation;
using CN = ColumnName;
using Expr = Expression;
using Stmt = SelectStatement;
template <typename T>
using Opt = std::optional<T>;
using OptVal = Opt<Value>;
constexpr size_t kNpos = std::string_view::npos;

Status InvalidArg(const std::string& msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}
bool IsSpace(char c) noexcept {
  return std::isspace(static_cast<unsigned char>(c)) != 0;
}
bool HasDot(const CN& cn) noexcept {
  return cn.schema.find('.') != kNpos || cn.name.find('.') != kNpos;
}
bool HasScopeRow(const Scope* s) noexcept {
  return s->row != nullptr && s->schema != nullptr;
}
bool IsOneColVarChar(const Scope& s) noexcept {
  return s.schema->ColumnCount() == 1 && (*s.row)[0].type == VT::kVarChar;
}
ColumnLookupCache* ScopeCache(const Scope& s) noexcept {
  return s.lookup_cache != nullptr ? s.lookup_cache : active_lookup_cache;
}
bool IsTraversable(VT ct, const Value& v) noexcept {
  auto ok = [](VT t) { return t == VT::kVarChar || t == VT::kStruct; };
  return ok(ct) || (ct == VT::kNull && (v.IsNull() || ok(v.type)));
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
  if (left.type == VT::kDouble) {
    const double x = left.value.double_value, y = right.value.double_value;
    return (std::isnan(x) && std::isnan(y)) || x == y;
  }
  return left == right;
}

Value CanonicalDistinctValue(const Value& value) {
  if (CollationOf(value) == Collation::kCaseInsensitive) {
    return ApplyCollation(value, Collation::kCaseInsensitive);
  }
  if (value.type == VT::kDouble) {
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
  return rg::equal(a.values_, b.values_, DistinctValueEqual{});
}

size_t GroupKeyTransparentHash::operator()(
    const std::vector<Value>& values) const {
  uint64_t ret = 0x9e3779b97f4a7c15ULL;
  for (const auto& v : values) {
    ret = ((ret << 7) | (ret >> 57)) ^ std::hash<Value>()(v);
    ret *= 0x100000001b3ULL;
  }
  return ret;
}

bool GroupKeyTransparentEqual::operator()(const Row& a, const Row& b) const {
  return GroupKeyEqual{}(a, b);
}
bool GroupKeyTransparentEqual::operator()(const std::vector<Value>& a,
                                          const Row& b) const {
  return rg::equal(a, b.values_, DistinctValueEqual{});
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
    const CN& cn = schema.GetColumn(i).Name();
    if (IdentifierEquals(by_schema ? cn.schema : cn.name, key)) {
      out.push_back(i);
    }
  }
  return out;
}

StatusOr<int> FindColumn(const Schema& schema, const CN& name,
                         bool bare_fallback = true) {
  const bool unqual = name.schema.empty();
  int match = -1;
  bool any_qual = false;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const CN& c = schema.GetColumn(i).Name();
    any_qual |= !c.schema.empty();
    if (IdentifierEquals(c.name, name.name) &&
        (unqual || IdentifierEquals(c.schema, name.schema))) {
      if (match >= 0 && unqual) {
        return InvalidArg("ambiguous column " + name.name);
      }
      match = static_cast<int>(i);
    }
  }
  if (match >= 0) {
    return match;
  }
  const auto hits = MatchingCols(schema, name.name, unqual);
  if (!unqual && bare_fallback && !any_qual) {
    if (hits.size() > 1) {
      return InvalidArg("ambiguous column " + name.name);
    }
    if (hits.size() == 1) {
      return static_cast<int>(hits[0]);
    }
  }
  if (unqual && hits.size() == 1) {
    return static_cast<int>(hits[0]);
  }
  return -1;
}

StatusOr<int> FindColumnCached(const Schema& schema, const CN& name,
                               bool bare_fallback, ColumnLookupCache* cache) {
  if (cache == nullptr) [[unlikely]] {
    return FindColumn(schema, name, bare_fallback);
  }
  auto [it, ins] = cache->schemas[schema.LookupIdentity()].try_emplace(name);
  int& cached = bare_fallback ? it->second.fallback : it->second.strict;
  if (ins || cached == -2) [[unlikely]] {
    ASSIGN_OR_RETURN(int, idx, FindColumn(schema, name, bare_fallback));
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

bool ProtoGet(const Value& v, std::string_view k, Value* out) {
  return TryProtoTextGetField(v.value.varchar_value, k, out);
}

StatusOr<Value> ResolvePath(const Value& base,
                            std::span<const std::string> fields) {
  Value cur = base;
  for (const std::string& f : fields) {
    if (cur.IsNull()) {
      return Value();
    }
    if (cur.type == VT::kArray) {
      ASSIGN_OR_RETURN(
          Value, flat,
          FunctionCallExp(
              "get_field",
              {ConstantValueExp(cur), ConstantValueExp(Value(std::string(f)))})
              ->TryEvaluate(Row(), Schema()));
      cur = std::move(flat);
    } else if (cur.type == VT::kStruct) {
      const Value* hit = FindStructField(cur, f, true);
      if (hit == nullptr) {
        return InvalidArg("field " + f + " not found");
      }
      cur = *hit;
    } else if (cur.type != VT::kVarChar) {
      return InvalidArg("cannot access field " + f + " of a non-struct value");
    } else if (!ProtoGet(cur, f, &cur)) {
      ASSIGN_OR_RETURN(bool, ok,
                       JsonExtractField(cur.value.varchar_value, f, &cur));
      if (!ok) {
        return InvalidArg("field " + f + " not found");
      }
    }
  }
  return cur;
}

std::vector<std::string> SplitDotted(const CN& cn) {
  std::vector<std::string> out;
  auto push = [&](std::string_view s) {
    for (size_t pos = 0; !s.empty();) {
      const size_t dot = s.find('.', pos);
      out.emplace_back(s.substr(pos, dot - pos));
      if (dot == kNpos) {
        return;
      }
      pos = dot + 1;
    }
  };
  push(cn.schema);
  push(cn.name);
  return out;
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

Value ColsStruct(const Row& row, const Schema& s,
                 std::span<const size_t> cols) {
  std::vector<std::pair<std::string, Value>> flds;
  const size_t n = cols.empty() ? row.values_.size() : cols.size();
  flds.reserve(n);
  for (size_t k = 0; k < n; ++k) {
    const size_t i = cols.empty() ? k : cols[k];
    std::string key = i < s.ColumnCount() ? s.GetColumn(i).Name().name : "";
    if (key.empty()) {
      key = "f";
      AppendInteger(key, flds.size() + 1);
    }
    flds.emplace_back(std::move(key), row.values_[i]);
  }
  return Value::Struct(std::move(flds));
}

bool LooksLikeStructJson(const Value& v) {
  if (v.type != VT::kVarChar) {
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

bool JsonObjectFieldTexts(std::string_view j,
                          std::vector<std::string_view>* vals) {
  if (j.size() < 2 || j.front() != '{' || j.back() != '}') {
    return false;
  }
  size_t i = 1;
  const size_t end = j.size() - 1;
  auto ws = [&]() {
    while (i < end && IsSpace(j[i])) {
      ++i;
    }
  };
  while (i < end) {
    ws();
    if (i >= end || j[i] != '"') {
      return false;
    }
    for (++i; i < end && j[i] != '"'; i += j[i] == '\\' ? 2 : 1) {
    }
    ++i;
    ws();
    if (i >= end || j[i] != ':') {
      return false;
    }
    ++i;
    ws();
    const size_t beg = i;
    int depth = 0;
    if (i + 1 < end && j[i] == '"' && (j[i + 1] == '{' || j[i + 1] == '[')) {
      for (++i; i < end; ++i) {
        if (j[i] == '{' || j[i] == '[') {
          ++depth;
        } else if ((j[i] == '}' || j[i] == ']') && --depth == 0) {
          ++i;
          break;
        }
      }
      if (i < end && j[i] == '"') {
        ++i;
      }
    } else {
      for (bool ins = false; i < end; ++i) {
        const char c = j[i];
        if (ins) {
          if (c == '\\') {
            ++i;
          } else {
            ins = (c != '"');
          }
        } else if (c == ',' && depth == 0) {
          break;
        } else if (c == '"') {
          ins = true;
        } else {
          depth +=
              (c == '{' || c == '[') ? 1 : ((c == '}' || c == ']') ? -1 : 0);
        }
      }
      if (i == beg) {
        return false;
      }
    }
    vals->emplace_back(j.substr(beg, i - beg));
    if (i < end && j[i] == ',') {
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
  for (const Scope* c = &head; c != nullptr; c = c->outer) {
    if (!HasScopeRow(c)) {
      continue;
    }
    for (size_t i = 0; i < c->schema->ColumnCount(); ++i) {
      const auto base = SplitDotted(c->schema->GetColumn(i).Name());
      if (!base.empty() && segs.size() > base.size() &&
          std::equal(base.begin(), base.end(), segs.begin(),
                     IdentifierEquals)) {
        ASSIGN_OR_RETURN(Value, v,
                         ResolvePath((*c->row)[i], segs.subspan(base.size())));
        return OptVal(std::move(v));
      }
    }
  }
  return OptVal(std::nullopt);
}

bool TryResolveOneColProto(const Scope& cur, const CN& name, Value* out) {
  if (!HasScopeRow(&cur) || !IsOneColVarChar(cur)) {
    return false;
  }
  const std::string& phys = cur.schema->GetColumn(0).Name().schema;
  std::string_view fld = name.name;
  if (name.schema.empty()) {
    const size_t dot = fld.find('.');
    if (dot == kNpos) {
      if (!IdentifierEquals(fld, phys)) {
        return false;
      }
      *out = (*cur.row)[0];
      return true;
    }
    fld.remove_prefix(dot + 1);
  } else if (!IdentifierEquals(name.schema, phys)) {
    return false;
  }
  return ProtoGet((*cur.row)[0], fld, out);
}

}  // namespace

StatusOr<int> ThreeValuedEquals(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return -1;
  }
  if (left.type == VT::kArray && right.type == VT::kArray) {
    return ThreeValuedSeqEq(left.ArrayElements(), right.ArrayElements(),
                            [](const Value& v) { return &v; });
  }
  if (left.type == VT::kStruct && right.type == VT::kStruct) {
    return ThreeValuedSeqEq(left.StructFields(), right.StructFields(),
                            [](const auto& p) { return &p.second; });
  }
  ASSIGN_OR_RETURN(Value, eq, TryBinary(BO::kEquals, left, right));
  return eq.IsNull() ? -1 : (Truthy(eq) ? 1 : 0);
}

StatusOr<Value> TryLookup(const CN& name, const Scope& scope) {
  const bool dotted = HasDot(name);
  if (dotted) {
    if (const auto full = SplitDotted(name); full.size() >= 2) {
      ASSIGN_OR_RETURN(OptVal, hit, ResolveDottedPrefix(scope, full));
      if (hit) {
        return std::move(*hit);
      }
    }
  }
  const bool bare = name.schema.empty() && name.name.find('.') == kNpos;
  for (const bool bf : {false, true}) {
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      if (!HasScopeRow(c)) {
        continue;
      }
      if (!bf && c->using_columns != nullptr && bare) {
        const auto ms = MatchingCols(*c->schema, name.name, false);
        if (ms.size() > 1 && ContainsIdentifier(*c->using_columns, name.name)) {
          for (const size_t i : ms) {
            if (!(*c->row)[i].IsNull()) {
              return (*c->row)[i];
            }
          }
          return Value();
        }
      }
      ASSIGN_OR_RETURN(int, off,
                       FindColumnCached(*c->schema, name, bf, ScopeCache(*c)));
      if (off >= 0) {
        return (*c->row)[static_cast<size_t>(off)];
      }
    }
  }
  if (name.name == "*" && !name.schema.empty()) {
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      if (HasScopeRow(c) && IsOneColVarChar(*c) &&
          IdentifierEquals(c->schema->GetColumn(0).Name().schema,
                           name.schema)) {
        return (*c->row)[0];
      }
    }
  }
  for (const Scope* c = &scope; c != nullptr; c = c->outer) {
    Value dec;
    if (TryResolveOneColProto(*c, name, &dec)) {
      return dec;
    }
  }
  if (const auto segs = SplitDotted(name); segs.size() >= 2) {
    if (!dotted) {
      ASSIGN_OR_RETURN(OptVal, hit, ResolveDottedPrefix(scope, segs));
      if (hit) {
        return std::move(*hit);
      }
    }
    const auto flds = std::span(segs).subspan(1);
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      if (!HasScopeRow(c)) {
        continue;
      }
      if (name.schema.empty() && IsOneColVarChar(*c)) {
        Value cv;
        if (ProtoGet((*c->row)[0], flds[0], &cv)) {
          return ResolvePath(cv, flds.subspan(1));
        }
      }
      ColumnLookupCache* cache = ScopeCache(*c);
      ASSIGN_OR_RETURN(
          int, bi,
          FindColumnCached(*c->schema, CN(segs[0], segs[1]), true, cache));
      if (!name.schema.empty() && bi < 0) {
        const auto owned = MatchingCols(*c->schema, segs[0], true);
        if (owned.size() == 1 &&
            IsTraversable(c->schema->GetColumn(owned[0]).Type(),
                          (*c->row)[owned[0]])) {
          return ResolvePath((*c->row)[owned[0]], flds);
        }
      }
      for (size_t sp = segs.size(); sp-- > 0;) {
        ASSIGN_OR_RETURN(
            int, off,
            FindColumnCached(
                *c->schema, CN(JoinDotted(std::span(segs).first(sp)), segs[sp]),
                true, cache));
        if (off >= 0) {
          const auto uo = static_cast<size_t>(off);
          if (sp + 1 == segs.size() ||
              IsTraversable(c->schema->GetColumn(uo).Type(), (*c->row)[uo])) {
            return ResolvePath((*c->row)[uo], std::span(segs).subspan(sp + 1));
          }
        }
      }
      if (name.schema.empty()) {
        if (const auto owned = MatchingCols(*c->schema, segs[0], true);
            !owned.empty()) {
          return ResolvePath(c->schema->ColumnCount() == 1
                                 ? (*c->row)[owned[0]]
                                 : ColsStruct(*c->row, *c->schema, {}),
                             flds);
        }
      }
    }
  }
  if (bare && name.name != "*") {
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      if (!HasScopeRow(c) || c->no_row_alias || c->schema->ColumnCount() == 0) {
        continue;
      }
      const Schema& s = *c->schema;
      if (const auto owned = MatchingCols(s, name.name, true); !owned.empty()) {
        return (owned.size() == 1 && s.ColumnCount() == 1)
                   ? (*c->row)[owned[0]]
                   : ColsStruct(*c->row, s, owned);
      }
      bool aq = false, nc = false;
      for (size_t i = 0; i < s.ColumnCount(); ++i) {
        aq |= !s.GetColumn(i).Name().schema.empty();
        nc |= IdentifierEquals(s.GetColumn(i).Name().name, name.name);
      }
      if (aq || s.Name().empty() || !IdentifierEquals(s.Name(), name.name) ||
          nc) {
        continue;
      }
      if (IsOneColVarChar(*c)) {
        const Value& v = (*c->row)[0];
        Value fld;
        if (ProtoGet(v, name.name, &fld)) {
          return fld;
        }
        if (LooksLikeProtoText(v.value.varchar_value)) {
          return v;
        }
      }
      return ColsStruct(*c->row, s, {});
    }
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      if (!HasScopeRow(c)) {
        continue;
      }
      for (size_t i = 0; i < c->schema->ColumnCount(); ++i) {
        const Value& v = (*c->row)[i];
        if (v.type == VT::kStruct) {
          if (const Value* f = FindStructField(v, name.name, false)) {
            return *f;
          }
        } else if (v.type == VT::kVarChar &&
                   v.value.varchar_value.size() >= 2 &&
                   v.value.varchar_value.front() == '{') {
          Value fld;
          ASSIGN_OR_RETURN(
              bool, ok,
              JsonExtractField(v.value.varchar_value, name.name, &fld));
          if (ok) {
            return fld;
          }
        }
      }
    }
  }
  if (name.schema.empty() && name.name != "*") {
    for (const Scope* c = &scope; c != nullptr; c = c->outer) {
      Value fld;
      if (HasScopeRow(c) && IsOneColVarChar(*c) &&
          ProtoGet((*c->row)[0], name.name, &fld)) {
        return fld;
      }
    }
  }
  return InvalidArg("column " + name.ToString() + " not found");
}

bool Like(std::string_view value, std::string_view pattern) {
  // Lean proofs: lean/TinylambOpt/LikeSegmentChain.lean, LikeUnderscore.lean,
  // LikeShiftAnd.lean
  return EscapedLikeMatch(value, pattern);
}

StatusOr<Value> TryBinary(BO operation, const Value& left, const Value& right) {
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
  if (a.type != VT::kStruct) {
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
  if (v.type == VT::kStruct) {
    const auto& fields = v.StructFields();
    if (fields.empty()) {
      return false;
    }
    write_hdr("S", fields.size());
    for (const auto& [_, f] : fields) {
      if (f.IsCaseInsensitive() || f.Collation() != 0) {
        return false;
      }
      if (f.type == VT::kNull) {
        *has_null_field = true;
        key_out->append("N;");
      } else if (f.type == VT::kInt64 || f.type == VT::kDate) {
        if (f.type == VT::kInt64 && f.IsUnsigned()) {
          return false;
        }
        key_out->push_back(f.type == VT::kDate ? 'D' : 'I');
        AppendInteger(*key_out, f.value.int_value);
        key_out->push_back(';');
      } else if (f.type == VT::kVarChar || f.type == VT::kBytes) {
        if (f.type == VT::kVarChar &&
            (f.IsInterval() || LooksLikeStructJson(f))) {
          return false;
        }
        append_len(f.type == VT::kVarChar ? 'V' : 'B', f.value.varchar_value);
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
    raw = TrimAsciiWhitespace(raw);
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
          rg::any_of(raw.substr(pos), [](char c) {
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

StatusOr<bool> TryProbeUncorrelatedIn(bool uncorrelated,
                                      const QueryExpression& q,
                                      const void* node, const Relation* rel,
                                      const Schema& ss, bool as_struct,
                                      const Value& test, ExecutionRuntime* rt,
                                      bool* found, bool* saw_null) {
  if (!uncorrelated || rt == nullptr || test.type == VT::kArray) {
    return false;
  }
  auto [cached, ins] = rt->uncorrelated_membership_by_node.try_emplace(node);
  auto& e = cached->second;
  auto scan_build = [&](auto&& fn) -> Status {
    const Status st = rel->ForEachRow(fn);
    if (!st.ok()) {
      rt->uncorrelated_membership_by_node.erase(cached);
    }
    return st;
  };
  if (test.type == VT::kStruct) {
    if (ins || !e.struct_built || e.source_relation != rel) {
      auto clr = [&]() {
        e.struct_exact_keys.clear();
        e.struct_exact_rows.clear();
        e.struct_null_rows.clear();
      };
      e.source_relation = rel;
      e.struct_built = e.struct_hash_eligible = true;
      clr();
      e.struct_null_probe_cache.clear();
      std::unordered_set<std::string> seen_null;
      std::string rk;
      RETURN_IF_FAIL(scan_build([&](const Row& row) {
        if (!e.struct_hash_eligible || row.values_.empty()) {
          return;
        }
        const Value proj = ProjectSubqueryRow(row, as_struct, &ss);
        bool hn = false;
        const Value* sample =
            !e.struct_exact_rows.empty()
                ? &e.struct_exact_rows.front()
                : (!e.struct_null_rows.empty() ? &e.struct_null_rows.front()
                                               : nullptr);
        if (!TryExtractStructKey(proj, &rk, &hn) ||
            (sample != nullptr && !StructDomainCompatible(proj, *sample))) {
          e.struct_hash_eligible = false;
          return;
        }
        if (hn) {
          if (seen_null.insert(rk).second) {
            e.struct_null_rows.push_back(proj);
          }
        } else if (e.struct_exact_keys.insert(rk).second) {
          e.struct_exact_rows.push_back(proj);
        }
      }));
      if (!e.struct_hash_eligible) {
        clr();
      } else {
        ++rt->uncorrelated_hash_builds;
      }
    }
    std::string pk;
    bool pn = false;
    const bool dok =
        (e.struct_exact_rows.empty() ||
         StructDomainCompatible(test, e.struct_exact_rows.front())) &&
        (e.struct_null_rows.empty() ||
         StructDomainCompatible(test, e.struct_null_rows.front()));
    if (!e.struct_hash_eligible || !dok ||
        !TryExtractStructKey(test, &pk, &pn)) {
      return false;
    }
    ++rt->uncorrelated_hash_probes;
    if (!pn && e.struct_exact_keys.contains(pk)) {
      *found = true;
      return true;
    }
    if (pn) {
      if (auto it = e.struct_null_probe_cache.find(pk);
          it != e.struct_null_probe_cache.end()) {
        *saw_null = it->second;
        return true;
      }
    }
    ASSIGN_OR_RETURN(bool, hit,
                     AnyThreeValuedUnknown(test, e.struct_null_rows));
    if (!pn) {
      *saw_null |= hit;
      return true;
    }
    if (!hit) {
      ASSIGN_OR_RETURN(bool, eh,
                       AnyThreeValuedUnknown(test, e.struct_exact_rows));
      hit = eh;
    }
    if (e.struct_null_probe_cache.size() < 4096) {
      e.struct_null_probe_cache.emplace(pk, hit);
    }
    *saw_null = hit;
    return true;
  }
  auto same_dom = [](const Value& a, const Value& b) {
    return a.type == b.type && a.IsUnsigned() == b.IsUnsigned() &&
           a.Collation() == b.Collation();
  };
  if (ins || e.source_relation != rel) {
    e.values.clear();
    e.contains_null = e.has_domain = false;
    e.uniform_domain = true;
    e.domain_sample = Value();
    e.source_relation = rel;
    e.values.reserve(rel->TotalRows());
    RETURN_IF_FAIL(scan_build([&](const Row& row) {
      const Value proj = ProjectSubqueryRow(row, as_struct, &ss);
      if (proj.IsNull()) {
        e.contains_null = true;
        return;
      }
      if (!e.has_domain) {
        e.has_domain = true;
        e.domain_sample = proj;
      } else {
        e.uniform_domain &= same_dom(proj, e.domain_sample);
      }
      e.values.insert(proj);
    }));
    rt->null_aware_anti_build_contains_null |= e.contains_null && q.Negated();
    ++rt->uncorrelated_hash_builds;
  }
  const bool is_nan =
      test.type == VT::kDouble && std::isnan(test.value.double_value);
  if (is_nan || !e.uniform_domain || test.IsCaseInsensitive() ||
      (!test.IsNull() && (!e.has_domain || !same_dom(test, e.domain_sample)))) {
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
                                              bool as_struct, const Schema& ss,
                                              bool skip_empty) {
  std::vector<Value> out;
  out.reserve(rel.TotalRows());
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& row) {
    if (!skip_empty || !row.values_.empty()) {
      out.push_back(ProjectSubqueryRow(row, as_struct, &ss));
    }
  }));
  return out;
}

StatusOr<Value> TryEvaluateQuery(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Scope& scope, const AggregateResultMap* agg,
    TransactionContext& ctx, const CteMap& ctes) {
  const auto& q = expr->AsQueryExpression();
  auto eval = [&](const Expr& e) {
    return TryEvaluate(e, scope, agg, ctx, ctes);
  };
  ExecutionRuntime* rt = ctx.execution_runtime();
  if (rt != nullptr) {
    auto& ret = rt->retained_statements;
    const auto beg = ret.begin() + static_cast<ptrdiff_t>(
                                       ret.size() > 8 ? ret.size() - 8 : 0);
    if (std::find(beg, ret.end(), q.Query()) == ret.end()) {
      ret.push_back(q.Query());
    }
    if (ctes.empty() && !q.Exists() && !q.Test() && !q.ArrayResult()) {
      if (auto hit = rt->uncorrelated_scalar_by_node.find(expr.get());
          hit != rt->uncorrelated_scalar_by_node.end()) {
        ++rt->uncorrelated_cache_hits;
        return hit->second;
      }
    }
  }
  const bool has_ctes = !q.Query()->WithQueries().empty();
  const bool want_sc = !q.Exists() && !q.Test() && !q.ArrayResult();
  const BO op = q.Op();
  const bool is_rng = op == BO::kLessThan || op == BO::kLessThanEquals ||
                      op == BO::kGreaterThan || op == BO::kGreaterThanEquals;
  OptVal pre_test;
  Opt<QuantifiedProbeSpec> qspec;
  if (!has_ctes && !q.Exists() && q.Test() && !q.ArrayResult() &&
      !q.Negated() &&
      (q.Mode() == QuantifierMode::kAny || q.Mode() == QuantifierMode::kAll) &&
      is_rng &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY")) {
    ASSIGN_OR_RETURN(Value, tv, eval(q.Test()));
    pre_test = std::move(tv);
    qspec = QuantifiedProbeSpec{
        .op = op, .mode = q.Mode(), .test_value = *pre_test};
  }
  Opt<bool> exists_ans;
  OptVal scalar_ans, quant_ans;
  Status scalar_err = Status::kSuccess;
  Opt<Relation> indexed =
      has_ctes ? std::nullopt
               : ExecuteCorrelatedSingleSource(
                     ctx, *q.Query(), scope, ctes, q.Exists(), &exists_ans,
                     want_sc ? &scalar_ans : nullptr,
                     want_sc ? &scalar_err : nullptr, qspec ? &*qspec : nullptr,
                     qspec ? &quant_ans : nullptr);
  RETURN_IF_FAIL(scalar_err);
  if (exists_ans) {
    return Value(q.Negated() ? !*exists_ans : *exists_ans);
  }
  if (scalar_ans) {
    return std::move(*scalar_ans);
  }
  if (quant_ans) {
    return std::move(*quant_ans);
  }

  Opt<Relation> executed;
  const Relation* rel = indexed ? &*indexed : nullptr;
  bool unc = false;
  RelationPtr apply_res;
  std::string apply_key;
  if (rel == nullptr && !has_ctes) {
    rel = ExecuteCachedUncorrelated(ctx, *q.Query(), ctes, q.Exists());
    unc = rel != nullptr;
  }
  if (rel == nullptr && ctes.empty() && scope.row != nullptr && rt != nullptr &&
      !StatementContainsVolatileFunctionCached(rt, *q.Query())) {
    ASSIGN_OR_RETURN(
        std::string, key,
        CorrelatedApplyCacheKey(*q.Query(), &scope, ctes, q.Exists()));
    apply_key = std::move(key);
    if (auto it = rt->correlated_apply_results.find(apply_key);
        it != rt->correlated_apply_results.end()) {
      apply_res = it->second;
      rel = apply_res.get();
      ++rt->correlated_result_cache_hits;
    }
  }
  if (rel == nullptr) {
    std::shared_ptr<Stmt> capped;
    const Stmt* eq_stmt = q.Query().get();
    if (q.Exists()) {
      const bool need_cap = !eq_stmt->HasLimit() || eq_stmt->Limit() > 1;
      if (need_cap || !eq_stmt->OrderBy().empty()) {
        capped = std::make_shared<Stmt>(*eq_stmt);
        capped->SetOrderBy({});
        if (need_cap) {
          capped->SetLimit(1);
        }
        eq_stmt = capped.get();
      }
    }
    ASSIGN_OR_RETURN(Relation, eq, ExecuteQuery(ctx, *eq_stmt, &scope, ctes));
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
  bool as_struct = q.Query()->AsStruct();
  if (!as_struct && q.Test() && q.Mode() == QuantifierMode::kIn &&
      rel->schema.ColumnCount() != 1) {
    ASSIGN_OR_RETURN(Value, probe, eval(q.Test()));
    if (probe.type != VT::kStruct && !LooksLikeStructJson(probe)) {
      return InvalidArg("Subquery of type IN must have only one output column");
    }
    as_struct = true;
  }
  const Schema& ss = rel->schema;
  if (q.Exists()) {
    const bool ex = rel->TotalRows() > 0;
    return Value(q.Negated() ? !ex : ex);
  }
  if (q.Test()) {
    Value test;
    if (pre_test) {
      test = std::move(*pre_test);
    } else {
      ASSIGN_OR_RETURN(Value, tv, eval(q.Test()));
      test = std::move(tv);
    }
    if (q.Mode() != QuantifierMode::kIn) {
      ASSIGN_OR_RETURN(std::vector<Value>, cands,
                       CollectProjected(*rel, as_struct, ss, false));
      return TryEvaluateQuantifiedComparison(op, q.Mode(), test, cands);
    }
    const bool ne = rel->TotalRows() != 0;
    bool found = false, saw_null = ne && test.IsNull();
    if (ne) {
      ASSIGN_OR_RETURN(
          bool, decided,
          TryProbeUncorrelatedIn(unc, q, expr.get(), rel, ss, as_struct, test,
                                 rt, &found, &saw_null));
      if (!decided) {
        Status cmp_err = Status::kSuccess;
        RETURN_IF_FAIL(rel->ForEachRow([&](const Row& row) {
          if (found || row.values_.empty() || !cmp_err.ok()) {
            return;
          }
          const Value proj = ProjectSubqueryRow(row, as_struct, &ss);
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
    }
    const Value m = found ? Value(true) : (saw_null ? Value() : Value(false));
    return (!q.Negated() || m.IsNull()) ? m : Value(!m.Truthy());
  }
  if (q.ArrayResult()) {
    ASSIGN_OR_RETURN(std::vector<Value>, els,
                     CollectProjected(*rel, as_struct, ss, true));
    std::string et = q.ArrayElementSqlType();
    if (et.empty()) {
      const auto it =
          rg::find_if(els, [](const Value& v) { return !v.IsNull(); });
      et = it != els.end() ? ElementSqlTypeName(it->type)
                           : (ss.ColumnCount() > 0
                                  ? ElementSqlTypeName(ss.GetColumn(0).Type())
                                  : "INT64");
    }
    return Value::Array(std::move(els), std::move(et));
  }
  Opt<Row> first;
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
                     : ProjectSubqueryRow(*first, as_struct, &ss);
  if (ctes.empty() && unc && rt != nullptr) {
    rt->uncorrelated_scalar_by_node.emplace(expr.get(), scalar);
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

Status ValidateExpressionColumnsInScope(const Expr& expression,
                                        const Schema& schema,
                                        const Scope* outer) {
  if (!expression || (outer != nullptr && outer->row == nullptr)) {
    return Status::kSuccess;
  }
  const Row dummy_row(std::vector<Value>(schema.ColumnCount()));
  const Scope dummy_scope{.row = &dummy_row, .schema = &schema, .outer = outer};
  for (const CN& name : expression->TouchedColumns()) {
    if (name.name != "*" || !name.schema.empty()) {
      RETURN_IF_FAIL(TryLookup(name, dummy_scope).GetStatus());
    }
  }
  return Status::kSuccess;
}

StatusOr<Value> TryEvaluate(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Scope& scope, const AggregateResultMap* agg,
    TransactionContext& context, const CteMap& ctes) {
  if (tls_eval_depth >= kMaxEvalDepth) {
    return Status::kInvalidArgument;
  }
  EvalDepthGuard depth_guard;
  auto eval = [&](const Expr& e) {
    return TryEvaluate(e, scope, agg, context, ctes);
  };
  switch (expr->Type()) {
    case TT::kColumnValue: {
      const CN& cn = expr->AsColumnValue().GetColumnName();
      return (cn.name == "*" && cn.schema.empty()) ? Value(1)
                                                   : TryLookup(cn, scope);
    }
    case TT::kConstantValue:
      return expr->AsConstantValue().GetValue();
    case TT::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      ASSIGN_OR_RETURN(Value, l, eval(b.Left()));
      if (b.Op() == BO::kAnd || b.Op() == BO::kOr) {
        if (!l.IsNull() && (l.type != VT::kInt64 || l.IsUnsigned() ||
                            l.value.int_value < 0 || l.value.int_value > 1)) {
          return InvalidArg(b.Op() == BO::kAnd ? "AND requires BOOL operands"
                                               : "OR requires BOOL operands");
        }
        if (!l.IsNull() && l.Truthy() != (b.Op() == BO::kAnd)) {
          return Value(b.Op() == BO::kOr);
        }
        ASSIGN_OR_RETURN(Value, r, eval(b.Right()));
        return TryBinary(b.Op(), l, r);
      }
      ASSIGN_OR_RETURN(Value, r, eval(b.Right()));
      ApplyScopeCollations(scope, b.Left().get(), b.Right().get(), &l, &r);
      return TryBinary(b.Op(), l, r);
    }
    case TT::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      ASSIGN_OR_RETURN(Value, c, eval(u.Child()));
      return TryEvaluateUnary(u.Op(), c);
    }
    case TT::kAggregateExp: {
      const AggregateResultMap* res = agg;
      for (const Scope* s = &scope; s != nullptr && res == nullptr;
           s = s->outer) {
        res = s->aggregates;
      }
      if (res == nullptr) {
        return InvalidArg("aggregate outside grouping");
      }
      const auto it = res->find(&expr->AsAggregateExpression());
      return it == res->end() ? InvalidArg("aggregate was not prepared")
                              : StatusOr<Value>(it->second);
    }
    case TT::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      auto coerce = [&](StatusOr<Value> r) -> StatusOr<Value> {
        if (!r.HasValue()) {
          return r;
        }
        Value out = r.MoveValue();
        if (out.type == VT::kInt64 || out.type == VT::kNumeric) {
          try {
            const TT t = ResolveTypeTagInScope(c, scope);
            if (t == TT::kDouble || t == TT::kNumeric) {
              return NormalizeBranchValue(std::move(out), t);
            }
          } catch (const std::exception&) {  // NOLINT(bugprone-empty-catch)
          }
        }
        return out;
      };
      for (const auto& [cond, res] : c.when_clauses_) {
        ASSIGN_OR_RETURN(Value, w, eval(cond));
        if (Truthy(w)) {
          return coerce(eval(res));
        }
      }
      return c.else_clause_ ? coerce(eval(c.else_clause_)) : Value();
    }
    case TT::kInExp: {
      const auto& in = expr->AsInExpression();
      ASSIGN_OR_RETURN(Value, test, eval(in.child_));
      if (OptVal fast = in.TryFastProbe(test)) {
        return std::move(*fast);
      }
      bool found = false, saw_null = !in.list_.empty() && test.IsNull();
      for (const Expr& item : in.list_) {
        ASSIGN_OR_RETURN(Value, cand, eval(item));
        Value eff = test;
        ApplyScopeCollations(scope, in.child_.get(), item.get(), &eff, &cand);
        if (HaveConflictingCollations(eff, cand)) {
          return InvalidArg("Collation conflict between the IN operands");
        }
        saw_null |= cand.IsNull();
        if (!eff.IsNull() && !cand.IsNull()) {
          ASSIGN_OR_RETURN(Value, eq, TryBinary(BO::kEquals, eff, cand));
          saw_null |= eq.IsNull();
          found = !eq.IsNull() && eq.Truthy();
          if (found) {
            break;
          }
        }
      }
      return found ? Value(true) : (saw_null ? Value() : Value(false));
    }
    case TT::kFunctionCallExp:
      return TryEvaluateFunction(expr->AsFunctionCallExpression(), scope, agg,
                                 context, ctes);
    case TT::kArrayExp: {
      const auto& arr = expr->AsArrayExpression();
      std::vector<Expr> els;
      els.reserve(arr.Elements().size());
      for (const Expr& el : arr.Elements()) {
        if (el == nullptr) {
          return InvalidArg("ARRAY element expression is null");
        }
        ASSIGN_OR_RETURN(Value, v, eval(el));
        els.push_back(ConstantValueExp(v));
      }
      return ArrayExpression(std::move(els), arr.ElementSqlType())
          .TryEvaluate(Row(), Schema());
    }
    case TT::kCastExp: {
      const auto& cast = expr->AsCastExpression();
      ASSIGN_OR_RETURN(Value, v, eval(cast.Child()));
      return CastExpressionExp(ConstantValueExp(v), cast.TargetTypeName(),
                               cast.ReturnNullOnError())
          ->TryEvaluate(Row(), Schema());
    }
    case TT::kQueryExp:
      return TryEvaluateQuery(expr, scope, agg, context, ctes);
    case TT::kIntervalExp:
      return expr->TryEvaluate(Row(), Schema());
    default:
      return InvalidArg("unsupported expression type");
  }
}

Schema QualifySchema(const Schema& schema, std::string_view qual) {
  std::vector<Column> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    Column q = schema.GetColumn(i);
    const std::string& cn = q.Name().name;
    q.Name() = CN(qual, (cn.empty() ||
                         (cn.starts_with("$expr") && schema.ColumnCount() == 1))
                            ? qual
                            : std::string_view(cn));
    cols.push_back(std::move(q));
  }
  return {"", std::move(cols)};
}

void CollectExpressionColumns(  // NOLINT(misc-no-recursion)
    const Expr& expr, std::unordered_set<CN>* columns) {
  if (!expr) {
    return;
  }
  auto touched = expr->TouchedColumns();
  columns->merge(touched);
  if (expr->Type() == TT::kQueryExp) {
    CollectStatementColumns(*expr->AsQueryExpression().Query(), columns);
    return;
  }
  for (const Expr& child : ExpressionChildren(expr)) {
    CollectExpressionColumns(child, columns);
  }
}

void CollectStatementColumns(  // NOLINT(misc-no-recursion)
    const Stmt& statement, std::unordered_set<CN>* columns) {
  auto add = [&](const Expr& e) { CollectExpressionColumns(e, columns); };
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
  for (const NamedExpression& p : statement.SelectList()) {
    add(p.expression);
  }
  add_all(statement.DistinctOn());
  add(statement.WhereClause());
  add_all(statement.GroupBy());
  add(statement.Having());
  add(statement.Qualify());
  for (const auto& term : statement.OrderBy()) {
    if (term.expression && term.expression->Type() == TT::kColumnValue) {
      const CN& cn = term.expression->AsColumnValue().GetColumnName();
      if (cn.schema.empty() &&
          rg::any_of(statement.SelectList(), [&](const auto& p) {
            return !p.name.empty() && IdentifierEquals(p.name, cn.name);
          })) {
        continue;
      }
    }
    add(term.expression);
  }
  for (const SelectSource& s : statement.Sources()) {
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
  for (const auto& [_, q] : statement.WithQueries()) {
    add_q(q);
  }
  add_qs(statement.UnionAll());
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    add_q(tree->first);
    add_qs(tree->branches);
  }
}

std::vector<slot_t> RequiredColumns(const Stmt& statement, const Schema& schema,
                                    bool ignore_star) {
  const bool star =
      !ignore_star &&
      rg::any_of(statement.SelectList(), [](const NamedExpression& p) {
        return p.expression->Type() == TT::kColumnValue &&
               p.expression->AsColumnValue().GetColumnName().name == "*";
      });
  std::unordered_set<CN> ref, exp;
  CollectStatementColumns(statement, &ref);
  exp.reserve(ref.size() * 2);
  for (const CN& cn : ref) {
    exp.insert(cn);
    if (HasDot(cn)) {
      const auto parts = SplitDotted(cn);
      for (size_t k = 0; k + 1 < parts.size(); ++k) {
        exp.emplace(JoinDotted(std::span(parts).first(k)), parts[k]);
        exp.emplace("", parts[k]);
      }
    }
  }
  std::vector<slot_t> out;
  out.reserve(schema.ColumnCount());
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const CN& cand = schema.GetColumn(i).Name();
    const bool need =
        star || rg::any_of(exp, [&](const auto& n) {
          return n.name != "*" &&
                 ((n.schema.empty() && IdentifierEquals(n.name, cand.schema)) ||
                  (IdentifierEquals(n.name, cand.name) &&
                   (n.schema.empty() ||
                    IdentifierEquals(n.schema, cand.schema))));
        });
    const bool vf =
        schema.ColumnCount() == 1 && rg::any_of(exp, [&](const auto& n) {
          return (n.schema.empty() ||
                  IdentifierEquals(n.schema, cand.schema)) &&
                 !IdentifierEquals(n.name, cand.name);
        });
    if (need || vf) {
      out.push_back(i);
    }
  }
  return out;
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

VT ValueTypeOf(const Value& value) { return value.type; }

std::string ProjectionName(const NamedExpression& projection, size_t index) {
  if (!projection.name.empty()) {
    return projection.name;
  }
  if (projection.expression->Type() == TT::kColumnValue) {
    return projection.expression->AsColumnValue().GetColumnName().name;
  }
  return "$expr" + IntegerToString(index);
}

}  // namespace tinylamb::relational_detail
