/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/column.hpp"

#include <algorithm>
#include <bit>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <functional>
#include <limits>
#include <ostream>
#include <string>
#include <utility>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/hash.hpp"
#include "common/string_util.hpp"
#include "type/numeric.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

using NK = DeclaredNumericKind;
using VT = ValueType;

constexpr bool IsValidIntBits(uint8_t b) noexcept {
  return b == 8 || b == 16 || b == 32 || b == 64;
}

std::string FormatSizedType(const char* base, uint64_t len) {
  return len > 0 ? std::string(base) + "(" + std::to_string(len) + ")" : base;
}

Status InvArg(std::string msg) {
  return StatusError(StatusCode::kInvalidArgument, std::move(msg));
}

Status OutOfRange(const std::string& type_name, const std::string& col,
                  double d) {
  return StatusError(
      StatusCode::kIsInfinity,
      type_name + " out of range for column " + col + ": " + std::to_string(d));
}

}  // namespace

CivilKind CivilKindForSqlType(std::string_view name) {
  if (IdentifierEquals(name, "DATETIME")) return CivilKind::kDatetime;
  if (IdentifierEquals(name, "TIME")) return CivilKind::kTime;
  return CivilKind::kNone;
}

Column::Column(ColumnName name, ValueType type, Constraint cst, uint8_t scale)
    : col_name_(std::move(name)),
      type_(type),
      numeric_kind_(type == VT::kNumeric ? NK::kNumeric : NK::kNone),
      constraint_(std::move(cst)),
      scale_(scale) {}
Column::Column(std::string_view name, ValueType type, Constraint cst,
               uint8_t scale)
    : Column(ColumnName(name), type, std::move(cst), scale) {}

std::ostream& operator<<(std::ostream& o, const Column& c) {
  o << c.col_name_;
  if (c.type_ != ValueType::kNull) {
    o << ": "
      << (c.HasNestedType() ? c.RuntimeSqlTypeName()
                            : std::string(ValueTypeToString(c.type_)));
  }
  if (!c.constraint_.IsNothing()) {
    o << "(" << c.constraint_ << ")";
  }
  if (c.not_null_ && c.constraint_.ctype != Constraint::kNotNull &&
      c.constraint_.ctype != Constraint::kPrimaryKey) {
    o << "(NOT NULL)";
  }
  if (c.default_value_.has_value()) {
    o << "(DEFAULT " << *c.default_value_ << ")";
  }
  return o;
}

bool Column::IntegerValueFits(const Value& value) const {
  if (type_ != VT::kInt64 || value.IsNull() || value.type != VT::kInt64) {
    return true;
  }
  if (!IsValidIntBits(integer_bits_)) {
    return false;
  }
  const int64_t n = value.value.int_value;
  if (unsigned_) {
    return (value.IsUnsigned() || n >= 0) &&
           (integer_bits_ == 64 ||
            static_cast<uint64_t>(n) < (uint64_t{1} << integer_bits_));
  }
  const uint64_t max = (uint64_t{1} << (integer_bits_ - 1)) - 1;
  return value.IsUnsigned() ? std::bit_cast<uint64_t>(n) <= max
                            : (n >= -static_cast<int64_t>(max) - 1 &&
                               std::cmp_less_equal(n, max));
}

Column Column::Projected(ColumnName name) const {
  Column out = *this;
  out.col_name_ = std::move(name);
  out.not_null_ = false;
  out.default_value_.reset();
  out.constraint_ = Constraint();
  out.hint_ = AccessHint::kUnknown;
  return out;
}

const std::vector<Column>& Column::NestedColumns() const {
  static const std::vector<Column> kNone;
  return nested_ != nullptr ? *nested_ : kNone;
}

Status Column::SetNestedColumns(std::vector<Column> children) {
  const bool ok = type_ == VT::kArray
                      ? children.size() == 1 &&
                            children[0].type_ != VT::kArray &&
                            children[0].col_name_.name.empty()
                      : type_ == VT::kStruct && !children.empty() &&
                            children.size() <= kMaxStructColumnFields;
  if (!ok) {
    return InvArg("invalid element types for column " + col_name_.name);
  }
  nested_ = std::make_shared<const std::vector<Column>>(std::move(children));
  return Status::kSuccess;
}

bool Column::NestedEqual(const Column& rhs) const {
  if (nested_ == rhs.nested_) {
    return true;
  }
  return nested_ != nullptr && rhs.nested_ != nullptr &&
         *nested_ == *rhs.nested_;
}

std::string Column::RuntimeSqlTypeName() const {
  switch (type_) {
    case VT::kInt64:
      return is_bool_
                 ? "BOOL"
                 : (unsigned_ ? "UINT" : "INT") + std::to_string(integer_bits_);
    case VT::kDouble:
      return numeric_kind_ == NK::kFloat32 ? "FLOAT32" : "FLOAT64";
    case VT::kNumeric:
      return numeric_kind_ == NK::kBigNumeric ? "BIGNUMERIC" : "NUMERIC";
    case VT::kVarChar:
      return interval_                                ? "INTERVAL"
             : text_domain_ == TextDomain::kTimestamp ? "TIMESTAMP"
             : civil_kind_ == CivilKind::kDatetime    ? "DATETIME"
             : civil_kind_ == CivilKind::kTime        ? "TIME"
                                                      : "STRING";
    case VT::kBytes:
      return "BYTES";
    case VT::kDate:
      return "DATE";
    case VT::kTimestamp:
      return "TIMESTAMP";
    case VT::kDatetime:
      return "DATETIME";
    case VT::kTime:
      return "TIME";
    case VT::kInterval:
      return "INTERVAL";
    case VT::kArray:
      return "ARRAY<" +
             (HasNestedType() ? NestedColumns()[0].RuntimeSqlTypeName()
                              : std::string("INT64")) +
             ">";
    case VT::kStruct: {
      std::string out = "STRUCT<";
      for (size_t i = 0; i < NestedColumns().size(); ++i) {
        out += (i == 0 ? "" : ", ") + NestedColumns()[i].RuntimeSqlTypeName();
      }
      return out + ">";
    }
    default:
      return "STRING";
  }
}

namespace {

// Reads engine type names for Column::OfRuntimeSqlTypeName.
class RuntimeTypeReader {
 public:
  explicit RuntimeTypeReader(std::string_view text) : text_(text) {}
  std::optional<Column> Whole() {
    auto c = Type(0);
    Space();
    return pos_ == text_.size() ? c : std::nullopt;
  }

 private:
  void Space() {
    while (pos_ < text_.size() && text_[pos_] == ' ') {
      ++pos_;
    }
  }
  bool Take(char c) {
    Space();
    const bool hit = pos_ < text_.size() && text_[pos_] == c;
    pos_ += hit ? 1 : 0;
    return hit;
  }
  std::string Word() {
    Space();
    const size_t from = pos_;
    while (pos_ < text_.size() &&
           (std::isalnum(static_cast<unsigned char>(text_[pos_])) != 0 ||
            text_[pos_] == '_')) {
      ++pos_;
    }
    return std::string(text_.substr(from, pos_ - from));
  }
  // Skips "(3)" or "(10, 2)" after a type word.
  bool SkipParameters() {
    if (!Take('(')) {
      return true;
    }
    while (pos_ < text_.size() && text_[pos_] != ')') {
      ++pos_;
    }
    return Take(')');
  }
  std::optional<Column> Type(size_t depth) { return Named(Word(), depth); }
  std::optional<Column> Named(std::string word, size_t depth) {
    if (depth + 1 >= Column::kMaxNestingDepth) {
      return std::nullopt;
    }
    std::ranges::transform(word, word.begin(), [](unsigned char c) {
      return static_cast<char>(std::toupper(c));
    });
    if (word == "ARRAY" || word == "STRUCT") {
      const bool is_array = word == "ARRAY";
      if (!Take('<')) {
        return std::nullopt;
      }
      std::vector<Column> parts;
      while (!Take('>')) {
        if (!parts.empty() && !Take(',')) {
          return std::nullopt;
        }
        // STRUCT fields read `name TYPE` or `TYPE`.
        std::string word1 = Word();
        const size_t after = pos_;
        std::string name;
        if (!is_array) {
          std::string word2 = Word();
          if (word2.empty()) {
            pos_ = after;
          } else {
            name = std::move(word1);
            word1 = std::move(word2);
          }
        }
        auto part = Named(std::move(word1), depth + 1);
        if (!part) {
          return std::nullopt;
        }
        part->Name().name = std::move(name);
        parts.push_back(std::move(*part));
      }
      Column c("", is_array ? VT::kArray : VT::kStruct);
      if (c.SetNestedColumns(std::move(parts)) != Status::kSuccess) {
        return std::nullopt;
      }
      return c;
    }
    if (!SkipParameters()) {
      return std::nullopt;
    }
    return Scalar(word);
  }
  static std::optional<Column> Scalar(const std::string& w) {
    Column c("", VT::kInt64);
    if (w == "BOOL") {
      c.SetBool(true);
    } else if ((w.starts_with("INT") && w != "INTERVAL") ||
               w.starts_with("UINT")) {
      const bool u = w.starts_with("U");
      const std::string bits = w.substr(u ? 4 : 3);
      if (bits != "8" && bits != "16" && bits != "32" && bits != "64") {
        return std::nullopt;
      }
      c.SetIntegerBits(static_cast<uint8_t>(std::stoi(bits)));
      c.SetUnsigned(u);
    } else if (w == "FLOAT64" || w == "DOUBLE" || w == "FLOAT32" ||
               w == "FLOAT") {
      c.SetType(VT::kDouble);
      if (w == "FLOAT32" || w == "FLOAT") {
        c.SetDeclaredNumericKind(NK::kFloat32);
      }
    } else if (w == "NUMERIC" || w == "BIGNUMERIC") {
      c.SetType(VT::kNumeric);
      c.SetDeclaredNumericKind(w == "NUMERIC" ? NK::kNumeric : NK::kBigNumeric);
    } else if (w == "STRING" || w == "TIMESTAMP" || w == "DATETIME" ||
               w == "TIME" || w == "INTERVAL") {
      // B.2a keeps legacy VARCHAR+tag mapping so CTAS/nested-type callers do
      // not emit native temporal ValueTypes before B.2b consumers land; flip to
      // kTimestamp/kDatetime/kTime/kInterval with B.2b/B.2c.
      c.SetType(VT::kVarChar);
      c.SetInterval(w == "INTERVAL");
      c.SetTextDomain(w == "TIMESTAMP" ? TextDomain::kTimestamp
                      : w == "STRING"  ? TextDomain::kString
                                       : TextDomain::kUnspecified);
      c.SetCivilKind(CivilKindForSqlType(w));
    } else if (w == "BYTES") {
      c.SetType(VT::kBytes);
    } else if (w == "DATE") {
      c.SetType(VT::kDate);
    } else {
      return std::nullopt;
    }
    return c;
  }

  std::string_view text_;
  size_t pos_{0};
};

}  // namespace

std::optional<Column> Column::OfRuntimeSqlTypeName(std::string_view name) {
  return RuntimeTypeReader(name).Whole();
}

std::string Column::CastTargetTypeName() const {
  switch (type_) {
    case VT::kInt64:
      return (unsigned_ ? "UINT" : "INT") + std::to_string(integer_bits_);
    case VT::kDouble:
      if (numeric_kind_ == NK::kFloat32 || numeric_kind_ == NK::kNone) {
        return numeric_kind_ == NK::kFloat32 ? "FLOAT32" : "FLOAT64";
      }
      [[fallthrough]];
    case VT::kNumeric: {
      const bool big = numeric_kind_ == NK::kBigNumeric;
      const char* base = big ? "BIGNUMERIC" : "NUMERIC";
      if (numeric_precision_ == 0 && (!big || !HasNumericScale())) {
        return base;
      }
      const std::string p =
          numeric_precision_ == 0 ? "MAX" : std::to_string(numeric_precision_);
      return std::string(base) + "(" + p + "," +
             std::to_string(numeric_scale_) + ")";
    }
    case VT::kVarChar:
      if (interval_ || text_domain_ == TextDomain::kTimestamp ||
          civil_kind_ != CivilKind::kNone)
        return RuntimeSqlTypeName();
      return FormatSizedType("STRING", max_length_);
    case VT::kBytes:
      return FormatSizedType(IsVector() ? "VECTOR" : "BYTES", max_length_);
    case VT::kDate:
      return "DATE";
    case VT::kTimestamp:
    case VT::kDatetime:
    case VT::kTime:
    case VT::kInterval:
    case VT::kArray:
    case VT::kStruct:
      return RuntimeSqlTypeName();
    default:
      return "STRING";
  }
}

namespace {

// Coerces one element or field to its declared column, as INSERT does for a
// top-level value: DATE text is parsed and any other type mismatch fails.
Status CoercePart(const Column& part, const std::string& owner, Value* v) {
  if (!v->IsNull() && part.Type() == VT::kDate && v->type == VT::kVarChar) {
    StatusOr<Value> parsed = Value::TryDate(v->value.varchar_value);
    if (!parsed.HasValue()) {
      return InvArg("invalid DATE value in column " + owner);
    }
    *v = parsed.MoveValue();
  }
  if (Status st = part.ValidateAndCoerceValue(v); !st.ok()) {
    // Repeat under the owning column's name so the message names it.
    Column named = part;
    named.Name().name = owner;
    Status again = named.ValidateAndCoerceValue(v);
    return again.ok() ? st : again;
  }
  if (!v->IsNull() && v->type != part.Type()) {
    return InvArg("cannot coerce " + std::string(ValueTypeToString(v->type)) +
                  " to " + part.RuntimeSqlTypeName() + " in column " + owner);
  }
  return Status::kSuccess;
}

}  // namespace

Status Column::CoerceNestedValue(Value* value) const {
  const std::string what = RuntimeSqlTypeName();
  if (value->type != type_) {
    return InvArg("cannot coerce " +
                  std::string(ValueTypeToString(value->type)) + " to " + what +
                  " for column " + col_name_.name);
  }
  const std::vector<Column>& kids = *nested_;
  if (type_ == VT::kArray) {
    std::vector<Value> elems = value->ArrayElements();
    for (Value& e : elems) {
      RETURN_IF_FAIL(CoercePart(kids[0], col_name_.name, &e));
    }
    *value = Value::Array(std::move(elems), kids[0].RuntimeSqlTypeName());
    return Status::kSuccess;
  }
  const auto& fields = value->StructFields();
  if (fields.size() != kids.size()) {
    return InvArg("cannot coerce a STRUCT with " +
                  std::to_string(fields.size()) + " fields to " + what +
                  " for column " + col_name_.name);
  }
  std::vector<std::pair<std::string, Value>> out;
  out.reserve(kids.size());
  for (size_t i = 0; i < kids.size(); ++i) {
    Value f = fields[i].second;
    RETURN_IF_FAIL(CoercePart(kids[i], col_name_.name, &f));
    out.emplace_back(kids[i].col_name_.name, std::move(f));
  }
  *value = Value::Struct(std::move(out));
  return Status::kSuccess;
}

Status Column::ValidateAndCoerceValue(Value* value) const {
  if (value == nullptr || value->IsNull()) {
    return Status::kSuccess;
  }
  if (HasNestedType()) {
    return CoerceNestedValue(value);
  }
  if (IsVector()) {
    if (value->IsVector()) {
      uint16_t dim = 0;
      RETURN_IF_FAIL(PeekVectorDimension(value->value.varchar_value, &dim));
      return dim == VectorDimension()
                 ? Status::kSuccess
                 : InvArg("vector dimension mismatch for column " +
                          col_name_.name + ": expected " +
                          std::to_string(VectorDimension()) + ", got " +
                          std::to_string(dim));
    }
    if (value->type == VT::kVarChar && !value->IsInterval()) {
      std::string payload;
      RETURN_IF_FAIL(ParseVectorText(value->value.varchar_value,
                                     VectorDimension(), &payload));
      *value = Value::VectorFromPayload(payload);
      return Status::kSuccess;
    }
    return InvArg("VECTOR column requires a VECTOR value for column " +
                  col_name_.name);
  }
  if (type_ == VT::kInt64 && value->type == VT::kInt64) {
    if (!IntegerValueFits(*value)) {
      return StatusError(StatusCode::kIsInfinity,
                         "integer out of range for column " + col_name_.name);
    }
    if (unsigned_) {
      value->SetUnsigned();
    }
    return Status::kSuccess;
  }
  if (type_ == VT::kNumeric) {
    using N = Numeric128;
    const bool has_s = HasNumericScale();
    const bool def = numeric_precision_ == 0 && (!has_s || numeric_scale_ == 0);
    const uint8_t p =
        (numeric_precision_ == 0 || numeric_precision_ > N::kMaxPrecision)
            ? N::kDefaultPrecision
            : numeric_precision_;
    const uint8_t s =
        def ? N::kDefaultScale
            : std::min(has_s ? numeric_scale_ : N::kDefaultScale, p);
    const auto& v = value->value;
    ASSIGN_OR_RETURN(
        N, num,
        value->type == VT::kNumeric ? v.numeric_value.Rescale(p, s)
        : value->type == VT::kInt64
            ? (value->IsUnsigned()
                   ? N::TryFromUint64(static_cast<uint64_t>(v.int_value), p, s)
                   : N::TryFromInt64(v.int_value, p, s))
        : value->type == VT::kDouble ? N::FromDouble(v.double_value, p, s)
        : (value->type == VT::kVarChar && !value->IsInterval())
            ? N::Parse(v.varchar_value, p, s)
            : StatusOr<N>(InvArg("cannot coerce " +
                                 std::string(ValueTypeToString(value->type)) +
                                 " to " + CastTargetTypeName() +
                                 " for column " + col_name_.name)));
    *value = Value::Numeric(num);
    return Status::kSuccess;
  }
  if (type_ == VT::kDouble) {
    if (value->type == VT::kInt64) {
      const int64_t iv = value->value.int_value;
      *value = Value(value->IsUnsigned()
                         ? static_cast<double>(static_cast<uint64_t>(iv))
                         : static_cast<double>(iv));
    }
    if (value->type != VT::kDouble || numeric_kind_ == NK::kNone) {
      return Status::kSuccess;
    }
    const double d = value->value.double_value;
    if (numeric_kind_ == NK::kFloat32) {
      if (std::isfinite(d)) {
        if (d > std::numeric_limits<float>::max() ||
            d < std::numeric_limits<float>::lowest()) {
          return OutOfRange("FLOAT32", col_name_.name, d);
        }
        *value = Value(static_cast<double>(static_cast<float>(d)));
      }
      return Status::kSuccess;
    }
    if (!std::isfinite(d)) {
      return StatusError(
          StatusCode::kIsInfinity,
          std::string(numeric_kind_ == NK::kNumeric ? "NUMERIC"
                                                    : "BIGNUMERIC") +
              " does not support NaN or Infinity");
    }
    double rounded = d;
    if (HasNumericScale()) {
      const double f = std::pow(10.0, static_cast<double>(numeric_scale_));
      if (std::isfinite(d * f)) {
        rounded = std::round(d * f) / f;
      }
    }
    rounded = rounded == 0.0 ? 0.0 : rounded;
    const uint8_t sc = HasNumericScale() ? numeric_scale_ : 0;
    if (numeric_precision_ > 0
            ? std::fabs(rounded) >=
                  std::pow(10.0, static_cast<double>(numeric_precision_ - sc))
            : (numeric_kind_ == NK::kNumeric && std::fabs(rounded) >= 1e29)) {
      return OutOfRange(CastTargetTypeName(), col_name_.name, d);
    }
    *value = Value(rounded);
    return Status::kSuccess;
  }
  if (type_ == VT::kVarChar && value->type == VT::kStruct) {
    *value = Value(value->AsString());
  }
  if (type_ == VT::kVarChar && value->type == VT::kVarChar &&
      !value->IsInterval() && !IsValidUtf8Text(value->value.varchar_value)) {
    return InvArg("invalid UTF-8 string for column " + col_name_.name);
  }
  if ((type_ == VT::kVarChar || type_ == VT::kBytes) && max_length_ > 0 &&
      value->type == type_) {
    const bool is_str = type_ == VT::kVarChar;
    const size_t len = is_str ? fulltext::UnitCount(value->value.varchar_value)
                              : value->value.varchar_value.size();
    if (len > max_length_) {
      return InvArg(FormatSizedType(is_str ? "STRING" : "BYTES", max_length_) +
                    " has maximum length " + std::to_string(max_length_) +
                    " but got a value with length " + std::to_string(len));
    }
  }
  return Status::kSuccess;
}

Encoder& operator<<(Encoder& a, const Column& c) {
  const auto flags = static_cast<uint8_t>(
      (c.unsigned_ ? 0x01U : 0U) | (c.interval_ ? 0x02U : 0U) |
      ((static_cast<uint8_t>(c.text_domain_) & 0x03U) << 2U) |
      ((c.collation_ & 0x03U) << 4U) |
      ((static_cast<uint8_t>(c.numeric_kind_) & 0x03U) << 6U));
  const auto attr_flags = static_cast<uint8_t>(
      (c.not_null_ ? 0x01U : 0U) | (c.default_value_.has_value() ? 0x02U : 0U) |
      (c.is_vector_ ? 0x04U : 0U) | (c.is_bool_ ? 0x08U : 0U) |
      ((static_cast<uint8_t>(c.civil_kind_) & 0x03U) << 4U) |
      (c.HasNestedType() ? 0x40U : 0U) |
      ((c.type_ == VT::kArray || c.type_ == VT::kStruct) ? 0x80U : 0U));
  a << c.col_name_ << static_cast<uint8_t>(c.type_) << flags << c.integer_bits_
    << c.max_length_ << c.numeric_precision_ << c.numeric_scale_
    << c.constraint_ << attr_flags;
  if (c.default_value_.has_value()) {
    a << *c.default_value_;
  }
  if (c.HasNestedType()) {
    a << static_cast<uint32_t>(c.nested_->size());
    for (const Column& child : *c.nested_) {
      a << child;
    }
  }
  return a;
}

Decoder& operator>>(Decoder& e, Column& c) { return DecodeColumnAt(e, c, 0); }

Decoder& DecodeColumnAt(Decoder& e, Column& c, size_t depth) {
  uint8_t raw_type = 0, flags = 0, prec = 0, attr = 0;
  uint8_t scale = Column::kUnspecifiedNumericScale;
  c.SetType(VT::kNull);
  e >> c.col_name_ >> raw_type >> flags >> c.integer_bits_ >> c.max_length_ >>
      prec >> scale >> c.constraint_ >> attr;
  c.default_value_.reset();
  if ((attr & 0x02U) != 0U) {
    Value v;
    e >> v;
    c.SetDefaultValue(std::move(v));
  }
  std::vector<Column> children;
  if ((attr & 0x40U) != 0U) {
    uint32_t count = 0;
    e >> count;
    const bool fits = depth + 1 < Column::kMaxNestingDepth && count > 0 &&
                      count <= (raw_type == static_cast<uint8_t>(VT::kArray)
                                    ? 1U
                                    : Column::kMaxStructColumnFields);
    if (!fits) {
      e.Fail();
    }
    for (uint32_t i = 0; fits && i < count && !e.Failed(); ++i) {
      Column child;
      DecodeColumnAt(e, child, depth + 1);
      children.push_back(std::move(child));
    }
  }
  const auto td = static_cast<uint8_t>((flags >> 2U) & 0x03U);
  c.type_ = static_cast<VT>(raw_type);
  c.unsigned_ = (flags & 0x01U) != 0U;
  c.interval_ = (flags & 0x02U) != 0U;
  c.text_domain_ = static_cast<TextDomain>(td);
  c.collation_ = static_cast<uint8_t>((flags >> 4U) & 0x03U);
  c.numeric_kind_ = static_cast<NK>((flags >> 6U) & 0x03U);
  c.not_null_ = (attr & 0x01U) != 0U;
  c.is_vector_ = (attr & 0x04U) != 0U;
  c.is_bool_ = (attr & 0x08U) != 0U;
  const auto civil = static_cast<uint8_t>((attr >> 4U) & 3U);
  c.civil_kind_ = static_cast<CivilKind>(civil);
  c.SetNumericParameters(prec, scale);
  const bool is_int = c.type_ == VT::kInt64, is_var = c.type_ == VT::kVarChar,
             is_bytes = c.type_ == VT::kBytes, is_num = c.type_ == VT::kNumeric,
             plain_var = is_var && !c.interval_;
  bool valid =
      raw_type <= static_cast<uint8_t>(kMaxValueType) &&
      (!c.unsigned_ || is_int) && (!c.interval_ || is_var) && td <= 2 &&
      c.collation_ <= 2 && (plain_var || (td == 0 && c.collation_ == 0)) &&
      (c.numeric_kind_ == NK::kNone || c.type_ == VT::kDouble || is_num) &&
      (!is_num || c.numeric_kind_ != NK::kFloat32) &&
      (is_int ? IsValidIntBits(c.integer_bits_) : c.integer_bits_ == 64) &&
      (c.max_length_ == 0 || is_bytes ||
       (plain_var && c.text_domain_ != TextDomain::kTimestamp)) &&
      c.numeric_precision_ == prec && c.numeric_scale_ == scale &&
      ((attr & 0x80U) != 0U) ==
          (c.type_ == VT::kArray || c.type_ == VT::kStruct) &&
      !e.Failed() &&
      (civil == 0 ||
       (civil <= 2 && plain_var && c.text_domain_ != TextDomain::kTimestamp)) &&
      (!c.is_vector_ || (is_bytes && c.max_length_ > 0 &&
                         c.max_length_ <= kMaxVectorDimension)) &&
      (!c.is_bool_ || (is_int && !c.unsigned_ && c.integer_bits_ == 64));
  if (valid && !children.empty() &&
      c.SetNestedColumns(std::move(children)) != Status::kSuccess) {
    valid = false;
  }
  if (!valid) {
    e.Fail();
    c.SetType(VT::kNull);
    c.not_null_ = false;
    c.default_value_.reset();
  }
  return e;
}

Decoder& DecodeLegacyColumn(Decoder& e, Column& c) {
  uint8_t enc = 0;
  e >> c.col_name_ >> enc >> c.constraint_;
  c.SetType(VT::kNull);
  c.not_null_ = false;
  c.default_value_.reset();
  const bool is_num = (enc & 0x0FU) == static_cast<uint8_t>(VT::kNumeric);
  const bool is_iv = !is_num && (enc & 0x08U) != 0U;
  const uint8_t raw =
      is_num ? static_cast<uint8_t>(VT::kNumeric) : (enc & 0x07U);
  const bool is_int = raw == static_cast<uint8_t>(VT::kInt64),
             is_var = raw == static_cast<uint8_t>(VT::kVarChar),
             plain_var = is_var && !is_iv, bit7 = (enc & 0x80U) != 0U,
             has_td = (enc & 0x40U) != 0U;
  const uint8_t width = (enc >> 4U) & 0x03U;
  const uint8_t coll =
      plain_var ? static_cast<uint8_t>((bit7 ? 1U : 0U) | ((enc >> 4U) & 2U))
                : 0;
  if (((bit7 || width != 0) && !is_int && !plain_var) || coll > 2 ||
      (has_td && !plain_var) || (is_iv && !is_var) ||
      (plain_var && (width & 0x01U) != 0U && !has_td)) {
    e.Fail();
    return e;
  }
  c.SetType(static_cast<VT>(raw));
  c.unsigned_ = is_int && bit7;
  c.integer_bits_ =
      !is_int || width == 0 ? 64 : static_cast<uint8_t>(4U << width);
  c.interval_ = is_iv;
  c.text_domain_ = !has_td                 ? TextDomain::kUnspecified
                   : (width & 0x01U) != 0U ? TextDomain::kTimestamp
                                           : TextDomain::kString;
  c.collation_ = coll;
  return e;
}

}  // namespace tinylamb

uint64_t std::hash<tinylamb::Column>::operator()(
    const tinylamb::Column& c) const noexcept {
  uint64_t h = std::hash<tinylamb::ColumnName>()(c.Name());
  const uint64_t flags = (c.IsUnsigned() ? 1U : 0U) |
                         (c.IsInterval() ? 2U : 0U) |
                         (c.IsNotNull() ? 4U : 0U) |
                         (c.HasDefault() ? 8U : 0U) | (c.IsBool() ? 16U : 0U);
  for (const uint64_t v : std::initializer_list<uint64_t>{
           std::hash<tinylamb::ValueType>()(c.Type()), flags, c.IntegerBits(),
           static_cast<uint64_t>(c.GetTextDomain()),
           static_cast<uint64_t>(c.GetCivilKind()), c.GetCollation(),
           static_cast<uint64_t>(c.GetDeclaredNumericKind()), c.MaxLength(),
           c.NumericPrecision(), c.NumericScale(),
           std::hash<tinylamb::Constraint>()(c.GetConstraint())}) {
    h = tinylamb::HashCombine64(h, v);
  }
  for (const auto& part : c.NestedColumns())
    h = tinylamb::HashCombine64(h, (*this)(part));
  if (const auto def = c.DefaultValue(); def.has_value()) {
    h = tinylamb::HashCombine64(h, std::hash<tinylamb::Value>()(*def));
  }
  return h;
}
