/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "type/column.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <functional>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "column_name.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/log_message.hpp"
#include "common/string_util.hpp"
#include "constraint.hpp"
#include "type/numeric.hpp"
#include "type/vector.hpp"
#include "value_type.hpp"

namespace tinylamb {

namespace {

size_t CountUtf8CodePoints(std::string_view text) {
  return fulltext::UnitCount(text);
}

}  // namespace

Column::Column(ColumnName name, ValueType type, Constraint cst, uint8_t scale)
    : col_name_(std::move(name)),
      type_(type),
      numeric_kind_(type == ValueType::kNumeric ? DeclaredNumericKind::kNumeric
                                                : DeclaredNumericKind::kNone),
      constraint_(std::move(cst)),
      scale_(scale) {}
Column::Column(std::string_view name, ValueType type, Constraint cst,
               uint8_t scale)
    : col_name_(ColumnName(name)),
      type_(type),
      numeric_kind_(type == ValueType::kNumeric ? DeclaredNumericKind::kNumeric
                                                : DeclaredNumericKind::kNone),
      constraint_(std::move(cst)),
      scale_(scale) {}

std::ostream& operator<<(std::ostream& o, const Column& c) {
  o << c.col_name_;
  if (c.type_ != ValueType::kNull) {
    o << ": " << ValueTypeToString(c.type_);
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
  if (type_ != ValueType::kInt64 || value.IsNull() ||
      value.type != ValueType::kInt64) {
    return true;
  }
  if (integer_bits_ != 8 && integer_bits_ != 16 && integer_bits_ != 32 &&
      integer_bits_ != 64) {
    return false;
  }
  const int64_t number = value.value.int_value;
  if (unsigned_) {
    if (!value.IsUnsigned() && number < 0) {
      return false;
    }
    return integer_bits_ == 64 ||
           static_cast<uint64_t>(number) < (uint64_t{1} << integer_bits_);
  }
  const uint64_t max = (uint64_t{1} << (integer_bits_ - 1)) - 1;
  if (value.IsUnsigned()) {
    const auto unsigned_number = static_cast<uint64_t>(number);
    return unsigned_number <= max;
  }
  return number >= -static_cast<int64_t>(max) - 1 &&
         std::cmp_less_equal(number, max);
}

std::string Column::CastTargetTypeName() const {
  switch (type_) {
    case ValueType::kInt64:
      return (unsigned_ ? "UINT" : "INT") + std::to_string(integer_bits_);
    case ValueType::kDouble: {
      if (numeric_kind_ == DeclaredNumericKind::kFloat32) {
        return "FLOAT32";
      }
      if (numeric_kind_ == DeclaredNumericKind::kNumeric) {
        if (numeric_precision_ == 0) {
          return "NUMERIC";
        }
        return "NUMERIC(" + std::to_string(numeric_precision_) + "," +
               std::to_string(numeric_scale_) + ")";
      }
      if (numeric_kind_ == DeclaredNumericKind::kBigNumeric) {
        if (numeric_precision_ == 0 && !HasNumericScale()) {
          return "BIGNUMERIC";
        }
        if (numeric_precision_ == 0) {
          return "BIGNUMERIC(MAX," + std::to_string(numeric_scale_) + ")";
        }
        return "BIGNUMERIC(" + std::to_string(numeric_precision_) + "," +
               std::to_string(numeric_scale_) + ")";
      }
      return "FLOAT64";
    }
    case ValueType::kVarChar: {
      if (interval_) {
        return "INTERVAL";
      }
      if (text_domain_ == TextDomain::kTimestamp) {
        return "TIMESTAMP";
      }
      if (max_length_ > 0) {
        return "STRING(" + std::to_string(max_length_) + ")";
      }
      return "STRING";
    }
    case ValueType::kBytes: {
      if (IsVector()) {
        return "VECTOR(" + std::to_string(max_length_) + ")";
      }
      if (max_length_ > 0) {
        return "BYTES(" + std::to_string(max_length_) + ")";
      }
      return "BYTES";
    }
    case ValueType::kDate:
      return "DATE";
    case ValueType::kNumeric: {
      if (numeric_kind_ == DeclaredNumericKind::kBigNumeric) {
        if (numeric_precision_ == 0 && !HasNumericScale()) {
          return "BIGNUMERIC";
        }
        if (numeric_precision_ == 0) {
          return "BIGNUMERIC(MAX," + std::to_string(numeric_scale_) + ")";
        }
        return "BIGNUMERIC(" + std::to_string(numeric_precision_) + "," +
               std::to_string(numeric_scale_) + ")";
      }
      if (numeric_precision_ == 0) {
        return "NUMERIC";
      }
      return "NUMERIC(" + std::to_string(numeric_precision_) + "," +
             std::to_string(numeric_scale_) + ")";
    }
    default:
      return "STRING";
  }
}

Status Column::ValidateAndCoerceValue(Value* value) const {
  if (value == nullptr || value->IsNull()) {
    return Status::kSuccess;
  }
  if (IsVector()) {
    if (value->IsVector()) {
      uint16_t dim = 0;
      RETURN_IF_FAIL(PeekVectorDimension(value->value.varchar_value, &dim));
      if (dim != VectorDimension()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "vector dimension mismatch for column " +
                               col_name_.name + ": expected " +
                               std::to_string(VectorDimension()) + ", got " +
                               std::to_string(dim));
      }
      return Status::kSuccess;
    }
    if (value->type == ValueType::kVarChar && !value->IsInterval()) {
      std::string payload;
      RETURN_IF_FAIL(ParseVectorText(value->value.varchar_value,
                                     VectorDimension(), &payload));
      *value = Value::VectorFromPayload(payload);
      return Status::kSuccess;
    }
    return StatusError(
        StatusCode::kInvalidArgument,
        "VECTOR column requires a VECTOR value for column " + col_name_.name);
  }
  if (type_ == ValueType::kInt64) {
    if (value->type == ValueType::kInt64) {
      if (!IntegerValueFits(*value)) {
        return StatusError(StatusCode::kIsInfinity,
                           "integer out of range for column " + col_name_.name);
      }
      if (unsigned_ && !value->IsUnsigned()) {
        *value = value->WithUnsigned();
      }
    }
    return Status::kSuccess;
  }
  if (type_ == ValueType::kNumeric) {
    uint8_t p = numeric_precision_;
    uint8_t s = numeric_scale_;
    if (p == 0 && (!HasNumericScale() || s == 0)) {
      p = Numeric128::kDefaultPrecision;
      s = Numeric128::kDefaultScale;
    } else {
      if (p == 0 || p > Numeric128::kMaxPrecision) {
        p = Numeric128::kDefaultPrecision;
      }
      if (!HasNumericScale()) {
        s = Numeric128::kDefaultScale;
      }
      s = std::min(s, p);
    }
    if (value->type == ValueType::kNumeric) {
      ASSIGN_OR_RETURN(Numeric128, rescaled,
                       value->value.numeric_value.Rescale(p, s));
      *value = Value::Numeric(rescaled);
      return Status::kSuccess;
    }
    if (value->type == ValueType::kInt64) {
      if (value->IsUnsigned()) {
        ASSIGN_OR_RETURN(
            Numeric128, num,
            Numeric128::TryFromUint64(
                static_cast<uint64_t>(value->value.int_value), p, s));
        *value = Value::Numeric(num);
      } else {
        ASSIGN_OR_RETURN(
            Numeric128, num,
            Numeric128::TryFromInt64(value->value.int_value, p, s));
        *value = Value::Numeric(num);
      }
      return Status::kSuccess;
    }
    if (value->type == ValueType::kDouble) {
      ASSIGN_OR_RETURN(Numeric128, num,
                       Numeric128::FromDouble(value->value.double_value, p, s));
      *value = Value::Numeric(num);
      return Status::kSuccess;
    }
    if (value->type == ValueType::kVarChar && !value->IsInterval()) {
      ASSIGN_OR_RETURN(Numeric128, num,
                       Numeric128::Parse(value->value.varchar_value, p, s));
      *value = Value::Numeric(num);
      return Status::kSuccess;
    }
    return StatusError(
        StatusCode::kInvalidArgument,
        "cannot coerce " + std::string(ValueTypeToString(value->type)) +
            " to " + CastTargetTypeName() + " for column " + col_name_.name);
  }
  if (type_ == ValueType::kDouble) {
    if (value->type == ValueType::kInt64) {
      const double promoted = value->IsUnsigned()
                                  ? static_cast<double>(static_cast<uint64_t>(
                                        value->value.int_value))
                                  : static_cast<double>(value->value.int_value);
      *value = Value(promoted);
    }
    if (value->type != ValueType::kDouble) {
      return Status::kSuccess;
    }
    const double d = value->value.double_value;
    if (numeric_kind_ == DeclaredNumericKind::kFloat32) {
      if (std::isfinite(d)) {
        if (d > std::numeric_limits<float>::max() ||
            d < std::numeric_limits<float>::lowest()) {
          return StatusError(StatusCode::kIsInfinity,
                             "FLOAT32 out of range for column " +
                                 col_name_.name + ": " + std::to_string(d));
        }
        *value = Value(static_cast<double>(static_cast<float>(d)));
      }
      return Status::kSuccess;
    }
    if (numeric_kind_ == DeclaredNumericKind::kNumeric ||
        numeric_kind_ == DeclaredNumericKind::kBigNumeric) {
      const std::string kind_name =
          numeric_kind_ == DeclaredNumericKind::kNumeric ? "NUMERIC"
                                                         : "BIGNUMERIC";
      if (std::isnan(d) || std::isinf(d)) {
        return StatusError(StatusCode::kIsInfinity,
                           kind_name + " does not support NaN or Infinity");
      }
      double rounded = d;
      if (HasNumericScale()) {
        if (numeric_scale_ == 0) {
          rounded = std::round(d);
        } else {
          const double factor =
              std::pow(10.0, static_cast<double>(numeric_scale_));
          if (std::isfinite(d * factor)) {
            rounded = std::round(d * factor) / factor;
          }
        }
      }
      if (rounded == 0.0) {
        rounded = 0.0;
      }
      if (numeric_precision_ > 0) {
        const uint8_t scale = HasNumericScale() ? numeric_scale_ : 0;
        const double limit =
            std::pow(10.0, static_cast<double>(numeric_precision_ - scale));
        if (std::fabs(rounded) >= limit) {
          return StatusError(StatusCode::kIsInfinity,
                             CastTargetTypeName() +
                                 " out of range for column " + col_name_.name +
                                 ": " + std::to_string(d));
        }
      } else if (numeric_kind_ == DeclaredNumericKind::kNumeric) {
        if (std::fabs(rounded) >= 1e29) {
          return StatusError(StatusCode::kIsInfinity,
                             "NUMERIC out of range for column " +
                                 col_name_.name + ": " + std::to_string(d));
        }
      }
      *value = Value(rounded);
      return Status::kSuccess;
    }
    return Status::kSuccess;
  }
  if (type_ == ValueType::kVarChar && value->type == ValueType::kStruct) {
    *value = Value(value->AsString());
  }
  if (type_ == ValueType::kVarChar && value->type == ValueType::kVarChar &&
      !value->IsInterval() && !IsValidUtf8Text(value->value.varchar_value)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid UTF-8 string for column " + col_name_.name);
  }
  if (type_ == ValueType::kVarChar && max_length_ > 0 &&
      value->type == ValueType::kVarChar) {
    const size_t code_points = CountUtf8CodePoints(value->value.varchar_value);
    if (code_points > max_length_) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "STRING(" + std::to_string(max_length_) + ") has maximum length " +
              std::to_string(max_length_) + " but got a value with length " +
              std::to_string(code_points));
    }
    return Status::kSuccess;
  }
  if (type_ == ValueType::kBytes && max_length_ > 0 &&
      value->type == ValueType::kBytes) {
    const size_t byte_len = value->value.varchar_value.size();
    if (byte_len > max_length_) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "BYTES(" + std::to_string(max_length_) + ") has maximum length " +
              std::to_string(max_length_) + " but got a value with length " +
              std::to_string(byte_len));
    }
    return Status::kSuccess;
  }
  return Status::kSuccess;
}

Encoder& operator<<(Encoder& a, const Column& c) {
  const auto raw_type = static_cast<uint8_t>(c.type_);
  uint8_t flags = 0;
  if (c.unsigned_) {
    flags |= 0x01U;
  }
  if (c.interval_) {
    flags |= 0x02U;
  }
  flags |= static_cast<uint8_t>((static_cast<uint8_t>(c.text_domain_) & 0x03U)
                                << 2U);
  flags |= static_cast<uint8_t>((c.collation_ & 0x03U) << 4U);
  flags |= static_cast<uint8_t>((static_cast<uint8_t>(c.numeric_kind_) & 0x03U)
                                << 6U);
  const auto attr_flags = static_cast<uint8_t>(
      (c.not_null_ ? 0x01U : 0U) | (c.default_value_.has_value() ? 0x02U : 0U) |
      (c.is_vector_ ? 0x04U : 0U) | (c.is_bool_ ? 0x08U : 0U));
  a << c.col_name_ << raw_type << flags << c.integer_bits_ << c.max_length_
    << c.numeric_precision_ << c.numeric_scale_ << c.constraint_ << attr_flags;
  if (c.default_value_.has_value()) {
    a << *c.default_value_;
  }
  return a;
}

Decoder& operator>>(Decoder& e, Column& c) {
  uint8_t raw_type = 0;
  uint8_t flags = 0;
  uint8_t integer_bits = 64;
  uint64_t max_length = 0;
  uint8_t numeric_precision = 0;
  uint8_t numeric_scale = Column::kUnspecifiedNumericScale;
  uint8_t attr_flags = 0;
  e >> c.col_name_ >> raw_type >> flags >> integer_bits >> max_length >>
      numeric_precision >> numeric_scale >> c.constraint_ >> attr_flags;
  const bool attr_not_null = (attr_flags & 0x01U) != 0U;
  const bool attr_has_default = (attr_flags & 0x02U) != 0U;
  const bool attr_is_vector = (attr_flags & 0x04U) != 0U;
  const bool attr_is_bool = (attr_flags & 0x08U) != 0U;
  std::optional<Value> decoded_default;
  if (attr_has_default) {
    Value v;
    e >> v;
    if (!v.IsNull()) {
      decoded_default = std::move(v);
    }
  }

  const bool is_unsigned = (flags & 0x01U) != 0U;
  const bool is_interval = (flags & 0x02U) != 0U;
  const auto raw_text_domain = static_cast<uint8_t>((flags >> 2U) & 0x03U);
  const auto raw_collation = static_cast<uint8_t>((flags >> 4U) & 0x03U);
  const auto raw_numeric_kind = static_cast<uint8_t>((flags >> 6U) & 0x03U);

  const bool is_int64 = raw_type == static_cast<uint8_t>(ValueType::kInt64);
  const bool is_double = raw_type == static_cast<uint8_t>(ValueType::kDouble);
  const bool is_numeric = raw_type == static_cast<uint8_t>(ValueType::kNumeric);
  const bool is_varchar = raw_type == static_cast<uint8_t>(ValueType::kVarChar);
  const bool is_bytes = raw_type == static_cast<uint8_t>(ValueType::kBytes);

  bool valid = raw_type <= static_cast<uint8_t>(ValueType::kNumeric);
  if (is_unsigned && !is_int64) {
    valid = false;
  }
  if (is_interval && !is_varchar) {
    valid = false;
  }
  if (raw_text_domain > 2 ||
      (raw_text_domain != 0 && (!is_varchar || is_interval))) {
    valid = false;
  }
  if (raw_collation > 2 ||
      (raw_collation != 0 && (!is_varchar || is_interval))) {
    valid = false;
  }
  if (raw_numeric_kind > 3 ||
      (raw_numeric_kind != 0 && !is_double && !is_numeric) ||
      (is_numeric && raw_numeric_kind ==
                         static_cast<uint8_t>(DeclaredNumericKind::kFloat32))) {
    valid = false;
  }
  if (is_int64) {
    if (integer_bits != 8 && integer_bits != 16 && integer_bits != 32 &&
        integer_bits != 64) {
      valid = false;
    }
  } else if (integer_bits != 64) {
    valid = false;
  }
  const bool supports_length =
      is_bytes ||
      (is_varchar && !is_interval &&
       raw_text_domain != static_cast<uint8_t>(TextDomain::kTimestamp));
  if (max_length != 0 && !supports_length) {
    valid = false;
  }
  const auto kind = raw_numeric_kind <= 3
                        ? static_cast<DeclaredNumericKind>(raw_numeric_kind)
                        : DeclaredNumericKind::kNone;
  if (kind == DeclaredNumericKind::kNone ||
      kind == DeclaredNumericKind::kFloat32) {
    if (numeric_precision != 0 ||
        numeric_scale != Column::kUnspecifiedNumericScale) {
      valid = false;
    }
  } else if (kind == DeclaredNumericKind::kNumeric) {
    const bool bare = numeric_precision == 0 &&
                      numeric_scale == Column::kUnspecifiedNumericScale;
    const bool parameterized = numeric_precision >= 1 &&
                               numeric_precision <= 38 && numeric_scale <= 9 &&
                               numeric_scale <= numeric_precision;
    if (!bare && !parameterized) {
      valid = false;
    }
  } else if (kind == DeclaredNumericKind::kBigNumeric) {
    const bool bare = numeric_precision == 0 &&
                      numeric_scale == Column::kUnspecifiedNumericScale;
    const bool max_prec = numeric_precision == 0 && numeric_scale <= 38;
    const bool parameterized = numeric_precision >= 1 &&
                               numeric_precision <= 76 && numeric_scale <= 38 &&
                               numeric_scale <= numeric_precision;
    if (!bare && !max_prec && !parameterized) {
      valid = false;
    }
  }

  if ((attr_flags & ~0x0FU) != 0U) {
    valid = false;
  }
  if (attr_is_vector &&
      (!is_bytes || max_length == 0 || max_length > kMaxVectorDimension)) {
    valid = false;
  }
  if (attr_is_bool && (!is_int64 || is_unsigned || integer_bits != 64)) {
    valid = false;
  }
  if (!valid) {
    // Corrupted persisted schema: sticky decoder failure so the enclosing
    // Schema/Table decode surfaces kCorrupt instead of a throw.
    e.Fail();
    c.type_ = ValueType::kNull;
    c.unsigned_ = false;
    c.interval_ = false;
    c.text_domain_ = TextDomain::kUnspecified;
    c.integer_bits_ = 64;
    c.collation_ = 0;
    c.numeric_kind_ = DeclaredNumericKind::kNone;
    c.max_length_ = 0;
    c.numeric_precision_ = 0;
    c.numeric_scale_ = Column::kUnspecifiedNumericScale;
    c.not_null_ = false;
    c.is_vector_ = false;
    c.is_bool_ = false;
    c.default_value_.reset();
    return e;
  }

  c.type_ = static_cast<ValueType>(raw_type);
  c.numeric_kind_ = c.type_ == ValueType::kNumeric
                        ? DeclaredNumericKind::kNumeric
                        : DeclaredNumericKind::kNone;
  c.unsigned_ = is_unsigned;
  c.interval_ = is_interval;
  c.text_domain_ = static_cast<TextDomain>(raw_text_domain);
  c.integer_bits_ = integer_bits;
  c.collation_ = raw_collation;
  c.numeric_kind_ = kind;
  c.max_length_ = max_length;
  c.numeric_precision_ = numeric_precision;
  c.numeric_scale_ = numeric_scale;
  c.not_null_ = attr_not_null;
  c.is_vector_ = attr_is_vector;
  c.is_bool_ = attr_is_bool;
  c.default_value_ = std::move(decoded_default);
  return e;
}

Decoder& DecodeLegacyColumn(Decoder& e, Column& c) {
  uint8_t encoded_type = 0;
  e >> c.col_name_ >> encoded_type >> c.constraint_;
  const bool is_legacy_numeric =
      (encoded_type & 0x0FU) == static_cast<uint8_t>(ValueType::kNumeric);
  c.interval_ = !is_legacy_numeric && (encoded_type & 0x08U) != 0U;
  const uint8_t raw_type = is_legacy_numeric
                               ? static_cast<uint8_t>(ValueType::kNumeric)
                               : (encoded_type & 0x07U);
  const bool is_int64 = raw_type == static_cast<uint8_t>(ValueType::kInt64);
  const bool is_varchar = raw_type == static_cast<uint8_t>(ValueType::kVarChar);
  const bool has_bit7 = (encoded_type & 0x80U) != 0U;
  const bool has_text_domain = (encoded_type & 0x40U) != 0U;
  const uint8_t width = (encoded_type >> 4U) & 0x03U;
  const uint8_t decoded_collation =
      is_varchar && !c.interval_
          ? static_cast<uint8_t>((has_bit7 ? 1U : 0U) |
                                 ((encoded_type & 0x20U) != 0U ? 2U : 0U))
          : 0;
  c.unsigned_ = is_int64 && has_bit7;
  c.integer_bits_ =
      !is_int64 || width == 0 ? 64 : static_cast<uint8_t>(4U << width);
  c.text_domain_ = TextDomain::kUnspecified;
  c.collation_ = 0;
  c.numeric_kind_ = DeclaredNumericKind::kNone;
  c.max_length_ = 0;
  c.numeric_precision_ = 0;
  c.numeric_scale_ = Column::kUnspecifiedNumericScale;
  c.not_null_ = false;
  c.is_vector_ = false;
  c.is_bool_ = false;
  c.default_value_.reset();
  if (raw_type > static_cast<uint8_t>(ValueType::kNumeric) ||
      (has_bit7 && !is_int64 && (!is_varchar || c.interval_)) ||
      (decoded_collation > 2) ||
      (has_text_domain && (!is_varchar || c.interval_)) ||
      (c.interval_ && (!is_varchar || width != 0 || has_bit7)) ||
      (width != 0 && !is_int64 && (!is_varchar || c.interval_)) ||
      (is_varchar && !c.interval_ && (width & 0x01U) != 0U &&
       !has_text_domain)) {
    e.Fail();
    c.type_ = ValueType::kNull;
    return e;
  }
  c.type_ = static_cast<ValueType>(raw_type);
  c.numeric_kind_ = c.type_ == ValueType::kNumeric
                        ? DeclaredNumericKind::kNumeric
                        : DeclaredNumericKind::kNone;
  if (has_text_domain) {
    c.text_domain_ =
        (width & 0x01U) != 0U ? TextDomain::kTimestamp : TextDomain::kString;
  }
  c.collation_ = decoded_collation;
  return e;
}

}  // namespace tinylamb

uint64_t std::hash<tinylamb::Column>::operator()(
    const tinylamb::Column& c) const noexcept {
  uint64_t result = std::hash<tinylamb::ColumnName>()(c.Name());
  const auto combine = [&](uint64_t h) {
    result ^= h + 0x9e3779b97f4a7c15ULL + (result << 6) + (result >> 2);
  };
  combine(std::hash<tinylamb::ValueType>()(c.Type()));
  combine((c.IsUnsigned() ? 1U : 0U) | (c.IsInterval() ? 2U : 0U) |
          (c.IsNotNull() ? 4U : 0U) | (c.HasDefault() ? 8U : 0U) |
          (c.IsBool() ? 16U : 0U));
  combine(std::hash<uint8_t>()(c.IntegerBits()));
  combine(static_cast<uint64_t>(c.GetTextDomain()));
  combine(std::hash<uint8_t>()(c.GetCollation()));
  combine(static_cast<uint64_t>(c.GetDeclaredNumericKind()));
  combine(std::hash<uint64_t>()(c.MaxLength()));
  combine(std::hash<uint8_t>()(c.NumericPrecision()));
  combine(std::hash<uint8_t>()(c.NumericScale()));
  combine(std::hash<tinylamb::Constraint>()(c.GetConstraint()));
  if (const auto def = c.DefaultValue(); def.has_value()) {
    combine(std::hash<tinylamb::Value>()(*def));
  }
  return result;
}
