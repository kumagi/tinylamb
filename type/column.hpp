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

#ifndef TINYLAMB_COLUMN_HPP
#define TINYLAMB_COLUMN_HPP

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/status_or.hpp"
#include "page/row_position.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "value_type.hpp"

namespace tinylamb {
class Encoder;
class Decoder;

enum class AccessHint : uint8_t {
  kUnknown = 0,
  kFilter,
  kAggregate,
  kPointLookup,
  kSortKey,
};

// STRING and TIMESTAMP share VARCHAR storage. Existing schemas may lack
// the logical type, in which case the domain is unspecified.
enum class TextDomain : uint8_t { kUnspecified, kString, kTimestamp };

// Declared SQL numeric/float subtype for columns physically stored as kDouble.
enum class DeclaredNumericKind : uint8_t {
  kNone = 0,
  kFloat32 = 1,
  kNumeric = 2,
  kBigNumeric = 3,
};

class Column {
 public:
  static constexpr uint8_t kUnspecifiedNumericScale = 0xFF;

  Column() = default;
  explicit Column(ColumnName name, ValueType type = ValueType::kNull,
                  Constraint cst = Constraint(), uint8_t scale = 0);

  explicit Column(std::string_view name, ValueType type = ValueType::kNull,
                  Constraint cst = Constraint(), uint8_t scale = 0);

  [[nodiscard]] const ColumnName& Name() const { return col_name_; }
  ColumnName& Name() { return col_name_; }
  [[nodiscard]] ValueType Type() const { return type_; }
  void SetType(ValueType type) {
    type_ = type;
    if (type_ != ValueType::kVarChar) {
      text_domain_ = TextDomain::kUnspecified;
      interval_ = false;
      collation_ = 0;
    }
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      max_length_ = 0;
    }
    if (type_ != ValueType::kBytes) {
      is_vector_ = false;
    }
    if (type_ != ValueType::kInt64) {
      unsigned_ = false;
      is_bool_ = false;
      integer_bits_ = 64;
    }
    if (type_ != ValueType::kDouble && type_ != ValueType::kNumeric) {
      numeric_kind_ = DeclaredNumericKind::kNone;
      numeric_precision_ = 0;
      numeric_scale_ = kUnspecifiedNumericScale;
    } else if (type_ == ValueType::kNumeric &&
               numeric_kind_ != DeclaredNumericKind::kNumeric &&
               numeric_kind_ != DeclaredNumericKind::kBigNumeric) {
      numeric_kind_ = DeclaredNumericKind::kNumeric;
      numeric_precision_ = 0;
      numeric_scale_ = kUnspecifiedNumericScale;
    }
  }
  [[nodiscard]] TextDomain GetTextDomain() const { return text_domain_; }
  void SetTextDomain(TextDomain domain) {
    text_domain_ = type_ == ValueType::kVarChar && !interval_
                       ? domain
                       : TextDomain::kUnspecified;
    if (text_domain_ == TextDomain::kTimestamp) {
      max_length_ = 0;
    }
  }
  [[nodiscard]] bool IsUnsigned() const { return unsigned_; }
  [[nodiscard]] bool IsInterval() const { return interval_; }
  void SetInterval(bool value) {
    interval_ = value && type_ == ValueType::kVarChar;
    if (interval_) {
      text_domain_ = TextDomain::kUnspecified;
      collation_ = 0;
      max_length_ = 0;
    }
  }
  [[nodiscard]] uint8_t GetCollation() const { return collation_; }
  void SetCollation(uint8_t collation) {
    collation_ = type_ == ValueType::kVarChar && !interval_ && collation <= 2
                     ? collation
                     : 0;
  }
  [[nodiscard]] uint8_t IntegerBits() const { return integer_bits_; }
  // Width of the declared integer domain: 8, 16, 32, or 64.
  void SetIntegerBits(uint8_t bits) {
    integer_bits_ =
        type_ == ValueType::kInt64 && (bits == 8 || bits == 16 || bits == 32)
            ? bits
            : 64;
    if (integer_bits_ != 64) {
      is_bool_ = false;
    }
  }
  [[nodiscard]] bool IntegerValueFits(const Value& value) const;
  void SetUnsigned(bool value) {
    unsigned_ = value && type_ == ValueType::kInt64;
    if (unsigned_) {
      is_bool_ = false;
    }
  }
  [[nodiscard]] bool IsBool() const {
    return type_ == ValueType::kInt64 && is_bool_;
  }
  void SetBool(bool value) {
    is_bool_ = value && type_ == ValueType::kInt64;
    if (is_bool_) {
      unsigned_ = false;
      integer_bits_ = 64;
    }
  }

  [[nodiscard]] DeclaredNumericKind GetDeclaredNumericKind() const {
    return numeric_kind_;
  }
  [[nodiscard]] bool IsNumericColumn() const {
    return type_ == ValueType::kNumeric ||
           (type_ == ValueType::kDouble &&
            (numeric_kind_ == DeclaredNumericKind::kNumeric ||
             numeric_kind_ == DeclaredNumericKind::kBigNumeric));
  }
  [[nodiscard]] bool IsFloat32() const {
    return type_ == ValueType::kDouble &&
           numeric_kind_ == DeclaredNumericKind::kFloat32;
  }
  void SetDeclaredNumericKind(DeclaredNumericKind kind) {
    if (type_ == ValueType::kDouble) {
      numeric_kind_ = kind;
    } else if (type_ == ValueType::kNumeric) {
      numeric_kind_ = (kind == DeclaredNumericKind::kBigNumeric)
                          ? DeclaredNumericKind::kBigNumeric
                          : DeclaredNumericKind::kNumeric;
    } else {
      numeric_kind_ = DeclaredNumericKind::kNone;
    }
    if (numeric_kind_ != DeclaredNumericKind::kNumeric &&
        numeric_kind_ != DeclaredNumericKind::kBigNumeric) {
      numeric_precision_ = 0;
      numeric_scale_ = kUnspecifiedNumericScale;
    }
  }
  [[nodiscard]] uint64_t MaxLength() const { return max_length_; }
  void SetMaxLength(uint64_t max_length) {
    const bool supports_length = type_ == ValueType::kBytes ||
                                 (type_ == ValueType::kVarChar && !interval_ &&
                                  text_domain_ != TextDomain::kTimestamp);
    max_length_ = supports_length ? max_length : 0;
  }
  [[nodiscard]] uint8_t NumericPrecision() const { return numeric_precision_; }
  [[nodiscard]] uint8_t NumericScale() const { return numeric_scale_; }
  [[nodiscard]] bool HasNumericScale() const {
    return numeric_scale_ != kUnspecifiedNumericScale;
  }
  void SetNumericParameters(uint8_t precision, uint8_t scale) {
    if (type_ != ValueType::kDouble && type_ != ValueType::kNumeric) {
      numeric_precision_ = 0;
      numeric_scale_ = kUnspecifiedNumericScale;
      return;
    }
    bool valid = false;
    if (numeric_kind_ == DeclaredNumericKind::kNumeric) {
      const bool bare = precision == 0 && scale == kUnspecifiedNumericScale;
      const bool parameterized =
          precision >= 1 && precision <= 38 && scale <= 9 && scale <= precision;
      valid = bare || parameterized;
    } else if (numeric_kind_ == DeclaredNumericKind::kBigNumeric) {
      const bool bare = precision == 0 && scale == kUnspecifiedNumericScale;
      const bool max_prec = precision == 0 && scale <= 38;
      const bool parameterized = precision >= 1 && precision <= 76 &&
                                 scale <= 38 && scale <= precision;
      valid = bare || max_prec || parameterized;
    }
    if (!valid) {
      numeric_precision_ = 0;
      numeric_scale_ = kUnspecifiedNumericScale;
      return;
    }
    numeric_precision_ = precision;
    numeric_scale_ = scale;
  }

  [[nodiscard]] bool NeedsWriteValidation() const {
    if (type_ == ValueType::kInt64 && (unsigned_ || integer_bits_ != 64)) {
      return true;
    }
    if (type_ == ValueType::kNumeric) {
      return true;
    }
    if (type_ == ValueType::kDouble &&
        numeric_kind_ != DeclaredNumericKind::kNone) {
      return true;
    }
    if ((type_ == ValueType::kVarChar || type_ == ValueType::kBytes) &&
        max_length_ > 0) {
      return true;
    }
    return false;
  }
  [[nodiscard]] std::string CastTargetTypeName() const;
  [[nodiscard]] Status ValidateAndCoerceValue(Value* value) const;

  [[nodiscard]] bool IsVector() const {
    return type_ == ValueType::kBytes && is_vector_ && max_length_ > 0;
  }
  [[nodiscard]] uint16_t VectorDimension() const {
    return IsVector() ? static_cast<uint16_t>(max_length_) : 0;
  }
  void SetVectorDimension(uint16_t dim) {
    if (dim == 0) {
      is_vector_ = false;
      return;
    }
    type_ = ValueType::kBytes;
    is_vector_ = true;
    max_length_ = dim;
  }
  [[nodiscard]] bool IsNotNull() const {
    return not_null_ || constraint_.ctype == Constraint::kNotNull ||
           constraint_.ctype == Constraint::kPrimaryKey;
  }
  void SetNotNull(bool value) { not_null_ = value; }
  [[nodiscard]] Column WithNotNull(bool value = true) const {
    Column copy = *this;
    copy.not_null_ = value;
    return copy;
  }
  [[nodiscard]] bool HasDefault() const {
    return default_value_.has_value() ||
           constraint_.ctype == Constraint::kDefault;
  }
  [[nodiscard]] std::optional<Value> DefaultValue() const {
    if (default_value_.has_value()) {
      return default_value_;
    }
    if (constraint_.ctype == Constraint::kDefault) {
      return constraint_.value;
    }
    return std::nullopt;
  }
  void SetDefaultValue(std::optional<Value> value) {
    if (value.has_value() && !value->IsNull()) {
      default_value_ = std::move(value);
    } else {
      default_value_.reset();
    }
  }
  [[nodiscard]] Column WithDefaultValue(Value value) const {
    Column copy = *this;
    copy.SetDefaultValue(std::move(value));
    return copy;
  }

  [[nodiscard]] Constraint GetConstraint() const { return constraint_; }
  [[nodiscard]] Column WithConstraint(Constraint cst) const {
    Column copy = *this;
    copy.constraint_ = std::move(cst);
    return copy;
  }
  [[nodiscard]] AccessHint Hint() const { return hint_; }
  void SetHint(AccessHint h) { hint_ = h; }
  [[nodiscard]] uint8_t Scale() const { return scale_; }
  void SetScale(uint8_t s) { scale_ = s; }

  // hint_ is a runtime access hint and scale_ is a runtime-only decimal
  // annotation; neither is persisted by Encoder/Decoder, so both are
  // excluded from equality to keep round-trips value-stable.
  bool operator==(const Column& rhs) const {
    return type_ == rhs.type_ && unsigned_ == rhs.unsigned_ &&
           is_bool_ == rhs.is_bool_ && interval_ == rhs.interval_ &&
           is_vector_ == rhs.is_vector_ && col_name_ == rhs.col_name_ &&
           constraint_ == rhs.constraint_ && not_null_ == rhs.not_null_ &&
           default_value_ == rhs.default_value_ &&
           integer_bits_ == rhs.integer_bits_ &&
           text_domain_ == rhs.text_domain_ && collation_ == rhs.collation_ &&
           numeric_kind_ == rhs.numeric_kind_ &&
           max_length_ == rhs.max_length_ &&
           numeric_precision_ == rhs.numeric_precision_ &&
           numeric_scale_ == rhs.numeric_scale_;
  }
  friend std::ostream& operator<<(std::ostream& o, const Column& c);
  friend Encoder& operator<<(Encoder& a, const Column& c);
  friend Decoder& operator>>(Decoder& e, Column& c);
  friend Decoder& DecodeLegacyColumn(Decoder& e, Column& c);

 private:
  ColumnName col_name_;
  ValueType type_{};
  bool unsigned_{false};
  bool interval_{false};
  TextDomain text_domain_{TextDomain::kUnspecified};
  uint8_t integer_bits_{64};
  uint8_t collation_{0};
  DeclaredNumericKind numeric_kind_{DeclaredNumericKind::kNone};
  uint64_t max_length_{0};
  uint8_t numeric_precision_{0};
  uint8_t numeric_scale_{kUnspecifiedNumericScale};
  Constraint constraint_{Constraint::kNothing};
  bool not_null_{false};
  bool is_vector_{false};
  bool is_bool_{false};
  std::optional<Value> default_value_{std::nullopt};
  AccessHint hint_{AccessHint::kUnknown};
  uint8_t scale_{0};
};

}  // namespace tinylamb

template <>
struct std::hash<tinylamb::Column> {
 public:
  uint64_t operator()(const tinylamb::Column& c) const noexcept;
};  // namespace std

#endif  // TINYLAMB_COLUMN_HPP
