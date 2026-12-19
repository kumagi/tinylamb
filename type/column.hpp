/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COLUMN_HPP
#define TINYLAMB_COLUMN_HPP

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"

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

enum class TextDomain : uint8_t { kUnspecified, kString, kTimestamp };

// The declared civil type of a VARCHAR column that holds DATETIME or TIME
// text. Keep the declaration available when binding nested fields.
enum class CivilKind : uint8_t { kNone, kDatetime, kTime };

[[nodiscard]] CivilKind CivilKindForSqlType(std::string_view name);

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
  // Preserve the complete declared domain across aliases, including
  // immutable nested fields. Constraints belong to the source relation.
  [[nodiscard]] Column Projected(ColumnName name) const;
  [[nodiscard]] ValueType Type() const { return type_; }
  void SetType(ValueType type) {
    if (type != type_) {
      nested_.reset();
    }
    type_ = type;
    if (type_ != ValueType::kVarChar) {
      civil_kind_ = CivilKind::kNone;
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
      civil_kind_ = CivilKind::kNone;
      max_length_ = 0;
    }
  }
  [[nodiscard]] CivilKind GetCivilKind() const { return civil_kind_; }
  void SetCivilKind(CivilKind kind) {
    civil_kind_ = type_ == ValueType::kVarChar && !interval_ &&
                          text_domain_ != TextDomain::kTimestamp
                      ? kind
                      : CivilKind::kNone;
  }
  [[nodiscard]] bool IsUnsigned() const { return unsigned_; }
  [[nodiscard]] bool IsInterval() const { return interval_; }
  void SetInterval(bool value) {
    interval_ = value && type_ == ValueType::kVarChar;
    if (interval_) {
      civil_kind_ = CivilKind::kNone;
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
    const bool big = numeric_kind_ == DeclaredNumericKind::kBigNumeric;
    const bool is_num = numeric_kind_ == DeclaredNumericKind::kNumeric || big;
    const uint8_t max_p = big ? 76 : 38, max_s = big ? 38 : 9;
    const bool valid =
        (type_ == ValueType::kDouble || type_ == ValueType::kNumeric) &&
        is_num &&
        ((precision == 0 && scale == kUnspecifiedNumericScale) ||
         (big && precision == 0 && scale <= max_s) ||
         (precision >= 1 && precision <= max_p && scale <= max_s &&
          scale <= precision));
    numeric_precision_ = valid ? precision : 0;
    numeric_scale_ = valid ? scale : kUnspecifiedNumericScale;
  }

  [[nodiscard]] bool NeedsWriteValidation() const {
    return (type_ == ValueType::kInt64 && (unsigned_ || integer_bits_ != 64)) ||
           type_ == ValueType::kNumeric ||
           (type_ == ValueType::kDouble &&
            numeric_kind_ != DeclaredNumericKind::kNone) ||
           ((type_ == ValueType::kVarChar || type_ == ValueType::kBytes) &&
            max_length_ > 0);
  }
  [[nodiscard]] std::string CastTargetTypeName() const;
  // SQL name the engine gives a value of this type, without length or
  // precision parameters: "INT32", "TIMESTAMP", "ARRAY<STRUCT<INT64, BOOL>>".
  [[nodiscard]] std::string RuntimeSqlTypeName() const;
  // The column an engine type name describes, the inverse of
  // RuntimeSqlTypeName ("ARRAY<STRUCT<a INT64, DATE>>"; length or precision
  // parameters are dropped). nullopt for names it cannot record (JSON, PROTO,
  // ARRAY of ARRAY).
  [[nodiscard]] static std::optional<Column> OfRuntimeSqlTypeName(
      std::string_view name);
  [[nodiscard]] Status ValidateAndCoerceValue(Value* value) const;

  // Declared element column of an ARRAY or field columns of a STRUCT. Empty
  // when the type of the parts was not recorded (columns made by CREATE TABLE
  // AS); such columns accept any array or struct.
  static constexpr size_t kMaxNestingDepth = 32;
  static constexpr uint32_t kMaxStructColumnFields = 10000;
  [[nodiscard]] bool HasNestedType() const { return nested_ != nullptr; }
  [[nodiscard]] const std::vector<Column>& NestedColumns() const;
  // Children must suit the type: one unnamed non-ARRAY element for kArray,
  // one or more fields for kStruct; returns kInvalidArgument otherwise.
  [[nodiscard]] Status SetNestedColumns(std::vector<Column> children);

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
    SetType(ValueType::kBytes);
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

  // Runtime-only hint_ and scale_ are excluded from persistence and equality.
  bool operator==(const Column& rhs) const;
  friend std::ostream& operator<<(std::ostream& o, const Column& c);
  friend Encoder& operator<<(Encoder& a, const Column& c);
  friend Decoder& operator>>(Decoder& e, Column& c);
  friend Decoder& DecodeLegacyColumn(Decoder& e, Column& c);

 private:
  friend Decoder& DecodeColumnAt(Decoder& e, Column& c, size_t depth);
  [[nodiscard]] bool NestedEqual(const Column& rhs) const;
  [[nodiscard]] Status CoerceNestedValue(Value* value) const;

  [[nodiscard]] auto Key() const {
    return std::tie(type_, unsigned_, is_bool_, interval_, is_vector_,
                    col_name_, constraint_, not_null_, default_value_,
                    integer_bits_, text_domain_, civil_kind_, collation_,
                    numeric_kind_, max_length_, numeric_precision_,
                    numeric_scale_);
  }

  ColumnName col_name_;
  ValueType type_{};
  bool unsigned_{false};
  bool interval_{false};
  TextDomain text_domain_{TextDomain::kUnspecified};
  CivilKind civil_kind_{CivilKind::kNone};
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
  std::shared_ptr<const std::vector<Column>> nested_;
};

inline bool Column::operator==(const Column& rhs) const {
  return Key() == rhs.Key() && NestedEqual(rhs);
}

}  // namespace tinylamb

template <>
struct std::hash<tinylamb::Column> {
 public:
  uint64_t operator()(const tinylamb::Column& c) const noexcept;
};

#endif  // TINYLAMB_COLUMN_HPP
