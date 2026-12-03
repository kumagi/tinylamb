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
#include <string_view>
#include <vector>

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

class Column {
 public:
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
    if (type_ != ValueType::kInt64) {
      unsigned_ = false;
      integer_bits_ = 64;
    }
  }
  [[nodiscard]] TextDomain GetTextDomain() const { return text_domain_; }
  void SetTextDomain(TextDomain domain) {
    text_domain_ = type_ == ValueType::kVarChar && !interval_
                       ? domain
                       : TextDomain::kUnspecified;
  }
  [[nodiscard]] bool IsUnsigned() const { return unsigned_; }
  [[nodiscard]] bool IsInterval() const { return interval_; }
  void SetInterval(bool value) {
    interval_ = value && type_ == ValueType::kVarChar;
    if (interval_) {
      text_domain_ = TextDomain::kUnspecified;
      collation_ = 0;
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
    // Only 8/16/32/64 are representable in the 2-bit serializer; any other
    // width normalizes to the default 64-bit domain.
    integer_bits_ =
        type_ == ValueType::kInt64 && (bits == 8 || bits == 16 || bits == 32)
            ? bits
            : 64;
  }
  [[nodiscard]] bool IntegerValueFits(const Value& value) const;
  void SetUnsigned(bool value) {
    unsigned_ = value && type_ == ValueType::kInt64;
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
           interval_ == rhs.interval_ && col_name_ == rhs.col_name_ &&
           constraint_ == rhs.constraint_ &&
           integer_bits_ == rhs.integer_bits_ &&
           text_domain_ == rhs.text_domain_ && collation_ == rhs.collation_;
  }
  friend std::ostream& operator<<(std::ostream& o, const Column& c);
  friend Encoder& operator<<(Encoder& a, const Column& c);
  friend Decoder& operator>>(Decoder& e, Column& c);

 private:
  ColumnName col_name_;
  ValueType type_{};
  bool unsigned_{false};
  bool interval_{false};
  TextDomain text_domain_{TextDomain::kUnspecified};
  uint8_t integer_bits_{64};
  uint8_t collation_{0};
  Constraint constraint_{Constraint::kNothing};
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
