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

#ifndef TINYLAMB_TYPE_HPP
#define TINYLAMB_TYPE_HPP

#include <cstdint>
#include <string>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {

// Issue 1314: TypeTag carries TWO domains in one enum.  The first entries
// (kInvalid .. kArray) plus kBytes and kNumeric (appended after kLambdaExp to
// preserve persisted enum values) are SQL TYPE tags -- what
// tinylamb::Type::GetType() reports.  The k*Exp entries (kBinaryExp ..
// kLambdaExp) are EXPRESSION NODE KINDS -- what ExpressionBase::NodeKind()
// (legacy alias Type()) reports.  The value domain of an expression is a
// ValueType (type/value.hpp), and ExpressionBase::ResultType() returns a
// tinylamb::Type.  When dispatching, pick the accessor by intent: NodeKind()
// for tree shape, ResultType() / ValueType for data types.
enum class TypeTag : uint8_t {
  kInvalid,
  kInteger,
  kBigInt,
  kDouble,
  kVarChar,
  kDate,
  kArray,
  kBinaryExp,
  kColumnValue,
  kConstantValue,
  kUnaryExp,
  kAggregateExp,
  kCaseExp,
  kInExp,
  kFunctionCallExp,
  kQueryExp,
  kIntervalExp,
  kArrayExp,
  kCastExp,
  kWindowFunctionExp,
  kLambdaExp,
  kBytes,
  kNumeric,
};

class Type {
 public:
  Type() : type_(TypeTag::kInvalid) {}
  Type(TypeTag type) : type_(type) {}
  [[nodiscard]] TypeTag GetType() const { return type_; }
  [[nodiscard]] bool IsValid() const { return type_ != TypeTag::kInvalid; }
  [[nodiscard]] bool IsVariableLength() const {
    return type_ == TypeTag::kVarChar || type_ == TypeTag::kArray ||
           type_ == TypeTag::kBytes;
  }
  [[nodiscard]] size_t Size() const;
  [[nodiscard]] std::string ToString() const;

  friend Encoder& operator<<(Encoder& e, const Type& t) {
    e << static_cast<uint8_t>(t.type_);
    return e;
  }

  friend Decoder& operator>>(Decoder& d, Type& t) {
    uint8_t type_val = 0;
    d >> type_val;
    if (type_val > static_cast<uint8_t>(TypeTag::kNumeric)) {
      d.Fail();
      t.type_ = TypeTag::kInvalid;
      return d;
    }
    t.type_ = static_cast<TypeTag>(type_val);
    return d;
  }

 private:
  TypeTag type_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TYPE_HPP
