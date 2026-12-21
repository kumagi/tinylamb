/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_HPP
#define TINYLAMB_TYPE_HPP

#include <cstdint>
#include <string>

#include "common/decoder.hpp"
#include "common/encoder.hpp"

namespace tinylamb {

// Holds SQL type tags (kInvalid..kArray, kBytes..kInterval) and expression
// node kinds (kBinaryExp..kLambdaExp).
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
  kTimestamp,
  kDatetime,
  kTime,
  kInterval,
};

inline constexpr TypeTag kMaxTypeTag = TypeTag::kInterval;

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
    return e << static_cast<uint8_t>(t.type_);
  }

  friend Decoder& operator>>(Decoder& d, Type& t) {
    uint8_t type_val = 0;
    d >> type_val;
    if (type_val > static_cast<uint8_t>(kMaxTypeTag)) {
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
