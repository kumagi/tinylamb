/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_CONSTANT_VALUE_HPP
#define TINYLAMB_CONSTANT_VALUE_HPP

#include <utility>

#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "type/column.hpp"

namespace tinylamb {

class ConstantValue : public ExpressionBase {
 public:
  // `from_column` marks the value of an outer column bound into a correlated
  // subquery (BoundColumnExp): its collation is the column's, not a COLLATE().
  // `is_bool_literal` marks constants lowered from SQL `TRUE`/`FALSE` tokens,
  // which stay structural in `SqlTemplate` fingerprints rather than consuming
  // parameter slots.
  explicit ConstantValue(Value v, bool from_column = false,
                         bool is_bool_literal = false)
      : val_(std::move(v)),
        from_column_(from_column),
        is_bool_literal_(is_bool_literal) {}
  [[nodiscard]] TypeTag NodeKind() const override {
    return TypeTag::kConstantValue;
  }
  [[nodiscard]] bool IsSafeForSampleEval(int max_depth) const override {
    return max_depth >= 0;
  }
  [[nodiscard]] Value Evaluate(const Row& /*row*/,
                               const Schema& /*schema*/) const override {
    return val_;
  }
  [[nodiscard]] Value Evaluate(const Row* /*left*/,
                               const Schema& /*left_schema*/,
                               const Row* /*right*/,
                               const Schema& /*right_schema*/) const override {
    return val_;
  }
  [[nodiscard]] const Value& GetValue() const { return val_; }
  [[nodiscard]] bool FromColumn() const noexcept { return from_column_; }
  [[nodiscard]] bool IsBoolLiteral() const noexcept { return is_bool_literal_; }
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/) const override {
    return TypeForValue(val_.type);
  }
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/, const Schema& /*unused*/) const override {
    return TypeForValue(val_.type);
  }

  friend std::ostream& operator<<(std::ostream& o, const ConstantValue& c) {
    // Route through ToString() so every debug rendering of one constant
    // agrees (INTERVAL literals print with their keyword).
    o << c.ToString();
    return o;
  }

  [[nodiscard]] std::string ToString() const override {
    return val_.IsInterval() ? "INTERVAL " + val_.AsString() : val_.AsString();
  }
  void Dump(std::ostream& o) const override { o << ToString(); }

 protected:
  // ParameterSlot rebinds the sniffed literal in place. The stored value is
  // what AsConstantValue().GetValue() and constant-folding observe.
  void ResetValue(Value value) { val_ = std::move(value); }

 public:
  [[nodiscard]] static tinylamb::Type TypeForValue(ValueType type) {
    switch (type) {
      case ValueType::kInt64:
        return {TypeTag::kBigInt};
      case ValueType::kDouble:
        return {TypeTag::kDouble};
      case ValueType::kNumeric:
        return {TypeTag::kNumeric};
      case ValueType::kVarChar:
        return {TypeTag::kVarChar};
      case ValueType::kBytes:
        return {TypeTag::kBytes};
      case ValueType::kDate:
        return {TypeTag::kDate};
      case ValueType::kTimestamp:
        return {TypeTag::kTimestamp};
      case ValueType::kDatetime:
        return {TypeTag::kDatetime};
      case ValueType::kTime:
        return {TypeTag::kTime};
      case ValueType::kInterval:
        return {TypeTag::kInterval};
      case ValueType::kArray:
        return {TypeTag::kArray};
      case ValueType::kNull:
      case ValueType::kStruct:
        return {TypeTag::kInvalid};
    }
    return {TypeTag::kInvalid};
  }

 private:
  Value val_;
  bool from_column_{false};
  bool is_bool_literal_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_CONSTANT_VALUE_HPP
