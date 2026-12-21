/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/type.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>

#include "common/log_message.hpp"

namespace tinylamb {

size_t Type::Size() const {
  switch (type_) {
    case TypeTag::kInteger:
      return sizeof(int32_t);
    case TypeTag::kBigInt:
    case TypeTag::kDate:
    case TypeTag::kTime:
      return sizeof(int64_t);
    case TypeTag::kTimestamp:
    case TypeTag::kDatetime:
      return sizeof(int64_t) + sizeof(uint32_t);
    case TypeTag::kInterval:
      return 3 * sizeof(int64_t);
    case TypeTag::kDouble:
      return sizeof(double);
    case TypeTag::kVarChar:
    case TypeTag::kBytes:
    case TypeTag::kNumeric:
    case TypeTag::kArray:
    case TypeTag::kInvalid:
      return 0;
    default:
      CHECK_MSG(false, "Invalid type");
      return 0;
  }
}

std::string Type::ToString() const {
  static constexpr std::array<std::pair<TypeTag, const char*>, 26> kNames = {{
      {TypeTag::kInteger, "INTEGER"},
      {TypeTag::kBigInt, "BIGINT"},
      {TypeTag::kDouble, "DOUBLE"},
      {TypeTag::kVarChar, "VARCHAR"},
      {TypeTag::kBytes, "BYTES"},
      {TypeTag::kNumeric, "NUMERIC"},
      {TypeTag::kDate, "DATE"},
      {TypeTag::kTimestamp, "TIMESTAMP"},
      {TypeTag::kDatetime, "DATETIME"},
      {TypeTag::kTime, "TIME"},
      {TypeTag::kInterval, "INTERVAL"},
      {TypeTag::kArray, "ARRAY"},
      {TypeTag::kBinaryExp, "BINARY_EXP"},
      {TypeTag::kColumnValue, "COLUMN_VALUE"},
      {TypeTag::kConstantValue, "CONSTANT_VALUE"},
      {TypeTag::kUnaryExp, "UNARY_EXP"},
      {TypeTag::kAggregateExp, "AGGREGATE_EXP"},
      {TypeTag::kCaseExp, "CASE_EXP"},
      {TypeTag::kInExp, "IN_EXP"},
      {TypeTag::kFunctionCallExp, "FUNCTION_CALL_EXP"},
      {TypeTag::kQueryExp, "QUERY_EXP"},
      {TypeTag::kIntervalExp, "INTERVAL_EXP"},
      {TypeTag::kArrayExp, "ARRAY_EXP"},
      {TypeTag::kCastExp, "CAST_EXP"},
      {TypeTag::kWindowFunctionExp, "WINDOW_FUNCTION_EXP"},
      {TypeTag::kLambdaExp, "LAMBDA_EXP"},
  }};
  for (const auto& [tag, name] : kNames) {
    if (type_ == tag) {
      return name;
    }
  }
  return "INVALID";
}

}  // namespace tinylamb
