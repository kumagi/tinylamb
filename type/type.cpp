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
      return sizeof(int64_t);
    case TypeTag::kDouble:
      return sizeof(double);
    case TypeTag::kVarChar:
    case TypeTag::kBytes:
    case TypeTag::kNumeric:
    case TypeTag::kArray:
    case TypeTag::kInvalid:  // Unresolved/unknown type has no fixed width.
      return 0;
    default:
      CHECK_MSG(false, "Invalid type");
      return 0;
  }
}

std::string Type::ToString() const {
  static constexpr std::array<std::pair<TypeTag, const char*>, 22> kNames = {{
      {TypeTag::kInteger, "INTEGER"},
      {TypeTag::kBigInt, "BIGINT"},
      {TypeTag::kDouble, "DOUBLE"},
      {TypeTag::kVarChar, "VARCHAR"},
      {TypeTag::kBytes, "BYTES"},
      {TypeTag::kNumeric, "NUMERIC"},
      {TypeTag::kDate, "DATE"},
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
