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

#include <cstddef>
#include <cstdint>
#include <string>

#include "common/log_message.hpp"

namespace tinylamb {

size_t Type::Size() const {
  switch (type_) {
    case TypeTag::kInteger:
      return sizeof(int32_t);
    case TypeTag::kBigInt:
      return sizeof(int64_t);
    case TypeTag::kDouble:
      return sizeof(double);
    case TypeTag::kVarChar:
    case TypeTag::kBytes:
    case TypeTag::kNumeric:
      return 0;
    case TypeTag::kDate:
      return sizeof(int64_t);
    // NOLINTNEXTLINE(bugprone-branch-clone) distinct intent in each branch
    case TypeTag::kArray:
      return 0;
    case TypeTag::kInvalid:
      // ResultType() reports kInvalid for "unknown" (an all-NULL CASE before
      // type resolution, an unbound parameter): a legitimate value, not a
      // bug.  Like the variable-width tags it has no fixed size, so report 0
      // instead of CHECK-crashing a size-estimation caller.
      return 0;
    default:
      CHECK_MSG(false, "Invalid type");
      return 0;
  }
}

std::string Type::ToString() const {
  switch (type_) {
    case TypeTag::kInteger:
      return "INTEGER";
    case TypeTag::kBigInt:
      return "BIGINT";
    case TypeTag::kDouble:
      return "DOUBLE";
    case TypeTag::kVarChar:
      return "VARCHAR";
    case TypeTag::kBytes:
      return "BYTES";
    case TypeTag::kNumeric:
      return "NUMERIC";
    case TypeTag::kDate:
      return "DATE";
    case TypeTag::kArray:
      return "ARRAY";
    // TypeTag also carries expression node kinds (see type.hpp). Render a
    // valid node kind by name instead of lumping it into "INVALID".
    case TypeTag::kBinaryExp:
      return "BINARY_EXP";
    case TypeTag::kColumnValue:
      return "COLUMN_VALUE";
    case TypeTag::kConstantValue:
      return "CONSTANT_VALUE";
    case TypeTag::kUnaryExp:
      return "UNARY_EXP";
    case TypeTag::kAggregateExp:
      return "AGGREGATE_EXP";
    case TypeTag::kCaseExp:
      return "CASE_EXP";
    case TypeTag::kInExp:
      return "IN_EXP";
    case TypeTag::kFunctionCallExp:
      return "FUNCTION_CALL_EXP";
    case TypeTag::kQueryExp:
      return "QUERY_EXP";
    case TypeTag::kIntervalExp:
      return "INTERVAL_EXP";
    case TypeTag::kArrayExp:
      return "ARRAY_EXP";
    case TypeTag::kCastExp:
      return "CAST_EXP";
    case TypeTag::kWindowFunctionExp:
      return "WINDOW_FUNCTION_EXP";
    case TypeTag::kLambdaExp:
      return "LAMBDA_EXP";
    default:
      return "INVALID";
  }
}

}  // namespace tinylamb
