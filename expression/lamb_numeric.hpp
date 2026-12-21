/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_NUMERIC_HPP
#define TINYLAMB_EXPRESSION_LAMB_NUMERIC_HPP

#include <array>
#include <bit>
#include <cstdint>

#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/unary_expression.hpp"

namespace tinylamb {

// The frame contains words, not a C++ object with alignment or padding.
// Offsets point past all dense literal slots and are rebound on each call.
inline Value LambNumericLiteral(const int64_t* body) {
  return Value::Numeric(Numeric128::FromRaw(body[0],
                                            std::bit_cast<uint64_t>(body[1]),
                                            static_cast<uint8_t>(body[2])));
}

// The stage verifier has checked both operand types. Keep the AST's mixed
// decimal comparisons and arithmetic, including its checked errors. In
// particular an integer operand must not round through DOUBLE.
inline StatusOr<Value> EvaluateLambNumeric(const LambScalar::Inst& inst,
                                           const Value& lhs, const Value& rhs) {
  using enum LambScalar::Kind;
  switch (inst.kind) {
    case kUnary:
      return TryEvaluateUnary(inst.unary, lhs);
    case kBinary:
      return TryEvaluateBinary(inst.op, lhs, rhs);
    case kCallBuiltin:
      if (inst.arity == 2)
        return ExecuteFixedBuiltin(inst.builtin, std::array{lhs, rhs});
      return ExecuteFixedBuiltin(inst.builtin, {&lhs, 1});
    case kPromoteNumeric:
      // Conditional expressions preserve the exact integer at scale zero.
      // An explicit CAST AS NUMERIC instead uses the declared default scale.
      if (lhs.IsNull()) return Value();
      return Value::Numeric(Numeric128::FromInt64(lhs.value.int_value, 0));
    case kCast:
    case kSafeCast: {
      if (inst.type == ValueType::kNumeric) {
        auto result = CastToNumeric(lhs, NumericCastSpec::Decode(inst.rhs));
        if (inst.kind == kSafeCast && !result.HasValue() &&
            !MustAbortEvaluation(result.GetStatus()))
          return Value();
        return result;
      }
      const auto* target = inst.predicate_result            ? "BOOL"
                           : inst.type == ValueType::kInt64 ? "INT64"
                                                            : "FLOAT64";
      return TryCastValue(lhs, target, inst.type, inst.kind == kSafeCast);
    }
    default:
      return Status::kInvalidArgument;
  }
}
}  // namespace tinylamb
#endif
