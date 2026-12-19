/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP
#define TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP

#include <cstdint>
#include <optional>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

// One pure, ordered numeric expression in a LambIR stage. Instruction i
// defines value i. Only input and literal ordinals cross the kernel ABI.
struct LambScalar {
  struct Input {
    const void* values;  // int64_t[] or double[] according to the input type.
    const uint64_t* nulls;
  };
  enum class Kind : uint8_t { kInput, kLiteral, kBinary };
  struct Inst {
    Kind kind;
    uint32_t lhs;
    uint32_t rhs{};
    BinaryOperation op{};
    ValueType type{ValueType::kInt64};
    bool operator==(const Inst&) const = default;
  };
  std::vector<Inst> code;
  bool operator==(const LambScalar&) const = default;
  [[nodiscard]] static std::optional<ValueType> BinaryResult(
      BinaryOperation op, ValueType lhs, ValueType rhs) noexcept {
    using enum ValueType;
    if ((lhs != kInt64 && lhs != kDouble) || (rhs != kInt64 && rhs != kDouble))
      return {};
    if (IsComparison(op)) return kInt64;
    if (op == BinaryOperation::kDivide) return kDouble;
    if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
        op != BinaryOperation::kMultiply)
      return {};
    return lhs == kDouble || rhs == kDouble ? kDouble : kInt64;
  }
  [[nodiscard]] bool IsPredicate() const noexcept {
    return !code.empty() && code.back().kind == Kind::kBinary &&
           IsComparison(code.back().op);
  }
  [[nodiscard]] bool Valid() const noexcept {
    uint32_t inputs = 0, literals = 0, id = 0;
    if (code.empty() || code.size() > UINT32_MAX) return false;
    for (const auto& inst : code) {
      switch (inst.kind) {
        case Kind::kInput:
        case Kind::kLiteral:
          if ((inst.type != ValueType::kInt64 &&
               inst.type != ValueType::kDouble) ||
              inst.lhs != (inst.kind == Kind::kInput ? inputs++ : literals++) ||
              inst.rhs != 0 || inst.op != BinaryOperation{})
            return false;
          break;
        case Kind::kBinary:
          if (inst.lhs >= id || inst.rhs >= id ||
              (id + 1 != code.size() && IsComparison(inst.op)) ||
              BinaryResult(inst.op, code[inst.lhs].type, code[inst.rhs].type) !=
                  inst.type)
            return false;
          break;
        default:
          return false;
      }
      ++id;
    }
    return inputs != 0 && code.back().kind == Kind::kBinary;
  }
};
static_assert(sizeof(LambScalar::Inst) <= 16);
}  // namespace tinylamb
#endif
