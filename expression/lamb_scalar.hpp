/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP
#define TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP

#include <cstdint>
#include <vector>

#include "common/constants.hpp"

namespace tinylamb {

// One pure, ordered INT64 expression in a LambIR stage. Instruction i
// defines value i. Only input and literal ordinals cross the kernel ABI.
struct LambScalar {
  struct Input {
    const int64_t* values;
    const uint64_t* nulls;
  };
  enum class Kind : uint8_t { kInput, kLiteral, kBinary };
  struct Inst {
    Kind kind;
    uint32_t lhs;
    uint32_t rhs{};
    BinaryOperation op{};
    bool operator==(const Inst&) const = default;
  };
  std::vector<Inst> code;
  bool operator==(const LambScalar&) const = default;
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
          if (inst.lhs != (inst.kind == Kind::kInput ? inputs++ : literals++) ||
              inst.rhs != 0 || inst.op != BinaryOperation{})
            return false;
          break;
        case Kind::kBinary:
          if (inst.lhs >= id || inst.rhs >= id ||
              (inst.op != BinaryOperation::kAdd &&
               inst.op != BinaryOperation::kMultiply &&
               inst.op != BinaryOperation::kSubtract &&
               !(id + 1 == code.size() && IsComparison(inst.op))))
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
