/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_BATCH_HPP
#define TINYLAMB_EXPRESSION_JIT_BATCH_HPP

#include <array>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// Thin per-stage batch control loop (Tier C0). Executes directly in C++ rather
// than invoking LLVM codegen or occupying JIT code-cache budget.
class JitBatchKernel {
 public:
  enum class Input : uint8_t { kPassThrough, kDense, kSelection, kStage };
  enum Callback : uint8_t {
    kBegin,
    kPull,
    kNonEmpty,
    kSelect,
    kTransform,
    kPublish,
    kYield,
    // Positive returns the number of consecutive operator slots committed by
    // the fused stage. Zero resumes at the original operator. Negative stops.
    kTryStage,
    kCount
  };
  using Call = int32_t (*)(void*, uint32_t) noexcept;
  using Calls = std::array<Call, kCount>;

  JitBatchKernel(std::span<const Input> inputs, bool pull, bool dense);
  void Run(void* frame, const Calls& calls) const noexcept;
  [[nodiscard]] bool Native() const noexcept { return false; }

 private:
  std::vector<Input> inputs_;
  bool pull_, dense_;
};

}  // namespace tinylamb
#endif
