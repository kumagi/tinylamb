/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_BATCH_HPP
#define TINYLAMB_EXPRESSION_JIT_BATCH_HPP

#include <array>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace tinylamb {

// The stage fixes each operator's input contract. Only callbacks and the
// active frame cross the native ABI. Neither is part of the compiled code.
class JitBatchKernel {
 public:
  enum class Input : uint8_t {
    kPassThrough,
    kDense,
    kSelection,
    kFilterProject
  };
  enum Callback : uint8_t {
    kBegin,
    kPull,
    kNonEmpty,
    kSelect,
    kTransform,
    kPublish,
    kYield,
    // Zero commits the pair. Positive resumes at the original filter.
    kTryPair,
    kCount
  };
  using Call = int32_t (*)(void*, uint32_t) noexcept;
  using Calls = std::array<Call, kCount>;

  JitBatchKernel(std::span<const Input> inputs, bool pull, bool dense);
  void Run(void* frame, const Calls& calls) const noexcept;
  [[nodiscard]] bool Native() const noexcept { return entry_ != nullptr; }

 private:
  struct Module;
  using Entry = void (*)(void*, const Call*);
  std::shared_ptr<const Module> module_;
  Entry entry_{};
  std::vector<Input> inputs_;
  bool pull_, dense_;
};

}  // namespace tinylamb
#endif
