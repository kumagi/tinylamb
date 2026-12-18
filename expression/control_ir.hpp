/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_CONTROL_IR_HPP
#define TINYLAMB_EXPRESSION_CONTROL_IR_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace tinylamb {

// Runtime ABI of a lowered basic block. A negative result aborts, zero
// branches to the alternate successor, positive falls through. Frames and
// function addresses are execution bindings, never part of the code cache.
class LowControl {
 public:
  using Call = int32_t (*)(void*, uint32_t) noexcept;
  struct Block {
    Call call;
    uint32_t operand;
    uint32_t alternate;
  };
  static constexpr uint32_t kExit = UINT32_MAX;
  explicit LowControl(std::span<const Block> blocks);
  void Run(void* frame) const noexcept;
  [[nodiscard]] bool Native() const noexcept { return entry_ != nullptr; }
  [[nodiscard]] size_t Size() const noexcept { return calls_.size(); }

 private:
  struct Module;
  using Entry = void (*)(void*, const Call*);
  std::shared_ptr<const Module> module_;
  Entry entry_{};
  std::vector<Call> calls_;
  std::vector<Block> interpreted_;
};

}  // namespace tinylamb
#endif
