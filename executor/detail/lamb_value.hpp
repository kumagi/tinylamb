/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP

#include <cstddef>
#include <optional>

namespace tinylamb {
struct LambValue {
  size_t producer, result;
  bool operator==(const LambValue&) const = default;
  // Each blocking writer defines adjacent Done and Ready results.
  [[nodiscard]] static std::optional<LambValue> ReadyAfter(
      std::optional<LambValue> done) {
    if (done) ++done->result;
    return done;
  }
  static LambValue State(size_t producer, size_t slot) {
    return {producer, slot + 1};
  }
};

// Result zero is the relation produced by the probe. The three other
// results refer to one build in the enclosing program, never a table address.
struct LambHashBuild {
  size_t producer;
  [[nodiscard]] LambValue State() const { return {producer, 1}; }
  [[nodiscard]] LambValue Done() const { return {producer, 2}; }
  [[nodiscard]] LambValue Ready() const {
    return *LambValue::ReadyAfter(Done());
  }
};

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP
