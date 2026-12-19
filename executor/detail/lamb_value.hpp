/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP

#include <cstddef>

namespace tinylamb {
struct LambValue {
  size_t producer, result;
  bool operator==(const LambValue&) const = default;
  static LambValue State(size_t producer, size_t slot) {
    return {producer, slot + 1};
  }
};

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_LAMB_VALUE_HPP
