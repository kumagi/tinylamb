/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

#include "common/status_or.hpp"

namespace tinylamb {
// Borrow both inputs until WriteTo. Compute the exact byte count before the
// caller reserves output space, including a partial final pattern.
class PaddedText {
 public:
  static StatusOr<PaddedText> Prepare(std::string_view input, bool bytes,
                                      int64_t length, std::string_view pattern,
                                      bool left);

  size_t Size() const noexcept {
    return input_.size() + repeats_ * pattern_.size() + tail_.size();
  }
  void WriteTo(char* dst) const noexcept;

 private:
  PaddedText(std::string_view input, bool left) : input_(input), left_(left) {}
  std::string_view input_, pattern_, tail_;
  size_t repeats_{};
  bool left_;
};
}  // namespace tinylamb
