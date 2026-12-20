/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_REPEATED_TEXT_HPP
#define TINYLAMB_EXPRESSION_REPEATED_TEXT_HPP

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "common/status_or.hpp"

namespace tinylamb {
// Validate the SQL limit before asking either the AST string or the stage
// arena for storage. The borrowed input must outlive WriteTo.
class RepeatedText {
 public:
  static StatusOr<RepeatedText> Prepare(std::string_view text, int64_t count) {
    if (count < 0)
      return StatusError(
          StatusCode::kInvalidArgument,
          "Second argument (repeat count) for REPEAT cannot be negative");
    constexpr size_t limit = 1000000;
    if (!text.empty() && static_cast<uint64_t>(count) > limit / text.size())
      return StatusError(
          StatusCode::kInvalidArgument,
          "Output of REPEAT exceeds max allowed output size of 1MB");
    return RepeatedText(text, text.size() * static_cast<size_t>(count));
  }

  size_t Size() const noexcept { return bytes_; }
  void WriteTo(char* dst) const noexcept {
    if (!bytes_) return;
    std::memcpy(dst, text_.data(), text_.size());
    for (size_t filled = text_.size(); filled < bytes_; filled *= 2)
      std::memcpy(dst + filled, dst, std::min(filled, bytes_ - filled));
  }

 private:
  RepeatedText(std::string_view text, size_t bytes)
      : text_(text), bytes_(bytes) {}
  std::string_view text_;
  size_t bytes_;
};
}  // namespace tinylamb
#endif
