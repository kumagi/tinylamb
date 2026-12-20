/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_REVERSED_TEXT_HPP
#define TINYLAMB_EXPRESSION_REVERSED_TEXT_HPP

#include <algorithm>
#include <cstring>
#include <string_view>

namespace tinylamb {
// STRING groups a leading byte with all following continuation bytes.
// As in the AST, continuation bytes with no leader have no output.
class ReversedText {
 public:
  ReversedText(std::string_view input, bool bytes)
      : input_(input), bytes_(bytes) {
    if (!bytes_)
      while (!input_.empty() && Continuation(input_.front()))
        input_.remove_prefix(1);
  }
  [[nodiscard]] size_t Size() const { return input_.size(); }
  void WriteTo(char* dst) const {
    if (input_.empty()) return;
    if (bytes_) {
      std::reverse_copy(input_.begin(), input_.end(), dst);
      return;
    }
    for (size_t end = input_.size(); end;) {
      size_t start = end - 1;
      while (start && Continuation(input_[start])) --start;
      std::memcpy(dst, input_.data() + start, end - start);
      dst += end - start;
      end = start;
    }
  }

 private:
  static bool Continuation(char c) {
    return (static_cast<unsigned char>(c) & 0xc0) == 0x80;
  }
  std::string_view input_;
  bool bytes_;
};
}  // namespace tinylamb
#endif
