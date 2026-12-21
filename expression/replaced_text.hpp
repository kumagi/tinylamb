/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_REPLACED_TEXT_HPP
#define TINYLAMB_EXPRESSION_REPLACED_TEXT_HPP

#include <cstdint>
#include <cstring>
#include <string_view>

#include "common/status_or.hpp"

namespace tinylamb {
// All three inputs are borrowed until WriteTo finishes. Only search the
// unconsumed input, even when a replacement contains the pattern.
class ReplacedText {
 public:
  static StatusOr<ReplacedText> Prepare(std::string_view input,
                                        std::string_view from,
                                        std::string_view to) {
    ReplacedText text(input, from, to);
    if (!text.Visit([&](std::string_view part) {
          if (part.size() > UINT32_MAX - text.bytes_) return false;
          text.bytes_ += part.size();
          return true;
        }))
      return Status::kTooBigData;
    return text;
  }

  size_t Size() const noexcept { return bytes_; }
  void WriteTo(char* dst) const noexcept {
    Visit([&](std::string_view part) {
      if (!part.empty()) {
        std::memcpy(dst, part.data(), part.size());
        dst += part.size();
      }
      return true;
    });
  }

 private:
  ReplacedText(std::string_view input, std::string_view from,
               std::string_view to)
      : input_(input), from_(from), to_(to) {}
  bool Visit(auto emit) const noexcept {
    auto rest = input_;
    while (!from_.empty()) {
      const auto pos = rest.find(from_);
      if (pos == std::string_view::npos) break;
      if (!emit(rest.substr(0, pos)) || !emit(to_)) return false;
      rest.remove_prefix(pos + from_.size());
    }
    return emit(rest);
  }
  std::string_view input_, from_, to_;
  size_t bytes_{};
};
}  // namespace tinylamb
#endif
