/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_TEXT_ENCODING_HPP
#define TINYLAMB_EXPRESSION_TEXT_ENCODING_HPP

#include <string_view>

#include "common/status_or.hpp"
#include "expression/function_registry.hpp"

namespace tinylamb {
// Validate once before reserving the exact result size. Keep the input
// alive and immutable until WriteTo finishes, including embedded NULs.
class TextEncoding {
 public:
  static constexpr bool Decodes(ScalarFunctionId id) {
    using enum ScalarFunctionId;
    return id == kFromHex || id == kFromBase32 || id == kFromBase64;
  }
  static constexpr bool Encodes(ScalarFunctionId id) {
    using enum ScalarFunctionId;
    return id == kToHex || id == kToBase32 || id == kToBase64 ||
           id == kSafeConvertBytesToString;
  }
  static StatusOr<TextEncoding> Prepare(ScalarFunctionId id,
                                        std::string_view input);
  [[nodiscard]] size_t Size() const noexcept { return size_; }
  void WriteTo(char* out) const noexcept;

 private:
  TextEncoding(ScalarFunctionId id, std::string_view input, size_t size)
      : id_(id), input_(input), size_(size) {}
  ScalarFunctionId id_;
  std::string_view input_;
  size_t size_;
};
}  // namespace tinylamb
#endif
