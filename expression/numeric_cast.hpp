/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_NUMERIC_CAST_HPP
#define TINYLAMB_EXPRESSION_NUMERIC_CAST_HPP

#include <cstdint>
#include <string_view>

#include "common/status_or.hpp"
#include "type/value.hpp"

namespace tinylamb {
// The effective Numeric128 target after parsing the SQL type parameters.
// A zero immediate is reserved for the default target.
struct NumericCastSpec {
  uint8_t precision = Numeric128::kDefaultPrecision;
  uint8_t scale = Numeric128::kDefaultScale;

  [[nodiscard]] constexpr uint32_t Encode() const {
    return precision == Numeric128::kDefaultPrecision &&
                   scale == Numeric128::kDefaultScale
               ? 0U
               : (uint32_t{precision} << 8) | scale;
  }
  static constexpr NumericCastSpec Decode(uint32_t word) {
    if (!word) return {};
    return {static_cast<uint8_t>(word >> 8), static_cast<uint8_t>(word)};
  }
  static constexpr bool Valid(uint32_t word) {
    const auto spec = Decode(word);
    return spec.precision && spec.precision <= Numeric128::kMaxPrecision &&
           spec.scale <= spec.precision && spec.Encode() == word;
  }
};
[[nodiscard]] StatusOr<NumericCastSpec> ResolveNumericCast(
    std::string_view upper);
[[nodiscard]] StatusOr<Value> CastToNumeric(const Value& value,
                                            NumericCastSpec spec);
}  // namespace tinylamb
#endif
