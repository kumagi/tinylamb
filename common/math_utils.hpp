/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_MATH_UTILS_HPP
#define TINYLAMB_MATH_UTILS_HPP

#include <cinttypes>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <optional>

namespace tinylamb {

// A Newton-Raphson step refines the estimate from std::cbrt. For example,
// some libm implementations return 3.0000000000000004 for cbrt(27), and
// this refinement yields 3.0 in that case.
inline double AccurateCbrt(double v) {
  const double c = std::cbrt(v);
  if (v == 0.0 || !std::isfinite(c)) {
    return c;
  }
  return (2.0 * c + v / (c * c)) / 3.0;
}

// FLOAT64 -> INT64 without the [conv.fpint] UB of a bare static_cast on
// NaN, +-inf or |x| >= 2^63: NaN maps to 0, out-of-range values saturate.
inline int64_t SaturatingDoubleToInt64(double d) {
  if (std::isnan(d)) {
    return 0;
  }
  // 2^63 is exactly representable; every double below it truncates safely.
  constexpr double kTwo63 = 9223372036854775808.0;
  if (d >= kTwo63) {
    return INT64_MAX;
  }
  if (d < -kTwo63) {
    return INT64_MIN;
  }
  return static_cast<int64_t>(d);
}

inline int64_t SaturatingUnsignedToInt64(uint64_t value) {
  return value > static_cast<uint64_t>(INT64_MAX) ? INT64_MAX
                                                  : static_cast<int64_t>(value);
}

// ROUND / TRUNC of a FLOAT64 to `digits` decimal places. Shared by the AST
// evaluator and the relational evaluator so both agree at the extremes:
// - returns std::nullopt when a finite input rounds to a non-finite result
//   (floating-point overflow, e.g. ROUND(1.7e308, -308) -> 2e308);
// - positive digits in [309, 324] (where 10^digits overflows double, yet small
//   normal/subnormal values still have meaningful decimal digits) use two-step
//   scaling plus exact decimal parsing so the final rescaling does not
//   double-round (e.g. ROUND(3.001e-308, 309) == 3.0e-308);
// - digits > 324 are finer than 0.25 ULP of the smallest subnormal (5e-324),
//   leaving every finite double unchanged;
// - digits <= -309 are coarser than half of DBL_MAX, yielding signed zero.
inline std::optional<double> ScaleRoundDouble(double val, int64_t digits,
                                              bool truncate) {
  if (!std::isfinite(val)) {
    return val;
  }
  const auto apply = [truncate](double x) {
    return truncate ? std::trunc(x) : std::round(x);
  };
  if (digits >= 0) {
    // Beyond 324 fractional digits, 10^-digits < 0.25 * 2^-1074, so even the
    // smallest subnormal double rounds back to itself.
    if (digits > 324 || val == 0.0) {
      return val;
    }
    if (digits <= 308) {
      const double factor = std::pow(10.0, static_cast<double>(digits));
      const double scaled = val * factor;
      if (!std::isfinite(scaled)) {
        return val;
      }
      const double result = apply(scaled) / factor;
      if (!std::isfinite(result)) {
        return std::nullopt;
      }
      return result;
    }
    // 309 <= digits <= 324: 10^digits overflows double, so scale in two steps
    // (1e300 and 10^(digits - 300)). Any finite value whose product overflows
    // or reaches 2^52 is already an integer at this precision and returns val.
    constexpr double kStep1 = 1e300;
    const double step2 = std::pow(10.0, static_cast<double>(digits - 300));
    const double s1 = val * kStep1;
    if (!std::isfinite(s1)) {
      return val;
    }
    const double s2 = s1 * step2;
    if (!std::isfinite(s2)) {
      return val;
    }
    constexpr double kTwo52 = 4503599627370496.0;
    if (std::abs(s2) >= kTwo52) {
      return val;
    }
    const double rounded = apply(s2);
    if (rounded == 0.0) {
      return std::copysign(0.0, val);
    }
    // Parse "<int>e-<digits>" so the final division by 10^digits is correctly
    // rounded to the nearest IEEE-754 double without two-step rounding drift.
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%" PRId64 "e-%" PRId64,
                  static_cast<int64_t>(rounded), digits);
    const double result = std::strtod(buf, nullptr);
    if (!std::isfinite(result)) {
      return std::nullopt;
    }
    return result;
  }
  // Every finite double has |val| < 1.8e308 < 0.5 * 10^309, so rounding or
  // truncating to 10^309 or coarser always yields signed zero.
  if (digits <= -309) {
    return std::copysign(0.0, val);
  }
  const double factor = std::pow(10.0, static_cast<double>(-digits));
  const double result = apply(val / factor) * factor;
  if (!std::isfinite(result)) {
    return std::nullopt;
  }
  return result;
}

}  // namespace tinylamb

#endif  // TINYLAMB_MATH_UTILS_HPP
