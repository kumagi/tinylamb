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

#include <array>
#include <bit>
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

namespace detail {

// Fixed-capacity unsigned big integer on the stack for exact IEEE-754 double
// decimal scaling in ScaleRoundDouble (max needed width <= 1130 bits < 40 *
// 32).
struct ExactDecimalBigUInt {
  static constexpr size_t kMaxLimbs = 40;
  std::array<uint32_t, kMaxLimbs> limbs{};
  size_t size{0};

  void SetU64(uint64_t v) noexcept {
    size = 0;
    if (v != 0) {
      limbs[size++] = static_cast<uint32_t>(v);
      const auto hi = static_cast<uint32_t>(v >> 32U);
      if (hi != 0) {
        limbs[size++] = hi;
      }
    }
  }

  void MulU32(uint32_t m) noexcept {
    if (size == 0 || m == 1) {
      return;
    }
    uint64_t carry = 0;
    for (size_t i = 0; i < size; ++i) {
      const uint64_t prod = (static_cast<uint64_t>(limbs[i]) * m) + carry;
      limbs[i] = static_cast<uint32_t>(prod);
      carry = prod >> 32U;
    }
    if (carry != 0) {
      limbs[size++] = static_cast<uint32_t>(carry);
    }
  }

  void MulPow5(int exp5) noexcept {
    // 5^13 = 1,220,703,125 < 2^32.
    static constexpr uint32_t kPow5_13 = 1220703125U;
    while (exp5 >= 13) {
      MulU32(kPow5_13);
      exp5 -= 13;
    }
    uint32_t rem = 1;
    while (exp5-- > 0) {
      rem *= 5U;
    }
    if (rem > 1) {
      MulU32(rem);
    }
  }

  void ShiftLeft(int bits) noexcept {
    if (size == 0 || bits <= 0) {
      return;
    }
    const size_t word_shift = static_cast<size_t>(bits) >> 5U;
    const unsigned bit_shift = static_cast<unsigned>(bits) & 31U;
    if (bit_shift == 0) {
      for (size_t i = size; i-- > 0;) {
        limbs[i + word_shift] = limbs[i];
      }
      for (size_t i = 0; i < word_shift; ++i) {
        limbs[i] = 0;
      }
      size += word_shift;
      return;
    }
    const uint32_t top = limbs[size - 1] >> (32U - bit_shift);
    if (top != 0) {
      limbs[size + word_shift] = top;
    }
    for (size_t i = size - 1; i > 0; --i) {
      limbs[i + word_shift] =
          (limbs[i] << bit_shift) | (limbs[i - 1] >> (32U - bit_shift));
    }
    limbs[word_shift] = limbs[0] << bit_shift;
    for (size_t i = 0; i < word_shift; ++i) {
      limbs[i] = 0;
    }
    size += word_shift + (top != 0 ? 1U : 0U);
  }

  void ShiftRight1() noexcept {
    uint32_t carry = 0;
    for (size_t i = size; i-- > 0;) {
      const uint32_t next_carry = limbs[i] & 1U;
      limbs[i] = (limbs[i] >> 1U) | (carry << 31U);
      carry = next_carry;
    }
    while (size > 0 && limbs[size - 1] == 0) {
      --size;
    }
  }

  [[nodiscard]] int BitLength() const noexcept {
    if (size == 0) {
      return 0;
    }
    return static_cast<int>((size - 1) * 32U) +
           (32 - std::countl_zero(limbs[size - 1]));
  }

  [[nodiscard]] int Compare(const ExactDecimalBigUInt& other) const noexcept {
    if (size != other.size) {
      return size < other.size ? -1 : 1;
    }
    for (size_t i = size; i-- > 0;) {
      if (limbs[i] != other.limbs[i]) {
        return limbs[i] < other.limbs[i] ? -1 : 1;
      }
    }
    return 0;
  }

  void Sub(const ExactDecimalBigUInt& other) noexcept {
    uint64_t borrow = 0;
    for (size_t i = 0; i < size; ++i) {
      const uint64_t rhs = (i < other.size ? other.limbs[i] : 0U) + borrow;
      if (limbs[i] >= rhs) {
        limbs[i] -= static_cast<uint32_t>(rhs);
        borrow = 0;
      } else {
        limbs[i] = static_cast<uint32_t>((uint64_t{1} << 32U) + limbs[i] - rhs);
        borrow = 1;
      }
    }
    while (size > 0 && limbs[size - 1] == 0) {
      --size;
    }
  }
};

}  // namespace detail

// ROUND / TRUNC of a FLOAT64 to `digits` decimal places. Shared by the AST
// evaluator and the relational evaluator so both agree at every precision:
// - returns std::nullopt when a finite input rounds to a non-finite result
//   (floating-point overflow, e.g. ROUND(1.7e308, -308) -> 2e308);
// - returns `val` unchanged whenever 10^-digits < 0.5 * ULP_down(val), where
//   neither rounding nor truncation can move `val` closer to any adjacent
//   double (e.g. ROUND/TRUNC(1.3599999999999999, 18));
// - computes the exact decimal quotient/remainder of |val| * 10^digits and
//   converts back via strtod("<sign><int>e<-digits>") for a single correctly
//   rounded IEEE-754 conversion with no double-rounding across all digits in
//   [-308, 324] (including 309..324 where 10^digits overflows double);
// - digits > 324 leave every finite double unchanged;
// - digits <= -309 are coarser than half of DBL_MAX, yielding signed zero.
inline std::optional<double> ScaleRoundDouble(double val, int64_t digits,
                                              bool truncate) {
  if (!std::isfinite(val) || val == 0.0) {
    return val;
  }
  if (digits == 0) {
    return truncate ? std::trunc(val) : std::round(val);
  }
  // Every finite double has |val| < 1.8e308 < 0.5 * 10^309, so rounding or
  // truncating to 10^309 or coarser always yields signed zero.
  if (digits <= -309) {
    return std::copysign(0.0, val);
  }
  // Beyond 324 fractional digits, 10^-digits < 0.25 * 2^-1074, so even the
  // smallest subnormal double rounds back to itself.
  if (digits > 324) {
    return val;
  }
  const double abs_val = std::abs(val);
  constexpr double kTwo52 = 4503599627370496.0;
  if (digits > 0 && abs_val >= kTwo52) {
    return val;
  }
  if (digits < 0 && abs_val < 0.5) {
    return std::copysign(0.0, val);
  }
  // Exact ULP toward zero (Sterbenz-exact power of 2). When
  // 10^-digits < 0.5 * d_down, both ROUND and TRUNC stay strictly within half
  // an ULP of `val`, so the nearest IEEE-754 double is guaranteed to be `val`.
  const double d_down = abs_val - std::nextafter(abs_val, 0.0);
  const int p = std::ilogb(d_down);
  if (digits >=
      static_cast<int64_t>(std::floor((1 - p) * 0.3010299956639812)) + 2) {
    return val;
  }

  // Decompose abs_val == mantissa * 2^exp2_val with odd mantissa < 2^53.
  int frexp_exp = 0;
  const double norm = std::frexp(abs_val, &frexp_exp);
  auto mantissa = static_cast<uint64_t>(std::ldexp(norm, 53));
  const int tz = std::countr_zero(mantissa);
  mantissa >>= tz;
  const int exp2_val = frexp_exp - 53 + tz;

  const int exp2 = exp2_val + static_cast<int>(digits);
  const int exp5 = static_cast<int>(digits);

  detail::ExactDecimalBigUInt num;
  detail::ExactDecimalBigUInt den;
  num.SetU64(mantissa);
  den.SetU64(1);
  if (exp5 > 0) {
    num.MulPow5(exp5);
  } else if (exp5 < 0) {
    den.MulPow5(-exp5);
  }
  if (exp2 > 0) {
    num.ShiftLeft(exp2);
  } else if (exp2 < 0) {
    den.ShiftLeft(-exp2);
  }

  // Exact integer quotient Q = floor(num / den) and remainder R in `num`.
  // The ULP guard above guarantees Q < 2^58, so shift < 64.
  uint64_t q = 0;
  const int num_bits = num.BitLength();
  const int den_bits = den.BitLength();
  if (num_bits >= den_bits) {
    const int shift = num_bits - den_bits;
    detail::ExactDecimalBigUInt den_shifted = den;
    den_shifted.ShiftLeft(shift);
    for (int s = shift; s >= 0; --s) {
      if (num.Compare(den_shifted) >= 0) {
        num.Sub(den_shifted);
        q |= (uint64_t{1} << s);
      }
      den_shifted.ShiftRight1();
    }
  }
  if (!truncate) {
    // Round half away from zero: increment Q iff 2 * R >= den.
    num.ShiftLeft(1);
    if (num.Compare(den) >= 0) {
      ++q;
    }
  }
  if (q == 0) {
    return std::copysign(0.0, val);
  }

  // Parse "<sign><q>e<-digits>" so the final rescaling is correctly rounded
  // to the nearest IEEE-754 double in a single step.
  std::array<char, 64> buf{};
  const int written =
      std::snprintf(buf.data(), buf.size(), "%s%" PRIu64 "e%" PRId64,
                    std::signbit(val) ? "-" : "", q, -digits);
  if (written < 0 || static_cast<size_t>(written) >= buf.size()) {
    return std::nullopt;
  }
  const double result = std::strtod(buf.data(), nullptr);
  if (!std::isfinite(result)) {
    return std::nullopt;
  }
  return result;
}

}  // namespace tinylamb

#endif  // TINYLAMB_MATH_UTILS_HPP
