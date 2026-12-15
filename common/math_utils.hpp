/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_MATH_UTILS_HPP
#define TINYLAMB_MATH_UTILS_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <cinttypes>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>

namespace tinylamb {

// One Newton-Raphson step refines std::cbrt (e.g. cbrt(27) == 3.0).
inline double AccurateCbrt(double v) {
  const double c = std::cbrt(v);
  if (v == 0.0 || !std::isfinite(c)) {
    return c;
  }
  return (2.0 * c + v / (c * c)) / 3.0;
}

// Saturating FLOAT64 -> INT64 (NaN -> 0).
inline int64_t SaturatingDoubleToInt64(double d) {
  if (std::isnan(d)) {
    return 0;
  }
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

// Stack unsigned bigint for exact IEEE-754 decimal scaling (<= 1130 bits).
struct ExactDecimalBigUInt {
  static constexpr size_t kMaxLimbs = 40;
  std::array<uint32_t, kMaxLimbs> limbs{};
  size_t size{0};

  void SetU64(uint64_t v) noexcept {
    size = 0;
    if (v != 0) {
      limbs[size++] = static_cast<uint32_t>(v);
      if (const auto hi = static_cast<uint32_t>(v >> 32U); hi != 0) {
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
    static constexpr uint32_t kPow5_13 = 1220703125U;  // 5^13 < 2^32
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
    const size_t wsh = static_cast<size_t>(bits) >> 5U;
    const unsigned bsh = static_cast<unsigned>(bits) & 31U;
    uint32_t top = 0;
    if (bsh == 0) {
      for (size_t i = size; i-- > 0;) {
        limbs[i + wsh] = limbs[i];
      }
    } else {
      top = limbs[size - 1] >> (32U - bsh);
      if (top != 0) {
        limbs[size + wsh] = top;
      }
      for (size_t i = size - 1; i > 0; --i) {
        limbs[i + wsh] = (limbs[i] << bsh) | (limbs[i - 1] >> (32U - bsh));
      }
      limbs[wsh] = limbs[0] << bsh;
    }
    std::fill_n(limbs.data(), wsh, uint32_t{0});
    size += wsh + (top != 0 ? 1U : 0U);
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
    return size == 0 ? 0
                     : static_cast<int>((size - 1) * 32U) +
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
      borrow = limbs[i] < rhs ? 1U : 0U;
      limbs[i] = static_cast<uint32_t>((borrow ? (uint64_t{1} << 32U) : 0U) +
                                       limbs[i] - rhs);
    }
    while (size > 0 && limbs[size - 1] == 0) {
      --size;
    }
  }
};

// Exact 10^d in IEEE-754 binary64 for 0 <= d <= 22 (5^22 < 2^53).
inline constexpr std::array<double, 23> kPow10 = {
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
    1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
};

// Exact fast path for `digits` in [1, 22] away from rounding boundaries.
inline std::optional<double> TryScaleRoundDoubleFast(double val, int64_t digits,
                                                     bool truncate) noexcept {
  const double scale = kPow10[static_cast<size_t>(digits)];
  const double abs_scaled = std::abs(val) * scale;
  if (abs_scaled < 0.5) {
    return std::copysign(0.0, val);
  }
  constexpr double kMaxFastScaled = 1125899906842624.0;  // 2^50
  if (abs_scaled >= kMaxFastScaled) {
    return std::nullopt;
  }
  const double i = static_cast<double>(static_cast<int64_t>(abs_scaled));
  const double frac = abs_scaled - i;
  const double margin =
      (2.0 * std::numeric_limits<double>::epsilon()) * abs_scaled;
  if (truncate) {
    return (frac > margin && (1.0 - frac) > margin)
               ? std::optional<double>(std::copysign(i / scale, val))
               : std::nullopt;
  }
  if (std::abs(frac - 0.5) > margin) {
    return std::copysign((frac > 0.5 ? i + 1.0 : i) / scale, val);
  }
  return std::nullopt;
}

inline std::optional<double> ScaleRoundDoubleExact(double val, int64_t digits,
                                                   bool truncate) {
  if (!std::isfinite(val) || val == 0.0) {
    return val;
  }
  if (digits == 0) {
    return truncate ? std::trunc(val) : std::round(val);
  }
  if (digits <= -309) {
    return std::copysign(0.0, val);
  }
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
  // If 10^-digits < 0.5 * ULP_down(val), rounding leaves `val` unchanged.
  const double d_down = abs_val - std::nextafter(abs_val, 0.0);
  if (digits >= static_cast<int64_t>(
                    std::floor((1 - std::ilogb(d_down)) * 0.3010299956639812)) +
                    2) {
    return val;
  }

  int frexp_exp = 0;
  const double norm = std::frexp(abs_val, &frexp_exp);
  auto mantissa = static_cast<uint64_t>(std::ldexp(norm, 53));
  const int tz = std::countr_zero(mantissa);
  mantissa >>= tz;
  const int exp2 = (frexp_exp - 53 + tz) + static_cast<int>(digits);
  const int exp5 = static_cast<int>(digits);

  ExactDecimalBigUInt num, den;
  num.SetU64(mantissa);
  den.SetU64(1);
  (exp5 > 0 ? num : den).MulPow5(exp5 > 0 ? exp5 : -exp5);
  if (exp2 != 0) {
    (exp2 > 0 ? num : den).ShiftLeft(exp2 > 0 ? exp2 : -exp2);
  }

  uint64_t q = 0;
  if (const int nb = num.BitLength(), db = den.BitLength(); nb >= db) {
    const int shift = nb - db;
    ExactDecimalBigUInt den_sh = den;
    den_sh.ShiftLeft(shift);
    for (int s = shift; s >= 0; --s) {
      if (num.Compare(den_sh) >= 0) {
        num.Sub(den_sh);
        q |= (uint64_t{1} << s);
      }
      den_sh.ShiftRight1();
    }
  }
  if (!truncate) {
    num.ShiftLeft(1);
    if (num.Compare(den) >= 0) {
      ++q;
    }
  }
  if (q == 0) {
    return std::copysign(0.0, val);
  }
  std::array<char, 64> buf{};
  const int n = std::snprintf(buf.data(), buf.size(), "%s%" PRIu64 "e%" PRId64,
                              std::signbit(val) ? "-" : "", q, -digits);
  if (n < 0 || static_cast<size_t>(n) >= buf.size()) {
    return std::nullopt;
  }
  const double result = std::strtod(buf.data(), nullptr);
  return std::isfinite(result) ? std::optional<double>(result) : std::nullopt;
}

}  // namespace detail

// Exact ROUND/TRUNC of finite FLOAT64 to `digits` decimal places.
inline std::optional<double> ScaleRoundDouble(double val, int64_t digits,
                                              bool truncate) {
  if (!std::isfinite(val) || val == 0.0) {
    return val;
  }
  if (digits == 0) {
    return truncate ? std::trunc(val) : std::round(val);
  }
  if (digits >= 1 && digits <= 22) {
    if (const auto fast =
            detail::TryScaleRoundDoubleFast(val, digits, truncate);
        fast.has_value()) {
      return fast;
    }
  }
  return detail::ScaleRoundDoubleExact(val, digits, truncate);
}

}  // namespace tinylamb

#endif  // TINYLAMB_MATH_UTILS_HPP
