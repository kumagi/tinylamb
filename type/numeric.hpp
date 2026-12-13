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

#ifndef TINYLAMB_TYPE_NUMERIC_HPP
#define TINYLAMB_TYPE_NUMERIC_HPP

#include <compare>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>

#include "common/status_or.hpp"

namespace tinylamb {

// Exact 128-bit signed fixed-point decimal value for GoogleSQL NUMERIC.
//
// Stores an unscaled 128-bit two's-complement signed integer split into
// (hi_, lo_) plus a decimal scale_ in [0, 38], representing:
//   value = ((hi_ << 64) | lo_) / 10^scale_
//
// Invariants:
// - |unscaled| < 10^38 (strictly within signed 128-bit range
// [-1.701e38, 1.701e38]).
// - scale_ <= kMaxScale (38). GoogleSQL NUMERIC uses scale <= 9; bare NUMERIC
//   defaults to precision = 38, scale = 9.
// - Zero is always positive (hi_ == 0 && lo_ == 0).
class Numeric128 {
 public:
  static constexpr uint8_t kMaxPrecision = 38;
  static constexpr uint8_t kDefaultPrecision = 38;
  static constexpr uint8_t kDefaultScale = 9;
  static constexpr uint8_t kMaxNumericScale = 9;
  static constexpr uint8_t kMaxScale = 38;
  static constexpr size_t kSerializedSize = 17;

  constexpr Numeric128() noexcept = default;

  [[nodiscard]] static constexpr Numeric128 Zero(uint8_t scale = 0) noexcept {
    return {0, 0, scale <= kMaxScale ? scale : kMaxScale};
  }

  [[nodiscard]] static constexpr Numeric128 FromRaw(int64_t hi, uint64_t lo,
                                                    uint8_t scale) noexcept {
    return {hi, lo, scale <= kMaxScale ? scale : kMaxScale};
  }

  // Exact construction from 64-bit integers. For scale <= 18, all int64_t and
  // uint64_t values fit strictly within |unscaled| < 10^38.
  [[nodiscard]] static Numeric128 FromInt64(int64_t v, uint8_t scale = 0);
  [[nodiscard]] static Numeric128 FromUint64(uint64_t v, uint8_t scale = 0);

  // Precision- and scale-checked construction from 64-bit integers.
  [[nodiscard]] static StatusOr<Numeric128> TryFromInt64(
      int64_t v, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);
  [[nodiscard]] static StatusOr<Numeric128> TryFromUint64(
      uint64_t v, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);

  // Converts a finite double to Numeric128 by formatting its shortest
  // round-trip decimal representation (`std::to_chars`) and parsing with
  // decimal half-away-from-zero rounding and range checking. Rejects NaN and
  // Infinity with StatusCode::kInvalidArgument.
  [[nodiscard]] static StatusOr<Numeric128> FromDouble(
      double d, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);

  // Exact decimal string parser (no strtod). Supports optional leading sign,
  // integer and fractional digits, optional scientific exponent
  // (e/E[+-]digits), and surrounding ASCII whitespace. Applies
  // half-away-from-zero rounding to `scale` decimal places and checks |value| <
  // 10^(precision - scale).
  [[nodiscard]] static StatusOr<Numeric128> Parse(
      std::string_view text, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);

  // Rescales and range-checks this value to NUMERIC(precision, scale) using
  // exact decimal half-away-from-zero rounding.
  [[nodiscard]] StatusOr<Numeric128> Rescale(uint8_t precision,
                                             uint8_t scale) const;

  // Exact arithmetic operations.
  [[nodiscard]] static StatusOr<Numeric128> Add(const Numeric128& lhs,
                                                const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Subtract(const Numeric128& lhs,
                                                     const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Multiply(const Numeric128& lhs,
                                                     const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Divide(const Numeric128& lhs,
                                                   const Numeric128& rhs);
  // Exact truncated-toward-zero integer quotient (SQL DIV) and remainder
  // (SQL MOD / %) without intermediate rounding.
  [[nodiscard]] static StatusOr<Numeric128> IntDiv(const Numeric128& lhs,
                                                   const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Mod(const Numeric128& lhs,
                                                const Numeric128& rhs);
  [[nodiscard]] StatusOr<Numeric128> Negate() const;
  [[nodiscard]] StatusOr<Numeric128> Abs() const;
  [[nodiscard]] StatusOr<Numeric128> Floor() const;
  [[nodiscard]] StatusOr<Numeric128> Ceil() const;
  [[nodiscard]] StatusOr<Numeric128> Trunc(int64_t digits = 0) const;
  [[nodiscard]] StatusOr<Numeric128> Round(int64_t digits = 0) const;

  // Exact comparisons (normalizing scales so 1.0 == 1.00).
  [[nodiscard]] static int Compare(const Numeric128& lhs,
                                   const Numeric128& rhs) noexcept;
  [[nodiscard]] int CompareWithInt64(int64_t v) const noexcept;
  [[nodiscard]] int CompareWithUint64(uint64_t v) const noexcept;
  // Exact comparison against a finite or infinite IEEE-754 double without
  // rounding the Numeric128 to double. NaN is ordered greater than all finite
  // values (returns -1).
  [[nodiscard]] int CompareWithDouble(double d) const noexcept;

  [[nodiscard]] bool operator==(const Numeric128& rhs) const noexcept {
    return Compare(*this, rhs) == 0;
  }
  [[nodiscard]] std::strong_ordering operator<=>(
      const Numeric128& rhs) const noexcept {
    const int c = Compare(*this, rhs);
    if (c < 0) {
      return std::strong_ordering::less;
    }
    if (c > 0) {
      return std::strong_ordering::greater;
    }
    return std::strong_ordering::equal;
  }

  // Scale-invariant hash: equal numerical values (e.g. 1.0 and 1.00) always
  // produce the same hash.
  [[nodiscard]] uint64_t Hash() const noexcept;

  // Canonical decimal formatting without trailing fractional zeros and without
  // scientific notation (e.g. "1.5", "0", "-0.01", "123456789012345678901").
  [[nodiscard]] std::string ToString() const;
  // PostgreSQL-compatible decimal formatting preserving `scale_` fractional
  // digits (e.g. Zero(5) -> "0.00000", 10 with scale 9 -> "10.000000000"),
  // matching the `dscale` emitted by ToPgBinary().
  [[nodiscard]] std::string ToPgText() const;
  [[nodiscard]] double ToDouble() const;
  // Converts to int64_t using half-away-from-zero rounding and range checking.
  [[nodiscard]] StatusOr<int64_t> TryToInt64() const;
  // Exact integer conversions without rounding; returns nullopt if fractional
  // digits are non-zero or the value falls outside the target integer range.
  [[nodiscard]] std::optional<int64_t> TryToExactInt64() const noexcept;
  [[nodiscard]] std::optional<uint64_t> TryToExactUint64() const noexcept;

  // Compact 17-byte fixed-width serialization.
  void Serialize(std::string* out) const;
  void SerializeTo(char* dst) const noexcept;
  [[nodiscard]] static StatusOr<Numeric128> TryDeserialize(std::string_view in);

  // Order-preserving, prefix-free, scale-invariant memcomparable encoding.
  // Equal numerical values with different scales produce identical bytes, and
  // bytewise lexicographic order matches Numeric128::Compare.
  void AppendMemcomparable(std::string* out) const;

  // PostgreSQL binary wire format for OID 1700 (numeric):
  //   ndigits:u16, weight:i16, sign:u16 (0x0000 pos / 0x4000 neg),
  //   dscale:u16, digits:u16[ndigits] (base 10000, big-endian).
  [[nodiscard]] std::string ToPgBinary() const;
  [[nodiscard]] static StatusOr<Numeric128> FromPgBinary(std::string_view in);

  [[nodiscard]] constexpr int64_t RawHi() const noexcept { return hi_; }
  [[nodiscard]] constexpr uint64_t RawLo() const noexcept { return lo_; }
  [[nodiscard]] constexpr uint8_t Scale() const noexcept { return scale_; }
  [[nodiscard]] constexpr bool IsZero() const noexcept {
    return hi_ == 0 && lo_ == 0;
  }
  [[nodiscard]] constexpr bool IsNegative() const noexcept { return hi_ < 0; }
  [[nodiscard]] constexpr int Sign() const noexcept {
    if (hi_ == 0 && lo_ == 0) {
      return 0;
    }
    return hi_ < 0 ? -1 : 1;
  }

  friend std::ostream& operator<<(std::ostream& os, const Numeric128& v) {
    return os << v.ToString();
  }

 private:
  constexpr Numeric128(int64_t hi, uint64_t lo, uint8_t scale) noexcept
      : hi_(hi), lo_(lo), scale_(scale) {}

  int64_t hi_{0};
  uint64_t lo_{0};
  uint8_t scale_{0};
};

}  // namespace tinylamb

namespace std {
template <>
struct hash<tinylamb::Numeric128> {
  size_t operator()(const tinylamb::Numeric128& v) const noexcept {
    return static_cast<size_t>(v.Hash());
  }
};
}  // namespace std

#endif  // TINYLAMB_TYPE_NUMERIC_HPP
