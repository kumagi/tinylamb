/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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

// Exact 128-bit two's-complement decimal: ((hi_ << 64) | lo_) / 10^scale_.
// Invariants: |unscaled| < 10^38, scale_ <= kMaxScale (38), zero is positive.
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

  [[nodiscard]] static Numeric128 FromInt64(int64_t v, uint8_t scale = 0);
  [[nodiscard]] static Numeric128 FromUint64(uint64_t v, uint8_t scale = 0);
  [[nodiscard]] static StatusOr<Numeric128> TryFromInt64(
      int64_t v, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);
  [[nodiscard]] static StatusOr<Numeric128> TryFromUint64(
      uint64_t v, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);
  [[nodiscard]] static StatusOr<Numeric128> FromDouble(
      double d, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);
  [[nodiscard]] static StatusOr<Numeric128> Parse(
      std::string_view text, uint8_t precision = kDefaultPrecision,
      uint8_t scale = kDefaultScale);
  [[nodiscard]] StatusOr<Numeric128> Rescale(uint8_t precision,
                                             uint8_t scale) const;

  [[nodiscard]] static StatusOr<Numeric128> Add(const Numeric128& lhs,
                                                const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Subtract(const Numeric128& lhs,
                                                     const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Multiply(const Numeric128& lhs,
                                                     const Numeric128& rhs);
  [[nodiscard]] static StatusOr<Numeric128> Divide(const Numeric128& lhs,
                                                   const Numeric128& rhs);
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

  [[nodiscard]] static int Compare(const Numeric128& lhs,
                                   const Numeric128& rhs) noexcept;
  [[nodiscard]] int CompareWithInt64(int64_t v) const noexcept;
  [[nodiscard]] int CompareWithUint64(uint64_t v) const noexcept;
  // Exact against finite/inf double; NaN < all finite values (returns 1).
  [[nodiscard]] int CompareWithDouble(double d) const noexcept;

  [[nodiscard]] bool operator==(const Numeric128& rhs) const noexcept {
    return Compare(*this, rhs) == 0;
  }
  [[nodiscard]] std::strong_ordering operator<=>(
      const Numeric128& rhs) const noexcept {
    const int c = Compare(*this, rhs);
    return c < 0   ? std::strong_ordering::less
           : c > 0 ? std::strong_ordering::greater
                   : std::strong_ordering::equal;
  }

  [[nodiscard]] uint64_t Hash() const noexcept;
  [[nodiscard]] std::string ToString() const;
  [[nodiscard]] std::string ToPgText() const;
  [[nodiscard]] double ToDouble() const;
  [[nodiscard]] StatusOr<int64_t> TryToInt64() const;
  [[nodiscard]] std::optional<int64_t> TryToExactInt64() const noexcept;
  [[nodiscard]] std::optional<uint64_t> TryToExactUint64() const noexcept;

  void Serialize(std::string* out) const;
  void SerializeTo(char* dst) const noexcept;
  [[nodiscard]] static StatusOr<Numeric128> TryDeserialize(std::string_view in);
  void AppendMemcomparable(std::string* out) const;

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
    return (hi_ == 0 && lo_ == 0) ? 0 : (hi_ < 0 ? -1 : 1);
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
