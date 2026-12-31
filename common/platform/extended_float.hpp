/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_EXTENDED_FLOAT_HPP
#define TINYLAMB_COMMON_PLATFORM_EXTENDED_FLOAT_HPP

#include <algorithm>
#include <cfloat>
#include <cmath>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

namespace tinylamb::platform {

// T622: requires GCC/Clang 128-bit integers; MSVC cl.exe is unsupported.
#if !defined(__SIZEOF_INT128__) || __SIZEOF_INT128__ < 16
#error "common/platform/extended_float.hpp requires unsigned __int128."
#endif

// Software x87 double-extended (64-bit significand, nearest-even) for platforms
// where `long double` is plain double (e.g. Apple arm64).
class SoftExtended {
  __extension__ using uint128_t = unsigned __int128;

 public:
  constexpr SoftExtended() = default;
  // Implicit, like the arithmetic conversions to long double it replaces.
  template <typename T>
  SoftExtended(T value)
    requires(std::is_arithmetic_v<T>)
  {  // NOLINT(google-explicit-constructor)
    if constexpr (std::is_floating_point_v<T>) {
      FromDouble(static_cast<double>(value));
    } else if constexpr (std::is_signed_v<T>) {
      const auto v = static_cast<int64_t>(value);
      FromMagnitude(v < 0, v < 0 ? ~static_cast<uint64_t>(v) + 1
                                 : static_cast<uint64_t>(v));
    } else {
      FromMagnitude(false, static_cast<uint64_t>(value));
    }
  }

  explicit operator bool() const { return Sign() != 0; }
  explicit operator double() const { return ToDouble(); }
  explicit operator float() const { return static_cast<float>(ToDouble()); }
  template <typename T>
  explicit operator T() const
    requires(std::is_integral_v<T> && !std::is_same_v<T, bool>)
  {
    if (kind_ != Kind::kFinite || exponent_ <= -64) {
      return T{0};
    }
    if (exponent_ > 0) {
      return negative_ ? std::numeric_limits<T>::lowest()
                       : std::numeric_limits<T>::max();
    }
    const uint64_t magnitude =
        exponent_ == 0 ? mantissa_ : mantissa_ >> (-exponent_);
    if (negative_) {
      if constexpr (std::is_signed_v<T>) {
        const uint64_t limit =
            static_cast<uint64_t>(std::numeric_limits<T>::max()) + 1;
        return magnitude >= limit
                   ? std::numeric_limits<T>::lowest()
                   : static_cast<T>(-static_cast<int64_t>(magnitude));
      }
      return T{0};
    }
    return static_cast<T>(
        std::min<uint64_t>(magnitude, std::numeric_limits<T>::max()));
  }

  friend SoftExtended operator+(SoftExtended a, SoftExtended b) {
    return Add(a, b, false);
  }
  friend SoftExtended operator-(SoftExtended a, SoftExtended b) {
    return Add(a, b, true);
  }
  friend SoftExtended operator*(SoftExtended a, SoftExtended b) {
    return Mul(a, b);
  }
  friend SoftExtended operator/(SoftExtended a, SoftExtended b) {
    return Div(a, b);
  }
  SoftExtended operator-() const {
    SoftExtended r = *this;
    r.negative_ = !r.negative_;
    return r;
  }
  SoftExtended operator+() const { return *this; }
  SoftExtended& operator+=(SoftExtended o) { return *this = *this + o; }
  SoftExtended& operator-=(SoftExtended o) { return *this = *this - o; }
  SoftExtended& operator*=(SoftExtended o) { return *this = *this * o; }
  SoftExtended& operator/=(SoftExtended o) { return *this = *this / o; }

  friend bool operator==(SoftExtended a, SoftExtended b) {
    return Compare(a, b) == 0;
  }
  friend std::partial_ordering operator<=>(SoftExtended a, SoftExtended b) {
    const int c = Compare(a, b);
    if (c == 2) {
      return std::partial_ordering::unordered;
    }
    if (c < 0) {
      return std::partial_ordering::less;
    }
    return c > 0 ? std::partial_ordering::greater
                 : std::partial_ordering::equivalent;
  }

  friend SoftExtended Sqrt(SoftExtended x);
  [[nodiscard]] bool IsNaN() const { return kind_ == Kind::kNaN; }
  [[nodiscard]] bool IsInf() const { return kind_ == Kind::kInf; }

  static constexpr size_t kEncodedBytes = 13;

  void Encode(char* dst) const noexcept {
    const auto flags = static_cast<uint8_t>(static_cast<uint8_t>(kind_) |
                                            (negative_ ? 4U : 0U));
    const uint64_t mant = kind_ == Kind::kFinite ? mantissa_ : 0ULL;
    const int32_t exp = kind_ == Kind::kFinite ? (exponent_ + 64) : 0;
    dst[0] = static_cast<char>(flags);
    std::memcpy(dst + 1, &mant, sizeof(mant));
    std::memcpy(dst + 9, &exp, sizeof(exp));
  }

  [[nodiscard]] static bool Decode(const char* src,
                                   SoftExtended* out) noexcept {
    const auto flags = static_cast<uint8_t>(src[0]);
    if (flags >= 8U) return false;
    const auto kind = static_cast<Kind>(flags & 3U);
    const bool neg = (flags & 4U) != 0U;
    uint64_t mant = 0;
    int32_t exp = 0;
    std::memcpy(&mant, src + 1, sizeof(mant));
    std::memcpy(&exp, src + 9, sizeof(exp));
    if (kind != Kind::kFinite) {
      if (mant != 0ULL || exp != 0) return false;
      *out = Make(kind, neg);
      return true;
    }
    if ((mant >> 63) == 0ULL || exp < kMinExponent + 1 ||
        exp > kMaxExponent + 1) {
      return false;
    }
    *out = Make(Kind::kFinite, neg, mant, exp - 64);
    return true;
  }

 private:
  enum class Kind : uint8_t { kZero, kFinite, kInf, kNaN };
  // x87 double-extended exponent limits for the value's leading bit.
  static constexpr int kMaxExponent = 16383;
  static constexpr int kMinExponent = -16445;  // smallest denormal

  static constexpr SoftExtended Make(Kind kind, bool negative,
                                     uint64_t mantissa = 0,
                                     int32_t exponent = 0) {
    SoftExtended r;
    r.mantissa_ = mantissa;
    r.exponent_ = exponent;
    r.kind_ = kind;
    r.negative_ = negative;
    return r;
  }
  template <typename UInt>
  static bool ShouldRoundUp(UInt dropped, UInt half, bool sticky,
                            uint64_t lsb) {
    return dropped > half || (dropped == half && (sticky || (lsb & 1U) != 0));
  }
  static SoftExtended CheckSpecialAddSub(SoftExtended a, SoftExtended b) {
    if (a.kind_ == Kind::kNaN || b.kind_ == Kind::kNaN) {
      return Make(Kind::kNaN, false);
    }
    if (a.kind_ == Kind::kInf || b.kind_ == Kind::kInf) {
      return (a.kind_ == Kind::kInf && b.kind_ == Kind::kInf &&
              a.negative_ != b.negative_)
                 ? Make(Kind::kNaN, true)
                 : (a.kind_ == Kind::kInf ? a : b);
    }
    return (a.kind_ == Kind::kZero && b.kind_ == Kind::kZero)
               ? Make(Kind::kZero, a.negative_ && b.negative_)
               : (a.kind_ == Kind::kZero ? b : a);
  }

  void FromMagnitude(bool negative, uint64_t magnitude) {
    negative_ = negative;
    if (magnitude == 0) {
      kind_ = Kind::kZero;
      return;
    }
    kind_ = Kind::kFinite;
    const int lead = 63 - __builtin_clzll(magnitude);
    mantissa_ = magnitude << (63 - lead);
    exponent_ = lead - 63;
  }

  void FromDouble(double value) {
    negative_ = std::signbit(value);
    if (std::isnan(value)) {
      kind_ = Kind::kNaN;
      return;
    }
    if (std::isinf(value)) {
      kind_ = Kind::kInf;
      return;
    }
    if (value == 0) {
      kind_ = Kind::kZero;
      return;
    }
    int exp = 0;
    const double frac = std::frexp(std::fabs(value), &exp);  // [0.5, 1)
    // frac * 2^64 is an exact integer with <= 53 significant bits.
    FromMagnitude(negative_, static_cast<uint64_t>(std::ldexp(frac, 64)));
    exponent_ += exp - 64;
  }

  // Rounds `value` (an unsigned 128-bit significand scaled by 2^exponent,
  // with `sticky` marking nonzero bits already shifted out) to 64 bits.
  static SoftExtended Round(bool negative, uint128_t value, int exponent,
                            bool sticky) {
    if (value == 0) {
      return Make(Kind::kZero, negative);
    }
    const auto hi = static_cast<uint64_t>(value >> 64);
    const auto lo = static_cast<uint64_t>(value);
    const int lead =
        hi != 0 ? 127 - __builtin_clzll(hi) : 63 - __builtin_clzll(lo);
    int shift = lead - 63;  // bits to drop
    uint64_t mantissa = 0;
    if (shift <= 0) {
      mantissa = static_cast<uint64_t>(value) << (-shift);
    } else {
      const uint128_t dropped = value & ((uint128_t{1} << shift) - 1);
      const uint128_t half = uint128_t{1} << (shift - 1);
      mantissa = static_cast<uint64_t>(value >> shift);
      if (ShouldRoundUp(dropped, half, sticky, mantissa)) {
        ++mantissa;
        if (mantissa == 0) {  // carried out of 64 bits
          mantissa = uint64_t{1} << 63;
          ++shift;
        }
      }
    }
    const int final_exp = exponent + shift;
    const int64_t lead_exponent = int64_t{final_exp} + 63;
    if (lead_exponent > kMaxExponent) {
      return Make(Kind::kInf, negative);
    }
    if (lead_exponent < kMinExponent) {
      return Make(Kind::kZero, negative);
    }
    return Make(Kind::kFinite, negative, mantissa, final_exp);
  }

  static SoftExtended Add(SoftExtended a, SoftExtended b, bool subtract) {
    if (subtract) {
      b.negative_ = !b.negative_;
    }
    if (a.kind_ != Kind::kFinite || b.kind_ != Kind::kFinite) {
      return CheckSpecialAddSub(a, b);
    }
    if (a.exponent_ < b.exponent_) {
      std::swap(a, b);
    }
    // Keep 63 guard bits below the larger operand's significand.
    uint128_t big = static_cast<uint128_t>(a.mantissa_) << 63;
    uint128_t small = static_cast<uint128_t>(b.mantissa_) << 63;
    const int64_t distance = int64_t{a.exponent_} - b.exponent_;
    bool sticky = false;
    if (distance >= 127) {
      sticky = true;
      small = 0;
    } else if (distance > 0) {
      sticky = (small & ((uint128_t{1} << distance) - 1)) != 0;
      small >>= distance;
    }
    const int exponent = a.exponent_ - 63;
    if (a.negative_ == b.negative_) {
      return Round(a.negative_, big + small, exponent, sticky);
    }
    // Opposite signs: a sticky bit below `small` borrows one unit.
    if (big > small || (big == small && sticky)) {
      return Round(a.negative_, big - small - (sticky ? 1U : 0U), exponent,
                   sticky);
    }
    if (big == small) {
      return Make(Kind::kZero, false);
    }
    return Round(b.negative_, small - big, exponent, false);
  }

  static SoftExtended Mul(SoftExtended a, SoftExtended b) {
    const bool negative = a.negative_ != b.negative_;
    if (a.kind_ == Kind::kNaN || b.kind_ == Kind::kNaN) {
      return Make(Kind::kNaN, false);
    }
    if (a.kind_ == Kind::kInf || b.kind_ == Kind::kInf) {
      return (a.kind_ == Kind::kZero || b.kind_ == Kind::kZero)
                 ? Make(Kind::kNaN, true)
                 : Make(Kind::kInf, negative);
    }
    if (a.kind_ == Kind::kZero || b.kind_ == Kind::kZero) {
      return Make(Kind::kZero, negative);
    }
    return Round(negative, static_cast<uint128_t>(a.mantissa_) * b.mantissa_,
                 a.exponent_ + b.exponent_, false);
  }

  static SoftExtended Div(SoftExtended a, SoftExtended b) {
    const bool negative = a.negative_ != b.negative_;
    if (a.kind_ == Kind::kNaN || b.kind_ == Kind::kNaN) {
      return Make(Kind::kNaN, false);
    }
    if (a.kind_ == Kind::kInf) {
      return b.kind_ == Kind::kInf ? Make(Kind::kNaN, true)
                                   : Make(Kind::kInf, negative);
    }
    if (b.kind_ == Kind::kInf) {
      return Make(Kind::kZero, negative);
    }
    if (b.kind_ == Kind::kZero) {
      return a.kind_ == Kind::kZero ? Make(Kind::kNaN, true)
                                    : Make(Kind::kInf, negative);
    }
    if (a.kind_ == Kind::kZero) {
      return Make(Kind::kZero, negative);
    }
    const uint128_t numerator = static_cast<uint128_t>(a.mantissa_) << 64;
    uint128_t quotient = numerator / b.mantissa_;
    uint128_t remainder = numerator % b.mantissa_;
    int exponent = a.exponent_ - b.exponent_ - 64;
    // quotient has 64 or 65 bits; make sure one guard bit exists.
    if ((quotient >> 64) == 0) {
      const uint128_t twice = remainder << 1;
      quotient <<= 1;
      if (twice >= b.mantissa_) {
        quotient |= 1;
        remainder = twice - b.mantissa_;
      } else {
        remainder = twice;
      }
      exponent -= 1;
    }
    return Round(negative, quotient, exponent, remainder != 0);
  }

  // -1: a < b, 0: equal, 1: a > b, 2: unordered.
  static int Compare(SoftExtended a, SoftExtended b) {
    if (a.kind_ == Kind::kNaN || b.kind_ == Kind::kNaN) {
      return 2;
    }
    const int sa = a.Sign();
    const int sb = b.Sign();
    if (sa != sb) {
      return sa < sb ? -1 : 1;
    }
    if (sa == 0) {
      return 0;
    }
    const int magnitude = CompareMagnitude(a, b);
    return sa > 0 ? magnitude : -magnitude;
  }
  [[nodiscard]] int Sign() const {
    if (kind_ == Kind::kZero) {
      return 0;
    }
    return negative_ ? -1 : 1;
  }
  static int CompareMagnitude(SoftExtended a, SoftExtended b) {
    if (a.kind_ == Kind::kInf || b.kind_ == Kind::kInf) {
      if (a.kind_ == b.kind_) {
        return 0;
      }
      return a.kind_ == Kind::kInf ? 1 : -1;
    }
    const int64_t ea = int64_t{a.exponent_} + 63;
    const int64_t eb = int64_t{b.exponent_} + 63;
    if (ea != eb) {
      return ea < eb ? -1 : 1;
    }
    if (a.mantissa_ != b.mantissa_) {
      return a.mantissa_ < b.mantissa_ ? -1 : 1;
    }
    return 0;
  }

  [[nodiscard]] double ToDouble() const {
    if (kind_ != Kind::kFinite) {
      const double mag =
          kind_ == Kind::kNaN
              ? std::numeric_limits<double>::quiet_NaN()
              : (kind_ == Kind::kInf ? std::numeric_limits<double>::infinity()
                                     : 0.0);
      return negative_ ? -mag : mag;
    }
    // value = mantissa_ * 2^exponent_; keep 53 bits (fewer when subnormal).
    const int64_t lead = int64_t{exponent_} + 63;
    const int64_t lsb = std::max<int64_t>(lead - 52, -1074);
    const int64_t shift = lsb - exponent_;  // >= 11
    uint64_t kept = 0;
    if (shift >= 64) {
      kept = (shift == 64 && mantissa_ > (uint64_t{1} << 63)) ? 1 : 0;
    } else {
      kept = mantissa_ >> shift;
      const uint64_t dropped = mantissa_ & ((uint64_t{1} << shift) - 1);
      const uint64_t half = uint64_t{1} << (shift - 1);
      if (ShouldRoundUp(dropped, half, false, kept)) {
        ++kept;
      }
    }
    const double magnitude =
        std::ldexp(static_cast<double>(kept), static_cast<int>(lsb));
    return negative_ ? -magnitude : magnitude;
  }

  uint64_t mantissa_{0};  // normalized: bit 63 set when finite
  int32_t exponent_{0};   // value = mantissa_ * 2^exponent_
  Kind kind_{Kind::kZero};
  bool negative_{false};
};

inline SoftExtended Sqrt(SoftExtended x) {
  if (x.kind_ == SoftExtended::Kind::kNaN ||
      x.kind_ == SoftExtended::Kind::kZero) {
    return x;  // sqrt(-0) = -0
  }
  if (x.negative_) {
    return SoftExtended::Make(SoftExtended::Kind::kNaN, true);
  }
  if (x.kind_ == SoftExtended::Kind::kInf) {
    return x;
  }
  // radicand = mantissa * 2^e with e even, scaled into [2^126, 2^128) so the
  // integer root carries exactly 64 significant bits.
  __extension__ using uint128_t = unsigned __int128;
  const int odd = x.exponent_ & 1;
  const uint128_t radicand = static_cast<uint128_t>(x.mantissa_) << (64 - odd);
  const int exponent = x.exponent_ - (64 - odd);
  // Integer square root by bit-wise restoration (result < 2^64).
  uint128_t root = 0;
  uint128_t rem = radicand;
  uint128_t bit = static_cast<uint128_t>(1) << 126;
  while (bit > rem) {
    bit >>= 2;
  }
  while (bit != 0) {
    if (rem >= root + bit) {
      rem -= root + bit;
      root = (root >> 1) + bit;
    } else {
      root >>= 1;
    }
    bit >>= 2;
  }
  // root has 64 bits (radicand >= 2^126); round to nearest: up iff the
  // remainder exceeds root (exact halves are impossible).
  auto mantissa = static_cast<uint64_t>(root);
  int result_exponent = exponent / 2;
  if (rem > root) {
    ++mantissa;
    if (mantissa == 0) {
      mantissa = uint64_t{1} << 63;
      ++result_exponent;
    }
  }
  return SoftExtended::Make(SoftExtended::Kind::kFinite, false, mantissa,
                            result_exponent);
}

#if LDBL_MANT_DIG >= 64 && LDBL_MAX_EXP > DBL_MAX_EXP
using ExtendedFloat = long double;
inline constexpr bool kExtendedFloatIsNative = true;
#else
using ExtendedFloat = SoftExtended;
inline constexpr bool kExtendedFloatIsNative = false;
#endif

inline long double Sqrt(long double x) { return std::sqrt(x); }
inline bool IsNaN(long double x) { return std::isnan(x); }
inline bool IsNaN(SoftExtended x) { return x.IsNaN(); }
inline bool IsInf(long double x) { return std::isinf(x); }
inline bool IsInf(SoftExtended x) { return x.IsInf(); }

// Padding-free canonical encoding for ExtendedFloat (in-process spill/partial
// state). Layout: byte 0 = flags (bits 0..1: 0=zero, 1=finite, 2=inf, 3=nan;
// bit 2: negative), normalized uint64_t high mantissa (bit 63 set when finite),
// optional low uint64_t mantissa when LDBL_MANT_DIG > 64, then int32_t binary
// exponent where value = mantissa * 2^(exp - 64).
inline constexpr bool kNativeExtendedHasLowMantissa =
    kExtendedFloatIsNative && (LDBL_MANT_DIG > 64);
inline constexpr size_t kExtendedFloatEncodedBytes =
    kNativeExtendedHasLowMantissa ? 21 : SoftExtended::kEncodedBytes;

inline void EncodeExtendedFloat(SoftExtended x, char* dst) noexcept {
  x.Encode(dst);
}

inline void EncodeExtendedFloat(long double x, char* dst) noexcept {
  const bool neg = std::signbit(x);
  uint8_t flags = neg ? 4U : 0U;
  uint64_t mant_hi = 0;
  uint64_t mant_lo = 0;
  int32_t exp = 0;
  if (std::isnan(x)) {
    flags |= 3U;
  } else if (std::isinf(x)) {
    flags |= 2U;
  } else if (x != 0.0L) {
    flags |= 1U;
    int raw_exp = 0;
    const long double frac = std::frexp(std::fabs(x), &raw_exp);
    const long double scaled_hi = std::ldexp(frac, 64);
    mant_hi = static_cast<uint64_t>(scaled_hi);
    if constexpr (kNativeExtendedHasLowMantissa) {
      mant_lo = static_cast<uint64_t>(
          std::ldexp(scaled_hi - static_cast<long double>(mant_hi), 64));
    }
    exp = static_cast<int32_t>(raw_exp);
  }
  dst[0] = static_cast<char>(flags);
  std::memcpy(dst + 1, &mant_hi, sizeof(mant_hi));
  size_t off = 9;
  if constexpr (kNativeExtendedHasLowMantissa) {
    std::memcpy(dst + off, &mant_lo, sizeof(mant_lo));
    off += sizeof(mant_lo);
  } else {
    (void)mant_lo;
  }
  std::memcpy(dst + off, &exp, sizeof(exp));
}

[[nodiscard]] inline bool DecodeExtendedFloat(const char* src,
                                              SoftExtended* out) noexcept {
  return SoftExtended::Decode(src, out);
}

[[nodiscard]] inline bool DecodeExtendedFloat(const char* src,
                                              long double* out) noexcept {
  const auto flags = static_cast<uint8_t>(src[0]);
  if (flags >= 8U) return false;
  const uint8_t kind = flags & 3U;
  const bool neg = (flags & 4U) != 0U;
  uint64_t mant_hi = 0;
  uint64_t mant_lo = 0;
  int32_t exp = 0;
  std::memcpy(&mant_hi, src + 1, sizeof(mant_hi));
  size_t off = 9;
  if constexpr (kNativeExtendedHasLowMantissa) {
    std::memcpy(&mant_lo, src + off, sizeof(mant_lo));
    off += sizeof(mant_lo);
  }
  std::memcpy(&exp, src + off, sizeof(exp));
  if (kind != 1U) {
    if (mant_hi != 0ULL || mant_lo != 0ULL || exp != 0) return false;
    const long double mag =
        kind == 3U ? std::numeric_limits<long double>::quiet_NaN()
                   : (kind == 2U ? std::numeric_limits<long double>::infinity()
                                 : 0.0L);
    *out = neg ? -mag : mag;
    return true;
  }
  constexpr int32_t kMinExp = LDBL_MIN_EXP - LDBL_MANT_DIG + 1;
  constexpr int32_t kMaxExp = LDBL_MAX_EXP;
  if ((mant_hi >> 63) == 0ULL || exp < kMinExp || exp > kMaxExp) {
    return false;
  }
  long double m = static_cast<long double>(mant_hi);
  if constexpr (kNativeExtendedHasLowMantissa) {
    m += std::ldexp(static_cast<long double>(mant_lo), -64);
  }
  const long double val = std::ldexp(m, static_cast<int>(exp) - 64);
  *out = neg ? -val : val;
  return true;
}

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_EXTENDED_FLOAT_HPP
