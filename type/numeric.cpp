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

#include "type/numeric.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tinylamb {

namespace {

__extension__ using i128 = __int128;
__extension__ using u128 = unsigned __int128;

constexpr std::array<u128, 39> MakePow10Table() {
  std::array<u128, 39> table{};
  u128 v = 1;
  for (size_t i = 0; i < table.size(); ++i) {
    table[i] = v;
    if (i + 1 < table.size()) {
      v *= 10;
    }
  }
  return table;
}

constexpr std::array<u128, 39> MakePow5Table() {
  std::array<u128, 39> table{};
  u128 v = 1;
  for (size_t i = 0; i < table.size(); ++i) {
    table[i] = v;
    if (i + 1 < table.size()) {
      v *= 5;
    }
  }
  return table;
}

constexpr std::array<u128, 39> kPow10U128 = MakePow10Table();
constexpr std::array<u128, 39> kPow5U128 = MakePow5Table();
constexpr u128 kMaxUnscaledBound = kPow10U128[Numeric128::kMaxPrecision];

inline i128 ToI128(int64_t hi, uint64_t lo) noexcept {
  const u128 u = (static_cast<u128>(static_cast<uint64_t>(hi)) << 64) |
                 static_cast<u128>(lo);
  return static_cast<i128>(u);
}

inline Numeric128 FromI128(i128 v, uint8_t scale) noexcept {
  if (v == 0) {
    return Numeric128::Zero(scale);
  }
  const u128 u = static_cast<u128>(v);
  const auto hi = static_cast<int64_t>(static_cast<uint64_t>(u >> 64));
  const auto lo = static_cast<uint64_t>(u);
  return Numeric128::FromRaw(hi, lo, scale);
}

inline u128 AbsU128(const Numeric128& v) noexcept {
  const i128 raw = ToI128(v.RawHi(), v.RawLo());
  return raw < 0 ? -static_cast<u128>(raw) : static_cast<u128>(raw);
}

inline Numeric128 FromSignedU128(bool neg, u128 magnitude,
                                 uint8_t scale) noexcept {
  if (magnitude == 0) {
    return Numeric128::Zero(scale);
  }
  const i128 signed_val =
      neg ? -static_cast<i128>(magnitude) : static_cast<i128>(magnitude);
  return FromI128(signed_val, scale);
}

inline Status ValidatePrecisionScale(uint8_t precision, uint8_t scale) {
  if (precision == 0 || precision > Numeric128::kMaxPrecision ||
      scale > precision) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid NUMERIC precision/scale: NUMERIC(" +
                           std::to_string(precision) + ", " +
                           std::to_string(scale) + ")");
  }
  return Status::kSuccess;
}

inline std::string FormatOutOfRange(uint8_t precision, uint8_t scale,
                                    std::string_view text) {
  std::string msg = "NUMERIC(";
  msg += std::to_string(precision);
  msg += ", ";
  msg += std::to_string(scale);
  msg += ") out of range: ";
  msg.append(text.data(), text.size());
  return msg;
}

// ---------------------------------------------------------------------------
// 256-bit unsigned integer arithmetic (little-endian 4 x uint64_t limbs)
// ---------------------------------------------------------------------------

struct UInt256 {
  std::array<uint64_t, 4> limbs{0, 0, 0, 0};

  static constexpr UInt256 Zero() noexcept { return {}; }

  static constexpr UInt256 FromU128(u128 v) noexcept {
    UInt256 out;
    out.limbs[0] = static_cast<uint64_t>(v);
    out.limbs[1] = static_cast<uint64_t>(v >> 64);
    return out;
  }

  [[nodiscard]] constexpr bool IsZero() const noexcept {
    return limbs[0] == 0 && limbs[1] == 0 && limbs[2] == 0 && limbs[3] == 0;
  }

  [[nodiscard]] constexpr bool FitsInU128() const noexcept {
    return limbs[2] == 0 && limbs[3] == 0;
  }

  [[nodiscard]] constexpr u128 ToU128() const noexcept {
    return (static_cast<u128>(limbs[1]) << 64) | static_cast<u128>(limbs[0]);
  }
};

int Compare256(const UInt256& a, const UInt256& b) noexcept {
  for (int i = 3; i >= 0; --i) {
    if (a.limbs[i] != b.limbs[i]) {
      return a.limbs[i] < b.limbs[i] ? -1 : 1;
    }
  }
  return 0;
}

UInt256 Add256(const UInt256& a, const UInt256& b) noexcept {
  UInt256 out;
  u128 carry = 0;
  for (size_t i = 0; i < 4; ++i) {
    const u128 sum = static_cast<u128>(a.limbs[i]) + b.limbs[i] + carry;
    out.limbs[i] = static_cast<uint64_t>(sum);
    carry = sum >> 64;
  }
  return out;
}

UInt256 Add256U64(const UInt256& a, uint64_t b) noexcept {
  UInt256 out = a;
  u128 carry = b;
  for (size_t i = 0; i < 4 && carry != 0; ++i) {
    const u128 sum = static_cast<u128>(out.limbs[i]) + carry;
    out.limbs[i] = static_cast<uint64_t>(sum);
    carry = sum >> 64;
  }
  return out;
}

// Precondition: a >= b.
UInt256 Sub256(const UInt256& a, const UInt256& b) noexcept {
  UInt256 out;
  uint64_t borrow = 0;
  for (size_t i = 0; i < 4; ++i) {
    const uint64_t bi = b.limbs[i];
    const uint64_t diff1 = a.limbs[i] - bi;
    const uint64_t borrow1 = a.limbs[i] < bi ? 1U : 0U;
    const uint64_t diff2 = diff1 - borrow;
    const uint64_t borrow2 = diff1 < borrow ? 1U : 0U;
    out.limbs[i] = diff2;
    borrow = borrow1 + borrow2;
  }
  return out;
}

int BitLength256(const UInt256& a) noexcept {
  for (int i = 3; i >= 0; --i) {
    if (a.limbs[i] != 0) {
      return (i * 64) + (64 - __builtin_clzll(a.limbs[i]));
    }
  }
  return 0;
}

UInt256 ShiftLeft256(const UInt256& a, int shift) noexcept {
  if (shift <= 0) {
    return a;
  }
  if (shift >= 256) {
    return UInt256::Zero();
  }
  UInt256 out;
  const int word_shift = shift / 64;
  const int bit_shift = shift % 64;
  for (int i = 3; i >= word_shift; --i) {
    uint64_t val = a.limbs[i - word_shift] << bit_shift;
    if (bit_shift > 0 && i - word_shift - 1 >= 0) {
      val |= a.limbs[i - word_shift - 1] >> (64 - bit_shift);
    }
    out.limbs[i] = val;
  }
  return out;
}

void ShiftRight1InPlace(UInt256* a) noexcept {
  a->limbs[0] = (a->limbs[0] >> 1) | (a->limbs[1] << 63);
  a->limbs[1] = (a->limbs[1] >> 1) | (a->limbs[2] << 63);
  a->limbs[2] = (a->limbs[2] >> 1) | (a->limbs[3] << 63);
  a->limbs[3] >>= 1;
}

void SetBit256(UInt256* a, int bit) noexcept {
  a->limbs[bit / 64] |= uint64_t{1} << (bit % 64);
}

UInt256 MulU128To256(u128 a, u128 b) noexcept {
  const auto a0 = static_cast<uint64_t>(a);
  const auto a1 = static_cast<uint64_t>(a >> 64);
  const auto b0 = static_cast<uint64_t>(b);
  const auto b1 = static_cast<uint64_t>(b >> 64);

  const u128 p00 = static_cast<u128>(a0) * b0;
  const u128 p01 = static_cast<u128>(a0) * b1;
  const u128 p10 = static_cast<u128>(a1) * b0;
  const u128 p11 = static_cast<u128>(a1) * b1;

  UInt256 out;
  out.limbs[0] = static_cast<uint64_t>(p00);

  const u128 mid1 =
      (p00 >> 64) + static_cast<uint64_t>(p01) + static_cast<uint64_t>(p10);
  out.limbs[1] = static_cast<uint64_t>(mid1);

  const u128 mid2 =
      (mid1 >> 64) + (p01 >> 64) + (p10 >> 64) + static_cast<uint64_t>(p11);
  out.limbs[2] = static_cast<uint64_t>(mid2);

  out.limbs[3] = static_cast<uint64_t>((mid2 >> 64) + (p11 >> 64));
  return out;
}

UInt256 Mul256ByU64(const UInt256& a, uint64_t b) noexcept {
  UInt256 out;
  u128 carry = 0;
  for (size_t i = 0; i < 4; ++i) {
    const u128 prod = (static_cast<u128>(a.limbs[i]) * b) + carry;
    out.limbs[i] = static_cast<uint64_t>(prod);
    carry = prod >> 64;
  }
  return out;
}

UInt256 Pow10U256(int exp) noexcept {
  if (exp <= 38) {
    return UInt256::FromU128(kPow10U128[exp]);
  }
  if (exp <= 76) {
    return MulU128To256(kPow10U128[38], kPow10U128[exp - 38]);
  }
  return Mul256ByU64(MulU128To256(kPow10U128[38], kPow10U128[38]), 10);
}

uint16_t DivMod256ByU16(UInt256* a, uint16_t d) noexcept {
  u128 rem = 0;
  for (int i = 3; i >= 0; --i) {
    const u128 cur = (rem << 64) | a->limbs[i];
    a->limbs[i] = static_cast<uint64_t>(cur / d);
    rem = cur % d;
  }
  return static_cast<uint16_t>(rem);
}

// Precondition: !d.IsZero().
void DivMod256(const UInt256& n, const UInt256& d, UInt256* q_out,
               UInt256* r_out) noexcept {
  if (n.FitsInU128() && d.FitsInU128()) {
    const u128 nu = n.ToU128();
    const u128 du = d.ToU128();
    *q_out = UInt256::FromU128(nu / du);
    *r_out = UInt256::FromU128(nu % du);
    return;
  }
  if (Compare256(n, d) < 0) {
    *q_out = UInt256::Zero();
    *r_out = n;
    return;
  }
  const int shift = BitLength256(n) - BitLength256(d);
  UInt256 rem = n;
  UInt256 divisor = ShiftLeft256(d, shift);
  UInt256 quot = UInt256::Zero();
  for (int i = shift; i >= 0; --i) {
    if (Compare256(rem, divisor) >= 0) {
      rem = Sub256(rem, divisor);
      SetBit256(&quot, i);
    }
    ShiftRight1InPlace(&divisor);
  }
  *q_out = quot;
  *r_out = rem;
}

bool IsAsciiSpace(char c) noexcept {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' ||
         c == '\f';
}

bool IsAsciiDigit(char c) noexcept { return c >= '0' && c <= '9'; }

std::string_view TrimAsciiWhitespace(std::string_view sv) noexcept {
  while (!sv.empty() && IsAsciiSpace(sv.front())) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() && IsAsciiSpace(sv.back())) {
    sv.remove_suffix(1);
  }
  return sv;
}

u128 ParseDecimalU128(std::string_view digits) noexcept {
  u128 v = 0;
  for (char c : digits) {
    v = (v * 10) + static_cast<uint8_t>(c - '0');
  }
  return v;
}

std::string U128ToDecimalString(u128 v) {
  if (v == 0) {
    return "0";
  }
  std::array<char, 40> buf{};
  size_t pos = buf.size();
  while (v > 0) {
    --pos;
    buf[pos] = static_cast<char>('0' + static_cast<uint8_t>(v % 10));
    v /= 10;
  }
  return {buf.data() + pos, buf.size() - pos};
}

StatusOr<Numeric128> AddSubImpl(const Numeric128& lhs, const Numeric128& rhs,
                                bool negate_rhs, const char* op_name) {
  const uint8_t target_scale = std::max(lhs.Scale(), rhs.Scale());
  const bool lhs_neg = lhs.IsNegative();
  const bool rhs_neg =
      rhs.IsZero() ? false
                   : (negate_rhs ? !rhs.IsNegative() : rhs.IsNegative());

  const UInt256 a =
      MulU128To256(AbsU128(lhs), kPow10U128[target_scale - lhs.Scale()]);
  const UInt256 b =
      MulU128To256(AbsU128(rhs), kPow10U128[target_scale - rhs.Scale()]);

  bool res_neg = false;
  UInt256 res_mag = UInt256::Zero();
  if (lhs_neg == rhs_neg) {
    res_mag = Add256(a, b);
    res_neg = lhs_neg;
  } else {
    const int cmp = Compare256(a, b);
    if (cmp == 0) {
      return Numeric128::Zero(target_scale);
    }
    if (cmp > 0) {
      res_mag = Sub256(a, b);
      res_neg = lhs_neg;
    } else {
      res_mag = Sub256(b, a);
      res_neg = rhs_neg;
    }
  }

  if (!res_mag.FitsInU128() || res_mag.ToU128() >= kMaxUnscaledBound) {
    return StatusError(StatusCode::kInvalidArgument,
                       std::string("NUMERIC overflow in ") + op_name);
  }
  return FromSignedU128(res_neg, res_mag.ToU128(), target_scale);
}

inline uint64_t Mix64(uint64_t z) noexcept {
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31);
}

inline void AppendBe16(std::string* out, uint16_t v) {
  out->push_back(static_cast<char>((v >> 8) & 0xFFU));
  out->push_back(static_cast<char>(v & 0xFFU));
}

inline uint16_t ReadBe16(const char* p) noexcept {
  return static_cast<uint16_t>(
      (static_cast<uint16_t>(static_cast<uint8_t>(p[0])) << 8) |
      static_cast<uint16_t>(static_cast<uint8_t>(p[1])));
}

inline void WriteLe64(char* dst, uint64_t v) noexcept {
  for (size_t i = 0; i < 8; ++i) {
    dst[i] = static_cast<char>((v >> (i * 8)) & 0xFFU);
  }
}

inline uint64_t ReadLe64(const char* src) noexcept {
  uint64_t v = 0;
  for (size_t i = 0; i < 8; ++i) {
    v |= static_cast<uint64_t>(static_cast<uint8_t>(src[i])) << (i * 8);
  }
  return v;
}

}  // namespace

Numeric128 Numeric128::FromInt64(int64_t v, uint8_t scale) {
  const uint8_t clamped_scale = std::min(scale, kMaxScale);
  if (v == 0) {
    return Zero(clamped_scale);
  }
  const bool neg = v < 0;
  const u128 mag =
      neg ? static_cast<u128>(0) - static_cast<u128>(v) : static_cast<u128>(v);
  const u128 magnitude = mag * kPow10U128[clamped_scale];
  return FromSignedU128(neg, magnitude, clamped_scale);
}

Numeric128 Numeric128::FromUint64(uint64_t v, uint8_t scale) {
  const uint8_t clamped_scale = std::min(scale, kMaxScale);
  if (v == 0) {
    return Zero(clamped_scale);
  }
  const u128 magnitude = static_cast<u128>(v) * kPow10U128[clamped_scale];
  return FromSignedU128(false, magnitude, clamped_scale);
}

StatusOr<Numeric128> Numeric128::TryFromInt64(int64_t v, uint8_t precision,
                                              uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  if (v == 0) {
    return Zero(scale);
  }
  const bool neg = v < 0;
  const u128 mag =
      neg ? static_cast<u128>(0) - static_cast<u128>(v) : static_cast<u128>(v);
  const u128 max_int_bound = kPow10U128[precision - scale];
  if (mag >= max_int_bound) {
    return StatusError(StatusCode::kInvalidArgument,
                       FormatOutOfRange(precision, scale, std::to_string(v)));
  }
  return FromSignedU128(neg, mag * kPow10U128[scale], scale);
}

StatusOr<Numeric128> Numeric128::TryFromUint64(uint64_t v, uint8_t precision,
                                               uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  if (v == 0) {
    return Zero(scale);
  }
  const u128 mag = static_cast<u128>(v);
  const u128 max_int_bound = kPow10U128[precision - scale];
  if (mag >= max_int_bound) {
    return StatusError(StatusCode::kInvalidArgument,
                       FormatOutOfRange(precision, scale, std::to_string(v)));
  }
  return FromSignedU128(false, mag * kPow10U128[scale], scale);
}

StatusOr<Numeric128> Numeric128::FromDouble(double d, uint8_t precision,
                                            uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  if (std::isnan(d) || std::isinf(d)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC does not support NaN or Infinity");
  }
  if (d == 0.0) {
    return Zero(scale);
  }
  std::array<char, 64> buf{};
  const auto res = std::to_chars(buf.data(), buf.data() + buf.size(), d);
  if (res.ec != std::errc{}) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Failed to convert FLOAT64 to NUMERIC");
  }
  return Parse(
      std::string_view(buf.data(), static_cast<size_t>(res.ptr - buf.data())),
      precision, scale);
}

StatusOr<Numeric128> Numeric128::Parse(std::string_view text, uint8_t precision,
                                       uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  const std::string_view trimmed = TrimAsciiWhitespace(text);
  if (trimmed.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid NUMERIC literal: empty string");
  }

  size_t pos = 0;
  bool negative = false;
  if (trimmed[pos] == '+' || trimmed[pos] == '-') {
    negative = (trimmed[pos] == '-');
    ++pos;
  }

  std::string digits;
  digits.reserve(trimmed.size());
  bool seen_digit = false;
  bool seen_dot = false;
  int64_t frac_digits = 0;

  while (pos < trimmed.size()) {
    const char c = trimmed[pos];
    if (IsAsciiDigit(c)) {
      seen_digit = true;
      if (c != '0' || !digits.empty()) {
        digits.push_back(c);
      }
      if (seen_dot) {
        ++frac_digits;
      }
      ++pos;
    } else if (c == '.' && !seen_dot) {
      seen_dot = true;
      ++pos;
    } else {
      break;
    }
  }

  if (!seen_digit) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid NUMERIC literal: " + std::string(trimmed));
  }

  int64_t exp_val = 0;
  if (pos < trimmed.size() && (trimmed[pos] == 'e' || trimmed[pos] == 'E')) {
    ++pos;
    bool exp_neg = false;
    if (pos < trimmed.size() && (trimmed[pos] == '+' || trimmed[pos] == '-')) {
      exp_neg = (trimmed[pos] == '-');
      ++pos;
    }
    if (pos >= trimmed.size() || !IsAsciiDigit(trimmed[pos])) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Invalid NUMERIC literal: " + std::string(trimmed));
    }
    while (pos < trimmed.size() && IsAsciiDigit(trimmed[pos])) {
      if (exp_val < 1000000) {
        exp_val = (exp_val * 10) + static_cast<int64_t>(trimmed[pos] - '0');
      }
      ++pos;
    }
    if (exp_neg) {
      exp_val = -exp_val;
    }
  }

  if (pos != trimmed.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid NUMERIC literal: " + std::string(trimmed));
  }

  // All significant digits were zero (e.g. "0", "-0.00", "0e999999").
  if (digits.empty()) {
    return Zero(scale);
  }

  // Strip trailing zeros from significant digits while adjusting exponent.
  int64_t stripped_zeros = 0;
  while (!digits.empty() && digits.back() == '0') {
    digits.pop_back();
    ++stripped_zeros;
  }

  // Value = integer(digits) * 10^(exp_val - frac_digits + stripped_zeros).
  // Scaled integer = integer(digits) * 10^shift.
  const int64_t shift =
      exp_val - frac_digits + stripped_zeros + static_cast<int64_t>(scale);
  const auto m = static_cast<int64_t>(digits.size());
  const u128 limit = kPow10U128[precision];

  u128 unscaled = 0;
  if (shift >= 0) {
    if (m + shift > static_cast<int64_t>(precision)) {
      return StatusError(StatusCode::kInvalidArgument,
                         FormatOutOfRange(precision, scale, trimmed));
    }
    unscaled =
        ParseDecimalU128(digits) * kPow10U128[static_cast<size_t>(shift)];
    if (unscaled >= limit) {
      return StatusError(StatusCode::kInvalidArgument,
                         FormatOutOfRange(precision, scale, trimmed));
    }
  } else {
    const int64_t drop = -shift;
    if (drop > m) {
      // Strictly less than 0.5 of the least significant kept digit.
      return Zero(scale);
    }
    const int64_t keep = m - drop;
    if (std::cmp_greater(keep, precision)) {
      return StatusError(StatusCode::kInvalidArgument,
                         FormatOutOfRange(precision, scale, trimmed));
    }
    unscaled = keep > 0 ? ParseDecimalU128(std::string_view(
                              digits.data(), static_cast<size_t>(keep)))
                        : u128{0};
    // Half-away-from-zero rounding: inspect the first dropped decimal digit.
    if (digits[static_cast<size_t>(keep)] >= '5') {
      unscaled += 1;
    }
    if (unscaled >= limit) {
      return StatusError(StatusCode::kInvalidArgument,
                         FormatOutOfRange(precision, scale, trimmed));
    }
  }

  return FromSignedU128(negative, unscaled, scale);
}

StatusOr<Numeric128> Numeric128::Rescale(uint8_t precision,
                                         uint8_t scale) const {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  if (IsZero()) {
    return Zero(scale);
  }
  const bool neg = IsNegative();
  u128 u = AbsU128(*this);
  const u128 limit = kPow10U128[precision];

  if (scale > scale_) {
    const uint8_t diff = scale - scale_;
    const u128 factor = kPow10U128[diff];
    if (u > (limit - 1) / factor) {
      return StatusError(StatusCode::kInvalidArgument,
                         FormatOutOfRange(precision, scale, ToString()));
    }
    u *= factor;
  } else if (scale < scale_) {
    const uint8_t diff = scale_ - scale;
    const u128 divisor = kPow10U128[diff];
    u128 q = u / divisor;
    const u128 r = u % divisor;
    if (r >= divisor / 2) {
      q += 1;
    }
    u = q;
  }

  if (u >= limit) {
    return StatusError(StatusCode::kInvalidArgument,
                       FormatOutOfRange(precision, scale, ToString()));
  }
  return FromSignedU128(neg, u, scale);
}

StatusOr<Numeric128> Numeric128::Add(const Numeric128& lhs,
                                     const Numeric128& rhs) {
  return AddSubImpl(lhs, rhs, /*negate_rhs=*/false, "addition");
}

StatusOr<Numeric128> Numeric128::Subtract(const Numeric128& lhs,
                                          const Numeric128& rhs) {
  return AddSubImpl(lhs, rhs, /*negate_rhs=*/true, "subtraction");
}

StatusOr<Numeric128> Numeric128::Multiply(const Numeric128& lhs,
                                          const Numeric128& rhs) {
  const auto sum_scale = static_cast<uint8_t>(lhs.scale_ + rhs.scale_);
  const uint8_t min_scale = std::min<uint8_t>(
      sum_scale, std::max<uint8_t>({kMaxNumericScale, lhs.scale_, rhs.scale_}));
  const uint8_t max_scale = std::min<uint8_t>(kMaxScale, sum_scale);

  if (lhs.IsZero() || rhs.IsZero()) {
    return Zero(max_scale);
  }

  const bool neg = (lhs.IsNegative() != rhs.IsNegative());
  const UInt256 prod = MulU128To256(AbsU128(lhs), AbsU128(rhs));

  // Preserve full scale up to min(38, ls + rs). If the rounded result at
  // max_scale exceeds 10^38 - 1 (e.g. two large scale-9 operands), step
  // target_scale down toward min_scale so values that fit in NUMERIC(38, 9)
  // do not falsely overflow.
  auto scale_product = [&](uint8_t target_scale) -> UInt256 {
    const int drop =
        static_cast<int>(sum_scale) - static_cast<int>(target_scale);
    if (drop <= 0) {
      return prod;
    }
    const UInt256 divisor = Pow10U256(drop);
    UInt256 quot = UInt256::Zero();
    UInt256 rem = UInt256::Zero();
    DivMod256(prod, divisor, &quot, &rem);
    // Half-away-from-zero: rem >= divisor - rem  <=>  2 * rem >= divisor.
    if (Compare256(rem, Sub256(divisor, rem)) >= 0) {
      quot = Add256U64(quot, 1);
    }
    return quot;
  };

  for (int sc = static_cast<int>(max_scale);
       std::cmp_greater_equal(sc, min_scale); --sc) {
    const auto target_scale = static_cast<uint8_t>(sc);
    const UInt256 quot = scale_product(target_scale);
    if (quot.FitsInU128() && quot.ToU128() < kMaxUnscaledBound) {
      return FromSignedU128(neg, quot.ToU128(), target_scale);
    }
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "NUMERIC overflow in multiplication");
}

StatusOr<Numeric128> Numeric128::Divide(const Numeric128& lhs,
                                        const Numeric128& rhs) {
  if (rhs.IsZero()) {
    return StatusError(StatusCode::kInvalidArgument, "division by zero");
  }
  const auto target_scale =
      std::max<uint8_t>({kMaxNumericScale, lhs.scale_, rhs.scale_});
  if (lhs.IsZero()) {
    return Zero(target_scale);
  }

  const bool neg = (lhs.IsNegative() != rhs.IsNegative());
  const u128 a = AbsU128(lhs);
  const u128 b = AbsU128(rhs);

  // Result unscaled = (a * 10^(target_scale + rhs.scale_ - lhs.scale_)) / b.
  // Because target_scale >= max(lhs.scale_, rhs.scale_), shift is in [0, 76].
  const int shift = static_cast<int>(target_scale) +
                    static_cast<int>(rhs.scale_) - static_cast<int>(lhs.scale_);
  const UInt256 den = UInt256::FromU128(b);
  UInt256 quot = UInt256::Zero();
  UInt256 rem = UInt256::Zero();
  if (std::cmp_less_equal(shift, kMaxPrecision)) {
    const UInt256 num = MulU128To256(a, kPow10U128[static_cast<size_t>(shift)]);
    DivMod256(num, den, &quot, &rem);
  } else {
    // Split 10^shift = 10^38 * 10^(shift - 38) so intermediate products stay
    // strictly below 10^76 < 2^256.
    const auto rem_shift = static_cast<size_t>(shift - kMaxPrecision);
    const u128 factor = kPow10U128[rem_shift];
    UInt256 q1 = UInt256::Zero();
    UInt256 r1 = UInt256::Zero();
    DivMod256(MulU128To256(a, kPow10U128[kMaxPrecision]), den, &q1, &r1);
    if (!q1.FitsInU128() || q1.ToU128() > (kMaxUnscaledBound - 1) / factor) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NUMERIC overflow in division");
    }
    UInt256 q2 = UInt256::Zero();
    DivMod256(MulU128To256(r1.ToU128(), factor), den, &q2, &rem);
    quot = Add256(UInt256::FromU128(q1.ToU128() * factor), q2);
  }
  if (Compare256(rem, Sub256(den, rem)) >= 0) {
    quot = Add256U64(quot, 1);
  }

  if (!quot.FitsInU128() || quot.ToU128() >= kMaxUnscaledBound) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC overflow in division");
  }
  return FromSignedU128(neg, quot.ToU128(), target_scale);
}

StatusOr<Numeric128> Numeric128::IntDiv(const Numeric128& lhs,
                                        const Numeric128& rhs) {
  if (rhs.IsZero()) {
    return StatusError(StatusCode::kInvalidArgument, "division by zero");
  }
  if (lhs.IsZero()) {
    return Zero(0);
  }
  const uint8_t common_scale = std::max(lhs.scale_, rhs.scale_);
  const UInt256 a =
      MulU128To256(AbsU128(lhs), kPow10U128[common_scale - lhs.scale_]);
  const UInt256 b =
      MulU128To256(AbsU128(rhs), kPow10U128[common_scale - rhs.scale_]);
  UInt256 quot = UInt256::Zero();
  UInt256 rem = UInt256::Zero();
  DivMod256(a, b, &quot, &rem);
  if (!quot.FitsInU128() || quot.ToU128() >= kMaxUnscaledBound) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC overflow in integer division");
  }
  const bool neg = (lhs.IsNegative() != rhs.IsNegative());
  return FromSignedU128(neg, quot.ToU128(), /*scale=*/0);
}

StatusOr<Numeric128> Numeric128::Mod(const Numeric128& lhs,
                                     const Numeric128& rhs) {
  if (rhs.IsZero()) {
    return StatusError(StatusCode::kInvalidArgument, "division by zero");
  }
  const uint8_t common_scale = std::max(lhs.scale_, rhs.scale_);
  if (lhs.IsZero()) {
    return Zero(common_scale);
  }
  const UInt256 a =
      MulU128To256(AbsU128(lhs), kPow10U128[common_scale - lhs.scale_]);
  const UInt256 b =
      MulU128To256(AbsU128(rhs), kPow10U128[common_scale - rhs.scale_]);
  UInt256 quot = UInt256::Zero();
  UInt256 rem = UInt256::Zero();
  DivMod256(a, b, &quot, &rem);
  // Proof that rem < 10^38: if common_scale == rhs.scale_ then rem < b < 10^38;
  // if common_scale == lhs.scale_ then rem <= a < 10^38.
  return FromSignedU128(lhs.IsNegative(), rem.ToU128(), common_scale);
}

StatusOr<Numeric128> Numeric128::Negate() const {
  if (IsZero()) {
    return Zero(scale_);
  }
  const u128 mag = AbsU128(*this);
  if (mag >= kMaxUnscaledBound) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC overflow in negation");
  }
  return FromSignedU128(!IsNegative(), mag, scale_);
}

StatusOr<Numeric128> Numeric128::Abs() const {
  if (!IsNegative()) {
    return *this;
  }
  return Negate();
}

StatusOr<Numeric128> Numeric128::Floor() const {
  if (IsZero() || scale_ == 0) {
    return *this;
  }
  const u128 divisor = kPow10U128[scale_];
  const u128 mag = AbsU128(*this);
  u128 q = mag / divisor;
  const u128 r = mag % divisor;
  if (IsNegative() && r != 0) {
    q += 1;
  }
  return FromSignedU128(IsNegative(), q, /*scale=*/0);
}

StatusOr<Numeric128> Numeric128::Ceil() const {
  if (IsZero() || scale_ == 0) {
    return *this;
  }
  const u128 divisor = kPow10U128[scale_];
  const u128 mag = AbsU128(*this);
  u128 q = mag / divisor;
  const u128 r = mag % divisor;
  if (!IsNegative() && r != 0) {
    q += 1;
  }
  return FromSignedU128(IsNegative(), q, /*scale=*/0);
}

StatusOr<Numeric128> Numeric128::Trunc(int64_t digits) const {
  if (IsZero()) {
    const uint8_t out_scale = digits <= 0
                                  ? uint8_t{0}
                                  : static_cast<uint8_t>(std::min<int64_t>(
                                        digits, static_cast<int64_t>(scale_)));
    return Zero(out_scale);
  }
  if (std::cmp_greater_equal(digits, scale_)) {
    return *this;
  }
  const u128 mag = AbsU128(*this);
  if (digits >= 0) {
    const auto out_scale = static_cast<uint8_t>(digits);
    const u128 divisor = kPow10U128[scale_ - out_scale];
    return FromSignedU128(IsNegative(), mag / divisor, out_scale);
  }
  // Negative digits: truncate integer places to multiples of 10^(-digits).
  const int64_t neg_digits =
      digits == std::numeric_limits<int64_t>::min() ? int64_t{100} : -digits;
  if (std::cmp_greater_equal(neg_digits, kMaxPrecision)) {
    return Zero(0);
  }
  const int64_t total_drop = static_cast<int64_t>(scale_) + neg_digits;
  if (std::cmp_greater_equal(total_drop, kMaxPrecision)) {
    return Zero(0);
  }
  const u128 q = mag / kPow10U128[static_cast<size_t>(total_drop)];
  const u128 truncated = q * kPow10U128[static_cast<size_t>(neg_digits)];
  return FromSignedU128(IsNegative(), truncated, /*scale=*/0);
}

StatusOr<Numeric128> Numeric128::Round(int64_t digits) const {
  if (IsZero()) {
    const uint8_t out_scale = digits <= 0
                                  ? uint8_t{0}
                                  : static_cast<uint8_t>(std::min<int64_t>(
                                        digits, static_cast<int64_t>(scale_)));
    return Zero(out_scale);
  }
  if (std::cmp_greater_equal(digits, scale_)) {
    return *this;
  }
  const u128 mag = AbsU128(*this);
  if (digits >= 0) {
    const auto out_scale = static_cast<uint8_t>(digits);
    const u128 divisor = kPow10U128[scale_ - out_scale];
    u128 q = mag / divisor;
    const u128 r = mag % divisor;
    if (r >= divisor / 2) {
      q += 1;
    }
    return FromSignedU128(IsNegative(), q, out_scale);
  }
  // Negative digits: round integer part to nearest multiple of 10^(-digits).
  const int64_t neg_digits =
      digits == std::numeric_limits<int64_t>::min() ? int64_t{100} : -digits;
  if (std::cmp_greater(neg_digits, kMaxPrecision)) {
    return Zero(0);
  }
  const int64_t total_drop = static_cast<int64_t>(scale_) + neg_digits;
  if (std::cmp_greater(total_drop, kMaxPrecision)) {
    return Zero(0);
  }
  const u128 divisor = kPow10U128[static_cast<size_t>(total_drop)];
  u128 q = mag / divisor;
  const u128 r = mag % divisor;
  if (r >= divisor / 2) {
    q += 1;
  }
  const u128 factor = kPow10U128[static_cast<size_t>(neg_digits)];
  if (q > (kMaxUnscaledBound - 1) / factor) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC overflow in ROUND");
  }
  return FromSignedU128(IsNegative(), q * factor, /*scale=*/0);
}

int Numeric128::Compare(const Numeric128& lhs, const Numeric128& rhs) noexcept {
  const int ls = lhs.Sign();
  const int rs = rhs.Sign();
  if (ls != rs) {
    return ls < rs ? -1 : 1;
  }
  if (ls == 0) {
    return 0;
  }
  if (lhs.scale_ == rhs.scale_) {
    const i128 lv = ToI128(lhs.hi_, lhs.lo_);
    const i128 rv = ToI128(rhs.hi_, rhs.lo_);
    return lv < rv ? -1 : (lv > rv ? 1 : 0);
  }
  const u128 la = AbsU128(lhs);
  const u128 ra = AbsU128(rhs);
  int mag_cmp = 0;
  if (lhs.scale_ < rhs.scale_) {
    const UInt256 lhs_scaled =
        MulU128To256(la, kPow10U128[rhs.scale_ - lhs.scale_]);
    mag_cmp = Compare256(lhs_scaled, UInt256::FromU128(ra));
  } else {
    const UInt256 rhs_scaled =
        MulU128To256(ra, kPow10U128[lhs.scale_ - rhs.scale_]);
    mag_cmp = Compare256(UInt256::FromU128(la), rhs_scaled);
  }
  return ls < 0 ? -mag_cmp : mag_cmp;
}

int Numeric128::CompareWithInt64(int64_t v) const noexcept {
  return Compare(*this, FromInt64(v, 0));
}

int Numeric128::CompareWithUint64(uint64_t v) const noexcept {
  return Compare(*this, FromUint64(v, 0));
}

int Numeric128::CompareWithDouble(double d) const noexcept {
  uint64_t bits = 0;
  std::memcpy(&bits, &d, sizeof(bits));
  const bool d_neg = (bits >> 63) != 0;
  const int raw_exp = static_cast<int>((bits >> 52) & 0x7FFULL);
  const uint64_t frac = bits & ((uint64_t{1} << 52) - 1);

  if (raw_exp == 0x7FF) {
    if (frac != 0) {
      // NaN: ordered greater than all finite values.
      return -1;
    }
    return d_neg ? 1 : -1;
  }

  if (raw_exp == 0 && frac == 0) {
    return Sign();
  }

  const int my_sign = Sign();
  const int d_sign = d_neg ? -1 : 1;
  if (my_sign != d_sign) {
    return my_sign < d_sign ? -1 : 1;
  }

  // Exact IEEE-754 value: |d| = m * 2^e.
  uint64_t m = 0;
  int e = 0;
  if (raw_exp == 0) {
    m = frac;
    e = -1022 - 52;
  } else {
    m = (uint64_t{1} << 52) | frac;
    e = raw_exp - 1023 - 52;
  }

  // Compare |this| = u / (5^scale_ * 2^scale_) vs m * 2^e
  //   <=> u vs (m * 5^scale_) * 2^(e + scale_).
  const UInt256 u_256 = UInt256::FromU128(AbsU128(*this));
  const UInt256 rhs_base =
      MulU128To256(static_cast<u128>(m), kPow5U128[scale_]);
  const int shift = e + static_cast<int>(scale_);

  const int u_bits = BitLength256(u_256);
  const int rhs_bits = BitLength256(rhs_base);

  int mag_cmp = 0;
  if (u_bits < rhs_bits + shift) {
    mag_cmp = -1;
  } else if (u_bits > rhs_bits + shift) {
    mag_cmp = 1;
  } else if (shift >= 0) {
    mag_cmp = Compare256(u_256, ShiftLeft256(rhs_base, shift));
  } else {
    mag_cmp = Compare256(ShiftLeft256(u_256, -shift), rhs_base);
  }
  return my_sign < 0 ? -mag_cmp : mag_cmp;
}

uint64_t Numeric128::Hash() const noexcept {
  if (IsZero()) {
    return Mix64(0x9e3779b97f4a7c15ULL);
  }
  u128 mag = AbsU128(*this);
  auto eff_scale = static_cast<int32_t>(scale_);
  while (mag % 10 == 0) {
    mag /= 10;
    --eff_scale;
  }
  const auto lo = static_cast<uint64_t>(mag);
  const auto hi = static_cast<uint64_t>(mag >> 64);
  uint64_t h = Mix64(lo ^ 0x9e3779b97f4a7c15ULL);
  h ^= Mix64(hi + 0xbf58476d1ce4e5b9ULL);
  h ^= Mix64((static_cast<uint64_t>(static_cast<uint32_t>(eff_scale)) << 1) |
             (IsNegative() ? 1ULL : 0ULL));
  return Mix64(h);
}

namespace {
std::string FormatNumericDecimal(const Numeric128& num,
                                 bool preserve_trailing_zeros) {
  const uint8_t scale = num.Scale();
  if (num.IsZero()) {
    if (!preserve_trailing_zeros || scale == 0) {
      return "0";
    }
    std::string out;
    out.reserve(2 + scale);
    out.append("0.");
    out.append(scale, '0');
    return out;
  }
  const bool neg = num.IsNegative();
  const std::string digits = U128ToDecimalString(AbsU128(num));

  std::string out;
  out.reserve(digits.size() + scale + 3);
  if (neg) {
    out.push_back('-');
  }
  if (scale == 0) {
    out.append(digits);
    return out;
  }

  std::string int_part;
  std::string frac_part;
  if (digits.size() <= scale) {
    int_part = "0";
    frac_part.assign(scale - digits.size(), '0');
    frac_part.append(digits);
  } else {
    const size_t split = digits.size() - scale;
    int_part.assign(digits.data(), split);
    frac_part.assign(digits.data() + split, scale);
  }

  if (!preserve_trailing_zeros) {
    while (!frac_part.empty() && frac_part.back() == '0') {
      frac_part.pop_back();
    }
  }

  out.append(int_part);
  if (!frac_part.empty()) {
    out.push_back('.');
    out.append(frac_part);
  }
  return out;
}
}  // namespace

std::string Numeric128::ToString() const {
  return FormatNumericDecimal(*this, /*preserve_trailing_zeros=*/false);
}

std::string Numeric128::ToPgText() const {
  return FormatNumericDecimal(*this, /*preserve_trailing_zeros=*/true);
}

double Numeric128::ToDouble() const {
  if (IsZero()) {
    return 0.0;
  }
  const std::string s = ToString();
  double out = 0.0;
  const auto res = std::from_chars(s.data(), s.data() + s.size(), out);
  if (res.ec == std::errc{}) {
    return out;
  }
  return std::strtod(s.c_str(), nullptr);
}

StatusOr<int64_t> Numeric128::TryToInt64() const {
  if (IsZero()) {
    return int64_t{0};
  }
  const bool neg = IsNegative();
  u128 mag = AbsU128(*this);
  if (scale_ > 0) {
    const u128 divisor = kPow10U128[scale_];
    u128 q = mag / divisor;
    const u128 r = mag % divisor;
    if (r >= divisor / 2) {
      q += 1;
    }
    mag = q;
  }
  constexpr u128 kMaxPos =
      static_cast<u128>(std::numeric_limits<int64_t>::max());
  constexpr u128 kMaxNeg = kMaxPos + 1;
  if (!neg) {
    if (mag > kMaxPos) {
      return StatusError(StatusCode::kInvalidArgument,
                         "NUMERIC out of range for INT64: " + ToString());
    }
    return static_cast<int64_t>(mag);
  }
  if (mag > kMaxNeg) {
    return StatusError(StatusCode::kInvalidArgument,
                       "NUMERIC out of range for INT64: " + ToString());
  }
  if (mag == kMaxNeg) {
    return std::numeric_limits<int64_t>::min();
  }
  return -static_cast<int64_t>(mag);
}

std::optional<int64_t> Numeric128::TryToExactInt64() const noexcept {
  if (IsZero()) {
    return int64_t{0};
  }
  const bool neg = IsNegative();
  u128 mag = AbsU128(*this);
  if (scale_ > 0) {
    const u128 divisor = kPow10U128[scale_];
    if (mag % divisor != 0) {
      return std::nullopt;
    }
    mag /= divisor;
  }
  constexpr u128 kMaxPos =
      static_cast<u128>(std::numeric_limits<int64_t>::max());
  constexpr u128 kMaxNeg = kMaxPos + 1;
  if (!neg) {
    if (mag > kMaxPos) {
      return std::nullopt;
    }
    return static_cast<int64_t>(mag);
  }
  if (mag > kMaxNeg) {
    return std::nullopt;
  }
  if (mag == kMaxNeg) {
    return std::numeric_limits<int64_t>::min();
  }
  return -static_cast<int64_t>(mag);
}

std::optional<uint64_t> Numeric128::TryToExactUint64() const noexcept {
  if (IsNegative()) {
    return std::nullopt;
  }
  if (IsZero()) {
    return uint64_t{0};
  }
  u128 mag = AbsU128(*this);
  if (scale_ > 0) {
    const u128 divisor = kPow10U128[scale_];
    if (mag % divisor != 0) {
      return std::nullopt;
    }
    mag /= divisor;
  }
  constexpr u128 kMaxUint64 =
      static_cast<u128>(std::numeric_limits<uint64_t>::max());
  if (mag > kMaxUint64) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(mag);
}

void Numeric128::SerializeTo(char* dst) const noexcept {
  WriteLe64(dst, static_cast<uint64_t>(hi_));
  WriteLe64(dst + 8, lo_);
  dst[16] = static_cast<char>(scale_);
}

void Numeric128::Serialize(std::string* out) const {
  const size_t old_size = out->size();
  out->resize(old_size + kSerializedSize);
  SerializeTo(out->data() + old_size);
}

StatusOr<Numeric128> Numeric128::TryDeserialize(std::string_view in) {
  if (in.size() != kSerializedSize) {
    return StatusError(StatusCode::kCorrupt,
                       "Truncated or invalid serialized Numeric128");
  }
  const char* bytes = in.data();
  const auto hi = static_cast<int64_t>(ReadLe64(bytes));
  const uint64_t lo = ReadLe64(bytes + 8);
  const auto scale = static_cast<uint8_t>(in[16]);
  if (scale > kMaxScale) {
    return StatusError(StatusCode::kCorrupt,
                       "Corrupt Numeric128 scale: " + std::to_string(scale));
  }
  const Numeric128 val = FromRaw(hi, lo, scale);
  if (AbsU128(val) >= kMaxUnscaledBound) {
    return StatusError(StatusCode::kCorrupt,
                       "Corrupt Numeric128 unscaled magnitude out of range");
  }
  return val;
}

void Numeric128::AppendMemcomparable(std::string* out) const {
  if (IsZero()) {
    out->push_back(static_cast<char>(0x80));
    return;
  }

  const bool neg = IsNegative();
  std::string digits = U128ToDecimalString(AbsU128(*this));
  // Express |value| as 0.(d_0 d_1 ... d_{k-1}) * 10^E where d_0 != 0 and
  // d_{k-1} != 0. E = digits.size() - scale_, in [-37, +38].
  const int exponent =
      static_cast<int>(digits.size()) - static_cast<int>(scale_);
  while (!digits.empty() && digits.back() == '0') {
    digits.pop_back();
  }

  const auto exp_byte = static_cast<uint8_t>(exponent + 64);
  if (!neg) {
    out->push_back(static_cast<char>(0xFF));
    out->push_back(static_cast<char>(exp_byte));
    for (char c : digits) {
      out->push_back(static_cast<char>((c - '0') + 1));
    }
    out->push_back(static_cast<char>(0x00));
  } else {
    out->push_back(static_cast<char>(0x00));
    out->push_back(static_cast<char>(~exp_byte));
    for (char c : digits) {
      const auto d = static_cast<uint8_t>((c - '0') + 1);
      out->push_back(static_cast<char>(~d));
    }
    out->push_back(static_cast<char>(0xFF));
  }
}

std::string Numeric128::ToPgBinary() const {
  // PostgreSQL numeric binary format (numeric_send):
  //   int16/uint16 ndigits
  //   int16        weight (base-10000 weight of digits[0])
  //   uint16       sign   (0x0000 = pos, 0x4000 = neg)
  //   uint16       dscale (display scale)
  //   uint16       digits[ndigits] (each in [0, 9999])
  constexpr uint16_t kPgNumericPos = 0x0000;
  constexpr uint16_t kPgNumericNeg = 0x4000;

  if (IsZero()) {
    std::string out;
    out.reserve(8);
    AppendBe16(&out, 0);              // ndigits
    AppendBe16(&out, 0);              // weight
    AppendBe16(&out, kPgNumericPos);  // sign
    AppendBe16(&out, scale_);         // dscale
    return out;
  }

  const auto pad = static_cast<uint8_t>((4 - (scale_ % 4)) % 4);
  const int frac_groups = static_cast<int>(scale_ + pad) / 4;
  UInt256 val = MulU128To256(AbsU128(*this), kPow10U128[pad]);

  std::vector<uint16_t> digits;
  digits.reserve(12);
  while (!val.IsZero()) {
    digits.push_back(DivMod256ByU16(&val, 10000));
  }
  std::reverse(digits.begin(), digits.end());

  const auto weight =
      static_cast<int16_t>(static_cast<int>(digits.size()) - 1 - frac_groups);
  while (!digits.empty() && digits.back() == 0) {
    digits.pop_back();
  }

  std::string out;
  out.reserve(8 + (digits.size() * 2));
  AppendBe16(&out, static_cast<uint16_t>(digits.size()));
  AppendBe16(&out, static_cast<uint16_t>(weight));
  AppendBe16(&out, IsNegative() ? kPgNumericNeg : kPgNumericPos);
  AppendBe16(&out, static_cast<uint16_t>(scale_));
  for (uint16_t d : digits) {
    AppendBe16(&out, d);
  }
  return out;
}

StatusOr<Numeric128> Numeric128::FromPgBinary(std::string_view in) {
  constexpr uint16_t kPgNumericPos = 0x0000;
  constexpr uint16_t kPgNumericNeg = 0x4000;

  if (in.size() < 8) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid PostgreSQL binary numeric: header too short");
  }
  const char* bytes = in.data();
  const uint16_t ndigits = ReadBe16(bytes);
  const auto weight = static_cast<int16_t>(ReadBe16(bytes + 2));
  const uint16_t sign = ReadBe16(bytes + 4);
  const uint16_t dscale = ReadBe16(bytes + 6);

  if (in.size() != 8 + (static_cast<size_t>(ndigits) * 2)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid PostgreSQL binary numeric: length mismatch");
  }
  if (sign != kPgNumericPos && sign != kPgNumericNeg) {
    return StatusError(StatusCode::kInvalidArgument,
                       "PostgreSQL binary numeric NaN/Infinity is unsupported");
  }
  if (dscale > kMaxScale) {
    return StatusError(StatusCode::kInvalidArgument,
                       "PostgreSQL binary numeric scale out of range: " +
                           std::to_string(dscale));
  }
  if (ndigits == 0) {
    return Zero(static_cast<uint8_t>(dscale));
  }

  std::vector<uint16_t> digits;
  digits.reserve(ndigits);
  for (uint16_t i = 0; i < ndigits; ++i) {
    const uint16_t d = ReadBe16(bytes + 8 + (static_cast<size_t>(i) * 2));
    if (d >= 10000) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Invalid PostgreSQL binary numeric base-10000 digit");
    }
    digits.push_back(d);
  }

  size_t first = 0;
  int64_t eff_weight = weight;
  while (first < digits.size() && digits[first] == 0) {
    ++first;
    --eff_weight;
  }
  size_t last = digits.size();
  while (last > first && digits[last - 1] == 0) {
    --last;
  }
  if (first == last) {
    return Zero(static_cast<uint8_t>(dscale));
  }

  std::string decimal;
  decimal.reserve(((last - first) * 4) + 16);
  if (sign == kPgNumericNeg) {
    decimal.push_back('-');
  }
  for (size_t i = first; i < last; ++i) {
    const uint16_t d = digits[i];
    decimal.push_back(static_cast<char>('0' + ((d / 1000) % 10)));
    decimal.push_back(static_cast<char>('0' + ((d / 100) % 10)));
    decimal.push_back(static_cast<char>('0' + ((d / 10) % 10)));
    decimal.push_back(static_cast<char>('0' + (d % 10)));
  }
  const int64_t exp10 =
      4LL * (eff_weight - static_cast<int64_t>(last - first - 1));
  if (exp10 != 0) {
    decimal.push_back('e');
    decimal.append(std::to_string(exp10));
  }
  return Parse(decimal, kMaxPrecision, static_cast<uint8_t>(dscale));
}

}  // namespace tinylamb
