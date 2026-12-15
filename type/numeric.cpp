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
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "common/hash.hpp"
#include "common/platform/endian.hpp"

namespace tinylamb {

namespace {

__extension__ using i128 = __int128;
__extension__ using u128 = unsigned __int128;

constexpr auto kPow10U128 = [] {
  std::array<u128, 39> t{};
  u128 v = 1;
  for (u128& slot : t) {
    slot = v;
    v *= 10;
  }
  return t;
}();
constexpr u128 kMaxUnscaledBound = kPow10U128[Numeric128::kMaxPrecision];

inline u128 Pow10(int exp) noexcept {
  return kPow10U128[static_cast<size_t>(exp)];
}

inline i128 ToI128(const Numeric128& v) noexcept {
  return static_cast<i128>(
      (static_cast<u128>(static_cast<uint64_t>(v.RawHi())) << 64) | v.RawLo());
}

inline u128 AbsU128(const Numeric128& v) noexcept {
  const i128 raw = ToI128(v);
  return raw < 0 ? -static_cast<u128>(raw) : static_cast<u128>(raw);
}

inline Numeric128 FromSignedU128(bool neg, u128 mag, uint8_t scale) noexcept {
  if (mag == 0) {
    return Numeric128::Zero(scale);
  }
  const u128 u = neg ? -mag : mag;
  return Numeric128::FromRaw(static_cast<int64_t>(u >> 64),
                             static_cast<uint64_t>(u), scale);
}

inline Status InvArg(std::string msg) {
  return StatusError(StatusCode::kInvalidArgument, std::move(msg));
}

inline Status Corrupt(std::string msg) {
  return StatusError(StatusCode::kCorrupt, std::move(msg));
}

inline std::string NumSpec(uint8_t p, uint8_t s) {
  return "NUMERIC(" + std::to_string(p) + ", " + std::to_string(s) + ")";
}

inline Status ValidatePrecisionScale(uint8_t p, uint8_t s) {
  if (p == 0 || p > Numeric128::kMaxPrecision || s > p) {
    return InvArg("Invalid NUMERIC precision/scale: " + NumSpec(p, s));
  }
  return Status::kSuccess;
}

inline Status OutOfRange(uint8_t p, uint8_t s, std::string_view text) {
  return InvArg(NumSpec(p, s) + " out of range: " + std::string(text));
}

inline Status NumericOverflow(const char* op) {
  return InvArg(std::string("NUMERIC overflow in ") + op);
}

constexpr uint16_t kPgNumericPos = 0x0000;
constexpr uint16_t kPgNumericNeg = 0x4000;

// 256-bit unsigned integer (high/low 128-bit halves).
struct UInt256 {
  u128 hi{0};
  u128 lo{0};
  constexpr UInt256() noexcept = default;
  constexpr UInt256(u128 h, u128 l) noexcept : hi(h), lo(l) {}
  auto operator<=>(const UInt256&) const = default;
};

constexpr UInt256 operator+(const UInt256& a, const UInt256& b) noexcept {
  const u128 lo = a.lo + b.lo;
  return {a.hi + b.hi + (lo < a.lo ? u128{1} : u128{0}), lo};
}

// Precondition: a >= b.
constexpr UInt256 operator-(const UInt256& a, const UInt256& b) noexcept {
  return {a.hi - b.hi - (a.lo < b.lo ? u128{1} : u128{0}), a.lo - b.lo};
}

int BitLength256(const UInt256& a) noexcept {
  const u128 w = a.hi != 0 ? a.hi : a.lo;
  const auto hi = static_cast<uint64_t>(w >> 64);
  return (a.hi != 0 ? 128 : 0) +
         (hi != 0 ? 64 + std::bit_width(hi)
                  : std::bit_width(static_cast<uint64_t>(w)));
}

// Precondition: 0 <= shift < 256.
UInt256 ShiftLeft256(const UInt256& a, int shift) noexcept {
  return shift <= 0 ? a
                    : (shift >= 128
                           ? UInt256{a.lo << (shift - 128), 0}
                           : UInt256{(a.hi << shift) | (a.lo >> (128 - shift)),
                                     a.lo << shift});
}

UInt256 MulU128To256(u128 a, u128 b) noexcept {
  const u128 a0 = static_cast<uint64_t>(a), a1 = a >> 64;
  const u128 b0 = static_cast<uint64_t>(b), b1 = b >> 64;
  const u128 p00 = a0 * b0, p01 = a0 * b1, p10 = a1 * b0;
  const u128 mid =
      (p00 >> 64) + static_cast<uint64_t>(p01) + static_cast<uint64_t>(p10);
  return {(a1 * b1) + (p01 >> 64) + (p10 >> 64) + (mid >> 64),
          static_cast<uint64_t>(p00) | (mid << 64)};
}

// Precondition: 0 < d < 2^255.
std::pair<UInt256, UInt256> DivMod256(const UInt256& n,
                                      const UInt256& d) noexcept {
  if (n.hi == 0 && d.hi == 0) {
    return {{0, n.lo / d.lo}, {0, n.lo % d.lo}};
  }
  UInt256 q{}, r{};
  for (int i = BitLength256(n) - 1; i >= 0; --i) {
    r = {(r.hi << 1) | (r.lo >> 127),
         (r.lo << 1) | (((i >= 128 ? n.hi : n.lo) >> (i & 127)) & 1)};
    if (r >= d) {
      r = r - d;
      (i >= 128 ? q.hi : q.lo) |= u128{1} << (i & 127);
    }
  }
  return {q, r};
}

UInt256 DivModRound256(const UInt256& n, const UInt256& d) noexcept {
  const auto [q, r] = DivMod256(n, d);
  return r >= d - r ? q + UInt256{0, 1} : q;
}

std::pair<UInt256, UInt256> AlignMagnitudes(const Numeric128& lhs,
                                            const Numeric128& rhs,
                                            uint8_t scale) noexcept {
  return {MulU128To256(AbsU128(lhs), Pow10(scale - lhs.Scale())),
          MulU128To256(AbsU128(rhs), Pow10(scale - rhs.Scale()))};
}

StatusOr<Numeric128> CheckedU256Result(bool neg, const UInt256& mag,
                                       uint8_t scale, const char* op) {
  if (mag.hi != 0 || mag.lo >= kMaxUnscaledBound) {
    return NumericOverflow(op);
  }
  return FromSignedU128(neg, mag.lo, scale);
}

bool IsAsciiDigit(char c) noexcept { return c >= '0' && c <= '9'; }

std::string U128ToDecimalString(u128 v) {
  std::array<char, 40> buf{};
  size_t pos = buf.size();
  do {
    buf[--pos] = static_cast<char>('0' + static_cast<uint8_t>(v % 10));
    v /= 10;
  } while (v > 0);
  return {buf.data() + pos, buf.size() - pos};
}

u128 DivRoundHalfAway(u128 n, u128 d, bool round = true) noexcept {
  const u128 q = n / d;
  return (round && (n % d) >= d - (n % d)) ? q + 1 : q;
}

StatusOr<Numeric128> AddSubImpl(const Numeric128& lhs, const Numeric128& rhs,
                                bool negate_rhs, const char* op_name) {
  const uint8_t scale = std::max(lhs.Scale(), rhs.Scale());
  const bool lneg = lhs.IsNegative();
  const bool rneg = !rhs.IsZero() && (negate_rhs != rhs.IsNegative());
  const auto [a, b] = AlignMagnitudes(lhs, rhs, scale);
  if (lneg == rneg) {
    return CheckedU256Result(lneg, a + b, scale, op_name);
  }
  return CheckedU256Result(a > b ? lneg : rneg, a > b ? a - b : b - a, scale,
                           op_name);
}

StatusOr<Numeric128> DivModNumeric(const Numeric128& lhs, const Numeric128& rhs,
                                   bool is_mod) {
  if (rhs.IsZero()) {
    return InvArg("division by zero");
  }
  const uint8_t common = std::max(lhs.Scale(), rhs.Scale());
  const auto [a, b] = AlignMagnitudes(lhs, rhs, common);
  const auto [q, r] = DivMod256(a, b);
  return CheckedU256Result(
      is_mod ? lhs.IsNegative() : lhs.IsNegative() != rhs.IsNegative(),
      is_mod ? r : q, is_mod ? common : 0, "integer division");
}

Numeric128 FloorOrCeil(const Numeric128& num, bool ceil_mode) noexcept {
  if (num.IsZero() || num.Scale() == 0) {
    return num;
  }
  const u128 div = Pow10(num.Scale()), mag = AbsU128(num);
  const u128 q =
      (mag / div) + (ceil_mode != num.IsNegative() && (mag % div) != 0 ? 1 : 0);
  return FromSignedU128(num.IsNegative(), q, 0);
}

StatusOr<Numeric128> TruncOrRound(const Numeric128& num, int64_t digits,
                                  bool round) {
  const uint8_t scale = num.Scale();
  if (num.IsZero() || std::cmp_greater_equal(digits, scale)) {
    const uint8_t z =
        digits <= 0 ? 0
                    : static_cast<uint8_t>(std::min<int64_t>(digits, scale));
    return num.IsZero() ? Numeric128::Zero(z) : num;
  }
  const int64_t limit = Numeric128::kMaxPrecision + (round ? 1 : 0);
  if (digits <= -limit || static_cast<int64_t>(scale) - digits >= limit) {
    return Numeric128::Zero(0);
  }
  const u128 q = DivRoundHalfAway(
      AbsU128(num), Pow10(static_cast<int>(scale) - static_cast<int>(digits)),
      round);
  return CheckedU256Result(
      num.IsNegative(),
      MulU128To256(q, Pow10(digits < 0 ? static_cast<int>(-digits) : 0)),
      digits >= 0 ? static_cast<uint8_t>(digits) : uint8_t{0}, "ROUND");
}

std::string FormatNumericDecimal(const Numeric128& num, bool keep_zeros) {
  const uint8_t scale = num.Scale();
  const std::string digits = U128ToDecimalString(AbsU128(num));
  std::string out(num.IsNegative() ? "-" : "");
  if (scale == 0) {
    return out + digits;
  }
  if (digits.size() <= scale) {
    out.append("0.").append(scale - digits.size(), '0').append(digits);
  } else {
    const size_t split = digits.size() - scale;
    out.append(digits, 0, split).push_back('.');
    out.append(digits, split, scale);
  }
  if (!keep_zeros) {
    while (out.back() == '0') {
      out.pop_back();
    }
    if (out.back() == '.') {
      out.pop_back();
    }
  }
  return out;
}

std::optional<u128> ScaleToWholeU128(const Numeric128& num,
                                     bool exact) noexcept {
  const u128 mag = AbsU128(num), div = Pow10(num.Scale());
  return exact && (mag % div) != 0
             ? std::nullopt
             : std::optional<u128>(DivRoundHalfAway(mag, div, !exact));
}

std::optional<int64_t> NumericToInt64Impl(const Numeric128& num,
                                          bool exact) noexcept {
  const auto mag = ScaleToWholeU128(num, exact);
  constexpr u128 kMaxPos = std::numeric_limits<int64_t>::max();
  if (!mag.has_value() || *mag > (num.IsNegative() ? kMaxPos + 1 : kMaxPos)) {
    return std::nullopt;
  }
  return num.IsNegative()
             ? static_cast<int64_t>(0ULL - static_cast<uint64_t>(*mag))
             : static_cast<int64_t>(*mag);
}

inline void AppendBe16(std::string* out, uint16_t v) {
  const auto bytes = std::bit_cast<std::array<char, 2>>(htobe16(v));
  out->append(bytes.data(), bytes.size());
}

inline uint16_t ReadBe16(const char* src) noexcept {
  uint16_t be = 0;
  std::memcpy(&be, src, sizeof(be));
  return be16toh(be);
}

template <typename IntT>
StatusOr<Numeric128> IntToNumeric(IntT v, uint8_t precision, uint8_t scale,
                                  bool check) {
  if (check) {
    RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  }
  const uint8_t s = check ? scale : std::min(scale, Numeric128::kMaxScale);
  if (v == 0) {
    return Numeric128::Zero(s);
  }
  const bool neg = v < 0;
  const u128 mag = neg ? u128{0} - static_cast<u128>(v) : static_cast<u128>(v);
  if (check && mag >= Pow10(precision - s)) {
    return OutOfRange(precision, s, std::to_string(v));
  }
  return FromSignedU128(neg, mag * Pow10(s), s);
}

}  // namespace

Numeric128 Numeric128::FromInt64(int64_t v, uint8_t scale) {
  return IntToNumeric(v, kMaxPrecision, scale, false).MoveValue();
}

Numeric128 Numeric128::FromUint64(uint64_t v, uint8_t scale) {
  return IntToNumeric(v, kMaxPrecision, scale, false).MoveValue();
}

StatusOr<Numeric128> Numeric128::TryFromInt64(int64_t v, uint8_t precision,
                                              uint8_t scale) {
  return IntToNumeric(v, precision, scale, true);
}

StatusOr<Numeric128> Numeric128::TryFromUint64(uint64_t v, uint8_t precision,
                                               uint8_t scale) {
  return IntToNumeric(v, precision, scale, true);
}

StatusOr<Numeric128> Numeric128::FromDouble(double d, uint8_t precision,
                                            uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  if (std::isnan(d) || std::isinf(d)) {
    return InvArg("NUMERIC does not support NaN or Infinity");
  }
  std::array<char, 64> buf{};
  const auto res = std::to_chars(buf.data(), buf.data() + buf.size(), d);
  if (res.ec != std::errc{}) {
    return InvArg("Failed to convert FLOAT64 to NUMERIC");
  }
  return Parse(
      std::string_view(buf.data(), static_cast<size_t>(res.ptr - buf.data())),
      precision, scale);
}

StatusOr<Numeric128> Numeric128::Parse(std::string_view text, uint8_t precision,
                                       uint8_t scale) {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  constexpr std::string_view kWs = " \t\n\r\v\f";
  const size_t lo = text.find_first_not_of(kWs);
  if (lo == std::string_view::npos) {
    return InvArg("Invalid NUMERIC literal: empty string");
  }
  std::string_view sv = text.substr(lo, text.find_last_not_of(kWs) - lo + 1);
  const std::string_view orig = sv;
  auto eat_sign = [&] {
    const bool neg = sv.starts_with('-');
    sv.remove_prefix((neg || sv.starts_with('+')) ? 1 : 0);
    return neg;
  };
  const bool negative = eat_sign();

  std::string digits;
  bool seen_digit = false, seen_dot = false;
  int64_t exp_val = 0, frac_digits = 0;
  for (; !sv.empty() && (IsAsciiDigit(sv[0]) || (sv[0] == '.' && !seen_dot));
       sv.remove_prefix(1)) {
    if (sv[0] == '.') {
      seen_dot = true;
    } else {
      seen_digit = true;
      if (sv[0] != '0' || !digits.empty()) {
        digits.push_back(sv[0]);
      }
      frac_digits += seen_dot ? 1 : 0;
    }
  }
  if (seen_digit && !sv.empty() && (sv[0] == 'e' || sv[0] == 'E')) {
    sv.remove_prefix(1);
    const bool exp_neg = eat_sign();
    seen_digit = !sv.empty() && IsAsciiDigit(sv[0]);
    for (; !sv.empty() && IsAsciiDigit(sv[0]); sv.remove_prefix(1)) {
      exp_val = exp_val < 1000000 ? (exp_val * 10) + (sv[0] - '0') : exp_val;
    }
    exp_val = exp_neg ? -exp_val : exp_val;
  }
  if (!seen_digit || !sv.empty()) {
    return InvArg("Invalid NUMERIC literal: " + std::string(orig));
  }
  if (digits.empty()) {
    return Zero(scale);
  }

  int64_t shift = exp_val - frac_digits + static_cast<int64_t>(scale);
  while (digits.back() == '0') {
    digits.pop_back();
    ++shift;
  }
  const auto m = static_cast<int64_t>(digits.size());
  const int64_t keep = shift >= 0 ? m : m + shift;
  if (keep < 0) {
    return Zero(scale);
  }
  if ((shift >= 0 ? m + shift : keep) > precision) {
    return OutOfRange(precision, scale, orig);
  }
  u128 unscaled = 0;
  const auto k = static_cast<size_t>(keep);
  for (size_t i = 0; i < k; ++i) {
    unscaled = (unscaled * 10) + static_cast<uint8_t>(digits[i] - '0');
  }
  unscaled = shift >= 0 ? unscaled * Pow10(static_cast<int>(shift))
                        : unscaled + (digits[k] >= '5' ? 1 : 0);
  if (unscaled >= Pow10(precision)) {
    return OutOfRange(precision, scale, orig);
  }
  return FromSignedU128(negative, unscaled, scale);
}

StatusOr<Numeric128> Numeric128::Rescale(uint8_t precision,
                                         uint8_t scale) const {
  RETURN_IF_FAIL(ValidatePrecisionScale(precision, scale));
  const u128 u = AbsU128(*this);
  const UInt256 scaled =
      scale > scale_
          ? MulU128To256(u, Pow10(scale - scale_))
          : UInt256{0, scale < scale_
                           ? DivRoundHalfAway(u, Pow10(scale_ - scale))
                           : u};
  if (scaled.hi != 0 || scaled.lo >= Pow10(precision)) {
    return OutOfRange(precision, scale, ToString());
  }
  return FromSignedU128(IsNegative(), scaled.lo, scale);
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
  const int sum_scale = lhs.scale_ + rhs.scale_;
  const int min_sc = std::min<int>(
      sum_scale, std::max({kMaxNumericScale, lhs.scale_, rhs.scale_}));
  const int max_sc = std::min<int>(kMaxScale, sum_scale);
  if (lhs.IsZero() || rhs.IsZero()) {
    return Zero(static_cast<uint8_t>(max_sc));
  }
  const UInt256 prod = MulU128To256(AbsU128(lhs), AbsU128(rhs));
  for (int sc = max_sc; sc >= min_sc; --sc) {
    const int drop = sum_scale - sc;
    const UInt256 divisor = drop <= 38
                                ? UInt256{0, Pow10(drop)}
                                : MulU128To256(Pow10(38), Pow10(drop - 38));
    const UInt256 quot = drop > 0 ? DivModRound256(prod, divisor) : prod;
    if (quot.hi == 0 && quot.lo < kMaxUnscaledBound) {
      return FromSignedU128(lhs.IsNegative() != rhs.IsNegative(), quot.lo,
                            static_cast<uint8_t>(sc));
    }
  }
  return NumericOverflow("multiplication");
}

StatusOr<Numeric128> Numeric128::Divide(const Numeric128& lhs,
                                        const Numeric128& rhs) {
  if (rhs.IsZero()) {
    return InvArg("division by zero");
  }
  const auto target_scale =
      std::max<uint8_t>({kMaxNumericScale, lhs.scale_, rhs.scale_});
  if (lhs.IsZero()) {
    return Zero(target_scale);
  }
  const UInt256 den{0, AbsU128(rhs)};
  const int shift = target_scale + rhs.scale_ - lhs.scale_;
  auto [quot, rem] = DivMod256(
      MulU128To256(AbsU128(lhs), Pow10(std::min<int>(shift, kMaxPrecision))),
      den);
  if (shift > kMaxPrecision) {
    const u128 factor = Pow10(shift - kMaxPrecision);
    if (quot.hi != 0 || quot.lo > (kMaxUnscaledBound - 1) / factor) {
      return NumericOverflow("division");
    }
    const auto [q2, r2] = DivMod256(MulU128To256(rem.lo, factor), den);
    quot = UInt256{0, quot.lo * factor} + q2;
    rem = r2;
  }
  return CheckedU256Result(lhs.IsNegative() != rhs.IsNegative(),
                           rem >= den - rem ? quot + UInt256{0, 1} : quot,
                           target_scale, "division");
}

StatusOr<Numeric128> Numeric128::IntDiv(const Numeric128& lhs,
                                        const Numeric128& rhs) {
  return DivModNumeric(lhs, rhs, /*is_mod=*/false);
}

StatusOr<Numeric128> Numeric128::Mod(const Numeric128& lhs,
                                     const Numeric128& rhs) {
  return DivModNumeric(lhs, rhs, /*is_mod=*/true);
}

StatusOr<Numeric128> Numeric128::Negate() const {
  return CheckedU256Result(!IsNegative(), {0, AbsU128(*this)}, scale_,
                           "negation");
}

StatusOr<Numeric128> Numeric128::Abs() const {
  return !IsNegative() ? StatusOr<Numeric128>(*this) : Negate();
}

StatusOr<Numeric128> Numeric128::Floor() const {
  return FloorOrCeil(*this, /*ceil_mode=*/false);
}

StatusOr<Numeric128> Numeric128::Ceil() const {
  return FloorOrCeil(*this, /*ceil_mode=*/true);
}

StatusOr<Numeric128> Numeric128::Trunc(int64_t digits) const {
  return TruncOrRound(*this, digits, /*round=*/false);
}

StatusOr<Numeric128> Numeric128::Round(int64_t digits) const {
  return TruncOrRound(*this, digits, /*round=*/true);
}

int Numeric128::Compare(const Numeric128& lhs, const Numeric128& rhs) noexcept {
  const int ls = lhs.Sign(), rs = rhs.Sign();
  if (ls != rs || ls == 0) {
    return ls < rs ? -1 : (ls > rs ? 1 : 0);
  }
  if (lhs.scale_ == rhs.scale_) {
    const i128 lv = ToI128(lhs), rv = ToI128(rhs);
    return lv < rv ? -1 : (lv > rv ? 1 : 0);
  }
  const auto [a, b] =
      AlignMagnitudes(lhs, rhs, std::max(lhs.scale_, rhs.scale_));
  return ls * (a < b ? -1 : (a > b ? 1 : 0));
}

int Numeric128::CompareWithInt64(int64_t v) const noexcept {
  return Compare(*this, FromInt64(v, 0));
}

int Numeric128::CompareWithUint64(uint64_t v) const noexcept {
  return Compare(*this, FromUint64(v, 0));
}

int Numeric128::CompareWithDouble(double d) const noexcept {
  if (std::isnan(d) || std::isinf(d)) {
    return std::isnan(d) || d < 0 ? 1 : -1;  // NaN sorts before all numbers.
  }
  const int my_sign = Sign(), d_sign = d > 0.0 ? 1 : (d < 0.0 ? -1 : 0);
  if (my_sign != d_sign || d_sign == 0) {
    return my_sign < d_sign ? -1 : (my_sign > d_sign ? 1 : 0);
  }
  int e = 0;
  const auto m =
      static_cast<uint64_t>(std::scalbn(std::frexp(std::abs(d), &e), 53));
  // Compare u vs (m * 5^scale_) * 2^((e - 53) + scale_).
  const UInt256 u_256{0, AbsU128(*this)},
      rhs_base = MulU128To256(static_cast<u128>(m), Pow10(scale_) >> scale_);
  const int shift = (e - 53) + scale_, u_bits = BitLength256(u_256),
            rhs_bits = BitLength256(rhs_base) + shift;
  if (u_bits != rhs_bits) {
    return my_sign * (u_bits < rhs_bits ? -1 : 1);
  }
  const UInt256 l = shift >= 0 ? u_256 : ShiftLeft256(u_256, -shift);
  const UInt256 r = shift >= 0 ? ShiftLeft256(rhs_base, shift) : rhs_base;
  return my_sign * (l < r ? -1 : (l > r ? 1 : 0));
}

uint64_t Numeric128::Hash() const noexcept {
  if (IsZero()) {
    return SplitMix64Finalizer(0x9e3779b97f4a7c15ULL);
  }
  u128 mag = AbsU128(*this);
  uint32_t eff_scale = scale_;
  while (mag % 10 == 0) {
    mag /= 10;
    --eff_scale;
  }
  return SplitMix64Finalizer(
      SplitMix64Finalizer(static_cast<uint64_t>(mag) ^ 0x9e3779b97f4a7c15ULL) ^
      SplitMix64Finalizer(static_cast<uint64_t>(mag >> 64) +
                          0xbf58476d1ce4e5b9ULL) ^
      SplitMix64Finalizer((static_cast<uint64_t>(eff_scale) << 1) |
                          (IsNegative() ? 1ULL : 0ULL)));
}

std::string Numeric128::ToString() const {
  return FormatNumericDecimal(*this, /*keep_zeros=*/false);
}

std::string Numeric128::ToPgText() const {
  return FormatNumericDecimal(*this, /*keep_zeros=*/true);
}

double Numeric128::ToDouble() const {
  if (IsZero()) {
    return 0.0;
  }
  const std::string s = ToString();
  double out = 0.0;
  const auto res = std::from_chars(s.data(), s.data() + s.size(), out);
  return res.ec == std::errc{} ? out : std::strtod(s.c_str(), nullptr);
}

StatusOr<int64_t> Numeric128::TryToInt64() const {
  if (const auto v = NumericToInt64Impl(*this, /*exact=*/false)) {
    return *v;
  }
  return InvArg("NUMERIC out of range for INT64: " + ToString());
}

std::optional<int64_t> Numeric128::TryToExactInt64() const noexcept {
  return NumericToInt64Impl(*this, /*exact=*/true);
}

std::optional<uint64_t> Numeric128::TryToExactUint64() const noexcept {
  const auto mag = IsNegative() ? std::nullopt : ScaleToWholeU128(*this, true);
  if (!mag.has_value() || *mag > std::numeric_limits<uint64_t>::max()) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(*mag);
}

void Numeric128::SerializeTo(char* dst) const noexcept {
  const std::array<uint64_t, 2> raw{htole64(static_cast<uint64_t>(hi_)),
                                    htole64(lo_)};
  std::memcpy(dst, raw.data(), sizeof(raw));
  dst[16] = static_cast<char>(scale_);
}

void Numeric128::Serialize(std::string* out) const {
  const size_t old_size = out->size();
  out->resize(old_size + kSerializedSize);
  SerializeTo(out->data() + old_size);
}

StatusOr<Numeric128> Numeric128::TryDeserialize(std::string_view in) {
  if (in.size() != kSerializedSize) {
    return Corrupt("Truncated or invalid serialized Numeric128");
  }
  std::array<uint64_t, 2> raw{};
  std::memcpy(raw.data(), in.data(), sizeof(raw));
  const auto scale = static_cast<uint8_t>(in[16]);
  if (scale > kMaxScale) {
    return Corrupt("Corrupt Numeric128 scale: " + std::to_string(scale));
  }
  const Numeric128 val =
      FromRaw(static_cast<int64_t>(le64toh(raw[0])), le64toh(raw[1]), scale);
  if (AbsU128(val) >= kMaxUnscaledBound) {
    return Corrupt("Corrupt Numeric128 unscaled magnitude out of range");
  }
  return val;
}

void Numeric128::AppendMemcomparable(std::string* out) const {
  if (IsZero()) {
    out->push_back(static_cast<char>(0x80));
    return;
  }
  std::string digits = U128ToDecimalString(AbsU128(*this));
  const int exp = static_cast<int>(digits.size()) - static_cast<int>(scale_);
  while (digits.back() == '0') {
    digits.pop_back();
  }
  const uint8_t mask = IsNegative() ? 0xFFU : 0x00U;
  auto emit = [&](uint8_t b) { out->push_back(static_cast<char>(b ^ mask)); };
  emit(0xFFU);
  emit(static_cast<uint8_t>(exp + 64));
  for (char c : digits) {
    emit(static_cast<uint8_t>((c - '0') + 1));
  }
  emit(0x00U);
}

std::string Numeric128::ToPgBinary() const {
  std::array<uint16_t, 12> digits{};
  size_t start = digits.size(), end = digits.size();
  int16_t weight = 0;
  if (!IsZero()) {
    const auto pad = static_cast<uint8_t>((4 - (scale_ % 4)) % 4);
    for (UInt256 val = MulU128To256(AbsU128(*this), Pow10(pad));
         val.hi != 0 || val.lo != 0;) {
      const auto [q, r] = DivMod256(val, {0, 10000});
      digits[--start] = static_cast<uint16_t>(r.lo);
      val = q;
    }
    weight = static_cast<int16_t>(static_cast<int>(end - start) - 1 -
                                  ((scale_ + pad) / 4));
    while (end > start && digits[end - 1] == 0) {
      --end;
    }
  }
  std::string out;
  out.reserve(8 + ((end - start) * 2));
  AppendBe16(&out, static_cast<uint16_t>(end - start));
  AppendBe16(&out, static_cast<uint16_t>(weight));
  AppendBe16(&out, IsNegative() ? kPgNumericNeg : kPgNumericPos);
  AppendBe16(&out, scale_);
  for (size_t i = start; i < end; ++i) {
    AppendBe16(&out, digits[i]);
  }
  return out;
}

StatusOr<Numeric128> Numeric128::FromPgBinary(std::string_view in) {
  if (in.size() < 8) {
    return InvArg("Invalid PostgreSQL binary numeric: header too short");
  }
  const char* b = in.data();
  const uint16_t ndigits = ReadBe16(b), sign = ReadBe16(b + 4),
                 dscale = ReadBe16(b + 6);
  const auto weight = static_cast<int16_t>(ReadBe16(b + 2));
  if (in.size() != 8 + (static_cast<size_t>(ndigits) * 2)) {
    return InvArg("Invalid PostgreSQL binary numeric: length mismatch");
  }
  if (sign != kPgNumericPos && sign != kPgNumericNeg) {
    return InvArg("PostgreSQL binary numeric NaN/Infinity is unsupported");
  }
  if (dscale > kMaxScale) {
    return InvArg("PostgreSQL binary numeric scale out of range: " +
                  std::to_string(dscale));
  }
  std::string decimal = sign == kPgNumericNeg ? "-" : "";
  const size_t min_len = decimal.size();
  size_t last = 0, trim_len = min_len;
  for (size_t i = 0; i < ndigits; ++i) {
    const uint16_t d = ReadBe16(b + 8 + (i * 2));
    if (d >= 10000) {
      return InvArg("Invalid PostgreSQL binary numeric base-10000 digit");
    }
    if (d == 0 && decimal.size() == min_len) {
      continue;
    }
    for (int div : {1000, 100, 10, 1}) {
      decimal.push_back(static_cast<char>('0' + ((d / div) % 10)));
    }
    if (d != 0) {
      last = i + 1;
      trim_len = decimal.size();
    }
  }
  if (last == 0) {
    return Zero(static_cast<uint8_t>(dscale));
  }
  decimal.resize(trim_len);
  decimal.push_back('e');
  decimal.append(
      std::to_string(4LL * (weight - static_cast<int64_t>(last) + 1)));
  return Parse(decimal, kMaxPrecision, static_cast<uint8_t>(dscale));
}

}  // namespace tinylamb
