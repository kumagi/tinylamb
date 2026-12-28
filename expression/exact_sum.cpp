/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/exact_sum.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cfenv>
#include <cfloat>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <type_traits>

#if defined(__SSE2__)
#include <xmmintrin.h>
#endif

#include "common/memory_budget.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/query_grant.hpp"

namespace tinylamb {

bool ExactF64Sum::CanUseTwoSum() noexcept {
#if defined(__FAST_MATH__) || FLT_EVAL_METHOD != 0
  return false;
#elif defined(__SSE2__)
  // MXCSR controls SSE binary64, even when the x87 control word differs.
  constexpr unsigned kDenormalsAreZero = 1U << 6;
  return (_mm_getcsr() &
          (_MM_ROUND_MASK | _MM_FLUSH_ZERO_MASK | kDenormalsAreZero)) == 0;
#else
  // Test both subnormal input and output without changing the worker mode.
  volatile double tiny = std::numeric_limits<double>::denorm_min();
  return std::fegetround() == FE_TONEAREST &&
         std::bit_cast<uint64_t>(tiny + tiny) == 2;
#endif
}

bool ExactF64Sum::TryInlineAdd(double a, double b, double* out) noexcept {
  if (!CanUseTwoSum() || !std::isfinite(a) || !std::isfinite(b)) return false;
  const double sum = a + b;
  if (!std::isfinite(sum)) return false;
  const double bb = sum - a;
  if ((a - (sum - bb)) + (b - bb) != 0.0) return false;
  *out = sum;
  return true;
}

namespace {
constexpr int64_t kDigit = int64_t{1} << 32;

void Carry(std::span<int64_t> a) {
  for (size_t i = 0; i + 1 < a.size(); ++i) {
    auto carry = a[i] >> 32;
    a[i] -= carry * kDigit;
    a[i + 1] += carry;
  }
}

// Convert the absolute magnitude to the nearest representable binary64.
// Lower words enter the sticky bit even when they are far below the cut.
double Rounded(std::span<int64_t> a, int base, bool negative) {
  if (negative) {
    for (auto& word : a) word = -word;
    Carry(a);
  }
  while (!a.empty() && a.back() == 0) a = a.first(a.size() - 1);
  if (a.empty()) return 0.0;
  const auto high = static_cast<unsigned>(
      (a.size() - 1) * 32 + std::bit_width(static_cast<uint64_t>(a.back())));
  const unsigned shift = high > 53 ? high - 53 : 0;
  const unsigned word = shift / 32;
  const unsigned offset = shift % 32;
  uint64_t mantissa = static_cast<uint64_t>(a[word]) >> offset;
  if (word + 1 < a.size())
    mantissa |= static_cast<uint64_t>(a[word + 1]) << (32 - offset);
  if (offset && word + 2 < a.size())
    mantissa |= static_cast<uint64_t>(a[word + 2]) << (64 - offset);
  if (shift) {
    const unsigned guard = (shift - 1) / 32;
    const uint64_t half = uint64_t{1} << ((shift - 1) % 32);
    const uint64_t bits = static_cast<uint64_t>(a[guard]);
    if ((bits & half) &&
        ((mantissa & 1) || (bits & (half - 1)) ||
         std::ranges::any_of(a.first(guard), [](auto x) { return x != 0; })))
      ++mantissa;
  }
  // The magnitude is in units of 2^-1074. Handle both ends as bits:
  // ldexp can flush subnormals or saturate overflow under directed rounding.
  const unsigned width = high + static_cast<unsigned>(base) * 32;
  if (width <= 52)
    return std::bit_cast<double>((uint64_t{negative} << 63) |
                                 (mantissa << (base * 32)));
  // A rounding carry may raise the top bit from exponent 1023 to 1024.
  if (width > 2098 || (width == 2098 && mantissa == (uint64_t{1} << 53)))
    return negative ? -std::numeric_limits<double>::infinity()
                    : std::numeric_limits<double>::infinity();
  // Scaling to a normal, finite value is exact in every rounding mode.
  const auto v = std::ldexp(static_cast<double>(mantissa),
                            base * 32 + static_cast<int>(shift) - 1074);
  return negative ? -v : v;
}
}  // namespace

struct ExactF64Sum::Wide {
  std::array<int64_t, kLimbs> digits{};
  ProcessMemoryCharge charge;
  QueryMemoryGrant::LocalBatchCache reservation;
  explicit Wide(QueryMemoryGrant* grant) : reservation(grant, 0) {
    static_assert(offsetof(Wide, digits) == 0);
    if (grant && !grant->Unlimited()) {
      if (!reservation.Reserve(sizeof(Wide))) throw std::bad_alloc();
    } else if (!charge.TryAdd(sizeof(Wide))) {
      throw std::bad_alloc();
    }
  }
};

static_assert(std::is_standard_layout_v<ExactF64Sum>);
size_t ExactF64Sum::WideBufferBytes() noexcept { return sizeof(Wide); }
ExactF64Sum::Storage::~Storage() { delete buffer; }
ExactF64Sum::ExactF64Sum() noexcept = default;
ExactF64Sum::~ExactF64Sum() = default;
ExactF64Sum::ExactF64Sum(ExactF64Sum&&) noexcept = default;
ExactF64Sum& ExactF64Sum::operator=(ExactF64Sum&&) noexcept = default;
ExactF64Sum::ExactF64Sum(const ExactF64Sum& rhs) { Merge(rhs); }
ExactF64Sum& ExactF64Sum::operator=(const ExactF64Sum& rhs) {
  if (this != &rhs) *this = ExactF64Sum(rhs);
  return *this;
}
std::span<int64_t> ExactF64Sum::Parts() noexcept {
  if (wide_.buffer) return wide_.buffer->digits;
  return local_;
}
std::span<const int64_t> ExactF64Sum::Parts() const noexcept {
  if (wide_.buffer) return wide_.buffer->digits;
  return local_;
}

void ExactF64Sum::Cover(int first, int last) {
  if (wide_.buffer) return;
  const int lo = base_ == kEmpty ? first : std::min<int>(first, base_);
  const int hi = std::max<int>(last, last_);
  if (hi - lo > 1) {
    const auto* scope = OocQueryScope::CurrentScope();
    auto full = std::make_unique<Wide>(scope ? scope->Grant() : nullptr);
    if (base_ != kEmpty)
      std::copy(local_.begin(), local_.end(), full->digits.begin() + base_);
    wide_.buffer = full.release();
    base_ = 0;
    last_ = 63;
  } else {
    if (base_ != kEmpty && lo < base_) {
      // The previous (single-bin) sum fits in 147 bits. Split its signed
      // high word before shifting so no carry or sign bit can be lost.
      Normalize();
      const auto high = local_[4];
      std::move_backward(local_.begin(), local_.end() - 1, local_.end());
      local_[0] = 0;
      local_[4] += high * kDigit;
    }
    base_ = static_cast<int8_t>(lo);
    last_ = static_cast<int8_t>(hi);
  }
}

bool ExactF64Sum::ExtendAndAdd(uint64_t bits, int k) noexcept {
  try {
    Cover(k, k);
  } catch (const std::bad_alloc&) {
    return false;
  }
  return TryAddBits(this, bits, 1) != 0;
}

uint64_t ExactF64Sum::TryAddBits(ExactF64Sum* dst, uint64_t bits,
                                 uint64_t valid) noexcept {
  if (!valid) return 1;

  const unsigned exp = (bits >> 52) & 0x7ff;
  const uint64_t fraction = bits & ((uint64_t{1} << 52) - 1);
  const bool negative = bits >> 63;
  if (exp == 0x7ff) {
    dst->flags_ |= kSeen | (fraction ? kNan : negative ? kNegInf : kPosInf);
    return 1;
  }
  if ((bits << 1) == 0) {
    dst->flags_ |= negative ? kSeen : kSeen | kNonNegativeZero;
    return 1;
  }
  const unsigned shift = exp == 0 ? 0 : exp - 1;
  const int k = static_cast<int>(shift / 32);
  if (k < dst->base_ || k > dst->last_) [[unlikely]]
    return dst->ExtendAndAdd(bits, k);
  dst->flags_ |= kSeen | kNonNegativeZero;
  const unsigned off = shift % 32;
  const int64_t m = static_cast<int64_t>(fraction | (uint64_t{exp != 0} << 52));
  const int64_t signed_m = negative ? -m : m;
  // Split the shifted significand at bit 32. The low digit is unsigned;
  // the second absorbs the sign and all remaining bits (at most 52).
  // A normalized digit plus 1024 such contributions and the carry from
  // below fits in int64_t. Merge normalizes its destination first.

  auto* l = dst->Parts().data() + (k - dst->base_);
  l[0] += static_cast<uint32_t>(static_cast<uint64_t>(signed_m) << off);
  l[1] += signed_m >> (32 - off);
  if (++dst->pending_ >= kNormalizeEvery) dst->Normalize();
  return 1;
}

uint64_t ExactF64Sum::TryAddWindow3(ExactF64Sum* dst, int w0, int64_t l0,
                                    int64_t l1, int64_t l2,
                                    uint8_t flags) noexcept {
  [[maybe_unused]] constexpr int64_t kMaxL0 =
      static_cast<int64_t>(kWindowMaxRows) * ((int64_t{1} << 32) - 1);
  [[maybe_unused]] constexpr int64_t kMaxL12 =
      static_cast<int64_t>(kWindowMaxRows) * ((int64_t{1} << 52) - 1);
  assert(dst != nullptr);
  assert(w0 >= kMinWindowBase && w0 <= kMaxWindowBase);
  assert((flags & static_cast<uint8_t>(~(kSeen | kNonNegativeZero))) == 0);
  assert((flags & kNonNegativeZero) == 0 || (flags & kSeen) != 0);
  assert(l0 >= -kMaxL0 && l0 <= kMaxL0);
  assert(l1 >= -kMaxL12 && l1 <= kMaxL12);
  assert(l2 >= -kMaxL12 && l2 <= kMaxL12);
  if ((l0 | l1 | l2) == 0) {
    dst->flags_ |= flags;
    return 1;
  }
  assert((flags & (kSeen | kNonNegativeZero)) == (kSeen | kNonNegativeZero));
  try {
    dst->Cover(w0, w0 + 1);
  } catch (const std::bad_alloc&) {
    return 0;
  }
  // Flush up to kNormalizeEvery - 1 pending additions before adding a full
  // tile so dest[0..2] are in [0, 2^32 - 1]; dest[i] + li plus the incoming
  // carry (|carry0| <= 2^10, |carry1| <= 2^30) then stays well inside int64_t.
  dst->Normalize();
  auto* dest = dst->Parts().data() + (w0 - dst->base_);
  dest[0] += l0;
  dest[1] += l1;
  dest[2] += l2;
  dst->flags_ |= flags;
  dst->Normalize();
  return 1;
}

void ExactF64Sum::Normalize() noexcept {
  pending_ = 0;
  Carry(Parts());
}

void ExactF64Sum::Merge(const ExactF64Sum& other) {
  if (other.base_ == kEmpty) {
    flags_ |= other.flags_;
    return;
  }
  Cover(other.base_, other.last_);
  flags_ |= other.flags_;
  Normalize();
  auto dest = Parts().subspan(static_cast<size_t>(other.base_ - base_));
  const auto src = other.Parts();
  // A source limb can contain pending additions. Normalize after merging
  // to keep the next batch within the signed carry bound.
  const size_t common = std::min(src.size(), dest.size());
  for (size_t i = 0; i < common; ++i) dest[i] += src[i];
  // If the other inline window starts one word later, fold its high
  // word into the signed high word of this window.
  if (common < src.size()) dest.back() += src.back() * kDigit;
  Normalize();
}

bool ExactF64Sum::TryAddScaled(const ExactF64Sum& other,
                               uint64_t weight) noexcept {
  if (weight == 0) return true;
  if (other.base_ == kEmpty) {
    flags_ |= other.flags_;
    return true;
  }
  if (weight == 1) {
    try {
      Merge(other);
      return true;
    } catch (const std::bad_alloc&) {
      return false;
    }
  }
  // Normalize a copy of `other` into exact unsigned 32-bit magnitude limbs.
  std::array<int64_t, kLimbs + 2> src_buf{};
  const auto other_parts = other.Parts();
  auto src = std::span(src_buf).first(other_parts.size() + 2);
  std::ranges::copy(other_parts, src.begin());
  Carry(src);
  const bool neg = src.back() < 0;
  if (neg) {
    for (auto& w : src) w = -w;
    Carry(src);
  }
  while (!src.empty() && src.back() == 0) src = src.first(src.size() - 1);
  if (src.empty()) {
    flags_ |= other.flags_;
    return true;
  }
  // Compute scaled limbs in 128-bit arithmetic before touching `*this` so
  // allocation failure leaves `*this` unchanged.
  std::array<uint32_t, kLimbs> scaled{};
  const size_t start = static_cast<size_t>(other.base_);
  platform::UInt128 carry = 0;
  size_t out_len = 0;
  for (size_t i = 0; i < src.size(); ++i) {
    const platform::UInt128 prod =
        static_cast<platform::UInt128>(static_cast<uint64_t>(src[i])) * weight +
        carry;
    const size_t idx = start + i;
    if (idx >= kLimbs) {
      if (prod != 0) {
        flags_ |=
            other.flags_ | (neg ? kFiniteNegOverflow : kFinitePosOverflow);
        return true;
      }
      break;
    }
    scaled[idx] = static_cast<uint32_t>(prod);
    carry = prod >> 32;
    out_len = idx + 1;
  }
  while (carry != 0) {
    if (out_len >= kLimbs) {
      flags_ |= other.flags_ | (neg ? kFiniteNegOverflow : kFinitePosOverflow);
      return true;
    }
    scaled[out_len++] = static_cast<uint32_t>(carry);
    carry >>= 32;
  }
  try {
    if (!wide_.buffer) {
      const auto* scope = OocQueryScope::CurrentScope();
      auto full = std::make_unique<Wide>(scope ? scope->Grant() : nullptr);
      if (base_ != kEmpty) {
        std::copy(local_.begin(), local_.end(), full->digits.begin() + base_);
      }
      wide_.buffer = full.release();
      base_ = 0;
      last_ = 63;
    }
  } catch (const std::bad_alloc&) {
    return false;
  }
  flags_ |= other.flags_;
  Normalize();
  auto dest = Parts();
  for (size_t i = start; i < out_len; ++i) {
    const auto v = static_cast<int64_t>(scaled[i]);
    dest[i] += neg ? -v : v;
  }
  Normalize();
  return true;
}

void ExactF64Sum::Append(std::string* dst) const {
  dst->push_back(static_cast<char>(flags_));
  dst->push_back(static_cast<char>(base_ + 1));
  dst->push_back(static_cast<char>(last_ + 1));
  if (base_ == kEmpty) return;
  std::array<int64_t, kLimbs> buf;
  auto a = std::span(buf).first(Parts().size());
  std::ranges::copy(Parts(), a.begin());
  Carry(a);
  for (size_t i = 0; i + 1 < a.size(); ++i) {
    const auto word = static_cast<uint32_t>(a[i]);
    dst->append(reinterpret_cast<const char*>(&word), sizeof(word));
  }
  dst->append(reinterpret_cast<const char*>(&a.back()), sizeof(int64_t));
}

bool ExactF64Sum::Read(std::string_view* src) {
  if (src->size() < 3) return false;
  const int first = static_cast<uint8_t>((*src)[1]) - 1,
            last = static_cast<uint8_t>((*src)[2]) - 1;
  const auto flags = static_cast<uint8_t>((*src)[0]);
  if (flags >= 128 || first > last || last > 63 ||
      (first == kEmpty && last != kEmpty) ||
      (last - first > 1 && !(first == 0 && last == 63)))
    return false;
  *this = {};
  flags_ = flags;
  src->remove_prefix(3);
  if (first == kEmpty) return true;
  Cover(first, last);
  auto a = Parts();
  if (src->size() < (a.size() - 1) * 4 + 8) return false;
  for (size_t i = 0; i + 1 < a.size(); ++i) {
    uint32_t word;
    std::memcpy(&word, src->data(), sizeof(word));
    src->remove_prefix(sizeof(word));
    a[i] = word;
  }
  std::memcpy(&a.back(), src->data(), sizeof(int64_t));
  src->remove_prefix(sizeof(int64_t));
  const int bits = wide_.buffer ? 0 : first == last ? 19 : 51;
  return (a.back() >> bits) == 0 || (a.back() >> bits) == -1;
}

double ExactF64Sum::Round() const noexcept {
  const bool pos_inf = (flags_ & (kPosInf | kFinitePosOverflow)) != 0;
  const bool neg_inf = (flags_ & (kNegInf | kFiniteNegOverflow)) != 0;
  if ((flags_ & kNan) || (pos_inf && neg_inf))
    return std::numeric_limits<double>::quiet_NaN();
  if (pos_inf) return std::numeric_limits<double>::infinity();
  if (neg_inf) return -std::numeric_limits<double>::infinity();
  if (base_ == kEmpty) return flags_ == kSeen ? -0.0 : 0.0;
  // Leave two more limbs to propagate the signed high word.
  std::array<int64_t, kLimbs + 2> buf;
  auto a = std::span(buf).first(Parts().size() + 2);
  std::ranges::copy(Parts(), a.begin());
  a[a.size() - 2] = a.back() = 0;
  Carry(a);
  return Rounded(a, base_, a.back() < 0);
}

}  // namespace tinylamb
