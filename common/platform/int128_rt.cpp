// Copyright 2026 KUMAZAKI Hiroki
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Compiler-rt style builtins for 128-bit integers on targets where __int128
// is only available through -fforce-enable-int128 (32-bit arm/x86). Clang
// lowers every pure-integer ti128 operation inline there, so the only
// libcalls it emits are the float<->ti128 conversions implemented below.
// The classic integer entry points are provided too, as cheap insurance
// against inlining decisions changing across clang versions.
//
// The whole file is empty on targets with a native __int128 or when the
// type is unavailable entirely, so it is safe to compile unconditionally.

#if defined(__SIZEOF_INT128__) && !defined(__x86_64__) && \
    !defined(__aarch64__) && !defined(_WIN64)
#define TINYLAMB_INT128_SOFT 1
#endif

#ifdef TINYLAMB_INT128_SOFT

#include <bit>
#include <cstdint>

#include "common/platform/int128_conversion.hpp"

namespace {

using ti128 = __int128;
using tu128 = unsigned __int128;

int Clz128(tu128 u) {
  const auto hi = static_cast<uint64_t>(u >> 64);
  return hi != 0U ? __builtin_clzll(hi)
                  : 64 + __builtin_clzll(static_cast<uint64_t>(u));
}

// Rounds |u| to an IEEE float/double with kMantBits explicit significand bits.
template <typename FloatT, typename BitsT, int kMantBits, int kBias>
FloatT U128ToFloat(tu128 u) {
  if (u == 0) {
    return FloatT{0};
  }
  int exponent = 127 - Clz128(u);
  tu128 mantissa = 0;
  if (exponent > kMantBits) {
    const int drop = exponent - kMantBits;
    const tu128 dropped = u & ((tu128{1} << drop) - 1);
    mantissa = u >> drop;
    const tu128 half = tu128{1} << (drop - 1);
    if (dropped > half || (dropped == half && (mantissa & 1U) != 0U)) {
      ++mantissa;
      if ((mantissa >> (kMantBits + 1)) != 0) {
        mantissa >>= 1;
        ++exponent;
      }
    }
  } else {
    mantissa = u << (kMantBits - exponent);
  }
  const BitsT bits =
      (static_cast<BitsT>(exponent + kBias) << kMantBits) |
      (static_cast<BitsT>(mantissa) & ((BitsT{1} << kMantBits) - 1));
  return std::bit_cast<FloatT>(bits);
}

template <typename FloatT, typename BitsT, int kMantBits, int kBias>
FloatT I128ToFloat(ti128 value) {
  if (value >= 0) {
    return U128ToFloat<FloatT, BitsT, kMantBits, kBias>(
        static_cast<tu128>(value));
  }
  return -U128ToFloat<FloatT, BitsT, kMantBits, kBias>(
      -static_cast<tu128>(value));
}

// --- integer helpers (non-recursive for 32-bit targets) --------------------

tu128 MulU128(tu128 a, tu128 b) {
  tu128 res = 0;
  while (b != 0) {
    if ((b & 1U) != 0U) {
      res += a;
    }
    a <<= 1;
    b >>= 1;
  }
  return res;
}

void DivModU128(tu128 n, tu128 d, tu128* q_out, tu128* r_out) {
  if (d == 0) {
    *q_out = 0;
    *r_out = 0;
    return;
  }
  if (n < d) {
    *q_out = 0;
    *r_out = n;
    return;
  }
  const int shift = Clz128(d) - Clz128(n);
  d <<= shift;
  tu128 q = 0;
  for (int i = 0; i <= shift; ++i) {
    q <<= 1;
    if (n >= d) {
      n -= d;
      q |= 1U;
    }
    d >>= 1;
  }
  *q_out = q;
  *r_out = n;
}

ti128 SignedDivMod(ti128 a, ti128 b, bool return_rem) {
  const tu128 ua = a < 0 ? -static_cast<tu128>(a) : static_cast<tu128>(a);
  const tu128 ub = b < 0 ? -static_cast<tu128>(b) : static_cast<tu128>(b);
  tu128 q = 0;
  tu128 r = 0;
  DivModU128(ua, ub, &q, &r);
  if (return_rem) {
    return a < 0 ? static_cast<ti128>(-r) : static_cast<ti128>(r);
  }
  return (a < 0) != (b < 0) ? static_cast<ti128>(-q) : static_cast<ti128>(q);
}

}  // namespace

extern "C" {

// --- float conversions ----------------------------------------------------

double __floattidf(ti128 v) {
  return I128ToFloat<double, uint64_t, 52, 1023>(v);
}

double __floatuntidf(tu128 v) {
  return U128ToFloat<double, uint64_t, 52, 1023>(v);
}

float __floattisf(ti128 v) { return I128ToFloat<float, uint32_t, 23, 127>(v); }

float __floatuntisf(tu128 v) {
  return U128ToFloat<float, uint32_t, 23, 127>(v);
}

ti128 __fixdfti(double d) {
  return tinylamb::platform::SaturatingDoubleToInt128(d);
}

tu128 __fixunsdfti(double d) {
  return d < 0 ? 0 : tinylamb::platform::DoubleToUInt128Magnitude(d);
}

ti128 __fixsfti(float f) { return __fixdfti(f); }

tu128 __fixunssfti(float f) { return __fixunsdfti(f); }

// --- integer entry points (normally inlined; kept as fallbacks) -----------

ti128 __multi3(ti128 a, ti128 b) {
  return static_cast<ti128>(
      MulU128(static_cast<tu128>(a), static_cast<tu128>(b)));
}
tu128 __udivti3(tu128 a, tu128 b) {
  tu128 q = 0, r = 0;
  DivModU128(a, b, &q, &r);
  return q;
}
tu128 __umodti3(tu128 a, tu128 b) {
  tu128 q = 0, r = 0;
  DivModU128(a, b, &q, &r);
  return r;
}
ti128 __divti3(ti128 a, ti128 b) { return SignedDivMod(a, b, false); }
ti128 __modti3(ti128 a, ti128 b) { return SignedDivMod(a, b, true); }
ti128 __negti2(ti128 a) { return static_cast<ti128>(-static_cast<tu128>(a)); }
ti128 __ashlti3(ti128 a, int b) {
  return static_cast<ti128>(static_cast<tu128>(a) << b);
}
ti128 __ashrti3(ti128 a, int b) {
  if (a >= 0 || b == 0) {
    return static_cast<ti128>(static_cast<tu128>(a) >> b);
  }
  const auto ua = static_cast<tu128>(a);
  return static_cast<ti128>((ua >> b) | (~tu128{0} << (128 - b)));
}
tu128 __lshrti3(tu128 a, int b) { return a >> b; }

}  // extern "C"

#endif  // TINYLAMB_INT128_SOFT
