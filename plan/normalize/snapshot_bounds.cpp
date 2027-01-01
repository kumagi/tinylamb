/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/normalize/snapshot_bounds.hpp"

#include <algorithm>
#include <cmath>
#include <initializer_list>
#include <limits>

namespace tinylamb::normalize {
namespace {

using platform::Int128;
using VT = ValueType;

constexpr Int128 kI64Min = std::numeric_limits<int64_t>::min();
constexpr Int128 kI64Max = std::numeric_limits<int64_t>::max();
constexpr double kInf = std::numeric_limits<double>::infinity();
// Every DOUBLE endpoint stays below 2^1000, 2^24 below DBL_MAX, so no runtime
// rounding mode, FMA contraction or extended intermediate can reach +-Inf.
constexpr double kMaxDoubleMagnitude = 0x1p1000;
// SUM(DOUBLE) over <= 2^62 rows: any binary summation order keeps every
// partial total within (1 + 2^-53)^(2^62) * sum|x| < 2^739 * M * max|x|, so
// M * max|x| <= 2^280 keeps it below 2^1019 < DBL_MAX; exact (ExactF64Sum)
// totals are bounded by M * max|x| directly.
constexpr double kMaxDoubleSumBound = 0x1p280;

bool FitsInt64(Int128 v) { return v >= kI64Min && v <= kI64Max; }

std::optional<ValueInterval> MakeInt(Int128 lo, Int128 hi) {
  if (!FitsInt64(lo) || !FitsInt64(hi) || lo > hi) {
    return std::nullopt;
  }
  ValueInterval out;
  out.type = VT::kInt64;
  out.int_lo = lo;
  out.int_hi = hi;
  return out;
}

// Outward-rounded [lo, hi] from values computed with round-to-nearest.
std::optional<ValueInterval> MakeDoubleOutward(double lo, double hi) {
  return ValueInterval::Double(std::nextafter(lo, -kInf),
                               std::nextafter(hi, kInf));
}

// DOUBLE view of an INT64/DOUBLE interval (the runtime converts INT64
// operands with static_cast<double>, rounding to nearest).
std::optional<ValueInterval> AsDouble(const ValueInterval& a) {
  if (a.type == VT::kDouble) {
    return a;
  }
  if (a.type != VT::kInt64) {
    return std::nullopt;
  }
  return MakeDoubleOutward(static_cast<double>(static_cast<int64_t>(a.int_lo)),
                           static_cast<double>(static_cast<int64_t>(a.int_hi)));
}

bool IsNumeric(const ValueInterval& a) {
  return a.type == VT::kInt64 || a.type == VT::kDouble;
}

template <typename IntOp, typename DblOp>
std::optional<ValueInterval> Arith(const ValueInterval& a,
                                   const ValueInterval& b, IntOp int_op,
                                   DblOp dbl_op) {
  if (a.type == VT::kNull || b.type == VT::kNull) {
    // NULL op x is NULL and never raises.
    if ((a.type != VT::kNull && !IsNumeric(a)) ||
        (b.type != VT::kNull && !IsNumeric(b))) {
      return std::nullopt;
    }
    return ValueInterval::Null();
  }
  if (!IsNumeric(a) || !IsNumeric(b)) {
    return std::nullopt;
  }
  if (a.type == VT::kInt64 && b.type == VT::kInt64) {
    return int_op(a, b);
  }
  const auto da = AsDouble(a);
  const auto db = AsDouble(b);
  if (!da || !db) {
    return std::nullopt;
  }
  return dbl_op(*da, *db);
}

}  // namespace

ValueInterval ValueInterval::Int(int64_t lo, int64_t hi) {
  ValueInterval out;
  out.type = VT::kInt64;
  out.int_lo = std::min(lo, hi);
  out.int_hi = std::max(lo, hi);
  return out;
}

std::optional<ValueInterval> ValueInterval::Double(double lo, double hi) {
  if (!std::isfinite(lo) || !std::isfinite(hi) || lo > hi ||
      std::abs(lo) > kMaxDoubleMagnitude ||
      std::abs(hi) > kMaxDoubleMagnitude) {
    return std::nullopt;
  }
  ValueInterval out;
  out.type = VT::kDouble;
  out.dbl_lo = lo;
  out.dbl_hi = hi;
  return out;
}

std::optional<uint64_t> RowBoundAdd(uint64_t a, uint64_t b) {
  if (a > kMaxProofRowBound || b > kMaxProofRowBound - a) {
    return std::nullopt;
  }
  return a + b;
}

std::optional<uint64_t> RowBoundMul(uint64_t a, uint64_t b) {
  if (a > kMaxProofRowBound || b > kMaxProofRowBound ||
      (a != 0 && b > kMaxProofRowBound / a)) {
    return std::nullopt;
  }
  return a * b;
}

std::optional<ValueInterval> IntervalAdd(const ValueInterval& a,
                                         const ValueInterval& b) {
  return Arith(
      a, b,
      [](const ValueInterval& x, const ValueInterval& y) {
        return MakeInt(x.int_lo + y.int_lo, x.int_hi + y.int_hi);
      },
      [](const ValueInterval& x, const ValueInterval& y) {
        return MakeDoubleOutward(x.dbl_lo + y.dbl_lo, x.dbl_hi + y.dbl_hi);
      });
}

std::optional<ValueInterval> IntervalSub(const ValueInterval& a,
                                         const ValueInterval& b) {
  return Arith(
      a, b,
      [](const ValueInterval& x, const ValueInterval& y) {
        return MakeInt(x.int_lo - y.int_hi, x.int_hi - y.int_lo);
      },
      [](const ValueInterval& x, const ValueInterval& y) {
        return MakeDoubleOutward(x.dbl_lo - y.dbl_hi, x.dbl_hi - y.dbl_lo);
      });
}

std::optional<ValueInterval> IntervalMul(const ValueInterval& a,
                                         const ValueInterval& b) {
  return Arith(
      a, b,
      [](const ValueInterval& x, const ValueInterval& y) {
        // |x|, |y| <= 2^63, so every corner product fits in Int128.
        const std::initializer_list<Int128> c = {
            x.int_lo * y.int_lo, x.int_lo * y.int_hi, x.int_hi * y.int_lo,
            x.int_hi * y.int_hi};
        return MakeInt(std::min(c), std::max(c));
      },
      [](const ValueInterval& x, const ValueInterval& y) {
        const std::initializer_list<double> c = {
            x.dbl_lo * y.dbl_lo, x.dbl_lo * y.dbl_hi, x.dbl_hi * y.dbl_lo,
            x.dbl_hi * y.dbl_hi};
        return MakeDoubleOutward(std::min(c), std::max(c));
      });
}

std::optional<ValueInterval> IntervalDivConst(const ValueInterval& a,
                                              double c) {
  if (!std::isfinite(c) || c == 0.0) {
    return std::nullopt;
  }
  if (a.type == VT::kNull) {
    return ValueInterval::Null();
  }
  const auto da = AsDouble(a);
  if (!da) {
    return std::nullopt;
  }
  const double q0 = da->dbl_lo / c;
  const double q1 = da->dbl_hi / c;
  return MakeDoubleOutward(std::min(q0, q1), std::max(q0, q1));
}

std::optional<ValueInterval> IntervalNeg(const ValueInterval& a) {
  switch (a.type) {
    case VT::kNull:
      return ValueInterval::Null();
    case VT::kInt64:
      return MakeInt(-a.int_hi, -a.int_lo);
    case VT::kDouble:
      return ValueInterval::Double(-a.dbl_hi, -a.dbl_lo);
    default:
      return std::nullopt;
  }
}

std::optional<ValueInterval> IntervalHull(const ValueInterval& a,
                                          const ValueInterval& b) {
  if (a.type == VT::kNull) {
    return IsNumeric(b) || b.type == VT::kNull ? std::optional(b)
                                               : std::nullopt;
  }
  if (b.type == VT::kNull) {
    return IsNumeric(a) ? std::optional(a) : std::nullopt;
  }
  if (a.type != b.type) {
    return std::nullopt;
  }
  if (a.type == VT::kInt64) {
    return MakeInt(std::min(a.int_lo, b.int_lo), std::max(a.int_hi, b.int_hi));
  }
  if (a.type == VT::kDouble) {
    return ValueInterval::Double(std::min(a.dbl_lo, b.dbl_lo),
                                 std::max(a.dbl_hi, b.dbl_hi));
  }
  return std::nullopt;
}

bool SumCannotOverflow(const ValueInterval& arg, uint64_t max_rows) {
  if (max_rows > kMaxProofRowBound) {
    return false;
  }
  switch (arg.type) {
    case VT::kNull:
      return true;
    case VT::kInt64: {
      // Any subset of <= max_rows values sums inside
      // [max_rows * min(lo, 0), max_rows * max(hi, 0)]; |product| <= 2^125.
      const auto m = static_cast<Int128>(max_rows);
      return FitsInt64(m * std::min<Int128>(arg.int_lo, 0)) &&
             FitsInt64(m * std::max<Int128>(arg.int_hi, 0));
    }
    case VT::kDouble: {
      const double max_abs =
          std::max(std::abs(arg.dbl_lo), std::abs(arg.dbl_hi));
      const double rows_up =
          std::nextafter(static_cast<double>(max_rows), kInf);
      const double bound = std::nextafter(rows_up * max_abs, kInf);
      return std::isfinite(bound) && bound <= kMaxDoubleSumBound;
    }
    default:
      return false;
  }
}

}  // namespace tinylamb::normalize
