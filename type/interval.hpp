/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_INTERVAL_HPP
#define TINYLAMB_TYPE_INTERVAL_HPP

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

#include "common/exc_shim.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

struct IntervalValue {
  int64_t months{0};
  int64_t days{0};
  int64_t nanos{0};

  [[nodiscard]] StatusOr<int64_t> TryTotalNanos() const {
    constexpr int64_t kDayNanos = 24LL * 3600LL * 1000000000LL;
    constexpr int64_t kMonthNanos = 30LL * kDayNanos;
    int64_t months_part = 0, days_part = 0, total = nanos;
    if (__builtin_mul_overflow(months, kMonthNanos, &months_part) ||
        __builtin_mul_overflow(days, kDayNanos, &days_part) ||
        __builtin_add_overflow(total, months_part, &total) ||
        __builtin_add_overflow(total, days_part, &total)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INTERVAL computation out of range");
    }
    return total;
  }

  // Field-wise order (months, days, nanos) avoids TryTotalNanos's 292y cap.
  [[nodiscard]] bool operator==(const IntervalValue& o) const {
    return nanos == o.nanos && days == o.days && months == o.months;
  }
  [[nodiscard]] auto operator<=>(const IntervalValue& o) const {
    if (auto c = months <=> o.months; c != std::strong_ordering::equal) {
      return c;
    }
    if (auto c = days <=> o.days; c != std::strong_ordering::equal) {
      return c;
    }
    return nanos <=> o.nanos;
  }

  [[nodiscard]] StatusOr<IntervalValue> TryPlus(const IntervalValue& o) const {
    return Apply3(*this, o, [](int64_t a, int64_t b, int64_t* r) {
      return __builtin_add_overflow(a, b, r);
    });
  }
  [[nodiscard]] StatusOr<IntervalValue> TryMinus(const IntervalValue& o) const {
    return Apply3(*this, o, [](int64_t a, int64_t b, int64_t* r) {
      return __builtin_sub_overflow(a, b, r);
    });
  }
  [[nodiscard]] StatusOr<IntervalValue> TryNegate() const {
    return Apply3(IntervalValue{}, *this, [](int64_t a, int64_t b, int64_t* r) {
      return __builtin_sub_overflow(a, b, r);
    });
  }
  [[nodiscard]] StatusOr<IntervalValue> TryMultiply(int64_t k) const {
    return Apply3(*this, IntervalValue{.months = k, .days = k, .nanos = k},
                  [](int64_t a, int64_t b, int64_t* r) {
                    return __builtin_mul_overflow(a, b, r);
                  });
  }

  [[nodiscard]] StatusOr<IntervalValue> TryJustifyHours() const;
  [[nodiscard]] StatusOr<IntervalValue> TryJustifyDays() const;
  [[nodiscard]] StatusOr<IntervalValue> TryJustifyInterval() const;
  [[nodiscard]] StatusOr<std::string> TryToString() const;
  [[nodiscard]] static StatusOr<IntervalValue> TryFromInteger(
      int64_t amount, std::string_view unit);
  [[nodiscard]] static StatusOr<IntervalValue> TryParse(
      std::string_view text, std::string_view unit = "");

  [[nodiscard]] int64_t TotalNanos() const {
    return ExcShimUnwrap(TryTotalNanos(), "IntervalValue::TotalNanos");
  }
  [[nodiscard]] IntervalValue operator+(const IntervalValue& o) const {
    return ExcShimUnwrap(TryPlus(o), "IntervalValue::operator+");
  }
  [[nodiscard]] IntervalValue operator-(const IntervalValue& o) const {
    return ExcShimUnwrap(TryMinus(o), "IntervalValue::operator-");
  }
  [[nodiscard]] IntervalValue operator-() const {
    return ExcShimUnwrap(TryNegate(), "IntervalValue::operator-");
  }
  [[nodiscard]] IntervalValue operator*(int64_t k) const {
    return ExcShimUnwrap(TryMultiply(k), "IntervalValue::operator*");
  }
  [[nodiscard]] IntervalValue JustifyHours() const {
    return ExcShimUnwrap(TryJustifyHours(), "IntervalValue::JustifyHours");
  }
  [[nodiscard]] IntervalValue JustifyDays() const {
    return ExcShimUnwrap(TryJustifyDays(), "IntervalValue::JustifyDays");
  }
  [[nodiscard]] IntervalValue JustifyInterval() const {
    return ExcShimUnwrap(TryJustifyInterval(),
                         "IntervalValue::JustifyInterval");
  }
  [[nodiscard]] std::string ToString() const {
    return ExcShimUnwrap(TryToString(), "IntervalValue::ToString");
  }
  static IntervalValue Parse(std::string_view text,
                             std::string_view unit = "") {
    return ExcShimUnwrap(TryParse(text, unit), "IntervalValue::Parse");
  }

 private:
  template <typename Fn>
  static StatusOr<IntervalValue> Apply3(const IntervalValue& a,
                                        const IntervalValue& b, Fn&& op) {
    IntervalValue r{};
    if (op(a.months, b.months, &r.months) || op(a.days, b.days, &r.days) ||
        op(a.nanos, b.nanos, &r.nanos)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INTERVAL computation out of range");
    }
    return r;
  }
};

// Thread-local session constants isolated by scope ID.
void SetSessionConstantScope(uint64_t scope);
void SetSessionConstant(std::string_view name, std::string_view value);
[[nodiscard]] std::string GetSessionConstant(std::string_view name);
[[nodiscard]] bool HasSessionConstant(std::string_view name);
void ClearSessionConstants();

}  // namespace tinylamb

#endif  // TINYLAMB_TYPE_INTERVAL_HPP
