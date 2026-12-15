/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/interval.hpp"

#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/string_util.hpp"

namespace tinylamb {

namespace {
constexpr std::string_view kSpaces = " \t\n\r\v\f";
constexpr double kInt64MinAsDouble = -9223372036854775808.0;
constexpr double kInt64MaxExclusive = 9223372036854775808.0;
constexpr int64_t kDayNanos = 24LL * 3600LL * 1000000000LL;
constexpr int64_t kMonthNanos = 30LL * kDayNanos;

bool FitsInt64Double(double v) noexcept {
  return std::isfinite(v) && v >= kInt64MinAsDouble && v < kInt64MaxExclusive;
}

// Locale-independent parser using std::from_chars (always '.' decimal point).
template <typename T>
bool ParseNumber(std::string_view sv, T* out, bool allow_sign = true) noexcept {
  if (sv.empty() || (!allow_sign && (sv.front() < '0' || sv.front() > '9'))) {
    return false;
  }
  const char* begin = sv.data();
  const char* const end = begin + sv.size();
  if (*begin == '+') {
    ++begin;
    if (begin == end || *begin == '-') {
      return false;
    }
  }
  T value{};
  const auto [ptr, ec] = std::from_chars(begin, end, value);
  if (ec != std::errc() || ptr != end) {
    return false;
  }
  *out = value;
  return true;
}

bool ParseTimeComponent(std::string_view sv, bool allow_two_field,
                        bool minute_to_second, int64_t* hours, int64_t* minutes,
                        double* seconds) noexcept {
  const size_t c1 = sv.find(':');
  if (c1 == std::string_view::npos) {
    return false;
  }
  const size_t c2 = sv.find(':', c1 + 1);
  if (c2 != std::string_view::npos) {
    if (sv.find(':', c2 + 1) != std::string_view::npos) {
      return false;
    }
    return ParseNumber(sv.substr(0, c1), hours) &&
           ParseNumber(sv.substr(c1 + 1, c2 - c1 - 1), minutes) &&
           ParseNumber(sv.substr(c2 + 1), seconds);
  }
  if (!allow_two_field) {
    return false;
  }
  if (minute_to_second) {
    *hours = 0;
    return ParseNumber(sv.substr(0, c1), minutes) &&
           ParseNumber(sv.substr(c1 + 1), seconds);
  }
  *seconds = 0.0;
  return ParseNumber(sv.substr(0, c1), hours) &&
         ParseNumber(sv.substr(c1 + 1), minutes);
}

enum class IntervalField : uint8_t { kMonths, kDays, kNanos };

struct IntervalUnitSpec {
  std::string_view name;
  IntervalField field;
  int64_t factor;
  double double_f1, double_f2;
  constexpr IntervalUnitSpec(std::string_view n, IntervalField f, int64_t fac,
                             double f1, double f2) noexcept
      : name(n), field(f), factor(fac), double_f1(f1), double_f2(f2) {}
};

// Indices 0..5 are the SQL interval range units (year..second).
constexpr std::array<IntervalUnitSpec, 11> kIntervalUnitSpecs = {{
    {"year", IntervalField::kMonths, 12, 12.0, 1.0},
    {"month", IntervalField::kMonths, 1, 1.0, 1.0},
    {"day", IntervalField::kDays, 1, 1.0, 1.0},
    {"hour", IntervalField::kNanos, 3600LL * 1000000000LL, 3600.0, 1e9},
    {"minute", IntervalField::kNanos, 60LL * 1000000000LL, 60.0, 1e9},
    {"second", IntervalField::kNanos, 1000000000LL, 1.0, 1e9},
    {"quarter", IntervalField::kMonths, 3, 3.0, 1.0},
    {"week", IntervalField::kDays, 7, 7.0, 1.0},
    {"millisecond", IntervalField::kNanos, 1000000LL, 1e6, 1.0},
    {"microsecond", IntervalField::kNanos, 1000LL, 1e3, 1.0},
    {"nanosecond", IntervalField::kNanos, 1, 1.0, 1.0},
}};

const IntervalUnitSpec* FindIntervalUnitSpec(std::string_view unit) noexcept {
  // Strip at most one trailing 's' so "monthss" stays rejected.
  if (unit.size() > 1 && unit.back() == 's') {
    unit.remove_suffix(1);
  }
  for (const auto& spec : kIntervalUnitSpecs) {
    if (unit == spec.name) {
      return &spec;
    }
  }
  return nullptr;
}

int RangeUnitIndex(std::string_view name) noexcept {
  const IntervalUnitSpec* spec = FindIntervalUnitSpec(name);
  if (spec == nullptr) {
    return -1;
  }
  const auto idx = static_cast<int>(spec - kIntervalUnitSpecs.data());
  return idx < 6 ? idx : -1;
}

const IntervalUnitSpec* FindRangeUnitSpec(int idx) noexcept {
  return (idx >= 0 && idx < 6) ? &kIntervalUnitSpecs[static_cast<size_t>(idx)]
                               : nullptr;
}

int64_t& FieldRef(IntervalValue& iv, IntervalField field) noexcept {
  return field == IntervalField::kMonths
             ? iv.months
             : (field == IntervalField::kDays ? iv.days : iv.nanos);
}

StatusOr<int64_t> CheckedScaleAdd(int64_t a, int64_t scale, int64_t b) {
  int64_t prod = 0;
  int64_t sum = 0;
  if (__builtin_mul_overflow(a, scale, &prod) ||
      __builtin_add_overflow(prod, b, &sum)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "INTERVAL computation out of range");
  }
  return sum;
}

std::string_view TrimView(std::string_view s) noexcept {
  const size_t a = s.find_first_not_of(kSpaces);
  return a == std::string_view::npos
             ? std::string_view{}
             : s.substr(a, s.find_last_not_of(kSpaces) - a + 1);
}

// Keyed by session scope so shared event-loop threads isolate constants.
struct SessionConstantState {
  uint64_t scope{0};
  std::unordered_map<uint64_t, std::unordered_map<std::string, std::string>>
      constants;
};

SessionConstantState& SessionConstantStateForThread() {
  static thread_local SessionConstantState state;
  return state;
}

const std::string* LookupSessionConstant(std::string_view name) {
  const SessionConstantState& state = SessionConstantStateForThread();
  auto bucket = state.constants.find(state.scope);
  if (bucket == state.constants.end()) {
    return nullptr;
  }
  auto it = bucket->second.find(AsciiToLower(name));
  return it != bucket->second.end() ? &it->second : nullptr;
}

Status Fail(std::string_view msg) {
  return StatusError(StatusCode::kInvalidArgument,
                     "generic::out_of_range: " + std::string(msg));
}
Status FailRange() { return Fail("INTERVAL value out of range"); }

struct IntervalParseState {
  std::string_view s;
  bool overflowed{false};

  [[nodiscard]] Status FailLiteral(std::string_view msg) const {
    return Fail("'" + std::string(s) + "': " + std::string(msg));
  }
  [[nodiscard]] Status FailComponent(std::string_view kind,
                                     std::string_view tok) const {
    return FailLiteral(std::string(kind) + " '" + std::string(tok) + "'");
  }

  int64_t Mul(int64_t a, int64_t b) noexcept {
    int64_t r = 0;
    overflowed = __builtin_mul_overflow(a, b, &r) || overflowed;
    return r;
  }
  int64_t Add(int64_t a, int64_t b) noexcept {
    int64_t r = 0;
    overflowed = __builtin_add_overflow(a, b, &r) || overflowed;
    return r;
  }
  void AddScaled(int64_t& dst, int64_t val, int64_t factor = 1) noexcept {
    dst = Add(dst, factor == 1 ? val : Mul(val, factor));
  }
  [[nodiscard]] StatusOr<IntervalValue> Finish(const IntervalValue& v) const {
    return overflowed ? StatusOr<IntervalValue>(FailRange()) : v;
  }

  // Returns 0 on success, -1 on syntax mismatch, 1 on numeric range overflow.
  int AccumulateTime(IntervalValue* iv, std::string_view p,
                     bool allow_two_field, bool minute_to_second) noexcept {
    int64_t sign = 1;
    if (!p.empty() && p.front() == '-') {
      sign = -1;
      p.remove_prefix(1);
    }
    int64_t th = 0;
    int64_t tm = 0;
    double ts = 0.0;
    if (!ParseTimeComponent(p, allow_two_field, minute_to_second, &th, &tm,
                            &ts)) {
      return -1;
    }
    if (!FitsInt64Double(ts)) {
      return 1;
    }
    const auto s_int = static_cast<int64_t>(ts);
    const auto sub_ns = static_cast<int64_t>(
        std::round((ts - static_cast<double>(s_int)) * 1e9));
    const int64_t day_seconds = Add(Mul(th, 3600), Add(Mul(tm, 60), s_int));
    // Apply sign before combining whole-second and sub-second nanos for
    // INT64_MIN safety.
    iv->nanos = Add(iv->nanos, Add(Mul(Mul(day_seconds, sign), 1000000000LL),
                                   Mul(sub_ns, sign)));
    return 0;
  }

  StatusOr<IntervalValue> ParseIso8601() {
    size_t pos = 1;
    int64_t sign = 1;
    if (pos < s.size() && (s[pos] == '-' || s[pos] == '+')) {
      if (pos + 1 >= s.size() ||
          std::isdigit(static_cast<unsigned char>(s[pos + 1])) == 0) {
        return FailLiteral("missing components");
      }
      sign = (s[pos++] == '-') ? -1 : 1;
    }
    bool in_time = false;
    std::array<int64_t, 5> fields{};  // Y, M, D, H, Min
    double parsed_sec = 0.0;
    uint8_t seen_mask = 0;
    while (pos < s.size()) {
      if (s[pos] == 'T' || s[pos] == 't') {
        if (in_time) {
          return FailLiteral("duplicate 'T' in ISO 8601 interval");
        }
        in_time = true;
        ++pos;
        continue;
      }
      if (s[pos] == '-' || s[pos] == '+') {
        sign = (s[pos++] == '-') ? -1 : 1;
      }
      const size_t num_end =
          std::min(s.size(), s.find_first_not_of("0123456789.", pos));
      if (num_end == pos) {
        return FailLiteral(pos < s.size() ? "Expected number at '" +
                                                std::string(s.substr(pos)) + "'"
                                          : "Expected number at end of string");
      }
      if (num_end >= s.size()) {
        return FailLiteral("Expected designator at end of string");
      }
      const std::string_view num_str = s.substr(pos, num_end - pos);
      const char desig = AsciiToUpper(s[num_end]);
      pos = num_end + 1;
      double parsed = 0.0;
      if (!ParseNumber(num_str, &parsed)) {
        return FailComponent("Invalid numeric component", num_str);
      }
      const double val = parsed * static_cast<double>(sign);
      if (!FitsInt64Double(val)) {
        return FailRange();
      }
      sign = 1;
      const size_t idx = std::string_view(in_time ? "HMS" : "YMD").find(desig);
      if (idx == std::string_view::npos) {
        return FailLiteral("Unexpected '" + std::string(1, desig) + "'");
      }
      const size_t slot = idx + (in_time ? 3 : 0);
      if ((seen_mask & (1U << slot)) != 0) {
        return FailLiteral("duplicate '" + std::string(1, desig) +
                           "' in ISO 8601 interval");
      }
      seen_mask |= static_cast<uint8_t>(1U << slot);
      if (slot == 5) {
        parsed_sec = val;
      } else {
        fields[slot] = static_cast<int64_t>(val);
      }
    }
    const int64_t tot_months = Add(Mul(fields[0], 12), fields[1]);
    const int64_t hour_nanos =
        Mul(Add(Mul(fields[3], 3600), Mul(fields[4], 60)), 1000000000LL);
    const double sec_nanos = std::round(parsed_sec * 1000000000.0);
    if (!FitsInt64Double(sec_nanos)) {
      return FailRange();
    }
    return Finish({.months = tot_months,
                   .days = fields[2],
                   .nanos = Add(hour_nanos, static_cast<int64_t>(sec_nanos))});
  }
};

std::vector<std::string_view> SplitWhitespace(std::string_view sv) {
  std::vector<std::string_view> parts;
  for (size_t i = sv.find_first_not_of(kSpaces); i != std::string_view::npos;
       i = sv.find_first_not_of(kSpaces, i)) {
    const size_t end = sv.find_first_of(kSpaces, i);
    parts.push_back(sv.substr(i, end - i));
    i = end;
  }
  return parts;
}

}  // namespace

void SetSessionConstantScope(uint64_t scope) {
  SessionConstantStateForThread().scope = scope;
}

void SetSessionConstant(std::string_view name, std::string_view value) {
  SessionConstantState& state = SessionConstantStateForThread();
  state.constants[state.scope][AsciiToLower(name)] = std::string(value);
}

std::string GetSessionConstant(std::string_view name) {
  const std::string* v = LookupSessionConstant(name);
  return v != nullptr ? *v : "";
}

bool HasSessionConstant(std::string_view name) {
  return LookupSessionConstant(name) != nullptr;
}

void ClearSessionConstants() {
  SessionConstantState& state = SessionConstantStateForThread();
  state.constants.erase(state.scope);
}

StatusOr<IntervalValue> IntervalValue::TryJustifyHours() const {
  // Normalize hours into [-23, 23], carrying whole days into `days`.
  ASSIGN_OR_RETURN(int64_t, total_nanos,
                   CheckedScaleAdd(days, kDayNanos, nanos));
  return IntervalValue{.months = months,
                       .days = total_nanos / kDayNanos,
                       .nanos = total_nanos % kDayNanos};
}

StatusOr<IntervalValue> IntervalValue::TryJustifyDays() const {
  // Normalize days into [-29, 29], carrying whole 30-day months into `months`.
  ASSIGN_OR_RETURN(int64_t, total_days, CheckedScaleAdd(months, 30, days));
  return IntervalValue{
      .months = total_days / 30, .days = total_days % 30, .nanos = nanos};
}

StatusOr<IntervalValue> IntervalValue::TryJustifyInterval() const {
  ASSIGN_OR_RETURN(int64_t, total_nanos, TryTotalNanos());
  const int64_t rem_after_months = total_nanos % kMonthNanos;
  return IntervalValue{.months = total_nanos / kMonthNanos,
                       .days = rem_after_months / kDayNanos,
                       .nanos = rem_after_months % kDayNanos};
}

StatusOr<std::string> IntervalValue::TryToString() const {
  const int64_t sec = nanos / 1000000000LL;
  std::string out;
  if (months < 0) {
    out.push_back('-');
  }
  AppendInteger(out, std::abs(months / 12));
  out.push_back('-');
  AppendInteger(out, std::abs(months % 12));
  out.push_back(' ');
  AppendInteger(out, days);
  out.push_back(' ');
  if (nanos < 0) {
    out.push_back('-');
  }
  AppendInteger(out, std::abs(sec / 3600));
  out.push_back(':');
  AppendInteger(out, std::abs((sec % 3600) / 60));
  out.push_back(':');
  AppendInteger(out, std::abs(sec % 60));
  if (int64_t sub = std::abs(nanos % 1000000000LL); sub != 0) {
    std::string frac(10, '0');
    frac[0] = '.';
    for (size_t i = 9; i >= 1; --i) {
      frac[i] = static_cast<char>('0' + (sub % 10));
      sub /= 10;
    }
    while (frac.back() == '0') {
      frac.pop_back();
    }
    out.append(frac);
  }
  return out;
}

StatusOr<IntervalValue> IntervalValue::TryFromInteger(int64_t amount,
                                                      std::string_view unit) {
  if (const IntervalUnitSpec* spec =
          FindIntervalUnitSpec(AsciiToLower(TrimView(unit)))) {
    IntervalParseState st{.s = ""};
    IntervalValue out;
    st.AddScaled(FieldRef(out, spec->field), amount, spec->factor);
    return st.Finish(out);
  }
  return TryParse(std::to_string(amount), unit);
}

StatusOr<IntervalValue> IntervalValue::TryParse(std::string_view text,
                                                std::string_view unit_str) {
  std::string_view s = TrimView(text);
  const std::string u = AsciiToLower(TrimView(unit_str));
  if (s.empty()) {
    if (u.empty()) {
      return IntervalValue{};
    }
    // Validate the unit even on an empty amount (e.g. TryParse("", "BOGUS")).
    s = "0";
  }

  IntervalParseState st{.s = s};
  if (s.front() == 'P' || s.front() == 'p') {
    return st.ParseIso8601();
  }

  const size_t to_pos = u.find(" to ");
  const bool has_to = (to_pos != std::string_view::npos);
  const int range_lo =
      has_to ? RangeUnitIndex(std::string_view(u).substr(0, to_pos)) : -1;
  const int range_hi =
      has_to ? RangeUnitIndex(std::string_view(u).substr(to_pos + 4)) : -1;

  // Single unit conversions.
  if (!u.empty() && !has_to) {
    const IntervalUnitSpec* spec = FindIntervalUnitSpec(u);
    IntervalValue iv;
    if (int64_t ival = 0; ParseNumber(s, &ival)) {
      if (spec != nullptr) {
        st.AddScaled(FieldRef(iv, spec->field), ival, spec->factor);
        return st.Finish(iv);
      }
    } else {
      double dval = 0.0;
      if (!ParseNumber(s, &dval)) {
        return Fail("invalid INTERVAL amount: " + std::string(s));
      }
      if (spec != nullptr) {
        const double r = std::round((dval * spec->double_f1) * spec->double_f2);
        if (!FitsInt64Double(r)) {
          return FailRange();
        }
        FieldRef(iv, spec->field) = static_cast<int64_t>(r);
        return iv;
      }
    }
    return st.FailComponent("Unsupported INTERVAL unit", u);
  }

  // Composite literal.
  const bool bare_negative =
      s[0] == '-' && s.find('-', 1) == std::string_view::npos;
  if (u.empty() && s.find(':') == std::string_view::npos &&
      s.find(' ') == std::string_view::npos &&
      (s.find('-') == std::string_view::npos || bare_negative)) {
    return Fail("'" + std::string(s) + "'");
  }
  const std::vector<std::string_view> parts = SplitWhitespace(s);

  // Explicit unit ranges ("month to hour", "day to second", ...).
  if (has_to && range_lo >= 0 && range_hi >= range_lo &&
      static_cast<int>(parts.size()) == (range_hi - range_lo + 1)) {
    IntervalValue iv;
    bool ok = true;
    for (size_t idx = 0; idx < parts.size() && ok; ++idx) {
      const std::string_view p = parts[idx];
      const int unit = range_lo + static_cast<int>(idx);
      if (p.find(':') != std::string_view::npos) {
        ok = unit >= 3 && range_hi >= 3 &&
             st.AccumulateTime(&iv, p, false, false) == 0;
      } else {
        int64_t val = 0;
        const IntervalUnitSpec* spec = FindRangeUnitSpec(unit);
        ok = spec != nullptr && ParseNumber(p, &val);
        if (ok) {
          st.AddScaled(FieldRef(iv, spec->field), val, spec->factor);
          ok = !st.overflowed;
        }
      }
    }
    if (ok) {
      return st.Finish(iv);
    }
    st.overflowed = false;
  }

  if (parts.size() > 3) {
    return st.FailComponent("Unexpected component", parts[3]);
  }
  const bool allow_two_field =
      u.empty() ||
      (has_to && (range_hi - range_lo == 1) && range_lo >= 3 && range_hi <= 5);
  const bool minute_to_second = has_to && range_lo == 4 && range_hi == 5;
  const bool has_ym_or_hms =
      parts.size() == 2 && (parts[0].find('-', 1) != std::string_view::npos ||
                            parts[1].find(':') != std::string_view::npos);

  IntervalValue iv;
  for (size_t idx = 0; idx < parts.size(); ++idx) {
    const std::string_view p = parts[idx];
    if (p.find(':') != std::string_view::npos) {
      const int rc =
          st.AccumulateTime(&iv, p, allow_two_field, minute_to_second);
      if (rc != 0) {
        return rc < 0 ? st.FailComponent("malformed time component", p)
                      : FailRange();
      }
    } else if (p.find('-') != std::string_view::npos && p.size() > 1 &&
               p.find_last_of('-') != 0) {
      const int64_t sign = p.front() == '-' ? -1 : 1;
      const std::string_view ym = sign < 0 ? p.substr(1) : p;
      const size_t dash = ym.find('-');
      int64_t y = 0;
      int64_t m = 0;
      if (dash == std::string_view::npos ||
          !ParseNumber(ym.substr(0, dash), &y, false) ||
          !ParseNumber(ym.substr(dash + 1), &m, false)) {
        return st.FailComponent("malformed year-month component", p);
      }
      st.AddScaled(iv.months, st.Mul(y, sign), 12);
      st.AddScaled(iv.months, m, sign);
    } else {
      int64_t val = 0;
      if (!ParseNumber(p, &val)) {
        return st.FailComponent("invalid numeric component", p);
      }
      if (parts.size() == 3) {
        if (idx == 2) {
          return st.FailComponent("Unexpected component", p);
        }
        st.AddScaled(idx == 0 ? iv.months : iv.days, val, idx == 0 ? 12 : 1);
      } else if (parts.size() == 2) {
        if (u == "year to month") {
          st.AddScaled(iv.months, val, idx == 0 ? 12 : 1);
        } else if (u != "month to day" && has_ym_or_hms) {
          st.AddScaled(iv.days, val);
        } else if (has_to && u != "month to day") {
          return st.FailLiteral("Value does not match INTERVAL " + u);
        } else {
          st.AddScaled(idx == 0 ? iv.months : iv.days, val);
        }
      } else {
        const int uidx = u.empty() ? 2 : (has_to ? range_lo : -1);
        const IntervalUnitSpec* spec =
            (uidx >= 0 && uidx <= 4) ? FindRangeUnitSpec(uidx) : nullptr;
        if (spec == nullptr) {
          return st.FailComponent("Unsupported INTERVAL unit", u);
        }
        st.AddScaled(FieldRef(iv, spec->field), val, spec->factor);
      }
    }
  }

  if (has_to) {
    if (range_lo < 0 || range_hi < range_lo) {
      return st.FailComponent("Invalid INTERVAL unit range", u);
    }
    if ((iv.months != 0 && range_lo > 1) ||
        (iv.days != 0 && (range_lo > 2 || range_hi < 2)) ||
        (iv.nanos != 0 && range_hi < 3)) {
      return st.FailLiteral("Value does not match INTERVAL " + u);
    }
  }
  return st.Finish(iv);
}

}  // namespace tinylamb
