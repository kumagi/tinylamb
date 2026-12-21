/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
#define TINYLAMB_EXPRESSION_LAMB_FACTS_HPP

#include <algorithm>
#include <cmath>
#include <compare>
#include <cstdint>
#include <limits>
#include <utility>

namespace tinylamb {

// Epistemic wrappers separating statically proven facts, runtime-guarded facts,
// and cost-only estimates. Intentionally distinct with no implicit conversions
// or default constructors so an estimate or zero value can never be treated as
// a proof without an explicit construction.
template <class T>
struct Proven {
  T value;
  constexpr explicit Proven(T v) : value(std::move(v)) {}
  constexpr bool operator==(const Proven&) const = default;
};

template <class T>
struct Guard {
  T value;
  constexpr explicit Guard(T v) : value(std::move(v)) {}
  constexpr bool operator==(const Guard&) const = default;
};

template <class T>
struct Estimate {
  T value;
  constexpr explicit Estimate(T v) : value(std::move(v)) {}
  constexpr bool operator==(const Estimate&) const = default;
};

// G1: evaluation-frequency partial-order lattice (8 ranks, 9 tags):
//   kStatic < kQuery < kBlock < kSubRegion < {kDict(id, gen), kRun}
//           < kTile < kWord64 < kRow.
// kDict and kRun (and kDict values with different (dict_id, gen)) are
// incomparable; their least upper bound is kTile.
enum class FreqScopeTag : uint8_t {
  kStatic = 0,
  kQuery = 1,
  kBlock = 2,
  kSubRegion = 3,
  kDict = 4,
  kRun = 5,
  kTile = 6,
  kWord64 = 7,
  kRow = 8,
};

struct FreqScope {
  FreqScopeTag tag{FreqScopeTag::kRow};
  uint64_t dict_id{};
  uint64_t gen{};

  [[nodiscard]] static constexpr FreqScope Dict(uint64_t id,
                                                uint64_t generation) noexcept {
    return {FreqScopeTag::kDict, id, generation};
  }

  [[nodiscard]] static constexpr uint8_t Rank(FreqScopeTag t) noexcept {
    switch (t) {
      case FreqScopeTag::kStatic:
        return 0;
      case FreqScopeTag::kQuery:
        return 1;
      case FreqScopeTag::kBlock:
        return 2;
      case FreqScopeTag::kSubRegion:
        return 3;
      case FreqScopeTag::kDict:
      case FreqScopeTag::kRun:
        return 4;
      case FreqScopeTag::kTile:
        return 5;
      case FreqScopeTag::kWord64:
        return 6;
      case FreqScopeTag::kRow:
        return 7;
    }
    return 7;
  }

  [[nodiscard]] constexpr bool operator==(
      const FreqScope& other) const noexcept {
    if (tag != other.tag) return false;
    if (tag != FreqScopeTag::kDict) return true;
    return dict_id == other.dict_id && gen == other.gen;
  }

  [[nodiscard]] constexpr std::partial_ordering operator<=>(
      const FreqScope& other) const noexcept {
    if (*this == other) return std::partial_ordering::equivalent;
    const uint8_t a = Rank(tag);
    const uint8_t b = Rank(other.tag);
    if (a < b) return std::partial_ordering::less;
    if (a > b) return std::partial_ordering::greater;
    return std::partial_ordering::unordered;
  }

  [[nodiscard]] static constexpr FreqScope Join(FreqScope a,
                                                FreqScope b) noexcept {
    if (a == b) return a.tag == FreqScopeTag::kDict ? a : FreqScope{a.tag};
    const uint8_t ra = Rank(a.tag);
    const uint8_t rb = Rank(b.tag);
    if (ra < rb) return b.tag == FreqScopeTag::kDict ? b : FreqScope{b.tag};
    if (rb < ra) return a.tag == FreqScopeTag::kDict ? a : FreqScope{a.tag};
    return FreqScope{FreqScopeTag::kTile};
  }
};

// G3: row-domain transformation kind for relational and stage operations.
enum class DomainKind : uint8_t {
  kBase = 0,
  kSubset = 1,
  kWeighted = 2,
  kExpand = 3,
  kPerm = 4,
  kGroup = 5,
};

// Returns true iff `kind` stays inside a single scalar pipeline domain
// without expanding row cardinality or requiring a blocking boundary.
[[nodiscard]] constexpr bool CanFuseScalarDomain(DomainKind kind) noexcept {
  return kind == DomainKind::kBase || kind == DomainKind::kSubset ||
         kind == DomainKind::kWeighted;
}

// G4: observable SQL-error regime. Fatal errors (OOM, kNoSpace, kTooBigData,
// kCorrupt, statement timeout) are never suppressed under any regime.
enum class ErrorRegime : uint8_t {
  kStrict = 0,
  kPermissiveConj = 1,
  kSuppressed = 2,
};

// G4: algebraic motion and elimination permissions. Default-initialized flags
// grant no permission.
struct EffectFlags {
  bool can_speculate : 1 = false;
  bool can_hoist : 1 = false;
  bool can_sink : 1 = false;
  bool can_reorder : 1 = false;
  bool can_duplicate : 1 = false;
  bool can_drop : 1 = false;

  [[nodiscard]] static constexpr EffectFlags Pure() noexcept {
    return {true, true, true, true, true, true};
  }
  [[nodiscard]] static constexpr EffectFlags Conservative() noexcept {
    return {};
  }
  [[nodiscard]] constexpr EffectFlags Meet(EffectFlags other) const noexcept {
    return {
        can_speculate && other.can_speculate, can_hoist && other.can_hoist,
        can_sink && other.can_sink,           can_reorder && other.can_reorder,
        can_duplicate && other.can_duplicate, can_drop && other.can_drop,
    };
  }
  constexpr bool operator==(const EffectFlags&) const noexcept = default;
};
static_assert(sizeof(EffectFlags) == 1);

// G5: physical buffer aliasing and layout facts.
using AliasSetId = uint32_t;

struct ReprFacts {
  static constexpr AliasSetId kUnknownAliasSet = 0;
  AliasSetId alias_set{kUnknownAliasSet};
  uint32_t alignment{1};
  uint32_t tail_padding_bytes{0};
  // True only when StringSlice inline/prefix padding bytes are proven zero.
  bool slice_zero_padded{false};

  constexpr bool operator==(const ReprFacts&) const noexcept = default;
};

// G2: provenance strength for a derived scalar fact. `kProven` follows from
// static IR/type/immediate properties alone; `kGuarded` depends on a runtime
// guard (e.g. a trusted ZoneMap) and must never be populated from `Estimate`.
enum class FactStrength : uint8_t {
  kNone = 0,
  kGuarded = 1,
  kProven = 2,
};

[[nodiscard]] constexpr FactStrength MeetFactStrength(FactStrength a,
                                                      FactStrength b) noexcept {
  return static_cast<uint8_t>(a) <= static_cast<uint8_t>(b) ? a : b;
}

[[nodiscard]] constexpr FactStrength JoinFactStrength(FactStrength a,
                                                      FactStrength b) noexcept {
  return static_cast<uint8_t>(a) >= static_cast<uint8_t>(b) ? a : b;
}

// G2: three-point nullability summary for a scalar SSA value.
enum class NullState : uint8_t {
  kNotNull = 0,
  kMayNull = 1,
  kAlwaysNull = 2,
};

[[nodiscard]] constexpr NullState JoinNullState(NullState a,
                                                NullState b) noexcept {
  return a == b ? a : NullState::kMayNull;
}

// G4: three-point error summary along active lanes of a scalar SSA value.
// Fatal errors (OOM, kNoSpace, kTooBigData, kCorrupt, cancellation) are
// strictly separated from catchable SQL errors.
enum class ErrorState : uint8_t {
  kNever = 0,
  kMaySqlError = 1,
  kMayFatal = 2,
};

[[nodiscard]] constexpr ErrorState JoinErrorState(ErrorState a,
                                                  ErrorState b) noexcept {
  return static_cast<uint8_t>(a) >= static_cast<uint8_t>(b) ? a : b;
}

struct CheckedIntRange {
  int64_t lo{std::numeric_limits<int64_t>::min()};
  int64_t hi{std::numeric_limits<int64_t>::max()};
  bool is_empty{false};
  bool overflow_free{false};
};

// G2: closed signed 64-bit interval over non-NULL payloads (`is_empty` denotes
// an empty non-NULL set, i.e. all active rows are NULL). Arithmetic uses
// __int128 so intermediate bounds never overflow.
struct IntRange {
  int64_t lo{std::numeric_limits<int64_t>::min()};
  int64_t hi{std::numeric_limits<int64_t>::max()};
  bool is_empty{false};

  static constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  static constexpr int64_t kMax = std::numeric_limits<int64_t>::max();

  [[nodiscard]] static constexpr IntRange Full() noexcept {
    return {kMin, kMax, false};
  }
  [[nodiscard]] static constexpr IntRange Empty() noexcept {
    return {1, 0, true};
  }
  [[nodiscard]] static constexpr IntRange Singleton(int64_t v) noexcept {
    return {v, v, false};
  }
  [[nodiscard]] static constexpr IntRange Bounded(int64_t low,
                                                  int64_t high) noexcept {
    return low > high ? Empty() : IntRange{low, high, false};
  }
  [[nodiscard]] static constexpr IntRange FromChecked(
      const CheckedIntRange& c) noexcept {
    return c.is_empty ? Empty() : IntRange{c.lo, c.hi, false};
  }

  [[nodiscard]] constexpr bool IsFull() const noexcept {
    return !is_empty && lo == kMin && hi == kMax;
  }
  [[nodiscard]] constexpr bool Contains(int64_t v) const noexcept {
    return !is_empty && v >= lo && v <= hi;
  }
  [[nodiscard]] constexpr bool Within(int64_t min_v,
                                      int64_t max_v) const noexcept {
    return is_empty || (lo >= min_v && hi <= max_v);
  }
  [[nodiscard]] constexpr bool IsBoolCanonical() const noexcept {
    return !is_empty && lo >= 0 && hi <= 1;
  }
  [[nodiscard]] constexpr uint8_t MinSignedBits() const noexcept {
    if (is_empty) return 0;
    if (lo >= std::numeric_limits<int8_t>::min() &&
        hi <= std::numeric_limits<int8_t>::max())
      return 8;
    if (lo >= std::numeric_limits<int16_t>::min() &&
        hi <= std::numeric_limits<int16_t>::max())
      return 16;
    if (lo >= std::numeric_limits<int32_t>::min() &&
        hi <= std::numeric_limits<int32_t>::max())
      return 32;
    return 64;
  }

  [[nodiscard]] static constexpr IntRange Union(IntRange a,
                                                IntRange b) noexcept {
    if (a.is_empty) return b;
    if (b.is_empty) return a;
    return {std::min(a.lo, b.lo), std::max(a.hi, b.hi), false};
  }

  [[nodiscard]] static constexpr CheckedIntRange FromWide(
      __int128 low, __int128 high) noexcept {
    if (low > high) return {1, 0, true, true};
    if (low < static_cast<__int128>(kMin) || high > static_cast<__int128>(kMax))
      return {kMin, kMax, false, false};
    return {static_cast<int64_t>(low), static_cast<int64_t>(high), false, true};
  }

  [[nodiscard]] static constexpr CheckedIntRange Add(IntRange a,
                                                     IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1, 0, true, true};
    return FromWide(static_cast<__int128>(a.lo) + b.lo,
                    static_cast<__int128>(a.hi) + b.hi);
  }
  [[nodiscard]] static constexpr CheckedIntRange Sub(IntRange a,
                                                     IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1, 0, true, true};
    return FromWide(static_cast<__int128>(a.lo) - b.hi,
                    static_cast<__int128>(a.hi) - b.lo);
  }
  [[nodiscard]] static constexpr CheckedIntRange Mul(IntRange a,
                                                     IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1, 0, true, true};
    const __int128 p0 = static_cast<__int128>(a.lo) * b.lo;
    const __int128 p1 = static_cast<__int128>(a.lo) * b.hi;
    const __int128 p2 = static_cast<__int128>(a.hi) * b.lo;
    const __int128 p3 = static_cast<__int128>(a.hi) * b.hi;
    const __int128 mn = std::min(std::min(p0, p1), std::min(p2, p3));
    const __int128 mx = std::max(std::max(p0, p1), std::max(p2, p3));
    return FromWide(mn, mx);
  }
  [[nodiscard]] static constexpr CheckedIntRange Neg(IntRange a) noexcept {
    if (a.is_empty) return {1, 0, true, true};
    return FromWide(-static_cast<__int128>(a.hi), -static_cast<__int128>(a.lo));
  }
  [[nodiscard]] static constexpr CheckedIntRange Abs(IntRange a) noexcept {
    if (a.is_empty) return {1, 0, true, true};
    if (a.lo == kMin) return {kMin, kMax, false, false};
    if (a.lo >= 0) return {a.lo, a.hi, false, true};
    if (a.hi <= 0) return {-a.hi, -a.lo, false, true};
    return {0, std::max(-a.lo, a.hi), false, true};
  }
  [[nodiscard]] static constexpr CheckedIntRange Div(IntRange a,
                                                     IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1, 0, true, true};
    if (b.Contains(0) || (a.lo == kMin && b.Contains(-1)))
      return {kMin, kMax, false, false};
    const __int128 q0 = static_cast<__int128>(a.lo) / b.lo;
    const __int128 q1 = static_cast<__int128>(a.lo) / b.hi;
    const __int128 q2 = static_cast<__int128>(a.hi) / b.lo;
    const __int128 q3 = static_cast<__int128>(a.hi) / b.hi;
    return FromWide(std::min(std::min(q0, q1), std::min(q2, q3)),
                    std::max(std::max(q0, q1), std::max(q2, q3)));
  }
  [[nodiscard]] static constexpr CheckedIntRange Mod(IntRange a,
                                                     IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1, 0, true, true};
    // Match EmitBinarySsa: both sdiv and srem treat INT64_MIN % -1 as error.
    if (b.Contains(0) || (a.lo == kMin && b.Contains(-1)))
      return {kMin, kMax, false, false};
    const __int128 abs_lo =
        b.lo < 0 ? -static_cast<__int128>(b.lo) : static_cast<__int128>(b.lo);
    const __int128 abs_hi =
        b.hi < 0 ? -static_cast<__int128>(b.hi) : static_cast<__int128>(b.hi);
    const __int128 rem_cap = std::max(abs_lo, abs_hi) - 1;
    const __int128 mn = a.lo < 0 ? -rem_cap : __int128{0};
    const __int128 mx = a.hi > 0 ? rem_cap : __int128{0};
    return FromWide(mn, mx);
  }

  constexpr bool operator==(const IntRange&) const noexcept = default;
};

struct CheckedDoubleRange {
  double lo{-std::numeric_limits<double>::infinity()};
  double hi{std::numeric_limits<double>::infinity()};
  bool may_be_nan{true};
  bool is_empty{false};
  bool overflow_free{false};
};

// G2: IEEE-754 double interval over non-NULL payloads (default round-to-nearest
// monotonicity). Callers must check `IsFiniteNoNan()` before trusting bounds.
struct DoubleRange {
  double lo{-std::numeric_limits<double>::infinity()};
  double hi{std::numeric_limits<double>::infinity()};
  bool may_be_nan{true};
  bool is_empty{false};

  static constexpr double kInf = std::numeric_limits<double>::infinity();

  [[nodiscard]] static constexpr DoubleRange Full() noexcept {
    return {-kInf, kInf, true, false};
  }
  [[nodiscard]] static constexpr DoubleRange Empty() noexcept {
    return {1.0, 0.0, false, true};
  }
  [[nodiscard]] static inline DoubleRange Singleton(double v) noexcept {
    if (std::isnan(v)) return Full();
    return {v, v, false, false};
  }
  [[nodiscard]] static inline DoubleRange Finite(double low,
                                                 double high) noexcept {
    if (!std::isfinite(low) || !std::isfinite(high)) return Full();
    if (low > high) return Empty();
    return {low, high, false, false};
  }
  [[nodiscard]] static inline DoubleRange FromIntRange(IntRange r) noexcept {
    if (r.is_empty) return Empty();
    return Finite(static_cast<double>(r.lo), static_cast<double>(r.hi));
  }
  [[nodiscard]] static constexpr DoubleRange FromChecked(
      const CheckedDoubleRange& c) noexcept {
    return c.is_empty ? Empty() : DoubleRange{c.lo, c.hi, c.may_be_nan, false};
  }

  [[nodiscard]] inline bool IsFiniteNoNan() const noexcept {
    return is_empty || (!may_be_nan && std::isfinite(lo) && std::isfinite(hi));
  }

  [[nodiscard]] static inline DoubleRange Union(DoubleRange a,
                                                DoubleRange b) noexcept {
    if (a.is_empty) return b;
    if (b.is_empty) return a;
    if (a.may_be_nan || b.may_be_nan) {
      return {std::min(a.lo, b.lo), std::max(a.hi, b.hi), true, false};
    }
    return {std::min(a.lo, b.lo), std::max(a.hi, b.hi), false, false};
  }

  [[nodiscard]] static inline CheckedDoubleRange FromFinite(
      double low, double high) noexcept {
    if (!std::isfinite(low) || !std::isfinite(high))
      return {-kInf, kInf, true, false, false};
    return {low, high, false, false, true};
  }

  [[nodiscard]] static inline CheckedDoubleRange Add(DoubleRange a,
                                                     DoubleRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1.0, 0.0, false, true, true};
    if (!a.IsFiniteNoNan() || !b.IsFiniteNoNan())
      return {-kInf, kInf, true, false, false};
    return FromFinite(a.lo + b.lo, a.hi + b.hi);
  }
  [[nodiscard]] static inline CheckedDoubleRange Sub(DoubleRange a,
                                                     DoubleRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1.0, 0.0, false, true, true};
    if (!a.IsFiniteNoNan() || !b.IsFiniteNoNan())
      return {-kInf, kInf, true, false, false};
    return FromFinite(a.lo - b.hi, a.hi - b.lo);
  }
  [[nodiscard]] static inline CheckedDoubleRange Mul(DoubleRange a,
                                                     DoubleRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1.0, 0.0, false, true, true};
    if (!a.IsFiniteNoNan() || !b.IsFiniteNoNan())
      return {-kInf, kInf, true, false, false};
    const double p0 = a.lo * b.lo;
    const double p1 = a.lo * b.hi;
    const double p2 = a.hi * b.lo;
    const double p3 = a.hi * b.hi;
    if (!std::isfinite(p0) || !std::isfinite(p1) || !std::isfinite(p2) ||
        !std::isfinite(p3))
      return {-kInf, kInf, true, false, false};
    return FromFinite(std::min(std::min(p0, p1), std::min(p2, p3)),
                      std::max(std::max(p0, p1), std::max(p2, p3)));
  }
  [[nodiscard]] static inline CheckedDoubleRange Div(DoubleRange a,
                                                     DoubleRange b) noexcept {
    if (a.is_empty || b.is_empty) return {1.0, 0.0, false, true, true};
    if (!a.IsFiniteNoNan() || !b.IsFiniteNoNan() ||
        (b.lo <= 0.0 && b.hi >= 0.0))
      return {-kInf, kInf, true, false, false};
    const double q0 = a.lo / b.lo;
    const double q1 = a.lo / b.hi;
    const double q2 = a.hi / b.lo;
    const double q3 = a.hi / b.hi;
    if (!std::isfinite(q0) || !std::isfinite(q1) || !std::isfinite(q2) ||
        !std::isfinite(q3))
      return {-kInf, kInf, true, false, false};
    return FromFinite(std::min(std::min(q0, q1), std::min(q2, q3)),
                      std::max(std::max(q0, q1), std::max(q2, q3)));
  }
  [[nodiscard]] static inline DoubleRange Neg(DoubleRange a) noexcept {
    if (a.is_empty) return Empty();
    return {-a.hi, -a.lo, a.may_be_nan, false};
  }
  [[nodiscard]] static inline DoubleRange Abs(DoubleRange a) noexcept {
    if (a.is_empty) return Empty();
    if (a.lo >= 0.0) return a;
    if (a.hi <= 0.0) return {-a.hi, -a.lo, a.may_be_nan, false};
    return {0.0, std::max(-a.lo, a.hi), a.may_be_nan, false};
  }

  constexpr bool operator==(const DoubleRange&) const noexcept = default;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
