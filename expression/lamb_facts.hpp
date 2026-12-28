/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
#define TINYLAMB_EXPRESSION_LAMB_FACTS_HPP

#include <algorithm>
#include <array>
#include <bit>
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

// G1: evaluation-frequency product lattice `TemporalRank x IndexFiber` (U4c).
//   TemporalRank (total order):
//     kStatic < kQuery < kBlock < kSubRegion < kTile < kWord64 < kRow
//   IndexFiber (flat lattice):
//     kUniform < { kDict(col_id, dict_id, gen), kRun(col_id, run_id) } < kRow
// Distinct columns' dictionaries (even sharing one global (dict_id, gen)),
// distinct columns' RLE runs, and dict + run all join to IndexFiber::Row(),
// while a dict/run column joined with a tile-uniform value stays
// (kTile, Dict/Run(...)) so per-tile LUT/run reuse remains exact.
enum class TemporalRank : uint8_t {
  kStatic = 0,
  kQuery = 1,
  kBlock = 2,
  kSubRegion = 3,
  kTile = 4,
  kWord64 = 5,
  kRow = 6,
};

// Kept as an alias for compact 1-byte temporal rank fields (e.g. InstMeta).
using FreqScopeTag = TemporalRank;

enum class IndexFiberKind : uint8_t {
  kUniform = 0,
  kDict = 1,
  kRun = 2,
  kRow = 3,
};

struct IndexFiber {
  IndexFiberKind kind{IndexFiberKind::kUniform};
  uint32_t col_id{};
  uint64_t id{};   // dict_id for kDict, run_id for kRun.
  uint64_t gen{};  // dict generation for kDict; 0 otherwise.

  [[nodiscard]] static constexpr IndexFiber Uniform() noexcept {
    return {IndexFiberKind::kUniform, 0, 0, 0};
  }
  [[nodiscard]] static constexpr IndexFiber Dict(uint32_t col, uint64_t dict_id,
                                                 uint64_t generation) noexcept {
    return {IndexFiberKind::kDict, col, dict_id, generation};
  }
  [[nodiscard]] static constexpr IndexFiber Run(uint32_t col,
                                                uint64_t run_id) noexcept {
    return {IndexFiberKind::kRun, col, run_id, 0};
  }
  [[nodiscard]] static constexpr IndexFiber Row() noexcept {
    return {IndexFiberKind::kRow, 0, 0, 0};
  }

  [[nodiscard]] constexpr IndexFiber Canonical() const noexcept {
    switch (kind) {
      case IndexFiberKind::kUniform:
        return Uniform();
      case IndexFiberKind::kDict:
        return Dict(col_id, id, gen);
      case IndexFiberKind::kRun:
        return Run(col_id, id);
      case IndexFiberKind::kRow:
        return Row();
    }
    return Row();
  }

  [[nodiscard]] constexpr bool operator==(
      const IndexFiber& other) const noexcept {
    if (kind != other.kind) return false;
    if (kind == IndexFiberKind::kDict)
      return col_id == other.col_id && id == other.id && gen == other.gen;
    if (kind == IndexFiberKind::kRun)
      return col_id == other.col_id && id == other.id;
    return true;
  }

  [[nodiscard]] constexpr std::partial_ordering operator<=>(
      const IndexFiber& other) const noexcept {
    if (*this == other) return std::partial_ordering::equivalent;
    if (kind == IndexFiberKind::kUniform || other.kind == IndexFiberKind::kRow)
      return std::partial_ordering::less;
    if (kind == IndexFiberKind::kRow || other.kind == IndexFiberKind::kUniform)
      return std::partial_ordering::greater;
    return std::partial_ordering::unordered;
  }

  [[nodiscard]] static constexpr IndexFiber Join(IndexFiber a,
                                                 IndexFiber b) noexcept {
    if (a == b) return a.Canonical();
    if (a.kind == IndexFiberKind::kUniform) return b.Canonical();
    if (b.kind == IndexFiberKind::kUniform) return a.Canonical();
    return Row();
  }
};

struct FreqScope {
  TemporalRank rank{TemporalRank::kRow};
  IndexFiber fiber{IndexFiber::Row()};

  constexpr FreqScope() noexcept = default;
  constexpr explicit FreqScope(TemporalRank r,
                               IndexFiber f = IndexFiber::Uniform()) noexcept
      : rank(r), fiber(f) {}

  [[nodiscard]] static constexpr FreqScope Uniform(TemporalRank r) noexcept {
    return FreqScope{r, IndexFiber::Uniform()};
  }
  [[nodiscard]] static constexpr FreqScope Row() noexcept {
    return FreqScope{TemporalRank::kRow, IndexFiber::Row()};
  }
  [[nodiscard]] static constexpr FreqScope Dict(
      uint32_t col_id, uint64_t dict_id, uint64_t generation,
      TemporalRank r = TemporalRank::kSubRegion) noexcept {
    return FreqScope{r, IndexFiber::Dict(col_id, dict_id, generation)};
  }
  [[nodiscard]] static constexpr FreqScope Run(
      uint32_t col_id, uint64_t run_id,
      TemporalRank r = TemporalRank::kSubRegion) noexcept {
    return FreqScope{r, IndexFiber::Run(col_id, run_id)};
  }

  [[nodiscard]] static constexpr uint8_t Rank(TemporalRank t) noexcept {
    return static_cast<uint8_t>(t);
  }
  [[nodiscard]] static constexpr TemporalRank JoinRank(
      TemporalRank a, TemporalRank b) noexcept {
    return Rank(a) >= Rank(b) ? a : b;
  }

  // True iff the value can vary per row (cannot be hoisted above row level).
  [[nodiscard]] constexpr bool IsRowVarying() const noexcept {
    return rank == TemporalRank::kRow || fiber.kind == IndexFiberKind::kRow;
  }

  [[nodiscard]] constexpr bool operator==(
      const FreqScope& other) const noexcept {
    return rank == other.rank && fiber == other.fiber;
  }

  [[nodiscard]] constexpr std::partial_ordering operator<=>(
      const FreqScope& other) const noexcept {
    const auto rc = Rank(rank) <=> Rank(other.rank);
    const auto fc = fiber <=> other.fiber;
    if (rc == 0 && fc == 0) return std::partial_ordering::equivalent;
    if (rc <= 0 && fc <= 0) return std::partial_ordering::less;
    if (rc >= 0 && fc >= 0) return std::partial_ordering::greater;
    return std::partial_ordering::unordered;
  }

  [[nodiscard]] static constexpr FreqScope Join(FreqScope a,
                                                FreqScope b) noexcept {
    return FreqScope{JoinRank(a.rank, b.rank),
                     IndexFiber::Join(a.fiber, b.fiber)};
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

// G2 (U4c): provenance-tagged fact wrapper pairing a derived lattice value with
// its own `FactStrength` so `kGuarded` facts cannot be silently laundered into
// `kProven`.
template <class T>
struct Fact {
  T value{};
  FactStrength strength{FactStrength::kNone};
  constexpr bool operator==(const Fact&) const noexcept = default;
};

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

  [[nodiscard]] static constexpr IntRange Intersect(IntRange a,
                                                    IntRange b) noexcept {
    if (a.is_empty || b.is_empty) return Empty();
    return Bounded(std::max(a.lo, b.lo), std::min(a.hi, b.hi));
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
  // Signed-zero-aware total-order bounds on non-NaN doubles (-0.0 < +0.0) so
  // Union/Mul/Div stay strictly commutative on {+0.0, -0.0}. NaN widens
  // conservatively to +/-Inf.
  [[nodiscard]] static inline double MinBound(double x, double y) noexcept {
    if (std::isnan(x) || std::isnan(y)) return -kInf;
    if (x == 0.0 && y == 0.0) {
      return (std::signbit(x) || std::signbit(y)) ? -0.0 : 0.0;
    }
    return x < y ? x : y;
  }
  [[nodiscard]] static inline double MaxBound(double x, double y) noexcept {
    if (std::isnan(x) || std::isnan(y)) return kInf;
    if (x == 0.0 && y == 0.0) {
      return (!std::signbit(x) || !std::signbit(y)) ? 0.0 : -0.0;
    }
    return x > y ? x : y;
  }

  [[nodiscard]] static inline DoubleRange Finite(double low,
                                                 double high) noexcept {
    if (!std::isfinite(low) || !std::isfinite(high)) return Full();
    if (low > high) return Empty();
    if (low == 0.0 && high == 0.0) {
      return {MinBound(low, high), MaxBound(low, high), false, false};
    }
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
    const bool nan = a.may_be_nan || b.may_be_nan || std::isnan(a.lo) ||
                     std::isnan(a.hi) || std::isnan(b.lo) || std::isnan(b.hi);
    return {MinBound(a.lo, b.lo), MaxBound(a.hi, b.hi), nan, false};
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
    return FromFinite(MinBound(MinBound(p0, p1), MinBound(p2, p3)),
                      MaxBound(MaxBound(p0, p1), MaxBound(p2, p3)));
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
    return FromFinite(MinBound(MinBound(q0, q1), MinBound(q2, q3)),
                      MaxBound(MaxBound(q0, q1), MaxBound(q2, q3)));
  }
  [[nodiscard]] static inline DoubleRange Neg(DoubleRange a) noexcept {
    if (a.is_empty) return Empty();
    return {-a.hi, -a.lo, a.may_be_nan, false};
  }
  [[nodiscard]] static inline DoubleRange Abs(DoubleRange a) noexcept {
    if (a.is_empty) return Empty();
    if (std::isnan(a.lo) || std::isnan(a.hi)) return {0.0, kInf, true, false};
    if (a.lo >= 0.0)
      return {std::fabs(a.lo), std::fabs(a.hi), a.may_be_nan, false};
    if (a.hi <= 0.0)
      return {std::fabs(a.hi), std::fabs(a.lo), a.may_be_nan, false};
    return {0.0, MaxBound(std::fabs(a.lo), std::fabs(a.hi)), a.may_be_nan,
            false};
  }

  [[nodiscard]] constexpr bool operator==(
      const DoubleRange& other) const noexcept {
    if (is_empty != other.is_empty) return false;
    if (is_empty) return true;
    return may_be_nan == other.may_be_nan &&
           std::bit_cast<uint64_t>(lo) == std::bit_cast<uint64_t>(other.lo) &&
           std::bit_cast<uint64_t>(hi) == std::bit_cast<uint64_t>(other.hi);
  }
};

// G2 (U4c): 64-bit known-zero / known-one bitmask over non-NULL INT64 payloads.
// Invariant: `(zero & one) == 0`. Right shift is logical (`Lshr`) because
// GoogleSQL / tinylamb `>>` always zero-fills and shifts by `>= 64` yield 0.
struct KnownBits {
  uint64_t zero{0};
  uint64_t one{0};

  [[nodiscard]] static constexpr KnownBits Unknown() noexcept { return {0, 0}; }
  [[nodiscard]] static constexpr KnownBits Constant(int64_t v) noexcept {
    const auto u = std::bit_cast<uint64_t>(v);
    return {~u, u};
  }
  [[nodiscard]] static constexpr KnownBits FromIntRange(IntRange r) noexcept {
    if (r.is_empty || (r.lo < 0) != (r.hi < 0)) return Unknown();
    const auto ulo = std::bit_cast<uint64_t>(r.lo);
    const auto uhi = std::bit_cast<uint64_t>(r.hi);
    const uint64_t diff = ulo ^ uhi;
    if (diff == 0) return {~ulo, ulo};
    const int lead = std::countl_zero(diff);
    if (lead == 0) return Unknown();
    const uint64_t mask = ~uint64_t{0} << (64 - lead);
    return {(~ulo) & mask, ulo & mask};
  }
  [[nodiscard]] static constexpr KnownBits And(KnownBits a,
                                               KnownBits b) noexcept {
    return {a.zero | b.zero, a.one & b.one};
  }
  [[nodiscard]] static constexpr KnownBits Or(KnownBits a,
                                              KnownBits b) noexcept {
    return {a.zero & b.zero, a.one | b.one};
  }
  [[nodiscard]] static constexpr KnownBits Xor(KnownBits a,
                                               KnownBits b) noexcept {
    return {(a.zero & b.zero) | (a.one & b.one),
            (a.zero & b.one) | (a.one & b.zero)};
  }
  [[nodiscard]] static constexpr KnownBits Not(KnownBits a) noexcept {
    return {a.one, a.zero};
  }
  [[nodiscard]] static constexpr KnownBits Shl(KnownBits a,
                                               uint64_t sh) noexcept {
    if (sh >= 64U) return {~uint64_t{0}, 0};
    if (sh == 0U) return a;
    const uint64_t low = (uint64_t{1} << sh) - 1U;
    return {(a.zero << sh) | low, a.one << sh};
  }
  [[nodiscard]] static constexpr KnownBits Lshr(KnownBits a,
                                                uint64_t sh) noexcept {
    if (sh >= 64U) return {~uint64_t{0}, 0};
    if (sh == 0U) return a;
    const uint64_t hi = ~uint64_t{0} << (64U - sh);
    return {(a.zero >> sh) | hi, a.one >> sh};
  }
  [[nodiscard]] static constexpr KnownBits Union(KnownBits a,
                                                 KnownBits b) noexcept {
    return {a.zero & b.zero, a.one & b.one};
  }
  [[nodiscard]] static constexpr KnownBits Intersect(KnownBits a,
                                                     KnownBits b) noexcept {
    const uint64_t z = a.zero | b.zero;
    const uint64_t o = a.one | b.one;
    return (z & o) != 0U ? Unknown() : KnownBits{z, o};
  }
  [[nodiscard]] constexpr IntRange ToIntRange() const noexcept {
    constexpr uint64_t kSign = uint64_t{1} << 63U;
    const uint64_t umin = (one & ~kSign) | ((zero & kSign) != 0U ? 0U : kSign);
    const uint64_t umax =
        ((~zero) & ~kSign) | ((one & kSign) != 0U ? kSign : 0U);
    return IntRange::Bounded(std::bit_cast<int64_t>(umin),
                             std::bit_cast<int64_t>(umax));
  }
  constexpr bool operator==(const KnownBits&) const noexcept = default;
};

// K7: exact hash normalization rules controlling cross-operator hash reuse.
enum class HashNormRule : uint8_t {
  kInt64Exact = 0,
  kDoubleCanonical = 1,  // -0.0 -> +0.0, NaN -> kCanonicalNanHashBits
  kBytesBinary = 2,
  kBytesAsciiCi = 3,
  kNullSentinel = 4,
};

// K7: canonical cross-operator hash equivalence key. Hash values may be reused
// across operators (e.g. Join probe -> GroupAgg HT) iff seed, normalization
// rule, integer width/signedness, and ordered key columns match exactly.
struct HashEquivKey {
  static constexpr size_t kMaxKeys = 16;

  uint64_t seed{0};
  HashNormRule norm{HashNormRule::kInt64Exact};
  uint8_t width_bits{64};
  bool is_unsigned{false};
  uint8_t key_count{0};
  std::array<uint32_t, kMaxKeys> key_cols{};

  [[nodiscard]] static constexpr HashEquivKey Single(
      uint64_t hash_seed, HashNormRule norm_rule, uint32_t col_id,
      uint8_t bits = 64, bool is_unsigned_val = false) noexcept {
    HashEquivKey k;
    k.seed = hash_seed;
    k.norm = norm_rule;
    k.width_bits = bits;
    k.is_unsigned = is_unsigned_val;
    k.key_count = 1;
    k.key_cols[0] = col_id;
    return k;
  }

  [[nodiscard]] constexpr bool Matches(
      const HashEquivKey& other) const noexcept {
    if (key_count == 0 || key_count > kMaxKeys ||
        key_count != other.key_count) {
      return false;
    }
    if (seed != other.seed || norm != other.norm ||
        width_bits != other.width_bits || is_unsigned != other.is_unsigned) {
      return false;
    }
    for (uint8_t i = 0; i < key_count; ++i) {
      if (key_cols[i] != other.key_cols[i]) return false;
    }
    return true;
  }

  [[nodiscard]] constexpr bool operator==(
      const HashEquivKey& other) const noexcept = default;
};

// K7: bounded inline table mapping exact HashEquivKey -> hash_value_id.
// Linear lookup guarantees exact equality with zero heap allocation and zero
// false-positive reuse.
class HashEquivMap {
 public:
  static constexpr uint32_t kNoHashValue = UINT32_MAX;
  static constexpr size_t kMaxEntries = 32;

  [[nodiscard]] uint32_t Lookup(const HashEquivKey& key) const noexcept {
    if (key.key_count == 0 || key.key_count > HashEquivKey::kMaxKeys) {
      return kNoHashValue;
    }
    for (size_t i = 0; i < count_; ++i) {
      if (entries_[i].key.Matches(key)) return entries_[i].hash_value_id;
    }
    return kNoHashValue;
  }

  bool Record(const HashEquivKey& key, uint32_t hash_value_id) noexcept {
    if (key.key_count == 0 || key.key_count > HashEquivKey::kMaxKeys ||
        hash_value_id == kNoHashValue) {
      return false;
    }
    for (size_t i = 0; i < count_; ++i) {
      if (entries_[i].key.Matches(key)) return false;
    }
    if (count_ >= kMaxEntries) return false;
    entries_[count_++] = {key, hash_value_id};
    return true;
  }

 private:
  struct Entry {
    HashEquivKey key{};
    uint32_t hash_value_id{kNoHashValue};
  };
  std::array<Entry, kMaxEntries> entries_{};
  size_t count_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
