/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
#define TINYLAMB_EXPRESSION_LAMB_FACTS_HPP

#include <compare>
#include <cstdint>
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

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_LAMB_FACTS_HPP
