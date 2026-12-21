/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_JOIN_KIND_HPP
#define TINYLAMB_COMMON_JOIN_KIND_HPP

#include <cstddef>
#include <cstdint>

namespace tinylamb {

// Logical output shape shared by the optimizer and physical join operators.
// This belongs in the common layer so plan code does not depend on executor
// headers.
enum class JoinKind : uint8_t {
  kInner = 0,
  kSemi = 1,
  kAnti = 2,
  kNullAwareAnti = 3,
  kLeftOuter = 4,
  kRightOuter = 5,
  kFullOuter = 6,
  kMark = 7,
  kSingle = 8,
};

inline constexpr size_t kJoinKindCount =
    static_cast<size_t>(JoinKind::kSingle) + 1U;

[[nodiscard]] constexpr bool IsSemiOrAntiJoinKind(JoinKind k) noexcept {
  return k == JoinKind::kSemi || k == JoinKind::kAnti ||
         k == JoinKind::kNullAwareAnti;
}

[[nodiscard]] constexpr bool IsOuterJoinKind(JoinKind k) noexcept {
  return k == JoinKind::kLeftOuter || k == JoinKind::kRightOuter ||
         k == JoinKind::kFullOuter;
}

[[nodiscard]] constexpr bool IsMarkOrSingleJoinKind(JoinKind k) noexcept {
  return k == JoinKind::kMark || k == JoinKind::kSingle;
}

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_JOIN_KIND_HPP
