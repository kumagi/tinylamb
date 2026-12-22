/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_JOIN_HASH_HPP
#define TINYLAMB_COMMON_JOIN_HASH_HPP

#include <cstdint>

#include "common/hash.hpp"

namespace tinylamb {

// K14: unified with `HashUint64` (`SplitMix64Finalizer`) so runtime filters,
// join hash tables, and OOC radix partitioning share one 64-bit hash (K7).
[[nodiscard]] constexpr uint64_t MixJoinHash(uint64_t hash) noexcept {
  return HashUint64(hash);
}

}  // namespace tinylamb

#endif
