/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_CONTAINER_UTIL_HPP
#define TINYLAMB_COMMON_CONTAINER_UTIL_HPP

#include <algorithm>
#include <cstddef>
#include <new>
#include <stdexcept>

namespace tinylamb {

// Reserves capacity for at least `v.size() + extra` elements while preserving
// amortized O(1) geometric growth, avoiding the O(N^2) copy storm caused by
// repeated `v.reserve(v.size() + k)` calls. Checks for size_t / max_size()
// overflow before growing, and falls back to the exact `needed` capacity if
// doubling hits std::bad_alloc under tight memory budgets.
template <typename Vec>
inline void ReserveGeometric(Vec& v, std::size_t extra) {
  const std::size_t cur_size = v.size();
  const std::size_t max_sz = v.max_size();
  if (extra > max_sz - cur_size) {
    throw std::length_error("ReserveGeometric: container capacity overflow");
  }
  const std::size_t needed = cur_size + extra;
  const std::size_t cap = v.capacity();
  if (needed <= cap) {
    return;
  }
  const std::size_t doubled = cap > max_sz / 2 ? max_sz : cap * 2;
  const std::size_t target = std::max(needed, doubled);
  if (target == needed) {
    v.reserve(needed);
    return;
  }
  try {
    v.reserve(target);
  } catch (const std::bad_alloc&) {
    v.reserve(needed);
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_CONTAINER_UTIL_HPP
