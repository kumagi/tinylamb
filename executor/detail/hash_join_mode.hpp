/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP

#include <cstddef>
#include <cstdint>

// Retained for transitive callers in plan/ (e.g. plan/product_plan.cpp).
#include "executor/detail/query_memory.hpp"

namespace tinylamb {

// Physical hash-join strategy: kInMemory (may reactively spill) or kHybrid
// (DeWitt-style partitioned hybrid hash join).
enum class HashJoinMode : uint8_t {
  kInMemory = 0,
  kHybrid = 1,
};

inline constexpr size_t kHashJoinRowBytesEstimate = 128;

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
