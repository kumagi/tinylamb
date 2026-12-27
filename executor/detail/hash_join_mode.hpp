/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP

#include <cstddef>
#include <cstdint>
#include <vector>

#include "expression/expression.hpp"
#include "type/column_name.hpp"

namespace tinylamb {

// Physical hash-join strategy: kInMemory (may reactively spill) or kHybrid
// (DeWitt-style partitioned hybrid hash join).
enum class HashJoinMode : uint8_t {
  kInMemory = 0,
  kHybrid = 1,
};

inline constexpr size_t kHashJoinRowBytesEstimate = 128;

// Exact SQL overflow guard for a lifted expression equi-join key whose
// throwing arithmetic side was rewritten to its non-throwing `SAFE_*` twin.
struct JoinSafeKeyGuard {
  bool on_left{false};
  size_t key_index{0};
  ColumnName safe_col;
  std::vector<ColumnName> src_cols;
  Expression orig_side_expr;
  bool check_residual_first{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_HASH_JOIN_MODE_HPP
