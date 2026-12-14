/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/fused_grouped_join.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "table/lstable_bridge.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

inline constexpr uint32_t kInvalidRightIdx =
    std::numeric_limits<uint32_t>::max();

StatusOr<std::optional<Relation>> TryNullSignatureFullAggregate(
    TransactionContext& context, const Relation& left, const Relation& right,
    const std::vector<Expression>& predicates, const Scope* outer,
    const CteMap& ctes, const GroupedJoinFusionSpec& fusion);

struct UniqueIntSlot {
  int64_t key{0};
  uint32_t r_idx{std::numeric_limits<uint32_t>::max()};
  uint32_t pad{0};
};

inline size_t HashUniqueIntKey(int64_t k) noexcept {
  uint64_t h = static_cast<uint64_t>(k) * 0x9e3779b97f4a7c15ULL;
  h ^= h >> 32;
  return static_cast<size_t>(h);
}

inline bool TrySetConstantColumnarColumn(ColumnarColumn* col,
                                         ValueType fallback_vt,
                                         bool fallback_unsigned,
                                         bool fallback_interval,
                                         const Value& cv, size_t count,
                                         ColumnarChunk* chunk) {
  if (cv.IsNull()) {
    col->SetConstantNull(fallback_vt, fallback_unsigned, fallback_interval,
                         count);
    return true;
  }
  if (cv.type == ValueType::kArray || cv.IsCaseInsensitive()) {
    return false;
  }
  if ((cv.type == ValueType::kInt64 || cv.type == ValueType::kDate) &&
      (cv.IsUnsigned() || cv.Collation() == 0)) {
    col->SetConstantInt(cv.type, cv.IsUnsigned(), cv.value.int_value, count);
    return true;
  }
  if (cv.type == ValueType::kDouble && cv.Collation() == 0) {
    col->SetConstantDouble(cv.value.double_value, count);
    return true;
  }
  if (cv.type == ValueType::kVarChar && cv.Collation() == 0) {
    ChunkStringArena* arena = chunk->EnsureArena();
    col->SetConstantString(arena->Store(cv.value.varchar_value),
                           cv.IsInterval(), count, chunk->string_arena);
    return true;
  }
  return false;
}

struct DistinctLSTableProbeOutcome {
  bool handled{false};
  std::optional<Relation> result;
};

struct DistinctLSTableProbeContext {
  TransactionContext& context;
  const Relation& left;
  const Relation& right;
  GroupedJoinFusionSpec* fusion{nullptr};
  Relation& result;
  const std::optional<FlatJoinIdxBuckets<int64_t>>& int_buckets;
  const std::vector<EqualityKey>& equality_keys;
  const std::vector<BytecodeProgram>& residual_programs;
  const DeferredLSTableProbe* deferred_left_probe{nullptr};
  const std::vector<BytecodeProgram>& key_programs;
  const std::vector<ProgramShape>& key_shapes;
  size_t left_width{0};
  const std::vector<uint8_t>& def_overwritten_by_pk;
  const std::vector<slot_t>& left_columns;
  const std::vector<int64_t>& left_key_offsets;
  std::chrono::steady_clock::time_point join_begin;
  const std::vector<uint32_t>& dense_int_idxs;
  int64_t dense_int_min{0};
  const std::vector<UniqueIntSlot>& unique_int_table;
  size_t unique_int_mask{0};
  size_t worker_count{1};
  JoinType join_type{JoinType::kInner};
  bool use_dense_int_rows{false};
  bool use_unique_int_table{false};
  bool singleton_right_relation{false};
  bool integer_key{false};
  bool packed_2x32_int_key{false};
  bool prepared_pk_lookups_empty{true};
  bool def_local_preds_ok{false};
  bool distinct_fact_singleton{false};
  bool debug_fusion{false};
};

inline std::optional<BytecodeProgram> CompileAggregateChildOrDirectColumn(
    const AggregateExpression& agg, const Schema& schema) {
  const Expression& child = agg.Child();
  if (!child) {
    return BytecodeProgram{};
  }
  if (auto prog = BytecodeCompiler::CompileRowCached(
          child, schema, BytecodeCompiler::Context::kValue)) {
    return prog;
  }
  // Bare non-bytecode columns (e.g. kNumeric) can still feed ANY_VALUE via the
  // direct-column fast path (eval_pair_program / read_pair_cell bypasses VM).
  if (agg.GetType() == AggregationType::kAnyValue &&
      child->Type() == TypeTag::kColumnValue) {
    const int offset = schema.Offset(child->AsColumnValue().GetColumnName());
    if (offset >= 0 &&
        std::cmp_less_equal(offset, std::numeric_limits<uint16_t>::max())) {
      BytecodeProgram direct;
      direct.AddInstruction({.opcode = BytecodeOp::kLoadColumn,
                             .operand = static_cast<uint16_t>(offset)});
      direct.SetResultType(
          schema.GetColumn(static_cast<size_t>(offset)).Type());
      return direct;
    }
  }
  return std::nullopt;
}

StatusOr<DistinctLSTableProbeOutcome> TryDistinctLSTableProbe(
    const DistinctLSTableProbeContext& ctx);

}  // namespace tinylamb::relational_detail
