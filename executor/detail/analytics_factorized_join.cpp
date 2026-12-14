/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/analytics_factorized_join.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/factorized_ftree.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/fused_grouped_join.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/pax_jit.hpp"
#include "expression/rewrite.hpp"
#include "table/scan_options.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
namespace {

constexpr size_t kMaxCollapsedAggs = 16;
// Cover SF=30 analytics key domains (e.g. LDBC-SNB 90K forums, H2O id4) in the
// parallel dense accumulator path without spilling to serial hash maps.
constexpr size_t kMaxDenseKeySpan = 524288;
constexpr uint32_t kAbsentSlot = std::numeric_limits<uint32_t>::max();

struct TransparentStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view sv) const noexcept {
    return std::hash<std::string_view>{}(sv);
  }
};

using TransparentStringSlotMap =
    std::unordered_map<std::string, uint32_t, TransparentStringHash,
                       std::equal_to<>>;

enum class SimpleAggKind : uint8_t {
  kCountStar = 0,
  kCount,
  kSum,
  kAvg,
  kMin,
  kMax,
};

struct AggSlotState {
  uint64_t count{0};
  platform::Int128 sum_i128{0};
  platform::Int128 pos_i128{0};
  platform::Int128 neg_i128{0};
  double sum_dbl{0.0};
  Value extremum;
  bool has_extremum{false};
  // 0 = none observed, 1 = signed int64, 2 = double
  uint8_t numeric_mode{0};
  bool invalid{false};
};

inline bool AddCheckedCount(AggSlotState* st, uint64_t delta) noexcept {
  constexpr auto kMaxInt64 =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  if (delta > kMaxInt64 || st->count > kMaxInt64 - delta) {
    st->invalid = true;
    return false;
  }
  st->count += delta;
  return true;
}

inline bool AddCheckedScaledCount(AggSlotState* st, uint64_t count,
                                  uint64_t scale) noexcept {
  constexpr auto kMaxInt64 =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  const platform::UInt128 prod = static_cast<platform::UInt128>(count) *
                                 static_cast<platform::UInt128>(scale);
  if (prod > kMaxInt64) {
    st->invalid = true;
    return false;
  }
  return AddCheckedCount(st, static_cast<uint64_t>(prod));
}

inline bool AddValueWithWeight(AggSlotState* st, SimpleAggKind kind,
                               const Value& val, uint64_t weight) noexcept {
  if (st->invalid || weight == 0) {
    return !st->invalid;
  }
  if (kind == SimpleAggKind::kCountStar) {
    return AddCheckedCount(st, weight);
  }
  if (val.IsNull()) {
    return true;
  }
  if (kind == SimpleAggKind::kCount) {
    return AddCheckedCount(st, weight);
  }
  if (kind == SimpleAggKind::kSum || kind == SimpleAggKind::kAvg) {
    if (val.type == ValueType::kInt64 && !val.IsUnsigned() &&
        !val.IsInterval()) {
      if (st->numeric_mode == 0) {
        st->numeric_mode = 1;
      } else if (st->numeric_mode != 1) {
        st->invalid = true;
        return false;
      }
      const platform::Int128 prod =
          static_cast<platform::Int128>(val.value.int_value) *
          static_cast<platform::Int128>(weight);
      st->sum_i128 += prod;
      if (prod > 0) {
        st->pos_i128 += prod;
      } else if (prod < 0) {
        st->neg_i128 += prod;
      }
      return AddCheckedCount(st, weight);
    }
    if (val.type == ValueType::kDouble && !std::isnan(val.value.double_value) &&
        std::isfinite(val.value.double_value)) {
      // Multiplying a DOUBLE by multiplicity > 1 re-associates IEEE-754
      // addition and can diverge from row-ordered summation near/above 2^53.
      if (weight > 1) {
        st->invalid = true;
        return false;
      }
      if (st->numeric_mode == 0) {
        st->numeric_mode = 2;
      } else if (st->numeric_mode != 2) {
        st->invalid = true;
        return false;
      }
      st->sum_dbl += val.value.double_value;
      if (!std::isfinite(st->sum_dbl)) {
        st->invalid = true;
        return false;
      }
      return AddCheckedCount(st, weight);
    }
    st->invalid = true;
    return false;
  }
  // MIN / MAX (idempotent under weight >= 1).
  if (val.IsCaseInsensitive() || val.IsInterval() ||
      val.type == ValueType::kArray ||
      (val.type == ValueType::kDouble && std::isnan(val.value.double_value))) {
    st->invalid = true;
    return false;
  }
  if (!st->has_extremum) {
    st->extremum = val;
    st->has_extremum = true;
    return true;
  }
  if (st->extremum.type != val.type ||
      st->extremum.IsUnsigned() != val.IsUnsigned()) {
    st->invalid = true;
    return false;
  }
  if (kind == SimpleAggKind::kMin) {
    if (val < st->extremum) {
      st->extremum = val;
    }
  } else {
    if (val > st->extremum) {
      st->extremum = val;
    }
  }
  return true;
}

inline bool AddEntryCellWithWeight(AggSlotState* st, SimpleAggKind kind,
                                   const ColumnarChunk* chunk, const Row* row,
                                   size_t r, slot_t col,
                                   uint64_t weight) noexcept {
  if (st->invalid || weight == 0) {
    return !st->invalid;
  }
  if (kind == SimpleAggKind::kCountStar) {
    return AddCheckedCount(st, weight);
  }
  if (row != nullptr) {
    return AddValueWithWeight(st, kind, (*row)[col], weight);
  }
  const ColumnarColumn& cc = chunk->columns[col];
  if ((kind == SimpleAggKind::kSum || kind == SimpleAggKind::kAvg) &&
      cc.is_uniform && !cc.is_unsigned && !cc.is_interval) {
    if (cc.type == ValueType::kInt64) {
      int64_t iv = 0;
      if (!cc.TryReadNonNullInt(r, &iv)) {
        return true;
      }
      if (st->numeric_mode == 0) {
        st->numeric_mode = 1;
      } else if (st->numeric_mode != 1) {
        st->invalid = true;
        return false;
      }
      const platform::Int128 prod = static_cast<platform::Int128>(iv) *
                                    static_cast<platform::Int128>(weight);
      st->sum_i128 += prod;
      if (prod > 0) {
        st->pos_i128 += prod;
      } else if (prod < 0) {
        st->neg_i128 += prod;
      }
      return AddCheckedCount(st, weight);
    }
    if (cc.type == ValueType::kDouble) {
      double dv = 0.0;
      if (!cc.TryReadNonNullDouble(r, &dv)) {
        return true;
      }
      if (std::isnan(dv) || !std::isfinite(dv)) {
        st->invalid = true;
        return false;
      }
      // Multiplying a DOUBLE by multiplicity > 1 re-associates IEEE-754
      // addition and can diverge from row-ordered summation near/above 2^53.
      if (weight > 1) {
        st->invalid = true;
        return false;
      }
      if (st->numeric_mode == 0) {
        st->numeric_mode = 2;
      } else if (st->numeric_mode != 2) {
        st->invalid = true;
        return false;
      }
      st->sum_dbl += dv;
      if (!std::isfinite(st->sum_dbl)) {
        st->invalid = true;
        return false;
      }
      return AddCheckedCount(st, weight);
    }
  }
  Value tmp;
  cc.WriteValueInto(r, &tmp);
  return AddValueWithWeight(st, kind, tmp, weight);
}

inline bool MergeAggSlot(AggSlotState* dst, const AggSlotState& src,
                         SimpleAggKind kind, uint64_t scale = 1) noexcept {
  if (dst->invalid || src.invalid) {
    dst->invalid = true;
    return false;
  }
  if (scale == 0) {
    return true;
  }
  if (kind == SimpleAggKind::kCountStar || kind == SimpleAggKind::kCount) {
    return AddCheckedScaledCount(dst, src.count, scale);
  }
  if (kind == SimpleAggKind::kSum || kind == SimpleAggKind::kAvg) {
    if (src.numeric_mode == 0) {
      return true;
    }
    if (dst->numeric_mode == 0) {
      dst->numeric_mode = src.numeric_mode;
    } else if (dst->numeric_mode != src.numeric_mode) {
      dst->invalid = true;
      return false;
    }
    if (src.numeric_mode == 1) {
      const auto sc = static_cast<platform::Int128>(scale);
      dst->sum_i128 += src.sum_i128 * sc;
      dst->pos_i128 += src.pos_i128 * sc;
      dst->neg_i128 += src.neg_i128 * sc;
      return AddCheckedScaledCount(dst, src.count, scale);
    }
    if (scale > 1) {
      dst->invalid = true;
      return false;
    }
    dst->sum_dbl += src.sum_dbl;
    if (!std::isfinite(dst->sum_dbl)) {
      dst->invalid = true;
      return false;
    }
    return AddCheckedScaledCount(dst, src.count, scale);
  }
  if (!src.has_extremum) {
    return true;
  }
  if (!dst->has_extremum) {
    dst->extremum = src.extremum;
    dst->has_extremum = true;
    return true;
  }
  if (dst->extremum.type != src.extremum.type ||
      dst->extremum.IsUnsigned() != src.extremum.IsUnsigned()) {
    dst->invalid = true;
    return false;
  }
  if (kind == SimpleAggKind::kMin) {
    if (src.extremum < dst->extremum) {
      dst->extremum = src.extremum;
    }
  } else {
    if (src.extremum > dst->extremum) {
      dst->extremum = src.extremum;
    }
  }
  return true;
}

// Lean proof:
// lean/TinylambOpt/ResearchProofs/SemijoinGuardedCheckedEagerSum.lean (sound)
// Conservative checked finish: rejects (returns false -> fall back to checked
// generic execution) if even the positive partial sum or negative partial sum
// exceeds signed INT64 bounds.
inline bool FinishAggSlot(const AggSlotState& st, SimpleAggKind kind,
                          Value* out) noexcept {
  if (st.invalid) {
    return false;
  }
  switch (kind) {
    case SimpleAggKind::kCountStar:
    case SimpleAggKind::kCount:
      if (st.count >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return false;
      }
      *out = Value(static_cast<int64_t>(st.count));
      return true;
    case SimpleAggKind::kSum: {
      if (st.count == 0 || st.numeric_mode == 0) {
        *out = Value();
        return true;
      }
      if (st.numeric_mode == 1) {
        const platform::Int128 max64 = std::numeric_limits<int64_t>::max();
        const platform::Int128 min64 = std::numeric_limits<int64_t>::min();
        if (st.pos_i128 > max64 || st.neg_i128 < min64 || st.sum_i128 > max64 ||
            st.sum_i128 < min64) {
          return false;
        }
        *out = Value(static_cast<int64_t>(st.sum_i128));
        return true;
      }
      if (!std::isfinite(st.sum_dbl)) {
        return false;
      }
      *out = Value(st.sum_dbl);
      return true;
    }
    case SimpleAggKind::kAvg: {
      if (st.count == 0 || st.numeric_mode == 0) {
        *out = Value();
        return true;
      }
      if (st.numeric_mode == 1) {
        // Canonical AVG accumulates INT64 values in IEEE-754 double, which is
        // bit-exact only while partial sums stay within [-2^53, 2^53]. Beyond
        // that, fall back to the canonical path to avoid 1-ULP divergence.
        constexpr platform::Int128 kMaxExactDouble = platform::Int128{1} << 53;
        if (st.pos_i128 > kMaxExactDouble || st.neg_i128 < -kMaxExactDouble ||
            st.sum_i128 > kMaxExactDouble || st.sum_i128 < -kMaxExactDouble) {
          return false;
        }
        *out = Value(static_cast<double>(st.sum_i128) /
                     static_cast<double>(st.count));
        return true;
      }
      if (!std::isfinite(st.sum_dbl)) {
        return false;
      }
      *out = Value(st.sum_dbl / static_cast<double>(st.count));
      return true;
    }
    case SimpleAggKind::kMin:
    case SimpleAggKind::kMax:
      *out = st.has_extremum ? st.extremum : Value();
      return true;
  }
  return false;
}

template <typename Pack7Map, typename StrMap>
void MigratePack7MapToStringMap(Pack7Map* pack7_map, StrMap* str_map) {
  str_map->reserve(pack7_map->size() + 64);
  for (const auto& [word, sid] : *pack7_map) {
    const auto len = static_cast<size_t>(word & 0xFFU);
    std::string tmp(len, '\0');
    for (size_t i = 0; i < len; ++i) {
      tmp[i] = static_cast<char>((word >> ((7U - i) * 8U)) & 0xFFU);
    }
    str_map->emplace(std::move(tmp), sid);
  }
  pack7_map->clear();
}

std::optional<SimpleAggKind> ClassifySimpleAgg(const AggregateExpression* agg,
                                               bool is_count_star) noexcept {
  if (is_count_star) {
    return SimpleAggKind::kCountStar;
  }
  if (agg == nullptr || agg->Distinct() || agg->WhereFilter() ||
      agg->Having() != AggregateHavingModifier::kNone ||
      !agg->InnerOrderBy().empty() || agg->SecondaryArg() ||
      !agg->ExtraArgs().empty() || !agg->TrailingArgs().empty() ||
      !agg->Child() || agg->NeedsGroupContext() || agg->HasInnerGroupBy()) {
    return std::nullopt;
  }
  switch (agg->GetType()) {
    case AggregationType::kCount:
      return SimpleAggKind::kCount;
    case AggregationType::kSum:
      return SimpleAggKind::kSum;
    case AggregationType::kAvg:
      return SimpleAggKind::kAvg;
    case AggregationType::kMin:
      return SimpleAggKind::kMin;
    case AggregationType::kMax:
      return SimpleAggKind::kMax;
    default:
      return std::nullopt;
  }
}

void RetainColumnarKeepalives(TransactionContext& context,
                              const Relation& rel) {
  if (rel.HasColumnar() && rel.columnar != nullptr &&
      context.execution_runtime() != nullptr) {
    context.execution_runtime()->retained_scan_stores.push_back(rel.columnar);
  }
}

inline void EnsureOwnedValue(Value* v) {
  if (v->type == ValueType::kVarChar && v->owned_data.empty() &&
      !v->value.varchar_value.empty()) {
    v->owned_data.assign(v->value.varchar_value);
    v->value.varchar_value = v->owned_data;
  }
}

void EnsureOwnedStringValues(Row* row) {
  for (Value& v : row->values_) {
    EnsureOwnedValue(&v);
  }
}

bool HasOnlyConstantDirectNodes(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kIntervalExp:
      return true;
    case TypeTag::kColumnValue:
    case TypeTag::kAggregateExp:
    case TypeTag::kQueryExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kLambdaExp:
      return false;
    default:
      break;
  }
  return std::ranges::all_of(ExpressionChildren(expr),
                             HasOnlyConstantDirectNodes);
}

bool IsConstantDirectExpr(const Expression& expr) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return !ContainsParameterSlot(expr);
  }
  return HasOnlyConstantDirectNodes(expr) && !ContainsParameterSlot(expr) &&
         SafeToReduceEvaluationCount(expr);
}

inline bool IsColumnarUniformScalarValue(const Value& v) noexcept {
  if (v.IsNull()) {
    return true;
  }
  if (v.IsUnsigned() || v.IsInterval() || v.IsCaseInsensitive() ||
      v.Collation() != 0) {
    return false;
  }
  return v.type == ValueType::kInt64 || v.type == ValueType::kDate ||
         v.type == ValueType::kDouble || v.type == ValueType::kVarChar;
}

void InitColumnarEmitChunk(ColumnarChunk* ch, size_t reserve_rows,
                           std::span<const ValueType> col_types,
                           std::span<const uint8_t> is_constant) {
  const size_t ncols = col_types.size();
  ch->rows = 0;
  ch->columns.resize(ncols);
  for (size_t ci = 0; ci < ncols; ++ci) {
    if (is_constant[ci] != 0 || col_types[ci] == ValueType::kNull) {
      continue;
    }
    auto& cc = ch->columns[ci];
    cc.type = col_types[ci];
    cc.is_uniform = true;
    cc.encoding = ColumnarColumn::Encoding::kFlat;
    switch (col_types[ci]) {
      case ValueType::kInt64:
      case ValueType::kDate:
        cc.ints.reserve(reserve_rows);
        break;
      case ValueType::kDouble:
        cc.doubles.reserve(reserve_rows);
        break;
      case ValueType::kVarChar:
        cc.strings.reserve(reserve_rows);
        break;
      default:
        break;
    }
  }
}

inline bool AppendColumnarEmitCell(ColumnarChunk* ch, size_t ci,
                                   ValueType expected_type, const Value& cell,
                                   size_t cur_row, uint8_t* saw_non_null) {
  ColumnarColumn& cc = ch->columns[ci];
  if (cell.IsNull()) {
    if (expected_type == ValueType::kNull) {
      return true;
    }
    if (!cc.has_null) {
      cc.has_null = true;
      cc.nulls.assign(cur_row, 0);
    }
    cc.nulls.push_back(1);
    switch (expected_type) {
      case ValueType::kInt64:
      case ValueType::kDate:
        cc.ints.push_back(0);
        break;
      case ValueType::kDouble:
        cc.doubles.push_back(0.0);
        break;
      case ValueType::kVarChar:
        cc.strings.emplace_back();
        break;
      default:
        return false;
    }
    return true;
  }
  if (cell.type != expected_type || cell.IsUnsigned() || cell.IsInterval() ||
      cell.IsCaseInsensitive() || cell.Collation() != 0) {
    return false;
  }
  *saw_non_null = 1;
  if (cc.has_null) {
    cc.nulls.push_back(0);
  }
  switch (expected_type) {
    case ValueType::kInt64:
    case ValueType::kDate:
      cc.ints.push_back(cell.value.int_value);
      break;
    case ValueType::kDouble:
      cc.doubles.push_back(cell.value.double_value);
      break;
    case ValueType::kVarChar:
      cc.strings.push_back(
          cell.value.varchar_value.empty()
              ? std::string_view{}
              : ch->EnsureArena()->Store(cell.value.varchar_value));
      break;
    default:
      return false;
  }
  return true;
}

void FinalizeColumnarEmitChunk(
    ColumnarChunk* ch, std::span<const ValueType> col_types,
    std::span<const uint8_t> is_constant, std::span<const Value> const_vals,
    std::span<const std::string_view> const_svs,
    const std::shared_ptr<ChunkStringArena>& const_arena) {
  const size_t ncols = col_types.size();
  for (size_t ci = 0; ci < ncols; ++ci) {
    if (is_constant[ci] == 0 && col_types[ci] != ValueType::kNull) {
      continue;
    }
    auto& cc = ch->columns[ci];
    if (col_types[ci] == ValueType::kNull || const_vals[ci].IsNull()) {
      cc.SetConstantNull(ValueType::kNull, false, false, ch->rows);
      continue;
    }
    const Value& cv = const_vals[ci];
    switch (col_types[ci]) {
      case ValueType::kInt64:
      case ValueType::kDate:
        cc.SetConstantInt(col_types[ci], false, cv.value.int_value, ch->rows);
        break;
      case ValueType::kDouble:
        cc.SetConstantDouble(cv.value.double_value, ch->rows);
        break;
      case ValueType::kVarChar:
        cc.SetConstantString(const_svs[ci], false, ch->rows,
                             const_svs[ci].empty() ? nullptr : const_arena);
        break;
      default:
        break;
    }
  }
}

std::shared_ptr<ChunkStringArena> PrepareConstantEmitArena(
    std::span<const ValueType> col_types, std::span<const uint8_t> is_constant,
    std::span<const Value> const_vals, std::vector<std::string_view>* out_svs) {
  out_svs->assign(col_types.size(), std::string_view{});
  std::shared_ptr<ChunkStringArena> arena;
  for (size_t ci = 0; ci < col_types.size(); ++ci) {
    if (is_constant[ci] != 0 && col_types[ci] == ValueType::kVarChar &&
        !const_vals[ci].IsNull() &&
        !const_vals[ci].value.varchar_value.empty()) {
      if (arena == nullptr) {
        arena = std::make_shared<ChunkStringArena>();
      }
      (*out_svs)[ci] = arena->Store(const_vals[ci].value.varchar_value);
    }
  }
  return arena;
}

inline bool ReadColValueOrRow(const ColumnarChunk* chunk, const Row* row,
                              size_t chunk_row, slot_t col,
                              Value* out) noexcept {
  if (row != nullptr) {
    *out = (*row)[col];
    return true;
  }
  chunk->columns[col].WriteValueInto(chunk_row, out);
  return true;
}

template <typename Fn>
bool ForEachRelationEntry(const Relation& rel, Fn&& fn) {
  if (rel.HasSpill()) {
    return false;
  }
  if (!rel.HasColumnarOnly()) {
    const std::span<const Row> in_rows = rel.InMemoryRows();
    for (size_t i = 0; i < in_rows.size(); ++i) {
      if (!fn(nullptr, &in_rows[i], i)) {
        return false;
      }
    }
    return true;
  }
  for (const ColumnarChunk& chunk : rel.columnar->chunks) {
    for (size_t r = 0; r < chunk.rows; ++r) {
      if (!fn(&chunk, nullptr, r)) {
        return false;
      }
    }
  }
  return true;
}

template <typename Fn>
Status ParallelForEachRelationEntryRange(const Relation& rel, size_t workers,
                                         Fn&& worker_fn) {
  const size_t total = rel.TotalRows();
  if (total == 0) {
    return Status::kSuccess;
  }
  if (!rel.HasColumnarOnly()) {
    const std::span<const Row> in_rows = rel.InMemoryRows();
    const auto run_w = [&](size_t w) {
      const size_t begin = (total * w) / workers;
      const size_t end = (total * (w + 1)) / workers;
      worker_fn(w, [&](auto&& entry_cb) {
        for (size_t ri = begin; ri < end; ++ri) {
          if (!entry_cb(nullptr, &in_rows[ri], ri)) {
            return;
          }
        }
      });
    };
    if (workers <= 1) {
      run_w(0);
      return Status::kSuccess;
    }
    return RunParallelTasks(workers, run_w);
  }
  const auto& chunks = rel.columnar->chunks;
  const size_t chunk_count = chunks.size();
  const size_t actual_workers =
      std::min(workers, std::max<size_t>(1, chunk_count));
  const auto run_w = [&](size_t w) {
    const size_t c_begin = (chunk_count * w) / actual_workers;
    const size_t c_end = (chunk_count * (w + 1)) / actual_workers;
    worker_fn(w, [&](auto&& entry_cb) {
      for (size_t ci = c_begin; ci < c_end; ++ci) {
        const ColumnarChunk& chunk = chunks[ci];
        for (size_t r = 0; r < chunk.rows; ++r) {
          if (!entry_cb(&chunk, nullptr, r)) {
            return;
          }
        }
      }
    });
  };
  if (actual_workers <= 1) {
    run_w(0);
    return Status::kSuccess;
  }
  return RunParallelTasks(actual_workers, run_w);
}

inline bool ReadIntKeyFromEntry(const ColumnarChunk* chunk, const Row* row,
                                size_t r, slot_t col, ValueType expected_type,
                                int64_t* out, bool* invalid_cell) noexcept {
  if (row != nullptr) {
    const Value& v = (*row)[col];
    if (v.IsNull()) {
      return false;
    }
    if (v.type != expected_type || v.IsUnsigned() || v.IsInterval()) {
      *invalid_cell = true;
      return false;
    }
    *out = v.value.int_value;
    return true;
  }
  const ColumnarColumn& cc = chunk->columns[col];
  if (cc.is_uniform && !cc.is_unsigned && !cc.is_interval &&
      cc.type == expected_type) {
    return cc.TryReadNonNullInt(r, out);
  }
  Value tmp;
  cc.WriteValueInto(r, &tmp);
  if (tmp.IsNull()) {
    return false;
  }
  if (tmp.type != expected_type || tmp.IsUnsigned() || tmp.IsInterval()) {
    *invalid_cell = true;
    return false;
  }
  *out = tmp.value.int_value;
  return true;
}

struct DecodedIntColumnView {
  const int64_t* values{nullptr};
  const uint8_t* nulls{nullptr};
  bool all_null{false};
  bool is_const{false};
  int64_t const_val{0};
  bool ok{false};
};

inline DecodedIntColumnView DecodeIntColumnChunk(
    const ColumnarColumn& cc, size_t n_rows, ValueType expected_type,
    std::vector<int64_t>* val_scratch, std::vector<uint8_t>* null_scratch) {
  DecodedIntColumnView view;
  if (!cc.is_uniform || cc.is_unsigned || cc.is_interval ||
      cc.type != expected_type) {
    return view;
  }
  switch (cc.encoding) {
    case ColumnarColumn::Encoding::kFlat:
      if (cc.ints.size() < n_rows) {
        return view;
      }
      view.values = cc.ints.data();
      view.nulls = (cc.has_null && cc.nulls.size() >= n_rows) ? cc.nulls.data()
                                                              : nullptr;
      view.ok = true;
      return view;
    case ColumnarColumn::Encoding::kConstant:
      view.all_null = cc.const_is_null;
      view.is_const = true;
      view.const_val = cc.const_int;
      view.ok = true;
      return view;
    case ColumnarColumn::Encoding::kFrameOfReference: {
      const uint8_t* nulls = (cc.has_null && cc.borrowed_nulls != nullptr)
                                 ? cc.borrowed_nulls
                                 : nullptr;
      if (cc.for_width == 0) {
        if (nulls == nullptr) {
          view.is_const = true;
          view.const_val = cc.for_base;
          view.ok = true;
          return view;
        }
        val_scratch->assign(n_rows, cc.for_base);
        view.values = val_scratch->data();
        view.nulls = nulls;
        view.ok = true;
        return view;
      }
      if (cc.for_bytes == nullptr) {
        return view;
      }
      val_scratch->resize(n_rows);
      int64_t* dst = val_scratch->data();
      const auto base = static_cast<uint64_t>(cc.for_base);
      const uint8_t* src = cc.for_bytes;
      switch (cc.for_width) {
        case 1:
          for (size_t r = 0; r < n_rows; ++r) {
            dst[r] = static_cast<int64_t>(base + src[r]);
          }
          break;
        case 2:
          for (size_t r = 0; r < n_rows; ++r) {
            uint16_t v = 0;
            std::memcpy(&v, src + (r * sizeof(v)), sizeof(v));
            dst[r] = static_cast<int64_t>(base + v);
          }
          break;
        case 4:
          for (size_t r = 0; r < n_rows; ++r) {
            uint32_t v = 0;
            std::memcpy(&v, src + (r * sizeof(v)), sizeof(v));
            dst[r] = static_cast<int64_t>(base + v);
          }
          break;
        case 8:
          std::memcpy(dst, src, n_rows * sizeof(int64_t));
          break;
        default:
          return view;
      }
      view.values = dst;
      view.nulls = nulls;
      view.ok = true;
      return view;
    }
    case ColumnarColumn::Encoding::kDictionary: {
      if (cc.dict == nullptr) {
        return view;
      }
      val_scratch->resize(n_rows);
      int64_t* dst = val_scratch->data();
      if (!cc.has_null && cc.borrowed_dict_u8 != nullptr &&
          cc.borrowed_count >= n_rows) {
        const uint8_t* codes = cc.borrowed_dict_u8;
        for (size_t r = 0; r < n_rows; ++r) {
          dst[r] = cc.dict->IntEntryAt(codes[r]);
        }
        view.values = dst;
        view.ok = true;
        return view;
      }
      if (!cc.has_null && cc.dict_codes.size() >= n_rows) {
        const uint32_t* codes = cc.dict_codes.data();
        for (size_t r = 0; r < n_rows; ++r) {
          dst[r] = cc.dict->IntEntryAt(codes[r]);
        }
        view.values = dst;
        view.ok = true;
        return view;
      }
      null_scratch->assign(n_rows, 0);
      uint8_t* ndst = null_scratch->data();
      bool any_null = false;
      for (size_t r = 0; r < n_rows; ++r) {
        const uint32_t code = cc.CheckedDictCodeAt(r);
        if (code == ColumnarColumn::kNullDictCode) {
          ndst[r] = 1;
          any_null = true;
        } else {
          dst[r] = cc.dict->IntEntryAt(code);
        }
      }
      view.values = dst;
      view.nulls = any_null ? ndst : nullptr;
      view.ok = true;
      return view;
    }
    case ColumnarColumn::Encoding::kGathered:
    default:
      return view;
  }
}

inline bool ReadStringKeyFromEntry(const ColumnarChunk* chunk, const Row* row,
                                   size_t r, slot_t col, std::string_view* out,
                                   Value* owned_tmp,
                                   bool* invalid_cell) noexcept {
  if (row != nullptr) {
    const Value& v = (*row)[col];
    if (v.IsNull()) {
      return false;
    }
    if (v.type != ValueType::kVarChar || v.IsCaseInsensitive() ||
        v.IsInterval()) {
      *invalid_cell = true;
      return false;
    }
    *out = v.value.varchar_value;
    return true;
  }
  const ColumnarColumn& cc = chunk->columns[col];
  if (cc.is_uniform && !cc.is_unsigned && !cc.is_interval &&
      cc.type == ValueType::kVarChar && chunk->rows > 0) {
    // Verify fallback / collation tags only when not guaranteed binary uniform.
    if (cc.IsFlat() || cc.encoding == ColumnarColumn::Encoding::kDictionary ||
        cc.encoding == ColumnarColumn::Encoding::kConstant) {
      return cc.TryReadNonNullString(r, out);
    }
  }
  cc.WriteValueInto(r, owned_tmp);
  if (owned_tmp->IsNull()) {
    return false;
  }
  if (owned_tmp->type != ValueType::kVarChar ||
      owned_tmp->IsCaseInsensitive() || owned_tmp->IsInterval()) {
    *invalid_cell = true;
    return false;
  }
  *out = owned_tmp->value.varchar_value;
  return true;
}

inline bool ReadIntKeyCell(const Value& v, ValueType expected_type,
                           int64_t* out, bool* invalid_cell) noexcept {
  if (v.IsNull()) {
    return false;
  }
  if (v.type != expected_type || v.IsUnsigned() || v.IsInterval()) {
    *invalid_cell = true;
    return false;
  }
  *out = v.value.int_value;
  return true;
}

// Checks whether an expression (outside AggregateExpression subtrees) ONLY
// reads columns allowed by `allowed_pred(col_name)`.
bool AllNonAggColumnsAllowed(
    const Expression& expr,
    const std::function<bool(const ColumnName&)>& allowed_pred) {
  if (!expr) {
    return true;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    return false;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    if (col.name == "*") {
      return false;
    }
    return allowed_pred(col);
  }
  return std::ranges::all_of(
      ExpressionChildren(expr), [&](const Expression& child) {
        return AllNonAggColumnsAllowed(child, allowed_pred);
      });
}

bool HasSingleEquiKeyCompatible(const Column& lc, const Column& rc) noexcept {
  if (lc.Type() != rc.Type() || lc.IsUnsigned() || rc.IsUnsigned() ||
      lc.IsInterval() || rc.IsInterval()) {
    return false;
  }
  if (lc.Type() == ValueType::kInt64 || lc.Type() == ValueType::kDate) {
    return true;
  }
  return lc.Type() == ValueType::kVarChar &&
         lc.GetTextDomain() == rc.GetTextDomain();
}

void AppendEncodedKeyValue(const Value& v, std::string* out) {
  if (v.IsNull()) {
    out->push_back('\x00');
    return;
  }
  out->push_back(static_cast<char>(static_cast<uint8_t>(v.type) + 1));
  out->push_back(v.IsUnsigned() ? '\x01' : '\x00');
  switch (v.type) {
    case ValueType::kInt64:
    case ValueType::kDate: {
      const auto u = static_cast<uint64_t>(v.value.int_value);
      out->append(reinterpret_cast<const char*>(&u), sizeof(u));
      break;
    }
    case ValueType::kDouble: {
      double d = v.value.double_value;
      if (std::isnan(d)) {
        d = std::numeric_limits<double>::quiet_NaN();
      } else if (d == 0.0) {
        d = 0.0;  // normalize -0.0 == +0.0
      }
      uint64_t u = 0;
      std::memcpy(&u, &d, sizeof(u));
      out->append(reinterpret_cast<const char*>(&u), sizeof(u));
      break;
    }
    case ValueType::kVarChar: {
      const auto len = static_cast<uint32_t>(v.value.varchar_value.size());
      out->append(reinterpret_cast<const char*>(&len), sizeof(len));
      out->append(v.value.varchar_value);
      break;
    }
    default: {
      const std::string s = v.AsString();
      const auto len = static_cast<uint32_t>(s.size());
      out->append(reinterpret_cast<const char*>(&len), sizeof(len));
      out->append(s);
      break;
    }
  }
}

inline void AppendEncodedIntKeyValue(ValueType vt, int64_t iv,
                                     std::string* out) {
  out->push_back(static_cast<char>(static_cast<uint8_t>(vt) + 1));
  out->push_back('\x00');
  const auto u = static_cast<uint64_t>(iv);
  out->append(reinterpret_cast<const char*>(&u), sizeof(u));
}

inline void AppendEncodedStringKeyValue(std::string_view sv, std::string* out) {
  out->push_back(
      static_cast<char>(static_cast<uint8_t>(ValueType::kVarChar) + 1));
  out->push_back('\x00');
  const auto len = static_cast<uint32_t>(sv.size());
  out->append(reinterpret_cast<const char*>(&len), sizeof(len));
  out->append(sv);
}

void EncodeKeyTupleInto(std::span<const Value> vals, std::string* out) {
  out->clear();
  for (const Value& v : vals) {
    AppendEncodedKeyValue(v, out);
  }
}

std::string EncodeKeyTuple(const std::vector<Value>& vals) {
  std::string out;
  EncodeKeyTupleInto(vals, &out);
  return out;
}

StatusOr<Relation> EmitGroupedProjectionRelation(
    TransactionContext& context, const Schema& rep_schema,
    const std::vector<Row>& rep_rows,
    const std::vector<std::vector<AggSlotState>>& group_aggs,
    const std::vector<SimpleAggKind>& agg_kinds,
    const std::optional<Row>& empty_scalar_rep_row,
    const GroupedJoinFusionSpec& fusion, size_t joins_delta,
    size_t comparisons_delta, const std::vector<const Relation*>& keep_rels) {
  const size_t ncols = fusion.select_items.size();
  std::vector<Column> out_cols;
  out_cols.reserve(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    const std::string name =
        i < fusion.select_names.size() && !fusion.select_names[i].empty()
            ? fusion.select_names[i]
            : "col_" + std::to_string(i);
    out_cols.emplace_back(name, ValueType::kNull);
  }
  std::vector<ColumnTypeTracker> col_tracks(ncols);
  Relation out(context.execution_runtime());

  auto emit_one_group = [&](const Row& rep_row,
                            const std::vector<AggSlotState>* states,
                            bool* aborted) -> StatusOr<bool> {
    AggregateResultMap agg_results;
    agg_results.reserve(fusion.aggregates.size());
    for (size_t ai = 0; ai < fusion.aggregates.size(); ++ai) {
      Value v;
      if (states == nullptr) {
        // Empty input table on scalar aggregate: COUNT -> 0, others -> NULL.
        v = (agg_kinds[ai] == SimpleAggKind::kCountStar ||
             agg_kinds[ai] == SimpleAggKind::kCount)
                ? Value(int64_t{0})
                : Value();
      } else {
        if (!FinishAggSlot((*states)[ai], agg_kinds[ai], &v)) {
          *aborted = true;
          return false;
        }
      }
      agg_results.emplace(fusion.aggregates[ai], std::move(v));
    }
    Scope scope{.row = &rep_row, .schema = &rep_schema};
    if (fusion.having) {
      ASSIGN_OR_RETURN(Value, keep,
                       TryEvaluate(fusion.having, scope, &agg_results, context,
                                   /*ctes=*/{}));
      if (!Truthy(keep)) {
        return true;
      }
    }
    Row out_row;
    out_row.values_.reserve(ncols);
    for (size_t ci = 0; ci < ncols; ++ci) {
      ASSIGN_OR_RETURN(Value, cell,
                       TryEvaluate(fusion.select_items[ci], scope, &agg_results,
                                   context, /*ctes=*/{}));
      col_tracks[ci].Observe(cell);
      out_row.values_.push_back(std::move(cell));
    }
    EnsureOwnedStringValues(&out_row);
    out.AddRow(std::move(out_row));
    return true;
  };

  // Fast direct-emit path when there is no HAVING and every SELECT item is a
  // bare column from `rep_schema`, a bare aggregate in `fusion.aggregates`, or
  // a non-volatile constant expression (including ConstantValueExp(Value())
  // window placeholders from ExecuteWindowOverAggregate). Eliminates
  // per-group AggregateResultMap heap allocations and AST TryEvaluate overhead.
  struct DirectEmitItem {
    enum class Kind : uint8_t { kColumn, kAggregate, kConstant };
    Kind kind{Kind::kColumn};
    size_t idx{0};
    Value const_val;
  };
  std::vector<DirectEmitItem> direct_items;
  std::vector<size_t> pending_const_eval_cols;
  bool use_direct_emit = !fusion.having && !rep_rows.empty();
  if (use_direct_emit) {
    direct_items.reserve(ncols);
    for (size_t ci = 0; ci < ncols; ++ci) {
      const Expression& se = fusion.select_items[ci];
      if (!se) {
        use_direct_emit = false;
        break;
      }
      DirectEmitItem item;
      if (se->Type() == TypeTag::kColumnValue) {
        const auto off =
            LocalColumnOffset(rep_schema, se->AsColumnValue().GetColumnName());
        if (!off.has_value()) {
          use_direct_emit = false;
          break;
        }
        item.kind = DirectEmitItem::Kind::kColumn;
        item.idx = static_cast<size_t>(*off);
      } else if (se->Type() == TypeTag::kAggregateExp) {
        const AggregateExpression* ptr = &se->AsAggregateExpression();
        size_t found_ai = SIZE_MAX;
        for (size_t ai = 0; ai < fusion.aggregates.size(); ++ai) {
          if (fusion.aggregates[ai] == ptr) {
            found_ai = ai;
            break;
          }
        }
        if (found_ai == SIZE_MAX) {
          use_direct_emit = false;
          break;
        }
        item.kind = DirectEmitItem::Kind::kAggregate;
        item.idx = found_ai;
      } else if (se->Type() == TypeTag::kConstantValue &&
                 !ContainsParameterSlot(se)) {
        Value cv = se->AsConstantValue().GetValue();
        EnsureOwnedValue(&cv);
        item.kind = DirectEmitItem::Kind::kConstant;
        item.const_val = std::move(cv);
      } else if (IsConstantDirectExpr(se)) {
        pending_const_eval_cols.push_back(ci);
        item.kind = DirectEmitItem::Kind::kConstant;
      } else {
        use_direct_emit = false;
        break;
      }
      direct_items.push_back(std::move(item));
    }
    if (use_direct_emit && !pending_const_eval_cols.empty()) {
      const Scope const_scope{.row = &rep_rows[0], .schema = &rep_schema};
      for (const size_t ci : pending_const_eval_cols) {
        ASSIGN_OR_RETURN(Value, cv,
                         TryEvaluate(fusion.select_items[ci], const_scope,
                                     nullptr, context, /*ctes=*/{}));
        EnsureOwnedValue(&cv);
        direct_items[ci].const_val = std::move(cv);
      }
    }
  }

  bool emitted_columnar = false;
  const size_t min_col_bytes = std::max<size_t>(1, ncols) * sizeof(int64_t);
  const bool budget_allows_columnar =
      rep_rows.size() <=
      QueryMemoryBudget::Global().Remaining() / min_col_bytes;
  if (use_direct_emit && fusion.output_sink == nullptr &&
      (fusion.columnar_output || rep_rows.size() >= 16384) &&
      budget_allows_columnar) {
    // Probe first non-null value per non-constant column to check if all output
    // columns are uniform flat scalar (INT64 / DATE / DOUBLE / VARCHAR / NULL).
    // When `fusion.columnar_output` is set, emitting directly into a
    // ColumnarTable avoids Row allocations and BuildColumnarTableFromRows even
    // below 16384 groups (e.g. TPC-DS q47 6,304 groups).
    std::vector<ValueType> col_types(ncols, ValueType::kNull);
    std::vector<uint8_t> is_constant(ncols, 0);
    std::vector<Value> const_vals(ncols);
    bool all_col_supported = true;
    for (size_t ci = 0; ci < ncols; ++ci) {
      if (direct_items[ci].kind == DirectEmitItem::Kind::kConstant) {
        const Value& cv = direct_items[ci].const_val;
        if (!IsColumnarUniformScalarValue(cv)) {
          all_col_supported = false;
          break;
        }
        is_constant[ci] = 1;
        const_vals[ci] = cv;
        col_types[ci] = cv.IsNull() ? ValueType::kNull : cv.type;
      }
    }
    for (size_t gi = 0; gi < rep_rows.size() && all_col_supported; ++gi) {
      bool any_unknown = false;
      for (size_t ci = 0; ci < ncols; ++ci) {
        if (is_constant[ci] != 0 || col_types[ci] != ValueType::kNull) {
          continue;
        }
        Value agg_cell;
        const Value* cell_ptr = nullptr;
        if (direct_items[ci].kind == DirectEmitItem::Kind::kAggregate) {
          if (!FinishAggSlot(group_aggs[gi][direct_items[ci].idx],
                             agg_kinds[direct_items[ci].idx], &agg_cell)) {
            return StatusError(StatusCode::kInvalidArgument, "eager fallback");
          }
          cell_ptr = &agg_cell;
        } else {
          cell_ptr = &rep_rows[gi][direct_items[ci].idx];
        }
        if (cell_ptr->IsNull()) {
          any_unknown = true;
          continue;
        }
        if (!IsColumnarUniformScalarValue(*cell_ptr)) {
          all_col_supported = false;
          break;
        }
        col_types[ci] = cell_ptr->type;
      }
      if (!any_unknown) {
        break;
      }
    }
    if (all_col_supported) {
      for (size_t ci = 0; ci < ncols; ++ci) {
        if (col_types[ci] == ValueType::kNull) {
          is_constant[ci] = 1;
        }
      }
      std::vector<std::string_view> const_svs;
      std::shared_ptr<ChunkStringArena> const_arena = PrepareConstantEmitArena(
          col_types, is_constant, const_vals, &const_svs);
      auto tbl = std::make_shared<ColumnarTable>();
      const size_t total = rep_rows.size();
      const size_t num_chunks =
          (total + kColumnarChunkRows - 1) / kColumnarChunkRows;
      tbl->chunks.resize(num_chunks);
      std::atomic<bool> ok_col{true};
      std::atomic<bool> eager_fallback{false};
      auto fill_chunk = [&](size_t chunk_i) {
        if (!ok_col.load(std::memory_order_relaxed) ||
            eager_fallback.load(std::memory_order_relaxed)) {
          return;
        }
        const size_t base = chunk_i * kColumnarChunkRows;
        const size_t cnt = std::min(kColumnarChunkRows, total - base);
        ColumnarChunk& ch = tbl->chunks[chunk_i];
        InitColumnarEmitChunk(&ch, cnt, col_types, is_constant);
        uint8_t dummy_non_null = 0;
        for (size_t r = 0; r < cnt; ++r) {
          const Row& rep_row = rep_rows[base + r];
          const std::vector<AggSlotState>& states = group_aggs[base + r];
          for (size_t ci = 0; ci < ncols; ++ci) {
            if (is_constant[ci] != 0) {
              continue;
            }
            if (direct_items[ci].kind == DirectEmitItem::Kind::kAggregate) {
              const size_t ai = direct_items[ci].idx;
              Value agg_cell;
              if (!FinishAggSlot(states[ai], agg_kinds[ai], &agg_cell)) {
                eager_fallback.store(true, std::memory_order_relaxed);
                return;
              }
              if (!AppendColumnarEmitCell(&ch, ci, col_types[ci], agg_cell, r,
                                          &dummy_non_null)) {
                ok_col.store(false, std::memory_order_relaxed);
                return;
              }
            } else {
              const Value& cell = rep_row[direct_items[ci].idx];
              if (!AppendColumnarEmitCell(&ch, ci, col_types[ci], cell, r,
                                          &dummy_non_null)) {
                ok_col.store(false, std::memory_order_relaxed);
                return;
              }
            }
          }
          ++ch.rows;
        }
        FinalizeColumnarEmitChunk(&ch, col_types, is_constant, const_vals,
                                  const_svs, const_arena);
      };
      const size_t col_workers =
          (total >= 16384 && num_chunks >= 8)
              ? std::min(num_chunks, ParallelWorkerCount(total / 8192))
              : 1;
      if (col_workers <= 1) {
        for (size_t ci = 0; ci < num_chunks; ++ci) {
          fill_chunk(ci);
        }
      } else {
        RETURN_IF_FAIL(RunParallelTasks(col_workers, [&](size_t w) {
          const size_t lo = (num_chunks * w) / col_workers;
          const size_t hi = (num_chunks * (w + 1)) / col_workers;
          for (size_t ci = lo; ci < hi; ++ci) {
            fill_chunk(ci);
          }
        }));
      }
      if (eager_fallback.load(std::memory_order_relaxed)) {
        return StatusError(StatusCode::kInvalidArgument, "eager fallback");
      }
      if (ok_col.load(std::memory_order_relaxed)) {
        tbl->total_rows = total;
        for (size_t ci = 0; ci < ncols; ++ci) {
          out_cols[ci] = Column(out_cols[ci].Name(), col_types[ci]);
        }
        const bool all_uniform =
            !out_cols.empty() &&
            std::ranges::all_of(
                col_types, [](ValueType t) { return t != ValueType::kNull; });
        out.schema = Schema("", std::move(out_cols));
        out.SetColumnarTable(std::move(tbl), all_uniform);
        emitted_columnar = true;
      }
    }
  }

  if (emitted_columnar) {
    // Already populated out.schema and out.columnar.
  } else if (use_direct_emit) {
    out.rows.reserve(rep_rows.size());
    for (size_t gi = 0; gi < rep_rows.size(); ++gi) {
      const Row& rep_row = rep_rows[gi];
      const std::vector<AggSlotState>& states = group_aggs[gi];
      Row out_row;
      out_row.values_.reserve(ncols);
      for (size_t ci = 0; ci < ncols; ++ci) {
        Value cell;
        if (direct_items[ci].kind == DirectEmitItem::Kind::kAggregate) {
          const size_t ai = direct_items[ci].idx;
          if (!FinishAggSlot(states[ai], agg_kinds[ai], &cell)) {
            return StatusError(StatusCode::kInvalidArgument, "eager fallback");
          }
        } else if (direct_items[ci].kind == DirectEmitItem::Kind::kConstant) {
          cell = direct_items[ci].const_val;
        } else {
          cell = rep_row[direct_items[ci].idx];
        }
        col_tracks[ci].Observe(cell);
        out_row.values_.push_back(std::move(cell));
      }
      EnsureOwnedStringValues(&out_row);
      out.AddRow(std::move(out_row));
    }
  } else if (rep_rows.empty()) {
    if (fusion.group_keys.empty() && empty_scalar_rep_row.has_value()) {
      bool aborted = false;
      ASSIGN_OR_RETURN(
          bool, ok, emit_one_group(*empty_scalar_rep_row, nullptr, &aborted));
      (void)ok;
      if (aborted) {
        return StatusError(StatusCode::kInvalidArgument, "eager fallback");
      }
    }
  } else {
    for (size_t gi = 0; gi < rep_rows.size(); ++gi) {
      bool aborted = false;
      ASSIGN_OR_RETURN(bool, ok,
                       emit_one_group(rep_rows[gi], &group_aggs[gi], &aborted));
      (void)ok;
      if (aborted) {
        return StatusError(StatusCode::kInvalidArgument, "eager fallback");
      }
    }
  }
  bool all_uniform = true;
  if (!emitted_columnar) {
    all_uniform = ColumnTypeTracker::FinalizeColumns(
        std::span<const std::vector<ColumnTypeTracker>>(&col_tracks, 1),
        out_cols);
    out.schema = Schema("", std::move(out_cols));
    RETURN_IF_FAIL(out.FinishSpill());
    RETURN_IF_FAIL(out.GetStatus());
    out.uniform_cell_types =
        !out.HasSpill() && all_uniform && !out.rows.empty();
  }
  if (fusion.output_sink != nullptr && !out.HasSpill()) {
    const size_t total_out = out.rows.size();
    auto begun = fusion.output_sink->begin(out.schema, total_out, 1);
    RETURN_IF_FAIL(begun.GetStatus());
    if (begun.Value()) {
      fusion.output_sink->used = true;
      std::vector<Value> batch;
      batch.reserve(std::min(total_out, GroupedOutputSink::kBatchRows) * ncols);
      for (size_t first = 0; first < total_out;
           first += GroupedOutputSink::kBatchRows) {
        const size_t count =
            std::min(GroupedOutputSink::kBatchRows, total_out - first);
        batch.clear();
        for (size_t r = 0; r < count; ++r) {
          const Row& row = out.rows[first + r];
          for (size_t c = 0; c < ncols; ++c) {
            batch.push_back(row[c]);
          }
        }
        RETURN_IF_FAIL(fusion.output_sink->push(
            0, first, std::span<const Value>(batch.data(), count * ncols)));
      }
      out.rows.clear();
      out.uniform_cell_types = false;
    }
  }
  if (fusion.columnar_output && !out.HasSpill() && !out.rows.empty()) {
    ASSIGN_OR_RETURN(std::shared_ptr<ColumnarTable>, built,
                     BuildColumnarTableFromRows(out.schema, out.rows));
    out.SetColumnarTable(std::move(built), all_uniform);
  }
  for (const Relation* kr : keep_rels) {
    if (kr != nullptr) {
      RetainColumnarKeepalives(context, *kr);
    }
  }
  out.hash_joins = joins_delta;
  out.in_memory_hash_joins = joins_delta;
  out.join_comparisons = comparisons_delta;
  out.peak_intermediate_rows = out.TotalRows();
  if (context.execution_runtime() != nullptr) {
    ++context.execution_runtime()->grouped_join_fusions;
  }
  return out;
}

bool IsEagerFallbackStatus(const Status& st) {
  return st.GetCode() == StatusCode::kInvalidArgument &&
         st.GetMessage() == "eager fallback";
}

alignas(64) std::atomic<uint64_t> g_factorized_ftree_hits{0};

}  // namespace

uint64_t FactorizedFTreeHitsForTest() noexcept {
  return g_factorized_ftree_hits.load(std::memory_order_relaxed);
}

void ResetFactorizedFTreeHitsForTest() noexcept {
  g_factorized_ftree_hits.store(0, std::memory_order_relaxed);
}

StatusOr<std::optional<Relation>> TryCollapsedRightGroupedJoin(
    TransactionContext& context, const Relation& left, const Relation& right,
    const std::vector<EqualityKey>& equality_keys, JoinType join_type,
    const std::vector<Expression>& residuals,
    const std::vector<BytecodeProgram>& key_programs,
    const std::vector<BytecodeProgram>& child_programs, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion) {
  const bool disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_COLLAPSED_RIGHT_JOIN");
  if (disabled || fusion == nullptr || !fusion->eligible || fusion->fired ||
      outer != nullptr || !ctes.empty() || !residuals.empty() ||
      left.HasSpill() || right.HasSpill() || left.using_columns != nullptr ||
      right.using_columns != nullptr || fusion->anti_unmatched_only ||
      fusion->rollup_count_distribution ||
      (join_type != JoinType::kInner && join_type != JoinType::kLeft) ||
      equality_keys.size() != 1 || fusion->aggregates.empty() ||
      fusion->aggregates.size() > kMaxCollapsedAggs) {
    return std::optional<Relation>{};
  }
  const EqualityKey& eq = equality_keys[0];
  if (eq.null_safe || eq.left_offset != 0 || eq.right_offset != 0 ||
      eq.left >= left.schema.ColumnCount() ||
      eq.right >= right.schema.ColumnCount()) {
    return std::optional<Relation>{};
  }
  const Schema combined_schema = left.schema + right.schema;
  const size_t left_width = left.schema.ColumnCount();
  const size_t right_width = right.schema.ColumnCount();
  if (!HasSingleEquiKeyCompatible(left.schema.GetColumn(eq.left),
                                  right.schema.GetColumn(eq.right))) {
    return std::optional<Relation>{};
  }
  const ValueType key_type = left.schema.GetColumn(eq.left).Type();

  // Verify which side owns GROUP BY keys.
  bool any_key_left = false;
  bool any_key_right = false;
  for (size_t k = 0; k < key_programs.size(); ++k) {
    if (!fusion->group_keys[k] || ContainsQuery(fusion->group_keys[k]) ||
        ContainsParameterSlot(fusion->group_keys[k]) ||
        !ExpressionCannotThrowForPlanner(fusion->group_keys[k])) {
      return std::optional<Relation>{};
    }
    std::vector<slot_t> loads;
    CollectLoadCells(key_programs[k], &loads);
    for (const slot_t c : loads) {
      if (c < left_width) {
        any_key_left = true;
      } else {
        any_key_right = true;
      }
    }
  }
  if (any_key_left && any_key_right) {
    return std::optional<Relation>{};
  }
  bool probe_is_left = true;
  if (any_key_right) {
    if (join_type != JoinType::kInner) {
      return std::optional<Relation>{};
    }
    probe_is_left = false;
  }

  const Relation& probe_rel = probe_is_left ? left : right;
  const Relation& build_rel = probe_is_left ? right : left;
  if (probe_rel.TotalRows() > 64000000 ||
      (probe_rel.TotalRows() > 16000000 && fusion->group_keys.size() > 1)) {
    return std::optional<Relation>{};
  }
  // Reserve working memory for the collapsed build table before materializing
  // it; fall back to the general path when the query memory budget is tight.
  std::shared_ptr<QueryMemoryCharge> build_charge;
  if (build_rel.TotalRows() > 0) {
    const size_t per_build_key_bytes =
        64 + (fusion->aggregates.size() * sizeof(AggSlotState));
    size_t build_est_bytes = 0;
    if (__builtin_mul_overflow(build_rel.TotalRows(), per_build_key_bytes,
                               &build_est_bytes)) {
      return std::optional<Relation>{};
    }
    build_charge = TryReserveQueryMemory(build_est_bytes);
    if (!build_charge) {
      return std::optional<Relation>{};
    }
  }
  const auto probe_key_col =
      static_cast<slot_t>(probe_is_left ? eq.left : eq.right);
  const auto build_key_col =
      static_cast<slot_t>(probe_is_left ? eq.right : eq.left);

  // Classify aggregates and check side isolation.
  std::vector<SimpleAggKind> agg_kinds(fusion->aggregates.size());
  std::vector<bool> agg_on_probe(fusion->aggregates.size(), true);
  std::vector<bool> agg_direct_col(fusion->aggregates.size(), false);
  std::vector<slot_t> agg_local_col(fusion->aggregates.size(), 0);
  for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
    auto kind =
        ClassifySimpleAgg(fusion->aggregates[ai], fusion->count_star[ai]);
    if (!kind.has_value()) {
      return std::optional<Relation>{};
    }
    agg_kinds[ai] = *kind;
    if (fusion->count_star[ai]) {
      agg_on_probe[ai] = true;
      continue;
    }
    const Expression& child = fusion->aggregates[ai]->Child();
    if (ContainsQuery(child) || ContainsParameterSlot(child) ||
        !ExpressionCannotThrowForPlanner(child)) {
      return std::optional<Relation>{};
    }
    std::vector<slot_t> loads;
    CollectLoadCells(child_programs[ai], &loads);
    bool loads_left = false;
    bool loads_right = false;
    for (const slot_t c : loads) {
      if (c < left_width) {
        loads_left = true;
      } else {
        loads_right = true;
      }
    }
    if (loads_left && loads_right) {
      return std::optional<Relation>{};
    }
    const bool on_probe = probe_is_left ? !loads_right : !loads_left;
    agg_on_probe[ai] = on_probe;
    if (child->Type() == TypeTag::kColumnValue) {
      const auto off = LocalColumnOffset(
          combined_schema, child->AsColumnValue().GetColumnName());
      if (off.has_value()) {
        const size_t local = (static_cast<size_t>(*off) < left_width)
                                 ? static_cast<size_t>(*off)
                                 : (static_cast<size_t>(*off) - left_width);
        const bool expected_on_left = static_cast<size_t>(*off) < left_width;
        if (expected_on_left == (probe_is_left ? on_probe : !on_probe)) {
          agg_direct_col[ai] = true;
          agg_local_col[ai] = static_cast<slot_t>(local);
        }
      }
    }
  }

  // Verify HAVING and SELECT non-aggregate references only touch probe GROUP BY
  // columns (or the paired inner join key).
  std::unordered_set<std::string> grouped_col_names;
  for (const Expression& gk : fusion->group_keys) {
    if (gk && gk->Type() == TypeTag::kColumnValue) {
      const auto off = LocalColumnOffset(combined_schema,
                                         gk->AsColumnValue().GetColumnName());
      if (off.has_value()) {
        grouped_col_names.insert(AsciiToLower(
            combined_schema.GetColumn(static_cast<size_t>(*off)).Name().name));
      }
    } else if (!AllNonAggColumnsAllowed(
                   gk, [](const ColumnName&) { return false; })) {
      // Computed GROUP BY key: must match identically in SELECT/HAVING unless
      // only aggregates + constants remain outside GROUP BY.
    }
  }
  const auto col_allowed = [&](const ColumnName& col) -> bool {
    const auto off = LocalColumnOffset(combined_schema, col);
    if (!off.has_value()) {
      return false;
    }
    const auto co = static_cast<size_t>(*off);
    const bool on_left = co < left_width;
    if (on_left == probe_is_left) {
      return std::ranges::any_of(fusion->group_keys, [&](const Expression& gk) {
        if (!gk || gk->Type() != TypeTag::kColumnValue) {
          return false;
        }
        return LocalColumnOffset(combined_schema,
                                 gk->AsColumnValue().GetColumnName()) ==
               static_cast<int>(co);
      });
    }
    if (join_type == JoinType::kInner &&
        co == (on_left ? eq.left : left_width + eq.right)) {
      const size_t probe_eq_combined =
          probe_is_left ? eq.left : (left_width + eq.right);
      return std::ranges::any_of(fusion->group_keys, [&](const Expression& gk) {
        if (!gk || gk->Type() != TypeTag::kColumnValue) {
          return false;
        }
        return LocalColumnOffset(combined_schema,
                                 gk->AsColumnValue().GetColumnName()) ==
               static_cast<int>(probe_eq_combined);
      });
    }
    return false;
  };
  if (fusion->having && !AllNonAggColumnsAllowed(fusion->having, col_allowed)) {
    return std::optional<Relation>{};
  }
  for (const Expression& se : fusion->select_items) {
    // Allow exact GROUP BY expression structural equality too.
    bool matches_group_expr =
        std::ranges::any_of(fusion->group_keys, [&](const Expression& gk) {
          return gk && se && gk->ToString() == se->ToString();
        });
    if (!matches_group_expr && !AllNonAggColumnsAllowed(se, col_allowed)) {
      return std::optional<Relation>{};
    }
  }

  // Resolve GROUP BY key column descriptors for fast extraction on probe.
  std::vector<std::optional<slot_t>> direct_group_probe_cols(
      fusion->group_keys.size());
  for (size_t k = 0; k < fusion->group_keys.size(); ++k) {
    if (fusion->group_keys[k]->Type() == TypeTag::kColumnValue) {
      const auto off = LocalColumnOffset(
          probe_rel.schema,
          fusion->group_keys[k]->AsColumnValue().GetColumnName());
      if (off.has_value()) {
        direct_group_probe_cols[k] = static_cast<slot_t>(*off);
      }
    }
  }

  std::vector<slot_t> build_agg_indices;
  std::vector<slot_t> probe_agg_indices;
  for (size_t ai = 0; ai < agg_kinds.size(); ++ai) {
    if (agg_on_probe[ai]) {
      probe_agg_indices.push_back(static_cast<slot_t>(ai));
    } else {
      build_agg_indices.push_back(static_cast<slot_t>(ai));
    }
  }

  // Phase A: Collapse `build_rel` by `build_key_col`.
  const size_t n_build_aggs = build_agg_indices.size();
  std::vector<uint64_t> collapsed_cnt;
  std::vector<AggSlotState> collapsed_aggs;  // [kid * n_build_aggs + ba]

  const bool is_int_join_key =
      (key_type == ValueType::kInt64 || key_type == ValueType::kDate);

  bool use_dense_int = false;
  int64_t dense_min = 0;
  std::vector<uint32_t> dense_slots;
  std::shared_ptr<QueryMemoryCharge> dense_slots_charge;
  FlatIntKeyMap<uint32_t> int_key_to_slot;
  bool use_pack7_str = (key_type == ValueType::kVarChar);
  const uint32_t max_page_url_id =
      Relation::HasAmpleMemoryBudget() ? 4194304U : 262144U;
  std::vector<uint32_t> page_url_slots;
  std::unordered_map<uint64_t, uint32_t> pack7_key_to_slot;
  TransparentStringSlotMap str_key_to_slot;

  bool phase_a_done = false;
  const bool all_build_aggs_direct = std::ranges::all_of(
      build_agg_indices,
      [&](slot_t ai) { return fusion->count_star[ai] || agg_direct_col[ai]; });
  if (is_int_join_key && build_rel.TotalRows() > 0) {
    int64_t bmin = std::numeric_limits<int64_t>::max();
    int64_t bmax = std::numeric_limits<int64_t>::min();
    bool bad = false;
    const size_t build_workers = (build_rel.TotalRows() >= 32768)
                                     ? ParallelWorkerCount(std::max<size_t>(
                                           1, build_rel.TotalRows() / 16384))
                                     : 1;
    if (build_workers > 1) {
      std::vector<int64_t> w_min(build_workers,
                                 std::numeric_limits<int64_t>::max());
      std::vector<int64_t> w_max(build_workers,
                                 std::numeric_limits<int64_t>::min());
      std::vector<uint8_t> w_bad(build_workers, 0);
      RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
          build_rel, build_workers, [&](size_t w, auto&& iter_fn) {
            int64_t lmin = std::numeric_limits<int64_t>::max();
            int64_t lmax = std::numeric_limits<int64_t>::min();
            bool lbad = false;
            iter_fn([&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
              int64_t kv = 0;
              if (ReadIntKeyFromEntry(chunk, r, ri, build_key_col, key_type,
                                      &kv, &lbad)) {
                lmin = std::min(lmin, kv);
                lmax = std::max(lmax, kv);
              }
              return !lbad;
            });
            w_min[w] = lmin;
            w_max[w] = lmax;
            w_bad[w] = lbad ? 1U : 0U;
          }));
      for (size_t w = 0; w < build_workers; ++w) {
        if (w_bad[w] != 0U) {
          bad = true;
          break;
        }
        bmin = std::min(bmin, w_min[w]);
        bmax = std::max(bmax, w_max[w]);
      }
    } else {
      ForEachRelationEntry(
          build_rel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
            int64_t kv = 0;
            if (ReadIntKeyFromEntry(chunk, r, ri, build_key_col, key_type, &kv,
                                    &bad)) {
              bmin = std::min(bmin, kv);
              bmax = std::max(bmax, kv);
            }
            return !bad;
          });
    }
    if (bad) {
      return std::optional<Relation>{};
    }
    if (bmin <= bmax) {
      const uint64_t span =
          static_cast<uint64_t>(bmax) - static_cast<uint64_t>(bmin) + 1ULL;
      if (span > 0 && span <= kMaxDenseKeySpan) {
        const size_t dense_slot_bytes =
            static_cast<size_t>(span) * sizeof(uint32_t);
        dense_slots_charge = TryReserveQueryMemory(dense_slot_bytes);
        if (!dense_slots_charge) {
          return std::optional<Relation>{};
        }
        use_dense_int = true;
        dense_min = bmin;
        dense_slots.assign(static_cast<size_t>(span), kAbsentSlot);
        if (build_rel.HasColumnarOnly() && build_workers > 1 && span >= 1 &&
            span < 32768 && n_build_aggs == 1 && all_build_aggs_direct &&
            agg_kinds[build_agg_indices[0]] == SimpleAggKind::kSum &&
            !build_rel.schema.GetColumn(agg_local_col[build_agg_indices[0]])
                 .IsUnsigned() &&
            build_rel.schema.GetColumn(agg_local_col[build_agg_indices[0]])
                    .Type() == ValueType::kInt64) {
          const auto span_n = static_cast<size_t>(span);
          const slot_t agg_col = agg_local_col[build_agg_indices[0]];
          struct SmallBuildSlot {
            uint64_t cnt{0};
            uint64_t agg_cnt{0};
            platform::Int128 pos_i128{0};
            platform::Int128 neg_i128{0};
          };
          const auto& chunks = build_rel.columnar->chunks;
          const size_t nchunks = chunks.size();
          const size_t cw =
              std::min(build_workers, std::max<size_t>(1, nchunks));
          const size_t need_bytes = cw * span_n * sizeof(SmallBuildSlot);
          if (auto ccharge = TryReserveQueryMemory(need_bytes)) {
            std::vector<std::vector<SmallBuildSlot>> w_slots(cw);
            std::atomic<bool> fallback_needed{false};
            RETURN_IF_FAIL(RunParallelTasks(cw, [&](size_t w) {
              auto& slots = w_slots[w];
              slots.assign(span_n, SmallBuildSlot{});
              const size_t cb = (nchunks * w) / cw;
              const size_t ce = (nchunks * (w + 1)) / cw;
              std::vector<int64_t> k_buf;
              std::vector<uint8_t> k_nulls;
              std::vector<int64_t> v_buf;
              std::vector<uint8_t> v_nulls;
              for (size_t ci = cb;
                   ci < ce && !fallback_needed.load(std::memory_order_relaxed);
                   ++ci) {
                const ColumnarChunk& ch = chunks[ci];
                if (ch.rows == 0) {
                  continue;
                }
                const DecodedIntColumnView kv =
                    DecodeIntColumnChunk(ch.columns[build_key_col], ch.rows,
                                         key_type, &k_buf, &k_nulls);
                const DecodedIntColumnView vv =
                    DecodeIntColumnChunk(ch.columns[agg_col], ch.rows,
                                         ValueType::kInt64, &v_buf, &v_nulls);
                if (!kv.ok || !vv.ok) {
                  fallback_needed.store(true, std::memory_order_relaxed);
                  return;
                }
                if (kv.all_null) {
                  continue;
                }
                for (size_t ri = 0; ri < ch.rows; ++ri) {
                  if (kv.nulls != nullptr && kv.nulls[ri] != 0) {
                    continue;
                  }
                  const int64_t k = kv.is_const ? kv.const_val : kv.values[ri];
                  const auto off =
                      static_cast<size_t>(static_cast<uint64_t>(k) -
                                          static_cast<uint64_t>(dense_min));
                  auto& cs = slots[off];
                  ++cs.cnt;
                  if (!vv.all_null &&
                      (vv.nulls == nullptr || vv.nulls[ri] == 0)) {
                    const int64_t val =
                        vv.is_const ? vv.const_val : vv.values[ri];
                    ++cs.agg_cnt;
                    if (val >= 0) {
                      cs.pos_i128 += static_cast<platform::Int128>(val);
                    } else {
                      cs.neg_i128 += static_cast<platform::Int128>(val);
                    }
                  }
                }
              }
            }));
            if (!fallback_needed.load(std::memory_order_relaxed)) {
              collapsed_cnt.assign(span_n, 0);
              collapsed_aggs.resize(span_n);
              for (size_t off = 0; off < span_n; ++off) {
                uint64_t total_c = 0;
                uint64_t total_ac = 0;
                platform::Int128 pos = 0;
                platform::Int128 neg = 0;
                for (size_t w = 0; w < cw; ++w) {
                  const auto& cs = w_slots[w][off];
                  total_c += cs.cnt;
                  total_ac += cs.agg_cnt;
                  pos += cs.pos_i128;
                  neg += cs.neg_i128;
                }
                if (total_c == 0) {
                  continue;
                }
                dense_slots[off] = static_cast<uint32_t>(off);
                collapsed_cnt[off] = total_c;
                if (total_ac > 0) {
                  AggSlotState& dst = collapsed_aggs[off];
                  dst.count = total_ac;
                  dst.numeric_mode = 1;
                  dst.pos_i128 = pos;
                  dst.neg_i128 = neg;
                  dst.sum_i128 = pos + neg;
                }
              }
              phase_a_done = true;
            }
          }
        }
        if (!phase_a_done && build_rel.HasColumnarOnly() && build_workers > 1 &&
            span >= 32768 && n_build_aggs == 1 && all_build_aggs_direct &&
            agg_kinds[build_agg_indices[0]] == SimpleAggKind::kSum &&
            !build_rel.schema.GetColumn(agg_local_col[build_agg_indices[0]])
                 .IsUnsigned() &&
            build_rel.schema.GetColumn(agg_local_col[build_agg_indices[0]])
                    .Type() == ValueType::kInt64) {
          const auto span_n = static_cast<size_t>(span);
          const slot_t agg_col = agg_local_col[build_agg_indices[0]];
          struct CompactBuildSlot {
            uint64_t cnt{0};
            uint64_t agg_cnt{0};
            int64_t pos_sum{0};
            int64_t neg_sum{0};
          };
          const size_t compact_bytes = span_n * sizeof(CompactBuildSlot);
          if (auto ccharge = TryReserveQueryMemory(compact_bytes)) {
            std::vector<CompactBuildSlot> cslots(span_n);
            const auto& chunks = build_rel.columnar->chunks;
            const size_t nchunks = chunks.size();
            const size_t cw =
                std::min(build_workers, std::max<size_t>(1, nchunks));
            std::atomic<bool> fallback_needed{false};
            RETURN_IF_FAIL(RunParallelTasks(cw, [&](size_t w) {
              const size_t cb = (nchunks * w) / cw;
              const size_t ce = (nchunks * (w + 1)) / cw;
              std::vector<int64_t> k_buf;
              std::vector<uint8_t> k_nulls;
              std::vector<int64_t> v_buf;
              std::vector<uint8_t> v_nulls;
              constexpr int64_t kSafeBound =
                  std::numeric_limits<int64_t>::max() / 4;
              for (size_t ci = cb;
                   ci < ce && !fallback_needed.load(std::memory_order_relaxed);
                   ++ci) {
                const ColumnarChunk& ch = chunks[ci];
                if (ch.rows == 0) {
                  continue;
                }
                const DecodedIntColumnView kv =
                    DecodeIntColumnChunk(ch.columns[build_key_col], ch.rows,
                                         key_type, &k_buf, &k_nulls);
                const DecodedIntColumnView vv =
                    DecodeIntColumnChunk(ch.columns[agg_col], ch.rows,
                                         ValueType::kInt64, &v_buf, &v_nulls);
                if (!kv.ok || !vv.ok) {
                  fallback_needed.store(true, std::memory_order_relaxed);
                  return;
                }
                if (kv.all_null) {
                  continue;
                }
                for (size_t ri = 0; ri < ch.rows; ++ri) {
                  if (kv.nulls != nullptr && kv.nulls[ri] != 0) {
                    continue;
                  }
                  const int64_t k = kv.is_const ? kv.const_val : kv.values[ri];
                  const auto off =
                      static_cast<size_t>(static_cast<uint64_t>(k) -
                                          static_cast<uint64_t>(dense_min));
                  auto& cs = cslots[off];
                  std::atomic_ref<uint64_t>(cs.cnt).fetch_add(
                      1, std::memory_order_relaxed);
                  if (!vv.all_null &&
                      (vv.nulls == nullptr || vv.nulls[ri] == 0)) {
                    const int64_t val =
                        vv.is_const ? vv.const_val : vv.values[ri];
                    if (val > kSafeBound || val < -kSafeBound) {
                      fallback_needed.store(true, std::memory_order_relaxed);
                      return;
                    }
                    std::atomic_ref<uint64_t>(cs.agg_cnt)
                        .fetch_add(1, std::memory_order_relaxed);
                    if (val >= 0) {
                      const int64_t prev =
                          std::atomic_ref<int64_t>(cs.pos_sum)
                              .fetch_add(val, std::memory_order_relaxed);
                      if (prev > kSafeBound) {
                        fallback_needed.store(true, std::memory_order_relaxed);
                        return;
                      }
                    } else {
                      const int64_t prev =
                          std::atomic_ref<int64_t>(cs.neg_sum)
                              .fetch_add(val, std::memory_order_relaxed);
                      if (prev < -kSafeBound) {
                        fallback_needed.store(true, std::memory_order_relaxed);
                        return;
                      }
                    }
                  }
                }
              }
            }));
            if (!fallback_needed.load(std::memory_order_relaxed)) {
              collapsed_cnt.assign(span_n, 0);
              collapsed_aggs.resize(span_n);
              const size_t mw =
                  ParallelWorkerCount(std::max<size_t>(1, span_n / 4096));
              RETURN_IF_FAIL(RunParallelTasks(mw, [&](size_t w) {
                const size_t b = (span_n * w) / mw;
                const size_t e = (span_n * (w + 1)) / mw;
                for (size_t off = b; off < e; ++off) {
                  const auto& cs = cslots[off];
                  if (cs.cnt == 0) {
                    continue;
                  }
                  dense_slots[off] = static_cast<uint32_t>(off);
                  collapsed_cnt[off] = cs.cnt;
                  if (cs.agg_cnt > 0) {
                    AggSlotState& dst = collapsed_aggs[off];
                    dst.count = cs.agg_cnt;
                    dst.numeric_mode = 1;
                    dst.pos_i128 = static_cast<platform::Int128>(cs.pos_sum);
                    dst.neg_i128 = static_cast<platform::Int128>(cs.neg_sum);
                    dst.sum_i128 = dst.pos_i128 + dst.neg_i128;
                  }
                }
              }));
              phase_a_done = true;
            }
          }
        }
        if (!phase_a_done && build_workers > 1 && all_build_aggs_direct) {
          const size_t per_worker_dense_bytes =
              static_cast<size_t>(span) *
              (sizeof(uint64_t) + (n_build_aggs * sizeof(AggSlotState)));
          size_t blocals_bytes = 0;
          std::shared_ptr<QueryMemoryCharge> blocals_charge;
          if (__builtin_mul_overflow(build_workers, per_worker_dense_bytes,
                                     &blocals_bytes)) {
            return std::optional<Relation>{};
          }
          blocals_charge = TryReserveQueryMemory(blocals_bytes);
          if (!blocals_charge) {
            return std::optional<Relation>{};
          }
          struct alignas(64) BuildLocal {
            std::vector<uint64_t> cnt;
            std::vector<AggSlotState> aggs;
            bool invalid{false};
          };
          std::vector<BuildLocal> blocals(build_workers);
          RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
              build_rel, build_workers, [&](size_t w, auto&& iter_fn) {
                BuildLocal& bl = blocals[w];
                bl.cnt.assign(static_cast<size_t>(span), 0);
                if (n_build_aggs > 0) {
                  bl.aggs.resize(static_cast<size_t>(span) * n_build_aggs);
                }
                iter_fn([&](const ColumnarChunk* chunk, const Row* r,
                            size_t ri) {
                  int64_t kv = 0;
                  if (!ReadIntKeyFromEntry(chunk, r, ri, build_key_col,
                                           key_type, &kv, &bl.invalid)) {
                    return !bl.invalid;
                  }
                  const auto off =
                      static_cast<size_t>(static_cast<uint64_t>(kv) -
                                          static_cast<uint64_t>(dense_min));
                  ++bl.cnt[off];
                  for (size_t ba = 0; ba < n_build_aggs; ++ba) {
                    const slot_t ai = build_agg_indices[ba];
                    if (!AddEntryCellWithWeight(
                            &bl.aggs[(off * n_build_aggs) + ba], agg_kinds[ai],
                            chunk, r, ri, agg_local_col[ai], 1)) {
                      bl.invalid = true;
                      return false;
                    }
                  }
                  return true;
                });
              }));
          for (const BuildLocal& bl : blocals) {
            if (bl.invalid) {
              return std::optional<Relation>{};
            }
          }
          const auto span_n = static_cast<size_t>(span);
          collapsed_cnt.assign(span_n, 0);
          if (n_build_aggs > 0) {
            collapsed_aggs.resize(span_n * n_build_aggs);
          }
          const size_t merge_workers =
              ParallelWorkerCount(std::max<size_t>(1, span_n / 4096));
          std::atomic<bool> merge_failed{false};
          RETURN_IF_FAIL(RunParallelTasks(merge_workers, [&](size_t mw) {
            const size_t begin = (span_n * mw) / merge_workers;
            const size_t end = (span_n * (mw + 1)) / merge_workers;
            for (size_t off = begin; off < end; ++off) {
              uint64_t total_c = 0;
              for (const BuildLocal& bl : blocals) {
                if (bl.cnt.empty()) {
                  continue;
                }
                total_c += bl.cnt[off];
              }
              if (total_c == 0) {
                continue;
              }
              dense_slots[off] = static_cast<uint32_t>(off);
              collapsed_cnt[off] = total_c;
              if (n_build_aggs > 0) {
                const size_t base = off * n_build_aggs;
                for (const BuildLocal& bl : blocals) {
                  if (bl.cnt.empty() || bl.cnt[off] == 0) {
                    continue;
                  }
                  for (size_t ba = 0; ba < n_build_aggs; ++ba) {
                    const slot_t ai = build_agg_indices[ba];
                    if (!MergeAggSlot(&collapsed_aggs[base + ba],
                                      bl.aggs[base + ba], agg_kinds[ai], 1)) {
                      merge_failed.store(true, std::memory_order_relaxed);
                      return;
                    }
                  }
                }
              }
            }
          }));
          if (merge_failed.load(std::memory_order_relaxed)) {
            return std::optional<Relation>{};
          }
          phase_a_done = true;
        }
      }
    }
  } else if (!is_int_join_key && n_build_aggs == 0 &&
             build_rel.TotalRows() >= 32768) {
    const size_t build_workers =
        ParallelWorkerCount(std::max<size_t>(1, build_rel.TotalRows() / 16384));
    if (build_workers > 1) {
      std::vector<std::vector<uint32_t>> w_pids(build_workers);
      std::vector<uint32_t> w_max(build_workers, 0);
      std::vector<uint8_t> w_ok(build_workers, 1);
      std::vector<uint8_t> w_invalid(build_workers, 0);
      RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
          build_rel, build_workers, [&](size_t w, auto&& iter_fn) {
            auto& pids = w_pids[w];
            uint32_t lmax = 0;
            bool lok = true;
            bool linv = false;
            Value owned_tmp;
            iter_fn([&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
              std::string_view sv;
              if (!ReadStringKeyFromEntry(chunk, r, ri, build_key_col, &sv,
                                          &owned_tmp, &linv)) {
                return !linv;
              }
              uint32_t pid = 0;
              if (!TryParseCanonicalPageUrl(sv, &pid, max_page_url_id)) {
                lok = false;
                return false;
              }
              pids.push_back(pid);
              lmax = std::max(lmax, pid);
              return true;
            });
            w_max[w] = lmax;
            w_ok[w] = lok ? 1U : 0U;
            w_invalid[w] = linv ? 1U : 0U;
          }));
      bool any_inv = false;
      bool all_ok = true;
      uint32_t gmax = 0;
      size_t total_pids = 0;
      for (size_t w = 0; w < build_workers; ++w) {
        if (w_invalid[w] != 0U) {
          any_inv = true;
          break;
        }
        if (w_ok[w] == 0U) {
          all_ok = false;
          break;
        }
        gmax = std::max(gmax, w_max[w]);
        total_pids += w_pids[w].size();
      }
      if (any_inv) {
        return std::optional<Relation>{};
      }
      if (all_ok && total_pids > 0) {
        const size_t span = static_cast<size_t>(gmax) + 1;
        const size_t need_bytes = span * (sizeof(uint32_t) + sizeof(uint64_t));
        if (auto pcharge = TryReserveQueryMemory(need_bytes)) {
          page_url_slots.assign(span, kAbsentSlot);
          collapsed_cnt.assign(span, 0);
          RETURN_IF_FAIL(RunParallelTasks(build_workers, [&](size_t w) {
            for (const uint32_t pid : w_pids[w]) {
              std::atomic_ref<uint64_t>(collapsed_cnt[pid])
                  .fetch_add(1, std::memory_order_relaxed);
              std::atomic_ref<uint32_t>(page_url_slots[pid])
                  .store(pid, std::memory_order_relaxed);
            }
          }));
          phase_a_done = true;
        }
      }
    }
  }

  std::vector<std::pair<std::string, uint32_t>> pack7_overflow_entries;
  auto get_or_alloc_slot = [&](uint32_t* slot_out, const int64_t* ikey,
                               std::string_view skey) -> bool {
    if (is_int_join_key) {
      if (use_dense_int) {
        const auto off = static_cast<size_t>(static_cast<uint64_t>(*ikey) -
                                             static_cast<uint64_t>(dense_min));
        uint32_t& ref = dense_slots[off];
        if (ref == kAbsentSlot) {
          ref = static_cast<uint32_t>(collapsed_cnt.size());
          collapsed_cnt.push_back(0);
          if (n_build_aggs > 0) {
            collapsed_aggs.resize(collapsed_cnt.size() * n_build_aggs);
          }
        }
        *slot_out = ref;
        return true;
      }
      if (const uint32_t* existing = int_key_to_slot.Find(*ikey)) {
        *slot_out = *existing;
        return true;
      }
      const auto sid = static_cast<uint32_t>(collapsed_cnt.size());
      collapsed_cnt.push_back(0);
      if (n_build_aggs > 0) {
        collapsed_aggs.resize(collapsed_cnt.size() * n_build_aggs);
      }
      *int_key_to_slot.TryEmplace(*ikey) = sid;
      *slot_out = sid;
      return true;
    }
    // Lean proof:
    // lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/DictionaryJoinsAndLateLabels.lean
    // (UrlGrouping_sound) Canonical "page-<N>" URLs map bijectively into a
    // dense flat array, disjoint from pack7/literal string maps.
    uint32_t page_id = 0;
    if (TryParseCanonicalPageUrl(skey, &page_id, max_page_url_id)) {
      if (page_id >= page_url_slots.size()) {
        page_url_slots.resize(static_cast<size_t>(page_id) + 1, kAbsentSlot);
      }
      uint32_t& ref = page_url_slots[page_id];
      if (ref == kAbsentSlot) {
        ref = static_cast<uint32_t>(collapsed_cnt.size());
        collapsed_cnt.push_back(0);
        if (n_build_aggs > 0) {
          collapsed_aggs.resize(collapsed_cnt.size() * n_build_aggs);
        }
      }
      *slot_out = ref;
      return true;
    }
    if (use_pack7_str) {
      if (auto p7 = PackShortString7(skey)) {
        auto [it, inserted] = pack7_key_to_slot.emplace(
            *p7, static_cast<uint32_t>(collapsed_cnt.size()));
        if (inserted) {
          collapsed_cnt.push_back(0);
          if (n_build_aggs > 0) {
            collapsed_aggs.resize(collapsed_cnt.size() * n_build_aggs);
          }
          if (n_build_aggs == 0) {
            // Keep key text only if we need to spill into str_key_to_slot
            // later.
          }
        }
        *slot_out = it->second;
        return true;
      }
      // First >7-byte string seen: migrate existing pack7 map to str map once.
      use_pack7_str = false;
      MigratePack7MapToStringMap(&pack7_key_to_slot, &str_key_to_slot);
    }
    auto it = str_key_to_slot.find(skey);
    if (it != str_key_to_slot.end()) {
      *slot_out = it->second;
      return true;
    }
    const auto sid = static_cast<uint32_t>(collapsed_cnt.size());
    collapsed_cnt.push_back(0);
    if (n_build_aggs > 0) {
      collapsed_aggs.resize(collapsed_cnt.size() * n_build_aggs);
    }
    str_key_to_slot.emplace(std::string(skey), sid);
    *slot_out = sid;
    return true;
  };

  Row build_eval_scratch(std::vector<Value>(left_width + right_width));
  Value build_key_owned_tmp;
  bool build_invalid = false;
  Status build_status = Status::kSuccess;
  if (!phase_a_done) {
    ForEachRelationEntry(build_rel, [&](const ColumnarChunk* chunk,
                                        const Row* r, size_t ri) {
      uint32_t sid = kAbsentSlot;
      if (is_int_join_key) {
        int64_t kv = 0;
        if (!ReadIntKeyFromEntry(chunk, r, ri, build_key_col, key_type, &kv,
                                 &build_invalid)) {
          return !build_invalid;
        }
        get_or_alloc_slot(&sid, &kv, {});
      } else {
        std::string_view sv;
        if (!ReadStringKeyFromEntry(chunk, r, ri, build_key_col, &sv,
                                    &build_key_owned_tmp, &build_invalid)) {
          return !build_invalid;
        }
        get_or_alloc_slot(&sid, nullptr, sv);
      }
      ++collapsed_cnt[sid];
      if (n_build_aggs > 0) {
        const size_t offset = probe_is_left ? left_width : 0;
        for (size_t ba = 0; ba < n_build_aggs; ++ba) {
          const slot_t ai = build_agg_indices[ba];
          if (agg_direct_col[ai]) {
            if (!AddEntryCellWithWeight(
                    &collapsed_aggs[(sid * n_build_aggs) + ba], agg_kinds[ai],
                    chunk, r, ri, agg_local_col[ai], 1)) {
              build_invalid = true;
              return false;
            }
          } else {
            if (r != nullptr) {
              for (size_t c = 0; c < r->Count(); ++c) {
                build_eval_scratch.values_[offset + c] = (*r)[c];
              }
            } else {
              for (size_t c = 0; c < build_rel.schema.ColumnCount(); ++c) {
                chunk->columns[c].WriteValueInto(
                    ri, &build_eval_scratch.values_[offset + c]);
              }
            }
            StatusOr<Value> eval_or =
                child_programs[ai].TryEvaluateRow(build_eval_scratch);
            if (!eval_or.HasValue()) {
              build_status = eval_or.GetStatus();
              build_invalid = true;
              return false;
            }
            Value val = eval_or.MoveValue();
            if (!AddValueWithWeight(&collapsed_aggs[(sid * n_build_aggs) + ba],
                                    agg_kinds[ai], val, 1)) {
              build_invalid = true;
              return false;
            }
          }
        }
      }
      return true;
    });
  }
  RETURN_IF_FAIL(build_status);
  if (build_invalid) {
    return std::optional<Relation>{};
  }

  // Empty build relation with INNER join: 0 matched rows.
  const bool build_is_empty = collapsed_cnt.empty();
  if (build_is_empty && join_type == JoinType::kInner) {
    std::optional<Row> empty_rep;
    if (fusion->group_keys.empty()) {
      empty_rep = Row(std::vector<Value>(left_width + right_width));
    }
    auto res_or = EmitGroupedProjectionRelation(
        context, combined_schema, {}, {}, agg_kinds, empty_rep, *fusion,
        left.hash_joins + right.hash_joins + 1,
        left.join_comparisons + right.join_comparisons, {&left, &right});
    if (!res_or.HasValue()) {
      if (!IsEagerFallbackStatus(res_or.GetStatus())) {
        return res_or.GetStatus();
      }
      return std::optional<Relation>{};
    }
    fusion->fired = true;
    return std::optional<Relation>(res_or.MoveValue());
  }

  // Lean proof:
  // lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/UserRolesAndCommentJoins.lean
  // (SparseOuterCorrection_sound) For a LEFT JOIN whose right side contributes
  // no aggregate payloads, every probe row contributes max(1, mult(key)) times.
  // When no right key has multiplicity > 1, every probe row has weight 1 with
  // zero hash lookups.
  bool left_outer_unit_weight = false;
  if (join_type == JoinType::kLeft && n_build_aggs == 0) {
    left_outer_unit_weight = true;
    for (const uint64_t cnt : collapsed_cnt) {
      if (cnt > 1) {
        left_outer_unit_weight = false;
        break;
      }
    }
  }

  // Pre-resolve shared dictionary codes -> build slot IDs once in parallel for
  // string-key joins over dictionary-encoded probe columns.
  const LSTableColumnDictionary* probe_shared_dict = nullptr;
  std::vector<uint32_t> probe_dict_to_sid;
  std::shared_ptr<QueryMemoryCharge> probe_dict_sid_charge;
  if (!is_int_join_key && !left_outer_unit_weight &&
      probe_rel.HasColumnarOnly() && !probe_rel.columnar->chunks.empty() &&
      probe_rel.TotalRows() >= 32768) {
    const LSTableColumnDictionary* candidate = nullptr;
    bool all_same_dict = true;
    for (const ColumnarChunk& ch : probe_rel.columnar->chunks) {
      if (ch.rows == 0) {
        continue;
      }
      const ColumnarColumn& cc = ch.columns[probe_key_col];
      if (cc.encoding != ColumnarColumn::Encoding::kDictionary ||
          cc.dict == nullptr || cc.type != ValueType::kVarChar) {
        all_same_dict = false;
        break;
      }
      if (candidate == nullptr) {
        candidate = cc.dict;
      } else if (candidate != cc.dict) {
        all_same_dict = false;
        break;
      }
    }
    if (all_same_dict && candidate != nullptr) {
      const size_t dict_n = candidate->StringEntryCount();
      if (dict_n > 0 && dict_n * 2 <= probe_rel.TotalRows()) {
        probe_dict_sid_charge =
            TryReserveQueryMemory(dict_n * sizeof(uint32_t));
        if (probe_dict_sid_charge) {
          probe_shared_dict = candidate;
          probe_dict_to_sid.assign(dict_n, kAbsentSlot);
          const size_t dworkers =
              ParallelWorkerCount(std::max<size_t>(1, dict_n / 4096));
          RETURN_IF_FAIL(RunParallelTasks(dworkers, [&](size_t w) {
            const size_t begin = (dict_n * w) / dworkers;
            const size_t end = (dict_n * (w + 1)) / dworkers;
            for (size_t code = begin; code < end; ++code) {
              const std::string_view sv = candidate->StringEntryAt(code);
              if (!page_url_slots.empty()) {
                uint32_t pid = 0;
                if (TryParseCanonicalPageUrl(sv, &pid, max_page_url_id)) {
                  if (pid < page_url_slots.size() &&
                      page_url_slots[pid] != kAbsentSlot) {
                    probe_dict_to_sid[code] = page_url_slots[pid];
                  }
                  continue;
                }
              }
              if (use_pack7_str) {
                if (auto p7 = PackShortString7(sv)) {
                  auto it = pack7_key_to_slot.find(*p7);
                  if (it != pack7_key_to_slot.end()) {
                    probe_dict_to_sid[code] = it->second;
                  }
                }
                continue;
              }
              auto it = str_key_to_slot.find(sv);
              if (it != str_key_to_slot.end()) {
                probe_dict_to_sid[code] = it->second;
              }
            }
          }));
        }
      }
    }
  }
  const bool use_probe_dict_sid = (probe_shared_dict != nullptr);

  auto lookup_build_slot = [&](const ColumnarChunk* chunk, const Row* probe_row,
                               size_t r_idx, Value* probe_key_tmp,
                               std::string_view* matched_str_out,
                               int64_t* matched_int_out, uint64_t* out_weight,
                               uint32_t* out_sid, bool* out_invalid) -> bool {
    if (left_outer_unit_weight) {
      return false;
    }
    if (is_int_join_key) {
      int64_t kv = 0;
      bool inv = false;
      if (!ReadIntKeyFromEntry(chunk, probe_row, r_idx, probe_key_col, key_type,
                               &kv, &inv)) {
        if (inv) {
          *out_invalid = true;
        }
        return false;
      }
      *matched_int_out = kv;
      if (use_dense_int) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_min);
        if (off >= dense_slots.size() || dense_slots[off] == kAbsentSlot) {
          return false;
        }
        *out_sid = dense_slots[off];
        *out_weight = collapsed_cnt[*out_sid];
        return true;
      }
      if (const uint32_t* found = int_key_to_slot.Find(kv)) {
        *out_sid = *found;
        *out_weight = collapsed_cnt[*out_sid];
        return true;
      }
      return false;
    }
    if (use_probe_dict_sid && chunk != nullptr) {
      const uint32_t code =
          chunk->columns[probe_key_col].CheckedDictCodeAt(r_idx);
      if (code == ColumnarColumn::kNullDictCode ||
          code >= probe_dict_to_sid.size()) {
        return false;
      }
      const uint32_t sid = probe_dict_to_sid[code];
      if (sid == kAbsentSlot) {
        return false;
      }
      *out_sid = sid;
      *out_weight = collapsed_cnt[sid];
      *matched_str_out = probe_shared_dict->StringEntryAt(code);
      return true;
    }
    std::string_view sv;
    bool inv = false;
    if (!ReadStringKeyFromEntry(chunk, probe_row, r_idx, probe_key_col, &sv,
                                probe_key_tmp, &inv)) {
      if (inv) {
        *out_invalid = true;
      }
      return false;
    }
    *matched_str_out = sv;
    if (!page_url_slots.empty()) {
      uint32_t page_id = 0;
      if (TryParseCanonicalPageUrl(sv, &page_id, max_page_url_id)) {
        if (page_id >= page_url_slots.size() ||
            page_url_slots[page_id] == kAbsentSlot) {
          return false;
        }
        *out_sid = page_url_slots[page_id];
        *out_weight = collapsed_cnt[*out_sid];
        return true;
      }
    }
    if (use_pack7_str) {
      auto p7 = PackShortString7(sv);
      if (!p7.has_value()) {
        return false;
      }
      auto it = pack7_key_to_slot.find(*p7);
      if (it == pack7_key_to_slot.end()) {
        return false;
      }
      *out_sid = it->second;
      *out_weight = collapsed_cnt[*out_sid];
      return true;
    }
    auto it = str_key_to_slot.find(sv);
    if (it == str_key_to_slot.end()) {
      return false;
    }
    *out_sid = it->second;
    *out_weight = collapsed_cnt[*out_sid];
    return true;
  };

  // Phase B: Parallel Probe & Group Accumulation.
  const size_t total_probe = probe_rel.TotalRows();
  const size_t workers =
      ParallelWorkerCount(std::max<size_t>(1, total_probe / 16384));
  const size_t n_aggs = agg_kinds.size();
  const size_t n_gkeys = fusion->group_keys.size();

  const bool single_int_group_key =
      n_gkeys == 1 && direct_group_probe_cols[0].has_value() &&
      !probe_rel.schema.GetColumn(*direct_group_probe_cols[0]).IsUnsigned() &&
      (probe_rel.schema.GetColumn(*direct_group_probe_cols[0]).Type() ==
           ValueType::kInt64 ||
       probe_rel.schema.GetColumn(*direct_group_probe_cols[0]).Type() ==
           ValueType::kDate);
  const bool single_pack7_group_key =
      n_gkeys == 1 && direct_group_probe_cols[0].has_value() &&
      probe_rel.schema.GetColumn(*direct_group_probe_cols[0]).Type() ==
          ValueType::kVarChar;

  constexpr int64_t kDirectGroupKeyLimit = 16384;
  const slot_t single_gk_col = (single_int_group_key || single_pack7_group_key)
                                   ? *direct_group_probe_cols[0]
                                   : 0;
  const ValueType single_gk_type =
      single_int_group_key ? probe_rel.schema.GetColumn(single_gk_col).Type()
                           : ValueType::kNull;
  bool has_non_direct_probe_agg = false;
  for (const slot_t ai : probe_agg_indices) {
    if (!fusion->count_star[ai] && !agg_direct_col[ai]) {
      has_non_direct_probe_agg = true;
      break;
    }
  }

  struct WorkerLocal {
    bool has_scalar{false};
    std::vector<AggSlotState> scalar_aggs;
    std::vector<uint32_t> direct_gid;
    FlatIntKeyMap<uint32_t> int_map;
    FlatIntKeyMap<uint32_t> pack7_map;
    TransparentStringSlotMap str_map;
    uint32_t null_group_idx{kAbsentSlot};
    std::vector<std::vector<Value>> group_keys;
    std::vector<AggSlotState> flat_group_aggs;
    std::vector<Value> null_or_scalar_key;
    uint64_t matched_comparisons{0};
    QueryMemoryCharge charge;
    size_t charged_groups{0};
    bool invalid{false};
    Status error{Status::kSuccess};
  };
  const size_t per_worker_group_bytes =
      96 + (n_gkeys * sizeof(Value)) + (n_aggs * sizeof(AggSlotState));
  std::vector<WorkerLocal> locals(workers);
  for (WorkerLocal& wl : locals) {
    if (n_gkeys == 0) {
      wl.scalar_aggs.resize(n_aggs);
    } else if (single_int_group_key) {
      const size_t direct_bytes =
          static_cast<size_t>(kDirectGroupKeyLimit) * sizeof(uint32_t);
      if (!wl.charge.TryAdd(direct_bytes)) {
        return std::optional<Relation>{};
      }
      wl.direct_gid.assign(static_cast<size_t>(kDirectGroupKeyLimit),
                           kAbsentSlot);
    }
  }

  auto charge_worker_groups = [&](WorkerLocal& wl) -> bool {
    if (wl.group_keys.size() <= wl.charged_groups) {
      return true;
    }
    const size_t new_groups = wl.group_keys.size() - wl.charged_groups;
    const size_t batch = std::max<size_t>(new_groups, 64);
    size_t batch_bytes = 0;
    if (__builtin_mul_overflow(batch, per_worker_group_bytes, &batch_bytes) ||
        !wl.charge.TryAdd(batch_bytes)) {
      wl.invalid = true;
      return false;
    }
    wl.charged_groups += batch;
    return true;
  };

  bool fast_phase_b_done = false;
  const bool can_fast_int_phase_b =
      probe_rel.HasColumnarOnly() && is_int_join_key && use_dense_int &&
      single_int_group_key && join_type == JoinType::kInner &&
      !has_non_direct_probe_agg && n_gkeys == 1 &&
      std::ranges::all_of(
          probe_agg_indices,
          [&](slot_t ai) {
            if (fusion->count_star[ai]) {
              return true;
            }
            return agg_direct_col[ai] && agg_kinds[ai] == SimpleAggKind::kSum &&
                   !probe_rel.schema.GetColumn(agg_local_col[ai])
                        .IsUnsigned() &&
                   probe_rel.schema.GetColumn(agg_local_col[ai]).Type() ==
                       ValueType::kInt64;
          }) &&
      std::ranges::all_of(build_agg_indices, [&](slot_t ai) {
        return agg_kinds[ai] == SimpleAggKind::kSum;
      });
  if (can_fast_int_phase_b) {
    const auto& chunks = probe_rel.columnar->chunks;
    const size_t nchunks = chunks.size();
    const size_t cw = std::min(workers, std::max<size_t>(1, nchunks));
    const size_t dense_span = dense_slots.size();
    std::atomic<bool> fast_b_fallback{false};
    RETURN_IF_FAIL(RunParallelTasks(cw, [&](size_t w) {
      WorkerLocal& wl = locals[w];
      const size_t cb = (nchunks * w) / cw;
      const size_t ce = (nchunks * (w + 1)) / cw;
      std::vector<int64_t> k_buf;
      std::vector<uint8_t> k_nulls;
      std::vector<int64_t> g_buf;
      std::vector<uint8_t> g_nulls;
      std::vector<std::vector<int64_t>> a_bufs(probe_agg_indices.size());
      std::vector<std::vector<uint8_t>> a_nulls(probe_agg_indices.size());
      std::vector<DecodedIntColumnView> a_views(probe_agg_indices.size());
      const uint32_t* dslots = dense_slots.data();
      const uint64_t* ccnt = collapsed_cnt.data();
      const AggSlotState* caggs = collapsed_aggs.data();
      for (size_t ci = cb;
           ci < ce && !fast_b_fallback.load(std::memory_order_relaxed); ++ci) {
        const ColumnarChunk& ch = chunks[ci];
        if (ch.rows == 0) {
          continue;
        }
        const DecodedIntColumnView kv = DecodeIntColumnChunk(
            ch.columns[probe_key_col], ch.rows, key_type, &k_buf, &k_nulls);
        const DecodedIntColumnView gv =
            DecodeIntColumnChunk(ch.columns[single_gk_col], ch.rows,
                                 single_gk_type, &g_buf, &g_nulls);
        if (!kv.ok || !gv.ok) {
          fast_b_fallback.store(true, std::memory_order_relaxed);
          return;
        }
        if (kv.all_null) {
          continue;
        }
        for (size_t pa = 0; pa < probe_agg_indices.size(); ++pa) {
          const slot_t ai = probe_agg_indices[pa];
          if (fusion->count_star[ai]) {
            continue;
          }
          a_views[pa] = DecodeIntColumnChunk(ch.columns[agg_local_col[ai]],
                                             ch.rows, ValueType::kInt64,
                                             &a_bufs[pa], &a_nulls[pa]);
          if (!a_views[pa].ok) {
            fast_b_fallback.store(true, std::memory_order_relaxed);
            return;
          }
        }
        for (size_t ri = 0; ri < ch.rows; ++ri) {
          if (kv.nulls != nullptr && kv.nulls[ri] != 0) {
            continue;
          }
          const int64_t k = kv.is_const ? kv.const_val : kv.values[ri];
          const uint64_t off =
              static_cast<uint64_t>(k) - static_cast<uint64_t>(dense_min);
          if (off >= dense_span) {
            continue;
          }
          const uint32_t sid = dslots[off];
          if (sid == kAbsentSlot) {
            continue;
          }
          const uint64_t weight = ccnt[sid];
          wl.matched_comparisons += weight;
          AggSlotState* dst_aggs = nullptr;
          if (gv.all_null || (gv.nulls != nullptr && gv.nulls[ri] != 0)) {
            if (wl.null_group_idx == kAbsentSlot) {
              wl.null_group_idx = static_cast<uint32_t>(wl.group_keys.size());
              wl.group_keys.push_back({Value()});
              wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
            }
            dst_aggs = wl.flat_group_aggs.data() +
                       (static_cast<size_t>(wl.null_group_idx) * n_aggs);
          } else {
            const int64_t iv = gv.is_const ? gv.const_val : gv.values[ri];
            uint32_t gid = kAbsentSlot;
            if (iv >= 0 && iv < kDirectGroupKeyLimit) {
              gid = wl.direct_gid[static_cast<size_t>(iv)];
              if (gid == kAbsentSlot) {
                gid = static_cast<uint32_t>(wl.group_keys.size());
                wl.direct_gid[static_cast<size_t>(iv)] = gid;
                wl.group_keys.push_back({single_gk_type == ValueType::kDate
                                             ? Value::DateFromDays(iv)
                                             : Value(iv)});
                wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
              }
            } else if (const uint32_t* found = wl.int_map.Find(iv)) {
              gid = *found;
            } else {
              gid = static_cast<uint32_t>(wl.group_keys.size());
              *wl.int_map.TryEmplace(iv) = gid;
              wl.group_keys.push_back({single_gk_type == ValueType::kDate
                                           ? Value::DateFromDays(iv)
                                           : Value(iv)});
              wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
            }
            dst_aggs =
                wl.flat_group_aggs.data() + (static_cast<size_t>(gid) * n_aggs);
          }
          if (!charge_worker_groups(wl)) {
            fast_b_fallback.store(true, std::memory_order_relaxed);
            return;
          }
          for (size_t pa = 0; pa < probe_agg_indices.size(); ++pa) {
            const slot_t ai = probe_agg_indices[pa];
            AggSlotState& dst = dst_aggs[ai];
            if (fusion->count_star[ai]) {
              dst.count += weight;
              continue;
            }
            const auto& av = a_views[pa];
            if (av.all_null || (av.nulls != nullptr && av.nulls[ri] != 0)) {
              continue;
            }
            const int64_t v = av.is_const ? av.const_val : av.values[ri];
            dst.numeric_mode = 1;
            dst.count += weight;
            const platform::Int128 delta =
                static_cast<platform::Int128>(v) *
                static_cast<platform::Int128>(weight);
            dst.sum_i128 += delta;
            if (v >= 0) {
              dst.pos_i128 += delta;
            } else {
              dst.neg_i128 += delta;
            }
          }
          if (n_build_aggs > 0) {
            const size_t base = static_cast<size_t>(sid) * n_build_aggs;
            for (size_t ba = 0; ba < n_build_aggs; ++ba) {
              const AggSlotState& src = caggs[base + ba];
              if (src.count == 0) {
                continue;
              }
              if (src.numeric_mode != 1) {
                fast_b_fallback.store(true, std::memory_order_relaxed);
                return;
              }
              AggSlotState& dst = dst_aggs[build_agg_indices[ba]];
              dst.numeric_mode = 1;
              dst.count += src.count;
              dst.sum_i128 += src.sum_i128;
              dst.pos_i128 += src.pos_i128;
              dst.neg_i128 += src.neg_i128;
            }
          }
        }
      }
    }));
    if (!fast_b_fallback.load(std::memory_order_relaxed)) {
      fast_phase_b_done = true;
    } else {
      for (const WorkerLocal& wl : locals) {
        if (wl.invalid) {
          return std::optional<Relation>{};
        }
      }
      for (WorkerLocal& wl : locals) {
        wl.group_keys.clear();
        wl.flat_group_aggs.clear();
        wl.int_map = FlatIntKeyMap<uint32_t>();
        wl.null_group_idx = kAbsentSlot;
        wl.matched_comparisons = 0;
        std::fill(wl.direct_gid.begin(), wl.direct_gid.end(), kAbsentSlot);
      }
    }
  }

  // P4: Fused Collapsed Probe-Side Weight + Low-Cardinality Direct-Array
  // GROUP BY LLVM-JIT fast path (supports both single shared dictionary and
  // per-chunk multi-dictionary Insert/Compact VarChar join keys).
  if (!fast_phase_b_done &&
      !::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_COLLAPSED_PROBE_JIT") &&
      probe_rel.HasColumnarOnly() && !probe_rel.columnar->chunks.empty() &&
      !is_int_join_key && join_type == JoinType::kInner &&
      !left_outer_unit_weight && n_build_aggs == 0 && n_gkeys == 1 &&
      direct_group_probe_cols[0].has_value() && !has_non_direct_probe_agg) {
    using Spec = PaxCompressedJit::CollapsedProbeAggSpec;
    using Args = PaxCompressedJit::CollapsedProbeAggArgs;
    using Slot = PaxCompressedJit::CollapsedProbeAggSlot;
    using CodeEnc = Spec::CodeEncoding;
    using ValEnc = Spec::ValEncoding;

    constexpr size_t kMaxDirectGroupDict = 4096;
    const slot_t gk_col = *direct_group_probe_cols[0];
    const Column& gk_schema_col = probe_rel.schema.GetColumn(gk_col);
    const ValueType gk_type = gk_schema_col.Type();
    bool eligible =
        (gk_type == ValueType::kVarChar) ||
        (gk_type == ValueType::kInt64 && !gk_schema_col.IsUnsigned());

    std::vector<slot_t> count_star_ais;
    std::vector<slot_t> sum_ais;
    std::vector<slot_t> count_val_ais;
    std::optional<slot_t> val_col;
    if (eligible) {
      for (const slot_t ai : probe_agg_indices) {
        if (fusion->count_star[ai]) {
          count_star_ais.push_back(ai);
          continue;
        }
        if (!agg_direct_col[ai] || (agg_kinds[ai] != SimpleAggKind::kSum &&
                                    agg_kinds[ai] != SimpleAggKind::kCount)) {
          eligible = false;
          break;
        }
        const slot_t vc = agg_local_col[ai];
        const Column& vc_schema = probe_rel.schema.GetColumn(vc);
        if (vc_schema.Type() != ValueType::kInt64 || vc_schema.IsUnsigned()) {
          eligible = false;
          break;
        }
        if (!val_col.has_value()) {
          val_col = vc;
        } else if (*val_col != vc) {
          eligible = false;
          break;
        }
        if (agg_kinds[ai] == SimpleAggKind::kSum) {
          sum_ais.push_back(ai);
        } else {
          count_val_ais.push_back(ai);
        }
      }
    }

    const auto& chunks = probe_rel.columnar->chunks;
    std::vector<const LSTableColumnDictionary*> unique_join_dicts;
    std::unordered_map<const LSTableColumnDictionary*, size_t> join_dict_idx;
    std::vector<const LSTableColumnDictionary*> unique_gk_dicts;
    std::unordered_map<const LSTableColumnDictionary*, size_t> gk_dict_idx;
    size_t total_unique_join_entries = 0;
    bool has_any_non_empty_chunk = false;

    if (eligible) {
      for (const ColumnarChunk& ch : chunks) {
        if (ch.rows == 0) {
          continue;
        }
        has_any_non_empty_chunk = true;
        const ColumnarColumn& jc = ch.columns[probe_key_col];
        if (jc.type != ValueType::kVarChar) {
          eligible = false;
          break;
        }
        if (jc.encoding == ColumnarColumn::Encoding::kDictionary) {
          if (jc.dict == nullptr) {
            eligible = false;
            break;
          }
          const bool j_u8 =
              (jc.borrowed_dict_u8 != nullptr && jc.borrowed_count >= ch.rows);
          const bool j_u32 = (!j_u8 && jc.dict_codes.size() >= ch.rows);
          if (!j_u8 && !j_u32) {
            eligible = false;
            break;
          }
          if (join_dict_idx.emplace(jc.dict, unique_join_dicts.size()).second) {
            unique_join_dicts.push_back(jc.dict);
            total_unique_join_entries += jc.dict->StringEntryCount();
          }
        } else if (jc.encoding == ColumnarColumn::Encoding::kFlat) {
          if (!jc.is_uniform || jc.strings.size() < ch.rows ||
              (jc.has_null && jc.nulls.size() < ch.rows)) {
            eligible = false;
            break;
          }
        } else {
          eligible = false;
          break;
        }

        const ColumnarColumn& gc = ch.columns[gk_col];
        if (gc.encoding != ColumnarColumn::Encoding::kDictionary ||
            gc.dict == nullptr || gc.type != gk_type) {
          eligible = false;
          break;
        }
        const bool g_u8 =
            (gc.borrowed_dict_u8 != nullptr && gc.borrowed_count >= ch.rows);
        const bool g_u32 = (!g_u8 && gc.dict_codes.size() >= ch.rows);
        if (!g_u8 && !g_u32) {
          eligible = false;
          break;
        }
        const size_t gn = (gk_type == ValueType::kVarChar)
                              ? gc.dict->StringEntryCount()
                              : gc.dict->IntEntryCount();
        if (gn > kMaxDirectGroupDict) {
          eligible = false;
          break;
        }
        if (gk_dict_idx.emplace(gc.dict, unique_gk_dicts.size()).second) {
          unique_gk_dicts.push_back(gc.dict);
        }

        if (val_col.has_value()) {
          const ColumnarColumn& vc = ch.columns[*val_col];
          if (vc.type != ValueType::kInt64 || vc.is_unsigned) {
            eligible = false;
            break;
          }
          switch (vc.encoding) {
            case ColumnarColumn::Encoding::kFlat:
              if (!vc.is_uniform || vc.ints.size() < ch.rows ||
                  (vc.has_null && vc.nulls.size() < ch.rows)) {
                eligible = false;
              }
              break;
            case ColumnarColumn::Encoding::kFrameOfReference:
              if ((vc.for_width != 0 && vc.for_width != 1 &&
                   vc.for_width != 2 && vc.for_width != 4 &&
                   vc.for_width != 8) ||
                  (vc.for_width != 0 && vc.for_bytes == nullptr) ||
                  (vc.has_null && vc.borrowed_nulls == nullptr)) {
                eligible = false;
              }
              break;
            case ColumnarColumn::Encoding::kDictionary: {
              if (vc.dict == nullptr) {
                eligible = false;
                break;
              }
              const bool v_u8 = (vc.borrowed_dict_u8 != nullptr &&
                                 vc.borrowed_count >= ch.rows);
              const bool v_u32 = (!v_u8 && vc.dict_codes.size() >= ch.rows);
              if (!v_u8 && !v_u32) {
                eligible = false;
              }
              break;
            }
            case ColumnarColumn::Encoding::kConstant:
              break;
            default:
              eligible = false;
              break;
          }
          if (!eligible) {
            break;
          }
        }
      }
    }

    if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
      const ColumnarChunk& ch0 = chunks[0];
      (void)std::fprintf(
          stderr,
          "[fusion] p4_collapsed: eligible=%d chunks=%zu jdicts=%zu gdicts=%zu "
          "jentries=%zu total_probe=%zu ch0(j_enc=%d j_dict=%d g_enc=%d "
          "g_dict=%d v_enc=%d)\n",
          eligible ? 1 : 0, chunks.size(), unique_join_dicts.size(),
          unique_gk_dicts.size(), total_unique_join_entries, total_probe,
          static_cast<int>(ch0.columns[probe_key_col].encoding),
          ch0.columns[probe_key_col].dict != nullptr ? 1 : 0,
          static_cast<int>(ch0.columns[gk_col].encoding),
          ch0.columns[gk_col].dict != nullptr ? 1 : 0,
          val_col.has_value() ? static_cast<int>(ch0.columns[*val_col].encoding)
                              : -1);
    }

    if (eligible && has_any_non_empty_chunk && !unique_gk_dicts.empty() &&
        total_unique_join_entries <= total_probe + 4096) {
      // Unify group-key dictionaries (zero-remap fast path when single dict).
      const bool need_group_remap = (unique_gk_dicts.size() > 1);
      std::vector<Value> global_gk_values;
      std::vector<std::vector<uint32_t>> gk_remaps;
      if (!need_group_remap) {
        const LSTableColumnDictionary* d = unique_gk_dicts[0];
        if (gk_type == ValueType::kVarChar) {
          const size_t n = d->StringEntryCount();
          global_gk_values.reserve(n);
          for (size_t i = 0; i < n; ++i) {
            global_gk_values.emplace_back(std::string(d->StringEntryAt(i)));
          }
        } else {
          const auto ints = d->IntEntries();
          global_gk_values.reserve(ints.size());
          for (int64_t v : ints) {
            global_gk_values.emplace_back(v);
          }
        }
      } else {
        gk_remaps.resize(unique_gk_dicts.size());
        if (gk_type == ValueType::kVarChar) {
          TransparentStringSlotMap unify_str;
          for (size_t di = 0; di < unique_gk_dicts.size(); ++di) {
            const LSTableColumnDictionary* d = unique_gk_dicts[di];
            const size_t n = d->StringEntryCount();
            gk_remaps[di].resize(n);
            for (size_t c = 0; c < n; ++c) {
              const std::string_view sv = d->StringEntryAt(c);
              auto it = unify_str.find(sv);
              if (it != unify_str.end()) {
                gk_remaps[di][c] = it->second;
              } else {
                const auto gid = static_cast<uint32_t>(global_gk_values.size());
                if (gid >= kMaxDirectGroupDict) {
                  eligible = false;
                  break;
                }
                global_gk_values.emplace_back(std::string(sv));
                unify_str.emplace(std::string(sv), gid);
                gk_remaps[di][c] = gid;
              }
            }
            if (!eligible) {
              break;
            }
          }
        } else {
          FlatIntKeyMap<uint32_t> unify_int;
          for (size_t di = 0; di < unique_gk_dicts.size(); ++di) {
            const auto ints = unique_gk_dicts[di]->IntEntries();
            gk_remaps[di].resize(ints.size());
            for (size_t c = 0; c < ints.size(); ++c) {
              const int64_t v = ints[c];
              if (const uint32_t* found = unify_int.Find(v)) {
                gk_remaps[di][c] = *found;
              } else {
                const auto gid = static_cast<uint32_t>(global_gk_values.size());
                if (gid >= kMaxDirectGroupDict) {
                  eligible = false;
                  break;
                }
                global_gk_values.emplace_back(v);
                *unify_int.TryEmplace(v) = gid;
                gk_remaps[di][c] = gid;
              }
            }
            if (!eligible) {
              break;
            }
          }
        }
      }

      const auto null_gid = static_cast<uint32_t>(global_gk_values.size());
      const size_t total_slots = static_cast<size_t>(null_gid) + 1;
      std::shared_ptr<QueryMemoryCharge> weights_charge;
      bool weights_budget_ok = eligible;
      if (eligible && total_unique_join_entries > 0) {
        weights_charge =
            TryReserveQueryMemory(total_unique_join_entries * sizeof(uint64_t));
        weights_budget_ok = static_cast<bool>(weights_charge);
      }
      if (eligible && weights_budget_ok) {
        // Pre-fuse `dict_weights[join_code] = collapsed_cnt[build_slot]` for
        // every unique join dictionary in parallel.
        std::vector<std::vector<uint64_t>> join_dict_weights(
            unique_join_dicts.size());
        for (size_t di = 0; di < unique_join_dicts.size(); ++di) {
          const LSTableColumnDictionary* d = unique_join_dicts[di];
          const size_t dict_n = d->StringEntryCount();
          join_dict_weights[di].assign(dict_n, 0);
          uint64_t* wdst = join_dict_weights[di].data();
          const size_t dworkers =
              ParallelWorkerCount(std::max<size_t>(1, dict_n / 4096));
          if (d == probe_shared_dict && probe_dict_to_sid.size() == dict_n) {
            const uint32_t* sids = probe_dict_to_sid.data();
            const uint64_t* ccnt = collapsed_cnt.data();
            RETURN_IF_FAIL(RunParallelTasks(dworkers, [&](size_t w) {
              const size_t begin = (dict_n * w) / dworkers;
              const size_t end = (dict_n * (w + 1)) / dworkers;
              for (size_t code = begin; code < end; ++code) {
                const uint32_t sid = sids[code];
                if (sid != kAbsentSlot) {
                  wdst[code] = ccnt[sid];
                }
              }
            }));
          } else {
            const uint64_t* ccnt = collapsed_cnt.data();
            RETURN_IF_FAIL(RunParallelTasks(dworkers, [&](size_t w) {
              const size_t begin = (dict_n * w) / dworkers;
              const size_t end = (dict_n * (w + 1)) / dworkers;
              for (size_t code = begin; code < end; ++code) {
                const std::string_view sv = d->StringEntryAt(code);
                if (!page_url_slots.empty()) {
                  uint32_t pid = 0;
                  if (TryParseCanonicalPageUrl(sv, &pid, max_page_url_id)) {
                    if (pid < page_url_slots.size() &&
                        page_url_slots[pid] != kAbsentSlot) {
                      wdst[code] = ccnt[page_url_slots[pid]];
                    }
                    continue;
                  }
                }
                if (use_pack7_str) {
                  if (auto p7 = PackShortString7(sv)) {
                    auto it = pack7_key_to_slot.find(*p7);
                    if (it != pack7_key_to_slot.end()) {
                      wdst[code] = ccnt[it->second];
                    }
                  }
                  continue;
                }
                auto it = str_key_to_slot.find(sv);
                if (it != str_key_to_slot.end()) {
                  wdst[code] = ccnt[it->second];
                }
              }
            }));
          }
        }

        const size_t nchunks = chunks.size();
        const size_t cw = std::min(workers, std::max<size_t>(1, nchunks));
        const bool want_sum = !sum_ais.empty();
        const bool want_val_agg = want_sum || !count_val_ais.empty();

        // Check whether any chunk's value column can contain NULLs, and prove
        // whether 64-bit SUM accumulation is guaranteed overflow-free across
        // the entire query (`sum(|v * w|) <= INT64_MAX`).
        bool any_val_has_null = false;
        bool use_slots64 = !want_sum;
        uint64_t sum_abs_lim = 0;
        if (want_val_agg && val_col.has_value()) {
          for (const ColumnarChunk& ch : chunks) {
            if (ch.rows == 0) {
              continue;
            }
            const ColumnarColumn& vc = ch.columns[*val_col];
            if (vc.has_null ||
                (vc.encoding == ColumnarColumn::Encoding::kConstant &&
                 vc.const_is_null)) {
              any_val_has_null = true;
              break;
            }
          }
        }
        if (want_sum && val_col.has_value()) {
          uint64_t max_weight = 0;
          for (const uint64_t w : collapsed_cnt) {
            max_weight = std::max(w, max_weight);
          }
          __extension__ using U128 = unsigned __int128;
          const U128 denom =
              static_cast<U128>(max_weight) * static_cast<U128>(total_probe);
          if (max_weight == 0) {
            use_slots64 = true;
          } else if (denom > 0 && denom <= static_cast<U128>(INT64_MAX)) {
            const auto safe_abs =
                static_cast<uint64_t>(static_cast<U128>(INT64_MAX) / denom);
            const uint64_t max_safe_cap = static_cast<uint64_t>(INT64_MAX) / 2U;
            sum_abs_lim = std::min(safe_abs, max_safe_cap);
            auto abs_fits = [lim = sum_abs_lim](int64_t v) noexcept -> bool {
              if (v == INT64_MIN) {
                return false;
              }
              const auto av = static_cast<uint64_t>(v < 0 ? -v : v);
              return av <= lim;
            };
            bool all_safe = true;
            for (const ColumnarChunk& ch : chunks) {
              if (ch.rows == 0) {
                continue;
              }
              const ColumnarColumn& vc = ch.columns[*val_col];
              switch (vc.encoding) {
                case ColumnarColumn::Encoding::kConstant:
                  if (!vc.const_is_null && !abs_fits(vc.const_int)) {
                    all_safe = false;
                  }
                  break;
                case ColumnarColumn::Encoding::kFrameOfReference: {
                  if (vc.for_width == 8) {
                    // Checked in-loop by JIT via `sum_check_bound` (zero extra
                    // pass).
                    break;
                  }
                  const uint64_t span = (vc.for_width == 0)   ? 0ULL
                                        : (vc.for_width == 1) ? 255ULL
                                        : (vc.for_width == 2) ? 65535ULL
                                                              : 4294967295ULL;
                  __extension__ using I128 = __int128;
                  const I128 lo = static_cast<I128>(vc.for_base);
                  const I128 hi = lo + static_cast<I128>(span);
                  const I128 lim128 = static_cast<I128>(sum_abs_lim);
                  if (lo < -lim128 || hi > lim128) {
                    all_safe = false;
                  }
                  break;
                }
                case ColumnarColumn::Encoding::kDictionary: {
                  for (const int64_t v : vc.dict->IntEntries()) {
                    if (!abs_fits(v)) {
                      all_safe = false;
                      break;
                    }
                  }
                  break;
                }
                case ColumnarColumn::Encoding::kFlat:
                  // Checked in-loop by JIT via `sum_check_bound` (zero extra
                  // pass).
                  break;
                default:
                  all_safe = false;
                  break;
              }
              if (!all_safe) {
                break;
              }
            }
            use_slots64 = all_safe;
          }
        }

        using Slot64 = PaxCompressedJit::CollapsedProbeAggSlot64;
        const bool need_track_agg_count = want_val_agg && any_val_has_null;
        std::atomic<bool> jit_b_fallback{false};

        RETURN_IF_FAIL(RunParallelTasks(cw, [&](size_t w) {
          WorkerLocal& wl = locals[w];
          std::vector<Slot> local_slots;
          std::vector<Slot64> local_slots64;
          if (use_slots64) {
            local_slots64.resize(total_slots);
          } else {
            local_slots.resize(total_slots);
          }
          std::vector<uint32_t> flat_sids;
          const size_t cb = (nchunks * w) / cw;
          const size_t ce = (nchunks * (w + 1)) / cw;
          for (size_t ci = cb;
               ci < ce && !jit_b_fallback.load(std::memory_order_relaxed);
               ++ci) {
            const ColumnarChunk& ch = chunks[ci];
            if (ch.rows == 0) {
              continue;
            }
            const ColumnarColumn& jc = ch.columns[probe_key_col];
            const ColumnarColumn& gc = ch.columns[gk_col];
            const size_t gdi = gk_dict_idx.at(gc.dict);

            Spec spec;
            Args args;
            args.row_count = ch.rows;
            if (use_slots64) {
              args.slots64 = local_slots64.data();
            } else {
              args.slots = local_slots.data();
            }

            // Join key column (dictionary or flat VarChar -> L1 sid buffer).
            if (jc.encoding == ColumnarColumn::Encoding::kDictionary) {
              const size_t jdi = join_dict_idx.at(jc.dict);
              if (jc.borrowed_dict_u8 != nullptr &&
                  jc.borrowed_count >= ch.rows) {
                spec.join_code_enc = CodeEnc::kU8Borrowed;
                spec.join_has_null = jc.has_null;
                spec.join_has_null_bitmap =
                    (jc.has_null && jc.borrowed_nulls != nullptr);
                args.join_codes = jc.borrowed_dict_u8;
                args.join_nulls = jc.borrowed_nulls;
              } else {
                spec.join_code_enc = CodeEnc::kU32Vec;
                spec.join_has_null = jc.has_null;
                spec.join_has_null_bitmap = false;
                args.join_codes = jc.dict_codes.data();
              }
              spec.assume_join_codes_in_bounds = !jc.has_null;
              args.dict_weights = join_dict_weights[jdi].data();
              args.join_dict_n =
                  static_cast<uint32_t>(join_dict_weights[jdi].size());
            } else {
              flat_sids.resize(ch.rows);
              uint32_t* sdst = flat_sids.data();
              const std::string_view* strs = jc.strings.data();
              const uint8_t* jnulls = jc.has_null ? jc.nulls.data() : nullptr;
              const bool has_page_url = !page_url_slots.empty();
              const uint32_t* page_slots = page_url_slots.data();
              const size_t page_slots_n = page_url_slots.size();
              for (size_t ri = 0; ri < ch.rows; ++ri) {
                if (jnulls != nullptr && jnulls[ri] != 0) {
                  sdst[ri] = ColumnarColumn::kNullDictCode;
                  continue;
                }
                const std::string_view sv = strs[ri];
                uint32_t sid = ColumnarColumn::kNullDictCode;
                if (has_page_url) {
                  uint32_t pid = 0;
                  if (TryParseCanonicalPageUrl(sv, &pid, max_page_url_id)) {
                    if (pid < page_slots_n && page_slots[pid] != kAbsentSlot) {
                      sid = page_slots[pid];
                    }
                    sdst[ri] = sid;
                    continue;
                  }
                }
                if (use_pack7_str) {
                  if (auto p7 = PackShortString7(sv)) {
                    auto it = pack7_key_to_slot.find(*p7);
                    if (it != pack7_key_to_slot.end()) {
                      sid = it->second;
                    }
                  }
                  sdst[ri] = sid;
                  continue;
                }
                auto it = str_key_to_slot.find(sv);
                if (it != str_key_to_slot.end()) {
                  sid = it->second;
                }
                sdst[ri] = sid;
              }
              spec.join_code_enc = CodeEnc::kU32Vec;
              spec.join_has_null = true;
              spec.join_has_null_bitmap = false;
              spec.assume_join_codes_in_bounds = false;
              args.join_codes = flat_sids.data();
              args.dict_weights = collapsed_cnt.data();
              args.join_dict_n = static_cast<uint32_t>(collapsed_cnt.size());
            }

            // Group key column.
            if (gc.borrowed_dict_u8 != nullptr &&
                gc.borrowed_count >= ch.rows) {
              spec.group_code_enc = CodeEnc::kU8Borrowed;
              spec.group_has_null = gc.has_null;
              spec.group_has_null_bitmap =
                  (gc.has_null && gc.borrowed_nulls != nullptr);
              args.group_codes = gc.borrowed_dict_u8;
              args.group_nulls = gc.borrowed_nulls;
            } else {
              spec.group_code_enc = CodeEnc::kU32Vec;
              spec.group_has_null = gc.has_null;
              spec.group_has_null_bitmap = false;
              args.group_codes = gc.dict_codes.data();
            }
            spec.group_has_remap = need_group_remap;
            spec.assume_group_codes_in_bounds = !gc.has_null;
            args.group_remap =
                need_group_remap ? gk_remaps[gdi].data() : nullptr;
            args.group_dict_n = static_cast<uint32_t>(
                (gk_type == ValueType::kVarChar) ? gc.dict->StringEntryCount()
                                                 : gc.dict->IntEntryCount());
            args.null_gid = null_gid;

            // Always track count_star so we detect active groups & matched
            // rows.
            spec.has_count_star = true;
            spec.has_sum = want_sum;
            spec.track_agg_count = need_track_agg_count;
            spec.sum_needs_i128 = !use_slots64;
            spec.prefetch_dist = (ch.rows >= 32) ? 16U : 0U;
            uint8_t chunk_overflow = 0;

            if (want_val_agg && val_col.has_value()) {
              const ColumnarColumn& vc = ch.columns[*val_col];
              switch (vc.encoding) {
                case ColumnarColumn::Encoding::kFlat:
                  spec.val_enc = ValEnc::kFlatI64;
                  spec.val_has_null = vc.has_null;
                  spec.sum_check_bound = (use_slots64 && want_sum);
                  args.val_data = vc.ints.data();
                  args.val_nulls = vc.has_null ? vc.nulls.data() : nullptr;
                  args.sum_abs_lim = sum_abs_lim;
                  args.out_overflow = &chunk_overflow;
                  break;
                case ColumnarColumn::Encoding::kFrameOfReference:
                  spec.val_enc = ValEnc::kForI64;
                  spec.val_for_width = vc.for_width;
                  spec.val_has_null = vc.has_null;
                  spec.sum_check_bound =
                      (use_slots64 && want_sum && vc.for_width == 8);
                  args.val_data = vc.for_bytes;
                  args.val_nulls = vc.has_null ? vc.borrowed_nulls : nullptr;
                  args.val_for_base_or_const = vc.for_base;
                  args.sum_abs_lim = sum_abs_lim;
                  args.out_overflow = &chunk_overflow;
                  break;
                case ColumnarColumn::Encoding::kDictionary: {
                  const auto vints = vc.dict->IntEntries();
                  if (vc.borrowed_dict_u8 != nullptr &&
                      vc.borrowed_count >= ch.rows) {
                    spec.val_enc = ValEnc::kDictI64U8;
                    spec.val_has_null = vc.has_null;
                    spec.val_has_null_bitmap =
                        (vc.has_null && vc.borrowed_nulls != nullptr);
                    args.val_data = vc.borrowed_dict_u8;
                    args.val_nulls = vc.borrowed_nulls;
                  } else {
                    spec.val_enc = ValEnc::kDictI64U32;
                    spec.val_has_null = vc.has_null;
                    spec.val_has_null_bitmap = false;
                    args.val_data = vc.dict_codes.data();
                  }
                  args.val_dict_ints = vints.data();
                  args.val_dict_n = static_cast<uint32_t>(vints.size());
                  break;
                }
                case ColumnarColumn::Encoding::kConstant:
                  if (vc.const_is_null) {
                    spec.val_enc = ValEnc::kNone;
                    spec.has_sum = false;
                    spec.track_agg_count = false;
                  } else {
                    spec.val_enc = ValEnc::kConstI64;
                    spec.val_has_null = false;
                    args.val_for_base_or_const = vc.const_int;
                  }
                  break;
                default:
                  jit_b_fallback.store(true, std::memory_order_relaxed);
                  return;
              }
            }

            if (!PaxCompressedJit::CollapsedProbeAggChunk(spec, args) ||
                chunk_overflow != 0) {
              jit_b_fallback.store(true, std::memory_order_relaxed);
              return;
            }
          }

          if (jit_b_fallback.load(std::memory_order_relaxed)) {
            return;
          }

          // Materialize non-empty direct slots into WorkerLocal for standard
          // merge + FinishAggSlot + projection emission.
          for (size_t gid = 0; gid < total_slots; ++gid) {
            const uint64_t cs = use_slots64 ? local_slots64[gid].count_star
                                            : local_slots[gid].count_star;
            if (cs == 0) {
              continue;
            }
            const uint64_t ac =
                need_track_agg_count
                    ? (use_slots64 ? local_slots64[gid].agg_count
                                   : local_slots[gid].agg_count)
                    : cs;
            wl.matched_comparisons += cs;
            const size_t local_gi = wl.group_keys.size();
            if (gid == null_gid) {
              wl.group_keys.push_back({Value()});
            } else {
              wl.group_keys.push_back({global_gk_values[gid]});
            }
            wl.flat_group_aggs.resize((local_gi + 1) * n_aggs);
            if (!charge_worker_groups(wl)) {
              jit_b_fallback.store(true, std::memory_order_relaxed);
              return;
            }
            AggSlotState* dst = wl.flat_group_aggs.data() + (local_gi * n_aggs);
            for (const slot_t ai : count_star_ais) {
              dst[ai].count = cs;
            }
            for (const slot_t ai : count_val_ais) {
              dst[ai].count = ac;
            }
            for (const slot_t ai : sum_ais) {
              if (ac > 0) {
                dst[ai].numeric_mode = 1;
                dst[ai].count = ac;
                if (use_slots64) {
                  const int64_t s64 = local_slots64[gid].sum_i64;
                  dst[ai].sum_i128 = static_cast<platform::Int128>(s64);
                  dst[ai].pos_i128 =
                      s64 > 0 ? static_cast<platform::Int128>(s64) : 0;
                  dst[ai].neg_i128 =
                      s64 < 0 ? static_cast<platform::Int128>(s64) : 0;
                } else {
                  const Slot& sl = local_slots[gid];
                  dst[ai].sum_i128 = static_cast<platform::Int128>(sl.sum_i128);
                  dst[ai].pos_i128 = static_cast<platform::Int128>(sl.pos_i128);
                  dst[ai].neg_i128 = static_cast<platform::Int128>(sl.neg_i128);
                }
              }
            }
          }
        }));

        if (!jit_b_fallback.load(std::memory_order_relaxed)) {
          fast_phase_b_done = true;
        } else {
          for (const WorkerLocal& wl : locals) {
            if (wl.invalid) {
              return std::optional<Relation>{};
            }
          }
          for (WorkerLocal& wl : locals) {
            wl.group_keys.clear();
            wl.flat_group_aggs.clear();
            wl.null_group_idx = kAbsentSlot;
            wl.matched_comparisons = 0;
          }
        }
      }
    }
  }

  if (!fast_phase_b_done) {
    RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
        probe_rel, workers, [&](size_t w, auto&& iter_fn) {
          WorkerLocal& wl = locals[w];
          Row combined_scratch(std::vector<Value>(left_width + right_width));
          std::vector<Value> gk_vals(n_gkeys);
          const size_t probe_offset = probe_is_left ? 0 : left_width;
          const size_t build_offset = probe_is_left ? left_width : 0;
          const size_t probe_width = probe_rel.schema.ColumnCount();
          Value probe_key_tmp;
          Value group_str_tmp;
          Value agg_val_tmp;

          iter_fn([&](const ColumnarChunk* chunk, const Row* probe_row,
                      size_t ri) -> bool {
            uint64_t weight = 1;
            uint32_t sid = kAbsentSlot;
            bool key_invalid = false;
            int64_t matched_int = 0;
            std::string_view matched_str;
            const bool matched = lookup_build_slot(
                chunk, probe_row, ri, &probe_key_tmp, &matched_str,
                &matched_int, &weight, &sid, &key_invalid);
            if (key_invalid) {
              wl.invalid = true;
              return false;
            }
            if (!matched) {
              if (join_type == JoinType::kInner) {
                return true;
              }
              weight = 1;
            } else {
              wl.matched_comparisons += weight;
            }

            // Locate target group accumulators.
            AggSlotState* dst_aggs = nullptr;
            if (n_gkeys == 0) {
              wl.has_scalar = true;
              dst_aggs = wl.scalar_aggs.data();
            } else {
              bool populated_combined = false;
              auto ensure_combined = [&]() {
                if (!populated_combined) {
                  if (probe_row != nullptr) {
                    for (size_t c = 0; c < probe_row->Count(); ++c) {
                      combined_scratch.values_[probe_offset + c] =
                          (*probe_row)[c];
                    }
                  } else {
                    for (size_t c = 0; c < probe_width; ++c) {
                      chunk->columns[c].WriteValueInto(
                          ri, &combined_scratch.values_[probe_offset + c]);
                    }
                  }
                  if (matched) {
                    combined_scratch.values_[build_offset + build_key_col] =
                        is_int_join_key
                            ? (key_type == ValueType::kDate
                                   ? Value::DateFromDays(matched_int)
                                   : Value(matched_int))
                            : Value(std::string(matched_str));
                  }
                  populated_combined = true;
                }
              };
              if (single_int_group_key) {
                int64_t iv = 0;
                bool ginv = false;
                if (!ReadIntKeyFromEntry(chunk, probe_row, ri, single_gk_col,
                                         single_gk_type, &iv, &ginv)) {
                  if (ginv) {
                    wl.invalid = true;
                    return false;
                  }
                  if (wl.null_group_idx == kAbsentSlot) {
                    wl.null_group_idx =
                        static_cast<uint32_t>(wl.group_keys.size());
                    wl.group_keys.push_back({Value()});
                    wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                  }
                  dst_aggs = wl.flat_group_aggs.data() +
                             (static_cast<size_t>(wl.null_group_idx) * n_aggs);
                } else {
                  uint32_t gid = kAbsentSlot;
                  if (iv >= 0 && iv < kDirectGroupKeyLimit) {
                    gid = wl.direct_gid[static_cast<size_t>(iv)];
                    if (gid == kAbsentSlot) {
                      gid = static_cast<uint32_t>(wl.group_keys.size());
                      wl.direct_gid[static_cast<size_t>(iv)] = gid;
                      wl.group_keys.push_back(
                          {single_gk_type == ValueType::kDate
                               ? Value::DateFromDays(iv)
                               : Value(iv)});
                      wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                    }
                  } else if (const uint32_t* found = wl.int_map.Find(iv)) {
                    gid = *found;
                  } else {
                    gid = static_cast<uint32_t>(wl.group_keys.size());
                    *wl.int_map.TryEmplace(iv) = gid;
                    wl.group_keys.push_back({single_gk_type == ValueType::kDate
                                                 ? Value::DateFromDays(iv)
                                                 : Value(iv)});
                    wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                  }
                  dst_aggs = wl.flat_group_aggs.data() +
                             (static_cast<size_t>(gid) * n_aggs);
                }
              } else if (single_pack7_group_key) {
                std::string_view sv;
                bool ginv = false;
                if (!ReadStringKeyFromEntry(chunk, probe_row, ri, single_gk_col,
                                            &sv, &group_str_tmp, &ginv)) {
                  if (ginv) {
                    wl.invalid = true;
                    return false;
                  }
                  if (wl.null_group_idx == kAbsentSlot) {
                    wl.null_group_idx =
                        static_cast<uint32_t>(wl.group_keys.size());
                    wl.group_keys.push_back({Value()});
                    wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                  }
                  dst_aggs = wl.flat_group_aggs.data() +
                             (static_cast<size_t>(wl.null_group_idx) * n_aggs);
                } else {
                  uint32_t gid = kAbsentSlot;
                  if (auto p7 = PackShortString7(sv)) {
                    const auto pk = std::bit_cast<int64_t>(*p7);
                    if (const uint32_t* found = wl.pack7_map.Find(pk)) {
                      gid = *found;
                    } else {
                      gid = static_cast<uint32_t>(wl.group_keys.size());
                      *wl.pack7_map.TryEmplace(pk) = gid;
                      Value owned{std::string(sv)};
                      wl.group_keys.push_back({std::move(owned)});
                      wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                    }
                  } else {
                    if (auto it = wl.str_map.find(sv); it != wl.str_map.end()) {
                      gid = it->second;
                    } else {
                      gid = static_cast<uint32_t>(wl.group_keys.size());
                      wl.str_map.emplace(std::string(sv), gid);
                      Value owned{std::string(sv)};
                      wl.group_keys.push_back({std::move(owned)});
                      wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                    }
                  }
                  dst_aggs = wl.flat_group_aggs.data() +
                             (static_cast<size_t>(gid) * n_aggs);
                }
              } else {
                ensure_combined();
                for (size_t k = 0; k < n_gkeys; ++k) {
                  if (direct_group_probe_cols[k].has_value()) {
                    ReadColValueOrRow(chunk, probe_row, ri,
                                      *direct_group_probe_cols[k], &gk_vals[k]);
                  } else {
                    StatusOr<Value> kv_or =
                        key_programs[k].TryEvaluateRow(combined_scratch);
                    if (!kv_or.HasValue()) {
                      wl.error = kv_or.GetStatus();
                      return false;
                    }
                    gk_vals[k] = kv_or.MoveValue();
                  }
                  if (gk_vals[k].IsCaseInsensitive() ||
                      gk_vals[k].IsInterval()) {
                    wl.invalid = true;
                    return false;
                  }
                }
                std::string enc = EncodeKeyTuple(gk_vals);
                auto [it, inserted] = wl.str_map.emplace(
                    std::move(enc),
                    static_cast<uint32_t>(wl.group_keys.size()));
                if (inserted) {
                  std::vector<Value> owned_keys = gk_vals;
                  for (Value& v : owned_keys) {
                    if (v.type == ValueType::kVarChar && v.owned_data.empty() &&
                        !v.value.varchar_value.empty()) {
                      v.owned_data.assign(v.value.varchar_value);
                      v.value.varchar_value = v.owned_data;
                    }
                  }
                  wl.group_keys.push_back(std::move(owned_keys));
                  wl.flat_group_aggs.resize(wl.group_keys.size() * n_aggs);
                }
                dst_aggs = wl.flat_group_aggs.data() +
                           (static_cast<size_t>(it->second) * n_aggs);
              }

              if (!charge_worker_groups(wl)) {
                return false;
              }

              // For non-direct probe agg expressions, ensure combined_scratch.
              if (has_non_direct_probe_agg) {
                ensure_combined();
              }
            }

            // Accumulate probe aggregates weighted by `weight`.
            for (const slot_t ai : probe_agg_indices) {
              if (fusion->count_star[ai]) {
                if (!AddCheckedCount(&dst_aggs[ai], weight)) {
                  wl.invalid = true;
                  return false;
                }
                continue;
              }
              if (agg_direct_col[ai]) {
                if (!AddEntryCellWithWeight(&dst_aggs[ai], agg_kinds[ai], chunk,
                                            probe_row, ri, agg_local_col[ai],
                                            weight)) {
                  wl.invalid = true;
                  return false;
                }
              } else {
                if (probe_row != nullptr) {
                  for (size_t c = 0; c < probe_row->Count(); ++c) {
                    combined_scratch.values_[probe_offset + c] =
                        (*probe_row)[c];
                  }
                } else {
                  for (size_t c = 0; c < probe_width; ++c) {
                    chunk->columns[c].WriteValueInto(
                        ri, &combined_scratch.values_[probe_offset + c]);
                  }
                }
                StatusOr<Value> av =
                    child_programs[ai].TryEvaluateRow(combined_scratch);
                if (!av.HasValue()) {
                  wl.error = av.GetStatus();
                  return false;
                }
                agg_val_tmp = av.MoveValue();
                if (!AddValueWithWeight(&dst_aggs[ai], agg_kinds[ai],
                                        agg_val_tmp, weight)) {
                  wl.invalid = true;
                  return false;
                }
              }
            }
            // Accumulate matched build-side aggregates (once per matched key
            // lookup).
            if (matched && n_build_aggs > 0) {
              const size_t base = sid * n_build_aggs;
              for (size_t ba = 0; ba < n_build_aggs; ++ba) {
                const slot_t ai = build_agg_indices[ba];
                if (!MergeAggSlot(&dst_aggs[ai], collapsed_aggs[base + ba],
                                  agg_kinds[ai], 1)) {
                  wl.invalid = true;
                  return false;
                }
              }
            }
            return true;
          });
        }));
  }

  uint64_t total_comparisons = 0;
  for (const WorkerLocal& wl : locals) {
    RETURN_IF_FAIL(wl.error);
    if (wl.invalid) {
      return std::optional<Relation>{};
    }
    total_comparisons += wl.matched_comparisons;
  }

  // Merge worker locals into final representative rows & agg vectors.
  std::vector<Row> final_rep_rows;
  std::vector<std::vector<AggSlotState>> final_group_aggs;
  const size_t probe_offset = probe_is_left ? 0 : left_width;
  const size_t build_offset = probe_is_left ? left_width : 0;

  if (n_gkeys == 0) {
    bool any_scalar = false;
    std::vector<AggSlotState> merged_scalar(n_aggs);
    for (const WorkerLocal& wl : locals) {
      if (!wl.has_scalar) {
        continue;
      }
      any_scalar = true;
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        if (!MergeAggSlot(&merged_scalar[ai], wl.scalar_aggs[ai], agg_kinds[ai],
                          1)) {
          return std::optional<Relation>{};
        }
      }
    }
    if (any_scalar) {
      final_rep_rows.emplace_back(std::vector<Value>(left_width + right_width));
      final_group_aggs.push_back(std::move(merged_scalar));
    }
  } else {
    QueryMemoryCharge merge_charge;
    size_t charged_global_groups = 0;
    const size_t per_global_group_bytes =
        128 + ((left_width + right_width) * sizeof(Value)) +
        (n_aggs * sizeof(AggSlotState));
    std::unordered_map<std::string, size_t> global_groups;
    for (const WorkerLocal& wl : locals) {
      for (size_t gi = 0; gi < wl.group_keys.size(); ++gi) {
        std::string enc = EncodeKeyTuple(wl.group_keys[gi]);
        auto [it, inserted] =
            global_groups.emplace(std::move(enc), final_rep_rows.size());
        if (inserted) {
          if (final_rep_rows.size() + 1 > charged_global_groups) {
            constexpr size_t kBatch = 64;
            size_t batch_bytes = 0;
            if (__builtin_mul_overflow(kBatch, per_global_group_bytes,
                                       &batch_bytes) ||
                !merge_charge.TryAdd(batch_bytes)) {
              return std::optional<Relation>{};
            }
            charged_global_groups += kBatch;
          }
          Row rep(std::vector<Value>(left_width + right_width));
          for (size_t k = 0; k < n_gkeys; ++k) {
            if (direct_group_probe_cols[k].has_value()) {
              rep.values_[probe_offset + *direct_group_probe_cols[k]] =
                  wl.group_keys[gi][k];
              if (join_type == JoinType::kInner &&
                  *direct_group_probe_cols[k] == probe_key_col) {
                rep.values_[build_offset + build_key_col] =
                    wl.group_keys[gi][k];
              }
            }
          }
          EnsureOwnedStringValues(&rep);
          final_rep_rows.push_back(std::move(rep));
          const size_t src_base = gi * n_aggs;
          final_group_aggs.emplace_back(
              wl.flat_group_aggs.begin() +
                  static_cast<std::ptrdiff_t>(src_base),
              wl.flat_group_aggs.begin() +
                  static_cast<std::ptrdiff_t>(src_base + n_aggs));
        } else {
          const size_t dst_idx = it->second;
          const size_t src_base = gi * n_aggs;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.flat_group_aggs[src_base + ai], agg_kinds[ai],
                              1)) {
              return std::optional<Relation>{};
            }
          }
        }
      }
    }
  }

  // Note: for computed GROUP BY expressions, evaluate against combined rep row
  // requires representative columns; we only populate direct_group_probe_cols,
  // so verify any non-direct GROUP BY expression isn't needed ungrouped in
  // SELECT/HAVING.
  for (size_t k = 0; k < n_gkeys; ++k) {
    if (!direct_group_probe_cols[k].has_value()) {
      return std::optional<Relation>{};
    }
  }

  std::optional<Row> empty_rep;
  if (n_gkeys == 0) {
    empty_rep = Row(std::vector<Value>(left_width + right_width));
  }
  auto result_or = EmitGroupedProjectionRelation(
      context, combined_schema, final_rep_rows, final_group_aggs, agg_kinds,
      empty_rep, *fusion, left.hash_joins + right.hash_joins + 1,
      left.join_comparisons + right.join_comparisons + total_comparisons,
      {&left, &right});
  if (!result_or.HasValue()) {
    if (!IsEagerFallbackStatus(result_or.GetStatus())) {
      return result_or.GetStatus();
    }
    return std::optional<Relation>{};
  }
  fusion->fired = true;
  return std::optional<Relation>(result_or.MoveValue());
}

// Lean proofs:
//   -
//   lean/TinylambOpt/ResearchProofs/BushyJoinAssociativityWithDeadKeyPrune.lean
//     (sound)
//   - lean/TinylambOpt/ResearchProofs/StarHubMultiwayWeightedProduct.lean
//     (sound)
//   -
//   lean/TinylambOpt/ResearchProofs/QueryRewrites/JoinMultiplicityAndZoneFilters.lean
//     (SelfJoinBridgeBipartiteWeights_sound,
//      FilteredSemiJoinCountBeforeGroup_sound)
StatusOr<std::optional<Relation>> TryFactorizedJoinTreeAggregate(
    TransactionContext& context, const std::vector<Relation>& relations,
    const std::vector<uint8_t>& absorbed,
    const std::vector<PredicateInfo>& predicates, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion) {
  const bool disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FACTORIZED_JOIN_TREE");
  if (disabled || fusion == nullptr || !fusion->eligible || fusion->fired ||
      outer != nullptr || !ctes.empty() || fusion->rollup_count_distribution ||
      fusion->anti_unmatched_only || fusion->aggregates.empty() ||
      fusion->aggregates.size() > kMaxCollapsedAggs) {
    return std::optional<Relation>{};
  }
  std::vector<size_t> active_rels;
  std::vector<int> rel_to_active(relations.size(), -1);
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i < absorbed.size() && absorbed[i] == 0U) {
      if (relations[i].HasSpill() || relations[i].using_columns != nullptr ||
          relations[i].schema.ColumnCount() == 0) {
        return std::optional<Relation>{};
      }
      rel_to_active[i] = static_cast<int>(active_rels.size());
      active_rels.push_back(i);
    }
  }
  const size_t n_active = active_rels.size();
  if (n_active < 3 || n_active > 16) {
    return std::optional<Relation>{};
  }

  // Every active relation joins via pure column equality predicates ONLY.
  struct JoinEdge {
    size_t r0{0};
    slot_t c0{0};
    size_t r1{0};
    slot_t c1{0};
  };
  std::vector<JoinEdge> edges;
  std::vector<std::unordered_map<slot_t, size_t>> col_to_node(n_active);
  struct ColNode {
    size_t ar{0};
    slot_t col{0};
  };
  std::vector<ColNode> col_nodes;
  auto get_node = [&](size_t ar, slot_t col) -> size_t {
    auto it = col_to_node[ar].find(col);
    if (it != col_to_node[ar].end()) {
      return it->second;
    }
    const size_t id = col_nodes.size();
    col_nodes.push_back({ar, col});
    col_to_node[ar].emplace(col, id);
    return id;
  };

  for (const PredicateInfo& p : predicates) {
    if (!p.resolved || p.sources.size() < 2) {
      continue;
    }
    if (p.contains_query || p.sources.size() != 2 ||
        !IsColumnEqualityPredicate(p.expression) ||
        p.expression->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      return std::optional<Relation>{};
    }
    auto sit = p.sources.begin();
    const size_t s0 = *sit++;
    const size_t s1 = *sit;
    if (s0 >= relations.size() || s1 >= relations.size() ||
        rel_to_active[s0] < 0 || rel_to_active[s1] < 0) {
      return std::optional<Relation>{};
    }
    const auto a0 = static_cast<size_t>(rel_to_active[s0]);
    const auto a1 = static_cast<size_t>(rel_to_active[s1]);
    const BinaryExpression& bin = p.expression->AsBinaryExpression();
    const ColumnName& lhs = bin.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = bin.Right()->AsColumnValue().GetColumnName();
    const auto l0 = LocalColumnOffset(relations[s0].schema, lhs);
    const auto r0 = LocalColumnOffset(relations[s0].schema, rhs);
    const auto l1 = LocalColumnOffset(relations[s1].schema, lhs);
    const auto r1 = LocalColumnOffset(relations[s1].schema, rhs);
    std::optional<slot_t> c0, c1;
    if (l0.has_value() && r1.has_value() && !r0.has_value() &&
        !l1.has_value()) {
      c0 = static_cast<slot_t>(*l0);
      c1 = static_cast<slot_t>(*r1);
    } else if (r0.has_value() && l1.has_value() && !l0.has_value() &&
               !r1.has_value()) {
      c0 = static_cast<slot_t>(*r0);
      c1 = static_cast<slot_t>(*l1);
    } else {
      return std::optional<Relation>{};
    }
    if (!HasSingleEquiKeyCompatible(relations[s0].schema.GetColumn(*c0),
                                    relations[s1].schema.GetColumn(*c1))) {
      return std::optional<Relation>{};
    }
    edges.push_back(JoinEdge{.r0 = a0, .c0 = *c0, .r1 = a1, .c1 = *c1});
  }
  if (edges.empty()) {
    return std::optional<Relation>{};
  }

  // Union-Find over column nodes to form Equivalence Classes (#12).
  std::vector<size_t> parent(col_nodes.size());
  for (const JoinEdge& e : edges) {
    get_node(e.r0, e.c0);
    get_node(e.r1, e.c1);
  }
  parent.resize(col_nodes.size());
  for (size_t i = 0; i < parent.size(); ++i) {
    parent[i] = i;
  }
  auto uf_find = [&](auto&& self, size_t x) -> size_t {
    return parent[x] == x ? x : (parent[x] = self(self, parent[x]));
  };
  for (const JoinEdge& e : edges) {
    const size_t n0 = get_node(e.r0, e.c0);
    const size_t n1 = get_node(e.r1, e.c1);
    const size_t rx = uf_find(uf_find, n0);
    const size_t ry = uf_find(uf_find, n1);
    if (rx != ry) {
      parent[ry] = rx;
    }
  }

  // Map equivalence-class roots to compact eq_class indices `0..E-1`.
  std::unordered_map<size_t, size_t> uf_to_eq;
  struct EqClassInfo {
    ValueType type{ValueType::kInt64};
    TextDomain text_domain{TextDomain::kUnspecified};
    // active_rel -> slot in that relation; reject if a relation puts two
    // distinct cols into the same eq class.
    std::vector<std::pair<size_t, slot_t>> members;
  };
  std::vector<EqClassInfo> eq_classes;
  for (size_t ni = 0; ni < col_nodes.size(); ++ni) {
    const size_t r = uf_find(uf_find, ni);
    auto [it, inserted] = uf_to_eq.emplace(r, eq_classes.size());
    if (inserted) {
      const Column& cdef =
          relations[active_rels[col_nodes[ni].ar]].schema.GetColumn(
              col_nodes[ni].col);
      eq_classes.push_back(EqClassInfo{.type = cdef.Type(),
                                       .text_domain = cdef.GetTextDomain(),
                                       .members = {}});
    }
    const size_t ec = it->second;
    const Column& cdef =
        relations[active_rels[col_nodes[ni].ar]].schema.GetColumn(
            col_nodes[ni].col);
    if (!HasSingleEquiKeyCompatible(
            cdef,
            relations[active_rels[eq_classes[ec].members.empty()
                                      ? col_nodes[ni].ar
                                      : eq_classes[ec].members[0].first]]
                .schema.GetColumn(eq_classes[ec].members.empty()
                                      ? col_nodes[ni].col
                                      : eq_classes[ec].members[0].second))) {
      return std::optional<Relation>{};
    }
    for (const auto& [existing_ar, _] : eq_classes[ec].members) {
      if (existing_ar == col_nodes[ni].ar) {
        return std::optional<Relation>{};  // intra-relation cycle in one eq
                                           // class
      }
    }
    eq_classes[ec].members.emplace_back(col_nodes[ni].ar, col_nodes[ni].col);
  }

  // Build bipartite graph (Relations `0..n_active-1`, EqClasses
  // `n_active..n_active+E-1`) and verify it is a single connected tree
  // (Berge-acyclic).
  const size_t n_eq = eq_classes.size();
  const size_t b_nodes = n_active + n_eq;
  size_t b_edge_count = 0;
  std::vector<std::vector<size_t>> b_adj(b_nodes);
  for (size_t ec = 0; ec < n_eq; ++ec) {
    for (const auto& [ar, _] : eq_classes[ec].members) {
      b_adj[ar].push_back(n_active + ec);
      b_adj[n_active + ec].push_back(ar);
      ++b_edge_count;
    }
  }
  if (b_edge_count != b_nodes - 1) {
    return std::optional<Relation>{};  // disconnected or cyclic
  }
  {
    std::vector<uint8_t> vis(b_nodes, 0);
    std::queue<size_t> q;
    vis[0] = 1;
    q.push(0);
    size_t visited = 0;
    while (!q.empty()) {
      const size_t u = q.front();
      q.pop();
      ++visited;
      for (const size_t v : b_adj[u]) {
        if (vis[v] == 0) {
          vis[v] = 1;
          q.push(v);
        }
      }
    }
    if (visited != b_nodes) {
      return std::optional<Relation>{};  // disconnected
    }
  }

  // Also ensure every active relation's join-key VARCHAR columns carry no
  // collation/interval.
  for (size_t ec = 0; ec < n_eq; ++ec) {
    if (eq_classes[ec].type != ValueType::kVarChar) {
      continue;
    }
    for (const auto& [ar, col] : eq_classes[ec].members) {
      const Relation& rel = relations[active_rels[ar]];
      bool bad = false;
      if (rel.HasColumnarOnly()) {
        for (const ColumnarChunk& ch : rel.columnar->chunks) {
          const ColumnarColumn& cc = ch.columns[col];
          if (cc.is_uniform && !cc.is_unsigned && !cc.is_interval &&
              cc.type == ValueType::kVarChar) {
            continue;
          }
          for (size_t ri = 0; ri < ch.rows; ++ri) {
            Value v;
            cc.WriteValueInto(ri, &v);
            if (!v.IsNull() && (v.IsCaseInsensitive() || v.IsInterval())) {
              bad = true;
              break;
            }
          }
          if (bad) {
            break;
          }
        }
      } else {
        for (const Row& row : rel.InMemoryRows()) {
          const Value& v = row[col];
          if (!v.IsNull() && (v.IsCaseInsensitive() || v.IsInterval())) {
            bad = true;
            break;
          }
        }
      }
      if (bad) {
        return std::optional<Relation>{};
      }
    }
  }

  // Collect all column references across GROUP BY, SELECT, HAVING, aggregates.
  // First verify SELECT & HAVING have no ungrouped non-agg columns outside
  // GROUP BY (using active-schema names), and every agg is a supported simple
  // column agg.
  Schema full_active_schema;
  std::vector<size_t> ar_schema_offset(n_active, 0);
  for (size_t ar = 0; ar < n_active; ++ar) {
    ar_schema_offset[ar] = full_active_schema.ColumnCount();
    full_active_schema = full_active_schema + relations[active_rels[ar]].schema;
  }
  auto resolve_to_ar_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const auto off = LocalColumnOffset(full_active_schema, cn);
    if (!off.has_value()) {
      return std::nullopt;
    }
    for (size_t ar = n_active; ar-- > 0;) {
      if (static_cast<size_t>(*off) >= ar_schema_offset[ar]) {
        return std::make_pair(ar,
                              static_cast<slot_t>(static_cast<size_t>(*off) -
                                                  ar_schema_offset[ar]));
      }
    }
    return std::nullopt;
  };
  auto eq_class_of = [&](size_t ar, slot_t col) -> std::optional<size_t> {
    auto it = col_to_node[ar].find(col);
    if (it == col_to_node[ar].end()) {
      return std::nullopt;
    }
    return uf_to_eq[uf_find(uf_find, it->second)];
  };

  // PVLDB 2026 FactDB Factorized f-tree fast path for 3-way M:N:K scalar
  // inner joins `A(k1, vA) ⋈ B(k1, k2, vB) ⋈ C(k2, vC)`, supporting COUNT(*),
  // SUM(vA/vB/vC), cross-branch SUM(vA * vC), and MIN/MAX(vA + vC) in
  // O(|A| + |B| + |C|) space and time without flat Cartesian materialization.
  if (!::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_FACTORIZED_FTREE") &&
      n_active == 3 && n_eq == 2 && fusion->group_keys.empty() &&
      !fusion->having && eq_classes[0].type == ValueType::kInt64 &&
      eq_classes[1].type == ValueType::kInt64) {
    std::optional<size_t> b_ar;
    for (size_t ar = 0; ar < 3; ++ar) {
      if (b_adj[ar].size() == 2) {
        b_ar = ar;
        break;
      }
    }
    if (b_ar.has_value() && eq_classes[0].members.size() == 2 &&
        eq_classes[1].members.size() == 2) {
      size_t a_ar = 0;
      size_t c_ar = 0;
      slot_t a_key_col = 0;
      slot_t b_k1_col = 0;
      slot_t b_k2_col = 0;
      slot_t c_key_col = 0;
      bool found_a = false;
      bool found_b1 = false;
      bool found_b2 = false;
      bool found_c = false;
      for (const auto& [m_ar, m_col] : eq_classes[0].members) {
        if (m_ar == *b_ar) {
          b_k1_col = m_col;
          found_b1 = true;
        } else {
          a_ar = m_ar;
          a_key_col = m_col;
          found_a = true;
        }
      }
      for (const auto& [m_ar, m_col] : eq_classes[1].members) {
        if (m_ar == *b_ar) {
          b_k2_col = m_col;
          found_b2 = true;
        } else {
          c_ar = m_ar;
          c_key_col = m_col;
          found_c = true;
        }
      }
      const bool keys_signed_i64 = found_a && found_b1 && found_b2 && found_c &&
                                   a_ar != c_ar &&
                                   !relations[active_rels[a_ar]]
                                        .schema.GetColumn(a_key_col)
                                        .IsUnsigned() &&
                                   !relations[active_rels[*b_ar]]
                                        .schema.GetColumn(b_k1_col)
                                        .IsUnsigned() &&
                                   !relations[active_rels[*b_ar]]
                                        .schema.GetColumn(b_k2_col)
                                        .IsUnsigned() &&
                                   !relations[active_rels[c_ar]]
                                        .schema.GetColumn(c_key_col)
                                        .IsUnsigned();
      if (keys_signed_i64) {
        enum class FTreeAggRole : uint8_t {
          kCountStar,
          kSumA,
          kSumB,
          kSumC,
          kSumAMulC,
          kMinAPlusC,
          kMaxAPlusC,
        };
        std::vector<FTreeAggRole> ftree_roles(fusion->aggregates.size());
        std::vector<SimpleAggKind> ftree_kinds(fusion->aggregates.size());
        std::optional<slot_t> a_val_col;
        std::optional<slot_t> b_val_col;
        std::optional<slot_t> c_val_col;
        bool ftree_aggs_ok = true;
        auto bind_val_col = [&](size_t ar, slot_t col) -> bool {
          const Column& cdef = relations[active_rels[ar]].schema.GetColumn(col);
          if (cdef.Type() != ValueType::kInt64 || cdef.IsUnsigned()) {
            return false;
          }
          std::optional<slot_t>* target = nullptr;
          if (ar == a_ar) {
            target = &a_val_col;
          } else if (ar == *b_ar) {
            target = &b_val_col;
          } else if (ar == c_ar) {
            target = &c_val_col;
          } else {
            return false;
          }
          if (target->has_value() && **target != col) {
            return false;
          }
          *target = col;
          return true;
        };
        for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
          const AggregateExpression* agg = fusion->aggregates[ai];
          if (agg == nullptr || agg->Distinct() || agg->WhereFilter() ||
              agg->Having() != AggregateHavingModifier::kNone ||
              !agg->InnerOrderBy().empty() || agg->SecondaryArg() ||
              !agg->ExtraArgs().empty() || !agg->TrailingArgs().empty() ||
              agg->NeedsGroupContext() || agg->HasInnerGroupBy()) {
            ftree_aggs_ok = false;
            break;
          }
          if (fusion->count_star[ai]) {
            ftree_roles[ai] = FTreeAggRole::kCountStar;
            ftree_kinds[ai] = SimpleAggKind::kCountStar;
            continue;
          }
          const Expression& child = agg->Child();
          if (!child) {
            ftree_aggs_ok = false;
            break;
          }
          if (agg->GetType() == AggregationType::kSum &&
              child->Type() == TypeTag::kColumnValue) {
            auto res =
                resolve_to_ar_col(child->AsColumnValue().GetColumnName());
            if (!res.has_value() || !bind_val_col(res->first, res->second)) {
              ftree_aggs_ok = false;
              break;
            }
            ftree_kinds[ai] = SimpleAggKind::kSum;
            if (res->first == a_ar) {
              ftree_roles[ai] = FTreeAggRole::kSumA;
            } else if (res->first == *b_ar) {
              ftree_roles[ai] = FTreeAggRole::kSumB;
            } else {
              ftree_roles[ai] = FTreeAggRole::kSumC;
            }
          } else if (child->Type() == TypeTag::kBinaryExp) {
            const auto& bin = child->AsBinaryExpression();
            if (!bin.Left() || !bin.Right() ||
                bin.Left()->Type() != TypeTag::kColumnValue ||
                bin.Right()->Type() != TypeTag::kColumnValue) {
              ftree_aggs_ok = false;
              break;
            }
            auto lres =
                resolve_to_ar_col(bin.Left()->AsColumnValue().GetColumnName());
            auto rres =
                resolve_to_ar_col(bin.Right()->AsColumnValue().GetColumnName());
            if (!lres.has_value() || !rres.has_value()) {
              ftree_aggs_ok = false;
              break;
            }
            const bool is_ac = (lres->first == a_ar && rres->first == c_ar) ||
                               (lres->first == c_ar && rres->first == a_ar);
            if (!is_ac || !bind_val_col(lres->first, lres->second) ||
                !bind_val_col(rres->first, rres->second)) {
              ftree_aggs_ok = false;
              break;
            }
            if (agg->GetType() == AggregationType::kSum &&
                bin.Op() == BinaryOperation::kMultiply) {
              ftree_roles[ai] = FTreeAggRole::kSumAMulC;
              ftree_kinds[ai] = SimpleAggKind::kSum;
            } else if (agg->GetType() == AggregationType::kMin &&
                       bin.Op() == BinaryOperation::kAdd) {
              ftree_roles[ai] = FTreeAggRole::kMinAPlusC;
              ftree_kinds[ai] = SimpleAggKind::kMin;
            } else if (agg->GetType() == AggregationType::kMax &&
                       bin.Op() == BinaryOperation::kAdd) {
              ftree_roles[ai] = FTreeAggRole::kMaxAPlusC;
              ftree_kinds[ai] = SimpleAggKind::kMax;
            } else {
              ftree_aggs_ok = false;
              break;
            }
          } else {
            ftree_aggs_ok = false;
            break;
          }
        }
        if (ftree_aggs_ok) {
          for (const Expression& se : fusion->select_items) {
            if (!AllNonAggColumnsAllowed(
                    se, [](const ColumnName&) { return false; })) {
              ftree_aggs_ok = false;
              break;
            }
          }
        }
        if (ftree_aggs_ok) {
          auto extract_branch = [&](const Relation& rel, slot_t key_col,
                                    std::optional<slot_t> val_col,
                                    std::vector<uint64_t>* keys_out,
                                    std::vector<int64_t>* vals_out,
                                    uint64_t* max_abs_out) -> bool {
            keys_out->reserve(rel.TotalRows());
            vals_out->reserve(rel.TotalRows());
            Value kv;
            Value vv;
            auto visit_row = [&](const ColumnarChunk* ch, const Row* row,
                                 size_t ri) -> bool {
              ReadColValueOrRow(ch, row, ri, key_col, &kv);
              if (kv.IsNull()) {
                return true;
              }
              if (kv.type != ValueType::kInt64 || kv.IsUnsigned() ||
                  kv.IsInterval()) {
                return false;
              }
              int64_t v = 0;
              if (val_col.has_value()) {
                ReadColValueOrRow(ch, row, ri, *val_col, &vv);
                if (vv.IsNull() || vv.type != ValueType::kInt64 ||
                    vv.IsUnsigned() || vv.IsInterval() ||
                    vv.value.int_value == std::numeric_limits<int64_t>::min()) {
                  return false;
                }
                v = vv.value.int_value;
                const auto absv = static_cast<uint64_t>(v < 0 ? -v : v);
                *max_abs_out = std::max(absv, *max_abs_out);
              }
              keys_out->push_back(static_cast<uint64_t>(kv.value.int_value));
              vals_out->push_back(v);
              return true;
            };
            if (rel.HasColumnarOnly()) {
              for (const ColumnarChunk& ch : rel.columnar->chunks) {
                for (size_t ri = 0; ri < ch.rows; ++ri) {
                  if (!visit_row(&ch, nullptr, ri)) {
                    return false;
                  }
                }
              }
            } else {
              for (const Row& row : rel.InMemoryRows()) {
                if (!visit_row(nullptr, &row, 0)) {
                  return false;
                }
              }
            }
            return true;
          };

          std::vector<uint64_t> a_keys;
          std::vector<int64_t> a_vals;
          std::vector<uint64_t> c_keys;
          std::vector<int64_t> c_vals;
          std::vector<uint64_t> b_k1;
          std::vector<uint64_t> b_k2;
          std::vector<int64_t> b_vals;
          uint64_t max_abs_a = 0;
          uint64_t max_abs_b = 0;
          uint64_t max_abs_c = 0;

          bool extracted =
              extract_branch(relations[active_rels[a_ar]], a_key_col, a_val_col,
                             &a_keys, &a_vals, &max_abs_a) &&
              extract_branch(relations[active_rels[c_ar]], c_key_col, c_val_col,
                             &c_keys, &c_vals, &max_abs_c);
          if (extracted) {
            const Relation& brel = relations[active_rels[*b_ar]];
            b_k1.reserve(brel.TotalRows());
            b_k2.reserve(brel.TotalRows());
            b_vals.reserve(brel.TotalRows());
            Value k1v;
            Value k2v;
            Value bv;
            auto visit_b = [&](const ColumnarChunk* ch, const Row* row,
                               size_t ri) -> bool {
              ReadColValueOrRow(ch, row, ri, b_k1_col, &k1v);
              ReadColValueOrRow(ch, row, ri, b_k2_col, &k2v);
              if (k1v.IsNull() || k2v.IsNull()) {
                return true;
              }
              if (k1v.type != ValueType::kInt64 || k1v.IsUnsigned() ||
                  k1v.IsInterval() || k2v.type != ValueType::kInt64 ||
                  k2v.IsUnsigned() || k2v.IsInterval()) {
                return false;
              }
              int64_t v = 0;
              if (b_val_col.has_value()) {
                ReadColValueOrRow(ch, row, ri, *b_val_col, &bv);
                if (bv.IsNull() || bv.type != ValueType::kInt64 ||
                    bv.IsUnsigned() || bv.IsInterval() ||
                    bv.value.int_value == std::numeric_limits<int64_t>::min()) {
                  return false;
                }
                v = bv.value.int_value;
                const auto absv = static_cast<uint64_t>(v < 0 ? -v : v);
                max_abs_b = std::max(absv, max_abs_b);
              }
              b_k1.push_back(static_cast<uint64_t>(k1v.value.int_value));
              b_k2.push_back(static_cast<uint64_t>(k2v.value.int_value));
              b_vals.push_back(v);
              return true;
            };
            if (brel.HasColumnarOnly()) {
              for (const ColumnarChunk& ch : brel.columnar->chunks) {
                for (size_t ri = 0; ri < ch.rows; ++ri) {
                  if (!visit_b(&ch, nullptr, ri)) {
                    extracted = false;
                    break;
                  }
                }
                if (!extracted) {
                  break;
                }
              }
            } else {
              for (const Row& row : brel.InMemoryRows()) {
                if (!visit_b(nullptr, &row, 0)) {
                  extracted = false;
                  break;
                }
              }
            }
          }

          if (extracted) {
            FactorizedThreeWayTree ftree;
            const bool ftree_built = ftree.TryBuild(
                a_keys.data(), a_vals.data(), a_keys.size(), b_k1.data(),
                b_k2.data(), b_vals.data(), b_k1.size(), c_keys.data(),
                c_vals.data(), c_keys.size());
            const uint64_t flat_tuples =
                ftree_built ? ftree.RepresentedFlatTuples() : 0;
            const auto worst_term = std::max<platform::UInt128>(
                {static_cast<platform::UInt128>(max_abs_a),
                 static_cast<platform::UInt128>(max_abs_b),
                 static_cast<platform::UInt128>(max_abs_c),
                 static_cast<platform::UInt128>(max_abs_a) *
                     static_cast<platform::UInt128>(max_abs_c),
                 static_cast<platform::UInt128>(max_abs_a) +
                     static_cast<platform::UInt128>(max_abs_c)});
            const auto max_safe = static_cast<platform::UInt128>(
                std::numeric_limits<int64_t>::max() / 4);
            const bool overflow_safe =
                ftree_built && (flat_tuples <= max_safe) &&
                (worst_term == 0 ||
                 static_cast<platform::UInt128>(flat_tuples) <=
                     (max_safe / worst_term));
            if (overflow_safe) {
              const FactorizedThreeWayAggResult agg_res = ftree.Aggregate();
              std::vector<Row> rep_rows;
              std::vector<std::vector<AggSlotState>> group_aggs;
              if (agg_res.count > 0) {
                rep_rows.emplace_back();
                std::vector<AggSlotState> slots(fusion->aggregates.size());
                for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
                  auto& st = slots[ai];
                  st.count = agg_res.count;
                  switch (ftree_roles[ai]) {
                    case FTreeAggRole::kCountStar:
                      break;
                    case FTreeAggRole::kSumA:
                      st.numeric_mode = 1;
                      st.sum_i128 =
                          static_cast<platform::Int128>(agg_res.sum_a);
                      break;
                    case FTreeAggRole::kSumB:
                      st.numeric_mode = 1;
                      st.sum_i128 =
                          static_cast<platform::Int128>(agg_res.sum_b);
                      break;
                    case FTreeAggRole::kSumC:
                      st.numeric_mode = 1;
                      st.sum_i128 =
                          static_cast<platform::Int128>(agg_res.sum_c);
                      break;
                    case FTreeAggRole::kSumAMulC:
                      st.numeric_mode = 1;
                      st.sum_i128 =
                          static_cast<platform::Int128>(agg_res.sum_a_mul_c);
                      break;
                    case FTreeAggRole::kMinAPlusC:
                      st.has_extremum = true;
                      st.extremum = Value(agg_res.min_a_plus_c);
                      break;
                    case FTreeAggRole::kMaxAPlusC:
                      st.has_extremum = true;
                      st.extremum = Value(agg_res.max_a_plus_c);
                      break;
                  }
                }
                group_aggs.push_back(std::move(slots));
              }
              std::vector<const Relation*> keep_rels;
              keep_rels.reserve(3);
              for (size_t ar = 0; ar < 3; ++ar) {
                keep_rels.push_back(&relations[active_rels[ar]]);
              }
              auto res_or = EmitGroupedProjectionRelation(
                  context, full_active_schema, rep_rows, group_aggs,
                  ftree_kinds, Row(), *fusion, /*joins_delta=*/2,
                  /*comparisons_delta=*/ftree.ProductNodeCount(), keep_rels);
              if (res_or.HasValue()) {
                fusion->fired = true;
                g_factorized_ftree_hits.fetch_add(1, std::memory_order_relaxed);
                return std::optional<Relation>(res_or.MoveValue());
              }
              if (!IsEagerFallbackStatus(res_or.GetStatus())) {
                return res_or.GetStatus();
              }
            }
          }
        }
      }
    }
  }

  // Validate GROUP BY keys: must all be simple ColumnValues.
  struct GroupKeyRef {
    bool is_col{false};
    size_t orig_ar{0};
    slot_t orig_col{0};
    std::optional<size_t> eq_cls;
    bool is_const{false};
    Value const_val;
  };
  std::vector<GroupKeyRef> gk_refs(fusion->group_keys.size());
  for (size_t k = 0; k < fusion->group_keys.size(); ++k) {
    const Expression& gk = fusion->group_keys[k];
    if (!gk || ContainsQuery(gk) || ContainsParameterSlot(gk) ||
        !ExpressionCannotThrowForPlanner(gk)) {
      return std::optional<Relation>{};
    }
    if (gk->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    auto resolved = resolve_to_ar_col(gk->AsColumnValue().GetColumnName());
    if (!resolved.has_value()) {
      return std::optional<Relation>{};
    }
    gk_refs[k] =
        GroupKeyRef{.is_col = true,
                    .orig_ar = resolved->first,
                    .orig_col = resolved->second,
                    .eq_cls = eq_class_of(resolved->first, resolved->second),
                    .is_const = false,
                    .const_val = Value()};
  }

  // Classify aggregates.
  std::vector<SimpleAggKind> agg_kinds(fusion->aggregates.size());
  struct AggColRef {
    bool is_count_star{false};
    size_t ar{0};
    slot_t col{0};
    std::optional<size_t> eq_cls;
  };
  std::vector<AggColRef> agg_refs(fusion->aggregates.size());
  for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
    auto kind =
        ClassifySimpleAgg(fusion->aggregates[ai], fusion->count_star[ai]);
    if (!kind.has_value()) {
      return std::optional<Relation>{};
    }
    agg_kinds[ai] = *kind;
    if (fusion->count_star[ai]) {
      agg_refs[ai].is_count_star = true;
      continue;
    }
    const Expression& child = fusion->aggregates[ai]->Child();
    if (child->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    auto resolved = resolve_to_ar_col(child->AsColumnValue().GetColumnName());
    if (!resolved.has_value()) {
      return std::optional<Relation>{};
    }
    agg_refs[ai] =
        AggColRef{.is_count_star = false,
                  .ar = resolved->first,
                  .col = resolved->second,
                  .eq_cls = eq_class_of(resolved->first, resolved->second)};
  }

  // Check SELECT and HAVING ungrouped columns: must all resolve to a GROUP BY
  // column or an equivalent column in the same equivalence class.
  const auto select_having_col_ok = [&](const ColumnName& cn) -> bool {
    auto res = resolve_to_ar_col(cn);
    if (!res.has_value()) {
      return false;
    }
    const auto ec = eq_class_of(res->first, res->second);
    return std::ranges::any_of(gk_refs, [&](const GroupKeyRef& g) {
      if (!g.is_col) {
        return false;
      }
      if (g.orig_ar == res->first && g.orig_col == res->second) {
        return true;
      }
      return ec.has_value() && g.eq_cls.has_value() && *ec == *g.eq_cls;
    });
  };
  if (fusion->having &&
      !AllNonAggColumnsAllowed(fusion->having, select_having_col_ok)) {
    return std::optional<Relation>{};
  }
  for (const Expression& se : fusion->select_items) {
    if (!AllNonAggColumnsAllowed(se, select_having_col_ok)) {
      return std::optional<Relation>{};
    }
  }

  // Pick best root active relation `R_root`:
  // Every GROUP BY key must map onto `R_root` (directly or via eq_class #12),
  // AND every aggregate must either map onto `R_root` or belong to a DIRECT
  // relation child of an eq-class attached to `R_root` (#11).
  // Among valid roots, pick the one with the SMALLEST TotalRows() (or fewest
  // value branches), e.g., `pl` (200 rows) in L1, `k` (2K) in J4, `u` (5K) in
  // C2!
  std::optional<size_t> chosen_root;
  size_t best_root_rows = std::numeric_limits<size_t>::max();
  auto try_choose_root = [&](bool ignore_group_keys) {
    for (size_t cand_root = 0; cand_root < n_active; ++cand_root) {
      auto eq_col_on_ar = [&](size_t ec, size_t ar) -> std::optional<slot_t> {
        for (const auto& [m_ar, m_col] : eq_classes[ec].members) {
          if (m_ar == ar) {
            return m_col;
          }
        }
        return std::nullopt;
      };
      bool ok = true;
      if (!ignore_group_keys) {
        for (const GroupKeyRef& g : gk_refs) {
          if (g.orig_ar != cand_root &&
              (!g.eq_cls.has_value() || !eq_col_on_ar(*g.eq_cls, cand_root))) {
            ok = false;
            break;
          }
        }
      }
      if (!ok) {
        continue;
      }

      // Identify direct neighbor relations of `cand_root` in the join tree
      // (those sharing any eq-class node adjacent to `cand_root`).
      std::unordered_set<size_t> direct_children;
      for (const size_t ec_node : b_adj[cand_root]) {
        const size_t ec = ec_node - n_active;
        for (const auto& [m_ar, _] : eq_classes[ec].members) {
          if (m_ar != cand_root) {
            direct_children.insert(m_ar);
          }
        }
      }
      for (const AggColRef& ar_ref : agg_refs) {
        if (ar_ref.is_count_star) {
          continue;
        }
        if (ar_ref.ar == cand_root) {
          continue;
        }
        if (ar_ref.eq_cls.has_value() &&
            eq_col_on_ar(*ar_ref.eq_cls, cand_root)) {
          continue;  // substituted onto cand_root!
        }
        if (!direct_children.contains(ar_ref.ar)) {
          ok = false;
          break;
        }
      }
      if (!ok) {
        continue;
      }
      const size_t cand_rows = relations[active_rels[cand_root]].TotalRows();
      if (cand_rows < best_root_rows) {
        best_root_rows = cand_rows;
        chosen_root = cand_root;
      }
    }
  };
  try_choose_root(/*ignore_group_keys=*/false);
  bool all_const_gkeys = false;
  if (!chosen_root.has_value() && !gk_refs.empty()) {
    // If every GROUP BY key is constant across its owning relation (e.g.
    // `WHERE n.gender = 'F' ... GROUP BY n.gender` in JOB J3), any hub
    // relation can serve as root and accumulate into a single scalar group.
    bool every_const = true;
    for (GroupKeyRef& g : gk_refs) {
      const Relation& grel = relations[active_rels[g.orig_ar]];
      if (grel.TotalRows() == 0) {
        every_const = false;
        break;
      }
      bool saw = false;
      bool uniform = true;
      Value first_val;
      Value scratch_val;
      if (grel.HasColumnarOnly()) {
        const auto& chunks = grel.columnar->chunks;
        // First grab the first non-empty chunk's first value.
        for (const ColumnarChunk& ch : chunks) {
          if (ch.rows == 0) {
            continue;
          }
          ReadColValueOrRow(&ch, nullptr, 0, g.orig_col, &first_val);
          if (first_val.IsNull() || first_val.IsCaseInsensitive() ||
              first_val.IsInterval()) {
            uniform = false;
          } else {
            if (first_val.type == ValueType::kVarChar &&
                first_val.owned_data.empty() &&
                !first_val.value.varchar_value.empty()) {
              first_val.owned_data.assign(first_val.value.varchar_value);
              first_val.value.varchar_value = first_val.owned_data;
            }
            saw = true;
          }
          break;
        }
        if (saw && uniform) {
          const auto check_chunk = [&](const ColumnarChunk& ch) -> bool {
            if (ch.rows == 0) {
              return true;
            }
            const ColumnarColumn& col = ch.columns[g.orig_col];
            if (col.encoding == ColumnarColumn::Encoding::kConstant) {
              Value v;
              ReadColValueOrRow(&ch, nullptr, 0, g.orig_col, &v);
              return !v.IsNull() && !v.IsCaseInsensitive() && !v.IsInterval() &&
                     (v == first_val);
            }
            Value tmp;
            for (size_t ri = 0; ri < ch.rows; ++ri) {
              ReadColValueOrRow(&ch, nullptr, ri, g.orig_col, &tmp);
              if (tmp.IsNull() || tmp.IsCaseInsensitive() || tmp.IsInterval() ||
                  !(tmp == first_val)) {
                return false;
              }
            }
            return true;
          };
          const size_t nchunks = chunks.size();
          const size_t ck_workers =
              (nchunks >= 2 && grel.TotalRows() >= 65536)
                  ? std::min<size_t>(
                        ParallelWorkerCount(grel.TotalRows() / 32768), nchunks)
                  : 1;
          if (ck_workers <= 1) {
            for (size_t ci = 0; ci < nchunks; ++ci) {
              if (!check_chunk(chunks[ci])) {
                uniform = false;
                break;
              }
            }
          } else {
            std::atomic<bool> ok{true};
            RETURN_IF_FAIL(RunParallelTasks(ck_workers, [&](size_t w) {
              const size_t cb = (nchunks * w) / ck_workers;
              const size_t ce = (nchunks * (w + 1)) / ck_workers;
              for (size_t ci = cb;
                   ci < ce && ok.load(std::memory_order_relaxed); ++ci) {
                if (!check_chunk(chunks[ci])) {
                  ok.store(false, std::memory_order_relaxed);
                  return;
                }
              }
            }));
            uniform = ok.load(std::memory_order_relaxed);
          }
        }
      } else {
        ForEachRelationEntry(
            grel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
              ReadColValueOrRow(chunk, r, ri, g.orig_col, &scratch_val);
              if (scratch_val.IsNull() || scratch_val.IsCaseInsensitive() ||
                  scratch_val.IsInterval() ||
                  (saw && !(scratch_val == first_val))) {
                uniform = false;
                return false;
              }
              if (!saw) {
                first_val = scratch_val;
                if (first_val.type == ValueType::kVarChar &&
                    first_val.owned_data.empty() &&
                    !first_val.value.varchar_value.empty()) {
                  first_val.owned_data.assign(first_val.value.varchar_value);
                  first_val.value.varchar_value = first_val.owned_data;
                }
                saw = true;
              }
              return true;
            });
      }
      if (!saw || !uniform) {
        every_const = false;
        break;
      }
      g.is_const = true;
      g.const_val = std::move(first_val);
    }
    if (every_const) {
      all_const_gkeys = true;
      try_choose_root(/*ignore_group_keys=*/true);
    }
  }
  if (!chosen_root.has_value()) {
    return std::optional<Relation>{};
  }
  const size_t root_ar = *chosen_root;

  // Map each GROUP BY key onto `root_ar` (using eq-class substitution #12!).
  std::vector<slot_t> root_group_cols(gk_refs.size());
  if (!all_const_gkeys) {
    for (size_t k = 0; k < gk_refs.size(); ++k) {
      if (gk_refs[k].orig_ar == root_ar) {
        root_group_cols[k] = gk_refs[k].orig_col;
      } else {
        for (const auto& [m_ar, m_col] :
             eq_classes[*gk_refs[k].eq_cls].members) {
          if (m_ar == root_ar) {
            root_group_cols[k] = m_col;
            break;
          }
        }
      }
    }
  }

  // Assign each aggregate as root-owned or direct-child-owned.
  std::vector<bool> agg_is_root(agg_refs.size(), true);
  std::vector<slot_t> agg_root_col(agg_refs.size(), 0);
  // direct child ar -> list of agg indices it owns.
  std::unordered_map<size_t, std::vector<size_t>> child_owned_aggs;
  for (size_t ai = 0; ai < agg_refs.size(); ++ai) {
    if (agg_refs[ai].is_count_star) {
      continue;
    }
    if (agg_refs[ai].ar == root_ar) {
      agg_root_col[ai] = agg_refs[ai].col;
      continue;
    }
    if (agg_refs[ai].eq_cls.has_value()) {
      bool mapped = false;
      for (const auto& [m_ar, m_col] :
           eq_classes[*agg_refs[ai].eq_cls].members) {
        if (m_ar == root_ar) {
          agg_root_col[ai] = m_col;
          mapped = true;
          break;
        }
      }
      if (mapped) {
        continue;
      }
    }
    agg_is_root[ai] = false;
    child_owned_aggs[agg_refs[ai].ar].push_back(ai);
  }

  // Build rooted bipartite tree from `root_ar`.
  // Relation node `ar` has parent eq-class `parent_eq[ar]` (`SIZE_MAX` for
  // root_ar), and child eq-classes -> child relation nodes `rel_children[ar]`:
  // Each child of `ar` is `{child_ar, parent_col_on_ar, child_join_col, ec}`.
  struct TreeChildLink {
    size_t child_ar{0};
    slot_t parent_col{0};
    slot_t child_col{0};
    size_t ec{0};
  };
  std::vector<std::vector<TreeChildLink>> tree_children(n_active);
  std::vector<size_t> post_order;
  post_order.reserve(n_active);
  {
    std::vector<int> b_parent(b_nodes, -1);
    std::vector<size_t> bfs;
    bfs.push_back(root_ar);
    b_parent[root_ar] = static_cast<int>(root_ar);
    for (size_t bi = 0; bi < bfs.size(); ++bi) {
      const size_t u = bfs[bi];
      for (const size_t v : b_adj[u]) {
        if (b_parent[v] >= 0) {
          continue;
        }
        b_parent[v] = static_cast<int>(u);
        bfs.push_back(v);
      }
    }
    for (size_t ar = 0; ar < n_active; ++ar) {
      if (ar == root_ar) {
        continue;
      }
      const auto ec_node = static_cast<size_t>(b_parent[ar]);
      const size_t ec = ec_node - n_active;
      const auto p_ar = static_cast<size_t>(b_parent[ec_node]);
      slot_t p_col = 0, c_col = 0;
      for (const auto& [m_ar, m_col] : eq_classes[ec].members) {
        if (m_ar == p_ar) {
          p_col = m_col;
        }
        if (m_ar == ar) {
          c_col = m_col;
        }
      }
      tree_children[p_ar].push_back(TreeChildLink{
          .child_ar = ar, .parent_col = p_col, .child_col = c_col, .ec = ec});
    }
    for (size_t i = bfs.size(); i-- > 0;) {
      if (bfs[i] < n_active) {
        post_order.push_back(bfs[i]);
      }
    }
  }

  // Summary storage per non-root relation `ar`: maps non-null parent-join key
  // -> (weight_sum, optionally value_aggs).
  struct DenseIntSumSlot {
    uint64_t row_count{0};
    uint64_t agg_count{0};
    platform::Int128 sum_i128{0};
    platform::Int128 pos_i128{0};
    platform::Int128 neg_i128{0};
  };
  struct SubtreeSummary {
    ValueType key_type{ValueType::kInt64};
    bool is_int{true};
    bool use_dense{false};
    bool use_dense_counts_only{false};
    bool use_dense_int_agg{false};
    bool has_any_entry{false};
    int64_t dense_min{0};
    std::vector<uint32_t> dense_slots;
    std::vector<uint64_t> dense_counts;
    std::vector<DenseIntSumSlot> dense_int_aggs;
    FlatIntKeyMap<uint32_t> int_map;
    bool use_pack7{false};
    std::unordered_map<uint64_t, uint32_t> pack7_map;
    TransparentStringSlotMap str_map;
    std::vector<uint64_t> counts;
    std::vector<size_t> owned_aggs;        // global agg indices
    std::vector<AggSlotState> agg_states;  // [sid * owned_aggs.size() + k]

    [[gnu::always_inline]] void LookupInt(int64_t kv, bool* found,
                                          uint64_t* w_out,
                                          uint32_t* sid_out) const noexcept {
      *found = false;
      *w_out = 0;
      if (use_dense_counts_only) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_min);
        if (off < dense_counts.size()) {
          const uint64_t w = dense_counts[off];
          if (w > 0) {
            *sid_out = static_cast<uint32_t>(off);
            *w_out = w;
            *found = true;
          }
        }
        return;
      }
      if (use_dense_int_agg) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_min);
        if (off < dense_int_aggs.size()) {
          const uint64_t w = dense_int_aggs[off].row_count;
          if (w > 0) {
            *sid_out = static_cast<uint32_t>(off);
            *w_out = w;
            *found = true;
          }
        }
        return;
      }
      if (use_dense) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_min);
        if (off < dense_slots.size() && dense_slots[off] != kAbsentSlot) {
          *sid_out = dense_slots[off];
          *w_out = counts[*sid_out];
          *found = *w_out > 0;
        }
        return;
      }
      if (const uint32_t* s = int_map.Find(kv)) {
        *sid_out = *s;
        *w_out = counts[*sid_out];
        *found = *w_out > 0;
      }
    }

    void Lookup(const ColumnarChunk* chunk, const Row* p_row, size_t r_idx,
                slot_t p_col, Value* key_str_tmp, bool* found, uint64_t* w_out,
                uint32_t* sid_out, bool* bad) const noexcept {
      *found = false;
      *w_out = 0;
      if (is_int) {
        int64_t kv = 0;
        if (!ReadIntKeyFromEntry(chunk, p_row, r_idx, p_col, key_type, &kv,
                                 bad)) {
          return;
        }
        LookupInt(kv, found, w_out, sid_out);
        return;
      }
      std::string_view sv;
      if (!ReadStringKeyFromEntry(chunk, p_row, r_idx, p_col, &sv, key_str_tmp,
                                  bad)) {
        return;
      }
      if (use_pack7) {
        auto p7 = PackShortString7(sv);
        if (!p7) {
          return;
        }
        auto it = pack7_map.find(*p7);
        if (it != pack7_map.end()) {
          *sid_out = it->second;
          *w_out = counts[*sid_out];
          *found = *w_out > 0;
        }
        return;
      }
      auto it = str_map.find(sv);
      if (it != str_map.end()) {
        *sid_out = it->second;
        *w_out = counts[*sid_out];
        *found = *w_out > 0;
      }
    }
  };
  std::vector<SubtreeSummary> summaries(n_active);
  // Parent join column in `ar` when `ar != root_ar`.
  std::vector<slot_t> rel_parent_col(n_active, 0);
  std::vector<ValueType> rel_parent_key_type(n_active, ValueType::kInt64);
  for (size_t p_ar = 0; p_ar < n_active; ++p_ar) {
    for (const TreeChildLink& lnk : tree_children[p_ar]) {
      rel_parent_col[lnk.child_ar] = lnk.child_col;
      rel_parent_key_type[lnk.child_ar] = eq_classes[lnk.ec].type;
    }
  }

  // Group non-root active relations by tree depth (deepest first) so sibling
  // independent subtrees (e.g. both `posts` aliases in STATS-CEB C3 or
  // `comments`/`votes` in C1) build their SubtreeSummary in parallel.
  std::vector<size_t> ar_depth(n_active, 0);
  size_t max_depth = 0;
  {
    std::queue<size_t> dq;
    dq.push(root_ar);
    while (!dq.empty()) {
      const size_t u = dq.front();
      dq.pop();
      for (const TreeChildLink& lnk : tree_children[u]) {
        ar_depth[lnk.child_ar] = ar_depth[u] + 1;
        max_depth = std::max(max_depth, ar_depth[lnk.child_ar]);
        dq.push(lnk.child_ar);
      }
    }
  }
  std::vector<std::vector<size_t>> depth_levels(max_depth + 1);
  for (const size_t ar : post_order) {
    if (ar != root_ar) {
      depth_levels[ar_depth[ar]].push_back(ar);
    }
  }

  uint64_t total_comparisons = 0;

  // Build one non-root relation's SubtreeSummary (thread-safe across sibling
  // relations at the same tree depth).
  auto build_one_summary = [&](size_t ar, bool allow_inner_parallel,
                               uint64_t* comparisons_out) -> bool {
    const Relation& rel = relations[active_rels[ar]];
    SubtreeSummary& sum = summaries[ar];
    sum.key_type = rel_parent_key_type[ar];
    sum.is_int =
        (sum.key_type == ValueType::kInt64 || sum.key_type == ValueType::kDate);
    sum.use_pack7 = !sum.is_int;
    if (auto it = child_owned_aggs.find(ar); it != child_owned_aggs.end()) {
      sum.owned_aggs = it->second;
    }
    const size_t n_owned = sum.owned_aggs.size();
    const slot_t up_col = rel_parent_col[ar];
    const auto& children = tree_children[ar];

    uint64_t span = 0;
    if (sum.is_int && rel.TotalRows() > 0) {
      int64_t bmin = std::numeric_limits<int64_t>::max();
      int64_t bmax = std::numeric_limits<int64_t>::min();
      bool bad = false;
      if (rel.HasColumnarOnly()) {
        const auto& chunks = rel.columnar->chunks;
        const size_t nchunks = chunks.size();
        const size_t mm_workers =
            (allow_inner_parallel && rel.TotalRows() >= 65536 && nchunks >= 2)
                ? std::min<size_t>(ParallelWorkerCount(rel.TotalRows() / 32768),
                                   nchunks)
                : 1;
        auto scan_minmax_range = [&](size_t c_begin, size_t c_end,
                                     int64_t* out_min,
                                     int64_t* out_max) -> bool {
          int64_t lmin = std::numeric_limits<int64_t>::max();
          int64_t lmax = std::numeric_limits<int64_t>::min();
          bool lbad = false;
          std::vector<int64_t> key_scratch;
          std::vector<uint8_t> null_scratch;
          for (size_t chi = c_begin; chi < c_end; ++chi) {
            const ColumnarChunk& chunk = chunks[chi];
            if (chunk.rows == 0) {
              continue;
            }
            const DecodedIntColumnView kv_view =
                DecodeIntColumnChunk(chunk.columns[up_col], chunk.rows,
                                     sum.key_type, &key_scratch, &null_scratch);
            if (kv_view.ok) {
              if (kv_view.all_null) {
                continue;
              }
              if (kv_view.is_const) {
                lmin = std::min(lmin, kv_view.const_val);
                lmax = std::max(lmax, kv_view.const_val);
              } else if (kv_view.nulls == nullptr) {
                const int64_t* vals = kv_view.values;
                for (size_t ri = 0; ri < chunk.rows; ++ri) {
                  const int64_t v = vals[ri];
                  lmin = std::min(v, lmin);
                  lmax = std::max(v, lmax);
                }
              } else {
                const int64_t* vals = kv_view.values;
                const uint8_t* nulls = kv_view.nulls;
                for (size_t ri = 0; ri < chunk.rows; ++ri) {
                  if (nulls[ri] == 0) {
                    const int64_t v = vals[ri];
                    lmin = std::min(v, lmin);
                    lmax = std::max(v, lmax);
                  }
                }
              }
            } else {
              for (size_t ri = 0; ri < chunk.rows; ++ri) {
                int64_t kv = 0;
                if (ReadIntKeyFromEntry(&chunk, nullptr, ri, up_col,
                                        sum.key_type, &kv, &lbad)) {
                  lmin = std::min(kv, lmin);
                  lmax = std::max(kv, lmax);
                }
                if (lbad) {
                  return false;
                }
              }
            }
          }
          *out_min = lmin;
          *out_max = lmax;
          return true;
        };
        if (mm_workers <= 1) {
          if (!scan_minmax_range(0, nchunks, &bmin, &bmax)) {
            return false;
          }
        } else {
          std::vector<int64_t> w_min(mm_workers,
                                     std::numeric_limits<int64_t>::max());
          std::vector<int64_t> w_max(mm_workers,
                                     std::numeric_limits<int64_t>::min());
          std::vector<uint8_t> w_ok(mm_workers, 0);
          const Status pst = RunParallelTasks(mm_workers, [&](size_t w) {
            const size_t cb = (nchunks * w) / mm_workers;
            const size_t ce = (nchunks * (w + 1)) / mm_workers;
            w_ok[w] = scan_minmax_range(cb, ce, &w_min[w], &w_max[w]) ? 1U : 0U;
          });
          if (!pst.ok()) {
            return false;
          }
          for (size_t w = 0; w < mm_workers; ++w) {
            if (w_ok[w] == 0U) {
              return false;
            }
            bmin = std::min(bmin, w_min[w]);
            bmax = std::max(bmax, w_max[w]);
          }
        }
      } else {
        ForEachRelationEntry(
            rel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
              int64_t kv = 0;
              if (ReadIntKeyFromEntry(chunk, r, ri, up_col, sum.key_type, &kv,
                                      &bad)) {
                bmin = std::min(bmin, kv);
                bmax = std::max(bmax, kv);
              }
              return !bad;
            });
      }
      if (bad) {
        return false;
      }
      if (bmin <= bmax) {
        span = static_cast<uint64_t>(bmax) - static_cast<uint64_t>(bmin) + 1ULL;
        const size_t dense_cap = Relation::HasAmpleMemoryBudget()
                                     ? (16ULL * 1024ULL * 1024ULL)
                                     : (4ULL * 1024ULL * 1024ULL);
        const size_t dense_mult =
            Relation::HasAmpleMemoryBudget() ? 16ULL : 4ULL;
        const size_t max_dense_span = std::min<size_t>(
            dense_cap,
            std::max<size_t>(kMaxDenseKeySpan, rel.TotalRows() * dense_mult));
        if (span > 0 && span <= max_dense_span) {
          sum.use_dense = true;
          sum.dense_min = bmin;
        }
      }
    }

    // Fast path 1: dense count-only leaf (no owned aggregates, no children).
    if (sum.use_dense && n_owned == 0 && children.empty() &&
        rel.HasColumnarOnly()) {
      sum.use_dense_counts_only = true;
      sum.dense_counts.assign(static_cast<size_t>(span), 0);
      const auto dmin = static_cast<uint64_t>(sum.dense_min);
      const auto& chunks = rel.columnar->chunks;
      const size_t nchunks = chunks.size();
      const size_t leaf_workers =
          (allow_inner_parallel && rel.TotalRows() >= 65536 && nchunks >= 2)
              ? std::min<size_t>(ParallelWorkerCount(rel.TotalRows() / 32768),
                                 nchunks)
              : 1;
      auto run_leaf_range = [&](size_t c_begin, size_t c_end,
                                uint64_t* __restrict__ dc, bool use_atomic,
                                uint64_t* local_cnt_out) -> bool {
        uint64_t local_cnt = 0;
        bool bad = false;
        std::vector<int64_t> key_scratch;
        std::vector<uint8_t> null_scratch;
        const auto add_count = [&](size_t off, uint64_t delta) noexcept {
          if (use_atomic) {
            std::atomic_ref<uint64_t>(dc[off]).fetch_add(
                delta, std::memory_order_relaxed);
          } else {
            dc[off] += delta;
          }
        };
        for (size_t chi = c_begin; chi < c_end; ++chi) {
          const ColumnarChunk& chunk = chunks[chi];
          if (chunk.rows == 0) {
            continue;
          }
          const DecodedIntColumnView kv_view =
              DecodeIntColumnChunk(chunk.columns[up_col], chunk.rows,
                                   sum.key_type, &key_scratch, &null_scratch);
          if (kv_view.ok) {
            if (kv_view.all_null) {
              continue;
            }
            if (kv_view.is_const) {
              const auto off = static_cast<size_t>(
                  static_cast<uint64_t>(kv_view.const_val) - dmin);
              add_count(off, chunk.rows);
              local_cnt += chunk.rows;
            } else if (kv_view.nulls == nullptr) {
              const int64_t* vals = kv_view.values;
              if (use_atomic) {
                for (size_t ri = 0; ri < chunk.rows; ++ri) {
                  std::atomic_ref<uint64_t>(
                      dc[static_cast<size_t>(static_cast<uint64_t>(vals[ri]) -
                                             dmin)])
                      .fetch_add(1ULL, std::memory_order_relaxed);
                }
              } else {
                for (size_t ri = 0; ri < chunk.rows; ++ri) {
                  ++dc[static_cast<size_t>(static_cast<uint64_t>(vals[ri]) -
                                           dmin)];
                }
              }
              local_cnt += chunk.rows;
            } else {
              const int64_t* vals = kv_view.values;
              const uint8_t* nulls = kv_view.nulls;
              for (size_t ri = 0; ri < chunk.rows; ++ri) {
                if (nulls[ri] == 0) {
                  add_count(static_cast<size_t>(
                                static_cast<uint64_t>(vals[ri]) - dmin),
                            1ULL);
                  ++local_cnt;
                }
              }
            }
          } else {
            for (size_t ri = 0; ri < chunk.rows; ++ri) {
              int64_t kv = 0;
              if (ReadIntKeyFromEntry(&chunk, nullptr, ri, up_col, sum.key_type,
                                      &kv, &bad)) {
                add_count(static_cast<size_t>(static_cast<uint64_t>(kv) - dmin),
                          1ULL);
                ++local_cnt;
              }
              if (bad) {
                return false;
              }
            }
          }
        }
        *local_cnt_out = local_cnt;
        return true;
      };
      uint64_t total_local = 0;
      if (leaf_workers <= 1) {
        if (!run_leaf_range(0, nchunks, sum.dense_counts.data(),
                            /*use_atomic=*/false, &total_local)) {
          return false;
        }
      } else if (span > 65536ULL) {
        std::vector<uint8_t> w_ok(leaf_workers, 0);
        std::vector<uint64_t> w_cnt(leaf_workers, 0);
        const Status pst = RunParallelTasks(leaf_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / leaf_workers;
          const size_t ce = (nchunks * (w + 1)) / leaf_workers;
          w_ok[w] = run_leaf_range(cb, ce, sum.dense_counts.data(),
                                   /*use_atomic=*/true, &w_cnt[w])
                        ? 1U
                        : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < leaf_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
      } else {
        std::vector<std::vector<uint64_t>> w_dc(leaf_workers);
        std::vector<uint8_t> w_ok(leaf_workers, 0);
        std::vector<uint64_t> w_cnt(leaf_workers, 0);
        const Status pst = RunParallelTasks(leaf_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / leaf_workers;
          const size_t ce = (nchunks * (w + 1)) / leaf_workers;
          uint64_t* target_dc = nullptr;
          if (w == 0) {
            target_dc = sum.dense_counts.data();
          } else {
            w_dc[w].assign(static_cast<size_t>(span), 0);
            target_dc = w_dc[w].data();
          }
          w_ok[w] =
              run_leaf_range(cb, ce, target_dc, /*use_atomic=*/false, &w_cnt[w])
                  ? 1U
                  : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < leaf_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
        uint64_t* dst = sum.dense_counts.data();
        for (size_t w = 1; w < leaf_workers; ++w) {
          const uint64_t* src = w_dc[w].data();
          for (size_t i = 0; i < static_cast<size_t>(span); ++i) {
            dst[i] += src[i];
          }
        }
      }
      sum.has_any_entry = (total_local > 0);
      *comparisons_out = total_local;
      return true;
    }

    // Fast path 1b: dense count-only single-child chain node (no owned
    // aggregates, 1 INT64/DATE child, e.g. `comments` and `posts` in STATS-CEB
    // C2). Decodes both parent-join key and child-join key per chunk and folds
    // child weights directly into `dense_counts`.
    if (sum.use_dense && n_owned == 0 && children.size() == 1 &&
        summaries[children[0].child_ar].is_int && rel.HasColumnarOnly()) {
      const TreeChildLink& ch = children[0];
      const SubtreeSummary& ch_sum = summaries[ch.child_ar];
      sum.use_dense_counts_only = true;
      sum.dense_counts.assign(static_cast<size_t>(span), 0);
      const auto dmin = static_cast<uint64_t>(sum.dense_min);
      const auto& chunks = rel.columnar->chunks;
      const size_t nchunks = chunks.size();
      const size_t inner_workers =
          (allow_inner_parallel && rel.TotalRows() >= 65536 && nchunks >= 2)
              ? std::min<size_t>(ParallelWorkerCount(rel.TotalRows() / 32768),
                                 nchunks)
              : 1;
      auto run_chain_range = [&](size_t c_begin, size_t c_end,
                                 uint64_t* __restrict__ dc, bool use_atomic,
                                 uint64_t* local_cnt_out) -> bool {
        uint64_t local_cnt = 0;
        bool bad = false;
        std::vector<int64_t> up_scratch;
        std::vector<uint8_t> up_null_scratch;
        std::vector<int64_t> ch_scratch;
        std::vector<uint8_t> ch_null_scratch;
        const auto add_weight = [&](size_t off, uint64_t cw) noexcept -> bool {
          if (use_atomic) {
            const uint64_t prev = std::atomic_ref<uint64_t>(dc[off]).fetch_add(
                cw, std::memory_order_relaxed);
            return prev <= std::numeric_limits<uint64_t>::max() - cw;
          }
          uint64_t next_cnt = 0;
          if (__builtin_add_overflow(dc[off], cw, &next_cnt)) [[unlikely]] {
            return false;
          }
          dc[off] = next_cnt;
          return true;
        };
        for (size_t chi = c_begin; chi < c_end; ++chi) {
          const ColumnarChunk& chunk = chunks[chi];
          if (chunk.rows == 0) {
            continue;
          }
          const DecodedIntColumnView up_view =
              DecodeIntColumnChunk(chunk.columns[up_col], chunk.rows,
                                   sum.key_type, &up_scratch, &up_null_scratch);
          const DecodedIntColumnView ch_view = DecodeIntColumnChunk(
              chunk.columns[ch.parent_col], chunk.rows, ch_sum.key_type,
              &ch_scratch, &ch_null_scratch);
          if (up_view.ok && ch_view.ok) {
            if (up_view.all_null || ch_view.all_null) {
              continue;
            }
            if (!up_view.is_const && up_view.nulls == nullptr &&
                !ch_view.is_const && ch_view.nulls == nullptr) {
              const int64_t* uvals = up_view.values;
              const int64_t* cvals = ch_view.values;
              for (size_t ri = 0; ri < chunk.rows; ++ri) {
                bool found = false;
                uint64_t cw = 0;
                uint32_t dummy_sid = 0;
                ch_sum.LookupInt(cvals[ri], &found, &cw, &dummy_sid);
                if (!found || cw == 0) {
                  continue;
                }
                const auto off = static_cast<size_t>(
                    static_cast<uint64_t>(uvals[ri]) - dmin);
                if (!add_weight(off, cw)) [[unlikely]] {
                  return false;
                }
                ++local_cnt;
              }
            } else {
              for (size_t ri = 0; ri < chunk.rows; ++ri) {
                if ((up_view.nulls != nullptr && up_view.nulls[ri] != 0) ||
                    (ch_view.nulls != nullptr && ch_view.nulls[ri] != 0)) {
                  continue;
                }
                const int64_t ckv =
                    ch_view.is_const ? ch_view.const_val : ch_view.values[ri];
                bool found = false;
                uint64_t cw = 0;
                uint32_t dummy_sid = 0;
                ch_sum.LookupInt(ckv, &found, &cw, &dummy_sid);
                if (!found || cw == 0) {
                  continue;
                }
                const int64_t ukv =
                    up_view.is_const ? up_view.const_val : up_view.values[ri];
                const auto off =
                    static_cast<size_t>(static_cast<uint64_t>(ukv) - dmin);
                if (!add_weight(off, cw)) [[unlikely]] {
                  return false;
                }
                ++local_cnt;
              }
            }
          } else {
            for (size_t ri = 0; ri < chunk.rows; ++ri) {
              int64_t ckv = 0;
              if (!ReadIntKeyFromEntry(&chunk, nullptr, ri, ch.parent_col,
                                       ch_sum.key_type, &ckv, &bad)) {
                if (bad) {
                  return false;
                }
                continue;
              }
              bool found = false;
              uint64_t cw = 0;
              uint32_t dummy_sid = 0;
              ch_sum.LookupInt(ckv, &found, &cw, &dummy_sid);
              if (!found || cw == 0) {
                continue;
              }
              int64_t ukv = 0;
              if (!ReadIntKeyFromEntry(&chunk, nullptr, ri, up_col,
                                       sum.key_type, &ukv, &bad)) {
                if (bad) {
                  return false;
                }
                continue;
              }
              const auto off =
                  static_cast<size_t>(static_cast<uint64_t>(ukv) - dmin);
              if (!add_weight(off, cw)) [[unlikely]] {
                return false;
              }
              ++local_cnt;
            }
          }
        }
        *local_cnt_out = local_cnt;
        return true;
      };
      uint64_t total_local = 0;
      if (inner_workers <= 1) {
        if (!run_chain_range(0, nchunks, sum.dense_counts.data(),
                             /*use_atomic=*/false, &total_local)) {
          return false;
        }
      } else if (span > 65536ULL) {
        std::vector<uint8_t> w_ok(inner_workers, 0);
        std::vector<uint64_t> w_cnt(inner_workers, 0);
        const Status pst = RunParallelTasks(inner_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / inner_workers;
          const size_t ce = (nchunks * (w + 1)) / inner_workers;
          w_ok[w] = run_chain_range(cb, ce, sum.dense_counts.data(),
                                    /*use_atomic=*/true, &w_cnt[w])
                        ? 1U
                        : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < inner_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
      } else {
        std::vector<std::vector<uint64_t>> w_dc(inner_workers);
        std::vector<uint8_t> w_ok(inner_workers, 0);
        std::vector<uint64_t> w_cnt(inner_workers, 0);
        const Status pst = RunParallelTasks(inner_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / inner_workers;
          const size_t ce = (nchunks * (w + 1)) / inner_workers;
          uint64_t* target_dc = nullptr;
          if (w == 0) {
            target_dc = sum.dense_counts.data();
          } else {
            w_dc[w].assign(static_cast<size_t>(span), 0);
            target_dc = w_dc[w].data();
          }
          w_ok[w] = run_chain_range(cb, ce, target_dc, /*use_atomic=*/false,
                                    &w_cnt[w])
                        ? 1U
                        : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < inner_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
        uint64_t* __restrict__ dst = sum.dense_counts.data();
        const auto span_sz = static_cast<size_t>(span);
        for (size_t w = 1; w < inner_workers; ++w) {
          const uint64_t* __restrict__ src = w_dc[w].data();
          for (size_t i = 0; i < span_sz; ++i) {
            if (src[i] == 0) {
              continue;
            }
            uint64_t next_cnt = 0;
            if (__builtin_add_overflow(dst[i], src[i], &next_cnt))
                [[unlikely]] {
              return false;
            }
            dst[i] = next_cnt;
          }
        }
      }
      sum.has_any_entry = (total_local > 0);
      *comparisons_out = total_local;
      return true;
    }

    bool all_children_int = true;
    for (const TreeChildLink& ch : children) {
      if (!summaries[ch.child_ar].is_int) {
        all_children_int = false;
        break;
      }
    }

    // Fast path 1c: dense count-only multi-child node (e.g. `movie_companies`
    // joining `company_name` + `company_type` in JOB J1). Decodes parent-join
    // key and all child-join keys once per chunk and accumulates weights in
    // parallel.
    if (sum.use_dense && n_owned == 0 && children.size() >= 2 &&
        all_children_int && rel.HasColumnarOnly()) {
      sum.use_dense_counts_only = true;
      sum.dense_counts.assign(static_cast<size_t>(span), 0);
      const auto dmin = static_cast<uint64_t>(sum.dense_min);
      const auto& chunks = rel.columnar->chunks;
      const size_t nchunks = chunks.size();
      const size_t nch = children.size();
      const size_t inner_workers =
          (allow_inner_parallel && rel.TotalRows() >= 65536 && nchunks >= 2)
              ? std::min<size_t>(ParallelWorkerCount(rel.TotalRows() / 32768),
                                 nchunks)
              : 1;
      auto run_multi_range = [&](size_t c_begin, size_t c_end,
                                 uint64_t* __restrict__ dc, bool use_atomic,
                                 uint64_t* local_cnt_out) -> bool {
        uint64_t local_cnt = 0;
        bool bad = false;
        std::vector<int64_t> up_scratch;
        std::vector<uint8_t> up_null_scratch;
        std::vector<std::vector<int64_t>> ch_scratches(nch);
        std::vector<std::vector<uint8_t>> ch_null_scratches(nch);
        std::vector<DecodedIntColumnView> ch_views(nch);
        const auto add_weight = [&](size_t off, uint64_t cw) noexcept -> bool {
          if (use_atomic) {
            const uint64_t prev = std::atomic_ref<uint64_t>(dc[off]).fetch_add(
                cw, std::memory_order_relaxed);
            return prev <= std::numeric_limits<uint64_t>::max() - cw;
          }
          uint64_t next_cnt = 0;
          if (__builtin_add_overflow(dc[off], cw, &next_cnt)) [[unlikely]] {
            return false;
          }
          dc[off] = next_cnt;
          return true;
        };
        for (size_t chi = c_begin; chi < c_end; ++chi) {
          const ColumnarChunk& chunk = chunks[chi];
          if (chunk.rows == 0) {
            continue;
          }
          const DecodedIntColumnView up_view =
              DecodeIntColumnChunk(chunk.columns[up_col], chunk.rows,
                                   sum.key_type, &up_scratch, &up_null_scratch);
          bool all_dec = up_view.ok;
          bool any_all_null = up_view.ok && up_view.all_null;
          if (all_dec && !any_all_null) {
            for (size_t ci = 0; ci < nch; ++ci) {
              ch_views[ci] = DecodeIntColumnChunk(
                  chunk.columns[children[ci].parent_col], chunk.rows,
                  summaries[children[ci].child_ar].key_type, &ch_scratches[ci],
                  &ch_null_scratches[ci]);
              if (!ch_views[ci].ok) {
                all_dec = false;
                break;
              }
              if (ch_views[ci].all_null) {
                any_all_null = true;
                break;
              }
            }
          }
          if (all_dec && any_all_null) {
            continue;
          }
          if (all_dec) {
            for (size_t ri = 0; ri < chunk.rows; ++ri) {
              if (up_view.nulls != nullptr && up_view.nulls[ri] != 0) {
                continue;
              }
              platform::Int128 w = 1;
              bool matched = true;
              for (size_t ci = 0; ci < nch; ++ci) {
                const DecodedIntColumnView& cv = ch_views[ci];
                if (cv.nulls != nullptr && cv.nulls[ri] != 0) {
                  matched = false;
                  break;
                }
                const int64_t ckv = cv.is_const ? cv.const_val : cv.values[ri];
                bool found = false;
                uint64_t cw = 0;
                uint32_t dummy_sid = 0;
                summaries[children[ci].child_ar].LookupInt(ckv, &found, &cw,
                                                           &dummy_sid);
                if (!found || cw == 0) {
                  matched = false;
                  break;
                }
                w *= static_cast<platform::Int128>(cw);
                if (std::cmp_greater(w, std::numeric_limits<uint64_t>::max())) {
                  return false;
                }
              }
              if (!matched) {
                continue;
              }
              const int64_t ukv =
                  up_view.is_const ? up_view.const_val : up_view.values[ri];
              const auto off =
                  static_cast<size_t>(static_cast<uint64_t>(ukv) - dmin);
              if (!add_weight(off, static_cast<uint64_t>(w))) [[unlikely]] {
                return false;
              }
              ++local_cnt;
            }
          } else {
            for (size_t ri = 0; ri < chunk.rows; ++ri) {
              platform::Int128 w = 1;
              bool matched = true;
              for (size_t ci = 0; ci < nch; ++ci) {
                int64_t ckv = 0;
                if (!ReadIntKeyFromEntry(
                        &chunk, nullptr, ri, children[ci].parent_col,
                        summaries[children[ci].child_ar].key_type, &ckv,
                        &bad)) {
                  if (bad) {
                    return false;
                  }
                  matched = false;
                  break;
                }
                bool found = false;
                uint64_t cw = 0;
                uint32_t dummy_sid = 0;
                summaries[children[ci].child_ar].LookupInt(ckv, &found, &cw,
                                                           &dummy_sid);
                if (!found || cw == 0) {
                  matched = false;
                  break;
                }
                w *= static_cast<platform::Int128>(cw);
                if (std::cmp_greater(w, std::numeric_limits<uint64_t>::max())) {
                  return false;
                }
              }
              if (!matched) {
                continue;
              }
              int64_t ukv = 0;
              if (!ReadIntKeyFromEntry(&chunk, nullptr, ri, up_col,
                                       sum.key_type, &ukv, &bad)) {
                if (bad) {
                  return false;
                }
                continue;
              }
              const auto off =
                  static_cast<size_t>(static_cast<uint64_t>(ukv) - dmin);
              if (!add_weight(off, static_cast<uint64_t>(w))) [[unlikely]] {
                return false;
              }
              ++local_cnt;
            }
          }
        }
        *local_cnt_out = local_cnt;
        return true;
      };
      uint64_t total_local = 0;
      if (inner_workers <= 1) {
        if (!run_multi_range(0, nchunks, sum.dense_counts.data(),
                             /*use_atomic=*/false, &total_local)) {
          return false;
        }
      } else if (span > 65536ULL) {
        std::vector<uint8_t> w_ok(inner_workers, 0);
        std::vector<uint64_t> w_cnt(inner_workers, 0);
        const Status pst = RunParallelTasks(inner_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / inner_workers;
          const size_t ce = (nchunks * (w + 1)) / inner_workers;
          w_ok[w] = run_multi_range(cb, ce, sum.dense_counts.data(),
                                    /*use_atomic=*/true, &w_cnt[w])
                        ? 1U
                        : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < inner_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
      } else {
        std::vector<std::vector<uint64_t>> w_dc(inner_workers);
        std::vector<uint8_t> w_ok(inner_workers, 0);
        std::vector<uint64_t> w_cnt(inner_workers, 0);
        const Status pst = RunParallelTasks(inner_workers, [&](size_t w) {
          const size_t cb = (nchunks * w) / inner_workers;
          const size_t ce = (nchunks * (w + 1)) / inner_workers;
          uint64_t* target_dc = nullptr;
          if (w == 0) {
            target_dc = sum.dense_counts.data();
          } else {
            w_dc[w].assign(static_cast<size_t>(span), 0);
            target_dc = w_dc[w].data();
          }
          w_ok[w] = run_multi_range(cb, ce, target_dc, /*use_atomic=*/false,
                                    &w_cnt[w])
                        ? 1U
                        : 0U;
        });
        if (!pst.ok()) {
          return false;
        }
        for (size_t w = 0; w < inner_workers; ++w) {
          if (w_ok[w] == 0U) {
            return false;
          }
          total_local += w_cnt[w];
        }
        uint64_t* __restrict__ dst = sum.dense_counts.data();
        const auto span_sz = static_cast<size_t>(span);
        for (size_t w = 1; w < inner_workers; ++w) {
          const uint64_t* __restrict__ src = w_dc[w].data();
          for (size_t i = 0; i < span_sz; ++i) {
            if (src[i] == 0) {
              continue;
            }
            uint64_t next_cnt = 0;
            if (__builtin_add_overflow(dst[i], src[i], &next_cnt))
                [[unlikely]] {
              return false;
            }
            dst[i] = next_cnt;
          }
        }
      }
      sum.has_any_entry = (total_local > 0);
      *comparisons_out = total_local;
      return true;
    }

    // Fast path 2: dense single INT64 SUM/AVG leaf or int-child node (e.g.
    // AVG(p.score) on `posts p` in STATS-CEB C3, or AVG(t.production_year) on
    // `title t -> kind_type kt` in JOB J3). Stores (row_count, agg_count,
    // sum/pos/neg) in one cache-line-sized POD slot per key — zero indirect
    // slot table, zero Value destructor overhead.
    const size_t dense_agg_cap = Relation::HasAmpleMemoryBudget()
                                     ? (8ULL * 1024ULL * 1024ULL)
                                     : (2ULL * 1024ULL * 1024ULL);
    if (sum.use_dense && n_owned == 1 && all_children_int &&
        rel.HasColumnarOnly() && span <= dense_agg_cap) {
      const size_t ai = sum.owned_aggs[0];
      if (agg_kinds[ai] == SimpleAggKind::kSum ||
          agg_kinds[ai] == SimpleAggKind::kAvg) {
        const slot_t agg_col = agg_refs[ai].col;
        bool all_chunks_int64 = true;
        for (const ColumnarChunk& chunk : rel.columnar->chunks) {
          if (chunk.rows == 0) {
            continue;
          }
          const ColumnarColumn& acc = chunk.columns[agg_col];
          if (!acc.is_uniform || acc.is_unsigned || acc.is_interval ||
              acc.type != ValueType::kInt64) {
            all_chunks_int64 = false;
            break;
          }
        }
        if (all_chunks_int64) {
          sum.use_dense_int_agg = true;
          sum.dense_int_aggs.resize(static_cast<size_t>(span));
          const auto dmin = static_cast<uint64_t>(sum.dense_min);
          const auto& chunks = rel.columnar->chunks;
          const size_t nchunks = chunks.size();
          const size_t nch = children.size();
          const size_t agg_workers =
              (allow_inner_parallel && rel.TotalRows() >= 65536 && nchunks >= 2)
                  ? std::min<size_t>(
                        ParallelWorkerCount(rel.TotalRows() / 32768), nchunks)
                  : 1;
          struct alignas(64) StripeLock {
            std::atomic_flag flag = ATOMIC_FLAG_INIT;
            void Lock() noexcept {
              while (flag.test_and_set(std::memory_order_acquire)) {
#if defined(__x86_64__) || defined(_M_X64)
                __builtin_ia32_pause();
#endif
              }
            }
            void Unlock() noexcept { flag.clear(std::memory_order_release); }
          };
          constexpr size_t kStripeCount = 4096;
          std::unique_ptr<std::array<StripeLock, kStripeCount>> stripes;
          if (agg_workers > 1 && span > 65536ULL) {
            stripes = std::make_unique<std::array<StripeLock, kStripeCount>>();
          }
          auto run_agg_range = [&](size_t c_begin, size_t c_end,
                                   DenseIntSumSlot* slots, bool use_stripes,
                                   uint64_t* local_cnt_out) -> bool {
            uint64_t local_cnt = 0;
            bool bad = false;
            std::vector<int64_t> key_scratch;
            std::vector<uint8_t> key_null_scratch;
            std::vector<int64_t> agg_scratch;
            std::vector<uint8_t> agg_null_scratch;
            std::vector<std::vector<int64_t>> ch_scratches(nch);
            std::vector<std::vector<uint8_t>> ch_null_scratches(nch);
            std::vector<DecodedIntColumnView> ch_views(nch);
            const auto update_slot = [&](size_t off, uint64_t wt, bool has_val,
                                         int64_t v) noexcept -> bool {
              if (use_stripes) {
                (*stripes)[off & (kStripeCount - 1)].Lock();
              }
              DenseIntSumSlot& st = slots[off];
              uint64_t next_rc = 0;
              if (__builtin_add_overflow(st.row_count, wt, &next_rc))
                  [[unlikely]] {
                if (use_stripes) {
                  (*stripes)[off & (kStripeCount - 1)].Unlock();
                }
                return false;
              }
              st.row_count = next_rc;
              if (has_val) {
                uint64_t next_ac = 0;
                if (__builtin_add_overflow(st.agg_count, wt, &next_ac))
                    [[unlikely]] {
                  if (use_stripes) {
                    (*stripes)[off & (kStripeCount - 1)].Unlock();
                  }
                  return false;
                }
                st.agg_count = next_ac;
                const platform::Int128 prod = static_cast<platform::Int128>(v) *
                                              static_cast<platform::Int128>(wt);
                st.sum_i128 += prod;
                if (prod > 0) {
                  st.pos_i128 += prod;
                } else if (prod < 0) {
                  st.neg_i128 += prod;
                }
              }
              if (use_stripes) {
                (*stripes)[off & (kStripeCount - 1)].Unlock();
              }
              return true;
            };
            for (size_t chi = c_begin; chi < c_end; ++chi) {
              const ColumnarChunk& chunk = chunks[chi];
              if (chunk.rows == 0) {
                continue;
              }
              const DecodedIntColumnView kv_view = DecodeIntColumnChunk(
                  chunk.columns[up_col], chunk.rows, sum.key_type, &key_scratch,
                  &key_null_scratch);
              const DecodedIntColumnView av_view = DecodeIntColumnChunk(
                  chunk.columns[agg_col], chunk.rows, ValueType::kInt64,
                  &agg_scratch, &agg_null_scratch);
              bool all_dec = kv_view.ok && av_view.ok;
              bool any_child_null = false;
              if (all_dec && !kv_view.all_null) {
                for (size_t ci = 0; ci < nch; ++ci) {
                  ch_views[ci] = DecodeIntColumnChunk(
                      chunk.columns[children[ci].parent_col], chunk.rows,
                      summaries[children[ci].child_ar].key_type,
                      &ch_scratches[ci], &ch_null_scratches[ci]);
                  if (!ch_views[ci].ok) {
                    all_dec = false;
                    break;
                  }
                  if (ch_views[ci].all_null) {
                    any_child_null = true;
                    break;
                  }
                }
              }
              if (all_dec && (kv_view.all_null || any_child_null)) {
                continue;
              }
              if (all_dec) {
                if (nch == 0 && !use_stripes && !kv_view.is_const &&
                    kv_view.nulls == nullptr && !av_view.is_const &&
                    av_view.nulls == nullptr) {
                  const int64_t* kvals = kv_view.values;
                  const int64_t* avals = av_view.values;
                  for (size_t ri = 0; ri < chunk.rows; ++ri) {
                    DenseIntSumSlot& st = slots[static_cast<size_t>(
                        static_cast<uint64_t>(kvals[ri]) - dmin)];
                    ++st.row_count;
                    const int64_t v = avals[ri];
                    ++st.agg_count;
                    st.sum_i128 += v;
                    if (v > 0) {
                      st.pos_i128 += v;
                    } else if (v < 0) {
                      st.neg_i128 += v;
                    }
                  }
                  local_cnt += chunk.rows;
                } else {
                  for (size_t ri = 0; ri < chunk.rows; ++ri) {
                    if (kv_view.nulls != nullptr && kv_view.nulls[ri] != 0) {
                      continue;
                    }
                    platform::Int128 w = 1;
                    bool matched = true;
                    for (size_t ci = 0; ci < nch; ++ci) {
                      const DecodedIntColumnView& cv = ch_views[ci];
                      if (cv.nulls != nullptr && cv.nulls[ri] != 0) {
                        matched = false;
                        break;
                      }
                      const int64_t ckv =
                          cv.is_const ? cv.const_val : cv.values[ri];
                      bool found = false;
                      uint64_t cw = 0;
                      uint32_t dummy_sid = 0;
                      summaries[children[ci].child_ar].LookupInt(
                          ckv, &found, &cw, &dummy_sid);
                      if (!found || cw == 0) {
                        matched = false;
                        break;
                      }
                      w *= static_cast<platform::Int128>(cw);
                      if (std::cmp_greater(
                              w, std::numeric_limits<uint64_t>::max())) {
                        return false;
                      }
                    }
                    if (!matched) {
                      continue;
                    }
                    const int64_t kv = kv_view.is_const ? kv_view.const_val
                                                        : kv_view.values[ri];
                    const auto off =
                        static_cast<size_t>(static_cast<uint64_t>(kv) - dmin);
                    const bool has_val =
                        !av_view.all_null &&
                        (av_view.nulls == nullptr || av_view.nulls[ri] == 0);
                    const int64_t v =
                        has_val ? (av_view.is_const ? av_view.const_val
                                                    : av_view.values[ri])
                                : 0;
                    if (!update_slot(off, static_cast<uint64_t>(w), has_val,
                                     v)) {
                      return false;
                    }
                    ++local_cnt;
                  }
                }
              } else {
                for (size_t ri = 0; ri < chunk.rows; ++ri) {
                  platform::Int128 w = 1;
                  bool matched = true;
                  for (size_t ci = 0; ci < nch; ++ci) {
                    int64_t ckv = 0;
                    if (!ReadIntKeyFromEntry(
                            &chunk, nullptr, ri, children[ci].parent_col,
                            summaries[children[ci].child_ar].key_type, &ckv,
                            &bad)) {
                      if (bad) {
                        return false;
                      }
                      matched = false;
                      break;
                    }
                    bool found = false;
                    uint64_t cw = 0;
                    uint32_t dummy_sid = 0;
                    summaries[children[ci].child_ar].LookupInt(ckv, &found, &cw,
                                                               &dummy_sid);
                    if (!found || cw == 0) {
                      matched = false;
                      break;
                    }
                    w *= static_cast<platform::Int128>(cw);
                    if (std::cmp_greater(
                            w, std::numeric_limits<uint64_t>::max())) {
                      return false;
                    }
                  }
                  if (!matched) {
                    continue;
                  }
                  int64_t kv = 0;
                  if (!ReadIntKeyFromEntry(&chunk, nullptr, ri, up_col,
                                           sum.key_type, &kv, &bad)) {
                    if (bad) {
                      return false;
                    }
                    continue;
                  }
                  const auto off =
                      static_cast<size_t>(static_cast<uint64_t>(kv) - dmin);
                  int64_t v = 0;
                  const bool has_val =
                      chunk.columns[agg_col].TryReadNonNullInt(ri, &v);
                  if (!update_slot(off, static_cast<uint64_t>(w), has_val, v)) {
                    return false;
                  }
                  ++local_cnt;
                }
              }
            }
            *local_cnt_out = local_cnt;
            return true;
          };
          uint64_t total_local = 0;
          if (agg_workers <= 1) {
            if (!run_agg_range(0, nchunks, sum.dense_int_aggs.data(),
                               /*use_stripes=*/false, &total_local)) {
              return false;
            }
          } else if (span > 65536ULL) {
            std::vector<uint8_t> w_ok(agg_workers, 0);
            std::vector<uint64_t> w_cnt(agg_workers, 0);
            const Status pst = RunParallelTasks(agg_workers, [&](size_t w) {
              const size_t cb = (nchunks * w) / agg_workers;
              const size_t ce = (nchunks * (w + 1)) / agg_workers;
              w_ok[w] = run_agg_range(cb, ce, sum.dense_int_aggs.data(),
                                      /*use_stripes=*/true, &w_cnt[w])
                            ? 1U
                            : 0U;
            });
            if (!pst.ok()) {
              return false;
            }
            for (size_t w = 0; w < agg_workers; ++w) {
              if (w_ok[w] == 0U) {
                return false;
              }
              total_local += w_cnt[w];
            }
          } else {
            std::vector<std::vector<DenseIntSumSlot>> w_slots(agg_workers);
            std::vector<uint8_t> w_ok(agg_workers, 0);
            std::vector<uint64_t> w_cnt(agg_workers, 0);
            const Status pst = RunParallelTasks(agg_workers, [&](size_t w) {
              const size_t cb = (nchunks * w) / agg_workers;
              const size_t ce = (nchunks * (w + 1)) / agg_workers;
              DenseIntSumSlot* target = nullptr;
              if (w == 0) {
                target = sum.dense_int_aggs.data();
              } else {
                w_slots[w].resize(static_cast<size_t>(span));
                target = w_slots[w].data();
              }
              w_ok[w] = run_agg_range(cb, ce, target, /*use_stripes=*/false,
                                      &w_cnt[w])
                            ? 1U
                            : 0U;
            });
            if (!pst.ok()) {
              return false;
            }
            for (size_t w = 0; w < agg_workers; ++w) {
              if (w_ok[w] == 0U) {
                return false;
              }
              total_local += w_cnt[w];
            }
            DenseIntSumSlot* dst = sum.dense_int_aggs.data();
            const auto span_sz = static_cast<size_t>(span);
            for (size_t w = 1; w < agg_workers; ++w) {
              const DenseIntSumSlot* src = w_slots[w].data();
              for (size_t i = 0; i < span_sz; ++i) {
                if (src[i].row_count == 0) {
                  continue;
                }
                uint64_t next_rc = 0;
                uint64_t next_ac = 0;
                if (__builtin_add_overflow(dst[i].row_count, src[i].row_count,
                                           &next_rc) ||
                    __builtin_add_overflow(dst[i].agg_count, src[i].agg_count,
                                           &next_ac)) [[unlikely]] {
                  return false;
                }
                dst[i].row_count = next_rc;
                dst[i].agg_count = next_ac;
                dst[i].sum_i128 += src[i].sum_i128;
                dst[i].pos_i128 += src[i].pos_i128;
                dst[i].neg_i128 += src[i].neg_i128;
              }
            }
          }
          sum.has_any_entry = (total_local > 0);
          *comparisons_out = total_local;
          return true;
        }
      }
    }

    if (sum.use_dense) {
      sum.dense_slots.assign(static_cast<size_t>(span), kAbsentSlot);
      const size_t est =
          std::min<size_t>(static_cast<size_t>(span), rel.TotalRows());
      sum.counts.reserve(est);
      if (n_owned > 0) {
        sum.agg_states.reserve(est * n_owned);
      }
    }

    Value sum_key_tmp;
    auto alloc_sum_slot = [&](const ColumnarChunk* chunk, const Row* row,
                              size_t r_idx,
                              bool* bad) -> std::optional<uint32_t> {
      if (sum.is_int) {
        int64_t kv = 0;
        if (!ReadIntKeyFromEntry(chunk, row, r_idx, up_col, sum.key_type, &kv,
                                 bad)) {
          return std::nullopt;
        }
        if (sum.use_dense) {
          const auto off = static_cast<size_t>(
              static_cast<uint64_t>(kv) - static_cast<uint64_t>(sum.dense_min));
          uint32_t& ref = sum.dense_slots[off];
          if (ref == kAbsentSlot) {
            ref = static_cast<uint32_t>(sum.counts.size());
            sum.counts.push_back(0);
            if (n_owned > 0) {
              sum.agg_states.resize(sum.counts.size() * n_owned);
            }
          }
          return ref;
        }
        if (const uint32_t* existing = sum.int_map.Find(kv)) {
          return *existing;
        }
        const auto sid = static_cast<uint32_t>(sum.counts.size());
        sum.counts.push_back(0);
        if (n_owned > 0) {
          sum.agg_states.resize(sum.counts.size() * n_owned);
        }
        *sum.int_map.TryEmplace(kv) = sid;
        return sid;
      }
      std::string_view sv;
      if (!ReadStringKeyFromEntry(chunk, row, r_idx, up_col, &sv, &sum_key_tmp,
                                  bad)) {
        return std::nullopt;
      }
      if (sum.use_pack7) {
        if (auto p7 = PackShortString7(sv)) {
          auto [it, ins] = sum.pack7_map.emplace(
              *p7, static_cast<uint32_t>(sum.counts.size()));
          if (ins) {
            sum.counts.push_back(0);
            if (n_owned > 0) {
              sum.agg_states.resize(sum.counts.size() * n_owned);
            }
          }
          return it->second;
        }
        sum.use_pack7 = false;
        MigratePack7MapToStringMap(&sum.pack7_map, &sum.str_map);
      }
      auto it = sum.str_map.find(sv);
      if (it != sum.str_map.end()) {
        return it->second;
      }
      const auto sid = static_cast<uint32_t>(sum.counts.size());
      sum.counts.push_back(0);
      if (n_owned > 0) {
        sum.agg_states.resize(sum.counts.size() * n_owned);
      }
      sum.str_map.emplace(std::string(sv), sid);
      return sid;
    };

    bool invalid = false;
    uint64_t local_comparisons = 0;
    Value child_key_tmp;
    ForEachRelationEntry(rel, [&](const ColumnarChunk* chunk, const Row* r,
                                  size_t ri) {
      platform::Int128 w = 1;
      for (const TreeChildLink& ch : children) {
        bool found = false;
        uint64_t cw = 0;
        uint32_t dummy_sid = 0;
        summaries[ch.child_ar].Lookup(chunk, r, ri, ch.parent_col,
                                      &child_key_tmp, &found, &cw, &dummy_sid,
                                      &invalid);
        if (invalid) {
          return false;
        }
        if (!found) {
          return true;  // semi-pruned by empty child
        }
        w *= static_cast<platform::Int128>(cw);
        if (std::cmp_greater(w, std::numeric_limits<uint64_t>::max())) {
          invalid = true;
          return false;
        }
      }
      auto sid = alloc_sum_slot(chunk, r, ri, &invalid);
      if (invalid) {
        return false;
      }
      if (!sid.has_value()) {
        return true;
      }
      const auto wu = static_cast<uint64_t>(w);
      platform::Int128 next_cnt =
          static_cast<platform::Int128>(sum.counts[*sid]) +
          static_cast<platform::Int128>(wu);
      if (std::cmp_greater(next_cnt, std::numeric_limits<uint64_t>::max())) {
        invalid = true;
        return false;
      }
      sum.counts[*sid] = static_cast<uint64_t>(next_cnt);
      ++local_comparisons;
      if (n_owned > 0) {
        for (size_t oi = 0; oi < n_owned; ++oi) {
          const size_t ai = sum.owned_aggs[oi];
          if (!AddEntryCellWithWeight(&sum.agg_states[(*sid * n_owned) + oi],
                                      agg_kinds[ai], chunk, r, ri,
                                      agg_refs[ai].col, wu)) {
            invalid = true;
            return false;
          }
        }
      }
      return true;
    });
    if (invalid) {
      return false;
    }
    sum.has_any_entry = !sum.counts.empty();
    *comparisons_out = local_comparisons;
    return true;
  };

  // Bottom-up level-parallel evaluation for all non-root relations (`#9` &
  // `#11`).
  for (size_t depth = max_depth; depth >= 1; --depth) {
    const auto& level = depth_levels[depth];
    if (level.empty()) {
      continue;
    }
    size_t level_rows = 0;
    size_t max_rel_rows = 0;
    for (const size_t ar : level) {
      const size_t r = relations[active_rels[ar]].TotalRows();
      level_rows += r;
      max_rel_rows = std::max(max_rel_rows, r);
    }
    std::vector<uint8_t> ok_flags(level.size(), 0);
    std::vector<uint64_t> comp_counts(level.size(), 0);
    const bool prefer_inner_parallel =
        (max_rel_rows >= 65536 &&
         ParallelWorkerCount(max_rel_rows / 32768) > level.size());
    if (level.size() > 1 && level_rows >= 16384 && !prefer_inner_parallel) {
      RETURN_IF_FAIL(RunParallelTasks(level.size(), [&](size_t idx) {
        ok_flags[idx] =
            build_one_summary(level[idx], /*allow_inner_parallel=*/false,
                              &comp_counts[idx])
                ? 1U
                : 0U;
      }));
    } else {
      for (size_t idx = 0; idx < level.size(); ++idx) {
        ok_flags[idx] =
            build_one_summary(level[idx],
                              /*allow_inner_parallel=*/true, &comp_counts[idx])
                ? 1U
                : 0U;
      }
    }
    for (size_t idx = 0; idx < level.size(); ++idx) {
      if (ok_flags[idx] == 0U) {
        return std::optional<Relation>{};
      }
      total_comparisons += comp_counts[idx];
    }
    for (const size_t ar : level) {
      if (!summaries[ar].has_any_entry) {
        // Any empty subtree annihilates an inner join!
        std::optional<Row> empty_rep;
        if (fusion->group_keys.empty()) {
          empty_rep = Row(std::vector<Value>(full_active_schema.ColumnCount()));
        }
        std::vector<const Relation*> keep_rels;
        keep_rels.reserve(active_rels.size());
        for (const size_t idx : active_rels) {
          keep_rels.push_back(&relations[idx]);
        }
        auto res_or = EmitGroupedProjectionRelation(
            context, full_active_schema, {}, {}, agg_kinds, empty_rep, *fusion,
            n_active - 1, total_comparisons, keep_rels);
        if (!res_or.HasValue()) {
          if (!IsEagerFallbackStatus(res_or.GetStatus())) {
            return res_or.GetStatus();
          }
          return std::optional<Relation>{};
        }
        fusion->fired = true;
        return std::optional<Relation>(res_or.MoveValue());
      }
    }
  }

  // Root scan in parallel (`root_ar`).
  const Relation& root_rel = relations[active_rels[root_ar]];
  const auto& root_children = tree_children[root_ar];
  const size_t n_rc = root_children.size();
  const size_t total_root = root_rel.TotalRows();
  const size_t workers =
      ParallelWorkerCount(std::max<size_t>(1, total_root / 16384));
  const size_t n_aggs = agg_kinds.size();
  const size_t n_gkeys = root_group_cols.size();
  const bool scalar_group = (n_gkeys == 0 || all_const_gkeys);
  const ValueType gk0_type =
      (!scalar_group && n_gkeys >= 1)
          ? root_rel.schema.GetColumn(root_group_cols[0]).Type()
          : ValueType::kNull;
  const ValueType gk1_type =
      (!scalar_group && n_gkeys == 2)
          ? root_rel.schema.GetColumn(root_group_cols[1]).Type()
          : ValueType::kNull;
  const bool single_int_gk =
      (!scalar_group && n_gkeys == 1 &&
       (gk0_type == ValueType::kInt64 || gk0_type == ValueType::kDate) &&
       !root_rel.schema.GetColumn(root_group_cols[0]).IsUnsigned());
  const bool two_int_gk =
      (!scalar_group && n_gkeys == 2 &&
       (gk0_type == ValueType::kInt64 || gk0_type == ValueType::kDate) &&
       !root_rel.schema.GetColumn(root_group_cols[0]).IsUnsigned() &&
       (gk1_type == ValueType::kInt64 || gk1_type == ValueType::kDate) &&
       !root_rel.schema.GetColumn(root_group_cols[1]).IsUnsigned());
  bool all_root_children_int = true;
  for (size_t ci = 0; ci < n_rc; ++ci) {
    if (!summaries[root_children[ci].child_ar].is_int) {
      all_root_children_int = false;
      break;
    }
  }
  bool all_root_aggs_fast_int = true;
  std::vector<size_t> root_int_sum_aggs;
  for (size_t ai = 0; ai < n_aggs; ++ai) {
    if (!agg_is_root[ai] || agg_kinds[ai] == SimpleAggKind::kCountStar) {
      continue;
    }
    if ((agg_kinds[ai] == SimpleAggKind::kSum ||
         agg_kinds[ai] == SimpleAggKind::kAvg) &&
        root_rel.schema.GetColumn(agg_root_col[ai]).Type() ==
            ValueType::kInt64 &&
        !root_rel.schema.GetColumn(agg_root_col[ai]).IsUnsigned() &&
        !root_rel.schema.GetColumn(agg_root_col[ai]).IsInterval()) {
      root_int_sum_aggs.push_back(ai);
    } else {
      all_root_aggs_fast_int = false;
      break;
    }
  }

  struct RootWorkerLocal {
    bool has_scalar{false};
    std::vector<AggSlotState> scalar_aggs;
    FlatIntKeyMap<uint32_t> int_map;
    uint32_t null_group_slot{kAbsentSlot};
    std::vector<int64_t> int_group_keys;
    std::vector<uint8_t> int_group_is_null;
    std::unordered_map<std::string, uint32_t> str_map;
    std::vector<std::vector<Value>> group_keys;
    std::vector<std::vector<AggSlotState>> group_aggs;
    std::vector<std::vector<AggSlotState>> overflow_group_aggs;
    uint64_t comparisons{0};
    bool invalid{false};
  };
  std::vector<RootWorkerLocal> locals(workers);
  for (auto& wl : locals) {
    if (scalar_group) {
      wl.scalar_aggs.resize(n_aggs);
    }
  }

  const auto merge_child_owned_aggs =
      [&](std::vector<AggSlotState>* dst, const uint64_t* cw,
          const uint32_t* csid, uint64_t wt) noexcept -> bool {
    // Star-hub child value branches (#11): scale by W_other = W_total /
    // cw[ci].
    for (size_t ci = 0; ci < n_rc; ++ci) {
      const SubtreeSummary& ch_sum = summaries[root_children[ci].child_ar];
      if (ch_sum.owned_aggs.empty()) {
        continue;
      }
      const uint64_t w_other = wt / cw[ci];
      if (ch_sum.use_dense_int_agg) {
        const DenseIntSumSlot& ds = ch_sum.dense_int_aggs[csid[ci]];
        if (ds.agg_count > 0) {
          const size_t ai = ch_sum.owned_aggs[0];
          AggSlotState& target = (*dst)[ai];
          if (target.numeric_mode == 0) {
            target.numeric_mode = 1;
          } else if (target.numeric_mode != 1) {
            target.invalid = true;
            return false;
          }
          const auto sc = static_cast<platform::Int128>(w_other);
          target.sum_i128 += ds.sum_i128 * sc;
          target.pos_i128 += ds.pos_i128 * sc;
          target.neg_i128 += ds.neg_i128 * sc;
          if (!AddCheckedScaledCount(&target, ds.agg_count, w_other)) {
            return false;
          }
        }
        continue;
      }
      const size_t n_owned = ch_sum.owned_aggs.size();
      const size_t base = csid[ci] * n_owned;
      for (size_t oi = 0; oi < n_owned; ++oi) {
        const size_t ai = ch_sum.owned_aggs[oi];
        if (!MergeAggSlot(&(*dst)[ai], ch_sum.agg_states[base + oi],
                          agg_kinds[ai], w_other)) {
          return false;
        }
      }
    }
    return true;
  };

  const auto get_single_int_group =
      [&](RootWorkerLocal& wl, bool is_null,
          int64_t kv) -> std::vector<AggSlotState>* {
    if (is_null) {
      if (wl.null_group_slot == kAbsentSlot) {
        wl.null_group_slot = static_cast<uint32_t>(wl.group_aggs.size());
        wl.int_group_keys.push_back(0);
        wl.int_group_is_null.push_back(1U);
        wl.group_aggs.emplace_back(n_aggs);
      }
      return &wl.group_aggs[wl.null_group_slot];
    }
    if (const uint32_t* found = wl.int_map.Find(kv)) {
      return &wl.group_aggs[*found];
    }
    const auto gid = static_cast<uint32_t>(wl.group_aggs.size());
    *wl.int_map.TryEmplace(kv) = gid;
    wl.int_group_keys.push_back(kv);
    wl.int_group_is_null.push_back(0U);
    wl.group_aggs.emplace_back(n_aggs);
    return &wl.group_aggs[gid];
  };

  if (root_rel.HasColumnarOnly() && all_root_children_int &&
      (scalar_group || single_int_gk) && all_root_aggs_fast_int) {
    // Fast columnar chunk-batched root probe: decodes each child join key,
    // optional single INT64/DATE group key, and any root INT64 SUM/AVG columns
    // once per chunk, avoiding per-row ColumnarColumn::IntAt dispatch and
    // EncodeKeyTuple string allocations.
    const auto& chunks = root_rel.columnar->chunks;
    const size_t chunk_count = chunks.size();
    const size_t n_root_int_aggs = root_int_sum_aggs.size();
    const size_t actual_workers =
        std::min(workers, std::max<size_t>(1, chunk_count));
    const auto run_chunk_worker = [&](size_t w) {
      RootWorkerLocal& wl = locals[w];
      const size_t c_begin = (chunk_count * w) / actual_workers;
      const size_t c_end = (chunk_count * (w + 1)) / actual_workers;
      std::vector<uint64_t> cw(n_rc);
      std::vector<uint32_t> csid(n_rc);
      std::vector<std::vector<int64_t>> child_val_scratch(n_rc);
      std::vector<std::vector<uint8_t>> child_null_scratch(n_rc);
      std::vector<DecodedIntColumnView> child_views(n_rc);
      std::vector<std::vector<int64_t>> ragg_val_scratch(n_root_int_aggs);
      std::vector<std::vector<uint8_t>> ragg_null_scratch(n_root_int_aggs);
      std::vector<DecodedIntColumnView> ragg_views(n_root_int_aggs);
      std::vector<int64_t> gk_val_scratch;
      std::vector<uint8_t> gk_null_scratch;
      Value child_key_tmp;
      for (size_t chi = c_begin; chi < c_end; ++chi) {
        const ColumnarChunk& chunk = chunks[chi];
        if (chunk.rows == 0) {
          continue;
        }
        bool all_decoded = true;
        bool any_all_null = false;
        for (size_t ci = 0; ci < n_rc; ++ci) {
          const SubtreeSummary& ch_sum = summaries[root_children[ci].child_ar];
          child_views[ci] = DecodeIntColumnChunk(
              chunk.columns[root_children[ci].parent_col], chunk.rows,
              ch_sum.key_type, &child_val_scratch[ci], &child_null_scratch[ci]);
          if (!child_views[ci].ok) {
            all_decoded = false;
            break;
          }
          if (child_views[ci].all_null) {
            any_all_null = true;
          }
        }
        if (all_decoded && any_all_null) {
          continue;
        }
        DecodedIntColumnView gk_view;
        if (all_decoded && single_int_gk) {
          gk_view = DecodeIntColumnChunk(chunk.columns[root_group_cols[0]],
                                         chunk.rows, gk0_type, &gk_val_scratch,
                                         &gk_null_scratch);
          if (!gk_view.ok) {
            all_decoded = false;
          }
        }
        if (all_decoded) {
          for (size_t ri_a = 0; ri_a < n_root_int_aggs; ++ri_a) {
            const size_t ai = root_int_sum_aggs[ri_a];
            const ColumnarColumn& acc = chunk.columns[agg_root_col[ai]];
            if (!acc.is_uniform || acc.is_unsigned || acc.is_interval ||
                acc.type != ValueType::kInt64) {
              all_decoded = false;
              break;
            }
            ragg_views[ri_a] = DecodeIntColumnChunk(
                acc, chunk.rows, ValueType::kInt64, &ragg_val_scratch[ri_a],
                &ragg_null_scratch[ri_a]);
            if (!ragg_views[ri_a].ok) {
              all_decoded = false;
              break;
            }
          }
        }
        if (all_decoded) {
          for (size_t ri = 0; ri < chunk.rows; ++ri) {
            platform::Int128 w_total = 1;
            bool matched = true;
            for (size_t ci = 0; ci < n_rc; ++ci) {
              const DecodedIntColumnView& cv = child_views[ci];
              if (cv.nulls != nullptr && cv.nulls[ri] != 0) {
                matched = false;
                break;
              }
              const int64_t kv = cv.is_const ? cv.const_val : cv.values[ri];
              bool found = false;
              summaries[root_children[ci].child_ar].LookupInt(
                  kv, &found, &cw[ci], &csid[ci]);
              if (!found || cw[ci] == 0) {
                matched = false;
                break;
              }
              w_total *= static_cast<platform::Int128>(cw[ci]);
              if (std::cmp_greater(w_total,
                                   std::numeric_limits<uint64_t>::max())) {
                wl.invalid = true;
                return;
              }
            }
            if (!matched) {
              continue;
            }
            const auto wt = static_cast<uint64_t>(w_total);
            wl.comparisons += 1;
            std::vector<AggSlotState>* dst = nullptr;
            if (scalar_group) {
              wl.has_scalar = true;
              dst = &wl.scalar_aggs;
            } else {
              const bool is_null =
                  gk_view.all_null ||
                  (gk_view.nulls != nullptr && gk_view.nulls[ri] != 0);
              const int64_t gk = is_null
                                     ? 0
                                     : (gk_view.is_const ? gk_view.const_val
                                                         : gk_view.values[ri]);
              dst = get_single_int_group(wl, is_null, gk);
            }
            for (size_t ai = 0; ai < n_aggs; ++ai) {
              if (agg_kinds[ai] == SimpleAggKind::kCountStar) {
                if (!AddCheckedCount(&(*dst)[ai], wt)) {
                  wl.invalid = true;
                  return;
                }
              }
            }
            for (size_t ri_a = 0; ri_a < n_root_int_aggs; ++ri_a) {
              const DecodedIntColumnView& av = ragg_views[ri_a];
              if (av.all_null || (av.nulls != nullptr && av.nulls[ri] != 0)) {
                continue;
              }
              const int64_t iv = av.is_const ? av.const_val : av.values[ri];
              AggSlotState& st = (*dst)[root_int_sum_aggs[ri_a]];
              if (st.numeric_mode == 0) {
                st.numeric_mode = 1;
              } else if (st.numeric_mode != 1) {
                wl.invalid = true;
                return;
              }
              const platform::Int128 prod = static_cast<platform::Int128>(iv) *
                                            static_cast<platform::Int128>(wt);
              st.sum_i128 += prod;
              if (prod > 0) {
                st.pos_i128 += prod;
              } else if (prod < 0) {
                st.neg_i128 += prod;
              }
              if (!AddCheckedCount(&st, wt)) {
                wl.invalid = true;
                return;
              }
            }
            if (!merge_child_owned_aggs(dst, cw.data(), csid.data(), wt)) {
              wl.invalid = true;
              return;
            }
          }
        } else {
          for (size_t ri = 0; ri < chunk.rows; ++ri) {
            platform::Int128 w_total = 1;
            bool matched = true;
            for (size_t ci = 0; ci < n_rc; ++ci) {
              bool found = false;
              summaries[root_children[ci].child_ar].Lookup(
                  &chunk, nullptr, ri, root_children[ci].parent_col,
                  &child_key_tmp, &found, &cw[ci], &csid[ci], &wl.invalid);
              if (wl.invalid) {
                return;
              }
              if (!found || cw[ci] == 0) {
                matched = false;
                break;
              }
              w_total *= static_cast<platform::Int128>(cw[ci]);
              if (std::cmp_greater(w_total,
                                   std::numeric_limits<uint64_t>::max())) {
                wl.invalid = true;
                return;
              }
            }
            if (!matched) {
              continue;
            }
            const auto wt = static_cast<uint64_t>(w_total);
            wl.comparisons += 1;
            std::vector<AggSlotState>* dst = nullptr;
            if (scalar_group) {
              wl.has_scalar = true;
              dst = &wl.scalar_aggs;
            } else {
              int64_t gk = 0;
              const bool non_null =
                  ReadIntKeyFromEntry(&chunk, nullptr, ri, root_group_cols[0],
                                      gk0_type, &gk, &wl.invalid);
              if (wl.invalid) {
                return;
              }
              dst = get_single_int_group(wl, !non_null, gk);
            }
            for (size_t ai = 0; ai < n_aggs; ++ai) {
              if (agg_kinds[ai] == SimpleAggKind::kCountStar) {
                if (!AddCheckedCount(&(*dst)[ai], wt)) {
                  wl.invalid = true;
                  return;
                }
              } else if (agg_is_root[ai]) {
                if (!AddEntryCellWithWeight(&(*dst)[ai], agg_kinds[ai], &chunk,
                                            nullptr, ri, agg_root_col[ai],
                                            wt)) {
                  wl.invalid = true;
                  return;
                }
              }
            }
            if (!merge_child_owned_aggs(dst, cw.data(), csid.data(), wt)) {
              wl.invalid = true;
              return;
            }
          }
        }
      }
    };
    if (actual_workers <= 1) {
      run_chunk_worker(0);
    } else {
      RETURN_IF_FAIL(RunParallelTasks(actual_workers, run_chunk_worker));
    }
  } else {
    RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
        root_rel, workers, [&](size_t w, auto&& iter_fn) {
          RootWorkerLocal& wl = locals[w];
          std::vector<uint64_t> cw(n_rc);
          std::vector<uint32_t> csid(n_rc);
          std::vector<Value> gk_vals(n_gkeys);
          Value child_key_tmp;
          iter_fn([&](const ColumnarChunk* chunk, const Row* r,
                      size_t ri) -> bool {
            platform::Int128 w_total = 1;
            for (size_t ci = 0; ci < n_rc; ++ci) {
              bool found = false;
              summaries[root_children[ci].child_ar].Lookup(
                  chunk, r, ri, root_children[ci].parent_col, &child_key_tmp,
                  &found, &cw[ci], &csid[ci], &wl.invalid);
              if (wl.invalid) return false;
              if (!found || cw[ci] == 0) return true;
              w_total *= static_cast<platform::Int128>(cw[ci]);
              if (std::cmp_greater(w_total,
                                   std::numeric_limits<uint64_t>::max())) {
                wl.invalid = true;
                return false;
              }
            }
            const auto wt = static_cast<uint64_t>(w_total);
            wl.comparisons += 1;

            std::vector<AggSlotState>* dst = nullptr;
            if (scalar_group) {
              wl.has_scalar = true;
              dst = &wl.scalar_aggs;
            } else if (single_int_gk) {
              int64_t gk = 0;
              const bool non_null = ReadIntKeyFromEntry(
                  chunk, r, ri, root_group_cols[0], gk0_type, &gk, &wl.invalid);
              if (wl.invalid) {
                return false;
              }
              dst = get_single_int_group(wl, !non_null, gk);
            } else if (two_int_gk) {
              int64_t k0 = 0;
              int64_t k1 = 0;
              const bool nn0 = ReadIntKeyFromEntry(
                  chunk, r, ri, root_group_cols[0], gk0_type, &k0, &wl.invalid);
              if (wl.invalid) {
                return false;
              }
              const bool nn1 = ReadIntKeyFromEntry(
                  chunk, r, ri, root_group_cols[1], gk1_type, &k1, &wl.invalid);
              if (wl.invalid) {
                return false;
              }
              constexpr int64_t kMinI32 = std::numeric_limits<int32_t>::min();
              constexpr int64_t kMaxI32 = std::numeric_limits<int32_t>::max();
              if (nn0 && nn1 && k0 >= kMinI32 && k0 <= kMaxI32 &&
                  k1 >= kMinI32 && k1 <= kMaxI32) {
                const auto packed = static_cast<int64_t>(
                    (static_cast<uint64_t>(
                         static_cast<uint32_t>(static_cast<int32_t>(k0)))
                     << 32U) |
                    static_cast<uint64_t>(
                        static_cast<uint32_t>(static_cast<int32_t>(k1))));
                if (const uint32_t* found = wl.int_map.Find(packed)) {
                  dst = &wl.group_aggs[*found];
                } else {
                  const auto gid = static_cast<uint32_t>(wl.group_aggs.size());
                  *wl.int_map.TryEmplace(packed) = gid;
                  wl.int_group_keys.push_back(packed);
                  wl.group_aggs.emplace_back(n_aggs);
                  dst = &wl.group_aggs[gid];
                }
              } else {
                gk_vals[0] = nn0 ? (gk0_type == ValueType::kDate
                                        ? Value::DateFromDays(k0)
                                        : Value(k0))
                                 : Value();
                gk_vals[1] = nn1 ? (gk1_type == ValueType::kDate
                                        ? Value::DateFromDays(k1)
                                        : Value(k1))
                                 : Value();
                std::string enc = EncodeKeyTuple(gk_vals);
                auto [it, ins] = wl.str_map.emplace(
                    std::move(enc),
                    static_cast<uint32_t>(wl.overflow_group_aggs.size()));
                if (ins) {
                  wl.group_keys.push_back(gk_vals);
                  wl.overflow_group_aggs.emplace_back(n_aggs);
                }
                dst = &wl.overflow_group_aggs[it->second];
              }
            } else {
              for (size_t k = 0; k < n_gkeys; ++k) {
                ReadColValueOrRow(chunk, r, ri, root_group_cols[k],
                                  &gk_vals[k]);
                if (gk_vals[k].IsCaseInsensitive() || gk_vals[k].IsInterval()) {
                  wl.invalid = true;
                  return false;
                }
              }
              std::string enc = EncodeKeyTuple(gk_vals);
              auto [it, ins] = wl.str_map.emplace(
                  std::move(enc), static_cast<uint32_t>(wl.group_aggs.size()));
              if (ins) {
                std::vector<Value> owned = gk_vals;
                for (Value& v : owned) {
                  if (v.type == ValueType::kVarChar && v.owned_data.empty() &&
                      !v.value.varchar_value.empty()) {
                    v.owned_data.assign(v.value.varchar_value);
                    v.value.varchar_value = v.owned_data;
                  }
                }
                wl.group_keys.push_back(std::move(owned));
                wl.group_aggs.emplace_back(n_aggs);
              }
              dst = &wl.group_aggs[it->second];
            }

            for (size_t ai = 0; ai < n_aggs; ++ai) {
              if (agg_kinds[ai] == SimpleAggKind::kCountStar) {
                if (!AddCheckedCount(&(*dst)[ai], wt)) {
                  wl.invalid = true;
                  return false;
                }
              } else if (agg_is_root[ai]) {
                if (!AddEntryCellWithWeight(&(*dst)[ai], agg_kinds[ai], chunk,
                                            r, ri, agg_root_col[ai], wt)) {
                  wl.invalid = true;
                  return false;
                }
              }
            }
            if (!merge_child_owned_aggs(dst, cw.data(), csid.data(), wt)) {
              wl.invalid = true;
              return false;
            }
            return true;
          });
        }));
  }

  for (const auto& wl : locals) {
    if (wl.invalid) {
      return std::optional<Relation>{};
    }
    total_comparisons += wl.comparisons;
  }

  // Build representative rows of `full_active_schema` populating
  // root_group_cols AND any eq-class partner columns (so SELECT/HAVING can read
  // either `f.id` or `m.forum`).
  std::vector<Row> final_rep_rows;
  std::vector<std::vector<AggSlotState>> final_group_aggs;
  const auto populate_group_rep_row = [&](Row* rep,
                                          const std::vector<Value>& vals) {
    for (size_t k = 0; k < n_gkeys; ++k) {
      if (!all_const_gkeys) {
        rep->values_[ar_schema_offset[root_ar] + root_group_cols[k]] = vals[k];
      }
      rep->values_[ar_schema_offset[gk_refs[k].orig_ar] + gk_refs[k].orig_col] =
          vals[k];
      if (gk_refs[k].eq_cls.has_value()) {
        for (const auto& [m_ar, m_col] :
             eq_classes[*gk_refs[k].eq_cls].members) {
          rep->values_[ar_schema_offset[m_ar] + m_col] = vals[k];
        }
      }
    }
    EnsureOwnedStringValues(rep);
  };

  if (scalar_group) {
    bool any = false;
    std::vector<AggSlotState> merged(n_aggs);
    for (const auto& wl : locals) {
      if (!wl.has_scalar) {
        continue;
      }
      any = true;
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        if (!MergeAggSlot(&merged[ai], wl.scalar_aggs[ai], agg_kinds[ai], 1)) {
          return std::optional<Relation>{};
        }
      }
    }
    if (any) {
      Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
      if (all_const_gkeys) {
        std::vector<Value> cvals;
        cvals.reserve(gk_refs.size());
        for (const GroupKeyRef& g : gk_refs) {
          cvals.push_back(g.const_val);
        }
        populate_group_rep_row(&rep, cvals);
      }
      final_rep_rows.push_back(std::move(rep));
      final_group_aggs.push_back(std::move(merged));
    }
  } else if (single_int_gk) {
    FlatIntKeyMap<size_t> global_int_groups;
    std::optional<size_t> global_null_idx;
    for (const auto& wl : locals) {
      for (size_t gi = 0; gi < wl.int_group_keys.size(); ++gi) {
        size_t dst_idx = 0;
        bool is_new = false;
        if (wl.int_group_is_null[gi] != 0U) {
          if (!global_null_idx.has_value()) {
            global_null_idx = final_rep_rows.size();
            dst_idx = *global_null_idx;
            is_new = true;
          } else {
            dst_idx = *global_null_idx;
          }
        } else {
          const int64_t kv = wl.int_group_keys[gi];
          if (const size_t* found = global_int_groups.Find(kv)) {
            dst_idx = *found;
          } else {
            dst_idx = final_rep_rows.size();
            *global_int_groups.TryEmplace(kv) = dst_idx;
            is_new = true;
          }
        }
        if (is_new) {
          Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
          const Value v =
              wl.int_group_is_null[gi] != 0U
                  ? Value()
                  : (gk0_type == ValueType::kDate
                         ? Value::DateFromDays(wl.int_group_keys[gi])
                         : Value(wl.int_group_keys[gi]));
          populate_group_rep_row(&rep, {v});
          final_rep_rows.push_back(std::move(rep));
          final_group_aggs.push_back(wl.group_aggs[gi]);
        } else {
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.group_aggs[gi][ai], agg_kinds[ai], 1)) {
              return std::optional<Relation>{};
            }
          }
        }
      }
    }
  } else if (two_int_gk) {
    bool any_overflow = false;
    size_t total_worker_entries = 0;
    size_t max_worker_groups = 0;
    for (const auto& wl : locals) {
      if (!wl.group_keys.empty()) {
        any_overflow = true;
      }
      total_worker_entries += wl.int_group_keys.size();
      max_worker_groups = std::max(max_worker_groups, wl.int_group_keys.size());
    }

    // Parallel sharded merge + direct ColumnarTable emission for high-
    // cardinality 2-int-key grouped factorized joins (e.g. LDBC-SNB L2 SF=30
    // with 785K groups): eliminates 785K `Row` + `vector<AggSlotState>` heap
    // allocations and parallelizes both merge and chunk building across 8T!
    if (!any_overflow && !fusion->having && fusion->output_sink == nullptr &&
        locals.size() >= 2 && total_worker_entries >= 16384 && n_gkeys == 2 &&
        n_aggs <= 4) {
      const size_t ncols = fusion->select_items.size();
      enum class EmitSrc : uint8_t { kGk0 = 0, kGk1 = 1, kAgg = 2 };
      struct DirectCol {
        EmitSrc src{EmitSrc::kGk0};
        size_t ai{0};
      };
      std::vector<DirectCol> dcols;
      dcols.reserve(ncols);
      bool all_direct = (ncols > 0);
      const auto matches_gk = [&](size_t col_off, size_t k) -> bool {
        if (col_off == ar_schema_offset[root_ar] + root_group_cols[k] ||
            col_off ==
                ar_schema_offset[gk_refs[k].orig_ar] + gk_refs[k].orig_col) {
          return true;
        }
        if (gk_refs[k].eq_cls.has_value()) {
          for (const auto& [m_ar, m_col] :
               eq_classes[*gk_refs[k].eq_cls].members) {
            if (col_off == ar_schema_offset[m_ar] + m_col) {
              return true;
            }
          }
        }
        return false;
      };
      for (size_t ci = 0; ci < ncols && all_direct; ++ci) {
        const Expression& se = fusion->select_items[ci];
        if (!se) {
          all_direct = false;
          break;
        }
        if (se->Type() == TypeTag::kColumnValue) {
          const auto off = LocalColumnOffset(
              full_active_schema, se->AsColumnValue().GetColumnName());
          if (!off.has_value()) {
            all_direct = false;
            break;
          }
          if (matches_gk(*off, 0)) {
            dcols.push_back(DirectCol{.src = EmitSrc::kGk0, .ai = 0});
          } else if (matches_gk(*off, 1)) {
            dcols.push_back(DirectCol{.src = EmitSrc::kGk1, .ai = 0});
          } else {
            all_direct = false;
            break;
          }
        } else if (se->Type() == TypeTag::kAggregateExp) {
          const AggregateExpression* ptr = &se->AsAggregateExpression();
          size_t found_ai = SIZE_MAX;
          for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
            if (fusion->aggregates[ai] == ptr) {
              found_ai = ai;
              break;
            }
          }
          if (found_ai == SIZE_MAX) {
            all_direct = false;
            break;
          }
          dcols.push_back(DirectCol{.src = EmitSrc::kAgg, .ai = found_ai});
        } else {
          all_direct = false;
          break;
        }
      }

      if (all_direct) {
        const size_t merge_workers =
            ParallelWorkerCount(std::numeric_limits<size_t>::max());
        const size_t n_shards =
            std::max<size_t>(8, std::bit_ceil(merge_workers));
        const size_t shard_mask = n_shards - 1;
        struct EntryRef {
          int64_t packed;
          uint32_t w;
          uint32_t gi;
        };
        std::vector<std::vector<EntryRef>> shard_in(n_shards);
        for (size_t s = 0; s < n_shards; ++s) {
          shard_in[s].reserve((total_worker_entries / n_shards) + 256);
        }
        for (size_t w = 0; w < locals.size(); ++w) {
          const auto& wl = locals[w];
          for (size_t gi = 0; gi < wl.int_group_keys.size(); ++gi) {
            const int64_t pk = wl.int_group_keys[gi];
            uint64_t h = static_cast<uint64_t>(pk) * 0x9E3779B97F4A7C15ULL;
            h ^= h >> 33;
            shard_in[h & shard_mask].push_back(
                EntryRef{.packed = pk,
                         .w = static_cast<uint32_t>(w),
                         .gi = static_cast<uint32_t>(gi)});
          }
        }

        std::vector<std::vector<ColumnarChunk>> shard_chunks(n_shards);
        std::vector<std::vector<ValueType>> shard_types(n_shards);
        std::vector<size_t> shard_rows(n_shards, 0);
        std::atomic<bool> shard_fail{false};

        RETURN_IF_FAIL(RunParallelTasks(merge_workers, [&](size_t worker_id) {
          for (size_t s = worker_id; s < n_shards; s += merge_workers) {
            if (shard_fail.load(std::memory_order_relaxed)) return;
            const auto& refs = shard_in[s];
            if (refs.empty()) continue;
            FlatIntKeyMap<uint32_t> smap;
            smap.Reserve(refs.size());
            std::vector<int64_t> skeys;
            std::vector<AggSlotState> saggs;
            skeys.reserve(refs.size());
            saggs.reserve(refs.size() * n_aggs);
            for (const EntryRef& er : refs) {
              const auto& src_aggs = locals[er.w].group_aggs[er.gi];
              if (const uint32_t* found = smap.Find(er.packed)) {
                const size_t base = static_cast<size_t>(*found) * n_aggs;
                for (size_t ai = 0; ai < n_aggs; ++ai) {
                  if (!MergeAggSlot(&saggs[base + ai], src_aggs[ai],
                                    agg_kinds[ai], 1)) {
                    shard_fail.store(true, std::memory_order_relaxed);
                    return;
                  }
                }
              } else {
                const auto gid = static_cast<uint32_t>(skeys.size());
                *smap.TryEmplace(er.packed) = gid;
                skeys.push_back(er.packed);
                for (size_t ai = 0; ai < n_aggs; ++ai) {
                  saggs.push_back(src_aggs[ai]);
                }
              }
            }
            const size_t ng = skeys.size();
            shard_rows[s] = ng;
            // Determine column types from first non-null value.
            std::vector<ValueType> ctypes(ncols, ValueType::kNull);
            for (size_t ci = 0; ci < ncols; ++ci) {
              if (dcols[ci].src == EmitSrc::kGk0) {
                ctypes[ci] = gk0_type;
              } else if (dcols[ci].src == EmitSrc::kGk1) {
                ctypes[ci] = gk1_type;
              }
            }
            for (size_t gi = 0; gi < ng; ++gi) {
              bool any_unk = false;
              for (size_t ci = 0; ci < ncols; ++ci) {
                if (ctypes[ci] != ValueType::kNull) continue;
                Value cell;
                if (!FinishAggSlot(saggs[(gi * n_aggs) + dcols[ci].ai],
                                   agg_kinds[dcols[ci].ai], &cell)) {
                  shard_fail.store(true, std::memory_order_relaxed);
                  return;
                }
                if (cell.IsNull()) {
                  any_unk = true;
                  continue;
                }
                if (cell.IsUnsigned() || cell.IsInterval() ||
                    (cell.type != ValueType::kInt64 &&
                     cell.type != ValueType::kDate &&
                     cell.type != ValueType::kDouble)) {
                  shard_fail.store(true, std::memory_order_relaxed);
                  return;
                }
                ctypes[ci] = cell.type;
              }
              if (!any_unk) break;
            }
            for (ValueType vt : ctypes) {
              if (vt == ValueType::kNull) {
                shard_fail.store(true, std::memory_order_relaxed);
                return;
              }
            }
            shard_types[s] = ctypes;

            constexpr size_t kChunkRows = 4096;
            shard_chunks[s].reserve((ng + kChunkRows - 1) / kChunkRows);
            for (size_t base = 0; base < ng; base += kChunkRows) {
              const size_t cnt = std::min(kChunkRows, ng - base);
              ColumnarChunk ch;
              ch.rows = cnt;
              ch.columns.resize(ncols);
              for (size_t ci = 0; ci < ncols; ++ci) {
                auto& cc = ch.columns[ci];
                cc.type = ctypes[ci];
                cc.is_uniform = true;
                cc.encoding = ColumnarColumn::Encoding::kFlat;
                if (ctypes[ci] == ValueType::kDouble) {
                  cc.doubles.resize(cnt, 0.0);
                } else {
                  cc.ints.resize(cnt, 0);
                }
              }
              for (size_t r = 0; r < cnt; ++r) {
                const size_t gi = base + r;
                const auto u = static_cast<uint64_t>(skeys[gi]);
                const auto k0 = static_cast<int64_t>(
                    static_cast<int32_t>(static_cast<uint32_t>(u >> 32U)));
                const auto k1 = static_cast<int64_t>(
                    static_cast<int32_t>(static_cast<uint32_t>(u)));
                for (size_t ci = 0; ci < ncols; ++ci) {
                  auto& cc = ch.columns[ci];
                  if (dcols[ci].src == EmitSrc::kGk0) {
                    cc.ints[r] = k0;
                  } else if (dcols[ci].src == EmitSrc::kGk1) {
                    cc.ints[r] = k1;
                  } else {
                    Value cell;
                    if (!FinishAggSlot(saggs[(gi * n_aggs) + dcols[ci].ai],
                                       agg_kinds[dcols[ci].ai], &cell)) {
                      shard_fail.store(true, std::memory_order_relaxed);
                      return;
                    }
                    if (cell.IsNull()) {
                      if (!cc.has_null) {
                        cc.has_null = true;
                        cc.nulls.assign(cnt, 0);
                      }
                      cc.nulls[r] = 1;
                    } else if (cell.type != ctypes[ci] || cell.IsUnsigned() ||
                               cell.IsInterval()) {
                      shard_fail.store(true, std::memory_order_relaxed);
                      return;
                    } else if (ctypes[ci] == ValueType::kDouble) {
                      cc.doubles[r] = cell.value.double_value;
                    } else {
                      cc.ints[r] = cell.value.int_value;
                    }
                  }
                }
              }
              shard_chunks[s].push_back(std::move(ch));
            }
          }
        }));

        if (!shard_fail.load(std::memory_order_relaxed)) {
          // Verify all non-empty shards agree on output column types.
          std::vector<ValueType> final_types;
          bool types_ok = true;
          auto tbl = std::make_shared<ColumnarTable>();
          for (size_t s = 0; s < n_shards; ++s) {
            if (shard_rows[s] == 0) {
              continue;
            }
            if (final_types.empty()) {
              final_types = shard_types[s];
            } else if (shard_types[s] != final_types) {
              types_ok = false;
              break;
            }
            for (auto& ch : shard_chunks[s]) {
              tbl->total_rows += ch.rows;
              tbl->chunks.push_back(std::move(ch));
            }
          }
          if (types_ok && !final_types.empty()) {
            std::vector<Column> out_cols;
            out_cols.reserve(ncols);
            for (size_t ci = 0; ci < ncols; ++ci) {
              const std::string name = ci < fusion->select_names.size() &&
                                               !fusion->select_names[ci].empty()
                                           ? fusion->select_names[ci]
                                           : "col_" + std::to_string(ci);
              out_cols.emplace_back(name, final_types[ci]);
            }
            Relation out(context.execution_runtime());
            out.schema = Schema("", std::move(out_cols));
            out.SetColumnarTable(std::move(tbl), /*uniform_types=*/true);
            if (context.execution_runtime() != nullptr) {
              ++context.execution_runtime()->grouped_join_fusions;
            }
            fusion->fired = true;
            return std::optional<Relation>(std::move(out));
          }
        }
      }
    }

    FlatIntKeyMap<size_t> global_int_groups;
    final_rep_rows.reserve(max_worker_groups);
    final_group_aggs.reserve(max_worker_groups);
    for (const auto& wl : locals) {
      for (size_t gi = 0; gi < wl.int_group_keys.size(); ++gi) {
        const int64_t packed = wl.int_group_keys[gi];
        if (const size_t* found = global_int_groups.Find(packed)) {
          const size_t dst_idx = *found;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.group_aggs[gi][ai], agg_kinds[ai], 1)) {
              return std::optional<Relation>{};
            }
          }
        } else {
          const size_t dst_idx = final_rep_rows.size();
          *global_int_groups.TryEmplace(packed) = dst_idx;
          const auto u = static_cast<uint64_t>(packed);
          const auto k0 = static_cast<int64_t>(
              static_cast<int32_t>(static_cast<uint32_t>(u >> 32U)));
          const auto k1 = static_cast<int64_t>(
              static_cast<int32_t>(static_cast<uint32_t>(u)));
          const Value v0 = gk0_type == ValueType::kDate
                               ? Value::DateFromDays(k0)
                               : Value(k0);
          const Value v1 = gk1_type == ValueType::kDate
                               ? Value::DateFromDays(k1)
                               : Value(k1);
          Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
          populate_group_rep_row(&rep, {v0, v1});
          final_rep_rows.push_back(std::move(rep));
          final_group_aggs.push_back(wl.group_aggs[gi]);
        }
      }
    }
    std::unordered_map<std::string, size_t> global_overflow;
    for (const auto& wl : locals) {
      for (size_t gi = 0; gi < wl.group_keys.size(); ++gi) {
        std::string enc = EncodeKeyTuple(wl.group_keys[gi]);
        auto [it, ins] =
            global_overflow.emplace(std::move(enc), final_rep_rows.size());
        if (ins) {
          Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
          populate_group_rep_row(&rep, wl.group_keys[gi]);
          final_rep_rows.push_back(std::move(rep));
          final_group_aggs.push_back(wl.overflow_group_aggs[gi]);
        } else {
          const size_t dst_idx = it->second;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.overflow_group_aggs[gi][ai], agg_kinds[ai],
                              1)) {
              return std::optional<Relation>{};
            }
          }
        }
      }
    }
  } else {
    std::unordered_map<std::string, size_t> global_groups;
    for (const auto& wl : locals) {
      for (size_t gi = 0; gi < wl.group_keys.size(); ++gi) {
        std::string enc = EncodeKeyTuple(wl.group_keys[gi]);
        auto [it, ins] =
            global_groups.emplace(std::move(enc), final_rep_rows.size());
        if (ins) {
          Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
          populate_group_rep_row(&rep, wl.group_keys[gi]);
          final_rep_rows.push_back(std::move(rep));
          final_group_aggs.push_back(wl.group_aggs[gi]);
        } else {
          const size_t dst_idx = it->second;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.group_aggs[gi][ai], agg_kinds[ai], 1)) {
              return std::optional<Relation>{};
            }
          }
        }
      }
    }
  }

  std::optional<Row> empty_rep;
  if (n_gkeys == 0) {
    empty_rep = Row(std::vector<Value>(full_active_schema.ColumnCount()));
  }
  std::vector<const Relation*> keep_rels;
  keep_rels.reserve(n_active);
  for (const size_t idx : active_rels) {
    keep_rels.push_back(&relations[idx]);
  }
  auto result_or = EmitGroupedProjectionRelation(
      context, full_active_schema, final_rep_rows, final_group_aggs, agg_kinds,
      empty_rep, *fusion, n_active - 1, total_comparisons, keep_rels);
  if (!result_or.HasValue()) {
    if (!IsEagerFallbackStatus(result_or.GetStatus())) {
      return result_or.GetStatus();
    }
    return std::optional<Relation>{};
  }
  fusion->fired = true;
  return std::optional<Relation>(result_or.MoveValue());
}

StatusOr<std::optional<Relation>> TrySmallDimStarDirectAggregate(
    TransactionContext& context, const std::vector<Relation>& relations,
    const std::vector<uint8_t>& absorbed,
    const std::vector<PredicateInfo>& predicates, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion) {
  const bool disabled = ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_SMALL_DIM_DENSE_LOOKUP");
  if (disabled || fusion == nullptr || !fusion->eligible || fusion->fired ||
      outer != nullptr || !ctes.empty() || fusion->rollup_count_distribution ||
      fusion->anti_unmatched_only || fusion->aggregates.empty() ||
      fusion->aggregates.size() > kMaxCollapsedAggs) {
    return std::optional<Relation>{};
  }
  std::vector<size_t> active_rels;
  std::vector<int> rel_to_active(relations.size(), -1);
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i < absorbed.size() && absorbed[i] == 0U) {
      if (relations[i].HasSpill() || relations[i].using_columns != nullptr ||
          relations[i].schema.ColumnCount() == 0) {
        return std::optional<Relation>{};
      }
      rel_to_active[i] = static_cast<int>(active_rels.size());
      active_rels.push_back(i);
    }
  }
  const size_t n_active = active_rels.size();
  if (n_active < 2 || n_active > 5) {
    return std::optional<Relation>{};
  }

  // Pick fact candidate as the largest active relation.
  size_t fact_ar = 0;
  for (size_t ar = 1; ar < n_active; ++ar) {
    if (relations[active_rels[ar]].TotalRows() >
        relations[active_rels[fact_ar]].TotalRows()) {
      fact_ar = ar;
    }
  }
  const Relation& fact_rel = relations[active_rels[fact_ar]];
  if (fact_rel.TotalRows() < 4096) {
    return std::optional<Relation>{};
  }

  struct DimFlatIntCol {
    slot_t dim_col{0};
    std::vector<int64_t> vals;
    std::vector<uint8_t> is_null;
  };
  struct LeafFilter {
    size_t leaf_ar{0};
    slot_t dim_fk_col{0};
    slot_t leaf_pk_col{0};
    ValueType key_type{ValueType::kInt64};
    FlatIntKeyMap<uint8_t> pk_set;
  };
  struct DimLink {
    size_t dim_ar{0};
    slot_t fact_col{0};
    slot_t dim_pk_col{0};
    ValueType key_type{ValueType::kInt64};
    int64_t min_pk{0};
    uint64_t span{0};
    size_t matched_rows{0};
    bool existence_only{false};
    bool flat_int_aggs_only{false};
    std::vector<uint64_t> dense_exists_bits;
    std::vector<Row> dim_rows;
    std::vector<uint32_t> dense_row_idx;
    std::vector<DimFlatIntCol> flat_int_cols;
    std::vector<LeafFilter> leaf_filters;
  };
  struct RawEdge {
    size_t a0{0};
    slot_t c0{0};
    size_t a1{0};
    slot_t c1{0};
    ValueType key_type{ValueType::kInt64};
  };
  std::vector<RawEdge> raw_edges;
  for (const PredicateInfo& p : predicates) {
    if (!p.resolved || p.sources.size() < 2) {
      continue;
    }
    if (p.contains_query || p.sources.size() != 2 ||
        !IsColumnEqualityPredicate(p.expression) ||
        p.expression->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      return std::optional<Relation>{};
    }
    auto sit = p.sources.begin();
    const size_t s0 = *sit++;
    const size_t s1 = *sit;
    if (s0 >= relations.size() || s1 >= relations.size() ||
        rel_to_active[s0] < 0 || rel_to_active[s1] < 0) {
      return std::optional<Relation>{};
    }
    const auto a0 = static_cast<size_t>(rel_to_active[s0]);
    const auto a1 = static_cast<size_t>(rel_to_active[s1]);
    const size_t r0_idx = active_rels[a0];
    const size_t r1_idx = active_rels[a1];

    const BinaryExpression& bin = p.expression->AsBinaryExpression();
    const ColumnName& lhs = bin.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = bin.Right()->AsColumnValue().GetColumnName();
    const auto l0 = LocalColumnOffset(relations[r0_idx].schema, lhs);
    const auto r0 = LocalColumnOffset(relations[r0_idx].schema, rhs);
    const auto l1 = LocalColumnOffset(relations[r1_idx].schema, lhs);
    const auto r1 = LocalColumnOffset(relations[r1_idx].schema, rhs);
    std::optional<slot_t> c0, c1;
    if (l0.has_value() && r1.has_value() && !r0.has_value() &&
        !l1.has_value()) {
      c0 = static_cast<slot_t>(*l0);
      c1 = static_cast<slot_t>(*r1);
    } else if (r0.has_value() && l1.has_value() && !l0.has_value() &&
               !r1.has_value()) {
      c0 = static_cast<slot_t>(*r0);
      c1 = static_cast<slot_t>(*l1);
    } else {
      return std::optional<Relation>{};
    }
    const Column& col0 = relations[r0_idx].schema.GetColumn(*c0);
    const Column& col1 = relations[r1_idx].schema.GetColumn(*c1);
    if (col0.Type() != col1.Type() || col0.IsUnsigned() || col1.IsUnsigned() ||
        (col0.Type() != ValueType::kInt64 && col0.Type() != ValueType::kDate)) {
      return std::optional<Relation>{};
    }
    raw_edges.push_back(
        {.a0 = a0, .c0 = *c0, .a1 = a1, .c1 = *c1, .key_type = col0.Type()});
  }

  std::vector<DimLink> dims;
  std::unordered_map<size_t, size_t> ar_to_dim_idx;
  for (const RawEdge& e : raw_edges) {
    if (e.a0 != fact_ar && e.a1 != fact_ar) {
      continue;
    }
    const size_t d_ar = (e.a0 == fact_ar) ? e.a1 : e.a0;
    const slot_t fc = (e.a0 == fact_ar) ? e.c0 : e.c1;
    const slot_t dc = (e.a0 == fact_ar) ? e.c1 : e.c0;
    auto it = ar_to_dim_idx.find(d_ar);
    if (it != ar_to_dim_idx.end()) {
      const DimLink& dlk = dims[it->second];
      if (dlk.fact_col == fc && dlk.dim_pk_col == dc) {
        continue;
      }
      return std::optional<Relation>{};  // multiple join edges to same dim
    }
    ar_to_dim_idx[d_ar] = dims.size();
    DimLink dlk;
    dlk.dim_ar = d_ar;
    dlk.fact_col = fc;
    dlk.dim_pk_col = dc;
    dlk.key_type = e.key_type;
    dims.push_back(std::move(dlk));
  }
  if (dims.empty()) {
    return std::optional<Relation>{};
  }

  // Attach 1-hop snowflake leaf dims (e.g. kind_type joined to title in JOB J3)
  // as exact PK-unique semijoin filters on their parent direct dim.
  std::unordered_set<size_t> leaf_ars;
  for (const RawEdge& e : raw_edges) {
    if (e.a0 == fact_ar || e.a1 == fact_ar) {
      continue;
    }
    const bool a0_is_dim = ar_to_dim_idx.contains(e.a0);
    const bool a1_is_dim = ar_to_dim_idx.contains(e.a1);
    if (a0_is_dim == a1_is_dim) {
      return std::optional<Relation>{};  // dim-dim edge or 2-hop leaf chain
    }
    const size_t d_ar = a0_is_dim ? e.a0 : e.a1;
    const size_t l_ar = a0_is_dim ? e.a1 : e.a0;
    const slot_t d_fk_col = a0_is_dim ? e.c0 : e.c1;
    const slot_t l_pk_col = a0_is_dim ? e.c1 : e.c0;
    if (!leaf_ars.insert(l_ar).second) {
      return std::optional<Relation>{};  // leaf has multiple edges
    }
    LeafFilter lf;
    lf.leaf_ar = l_ar;
    lf.dim_fk_col = d_fk_col;
    lf.leaf_pk_col = l_pk_col;
    lf.key_type = e.key_type;
    dims[ar_to_dim_idx[d_ar]].leaf_filters.push_back(std::move(lf));
  }
  for (size_t ar = 0; ar < n_active; ++ar) {
    if (ar != fact_ar && !ar_to_dim_idx.contains(ar) &&
        !leaf_ars.contains(ar)) {
      return std::optional<Relation>{};  // disconnected relation
    }
  }

  Schema full_active_schema;
  std::vector<size_t> ar_schema_offset(n_active, 0);
  for (size_t ar = 0; ar < n_active; ++ar) {
    ar_schema_offset[ar] = full_active_schema.ColumnCount();
    full_active_schema = full_active_schema + relations[active_rels[ar]].schema;
  }
  auto resolve_to_ar_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const auto off = LocalColumnOffset(full_active_schema, cn);
    if (!off.has_value()) {
      return std::nullopt;
    }
    for (size_t ar = n_active; ar-- > 0;) {
      if (static_cast<size_t>(*off) >= ar_schema_offset[ar]) {
        return std::make_pair(ar,
                              static_cast<slot_t>(static_cast<size_t>(*off) -
                                                  ar_schema_offset[ar]));
      }
    }
    return std::nullopt;
  };

  struct ColSource {
    size_t ar{0};
    slot_t col{0};
  };
  std::vector<ColSource> gk_sources(fusion->group_keys.size());
  for (size_t k = 0; k < fusion->group_keys.size(); ++k) {
    if (!fusion->group_keys[k] ||
        fusion->group_keys[k]->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    auto res = resolve_to_ar_col(
        fusion->group_keys[k]->AsColumnValue().GetColumnName());
    if (!res.has_value()) {
      return std::optional<Relation>{};
    }
    gk_sources[k] = {.ar = res->first, .col = res->second};
  }

  std::vector<SimpleAggKind> agg_kinds(fusion->aggregates.size());
  std::vector<ColSource> agg_sources(fusion->aggregates.size());
  for (size_t ai = 0; ai < fusion->aggregates.size(); ++ai) {
    auto kind =
        ClassifySimpleAgg(fusion->aggregates[ai], fusion->count_star[ai]);
    if (!kind.has_value()) {
      return std::optional<Relation>{};
    }
    agg_kinds[ai] = *kind;
    if (!fusion->count_star[ai]) {
      const Expression& ch = fusion->aggregates[ai]->Child();
      if (ch->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto res = resolve_to_ar_col(ch->AsColumnValue().GetColumnName());
      if (!res.has_value()) {
        return std::optional<Relation>{};
      }
      agg_sources[ai] = {.ar = res->first, .col = res->second};
    }
  }

  const auto allowed_fn = [&](const ColumnName& cn) -> bool {
    auto res = resolve_to_ar_col(cn);
    if (!res.has_value()) {
      return false;
    }
    return std::ranges::any_of(gk_sources, [&](const ColSource& gs) {
      return gs.ar == res->first && gs.col == res->second;
    });
  };
  if (fusion->having && !AllNonAggColumnsAllowed(fusion->having, allowed_fn)) {
    return std::optional<Relation>{};
  }
  for (const Expression& se : fusion->select_items) {
    if (!AllNonAggColumnsAllowed(se, allowed_fn)) {
      return std::optional<Relation>{};
    }
  }

  const size_t n_aggs = agg_kinds.size();
  const size_t n_gkeys = gk_sources.size();
  const size_t n_dims = dims.size();
  constexpr uint64_t kMaxStarDenseKeySpan = 1ULL << 20U;

  // Leaf snowflake dims must be existence-only (no columns referenced by
  // GROUP BY or aggregates; SELECT/HAVING are already checked against
  // gk_sources by AllNonAggColumnsAllowed).
  if (!leaf_ars.empty()) {
    for (const ColSource& gs : gk_sources) {
      if (leaf_ars.contains(gs.ar)) {
        return std::optional<Relation>{};
      }
    }
    for (size_t ai = 0; ai < n_aggs; ++ai) {
      if (!fusion->count_star[ai] && leaf_ars.contains(agg_sources[ai].ar)) {
        return std::optional<Relation>{};
      }
    }
    for (DimLink& dlk : dims) {
      for (LeafFilter& lf : dlk.leaf_filters) {
        const Relation& lrel = relations[active_rels[lf.leaf_ar]];
        bool bad = false;
        bool dup = false;
        size_t non_null_pks = 0;
        ForEachRelationEntry(
            lrel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
              int64_t kv = 0;
              if (!ReadIntKeyFromEntry(chunk, r, ri, lf.leaf_pk_col,
                                       lf.key_type, &kv, &bad)) {
                return !bad;
              }
              if (lf.pk_set.Find(kv) != nullptr) {
                dup = true;
                return false;
              }
              *lf.pk_set.TryEmplace(kv) = 1U;
              ++non_null_pks;
              return true;
            });
        if (bad || dup || non_null_pks == 0) {
          return std::optional<Relation>{};
        }
      }
    }
  }

  // Lean proofs:
  // -
  // lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/MovieJoinFiltersAndFanout.lean
  // (FixedGender_sound):
  //   discharge a sole constant-value dim GROUP BY key to a 1-group scalar
  //   fold.
  // - lean/TinylambOpt/ResearchProofs/RestartRaces/Goal_JobJ3_PersonPages.lean:
  //   store existence-only dimensions as 1-bit dense bitsets (32x smaller, L1).
  std::optional<Value> const_group_key;
  std::vector<int> agg_flat_col_idx(n_aggs, -1);

  for (size_t di = 0; di < n_dims; ++di) {
    DimLink& dlk = dims[di];
    const Relation& drel = relations[active_rels[dlk.dim_ar]];
    const bool is_const_gk_candidate =
        n_gkeys == 1 && gk_sources[0].ar == dlk.dim_ar;
    auto passes_leaf_filters = [&](const ColumnarChunk* chunk, const Row* r,
                                   size_t ri, bool* out_bad) -> bool {
      for (const LeafFilter& lf : dlk.leaf_filters) {
        int64_t fk = 0;
        if (!ReadIntKeyFromEntry(chunk, r, ri, lf.dim_fk_col, lf.key_type, &fk,
                                 out_bad)) {
          return false;
        }
        if (lf.pk_set.Find(fk) == nullptr) {
          return false;
        }
      }
      return true;
    };
    int64_t bmin = std::numeric_limits<int64_t>::max();
    int64_t bmax = std::numeric_limits<int64_t>::min();
    bool bad = false;
    bool saw_gk_row = false;
    bool all_same_gk = is_const_gk_candidate;
    Value first_gk_val;
    Value scratch_gk_val;
    ForEachRelationEntry(drel, [&](const ColumnarChunk* chunk, const Row* r,
                                   size_t ri) {
      if (!dlk.leaf_filters.empty() &&
          !passes_leaf_filters(chunk, r, ri, &bad)) {
        return !bad;
      }
      int64_t kv = 0;
      if (ReadIntKeyFromEntry(chunk, r, ri, dlk.dim_pk_col, dlk.key_type, &kv,
                              &bad)) {
        bmin = std::min(bmin, kv);
        bmax = std::max(bmax, kv);
      }
      if (bad) {
        return false;
      }
      if (all_same_gk) {
        ReadColValueOrRow(chunk, r, ri, gk_sources[0].col, &scratch_gk_val);
        if (scratch_gk_val.IsNull() || scratch_gk_val.IsCaseInsensitive() ||
            scratch_gk_val.IsInterval() ||
            (saw_gk_row && !(scratch_gk_val == first_gk_val))) {
          all_same_gk = false;
        } else if (!saw_gk_row) {
          first_gk_val = scratch_gk_val;
          if (first_gk_val.type == ValueType::kVarChar &&
              first_gk_val.owned_data.empty() &&
              !first_gk_val.value.varchar_value.empty()) {
            first_gk_val.owned_data.assign(first_gk_val.value.varchar_value);
            first_gk_val.value.varchar_value = first_gk_val.owned_data;
          }
          saw_gk_row = true;
        }
      }
      return true;
    });
    if (bad || bmin > bmax) {
      return std::optional<Relation>{};
    }
    const uint64_t span =
        static_cast<uint64_t>(bmax) - static_cast<uint64_t>(bmin) + 1ULL;
    if (span == 0 || span > kMaxStarDenseKeySpan) {
      return std::optional<Relation>{};
    }
    dlk.min_pk = bmin;
    dlk.span = span;
    if (is_const_gk_candidate && saw_gk_row && all_same_gk) {
      const_group_key = std::move(first_gk_val);
    }

    bool has_live_gk = false;
    for (size_t k = 0; k < n_gkeys; ++k) {
      if (gk_sources[k].ar == dlk.dim_ar &&
          (n_gkeys != 1 || !const_group_key.has_value())) {
        has_live_gk = true;
        break;
      }
    }
    bool has_any_agg = false;
    bool all_aggs_flat_int = true;
    std::vector<size_t> dim_agg_indices;
    for (size_t ai = 0; ai < n_aggs; ++ai) {
      if (!fusion->count_star[ai] && agg_sources[ai].ar == dlk.dim_ar) {
        has_any_agg = true;
        dim_agg_indices.push_back(ai);
        const Column& col = drel.schema.GetColumn(agg_sources[ai].col);
        if ((agg_kinds[ai] != SimpleAggKind::kSum &&
             agg_kinds[ai] != SimpleAggKind::kAvg &&
             agg_kinds[ai] != SimpleAggKind::kCount) ||
            col.Type() != ValueType::kInt64 || col.IsUnsigned() ||
            col.IsInterval()) {
          all_aggs_flat_int = false;
        }
      }
    }

    if (!has_live_gk && !has_any_agg) {
      dlk.existence_only = true;
      dlk.dense_exists_bits.assign(static_cast<size_t>((span + 63ULL) / 64ULL),
                                   0ULL);
      bool dup = false;
      ForEachRelationEntry(
          drel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
            if (!dlk.leaf_filters.empty() &&
                !passes_leaf_filters(chunk, r, ri, &bad)) {
              return !bad;
            }
            int64_t kv = 0;
            if (!ReadIntKeyFromEntry(chunk, r, ri, dlk.dim_pk_col, dlk.key_type,
                                     &kv, &bad)) {
              return !bad;
            }
            const auto off = static_cast<size_t>(
                static_cast<uint64_t>(kv) - static_cast<uint64_t>(dlk.min_pk));
            const uint64_t mask = 1ULL << (off & 63U);
            if ((dlk.dense_exists_bits[off >> 6U] & mask) != 0ULL) {
              dup = true;
              return false;
            }
            dlk.dense_exists_bits[off >> 6U] |= mask;
            ++dlk.matched_rows;
            return true;
          });
      if (bad || dup) {
        return std::optional<Relation>{};
      }
    } else if (!has_live_gk && has_any_agg && all_aggs_flat_int) {
      dlk.flat_int_aggs_only = true;
      dlk.dense_row_idx.assign(static_cast<size_t>(span), kAbsentSlot);
      for (const size_t ai : dim_agg_indices) {
        int existing = -1;
        for (size_t fi = 0; fi < dlk.flat_int_cols.size(); ++fi) {
          if (dlk.flat_int_cols[fi].dim_col == agg_sources[ai].col) {
            existing = static_cast<int>(fi);
            break;
          }
        }
        if (existing < 0) {
          existing = static_cast<int>(dlk.flat_int_cols.size());
          DimFlatIntCol fc;
          fc.dim_col = agg_sources[ai].col;
          fc.vals.reserve(drel.TotalRows());
          fc.is_null.reserve(drel.TotalRows());
          dlk.flat_int_cols.push_back(std::move(fc));
        }
        agg_flat_col_idx[ai] = existing;
      }
      bool dup = false;
      ForEachRelationEntry(
          drel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) {
            if (!dlk.leaf_filters.empty() &&
                !passes_leaf_filters(chunk, r, ri, &bad)) {
              return !bad;
            }
            int64_t kv = 0;
            if (!ReadIntKeyFromEntry(chunk, r, ri, dlk.dim_pk_col, dlk.key_type,
                                     &kv, &bad)) {
              return !bad;
            }
            const auto off = static_cast<size_t>(
                static_cast<uint64_t>(kv) - static_cast<uint64_t>(dlk.min_pk));
            if (dlk.dense_row_idx[off] != kAbsentSlot) {
              dup = true;
              return false;
            }
            const auto ridx = static_cast<uint32_t>(dlk.matched_rows++);
            dlk.dense_row_idx[off] = ridx;
            for (DimFlatIntCol& fc : dlk.flat_int_cols) {
              int64_t av = 0;
              const bool non_null = ReadIntKeyFromEntry(
                  chunk, r, ri, fc.dim_col, ValueType::kInt64, &av, &bad);
              if (bad) {
                return false;
              }
              fc.vals.push_back(non_null ? av : 0);
              fc.is_null.push_back(non_null ? 0U : 1U);
            }
            return true;
          });
      if (bad || dup) {
        return std::optional<Relation>{};
      }
    } else {
      dlk.dense_row_idx.assign(static_cast<size_t>(span), kAbsentSlot);
      bool dup = false;
      ForEachRelationEntry(drel, [&](const ColumnarChunk* chunk, const Row* r,
                                     size_t ri) {
        if (!dlk.leaf_filters.empty() &&
            !passes_leaf_filters(chunk, r, ri, &bad)) {
          return !bad;
        }
        Row row_copy;
        if (r != nullptr) {
          row_copy = *r;
        } else {
          row_copy.values_.resize(chunk->columns.size());
          for (size_t c = 0; c < chunk->columns.size(); ++c) {
            chunk->columns[c].WriteValueInto(ri, &row_copy.values_[c]);
          }
        }
        EnsureOwnedStringValues(&row_copy);
        int64_t kv = 0;
        if (ReadIntKeyCell(row_copy[dlk.dim_pk_col], dlk.key_type, &kv, &bad)) {
          const auto off = static_cast<size_t>(
              static_cast<uint64_t>(kv) - static_cast<uint64_t>(dlk.min_pk));
          if (dlk.dense_row_idx[off] != kAbsentSlot) {
            dup = true;
            return false;
          }
          dlk.dense_row_idx[off] = static_cast<uint32_t>(dlk.dim_rows.size());
          ++dlk.matched_rows;
        }
        dlk.dim_rows.push_back(std::move(row_copy));
        return !bad;
      });
      if (bad || dup) {
        return std::optional<Relation>{};
      }
    }
  }

  // Static selectivity + L1-resident existence-only dimension probe ordering
  // heuristic (note: Goal_JobJ3_ProbeSchedule.lean refuted greedy per-morsel
  // cache-oblivious scheduling, so we use static whole-dim selectivity rather
  // than per-morsel greedy switching).
  std::vector<size_t> probe_order(n_dims);
  for (size_t di = 0; di < n_dims; ++di) {
    probe_order[di] = di;
  }
  std::ranges::sort(probe_order, [&](size_t a, size_t b) {
    const double sel_a =
        static_cast<double>(dims[a].matched_rows) /
        static_cast<double>(std::max<uint64_t>(1, dims[a].span));
    const double sel_b =
        static_cast<double>(dims[b].matched_rows) /
        static_cast<double>(std::max<uint64_t>(1, dims[b].span));
    const double score_a = sel_a * (dims[a].existence_only ? 0.5 : 1.0);
    const double score_b = sel_b * (dims[b].existence_only ? 0.5 : 1.0);
    return score_a < score_b;
  });

  // Pre-index small dimension-side group keys into dense integer codes so
  // multi-million-row fact scans (e.g. TPC-DS DS_INV 11.7M rows, DS_CS_AGG,
  // DS_WS_AGG) accumulate directly into a flat per-worker array with zero
  // per-row string allocation, Value copying, or hash-table probing.
  bool use_dense_dim_groups = (n_gkeys > 0 && !const_group_key.has_value());
  std::vector<size_t> gk_dim_idx(n_gkeys, 0);
  std::vector<size_t> gk_cards(n_gkeys, 0);
  std::vector<std::vector<uint32_t>> gk_dim_codes(n_gkeys);
  std::vector<std::vector<Value>> gk_unique_vals(n_gkeys);
  size_t dense_total_groups = 1;
  if (use_dense_dim_groups) {
    constexpr size_t kMaxDenseDimGroups = 65536;
    for (size_t k = 0; k < n_gkeys; ++k) {
      if (gk_sources[k].ar == fact_ar) {
        use_dense_dim_groups = false;
        break;
      }
      const auto dit = ar_to_dim_idx.find(gk_sources[k].ar);
      if (dit == ar_to_dim_idx.end()) {
        use_dense_dim_groups = false;
        break;
      }
      const size_t di = dit->second;
      const DimLink& dlk = dims[di];
      if (dlk.existence_only || dlk.flat_int_aggs_only) {
        use_dense_dim_groups = false;
        break;
      }
      gk_dim_idx[k] = di;
      const size_t nrows = dlk.dim_rows.size();
      gk_dim_codes[k].resize(nrows, 0);
      std::unordered_map<std::string, uint32_t> val_to_code;
      val_to_code.reserve(std::min<size_t>(nrows, 1024));
      std::vector<Value> single(1);
      for (size_t r = 0; r < nrows; ++r) {
        const Value& v = dlk.dim_rows[r][gk_sources[k].col];
        if (v.IsCaseInsensitive() || v.IsInterval()) {
          use_dense_dim_groups = false;
          break;
        }
        single[0] = v;
        std::string enc = EncodeKeyTuple(single);
        auto [it, ins] = val_to_code.emplace(
            std::move(enc), static_cast<uint32_t>(gk_unique_vals[k].size()));
        if (ins) {
          Value owned = v;
          if (owned.type == ValueType::kVarChar && owned.owned_data.empty() &&
              !owned.value.varchar_value.empty()) {
            owned.owned_data.assign(owned.value.varchar_value);
            owned.value.varchar_value = owned.owned_data;
          }
          gk_unique_vals[k].push_back(std::move(owned));
        }
        gk_dim_codes[k][r] = it->second;
      }
      if (!use_dense_dim_groups) {
        break;
      }
      const size_t card = gk_unique_vals[k].size();
      if (card == 0 || card > kMaxDenseDimGroups / dense_total_groups) {
        use_dense_dim_groups = false;
        break;
      }
      gk_cards[k] = card;
      dense_total_groups *= card;
    }
  }
  std::vector<size_t> agg_dim_idx(n_aggs, 0);
  for (size_t ai = 0; ai < n_aggs; ++ai) {
    if (!fusion->count_star[ai] && agg_sources[ai].ar != fact_ar) {
      agg_dim_idx[ai] = ar_to_dim_idx[agg_sources[ai].ar];
    }
  }

  // Parallel scan of `fact_rel` with O(1) dense dim lookups.
  const size_t total_fact = fact_rel.TotalRows();
  const size_t workers =
      ParallelWorkerCount(std::max<size_t>(1, total_fact / 16384));

  struct WorkerLocal {
    bool has_scalar{false};
    std::vector<AggSlotState> scalar_aggs;
    std::vector<uint8_t> dense_present;
    std::vector<AggSlotState> dense_aggs;
    std::unordered_map<std::string, uint32_t> str_map;
    std::vector<std::vector<Value>> group_keys;
    std::vector<std::vector<AggSlotState>> group_aggs;
    uint64_t comparisons{0};
    bool invalid{false};
  };
  std::vector<WorkerLocal> locals(workers);
  for (auto& wl : locals) {
    if (n_gkeys == 0 || const_group_key.has_value()) {
      wl.scalar_aggs.resize(n_aggs);
    } else if (use_dense_dim_groups) {
      wl.dense_present.assign(dense_total_groups, 0);
      wl.dense_aggs.resize(dense_total_groups * n_aggs);
    }
  }

  // Fast chunk-level raw-pointer path for 2-dim star-schema grouped aggregates
  // (e.g. TPC-DS DS_INV 11.7M rows, DS_CS_AGG, DS_WS_AGG): composes
  // (dim_pk -> group_code) into a single flat LUT per dim and hoists raw
  // column pointers once per chunk, eliminating per-row callbacks and
  // per-row encoding/aggregate dispatch.
  bool ran_fast_2dim_chunk = false;
  if (fact_rel.HasColumnarOnly() && use_dense_dim_groups && n_dims == 2 &&
      n_gkeys == 2 && n_aggs >= 1 && n_aggs <= 2 &&
      gk_dim_idx[0] != gk_dim_idx[1] && !dims[0].existence_only &&
      !dims[1].existence_only) {
    bool aggs_fast_ok = true;
    std::array<bool, 2> agg_is_dbl{false, false};
    for (size_t ai = 0; ai < n_aggs; ++ai) {
      if (fusion->count_star[ai]) {
        continue;
      }
      if (agg_sources[ai].ar != fact_ar) {
        aggs_fast_ok = false;
        break;
      }
      const SimpleAggKind ak = agg_kinds[ai];
      if (ak != SimpleAggKind::kSum && ak != SimpleAggKind::kAvg &&
          ak != SimpleAggKind::kCount) {
        aggs_fast_ok = false;
        break;
      }
      const Column& ac = fact_rel.schema.GetColumn(agg_sources[ai].col);
      if (ac.IsUnsigned() ||
          (ac.Type() != ValueType::kInt64 && ac.Type() != ValueType::kDouble)) {
        aggs_fast_ok = false;
        break;
      }
      agg_is_dbl[ai] = (ac.Type() == ValueType::kDouble);
    }
    const auto& fchunks = fact_rel.columnar->chunks;
    if (aggs_fast_ok && !fchunks.empty()) {
      const size_t d0 = gk_dim_idx[0];
      const size_t d1 = gk_dim_idx[1];
      const slot_t fc0 = dims[d0].fact_col;
      const slot_t fc1 = dims[d1].fact_col;
      bool all_flat = true;
      for (const ColumnarChunk& ch : fchunks) {
        if (ch.rows == 0) {
          continue;
        }
        const auto& c0 = ch.columns[fc0];
        const auto& c1 = ch.columns[fc1];
        if (c0.encoding != ColumnarColumn::Encoding::kFlat || !c0.is_uniform ||
            c0.is_unsigned ||
            (c0.type != ValueType::kInt64 && c0.type != ValueType::kDate) ||
            c1.encoding != ColumnarColumn::Encoding::kFlat || !c1.is_uniform ||
            c1.is_unsigned ||
            (c1.type != ValueType::kInt64 && c1.type != ValueType::kDate)) {
          all_flat = false;
          break;
        }
        for (size_t ai = 0; ai < n_aggs; ++ai) {
          if (fusion->count_star[ai]) {
            continue;
          }
          const auto& ac = ch.columns[agg_sources[ai].col];
          if (ac.encoding != ColumnarColumn::Encoding::kFlat ||
              !ac.is_uniform || ac.is_unsigned ||
              ac.type !=
                  (agg_is_dbl[ai] ? ValueType::kDouble : ValueType::kInt64)) {
            all_flat = false;
            break;
          }
        }
        if (!all_flat) {
          break;
        }
      }
      if (all_flat) {
        ran_fast_2dim_chunk = true;
        const size_t card1 = gk_cards[1];
        std::vector<uint32_t> lut0(dims[d0].dense_row_idx.size(), kAbsentSlot);
        for (size_t i = 0; i < lut0.size(); ++i) {
          const uint32_t ri = dims[d0].dense_row_idx[i];
          if (ri != kAbsentSlot) {
            lut0[i] = static_cast<uint32_t>(gk_dim_codes[0][ri] * card1);
          }
        }
        std::vector<uint32_t> lut1(dims[d1].dense_row_idx.size(), kAbsentSlot);
        for (size_t i = 0; i < lut1.size(); ++i) {
          const uint32_t ri = dims[d1].dense_row_idx[i];
          if (ri != kAbsentSlot) {
            lut1[i] = gk_dim_codes[1][ri];
          }
        }
        const auto min0_u = static_cast<uint64_t>(dims[d0].min_pk);
        const uint64_t span0 = dims[d0].span;
        const auto min1_u = static_cast<uint64_t>(dims[d1].min_pk);
        const uint64_t span1 = dims[d1].span;
        const uint32_t* __restrict p_lut0 = lut0.data();
        const uint32_t* __restrict p_lut1 = lut1.data();
        const size_t nchunks = fchunks.size();
        const size_t cworkers = std::min<size_t>(workers, nchunks);
        RETURN_IF_FAIL(RunParallelTasks(cworkers, [&](size_t w) -> Status {
          WorkerLocal& wl = locals[w];
          const size_t c_begin = (nchunks * w) / cworkers;
          const size_t c_end = (nchunks * (w + 1)) / cworkers;
          uint8_t* __restrict seen = wl.dense_present.data();
          std::array<std::vector<uint64_t>, 2> w_cnt;
          std::array<std::vector<__int128_t>, 2> w_sum_i;
          std::array<std::vector<__int128_t>, 2> w_pos_i;
          std::array<std::vector<__int128_t>, 2> w_neg_i;
          std::array<std::vector<double>, 2> w_sum_d;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            w_cnt[ai].assign(dense_total_groups, 0);
            if (!fusion->count_star[ai] &&
                agg_kinds[ai] != SimpleAggKind::kCount) {
              if (agg_is_dbl[ai]) {
                w_sum_d[ai].assign(dense_total_groups, 0.0);
              } else {
                w_sum_i[ai].assign(dense_total_groups, 0);
                w_pos_i[ai].assign(dense_total_groups, 0);
                w_neg_i[ai].assign(dense_total_groups, 0);
              }
            }
          }
          uint64_t cmps = 0;
          for (size_t ci = c_begin; ci < c_end; ++ci) {
            const ColumnarChunk& ch = fchunks[ci];
            const size_t nr = ch.rows;
            if (nr == 0) continue;
            const auto& col0 = ch.columns[fc0];
            const auto& col1 = ch.columns[fc1];
            const int64_t* __restrict fk0 = col0.ints.data();
            const uint8_t* __restrict fn0 =
                col0.has_null ? col0.nulls.data() : nullptr;
            const int64_t* __restrict fk1 = col1.ints.data();
            const uint8_t* __restrict fn1 =
                col1.has_null ? col1.nulls.data() : nullptr;

            // Ultra-fast specialized loop for 1 INT64 SUM/AVG (e.g. DS_INV).
            if (n_aggs == 1 && !fusion->count_star[0] && !agg_is_dbl[0] &&
                (agg_kinds[0] == SimpleAggKind::kSum ||
                 agg_kinds[0] == SimpleAggKind::kAvg)) {
              const auto& acol = ch.columns[agg_sources[0].col];
              const int64_t* __restrict av = acol.ints.data();
              const uint8_t* __restrict an =
                  acol.has_null ? acol.nulls.data() : nullptr;
              uint64_t* __restrict cnt0 = w_cnt[0].data();
              __int128_t* __restrict sum0 = w_sum_i[0].data();
              __int128_t* __restrict pos0 = w_pos_i[0].data();
              __int128_t* __restrict neg0 = w_neg_i[0].data();
              if (fn0 == nullptr && fn1 == nullptr && an == nullptr) {
                for (size_t r = 0; r < nr; ++r) {
                  const uint64_t o0 = static_cast<uint64_t>(fk0[r]) - min0_u;
                  if (o0 >= span0) continue;
                  const uint32_t g0 = p_lut0[o0];
                  if (g0 == kAbsentSlot) continue;
                  const uint64_t o1 = static_cast<uint64_t>(fk1[r]) - min1_u;
                  if (o1 >= span1) continue;
                  const uint32_t g1 = p_lut1[o1];
                  if (g1 == kAbsentSlot) continue;
                  const uint32_t gid = g0 + g1;
                  ++cmps;
                  seen[gid] = 1;
                  const int64_t v = av[r];
                  sum0[gid] += v;
                  if (v > 0) {
                    pos0[gid] += v;
                  } else if (v < 0) {
                    neg0[gid] += v;
                  }
                  ++cnt0[gid];
                }
              } else {
                for (size_t r = 0; r < nr; ++r) {
                  if ((fn0 != nullptr && fn0[r] != 0U) ||
                      (fn1 != nullptr && fn1[r] != 0U)) {
                    continue;
                  }
                  const uint64_t o0 = static_cast<uint64_t>(fk0[r]) - min0_u;
                  if (o0 >= span0) continue;
                  const uint32_t g0 = p_lut0[o0];
                  if (g0 == kAbsentSlot) continue;
                  const uint64_t o1 = static_cast<uint64_t>(fk1[r]) - min1_u;
                  if (o1 >= span1) continue;
                  const uint32_t g1 = p_lut1[o1];
                  if (g1 == kAbsentSlot) continue;
                  const uint32_t gid = g0 + g1;
                  ++cmps;
                  seen[gid] = 1;
                  if (an == nullptr || an[r] == 0U) {
                    const int64_t v = av[r];
                    sum0[gid] += v;
                    if (v > 0) {
                      pos0[gid] += v;
                    } else if (v < 0) {
                      neg0[gid] += v;
                    }
                    ++cnt0[gid];
                  }
                }
              }
              continue;
            }

            std::array<const int64_t*, 2> ai_ptr{nullptr, nullptr};
            std::array<const double*, 2> ad_ptr{nullptr, nullptr};
            std::array<const uint8_t*, 2> an_ptr{nullptr, nullptr};
            for (size_t ai = 0; ai < n_aggs; ++ai) {
              if (fusion->count_star[ai]) continue;
              const auto& acol = ch.columns[agg_sources[ai].col];
              if (agg_is_dbl[ai]) {
                ad_ptr[ai] = acol.doubles.data();
              } else {
                ai_ptr[ai] = acol.ints.data();
              }
              an_ptr[ai] = acol.has_null ? acol.nulls.data() : nullptr;
            }
            for (size_t r = 0; r < nr; ++r) {
              if ((fn0 != nullptr && fn0[r] != 0U) ||
                  (fn1 != nullptr && fn1[r] != 0U)) {
                continue;
              }
              const uint64_t o0 = static_cast<uint64_t>(fk0[r]) - min0_u;
              if (o0 >= span0) continue;
              const uint32_t g0 = p_lut0[o0];
              if (g0 == kAbsentSlot) continue;
              const uint64_t o1 = static_cast<uint64_t>(fk1[r]) - min1_u;
              if (o1 >= span1) continue;
              const uint32_t g1 = p_lut1[o1];
              if (g1 == kAbsentSlot) continue;
              const uint32_t gid = g0 + g1;
              ++cmps;
              seen[gid] = 1;
              for (size_t ai = 0; ai < n_aggs; ++ai) {
                if (fusion->count_star[ai]) {
                  ++w_cnt[ai][gid];
                } else if (an_ptr[ai] == nullptr || an_ptr[ai][r] == 0U) {
                  ++w_cnt[ai][gid];
                  if (agg_kinds[ai] != SimpleAggKind::kCount) {
                    if (agg_is_dbl[ai]) {
                      w_sum_d[ai][gid] += ad_ptr[ai][r];
                    } else {
                      const int64_t v = ai_ptr[ai][r];
                      w_sum_i[ai][gid] += v;
                      if (v > 0) {
                        w_pos_i[ai][gid] += v;
                      } else if (v < 0) {
                        w_neg_i[ai][gid] += v;
                      }
                    }
                  }
                }
              }
            }
          }
          wl.comparisons = cmps;
          for (size_t gid = 0; gid < dense_total_groups; ++gid) {
            if (seen[gid] == 0U) continue;
            AggSlotState* dst = wl.dense_aggs.data() + (gid * n_aggs);
            for (size_t ai = 0; ai < n_aggs; ++ai) {
              dst[ai].count = w_cnt[ai][gid];
              if (!fusion->count_star[ai] &&
                  agg_kinds[ai] != SimpleAggKind::kCount &&
                  w_cnt[ai][gid] > 0) {
                if (agg_is_dbl[ai]) {
                  dst[ai].numeric_mode = 2;
                  dst[ai].sum_dbl = w_sum_d[ai][gid];
                } else {
                  dst[ai].numeric_mode = 1;
                  dst[ai].sum_i128 = w_sum_i[ai][gid];
                  dst[ai].pos_i128 = w_pos_i[ai][gid];
                  dst[ai].neg_i128 = w_neg_i[ai][gid];
                }
              }
            }
          }
          return Status::kSuccess;
        }));
      }
    }
  }

  if (!ran_fast_2dim_chunk) {
    RETURN_IF_FAIL(ParallelForEachRelationEntryRange(
        fact_rel, workers, [&](size_t w, auto&& iter_fn) {
          WorkerLocal& wl = locals[w];
          std::vector<uint32_t> dim_ridx(n_dims);
          std::vector<Value> gk_vals(use_dense_dim_groups ? 0 : n_gkeys);
          iter_fn([&](const ColumnarChunk* chunk, const Row* fr,
                      size_t ri) -> bool {
            for (const size_t di : probe_order) {
              const DimLink& dlk = dims[di];
              int64_t fk = 0;
              if (!ReadIntKeyFromEntry(chunk, fr, ri, dlk.fact_col,
                                       dlk.key_type, &fk, &wl.invalid)) {
                return !wl.invalid;
              }
              const uint64_t off =
                  static_cast<uint64_t>(fk) - static_cast<uint64_t>(dlk.min_pk);
              if (off >= dlk.span) return true;
              if (dlk.existence_only) {
                if (((dlk.dense_exists_bits[off >> 6U] >> (off & 63U)) &
                     1ULL) == 0ULL) {
                  return true;
                }
              } else {
                const uint32_t ridx = dlk.dense_row_idx[off];
                if (ridx == kAbsentSlot) return true;
                dim_ridx[di] = ridx;
              }
            }
            wl.comparisons += 1;

            auto read_cell_into = [&](const ColSource& cs, Value* out) {
              if (cs.ar == fact_ar) {
                ReadColValueOrRow(chunk, fr, ri, cs.col, out);
                return;
              }
              const size_t di = ar_to_dim_idx[cs.ar];
              *out = dims[di].dim_rows[dim_ridx[di]][cs.col];
            };

            AggSlotState* dst = nullptr;
            if (n_gkeys == 0 || const_group_key.has_value()) {
              wl.has_scalar = true;
              dst = wl.scalar_aggs.data();
            } else if (use_dense_dim_groups) {
              size_t gid = 0;
              for (size_t k = 0; k < n_gkeys; ++k) {
                gid = (gid * gk_cards[k]) +
                      gk_dim_codes[k][dim_ridx[gk_dim_idx[k]]];
              }
              wl.dense_present[gid] = 1;
              dst = wl.dense_aggs.data() + (gid * n_aggs);
            } else {
              for (size_t k = 0; k < n_gkeys; ++k) {
                read_cell_into(gk_sources[k], &gk_vals[k]);
                if (gk_vals[k].IsCaseInsensitive() || gk_vals[k].IsInterval()) {
                  wl.invalid = true;
                  return false;
                }
              }
              std::string enc = EncodeKeyTuple(gk_vals);
              auto [it, ins] = wl.str_map.emplace(
                  std::move(enc), static_cast<uint32_t>(wl.group_aggs.size()));
              if (ins) {
                std::vector<Value> owned = gk_vals;
                for (Value& v : owned) {
                  if (v.type == ValueType::kVarChar && v.owned_data.empty() &&
                      !v.value.varchar_value.empty()) {
                    v.owned_data.assign(v.value.varchar_value);
                    v.value.varchar_value = v.owned_data;
                  }
                }
                wl.group_keys.push_back(std::move(owned));
                wl.group_aggs.emplace_back(n_aggs);
              }
              dst = wl.group_aggs[it->second].data();
            }

            Value agg_tmp;
            for (size_t ai = 0; ai < n_aggs; ++ai) {
              if (fusion->count_star[ai]) {
                ++dst[ai].count;
              } else if (agg_sources[ai].ar == fact_ar) {
                if (!AddEntryCellWithWeight(&dst[ai], agg_kinds[ai], chunk, fr,
                                            ri, agg_sources[ai].col, 1)) {
                  wl.invalid = true;
                  return false;
                }
              } else if (agg_flat_col_idx[ai] >= 0) {
                const size_t di = agg_dim_idx[ai];
                const DimFlatIntCol& fc =
                    dims[di].flat_int_cols[static_cast<size_t>(
                        agg_flat_col_idx[ai])];
                const uint32_t ridx = dim_ridx[di];
                if (fc.is_null[ridx] == 0U) {
                  AggSlotState& st = dst[ai];
                  if (agg_kinds[ai] == SimpleAggKind::kCount) {
                    ++st.count;
                  } else {
                    if (st.numeric_mode == 0) {
                      st.numeric_mode = 1;
                    }
                    const int64_t iv = fc.vals[ridx];
                    st.sum_i128 += iv;
                    if (iv > 0) {
                      st.pos_i128 += iv;
                    } else if (iv < 0) {
                      st.neg_i128 += iv;
                    }
                    ++st.count;
                  }
                }
              } else {
                read_cell_into(agg_sources[ai], &agg_tmp);
                if (!AddValueWithWeight(&dst[ai], agg_kinds[ai], agg_tmp, 1)) {
                  wl.invalid = true;
                  return false;
                }
              }
            }
            return true;
          });
        }));
  }

  uint64_t total_comparisons = 0;
  for (const auto& wl : locals) {
    if (wl.invalid) {
      return std::optional<Relation>{};
    }
    total_comparisons += wl.comparisons;
  }

  std::vector<Row> final_rep_rows;
  std::vector<std::vector<AggSlotState>> final_group_aggs;
  if (n_gkeys == 0 || const_group_key.has_value()) {
    bool any = false;
    std::vector<AggSlotState> merged(n_aggs);
    for (const auto& wl : locals) {
      if (!wl.has_scalar) {
        continue;
      }
      any = true;
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        if (!MergeAggSlot(&merged[ai], wl.scalar_aggs[ai], agg_kinds[ai], 1)) {
          return std::optional<Relation>{};
        }
      }
    }
    if (any) {
      Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
      if (const_group_key.has_value()) {
        rep.values_[ar_schema_offset[gk_sources[0].ar] + gk_sources[0].col] =
            *const_group_key;
        EnsureOwnedStringValues(&rep);
      }
      final_rep_rows.push_back(std::move(rep));
      final_group_aggs.push_back(std::move(merged));
    }
  } else if (use_dense_dim_groups) {
    for (size_t gid = 0; gid < dense_total_groups; ++gid) {
      bool any = false;
      std::vector<AggSlotState> merged(n_aggs);
      for (const auto& wl : locals) {
        if (wl.dense_present[gid] == 0U) {
          continue;
        }
        any = true;
        const AggSlotState* src = wl.dense_aggs.data() + (gid * n_aggs);
        for (size_t ai = 0; ai < n_aggs; ++ai) {
          if (!MergeAggSlot(&merged[ai], src[ai], agg_kinds[ai], 1)) {
            return std::optional<Relation>{};
          }
        }
      }
      if (!any) {
        continue;
      }
      Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
      size_t rem = gid;
      for (size_t k = n_gkeys; k > 0; --k) {
        const size_t ki = k - 1;
        const size_t code = rem % gk_cards[ki];
        rem /= gk_cards[ki];
        rep.values_[ar_schema_offset[gk_sources[ki].ar] + gk_sources[ki].col] =
            gk_unique_vals[ki][code];
      }
      EnsureOwnedStringValues(&rep);
      final_rep_rows.push_back(std::move(rep));
      final_group_aggs.push_back(std::move(merged));
    }
  } else {
    std::unordered_map<std::string, size_t> global_groups;
    for (const auto& wl : locals) {
      for (size_t gi = 0; gi < wl.group_keys.size(); ++gi) {
        std::string enc = EncodeKeyTuple(wl.group_keys[gi]);
        auto [it, ins] =
            global_groups.emplace(std::move(enc), final_rep_rows.size());
        if (ins) {
          Row rep(std::vector<Value>(full_active_schema.ColumnCount()));
          for (size_t k = 0; k < n_gkeys; ++k) {
            rep.values_[ar_schema_offset[gk_sources[k].ar] +
                        gk_sources[k].col] = wl.group_keys[gi][k];
          }
          EnsureOwnedStringValues(&rep);
          final_rep_rows.push_back(std::move(rep));
          final_group_aggs.push_back(wl.group_aggs[gi]);
        } else {
          const size_t dst_idx = it->second;
          for (size_t ai = 0; ai < n_aggs; ++ai) {
            if (!MergeAggSlot(&final_group_aggs[dst_idx][ai],
                              wl.group_aggs[gi][ai], agg_kinds[ai], 1)) {
              return std::optional<Relation>{};
            }
          }
        }
      }
    }
  }

  std::optional<Row> empty_rep;
  if (n_gkeys == 0) {
    empty_rep = Row(std::vector<Value>(full_active_schema.ColumnCount()));
  }
  std::vector<const Relation*> keep_rels;
  keep_rels.reserve(n_active);
  for (const size_t idx : active_rels) {
    keep_rels.push_back(&relations[idx]);
  }
  auto result_or = EmitGroupedProjectionRelation(
      context, full_active_schema, final_rep_rows, final_group_aggs, agg_kinds,
      empty_rep, *fusion, n_dims, total_comparisons, keep_rels);
  if (!result_or.HasValue()) {
    if (!IsEagerFallbackStatus(result_or.GetStatus())) {
      return result_or.GetStatus();
    }
    return std::optional<Relation>{};
  }
  fusion->fired = true;
  return std::optional<Relation>(result_or.MoveValue());
}

namespace {

StatusOr<std::optional<Relation>> TrySmallDimStarDirectAggregateImpl(
    TransactionContext& context, const Table& fact_table,
    const TlcsFile* fact_tlcs, const LSTableStore* fact_store, size_t fact_idx,
    const std::vector<Expression>& fact_local_preds,
    const std::vector<Relation>& relations,
    const std::vector<uint8_t>& absorbed,
    const std::vector<PredicateInfo>& predicates, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion,
    std::optional<double> lower_bound = std::nullopt) {
  constexpr size_t kMaxStarAggs = PaxCompressedJit::Star2DimAggSpec::kMaxAggs;
  constexpr size_t kMaxStarDims =
      2 + PaxCompressedJit::Star2DimAggSpec::kMaxExtraDims;
  const bool use_tlcs = (fact_tlcs != nullptr);
  const bool use_ls = (!use_tlcs && fact_store != nullptr);
  if ((!use_tlcs && !use_ls) ||
      (use_tlcs &&
       (fact_tlcs->BlockCount() == 0 || fact_tlcs->TotalRows() == 0)) ||
      (use_ls && (fact_store->blocks.empty() || fact_store->total_rows == 0 ||
                  fact_store->is_block_lazy)) ||
      fusion == nullptr || !fusion->eligible || fusion->fired ||
      fusion->aggregates.empty() || fusion->aggregates.size() > kMaxStarAggs ||
      fusion->rollup_count_distribution || fusion->anti_unmatched_only ||
      outer != nullptr || !ctes.empty()) {
    return std::optional<Relation>{};
  }
  if (!PaxCompressedJit::IsAvailable()) {
    return std::optional<Relation>{};
  }
  if (fact_idx >= relations.size() ||
      (fact_idx < absorbed.size() && absorbed[fact_idx] != 0U)) {
    return std::optional<Relation>{};
  }

  // The grouped product scan can also run without any dimension joins.
  std::vector<size_t> active_rels;
  size_t fact_ar = 0;
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i < absorbed.size() && absorbed[i] != 0U) {
      continue;
    }
    if (i == fact_idx) {
      fact_ar = active_rels.size();
    } else if (relations[i].HasSpill()) {
      return std::optional<Relation>{};
    }
    active_rels.push_back(i);
  }
  const size_t n_active = active_rels.size();
  if ((n_active < 2 && !lower_bound) || n_active > 1 + kMaxStarDims) {
    return std::optional<Relation>{};
  }
  const size_t n_dims = n_active - 1;
  std::unordered_map<size_t, size_t> rel_to_ar;
  for (size_t ar = 0; ar < n_active; ++ar) {
    rel_to_ar[active_rels[ar]] = ar;
  }

  // Parse `n_dims` binary equijoin edges connecting fact to each dimension.
  struct DimEdge {
    size_t dim_ar{0};
    slot_t fact_col{0};
    slot_t dim_pk_col{0};
    ValueType key_type{ValueType::kInt64};
    int64_t min_pk{0};
    uint64_t span{0};
    std::vector<uint32_t> dense_row_idx;
    std::vector<uint64_t> dense_bits;
    std::vector<uint32_t> row_to_code;
    std::vector<int64_t> pks;
    std::vector<std::vector<Value>> unique_gkey_tuples;
    std::vector<size_t> gkey_indices;
    std::vector<slot_t> gkey_dim_cols;
  };
  std::vector<DimEdge> dims;
  std::unordered_map<size_t, size_t> ar_to_dim;
  for (const PredicateInfo& p : predicates) {
    if (!p.resolved || p.sources.size() < 2) {
      continue;
    }
    if (p.contains_query || p.sources.size() != 2 ||
        !IsColumnEqualityPredicate(p.expression) ||
        p.expression->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      return std::optional<Relation>{};
    }
    auto it = p.sources.begin();
    const size_t r0 = *it++;
    const size_t r1 = *it;
    auto it0 = rel_to_ar.find(r0);
    auto it1 = rel_to_ar.find(r1);
    if (it0 == rel_to_ar.end() || it1 == rel_to_ar.end()) {
      return std::optional<Relation>{};
    }
    const size_t a0 = it0->second;
    const size_t a1 = it1->second;
    if (a0 != fact_ar && a1 != fact_ar) {
      return std::optional<Relation>{};
    }
    const BinaryExpression& bin = p.expression->AsBinaryExpression();
    const ColumnName& lhs = bin.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = bin.Right()->AsColumnValue().GetColumnName();
    const auto l0 = LocalColumnOffset(relations[r0].schema, lhs);
    const auto r0_off = LocalColumnOffset(relations[r0].schema, rhs);
    const auto l1 = LocalColumnOffset(relations[r1].schema, lhs);
    const auto r1_off = LocalColumnOffset(relations[r1].schema, rhs);
    slot_t c0 = 0, c1 = 0;
    if (l0.has_value() && r1_off.has_value() && !r0_off.has_value() &&
        !l1.has_value()) {
      c0 = static_cast<slot_t>(*l0);
      c1 = static_cast<slot_t>(*r1_off);
    } else if (r0_off.has_value() && l1.has_value() && !l0.has_value() &&
               !r1_off.has_value()) {
      c0 = static_cast<slot_t>(*r0_off);
      c1 = static_cast<slot_t>(*l1);
    } else {
      return std::optional<Relation>{};
    }
    const Column& col0 = relations[r0].schema.GetColumn(c0);
    const Column& col1 = relations[r1].schema.GetColumn(c1);
    if (col0.Type() != col1.Type() || col0.IsUnsigned() || col1.IsUnsigned() ||
        (col0.Type() != ValueType::kInt64 && col0.Type() != ValueType::kDate)) {
      return std::optional<Relation>{};
    }
    const size_t d_ar = (a0 == fact_ar) ? a1 : a0;
    const slot_t fc = (a0 == fact_ar) ? c0 : c1;
    const slot_t dc = (a0 == fact_ar) ? c1 : c0;
    if (ar_to_dim.contains(d_ar)) {
      if (dims[ar_to_dim[d_ar]].fact_col == fc &&
          dims[ar_to_dim[d_ar]].dim_pk_col == dc) {
        continue;
      }
      return std::optional<Relation>{};
    }
    ar_to_dim[d_ar] = dims.size();
    DimEdge de;
    de.dim_ar = d_ar;
    de.fact_col = fc;
    de.dim_pk_col = dc;
    de.key_type = col0.Type();
    dims.push_back(std::move(de));
  }
  if (dims.size() != n_dims) {
    return std::optional<Relation>{};
  }

  // Build combined schema for resolving group keys and aggregates.
  Schema full_active_schema;
  std::vector<size_t> ar_schema_offset(n_active, 0);
  for (size_t ar = 0; ar < n_active; ++ar) {
    ar_schema_offset[ar] = full_active_schema.ColumnCount();
    full_active_schema = full_active_schema + relations[active_rels[ar]].schema;
  }
  auto resolve_to_ar_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const auto off = LocalColumnOffset(full_active_schema, cn);
    if (!off.has_value()) {
      return std::nullopt;
    }
    for (size_t ar = n_active; ar-- > 0;) {
      if (static_cast<size_t>(*off) >= ar_schema_offset[ar]) {
        return std::make_pair(ar,
                              static_cast<slot_t>(static_cast<size_t>(*off) -
                                                  ar_schema_offset[ar]));
      }
    }
    return std::nullopt;
  };

  // Group keys may come from dimension tables plus at most one dense
  // INT64/DATE fact column (e.g. BigBench B3 `s.region, i.category, ss.yr` or
  // B5 `ss.yr`).
  const size_t n_gkeys = fusion->group_keys.size();
  // A grand total or a fact-only grouping needs no dimension payloads.
  // Reuse the membership bitmaps and zone maps for SUM(x*y).
  const bool keyed_product =
      n_gkeys == 1 && fusion->aggregates.size() == 1 &&
      fusion->aggregates[0]->Child() &&
      fusion->aggregates[0]->Child()->Type() == TypeTag::kBinaryExp;
  if (lower_bound && !keyed_product) {
    return std::optional<Relation>{};
  }
  const bool direct_product = n_gkeys == 0 || keyed_product;
  std::array<slot_t, 2> operands{};
  std::array<bool, 2> floating{};
  bool zero_if_null = false;
  if (direct_product) {
    if (!use_tlcs || (!keyed_product && !fact_local_preds.empty()) ||
        fusion->aggregates.size() != 1 ||
        ClassifySimpleAgg(fusion->aggregates[0], fusion->count_star[0]) !=
            SimpleAggKind::kSum) {
      return std::optional<Relation>{};
    }
    auto product = fusion->aggregates[0]->Child();
    if (product->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = product->AsFunctionCallExpression();
      if (!IdentifierEquals(fn.FuncName(), "coalesce") ||
          fn.Args().size() != 2 || !fn.Args()[1] ||
          fn.Args()[1]->Type() != TypeTag::kConstantValue) {
        return std::optional<Relation>{};
      }
      const Value& zero = fn.Args()[1]->AsConstantValue().GetValue();
      const bool is_zero =
          (zero.type == ValueType::kInt64 && zero.value.int_value == 0) ||
          (zero.type == ValueType::kDouble && zero.value.double_value == 0.0);
      if (!is_zero) {
        return std::optional<Relation>{};
      }
      zero_if_null = true;
      auto child = fn.Args()[0];
      product = std::move(child);
    }
    if (!product || product->Type() != TypeTag::kBinaryExp ||
        product->AsBinaryExpression().Op() != BinaryOperation::kMultiply) {
      return std::optional<Relation>{};
    }
    for (size_t j = 0; j < 2; ++j) {
      const auto& term = j == 0 ? product->AsBinaryExpression().Left()
                                : product->AsBinaryExpression().Right();
      if (!term || term->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto col = resolve_to_ar_col(term->AsColumnValue().GetColumnName());
      if (!col || col->first != fact_ar) {
        return std::optional<Relation>{};
      }
      operands[j] = col->second;
      const auto& meta = fact_table.GetSchema().GetColumn(operands[j]);
      floating[j] = meta.Type() == ValueType::kDouble;
      if (meta.IsUnsigned() || meta.IsInterval() || meta.IsNumericColumn() ||
          (!floating[j] && meta.Type() != ValueType::kInt64)) {
        return std::optional<Relation>{};
      }
    }
    if (!floating[0] && !floating[1]) {
      return std::optional<Relation>{};
    }
  }
  bool has_fact_gkey = false;
  slot_t fact_gkey_col = 0;
  ValueType fact_gkey_type = ValueType::kInt64;
  for (size_t k = 0; k < n_gkeys; ++k) {
    if (!fusion->group_keys[k] ||
        fusion->group_keys[k]->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    auto res = resolve_to_ar_col(
        fusion->group_keys[k]->AsColumnValue().GetColumnName());
    if (!res.has_value()) {
      return std::optional<Relation>{};
    }
    if (res->first == fact_ar) {
      if (has_fact_gkey) {
        return std::optional<Relation>{};
      }
      const Column& fgc = fact_table.GetSchema().GetColumn(res->second);
      if (fgc.IsUnsigned() ||
          (fgc.Type() != ValueType::kInt64 && fgc.Type() != ValueType::kDate)) {
        return std::optional<Relation>{};
      }
      has_fact_gkey = true;
      fact_gkey_col = res->second;
      fact_gkey_type = fgc.Type();
      continue;
    }
    DimEdge& de = dims[ar_to_dim[res->first]];
    de.gkey_indices.push_back(k);
    de.gkey_dim_cols.push_back(res->second);
  }

  // Validate 1..4 aggregates (COUNT(*), COUNT, SUM, AVG) on fact columns only.
  const size_t n_aggs = fusion->aggregates.size();
  std::vector<SimpleAggKind> agg_kinds(n_aggs);
  std::array<uint8_t, kMaxStarAggs> pax_agg_kind{};
  std::array<slot_t, kMaxStarAggs> agg_fact_cols{};
  for (size_t ai = 0; ai < n_aggs; ++ai) {
    auto kind =
        ClassifySimpleAgg(fusion->aggregates[ai], fusion->count_star[ai]);
    if (!kind.has_value() || *kind == SimpleAggKind::kMin ||
        *kind == SimpleAggKind::kMax) {
      return std::optional<Relation>{};
    }
    agg_kinds[ai] = *kind;
    if (direct_product) {
      continue;
    }
    if (fusion->count_star[ai]) {
      pax_agg_kind[ai] = 0;
    } else {
      const Expression& ch = fusion->aggregates[ai]->Child();
      if (!ch || ch->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto res = resolve_to_ar_col(ch->AsColumnValue().GetColumnName());
      if (!res.has_value() || res->first != fact_ar) {
        return std::optional<Relation>{};
      }
      const Column& ac = fact_table.GetSchema().GetColumn(res->second);
      if (ac.IsUnsigned() ||
          (ac.Type() != ValueType::kInt64 && ac.Type() != ValueType::kDouble)) {
        return std::optional<Relation>{};
      }
      agg_fact_cols[ai] = res->second;
      if (*kind == SimpleAggKind::kCount) {
        pax_agg_kind[ai] = 1;
      } else {
        pax_agg_kind[ai] = (ac.Type() == ValueType::kDouble) ? 3 : 2;
      }
    }
  }

  // Validate optional local fact predicates: must be a single INT64 closed
  // range (e.g. DS_INV `inv_quantity_on_hand BETWEEN 100 AND 500`).
  bool has_local_range = false;
  slot_t local_range_col = 0;
  int64_t local_lo = std::numeric_limits<int64_t>::min();
  int64_t local_hi = std::numeric_limits<int64_t>::max();
  std::vector<IntegerPeekCompare> local_peeks;
  if (!fact_local_preds.empty()) {
    if (std::ranges::any_of(fact_local_preds, [](const Expression& e) {
          return ContainsQuery(e);
        })) {
      return std::optional<Relation>{};
    }
    const CompiledScanFilter sf =
        CompileScanFilter(fact_local_preds, relations[fact_idx].schema);
    if (sf.compile_decided_reject || !sf.prefix_in.empty() ||
        !sf.prebuilt_membership.empty() ||
        !sf.prebuilt_scalar_compare.empty() ||
        !sf.disjunctive_branches.empty() || !sf.residual.empty()) {
      return std::optional<Relation>{};
    }
    local_peeks = BuildIntegerPeeks(sf, nullptr, fact_table.GetSchema());
    if (local_peeks.size() != sf.simple.size() || local_peeks.empty()) {
      return std::optional<Relation>{};
    }
    local_range_col = local_peeks[0].column;
    const Column& lcol = fact_table.GetSchema().GetColumn(local_range_col);
    if (lcol.IsUnsigned() ||
        (lcol.Type() != ValueType::kInt64 && lcol.Type() != ValueType::kDate)) {
      return std::optional<Relation>{};
    }
    for (const IntegerPeekCompare& pk : local_peeks) {
      if (pk.column != local_range_col) {
        return std::optional<Relation>{};
      }
      switch (pk.op) {
        case BinaryOperation::kEquals:
          local_lo = std::max(local_lo, pk.constant);
          local_hi = std::min(local_hi, pk.constant);
          break;
        case BinaryOperation::kGreaterThanEquals:
          local_lo = std::max(local_lo, pk.constant);
          break;
        case BinaryOperation::kGreaterThan:
          if (pk.constant == std::numeric_limits<int64_t>::max()) {
            local_lo = 1;
            local_hi = 0;
          } else {
            local_lo = std::max(local_lo, pk.constant + 1);
          }
          break;
        case BinaryOperation::kLessThanEquals:
          local_hi = std::min(local_hi, pk.constant);
          break;
        case BinaryOperation::kLessThan:
          if (pk.constant == std::numeric_limits<int64_t>::min()) {
            local_lo = 1;
            local_hi = 0;
          } else {
            local_hi = std::min(local_hi, pk.constant - 1);
          }
          break;
        default:
          return std::optional<Relation>{};
      }
    }
    has_local_range = true;
  }

  if (keyed_product) {
    if (!has_fact_gkey || fact_gkey_type != ValueType::kInt64 ||
        !has_local_range || local_range_col != fact_gkey_col ||
        fusion->having || fusion->post_having_active ||
        fusion->topn_limit != 0 || fusion->select_items.size() != 2 ||
        fusion->select_names.size() != 2 || !fusion->select_items[0] ||
        fusion->select_items[0]->Type() != TypeTag::kColumnValue ||
        resolve_to_ar_col(
            fusion->select_items[0]->AsColumnValue().GetColumnName()) !=
            std::make_optional(std::pair{fact_ar, fact_gkey_col}) ||
        !fusion->select_items[1] ||
        fusion->select_items[1]->Type() != TypeTag::kAggregateExp ||
        &fusion->select_items[1]->AsAggregateExpression() !=
            fusion->aggregates[0]) {
      return std::optional<Relation>{};
    }
  }
  // Fast block-0 encoding feasibility check BEFORE building dimension LUTs,
  // RuntimeFilters, ZoneMap scans, or WorkerAgg accumulators.
  if (!direct_product) {
    auto check_col_needed = [&](auto&& col_enc_supported) -> bool {
      for (const DimEdge& de : dims) {
        if (!col_enc_supported(de.fact_col)) {
          return false;
        }
      }
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        if (pax_agg_kind[ai] != 0 && !col_enc_supported(agg_fact_cols[ai])) {
          return false;
        }
      }
      if (has_local_range && !col_enc_supported(local_range_col)) {
        return false;
      }
      if (has_fact_gkey && !col_enc_supported(fact_gkey_col)) {
        return false;
      }
      return true;
    };
    if (use_tlcs) {
      auto dg0_or = fact_tlcs->GetDirGroup(0);
      if (!dg0_or.HasValue() || dg0_or.Value()->blocks.empty()) {
        return std::optional<Relation>{};
      }
      const auto& blk0_cols = dg0_or.Value()->blocks[0].columns;
      auto col_enc_supported = [&](slot_t col) -> bool {
        if (col >= blk0_cols.size()) {
          return false;
        }
        const auto& cm = blk0_cols[col];
        if (cm.encoding == TlcsColumnEncoding::kPaxNativeNumeric ||
            cm.encoding == TlcsColumnEncoding::kFor) {
          return true;
        }
        return cm.encoding == TlcsColumnEncoding::kNarrowDict &&
               cm.type != ValueType::kDouble;
      };
      if (!check_col_needed(col_enc_supported)) {
        return std::optional<Relation>{};
      }
    } else {
      const auto& blk0 = fact_store->blocks[0];
      auto col_enc_supported = [&](slot_t col) -> bool {
        if (!fact_store->HasColumn(col) || col >= blk0.columns.size()) {
          return false;
        }
        const auto& cb = blk0.columns[col];
        if (cb.HasRawIntCells() || !cb.pax_native_bytes.empty()) {
          return true;
        }
        if (cb.dict != nullptr &&
            (cb.is_const_code || !cb.dict_codes.empty()) &&
            cb.type != ValueType::kDouble) {
          return true;
        }
        return cb.for_width == 0 || !cb.for_bytes.empty();
      };
      if (!check_col_needed(col_enc_supported)) {
        return std::optional<Relation>{};
      }
    }
  }

  // Determine dense [fact_gkey_min, fact_gkey_min + fact_gkey_span) range for
  // an optional INT64/DATE fact-column GROUP BY key.
  const size_t kMaxDenseGroups = keyed_product ? (1U << 26) : (1U << 21);
  bool fact_gkey_same_as_local_range = false;
  int64_t fact_gkey_min = 0;
  uint64_t fact_gkey_span = 0;
  if (has_fact_gkey) {
    bool has_syn = false;
    bool syn_has_null = true;
    int64_t syn_min = std::numeric_limits<int64_t>::max();
    int64_t syn_max = std::numeric_limits<int64_t>::min();
    if (use_tlcs) {
      if (fact_tlcs->HasColumnSynopses() &&
          fact_gkey_col < fact_tlcs->ColumnSynopses().size()) {
        const auto& syn = fact_tlcs->ColumnSynopses()[fact_gkey_col];
        has_syn = true;
        syn_has_null = syn.has_null;
        syn_min = syn.min_int;
        syn_max = syn.max_int;
      }
    } else {
      if (fact_gkey_col < fact_store->column_min_int.size() &&
          fact_gkey_col < fact_store->column_max_int.size() &&
          fact_gkey_col < fact_store->column_has_null.size()) {
        has_syn = true;
        syn_has_null = (fact_store->column_has_null[fact_gkey_col] != 0);
        syn_min = fact_store->column_min_int[fact_gkey_col];
        syn_max = fact_store->column_max_int[fact_gkey_col];
      }
    }
    if (has_local_range && local_range_col == fact_gkey_col) {
      fact_gkey_same_as_local_range = true;
      int64_t fgk_lo = local_lo;
      int64_t fgk_hi = local_hi;
      if (has_syn && syn_min <= syn_max) {
        fgk_lo = std::max(fgk_lo, syn_min);
        fgk_hi = std::min(fgk_hi, syn_max);
      }
      if (fgk_lo > fgk_hi) {
        fact_gkey_min = local_lo;
        fact_gkey_span = 1;
      } else {
        const uint64_t diff =
            static_cast<uint64_t>(fgk_hi) - static_cast<uint64_t>(fgk_lo);
        if (diff >= kMaxDenseGroups) {
          return std::optional<Relation>{};
        }
        fact_gkey_min = fgk_lo;
        fact_gkey_span = diff + 1ULL;
      }
    } else {
      // Without a local range filter on the fact group key, SQL GROUP BY must
      // preserve NULL groups, so require non-null synopsis and dense bounds.
      if (!has_syn || syn_has_null || syn_min > syn_max) {
        return std::optional<Relation>{};
      }
      const uint64_t diff =
          static_cast<uint64_t>(syn_max) - static_cast<uint64_t>(syn_min);
      if (diff >= kMaxDenseGroups) {
        return std::optional<Relation>{};
      }
      fact_gkey_min = syn_min;
      fact_gkey_span = diff + 1ULL;
    }
  }

  // Materialize the small dimension tables and build PK-unique dense arrays
  // (compact 1-bit bitset for semi-filter-only dims, or dense LUT for dims
  // contributing group keys).
  constexpr uint64_t kMaxSmallDimSpan = 4000000;
  constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;
  for (DimEdge& de : dims) {
    const Relation& drel = relations[active_rels[de.dim_ar]];
    const size_t d_total = drel.TotalRows();
    if (d_total > kMaxSmallDimRows) {
      return std::optional<Relation>{};
    }
    if (d_total == 0) {
      if (direct_product) {
        return std::optional<Relation>{};
      }
      // Empty dimension -> empty grouped result.
      std::vector<const Relation*> keep_rels;
      for (size_t ar = 0; ar < n_active; ++ar) {
        if (ar != fact_ar) {
          keep_rels.push_back(&relations[active_rels[ar]]);
        }
      }
      auto empty_or = EmitGroupedProjectionRelation(
          context, full_active_schema, {}, {}, agg_kinds, std::nullopt, *fusion,
          n_dims, 0, keep_rels);
      if (!empty_or.HasValue()) {
        return std::optional<Relation>{};
      }
      fusion->fired = true;
      return std::optional<Relation>(empty_or.MoveValue());
    }
    int64_t min_pk = std::numeric_limits<int64_t>::max();
    int64_t max_pk = std::numeric_limits<int64_t>::min();
    de.pks.reserve(d_total);
    const size_t n_dim_gkeys = de.gkey_dim_cols.size();
    const bool has_gkeys = n_dim_gkeys > 0;
    const auto is_signed_int_col = [&](slot_t dc) {
      const Column& col = drel.schema.GetColumn(dc);
      return !col.IsUnsigned() && (col.Type() == ValueType::kInt64 ||
                                   col.Type() == ValueType::kDate);
    };
    const bool single_varchar_gkey =
        n_dim_gkeys == 1 &&
        drel.schema.GetColumn(de.gkey_dim_cols[0]).Type() ==
            ValueType::kVarChar &&
        !drel.schema.GetColumn(de.gkey_dim_cols[0]).IsInterval() &&
        drel.schema.GetColumn(de.gkey_dim_cols[0]).GetCollation() == 0;
    const bool single_int_gkey =
        n_dim_gkeys == 1 && is_signed_int_col(de.gkey_dim_cols[0]);
    const bool pair_int_gkey = n_dim_gkeys == 2 &&
                               is_signed_int_col(de.gkey_dim_cols[0]) &&
                               is_signed_int_col(de.gkey_dim_cols[1]);
    if (has_gkeys) {
      de.row_to_code.reserve(d_total);
    } else {
      de.unique_gkey_tuples.emplace_back();  // 1 constant code = 0
    }
    TransparentStringSlotMap str_map;
    uint32_t str_null_code = kAbsent;
    FlatIntKeyMap<uint32_t> int_map;
    uint32_t int_null_code = kAbsent;
    TransparentStringSlotMap code_map;
    std::string enc_scratch;
    if (single_varchar_gkey) {
      str_map.reserve(std::min<size_t>(d_total, kMaxDenseGroups));
    } else if (single_int_gkey || pair_int_gkey) {
      int_map.Reserve(std::min<size_t>(d_total, kMaxDenseGroups));
    } else if (has_gkeys) {
      code_map.reserve(std::min<size_t>(d_total, kMaxDenseGroups));
      enc_scratch.reserve(n_dim_gkeys * 16 + 32);
    }
    std::vector<Value> tuple(n_dim_gkeys);
    bool bad = false;
    auto intern_null_varchar = [&]() -> uint32_t {
      if (str_null_code == kAbsent) {
        str_null_code = static_cast<uint32_t>(de.unique_gkey_tuples.size());
        de.unique_gkey_tuples.push_back({Value()});
      }
      return str_null_code;
    };
    auto intern_varchar = [&](std::string_view sv) -> uint32_t {
      auto it = str_map.find(sv);
      if (it != str_map.end()) {
        return it->second;
      }
      const auto new_code = static_cast<uint32_t>(de.unique_gkey_tuples.size());
      Value ov{std::string(sv)};
      de.unique_gkey_tuples.push_back({std::move(ov)});
      str_map.emplace(std::string(sv), new_code);
      return new_code;
    };
    auto try_read_typed_int =
        [&](const ColumnarChunk* chunk, const Row* r, size_t ri, slot_t col_idx,
            ValueType vt, Value* tmp, int64_t* out, bool* is_null) -> bool {
      if (chunk != nullptr) {
        const ColumnarColumn& cc = chunk->columns[col_idx];
        if (cc.is_uniform && !cc.is_unsigned && !cc.is_interval &&
            cc.type == vt) {
          *is_null = !cc.TryReadNonNullInt(ri, out);
          return true;
        }
        ReadColValueOrRow(chunk, nullptr, ri, col_idx, tmp);
        if (tmp->IsNull()) {
          *is_null = true;
          return true;
        }
        if (tmp->type == vt && !tmp->IsUnsigned() && !tmp->IsInterval()) {
          *is_null = false;
          *out = tmp->value.int_value;
          return true;
        }
        return false;
      }
      const Value& v = (*r)[col_idx];
      if (v.IsNull()) {
        *is_null = true;
        return true;
      }
      if (v.type == vt && !v.IsUnsigned() && !v.IsInterval()) {
        *is_null = false;
        *out = v.value.int_value;
        return true;
      }
      return false;
    };
    auto intern_encoded_tuple = [&](const ColumnarChunk* chunk, const Row* r,
                                    size_t ri) -> bool {
      enc_scratch.clear();
      for (size_t j = 0; j < n_dim_gkeys; ++j) {
        const slot_t col_j = de.gkey_dim_cols[j];
        if (r != nullptr) {
          const Value& v = (*r)[col_j];
          if (v.IsCaseInsensitive() || v.IsInterval()) {
            bad = true;
            return false;
          }
          AppendEncodedKeyValue(v, &enc_scratch);
          continue;
        }
        const ColumnarColumn& cc = chunk->columns[col_j];
        const Column& schema_col = drel.schema.GetColumn(col_j);
        if (cc.is_uniform && !cc.is_interval &&
            cc.type == ValueType::kVarChar && schema_col.GetCollation() == 0 &&
            !schema_col.IsInterval()) {
          std::string_view sv;
          if (!cc.TryReadNonNullString(ri, &sv)) {
            enc_scratch.push_back('\x00');
          } else {
            AppendEncodedStringKeyValue(sv, &enc_scratch);
          }
        } else if (cc.is_uniform && !cc.is_unsigned && !cc.is_interval &&
                   (cc.type == ValueType::kInt64 ||
                    cc.type == ValueType::kDate)) {
          int64_t iv = 0;
          if (!cc.TryReadNonNullInt(ri, &iv)) {
            enc_scratch.push_back('\x00');
          } else {
            AppendEncodedIntKeyValue(cc.type, iv, &enc_scratch);
          }
        } else {
          ReadColValueOrRow(chunk, nullptr, ri, col_j, &tuple[j]);
          if (tuple[j].IsCaseInsensitive() || tuple[j].IsInterval()) {
            bad = true;
            return false;
          }
          AppendEncodedKeyValue(tuple[j], &enc_scratch);
        }
      }
      auto it = code_map.find(std::string_view(enc_scratch));
      if (it == code_map.end()) {
        std::vector<Value> owned(n_dim_gkeys);
        for (size_t j = 0; j < n_dim_gkeys; ++j) {
          ReadColValueOrRow(chunk, r, ri, de.gkey_dim_cols[j], &owned[j]);
          if (owned[j].IsCaseInsensitive() || owned[j].IsInterval()) {
            bad = true;
            return false;
          }
          EnsureOwnedValue(&owned[j]);
        }
        const auto new_code =
            static_cast<uint32_t>(de.unique_gkey_tuples.size());
        de.unique_gkey_tuples.push_back(std::move(owned));
        it = code_map.emplace(enc_scratch, new_code).first;
      }
      de.row_to_code.push_back(it->second);
      return true;
    };
    ForEachRelationEntry(
        drel, [&](const ColumnarChunk* chunk, const Row* r, size_t ri) -> bool {
          int64_t pk = 0;
          if (!ReadIntKeyFromEntry(chunk, r, ri, de.dim_pk_col, de.key_type,
                                   &pk, &bad)) {
            return !bad;
          }
          if (bad) {
            return false;
          }
          min_pk = std::min(min_pk, pk);
          max_pk = std::max(max_pk, pk);
          de.pks.push_back(pk);
          if (single_varchar_gkey) {
            const slot_t col0 = de.gkey_dim_cols[0];
            if (chunk != nullptr) {
              const ColumnarColumn& cc = chunk->columns[col0];
              if (cc.is_uniform && !cc.is_interval &&
                  cc.type == ValueType::kVarChar) {
                std::string_view sv;
                if (!cc.TryReadNonNullString(ri, &sv)) {
                  de.row_to_code.push_back(intern_null_varchar());
                } else {
                  de.row_to_code.push_back(intern_varchar(sv));
                }
                return true;
              }
            }
            const Value* vp = nullptr;
            if (r != nullptr) {
              vp = &(*r)[col0];
            } else {
              ReadColValueOrRow(chunk, nullptr, ri, col0, tuple.data());
              vp = tuple.data();
            }
            if (vp->IsNull()) {
              de.row_to_code.push_back(intern_null_varchar());
            } else {
              if (vp->IsCaseInsensitive() || vp->IsInterval()) {
                bad = true;
                return false;
              }
              de.row_to_code.push_back(intern_varchar(vp->value.varchar_value));
            }
          } else if (single_int_gkey) {
            const slot_t col0 = de.gkey_dim_cols[0];
            const ValueType vt0 = drel.schema.GetColumn(col0).Type();
            int64_t iv = 0;
            bool is_null = false;
            if (try_read_typed_int(chunk, r, ri, col0, vt0, &tuple[0], &iv,
                                   &is_null)) {
              if (is_null) {
                if (int_null_code == kAbsent) {
                  int_null_code =
                      static_cast<uint32_t>(de.unique_gkey_tuples.size());
                  de.unique_gkey_tuples.push_back({Value()});
                }
                de.row_to_code.push_back(int_null_code);
              } else {
                bool inserted = false;
                uint32_t* slot = int_map.TryEmplace(iv, &inserted);
                if (inserted) {
                  *slot = static_cast<uint32_t>(de.unique_gkey_tuples.size());
                  de.unique_gkey_tuples.push_back({vt0 == ValueType::kDate
                                                       ? Value::DateFromDays(iv)
                                                       : Value(iv)});
                }
                de.row_to_code.push_back(*slot);
              }
            } else if (!intern_encoded_tuple(chunk, r, ri)) {
              return false;
            }
          } else if (pair_int_gkey) {
            const slot_t col0 = de.gkey_dim_cols[0];
            const slot_t col1 = de.gkey_dim_cols[1];
            const ValueType vt0 = drel.schema.GetColumn(col0).Type();
            const ValueType vt1 = drel.schema.GetColumn(col1).Type();
            int64_t v0 = 0;
            int64_t v1 = 0;
            bool null0 = false;
            bool null1 = false;
            if (try_read_typed_int(chunk, r, ri, col0, vt0, &tuple[0], &v0,
                                   &null0) &&
                try_read_typed_int(chunk, r, ri, col1, vt1, &tuple[1], &v1,
                                   &null1) &&
                !null0 && !null1 && v0 == static_cast<int32_t>(v0) &&
                v1 == static_cast<int32_t>(v1)) {
              const uint64_t hi =
                  static_cast<uint32_t>(static_cast<int32_t>(v0));
              const uint64_t lo =
                  static_cast<uint32_t>(static_cast<int32_t>(v1));
              const int64_t packed = static_cast<int64_t>((hi << 32) | lo);
              bool inserted = false;
              uint32_t* slot = int_map.TryEmplace(packed, &inserted);
              if (inserted) {
                *slot = static_cast<uint32_t>(de.unique_gkey_tuples.size());
                de.unique_gkey_tuples.push_back(
                    {vt0 == ValueType::kDate ? Value::DateFromDays(v0)
                                             : Value(v0),
                     vt1 == ValueType::kDate ? Value::DateFromDays(v1)
                                             : Value(v1)});
              }
              de.row_to_code.push_back(*slot);
            } else if (!intern_encoded_tuple(chunk, r, ri)) {
              return false;
            }
          } else if (has_gkeys) {
            if (!intern_encoded_tuple(chunk, r, ri)) {
              return false;
            }
          }
          return true;
        });
    if (bad || de.pks.empty()) {
      return std::optional<Relation>{};
    }
    const uint64_t span =
        static_cast<uint64_t>(max_pk) - static_cast<uint64_t>(min_pk) + 1ULL;
    if (span == 0 || span > kMaxSmallDimSpan) {
      return std::optional<Relation>{};
    }
    de.min_pk = min_pk;
    de.span = span;
    if (!has_gkeys) {
      // Compact 1-bit dense bitset (32x smaller than uint32_t LUT, keeps
      // customer_demographics 1.92M span in 240 KiB L2 cache!).
      de.dense_bits.assign(static_cast<size_t>((span + 63ULL) / 64ULL), 0ULL);
      for (int64_t pk : de.pks) {
        const uint64_t off =
            static_cast<uint64_t>(pk) - static_cast<uint64_t>(min_pk);
        const uint64_t bit = 1ULL << (off & 63ULL);
        if ((de.dense_bits[static_cast<size_t>(off >> 6)] & bit) != 0ULL) {
          return std::optional<Relation>{};  // duplicate PK
        }
        de.dense_bits[static_cast<size_t>(off >> 6)] |= bit;
      }
    } else {
      de.dense_row_idx.assign(static_cast<size_t>(span), kAbsent);
      for (size_t i = 0; i < de.pks.size(); ++i) {
        const auto off = static_cast<size_t>(static_cast<uint64_t>(de.pks[i]) -
                                             static_cast<uint64_t>(min_pk));
        if (de.dense_row_idx[off] != kAbsent) {
          return std::optional<Relation>{};  // duplicate PK
        }
        de.dense_row_idx[off] = static_cast<uint32_t>(i);
      }
    }
  }

  // Order dimensions by ascending selectivity (`pks.size() / span`, tie-break
  // smaller PK count) so the most selective filters evaluate first.
  std::vector<size_t> dim_order(n_dims);
  for (size_t i = 0; i < n_dims; ++i) {
    dim_order[i] = i;
  }
  std::ranges::sort(dim_order, [&](size_t a, size_t b) {
    const double sa = static_cast<double>(dims[a].pks.size()) /
                      static_cast<double>(dims[a].span);
    const double sb = static_cast<double>(dims[b].pks.size()) /
                      static_cast<double>(dims[b].span);
    if (sa != sb) {
      return sa < sb;
    }
    return dims[a].pks.size() < dims[b].pks.size();
  });

  // Compute per-dimension group cardinalities, strides, and total dense groups.
  // When a dense fact-column GROUP BY key is present, assign it the innermost
  // stride (`fact_gkey_stride = 1`).
  std::vector<size_t> cards(n_dims, 1);
  std::vector<size_t> strides(n_dims, 1);
  size_t dense_total_groups =
      has_fact_gkey ? static_cast<size_t>(fact_gkey_span) : 1;
  constexpr uint32_t kFactGkeyStride = 1;
  for (size_t di = n_dims; di-- > 0;) {
    const size_t c = dims[dim_order[di]].unique_gkey_tuples.size();
    if (c == 0 || dense_total_groups > kMaxDenseGroups / c) {
      return std::optional<Relation>{};
    }
    cards[di] = c;
    strides[di] = dense_total_groups;
    dense_total_groups *= c;
  }
  if (dense_total_groups == 0 || dense_total_groups > kMaxDenseGroups) {
    return std::optional<Relation>{};
  }

  // Build 1-hop scaled LUTs (only for dimensions with group keys;
  // semi-filter-only dims use their compact 1-bit `dense_bits`) and
  // RuntimeFilterGroups for block-level ZoneMap pruning.
  std::vector<std::vector<uint32_t>> luts(n_dims);
  std::vector<std::shared_ptr<const RuntimeFilterGroup>> rf_ptrs(n_dims);
  for (size_t di = 0; di < n_dims; ++di) {
    const DimEdge& de = dims[dim_order[di]];
    if (!de.gkey_dim_cols.empty()) {
      luts[di].assign(de.dense_row_idx.size(), kAbsent);
      for (size_t i = 0; i < luts[di].size(); ++i) {
        const uint32_t ri = de.dense_row_idx[i];
        if (ri != kAbsent) {
          luts[di][i] = static_cast<uint32_t>(de.row_to_code[ri] * strides[di]);
        }
      }
    }
    rf_ptrs[di] = RuntimeFilterBuilder::FromKeys(de.pks);
  }

  // Pre-filter blocks by ZoneMap so contiguous date-sorted ranges (e.g.
  // DS_Q07 `d_year=2000` ~175 blocks, DS_Q52 `d_moy=11` ~18 blocks) are split
  // evenly across ALL worker threads instead of starving 6-7 idle threads!
  const uint32_t total_blocks =
      use_tlcs ? fact_tlcs->BlockCount()
               : static_cast<uint32_t>(fact_store->blocks.size());
  std::vector<uint32_t> active_blocks;
  active_blocks.reserve(total_blocks);
  for (uint32_t b = 0; b < total_blocks; ++b) {
    bool block_ok = true;
    if (use_tlcs) {
      for (size_t di = 0; di < n_dims; ++di) {
        if (!fact_tlcs->BlockMatchesZoneMaps(
                b, (di == 0 && !local_peeks.empty()) ? &local_peeks : nullptr,
                rf_ptrs[di].get(), dims[dim_order[di]].fact_col)) {
          block_ok = false;
          break;
        }
      }
    } else {
      const auto& blk = fact_store->blocks[b];
      if (blk.row_count == 0) {
        block_ok = false;
      } else {
        if (has_local_range) {
          if (local_lo > local_hi) {
            block_ok = false;
          } else if (local_range_col < blk.columns.size()) {
            const auto& cb = blk.columns[local_range_col];
            if (cb.has_min_max &&
                (cb.max_int < local_lo || cb.min_int > local_hi)) {
              block_ok = false;
            }
          }
        }
        for (size_t di = 0; block_ok && di < n_dims; ++di) {
          const DimEdge& de = dims[dim_order[di]];
          if (de.fact_col < blk.columns.size()) {
            const auto& cb = blk.columns[de.fact_col];
            const int64_t max_pk =
                de.min_pk + static_cast<int64_t>(de.span - 1ULL);
            if (cb.has_min_max &&
                (cb.max_int < de.min_pk || cb.min_int > max_pk)) {
              block_ok = false;
            }
          }
        }
      }
    }
    if (block_ok) {
      active_blocks.push_back(b);
    }
  }
  if (direct_product) {
    std::vector<slot_t> cols;
    cols.reserve(dims.size() + operands.size() + (keyed_product ? 1U : 0U));
    for (const auto& de : dims) {
      cols.push_back(de.fact_col);
    }
    cols.insert(cols.end(), operands.begin(), operands.end());
    size_t workers = ParallelWorkerCount(active_blocks.size());
    struct Totals {
      std::vector<double> sum;
      // 0 missing, 1 all NULL, 2 at least one non-NULL product.
      std::vector<uint8_t> state;
    };
    std::shared_ptr<QueryMemoryCharge> charge;
    if (keyed_product) {
      cols.push_back(fact_gkey_col);
      const size_t bytes =
          dense_total_groups * (sizeof(double) + sizeof(uint8_t));
      const size_t available = QueryMemoryBudget::Global().Remaining();
      workers = std::min(workers, available / 2 / bytes);
      if (workers == 0U) {
        return std::optional<Relation>{};
      }
      charge = TryReserveQueryMemory(workers * bytes);
      if (!charge) {
        return std::optional<Relation>{};
      }
    }
    std::vector<Totals> totals(workers);
    struct Partial {
      double sum{0};
      uint64_t count{0};
      uint64_t matched{0};
      bool invalid{false};
    };
    std::vector<Partial> parts(workers);
    std::vector<Status> statuses(workers, Status::kSuccess);
    auto scan = [&](size_t w) -> Status {
      TlcsFile::DecodedBlock block;
      std::vector<uint8_t> io;
      Partial part;
      auto& local = totals[w];
      if (keyed_product) {
        local.sum.resize(dense_total_groups);
        local.state.resize(dense_total_groups);
      }
      for (size_t bi = active_blocks.size() * w / workers;
           bi < active_blocks.size() * (w + 1) / workers; ++bi) {
        RETURN_IF_FAIL(context.txn_.CheckStatementTimeout());
        RETURN_IF_FAIL(fact_tlcs->DecodeBlockColumnsWithOptions(
            active_blocks[bi], cols, fact_table.GetSchema(), &block, true, &io,
            {}, true));
        if (block.row_count == 0) {
          continue;
        }
        const size_t n_cols =
            std::max(block.columns.size(), block.cached_columns.size());
        if (n_cols != cols.size()) {
          return Status::kCorrupt;
        }
        for (size_t ci = 0; ci < n_cols; ++ci) {
          if (block.Column(ci).int_cells.size() != block.row_count) {
            return Status::kCorrupt;
          }
        }
        for (size_t r = 0; r < block.row_count; ++r) {
          bool match = true;
          for (size_t di : dim_order) {
            const auto& col = block.Column(di);
            const auto& de = dims[di];
            if (col.IsNull(r)) {
              match = false;
              break;
            }
            const uint64_t off = static_cast<uint64_t>(col.int_cells[r]) -
                                 static_cast<uint64_t>(de.min_pk);
            if (off >= de.span ||
                !(de.dense_bits[off >> 6] & (uint64_t{1} << (off & 63)))) {
              match = false;
              break;
            }
          }
          if (!match) {
            continue;
          }
          size_t group = 0;
          if (keyed_product) {
            const auto& col = block.Column(n_cols - 1);
            if (col.IsNull(r)) {
              continue;
            }
            const int64_t k = col.int_cells[r];
            if (k < local_lo || k > local_hi) {
              continue;
            }
            group = static_cast<size_t>(static_cast<uint64_t>(k) -
                                        static_cast<uint64_t>(fact_gkey_min));
            if (group >= dense_total_groups) {
              return Status::kCorrupt;
            }
          }
          ++part.matched;
          if (block.columns[n_dims].IsNull(r) ||
              block.columns[n_dims + 1].IsNull(r)) {
            if (keyed_product) {
              if (!local.state[group]) {
                local.state[group] = 1;
              }
            } else if (zero_if_null) {
              ++part.count;
            }
            continue;
          }
          auto value = [&](size_t j) {
            const auto v = block.columns[n_dims + j].int_cells[r];
            return floating[j] ? std::bit_cast<double>(v)
                               : static_cast<double>(v);
          };
          const double x = value(0) * value(1);
          if (keyed_product) {
            local.state[group] = 2;
            local.sum[group] += x;
            if (!std::isfinite(local.sum[group])) {
              part.invalid = true;
            }
            continue;
          }
          part.sum += x;
          ++part.count;
          if (!std::isfinite(part.sum)) {
            part.invalid = true;
          }
        }
      }
      parts[w] = part;
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(
        RunParallelTasks(workers, [&](size_t w) { statuses[w] = scan(w); }));
    for (const auto& status : statuses) {
      RETURN_IF_FAIL(status);
    }
    AggSlotState total;
    total.numeric_mode = 2;
    uint64_t matched = 0;
    for (const auto& part : parts) {
      total.sum_dbl += part.sum;
      total.count += part.count;
      matched += part.matched;
      if (part.invalid || !std::isfinite(total.sum_dbl)) {
        return std::optional<Relation>{};
      }
    }
    if (keyed_product) {
      Relation out(context.execution_runtime());
      out.schema =
          Schema("", {Column(fusion->select_names[0], ValueType::kInt64),
                      Column(fusion->select_names[1], ValueType::kDouble)});
      for (size_t g = 0; g < dense_total_groups; ++g) {
        uint8_t state = 0;
        double value = 0;
        for (const auto& local : totals) {
          state = std::max(state, local.state[g]);
          value += local.sum[g];
        }
        if (!std::isfinite(value)) {
          return std::optional<Relation>{};
        }
        if (lower_bound && (state != 2 || !(value > *lower_bound))) {
          continue;
        }
        if (state != 0U) {
          out.AddRow(Row({Value(fact_gkey_min + static_cast<int64_t>(g)),
                          state == 2 ? Value(value) : Value()}));
        }
      }
      RETURN_IF_FAIL(out.FinishSpill());
      RETURN_IF_FAIL(out.GetStatus());
      if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
        std::cerr << "[afj] grouped product rows=" << out.TotalRows()
                  << " workers=" << workers << '\n';
      }
      fusion->fired = true;
      return std::optional<Relation>(std::move(out));
    }
    Row rep;
    rep.values_.resize(full_active_schema.ColumnCount());
    ASSIGN_OR_RETURN(
        Relation, out,
        EmitGroupedProjectionRelation(context, full_active_schema, {rep},
                                      {{total}}, agg_kinds, std::nullopt,
                                      *fusion, n_dims, matched, {}));
    fusion->fired = true;
    if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
      std::cerr << "[afj] scalar product matched=" << matched << '\n';
    }
    return std::optional<Relation>(std::move(out));
  }
  if (active_blocks.empty()) {
    std::vector<const Relation*> keep_rels;
    for (size_t ar = 0; ar < n_active; ++ar) {
      if (ar != fact_ar) {
        keep_rels.push_back(&relations[active_rels[ar]]);
      }
    }
    auto empty_or = EmitGroupedProjectionRelation(
        context, full_active_schema, {}, {}, agg_kinds, std::nullopt, *fusion,
        n_dims, 0, keep_rels);
    if (!empty_or.HasValue()) {
      return std::optional<Relation>{};
    }
    fusion->fired = true;
    return std::optional<Relation>(empty_or.MoveValue());
  }

  // Prove per-aggregate 64-bit AoS eligibility (omits i128 + pos_i/neg_i +
  // sign branch) and `seen` elision (any COUNT(*) or NOT NULL agg column's
  // cnt > 0 is equivalent to seen != 0) using table-level column synopses.
  uint64_t active_total_rows = 0;
  if (use_tlcs) {
    active_total_rows = fact_tlcs->TotalRows();
  } else {
    for (uint32_t b : active_blocks) {
      active_total_rows += fact_store->blocks[b].row_count;
    }
  }
  std::array<bool, kMaxStarAggs> agg_use_i64_aos{};
  size_t seen_via_agg = SIZE_MAX;
  for (size_t ai = 0; ai < n_aggs; ++ai) {
    if (pax_agg_kind[ai] == 0) {
      if (seen_via_agg == SIZE_MAX) {
        seen_via_agg = ai;
      }
      continue;
    }
    const slot_t acol = agg_fact_cols[ai];
    bool has_syn = false;
    bool syn_has_null = true;
    int64_t syn_min = std::numeric_limits<int64_t>::max();
    int64_t syn_max = std::numeric_limits<int64_t>::min();
    if (use_tlcs) {
      if (fact_tlcs->HasColumnSynopses() &&
          acol < fact_tlcs->ColumnSynopses().size()) {
        const auto& syn = fact_tlcs->ColumnSynopses()[acol];
        has_syn = true;
        syn_has_null = syn.has_null;
        syn_min = syn.min_int;
        syn_max = syn.max_int;
      }
    } else if (acol < fact_store->column_min_int.size() &&
               acol < fact_store->column_max_int.size() &&
               acol < fact_store->column_has_null.size()) {
      has_syn = true;
      syn_has_null = (fact_store->column_has_null[acol] != 0);
      syn_min = fact_store->column_min_int[acol];
      syn_max = fact_store->column_max_int[acol];
    }
    if (has_syn && !syn_has_null && seen_via_agg == SIZE_MAX) {
      seen_via_agg = ai;
    }
    if (pax_agg_kind[ai] == 2 && has_syn && syn_min <= syn_max) {
      const platform::Int128 abs_min =
          (syn_min < 0) ? -static_cast<platform::Int128>(syn_min)
                        : static_cast<platform::Int128>(syn_min);
      const platform::Int128 abs_max =
          (syn_max < 0) ? -static_cast<platform::Int128>(syn_max)
                        : static_cast<platform::Int128>(syn_max);
      const platform::Int128 max_abs = std::max(abs_min, abs_max);
      const platform::Int128 limit =
          (agg_kinds[ai] == SimpleAggKind::kAvg)
              ? (platform::Int128{1} << 53)
              : static_cast<platform::Int128>(
                    std::numeric_limits<int64_t>::max());
      if (static_cast<platform::Int128>(active_total_rows) * max_abs <= limit) {
        agg_use_i64_aos[ai] = true;
      }
    }
  }

  // The dense domain is replicated per worker. Size the actual accumulator
  // layout before launching workers, retaining the general spillable path
  // when even one copy cannot be charged.
  size_t bytes_per_group = seen_via_agg == SIZE_MAX ? sizeof(uint8_t) : 0;
  for (size_t ai = 0; ai < n_aggs; ++ai) {
    if (agg_use_i64_aos[ai]) {
      bytes_per_group += sizeof(PaxCompressedJit::Star2DimAggState::CntSumI64);
      continue;
    }
    bytes_per_group += sizeof(uint64_t);
    if (pax_agg_kind[ai] == 2) {
      bytes_per_group += 3 * sizeof(__int128_t);
    } else if (pax_agg_kind[ai] == 3) {
      bytes_per_group += sizeof(double);
    }
  }
  const size_t bytes_per_worker = dense_total_groups * bytes_per_group;
  size_t workers = ParallelWorkerCount(active_blocks.size());
  std::shared_ptr<QueryMemoryCharge> state_charge;
  while (workers != 0) {
    state_charge = TryReserveQueryMemory(workers * bytes_per_worker);
    if (state_charge) {
      break;
    }
    workers /= 2;
  }
  if (!state_charge) {
    return std::optional<Relation>{};
  }
  struct WorkerAgg {
    std::vector<uint8_t> seen;
    std::array<std::vector<uint64_t>, kMaxStarAggs> cnt;
    std::array<std::vector<__int128_t>, kMaxStarAggs> sum_i;
    std::array<std::vector<__int128_t>, kMaxStarAggs> pos_i;
    std::array<std::vector<__int128_t>, kMaxStarAggs> neg_i;
    std::array<std::vector<PaxCompressedJit::Star2DimAggState::CntSumI64>,
               kMaxStarAggs>
        cnt_sum_i64;
    std::array<std::vector<double>, kMaxStarAggs> sum_d;
    uint64_t matched{0};
  };
  std::vector<WorkerAgg> locals(workers);

  const bool local_same_as_agg0 = has_local_range && pax_agg_kind[0] != 0 &&
                                  local_range_col == agg_fact_cols[0];
  std::atomic<bool> failed{false};

  auto to_col_ref = [](const TlcsFile::MmapPaxNativeColumn& mc)
      -> PaxCompressedJit::CompressedColRef {
    PaxCompressedJit::CompressedColRef ref;
    if (mc.encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
      ref.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
    } else if (mc.encoding == TlcsColumnEncoding::kFor) {
      ref.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
    } else {
      ref.kind = PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
      if (mc.dict != nullptr) {
        auto ent = mc.dict->IntEntries();
        ref.dict_entries = ent.data();
        ref.dict_size = ent.size();
      }
    }
    ref.raw_bytes = mc.raw_bytes;
    ref.nulls_bytes = mc.nulls_bytes;
    ref.for_base = mc.for_base;
    ref.for_width = mc.for_width;
    ref.const_code = mc.const_code;
    ref.is_const_code = mc.is_const_code;
    ref.has_null = mc.has_null;
    return ref;
  };

  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) -> Status {
    const size_t i_begin = (active_blocks.size() * w) / workers;
    const size_t i_end = (active_blocks.size() * (w + 1)) / workers;
    if (i_begin >= i_end) return Status::kSuccess;

    // Parallelize accumulator allocation + zero-fill across workers (avoids
    // ~12ms serial page-fault storm on high-group queries like DS_Q07 51K).
    WorkerAgg& wl = locals[w];
    PaxCompressedJit::Star2DimAggState st;
    if (seen_via_agg == SIZE_MAX) {
      wl.seen.assign(dense_total_groups, 0);
      st.seen = wl.seen.data();
    }
    for (size_t ai = 0; ai < n_aggs; ++ai) {
      if (agg_use_i64_aos[ai]) {
        wl.cnt_sum_i64[ai].assign(dense_total_groups, {});
        st.cnt_sum_i64[ai] = wl.cnt_sum_i64[ai].data();
        continue;
      }
      wl.cnt[ai].assign(dense_total_groups, 0);
      st.cnt[ai] = wl.cnt[ai].data();
      if (pax_agg_kind[ai] == 2) {
        wl.sum_i[ai].assign(dense_total_groups, 0);
        wl.pos_i[ai].assign(dense_total_groups, 0);
        wl.neg_i[ai].assign(dense_total_groups, 0);
        st.sum_i[ai] = wl.sum_i[ai].data();
        st.pos_i[ai] = wl.pos_i[ai].data();
        st.neg_i[ai] = wl.neg_i[ai].data();
      } else if (pax_agg_kind[ai] == 3) {
        wl.sum_d[ai].assign(dense_total_groups, 0.0);
        st.sum_d[ai] = wl.sum_d[ai].data();
      }
    }

    // Slots: [0..kMaxStarDims) = dims, [kMaxStarDims] = local_range,
    //        [kMaxStarDims+1] = fact_gkey,
    //        [kMaxStarDims+2 .. kMaxStarDims+1+kMaxStarAggs] = aggs.
    constexpr size_t kMaxCols = kMaxStarDims + 2 + kMaxStarAggs;
    std::array<TlcsFile::MmapPaxNativeColumn, kMaxCols> mcols;
    std::array<std::vector<uint8_t>, kMaxCols> d_scratch;
    std::array<std::vector<uint8_t>, kMaxCols> n_scratch;
    TlcsFile::MmapReadContext read_ctx;

    auto bind_block_col = [&](uint32_t b, slot_t col, size_t slot_i,
                              uint32_t expected_rc,
                              PaxCompressedJit::CompressedColRef* out) -> bool {
      if (use_tlcs) {
        if (!fact_tlcs->TryGetMmapPaxNativeColumn(
                b, col, &mcols[slot_i], &d_scratch[slot_i], &n_scratch[slot_i],
                &read_ctx)) {
          return false;
        }
        *out = to_col_ref(mcols[slot_i]);
        return true;
      }
      const auto& blk = fact_store->blocks[b];
      if (col >= blk.columns.size()) {
        return false;
      }
      const auto& cb = blk.columns[col];
      PaxCompressedJit::CompressedColRef ref;
      ref.has_null = cb.has_null;
      ref.nulls_bytes = cb.Nulls();
      if (cb.HasRawIntCells() && cb.int_cells.size() == expected_rc) {
        ref.kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
        ref.raw_bytes = std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(cb.int_cells.data()),
            cb.int_cells.size() * sizeof(int64_t));
      } else if (!cb.pax_native_bytes.empty()) {
        ref.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
        ref.raw_bytes = cb.pax_native_bytes;
      } else if (cb.dict != nullptr &&
                 (cb.is_const_code || cb.dict_codes.size() == expected_rc) &&
                 cb.type != ValueType::kDouble) {
        ref.kind = PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
        auto ent = cb.dict->IntEntries();
        ref.dict_entries = ent.data();
        ref.dict_size = ent.size();
        ref.raw_bytes = cb.dict_codes;
        ref.is_const_code = cb.is_const_code;
        ref.const_code = static_cast<uint8_t>(cb.const_code);
      } else if (cb.for_width == 0 ||
                 cb.for_bytes.size() ==
                     static_cast<size_t>(expected_rc) * cb.for_width) {
        ref.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
        ref.for_width = cb.for_width;
        ref.for_base = cb.for_base;
        ref.raw_bytes = cb.for_bytes;
      } else {
        return false;
      }
      *out = ref;
      return true;
    };

    for (size_t bi = i_begin; bi < i_end; ++bi) {
      const uint32_t b = active_blocks[bi];
      if (failed.load(std::memory_order_relaxed)) {
        return Status::kSuccess;
      }
      uint32_t rc = use_tlcs ? 0U : fact_store->blocks[b].row_count;
      std::array<PaxCompressedJit::CompressedColRef, kMaxStarDims> dim_refs{};
      for (size_t di = 0; di < n_dims; ++di) {
        if (!bind_block_col(b, dims[dim_order[di]].fact_col, di, rc,
                            &dim_refs[di])) {
          failed.store(true, std::memory_order_relaxed);
          return Status::kSuccess;
        }
      }
      if (use_tlcs) {
        rc = mcols[0].row_count;
      }
      if (rc == 0) continue;

      PaxCompressedJit::Star2DimAggSpec spec;
      const DimEdge& de0 = dims[dim_order[0]];
      spec.fk0 = dim_refs[0];
      spec.min0 = de0.min_pk;
      spec.span0 = de0.span;
      spec.lut0 = luts[0].empty() ? nullptr : luts[0].data();
      spec.bits0 = luts[0].empty() ? de0.dense_bits.data() : nullptr;

      spec.has_dim1 = (n_dims >= 2);
      if (n_dims >= 2) {
        const DimEdge& de1 = dims[dim_order[1]];
        spec.fk1 = dim_refs[1];
        spec.min1 = de1.min_pk;
        spec.span1 = de1.span;
        spec.lut1 = luts[1].empty() ? nullptr : luts[1].data();
        spec.bits1 = luts[1].empty() ? de1.dense_bits.data() : nullptr;
      }

      spec.num_extra_dims =
          (n_dims > 2) ? static_cast<uint32_t>(n_dims - 2) : 0U;
      for (size_t di = 2; di < n_dims; ++di) {
        const DimEdge& dei = dims[dim_order[di]];
        auto& ed = spec.extra_dims[di - 2];
        ed.fk = dim_refs[di];
        ed.min_pk = dei.min_pk;
        ed.span = dei.span;
        ed.lut = luts[di].empty() ? nullptr : luts[di].data();
        ed.bits = luts[di].empty() ? dei.dense_bits.data() : nullptr;
      }

      spec.has_local_range = has_local_range;
      spec.local_range_same_as_agg0 = local_same_as_agg0;
      spec.local_lo = local_lo;
      spec.local_hi = local_hi;
      spec.has_fact_gkey = has_fact_gkey;
      spec.fact_gkey_same_as_local_range = fact_gkey_same_as_local_range;
      spec.fact_gkey_min = fact_gkey_min;
      spec.fact_gkey_span = fact_gkey_span;
      spec.fact_gkey_stride = kFactGkeyStride;
      spec.num_aggs = static_cast<uint32_t>(n_aggs);
      spec.agg_kind = pax_agg_kind;
      spec.dense_groups = static_cast<uint32_t>(dense_total_groups);

      if (has_local_range && !local_same_as_agg0) {
        constexpr size_t kLocSlot = kMaxStarDims;
        if (!bind_block_col(b, local_range_col, kLocSlot, rc,
                            &spec.local_range_col)) {
          failed.store(true, std::memory_order_relaxed);
          return Status::kSuccess;
        }
      }
      if (has_fact_gkey && !fact_gkey_same_as_local_range) {
        constexpr size_t kFgkSlot = kMaxStarDims + 1;
        if (!bind_block_col(b, fact_gkey_col, kFgkSlot, rc,
                            &spec.fact_gkey_col)) {
          failed.store(true, std::memory_order_relaxed);
          return Status::kSuccess;
        }
      }
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        if (pax_agg_kind[ai] == 0) continue;
        const size_t slot_i = kMaxStarDims + 2 + ai;
        if (!bind_block_col(b, agg_fact_cols[ai], slot_i, rc,
                            &spec.agg_cols[ai])) {
          failed.store(true, std::memory_order_relaxed);
          return Status::kSuccess;
        }
      }

      if (!PaxCompressedJit::FusedStar2DimAggBlock(rc, spec, &st)) {
        failed.store(true, std::memory_order_relaxed);
        return Status::kSuccess;
      }
    }
    wl.matched = st.matched_rows;
    return Status::kSuccess;
  }));

  if (failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }

  // Build compact group-key-only schema for representative rows so high-group
  // queries (e.g. DS_Q07 39K groups across 101 total star columns) allocate
  // O(n_gkeys) Values per group instead of O(101) Values per group.
  std::vector<Column> compact_cols;
  compact_cols.reserve(n_gkeys);
  std::vector<std::vector<size_t>> dim_gkey_compact_slot(n_dims);
  for (size_t di = 0; di < n_dims; ++di) {
    const DimEdge& de = dims[dim_order[di]];
    dim_gkey_compact_slot[di].reserve(de.gkey_dim_cols.size());
    for (slot_t dc : de.gkey_dim_cols) {
      dim_gkey_compact_slot[di].push_back(compact_cols.size());
      compact_cols.push_back(
          full_active_schema.GetColumn(ar_schema_offset[de.dim_ar] + dc));
    }
  }
  size_t fact_gkey_compact_slot = SIZE_MAX;
  if (has_fact_gkey) {
    fact_gkey_compact_slot = compact_cols.size();
    compact_cols.push_back(full_active_schema.GetColumn(
        ar_schema_offset[fact_ar] + fact_gkey_col));
  }
  auto make_fact_gkey_val = [&](size_t fgk_off) -> Value {
    const int64_t v = fact_gkey_min + static_cast<int64_t>(fgk_off);
    return (fact_gkey_type == ValueType::kDate) ? Value::DateFromDays(v)
                                                : Value(v);
  };
  const Schema compact_gkey_schema("star_gkey", std::move(compact_cols));
  const bool use_compact_rep =
      fusion->having == nullptr &&
      std::ranges::all_of(fusion->select_items, [&](const Expression& item) {
        if (!item) {
          return false;
        }
        if (item->Type() == TypeTag::kAggregateExp) {
          return true;
        }
        if (item->Type() == TypeTag::kColumnValue) {
          return LocalColumnOffset(compact_gkey_schema,
                                   item->AsColumnValue().GetColumnName())
              .has_value();
        }
        return IsConstantDirectExpr(item);
      });
  const Schema& rep_schema =
      use_compact_rep ? compact_gkey_schema : full_active_schema;
  const size_t rep_col_count = rep_schema.ColumnCount();

  // Merge worker-local dense group accumulators into final rows.
  uint64_t total_matched = 0;
  for (const auto& wl : locals) {
    total_matched += wl.matched;
  }

  std::vector<const Relation*> keep_rels;
  keep_rels.reserve(n_dims);
  for (size_t ar = 0; ar < n_active; ++ar) {
    if (ar != fact_ar) {
      keep_rels.push_back(&relations[active_rels[ar]]);
    }
  }

  auto worker_has_group = [&](const WorkerAgg& wl, size_t gid) -> bool {
    if (seen_via_agg != SIZE_MAX) {
      if (agg_use_i64_aos[seen_via_agg]) {
        return !wl.cnt_sum_i64[seen_via_agg].empty() &&
               wl.cnt_sum_i64[seen_via_agg][gid].cnt != 0U;
      }
      return !wl.cnt[seen_via_agg].empty() && wl.cnt[seen_via_agg][gid] != 0U;
    }
    return !wl.seen.empty() && wl.seen[gid] != 0U;
  };
  auto first_active_worker = [&](size_t gid) -> size_t {
    for (size_t wi = 0; wi < locals.size(); ++wi) {
      if (worker_has_group(locals[wi], gid)) {
        return wi;
      }
    }
    return locals.size();
  };
  auto merge_group_from = [&](size_t gid, size_t first_w,
                              AggSlotState* merged) -> bool {
    for (size_t ai = 0; ai < n_aggs; ++ai) {
      merged[ai] = AggSlotState{};
    }
    for (size_t wi = first_w; wi < locals.size(); ++wi) {
      const WorkerAgg& wl = locals[wi];
      if (wi != first_w && !worker_has_group(wl, gid)) {
        continue;
      }
      for (size_t ai = 0; ai < n_aggs; ++ai) {
        AggSlotState part;
        if (agg_use_i64_aos[ai]) {
          const auto& cs = wl.cnt_sum_i64[ai][gid];
          part.count = cs.cnt;
          if (part.count > 0) {
            part.numeric_mode = 1;
            part.sum_i128 = static_cast<platform::Int128>(cs.sum);
          }
        } else {
          part.count = wl.cnt[ai][gid];
          if (pax_agg_kind[ai] == 2 && part.count > 0) {
            part.numeric_mode = 1;
            part.sum_i128 = wl.sum_i[ai][gid];
            part.pos_i128 = wl.pos_i[ai][gid];
            part.neg_i128 = wl.neg_i[ai][gid];
          } else if (pax_agg_kind[ai] == 3 && part.count > 0) {
            part.numeric_mode = 2;
            part.sum_dbl = wl.sum_d[ai][gid];
          }
        }
        if (!MergeAggSlot(&merged[ai], part, agg_kinds[ai], 1)) {
          return false;
        }
      }
    }
    return true;
  };
  const size_t merge_workers =
      (locals.size() > 1 && dense_total_groups >= 16384 &&
       dense_total_groups * locals.size() >= 131072)
          ? ParallelWorkerCount(std::max<size_t>(1, dense_total_groups / 4096))
          : 1;

  // Zero-intermediate direct emission when every SELECT item is a bare group
  // key, bare aggregate, or non-volatile constant expression (including window
  // placeholders) and there is no HAVING or output_sink.
  if (use_compact_rep && fusion->output_sink == nullptr) {
    struct DirectOutItem {
      enum class Kind : uint8_t { kDimKey, kFactKey, kAggregate, kConstant };
      Kind kind{Kind::kDimKey};
      size_t dim_i{0};
      size_t key_j{0};
      size_t agg_i{0};
      bool needs_const_eval{false};
      Value const_val;
    };
    const size_t ncols = fusion->select_items.size();
    std::vector<DirectOutItem> out_map;
    out_map.reserve(ncols);
    bool map_ok = true;
    bool pending_const_eval = false;
    for (size_t ci = 0; ci < ncols; ++ci) {
      const Expression& se = fusion->select_items[ci];
      if (!se) {
        map_ok = false;
        break;
      }
      if (se->Type() == TypeTag::kAggregateExp) {
        const AggregateExpression* ptr = &se->AsAggregateExpression();
        size_t found = SIZE_MAX;
        for (size_t ai = 0; ai < n_aggs; ++ai) {
          if (fusion->aggregates[ai] == ptr) {
            found = ai;
            break;
          }
        }
        if (found == SIZE_MAX) {
          map_ok = false;
          break;
        }
        DirectOutItem item;
        item.kind = DirectOutItem::Kind::kAggregate;
        item.agg_i = found;
        out_map.push_back(std::move(item));
      } else if (se->Type() == TypeTag::kColumnValue) {
        const auto off = LocalColumnOffset(compact_gkey_schema,
                                           se->AsColumnValue().GetColumnName());
        if (!off.has_value()) {
          map_ok = false;
          break;
        }
        if (has_fact_gkey &&
            static_cast<size_t>(*off) == fact_gkey_compact_slot) {
          DirectOutItem item;
          item.kind = DirectOutItem::Kind::kFactKey;
          out_map.push_back(std::move(item));
          continue;
        }
        bool found_slot = false;
        for (size_t di = 0; di < n_dims && !found_slot; ++di) {
          for (size_t j = 0; j < dim_gkey_compact_slot[di].size(); ++j) {
            if (dim_gkey_compact_slot[di][j] == static_cast<size_t>(*off)) {
              DirectOutItem item;
              item.kind = DirectOutItem::Kind::kDimKey;
              item.dim_i = di;
              item.key_j = j;
              out_map.push_back(std::move(item));
              found_slot = true;
              break;
            }
          }
        }
        if (!found_slot) {
          map_ok = false;
          break;
        }
      } else if (se->Type() == TypeTag::kConstantValue &&
                 !ContainsParameterSlot(se)) {
        Value cv = se->AsConstantValue().GetValue();
        EnsureOwnedValue(&cv);
        DirectOutItem item;
        item.kind = DirectOutItem::Kind::kConstant;
        item.const_val = std::move(cv);
        out_map.push_back(std::move(item));
      } else if (IsConstantDirectExpr(se)) {
        pending_const_eval = true;
        DirectOutItem item;
        item.kind = DirectOutItem::Kind::kConstant;
        item.needs_const_eval = true;
        out_map.push_back(std::move(item));
      } else {
        map_ok = false;
        break;
      }
    }
    if (map_ok) {
      std::vector<Column> out_cols;
      out_cols.reserve(ncols);
      for (size_t i = 0; i < ncols; ++i) {
        const std::string name =
            i < fusion->select_names.size() && !fusion->select_names[i].empty()
                ? fusion->select_names[i]
                : "col_" + std::to_string(i);
        out_cols.emplace_back(name, ValueType::kNull);
      }
      auto finalize_direct_out = [&](Relation* out_ptr, size_t out_groups) {
        for (const Relation* kr : keep_rels) {
          if (kr != nullptr) {
            RetainColumnarKeepalives(context, *kr);
          }
        }
        out_ptr->hash_joins = n_dims;
        out_ptr->in_memory_hash_joins = n_dims;
        out_ptr->join_comparisons = total_matched;
        out_ptr->peak_intermediate_rows = out_ptr->TotalRows();
        if (context.execution_runtime() != nullptr) {
          ++context.execution_runtime()->grouped_join_fusions;
        }
        fusion->fired = true;
        if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
          (void)std::fprintf(stderr,
                             "[afj] direct_%s_star_jit fired dims=%zu aggs=%zu "
                             "blocks=%zu/%u groups=%zu matched=%llu\n",
                             fact_tlcs != nullptr ? "tlcs" : "ls_store", n_dims,
                             n_aggs, active_blocks.size(), total_blocks,
                             out_groups,
                             static_cast<unsigned long long>(total_matched));
        }
      };

      size_t gid_start = 0;
      if (pending_const_eval) {
        while (gid_start < dense_total_groups &&
               first_active_worker(gid_start) == locals.size()) {
          ++gid_start;
        }
        if (gid_start == dense_total_groups) {
          Relation empty_out(context.execution_runtime());
          empty_out.schema = Schema("", std::move(out_cols));
          RETURN_IF_FAIL(empty_out.FinishSpill());
          RETURN_IF_FAIL(empty_out.GetStatus());
          empty_out.uniform_cell_types = false;
          finalize_direct_out(&empty_out, 0);
          return std::optional<Relation>(std::move(empty_out));
        }
        const Row empty_row;
        const Scope const_scope{.row = &empty_row,
                                .schema = &compact_gkey_schema};
        for (size_t ci = 0; ci < ncols; ++ci) {
          if (!out_map[ci].needs_const_eval) {
            continue;
          }
          ASSIGN_OR_RETURN(Value, cv,
                           TryEvaluate(fusion->select_items[ci], const_scope,
                                       nullptr, context, /*ctes=*/{}));
          EnsureOwnedValue(&cv);
          out_map[ci].const_val = std::move(cv);
        }
      }

      const size_t gid_span = dense_total_groups - gid_start;
      const size_t active_merge_workers =
          std::min(merge_workers, std::max<size_t>(1, gid_span));
      const size_t min_col_bytes = std::max<size_t>(1, ncols) * sizeof(int64_t);
      const bool budget_allows_columnar =
          dense_total_groups <=
          QueryMemoryBudget::Global().Remaining() / min_col_bytes;
      bool can_emit_columnar =
          (fusion->columnar_output || dense_total_groups >= 16384) &&
          budget_allows_columnar;
      std::vector<ValueType> col_types(ncols, ValueType::kNull);
      std::vector<uint8_t> is_constant(ncols, 0);
      std::vector<Value> const_vals(ncols);
      if (can_emit_columnar) {
        for (size_t ci = 0; ci < ncols; ++ci) {
          const DirectOutItem& item = out_map[ci];
          if (item.kind == DirectOutItem::Kind::kConstant) {
            if (!IsColumnarUniformScalarValue(item.const_val)) {
              can_emit_columnar = false;
              break;
            }
            is_constant[ci] = 1;
            const_vals[ci] = item.const_val;
            col_types[ci] = item.const_val.IsNull() ? ValueType::kNull
                                                    : item.const_val.type;
          } else if (item.kind == DirectOutItem::Kind::kFactKey) {
            col_types[ci] = fact_gkey_type;
          } else if (item.kind == DirectOutItem::Kind::kAggregate) {
            const size_t ai = item.agg_i;
            switch (agg_kinds[ai]) {
              case SimpleAggKind::kCountStar:
              case SimpleAggKind::kCount:
                col_types[ci] = ValueType::kInt64;
                break;
              case SimpleAggKind::kAvg:
                col_types[ci] = ValueType::kDouble;
                break;
              case SimpleAggKind::kSum:
                col_types[ci] = (pax_agg_kind[ai] == 3) ? ValueType::kDouble
                                                        : ValueType::kInt64;
                break;
              default:
                can_emit_columnar = false;
                break;
            }
            if (!can_emit_columnar) {
              break;
            }
          } else {
            const DimEdge& de = dims[dim_order[item.dim_i]];
            const Column& dc =
                relations[active_rels[de.dim_ar]].schema.GetColumn(
                    de.gkey_dim_cols[item.key_j]);
            const ValueType dt = dc.Type();
            if (!dc.IsUnsigned() && !dc.IsInterval() &&
                dc.GetCollation() == 0 &&
                (dt == ValueType::kInt64 || dt == ValueType::kDate ||
                 dt == ValueType::kDouble || dt == ValueType::kVarChar)) {
              col_types[ci] = dt;
            } else {
              can_emit_columnar = false;
              break;
            }
          }
        }
      }

      if (can_emit_columnar) {
        std::vector<std::string_view> const_svs;
        std::shared_ptr<ChunkStringArena> const_arena =
            PrepareConstantEmitArena(col_types, is_constant, const_vals,
                                     &const_svs);
        std::vector<std::vector<ColumnarChunk>> worker_chunks(
            active_merge_workers);
        std::vector<std::vector<uint8_t>> worker_saw_non_null(
            active_merge_workers, std::vector<uint8_t>(ncols, 0));
        std::vector<size_t> worker_groups(active_merge_workers, 0);
        std::atomic<bool> merge_failed{false};
        std::atomic<bool> col_type_failed{false};
        auto emit_col_range = [&](size_t w) {
          const size_t g_begin =
              gid_start + (gid_span * w) / active_merge_workers;
          const size_t g_end =
              gid_start + (gid_span * (w + 1)) / active_merge_workers;
          std::array<AggSlotState, kMaxStarAggs> merged{};
          std::array<size_t, kMaxStarDims> dim_codes{};
          auto& chunks = worker_chunks[w];
          auto& saw_non_null = worker_saw_non_null[w];
          size_t groups = 0;
          for (size_t gid = g_begin; gid < g_end; ++gid) {
            if (merge_failed.load(std::memory_order_relaxed) ||
                col_type_failed.load(std::memory_order_relaxed)) {
              return;
            }
            const size_t first_w = first_active_worker(gid);
            if (first_w == locals.size()) {
              continue;
            }
            if (!merge_group_from(gid, first_w, merged.data())) {
              merge_failed.store(true, std::memory_order_relaxed);
              return;
            }
            size_t rem = gid;
            for (size_t di = 0; di < n_dims; ++di) {
              dim_codes[di] = rem / strides[di];
              rem %= strides[di];
            }
            if (chunks.empty() || chunks.back().rows == kColumnarChunkRows) {
              if (!chunks.empty()) {
                FinalizeColumnarEmitChunk(&chunks.back(), col_types,
                                          is_constant, const_vals, const_svs,
                                          const_arena);
              }
              chunks.emplace_back();
              const size_t est_rows =
                  std::min<size_t>(kColumnarChunkRows, g_end - gid);
              InitColumnarEmitChunk(&chunks.back(), est_rows, col_types,
                                    is_constant);
            }
            ColumnarChunk& ch = chunks.back();
            const size_t cur_row = ch.rows;
            for (size_t ci = 0; ci < ncols; ++ci) {
              if (is_constant[ci] != 0) {
                continue;
              }
              const DirectOutItem& item = out_map[ci];
              if (item.kind == DirectOutItem::Kind::kAggregate) {
                Value cell;
                if (!FinishAggSlot(merged[item.agg_i], agg_kinds[item.agg_i],
                                   &cell)) {
                  merge_failed.store(true, std::memory_order_relaxed);
                  return;
                }
                if (!AppendColumnarEmitCell(&ch, ci, col_types[ci], cell,
                                            cur_row, &saw_non_null[ci])) {
                  col_type_failed.store(true, std::memory_order_relaxed);
                  return;
                }
              } else if (item.kind == DirectOutItem::Kind::kFactKey) {
                const Value cell = make_fact_gkey_val(rem);
                if (!AppendColumnarEmitCell(&ch, ci, col_types[ci], cell,
                                            cur_row, &saw_non_null[ci])) {
                  col_type_failed.store(true, std::memory_order_relaxed);
                  return;
                }
              } else {
                const DimEdge& de = dims[dim_order[item.dim_i]];
                const Value& cell =
                    de.unique_gkey_tuples[dim_codes[item.dim_i]][item.key_j];
                if (!AppendColumnarEmitCell(&ch, ci, col_types[ci], cell,
                                            cur_row, &saw_non_null[ci])) {
                  col_type_failed.store(true, std::memory_order_relaxed);
                  return;
                }
              }
            }
            ++ch.rows;
            ++groups;
          }
          if (!chunks.empty()) {
            FinalizeColumnarEmitChunk(&chunks.back(), col_types, is_constant,
                                      const_vals, const_svs, const_arena);
          }
          worker_groups[w] = groups;
        };
        if (active_merge_workers <= 1) {
          emit_col_range(0);
        } else {
          RETURN_IF_FAIL(
              RunParallelTasks(active_merge_workers, emit_col_range));
        }
        if (merge_failed.load(std::memory_order_relaxed)) {
          return std::optional<Relation>{};
        }
        if (!col_type_failed.load(std::memory_order_relaxed)) {
          size_t out_groups = 0;
          size_t total_chunks = 0;
          std::vector<uint8_t> global_saw_non_null(ncols, 0);
          for (size_t w = 0; w < active_merge_workers; ++w) {
            out_groups += worker_groups[w];
            total_chunks += worker_chunks[w].size();
            for (size_t ci = 0; ci < ncols; ++ci) {
              global_saw_non_null[ci] |= worker_saw_non_null[w][ci];
            }
          }
          if (out_groups == 0) {
            Relation out(context.execution_runtime());
            out.schema = Schema("", std::move(out_cols));
            RETURN_IF_FAIL(out.FinishSpill());
            RETURN_IF_FAIL(out.GetStatus());
            out.uniform_cell_types = false;
            finalize_direct_out(&out, 0);
            return std::optional<Relation>(std::move(out));
          }
          auto tbl = std::make_shared<ColumnarTable>();
          tbl->chunks.reserve(total_chunks);
          for (auto& chunks : worker_chunks) {
            for (auto& ch : chunks) {
              tbl->chunks.push_back(std::move(ch));
            }
          }
          tbl->total_rows = out_groups;
          for (size_t ci = 0; ci < ncols; ++ci) {
            if (is_constant[ci] == 0 && global_saw_non_null[ci] == 0) {
              col_types[ci] = ValueType::kNull;
              for (auto& ch : tbl->chunks) {
                ch.columns[ci].ClearFlatVectors();
                ch.columns[ci].SetConstantNull(ValueType::kNull, false, false,
                                               ch.rows);
              }
            }
          }
          if (tbl->EstimatedBytes() <=
              QueryMemoryBudget::Global().Remaining()) {
            for (size_t ci = 0; ci < ncols; ++ci) {
              out_cols[ci] = Column(out_cols[ci].Name(), col_types[ci]);
            }
            const bool all_uniform =
                !out_cols.empty() &&
                std::ranges::all_of(col_types, [](ValueType t) {
                  return t != ValueType::kNull;
                });
            Relation out(context.execution_runtime());
            out.schema = Schema("", std::move(out_cols));
            out.SetColumnarTable(std::move(tbl), all_uniform);
            finalize_direct_out(&out, out_groups);
            return std::optional<Relation>(std::move(out));
          }
        }
      }

      Relation out(context.execution_runtime());
      size_t out_groups = 0;
      bool all_uniform = false;
      auto emit_row_for_gid = [&](size_t gid, const AggSlotState* merged,
                                  Row* dst,
                                  std::vector<ColumnTypeTracker>* tracks) {
        std::array<size_t, kMaxStarDims> dim_codes{};
        size_t rem = gid;
        for (size_t di = 0; di < n_dims; ++di) {
          dim_codes[di] = rem / strides[di];
          rem %= strides[di];
        }
        dst->values_.reserve(ncols);
        for (size_t ci = 0; ci < ncols; ++ci) {
          Value cell;
          const DirectOutItem& item = out_map[ci];
          if (item.kind == DirectOutItem::Kind::kAggregate) {
            if (!FinishAggSlot(merged[item.agg_i], agg_kinds[item.agg_i],
                               &cell)) {
              return false;
            }
          } else if (item.kind == DirectOutItem::Kind::kConstant) {
            cell = item.const_val;
          } else if (item.kind == DirectOutItem::Kind::kFactKey) {
            cell = make_fact_gkey_val(rem);
          } else {
            const DimEdge& de = dims[dim_order[item.dim_i]];
            cell = de.unique_gkey_tuples[dim_codes[item.dim_i]][item.key_j];
          }
          EnsureOwnedValue(&cell);
          (*tracks)[ci].Observe(cell);
          dst->values_.push_back(std::move(cell));
        }
        return true;
      };
      if (active_merge_workers <= 1) {
        std::vector<ColumnTypeTracker> col_tracks(ncols);
        std::array<AggSlotState, kMaxStarAggs> merged{};
        for (size_t gid = gid_start; gid < dense_total_groups; ++gid) {
          const size_t first_w = first_active_worker(gid);
          if (first_w == locals.size()) {
            continue;
          }
          if (!merge_group_from(gid, first_w, merged.data())) {
            return std::optional<Relation>{};
          }
          Row out_row;
          if (!emit_row_for_gid(gid, merged.data(), &out_row, &col_tracks)) {
            return std::optional<Relation>{};
          }
          out.AddRow(std::move(out_row));
          ++out_groups;
        }
        all_uniform = ColumnTypeTracker::FinalizeColumns(
            std::span<const std::vector<ColumnTypeTracker>>(&col_tracks, 1),
            out_cols);
      } else {
        std::vector<std::vector<Row>> worker_rows(active_merge_workers);
        std::vector<std::vector<ColumnTypeTracker>> worker_tracks(
            active_merge_workers, std::vector<ColumnTypeTracker>(ncols));
        std::atomic<bool> merge_failed{false};
        RETURN_IF_FAIL(RunParallelTasks(active_merge_workers, [&](size_t w) {
          const size_t g_begin =
              gid_start + (gid_span * w) / active_merge_workers;
          const size_t g_end =
              gid_start + (gid_span * (w + 1)) / active_merge_workers;
          std::array<AggSlotState, kMaxStarAggs> merged{};
          auto& local_rows = worker_rows[w];
          auto& tracks = worker_tracks[w];
          for (size_t gid = g_begin; gid < g_end; ++gid) {
            if (merge_failed.load(std::memory_order_relaxed)) {
              return;
            }
            const size_t first_w = first_active_worker(gid);
            if (first_w == locals.size()) {
              continue;
            }
            if (!merge_group_from(gid, first_w, merged.data())) {
              merge_failed.store(true, std::memory_order_relaxed);
              return;
            }
            Row out_row;
            if (!emit_row_for_gid(gid, merged.data(), &out_row, &tracks)) {
              merge_failed.store(true, std::memory_order_relaxed);
              return;
            }
            local_rows.push_back(std::move(out_row));
          }
        }));
        if (merge_failed.load(std::memory_order_relaxed)) {
          return std::optional<Relation>{};
        }
        for (size_t w = 0; w < active_merge_workers; ++w) {
          out_groups += worker_rows[w].size();
          for (Row& r : worker_rows[w]) {
            out.AddRow(std::move(r));
          }
        }
        all_uniform =
            ColumnTypeTracker::FinalizeColumns(worker_tracks, out_cols);
      }
      out.schema = Schema("", std::move(out_cols));
      RETURN_IF_FAIL(out.FinishSpill());
      RETURN_IF_FAIL(out.GetStatus());
      out.uniform_cell_types =
          !out.HasSpill() && all_uniform && !out.rows.empty();
      if (fusion->columnar_output && !out.HasSpill() && !out.rows.empty() &&
          out.rows.size() <=
              QueryMemoryBudget::Global().Remaining() / min_col_bytes) {
        ASSIGN_OR_RETURN(std::shared_ptr<ColumnarTable>, built,
                         BuildColumnarTableFromRows(out.schema, out.rows));
        out.SetColumnarTable(std::move(built), all_uniform);
      }
      finalize_direct_out(&out, out_groups);
      return std::optional<Relation>(std::move(out));
    }
  }

  std::vector<Row> final_rep_rows;
  std::vector<std::vector<AggSlotState>> final_group_aggs;
  auto build_rep_row_for_gid = [&](size_t gid) -> Row {
    Row rep{std::vector<Value>(rep_col_count)};
    size_t rem = gid;
    for (size_t di = 0; di < n_dims; ++di) {
      const size_t code = rem / strides[di];
      rem %= strides[di];
      const DimEdge& de = dims[dim_order[di]];
      for (size_t j = 0; j < de.gkey_dim_cols.size(); ++j) {
        const size_t dst_slot =
            use_compact_rep
                ? dim_gkey_compact_slot[di][j]
                : (ar_schema_offset[de.dim_ar] + de.gkey_dim_cols[j]);
        rep.values_[dst_slot] = de.unique_gkey_tuples[code][j];
        EnsureOwnedValue(&rep.values_[dst_slot]);
      }
    }
    if (has_fact_gkey) {
      const size_t dst_slot = use_compact_rep
                                  ? fact_gkey_compact_slot
                                  : (ar_schema_offset[fact_ar] + fact_gkey_col);
      rep.values_[dst_slot] = make_fact_gkey_val(rem);
    }
    return rep;
  };
  if (merge_workers <= 1) {
    for (size_t gid = 0; gid < dense_total_groups; ++gid) {
      const size_t first_w = first_active_worker(gid);
      if (first_w == locals.size()) {
        continue;
      }
      std::vector<AggSlotState> merged(n_aggs);
      if (!merge_group_from(gid, first_w, merged.data())) {
        return std::optional<Relation>{};
      }
      final_rep_rows.push_back(build_rep_row_for_gid(gid));
      final_group_aggs.push_back(std::move(merged));
    }
  } else {
    std::vector<std::vector<Row>> worker_reps(merge_workers);
    std::vector<std::vector<std::vector<AggSlotState>>> worker_aggs(
        merge_workers);
    std::atomic<bool> merge_failed{false};
    RETURN_IF_FAIL(RunParallelTasks(merge_workers, [&](size_t w) {
      const size_t g_begin = (dense_total_groups * w) / merge_workers;
      const size_t g_end = (dense_total_groups * (w + 1)) / merge_workers;
      auto& local_reps = worker_reps[w];
      auto& local_aggs = worker_aggs[w];
      for (size_t gid = g_begin; gid < g_end; ++gid) {
        if (merge_failed.load(std::memory_order_relaxed)) {
          return;
        }
        const size_t first_w = first_active_worker(gid);
        if (first_w == locals.size()) {
          continue;
        }
        std::vector<AggSlotState> merged(n_aggs);
        if (!merge_group_from(gid, first_w, merged.data())) {
          merge_failed.store(true, std::memory_order_relaxed);
          return;
        }
        local_reps.push_back(build_rep_row_for_gid(gid));
        local_aggs.push_back(std::move(merged));
      }
    }));
    if (merge_failed.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
    size_t total_groups = 0;
    for (const auto& lr : worker_reps) {
      total_groups += lr.size();
    }
    final_rep_rows.reserve(total_groups);
    final_group_aggs.reserve(total_groups);
    for (size_t w = 0; w < merge_workers; ++w) {
      for (size_t i = 0; i < worker_reps[w].size(); ++i) {
        final_rep_rows.push_back(std::move(worker_reps[w][i]));
        final_group_aggs.push_back(std::move(worker_aggs[w][i]));
      }
    }
  }

  auto result_or = EmitGroupedProjectionRelation(
      context, rep_schema, final_rep_rows, final_group_aggs, agg_kinds,
      std::nullopt, *fusion, n_dims, total_matched, keep_rels);
  if (!result_or.HasValue()) {
    if (!IsEagerFallbackStatus(result_or.GetStatus())) {
      return result_or.GetStatus();
    }
    return std::optional<Relation>{};
  }
  fusion->fired = true;
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
    (void)std::fprintf(stderr,
                       "[afj] direct_%s_star_jit fired dims=%zu aggs=%zu "
                       "blocks=%zu/%u groups=%zu matched=%llu\n",
                       use_tlcs ? "tlcs" : "ls_store", n_dims, n_aggs,
                       active_blocks.size(), total_blocks,
                       final_rep_rows.size(),
                       static_cast<unsigned long long>(total_matched));
  }
  return std::optional<Relation>(result_or.MoveValue());
}

}  // namespace

StatusOr<std::optional<Relation>> TryGroupedProductHaving(
    TransactionContext& context, const Table& table,
    const std::shared_ptr<const TlcsFile>& tlcs, const SelectStatement& stmt,
    const AggregateExpression& having_sum, double lower_bound) {
  const auto& select = stmt.SelectList();
  if (!tlcs || stmt.Sources().size() != 1 || !stmt.WhereClause() ||
      stmt.GroupBy().size() != 1 || select.size() != 2 || stmt.IsGroupAll() ||
      stmt.Distinct() || stmt.HasDistinctOn() || stmt.Qualify() ||
      stmt.AsStruct() || stmt.ForUpdate() || stmt.HasLimit() ||
      stmt.Offset() != 0U || !stmt.OrderBy().empty() || !select[1].expression ||
      select[1].expression->Type() != TypeTag::kAggregateExp) {
    return std::optional<Relation>{};
  }
  const auto& source = stmt.Sources()[0];
  if (source.sample || source.query || source.unnest || source.is_lateral ||
      source.join_condition || source.from_nested_join) {
    return std::optional<Relation>{};
  }
  // SELECT and HAVING may have distinct aggregate nodes. Both must be
  // exactly the same two-column product, including column qualification.
  const auto& sum = select[1].expression->AsAggregateExpression();
  auto product = [](const AggregateExpression& agg)
      -> std::optional<std::pair<ColumnName, ColumnName>> {
    if (ClassifySimpleAgg(&agg, false) != SimpleAggKind::kSum ||
        agg.InnerLimit() || agg.RespectNulls() ||
        agg.Child()->Type() != TypeTag::kBinaryExp) {
      return std::nullopt;
    }
    const auto& mul = agg.Child()->AsBinaryExpression();
    if (mul.Op() != BinaryOperation::kMultiply ||
        mul.Left()->Type() != TypeTag::kColumnValue ||
        mul.Right()->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    return std::pair{mul.Left()->AsColumnValue().GetColumnName(),
                     mul.Right()->AsColumnValue().GetColumnName()};
  };
  const auto columns = product(sum);
  if (!columns || columns != product(having_sum)) {
    return std::optional<Relation>{};
  }
  GroupedJoinFusionSpec spec;
  spec.eligible = true;
  spec.group_keys = stmt.GroupBy();
  spec.aggregates.push_back(&sum);
  spec.count_star.push_back(false);
  for (const auto& item : select) {
    spec.select_names.push_back(ProjectionName(item, spec.select_items.size()));
    spec.select_items.push_back(item.expression);
  }
  std::vector<Relation> inputs(1);
  inputs.front().schema = table.GetSchema().WithName(
      source.alias.empty() ? source.table : source.alias);
  return TrySmallDimStarDirectAggregateImpl(
      context, table, tlcs.get(), nullptr, 0,
      SplitConjuncts(stmt.WhereClause()), inputs, {}, {}, nullptr, {}, &spec,
      lower_bound);
}

StatusOr<std::optional<Relation>> TrySmallDimStarDirectTlcsAggregate(
    TransactionContext& context, const Table& fact_table,
    const std::shared_ptr<const TlcsFile>& fact_tlcs, size_t fact_idx,
    const std::vector<Expression>& fact_local_preds,
    const std::vector<Relation>& relations,
    const std::vector<uint8_t>& absorbed,
    const std::vector<PredicateInfo>& predicates, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion) {
  return TrySmallDimStarDirectAggregateImpl(
      context, fact_table, fact_tlcs.get(), nullptr, fact_idx, fact_local_preds,
      relations, absorbed, predicates, outer, ctes, fusion);
}

StatusOr<std::optional<Relation>> TrySmallDimStarDirectLsStoreAggregate(
    TransactionContext& context, const Table& fact_table,
    const std::shared_ptr<const LSTableStore>& fact_store, size_t fact_idx,
    const std::vector<Expression>& fact_local_preds,
    const std::vector<Relation>& relations,
    const std::vector<uint8_t>& absorbed,
    const std::vector<PredicateInfo>& predicates, const Scope* outer,
    const CteMap& ctes, GroupedJoinFusionSpec* fusion) {
  return TrySmallDimStarDirectAggregateImpl(
      context, fact_table, nullptr, fact_store.get(), fact_idx,
      fact_local_preds, relations, absorbed, predicates, outer, ctes, fusion);
}

}  // namespace tinylamb::relational_detail
