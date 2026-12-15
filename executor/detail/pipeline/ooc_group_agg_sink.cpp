/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/rewrite.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kPeakReportStepBytes = size_t{64} << 10;

void ObserveBatchedPeakMemory(size_t current_bytes,
                              size_t* last_reported) noexcept {
  if (current_bytes >= *last_reported + kPeakReportStepBytes) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

void FlushBatchedPeakMemory(size_t current_bytes,
                            size_t* last_reported) noexcept {
  if (current_bytes > *last_reported) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

Status CheckGroupAggCancel(const PipelineContext* ctx) noexcept {
  if (ctx != nullptr) {
    return ctx->CheckCancelled();
  }
  return Transaction::CheckThreadStatementTimeout();
}

[[nodiscard]] bool IsCountStarGroupAgg(const AggregateExpression& aggregate) {
  return aggregate.GetType() == AggregationType::kCount &&
         (!aggregate.Child() ||
          (aggregate.Child()->Type() == TypeTag::kColumnValue &&
           aggregate.Child()->AsColumnValue().GetColumnName().name == "*"));
}

Status MergeAccumulatorDirect(
    relational_detail::AggregateAccumulator* dst,
    const relational_detail::AggregateAccumulator& src,
    const relational_detail::AggregateAccumulator::Shape& shape,
    std::string* fallback_blob) {
  if (dst->CanMerge() && src.CanMerge()) {
    return dst->Merge(src);
  }
  fallback_blob->clear();
  RETURN_IF_FAIL(src.SerializePartialState(fallback_blob));
  std::string_view sv(*fallback_blob);
  return dst->MergeSerializedPartialState(&sv, shape);
}

uint64_t HashGroupKeyForPartition(const Row& key) noexcept {
  uint64_t h = 0x9e3779b97f4a7c15ULL;
  for (size_t i = 0; i < key.Count(); ++i) {
    h = HashCombine64(h, std::hash<Value>{}(key[i]));
  }
  return SplitMix64Finalizer(h);
}

RecursivePartitioner::RowHashFn MakePackedPartitionHash(size_t gcnt) {
  return [gcnt](const Row& packed) -> uint64_t {
    uint64_t h = 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < gcnt && i < packed.Count(); ++i) {
      h = HashCombine64(h, std::hash<Value>{}(packed[i]));
    }
    return SplitMix64Finalizer(h);
  };
}

uint64_t HashGroupKeyRow(const Row& key) { return std::hash<Row>{}(key); }

bool NeedsGroupAggCanonicalization(const Value& value, size_t depth = 0) {
  if (value.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (value.type == ValueType::kStruct) {
    for (const auto& [_, field] : value.StructFields()) {
      if (NeedsGroupAggCanonicalization(field, depth + 1)) {
        return true;
      }
    }
    return false;
  }
  if (value.type == ValueType::kArray) {
    for (const Value& elem : value.ArrayElements()) {
      if (NeedsGroupAggCanonicalization(elem, depth + 1)) {
        return true;
      }
    }
    return false;
  }
  if (value.type == ValueType::kVarChar && !value.IsInterval() &&
      !value.IsJson() && CollationOf(value) == Collation::kCaseInsensitive) {
    return std::ranges::any_of(value.value.varchar_value,
                               [](char c) { return c >= 'A' && c <= 'Z'; });
  }
  if (value.type == ValueType::kDouble) {
    const double d = value.value.double_value;
    return std::isnan(d) || (d == 0.0 && std::signbit(d));
  }
  return false;
}

Value CanonicalGroupAggValue(const Value& value, size_t depth = 0) {
  if (depth == 0 && value.type != ValueType::kStruct &&
      value.type != ValueType::kArray) {
    return relational_detail::CanonicalDistinctValue(value);
  }
  if (value.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return value;
  }
  if (value.type == ValueType::kStruct) {
    if (!NeedsGroupAggCanonicalization(value, depth)) {
      return value;
    }
    const auto& fields = value.StructFields();
    std::vector<std::pair<std::string, Value>> canonical_fields;
    canonical_fields.reserve(fields.size());
    for (const auto& [name, field] : fields) {
      canonical_fields.emplace_back(name,
                                    CanonicalGroupAggValue(field, depth + 1));
    }
    return Value::Struct(std::move(canonical_fields));
  }
  if (value.type == ValueType::kArray) {
    if (!NeedsGroupAggCanonicalization(value, depth)) {
      return value;
    }
    const auto& elems = value.ArrayElements();
    std::vector<Value> canonical_elems;
    canonical_elems.reserve(elems.size());
    for (const Value& elem : elems) {
      canonical_elems.push_back(CanonicalGroupAggValue(elem, depth + 1));
    }
    return Value::Array(std::move(canonical_elems),
                        value.ArrayElementSqlType());
  }
  return relational_detail::CanonicalDistinctValue(value);
}

StatusOr<bool> EvaluateHavingOnRow(
    const Expression& having_predicate,
    const std::vector<Expression>& having_conjuncts,
    const Schema& output_schema, const Row& row) {
  if (!having_predicate) {
    return true;
  }
  if (having_conjuncts.size() >= 2) {
    return relational_detail::EvaluateConjunctsTolerant(
        having_conjuncts, [&](const Expression& conjunct) {
          return EvalRowExpression(conjunct, output_schema, row);
        });
  }
  ASSIGN_OR_RETURN(Value, verdict,
                   EvalRowExpression(having_predicate, output_schema, row));
  return relational_detail::Truthy(verdict);
}

Status AccumulateDirectColumnCell(
    const AggregateExpression* agg,
    relational_detail::AggregateAccumulator* state, const ColumnVector& col,
    size_t r) {
  const AggregationType agg_type = agg->GetType();
  const bool is_null =
      (col.Type() == ValueType::kNull && !col.IsHeterogeneous()) ||
      col.IsNull(r);
  if (is_null) {
    switch (agg_type) {
      case AggregationType::kCount:
      case AggregationType::kSum:
      case AggregationType::kAvg:
      case AggregationType::kMin:
      case AggregationType::kMax:
      case AggregationType::kBitAnd:
      case AggregationType::kBitOr:
      case AggregationType::kBitXor:
      case AggregationType::kLogicalAnd:
      case AggregationType::kLogicalOr:
        return Status::kSuccess;
      default:
        return state->Add(Value());
    }
  }
  if (agg_type == AggregationType::kCount) {
    state->count += 1;
    return Status::kSuccess;
  }
  if (!col.IsHeterogeneous()) {
    if (agg_type == AggregationType::kSum) {
      if (col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
          !state->sum_is_uint64 && !state->total_is_double &&
          col.IntegerData().size() > r) {
        if (__builtin_add_overflow(state->int_total, col.IntegerData()[r],
                                   &state->int_total)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
        state->count += 1;
        return Status::kSuccess;
      }
      if (col.Type() == ValueType::kDouble && col.DoubleData().size() > r) {
        const double v = col.DoubleData()[r];
        if (std::isinf(v)) {
          state->sum_saw_infinite_input_ = true;
        }
        state->total += v;
        state->total_is_double = true;
        state->count += 1;
        return Status::kSuccess;
      }
    } else if (agg_type == AggregationType::kAvg) {
      if (col.Type() == ValueType::kDouble && col.DoubleData().size() > r) {
        state->total += col.DoubleData()[r];
        state->count += 1;
        return Status::kSuccess;
      }
      if ((col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) &&
          col.IntegerData().size() > r) {
        const int64_t raw = col.IntegerData()[r];
        const bool is_unsigned =
            col.IsUnsigned() && col.Type() == ValueType::kInt64;
        state->total += is_unsigned
                            ? static_cast<double>(static_cast<uint64_t>(raw))
                            : static_cast<double>(raw);
        state->count += 1;
        return Status::kSuccess;
      }
    }
  }
  return state->Add(col.ValueAt(r));
}

// Matches ExternalSorter's ascending `ignore_collation_tags` OocSortKey
// ordering over canonicalized group keys (ExtractKeyFromRaw). Non-interval
// VARCHARs are already folded by CanonicalDistinctValue and compare by raw
// bytes regardless of collation tag so mixed CI/binary tags stay in one group,
// matching GroupKeyEqual / DistinctValueEqual.
int CompareCanonicalGroupKeys(const Row& lhs, const Row& rhs) {
  static const SortKeyOrder kDefaultOrder{};
  const size_t n = std::min(lhs.Count(), rhs.Count());
  for (size_t i = 0; i < n; ++i) {
    const bool lhs_null = lhs[i].IsNull();
    const bool rhs_null = rhs[i].IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null == rhs_null) {
        continue;
      }
      return kDefaultOrder.NullsFirst() ? (lhs_null ? -1 : 1)
                                        : (lhs_null ? 1 : -1);
    }
    int cmp = 0;
    if (lhs[i].type == ValueType::kVarChar &&
        rhs[i].type == ValueType::kVarChar && !lhs[i].IsInterval() &&
        !rhs[i].IsInterval()) {
      cmp = lhs[i].value.varchar_value.compare(rhs[i].value.varchar_value);
    } else {
      cmp = kDefaultOrder.Compare(lhs[i], rhs[i]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  if (lhs.Count() != rhs.Count()) {
    return lhs.Count() < rhs.Count() ? -1 : 1;
  }
  return 0;
}

// Saturating add for per-group byte accounting: an extreme cardinality must
// not wrap accounted_bytes below the budget so that kTooBigData still fires.
constexpr size_t SaturatingAddBytes(size_t a, size_t b) noexcept {
  return b > std::numeric_limits<size_t>::max() - a
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

constexpr bool WillAddExceed(size_t a, size_t b, size_t limit) noexcept {
  return limit > 0 && (a > limit || b > limit - a);
}

// Validity-bitmap popcount bulk path for COUNT(col): 64 rows per popcount op.
size_t CountValidRows(const ColumnVector& col) noexcept {
  const size_t n = col.Size();
  if (n == 0) {
    return 0;
  }
  if (col.Type() == ValueType::kNull && !col.IsHeterogeneous()) {
    return 0;
  }
  const std::vector<uint64_t>& null_bitmap = col.NullBitmap();
  if (null_bitmap.empty()) {
    return n;
  }
  const size_t full_words = n / 64;
  const size_t covered_full = std::min(full_words, null_bitmap.size());
  size_t null_count = 0;
  for (size_t w = 0; w < covered_full; ++w) {
    null_count += static_cast<size_t>(std::popcount(null_bitmap[w]));
  }
  const size_t tail_bits = n % 64;
  if (tail_bits != 0 && full_words < null_bitmap.size()) {
    const uint64_t mask = (uint64_t{1} << tail_bits) - 1;
    null_count +=
        static_cast<size_t>(std::popcount(null_bitmap[full_words] & mask));
  }
  return n - null_count;
}

bool HasAnyNullInColumn(const ColumnVector& col) noexcept {
  const size_t n = col.Size();
  if (n == 0) {
    return false;
  }
  if (col.Type() == ValueType::kNull && !col.IsHeterogeneous()) {
    return true;
  }
  const std::vector<uint64_t>& null_bitmap = col.NullBitmap();
  if (null_bitmap.empty()) {
    return false;
  }
  const size_t full_words = n / 64;
  const size_t covered_full = std::min(full_words, null_bitmap.size());
  uint64_t any = 0;
  for (size_t w = 0; w < covered_full; ++w) {
    any |= null_bitmap[w];
  }
  if (any != 0) {
    return true;
  }
  const size_t tail_bits = n % 64;
  if (tail_bits != 0 && full_words < null_bitmap.size()) {
    const uint64_t mask = (uint64_t{1} << tail_bits) - 1;
    return (null_bitmap[full_words] & mask) != 0;
  }
  return false;
}

uint64_t ValidWordMask(const std::vector<uint64_t>& null_bitmap,
                       size_t word_idx, size_t n) noexcept {
  const size_t base = word_idx * 64;
  if (base >= n) {
    return 0;
  }
  const size_t rem = n - base;
  const uint64_t domain_mask =
      rem >= 64 ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1);
  const uint64_t null_word =
      word_idx < null_bitmap.size() ? null_bitmap[word_idx] : uint64_t{0};
  return (~null_word) & domain_mask;
}

// Fast columnar selection-vector accumulator for ungrouped scalar aggregates
// (`input_filter_` fused into OocGroupAggSink with `selected` rows).
StatusOr<bool> TryBulkAccumulateUngroupedSelected(
    const AggregateExpression* agg,
    relational_detail::AggregateAccumulator* state, const ColumnVector& col,
    std::span<const uint32_t> selected) {
  const size_t m = selected.size();
  const size_t n = col.Size();
  const AggregationType agg_type = agg->GetType();
  const bool is_all_null = (col.Type() == ValueType::kNull);
  if (is_all_null) {
    return true;
  }
  const bool has_nulls = HasAnyNullInColumn(col);

  switch (agg_type) {
    case AggregationType::kCount: {
      if (!has_nulls) {
        state->count += static_cast<int64_t>(m);
        return true;
      }
      int64_t valid = 0;
      for (const uint32_t r : selected) {
        if (!col.IsNull(r)) {
          ++valid;
        }
      }
      state->count += valid;
      return true;
    }

    case AggregationType::kSum: {
      if (col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
          !state->sum_is_uint64 && !state->total_is_double) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        int64_t acc = state->int_total;
        if (!has_nulls) {
          for (const uint32_t r : selected) {
            if (__builtin_add_overflow(acc, data[r], &acc)) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in SUM");
            }
          }
          state->int_total = acc;
          state->count += static_cast<int64_t>(m);
          return true;
        }
        int64_t valid = 0;
        for (const uint32_t r : selected) {
          if (col.IsNull(r)) {
            continue;
          }
          if (__builtin_add_overflow(acc, data[r], &acc)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in SUM");
          }
          ++valid;
        }
        state->int_total = acc;
        state->count += valid;
        return true;
      }
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        double chunk_sum = 0.0;
        if (!has_nulls) {
          for (const uint32_t r : selected) {
            chunk_sum += data[r];
          }
          if (!std::isfinite(chunk_sum)) {
            for (const uint32_t r : selected) {
              if (std::isinf(data[r])) {
                state->sum_saw_infinite_input_ = true;
                break;
              }
            }
          }
          state->total += chunk_sum;
          state->total_is_double = true;
          state->count += static_cast<int64_t>(m);
          return true;
        }
        int64_t valid = 0;
        bool saw_inf = false;
        for (const uint32_t r : selected) {
          if (col.IsNull(r)) {
            continue;
          }
          const double v = data[r];
          if (std::isinf(v)) {
            saw_inf = true;
          }
          chunk_sum += v;
          ++valid;
        }
        if (valid > 0) {
          if (saw_inf) {
            state->sum_saw_infinite_input_ = true;
          }
          state->total += chunk_sum;
          state->total_is_double = true;
          state->count += valid;
        }
        return true;
      }
      return false;
    }

    case AggregationType::kAvg: {
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        double chunk_sum = 0.0;
        if (!has_nulls) {
          for (const uint32_t r : selected) {
            chunk_sum += data[r];
          }
          state->total += chunk_sum;
          state->count += static_cast<int64_t>(m);
          return true;
        }
        int64_t valid = 0;
        for (const uint32_t r : selected) {
          if (!col.IsNull(r)) {
            chunk_sum += data[r];
            ++valid;
          }
        }
        state->total += chunk_sum;
        state->count += valid;
        return true;
      }
      if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        const bool is_unsigned =
            col.IsUnsigned() && col.Type() == ValueType::kInt64;
        auto to_double = [is_unsigned](int64_t raw) noexcept -> double {
          return is_unsigned ? static_cast<double>(static_cast<uint64_t>(raw))
                             : static_cast<double>(raw);
        };
        double chunk_sum = 0.0;
        if (!has_nulls) {
          for (const uint32_t r : selected) {
            chunk_sum += to_double(data[r]);
          }
          state->total += chunk_sum;
          state->count += static_cast<int64_t>(m);
          return true;
        }
        int64_t valid = 0;
        for (const uint32_t r : selected) {
          if (!col.IsNull(r)) {
            chunk_sum += to_double(data[r]);
            ++valid;
          }
        }
        state->total += chunk_sum;
        state->count += valid;
        return true;
      }
      return false;
    }

    case AggregationType::kMin:
    case AggregationType::kMax: {
      const bool is_min = (agg_type == AggregationType::kMin);
      if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        if (col.IsUnsigned() && col.Type() == ValueType::kInt64) {
          uint64_t best = 0;
          int64_t valid = 0;
          for (const uint32_t r : selected) {
            if (has_nulls && col.IsNull(r)) {
              continue;
            }
            const auto v = static_cast<uint64_t>(data[r]);
            if (valid == 0 || (is_min ? (v < best) : (best < v))) {
              best = v;
            }
            ++valid;
          }
          if (valid > 0) {
            RETURN_IF_FAIL(
                state->Add(Value(static_cast<int64_t>(best)).WithUnsigned()));
            state->count += (valid - 1);
          }
          return true;
        }
        int64_t best = 0;
        int64_t valid = 0;
        for (const uint32_t r : selected) {
          if (has_nulls && col.IsNull(r)) {
            continue;
          }
          const int64_t v = data[r];
          if (valid == 0 || (is_min ? (v < best) : (best < v))) {
            best = v;
          }
          ++valid;
        }
        if (valid > 0) {
          const Value v = col.Type() == ValueType::kDate
                              ? Value::DateFromDays(best)
                              : Value(best);
          RETURN_IF_FAIL(state->Add(v));
          state->count += (valid - 1);
        }
        return true;
      }
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        double best = 0.0;
        int64_t valid = 0;
        bool any_nan = false;
        for (const uint32_t r : selected) {
          if (has_nulls && col.IsNull(r)) {
            continue;
          }
          const double v = data[r];
          any_nan |= std::isnan(v);
          if (valid == 0 || (is_min ? (v < best) : (best < v))) {
            best = v;
          }
          ++valid;
        }
        if (valid > 0) {
          if (any_nan) {
            RETURN_IF_FAIL(
                state->Add(Value(std::numeric_limits<double>::quiet_NaN())));
          } else {
            RETURN_IF_FAIL(state->Add(Value(best)));
          }
          state->count += (valid - 1);
        }
        return true;
      }
      return false;
    }

    default:
      return false;
  }
}

std::optional<int> ResolveDirectAggChildOffset(const AggregateExpression* agg,
                                               const Schema& input_schema,
                                               bool allow_unsigned) {
  if (agg == nullptr || agg->Child() == nullptr) {
    return std::nullopt;
  }
  const ExpressionBase* child = agg->Child().get();
  if (child->Type() == TypeTag::kColumnValue) {
    const int off = input_schema.Offset(child->AsColumnValue().GetColumnName());
    return off >= 0 ? std::optional<int>(off) : std::nullopt;
  }
  if (agg->GetType() == AggregationType::kAvg &&
      child->Type() == TypeTag::kCastExp) {
    const auto* cast = static_cast<const CastExpression*>(child);
    if (cast->TargetValueType() == ValueType::kDouble &&
        cast->Child() != nullptr &&
        cast->Child()->Type() == TypeTag::kColumnValue) {
      const int off =
          input_schema.Offset(cast->Child()->AsColumnValue().GetColumnName());
      if (off >= 0 && static_cast<size_t>(off) < input_schema.ColumnCount()) {
        const Column& col_def =
            input_schema.GetColumn(static_cast<size_t>(off));
        const ValueType vt = col_def.Type();
        if ((vt == ValueType::kInt64 && !col_def.IsBool() &&
             (allow_unsigned || !col_def.IsUnsigned())) ||
            vt == ValueType::kDouble) {
          return off;
        }
      }
    }
  }
  return std::nullopt;
}

StatusOr<bool> TryBulkAccumulateColumnVector(
    const AggregateExpression* agg,
    relational_detail::AggregateAccumulator* state, const ColumnVector& col,
    size_t n, std::span<const uint32_t> selected = {}) {
  if (agg == nullptr || state == nullptr) {
    return false;
  }
  if (state->IsDone()) {
    return true;
  }
  if (agg->Distinct() || agg->HasWhereFilter() || agg->NeedsGroupContext() ||
      agg->HasInnerGroupBy() || !agg->InnerOrderBy().empty()) {
    return false;
  }
  const AggregationType agg_type = agg->GetType();
  const size_t active_n = selected.empty() ? n : selected.size();
  if (active_n == 0) {
    return true;
  }
  if (agg_type == AggregationType::kCount &&
      (agg->Child() == nullptr ||
       (agg->Child()->Type() == TypeTag::kColumnValue &&
        agg->Child()->AsColumnValue().GetColumnName().name == "*"))) {
    state->count += static_cast<int64_t>(active_n);
    return true;
  }
  if (col.IsHeterogeneous()) {
    return false;
  }
  if (!selected.empty()) {
    return TryBulkAccumulateUngroupedSelected(agg, state, col, selected);
  }
  if (col.Size() != n) {
    return false;
  }

  if (agg_type == AggregationType::kCount) {
    state->count += static_cast<int64_t>(CountValidRows(col));
    return true;
  }

  const bool is_all_null = (col.Type() == ValueType::kNull);
  const bool has_nulls = !is_all_null && HasAnyNullInColumn(col);
  const std::vector<uint64_t>& null_bitmap = col.NullBitmap();
  const size_t word_count = (n + 63) / 64;

  switch (agg_type) {
    case AggregationType::kSum: {
      if (is_all_null) {
        return true;
      }
      if (col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
          !state->sum_is_uint64 && !state->total_is_double) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        int64_t acc = state->int_total;
        if (!has_nulls) {
          for (size_t r = 0; r < n; ++r) {
            if (__builtin_add_overflow(acc, data[r], &acc)) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow in SUM");
            }
          }
          state->int_total = acc;
          state->count += static_cast<int64_t>(n);
          return true;
        }
        int64_t valid_count = 0;
        for (size_t w = 0; w < word_count; ++w) {
          uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
          if (valid_mask == 0) {
            continue;
          }
          const size_t base = w * 64;
          if (valid_mask == ~uint64_t{0}) {
            for (size_t i = 0; i < 64; ++i) {
              if (__builtin_add_overflow(acc, data[base + i], &acc)) {
                return StatusError(StatusCode::kIsInfinity,
                                   "integer overflow in SUM");
              }
            }
            valid_count += 64;
          } else {
            while (valid_mask != 0) {
              const auto bit =
                  static_cast<size_t>(std::countr_zero(valid_mask));
              valid_mask &= valid_mask - 1;
              if (__builtin_add_overflow(acc, data[base + bit], &acc)) {
                return StatusError(StatusCode::kIsInfinity,
                                   "integer overflow in SUM");
              }
              ++valid_count;
            }
          }
        }
        state->int_total = acc;
        state->count += valid_count;
        return true;
      }
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        if (!has_nulls) {
          double s0 = 0.0;
          double s1 = 0.0;
          double s2 = 0.0;
          double s3 = 0.0;
          size_t r = 0;
          for (; r + 4 <= n; r += 4) {
            s0 += data[r];
            s1 += data[r + 1];
            s2 += data[r + 2];
            s3 += data[r + 3];
          }
          double chunk_sum = (s0 + s1) + (s2 + s3);
          for (; r < n; ++r) {
            chunk_sum += data[r];
          }
          if (!std::isfinite(chunk_sum)) {
            for (size_t i = 0; i < n; ++i) {
              if (std::isinf(data[i])) {
                state->sum_saw_infinite_input_ = true;
                break;
              }
            }
          }
          state->total += chunk_sum;
          state->total_is_double = true;
          state->count += static_cast<int64_t>(n);
          return true;
        }
        double chunk_sum = 0.0;
        int64_t valid_count = 0;
        bool saw_inf = false;
        for (size_t w = 0; w < word_count; ++w) {
          uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
          if (valid_mask == 0) {
            continue;
          }
          const size_t base = w * 64;
          if (valid_mask == ~uint64_t{0}) {
            double s0 = 0.0;
            double s1 = 0.0;
            double s2 = 0.0;
            double s3 = 0.0;
            for (size_t i = 0; i < 64; i += 4) {
              s0 += data[base + i];
              s1 += data[base + i + 1];
              s2 += data[base + i + 2];
              s3 += data[base + i + 3];
            }
            const double block_sum = (s0 + s1) + (s2 + s3);
            if (!saw_inf && !std::isfinite(block_sum)) {
              for (size_t i = 0; i < 64; ++i) {
                if (std::isinf(data[base + i])) {
                  saw_inf = true;
                  break;
                }
              }
            }
            chunk_sum += block_sum;
            valid_count += 64;
          } else {
            while (valid_mask != 0) {
              const auto bit =
                  static_cast<size_t>(std::countr_zero(valid_mask));
              valid_mask &= valid_mask - 1;
              const double v = data[base + bit];
              if (std::isinf(v)) {
                saw_inf = true;
              }
              chunk_sum += v;
              ++valid_count;
            }
          }
        }
        if (valid_count > 0) {
          if (saw_inf) {
            state->sum_saw_infinite_input_ = true;
          }
          state->total += chunk_sum;
          state->total_is_double = true;
          state->count += valid_count;
        }
        return true;
      }
      return false;
    }

    case AggregationType::kAvg: {
      if (is_all_null) {
        return true;
      }
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        if (!has_nulls) {
          double s0 = 0.0;
          double s1 = 0.0;
          double s2 = 0.0;
          double s3 = 0.0;
          size_t r = 0;
          for (; r + 4 <= n; r += 4) {
            s0 += data[r];
            s1 += data[r + 1];
            s2 += data[r + 2];
            s3 += data[r + 3];
          }
          double chunk_sum = (s0 + s1) + (s2 + s3);
          for (; r < n; ++r) {
            chunk_sum += data[r];
          }
          state->total += chunk_sum;
          state->count += static_cast<int64_t>(n);
          return true;
        }
        double chunk_sum = 0.0;
        int64_t valid_count = 0;
        for (size_t w = 0; w < word_count; ++w) {
          uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
          if (valid_mask == 0) {
            continue;
          }
          const size_t base = w * 64;
          if (valid_mask == ~uint64_t{0}) {
            double s0 = 0.0;
            double s1 = 0.0;
            double s2 = 0.0;
            double s3 = 0.0;
            for (size_t i = 0; i < 64; i += 4) {
              s0 += data[base + i];
              s1 += data[base + i + 1];
              s2 += data[base + i + 2];
              s3 += data[base + i + 3];
            }
            chunk_sum += (s0 + s1) + (s2 + s3);
            valid_count += 64;
          } else {
            while (valid_mask != 0) {
              const auto bit =
                  static_cast<size_t>(std::countr_zero(valid_mask));
              valid_mask &= valid_mask - 1;
              chunk_sum += data[base + bit];
              ++valid_count;
            }
          }
        }
        state->total += chunk_sum;
        state->count += valid_count;
        return true;
      }
      if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        const bool is_unsigned =
            col.IsUnsigned() && col.Type() == ValueType::kInt64;
        auto to_double = [is_unsigned](int64_t raw) noexcept -> double {
          return is_unsigned ? static_cast<double>(static_cast<uint64_t>(raw))
                             : static_cast<double>(raw);
        };
        if (!has_nulls) {
          double s0 = 0.0;
          double s1 = 0.0;
          double s2 = 0.0;
          double s3 = 0.0;
          size_t r = 0;
          for (; r + 4 <= n; r += 4) {
            s0 += to_double(data[r]);
            s1 += to_double(data[r + 1]);
            s2 += to_double(data[r + 2]);
            s3 += to_double(data[r + 3]);
          }
          double chunk_sum = (s0 + s1) + (s2 + s3);
          for (; r < n; ++r) {
            chunk_sum += to_double(data[r]);
          }
          state->total += chunk_sum;
          state->count += static_cast<int64_t>(n);
          return true;
        }
        double chunk_sum = 0.0;
        int64_t valid_count = 0;
        for (size_t w = 0; w < word_count; ++w) {
          uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
          if (valid_mask == 0) {
            continue;
          }
          const size_t base = w * 64;
          if (valid_mask == ~uint64_t{0}) {
            double s0 = 0.0;
            double s1 = 0.0;
            double s2 = 0.0;
            double s3 = 0.0;
            for (size_t i = 0; i < 64; i += 4) {
              s0 += to_double(data[base + i]);
              s1 += to_double(data[base + i + 1]);
              s2 += to_double(data[base + i + 2]);
              s3 += to_double(data[base + i + 3]);
            }
            chunk_sum += (s0 + s1) + (s2 + s3);
            valid_count += 64;
          } else {
            while (valid_mask != 0) {
              const auto bit =
                  static_cast<size_t>(std::countr_zero(valid_mask));
              valid_mask &= valid_mask - 1;
              chunk_sum += to_double(data[base + bit]);
              ++valid_count;
            }
          }
        }
        state->total += chunk_sum;
        state->count += valid_count;
        return true;
      }
      return false;
    }

    case AggregationType::kMin:
    case AggregationType::kMax: {
      if (is_all_null) {
        return true;
      }
      const bool is_min = (agg_type == AggregationType::kMin);
      if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) {
        if (col.IntegerData().size() < n) {
          return false;
        }
        const int64_t* data = col.IntegerData().data();
        if (col.IsUnsigned() && col.Type() == ValueType::kInt64) {
          auto pick = [is_min](uint64_t a, uint64_t b) noexcept -> uint64_t {
            return is_min ? (b < a ? b : a) : (a < b ? b : a);
          };
          uint64_t best = 0;
          int64_t valid_count = 0;
          if (!has_nulls) {
            auto m0 = static_cast<uint64_t>(data[0]);
            uint64_t m1 = m0;
            uint64_t m2 = m0;
            uint64_t m3 = m0;
            size_t r = 0;
            for (; r + 4 <= n; r += 4) {
              m0 = pick(m0, static_cast<uint64_t>(data[r]));
              m1 = pick(m1, static_cast<uint64_t>(data[r + 1]));
              m2 = pick(m2, static_cast<uint64_t>(data[r + 2]));
              m3 = pick(m3, static_cast<uint64_t>(data[r + 3]));
            }
            best = pick(pick(m0, m1), pick(m2, m3));
            for (; r < n; ++r) {
              best = pick(best, static_cast<uint64_t>(data[r]));
            }
            valid_count = static_cast<int64_t>(n);
          } else {
            for (size_t w = 0; w < word_count; ++w) {
              uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
              if (valid_mask == 0) {
                continue;
              }
              const size_t base = w * 64;
              if (valid_mask == ~uint64_t{0}) {
                auto m0 = static_cast<uint64_t>(data[base]);
                uint64_t m1 = m0;
                uint64_t m2 = m0;
                uint64_t m3 = m0;
                for (size_t i = 0; i < 64; i += 4) {
                  m0 = pick(m0, static_cast<uint64_t>(data[base + i]));
                  m1 = pick(m1, static_cast<uint64_t>(data[base + i + 1]));
                  m2 = pick(m2, static_cast<uint64_t>(data[base + i + 2]));
                  m3 = pick(m3, static_cast<uint64_t>(data[base + i + 3]));
                }
                const uint64_t block_best = pick(pick(m0, m1), pick(m2, m3));
                best = valid_count == 0 ? block_best : pick(best, block_best);
                valid_count += 64;
              } else {
                while (valid_mask != 0) {
                  const auto bit =
                      static_cast<size_t>(std::countr_zero(valid_mask));
                  valid_mask &= valid_mask - 1;
                  const auto v = static_cast<uint64_t>(data[base + bit]);
                  best = valid_count == 0 ? v : pick(best, v);
                  ++valid_count;
                }
              }
            }
          }
          if (valid_count > 0) {
            RETURN_IF_FAIL(
                state->Add(Value(static_cast<int64_t>(best)).WithUnsigned()));
            state->count += (valid_count - 1);
          }
          return true;
        }
        auto pick = [is_min](int64_t a, int64_t b) noexcept -> int64_t {
          return is_min ? (b < a ? b : a) : (a < b ? b : a);
        };
        int64_t best = 0;
        int64_t valid_count = 0;
        if (!has_nulls) {
          int64_t m0 = data[0];
          int64_t m1 = m0;
          int64_t m2 = m0;
          int64_t m3 = m0;
          size_t r = 0;
          for (; r + 4 <= n; r += 4) {
            m0 = pick(m0, data[r]);
            m1 = pick(m1, data[r + 1]);
            m2 = pick(m2, data[r + 2]);
            m3 = pick(m3, data[r + 3]);
          }
          best = pick(pick(m0, m1), pick(m2, m3));
          for (; r < n; ++r) {
            best = pick(best, data[r]);
          }
          valid_count = static_cast<int64_t>(n);
        } else {
          for (size_t w = 0; w < word_count; ++w) {
            uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
            if (valid_mask == 0) {
              continue;
            }
            const size_t base = w * 64;
            if (valid_mask == ~uint64_t{0}) {
              int64_t m0 = data[base];
              int64_t m1 = m0;
              int64_t m2 = m0;
              int64_t m3 = m0;
              for (size_t i = 0; i < 64; i += 4) {
                m0 = pick(m0, data[base + i]);
                m1 = pick(m1, data[base + i + 1]);
                m2 = pick(m2, data[base + i + 2]);
                m3 = pick(m3, data[base + i + 3]);
              }
              const int64_t block_best = pick(pick(m0, m1), pick(m2, m3));
              best = valid_count == 0 ? block_best : pick(best, block_best);
              valid_count += 64;
            } else {
              while (valid_mask != 0) {
                const auto bit =
                    static_cast<size_t>(std::countr_zero(valid_mask));
                valid_mask &= valid_mask - 1;
                const int64_t v = data[base + bit];
                best = valid_count == 0 ? v : pick(best, v);
                ++valid_count;
              }
            }
          }
        }
        if (valid_count > 0) {
          const Value v = col.Type() == ValueType::kDate
                              ? Value::DateFromDays(best)
                              : Value(best);
          RETURN_IF_FAIL(state->Add(v));
          state->count += (valid_count - 1);
        }
        return true;
      }
      if (col.Type() == ValueType::kDouble) {
        if (col.DoubleData().size() < n) {
          return false;
        }
        const double* data = col.DoubleData().data();
        auto pick = [is_min](double a, double b) noexcept -> double {
          return is_min ? (b < a ? b : a) : (a < b ? b : a);
        };
        double best = 0.0;
        int64_t valid_count = 0;
        bool any_nan = false;
        if (!has_nulls) {
          double m0 = data[0];
          double m1 = m0;
          double m2 = m0;
          double m3 = m0;
          any_nan = std::isnan(m0);
          size_t r = 0;
          for (; r + 4 <= n; r += 4) {
            const double v0 = data[r];
            const double v1 = data[r + 1];
            const double v2 = data[r + 2];
            const double v3 = data[r + 3];
            any_nan |= std::isnan(v0) || std::isnan(v1) || std::isnan(v2) ||
                       std::isnan(v3);
            m0 = pick(m0, v0);
            m1 = pick(m1, v1);
            m2 = pick(m2, v2);
            m3 = pick(m3, v3);
          }
          best = pick(pick(m0, m1), pick(m2, m3));
          for (; r < n; ++r) {
            const double v = data[r];
            any_nan |= std::isnan(v);
            best = pick(best, v);
          }
          valid_count = static_cast<int64_t>(n);
        } else {
          for (size_t w = 0; w < word_count; ++w) {
            uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
            if (valid_mask == 0) {
              continue;
            }
            const size_t base = w * 64;
            if (valid_mask == ~uint64_t{0}) {
              double m0 = data[base];
              double m1 = m0;
              double m2 = m0;
              double m3 = m0;
              any_nan |= std::isnan(m0);
              for (size_t i = 0; i < 64; i += 4) {
                const double v0 = data[base + i];
                const double v1 = data[base + i + 1];
                const double v2 = data[base + i + 2];
                const double v3 = data[base + i + 3];
                any_nan |= std::isnan(v0) || std::isnan(v1) || std::isnan(v2) ||
                           std::isnan(v3);
                m0 = pick(m0, v0);
                m1 = pick(m1, v1);
                m2 = pick(m2, v2);
                m3 = pick(m3, v3);
              }
              const double block_best = pick(pick(m0, m1), pick(m2, m3));
              best = valid_count == 0 ? block_best : pick(best, block_best);
              valid_count += 64;
            } else {
              while (valid_mask != 0) {
                const auto bit =
                    static_cast<size_t>(std::countr_zero(valid_mask));
                valid_mask &= valid_mask - 1;
                const double v = data[base + bit];
                any_nan |= std::isnan(v);
                best = valid_count == 0 ? v : pick(best, v);
                ++valid_count;
              }
            }
          }
        }
        if (valid_count > 0) {
          if (any_nan) {
            RETURN_IF_FAIL(
                state->Add(Value(std::numeric_limits<double>::quiet_NaN())));
          } else {
            RETURN_IF_FAIL(state->Add(Value(best)));
          }
          state->count += (valid_count - 1);
        }
        return true;
      }
      return false;
    }

    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor: {
      if (is_all_null) {
        return true;
      }
      if (col.Type() != ValueType::kInt64 || col.IntegerData().size() < n) {
        return false;
      }
      const int64_t* data = col.IntegerData().data();
      auto combine = [agg_type](uint64_t a, uint64_t b) noexcept -> uint64_t {
        if (agg_type == AggregationType::kBitAnd) {
          return a & b;
        }
        if (agg_type == AggregationType::kBitOr) {
          return a | b;
        }
        return a ^ b;
      };
      const uint64_t identity =
          agg_type == AggregationType::kBitAnd ? ~uint64_t{0} : uint64_t{0};
      uint64_t acc = identity;
      bool any_valid = false;
      if (!has_nulls) {
        uint64_t a0 = identity;
        uint64_t a1 = identity;
        uint64_t a2 = identity;
        uint64_t a3 = identity;
        size_t r = 0;
        for (; r + 4 <= n; r += 4) {
          a0 = combine(a0, static_cast<uint64_t>(data[r]));
          a1 = combine(a1, static_cast<uint64_t>(data[r + 1]));
          a2 = combine(a2, static_cast<uint64_t>(data[r + 2]));
          a3 = combine(a3, static_cast<uint64_t>(data[r + 3]));
        }
        acc = combine(combine(a0, a1), combine(a2, a3));
        for (; r < n; ++r) {
          acc = combine(acc, static_cast<uint64_t>(data[r]));
        }
        any_valid = true;
      } else {
        for (size_t w = 0; w < word_count; ++w) {
          uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
          if (valid_mask == 0) {
            continue;
          }
          const size_t base = w * 64;
          any_valid = true;
          if (valid_mask == ~uint64_t{0}) {
            uint64_t a0 = identity;
            uint64_t a1 = identity;
            uint64_t a2 = identity;
            uint64_t a3 = identity;
            for (size_t i = 0; i < 64; i += 4) {
              a0 = combine(a0, static_cast<uint64_t>(data[base + i]));
              a1 = combine(a1, static_cast<uint64_t>(data[base + i + 1]));
              a2 = combine(a2, static_cast<uint64_t>(data[base + i + 2]));
              a3 = combine(a3, static_cast<uint64_t>(data[base + i + 3]));
            }
            acc = combine(acc, combine(combine(a0, a1), combine(a2, a3)));
          } else {
            while (valid_mask != 0) {
              const auto bit =
                  static_cast<size_t>(std::countr_zero(valid_mask));
              valid_mask &= valid_mask - 1;
              acc = combine(acc, static_cast<uint64_t>(data[base + bit]));
            }
          }
        }
      }
      if (any_valid) {
        const auto folded = static_cast<int64_t>(acc);
        RETURN_IF_FAIL(state->Add(
            col.IsUnsigned() ? Value(folded).WithUnsigned() : Value(folded)));
      }
      return true;
    }

    default:
      return false;
  }
}

StatusOr<bool> TryBulkAccumulateUngroupedColumn(
    const AggregateExpression* agg,
    relational_detail::AggregateAccumulator* state, const DataChunk& input,
    const Schema& input_schema, std::span<const uint32_t> selected = {}) {
  if (agg == nullptr || state == nullptr) {
    return false;
  }
  if (state->IsDone()) {
    return true;
  }
  if (agg->Distinct() || agg->HasWhereFilter() || agg->NeedsGroupContext() ||
      agg->HasInnerGroupBy() || !agg->InnerOrderBy().empty()) {
    return false;
  }
  const size_t n = input.Size();
  const size_t active_n = selected.empty() ? n : selected.size();
  if (active_n == 0) {
    return true;
  }
  if (agg->GetType() == AggregationType::kCount &&
      (agg->Child() == nullptr ||
       (agg->Child()->Type() == TypeTag::kColumnValue &&
        agg->Child()->AsColumnValue().GetColumnName().name == "*"))) {
    state->count += static_cast<int64_t>(active_n);
    return true;
  }
  const std::optional<int> off =
      ResolveDirectAggChildOffset(agg, input_schema, /*allow_unsigned=*/true);
  if (!off.has_value() || static_cast<size_t>(*off) >= input.ColumnCount()) {
    return false;
  }
  const ColumnVector& col = input.ColumnAt(static_cast<size_t>(*off));
  if (input.HasSelection() || col.Size() != n || col.IsHeterogeneous()) {
    return false;
  }
  if (agg->Child() != nullptr && agg->Child()->Type() == TypeTag::kCastExp &&
      col.Type() != ValueType::kNull && col.Type() != ValueType::kInt64 &&
      col.Type() != ValueType::kDouble) {
    return false;
  }
  return TryBulkAccumulateColumnVector(agg, state, col, n, selected);
}

// Returns the indices of plain DISTINCT aggregates when `aggregates` contains
// one or more plain DISTINCT aggregates sharing the same child expression
// whose DISTINCT semantics the sorted skew fallback can reproduce by feeding
// each distinct value once to DISTINCT-stripped accumulators.
// Every modifier the sorted path cannot replay disqualifies it: WHERE
// filters, HAVING modifiers, inner ORDER BY/LIMIT, secondary/trailing args
// and inner GROUP BY (NeedsGroupContext/HasInnerGroupBy cover them all).
// Only COUNT/SUM/AVG qualify: they are the non-idempotent-insensitive
// aggregates whose distinct set is the only growing state, and a plain
// non-distinct clone over deduplicated input yields the DISTINCT result.
// Any number of non-DISTINCT, non-collection siblings (e.g. MIN/MAX/SUM/COUNT)
// may accompany the shared DISTINCT aggregates: the sorted skew path feeds
// siblings on every row and deduplicates the shared DISTINCT aggregates.
[[nodiscard]] std::vector<size_t> SharedStrippableDistinctAggregates(
    const std::vector<const AggregateExpression*>& aggregates,
    bool has_collection_agg) {
  if (has_collection_agg || aggregates.empty()) {
    return {};
  }
  std::vector<size_t> indices;
  std::string shared_child;
  for (size_t i = 0; i < aggregates.size(); ++i) {
    const AggregateExpression* agg = aggregates[i];
    if (agg == nullptr) {
      return {};
    }
    if (!agg->Distinct()) {
      continue;
    }
    const AggregationType t = agg->GetType();
    if (agg->HasWhereFilter() || agg->NeedsGroupContext() ||
        agg->HasInnerGroupBy() || agg->Child() == nullptr ||
        (t != AggregationType::kCount && t != AggregationType::kSum &&
         t != AggregationType::kAvg)) {
      return {};
    }
    const std::string child_str = agg->Child()->ToString();
    if (indices.empty()) {
      shared_child = child_str;
    } else if (child_str != shared_child) {
      return {};
    }
    indices.push_back(i);
  }
  return indices;
}

// Streams finished aggregate rows lazily from PartitionLeafSet one leaf at a
// time so working memory stays <= B_op throughout Finalize -> NextBatch.
class
    GroupAggLeafSource final  // NOLINT(cppcoreguidelines-special-member-functions):
                              // scope-owned cleanup.
    : public PipelineSource {  // NOLINT(cppcoreguidelines-special-member-functions)

 public:
  GroupAggLeafSource(
      SpillStore* store, PartitionLeafSet leaves, Schema input_schema,
      Schema output_schema, std::vector<Expression> group_keys,
      std::vector<std::optional<slot_t>> group_key_slots,
      std::vector<Expression> aggregate_owners,
      std::vector<const AggregateExpression*> aggregates,
      Expression having_predicate, std::vector<Expression> having_conjuncts,
      std::optional<size_t> output_limit, bool partial_mode,
      bool has_collection_agg, std::optional<slot_t> single_distinct_child_slot,
      std::vector<size_t> shared_distinct_agg_indices,
      std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates,
      size_t budget_bytes, QueryMemoryGrant* grant,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard,
      std::string label, std::shared_ptr<std::atomic<size_t>> output_groups)
      : store_(store),
        leaves_(std::move(leaves)),
        input_schema_(std::move(input_schema)),
        output_schema_(std::move(output_schema)),
        group_keys_(std::move(group_keys)),
        group_key_slots_(std::move(group_key_slots)),
        aggregate_owners_(std::move(aggregate_owners)),
        aggregates_(std::move(aggregates)),
        having_predicate_(std::move(having_predicate)),
        having_conjuncts_(std::move(having_conjuncts)),
        output_limit_(output_limit),
        partial_mode_(partial_mode),
        has_collection_agg_(has_collection_agg),
        single_distinct_child_slot_(single_distinct_child_slot),
        shared_distinct_agg_indices_(std::move(shared_distinct_agg_indices)),
        skew_strip_aggregates_(std::move(skew_strip_aggregates)),
        budget_bytes_(budget_bytes),
        grant_(grant),
        consumer_guard_(std::move(consumer_guard)),
        label_(std::move(label)),
        output_groups_(std::move(output_groups)) {
    shapes_.resize(aggregates_.size());
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] != nullptr) {
        shapes_[a] = relational_detail::AggregateAccumulator::AnalyzeShape(
            aggregates_[a], &input_schema_);
        if (shapes_[a].distinct_mode) {
          has_distinct_state_agg_ = true;
        }
      }
    }
    if (!skew_strip_aggregates_.empty() &&
        skew_strip_aggregates_.size() == shared_distinct_agg_indices_.size()) {
      // The skew table accumulates DISTINCT-stripped clones for every index in
      // shared_distinct_agg_indices_ instead of the originals: the sorter
      // already feeds each distinct value once, so the clones' plain states
      // stay O(1) per group while non-distinct siblings fold normally.
      skew_table_aggregates_ = aggregates_;
      shared_distinct_skip_mask_.assign(aggregates_.size(), 0);
      for (size_t k = 0; k < shared_distinct_agg_indices_.size(); ++k) {
        const size_t idx = shared_distinct_agg_indices_[k];
        if (idx < skew_table_aggregates_.size()) {
          skew_table_aggregates_[idx] = skew_strip_aggregates_[k].get();
          shared_distinct_skip_mask_[idx] = 1;
        }
      }
    }
    if (grant_ != nullptr) {
      const size_t refill =
          budget_bytes_ > 0
              ? std::min<size_t>(
                    QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                    std::max<size_t>(65536, budget_bytes_ / 4))
              : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
      leaf_grant_cache_.emplace(grant_, refill);
    }
  }

  ~GroupAggLeafSource() override { ReleaseResources(); }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    size_t loop_iter = 0;
    while (out->Empty()) {
      if ((loop_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      if (LimitReached()) {
        ReleaseResources();
        return false;
      }
      if (multi_distinct_ready_row_.has_value()) {
        Row row = std::move(*multi_distinct_ready_row_);
        multi_distinct_ready_row_.reset();
        ASSIGN_OR_RETURN(bool, emitted, TryEmitGroupRow(out, std::move(row)));
        if (emitted) {
          return true;
        }
        continue;
      }
      if (active_table_ != nullptr) {
        const size_t remaining_limit = RemainingLimit();
        const size_t cap = std::min(max_rows, remaining_limit);
        const size_t avail = active_table_->size() - active_table_cursor_;
        out->Reserve(std::min(avail, cap));
        size_t emit_iter = 0;
        while (active_table_cursor_ < active_table_->size() &&
               out->Size() < cap && !LimitReached()) {
          if ((emit_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          ASSIGN_OR_RETURN(Row, finished,
                           active_table_->Finish(active_table_cursor_++));
          RETURN_IF_FAIL(TryEmitGroupRow(out, std::move(finished)).GetStatus());
        }
        if (active_table_cursor_ >= active_table_->size() || LimitReached()) {
          active_table_.reset();
          active_table_cursor_ = 0;
          if (leaf_grant_cache_.has_value()) {
            leaf_grant_cache_->ReleaseAll();
          }
        }
        if (!out->Empty()) {
          return true;
        }
        continue;
      }

      if (multi_distinct_grouped_ != nullptr) {
        RETURN_IF_FAIL(PumpMultiDistinctGrouped(ctx, out, max_rows));
        if (!out->Empty()) {
          return true;
        }
        continue;
      }

      if (skew_sorter_ != nullptr) {
        RETURN_IF_FAIL(PumpSkewSorter(ctx, out, max_rows));
        if (!out->Empty()) {
          return true;
        }
        continue;
      }

      if (leaf_idx_ >= leaves_.leaves.size()) {
        ReleaseResources();
        return false;
      }

      const size_t current_leaf = leaf_idx_;
      const PartitionLeaf& leaf = leaves_.leaves[current_leaf];
      const size_t op_budget = EffectiveLeafBudgetBytes();
      if (leaf.skew_fallback ||
          (op_budget > 0 && leaf.estimated_bytes > op_budget)) {
        RETURN_IF_FAIL(StartSkewLeaf(ctx, current_leaf));
        ++leaf_idx_;
        continue;
      }

      EnsureConsumerGuard();
      // Partition fits cleanly in memory: hash-aggregate/merge this single
      // leaf. If concurrent pressure exhausts grant mid-leaf, fall back to
      // external sorted aggregation without dropping the leaf prematurely.
      auto table =
          std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
      bool fallback_to_skew = false;
      auto account_new_group = [&](const Row& key_row) -> Status {
        if (!leaf_grant_cache_.has_value()) {
          return Status::kSuccess;
        }
        const size_t group_cost =
            EstimateRowMemoryBytes(key_row) +
            (aggregates_.size() *
             (sizeof(relational_detail::AggregateAccumulator) + 16)) +
            64;
        if (!leaf_grant_cache_->Reserve(group_cost)) {
          fallback_to_skew = true;
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "OOC group-agg leaf grant exhausted: cannot reserve " +
                  std::to_string(group_cost) +
                  " bytes for a distinct group (pool=query)");
        }
        return Status::kSuccess;
      };
      Status read_st = Status::kSuccess;
      size_t read_iter = 0;
      if (partial_mode_) {
        read_st = RecursivePartitioner::ReadLeafRows(
            store_, leaf, [&](Row&& packed) -> Status {
              if ((read_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              }
              const size_t before = table->size();
              RETURN_IF_FAIL(MergePackedPartialRow(table.get(), packed));
              if (table->size() > before) {
                RETURN_IF_FAIL(
                    account_new_group(table->Key(table->size() - 1)));
              }
              return Status::kSuccess;
            });
      } else {
        read_st = RecursivePartitioner::ReadLeafRows(
            store_, leaf, [&](Row&& raw) -> Status {
              if ((read_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              }
              ASSIGN_OR_RETURN(Row, key, ExtractKeyFromRaw(raw));
              const size_t before = table->size();
              // FindOrCreate(Row) takes by value, so this lvalue is copied
              // into the table's index node. Keep the local `key` for group
              // accounting below; Accumulate uses the original raw row.
              ASSIGN_OR_RETURN(size_t, gid, table->FindOrCreate(key));
              if (table->size() > before) {
                RETURN_IF_FAIL(account_new_group(key));
              }
              return table->Accumulate(gid, raw);
            });
      }
      if (fallback_to_skew) {
        table.reset();
        if (leaf_grant_cache_.has_value()) {
          leaf_grant_cache_->ReleaseAll();
        }
        RETURN_IF_FAIL(StartSkewLeaf(ctx, current_leaf));
        ++leaf_idx_;
        continue;
      }
      RETURN_IF_FAIL(read_st);
      leaves_.DropLeaf(current_leaf);
      ++leaf_idx_;

      if (table->empty()) {
        if (leaf_grant_cache_.has_value()) {
          leaf_grant_cache_->ReleaseAll();
        }
        continue;
      }
      active_table_ = std::move(table);
      active_table_cursor_ = 0;
    }
    return false;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  [[nodiscard]] bool LimitReached() const noexcept {
    return output_limit_.has_value() && emitted_groups_ >= *output_limit_;
  }
  [[nodiscard]] size_t RemainingLimit() const noexcept {
    if (!output_limit_.has_value()) {
      return std::numeric_limits<size_t>::max();
    }
    return *output_limit_ > emitted_groups_ ? *output_limit_ - emitted_groups_
                                            : 0;
  }
  [[nodiscard]] StatusOr<bool> TryEmitGroupRow(DataChunk* out, Row&& row) {
    if (LimitReached()) {
      return false;
    }
    if (having_predicate_) {
      ASSIGN_OR_RETURN(bool, keep,
                       EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                           output_schema_, row));
      if (!keep) {
        return false;
      }
    }
    out->Append(std::move(row));
    ++emitted_groups_;
    if (output_groups_ != nullptr) {
      output_groups_->store(emitted_groups_, std::memory_order_relaxed);
    }
    return true;
  }

  [[nodiscard]] StatusOr<Row> ExtractKeyFromRaw(const Row& raw) const {
    std::vector<Value> vals;
    vals.reserve(group_keys_.size());
    for (size_t i = 0; i < group_keys_.size(); ++i) {
      Value v;
      const std::optional<slot_t> key_slot = group_key_slots_[i];
      if (key_slot.has_value() && *key_slot < raw.Count()) {
        v = raw[*key_slot];
      } else {
        ASSIGN_OR_RETURN(Value, eval_val,
                         EvalRowExpression(group_keys_[i], input_schema_, raw));
        v = std::move(eval_val);
      }
      vals.push_back(CanonicalGroupAggValue(v));
    }
    return Row(std::move(vals));
  }

  Status MergePackedPartialRow(PipelineGroupTable* table,
                               const Row& packed) const {
    const size_t gcnt = group_keys_.size();
    if (packed.Count() < gcnt || packed.Count() - gcnt != aggregates_.size()) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt packed partial aggregate row");
    }
    std::vector<Value> key_vals;
    key_vals.reserve(gcnt);
    for (size_t i = 0; i < gcnt; ++i) {
      key_vals.push_back(CanonicalGroupAggValue(packed[i]));
    }
    ASSIGN_OR_RETURN(size_t, gid,
                     table->FindOrCreate(Row(std::move(key_vals))));
    return MergePackedPartialStates(table, gid, packed);
  }

  Status MergePackedPartialStates(PipelineGroupTable* table, size_t gid,
                                  const Row& packed) const {
    const size_t gcnt = group_keys_.size();
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) {
        continue;
      }
      const Value& blob_val = packed[gcnt + a];
      if (blob_val.type != ValueType::kVarChar) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid packed partial aggregate state");
      }
      std::string_view sv = blob_val.value.varchar_value;
      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                       table->StateFor(gid, a));
      RETURN_IF_FAIL(state->MergeSerializedPartialState(&sv, shapes_[a]));
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool UseSingleCountDistinctSort() const noexcept {
    return !shared_distinct_agg_indices_.empty() &&
           !skew_strip_aggregates_.empty() && !partial_mode_;
  }

  void EnsureConsumerGuard() {
    if (grant_ != nullptr && !consumer_guard_.has_value()) {
      consumer_guard_.emplace(grant_);
    }
  }

  void ReleaseResources() noexcept {
    if (output_groups_ != nullptr &&
        (leaf_idx_ >= leaves_.leaves.size() || LimitReached())) {
      output_groups_->store(emitted_groups_, std::memory_order_relaxed);
    }
    active_table_.reset();
    active_table_cursor_ = 0;
    multi_distinct_ready_row_.reset();
    multi_distinct_grouped_.reset();
    skew_table_.reset();
    skew_sorter_.reset();
    if (leaf_grant_cache_.has_value()) {
      leaf_grant_cache_->ReleaseAll();
    }
    consumer_guard_.reset();
  }

  [[nodiscard]] size_t EffectiveLeafBudgetBytes() const noexcept {
    size_t b = budget_bytes_;
    if (grant_ != nullptr) {
      const size_t grant_op = grant_->OperatorBudgetBytes();
      if (b == 0 || grant_op < b) {
        b = grant_op;
      }
    }
    return b;
  }

  struct MultiDistinctGroupedState {
    struct DistinctStream {
      std::vector<size_t> agg_indices;
      std::unique_ptr<ExternalSorter> sorter;
      Row head_row;
      Row head_key;
      bool has_head{false};
      bool needs_advance{false};
    };
    std::vector<std::shared_ptr<AggregateExpression>> stripped_owners;
    std::vector<const AggregateExpression*> table_aggs;
    std::vector<uint8_t> distinct_skip_mask;
    size_t raw_width{0};

    std::unique_ptr<ExternalSorter> non_distinct_sorter;
    Row non_distinct_head_row;
    Row non_distinct_head_key;
    bool non_distinct_has_head{false};
    bool non_distinct_needs_advance{false};

    std::vector<DistinctStream> distinct_streams;

    // Resumable in-progress group state so a transient error in Advance* or
    // TryEmitGroupRow does not drop the group on retry (#39491).
    bool has_active_group{false};
    Row active_key;
    std::unique_ptr<PipelineGroupTable> active_table;
    bool non_distinct_done{false};
    size_t distinct_stream_idx{0};
    bool distinct_have_prev{false};
    Value distinct_prev_val;
    std::optional<Row> pending_finished_row;
  };

  Status AdvanceMultiDistinctNonDistinct(MultiDistinctGroupedState* st) const {
    if (st->non_distinct_sorter == nullptr) {
      st->non_distinct_has_head = false;
      st->non_distinct_needs_advance = false;
      return Status::kSuccess;
    }
    Row next_row;
    ASSIGN_OR_RETURN(bool, has, st->non_distinct_sorter->NextRow(&next_row));
    if (!has) {
      st->non_distinct_has_head = false;
      st->non_distinct_needs_advance = false;
      st->non_distinct_sorter.reset();
      return Status::kSuccess;
    }
    const size_t gcnt = group_keys_.size();
    if (next_row.Count() != st->raw_width + gcnt) {
      return StatusError(StatusCode::kCorrupt,
                         "multi-distinct grouped skew row width mismatch");
    }
    auto begin =
        next_row.values_.begin() + static_cast<ptrdiff_t>(st->raw_width);
    st->non_distinct_head_key.values_.assign(
        begin, begin + static_cast<ptrdiff_t>(gcnt));
    next_row.values_.resize(st->raw_width);
    st->non_distinct_head_row = std::move(next_row);
    st->non_distinct_has_head = true;
    st->non_distinct_needs_advance = false;
    return Status::kSuccess;
  }

  Status AdvanceMultiDistinctStream(
      MultiDistinctGroupedState::DistinctStream* ds) const {
    if (ds->sorter == nullptr) {
      ds->has_head = false;
      ds->needs_advance = false;
      return Status::kSuccess;
    }
    Row next_row;
    ASSIGN_OR_RETURN(bool, has, ds->sorter->NextRow(&next_row));
    if (!has) {
      ds->has_head = false;
      ds->needs_advance = false;
      ds->sorter.reset();
      return Status::kSuccess;
    }
    const size_t gcnt = group_keys_.size();
    if (next_row.Count() != gcnt + 1) {
      return StatusError(StatusCode::kCorrupt,
                         "multi-distinct grouped distinct row width mismatch");
    }
    ds->head_key.values_.assign(
        next_row.values_.begin(),
        next_row.values_.begin() + static_cast<ptrdiff_t>(gcnt));
    ds->head_row = std::move(next_row);
    ds->has_head = true;
    ds->needs_advance = false;
    return Status::kSuccess;
  }

  Status PumpMultiDistinctGrouped(PipelineContext* ctx, DataChunk* out,
                                  size_t max_rows) {
    MultiDistinctGroupedState* st = multi_distinct_grouped_.get();
    const size_t gcnt = group_keys_.size();
    size_t step_iter = 0;
    while (out->Size() < max_rows && !LimitReached()) {
      if ((step_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      if (!st->has_active_group) {
        const Row* min_key = nullptr;
        if (st->non_distinct_has_head) {
          min_key = &st->non_distinct_head_key;
        }
        for (const auto& ds : st->distinct_streams) {
          if (!ds.has_head) {
            continue;
          }
          if (min_key == nullptr ||
              CompareCanonicalGroupKeys(ds.head_key, *min_key) < 0) {
            min_key = &ds.head_key;
          }
        }
        if (min_key == nullptr) {
          multi_distinct_grouped_.reset();
          break;
        }

        auto table = std::make_unique<PipelineGroupTable>(&input_schema_,
                                                          &st->table_aggs);
        Row cur_key = *min_key;
        ASSIGN_OR_RETURN(size_t, gid, table->FindOrCreate(cur_key));
        (void)gid;
        st->active_key = std::move(cur_key);
        st->active_table = std::move(table);
        st->non_distinct_done = false;
        st->distinct_stream_idx = 0;
        st->distinct_have_prev = false;
        st->distinct_prev_val = Value();
        st->pending_finished_row.reset();
        st->has_active_group = true;
      }

      while (!st->non_distinct_done) {
        if ((step_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
        }
        if (st->non_distinct_needs_advance) {
          RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(st));
        }
        if (!st->non_distinct_has_head ||
            CompareCanonicalGroupKeys(st->non_distinct_head_key,
                                      st->active_key) != 0) {
          st->non_distinct_done = true;
          break;
        }
        RETURN_IF_FAIL(st->active_table->AccumulateExcludingMask(
            0, st->non_distinct_head_row, st->distinct_skip_mask));
        st->non_distinct_needs_advance = true;
        RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(st));
      }

      while (st->distinct_stream_idx < st->distinct_streams.size()) {
        auto& ds = st->distinct_streams[st->distinct_stream_idx];
        while (true) {
          if ((step_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          if (ds.needs_advance) {
            RETURN_IF_FAIL(AdvanceMultiDistinctStream(&ds));
          }
          if (!ds.has_head ||
              CompareCanonicalGroupKeys(ds.head_key, st->active_key) != 0) {
            break;
          }
          const Value dval = ds.head_row[gcnt];
          if (!dval.IsNull()) {
            if (!st->distinct_have_prev ||
                !relational_detail::DistinctValueEqual{}(st->distinct_prev_val,
                                                         dval)) {
              if (budget_bytes_ > 0 &&
                  EstimateValueMemoryBytes(dval) > budget_bytes_) {
                return StatusError(
                    StatusCode::kTooBigData,
                    "Single aggregate group exceeds operator memory budget");
              }
              for (const size_t idx : ds.agg_indices) {
                ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, acc,
                                 st->active_table->StateFor(0, idx));
                RETURN_IF_FAIL(acc->Add(dval));
              }
              st->distinct_prev_val = dval;
              st->distinct_have_prev = true;
            }
          }
          ds.needs_advance = true;
          RETURN_IF_FAIL(AdvanceMultiDistinctStream(&ds));
        }
        ++st->distinct_stream_idx;
        st->distinct_have_prev = false;
        st->distinct_prev_val = Value();
      }

      if (!st->pending_finished_row.has_value()) {
        ASSIGN_OR_RETURN(Row, finished, st->active_table->Finish(0));
        st->pending_finished_row.emplace(std::move(finished));
        st->active_table.reset();
      }
      Row candidate = *st->pending_finished_row;
      RETURN_IF_FAIL(TryEmitGroupRow(out, std::move(candidate)).GetStatus());
      st->pending_finished_row.reset();
      st->has_active_group = false;
    }
    if (LimitReached()) {
      multi_distinct_grouped_.reset();
    }
    return Status::kSuccess;
  }

  // O(1)-memory-per-group fallback for skew leaves that combine multiple
  // DISTINCT aggregates over DIFFERENT child expressions (e.g.
  // COUNT(DISTINCT a.t), SUM(DISTINCT a.v), plus arbitrary non-DISTINCT
  // non-collection siblings). Each distinct child group gets its own
  // ExternalSorter pass over the already-spilled leaf, so resident state stays
  // bounded by budget_bytes_ even when the distinct cardinality exceeds it.
  // For ungrouped (global) leaves, each sorter is built and consumed
  // sequentially; for grouped leaves, sorters are built sequentially sorted by
  // (group_keys_, [distinct_val]) and lock-step merged one group at a time.
  StatusOr<bool> TryStartMultiDistinctSkewLeaf(PipelineContext* ctx,
                                               size_t current_leaf) {
    const PartitionLeaf& leaf = leaves_.leaves[current_leaf];
    if (partial_mode_ || has_collection_agg_ || !has_distinct_state_agg_ ||
        UseSingleCountDistinctSort()) {
      return false;
    }
    struct DistinctChildGroup {
      std::string key;
      Expression child;
      std::optional<slot_t> slot;
      std::vector<size_t> agg_indices;
    };
    std::vector<DistinctChildGroup> distinct_groups;
    std::vector<uint8_t> distinct_skip_mask(aggregates_.size(), 0);
    std::vector<std::shared_ptr<AggregateExpression>> stripped_owners;
    std::vector<const AggregateExpression*> table_aggs = aggregates_;
    size_t non_distinct_count = 0;

    for (size_t i = 0; i < aggregates_.size(); ++i) {
      const AggregateExpression* agg = aggregates_[i];
      if (agg == nullptr) {
        return false;
      }
      if (!agg->Distinct()) {
        ++non_distinct_count;
        continue;
      }
      const AggregationType t = agg->GetType();
      if (agg->HasWhereFilter() || agg->NeedsGroupContext() ||
          agg->HasInnerGroupBy() || agg->Child() == nullptr ||
          (t != AggregationType::kCount && t != AggregationType::kSum &&
           t != AggregationType::kAvg)) {
        return false;
      }
      auto stripped = std::make_shared<AggregateExpression>(
          agg->GetType(), agg->Child(), false);
      stripped->SetNullHandling(agg->GetNullHandling());
      table_aggs[i] = stripped.get();
      stripped_owners.push_back(std::move(stripped));
      distinct_skip_mask[i] = 1;

      const std::string child_key = agg->Child()->ToString();
      auto it = std::ranges::find_if(
          distinct_groups,
          [&](const DistinctChildGroup& g) { return g.key == child_key; });
      if (it == distinct_groups.end()) {
        std::optional<slot_t> child_slot;
        if (agg->Child()->Type() == TypeTag::kColumnValue) {
          const int off = input_schema_.Offset(
              agg->Child()->AsColumnValue().GetColumnName());
          if (off >= 0 &&
              std::cmp_less_equal(off, std::numeric_limits<slot_t>::max())) {
            child_slot = static_cast<slot_t>(off);
          }
        }
        distinct_groups.push_back(DistinctChildGroup{
            .key = child_key,
            .child = agg->Child(),
            .slot = child_slot,
            .agg_indices = {i},
        });
      } else {
        it->agg_indices.push_back(i);
      }
    }
    if (distinct_groups.empty()) {
      return false;
    }

    if (group_keys_.empty()) {
      auto table =
          std::make_unique<PipelineGroupTable>(&input_schema_, &table_aggs);
      bool any_row = false;
      if (non_distinct_count > 0) {
        size_t nd_iter = 0;
        RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
            store_, leaf, [&](Row&& raw) -> Status {
              if ((nd_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              }
              if (!any_row) {
                ASSIGN_OR_RETURN(size_t, gid, table->FindOrCreate(Row{}));
                (void)gid;
                any_row = true;
              }
              return table->AccumulateExcludingMask(0, raw, distinct_skip_mask);
            }));
      }

      for (const DistinctChildGroup& dg : distinct_groups) {
        ExternalSorter::Options opts;
        opts.spill_store = store_;
        opts.memory_budget_bytes = budget_bytes_;
        opts.grant = grant_;
        opts.keys = {
            OocSortKey{.column_index = 0, .ignore_collation_tags = true}};
        opts.register_consumer_guard = false;
        ExternalSorter sorter(std::move(opts));
        size_t dg_read_iter = 0;
        RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
            store_, leaf, [&](Row&& raw) -> Status {
              if ((dg_read_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              }
              if (!any_row) {
                ASSIGN_OR_RETURN(size_t, gid, table->FindOrCreate(Row{}));
                (void)gid;
                any_row = true;
              }
              Value dv;
              if (dg.slot.has_value() && *dg.slot < raw.Count()) {
                dv = raw[*dg.slot];
              } else {
                ASSIGN_OR_RETURN(
                    Value, ev, EvalRowExpression(dg.child, input_schema_, raw));
                dv = std::move(ev);
              }
              if (dv.IsNull()) {
                return Status::kSuccess;
              }
              Row single;
              single.values_.push_back(CanonicalGroupAggValue(dv));
              return sorter.AddRow(std::move(single));
            }));
        RETURN_IF_FAIL(sorter.Finish());
        bool have_prev = false;
        Value prev_val;
        Row sorted_row;
        size_t sort_iter = 0;
        while (true) {
          if ((sort_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          ASSIGN_OR_RETURN(bool, has, sorter.NextRow(&sorted_row));
          if (!has) {
            break;
          }
          if (sorted_row.Count() == 0) {
            return StatusError(StatusCode::kCorrupt,
                               "multi-distinct skew spill row empty");
          }
          const Value& dval = sorted_row[0];
          if (dval.IsNull()) {
            continue;
          }
          if (!have_prev ||
              !relational_detail::DistinctValueEqual{}(prev_val, dval)) {
            prev_val = dval;
            have_prev = true;
            if (budget_bytes_ > 0 &&
                EstimateValueMemoryBytes(prev_val) > budget_bytes_) {
              return StatusError(
                  StatusCode::kTooBigData,
                  "Single aggregate group exceeds operator memory budget");
            }
            for (const size_t idx : dg.agg_indices) {
              ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                               table->StateFor(0, idx));
              RETURN_IF_FAIL(state->Add(dval));
            }
          }
        }
      }

      if (any_row) {
        ASSIGN_OR_RETURN(Row, finished, table->Finish(0));
        multi_distinct_ready_row_ = std::move(finished);
      }
      leaves_.DropLeaf(current_leaf);
      return true;
    }

    // Grouped multi-distinct skew leaf: build one ExternalSorter per distinct
    // child (sorted by group_keys_ + distinct_val) and an optional
    // non-distinct sorter (sorted by group_keys_), sequentially so run builds
    // don't compete for memory, then lock-step merge one group at a time.
    const size_t gcnt = group_keys_.size();
    const size_t max_slot = std::numeric_limits<slot_t>::max();
    if (gcnt > max_slot) {
      return StatusError(StatusCode::kInvalidArgument,
                         "multi-distinct sort key column index out of range");
    }
    const size_t num_sorters =
        distinct_groups.size() + static_cast<size_t>(non_distinct_count > 0);
    const size_t per_sorter_budget =
        budget_bytes_ > 0 ? std::max<size_t>(4096, budget_bytes_ / num_sorters)
                          : 0;

    auto state = std::make_unique<MultiDistinctGroupedState>();
    state->stripped_owners = std::move(stripped_owners);
    state->table_aggs = std::move(table_aggs);
    state->distinct_skip_mask = std::move(distinct_skip_mask);

    if (non_distinct_count > 0) {
      auto build_nd_sorter = [&](size_t raw_width) -> Status {
        if (raw_width > max_slot || gcnt - 1 > max_slot - raw_width) {
          return StatusError(StatusCode::kInvalidArgument,
                             "sort key column index out of range");
        }
        std::vector<OocSortKey> keys;
        keys.reserve(gcnt);
        for (size_t i = 0; i < gcnt; ++i) {
          keys.push_back(
              OocSortKey{.column_index = static_cast<slot_t>(raw_width + i),
                         .ignore_collation_tags = true});
        }
        ExternalSorter::Options opts;
        opts.spill_store = store_;
        opts.memory_budget_bytes = per_sorter_budget;
        opts.grant = grant_;
        opts.keys = std::move(keys);
        opts.register_consumer_guard = false;
        state->non_distinct_sorter =
            std::make_unique<ExternalSorter>(std::move(opts));
        return Status::kSuccess;
      };
      state->raw_width = input_schema_.ColumnCount();
      RETURN_IF_FAIL(build_nd_sorter(state->raw_width));
      bool first_row = true;
      size_t nd_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& raw) -> Status {
            if ((nd_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            if (raw.Count() != state->raw_width) {
              if (!first_row) {
                return StatusError(
                    StatusCode::kCorrupt,
                    "inconsistent raw aggregate spill row width");
              }
              state->raw_width = raw.Count();
              RETURN_IF_FAIL(build_nd_sorter(state->raw_width));
            }
            first_row = false;
            ASSIGN_OR_RETURN(Row, key, ExtractKeyFromRaw(raw));
            raw.values_.reserve(raw.Count() + gcnt);
            for (const Value& kv : key.values_) {
              raw.values_.push_back(kv);
            }
            return state->non_distinct_sorter->AddRow(std::move(raw));
          }));
      RETURN_IF_FAIL(state->non_distinct_sorter->Finish());
    }

    state->distinct_streams.reserve(distinct_groups.size());
    for (size_t d = 0; d < distinct_groups.size(); ++d) {
      const DistinctChildGroup& dg = distinct_groups[d];
      // When there is no non-distinct sorter, keep NULL distinct values in the
      // first distinct stream so groups whose distinct inputs are all NULL are
      // still emitted with COUNT=0 / SUM=NULL / AVG=NULL.
      const bool preserve_null_groups = (non_distinct_count == 0 && d == 0);
      std::vector<OocSortKey> keys;
      keys.reserve(gcnt + 1);
      for (size_t i = 0; i < gcnt + 1; ++i) {
        keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(i),
                                  .ignore_collation_tags = true});
      }
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = per_sorter_budget;
      opts.grant = grant_;
      opts.keys = std::move(keys);
      opts.register_consumer_guard = false;
      auto sorter = std::make_unique<ExternalSorter>(std::move(opts));
      size_t dg_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& raw) -> Status {
            if ((dg_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            Value dv;
            if (dg.slot.has_value() && *dg.slot < raw.Count()) {
              dv = raw[*dg.slot];
            } else {
              ASSIGN_OR_RETURN(Value, ev,
                               EvalRowExpression(dg.child, input_schema_, raw));
              dv = std::move(ev);
            }
            if (dv.IsNull() && !preserve_null_groups) {
              return Status::kSuccess;
            }
            ASSIGN_OR_RETURN(Row, key, ExtractKeyFromRaw(raw));
            key.values_.reserve(gcnt + 1);
            key.values_.push_back(dv.IsNull() ? Value()
                                              : CanonicalGroupAggValue(dv));
            return sorter->AddRow(std::move(key));
          }));
      RETURN_IF_FAIL(sorter->Finish());
      state->distinct_streams.push_back(
          MultiDistinctGroupedState::DistinctStream{
              .agg_indices = dg.agg_indices,
              .sorter = std::move(sorter),
              .head_row = {},
              .head_key = {},
          });
    }

    RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(state.get()));
    for (auto& ds : state->distinct_streams) {
      RETURN_IF_FAIL(AdvanceMultiDistinctStream(&ds));
    }
    leaves_.DropLeaf(current_leaf);
    multi_distinct_grouped_ = std::move(state);
    return true;
  }

  Status StartSkewLeaf(PipelineContext* ctx, size_t current_leaf) {
    const PartitionLeaf& leaf = leaves_.leaves[current_leaf];
    if (leaf_grant_cache_.has_value()) {
      leaf_grant_cache_->ReleaseAll();
    }
    ASSIGN_OR_RETURN(bool, handled_multi_distinct,
                     TryStartMultiDistinctSkewLeaf(ctx, current_leaf));
    if (handled_multi_distinct) {
      return Status::kSuccess;
    }
    // Keep our ActiveConsumerGuard active for the skew sorter: ExternalSorter
    // does not register one of its own (it only consults the grant), and
    // dropping ours would undercount the active consumers.
    // consumer_guard_ stays alive through skew_sorter_ usage.
    // Build into a local sorter and commit to `skew_sorter_` only after both
    // ReadLeafRows and Finish succeed so a mid-build failure leaves no partial
    // sorter behind for a retry to aggregate as a complete leaf (#39347).
    const size_t gcnt = group_keys_.size();
    std::unique_ptr<ExternalSorter> local_sorter;
    size_t local_raw_width = input_schema_.ColumnCount();
    std::vector<OocSortKey> sort_keys;
    if (partial_mode_) {
      if (gcnt != 0 && gcnt - 1 > std::numeric_limits<slot_t>::max()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "partial aggregate key column index out of range");
      }
      sort_keys.reserve(gcnt);
      for (size_t i = 0; i < gcnt; ++i) {
        sort_keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(i),
                                       .ignore_collation_tags = true});
      }
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = budget_bytes_;
      opts.grant = grant_;
      opts.keys = std::move(sort_keys);
      opts.register_consumer_guard = false;
      local_sorter = std::make_unique<ExternalSorter>(std::move(opts));
      size_t skew_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& r) -> Status {
            if ((skew_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            return local_sorter->AddRow(std::move(r));
          }));
    } else {
      // Raw mode: prefix sort keys as trailing columns [raw_cols...,
      // key_0..g-1]
      // (+ optional distinct_val column for the O(1) skewed
      // single-DISTINCT path).
      // The trailing key offset is the ACTUAL row width, not
      // input_schema_.ColumnCount(): a partial projection / unset schema may
      // be narrower than the rows a chunk carries, and schema-derived key
      // indices would then point at raw input columns instead of the appended
      // group-key / distinct_val columns (wrong group boundaries -> WA).
      const bool single_cd = UseSingleCountDistinctSort();
      auto build_sorter = [&](size_t raw_width) -> Status {
        // T4853: the raw suffix indexes land in OocSortKey::column_index
        // (uint16); reject wrap-around instead of silently aliasing a low
        // input column (same rule as the ooc_sort_distinct_sink sites).
        const size_t max_slot = std::numeric_limits<slot_t>::max();
        const size_t key_count = gcnt + static_cast<size_t>(single_cd);
        if (key_count != 0 &&
            (raw_width > max_slot || key_count - 1 > max_slot - raw_width)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "sort key column index out of range");
        }
        std::vector<OocSortKey> keys;
        keys.reserve(key_count);
        for (size_t i = 0; i < gcnt; ++i) {
          keys.push_back(
              OocSortKey{.column_index = static_cast<slot_t>(raw_width + i),
                         .ignore_collation_tags = true});
        }
        if (single_cd) {
          keys.push_back(
              OocSortKey{.column_index = static_cast<slot_t>(raw_width + gcnt),
                         .ignore_collation_tags = true});
        }
        ExternalSorter::Options opts;
        opts.spill_store = store_;
        opts.memory_budget_bytes = budget_bytes_;
        opts.grant = grant_;
        opts.keys = std::move(keys);
        opts.register_consumer_guard = false;
        local_sorter = std::make_unique<ExternalSorter>(std::move(opts));
        return Status::kSuccess;
      };
      RETURN_IF_FAIL(build_sorter(local_raw_width));
      bool first_row = true;
      size_t skew_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& raw) -> Status {
            if ((skew_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            if (raw.Count() != local_raw_width) {
              if (!first_row) {
                return StatusError(
                    StatusCode::kCorrupt,
                    "inconsistent raw aggregate spill row width");
              }
              // First row reveals the real width; rebuild the still-empty
              // sorter so its keys land on the appended columns.
              local_raw_width = raw.Count();
              RETURN_IF_FAIL(build_sorter(local_raw_width));
            }
            first_row = false;
            ASSIGN_OR_RETURN(Row, key, ExtractKeyFromRaw(raw));
            raw.values_.reserve(raw.Count() + gcnt + 1);
            for (const Value& kv : key.values_) {
              raw.values_.push_back(kv);
            }
            if (single_cd) {
              Value dv;
              if (single_distinct_child_slot_.has_value()) {
                const slot_t dslot = *single_distinct_child_slot_;
                dv = dslot < local_raw_width ? raw[dslot] : Value();
              } else {
                ASSIGN_OR_RETURN(
                    Value, ev,
                    EvalRowExpression(
                        aggregates_[shared_distinct_agg_indices_.front()]
                            ->Child(),
                        input_schema_, raw));
                dv = std::move(ev);
              }
              raw.values_.push_back(CanonicalGroupAggValue(dv));
            }
            return local_sorter->AddRow(std::move(raw));
          }));
    }
    RETURN_IF_FAIL(local_sorter->Finish());
    skew_raw_width_ = local_raw_width;
    skew_sorter_ = std::move(local_sorter);
    skew_table_.reset();
    have_active_skew_key_ = false;
    have_prev_distinct_ = false;
    return Status::kSuccess;
  }

  Status PumpSkewSorter(PipelineContext* ctx, DataChunk* out, size_t max_rows) {
    const size_t gcnt = group_keys_.size();
    const bool single_cd = !partial_mode_ && UseSingleCountDistinctSort();
    const size_t key_start = partial_mode_ ? 0 : skew_raw_width_;
    const size_t suffix_count =
        partial_mode_ ? aggregates_.size() : static_cast<size_t>(single_cd);
    Row sorted_row;
    size_t pump_iter = 0;
    while (out->Size() < max_rows && !LimitReached()) {
      if ((pump_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      ASSIGN_OR_RETURN(bool, has, skew_sorter_->NextRow(&sorted_row));
      if (!has) {
        if (skew_table_ != nullptr && !skew_table_->empty()) {
          ASSIGN_OR_RETURN(Row, fin, skew_table_->Finish(0));
          RETURN_IF_FAIL(TryEmitGroupRow(out, std::move(fin)).GetStatus());
        }
        skew_table_.reset();
        have_active_skew_key_ = false;
        skew_sorter_.reset();
        leaves_.DropLeaf(leaf_idx_ - 1);
        break;
      }

      const size_t total_columns = sorted_row.Count();
      if (key_start > total_columns || gcnt > total_columns - key_start ||
          total_columns - key_start - gcnt != suffix_count) {
        return StatusError(StatusCode::kCorrupt,
                           "skew aggregate spill row width mismatch");
      }
      Row cur_key;
      auto begin =
          sorted_row.values_.begin() + static_cast<ptrdiff_t>(key_start);
      cur_key.values_.assign(begin, begin + static_cast<ptrdiff_t>(gcnt));

      if (have_active_skew_key_ &&
          !relational_detail::GroupKeyEqual{}(active_skew_key_, cur_key)) {
        // Flush the finished group before starting the next -> at most one
        // group's state is resident regardless of partition skew. Per-group
        // bytes are O(1) on the stripped-distinct path and budget-guarded
        // (kTooBigData) for collection/distinct-state aggregates below.
        ASSIGN_OR_RETURN(Row, fin, skew_table_->Finish(0));
        RETURN_IF_FAIL(TryEmitGroupRow(out, std::move(fin)).GetStatus());
        skew_table_.reset();
        have_active_skew_key_ = false;
        have_prev_distinct_ = false;
        skew_group_bytes_ = 0;
        if (LimitReached()) {
          skew_sorter_.reset();
          leaves_.DropLeaf(leaf_idx_ - 1);
          break;
        }
      }

      if (!have_active_skew_key_) {
        active_skew_key_ = std::move(cur_key);
        skew_table_ = std::make_unique<PipelineGroupTable>(
            &input_schema_, !skew_strip_aggregates_.empty()
                                ? &skew_table_aggregates_
                                : &aggregates_);
        ASSIGN_OR_RETURN(size_t, gid,
                         skew_table_->FindOrCreate(active_skew_key_));
        (void)gid;
        have_active_skew_key_ = true;
        skew_group_bytes_ = 0;
      }

      if (partial_mode_) {
        RETURN_IF_FAIL(
            MergePackedPartialStates(skew_table_.get(), 0, sorted_row));
      } else if (single_cd) {
        // Sorted by (group_key, distinct_val): fold non-distinct siblings on
        // every row, deduplicate adjacent equal distinct_vals, and feed each
        // once into the DISTINCT-stripped skew-table clone so the accumulator
        // keeps O(1) state per group instead of materializing a distinct set.
        const Value dval = sorted_row[skew_raw_width_ + gcnt];
        sorted_row.values_.resize(skew_raw_width_);
        if (aggregates_.size() > shared_distinct_agg_indices_.size()) {
          RETURN_IF_FAIL(skew_table_->AccumulateExcludingMask(
              0, sorted_row, shared_distinct_skip_mask_));
        }
        if (!dval.IsNull()) {
          if (!have_prev_distinct_ || !relational_detail::DistinctValueEqual{}(
                                          prev_distinct_val_, dval)) {
            prev_distinct_val_ = dval;
            have_prev_distinct_ = true;
            // Only one distinct value is resident here, but it can still be a
            // huge VARCHAR. Charge that value (replacing the previous one's
            // charge) so a single oversized value trips the budget guard.
            skew_group_bytes_ = EstimateValueMemoryBytes(prev_distinct_val_);
            if (budget_bytes_ > 0 && skew_group_bytes_ > budget_bytes_) {
              return StatusError(
                  StatusCode::kTooBigData,
                  "Single aggregate group exceeds operator memory budget");
            }
            for (const size_t idx : shared_distinct_agg_indices_) {
              ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                               skew_table_->StateFor(0, idx));
              RETURN_IF_FAIL(state->Add(dval));
            }
          }
        }
      } else {
        sorted_row.values_.resize(skew_raw_width_);
        RETURN_IF_FAIL(skew_table_->Accumulate(0, sorted_row));
        size_t accounted_bytes = 0;
        if (has_collection_agg_) {
          // Collection aggregates (ARRAY_AGG/STRING_AGG) buffer every input
          // row, so the raw-row byte estimate is the retained-state size.
          skew_group_bytes_ = SaturatingAddBytes(
              skew_group_bytes_, EstimateRowMemoryBytes(sorted_row));
          accounted_bytes =
              SaturatingAddBytes(accounted_bytes, skew_group_bytes_);
        }
        if (has_distinct_state_agg_) {
          // DISTINCT accumulators retain one set entry per distinct value,
          // not per row: charging raw row bytes would reject
          // duplicate-heavy inputs whose real footprint is tiny. Charge the
          // live sets' real retained bytes (VARCHAR payloads included) via
          // DistinctRetainedBytes, saturating on add so an extreme cardinality
          // cannot wrap past the budget check (a stripped single DISTINCT
          // aggregate never reaches this branch -- its clone is not
          // distinct_mode).
          size_t distinct_bytes = 0;
          for (size_t a = 0; a < aggregates_.size(); ++a) {
            if (aggregates_[a] == nullptr || !shapes_[a].distinct_mode) {
              continue;
            }
            ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, st,
                             skew_table_->StateFor(0, a));
            distinct_bytes =
                SaturatingAddBytes(distinct_bytes, st->DistinctRetainedBytes());
          }
          accounted_bytes = SaturatingAddBytes(accounted_bytes, distinct_bytes);
        }
        if ((has_collection_agg_ || has_distinct_state_agg_) &&
            budget_bytes_ > 0 && accounted_bytes > budget_bytes_) {
          return StatusError(
              StatusCode::kTooBigData,
              "Single aggregate group exceeds operator memory budget");
        }
      }
    }
    return Status::kSuccess;
  }

  SpillStore* store_{nullptr};
  PartitionLeafSet leaves_;
  Schema input_schema_;
  Schema output_schema_;
  std::vector<Expression> group_keys_;
  std::vector<std::optional<slot_t>> group_key_slots_;
  std::vector<Expression> aggregate_owners_;
  std::vector<const AggregateExpression*> aggregates_;
  Expression having_predicate_;
  std::vector<Expression> having_conjuncts_;
  std::optional<size_t> output_limit_;
  size_t emitted_groups_{0};
  // AnalyzeShape scans strings; compute once per aggregate rather than on
  // every spilled partial-state merge below.
  std::vector<relational_detail::AggregateAccumulator::Shape> shapes_;
  bool partial_mode_{false};
  bool has_collection_agg_{false};
  std::optional<slot_t> single_distinct_child_slot_;
  std::vector<size_t> shared_distinct_agg_indices_;
  std::vector<uint8_t> shared_distinct_skip_mask_;
  // Owned DISTINCT-stripped clones used by the skew table when all DISTINCT
  // aggregates share one plain child expression (see
  // SharedStrippableDistinctAggregates). Non-empty implies the skew path is
  // the sorted distinct path, so its per-group state stays O(1).
  std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates_;
  std::vector<const AggregateExpression*> skew_table_aggregates_;
  bool has_distinct_state_agg_{false};
  size_t budget_bytes_{0};
  QueryMemoryGrant* grant_{nullptr};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> leaf_grant_cache_;
  std::string label_;

  size_t leaf_idx_{0};
  std::unique_ptr<PipelineGroupTable> active_table_;
  size_t active_table_cursor_{0};
  std::optional<Row> multi_distinct_ready_row_;
  std::unique_ptr<MultiDistinctGroupedState> multi_distinct_grouped_;

  std::unique_ptr<ExternalSorter> skew_sorter_;
  std::unique_ptr<PipelineGroupTable> skew_table_;
  Row active_skew_key_;
  bool have_active_skew_key_{false};
  size_t skew_group_bytes_{0};
  size_t skew_raw_width_{0};
  Value prev_distinct_val_;
  bool have_prev_distinct_{false};
  std::shared_ptr<std::atomic<size_t>> output_groups_;
};

}  // namespace

StatusOr<size_t> PipelineGroupTable::StateIndex(size_t group,
                                                size_t index) const {
  const size_t count = AggregateCount();
  if (group >= keys_.size() || index >= count || index >= aggregates_->size() ||
      group > (std::numeric_limits<size_t>::max() - index) / count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate state index out of range");
  }
  if ((*aggregates_)[index] == nullptr) {
    return StatusError(StatusCode::kInvalidArgument, "empty aggregate slot");
  }
  const size_t flat = (group * count) + index;
  const size_t block = flat / kStateBlockElements;
  if (block >= states_.size() ||
      flat % kStateBlockElements >= states_[block]->size()) {
    return StatusError(StatusCode::kCorrupt,
                       "aggregate state block is incomplete");
  }
  return flat;
}

StatusOr<relational_detail::AggregateAccumulator*> PipelineGroupTable::StateFor(
    size_t group, size_t index) {
  ASSIGN_OR_RETURN(size_t, flat, StateIndex(group, index));
  return &(*states_[flat / kStateBlockElements])[flat % kStateBlockElements];
}

StatusOr<const relational_detail::AggregateAccumulator*>
PipelineGroupTable::StateFor(size_t group, size_t index) const {
  ASSIGN_OR_RETURN(size_t, flat, StateIndex(group, index));
  return &(*states_[flat / kStateBlockElements])[flat % kStateBlockElements];
}

Status PipelineGroupTable::CheckAggregateList() {
  const size_t count = aggregates_->size();
  if (keys_.empty()) {
    aggregate_count_ = count;
    return Status::kSuccess;
  }
  if (aggregate_count_ != count) {
    return StatusError(StatusCode::kRuntimeError,
                       "aggregate list resized after the group table started");
  }
  return Status::kSuccess;
}

void PipelineGroupTable::AppendGroupStates() {
  for (size_t i = 0; i < AggregateCount(); ++i) {
    const AggregateExpression* aggregate = (*aggregates_)[i];
    EmplaceState(aggregate, input_schema_);
  }
}

StatusOr<size_t> PipelineGroupTable::FindOrCreate(
    const std::vector<Value>& canonical_key) {
  RETURN_IF_FAIL(CheckAggregateList());
  const auto found = index_.find(canonical_key);
  if (found != index_.end()) {
    return found->second;
  }
  const size_t group = keys_.size();
  const auto node = index_.emplace(Row(canonical_key), group).first;
  keys_.push_back(&node->first);
  AppendGroupStates();
  return group;
}

StatusOr<size_t> PipelineGroupTable::FindOrCreate(Row key) {
  RETURN_IF_FAIL(CheckAggregateList());
  auto [iterator, inserted] = index_.emplace(std::move(key), keys_.size());
  if (inserted) {
    keys_.push_back(&iterator->first);
    AppendGroupStates();
  }
  return iterator->second;
}

Status PipelineGroupTable::Accumulate(size_t group, const Row& row) {
  return AccumulateExcluding(group, row, std::numeric_limits<size_t>::max());
}

Status PipelineGroupTable::AccumulateExcluding(size_t group, const Row& row,
                                               size_t skip_index) {
  std::vector<uint8_t> mask;
  if (skip_index < AggregateCount()) {
    mask.assign(AggregateCount(), 0);
    mask[skip_index] = 1;
  }
  return AccumulateExcludingMask(group, row, mask);
}

Status PipelineGroupTable::AccumulateExcludingMask(
    size_t group, const Row& row, const std::vector<uint8_t>& skip_mask) {
  RETURN_IF_FAIL(CheckAggregateList());
  if (group >= keys_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate group index out of range");
  }
  for (size_t i = 0; i < AggregateCount(); ++i) {
    if (i < skip_mask.size() && skip_mask[i] != 0) {
      continue;
    }
    const AggregateExpression* aggregate = (*aggregates_)[i];
    if (aggregate == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                     StateFor(group, i));
    if (state->IsDone()) {
      continue;
    }
    if (aggregate->WhereFilter()) {
      ASSIGN_OR_RETURN(
          Value, keep,
          (aggregate->WhereFilter()->TryEvaluate(row, *input_schema_)));
      if (!relational_detail::Truthy(keep)) {
        continue;
      }
    }
    relational_detail::AggregateInput input;
    if (IsCountStarGroupAgg(*aggregate)) {
      input.value = Value(1);
    } else if (aggregate->Child()) {
      ASSIGN_OR_RETURN(Value, value,
                       (aggregate->Child()->TryEvaluate(row, *input_schema_)));
      input.value = std::move(value);
    }
    if (aggregate->Having() != AggregateHavingModifier::kNone &&
        aggregate->HavingCondition()) {
      ASSIGN_OR_RETURN(
          Value, condition,
          (aggregate->HavingCondition()->TryEvaluate(row, *input_schema_)));
      input.condition = std::move(condition);
    }
    for (const auto& term : aggregate->InnerOrderBy()) {
      ASSIGN_OR_RETURN(Value, key,
                       (term.expression->TryEvaluate(row, *input_schema_)));
      input.order_keys.push_back(std::move(key));
    }
    if (aggregate->SecondaryArg()) {
      ASSIGN_OR_RETURN(
          Value, auxiliary,
          (aggregate->SecondaryArg()->TryEvaluate(row, *input_schema_)));
      input.auxiliary = std::move(auxiliary);
    }
    for (const Expression& extra : aggregate->TrailingArgs()) {
      if (!extra) {
        continue;
      }
      ASSIGN_OR_RETURN(Value, trailing,
                       (extra->TryEvaluate(row, *input_schema_)));
      input.trailing_values.push_back(std::move(trailing));
    }
    RETURN_IF_FAIL(state->Add(std::move(input)));
  }
  return Status::kSuccess;
}

StatusOr<Row> PipelineGroupTable::Finish(size_t group) {
  RETURN_IF_FAIL(CheckAggregateList());
  if (group >= keys_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate group index out of range");
  }
  const Row& key = Key(group);
  std::vector<Value> values;
  values.reserve(key.values_.size() + AggregateCount());
  for (const Value& value : key.values_) {
    values.push_back(value);
  }
  for (size_t i = 0; i < AggregateCount(); ++i) {
    if ((*aggregates_)[i] == nullptr) {
      values.emplace_back();
      continue;
    }
    ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                     StateFor(group, i));
    ASSIGN_OR_RETURN(Value, finished, state->TryFinish());
    values.push_back(std::move(finished));
  }
  return Row(std::move(values));
}

Status PipelineGroupTable::Merge(const PipelineGroupTable& other) {
  RETURN_IF_FAIL(CheckAggregateList());
  if (AggregateCount() != other.AggregateCount() ||
      other.AggregateCount() != other.aggregates_->size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate shapes differ during merge");
  }
  for (size_t group = 0; group < other.keys_.size(); ++group) {
    const Row& other_key = other.Key(group);
    auto [iterator, inserted] = index_.emplace(other_key, keys_.size());
    if (inserted) {
      keys_.push_back(&iterator->first);
      AppendGroupStates();
    }
    const size_t target = iterator->second;
    for (size_t i = 0; i < AggregateCount(); ++i) {
      if ((*aggregates_)[i] == nullptr) {
        continue;
      }
      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, target_state,
                       StateFor(target, i));
      ASSIGN_OR_RETURN(const relational_detail::AggregateAccumulator*,
                       source_state, other.StateFor(group, i));
      RETURN_IF_FAIL(target_state->Merge(*source_state));
    }
  }
  return Status::kSuccess;
}

void PipelineGroupTable::Clear() {
  index_.clear();
  keys_.clear();
  if (states_.size() > 1) {
    states_.resize(1);
  }
  if (!states_.empty()) {
    states_[0]->clear();
  }
}

struct OocGroupAggSink::CompactState {
  static constexpr uint32_t kEmptyBucket = std::numeric_limits<uint32_t>::max();
  static constexpr uint64_t kMaxDenseSpan = 4096;
  static constexpr size_t kDenseTableBytes = kMaxDenseSpan * sizeof(uint32_t);
  static constexpr uint8_t kKindMask = 0x07U;
  static constexpr uint8_t kKindEmpty = 0U;
  static constexpr uint8_t kKindInt64 = 1U;
  static constexpr uint8_t kKindDate = 2U;
  static constexpr uint8_t kKindDouble = 3U;
  static constexpr uint8_t kKindNan = 4U;
  static constexpr uint8_t kFlagInfSeen = 0x08U;

  struct CompactAggSlot {
    int64_t count{0};
    union {
      int64_t i64{0};
      double f64;
    };
  };
  static_assert(sizeof(CompactAggSlot) == 16);

  CompactState(size_t ng_in, size_t na_in)
      : ng(ng_in),
        na(na_in),
        key_types(ng_in, ValueType::kNull),
        agg_expected_types(na_in, ValueType::kNull) {}

  [[nodiscard]] bool Empty() const noexcept { return num_groups == 0; }
  [[nodiscard]] size_t Size() const noexcept { return num_groups; }
  [[nodiscard]] size_t GroupCostBytes() const noexcept {
    return (ng * sizeof(int64_t)) + 1 + (na * (sizeof(CompactAggSlot) + 1)) + 4;
  }

  void Reset() noexcept {
    num_groups = 0;
    dense_active = false;
    dense_base = 0;
    dense_null_gid = kEmptyBucket;
    std::vector<uint32_t>().swap(dense_gids);
    std::vector<int64_t>().swap(keys);
    std::vector<uint8_t>().swap(key_nulls);
    std::vector<CompactAggSlot>().swap(slots);
    std::vector<uint8_t>().swap(slot_meta);
    std::vector<uint32_t>().swap(buckets);
    std::fill(key_types.begin(), key_types.end(), ValueType::kNull);
    std::fill(agg_expected_types.begin(), agg_expected_types.end(),
              ValueType::kNull);
  }

  bool TryActivateDense(int64_t first_valid_key) {
    if (ng != 1 || num_groups != 0 || dense_active || !buckets.empty()) {
      return false;
    }
    if (first_valid_key >= 0 &&
        static_cast<uint64_t>(first_valid_key) < kMaxDenseSpan) {
      dense_base = 0;
    } else {
      constexpr int64_t kQuarter = static_cast<int64_t>(kMaxDenseSpan / 4);
      if (first_valid_key >= std::numeric_limits<int64_t>::min() + kQuarter) {
        dense_base = first_valid_key - kQuarter;
      } else {
        dense_base = first_valid_key;
      }
    }
    dense_gids.assign(kMaxDenseSpan, kEmptyBucket);
    dense_null_gid = kEmptyBucket;
    dense_active = true;
    return true;
  }

  [[nodiscard]] uint32_t DenseFind(int64_t key, uint8_t null_mask,
                                   bool* in_domain) const noexcept {
    if (null_mask != 0U) {
      *in_domain = true;
      return dense_null_gid;
    }
    if (key >= dense_base) {
      const uint64_t off =
          static_cast<uint64_t>(key) - static_cast<uint64_t>(dense_base);
      if (off < kMaxDenseSpan) {
        *in_domain = true;
        return dense_gids[static_cast<size_t>(off)];
      }
    }
    *in_domain = false;
    return kEmptyBucket;
  }

  uint32_t DenseInsertInDomain(int64_t key, uint8_t null_mask) {
    const auto gid = static_cast<uint32_t>(num_groups++);
    keys.push_back(key);
    key_nulls.push_back(null_mask);
    slots.resize(num_groups * na);
    slot_meta.resize(num_groups * na, kKindEmpty);
    if (null_mask != 0U) {
      dense_null_gid = gid;
    } else {
      const size_t off = static_cast<size_t>(static_cast<uint64_t>(key) -
                                             static_cast<uint64_t>(dense_base));
      dense_gids[off] = gid;
    }
    return gid;
  }

  size_t DemoteDenseToHash(size_t extra_reserve = 0) {
    if (!dense_active) {
      return 0;
    }
    const size_t freed = dense_gids.size() * sizeof(uint32_t);
    dense_active = false;
    dense_base = 0;
    dense_null_gid = kEmptyBucket;
    std::vector<uint32_t>().swap(dense_gids);
    ReserveGroups(num_groups + extra_reserve);
    return freed;
  }

  [[nodiscard]] static size_t HashCapacityForGroups(size_t expected) noexcept {
    size_t cap = 16;
    const size_t target = (expected * 10) / 7 + 8;
    while (cap < target) {
      cap <<= 1;
    }
    return cap;
  }

  [[nodiscard]] static uint64_t MixKey(const int64_t* kvals, uint8_t null_mask,
                                       size_t ng) noexcept {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ null_mask;
    for (size_t i = 0; i < ng; ++i) {
      h = HashCombine64(h,
                        SplitMix64Finalizer(static_cast<uint64_t>(kvals[i])));
    }
    return SplitMix64Finalizer(h);
  }

  [[nodiscard]] uint64_t HashGroupKeyForPartition(size_t g) const noexcept {
    return SplitMix64Finalizer(MixKey(&keys[g * ng], key_nulls[g], ng));
  }

  void ReserveGroups(size_t expected) {
    if (expected > num_groups) {
      keys.reserve(expected * ng);
      key_nulls.reserve(expected);
      slots.reserve(expected * na);
      slot_meta.reserve(expected * na);
    }
    if (dense_active) {
      return;
    }
    const size_t cap = HashCapacityForGroups(expected);
    if (cap > buckets.size()) {
      Rehash(cap);
    }
  }

  void Rehash(size_t new_cap) {
    std::vector<uint32_t> next(new_cap, kEmptyBucket);
    const size_t mask = new_cap - 1;
    for (uint32_t gid = 0; gid < static_cast<uint32_t>(num_groups); ++gid) {
      size_t idx =
          static_cast<size_t>(MixKey(&keys[gid * ng], key_nulls[gid], ng)) &
          mask;
      while (next[idx] != kEmptyBucket) {
        idx = (idx + 1) & mask;
      }
      next[idx] = gid;
    }
    buckets.swap(next);
  }

  [[nodiscard]] uint32_t FindWithHash(const int64_t* kvals, uint8_t null_mask,
                                      uint64_t hash) const noexcept {
    if (buckets.empty()) {
      return kEmptyBucket;
    }
    const size_t mask = buckets.size() - 1;
    size_t idx = static_cast<size_t>(hash) & mask;
    while (buckets[idx] != kEmptyBucket) {
      const uint32_t gid = buckets[idx];
      if (KeysMatch(gid, kvals, null_mask)) {
        return gid;
      }
      idx = (idx + 1) & mask;
    }
    return kEmptyBucket;
  }

  [[nodiscard]] uint32_t Find(const int64_t* kvals,
                              uint8_t null_mask) const noexcept {
    if (dense_active && ng == 1) {
      bool unused_in_domain = false;
      return DenseFind(kvals[0], null_mask, &unused_in_domain);
    }
    return FindWithHash(kvals, null_mask, MixKey(kvals, null_mask, ng));
  }

  [[nodiscard]] size_t NextRehashDeltaBytes() const noexcept {
    if (dense_active) {
      return 0;
    }
    if ((num_groups + 1) * 10 < buckets.size() * 7) {
      return 0;
    }
    const size_t next_cap = buckets.empty() ? 16 : buckets.size() * 2;
    return (next_cap - buckets.size()) * sizeof(uint32_t);
  }

  [[nodiscard]] bool KeysMatch(uint32_t gid, const int64_t* kvals,
                               uint8_t null_mask) const noexcept {
    if (key_nulls[gid] != null_mask) {
      return false;
    }
    const int64_t* stored = &keys[gid * ng];
    if (ng == 1) {
      return stored[0] == kvals[0];
    }
    for (size_t i = 0; i < ng; ++i) {
      if (stored[i] != kvals[i]) {
        return false;
      }
    }
    return true;
  }

  uint32_t FindOrInsertWithHash(const int64_t* kvals, uint8_t null_mask,
                                uint64_t hash, bool* inserted) {
    if ((num_groups + 1) * 10 >= buckets.size() * 7) {
      Rehash(buckets.empty() ? 16 : buckets.size() * 2);
    }
    const size_t mask = buckets.size() - 1;
    size_t idx = static_cast<size_t>(hash) & mask;
    while (buckets[idx] != kEmptyBucket) {
      const uint32_t gid = buckets[idx];
      if (KeysMatch(gid, kvals, null_mask)) {
        *inserted = false;
        return gid;
      }
      idx = (idx + 1) & mask;
    }
    const auto gid = static_cast<uint32_t>(num_groups++);
    for (size_t i = 0; i < ng; ++i) {
      keys.push_back(kvals[i]);
    }
    key_nulls.push_back(null_mask);
    slots.resize(num_groups * na);
    slot_meta.resize(num_groups * na, kKindEmpty);
    buckets[idx] = gid;
    *inserted = true;
    return gid;
  }

  uint32_t FindOrInsert(const int64_t* kvals, uint8_t null_mask,
                        bool* inserted) {
    if (dense_active && ng == 1) {
      bool in_domain = false;
      const uint32_t existing = DenseFind(kvals[0], null_mask, &in_domain);
      if (existing != kEmptyBucket) {
        *inserted = false;
        return existing;
      }
      if (in_domain) {
        *inserted = true;
        return DenseInsertInDomain(kvals[0], null_mask);
      }
      DemoteDenseToHash(/*extra_reserve=*/1);
    }
    return FindOrInsertWithHash(kvals, null_mask, MixKey(kvals, null_mask, ng),
                                inserted);
  }

  [[nodiscard]] Value KeyValueAt(size_t g, size_t k) const {
    if ((key_nulls[g] & (1U << k)) != 0U) {
      return Value();
    }
    const int64_t raw = keys[g * ng + k];
    return key_types[k] == ValueType::kDate ? Value::DateFromDays(raw)
                                            : Value(raw);
  }

  static StatusOr<Value> FinishSlotValue(const AggregateExpression* agg,
                                         const CompactAggSlot& slot,
                                         uint8_t meta) {
    if (agg == nullptr) {
      return Value();
    }
    const uint8_t kind = meta & kKindMask;
    switch (agg->GetType()) {
      case AggregationType::kCount:
        return Value(slot.count);
      case AggregationType::kAvg:
        if (slot.count == 0) {
          return Value();
        }
        return Value(slot.f64 / static_cast<double>(slot.count));
      case AggregationType::kSum:
        if (slot.count == 0 || kind == kKindEmpty) {
          return Value();
        }
        if (kind == kKindInt64) {
          return Value(slot.i64);
        }
        if ((meta & kFlagInfSeen) == 0U && std::isinf(slot.f64)) {
          return StatusError(StatusCode::kIsInfinity,
                             "SUM overflow: result is infinite");
        }
        return Value(slot.f64);
      case AggregationType::kMin:
      case AggregationType::kMax:
        if (kind == kKindNan) {
          return Value(std::numeric_limits<double>::quiet_NaN());
        }
        if (slot.count == 0 || kind == kKindEmpty) {
          return Value();
        }
        if (kind == kKindDate) {
          return Value::DateFromDays(slot.i64);
        }
        if (kind == kKindInt64) {
          return Value(slot.i64);
        }
        return Value(slot.f64);
      default:
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported compact aggregate finish");
    }
  }

  static Status MergeSlot(const AggregateExpression* agg, CompactAggSlot* dst,
                          uint8_t* dst_meta, const CompactAggSlot& src,
                          uint8_t src_meta) {
    if (agg == nullptr) {
      return Status::kSuccess;
    }
    const AggregationType t = agg->GetType();
    if (t == AggregationType::kCount) {
      dst->count += src.count;
      return Status::kSuccess;
    }
    const uint8_t sk = src_meta & kKindMask;
    if (sk == kKindEmpty && src.count == 0) {
      return Status::kSuccess;
    }
    const uint8_t dk = *dst_meta & kKindMask;
    if (dk == kKindEmpty && dst->count == 0) {
      *dst = src;
      *dst_meta = src_meta;
      return Status::kSuccess;
    }
    switch (t) {
      case AggregationType::kAvg:
        dst->f64 += src.f64;
        dst->count += src.count;
        *dst_meta = kKindDouble;
        return Status::kSuccess;
      case AggregationType::kSum:
        if (dk == kKindInt64 && sk == kKindInt64) {
          int64_t next = 0;
          if (__builtin_add_overflow(dst->i64, src.i64, &next)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in SUM");
          }
          dst->i64 = next;
          dst->count += src.count;
          return Status::kSuccess;
        }
        {
          const double dval =
              (dk == kKindInt64) ? static_cast<double>(dst->i64) : dst->f64;
          const double sval =
              (sk == kKindInt64) ? static_cast<double>(src.i64) : src.f64;
          dst->f64 = dval + sval;
          dst->count += src.count;
          *dst_meta = kKindDouble | ((*dst_meta | src_meta) & kFlagInfSeen);
        }
        return Status::kSuccess;
      case AggregationType::kMin:
      case AggregationType::kMax: {
        const bool is_min = (t == AggregationType::kMin);
        if (dk == kKindNan || sk == kKindNan) {
          *dst_meta = kKindNan;
          dst->count += src.count;
          return Status::kSuccess;
        }
        if ((dk == kKindInt64 || dk == kKindDate) && dk == sk) {
          if (is_min ? (src.i64 < dst->i64) : (src.i64 > dst->i64)) {
            dst->i64 = src.i64;
          }
          dst->count += src.count;
          return Status::kSuccess;
        }
        const double dval =
            (dk == kKindDouble) ? dst->f64 : static_cast<double>(dst->i64);
        const double sval =
            (sk == kKindDouble) ? src.f64 : static_cast<double>(src.i64);
        dst->f64 = is_min ? std::min(dval, sval) : std::max(dval, sval);
        dst->count += src.count;
        *dst_meta = kKindDouble;
        return Status::kSuccess;
      }
      default:
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported compact aggregate merge");
    }
  }

  Status MergeFromGroupWithHash(
      const CompactState& other, size_t src_gid, uint64_t hash,
      const std::vector<const AggregateExpression*>& aggs,
      bool* inserted_out = nullptr) {
    for (size_t k = 0; k < ng; ++k) {
      if (key_types[k] == ValueType::kNull) {
        key_types[k] = other.key_types[k];
      }
    }
    bool inserted = false;
    const uint32_t dst_gid = FindOrInsertWithHash(
        &other.keys[src_gid * ng], other.key_nulls[src_gid], hash, &inserted);
    if (inserted_out != nullptr) {
      *inserted_out = inserted;
    }
    for (size_t a = 0; a < na; ++a) {
      RETURN_IF_FAIL(MergeSlot(
          aggs[a], &slots[dst_gid * na + a], &slot_meta[dst_gid * na + a],
          other.slots[src_gid * na + a], other.slot_meta[src_gid * na + a]));
    }
    return Status::kSuccess;
  }

  Status MergeFromGroup(const CompactState& other, size_t src_gid,
                        const std::vector<const AggregateExpression*>& aggs,
                        bool* inserted_out = nullptr) {
    for (size_t k = 0; k < ng; ++k) {
      if (key_types[k] == ValueType::kNull) {
        key_types[k] = other.key_types[k];
      }
    }
    bool inserted = false;
    const uint32_t dst_gid = FindOrInsert(&other.keys[src_gid * ng],
                                          other.key_nulls[src_gid], &inserted);
    if (inserted_out != nullptr) {
      *inserted_out = inserted;
    }
    for (size_t a = 0; a < na; ++a) {
      RETURN_IF_FAIL(MergeSlot(
          aggs[a], &slots[dst_gid * na + a], &slot_meta[dst_gid * na + a],
          other.slots[src_gid * na + a], other.slot_meta[src_gid * na + a]));
    }
    return Status::kSuccess;
  }

  static Status SerializeSlotPartial(const AggregateExpression* agg,
                                     const CompactAggSlot& slot, uint8_t meta,
                                     std::string* dst) {
    if (agg == nullptr) {
      return Status::kSuccess;
    }
    auto append_pod = [dst](const auto& pod) {
      dst->append(reinterpret_cast<const char*>(&pod), sizeof(pod));
    };
    const uint8_t kind = meta & kKindMask;
    switch (agg->GetType()) {
      case AggregationType::kCount:
        append_pod(slot.count);
        return Status::kSuccess;
      case AggregationType::kSum: {
        append_pod(slot.count);
        const int64_t int_total = (kind == kKindInt64) ? slot.i64 : 0;
        const uint64_t uint_total = 0;
        const double total = (kind == kKindDouble) ? slot.f64 : 0.0;
        const auto flags =
            static_cast<uint8_t>(((kind == kKindDouble) ? 2U : 0U) |
                                 (((meta & kFlagInfSeen) != 0U) ? 4U : 0U));
        append_pod(int_total);
        append_pod(uint_total);
        append_pod(total);
        append_pod(flags);
        return Status::kSuccess;
      }
      case AggregationType::kAvg:
        append_pod(slot.count);
        append_pod(slot.count > 0 ? slot.f64 : 0.0);
        append_pod(uint8_t{0});
        return Status::kSuccess;
      case AggregationType::kMin:
      case AggregationType::kMax: {
        append_pod(slot.count);
        append_pod(static_cast<uint8_t>(kind == kKindNan ? 1U : 0U));
        ASSIGN_OR_RETURN(Value, extreme, FinishSlotValue(agg, slot, meta));
        return EncodeSpillValue(extreme, dst);
      }
      default:
        return StatusError(StatusCode::kInvalidArgument,
                           "unsupported compact partial serialization");
    }
  }

  Status FinishToRows(PipelineContext* ctx,
                      const std::vector<const AggregateExpression*>& aggs,
                      const Expression& having_predicate,
                      const std::vector<Expression>& having_conjuncts,
                      const Schema& output_schema,
                      std::optional<size_t> output_limit,
                      std::vector<Row>* out_rows) const {
    const size_t reserve_groups = output_limit.has_value()
                                      ? std::min(num_groups, *output_limit)
                                      : num_groups;
    if (out_rows->empty()) {
      out_rows->reserve(reserve_groups);
    } else {
      ReserveGeometric(*out_rows, reserve_groups);
    }
    for (size_t g = 0; g < num_groups; ++g) {
      if ((g & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      if (output_limit.has_value() && out_rows->size() >= *output_limit) {
        break;
      }
      std::vector<Value> vals;
      vals.reserve(ng + na);
      for (size_t k = 0; k < ng; ++k) {
        vals.push_back(KeyValueAt(g, k));
      }
      for (size_t a = 0; a < na; ++a) {
        ASSIGN_OR_RETURN(
            Value, v,
            FinishSlotValue(aggs[a], slots[g * na + a], slot_meta[g * na + a]));
        vals.push_back(std::move(v));
      }
      Row finished(std::move(vals));
      if (having_predicate) {
        ASSIGN_OR_RETURN(bool, keep,
                         EvaluateHavingOnRow(having_predicate, having_conjuncts,
                                             output_schema, finished));
        if (!keep) {
          continue;
        }
      }
      out_rows->push_back(std::move(finished));
    }
    return Status::kSuccess;
  }

  Status EmitChunkForGids(PipelineContext* ctx,
                          const std::vector<const AggregateExpression*>& aggs,
                          const Schema& output_schema,
                          std::span<const uint32_t> gids,
                          std::vector<DataChunk>* out_chunks) const {
    if (gids.empty()) {
      return Status::kSuccess;
    }
    const size_t total = gids.size();
    const size_t nchunks =
        (total + kDefaultVectorSize - 1) / kDefaultVectorSize;
    ReserveGeometric(*out_chunks, nchunks);
    std::array<int64_t, kDefaultVectorSize> int_buf{};
    std::array<double, kDefaultVectorSize> dbl_buf{};
    std::array<uint8_t, kDefaultVectorSize> null_buf{};

    for (size_t base = 0; base < total; base += kDefaultVectorSize) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      const size_t count = std::min(kDefaultVectorSize, total - base);
      DataChunk chunk;
      chunk.Initialize(output_schema, count);

      for (size_t k = 0; k < ng; ++k) {
        ColumnVector& dst = chunk.ColumnAt(k);
        ZoneMap* zm = chunk.MutableZoneMapAt(k);
        if (key_types[k] == ValueType::kNull) {
          dst.AppendNullBatch(count, zm);
          continue;
        }
        bool any_valid = false;
        const uint8_t mask = static_cast<uint8_t>(1U << k);
        for (size_t i = 0; i < count; ++i) {
          const size_t g = gids[base + i];
          const bool is_null = (key_nulls[g] & mask) != 0U;
          null_buf[i] = is_null ? 1U : 0U;
          int_buf[i] = is_null ? 0 : keys[g * ng + k];
          any_valid |= !is_null;
        }
        if (!any_valid) {
          dst.AppendNullBatch(count, zm);
        } else if ((dst.Type() == key_types[k] && !dst.IsUnsigned()) ||
                   dst.Type() == ValueType::kNull) {
          dst.AppendIntBatch(key_types[k], false, int_buf.data(),
                             null_buf.data(), count, zm);
        } else {
          for (size_t i = 0; i < count; ++i) {
            dst.Append(KeyValueAt(gids[base + i], k));
          }
        }
      }

      for (size_t a = 0; a < na; ++a) {
        const size_t col_idx = ng + a;
        ColumnVector& dst = chunk.ColumnAt(col_idx);
        ZoneMap* zm = chunk.MutableZoneMapAt(col_idx);
        const AggregateExpression* agg = aggs[a];
        if (agg == nullptr) {
          dst.AppendNullBatch(count, zm);
          continue;
        }
        switch (agg->GetType()) {
          case AggregationType::kCount: {
            for (size_t i = 0; i < count; ++i) {
              int_buf[i] =
                  slots[static_cast<size_t>(gids[base + i]) * na + a].count;
            }
            if ((dst.Type() == ValueType::kInt64 && !dst.IsUnsigned()) ||
                dst.Type() == ValueType::kNull) {
              dst.AppendIntBatch(ValueType::kInt64, false, int_buf.data(),
                                 nullptr, count, zm);
            } else {
              for (size_t i = 0; i < count; ++i) {
                dst.Append(Value(int_buf[i]));
              }
            }
            break;
          }
          case AggregationType::kAvg: {
            bool any_valid = false;
            for (size_t i = 0; i < count; ++i) {
              const CompactAggSlot& s =
                  slots[static_cast<size_t>(gids[base + i]) * na + a];
              if (s.count == 0) {
                null_buf[i] = 1U;
                dbl_buf[i] = 0.0;
              } else {
                null_buf[i] = 0U;
                dbl_buf[i] = s.f64 / static_cast<double>(s.count);
                any_valid = true;
              }
            }
            if (!any_valid) {
              dst.AppendNullBatch(count, zm);
            } else if (dst.Type() == ValueType::kDouble ||
                       dst.Type() == ValueType::kNull) {
              dst.AppendDoubleBatch(dbl_buf.data(), null_buf.data(), count, zm);
            } else {
              for (size_t i = 0; i < count; ++i) {
                dst.Append(null_buf[i] != 0 ? Value() : Value(dbl_buf[i]));
              }
            }
            break;
          }
          case AggregationType::kSum: {
            bool seen_int = false;
            bool seen_dbl = false;
            for (size_t i = 0; i < count; ++i) {
              const size_t idx = static_cast<size_t>(gids[base + i]) * na + a;
              const CompactAggSlot& s = slots[idx];
              const uint8_t meta = slot_meta[idx];
              const uint8_t kind = meta & kKindMask;
              if (s.count == 0 || kind == kKindEmpty) {
                null_buf[i] = 1U;
                continue;
              }
              null_buf[i] = 0U;
              if (kind == kKindInt64) {
                seen_int = true;
                int_buf[i] = s.i64;
              } else {
                if ((meta & kFlagInfSeen) == 0U && std::isinf(s.f64)) {
                  return StatusError(StatusCode::kIsInfinity,
                                     "SUM overflow: result is infinite");
                }
                seen_dbl = true;
                dbl_buf[i] = s.f64;
              }
            }
            if (!seen_int && !seen_dbl) {
              dst.AppendNullBatch(count, zm);
            } else if (seen_int && !seen_dbl &&
                       ((dst.Type() == ValueType::kInt64 &&
                         !dst.IsUnsigned()) ||
                        dst.Type() == ValueType::kNull)) {
              dst.AppendIntBatch(ValueType::kInt64, false, int_buf.data(),
                                 null_buf.data(), count, zm);
            } else if (!seen_int && seen_dbl &&
                       (dst.Type() == ValueType::kDouble ||
                        dst.Type() == ValueType::kNull)) {
              dst.AppendDoubleBatch(dbl_buf.data(), null_buf.data(), count, zm);
            } else {
              for (size_t i = 0; i < count; ++i) {
                const size_t idx = static_cast<size_t>(gids[base + i]) * na + a;
                ASSIGN_OR_RETURN(
                    Value, v, FinishSlotValue(agg, slots[idx], slot_meta[idx]));
                dst.Append(std::move(v));
              }
            }
            break;
          }
          case AggregationType::kMin:
          case AggregationType::kMax: {
            bool seen_int = false;
            bool seen_date = false;
            bool seen_dbl = false;
            for (size_t i = 0; i < count; ++i) {
              const size_t idx = static_cast<size_t>(gids[base + i]) * na + a;
              const CompactAggSlot& s = slots[idx];
              const uint8_t kind = slot_meta[idx] & kKindMask;
              if (kind == kKindNan) {
                seen_dbl = true;
                null_buf[i] = 0U;
                dbl_buf[i] = std::numeric_limits<double>::quiet_NaN();
                continue;
              }
              if (s.count == 0 || kind == kKindEmpty) {
                null_buf[i] = 1U;
                continue;
              }
              null_buf[i] = 0U;
              if (kind == kKindInt64) {
                seen_int = true;
                int_buf[i] = s.i64;
              } else if (kind == kKindDate) {
                seen_date = true;
                int_buf[i] = s.i64;
              } else {
                seen_dbl = true;
                dbl_buf[i] = s.f64;
              }
            }
            const int modes = static_cast<int>(seen_int) +
                              static_cast<int>(seen_date) +
                              static_cast<int>(seen_dbl);
            if (modes == 0) {
              dst.AppendNullBatch(count, zm);
            } else if (modes == 1 && seen_int &&
                       ((dst.Type() == ValueType::kInt64 &&
                         !dst.IsUnsigned()) ||
                        dst.Type() == ValueType::kNull)) {
              dst.AppendIntBatch(ValueType::kInt64, false, int_buf.data(),
                                 null_buf.data(), count, zm);
            } else if (modes == 1 && seen_date &&
                       (dst.Type() == ValueType::kDate ||
                        dst.Type() == ValueType::kNull)) {
              dst.AppendIntBatch(ValueType::kDate, false, int_buf.data(),
                                 null_buf.data(), count, zm);
            } else if (modes == 1 && seen_dbl &&
                       (dst.Type() == ValueType::kDouble ||
                        dst.Type() == ValueType::kNull)) {
              dst.AppendDoubleBatch(dbl_buf.data(), null_buf.data(), count, zm);
            } else {
              for (size_t i = 0; i < count; ++i) {
                const size_t idx = static_cast<size_t>(gids[base + i]) * na + a;
                ASSIGN_OR_RETURN(
                    Value, v, FinishSlotValue(agg, slots[idx], slot_meta[idx]));
                dst.Append(std::move(v));
              }
            }
            break;
          }
          default:
            for (size_t i = 0; i < count; ++i) {
              const size_t idx = static_cast<size_t>(gids[base + i]) * na + a;
              ASSIGN_OR_RETURN(
                  Value, v, FinishSlotValue(agg, slots[idx], slot_meta[idx]));
              dst.Append(std::move(v));
            }
            break;
        }
      }
      chunk.CommitBatchAppend(count);
      out_chunks->push_back(std::move(chunk));
    }
    return Status::kSuccess;
  }

  Status FinishToChunks(PipelineContext* ctx,
                        const std::vector<const AggregateExpression*>& aggs,
                        const Schema& output_schema,
                        std::optional<size_t> output_limit,
                        std::vector<DataChunk>* out_chunks,
                        size_t* out_group_count) const {
    const size_t total = output_limit.has_value()
                             ? std::min(num_groups, *output_limit)
                             : num_groups;
    *out_group_count = total;
    if (total == 0) {
      return Status::kSuccess;
    }
    const size_t nchunks =
        (total + kDefaultVectorSize - 1) / kDefaultVectorSize;
    ReserveGeometric(*out_chunks, nchunks);
    std::array<uint32_t, kDefaultVectorSize> gids_buf{};
    for (size_t base = 0; base < total; base += kDefaultVectorSize) {
      const size_t count = std::min(kDefaultVectorSize, total - base);
      for (size_t i = 0; i < count; ++i) {
        gids_buf[i] = static_cast<uint32_t>(base + i);
      }
      RETURN_IF_FAIL(EmitChunkForGids(
          ctx, aggs, output_schema,
          std::span<const uint32_t>(gids_buf.data(), count), out_chunks));
    }
    return Status::kSuccess;
  }

  [[nodiscard]] int CompareGroupSlots(
      uint32_t ga, uint32_t gb, const TopKHint& topk,
      const std::vector<const AggregateExpression*>& aggs) const {
    auto cmp_null = [](bool a_null, bool b_null, bool nulls_first) -> int {
      if (a_null == b_null) {
        return 0;
      }
      return nulls_first ? (a_null ? -1 : 1) : (a_null ? 1 : -1);
    };
    auto cmp_f64 = [](double a, double b, bool asc) -> int {
      const bool na_nan = std::isnan(a);
      const bool nb_nan = std::isnan(b);
      int c = 0;
      if (na_nan || nb_nan) {
        c = (na_nan && nb_nan) ? 0 : (na_nan ? -1 : 1);
      } else {
        c = (a < b) ? -1 : (a > b ? 1 : 0);
      }
      return asc ? c : -c;
    };
    auto cmp_i64 = [](int64_t a, int64_t b, bool asc) -> int {
      const int c = (a < b) ? -1 : (a > b ? 1 : 0);
      return asc ? c : -c;
    };

    for (const TopKHintKey& tk : topk.keys) {
      const size_t s = tk.agg_output_slot;
      if (s < ng) {
        const uint8_t mask = static_cast<uint8_t>(1U << s);
        const bool a_null = (key_nulls[ga] & mask) != 0U;
        const bool b_null = (key_nulls[gb] & mask) != 0U;
        if (a_null || b_null) {
          if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
              nc != 0) {
            return nc;
          }
          continue;
        }
        if (const int c =
                cmp_i64(keys[static_cast<size_t>(ga) * ng + s],
                        keys[static_cast<size_t>(gb) * ng + s], tk.ascending);
            c != 0) {
          return c;
        }
        continue;
      }
      const size_t a = s - ng;
      const AggregateExpression* agg = aggs[a];
      if (agg == nullptr) {
        continue;
      }
      const CompactAggSlot& sa = slots[static_cast<size_t>(ga) * na + a];
      const CompactAggSlot& sb = slots[static_cast<size_t>(gb) * na + a];
      const uint8_t ma = slot_meta[static_cast<size_t>(ga) * na + a];
      const uint8_t mb = slot_meta[static_cast<size_t>(gb) * na + a];
      switch (agg->GetType()) {
        case AggregationType::kCount:
          if (const int c = cmp_i64(sa.count, sb.count, tk.ascending); c != 0) {
            return c;
          }
          break;
        case AggregationType::kAvg: {
          const bool a_null = (sa.count == 0);
          const bool b_null = (sb.count == 0);
          if (a_null || b_null) {
            if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
                nc != 0) {
              return nc;
            }
            break;
          }
          const double va = sa.f64 / static_cast<double>(sa.count);
          const double vb = sb.f64 / static_cast<double>(sb.count);
          if (const int c = cmp_f64(va, vb, tk.ascending); c != 0) {
            return c;
          }
          break;
        }
        case AggregationType::kSum:
        case AggregationType::kMin:
        case AggregationType::kMax: {
          const uint8_t ka = ma & kKindMask;
          const uint8_t kb = mb & kKindMask;
          const bool a_null =
              (ka != kKindNan) && (sa.count == 0 || ka == kKindEmpty);
          const bool b_null =
              (kb != kKindNan) && (sb.count == 0 || kb == kKindEmpty);
          if (a_null || b_null) {
            if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
                nc != 0) {
              return nc;
            }
            break;
          }
          if ((ka == kKindInt64 || ka == kKindDate) && ka == kb) {
            if (const int c = cmp_i64(sa.i64, sb.i64, tk.ascending); c != 0) {
              return c;
            }
            break;
          }
          const double va =
              (ka == kKindNan)
                  ? std::numeric_limits<double>::quiet_NaN()
                  : ((ka == kKindDouble) ? sa.f64
                                         : static_cast<double>(sa.i64));
          const double vb =
              (kb == kKindNan)
                  ? std::numeric_limits<double>::quiet_NaN()
                  : ((kb == kKindDouble) ? sb.f64
                                         : static_cast<double>(sb.i64));
          if (const int c = cmp_f64(va, vb, tk.ascending); c != 0) {
            return c;
          }
          break;
        }
        default:
          break;
      }
    }
    return 0;
  }

  Status FinishTopKToChunks(PipelineContext* ctx,
                            const std::vector<const AggregateExpression*>& aggs,
                            const Schema& output_schema, const TopKHint& topk,
                            std::vector<DataChunk>* out_chunks,
                            size_t* out_group_count) const {
    if (topk.keys.empty()) {
      return FinishToChunks(ctx, aggs, output_schema, std::nullopt, out_chunks,
                            out_group_count);
    }
    for (const TopKHintKey& tk : topk.keys) {
      if (tk.agg_output_slot >= ng + na) {
        return FinishToChunks(ctx, aggs, output_schema, std::nullopt,
                              out_chunks, out_group_count);
      }
    }
    // Check SUM(DOUBLE) overflow across all groups BEFORE pruning any group so
    // discarded groups never mask overflow errors.
    for (size_t a = 0; a < na; ++a) {
      if (aggs[a] != nullptr && aggs[a]->GetType() == AggregationType::kSum &&
          (agg_expected_types[a] == ValueType::kDouble ||
           agg_expected_types[a] == ValueType::kNull)) {
        for (size_t g = 0; g < num_groups; ++g) {
          if ((g & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          const size_t idx = g * na + a;
          const uint8_t meta = slot_meta[idx];
          if ((meta & kKindMask) == kKindDouble && slots[idx].count > 0 &&
              (meta & kFlagInfSeen) == 0U && std::isinf(slots[idx].f64)) {
            return StatusError(StatusCode::kIsInfinity,
                               "SUM overflow: result is infinite");
          }
        }
      }
    }
    const size_t k = topk.keep_count;
    if (k == 0) {
      *out_group_count = 0;
      return Status::kSuccess;
    }
    if (num_groups <= k) {
      return FinishToChunks(ctx, aggs, output_schema, std::nullopt, out_chunks,
                            out_group_count);
    }

    auto heap_cmp = [this, &topk, &aggs](uint32_t lhs, uint32_t rhs) {
      const int c = CompareGroupSlots(lhs, rhs, topk, aggs);
      return c != 0 ? (c < 0) : (lhs < rhs);
    };
    std::vector<uint32_t> heap;
    heap.reserve(k);
    for (uint32_t g = 0; g < static_cast<uint32_t>(k); ++g) {
      heap.push_back(g);
    }
    std::make_heap(heap.begin(), heap.end(), heap_cmp);
    for (uint32_t g = static_cast<uint32_t>(k);
         g < static_cast<uint32_t>(num_groups); ++g) {
      if ((g & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      if (heap_cmp(g, heap.front())) {
        std::pop_heap(heap.begin(), heap.end(), heap_cmp);
        heap.back() = g;
        std::push_heap(heap.begin(), heap.end(), heap_cmp);
      }
    }
    std::sort_heap(heap.begin(), heap.end(), heap_cmp);
    *out_group_count = heap.size();
    return EmitChunkForGids(ctx, aggs, output_schema, heap, out_chunks);
  }

  size_t ng{0};
  size_t na{0};
  size_t num_groups{0};
  bool dense_active{false};
  int64_t dense_base{0};
  uint32_t dense_null_gid{kEmptyBucket};
  std::vector<uint32_t> dense_gids;
  std::vector<int64_t> keys;
  std::vector<uint8_t> key_nulls;
  std::vector<CompactAggSlot> slots;
  std::vector<uint8_t> slot_meta;
  std::vector<uint32_t> buckets;
  std::vector<ValueType> key_types;
  std::vector<ValueType> agg_expected_types;
};

// --- OocGroupAggSink ---

OocGroupAggSink::OocGroupAggSink(
    Schema input_schema, std::vector<Expression> group_keys,
    std::vector<const AggregateExpression*> aggregates, Schema output_schema,
    std::string label)
    : input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregates_(std::move(aggregates)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)) {}

OocGroupAggSink::OocGroupAggSink(Schema input_schema,
                                 std::vector<Expression> group_keys,
                                 std::vector<Expression> agg_expressions,
                                 Schema output_schema, std::string label)
    : input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregate_owners_(std::move(agg_expressions)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    if (expr && expr->Type() == TypeTag::kAggregateExp) {
      aggregates_.push_back(&expr->AsAggregateExpression());
    } else {
      aggregates_.push_back(nullptr);
    }
  }
}

OocGroupAggSink::~OocGroupAggSink() {
  workers_.clear();
  partitioner_.reset();
  compact_.reset();
  agg_table_.reset();
  ResetInt64KeyIndex();
  ReleaseMemBytes(mem_bytes_);
  FlushSharedMemDelta();
  raw_rows_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
}

void OocGroupAggSink::FlushSharedMemDelta() noexcept {
  if (shared_mem_counter_ == nullptr || pending_shared_mem_delta_ == 0) {
    pending_shared_mem_delta_ = 0;
    return;
  }
  if (pending_shared_mem_delta_ > 0) {
    shared_mem_counter_->fetch_add(
        static_cast<size_t>(pending_shared_mem_delta_),
        std::memory_order_relaxed);
  } else {
    const uint64_t abs_delta =
        static_cast<uint64_t>(-pending_shared_mem_delta_);
    size_t cur = shared_mem_counter_->load(std::memory_order_relaxed);
    while (cur > 0) {
      const size_t step =
          static_cast<size_t>(std::min<uint64_t>(cur, abs_delta));
      if (shared_mem_counter_->compare_exchange_weak(
              cur, cur - step, std::memory_order_relaxed,
              std::memory_order_relaxed)) {
        break;
      }
    }
  }
  pending_shared_mem_delta_ = 0;
}

size_t OocGroupAggSink::ReadSharedMemBytes() const noexcept {
  if (shared_mem_counter_ == nullptr) {
    return mem_bytes_;
  }
  const size_t base = shared_mem_counter_->load(std::memory_order_relaxed);
  if (pending_shared_mem_delta_ >= 0) {
    return SaturatingAddBytes(base,
                              static_cast<size_t>(pending_shared_mem_delta_));
  }
  const size_t sub = static_cast<size_t>(-pending_shared_mem_delta_);
  return base > sub ? (base - sub) : 0;
}

void OocGroupAggSink::ChargeMemBytes(size_t delta) noexcept {
  mem_bytes_ += delta;
  if (shared_mem_counter_ == nullptr || delta == 0) {
    return;
  }
  const size_t clamped = static_cast<size_t>(std::min<uint64_t>(
      delta, static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
  const int64_t room =
      std::numeric_limits<int64_t>::max() - pending_shared_mem_delta_;
  if (static_cast<int64_t>(clamped) > room) {
    FlushSharedMemDelta();
  }
  pending_shared_mem_delta_ += static_cast<int64_t>(clamped);
  if (pending_shared_mem_delta_ >=
      static_cast<int64_t>(kSharedMemFlushStepBytes)) {
    FlushSharedMemDelta();
  }
}

void OocGroupAggSink::ReleaseMemBytes(size_t delta) noexcept {
  const size_t actual = std::min(mem_bytes_, delta);
  mem_bytes_ -= actual;
  if (shared_mem_counter_ == nullptr || actual == 0) {
    return;
  }
  const size_t clamped = static_cast<size_t>(std::min<uint64_t>(
      actual, static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
  const int64_t room =
      pending_shared_mem_delta_ - std::numeric_limits<int64_t>::min();
  if (static_cast<int64_t>(clamped) > room) {
    FlushSharedMemDelta();
  }
  pending_shared_mem_delta_ -= static_cast<int64_t>(clamped);
  if (pending_shared_mem_delta_ <=
      -static_cast<int64_t>(kSharedMemFlushStepBytes)) {
    FlushSharedMemDelta();
  }
}

void OocGroupAggSink::ResetAllMemBytes() noexcept {
  ReleaseMemBytes(mem_bytes_);
  FlushSharedMemDelta();
}

bool OocGroupAggSink::HasPendingGroups() const noexcept {
  if (compact_active_ && compact_ != nullptr && !compact_->Empty()) {
    return true;
  }
  return agg_table_ != nullptr && !agg_table_->empty();
}

bool OocGroupAggSink::SupportsParallelConsume() const noexcept {
  bool ok = false;
  const Status st = RunExceptionSafe([&]() -> Status {
    ok = std::ranges::all_of(aggregates_, [&](const AggregateExpression* agg) {
      if (agg == nullptr) {
        return true;
      }
      if (agg->GetType() == AggregationType::kAnyValue) {
        return false;
      }
      const auto shape = relational_detail::AggregateAccumulator::AnalyzeShape(
          agg, &input_schema_);
      relational_detail::AggregateAccumulator probe(agg, shape);
      return probe.CanSerializePartial();
    });
    return Status::kSuccess;
  });
  return st.ok() && ok;
}

void OocGroupAggSink::SetHavingPredicate(Expression predicate) {
  having_predicate_ = std::move(predicate);
  having_conjuncts_ = having_predicate_ ? SplitConjuncts(having_predicate_)
                                        : std::vector<Expression>{};
}

void OocGroupAggSink::SetInputFilter(Expression predicate) {
  input_filter_ = std::move(predicate);
  input_filter_conjuncts_ =
      input_filter_ ? SplitConjuncts(input_filter_) : std::vector<Expression>{};
  input_filter_always_true_ = false;
  input_filter_always_false_ = false;
  input_filter_bytecode_.reset();
  if (!input_filter_) {
    return;
  }
  if (input_filter_->Type() == TypeTag::kConstantValue) {
    const Value& v = input_filter_->AsConstantValue().GetValue();
    if (!v.IsNull() && v.Truthy()) {
      input_filter_always_true_ = true;
    } else {
      input_filter_always_false_ = true;
    }
    return;
  }
  if (BytecodeEnabled()) {
    input_filter_bytecode_ = BytecodeCompiler::Compile(
        input_filter_, input_schema_, BytecodeCompiler::Context::kFilter);
  }
}

StatusOr<bool> OocGroupAggSink::KeepsGroupRow(const Row& group_row) const {
  return EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                             output_schema_, group_row);
}

void OocGroupAggSink::ResetInt64KeyIndex() noexcept {
  int64_group_index_.Clear();
  int64_null_group_id_.reset();
  int64_key_type_ = ValueType::kNull;
  int64_key_is_unsigned_ = false;
  if (int64_index_bytes_ > 0) {
    ReleaseMemBytes(int64_index_bytes_);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(int64_index_bytes_);
    }
    int64_index_bytes_ = 0;
  }
}

Status OocGroupAggSink::InitSingleWorker(PipelineContext* ctx,
                                         size_t budget_bytes,
                                         bool register_consumer_guard) {
  if (register_consumer_guard) {
    consumer_guard_.emplace(&ctx->grant);
  }
  budget_bytes_ = budget_bytes;
  partition_key_status_ = Status::kSuccess;
  const size_t max_refill =
      (shared_mem_counter_ != nullptr && worker_count_ > 4)
          ? size_t{16384}
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  const size_t min_refill =
      (shared_mem_counter_ != nullptr && worker_count_ > 4) ? size_t{4096}
                                                            : size_t{65536};
  const size_t refill =
      budget_bytes_ > 0
          ? std::min<size_t>(max_refill,
                             std::max<size_t>(min_refill, budget_bytes_ / 4))
          : max_refill;
  grant_cache_.emplace(&ctx->grant, refill);

  group_key_slots_.assign(group_keys_.size(), std::nullopt);
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    if (group_keys_[i] && group_keys_[i]->Type() == TypeTag::kColumnValue) {
      const int offset =
          input_schema_.Offset(group_keys_[i]->AsColumnValue().GetColumnName());
      // T4853: schema offsets also feed slot_t; keep a too-wide schema
      // column out of the fast-path slot list rather than wrapping it.
      if (offset >= 0 &&
          std::cmp_less_equal(
              offset,
              std::numeric_limits<slot_t>::
                  max())) {  // NOLINT(modernize-use-integer-sign-comparison)
        group_key_slots_[i] = static_cast<slot_t>(offset);
      }
    }
  }

  all_combinable_ = true;
  has_collection_agg_ = false;
  shapes_.resize(aggregates_.size());
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const AggregateExpression* agg = aggregates_[ai];
    if (agg == nullptr) {
      continue;
    }
    // AnalyzeShape performs string scans; compute it once per aggregate and
    // reuse it for every group and every spilled partial-state merge.
    shapes_[ai] = relational_detail::AggregateAccumulator::AnalyzeShape(
        agg, &input_schema_);
    relational_detail::AggregateAccumulator probe(agg, shapes_[ai]);
    if (!probe.CanSerializePartial()) {
      all_combinable_ = false;
    }
    const AggregationType t = agg->GetType();
    if (t == AggregationType::kArrayAgg || t == AggregationType::kStringAgg ||
        t == AggregationType::kArrayConcatAgg ||
        t == AggregationType::kPercentileCont ||
        t == AggregationType::kPercentileDisc || t == AggregationType::kMode ||
        t == AggregationType::kApproxCountDistinct ||
        t == AggregationType::kApproxQuantiles ||
        t == AggregationType::kApproxTopCount ||
        t == AggregationType::kApproxTopSum || !agg->InnerOrderBy().empty()) {
      has_collection_agg_ = true;
    }
  }

  // Detect one or more plain COUNT/SUM/AVG(DISTINCT expr) over the SAME child
  // expression for the O(1) sorted skew fallback: the sorter feeds each
  // distinct value once, so the skew table accumulates DISTINCT-stripped
  // clones whose states stay O(1).
  single_distinct_child_slot_.reset();
  shared_distinct_agg_indices_.clear();
  skew_strip_aggregates_.clear();
  shared_distinct_agg_indices_ =
      SharedStrippableDistinctAggregates(aggregates_, has_collection_agg_);
  if (!shared_distinct_agg_indices_.empty()) {
    skew_strip_aggregates_.reserve(shared_distinct_agg_indices_.size());
    for (const size_t strip_idx : shared_distinct_agg_indices_) {
      const AggregateExpression* strip_agg = aggregates_[strip_idx];
      auto stripped = std::make_shared<AggregateExpression>(
          strip_agg->GetType(), strip_agg->Child(), false);
      stripped->SetNullHandling(strip_agg->GetNullHandling());
      skew_strip_aggregates_.push_back(std::move(stripped));
    }
    const AggregateExpression* first_agg =
        aggregates_[shared_distinct_agg_indices_.front()];
    if (first_agg->Child()->Type() == TypeTag::kColumnValue) {
      const int off = input_schema_.Offset(
          first_agg->Child()->AsColumnValue().GetColumnName());
      // T4853: same uint16 bound as the group-key slots above.
      if (off >= 0 &&
          std::cmp_less_equal(
              off,
              std::numeric_limits<slot_t>::
                  max())) {  // NOLINT(modernize-use-integer-sign-comparison)
        single_distinct_child_slot_ = static_cast<slot_t>(off);
      }
    }
  }

  agg_direct_slots_.assign(aggregates_.size(), DirectAggSlot{});
  agg_child_bytecode_.resize(aggregates_.size());
  for (auto& bc : agg_child_bytecode_) {
    bc.reset();
  }
  all_aggregates_direct_ = true;
  compact_capable_ =
      all_combinable_ && !group_keys_.empty() && group_keys_.size() <= 4;
  for (size_t ki = 0; ki < group_keys_.size(); ++ki) {
    if (!group_key_slots_[ki].has_value()) {
      compact_capable_ = false;
      break;
    }
  }
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const AggregateExpression* agg = aggregates_[ai];
    if (agg == nullptr) {
      continue;
    }
    if (agg->Distinct() || agg->HasWhereFilter() || agg->NeedsGroupContext() ||
        agg->HasInnerGroupBy() || !agg->InnerOrderBy().empty()) {
      all_aggregates_direct_ = false;
      compact_capable_ = false;
      continue;
    }
    const AggregationType agg_t = agg->GetType();
    const bool compact_type_ok =
        (agg_t == AggregationType::kCount || agg_t == AggregationType::kSum ||
         agg_t == AggregationType::kAvg || agg_t == AggregationType::kMin ||
         agg_t == AggregationType::kMax);
    if (!compact_type_ok) {
      compact_capable_ = false;
    }
    if (agg_t == AggregationType::kCount &&
        (agg->Child() == nullptr ||
         (agg->Child()->Type() == TypeTag::kColumnValue &&
          agg->Child()->AsColumnValue().GetColumnName().name == "*"))) {
      agg_direct_slots_[ai].is_count_star = true;
      continue;
    }
    if (const std::optional<int> off = ResolveDirectAggChildOffset(
            agg, input_schema_, /*allow_unsigned=*/false);
        off.has_value() &&
        std::cmp_less_equal(
            *off,
            std::numeric_limits<slot_t>::
                max())) {  // NOLINT(modernize-use-integer-sign-comparison)
      agg_direct_slots_[ai].child_slot = static_cast<slot_t>(*off);
      continue;
    }
    all_aggregates_direct_ = false;
    if (compact_capable_ && agg->Child() != nullptr && BytecodeEnabled()) {
      agg_child_bytecode_[ai] = BytecodeCompiler::Compile(
          agg->Child(), input_schema_, BytecodeCompiler::Context::kValue);
      if (!agg_child_bytecode_[ai].has_value()) {
        compact_capable_ = false;
      }
    } else {
      compact_capable_ = false;
    }
  }

  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  compact_active_ = compact_capable_;
  if (compact_active_) {
    compact_ =
        std::make_unique<CompactState>(group_keys_.size(), aggregates_.size());
  } else {
    compact_.reset();
  }
  int64_key_index_active_ = all_combinable_ && group_keys_.size() == 1 &&
                            group_key_slots_[0].has_value();
  int64_fast_key_rows_ = 0;
  flushed_groups_ = 0;
  ResetAllMemBytes();
  last_reported_peak_bytes_ = 0;
  total_input_rows_ = 0;
  filtered_input_rows_ = 0;
  input_filter_selected_.clear();
  spilled_ = false;
  return Status::kSuccess;
}

Status OocGroupAggSink::Init(PipelineContext* ctx, size_t worker_count) {
  workers_.clear();
  combined_worker_leaves_.clear();
  combined_ = false;
  shared_worker_mem_bytes_.store(0, std::memory_order_relaxed);
  shared_mem_counter_ = nullptr;
  pending_shared_mem_delta_ = 0;
  parent_budget_bytes_ = 0;
  worker_count_ = std::max<size_t>(1, worker_count);
  // Register consumer_guard_ BEFORE reading OperatorBudgetBytes() so the
  // per-operator budget reflects this consumer in ActiveConsumerCount.
  consumer_guard_.emplace(&ctx->grant);
  RETURN_IF_FAIL(InitSingleWorker(ctx, ctx->OperatorBudgetBytes(),
                                  /*register_consumer_guard=*/false));
  if (worker_count_ > 1) {
    if (!all_combinable_) {
      worker_count_ = 1;
      return Status::kSuccess;
    }
    // Lazy worker initialization (`OOC-10`): keep per-worker slots null until
    // a worker actually receives a non-empty chunk, so idle workers allocate
    // 0 bytes of hash tables or grant cache.
    per_worker_budget_ =
        std::max<size_t>(size_t{16} << 10, budget_bytes_ / worker_count_);
    workers_.resize(worker_count_);
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                                size_t worker_id) {
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "group agg worker_id out of range");
  }
  if (workers_[worker_id] != nullptr) {
    return Status::kSuccess;
  }
  auto child = std::make_unique<OocGroupAggSink>(
      input_schema_, group_keys_, aggregates_, output_schema_, label_);
  if (input_filter_) {
    child->SetInputFilter(input_filter_);
  }
  child->shared_mem_counter_ = &shared_worker_mem_bytes_;
  child->parent_budget_bytes_ = budget_bytes_;
  child->worker_count_ = worker_count_;
  RETURN_IF_FAIL(child->InitSingleWorker(ctx, per_worker_budget_,
                                         /*register_consumer_guard=*/false));
  workers_[worker_id] = std::move(child);
  return Status::kSuccess;
}

Status OocGroupAggSink::EnsurePartitioner(PipelineContext* ctx) {
  if (partitioner_ != nullptr) {
    return Status::kSuccess;
  }
  if (ctx == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "group agg spill requires pipeline context");
  }
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes_;
  opts.grant = &ctx->grant;
  partitioner_ = std::make_unique<RecursivePartitioner>(
      opts, MakePackedPartitionHash(group_keys_.size()));
  spilled_ = true;
  return Status::kSuccess;
}

Status OocGroupAggSink::OnSpillRequested(PipelineContext* ctx) {
  if (!workers_.empty()) {
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      if (workers_[wi] != nullptr) {
        RETURN_IF_FAIL(workers_[wi]->OnSpillRequested(ctx));
      }
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (all_combinable_) {
    if (!group_keys_.empty() && HasPendingGroups()) {
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      RETURN_IF_FAIL(FlushPartialTableToPartitioner());
    }
  } else if (!spilled_ && !raw_rows_.empty()) {
    RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::OnSpillRequested(PipelineContext* ctx,
                                         size_t worker_id) {
  if (!workers_.empty()) {
    if (worker_id < workers_.size() && workers_[worker_id] != nullptr) {
      return workers_[worker_id]->OnSpillRequested(ctx);
    }
    return Status::kSuccess;
  }
  return OnSpillRequested(ctx);
}

Status OocGroupAggSink::Combine(PipelineContext* ctx) {
  if (combined_ || workers_.empty()) {
    combined_ = true;
    return Status::kSuccess;
  }
  combined_ = true;
  bool any_spilled = false;
  std::vector<size_t> spilled_workers;
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi] == nullptr) {
      continue;
    }
    if (workers_[wi]->spilled_) {
      any_spilled = true;
      spilled_workers.push_back(wi);
    }
  }
  if (!any_spilled) {
    return Status::kSuccess;
  }
  // Parallel flush + finalize of per-worker partitioners (`PIPE-03`).
  combined_worker_leaves_.resize(workers_.size());
  std::vector<size_t> active_workers;
  active_workers.reserve(workers_.size());
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi] != nullptr &&
        (workers_[wi]->spilled_ || workers_[wi]->HasPendingGroups())) {
      active_workers.push_back(wi);
    }
  }
  if (active_workers.size() <= 1) {
    return Status::kSuccess;
  }
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(active_workers.size(), Status::kSuccess);
  const Status par_st =
      RunParallelTasks(active_workers.size(), [&](size_t idx) {
        Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
        OocQueryScope ooc_scope(&ctx->ooc_metrics);
        const size_t wi = active_workers[idx];
        OocGroupAggSink* w = workers_[wi].get();
        if (w->spilled_) {
          Status st = w->FlushPartialTableToPartitioner();
          if (st.ok() && w->partitioner_ != nullptr) {
            PartitionLeafSet leaves;
            st = w->partitioner_->Finalize(&leaves);
            if (st.ok()) {
              w->partitioner_.reset();
              combined_worker_leaves_[wi].emplace(std::move(leaves));
            }
          }
          if (w->grant_cache_.has_value()) {
            w->grant_cache_->ReleaseAll();
          }
          statuses[idx] = st;
        }
      });
  RETURN_IF_FAIL(par_st);
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::ExtractCanonicalGroupKeys(const Row& input_row,
                                                  Row* canonical_out) const {
  canonical_out->values_.clear();
  canonical_out->values_.reserve(group_keys_.size());
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    Value v;
    const std::optional<slot_t> key_slot = group_key_slots_[i];
    if (key_slot.has_value() && *key_slot < input_row.Count()) {
      v = input_row[*key_slot];
    } else {
      ASSIGN_OR_RETURN(
          Value, eval_val,
          EvalRowExpression(group_keys_[i], input_schema_, input_row));
      v = std::move(eval_val);
    }
    canonical_out->values_.push_back(CanonicalGroupAggValue(v));
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::DemoteCompactToAggTable() {
  if (!compact_active_) {
    return Status::kSuccess;
  }
  if (compact_ == nullptr || compact_->Empty()) {
    compact_active_ = false;
    compact_.reset();
    return Status::kSuccess;
  }
  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  const size_t ng = compact_->ng;
  const size_t na = compact_->na;
  int64_key_index_active_ =
      all_combinable_ && ng == 1 && group_key_slots_[0].has_value();
  if (ng == 1) {
    int64_key_type_ = compact_->key_types[0];
    int64_key_is_unsigned_ = false;
    int64_group_index_.Reserve(compact_->Size());
  }
  size_t new_mem = 0;
  std::vector<Value> key_vals(ng);
  for (size_t g = 0; g < compact_->Size(); ++g) {
    if ((g & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    for (size_t k = 0; k < ng; ++k) {
      key_vals[k] = compact_->KeyValueAt(g, k);
    }
    ASSIGN_OR_RETURN(size_t, gid, agg_table_->FindOrCreate(key_vals));
    if (ng == 1) {
      if ((compact_->key_nulls[g] & 1U) != 0U) {
        int64_null_group_id_ = gid;
      } else {
        int64_group_index_.Insert(compact_->keys[g],
                                  static_cast<uint32_t>(gid));
      }
    }
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) {
        continue;
      }
      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, dst,
                       agg_table_->StateFor(gid, a));
      const CompactState::CompactAggSlot& slot = compact_->slots[g * na + a];
      const uint8_t meta = compact_->slot_meta[g * na + a];
      const uint8_t kind = meta & CompactState::kKindMask;
      dst->count = slot.count;
      switch (aggregates_[a]->GetType()) {
        case AggregationType::kCount:
          break;
        case AggregationType::kSum:
          if (kind == CompactState::kKindInt64) {
            dst->int_total = slot.i64;
          } else if (kind == CompactState::kKindDouble) {
            dst->total = slot.f64;
            dst->total_is_double = true;
            dst->sum_saw_infinite_input_ =
                (meta & CompactState::kFlagInfSeen) != 0U;
          }
          break;
        case AggregationType::kAvg:
          dst->total = slot.count > 0 ? slot.f64 : 0.0;
          break;
        case AggregationType::kMin:
        case AggregationType::kMax:
          dst->saw_nan_ = (kind == CompactState::kKindNan);
          if (kind == CompactState::kKindDate) {
            dst->extreme = Value::DateFromDays(slot.i64);
          } else if (kind == CompactState::kKindInt64) {
            dst->extreme = Value(slot.i64);
          } else if (kind == CompactState::kKindDouble) {
            dst->extreme = Value(slot.f64);
          }
          break;
        default:
          return StatusError(StatusCode::kInvalidArgument,
                             "unsupported compact aggregate demotion");
      }
    }
    new_mem += EstimateRowMemoryBytes(agg_table_->Key(gid)) +
               (na * (sizeof(relational_detail::AggregateAccumulator) + 16)) +
               80;
  }
  int64_index_bytes_ = int64_group_index_.TableMemoryBytes();
  new_mem = SaturatingAddBytes(new_mem, int64_index_bytes_);
  if (new_mem > mem_bytes_) {
    const size_t delta = new_mem - mem_bytes_;
    ChargeMemBytes(delta);
    if (grant_cache_.has_value()) {
      (void)grant_cache_->Reserve(delta);
    }
  } else if (mem_bytes_ > new_mem) {
    const size_t delta = mem_bytes_ - new_mem;
    ReleaseMemBytes(delta);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(delta);
    }
  }
  if (!spilled_) {
    ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  }
  compact_.reset();
  compact_active_ = false;
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushCompactInto(RecursivePartitioner* target) {
  if (compact_ == nullptr || compact_->Empty()) {
    ResetAllMemBytes();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    return Status::kSuccess;
  }
  const size_t gcnt = compact_->ng;
  const size_t na = compact_->na;
  std::string blob;
  for (size_t g = 0; g < compact_->Size(); ++g) {
    if ((g & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    std::vector<Value> packed;
    packed.reserve(gcnt + na);
    for (size_t k = 0; k < gcnt; ++k) {
      packed.push_back(compact_->KeyValueAt(g, k));
    }
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) {
        packed.emplace_back();
        continue;
      }
      blob.clear();
      RETURN_IF_FAIL(CompactState::SerializeSlotPartial(
          aggregates_[a], compact_->slots[g * na + a],
          compact_->slot_meta[g * na + a], &blob));
      packed.emplace_back(std::move(blob));
    }
    RETURN_IF_FAIL(target->AddRow(Row(std::move(packed))));
  }
  compact_->Reset();
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushPartialTableInto(RecursivePartitioner* target) {
  if (compact_active_ && compact_ != nullptr) {
    return FlushCompactInto(target);
  }
  if (agg_table_ == nullptr || agg_table_->empty()) {
    flushed_groups_ = 0;
    ResetAllMemBytes();
    return Status::kSuccess;
  }
  const size_t gcnt = group_keys_.size();
  for (size_t g = flushed_groups_; g < agg_table_->size(); ++g) {
    if (((g - flushed_groups_) & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const Row& key = agg_table_->Key(g);
    std::vector<Value> packed;
    packed.reserve(gcnt + aggregates_.size());
    for (const Value& kv : key.values_) {
      packed.push_back(kv);
    }
    std::string blob;
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) {
        packed.emplace_back();
        continue;
      }
      blob.clear();
      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                       agg_table_->StateFor(g, a));
      RETURN_IF_FAIL(state->SerializePartialState(&blob));
      packed.emplace_back(std::move(blob));
    }
    RETURN_IF_FAIL(target->AddRow(Row(std::move(packed))));
    flushed_groups_ = g + 1;
  }
  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  int64_key_index_active_ = all_combinable_ && group_keys_.size() == 1 &&
                            group_key_slots_[0].has_value();
  flushed_groups_ = 0;
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushPartialTableToPartitioner() {
  return FlushPartialTableInto(partitioner_.get());
}

Status OocGroupAggSink::TransitionNonCombinableToSpill(PipelineContext* ctx) {
  if (spilled_) {
    return Status::kSuccess;
  }
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes_;
  opts.grant = &ctx->grant;
  auto candidate = std::make_unique<RecursivePartitioner>(
      opts, [this](const Row& raw) -> uint64_t {
        Row key;
        Status st = ExtractCanonicalGroupKeys(raw, &key);
        if (st != Status::kSuccess) {
          // The hash functor cannot return Status. Remember the first failure
          // so Finalize surfaces it instead of producing a wrong grouping.
          if (partition_key_status_.ok()) {
            partition_key_status_ = st;
          }
          return 0;
        }
        return HashGroupKeyRow(key);
      });
  size_t spill_iter = 0;
  for (const Row& r : raw_rows_) {
    if ((spill_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    // The partitioner's hash functor cannot return Status; it records an
    // ExtractCanonicalGroupKeys failure in partition_key_status_ and routes
    // the row to bucket 0. Stop immediately so subsequent rows are not
    // needlessly spilled into the wrong bucket and the error surfaces here.
    RETURN_IF_FAIL(partition_key_status_);
    RETURN_IF_FAIL(candidate->AddRow(r));
  }
  RETURN_IF_FAIL(partition_key_status_);
  partitioner_ = std::move(candidate);
  // T3462: shrink_to_fit can throw bad_alloc across the Status boundary;
  // swap-with-empty frees the capacity without allocating (T2060 idiom).
  std::vector<Row>().swap(raw_rows_);
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  spilled_ = true;
  return Status::kSuccess;
}

Status OocGroupAggSink::TryConsumeCompactChunk(
    PipelineContext* ctx, const DataChunk& input, size_t active_rows,
    bool use_selection, bool always_spill, bool* handled) {
  *handled = false;
  if (!compact_active_ || compact_ == nullptr) {
    return Status::kSuccess;
  }
  const size_t ng = compact_->ng;
  const size_t na = compact_->na;
  if (use_selection) {
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] != nullptr && !agg_direct_slots_[a].is_count_star &&
          !agg_direct_slots_[a].child_slot.has_value()) {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
    }
  }

  const size_t n = input.Size();
  const size_t phys_n = input.PhysicalSize();
  const bool input_has_sel = input.HasSelection();

  std::array<const int64_t*, 4> key_ptrs{};
  std::array<const ColumnVector*, 4> key_cols{};
  std::array<bool, 4> key_all_null{};
  std::array<bool, 4> key_has_nulls{};
  std::array<ValueType, 4> chunk_key_types{};
  for (size_t k = 0; k < ng; ++k) {
    const slot_t slot = *group_key_slots_[k];
    if (slot >= input.ColumnCount()) {
      RETURN_IF_FAIL(DemoteCompactToAggTable());
      return Status::kSuccess;
    }
    const ColumnVector& col = input.ColumnAt(slot);
    const ValueType col_type = col.Type();
    const bool is_int_like =
        (col_type == ValueType::kInt64 || col_type == ValueType::kDate);
    const bool is_unsigned =
        (col_type == ValueType::kInt64 && col.IsUnsigned());
    const bool type_ok =
        (col_type == ValueType::kNull) ||
        (is_int_like && !is_unsigned && col.IntegerData().size() >= phys_n &&
         (compact_->key_types[k] == ValueType::kNull ||
          compact_->key_types[k] == col_type));
    if (col.IsHeterogeneous() || col.Size() != phys_n || !type_ok) {
      RETURN_IF_FAIL(DemoteCompactToAggTable());
      return Status::kSuccess;
    }
    key_cols[k] = &col;
    key_all_null[k] = (col_type == ValueType::kNull);
    key_has_nulls[k] = key_all_null[k] || HasAnyNullInColumn(col);
    key_ptrs[k] = key_all_null[k] ? nullptr : col.IntegerData().data();
    chunk_key_types[k] = col_type;
  }

  if (compact_eval_cols_.size() != na) {
    compact_eval_cols_.resize(na);
  }
  compact_agg_views_.assign(na, CompactAggInputView{});
  for (size_t a = 0; a < na; ++a) {
    const AggregateExpression* agg = aggregates_[a];
    if (agg == nullptr) {
      continue;
    }
    CompactAggInputView& v = compact_agg_views_[a];
    v.agg_type = agg->GetType();
    if (agg_direct_slots_[a].is_count_star) {
      v.is_count_star = true;
      continue;
    }
    const ColumnVector* col = nullptr;
    size_t expected_col_size = phys_n;
    if (agg_direct_slots_[a].child_slot.has_value()) {
      const slot_t cslot = *agg_direct_slots_[a].child_slot;
      if (cslot >= input.ColumnCount()) {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
      col = &input.ColumnAt(cslot);
      v.is_physical_col = true;
    } else {
      ASSIGN_OR_RETURN(ColumnVector, eval_col,
                       agg_child_bytecode_[a]->TryEvaluateBatch(input));
      compact_eval_cols_[a] = std::move(eval_col);
      col = &compact_eval_cols_[a];
      v.is_physical_col = false;
      expected_col_size = n;
    }
    if (col->IsHeterogeneous() || col->Size() != expected_col_size) {
      RETURN_IF_FAIL(DemoteCompactToAggTable());
      return Status::kSuccess;
    }
    const ValueType ctype = col->Type();
    v.col_type = ctype;
    v.col = col;
    v.all_null = (ctype == ValueType::kNull);
    v.has_nulls = v.all_null || HasAnyNullInColumn(*col);
    if (v.agg_type == AggregationType::kCount || v.all_null) {
      continue;
    }
    const bool unsigned_int = (ctype == ValueType::kInt64 && col->IsUnsigned());
    if (unsigned_int) {
      RETURN_IF_FAIL(DemoteCompactToAggTable());
      return Status::kSuccess;
    }
    if (v.agg_type == AggregationType::kSum ||
        v.agg_type == AggregationType::kAvg) {
      if (ctype == ValueType::kInt64 &&
          col->IntegerData().size() >= expected_col_size) {
        v.i64 = col->IntegerData().data();
      } else if (ctype == ValueType::kDouble &&
                 col->DoubleData().size() >= expected_col_size) {
        v.f64 = col->DoubleData().data();
      } else {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
      if (v.agg_type == AggregationType::kSum &&
          compact_->agg_expected_types[a] != ValueType::kNull &&
          compact_->agg_expected_types[a] != ctype) {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
    } else if (v.agg_type == AggregationType::kMin ||
               v.agg_type == AggregationType::kMax) {
      if ((ctype == ValueType::kInt64 || ctype == ValueType::kDate) &&
          col->IntegerData().size() >= expected_col_size) {
        v.i64 = col->IntegerData().data();
      } else if (ctype == ValueType::kDouble &&
                 col->DoubleData().size() >= expected_col_size) {
        v.f64 = col->DoubleData().data();
      } else {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
      if (compact_->agg_expected_types[a] != ValueType::kNull &&
          compact_->agg_expected_types[a] != ctype) {
        RETURN_IF_FAIL(DemoteCompactToAggTable());
        return Status::kSuccess;
      }
    }
  }

  auto restore_latched_types = [&]() {
    for (size_t k = 0; k < ng; ++k) {
      if (compact_->key_types[k] == ValueType::kNull &&
          chunk_key_types[k] != ValueType::kNull) {
        compact_->key_types[k] = chunk_key_types[k];
      }
    }
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] != nullptr && !compact_agg_views_[a].is_count_star &&
          !compact_agg_views_[a].all_null &&
          (compact_agg_views_[a].agg_type == AggregationType::kSum ||
           compact_agg_views_[a].agg_type == AggregationType::kMin ||
           compact_agg_views_[a].agg_type == AggregationType::kMax) &&
          compact_->agg_expected_types[a] == ValueType::kNull) {
        compact_->agg_expected_types[a] = compact_agg_views_[a].col_type;
      }
    }
  };
  restore_latched_types();

  if (!spilled_ && always_spill) {
    RETURN_IF_FAIL(EnsurePartitioner(ctx));
    RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
    spilled_ = true;
    restore_latched_types();
  }

  if (input_has_sel) {
    compact_phys_rows_.resize(active_rows);
    const std::span<const uint32_t> sel = input.Selection();
    if (use_selection) {
      for (size_t idx = 0; idx < active_rows; ++idx) {
        compact_phys_rows_[idx] = sel[input_filter_selected_[idx]];
      }
    } else {
      for (size_t idx = 0; idx < active_rows; ++idx) {
        compact_phys_rows_[idx] = sel[idx];
      }
    }
  }

  if (ng == 1 && !compact_->dense_active && compact_->Empty() &&
      compact_->buckets.empty() && !spilled_ && !always_spill &&
      !key_all_null[0] && active_rows > 0) {
    std::optional<int64_t> first_valid_key;
    for (size_t idx = 0; idx < active_rows; ++idx) {
      const size_t phys_r =
          input_has_sel
              ? static_cast<size_t>(compact_phys_rows_[idx])
              : (use_selection
                     ? static_cast<size_t>(input_filter_selected_[idx])
                     : idx);
      if (!(key_has_nulls[0] && key_cols[0]->IsNull(phys_r))) {
        first_valid_key = key_ptrs[0][phys_r];
        break;
      }
    }
    if (first_valid_key.has_value()) {
      bool dense_budget_ok =
          (budget_bytes_ == 0 ||
           !WillAddExceed(mem_bytes_, CompactState::kDenseTableBytes,
                          budget_bytes_));
      if (dense_budget_ok && shared_mem_counter_ != nullptr &&
          parent_budget_bytes_ > 0) {
        const size_t total_shared =
            shared_mem_counter_->load(std::memory_order_relaxed);
        dense_budget_ok = !WillAddExceed(
            total_shared, CompactState::kDenseTableBytes, parent_budget_bytes_);
      }
      if (dense_budget_ok &&
          (!grant_cache_.has_value() ||
           grant_cache_->Reserve(CompactState::kDenseTableBytes))) {
        if (compact_->TryActivateDense(*first_valid_key)) {
          ChargeMemBytes(CompactState::kDenseTableBytes);
          ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
        } else if (grant_cache_.has_value()) {
          grant_cache_->Release(CompactState::kDenseTableBytes);
        }
      }
    }
  }

  auto flush_compact_if_needed = [&](bool grant_exhausted) -> Status {
    bool cap_exceeded = false;
    if (shared_mem_counter_ != nullptr) {
      if (parent_budget_bytes_ > 0 && compact_->Size() >= 2) {
        if (spilled_) {
          const size_t worker_spill_cap =
              std::max<size_t>(size_t{8} << 10, budget_bytes_);
          cap_exceeded = (mem_bytes_ > worker_spill_cap);
        } else {
          const size_t min_worker_flush =
              std::max<size_t>(size_t{4} << 10, budget_bytes_ / 2);
          if (mem_bytes_ >= min_worker_flush) {
            cap_exceeded = (ReadSharedMemBytes() > parent_budget_bytes_);
          }
        }
      }
    } else {
      const size_t pre_agg_cap =
          spilled_
              ? (budget_bytes_ > 0 ? std::max<size_t>(16384, budget_bytes_ / 4)
                                   : (2ULL << 20))
              : budget_bytes_;
      cap_exceeded = (pre_agg_cap > 0 && mem_bytes_ > pre_agg_cap &&
                      compact_->Size() >= 2);
    }
    const bool grant_flush = grant_exhausted && !compact_->Empty();
    if (!cap_exceeded && !grant_flush) {
      return Status::kSuccess;
    }
    if (!spilled_) {
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      spilled_ = true;
    }
    RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
    restore_latched_types();
    return Status::kSuccess;
  };

  auto would_exceed_with_delta = [&](size_t insert_delta) -> bool {
    if (compact_->Size() < 2) {
      return false;
    }
    if (shared_mem_counter_ != nullptr) {
      if (parent_budget_bytes_ == 0) {
        return false;
      }
      if (spilled_) {
        const size_t worker_spill_cap =
            std::max<size_t>(size_t{8} << 10, budget_bytes_);
        return WillAddExceed(mem_bytes_, insert_delta, worker_spill_cap);
      }
      const size_t min_worker_flush =
          std::max<size_t>(size_t{4} << 10, budget_bytes_ / 2);
      if (SaturatingAddBytes(mem_bytes_, insert_delta) < min_worker_flush) {
        return false;
      }
      return WillAddExceed(ReadSharedMemBytes(), insert_delta,
                           parent_budget_bytes_);
    }
    const size_t pre_agg_cap =
        spilled_
            ? (budget_bytes_ > 0 ? std::max<size_t>(16384, budget_bytes_ / 4)
                                 : (2ULL << 20))
            : budget_bytes_;
    return !compact_->Empty() &&
           WillAddExceed(mem_bytes_, insert_delta, pre_agg_cap);
  };

  const size_t group_cost = compact_->GroupCostBytes();
  std::array<int64_t, 4> kvals{};
  for (size_t idx = 0; idx < active_rows; ++idx) {
    if ((idx & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    const size_t logical_r =
        use_selection ? static_cast<size_t>(input_filter_selected_[idx]) : idx;
    const size_t phys_r = input_has_sel
                              ? static_cast<size_t>(compact_phys_rows_[idx])
                              : logical_r;
    uint8_t null_mask = 0;
    if (ng == 1) {
      const bool is_null =
          key_all_null[0] || (key_has_nulls[0] && key_cols[0]->IsNull(phys_r));
      if (is_null) {
        null_mask = 1U;
        kvals[0] = 0;
      } else {
        kvals[0] = key_ptrs[0][phys_r];
      }
    } else {
      for (size_t k = 0; k < ng; ++k) {
        const bool is_null = key_all_null[k] ||
                             (key_has_nulls[k] && key_cols[k]->IsNull(phys_r));
        if (is_null) {
          null_mask |= static_cast<uint8_t>(1U << k);
          kvals[k] = 0;
        } else {
          kvals[k] = key_ptrs[k][phys_r];
        }
      }
    }

    uint32_t gid = CompactState::kEmptyBucket;
    bool grant_exhausted = false;
    bool inserted_new_group = false;
    if (compact_->dense_active && ng == 1) {
      bool in_domain = false;
      gid = compact_->DenseFind(kvals[0], null_mask, &in_domain);
      if (gid == CompactState::kEmptyBucket) {
        inserted_new_group = true;
        if (in_domain) {
          bool reserved =
              !grant_cache_.has_value() || grant_cache_->Reserve(group_cost);
          size_t charged_delta = group_cost;
          if ((!reserved || would_exceed_with_delta(group_cost)) &&
              !compact_->Empty()) {
            if (reserved && grant_cache_.has_value()) {
              grant_cache_->Release(group_cost);
            }
            RETURN_IF_FAIL(EnsurePartitioner(ctx));
            RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
            restore_latched_types();
            const size_t fresh_delta = SaturatingAddBytes(
                group_cost, compact_->NextRehashDeltaBytes());
            reserved =
                !grant_cache_.has_value() || grant_cache_->Reserve(fresh_delta);
            charged_delta = fresh_delta;
            bool inserted = false;
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  gid = compact_->FindOrInsert(kvals.data(), null_mask,
                                               &inserted);
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && grant_cache_.has_value()) {
                    grant_cache_->Release(charged_delta);
                  }
                }));
          } else {
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  gid = compact_->DenseInsertInDomain(kvals[0], null_mask);
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && grant_cache_.has_value()) {
                    grant_cache_->Release(charged_delta);
                  }
                }));
          }
          grant_exhausted = !reserved;
          ChargeMemBytes(charged_delta);
          if (!spilled_) {
            ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          }
        } else {
          const size_t hash_bytes =
              CompactState::HashCapacityForGroups(compact_->num_groups + 1) *
              sizeof(uint32_t);
          const size_t dense_bytes =
              compact_->dense_gids.size() * sizeof(uint32_t);
          const size_t gross_add = SaturatingAddBytes(group_cost, hash_bytes);
          const size_t net_add =
              gross_add > dense_bytes ? (gross_add - dense_bytes) : 0;
          bool reserved = !grant_cache_.has_value() || net_add == 0 ||
                          grant_cache_->Reserve(net_add);
          if ((!reserved || would_exceed_with_delta(net_add)) &&
              !compact_->Empty()) {
            if (reserved && net_add > 0 && grant_cache_.has_value()) {
              grant_cache_->Release(net_add);
            }
            RETURN_IF_FAIL(EnsurePartitioner(ctx));
            RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
            restore_latched_types();
            const size_t fresh_delta = SaturatingAddBytes(
                group_cost, compact_->NextRehashDeltaBytes());
            reserved =
                !grant_cache_.has_value() || grant_cache_->Reserve(fresh_delta);
            grant_exhausted = !reserved;
            bool inserted = false;
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  gid = compact_->FindOrInsert(kvals.data(), null_mask,
                                               &inserted);
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && grant_cache_.has_value()) {
                    grant_cache_->Release(fresh_delta);
                  }
                }));
            ChargeMemBytes(fresh_delta);
          } else {
            grant_exhausted = !reserved;
            bool inserted = false;
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  compact_->DemoteDenseToHash(/*extra_reserve=*/1);
                  gid = compact_->FindOrInsert(kvals.data(), null_mask,
                                               &inserted);
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && net_add > 0 && grant_cache_.has_value()) {
                    grant_cache_->Release(net_add);
                  }
                }));
            if (gross_add >= dense_bytes) {
              ChargeMemBytes(net_add);
            } else {
              const size_t excess = dense_bytes - gross_add;
              ReleaseMemBytes(std::min(mem_bytes_, excess));
              if (grant_cache_.has_value()) {
                grant_cache_->Release(excess);
              }
            }
          }
          if (!spilled_) {
            ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          }
        }
      }
    } else {
      const uint64_t khash = CompactState::MixKey(kvals.data(), null_mask, ng);
      gid = compact_->FindWithHash(kvals.data(), null_mask, khash);
      if (gid == CompactState::kEmptyBucket) {
        const size_t rehash_delta = compact_->NextRehashDeltaBytes();
        const size_t insert_delta =
            SaturatingAddBytes(group_cost, rehash_delta);
        bool reserved =
            !grant_cache_.has_value() || grant_cache_->Reserve(insert_delta);
        size_t charged_delta = insert_delta;
        if ((!reserved || would_exceed_with_delta(insert_delta)) &&
            !compact_->Empty()) {
          if (reserved && grant_cache_.has_value()) {
            grant_cache_->Release(insert_delta);
          }
          RETURN_IF_FAIL(EnsurePartitioner(ctx));
          RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
          restore_latched_types();
          const size_t fresh_delta =
              SaturatingAddBytes(group_cost, compact_->NextRehashDeltaBytes());
          reserved =
              !grant_cache_.has_value() || grant_cache_->Reserve(fresh_delta);
          charged_delta = fresh_delta;
        }
        grant_exhausted = !reserved;
        bool inserted = false;
        RETURN_IF_FAIL(RunAllocSafeWithRollback(
            [&]() -> Status {
              gid = compact_->FindOrInsertWithHash(kvals.data(), null_mask,
                                                   khash, &inserted);
              return Status::kSuccess;
            },
            [&]() {
              if (reserved && grant_cache_.has_value()) {
                grant_cache_->Release(charged_delta);
              }
            }));
        inserted_new_group = inserted;
        ChargeMemBytes(charged_delta);
        if (!spilled_) {
          ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
        }
      }
    }

    CompactState::CompactAggSlot* row_slots = &compact_->slots[gid * na];
    uint8_t* row_meta = &compact_->slot_meta[gid * na];
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) {
        continue;
      }
      const CompactAggInputView& av = compact_agg_views_[a];
      CompactState::CompactAggSlot& slot = row_slots[a];
      uint8_t& meta = row_meta[a];
      if (av.is_count_star) {
        slot.count += 1;
        continue;
      }
      const size_t r = av.is_physical_col ? phys_r : logical_r;
      const bool val_null = av.all_null || (av.has_nulls && av.col->IsNull(r));
      if (val_null) {
        continue;
      }
      switch (av.agg_type) {
        case AggregationType::kCount:
          slot.count += 1;
          break;
        case AggregationType::kSum:
          if (av.i64 != nullptr) {
            const int64_t val = av.i64[r];
            if ((meta & CompactState::kKindMask) == CompactState::kKindEmpty) {
              meta = CompactState::kKindInt64;
              slot.i64 = val;
              slot.count = 1;
            } else {
              int64_t next = 0;
              if (__builtin_add_overflow(slot.i64, val, &next)) {
                return StatusError(StatusCode::kIsInfinity,
                                   "integer overflow in SUM");
              }
              slot.i64 = next;
              ++slot.count;
            }
          } else {
            const double val = av.f64[r];
            if (std::isinf(val)) {
              meta |= CompactState::kFlagInfSeen;
            }
            if ((meta & CompactState::kKindMask) == CompactState::kKindEmpty) {
              meta = (meta & CompactState::kFlagInfSeen) |
                     CompactState::kKindDouble;
              slot.f64 = val;
              slot.count = 1;
            } else {
              slot.f64 += val;
              ++slot.count;
            }
          }
          break;
        case AggregationType::kAvg: {
          const double val =
              (av.f64 != nullptr) ? av.f64[r] : static_cast<double>(av.i64[r]);
          if (slot.count == 0) {
            meta = CompactState::kKindDouble;
            slot.f64 = val;
            slot.count = 1;
          } else {
            slot.f64 += val;
            ++slot.count;
          }
          break;
        }
        case AggregationType::kMin:
        case AggregationType::kMax: {
          const bool is_min = (av.agg_type == AggregationType::kMin);
          if (av.i64 != nullptr) {
            const int64_t val = av.i64[r];
            const uint8_t kind = (av.col_type == ValueType::kDate)
                                     ? CompactState::kKindDate
                                     : CompactState::kKindInt64;
            if ((meta & CompactState::kKindMask) == CompactState::kKindEmpty) {
              meta = kind;
              slot.i64 = val;
              slot.count = 1;
            } else {
              if (is_min ? (val < slot.i64) : (val > slot.i64)) {
                slot.i64 = val;
              }
              ++slot.count;
            }
          } else {
            const double val = av.f64[r];
            if (std::isnan(val)) {
              meta = CompactState::kKindNan;
              ++slot.count;
            } else if ((meta & CompactState::kKindMask) ==
                       CompactState::kKindEmpty) {
              meta = CompactState::kKindDouble;
              slot.f64 = val;
              slot.count = 1;
            } else if ((meta & CompactState::kKindMask) ==
                       CompactState::kKindDouble) {
              if (is_min ? (val < slot.f64) : (val > slot.f64)) {
                slot.f64 = val;
              }
              ++slot.count;
            } else {
              ++slot.count;
            }
          }
          break;
        }
        default:
          return StatusError(StatusCode::kInvalidArgument,
                             "unsupported compact aggregate op");
      }
    }

    if (inserted_new_group || grant_exhausted) {
      RETURN_IF_FAIL(flush_compact_if_needed(grant_exhausted));
    }
  }
  if (ng == 1) {
    int64_fast_key_rows_ += active_rows;
  }
  *handled = true;
  return Status::kSuccess;
}

Status OocGroupAggSink::Consume(PipelineContext* ctx, size_t worker_id,
                                const DataChunk& input) {
  if (!workers_.empty()) {
    if (input.Empty()) {
      return Status::kSuccess;
    }
    if (worker_id >= workers_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "group agg worker_id out of range");
    }
    if (workers_[worker_id] == nullptr) {
      RETURN_IF_FAIL(EnsureWorkerInitialized(ctx, worker_id));
    }
    return workers_[worker_id]->Consume(ctx, 0, input);
  }
  if (input.Empty()) {
    return Status::kSuccess;
  }
  bool use_selection = false;
  if (input_filter_) {
    if (input_filter_always_false_) {
      const size_t prev_bucket = filtered_input_rows_ >> 12;
      filtered_input_rows_ += input.Size();
      if (filtered_input_rows_ == input.Size() ||
          (filtered_input_rows_ >> 12) != prev_bucket) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      return Status::kSuccess;
    }
    if (!input_filter_always_true_) {
      const size_t n = input.Size();
      input_filter_selected_.clear();
      input_filter_selected_.reserve(n);
      bool used_bytecode = false;
      if (input_filter_bytecode_.has_value() &&
          input.ColumnCount() == input_schema_.ColumnCount()) {
        StatusOr<ColumnVector> batch =
            input_filter_bytecode_->TryEvaluateBatch(input);
        if (batch.HasValue()) {
          used_bytecode = true;
          const ColumnVector& column = batch.Value();
          if (column.Type() == ValueType::kInt64 && !column.IsHeterogeneous() &&
              column.IntegerData().size() == n) {
            const int64_t* bits = column.IntegerData().data();
            if (column.NullBitmap().empty()) {
              for (size_t i = 0; i < n; ++i) {
                if ((i & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                }
                if (bits[i] != 0) {
                  input_filter_selected_.push_back(static_cast<uint32_t>(i));
                }
              }
            } else {
              for (size_t i = 0; i < n; ++i) {
                if ((i & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                }
                if (!column.IsNull(i) && bits[i] != 0) {
                  input_filter_selected_.push_back(static_cast<uint32_t>(i));
                }
              }
            }
          } else {
            for (size_t i = 0; i < n; ++i) {
              if ((i & 4095U) == 0) {
                RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              }
              const Value v = column.ValueAt(i);
              if (!v.IsNull() && v.Truthy()) {
                input_filter_selected_.push_back(static_cast<uint32_t>(i));
              }
            }
          }
        }
      }
      if (!used_bytecode) {
        for (size_t i = 0; i < n; ++i) {
          if ((i & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          ASSIGN_OR_RETURN(
              bool, keep,
              EvaluateHavingOnRow(input_filter_, input_filter_conjuncts_,
                                  input_schema_, input.RowAt(i)));
          if (keep) {
            input_filter_selected_.push_back(static_cast<uint32_t>(i));
          }
        }
      }
      if (input_filter_selected_.empty()) {
        filtered_input_rows_ += n;
        return Status::kSuccess;
      }
      if (input_filter_selected_.size() < n) {
        filtered_input_rows_ += (n - input_filter_selected_.size());
        use_selection = true;
      }
    }
  }
  const size_t active_rows =
      use_selection ? input_filter_selected_.size() : input.Size();
  const size_t prev_input_bucket = total_input_rows_ >> 12;
  const bool check_input_timeout =
      total_input_rows_ == 0 ||
      ((total_input_rows_ + active_rows) >> 12) != prev_input_bucket;
  total_input_rows_ += active_rows;
  if (check_input_timeout) {
    RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
  }
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  if (group_keys_.empty() && all_combinable_) {
    // Ungrouped combinable scalar aggregation (`SELECT SUM(x), COUNT(*) FROM
    // t`): holds 1 accumulator tuple cleanly in O(1) memory.
    if (agg_table_->empty()) {
      RETURN_IF_FAIL(agg_table_->FindOrCreate(Row{}).GetStatus());
    }
    if (aggregates_.empty()) {
      return Status::kSuccess;
    }
    std::vector<uint8_t> handled_mask(aggregates_.size(), 0);
    size_t handled_count = 0;
    if (!use_selection) {
      for (size_t a = 0; a < aggregates_.size(); ++a) {
        if (aggregates_[a] == nullptr) {
          handled_mask[a] = 1;
          ++handled_count;
          continue;
        }
        ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                         agg_table_->StateFor(0, a));
        ASSIGN_OR_RETURN(bool, handled,
                         TryBulkAccumulateUngroupedColumn(
                             aggregates_[a], state, input, input_schema_));
        if (handled) {
          handled_mask[a] = 1;
          ++handled_count;
        }
      }
      if (handled_count == aggregates_.size()) {
        return Status::kSuccess;
      }
      for (size_t r = 0; r < input.Size(); ++r) {
        if (r > 0 && (r & 4095U) == 0) {
          RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
        }
        RETURN_IF_FAIL(agg_table_->AccumulateExcludingMask(0, input.RowAt(r),
                                                           handled_mask));
      }
      return Status::kSuccess;
    }
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) {
        handled_mask[a] = 1;
        ++handled_count;
        continue;
      }
      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                       agg_table_->StateFor(0, a));
      if (state->IsDone()) {
        handled_mask[a] = 1;
        ++handled_count;
        continue;
      }
      if (agg_direct_slots_[a].is_count_star) {
        state->count += static_cast<int64_t>(active_rows);
        handled_mask[a] = 1;
        ++handled_count;
        continue;
      }
      if (!input.HasSelection() &&
          agg_direct_slots_[a].child_slot.has_value() &&
          *agg_direct_slots_[a].child_slot < input.ColumnCount() &&
          input.ColumnAt(*agg_direct_slots_[a].child_slot).Size() ==
              input.Size()) {
        ASSIGN_OR_RETURN(bool, handled,
                         TryBulkAccumulateUngroupedColumn(
                             aggregates_[a], state, input, input_schema_,
                             input_filter_selected_));
        if (!handled) {
          const ColumnVector& col =
              input.ColumnAt(*agg_direct_slots_[a].child_slot);
          size_t sel_iter = 0;
          for (const uint32_t r : input_filter_selected_) {
            if (sel_iter > 0 && (sel_iter & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            ++sel_iter;
            RETURN_IF_FAIL(
                AccumulateDirectColumnCell(aggregates_[a], state, col, r));
          }
        }
        handled_mask[a] = 1;
        ++handled_count;
      }
    }
    if (handled_count == aggregates_.size()) {
      return Status::kSuccess;
    }
    size_t sel_iter = 0;
    for (const uint32_t r : input_filter_selected_) {
      if (sel_iter > 0 && (sel_iter & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      ++sel_iter;
      RETURN_IF_FAIL(
          agg_table_->AccumulateExcludingMask(0, input.RowAt(r), handled_mask));
    }
    return Status::kSuccess;
  }

  if (all_combinable_) {
    if (compact_active_) {
      bool handled = false;
      RETURN_IF_FAIL(TryConsumeCompactChunk(
          ctx, input, active_rows, use_selection, always_spill, &handled));
      if (handled) {
        return Status::kSuccess;
      }
    }
    if (flushed_groups_ > 0) {
      RETURN_IF_FAIL(FlushPartialTableToPartitioner());
    }
    if (!spilled_ && always_spill) {
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      RETURN_IF_FAIL(FlushPartialTableToPartitioner());
    }

    const size_t pre_agg_cap =
        spilled_
            ? (budget_bytes_ > 0 ? std::max<size_t>(16384, budget_bytes_ / 4)
                                 : (2ULL << 20))
            : budget_bytes_;

    auto would_exceed_for = [&](size_t extra_delta) -> bool {
      if (agg_table_->size() < 2) {
        return false;
      }
      if (shared_mem_counter_ != nullptr) {
        if (parent_budget_bytes_ == 0) {
          return false;
        }
        if (spilled_) {
          const size_t worker_spill_cap =
              std::max<size_t>(size_t{8} << 10, budget_bytes_);
          return WillAddExceed(mem_bytes_, extra_delta, worker_spill_cap);
        }
        const size_t min_worker_flush =
            std::max<size_t>(size_t{4} << 10, budget_bytes_ / 2);
        if (SaturatingAddBytes(mem_bytes_, extra_delta) < min_worker_flush) {
          return false;
        }
        return WillAddExceed(ReadSharedMemBytes(), extra_delta,
                             parent_budget_bytes_);
      }
      return WillAddExceed(mem_bytes_, extra_delta, pre_agg_cap);
    };

    auto flush_if_needed = [&](bool grant_exhausted) -> Status {
      const bool cap_exceeded = would_exceed_for(0);
      const bool grant_flush = grant_exhausted && !agg_table_->empty();
      if (!cap_exceeded && !grant_flush) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      return FlushPartialTableToPartitioner();
    };

    if (int64_key_index_active_ && group_keys_.size() == 1 &&
        group_key_slots_[0].has_value()) {
      const slot_t key_slot = *group_key_slots_[0];
      bool use_fast_int64 = false;
      if (key_slot < input.ColumnCount()) {
        const ColumnVector& key_col = input.ColumnAt(key_slot);
        const ValueType col_type = key_col.Type();
        const bool col_is_int_like =
            (col_type == ValueType::kInt64 || col_type == ValueType::kDate);
        const bool col_unsigned =
            (col_type == ValueType::kInt64 && key_col.IsUnsigned());
        const bool type_compatible =
            (col_type == ValueType::kNull) ||
            (col_is_int_like && key_col.IntegerData().size() >= input.Size() &&
             (int64_key_type_ == ValueType::kNull ||
              (col_type == int64_key_type_ &&
               col_unsigned == int64_key_is_unsigned_)));
        use_fast_int64 = !key_col.IsHeterogeneous() &&
                         key_col.Size() == input.Size() && type_compatible;
      }
      if (!use_fast_int64) {
        int64_key_index_active_ = false;
        ResetInt64KeyIndex();
      } else {
        const ColumnVector& key_col = input.ColumnAt(key_slot);
        const ValueType col_type = key_col.Type();
        const bool col_unsigned =
            (col_type == ValueType::kInt64 && key_col.IsUnsigned());
        if (int64_key_type_ == ValueType::kNull &&
            col_type != ValueType::kNull) {
          int64_key_type_ = col_type;
          int64_key_is_unsigned_ = col_unsigned;
        }
        bool direct_aggs_ready = all_aggregates_direct_;
        if (direct_aggs_ready) {
          for (size_t a = 0; a < aggregates_.size(); ++a) {
            if (aggregates_[a] == nullptr ||
                agg_direct_slots_[a].is_count_star) {
              continue;
            }
            if (!agg_direct_slots_[a].child_slot.has_value() ||
                *agg_direct_slots_[a].child_slot >= input.ColumnCount() ||
                input.ColumnAt(*agg_direct_slots_[a].child_slot).Size() !=
                    input.Size()) {
              direct_aggs_ready = false;
              break;
            }
          }
        }
        const bool all_null_keys = (col_type == ValueType::kNull);
        const bool key_has_nulls = all_null_keys || HasAnyNullInColumn(key_col);
        const int64_t* key_data =
            all_null_keys ? nullptr : key_col.IntegerData().data();
        std::vector<Value> key_scratch(1);
        for (size_t idx = 0; idx < active_rows; ++idx) {
          if (idx > 0 && (idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          const size_t r =
              use_selection ? static_cast<size_t>(input_filter_selected_[idx])
                            : idx;
          const bool is_null_key =
              all_null_keys || (key_has_nulls && key_col.IsNull(r));
          size_t gid = 0;
          bool grant_exhausted = false;
          bool inserted_new_group = false;
          if (is_null_key) {
            if (int64_null_group_id_.has_value()) {
              gid = *int64_null_group_id_;
            } else {
              inserted_new_group = true;
              key_scratch[0] = Value();
              const size_t est_cost =
                  EstimateValueMemoryBytes(key_scratch[0]) + 32 +
                  (aggregates_.size() *
                   (sizeof(relational_detail::AggregateAccumulator) + 16)) +
                  80;
              bool reserved =
                  !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
              if ((!reserved || would_exceed_for(est_cost)) &&
                  !agg_table_->empty()) {
                if (reserved && grant_cache_.has_value()) {
                  grant_cache_->Release(est_cost);
                }
                RETURN_IF_FAIL(EnsurePartitioner(ctx));
                RETURN_IF_FAIL(FlushPartialTableToPartitioner());
                if (col_type != ValueType::kNull) {
                  int64_key_type_ = col_type;
                  int64_key_is_unsigned_ = col_unsigned;
                }
                reserved = !grant_cache_.has_value() ||
                           grant_cache_->Reserve(est_cost);
              }
              grant_exhausted = !reserved;
              size_t created_gid = 0;
              RETURN_IF_FAIL(RunAllocSafeWithRollback(
                  [&]() -> Status {
                    ASSIGN_OR_RETURN(size_t, g,
                                     agg_table_->FindOrCreate(key_scratch));
                    created_gid = g;
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (reserved && grant_cache_.has_value()) {
                      grant_cache_->Release(est_cost);
                    }
                  }));
              gid = created_gid;
              int64_null_group_id_ = gid;
              ChargeMemBytes(est_cost);
              if (!spilled_) {
                ObserveBatchedPeakMemory(mem_bytes_,
                                         &last_reported_peak_bytes_);
              }
            }
          } else {
            const int64_t raw_key = key_data[r];
            const uint32_t existing_gid = int64_group_index_.Find(raw_key);
            if (existing_gid != FlatInt64GroupMap::kEmpty) {
              gid = existing_gid;
            } else {
              inserted_new_group = true;
              key_scratch[0] =
                  (col_type == ValueType::kDate)
                      ? Value::DateFromDays(raw_key)
                      : (col_unsigned ? Value(raw_key).WithUnsigned()
                                      : Value(raw_key));
              const size_t base_group_cost =
                  EstimateValueMemoryBytes(key_scratch[0]) + 32 +
                  (aggregates_.size() *
                   (sizeof(relational_detail::AggregateAccumulator) + 16)) +
                  80;
              size_t rehash_delta = int64_group_index_.NextRehashDeltaBytes();
              size_t insert_delta =
                  SaturatingAddBytes(base_group_cost, rehash_delta);
              bool reserved = !grant_cache_.has_value() ||
                              grant_cache_->Reserve(insert_delta);
              if ((!reserved || would_exceed_for(insert_delta)) &&
                  !agg_table_->empty()) {
                if (reserved && grant_cache_.has_value()) {
                  grant_cache_->Release(insert_delta);
                }
                RETURN_IF_FAIL(EnsurePartitioner(ctx));
                RETURN_IF_FAIL(FlushPartialTableToPartitioner());
                if (col_type != ValueType::kNull) {
                  int64_key_type_ = col_type;
                  int64_key_is_unsigned_ = col_unsigned;
                }
                rehash_delta = int64_group_index_.NextRehashDeltaBytes();
                insert_delta =
                    SaturatingAddBytes(base_group_cost, rehash_delta);
                reserved = !grant_cache_.has_value() ||
                           grant_cache_->Reserve(insert_delta);
              }
              grant_exhausted = !reserved;
              size_t created_gid = 0;
              RETURN_IF_FAIL(RunAllocSafeWithRollback(
                  [&]() -> Status {
                    ASSIGN_OR_RETURN(size_t, g,
                                     agg_table_->FindOrCreate(key_scratch));
                    int64_group_index_.Insert(raw_key,
                                              static_cast<uint32_t>(g));
                    created_gid = g;
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (reserved && grant_cache_.has_value()) {
                      grant_cache_->Release(insert_delta);
                    }
                  }));
              gid = created_gid;
              int64_index_bytes_ =
                  SaturatingAddBytes(int64_index_bytes_, rehash_delta);
              ChargeMemBytes(insert_delta);
              if (!spilled_) {
                ObserveBatchedPeakMemory(mem_bytes_,
                                         &last_reported_peak_bytes_);
              }
            }
          }
          if (direct_aggs_ready) {
            for (size_t a = 0; a < aggregates_.size(); ++a) {
              if (aggregates_[a] == nullptr) {
                continue;
              }
              ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, state,
                               agg_table_->StateFor(gid, a));
              if (agg_direct_slots_[a].is_count_star) {
                state->count += 1;
              } else {
                RETURN_IF_FAIL(AccumulateDirectColumnCell(
                    aggregates_[a], state,
                    input.ColumnAt(*agg_direct_slots_[a].child_slot), r));
              }
            }
          } else {
            RETURN_IF_FAIL(agg_table_->Accumulate(gid, input.RowAt(r)));
          }
          ++int64_fast_key_rows_;
          if (inserted_new_group || grant_exhausted) {
            const size_t groups_before_flush = agg_table_->size();
            RETURN_IF_FAIL(flush_if_needed(grant_exhausted));
            if (agg_table_->empty() && groups_before_flush > 0 &&
                col_type != ValueType::kNull) {
              int64_key_type_ = col_type;
              int64_key_is_unsigned_ = col_unsigned;
            }
          }
        }
        return Status::kSuccess;
      }
    }

    Row key;
    for (size_t idx = 0; idx < active_rows; ++idx) {
      if (idx > 0 && (idx & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      const size_t r = use_selection
                           ? static_cast<size_t>(input_filter_selected_[idx])
                           : idx;
      const Row row = input.RowAt(r);
      RETURN_IF_FAIL(ExtractCanonicalGroupKeys(row, &key));
      const size_t est_cost =
          EstimateRowMemoryBytes(key) +
          (aggregates_.size() *
           (sizeof(relational_detail::AggregateAccumulator) + 16)) +
          64;
      bool reserved =
          !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
      if ((!reserved || would_exceed_for(est_cost)) && !agg_table_->empty()) {
        if (reserved && grant_cache_.has_value()) {
          grant_cache_->Release(est_cost);
        }
        RETURN_IF_FAIL(EnsurePartitioner(ctx));
        RETURN_IF_FAIL(FlushPartialTableToPartitioner());
        reserved = !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
      }
      const bool grant_exhausted = !reserved;
      const size_t old_groups = agg_table_->size();
      size_t gid = 0;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            ASSIGN_OR_RETURN(size_t, created_gid,
                             agg_table_->FindOrCreate(key));
            gid = created_gid;
            return Status::kSuccess;
          },
          [&]() {
            if (reserved && grant_cache_.has_value()) {
              grant_cache_->Release(est_cost);
            }
          }));
      const bool inserted = (agg_table_->size() > old_groups);
      if (inserted) {
        ChargeMemBytes(est_cost);
        if (!spilled_) {
          ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
        }
      } else if (reserved && grant_cache_.has_value()) {
        grant_cache_->Release(est_cost);
      }
      RETURN_IF_FAIL(agg_table_->Accumulate(gid, row));
      if (inserted || grant_exhausted) {
        RETURN_IF_FAIL(flush_if_needed(grant_exhausted));
      }
    }
    return Status::kSuccess;
  }

  // Non-combinable grouped aggregates (e.g. COUNT(DISTINCT), STRING_AGG,
  // ARRAY_AGG, STDDEV): buffer raw rows up to budget, spilling into
  // RecursivePartitioner once budget is exceeded.
  if (!spilled_ && always_spill) {
    RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
  }
  for (size_t idx = 0; idx < active_rows; ++idx) {
    if (idx > 0 && (idx & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    const size_t r =
        use_selection ? static_cast<size_t>(input_filter_selected_[idx]) : idx;
    Row row = input.RowAt(r);
    if (spilled_) {
      RETURN_IF_FAIL(partition_key_status_);
      RETURN_IF_FAIL(partitioner_->AddRow(std::move(row)));
      continue;
    }
    const size_t rb = EstimateRowMemoryBytes(row);
    const bool over_budget =
        !raw_rows_.empty() && WillAddExceed(mem_bytes_, rb, budget_bytes_);
    const bool grant_ok = !over_budget && (!grant_cache_.has_value() ||
                                           grant_cache_->Reserve(rb));
    if (over_budget || !grant_ok) {
      RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
      RETURN_IF_FAIL(partition_key_status_);
      RETURN_IF_FAIL(partitioner_->AddRow(std::move(row)));
      continue;
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          raw_rows_.push_back(std::move(row));
          return Status::kSuccess;
        },
        [&]() {
          if (grant_cache_.has_value()) {
            grant_cache_->Release(rb);
          }
        }));
    ChargeMemBytes(rb);
    ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::FinalizeBufferedOutput(
    PipelineContext* ctx, size_t /*live_table_bytes*/, size_t total_groups,
    const std::function<StatusOr<std::optional<Row>>(size_t)>& build_row) {
  std::vector<Row> out_rows;
  std::unique_ptr<SpillableStore> ready_store;
  size_t out_count = 0;
  size_t out_rows_bytes = 0;
  const size_t reserve_groups = output_limit_.has_value()
                                    ? std::min(total_groups, *output_limit_)
                                    : total_groups;
  if (reserve_groups > 0) {
    const size_t cap_hint =
        budget_bytes_ > 0
            ? std::min<size_t>(reserve_groups,
                               std::max<size_t>(64, budget_bytes_ / 64))
            : reserve_groups;
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      out_rows.reserve(cap_hint);
      return Status::kSuccess;
    }));
  }
  for (size_t g = 0; g < total_groups; ++g) {
    if ((g & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    if (output_limit_.has_value() && out_count >= *output_limit_) {
      break;
    }
    ASSIGN_OR_RETURN(std::optional<Row>, maybe_row, build_row(g));
    if (!maybe_row.has_value()) {
      continue;
    }
    Row& row = *maybe_row;
    if (ready_store != nullptr) {
      RETURN_IF_FAIL(ready_store->AppendRow(row));
      ++out_count;
      continue;
    }
    const size_t out_rb = EstimateRowMemoryBytes(row);
    const bool over_out_budget =
        !out_rows.empty() &&
        WillAddExceed(out_rows_bytes, out_rb, budget_bytes_);
    const bool grant_ok = !over_out_budget && (!grant_cache_.has_value() ||
                                               grant_cache_->Reserve(out_rb));
    if ((over_out_budget || !grant_ok) && ctx != nullptr) {
      SpillableStore::Options sopts;
      sopts.spill_store = &ctx->spill_store;
      sopts.memory_budget_bytes = budget_bytes_;
      sopts.grant = &ctx->grant;
      sopts.force_spill = true;
      ready_store = std::make_unique<SpillableStore>(sopts);
      size_t spill_iter = 0;
      for (const Row& rr : out_rows) {
        if ((spill_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
        }
        RETURN_IF_FAIL(ready_store->AppendRow(rr));
      }
      std::vector<Row>().swap(out_rows);
      if (grant_cache_.has_value() && out_rows_bytes > 0) {
        grant_cache_->Release(out_rows_bytes);
      }
      out_rows_bytes = 0;
      RETURN_IF_FAIL(ready_store->AppendRow(row));
      ++out_count;
      continue;
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          out_rows.push_back(std::move(row));
          return Status::kSuccess;
        },
        [&]() {
          if (grant_ok && grant_cache_.has_value()) {
            grant_cache_->Release(out_rb);
          }
        }));
    out_rows_bytes = SaturatingAddBytes(out_rows_bytes, out_rb);
    ++out_count;
  }
  output_groups_ = std::make_shared<std::atomic<size_t>>(out_count);
  finalized_ = true;
  compact_.reset();
  compact_active_ = false;
  agg_table_.reset();
  ResetInt64KeyIndex();
  if (ready_store != nullptr) {
    ResetAllMemBytes();
    RETURN_IF_FAIL(ready_store->Seal());
    RETURN_IF_FAIL(ready_store->ResetCursor());
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    grant_cache_.reset();
    consumer_guard_.reset();
    return std::make_shared<SpillableStoreSource>(std::move(ready_store),
                                                  label_ + "Output");
  }
  const size_t remaining_live_bytes = mem_bytes_;
  if (grant_cache_.has_value() && remaining_live_bytes > 0) {
    grant_cache_->Release(remaining_live_bytes);
  }
  ResetAllMemBytes();
  auto out_guard = std::move(consumer_guard_);
  consumer_guard_.reset();
  auto out_cache = std::move(grant_cache_);
  grant_cache_.reset();
  return std::make_shared<RowVectorSource>(
      std::move(out_rows), label_ + "Output", std::move(out_guard),
      std::move(out_cache));
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::FinalizeParallelOutRows(
    PipelineContext* ctx, std::vector<std::vector<Row>>* part_out_rows) {
  size_t total_out = 0;
  for (const auto& pv : *part_out_rows) {
    total_out += pv.size();
  }
  if (output_limit_.has_value()) {
    total_out = std::min(total_out, *output_limit_);
  }
  std::vector<Row> out_rows;
  std::unique_ptr<SpillableStore> ready_store;
  size_t out_count = 0;
  size_t out_rows_bytes = 0;
  if (total_out > 0) {
    const size_t cap_hint =
        budget_bytes_ > 0
            ? std::min<size_t>(total_out,
                               std::max<size_t>(64, budget_bytes_ / 64))
            : total_out;
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      out_rows.reserve(cap_hint);
      return Status::kSuccess;
    }));
  }
  size_t out_iter = 0;
  for (auto& pv : *part_out_rows) {
    for (Row& r : pv) {
      if ((out_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      }
      if (output_limit_.has_value() && out_count >= *output_limit_) {
        break;
      }
      if (ready_store != nullptr) {
        RETURN_IF_FAIL(ready_store->AppendRow(r));
        ++out_count;
        continue;
      }
      const size_t out_rb = EstimateRowMemoryBytes(r);
      const bool over_budget =
          !out_rows.empty() &&
          WillAddExceed(out_rows_bytes, out_rb, budget_bytes_);
      const bool grant_ok = !over_budget && (!grant_cache_.has_value() ||
                                             grant_cache_->Reserve(out_rb));
      if ((over_budget || !grant_ok) && ctx != nullptr) {
        SpillableStore::Options sopts;
        sopts.spill_store = &ctx->spill_store;
        sopts.memory_budget_bytes = budget_bytes_;
        sopts.grant = &ctx->grant;
        sopts.force_spill = true;
        ready_store = std::make_unique<SpillableStore>(sopts);
        size_t spill_iter = 0;
        for (const Row& rr : out_rows) {
          if ((spill_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
          }
          RETURN_IF_FAIL(ready_store->AppendRow(rr));
        }
        std::vector<Row>().swap(out_rows);
        if (grant_cache_.has_value() && out_rows_bytes > 0) {
          grant_cache_->Release(out_rows_bytes);
        }
        out_rows_bytes = 0;
        RETURN_IF_FAIL(ready_store->AppendRow(r));
        ++out_count;
        continue;
      }
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            out_rows.push_back(std::move(r));
            return Status::kSuccess;
          },
          [&]() {
            if (grant_ok && grant_cache_.has_value()) {
              grant_cache_->Release(out_rb);
            }
          }));
      out_rows_bytes = SaturatingAddBytes(out_rows_bytes, out_rb);
      ++out_count;
    }
    std::vector<Row>().swap(pv);
    if (output_limit_.has_value() && out_count >= *output_limit_) {
      break;
    }
  }
  part_out_rows->clear();
  output_groups_ = std::make_shared<std::atomic<size_t>>(out_count);
  finalized_ = true;
  compact_.reset();
  compact_active_ = false;
  agg_table_.reset();
  ResetInt64KeyIndex();
  ResetAllMemBytes();
  if (ready_store != nullptr) {
    RETURN_IF_FAIL(ready_store->Seal());
    RETURN_IF_FAIL(ready_store->ResetCursor());
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    grant_cache_.reset();
    consumer_guard_.reset();
    return std::make_shared<SpillableStoreSource>(std::move(ready_store),
                                                  label_ + "Output");
  }
  auto out_guard = std::move(consumer_guard_);
  consumer_guard_.reset();
  auto out_cache = std::move(grant_cache_);
  grant_cache_.reset();
  return std::make_shared<RowVectorSource>(
      std::move(out_rows), label_ + "Output", std::move(out_guard),
      std::move(out_cache));
}

StatusOr<std::shared_ptr<PipelineSource>> OocGroupAggSink::Finalize(
    PipelineContext* ctx) {
  FlushBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  // Keeps an adopted worker alive (its `input_schema_` / `aggregates_` vectors
  // are referenced by `agg_table_`) until `agg_table_` is explicitly destroyed.
  std::unique_ptr<OocGroupAggSink> adopted_base_worker;
  const ScopeExit destroy_adopted_table([&]() noexcept {
    if (adopted_base_worker != nullptr) {
      compact_.reset();
      agg_table_.reset();
      adopted_base_worker.reset();
    }
  });
  if (!workers_.empty()) {
    if (!combined_) {
      RETURN_IF_FAIL(Combine(ctx));
    }
    bool any_spilled = false;
    std::vector<size_t> active_indices;
    active_indices.reserve(workers_.size());
    size_t total_partial_groups = 0;
    size_t total_partial_bytes = 0;
    size_t largest_pos = 0;
    size_t largest_groups = 0;
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      auto& w = workers_[wi];
      if (w == nullptr) {
        continue;
      }
      FlushBatchedPeakMemory(w->mem_bytes_, &w->last_reported_peak_bytes_);
      total_input_rows_ += w->total_input_rows_;
      filtered_input_rows_ += w->filtered_input_rows_;
      int64_fast_key_rows_ += w->int64_fast_key_rows_;
      any_spilled |= w->spilled_;
      const size_t w_groups =
          (w->compact_active_ && w->compact_ != nullptr)
              ? w->compact_->Size()
              : (w->agg_table_ != nullptr ? w->agg_table_->size() : 0);
      const bool has_leaves = wi < combined_worker_leaves_.size() &&
                              combined_worker_leaves_[wi].has_value();
      if (w->spilled_ || w_groups > 0 || has_leaves) {
        if (w_groups > largest_groups) {
          largest_groups = w_groups;
          largest_pos = active_indices.size();
        }
        active_indices.push_back(wi);
        total_partial_groups += w_groups;
        total_partial_bytes += w->mem_bytes_;
      } else {
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        w.reset();
      }
    }

    auto ensure_parent_partitioner = [&]() -> Status {
      return EnsurePartitioner(ctx);
    };

    if (!any_spilled) {
      bool all_compact = !active_indices.empty();
      for (const size_t wi : active_indices) {
        if (!workers_[wi]->compact_active_ ||
            workers_[wi]->compact_ == nullptr) {
          all_compact = false;
          break;
        }
      }
      if (!all_compact) {
        for (const size_t wi : active_indices) {
          if (workers_[wi]->compact_active_) {
            RETURN_IF_FAIL(workers_[wi]->DemoteCompactToAggTable());
          }
        }
      }

      if (active_indices.empty()) {
        workers_.clear();
      } else if (all_compact && active_indices.size() == 1) {
        auto& only = workers_[active_indices[0]];
        compact_ = std::move(only->compact_);
        compact_active_ = true;
        mem_bytes_ = only->mem_bytes_;
        last_reported_peak_bytes_ = std::max(last_reported_peak_bytes_,
                                             only->last_reported_peak_bytes_);
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }
        grant_cache_ = std::move(only->grant_cache_);
        only->FlushSharedMemDelta();
        only->shared_mem_counter_ = nullptr;
        only->mem_bytes_ = 0;
        only->compact_active_ = false;
        workers_.clear();
      } else if (active_indices.size() == 1) {
        // Zero-copy single-worker adopt (keep `only` alive in
        // `adopted_base_worker` until `agg_table_` is destroyed).
        auto& only = workers_[active_indices[0]];
        only->ResetInt64KeyIndex();
        agg_table_ = std::move(only->agg_table_);
        compact_active_ = false;
        compact_.reset();
        mem_bytes_ = only->mem_bytes_;
        last_reported_peak_bytes_ = std::max(last_reported_peak_bytes_,
                                             only->last_reported_peak_bytes_);
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }
        grant_cache_ = std::move(only->grant_cache_);
        only->FlushSharedMemDelta();
        only->shared_mem_counter_ = nullptr;
        only->mem_bytes_ = 0;
        adopted_base_worker = std::move(only);
        workers_.clear();
      } else if (all_compact) {
        const bool can_parallel_radix =
            !group_keys_.empty() && total_partial_groups > 4096 &&
            !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
            (budget_bytes_ == 0 || total_partial_bytes <= budget_bytes_) &&
            (!having_predicate_ ||
             !relational_detail::ContainsQuery(having_predicate_));
        if (can_parallel_radix) {
          size_t num_parts = 4;
          const size_t max_parts = std::min<size_t>(active_indices.size(), 32);
          while (num_parts * 2 <= max_parts &&
                 total_partial_groups / (num_parts * 2) >= 256) {
            num_parts *= 2;
          }
          const size_t num_active = active_indices.size();
          const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
          const size_t ng_cols = group_keys_.size();
          struct ScatterEntry {
            uint32_t gid;
            uint64_t hash;
          };
          std::vector<std::vector<std::vector<ScatterEntry>>> buckets(
              num_active, std::vector<std::vector<ScatterEntry>>(num_parts));
          std::vector<Status> scatter_statuses(num_active, Status::kSuccess);
          const Status scatter_st =
              RunParallelTasks(num_active, [&](size_t ai) {
                Transaction::ScopedThreadStatementDeadline deadline_guard(
                    deadline_ns);
                OocGroupAggSink* w = workers_[active_indices[ai]].get();
                const CompactState& wc = *w->compact_;
                const size_t ng = wc.Size();
                auto& wb = buckets[ai];
                const size_t est_per_part = (ng / num_parts) + 8;
                for (size_t p = 0; p < num_parts; ++p) {
                  wb[p].reserve(est_per_part);
                }
                for (size_t g = 0; g < ng; ++g) {
                  if ((g & 4095U) == 0) {
                    if (const Status cst = CheckGroupAggCancel(ctx);
                        !cst.ok()) {
                      scatter_statuses[ai] = cst;
                      return;
                    }
                  }
                  const uint64_t h = CompactState::MixKey(
                      &wc.keys[g * ng_cols], wc.key_nulls[g], ng_cols);
                  const size_t p =
                      static_cast<size_t>((h >> 56) & (num_parts - 1));
                  wb[p].push_back(ScatterEntry{static_cast<uint32_t>(g), h});
                }
              });
          RETURN_IF_FAIL(scatter_st);
          for (const Status& st : scatter_statuses) {
            RETURN_IF_FAIL(st);
          }

          const bool use_topk_hint =
              topk_hint_.has_value() && !topk_hint_->keys.empty() &&
              topk_hint_->keep_count <= 16384 && !having_predicate_ &&
              !output_limit_.has_value() &&
              group_keys_.size() + aggregates_.size() ==
                  output_schema_.ColumnCount();

          const bool emit_compact_chunks =
              !having_predicate_ && !output_limit_.has_value() &&
              group_keys_.size() + aggregates_.size() ==
                  output_schema_.ColumnCount();
          if (emit_compact_chunks) {
            std::vector<std::vector<DataChunk>> part_out_chunks(num_parts);
            std::vector<size_t> part_group_counts(num_parts, 0);
            std::vector<Status> part_statuses(num_parts, Status::kSuccess);
            const Status merge_st = RunParallelTasks(num_parts, [&](size_t p) {
              Transaction::ScopedThreadStatementDeadline deadline_guard(
                  deadline_ns);
              OocQueryScope ooc_scope(&ctx->ooc_metrics);
              part_statuses[p] = RunExceptionSafe([&]() -> Status {
                CompactState local_compact(group_keys_.size(),
                                           aggregates_.size());
                size_t max_ai = 0;
                size_t max_len = 0;
                size_t sum_len = 0;
                for (size_t ai = 0; ai < num_active; ++ai) {
                  const size_t sz = buckets[ai][p].size();
                  sum_len += sz;
                  if (sz > max_len) {
                    max_len = sz;
                    max_ai = ai;
                  }
                }
                local_compact.ReserveGroups(
                    std::min<size_t>(sum_len, total_partial_groups));
                size_t step_iter = 0;
                auto merge_worker_slice = [&](size_t ai) -> Status {
                  const CompactState& src =
                      *workers_[active_indices[ai]]->compact_;
                  const auto& entries = buckets[ai][p];
                  for (const ScatterEntry& e : entries) {
                    if ((step_iter++ & 4095U) == 0) {
                      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                    }
                    RETURN_IF_FAIL(local_compact.MergeFromGroupWithHash(
                        src, e.gid, e.hash, aggregates_));
                  }
                  return Status::kSuccess;
                };
                if (max_len > 0) {
                  RETURN_IF_FAIL(merge_worker_slice(max_ai));
                }
                for (size_t ai = 0; ai < num_active; ++ai) {
                  if (ai == max_ai || buckets[ai][p].empty()) {
                    continue;
                  }
                  RETURN_IF_FAIL(merge_worker_slice(ai));
                }
                if (use_topk_hint) {
                  return local_compact.FinishTopKToChunks(
                      ctx, aggregates_, output_schema_, *topk_hint_,
                      &part_out_chunks[p], &part_group_counts[p]);
                }
                return local_compact.FinishToChunks(
                    ctx, aggregates_, output_schema_, std::nullopt,
                    &part_out_chunks[p], &part_group_counts[p]);
              });
            });
            for (auto& w : workers_) {
              if (w != nullptr) {
                if (w->grant_cache_.has_value()) {
                  w->grant_cache_->ReleaseAll();
                }
                w->FlushSharedMemDelta();
                w->shared_mem_counter_ = nullptr;
                w->mem_bytes_ = 0;
                w.reset();
              }
            }
            workers_.clear();
            RETURN_IF_FAIL(merge_st);
            for (const Status& st : part_statuses) {
              RETURN_IF_FAIL(st);
            }
            size_t total_out_groups = 0;
            size_t total_out_chunks = 0;
            for (size_t p = 0; p < num_parts; ++p) {
              total_out_groups += part_group_counts[p];
              total_out_chunks += part_out_chunks[p].size();
            }
            const size_t per_group_chunk_bytes =
                ((group_keys_.size() + aggregates_.size()) *
                 (sizeof(int64_t) + 1));
            const size_t est_out_bytes =
                total_out_groups * per_group_chunk_bytes;
            std::vector<DataChunk> all_chunks;
            all_chunks.reserve(total_out_chunks);
            for (auto& pc : part_out_chunks) {
              for (DataChunk& dc : pc) {
                all_chunks.push_back(std::move(dc));
              }
              std::vector<DataChunk>().swap(pc);
            }
            part_out_chunks.clear();
            const bool over_budget =
                budget_bytes_ > 0 && est_out_bytes > budget_bytes_;
            const bool grant_ok =
                !over_budget &&
                (!grant_cache_.has_value() || est_out_bytes == 0 ||
                 grant_cache_->Reserve(est_out_bytes));
            output_groups_ =
                std::make_shared<std::atomic<size_t>>(total_out_groups);
            finalized_ = true;
            compact_.reset();
            compact_active_ = false;
            agg_table_.reset();
            ResetInt64KeyIndex();
            ResetAllMemBytes();
            if ((!over_budget && grant_ok) || ctx == nullptr) {
              auto out_guard = std::move(consumer_guard_);
              consumer_guard_.reset();
              auto out_cache = std::move(grant_cache_);
              grant_cache_.reset();
              return std::make_shared<ChunkVectorSource>(
                  std::move(all_chunks), label_ + "Output",
                  std::move(out_guard), std::move(out_cache));
            }
            SpillableStore::Options sopts;
            sopts.spill_store = &ctx->spill_store;
            sopts.memory_budget_bytes = budget_bytes_;
            sopts.grant = &ctx->grant;
            sopts.force_spill = true;
            auto ready_store = std::make_unique<SpillableStore>(sopts);
            for (const DataChunk& dc : all_chunks) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
              RETURN_IF_FAIL(ready_store->AppendChunk(dc));
            }
            std::vector<DataChunk>().swap(all_chunks);
            RETURN_IF_FAIL(ready_store->Seal());
            RETURN_IF_FAIL(ready_store->ResetCursor());
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
            }
            grant_cache_.reset();
            consumer_guard_.reset();
            return std::make_shared<SpillableStoreSource>(
                std::move(ready_store), label_ + "Output");
          }

          std::vector<std::vector<Row>> part_out_rows(num_parts);
          std::vector<Status> part_statuses(num_parts, Status::kSuccess);
          const Status merge_st = RunParallelTasks(num_parts, [&](size_t p) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                deadline_ns);
            OocQueryScope ooc_scope(&ctx->ooc_metrics);
            part_statuses[p] = RunExceptionSafe([&]() -> Status {
              CompactState local_compact(group_keys_.size(),
                                         aggregates_.size());
              size_t max_ai = 0;
              size_t max_len = 0;
              size_t sum_len = 0;
              for (size_t ai = 0; ai < num_active; ++ai) {
                const size_t sz = buckets[ai][p].size();
                sum_len += sz;
                if (sz > max_len) {
                  max_len = sz;
                  max_ai = ai;
                }
              }
              local_compact.ReserveGroups(
                  std::min<size_t>(sum_len, total_partial_groups));
              size_t step_iter = 0;
              auto merge_worker_slice = [&](size_t ai) -> Status {
                const CompactState& src =
                    *workers_[active_indices[ai]]->compact_;
                const auto& entries = buckets[ai][p];
                for (const ScatterEntry& e : entries) {
                  if ((step_iter++ & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                  }
                  RETURN_IF_FAIL(local_compact.MergeFromGroupWithHash(
                      src, e.gid, e.hash, aggregates_));
                }
                return Status::kSuccess;
              };
              if (max_len > 0) {
                RETURN_IF_FAIL(merge_worker_slice(max_ai));
              }
              for (size_t ai = 0; ai < num_active; ++ai) {
                if (ai == max_ai || buckets[ai][p].empty()) {
                  continue;
                }
                RETURN_IF_FAIL(merge_worker_slice(ai));
              }
              return local_compact.FinishToRows(
                  ctx, aggregates_, having_predicate_, having_conjuncts_,
                  output_schema_, std::nullopt, &part_out_rows[p]);
            });
          });
          for (auto& w : workers_) {
            if (w != nullptr) {
              if (w->grant_cache_.has_value()) {
                w->grant_cache_->ReleaseAll();
              }
              w->FlushSharedMemDelta();
              w->shared_mem_counter_ = nullptr;
              w->mem_bytes_ = 0;
              w.reset();
            }
          }
          workers_.clear();
          RETURN_IF_FAIL(merge_st);
          for (const Status& st : part_statuses) {
            RETURN_IF_FAIL(st);
          }
          return FinalizeParallelOutRows(ctx, &part_out_rows);
        }

        const size_t base_wi = active_indices[largest_pos];
        {
          auto& base = workers_[base_wi];
          compact_ = std::move(base->compact_);
          compact_active_ = true;
          mem_bytes_ = base->mem_bytes_;
          last_reported_peak_bytes_ = std::max(last_reported_peak_bytes_,
                                               base->last_reported_peak_bytes_);
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
          grant_cache_ = std::move(base->grant_cache_);
          base->FlushSharedMemDelta();
          base->shared_mem_counter_ = nullptr;
          base->mem_bytes_ = 0;
          base->compact_active_ = false;
          base.reset();
        }
        const size_t group_cost = compact_->GroupCostBytes();
        for (size_t ai = 0; ai < active_indices.size(); ++ai) {
          if (ai == largest_pos) {
            continue;
          }
          auto& w = workers_[active_indices[ai]];
          if (w->grant_cache_.has_value()) {
            w->grant_cache_->ReleaseAll();
          }
          if (w->compact_ == nullptr || w->compact_->Empty()) {
            w->FlushSharedMemDelta();
            w->shared_mem_counter_ = nullptr;
            w->mem_bytes_ = 0;
            w.reset();
            continue;
          }
          if (spilled_) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
            w->FlushSharedMemDelta();
            w->shared_mem_counter_ = nullptr;
            w.reset();
            continue;
          }
          size_t compact_iter = 0;
          for (size_t g = 0; g < w->compact_->Size(); ++g) {
            if ((compact_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            if (spilled_) {
              // Flush remaining groups [g..Size) of w directly.
              const size_t gcnt = w->compact_->ng;
              const size_t na = w->compact_->na;
              std::string blob;
              for (size_t rg = g; rg < w->compact_->Size(); ++rg) {
                if (((rg - g) & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                }
                std::vector<Value> packed;
                packed.reserve(gcnt + na);
                for (size_t k = 0; k < gcnt; ++k) {
                  packed.push_back(w->compact_->KeyValueAt(rg, k));
                }
                for (size_t a = 0; a < na; ++a) {
                  if (aggregates_[a] == nullptr) {
                    packed.emplace_back();
                    continue;
                  }
                  blob.clear();
                  RETURN_IF_FAIL(CompactState::SerializeSlotPartial(
                      aggregates_[a], w->compact_->slots[rg * na + a],
                      w->compact_->slot_meta[rg * na + a], &blob));
                  packed.emplace_back(std::move(blob));
                }
                RETURN_IF_FAIL(partitioner_->AddRow(Row(std::move(packed))));
              }
              break;
            }
            const bool was_dense = compact_->dense_active;
            bool inserted = false;
            RETURN_IF_FAIL(compact_->MergeFromGroup(*w->compact_, g,
                                                    aggregates_, &inserted));
            if (was_dense && !compact_->dense_active) {
              const size_t hash_bytes =
                  compact_->buckets.size() * sizeof(uint32_t);
              if (hash_bytes > CompactState::kDenseTableBytes) {
                const size_t diff = hash_bytes - CompactState::kDenseTableBytes;
                mem_bytes_ += diff;
                if (grant_cache_.has_value()) {
                  (void)grant_cache_->Reserve(diff);
                }
              } else {
                const size_t diff = CompactState::kDenseTableBytes - hash_bytes;
                mem_bytes_ -= std::min(mem_bytes_, diff);
                if (grant_cache_.has_value()) {
                  grant_cache_->Release(diff);
                }
              }
            }
            if (inserted) {
              mem_bytes_ += group_cost;
              ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
              const bool grant_exhausted = grant_cache_.has_value() &&
                                           !grant_cache_->Reserve(group_cost);
              if ((budget_bytes_ > 0 && mem_bytes_ > budget_bytes_ &&
                   compact_->Size() >= 2) ||
                  grant_exhausted) {
                RETURN_IF_FAIL(ensure_parent_partitioner());
                RETURN_IF_FAIL(FlushPartialTableToPartitioner());
              }
            }
          }
          w->FlushSharedMemDelta();
          w->shared_mem_counter_ = nullptr;
          w->mem_bytes_ = 0;
          w.reset();
        }
        workers_.clear();
      } else {
        const bool can_parallel_radix =
            !group_keys_.empty() && total_partial_groups > 4096 &&
            !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
            (budget_bytes_ == 0 || total_partial_bytes <= budget_bytes_) &&
            (!having_predicate_ ||
             !relational_detail::ContainsQuery(having_predicate_));
        if (can_parallel_radix) {
          // Parallel radix-partitioned merge + finish (`PIPE-03`, `OOC-10`).
          size_t num_parts = 4;
          const size_t max_parts = std::min<size_t>(active_indices.size(), 32);
          while (num_parts * 2 <= max_parts &&
                 total_partial_groups / (num_parts * 2) >= 256) {
            num_parts *= 2;
          }
          const size_t num_active = active_indices.size();
          const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();

          // Phase A: each active worker radix-buckets its own partial group
          // IDs.
          std::vector<std::vector<std::vector<uint32_t>>> buckets(
              num_active, std::vector<std::vector<uint32_t>>(num_parts));
          std::vector<Status> scatter_statuses(num_active, Status::kSuccess);
          const Status scatter_st =
              RunParallelTasks(num_active, [&](size_t ai) {
                Transaction::ScopedThreadStatementDeadline deadline_guard(
                    deadline_ns);
                OocGroupAggSink* w = workers_[active_indices[ai]].get();
                const size_t ng = w->agg_table_->size();
                auto& wb = buckets[ai];
                const size_t est_per_part = (ng / num_parts) + 8;
                for (size_t p = 0; p < num_parts; ++p) {
                  wb[p].reserve(est_per_part);
                }
                for (size_t g = 0; g < ng; ++g) {
                  if ((g & 4095U) == 0) {
                    if (const Status cst = CheckGroupAggCancel(ctx);
                        !cst.ok()) {
                      scatter_statuses[ai] = cst;
                      return;
                    }
                  }
                  const size_t p = static_cast<size_t>(
                      HashGroupKeyForPartition(w->agg_table_->Key(g)) &
                      (num_parts - 1));
                  wb[p].push_back(static_cast<uint32_t>(g));
                }
              });
          RETURN_IF_FAIL(scatter_st);
          for (const Status& st : scatter_statuses) {
            RETURN_IF_FAIL(st);
          }

          // Check whether all active workers share a homogeneous single-INT64
          // or single-DATE key layout for O(1) int64 merge lookup.
          bool single_int64_homog = (group_keys_.size() == 1);
          ValueType homog_type = ValueType::kNull;
          bool homog_unsigned = false;
          for (const size_t wi : active_indices) {
            const OocGroupAggSink* w = workers_[wi].get();
            if (!w->int64_key_index_active_ ||
                (w->int64_key_type_ != ValueType::kInt64 &&
                 w->int64_key_type_ != ValueType::kDate)) {
              single_int64_homog = false;
              break;
            }
            if (homog_type == ValueType::kNull) {
              homog_type = w->int64_key_type_;
              homog_unsigned = w->int64_key_is_unsigned_;
            } else if (homog_type != w->int64_key_type_ ||
                       homog_unsigned != w->int64_key_is_unsigned_) {
              single_int64_homog = false;
              break;
            }
          }

          // Phase B: each partition merges its disjoint slice directly in C++
          // (no serialization!) and finishes output rows in parallel.
          std::vector<std::vector<Row>> part_out_rows(num_parts);
          std::vector<Status> part_statuses(num_parts, Status::kSuccess);
          const Status merge_st = RunParallelTasks(num_parts, [&](size_t p) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                deadline_ns);
            OocQueryScope ooc_scope(&ctx->ooc_metrics);
            part_statuses[p] = RunExceptionSafe([&]() -> Status {
              PipelineGroupTable local_table(&input_schema_, &aggregates_);
              FlatInt64GroupMap local_int_idx;
              std::optional<size_t> local_null_gid;
              if (single_int64_homog) {
                size_t est_groups = 0;
                for (size_t ai = 0; ai < num_active; ++ai) {
                  est_groups = std::max(est_groups, buckets[ai][p].size());
                }
                local_int_idx.Reserve(est_groups);
              }
              std::string fallback_blob;
              size_t step_iter = 0;
              for (size_t ai = 0; ai < num_active; ++ai) {
                OocGroupAggSink* w = workers_[active_indices[ai]].get();
                const auto& gids = buckets[ai][p];
                for (const uint32_t g : gids) {
                  if ((step_iter++ & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                  }
                  const Row& key = w->agg_table_->Key(g);
                  size_t dst_gid = 0;
                  if (single_int64_homog && key.Count() == 1) {
                    const Value& kv_val = key[0];
                    if (kv_val.IsNull()) {
                      if (local_null_gid.has_value()) {
                        dst_gid = *local_null_gid;
                      } else {
                        ASSIGN_OR_RETURN(size_t, created_gid,
                                         local_table.FindOrCreate(key));
                        dst_gid = created_gid;
                        local_null_gid = dst_gid;
                      }
                    } else if (kv_val.type == homog_type &&
                               kv_val.IsUnsigned() == homog_unsigned) {
                      const int64_t kv = kv_val.value.int_value;
                      const uint32_t found_gid = local_int_idx.Find(kv);
                      if (found_gid != FlatInt64GroupMap::kEmpty) {
                        dst_gid = found_gid;
                      } else {
                        ASSIGN_OR_RETURN(size_t, created_gid,
                                         local_table.FindOrCreate(key));
                        dst_gid = created_gid;
                        local_int_idx.Insert(kv,
                                             static_cast<uint32_t>(dst_gid));
                      }
                    } else {
                      ASSIGN_OR_RETURN(size_t, created_gid,
                                       local_table.FindOrCreate(key));
                      dst_gid = created_gid;
                    }
                  } else {
                    ASSIGN_OR_RETURN(size_t, created_gid,
                                     local_table.FindOrCreate(key));
                    dst_gid = created_gid;
                  }
                  for (size_t a = 0; a < aggregates_.size(); ++a) {
                    if (aggregates_[a] == nullptr) {
                      continue;
                    }
                    ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*,
                                     src_st, w->agg_table_->StateFor(g, a));
                    ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*,
                                     dst_st, local_table.StateFor(dst_gid, a));
                    RETURN_IF_FAIL(MergeAccumulatorDirect(
                        dst_st, *src_st, shapes_[a], &fallback_blob));
                  }
                }
              }
              const size_t lg = local_table.size();
              auto& out_vec = part_out_rows[p];
              out_vec.reserve(lg);
              for (size_t g = 0; g < lg; ++g) {
                if ((g & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                }
                ASSIGN_OR_RETURN(Row, finished, local_table.Finish(g));
                if (having_predicate_) {
                  ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
                  if (!keep) {
                    continue;
                  }
                }
                out_vec.push_back(std::move(finished));
              }
              return Status::kSuccess;
            });
          });
          for (auto& w : workers_) {
            if (w != nullptr) {
              if (w->grant_cache_.has_value()) {
                w->grant_cache_->ReleaseAll();
              }
              w.reset();
            }
          }
          workers_.clear();
          RETURN_IF_FAIL(merge_st);
          for (const Status& st : part_statuses) {
            RETURN_IF_FAIL(st);
          }
          return FinalizeParallelOutRows(ctx, &part_out_rows);
        }

        // Low-cardinality / tight-budget direct C++ merge (adopt largest
        // worker zero-copy, merge remaining workers directly without
        // serialization).
        const size_t base_wi = active_indices[largest_pos];
        {
          auto& base = workers_[base_wi];
          base->ResetInt64KeyIndex();
          agg_table_ = std::move(base->agg_table_);
          compact_active_ = false;
          compact_.reset();
          mem_bytes_ = base->mem_bytes_;
          last_reported_peak_bytes_ = std::max(last_reported_peak_bytes_,
                                               base->last_reported_peak_bytes_);
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
          grant_cache_ = std::move(base->grant_cache_);
          base->FlushSharedMemDelta();
          base->shared_mem_counter_ = nullptr;
          base->mem_bytes_ = 0;
          adopted_base_worker = std::move(base);
        }
        std::string blob;
        for (size_t ai = 0; ai < active_indices.size(); ++ai) {
          if (ai == largest_pos) {
            continue;
          }
          auto& w = workers_[active_indices[ai]];
          if (w->grant_cache_.has_value()) {
            w->grant_cache_->ReleaseAll();
          }
          if (w->agg_table_ == nullptr || w->agg_table_->empty()) {
            w.reset();
            continue;
          }
          if (spilled_) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
            w.reset();
            continue;
          }
          for (size_t g = 0; g < w->agg_table_->size(); ++g) {
            if ((g & 4095U) == 0) {
              RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
            }
            if (spilled_) {
              w->flushed_groups_ = g;
              RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
              break;
            }
            const Row& key = w->agg_table_->Key(g);
            const size_t old_groups = agg_table_->size();
            ASSIGN_OR_RETURN(size_t, dst_gid, agg_table_->FindOrCreate(key));
            const bool inserted = (agg_table_->size() > old_groups);
            for (size_t a = 0; a < aggregates_.size(); ++a) {
              if (aggregates_[a] == nullptr) {
                continue;
              }
              ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, src_st,
                               w->agg_table_->StateFor(g, a));
              ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*, dst_st,
                               agg_table_->StateFor(dst_gid, a));
              RETURN_IF_FAIL(
                  MergeAccumulatorDirect(dst_st, *src_st, shapes_[a], &blob));
            }
            if (inserted) {
              const size_t group_cost =
                  EstimateRowMemoryBytes(key) +
                  (aggregates_.size() *
                   (sizeof(relational_detail::AggregateAccumulator) + 16)) +
                  64;
              mem_bytes_ += group_cost;
              ObserveBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
              const bool grant_exhausted = grant_cache_.has_value() &&
                                           !grant_cache_->Reserve(group_cost);
              if ((budget_bytes_ > 0 && mem_bytes_ > budget_bytes_ &&
                   agg_table_->size() >= 2) ||
                  grant_exhausted) {
                RETURN_IF_FAIL(ensure_parent_partitioner());
                RETURN_IF_FAIL(FlushPartialTableToPartitioner());
              }
            }
          }
          w.reset();
        }
        workers_.clear();
      }
    } else {
      // Spilled multi-worker merge (`PIPE-03`, `OOC-10`): zero-repartition fast
      // path when only one worker produced spilled/pending data, otherwise
      // parallel hash scatter across sharded RecursivePartitioners + parallel
      // leaf Finalize.
      std::vector<size_t> active_spilled;
      active_spilled.reserve(workers_.size());
      for (size_t wi = 0; wi < workers_.size(); ++wi) {
        auto& w = workers_[wi];
        if (w == nullptr) {
          continue;
        }
        const bool has_leaves = wi < combined_worker_leaves_.size() &&
                                combined_worker_leaves_[wi].has_value();
        if (w->spilled_ || w->HasPendingGroups() || has_leaves) {
          active_spilled.push_back(wi);
        } else {
          if (w->grant_cache_.has_value()) {
            w->grant_cache_->ReleaseAll();
          }
          w.reset();
        }
      }

      PartitionLeafSet leaves(&ctx->spill_store);
      if (active_spilled.size() == 1) {
        const size_t wi = active_spilled[0];
        auto& w = workers_[wi];
        if (wi < combined_worker_leaves_.size() &&
            combined_worker_leaves_[wi].has_value() && !w->HasPendingGroups()) {
          leaves = std::move(*combined_worker_leaves_[wi]);
          combined_worker_leaves_[wi].reset();
        } else if (w->spilled_ && w->partitioner_ != nullptr) {
          if (w->HasPendingGroups()) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(w->partitioner_.get()));
          }
          RETURN_IF_FAIL(w->partitioner_->Finalize(&leaves));
          RETURN_IF_FAIL(w->partition_key_status_);
          w->partitioner_.reset();
        } else {
          RETURN_IF_FAIL(w->EnsurePartitioner(ctx));
          if (w->HasPendingGroups()) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(w->partitioner_.get()));
          }
          RETURN_IF_FAIL(w->partitioner_->Finalize(&leaves));
          RETURN_IF_FAIL(w->partition_key_status_);
          w->partitioner_.reset();
        }
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        w.reset();
      } else if (active_spilled.size() >= 2) {
        size_t max_shards =
            std::min<size_t>(16, std::max<size_t>(2, active_spilled.size()));
        if (budget_bytes_ > 0) {
          const size_t min_shard_span =
              std::max<size_t>(size_t{32} << 10, SpillStore::kBlockSize);
          const size_t cap =
              std::max<size_t>(2, budget_bytes_ / min_shard_span);
          max_shards = std::min(max_shards, cap);
        }
        const size_t num_shards =
            std::bit_floor(std::max<size_t>(2, max_shards));
        const size_t shard_budget =
            budget_bytes_ > 0
                ? std::max<size_t>(size_t{16} << 10, budget_bytes_ / num_shards)
                : 0;
        const auto shard_hash_fn = MakePackedPartitionHash(group_keys_.size());

        std::vector<std::unique_ptr<RecursivePartitioner>> shard_parts(
            num_shards);
        std::vector<std::mutex> shard_mu(num_shards);
        for (size_t s = 0; s < num_shards; ++s) {
          RecursivePartitioner::Options sopts;
          sopts.spill_store = &ctx->spill_store;
          sopts.memory_budget_bytes = shard_budget;
          sopts.grant = &ctx->grant;
          sopts.force_spill = true;
          shard_parts[s] =
              std::make_unique<RecursivePartitioner>(sopts, shard_hash_fn);
        }

        const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
        std::vector<Status> scatter_statuses(active_spilled.size(),
                                             Status::kSuccess);
        const Status scatter_st =
            RunParallelTasks(active_spilled.size(), [&](size_t idx) {
              Transaction::ScopedThreadStatementDeadline deadline_guard(
                  deadline_ns);
              OocQueryScope ooc_scope(&ctx->ooc_metrics);
              scatter_statuses[idx] = RunExceptionSafe([&]() -> Status {
                const size_t wi = active_spilled[idx];
                auto& w = workers_[wi];
                std::vector<std::vector<Row>> local_batches(num_shards);
                auto flush_shard = [&](size_t s) -> Status {
                  if (local_batches[s].empty()) {
                    return Status::kSuccess;
                  }
                  std::lock_guard<std::mutex> lock(shard_mu[s]);
                  for (Row& r : local_batches[s]) {
                    RETURN_IF_FAIL(shard_parts[s]->AddRow(std::move(r)));
                  }
                  local_batches[s].clear();
                  return Status::kSuccess;
                };
                auto route_row = [&](Row&& packed) -> Status {
                  const size_t s = static_cast<size_t>(shard_hash_fn(packed)) &
                                   (num_shards - 1);
                  local_batches[s].push_back(std::move(packed));
                  if (local_batches[s].size() >= 64) {
                    return flush_shard(s);
                  }
                  return Status::kSuccess;
                };

                if (w->compact_active_ && w->compact_ != nullptr &&
                    !w->compact_->Empty()) {
                  const size_t gcnt = w->compact_->ng;
                  const size_t na = w->compact_->na;
                  std::string blob;
                  for (size_t g = 0; g < w->compact_->Size(); ++g) {
                    if ((g & 4095U) == 0) {
                      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                    }
                    std::vector<Value> packed;
                    packed.reserve(gcnt + na);
                    for (size_t k = 0; k < gcnt; ++k) {
                      packed.push_back(w->compact_->KeyValueAt(g, k));
                    }
                    for (size_t a = 0; a < na; ++a) {
                      if (aggregates_[a] == nullptr) {
                        packed.emplace_back();
                        continue;
                      }
                      blob.clear();
                      RETURN_IF_FAIL(CompactState::SerializeSlotPartial(
                          aggregates_[a], w->compact_->slots[g * na + a],
                          w->compact_->slot_meta[g * na + a], &blob));
                      packed.emplace_back(std::move(blob));
                    }
                    RETURN_IF_FAIL(route_row(Row(std::move(packed))));
                  }
                  w->compact_->Reset();
                } else if (w->agg_table_ != nullptr &&
                           !w->agg_table_->empty()) {
                  const size_t gcnt = group_keys_.size();
                  std::string blob;
                  for (size_t g = w->flushed_groups_; g < w->agg_table_->size();
                       ++g) {
                    if (((g - w->flushed_groups_) & 4095U) == 0) {
                      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                    }
                    const Row& key = w->agg_table_->Key(g);
                    std::vector<Value> packed;
                    packed.reserve(gcnt + aggregates_.size());
                    for (const Value& kv : key.values_) {
                      packed.push_back(kv);
                    }
                    for (size_t a = 0; a < aggregates_.size(); ++a) {
                      if (aggregates_[a] == nullptr) {
                        packed.emplace_back();
                        continue;
                      }
                      blob.clear();
                      ASSIGN_OR_RETURN(relational_detail::AggregateAccumulator*,
                                       state, w->agg_table_->StateFor(g, a));
                      RETURN_IF_FAIL(state->SerializePartialState(&blob));
                      packed.emplace_back(std::move(blob));
                    }
                    RETURN_IF_FAIL(route_row(Row(std::move(packed))));
                  }
                  w->agg_table_.reset();
                }
                w->ResetInt64KeyIndex();
                w->ResetAllMemBytes();

                auto drain_leaves = [&](PartitionLeafSet* w_leaves) -> Status {
                  size_t leaf_iter = 0;
                  for (size_t li = 0; li < w_leaves->leaves.size(); ++li) {
                    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
                        &ctx->spill_store, w_leaves->leaves[li],
                        [&](Row&& r) -> Status {
                          if ((leaf_iter++ & 4095U) == 0) {
                            RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
                          }
                          return route_row(std::move(r));
                        }));
                    w_leaves->DropLeaf(li);
                  }
                  return Status::kSuccess;
                };

                if (wi < combined_worker_leaves_.size() &&
                    combined_worker_leaves_[wi].has_value()) {
                  RETURN_IF_FAIL(drain_leaves(&*combined_worker_leaves_[wi]));
                  combined_worker_leaves_[wi].reset();
                } else if (w->partitioner_ != nullptr) {
                  PartitionLeafSet w_leaves;
                  RETURN_IF_FAIL(w->partitioner_->Finalize(&w_leaves));
                  RETURN_IF_FAIL(w->partition_key_status_);
                  w->partitioner_.reset();
                  RETURN_IF_FAIL(drain_leaves(&w_leaves));
                }
                for (size_t s = 0; s < num_shards; ++s) {
                  RETURN_IF_FAIL(flush_shard(s));
                }
                if (w->grant_cache_.has_value()) {
                  w->grant_cache_->ReleaseAll();
                }
                w.reset();
                return Status::kSuccess;
              });
            });
        workers_.clear();
        combined_worker_leaves_.clear();
        RETURN_IF_FAIL(scatter_st);
        for (const Status& st : scatter_statuses) {
          RETURN_IF_FAIL(st);
        }

        std::vector<PartitionLeafSet> shard_leaves;
        shard_leaves.reserve(num_shards);
        for (size_t s = 0; s < num_shards; ++s) {
          shard_leaves.emplace_back(&ctx->spill_store);
        }
        std::vector<Status> fin_statuses(num_shards, Status::kSuccess);
        const Status fin_st = RunParallelTasks(num_shards, [&](size_t s) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              deadline_ns);
          OocQueryScope ooc_scope(&ctx->ooc_metrics);
          fin_statuses[s] = RunExceptionSafe([&]() -> Status {
            RETURN_IF_FAIL(shard_parts[s]->Finalize(&shard_leaves[s]));
            shard_parts[s].reset();
            return Status::kSuccess;
          });
        });
        RETURN_IF_FAIL(fin_st);
        for (const Status& st : fin_statuses) {
          RETURN_IF_FAIL(st);
        }
        for (size_t s = 0; s < num_shards; ++s) {
          for (PartitionLeaf& leaf : shard_leaves[s].leaves) {
            leaves.leaves.push_back(std::move(leaf));
          }
          shard_leaves[s].leaves.clear();
        }
      }

      workers_.clear();
      combined_worker_leaves_.clear();
      compact_.reset();
      compact_active_ = false;
      agg_table_.reset();
      ResetInt64KeyIndex();
      ResetAllMemBytes();
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      auto leaf_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
      output_groups_ = std::make_shared<std::atomic<size_t>>(
          leaves.leaves.empty() ? size_t{0} : kDeferredGroupCount);
      finalized_ = true;

      return std::make_shared<GroupAggLeafSource>(
          &ctx->spill_store, std::move(leaves), input_schema_, output_schema_,
          group_keys_, group_key_slots_, aggregate_owners_, aggregates_,
          having_predicate_, having_conjuncts_, output_limit_, all_combinable_,
          has_collection_agg_, single_distinct_child_slot_,
          shared_distinct_agg_indices_, skew_strip_aggregates_, budget_bytes_,
          &ctx->grant, std::move(leaf_guard), label_ + "Output",
          output_groups_);
    }
  }
  if (!spilled_) {
    if (compact_active_ && compact_ != nullptr) {
      if (!having_predicate_ &&
          !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
          compact_->ng + compact_->na == output_schema_.ColumnCount()) {
        const bool use_topk_hint =
            !output_limit_.has_value() && topk_hint_.has_value() &&
            !topk_hint_->keys.empty() && topk_hint_->keep_count <= 16384;
        const size_t total_out =
            output_limit_.has_value()
                ? std::min(compact_->Size(), *output_limit_)
                : (use_topk_hint
                       ? std::min(compact_->Size(), topk_hint_->keep_count)
                       : compact_->Size());
        const size_t est_out_bytes =
            total_out * ((compact_->ng + compact_->na) * (sizeof(int64_t) + 1));
        const bool over_budget =
            budget_bytes_ > 0 && est_out_bytes > budget_bytes_;
        const bool grant_ok =
            !over_budget && (!grant_cache_.has_value() || est_out_bytes == 0 ||
                             grant_cache_->Reserve(est_out_bytes));
        if (grant_ok) {
          std::vector<DataChunk> out_chunks;
          size_t out_count = 0;
          if (use_topk_hint) {
            RETURN_IF_FAIL(compact_->FinishTopKToChunks(
                ctx, aggregates_, output_schema_, *topk_hint_, &out_chunks,
                &out_count));
          } else {
            RETURN_IF_FAIL(compact_->FinishToChunks(
                ctx, aggregates_, output_schema_, output_limit_, &out_chunks,
                &out_count));
          }
          output_groups_ = std::make_shared<std::atomic<size_t>>(out_count);
          finalized_ = true;
          compact_.reset();
          compact_active_ = false;
          agg_table_.reset();
          ResetInt64KeyIndex();
          const size_t live_bytes = mem_bytes_;
          if (grant_cache_.has_value() && live_bytes > 0) {
            grant_cache_->Release(live_bytes);
          }
          ResetAllMemBytes();
          auto out_guard = std::move(consumer_guard_);
          consumer_guard_.reset();
          auto out_cache = std::move(grant_cache_);
          grant_cache_.reset();
          return std::make_shared<ChunkVectorSource>(
              std::move(out_chunks), label_ + "Output", std::move(out_guard),
              std::move(out_cache));
        }
      }
      return FinalizeBufferedOutput(
          ctx, mem_bytes_, compact_->Size(),
          [&](size_t g) -> StatusOr<std::optional<Row>> {
            std::vector<Value> vals;
            vals.reserve(compact_->ng + compact_->na);
            for (size_t k = 0; k < compact_->ng; ++k) {
              vals.push_back(compact_->KeyValueAt(g, k));
            }
            for (size_t a = 0; a < compact_->na; ++a) {
              ASSIGN_OR_RETURN(
                  Value, v,
                  CompactState::FinishSlotValue(
                      aggregates_[a], compact_->slots[g * compact_->na + a],
                      compact_->slot_meta[g * compact_->na + a]));
              vals.push_back(std::move(v));
            }
            Row finished(std::move(vals));
            if (having_predicate_) {
              ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
              if (!keep) {
                return std::optional<Row>{};
              }
            }
            return std::optional<Row>(std::move(finished));
          });
    }
    size_t non_combinable_agg_bytes = 0;
    if (!all_combinable_) {
      // Keep agg_table_'s accumulated working set charged in grant_cache_
      // until agg_table_.reset() below instead of releasing the grant to 0 B
      // while DISTINCT sets / collection accumulators are still live (OOC-04).
      size_t fold_iter = 0;
      for (Row& row : raw_rows_) {
        if ((fold_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
        }
        const size_t rb = EstimateRowMemoryBytes(row);
        Row key;
        RETURN_IF_FAIL(ExtractCanonicalGroupKeys(row, &key));
        const size_t prev_groups = agg_table_->size();
        ASSIGN_OR_RETURN(size_t, gid, agg_table_->FindOrCreate(std::move(key)));
        const bool created_group = (agg_table_->size() > prev_groups);
        RETURN_IF_FAIL(agg_table_->Accumulate(gid, row));
        row = Row();
        const size_t group_overhead =
            created_group
                ? (EstimateRowMemoryBytes(agg_table_->Key(gid)) +
                   (aggregates_.size() *
                    (sizeof(relational_detail::AggregateAccumulator) + 16)) +
                   64)
                : 0;
        const size_t agg_delta = group_overhead + rb;
        if (agg_delta <= rb) {
          const size_t delta_release = rb - agg_delta;
          if (grant_cache_.has_value() && delta_release > 0) {
            grant_cache_->Release(delta_release);
          }
          non_combinable_agg_bytes += agg_delta;
        } else {
          const size_t extra = agg_delta - rb;
          if (!grant_cache_.has_value() || grant_cache_->Reserve(extra)) {
            non_combinable_agg_bytes += agg_delta;
          } else {
            // Keep `rb` already reserved from Consume so agg_table_ remains
            // charged without over-releasing.
            non_combinable_agg_bytes += rb;
          }
        }
        mem_bytes_ = mem_bytes_ > rb ? mem_bytes_ - rb : 0;
      }
      raw_rows_.clear();
      std::vector<Row>().swap(raw_rows_);
      mem_bytes_ = non_combinable_agg_bytes;
      FlushBatchedPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
    }
    if (group_keys_.empty() && agg_table_->empty()) {
      RETURN_IF_FAIL(agg_table_->FindOrCreate(Row{}).GetStatus());
    }
    return FinalizeBufferedOutput(
        ctx, mem_bytes_, agg_table_->size(),
        [&](size_t g) -> StatusOr<std::optional<Row>> {
          ASSIGN_OR_RETURN(Row, finished, agg_table_->Finish(g));
          if (having_predicate_) {
            ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
            if (!keep) {
              return std::optional<Row>{};
            }
          }
          return std::optional<Row>(std::move(finished));
        });
  }

  if (all_combinable_) {
    // Flush the last partial table. An empty table is a no-op; groups flushed
    // by earlier Consume calls are already in the partitioner, so an empty
    // LeafSet here only happens for genuinely empty grouped input (which
    // correctly yields zero groups).
    RETURN_IF_FAIL(FlushPartialTableToPartitioner());
  }
  PartitionLeafSet leaves;
  RETURN_IF_FAIL(partitioner_->Finalize(&leaves));
  RETURN_IF_FAIL(partition_key_status_);
  partitioner_.reset();
  ResetInt64KeyIndex();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  auto leaf_guard = std::move(consumer_guard_);
  consumer_guard_.reset();
  output_groups_ = std::make_shared<std::atomic<size_t>>(
      leaves.leaves.empty() ? size_t{0} : kDeferredGroupCount);
  finalized_ = true;

  return std::make_shared<GroupAggLeafSource>(
      &ctx->spill_store, std::move(leaves), input_schema_, output_schema_,
      group_keys_, group_key_slots_, aggregate_owners_, aggregates_,
      having_predicate_, having_conjuncts_, output_limit_, all_combinable_,
      has_collection_agg_, single_distinct_child_slot_,
      shared_distinct_agg_indices_, skew_strip_aggregates_, budget_bytes_,
      &ctx->grant, std::move(leaf_guard), label_ + "Output", output_groups_);
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::TryConsumeExactRowCount(PipelineContext* /*ctx*/,
                                         uint64_t row_count) {
  if (finalized_ || !group_keys_.empty() || aggregates_.empty() ||
      (input_filter_ && !input_filter_always_true_) ||
      row_count > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return std::shared_ptr<PipelineSource>{};
  }
  for (const AggregateExpression* agg : aggregates_) {
    if (agg == nullptr || agg->GetType() != AggregationType::kCount ||
        agg->Distinct() || agg->WhereFilter() || agg->HasWhereFilter() ||
        agg->NeedsGroupContext()) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (agg->Child() != nullptr &&
        (agg->Child()->Type() != TypeTag::kColumnValue ||
         agg->Child()->AsColumnValue().GetColumnName().name != "*")) {
      return std::shared_ptr<PipelineSource>{};
    }
  }
  std::vector<Value> row_vals(aggregates_.size(),
                              Value(static_cast<int64_t>(row_count)));
  std::vector<Row> out_rows;
  if (!output_limit_.has_value() || *output_limit_ > 0) {
    Row candidate(std::move(row_vals));
    bool keep = true;
    if (having_predicate_) {
      ASSIGN_OR_RETURN(bool, verdict, KeepsGroupRow(candidate));
      keep = verdict;
    }
    if (keep) {
      out_rows.push_back(std::move(candidate));
    }
  }
  total_input_rows_ = row_count;
  output_groups_ = std::make_shared<std::atomic<size_t>>(out_rows.size());
  finalized_ = true;
  agg_table_.reset();
  ResetInt64KeyIndex();
  raw_rows_.clear();
  std::vector<Row>().swap(raw_rows_);
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  consumer_guard_.reset();
  return std::make_shared<RowVectorSource>(std::move(out_rows),
                                           label_ + "Output");
}

void OocGroupAggSink::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  // After a spill GroupAggLeafSource runs partitioned hash aggregation per
  // leaf (merging partial states when all_combinable_, re-folding raw rows
  // otherwise), falling back to ExternalSorter only on skew or oversized
  // leaves.
  const char* strategy = spilled_
                             ? (all_combinable_ ? "hash-combine" : "hash-spill")
                             : (group_keys_.empty() ? "scalar" : "hash");
  out << pad << (explain_header_.empty() ? label_ : explain_header_)
      << " Aggregate strategy=" << strategy;
  if (input_filter_) {
    out << " filter=" << input_filter_->ToString();
  }
  if (having_predicate_) {
    out << " having=" << having_predicate_->ToString();
  }
  if (output_limit_.has_value()) {
    out << " limit=" << *output_limit_;
  }
  out << "\n";
}

void OocGroupAggSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (finalized_) {
    const size_t groups = output_groups_ != nullptr
                              ? output_groups_->load(std::memory_order_relaxed)
                              : 0;
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
        << " (groups=";
    if (groups == kDeferredGroupCount) {
      out << "deferred";
    } else {
      out << groups;
    }
    out << ", input_rows=" << total_input_rows_ << ")\n";
  }
}

// --- OocFusedFilterAggSink ---

OocFusedFilterAggSink::OocFusedFilterAggSink(
    JitStageProgram stage_jit, std::vector<JitStageAggKind> agg_kinds,
    std::shared_ptr<PipelineOperator> fallback_filter,
    std::shared_ptr<PipelineOperator> fallback_project, Schema raw_input_schema,
    Schema agg_input_schema, std::vector<Expression> agg_expressions,
    Expression having_predicate, Schema output_schema, std::string label,
    std::string explain_header)
    : stage_jit_(std::move(stage_jit)),
      agg_kinds_(std::move(agg_kinds)),
      fallback_filter_(std::move(fallback_filter)),
      fallback_project_(std::move(fallback_project)),
      raw_input_schema_(std::move(raw_input_schema)),
      agg_input_schema_(std::move(agg_input_schema)),
      aggregate_owners_(std::move(agg_expressions)),
      having_predicate_(std::move(having_predicate)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)),
      explain_header_(std::move(explain_header)) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    aggregates_.push_back(expr ? &expr->AsAggregateExpression() : nullptr);
  }
  if (having_predicate_) {
    having_conjuncts_ = SplitConjuncts(having_predicate_);
  }
}

OocFusedFilterAggSink::OocFusedFilterAggSink(
    std::optional<BytecodeProgram> pred_bytecode,
    std::vector<ColumnarAggInput> columnar_inputs,
    std::shared_ptr<PipelineOperator> fallback_filter,
    std::shared_ptr<PipelineOperator> fallback_project, Schema raw_input_schema,
    Schema agg_input_schema, std::vector<Expression> agg_expressions,
    Expression having_predicate, Schema output_schema, std::string label,
    std::string explain_header)
    : pred_bytecode_(std::move(pred_bytecode)),
      columnar_inputs_(std::move(columnar_inputs)),
      fallback_filter_(std::move(fallback_filter)),
      fallback_project_(std::move(fallback_project)),
      raw_input_schema_(std::move(raw_input_schema)),
      agg_input_schema_(std::move(agg_input_schema)),
      aggregate_owners_(std::move(agg_expressions)),
      having_predicate_(std::move(having_predicate)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)),
      explain_header_(std::move(explain_header)) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    aggregates_.push_back(expr ? &expr->AsAggregateExpression() : nullptr);
  }
  if (having_predicate_) {
    having_conjuncts_ = SplitConjuncts(having_predicate_);
  }
}

bool OocFusedFilterAggSink::SupportsParallelConsume() const noexcept {
  if (fallback_filter_ != nullptr && !fallback_filter_->IsParallelSafe()) {
    return false;
  }
  if (fallback_project_ != nullptr && !fallback_project_->IsParallelSafe()) {
    return false;
  }
  return true;
}

Status OocFusedFilterAggSink::Init(PipelineContext* ctx, size_t worker_count) {
  worker_count_ = std::max<size_t>(1, worker_count);
  combined_ = false;
  merged_jit_.clear();
  merged_accs_.clear();
  jit_batches_ = 0;
  columnar_batches_ = 0;
  fallback_batches_ = 0;
  workers_.clear();
  workers_.resize(worker_count_);
  for (size_t i = 0; i < worker_count_; ++i) {
    WorkerState& w = workers_[i];
    if (stage_jit_.has_value()) {
      w.jit_states.assign(agg_kinds_.size(), JitStageAggState{});
      const size_t ref_count = stage_jit_->ReferencedColumns().size();
      w.col_inputs.resize(ref_count);
      w.unpacked_nulls.resize(ref_count);
    } else {
      w.eval_cols.resize(columnar_inputs_.size());
      w.fallback_accs.reserve(aggregates_.size());
      for (const AggregateExpression* ae : aggregates_) {
        w.fallback_accs.emplace_back(ae, &agg_input_schema_);
      }
    }
    if (fallback_filter_ != nullptr) {
      w.filter_op = worker_count_ == 1
                        ? fallback_filter_
                        : std::shared_ptr<PipelineOperator>(
                              fallback_filter_->CloneForWorker());
      if (!w.filter_op) {
        w.filter_op = fallback_filter_;
      }
      RETURN_IF_FAIL(w.filter_op->Open(ctx));
    }
    if (fallback_project_ != nullptr) {
      w.project_op = worker_count_ == 1
                         ? fallback_project_
                         : std::shared_ptr<PipelineOperator>(
                               fallback_project_->CloneForWorker());
      if (!w.project_op) {
        w.project_op = fallback_project_;
      }
      RETURN_IF_FAIL(w.project_op->Open(ctx));
    }
  }
  return Status::kSuccess;
}

bool OocFusedFilterAggSink::TryConsumeJit(WorkerState* w,
                                          const DataChunk& input) {
  if (!stage_jit_.has_value() || input.HasSelection() ||
      input.ColumnCount() < raw_input_schema_.ColumnCount()) {
    return false;
  }
  const size_t n = input.Size();
  const auto& refs = stage_jit_->ReferencedColumns();
  const size_t k = refs.size();
  if (w->col_inputs.size() < k) {
    w->col_inputs.resize(k);
  }
  if (w->unpacked_nulls.size() < k) {
    w->unpacked_nulls.resize(k);
  }
  for (size_t u = 0; u < k; ++u) {
    const uint16_t col_idx = refs[u];
    if (col_idx >= input.ColumnCount()) {
      return false;
    }
    const ColumnVector& cv = input.ColumnAt(col_idx);
    if (cv.Type() != ValueType::kInt64 || cv.IsUnsigned() ||
        cv.IsHeterogeneous() || cv.Size() != n ||
        cv.IntegerData().size() != n) {
      return false;
    }
    JitColumnInput ci{};
    ci.values = cv.IntegerData().data();
    ci.encoding = JitColumnEncoding::kFlat;
    if (HasAnyNullInColumn(cv)) {
      w->unpacked_nulls[u].resize(n);
      UnpackNullBitmapToBytes(cv.NullBitmap(), n, w->unpacked_nulls[u].data());
      ci.nulls = w->unpacked_nulls[u].data();
      ci.has_nulls = true;
    } else {
      ci.nulls = nullptr;
      ci.has_nulls = false;
    }
    w->col_inputs[u] = ci;
  }
  uint64_t selected = 0;
  if (!stage_jit_->ExecuteFilterAggregate(
          std::span<const JitColumnInput>(w->col_inputs.data(), k), n,
          w->jit_states, &selected)) {
    return false;
  }
  ++w->jit_batches;
  return true;
}

bool OocFusedFilterAggSink::TryConsumeColumnar(PipelineContext* /*ctx*/,
                                               WorkerState* w,
                                               const DataChunk& input,
                                               Status* fatal_status) {
  *fatal_status = Status::kSuccess;
  if (columnar_inputs_.size() != aggregates_.size() ||
      input.ColumnCount() < raw_input_schema_.ColumnCount()) {
    return false;
  }
  const size_t n = input.Size();
  const size_t phys_n = input.PhysicalSize();
  const bool input_has_sel = input.HasSelection();

  bool use_selected = false;
  w->selected_rows.clear();
  if (pred_bytecode_.has_value()) {
    StatusOr<ColumnVector> pred_res = pred_bytecode_->TryEvaluateBatch(input);
    if (!pred_res.HasValue()) {
      return false;
    }
    const ColumnVector& pred_col = pred_res.Value();
    w->selected_rows.reserve(n);
    if (pred_col.Type() == ValueType::kInt64 && !pred_col.IsHeterogeneous() &&
        pred_col.IntegerData().size() == n) {
      const int64_t* bits = pred_col.IntegerData().data();
      if (!HasAnyNullInColumn(pred_col)) {
        for (size_t i = 0; i < n; ++i) {
          if (bits[i] != 0) {
            w->selected_rows.push_back(static_cast<uint32_t>(i));
          }
        }
      } else {
        for (size_t i = 0; i < n; ++i) {
          if (!pred_col.IsNull(i) && bits[i] != 0) {
            w->selected_rows.push_back(static_cast<uint32_t>(i));
          }
        }
      }
    } else {
      for (size_t i = 0; i < n; ++i) {
        const Value v = pred_col.ValueAt(i);
        if (!v.IsNull() && v.Truthy()) {
          w->selected_rows.push_back(static_cast<uint32_t>(i));
        }
      }
    }
    if (w->selected_rows.empty()) {
      ++w->columnar_batches;
      return true;
    }
    if (w->selected_rows.size() < n) {
      use_selected = true;
    }
  }

  const size_t active_n = use_selected ? w->selected_rows.size() : n;
  if (use_selected && input_has_sel) {
    const std::span<const uint32_t> sel = input.Selection();
    for (uint32_t& idx : w->selected_rows) {
      idx = sel[idx];
    }
  }
  const std::span<const uint32_t> selected_phys =
      use_selected
          ? std::span<const uint32_t>(w->selected_rows)
          : (input_has_sel ? input.Selection() : std::span<const uint32_t>{});

  const size_t a_cnt = aggregates_.size();
  if (w->eval_cols.size() != a_cnt) {
    w->eval_cols.resize(a_cnt);
  }
  if (w->fallback_accs.empty()) {
    w->fallback_accs.reserve(a_cnt);
    for (const AggregateExpression* ae : aggregates_) {
      w->fallback_accs.emplace_back(ae, &agg_input_schema_);
    }
  }

  std::array<const ColumnVector*, 16> direct_cols_stack{};
  std::vector<const ColumnVector*> direct_cols_heap;
  const ColumnVector** resolved_cols = direct_cols_stack.data();
  if (a_cnt > direct_cols_stack.size()) {
    direct_cols_heap.assign(a_cnt, nullptr);
    resolved_cols = direct_cols_heap.data();
  }

  for (size_t a = 0; a < a_cnt; ++a) {
    const AggregateExpression* ae = aggregates_[a];
    if (ae == nullptr || w->fallback_accs[a].IsDone()) {
      continue;
    }
    if (ae->Distinct() || ae->HasWhereFilter() || ae->NeedsGroupContext() ||
        ae->HasInnerGroupBy() || !ae->InnerOrderBy().empty()) {
      return false;
    }
    const ColumnarAggInput& ci = columnar_inputs_[a];
    if (ci.is_count_star) {
      continue;
    }
    const ColumnVector* col = nullptr;
    size_t expected_size = phys_n;
    if (ci.direct_slot.has_value()) {
      if (*ci.direct_slot >= input.ColumnCount()) {
        return false;
      }
      col = &input.ColumnAt(*ci.direct_slot);
    } else if (ci.eval_bytecode.has_value()) {
      if (use_selected || input_has_sel) {
        return false;
      }
      StatusOr<ColumnVector> eval_res =
          ci.eval_bytecode->TryEvaluateBatch(input);
      if (!eval_res.HasValue()) {
        return false;
      }
      w->eval_cols[a] = eval_res.MoveValue();
      col = &w->eval_cols[a];
      expected_size = n;
    } else {
      return false;
    }

    if (col->IsHeterogeneous() || col->Size() != expected_size) {
      return false;
    }
    const ValueType vt = col->Type();
    if (ae->Child() != nullptr && ae->Child()->Type() == TypeTag::kCastExp &&
        ci.type == AggregationType::kAvg && vt != ValueType::kNull &&
        vt != ValueType::kInt64 && vt != ValueType::kDouble) {
      return false;
    }
    if (vt != ValueType::kNull) {
      switch (ci.type) {
        case AggregationType::kCount:
          break;
        case AggregationType::kSum:
          if (vt == ValueType::kInt64 && !col->IsUnsigned() &&
              !w->fallback_accs[a].sum_is_uint64 &&
              !w->fallback_accs[a].total_is_double &&
              col->IntegerData().size() >= expected_size) {
            break;
          }
          if (vt == ValueType::kDouble &&
              col->DoubleData().size() >= expected_size) {
            break;
          }
          return false;
        case AggregationType::kAvg:
          if ((vt == ValueType::kDouble &&
               col->DoubleData().size() >= expected_size) ||
              ((vt == ValueType::kInt64 || vt == ValueType::kDate) &&
               col->IntegerData().size() >= expected_size)) {
            break;
          }
          return false;
        case AggregationType::kMin:
        case AggregationType::kMax:
          if (((vt == ValueType::kInt64 || vt == ValueType::kDate) &&
               col->IntegerData().size() >= expected_size) ||
              (vt == ValueType::kDouble &&
               col->DoubleData().size() >= expected_size)) {
            break;
          }
          return false;
        default:
          return false;
      }
    }
    resolved_cols[a] = col;
  }

  for (size_t a = 0; a < a_cnt; ++a) {
    const AggregateExpression* ae = aggregates_[a];
    relational_detail::AggregateAccumulator* state = &w->fallback_accs[a];
    if (ae == nullptr || state->IsDone()) {
      continue;
    }
    if (columnar_inputs_[a].is_count_star) {
      state->count += static_cast<int64_t>(active_n);
      continue;
    }
    const ColumnVector* col = resolved_cols[a];
    if (col == nullptr || col->Type() == ValueType::kNull) {
      continue;
    }
    StatusOr<bool> acc_res =
        TryBulkAccumulateColumnVector(ae, state, *col, n, selected_phys);
    if (!acc_res.HasValue()) {
      *fatal_status = acc_res.GetStatus();
      return false;
    }
    if (!acc_res.Value()) {
      *fatal_status = StatusError(
          StatusCode::kRuntimeError,
          "validated columnar aggregate unexpectedly declined batch");
      return false;
    }
  }

  w->has_columnar_data = true;
  ++w->columnar_batches;
  return true;
}

Status OocFusedFilterAggSink::ConsumeFallback(PipelineContext* ctx,
                                              WorkerState* w,
                                              const DataChunk& input) {
  for (const JitStageAggState& st : w->jit_states) {
    if (st.overflow != 0) {
      return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
    }
  }
  const DataChunk* batch = &input;
  bool exhausted = false;
  if (w->filter_op != nullptr) {
    RETURN_IF_FAIL(
        w->filter_op->Process(ctx, *batch, &w->selected_chunk, &exhausted));
    batch = &w->selected_chunk;
  }
  if (w->project_op != nullptr) {
    RETURN_IF_FAIL(
        w->project_op->Process(ctx, *batch, &w->projected_chunk, &exhausted));
    batch = &w->projected_chunk;
  }
  if (batch->Empty()) {
    ++w->fallback_batches;
    return Status::kSuccess;
  }
  if (w->fallback_accs.empty()) {
    w->fallback_accs.reserve(aggregates_.size());
    for (const AggregateExpression* ae : aggregates_) {
      w->fallback_accs.emplace_back(ae, &agg_input_schema_);
    }
  }
  for (size_t r = 0; r < batch->Size(); ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    const Row row = batch->RowAt(r);
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      const AggregateExpression* ae = aggregates_[a];
      if (ae == nullptr) {
        continue;
      }
      const bool is_count_star =
          (a < agg_kinds_.size() &&
           agg_kinds_[a] == JitStageAggKind::kCountStar) ||
          (a < columnar_inputs_.size() && columnar_inputs_[a].is_count_star);
      if (is_count_star) {
        RETURN_IF_FAIL(w->fallback_accs[a].Add(Value(int64_t{1})));
      } else {
        ASSIGN_OR_RETURN(Value, v,
                         ae->Child()->TryEvaluate(row, agg_input_schema_));
        RETURN_IF_FAIL(w->fallback_accs[a].Add(v));
      }
    }
  }
  w->has_fallback_data = true;
  ++w->fallback_batches;
  return Status::kSuccess;
}

Status OocFusedFilterAggSink::Consume(PipelineContext* ctx, size_t worker_id,
                                      const DataChunk& input) {
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fused filter agg worker_id out of range");
  }
  if (input.Empty()) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (((w.jit_batches + w.columnar_batches + w.fallback_batches) & 63U) == 0) {
    RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
  }
  if (stage_jit_.has_value()) {
    if (TryConsumeJit(&w, input)) {
      return Status::kSuccess;
    }
  } else {
    Status columnar_fatal = Status::kSuccess;
    if (TryConsumeColumnar(ctx, &w, input, &columnar_fatal)) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(columnar_fatal);
  }
  return ConsumeFallback(ctx, &w, input);
}

StatusOr<std::shared_ptr<PipelineSource>>
OocFusedFilterAggSink::TryConsumeExactRowCount(PipelineContext* /*ctx*/,
                                               uint64_t row_count) {
  if ((stage_jit_.has_value() && stage_jit_->HasPredicate()) ||
      pred_bytecode_.has_value() || fallback_filter_ != nullptr ||
      fallback_project_ != nullptr || aggregates_.empty()) {
    return std::shared_ptr<PipelineSource>(nullptr);
  }
  for (size_t a = 0; a < aggregates_.size(); ++a) {
    const bool is_count_star =
        (a < agg_kinds_.size() &&
         agg_kinds_[a] == JitStageAggKind::kCountStar) ||
        (a < columnar_inputs_.size() && columnar_inputs_[a].is_count_star);
    if (!is_count_star) {
      return std::shared_ptr<PipelineSource>(nullptr);
    }
  }
  if (row_count > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return std::shared_ptr<PipelineSource>(nullptr);
  }
  std::vector<Value> vals(aggregates_.size(),
                          Value(static_cast<int64_t>(row_count)));
  Row finished(std::move(vals));
  if (having_predicate_) {
    ASSIGN_OR_RETURN(bool, keep,
                     EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                         output_schema_, finished));
    if (!keep) {
      return std::shared_ptr<PipelineSource>(
          std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                              label_ + "Output"));
    }
  }
  if (output_schema_.ColumnCount() == aggregates_.size()) {
    DataChunk out_chunk(output_schema_, 1);
    out_chunk.Append(std::move(finished));
    std::vector<DataChunk> chunks;
    chunks.push_back(std::move(out_chunk));
    return std::shared_ptr<PipelineSource>(std::make_shared<ChunkVectorSource>(
        std::move(chunks), label_ + "Output"));
  }
  std::vector<Row> out_rows;
  out_rows.push_back(std::move(finished));
  return std::shared_ptr<PipelineSource>(std::make_shared<RowVectorSource>(
      std::move(out_rows), label_ + "Output"));
}

Status OocFusedFilterAggSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  for (WorkerState& w : workers_) {
    w.selected_chunk.Reset();
    w.projected_chunk.Reset();
    std::vector<std::vector<uint8_t>>().swap(w.unpacked_nulls);
    std::vector<uint32_t>().swap(w.selected_rows);
    std::vector<ColumnVector>().swap(w.eval_cols);
  }
  return Status::kSuccess;
}

Status OocFusedFilterAggSink::OnSpillRequested(PipelineContext* /*ctx*/,
                                               size_t worker_id) {
  if (worker_id < workers_.size()) {
    WorkerState& w = workers_[worker_id];
    w.selected_chunk.Reset();
    w.projected_chunk.Reset();
    std::vector<std::vector<uint8_t>>().swap(w.unpacked_nulls);
    std::vector<uint32_t>().swap(w.selected_rows);
    std::vector<ColumnVector>().swap(w.eval_cols);
  }
  return Status::kSuccess;
}

Status OocFusedFilterAggSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  const size_t a_cnt = aggregates_.size();
  jit_batches_ = 0;
  columnar_batches_ = 0;
  fallback_batches_ = 0;

  if (stage_jit_.has_value()) {
    merged_jit_.assign(agg_kinds_.size(), JitStageAggState{});
    for (WorkerState& w : workers_) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      jit_batches_ += w.jit_batches;
      fallback_batches_ += w.fallback_batches;
      for (size_t a = 0; a < agg_kinds_.size(); ++a) {
        if (!JitStageProgram::MergeAggState(agg_kinds_[a], &merged_jit_[a],
                                            w.jit_states[a])) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
      }
      if (w.has_fallback_data) {
        for (size_t a = 0; a < agg_kinds_.size(); ++a) {
          ASSIGN_OR_RETURN(Value, fv, w.fallback_accs[a].TryFinish());
          JitStageAggState fb_st{};
          switch (agg_kinds_[a]) {
            case JitStageAggKind::kCountStar:
            case JitStageAggKind::kCountExpr: {
              const int64_t cnt = fv.IsNull() ? 0 : fv.AsInt64();
              fb_st.value = cnt;
              fb_st.count = static_cast<uint64_t>(cnt);
              break;
            }
            case JitStageAggKind::kSumInt64:
            case JitStageAggKind::kMinInt64:
            case JitStageAggKind::kMaxInt64:
              if (!fv.IsNull()) {
                if (fv.type != ValueType::kInt64 || fv.IsUnsigned()) {
                  return StatusError(StatusCode::kInvalidArgument,
                                     "unexpected non-int64 fallback aggregate");
                }
                fb_st.value = fv.AsInt64();
                fb_st.count = 1;
              }
              break;
          }
          if (!JitStageProgram::MergeAggState(agg_kinds_[a], &merged_jit_[a],
                                              fb_st)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in SUM");
          }
        }
      }
      w.selected_chunk.Reset();
      w.projected_chunk.Reset();
      std::vector<std::vector<uint8_t>>().swap(w.unpacked_nulls);
      w.fallback_accs.clear();
    }
  } else {
    merged_accs_.clear();
    merged_accs_.reserve(a_cnt);
    for (const AggregateExpression* ae : aggregates_) {
      merged_accs_.emplace_back(ae, &agg_input_schema_);
    }
    for (WorkerState& w : workers_) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
      columnar_batches_ += w.columnar_batches;
      fallback_batches_ += w.fallback_batches;
      if (w.has_columnar_data || w.has_fallback_data) {
        for (size_t a = 0; a < a_cnt; ++a) {
          RETURN_IF_FAIL(merged_accs_[a].Merge(w.fallback_accs[a]));
        }
      }
      w.selected_chunk.Reset();
      w.projected_chunk.Reset();
      std::vector<uint32_t>().swap(w.selected_rows);
      std::vector<ColumnVector>().swap(w.eval_cols);
      w.fallback_accs.clear();
    }
  }
  workers_.clear();
  combined_ = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocFusedFilterAggSink::Finalize(
    PipelineContext* ctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  const size_t a_cnt = aggregates_.size();
  std::vector<Value> values;
  values.reserve(a_cnt);
  if (stage_jit_.has_value()) {
    for (size_t a = 0; a < agg_kinds_.size(); ++a) {
      switch (agg_kinds_[a]) {
        case JitStageAggKind::kCountStar:
        case JitStageAggKind::kCountExpr:
          values.emplace_back(merged_jit_[a].value);
          break;
        case JitStageAggKind::kSumInt64:
        case JitStageAggKind::kMinInt64:
        case JitStageAggKind::kMaxInt64:
          if (merged_jit_[a].count == 0) {
            values.emplace_back();
          } else {
            values.emplace_back(merged_jit_[a].value);
          }
          break;
      }
    }
    merged_jit_.clear();
  } else {
    for (size_t a = 0; a < a_cnt; ++a) {
      ASSIGN_OR_RETURN(Value, v, merged_accs_[a].TryFinish());
      values.push_back(std::move(v));
    }
    merged_accs_.clear();
  }

  Row finished(std::move(values));
  if (having_predicate_) {
    ASSIGN_OR_RETURN(bool, keep,
                     EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                         output_schema_, finished));
    if (!keep) {
      return std::shared_ptr<PipelineSource>(
          std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                              label_ + "Output"));
    }
  }
  if (output_schema_.ColumnCount() == a_cnt) {
    DataChunk out_chunk(output_schema_, 1);
    out_chunk.Append(std::move(finished));
    std::vector<DataChunk> chunks;
    chunks.push_back(std::move(out_chunk));
    return std::shared_ptr<PipelineSource>(std::make_shared<ChunkVectorSource>(
        std::move(chunks), label_ + "Output"));
  }
  std::vector<Row> out_rows;
  out_rows.push_back(std::move(finished));
  return std::shared_ptr<PipelineSource>(std::make_shared<RowVectorSource>(
      std::move(out_rows), label_ + "Output"));
}

void OocFusedFilterAggSink::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << (explain_header_.empty() ? label_ : explain_header_)
      << (stage_jit_.has_value()
              ? " Aggregate strategy=scalar (fused-jit)"
              : " Aggregate strategy=scalar (fused-columnar)");
  if (having_predicate_) {
    out << " having=" << having_predicate_->ToString();
  }
  out << "\n";
}

void OocFusedFilterAggSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (stage_jit_.has_value()) {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
        << " (jit_batches=" << jit_batches_
        << ", fallback_batches=" << fallback_batches_
        << ", workers=" << worker_count_ << ")\n";
  } else {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
        << " (columnar_batches=" << columnar_batches_
        << ", fallback_batches=" << fallback_batches_
        << ", workers=" << worker_count_ << ")\n";
  }
}

// --- OocStreamGroupAggSource ---

OocStreamGroupAggSource::OocStreamGroupAggSource(
    std::shared_ptr<PipelineSource> upstream_source,
    std::vector<std::shared_ptr<PipelineOperator>> upstream_ops,
    Schema input_schema, std::vector<Expression> group_keys,
    std::vector<Expression> agg_expressions, Expression having_predicate,
    Schema output_schema, std::string label, std::string explain_header,
    bool require_ordered_input)
    : upstream_source_(std::move(upstream_source)),
      upstream_ops_(std::move(upstream_ops)),
      input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregate_owners_(std::move(agg_expressions)),
      having_predicate_(std::move(having_predicate)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)),
      explain_header_(std::move(explain_header)),
      require_ordered_input_(require_ordered_input) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    if (expr && expr->Type() == TypeTag::kAggregateExp) {
      aggregates_.push_back(&expr->AsAggregateExpression());
    } else {
      aggregates_.push_back(nullptr);
    }
  }
  having_conjuncts_ = having_predicate_ ? SplitConjuncts(having_predicate_)
                                        : std::vector<Expression>{};
  group_key_slots_.assign(group_keys_.size(), std::nullopt);
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    if (group_keys_[i] && group_keys_[i]->Type() == TypeTag::kColumnValue) {
      const int offset =
          input_schema_.Offset(group_keys_[i]->AsColumnValue().GetColumnName());
      if (offset >= 0 &&
          std::cmp_less_equal(offset, std::numeric_limits<slot_t>::max())) {
        group_key_slots_[i] = static_cast<slot_t>(offset);
      }
    }
  }
}

Status OocStreamGroupAggSource::Open(PipelineContext* ctx) {
  if (upstream_source_ != nullptr) {
    RETURN_IF_FAIL(upstream_source_->Open(ctx));
  }
  for (const auto& op : upstream_ops_) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  active_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  active_key_ = Row();
  have_active_group_ = false;
  in_chunk_.Reset();
  scratch_chunk_.Reset();
  in_idx_ = 0;
  upstream_eof_ = (upstream_source_ == nullptr);
  finished_ = false;
  opened_ = true;
  input_rows_ = 0;
  output_groups_ = 0;
  return Status::kSuccess;
}

Status OocStreamGroupAggSource::ExtractCanonicalGroupKeys(
    const Row& input_row, Row* canonical_out) const {
  canonical_out->values_.clear();
  canonical_out->values_.reserve(group_keys_.size());
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    Value v;
    const std::optional<slot_t> key_slot = group_key_slots_[i];
    if (key_slot.has_value() && *key_slot < input_row.Count()) {
      v = input_row[*key_slot];
    } else {
      ASSIGN_OR_RETURN(
          Value, eval_val,
          EvalRowExpression(group_keys_[i], input_schema_, input_row));
      v = std::move(eval_val);
    }
    canonical_out->values_.push_back(CanonicalGroupAggValue(v));
  }
  return Status::kSuccess;
}

StatusOr<bool> OocStreamGroupAggSource::PullNextUpstreamChunk(
    PipelineContext* ctx) {
  while (!upstream_eof_) {
    RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    in_chunk_.Reset();
    ASSIGN_OR_RETURN(
        bool, got,
        upstream_source_->NextBatch(ctx, &in_chunk_, kDefaultVectorSize));
    if (!got || in_chunk_.Empty()) {
      upstream_eof_ = true;
      return false;
    }
    bool exhausted = false;
    for (const auto& op : upstream_ops_) {
      if (in_chunk_.Empty()) {
        break;
      }
      if (op->IsPassThrough()) {
        continue;
      }
      scratch_chunk_.Reset();
      RETURN_IF_FAIL(op->Process(ctx, in_chunk_, &scratch_chunk_, &exhausted));
      std::swap(in_chunk_, scratch_chunk_);
      if (exhausted) {
        upstream_eof_ = true;
      }
    }
    if (!in_chunk_.Empty()) {
      in_idx_ = 0;
      return true;
    }
  }
  return false;
}

StatusOr<bool> OocStreamGroupAggSource::NextBatch(PipelineContext* ctx,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  if (finished_) {
    return false;
  }
  out->Reserve(std::min<size_t>(max_rows, kDefaultVectorSize));

  Row cur_key;
  size_t stream_iter = 0;
  while (out->Size() < max_rows) {
    if ((stream_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(CheckGroupAggCancel(ctx));
    }
    if (in_idx_ >= in_chunk_.Size()) {
      if (upstream_eof_) {
        if (have_active_group_) {
          ASSIGN_OR_RETURN(Row, finished_row, active_table_->Finish(0));
          active_table_->Clear();
          have_active_group_ = false;
          ASSIGN_OR_RETURN(
              bool, keep,
              EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                  output_schema_, finished_row));
          if (keep) {
            out->Append(std::move(finished_row), RowPosition());
            ++output_groups_;
          }
        }
        finished_ = true;
        break;
      }
      ASSIGN_OR_RETURN(bool, got, PullNextUpstreamChunk(ctx));
      if (!got) {
        continue;
      }
    }

    const Row row = in_chunk_.RowAt(in_idx_);
    RETURN_IF_FAIL(ExtractCanonicalGroupKeys(row, &cur_key));
    if (have_active_group_ &&
        !relational_detail::GroupKeyEqual{}(active_key_, cur_key)) {
      if (require_ordered_input_ &&
          CompareCanonicalGroupKeys(active_key_, cur_key) > 0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "StreamAggregate input is not ordered by the group keys");
      }
      ASSIGN_OR_RETURN(Row, finished_row, active_table_->Finish(0));
      active_table_->Clear();
      have_active_group_ = false;
      ASSIGN_OR_RETURN(bool, keep,
                       EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                           output_schema_, finished_row));
      if (keep) {
        out->Append(std::move(finished_row), RowPosition());
        ++output_groups_;
      }
      // Re-examine row at `in_idx_` on the next iteration (or next NextBatch
      // call if `out` is now full) so the new group opens cleanly.
      continue;
    }
    if (!have_active_group_) {
      active_key_ = std::move(cur_key);
      RETURN_IF_FAIL(active_table_->FindOrCreate(active_key_).GetStatus());
      have_active_group_ = true;
    }
    RETURN_IF_FAIL(active_table_->Accumulate(0, row));
    ++input_rows_;
    ++in_idx_;
  }
  return !out->Empty();
}

void OocStreamGroupAggSource::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << (explain_header_.empty() ? label_ : explain_header_)
      << " Aggregate strategy=stream";
  if (having_predicate_) {
    out << " having=" << having_predicate_->ToString();
  }
  out << "\n";
  for (size_t i = upstream_ops_.size(); i > 0; --i) {
    upstream_ops_[i - 1]->Explain(out, indent + 2);
  }
  if (upstream_source_ != nullptr) {
    upstream_source_->Explain(out, indent + 2);
  }
}

void OocStreamGroupAggSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << (explain_header_.empty() ? label_ : explain_header_)
      << " Aggregate strategy=stream";
  if (having_predicate_) {
    out << " having=" << having_predicate_->ToString();
  }
  out << " (groups=" << output_groups_ << ", input_rows=" << input_rows_
      << ")\n";
  for (size_t i = upstream_ops_.size(); i > 0; --i) {
    upstream_ops_[i - 1]->DumpExplain(out, indent + 2);
  }
  if (upstream_source_ != nullptr) {
    upstream_source_->DumpExplain(out, indent + 2);
  }
}

}  // namespace tinylamb
