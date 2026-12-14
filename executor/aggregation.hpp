/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_AGGREGATION_EXECUTOR_HPP
#define TINYLAMB_AGGREGATION_EXECUTOR_HPP

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace agg_detail {

inline void NeumaierAdd(double& sum, double& comp, double value) noexcept {
  const double next = sum + value;
  if (std::isfinite(next)) {
    if (std::fabs(sum) >= std::fabs(value)) {
      comp += (sum - next) + value;
    } else {
      comp += (value - next) + sum;
    }
  } else {
    comp = 0.0;
  }
  sum = next;
}

inline Status CheckedNeumaierSumAdd(double& sum, double& comp,
                                    double value) noexcept {
  const double next = sum + value;
  if (std::isinf(next) && std::isfinite(sum) && std::isfinite(value)) {
    return StatusError(StatusCode::kIsInfinity,
                       "SUM overflow: result is infinite");
  }
  if (std::isfinite(next)) {
    if (std::fabs(sum) >= std::fabs(value)) {
      comp += (sum - next) + value;
    } else {
      comp += (value - next) + sum;
    }
  } else {
    comp = 0.0;
  }
  sum = next;
  return Status::kSuccess;
}

inline double NeumaierResult(double sum, double comp) noexcept {
  return std::isfinite(sum) ? (sum + comp) : sum;
}

inline void FlushInt128ToDoubleComp(platform::Int128 total, double& sum,
                                    double& comp) noexcept {
  const double hi = static_cast<double>(total);
  const double lo =
      static_cast<double>(static_cast<platform::ExtendedFloat>(total) -
                          static_cast<platform::ExtendedFloat>(hi));
  sum = hi;
  comp = lo;
}

inline StatusOr<Numeric128> Int128ToNumeric(platform::Int128 total) {
  if (total >= std::numeric_limits<int64_t>::min() &&
      total <= std::numeric_limits<int64_t>::max()) {
    return Numeric128::FromInt64(static_cast<int64_t>(total), 0);
  }
  const auto hi = static_cast<int64_t>(total >> 64);
  const auto lo = static_cast<uint64_t>(total);
  return Numeric128::FromRaw(hi, lo, 0).Rescale(Numeric128::kMaxPrecision, 0);
}

inline double FinalizeInt128Avg(platform::Int128 total,
                                int64_t count) noexcept {
  const platform::Int128 q = total / count;
  const platform::Int128 r = total % count;
  return static_cast<double>(static_cast<platform::ExtendedFloat>(q) +
                             static_cast<platform::ExtendedFloat>(r) /
                                 static_cast<platform::ExtendedFloat>(count));
}

inline Value CanonicalizeDistinctDeep(  // NOLINT(misc-no-recursion)
    const Value& v, size_t depth = 0) {
  if (depth >= 64 || v.IsNull()) {
    return v;
  }
  if (v.type == ValueType::kStruct) {
    const auto& fields = v.StructFields();
    std::vector<std::pair<std::string, Value>> out_fields;
    out_fields.reserve(fields.size());
    bool changed = false;
    for (const auto& [name, field] : fields) {
      Value norm = CanonicalizeDistinctDeep(field, depth + 1);
      changed =
          changed || !(norm == field) || norm.Collation() != field.Collation();
      out_fields.emplace_back(name, std::move(norm));
    }
    return changed ? Value::Struct(std::move(out_fields)) : v;
  }
  if (v.type == ValueType::kArray) {
    const auto& elems = v.ArrayElements();
    std::vector<Value> out_elems;
    out_elems.reserve(elems.size());
    bool changed = false;
    for (const Value& elem : elems) {
      Value norm = CanonicalizeDistinctDeep(elem, depth + 1);
      changed =
          changed || !(norm == elem) || norm.Collation() != elem.Collation();
      out_elems.push_back(std::move(norm));
    }
    return changed ? Value::Array(std::move(out_elems), v.ArrayElementSqlType())
                   : v;
  }
  return relational_detail::CanonicalDistinctValue(v);
}

}  // namespace agg_detail

// COUNT(*) has two spellings: a kCount aggregate whose child is the column
// "*", and a kCount aggregate with no child at all (the form the Cascades
// count_not_null_to_count_star rewrite produces). This predicate is the
// single authority for both shapes.
[[nodiscard]] inline bool IsCountStar(const AggregateExpression& aggregate) {
  return aggregate.GetType() == AggregationType::kCount &&
         (!aggregate.Child() ||
          (aggregate.Child()->Type() == TypeTag::kColumnValue &&
           aggregate.Child()->AsColumnValue().GetColumnName().name == "*"));
}

class AggregationExecutor : public ExecutorBase {
 public:
  AggregationExecutor(std::shared_ptr<ExecutorBase> child, Schema input_schema,
                      std::vector<NamedExpression> aggregates,
                      size_t jit_threshold_rows = JitDefaultThresholdRows());
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] size_t JitBatches() const { return jit_batches_; }
  [[nodiscard]] bool AffineFolded() const { return affine_folded_; }
  [[nodiscard]] static bool CanFoldAffineSums(
      const Schema& schema, const std::vector<NamedExpression>& aggregates);

 private:
  bool Execute(Row* dst);
  bool NextGeneric(Row* dst);
  StatusOr<bool> TryFoldScan(Row* dst);
  StatusOr<bool> TryFoldAffineSums(Row* dst);
  StatusOr<bool> TryFoldDistinctColumn(Row* dst);
  StatusOr<bool> TryFoldDateExtrema(Row* dst);

  // How each aggregate reads its input for the vectorized accumulator path.
  // kGeneric falls back to the per-row Evaluate loop below.
  enum class AggregateInputKind : uint8_t {
    kCountStar,      // COUNT(*): fed straight from the batch row count.
    kTypedColumn,    // non-distinct column reference over int64/double data.
    kTypedConstant,  // non-distinct constant argument folded once per batch.
    kGeneric,
  };
  struct AggregateInput {
    AggregateInputKind kind{AggregateInputKind::kGeneric};
    size_t column{0};
    ValueType type{ValueType::kNull};
    Value constant;
    // T3950: schema slot of a kColumnValue child for generic-path aggregates;
    // -1 when the child is not a plain column reference.  The generic per-row
    // loop used to run input_schema_.Offset() (a name scan over every column)
    // for each row instead of reusing this loop invariant.
    int generic_column{-1};
  };
  struct AggCompensatedState {
    std::vector<double> dbl_comp;
    std::vector<platform::Int128> avg_int128;
    std::vector<bool> avg_all_int;
  };
  // Accumulates one whole batch through the typed accumulators.  Returns
  // false when the batch layout does not match the declared types; the caller
  // must then run the generic per-row loop for that batch untouched. A false
  // return with a failed GetStatus() instead aborts execution: arithmetic
  // failure may occur after earlier accumulators have consumed the batch.
  bool AccumulateTypedBatch(std::vector<Value>* results,
                            std::vector<int64_t>* counts,
                            AggCompensatedState* comp_state,
                            const DataChunk& chunk) const;

  std::shared_ptr<ExecutorBase> child_;
  Schema input_schema_;
  std::vector<NamedExpression> aggregates_;
  std::vector<AggregateInput> inputs_;
  // Specialized aggregates (ARRAY_AGG / ELEMENTWISE_* / statistics) are
  // delegated to AggregateAccumulator instead of the inline switch.
  std::vector<std::unique_ptr<relational_detail::AggregateAccumulator>>
      accumulators_;
  bool all_typed_{false};
  bool affine_folded_{false};
  bool executed_ = false;
  // T1793: rows actually consumed from the child across ALL drain paths
  // (the JIT loop's rows_seen_ only ticks on the compiled-SUM arm).
  size_t input_rows_{0};
  DataChunk input_batch_;
  bool jit_sum_eligible_{false};
  uint16_t jit_sum_column_{0};
  size_t jit_threshold_rows_;
  size_t jit_early_promotion_rows_;
  size_t rows_seen_{0};
  bool jit_attempted_{false};
  std::optional<JitInt64Kernels> jit_sum_;
  std::optional<JitInt64Kernels> jit_unchecked_sum_;
  std::optional<JitInt64Kernels> jit_masked_sum_;
  std::vector<uint8_t> jit_null_bytes_;
  size_t jit_batches_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_AGGREGATION_EXECUTOR_HPP
