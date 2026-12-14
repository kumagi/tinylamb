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

#include "executor/aggregation.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "executor/parallel_scan.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "page/row_position.hpp"
#include "table/lstable_bridge.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {
bool IsTypedAggregate(AggregationType type);
}  // namespace

AggregationExecutor::AggregationExecutor(
    std::shared_ptr<ExecutorBase> child, Schema input_schema,
    std::vector<NamedExpression> aggregates, size_t jit_threshold_rows)
    : child_(std::move(child)),
      input_schema_(std::move(input_schema)),
      aggregates_(std::move(aggregates)),
      jit_threshold_rows_(jit_threshold_rows),
      jit_early_promotion_rows_(JitEarlyPromotionRows()) {
  if (aggregates_.size() == 1) {
    const auto& aggregate = aggregates_[0].expression->AsAggregateExpression();
    if (aggregate.GetType() == AggregationType::kSum && !aggregate.Distinct() &&
        !aggregate.HasWhereFilter() && !aggregate.NeedsGroupContext() &&
        aggregate.Child() &&
        aggregate.Child()->Type() == TypeTag::kColumnValue) {
      const int offset = input_schema_.Offset(
          aggregate.Child()->AsColumnValue().GetColumnName());
      if (offset >= 0 &&
          input_schema_.GetColumn(static_cast<size_t>(offset)).Type() ==
              ValueType::kInt64 &&
          !input_schema_.GetColumn(static_cast<size_t>(offset)).IsUnsigned() &&
          BytecodeEnabled()) {
        jit_sum_eligible_ = true;
        jit_sum_column_ = static_cast<uint16_t>(offset);
      }
    }
  }

  // Classify each aggregate once so batches can flow through typed
  // accumulators (reading ColumnVector storage directly) whenever every
  // aggregate argument is a numeric column reference, COUNT(*), or a
  // foldable constant.  Anything else keeps the generic per-row path.
  inputs_.reserve(aggregates_.size());
  all_typed_ = !aggregates_.empty();
  for (const NamedExpression& named : aggregates_) {
    AggregateInput input;
    const auto& agg = named.expression->AsAggregateExpression();
    if (!IsCountStar(agg) && !agg.Child()) {
      FailWith(StatusError(StatusCode::kInvalidArgument,
                           "aggregate argument is missing"));
      return;
    }
    // BIT_* only accept INT64; the typed column kernels CHECK-abort on a
    // DOUBLE column, so keep such inputs on the generic loop, which reports
    // the type error as a Status like every other route.
    const bool bitwise = agg.GetType() == AggregationType::kBitAnd ||
                         agg.GetType() == AggregationType::kBitOr ||
                         agg.GetType() == AggregationType::kBitXor;
    if (IsTypedAggregate(agg.GetType()) && !agg.Distinct() &&
        !agg.WhereFilter() && !agg.NeedsGroupContext()) {
      if (IsCountStar(agg)) {
        input.kind = AggregateInputKind::kCountStar;
      } else if (agg.Child()->Type() == TypeTag::kColumnValue) {
        const int offset =
            input_schema_.Offset(agg.Child()->AsColumnValue().GetColumnName());
        if (offset >= 0) {
          const ValueType declared =
              input_schema_.GetColumn(static_cast<size_t>(offset)).Type();
          if (declared == ValueType::kInt64 ||
              (declared == ValueType::kDouble && !bitwise)) {
            input.kind = AggregateInputKind::kTypedColumn;
            input.column = static_cast<size_t>(offset);
            input.type = declared;
          }
        }
      } else if (agg.Child()->Type() == TypeTag::kConstantValue) {
        Value constant = agg.Child()->AsConstantValue().GetValue();
        if (!constant.IsNull() &&
            (constant.type == ValueType::kInt64 ||
             (constant.type == ValueType::kDouble && !bitwise))) {
          input.kind = AggregateInputKind::kTypedConstant;
          input.constant = std::move(constant);
        }
      }
    }
    all_typed_ = all_typed_ && input.kind != AggregateInputKind::kGeneric;
    // T3950: pre-resolve the column slot the generic per-row loop would
    // otherwise look up by name on every row.
    if (input.kind == AggregateInputKind::kGeneric && !IsCountStar(agg) &&
        agg.Child() != nullptr &&
        agg.Child()->Type() == TypeTag::kColumnValue) {
      input.generic_column =
          input_schema_.Offset(agg.Child()->AsColumnValue().GetColumnName());
    }
    inputs_.push_back(std::move(input));
  }
}

bool AggregationExecutor::Execute(Row* dst) {
  if (executed_ || !GetStatus().ok()) {
    return false;
  }
  StatusOr<bool> affine = TryFoldAffineSums(dst);
  if (!affine.HasValue()) {
    return FailWith(affine.GetStatus());
  }
  if (affine.Value()) {
    executed_ = true;
    return true;
  }
  StatusOr<bool> folded = TryFoldScan(dst);
  if (!folded.HasValue()) {
    return FailWith(folded.GetStatus());
  }
  if (folded.Value()) {
    executed_ = true;
    return true;
  }
  if (jit_sum_eligible_) {
    int64_t total = 0;
    bool any = false;
    std::optional<Value> fallback_sum;
    double fallback_comp = 0.0;
    while (child_->NextBatch(&input_batch_) != 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        return FailWith(ts);
      }
      rows_seen_ += input_batch_.Size();
      input_rows_ += input_batch_.Size();
      if (jit_sum_column_ >= input_batch_.ColumnCount()) {
        return FailWith(StatusError(StatusCode::kInvalidArgument,
                                    "input batch missing SUM column"));
      }
      if (!jit_attempted_ && (rows_seen_ >= jit_threshold_rows_ ||
                              (rows_seen_ >= jit_early_promotion_rows_ &&
                               input_batch_.Size() >= kDefaultVectorSize))) {
        jit_attempted_ = true;
        // Prefer the overflow-checked kernel so a single huge batch throws
        // exactly like the serial path; never fall back to the wrapping
        // kernel for correctness.
        jit_sum_ = JitInt64Kernels::CompileSumChecked();
        // Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
        //   (zonemap_prefix_sum_masked_sound)
        // When ZoneMap bounds prove that NO intermediate prefix sum from the
        // current `total` can overflow INT64, the unchecked / null-masked SIMD
        // kernels are 100% exact across ALL batches (not just batch 0!).
        jit_unchecked_sum_ = JitInt64Kernels::CompileSum();
        jit_masked_sum_ = JitInt64Kernels::CompileMaskedSum();
      }
      const ColumnVector& column = input_batch_.ColumnAt(jit_sum_column_);
      const ZoneMap& sum_zone = input_batch_.ZoneMapAt(jit_sum_column_);
      const bool valid_int_layout =
          !fallback_sum.has_value() && input_batch_.HasLayout(input_schema_) &&
          column.Type() == ValueType::kInt64 && !column.IsUnsigned() &&
          !column.IsHeterogeneous() && sum_zone.Initialized();
      if (valid_int_layout && sum_zone.ValueCount() == 0) {
        continue;
      }
      const bool envelope_safe =
          valid_int_layout && sum_zone.ValueCount() > 0 &&
          sum_zone.Minimum().has_value() && sum_zone.Maximum().has_value() &&
          sum_zone.Minimum()->type == ValueType::kInt64 &&
          sum_zone.Maximum()->type == ValueType::kInt64 &&
          !sum_zone.Minimum()->IsUnsigned() &&
          !sum_zone.Maximum()->IsUnsigned() &&
          JitInt64Kernels::CanUseUncheckedSum(
              total, sum_zone.Minimum()->value.int_value,
              sum_zone.Maximum()->value.int_value, column.Size());
      if (envelope_safe && sum_zone.NullCount() == 0 && jit_unchecked_sum_) {
        total +=
            jit_unchecked_sum_->Sum(column.IntegerData().data(), column.Size());
        any = any || column.Size() != 0;
        ++jit_batches_;
        continue;
      }
      if (envelope_safe && sum_zone.NullCount() > 0 && jit_masked_sum_) {
        jit_null_bytes_.resize(column.Size());
        UnpackNullBitmapToBytes(column.NullBitmap(), column.Size(),
                                jit_null_bytes_.data());
        total += jit_masked_sum_->MaskedSum(
            column.IntegerData().data(), jit_null_bytes_.data(), column.Size());
        any = true;
        ++jit_batches_;
        continue;
      }
      // The checked kernel folds a batch from 0 and only checks the final
      // merge. That matches row order only while no prior rows have been
      // accumulated: with a running total, e.g. [MAX] then [5,-5], the
      // second batch's partial 0 hides the overflowing MAX+5 the canonical
      // accumulator raises on. Once any row has contributed, use the exact
      // row-by-row path below.
      if (jit_sum_ && !any && valid_int_layout && sum_zone.NullCount() == 0) {
        // The JIT kernel reads raw signed-int64 storage; the guard above
        // verifies the runtime batch really has that layout before trusting
        // it (same contract as executor/projection.cpp).
        bool batch_overflow = false;
        const int64_t partial = jit_sum_->SumChecked(
            column.IntegerData().data(), column.Size(), &batch_overflow);
        // The checked kernel reports intra-batch overflow exactly like the
        // AST evaluator; merging into the running total is checked too.
        if (batch_overflow) {
          return FailWith(StatusError(StatusCode::kIsInfinity,

                                      "integer overflow in SUM"));
        }
        if (__builtin_add_overflow(total, partial, &total)) {
          return FailWith(StatusError(StatusCode::kIsInfinity,

                                      "integer overflow in SUM"));
        }
        any = any || column.Size() != 0;
        ++jit_batches_;
      } else if (!fallback_sum.has_value() &&
                 column.Type() == ValueType::kInt64 && !column.IsUnsigned() &&
                 !column.IsHeterogeneous()) {
        for (size_t row = 0; row < column.Size(); ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (column.IsNull(row)) {
            continue;
          }
          if (__builtin_add_overflow(total, column.ValueAt(row).value.int_value,
                                     &total)) {
            return FailWith(StatusError(StatusCode::kIsInfinity,

                                        "integer overflow in SUM"));
          }
          any = true;
        }
      } else {
        if (!fallback_sum.has_value()) {
          fallback_sum = any ? Value(total) : Value();
        }
        for (size_t row = 0; row < column.Size(); ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (column.IsNull(row)) {
            continue;
          }
          const Value val = column.ValueAt(row);
          if (val.type != ValueType::kInt64 && val.type != ValueType::kDouble) {
            return FailWith(StatusError(StatusCode::kInvalidArgument,
                                        "numeric value required"));
          }
          if (fallback_sum->IsNull()) {
            *fallback_sum = val;
          } else if (val.type == ValueType::kDouble &&
                     fallback_sum->type == ValueType::kDouble) {
            double running = fallback_sum->value.double_value;
            if (const Status st = agg_detail::CheckedNeumaierSumAdd(
                    running, fallback_comp, val.value.double_value);
                st != Status::kSuccess) {
              return FailWith(st);
            }
            *fallback_sum = Value(running);
          } else {
            StatusOr<Value> next =
                fallback_sum->TryArithmetic(val, BinaryOperation::kAdd);
            if (!next.HasValue()) {
              return FailWith(next.GetStatus());
            }
            *fallback_sum = next.MoveValue();
          }
          any = true;
        }
      }
    }
    if (FailWithChildOf(*child_)) {
      return false;
    }
    if (fallback_sum.has_value() && fallback_sum->type == ValueType::kDouble &&
        !fallback_sum->IsNull()) {
      const double raw = fallback_sum->value.double_value;
      const double final_sum = agg_detail::NeumaierResult(raw, fallback_comp);
      if (std::isfinite(raw) && std::isinf(final_sum)) {
        return FailWith(StatusError(StatusCode::kIsInfinity,
                                    "SUM overflow: result is infinite"));
      }
      *fallback_sum = Value(final_sum);
    }
    *dst = Row({fallback_sum.has_value() ? *fallback_sum
                                         : (any ? Value(total) : Value())});
    executed_ = true;
    return true;
  }
  return NextGeneric(dst);
}

namespace {
struct AffineSumInput {
  size_t column{0};
  int64_t addend{0};
};

std::optional<std::vector<AffineSumInput>> ResolveAffineSums(
    const Schema& schema, const std::vector<NamedExpression>& aggregates) {
  std::vector<AffineSumInput> inputs;
  inputs.reserve(aggregates.size());
  bool transformed = false;
  for (const auto& named : aggregates) {
    const auto& agg = named.expression->AsAggregateExpression();
    if (agg.GetType() != AggregationType::kSum || agg.Distinct() ||
        agg.WhereFilter() || agg.NeedsGroupContext() || !agg.Child()) {
      return std::nullopt;
    }
    Expression column = agg.Child();
    int64_t addend = 0;
    if (column->Type() == TypeTag::kBinaryExp) {
      const auto& binary = column->AsBinaryExpression();
      Expression constant = binary.Right();
      column = binary.Left();
      if (binary.Op() == BinaryOperation::kAdd &&
          column->Type() == TypeTag::kConstantValue) {
        std::swap(column, constant);
      }
      if ((binary.Op() != BinaryOperation::kAdd &&
           binary.Op() != BinaryOperation::kSubtract) ||
          constant->Type() != TypeTag::kConstantValue) {
        return std::nullopt;
      }
      const Value value = constant->AsConstantValue().GetValue();
      if (value.type != ValueType::kInt64 || value.IsUnsigned()) {
        return std::nullopt;
      }
      addend = value.AsInt64();
      if (binary.Op() == BinaryOperation::kSubtract &&
          __builtin_sub_overflow(int64_t{0}, addend, &addend)) {
        return std::nullopt;
      }
      transformed = true;
    }
    if (column->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const int offset = schema.Offset(column->AsColumnValue().GetColumnName());
    if (offset < 0 ||
        schema.GetColumn(static_cast<size_t>(offset)).Type() !=
            ValueType::kInt64 ||
        schema.GetColumn(static_cast<size_t>(offset)).IsUnsigned()) {
      return std::nullopt;
    }
    inputs.push_back({.column = static_cast<size_t>(offset), .addend = addend});
  }
  return transformed ? std::optional(std::move(inputs)) : std::nullopt;
}
}  // namespace

bool AggregationExecutor::CanFoldAffineSums(
    const Schema& schema, const std::vector<NamedExpression>& aggregates) {
  return ResolveAffineSums(schema, aggregates).has_value();
}

StatusOr<bool> AggregationExecutor::TryFoldAffineSums(Row* dst) {
  const auto inputs = ResolveAffineSums(input_schema_, aggregates_);
  const auto scan = std::dynamic_pointer_cast<ParallelScan>(child_);
  if (!inputs || !scan || scan->GetLSTableStore() == nullptr) {
    return false;
  }
  const auto& store = *scan->GetLSTableStore();
  std::vector<slot_t> columns;
  columns.reserve(inputs->size());
  std::vector<size_t> input_columns;
  for (const auto& input : *inputs) {
    const slot_t column = scan->TableColumnSlot(input.column);
    const auto found = std::ranges::find(columns, column);
    const size_t index = static_cast<size_t>(found - columns.begin());
    input_columns.push_back(index);
    if (found == columns.end()) {
      columns.push_back(column);
    }
  }
  std::vector<int64_t> minima(columns.size(),
                              std::numeric_limits<int64_t>::max());
  std::vector<int64_t> maxima(columns.size(),
                              std::numeric_limits<int64_t>::min());
  size_t block_iter = 0;
  for (const auto& block : store.blocks) {
    if ((block_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    for (size_t c = 0; c < columns.size(); ++c) {
      if (columns[c] >= block.columns.size()) {
        return false;
      }
      const auto& column = block.columns[columns[c]];
      if (column.type != ValueType::kInt64 || column.is_unsigned ||
          column.int_cells.size() < block.row_count) {
        return false;
      }
      if (column.has_min_max) {
        minima[c] = std::min(minima[c], column.min_int);
        maxima[c] = std::max(maxima[c], column.max_int);
      }
    }
  }
  for (size_t i = 0; i < inputs->size(); ++i) {
    const size_t c = input_columns[i];
    if (minima[c] > maxima[c]) {
      continue;
    }
    int64_t lo = 0, hi = 0;
    if (__builtin_add_overflow(minima[c], (*inputs)[i].addend, &lo) ||
        __builtin_add_overflow(maxima[c], (*inputs)[i].addend, &hi) ||
        (lo < 0 && hi > 0)) {
      // Keep row-level expression errors and checked SUM's intermediate
      // overflow semantics. Monotone sums need only a final range check;
      // cancellation or uncertain bounds retain the ordinary evaluator.
      return false;
    }
  }
  struct alignas(64) Partial {
    platform::Int128 sum{0};
    uint64_t count{0};
  };
  const size_t workers = scan->WorkerCount();
  std::vector<Partial> partials(workers * columns.size());
  ASSIGN_OR_RETURN(
      bool, consumed,
      scan->TryFoldLSTableBlocks(
          workers,
          [&](size_t worker, const LSTablePageBlock& block,
              const uint32_t* rows, size_t count) -> Status {
            size_t row_iter = 0;
            for (size_t c = 0; c < columns.size(); ++c) {
              auto& state = partials[(worker * columns.size()) + c];
              const auto& column = block.columns[columns[c]];
              for (size_t i = 0; i < count; ++i) {
                if ((row_iter++ & 4095U) == 0) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                const size_t row = rows == nullptr ? i : rows[i];
                if (!column.IsNull(row)) {
                  state.sum += column.int_cells[row];
                  ++state.count;
                }
              }
            }
            return Status::kSuccess;
          }));
  if (!consumed) {
    return false;
  }
  std::vector<Partial> totals(columns.size());
  for (size_t worker = 0; worker < workers; ++worker) {
    for (size_t c = 0; c < columns.size(); ++c) {
      totals[c].sum += partials[(worker * columns.size()) + c].sum;
      totals[c].count += partials[(worker * columns.size()) + c].count;
    }
  }
  std::vector<Value> output;
  output.reserve(inputs->size());
  for (size_t i = 0; i < inputs->size(); ++i) {
    const auto& total = totals[input_columns[i]];
    if (total.count == 0) {
      output.emplace_back();
      continue;
    }
    const platform::Int128 sum =
        total.sum +
        (static_cast<platform::Int128>((*inputs)[i].addend) * total.count);
    if (sum < std::numeric_limits<int64_t>::min() ||
        sum > std::numeric_limits<int64_t>::max()) {
      return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
    }
    output.emplace_back(static_cast<int64_t>(sum));
  }
  *dst = Row(std::move(output));
  affine_folded_ = true;
  return true;
}

StatusOr<bool> AggregationExecutor::TryFoldDistinctColumn(Row* dst) {
  const auto scan = std::dynamic_pointer_cast<ParallelScan>(child_);
  if (!scan || scan->GetLSTableStore() == nullptr || aggregates_.size() != 1) {
    return false;
  }
  const auto& aggregate = aggregates_[0].expression->AsAggregateExpression();
  if (aggregate.GetType() != AggregationType::kCount || !aggregate.Distinct() ||
      aggregate.WhereFilter() || aggregate.NeedsGroupContext() ||
      !aggregate.Child() ||
      aggregate.Child()->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const int offset =
      input_schema_.Offset(aggregate.Child()->AsColumnValue().GetColumnName());
  if (offset < 0) {
    return false;
  }
  const Column& definition =
      input_schema_.GetColumn(static_cast<size_t>(offset));
  const ValueType type = definition.Type();
  // A raw scan column carries the stored schema's semantics. COLLATE is an
  // expression and is excluded above by the bare-column gate. INTERVAL
  // columns need semantic comparison of their encodings.
  if (definition.IsInterval() ||
      (type != ValueType::kInt64 && type != ValueType::kDate &&
       type != ValueType::kVarChar)) {
    return false;
  }
  const auto& store = *scan->GetLSTableStore();
  const slot_t column = scan->TableColumnSlot(static_cast<size_t>(offset));
  const auto& dictionary = store.dictionaries[column];
  const size_t domain = type == ValueType::kVarChar
                            ? dictionary.StringEntryCount()
                            : dictionary.IntEntryCount();
  const bool coded = dictionary.wide_code_bytes != 0 && domain != 0;
  const bool code_equality =
      coded && (type != ValueType::kVarChar || dictionary.bytewise_equality);
  if (code_equality && dictionary.code_counts.size() == domain + 1 &&
      domain <= static_cast<uint64_t>(INT64_MAX)) {
    int64_t distinct = 0;
    ASSIGN_OR_RETURN(
        bool, summarized,
        scan->TryFoldLSTableStore([&](const LSTableStore&) -> Status {
          // Physical frequencies belong to this validated
          // snapshot. The final NULL slot never contributes to
          // COUNT DISTINCT.
          for (size_t code = 0; code < domain; ++code) {
            if ((code & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            distinct += dictionary.code_counts[code] != 0;
          }
          return Status::kSuccess;
        }));
    if (summarized) {
      *dst = Row({Value(distinct)});
      return true;
    }
  }
  size_t bytes = 0;
  if (__builtin_mul_overflow(
          code_equality ? domain : static_cast<size_t>(store.total_rows),
          size_t{96}, &bytes)) {
    return false;
  }
  QueryMemoryCharge charge;
  if (!charge.TryAdd(bytes)) {
    return false;
  }
  // The immutable store owns all byte views until the fold completes. First
  // deduplicate physical strings cheaply, then canonicalize each unique value
  // once so INTERVAL-equivalent renderings retain Value's equality contract.
  std::unordered_set<std::string_view> strings;
  std::vector<uint8_t> seen_codes;
  if (coded) {
    seen_codes.resize(domain);
  }
  relational_detail::FlatIntSet integers;
  if (type != ValueType::kVarChar && seen_codes.empty()) {
    integers.Reserve(static_cast<size_t>(store.total_rows));
  }
  bool consumed = false;
  if (!seen_codes.empty()) {
    ASSIGN_OR_RETURN(
        bool, whole_store_consumed,
        scan->TryFoldLSTableStore([&](const LSTableStore&) -> Status {
          // Codes are contiguous across physical pages. The
          // reserved NULL code is outside the dictionary domain;
          // no row materialization is needed.
          if (dictionary.packed_code_bits != 0) {
            const size_t rows = dictionary.DictionaryCodeCount();
            for (size_t row = 0; row < rows; ++row) {
              if ((row & 4095U) == 0) {
                RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
              }
              const uint32_t code = dictionary.DictionaryCodeAt(row);
              if (code < domain) {
                seen_codes[code] = 1;
              }
            }
          } else {
            const auto mark = [&]<typename Code>() -> Status {
              const auto codes = dictionary.WideCodes();
              const size_t rows = codes.size() / sizeof(Code);
              for (size_t row = 0; row < rows; ++row) {
                if ((row & 4095U) == 0) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                Code code = 0;
                std::memcpy(&code, codes.data() + (row * sizeof(Code)),
                            sizeof(Code));
                if (code < domain) {
                  seen_codes[code] = 1;
                }
              }
              return Status::kSuccess;
            };
            if (dictionary.wide_code_bytes == 2) {
              RETURN_IF_FAIL(mark.template operator()<uint16_t>());
            } else {
              RETURN_IF_FAIL(mark.template operator()<uint32_t>());
            }
          }
          return Status::kSuccess;
        }));
    consumed = whole_store_consumed;
  }
  if (!consumed) {
    ASSIGN_OR_RETURN(
        bool, blocks_consumed,
        scan->TryFoldLSTableBlocks(
            1,
            [&](size_t, const LSTablePageBlock& block, const uint32_t* rows,
                size_t count) -> Status {
              const auto& data = block.columns[column];
              for (size_t i = 0; i < count; ++i) {
                if ((i & 4095U) == 0) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                const size_t row = rows == nullptr ? i : rows[i];
                if (data.IsNull(row)) {
                  continue;
                }
                if (!seen_codes.empty()) {
                  const uint32_t code = data.DictionaryCodeAt(row);
                  if (code < seen_codes.size()) {
                    seen_codes[code] = 1;
                  }
                } else if (type == ValueType::kVarChar) {
                  strings.insert(data.VarcharAt(row));
                } else {
                  integers.Insert(data.int_cells[row]);
                }
              }
              return Status::kSuccess;
            }));
    consumed = blocks_consumed;
  }
  if (!consumed) {
    return false;
  }
  size_t count = integers.Size();
  if (!seen_codes.empty() &&
      (type != ValueType::kVarChar || dictionary.bytewise_equality)) {
    count = static_cast<size_t>(std::ranges::count(seen_codes, uint8_t{1}));
  } else if (type == ValueType::kVarChar) {
    for (size_t code = 0; code < seen_codes.size(); ++code) {
      if ((code & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (seen_codes[code] != 0) {
        strings.insert(dictionary.StringEntryAt(code));
      }
    }
    std::unordered_set<Value> canonical;
    canonical.reserve(strings.size());
    size_t str_iter = 0;
    for (const auto value : strings) {
      if ((str_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      canonical.emplace(std::string(value));
    }
    count = canonical.size();
  }
  if (count > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
    return StatusError(StatusCode::kIsInfinity, "COUNT DISTINCT overflow");
  }
  *dst = Row({Value(static_cast<int64_t>(count))});
  return true;
}

StatusOr<bool> AggregationExecutor::TryFoldDateExtrema(Row* dst) {
  const auto scan = std::dynamic_pointer_cast<ParallelScan>(child_);
  if (!scan || scan->GetLSTableStore() == nullptr || aggregates_.empty()) {
    return false;
  }
  std::vector<slot_t> columns;
  columns.reserve(aggregates_.size());
  std::vector<bool> minimum;
  minimum.reserve(aggregates_.size());
  for (const auto& named : aggregates_) {
    const auto& aggregate = named.expression->AsAggregateExpression();
    if ((aggregate.GetType() != AggregationType::kMin &&
         aggregate.GetType() != AggregationType::kMax) ||
        aggregate.Distinct() || aggregate.WhereFilter() ||
        aggregate.NeedsGroupContext() || !aggregate.Child() ||
        aggregate.Child()->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int offset = input_schema_.Offset(
        aggregate.Child()->AsColumnValue().GetColumnName());
    if (offset < 0 ||
        input_schema_.GetColumn(static_cast<size_t>(offset)).Type() !=
            ValueType::kDate) {
      return false;
    }
    columns.push_back(scan->TableColumnSlot(static_cast<size_t>(offset)));
    minimum.push_back(aggregate.GetType() == AggregationType::kMin);
  }
  const size_t workers = scan->WorkerCount();
  std::vector<std::vector<Value>> values(workers,
                                         std::vector<Value>(columns.size()));
  const auto update = [&](Value& value, int64_t day, bool min) {
    if (value.IsNull() ||
        (min ? day < value.value.int_value : day > value.value.int_value)) {
      value = Value(day);
      value.type = ValueType::kDate;
    }
  };
  ASSIGN_OR_RETURN(
      bool, consumed,
      scan->TryFoldLSTableBlocks(
          workers,
          [&](size_t worker, const LSTablePageBlock& block,
              const uint32_t* rows, size_t count) -> Status {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            for (size_t c = 0; c < columns.size(); ++c) {
              const auto& data = block.columns[columns[c]];
              auto& value = values[worker][c];
              if (rows == nullptr && data.has_min_max) {
                update(value, minimum[c] ? data.min_int : data.max_int,
                       minimum[c]);
              } else {
                for (size_t i = 0; i < count; ++i) {
                  if (i > 0 && (i & 4095U) == 0) {
                    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                  }
                  const size_t row = rows == nullptr ? i : rows[i];
                  if (!data.IsNull(row)) {
                    update(value, data.int_cells[row], minimum[c]);
                  }
                }
              }
            }
            return Status::kSuccess;
          }));
  if (!consumed) {
    return false;
  }
  for (size_t w = 1; w < workers; ++w) {
    for (size_t c = 0; c < columns.size(); ++c) {
      if (!values[w][c].IsNull()) {
        update(values[0][c], values[w][c].value.int_value, minimum[c]);
      }
    }
  }
  *dst = Row(std::move(values[0]));
  return true;
}

StatusOr<bool> AggregationExecutor::TryFoldScan(Row* dst) {
  auto scan = std::dynamic_pointer_cast<ParallelScan>(child_);
  auto serial = std::dynamic_pointer_cast<FullScan>(child_);
  if (scan && all_typed_ &&
      std::ranges::all_of(inputs_, [](const AggregateInput& input) {
        return input.kind == AggregateInputKind::kCountStar;
      })) {
    // This is the exact cardinality of the immutable visible-row store, not
    // optimizer statistics. The scan rejects predicates and MVCC
    // version chains before allowing a whole-store fold.
    ASSIGN_OR_RETURN(
        bool, counted,
        scan->TryFoldLSTableStore([&](const LSTableStore& store) -> Status {
          if (store.total_rows > static_cast<uint64_t>(INT64_MAX)) {
            return Status::kIsInfinity;
          }
          *dst = Row(std::vector<Value>(
              inputs_.size(), Value(static_cast<int64_t>(store.total_rows))));
          return Status::kSuccess;
        }));
    if (counted) {
      return true;
    }
    ASSIGN_OR_RETURN(std::optional<int64_t>, selected,
                     scan->TryCountDictionaryMatches());
    if (selected) {
      *dst = Row(std::vector<Value>(inputs_.size(), Value(*selected)));
      return true;
    }
  }
  if (scan && aggregates_.size() == 1) {
    const auto& agg = aggregates_[0].expression->AsAggregateExpression();
    if (agg.GetType() == AggregationType::kCount && agg.Distinct() &&
        !agg.WhereFilter() && !agg.NeedsGroupContext() && agg.Child() &&
        agg.Child()->Type() == TypeTag::kColumnValue) {
      const int offset =
          input_schema_.Offset(agg.Child()->AsColumnValue().GetColumnName());
      if (offset >= 0) {
        const auto* encoded_store = scan->GetLSTableStore();
        if (encoded_store != nullptr &&
            encoded_store
                    ->dictionaries[scan->TableColumnSlot(
                        static_cast<size_t>(offset))]
                    .wide_code_bytes != 0) {
          ASSIGN_OR_RETURN(bool, coded_distinct, TryFoldDistinctColumn(dst));
          if (coded_distinct) {
            return true;
          }
        }
        const auto& col_def =
            input_schema_.GetColumn(static_cast<size_t>(offset));
        if ((col_def.Type() == ValueType::kInt64 ||
             col_def.Type() == ValueType::kDate) &&
            !col_def.IsUnsigned() &&
            scan->HasSignedIntegerColumn(static_cast<size_t>(offset))) {
          const auto* store = scan->GetLSTableStore();
          if (store != nullptr && !store->blocks.empty()) {
            const slot_t full_col =
                scan->TableColumnSlot(static_cast<size_t>(offset));
            int64_t global_min = std::numeric_limits<int64_t>::max();
            int64_t global_max = std::numeric_limits<int64_t>::min();
            bool valid_bounds = true;
            bool any_non_null = false;
            size_t blk_iter = 0;
            for (const LSTablePageBlock& blk : store->blocks) {
              if ((blk_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
              }
              if (blk.row_count == 0) {
                continue;
              }
              if (full_col >= blk.columns.size()) {
                valid_bounds = false;
                break;
              }
              const LSTableColumnBlock& col = blk.columns[full_col];
              if (!col.has_min_max) {
                valid_bounds = false;
                break;
              }
              any_non_null = true;
              global_min = std::min(global_min, col.min_int);
              global_max = std::max(global_max, col.max_int);
            }
            if (valid_bounds && !any_non_null) {
              ASSIGN_OR_RETURN(
                  bool, empty_consumed,
                  scan->TryFoldLSTableBlocks(
                      1, [](size_t, const LSTablePageBlock&, const uint32_t*,
                            size_t) { return Status::kSuccess; }));
              if (empty_consumed) {
                *dst = Row({Value(int64_t{0})});
                return true;
              }
            } else if (valid_bounds && global_max >= global_min) {
              const platform::Int128 span128 =
                  static_cast<platform::Int128>(global_max) -
                  static_cast<platform::Int128>(global_min) + 1;
              if (span128 > 0 && span128 <= 1048576) {
                const auto span = static_cast<size_t>(span128);
                const size_t workers = std::max<size_t>(
                    1,
                    std::min<size_t>(ParallelWorkerCount(scan->WorkerCount()),
                                     QueryMemoryBudget::Global().Remaining() /
                                         std::max<size_t>(1, span * 4)));
                std::vector<std::vector<uint8_t>> worker_seen(
                    workers, std::vector<uint8_t>(span, 0));
                ASSIGN_OR_RETURN(
                    bool, consumed_distinct,
                    scan->TryFoldLSTableBlocks(
                        workers,
                        [&](size_t w, const LSTablePageBlock& blk,
                            const uint32_t* rows, size_t count) -> Status {
                          const LSTableColumnBlock& col = blk.columns[full_col];
                          uint8_t* __restrict seen = worker_seen[w].data();
                          const int64_t* __restrict cells =
                              col.int_cells.data();
                          for (size_t base = 0; base < count; base += 4096) {
                            RETURN_IF_FAIL(
                                Transaction::CheckThreadStatementTimeout());
                            const size_t end =
                                std::min(count, base + size_t{4096});
                            if (rows == nullptr && !col.has_null) {
                              for (size_t r = base; r < end; ++r) {
                                seen[static_cast<size_t>(cells[r] -
                                                         global_min)] = 1;
                              }
                            } else if (rows == nullptr) {
                              for (size_t r = base; r < end; ++r) {
                                if (!col.IsNull(r)) {
                                  seen[static_cast<size_t>(cells[r] -
                                                           global_min)] = 1;
                                }
                              }
                            } else if (!col.has_null) {
                              for (size_t i = base; i < end; ++i) {
                                seen[static_cast<size_t>(cells[rows[i]] -
                                                         global_min)] = 1;
                              }
                            } else {
                              for (size_t i = base; i < end; ++i) {
                                const uint32_t r = rows[i];
                                if (!col.IsNull(r)) {
                                  seen[static_cast<size_t>(cells[r] -
                                                           global_min)] = 1;
                                }
                              }
                            }
                          }
                          return Status::kSuccess;
                        }));
                if (consumed_distinct) {
                  uint8_t* __restrict merged = worker_seen[0].data();
                  for (size_t w = 1; w < workers; ++w) {
                    const uint8_t* __restrict src = worker_seen[w].data();
                    for (size_t k = 0; k < span; ++k) {
                      if ((k & 4095U) == 0) {
                        RETURN_IF_FAIL(
                            Transaction::CheckThreadStatementTimeout());
                      }
                      merged[k] |= src[k];
                    }
                  }
                  int64_t distinct_count = 0;
                  for (size_t k = 0; k < span; ++k) {
                    if ((k & 4095U) == 0) {
                      RETURN_IF_FAIL(
                          Transaction::CheckThreadStatementTimeout());
                    }
                    distinct_count += merged[k];
                  }
                  *dst = Row({Value(distinct_count)});
                  return true;
                }
              }
            }
          }
        }
      }
    }
  }
  ASSIGN_OR_RETURN(bool, distinct_folded, TryFoldDistinctColumn(dst));
  if (distinct_folded) {
    return true;
  }
  ASSIGN_OR_RETURN(bool, date_folded, TryFoldDateExtrema(dst));
  if (date_folded) {
    return true;
  }
  if (!all_typed_ || (!scan && !serial)) {
    return false;
  }
  for (size_t i = 0; i < inputs_.size(); ++i) {
    const auto type =
        aggregates_[i].expression->AsAggregateExpression().GetType();
    if (inputs_[i].kind == AggregateInputKind::kCountStar) {
      continue;
    }
    if (inputs_[i].kind != AggregateInputKind::kTypedColumn ||
        inputs_[i].type != ValueType::kInt64 ||
        input_schema_.GetColumn(inputs_[i].column).IsUnsigned() ||
        (scan && !scan->HasSignedIntegerColumn(inputs_[i].column)) ||
        (serial &&
         (inputs_[i].column >= serial->OutputSchema().ColumnCount() ||
          serial->OutputSchema().GetColumn(inputs_[i].column).Type() !=
              ValueType::kInt64 ||
          serial->OutputSchema().GetColumn(inputs_[i].column).IsUnsigned())) ||
        (type != AggregationType::kCount && type != AggregationType::kSum &&
         type != AggregationType::kMin && type != AggregationType::kMax)) {
      return false;
    }
  }
  // Merge morsels in physical order. Prefix extrema preserve checked SUM's
  // *intermediate* overflow, including cancellation across morsel boundaries.
  struct alignas(64) Partial {
    platform::Int128 sum{0};
    platform::Int128 low{0};
    platform::Int128 high{0};
    uint64_t count{0};
    int64_t min{std::numeric_limits<int64_t>::max()};
    int64_t max{std::numeric_limits<int64_t>::min()};
  };
  const size_t width = inputs_.size();
  const size_t worker_count = scan ? scan->WorkerCount() : 1;
  const size_t morsel_count =
      scan ? std::max(scan->MorselCount(), worker_count) : 1;
  const size_t columns =
      scan ? scan->OutputColumnCount() : serial->OutputSchema().ColumnCount();
  const size_t maximum = std::numeric_limits<size_t>::max();
  if (width > maximum / sizeof(Partial)) {
    return false;
  }
  const size_t partial_bytes = width * sizeof(Partial);
  if (morsel_count > maximum / partial_bytes) {
    return false;
  }
  const size_t states_bytes = morsel_count * partial_bytes;
  if (columns > maximum / (kDefaultVectorSize * 9)) {
    return false;
  }
  const size_t batch_bytes = columns * kDefaultVectorSize * 9;
  if ((batch_bytes != 0U) &&
      worker_count > (maximum - states_bytes) / batch_bytes) {
    return false;
  }
  const size_t bytes = states_bytes + (worker_count * batch_bytes);
  QueryMemoryCharge charge;
  if (!charge.TryAdd(bytes)) {
    return false;
  }
  std::vector<Partial> partials(morsel_count * width);
  const auto consume = [&](size_t morsel,
                           const TypedCellBatch& batch) -> Status {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    for (size_t i = 0; i < width; ++i) {
      const AggregateInput& input = inputs_[i];
      Partial& partial = partials[(morsel * width) + i];
      if (input.kind == AggregateInputKind::kCountStar) {
        partial.count += batch.rows;
        continue;
      }
      if (input.column >= batch.stride ||
          batch.slot_types[input.column] != ValueType::kInt64 ||
          batch.slot_unsigned[input.column]) {
        return StatusError(StatusCode::kRuntimeError,
                           "typed aggregate input layout mismatch");
      }
      const auto type =
          aggregates_[i].expression->AsAggregateExpression().GetType();
      for (size_t row = 0; row < batch.rows; ++row) {
        if (row > 0 && (row & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        const size_t cell = (row * batch.stride) + input.column;
        if (batch.nulls[cell]) {
          continue;
        }
        const int64_t value = batch.cells[cell];
        ++partial.count;
        if (type == AggregationType::kSum) {
          partial.sum += value;
          partial.low = std::min(partial.low, partial.sum);
          partial.high = std::max(partial.high, partial.sum);
        } else if (type == AggregationType::kMin) {
          partial.min = std::min(partial.min, value);
        } else if (type == AggregationType::kMax) {
          partial.max = std::max(partial.max, value);
        }
      }
    }
    return Status::kSuccess;
  };
  bool consumed = false;
  if (scan) {
    const auto consume_lstable = [&](size_t worker, const LSTablePageBlock& blk,
                                     const uint32_t* rows,
                                     size_t count) -> Status {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      for (size_t i = 0; i < width; ++i) {
        const AggregateInput& input = inputs_[i];
        Partial& partial = partials[(worker * width) + i];
        if (input.kind == AggregateInputKind::kCountStar) {
          partial.count += count;
          continue;
        }
        const slot_t full_col = scan->TableColumnSlot(input.column);
        if (full_col >= blk.columns.size()) {
          return StatusError(StatusCode::kRuntimeError,
                             "lstable aggregate column out of range");
        }
        const LSTableColumnBlock& col = blk.columns[full_col];
        const auto type =
            aggregates_[i].expression->AsAggregateExpression().GetType();
        if (!col.has_null && type == AggregationType::kSum && col.has_min_max &&
            count <= (size_t{1} << 16) && col.min_int >= 0 &&
            col.max_int <= (std::numeric_limits<int64_t>::max() >> 16)) {
          partial.count += count;
          const int64_t* __restrict cells = col.int_cells.data();
          int64_t blk_sum = 0;
          if (rows == nullptr) {
            for (size_t base = 0; base < count; base += 4096) {
              if (base > 0) {
                RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
              }
              const size_t end = std::min(count, base + size_t{4096});
              for (size_t r = base; r < end; ++r) {
                blk_sum += cells[r];
              }
            }
          } else {
            for (size_t idx = 0; idx < count; ++idx) {
              if (idx > 0 && (idx & 4095U) == 0) {
                RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
              }
              blk_sum += cells[rows[idx]];
            }
          }
          partial.sum += blk_sum;
          partial.high = std::max(partial.high, partial.sum);
          continue;
        }
        if (rows == nullptr && !col.has_null) {
          partial.count += count;
          if (type == AggregationType::kCount) {
            continue;
          }
          if (type == AggregationType::kMin && col.has_min_max) {
            partial.min = std::min(partial.min, col.min_int);
            continue;
          }
          if (type == AggregationType::kMax && col.has_min_max) {
            partial.max = std::max(partial.max, col.max_int);
            continue;
          }
        }
        for (size_t idx = 0; idx < count; ++idx) {
          if (idx > 0 && (idx & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const uint32_t r = rows ? rows[idx] : static_cast<uint32_t>(idx);
          if (col.IsNull(r)) {
            continue;
          }
          const int64_t value = col.int_cells[r];
          ++partial.count;
          if (type == AggregationType::kSum) {
            partial.sum += value;
            partial.low = std::min(partial.low, partial.sum);
            partial.high = std::max(partial.high, partial.sum);
          } else if (type == AggregationType::kMin) {
            partial.min = std::min(partial.min, value);
          } else if (type == AggregationType::kMax) {
            partial.max = std::max(partial.max, value);
          }
        }
      }
      return Status::kSuccess;
    };
    std::vector<slot_t> required_columns;
    required_columns.reserve(inputs_.size());
    for (const auto& input : inputs_) {
      if (input.kind != AggregateInputKind::kCountStar) {
        required_columns.push_back(scan->TableColumnSlot(input.column));
      }
    }
    ASSIGN_OR_RETURN(bool, lstable_consumed,
                     scan->TryFoldLSTableBlocks(worker_count, consume_lstable,
                                                &required_columns));
    consumed = lstable_consumed;
  }
  if (!consumed) {
    if (scan && scan->HasRowFilter()) {
      return false;
    }
    ASSIGN_OR_RETURN(bool, typed_consumed,
                     scan ? scan->TryFoldTypedMorsels(consume)
                          : serial->TryFoldTypedBatches(consume));
    consumed = typed_consumed;
  }
  if (!consumed) {
    return false;
  }
  std::vector<Value> result;
  result.reserve(width);
  for (size_t i = 0; i < width; ++i) {
    const auto type =
        aggregates_[i].expression->AsAggregateExpression().GetType();
    platform::Int128 total = 0;
    uint64_t count = 0;
    int64_t min = std::numeric_limits<int64_t>::max();
    int64_t max = std::numeric_limits<int64_t>::min();
    for (size_t m = 0; m < morsel_count; ++m) {
      if ((m & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const Partial& partial = partials[(m * width) + i];
      if (type == AggregationType::kSum &&
          (total + partial.low < std::numeric_limits<int64_t>::min() ||
           total + partial.high > std::numeric_limits<int64_t>::max())) {
        return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
      }
      total += partial.sum;
      count += partial.count;
      min = std::min(min, partial.min);
      max = std::max(max, partial.max);
    }
    if (type == AggregationType::kCount) {
      if (count > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return StatusError(StatusCode::kIsInfinity, "integer count overflow");
      }
      result.emplace_back(static_cast<int64_t>(count));
    } else if (count == 0) {
      result.emplace_back();
    } else {
      result.emplace_back(type == AggregationType::kSum
                              ? static_cast<int64_t>(total)
                          : type == AggregationType::kMin ? min
                                                          : max);
    }
  }
  *dst = Row(std::move(result));
  return true;
}

namespace {

// int64 accumulation mirrors Value::operator+ overflow semantics.
StatusOr<int64_t> CheckedAdd(int64_t lhs, int64_t rhs) {
  int64_t result = 0;
  if (__builtin_add_overflow(lhs, rhs, &result)) {
    return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
  }
  return result;
}

// The typed fast path handles COUNT/SUM/AVG plus MIN/MAX, BIT_* and
// LOGICAL_* (see the case list below). Everything else — STRING_AGG,
// COUNTIF, ARRAY_AGG, statistical and sketch aggregates — routes through the
// general accumulator, which owns NULL/DISTINCT/HAVING/ORDER-BY semantics.
// Keep this list in sync with the switch: adding a kind here requires its
// NaN/collation/three-valued semantics to be handled in the typed kernel too.
bool IsTypedAggregate(AggregationType type) {
  switch (type) {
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
      return true;
    default:
      return false;
  }
}

}  // namespace

bool AggregationExecutor::AccumulateTypedBatch(std::vector<Value>* results,
                                               std::vector<int64_t>* counts,
                                               AggCompensatedState* comp_state,
                                               const DataChunk& chunk) const {
  if (!all_typed_) {
    return false;
  }
  const size_t rows = chunk.Size();
  if (rows == 0) {
    return true;
  }
  // Bind every column reference first: a batch whose runtime storage does
  // not match the declared numeric type must fall back wholesale, before any
  // accumulator state has moved. Keep the validated pointers so the second
  // loop reads the same storage that was type-checked (re-resolving through
  // chunk.ColumnAt could pick up a promoted/rebound column after the check).
  std::vector<const ColumnVector*> bound_columns(inputs_.size(), nullptr);
  for (size_t i = 0; i < inputs_.size(); ++i) {
    const AggregateInput& input = inputs_[i];
    if (input.kind != AggregateInputKind::kTypedColumn) {
      continue;
    }
    const ColumnVector* column = &chunk.ColumnAt(input.column);
    bound_columns[i] = column;
    const ValueType actual = column->Type();
    // Heterogeneous columns store mixed types under type_ == kNull and must
    // defer to the generic per-row path; only a genuine all-null kNull column
    // can be skipped cleanly.
    if (column->IsHeterogeneous() ||
        (actual != input.type && actual != ValueType::kNull)) {
      return false;
    }
  }
  for (size_t i = 0; i < inputs_.size(); ++i) {
    const AggregateInput& input = inputs_[i];
    const auto& agg = aggregates_[i].expression->AsAggregateExpression();
    if (input.kind == AggregateInputKind::kCountStar) {
      (*results)[i].value.int_value += static_cast<int64_t>(rows);
      continue;
    }
    if (input.kind == AggregateInputKind::kTypedConstant) {
      const Value& constant = input.constant;
      switch (agg.GetType()) {
        case AggregationType::kCount:
          (*results)[i].value.int_value += static_cast<int64_t>(rows);
          break;
        case AggregationType::kSum:
          if (constant.type == ValueType::kInt64) {
            if (constant.IsUnsigned()) {
              uint64_t scaled = 0;
              if (__builtin_mul_overflow(
                      static_cast<uint64_t>(rows),
                      static_cast<uint64_t>(constant.value.int_value),
                      &scaled)) {
                return FailWith(StatusError(StatusCode::kIsInfinity,
                                            "uint64 overflow in SUM"));
              }
              const uint64_t prior =
                  (*results)[i].IsNull()
                      ? 0
                      : static_cast<uint64_t>((*results)[i].value.int_value);
              uint64_t next = 0;
              if (__builtin_add_overflow(prior, scaled, &next)) {
                return FailWith(StatusError(StatusCode::kIsInfinity,
                                            "uint64 overflow in SUM"));
              }
              (*results)[i] = Value(static_cast<int64_t>(next)).WithUnsigned();
            } else {
              int64_t scaled = 0;
              if (__builtin_mul_overflow(static_cast<int64_t>(rows),
                                         constant.value.int_value, &scaled)) {
                return FailWith(StatusError(StatusCode::kIsInfinity,
                                            "integer overflow in SUM"));
              }
              StatusOr<int64_t> acc =
                  (*results)[i].IsNull()
                      ? CheckedAdd(0, scaled)
                      : CheckedAdd((*results)[i].value.int_value, scaled);
              if (!acc.HasValue()) {
                return FailWith(acc.GetStatus());
              }
              (*results)[i] = Value(acc.MoveValue());
            }
          } else {
            // Fold the constant once per row with Neumaier compensation.
            const double c = constant.value.double_value;
            double running =
                (*results)[i].IsNull() ? 0.0 : (*results)[i].value.double_value;
            double& comp = comp_state->dbl_comp[i];
            size_t start_r = 0;
            if ((*results)[i].IsNull() && rows > 0) {
              running = c;
              comp = 0.0;
              start_r = 1;
            }
            for (size_t r = start_r; r < rows; ++r) {
              if ((r & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  return FailWith(ts);
                }
              }
              if (const Status st =
                      agg_detail::CheckedNeumaierSumAdd(running, comp, c);
                  st != Status::kSuccess) {
                return FailWith(st);
              }
            }
            if (rows > 0) {
              (*results)[i] = Value(running);
            }
          }
          break;
        case AggregationType::kAvg: {
          if (constant.type == ValueType::kInt64 &&
              comp_state->avg_all_int[i]) {
            const platform::Int128 per_row =
                constant.IsUnsigned()
                    ? static_cast<platform::Int128>(
                          static_cast<uint64_t>(constant.value.int_value))
                    : static_cast<platform::Int128>(constant.value.int_value);
            comp_state->avg_int128[i] +=
                per_row * static_cast<platform::Int128>(rows);
            (*counts)[i] += static_cast<int64_t>(rows);
            break;
          }
          if (comp_state->avg_all_int[i]) {
            if ((*counts)[i] > 0) {
              agg_detail::FlushInt128ToDoubleComp(
                  comp_state->avg_int128[i], (*results)[i].value.double_value,
                  comp_state->dbl_comp[i]);
            }
            comp_state->avg_all_int[i] = false;
          }
          const double c =
              constant.type == ValueType::kInt64
                  ? (constant.IsUnsigned()
                         ? static_cast<double>(
                               static_cast<uint64_t>(constant.value.int_value))
                         : static_cast<double>(constant.value.int_value))
                  : constant.value.double_value;
          for (size_t r = 0; r < rows; ++r) {
            if ((r & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                return FailWith(ts);
              }
            }
            agg_detail::NeumaierAdd((*results)[i].value.double_value,
                                    comp_state->dbl_comp[i], c);
          }
          (*counts)[i] += static_cast<int64_t>(rows);
          break;
        }
        case AggregationType::kMin:
        case AggregationType::kMax:
          // Constant argument: the result is the constant itself.
          (*results)[i] = constant;
          break;
        case AggregationType::kBitAnd:
          if (rows > 0) {
            const auto bits = static_cast<uint64_t>(constant.value.int_value);
            if ((*results)[i].IsNull()) {
              (*results)[i] = constant;
            } else {
              const auto acc =
                  static_cast<uint64_t>((*results)[i].value.int_value) & bits;
              Value v(static_cast<int64_t>(acc));
              if (constant.IsUnsigned()) {
                v = v.WithUnsigned();
              }
              (*results)[i] = v;
            }
          }
          break;
        case AggregationType::kBitOr:
          if (rows > 0) {
            const auto bits = static_cast<uint64_t>(constant.value.int_value);
            if ((*results)[i].IsNull()) {
              (*results)[i] = constant;
            } else {
              const auto acc =
                  static_cast<uint64_t>((*results)[i].value.int_value) | bits;
              Value v(static_cast<int64_t>(acc));
              if (constant.IsUnsigned()) {
                v = v.WithUnsigned();
              }
              (*results)[i] = v;
            }
          }
          break;
        case AggregationType::kBitXor:
          if (rows > 0) {
            const uint64_t bits =
                (rows & 1U) != 0
                    ? static_cast<uint64_t>(constant.value.int_value)
                    : uint64_t{0};
            if ((*results)[i].IsNull()) {
              Value v(static_cast<int64_t>(bits));
              if (constant.IsUnsigned()) {
                v = v.WithUnsigned();
              }
              (*results)[i] = v;
            } else {
              const auto acc =
                  static_cast<uint64_t>((*results)[i].value.int_value) ^ bits;
              Value v(static_cast<int64_t>(acc));
              if (constant.IsUnsigned()) {
                v = v.WithUnsigned();
              }
              (*results)[i] = v;
            }
          }
          break;
        case AggregationType::kLogicalAnd:
          if (rows > 0) {
            if ((*results)[i].IsNull() || !constant.Truthy()) {
              (*results)[i] =
                  Value(constant.Truthy() ? int64_t{1} : int64_t{0});
            }
          }
          break;
        case AggregationType::kLogicalOr:
          if (rows > 0) {
            if ((*results)[i].IsNull() || constant.Truthy()) {
              (*results)[i] =
                  Value(constant.Truthy() ? int64_t{1} : int64_t{0});
            }
          }
          break;
        default:
          // Non-typed aggregate kinds are handled by the generic path.
          break;
      }
      continue;
    }
    const ColumnVector& column = *bound_columns[i];
    if (column.Type() == ValueType::kNull) {
      continue;  // all-null batch
    }
    const bool is_int = column.Type() == ValueType::kInt64;
    const std::vector<int64_t>& integers = column.IntegerData();
    const std::vector<double>& doubles = column.DoubleData();
    switch (agg.GetType()) {
      case AggregationType::kCount: {
        int64_t non_null = 0;
        for (size_t row = 0; row < rows; ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (!column.IsNull(row)) {
            ++non_null;
          }
        }
        (*results)[i].value.int_value += non_null;
        break;
      }
      case AggregationType::kSum: {
        // Accumulate straight into the running total, row by row. Folding a
        // batch into a fresh 0 and only checking batch_sum + total changes
        // the observable overflow verdict: e.g. [MAX] then [5,-5] folds to
        // MAX+0 (no error) where the row-order canonical raises on MAX+5.
        // Per-row checked adds match AggregateAccumulator exactly, regardless
        // of how the input is split into batches.
        Value& total = (*results)[i];
        bool any = false;
        if (is_int) {
          if (column.IsUnsigned()) {
            uint64_t running =
                total.IsNull() ? 0
                               : static_cast<uint64_t>(total.value.int_value);
            for (size_t row = 0; row < rows; ++row) {
              if ((row & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  return FailWith(ts);
                }
              }
              if (column.IsNull(row)) {
                continue;
              }
              const auto value = static_cast<uint64_t>(integers[row]);
              if (running > std::numeric_limits<uint64_t>::max() - value) {
                return FailWith(StatusError(StatusCode::kIsInfinity,
                                            "uint64 overflow in SUM"));
              }
              running += value;
              any = true;
            }
            if (any) {
              total = Value(static_cast<int64_t>(running)).WithUnsigned();
            }
          } else {
            int64_t running = total.IsNull() ? 0 : total.value.int_value;
            for (size_t row = 0; row < rows; ++row) {
              if ((row & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  return FailWith(ts);
                }
              }
              if (column.IsNull(row)) {
                continue;
              }
              StatusOr<int64_t> next = CheckedAdd(running, integers[row]);
              if (!next.HasValue()) {
                return FailWith(next.GetStatus());
              }
              running = next.Value();
              any = true;
            }
            if (any) {
              total = Value(running);
            }
          }
        } else {
          double running = total.IsNull() ? 0.0 : total.value.double_value;
          double& comp = comp_state->dbl_comp[i];
          const bool was_null = total.IsNull();
          for (size_t row = 0; row < rows; ++row) {
            if ((row & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                return FailWith(ts);
              }
            }
            if (column.IsNull(row)) {
              continue;
            }
            if (was_null && !any) {
              running = doubles[row];
              comp = 0.0;
            } else if (const Status st = agg_detail::CheckedNeumaierSumAdd(
                           running, comp, doubles[row]);
                       st != Status::kSuccess) {
              return FailWith(st);
            }
            any = true;
          }
          if (any) {
            total = Value(running);
          }
        }
        break;
      }
      case AggregationType::kAvg: {
        if (is_int && comp_state->avg_all_int[i]) {
          platform::Int128& sum128 = comp_state->avg_int128[i];
          for (size_t row = 0; row < rows; ++row) {
            if ((row & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                return FailWith(ts);
              }
            }
            if (column.IsNull(row)) {
              continue;
            }
            sum128 += column.IsUnsigned()
                          ? static_cast<platform::Int128>(
                                static_cast<uint64_t>(integers[row]))
                          : static_cast<platform::Int128>(integers[row]);
            ++(*counts)[i];
          }
          break;
        }
        if (comp_state->avg_all_int[i]) {
          if ((*counts)[i] > 0) {
            agg_detail::FlushInt128ToDoubleComp(
                comp_state->avg_int128[i], (*results)[i].value.double_value,
                comp_state->dbl_comp[i]);
          }
          comp_state->avg_all_int[i] = false;
        }
        double& total = (*results)[i].value.double_value;
        double& comp = comp_state->dbl_comp[i];
        for (size_t row = 0; row < rows; ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (column.IsNull(row)) {
            continue;
          }
          agg_detail::NeumaierAdd(
              total, comp,
              is_int ? (column.IsUnsigned()
                            ? static_cast<double>(
                                  static_cast<uint64_t>(integers[row]))
                            : static_cast<double>(integers[row]))
                     : doubles[row]);
          ++(*counts)[i];
        }
        break;
      }
      case AggregationType::kMin: {
        Value& best = (*results)[i];
        for (size_t row = 0; row < rows; ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (column.IsNull(row)) {
            continue;
          }
          if (is_int) {
            const int64_t candidate = integers[row];
            if (column.IsUnsigned()) {
              if (best.IsNull() ||
                  static_cast<uint64_t>(candidate) <
                      static_cast<uint64_t>(best.value.int_value)) {
                best = Value(candidate).WithUnsigned();
              }
            } else {
              if (best.IsNull() || candidate < best.value.int_value) {
                best = Value(candidate);
              }
            }
          } else {
            const double candidate = doubles[row];
            // GoogleSQL: any NaN in the group makes MIN/MAX NaN.  NaN fails
            // every comparison, so seed the result explicitly (the ground
            // truth accumulator in expression_eval does the same).
            if (std::isnan(candidate)) {
              best = Value(std::numeric_limits<double>::quiet_NaN());
              continue;
            }
            if (best.IsNull() || candidate < best.value.double_value) {
              best = Value(candidate);
            }
          }
        }
        break;
      }
      case AggregationType::kMax: {
        Value& best = (*results)[i];
        for (size_t row = 0; row < rows; ++row) {
          if ((row & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              return FailWith(ts);
            }
          }
          if (column.IsNull(row)) {
            continue;
          }
          if (is_int) {
            const int64_t candidate = integers[row];
            if (column.IsUnsigned()) {
              if (best.IsNull() || static_cast<uint64_t>(best.value.int_value) <
                                       static_cast<uint64_t>(candidate)) {
                best = Value(candidate).WithUnsigned();
              }
            } else {
              if (best.IsNull() || best.value.int_value < candidate) {
                best = Value(candidate);
              }
            }
          } else {
            const double candidate = doubles[row];
            if (std::isnan(candidate)) {
              best = Value(std::numeric_limits<double>::quiet_NaN());
              continue;
            }
            if (best.IsNull() || best.value.double_value < candidate) {
              best = Value(candidate);
            }
          }
        }
        break;
      }
      case AggregationType::kBitAnd: {
        const Value batch_val = column.AggregateBitAnd();
        if (!batch_val.IsNull()) {
          if ((*results)[i].IsNull()) {
            (*results)[i] =
                column.IsUnsigned() ? batch_val.WithUnsigned() : batch_val;
          } else {
            Value res = Value(static_cast<int64_t>(
                (*results)[i].value.int_value & batch_val.value.int_value));
            if (column.IsUnsigned()) {
              res = res.WithUnsigned();
            }
            (*results)[i] = res;
          }
        }
        break;
      }
      case AggregationType::kBitOr: {
        const Value batch_val = column.AggregateBitOr();
        if (!batch_val.IsNull()) {
          if ((*results)[i].IsNull()) {
            (*results)[i] =
                column.IsUnsigned() ? batch_val.WithUnsigned() : batch_val;
          } else {
            Value res = Value(static_cast<int64_t>(
                (*results)[i].value.int_value | batch_val.value.int_value));
            if (column.IsUnsigned()) {
              res = res.WithUnsigned();
            }
            (*results)[i] = res;
          }
        }
        break;
      }
      case AggregationType::kBitXor: {
        const Value batch_val = column.AggregateBitXor();
        if (!batch_val.IsNull()) {
          if ((*results)[i].IsNull()) {
            (*results)[i] =
                column.IsUnsigned() ? batch_val.WithUnsigned() : batch_val;
          } else {
            Value res = Value(static_cast<int64_t>(
                (*results)[i].value.int_value ^ batch_val.value.int_value));
            if (column.IsUnsigned()) {
              res = res.WithUnsigned();
            }
            (*results)[i] = res;
          }
        }
        break;
      }
      case AggregationType::kLogicalAnd: {
        const Value batch_val = column.AggregateLogicalAnd();
        if (!batch_val.IsNull()) {
          if ((*results)[i].IsNull()) {
            (*results)[i] = batch_val;
          } else if (batch_val.value.int_value == 0) {
            (*results)[i] = Value(int64_t{0});
          }
        }
        break;
      }
      case AggregationType::kLogicalOr: {
        const Value batch_val = column.AggregateLogicalOr();
        if (!batch_val.IsNull()) {
          if ((*results)[i].IsNull()) {
            (*results)[i] = batch_val;
          } else if (batch_val.value.int_value != 0) {
            (*results)[i] = Value(int64_t{1});
          }
        }
        break;
      }
      default:
        // Only the typed aggregate kinds can reach this fast path.
        break;
    }
  }
  return true;
}

bool AggregationExecutor::NextGeneric(Row* dst) {
  std::vector<Value> results;
  results.resize(aggregates_.size());
  std::vector<int64_t> counts(aggregates_.size(), 0);
  AggCompensatedState comp{
      std::vector<double>(aggregates_.size(), 0.0),
      std::vector<platform::Int128>(aggregates_.size(), 0),
      std::vector<bool>(aggregates_.size(), true),
  };
  std::vector<relational_detail::DistinctValueSet> distinct_values(
      aggregates_.size());
  QueryMemoryCharge distinct_charge;
  // General accumulators for aggregate kinds the typed switches do not
  // model (kept in aggregate order).
  std::vector<std::unique_ptr<relational_detail::AggregateAccumulator>>
      accumulators(aggregates_.size());
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    const auto& agg = aggregates_[i].expression->AsAggregateExpression();
    // If binding could not prove the input column type (CTAS and some
    // subquery schemas deliberately use kNull as an "unknown" type), keep
    // SUM/AVG in the generic accumulator.  Otherwise the inline typed switch
    // silently treats a UINT64 bit pattern as signed INT64 and can miss the
    // required overflow error.
    if (IsTypedAggregate(agg.GetType()) && !agg.NeedsGroupContext() &&
        (inputs_[i].kind != AggregateInputKind::kGeneric || agg.Distinct())) {
      continue;
    }
    accumulators[i] = std::make_unique<relational_detail::AggregateAccumulator>(
        &aggregates_[i].expression->AsAggregateExpression(), &input_schema_);
  }
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    const auto& agg = aggregates_[i].expression->AsAggregateExpression();
    switch (agg.GetType()) {
      case AggregationType::kCount:
        results[i] = Value(0);
        break;
      case AggregationType::kAvg:
        results[i] = Value(0.0);
        break;
      case AggregationType::kSum:
      case AggregationType::kMin:
      case AggregationType::kMax:
      case AggregationType::kBitAnd:
      case AggregationType::kBitOr:
      case AggregationType::kBitXor:
      case AggregationType::kLogicalAnd:
      case AggregationType::kLogicalOr:
        results[i] = Value();
        break;
      default:
        // Generic aggregates are initialized by their accumulator.
        break;
    }
  }
  while (true) {
    bool has_batch = false;
    try {
      has_batch = (child_->NextBatch(&input_batch_) != 0);
    } catch (const std::exception& err) {
      return FailWith(StatusError(StatusCode::kInvalidArgument, err.what()));
    }
    if (!has_batch) {
      break;
    }
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      return FailWith(ts);
    }
    input_rows_ += input_batch_.Size();
    if (AccumulateTypedBatch(&results, &counts, &comp, input_batch_)) {
      continue;
    }
    if (GetStatus() != Status::kSuccess) {
      return false;
    }
    bool all_done = true;
    for (size_t k = 0; k < aggregates_.size(); ++k) {
      if (accumulators[k] == nullptr || !accumulators[k]->IsDone()) {
        all_done = false;
        break;
      }
    }
    if (all_done && !aggregates_.empty()) {
      break;
    }
    Status agg_error{Status::kSuccess};
    auto eval_input = [&](const Expression& e,
                          const Row& row) -> std::optional<Value> {
      StatusOr<Value> v = e->TryEvaluate(row, input_schema_);
      if (!v.HasValue()) {
        agg_error = v.GetStatus();
        return std::nullopt;
      }
      return v.MoveValue();
    };
    for (size_t row_index = 0; row_index < input_batch_.Size(); ++row_index) {
      if ((row_index & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          return FailWith(ts);
        }
      }
      std::optional<Row> materialized;
      auto materialize = [&]() -> const Row& {
        if (!materialized) {
          materialized = input_batch_.RowAt(row_index);
        }
        return *materialized;
      };
      for (size_t i = 0; i < aggregates_.size(); ++i) {
        const auto& agg = aggregates_[i].expression->AsAggregateExpression();
        // Non-typed aggregates own their full semantics via the accumulator.
        if (accumulators[i]) {
          if (accumulators[i]->IsDone()) {
            continue;
          }
          if (agg.WhereFilter()) {
            std::optional<Value> keep =
                eval_input(agg.WhereFilter(), materialize());
            if (!keep.has_value()) {
              return FailWith(agg_error);
            }
            if (!relational_detail::Truthy(*keep)) {
              continue;
            }
          }
          relational_detail::AggregateInput input;
          if (!IsCountStar(agg)) {
            std::optional<Value> value = eval_input(agg.Child(), materialize());
            if (!value.has_value()) {
              return FailWith(agg_error);
            }
            input.value = std::move(*value);
          } else {
            input.value = Value(1);
          }
          if (agg.Having() != AggregateHavingModifier::kNone &&
              agg.HavingCondition()) {
            std::optional<Value> cond =
                eval_input(agg.HavingCondition(), materialize());
            if (!cond.has_value()) {
              return FailWith(agg_error);
            }
            input.condition = std::move(*cond);
          }
          for (const auto& term : agg.InnerOrderBy()) {
            std::optional<Value> key =
                eval_input(term.expression, materialize());
            if (!key.has_value()) {
              return FailWith(agg_error);
            }
            input.order_keys.push_back(std::move(*key));
          }
          if (agg.GetType() == AggregationType::kStringAgg &&
              agg.SecondaryArg()) {
            std::optional<Value> aux =
                eval_input(agg.SecondaryArg(), materialize());
            if (!aux.has_value()) {
              return FailWith(agg_error);
            }
            input.auxiliary = std::move(*aux);
          }
          for (const Expression& extra : agg.TrailingArgs()) {
            if (extra) {
              std::optional<Value> trail = eval_input(extra, materialize());
              if (!trail.has_value()) {
                return FailWith(agg_error);
              }
              input.trailing_values.push_back(std::move(*trail));
            }
          }
          try {
            if (Status st = accumulators[i]->Add(std::move(input));
                st != Status::kSuccess) {
              return FailWith(st);
            }
          } catch (const std::exception& err) {
            return FailWith(
                StatusError(StatusCode::kInvalidArgument, err.what()));
          }
          continue;
        }
        if (agg.WhereFilter()) {
          std::optional<Value> keep =
              eval_input(agg.WhereFilter(), materialize());
          if (!keep.has_value()) {
            return FailWith(agg_error);
          }
          if (!relational_detail::Truthy(*keep)) {
            continue;
          }
        }
        Value val;
        if (IsCountStar(agg)) {
          val = Value(1);
        } else if (agg.Child()->Type() == TypeTag::kColumnValue) {
          // T3950: precomputed slot instead of a per-row name scan.
          const int offset = inputs_[i].generic_column;
          if (offset >= 0 &&
              static_cast<size_t>(offset) < input_batch_.ColumnCount()) {
            val = input_batch_.ColumnAt(static_cast<size_t>(offset))
                      .ValueAt(row_index);
          } else {
            std::optional<Value> value = eval_input(agg.Child(), materialize());
            if (!value.has_value()) {
              return FailWith(agg_error);
            }
            val = std::move(*value);
          }
        } else {
          std::optional<Value> value = eval_input(agg.Child(), materialize());
          if (!value.has_value()) {
            return FailWith(agg_error);
          }
          val = std::move(*value);
        }
        if (val.IsNull()) {
          continue;
        }
        if (agg.Distinct()) {
          Value canonical = agg_detail::CanonicalizeDistinctDeep(val);
          const auto [it, inserted] =
              distinct_values[i].insert(std::move(canonical));
          if (!inserted) {
            continue;
          }
          const size_t bytes = EstimateValueBytes(*it);
          if (!distinct_charge.TryAdd(bytes)) {
            distinct_values[i].erase(it);
            return FailWith(StatusError(
                StatusCode::kMemoryLimitExceeded,
                "aggregation distinct values exceed query memory budget"));
          }
        }
        switch (agg.GetType()) {
          case AggregationType::kSum:
          case AggregationType::kAvg:
            // SUM/AVG are numeric aggregates; reading the union of a
            // non-numeric value would be garbage (SUM(varchar) must not
            // degrade to string concatenation).
            if (val.type != ValueType::kInt64 &&
                val.type != ValueType::kDouble &&
                val.type != ValueType::kNumeric) {
              return FailWith(StatusError(StatusCode::kInvalidArgument,

                                          "numeric value required"));
            }
            break;
          default:
            break;
        }
        switch (agg.GetType()) {
          case AggregationType::kSum:
            if (results[i].IsNull()) {
              results[i] = val;
              comp.dbl_comp[i] = 0.0;
            } else if (val.type == ValueType::kDouble &&
                       results[i].type == ValueType::kDouble) {
              double running = results[i].value.double_value;
              if (const Status st = agg_detail::CheckedNeumaierSumAdd(
                      running, comp.dbl_comp[i], val.value.double_value);
                  st != Status::kSuccess) {
                return FailWith(st);
              }
              results[i] = Value(running);
            } else if ((val.type == ValueType::kNumeric ||
                        results[i].type == ValueType::kNumeric) &&
                       val.type != ValueType::kDouble &&
                       results[i].type != ValueType::kDouble) {
              const Numeric128 lhs =
                  results[i].type == ValueType::kNumeric
                      ? results[i].value.numeric_value
                      : (results[i].IsUnsigned()
                             ? Numeric128::FromUint64(
                                   static_cast<uint64_t>(
                                       results[i].value.int_value),
                                   0)
                             : Numeric128::FromInt64(results[i].value.int_value,
                                                     0));
              const Numeric128 rhs =
                  val.type == ValueType::kNumeric
                      ? val.value.numeric_value
                      : (val.IsUnsigned()
                             ? Numeric128::FromUint64(
                                   static_cast<uint64_t>(val.value.int_value),
                                   0)
                             : Numeric128::FromInt64(val.value.int_value, 0));
              StatusOr<Numeric128> next = Numeric128::Add(lhs, rhs);
              if (!next.HasValue()) {
                return FailWith(next.GetStatus());
              }
              results[i] = Value::Numeric(next.Value());
            } else {
              // TryArithmetic reports INT64 overflow as a Status (the
              // throwing operator+ would escape NextBatch as an exception).
              StatusOr<Value> next =
                  results[i].TryArithmetic(val, BinaryOperation::kAdd);
              if (!next.HasValue()) {
                return FailWith(next.GetStatus());
              }
              results[i] = next.MoveValue();
            }
            break;
          case AggregationType::kAvg:
            if (val.type == ValueType::kNumeric) {
              if (counts[i] == 0) {
                results[i] = val;
                comp.avg_all_int[i] = false;
              } else if (comp.avg_all_int[i]) {
                StatusOr<Numeric128> prior =
                    agg_detail::Int128ToNumeric(comp.avg_int128[i]);
                if (prior.HasValue()) {
                  StatusOr<Numeric128> next =
                      Numeric128::Add(prior.Value(), val.value.numeric_value);
                  if (!next.HasValue()) {
                    return FailWith(next.GetStatus());
                  }
                  results[i] = Value::Numeric(next.Value());
                } else {
                  agg_detail::FlushInt128ToDoubleComp(
                      comp.avg_int128[i], results[i].value.double_value,
                      comp.dbl_comp[i]);
                  agg_detail::NeumaierAdd(results[i].value.double_value,
                                          comp.dbl_comp[i],
                                          val.value.numeric_value.ToDouble());
                }
                comp.avg_all_int[i] = false;
              } else if (results[i].type == ValueType::kNumeric) {
                StatusOr<Numeric128> next = Numeric128::Add(
                    results[i].value.numeric_value, val.value.numeric_value);
                if (!next.HasValue()) {
                  return FailWith(next.GetStatus());
                }
                results[i] = Value::Numeric(next.Value());
              } else {
                agg_detail::NeumaierAdd(results[i].value.double_value,
                                        comp.dbl_comp[i],
                                        val.value.numeric_value.ToDouble());
              }
            } else if (results[i].type == ValueType::kNumeric) {
              if (val.type == ValueType::kDouble) {
                comp.avg_all_int[i] = false;
                results[i] = Value(results[i].value.numeric_value.ToDouble());
                comp.dbl_comp[i] = 0.0;
                agg_detail::NeumaierAdd(results[i].value.double_value,
                                        comp.dbl_comp[i],
                                        val.value.double_value);
              } else {
                const Numeric128 rhs =
                    val.IsUnsigned()
                        ? Numeric128::FromUint64(
                              static_cast<uint64_t>(val.value.int_value), 0)
                        : Numeric128::FromInt64(val.value.int_value, 0);
                StatusOr<Numeric128> next =
                    Numeric128::Add(results[i].value.numeric_value, rhs);
                if (!next.HasValue()) {
                  return FailWith(next.GetStatus());
                }
                results[i] = Value::Numeric(next.Value());
              }
            } else if (val.type != ValueType::kDouble && comp.avg_all_int[i]) {
              comp.avg_int128[i] +=
                  val.IsUnsigned()
                      ? static_cast<platform::Int128>(
                            static_cast<uint64_t>(val.value.int_value))
                      : static_cast<platform::Int128>(val.value.int_value);
            } else {
              if (comp.avg_all_int[i]) {
                if (counts[i] > 0) {
                  agg_detail::FlushInt128ToDoubleComp(
                      comp.avg_int128[i], results[i].value.double_value,
                      comp.dbl_comp[i]);
                }
                comp.avg_all_int[i] = false;
              }
              agg_detail::NeumaierAdd(
                  results[i].value.double_value, comp.dbl_comp[i],
                  val.type == ValueType::kDouble
                      ? val.value.double_value
                      : (val.IsUnsigned()
                             ? static_cast<double>(
                                   static_cast<uint64_t>(val.value.int_value))
                             : static_cast<double>(val.value.int_value)));
            }
            ++counts[i];
            break;
          case AggregationType::kMin:
            if (val.IsArray()) {
              return FailWith(
                  StatusError(StatusCode::kInvalidArgument,
                              "MIN does not support ARRAY arguments"));
            }
            if (val.type == ValueType::kDouble &&
                std::isnan(val.value.double_value)) {
              // Any NaN makes the group MIN/MAX NaN (see ground truth).
              results[i] = Value(std::numeric_limits<double>::quiet_NaN());
              break;
            }
            if (results[i].type == ValueType::kDouble &&
                std::isnan(results[i].value.double_value)) {
              break;  // NaN best wins; comparisons would be unsound.
            }
            if (results[i].IsNull()) {
              results[i] = val;
            } else {
              StatusOr<bool> less = val.TryLess(results[i]);
              if (!less.HasValue()) {
                return FailWith(less.GetStatus());
              }
              if (less.Value()) {
                results[i] = val;
              }
            }
            break;
          case AggregationType::kMax:
            if (val.IsArray()) {
              return FailWith(
                  StatusError(StatusCode::kInvalidArgument,
                              "MAX does not support ARRAY arguments"));
            }
            if (val.type == ValueType::kDouble &&
                std::isnan(val.value.double_value)) {
              results[i] = Value(std::numeric_limits<double>::quiet_NaN());
              break;
            }
            if (results[i].type == ValueType::kDouble &&
                std::isnan(results[i].value.double_value)) {
              break;
            }
            if (results[i].IsNull()) {
              results[i] = val;
            } else {
              StatusOr<bool> less = results[i].TryLess(val);
              if (!less.HasValue()) {
                return FailWith(less.GetStatus());
              }
              if (less.Value()) {
                results[i] = val;
              }
            }
            break;
          case AggregationType::kCount:
            ++results[i].value.int_value;
            break;
          // PRODUCTION FIX: when a typed aggregate shares the row-wise loop
          // with a generic one (mixed SELECT list), the typed aggregate owns
          // no row accumulator; without these cases BIT_*/LOGICAL_* silently
          // produced NULL.
          case AggregationType::kBitAnd:
          case AggregationType::kBitOr:
          case AggregationType::kBitXor: {
            if (val.IsNull()) {
              break;
            }
            if (val.type != ValueType::kInt64) {
              return FailWith(
                  StatusError(StatusCode::kInvalidArgument,
                              "BIT aggregate requires an integer argument"));
            }
            const int64_t v = val.value.int_value;
            int64_t& cur = results[i].value.int_value;
            if (results[i].IsNull()) {
              results[i] =
                  val.IsUnsigned() ? Value(v).WithUnsigned() : Value(v);
            } else if (agg.GetType() == AggregationType::kBitAnd) {
              cur &= v;
              if (val.IsUnsigned()) {
                results[i] = results[i].WithUnsigned();
              }
            } else if (agg.GetType() == AggregationType::kBitOr) {
              cur |= v;
              if (val.IsUnsigned()) {
                results[i] = results[i].WithUnsigned();
              }
            } else {
              cur ^= v;
              if (val.IsUnsigned()) {
                results[i] = results[i].WithUnsigned();
              }
            }
            break;
          }
          case AggregationType::kLogicalAnd:
            if (!val.IsNull()) {
              const int64_t b = val.Truthy() ? int64_t{1} : int64_t{0};
              if (results[i].IsNull() || b == 0) {
                results[i] = Value(b);
              }
            }
            break;
          case AggregationType::kLogicalOr:
            if (!val.IsNull()) {
              const int64_t b = val.Truthy() ? int64_t{1} : int64_t{0};
              if (results[i].IsNull() || b != 0) {
                results[i] = Value(b);
              }
            }
            break;
          default:
            // Other aggregate kinds are owned by their accumulator.
            break;
        }
      }
    }
  }
  if (FailWithChildOf(*child_)) {
    return false;
  }
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    if (accumulators[i] != nullptr) {
      continue;
    }
    const auto& agg = aggregates_[i].expression->AsAggregateExpression();
    switch (agg.GetType()) {
      case AggregationType::kSum:
        if (results[i].type == ValueType::kDouble && !results[i].IsNull()) {
          const double raw = results[i].value.double_value;
          const double final_sum =
              agg_detail::NeumaierResult(raw, comp.dbl_comp[i]);
          if (std::isfinite(raw) && std::isinf(final_sum)) {
            return FailWith(StatusError(StatusCode::kIsInfinity,
                                        "SUM overflow: result is infinite"));
          }
          results[i] = Value(final_sum);
        }
        break;
      case AggregationType::kAvg:
        if (counts[i] == 0) {
          results[i] = Value();
        } else if (results[i].type == ValueType::kNumeric) {
          StatusOr<Numeric128> avg =
              Numeric128::Divide(results[i].value.numeric_value,
                                 Numeric128::FromInt64(counts[i], 0));
          if (!avg.HasValue()) {
            return FailWith(avg.GetStatus());
          }
          results[i] = Value::Numeric(avg.Value());
        } else if (comp.avg_all_int[i]) {
          results[i] = Value(
              agg_detail::FinalizeInt128Avg(comp.avg_int128[i], counts[i]));
        } else {
          results[i] =
              Value(agg_detail::NeumaierResult(results[i].value.double_value,
                                               comp.dbl_comp[i]) /
                    static_cast<double>(counts[i]));
        }
        break;
      default:
        // NOP
        break;
    }
  }
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    if (accumulators[i]) {
      try {
        StatusOr<Value> finished_value = accumulators[i]->TryFinish();
        if (!finished_value.HasValue()) {
          return FailWith(finished_value.GetStatus());
        }
        results[i] = finished_value.MoveValue();
      } catch (const std::exception& err) {
        return FailWith(StatusError(StatusCode::kInvalidArgument, err.what()));
      }
    }
  }

  *dst = Row(results);
  executed_ = true;
  return true;
}

size_t AggregationExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  Row row;
  if (!Execute(&row)) {
    return 0;
  }
  destination->Append(std::move(row));
  return 1;
}

void AggregationExecutor::Dump(std::ostream& o, int indent) const {
  // The Cascades path only creates scalar aggregates (no GROUP BY keys).
  o << "Aggregate strategy=scalar {";
  for (const auto& agg : aggregates_) {
    o << "\n"
      << Indent(static_cast<size_t>(indent) + 2) << agg.name << ": "
      << *agg.expression;
  }
  o << "\n" << Indent(static_cast<size_t>(indent)) << "}";
  // T1793: input_rows_ is a measured counter; rendering it before any drain
  // (plain EXPLAIN) would print an unexecuted operator as a zero-row
  // profile.  Only surface it after rows have actually been consumed.
  if (input_rows_ > 0) {
    o << " (input_rows=" << input_rows_ << ")";
  }
  o << "\n";
  child_->Dump(o, indent + 2);
}

}  // namespace tinylamb
