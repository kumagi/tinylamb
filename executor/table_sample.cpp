#include "executor/table_sample.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ostream>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/executor_base.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

StatusOr<double> NumericValue(const Value& value) {
  if (value.IsNull()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TABLESAMPLE requires non-null size");
  }
  if (value.type == ValueType::kInt64) {
    return value.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                    value.value.int_value))
                              : static_cast<double>(value.value.int_value);
  }
  if (value.type == ValueType::kDouble) {
    return value.value.double_value;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "TABLESAMPLE size must be numeric");
}

StatusOr<uint64_t> NonnegativeInteger(const Value& value,
                                      std::string_view name) {
  if (value.IsNull() || value.type != ValueType::kInt64) {
    return StatusError(StatusCode::kInvalidArgument,
                       std::string(name) + " must be a non-null integer");
  }
  if (!value.IsUnsigned() && value.value.int_value < 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       std::string(name) + " must be non-negative");
  }
  return static_cast<uint64_t>(value.value.int_value);
}

double ToUnit(uint64_t bits) {
  return static_cast<double>(bits >> 11) * 0x1.0p-53;
}

Status BudgetError(const char* kind) {
  return StatusError(
      StatusCode::kMemoryLimitExceeded,
      std::string(kind) + " TABLESAMPLE exceeds query memory budget");
}

}  // namespace

TableSampleExecutor::TableSampleExecutor(TransactionContext& context,
                                         Executor child, Schema child_schema,
                                         TableSampleSpec spec)
    : context_(context),
      child_(std::move(child)),
      child_schema_(std::move(child_schema)),
      spec_(std::move(spec)),
      random_(std::random_device{}()) {
  output_schema_ = child_schema_;
  if (spec_.with_weight) {
    std::vector<Column> columns;
    columns.reserve(static_cast<size_t>(child_schema_.ColumnCount()) + 1U);
    for (size_t i = 0; i < child_schema_.ColumnCount(); ++i) {
      columns.push_back(child_schema_.GetColumn(i));
    }
    // Match SamplePlan::BuildSchema: a mixed-qualifier child must still give
    // the weight column a real relation qualifier.
    std::string qualifier;
    for (size_t i = 0; i < child_schema_.ColumnCount(); ++i) {
      if (!child_schema_.GetColumn(i).Name().schema.empty()) {
        qualifier = child_schema_.GetColumn(i).Name().schema;
        break;
      }
    }
    columns.emplace_back(ColumnName(qualifier, spec_.weight_alias),
                         ValueType::kDouble);
    output_schema_ = Schema("", std::move(columns));
  }
}

size_t TableSampleExecutor::PartitionHash::operator()(const Row& row) const {
  uint64_t hash = 14695981039346656037ULL;  // FNV-1a offset basis
  for (const Value& value : row.values_) {
    hash ^=
        std::hash<Value>{}(relational_detail::CanonicalDistinctValue(value));
    hash *= 1099511628211ULL;
  }
  return static_cast<size_t>(hash);
}

bool TableSampleExecutor::PartitionEqual::operator()(const Row& left,
                                                     const Row& right) const {
  if (left.values_.size() != right.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < left.values_.size(); ++i) {
    if (!relational_detail::DistinctValueEqual{}(left.values_[i],
                                                 right.values_[i])) {
      return false;
    }
  }
  return true;
}

uint64_t TableSampleExecutor::Mix(uint64_t value) { return SplitMix64(value); }

double TableSampleExecutor::NextUnit() { return ToUnit(random_()); }

uint64_t TableSampleExecutor::NextPriority(const RowPosition& position,
                                           uint64_t ordinal) {
  if (!seed_.has_value()) {
    return random_();
  }
  uint64_t identity = ordinal;
  if (position.IsValid()) {
    // Mix page_id and slot at full width (slots can exceed 16 bits).
    identity = HashCombine64(Mix(static_cast<uint64_t>(position.page_id)),
                             static_cast<uint64_t>(position.slot));
  }
  return Mix(*seed_ ^ Mix(identity));
}

Status TableSampleExecutor::Initialize() {
  if (initialized_) {
    return initialization_status_;
  }
  auto run = [&]() -> Status {
    if (!spec_.size) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TABLESAMPLE requires a size expression");
    }
    const bool reservoir = spec_.method == TableSampleMethod::kReservoir;
    if (reservoir != (spec_.unit == TableSampleUnit::kRows)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TABLESAMPLE method and unit are incompatible");
    }
    ASSIGN_OR_RETURN(Value, sv,
                     (spec_.size->TryEvaluate(Row(), child_schema_)));
    if (reservoir) {
      ASSIGN_OR_RETURN(uint64_t, rows,
                       (NonnegativeInteger(sv, "RESERVOIR size")));
      rows_ = static_cast<size_t>(
          std::min<uint64_t>(rows, std::numeric_limits<size_t>::max()));
    } else {
      ASSIGN_OR_RETURN(double, pct, (NumericValue(sv)));
      if (!std::isfinite(pct) || pct < 0.0 || pct > 100.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PERCENT value must be in the range [0, 100]");
      }
      probability_ = pct / 100.0;
    }
    if (spec_.repeatable_seed) {
      ASSIGN_OR_RETURN(
          Value, seed_v,
          ((*spec_.repeatable_seed)->TryEvaluate(Row(), child_schema_)));
      ASSIGN_OR_RETURN(uint64_t, parsed,
                       (NonnegativeInteger(seed_v, "REPEATABLE")));
      seed_ = parsed;
      random_.seed(*seed_);
    }
    if (spec_.partition_by.empty()) {
      partitions_.emplace(Row{}, 0);
      partition_states_.emplace_back();
    }
    return Status::kSuccess;
  };
  initialization_status_ = run();
  initialized_ = (initialization_status_ == Status::kSuccess);
  return initialization_status_;
}

StatusOr<size_t> TableSampleExecutor::PartitionFor(const Row& row) {
  if (spec_.partition_by.empty()) {
    return 0;
  }
  Row key;
  key.values_.reserve(spec_.partition_by.size());
  relational_detail::Scope scope{
      .row = &row, .schema = &child_schema_, .outer = nullptr};
  for (const Expression& expression : spec_.partition_by) {
    ASSIGN_OR_RETURN(Value, value,
                     (relational_detail::TryEvaluate(expression, scope, nullptr,
                                                     context_, {})));
    key.values_.push_back(relational_detail::CanonicalDistinctValue(value));
  }
  if (const auto it = partitions_.find(key); it != partitions_.end()) {
    return it->second;
  }
  if (!charge_.TryAdd(EstimateRowBytesFast(key) + sizeof(PartitionState) +
                      64)) {
    return BudgetError("RESERVOIR");
  }
  const size_t next_id = partition_states_.size();
  partitions_.emplace(std::move(key), next_id);
  partition_states_.emplace_back();
  return next_id;
}

Status TableSampleExecutor::MaterializeReservoir() {
  if (reservoir_ready_) {
    return Status::kSuccess;
  }
  if (reservoir_status_ != Status::kSuccess) {
    return reservoir_status_;
  }
  auto run = [&]() -> Status {
    if (rows_ == 0) {
      return Status::kSuccess;
    }
    DataChunk input;
    while (true) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      const size_t count = child_->NextBatch(&input, kDefaultVectorSize);
      if (count == 0) {
        RETURN_IF_FAIL(child_->GetStatus());
        break;
      }
      for (size_t i = 0; i < count; ++i) {
        const Row row = input.RowAt(i);
        ASSIGN_OR_RETURN(size_t, partition, (PartitionFor(row)));
        const RowPosition pos = input.PositionAt(i);
        const uint64_t ord = ordinal_++;
        Candidate cand{.row = row,
                       .position = pos,
                       .priority = NextPriority(pos, ord),
                       .ordinal = ord,
                       .partition = partition};
        PartitionState& st = partition_states_[partition];
        ++st.seen;
        const size_t bytes = EstimateRowBytesFast(cand.row) + sizeof(Candidate);
        if (st.candidates.size() < rows_) {
          if (!charge_.TryAdd(bytes)) {
            return BudgetError("RESERVOIR");
          }
          cand.charged_bytes = bytes;
          st.candidates.push(std::move(cand));
        } else if (!st.candidates.empty() &&
                   cand.priority < st.candidates.top().priority) {
          const size_t ev = st.candidates.top().charged_bytes;
          if (bytes > ev && !charge_.TryAdd(bytes - ev)) {
            return BudgetError("RESERVOIR");
          }
          if (ev > bytes) {
            charge_.Release(ev - bytes);
          }
          st.candidates.pop();
          cand.charged_bytes = bytes;
          st.candidates.push(std::move(cand));
        }
      }
    }
    for (const auto& [_, partition] : partitions_) {
      PartitionState& st = partition_states_[partition];
      st.selected = st.candidates.size();
      while (!st.candidates.empty()) {
        output_rows_.push_back(st.candidates.top());
        st.candidates.pop();
      }
    }
    const bool all_valid = std::ranges::all_of(
        output_rows_, [](const Candidate& c) { return c.position.IsValid(); });
    std::ranges::stable_sort(
        output_rows_, [&](const Candidate& a, const Candidate& b) {
          if (!all_valid) {
            return a.ordinal < b.ordinal;
          }
          return std::tie(a.position.page_id, a.position.slot) <
                 std::tie(b.position.page_id, b.position.slot);
        });
    return Status::kSuccess;
  };
  reservoir_status_ = run();
  reservoir_ready_ = (reservoir_status_ == Status::kSuccess);
  return reservoir_status_;
}

size_t TableSampleExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  if (max_rows == 0) {
    return 0;
  }
  destination->Reset(output_schema_, max_rows);
  auto fail = [&](const Status& st) -> size_t {
    destination->Reset(output_schema_, max_rows);
    FailWith(st);
    return 0;
  };
  if (const Status st = Initialize(); st != Status::kSuccess) {
    return fail(st);
  }
  if (spec_.method == TableSampleMethod::kReservoir) {
    if (const Status st = MaterializeReservoir(); st != Status::kSuccess) {
      return fail(st);
    }
    while (output_offset_ < output_rows_.size() &&
           destination->Size() < max_rows) {
      Candidate& cand = output_rows_[output_offset_++];
      const RowPosition pos = cand.position;
      Row row = std::move(cand.row);
      if (spec_.with_weight) {
        const PartitionState& st = partition_states_[cand.partition];
        row.values_.emplace_back(st.selected == 0
                                     ? 1.0
                                     : static_cast<double>(st.seen) /
                                           static_cast<double>(st.selected));
      }
      destination->Append(std::move(row), pos);
    }
    return destination->Size();
  }

  if (probability_ <= 0.0) {
    return 0;
  }
  const bool block_level = spec_.method == TableSampleMethod::kSystem;
  DataChunk input;
  while (destination->Size() < max_rows) {
    const size_t count =
        child_->NextBatch(&input, max_rows - destination->Size());
    if (count == 0) {
      if (child_->GetStatus() != Status::kSuccess) {
        return fail(child_->GetStatus());
      }
      break;
    }
    for (size_t i = 0; i < count; ++i) {
      const RowPosition pos = input.PositionAt(i);
      double unit = 0.0;
      if (probability_ < 1.0) {
        if (block_level && pos.IsValid()) {
          const auto page_key = static_cast<uint64_t>(pos.page_id);
          auto it = page_decisions_.find(page_key);
          if (it == page_decisions_.end()) {
            if (!charge_.TryAdd(64)) {
              return fail(BudgetError("SYSTEM"));
            }
            const uint64_t pri =
                seed_.has_value() ? Mix(*seed_ ^ Mix(page_key)) : random_();
            it = page_decisions_.emplace(page_key, ToUnit(pri) < probability_)
                     .first;
          }
          if (!it->second) {
            ++ordinal_;
            continue;
          }
        } else if (seed_.has_value()) {
          unit = ToUnit(NextPriority(pos, ordinal_++));
        } else {
          unit = NextUnit();
          ++ordinal_;
        }
      }
      if (probability_ >= 1.0 || unit < probability_) {
        Row row = input.RowAt(i);
        if (spec_.with_weight) {
          row.values_.emplace_back(1.0 / probability_);
        }
        destination->Append(std::move(row), pos);
      }
    }
  }
  return destination->Size();
}

void TableSampleExecutor::Dump(std::ostream& o, int indent) const {
  o << "Sample: ";
  spec_.Dump(o);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  child_->Dump(o, indent + 2);
}

}  // namespace tinylamb
