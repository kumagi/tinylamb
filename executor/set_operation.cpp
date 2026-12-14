/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "set_operation.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <ostream>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exc_shim.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/set_operation.hpp"
#include "executor/detail/relation.hpp"
#include "executor/distinct.hpp"
#include "executor/executor_base.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

constexpr size_t kSetOperationPartitions = 32;

constexpr size_t kMaxSetValueDepth = 64;

void CombineSetHash(size_t* seed, size_t value_hash) {
  *seed = HashCombine64(*seed, value_hash);
}

size_t SetValueHash(const Value& value, size_t depth = 0) {
  if (value.IsNull()) {
    return 0x9e3779b97f4a7c15ULL;
  }
  if (depth >= kMaxSetValueDepth) {
    return std::hash<Value>{}(value);
  }
  if (value.type == ValueType::kVarChar) {
    if (value.IsInterval()) {
      const auto parsed = IntervalValue::TryParse(value.value.varchar_value);
      if (parsed.HasValue()) {
        size_t seed = 0;
        for (const int64_t part : {parsed.Value().months, parsed.Value().days,
                                   parsed.Value().nanos}) {
          CombineSetHash(&seed, std::hash<int64_t>{}(part));
        }
        return seed;
      }
      return std::hash<Value>{}(value);
    }
    // Fold every non-interval text cell, tagged or not, including values
    // nested inside STRUCT/ARRAY, so CI peers always land in the same bucket.
    return HashFoldedForCollation(value.value.varchar_value);
  }
  if (value.type == ValueType::kArray) {
    size_t seed =
        std::hash<Value>{}(Value::Array({}, value.ArrayElementSqlType()));
    for (const Value& element : value.ArrayElements()) {
      CombineSetHash(&seed, SetValueHash(element, depth + 1));
    }
    return seed;
  }
  if (value.type == ValueType::kStruct) {
    size_t seed = 0x517cc1b727220a95ULL ^ value.StructFields().size();
    for (const auto& [name, field] : value.StructFields()) {
      (void)name;
      CombineSetHash(&seed, SetValueHash(field, depth + 1));
    }
    return seed;
  }
  return std::hash<Value>{}(value);
}

bool SetValueEqual(const Value& left, const Value& right, size_t depth = 0) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() && right.IsNull();
  }
  if (depth >= kMaxSetValueDepth) {
    return CompareForOrderBy(left, right) == 0;
  }
  if (left.type == ValueType::kStruct && right.type == ValueType::kStruct) {
    const auto& lf = left.StructFields();
    const auto& rf = right.StructFields();
    if (lf.size() != rf.size()) {
      return false;
    }
    for (size_t i = 0; i < lf.size(); ++i) {
      if (!SetValueEqual(lf[i].second, rf[i].second, depth + 1)) {
        return false;
      }
    }
    return true;
  }
  if (left.type == ValueType::kArray && right.type == ValueType::kArray) {
    if (Value::Array({}, left.ArrayElementSqlType()) !=
        Value::Array({}, right.ArrayElementSqlType())) {
      return false;
    }
    const auto& le = left.ArrayElements();
    const auto& re = right.ArrayElements();
    if (le.size() != re.size()) {
      return false;
    }
    for (size_t i = 0; i < le.size(); ++i) {
      if (!SetValueEqual(le[i], re[i], depth + 1)) {
        return false;
      }
    }
    return true;
  }
  return EqualUnderCollation(left, right);
}

// Set operations use SQL equality, which folds case-insensitive VARCHAR text
// (including inside STRUCT and ARRAY values). The hash must fold the same text
// or CI peers land in different shards / spill partitions.
struct SetOperationRowHash {
  size_t operator()(const Row& row) const {
    size_t seed = row.values_.size();
    for (const Value& value : row.values_) {
      CombineSetHash(&seed, SetValueHash(value));
    }
    return seed;
  }
};

StatusOr<ValueType> CommonSetValueType(ValueType left, ValueType right) {
  if (left == ValueType::kNull) {
    return right;
  }
  if (right == ValueType::kNull || left == right) {
    return left;
  }
  if ((left == ValueType::kInt64 && right == ValueType::kDouble) ||
      (left == ValueType::kDouble && right == ValueType::kInt64)) {
    return ValueType::kDouble;
  }
  // A typed DATE column followed by an untyped string literal keeps the
  // typed side's domain. Converting DATE back to STRING loses date
  // comparison semantics after CREATE TABLE AS SELECT.
  const bool left_text = left == ValueType::kVarChar;
  const bool right_text = right == ValueType::kVarChar;
  if ((left == ValueType::kDate && right_text) ||
      (right == ValueType::kDate && left_text)) {
    return ValueType::kDate;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "set operation inputs have incompatible types");
}

}  // namespace

bool SetOperationRowEqual::operator()(const Row& left, const Row& right) const {
  if (left.values_.size() != right.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < left.values_.size(); ++i) {
    const Value& a = left.values_[i];
    const Value& b = right.values_[i];
    if (a.type != b.type) {
      return false;
    }
    if (!SetValueEqual(a, b)) {
      return false;
    }
  }
  return true;
}

Status SetOperationExecutor::MaterializeRows(
    std::vector<std::vector<Positioned>> rows) {
  if (rows.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "set operation needs at least one source");
  }
  size_t total_rows = 0;
  for (const auto& source : rows) {
    total_rows += source.size();
  }
  const size_t workers =
      total_rows < 16384 ? 1 : ParallelWorkerCount(total_rows / 4096);
  size_t width = 0;
  bool width_known = false;
  for (const auto& source : rows) {
    if (!source.empty()) {
      width = source.front().row.values_.size();
      width_known = true;
      break;
    }
  }
  if (width_known) {
    if (workers <= 1) {
      size_t width_iter = 0;
      for (const auto& source : rows) {
        for (const Positioned& item : source) {
          if ((width_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (item.row.values_.size() != width) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "set operation inputs must have the same column count");
          }
        }
      }
      std::vector<ValueType> common_types(width, ValueType::kNull);
      size_t type_iter = 0;
      for (const auto& source : rows) {
        for (const Positioned& item : source) {
          if ((type_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          for (size_t column = 0; column < width; ++column) {
            ASSIGN_OR_RETURN(
                ValueType, common,
                (CommonSetValueType(common_types[column],
                                    item.row.values_[column].type)));
            common_types[column] = common;
          }
        }
      }
      size_t coerce_iter = 0;
      for (auto& source : rows) {
        for (Positioned& item : source) {
          if ((coerce_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          for (size_t column = 0; column < width; ++column) {
            Value& value = item.row.values_[column];
            if (value.IsNull() || value.type == common_types[column]) {
              continue;
            }
            if (common_types[column] == ValueType::kDouble &&
                value.type == ValueType::kInt64) {
              value = Value(value.IsUnsigned()
                                ? static_cast<double>(static_cast<uint64_t>(
                                      value.value.int_value))
                                : static_cast<double>(value.value.int_value));
              continue;
            }
            if (common_types[column] == ValueType::kDate &&
                value.type == ValueType::kVarChar) {
              ASSIGN_OR_RETURN(Value, date_value,
                               (Value::TryDate(value.value.varchar_value)));
              value = std::move(date_value);
              continue;
            }
            return StatusError(
                StatusCode::kInvalidArgument,
                "set operation value cannot be coerced to common type");
          }
        }
      }
    } else {
      std::vector<std::vector<ValueType>> worker_types(
          workers, std::vector<ValueType>(width, ValueType::kNull));
      std::vector<Status> worker_errors(workers, Status::kSuccess);
      std::vector<uint8_t> worker_mixed(workers, 0);
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        auto& local_types = worker_types[w];
        size_t iter = 0;
        for (const auto& source : rows) {
          const size_t lo = (source.size() * w) / workers;
          const size_t hi = (source.size() * (w + 1)) / workers;
          for (size_t i = lo; i < hi; ++i) {
            if ((iter++ & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                worker_errors[w] = ts;
                return;
              }
            }
            const Row& r = source[i].row;
            if (r.values_.size() != width) {
              worker_errors[w] = StatusError(
                  StatusCode::kInvalidArgument,
                  "set operation inputs must have the same column count");
              return;
            }
            for (size_t column = 0; column < width; ++column) {
              const ValueType vt = r.values_[column].type;
              if (vt == ValueType::kNull || vt == local_types[column]) {
                continue;
              }
              if (local_types[column] == ValueType::kNull) {
                local_types[column] = vt;
                continue;
              }
              StatusOr<ValueType> common =
                  CommonSetValueType(local_types[column], vt);
              if (!common.HasValue()) {
                worker_errors[w] = common.GetStatus();
                return;
              }
              local_types[column] = common.Value();
              worker_mixed[w] = 1;
            }
          }
        }
      }));
      for (const Status& st : worker_errors) {
        if (st != Status::kSuccess) {
          return st;
        }
      }
      std::vector<ValueType> common_types(width, ValueType::kNull);
      for (size_t w = 0; w < workers; ++w) {
        for (size_t column = 0; column < width; ++column) {
          ASSIGN_OR_RETURN(ValueType, common,
                           (CommonSetValueType(common_types[column],
                                               worker_types[w][column])));
          common_types[column] = common;
        }
      }
      bool any_coercion =
          std::ranges::any_of(worker_mixed, [](uint8_t m) { return m != 0; });
      for (size_t w = 0; !any_coercion && w < workers; ++w) {
        for (size_t column = 0; column < width; ++column) {
          if (worker_types[w][column] != ValueType::kNull &&
              worker_types[w][column] != common_types[column]) {
            any_coercion = true;
            break;
          }
        }
      }
      if (any_coercion) {
        std::fill(worker_errors.begin(), worker_errors.end(), Status::kSuccess);
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
          size_t iter = 0;
          for (auto& source : rows) {
            const size_t lo = (source.size() * w) / workers;
            const size_t hi = (source.size() * (w + 1)) / workers;
            for (size_t i = lo; i < hi; ++i) {
              if ((iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  worker_errors[w] = ts;
                  return;
                }
              }
              Row& r = source[i].row;
              for (size_t column = 0; column < width; ++column) {
                Value& value = r.values_[column];
                if (value.IsNull() || value.type == common_types[column]) {
                  continue;
                }
                if (common_types[column] == ValueType::kDouble &&
                    value.type == ValueType::kInt64) {
                  value =
                      Value(value.IsUnsigned()
                                ? static_cast<double>(static_cast<uint64_t>(
                                      value.value.int_value))
                                : static_cast<double>(value.value.int_value));
                  continue;
                }
                if (common_types[column] == ValueType::kDate &&
                    value.type == ValueType::kVarChar) {
                  StatusOr<Value> date_value =
                      Value::TryDate(value.value.varchar_value);
                  if (!date_value.HasValue()) {
                    worker_errors[w] = date_value.GetStatus();
                    return;
                  }
                  value = date_value.MoveValue();
                  continue;
                }
                worker_errors[w] = StatusError(
                    StatusCode::kInvalidArgument,
                    "set operation value cannot be coerced to common type");
                return;
              }
            }
          }
        }));
        for (const Status& st : worker_errors) {
          if (st != Status::kSuccess) {
            return st;
          }
        }
      }
    }
  }
  output_.clear();
  output_offset_ = 0;
  if (operation_ != SetOperationKind::kUnionAll && workers > 1) {
    constexpr size_t kShards = 64;
    struct ShardItem {
      size_t row_idx{0};
      uint64_t hash{0};
    };
    const size_t num_sources = rows.size();
    std::vector<std::vector<std::array<std::vector<ShardItem>, kShards>>>
        local_shards(workers);
    for (auto& wv : local_shards) {
      wv.resize(num_sources);
    }
    std::vector<Status> shard_errors(workers, Status::kSuccess);
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      const SetOperationRowHash hasher;
      size_t iter = 0;
      for (size_t s = 0; s < num_sources; ++s) {
        const auto& src = rows[s];
        const size_t lo = (src.size() * w) / workers;
        const size_t hi = (src.size() * (w + 1)) / workers;
        auto& bins = local_shards[w][s];
        for (size_t i = lo; i < hi; ++i) {
          if ((iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              shard_errors[w] = ts;
              return;
            }
          }
          const uint64_t h = hasher(src[i].row);
          const size_t shard = (h ^ (h >> 29)) & (kShards - 1);
          bins[shard].push_back(ShardItem{.row_idx = i, .hash = h});
        }
      }
    }));
    for (const Status& st : shard_errors) {
      RETURN_IF_FAIL(st);
    }

    std::array<std::vector<std::pair<size_t, size_t>>, kShards> shard_picks;
    const SetOperationKind op = operation_;
    std::fill(shard_errors.begin(), shard_errors.end(), Status::kSuccess);
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      size_t shard_iter = 0;
      for (size_t shard = w; shard < kShards; shard += workers) {
        auto& out_picks = shard_picks[shard];
        size_t s0_count = 0;
        for (size_t ww = 0; ww < workers; ++ww) {
          s0_count += local_shards[ww][0][shard].size();
        }
        if (op == SetOperationKind::kUnion) {
          size_t total_in_shard = s0_count;
          for (size_t s = 1; s < num_sources; ++s) {
            for (size_t ww = 0; ww < workers; ++ww) {
              total_in_shard += local_shards[ww][s][shard].size();
            }
          }
          if (total_in_shard == 0) {
            continue;
          }
          std::unordered_set<HashedRowRef, HashedRowRefHash, HashedRowRefEqual>
              seen;
          seen.reserve(total_in_shard);
          out_picks.reserve(total_in_shard);
          for (size_t s = 0; s < num_sources; ++s) {
            const auto& src = rows[s];
            const auto src_u32 = static_cast<uint32_t>(s);
            for (size_t ww = 0; ww < workers; ++ww) {
              for (const ShardItem& item : local_shards[ww][s][shard]) {
                if ((shard_iter++ & 4095U) == 0) {
                  if (const Status ts =
                          Transaction::CheckThreadStatementTimeout();
                      ts != Status::kSuccess) {
                    shard_errors[w] = ts;
                    return;
                  }
                }
                if (seen.emplace(
                            HashedRowRef{&src[item.row_idx].row, item.hash})
                        .second) {
                  out_picks.emplace_back(src_u32, item.row_idx);
                }
              }
            }
          }
        } else if (op == SetOperationKind::kIntersect ||
                   op == SetOperationKind::kIntersectAll) {
          if (s0_count == 0) {
            continue;
          }
          const bool all = (op == SetOperationKind::kIntersectAll);
          std::unordered_map<HashedRowRef, size_t, HashedRowRefHash,
                             HashedRowRefEqual>
              counts;
          counts.reserve(s0_count);
          for (size_t ww = 0; ww < workers; ++ww) {
            for (const ShardItem& item : local_shards[ww][0][shard]) {
              if ((shard_iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  shard_errors[w] = ts;
                  return;
                }
              }
              ++counts[HashedRowRef{&rows[0][item.row_idx].row, item.hash}];
            }
          }
          for (size_t s = 1; s < num_sources && !counts.empty(); ++s) {
            size_t s_count = 0;
            for (size_t ww = 0; ww < workers; ++ww) {
              s_count += local_shards[ww][s][shard].size();
            }
            if (s_count == 0) {
              counts.clear();
              break;
            }
            std::unordered_map<HashedRowRef, size_t, HashedRowRefHash,
                               HashedRowRefEqual>
                current;
            current.reserve(std::min(s_count, counts.size()));
            for (size_t ww = 0; ww < workers; ++ww) {
              for (const ShardItem& item : local_shards[ww][s][shard]) {
                if ((shard_iter++ & 4095U) == 0) {
                  if (const Status ts =
                          Transaction::CheckThreadStatementTimeout();
                      ts != Status::kSuccess) {
                    shard_errors[w] = ts;
                    return;
                  }
                }
                const HashedRowRef ref{&rows[s][item.row_idx].row, item.hash};
                if (counts.contains(ref)) {
                  ++current[ref];
                }
              }
            }
            for (auto iter = counts.begin(); iter != counts.end();) {
              if ((shard_iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  shard_errors[w] = ts;
                  return;
                }
              }
              const auto found = current.find(iter->first);
              if (found == current.end()) {
                iter = counts.erase(iter);
              } else {
                iter->second = std::min(iter->second, found->second);
                ++iter;
              }
            }
          }
          if (counts.empty()) {
            continue;
          }
          std::unordered_set<HashedRowRef, HashedRowRefHash, HashedRowRefEqual>
              emitted;
          if (!all) {
            emitted.reserve(counts.size());
          }
          out_picks.reserve(all ? s0_count : counts.size());
          for (size_t ww = 0; ww < workers; ++ww) {
            for (const ShardItem& item : local_shards[ww][0][shard]) {
              if ((shard_iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  shard_errors[w] = ts;
                  return;
                }
              }
              const HashedRowRef ref{&rows[0][item.row_idx].row, item.hash};
              const auto found = counts.find(ref);
              if (found == counts.end() || found->second == 0) {
                continue;
              }
              if (!all && !emitted.insert(ref).second) {
                continue;
              }
              out_picks.emplace_back(0U, item.row_idx);
              --found->second;
            }
          }
        } else {
          if (s0_count == 0) {
            continue;
          }
          const bool all = (op == SetOperationKind::kExceptAll);
          size_t rem_count = 0;
          for (size_t s = 1; s < num_sources; ++s) {
            for (size_t ww = 0; ww < workers; ++ww) {
              rem_count += local_shards[ww][s][shard].size();
            }
          }
          std::unordered_map<HashedRowRef, size_t, HashedRowRefHash,
                             HashedRowRefEqual>
              removed;
          if (rem_count > 0) {
            removed.reserve(rem_count);
            for (size_t s = 1; s < num_sources; ++s) {
              const auto& src = rows[s];
              for (size_t ww = 0; ww < workers; ++ww) {
                for (const ShardItem& item : local_shards[ww][s][shard]) {
                  if ((shard_iter++ & 4095U) == 0) {
                    if (const Status ts =
                            Transaction::CheckThreadStatementTimeout();
                        ts != Status::kSuccess) {
                      shard_errors[w] = ts;
                      return;
                    }
                  }
                  ++removed[HashedRowRef{&src[item.row_idx].row, item.hash}];
                }
              }
            }
          }
          std::unordered_set<HashedRowRef, HashedRowRefHash, HashedRowRefEqual>
              emitted;
          if (!all) {
            emitted.reserve(s0_count);
          }
          out_picks.reserve(s0_count);
          for (size_t ww = 0; ww < workers; ++ww) {
            for (const ShardItem& item : local_shards[ww][0][shard]) {
              if ((shard_iter++ & 4095U) == 0) {
                if (const Status ts =
                        Transaction::CheckThreadStatementTimeout();
                    ts != Status::kSuccess) {
                  shard_errors[w] = ts;
                  return;
                }
              }
              const HashedRowRef ref{&rows[0][item.row_idx].row, item.hash};
              if (!removed.empty()) {
                const auto found = removed.find(ref);
                if (found != removed.end() && found->second != 0) {
                  if (all) {
                    --found->second;
                  }
                  continue;
                }
              }
              if (!all && !emitted.insert(ref).second) {
                continue;
              }
              out_picks.emplace_back(0U, item.row_idx);
            }
          }
        }
      }
    }));
    for (const Status& st : shard_errors) {
      RETURN_IF_FAIL(st);
    }

    std::array<size_t, kShards + 1> shard_offsets{};
    for (size_t shard = 0; shard < kShards; ++shard) {
      shard_offsets[shard + 1] =
          shard_offsets[shard] + shard_picks[shard].size();
    }
    const size_t total_out = shard_offsets[kShards];
    output_.resize(total_out);
    if (total_out >= 8192) {
      std::fill(shard_errors.begin(), shard_errors.end(), Status::kSuccess);
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        size_t iter = 0;
        for (size_t shard = w; shard < kShards; shard += workers) {
          size_t dst = shard_offsets[shard];
          for (const auto& [src_idx, row_idx] : shard_picks[shard]) {
            if ((iter++ & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                shard_errors[w] = ts;
                return;
              }
            }
            output_[dst++] = std::move(rows[src_idx][row_idx]);
          }
        }
      }));
      for (const Status& st : shard_errors) {
        RETURN_IF_FAIL(st);
      }
    } else if (total_out > 0) {
      size_t dst = 0;
      for (size_t shard = 0; shard < kShards; ++shard) {
        for (const auto& [src_idx, row_idx] : shard_picks[shard]) {
          if ((dst & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          output_[dst++] = std::move(rows[src_idx][row_idx]);
        }
      }
    }
    // Release dead rows and temporary shard index buffers in parallel.
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      local_shards[w].clear();
      for (size_t shard = w; shard < kShards; shard += workers) {
        std::vector<std::pair<size_t, size_t>>().swap(shard_picks[shard]);
      }
      for (auto& src : rows) {
        const size_t lo = (src.size() * w) / workers;
        const size_t hi = (src.size() * (w + 1)) / workers;
        for (size_t i = lo; i < hi; ++i) {
          src[i].row.values_.clear();
          src[i].row.values_.shrink_to_fit();
        }
      }
    }));
    return Status::kSuccess;
  }
  switch (operation_) {
    case SetOperationKind::kUnionAll:
      for (const auto& source : rows) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        AppendAll(source);
      }
      break;
    case SetOperationKind::kUnion: {
      const SetOperationRowHash hasher;
      SetOperationRowSet seen;
      size_t iter = 0;
      for (const auto& source : rows) {
        for (const Positioned& item : source) {
          if ((iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const HashedRowRef ref{.row = &item.row, .hash = hasher(item.row)};
          if (seen.insert(ref).second) {
            output_.push_back(item);
          }
        }
      }
      break;
    }
    case SetOperationKind::kIntersect:
      AppendIntersection(rows, false);
      break;
    case SetOperationKind::kIntersectAll:
      AppendIntersection(rows, true);
      break;
    case SetOperationKind::kExcept:
      AppendExcept(rows, false);
      break;
    case SetOperationKind::kExceptAll:
      AppendExcept(rows, true);
      break;
  }
  RETURN_IF_FAIL(GetStatus());
  return Status::kSuccess;
}

Status SetOperationExecutor::MaterializePartitioned() {
  for (auto& source : spill_sources_) {
    for (SpillFile& partition : source) {
      RETURN_IF_FAIL(partition.FinishWriting());
    }
  }
  if (!needs_coercion_) {
    return Status::kSuccess;
  }
  const size_t partitions = spill_sources_.front().size();
  // A value's physical type participates in Row's hash. Repartition after
  // determining the global common type so INT64 1 and DOUBLE 1.0 still meet
  // in UNION DISTINCT / INTERSECT partitions.
  std::vector<std::vector<SpillFile>> normalized(spill_sources_.size());
  for (auto& source : normalized) {
    source.resize(partitions);
  }
  for (size_t source = 0; source < spill_sources_.size(); ++source) {
    for (SpillFile& raw_partition : spill_sources_[source]) {
      Status row_error = Status::kSuccess;
      size_t row_iter = 0;
      RETURN_IF_FAIL(raw_partition.ForEachRow([&](const Row& raw) {
        if (row_error != Status::kSuccess) {
          return;
        }
        if ((row_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            row_error = ts;
            return;
          }
        }
        Row row = raw;
        if (spill_width_.has_value() && row.values_.size() != *spill_width_) {
          row_error = StatusError(
              StatusCode::kInvalidArgument,
              "set operation inputs must have the same column count");
          return;
        }
        for (size_t column = 0; column < row.values_.size(); ++column) {
          Value& value = row.values_[column];
          const ValueType expected = spill_common_types_[column];
          if (value.IsNull() || value.type == expected) {
            continue;
          }
          if (expected == ValueType::kDouble &&
              value.type == ValueType::kInt64) {
            value = Value(value.IsUnsigned()
                              ? static_cast<double>(static_cast<uint64_t>(
                                    value.value.int_value))
                              : static_cast<double>(value.value.int_value));
            continue;
          }
          if (expected == ValueType::kDate &&
              value.type == ValueType::kVarChar) {
            StatusOr<Value> date_value =
                Value::TryDate(value.value.varchar_value);
            if (!date_value.HasValue()) {
              row_error = date_value.GetStatus();
              return;
            }
            value = date_value.MoveValue();
            continue;
          }
          row_error = StatusError(
              StatusCode::kInvalidArgument,
              "set operation value cannot be coerced to common type");
          return;
        }
        if (Status append =
                normalized[source][SetOperationRowHash{}(row) % partitions]
                    .Append(row);
            append != Status::kSuccess && row_error == Status::kSuccess) {
          row_error = append;
        }
      }));
      // The callback latches the first coercion/append failure and skips the
      // remaining rows of this partition; propagate it like the in-memory
      // path instead of silently dropping the offending rows.
      RETURN_IF_FAIL(row_error);
    }
  }
  spill_sources_ = std::move(normalized);
  for (auto& source : spill_sources_) {
    for (SpillFile& partition : source) {
      RETURN_IF_FAIL(partition.FinishWriting());
    }
  }
  return Status::kSuccess;
}

// Keep only the current partition alive, including its output. Empty
// intersections are not EOF: advance until there is output or no input.
Status SetOperationExecutor::LoadNextPartition() {
  while (!spill_sources_.empty() &&
         next_partition_ < spill_sources_.front().size()) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const size_t part = next_partition_++;
    std::vector<std::vector<Positioned>> rows(spill_sources_.size());
    for (size_t source = 0; source < spill_sources_.size(); ++source) {
      SpillFile file = std::move(spill_sources_[source][part]);
      rows[source].reserve(file.Count());
      Status load_err = Status::kSuccess;
      size_t load_iter = 0;
      RETURN_IF_FAIL(file.ForEachRow([&](Row& row) {
        if (load_err != Status::kSuccess) {
          return;
        }
        if ((load_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            load_err = ts;
            return;
          }
        }
        rows[source].push_back(
            Positioned{.row = std::move(row), .position = {}});
      }));
      RETURN_IF_FAIL(load_err);
    }
    RETURN_IF_FAIL(MaterializeRows(std::move(rows)));
    output_offset_ = 0;
    if (!output_.empty()) {
      break;
    }
  }
  return Status::kSuccess;
}

void SetOperationExecutor::AppendAll(const std::vector<Positioned>& source) {
  output_.insert(output_.end(), source.begin(), source.end());
}

void SetOperationExecutor::AppendIntersection(
    const std::vector<std::vector<Positioned>>& rows, bool all) {
  if (rows.empty()) {
    return;
  }
  const SetOperationRowHash hasher;
  SetOperationRowMap counts;
  size_t check_iter = 0;
  for (const Positioned& item : rows[0]) {
    if ((check_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        output_.clear();
        return;
      }
    }
    ++counts[HashedRowRef{.row = &item.row, .hash = hasher(item.row)}];
  }
  for (size_t source = 1; source < rows.size(); ++source) {
    SetOperationRowMap current;
    for (const Positioned& item : rows[source]) {
      if ((check_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          FailWith(ts);
          output_.clear();
          return;
        }
      }
      ++current[HashedRowRef{.row = &item.row, .hash = hasher(item.row)}];
    }
    for (auto iter = counts.begin(); iter != counts.end();) {
      if ((check_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          FailWith(ts);
          output_.clear();
          return;
        }
      }
      const auto found = current.find(iter->first);
      if (found == current.end()) {
        iter = counts.erase(iter);
      } else {
        iter->second = std::min(iter->second, found->second);
        ++iter;
      }
    }
  }
  SetOperationRowSet emitted;
  for (const Positioned& item : rows[0]) {
    if ((check_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        output_.clear();
        return;
      }
    }
    const HashedRowRef ref{.row = &item.row, .hash = hasher(item.row)};
    const auto found = counts.find(ref);
    if (found == counts.end() || found->second == 0) {
      continue;
    }
    if (!all && !emitted.emplace(ref).second) {
      continue;
    }
    output_.push_back(item);
    if (--counts[ref] == 0) {
      counts.erase(ref);
    }
  }
}

void SetOperationExecutor::AppendExcept(
    const std::vector<std::vector<Positioned>>& rows, bool all) {
  if (rows.empty()) {
    return;
  }
  const SetOperationRowHash hasher;
  SetOperationRowMap removed;
  size_t check_iter = 0;
  for (size_t source = 1; source < rows.size(); ++source) {
    for (const Positioned& item : rows[source]) {
      if ((check_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          FailWith(ts);
          output_.clear();
          return;
        }
      }
      ++removed[HashedRowRef{.row = &item.row, .hash = hasher(item.row)}];
    }
  }
  SetOperationRowSet emitted;
  for (const Positioned& item : rows[0]) {
    if ((check_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        output_.clear();
        return;
      }
    }
    const HashedRowRef ref{.row = &item.row, .hash = hasher(item.row)};
    const auto found = removed.find(ref);
    if (found != removed.end() && found->second != 0) {
      // EXCEPT DISTINCT removes the value as a set, regardless of how many
      // copies occur on the left. EXCEPT ALL consumes one right-hand copy per
      // left-hand occurrence.
      if (all) {
        if (--found->second == 0) {
          removed.erase(found);
        }
      } else {
        // Keep the key present for the remainder of the left input.  EXCEPT
        // DISTINCT removes every left-hand copy once the key occurs on the
        // right, whereas erasing it here would let later duplicates leak
        // back into the result.
      }
      continue;
    }
    if (!all && !emitted.emplace(ref).second) {
      continue;
    }
    output_.push_back(item);
  }
}

Status SetOperationExecutor::FoldRelations(
    relational_detail::Relation& left, relational_detail::Relation& right,
    SetOperationKind operation, relational_detail::Relation& result) {
  std::array inputs{&left, &right};
  return FoldRelations(inputs, operation, result);
}

// With normalized spill partitions, all copies of a key are local to one
// partition. Keep only the first copy and stream it to a worker-owned file.
// Independent files avoid a shared cursor, lock, and serial output writer.
Status SetOperationExecutor::UnionPartitions(
    relational_detail::Relation& result) {
  using relational_detail::Relation;
  const size_t parts = spill_sources_.front().size();
  size_t max_rows = 0;
  for (size_t i = 0; i < parts; ++i) {
    size_t n = 0;
    for (const auto& src : spill_sources_) {
      n += src[i].Count();
    }
    max_rows = std::max(max_rows, n);
  }
  const size_t row_size =
      sizeof(Row) + 64 + (spill_width_.value_or(0) * sizeof(Value));
  size_t workers = ParallelWorkerCount(parts);
  const auto remaining = QueryMemoryBudget::Global().Remaining();
  while (workers > 1 && max_rows > remaining / workers / row_size) {
    workers /= 2;
  }
  std::vector<Relation> shards(workers);
  std::vector<Status> status(workers, Status::kSuccess);
  auto task = [&](size_t w) -> Status {
    Relation& shard = shards[w];
    for (size_t p = parts * w / workers; p < parts * (w + 1) / workers; ++p) {
      std::deque<Row> keys;
      SetOperationRowSet seen;
      for (auto& source : spill_sources_) {
        SpillFile file = std::move(source[p]);
        Status row_err = Status::kSuccess;
        size_t iter = 0;
        RETURN_IF_FAIL(file.ForEachRow([&](Row& row) {
          if (row_err != Status::kSuccess) {
            return;
          }
          if ((iter++ & 4095U) == 0) {
            if (const Status ts = Transaction::CheckThreadStatementTimeout();
                ts != Status::kSuccess) {
              row_err = ts;
              return;
            }
          }
          const uint64_t hash = SetOperationRowHash{}(row);
          if (seen.contains(HashedRowRef{.row = &row, .hash = hash})) return;
          keys.push_back(std::move(row));
          seen.insert(HashedRowRef{.row = &keys.back(), .hash = hash});
        }));
        RETURN_IF_FAIL(row_err);
      }
      seen.clear();
      size_t emit_iter = 0;
      for (Row& row : keys) {
        if ((emit_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        shard.AddRow(std::move(row));
      }
      RETURN_IF_FAIL(shard.GetStatus());
      if (!shard.HasSpill() && !shard.rows.empty()) {
        shard.EnsureSpill();
      }
      RETURN_IF_FAIL(shard.GetStatus());
    }
    return shard.FinishSpill();
  };
  RETURN_IF_FAIL(
      RunParallelTasks(workers, [&](size_t w) { status[w] = task(w); }));
  for (const auto& st : status) {
    RETURN_IF_FAIL(st);
  }
  RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &result));
  return result.FinishSpill();
}

Status SetOperationExecutor::FoldRelations(
    std::span<relational_detail::Relation*> inputs, SetOperationKind operation,
    relational_detail::Relation& result) {
  if (inputs.empty()) {
    return Status::kInvalidArgument;
  }
  try {
    result.schema = inputs.front()->schema;
    SetOperationExecutor op({}, operation);
    RETURN_IF_FAIL(op.Materialize(inputs));
    if (operation == SetOperationKind::kUnion && !op.spill_sources_.empty()) {
      return op.UnionPartitions(result);
    }
    for (;;) {
      size_t emit_iter = 0;
      for (auto& item : op.output_) {
        if ((emit_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        result.AddRow(std::move(item.row));
      }
      RETURN_IF_FAIL(result.GetStatus());
      op.output_.clear();
      RETURN_IF_FAIL(op.LoadNextPartition());
      if (op.output_.empty()) {
        break;
      }
    }
    RETURN_IF_FAIL(result.FinishSpill());
    return result.GetStatus();
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  } catch (const std::exception& e) {
    return StatusError(StatusCode::kRuntimeError, e.what());
  }
}

Status SetOperationExecutor::Materialize(
    std::span<relational_detail::Relation*> inputs) {
  const size_t count = inputs.empty() ? sources_.size() : inputs.size();
  std::vector<std::vector<Positioned>> rows(count);
  QueryMemoryCharge charge;
  bool spilling = false;
  size_t partitions = kSetOperationPartitions;
  size_t total_rows = 0;
  for (auto* input : inputs) {
    RETURN_IF_FAIL(input->FinishSpill());
    total_rows += input->TotalRows();
  }
  while (partitions < 512 && total_rows / partitions > 200000) {
    partitions *= 2;
  }
  const auto observe_types = [&](const Row& row) -> Status {
    if (!spill_width_.has_value()) {
      spill_width_ = row.values_.size();
      spill_common_types_.assign(*spill_width_, ValueType::kNull);
    }
    if (row.values_.size() != *spill_width_) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "set operation inputs must have the same column count");
    }
    for (size_t column = 0; column < row.values_.size(); ++column) {
      ASSIGN_OR_RETURN(ValueType, common,
                       (CommonSetValueType(spill_common_types_[column],
                                           row.values_[column].type)));
      const auto old = spill_common_types_[column];
      needs_coercion_ |= old != ValueType::kNull &&
                         !row.values_[column].IsNull() &&
                         old != row.values_[column].type;
      spill_common_types_[column] = common;
    }
    return Status::kSuccess;
  };
  auto begin_spill = [&]() -> Status {
    spilling = true;
    spill_sources_.resize(count);
    for (auto& source : spill_sources_) {
      source.resize(partitions);
    }
    size_t spill_iter = 0;
    for (size_t source = 0; source < rows.size(); ++source) {
      for (const Positioned& item : rows[source]) {
        if ((spill_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(
            spill_sources_[source][SetOperationRowHash{}(item.row) % partitions]
                .Append(item.row));
      }
      std::vector<Positioned>{}.swap(rows[source]);
    }
    charge.ReleaseAll();
    return Status::kSuccess;
  };
  if (std::ranges::any_of(
          inputs, [](const auto* input) { return input->HasSpill(); })) {
    RETURN_IF_FAIL(begin_spill());
  }
  size_t consume_iter = 0;
  for (size_t source = 0; source < count; ++source) {
    const auto consume = [&](const Row& row, RowPosition position) -> Status {
      if ((consume_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(observe_types(row));
      if (!spilling && !charge.TryAdd(EstimateRowBytes(row))) {
        RETURN_IF_FAIL(begin_spill());
      }
      if (spilling) {
        return spill_sources_[source][SetOperationRowHash{}(row) % partitions]
            .Append(row);
      }
      rows[source].push_back(Positioned{.row = row, .position = position});
      return Status::kSuccess;
    };
    if (!inputs.empty()) {
      Status status = Status::kSuccess;
      RETURN_IF_FAIL(inputs[source]->ForEachRow([&](const Row& row) {
        if (status == Status::kSuccess) status = consume(row, {});
      }));
      RETURN_IF_FAIL(status);
      inputs[source]->ResetContents();
    } else {
      DataChunk batch;
      while (sources_[source]->NextBatch(&batch) != 0) {
        for (size_t i = 0; i < batch.Size(); ++i) {
          RETURN_IF_FAIL(consume(batch.RowAt(i), batch.PositionAt(i)));
        }
      }
      RETURN_IF_FAIL(sources_[source]->GetStatus());
    }
  }
  if (spilling) {
    RETURN_IF_FAIL(MaterializePartitioned());
  } else {
    RETURN_IF_FAIL(MaterializeRows(std::move(rows)));
  }
  materialized_ = true;
  return Status::kSuccess;
}

size_t SetOperationExecutor::NextBatch(DataChunk* destination,
                                       size_t max_rows) {
  destination->Reset();
  if (max_rows == 0 || !ok()) {
    return 0;
  }
  Status st = Status::kSuccess;
  try {
    if (!materialized_) {
      st = Materialize();
    }
    size_t emit_iter = 0;
    while (st == Status::kSuccess && destination->Size() < max_rows) {
      if ((emit_iter++ & 4095U) == 0) {
        st = Transaction::CheckThreadStatementTimeout();
        if (st != Status::kSuccess) {
          break;
        }
      }
      if (output_offset_ == output_.size()) {
        output_.clear();
        output_offset_ = 0;
        st = LoadNextPartition();
        if (st != Status::kSuccess || output_.empty()) {
          break;
        }
      }
      Positioned& item = output_[output_offset_++];
      destination->Append(std::move(item.row), item.position);
    }
  } catch (const std::bad_alloc&) {
    st = Status::kMemoryLimitExceeded;
  } catch (const std::exception& e) {
    st = StatusError(StatusCode::kRuntimeError, e.what());
  }
  if (st != Status::kSuccess) {
    destination->Reset();
    decltype(output_){}.swap(output_);
    output_offset_ = 0;
    spill_sources_.clear();
    FailWith(st);
    return 0;
  }
  return destination->Size();
}

void SetOperationExecutor::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "SetOperation\n";
  for (const Executor& source : sources_) {
    source->Dump(output, indent + 2);
    output << '\n';
  }
}

}  // namespace tinylamb
