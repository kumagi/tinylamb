/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

template <typename Key, typename Mapped, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
class FlatJoinValueBuckets {
  struct Entry;
  static constexpr uint32_t kNoEntry = std::numeric_limits<uint32_t>::max();

 public:
  class const_iterator {
   public:
    const_iterator() = default;
    const_iterator(const FlatJoinValueBuckets* buckets, uint32_t index)
        : buckets_(buckets), index_(index) {}
    const Entry& operator*() const { return buckets_->entries_[index_]; }
    const Entry* operator->() const { return &buckets_->entries_[index_]; }
    const_iterator& operator++() {
      index_ = buckets_->entries_[index_].duplicate_next;
      return *this;
    }
    bool operator==(const const_iterator& other) const = default;

   private:
    const FlatJoinValueBuckets* buckets_{nullptr};
    uint32_t index_{kNoEntry};
  };

  void reserve(size_t count) {
    if (count >= kNoEntry) {
      throw std::length_error("join bucket capacity overflow");
    }
    if constexpr (sizeof(size_t) <= sizeof(uint32_t)) {
      if (count > (std::numeric_limits<size_t>::max() - 1) / 2) {
        throw std::length_error("join bucket capacity overflow");
      }
    }
    const size_t target = count + ((count / 2) + 1);
    size_t bucket_count = 8;
    while (bucket_count < target) {
      if (bucket_count > std::numeric_limits<size_t>::max() / 2) {
        throw std::length_error("join bucket capacity overflow");
      }
      bucket_count *= 2;
    }
    entries_.reserve(count);
    buckets_.assign(bucket_count, kNoEntry);
  }

  template <typename KeyLike>
  bool emplace(KeyLike&& key, Mapped value) {
    EnsureBuckets();
    return emplace_bucket(std::forward<KeyLike>(key), value, BucketIndex(key));
  }
  template <typename KeyLike>
  bool emplace_hashed(KeyLike&& key, Mapped value, uint64_t hash) {
    EnsureBuckets();
    return emplace_bucket(std::forward<KeyLike>(key), value,
                          static_cast<size_t>(hash) & (buckets_.size() - 1));
  }

  [[nodiscard]] std::pair<const_iterator, const_iterator> equal_range(
      const Key& key) const {
    return buckets_.empty() ? EmptyRange() : RangeFor(key, BucketIndex(key));
  }
  [[nodiscard]] std::pair<const_iterator, const_iterator> equal_range_hashed(
      const Key& key, uint64_t hash) const {
    return buckets_.empty() ? EmptyRange()
                            : RangeFor(key, static_cast<size_t>(hash) &
                                                (buckets_.size() - 1));
  }
  void PrefetchBucket(const Key& key) const {
    if (!buckets_.empty()) {
      __builtin_prefetch(
          static_cast<const uint32_t*>(&buckets_[BucketIndex(key)]));
    }
  }
  void PrefetchBucketHashed(uint64_t hash) const {
    if (!buckets_.empty()) {
      __builtin_prefetch(static_cast<const uint32_t*>(
          &buckets_[static_cast<size_t>(hash) & (buckets_.size() - 1)]));
    }
  }

 private:
  struct Entry {
    Key first;
    Mapped second;
    uint32_t duplicate_next;
    uint32_t collision_next;
  };
  [[nodiscard]] std::pair<const_iterator, const_iterator> EmptyRange() const {
    return {const_iterator(this, kNoEntry), const_iterator(this, kNoEntry)};
  }
  [[nodiscard]] std::pair<const_iterator, const_iterator> RangeFor(
      const Key& key, size_t bucket) const {
    return {const_iterator(this, FindHead(key, bucket)),
            const_iterator(this, kNoEntry)};
  }
  void EnsureBuckets() {
    if (buckets_.empty()) {
      buckets_.assign(8, kNoEntry);
    }
  }
  template <typename KeyLike>
  bool emplace_bucket(KeyLike&& key, Mapped value, size_t bucket) {
    const uint32_t head = FindHead(key, bucket);
    const auto index = static_cast<uint32_t>(entries_.size());
    entries_.push_back(
        Entry{std::forward<KeyLike>(key), value, head, buckets_[bucket]});
    buckets_[bucket] = index;
    return head == kNoEntry;
  }
  [[nodiscard]] size_t BucketIndex(const Key& key) const {
    if (buckets_.empty()) {
      return 0;
    }
    if constexpr (std::is_same_v<Key, int64_t>) {
      return static_cast<size_t>(
                 SplitMix64Finalizer(static_cast<uint64_t>(key))) &
             (buckets_.size() - 1);
    } else {
      return hash_(key) & (buckets_.size() - 1);
    }
  }
  [[nodiscard]] uint32_t FindHead(const Key& key, size_t bucket) const {
    for (uint32_t index = buckets_[bucket]; index != kNoEntry;
         index = entries_[index].collision_next) {
      if (equal_(entries_[index].first, key)) {
        return index;
      }
    }
    return kNoEntry;
  }

  Hash hash_{};
  Equal equal_{};
  std::vector<uint32_t> buckets_;
  std::vector<Entry> entries_;
};

template <typename Key, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
using FlatJoinBuckets = FlatJoinValueBuckets<Key, const Row*, Hash, Equal>;

template <typename Key, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
using FlatJoinIdxBuckets = FlatJoinValueBuckets<Key, uint32_t, Hash, Equal>;

template <typename Key, typename Mapped, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
class ShardedFlatJoinValueBuckets {
 public:
  static constexpr size_t kShards = 64;
  using BucketType = FlatJoinValueBuckets<Key, Mapped, Hash, Equal>;
  using const_iterator = typename BucketType::const_iterator;

  template <typename KeyOfRow, typename SkipRow>
  Status BuildParallel(std::span<const Row> rows, KeyOfRow key_of_row,
                       SkipRow skip_row, size_t workers) {
    return BuildParallelRange(
        rows.size(),
        [&](size_t i, Key* out_key, Mapped* out_val) -> bool {
          const Row& row = rows[i];
          if (skip_row(row)) {
            return false;
          }
          *out_key = key_of_row(row);
          if constexpr (std::is_same_v<Mapped, const Row*>) {
            *out_val = &row;
          } else {
            *out_val = static_cast<Mapped>(i);
          }
          return true;
        },
        workers);
  }

  template <typename FillFn>
  Status BuildParallelRange(size_t total, FillFn&& fill_fn, size_t workers) {
    struct Item {
      Key key;
      Mapped value;
      uint64_t hash;
    };
    workers = std::max<size_t>(1, std::min(workers, total));
    std::vector<std::array<std::vector<Item>, kShards>> worker_parts(workers);
    const size_t approx =
        std::max<size_t>(4, ((total / workers) / kShards) + 4);
    for (auto& parts : worker_parts) {
      for (auto& vec : parts) {
        vec.reserve(approx);
      }
    }
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      const size_t end = (total * (w + 1)) / workers;
      auto& local = worker_parts[w];
      for (size_t i = (total * w) / workers; i < end; ++i) {
        Key k;
        Mapped val;
        if (!fill_fn(i, &k, &val)) {
          continue;
        }
        const uint64_t h = HashKey(k);
        local[static_cast<size_t>(h >> 58)].push_back(
            Item{std::move(k), val, h});
      }
    }));
    const size_t merge_workers = std::min(workers, kShards);
    std::mutex error_mutex;
    Status error = Status::kSuccess;
    RETURN_IF_FAIL(RunParallelTasks(merge_workers, [&](size_t w) {
      try {
        for (size_t s = w; s < kShards; s += merge_workers) {
          size_t count = 0;
          for (size_t t = 0; t < workers; ++t) {
            count += worker_parts[t][s].size();
          }
          shards_[s].reserve(count);
          for (size_t t = 0; t < workers; ++t) {
            for (Item& item : worker_parts[t][s]) {
              shards_[s].emplace_hashed(std::move(item.key), item.value,
                                        item.hash);
            }
            std::vector<Item>().swap(worker_parts[t][s]);
          }
        }
      } catch (const std::exception& e) {
        std::scoped_lock lock(error_mutex);
        if (error.ok())
          error = StatusError(StatusCode::kRuntimeError, e.what());
      }
    }));
    return error;
  }

  [[nodiscard]] uint64_t HashKey(const Key& key) const {
    if constexpr (std::is_same_v<Key, int64_t>) {
      return Fmix64(static_cast<uint64_t>(key));
    } else {
      return Fmix64(static_cast<uint64_t>(hash_(key)));
    }
  }
  [[nodiscard]] std::pair<const_iterator, const_iterator> equal_range(
      const Key& key) const {
    return equal_range_hashed(key, HashKey(key));
  }
  [[nodiscard]] std::pair<const_iterator, const_iterator> equal_range_hashed(
      const Key& key, uint64_t hash) const {
    return shards_[static_cast<size_t>(hash >> 58)].equal_range_hashed(key,
                                                                       hash);
  }
  void PrefetchBucket(const Key& key) const {
    PrefetchBucketHashed(HashKey(key));
  }
  void PrefetchBucketHashed(uint64_t hash) const {
    shards_[static_cast<size_t>(hash >> 58)].PrefetchBucketHashed(hash);
  }

 private:
  Hash hash_{};
  std::array<BucketType, kShards> shards_;
};

template <typename Key, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
using ShardedFlatJoinBuckets =
    ShardedFlatJoinValueBuckets<Key, const Row*, Hash, Equal>;

template <typename Key, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
using ShardedFlatJoinIdxBuckets =
    ShardedFlatJoinValueBuckets<Key, uint32_t, Hash, Equal>;

}  // namespace tinylamb::relational_detail

namespace tinylamb::relational_detail::row_join_detail {

constexpr size_t kParallelProbeMinLeftRows = 16384;
constexpr size_t kParallelProbeChunk = 512;

inline std::vector<size_t> MatchingColumnOffsets(const Schema& schema,
                                                 const std::string& name) {
  std::vector<size_t> offsets;
  offsets.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
      offsets.push_back(i);
    }
  }
  return offsets;
}

inline bool IsDeclaredUsingEquality(
    const Expression& expression,
    const std::vector<std::string>& using_columns) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp ||
      using_columns.empty()) {
    return false;
  }
  const auto& binary = expression->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kEquals ||
      binary.Left()->Type() != TypeTag::kColumnValue ||
      binary.Right()->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
  const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
  return lhs.schema.empty() && rhs.schema.empty() &&
         IdentifierEquals(lhs.name, rhs.name) &&
         ContainsIdentifier(using_columns, lhs.name);
}

inline std::optional<std::vector<BytecodeProgram>> CompileProbeResiduals(
    const std::vector<Expression>& predicates, const Schema& schema) {
  if (predicates.empty() ||
      ::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_PARALLEL_JOIN_RESIDUAL") ||
      !BytecodeEnabled()) {
    return std::nullopt;
  }
  std::vector<BytecodeProgram> programs;
  programs.reserve(predicates.size());
  for (const auto& predicate : predicates) {
    if (!predicate || ContainsQuery(predicate) ||
        ContainsParameterSlot(predicate) ||
        !SafeToReduceEvaluationCountWithSchema(predicate, schema)) {
      return std::nullopt;
    }
    auto program = BytecodeCompiler::CompileRowCached(
        predicate, schema, BytecodeCompiler::Context::kFilter);
    if (!program || program->ResultType() == ValueType::kNull) {
      return std::nullopt;
    }
    programs.push_back(std::move(*program));
  }
  return programs;
}

inline void AppendRowWithFixedHint(Relation& target, Row&& row,
                                   size_t fixed_row_bytes,
                                   size_t flush_granularity) {
  if (fixed_row_bytes != 0) {
    target.AddRowWithKnownBytes(std::move(row), fixed_row_bytes,
                                flush_granularity);
  } else {
    target.AddRow(std::move(row));
  }
}

inline Row PadMutableRowNulls(Row& src, size_t pad_cols, bool src_on_left) {
  if (src_on_left) {
    src.values_.resize(src.values_.size() + pad_cols);
    return std::move(src);
  }
  const size_t width = src.Count();
  if (src.values_.capacity() >= pad_cols + width) {
    src.values_.resize(pad_cols + width);
    std::move_backward(src.values_.begin(),
                       src.values_.begin() + static_cast<std::ptrdiff_t>(width),
                       src.values_.end());
    std::fill_n(src.values_.begin(), pad_cols, Value());
    return std::move(src);
  }
  std::vector<Value> padded(pad_cols + width);
  std::move(src.values_.begin(), src.values_.end(),
            padded.begin() + static_cast<std::ptrdiff_t>(pad_cols));
  std::vector<Value>().swap(src.values_);
  return Row(std::move(padded));
}

inline Row CombineMutableWithBuildRow(Row& mut_probe, const Row& build_row,
                                      bool stream_is_left) {
  auto& values = mut_probe.values_;
  const size_t build_w = build_row.values_.size();
  if (stream_is_left) {
    ::tinylamb::ReserveGeometric(values, build_w);
    values.insert(values.end(), build_row.values_.begin(),
                  build_row.values_.end());
    return std::move(mut_probe);
  }
  const size_t probe_w = values.size();
  if (values.capacity() >= build_w + probe_w) {
    values.resize(build_w + probe_w);
    std::move_backward(values.begin(),
                       values.begin() + static_cast<std::ptrdiff_t>(probe_w),
                       values.end());
    std::copy(build_row.values_.begin(), build_row.values_.end(),
              values.begin());
    return std::move(mut_probe);
  }
  std::vector<Value> combined;
  combined.reserve(build_w + probe_w);
  combined.insert(combined.end(), build_row.values_.begin(),
                  build_row.values_.end());
  combined.insert(combined.end(), std::make_move_iterator(values.begin()),
                  std::make_move_iterator(values.end()));
  std::vector<Value>().swap(values);
  return Row(std::move(combined));
}

template <typename Buckets, typename KeyOfRow>
Status ParallelHashProbe(  // NOLINT(misc-use-anonymous-namespace)
    Buckets& buckets, Relation& left, const std::vector<slot_t>& left_columns,
    KeyOfRow key_of_row, bool left_outer_emit, size_t right_width,
    size_t worker_count, Relation* result, size_t* join_comparisons,
    bool stream_is_left = true, const Row* build_base = nullptr,
    std::vector<char>* build_matched = nullptr,
    const std::vector<BytecodeProgram>* residuals = nullptr,
    std::vector<uint64_t>* build_matched_bits = nullptr,
    size_t fixed_row_bytes = 0) {
  const std::span<const Row> left_rows = left.InMemoryRows();
  const bool can_move_left = !left.HasSharedRowsOnly();
  const size_t total = left_rows.size();
  const bool release_disabled = ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_PARALLEL_PROBE_RELEASE");
  const size_t num_chunks =
      (total + kParallelProbeChunk - 1) / kParallelProbeChunk;
  worker_count = std::min({worker_count, num_chunks, total});
  std::vector<Relation> shards(worker_count);
  std::vector<ExecutionRuntime> shard_runtimes(worker_count);
  for (size_t w = 0; w < worker_count; ++w) {
    shards[w].set_runtime(&shard_runtimes[w]);
    shards[w].schema = result->schema;
  }
  struct alignas(64) PaddedComparison {
    size_t value{0};
  };
  std::vector<PaddedComparison> comparisons(worker_count);
  const size_t bitset_words =
      (build_matched != nullptr && build_base != nullptr && worker_count > 1)
          ? (build_matched->size() + 63) / 64
          : 0;
  QueryMemoryCharge bits_charge;
  const size_t bits_bytes = worker_count * bitset_words * sizeof(uint64_t);
  const bool use_private_bits =
      build_matched != nullptr && build_base != nullptr && worker_count > 1 &&
      (bits_bytes == 0 || bits_charge.TryAdd(bits_bytes));
  std::vector<std::vector<uint64_t>> worker_bits;
  if (use_private_bits && bitset_words > 0) {
    worker_bits.assign(worker_count, std::vector<uint64_t>(bitset_words, 0));
  }
  const size_t flush_granularity = Relation::ChargeFlushGranularity();
  if (Relation::HasAmpleMemoryBudget() && worker_count > 0) {
    const size_t per_worker = (total + worker_count - 1) / worker_count;
    const size_t est = left_outer_emit ? std::min<size_t>(per_worker, 65536)
                                       : std::min<size_t>(per_worker, 2048);
    for (Relation& shard : shards) {
      shard.rows.reserve(est);
    }
  }
  std::mutex error_mutex;
  Status first_error{Status::kSuccess};
  constexpr bool kHasHashedLookup =
      requires(const Buckets& b, const decltype(key_of_row(left_rows[0]))& k) {
        b.HashKey(k);
        b.equal_range_hashed(k, uint64_t{0});
        b.PrefetchBucketHashed(uint64_t{0});
      };

  auto run_worker = [&](size_t worker_id) {
    Relation& local = shards[worker_id];
    uint64_t* local_bits =
        !worker_bits.empty() ? worker_bits[worker_id].data() : nullptr;
    const auto mark_build_match = [&](const Row* build_row) {
      if (build_matched == nullptr) {
        return;
      }
      const auto idx = static_cast<size_t>(build_row - build_base);
      if (local_bits != nullptr) {
        local_bits[idx >> 6] |= (uint64_t{1} << (idx & 63));
      } else if (worker_count <= 1) {
        (*build_matched)[idx] = 1;
      } else {
        std::atomic_ref<char> flag((*build_matched)[idx]);
        if (flag.load(std::memory_order_relaxed) == 0) {
          flag.store(1, std::memory_order_relaxed);
        }
      }
    };
    const size_t begin = (total * worker_id) / worker_count;
    const size_t end = (total * (worker_id + 1)) / worker_count;
    if (begin >= end) {
      return;
    }
    try {
      const auto emit_unmatched_probe = [&](size_t row_idx) {
        if (!can_move_left) {
          const Row& probe_row = left_rows[row_idx];
          std::vector<Value> nulls(right_width);
          AppendRowWithFixedHint(
              local,
              stream_is_left ? ConcatRows(probe_row, Row(std::move(nulls)))
                             : ConcatRows(Row(std::move(nulls)), probe_row),
              fixed_row_bytes, flush_granularity);
          return;
        }
        AppendRowWithFixedHint(
            local,
            PadMutableRowNulls(left.rows[row_idx], right_width, stream_is_left),
            fixed_row_bytes, flush_granularity);
      };
      constexpr size_t kBatch = 16;
      using KeyType = std::decay_t<decltype(key_of_row(left_rows[begin]))>;
      struct ProbeSlot {
        KeyType key{};
        uint64_t hash{0};
        bool has_null{false};
      };
      std::array<ProbeSlot, kBatch> batch{};
      for (size_t chunk = begin; chunk < end; chunk += kBatch) {
        const size_t count = std::min(kBatch, end - chunk);
        for (size_t j = 0; j < count; ++j) {
          const Row& probe_row = left_rows[chunk + j];
          const bool null_key = HasNullKey(probe_row, left_columns);
          batch[j].has_null = null_key;
          if (!null_key) {
            batch[j].key = key_of_row(probe_row);
            if constexpr (kHasHashedLookup) {
              batch[j].hash = buckets.HashKey(batch[j].key);
              buckets.PrefetchBucketHashed(batch[j].hash);
            } else {
              buckets.PrefetchBucket(batch[j].key);
            }
          }
        }
        for (size_t j = 0; j < count; ++j) {
          const Row& left_row = left_rows[chunk + j];
          if (batch[j].has_null) {
            if (left_outer_emit) {
              emit_unmatched_probe(chunk + j);
            }
            continue;
          }
          const auto [eq_begin, eq_end] = [&]() {
            if constexpr (kHasHashedLookup) {
              return buckets.equal_range_hashed(batch[j].key, batch[j].hash);
            } else {
              return buckets.equal_range(batch[j].key);
            }
          }();
          if (eq_begin == eq_end) {
            if (left_outer_emit) {
              emit_unmatched_probe(chunk + j);
            }
            continue;
          }
          if (residuals != nullptr) {
            bool matched = false;
            for (auto iter = eq_begin; iter != eq_end; ++iter) {
              ++comparisons[worker_id].value;
              const Row* build_row = iter->second;
              Row combined = stream_is_left ? ConcatRows(left_row, *build_row)
                                            : ConcatRows(*build_row, left_row);
              bool accepted = true;
              for (const auto& program : *residuals) {
                auto value = TryEvaluateRowAuto(program, combined);
                if (!value.HasValue()) {
                  std::scoped_lock error_lock(error_mutex);
                  if (first_error.ok()) {
                    first_error = value.GetStatus();
                  }
                  return;
                }
                if (!Truthy(value.Value())) {
                  accepted = false;
                  break;
                }
              }
              if (!accepted) {
                continue;
              }
              matched = true;
              mark_build_match(build_row);
              AppendRowWithFixedHint(local, std::move(combined),
                                     fixed_row_bytes, flush_granularity);
            }
            if (!matched && left_outer_emit) {
              emit_unmatched_probe(chunk + j);
            }
            continue;
          }
          for (auto iter = eq_begin; iter != eq_end;) {
            const Row* build_row = iter->second;
            ++iter;
            ++comparisons[worker_id].value;
            mark_build_match(build_row);
            if (iter == eq_end && can_move_left) {
              AppendRowWithFixedHint(
                  local,
                  CombineMutableWithBuildRow(left.rows[chunk + j], *build_row,
                                             stream_is_left),
                  fixed_row_bytes, flush_granularity);
              break;
            }
            AppendRowWithFixedHint(local,
                                   stream_is_left
                                       ? ConcatRows(left_row, *build_row)
                                       : ConcatRows(*build_row, left_row),
                                   fixed_row_bytes, flush_granularity);
          }
        }
      }
      if (!release_disabled && can_move_left) {
        for (size_t i = begin; i < end; ++i) {
          if (!left.rows[i].values_.empty()) {
            std::vector<Value>().swap(left.rows[i].values_);
          }
        }
      }
    } catch (const std::exception& error) {
      std::scoped_lock error_lock(error_mutex);
      if (first_error.ok()) {
        first_error = StatusError(StatusCode::kRuntimeError, error.what());
      }
    } catch (...) {
      std::scoped_lock error_lock(error_mutex);
      if (first_error.ok()) {
        first_error =
            StatusError(StatusCode::kRuntimeError, "parallel probe failed");
      }
    }
  };

  RETURN_IF_FAIL(RunParallelTasks(worker_count, run_worker));
  if (!worker_bits.empty() && bitset_words > 0) {
    if (build_matched_bits != nullptr) {
      build_matched_bits->assign(bitset_words, 0);
      for (size_t w = 0; w < worker_count; ++w) {
        const uint64_t* src = worker_bits[w].data();
        uint64_t* dst = build_matched_bits->data();
        for (size_t k = 0; k < bitset_words; ++k) {
          dst[k] |= src[k];
        }
      }
    } else {
      for (size_t k = 0; k < bitset_words; ++k) {
        uint64_t word = 0;
        for (size_t w = 0; w < worker_count; ++w) {
          word |= worker_bits[w][k];
        }
        const size_t base_idx = k * 64;
        while (word != 0) {
          const auto bit = static_cast<size_t>(std::countr_zero(word));
          if (base_idx + bit < build_matched->size()) {
            (*build_matched)[base_idx + bit] = 1;
          }
          word &= (word - 1);
        }
      }
    }
  }
  if (result->runtime() != nullptr) {
    for (const auto& rt : shard_runtimes) {
      result->runtime()->relation_spills += rt.relation_spills;
    }
  }
  const Status merge_status = Relation::MergeShardsInto(shards, result);
  if (first_error.ok() && merge_status != Status::kSuccess) {
    first_error = merge_status;
  }
  for (const PaddedComparison& c : comparisons) {
    *join_comparisons += c.value;
  }
  return first_error;
}

inline size_t FixedJoinRowBytes(const Relation& left, const Relation& right,
                                const Schema& result_schema) {
  if (!left.uniform_cell_types || !right.uniform_cell_types ||
      !Relation::HasAmpleMemoryBudget()) {
    return 0;
  }
  for (size_t col = 0; col < result_schema.ColumnCount(); ++col) {
    const ValueType vt = result_schema.GetColumn(col).Type();
    if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
        vt != ValueType::kDouble && vt != ValueType::kNull) {
      return 0;
    }
  }
  return static_cast<size_t>(result_schema.ColumnCount()) * 40;
}

template <typename Key, typename Hash = std::hash<Key>, typename SkipBuild,
          typename BuildKey, typename SkipProbe, typename ProbeKey,
          typename MatchFn, typename MarkBuildFn, typename UnmatchedProbeFn>
Status ExecuteFlatBucketJoin(  // NOLINT(misc-use-anonymous-namespace)
    const Relation& build_side, Relation& probe_side,
    const std::vector<slot_t>& probe_columns, bool probe_outer_emit,
    bool stream_is_left, const Row* build_base,
    std::vector<char>* build_matched, std::vector<uint64_t>* build_matched_bits,
    size_t fixed_row_bytes, bool can_parallelize, size_t probe_workers,
    const std::vector<BytecodeProgram>* residuals, Relation* result,
    Status* residual_error, SkipBuild skip_build, BuildKey build_key,
    SkipProbe skip_probe, ProbeKey probe_key, MatchFn matches,
    MarkBuildFn mark_build, UnmatchedProbeFn emit_unmatched_probe) {
  const auto probe_with = [&](const auto& buckets) -> Status {
    if (can_parallelize) {
      RETURN_IF_FAIL(ParallelHashProbe(
          buckets, probe_side, probe_columns, probe_key, probe_outer_emit,
          build_side.schema.ColumnCount(), probe_workers, result,
          &result->join_comparisons, stream_is_left, build_base, build_matched,
          residuals, build_matched_bits, fixed_row_bytes));
      return *residual_error;
    }
    const size_t flush_granularity = Relation::ChargeFlushGranularity();
    return probe_side.ForEachRow([&](const Row& probe_row) {
      bool matched = false;
      if (!skip_probe(probe_row)) {
        const auto [begin, end] = buckets.equal_range(probe_key(probe_row));
        for (auto iter = begin; iter != end; ++iter) {
          ++result->join_comparisons;
          Row combined = stream_is_left ? ConcatRows(probe_row, *iter->second)
                                        : ConcatRows(*iter->second, probe_row);
          if (matches(combined)) {
            mark_build(*iter->second);
            AppendRowWithFixedHint(*result, std::move(combined),
                                   fixed_row_bytes, flush_granularity);
            matched = true;
          }
        }
      }
      if (!matched) {
        emit_unmatched_probe(probe_row);
      }
    });
  };
  const std::span<const Row> build_rows = build_side.InMemoryRows();
  const size_t build_workers =
      !build_side.HasSpill() && build_rows.size() >= 8192
          ? ParallelWorkerCount(build_rows.size() / 4096)
          : 1;
  if (build_workers > 1) {
    ShardedFlatJoinBuckets<Key, Hash> buckets;
    RETURN_IF_FAIL(buckets.BuildParallel(build_rows, build_key, skip_build,
                                         build_workers));
    return probe_with(buckets);
  }
  FlatJoinBuckets<Key, Hash> buckets;
  buckets.reserve(build_rows.size());
  for (const Row& row : build_rows) {
    if (!skip_build(row)) {
      buckets.emplace(build_key(row), &row);
    }
  }
  return probe_with(buckets);
}

inline Status ValidateResidualIfUnevaluated(
    const Relation& target, size_t initial_comparisons,
    const std::vector<Expression>& residual, Status residual_error,
    const Scope* outer, bool skip = false) {
  if (residual_error != Status::kSuccess) {
    return residual_error;
  }
  if (skip || target.join_comparisons != initial_comparisons ||
      residual.empty()) {
    return Status::kSuccess;
  }
  Row dummy_row(std::vector<Value>(target.schema.ColumnCount()));
  Scope scope{.row = &dummy_row, .schema = &target.schema, .outer = outer};
  scope.using_columns = target.using_columns.get();
  const auto validate_cols = [&](const auto& self,
                                 const Expression& expr) -> Status {
    if (!expr || expr->Type() == TypeTag::kQueryExp) {
      return Status::kSuccess;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      if (col.name != "*") {
        RETURN_IF_FAIL(TryLookup(col, scope).GetStatus());
      }
      return Status::kSuccess;
    }
    for (const Expression& child : ExpressionChildren(expr)) {
      RETURN_IF_FAIL(self(self, child));
    }
    return Status::kSuccess;
  };
  for (const Expression& predicate : residual) {
    RETURN_IF_FAIL(validate_cols(validate_cols, predicate));
  }
  return Status::kSuccess;
}

inline void RecordJoinStatsAndTime(
    const Relation& stats_src, Relation& joined, TransactionContext& context,
    std::chrono::steady_clock::time_point join_begin) {
  joined.hash_joins = stats_src.hash_joins;
  joined.hybrid_hash_joins = stats_src.hybrid_hash_joins;
  joined.in_memory_hash_joins = stats_src.in_memory_hash_joins;
  joined.nested_loop_joins = stats_src.nested_loop_joins;
  joined.join_comparisons = stats_src.join_comparisons;
  if (context.execution_runtime() != nullptr) {
    context.execution_runtime()->join_ms += ElapsedMs(join_begin);
  }
}

template <typename MatchFn, typename MarkBuildFn, typename UnmatchedProbeFn>
Status DispatchInMemoryHashJoin(  // NOLINT(misc-use-anonymous-namespace)
    const Relation& left, const Relation& right, const Relation& build_side,
    Relation& probe_side, const std::vector<slot_t>& left_columns,
    const std::vector<slot_t>& right_columns,
    const std::vector<slot_t>& build_columns,
    const std::vector<slot_t>& probe_columns,
    const std::vector<int64_t>& build_key_offsets,
    const std::vector<int64_t>& probe_key_offsets, bool has_null_safe_key,
    bool probe_outer_emit, bool stream_is_left, const Row* build_base,
    std::vector<char>* matched_ptr, std::vector<uint64_t>* matched_bits_ptr,
    size_t fixed_row_bytes, bool can_parallelize, size_t probe_workers,
    const std::vector<BytecodeProgram>* probe_residuals, Relation* result,
    Status* residual_error, bool allow_packed_ranges, MatchFn matches,
    MarkBuildFn mark_build, UnmatchedProbeFn emit_unmatched_probe) {
  if (!has_null_safe_key && SingleIntegerJoinKey(left.schema, left_columns) &&
      SingleIntegerJoinKey(right.schema, right_columns)) {
    return ExecuteFlatBucketJoin<int64_t>(
        build_side, probe_side, probe_columns, probe_outer_emit, stream_is_left,
        build_base, matched_ptr, matched_bits_ptr, fixed_row_bytes,
        can_parallelize, probe_workers, probe_residuals, result, residual_error,
        [&](const Row& r) { return HasNullKey(r, build_columns); },
        [&](const Row& r) {
          return AddJoinKeyBias(IntegerJoinKey(r, build_columns[0]),
                                build_key_offsets[0]);
        },
        [&](const Row& r) { return HasNullKey(r, probe_columns); },
        [&](const Row& r) {
          return AddJoinKeyBias(IntegerJoinKey(r, probe_columns[0]),
                                probe_key_offsets[0]);
        },
        matches, mark_build, emit_unmatched_probe);
  }
  if (!has_null_safe_key && CompositeIntJoinKey(left.schema, left_columns,
                                                right.schema, right_columns)) {
    if (allow_packed_ranges) {
      if (const auto packed = BuildPackedJoinRanges(build_side, build_columns,
                                                    build_key_offsets)) {
        return ExecuteFlatBucketJoin<int64_t>(
            build_side, probe_side, probe_columns, probe_outer_emit,
            stream_is_left, build_base, matched_ptr, matched_bits_ptr,
            fixed_row_bytes, can_parallelize, probe_workers, probe_residuals,
            result, residual_error,
            [&](const Row& r) { return HasNullKey(r, build_columns); },
            [&](const Row& r) {
              return packed->Encode(r, build_columns, build_key_offsets);
            },
            [&](const Row& r) { return HasNullKey(r, probe_columns); },
            [&](const Row& r) {
              return packed->Encode(r, probe_columns, probe_key_offsets);
            },
            matches, mark_build, emit_unmatched_probe);
      }
    }
    constexpr auto kInvalidPacked = static_cast<int64_t>(
        (static_cast<uint64_t>(0x80000000ULL) << 32) | 0x80000000ULL);
    auto fits_i32 = [](int64_t v) noexcept {
      return v >= static_cast<int64_t>(std::numeric_limits<int32_t>::min()) &&
             v <= static_cast<int64_t>(std::numeric_limits<int32_t>::max());
    };
    auto pack_2x32 = [](int64_t k0, int64_t k1) noexcept -> int64_t {
      return static_cast<int64_t>((static_cast<uint64_t>(static_cast<uint32_t>(
                                       static_cast<int32_t>(k0)))
                                   << 32) |
                                  static_cast<uint64_t>(static_cast<uint32_t>(
                                      static_cast<int32_t>(k1))));
    };
    bool can_pack = (build_columns.size() == 2);
    if (can_pack) {
      for (const Row& row : build_side.InMemoryRows()) {
        if (HasNullKey(row, build_columns)) {
          continue;
        }
        const int64_t k0 = AddJoinKeyBias(IntegerJoinKey(row, build_columns[0]),
                                          build_key_offsets[0]);
        const int64_t k1 = AddJoinKeyBias(IntegerJoinKey(row, build_columns[1]),
                                          build_key_offsets[1]);
        if (!fits_i32(k0) || !fits_i32(k1) ||
            pack_2x32(k0, k1) == kInvalidPacked) {
          can_pack = false;
          break;
        }
      }
    }
    if (can_pack) {
      return ExecuteFlatBucketJoin<int64_t>(
          build_side, probe_side, probe_columns, probe_outer_emit,
          stream_is_left, build_base, matched_ptr, matched_bits_ptr,
          fixed_row_bytes, can_parallelize, probe_workers, probe_residuals,
          result, residual_error,
          [&](const Row& r) { return HasNullKey(r, build_columns); },
          [&](const Row& r) {
            return pack_2x32(AddJoinKeyBias(IntegerJoinKey(r, build_columns[0]),
                                            build_key_offsets[0]),
                             AddJoinKeyBias(IntegerJoinKey(r, build_columns[1]),
                                            build_key_offsets[1]));
          },
          [&](const Row& r) { return HasNullKey(r, probe_columns); },
          [&](const Row& r) noexcept -> int64_t {
            const int64_t k0 = AddJoinKeyBias(
                IntegerJoinKey(r, probe_columns[0]), probe_key_offsets[0]);
            const int64_t k1 = AddJoinKeyBias(
                IntegerJoinKey(r, probe_columns[1]), probe_key_offsets[1]);
            return (!fits_i32(k0) || !fits_i32(k1)) ? kInvalidPacked
                                                    : pack_2x32(k0, k1);
          },
          matches, mark_build, emit_unmatched_probe);
    }
    return ExecuteFlatBucketJoin<CompositeIntKey, CompositeIntKeyHash>(
        build_side, probe_side, probe_columns, probe_outer_emit, stream_is_left,
        build_base, matched_ptr, matched_bits_ptr, fixed_row_bytes,
        can_parallelize, probe_workers, probe_residuals, result, residual_error,
        [&](const Row& r) { return HasNullKey(r, build_columns); },
        [&](const Row& r) {
          return EncodeCompositeIntKey(r, build_columns, &build_key_offsets);
        },
        [&](const Row& r) { return HasNullKey(r, probe_columns); },
        [&](const Row& r) {
          return EncodeCompositeIntKey(r, probe_columns, &probe_key_offsets);
        },
        matches, mark_build, emit_unmatched_probe);
  }
  if (!has_null_safe_key &&
      CanBorrowJoinKeys(build_side, probe_side, build_columns, probe_columns,
                        build_key_offsets, probe_key_offsets)) {
    return ExecuteFlatBucketJoin<BorrowedJoinKey, BorrowedJoinKeyHash>(
        build_side, probe_side, probe_columns, probe_outer_emit, stream_is_left,
        build_base, matched_ptr, matched_bits_ptr, fixed_row_bytes,
        can_parallelize, probe_workers, probe_residuals, result, residual_error,
        [&](const Row& r) { return HasNullKey(r, build_columns); },
        [&](const Row& r) {
          return BorrowedJoinKey{.row = &r,
                                 .columns = &build_columns,
                                 .biases = &build_key_offsets};
        },
        [&](const Row& r) { return HasNullKey(r, probe_columns); },
        [&](const Row& r) {
          return BorrowedJoinKey{.row = &r,
                                 .columns = &probe_columns,
                                 .biases = &probe_key_offsets};
        },
        matches, mark_build, emit_unmatched_probe);
  }
  return ExecuteFlatBucketJoin<std::string>(
      build_side, probe_side, probe_columns, probe_outer_emit, stream_is_left,
      build_base, matched_ptr, matched_bits_ptr, fixed_row_bytes,
      can_parallelize, probe_workers, probe_residuals, result, residual_error,
      [&](const Row& r) {
        return !has_null_safe_key && HasNullKey(r, build_columns);
      },
      [&](const Row& r) {
        return has_null_safe_key
                   ? EncodeNullSafeJoinKey(r, build_columns)
                   : EncodeJoinKey(r, build_columns, &build_key_offsets);
      },
      [&](const Row& r) {
        return !has_null_safe_key && HasNullKey(r, probe_columns);
      },
      [&](const Row& r) {
        return has_null_safe_key
                   ? EncodeNullSafeJoinKey(r, probe_columns)
                   : EncodeJoinKey(r, probe_columns, &probe_key_offsets);
      },
      matches, mark_build, emit_unmatched_probe);
}

inline size_t NestedLoopInnerChunkBytes() {
  const QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  if (budget.Unlimited()) {
    return size_t{1} << 30;
  }
  const size_t min_floor = std::min<size_t>(
      size_t{16} << 20, std::max<size_t>(size_t{4096}, budget.Limit() / 4));
  return std::max<size_t>(min_floor,
                          std::min(budget.Remaining() / 2, budget.Limit() / 4));
}

template <typename Fn>
Status ForEachRowChunk(Relation& rel, size_t chunk_bytes, Fn&& fn) {
  std::vector<Row> chunk;
  QueryMemoryCharge charge;
  size_t base = 0;
  Status first{Status::kSuccess};
  auto flush = [&] {
    if (chunk.empty() || first != Status::kSuccess) {
      return;
    }
    const Status st = fn(chunk, base);
    base += chunk.size();
    chunk.clear();
    charge.ReleaseAll();
    if (st != Status::kSuccess) {
      first = st;
    }
  };
  const Status stream = rel.ForEachRow([&](const Row& row) {
    if (first != Status::kSuccess) {
      return;
    }
    const size_t bytes = EstimateRowBytes(row) + 64;
    if (!chunk.empty() && charge.Bytes() + bytes > chunk_bytes) {
      flush();
    }
    if (!charge.TryAdd(bytes)) {
      if (!chunk.empty()) {
        flush();
      }
      if (first != Status::kSuccess) {
        return;
      }
      if (!charge.TryAdd(bytes)) {
        chunk.push_back(row);
        flush();
        return;
      }
    }
    chunk.push_back(row);
  });
  if (first == Status::kSuccess) {
    first = stream;
  }
  flush();
  return first;
}

}  // namespace tinylamb::relational_detail::row_join_detail
