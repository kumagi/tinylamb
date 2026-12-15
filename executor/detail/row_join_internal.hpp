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
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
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
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

template <typename Key, typename Hash = std::hash<Key>,
          typename Equal = std::equal_to<Key>>
class FlatJoinBuckets {
  struct Entry {
    Key first;
    const Row* second;
    uint32_t duplicate_next;
    uint32_t collision_next;
  };
  static constexpr uint32_t kNoEntry = std::numeric_limits<uint32_t>::max();

 public:
  class const_iterator {
   public:
    const_iterator() = default;
    const_iterator(const FlatJoinBuckets* b, uint32_t i) : b_(b), i_(i) {}
    const Entry& operator*() const { return b_->entries_[i_]; }
    const Entry* operator->() const { return &b_->entries_[i_]; }
    const_iterator& operator++() {
      i_ = b_->entries_[i_].duplicate_next;
      return *this;
    }
    bool operator==(const const_iterator&) const = default;

   private:
    const FlatJoinBuckets* b_{nullptr};
    uint32_t i_{kNoEntry};
  };

  using It = const_iterator;
  void reserve(size_t n) {
    if (n >= kNoEntry ||
        (sizeof(size_t) <= sizeof(uint32_t) &&
         n > (std::numeric_limits<size_t>::max() - 1) / 2) ||
        n + (n / 2) + 1 > std::numeric_limits<size_t>::max() / 2) {
      throw std::length_error("join bucket capacity overflow");
    }
    entries_.reserve(n);
    buckets_.assign(std::bit_ceil(std::max<size_t>(8, n + (n / 2) + 1)),
                    kNoEntry);
  }
  template <typename K>
  bool emplace(K&& key, const Row* val) {
    EnsureBuckets();
    return EmplaceAt(std::forward<K>(key), val, BucketIndex(key));
  }
  template <typename K>
  bool emplace_hashed(K&& key, const Row* val, uint64_t hash) {
    EnsureBuckets();
    return EmplaceAt(std::forward<K>(key), val, HashBucket(hash));
  }
  [[nodiscard]] std::pair<It, It> equal_range(const Key& key) const {
    return buckets_.empty() ? Range(kNoEntry)
                            : Range(FindHead(key, BucketIndex(key)));
  }
  [[nodiscard]] std::pair<It, It> equal_range_hashed(const Key& key,
                                                     uint64_t hash) const {
    return buckets_.empty() ? Range(kNoEntry)
                            : Range(FindHead(key, HashBucket(hash)));
  }
  void PrefetchBucket(const Key& key) const {
    if (!buckets_.empty()) {
      __builtin_prefetch(&buckets_[BucketIndex(key)]);
    }
  }
  void PrefetchBucketHashed(uint64_t hash) const {
    if (!buckets_.empty()) {
      __builtin_prefetch(&buckets_[HashBucket(hash)]);
    }
  }

 private:
  [[nodiscard]] std::pair<It, It> Range(uint32_t head) const {
    return {It(this, head), It(this, kNoEntry)};
  }
  void EnsureBuckets() {
    if (buckets_.empty()) {
      buckets_.assign(8, kNoEntry);
    }
  }
  [[nodiscard]] size_t HashBucket(uint64_t h) const {
    return static_cast<size_t>(h) & (buckets_.size() - 1);
  }
  template <typename K>
  bool EmplaceAt(K&& key, const Row* val, size_t b) {
    const uint32_t head = FindHead(key, b);
    const auto idx = static_cast<uint32_t>(entries_.size());
    entries_.push_back(Entry{std::forward<K>(key), val, head, buckets_[b]});
    buckets_[b] = idx;
    return head == kNoEntry;
  }
  [[nodiscard]] size_t BucketIndex(const Key& key) const {
    if constexpr (std::is_same_v<Key, int64_t>) {
      return HashBucket(SplitMix64Finalizer(static_cast<uint64_t>(key)));
    } else {
      return HashBucket(hash_(key));
    }
  }
  [[nodiscard]] uint32_t FindHead(const Key& key, size_t b) const {
    for (uint32_t i = buckets_[b]; i != kNoEntry;
         i = entries_[i].collision_next) {
      if (equal_(entries_[i].first, key)) {
        return i;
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
class ShardedFlatJoinBuckets {
 public:
  static constexpr size_t kShards = 64;
  using BucketType = FlatJoinBuckets<Key, Hash, Equal>;
  using const_iterator = typename BucketType::const_iterator;

  template <typename KeyOf, typename SkipFn>
  Status BuildParallel(std::span<const Row> rows, KeyOf key_of, SkipFn skip,
                       size_t workers) {
    struct Item {
      Key k;
      const Row* v;
      uint64_t h;
    };
    const size_t tot = rows.size();
    workers = std::max<size_t>(1, std::min(workers, tot));
    std::vector<std::array<std::vector<Item>, kShards>> parts(workers);
    const size_t approx = std::max<size_t>(4, ((tot / workers) / kShards) + 4);
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
      auto& loc = parts[w];
      for (auto& v : loc) {
        v.reserve(approx);
      }
      for (size_t i = (tot * w) / workers, end = (tot * (w + 1)) / workers;
           i < end; ++i) {
        const Row& r = rows[i];
        if (!skip(r)) {
          Key k = key_of(r);
          const uint64_t h = HashKey(k);
          loc[static_cast<size_t>(h >> 58)].push_back({std::move(k), &r, h});
        }
      }
    }));
    const size_t mw = std::min(workers, kShards);
    std::mutex mu;
    Status err = Status::kSuccess;
    RETURN_IF_FAIL(RunParallelTasks(mw, [&](size_t w) {
      try {
        for (size_t s = w; s < kShards; s += mw) {
          size_t cnt = 0;
          for (size_t t = 0; t < workers; ++t) {
            cnt += parts[t][s].size();
          }
          shards_[s].reserve(cnt);
          for (size_t t = 0; t < workers; ++t) {
            for (Item& it : parts[t][s]) {
              shards_[s].emplace_hashed(std::move(it.k), it.v, it.h);
            }
            std::vector<Item>().swap(parts[t][s]);
          }
        }
      } catch (const std::exception& e) {
        std::scoped_lock lock(mu);
        if (err.ok()) {
          err = StatusError(StatusCode::kRuntimeError, e.what());
        }
      }
    }));
    return err;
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
      const Key& key, uint64_t h) const {
    return shards_[static_cast<size_t>(h >> 58)].equal_range_hashed(key, h);
  }
  void PrefetchBucket(const Key& key) const {
    PrefetchBucketHashed(HashKey(key));
  }
  void PrefetchBucketHashed(uint64_t h) const {
    shards_[static_cast<size_t>(h >> 58)].PrefetchBucketHashed(h);
  }

 private:
  Hash hash_{};
  std::array<BucketType, kShards> shards_;
};

}  // namespace tinylamb::relational_detail

namespace tinylamb::relational_detail::row_join_detail {

constexpr size_t kParallelProbeMinLeftRows = 16384;
constexpr size_t kParallelProbeChunk = 512;

inline std::vector<size_t> MatchingColumnOffsets(const Schema& schema,
                                                 const std::string& name) {
  std::vector<size_t> out;
  out.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (IdentifierEquals(schema.GetColumn(i).Name().name, name)) {
      out.push_back(i);
    }
  }
  return out;
}

inline bool IsDeclaredUsingEquality(
    const Expression& expr, const std::vector<std::string>& using_cols) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp || using_cols.empty()) {
    return false;
  }
  const auto& b = expr->AsBinaryExpression();
  if (b.Op() != BinaryOperation::kEquals ||
      b.Left()->Type() != TypeTag::kColumnValue ||
      b.Right()->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const ColumnName& l = b.Left()->AsColumnValue().GetColumnName();
  const ColumnName& r = b.Right()->AsColumnValue().GetColumnName();
  return l.schema.empty() && r.schema.empty() &&
         IdentifierEquals(l.name, r.name) &&
         ContainsIdentifier(using_cols, l.name);
}

inline std::optional<std::vector<BytecodeProgram>> CompileProbeResiduals(
    const std::vector<Expression>& preds, const Schema& schema) {
  if (preds.empty() || !BytecodeEnabled() ||
      ::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_PARALLEL_JOIN_RESIDUAL")) {
    return std::nullopt;
  }
  std::vector<BytecodeProgram> progs;
  progs.reserve(preds.size());
  for (const auto& p : preds) {
    if (!p || ContainsQuery(p) || ContainsParameterSlot(p) ||
        !SafeToReduceEvaluationCountWithSchema(p, schema)) {
      return std::nullopt;
    }
    auto prog = BytecodeCompiler::CompileRowCached(
        p, schema, BytecodeCompiler::Context::kFilter);
    if (!prog || prog->ResultType() == ValueType::kNull) {
      return std::nullopt;
    }
    progs.push_back(std::move(*prog));
  }
  return progs;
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

inline Row CombineOrPadMutableRow(Row& mut, std::span<const Value> extra,
                                  size_t null_count, bool mut_on_left) {
  auto& v = mut.values_;
  const size_t add = extra.empty() ? null_count : extra.size();
  if (mut_on_left) {
    if (extra.empty()) {
      v.resize(v.size() + add);
    } else {
      ::tinylamb::ReserveGeometric(v, add);
      v.insert(v.end(), extra.begin(), extra.end());
    }
    return std::move(mut);
  }
  const size_t w = v.size();
  if (v.capacity() >= add + w) {
    v.resize(add + w);
    std::move_backward(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(w),
                       v.end());
    if (extra.empty()) {
      std::fill_n(v.begin(), add, Value());
    } else {
      std::copy(extra.begin(), extra.end(), v.begin());
    }
    return std::move(mut);
  }
  std::vector<Value> out;
  out.reserve(add + w);
  if (extra.empty()) {
    out.resize(add);
  } else {
    out.insert(out.end(), extra.begin(), extra.end());
  }
  out.insert(out.end(), std::make_move_iterator(v.begin()),
             std::make_move_iterator(v.end()));
  std::vector<Value>().swap(v);
  return Row(std::move(out));
}

inline Row PadMutableRowNulls(Row& src, size_t pad_cols, bool src_on_left) {
  return CombineOrPadMutableRow(src, {}, pad_cols, src_on_left);
}

inline Row CombineMutableWithBuildRow(Row& mut_probe, const Row& build_row,
                                      bool stream_is_left) {
  return CombineOrPadMutableRow(mut_probe, build_row.values_, 0,
                                stream_is_left);
}

template <typename Buckets, typename KeyOf>
Status ParallelHashProbe(  // NOLINT(misc-use-anonymous-namespace)
    Buckets& buckets, Relation& left, const std::vector<slot_t>& lcols,
    KeyOf key_of, bool lo_emit, size_t rwidth, size_t wcnt, Relation* result,
    size_t* jcmps, bool s_left = true, const Row* bbase = nullptr,
    std::vector<char>* bm = nullptr,
    const std::vector<BytecodeProgram>* res = nullptr,
    std::vector<uint64_t>* bmb = nullptr, size_t fbytes = 0) {
  const auto lrows = left.InMemoryRows();
  const bool can_mv = !left.HasSharedRowsOnly();
  const size_t tot = lrows.size(), fg = Relation::ChargeFlushGranularity();
  const bool no_rel = ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_PARALLEL_PROBE_RELEASE");
  const size_t nw = std::min(
      {wcnt, (tot + kParallelProbeChunk - 1) / kParallelProbeChunk, tot});
  std::vector<Relation> shards(nw);
  std::vector<ExecutionRuntime> rts(nw);
  const bool ample = Relation::HasAmpleMemoryBudget();
  const size_t res_est =
      std::min<size_t>((tot + nw - 1) / nw, lo_emit ? 65536 : 2048);
  for (size_t w = 0; w < nw; ++w) {
    shards[w].set_runtime(&rts[w]);
    shards[w].schema = result->schema;
    if (ample) {
      shards[w].rows.reserve(res_est);
    }
  }
  struct alignas(64) PadCnt {
    size_t v{0};
  };
  std::vector<PadCnt> cmps(nw);
  const size_t bwords = (bm != nullptr && bbase != nullptr && nw > 1)
                            ? (bm->size() + 63) / 64
                            : 0;
  QueryMemoryCharge bchg;
  std::vector<std::vector<uint64_t>> wbits;
  if (bwords > 0 && bchg.TryAdd(nw * bwords * sizeof(uint64_t))) {
    wbits.assign(nw, std::vector<uint64_t>(bwords, 0));
  }
  std::mutex mu;
  Status err{Status::kSuccess};
  auto set_err = [&](const Status& st) {
    std::scoped_lock lock(mu);
    if (err.ok()) {
      err = st;
    }
  };
  constexpr bool kHashed =
      requires(const Buckets& b, const decltype(key_of(lrows[0]))& k) {
        b.HashKey(k);
        b.equal_range_hashed(k, uint64_t{0});
        b.PrefetchBucketHashed(uint64_t{0});
      };

  auto worker = [&](size_t wid) {
    Relation& loc = shards[wid];
    uint64_t* lbits = !wbits.empty() ? wbits[wid].data() : nullptr;
    auto mark = [&](const Row* br) {
      if (bm == nullptr) {
        return;
      }
      const auto idx = static_cast<size_t>(br - bbase);
      if (lbits != nullptr) {
        lbits[idx >> 6] |= (uint64_t{1} << (idx & 63));
      } else if (nw <= 1) {
        (*bm)[idx] = 1;
      } else {
        std::atomic_ref<char> f((*bm)[idx]);
        if (f.load(std::memory_order_relaxed) == 0) {
          f.store(1, std::memory_order_relaxed);
        }
      }
    };
    const size_t beg = (tot * wid) / nw, end = (tot * (wid + 1)) / nw;
    if (beg >= end) {
      return;
    }
    auto pair_row = [&](const Row& l, const Row& r) {
      return s_left ? ConcatRows(l, r) : ConcatRows(r, l);
    };
    auto emit = [&](Row&& r) {
      AppendRowWithFixedHint(loc, std::move(r), fbytes, fg);
    };
    auto emit_unm = [&](size_t ri) {
      if (can_mv) {
        emit(PadMutableRowNulls(left.rows[ri], rwidth, s_left));
        return;
      }
      Row nulls{std::vector<Value>(rwidth)};
      emit(pair_row(lrows[ri], nulls));
    };
    try {
      constexpr size_t kBatch = 16;
      using KT = std::decay_t<decltype(key_of(lrows[beg]))>;
      struct Slot {
        KT key{};
        uint64_t h{0};
        bool is_null{false};
      };
      std::array<Slot, kBatch> batch{};
      for (size_t c = beg; c < end; c += kBatch) {
        const size_t cnt = std::min(kBatch, end - c);
        for (size_t j = 0; j < cnt; ++j) {
          const Row& pr = lrows[c + j];
          batch[j].is_null = HasNullKey(pr, lcols);
          if (!batch[j].is_null) {
            batch[j].key = key_of(pr);
            if constexpr (kHashed) {
              batch[j].h = buckets.HashKey(batch[j].key);
              buckets.PrefetchBucketHashed(batch[j].h);
            } else {
              buckets.PrefetchBucket(batch[j].key);
            }
          }
        }
        for (size_t j = 0; j < cnt; ++j) {
          const Row& lr = lrows[c + j];
          if (batch[j].is_null) {
            if (lo_emit) {
              emit_unm(c + j);
            }
            continue;
          }
          const auto [eb, ee] = [&]() {
            if constexpr (kHashed) {
              return buckets.equal_range_hashed(batch[j].key, batch[j].h);
            } else {
              return buckets.equal_range(batch[j].key);
            }
          }();
          if (eb == ee) {
            if (lo_emit) {
              emit_unm(c + j);
            }
            continue;
          }
          bool hit = false;
          for (auto it = eb; it != ee;) {
            const Row* br = it->second;
            ++it;
            ++cmps[wid].v;
            if (res != nullptr) {
              Row comb = pair_row(lr, *br);
              bool ok = true;
              for (const auto& prog : *res) {
                auto val = TryEvaluateRowAuto(prog, comb);
                if (!val.HasValue()) {
                  set_err(val.GetStatus());
                  return;
                }
                if (!Truthy(val.Value())) {
                  ok = false;
                  break;
                }
              }
              if (ok) {
                hit = true;
                mark(br);
                emit(std::move(comb));
              }
              continue;
            }
            mark(br);
            emit((it == ee && can_mv)
                     ? CombineMutableWithBuildRow(left.rows[c + j], *br, s_left)
                     : pair_row(lr, *br));
          }
          if (res != nullptr && !hit && lo_emit) {
            emit_unm(c + j);
          }
        }
      }
      if (!no_rel && can_mv) {
        for (size_t i = beg; i < end; ++i) {
          if (!left.rows[i].values_.empty()) {
            std::vector<Value>().swap(left.rows[i].values_);
          }
        }
      }
    } catch (const std::exception& e) {
      set_err(StatusError(StatusCode::kRuntimeError, e.what()));
    } catch (...) {
      set_err(StatusError(StatusCode::kRuntimeError, "parallel probe failed"));
    }
  };

  RETURN_IF_FAIL(RunParallelTasks(nw, worker));
  if (!wbits.empty() && bwords > 0) {
    if (bmb != nullptr) {
      bmb->assign(bwords, 0);
    }
    for (size_t k = 0; k < bwords; ++k) {
      uint64_t w = 0;
      for (const auto& wb : wbits) {
        w |= wb[k];
      }
      if (bmb != nullptr) {
        (*bmb)[k] = w;
      } else {
        for (const size_t bi = k * 64; w != 0; w &= (w - 1)) {
          const auto bit = static_cast<size_t>(std::countr_zero(w));
          if (bi + bit < bm->size()) {
            (*bm)[bi + bit] = 1;
          }
        }
      }
    }
  }
  if (result->runtime() != nullptr) {
    for (const auto& rt : rts) {
      result->runtime()->relation_spills += rt.relation_spills;
    }
  }
  const Status mst = Relation::MergeShardsInto(shards, result);
  if (err.ok() && mst != Status::kSuccess) {
    err = mst;
  }
  for (const auto& c : cmps) {
    *jcmps += c.v;
  }
  return err;
}

inline size_t FixedJoinRowBytes(const Relation& l, const Relation& r,
                                const Schema& out_schema) {
  if (!l.uniform_cell_types || !r.uniform_cell_types ||
      !Relation::HasAmpleMemoryBudget()) {
    return 0;
  }
  for (size_t c = 0; c < out_schema.ColumnCount(); ++c) {
    const ValueType vt = out_schema.GetColumn(c).Type();
    if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
        vt != ValueType::kDouble && vt != ValueType::kNull) {
      return 0;
    }
  }
  return static_cast<size_t>(out_schema.ColumnCount()) * 40;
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
  auto probe_with = [&](const auto& buckets) -> Status {
    if (can_parallelize) {
      RETURN_IF_FAIL(ParallelHashProbe(
          buckets, probe_side, probe_columns, probe_key, probe_outer_emit,
          build_side.schema.ColumnCount(), probe_workers, result,
          &result->join_comparisons, stream_is_left, build_base, build_matched,
          residuals, build_matched_bits, fixed_row_bytes));
      return *residual_error;
    }
    const size_t flush_g = Relation::ChargeFlushGranularity();
    return probe_side.ForEachRow([&](const Row& pr) {
      bool matched = false;
      if (!skip_probe(pr)) {
        const auto [b, e] = buckets.equal_range(probe_key(pr));
        for (auto it = b; it != e; ++it) {
          ++result->join_comparisons;
          Row comb = stream_is_left ? ConcatRows(pr, *it->second)
                                    : ConcatRows(*it->second, pr);
          if (matches(comb)) {
            mark_build(*it->second);
            AppendRowWithFixedHint(*result, std::move(comb), fixed_row_bytes,
                                   flush_g);
            matched = true;
          }
        }
      }
      if (!matched) {
        emit_unmatched_probe(pr);
      }
    });
  };
  const auto build_rows = build_side.InMemoryRows();
  const size_t bw = !build_side.HasSpill() && build_rows.size() >= 8192
                        ? ParallelWorkerCount(build_rows.size() / 4096)
                        : 1;
  if (bw > 1) {
    ShardedFlatJoinBuckets<Key, Hash> buckets;
    RETURN_IF_FAIL(
        buckets.BuildParallel(build_rows, build_key, skip_build, bw));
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

inline Status ValidateResidualIfUnevaluated(const Relation& target,
                                            size_t init_cmps,
                                            const std::vector<Expression>& res,
                                            const Status& res_err,
                                            const Scope* outer,
                                            bool skip = false) {
  RETURN_IF_FAIL(res_err);
  if (skip || target.join_comparisons != init_cmps || res.empty()) {
    return Status::kSuccess;
  }
  Row dummy(std::vector<Value>(target.schema.ColumnCount()));
  Scope sc{.row = &dummy, .schema = &target.schema, .outer = outer};
  sc.using_columns = target.using_columns.get();
  auto check = [&](const auto& self, const Expression& e) -> Status {
    if (!e || e->Type() == TypeTag::kQueryExp) {
      return Status::kSuccess;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      return col.name == "*" ? Status::kSuccess
                             : TryLookup(col, sc).GetStatus();
    }
    for (const Expression& c : ExpressionChildren(e)) {
      RETURN_IF_FAIL(self(self, c));
    }
    return Status::kSuccess;
  };
  for (const Expression& p : res) {
    RETURN_IF_FAIL(check(check, p));
  }
  return Status::kSuccess;
}

inline void RecordJoinStatsAndTime(
    const Relation& src, Relation& dst, TransactionContext& ctx,
    std::chrono::steady_clock::time_point begin) {
  dst.hash_joins = src.hash_joins;
  dst.hybrid_hash_joins = src.hybrid_hash_joins;
  dst.in_memory_hash_joins = src.in_memory_hash_joins;
  dst.nested_loop_joins = src.nested_loop_joins;
  dst.join_comparisons = src.join_comparisons;
  if (ctx.execution_runtime() != nullptr) {
    ctx.execution_runtime()->join_ms += ElapsedMs(begin);
  }
}

template <typename MatchFn, typename MarkBuildFn, typename UnmatchedProbeFn>
Status DispatchInMemoryHashJoin(  // NOLINT(misc-use-anonymous-namespace)
    const Relation& left, const Relation& right, const Relation& build_side,
    Relation& probe_side, const std::vector<slot_t>& lc,
    const std::vector<slot_t>& rc, const std::vector<slot_t>& bc,
    const std::vector<slot_t>& pc, const std::vector<int64_t>& bo,
    const std::vector<int64_t>& po, bool nsk, bool po_emit, bool s_left,
    const Row* bbase, std::vector<char>* bm, std::vector<uint64_t>* bmb,
    size_t fbytes, bool can_par, size_t pw,
    const std::vector<BytecodeProgram>* res, Relation* result, Status* rerr,
    bool allow_packed, MatchFn matches, MarkBuildFn mark_build,
    UnmatchedProbeFn unmatched) {
  auto run = [&]<typename Key, typename Hash = std::hash<Key>>(auto kfn,
                                                               auto sfn) {
    return ExecuteFlatBucketJoin<Key, Hash>(
        build_side, probe_side, pc, po_emit, s_left, bbase, bm, bmb, fbytes,
        can_par, pw, res, result, rerr,
        [&](const Row& r) { return sfn(r, bc); },
        [&](const Row& r) { return kfn(r, bc, bo); },
        [&](const Row& r) { return sfn(r, pc); },
        [&](const Row& r) { return kfn(r, pc, po); }, matches, mark_build,
        unmatched);
  };
  auto nskip = [](const Row& r, const auto& c) { return HasNullKey(r, c); };
  if (!nsk && SingleIntegerJoinKey(left.schema, lc) &&
      SingleIntegerJoinKey(right.schema, rc)) {
    return run.template operator()<int64_t>(
        [](const Row& r, const auto& c, const auto& o) {
          return AddJoinKeyBias(IntegerJoinKey(r, c[0]), o[0]);
        },
        nskip);
  }
  if (!nsk && CompositeIntJoinKey(left.schema, lc, right.schema, rc)) {
    if (allow_packed) {
      if (const auto pk = BuildPackedJoinRanges(build_side, bc, bo)) {
        return run.template operator()<int64_t>(
            [&pk](const Row& r, const auto& c, const auto& o) {
              return pk->Encode(r, c, o);
            },
            nskip);
      }
    }
    constexpr auto kBadPack = static_cast<int64_t>(
        (static_cast<uint64_t>(0x80000000ULL) << 32) | 0x80000000ULL);
    auto fits = [](int64_t v) noexcept {
      return v >= std::numeric_limits<int32_t>::min() &&
             v <= std::numeric_limits<int32_t>::max();
    };
    auto pack2 = [](int64_t k0, int64_t k1) noexcept {
      return static_cast<int64_t>(
          (uint64_t{static_cast<uint32_t>(static_cast<int32_t>(k0))} << 32) |
          uint64_t{static_cast<uint32_t>(static_cast<int32_t>(k1))});
    };
    auto bias2 = [](const Row& r, const auto& c, const auto& o) {
      return std::pair{AddJoinKeyBias(IntegerJoinKey(r, c[0]), o[0]),
                       AddJoinKeyBias(IntegerJoinKey(r, c[1]), o[1])};
    };
    if (bc.size() == 2 &&
        std::ranges::all_of(build_side.InMemoryRows(), [&](const Row& row) {
          if (HasNullKey(row, bc)) {
            return true;
          }
          const auto [k0, k1] = bias2(row, bc, bo);
          return fits(k0) && fits(k1) && pack2(k0, k1) != kBadPack;
        })) {
      return run.template operator()<int64_t>(
          [&](const Row& r, const auto& c, const auto& o) noexcept {
            const auto [k0, k1] = bias2(r, c, o);
            return (!fits(k0) || !fits(k1)) ? kBadPack : pack2(k0, k1);
          },
          nskip);
    }
    return run.template operator()<CompositeIntKey, CompositeIntKeyHash>(
        [](const Row& r, const auto& c, const auto& o) {
          return EncodeCompositeIntKey(r, c, &o);
        },
        nskip);
  }
  if (!nsk && CanBorrowJoinKeys(build_side, probe_side, bc, pc, bo, po)) {
    return run.template operator()<BorrowedJoinKey, BorrowedJoinKeyHash>(
        [](const Row& r, const auto& c, const auto& o) {
          return BorrowedJoinKey{.row = &r, .columns = &c, .biases = &o};
        },
        nskip);
  }
  return run.template operator()<std::string>(
      [nsk](const Row& r, const auto& c, const auto& o) {
        return nsk ? EncodeNullSafeJoinKey(r, c) : EncodeJoinKey(r, c, &o);
      },
      [nsk](const Row& r, const auto& c) { return !nsk && HasNullKey(r, c); });
}

inline size_t NestedLoopInnerChunkBytes() {
  const auto& b = QueryMemoryBudget::Global();
  if (b.Unlimited()) {
    return size_t{1} << 30;
  }
  const size_t floor = std::min<size_t>(
      size_t{16} << 20, std::max<size_t>(size_t{4096}, b.Limit() / 4));
  return std::max<size_t>(floor, std::min(b.Remaining() / 2, b.Limit() / 4));
}

template <typename Fn>
Status ForEachRowChunk(Relation& rel, size_t chunk_bytes, Fn&& fn) {
  std::vector<Row> chunk;
  QueryMemoryCharge charge;
  size_t base = 0;
  Status first{Status::kSuccess};
  auto flush = [&] {
    if (chunk.empty() || !first.ok()) {
      return;
    }
    const Status st = fn(chunk, base);
    base += chunk.size();
    chunk.clear();
    charge.ReleaseAll();
    if (!st.ok()) {
      first = st;
    }
  };
  const Status stream = rel.ForEachRow([&](const Row& row) {
    if (!first.ok()) {
      return;
    }
    const size_t bytes = EstimateRowBytes(row) + 64;
    if (!chunk.empty() && charge.Bytes() + bytes > chunk_bytes) {
      flush();
    }
    if (!charge.TryAdd(bytes)) {
      flush();
      if (!first.ok()) {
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
  if (first.ok()) {
    first = stream;
  }
  flush();
  return first;
}

}  // namespace tinylamb::relational_detail::row_join_detail
