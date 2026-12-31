/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "expression/column_value.hpp"
#include "expression/tier_c0.hpp"

namespace tinylamb {
namespace {

using BatchCache = QueryMemoryGrant::LocalBatchCache;
using OptCache = std::optional<BatchCache>;
using ConsumerGuard = QueryMemoryGrant::ActiveConsumerGuard;
using SorterPtr = std::unique_ptr<ExternalSorter>;
using FlatIndex = OocDistinctSink::DistinctFlatIndex;
using KeyVec = std::vector<OocSortKey>;
using ExprVec = std::vector<Expression>;
using SlotVec = std::vector<slot_t>;

constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
constexpr size_t kMaxSlot = std::numeric_limits<slot_t>::max();
constexpr size_t kMinWorkerBudget = size_t{16} << 10;
constexpr size_t kDefaultMaxIntSeenEntries = 65536;
constexpr size_t kHardMaxIntSeenEntries = size_t{1} << 20;
constexpr size_t kIntSeenBudgetBytesPerEntry = 256;
constexpr uint64_t kHashSeed = 0x9e3779b97f4a7c15ULL;

[[nodiscard]] constexpr size_t ComputeIntSeenCap(
    size_t worker_budget_bytes) noexcept {
  if (worker_budget_bytes == 0) {
    return kDefaultMaxIntSeenEntries;
  }
  return std::min<size_t>(kHardMaxIntSeenEntries,
                          worker_budget_bytes / kIntSeenBudgetBytesPerEntry);
}

bool AlwaysSpill() noexcept {
  return ProcessMemoryBudget::Global().AlwaysSpillEnabled();
}
template <typename T>
void FreeVec(std::vector<T>& v) noexcept {
  std::vector<T>().swap(v);
}
void ReleaseCache(OptCache& cache, bool reset = false) noexcept {
  if (cache.has_value()) {
    cache->ReleaseAll();
    if (reset) {
      cache.reset();
    }
  }
}
bool TryReserveSharedOp(std::atomic<size_t>& used, size_t add,
                        size_t cap) noexcept {
  size_t cur = used.load(std::memory_order_relaxed);
  while (true) {
    if (WillAddExceedRaw(cur, add, cap)) {
      return false;
    }
    if (used.compare_exchange_weak(cur, cur + add, std::memory_order_acq_rel,
                                   std::memory_order_relaxed)) {
      return true;
    }
  }
}

void ReleaseSharedOp(std::atomic<size_t>& used, size_t bytes) noexcept {
  if (bytes > 0) {
    used.fetch_sub(bytes, std::memory_order_relaxed);
  }
}

// Batched per-worker lease over an operator's shared atomic budget counter so
// skewed workers draw dynamically from the full op budget without per-row
// atomic traffic while honoring TINYLAMB_OP_MEMORY_BYTES even on unlimited
// grants.
struct SharedOpBudgetLease {
  std::atomic<size_t>* shared_used{nullptr};
  size_t* local_credit{nullptr};
  size_t budget_bytes{0};
  size_t refill_bytes{0};

  [[nodiscard]] bool Reserve(size_t add) const noexcept {
    if (shared_used == nullptr || budget_bytes == 0 || add == 0) {
      return true;
    }
    if (*local_credit >= add) {
      *local_credit -= add;
      return true;
    }
    const size_t deficit = add - *local_credit;
    const size_t chunk = std::max(deficit, refill_bytes);
    if (TryReserveSharedOp(*shared_used, chunk, budget_bytes)) {
      *local_credit = chunk - deficit;
      return true;
    }
    if (chunk != deficit &&
        TryReserveSharedOp(*shared_used, deficit, budget_bytes)) {
      *local_credit = 0;
      return true;
    }
    return false;
  }

  void Release(size_t bytes) const noexcept {
    if (shared_used == nullptr || budget_bytes == 0 || bytes == 0) {
      return;
    }
    ReleaseSharedOp(*shared_used, bytes);
  }

  void ReleaseCredit() const noexcept {
    if (shared_used == nullptr || budget_bytes == 0 || *local_credit == 0) {
      return;
    }
    ReleaseSharedOp(*shared_used, *local_credit);
    *local_credit = 0;
  }
};

void ReleaseIntSeen(FlatHashMap<int64_t, uint8_t>& int_seen,
                    size_t& int_seen_bytes, bool& int_null_seen,
                    size_t& mem_bytes, OptCache& cache,
                    const SharedOpBudgetLease* op_lease = nullptr) noexcept {
  int_seen = FlatHashMap<int64_t, uint8_t>{};
  const size_t rel = std::exchange(int_seen_bytes, 0);
  if (rel > 0) {
    mem_bytes = mem_bytes > rel ? (mem_bytes - rel) : 0;
    if (cache.has_value()) {
      cache->Release(std::min(rel, cache->HeldBytes()));
    }
    if (op_lease != nullptr) {
      op_lease->Release(rel);
    }
  }
  int_null_seen = false;
}

void TryCacheIntSeen(FlatHashMap<int64_t, uint8_t>& int_seen,
                     size_t& int_seen_bytes, int64_t key, size_t int_seen_cap,
                     size_t worker_budget_bytes, size_t& mem_bytes,
                     OptCache& cache,
                     const SharedOpBudgetLease* op_lease) noexcept {
  if (int_seen.size() >= int_seen_cap) {
    return;
  }
  const size_t cap = int_seen.capacity();
  const bool will_grow = cap == 0 || (int_seen.size() + 1) * 4 > cap * 3;
  size_t add_bytes = 0;
  if (will_grow) {
    // Matches FlatHashMap invariants (kMinCapacity=16, 3/4 load, no
    // tombstones) so actual_add <= add_bytes.
    constexpr size_t kMinCap = 16;
    constexpr size_t kSlotBytes = 1 + sizeof(std::pair<const int64_t, uint8_t>);
    const size_t slot_bytes =
        cap > 0 ? (int_seen.MemoryBytes() / cap) : kSlotBytes;
    const size_t next_cap = cap == 0 ? kMinCap : cap * 2;
    if (slot_bytes == 0 || next_cap > SIZE_MAX / slot_bytes) {
      return;
    }
    const size_t next_bytes = next_cap * slot_bytes;
    add_bytes = next_bytes > int_seen_bytes ? (next_bytes - int_seen_bytes) : 0;
    if (add_bytes > 0) {
      if (WillAddExceed(mem_bytes, add_bytes, worker_budget_bytes)) {
        return;
      }
      if (op_lease != nullptr && !op_lease->Reserve(add_bytes)) {
        return;
      }
      if (cache.has_value() && !cache->Reserve(add_bytes)) {
        if (op_lease != nullptr) {
          op_lease->Release(add_bytes);
        }
        return;
      }
    }
  }
  const size_t before_bytes = int_seen.MemoryBytes();
  const Status st = RunAllocSafe([&] {
    int_seen.emplace(key, uint8_t{1});
    return Status::kSuccess;
  });
  const size_t after_bytes = int_seen.MemoryBytes();
  if (!st.ok()) {
    if (add_bytes > 0) {
      if (cache.has_value()) {
        cache->Release(std::min(add_bytes, cache->HeldBytes()));
      }
      if (op_lease != nullptr) {
        op_lease->Release(add_bytes);
      }
    }
    return;
  }
  if (after_bytes != before_bytes) {
    const size_t actual_add =
        after_bytes > int_seen_bytes ? (after_bytes - int_seen_bytes) : 0;
    if (add_bytes > actual_add) {
      const size_t refund = add_bytes - actual_add;
      if (cache.has_value()) {
        cache->Release(std::min(refund, cache->HeldBytes()));
      }
      if (op_lease != nullptr) {
        op_lease->Release(refund);
      }
    }
    int_seen_bytes = after_bytes;
    mem_bytes += actual_add;
  } else if (add_bytes > 0) {
    if (cache.has_value()) {
      cache->Release(std::min(add_bytes, cache->HeldBytes()));
    }
    if (op_lease != nullptr) {
      op_lease->Release(add_bytes);
    }
  }
}

[[nodiscard]] size_t SaturatingAddSize(size_t a, size_t b) noexcept {
  return a > kMaxSize - b ? kMaxSize : (a + b);
}

[[nodiscard]] size_t DistinctFlatIndexBytes(const FlatIndex& index) noexcept {
  size_t bytes = (index.slots.size() * sizeof(uint32_t)) +
                 (index.row_hashes.capacity() * sizeof(uint64_t)) +
                 (index.computed_keys.capacity() * sizeof(Row));
  for (const Row& k : index.computed_keys) {
    bytes = SaturatingAddSize(bytes, EstimateRowMemoryBytes(k));
  }
  return bytes;
}

void ReleaseDistinctIndex(FlatIndex& index, size_t& mem_bytes, OptCache& cache,
                          bool flush = false,
                          SharedOpBudgetLease* op_lease = nullptr) noexcept {
  const size_t rel = DistinctFlatIndexBytes(index);
  index.Reset();
  if (rel > 0) {
    mem_bytes = mem_bytes > rel ? (mem_bytes - rel) : 0;
    if (cache.has_value()) {
      cache->Release(std::min(rel, cache->HeldBytes()));
    }
    if (op_lease != nullptr) {
      op_lease->Release(rel);
    }
  }
  if (flush && cache.has_value()) {
    cache->FlushUnusedCache();
  }
}

void ClearDistinctMem(FlatIndex& idx, std::vector<Row>& rows, size_t& mem,
                      OptCache& cache, bool reset = false,
                      SharedOpBudgetLease* op_lease = nullptr) noexcept {
  FreeVec(rows);
  idx.Reset();
  if (op_lease != nullptr) {
    op_lease->Release(mem);
    op_lease->ReleaseCredit();
  }
  mem = 0;
  ReleaseCache(cache, reset);
}
Status PollCancel(const PipelineContext* ctx, size_t& iter) noexcept {
  return (iter++ & 4095U) == 0 ? CheckOocCancel(ctx) : Status::kSuccess;
}
std::string Pad(int indent) {
  std::string s(static_cast<size_t>(std::max(0, indent)), ' ');
  return s;
}
Status InvalidArg(const char* m) {
  return StatusError(StatusCode::kInvalidArgument, m);
}
Status Corrupt(const char* m) { return StatusError(StatusCode::kCorrupt, m); }
bool ProjFits(const std::optional<SlotVec>& proj, size_t cols) noexcept {
  return !proj.has_value() ||
         std::ranges::all_of(*proj, [cols](slot_t s) { return s < cols; });
}
bool TryReserveCache(PipelineContext* ctx, OptCache& cache, size_t bytes,
                     size_t cap, size_t used = 0) {
  if (ctx == nullptr || bytes == 0) {
    return true;
  }
  cache.emplace(&ctx->grant, BatchCache::kDefaultRefillBytes);
  return !WillAddExceed(used, bytes, cap) && cache->Reserve(bytes);
}

std::optional<size_t> ResolveKeySlot(const OocSortSink::KeySpec& key,
                                     const Schema& schema) {
  if (key.column_slot.has_value()) {
    return key.column_slot;
  }
  if (key.expression && key.expression->Type() == TypeTag::kColumnValue) {
    if (const int off =
            schema.Offset(key.expression->AsColumnValue().GetColumnName());
        off >= 0) {
      return static_cast<size_t>(off);
    }
  }
  return std::nullopt;
}

template <typename Fn>
Status RunParallelStatuses(PipelineContext* ctx, size_t count, bool with_ooc,
                           Fn&& fn) {
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(count, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(count, [&](size_t idx) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    std::optional<OocQueryScope> ooc_scope;
    if (with_ooc) {
      ooc_scope.emplace(&ctx->ooc_metrics);
    }
    statuses[idx] = fn(idx);
  }));
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

Status MergeSorterKeyOrders(std::span<const ExternalSorter* const> sorters) {
  if (sorters.size() <= 1) {
    return Status::kSuccess;
  }
  const std::span<const SortKeyOrder> first = sorters.front()->KeyOrders();
  std::vector<SortKeyOrder> merged(first.begin(), first.end());
  for (size_t si = 1; si < sorters.size(); ++si) {
    const std::span<const SortKeyOrder> next = sorters[si]->KeyOrders();
    if (next.size() != merged.size()) {
      return InvalidArg("sort key count changed between workers");
    }
    for (size_t ki = 0; ki < merged.size(); ++ki) {
      RETURN_IF_FAIL(merged[ki].Merge(next[ki]));
    }
  }
  return Status::kSuccess;
}

}  // namespace

StatusOr<Value> EvalRowExpression(const Expression& expr, const Schema& schema,
                                  const Row& row) {
  if (!expr) {
    return Value();
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    const int offset = schema.Offset(col);
    if (offset >= 0 && static_cast<size_t>(offset) < row.Count()) {
      return row[static_cast<size_t>(offset)];
    }
    if (schema.ColumnCount() <= row.Count()) {
      if (auto fallback = expr->TryEvaluate(row, schema); fallback.HasValue()) {
        return fallback;
      }
    }
    return StatusError(
        StatusCode::kNotExists,
        "column not found in EvalRowExpression: " + col.ToString());
  }
  return expr->TryEvaluate(row, schema);
}

namespace {

uint32_t ClampTileRows(size_t max_rows) noexcept {
  return static_cast<uint32_t>(
      std::min<size_t>(max_rows, TileBuilder::kMaxRows));
}

class TupleSortOutput final : public PipelineSource {
 public:
  TupleSortOutput(std::vector<ooc::TupleDataCollection> collections,
                  std::vector<BatchCache> collection_caches,
                  std::vector<const uint8_t*> row_ptrs,
                  std::vector<uint32_t> order,
                  const std::optional<SlotVec>& output_projection,
                  std::string label, BatchCache memory)
      : collections_(std::move(collections)),
        collection_caches_(std::move(collection_caches)),
        row_ptrs_(std::move(row_ptrs)),
        order_(std::move(order)),
        label_(std::move(label)),
        memory_(std::move(memory)) {
    if (output_projection.has_value()) {
      output_projection_.emplace(output_projection->begin(),
                                 output_projection->end());
    }
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    const size_t count =
        std::min({max_rows, kDefaultVectorSize, order_.size() - cursor_});
    if (count == 0 || collections_.empty()) {
      return false;
    }
    std::array<const uint8_t*, kDefaultVectorSize> ptrs{};
    for (size_t i = 0; i < count; ++i) {
      ptrs[i] = row_ptrs_[order_[cursor_ + i]];
    }
    std::optional<std::span<const size_t>> proj_span;
    if (output_projection_.has_value()) {
      proj_span = std::span<const size_t>(*output_projection_);
    }
    // Single-collection output keeps StringArena BufferPins zero-copy;
    // multi-worker collections copy strings into the caller arena so pins
    // remain self-contained without cross-collection pin tracking.
    const bool copy_strings = collections_.size() > 1;
    RETURN_IF_FAIL(collections_[0].GatherRowsToTile(
        std::span<const uint8_t* const>(ptrs.data(), count), arena, out,
        proj_span, copy_strings));
    cursor_ += count;
    return true;
  }

  [[nodiscard]] std::string Describe() const override {
    return label_ + " (tuple K15)";
  }
  void Explain(std::ostream& out, int indent) const override {
    out << Pad(indent) << label_ << "\n";
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    Explain(out, indent);
  }

 private:
  std::vector<ooc::TupleDataCollection> collections_;
  std::vector<BatchCache> collection_caches_;
  std::vector<const uint8_t*> row_ptrs_;
  std::vector<uint32_t> order_;
  std::optional<std::vector<size_t>> output_projection_;
  std::string label_;
  BatchCache memory_;
  size_t cursor_{0};
};

int CompareSortKeySlice(const KeyVec& keys,
                        const std::vector<SortKeyOrder>& orders, size_t count,
                        const Row& lhs, const Row& rhs) noexcept {
  for (size_t i = 0; i < count; ++i) {
    const size_t c = keys[i].column_index;
    const bool ln = c >= lhs.Count() || lhs[c].IsNull();
    const bool rn = c >= rhs.Count() || rhs[c].IsNull();
    if (ln || rn) {
      if (ln == rn) {
        continue;
      }
      return ln == orders[i].NullsFirst() ? -1 : 1;
    }
    int cmp = 0;
    if (keys[i].ignore_collation_tags && lhs[c].type == ValueType::kVarChar &&
        rhs[c].type == ValueType::kVarChar) {
      const int raw =
          lhs[c].value.varchar_value.compare(rhs[c].value.varchar_value);
      cmp = orders[i].Ascending() ? raw : -raw;
    } else {
      cmp = orders[i].Compare(lhs[c], rhs[c]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

class SortedOutputSource final : public PipelineSource {
 public:
  SortedOutputSource(std::vector<SorterPtr> sorters, KeyVec keys,
                     size_t payload_cols, size_t offset,
                     std::optional<size_t> limit, std::optional<SlotVec> proj,
                     std::string label, size_t tie_key_count)
      : payload_cols_(payload_cols),
        offset_(offset),
        tie_count_(std::min(tie_key_count, keys.size())),
        limit_(limit),
        proj_(std::move(proj)),
        label_(std::move(label)) {
    if (sorters.size() == 1) {
      single_ = std::move(sorters[0]);
      keys.resize(tie_count_);
    } else {
      for (auto& s : sorters) {
        if (s != nullptr) {
          streams_.push_back(StreamState{.sorter = std::move(s)});
        }
      }
    }
    keys_ = std::move(keys);
    orders_.reserve(keys_.size());
    for (const OocSortKey& k : keys_) {
      orders_.emplace_back(k.ascending, k.nulls_first, k.collation);
    }
    if (proj_.has_value()) {
      SlotVec sorted = *proj_;
      std::ranges::sort(sorted);
      proj_unique_ = std::ranges::adjacent_find(sorted) == sorted.end();
    }
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (max_rows == 0) {
      return false;
    }
    const uint32_t cap = ClampTileRows(max_rows);
    const bool allow_ties = tie_count_ > 0 && limit_.has_value() && *limit_ > 0;
    auto total_emitted = [&]() noexcept {
      return emitted_ + pending_out_.Size();
    };
    auto at_limit = [&]() noexcept {
      return limit_.has_value() && !allow_ties && total_emitted() >= *limit_;
    };
    auto flush_pending = [&]() -> StatusOr<bool> {
      ASSIGN_OR_RETURN(size_t, committed,
                       pending_out_.Flush(arena, out, max_rows));
      emitted_ += committed;
      return committed > 0;
    };
    if (!pending_out_.Empty()) {
      return flush_pending();
    }
    if (IsDone() || at_limit()) {
      Close();
      pending_out_.Release();
      return false;
    }
    RETURN_IF_FAIL(pending_out_.Reserve(cap));
    Row row;
    size_t iter = 0;
    while (pending_out_.Size() < cap && !at_limit()) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      ASSIGN_OR_RETURN(
          bool, has,
          single_ != nullptr ? single_->NextRow(&row) : NextKWayRow(&row));
      if (!has) {
        Close();
        break;
      }
      if (skipped_ < offset_) {
        ++skipped_;
        continue;
      }
      if (limit_.has_value() && total_emitted() >= *limit_) {
        if (!allow_ties || !has_tie_anchor_ ||
            CompareSortKeySlice(keys_, orders_, tie_count_, tie_anchor_, row) !=
                0) {
          Close();
          break;
        }
      } else if (allow_ties && limit_.has_value() &&
                 total_emitted() + 1 == *limit_) {
        tie_anchor_ = row;
        has_tie_anchor_ = true;
      }
      RETURN_IF_FAIL(pending_out_.Push(ProjectRow(std::move(row))));
    }
    if (pending_out_.Empty() && (IsDone() || at_limit())) {
      Close();
    }
    return flush_pending();
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct StreamState {
    SorterPtr sorter;
    Row current{};
    bool has_row{false};
    bool eof{false};
  };

  [[nodiscard]] bool IsDone() const noexcept {
    return single_ == nullptr &&
           (streams_.empty() || (heap_init_ && heap_.empty()));
  }
  void Close() noexcept {
    single_.reset();
    streams_.clear();
    heap_.clear();
  }
  [[nodiscard]] bool Worse(size_t a, size_t b) const noexcept {
    const int c = CompareSortKeySlice(keys_, orders_, orders_.size(),
                                      streams_[a].current, streams_[b].current);
    return c != 0 ? c > 0 : a > b;
  }
  void PushStream(size_t idx, Row r) {
    streams_[idx].current = std::move(r);
    streams_[idx].has_row = true;
    heap_.push_back(idx);
    std::push_heap(heap_.begin(), heap_.end(),
                   [this](size_t a, size_t b) { return Worse(a, b); });
  }

  StatusOr<bool> NextKWayRow(Row* row_out) {
    auto cmp = [this](size_t a, size_t b) { return Worse(a, b); };
    if (!heap_init_) {
      heap_.clear();
      heap_.reserve(streams_.size());
      for (size_t i = 0; i < streams_.size(); ++i) {
        StreamState& st = streams_[i];
        if (!st.has_row && !st.eof) {
          ASSIGN_OR_RETURN(bool, got, st.sorter->NextRow(&st.current));
          st.has_row = got;
          st.eof = !got;
          if (!got) {
            st.sorter.reset();
          }
        }
        if (st.has_row) {
          heap_.push_back(i);
        }
      }
      std::make_heap(heap_.begin(), heap_.end(), cmp);
      heap_init_ = true;
    }
    if (heap_.empty()) {
      return false;
    }
    std::pop_heap(heap_.begin(), heap_.end(), cmp);
    const size_t best = heap_.back();
    heap_.pop_back();
    StreamState& st = streams_[best];
    Row row = std::move(st.current);
    st.has_row = false;
    Row next;
    StatusOr<bool> has_next = st.sorter->NextRow(&next);
    if (!has_next.HasValue()) {
      PushStream(best, std::move(row));
      return has_next.GetStatus();
    }
    if (has_next.Value()) {
      PushStream(best, std::move(next));
    } else {
      st.eof = true;
      st.sorter.reset();
    }
    *row_out = std::move(row);
    return true;
  }

  Row ProjectRow(Row row) const {
    if (proj_.has_value()) {
      std::vector<Value> p;
      p.reserve(proj_->size());
      for (const slot_t s : *proj_) {
        p.push_back(s >= row.Count() ? Value()
                                     : (proj_unique_ ? std::move(row.values_[s])
                                                     : row.values_[s]));
      }
      return Row(std::move(p));
    }
    if (row.Count() > payload_cols_) {
      row.values_.resize(payload_cols_);
    }
    return row;
  }

  SorterPtr single_;
  std::vector<StreamState> streams_;
  std::vector<size_t> heap_;
  bool heap_init_{false};
  KeyVec keys_;
  std::vector<SortKeyOrder> orders_;
  size_t payload_cols_{0}, offset_{0}, skipped_{0}, emitted_{0}, tie_count_{0};
  std::optional<size_t> limit_;
  std::optional<SlotVec> proj_;
  bool proj_unique_{false}, has_tie_anchor_{false};
  StagedRowTileBuffer pending_out_;
  std::string label_;
  Row tie_anchor_;
};

bool DistinctCellEqual(const Value& lhs, const Value& rhs) {
  if (lhs.type != rhs.type) {
    return false;
  }
  if (lhs.type == ValueType::kDouble) {
    const double x = lhs.value.double_value, y = rhs.value.double_value;
    return (std::isnan(x) && std::isnan(y)) || x == y;
  }
  if (lhs.type == ValueType::kStruct || lhs.type == ValueType::kArray) {
    return relational_detail::CanonicalDistinctValue(lhs) ==
           relational_detail::CanonicalDistinctValue(rhs);
  }
  const bool lci = CollationOf(lhs) == Collation::kCaseInsensitive;
  const bool rci = CollationOf(rhs) == Collation::kCaseInsensitive;
  if (lci || rci) {
    const auto canon = relational_detail::CanonicalDistinctValue;
    return (lci ? canon(lhs) : lhs) == (rci ? canon(rhs) : rhs);
  }
  return lhs == rhs;
}

uint64_t HashCellForDistinct(const Value& v) {
  if (CollationOf(v) == Collation::kCaseInsensitive ||
      v.type == ValueType::kStruct || v.type == ValueType::kArray) {
    return std::hash<Value>()(relational_detail::CanonicalDistinctValue(v));
  }
  return std::hash<Value>()(v);
}

uint64_t HashRowKeyDirect(const Row& row, const SlotVec& key_cols,
                          size_t key_width = kMaxSize) {
  uint64_t h = kHashSeed;
  if (key_cols.empty()) {
    const size_t n = std::min(row.Count(), key_width);
    for (size_t i = 0; i < n; ++i) {
      h = HashCombine64(h, HashCellForDistinct(row[i]));
    }
    return h;
  }
  static const Value kNull;
  for (const slot_t c : key_cols) {
    const bool valid = c < row.Count() && c < key_width;
    h = HashCombine64(h, HashCellForDistinct(valid ? row[c] : kNull));
  }
  return h;
}

bool RowKeyDirectEqual(const Row& lhs, const Row& rhs, const SlotVec& key_cols,
                       size_t key_width = kMaxSize) {
  if (key_cols.empty()) {
    const size_t ln = std::min(lhs.Count(), key_width);
    const size_t rn = std::min(rhs.Count(), key_width);
    return ln == rn &&
           std::equal(lhs.values_.begin(),
                      lhs.values_.begin() + static_cast<std::ptrdiff_t>(ln),
                      rhs.values_.begin(), DistinctCellEqual);
  }
  static const Value kNull;
  return std::ranges::all_of(key_cols, [&](slot_t c) {
    const bool lv = c < lhs.Count() && c < key_width;
    const bool rv = c < rhs.Count() && c < key_width;
    return DistinctCellEqual(lv ? lhs[c] : kNull, rv ? rhs[c] : kNull);
  });
}

uint64_t HashCanonicalRow(const Row& row) {
  uint64_t h = kHashSeed;
  for (const Value& v : row.values_) {
    h = HashCombine64(h, std::hash<Value>()(v));
  }
  return h;
}

struct DistinctKeySpec {
  const Schema& schema;
  const SlotVec& cols;
  const ExprVec& exprs;
};

StatusOr<Row> ExtractDistinctKey(const Row& row, const DistinctKeySpec& spec,
                                 bool cap_to_schema, bool error_on_oob) {
  using relational_detail::CanonicalDistinctValue;
  std::vector<Value> vals;
  if (!spec.exprs.empty()) {
    vals.reserve(spec.exprs.size());
    for (const Expression& expr : spec.exprs) {
      ASSIGN_OR_RETURN(Value, ev, EvalRowExpression(expr, spec.schema, row));
      vals.push_back(CanonicalDistinctValue(ev));
    }
  } else if (spec.cols.empty()) {
    const size_t n =
        cap_to_schema ? std::min<size_t>(row.Count(), spec.schema.ColumnCount())
                      : row.Count();
    vals.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      vals.push_back(CanonicalDistinctValue(row[i]));
    }
  } else {
    vals.reserve(spec.cols.size());
    for (const slot_t c : spec.cols) {
      if (c >= row.Count() && error_on_oob) {
        return Corrupt("distinct key column slot is out of range");
      }
      vals.push_back(c < row.Count() ? CanonicalDistinctValue(row[c])
                                     : Value());
    }
  }
  return Row(std::move(vals));
}

template <typename EqFn>
std::optional<uint32_t> DistinctFlatFind(const FlatIndex& index, uint64_t hash,
                                         EqFn&& eq) {
  if (index.slots.empty()) {
    return std::nullopt;
  }
  const size_t mask = index.slots.size() - 1;
  for (size_t pos = static_cast<size_t>(hash) & mask;
       index.slots[pos] != FlatIndex::kEmpty; pos = (pos + 1) & mask) {
    const uint32_t idx = index.slots[pos];
    if (index.row_hashes[idx] == hash && eq(idx)) {
      return idx;
    }
  }
  return std::nullopt;
}

template <typename EqFn>
bool DistinctFlatContains(const FlatIndex& index, uint64_t hash, EqFn&& eq) {
  return DistinctFlatFind(index, hash, std::forward<EqFn>(eq)).has_value();
}

size_t FindEmptySlot(const std::vector<uint32_t>& slots,
                     uint64_t hash) noexcept {
  const size_t mask = slots.size() - 1;
  size_t pos = static_cast<size_t>(hash) & mask;
  while (slots[pos] != FlatIndex::kEmpty) {
    pos = (pos + 1) & mask;
  }
  return pos;
}

enum class DistinctInsertOutcome : uint8_t { kDuplicate, kInserted, kOverflow };

StatusOr<DistinctInsertOutcome> InsertNewDistinctRow(
    FlatIndex* index, std::vector<Row>* rows, Row* row,
    std::optional<Row>* ckey, uint64_t hash, size_t budget, OptCache* opt_cache,
    size_t* mem_bytes, SharedOpBudgetLease* op_lease = nullptr,
    size_t* needed_add = nullptr) {
  const size_t cur_cap = index->slots.size();
  const size_t new_cap =
      (cur_cap == 0 || (rows->size() + 1) * 10 >= cur_cap * 7)
          ? std::max<size_t>(16, cur_cap * 2)
          : cur_cap;
  const bool track_key = ckey != nullptr && ckey->has_value();
  const size_t add = EstimateRowMemoryBytes(*row) +
                     ((new_cap - cur_cap) * sizeof(uint32_t)) +
                     VecGrowthBytes(*rows) + VecGrowthBytes(index->row_hashes) +
                     (track_key ? EstimateRowMemoryBytes(**ckey) +
                                      VecGrowthBytes(index->computed_keys)
                                : 0);
  BatchCache* cache =
      (opt_cache != nullptr && opt_cache->has_value()) ? &**opt_cache : nullptr;
  if (op_lease != nullptr) {
    if (!op_lease->Reserve(add)) {
      if (needed_add != nullptr) {
        *needed_add = add;
      }
      return DistinctInsertOutcome::kOverflow;
    }
  } else if (WillAddExceed(*mem_bytes, add, budget)) {
    if (needed_add != nullptr) {
      *needed_add = add;
    }
    return DistinctInsertOutcome::kOverflow;
  }
  if (cache != nullptr && !cache->Reserve(add)) {
    if (op_lease != nullptr) {
      op_lease->Release(add);
    }
    if (needed_add != nullptr) {
      *needed_add = add;
    }
    return DistinctInsertOutcome::kOverflow;
  }
  if (rows->size() >= FlatIndex::kEmpty) {
    if (cache != nullptr) {
      cache->Release(add);
    }
    if (op_lease != nullptr) {
      op_lease->Release(add);
    }
    return StatusError(StatusCode::kTooBigData,
                       "distinct table size exceeds uint32_t limit");
  }
  const auto new_idx = static_cast<uint32_t>(rows->size());
  RETURN_IF_FAIL(RunAllocSafeWithRollback(
      [&]() {
        if (new_cap != cur_cap) {
          std::vector<uint32_t> slots(new_cap, FlatIndex::kEmpty);
          for (size_t i = 0; i < index->row_hashes.size(); ++i) {
            slots[FindEmptySlot(slots, index->row_hashes[i])] =
                static_cast<uint32_t>(i);
          }
          index->slots.swap(slots);
        }
        ReserveGeometric(*rows, 1);
        ReserveGeometric(index->row_hashes, 1);
        if (track_key) {
          ReserveGeometric(index->computed_keys, 1);
          index->computed_keys.push_back(std::move(**ckey));
        }
        rows->push_back(std::move(*row));
        index->row_hashes.push_back(hash);
        index->slots[FindEmptySlot(index->slots, hash)] = new_idx;
      },
      [&]() {
        rows->resize(std::min<size_t>(rows->size(), new_idx));
        index->row_hashes.resize(
            std::min<size_t>(index->row_hashes.size(), new_idx));
        if (track_key && index->computed_keys.size() > new_idx) {
          index->computed_keys.pop_back();
        }
        if (cache != nullptr) {
          cache->Release(add);
        }
        if (op_lease != nullptr) {
          op_lease->Release(add);
        }
      },
      "distinct in-memory allocation failed", StatusCode::kMemoryLimitExceeded,
      "distinct in-memory buffer is too large"));
  *mem_bytes += add;
  return DistinctInsertOutcome::kInserted;
}

StatusOr<DistinctInsertOutcome> TryInsertDistinctRow(
    FlatIndex* index, std::vector<Row>* rows, Row* row,
    const DistinctKeySpec& spec, size_t strip_width, size_t budget,
    OptCache* opt_cache, size_t* mem_bytes,
    SharedOpBudgetLease* op_lease = nullptr, size_t* needed_add = nullptr) {
  std::optional<Row> ckey;
  uint64_t hash = 0;
  if (!spec.exprs.empty()) {
    ASSIGN_OR_RETURN(Row, key, ExtractDistinctKey(*row, spec, false, false));
    hash = HashCanonicalRow(key);
    if (DistinctFlatContains(*index, hash, [&](uint32_t i) {
          return relational_detail::GroupKeyEqual{}(key,
                                                    index->computed_keys[i]);
        })) {
      return DistinctInsertOutcome::kDuplicate;
    }
    ckey.emplace(std::move(key));
  } else {
    hash = HashRowKeyDirect(*row, spec.cols);
    if (DistinctFlatContains(*index, hash, [&](uint32_t i) {
          return RowKeyDirectEqual(*row, (*rows)[i], spec.cols);
        })) {
      return DistinctInsertOutcome::kDuplicate;
    }
  }
  if (row->Count() > strip_width) {
    row->values_.resize(strip_width);
  }
  return InsertNewDistinctRow(index, rows, row, &ckey, hash, budget, opt_cache,
                              mem_bytes, op_lease, needed_add);
}

class DistinctOutputSource final : public PipelineSource {
 public:
  DistinctOutputSource(SpillStore* store, PartitionLeafSet leaves,
                       Schema input_schema, SlotVec key_cols,
                       ExprVec distinct_on_exprs, bool has_seq_suffix,
                       size_t budget_bytes, std::string label,
                       QueryMemoryGrant* grant = nullptr)
      : store_(store),
        leaves_(std::move(leaves)),
        input_schema_(std::move(input_schema)),
        key_cols_(std::move(key_cols)),
        distinct_on_exprs_(std::move(distinct_on_exprs)),
        has_seq_suffix_(has_seq_suffix),
        payload_width_(input_schema_.ColumnCount()),
        budget_bytes_(budget_bytes),
        label_(std::move(label)),
        grant_(grant) {
    if (grant_ != nullptr) {
      guard_.emplace(grant_);
    }
  }

  Status Open(PipelineContext* ctx) override {
    if (!open_error_.ok() || opened_) {
      return open_error_;
    }
    if (has_seq_suffix_) {
      open_error_ =
          payload_width_ > kMaxSlot
              ? InvalidArg("distinct spill sequence column index out of range")
              : OpenOrdered(ctx);
      if (!open_error_.ok()) {
        if (payload_width_ <= kMaxSlot) {
          leaves_.DropAll();
        }
        return open_error_;
      }
    }
    opened_ = true;
    return Status::kSuccess;
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(open_error_);
    if (max_rows == 0) {
      return false;
    }
    if (!pending_out_.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &input_schema_));
      return committed > 0;
    }
    const uint32_t cap = ClampTileRows(max_rows);
    if (restored_order_sorter_ != nullptr) {
      RETURN_IF_FAIL(pending_out_.Reserve(cap));
      Row row;
      size_t iter = 0;
      while (pending_out_.Size() < cap) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
        ASSIGN_OR_RETURN(bool, has, restored_order_sorter_->NextRow(&row));
        if (!has) {
          restored_order_sorter_.reset();
          break;
        }
        RETURN_IF_FAIL(CheckOrderSequence(row));
        row.values_.resize(payload_width_);
        RETURN_IF_FAIL(pending_out_.Push(std::move(row)));
      }
      if (pending_out_.Empty()) {
        guard_.reset();
        pending_out_.Release();
        return false;
      }
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &input_schema_));
      return committed > 0;
    }
    while (pending_out_.Empty()) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      if (hash_leaf_cursor_ < hash_leaf_rows_.size()) {
        const auto count = static_cast<uint32_t>(
            std::min<size_t>(cap, hash_leaf_rows_.size() - hash_leaf_cursor_));
        TileBuilder builder;
        ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
        for (uint32_t i = 0; i < count; ++i) {
          const Row& r = hash_leaf_rows_[hash_leaf_cursor_ + i];
          if (!builder.Active()) {
            builder.ResetUntyped(arena, r.Count(), count,
                                 /*keep_positions=*/false,
                                 /*exact_capacity=*/true);
          }
          RETURN_IF_FAIL(builder.AppendRow(r));
        }
        RETURN_IF_FAIL(builder.Finish(out));
        abort_builder.Release();
        for (uint32_t i = 0; i < count; ++i) {
          hash_leaf_rows_[hash_leaf_cursor_ + i] = Row();
        }
        hash_leaf_cursor_ += count;
        if (hash_leaf_cursor_ >= hash_leaf_rows_.size()) {
          FreeVec(hash_leaf_rows_);
          hash_leaf_cursor_ = 0;
          ReleaseCache(hash_leaf_cache_, /*reset=*/true);
        }
        return true;
      }
      if (skew_sorter_ != nullptr) {
        RETURN_IF_FAIL(pending_out_.Reserve(cap));
        ASSIGN_OR_RETURN(
            bool, eof,
            DrainUniqueSorted(ctx, skew_sorter_.get(), cap, false, &prev_key_,
                              &have_prev_key_, [&](Row&& row) {
                                if ((!distinct_on_exprs_.empty() ||
                                     has_seq_suffix_ || skew_appended_keys_) &&
                                    row.Count() > payload_width_) {
                                  row.values_.resize(payload_width_);
                                }
                                return pending_out_.Push(std::move(row));
                              }));
        if (eof) {
          skew_sorter_.reset();
          leaves_.DropLeaf(leaf_idx_ - 1);
        }
        continue;
      }
      if (leaf_idx_ >= leaves_.leaves.size()) {
        guard_.reset();
        pending_out_.Release();
        return false;
      }
      const PartitionLeaf& leaf = leaves_.leaves[leaf_idx_];
      if (!leaf.skew_fallback && !has_seq_suffix_ && !AlwaysSpill() &&
          (budget_bytes_ == 0 ||
           leaf.estimated_bytes <=
               std::max<size_t>(kMinWorkerBudget, budget_bytes_ / 2))) {
        ASSIGN_OR_RETURN(bool, loaded, TryLoadHashLeaf(ctx, leaf));
        if (loaded) {
          leaves_.DropLeaf(leaf_idx_++);
          continue;
        }
      }
      ASSIGN_OR_RETURN(SorterPtr, sk, BuildSkewSorter(ctx, leaf));
      ++leaf_idx_;
      skew_sorter_ = std::move(sk);
      have_prev_key_ = false;
    }
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &input_schema_));
    return committed > 0;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  template <typename OnRowFn>
  StatusOr<bool> DrainUniqueSorted(PipelineContext* ctx, ExternalSorter* sorter,
                                   size_t max_emit, bool check_seq,
                                   Row* prev_key, bool* have_prev,
                                   OnRowFn&& on_row) const {
    Row row;
    size_t iter = 0;
    size_t emitted = 0;
    while (emitted < max_emit) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      ASSIGN_OR_RETURN(bool, has, sorter->NextRow(&row));
      if (!has) {
        return true;
      }
      if (check_seq) {
        RETURN_IF_FAIL(CheckOrderSequence(row));
      }
      ASSIGN_OR_RETURN(Row, key, ExtractKey(row));
      if (!*have_prev || !relational_detail::GroupKeyEqual{}(*prev_key, key)) {
        *prev_key = std::move(key);
        *have_prev = true;
        RETURN_IF_FAIL(on_row(std::move(row)));
        ++emitted;
      }
    }
    return false;
  }

  // R8b: Reduce an ordered DISTINCT ON leaf via a grant-billed per-key Top1
  // (minimum seq) hash table instead of sorting every duplicate row. Always
  // evaluates ExtractKey(r) and CheckOrderSequence(r) on every row to preserve
  // the trailing-row error contract, and excludes the trailing seq column from
  // key hashing/equality when key_cols_ is empty. Falls back to BuildSkewSorter
  // on overflow, skew leaves, or always-spill mode.
  StatusOr<bool> TryReduceOrderedLeafHash(PipelineContext* ctx,
                                          const PartitionLeaf& leaf,
                                          size_t open_budget,
                                          ExternalSorter* order_sorter) {
    if (leaf.skew_fallback || AlwaysSpill()) {
      return false;
    }
    OptCache cache;
    if (grant_ != nullptr) {
      cache.emplace(grant_,
                    ComputeOocGrantRefillBytes(open_budget, kMinWorkerBudget));
    }
    FlatIndex seen;
    std::vector<Row> unique;
    size_t mem_used = 0;
    ScopeExit cleanup(
        [&]() { ClearDistinctMem(seen, unique, mem_used, cache); });
    bool overflowed = false;
    size_t iter = 0;
    const size_t strip_w = payload_width_ + 1;
    const bool has_exprs = !distinct_on_exprs_.empty();
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& r) -> Status {
          if (overflowed) {
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          RETURN_IF_FAIL(CheckOrderSequence(r));
          const int64_t new_seq = r[payload_width_].value.int_value;
          std::optional<Row> ckey;
          uint64_t hash = 0;
          std::optional<uint32_t> existing;
          if (has_exprs) {
            ASSIGN_OR_RETURN(Row, key, ExtractKey(r));
            hash = HashCanonicalRow(key);
            existing = DistinctFlatFind(seen, hash, [&](uint32_t i) {
              return relational_detail::GroupKeyEqual{}(key,
                                                        seen.computed_keys[i]);
            });
            if (!existing.has_value()) {
              ckey.emplace(std::move(key));
            }
          } else {
            hash = HashRowKeyDirect(r, key_cols_, payload_width_);
            existing = DistinctFlatFind(seen, hash, [&](uint32_t i) {
              return RowKeyDirectEqual(r, unique[i], key_cols_, payload_width_);
            });
          }
          if (r.Count() > strip_w) {
            r.values_.resize(strip_w);
          }
          if (existing.has_value()) {
            const uint32_t idx = *existing;
            const int64_t old_seq = unique[idx][payload_width_].value.int_value;
            if (new_seq < old_seq) {
              const size_t new_bytes = EstimateRowMemoryBytes(r);
              const size_t old_bytes = EstimateRowMemoryBytes(unique[idx]);
              if (new_bytes > old_bytes) {
                const size_t delta = new_bytes - old_bytes;
                if (WillAddExceed(mem_used, delta, open_budget) ||
                    (cache.has_value() && !cache->Reserve(delta))) {
                  overflowed = true;
                  return Status::kSuccess;
                }
                mem_used += delta;
              }
              unique[idx] = std::move(r);
              if (old_bytes > new_bytes) {
                const size_t saved = old_bytes - new_bytes;
                mem_used = mem_used >= saved ? mem_used - saved : 0;
                if (cache.has_value()) {
                  cache->Release(saved);
                }
              }
            }
            return Status::kSuccess;
          }
          ASSIGN_OR_RETURN(
              DistinctInsertOutcome, res,
              InsertNewDistinctRow(&seen, &unique, &r, &ckey, hash, open_budget,
                                   &cache, &mem_used));
          overflowed = res == DistinctInsertOutcome::kOverflow;
          return Status::kSuccess;
        }));
    if (overflowed) {
      return false;
    }
    seen.Reset();
    for (Row& winner : unique) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      RETURN_IF_FAIL(order_sorter->AddRow(std::move(winner)));
    }
    return true;
  }

  Status OpenOrdered(PipelineContext* ctx) {
    const size_t open_budget =
        std::max<size_t>(kMinWorkerBudget, budget_bytes_ / 2);
    KeyVec order_keys = {
        OocSortKey{.column_index = static_cast<slot_t>(payload_width_),
                   .ascending = true,
                   .nulls_first = true}};
    auto order_sorter = std::make_unique<ExternalSorter>(MakeOocSorterOptions(
        store_, open_budget, ctx != nullptr ? &ctx->grant : nullptr,
        std::move(order_keys), std::nullopt, true));
    for (size_t li = 0; li < leaves_.leaves.size(); ++li) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ASSIGN_OR_RETURN(
          bool, reduced_in_mem,
          TryReduceOrderedLeafHash(ctx, leaves_.leaves[li], open_budget,
                                   order_sorter.get()));
      if (!reduced_in_mem) {
        ASSIGN_OR_RETURN(SorterPtr, sk,
                         BuildSkewSorter(ctx, leaves_.leaves[li], open_budget));
        Row prev_key;
        bool have_prev = false;
        RETURN_IF_FAIL(DrainUniqueSorted(
                           ctx, sk.get(), kMaxSize, true, &prev_key, &have_prev,
                           [&](Row&& row) {
                             row.values_.resize(payload_width_ + 1);
                             return order_sorter->AddRow(std::move(row));
                           })
                           .GetStatus());
      }
      leaves_.DropLeaf(li);
    }
    RETURN_IF_FAIL(order_sorter->Finish());
    restored_order_sorter_ = std::move(order_sorter);
    return Status::kSuccess;
  }

  StatusOr<bool> TryLoadHashLeaf(PipelineContext* ctx,
                                 const PartitionLeaf& leaf) {
    OptCache cache;
    if (grant_ != nullptr) {
      cache.emplace(
          grant_, ComputeOocGrantRefillBytes(budget_bytes_, kMinWorkerBudget));
    }
    FlatIndex seen;
    std::vector<Row> unique;
    size_t mem_used = 0;
    ScopeExit cleanup(
        [&]() { ClearDistinctMem(seen, unique, mem_used, cache); });
    bool overflowed = false;
    size_t iter = 0;
    const size_t strip_w =
        !distinct_on_exprs_.empty() ? payload_width_ : kMaxSize;
    const DistinctKeySpec spec{.schema = input_schema_,
                               .cols = key_cols_,
                               .exprs = distinct_on_exprs_};
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& r) -> Status {
          if (overflowed) {
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          ASSIGN_OR_RETURN(
              DistinctInsertOutcome, res,
              TryInsertDistinctRow(&seen, &unique, &r, spec, strip_w,
                                   budget_bytes_, &cache, &mem_used));
          overflowed = res == DistinctInsertOutcome::kOverflow;
          return Status::kSuccess;
        }));
    if (overflowed) {
      return false;
    }
    if (!unique.empty()) {
      seen.Reset();
      hash_leaf_rows_ = std::move(unique);
      hash_leaf_cursor_ = 0;
      hash_leaf_cache_ = std::move(cache);
      cleanup.Release();
    }
    return true;
  }

  [[nodiscard]] Status CheckOrderSequence(const Row& row) const {
    if (row.Count() <= payload_width_ ||
        row[payload_width_].type != ValueType::kInt64 ||
        row[payload_width_].value.int_value < 0) {
      return Corrupt("distinct spill row has an invalid order sequence");
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool HasPotentialNestedKey() const noexcept {
    const auto check = [&](size_t c) noexcept {
      if (c >= input_schema_.ColumnCount()) {
        return true;
      }
      const ValueType vt = input_schema_.GetColumn(c).Type();
      return vt == ValueType::kStruct || vt == ValueType::kArray ||
             vt == ValueType::kNull;
    };
    if (key_cols_.empty()) {
      for (size_t i = 0; i < input_schema_.ColumnCount(); ++i) {
        if (check(i)) {
          return true;
        }
      }
      return false;
    }
    return std::ranges::any_of(key_cols_, check);
  }

  StatusOr<SorterPtr> BuildSkewSorter(
      PipelineContext* ctx, const PartitionLeaf& leaf,
      std::optional<size_t> budget_override = std::nullopt) {
    const size_t budget = budget_override.value_or(budget_bytes_);
    const size_t seq_extra = has_seq_suffix_ ? 1U : 0U;
    auto make_key = [](slot_t c, bool fold) {
      return OocSortKey{.column_index = c,
                        .ignore_collation_tags = true,
                        .fold_ci_values = fold};
    };
    auto finish_keys = [&](KeyVec keys) {
      if (has_seq_suffix_) {
        keys.push_back({.column_index = static_cast<slot_t>(payload_width_)});
      }
      return std::make_unique<ExternalSorter>(
          MakeOocSorterOptions(store_, budget, grant_, std::move(keys)));
    };
    auto make_range_keys = [&](size_t base, size_t count,
                               bool fold) -> StatusOr<SorterPtr> {
      if ((count > 0 && (base > kMaxSlot || count - 1 > kMaxSlot - base)) ||
          (has_seq_suffix_ && payload_width_ > kMaxSlot)) {
        return InvalidArg("distinct spill key column index out of range");
      }
      KeyVec keys;
      keys.reserve(count + seq_extra);
      for (size_t i = 0; i < count; ++i) {
        keys.push_back(make_key(static_cast<slot_t>(base + i), fold));
      }
      return finish_keys(std::move(keys));
    };

    const bool has_exprs = !distinct_on_exprs_.empty();
    const bool append_canonical =
        has_exprs || (payload_width_ > 0 && HasPotentialNestedKey());
    skew_appended_keys_ = append_canonical;
    bool need_arity = !append_canonical && key_cols_.empty();
    SorterPtr sorter;
    if (append_canonical) {
      const size_t key_count =
          has_exprs ? distinct_on_exprs_.size()
                    : (key_cols_.empty() ? payload_width_ : key_cols_.size());
      ASSIGN_OR_RETURN(
          SorterPtr, s,
          make_range_keys(payload_width_ + seq_extra, key_count, false));
      sorter = std::move(s);
    } else if (!need_arity) {
      if (has_seq_suffix_ && payload_width_ > kMaxSlot) {
        return InvalidArg("distinct spill sequence column index out of range");
      }
      KeyVec init_keys;
      init_keys.reserve(key_cols_.size() + seq_extra);
      for (const slot_t c : key_cols_) {
        init_keys.push_back(make_key(c, true));
      }
      sorter = finish_keys(std::move(init_keys));
    } else {
      sorter = std::make_unique<ExternalSorter>(
          MakeOocSorterOptions(store_, budget, grant_, {}));
    }
    size_t iter = 0;
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& r) -> Status {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          if (has_seq_suffix_) {
            RETURN_IF_FAIL(CheckOrderSequence(r));
          }
          if (append_canonical) {
            ASSIGN_OR_RETURN(Row, k, ExtractKey(r));
            r.values_.resize(payload_width_ + seq_extra);
            for (Value& kv : k.values_) {
              r.values_.push_back(std::move(kv));
            }
          } else if (need_arity) {
            need_arity = false;
            ASSIGN_OR_RETURN(
                SorterPtr, s,
                make_range_keys(0, has_seq_suffix_ ? payload_width_ : r.Count(),
                                true));
            sorter = std::move(s);
          }
          return sorter->AddRow(std::move(r));
        }));
    RETURN_IF_FAIL(sorter->Finish());
    return sorter;
  }

  [[nodiscard]] StatusOr<Row> ExtractKey(const Row& r) const {
    return ExtractDistinctKey(r,
                              {.schema = input_schema_,
                               .cols = key_cols_,
                               .exprs = distinct_on_exprs_},
                              has_seq_suffix_ || skew_appended_keys_,
                              /*error_on_oob=*/false);
  }

  SpillStore* store_{nullptr};
  PartitionLeafSet leaves_;
  Schema input_schema_;
  SlotVec key_cols_;
  ExprVec distinct_on_exprs_;
  bool has_seq_suffix_{false}, skew_appended_keys_{false},
      have_prev_key_{false}, opened_{false};
  size_t payload_width_{0}, budget_bytes_{0}, leaf_idx_{0},
      hash_leaf_cursor_{0};
  std::string label_;
  QueryMemoryGrant* grant_{nullptr};
  std::optional<ConsumerGuard> guard_;
  std::vector<Row> hash_leaf_rows_;
  OptCache hash_leaf_cache_;
  SorterPtr skew_sorter_, restored_order_sorter_;
  Row prev_key_;
  Status open_error_{Status::kSuccess};
  StagedRowTileBuffer pending_out_;
};

}  // namespace

// --- OocSortSink ---

OocSortSink::OocSortSink(std::vector<KeySpec> keys, Schema input_schema,
                         std::optional<size_t> limit, size_t offset,
                         std::string label, bool with_ties)
    : keys_(std::move(keys)),
      input_schema_(std::move(input_schema)),
      limit_(limit),
      offset_(offset),
      label_(std::move(label)),
      with_ties_(with_ties),
      payload_cols_(input_schema_.ColumnCount()) {}

size_t OocSortSink::PreferredColumnarGrantBytes() const {
  if (limit_.has_value() || offset_ != 0 || keys_.empty() ||
      keys_.size() > kMaxSortStageKeys) {
    return 0;
  }
  for (const KeySpec& k : keys_) {
    if (k.collation != Collation::kNone ||
        !ResolveKeySlot(k, input_schema_).has_value()) {
      return 0;
    }
  }
  return size_t{512} << 10;
}

void OocSortSink::SetOutputProjection(std::vector<slot_t> output_slots,
                                      Schema output_schema) {
  output_projection_ = std::move(output_slots);
  output_schema_ = std::move(output_schema);
}

void OocSortSink::AcceptDirectFinalizedTopN(
    std::shared_ptr<PipelineSource> source, size_t input_rows,
    size_t output_rows, uint64_t fused_groups) {
  direct_finalized_source_ = std::move(source);
  direct_input_rows_ = input_rows;
  direct_output_rows_ = output_rows;
  l16_direct_groups_ = fused_groups;
}

Status OocSortSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (direct_finalized_source_ != nullptr) {
    input_rows_ = direct_input_rows_;
    output_rows_ = direct_output_rows_;
    spilled_ = combined_ = finalized_ = false;
    worker_count_ = 1;
    tuple_sort_enabled_ = false;
    workers_.clear();
    batch_fence_skipped_rows_.store(0, std::memory_order_relaxed);
    return Status::kSuccess;
  }
  consumer_guard_.emplace(&ctx->grant);
  direct_slots_.assign(keys_.size(), std::nullopt);
  computed_key_indices_.clear();
  input_rows_ = output_rows_ = 0;
  direct_input_rows_ = direct_output_rows_ = 0;
  l16_direct_groups_ = 0;
  spilled_ = combined_ = finalized_ = false;
  worker_count_ = std::max<size_t>(1, worker_count);
  next_seq_.store(0, std::memory_order_relaxed);
  const bool stage_disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  sort_jit_threshold_ = stage_disabled ? SIZE_MAX : JitDefaultThresholdRows();
  sort_jit_early_threshold_ =
      stage_disabled ? SIZE_MAX : JitEarlyPromotionRows();
  sort_jit_rows_.store(0, std::memory_order_relaxed);
  batch_fence_skipped_rows_.store(0, std::memory_order_relaxed);
  const size_t init_op_budget = ctx->OperatorBudgetBytes();
  shared_tuple_bytes_ = std::make_shared<std::atomic<size_t>>(0);
  workers_.clear();
  workers_.resize(worker_count_);
  for (size_t i = 0; i < keys_.size(); ++i) {
    const std::optional<size_t> resolved =
        ResolveKeySlot(keys_[i], input_schema_);
    if (!resolved.has_value()) {
      computed_key_indices_.push_back(i);
      continue;
    }
    if (*resolved > kMaxSlot) {
      return InvalidArg("sort key column slot is out of range");
    }
    direct_slots_[i] = static_cast<slot_t>(*resolved);
  }
  tuple_sort_enabled_ = false;
  tuple_sort_aborted_.store(false, std::memory_order_relaxed);
  tuple_any_varchar_key_ = false;
  tuple_key_specs_.clear();
  tuple_jit_keys_.clear();
  tuple_sort_layout_ = SortKeyLayout{};
  if (!limit_.has_value() && offset_ == 0 && computed_key_indices_.empty() &&
      !keys_.empty() && keys_.size() <= kMaxSortStageKeys && !AlwaysSpill() &&
      ProjFits(output_projection_, input_schema_.ColumnCount()) &&
      ooc::TupleRowLayout::CanRepresent(input_schema_) &&
      tuple_layout_.Initialize(input_schema_)) {
    bool ok = true;
    tuple_key_specs_.reserve(keys_.size());
    for (size_t i = 0; i < keys_.size(); ++i) {
      if (keys_[i].collation != Collation::kNone ||
          !direct_slots_[i].has_value() ||
          *direct_slots_[i] >= tuple_layout_.ColumnCount()) {
        ok = false;
        break;
      }
      const auto col_idx = static_cast<size_t>(*direct_slots_[i]);
      const ValueType vt = tuple_layout_.TypeAt(col_idx);
      if (vt == ValueType::kVarChar) {
        if (input_schema_.GetColumn(col_idx).GetCollation() != 0 ||
            UNLIKELY(HasComplianceEnumRanks())) {
          ok = false;
          break;
        }
        tuple_any_varchar_key_ = true;
      } else if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
                 vt != ValueType::kTime && vt != ValueType::kTimestamp &&
                 vt != ValueType::kDatetime && vt != ValueType::kInterval &&
                 vt != ValueType::kDouble) {
        ok = false;
        break;
      }
      const bool nf = keys_[i].nulls_first.value_or(keys_[i].ascending);
      tuple_key_specs_.push_back(
          ooc::RadixSortKeySpec{.col_idx = col_idx,
                                .ascending = keys_[i].ascending,
                                .nulls_first = nf});
    }
    if (ok && ooc::BuildJitSortKeySpecs(tuple_layout_, tuple_key_specs_,
                                        &tuple_jit_keys_)) {
      tuple_sort_layout_ = SortKeyLayout::Build(tuple_jit_keys_);
      if (tuple_sort_layout_.Valid() && tuple_sort_layout_.key_width > 0) {
        tuple_sort_enabled_ = true;
        const size_t tuple_refill = ComputeOocGrantRefillBytes(
            PipelineContext::WorkerBudgetBytes(init_op_budget, worker_count_),
            kMinWorkerBudget);
        for (WorkerState& w : workers_) {
          w.tuples.emplace(tuple_layout_);
          w.tuple_cache.emplace(&ctx->grant, tuple_refill);
          w.tuple_bytes = 0;
        }
      }
    }
    if (!tuple_sort_enabled_) {
      tuple_key_specs_.clear();
      tuple_jit_keys_.clear();
      tuple_sort_layout_ = SortKeyLayout{};
    }
  }
  // Eagerly construct multi-worker Top-N sorters when the input width is
  // known so all workers share one provisional K-th fence without modifying
  // OocSortSink's header.
  const size_t schema_cols = input_schema_.ColumnCount();
  if (limit_.has_value() && *limit_ > 0 &&
      (worker_count_ > 1 || shared_fence_ != nullptr) && schema_cols > 0 &&
      offset_ <= kMaxSize - *limit_ &&
      ProjFits(output_projection_, schema_cols) &&
      std::ranges::all_of(direct_slots_, [&](const auto& s) {
        return !s.has_value() || *s < schema_cols;
      })) {
    constexpr size_t kSlotCount = kMaxSlot + 1;
    const size_t seq_cols = 1U;
    if (!WillAddExceedRaw(computed_key_indices_.size(), seq_cols, kSlotCount) &&
        schema_cols <= kSlotCount - (computed_key_indices_.size() + seq_cols)) {
      KeyVec sorter_keys;
      sorter_keys.reserve(keys_.size() + seq_cols);
      size_t extra_idx = 0;
      for (size_t i = 0; i < keys_.size(); ++i) {
        const slot_t slot =
            direct_slots_[i].has_value()
                ? *direct_slots_[i]
                : static_cast<slot_t>(schema_cols + extra_idx++);
        sorter_keys.push_back({.column_index = slot,
                               .ascending = keys_[i].ascending,
                               .nulls_first = keys_[i].nulls_first,
                               .collation = keys_[i].collation});
      }
      sorter_keys.push_back(
          {.column_index = static_cast<slot_t>(schema_cols + extra_idx),
           .nulls_first = false});
      const size_t fence_k = *limit_ + offset_;
      const std::optional<size_t> effective_limit =
          with_ties_ ? std::nullopt : std::optional<size_t>(fence_k);
      const bool reuse_fence =
          shared_fence_ != nullptr && computed_key_indices_.empty() &&
          shared_fence_->FenceK() == fence_k &&
          shared_fence_->WithTies() == with_ties_ &&
          shared_fence_->KeyCount() ==
              (with_ties_ ? keys_.size() : sorter_keys.size());
      auto shared_fence =
          reuse_fence ? shared_fence_
                      : std::make_shared<SharedTopKFence>(
                            sorter_keys, keys_.size(), fence_k, with_ties_);
      for (WorkerState& w : workers_) {
        w.payload_cols = schema_cols;
        w.sorter_keys = sorter_keys;
        ExternalSorter::Options opts =
            MakeOocSorterOptions(&ctx->spill_store, init_op_budget, &ctx->grant,
                                 sorter_keys, effective_limit);
        const size_t worker_floor =
            PipelineContext::WorkerBudgetBytes(init_op_budget, worker_count_);
        const size_t grant_refill =
            ComputeOocGrantRefillBytes(worker_floor, kMinWorkerBudget);
        opts.shared_op_bytes = shared_tuple_bytes_;
        opts.grant_refill_bytes = grant_refill;
        opts.merge_budget_bytes = worker_floor;
        opts.min_worker_budget_bytes = worker_floor;
        opts.wave_stage_count = ctx->WaveStageCount();
        opts.wave_start_used = ctx->WaveStartUsedBytes();
        opts.follow_grant_budget =
            !ctx->grant.Unlimited() &&
            ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
            !ctx->HasWaveMemoryOverride();
        opts.shared_op_refill_bytes =
            (init_op_budget > 0 && worker_count_ > 1)
                ? std::min(
                      grant_refill,
                      std::max<size_t>(1, init_op_budget / worker_count_ / 4))
                : grant_refill;
        w.sorter = std::make_unique<ExternalSorter>(std::move(opts));
        w.sorter->SetSharedTopKFence(shared_fence);
      }
    }
  }
  return Status::kSuccess;
}

Status OocSortSink::EnsureWorkerSorter(PipelineContext* ctx, size_t worker_id,
                                       size_t payload_cols) {
  if (worker_id >= workers_.size()) {
    return InvalidArg("sort worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  if (w.sorter != nullptr) {
    return payload_cols == w.payload_cols
               ? Status::kSuccess
               : InvalidArg("sort input column count changed between batches");
  }
  w.payload_cols = payload_cols;
  if (!ProjFits(output_projection_, payload_cols)) {
    return InvalidArg("sort output projection slot is out of range");
  }
  constexpr size_t kSlotCount = kMaxSlot + 1;
  const size_t seq_cols = limit_.has_value() ? 1U : 0U;
  if (WillAddExceedRaw(computed_key_indices_.size(), seq_cols, kSlotCount) ||
      (computed_key_indices_.size() + seq_cols > 0 &&
       payload_cols > kSlotCount - (computed_key_indices_.size() + seq_cols))) {
    return InvalidArg("sort key column slot is out of range");
  }
  KeyVec sorter_keys;
  sorter_keys.reserve(keys_.size() + seq_cols);
  size_t extra_idx = 0;
  for (size_t i = 0; i < keys_.size(); ++i) {
    const std::optional<slot_t> direct = direct_slots_[i];
    if (direct.has_value() && *direct >= payload_cols) {
      return InvalidArg("sort key column slot is out of range");
    }
    const slot_t slot = direct.has_value()
                            ? *direct
                            : static_cast<slot_t>(payload_cols + extra_idx++);
    sorter_keys.push_back({.column_index = slot,
                           .ascending = keys_[i].ascending,
                           .nulls_first = keys_[i].nulls_first,
                           .collation = keys_[i].collation});
  }
  if (limit_.has_value()) {
    sorter_keys.push_back(
        {.column_index = static_cast<slot_t>(payload_cols + extra_idx),
         .nulls_first = false});
  }
  std::optional<size_t> effective_limit;
  if (limit_.has_value() && (!with_ties_ || *limit_ == 0)) {
    effective_limit =
        offset_ > kMaxSize - *limit_ ? kMaxSize : (*limit_ + offset_);
  }
  w.sorter_keys = sorter_keys;
  const size_t cur_op_budget = ctx->OperatorBudgetBytes();
  ExternalSorter::Options opts =
      MakeOocSorterOptions(&ctx->spill_store, cur_op_budget, &ctx->grant,
                           std::move(sorter_keys), effective_limit);
  const size_t worker_floor =
      PipelineContext::WorkerBudgetBytes(cur_op_budget, worker_count_);
  const size_t grant_refill =
      ComputeOocGrantRefillBytes(worker_floor, kMinWorkerBudget);
  opts.shared_op_bytes = shared_tuple_bytes_;
  opts.grant_refill_bytes = grant_refill;
  opts.merge_budget_bytes = worker_floor;
  opts.min_worker_budget_bytes = worker_floor;
  opts.wave_stage_count = ctx->WaveStageCount();
  opts.wave_start_used = ctx->WaveStartUsedBytes();
  opts.follow_grant_budget =
      !ctx->grant.Unlimited() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
      !ctx->HasWaveMemoryOverride();
  opts.shared_op_refill_bytes =
      (cur_op_budget > 0 && worker_count_ > 1)
          ? std::min(grant_refill,
                     std::max<size_t>(1, cur_op_budget / worker_count_ / 4))
          : grant_refill;
  w.sorter = std::make_unique<ExternalSorter>(std::move(opts));
  return Status::kSuccess;
}

Status OocSortSink::DrainWorkerTuplesToSorter(PipelineContext* ctx,
                                              size_t worker_id) {
  if (worker_id >= workers_.size()) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (!w.tuples.has_value()) {
    ReleaseCache(w.tuple_cache, /*reset=*/true);
    w.tuple_bytes = 0;
    return Status::kSuccess;
  }
  const size_t ncols = tuple_layout_.ColumnCount();
  auto release_tuples = [&]() noexcept {
    w.tuples.reset();
    ReleaseCache(w.tuple_cache, /*reset=*/true);
    if (shared_tuple_bytes_ != nullptr) {
      ReleaseSharedOp(*shared_tuple_bytes_, w.tuple_bytes);
    }
    w.tuple_bytes = 0;
  };
  if (w.tuples->RowCount() == 0) {
    release_tuples();
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(EnsureWorkerSorter(ctx, worker_id, ncols));
  if (w.tuples->BlockCount() == 1) {
    TileArena block_arena = MakePipelineWireArena();
    TileView tile;
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    RETURN_IF_FAIL(w.tuples->ScatterBlockToTile(0, block_arena, &tile,
                                                /*copy_strings=*/true));
    // Free tuple buffer and shared-op reservation before AddTile reserves.
    release_tuples();
    const Status add_st = w.sorter->AddTile(tile);
    tile.Reset();
    block_arena.ReleaseAll();
    return add_st;
  }
  // Multi-block tuple drain: stage blocks to a temporary SpillStore segment so
  // w.tuples and its shared_tuple_bytes_ charge are released completely before
  // w.sorter->AddTile() reserves run memory (SORT-D1).
  SpillSegmentWriter writer(&ctx->spill_store, SpillStore::kBlockSize);
  TileArena block_arena = MakePipelineWireArena();
  TileView tile;
  std::string codec_buf;
  for (size_t b = 0; b < w.tuples->BlockCount(); ++b) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    tile.Reset();
    block_arena.Reset();
    RETURN_IF_FAIL(w.tuples->ScatterBlockToTile(b, block_arena, &tile));
    RETURN_IF_FAIL(WriteTile(&writer, tile, &codec_buf));
  }
  tile.Reset();
  block_arena.ReleaseAll();
  ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish(false));
  const ScopeExit drop_seg([&]() noexcept {
    if (seg_id != kInvalidSpillSegmentId) {
      ctx->spill_store.DropSegment(seg_id);
    }
  });
  release_tuples();
  SpillSegmentReader reader(&ctx->spill_store, seg_id, SpillStore::kBlockSize);
  RETURN_IF_FAIL(reader.Open());
  while (true) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    tile.Reset();
    block_arena.Reset();
    ASSIGN_OR_RETURN(bool, got,
                     ReadTile(&reader, block_arena, &tile, &codec_buf));
    if (!got) {
      break;
    }
    RETURN_IF_FAIL(w.sorter->AddTile(tile));
  }
  tile.Reset();
  block_arena.ReleaseAll();
  return Status::kSuccess;
}

Status OocSortSink::DrainAllTuplesToSorters(PipelineContext* ctx) {
  tuple_sort_aborted_.store(true, std::memory_order_release);
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    RETURN_IF_FAIL(DrainWorkerTuplesToSorter(ctx, wi));
  }
  return Status::kSuccess;
}

Status OocSortSink::OnSpillRequested(PipelineContext* ctx) {
  if (tuple_sort_enabled_) {
    tuple_sort_aborted_.store(true, std::memory_order_release);
  }
  for (size_t i = 0; i < workers_.size(); ++i) {
    RETURN_IF_FAIL(OnSpillRequested(ctx, i));
  }
  return Status::kSuccess;
}

Status OocSortSink::OnSpillRequested(PipelineContext* ctx, size_t worker_id) {
  if (worker_id < workers_.size() && workers_[worker_id].tuples.has_value()) {
    tuple_sort_aborted_.store(true, std::memory_order_release);
    RETURN_IF_FAIL(DrainWorkerTuplesToSorter(ctx, worker_id));
  }
  if (worker_id < workers_.size() && workers_[worker_id].sorter != nullptr) {
    return workers_[worker_id].sorter->ForceSpillCurrentRun();
  }
  return Status::kSuccess;
}

Status OocSortSink::Combine(PipelineContext* ctx) {
  if (direct_finalized_source_ != nullptr) {
    combined_ = true;
    return Status::kSuccess;
  }
  if (combined_) {
    return Status::kSuccess;
  }
  if (tuple_sort_enabled_ &&
      !tuple_sort_aborted_.load(std::memory_order_acquire) && !AlwaysSpill() &&
      !ctx->grant.SpillRequested()) {
    combined_ = true;
    return Status::kSuccess;
  }
  if (tuple_sort_enabled_) {
    RETURN_IF_FAIL(DrainAllTuplesToSorters(ctx));
  }
  combined_ = true;
  std::vector<size_t> active;
  std::vector<const ExternalSorter*> active_sorters;
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi].sorter != nullptr) {
      active.push_back(wi);
      active_sorters.push_back(workers_[wi].sorter.get());
    }
  }
  RETURN_IF_FAIL(MergeSorterKeyOrders(active_sorters));
  if (active.size() <= 1) {
    return active.empty() ? Status::kSuccess
                          : workers_[active[0]].sorter->Finish();
  }
  return RunParallelStatuses(
      ctx, active.size(), /*with_ooc=*/true,
      [&](size_t idx) { return workers_[active[idx]].sorter->Finish(); });
}

Status OocSortSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                const TileView& input) {
  if (direct_finalized_source_ != nullptr || input.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (tuple_sort_enabled_) {
    if (worker_id >= workers_.size()) {
      return InvalidArg("sort worker_id out of range");
    }
    WorkerState& w = workers_[worker_id];
    if (!tuple_sort_aborted_.load(std::memory_order_acquire) &&
        w.tuples.has_value() && !AlwaysSpill() &&
        !ctx->grant.SpillRequested()) {
      const size_t est_bytes = input.Size() * tuple_layout_.RowWidth();
      auto try_reserve_shared_or_grow = [&](size_t bytes) noexcept -> bool {
        if (shared_tuple_bytes_ == nullptr) {
          return false;
        }
        size_t cur_op = ctx->OperatorBudgetBytes();
        if (TryReserveSharedOp(*shared_tuple_bytes_, bytes, cur_op)) {
          return true;
        }
        const size_t used =
            shared_tuple_bytes_->load(std::memory_order_relaxed);
        const size_t need_op = used > std::numeric_limits<size_t>::max() - bytes
                                   ? std::numeric_limits<size_t>::max()
                                   : used + bytes;
        if (!ctx->TryGrowOperatorBudget(need_op, bytes)) {
          return false;
        }
        cur_op = ctx->OperatorBudgetBytes();
        return TryReserveSharedOp(*shared_tuple_bytes_, bytes, cur_op);
      };
      auto try_reserve_cache_or_grow = [&](size_t bytes) -> bool {
        if (!w.tuple_cache.has_value()) {
          return false;
        }
        if (w.tuple_cache->Reserve(bytes)) {
          return true;
        }
        if (!ctx->TryGrowOperatorBudget(0, bytes)) {
          return false;
        }
        return w.tuple_cache->Reserve(bytes);
      };
      if (try_reserve_shared_or_grow(est_bytes)) {
        if (try_reserve_cache_or_grow(est_bytes)) {
          const size_t before_bytes = w.tuples->MemoryBytes();
          if (w.tuples->AppendTile(input)) {
            const size_t actual_delta =
                w.tuples->MemoryBytes() >= before_bytes
                    ? (w.tuples->MemoryBytes() - before_bytes)
                    : 0;
            bool reserve_ok = true;
            if (actual_delta > est_bytes) {
              const size_t extra = actual_delta - est_bytes;
              if (!try_reserve_shared_or_grow(extra)) {
                reserve_ok = false;
              } else if (!try_reserve_cache_or_grow(extra)) {
                ReleaseSharedOp(*shared_tuple_bytes_, extra);
                reserve_ok = false;
              }
            } else if (est_bytes > actual_delta) {
              const size_t refund = est_bytes - actual_delta;
              ReleaseSharedOp(*shared_tuple_bytes_, refund);
              w.tuple_cache->Release(refund);
            }
            w.input_rows += input.Size();
            if (reserve_ok) {
              w.tuple_bytes += actual_delta;
              ctx->ooc_metrics.RecordOperatorPeakBytes(w.tuple_bytes);
              return Status::kSuccess;
            }
            // Match the reserved est_bytes so DrainWorkerTuplesToSorter
            // releases the exact amount added to shared_tuple_bytes_.
            w.tuple_bytes += est_bytes;
            tuple_sort_aborted_.store(true, std::memory_order_release);
            return DrainWorkerTuplesToSorter(ctx, worker_id);
          }
          w.tuple_cache->Release(est_bytes);
        }
        ReleaseSharedOp(*shared_tuple_bytes_, est_bytes);
      }
      tuple_sort_aborted_.store(true, std::memory_order_release);
    }
    if (w.tuples.has_value()) {
      RETURN_IF_FAIL(DrainWorkerTuplesToSorter(ctx, worker_id));
    }
  }
  RETURN_IF_FAIL(EnsureWorkerSorter(ctx, worker_id, input.ColumnCount()));
  WorkerState& w = workers_[worker_id];
  w.input_rows += input.Size();
  if (computed_key_indices_.empty() && !limit_.has_value()) {
    return w.sorter->AddTile(input);
  }
  const bool can_fast_skip_topk =
      limit_.has_value() && computed_key_indices_.empty();
  const size_t sql_key_count = keys_.size();
  if (limit_.has_value()) {
    w.sorter->RefreshSharedTopKFence();
  }
  int64_t seq = limit_.has_value()
                    ? next_seq_.fetch_add(static_cast<int64_t>(input.Size()),
                                          std::memory_order_relaxed)
                    : 0;
  const TileView* fence_input = &input;
  std::optional<TileArena> fence_arena;
  std::optional<TileView> flat_fence_tile;
  const bool has_active_fence = can_fast_skip_topk && input.Size() > 0 &&
                                w.sorter->HasActiveTopKFence(sql_key_count);
  if (has_active_fence && direct_slots_.size() >= sql_key_count) {
    // K15 batch fence filtering operates on kFlat/kConst key columns;
    // materialize encoded SQL key columns (e.g. zero-copy TLCS kForBp / C12
    // kDict/kRle) in physical order into a scratch grant-billed arena while
    // preserving input's selection vector and BufferPins (fall back per-row on
    // OOM).
    bool need_flatten = false;
    bool all_flattenable = true;
    for (size_t i = 0; i < sql_key_count; ++i) {
      if (!direct_slots_[i].has_value() ||
          *direct_slots_[i] >= input.ColumnCount()) {
        all_flattenable = false;
        break;
      }
      const TileColumnView& col = input.Col(*direct_slots_[i]);
      if (col.encoding == TileEncoding::kRowRef || col.is_heterogeneous ||
          col.collation != Collation::kNone || col.has_mixed_collation ||
          col.is_json) {
        all_flattenable = false;
        break;
      }
      if (col.encoding != TileEncoding::kFlat &&
          col.encoding != TileEncoding::kConst) {
        need_flatten = true;
      }
    }
    if (need_flatten && all_flattenable) {
      fence_arena.emplace(ctx ? &ctx->grant : nullptr,
                          TileArenaBilling::kGrantOrGlobal);
      TileView candidate = input;
      bool flattened_ok = true;
      for (size_t i = 0; i < sql_key_count; ++i) {
        const size_t col_idx = *direct_slots_[i];
        const TileColumnView& col = candidate.Col(col_idx);
        if (col.encoding == TileEncoding::kFlat ||
            col.encoding == TileEncoding::kConst) {
          continue;
        }
        auto flat_or =
            TileView::FlattenColumn(col, nullptr, col.phys_rows, *fence_arena,
                                    /*copy_strings=*/false);
        if (!flat_or.HasValue()) {
          flattened_ok = false;
          break;
        }
        candidate.SetColumn(col_idx, flat_or.MoveValue());
      }
      if (flattened_ok) {
        flat_fence_tile.emplace(std::move(candidate));
        fence_input = &*flat_fence_tile;
      }
    }
  }
  const JitInt64Kernels* sort_jit = nullptr;
  std::span<const JitSortKeySpec> sort_jit_keys_span;
  if (has_active_fence && sort_jit_threshold_ != SIZE_MAX) {
    std::array<JitSortKeySpec, kMaxSortStageKeys> specs_buf{};
    if (w.sorter->ExtractTopKFenceSortSpecs(*fence_input, sql_key_count,
                                            &specs_buf)) {
      const std::span<const JitSortKeySpec> tile_specs(specs_buf.data(),
                                                       sql_key_count);
      const bool has_null_kind =
          std::ranges::any_of(tile_specs, [](const JitSortKeySpec& s) {
            return s.kind == JitSortKeyKind::kNull;
          });
      if (!has_null_kind) {
        std::call_once(sort_jit_spec_once_, [&] {
          std::copy(tile_specs.begin(), tile_specs.end(),
                    sort_jit_keys_.begin());
          sort_jit_key_count_.store(sql_key_count, std::memory_order_release);
        });
        const size_t bound_count =
            sort_jit_key_count_.load(std::memory_order_acquire);
        const std::span<const JitSortKeySpec> bound_keys(sort_jit_keys_.data(),
                                                         bound_count);
        if (bound_count == sql_key_count &&
            std::equal(tile_specs.begin(), tile_specs.end(),
                       bound_keys.begin())) {
          // Synchronous CompileSortStage costs ~13-35 ms (vs <0.2 ms for Tier
          // C0 on ~1.6K rows), so require at least 8K fenced rows before
          // compiling while still reusing cached kernels via LookupSortStage.
          constexpr size_t kTopNFenceSortJitMinRows = 8192;
          const size_t fence_threshold =
              std::max(sort_jit_threshold_, kTopNFenceSortJitMinRows);
          const size_t fence_early_threshold =
              sort_jit_early_threshold_ == SIZE_MAX
                  ? SIZE_MAX
                  : std::max(sort_jit_early_threshold_,
                             kTopNFenceSortJitMinRows);
          sort_jit = R4bGate::Resolve(
              sort_jit_rows_, sort_jit_slot_, input.Size(), fence_threshold,
              [&] { return JitInt64Kernels::LookupSortStage(bound_keys); },
              [&] { return JitInt64Kernels::CompileSortStage(bound_keys); },
              ctx->JitSink(), fence_early_threshold);
          sort_jit_keys_span = bound_keys;
        }
      }
    }
  }
  bool used_batch_fence = false;
  if (can_fast_skip_topk && input.Size() > 0) {
    ASSIGN_OR_RETURN(
        bool, got_batch_fence,
        w.sorter->FilterTopKTile(*fence_input, sql_key_count, &w.surviving_rows,
                                 sort_jit, sort_jit_keys_span));
    used_batch_fence = got_batch_fence;
  }
  if (used_batch_fence) {
    const size_t skipped = input.Size() - w.surviving_rows.size();
    w.sorter->RecordSkippedRows(skipped);
    batch_fence_skipped_rows_.fetch_add(skipped, std::memory_order_relaxed);
    const int64_t base_seq = seq;
    for (const uint32_t r : w.surviving_rows) {
      Row row = input.RowAt(r);
      row.values_.reserve(row.Count() + 1U);
      row.values_.emplace_back(base_seq + static_cast<int64_t>(r));
      RETURN_IF_FAIL(w.sorter->AddRow(std::move(row)));
    }
  } else {
    for (uint32_t r = 0; r < input.Size(); ++r) {
      if (can_fast_skip_topk &&
          w.sorter->ShouldSkipTopKTileRow(input, r, sql_key_count)) {
        ++seq;
        w.sorter->RecordSkippedRow();
        continue;
      }
      Row row = input.RowAt(r);
      row.values_.reserve(row.Count() + computed_key_indices_.size() +
                          (limit_.has_value() ? 1U : 0U));
      for (const size_t kidx : computed_key_indices_) {
        ASSIGN_OR_RETURN(
            Value, kv,
            EvalRowExpression(keys_[kidx].expression, input_schema_, row));
        row.values_.push_back(std::move(kv));
      }
      if (limit_.has_value()) {
        row.values_.emplace_back(seq++);
      }
      RETURN_IF_FAIL(w.sorter->AddRow(std::move(row)));
    }
  }
  if (limit_.has_value()) {
    w.sorter->PublishSharedTopKFence();
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSortSink::TryFinalizeTupleSort(
    PipelineContext* ctx, bool* handled) {
  *handled = false;
  if (!tuple_sort_enabled_ ||
      tuple_sort_aborted_.load(std::memory_order_acquire) || AlwaysSpill() ||
      ctx->grant.SpillRequested()) {
    return std::shared_ptr<PipelineSource>{};
  }
  size_t n = 0;
  size_t total_tuple_bytes = 0;
  for (const WorkerState& w : workers_) {
    if (w.sorter != nullptr) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (w.tuples.has_value()) {
      n += w.tuples->RowCount();
      total_tuple_bytes += w.tuple_bytes;
    }
  }
  if (n == 0) {
    for (WorkerState& w : workers_) {
      w.tuples.reset();
      ReleaseCache(w.tuple_cache, /*reset=*/true);
      w.tuple_bytes = 0;
    }
    workers_.clear();
    input_rows_ = 0;
    output_rows_ = 0;
    finalized_ = true;
    spilled_ = false;
    consumer_guard_.reset();
    *handled = true;
    return std::shared_ptr<PipelineSource>(std::make_shared<TupleSortOutput>(
        std::vector<ooc::TupleDataCollection>{}, std::vector<BatchCache>{},
        std::vector<const uint8_t*>{}, std::vector<uint32_t>{},
        output_projection_, label_ + "Output", BatchCache(&ctx->grant, 0)));
  }

  const size_t full_key_width = tuple_sort_layout_.key_width;
  const size_t per_row =
      sizeof(const uint8_t*) + full_key_width + 2 * sizeof(uint32_t);
  const size_t op_budget = ctx->OperatorBudgetBytes();
  if (n > std::numeric_limits<uint32_t>::max() || n > kMaxSize / per_row) {
    return std::shared_ptr<PipelineSource>{};
  }
  const size_t scratch_bytes = n * per_row;
  BatchCache scratch(&ctx->grant, 0);
  if (WillAddExceedRaw(total_tuple_bytes, scratch_bytes, op_budget) ||
      !scratch.Reserve(scratch_bytes)) {
    return std::shared_ptr<PipelineSource>{};
  }

  std::vector<const uint8_t*> row_ptrs;
  std::vector<uint8_t> norm_keys;
  std::vector<uint8_t> diff_mask;
  std::vector<uint32_t> order;
  const Status alloc_st = RunAllocSafe(
      [&]() -> Status {
        row_ptrs.reserve(n);
        for (const WorkerState& w : workers_) {
          if (!w.tuples.has_value() || w.tuples->RowCount() == 0) {
            continue;
          }
          std::vector<const uint8_t*> local_ptrs;
          w.tuples->BuildRowIndex(&local_ptrs);
          row_ptrs.insert(row_ptrs.end(), local_ptrs.begin(), local_ptrs.end());
        }
        norm_keys.resize(n * full_key_width);
        diff_mask.assign(full_key_width, 0);
        return Status::kSuccess;
      },
      "tuple sort scratch allocation failed", StatusCode::kMemoryLimitExceeded);
  if (!alloc_st.ok()) {
    return alloc_st.GetCode() == StatusCode::kMemoryLimitExceeded
               ? StatusOr<std::shared_ptr<PipelineSource>>(
                     std::shared_ptr<PipelineSource>{})
               : StatusOr<std::shared_ptr<PipelineSource>>(alloc_st);
  }

  const std::span<const JitSortKeySpec> jit_keys(tuple_jit_keys_);
  static_assert(kMaxSortStageKeys <= 32, "overflow_mask uses uint32_t bitmask");
  // One-shot finalize: synchronous CompileSortStage costs 13-35 ms (measured
  // break-even > 1M rows vs Tier C0), so reuse cached kernels via Lookup and
  // compile only for very large sorts.
  constexpr size_t kOneShotSortJitMinRows = 1ULL << 20;
  const bool allow_compile =
      sort_jit_threshold_ != SIZE_MAX && n >= kOneShotSortJitMinRows;
  const JitInt64Kernels* sort_jit = R4bGate::ResolveWithDecision(
      allow_compile, sort_jit_slot_, n, sort_jit_threshold_,
      [&] { return JitInt64Kernels::LookupSortStage(jit_keys); },
      [&] { return JitInt64Kernels::CompileSortStage(jit_keys); },
      ctx->JitSink());
  if (sort_jit != nullptr && sort_jit->SortLayout() != tuple_sort_layout_) {
    sort_jit = nullptr;
  }
  std::array<size_t, kMaxSortStageKeys> varchar_key_indices{};
  size_t num_varchar_keys = 0;
  uint32_t all_varchar_mask = 0;
  for (size_t k = 0; k < jit_keys.size(); ++k) {
    if (jit_keys[k].kind == JitSortKeyKind::kVarChar) {
      varchar_key_indices[num_varchar_keys++] = k;
      all_varchar_mask |= (uint32_t{1} << k);
    }
  }
  auto compute_overflow_mask = [&](const uint8_t* const* ptrs,
                                   size_t count) noexcept -> uint32_t {
    uint32_t remaining = all_varchar_mask;
    uint32_t overflow = 0;
    for (size_t r = 0; r < count && remaining != 0U; ++r) {
      const uint8_t* rp = ptrs[r];
      for (size_t vi = 0; vi < num_varchar_keys; ++vi) {
        const size_t k = varchar_key_indices[vi];
        const uint32_t bit = uint32_t{1} << k;
        if ((remaining & bit) == 0U) {
          continue;
        }
        const JitSortKeySpec& spec = jit_keys[k];
        if (spec.nullable &&
            ooc::TupleRowLayout::IsNullBit(rp, spec.null_bit_index)) {
          continue;
        }
        StringSlice sl;
        std::memcpy(&sl, rp + spec.row_byte_offset, sizeof(StringSlice));
        const std::string_view sv = sl.View();
        if (sv.size() > spec.str_prefix_len ||
            sv.find('\0') != std::string_view::npos) {
          overflow |= bit;
          remaining &= ~bit;
        }
      }
    }
    return overflow;
  };

  constexpr size_t kMinDopBudget = size_t{64} << 10;
  const size_t budget_dop =
      op_budget >= kMinDopBudget ? (op_budget / kMinDopBudget) : size_t{1};
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  size_t enc_workers =
      n >= kDefaultVectorSize * 2U
          ? std::min(budget_dop, ParallelWorkerCount(n / kDefaultVectorSize))
          : size_t{1};
  uint8_t needs_tiebreak = 0;
  uint32_t overflow_mask = 0;
  bool enc_ok = false;
  if (enc_workers > 1) {
    std::vector<uint8_t> worker_diffs;
    BatchCache diff_cache(&ctx->grant, 0);
    const size_t diff_bytes = enc_workers * full_key_width;
    const bool diff_budget_ok =
        !WillAddExceedRaw(total_tuple_bytes + scratch_bytes, diff_bytes,
                          op_budget) &&
        diff_cache.Reserve(diff_bytes);
    if (!diff_budget_ok) {
      enc_workers = 1;
    } else {
      std::vector<uint8_t> worker_ok;
      std::vector<uint8_t> worker_tb;
      std::vector<uint32_t> worker_ovf;
      std::vector<Status> worker_st;
      const Status diff_alloc_st = RunAllocSafe(
          [&]() {
            worker_diffs.assign(diff_bytes, 0);
            worker_ok.assign(enc_workers, 0);
            worker_tb.assign(enc_workers, 0);
            worker_ovf.assign(enc_workers, 0);
            worker_st.assign(enc_workers, Status::kSuccess);
          },
          "tuple sort parallel encode scratch allocation failed",
          StatusCode::kMemoryLimitExceeded);
      if (!diff_alloc_st.ok()) {
        enc_workers = 1;
      } else {
        auto slice_bound = [&](size_t t) noexcept {
          return (n / enc_workers) * t + std::min(t, n % enc_workers);
        };
        RETURN_IF_FAIL(RunParallelTasks(enc_workers, [&](size_t t) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              deadline_ns);
          OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
          const size_t lo = slice_bound(t);
          const size_t hi = slice_bound(t + 1);
          if (lo >= hi) {
            worker_ok[t] = 1;
            return;
          }
          if (Status st = CheckOocCancel(ctx); !st.ok()) {
            worker_st[t] = std::move(st);
            return;
          }
          uint8_t local_tb = 0;
          const SortRowArgs sargs{
              .row_ptrs = row_ptrs.data() + lo,
              .count = hi - lo,
              .out_keys = norm_keys.data() + lo * full_key_width,
              .out_diff_mask = worker_diffs.data() + t * full_key_width,
              .out_needs_tiebreak = &local_tb,
          };
          const bool ok = sort_jit != nullptr
                              ? sort_jit->EncodeSortKeysRows(sargs)
                              : EncodeSortKeysRowsTierC0(jit_keys, sargs);
          worker_ok[t] = ok ? 1 : 0;
          worker_tb[t] = local_tb;
          if (ok && tuple_any_varchar_key_ && local_tb != 0) {
            worker_ovf[t] =
                compute_overflow_mask(row_ptrs.data() + lo, hi - lo);
          }
        }));
        enc_ok = true;
        const uint8_t* first_key = norm_keys.data();
        for (size_t t = 0; t < enc_workers; ++t) {
          RETURN_IF_FAIL(worker_st[t]);
          if (worker_ok[t] == 0) {
            enc_ok = false;
          }
          const size_t lo = slice_bound(t);
          if (lo >= slice_bound(t + 1)) {
            continue;
          }
          needs_tiebreak |= worker_tb[t];
          overflow_mask |= worker_ovf[t];
          const uint8_t* ld = worker_diffs.data() + t * full_key_width;
          const uint8_t* sk = norm_keys.data() + lo * full_key_width;
          for (size_t b = 0; b < full_key_width; ++b) {
            diff_mask[b] |=
                static_cast<uint8_t>(ld[b] | (first_key[b] ^ sk[b]));
          }
        }
      }
    }
  }
  if (enc_workers <= 1) {
    const SortRowArgs args{
        .row_ptrs = row_ptrs.data(),
        .count = n,
        .out_keys = norm_keys.data(),
        .out_diff_mask = diff_mask.data(),
        .out_needs_tiebreak = &needs_tiebreak,
    };
    enc_ok = sort_jit != nullptr ? sort_jit->EncodeSortKeysRows(args)
                                 : EncodeSortKeysRowsTierC0(jit_keys, args);
    if (enc_ok && tuple_any_varchar_key_ && needs_tiebreak != 0) {
      overflow_mask = compute_overflow_mask(row_ptrs.data(), n);
    }
  }
  if (!enc_ok) {
    return std::shared_ptr<PipelineSource>{};
  }
  const Status radix_st = RunAllocSafe(
      [&]() {
        ooc::RadixSortRowIndices(norm_keys.data(), n, full_key_width, &order,
                                 diff_mask.data());
      },
      "tuple sort radix scratch allocation failed",
      StatusCode::kMemoryLimitExceeded);
  if (!radix_st.ok()) {
    return radix_st.GetCode() == StatusCode::kMemoryLimitExceeded
               ? StatusOr<std::shared_ptr<PipelineSource>>(
                     std::shared_ptr<PipelineSource>{})
               : StatusOr<std::shared_ptr<PipelineSource>>(radix_st);
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (tuple_any_varchar_key_ && needs_tiebreak != 0 && n > 1) {
    size_t first_tb_idx = jit_keys.size();
    for (size_t vi = 0; vi < num_varchar_keys; ++vi) {
      const size_t k = varchar_key_indices[vi];
      if ((overflow_mask & (uint32_t{1} << k)) != 0U) {
        first_tb_idx = k;
        break;
      }
    }
    if (first_tb_idx < jit_keys.size()) {
      const size_t tie_prefix_width =
          first_tb_idx + 1 == jit_keys.size()
              ? full_key_width
              : tuple_sort_layout_.offsets[first_tb_idx + 1];
      const std::span<const JitSortKeySpec> tail_keys =
          jit_keys.subspan(first_tb_idx);
      auto cmp_rows = [&](uint32_t ia, uint32_t ib) noexcept -> bool {
        const uint8_t* ra = row_ptrs[ia];
        const uint8_t* rb = row_ptrs[ib];
        const int32_t c = sort_jit != nullptr
                              ? sort_jit->CompareSortRows(ra, rb)
                              : CompareSortRowsTierC0(tail_keys, ra, rb);
        return c < 0;
      };
      struct TieRun {
        uint32_t lo;
        uint32_t hi;
      };
      auto process_run = [&](const TieRun& run) {
        bool needs_exact_sort = false;
        for (size_t r = run.lo; r < run.hi && !needs_exact_sort; ++r) {
          const uint8_t* rp = row_ptrs[order[r]];
          for (size_t vi = 0; vi < num_varchar_keys; ++vi) {
            const size_t k = varchar_key_indices[vi];
            if (k < first_tb_idx ||
                (overflow_mask & (uint32_t{1} << k)) == 0U) {
              continue;
            }
            const JitSortKeySpec& spec = jit_keys[k];
            if (spec.nullable &&
                ooc::TupleRowLayout::IsNullBit(rp, spec.null_bit_index)) {
              continue;
            }
            StringSlice sl;
            std::memcpy(&sl, rp + spec.row_byte_offset, sizeof(StringSlice));
            const std::string_view sv = sl.View();
            if (sv.size() > spec.str_prefix_len ||
                sv.find('\0') != std::string_view::npos) {
              needs_exact_sort = true;
              break;
            }
          }
        }
        if (needs_exact_sort) {
          const size_t rlen = static_cast<size_t>(run.hi - run.lo);
          if (rlen <= 32) {
            uint32_t* arr = order.data() + run.lo;
            for (size_t i = 1; i < rlen; ++i) {
              const uint32_t val = arr[i];
              size_t j = i;
              while (j > 0 && cmp_rows(val, arr[j - 1])) {
                arr[j] = arr[j - 1];
                --j;
              }
              arr[j] = val;
            }
          } else {
            std::stable_sort(
                order.begin() + static_cast<std::ptrdiff_t>(run.lo),
                order.begin() + static_cast<std::ptrdiff_t>(run.hi), cmp_rows);
          }
        }
      };

      // Bound buffered tiebreak runs to a grant-reserved fixed batch (32 KiB)
      // so wide low-cardinality tie sets never allocate O(n) extra memory.
      constexpr size_t kTieRunBatchCap = 4096;
      constexpr size_t kTieRunBatchBytes = kTieRunBatchCap * sizeof(TieRun);
      BatchCache runs_cache(&ctx->grant, 0);
      std::vector<TieRun> runs;
      bool can_batch = budget_dop > 1 &&
                       !WillAddExceedRaw(total_tuple_bytes + scratch_bytes,
                                         kTieRunBatchBytes, op_budget) &&
                       runs_cache.Reserve(kTieRunBatchBytes);
      if (can_batch) {
        const Status runs_alloc_st =
            RunAllocSafe([&]() { runs.reserve(kTieRunBatchCap); },
                         "tuple sort tiebreak batch allocation failed",
                         StatusCode::kMemoryLimitExceeded);
        if (!runs_alloc_st.ok()) {
          can_batch = false;
          runs_cache.ReleaseAll();
        }
      }
      size_t batch_tied_rows = 0;
      auto flush_runs = [&]() -> Status {
        if (runs.empty()) {
          return Status::kSuccess;
        }
        size_t tb_workers =
            (runs.size() > 1 && batch_tied_rows >= 1024 && budget_dop > 1)
                ? std::min({budget_dop, runs.size(),
                            ParallelWorkerCount(
                                std::max<size_t>(1, batch_tied_rows / 1024))})
                : size_t{1};
        std::vector<Status> worker_st;
        if (tb_workers > 1) {
          const Status st_alloc = RunAllocSafe(
              [&]() { worker_st.assign(tb_workers, Status::kSuccess); },
              "tuple sort tiebreak worker status allocation failed",
              StatusCode::kMemoryLimitExceeded);
          if (!st_alloc.ok()) {
            tb_workers = 1;
          }
        }
        if (tb_workers > 1) {
          std::sort(runs.begin(), runs.end(),
                    [](const TieRun& a, const TieRun& b) {
                      return (a.hi - a.lo) > (b.hi - b.lo);
                    });
          std::atomic<size_t> next_run{0};
          RETURN_IF_FAIL(RunParallelTasks(tb_workers, [&](size_t t) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                deadline_ns);
            OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
            for (;;) {
              const size_t ri =
                  next_run.fetch_add(1, std::memory_order_relaxed);
              if (ri >= runs.size()) {
                break;
              }
              if ((ri & 63U) == 0 || (runs[ri].hi - runs[ri].lo) >= 64) {
                if (Status st = CheckOocCancel(ctx); !st.ok()) {
                  worker_st[t] = std::move(st);
                  return;
                }
              }
              process_run(runs[ri]);
            }
          }));
          for (const Status& st : worker_st) {
            RETURN_IF_FAIL(st);
          }
        } else {
          for (size_t ri = 0; ri < runs.size(); ++ri) {
            if ((ri & 63U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
            }
            process_run(runs[ri]);
          }
        }
        runs.clear();
        batch_tied_rows = 0;
        return Status::kSuccess;
      };
      size_t run_lo = 0;
      while (run_lo + 1 < n) {
        if ((run_lo & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const uint8_t* lo_key =
            norm_keys.data() +
            static_cast<size_t>(order[run_lo]) * full_key_width;
        size_t run_hi = run_lo + 1;
        while (run_hi < n && std::memcmp(lo_key,
                                         norm_keys.data() + static_cast<size_t>(
                                                                order[run_hi]) *
                                                                full_key_width,
                                         tie_prefix_width) == 0) {
          ++run_hi;
        }
        if (run_hi - run_lo > 1) {
          const TieRun run{static_cast<uint32_t>(run_lo),
                           static_cast<uint32_t>(run_hi)};
          if (can_batch) {
            runs.push_back(run);
            batch_tied_rows += (run_hi - run_lo);
            if (runs.size() == kTieRunBatchCap) {
              RETURN_IF_FAIL(flush_runs());
            }
          } else {
            process_run(run);
          }
        }
        run_lo = run_hi;
      }
      RETURN_IF_FAIL(flush_runs());
      FreeVec(runs);
    }
  }

  FreeVec(norm_keys);
  FreeVec(diff_mask);
  const size_t keep_bytes = n * (sizeof(const uint8_t*) + sizeof(uint32_t));
  if (scratch_bytes > keep_bytes) {
    scratch.Release(scratch_bytes - keep_bytes);
  }
  std::vector<ooc::TupleDataCollection> cols;
  std::vector<BatchCache> col_caches;
  for (WorkerState& w : workers_) {
    if (w.tuples.has_value() && w.tuples->RowCount() > 0) {
      cols.push_back(std::move(*w.tuples));
      if (w.tuple_cache.has_value()) {
        col_caches.push_back(std::move(*w.tuple_cache));
      }
    } else {
      ReleaseCache(w.tuple_cache, /*reset=*/true);
    }
    w.tuples.reset();
    w.tuple_cache.reset();
    w.tuple_bytes = 0;
  }
  workers_.clear();
  input_rows_ = n;
  output_rows_ = n;
  finalized_ = true;
  spilled_ = false;
  consumer_guard_.reset();
  *handled = true;
  return std::shared_ptr<PipelineSource>(std::make_shared<TupleSortOutput>(
      std::move(cols), std::move(col_caches), std::move(row_ptrs),
      std::move(order), output_projection_, label_ + "Output",
      std::move(scratch)));
}

StatusOr<std::shared_ptr<PipelineSource>> OocSortSink::Finalize(
    PipelineContext* ctx) {
  if (direct_finalized_source_ != nullptr) {
    input_rows_ = direct_input_rows_;
    output_rows_ = direct_output_rows_;
    spilled_ = false;
    finalized_ = true;
    consumer_guard_.reset();
    return std::move(direct_finalized_source_);
  }
  if (tuple_sort_enabled_) {
    bool handled = false;
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, tuple_src,
                     TryFinalizeTupleSort(ctx, &handled));
    if (handled) {
      return tuple_src;
    }
    RETURN_IF_FAIL(DrainAllTuplesToSorters(ctx));
  }
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  std::vector<SorterPtr> active_sorters;
  std::vector<const ExternalSorter*> sorter_ptrs;
  KeyVec merge_keys;
  bool have_payload_cols = false;
  input_rows_ = 0;
  spilled_ = false;
  for (WorkerState& w : workers_) {
    input_rows_ += w.input_rows;
    if (w.sorter == nullptr) {
      continue;
    }
    if (!have_payload_cols) {
      payload_cols_ = w.payload_cols;
      merge_keys = w.sorter_keys;
      have_payload_cols = true;
    } else if (w.payload_cols != payload_cols_) {
      return InvalidArg("sort input column count changed between workers");
    }
    sorter_ptrs.push_back(w.sorter.get());
  }
  RETURN_IF_FAIL(MergeSorterKeyOrders(sorter_ptrs));
  for (WorkerState& w : workers_) {
    if (w.sorter == nullptr) {
      continue;
    }
    RETURN_IF_FAIL(w.sorter->Finish());
    spilled_ = spilled_ || w.sorter->Spilled();
    active_sorters.push_back(std::move(w.sorter));
  }
  workers_.clear();
  finalized_ = true;
  const size_t after_offset =
      input_rows_ > offset_ ? (input_rows_ - offset_) : 0;
  const size_t tie_key_count =
      (with_ties_ && limit_.has_value() && *limit_ > 0) ? keys_.size() : 0;
  output_rows_ =
      limit_.has_value()
          ? (with_ties_ ? after_offset : std::min(after_offset, *limit_))
          : after_offset;
  consumer_guard_.reset();
  return std::make_shared<SortedOutputSource>(
      std::move(active_sorters), std::move(merge_keys), payload_cols_, offset_,
      limit_, output_projection_, label_ + "Output", tie_key_count);
}

std::string OocSortSink::Describe() const {
  return limit_.has_value() ? (label_ + "(limit=" + std::to_string(*limit_) +
                               (with_ties_ ? ", with ties" : "") + ")")
                            : label_;
}

void OocSortSink::Explain(std::ostream& out, int indent) const {
  if (limit_.has_value()) {
    out << Pad(indent) << "TopN (limit=" << *limit_ << ", offset=" << offset_
        << (with_ties_ ? ", with ties" : "") << ")\n";
  } else {
    const bool parallel = !finalized_ || worker_count_ > 1;
    out << Pad(indent) << (parallel ? "ParallelSort (" : "Sort (") << label_
        << ")\n";
  }
}

void OocSortSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (finalized_ && limit_.has_value()) {
    out << Pad(indent) << "TopN heap_capacity=" << *limit_
        << " input_rows=" << input_rows_ << " output_rows=" << output_rows_
        << " fence_skipped="
        << batch_fence_skipped_rows_.load(std::memory_order_relaxed);
    if (l16_direct_groups_ > 0) {
      out << " [l16_direct_groups=" << l16_direct_groups_ << "]";
    }
    out << "\n";
  }
}

// --- OocDistinctSink ---

namespace {

template <typename ExtractFn>
std::unique_ptr<RecursivePartitioner> MakeDistinctPartitioner(
    PipelineContext* ctx, size_t budget_bytes, Status* key_status,
    ExtractFn&& extract_fn) {
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes;
  opts.grant = &ctx->grant;
  return std::make_unique<RecursivePartitioner>(
      opts,
      [key_status,
       fn = std::forward<ExtractFn>(extract_fn)](const Row& r) -> uint64_t {
        StatusOr<Row> k = fn(r);
        if (!k.HasValue()) {
          if (key_status->ok()) {
            *key_status = k.GetStatus();
          }
          return 0;
        }
        return HashCanonicalRow(k.Value());
      });
}

std::unique_ptr<RecursivePartitioner> MakeDistinctTilePartitioner(
    PipelineContext* ctx, size_t budget_bytes, Status* key_status,
    const SlotVec& key_cols) {
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes;
  opts.grant = &ctx->grant;
  opts.force_spill = true;
  return std::make_unique<RecursivePartitioner>(
      opts, [key_status, key_cols](const TileView& tile, uint64_t* out_hashes) {
        using relational_detail::CanonicalDistinctValue;
        const uint32_t n = tile.Size();
        const size_t ncols = tile.ColumnCount();
        for (const slot_t c : key_cols) {
          if (c >= ncols) {
            if (key_status->ok()) {
              *key_status = InvalidArg("distinct key column out of range");
            }
            std::fill_n(out_hashes, n, uint64_t{0});
            return;
          }
        }
        for (uint32_t r = 0; r < n; ++r) {
          uint64_t h = kHashSeed;
          if (key_cols.empty()) {
            for (size_t c = 0; c < ncols; ++c) {
              const Value cv = CanonicalDistinctValue(tile.ValueAt(c, r));
              h = HashCombine64(h, std::hash<Value>()(cv));
            }
          } else {
            for (const slot_t c : key_cols) {
              const Value cv = CanonicalDistinctValue(tile.ValueAt(c, r));
              h = HashCombine64(h, std::hash<Value>()(cv));
            }
          }
          out_hashes[r] = h;
        }
      });
}

Status SpillRowsAsTilesToPartitioner(PipelineContext* ctx, const Schema& schema,
                                     RecursivePartitioner* part,
                                     const std::vector<Row>& rows,
                                     const Status& key_status) {
  if (rows.empty()) return Status::kSuccess;
  TileArena pack_arena = MakePipelineWireArena();
  TileView tile;
  for (size_t off = 0; off < rows.size(); off += kDefaultVectorSize) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    pack_arena.Reset();
    tile.Reset();
    const size_t take = std::min<size_t>(kDefaultVectorSize, rows.size() - off);
    RETURN_IF_FAIL(
        PackRowSpanToTile(schema, std::span<const Row>(rows.data() + off, take),
                          pack_arena, &tile));
    RETURN_IF_FAIL(part->AddTile(tile));
    RETURN_IF_FAIL(key_status);
  }
  tile.Reset();
  pack_arena.ReleaseAll();
  return Status::kSuccess;
}

Status SpillRowsToPartitioner(PipelineContext* ctx, RecursivePartitioner* part,
                              std::vector<Row>& rows, const Status& key_status,
                              size_t& iter) {
  for (Row& r : rows) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    RETURN_IF_FAIL(part->AddRow(std::move(r)));
    RETURN_IF_FAIL(key_status);
  }
  return Status::kSuccess;
}

bool BuildDistinctGroupAggKeys(const Schema& input_schema,
                               const SlotVec& key_cols,
                               const ExprVec& distinct_on_exprs,
                               bool preserve_input_order, ExprVec* out_keys) {
  if (preserve_input_order || !distinct_on_exprs.empty()) {
    return false;
  }
  const size_t ncols = input_schema.ColumnCount();
  if (ncols == 0 || ncols > 16) {
    return false;
  }
  if (!key_cols.empty()) {
    std::vector<uint8_t> covered(ncols, 0);
    for (const slot_t slot : key_cols) {
      if (slot >= ncols) return false;
      covered[slot] = 1;
    }
    if (!std::ranges::all_of(covered, [](uint8_t v) { return v != 0; })) {
      return false;
    }
  }
  out_keys->clear();
  out_keys->reserve(ncols);
  for (size_t c = 0; c < ncols; ++c) {
    const Column& col = input_schema.GetColumn(c);
    if (col.Name().name.empty() || col.GetCollation() != 0 || col.IsVector()) {
      return false;
    }
    const ValueType vt = col.Type();
    if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
        vt != ValueType::kTime && vt != ValueType::kDouble &&
        vt != ValueType::kVarChar && vt != ValueType::kBytes &&
        vt != ValueType::kTimestamp && vt != ValueType::kDatetime &&
        vt != ValueType::kInterval && vt != ValueType::kNumeric &&
        vt != ValueType::kNull) {
      return false;
    }
    if (input_schema.Offset(col.Name()) != static_cast<int>(c)) {
      return false;
    }
    out_keys->push_back(ColumnValueExp(col.Name()));
  }
  return true;
}

}  // namespace

OocDistinctSink::OocDistinctSink(Schema input_schema, SlotVec key_cols,
                                 std::string label, ExprVec distinct_on_exprs,
                                 bool preserve_input_order)
    : input_schema_(std::move(input_schema)),
      key_cols_(std::move(key_cols)),
      label_(std::move(label)),
      distinct_on_exprs_(std::move(distinct_on_exprs)),
      preserve_input_order_(preserve_input_order) {
  ExprVec group_keys;
  if (BuildDistinctGroupAggKeys(input_schema_, key_cols_, distinct_on_exprs_,
                                preserve_input_order_, &group_keys)) {
    group_agg_ = std::make_unique<OocGroupAggSink>(
        input_schema_, std::move(group_keys),
        std::vector<const AggregateExpression*>{}, input_schema_, label_);
  }
}

size_t OocDistinctSink::PreferredGrantBytes(size_t workers) const {
  if (group_agg_ != nullptr) {
    return group_agg_->PreferredGrantBytes(workers);
  }
  return PipelineSink::PreferredGrantBytes(workers);
}

void OocDistinctSink::SetDirectTopNConsumer(
    std::shared_ptr<OocSortSink> consumer,
    std::vector<HighTopKHint::Key> hint_keys, size_t keep_count,
    std::shared_ptr<DeferredPipelineSource> output_binding) {
  if (group_agg_ == nullptr) return;
  if (!hint_keys.empty() && !group_agg_->GetTopKHint().has_value()) {
    group_agg_->SetTopKHint(
        {.keys = std::move(hint_keys), .keep_count = keep_count});
  }
  group_agg_->SetDirectTopNConsumer(std::move(consumer),
                                    std::move(output_binding));
}

std::optional<PartitionChainParticipant>
OocDistinctSink::DescribePartitionChainParticipant(
    const OocHashJoinContext* /*absorbed_join_ctx*/) const {
  if (preserve_input_order_ || !distinct_on_exprs_.empty() ||
      input_schema_.ColumnCount() == 0) {
    return std::nullopt;
  }
  PartitionChainParticipant part;
  part.input_schema = input_schema_;
  const size_t ncols = input_schema_.ColumnCount();
  const size_t nkeys = key_cols_.empty() ? ncols : key_cols_.size();
  part.in_keys.reserve(nkeys);
  part.out_keys.reserve(nkeys);
  for (size_t i = 0; i < nkeys; ++i) {
    const slot_t slot =
        key_cols_.empty() ? static_cast<slot_t>(i) : key_cols_[i];
    if (slot >= ncols) return std::nullopt;
    const Column& col = input_schema_.GetColumn(slot);
    if (col.Type() == ValueType::kNull || col.IsVector()) {
      return std::nullopt;
    }
    const PartitionKeyColumn pk{
        .slot = slot,
        .type = col.Type(),
        .is_unsigned = col.IsUnsigned(),
        .collation = static_cast<Collation>(col.GetCollation()),
    };
    part.in_keys.push_back(pk);
    part.out_keys.push_back(pk);
  }
  part.estimated_working_set_bytes = size_t{256} << 10;
  Schema in_schema = input_schema_;
  SlotVec keys = key_cols_;
  std::string label = label_;
  part.factory =
      [in_schema = std::move(in_schema), keys = std::move(keys),
       label = std::move(label)](
          PipelineContext* /*ctx*/, size_t /*partition_id*/,
          bool /*skew_fallback*/) -> StatusOr<std::shared_ptr<PipelineSink>> {
    return std::shared_ptr<PipelineSink>(
        std::make_shared<OocDistinctSink>(in_schema, keys, label));
  };
  return part;
}

OocDistinctSink::~OocDistinctSink() {
  group_agg_.reset();
  for (WorkerState& w : workers_) {
    w.partitioner.reset();
    SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                              budget_bytes_, w.op_refill_bytes};
    ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen, w.mem_bytes,
                   w.grant_cache, &lease);
    if (w.grant_cache.has_value()) {
      w.grant_cache->FlushUnusedCache();
    }
    ClearDistinctMem(w.index, w.unique_rows, w.mem_bytes, w.grant_cache, false,
                     &lease);
  }
  workers_.clear();
}

StatusOr<Row> OocDistinctSink::ExtractKey(const Row& row) const {
  return ExtractDistinctKey(
      row,
      {.schema = input_schema_, .cols = key_cols_, .exprs = distinct_on_exprs_},
      preserve_input_order_, /*error_on_oob=*/true);
}

Status OocDistinctSink::SpillRow(RecursivePartitioner& partitioner, Row row,
                                 uint64_t seq) {
  if (preserve_input_order_) {
    if (seq > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      return StatusError(StatusCode::kTooBigData,
                         "distinct spill order sequence exceeds INT64");
    }
    row.values_.resize(input_schema_.ColumnCount());
    row.values_.emplace_back(static_cast<int64_t>(seq));
  }
  return partitioner.AddRow(std::move(row));
}

bool OocDistinctSink::TileMatchesDelegatedSchema(
    const TileView& input) const noexcept {
  const size_t ncols = input_schema_.ColumnCount();
  if (input.ColumnCount() != ncols) {
    return false;
  }
  for (size_t c = 0; c < ncols; ++c) {
    const TileColumnView& col = input.Col(c);
    if (col.has_mixed_collation || col.collation != Collation::kNone ||
        col.is_json) {
      return false;
    }
    if (col.IsAllNull()) {
      continue;
    }
    const Column& oc = input_schema_.GetColumn(c);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
        col.logical_type != oc.Type() || col.IsUnsigned() != oc.IsUnsigned() ||
        col.is_bool != oc.IsBool()) {
      return false;
    }
  }
  return true;
}

void OocDistinctSink::InitNativeWorkers(PipelineContext* ctx) {
  size_t init_budget = 0;
  if (ctx != nullptr) {
    consumer_guard_.emplace(&ctx->grant);
    init_budget = ctx->OperatorBudgetBytes();
  } else {
    consumer_guard_.reset();
  }
  budget_bytes_.store(init_budget, std::memory_order_release);
  shared_mem_bytes_.store(0, std::memory_order_relaxed);
  const size_t worker_floor =
      PipelineContext::WorkerBudgetBytes(init_budget, worker_count_);
  const size_t refill =
      ComputeOocGrantRefillBytes(worker_floor, kMinWorkerBudget);
  const size_t op_refill =
      (init_budget > 0 && worker_count_ > 1)
          ? std::min(refill,
                     std::max<size_t>(1, init_budget / worker_count_ / 4))
          : refill;
  workers_.clear();
  workers_.resize(worker_count_);
  for (WorkerState& w : workers_) {
    w.budget_bytes = worker_floor;
    w.refill_bytes = refill;
    w.op_refill_bytes = op_refill;
    w.op_credit_bytes = 0;
  }
  native_initialized_.store(true, std::memory_order_release);
}

void OocDistinctSink::EnsureNativeInitialized(PipelineContext* ctx) {
  if (native_initialized_.load(std::memory_order_acquire)) {
    return;
  }
  std::lock_guard<std::mutex> lock(native_init_mu_);
  if (native_initialized_.load(std::memory_order_relaxed)) {
    return;
  }
  InitNativeWorkers(ctx);
}

Status OocDistinctSink::DrainDemotedGroupAgg(PipelineContext* ctx) {
  std::unique_ptr<OocGroupAggSink> old_ga = std::move(group_agg_);
  group_agg_finalized_ = false;
  EnsureNativeInitialized(ctx);
  if (old_ga == nullptr ||
      !group_agg_has_rows_.load(std::memory_order_acquire)) {
    group_agg_has_rows_.store(false, std::memory_order_release);
    return Status::kSuccess;
  }
  // Clear L16 Top-N pushdown before draining so partial pre-demotion groups
  // are neither truncated nor forwarded directly to a downstream sort sink.
  old_ga->ClearTopKHint();
  old_ga->SetDirectTopNConsumer(nullptr, nullptr);
  RETURN_IF_FAIL(old_ga->Combine(ctx));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, old_ga->Finalize(ctx));
  TileArena drain_arena = MakePipelineWireArena();
  TileView tile;
  ScopeExit cleanup([&]() noexcept {
    tile.Reset();
    drain_arena.ReleaseAll();
    src.reset();
    old_ga.reset();
  });
  if (src != nullptr) {
    RETURN_IF_FAIL(src->Open(ctx));
    for (;;) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      tile.Reset();
      drain_arena.Reset();
      ASSIGN_OR_RETURN(
          bool, has,
          src->NextTile(ctx, drain_arena, &tile, kDefaultVectorSize));
      if (!has) {
        break;
      }
      RETURN_IF_FAIL(ConsumeTile(ctx, 0, tile));
    }
  }
  group_agg_has_rows_.store(false, std::memory_order_release);
  return Status::kSuccess;
}

void OocDistinctSink::SetEarlyStopLimit(size_t limit) {
  if (distinct_on_exprs_.empty() && !preserve_input_order_) {
    early_stop_limit_ = limit;
    group_agg_.reset();
  }
}

Status OocDistinctSink::Init(PipelineContext* ctx, size_t worker_count) {
  worker_count_ = std::max<size_t>(1, worker_count);
  combined_ = false;
  group_agg_demoted_.store(false, std::memory_order_relaxed);
  group_agg_has_rows_.store(false, std::memory_order_relaxed);
  native_initialized_.store(false, std::memory_order_relaxed);
  early_stop_reached_.store(false, std::memory_order_relaxed);
  workers_.clear();
  consumer_guard_.reset();
  if (group_agg_ != nullptr) {
    group_agg_finalized_ = false;
    return group_agg_->Init(ctx, worker_count_);
  }
  InitNativeWorkers(ctx);
  return Status::kSuccess;
}

void OocDistinctSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                              WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  if (ctx != nullptr) {
    w->grant_cache.emplace(&ctx->grant, w->refill_bytes);
  }
}

Status OocDistinctSink::OnSpillRequested(PipelineContext* ctx) {
  if (group_agg_ != nullptr) {
    RETURN_IF_FAIL(group_agg_->OnSpillRequested(ctx));
  }
  if (!native_initialized_.load(std::memory_order_acquire)) {
    return Status::kSuccess;
  }
  for (size_t i = 0; i < workers_.size(); ++i) {
    RETURN_IF_FAIL(OnSpillRequested(ctx, i));
  }
  return Status::kSuccess;
}

Status OocDistinctSink::OnSpillRequested(PipelineContext* ctx,
                                         size_t worker_id) {
  if (group_agg_ != nullptr) {
    RETURN_IF_FAIL(group_agg_->OnSpillRequested(ctx, worker_id));
  }
  if (!native_initialized_.load(std::memory_order_acquire) ||
      worker_id >= workers_.size() || !workers_[worker_id].initialized) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (!w.spilled && !w.unique_rows.empty()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.partitioner != nullptr) {
    RETURN_IF_FAIL(w.partitioner->FlushStagedTiles());
  }
  if (w.grant_cache.has_value()) {
    w.grant_cache->FlushUnusedCache();
  }
  SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                            budget_bytes_, w.op_refill_bytes};
  lease.ReleaseCredit();
  return Status::kSuccess;
}

Status OocDistinctSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  if (ctx != nullptr) {
    const size_t next = ctx->OperatorBudgetBytes();
    size_t cur = budget_bytes_.load(std::memory_order_relaxed);
    while (next > cur && !budget_bytes_.compare_exchange_weak(
                             cur, next, std::memory_order_release,
                             std::memory_order_relaxed)) {
    }
  }
  if (group_agg_ != nullptr) {
    if (!group_agg_demoted_.load(std::memory_order_acquire)) {
      return group_agg_->Combine(ctx);
    }
    RETURN_IF_FAIL(DrainDemotedGroupAgg(ctx));
  }
  const size_t cur_budget = budget_bytes_.load(std::memory_order_acquire);
  for (WorkerState& w : workers_) {
    ObserveOocPeakMemory(w.mem_bytes, &w.last_reported_peak_bytes);
    SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                              cur_budget, w.op_refill_bytes};
    ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen, w.mem_bytes,
                   w.grant_cache, &lease);
    if (w.grant_cache.has_value()) {
      w.grant_cache->FlushUnusedCache();
    }
  }
  std::vector<size_t> spilled;
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi].spilled && workers_[wi].partitioner != nullptr) {
      spilled.push_back(wi);
    }
  }
  // Staged tiles of every spilled worker share ctx->grant; write them all out
  // before any split needs that headroom.
  for (const size_t wi : spilled) {
    RETURN_IF_FAIL(workers_[wi].partitioner->FlushStagedTiles());
  }
  if (spilled.size() <= 1) {
    return Status::kSuccess;
  }
  auto finalize_worker = [&](size_t idx) -> Status {
    WorkerState& w = workers_[spilled[idx]];
    PartitionLeafSet leaves;
    const Status st = w.partitioner->Finalize(&leaves);
    if (st.ok()) {
      w.partitioner.reset();
      w.combined_leaves.emplace(std::move(leaves));
    }
    return st;
  };
  // Each recursive split may claim up to its partitioner's budget, so
  // finalize concurrently only when the free grant comfortably covers all of
  // them at once; otherwise run the splits one at a time.
  bool concurrent = ctx != nullptr && ctx->grant.Unlimited();
  if (ctx != nullptr && !concurrent) {
    const size_t op_budget = ctx->grant.OperatorBudgetBytes();
    size_t need = 0;
    for (const size_t wi : spilled) {
      size_t b = workers_[wi].budget_bytes;
      if (b == 0 || (op_budget > 0 && op_budget < b)) {
        b = op_budget;
      }
      need = SaturatingAddSize(need, b);
    }
    const size_t granted = ctx->grant.GrantedBytes();
    const size_t used = ctx->grant.UsedBytes();
    const size_t headroom = granted > used ? granted - used : 0;
    concurrent = need > 0 && SaturatingAddSize(need, need / 4) <= headroom;
  }
  if (!concurrent) {
    for (size_t idx = 0; idx < spilled.size(); ++idx) {
      RETURN_IF_FAIL(finalize_worker(idx));
    }
    return Status::kSuccess;
  }
  return RunParallelStatuses(ctx, spilled.size(), /*with_ooc=*/true,
                             finalize_worker);
}

Status OocDistinctSink::TransitionWorkerToSpill(PipelineContext* ctx,
                                                WorkerState* w) {
  if (w->spilled) {
    return Status::kSuccess;
  }
  const bool can_tile_spill =
      !preserve_input_order_ && distinct_on_exprs_.empty() &&
      (w->budget_bytes == 0 || w->budget_bytes >= 4096) &&
      input_schema_.ColumnCount() > 0 &&
      std::ranges::all_of(w->unique_rows, [&](const Row& r) {
        return r.Count() == input_schema_.ColumnCount();
      });
  std::unique_ptr<RecursivePartitioner> candidate;
  if (can_tile_spill) {
    candidate = MakeDistinctTilePartitioner(
        ctx, w->budget_bytes, &w->partition_key_status, key_cols_);
    RETURN_IF_FAIL(
        SpillRowsAsTilesToPartitioner(ctx, input_schema_, candidate.get(),
                                      w->unique_rows, w->partition_key_status));
  } else {
    candidate =
        MakeDistinctPartitioner(ctx, w->budget_bytes, &w->partition_key_status,
                                [this](const Row& r) { return ExtractKey(r); });
    size_t iter = 0;
    for (size_t i = 0; i < w->unique_rows.size(); ++i) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      RETURN_IF_FAIL(SpillRow(*candidate, w->unique_rows[i], i));
    }
  }
  RETURN_IF_FAIL(w->partition_key_status);
  w->partitioner = std::move(candidate);
  w->next_seq = std::max<uint64_t>(w->next_seq, w->unique_rows.size());
  SharedOpBudgetLease lease{&shared_mem_bytes_, &w->op_credit_bytes,
                            budget_bytes_.load(std::memory_order_acquire),
                            w->op_refill_bytes};
  ReleaseIntSeen(w->int_seen, w->int_seen_bytes, w->int_null_seen, w->mem_bytes,
                 w->grant_cache, &lease);
  ClearDistinctMem(w->index, w->unique_rows, w->mem_bytes, w->grant_cache,
                   false, &lease);
  w->int_seen_disabled = true;
  w->spilled = true;
  return Status::kSuccess;
}

Status OocDistinctSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                    const TileView& input) {
  if (input.Empty() || early_stop_reached_.load(std::memory_order_acquire)) {
    return Status::kSuccess;
  }
  if (group_agg_ != nullptr) {
    if (!group_agg_demoted_.load(std::memory_order_acquire) &&
        TileMatchesDelegatedSchema(input)) {
      group_agg_has_rows_.store(true, std::memory_order_relaxed);
      return group_agg_->ConsumeTile(ctx, worker_id, input);
    }
    group_agg_demoted_.store(true, std::memory_order_release);
    EnsureNativeInitialized(ctx);
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (worker_id >= workers_.size()) {
    return InvalidArg("distinct worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  EnsureWorkerInitialized(ctx, &w);
  if (!w.spilled && AlwaysSpill()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.spilled && w.partitioner != nullptr && w.partitioner->IsTileMode()) {
    RETURN_IF_FAIL(w.partition_key_status);
    RETURN_IF_FAIL(w.partitioner->AddTile(input));
    return w.partition_key_status;
  }
  const DistinctKeySpec spec{
      .schema = input_schema_, .cols = key_cols_, .exprs = distinct_on_exprs_};
  auto publish_budget_max = [&](size_t next) noexcept {
    size_t cur = budget_bytes_.load(std::memory_order_relaxed);
    while (next > cur && !budget_bytes_.compare_exchange_weak(
                             cur, next, std::memory_order_release,
                             std::memory_order_relaxed)) {
    }
  };
  size_t cur_op = ctx != nullptr
                      ? ctx->OperatorBudgetBytes()
                      : budget_bytes_.load(std::memory_order_acquire);
  publish_budget_max(cur_op);
  if (ctx != nullptr && !ctx->grant.Unlimited() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0) {
    w.budget_bytes = PipelineContext::WorkerBudgetBytes(cur_op, worker_count_);
  }
  bool use_int_prefilter = false;
  const TileColumnView* int_col = nullptr;
  const int64_t* flat_int_keys = nullptr;
  if (!w.spilled && !w.int_seen_disabled && distinct_on_exprs_.empty() &&
      ((key_cols_.empty() && input.ColumnCount() == 1) ||
       key_cols_.size() == 1)) {
    const slot_t kcol = key_cols_.empty() ? 0 : key_cols_[0];
    if (kcol < input.ColumnCount()) {
      const TileColumnView& cv = input.Col(kcol);
      const ValueType vt = cv.logical_type;
      const bool int_phys =
          cv.encoding != TileEncoding::kRowRef &&
          (tile_detail::IsIntLikePhysKind(cv.phys_type.kind) ||
           cv.phys_type.kind == PhysTypeKind::kNull);
      if (!cv.is_heterogeneous && !cv.IsUnsigned() &&
          (vt == ValueType::kInt64 || vt == ValueType::kDate ||
           vt == ValueType::kTime) &&
          int_phys && cv.phys_rows >= input.PhysicalSize()) {
        if (w.int_seen_type == ValueType::kNull) {
          w.int_seen_type = vt;
        }
        if (w.int_seen_type == vt) {
          use_int_prefilter = true;
          int_col = &cv;
          if (cv.encoding == TileEncoding::kFlat &&
              cv.phys_type.kind == PhysTypeKind::kI64) {
            flat_int_keys = cv.As<int64_t>();
          }
        } else {
          SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                    cur_op, w.op_refill_bytes};
          ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen,
                         w.mem_bytes, w.grant_cache, &lease);
          w.int_seen_disabled = true;
        }
      } else if (vt != ValueType::kNull || cv.is_heterogeneous) {
        SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                  cur_op, w.op_refill_bytes};
        ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen,
                       w.mem_bytes, w.grant_cache, &lease);
        w.int_seen_disabled = true;
      }
    }
  }
  for (uint32_t r = 0; r < input.Size(); ++r) {
    bool row_is_int_null = false;
    int64_t row_int_key = 0;
    if (use_int_prefilter && !w.spilled) {
      const uint32_t pr = input.MapRow(r);
      row_is_int_null = (pr == kNullRowIndex) || int_col->IsNullPhysical(pr);
      if (row_is_int_null) {
        if (w.int_null_seen) {
          continue;
        }
      } else {
        row_int_key = flat_int_keys != nullptr
                          ? flat_int_keys[pr]
                          : tile_detail::ReadIntPhysical(*int_col, pr);
        if (w.int_seen.find(row_int_key) != w.int_seen.end()) {
          continue;
        }
      }
    }
    Row row = input.RowAt(r);
    if (!w.spilled) {
      SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes, cur_op,
                                w.op_refill_bytes};
      size_t overflow_add = 0;
      ASSIGN_OR_RETURN(
          DistinctInsertOutcome, res,
          TryInsertDistinctRow(&w.index, &w.unique_rows, &row, spec, kMaxSize,
                               w.budget_bytes, &w.grant_cache, &w.mem_bytes,
                               &lease, &overflow_add));
      if (res == DistinctInsertOutcome::kOverflow && ctx != nullptr &&
          !AlwaysSpill() && !ctx->grant.SpillRequested()) {
        const size_t grow_need =
            std::max(overflow_add,
                     EstimateRowMemoryBytes(row) +
                         std::max<size_t>(w.op_refill_bytes, size_t{65536}));
        const size_t target_op =
            cur_op > std::numeric_limits<size_t>::max() - grow_need
                ? std::numeric_limits<size_t>::max()
                : cur_op + grow_need;
        if (ctx->TryGrowOperatorBudget(target_op, grow_need)) {
          cur_op = ctx->OperatorBudgetBytes();
          publish_budget_max(cur_op);
          w.budget_bytes =
              PipelineContext::WorkerBudgetBytes(cur_op, worker_count_);
          SharedOpBudgetLease retry_lease{&shared_mem_bytes_,
                                          &w.op_credit_bytes, cur_op,
                                          w.op_refill_bytes};
          ASSIGN_OR_RETURN(
              DistinctInsertOutcome, retry_res,
              TryInsertDistinctRow(&w.index, &w.unique_rows, &row, spec,
                                   kMaxSize, w.budget_bytes, &w.grant_cache,
                                   &w.mem_bytes, &retry_lease));
          res = retry_res;
        }
      }
      if (res != DistinctInsertOutcome::kOverflow) {
        if (res == DistinctInsertOutcome::kInserted) {
          ++w.next_seq;
          ObserveOocPeakMemory(w.mem_bytes, &w.last_reported_peak_bytes);
          if (use_int_prefilter) {
            if (row_is_int_null) {
              w.int_null_seen = true;
            } else {
              const size_t updated_cap = ComputeIntSeenCap(w.budget_bytes);
              SharedOpBudgetLease cache_lease{&shared_mem_bytes_,
                                              &w.op_credit_bytes, cur_op,
                                              w.op_refill_bytes};
              TryCacheIntSeen(w.int_seen, w.int_seen_bytes, row_int_key,
                              updated_cap, w.budget_bytes, w.mem_bytes,
                              w.grant_cache, &cache_lease);
              ObserveOocPeakMemory(w.mem_bytes, &w.last_reported_peak_bytes);
            }
          }
          if (early_stop_limit_.has_value() &&
              w.unique_rows.size() >= *early_stop_limit_) {
            early_stop_reached_.store(true, std::memory_order_release);
            break;
          }
        }
        continue;
      }
      if (!w.spilled) {
        RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
      }
    }
    if (w.partitioner->IsTileMode()) {
      RETURN_IF_FAIL(w.partition_key_status);
      TileView tail = input;
      if (r > 0) {
        TileArena slice_arena = MakePipelineWireArena();
        RETURN_IF_FAIL(tail.SliceInPlace(r, input.Size() - r, slice_arena));
        RETURN_IF_FAIL(w.partitioner->AddTile(tail));
        return w.partition_key_status;
      }
      RETURN_IF_FAIL(w.partitioner->AddTile(tail));
      return w.partition_key_status;
    }
    RETURN_IF_FAIL(SpillRow(*w.partitioner, std::move(row), w.next_seq));
    w.next_seq += static_cast<uint64_t>(preserve_input_order_);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocDistinctSink::Finalize(
    PipelineContext* ctx) {
  if (group_agg_ != nullptr) {
    if (!group_agg_demoted_.load(std::memory_order_acquire)) {
      group_agg_finalized_ = true;
      return group_agg_->Finalize(ctx);
    }
    RETURN_IF_FAIL(DrainDemotedGroupAgg(ctx));
  }
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  if (ctx != nullptr) {
    const size_t next = ctx->OperatorBudgetBytes();
    size_t cur = budget_bytes_.load(std::memory_order_relaxed);
    while (next > cur && !budget_bytes_.compare_exchange_weak(
                             cur, next, std::memory_order_release,
                             std::memory_order_relaxed)) {
    }
  }
  auto make_row_src = [&](std::vector<Row> rows, OptCache cache = {}) {
    workers_.clear();
    auto guard = std::move(consumer_guard_);
    consumer_guard_.reset();
    return std::make_shared<RowVectorSource>(
        std::move(rows), label_ + "Output", std::move(guard), std::move(cache));
  };
  auto make_spill_src = [&](PartitionLeafSet leaves) {
    workers_.clear();
    consumer_guard_.reset();
    return std::make_shared<DistinctOutputSource>(
        &ctx->spill_store, std::move(leaves), input_schema_, key_cols_,
        distinct_on_exprs_, preserve_input_order_, budget_bytes_, label_,
        &ctx->grant);
  };
  const size_t cur_budget = budget_bytes_.load(std::memory_order_acquire);
  std::vector<size_t> active;
  bool any_spilled = false;
  size_t total_rows = 0, total_bytes = 0;
  for (size_t i = 0; i < workers_.size(); ++i) {
    WorkerState& w = workers_[i];
    FlushOocPeakMemory(w.mem_bytes, &w.last_reported_peak_bytes);
    RETURN_IF_FAIL(w.partition_key_status);
    if (w.spilled || !w.unique_rows.empty() || w.combined_leaves.has_value()) {
      active.push_back(i);
      any_spilled |= w.spilled;
      total_rows += w.unique_rows.size();
      total_bytes += w.mem_bytes;
    } else {
      SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                cur_budget, w.op_refill_bytes};
      ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen, w.mem_bytes,
                     w.grant_cache, &lease);
      ClearDistinctMem(w.index, w.unique_rows, w.mem_bytes, w.grant_cache,
                       /*reset=*/true, &lease);
    }
  }
  if (active.empty()) {
    return make_row_src({});
  }
  if (active.size() == 1) {
    WorkerState& only = workers_[active[0]];
    if (!only.spilled) {
      SharedOpBudgetLease lease{&shared_mem_bytes_, &only.op_credit_bytes,
                                cur_budget, only.op_refill_bytes};
      ReleaseIntSeen(only.int_seen, only.int_seen_bytes, only.int_null_seen,
                     only.mem_bytes, only.grant_cache, &lease);
      ReleaseDistinctIndex(only.index, only.mem_bytes, only.grant_cache,
                           /*flush=*/true, &lease);
      lease.ReleaseCredit();
      OptCache cache = std::move(only.grant_cache);
      only.grant_cache.reset();
      std::vector<Row> rows = std::move(only.unique_rows);
      return make_row_src(std::move(rows), std::move(cache));
    }
    PartitionLeafSet leaves;
    RETURN_IF_FAIL(only.partitioner->Finalize(&leaves));
    only.partitioner.reset();
    return make_spill_src(std::move(leaves));
  }

  const DistinctKeySpec spec{
      .schema = input_schema_, .cols = key_cols_, .exprs = distinct_on_exprs_};
  Status key_st = Status::kSuccess;
  auto make_merged_part = [&]() {
    return MakeDistinctPartitioner(
        ctx, cur_budget, &key_st,
        [this](const Row& r) { return ExtractKey(r); });
  };
  std::unique_ptr<RecursivePartitioner> merged_part;
  if (!any_spilled) {
    const bool can_parallel = !preserve_input_order_ &&
                              distinct_on_exprs_.empty() && total_rows > 4096 &&
                              active.size() >= 2 && !AlwaysSpill() &&
                              (cur_budget == 0 || total_bytes <= cur_budget);
    size_t num_parts = 4;
    const size_t max_parts = std::min<size_t>(active.size(), 32);
    while (num_parts * 2 <= max_parts && total_rows / (num_parts * 2) >= 256) {
      num_parts *= 2;
    }
    const size_t nact = active.size();
    const size_t bucket_elems =
        SaturatingAddSize(total_rows, nact * num_parts * size_t{8});
    const size_t bucket_bytes = bucket_elems > kMaxSize / sizeof(uint32_t)
                                    ? kMaxSize
                                    : bucket_elems * sizeof(uint32_t);
    OptCache bucket_cache;
    if (can_parallel && TryReserveCache(ctx, bucket_cache, bucket_bytes,
                                        cur_budget, total_bytes)) {
      if (bucket_cache.has_value()) {
        bucket_cache->FlushUnusedCache();
      }
      std::vector<std::vector<std::vector<uint32_t>>> buckets(
          nact, std::vector<std::vector<uint32_t>>(num_parts));
      std::atomic<size_t> total_bytes_after_scatter{0};
      RETURN_IF_FAIL(RunParallelStatuses(ctx, nact, false, [&](size_t ai) {
        WorkerState& w = workers_[active[ai]];
        const size_t idx_bytes = DistinctFlatIndexBytes(w.index);
        std::vector<uint64_t> hashes = std::move(w.index.row_hashes);
        w.index.Reset();
        const size_t nr = w.unique_rows.size();
        const Status st = RunAllocSafe(
            [&]() {
              for (auto& b : buckets[ai]) {
                b.reserve((nr / num_parts) + 8);
              }
              for (size_t r = 0; r < nr; ++r) {
                const uint64_t h =
                    r < hashes.size()
                        ? hashes[r]
                        : HashRowKeyDirect(w.unique_rows[r], key_cols_);
                buckets[ai][static_cast<size_t>(h & (num_parts - 1))].push_back(
                    static_cast<uint32_t>(r));
              }
            },
            "distinct scatter alloc failed", StatusCode::kMemoryLimitExceeded,
            "distinct scatter buffer too large");
        FreeVec(hashes);
        SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                  cur_budget, w.op_refill_bytes};
        if (idx_bytes > 0) {
          w.mem_bytes = w.mem_bytes > idx_bytes ? (w.mem_bytes - idx_bytes) : 0;
          if (w.grant_cache.has_value()) {
            w.grant_cache->Release(
                std::min(idx_bytes, w.grant_cache->HeldBytes()));
          }
          lease.Release(idx_bytes);
        }
        lease.ReleaseCredit();
        if (w.grant_cache.has_value()) {
          w.grant_cache->FlushUnusedCache();
        }
        total_bytes_after_scatter.fetch_add(w.mem_bytes,
                                            std::memory_order_relaxed);
        return st;
      }));
      struct alignas(64) PartResume {
        size_t ai{0};
        size_t bi{0};
        std::optional<Row> pending;
        bool overflowed{false};
      };
      const size_t part_refill =
          cur_budget > 0
              ? std::clamp<size_t>(cur_budget / (num_parts * 4), size_t{4096},
                                   BatchCache::kDefaultRefillBytes)
              : BatchCache::kDefaultRefillBytes;
      // Declare partition and merged grant caches before partition row buffers
      // so unwind always frees rows before releasing grant reservations.
      std::vector<OptCache> part_caches(num_parts);
      OptCache out_cache;
      if (ctx != nullptr) {
        for (OptCache& pc : part_caches) {
          pc.emplace(&ctx->grant, part_refill);
        }
      }
      std::vector<std::vector<Row>> part_unique(num_parts);
      std::vector<size_t> part_bytes(num_parts, 0);
      std::vector<PartResume> resume(num_parts);
      std::atomic<size_t> merge_shared_used{SaturatingAddSize(
          total_bytes_after_scatter.load(std::memory_order_relaxed),
          bucket_bytes)};
      std::atomic<bool> any_overflow{false};
      {
        ScopeExit drop_inputs([&]() {
          FreeVec(buckets);
          ReleaseCache(bucket_cache, true);
          for (WorkerState& w : workers_) {
            SharedOpBudgetLease lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                      cur_budget, w.op_refill_bytes};
            ClearDistinctMem(w.index, w.unique_rows, w.mem_bytes, w.grant_cache,
                             /*reset=*/true, &lease);
          }
          workers_.clear();
        });
        const Status merge_st =
            RunParallelStatuses(ctx, num_parts, false, [&](size_t p) {
              return RunExceptionSafe(
                  [&]() -> Status {
                    size_t local_credit = 0;
                    SharedOpBudgetLease part_lease{&merge_shared_used,
                                                   &local_credit, cur_budget,
                                                   part_refill};
                    FlatIndex idx;
                    ScopeExit release_idx([&]() {
                      ReleaseDistinctIndex(idx, part_bytes[p], part_caches[p],
                                           /*flush=*/true, &part_lease);
                      part_lease.ReleaseCredit();
                    });
                    size_t step = 0;
                    for (size_t ai = 0; ai < nact; ++ai) {
                      auto& rows = workers_[active[ai]].unique_rows;
                      const auto& b = buckets[ai][p];
                      for (size_t bi = 0; bi < b.size(); ++bi) {
                        RETURN_IF_FAIL(PollCancel(ctx, step));
                        if ((step & 63U) == 0 &&
                            any_overflow.load(std::memory_order_relaxed)) {
                          resume[p] = PartResume{.ai = ai,
                                                 .bi = bi,
                                                 .pending = std::nullopt,
                                                 .overflowed = true};
                          return Status::kSuccess;
                        }
                        Row row = std::move(rows[b[bi]]);
                        ASSIGN_OR_RETURN(
                            DistinctInsertOutcome, res,
                            TryInsertDistinctRow(&idx, &part_unique[p], &row,
                                                 spec, kMaxSize, cur_budget,
                                                 &part_caches[p],
                                                 &part_bytes[p], &part_lease));
                        if (res == DistinctInsertOutcome::kOverflow) {
                          resume[p] = PartResume{.ai = ai,
                                                 .bi = bi + 1,
                                                 .pending = std::move(row),
                                                 .overflowed = true};
                          any_overflow.store(true, std::memory_order_relaxed);
                          return Status::kSuccess;
                        }
                      }
                    }
                    return Status::kSuccess;
                  },
                  "distinct merge alloc failed", StatusCode::kRuntimeError);
            });
        RETURN_IF_FAIL(merge_st);
        if (any_overflow.load(std::memory_order_acquire)) {
          merged_part = make_merged_part();
          size_t iter = 0;
          for (size_t p = 0; p < num_parts; ++p) {
            RETURN_IF_FAIL(SpillRowsToPartitioner(
                ctx, merged_part.get(), part_unique[p], key_st, iter));
            FreeVec(part_unique[p]);
            if (resume[p].pending.has_value()) {
              RETURN_IF_FAIL(
                  merged_part->AddRow(std::move(*resume[p].pending)));
              RETURN_IF_FAIL(key_st);
              resume[p].pending.reset();
            }
            ReleaseCache(part_caches[p], /*reset=*/true);
          }
          for (size_t p = 0; p < num_parts; ++p) {
            if (!resume[p].overflowed) {
              continue;
            }
            for (size_t ai = resume[p].ai; ai < nact; ++ai) {
              auto& rows = workers_[active[ai]].unique_rows;
              const auto& b = buckets[ai][p];
              const size_t start_bi = (ai == resume[p].ai) ? resume[p].bi : 0;
              for (size_t bi = start_bi; bi < b.size(); ++bi) {
                RETURN_IF_FAIL(PollCancel(ctx, iter));
                RETURN_IF_FAIL(merged_part->AddRow(std::move(rows[b[bi]])));
                RETURN_IF_FAIL(key_st);
              }
            }
          }
        }
      }
      if (merged_part == nullptr) {
        size_t total_out = 0;
        for (size_t p = 0; p < num_parts; ++p) {
          total_out += part_unique[p].size();
        }
        if (ctx != nullptr) {
          out_cache.emplace(&ctx->grant, BatchCache::kDefaultRefillBytes);
          for (OptCache& pc : part_caches) {
            if (pc.has_value()) {
              out_cache->Absorb(std::move(*pc));
              pc.reset();
            }
          }
        }
        std::vector<Row> merged_rows;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              ReserveGeometric(merged_rows, total_out);
              for (auto& pv : part_unique) {
                for (Row& r : pv) {
                  merged_rows.push_back(std::move(r));
                }
                FreeVec(pv);
              }
            },
            "distinct merged alloc failed", StatusCode::kMemoryLimitExceeded,
            "distinct merged buffer too large"));
        if (out_cache.has_value()) {
          out_cache->FlushUnusedCache();
        }
        return make_row_src(std::move(merged_rows), std::move(out_cache));
      }
    } else {
      ReleaseCache(bucket_cache, true);
      WorkerState& base = workers_[active[0]];
      SharedOpBudgetLease base_lease{&shared_mem_bytes_, &base.op_credit_bytes,
                                     cur_budget, base.op_refill_bytes};
      ReleaseIntSeen(base.int_seen, base.int_seen_bytes, base.int_null_seen,
                     base.mem_bytes, base.grant_cache, &base_lease);
      OptCache merged_cache = std::move(base.grant_cache);
      base.grant_cache.reset();
      FlatIndex merged_idx = std::move(base.index);
      std::vector<Row> merged_rows = std::move(base.unique_rows);
      size_t merged_mem = base.mem_bytes,
             merged_peak = base.last_reported_peak_bytes;
      ClearDistinctMem(base.index, base.unique_rows, base.mem_bytes,
                       base.grant_cache, /*reset=*/true, &base_lease);
      size_t iter = 0;
      for (size_t idx = 1; idx < active.size(); ++idx) {
        WorkerState& w = workers_[active[idx]];
        SharedOpBudgetLease w_lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                    cur_budget, w.op_refill_bytes};
        ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen,
                       w.mem_bytes, w.grant_cache, &w_lease);
        ReleaseDistinctIndex(w.index, w.mem_bytes, w.grant_cache,
                             /*flush=*/true, &w_lease);
        w_lease.ReleaseCredit();
        ScopeExit release_worker([&]() {
          ClearDistinctMem(w.index, w.unique_rows, w.mem_bytes, w.grant_cache,
                           /*reset=*/true, &w_lease);
        });
        for (auto& unique_row : w.unique_rows) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          const size_t row_bytes = EstimateRowMemoryBytes(unique_row);
          Row row = std::move(unique_row);
          auto release_moved_row = [&]() noexcept {
            if (row_bytes == 0) {
              return;
            }
            w.mem_bytes =
                w.mem_bytes > row_bytes ? (w.mem_bytes - row_bytes) : 0;
            if (w.grant_cache.has_value()) {
              w.grant_cache->Release(
                  std::min(row_bytes, w.grant_cache->HeldBytes()));
              if ((iter & 255U) == 0) {
                w.grant_cache->FlushUnusedCache();
              }
            }
            w_lease.Release(row_bytes);
          };
          if (merged_part == nullptr) {
            ASSIGN_OR_RETURN(
                DistinctInsertOutcome, res,
                TryInsertDistinctRow(&merged_idx, &merged_rows, &row, spec,
                                     kMaxSize, cur_budget, &merged_cache,
                                     &merged_mem));
            if (res == DistinctInsertOutcome::kOverflow &&
                w.grant_cache.has_value() && w.grant_cache->CachedBytes() > 0) {
              w.grant_cache->FlushUnusedCache();
              ASSIGN_OR_RETURN(
                  DistinctInsertOutcome, retry_res,
                  TryInsertDistinctRow(&merged_idx, &merged_rows, &row, spec,
                                       kMaxSize, cur_budget, &merged_cache,
                                       &merged_mem));
              res = retry_res;
            }
            if (res != DistinctInsertOutcome::kOverflow) {
              if (res == DistinctInsertOutcome::kInserted) {
                ObserveOocPeakMemory(merged_mem, &merged_peak);
              }
              row = Row();
              release_moved_row();
              continue;
            }
            FlushOocPeakMemory(merged_mem, &merged_peak);
            merged_part = make_merged_part();
            RETURN_IF_FAIL(SpillRowsToPartitioner(ctx, merged_part.get(),
                                                  merged_rows, key_st, iter));
            ClearDistinctMem(merged_idx, merged_rows, merged_mem, merged_cache,
                             /*reset=*/true);
          }
          RETURN_IF_FAIL(merged_part->AddRow(std::move(row)));
          RETURN_IF_FAIL(key_st);
          release_moved_row();
        }
      }
      if (merged_part == nullptr) {
        FlushOocPeakMemory(merged_mem, &merged_peak);
        ReleaseDistinctIndex(merged_idx, merged_mem, merged_cache,
                             /*flush=*/true);
        return make_row_src(std::move(merged_rows), std::move(merged_cache));
      }
    }
  } else {
    merged_part = make_merged_part();
    size_t iter = 0;
    for (const size_t wi : active) {
      WorkerState& w = workers_[wi];
      if (w.spilled &&
          (w.combined_leaves.has_value() || w.partitioner != nullptr)) {
        PartitionLeafSet tmp;
        if (!w.combined_leaves.has_value()) {
          RETURN_IF_FAIL(w.partitioner->Finalize(&tmp));
          w.partitioner.reset();
        }
        PartitionLeafSet& ls =
            w.combined_leaves.has_value() ? *w.combined_leaves : tmp;
        for (size_t li = 0; li < ls.leaves.size(); ++li) {
          RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
              &ctx->spill_store, ls.leaves[li], [&](Row&& r) -> Status {
                RETURN_IF_FAIL(PollCancel(ctx, iter));
                RETURN_IF_FAIL(merged_part->AddRow(std::move(r)));
                return key_st;
              }));
          ls.DropLeaf(li);
        }
        w.combined_leaves.reset();
      } else if (!w.spilled) {
        SharedOpBudgetLease w_lease{&shared_mem_bytes_, &w.op_credit_bytes,
                                    cur_budget, w.op_refill_bytes};
        ReleaseIntSeen(w.int_seen, w.int_seen_bytes, w.int_null_seen,
                       w.mem_bytes, w.grant_cache, &w_lease);
        RETURN_IF_FAIL(SpillRowsToPartitioner(ctx, merged_part.get(),
                                              w.unique_rows, key_st, iter));
        ClearDistinctMem(w.index, w.unique_rows, w.mem_bytes, w.grant_cache,
                         /*reset=*/true, &w_lease);
      }
    }
  }
  PartitionLeafSet leaves;
  RETURN_IF_FAIL(key_st);
  RETURN_IF_FAIL(merged_part->Finalize(&leaves));
  merged_part.reset();
  return make_spill_src(std::move(leaves));
}

void OocDistinctSink::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "HashDistinct";
  if (group_agg_ != nullptr && group_agg_finalized_) {
    out << " [r17_group_agg=true]";
  }
  if (early_stop_limit_.has_value()) {
    out << " early_stop_limit=" << *early_stop_limit_;
    if (early_stop_reached_.load(std::memory_order_acquire)) {
      out << " early_stopped=true";
    }
  }
  out << "\n";
}

}  // namespace tinylamb
