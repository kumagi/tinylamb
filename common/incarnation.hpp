#ifndef TINYLAMB_INCARNATION_HPP
#define TINYLAMB_INCARNATION_HPP

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {

// Per-catalog-entry state shared by every Table copy of the same table
// (Database::GetTable hands each caller its own Table value, all bound to one
// TableIncarnation). Besides drop/lease coordination it carries the *physical
// row-layout* bookkeeping the clustered-order proof in
// table/table_statistics.hpp depends on:
//
//   * LayoutGeneration() advances on every row mutation (insert, update,
//     delete) at both the entry and the exit of the operation. A proof
//     measured by ANALYZE therefore stops matching the moment a writer -- even
//     one that later aborts, or one that is still in flight while ANALYZE
//     scans -- touches the chain.
//   * RowsRewrittenInPlace() latches once an UPDATE or DELETE has rewritten or
//     vacated a slot in this process. Older MVCC versions are in-memory only,
//     so no pre-image survives a restart; while the flag is set a reader with
//     an older snapshot could still resolve a pre-image whose value does not
//     respect the measured order, and no physical-layout measurement can prove
//     otherwise.
//
// Generations are seeded from a process-global counter with a wide stride so
// two incarnations can never hold the same value, and a persisted statistics
// record written by a previous process can never be matched by a fresh
// incarnation (0 stays reserved for "unknown").
class TableIncarnation {
 public:
  enum class State : uint8_t { kLive, kDropPending, kRetired };

  static constexpr uint64_t kLayoutGenerationStride = 1ULL << 32;

  TableIncarnation() {
    std::weak_ptr<ColumnarCacheState> weak = columnar_cache_;
    reclaim_hook_ = ScopedReclaimHook(
        ReclaimStage::kColumnar,
        [weak = std::move(weak)](size_t target) {
          auto state = weak.lock();
          if (!state) {
            return size_t{0};
          }
          return ReclaimFromState(*state, target, /*try_lock_only=*/true);
        },
        columnar_cache_->recency);
  }

  ~TableIncarnation() { reclaim_hook_.Reset(); }
  TableIncarnation(const TableIncarnation&) = delete;
  TableIncarnation& operator=(const TableIncarnation&) = delete;
  TableIncarnation(TableIncarnation&&) = delete;
  TableIncarnation& operator=(TableIncarnation&&) = delete;

  bool Acquire(txn_id_t owner) {
    std::scoped_lock lock(mutex_);
    if (state_ != State::kLive) {
      return false;
    }
    ++owner_leases_[owner];
    ++active_leases_;
    return true;
  }

  void Release(txn_id_t owner) {
    std::scoped_lock lock(mutex_);
    if (active_leases_ == 0) {
      return;
    }
    auto found = owner_leases_.find(owner);
    if (found == owner_leases_.end()) {
      return;  // unknown owner: do not break the active/owner accounting
    }
    --active_leases_;
    if (--found->second == 0) {
      owner_leases_.erase(found);
    }
    if (active_leases_ == 0) {
      quiescent_.notify_all();
    }
  }

  // True while no drop has begun on this incarnation.  The compiled-plan
  // cache probes this (via Database::IsCurrentIncarnation) instead of
  // paying a catalog read + full Table deserialization per replay.
  [[nodiscard]] bool IsLive() const {
    std::scoped_lock lock(mutex_);
    return state_ == State::kLive;
  }

  [[nodiscard]] bool IsLiveOrDroppedBy(txn_id_t owner) const {
    std::scoped_lock lock(mutex_);
    return state_ == State::kLive || (owner != 0 && drop_owner_ == owner);
  }

  bool BeginDrop(txn_id_t owner = 0) {
    std::scoped_lock lock(mutex_);
    if (state_ != State::kLive) {
      return false;
    }
    state_ = State::kDropPending;
    drop_owner_ = owner;
    return true;
  }

  bool WaitForQuiescence(txn_id_t owner, bool non_blocking = false) {
    std::unique_lock lock(mutex_);
    if (owner_leases_.contains(owner)) {
      return false;
    }
    if (non_blocking) {
      return active_leases_ == 0;
    }
    // Do not block a DDL worker forever on a leaked/long-lived lease: the
    // callers already treat false as a retryable conflict. The bound is
    // configurable so a workload with legitimately long readers (or a test
    // exercising the timeout path) need not be pinned to an arbitrary 60s.
    using Clock = std::chrono::steady_clock;
    using Milliseconds = std::chrono::milliseconds;
    static const auto timeout = [] {
      constexpr auto kDefault =
          std::chrono::duration_cast<Clock::duration>(Milliseconds(60000));
      constexpr auto kMaxMillis = static_cast<unsigned long long>(
          std::chrono::duration_cast<Milliseconds>(Clock::duration::max())
              .count());
      const char* env =
          ::tinylamb::platform::GetEnv("TINYLAMB_DDL_QUIESCENCE_TIMEOUT_MS");
      if (env == nullptr || *env == '\0') {
        return kDefault;
      }
      const auto is_space = [](char c) {
        return std::isspace(static_cast<unsigned char>(c)) != 0;
      };
      const char* begin = env;
      while (*begin != '\0' && is_space(*begin)) {
        ++begin;
      }
      const char* end = begin;
      while (*end != '\0') {
        ++end;
      }
      while (end > begin && is_space(end[-1])) {
        --end;
      }
      if (begin < end && *begin == '+') {
        ++begin;
      }
      if (begin == end) {
        return kDefault;
      }
      unsigned long long ms = 0;
      for (const char* p = begin; p != end; ++p) {
        if (*p < '0' || *p > '9') {
          return kDefault;
        }
        const auto digit = static_cast<unsigned>(*p - '0');
        if (ms > (kMaxMillis - digit) / 10) {
          return kDefault;
        }
        ms = (ms * 10) + digit;
      }
      return std::chrono::duration_cast<Clock::duration>(Milliseconds(ms));
    }();
    const auto now = Clock::now();
    const auto max = Clock::time_point::max();
    const auto deadline = now > max - timeout ? max : now + timeout;
    return quiescent_.wait_until(lock, deadline,
                                 [&] { return active_leases_ == 0; });
  }

  void CommitDrop() {
    bool retired = false;
    {
      std::scoped_lock lock(mutex_);
      if (state_ == State::kDropPending) {
        state_ = State::kRetired;
      }
      retired = state_ == State::kRetired;
      quiescent_.notify_all();
    }
    if (retired) {
      DropColumnarCaches();
    }
  }

  // Releases every columnar image this incarnation caches (full / projected
  // LSTable stores and the backing TLCS file).  Called once nobody can scan
  // the incarnation any more: DROP TABLE committed, or the owning Database is
  // closing.  Compiled plans keep Table copies -- and so this object -- alive
  // until the process-wide plan cache evicts them; before this, a closed
  // database's columnar bytes stayed charged to the columnar pool (and an
  // unlinked .tlcs mapping stayed open) for that whole time
  // (sql_ooc_fuzzer: "memory pool accounting drifted across the session").
  // Scans already holding a store keep their own reference.
  void DropColumnarCaches() {
    std::vector<std::shared_ptr<const void>> dropped;
    std::shared_ptr<const void> old_tlcs;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      if (columnar_cache_->lstable_store) {
        dropped.push_back(std::move(columnar_cache_->lstable_store));
      }
      if (columnar_cache_->projected_lstable_store) {
        dropped.push_back(std::move(columnar_cache_->projected_lstable_store));
      }
      if (columnar_cache_->block_layout) {
        dropped.push_back(std::move(columnar_cache_->block_layout));
      }
      columnar_cache_->block_layout_generation = 0;
      for (auto& view : columnar_cache_->views) {
        if (view.store) {
          dropped.push_back(std::move(view.store));
        }
      }
      columnar_cache_->views.clear();
      for (auto& [col, slot] : columnar_cache_->columns) {
        if (slot.entry) {
          dropped.push_back(std::move(slot.entry));
        }
      }
      columnar_cache_->columns.clear();
      columnar_cache_->rejected_columns.clear();
      columnar_cache_->rejected_columns_generation = 0;
      if (clean_page_directory_) {
        dropped.push_back(std::move(clean_page_directory_));
      }
      if (chain_ordinals_) {
        dropped.push_back(std::move(chain_ordinals_));
      }
      old_tlcs = std::move(backing_tlcs_store_);
    }
    {
      std::scoped_lock lock(vector_index_mu_);
      for (auto& [name, entry] : vector_index_graphs_) {
        if (entry.graph) {
          dropped.push_back(std::move(entry.graph));
        }
      }
      vector_index_graphs_.clear();
      vector_deltas_.clear();
      vector_delta_overflow_gen_ = 0;
      for (auto& [col, reader] : split_vector_readers_) {
        if (reader) {
          dropped.push_back(std::move(reader));
        }
      }
      split_vector_readers_.clear();
    }
  }

  void AbortDrop() {
    std::scoped_lock lock(mutex_);
    if (state_ == State::kDropPending) {
      state_ = State::kLive;
      drop_owner_ = 0;
    }
    quiescent_.notify_all();
  }

  // Physical row-layout generation; see the class comment for the contract
  // TableStatistics::LayoutGeneration() relies on.
  [[nodiscard]] uint64_t LayoutGeneration() const noexcept {
    return layout_generation_.load(std::memory_order_acquire);
  }
  // Called on entry to and on exit from every row mutation, so a writer that is
  // still running while an ANALYZE scans can never leave a proof behind that
  // the ANALYZE would accept.
  void BumpLayoutGeneration() noexcept {
    layout_generation_.fetch_add(1, std::memory_order_acq_rel);
  }
  // Latched by UPDATE/DELETE: those rewrite a slot in place, so a snapshot
  // older than the ANALYZE can resolve a pre-image the physical measurement
  // never saw.
  [[nodiscard]] bool RowsRewrittenInPlace() const noexcept {
    return rows_rewritten_in_place_.load(std::memory_order_acquire);
  }
  void LatchRowRewrite() noexcept {
    rows_rewritten_in_place_.store(true, std::memory_order_release);
  }

  // Remembers whether MaybeAttachBackingTlcs() already checked disk for a
  // persisted TLCS store under the current layout generation.
  [[nodiscard]] bool TlcsProbed() const noexcept {
    return tlcs_probed_.load(std::memory_order_acquire);
  }
  void MarkTlcsProbed() noexcept {
    tlcs_probed_.store(true, std::memory_order_release);
  }
  void ClearTlcsProbed() noexcept {
    tlcs_probed_.store(false, std::memory_order_release);
  }

  [[nodiscard]] std::shared_ptr<const void> GetLSTableStoreRaw() const {
    std::scoped_lock lock(columnar_cache_->mu);
    if (columnar_cache_->lstable_store) {
      TouchColumnarCache();
    }
    return columnar_cache_->lstable_store;
  }
  void SetLSTableStoreRaw(std::shared_ptr<const void> store) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      old = std::move(columnar_cache_->lstable_store);
      columnar_cache_->lstable_store = std::move(store);
      TouchColumnarCache();
    }
  }
  [[nodiscard]] std::shared_ptr<const void> GetProjectedLSTableStoreRaw()
      const {
    std::scoped_lock lock(columnar_cache_->mu);
    if (columnar_cache_->projected_lstable_store) {
      TouchColumnarCache();
      return columnar_cache_->projected_lstable_store;
    }
    const ColumnarCacheState::CachedViewSlot* best = nullptr;
    for (const auto& view : columnar_cache_->views) {
      if (view.store && (best == nullptr || view.last_used > best->last_used)) {
        best = &view;
      }
    }
    if (best != nullptr) {
      TouchColumnarCache();
      return best->store;
    }
    return nullptr;
  }
  void SetProjectedLSTableStoreRaw(std::shared_ptr<const void> store) {
    std::vector<std::shared_ptr<const void>> dropped;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      if (columnar_cache_->projected_lstable_store) {
        dropped.push_back(std::move(columnar_cache_->projected_lstable_store));
      }
      for (auto& view : columnar_cache_->views) {
        if (view.store) {
          dropped.push_back(std::move(view.store));
        }
      }
      columnar_cache_->views.clear();
      columnar_cache_->projected_lstable_store = std::move(store);
      TouchColumnarCache();
    }
  }
  [[nodiscard]] std::shared_ptr<const void> GetCachedColumnRaw(
      uint32_t col, uint64_t generation) const {
    std::scoped_lock lock(columnar_cache_->mu);
    auto it = columnar_cache_->columns.find(col);
    if (it == columnar_cache_->columns.end() ||
        it->second.generation != generation || !it->second.entry) {
      return nullptr;
    }
    TouchColumnarCache();
    it->second.last_used = columnar_cache_->touch_clock;
    return it->second.entry;
  }
  void PutCachedColumnRaw(
      uint32_t col, uint64_t generation, size_t bytes,
      std::shared_ptr<const void> entry,
      std::shared_ptr<const std::atomic<size_t>> dynamic_bytes = nullptr) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      TouchColumnarCache();
      const uint64_t tick = columnar_cache_->touch_clock;
      auto it = columnar_cache_->columns.find(col);
      if (!entry) {
        if (it != columnar_cache_->columns.end()) {
          old = std::move(it->second.entry);
          columnar_cache_->columns.erase(it);
        }
        return;
      }
      if (it == columnar_cache_->columns.end()) {
        columnar_cache_->columns.emplace(
            col, ColumnarCacheState::CachedColumnSlot{
                     .generation = generation,
                     .last_used = tick,
                     .bytes = bytes,
                     .entry = std::move(entry),
                     .dynamic_bytes = std::move(dynamic_bytes)});
      } else {
        old = std::move(it->second.entry);
        it->second.generation = generation;
        it->second.last_used = tick;
        it->second.bytes = bytes;
        it->second.entry = std::move(entry);
        // A caller that does not supply a dynamic-byte counter must not clear
        // the one a previous put installed: ReclaimCandidate would then charge
        // only the static slot bytes and undercount live columnar memory.
        if (dynamic_bytes != nullptr) {
          it->second.dynamic_bytes = std::move(dynamic_bytes);
        }
      }
    }
  }
  [[nodiscard]] std::shared_ptr<const void> GetCachedViewRaw(
      uint64_t generation, const std::vector<uint32_t>& projection) const {
    std::scoped_lock lock(columnar_cache_->mu);
    for (auto& view : columnar_cache_->views) {
      if (view.generation == generation && view.projection == projection &&
          view.store) {
        TouchColumnarCache();
        const uint64_t tick = columnar_cache_->touch_clock;
        view.last_used = tick;
        if (projection.empty()) {
          for (auto& [col, slot] : columnar_cache_->columns) {
            if (slot.generation == generation) {
              slot.last_used = tick;
            }
          }
        } else {
          for (uint32_t col : projection) {
            auto it = columnar_cache_->columns.find(col);
            if (it != columnar_cache_->columns.end() &&
                it->second.generation == generation) {
              it->second.last_used = tick;
            }
          }
        }
        return view.store;
      }
    }
    return nullptr;
  }
  void PutCachedViewRaw(uint64_t generation, std::vector<uint32_t> projection,
                        std::shared_ptr<const void> store) {
    static constexpr size_t kMaxCachedViews = 16;
    std::vector<std::shared_ptr<const void>> dropped;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      if (columnar_cache_->projected_lstable_store) {
        dropped.push_back(std::move(columnar_cache_->projected_lstable_store));
      }
      for (size_t i = 0; i < columnar_cache_->views.size();) {
        auto& existing = columnar_cache_->views[i];
        if ((existing.generation == generation &&
             existing.projection == projection) ||
            existing.generation != generation || !existing.store) {
          if (existing.store) {
            dropped.push_back(std::move(existing.store));
          }
          existing = std::move(columnar_cache_->views.back());
          columnar_cache_->views.pop_back();
        } else {
          ++i;
        }
      }
      if (!store) {
        return;
      }
      TouchColumnarCache();
      const uint64_t tick = columnar_cache_->touch_clock;
      if (projection.empty()) {
        for (auto& [col, slot] : columnar_cache_->columns) {
          if (slot.generation == generation) {
            slot.last_used = tick;
          }
        }
      } else {
        for (uint32_t col : projection) {
          auto it = columnar_cache_->columns.find(col);
          if (it != columnar_cache_->columns.end() &&
              it->second.generation == generation) {
            it->second.last_used = tick;
          }
        }
      }
      if (columnar_cache_->views.size() >= kMaxCachedViews) {
        size_t lru_idx = 0;
        for (size_t i = 1; i < columnar_cache_->views.size(); ++i) {
          if (columnar_cache_->views[i].last_used <
              columnar_cache_->views[lru_idx].last_used) {
            lru_idx = i;
          }
        }
        if (columnar_cache_->views[lru_idx].store) {
          dropped.push_back(std::move(columnar_cache_->views[lru_idx].store));
        }
        columnar_cache_->views[lru_idx] =
            std::move(columnar_cache_->views.back());
        columnar_cache_->views.pop_back();
      }
      columnar_cache_->views.push_back(ColumnarCacheState::CachedViewSlot{
          .generation = generation,
          .last_used = tick,
          .projection = std::move(projection),
          .store = std::move(store)});
    }
  }
  [[nodiscard]] std::shared_ptr<const void> GetBlockLayoutRaw(
      uint64_t generation) const {
    std::scoped_lock lock(columnar_cache_->mu);
    if (columnar_cache_->block_layout_generation != generation ||
        !columnar_cache_->block_layout) {
      return nullptr;
    }
    return columnar_cache_->block_layout;
  }
  void PutBlockLayoutRaw(uint64_t generation,
                         std::shared_ptr<const void> layout) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      old = std::move(columnar_cache_->block_layout);
      columnar_cache_->block_layout_generation = generation;
      columnar_cache_->block_layout = std::move(layout);
    }
  }
  [[nodiscard]] bool ColumnRejected(uint32_t col, uint64_t generation) const {
    std::scoped_lock lock(columnar_cache_->mu);
    return columnar_cache_->rejected_columns_generation == generation &&
           columnar_cache_->rejected_columns.contains(col);
  }
  void RejectColumn(uint32_t col, uint64_t generation) {
    std::scoped_lock lock(columnar_cache_->mu);
    if (columnar_cache_->rejected_columns_generation != generation) {
      columnar_cache_->rejected_columns.clear();
      columnar_cache_->rejected_columns_generation = generation;
    }
    columnar_cache_->rejected_columns.insert(col);
  }
  size_t EvictIdleColumnsForHeadroom(size_t target_bytes) const {
    return ReclaimFromState(*columnar_cache_, target_bytes,
                            /*try_lock_only=*/false);
  }
  [[nodiscard]] size_t CachedColumnCountForTest() const {
    std::scoped_lock lock(columnar_cache_->mu);
    return columnar_cache_->columns.size();
  }
  bool ProjectionRejected(uint64_t generation, uint64_t limit,
                          const std::vector<uint8_t>& mask) const {
    std::scoped_lock lock(columnar_cache_->mu);
    return rejected_projection_generation_ == generation &&
           rejected_projection_limit_ == limit && rejected_projection_ == mask;
  }
  void RejectProjection(uint64_t generation, uint64_t limit,
                        const std::vector<uint8_t>& mask) {
    std::scoped_lock lock(columnar_cache_->mu);
    rejected_projection_generation_ = generation;
    rejected_projection_limit_ = limit;
    rejected_projection_ = mask;
  }
  [[nodiscard]] uint64_t LSTableCapacityRejectedGeneration() const {
    return lstable_capacity_rejected_generation_.load(
        std::memory_order_acquire);
  }
  void RejectLSTableCapacity(uint64_t generation) {
    lstable_capacity_rejected_generation_.store(generation,
                                                std::memory_order_release);
  }
  [[nodiscard]] std::shared_ptr<const void> GetBackingTlcsStoreRaw() const {
    std::scoped_lock lock(columnar_cache_->mu);
    return backing_tlcs_store_;
  }
  [[nodiscard]] std::shared_ptr<const void> GetCleanPageDirectoryRaw() const {
    std::scoped_lock lock(columnar_cache_->mu);
    return clean_page_directory_;
  }
  void SetCleanPageDirectoryRaw(std::shared_ptr<const void> dir) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      old = std::move(clean_page_directory_);
      clean_page_directory_ = std::move(dir);
    }
  }
  [[nodiscard]] std::shared_ptr<const void> GetChainOrdinalsRaw() const {
    std::scoped_lock lock(columnar_cache_->mu);
    return chain_ordinals_;
  }
  void SetChainOrdinalsRaw(std::shared_ptr<const void> ordinals) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      old = std::move(chain_ordinals_);
      chain_ordinals_ = std::move(ordinals);
    }
  }
  void SetBackingTLCSStoreRaw(std::shared_ptr<const void> store) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(columnar_cache_->mu);
      old = std::move(backing_tlcs_store_);
      backing_tlcs_store_ = std::move(store);
      rejected_projection_generation_ = 0;
      columnar_cache_->rejected_columns.clear();
      columnar_cache_->rejected_columns_generation = 0;
    }
    // Destroy the old TlcsFile outside the mutex so its budget return and
    // mmap unmap do not block a concurrent reclaim hook.
  }

  static constexpr size_t kMaxVectorDeltaEntries = 8192;

  void EnableVectorDeltaTracking() noexcept {
    has_vector_index_.store(true, std::memory_order_release);
  }
  [[nodiscard]] bool HasVectorIndex() const noexcept {
    return has_vector_index_.load(std::memory_order_acquire);
  }
  void RecordVectorDelta(uint64_t gen, page_id_t page_id, slot_t slot,
                         txn_id_t txn_id = 0) {
    std::scoped_lock lock(vector_index_mu_);
    if (vector_deltas_.size() >= kMaxVectorDeltaEntries) {
      vector_delta_overflow_gen_ =
          std::max(vector_delta_overflow_gen_, vector_deltas_.front().gen);
      vector_deltas_.pop_front();
    }
    vector_deltas_.push_back(VectorDeltaEntry{
        .gen = gen, .txn_id = txn_id, .page_id = page_id, .slot = slot});
  }
  // Collects all modified (page_id, slot) pairs with generation >= since_gen
  // (plus any recorded writes by viewer_txn_id when non-zero). Returns false
  // if the bounded delta log overflowed and the caller must fall back to a
  // full scan.
  [[nodiscard]] bool CollectVectorDeltas(
      uint64_t since_gen, std::vector<std::pair<page_id_t, slot_t>>* out,
      txn_id_t viewer_txn_id = 0) const {
    out->clear();
    if (since_gen == 0) {
      return false;
    }
    std::scoped_lock lock(vector_index_mu_);
    if (vector_delta_overflow_gen_ != 0 &&
        vector_delta_overflow_gen_ >= since_gen) {
      return false;
    }
    if (viewer_txn_id != 0 && vector_delta_overflow_gen_ != 0) {
      return false;
    }
    for (const VectorDeltaEntry& entry : vector_deltas_) {
      if (entry.gen >= since_gen ||
          (viewer_txn_id != 0 && entry.txn_id == viewer_txn_id)) {
        out->emplace_back(entry.page_id, entry.slot);
      }
    }
    return true;
  }

  [[nodiscard]] std::shared_ptr<const void> GetVectorIndexGraphRaw(
      const std::string& name, uint64_t* built_generation_out = nullptr) const {
    std::scoped_lock lock(vector_index_mu_);
    auto it = vector_index_graphs_.find(name);
    if (it == vector_index_graphs_.end()) {
      if (built_generation_out != nullptr) {
        *built_generation_out = 0;
      }
      return nullptr;
    }
    if (built_generation_out != nullptr) {
      *built_generation_out = it->second.built_generation;
    }
    return it->second.graph;
  }
  void SetVectorIndexGraphRaw(std::string name,
                              std::shared_ptr<const void> graph,
                              uint64_t built_generation = 0) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(vector_index_mu_);
      if (graph != nullptr) {
        has_vector_index_.store(true, std::memory_order_release);
        auto& slot = vector_index_graphs_[std::move(name)];
        old = std::move(slot.graph);
        slot.graph = std::move(graph);
        slot.built_generation = built_generation;
      } else {
        auto it = vector_index_graphs_.find(name);
        if (it != vector_index_graphs_.end()) {
          old = std::move(it->second.graph);
          vector_index_graphs_.erase(it);
        }
      }
    }
  }
  void RemoveVectorIndexGraph(const std::string& name,
                              bool has_remaining_vector_indexes) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(vector_index_mu_);
      auto it = vector_index_graphs_.find(name);
      if (it != vector_index_graphs_.end()) {
        old = std::move(it->second.graph);
        vector_index_graphs_.erase(it);
      }
      if (!has_remaining_vector_indexes && vector_index_graphs_.empty()) {
        has_vector_index_.store(false, std::memory_order_release);
        vector_deltas_.clear();
        vector_delta_overflow_gen_ = 0;
      }
    }
  }

  void SetSplitVectorPrefix(std::string prefix) {
    std::scoped_lock lock(vector_index_mu_);
    split_vector_prefix_ = std::move(prefix);
  }
  [[nodiscard]] std::string SplitVectorPrefix() const {
    std::scoped_lock lock(vector_index_mu_);
    return split_vector_prefix_;
  }
  void SetSplitVectorBuiltGen(uint64_t gen) noexcept {
    split_vector_built_gen_.store(gen, std::memory_order_release);
  }
  [[nodiscard]] uint64_t SplitVectorBuiltGen() const noexcept {
    return split_vector_built_gen_.load(std::memory_order_acquire);
  }
  [[nodiscard]] std::shared_ptr<const void> GetSplitVectorReaderRaw(
      uint32_t col) const {
    std::scoped_lock lock(vector_index_mu_);
    auto it = split_vector_readers_.find(col);
    return it == split_vector_readers_.end() ? nullptr : it->second;
  }
  void SetSplitVectorReaderRaw(uint32_t col,
                               std::shared_ptr<const void> reader) {
    std::shared_ptr<const void> old;
    {
      std::scoped_lock lock(vector_index_mu_);
      auto it = split_vector_readers_.find(col);
      if (!reader) {
        if (it != split_vector_readers_.end()) {
          old = std::move(it->second);
          split_vector_readers_.erase(it);
        }
        return;
      }
      if (it == split_vector_readers_.end()) {
        split_vector_readers_.emplace(col, std::move(reader));
      } else {
        old = std::move(it->second);
        it->second = std::move(reader);
      }
    }
  }

 private:
  static uint64_t NextGlobalColumnarTouch() noexcept {
    static std::atomic<uint64_t> global_clock{1};
    return global_clock.fetch_add(1, std::memory_order_relaxed);
  }
  void TouchColumnarCache() const noexcept {
    // Callers hold columnar_cache_->mu; advancing from a global clock
    // maintains strict LRU order both within one table and across tables in
    // ProcessMemoryBudget::InvokeReclaimHooks.
    const uint64_t tick = NextGlobalColumnarTouch();
    columnar_cache_->touch_clock = tick;
    columnar_cache_->recency->store(tick, std::memory_order_relaxed);
  }

  struct ColumnarCacheState {
    struct CachedColumnSlot {
      uint64_t generation{0};
      uint64_t last_used{0};
      size_t bytes{0};
      std::shared_ptr<const void> entry;
      std::shared_ptr<const std::atomic<size_t>> dynamic_bytes;
    };
    struct CachedViewSlot {
      uint64_t generation{0};
      uint64_t last_used{0};
      std::vector<uint32_t> projection;
      std::shared_ptr<const void> store;
    };

    ReclaimRecency recency{std::make_shared<std::atomic<uint64_t>>(0)};
    uint64_t touch_clock{1};  // guarded by mu
    mutable std::mutex mu;
    std::shared_ptr<const void> lstable_store;
    std::shared_ptr<const void> projected_lstable_store;
    uint64_t block_layout_generation{0};
    std::shared_ptr<const void> block_layout;
    std::unordered_map<uint32_t, CachedColumnSlot> columns;
    std::vector<CachedViewSlot> views;
    uint64_t rejected_columns_generation{0};
    std::unordered_set<uint32_t> rejected_columns;
  };

  static size_t ReclaimFromState(ColumnarCacheState& state, size_t target_bytes,
                                 bool try_lock_only) {
    if (target_bytes == 0) {
      return 0;
    }
    const size_t released_before =
        ProcessMemoryBudget::ThreadColumnarReleasedBytes();
    {
      // Phase 1: Drop idle legacy stores and assembled views outside lock so
      // cached column entries referenced only by views drop to use_count()
      // == 1.
      std::vector<std::shared_ptr<const void>> dropped_views;
      std::unique_lock<std::mutex> lk =
          try_lock_only
              ? std::unique_lock<std::mutex>(state.mu, std::try_to_lock)
              : std::unique_lock<std::mutex>(state.mu);
      if (!lk.owns_lock()) {
        return 0;
      }
      if (state.lstable_store && state.lstable_store.use_count() == 1) {
        dropped_views.push_back(std::move(state.lstable_store));
      }
      if (state.projected_lstable_store &&
          state.projected_lstable_store.use_count() == 1) {
        dropped_views.push_back(std::move(state.projected_lstable_store));
      }
      for (size_t i = 0; i < state.views.size();) {
        if (!state.views[i].store || state.views[i].store.use_count() == 1) {
          if (state.views[i].store) {
            dropped_views.push_back(std::move(state.views[i].store));
          }
          state.views[i] = std::move(state.views.back());
          state.views.pop_back();
        } else {
          ++i;
        }
      }
    }
    const size_t freed_phase1 =
        ProcessMemoryBudget::ThreadColumnarReleasedBytes() - released_before;
    if (freed_phase1 >= target_bytes) {
      return freed_phase1;
    }

    // Phase 2: Reclaim idle cached columns in LRU order until target_bytes.
    size_t planned_total = freed_phase1;
    while (true) {
      const size_t actual_freed =
          ProcessMemoryBudget::ThreadColumnarReleasedBytes() - released_before;
      if (actual_freed >= target_bytes ||
          (actual_freed == 0 && planned_total >= target_bytes)) {
        break;
      }
      const size_t need = actual_freed > 0 ? (target_bytes - actual_freed)
                                           : (target_bytes - planned_total);
      std::vector<std::shared_ptr<const void>> dropped_cols;
      {
        std::unique_lock<std::mutex> lk =
            try_lock_only
                ? std::unique_lock<std::mutex>(state.mu, std::try_to_lock)
                : std::unique_lock<std::mutex>(state.mu);
        if (!lk.owns_lock()) {
          break;
        }
        struct Candidate {
          uint32_t col;
          uint64_t last_used;
          size_t bytes;
        };
        std::vector<Candidate> candidates;
        candidates.reserve(state.columns.size());
        for (const auto& [col, slot] : state.columns) {
          if (!slot.entry || slot.entry.use_count() == 1) {
            const size_t entry_bytes =
                slot.bytes +
                (slot.dynamic_bytes
                     ? slot.dynamic_bytes->load(std::memory_order_relaxed)
                     : 0);
            candidates.push_back(Candidate{
                .col = col, .last_used = slot.last_used, .bytes = entry_bytes});
          }
        }
        if (candidates.empty()) {
          if (state.columns.empty() && state.views.empty() &&
              !state.lstable_store && !state.projected_lstable_store &&
              state.block_layout && state.block_layout.use_count() == 1) {
            dropped_cols.push_back(std::move(state.block_layout));
            state.block_layout_generation = 0;
          }
          break;
        }
        std::sort(candidates.begin(), candidates.end(),
                  [](const Candidate& a, const Candidate& b) {
                    return a.last_used < b.last_used;
                  });
        size_t batch_planned = 0;
        for (const Candidate& cand : candidates) {
          if (batch_planned >= need) {
            break;
          }
          auto it = state.columns.find(cand.col);
          if (it == state.columns.end()) {
            continue;
          }
          if (it->second.entry && it->second.entry.use_count() == 1) {
            dropped_cols.push_back(std::move(it->second.entry));
            batch_planned += cand.bytes;
            state.columns.erase(it);
          } else if (!it->second.entry) {
            state.columns.erase(it);
          }
        }
        if (state.columns.empty() && state.views.empty() &&
            !state.lstable_store && !state.projected_lstable_store &&
            state.block_layout && state.block_layout.use_count() == 1) {
          dropped_cols.push_back(std::move(state.block_layout));
          state.block_layout_generation = 0;
        }
        if (dropped_cols.empty()) {
          break;
        }
        planned_total += batch_planned;
      }
    }
    return ProcessMemoryBudget::ThreadColumnarReleasedBytes() - released_before;
  }

  static uint64_t NextLayoutGenerationSeed() noexcept {
    static std::atomic<uint64_t> seed = []() -> uint64_t {
      const uint64_t now = static_cast<uint64_t>(
          std::chrono::system_clock::now().time_since_epoch().count());
      const auto pid = static_cast<uint64_t>(platform::GetPid());
      uint64_t mixed = (now ^ SplitMix64(pid)) << 32;
      if (mixed == 0) {
        mixed = kLayoutGenerationStride;
      }
      return mixed | 1ULL;
    }();
    return seed.fetch_add(kLayoutGenerationStride, std::memory_order_acq_rel);
  }

  mutable std::mutex mutex_;
  std::condition_variable quiescent_;
  State state_{State::kLive};
  txn_id_t drop_owner_{0};
  size_t active_leases_{0};
  std::unordered_map<txn_id_t, size_t> owner_leases_;
  std::atomic<uint64_t> layout_generation_{NextLayoutGenerationSeed()};
  std::atomic<bool> rows_rewritten_in_place_{false};
  std::atomic<bool> tlcs_probed_{false};
  std::shared_ptr<ColumnarCacheState> columnar_cache_{
      std::make_shared<ColumnarCacheState>()};
  ScopedReclaimHook reclaim_hook_;
  uint64_t rejected_projection_generation_{0};
  uint64_t rejected_projection_limit_{0};
  std::vector<uint8_t> rejected_projection_;
  std::atomic<uint64_t> lstable_capacity_rejected_generation_{0};
  std::shared_ptr<const void> backing_tlcs_store_;
  std::shared_ptr<const void> clean_page_directory_;
  std::shared_ptr<const void> chain_ordinals_;
  struct VectorIndexGraphEntry {
    std::shared_ptr<const void> graph;
    uint64_t built_generation{0};
  };
  struct VectorDeltaEntry {
    uint64_t gen{0};
    txn_id_t txn_id{0};
    page_id_t page_id{0};
    slot_t slot{0};
  };

  mutable std::mutex vector_index_mu_;
  std::atomic<bool> has_vector_index_{false};
  std::unordered_map<std::string, VectorIndexGraphEntry> vector_index_graphs_;
  std::deque<VectorDeltaEntry> vector_deltas_;
  uint64_t vector_delta_overflow_gen_{0};
  std::string split_vector_prefix_;
  std::atomic<uint64_t> split_vector_built_gen_{0};
  std::unordered_map<uint32_t, std::shared_ptr<const void>>
      split_vector_readers_;
};

class TableLease {
 public:
  TableLease() = default;
  TableLease(const TableLease&) = delete;
  TableLease& operator=(const TableLease&) = delete;
  TableLease(TableLease&& other) noexcept
      : incarnation_(std::move(other.incarnation_)), owner_(other.owner_) {
    other.owner_ = static_cast<txn_id_t>(-1);
  }
  TableLease& operator=(TableLease&& other) noexcept {
    if (this != &other) {
      Release();
      incarnation_ = std::move(other.incarnation_);
      owner_ = other.owner_;
      other.owner_ = static_cast<txn_id_t>(-1);
    }
    return *this;
  }
  ~TableLease() { Release(); }

  void Release() {
    if (incarnation_ != nullptr) {
      incarnation_->Release(owner_);
      incarnation_.reset();
      owner_ = static_cast<txn_id_t>(-1);
    }
  }

  [[nodiscard]] bool Valid() const { return incarnation_ != nullptr; }

 private:
  friend class Table;
  TableLease(std::shared_ptr<TableIncarnation> incarnation, txn_id_t owner)
      : incarnation_(std::move(incarnation)), owner_(owner) {}

  std::shared_ptr<TableIncarnation> incarnation_;
  txn_id_t owner_{static_cast<txn_id_t>(-1)};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INCARNATION_HPP
