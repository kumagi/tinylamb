#ifndef TINYLAMB_INCARNATION_HPP
#define TINYLAMB_INCARNATION_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"

namespace tinylamb {

// Shared per-table state: drop/lease quiescence, layout generation, columnar
// cache & reclaim coordination, and vector index/delta metadata.
class TableIncarnation {
 public:
  enum class State : uint8_t { kLive, kDropPending, kRetired };
  using RawPtr = std::shared_ptr<const void>;

  static constexpr size_t kMaxVectorDeltaEntries = 8192;
  static constexpr uint64_t kAutoColumnarRowGroupThreshold = 16384;

  explicit TableIncarnation(uint64_t initial_layout_gen = 1)
      : layout_gen_(initial_layout_gen == 0 ? 1ULL : initial_layout_gen) {
    const uint64_t gen = layout_gen_.load(std::memory_order_relaxed);
    stats_anchors_[0] = StatsDeltaAnchor{
        .layout_gen = gen,
        .base_mutations = 0,
        .preimage_bound = 0,
    };
    stats_anchor_next_ = 1;
    std::weak_ptr<Cache> weak = cache_;
    reclaim_hook_ = ScopedReclaimHook(
        ReclaimStage::kColumnar,
        [weak = std::move(weak)](size_t target) {
          auto st = weak.lock();
          return st ? ReclaimFromState(*st, target, true) : size_t{0};
        },
        cache_->recency, cache_->reclaimable_bytes);
  }
  ~TableIncarnation() {
    cache_->reclaimable_bytes->store(0, std::memory_order_release);
    reclaim_hook_.Reset();
  }
  TableIncarnation(const TableIncarnation&) = delete;
  TableIncarnation& operator=(const TableIncarnation&) = delete;
  TableIncarnation(TableIncarnation&&) = delete;
  TableIncarnation& operator=(TableIncarnation&&) = delete;

  bool Acquire(txn_id_t owner) {
    std::scoped_lock lock(mu_);
    if (state_ != State::kLive) {
      return false;
    }
    ++owner_leases_[owner];
    ++active_leases_;
    return true;
  }

  void Release(txn_id_t owner) {
    std::scoped_lock lock(mu_);
    auto it = owner_leases_.find(owner);
    if (active_leases_ == 0 || it == owner_leases_.end()) {
      return;
    }
    --active_leases_;
    if (--it->second == 0) {
      owner_leases_.erase(it);
    }
    if (active_leases_ == 0) {
      quiescent_.notify_all();
    }
  }

  [[nodiscard]] bool IsLive() const {
    std::scoped_lock lock(mu_);
    return state_ == State::kLive;
  }
  [[nodiscard]] bool IsLiveOrDroppedBy(txn_id_t owner) const {
    std::scoped_lock lock(mu_);
    return state_ == State::kLive || (owner != 0 && drop_owner_ == owner);
  }

  bool BeginDrop(txn_id_t owner = 0) {
    std::scoped_lock lock(mu_);
    if (state_ != State::kLive) {
      return false;
    }
    state_ = State::kDropPending;
    drop_owner_ = owner;
    return true;
  }

  bool WaitForQuiescence(txn_id_t owner, bool non_blocking = false) {
    std::unique_lock lock(mu_);
    if (owner_leases_.contains(owner)) {
      return false;
    }
    if (non_blocking) {
      return active_leases_ == 0;
    }
    using Clock = std::chrono::steady_clock;
    static const auto timeout = QuiescenceTimeout<Clock>();
    const auto now = Clock::now();
    const auto deadline = now > Clock::time_point::max() - timeout
                              ? Clock::time_point::max()
                              : now + timeout;
    return quiescent_.wait_until(lock, deadline,
                                 [&] { return active_leases_ == 0; });
  }

  void CommitDrop() {
    bool retired = false;
    {
      std::scoped_lock lock(mu_);
      if (state_ == State::kDropPending) {
        state_ = State::kRetired;
      }
      retired = (state_ == State::kRetired);
      quiescent_.notify_all();
    }
    if (retired) {
      DropColumnarCaches();
    }
  }

  // Drops cached columnar images/directories outside locks.
  void DropColumnarCaches() {
    std::vector<RawPtr> dropped;
    auto push = [&](RawPtr& p) {
      if (p) {
        dropped.push_back(std::move(p));
      }
    };
    {
      std::scoped_lock lock(cache_->mu);
      for (RawPtr* p :
           {&cache_->lstable, &cache_->proj_lstable, &cache_->layout,
            &clean_page_dir_, &chain_ordinals_, &backing_tlcs_}) {
        push(*p);
      }
      cache_->layout_gen = 0;
      cache_->lstable_bytes = 0;
      cache_->proj_lstable_bytes = 0;
      for (auto& v : cache_->views) {
        push(v.store);
      }
      cache_->views.clear();
      ClearMapEntriesLocked(cache_->cols, dropped,
                            [](auto& s) -> RawPtr& { return s.entry; });
      cache_->rej_cols.clear();
      cache_->rej_gen = 0;
      UpdateReclaimableBytesLocked(*cache_);
    }
    {
      std::scoped_lock lock(vec_mu_);
      ClearMapEntriesLocked(vec_graphs_, dropped,
                            [](auto& e) -> RawPtr& { return e.graph; });
      vec_deltas_.clear();
      vec_overflow_gen_ = 0;
      ClearMapEntriesLocked(split_vec_readers_, dropped,
                            [](RawPtr& r) -> RawPtr& { return r; });
    }
  }

  void AbortDrop() {
    std::scoped_lock lock(mu_);
    if (state_ == State::kDropPending) {
      state_ = State::kLive;
      drop_owner_ = 0;
    }
    quiescent_.notify_all();
  }

  [[nodiscard]] static uint64_t NextRecencyTick() noexcept {
    return RecencyClock().fetch_add(1, std::memory_order_relaxed) + 1;
  }
  static void TouchRecency(std::atomic<uint64_t>& slot) noexcept {
    auto& clock = RecencyClock();
    const uint64_t now = clock.load(std::memory_order_relaxed);
    if (slot.load(std::memory_order_relaxed) == now) {
      return;
    }
    const uint64_t next = clock.fetch_add(1, std::memory_order_relaxed) + 1;
    slot.store(next, std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t Id() const noexcept { return id_; }
  [[nodiscard]] uint64_t LayoutGeneration() const noexcept {
    return layout_gen_.load(std::memory_order_acquire);
  }
  void BumpLayoutGeneration() noexcept {
    layout_gen_.fetch_add(1, std::memory_order_acq_rel);
  }
  [[nodiscard]] bool RowsRewrittenInPlace() const noexcept {
    return rewritten_in_place_.load(std::memory_order_acquire);
  }
  void AddPendingColumnarRows(uint64_t count) noexcept {
    if (count > 0) {
      pending_columnar_rows_.fetch_add(count, std::memory_order_relaxed);
    }
  }
  [[nodiscard]] uint64_t PendingColumnarRows() const noexcept {
    return pending_columnar_rows_.load(std::memory_order_relaxed);
  }
  void ResetPendingColumnarRows() noexcept {
    pending_columnar_rows_.store(0, std::memory_order_relaxed);
  }
  void LatchRowRewrite() noexcept {
    rewritten_in_place_.store(true, std::memory_order_release);
  }
  void RecordRowMutationStart(bool rewrites_in_place) noexcept {
    layout_gen_.fetch_add(1, std::memory_order_acq_rel);
    const uint64_t cur_m =
        cumulative_mutations_.load(std::memory_order_relaxed);
    if (cur_m != std::numeric_limits<uint64_t>::max()) {
      cumulative_mutations_.fetch_add(1, std::memory_order_acq_rel);
    }
    if (rewrites_in_place) {
      rewritten_in_place_.store(true, std::memory_order_release);
      const uint64_t cur_r =
          cumulative_rewrites_.load(std::memory_order_relaxed);
      if (cur_r != std::numeric_limits<uint64_t>::max()) {
        cumulative_rewrites_.fetch_add(1, std::memory_order_acq_rel);
      }
    }
  }
  // Registers `txn_id` as an active uncommitted writer on this table. Returns
  // true iff `txn_id` was newly registered so the caller installs one finish
  // hook calling FinishWriterTxn(txn_id). `txn_id == 0` marks an untracked
  // writer so Minkowski delta anchors fail closed.
  [[nodiscard]] bool RegisterWriterTxn(txn_id_t txn_id) {
    if (txn_id == 0) {
      has_untracked_writer_.store(true, std::memory_order_release);
      return false;
    }
    if (fast_writer_txn_.load(std::memory_order_acquire) == txn_id) {
      return false;
    }
    std::scoped_lock lock(delta_mu_);
    if (!active_writers_.insert(txn_id).second) {
      return false;
    }
    active_writer_count_.fetch_add(1, std::memory_order_release);
    fast_writer_txn_.store(active_writers_.size() == 1 ? txn_id : txn_id_t{0},
                           std::memory_order_release);
    return true;
  }
  void FinishWriterTxn(txn_id_t txn_id) noexcept {
    if (txn_id == 0) {
      return;
    }
    std::scoped_lock lock(delta_mu_);
    if (active_writers_.erase(txn_id) == 0) {
      return;
    }
    active_writer_count_.fetch_sub(1, std::memory_order_release);
    const txn_id_t next_fast =
        active_writers_.size() == 1 ? *active_writers_.begin() : txn_id_t{0};
    fast_writer_txn_.store(next_fast, std::memory_order_release);
  }
  [[nodiscard]] bool HasOtherActiveWriters(
      txn_id_t self_txn_id) const noexcept {
    if (has_untracked_writer_.load(std::memory_order_acquire)) {
      return true;
    }
    std::scoped_lock lock(delta_mu_);
    if (active_writers_.empty()) {
      return false;
    }
    return !(active_writers_.size() == 1 && self_txn_id != 0 &&
             active_writers_.contains(self_txn_id));
  }
  [[nodiscard]] uint64_t CumulativeMutations() const noexcept {
    return cumulative_mutations_.load(std::memory_order_acquire);
  }
  [[nodiscard]] uint64_t CumulativeRewrites() const noexcept {
    return cumulative_rewrites_.load(std::memory_order_acquire);
  }
  void RecordAnalyzedStatsBaseline(uint64_t layout_gen, uint64_t base_mutations,
                                   uint64_t preimage_bound) noexcept {
    if (layout_gen == 0 ||
        base_mutations == std::numeric_limits<uint64_t>::max() ||
        preimage_bound == std::numeric_limits<uint64_t>::max()) {
      return;
    }
    std::scoped_lock lock(delta_mu_);
    for (StatsDeltaAnchor& a : stats_anchors_) {
      if (a.layout_gen == layout_gen) {
        a.base_mutations = std::min(a.base_mutations, base_mutations);
        a.preimage_bound = std::max(a.preimage_bound, preimage_bound);
        return;
      }
    }
    stats_anchors_[stats_anchor_next_ % stats_anchors_.size()] =
        StatsDeltaAnchor{.layout_gen = layout_gen,
                         .base_mutations = base_mutations,
                         .preimage_bound = preimage_bound};
    ++stats_anchor_next_;
  }
  void AliasAnalyzedStatsBaseline(uint64_t from_gen, uint64_t to_gen) noexcept {
    if (from_gen == 0 || to_gen == 0 || from_gen == to_gen) {
      return;
    }
    std::scoped_lock lock(delta_mu_);
    const StatsDeltaAnchor* src = nullptr;
    for (const StatsDeltaAnchor& a : stats_anchors_) {
      if (a.layout_gen == from_gen) {
        src = &a;
        break;
      }
    }
    if (src == nullptr) {
      return;
    }
    const uint64_t base_m = src->base_mutations;
    const uint64_t pre_b = src->preimage_bound;
    for (StatsDeltaAnchor& a : stats_anchors_) {
      if (a.layout_gen == to_gen) {
        a.base_mutations = std::min(a.base_mutations, base_m);
        a.preimage_bound = std::max(a.preimage_bound, pre_b);
        return;
      }
    }
    stats_anchors_[stats_anchor_next_ % stats_anchors_.size()] =
        StatsDeltaAnchor{.layout_gen = to_gen,
                         .base_mutations = base_m,
                         .preimage_bound = pre_b};
    ++stats_anchor_next_;
  }
  // Returns a sound upper bound on cumulative unanalyzed additive degree
  // perturbations (inserts + in-place rewrites + historical MVCC pre-images)
  // relative to exact stats measured at `stats_layout_gen`, or std::nullopt
  // (fail closed) whenever mutations are untracked or unbounded.
  [[nodiscard]] std::optional<uint64_t> UnanalyzedMutationUpperBound(
      uint64_t stats_layout_gen) const noexcept {
    if (stats_layout_gen == 0 ||
        has_untracked_writer_.load(std::memory_order_acquire)) {
      return std::nullopt;
    }
    if (stats_layout_gen == layout_gen_.load(std::memory_order_acquire) &&
        !rewritten_in_place_.load(std::memory_order_acquire) &&
        active_writer_count_.load(std::memory_order_acquire) == 0) {
      return uint64_t{0};
    }
    std::scoped_lock lock(delta_mu_);
    const StatsDeltaAnchor* match = nullptr;
    for (const StatsDeltaAnchor& a : stats_anchors_) {
      if (a.layout_gen == stats_layout_gen) {
        match = &a;
        break;
      }
    }
    if (match == nullptr) {
      return std::nullopt;
    }
    const uint64_t cur_m =
        cumulative_mutations_.load(std::memory_order_acquire);
    if (cur_m == std::numeric_limits<uint64_t>::max() ||
        cur_m < match->base_mutations) {
      return std::nullopt;
    }
    const uint64_t since = cur_m - match->base_mutations;
    if (since > std::numeric_limits<uint64_t>::max() - match->preimage_bound) {
      return std::nullopt;
    }
    const uint64_t total = since + match->preimage_bound;
    if (total == std::numeric_limits<uint64_t>::max()) {
      return std::nullopt;
    }
    return total;
  }
  [[nodiscard]] bool TlcsProbed() const noexcept {
    return tlcs_probed_.load(std::memory_order_acquire);
  }
  void MarkTlcsProbed() noexcept {
    tlcs_probed_.store(true, std::memory_order_release);
  }
  void ClearTlcsProbed() noexcept {
    tlcs_probed_.store(false, std::memory_order_release);
  }

  [[nodiscard]] RawPtr GetLSTableStoreRaw() const {
    std::scoped_lock lock(cache_->mu);
    if (cache_->lstable) {
      TouchCache();
    }
    return cache_->lstable;
  }
  void SetLSTableStoreRaw(RawPtr store, size_t bytes = 0) {
    RawPtr old;
    std::scoped_lock lock(cache_->mu);
    old = std::move(cache_->lstable);
    cache_->lstable = std::move(store);
    cache_->lstable_bytes = cache_->lstable ? bytes : 0;
    TouchCache();
    UpdateReclaimableBytesLocked(*cache_);
  }
  [[nodiscard]] RawPtr GetProjectedLSTableStoreRaw() const {
    std::scoped_lock lock(cache_->mu);
    if (cache_->proj_lstable) {
      TouchCache();
      return cache_->proj_lstable;
    }
    const Cache::ViewSlot* best = nullptr;
    for (const auto& v : cache_->views) {
      if (v.store && (best == nullptr || v.last_used > best->last_used)) {
        best = &v;
      }
    }
    if (best != nullptr) {
      TouchCache();
    }
    return best != nullptr ? best->store : nullptr;
  }
  void SetProjectedLSTableStoreRaw(RawPtr store, size_t bytes = 0) {
    std::vector<RawPtr> dropped;
    std::scoped_lock lock(cache_->mu);
    if (cache_->proj_lstable) {
      dropped.push_back(std::move(cache_->proj_lstable));
    }
    PruneViewsLocked(*cache_, dropped, [](const auto&) { return true; });
    cache_->proj_lstable = std::move(store);
    cache_->proj_lstable_bytes = cache_->proj_lstable ? bytes : 0;
    TouchCache();
    UpdateReclaimableBytesLocked(*cache_);
  }
  [[nodiscard]] RawPtr GetCachedColumnRaw(uint32_t col, uint64_t gen) const {
    std::scoped_lock lock(cache_->mu);
    auto it = cache_->cols.find(col);
    if (it == cache_->cols.end() || it->second.gen != gen ||
        !it->second.entry) {
      return nullptr;
    }
    TouchCache();
    it->second.last_used = cache_->clock;
    return it->second.entry;
  }
  void PutCachedColumnRaw(
      uint32_t col, uint64_t gen, size_t bytes, RawPtr entry,
      std::shared_ptr<const std::atomic<size_t>> dynamic_bytes = nullptr) {
    RawPtr old;
    std::scoped_lock lock(cache_->mu);
    TouchCache();
    if (!entry) {
      EraseMapSlotLocked(cache_->cols, col, old,
                         [](auto& s) -> RawPtr& { return s.entry; });
      UpdateReclaimableBytesLocked(*cache_);
      return;
    }
    auto& slot = cache_->cols[col];
    old = std::move(slot.entry);
    slot = {.gen = gen,
            .last_used = cache_->clock,
            .bytes = bytes,
            .entry = std::move(entry),
            .dyn_bytes = dynamic_bytes != nullptr ? std::move(dynamic_bytes)
                                                  : std::move(slot.dyn_bytes)};
    UpdateReclaimableBytesLocked(*cache_);
  }
  [[nodiscard]] RawPtr GetCachedViewRaw(
      uint64_t gen, const std::vector<uint32_t>& projection) const {
    std::scoped_lock lock(cache_->mu);
    for (auto& v : cache_->views) {
      if (v.gen == gen && v.proj == projection && v.store) {
        TouchCache();
        v.last_used = cache_->clock;
        TouchProjectionLocked(gen, projection, v.last_used);
        return v.store;
      }
    }
    return nullptr;
  }
  void PutCachedViewRaw(uint64_t gen, std::vector<uint32_t> projection,
                        RawPtr store, size_t bytes = 0) {
    static constexpr size_t kMaxCachedViews = 16;
    std::vector<RawPtr> dropped;
    std::scoped_lock lock(cache_->mu);
    if (cache_->proj_lstable) {
      dropped.push_back(std::move(cache_->proj_lstable));
      cache_->proj_lstable_bytes = 0;
    }
    PruneViewsLocked(*cache_, dropped, [&](const auto& v) {
      return v.gen != gen || v.proj == projection || !v.store;
    });
    if (!store) {
      UpdateReclaimableBytesLocked(*cache_);
      return;
    }
    TouchCache();
    const uint64_t tick = cache_->clock;
    TouchProjectionLocked(gen, projection, tick);
    if (cache_->views.size() >= kMaxCachedViews) {
      auto lru = std::min_element(cache_->views.begin(), cache_->views.end(),
                                  [](const auto& a, const auto& b) {
                                    return a.last_used < b.last_used;
                                  });
      if (lru->store) {
        dropped.push_back(std::move(lru->store));
      }
      *lru = std::move(cache_->views.back());
      cache_->views.pop_back();
    }
    cache_->views.push_back(
        {gen, tick, std::move(projection), std::move(store), bytes});
    UpdateReclaimableBytesLocked(*cache_);
  }
  [[nodiscard]] RawPtr GetBlockLayoutRaw(uint64_t gen) const {
    std::scoped_lock lock(cache_->mu);
    return cache_->layout_gen == gen ? cache_->layout : nullptr;
  }
  void PutBlockLayoutRaw(uint64_t gen, RawPtr layout) {
    RawPtr old;
    std::scoped_lock lock(cache_->mu);
    old = std::move(cache_->layout);
    cache_->layout_gen = gen;
    cache_->layout = std::move(layout);
  }
  [[nodiscard]] bool ColumnRejected(uint32_t col, uint64_t gen) const {
    std::scoped_lock lock(cache_->mu);
    return cache_->rej_gen == gen && cache_->rej_cols.contains(col);
  }
  void RejectColumn(uint32_t col, uint64_t gen) {
    std::scoped_lock lock(cache_->mu);
    if (cache_->rej_gen != gen) {
      cache_->rej_cols.clear();
      cache_->rej_gen = gen;
    }
    cache_->rej_cols.insert(col);
  }
  size_t EvictIdleColumnsForHeadroom(size_t target_bytes) const {
    return ReclaimFromState(*cache_, target_bytes, false);
  }
  [[nodiscard]] size_t CachedColumnCountForTest() const {
    std::scoped_lock lock(cache_->mu);
    return cache_->cols.size();
  }
  [[nodiscard]] bool ProjectionRejected(
      uint64_t gen, uint64_t limit, const std::vector<uint8_t>& mask) const {
    std::scoped_lock lock(cache_->mu);
    return rej_proj_gen_ == gen && rej_proj_limit_ == limit &&
           rej_proj_ == mask;
  }
  void RejectProjection(uint64_t gen, uint64_t limit,
                        const std::vector<uint8_t>& mask) {
    std::scoped_lock lock(cache_->mu);
    rej_proj_gen_ = gen;
    rej_proj_limit_ = limit;
    rej_proj_ = mask;
  }
  [[nodiscard]] uint64_t LSTableCapacityRejectedGeneration() const {
    return cap_rej_gen_.load(std::memory_order_acquire);
  }
  void RejectLSTableCapacity(uint64_t gen) {
    cap_rej_gen_.store(gen, std::memory_order_release);
  }
  [[nodiscard]] RawPtr GetBackingTlcsStoreRaw() const {
    return GetSlot(backing_tlcs_);
  }
  [[nodiscard]] RawPtr GetCleanPageDirectoryRaw() const {
    return GetSlot(clean_page_dir_);
  }
  void SetCleanPageDirectoryRaw(RawPtr dir) {
    SwapSlot(clean_page_dir_, std::move(dir));
  }
  [[nodiscard]] RawPtr GetChainOrdinalsRaw() const {
    return GetSlot(chain_ordinals_);
  }
  void SetChainOrdinalsRaw(RawPtr ordinals) {
    SwapSlot(chain_ordinals_, std::move(ordinals));
  }
  void SetBackingTLCSStoreRaw(RawPtr store) {
    RawPtr old;
    std::scoped_lock lock(cache_->mu);
    old = std::move(backing_tlcs_);
    backing_tlcs_ = std::move(store);
    rej_proj_gen_ = 0;
    cache_->rej_cols.clear();
    cache_->rej_gen = 0;
  }

  void EnableVectorDeltaTracking() noexcept {
    has_vec_idx_.store(true, std::memory_order_release);
  }
  [[nodiscard]] bool HasVectorIndex() const noexcept {
    return has_vec_idx_.load(std::memory_order_acquire);
  }
  void RecordVectorDelta(uint64_t gen, page_id_t page_id, slot_t slot,
                         txn_id_t txn_id = 0) {
    std::scoped_lock lock(vec_mu_);
    if (vec_deltas_.size() >= kMaxVectorDeltaEntries) {
      vec_overflow_gen_ = std::max(vec_overflow_gen_, vec_deltas_.front().gen);
      vec_deltas_.pop_front();
    }
    vec_deltas_.push_back({gen, txn_id, page_id, slot});
  }
  [[nodiscard]] bool CollectVectorDeltas(
      uint64_t since_gen, std::vector<std::pair<page_id_t, slot_t>>* out,
      txn_id_t viewer_txn_id = 0) const {
    out->clear();
    if (since_gen == 0) {
      return false;
    }
    std::scoped_lock lock(vec_mu_);
    if (vec_overflow_gen_ != 0 &&
        (vec_overflow_gen_ >= since_gen || viewer_txn_id != 0)) {
      return false;
    }
    for (const VectorDeltaEntry& e : vec_deltas_) {
      if (e.gen >= since_gen ||
          (viewer_txn_id != 0 && e.txn_id == viewer_txn_id)) {
        out->emplace_back(e.page_id, e.slot);
      }
    }
    return true;
  }

  [[nodiscard]] RawPtr GetVectorIndexGraphRaw(
      const std::string& name, uint64_t* built_generation_out = nullptr) const {
    std::scoped_lock lock(vec_mu_);
    auto it = vec_graphs_.find(name);
    const bool found = (it != vec_graphs_.end());
    if (built_generation_out != nullptr) {
      *built_generation_out = found ? it->second.built_gen : 0;
    }
    return found ? it->second.graph : nullptr;
  }
  void SetVectorIndexGraphRaw(std::string name, RawPtr graph,
                              uint64_t built_generation = 0) {
    RawPtr old;
    std::scoped_lock lock(vec_mu_);
    if (graph != nullptr) {
      has_vec_idx_.store(true, std::memory_order_release);
      auto& slot = vec_graphs_[std::move(name)];
      old = std::move(slot.graph);
      slot.graph = std::move(graph);
      slot.built_gen = built_generation;
    } else {
      EraseMapSlotLocked(vec_graphs_, name, old,
                         [](auto& e) -> RawPtr& { return e.graph; });
    }
  }
  void RemoveVectorIndexGraph(const std::string& name,
                              bool has_remaining_vector_indexes) {
    RawPtr old;
    std::scoped_lock lock(vec_mu_);
    EraseMapSlotLocked(vec_graphs_, name, old,
                       [](auto& e) -> RawPtr& { return e.graph; });
    if (!has_remaining_vector_indexes && vec_graphs_.empty()) {
      has_vec_idx_.store(false, std::memory_order_release);
      vec_deltas_.clear();
      vec_overflow_gen_ = 0;
    }
  }

  void SetSplitVectorPrefix(std::string prefix) {
    std::scoped_lock lock(vec_mu_);
    split_vec_prefix_ = std::move(prefix);
  }
  [[nodiscard]] std::string SplitVectorPrefix() const {
    std::scoped_lock lock(vec_mu_);
    return split_vec_prefix_;
  }
  void SetSplitVectorBuiltGen(uint64_t gen) noexcept {
    split_vec_built_gen_.store(gen, std::memory_order_release);
  }
  [[nodiscard]] uint64_t SplitVectorBuiltGen() const noexcept {
    return split_vec_built_gen_.load(std::memory_order_acquire);
  }
  [[nodiscard]] RawPtr GetSplitVectorReaderRaw(uint32_t col) const {
    std::scoped_lock lock(vec_mu_);
    auto it = split_vec_readers_.find(col);
    return it == split_vec_readers_.end() ? nullptr : it->second;
  }
  void SetSplitVectorReaderRaw(uint32_t col, RawPtr reader) {
    RawPtr old;
    std::scoped_lock lock(vec_mu_);
    if (!reader) {
      EraseMapSlotLocked(split_vec_readers_, col, old,
                         [](RawPtr& p) -> RawPtr& { return p; });
      return;
    }
    RawPtr& slot = split_vec_readers_[col];
    old = std::move(slot);
    slot = std::move(reader);
  }

 private:
  struct Cache {
    struct ColSlot {
      uint64_t gen{0};
      uint64_t last_used{0};
      size_t bytes{0};
      RawPtr entry;
      std::shared_ptr<const std::atomic<size_t>> dyn_bytes;
    };
    struct ViewSlot {
      uint64_t gen{0};
      uint64_t last_used{0};
      std::vector<uint32_t> proj;
      RawPtr store;
      size_t bytes{0};
    };
    ReclaimRecency recency{std::make_shared<std::atomic<uint64_t>>(0)};
    std::shared_ptr<std::atomic<size_t>> reclaimable_bytes{
        std::make_shared<std::atomic<size_t>>(0)};
    uint64_t clock{1};
    mutable std::mutex mu;
    RawPtr lstable;
    size_t lstable_bytes{0};
    RawPtr proj_lstable;
    size_t proj_lstable_bytes{0};
    uint64_t layout_gen{0};
    RawPtr layout;
    std::unordered_map<uint32_t, ColSlot> cols;
    std::vector<ViewSlot> views;
    uint64_t rej_gen{0};
    std::unordered_set<uint32_t> rej_cols;
  };

  static void UpdateReclaimableBytesLocked(const Cache& st) noexcept {
    auto sat_add = [](size_t a, size_t b) noexcept -> size_t {
      return a > std::numeric_limits<size_t>::max() - b
                 ? std::numeric_limits<size_t>::max()
                 : a + b;
    };
    size_t total = sat_add(st.lstable_bytes, st.proj_lstable_bytes);
    for (const auto& v : st.views) {
      total = sat_add(total, v.bytes);
    }
    for (const auto& [col, s] : st.cols) {
      total = sat_add(total, s.bytes);
      if (s.dyn_bytes != nullptr) {
        total = sat_add(total, s.dyn_bytes->load(std::memory_order_relaxed));
      }
    }
    st.reclaimable_bytes->store(total, std::memory_order_release);
  }

  template <typename Map, typename GetPtr>
  static void ClearMapEntriesLocked(Map& m, std::vector<RawPtr>& dropped,
                                    GetPtr&& ptr_of) {
    for (auto& [k, v] : m) {
      if (RawPtr& p = ptr_of(v)) {
        dropped.push_back(std::move(p));
      }
    }
    m.clear();
  }

  template <typename Map, typename Key, typename GetPtr>
  static void EraseMapSlotLocked(Map& m, const Key& k, RawPtr& old,
                                 GetPtr&& ptr_of) {
    if (auto it = m.find(k); it != m.end()) {
      old = std::move(ptr_of(it->second));
      m.erase(it);
    }
  }

  template <typename Clock>
  static typename Clock::duration QuiescenceTimeout() {
    using Ms = std::chrono::milliseconds;
    constexpr auto kDefault =
        std::chrono::duration_cast<typename Clock::duration>(Ms(60000));
    constexpr auto kMaxMs = static_cast<unsigned long long>(
        std::chrono::duration_cast<Ms>(Clock::duration::max()).count());
    const char* env = platform::GetEnv("TINYLAMB_DDL_QUIESCENCE_TIMEOUT_MS");
    auto sv = env != nullptr ? TrimAsciiWhitespace(env) : std::string_view{};
    if (!sv.empty() && sv.front() == '+') {
      sv.remove_prefix(1);
    }
    unsigned long long ms = 0;
    const auto [ptr, ec] =
        std::from_chars(sv.data(), sv.data() + sv.size(), ms);
    return (!sv.empty() && ec == std::errc{} && ptr == sv.data() + sv.size() &&
            ms <= kMaxMs)
               ? std::chrono::duration_cast<typename Clock::duration>(Ms(ms))
               : kDefault;
  }

  RawPtr GetSlot(const RawPtr& slot) const {
    std::scoped_lock lock(cache_->mu);
    return slot;
  }
  void SwapSlot(RawPtr& slot, RawPtr next, bool touch = false) {
    RawPtr old;
    std::scoped_lock lock(cache_->mu);
    old = std::move(slot);
    slot = std::move(next);
    if (touch) {
      TouchCache();
    }
  }
  template <typename Pred>
  static void PruneViewsLocked(Cache& st, std::vector<RawPtr>& dropped,
                               Pred&& pred) {
    for (size_t i = 0; i < st.views.size();) {
      if (pred(st.views[i])) {
        if (st.views[i].store) {
          dropped.push_back(std::move(st.views[i].store));
        }
        st.views[i] = std::move(st.views.back());
        st.views.pop_back();
      } else {
        ++i;
      }
    }
  }
  static void DropIdleLayoutLocked(Cache& st, std::vector<RawPtr>& dropped) {
    if (st.cols.empty() && st.views.empty() && !st.lstable &&
        !st.proj_lstable && st.layout && st.layout.use_count() == 1) {
      dropped.push_back(std::move(st.layout));
      st.layout_gen = 0;
    }
  }

  struct alignas(64) RecencyClockLine {
    std::atomic<uint64_t> tick{1};
  };
  [[nodiscard]] static std::atomic<uint64_t>& RecencyClock() noexcept {
    static RecencyClockLine global_clock;
    return global_clock.tick;
  }

  void TouchCache() const noexcept {
    TouchRecency(*cache_->recency);
    ++cache_->clock;
  }
  void TouchProjectionLocked(uint64_t gen, const std::vector<uint32_t>& proj,
                             uint64_t tick) const noexcept {
    if (proj.empty()) {
      for (auto& [c, s] : cache_->cols) {
        if (s.gen == gen) {
          s.last_used = tick;
        }
      }
      return;
    }
    for (uint32_t c : proj) {
      if (auto it = cache_->cols.find(c);
          it != cache_->cols.end() && it->second.gen == gen) {
        it->second.last_used = tick;
      }
    }
  }

  static size_t ReclaimFromState(Cache& st, size_t target, bool try_only) {
    if (target == 0) {
      return 0;
    }
    using Budget = ProcessMemoryBudget;
    const size_t before = Budget::ThreadColumnarReleasedBytes();
    auto lock_st = [&] {
      return try_only ? std::unique_lock<std::mutex>(st.mu, std::try_to_lock)
                      : std::unique_lock<std::mutex>(st.mu);
    };
    {
      std::vector<RawPtr> dropped;
      auto lk = lock_st();
      if (!lk.owns_lock()) {
        return 0;
      }
      if (st.lstable && st.lstable.use_count() == 1) {
        dropped.push_back(std::move(st.lstable));
        st.lstable_bytes = 0;
      }
      if (st.proj_lstable && st.proj_lstable.use_count() == 1) {
        dropped.push_back(std::move(st.proj_lstable));
        st.proj_lstable_bytes = 0;
      }
      PruneViewsLocked(st, dropped, [](const auto& v) {
        return !v.store || v.store.use_count() == 1;
      });
      UpdateReclaimableBytesLocked(st);
    }
    size_t planned = Budget::ThreadColumnarReleasedBytes() - before;
    while (planned < target) {
      const size_t actual = Budget::ThreadColumnarReleasedBytes() - before;
      if (actual >= target || (actual == 0 && planned >= target)) {
        break;
      }
      const size_t need = actual > 0 ? (target - actual) : (target - planned);
      std::vector<RawPtr> dropped;
      auto lk = lock_st();
      if (!lk.owns_lock()) {
        break;
      }
      struct Cand {
        uint32_t col;
        uint64_t used;
        size_t bytes;
      };
      std::vector<Cand> cands;
      cands.reserve(st.cols.size());
      for (const auto& [col, s] : st.cols) {
        if (!s.entry || s.entry.use_count() == 1) {
          const size_t dyn =
              s.dyn_bytes ? s.dyn_bytes->load(std::memory_order_relaxed) : 0;
          cands.push_back({col, s.last_used, s.bytes + dyn});
        }
      }
      if (cands.empty()) {
        DropIdleLayoutLocked(st, dropped);
        break;
      }
      std::sort(cands.begin(), cands.end(),
                [](const auto& a, const auto& b) { return a.used < b.used; });
      size_t batch = 0;
      auto erase_slot = [&](auto it) {
        if (it->second.entry && it->second.entry.use_count() == 1) {
          dropped.push_back(std::move(it->second.entry));
          st.cols.erase(it);
          return true;
        }
        if (!it->second.entry) {
          st.cols.erase(it);
        }
        return false;
      };
      for (const Cand& c : cands) {
        if (batch >= need) {
          break;
        }
        if (auto it = st.cols.find(c.col);
            it != st.cols.end() && erase_slot(it)) {
          batch += c.bytes;
        }
      }
      DropIdleLayoutLocked(st, dropped);
      UpdateReclaimableBytesLocked(st);
      if (dropped.empty()) {
        break;
      }
      planned += batch;
    }
    return Budget::ThreadColumnarReleasedBytes() - before;
  }

  [[nodiscard]] static uint64_t NextIncarnationId() noexcept {
    static std::atomic<uint64_t> next_id{1};
    return next_id.fetch_add(1, std::memory_order_relaxed);
  }

  const uint64_t id_{NextIncarnationId()};
  mutable std::mutex mu_;
  std::condition_variable quiescent_;
  State state_{State::kLive};
  txn_id_t drop_owner_{0};
  size_t active_leases_{0};
  std::unordered_map<txn_id_t, size_t> owner_leases_;
  std::atomic<uint64_t> layout_gen_{1};
  std::atomic<bool> rewritten_in_place_{false};
  std::atomic<uint64_t> cumulative_mutations_{0};
  std::atomic<uint64_t> cumulative_rewrites_{0};
  std::atomic<uint64_t> active_writer_count_{0};
  std::atomic<txn_id_t> fast_writer_txn_{0};
  std::atomic<bool> has_untracked_writer_{false};
  struct StatsDeltaAnchor {
    uint64_t layout_gen{0};
    uint64_t base_mutations{0};
    uint64_t preimage_bound{0};
  };
  mutable std::mutex delta_mu_;
  std::unordered_set<txn_id_t> active_writers_;
  std::array<StatsDeltaAnchor, 8> stats_anchors_{};
  size_t stats_anchor_next_{0};
  std::atomic<uint64_t> pending_columnar_rows_{0};
  std::atomic<bool> tlcs_probed_{false};
  std::shared_ptr<Cache> cache_{std::make_shared<Cache>()};
  ScopedReclaimHook reclaim_hook_;
  uint64_t rej_proj_gen_{0};
  uint64_t rej_proj_limit_{0};
  std::vector<uint8_t> rej_proj_;
  std::atomic<uint64_t> cap_rej_gen_{0};
  RawPtr backing_tlcs_;
  RawPtr clean_page_dir_;
  RawPtr chain_ordinals_;

  struct VectorIndexGraphEntry {
    RawPtr graph;
    uint64_t built_gen{0};
  };
  struct VectorDeltaEntry {
    uint64_t gen{0};
    txn_id_t txn_id{0};
    page_id_t page_id{0};
    slot_t slot{0};
  };

  mutable std::mutex vec_mu_;
  std::atomic<bool> has_vec_idx_{false};
  std::unordered_map<std::string, VectorIndexGraphEntry> vec_graphs_;
  std::deque<VectorDeltaEntry> vec_deltas_;
  uint64_t vec_overflow_gen_{0};
  std::string split_vec_prefix_;
  std::atomic<uint64_t> split_vec_built_gen_{0};
  std::unordered_map<uint32_t, RawPtr> split_vec_readers_;
};

class TableLease {
 public:
  static constexpr txn_id_t kInvalidOwner = static_cast<txn_id_t>(-1);

  TableLease() = default;
  TableLease(const TableLease&) = delete;
  TableLease& operator=(const TableLease&) = delete;
  TableLease(TableLease&& o) noexcept { *this = std::move(o); }
  TableLease& operator=(TableLease&& o) noexcept {
    if (this != &o) {
      Release();
      inc_ = std::move(o.inc_);
      owner_ = std::exchange(o.owner_, kInvalidOwner);
    }
    return *this;
  }
  ~TableLease() { Release(); }

  void Release() {
    if (inc_ != nullptr) {
      inc_->Release(owner_);
      inc_.reset();
      owner_ = kInvalidOwner;
    }
  }
  [[nodiscard]] bool Valid() const { return inc_ != nullptr; }

 private:
  friend class Table;
  TableLease(std::shared_ptr<TableIncarnation> inc, txn_id_t owner)
      : inc_(std::move(inc)), owner_(owner) {}

  std::shared_ptr<TableIncarnation> inc_;
  txn_id_t owner_{kInvalidOwner};
};

// Process-wide monotonic dictionary identity counter (0 reserved for
// unidentified/ephemeral dictionaries). Lives in common/ so storage (TlcsFile,
// LSTableStore) and execution layers share one non-colliding ID space without
// violating the layer DAG.
[[nodiscard]] inline uint64_t NextDictionaryId() noexcept {
  static std::atomic<uint64_t> next_id{1};
  return next_id.fetch_add(1, std::memory_order_relaxed);
}

}  // namespace tinylamb
#endif  // TINYLAMB_INCARNATION_HPP
