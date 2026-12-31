/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/spill/spill_store.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <utility>

#include "common/container_util.hpp"
#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"

namespace tinylamb {
namespace {

constexpr size_t kBlk = SpillStore::kBlockSize;
constexpr uint32_t kMaxU32 = std::numeric_limits<uint32_t>::max();
constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();

using Clock = std::chrono::steady_clock;

uint64_t IoElapsedNs(Clock::time_point start) noexcept {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start)
          .count());
}

constexpr int64_t BlockOffset(uint64_t block, size_t intra = 0) noexcept {
  return static_cast<int64_t>((block * kBlk) + intra);
}

constexpr uint64_t CeilBlocks(uint64_t bytes) noexcept {
  return bytes == 0 ? 0 : (((bytes - 1) / kBlk) + 1);
}

constexpr uint64_t BlockFloor(uint64_t bytes) noexcept {
  return (bytes / kBlk) * kBlk;
}

Status InvalidArg(const char* msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}
Status NotFound() {
  return StatusError(StatusCode::kNotExists, "spill segment not found");
}
Status TempLimitExceeded() {
  return StatusError(StatusCode::kNoSpace,
                     "spill store temporary space limit exceeded");
}
Status MemExceeded(const char* msg) {
  return StatusError(StatusCode::kMemoryLimitExceeded, msg);
}

void AdviseBlockRun(int fd, uint32_t start, uint64_t count,
                    std::atomic<uint64_t>& counter,
                    bool sync_writeback) noexcept {
  const int64_t off = BlockOffset(start);
  const int64_t len = BlockOffset(count);
  counter.fetch_add(count, std::memory_order_relaxed);
  if (fd >= 0 && off >= 0 && len > 0) {
    if (sync_writeback) {
      platform::SyncFileRangeWrite(fd, off, len);
    }
    platform::AdviseDontNeed(fd, off, len);
  }
}

template <typename Fn>
void ForEachContiguousRun(const uint32_t* blocks, size_t count, Fn&& fn) {
  for (size_t i = 0; i < count;) {
    const uint32_t start = blocks[i];
    uint32_t len = 1;
    while (i + len < count && len < kMaxU32 &&
           static_cast<uint64_t>(start) + len == blocks[i + len]) {
      ++len;
    }
    if (!fn(start, len)) {
      break;
    }
    i += len;
  }
}

struct IoRun {
  uint32_t start_block{0};
  uint32_t num_blocks{0};
  uint32_t completed_blocks{0};
  size_t offset_in_first_block{0};
  size_t total_len{0};
  size_t buf_offset{0};
};

void AppendIoRun(std::vector<IoRun>& plan, uint32_t blk, size_t off_in_blk,
                 size_t len, size_t buf_off) {
  const uint32_t done = (off_in_blk + len == kBlk) ? 1U : 0U;
  if (!plan.empty()) {
    IoRun& back = plan.back();
    if (off_in_blk == 0 && back.completed_blocks == back.num_blocks &&
        static_cast<uint64_t>(back.start_block) + back.num_blocks == blk &&
        back.num_blocks < SpillStore::kMaxCoalesceBlocks &&
        back.buf_offset + back.total_len == buf_off) {
      back.total_len += len;
      ++back.num_blocks;
      back.completed_blocks += done;
      return;
    }
  }
  plan.push_back({blk, 1U, done, off_in_blk, len, buf_off});
}

void UpdateAtomicMax(std::atomic<uint64_t>& target, uint64_t value) noexcept {
  uint64_t cur = target.load(std::memory_order_relaxed);
  while (value > cur &&
         !target.compare_exchange_weak(cur, value, std::memory_order_relaxed,
                                       std::memory_order_relaxed)) {
  }
}

Status ErrnoToSpillStatus(int err, const char* context) {
#ifdef EDQUOT
  const bool no_space = (err == ENOSPC || err == EDQUOT);
#else
  const bool no_space = (err == ENOSPC);
#endif
  if (no_space) {
    return StatusError(StatusCode::kNoSpace,
                       std::string(context) + ": no temporary space available");
  }
  return StatusError(StatusCode::kIOError,
                     std::string(context) + ": errno=" + std::to_string(err));
}

std::filesystem::path ResolveTempDir(const SpillStoreOptions& options) {
  // T2066: an explicit temp_dir is honored verbatim ("" means cwd).
  if (options.temp_dir_set) {
    return options.temp_dir.empty() ? std::filesystem::path(".")
                                    : options.temp_dir;
  }
  if (!options.temp_dir.empty()) {
    return options.temp_dir;
  }
  // Check TINYLAMB_TEMP_DIR directly without create_directories().
  if (const char* env = platform::GetEnv("TINYLAMB_TEMP_DIR");
      env != nullptr && env[0] != '\0') {
    return {env};
  }
  return ProcessMemoryBudget::ResolveTempDirectory();
}

template <typename StoreT>
struct PinnedSpillStore {
  std::shared_ptr<const SpillStore::LifetimeAnchor> anchor;
  std::shared_lock<std::shared_mutex> lock;
  StoreT* store{nullptr};
  explicit operator bool() const noexcept { return store != nullptr; }
};

template <typename StoreT>
PinnedSpillStore<StoreT> PinSpillStore(
    StoreT* store, const SpillStore::LifetimeTokenHandle& tok) {
  auto anchor = store != nullptr ? tok.lock() : nullptr;
  if (!anchor) {
    return {};
  }
  std::shared_lock<std::shared_mutex> lock(anchor->mu);
  return anchor->store == store
             ? PinnedSpillStore<StoreT>{std::move(anchor), std::move(lock),
                                        store}
             : PinnedSpillStore<StoreT>{};
}

}  // namespace

SpillStore::SpillStore(SpillStoreOptions options)
    : options_(std::move(options)),
      stripe_count_(
          std::clamp<size_t>(options_.stripe_count, 1, kMaxStripeCount)),
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      stripes_(std::make_unique<Stripe[]>(stripe_count_)) {
  alive_anchor_->store = this;
}

SpillStore::~SpillStore() {
  if (alive_anchor_) {
    std::unique_lock anchor_lk(alive_anchor_->mu);
    alive_anchor_->store = nullptr;
  }
  alive_anchor_.reset();
  for (size_t i = 0; i < stripe_count_; ++i) {
    Stripe& stripe = stripes_[i];
    std::unique_lock lk(stripe.mu);
    stripe.destroying = true;
    stripe.reads_done_cv.wait(lk, [&stripe] {
      return stripe.active_reads_total == 0 && stripe.active_writes_total == 0;
    });
    stripe.segments.clear();
    std::vector<FreeExtent>().swap(stripe.free_extents);
    stripe.free_block_count = stripe.active_blocks = stripe.leaked_blocks = 0;
    stripe.live_segments = stripe.physical_file_bytes = 0;
    platform::ReleaseFile(std::exchange(stripe.fd, -1));
  }
  total_accounted_blocks_.store(0, std::memory_order_relaxed);
  total_physical_bytes_.store(0, std::memory_order_relaxed);
  if (const uint64_t rem =
          global_temp_reserved_bytes_.exchange(0, std::memory_order_acq_rel);
      rem > 0) {
    ProcessMemoryBudget::Global().ReleaseTempBytes(static_cast<size_t>(rem));
  }
}

void SpillStore::DropSegmentIfAlive(SpillStore* store,
                                    const LifetimeTokenHandle& token,
                                    SpillSegmentId id) noexcept {
  if (id == kInvalidSpillSegmentId) {
    return;
  }
  if (auto pinned = PinSpillStore(store, token)) {
    pinned.store->DropSegment(id);
  }
}

size_t SpillStore::EffectiveTempLimitBytes() const noexcept {
  if (options_.temp_limit_bytes > 0) {
    return options_.temp_limit_bytes;
  }
  return options_.use_global_temp_limit
             ? ProcessMemoryBudget::Global().TempLimitBytes()
             : 0;
}

SpillStore::SegmentState* SpillStore::FindLiveSegmentLocked(
    Stripe& stripe, SpillSegmentId id) noexcept {
  const auto it = stripe.segments.find(id);
  return (it == stripe.segments.end() || it->second.pending_drop) ? nullptr
                                                                  : &it->second;
}

void SpillStore::MarkDroppedLocked(Stripe& stripe, SegmentState& seg) noexcept {
  if (!seg.pending_drop) {
    ++stripe.segments_dropped;
    if (stripe.live_segments > 0) {
      --stripe.live_segments;
    }
    seg.pending_drop = true;
  }
}

void SpillStore::NotifyIfDrainedLocked(Stripe& stripe) noexcept {
  if (stripe.active_reads_total == 0 && stripe.active_writes_total == 0 &&
      stripe.destroying) {
    stripe.reads_done_cv.notify_all();
  }
}

Status SpillStore::EnsureFileOpenLocked(Stripe& stripe) {
  if (stripe.fd >= 0) {
    return Status::kSuccess;
  }
  stripe.fd = platform::OpenUnlinkedTempFile(ResolveTempDir(options_));
  return stripe.fd < 0
             ? ErrnoToSpillStatus(errno, "failed to open spill temp file")
             : Status::kSuccess;
}

void SpillStore::ReleaseAccountedBlocks(uint64_t blocks) const noexcept {
  if (blocks == 0) {
    return;
  }
  total_accounted_blocks_.fetch_sub(blocks, std::memory_order_acq_rel);
  if (!options_.use_global_temp_limit) {
    return;
  }
  const uint64_t bytes = blocks * kBlockSize;
  uint64_t cur = global_temp_reserved_bytes_.load(std::memory_order_relaxed);
  while (cur > 0) {
    const uint64_t release = std::min(cur, bytes);
    if (global_temp_reserved_bytes_.compare_exchange_weak(
            cur, cur - release, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      ProcessMemoryBudget::Global().ReleaseTempBytes(
          static_cast<size_t>(release));
      return;
    }
  }
}

Status SpillStore::ReserveAccountedBlocks(size_t needed,
                                          uint64_t limit_blocks) {
  if (needed == 0) {
    return Status::kSuccess;
  }
  uint64_t cur = total_accounted_blocks_.load(std::memory_order_relaxed);
  for (;;) {
    if (limit_blocks > 0 &&
        (cur > limit_blocks || needed > limit_blocks - cur)) {
      return TempLimitExceeded();
    }
    if (total_accounted_blocks_.compare_exchange_weak(
            cur, cur + needed, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      break;
    }
  }
  if (options_.use_global_temp_limit) {
    const size_t needed_bytes = needed * kBlockSize;
    const size_t raw = ProcessMemoryBudget::Global().TempLimitBytes();
    const uint64_t lim_blocks = CeilBlocks(raw);
    const size_t global_limit =
        lim_blocks > (kMaxSize / kBlockSize)
            ? kMaxSize
            : static_cast<size_t>(lim_blocks) * kBlockSize;
    if (!ProcessMemoryBudget::Global().TryReserveTempBytes(needed_bytes,
                                                           global_limit)) {
      total_accounted_blocks_.fetch_sub(needed, std::memory_order_acq_rel);
      return TempLimitExceeded();
    }
    global_temp_reserved_bytes_.fetch_add(needed_bytes,
                                          std::memory_order_relaxed);
  }
  UpdateAtomicMax(peak_active_bytes_, (cur + needed) * kBlockSize);
  return Status::kSuccess;
}

void SpillStore::ReturnBlocksLocked(
    Stripe& stripe, const std::vector<uint32_t>& blocks) const noexcept {
  if (blocks.empty()) {
    return;
  }
  auto& exts = stripe.free_extents;
  size_t returned = 0;
  // Keep `free_extents` sorted strictly ascending and coalesced with neighbors.
  ForEachContiguousRun(
      blocks.data(), blocks.size(), [&](uint32_t start, uint32_t len) {
        const uint64_t end = static_cast<uint64_t>(start) + len;
        const auto it = std::lower_bound(
            exts.begin(), exts.end(), start,
            [](const FreeExtent& e, uint32_t s) { return e.start < s; });
        const bool merge_l = it != exts.begin() &&
                             static_cast<uint64_t>(std::prev(it)->start) +
                                     std::prev(it)->count ==
                                 start &&
                             std::prev(it)->count <= kMaxU32 - len;
        const bool merge_r =
            it != exts.end() && end == it->start && it->count <= kMaxU32 - len;
        if (merge_l) {
          const auto left = std::prev(it);
          left->count += len;
          if (merge_r && it->count <= kMaxU32 - left->count) {
            left->count += it->count;
            exts.erase(it);
          }
        } else if (merge_r) {
          it->start = start;
          it->count += len;
        } else {
          // noexcept cleanup: on OOM, count remaining blocks in
          // `leaked_blocks`.
          try {
            exts.insert(it, FreeExtent{.start = start, .count = len});
          } catch (const std::bad_alloc&) {
            return false;
          }
        }
        returned += len;
        return true;
      });
  stripe.free_block_count += returned;
  stripe.leaked_blocks += blocks.size() - returned;
  stripe.active_blocks = stripe.active_blocks > blocks.size()
                             ? stripe.active_blocks - blocks.size()
                             : 0;
  ReleaseAccountedBlocks(returned);
}

void SpillStore::MaybeTruncateWhenEmptyLocked(Stripe& stripe) const noexcept {
  if (stripe.active_blocks != 0 || stripe.fd < 0 ||
      platform::Truncate(stripe.fd, 0) != 0) {
    return;
  }
  const uint64_t freed_leaked = std::exchange(stripe.leaked_blocks, 0);
  std::vector<FreeExtent>().swap(stripe.free_extents);
  stripe.free_block_count = 0;
  stripe.next_block_index = 0;
  if (const uint64_t phys = std::exchange(stripe.physical_file_bytes, 0);
      phys > 0) {
    total_physical_bytes_.fetch_sub(phys, std::memory_order_relaxed);
  }
  ReleaseAccountedBlocks(freed_leaked);
}

void SpillStore::RecordStripePhysicalExtentLocked(
    Stripe& stripe, uint64_t written_extent) noexcept {
  if (written_extent > stripe.physical_file_bytes) {
    const uint64_t delta = written_extent - stripe.physical_file_bytes;
    stripe.physical_file_bytes = written_extent;
    UpdateAtomicMax(
        peak_physical_file_bytes_,
        total_physical_bytes_.fetch_add(delta, std::memory_order_relaxed) +
            delta);
  }
}

void SpillStore::ReclaimIfDrainedLocked(Stripe& stripe,
                                        SegmentMap::iterator& it,
                                        bool erase) const noexcept {
  SegmentState& seg = it->second;
  if (seg.pending_drop && !seg.write_in_progress && seg.active_reads == 0) {
    ReturnBlocksLocked(stripe, seg.blocks);
    it = stripe.segments.erase(it);
    if (!erase) {
      return;
    }
  } else if (erase) {
    ++it;
  }
}

void SpillStore::FinishSegmentIoLocked(Stripe& stripe, SpillSegmentId id,
                                       bool is_write,
                                       bool force_truncate) const noexcept {
  const size_t before = stripe.segments.size();
  if (auto it = stripe.segments.find(id); it != stripe.segments.end()) {
    SegmentState& seg = it->second;
    if (is_write) {
      seg.write_in_progress = false;
    } else {
      --seg.active_reads;
    }
    ReclaimIfDrainedLocked(stripe, it, false);
  }
  if (stripe.segments.size() != before || force_truncate) {
    MaybeTruncateWhenEmptyLocked(stripe);
  }
  --(is_write ? stripe.active_writes_total : stripe.active_reads_total);
  NotifyIfDrainedLocked(stripe);
}

void SpillStore::ReleaseReadPin(Stripe& stripe,
                                SpillSegmentId id) const noexcept {
  std::scoped_lock lk(stripe.mu);
  FinishSegmentIoLocked(stripe, id, /*is_write=*/false,
                        /*force_truncate=*/false);
}

StatusOr<SpillSegmentId> SpillStore::AllocateSegment() {
  SpillSegmentId id = next_segment_id_.load(std::memory_order_relaxed);
  do {
    if (id == kInvalidSpillSegmentId) {
      return StatusError(StatusCode::kNoSpace,
                         "spill segment id space exhausted");
    }
  } while (!next_segment_id_.compare_exchange_weak(
      id, id + 1, std::memory_order_relaxed, std::memory_order_relaxed));
  Stripe& stripe = StripeFor(id);
  std::scoped_lock lk(stripe.mu);
  try {
    if (!stripe.segments.emplace(id, SegmentState{}).second) {
      return StatusError(StatusCode::kCorrupt,
                         "spill segment id already in use");
    }
  } catch (const std::bad_alloc&) {
    return MemExceeded("spill segment metadata allocation failed");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kNoSpace,
                       "spill segment table exceeded maximum capacity");
  }
  ++stripe.segments_created;
  ++stripe.live_segments;
  return id;
}

void SpillStore::DropSegment(SpillSegmentId id) noexcept {
  if (id == kInvalidSpillSegmentId) {
    return;
  }
  Stripe& stripe = StripeFor(id);
  std::scoped_lock lk(stripe.mu);
  auto it = stripe.segments.find(id);
  if (it == stripe.segments.end() || it->second.pending_drop) {
    return;
  }
  MarkDroppedLocked(stripe, it->second);
  const size_t before = stripe.segments.size();
  ReclaimIfDrainedLocked(stripe, it, false);
  if (stripe.segments.size() != before) {
    MaybeTruncateWhenEmptyLocked(stripe);
  }
}

Status SpillStore::Append(SpillSegmentId id, const void* data, size_t len) {
  if (id == kInvalidSpillSegmentId) {
    return InvalidArg("invalid spill segment id");
  }
  if (len != 0 && data == nullptr) {
    return InvalidArg("null buffer in SpillStore::Append");
  }
  Stripe& stripe = StripeFor(id);
  int fd = -1;
  std::vector<uint32_t> newly_reserved;
  std::vector<IoRun> plan;
  {
    std::scoped_lock lk(stripe.mu);
    SegmentState* seg = FindLiveSegmentLocked(stripe, id);
    if (seg == nullptr) {
      return NotFound();
    }
    if (len == 0) {
      return Status::kSuccess;
    }
    if (seg->write_in_progress) {
      return StatusError(StatusCode::kConflicts,
                         "concurrent Append on the same spill segment");
    }
    const uint64_t allocated =
        static_cast<uint64_t>(seg->blocks.size()) * kBlockSize;
    if (seg->logical_bytes > allocated ||
        allocated - seg->logical_bytes >= kBlockSize) {
      return StatusError(StatusCode::kCorrupt,
                         "spill segment block accounting mismatch");
    }
    const auto intra = static_cast<size_t>(seg->logical_bytes % kBlockSize);
    const auto tail_free = static_cast<size_t>(allocated - seg->logical_bytes);
    const auto needed =
        static_cast<size_t>(CeilBlocks(len > tail_free ? len - tail_free : 0));
    const uint64_t limit_blocks = CeilBlocks(EffectiveTempLimitBytes());
    if (limit_blocks > 0) {
      // Fast pre-check before opening a backing fd or allocating vectors.
      const uint64_t cur =
          total_accounted_blocks_.load(std::memory_order_acquire);
      if (cur > limit_blocks || needed > limit_blocks - cur) {
        return TempLimitExceeded();
      }
    }
    // Only blocks not satisfied by free_extents advance next_block_index.
    const auto reusable = static_cast<size_t>(
        std::min<uint64_t>(needed, stripe.free_block_count));
    if (needed - reusable > kMaxU32 - stripe.next_block_index) {
      return StatusError(StatusCode::kNoSpace,
                         "spill store maximum addressable blocks reached");
    }
    if (needed > kMaxSize / kBlockSize ||
        needed > seg->blocks.max_size() - seg->blocks.size()) {
      return StatusError(StatusCode::kTooBigData,
                         "spill store append plan is too large");
    }
    RETURN_IF_FAIL(EnsureFileOpenLocked(stripe));
    fd = stripe.fd;
    // Pre-allocate before mutating block ledgers so OOM cannot leak blocks or
    // leave write_in_progress stuck true.
    try {
      newly_reserved.reserve(needed);
      plan.reserve(needed + 1);
      ReserveGeometric(seg->blocks, needed);
    } catch (const std::bad_alloc&) {
      return MemExceeded("spill store append plan allocation failed");
    }
    RETURN_IF_FAIL(ReserveAccountedBlocks(needed, limit_blocks));

    size_t to_alloc = needed;
    while (to_alloc > 0 && !stripe.free_extents.empty()) {
      FreeExtent& ext = stripe.free_extents.back();
      const auto take =
          static_cast<uint32_t>(std::min<uint64_t>(to_alloc, ext.count));
      for (uint32_t k = 0; k < take; ++k) {
        newly_reserved.push_back(ext.start + k);
      }
      ext.start += take;
      ext.count -= take;
      stripe.free_block_count -= take;
      stripe.blocks_reused += take;
      to_alloc -= take;
      if (ext.count == 0) {
        stripe.free_extents.pop_back();
      }
    }
    while (to_alloc-- > 0) {
      newly_reserved.push_back(stripe.next_block_index++);
    }
    stripe.active_blocks += needed;
    seg->write_in_progress = true;
    ++stripe.active_writes_total;

    size_t src_off = 0;
    if (tail_free > 0) {
      const size_t take = std::min(len, tail_free);
      AppendIoRun(plan, seg->blocks.back(), intra, take, 0);
      src_off += take;
    }
    for (const uint32_t blk : newly_reserved) {
      const size_t take = std::min(kBlockSize, len - src_off);
      AppendIoRun(plan, blk, 0, take, src_off);
      src_off += take;
    }
  }

  // Run coalesced Pwrite I/O outside `stripe.mu`.
  Status io_status = Status::kSuccess;
  uint64_t written_extent = 0;
  uint64_t write_ns = 0;
  const auto* bytes = static_cast<const uint8_t*>(data);
  try {
    for (const IoRun& run : plan) {
      // T37: consume once per physical Pwrite, not before validation.
      if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
        io_status = StatusError(StatusCode::kIOError,
                                "injected spill I/O failure during write");
        break;
      }
      const int64_t file_off =
          BlockOffset(run.start_block, run.offset_in_first_block);
      size_t written = 0;
      physical_write_ops_.fetch_add(1, std::memory_order_relaxed);
      const auto start = Clock::now();
      const int rc = platform::PwriteAll(fd, bytes + run.buf_offset,
                                         run.total_len, file_off, &written);
      if (rc == 0) write_ns += IoElapsedNs(start);
      if (written != 0) {
        written_extent =
            std::max(written_extent, static_cast<uint64_t>(file_off) + written);
      }
      if (rc != 0) {
        io_status = ErrnoToSpillStatus(errno, "spill write failed");
        break;
      }
    }
  } catch (...) {
    io_status = StatusFromCurrentException("exception during spill write");
  }

  bool check_write_advise = false;
  {
    std::scoped_lock lk(stripe.mu);
    RecordStripePhysicalExtentLocked(stripe, written_extent);
    SegmentState* seg = io_status == Status::kSuccess
                            ? FindLiveSegmentLocked(stripe, id)
                            : nullptr;
    bool oom = false;
    if (seg != nullptr) {
      try {
        ReserveGeometric(seg->blocks, newly_reserved.size());
        seg->blocks.insert(seg->blocks.end(), newly_reserved.begin(),
                           newly_reserved.end());
      } catch (const std::bad_alloc&) {
        oom = true;
        seg = nullptr;
      }
    }
    if (seg == nullptr) {
      ReturnBlocksLocked(stripe, newly_reserved);
      FinishSegmentIoLocked(stripe, id, /*is_write=*/true,
                            /*force_truncate=*/true);
      if (oom) {
        return MemExceeded("out of memory recording spill blocks");
      }
      return io_status == Status::kSuccess
                 ? StatusError(StatusCode::kNotExists,
                               "spill segment dropped concurrently")
                 : io_status;
    }
    seg->logical_bytes += len;
    if (platform::kSupportsAdviseDontNeed) {
      const auto completed =
          static_cast<size_t>(seg->logical_bytes / kBlockSize);
      check_write_advise =
          completed >= seg->write_advised_blocks &&
          completed - seg->write_advised_blocks >= kWriteAdviseWindowBlocks;
    }
    seg->write_in_progress = false;
    --stripe.active_writes_total;
    NotifyIfDrainedLocked(stripe);
  }
  bytes_written_.fetch_add(len, std::memory_order_relaxed);
  ProcessMemoryBudget::Global().RecordSpillBytes(len, write_ns);
  // Coalesce write-path writeback/eviction to kWriteAdviseWindowBlocks and
  // gate on memory pressure outside stripe.mu (no /proc sampling under lock).
  if (check_write_advise &&
      ProcessMemoryBudget::Global().UnderMemoryPressure()) {
    AdviseSegmentBlocks(
        id, /*up_to_offset=*/std::numeric_limits<uint64_t>::max(),
        /*min_blocks=*/kWriteAdviseWindowBlocks, /*write_path=*/true,
        /*sync_writeback=*/true);
  }
  return Status::kSuccess;
}

Status SpillStore::Read(SpillSegmentId id, uint64_t offset, void* dst,
                        size_t len) const {
  if (id == kInvalidSpillSegmentId) {
    return InvalidArg("invalid spill segment id");
  }
  if (len != 0 && dst == nullptr) {
    return InvalidArg("null destination in SpillStore::Read");
  }
  Stripe& stripe = StripeFor(id);
  int fd = -1;
  std::vector<IoRun> plan;
  {
    std::scoped_lock lk(stripe.mu);
    SegmentState* seg = FindLiveSegmentLocked(stripe, id);
    if (seg == nullptr) {
      return NotFound();
    }
    if (len == 0) {
      return offset > seg->logical_bytes
                 ? InvalidArg("spill read offset past EOF")
                 : Status::kSuccess;
    }
    if (offset > seg->logical_bytes || len > seg->logical_bytes - offset) {
      return InvalidArg("spill read range exceeds segment size");
    }
    fd = stripe.fd;
    if (fd < 0) {
      return StatusError(StatusCode::kCorrupt,
                         "non-empty spill segment has no backing fd");
    }
    try {
      for (size_t dst_off = 0; dst_off < len;) {
        const uint64_t pos = offset + dst_off;
        const auto blk_idx = static_cast<size_t>(pos / kBlockSize);
        const auto intra = static_cast<size_t>(pos % kBlockSize);
        if (blk_idx >= seg->blocks.size()) {
          return StatusError(StatusCode::kCorrupt,
                             "spill segment block index out of range");
        }
        const size_t take = std::min(len - dst_off, kBlockSize - intra);
        AppendIoRun(plan, seg->blocks[blk_idx], intra, take, dst_off);
        dst_off += take;
      }
    } catch (const std::bad_alloc&) {
      return MemExceeded("out of memory building spill read plan");
    } catch (const std::length_error&) {
      return MemExceeded("spill read plan exceeds capacity");
    }
    // Pin blocks against DropSegment/Clear reuse and truncation while unlocked.
    ++seg->active_reads;
    ++stripe.active_reads_total;
  }

  ScopeExit unpin([&] { ReleaseReadPin(stripe, id); });
  auto* out = static_cast<uint8_t*>(dst);
  uint64_t read_ns = 0;
  try {
    for (const IoRun& run : plan) {
      // T37: consume once per physical Pread, mirroring Append.
      if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
        return StatusError(StatusCode::kIOError,
                           "injected spill I/O failure during read");
      }
      const int64_t file_off =
          BlockOffset(run.start_block, run.offset_in_first_block);
      physical_read_ops_.fetch_add(1, std::memory_order_relaxed);
      const auto start = Clock::now();
      const int rc =
          platform::PreadAll(fd, out + run.buf_offset, run.total_len, file_off);
      if (rc == 0) read_ns += IoElapsedNs(start);
      if (rc > 0) {
        return StatusError(StatusCode::kCorrupt,
                           "unexpected EOF while reading spill segment");
      }
      if (rc < 0) {
        return ErrnoToSpillStatus(errno, "spill read failed");
      }
    }
  } catch (...) {
    return StatusFromCurrentException("exception during spill read");
  }
  bytes_read_.fetch_add(len, std::memory_order_relaxed);
  ProcessMemoryBudget::Global().RecordSpillRead(len, read_ns);
  return Status::kSuccess;
}

void SpillStore::AdviseSegmentBlocks(SpillSegmentId id, uint64_t up_to_offset,
                                     size_t min_blocks, bool write_path,
                                     bool sync_writeback) const {
  if (!platform::kSupportsAdviseDontNeed || id == kInvalidSpillSegmentId ||
      min_blocks == 0 || (!write_path && up_to_offset < kBlockSize)) {
    return;
  }
  Stripe& stripe = StripeFor(id);
  int fd = -1;
  std::array<uint32_t, kWriteAdviseWindowBlocks> stack_blocks{};
  std::vector<uint32_t> heap_blocks;
  size_t count = 0;
  const uint32_t* pending = nullptr;
  {
    std::scoped_lock lk(stripe.mu);
    SegmentState* seg =
        stripe.fd < 0 ? nullptr : FindLiveSegmentLocked(stripe, id);
    if (seg == nullptr) {
      return;
    }
    const uint64_t capped_offset =
        write_path ? seg->logical_bytes : up_to_offset;
    const auto completed = static_cast<size_t>(
        std::min<uint64_t>(capped_offset / kBlockSize, seg->blocks.size()));
    size_t& cursor =
        write_path ? seg->write_advised_blocks : seg->advised_blocks;
    if (completed <= cursor || completed - cursor < min_blocks) {
      return;
    }
    fd = stripe.fd;
    const auto begin = seg->blocks.begin() + static_cast<ptrdiff_t>(cursor);
    count = completed - cursor;
    if (count <= stack_blocks.size()) {
      std::copy_n(begin, count, stack_blocks.begin());
      pending = stack_blocks.data();
    } else {
      try {
        heap_blocks.assign(begin, begin + static_cast<ptrdiff_t>(count));
      } catch (const std::bad_alloc&) {
        return;
      } catch (const std::length_error&) {
        return;
      }
      pending = heap_blocks.data();
    }
    // Claim the range and pin blocks before unlocking so each block is advised
    // at most once per cursor and cannot be reused mid-syscall.
    cursor = completed;
    ++seg->active_reads;
    ++stripe.active_reads_total;
  }
  ScopeExit unpin([&] { ReleaseReadPin(stripe, id); });
  ForEachContiguousRun(pending, count, [&](uint32_t start, uint32_t len) {
    AdviseBlockRun(fd, start, len, advise_calls_, sync_writeback);
    return true;
  });
}

void SpillStore::ReleaseSegmentPageCache(SpillSegmentId id,
                                         uint64_t up_to_offset) const {
  if (!platform::kSupportsAdviseDontNeed || id == kInvalidSpillSegmentId ||
      up_to_offset < kBlockSize) {
    return;
  }
  AdviseSegmentBlocks(
      id, up_to_offset, /*min_blocks=*/1, /*write_path=*/false,
      /*sync_writeback=*/ProcessMemoryBudget::Global().UnderMemoryPressure());
}

StatusOr<uint64_t> SpillStore::SegmentSize(SpillSegmentId id) const {
  if (id == kInvalidSpillSegmentId) {
    return InvalidArg("invalid spill segment id");
  }
  Stripe& stripe = StripeFor(id);
  std::scoped_lock lk(stripe.mu);
  const SegmentState* seg = FindLiveSegmentLocked(stripe, id);
  if (seg == nullptr) {
    return NotFound();
  }
  return seg->logical_bytes;
}

void SpillStore::Clear() noexcept {
  for (size_t i = 0; i < stripe_count_; ++i) {
    Stripe& stripe = stripes_[i];
    std::scoped_lock lk(stripe.mu);
    for (auto it = stripe.segments.begin(); it != stripe.segments.end();) {
      MarkDroppedLocked(stripe, it->second);
      ReclaimIfDrainedLocked(stripe, it, true);
    }
    MaybeTruncateWhenEmptyLocked(stripe);
  }
}

SpillStoreStats SpillStore::Stats() const {
  SpillStoreStats stats{};
  stats.bytes_written = bytes_written_.load(std::memory_order_relaxed);
  stats.bytes_read = bytes_read_.load(std::memory_order_relaxed);
  for (size_t i = 0; i < stripe_count_; ++i) {
    const Stripe& stripe = stripes_[i];
    std::scoped_lock lk(stripe.mu);
    stats.current_active_bytes +=
        (stripe.active_blocks + stripe.leaked_blocks) * kBlockSize;
    stats.physical_file_bytes += stripe.physical_file_bytes;
    stats.segments_created += stripe.segments_created;
    stats.segments_dropped += stripe.segments_dropped;
    stats.live_segments += stripe.live_segments;
    stats.blocks_reused += stripe.blocks_reused;
    stats.open_fds += stripe.fd >= 0 ? 1 : 0;
  }
  stats.peak_active_bytes =
      std::max(peak_active_bytes_.load(std::memory_order_relaxed),
               stats.current_active_bytes);
  stats.peak_physical_file_bytes =
      std::max(peak_physical_file_bytes_.load(std::memory_order_relaxed),
               stats.physical_file_bytes);
  return stats;
}

// --- SpillSegmentWriter ---

SpillSegmentWriter::SpillSegmentWriter(SpillStore* store, size_t buffer_bytes)
    : store_(store),
      store_alive_(store != nullptr ? store->LifetimeToken()
                                    : SpillStore::LifetimeTokenHandle{}),
      buffer_capacity_(buffer_bytes) {}

SpillSegmentWriter::~SpillSegmentWriter() { Abort(); }

SpillSegmentWriter::SpillSegmentWriter(SpillSegmentWriter&& other) noexcept {
  *this = std::move(other);
}

SpillSegmentWriter& SpillSegmentWriter::operator=(
    SpillSegmentWriter&& other) noexcept {
  if (this != &other) {
    Abort();
    store_ = other.store_;
    store_alive_ = std::move(other.store_alive_);
    buffer_capacity_ = other.buffer_capacity_;
    id_ = std::exchange(other.id_, kInvalidSpillSegmentId);
    buffer_ = std::move(other.buffer_);
    bytes_written_ = std::exchange(other.bytes_written_, 0);
    finished_ = std::exchange(other.finished_, true);
  }
  return *this;
}

Status SpillSegmentWriter::EnsureOpenPinned(SpillStore& store) {
  if (id_ == kInvalidSpillSegmentId) {
    ASSIGN_OR_RETURN(SpillSegmentId, allocated, store.AllocateSegment());
    id_ = allocated;
    finished_ = false;
  }
  return Status::kSuccess;
}

Status SpillSegmentWriter::FlushPinned(SpillStore& store) {
  // `bytes_written_` counts persisted bytes only so BytesWritten() stays stable
  // across a failed flush + retry.
  RETURN_IF_FAIL(store.Append(id_, buffer_.data(), buffer_.size()));
  bytes_written_ += buffer_.size();
  buffer_.clear();
  return Status::kSuccess;
}

Status SpillSegmentWriter::EnsureOpen() {
  if (id_ != kInvalidSpillSegmentId) {
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  return pinned
             ? EnsureOpenPinned(*pinned.store)
             : InvalidArg("SpillSegmentWriter has null or expired SpillStore");
}

Status SpillSegmentWriter::Write(const void* data, size_t len) {
  if (finished_) {
    return InvalidArg("write to finished SpillSegmentWriter");
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return InvalidArg("write to expired SpillStore");
  }
  if (data == nullptr && len != 0) {
    return InvalidArg("null spill write buffer");
  }
  RETURN_IF_FAIL(EnsureOpenPinned(*pinned.store));
  const auto* src = static_cast<const uint8_t*>(data);
  size_t rem = len;
  while (rem > 0) {
    if (buffer_.empty() && rem >= buffer_capacity_) {
      RETURN_IF_FAIL(pinned.store->Append(id_, src, rem));
      bytes_written_ += rem;
      return Status::kSuccess;
    }
    const size_t take = std::min(rem, buffer_capacity_ - buffer_.size());
    try {
      buffer_.insert(buffer_.end(), src, src + take);
    } catch (const std::bad_alloc&) {
      return MemExceeded("spill write buffer allocation failed");
    }
    src += take;
    rem -= take;
    if (buffer_.size() == buffer_capacity_) {
      RETURN_IF_FAIL(FlushPinned(*pinned.store));
    }
  }
  return Status::kSuccess;
}

Status SpillSegmentWriter::Flush() {
  if (buffer_.empty() || id_ == kInvalidSpillSegmentId) {
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  return pinned ? FlushPinned(*pinned.store)
                : InvalidArg("flush to expired SpillStore");
}

StatusOr<SpillSegmentId> SpillSegmentWriter::Finish(bool keep_empty) {
  if (finished_) {
    return id_;
  }
  if (id_ == kInvalidSpillSegmentId && keep_empty) {
    RETURN_IF_FAIL(EnsureOpen());
  }
  RETURN_IF_FAIL(Flush());
  // T3462: swap instead of shrink_to_fit() to release capacity without
  // reallocating or throwing bad_alloc.
  std::vector<uint8_t>().swap(buffer_);
  finished_ = true;
  return id_;
}

void SpillSegmentWriter::Abort() noexcept {
  // T2060: swap avoids shrink_to_fit() allocations inside noexcept teardown.
  std::vector<uint8_t>().swap(buffer_);
  if (!finished_ && store_ != nullptr && id_ != kInvalidSpillSegmentId) {
    SpillStore::DropSegmentIfAlive(store_, store_alive_, id_);
  }
  id_ = kInvalidSpillSegmentId;
  finished_ = true;
}

// --- SpillSegmentReader ---

SpillSegmentReader::SpillSegmentReader(const SpillStore* store,
                                       SpillSegmentId id, size_t buffer_bytes)
    : store_(store),
      store_alive_(store != nullptr ? store->LifetimeToken()
                                    : SpillStore::LifetimeTokenHandle{}),
      id_(id),
      buffer_capacity_(buffer_bytes) {}

void SpillSegmentReader::ResetBuffer(uint64_t start) noexcept {
  buf_start_ = start;
  buf_pos_ = 0;
  buf_len_ = 0;
}

void SpillSegmentReader::AdviseCompleted(const SpillStore& store) {
  if (const uint64_t boundary = BlockFloor(cursor_);
      boundary > last_advised_offset_) {
    store.ReleaseSegmentPageCache(id_, boundary);
    last_advised_offset_ = boundary;
  }
}

Status SpillSegmentReader::Open() {
  if (opened_) {
    return Status::kSuccess;
  }
  auto pinned = id_ == kInvalidSpillSegmentId
                    ? PinnedSpillStore<const SpillStore>{}
                    : PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return InvalidArg("invalid or expired SpillSegmentReader arguments");
  }
  ASSIGN_OR_RETURN(uint64_t, size, pinned.store->SegmentSize(id_));
  total_size_ = size;
  cursor_ = 0;
  ResetBuffer(0);
  last_advised_offset_ = 0;
  opened_ = true;
  return Status::kSuccess;
}

Status SpillSegmentReader::Seek(uint64_t offset) {
  RETURN_IF_FAIL(Open());
  if (offset > total_size_) {
    return InvalidArg("SpillSegmentReader::Seek past EOF");
  }
  cursor_ = offset;
  // Exclusive end is a miss so backward seeks rewind `last_advised_offset_`.
  if (offset >= buf_start_ && offset < buf_start_ + buf_len_) {
    buf_pos_ = static_cast<size_t>(offset - buf_start_);
  } else {
    ResetBuffer(offset);
    last_advised_offset_ = std::min(BlockFloor(offset), last_advised_offset_);
  }
  return Status::kSuccess;
}

Status SpillSegmentReader::Refill() {
  if (cursor_ >= total_size_) {
    buf_pos_ = buf_len_ = 0;
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return InvalidArg("read from expired SpillStore");
  }
  if (buffer_capacity_ == 0) {
    return Status::kSuccess;
  }
  const auto to_read = static_cast<size_t>(
      std::min<uint64_t>(buffer_capacity_, total_size_ - cursor_));
  // #39351: invalidate before resize/Read so a failure never leaves stale data.
  ResetBuffer(cursor_);
  try {
    buffer_.resize(to_read);
  } catch (const std::bad_alloc&) {
    return MemExceeded("spill read buffer allocation failed");
  }
  RETURN_IF_FAIL(pinned.store->Read(id_, cursor_, buffer_.data(), to_read));
  AdviseCompleted(*pinned.store);
  buf_len_ = to_read;
  return Status::kSuccess;
}

Status SpillSegmentReader::ReadExact(void* dst, size_t len) {
  RETURN_IF_FAIL(Open());
  if (len == 0) {
    return Status::kSuccess;
  }
  if (dst == nullptr) {
    return InvalidArg("SpillSegmentReader::ReadExact null destination");
  }
  if (len > total_size_ - cursor_) {
    return InvalidArg("SpillSegmentReader::ReadExact past EOF");
  }
  auto* out = static_cast<uint8_t*>(dst);
  size_t rem = len;
  while (rem > 0) {
    if (buf_pos_ < buf_len_) {
      const size_t take = std::min(rem, buf_len_ - buf_pos_);
      std::memcpy(out, buffer_.data() + buf_pos_, take);
      out += take;
      buf_pos_ += take;
      cursor_ += take;
      rem -= take;
      continue;
    }
    if (rem >= buffer_capacity_) {
      auto pinned = PinSpillStore(store_, store_alive_);
      if (!pinned) {
        return InvalidArg("read from expired SpillStore");
      }
      RETURN_IF_FAIL(pinned.store->Read(id_, cursor_, out, rem));
      cursor_ += rem;
      AdviseCompleted(*pinned.store);
      break;
    }
    RETURN_IF_FAIL(Refill());
    if (buf_len_ == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "unexpected zero-length spill refill");
    }
  }
  return Status::kSuccess;
}

StatusOr<size_t> SpillSegmentReader::ReadUpTo(void* dst, size_t len) {
  RETURN_IF_FAIL(Open());
  if (len > 0 && dst == nullptr) {
    return InvalidArg("SpillSegmentReader::ReadUpTo null destination");
  }
  const auto to_read =
      static_cast<size_t>(std::min<uint64_t>(len, total_size_ - cursor_));
  if (to_read > 0) {
    RETURN_IF_FAIL(ReadExact(dst, to_read));
  }
  return to_read;
}

}  // namespace tinylamb
