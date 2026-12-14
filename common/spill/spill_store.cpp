/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/spill/spill_store.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <string>
#include <utility>

#include "common/container_util.hpp"
#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {
namespace {

void AdviseSpillDontNeed(int fd, int64_t offset, int64_t length) noexcept {
  if (fd < 0 || offset < 0 || length <= 0) {
    return;
  }
  platform::SyncFileRangeWrite(fd, offset, length);
  platform::AdviseDontNeed(fd, offset, length);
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

Status PwriteAll(int fd, const uint8_t* data, size_t len, int64_t offset,
                 size_t& done) {
  while (done < len) {
    const ssize_t rc = platform::Pwrite(fd, data + done, len - done,
                                        offset + static_cast<int64_t>(done));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      return ErrnoToSpillStatus(errno, "spill write failed");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kIOError, "spill write returned 0 bytes");
    }
    done += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

Status PreadAll(int fd, uint8_t* dst, size_t len, int64_t offset) {
  size_t done = 0;
  while (done < len) {
    const ssize_t rc = platform::Pread(fd, dst + done, len - done,
                                       offset + static_cast<int64_t>(done));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      return ErrnoToSpillStatus(errno, "spill read failed");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "unexpected EOF while reading spill segment");
    }
    done += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

std::filesystem::path ResolveTempDir(const SpillStoreOptions& options) {
  // T2066: an explicitly provided temp_dir is honored verbatim, with ""
  // resolving to the current working directory; only an option the caller
  // never set falls through to TINYLAMB_TEMP_DIR, then TINYLAMB_TEMP, then
  // the registered default / OS temp directory via ProcessMemoryBudget.
  if (options.temp_dir_set) {
    return options.temp_dir.empty() ? std::filesystem::path(".")
                                    : options.temp_dir;
  }
  if (!options.temp_dir.empty()) {
    return options.temp_dir;
  }
  const char* env_dir = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP_DIR");
  if (env_dir != nullptr && env_dir[0] != '\0') {
    return {env_dir};
  }
  return ProcessMemoryBudget::ResolveTempDirectory();
}

template <typename StoreT>
struct PinnedSpillStore {
  // Declared before `lock` so the shared lock unlocks while `anchor` is live.
  std::shared_ptr<const SpillStore::LifetimeAnchor> anchor;
  std::shared_lock<std::shared_mutex> lock;
  StoreT* store{nullptr};

  explicit operator bool() const noexcept { return store != nullptr; }
};

template <typename StoreT>
PinnedSpillStore<StoreT> PinSpillStore(
    StoreT* store, const SpillStore::LifetimeTokenHandle& token) {
  PinnedSpillStore<StoreT> pinned;
  if (store == nullptr) {
    return pinned;
  }
  std::shared_ptr<const SpillStore::LifetimeAnchor> anchor = token.lock();
  if (!anchor) {
    return pinned;
  }
  std::shared_lock<std::shared_mutex> lock(anchor->mu);
  if (anchor->store != store) {
    return pinned;
  }
  pinned.anchor = std::move(anchor);
  pinned.lock = std::move(lock);
  pinned.store = store;
  return pinned;
}

}  // namespace

SpillStore::SpillStore(SpillStoreOptions options)
    : options_(std::move(options)),
      stripe_count_(
          std::clamp<size_t>(options_.stripe_count, 1, kMaxStripeCount)),
      stripes_(std::make_unique<Stripe[]>(stripe_count_)) {
  if (alive_anchor_) {
    alive_anchor_->store = this;
  }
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
    // A Read() or Append() that dropped stripe.mu for PreadAll/PwriteAll still
    // needs stripe.mu, stripe.segments, and stripe.fd to finish. Mark
    // `destroying` under stripe.mu so finishing ops wake reads_done_cv.
    stripe.destroying = true;
    stripe.reads_done_cv.wait(lk, [&stripe] {
      return stripe.active_reads_total == 0 && stripe.active_writes_total == 0;
    });
    stripe.segments.clear();
    std::vector<FreeExtent>().swap(stripe.free_extents);
    stripe.free_block_count = 0;
    stripe.active_blocks = 0;
    stripe.leaked_blocks = 0;
    stripe.current_active_bytes = 0;
    stripe.live_segments = 0;
    stripe.physical_file_bytes = 0;
    if (stripe.fd >= 0) {
      // Best-effort close on an unlinked temp file; a destructor has no caller
      // to report a close error to.
      platform::ReleaseFile(stripe.fd);
      stripe.fd = -1;
    }
  }
  total_accounted_blocks_.store(0, std::memory_order_relaxed);
  total_physical_bytes_.store(0, std::memory_order_relaxed);
  const uint64_t remaining_global =
      global_temp_reserved_bytes_.exchange(0, std::memory_order_acq_rel);
  if (remaining_global > 0) {
    ProcessMemoryBudget::Global().ReleaseTempBytes(
        static_cast<size_t>(remaining_global));
  }
}

size_t SpillStore::EffectiveTempLimitBytes() const noexcept {
  if (options_.temp_limit_bytes > 0) {
    return options_.temp_limit_bytes;
  }
  if (options_.use_global_temp_limit) {
    return ProcessMemoryBudget::Global().TempLimitBytes();
  }
  return 0;
}

Status SpillStore::EnsureFileOpenLocked(Stripe& stripe) {
  if (stripe.fd >= 0) {
    return Status::kSuccess;
  }
  const int opened = platform::OpenUnlinkedTempFile(ResolveTempDir(options_));
  if (opened < 0) {
    return ErrnoToSpillStatus(errno, "failed to open spill temp file");
  }
  stripe.fd = opened;
  return Status::kSuccess;
}

void SpillStore::ReleaseGlobalTempBytes(uint64_t bytes) noexcept {
  if (!options_.use_global_temp_limit || bytes == 0) {
    return;
  }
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

void SpillStore::ReturnBlocksLocked(
    Stripe& stripe, const std::vector<uint32_t>& blocks) noexcept {
  if (blocks.empty()) {
    return;
  }
  size_t returned_to_free = 0;
  size_t idx = 0;
  while (idx < blocks.size()) {
    const uint32_t run_start = blocks[idx];
    uint32_t run_len = 1;
    while (idx + run_len < blocks.size() &&
           run_len < std::numeric_limits<uint32_t>::max() &&
           static_cast<uint64_t>(run_start) + run_len ==
               blocks[idx + run_len]) {
      ++run_len;
    }
    // Keep `free_extents` sorted strictly ascending by start and pairwise
    // non-adjacent/non-overlapping by coalescing with both neighboring extents
    // (zero allocation on merge).
    constexpr uint32_t kMaxCount = std::numeric_limits<uint32_t>::max();
    const uint64_t run_end = static_cast<uint64_t>(run_start) + run_len;
    const auto it =
        std::lower_bound(stripe.free_extents.begin(), stripe.free_extents.end(),
                         run_start, [](const FreeExtent& ext, uint32_t start) {
                           return ext.start < start;
                         });
    const bool can_merge_left =
        it != stripe.free_extents.begin() &&
        static_cast<uint64_t>(std::prev(it)->start) + std::prev(it)->count ==
            run_start &&
        std::prev(it)->count <= kMaxCount - run_len;
    const bool can_merge_right = it != stripe.free_extents.end() &&
                                 run_end == it->start &&
                                 it->count <= kMaxCount - run_len;
    if (can_merge_left) {
      const auto left = std::prev(it);
      if (can_merge_right && it->count <= kMaxCount - (left->count + run_len)) {
        left->count += run_len + it->count;
        stripe.free_extents.erase(it);
      } else {
        left->count += run_len;
      }
    } else if (can_merge_right) {
      it->start = run_start;
      it->count += run_len;
    } else {
      // Callers (DropSegment/Clear and Append's rollback) are noexcept cleanup
      // paths: an escaping std::bad_alloc would terminate the process. If the
      // free-extent list cannot grow, record the remaining physical blocks in
      // `leaked_blocks` so the temp-space limit stays honest until this stripe
      // drains and truncates.
      try {
        stripe.free_extents.insert(
            it, FreeExtent{.start = run_start, .count = run_len});
      } catch (const std::bad_alloc&) {
        break;
      }
    }
    returned_to_free += run_len;
    idx += run_len;
  }
  stripe.free_block_count += returned_to_free;
  stripe.leaked_blocks += blocks.size() - returned_to_free;
  stripe.active_blocks = stripe.active_blocks > blocks.size()
                             ? stripe.active_blocks - blocks.size()
                             : 0;
  stripe.current_active_bytes =
      (stripe.active_blocks + stripe.leaked_blocks) * kBlockSize;
  if (returned_to_free > 0) {
    total_accounted_blocks_.fetch_sub(returned_to_free,
                                      std::memory_order_acq_rel);
    ReleaseGlobalTempBytes(returned_to_free * kBlockSize);
  }
}

void SpillStore::MaybeTruncateWhenEmptyLocked(Stripe& stripe) noexcept {
  if (stripe.active_blocks != 0 || stripe.fd < 0) {
    return;
  }
  if (platform::Truncate(stripe.fd, 0) != 0) {
    return;  // keep stale byte accounting; the stripe file is still non-empty
  }
  const uint64_t freed_leaked = stripe.leaked_blocks;
  std::vector<FreeExtent>().swap(stripe.free_extents);
  stripe.free_block_count = 0;
  stripe.leaked_blocks = 0;
  stripe.current_active_bytes = 0;
  stripe.next_block_index = 0;
  if (stripe.physical_file_bytes > 0) {
    total_physical_bytes_.fetch_sub(stripe.physical_file_bytes,
                                    std::memory_order_relaxed);
    stripe.physical_file_bytes = 0;
  }
  if (freed_leaked > 0) {
    total_accounted_blocks_.fetch_sub(freed_leaked, std::memory_order_acq_rel);
    ReleaseGlobalTempBytes(freed_leaked * kBlockSize);
  }
}

void SpillStore::RecordStripePhysicalExtentLocked(
    Stripe& stripe, uint64_t written_extent) noexcept {
  if (written_extent > stripe.physical_file_bytes) {
    const uint64_t delta = written_extent - stripe.physical_file_bytes;
    stripe.physical_file_bytes = written_extent;
    const uint64_t total_phys =
        total_physical_bytes_.fetch_add(delta, std::memory_order_relaxed) +
        delta;
    UpdateAtomicMax(peak_physical_file_bytes_, total_phys);
  }
}

StatusOr<SpillSegmentId> SpillStore::AllocateSegment() {
  SpillSegmentId id = next_segment_id_.load(std::memory_order_relaxed);
  for (;;) {
    if (id == kInvalidSpillSegmentId) {
      return StatusError(StatusCode::kNoSpace,
                         "spill segment id space exhausted");
    }
    if (next_segment_id_.compare_exchange_weak(
            id, id + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
      break;
    }
  }
  Stripe& stripe = StripeFor(id);
  std::scoped_lock lk(stripe.mu);
  try {
    const auto [it, inserted] = stripe.segments.emplace(id, SegmentState{});
    if (!inserted) {
      // The id is still live; never hand an existing segment to a new owner.
      return StatusError(StatusCode::kCorrupt,
                         "spill segment id already in use");
    }
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "spill segment metadata allocation failed");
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
  ++stripe.segments_dropped;
  if (stripe.live_segments > 0) {
    --stripe.live_segments;
  }
  if (it->second.write_in_progress || it->second.active_reads > 0) {
    // An Append() PwriteAll or Read() PreadAll is running unlocked; defer
    // returning existing blocks and erasing this entry until it finishes so
    // those blocks cannot be reused or truncated underneath the in-flight I/O.
    it->second.pending_drop = true;
    return;
  }
  ReturnBlocksLocked(stripe, it->second.blocks);
  stripe.segments.erase(it);
  MaybeTruncateWhenEmptyLocked(stripe);
}

Status SpillStore::Append(SpillSegmentId id, const void* data, size_t len) {
  if (id == kInvalidSpillSegmentId) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid spill segment id");
  }
  Stripe& stripe = StripeFor(id);
  if (len == 0) {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    // Match the zero-length Read path: a segment scheduled for drop is no
    // longer writable, even for a zero-byte append.
    if (it == stripe.segments.end() || it->second.pending_drop) {
      return StatusError(StatusCode::kNotExists, "spill segment not found");
    }
    return Status::kSuccess;
  }
  if (data == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null buffer in SpillStore::Append");
  }
  // T37: the injected-failure counter is consumed at each actual physical
  // Pwrite run below, NOT up front: a rejected Append (unknown / pending_drop
  // segment, temp-space limit, block-index limit) never issues I/O, so it
  // must not burn a scheduled injection slot or inflate the OOC fuzz
  // sweep's fired-count with injections that were never observable.

  struct WriteRun {
    uint32_t start_block{0};
    uint32_t last_block{0};
    size_t offset_in_first_block{0};
    size_t total_len{0};
    size_t src_offset{0};
    uint32_t completed_blocks{0};
    uint32_t num_blocks{0};
    bool ends_at_block_boundary{false};
  };

  int fd = -1;
  std::vector<uint32_t> newly_reserved;
  std::vector<WriteRun> plan;

  {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it == stripe.segments.end() || it->second.pending_drop) {
      return StatusError(StatusCode::kNotExists, "spill segment not found");
    }
    SegmentState& seg = it->second;
    if (seg.write_in_progress) {
      return StatusError(StatusCode::kConflicts,
                         "concurrent Append on the same spill segment");
    }

    const uint64_t allocated_bytes =
        static_cast<uint64_t>(seg.blocks.size()) * kBlockSize;
    if (seg.logical_bytes > allocated_bytes ||
        allocated_bytes - seg.logical_bytes >= kBlockSize) {
      return StatusError(StatusCode::kCorrupt,
                         "spill segment block accounting mismatch");
    }
    const auto intra = static_cast<size_t>(seg.logical_bytes % kBlockSize);
    const size_t tail_free =
        seg.blocks.empty() || seg.logical_bytes == allocated_bytes
            ? 0
            : (kBlockSize - intra);
    const size_t remaining_after_tail = len > tail_free ? (len - tail_free) : 0;
    const size_t needed_blocks =
        (remaining_after_tail / kBlockSize) +
        static_cast<size_t>(remaining_after_tail % kBlockSize != 0);

    const size_t limit_bytes = EffectiveTempLimitBytes();
    const uint64_t limit_blocks =
        limit_bytes > 0 ? (((limit_bytes - 1) / kBlockSize) + 1) : 0;
    if (limit_blocks > 0) {
      // Fast pre-check before opening a backing fd or allocating vectors.
      const uint64_t accounted_blocks =
          total_accounted_blocks_.load(std::memory_order_acquire);
      if (accounted_blocks > limit_blocks ||
          needed_blocks > limit_blocks - accounted_blocks) {
        return StatusError(StatusCode::kNoSpace,
                           "spill store temporary space limit exceeded");
      }
    }

    // Only blocks that cannot be reused from free_extents advance
    // next_block_index; an Append served entirely from the free pool must
    // succeed even when the high-water mark is near UINT32_MAX.
    const size_t reusable = static_cast<size_t>(
        std::min<uint64_t>(needed_blocks, stripe.free_block_count));
    const size_t fresh_blocks = needed_blocks - reusable;
    if (fresh_blocks >
        std::numeric_limits<uint32_t>::max() - stripe.next_block_index) {
      return StatusError(StatusCode::kNoSpace,
                         "spill store maximum addressable blocks reached");
    }

    if (needed_blocks >= plan.max_size() ||
        needed_blocks > std::numeric_limits<size_t>::max() / kBlockSize ||
        needed_blocks > seg.blocks.max_size() - seg.blocks.size()) {
      return StatusError(StatusCode::kTooBigData,
                         "spill store append plan is too large");
    }

    RETURN_IF_FAIL(EnsureFileOpenLocked(stripe));
    fd = stripe.fd;

    // Pre-allocate every vector this Append grows BEFORE mutating block
    // ledgers: a push_back/insert reallocation throwing mid-section would
    // leave reserved blocks unowned and write_in_progress stuck true,
    // permanently leaking the segment (DropSegment/Clear only defer while a
    // write is in progress).
    try {
      newly_reserved.reserve(needed_blocks);
      plan.reserve(needed_blocks + 1);
      ReserveGeometric(seg.blocks, needed_blocks);
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "spill store append plan allocation failed");
    }

    // Atomically reserve aggregate store-wide blocks across all stripes so
    // concurrent Appends on distinct stripes cannot overshoot TempLimitBytes.
    uint64_t new_total_blocks =
        total_accounted_blocks_.load(std::memory_order_relaxed);
    if (needed_blocks > 0) {
      uint64_t cur = new_total_blocks;
      for (;;) {
        if (limit_blocks > 0 &&
            (cur > limit_blocks || needed_blocks > limit_blocks - cur)) {
          return StatusError(StatusCode::kNoSpace,
                             "spill store temporary space limit exceeded");
        }
        if (total_accounted_blocks_.compare_exchange_weak(
                cur, cur + needed_blocks, std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
          new_total_blocks = cur + needed_blocks;
          break;
        }
      }
      if (options_.use_global_temp_limit) {
        const size_t needed_bytes = needed_blocks * kBlockSize;
        const size_t global_limit_raw =
            ProcessMemoryBudget::Global().TempLimitBytes();
        size_t global_limit = 0;
        if (global_limit_raw > 0) {
          const size_t blocks_lim = ((global_limit_raw - 1) / kBlockSize) + 1;
          global_limit =
              blocks_lim > (std::numeric_limits<size_t>::max() / kBlockSize)
                  ? std::numeric_limits<size_t>::max()
                  : blocks_lim * kBlockSize;
        }
        if (!ProcessMemoryBudget::Global().TryReserveTempBytes(needed_bytes,
                                                               global_limit)) {
          total_accounted_blocks_.fetch_sub(needed_blocks,
                                            std::memory_order_acq_rel);
          return StatusError(StatusCode::kNoSpace,
                             "spill store temporary space limit exceeded");
        }
        global_temp_reserved_bytes_.fetch_add(needed_bytes,
                                              std::memory_order_relaxed);
      }
      UpdateAtomicMax(peak_active_bytes_, new_total_blocks * kBlockSize);
    }

    size_t remaining_to_alloc = needed_blocks;
    while (remaining_to_alloc > 0 && !stripe.free_extents.empty()) {
      FreeExtent& ext = stripe.free_extents.back();
      const auto take = static_cast<uint32_t>(
          std::min<uint64_t>(remaining_to_alloc, ext.count));
      for (uint32_t k = 0; k < take; ++k) {
        newly_reserved.push_back(ext.start + k);
      }
      ext.start += take;
      ext.count -= take;
      stripe.free_block_count -= take;
      stripe.blocks_reused += take;
      remaining_to_alloc -= take;
      if (ext.count == 0) {
        stripe.free_extents.pop_back();
      }
    }
    while (remaining_to_alloc > 0) {
      newly_reserved.push_back(stripe.next_block_index++);
      --remaining_to_alloc;
    }

    stripe.active_blocks += needed_blocks;
    stripe.current_active_bytes =
        (stripe.active_blocks + stripe.leaked_blocks) * kBlockSize;
    seg.write_in_progress = true;
    ++stripe.active_writes_total;

    const auto append_slice = [&](uint32_t blk, size_t off_in_blk,
                                  size_t chunk_len, size_t src_off,
                                  bool completes_block) {
      if (!plan.empty() && off_in_blk == 0 &&
          plan.back().ends_at_block_boundary &&
          plan.back().last_block < std::numeric_limits<uint32_t>::max() &&
          plan.back().last_block + 1 == blk &&
          plan.back().num_blocks < kMaxCoalesceBlocks &&
          plan.back().src_offset + plan.back().total_len == src_off) {
        WriteRun& run = plan.back();
        run.last_block = blk;
        run.total_len += chunk_len;
        ++run.num_blocks;
        run.ends_at_block_boundary = completes_block;
        if (completes_block) {
          ++run.completed_blocks;
        }
        return;
      }
      plan.push_back(WriteRun{
          .start_block = blk,
          .last_block = blk,
          .offset_in_first_block = off_in_blk,
          .total_len = chunk_len,
          .src_offset = src_off,
          .completed_blocks = completes_block ? 1U : 0U,
          .num_blocks = 1U,
          .ends_at_block_boundary = completes_block,
      });
    };

    size_t src_off = 0;
    if (tail_free > 0 && !seg.blocks.empty()) {
      const size_t take = std::min(len, tail_free);
      append_slice(seg.blocks.back(), intra, take, 0,
                   (intra + take == kBlockSize));
      src_off += take;
    }
    for (const uint32_t blk : newly_reserved) {
      const size_t take = std::min(kBlockSize, len - src_off);
      append_slice(blk, 0, take, src_off, (take == kBlockSize));
      src_off += take;
    }
  }

  // Execute coalesced Pwrite I/O outside `stripe.mu` so independent segments
  // and readers proceed without lock contention.
  Status io_status = Status::kSuccess;
  uint64_t written_extent = 0;
  const auto* bytes = static_cast<const uint8_t*>(data);
  try {
    for (const WriteRun& run : plan) {
      // T37: consume once per physical Pwrite so "fail the N-th spill I/O
      // call" (docs/ooc_fuzzing.md) counts the same events the loop emits.
      if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
        io_status = StatusError(StatusCode::kIOError,
                                "injected spill I/O failure during write");
        break;
      }
      const auto file_off = static_cast<int64_t>(
          (static_cast<uint64_t>(run.start_block) * kBlockSize) +
          run.offset_in_first_block);
      size_t written = 0;
      physical_write_ops_.fetch_add(1, std::memory_order_relaxed);
      io_status = PwriteAll(fd, bytes + run.src_offset, run.total_len, file_off,
                            written);
      if (written != 0) {
        written_extent =
            std::max(written_extent, static_cast<uint64_t>(file_off) + written);
      }
      if (io_status != Status::kSuccess) {
        break;
      }
      if (run.completed_blocks > 0 && platform::kSupportsAdviseDontNeed) {
        AdviseSpillDontNeed(
            fd,
            static_cast<int64_t>(static_cast<uint64_t>(run.start_block) *
                                 kBlockSize),
            static_cast<int64_t>(static_cast<uint64_t>(run.completed_blocks) *
                                 kBlockSize));
        // T2978: count every completed block handed to AdviseDontNeed.
        advise_calls_.fetch_add(run.completed_blocks,
                                std::memory_order_relaxed);
      }
    }
  } catch (...) {
    // An exception escaping the unlocked section (e.g. a StatusError
    // allocation failure) must still roll back the reservation and release the
    // active-write pin, or ~SpillStore would wait forever on reads_done_cv.
    std::scoped_lock lk(stripe.mu);
    RecordStripePhysicalExtentLocked(stripe, written_extent);
    ReturnBlocksLocked(stripe, newly_reserved);
    auto it = stripe.segments.find(id);
    if (it != stripe.segments.end()) {
      it->second.write_in_progress = false;
      if (it->second.pending_drop && it->second.active_reads == 0) {
        ReturnBlocksLocked(stripe, it->second.blocks);
        stripe.segments.erase(it);
      }
    }
    MaybeTruncateWhenEmptyLocked(stripe);
    if (--stripe.active_writes_total == 0 && stripe.active_reads_total == 0 &&
        stripe.destroying) {
      stripe.reads_done_cv.notify_all();
    }
    return StatusFromCurrentException("exception during spill write");
  }

  {
    std::scoped_lock lk(stripe.mu);
    RecordStripePhysicalExtentLocked(stripe, written_extent);
    auto it = stripe.segments.find(id);
    if (io_status != Status::kSuccess || it == stripe.segments.end() ||
        it->second.pending_drop) {
      ReturnBlocksLocked(stripe, newly_reserved);
      if (it != stripe.segments.end()) {
        it->second.write_in_progress = false;
        if (it->second.pending_drop && it->second.active_reads == 0) {
          ReturnBlocksLocked(stripe, it->second.blocks);
          stripe.segments.erase(it);
        }
      }
      MaybeTruncateWhenEmptyLocked(stripe);
      if (--stripe.active_writes_total == 0 && stripe.active_reads_total == 0 &&
          stripe.destroying) {
        stripe.reads_done_cv.notify_all();
      }
      return io_status == Status::kSuccess
                 ? StatusError(StatusCode::kNotExists,
                               "spill segment dropped concurrently")
                 : io_status;
    }
    SegmentState& seg = it->second;
    try {
      ReserveGeometric(seg.blocks, newly_reserved.size());
      seg.blocks.insert(seg.blocks.end(), newly_reserved.begin(),
                        newly_reserved.end());
    } catch (const std::bad_alloc&) {
      // Data was written but cannot be tracked; release the reservation and
      // clear the in-progress flag so the segment does not wedge forever.
      ReturnBlocksLocked(stripe, newly_reserved);
      seg.write_in_progress = false;
      MaybeTruncateWhenEmptyLocked(stripe);
      if (--stripe.active_writes_total == 0 && stripe.active_reads_total == 0 &&
          stripe.destroying) {
        stripe.reads_done_cv.notify_all();
      }
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "out of memory recording spill blocks");
    }
    seg.logical_bytes += len;
    seg.write_in_progress = false;
    if (--stripe.active_writes_total == 0 && stripe.active_reads_total == 0 &&
        stripe.destroying) {
      stripe.reads_done_cv.notify_all();
    }
  }

  bytes_written_.fetch_add(len, std::memory_order_relaxed);
  ProcessMemoryBudget::Global().RecordSpillBytes(len);
  return Status::kSuccess;
}

Status SpillStore::Read(SpillSegmentId id, uint64_t offset, void* dst,
                        size_t len) const {
  if (id == kInvalidSpillSegmentId) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid spill segment id");
  }
  auto& self = const_cast<SpillStore&>(*this);
  Stripe& stripe = self.StripeFor(id);
  if (len == 0) {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it == stripe.segments.end() || it->second.pending_drop) {
      return StatusError(StatusCode::kNotExists, "spill segment not found");
    }
    if (offset > it->second.logical_bytes) {
      return StatusError(StatusCode::kInvalidArgument,
                         "spill read offset past EOF");
    }
    return Status::kSuccess;
  }
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null destination in SpillStore::Read");
  }

  struct ReadRun {
    uint32_t start_block{0};
    uint32_t last_block{0};
    size_t offset_in_first_block{0};
    size_t total_len{0};
    size_t dst_offset{0};
    uint32_t num_blocks{0};
  };

  int fd = -1;
  std::vector<ReadRun> plan;
  {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it == stripe.segments.end() || it->second.pending_drop) {
      return StatusError(StatusCode::kNotExists, "spill segment not found");
    }
    const SegmentState& seg = it->second;
    if (offset > seg.logical_bytes || len > seg.logical_bytes - offset) {
      return StatusError(StatusCode::kInvalidArgument,
                         "spill read range exceeds segment size");
    }
    fd = stripe.fd;
    if (fd < 0) {
      return StatusError(StatusCode::kCorrupt,
                         "non-empty spill segment has no backing fd");
    }
    try {
      uint64_t pos = offset;
      size_t dst_off = 0;
      size_t rem = len;
      while (rem > 0) {
        const auto seg_blk_idx = static_cast<size_t>(pos / kBlockSize);
        const auto intra = static_cast<size_t>(pos % kBlockSize);
        if (seg_blk_idx >= seg.blocks.size()) {
          return StatusError(StatusCode::kCorrupt,
                             "spill segment block index out of range");
        }
        const uint32_t phys_blk = seg.blocks[seg_blk_idx];
        const size_t take = std::min(rem, kBlockSize - intra);
        if (!plan.empty() && intra == 0 &&
            plan.back().last_block < std::numeric_limits<uint32_t>::max() &&
            plan.back().last_block + 1 == phys_blk &&
            plan.back().num_blocks < kMaxCoalesceBlocks &&
            plan.back().dst_offset + plan.back().total_len == dst_off) {
          ReadRun& run = plan.back();
          run.last_block = phys_blk;
          run.total_len += take;
          ++run.num_blocks;
        } else {
          plan.push_back(ReadRun{
              .start_block = phys_blk,
              .last_block = phys_blk,
              .offset_in_first_block = intra,
              .total_len = take,
              .dst_offset = dst_off,
              .num_blocks = 1U,
          });
        }
        pos += take;
        dst_off += take;
        rem -= take;
      }
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "out of memory building spill read plan");
    } catch (const std::length_error&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "spill read plan exceeds capacity");
    }
    // Pin the segment's blocks against DropSegment/Clear block reuse and
    // stripe truncation while PreadAll runs outside stripe.mu.
    ++seg.active_reads;
    ++stripe.active_reads_total;
  }

  auto* out = static_cast<uint8_t*>(dst);
  Status io_status = Status::kSuccess;
  try {
    for (const ReadRun& run : plan) {
      // T37: consume once per physical Pread, mirroring Append's per-Pwrite
      // consumption, so "fail the N-th spill I/O" counts the same events the
      // loop emits.
      if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
        io_status = StatusError(StatusCode::kIOError,
                                "injected spill I/O failure during read");
        break;
      }
      const auto file_off = static_cast<int64_t>(
          (static_cast<uint64_t>(run.start_block) * kBlockSize) +
          run.offset_in_first_block);
      physical_read_ops_.fetch_add(1, std::memory_order_relaxed);
      io_status = PreadAll(fd, out + run.dst_offset, run.total_len, file_off);
      if (io_status != Status::kSuccess) {
        break;
      }
    }
  } catch (...) {
    // An exception escaping the unlocked section must still release the
    // active-read pins, or ~SpillStore would wait forever on reads_done_cv.
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it != stripe.segments.end()) {
      SegmentState& seg = it->second;
      --seg.active_reads;
      if (seg.pending_drop && !seg.write_in_progress && seg.active_reads == 0) {
        self.ReturnBlocksLocked(stripe, seg.blocks);
        stripe.segments.erase(it);
        self.MaybeTruncateWhenEmptyLocked(stripe);
      }
    }
    if (--stripe.active_reads_total == 0 && stripe.active_writes_total == 0 &&
        stripe.destroying) {
      stripe.reads_done_cv.notify_all();
    }
    return StatusFromCurrentException("exception during spill read");
  }

  {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it != stripe.segments.end()) {
      SegmentState& seg = it->second;
      --seg.active_reads;
      // Finish a drop deferred by DropSegment/Clear/Append once the last
      // in-flight I/O on this segment is done.
      if (seg.pending_drop && !seg.write_in_progress && seg.active_reads == 0) {
        self.ReturnBlocksLocked(stripe, seg.blocks);
        stripe.segments.erase(it);
        self.MaybeTruncateWhenEmptyLocked(stripe);
      }
    }
    if (--stripe.active_reads_total == 0 && stripe.active_writes_total == 0 &&
        stripe.destroying) {
      stripe.reads_done_cv.notify_all();
    }
  }
  RETURN_IF_FAIL(io_status);

  bytes_read_.fetch_add(len, std::memory_order_relaxed);
  return Status::kSuccess;
}

void SpillStore::ReleaseSegmentPageCache(SpillSegmentId id,
                                         uint64_t up_to_offset) const {
  if (!platform::kSupportsAdviseDontNeed || id == kInvalidSpillSegmentId ||
      up_to_offset < kBlockSize) {
    return;
  }
  auto& self = const_cast<SpillStore&>(*this);
  Stripe& stripe = self.StripeFor(id);
  int fd = -1;
  // The newly completed blocks are almost always a small run; keep <= 64
  // blocks allocation-free on the stack.
  std::array<uint32_t, 64> stack_blocks{};
  std::vector<uint32_t> heap_blocks;
  size_t count = 0;
  const uint32_t* pending_blocks = nullptr;
  {
    std::scoped_lock lk(stripe.mu);
    if (stripe.fd < 0) {
      return;
    }
    auto it = stripe.segments.find(id);
    if (it == stripe.segments.end() || it->second.pending_drop) {
      return;
    }
    SegmentState& seg = it->second;
    const size_t completed_blocks = static_cast<size_t>(
        std::min<uint64_t>(up_to_offset / kBlockSize, seg.blocks.size()));
    if (completed_blocks <= seg.advised_blocks) {
      return;
    }
    fd = stripe.fd;
    const size_t first = seg.advised_blocks;
    count = completed_blocks - first;
    if (count <= stack_blocks.size()) {
      std::copy_n(seg.blocks.begin() + static_cast<ptrdiff_t>(first), count,
                  stack_blocks.begin());
      pending_blocks = stack_blocks.data();
    } else {
      try {
        heap_blocks.assign(
            seg.blocks.begin() + static_cast<ptrdiff_t>(first),
            seg.blocks.begin() + static_cast<ptrdiff_t>(completed_blocks));
      } catch (const std::bad_alloc&) {
        return;
      } catch (const std::length_error&) {
        return;
      }
      pending_blocks = heap_blocks.data();
    }
    // Reserve the whole range under stripe.mu BEFORE issuing any advice
    // outside the lock so each block is advised at most once per segment
    // lifetime.
    seg.advised_blocks = completed_blocks;
    // Pin the block numbers just like Read() does so Clear()/DropSegment()
    // cannot return and reuse them while advisory syscalls run unlocked.
    ++seg.active_reads;
    ++stripe.active_reads_total;
  }
  const auto release_pins = [&]() {
    std::scoped_lock lk(stripe.mu);
    auto it = stripe.segments.find(id);
    if (it != stripe.segments.end()) {
      SegmentState& seg = it->second;
      --seg.active_reads;
      if (seg.pending_drop && !seg.write_in_progress && seg.active_reads == 0) {
        self.ReturnBlocksLocked(stripe, seg.blocks);
        stripe.segments.erase(it);
        self.MaybeTruncateWhenEmptyLocked(stripe);
      }
    }
    if (--stripe.active_reads_total == 0 && stripe.active_writes_total == 0 &&
        stripe.destroying) {
      stripe.reads_done_cv.notify_all();
    }
  };
  try {
    // Coalesce contiguous physical blocks into a single AdviseDontNeed syscall
    // per run while accounting the exact number of blocks handed to it.
    size_t i = 0;
    while (i < count) {
      const uint32_t run_start = pending_blocks[i];
      size_t run_len = 1;
      while (i + run_len < count &&
             static_cast<uint64_t>(run_start) + run_len ==
                 pending_blocks[i + run_len]) {
        ++run_len;
      }
      advise_calls_.fetch_add(run_len, std::memory_order_relaxed);
      AdviseSpillDontNeed(
          fd,
          static_cast<int64_t>(static_cast<uint64_t>(run_start) * kBlockSize),
          static_cast<int64_t>(static_cast<uint64_t>(run_len) * kBlockSize));
      i += run_len;
    }
  } catch (...) {
    release_pins();
    throw;
  }
  release_pins();
}

StatusOr<uint64_t> SpillStore::SegmentSize(SpillSegmentId id) const {
  if (id == kInvalidSpillSegmentId) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid spill segment id");
  }
  const Stripe& stripe = StripeFor(id);
  std::scoped_lock lk(stripe.mu);
  auto it = stripe.segments.find(id);
  if (it == stripe.segments.end() || it->second.pending_drop) {
    return StatusError(StatusCode::kNotExists, "spill segment not found");
  }
  return it->second.logical_bytes;
}

void SpillStore::Clear() noexcept {
  for (size_t i = 0; i < stripe_count_; ++i) {
    Stripe& stripe = stripes_[i];
    std::scoped_lock lk(stripe.mu);
    for (auto it = stripe.segments.begin(); it != stripe.segments.end();) {
      if (!it->second.pending_drop) {
        ++stripe.segments_dropped;
        if (stripe.live_segments > 0) {
          --stripe.live_segments;
        }
        it->second.pending_drop = true;
      }
      if (it->second.write_in_progress || it->second.active_reads > 0) {
        ++it;
        continue;
      }
      ReturnBlocksLocked(stripe, it->second.blocks);
      it = stripe.segments.erase(it);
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
    stats.current_active_bytes += stripe.current_active_bytes;
    stats.physical_file_bytes += stripe.physical_file_bytes;
    stats.segments_created += stripe.segments_created;
    stats.segments_dropped += stripe.segments_dropped;
    stats.live_segments += stripe.live_segments;
    stats.blocks_reused += stripe.blocks_reused;
    if (stripe.fd >= 0) {
      ++stats.open_fds;
    }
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

SpillSegmentWriter::SpillSegmentWriter(SpillSegmentWriter&& other) noexcept
    : store_(other.store_),
      store_alive_(std::move(other.store_alive_)),
      buffer_capacity_(other.buffer_capacity_),
      id_(other.id_),
      buffer_(std::move(other.buffer_)),
      bytes_written_(other.bytes_written_),
      finished_(other.finished_) {
  other.id_ = kInvalidSpillSegmentId;
  other.bytes_written_ = 0;
  other.finished_ = true;
}

SpillSegmentWriter& SpillSegmentWriter::operator=(
    SpillSegmentWriter&& other) noexcept {
  if (this != &other) {
    Abort();
    store_ = other.store_;
    store_alive_ = std::move(other.store_alive_);
    buffer_capacity_ = other.buffer_capacity_;
    id_ = other.id_;
    buffer_ = std::move(other.buffer_);
    bytes_written_ = other.bytes_written_;
    finished_ = other.finished_;
    other.id_ = kInvalidSpillSegmentId;
    other.bytes_written_ = 0;
    other.finished_ = true;
  }
  return *this;
}

Status SpillSegmentWriter::EnsureOpen() {
  if (id_ != kInvalidSpillSegmentId) {
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillSegmentWriter has null or expired SpillStore");
  }
  ASSIGN_OR_RETURN(SpillSegmentId, allocated, pinned.store->AllocateSegment());
  id_ = allocated;
  finished_ = false;
  return Status::kSuccess;
}

Status SpillSegmentWriter::Write(const void* data, size_t len) {
  if (finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "write to finished SpillSegmentWriter");
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return StatusError(StatusCode::kInvalidArgument,
                       "write to expired SpillStore");
  }
  if (data == nullptr && len != 0) {
    return StatusError(StatusCode::kInvalidArgument, "null spill write buffer");
  }
  if (id_ == kInvalidSpillSegmentId) {
    ASSIGN_OR_RETURN(SpillSegmentId, allocated,
                     pinned.store->AllocateSegment());
    id_ = allocated;
    finished_ = false;
  }
  if (len == 0) {
    return Status::kSuccess;
  }

  if (buffer_capacity_ == 0) {
    RETURN_IF_FAIL(pinned.store->Append(id_, data, len));
    bytes_written_ += len;
    return Status::kSuccess;
  }

  const auto* src = static_cast<const uint8_t*>(data);
  size_t rem = len;
  while (rem > 0) {
    if (buffer_.empty() && rem >= buffer_capacity_) {
      // Bypass intermediate buffer when caller already writes >=
      // buffer_capacity_.
      RETURN_IF_FAIL(pinned.store->Append(id_, src, rem));
      bytes_written_ += rem;
      return Status::kSuccess;
    }
    const size_t space = buffer_capacity_ - buffer_.size();
    const size_t take = std::min(rem, space);
    try {
      buffer_.insert(buffer_.end(), src, src + take);
    } catch (const std::bad_alloc&) {
      // Write returns Status: a reallocation failure must not escape into the
      // OOC caller's Status boundary.
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "spill write buffer allocation failed");
    }
    src += take;
    rem -= take;
    if (buffer_.size() == buffer_capacity_) {
      // Flush first: on failure the buffered bytes were not persisted and
      // must not be counted as written. `bytes_written_` tracks persisted
      // bytes only; BytesWritten() adds the still-buffered tail back so the
      // returned logical offset stays stable across a failed flush + retry.
      RETURN_IF_FAIL(pinned.store->Append(id_, buffer_.data(), buffer_.size()));
      bytes_written_ += buffer_.size();
      buffer_.clear();
    }
  }
  return Status::kSuccess;
}

Status SpillSegmentWriter::Flush() {
  if (buffer_.empty() || id_ == kInvalidSpillSegmentId) {
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return StatusError(StatusCode::kInvalidArgument,
                       "flush to expired SpillStore");
  }
  RETURN_IF_FAIL(pinned.store->Append(id_, buffer_.data(), buffer_.size()));
  bytes_written_ += buffer_.size();
  buffer_.clear();
  return Status::kSuccess;
}

StatusOr<SpillSegmentId> SpillSegmentWriter::Finish(bool keep_empty) {
  if (finished_) {
    return id_;
  }
  if (id_ == kInvalidSpillSegmentId && keep_empty) {
    RETURN_IF_FAIL(EnsureOpen());
  }
  if (id_ != kInvalidSpillSegmentId) {
    RETURN_IF_FAIL(Flush());
  }
  buffer_.clear();
  // T3462: shrink_to_fit reallocates and may throw bad_alloc straight out
  // of this Status-returning path (T2060 only covered Abort's noexcept
  // route). Swapping with an empty vector releases the capacity without
  // any allocation.
  std::vector<uint8_t>().swap(buffer_);
  finished_ = true;
  return id_;
}

void SpillSegmentWriter::Abort() noexcept {
  buffer_.clear();
  // shrink_to_fit() may allocate and throw bad_alloc; this is noexcept and
  // is called from the destructor. Swap with an empty vector instead: the
  // old buffer is freed by the temporary's destructor without reallocating.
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

Status SpillSegmentReader::Open() {
  if (opened_) {
    return Status::kSuccess;
  }
  if (id_ == kInvalidSpillSegmentId) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid or expired SpillSegmentReader arguments");
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid or expired SpillSegmentReader arguments");
  }
  ASSIGN_OR_RETURN(uint64_t, size, pinned.store->SegmentSize(id_));
  total_size_ = size;
  cursor_ = 0;
  buf_start_ = 0;
  buf_pos_ = 0;
  buf_len_ = 0;
  last_advised_offset_ = 0;
  opened_ = true;
  return Status::kSuccess;
}

Status SpillSegmentReader::Seek(uint64_t offset) {
  RETURN_IF_FAIL(Open());
  if (offset > total_size_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillSegmentReader::Seek past EOF");
  }
  cursor_ = offset;
  // The exclusive end of the buffered range is not a buffer hit: treating it
  // as one skips the last_advised_offset_ rewind on a backward seek.
  if (offset >= buf_start_ && offset < buf_start_ + buf_len_) {
    buf_pos_ = static_cast<size_t>(offset - buf_start_);
  } else {
    buf_pos_ = 0;
    buf_len_ = 0;
    buf_start_ = offset;
    const uint64_t block_boundary =
        (offset / SpillStore::kBlockSize) * SpillStore::kBlockSize;
    last_advised_offset_ = std::min(block_boundary, last_advised_offset_);
  }
  return Status::kSuccess;
}

Status SpillSegmentReader::Refill() {
  if (cursor_ >= total_size_) {
    buf_pos_ = 0;
    buf_len_ = 0;
    return Status::kSuccess;
  }
  auto pinned = PinSpillStore(store_, store_alive_);
  if (!pinned) {
    return StatusError(StatusCode::kInvalidArgument,
                       "read from expired SpillStore");
  }
  if (buffer_capacity_ == 0) {
    return Status::kSuccess;
  }
  const size_t to_read = static_cast<size_t>(
      std::min<uint64_t>(buffer_capacity_, total_size_ - cursor_));
  // Invalidate any previously buffered slice before resizing/overwriting
  // `buffer_` so a failed `Read` cannot leave stale `buf_len_ > buffer_.size()`
  // or partially overwritten bytes visible to a subsequent `Seek` (#39351).
  buf_pos_ = 0;
  buf_len_ = 0;
  buf_start_ = cursor_;
  try {
    buffer_.resize(to_read);
  } catch (const std::bad_alloc&) {
    // Refill returns Status: a read-ahead buffer reallocation failure must not
    // escape into the OOC caller's Status boundary (the write path already
    // guards its buffer_.insert the same way).
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "spill read buffer allocation failed");
  }
  RETURN_IF_FAIL(pinned.store->Read(id_, cursor_, buffer_.data(), to_read));
  // Advise the OS we no longer need completed blocks prior to `cursor_`.
  const uint64_t completed_boundary =
      (cursor_ / SpillStore::kBlockSize) * SpillStore::kBlockSize;
  if (completed_boundary > last_advised_offset_) {
    pinned.store->ReleaseSegmentPageCache(id_, completed_boundary);
    last_advised_offset_ = completed_boundary;
  }
  buf_start_ = cursor_;
  buf_pos_ = 0;
  buf_len_ = to_read;
  return Status::kSuccess;
}

Status SpillSegmentReader::ReadExact(void* dst, size_t len) {
  RETURN_IF_FAIL(Open());
  if (len == 0) {
    return Status::kSuccess;
  }
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillSegmentReader::ReadExact null destination");
  }
  if (len > total_size_ - cursor_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillSegmentReader::ReadExact past EOF");
  }
  auto* out = static_cast<uint8_t*>(dst);
  size_t rem = len;
  while (rem > 0) {
    if (buf_pos_ < buf_len_) {
      const size_t avail = buf_len_ - buf_pos_;
      const size_t take = std::min(rem, avail);
      std::memcpy(out, buffer_.data() + buf_pos_, take);
      out += take;
      buf_pos_ += take;
      cursor_ += take;
      rem -= take;
      continue;
    }
    if (buffer_capacity_ == 0 || rem >= buffer_capacity_) {
      auto pinned = PinSpillStore(store_, store_alive_);
      if (!pinned) {
        return StatusError(StatusCode::kInvalidArgument,
                           "read from expired SpillStore");
      }
      RETURN_IF_FAIL(pinned.store->Read(id_, cursor_, out, rem));
      cursor_ += rem;
      const uint64_t completed_boundary =
          (cursor_ / SpillStore::kBlockSize) * SpillStore::kBlockSize;
      if (completed_boundary > last_advised_offset_) {
        pinned.store->ReleaseSegmentPageCache(id_, completed_boundary);
        last_advised_offset_ = completed_boundary;
      }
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
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillSegmentReader::ReadUpTo null destination");
  }
  const size_t to_read =
      static_cast<size_t>(std::min<uint64_t>(len, total_size_ - cursor_));
  if (to_read == 0) {
    return size_t{0};
  }
  RETURN_IF_FAIL(ReadExact(dst, to_read));
  return to_read;
}

}  // namespace tinylamb
