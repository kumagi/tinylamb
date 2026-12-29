/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/recursive_partitioner.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <new>
#include <ranges>
#include <span>
#include <utility>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "expression/jit.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/tier_c0.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kPartitionWriteBatchRows = 128;
constexpr size_t kPartitionWriteBatchBytes = 16ULL << 10;
constexpr size_t kPeakReportStepBytes = size_t{64} << 10;
constexpr size_t kMaxSwcFanout = ooc::kMaxSwcRadixFanout;

struct alignas(ooc::SwcPolicy::kCacheLineBytes) SwcScatterLine {
  std::array<uint32_t, SwcScatterDesc::kLineSlots> values{};
};
static_assert(sizeof(SwcScatterLine) == ooc::SwcPolicy::kCacheLineBytes);
static_assert(alignof(SwcScatterLine) == ooc::SwcPolicy::kCacheLineBytes);
static_assert(kMaxSwcFanout == SwcScatterDesc::kMaxFanout);

uint64_t MixHashWithDepth(uint64_t hash, uint64_t depth) noexcept {
  return SplitMix64Finalizer(hash ^ (depth * 0x9e3779b97f4a7c15ULL));
}

Status WriteIndexedRowBlock(SpillSegmentWriter* writer,
                            const std::vector<Row>& rows,
                            std::span<const size_t> indices,
                            std::string* scratch) {
  if (indices.empty()) {
    return Status::kSuccess;
  }
  if (writer == nullptr || scratch == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null writer or scratch in WriteIndexedRowBlock");
  }
  if (indices.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  return RunAllocSafeWithRollback(
      [&]() -> Status {
        scratch->clear();
        const auto count = static_cast<uint32_t>(indices.size());
        const uint32_t zero = 0;
        scratch->append(reinterpret_cast<const char*>(&count), sizeof(count));
        scratch->append(reinterpret_cast<const char*>(&zero), sizeof(zero));
        const size_t payload_start = scratch->size();
        for (const size_t idx : indices) {
          const Status st = EncodeSpillRow(rows[idx], scratch);
          if (st != Status::kSuccess) {
            scratch->clear();
            return st;
          }
        }
        const size_t payload_bytes = scratch->size() - payload_start;
        if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
          scratch->clear();
          return StatusError(StatusCode::kTooBigData,
                             "row block payload exceeds uint32_t");
        }
        const auto pbytes = static_cast<uint32_t>(payload_bytes);
        std::memcpy(scratch->data() + sizeof(uint32_t), &pbytes,
                    sizeof(uint32_t));
        const Status written = writer->Write(scratch->data(), scratch->size());
        if (written != Status::kSuccess) {
          scratch->clear();
        }
        return written;
      },
      [&]() noexcept { scratch->clear(); },
      "out of memory in WriteIndexedRowBlock", StatusCode::kMemoryLimitExceeded,
      "allocation too large in WriteIndexedRowBlock");
}

template <typename Bucket>
Status PoisonBucket(Bucket* bucket, Status st) noexcept {
  if (bucket->writer != nullptr) {
    bucket->writer->Abort();
    bucket->writer.reset();
  }
  bucket->failed_status = st;
  return st;
}

template <typename Bucket>
Status FlushBucketWriterIfNeeded(Bucket* bucket, bool do_flush) {
  if (do_flush && bucket->writer != nullptr) {
    if (const Status wf = bucket->writer->Flush(); wf != Status::kSuccess) {
      return PoisonBucket(bucket, wf);
    }
  }
  return Status::kSuccess;
}

struct PendingBatch {
  std::vector<size_t> indices;
  size_t bytes{0};
};

size_t SaturatedMul(size_t a, size_t b) noexcept {
  return (a != 0 && b > std::numeric_limits<size_t>::max() / a)
             ? std::numeric_limits<size_t>::max()
             : a * b;
}

void ReserveIoBudget(std::optional<QueryMemoryGrant::LocalBatchCache>* cache,
                     size_t count, size_t buf_bytes, size_t* reserved_out,
                     bool* unreserved_out) {
  *unreserved_out = false;
  if (reserved_out != nullptr) {
    *reserved_out = 0;
  }
  if (!cache->has_value()) {
    return;
  }
  const size_t io_budget = SaturatedMul(count, buf_bytes);
  if (io_budget > 0) {
    if ((*cache)->Reserve(io_budget)) {
      if (reserved_out != nullptr) {
        *reserved_out = io_budget;
      }
      (*cache)->FlushUnusedCache();
    } else {
      *unreserved_out = true;
    }
  }
}

Status CheckPartStoreAlive(SpillStore* store,
                           const SpillStore::LifetimeTokenHandle& alive) {
  if (store != nullptr && alive.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  return Status::kSuccess;
}

std::shared_ptr<TileArena> MakePartitionTileArena(QueryMemoryGrant* grant,
                                                  size_t budget_hint) {
  size_t slab = TileArena::kDefaultInitialSlabBytes;
  if (budget_hint > 0 && budget_hint < slab) {
    slab = std::max<size_t>(256, budget_hint);
  }
  if (grant != nullptr && !grant->Unlimited()) {
    const size_t op = grant->OperatorBudgetBytes();
    if (op > 0 && op < slab) {
      slab = std::max<size_t>(256, op);
    }
  }
  return std::make_shared<TileArena>(grant, TileArenaBilling::kGrantOrGlobal,
                                     slab);
}

}  // namespace

PartitionLeafSet::PartitionLeafSet(PartitionLeafSet&& other) noexcept
    : leaves(std::move(other.leaves)),
      store_(other.store_),
      store_alive_(std::move(other.store_alive_)),
      grant_cache_(std::move(other.grant_cache_)),
      adopted_caches_(std::move(other.adopted_caches_)) {
  other.store_ = nullptr;
  other.grant_cache_.reset();
  other.adopted_caches_.clear();
}

PartitionLeafSet& PartitionLeafSet::operator=(
    PartitionLeafSet&& other) noexcept {
  if (this != &other) {
    DropAll();
    leaves = std::move(other.leaves);
    store_ = other.store_;
    store_alive_ = std::move(other.store_alive_);
    grant_cache_ = std::move(other.grant_cache_);
    adopted_caches_ = std::move(other.adopted_caches_);
    other.store_ = nullptr;
    other.grant_cache_.reset();
    other.adopted_caches_.clear();
  }
  return *this;
}

StatusOr<int32_t> PartitionLeafSet::AdoptGrantCache(
    QueryMemoryGrant::LocalBatchCache&& cache) {
  cache.FlushUnusedCache();
  const auto idx = static_cast<int32_t>(adopted_caches_.size());
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    adopted_caches_.push_back(std::move(cache));
    return Status::kSuccess;
  }));
  return idx;
}

Status PartitionLeafSet::AdoptFrom(PartitionLeafSet&& other) {
  if (this == &other) {
    return Status::kSuccess;
  }
  const size_t add_caches =
      (other.grant_cache_.has_value() ? size_t{1} : size_t{0}) +
      other.adopted_caches_.size();
  // Reserve both vectors before moving any element out of `other` so OOM
  // leaves both sets intact (strong guarantee).
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    if (add_caches > 0) {
      ReserveGeometric(adopted_caches_, add_caches);
    }
    ReserveGeometric(leaves, other.leaves.size());
    return Status::kSuccess;
  }));
  if (store_ == nullptr && other.store_ != nullptr) {
    store_ = other.store_;
    store_alive_ = std::move(other.store_alive_);
  }
  int32_t base_idx = -1;
  if (other.grant_cache_.has_value()) {
    other.grant_cache_->FlushUnusedCache();
    base_idx = static_cast<int32_t>(adopted_caches_.size());
    adopted_caches_.push_back(std::move(*other.grant_cache_));
    other.grant_cache_.reset();
  }
  const auto adopted_offset = static_cast<int32_t>(adopted_caches_.size());
  for (auto& c : other.adopted_caches_) {
    adopted_caches_.push_back(std::move(c));
  }
  other.adopted_caches_.clear();
  for (PartitionLeaf& leaf : other.leaves) {
    if (leaf.cache_index >= 0) {
      leaf.cache_index += adopted_offset;
    } else if (base_idx >= 0 && leaf.in_memory && !leaf.columnar) {
      leaf.cache_index = base_idx;
    }
    leaves.push_back(std::move(leaf));
  }
  other.leaves.clear();
  return Status::kSuccess;
}

void PartitionLeafSet::DropLeaf(size_t index) noexcept {
  if (index >= leaves.size()) {
    return;
  }
  PartitionLeaf& leaf = leaves[index];
  SpillStore::DropSegmentIfAlive(store_, store_alive_, leaf.segment_id);
  leaf.segment_id = kInvalidSpillSegmentId;
  std::vector<Row>().swap(leaf.memory_rows);
  std::vector<TileView>().swap(leaf.memory_tiles);
  leaf.memory_arena.reset();
  if (leaf.in_memory && !leaf.columnar) {
    if (leaf.cache_index >= 0 &&
        static_cast<size_t>(leaf.cache_index) < adopted_caches_.size()) {
      adopted_caches_[leaf.cache_index].Release(leaf.estimated_bytes);
      adopted_caches_[leaf.cache_index].FlushUnusedCache();
    } else if (grant_cache_.has_value()) {
      grant_cache_->Release(leaf.estimated_bytes);
      grant_cache_->FlushUnusedCache();
    }
  }
  leaf.cache_index = -1;
  leaf.in_memory = false;
  leaf.columnar = false;
  leaf.row_count = 0;
  leaf.estimated_bytes = 0;
}

void PartitionLeafSet::DropAll() noexcept {
  for (PartitionLeaf& leaf : leaves) {
    SpillStore::DropSegmentIfAlive(store_, store_alive_, leaf.segment_id);
    leaf.segment_id = kInvalidSpillSegmentId;
    std::vector<Row>().swap(leaf.memory_rows);
    std::vector<TileView>().swap(leaf.memory_tiles);
    leaf.memory_arena.reset();
  }
  std::vector<PartitionLeaf>().swap(leaves);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
  for (auto& c : adopted_caches_) {
    c.ReleaseAll();
  }
  adopted_caches_.clear();
}

uint32_t RecursivePartitioner::ComputeFanoutBits(
    size_t budget_bytes, size_t* writer_buf_bytes_out) noexcept {
  if (budget_bytes == 0 || budget_bytes >= (8ULL << 20)) {
    *writer_buf_bytes_out = 32ULL << 10;
    return 6;
  }
  if (budget_bytes >= (2ULL << 20)) {
    *writer_buf_bytes_out = 32ULL << 10;
    return 5;
  }
  if (budget_bytes >= (512ULL << 10)) {
    *writer_buf_bytes_out = 16ULL << 10;
    return 4;
  }
  *writer_buf_bytes_out = std::min<size_t>(16384, budget_bytes / 8);
  return 2;
}

uint32_t RecursivePartitioner::RadixBucketAtOffset(
    uint64_t hash, uint64_t bit_offset, uint32_t fanout_bits) noexcept {
  const uint32_t bits = std::clamp<uint32_t>(fanout_bits, 1U, 8U);
  if (bit_offset <= HashSpec::kRadixBits - bits) {
    return HashSpec::Radix(hash, bits, static_cast<unsigned>(bit_offset));
  }
  // Beyond the 16-bit K14 radix slice [48..63], remix so deeper recursion
  // stays independent of Salt16 [32..47] and Bucket [0..31].
  return HashSpec::Radix(MixHashWithDepth(hash, bit_offset), bits);
}

uint32_t RecursivePartitioner::RadixBucket(uint64_t hash, uint32_t depth,
                                           uint32_t fanout_bits) noexcept {
  const uint32_t bits = std::clamp<uint32_t>(fanout_bits, 1U, 8U);
  return RadixBucketAtOffset(hash, static_cast<uint64_t>(depth) * bits, bits);
}

RecursivePartitioner::RecursivePartitioner(Options options, RowHashFn hash_fn)
    : options_(options),
      store_alive_((options.spill_store != nullptr)
                       ? options.spill_store->LifetimeToken()
                       : SpillStore::LifetimeTokenHandle{}),
      hash_fn_(std::move(hash_fn)) {
  InitGrantCache();
  InitSwcJit();
}

RecursivePartitioner::RecursivePartitioner(Options options,
                                           TileHashFn tile_hash_fn)
    : options_(options),
      store_alive_((options.spill_store != nullptr)
                       ? options.spill_store->LifetimeToken()
                       : SpillStore::LifetimeTokenHandle{}),
      tile_hash_fn_(std::move(tile_hash_fn)) {
  InitGrantCache();
  InitSwcJit();
}

void RecursivePartitioner::InitGrantCache() noexcept {
  if (options_.grant != nullptr) {
    const size_t refill =
        options_.memory_budget_bytes > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(65536, options_.memory_budget_bytes / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(options_.grant, refill);
  }
}

void RecursivePartitioner::InitSwcJit() noexcept {
  swc_jit_enabled_ = JitInt64Kernels::Available() &&
                     !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
                     StageEvalEnabled();
}

RecursivePartitioner::~RecursivePartitioner() { CleanupInternal(); }

size_t RecursivePartitioner::EffectiveBudgetBytes() const noexcept {
  size_t b = options_.memory_budget_bytes;
  if (options_.grant != nullptr) {
    const size_t grant_op = options_.grant->OperatorBudgetBytes();
    if (b == 0 || grant_op < b) {
      b = grant_op;
    }
  }
  return b;
}

size_t RecursivePartitioner::BoundWriterBufferByGrant(
    size_t fanout, size_t writer_buf) const noexcept {
  if (writer_buf == 0 || fanout == 0 || options_.grant == nullptr ||
      options_.grant->Unlimited()) {
    return writer_buf;
  }
  const size_t granted = options_.grant->GrantedBytes();
  const size_t total_used = options_.grant->UsedBytes();
  size_t my_used = 0;
  if (grant_cache_.has_value()) {
    const size_t held = grant_cache_->HeldBytes();
    const size_t cached = grant_cache_->CachedBytes();
    my_used = cached > std::numeric_limits<size_t>::max() - held
                  ? std::numeric_limits<size_t>::max()
                  : held + cached;
  }
  const size_t other_used = total_used > my_used ? (total_used - my_used) : 0;
  const size_t avail = granted > other_used ? (granted - other_used) : 0;
  return std::min(writer_buf, (avail / 2) / fanout);
}

size_t RecursivePartitioner::EncodeScratchTrimThreshold(
    size_t writer_buf) const noexcept {
  const size_t budget = EffectiveBudgetBytes();
  const size_t base =
      budget > 0 ? std::max<size_t>(
                       kPartitionWriteBatchBytes,
                       std::min<size_t>(budget, kPartitionWriteBatchBytes * 4))
                 : (kPartitionWriteBatchBytes * 4);
  const size_t doubled_buf = writer_buf > std::numeric_limits<size_t>::max() / 2
                                 ? std::numeric_limits<size_t>::max()
                                 : writer_buf * 2;
  return std::max(base, doubled_buf);
}

void RecursivePartitioner::TrimEncodeScratch(std::string* scratch,
                                             size_t writer_buf) const noexcept {
  if (scratch == nullptr) {
    return;
  }
  scratch->clear();
  if (scratch->capacity() > EncodeScratchTrimThreshold(writer_buf)) {
    std::string().swap(*scratch);
  }
}

void RecursivePartitioner::FlushPeakMemoryMetric() noexcept {
  if (peak_mem_bytes_ > last_reported_peak_bytes_) {
    last_reported_peak_bytes_ = peak_mem_bytes_;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(peak_mem_bytes_);
  }
}

void RecursivePartitioner::CleanupInternal() noexcept {
  FlushPeakMemoryMetric();
  for (BucketWriter& bw : root_writers_) {
    if (bw.writer != nullptr) {
      bw.writer->Abort();
    }
  }
  root_writers_.clear();
  for (const PendingPartition& part : pending_partitions_) {
    SpillStore::DropSegmentIfAlive(options_.spill_store, store_alive_,
                                   part.segment_id);
  }
  pending_partitions_.clear();
  completed_leaves_.DropAll();
  std::vector<Row>().swap(mem_rows_);
  std::vector<TileView>().swap(mem_tiles_);
  mem_tile_arena_.reset();
  std::string().swap(encode_scratch_);
  mem_bytes_ = 0;
  root_writer_buf_bytes_ = 0;
  root_writer_reserved_bytes_ = 0;
  root_writers_unreserved_ = false;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  for (auto& k : swc_jit_kernels_) {
    k.reset();
  }
}

void RecursivePartitioner::Reset() noexcept {
  CleanupInternal();
  if (!grant_cache_.has_value()) {
    InitGrantCache();
  }
  InitSwcJit();
  input_mode_ = InputMode::kUnset;
  peak_mem_bytes_ = 0;
  last_reported_peak_bytes_ = 0;
  total_rows_ = 0;
  max_observed_depth_ = 0;
  skew_fallback_count_ = 0;
  spilled_ = false;
  finalization_started_ = false;
  finalized_ = false;
}

Status RecursivePartitioner::FlushBucket(BucketWriter* bucket,
                                         std::string* scratch,
                                         size_t writer_buf) {
  if (bucket->failed_status != Status::kSuccess) {
    return bucket->failed_status;
  }
  if (bucket->batch.empty()) {
    return Status::kSuccess;
  }
  const Status status =
      WriteRowBlock(bucket->writer.get(), bucket->batch, scratch);
  TrimEncodeScratch(scratch, writer_buf);
  if (status != Status::kSuccess) {
    return PoisonBucket(bucket, status);
  }
  bucket->batch.clear();
  bucket->batch_bytes = 0;
  if (bucket->batch_reserved_bytes > 0 && grant_cache_.has_value()) {
    grant_cache_->Release(bucket->batch_reserved_bytes);
  }
  bucket->batch_reserved_bytes = 0;
  return Status::kSuccess;
}

Status RecursivePartitioner::WriteRowToBucket(BucketWriter* bucket, Row&& row,
                                              size_t est_bytes,
                                              std::string* scratch,
                                              size_t writer_buf,
                                              bool flush_writer_if_unreserved) {
  if (bucket->failed_status != Status::kSuccess) {
    return bucket->failed_status;
  }
  size_t row_reserved = 0;
  if (grant_cache_.has_value()) {
    if (grant_cache_->Reserve(est_bytes)) {
      row_reserved = est_bytes;
    } else if (!bucket->batch.empty()) {
      RETURN_IF_FAIL(FlushBucket(bucket, scratch, writer_buf));
      RETURN_IF_FAIL(
          FlushBucketWriterIfNeeded(bucket, flush_writer_if_unreserved));
      if (grant_cache_.has_value() && grant_cache_->Reserve(est_bytes)) {
        row_reserved = est_bytes;
      }
    }
    if (row_reserved == 0 && est_bytes > 0) {
      const Status write_st = WriteRowBlock(
          bucket->writer.get(), std::span<const Row>(&row, 1), scratch);
      TrimEncodeScratch(scratch, writer_buf);
      if (write_st != Status::kSuccess) {
        return PoisonBucket(bucket, write_st);
      }
      RETURN_IF_FAIL(
          FlushBucketWriterIfNeeded(bucket, flush_writer_if_unreserved));
      bucket->estimated_bytes += est_bytes;
      ++bucket->row_count;
      return Status::kSuccess;
    }
  }
  return RunAllocSafeWithRollback(
      [&]() -> Status {
        bucket->batch.push_back(std::move(row));
        bucket->estimated_bytes += est_bytes;
        ++bucket->row_count;
        bucket->batch_bytes += est_bytes;
        bucket->batch_reserved_bytes += row_reserved;
        if (bucket->batch.size() >= kPartitionWriteBatchRows ||
            bucket->batch_bytes >= kPartitionWriteBatchBytes) {
          Status flush_status = FlushBucket(bucket, scratch, writer_buf);
          if (flush_status != Status::kSuccess) {
            if (!bucket->batch.empty()) {
              bucket->batch.pop_back();
              bucket->estimated_bytes -= est_bytes;
              --bucket->row_count;
              bucket->batch_bytes -= est_bytes;
              if (row_reserved > 0 && grant_cache_.has_value()) {
                bucket->batch_reserved_bytes -= row_reserved;
                grant_cache_->Release(row_reserved);
              }
            }
            return flush_status;
          }
          RETURN_IF_FAIL(
              FlushBucketWriterIfNeeded(bucket, flush_writer_if_unreserved));
        }
        return Status::kSuccess;
      },
      [&]() noexcept {
        if (row_reserved > 0 && grant_cache_.has_value()) {
          grant_cache_->Release(row_reserved);
        }
      },
      "RecursivePartitioner WriteRowToBucket out of memory",
      StatusCode::kTooBigData);
}

StatusOr<uint64_t> RecursivePartitioner::HashRow(const Row& row) {
  if (!hash_fn_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RecursivePartitioner missing row hash function");
  }
  return RunExceptionSafe([&]() -> StatusOr<uint64_t> { return hash_fn_(row); },
                          "partition hash function out of memory");
}

Status RecursivePartitioner::HashTile(const TileView& tile,
                                      uint64_t* out_hashes) {
  if (tile.Empty()) {
    return Status::kSuccess;
  }
  if (tile_hash_fn_) {
    return RunExceptionSafe(
        [&]() -> Status {
          tile_hash_fn_(tile, out_hashes);
          return Status::kSuccess;
        },
        "partition tile hash function out of memory");
  }
  if (!hash_fn_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RecursivePartitioner missing tile hash function");
  }
  const uint32_t n = tile.Size();
  for (uint32_t r = 0; r < n; ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    ASSIGN_OR_RETURN(uint64_t, h, HashRow(tile.RowAt(r)));
    out_hashes[r] = h;
  }
  return Status::kSuccess;
}

Status RecursivePartitioner::ScatterTileToBuckets(
    const TileView& tile, std::span<const uint64_t> hashes, uint32_t bit_offset,
    uint32_t fanout_bits, size_t writer_buf, std::vector<BucketWriter>* writers,
    std::string* scratch, bool flush_writer_if_unreserved) {
  return RunAllocSafe(
      [&]() -> Status {
        const uint32_t n = tile.Size();
        if (n == 0) {
          return Status::kSuccess;
        }
        const size_t fanout = size_t{1} << fanout_bits;
        if (writers->size() < fanout || hashes.size() < n) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "invalid bucket or hash span in ScatterTileToBuckets");
        }
        const size_t tile_bytes = EstimateTileMemoryBytes(tile);
        const size_t max_frame = writer_buf > 0
                                     ? std::max<size_t>(4096, writer_buf)
                                     : kPartitionWriteBatchBytes;
        const bool has_sel = tile.HasSelection();
        const uint32_t* base_sel = tile.SelectionData();
        auto mapped_row = [&](uint32_t r) noexcept -> uint32_t {
          return has_sel ? base_sel[r] : r;
        };

        auto emit_buckets = [&](const uint32_t* scattered,
                                auto count_at) -> Status {
          for (size_t b = 0; b < fanout; ++b) {
            const size_t b_begin = count_at(b);
            const size_t b_end = count_at(b + 1);
            if (b_begin == b_end) {
              continue;
            }
            BucketWriter& bw = (*writers)[b];
            if (bw.failed_status != Status::kSuccess) {
              return bw.failed_status;
            }
            const size_t cnt = b_end - b_begin;
            TileView sel_view = tile;
            sel_view.SetSelection(scattered + b_begin,
                                  static_cast<uint32_t>(cnt));
            const Status st =
                WriteTile(bw.writer.get(), sel_view, scratch, max_frame);
            TrimEncodeScratch(scratch, writer_buf);
            if (st != Status::kSuccess) {
              return PoisonBucket(&bw, st);
            }
            RETURN_IF_FAIL(
                FlushBucketWriterIfNeeded(&bw, flush_writer_if_unreserved));
            const uint64_t est =
                (tile_bytes / n) * cnt + ((tile_bytes % n) * cnt) / n;
            bw.estimated_bytes += std::max<uint64_t>(1, est);
            bw.row_count += cnt;
          }
          return Status::kSuccess;
        };

        // L8b/L23: Use JitSwcScatterStage only within K14's 16-bit radix slice
        // [48..63]; deeper offsets remix via MixHashWithDepth in
        // RadixBucketAtOffset and fall back to ScatterRowIndicesWithSwc.
        bool force_stack_chunk = false;
        const bool jit_swc_eligible =
            swc_jit_enabled_ && n >= ooc::kSwcRadixMinRows &&
            fanout_bits >= SwcScatterDesc::kMinFanoutBits &&
            fanout_bits <= SwcScatterDesc::kMaxFanoutBits &&
            bit_offset <= HashSpec::kRadixBits - fanout_bits;
        if (jit_swc_eligible) {
          std::optional<QueryMemoryGrant::LocalBatchCache> out_cache;
          std::optional<QueryMemoryGrant::LocalBatchCache> swc_cache;
          const size_t out_bytes =
              SaturatedMul(static_cast<size_t>(n), sizeof(uint32_t));
          const bool out_reserved =
              options_.grant == nullptr ||
              (out_cache.emplace(options_.grant, /*refill_bytes=*/0),
               out_cache->Reserve(out_bytes));
          if (!out_reserved) {
            out_cache.reset();
          }
          if (out_reserved && ooc::SwcPolicy::TryReserve(
                                  1, fanout, options_.grant, &swc_cache)) {
            const bool has_phys = has_sel && base_sel != nullptr;
            const size_t k_idx = has_phys ? 1U : 0U;
            if (!swc_jit_kernels_[k_idx].has_value()) {
              const auto kernel = JitSwcScatterStage::SelectKernel(
                  /*has_bloom=*/false, has_phys);
              swc_jit_kernels_[k_idx] = JitSwcScatterStage::Acquire(kernel);
            }
            if (swc_jit_kernels_[k_idx].has_value()) {
              const JitSwcScatterStage& jit = *swc_jit_kernels_[k_idx];
              std::unique_ptr<SwcScatterLine[]> swc_lines(
                  new (std::nothrow) SwcScatterLine[fanout]);
              if (swc_lines != nullptr &&
                  (reinterpret_cast<uintptr_t>(swc_lines.get()) &
                   (ooc::SwcPolicy::kCacheLineBytes - 1U)) == 0U) {
                auto run_jit = [&](uint32_t* scattered_ptr) -> Status {
                  std::array<uint32_t, kMaxSwcFanout + 1> counts_u32{};
                  std::array<uint32_t, kMaxSwcFanout> cursors_u32{};
                  std::array<uint32_t, kMaxSwcFanout> swc_counts_u32{};
                  const uint32_t shift =
                      static_cast<uint32_t>(64U - bit_offset - fanout_bits);
                  const SwcScatterDesc desc{
                      .hashes = hashes.data(),
                      .phys_rows = has_phys ? base_sel : nullptr,
                      .bloom_words = nullptr,
                      .bloom_mask = 0,
                      .counts = counts_u32.data(),
                      .cursors = cursors_u32.data(),
                      .scattered_out = scattered_ptr,
                      .swc_lines = swc_lines[0].values.data(),
                      .swc_counts = swc_counts_u32.data(),
                      .out_rejected = nullptr,
                      .count = n,
                      .fanout_bits = fanout_bits,
                      .bit_offset = shift,
                  };
                  (void)jit.Scatter(desc);
                  swc_lines.reset();
                  swc_cache.reset();
                  return emit_buckets(scattered_ptr,
                                      [&](size_t b) noexcept -> size_t {
                                        return counts_u32[b];
                                      });
                };
                if (n <= kDefaultVectorSize) {
                  std::array<uint32_t, kDefaultVectorSize> scattered_arr{};
                  return run_jit(scattered_arr.data());
                }
                std::vector<uint32_t> scattered_vec;
                try {
                  scattered_vec.resize(n);
                } catch (const std::bad_alloc&) {
                  force_stack_chunk = true;
                }
                if (!force_stack_chunk) {
                  return run_jit(scattered_vec.data());
                }
              }
            }
          }
        }

        auto scatter_range = [&](uint32_t begin, uint32_t end,
                                 uint32_t* bucket_ids, uint32_t* phys_rows,
                                 uint32_t* scattered, size_t* counts,
                                 size_t* cursor) -> Status {
          const uint32_t cnt_total = end - begin;
          for (uint32_t i = 0; i < cnt_total; ++i) {
            bucket_ids[i] =
                RadixBucketAtOffset(hashes[begin + i], bit_offset, fanout_bits);
            phys_rows[i] = mapped_row(begin + i);
          }
          (void)ooc::ScatterRowIndicesWithSwc(
              fanout, std::span<const uint32_t>(bucket_ids, cnt_total),
              std::span<const uint32_t>(phys_rows, cnt_total), options_.grant,
              counts, cursor, scattered);
          return emit_buckets(scattered, [&](size_t b) noexcept -> size_t {
            return counts[b];
          });
        };

        constexpr uint32_t kStackChunk = 64;
        std::array<size_t, kMaxSwcFanout + 1> counts_arr{};
        std::array<size_t, kMaxSwcFanout + 1> cursor_arr{};
        if (n <= kStackChunk && fanout <= kMaxSwcFanout) {
          std::array<uint32_t, kStackChunk> bucket_ids_arr{};
          std::array<uint32_t, kStackChunk> phys_rows_arr{};
          std::array<uint32_t, kStackChunk> scattered_arr{};
          return scatter_range(0, n, bucket_ids_arr.data(),
                               phys_rows_arr.data(), scattered_arr.data(),
                               counts_arr.data(), cursor_arr.data());
        }

        const size_t row_scratch_bytes =
            SaturatedMul(static_cast<size_t>(n), 3 * sizeof(uint32_t));
        const size_t fanout_scratch_bytes =
            fanout > kMaxSwcFanout
                ? SaturatedMul(fanout + 1, 2 * sizeof(size_t))
                : 0;
        const size_t scratch_bytes =
            row_scratch_bytes >
                    std::numeric_limits<size_t>::max() - fanout_scratch_bytes
                ? std::numeric_limits<size_t>::max()
                : row_scratch_bytes + fanout_scratch_bytes;

        std::optional<QueryMemoryGrant::LocalBatchCache> scratch_cache;
        bool reserved = !force_stack_chunk && (options_.grant == nullptr);
        if (!force_stack_chunk && options_.grant != nullptr) {
          scratch_cache.emplace(options_.grant, /*refill_bytes=*/0);
          reserved = scratch_cache->Reserve(scratch_bytes);
          if (!reserved) {
            scratch_cache.reset();
          }
        }
        if (force_stack_chunk || !reserved) {
          if (fanout > kMaxSwcFanout) {
            return StatusError(
                StatusCode::kMemoryLimitExceeded,
                "RecursivePartitioner scatter scratch exceeded grant");
          }
          std::array<uint32_t, kStackChunk> bucket_ids_arr{};
          std::array<uint32_t, kStackChunk> phys_rows_arr{};
          std::array<uint32_t, kStackChunk> scattered_arr{};
          for (uint32_t begin = 0; begin < n; begin += kStackChunk) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            const uint32_t end = std::min<uint32_t>(n, begin + kStackChunk);
            RETURN_IF_FAIL(scatter_range(
                begin, end, bucket_ids_arr.data(), phys_rows_arr.data(),
                scattered_arr.data(), counts_arr.data(), cursor_arr.data()));
          }
          return Status::kSuccess;
        }

        std::vector<size_t> counts_vec;
        std::vector<size_t> cursor_vec;
        size_t* counts = counts_arr.data();
        size_t* cursor = cursor_arr.data();
        if (fanout > kMaxSwcFanout) {
          counts_vec.resize(fanout + 1);
          cursor_vec.resize(fanout + 1);
          counts = counts_vec.data();
          cursor = cursor_vec.data();
        }
        std::vector<uint32_t> bucket_ids(n);
        std::vector<uint32_t> phys_rows(n);
        std::vector<uint32_t> scattered(n);
        return scatter_range(0, n, bucket_ids.data(), phys_rows.data(),
                             scattered.data(), counts, cursor);
      },
      "RecursivePartitioner ScatterTileToBuckets out of memory",
      StatusCode::kTooBigData);
}

Status RecursivePartitioner::TransitionTilesToSpill() {
  return RunAllocSafe(
      [&]() -> Status {
        if (spilled_) {
          return Status::kSuccess;
        }
        if (options_.spill_store == nullptr) {
          return StatusError(StatusCode::kMemoryLimitExceeded,
                             "RecursivePartitioner exceeded budget with no "
                             "SpillStore configured");
        }
        size_t writer_buffer = 0;
        const uint32_t auto_bits =
            ComputeFanoutBits(EffectiveBudgetBytes(), &writer_buffer);
        const uint32_t fanout_bits =
            options_.fixed_root_fanout_bits > 0
                ? std::clamp<uint32_t>(options_.fixed_root_fanout_bits, 1U, 8U)
                : auto_bits;
        const size_t fanout = size_t{1} << fanout_bits;
        writer_buffer = BoundWriterBufferByGrant(fanout, writer_buffer);
        std::vector<BucketWriter> pending(fanout);
        for (BucketWriter& bucket : pending) {
          bucket.writer = std::make_unique<SpillSegmentWriter>(
              options_.spill_store, writer_buffer);
        }
        std::string scratch;
        std::vector<uint64_t> hashes;
        FlushPeakMemoryMetric();
        for (size_t i = 0; i < mem_tiles_.size(); ++i) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          const TileView& t = mem_tiles_[i];
          if (t.Empty()) {
            continue;
          }
          hashes.resize(t.Size());
          RETURN_IF_FAIL(HashTile(t, hashes.data()));
          RETURN_IF_FAIL(ScatterTileToBuckets(
              t, hashes, options_.initial_bit_offset, fanout_bits,
              writer_buffer, &pending, &scratch,
              /*flush_writer_if_unreserved=*/false));
        }
        for (size_t b = 0; b < fanout; ++b) {
          RETURN_IF_FAIL(pending[b].writer->Flush());
        }
        std::string().swap(scratch);

        root_writers_ = std::move(pending);
        root_fanout_bits_ = fanout_bits;
        root_writer_buf_bytes_ = writer_buffer;
        std::vector<TileView>().swap(mem_tiles_);
        mem_tile_arena_.reset();
        mem_bytes_ = 0;
        spilled_ = true;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
          ReserveIoBudget(&grant_cache_, fanout, writer_buffer,
                          &root_writer_reserved_bytes_,
                          &root_writers_unreserved_);
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner TransitionTilesToSpill out of memory",
      StatusCode::kTooBigData);
}

Status RecursivePartitioner::TransitionToSpill() {
  return RunAllocSafe(
      [&]() -> Status {
        if (spilled_) {
          return Status::kSuccess;
        }
        if (options_.spill_store == nullptr) {
          return StatusError(StatusCode::kMemoryLimitExceeded,
                             "RecursivePartitioner exceeded budget with no "
                             "SpillStore configured");
        }
        size_t writer_buffer = 0;
        const uint32_t auto_bits =
            ComputeFanoutBits(EffectiveBudgetBytes(), &writer_buffer);
        const uint32_t fanout_bits =
            options_.fixed_root_fanout_bits > 0
                ? std::clamp<uint32_t>(options_.fixed_root_fanout_bits, 1U, 8U)
                : auto_bits;
        const size_t fanout = size_t{1} << fanout_bits;
        writer_buffer = BoundWriterBufferByGrant(fanout, writer_buffer);
        std::vector<BucketWriter> pending(fanout);
        for (BucketWriter& bucket : pending) {
          bucket.writer = std::make_unique<SpillSegmentWriter>(
              options_.spill_store, writer_buffer);
        }
        std::vector<PendingBatch> pending_batches(fanout);
        std::string scratch;
        auto flush_pending_batch = [&](size_t bucket_idx) -> Status {
          PendingBatch& pb = pending_batches[bucket_idx];
          if (pb.indices.empty()) {
            return Status::kSuccess;
          }
          const Status st =
              WriteIndexedRowBlock(pending[bucket_idx].writer.get(), mem_rows_,
                                   pb.indices, &scratch);
          TrimEncodeScratch(&scratch, writer_buffer);
          RETURN_IF_FAIL(st);
          pb.indices.clear();
          pb.bytes = 0;
          return Status::kSuccess;
        };
        FlushPeakMemoryMetric();
        for (size_t i = 0; i < mem_rows_.size(); ++i) {
          if ((i & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const Row& row = mem_rows_[i];
          ASSIGN_OR_RETURN(uint64_t, row_hash, HashRow(row));
          const uint32_t bucket = RadixBucketAtOffset(
              row_hash, options_.initial_bit_offset, fanout_bits);
          BucketWriter& writer = pending[bucket];
          const size_t row_bytes = EstimateRowMemoryBytes(row);
          if (row_bytes >= kPartitionWriteBatchBytes) {
            RETURN_IF_FAIL(flush_pending_batch(bucket));
            const Status st = WriteRowBlock(
                writer.writer.get(), std::span<const Row>(&row, 1), &scratch);
            TrimEncodeScratch(&scratch, writer_buffer);
            RETURN_IF_FAIL(st);
            writer.estimated_bytes += row_bytes;
            ++writer.row_count;
          } else {
            PendingBatch& pb = pending_batches[bucket];
            pb.indices.push_back(i);
            pb.bytes += row_bytes;
            writer.estimated_bytes += row_bytes;
            ++writer.row_count;
            if (pb.indices.size() >= kPartitionWriteBatchRows ||
                pb.bytes >= kPartitionWriteBatchBytes) {
              RETURN_IF_FAIL(flush_pending_batch(bucket));
            }
          }
        }
        for (size_t bucket_idx = 0; bucket_idx < fanout; ++bucket_idx) {
          RETURN_IF_FAIL(flush_pending_batch(bucket_idx));
          RETURN_IF_FAIL(pending[bucket_idx].writer->Flush());
        }
        std::string().swap(scratch);

        root_writers_ = std::move(pending);
        root_fanout_bits_ = fanout_bits;
        root_writer_buf_bytes_ = writer_buffer;
        std::vector<Row>().swap(mem_rows_);
        mem_bytes_ = 0;
        spilled_ = true;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
          ReserveIoBudget(&grant_cache_, fanout, writer_buffer,
                          &root_writer_reserved_bytes_,
                          &root_writers_unreserved_);
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner TransitionToSpill out of memory",
      StatusCode::kTooBigData);
}

Status RecursivePartitioner::AddRow(const Row& row) {
  return RunAllocSafe(
      [&]() -> Status {
        Row copy = row;
        return AddRow(std::move(copy));
      },
      "RecursivePartitioner AddRow out of memory", StatusCode::kTooBigData);
}

Status RecursivePartitioner::AddRow(Row&& row) {
  if (input_mode_ == InputMode::kTile) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot mix AddRow and AddTile in RecursivePartitioner");
  }
  input_mode_ = InputMode::kRow;
  if (options_.spill_store != nullptr && store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if (finalization_started_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot AddRow after partition finalization starts");
  }
  if ((total_rows_ & 4095U) == 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  const size_t row_bytes = EstimateRowMemoryBytes(row);
  if (!spilled_) {
    const size_t budget = EffectiveBudgetBytes();
    const bool need_spill =
        options_.force_spill ||
        ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
        (budget > 0 &&
         (row_bytes > budget || mem_bytes_ > budget - row_bytes)) ||
        (grant_cache_.has_value() && !grant_cache_->Reserve(row_bytes));
    if (!need_spill) {
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            mem_rows_.push_back(std::move(row));
            return Status::kSuccess;
          },
          [&]() noexcept {
            if (grant_cache_) {
              grant_cache_->Release(row_bytes);
            }
          },
          "RecursivePartitioner in-memory row buffer out of memory",
          StatusCode::kTooBigData));
      ++total_rows_;
      mem_bytes_ += row_bytes;
      if (mem_bytes_ > peak_mem_bytes_) {
        peak_mem_bytes_ = mem_bytes_;
        if (peak_mem_bytes_ >=
            last_reported_peak_bytes_ + kPeakReportStepBytes) {
          last_reported_peak_bytes_ = peak_mem_bytes_;
          ProcessMemoryBudget::Global().RecordOperatorPeakBytes(
              peak_mem_bytes_);
        }
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(TransitionToSpill());
  }

  ASSIGN_OR_RETURN(uint64_t, row_hash, HashRow(row));
  const uint32_t bucket = RadixBucketAtOffset(
      row_hash, options_.initial_bit_offset, root_fanout_bits_);
  RETURN_IF_FAIL(WriteRowToBucket(
      &root_writers_[bucket], std::move(row), row_bytes, &encode_scratch_,
      root_writer_buf_bytes_, root_writers_unreserved_));
  ++total_rows_;
  return Status::kSuccess;
}

StatusOr<bool> RecursivePartitioner::TryBufferTileInMemory(
    const TileView& tile) {
  const size_t tile_bytes = EstimateTileMemoryBytes(tile);
  const size_t budget = EffectiveBudgetBytes();
  const bool need_spill =
      options_.force_spill ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (budget > 0 &&
       (tile_bytes > budget || mem_bytes_ > budget - tile_bytes)) ||
      (options_.grant != nullptr && options_.grant->SpillRequested());
  if (need_spill) {
    return false;
  }
  if (!mem_tile_arena_) {
    mem_tile_arena_ =
        MakePartitionTileArena(options_.grant, EffectiveBudgetBytes());
  }
  TileView owned;
  const Status cs = tile.CompactInto(*mem_tile_arena_, &owned,
                                     /*copy_strings=*/true,
                                     /*preserve_dict=*/true);
  if (!cs.ok()) {
    if (cs.GetCode() == StatusCode::kMemoryLimitExceeded &&
        options_.spill_store != nullptr) {
      return false;
    }
    return cs;
  }
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        ReserveGeometric(mem_tiles_, 1);
        mem_tiles_.push_back(std::move(owned));
        return Status::kSuccess;
      },
      "RecursivePartitioner in-memory tile buffer out of memory",
      StatusCode::kTooBigData));
  total_rows_ += tile.Size();
  mem_bytes_ += tile_bytes;
  if (mem_bytes_ > peak_mem_bytes_) {
    peak_mem_bytes_ = mem_bytes_;
    if (peak_mem_bytes_ >= last_reported_peak_bytes_ + kPeakReportStepBytes) {
      last_reported_peak_bytes_ = peak_mem_bytes_;
      ProcessMemoryBudget::Global().RecordOperatorPeakBytes(peak_mem_bytes_);
    }
  }
  return true;
}

Status RecursivePartitioner::AddTile(const TileView& tile) {
  if (input_mode_ == InputMode::kRow) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot mix AddRow and AddTile in RecursivePartitioner");
  }
  input_mode_ = InputMode::kTile;
  if (options_.spill_store != nullptr && store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if (finalization_started_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot AddTile after partition finalization starts");
  }
  if (!tile.Valid()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid TileView in RecursivePartitioner::AddTile");
  }
  if (tile.Empty()) {
    return Status::kSuccess;
  }
  if (!spilled_) {
    ASSIGN_OR_RETURN(bool, buffered, TryBufferTileInMemory(tile));
    if (buffered) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(TransitionTilesToSpill());
  }
  std::vector<uint64_t> hashes;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        hashes.resize(tile.Size());
        return Status::kSuccess;
      },
      "RecursivePartitioner AddTile hash allocation out of memory",
      StatusCode::kTooBigData));
  RETURN_IF_FAIL(HashTile(tile, hashes.data()));
  return AddTile(tile, hashes);
}

Status RecursivePartitioner::AddTile(const TileView& tile,
                                     std::span<const uint64_t> hashes) {
  if (input_mode_ == InputMode::kRow) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot mix AddRow and AddTile in RecursivePartitioner");
  }
  input_mode_ = InputMode::kTile;
  if (options_.spill_store != nullptr && store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if (finalization_started_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot AddTile after partition finalization starts");
  }
  if (!tile.Valid() || hashes.size() < tile.Size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid TileView or hash span in AddTile");
  }
  if (tile.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  if (!spilled_) {
    ASSIGN_OR_RETURN(bool, buffered, TryBufferTileInMemory(tile));
    if (buffered) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(TransitionTilesToSpill());
  }
  RETURN_IF_FAIL(ScatterTileToBuckets(tile, hashes, options_.initial_bit_offset,
                                      root_fanout_bits_, root_writer_buf_bytes_,
                                      &root_writers_, &encode_scratch_,
                                      root_writers_unreserved_));
  total_rows_ += tile.Size();
  return Status::kSuccess;
}

Status RecursivePartitioner::SplitOversizedTilePartition(
    const PendingPartition& part, uint32_t fanout_bits, size_t writer_buf,
    std::vector<PendingPartition>* children_out) {
  return RunAllocSafe(
      [&]() -> Status {
        const size_t fanout = size_t{1} << fanout_bits;
        const size_t bounded_writer_buf =
            BoundWriterBufferByGrant(fanout + 1, writer_buf);
        bool flush_writer_if_unreserved = false;
        ReserveIoBudget(&grant_cache_, fanout + 1, bounded_writer_buf, nullptr,
                        &flush_writer_if_unreserved);
        const ScopeExit split_grant_guard([&]() noexcept {
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
        });

        std::vector<BucketWriter> writers(fanout);
        for (size_t i = 0; i < fanout; ++i) {
          writers[i].writer = std::make_unique<SpillSegmentWriter>(
              options_.spill_store, bounded_writer_buf);
        }

        SpillSegmentReader reader(options_.spill_store, part.segment_id,
                                  bounded_writer_buf);
        const auto read_arena_ptr =
            MakePartitionTileArena(options_.grant, EffectiveBudgetBytes());
        TileArena& read_arena = *read_arena_ptr;
        TileView tile;
        std::string read_scratch;
        std::string write_scratch;
        std::vector<uint64_t> hashes;
        const uint32_t next_depth = part.depth + 1;
        while (true) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          tile.Reset();
          read_arena.Reset();
          ASSIGN_OR_RETURN(
              bool, has_more,
              ReadTile(&reader, read_arena, &tile, &read_scratch,
                       ChunkDecodeOptions{.populate_zone_maps = false}));
          if (!has_more) {
            break;
          }
          if (tile.Empty()) {
            continue;
          }
          hashes.resize(tile.Size());
          RETURN_IF_FAIL(HashTile(tile, hashes.data()));
          RETURN_IF_FAIL(ScatterTileToBuckets(
              tile, hashes, part.bit_offset, fanout_bits, bounded_writer_buf,
              &writers, &write_scratch, flush_writer_if_unreserved));
        }

        ReserveGeometric(*children_out, writers.size());
        for (BucketWriter& bw : writers) {
          if (bw.row_count == 0) {
            continue;
          }
          RETURN_IF_FAIL(bw.writer->Flush());
          ASSIGN_OR_RETURN(SpillSegmentId, id, bw.writer->Finish(false));
          OocQueryScope::RecordSpillPartition(bw.writer->BytesWritten(),
                                              /*repartition=*/true);
          children_out->push_back(PendingPartition{
              .segment_id = id,
              .row_count = bw.row_count,
              .estimated_bytes = bw.estimated_bytes,
              .parent_bytes = part.estimated_bytes,
              .depth = next_depth,
              .bit_offset = part.bit_offset + fanout_bits,
              .columnar = true,
              .root_bucket = part.root_bucket,
              .has_root_bucket = part.has_root_bucket,
              .root_fanout_bits = part.root_fanout_bits,
          });
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner SplitOversizedTilePartition out of memory",
      StatusCode::kTooBigData);
}

Status RecursivePartitioner::SplitOversizedPartition(
    const PendingPartition& part, uint32_t fanout_bits, size_t writer_buf,
    std::vector<PendingPartition>* children_out) {
  return RunAllocSafe(
      [&]() -> Status {
        const size_t fanout = size_t{1} << fanout_bits;
        const size_t bounded_writer_buf =
            BoundWriterBufferByGrant(fanout + 1, writer_buf);
        bool flush_writer_if_unreserved = false;
        ReserveIoBudget(&grant_cache_, fanout + 1, bounded_writer_buf, nullptr,
                        &flush_writer_if_unreserved);
        const ScopeExit split_grant_guard([&]() noexcept {
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
        });

        std::vector<BucketWriter> writers(fanout);
        for (size_t i = 0; i < fanout; ++i) {
          writers[i].writer = std::make_unique<SpillSegmentWriter>(
              options_.spill_store, bounded_writer_buf);
        }

        SpillSegmentReader reader(options_.spill_store, part.segment_id,
                                  bounded_writer_buf);
        RowBlockStreamReader stream(&reader);
        const uint32_t next_depth = part.depth + 1;

        std::string scratch;
        Row row;
        size_t split_rows = 0;
        while (true) {
          if ((split_rows++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          ASSIGN_OR_RETURN(bool, has_more, stream.NextRow(&row));
          if (!has_more) {
            break;
          }
          ASSIGN_OR_RETURN(uint64_t, h, HashRow(row));
          const uint32_t bucket =
              RadixBucketAtOffset(h, part.bit_offset, fanout_bits);
          const size_t est = EstimateRowMemoryBytes(row);
          RETURN_IF_FAIL(WriteRowToBucket(&writers[bucket], std::move(row), est,
                                          &scratch, bounded_writer_buf,
                                          flush_writer_if_unreserved));
        }

        ReserveGeometric(*children_out, writers.size());
        for (BucketWriter& bw : writers) {
          if (bw.row_count == 0) {
            continue;
          }
          RETURN_IF_FAIL(FlushBucket(&bw, &scratch, bounded_writer_buf));
          ASSIGN_OR_RETURN(SpillSegmentId, id, bw.writer->Finish(false));
          OocQueryScope::RecordSpillPartition(bw.writer->BytesWritten(),
                                              /*repartition=*/true);
          children_out->push_back(PendingPartition{
              .segment_id = id,
              .row_count = bw.row_count,
              .estimated_bytes = bw.estimated_bytes,
              .parent_bytes = part.estimated_bytes,
              .depth = next_depth,
              .bit_offset = part.bit_offset + fanout_bits,
              .root_bucket = part.root_bucket,
              .has_root_bucket = part.has_root_bucket,
              .root_fanout_bits = part.root_fanout_bits,
          });
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner SplitOversizedPartition out of memory",
      StatusCode::kTooBigData);
}

Status RecursivePartitioner::Finalize(PartitionLeafSet* result_out) {
  return RunAllocSafe(
      [&]() -> Status {
        if (result_out == nullptr) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "null result_out in RecursivePartitioner::Finalize");
        }
        if (finalized_) {
          return StatusError(StatusCode::kInvalidArgument,
                             "RecursivePartitioner already finalized");
        }
        RETURN_IF_FAIL(CheckPartStoreAlive(options_.spill_store, store_alive_));
        if (!finalization_started_) {
          completed_leaves_.store_ = options_.spill_store;
          completed_leaves_.store_alive_ = store_alive_;
          finalization_started_ = true;
        }
        FlushPeakMemoryMetric();
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());

        if (!spilled_) {
          if (input_mode_ == InputMode::kTile) {
            if (!mem_tiles_.empty()) {
              PartitionLeaf& leaf = completed_leaves_.leaves.emplace_back();
              leaf.in_memory = true;
              leaf.columnar = true;
              leaf.row_count = total_rows_;
              leaf.estimated_bytes = mem_bytes_;
              leaf.memory_arena = std::move(mem_tile_arena_);
              leaf.memory_tiles = std::move(mem_tiles_);
              leaf.depth = 0;
              leaf.producer_id = options_.producer_id;
              std::vector<TileView>().swap(mem_tiles_);
            }
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
            }
          } else if (!mem_rows_.empty()) {
            PartitionLeaf& leaf = completed_leaves_.leaves.emplace_back();
            leaf.in_memory = true;
            leaf.row_count = mem_rows_.size();
            leaf.estimated_bytes = mem_bytes_;
            leaf.memory_rows = std::move(mem_rows_);
            leaf.depth = 0;
            leaf.producer_id = options_.producer_id;
            std::vector<Row>().swap(mem_rows_);
            if (grant_cache_.has_value()) {
              grant_cache_->FlushUnusedCache();
              completed_leaves_.grant_cache_ = std::move(grant_cache_);
              grant_cache_.reset();
            }
          } else if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
          mem_bytes_ = 0;
          *result_out = std::move(completed_leaves_);
          finalized_ = true;
          return Status::kSuccess;
        }

        uint64_t total_estimated_bytes = 0;
        for (const BucketWriter& bw : root_writers_) {
          total_estimated_bytes += bw.estimated_bytes;
        }

        auto release_one_root_writer = [&]() noexcept {
          if (root_writer_reserved_bytes_ > 0 && grant_cache_.has_value()) {
            const size_t n =
                std::min(root_writer_buf_bytes_, root_writer_reserved_bytes_);
            root_writer_reserved_bytes_ -= n;
            grant_cache_->Release(n);
          }
        };

        pending_partitions_.reserve(root_writers_.size());
        for (size_t b = 0; b < root_writers_.size(); ++b) {
          BucketWriter& bw = root_writers_[b];
          if (bw.failed_status != Status::kSuccess) {
            return bw.failed_status;
          }
          if (bw.writer == nullptr) {
            continue;
          }
          if (bw.row_count == 0) {
            bw.writer.reset();
            release_one_root_writer();
            continue;
          }
          RETURN_IF_FAIL(bw.writer->Flush());
          if (!bw.batch.empty()) {
            const Status write_st =
                WriteRowBlock(bw.writer.get(), bw.batch, &encode_scratch_);
            TrimEncodeScratch(&encode_scratch_, root_writer_buf_bytes_);
            RETURN_IF_FAIL(write_st);
            bw.batch.clear();
            bw.batch_bytes = 0;
            if (bw.batch_reserved_bytes > 0 && grant_cache_.has_value()) {
              grant_cache_->Release(bw.batch_reserved_bytes);
            }
            bw.batch_reserved_bytes = 0;
          }
          ASSIGN_OR_RETURN(SpillSegmentId, id, bw.writer->Finish(false));
          OocQueryScope::RecordSpillPartition(bw.writer->BytesWritten());
          pending_partitions_.push_back(PendingPartition{
              .segment_id = id,
              .row_count = bw.row_count,
              .estimated_bytes = bw.estimated_bytes,
              .parent_bytes = total_estimated_bytes,
              .depth = 0,
              .bit_offset = options_.initial_bit_offset + root_fanout_bits_,
              .columnar = (input_mode_ == InputMode::kTile),
              .root_bucket = static_cast<uint32_t>(b),
              .has_root_bucket = (options_.fixed_root_fanout_bits > 0),
              .root_fanout_bits = static_cast<uint8_t>(
                  options_.fixed_root_fanout_bits > 0 ? root_fanout_bits_ : 0),
          });
          bw.writer.reset();
          release_one_root_writer();
        }
        std::vector<BucketWriter>().swap(root_writers_);
        std::string().swap(encode_scratch_);
        root_writer_buf_bytes_ = 0;
        root_writer_reserved_bytes_ = 0;
        root_writers_unreserved_ = false;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }

        const size_t budget = EffectiveBudgetBytes();
        const size_t max_leaf_dir_bytes =
            budget > 0 ? std::max<size_t>(size_t{256} << 10, budget)
                       : std::numeric_limits<size_t>::max();
        size_t child_writer_buf = 16384;
        (void)ComputeFanoutBits(budget, &child_writer_buf);
        const uint32_t child_fanout_bits = root_fanout_bits_;
        if (budget != 0) {
          child_writer_buf =
              std::min(child_writer_buf, budget >> (child_fanout_bits + 1));
        }

        while (!pending_partitions_.empty()) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          const PendingPartition part = pending_partitions_.back();
          max_observed_depth_ = std::max(max_observed_depth_, part.depth);
          ProcessMemoryBudget::Global().RecordPartitionDepth(part.depth);

          const bool fits_budget =
              (budget == 0) || (part.estimated_bytes <= budget);
          const bool insufficient_shrink =
              part.parent_bytes > 0 &&
              part.estimated_bytes >
                  static_cast<uint64_t>(static_cast<double>(part.parent_bytes) *
                                        0.80);
          const bool skew_fallback =
              !fits_budget &&
              (part.depth >= options_.max_depth || insufficient_shrink);
          if (fits_budget || skew_fallback) {
            if (budget > 0 &&
                (completed_leaves_.leaves.size() + 1) * sizeof(PartitionLeaf) >
                    max_leaf_dir_bytes) {
              return StatusError(StatusCode::kMemoryLimitExceeded,
                                 "RecursivePartitioner partition leaf "
                                 "directory exceeded memory budget");
            }
            ReserveGeometric(completed_leaves_.leaves, 1);
            completed_leaves_.leaves.push_back(PartitionLeaf{
                .in_memory = false,
                .columnar = part.columnar,
                .memory_rows = {},
                .memory_arena = {},
                .memory_tiles = {},
                .segment_id = part.segment_id,
                .row_count = part.row_count,
                .estimated_bytes = part.estimated_bytes,
                .depth = part.depth,
                .skew_fallback = skew_fallback,
                .root_bucket = part.root_bucket,
                .has_root_bucket = part.has_root_bucket,
                .producer_id = options_.producer_id,
                .root_fanout_bits = part.root_fanout_bits,
            });
            pending_partitions_.pop_back();
            if (skew_fallback) {
              ++skew_fallback_count_;
              ProcessMemoryBudget::Global().RecordSkewFallback();
            }
            continue;
          }

          const size_t child_fanout = size_t{1} << child_fanout_bits;
          ReserveGeometric(pending_partitions_, child_fanout);
          std::vector<PendingPartition> children;
          children.reserve(child_fanout);
          const Status split_st =
              part.columnar
                  ? SplitOversizedTilePartition(part, child_fanout_bits,
                                                child_writer_buf, &children)
                  : SplitOversizedPartition(part, child_fanout_bits,
                                            child_writer_buf, &children);
          if (split_st != Status::kSuccess) {
            for (const PendingPartition& c : children) {
              SpillStore::DropSegmentIfAlive(options_.spill_store, store_alive_,
                                             c.segment_id);
            }
            return split_st;
          }
          pending_partitions_.pop_back();
          SpillStore::DropSegmentIfAlive(options_.spill_store, store_alive_,
                                         part.segment_id);
          for (const PendingPartition& child : std::views::reverse(children)) {
            pending_partitions_.push_back(child);
          }
        }

        std::vector<PendingPartition>().swap(pending_partitions_);
        *result_out = std::move(completed_leaves_);
        finalized_ = true;
        return Status::kSuccess;
      },
      "RecursivePartitioner Finalize out of memory", StatusCode::kTooBigData);
}

Status RecursivePartitioner::ReadLeafTiles(
    SpillStore* store, const PartitionLeaf& leaf,
    const std::function<Status(TileView&&)>& on_tile, size_t reader_buf_bytes,
    QueryMemoryGrant* grant) {
  return RunAllocSafe(
      [&]() -> Status {
        if (!leaf.columnar) {
          return StatusError(StatusCode::kInvalidArgument,
                             "ReadLeafTiles requires columnar partition leaf");
        }
        if (leaf.in_memory) {
          for (const TileView& t : leaf.memory_tiles) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            TileView copy = t;
            if (leaf.memory_arena) {
              copy.AddPin(BufferPin::Wrap(leaf.memory_arena));
            }
            RETURN_IF_FAIL(on_tile(std::move(copy)));
          }
          return Status::kSuccess;
        }
        if (store == nullptr || leaf.segment_id == kInvalidSpillSegmentId) {
          return Status::kSuccess;
        }
        SpillSegmentReader reader(store, leaf.segment_id, reader_buf_bytes);
        std::string scratch;
        auto frame_arena = MakePartitionTileArena(grant, 0);
        TileView tile;
        while (true) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          tile.Reset();
          if (frame_arena.use_count() == 1) {
            frame_arena->Reset();
          } else {
            frame_arena = MakePartitionTileArena(grant, 0);
          }
          ASSIGN_OR_RETURN(bool, has_more,
                           ReadTile(&reader, *frame_arena, &tile, &scratch));
          if (!has_more) {
            break;
          }
          tile.AddPin(BufferPin::Wrap(frame_arena));
          RETURN_IF_FAIL(on_tile(std::move(tile)));
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner::ReadLeafTiles out of memory");
}

Status RecursivePartitioner::ReadLeafRows(
    SpillStore* store, const PartitionLeaf& leaf,
    const std::function<Status(Row&&)>& on_row, size_t reader_buf_bytes) {
  if (leaf.columnar) {
    return ReadLeafTiles(
        store, leaf,
        [&](TileView&& tile) -> Status {
          for (uint32_t r = 0; r < tile.Size(); ++r) {
            if ((r & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            RETURN_IF_FAIL(on_row(tile.RowAt(r)));
          }
          return Status::kSuccess;
        },
        reader_buf_bytes);
  }
  return RunAllocSafe(
      [&]() -> Status {
        if (leaf.in_memory) {
          size_t row_idx = 0;
          for (const Row& r : leaf.memory_rows) {
            if ((row_idx++ & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            Row copy = r;
            RETURN_IF_FAIL(on_row(std::move(copy)));
          }
          return Status::kSuccess;
        }
        if (store == nullptr || leaf.segment_id == kInvalidSpillSegmentId) {
          return Status::kSuccess;
        }
        SpillSegmentReader reader(store, leaf.segment_id, reader_buf_bytes);
        RowBlockStreamReader stream(&reader);
        Row r;
        size_t row_idx = 0;
        while (true) {
          if ((row_idx++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          ASSIGN_OR_RETURN(bool, has_more, stream.NextRow(&r));
          if (!has_more) {
            break;
          }
          RETURN_IF_FAIL(on_row(std::move(r)));
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner::ReadLeafRows out of memory");
}

}  // namespace tinylamb
