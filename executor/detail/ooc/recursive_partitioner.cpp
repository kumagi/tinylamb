/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/recursive_partitioner.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <new>
#include <ranges>
#include <span>
#include <stdexcept>
#include <utility>

#include "common/container_util.hpp"
#include "common/exception_status.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kPartitionWriteBatchRows = 128;
constexpr size_t kPartitionWriteBatchBytes = 16ULL << 10;
constexpr size_t kPeakReportStepBytes = size_t{64} << 10;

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
}  // namespace

PartitionLeafSet::PartitionLeafSet(PartitionLeafSet&& other) noexcept
    : leaves(std::move(other.leaves)),
      store_(other.store_),
      store_alive_(std::move(other.store_alive_)),
      grant_cache_(std::move(other.grant_cache_)) {
  other.store_ = nullptr;
  other.grant_cache_.reset();
}

PartitionLeafSet& PartitionLeafSet::operator=(
    PartitionLeafSet&& other) noexcept {
  if (this != &other) {
    DropAll();
    leaves = std::move(other.leaves);
    store_ = other.store_;
    store_alive_ = std::move(other.store_alive_);
    grant_cache_ = std::move(other.grant_cache_);
    other.store_ = nullptr;
    other.grant_cache_.reset();
  }
  return *this;
}

void PartitionLeafSet::DropLeaf(size_t index) noexcept {
  if (index >= leaves.size()) {
    return;
  }
  PartitionLeaf& leaf = leaves[index];
  SpillStore::DropSegmentIfAlive(store_, store_alive_, leaf.segment_id);
  leaf.segment_id = kInvalidSpillSegmentId;
  std::vector<Row>().swap(leaf.memory_rows);
  if (leaf.in_memory && grant_cache_.has_value()) {
    grant_cache_->Release(leaf.estimated_bytes);
    grant_cache_->FlushUnusedCache();
  }
  leaf.in_memory = false;
  leaf.row_count = 0;
  leaf.estimated_bytes = 0;
}

void PartitionLeafSet::DropAll() noexcept {
  for (PartitionLeaf& leaf : leaves) {
    SpillStore::DropSegmentIfAlive(store_, store_alive_, leaf.segment_id);
    leaf.segment_id = kInvalidSpillSegmentId;
    std::vector<Row>().swap(leaf.memory_rows);
  }
  std::vector<PartitionLeaf>().swap(leaves);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
}

uint32_t RecursivePartitioner::ComputeFanoutBits(
    size_t budget_bytes, size_t* writer_buf_bytes_out) noexcept {
  if (budget_bytes == 0 || budget_bytes >= (8ULL << 20)) {
    *writer_buf_bytes_out = 32ULL << 10;
    return 6;  // 64 * 32 KiB = 2 MiB <= 4 MiB
  }
  if (budget_bytes >= (2ULL << 20)) {
    *writer_buf_bytes_out = 32ULL << 10;
    return 5;  // 32 * 32 KiB = 1 MiB
  }
  if (budget_bytes >= (512ULL << 10)) {
    *writer_buf_bytes_out = 16ULL << 10;
    return 4;  // 16 * 16 KiB = 256 KiB <= 256 KiB..512 KiB
  }
  *writer_buf_bytes_out = std::min<size_t>(16384, budget_bytes / 8);
  return 2;  // 4-way minimal fanout
}

uint32_t RecursivePartitioner::RadixBucketAtOffset(
    uint64_t hash, uint64_t bit_offset, uint32_t fanout_bits) noexcept {
  const uint32_t bits = std::clamp<uint32_t>(fanout_bits, 1U, 8U);
  const uint32_t mask = (uint32_t{1} << bits) - 1U;
  if (bit_offset <= 64U - bits) {
    return static_cast<uint32_t>((hash >> (64U - bits - bit_offset)) & mask);
  }
  // Beyond 64 MSB bits, derive fresh well-mixed bits keyed by cumulative offset
  // while staying purely deterministic for identical hashes.
  const uint64_t mixed = MixHashWithDepth(hash, bit_offset);
  return static_cast<uint32_t>((mixed >> (64U - bits)) & mask);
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
      bw.writer->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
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
  std::string().swap(encode_scratch_);
  mem_bytes_ = 0;
  root_writer_buf_bytes_ = 0;
  root_writer_reserved_bytes_ = 0;
  root_writers_unreserved_ = false;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
}

void RecursivePartitioner::Reset() noexcept {
  CleanupInternal();
  if (!grant_cache_.has_value()) {
    InitGrantCache();
  }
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
  Status status = WriteRowBlock(bucket->writer.get(), bucket->batch, scratch);
  TrimEncodeScratch(scratch, writer_buf);
  if (status != Status::kSuccess) {
    // SpillSegmentWriter::Write may leave a partial frame inside its internal
    // buffer on Append failure. Abort the poisoned writer and latch the error
    // so a subsequent Flush/retry cannot persist a corrupt partial-block
    // followed by a rewritten full block.
    if (bucket->writer != nullptr) {
      bucket->writer->Abort();
      bucket->writer.reset();
    }
    bucket->failed_status = status;
    return status;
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
      if (flush_writer_if_unreserved && bucket->writer != nullptr) {
        const Status wf = bucket->writer->Flush();
        if (wf != Status::kSuccess) {
          bucket->writer->Abort();
          bucket->writer.reset();
          bucket->failed_status = wf;
          return wf;
        }
      }
      if (grant_cache_->Reserve(est_bytes)) {
        row_reserved = est_bytes;
      }
    }
    if (row_reserved == 0 && est_bytes > 0) {
      // Cannot reserve grant headroom for batching this row; stream it
      // directly so uncharged rows never accumulate in bucket->batch.
      const Status write_st = WriteRowBlock(
          bucket->writer.get(), std::span<const Row>(&row, 1), scratch);
      TrimEncodeScratch(scratch, writer_buf);
      if (write_st != Status::kSuccess) {
        if (bucket->writer != nullptr) {
          bucket->writer->Abort();
          bucket->writer.reset();
        }
        bucket->failed_status = write_st;
        return write_st;
      }
      if (flush_writer_if_unreserved && bucket->writer != nullptr) {
        const Status wf = bucket->writer->Flush();
        if (wf != Status::kSuccess) {
          bucket->writer->Abort();
          bucket->writer.reset();
          bucket->failed_status = wf;
          return wf;
        }
      }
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
          const Status flush_status = FlushBucket(bucket, scratch, writer_buf);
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
          if (flush_writer_if_unreserved && bucket->writer != nullptr) {
            const Status wf = bucket->writer->Flush();
            if (wf != Status::kSuccess) {
              bucket->writer->Abort();
              bucket->writer.reset();
              bucket->failed_status = wf;
              return wf;
            }
          }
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
  return RunExceptionSafe([&]() -> StatusOr<uint64_t> { return hash_fn_(row); },
                          "partition hash function out of memory");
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
        const uint32_t fanout_bits =
            ComputeFanoutBits(EffectiveBudgetBytes(), &writer_buffer);
        const size_t fanout = size_t{1} << fanout_bits;
        writer_buffer = BoundWriterBufferByGrant(fanout, writer_buffer);
        std::vector<BucketWriter> pending(fanout);
        for (BucketWriter& bucket : pending) {
          bucket.writer = std::make_unique<SpillSegmentWriter>(
              options_.spill_store, writer_buffer);
        }
        struct PendingBatch {
          std::vector<size_t> indices;
          size_t bytes{0};
        };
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
          if (st != Status::kSuccess) {
            return st;
          }
          pb.indices.clear();
          pb.bytes = 0;
          return Status::kSuccess;
        };
        // Keep the original rows intact until every pending writer has flushed.
        // A failed transition destroys its private segments and leaves the rows
        // retryable without copying every Row during spill.
        FlushPeakMemoryMetric();
        for (size_t i = 0; i < mem_rows_.size(); ++i) {
          if ((i & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const Row& row = mem_rows_[i];
          ASSIGN_OR_RETURN(uint64_t, row_hash, HashRow(row));
          const uint32_t bucket = RadixBucket(row_hash, 0, fanout_bits);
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
        // Release the in-memory rows and free their backing capacity before
        // returning their grant charge.
        std::vector<Row>().swap(mem_rows_);
        mem_bytes_ = 0;
        spilled_ = true;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
          const size_t writer_budget =
              writer_buffer > std::numeric_limits<size_t>::max() / fanout
                  ? std::numeric_limits<size_t>::max()
                  : fanout * writer_buffer;
          if (writer_budget > 0) {
            if (grant_cache_->Reserve(writer_budget)) {
              root_writer_reserved_bytes_ = writer_budget;
              grant_cache_->FlushUnusedCache();
            } else {
              root_writers_unreserved_ = true;
            }
          }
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
  const uint32_t bucket = RadixBucket(row_hash, 0, root_fanout_bits_);
  RETURN_IF_FAIL(WriteRowToBucket(
      &root_writers_[bucket], std::move(row), row_bytes, &encode_scratch_,
      root_writer_buf_bytes_, root_writers_unreserved_));
  ++total_rows_;
  return Status::kSuccess;
}

Status RecursivePartitioner::AddChunk(const DataChunk& chunk) {
  return RunAllocSafe(
      [&]() -> Status {
        for (size_t r = 0; r < chunk.Size(); ++r) {
          RETURN_IF_FAIL(AddRow(chunk.RowAt(r)));
        }
        return Status::kSuccess;
      },
      "RecursivePartitioner AddChunk out of memory", StatusCode::kTooBigData);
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
        if (grant_cache_.has_value()) {
          const size_t io_buf_count = fanout + 1;  // fanout writers + 1 reader
          const size_t io_budget =
              bounded_writer_buf >
                      std::numeric_limits<size_t>::max() / io_buf_count
                  ? std::numeric_limits<size_t>::max()
                  : io_buf_count * bounded_writer_buf;
          if (io_budget > 0) {
            if (grant_cache_->Reserve(io_budget)) {
              grant_cache_->FlushUnusedCache();
            } else {
              flush_writer_if_unreserved = true;
            }
          }
        }
        struct SplitGrantGuard {
          explicit SplitGrantGuard(
              std::optional<QueryMemoryGrant::LocalBatchCache>*
                  cache_in) noexcept
              : cache(cache_in) {}
          SplitGrantGuard(const SplitGrantGuard&) = delete;
          SplitGrantGuard& operator=(const SplitGrantGuard&) = delete;
          SplitGrantGuard(SplitGrantGuard&&) = delete;
          SplitGrantGuard& operator=(SplitGrantGuard&&) = delete;
          ~SplitGrantGuard() {
            if (cache != nullptr && cache->has_value()) {
              (*cache)->ReleaseAll();
            }
          }
          std::optional<QueryMemoryGrant::LocalBatchCache>* cache;
        } split_grant_guard(&grant_cache_);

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

        // Reserve up front: a push_back reallocation throwing bad_alloc after
        // a writer's Finish() would orphan its segment (written but never
        // registered).
        ReserveGeometric(*children_out, writers.size());
        for (BucketWriter& bw : writers) {
          if (bw.row_count == 0) {
            continue;
          }
          RETURN_IF_FAIL(FlushBucket(&bw, &scratch, bounded_writer_buf));
          ASSIGN_OR_RETURN(SpillSegmentId, id, bw.writer->Finish(false));
          children_out->push_back(PendingPartition{
              .segment_id = id,
              .row_count = bw.row_count,
              .estimated_bytes = bw.estimated_bytes,
              .parent_bytes = part.estimated_bytes,
              .depth = next_depth,
              .bit_offset = part.bit_offset + fanout_bits,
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
        if (options_.spill_store != nullptr && store_alive_.expired()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "spill store is no longer alive");
        }
        if (!finalization_started_) {
          completed_leaves_.store_ = options_.spill_store;
          completed_leaves_.store_alive_ = store_alive_;
          finalization_started_ = true;
        }
        FlushPeakMemoryMetric();
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());

        if (!spilled_) {
          if (!mem_rows_.empty()) {
            PartitionLeaf& leaf = completed_leaves_.leaves.emplace_back();
            leaf.in_memory = true;
            leaf.row_count = mem_rows_.size();
            leaf.estimated_bytes = mem_bytes_;
            leaf.memory_rows = std::move(mem_rows_);
            leaf.depth = 0;
            std::vector<Row>().swap(mem_rows_);
            if (grant_cache_.has_value()) {
              // Keep the live in-memory rows charged until the returned leaf
              // set drops them (DropLeaf / DropAll / destructor).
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

        // Seal root buckets first so all staging buffers are released before
        // recursive child passes allocate their own writers.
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
        for (BucketWriter& bw : root_writers_) {
          if (bw.failed_status != Status::kSuccess) {
            return bw.failed_status;
          }
          if (bw.writer == nullptr) {
            continue;  // Already transferred by an earlier attempt.
          }
          if (bw.row_count == 0) {
            bw.writer.reset();
            release_one_root_writer();
            continue;
          }
          // Start with an empty writer buffer so writing the next encoded
          // batch either buffers it in full or appends it to the segment in
          // one call. A failed append can then leave the original batch ready
          // to retry.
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
          pending_partitions_.push_back(PendingPartition{
              .segment_id = id,
              .row_count = bw.row_count,
              .estimated_bytes = bw.estimated_bytes,
              .parent_bytes = total_estimated_bytes,
              .depth = 0,
              .bit_offset = root_fanout_bits_,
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
        // The fanout is fixed at tree creation: recomputing it from the
        // CURRENT budget would let an active-consumer change shrink or grow
        // the split factor mid-tree, so children would no longer be
        // refinements of the parent split and the root's leaf-size guarantee
        // would erode (skew fallbacks spike). A budget change only re-sizes
        // the writer buffers.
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
          // Skew / depth guard: < 20% shrink vs parent (`bytes > 0.80 *
          // parent`), or recursion hit `max_depth`.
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
                                 "directory exceeded memory "
                                 "budget");
            }
            ReserveGeometric(completed_leaves_.leaves, 1);
            completed_leaves_.leaves.push_back(PartitionLeaf{
                .memory_rows = {},
                .segment_id = part.segment_id,
                .row_count = part.row_count,
                .estimated_bytes = part.estimated_bytes,
                .depth = part.depth,
                .skew_fallback = skew_fallback,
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
          const Status split_st = SplitOversizedPartition(
              part, child_fanout_bits, child_writer_buf, &children);
          if (split_st != Status::kSuccess) {
            for (const PendingPartition& c : children) {
              SpillStore::DropSegmentIfAlive(options_.spill_store, store_alive_,
                                             c.segment_id);
            }
            return split_st;
          }
          // Keep ownership of the parent until all children have sealed.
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

Status RecursivePartitioner::ReadLeafRows(
    SpillStore* store, const PartitionLeaf& leaf,
    const std::function<Status(Row&&)>& on_row, size_t reader_buf_bytes) {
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
