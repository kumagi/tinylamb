/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "transaction/transaction.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <queue>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/serdes.hpp"
#include "common/spill/spill_store.hpp"
#include "common/statement_deadline.hpp"
#include "common/status_or.hpp"
#include "common/unwind_guard.hpp"
#include "page/page_manager.hpp"
#include "page/page_type.hpp"
#include "page/row_position.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {

TransactionWriteSet::TransactionWriteSet() = default;

TransactionWriteSet::~TransactionWriteSet() { clear(); }

TransactionWriteSet::TransactionWriteSet(TransactionWriteSet&& o) noexcept
    : small_(std::move(o.small_)),
      spill_(std::move(o.spill_)),
      spill_tail_(std::move(o.spill_tail_)),
      spill_store_(std::move(o.spill_store_)),
      segment_writer_(std::move(o.segment_writer_)),
      spill_segment_id_(o.spill_segment_id_),
      mem_charge_(std::move(o.mem_charge_)),
      total_count_(o.total_count_),
      spilled_(o.spilled_),
      disk_spilled_(o.disk_spilled_) {
  o.spill_segment_id_ = kInvalidSpillSegmentId;
  o.total_count_ = 0;
  o.spilled_ = false;
  o.disk_spilled_ = false;
}

TransactionWriteSet& TransactionWriteSet::operator=(
    TransactionWriteSet&& o) noexcept {
  if (this == &o) {
    return *this;
  }
  clear();
  small_ = std::move(o.small_);
  spill_ = std::move(o.spill_);
  spill_tail_ = std::move(o.spill_tail_);
  spill_store_ = std::move(o.spill_store_);
  segment_writer_ = std::move(o.segment_writer_);
  spill_segment_id_ = o.spill_segment_id_;
  mem_charge_ = std::move(o.mem_charge_);
  total_count_ = o.total_count_;
  spilled_ = o.spilled_;
  disk_spilled_ = o.disk_spilled_;
  o.spill_segment_id_ = kInvalidSpillSegmentId;
  o.total_count_ = 0;
  o.spilled_ = false;
  o.disk_spilled_ = false;
  return *this;
}

namespace {

Status WritePackedRowPositions(SpillSegmentWriter* writer,
                               const std::vector<RowPosition>& positions,
                               uint64_t* bytes_written_out) {
  constexpr size_t kPackedBatch = 512;
  std::array<char, kPackedBatch * RowPosition::Size()> buf{};
  size_t idx = 0;
  while (idx < positions.size()) {
    const size_t n = std::min(kPackedBatch, positions.size() - idx);
    char* dst = buf.data();
    for (size_t i = 0; i < n; ++i) {
      const RowPosition& rp = positions[idx + i];
      SerializePID(dst, rp.page_id);
      dst += sizeof(rp.page_id);
      SerializeSlot(dst, rp.slot);
      dst += sizeof(rp.slot);
    }
    const size_t bytes = n * RowPosition::Size();
    RETURN_IF_FAIL(writer->Write(buf.data(), bytes));
    if (bytes_written_out != nullptr) {
      *bytes_written_out += bytes;
    }
    idx += n;
  }
  return Status::kSuccess;
}

}  // namespace

Status TransactionWriteSet::FlushTailToWriter(uint64_t* spilled_bytes_out) {
  if (spill_tail_.empty() || segment_writer_ == nullptr) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(WritePackedRowPositions(segment_writer_.get(), spill_tail_,
                                         spilled_bytes_out));
  spill_tail_.clear();
  return Status::kSuccess;
}

bool TransactionWriteSet::TryInsert(const value_type& value,
                                    const std::shared_ptr<SpillStore>& store,
                                    size_t max_in_memory_entries,
                                    uint64_t* spilled_bytes_out,
                                    bool* initial_spill_out,
                                    Status* error_out) {
  if (spilled_bytes_out != nullptr) {
    *spilled_bytes_out = 0;
  }
  if (initial_spill_out != nullptr) {
    *initial_spill_out = false;
  }
  if (error_out != nullptr) {
    *error_out = Status::kSuccess;
  }
  if (disk_spilled_) {
    if (spill_tail_.size() >= kSpillTailCapacity) {
      const Status flush_st = FlushTailToWriter(spilled_bytes_out);
      if (flush_st != Status::kSuccess) {
        if (error_out != nullptr) {
          *error_out = flush_st;
        }
        return false;
      }
    }
    try {
      spill_tail_.push_back(value);
    } catch (const std::bad_alloc&) {
      if (error_out != nullptr) {
        *error_out = Status::kMemoryLimitExceeded;
      }
      return false;
    }
    ++total_count_;
    return true;
  }

  auto transition_to_disk = [&](const auto& entries) -> bool {
    if (store == nullptr) {
      if (error_out != nullptr) {
        *error_out = StatusError(
            StatusCode::kMemoryLimitExceeded,
            "transaction write-set/version payload exceeds the query memory "
            "limit and no spill store is configured (pool=query)");
      }
      return false;
    }
    // Reserve the fixed spill-buffer charge before any destructive step. The
    // buffer is allocated unconditionally below, so its charge is mandatory;
    // if the reservation fails we must still own small_/spill_ in full. A
    // return here with the in-memory entries already swapped away leaves the
    // write set empty while commit/abort release write intents by iterating it
    // (write_set_.ForEach), pinning every one of those intents to this txn
    // forever. Use a temporary charge so a failed TryAdd cannot disturb the
    // entry charges held by mem_charge_.
    ProcessMemoryCharge spill_charge(MemoryPoolKind::kTx, 0);
    if (!spill_charge.TryAdd(
            kSpillBufferBytes + (kSpillTailCapacity * RowPosition::Size()),
            /*respect_soft_limit=*/false)) {
      if (error_out != nullptr) {
        *error_out = StatusError(
            StatusCode::kMemoryLimitExceeded,
            "cannot reserve transaction write-set spill buffer charge");
      }
      return false;
    }
    std::vector<RowPosition> chunk;
    try {
      chunk.reserve(kSpillTailCapacity);
    } catch (const std::bad_alloc&) {
      if (error_out != nullptr) {
        *error_out = Status::kMemoryLimitExceeded;
      }
      return false;
    }
    try {
      segment_writer_ =
          std::make_unique<SpillSegmentWriter>(store.get(), kSpillBufferBytes);
    } catch (const std::bad_alloc&) {
      if (error_out != nullptr) {
        *error_out = Status::kMemoryLimitExceeded;
      }
      return false;
    }
    const Status open_st = segment_writer_->EnsureOpen();
    if (open_st != Status::kSuccess) {
      if (error_out != nullptr) {
        *error_out = open_st;
      }
      segment_writer_.reset();
      return false;
    }
    spill_store_ = store;
    spill_segment_id_ = segment_writer_->SegmentId();
    const auto abort_writer = [&] {
      segment_writer_
          ->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
      segment_writer_.reset();
      spill_segment_id_ = kInvalidSpillSegmentId;
      spill_store_.reset();
    };
    uint64_t written = 0;
    for (const RowPosition& rp : entries) {
      chunk.push_back(rp);
      if (chunk.size() >= kSpillTailCapacity) {
        const Status write_st =
            WritePackedRowPositions(segment_writer_.get(), chunk, &written);
        if (write_st != Status::kSuccess) {
          if (error_out != nullptr) {
            *error_out = write_st;
          }
          abort_writer();
          return false;
        }
        chunk.clear();
      }
    }
    if (!chunk.empty()) {
      const Status write_st =
          WritePackedRowPositions(segment_writer_.get(), chunk, &written);
      if (write_st != Status::kSuccess) {
        if (error_out != nullptr) {
          *error_out = write_st;
        }
        abort_writer();
        return false;
      }
    }
    std::vector<RowPosition>().swap(small_);
    std::unordered_set<RowPosition>().swap(spill_);
    // Move assignment releases the now-obsolete entry charges and takes over
    // the already-reserved spill-buffer charge in one step.
    mem_charge_ = std::move(spill_charge);
    spilled_ = false;
    disk_spilled_ = true;
    if (initial_spill_out != nullptr) {
      *initial_spill_out = true;
    }
    if (spilled_bytes_out != nullptr) {
      *spilled_bytes_out += written;
    }
    chunk.clear();
    chunk.push_back(value);
    spill_tail_.swap(chunk);
    ++total_count_;
    return true;
  };

  if (spilled_) {
    if (spill_.contains(value)) {
      return true;
    }
    const bool over_entries = spill_.size() >= max_in_memory_entries;
    const bool charge_ok =
        !over_entries &&
        mem_charge_.TryAdd(kEntryChargeBytes, /*respect_soft_limit=*/false);
    if ((over_entries || !charge_ok) && store != nullptr) {
      return transition_to_disk(spill_);
    }
    if (!charge_ok && store == nullptr) {
      if (error_out != nullptr) {
        *error_out = StatusError(
            StatusCode::kMemoryLimitExceeded,
            "transaction write-set/version payload exceeds the query memory "
            "limit and no spill store is configured (pool=query)");
      }
      return false;
    }
    try {
      spill_.insert(value);
    } catch (const std::bad_alloc&) {
      mem_charge_.Release(kEntryChargeBytes);
      if (error_out != nullptr) {
        *error_out = Status::kMemoryLimitExceeded;
      }
      return false;
    }
    ++total_count_;
    return true;
  }

  const auto position =
      std::lower_bound(small_.begin(), small_.end(), value, Less{});
  if (position != small_.end() && *position == value) {
    return true;
  }
  const size_t small_cap =
      std::min(kSmallCapacity, std::max<size_t>(1, max_in_memory_entries));
  if (small_.size() < small_cap) {
    try {
      small_.insert(position, value);
    } catch (const std::bad_alloc&) {
      if (error_out != nullptr) {
        *error_out = Status::kMemoryLimitExceeded;
      }
      return false;
    }
    ++total_count_;
    return true;
  }
  if (small_.size() >= max_in_memory_entries && store != nullptr) {
    return transition_to_disk(small_);
  }
  const size_t need_bytes = (small_.size() + 1) * kEntryChargeBytes;
  if (!mem_charge_.TryAdd(need_bytes, /*respect_soft_limit=*/false)) {
    if (store != nullptr) {
      return transition_to_disk(small_);
    }
    if (error_out != nullptr) {
      *error_out = StatusError(
          StatusCode::kMemoryLimitExceeded,
          "transaction write-set/version payload exceeds the query memory "
          "limit and no spill store is configured (pool=query)");
    }
    return false;
  }
  try {
    std::unordered_set<RowPosition> replacement;
    replacement.reserve(small_.size() + 1);
    for (const RowPosition& entry : small_) {
      replacement.insert(entry);
    }
    replacement.insert(value);
    spill_.swap(replacement);
  } catch (const std::bad_alloc&) {
    mem_charge_.Release(need_bytes);
    if (error_out != nullptr) {
      *error_out = Status::kMemoryLimitExceeded;
    }
    return false;
  }
  std::vector<RowPosition>().swap(small_);
  spilled_ = true;
  ++total_count_;
  return true;
}

TransactionWriteSet::size_type TransactionWriteSet::erase(
    const value_type& value) {
  if (disk_spilled_) {
    const size_t n = std::erase(spill_tail_, value);
    if (n > 0) {
      total_count_ = total_count_ >= n ? total_count_ - n : 0;
      return n;
    }
    // The value may already be in a flushed spill segment, which this
    // in-memory erase cannot reach; report 0 instead of lying to the caller.
    return 0;
  }
  if (spilled_) {
    const size_type n = spill_.erase(value);
    if (n > 0 && total_count_ > 0) {
      --total_count_;
      mem_charge_.Release(kEntryChargeBytes);
    }
    return n;
  }
  const auto position =
      std::lower_bound(small_.begin(), small_.end(), value, Less{});
  if (position == small_.end() || *position != value) {
    return 0;
  }
  small_.erase(position);
  if (total_count_ > 0) {
    --total_count_;
  }
  return 1;
}

Status TransactionWriteSet::ForEach(
    const std::function<Status(const RowPosition&)>& fn) {
  if (!disk_spilled_) {
    if (spilled_) {
      for (const RowPosition& rp : spill_) {
        RETURN_IF_FAIL(fn(rp));
      }
    } else {
      for (const RowPosition& rp : small_) {
        RETURN_IF_FAIL(fn(rp));
      }
    }
    return Status::kSuccess;
  }
  for (const RowPosition& rp : spill_tail_) {
    RETURN_IF_FAIL(fn(rp));
  }
  // Keep the tail until Finish succeeds: if the writer fails, a retrying
  // ForEach must see these rows again instead of silently dropping them.
  SpillSegmentId seg_id = spill_segment_id_;
  if (segment_writer_ != nullptr) {
    ASSIGN_OR_RETURN(SpillSegmentId, finished_seg,
                     segment_writer_->Finish(/*keep_empty=*/false));
    seg_id = finished_seg;
    segment_writer_.reset();
    spill_segment_id_ = seg_id;
  }
  // The tail rows were all delivered by the loop above; clearing them here
  // (rather than inside the writer block) keeps a retry from re-delivering
  // them while the segment read below stays retryable through
  // spill_segment_id_.
  std::vector<RowPosition>().swap(spill_tail_);
  if (seg_id != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    const auto store = spill_store_;
    SpillSegmentReader reader(store.get(), seg_id, kSpillBufferBytes);
    // The segment is dropped only after every row was delivered.  An early
    // return (Open failure, fn failure, read error) used to drop it through
    // the unwind guard AND clear spill_segment_id_/spill_tail_, so a retrying
    // ForEach silently succeeded with an empty write set and scattered
    // entries were lost.  Keeping both lets the retry re-read the segment;
    // re-delivering already-seen segment rows matches the in-memory path's
    // retry semantics.
    RETURN_IF_FAIL(reader.Open());
    constexpr size_t kRecordBytes = RowPosition::Size();
    std::array<char, (512 * kRecordBytes) + kRecordBytes> buf{};
    size_t carry = 0;
    while (!reader.Eof()) {
      ASSIGN_OR_RETURN(size_t, bytes,
                       reader.ReadUpTo(buf.data() + carry, 512 * kRecordBytes));
      if (bytes == 0) {
        break;
      }
      const size_t total = carry + bytes;
      const size_t count = total / kRecordBytes;
      const size_t consumed = count * kRecordBytes;
      for (size_t i = 0; i < count; ++i) {
        RowPosition rp;
        rp.Deserialize(buf.data() + (i * kRecordBytes));
        RETURN_IF_FAIL(fn(rp));
      }
      carry = total - consumed;
      if (carry > 0) {
        std::memmove(buf.data(), buf.data() + consumed, carry);
      }
    }
    if (carry != 0) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated packed RowPosition in write-set spill");
    }
    store->DropSegment(seg_id);
    spill_segment_id_ = kInvalidSpillSegmentId;
  }
  clear();
  return Status::kSuccess;
}

void TransactionWriteSet::clear() {
  std::vector<RowPosition>().swap(small_);
  std::unordered_set<RowPosition>().swap(spill_);
  std::vector<RowPosition>().swap(spill_tail_);
  if (segment_writer_ != nullptr) {
    segment_writer_
        ->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                    // rollback preserves the primary error.
    segment_writer_.reset();
  }
  if (spill_segment_id_ != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    spill_store_->DropSegment(spill_segment_id_);
  }
  spill_segment_id_ = kInvalidSpillSegmentId;
  spill_store_.reset();
  mem_charge_.ReleaseAll();
  total_count_ = 0;
  spilled_ = false;
  disk_spilled_ = false;
}

bool Transaction::FindPendingLsmWrite(page_id_t root, std::string_view key,
                                      std::string* value, bool* deleted) const {
  bool reread = false;
  {
    std::scoped_lock guard(chain_mu_);
    reread = wal_reread_mode_;
    if (!reread) {
      const auto records = std::views::reverse(staged_records_);
      const auto found =
          std::ranges::find_if(records, [&](const LogRecord& record) {
            return record.pid == root &&
                   ((record.key == key &&
                     (record.type == LogType::kLsmPut ||
                      record.type == LogType::kLsmDelete)) ||
                    record.LsmBatchContainsKey(key));
          });
      if (found == records.end()) {
        return false;
      }
      *deleted = found->type == LogType::kLsmDelete;
      // A kLsmPutBatch key always carries the empty value.
      *value = *deleted || found->type == LogType::kLsmPutBatch
                   ? std::string()
                   : found->redo_data;
      return true;
    }
  }
  return transaction_manager_ != nullptr &&
         transaction_manager_->FindPendingLsmWriteViaWal(*this, root, key,
                                                         value, deleted);
}

Status Transaction::ForEachPendingLsmWrite(
    page_id_t root, std::string_view key,
    const std::function<void(const LogRecord&)>& fn) const {
  bool reread = false;
  {
    std::scoped_lock guard(chain_mu_);
    reread = wal_reread_mode_;
    if (!reread) {
      for (const LogRecord& record : staged_records_) {
        if (record.pid == root && record.key == key &&
            (record.type == LogType::kLsmPut ||
             record.type == LogType::kLsmDelete)) {
          fn(record);
        } else if (record.pid == root && record.LsmBatchContainsKey(key)) {
          LogRecord put = LogRecord::LsmPutLogRecord(
              record.prev_lsn, record.owner, root, key, {});
          put.record_lsn = record.record_lsn;
          fn(put);
        }
      }
      return Status::kSuccess;
    }
  }
  if (transaction_manager_ != nullptr) {
    return transaction_manager_->ForEachPendingLsmWriteViaWal(*this, root, key,
                                                              fn);
  }
  return Status::kSuccess;
}

Status Transaction::ForEachPendingLsmWritesBatch(
    page_id_t root, std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  {
    std::scoped_lock guard(chain_mu_);
    if (!wal_reread_mode_) {
      if (staged_records_.empty()) {
        return Status::kSuccess;
      }
      PendingLsmKeyMatcher matcher(keys);
      for (const LogRecord& record : staged_records_) {
        matcher.DispatchRecord(root, record, fn);
      }
      return Status::kSuccess;
    }
  }
  if (transaction_manager_ != nullptr) {
    return transaction_manager_->ForEachPendingLsmWritesBatchViaWal(*this, root,
                                                                    keys, fn);
  }
  return Status::kSuccess;
}

Transaction::SpilledSegmentHandle::SpilledSegmentHandle(
    std::shared_ptr<SpillStore> s, SpillSegmentId id)
    : store(std::move(s)),
      store_alive(store != nullptr ? store->LifetimeToken()
                                   : SpillStore::LifetimeTokenHandle{}),
      segment_id(id) {}

Transaction::SpilledSegmentHandle::~SpilledSegmentHandle() {
  SpillStore::DropSegmentIfAlive(store.get(), store_alive, segment_id);
}

Transaction::PendingWalState::~PendingWalState() {
  if (own_lsns_writer != nullptr) {
    own_lsns_writer->Abort();
    own_lsns_writer.reset();
  }
  lsm_runs.clear();
  mem_charge.ReleaseAll();
}

bool Transaction::HasPendingWalStateForTest() const noexcept {
  std::scoped_lock guard(chain_mu_);
  return pending_wal_state_ != nullptr;
}

bool Transaction::IsPendingWalDegradedForTest() const noexcept {
  std::scoped_lock guard(chain_mu_);
  return pending_wal_state_ != nullptr && pending_wal_state_->degraded;
}

size_t Transaction::PendingWalLsmRunsForTest() const noexcept {
  std::scoped_lock guard(chain_mu_);
  return pending_wal_state_ != nullptr ? pending_wal_state_->lsm_runs.size()
                                       : 0;
}

void Transaction::ForcePendingWalDegradedForTest() noexcept {
  std::vector<SpilledLsmRun> dropped_runs;
  std::unique_ptr<SpillSegmentWriter> old_writer;
  {
    std::scoped_lock guard(chain_mu_);
    if (pending_wal_state_ == nullptr) {
      return;
    }
    pending_wal_state_->degraded = true;
    std::vector<lsn_t>().swap(pending_wal_state_->own_lsns_inline);
    std::vector<PendingLsmSlot>().swap(pending_wal_state_->lsm_inline);
    dropped_runs = std::move(pending_wal_state_->lsm_runs);
    pending_wal_state_->lsm_runs.clear();
    old_writer = std::move(pending_wal_state_->own_lsns_writer);
  }
  dropped_runs.clear();
  if (old_writer != nullptr) {
    old_writer->Abort();
  }
  if (pending_wal_state_ != nullptr) {
    pending_wal_state_->mem_charge.ReleaseAll();
  }
}

uint64_t Transaction::HashPendingLsmKey(page_id_t root,
                                        std::string_view key) noexcept {
  return SplitMix64(
      HashCombine64(SplitMix64(static_cast<uint64_t>(root)), Fnv1a64(key)));
}

uint64_t Transaction::HashPendingLsmSplitKey(page_id_t root,
                                             std::string_view prefix,
                                             std::string_view suffix) noexcept {
  const uint64_t key_hash = Fnv1a64(suffix, Fnv1a64(prefix));
  return SplitMix64(
      HashCombine64(SplitMix64(static_cast<uint64_t>(root)), key_hash));
}

Transaction::PendingLsmKeyMatcher::PendingLsmKeyMatcher(
    std::span<const std::string_view> keys) {
  sorted_.reserve(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    sorted_.push_back(KeyEntry{.key = keys[i], .index = i});
    max_key_len_ = std::max(max_key_len_, keys[i].size());
  }
  std::sort(sorted_.begin(), sorted_.end(),
            [](const KeyEntry& a, const KeyEntry& b) {
              if (a.key != b.key) {
                return a.key < b.key;
              }
              return a.index < b.index;
            });
  if (sorted_.size() > 16) {
    use_map_ = true;
    map_.reserve(sorted_.size());
    uint32_t pos = 0;
    const auto total = static_cast<uint32_t>(sorted_.size());
    while (pos < total) {
      uint32_t end = pos + 1;
      while (end < total && sorted_[end].key == sorted_[pos].key) {
        ++end;
      }
      map_.emplace(sorted_[pos].key, IndexRange{.begin = pos, .end = end});
      pos = end;
    }
  }
}

Transaction::PendingLsmKeyMatcher::IndexRange
Transaction::PendingLsmKeyMatcher::Lookup(std::string_view key) const noexcept {
  if (use_map_) {
    const auto it = map_.find(key);
    return it == map_.end() ? IndexRange{} : it->second;
  }
  const auto lo =
      std::lower_bound(sorted_.begin(), sorted_.end(), key,
                       [](const KeyEntry& entry, std::string_view target) {
                         return entry.key < target;
                       });
  if (lo == sorted_.end() || lo->key != key) {
    return {};
  }
  auto hi = lo + 1;
  while (hi != sorted_.end() && hi->key == key) {
    ++hi;
  }
  return {.begin = static_cast<uint32_t>(lo - sorted_.begin()),
          .end = static_cast<uint32_t>(hi - sorted_.begin())};
}

void Transaction::PendingLsmKeyMatcher::DispatchRecord(
    page_id_t root, const LogRecord& record,
    const std::function<void(size_t, const LogRecord&)>& fn) {
  if (record.pid != root || sorted_.empty()) {
    return;
  }
  if (record.type == LogType::kLsmPut || record.type == LogType::kLsmDelete) {
    const IndexRange range = Lookup(record.key);
    for (uint32_t i = range.begin; i < range.end; ++i) {
      fn(sorted_[i].index, record);
    }
    return;
  }
  if (record.type != LogType::kLsmPutBatch) {
    return;
  }
  const std::string_view suffix = record.key;
  if (suffix.size() > max_key_len_) {
    return;
  }
  const std::string_view packed = record.redo_data;
  if (packed.size() < sizeof(uint32_t)) {
    return;
  }
  uint32_t count = 0;
  std::memcpy(&count, packed.data(), sizeof(count));
  if (count == 0 || count > LogRecord::kMaxLsmBatchKeys) {
    return;
  }
  if (sorted_.size() <= 64 || sorted_.size() * 4 < count) {
    bool any_suffix = false;
    for (const KeyEntry& entry : sorted_) {
      if (entry.key.size() >= suffix.size() &&
          entry.key.compare(entry.key.size() - suffix.size(), suffix.size(),
                            suffix) == 0) {
        any_suffix = true;
        break;
      }
    }
    if (!any_suffix) {
      return;
    }
  }
  if (sorted_.front().key == sorted_.back().key) {
    const std::string_view target = sorted_.front().key;
    if (target.size() < suffix.size() ||
        target.compare(target.size() - suffix.size(), suffix.size(), suffix) !=
            0) {
      return;
    }
    const std::string_view wanted_prefix =
        target.substr(0, target.size() - suffix.size());
    size_t off = sizeof(uint32_t);
    bool matched = false;
    for (uint32_t i = 0; i < count; ++i) {
      if (off + sizeof(uint16_t) > packed.size()) {
        return;
      }
      const auto length = static_cast<size_t>(
          static_cast<unsigned char>(packed[off]) |
          (static_cast<unsigned>(static_cast<unsigned char>(packed[off + 1]))
           << 8U));
      off += sizeof(uint16_t);
      if (off + length > packed.size()) {
        return;
      }
      const std::string_view prefix = packed.substr(off, length);
      off += length;
      scratch_.assign(prefix);
      scratch_.append(suffix);
      if (i > 0 && !(prev_scratch_ < scratch_)) {
        return;
      }
      prev_scratch_.swap(scratch_);
      if (prefix == wanted_prefix) {
        matched = true;
      }
    }
    if (off != packed.size() || !matched) {
      return;
    }
    LogRecord put = LogRecord::LsmPutLogRecord(record.prev_lsn, record.owner,
                                               root, target, {});
    put.record_lsn = record.record_lsn;
    for (const KeyEntry& entry : sorted_) {
      fn(entry.index, put);
    }
    return;
  }

  batch_prefixes_scratch_.clear();
  batch_prefixes_scratch_.reserve(count);
  size_t off = sizeof(uint32_t);
  for (uint32_t i = 0; i < count; ++i) {
    if (off + sizeof(uint16_t) > packed.size()) {
      return;
    }
    const auto length = static_cast<size_t>(
        static_cast<unsigned char>(packed[off]) |
        (static_cast<unsigned>(static_cast<unsigned char>(packed[off + 1]))
         << 8U));
    off += sizeof(uint16_t);
    if (off + length > packed.size()) {
      return;
    }
    const std::string_view prefix = packed.substr(off, length);
    off += length;
    scratch_.assign(prefix);
    scratch_.append(suffix);
    if (i > 0 && !(prev_scratch_ < scratch_)) {
      return;
    }
    prev_scratch_.swap(scratch_);
    batch_prefixes_scratch_.push_back(prefix);
  }
  if (off != packed.size()) {
    return;
  }
  for (const std::string_view prefix : batch_prefixes_scratch_) {
    scratch_.assign(prefix);
    scratch_.append(suffix);
    const IndexRange range = Lookup(scratch_);
    if (range.begin < range.end) {
      LogRecord put = LogRecord::LsmPutLogRecord(record.prev_lsn, record.owner,
                                                 root, scratch_, {});
      put.record_lsn = record.record_lsn;
      for (uint32_t i = range.begin; i < range.end; ++i) {
        fn(sorted_[i].index, put);
      }
    }
  }
}

void Transaction::AppendRecordToPendingWalStateLocked(PendingWalState* pws,
                                                      const LogRecord& record,
                                                      lsn_t rec_lsn) {
  if (pws == nullptr || pws->degraded || !IsWalPayloadType(record.type)) {
    return;
  }
  pws->own_lsns_inline.push_back(rec_lsn);
  if (record.type == LogType::kLsmPut || record.type == LogType::kLsmDelete) {
    pws->lsm_inline.push_back(PendingLsmSlot{
        .hash64 = HashPendingLsmKey(record.pid, record.key),
        .rec_lsn = rec_lsn,
    });
    return;
  }
  if (record.type != LogType::kLsmPutBatch) {
    return;
  }
  const std::string_view packed = record.redo_data;
  if (packed.size() < sizeof(uint32_t)) {
    return;
  }
  uint32_t count = 0;
  std::memcpy(&count, packed.data(), sizeof(count));
  if (count == 0 || count > LogRecord::kMaxLsmBatchKeys) {
    return;
  }
  const size_t prev_size = pws->lsm_inline.size();
  size_t off = sizeof(uint32_t);
  for (uint32_t i = 0; i < count; ++i) {
    if (off + sizeof(uint16_t) > packed.size()) {
      pws->lsm_inline.resize(prev_size);
      return;
    }
    const auto length = static_cast<size_t>(
        static_cast<unsigned char>(packed[off]) |
        (static_cast<unsigned>(static_cast<unsigned char>(packed[off + 1]))
         << 8U));
    off += sizeof(uint16_t);
    if (off + length > packed.size()) {
      pws->lsm_inline.resize(prev_size);
      return;
    }
    const std::string_view prefix = packed.substr(off, length);
    off += length;
    pws->lsm_inline.push_back(PendingLsmSlot{
        .hash64 = HashPendingLsmSplitKey(record.pid, prefix, record.key),
        .rec_lsn = rec_lsn,
    });
  }
  if (off != packed.size()) {
    pws->lsm_inline.resize(prev_size);
  }
}

size_t Transaction::ComputePendingWalResidentBytesLocked(
    const PendingWalState& pws) noexcept {
  size_t bytes = (pws.own_lsns_inline.capacity() * sizeof(lsn_t)) +
                 (pws.lsm_inline.capacity() * sizeof(PendingLsmSlot));
  for (const SpilledLsmRun& run : pws.lsm_runs) {
    bytes += run.block_max_hashes.capacity() * sizeof(uint64_t);
  }
  if (pws.own_lsns_writer != nullptr) {
    bytes += pws.spill_writer_buf_bytes;
  }
  return bytes;
}

StatusOr<Transaction::SpilledLsmRun> Transaction::WriteSortedPendingLsmRun(
    const std::shared_ptr<SpillStore>& store,
    const std::vector<PendingLsmSlot>& slots, size_t writer_buf_bytes) {
  SpilledLsmRun run;
  if (slots.empty()) {
    return run;
  }
  SpillSegmentWriter writer(store.get(), writer_buf_bytes);
  RETURN_IF_FAIL(writer.EnsureOpen());
  run.min_hash = slots.front().hash64;
  run.max_hash = slots.back().hash64;
  run.entry_count = slots.size();
  constexpr size_t kBlockSlots = kPendingLsmBlockSlots;
  const size_t num_blocks = (slots.size() + kBlockSlots - 1) / kBlockSlots;
  run.block_max_hashes.reserve(num_blocks);
  for (size_t b = 0; b < num_blocks; ++b) {
    const size_t end_idx = std::min((b + 1) * kBlockSlots, slots.size());
    run.block_max_hashes.push_back(slots[end_idx - 1].hash64);
  }
  RETURN_IF_FAIL(
      writer.Write(slots.data(), slots.size() * sizeof(PendingLsmSlot)));
  ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish(/*keep_empty=*/false));
  try {
    run.segment = std::make_shared<const SpilledSegmentHandle>(store, seg_id);
  } catch (const std::bad_alloc&) {
    store->DropSegment(seg_id);
    return Status::kMemoryLimitExceeded;
  }
  return run;
}

StatusOr<Transaction::SpilledLsmRun> Transaction::CompactPendingLsmRuns(
    const std::shared_ptr<SpillStore>& store,
    const std::vector<SpilledLsmRun>& runs,
    const std::vector<PendingLsmSlot>& sorted_tail, size_t writer_buf_bytes) {
  struct MergeItem {
    PendingLsmSlot slot;
    size_t source_idx{0};
  };
  struct MergeItemGreater {
    bool operator()(const MergeItem& a, const MergeItem& b) const noexcept {
      if (a.slot.hash64 != b.slot.hash64) {
        return a.slot.hash64 > b.slot.hash64;
      }
      return a.slot.rec_lsn > b.slot.rec_lsn;
    }
  };
  const size_t reader_buf_bytes = std::max<size_t>(
      sizeof(PendingLsmSlot) * 32,
      std::min<size_t>(4096, writer_buf_bytes) & ~(sizeof(PendingLsmSlot) - 1));
  std::vector<SpillSegmentReader> readers;
  readers.reserve(runs.size());
  std::vector<size_t> remaining;
  remaining.reserve(runs.size());

  std::priority_queue<MergeItem, std::vector<MergeItem>, MergeItemGreater> heap;
  for (size_t i = 0; i < runs.size(); ++i) {
    if (runs[i].segment == nullptr || runs[i].entry_count == 0) {
      readers.emplace_back(store.get(), kInvalidSpillSegmentId,
                           reader_buf_bytes);
      remaining.push_back(0);
      continue;
    }
    readers.emplace_back(runs[i].segment->store.get(),
                         runs[i].segment->segment_id, reader_buf_bytes);
    RETURN_IF_FAIL(readers.back().Open());
    if (readers.back().TotalSize() !=
        runs[i].entry_count * sizeof(PendingLsmSlot)) {
      return StatusError(StatusCode::kCorrupt,
                         "pending LSM spill run size mismatch");
    }
    PendingLsmSlot first{};
    RETURN_IF_FAIL(readers.back().ReadPod(&first));
    remaining.push_back(runs[i].entry_count - 1);
    heap.push(MergeItem{.slot = first, .source_idx = i});
  }

  size_t tail_pos = 0;
  const size_t tail_source = runs.size();
  if (!sorted_tail.empty()) {
    heap.push(MergeItem{.slot = sorted_tail[0], .source_idx = tail_source});
    tail_pos = 1;
  }

  SpilledLsmRun merged;
  if (heap.empty()) {
    return merged;
  }
  SpillSegmentWriter writer(store.get(), writer_buf_bytes);
  RETURN_IF_FAIL(writer.EnsureOpen());

  constexpr size_t kBlockSlots = kPendingLsmBlockSlots;
  std::array<PendingLsmSlot, kBlockSlots> out_chunk{};
  size_t out_chunk_len = 0;
  bool has_prev = false;
  PendingLsmSlot prev{};

  while (!heap.empty()) {
    const MergeItem top = heap.top();
    heap.pop();
    if (!has_prev || top.slot.hash64 != prev.hash64 ||
        top.slot.rec_lsn != prev.rec_lsn) {
      if (!has_prev) {
        merged.min_hash = top.slot.hash64;
      }
      merged.max_hash = top.slot.hash64;
      ++merged.entry_count;
      out_chunk[out_chunk_len++] = top.slot;
      if (out_chunk_len == kBlockSlots) {
        merged.block_max_hashes.push_back(out_chunk[out_chunk_len - 1].hash64);
        RETURN_IF_FAIL(writer.Write(out_chunk.data(),
                                    out_chunk_len * sizeof(PendingLsmSlot)));
        out_chunk_len = 0;
      }
      prev = top.slot;
      has_prev = true;
    }
    if (top.source_idx == tail_source) {
      if (tail_pos < sorted_tail.size()) {
        heap.push(MergeItem{.slot = sorted_tail[tail_pos++],
                            .source_idx = tail_source});
      }
    } else if (remaining[top.source_idx] > 0) {
      PendingLsmSlot next{};
      RETURN_IF_FAIL(readers[top.source_idx].ReadPod(&next));
      --remaining[top.source_idx];
      heap.push(MergeItem{.slot = next, .source_idx = top.source_idx});
    }
  }
  if (out_chunk_len > 0) {
    merged.block_max_hashes.push_back(out_chunk[out_chunk_len - 1].hash64);
    RETURN_IF_FAIL(
        writer.Write(out_chunk.data(), out_chunk_len * sizeof(PendingLsmSlot)));
  }
  ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish(/*keep_empty=*/false));
  try {
    merged.segment =
        std::make_shared<const SpilledSegmentHandle>(store, seg_id);
  } catch (const std::bad_alloc&) {
    store->DropSegment(seg_id);
    return Status::kMemoryLimitExceeded;
  }
  return merged;
}

void Transaction::FlushPendingWalStateOutsideLock(
    bool need_own_flush, bool need_lsm_flush,
    size_t wanted_charge_bytes) noexcept {
  std::vector<SpilledLsmRun> existing_runs;
  auto degrade_all = [&]() noexcept {
    std::vector<SpilledLsmRun> dropped_runs;
    PendingWalState* pws = nullptr;
    {
      std::scoped_lock guard(chain_mu_);
      pws = pending_wal_state_.get();
      if (pws != nullptr) {
        pws->degraded = true;
        std::vector<lsn_t>().swap(pws->own_lsns_inline);
        std::vector<PendingLsmSlot>().swap(pws->lsm_inline);
        dropped_runs = std::move(pws->lsm_runs);
        pws->lsm_runs.clear();
      }
    }
    dropped_runs.clear();
    existing_runs.clear();
    if (pws != nullptr) {
      if (pws->own_lsns_writer != nullptr) {
        pws->own_lsns_writer->Abort();
        pws->own_lsns_writer.reset();
      }
      pws->mem_charge.ReleaseAll();
    }
  };

  try {
    if (!need_own_flush && !need_lsm_flush) {
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr || pws->degraded) {
        return;
      }
      const size_t cur = pws->mem_charge.Bytes();
      if (wanted_charge_bytes > cur) {
        if (!pws->mem_charge.TryAdd(wanted_charge_bytes - cur,
                                    /*respect_soft_limit=*/false)) {
          degrade_all();
        }
      } else if (wanted_charge_bytes < cur) {
        pws->mem_charge.Release(cur - wanted_charge_bytes);
      }
      return;
    }

    if (write_set_spill_store_ == nullptr && transaction_manager_ != nullptr) {
      write_set_spill_store_ =
          transaction_manager_->GetOrCreateWriteSetSpillStore();
    }
    const std::shared_ptr<SpillStore> store = write_set_spill_store_;
    if (store == nullptr) {
      degrade_all();
      return;
    }

    std::vector<lsn_t> own_to_flush;
    std::vector<PendingLsmSlot> lsm_to_flush;
    size_t orig_lsm_flush_count = 0;
    bool need_compact = false;
    size_t writer_buf_bytes = 512;
    size_t own_cap = 64;
    size_t lsm_cap = 128;
    {
      std::scoped_lock guard(chain_mu_);
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr || pws->degraded) {
        return;
      }
      writer_buf_bytes = pws->spill_writer_buf_bytes;
      own_cap = pws->own_lsn_inline_cap;
      lsm_cap = pws->lsm_inline_cap;
      if (need_own_flush && !pws->own_lsns_inline.empty()) {
        own_to_flush = pws->own_lsns_inline;
      }
      if (need_lsm_flush && !pws->lsm_inline.empty()) {
        lsm_to_flush = pws->lsm_inline;
        orig_lsm_flush_count = lsm_to_flush.size();
        need_compact = pws->lsm_runs.size() + 1 >= kMaxPendingLsmRuns;
        if (need_compact) {
          existing_runs = pws->lsm_runs;
        }
      }
    }

    if (!own_to_flush.empty()) {
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr) {
        return;
      }
      if (pws->own_lsns_writer == nullptr) {
        pws->own_lsns_writer =
            std::make_unique<SpillSegmentWriter>(store.get(), writer_buf_bytes);
        if (pws->own_lsns_writer->EnsureOpen() != Status::kSuccess) {
          degrade_all();
          return;
        }
      }
      if (pws->own_lsns_writer->Write(own_to_flush.data(),
                                      own_to_flush.size() * sizeof(lsn_t)) !=
          Status::kSuccess) {
        degrade_all();
        return;
      }
    }

    SpilledLsmRun new_run;
    if (!lsm_to_flush.empty()) {
      std::sort(lsm_to_flush.begin(), lsm_to_flush.end(),
                [](const PendingLsmSlot& a, const PendingLsmSlot& b) {
                  if (a.hash64 != b.hash64) {
                    return a.hash64 < b.hash64;
                  }
                  return a.rec_lsn < b.rec_lsn;
                });
      lsm_to_flush.erase(
          std::unique(lsm_to_flush.begin(), lsm_to_flush.end(),
                      [](const PendingLsmSlot& a, const PendingLsmSlot& b) {
                        return a.hash64 == b.hash64 && a.rec_lsn == b.rec_lsn;
                      }),
          lsm_to_flush.end());
      StatusOr<SpilledLsmRun> run_or =
          need_compact
              ? CompactPendingLsmRuns(store, existing_runs, lsm_to_flush,
                                      writer_buf_bytes)
              : WriteSortedPendingLsmRun(store, lsm_to_flush, writer_buf_bytes);
      if (!run_or.HasValue()) {
        degrade_all();
        return;
      }
      new_run = run_or.MoveValue();
    }

    std::vector<SpilledLsmRun> dropped_runs;
    size_t target_charge_bytes = wanted_charge_bytes;
    {
      std::scoped_lock guard(chain_mu_);
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr || pws->degraded) {
        return;
      }
      if (!own_to_flush.empty() &&
          pws->own_lsns_inline.size() >= own_to_flush.size()) {
        pws->own_lsns_inline.erase(
            pws->own_lsns_inline.begin(),
            pws->own_lsns_inline.begin() +
                static_cast<std::ptrdiff_t>(own_to_flush.size()));
        if (pws->own_lsns_inline.empty() &&
            pws->own_lsns_inline.capacity() > own_cap * 2) {
          std::vector<lsn_t>().swap(pws->own_lsns_inline);
        }
      }
      if (orig_lsm_flush_count > 0 &&
          pws->lsm_inline.size() >= orig_lsm_flush_count) {
        pws->lsm_inline.erase(
            pws->lsm_inline.begin(),
            pws->lsm_inline.begin() +
                static_cast<std::ptrdiff_t>(orig_lsm_flush_count));
        if (pws->lsm_inline.empty() &&
            pws->lsm_inline.capacity() > lsm_cap * 2) {
          std::vector<PendingLsmSlot>().swap(pws->lsm_inline);
        }
        if (need_compact) {
          dropped_runs = std::move(pws->lsm_runs);
          pws->lsm_runs.clear();
        }
        if (new_run.entry_count > 0) {
          pws->lsm_runs.push_back(std::move(new_run));
        }
      }
      target_charge_bytes = ComputePendingWalResidentBytesLocked(*pws);
    }
    dropped_runs.clear();
    existing_runs.clear();

    PendingWalState* pws = pending_wal_state_.get();
    if (pws != nullptr) {
      const size_t cur = pws->mem_charge.Bytes();
      if (target_charge_bytes > cur) {
        if (!pws->mem_charge.TryAdd(target_charge_bytes - cur,
                                    /*respect_soft_limit=*/false)) {
          degrade_all();
        }
      } else if (target_charge_bytes < cur) {
        pws->mem_charge.Release(cur - target_charge_bytes);
      }
    }
  } catch (...) {
    degrade_all();
  }
}

std::ostream& operator<<(std::ostream& o, const TransactionStatus& t) {
  switch (t) {
    case TransactionStatus::kUnknown:
      o << "Unknown";
      break;
    case TransactionStatus::kRunning:
      o << "Running";
      break;
    case TransactionStatus::kCommitted:
      o << "Committed";
      break;
    case TransactionStatus::kAborted:
      o << "Aborted";
      break;
  }
  return o;
}

Transaction::~Transaction() noexcept {
  cancel_ptr_.store(nullptr, std::memory_order_release);
  FinishRunningNoexcept();
}

void Transaction::FinishRunningNoexcept() noexcept {
  if (!IsFinished()) {
    TransactionManager* const manager = transaction_manager_;
    if (manager != nullptr) {
      if (manager->recovery_ != nullptr) {
        try {
          const Status aborted = manager->Abort(*this);
          if (!aborted.ok()) {
            LOG(ERROR) << "automatic transaction abort failed: " << aborted;
          }
        } catch (...) {
          failed_.store(true, std::memory_order_release);
        }
      }
      if (!IsFinished()) {
        MarkAbortStarted();
        try {
          manager->RemoveWaitForEdgesOf(txn_id_);
        } catch (...) {
          failed_.store(true, std::memory_order_release);
        }
        if (manager->recovery_ == nullptr && HasLogRecord() &&
            manager->page_manager_ != nullptr) {
          manager->fail_stop_.store(true, std::memory_order_release);
        }
        if (manager->page_manager_ != nullptr && !staged_records_.empty()) {
          try {
            const Status undone = manager->page_manager_->ApplyTransactionAbort(
                txn_id_, staged_records_);
            if (!undone.ok()) {
              LOG(ERROR) << "automatic transaction undo failed: " << undone;
              manager->fail_stop_.store(true, std::memory_order_release);
            }
            staged_records_.clear();
          } catch (...) {
            failed_.store(true, std::memory_order_release);
          }
        }
        staged_charge_.ReleaseAll();
        staged_bytes_ = 0;
        wal_reread_mode_ = false;
        pending_wal_state_.reset();
        try {
          manager->AbortVersions(*this);
        } catch (...) {
          failed_.store(true, std::memory_order_release);
        }
        if (manager->page_manager_ != nullptr) {
          try {
            manager->page_manager_->AbortOutOfLineValues(txn_id_);
          } catch (...) {
            failed_.store(true, std::memory_order_release);
          }
        }
        status_.store(TransactionStatus::kAborted, std::memory_order_release);
        try {
          manager->ForgetTransaction(*this);
        } catch (...) {
          failed_.store(true, std::memory_order_release);
        }
      }
    } else {
      status_.store(TransactionStatus::kAborted, std::memory_order_release);
    }
  }
  FinalizeFinishHooks();
}

void Transaction::AddFinishHook(std::shared_ptr<TransactionFinishHook> hook) {
  if (hook == nullptr) {
    return;
  }
  {
    std::scoped_lock lock(finish_hooks_mu_);
    if (!finish_hooks_finalized_.load(std::memory_order_relaxed)) {
      finish_hooks_.push_back(std::move(hook));
      return;
    }
  }
  const TransactionStatus status = status_.load(std::memory_order_acquire);
  if (status == TransactionStatus::kCommitted ||
      status == TransactionStatus::kAborted) {
    hook->OnTransactionFinished(status);
  }
}

void Transaction::FinalizeFinishHooks() noexcept {
  if (!IsFinished()) {
    return;
  }
  std::vector<std::shared_ptr<TransactionFinishHook>> hooks;
  {
    std::scoped_lock lock(finish_hooks_mu_);
    if (finish_hooks_finalized_.exchange(true, std::memory_order_relaxed)) {
      return;
    }
    hooks.swap(finish_hooks_);
  }
  const TransactionStatus status = status_.load(std::memory_order_acquire);
  for (const auto& hook : hooks) {
    if (hook == nullptr) {
      continue;
    }
    try {
      hook->OnTransactionFinished(status);
    } catch (const std::exception& error) {
      std::fprintf(stderr, "tinylamb: transaction finish hook threw: %s\n",
                   error.what());
      continue;
    } catch (...) {
      std::fprintf(
          stderr,
          "tinylamb: transaction finish hook threw an unknown exception\n");
      continue;
    }
  }
}

Transaction::Transaction(txn_id_t txn_id, TransactionManager* tm,
                         bool read_only)
    : txn_id_(txn_id),

      shard_epoch_(NextShardEpoch()),
      transaction_manager_(tm),
      status_(TransactionStatus::kRunning),
      read_only_(read_only) {}

// Begin() registers the address of the Transaction it is about to return.
// NRVO usually makes that address the final one; when the return instead
// move-constructs (e.g. Database::BeginContext moves the result into
// TransactionContext::txn_), follow the registration so the manager's
// active_transactions_ map never points at the moved-from object.
Transaction::Transaction(Transaction&& o) noexcept
    : txn_id_(o.txn_id_),
      snapshot_ts_(o.snapshot_ts_),
      read_set_count_(o.read_set_count_),
      staged_bytes_(o.staged_bytes_),
      shard_epoch_(NextShardEpoch()),
      write_epoch_(o.write_epoch_.load(std::memory_order_acquire)),
      read_state_mutex_(std::move(o.read_state_mutex_)),
      // chain_mu_ is not in the init list on purpose: it stays per-object.
      prev_lsn_(o.prev_lsn_.load(std::memory_order_relaxed)),
      prev_end_lsn_(o.prev_end_lsn_.load(std::memory_order_relaxed)),
      first_lsn_(o.first_lsn_.load(std::memory_order_relaxed)),
      durability_dependence_(
          o.durability_dependence_.load(std::memory_order_acquire)),
      transaction_manager_(o.transaction_manager_),
      statement_timeout_ms_(
          o.statement_timeout_ms_.load(std::memory_order_relaxed)),
      statement_deadline_ns_(
          o.statement_deadline_ns_.load(std::memory_order_relaxed)),
      recycled_page_allocations_(std::move(o.recycled_page_allocations_)),
      mutated_index_roots_(std::move(o.mutated_index_roots_)),
      index_undo_reservations_(std::move(o.index_undo_reservations_)),
      staged_records_(std::move(o.staged_records_)),
      staged_charge_(std::move(o.staged_charge_)),
      pending_wal_state_(std::move(o.pending_wal_state_)),
      finish_hooks_(std::move(o.finish_hooks_)),
      serialization_scratch_(std::move(o.serialization_scratch_)),
      read_set_(std::move(o.read_set_)),
      mutated_incarnations_(std::move(o.mutated_incarnations_)),
      layout_generation_checks_(std::move(o.layout_generation_checks_)),
      live_incarnation_checks_(std::move(o.live_incarnation_checks_)),
      version_read_caches_(std::move(o.version_read_caches_)),
      write_set_(std::move(o.write_set_)),
      write_set_spill_store_(std::move(o.write_set_spill_store_)),
      wal_reread_mode_(o.wal_reread_mode_),
      has_log_(o.has_log_.load(std::memory_order_relaxed)),
      finish_hooks_finalized_(
          o.finish_hooks_finalized_.load(std::memory_order_acquire)),
      status_(o.status_.load(std::memory_order_relaxed)),
      failed_(o.failed_.load(std::memory_order_acquire)),
      read_only_(o.read_only_),
      wounded_(o.wounded_.load(std::memory_order_acquire)),
      canceled_(o.canceled_.load(std::memory_order_acquire)),
      cancel_state_(std::move(o.cancel_state_)),
      abort_started_ns_(o.abort_started_ns_.load(std::memory_order_acquire)),
      catalog_dirty_(o.catalog_dirty_.load(std::memory_order_acquire)),
      intent_wait_failure_(o.intent_wait_failure_),
      write_set_failure_status_(std::move(o.write_set_failure_status_)) {
  cancel_ptr_.store(cancel_state_.get(), std::memory_order_release);
  o.cancel_ptr_.store(nullptr, std::memory_order_release);
  debug_phase_.store(o.debug_phase_.load(std::memory_order_relaxed),
                     std::memory_order_relaxed);
  debug_tid_.store(o.debug_tid_.load(std::memory_order_relaxed),
                   std::memory_order_relaxed);
  if (o.transaction_manager_ != nullptr) {
    o.transaction_manager_->MoveActiveTransaction(&o, this);
  }
  // Neutralize the moved-from object: it no longer owns a registry slot or
  // manager services (mirrors PageRef's move convention).
  o.transaction_manager_ = nullptr;
  o.finish_hooks_.clear();
  o.finish_hooks_finalized_ = true;
  if (o.canceled_.exchange(false, std::memory_order_acq_rel)) {
    Cancel();
  }
  o.wal_reread_mode_ = false;
  o.staged_bytes_ = 0;
  o.read_set_count_ = 0;
  o.shard_epoch_ = 0;
}

Status Transaction::PreCommit() { return PreCommitImpl(nullptr); }

StatusOr<lsn_t> Transaction::PrepareCommitForDurableReply() {
  lsn_t target = 0;
  RETURN_IF_FAIL(PreCommitImpl(&target));
  return target;
}

Status Transaction::PreCommitImpl(lsn_t* external_durability_target) {
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsFailed()) {
    Status abort_status = Status::kRuntimeError;
    try {
      abort_status = Abort();
    } catch (...) {
      failed_.store(true, std::memory_order_release);
    }
    FinishRunningNoexcept();
    return abort_status != Status::kSuccess ? abort_status
                                            : Status::kRuntimeError;
  }
  if (transaction_manager_ == nullptr) {
    return Status::kRuntimeError;
  }
  Status result =
      transaction_manager_->PreCommit(*this, external_durability_target);
  // Adopt the manager-assigned status: the pre-publish AddLog-failure path
  // reports kAborted, while the post-publish durability-failure path keeps
  // kCommitted (published versions cannot be retracted).  Overwriting a
  // failed-but-committed outcome with kAborted here would let a later Abort()
  // roll back data other transactions may already have read.
  if (IsFinished()) {
    return result;
  }
  if (result == Status::kSuccess) {
    status_ = TransactionStatus::kCommitted;
  } else {
    // A failed PreCommit must not be reported as committed.
    FinishRunningNoexcept();
  }
  return result;
}

Status Transaction::Abort() {
  if (IsFinished()) {
    return Status::kSuccess;
  }
  if (transaction_manager_ == nullptr) {
    status_.store(TransactionStatus::kAborted, std::memory_order_release);
    FinalizeFinishHooks();
    return Status::kRuntimeError;
  }
  if (transaction_manager_->recovery_ == nullptr) {
    MarkAbortStarted();
    transaction_manager_->RemoveWaitForEdgesOf(txn_id_);
    Status undo_error = Status::kSuccess;
    if (HasLogRecord() && transaction_manager_->page_manager_ != nullptr) {
      transaction_manager_->fail_stop_.store(true, std::memory_order_release);
    }
    if (transaction_manager_->page_manager_ != nullptr &&
        !staged_records_.empty()) {
      try {
        undo_error = transaction_manager_->page_manager_->ApplyTransactionAbort(
            txn_id_, staged_records_);
        if (!undo_error.ok()) {
          transaction_manager_->fail_stop_.store(true,
                                                 std::memory_order_release);
        }
      } catch (...) {
        undo_error = StatusError(StatusCode::kRuntimeError,
                                 "abort undo threw without recovery");
        transaction_manager_->fail_stop_.store(true, std::memory_order_release);
      }
      staged_records_.clear();
    }
    staged_charge_.ReleaseAll();
    staged_bytes_ = 0;
    wal_reread_mode_ = false;
    pending_wal_state_.reset();
    try {
      transaction_manager_->AbortVersions(*this);
    } catch (const std::exception& error) {
      LOG(ERROR) << "AbortVersions threw without recovery for transaction "
                 << txn_id_ << ": " << error.what();
      if (undo_error == Status::kSuccess) {
        undo_error = StatusError(StatusCode::kRuntimeError, error.what());
      }
    } catch (...) {
      LOG(ERROR) << "AbortVersions threw without recovery for transaction "
                 << txn_id_;
      if (undo_error == Status::kSuccess) {
        undo_error =
            StatusError(StatusCode::kRuntimeError, "abort versions threw");
      }
    }
    if (transaction_manager_->page_manager_ != nullptr) {
      try {
        transaction_manager_->page_manager_->AbortOutOfLineValues(txn_id_);
      } catch (const std::exception& error) {
        LOG(ERROR) << "AbortOutOfLineValues threw without recovery for "
                      "transaction "
                   << txn_id_ << ": " << error.what();
      } catch (...) {
        LOG(ERROR) << "AbortOutOfLineValues threw without recovery for "
                      "transaction "
                   << txn_id_;
      }
    }
    status_.store(TransactionStatus::kAborted, std::memory_order_release);
    transaction_manager_->ForgetTransaction(*this);
    FinalizeFinishHooks();
    if (undo_error != Status::kSuccess) {
      return undo_error;
    }
    return HasLogRecord() ? Status::kRuntimeError : Status::kSuccess;
  }
  return transaction_manager_->Abort(*this);
}

bool Transaction::AddReadSet(const RowPosition& rp) {
  if (IsFinished() || read_state_mutex_ == nullptr) {
    return false;
  }
  // MV2PL readers use snapshot-visible row versions and therefore never take
  // a lock that conflicts with a writer's exclusive lock.
  // Keep a bounded diagnostic sample in RAM so large scans never blow kTx.
  std::scoped_lock state_guard(*read_state_mutex_);
  ++read_set_count_;
  if (read_set_.size() < kMaxDiagnosticReadSetEntries) {
    read_set_.insert(rp);
  }
  return true;
}

bool Transaction::TryInsertWriteSet(const RowPosition& rp, Status* error_out) {
  std::shared_ptr<SpillStore> store;
  // Mirrors TransactionManager::kDefaultWriteSetSpillEntries (4096) when no
  // manager is attached.
  size_t threshold = TransactionManager::kDefaultWriteSetSpillEntries;
  if (transaction_manager_ != nullptr) {
    threshold = transaction_manager_->EffectiveWriteSetSpillThresholdEntries();
    if (!write_set_.IsDiskSpilled()) {
      // P472: the manager's spill store never changes once created, so
      // fetch (and mutex-guard) it at most once per transaction instead of
      // taking the global write_set_spill_mu_ on every insert while the
      // write set sits in the 64..threshold pre-spill window.
      if (write_set_spill_store_ == nullptr &&
          write_set_.size() >= std::min<size_t>(threshold, 64)) {
        write_set_spill_store_ =
            transaction_manager_->GetOrCreateWriteSetSpillStore();
      }
      store = write_set_spill_store_;
    }
  } else {
    // Apply the same memory-budget cap as
    // TransactionManager::EffectiveWriteSetSpillThresholdEntries: a
    // manager-less (embedded/test) Transaction must not hold 4096 entries
    // resident when the process budget would shrink the threshold to 16.
    const size_t pool_max = ProcessMemoryBudget::Global().EffectivePoolMaxBytes(
        MemoryPoolKind::kTx);
    if (pool_max > 0) {
      const size_t by_bytes = std::max<size_t>(16, (pool_max / 8) / 40);
      threshold = std::min(threshold, by_bytes);
    }
  }
  uint64_t spilled_bytes = 0;
  bool initial_spill = false;
  const bool ok = write_set_.TryInsert(rp, store, threshold, &spilled_bytes,
                                       &initial_spill, error_out);
  if (transaction_manager_ != nullptr && (initial_spill || spilled_bytes > 0)) {
    transaction_manager_->RecordWriteSetSpill(spilled_bytes, initial_spill);
  }
  return ok;
}

bool Transaction::AddWriteSet(const RowPosition& rp) {
  write_set_failure_status_ = Status::kSuccess;
  // IsFinished() must be enforced, not just asserted: a stale caller that
  // keeps writing through a committed transaction would install a permanent
  // write intent that no PreCommit/Abort can ever release (both short-circuit
  // on a finished status), blocking that row for the life of the database.
  if (IsFailed()) {
    RecordWriteSetFailure(Status::kRuntimeError);
    return false;
  }
  if (IsFinished() || read_only_ || transaction_manager_ == nullptr) {
    return false;
  }
  if (IsWounded()) {
    RecordIntentWaitFailure(IntentWaitFailure::kWounded);
    return false;
  }
  if (transaction_manager_->FailStopped()) {
    RecordIntentWaitFailure(IntentWaitFailure::kFailStopped);
    RecordWriteSetFailure(StatusError(StatusCode::kIOError,
                                      "transaction manager is fail-stopped"));
    return false;
  }
  if (HasWriteSet(rp)) {
    return true;
  }
  {
    UnwindGuard rollback(
        [this, &rp] { transaction_manager_->ReleaseWriteIntent(*this, rp); });
    if (!transaction_manager_->AcquireWriteIntent(*this, rp, true)) {
      rollback.Disarm();
      return false;
    }
    Status insert_err = Status::kSuccess;
    if (!TryInsertWriteSet(rp, &insert_err)) {
      RecordWriteSetFailure(insert_err != Status::kSuccess
                                ? std::move(insert_err)
                                : Status::kMemoryLimitExceeded);
      return false;
    }
    rollback.Disarm();
    return true;
  }
}

bool Transaction::AddWriteSet(const RowPosition& rp, std::string_view before) {
  write_set_failure_status_ = Status::kSuccess;
  if (IsFailed()) {
    RecordWriteSetFailure(Status::kRuntimeError);
    return false;
  }
  if (IsFinished() || read_only_ || transaction_manager_ == nullptr) {
    return false;
  }
  if (IsWounded()) {
    RecordIntentWaitFailure(IntentWaitFailure::kWounded);
    return false;
  }
  if (transaction_manager_->FailStopped()) {
    RecordIntentWaitFailure(IntentWaitFailure::kFailStopped);
    RecordWriteSetFailure(StatusError(StatusCode::kIOError,
                                      "transaction manager is fail-stopped"));
    return false;
  }
  if (HasWriteSet(rp)) {
    // The write set may have pre-reserved this row without a before-image
    // (TryAddWriteSet); re-acquire so the image is recorded and concurrent
    // snapshots keep seeing the pre-update value.
    const bool acquired =
        transaction_manager_->AcquireWriteIntent(*this, rp, true, before);
    if (!acquired) {
      MarkFailed();
    }
    return acquired;
  }
  {
    UnwindGuard rollback(
        [this, &rp] { transaction_manager_->ReleaseWriteIntent(*this, rp); });
    if (!transaction_manager_->AcquireWriteIntent(*this, rp, true, before)) {
      rollback.Disarm();
      return false;
    }
    Status insert_err = Status::kSuccess;
    if (!TryInsertWriteSet(rp, &insert_err)) {
      RecordWriteSetFailure(insert_err != Status::kSuccess
                                ? std::move(insert_err)
                                : Status::kMemoryLimitExceeded);
      return false;
    }
    rollback.Disarm();
    return true;
  }
}

bool Transaction::TryAddWriteSet(const RowPosition& rp) {
  write_set_failure_status_ = Status::kSuccess;
  if (IsFailed()) {
    RecordWriteSetFailure(Status::kRuntimeError);
    return false;
  }
  if (IsFinished() || read_only_ || transaction_manager_ == nullptr) {
    return false;
  }
  if (IsWounded()) {
    RecordIntentWaitFailure(IntentWaitFailure::kWounded);
    return false;
  }
  if (transaction_manager_->FailStopped()) {
    RecordIntentWaitFailure(IntentWaitFailure::kFailStopped);
    RecordWriteSetFailure(StatusError(StatusCode::kIOError,
                                      "transaction manager is fail-stopped"));
    return false;
  }
  if (HasWriteSet(rp)) {
    return true;
  }
  {
    UnwindGuard rollback(
        [this, &rp] { transaction_manager_->ReleaseWriteIntent(*this, rp); });
    if (!transaction_manager_->AcquireWriteIntent(*this, rp, false)) {
      rollback.Disarm();
      return false;
    }
    Status insert_err = Status::kSuccess;
    if (!TryInsertWriteSet(rp, &insert_err)) {
      RecordWriteSetFailure(insert_err != Status::kSuccess
                                ? std::move(insert_err)
                                : Status::kMemoryLimitExceeded);
      return false;
    }
    rollback.Disarm();
    return true;
  }
}

bool Transaction::WriteIntentUnavailable(const RowPosition& rp) const {
  if (IsFailed() || IsFinished() || read_only_ ||
      transaction_manager_ == nullptr || IsWounded() ||
      transaction_manager_->FailStopped()) {
    return true;
  }
  if (HasWriteSet(rp)) {
    return false;
  }
  return transaction_manager_->HasForeignWriteIntent(*this, rp);
}

bool Transaction::SnapshotSeesRow(const RowPosition& rp) const {
  return transaction_manager_ != nullptr &&
         transaction_manager_->SnapshotSeesRow(*this, rp);
}

void Transaction::ReleaseWriteIntent(const RowPosition& rp) {
  if (transaction_manager_ == nullptr) {
    write_set_.erase(rp);
    return;
  }
  if (!transaction_manager_->ReleaseWriteIntent(*this, rp)) {
    return;
  }
  // The reservation is gone from the chain; keeping rp in the write set
  // would let a later write on the same slot skip AcquireWriteIntent and
  // reach RegisterVersionWrite with no pending intent.
  write_set_.erase(rp);
}

Transaction::VersionCacheShard& Transaction::ThreadShard() {
  // Readers must finish before the owner moves or destroys the transaction,
  // including its shard map, lock, and the references returned here.
  // Thread-local shortcut so the shard-map lock is taken once per thread
  // instead of once per row.  The process-wide epoch guards against stale
  // entries when a destroyed transaction's address or id is reused.
  thread_local uint64_t owner_epoch = 0;
  thread_local VersionCacheShard* shard = nullptr;
  if (shard_epoch_ != 0 && owner_epoch == shard_epoch_ && shard != nullptr) {
    return *shard;
  }
  std::scoped_lock state_guard(*read_state_mutex_);
  std::unique_ptr<VersionCacheShard>& entry =
      version_read_caches_[std::this_thread::get_id()];
  if (!entry) {
    entry = std::make_unique<VersionCacheShard>();
  }
  if (shard_epoch_ != 0) {
    owner_epoch = shard_epoch_;
    shard = entry.get();
  }
  return *entry;
}

uint64_t Transaction::NextShardEpoch() noexcept {
  static std::atomic<uint64_t> counter{1};
  return counter.fetch_add(1, std::memory_order_relaxed);
}

StatusOr<std::string_view> Transaction::ReadVersion(
    const RowPosition& rp, std::optional<std::string_view> physical,
    bool resolve_head) {
  if (IsFinished()) {
    return StatusError(StatusCode::kRuntimeError,
                       "cannot read through a finished transaction");
  }
  if (transaction_manager_ != nullptr && transaction_manager_->FailStopped()) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  // Read-only scans can use the chain-free physical-image fast path. A
  // read-write transaction must consult the version shard even when the
  // page counter is zero: another worker using this transaction may have
  // published a chain entry just before incrementing that counter, and its
  // own staged value must remain visible across workers.
  if (transaction_manager_ != nullptr && physical && read_only_ &&
      transaction_manager_->VersionShardIdle(rp)) {
    return *physical;
  }
  // Note: read_set_ is diagnostic bookkeeping only (MV2PL readers never
  // conflict with writers), so this path does not populate it; per-row
  // insertion under a shared lock would serialize concurrent scan workers.
  if (transaction_manager_ == nullptr) {
    if (!physical) {
      return Status::kNotExists;
    }
    return *physical;
  }
  {
    // Cache hit for this thread.  Only read-only transactions may serve a
    // cached value directly: they never write, so an epoch-current entry is
    // provably identical to what the manager would return for the fixed
    // snapshot.  Read-write transactions always consult the manager below so
    // their own in-flight writes are never masked by any shard's cache --
    // this is the cross-worker read-your-writes guarantee.
    if (read_only_) {
      VersionCacheShard& shard = ThreadShard();
      std::scoped_lock shard_lock(shard.mutex);
      const auto found = shard.entries.find(rp);
      if (found != shard.entries.end() &&
          CacheEntryCurrent(found->second.epoch)) {
        return std::string_view(*found->second.value);
      }
    }
  }
  // Sample write_epoch_ BEFORE reading from the version shard so a concurrent
  // InvalidatePageVersions() (which erases shards and then bumps write_epoch_)
  // cannot race with cache insertion and leave a pre-invalidation value
  // stamped with the post-invalidation epoch.
  const uint64_t epoch_before = write_epoch_.load(std::memory_order_acquire);
  StatusOr<std::optional<std::string>> visible =
      transaction_manager_->ReadVersion(*this, rp, physical, resolve_head);
  if (!visible.HasValue()) {
    return visible.GetStatus();
  }
  if (!visible.Value().has_value()) {
    // The manager served the latched page image: the row's authoritative
    // version equals *physical byte for byte. Skip the read cache entirely
    // -- the view's lifetime is the caller's page pin, and a scan never
    // re-reads a position, so caching would only add a string copy, an
    // insert and an eviction per row.  (The manager only answers nullopt
    // when it was handed a physical image; a missing one is kNotExists.)
    if (!physical) {
      return Status::kNotExists;
    }
    return *physical;
  }
  std::optional<std::string> served = std::move(visible).MoveValue();
  if (!served) {
    // Unreachable: the nullopt branch above already returned a view of the
    // physical image, so a disengaged optional cannot get here.
    return Status::kNotExists;
  }
  VersionCacheShard& shard = ThreadShard();
  std::scoped_lock shard_lock(shard.mutex);
  constexpr size_t kMaxVersionReadCache = 4096;
  constexpr size_t kMaxVersionReadCacheBytes = 1ULL << 20;  // 1 MiB / shard
  constexpr size_t kMaxRetiredViews = 4096;
  constexpr size_t kMinRetiredViews = 16;
  constexpr size_t kMaxRetiredViewBytes = 1ULL << 20;  // 1 MiB / shard
  auto trim_retired = [&shard]() {
    while (shard.retired.size() > kMaxRetiredViews ||
           (shard.retired.size() > kMinRetiredViews &&
            shard.retired_bytes > kMaxRetiredViewBytes)) {
      const size_t front_bytes = shard.retired.front()->size();
      shard.retired_bytes = shard.retired_bytes > front_bytes
                                ? shard.retired_bytes - front_bytes
                                : 0;
      shard.retired.pop_front();
    }
  };
  if (!read_only_ ||
      write_epoch_.load(std::memory_order_acquire) != epoch_before) {
    // Read-write transactions never consult the cache (the lookup above is
    // read_only_-gated for the read-your-writes guarantee), and a read-only
    // transaction whose write_epoch_ advanced concurrently (e.g.
    // InvalidatePageVersions) must not cache a pre-invalidation value. Park
    // the served string in the retired pool directly so the returned view
    // stays valid without polluting shard.entries.
    try {
      const size_t served_bytes = served->size();
      auto boxed = std::make_unique<std::string>(std::move(*served));
      shard.retired.push_back(std::move(boxed));
      shard.retired_bytes += served_bytes;
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "version read cache retired-pool allocation failed");
    }
    trim_retired();
    return std::string_view(*shard.retired.back());
  }
  const uint64_t epoch = epoch_before;
  const size_t new_bytes = served->size();
  std::unique_ptr<std::string> replacement;
  try {
    replacement = std::make_unique<std::string>(std::move(*served));
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "version read cache entry allocation failed");
  }
  // Retire the previously cached string for this key (if any): a caller may
  // still hold a view into it from an earlier read of the same row. Allocate
  // the retired-deque slot BEFORE moving out existing->second.value so a
  // bad_alloc never leaves a null pointer in shard.entries or drifts counters.
  auto iter = shard.entries.find(rp);
  if (iter != shard.entries.end()) {
    try {
      shard.retired.emplace_back(nullptr);
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "version read cache retired-pool allocation failed");
    }
    const size_t old_bytes = iter->second.value->size();
    shard.retired.back() = std::move(iter->second.value);
    iter->second.value = std::move(replacement);
    iter->second.epoch = epoch;
    shard.entries_bytes =
        shard.entries_bytes > old_bytes ? shard.entries_bytes - old_bytes : 0;
    shard.retired_bytes += old_bytes;
    shard.entries_bytes += new_bytes;
  } else {
    try {
      auto [inserted_iter, inserted] =
          shard.entries.emplace(rp, VersionCacheEntry{
                                        .epoch = epoch,
                                        .value = std::move(replacement),
                                    });
      (void)inserted;
      iter = inserted_iter;
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "version read cache map insertion failed");
    }
    shard.entries_bytes += new_bytes;
  }
  while (shard.entries.size() > kMaxVersionReadCache ||
         (shard.entries.size() > 1 &&
          shard.entries_bytes > kMaxVersionReadCacheBytes)) {
    // Evict entries (never the one just inserted): the retired pool keeps the
    // evicted strings readable for callers that still hold a view into them.
    auto victim = shard.entries.begin();
    if (victim == iter) {
      ++victim;
    }
    try {
      shard.retired.emplace_back(nullptr);
    } catch (const std::bad_alloc&) {
      // iter is already safely installed; stop evicting rather than throwing.
      break;
    }
    const size_t victim_bytes = victim->second.value->size();
    shard.retired.back() = std::move(victim->second.value);
    shard.entries_bytes = shard.entries_bytes > victim_bytes
                              ? shard.entries_bytes - victim_bytes
                              : 0;
    shard.retired_bytes += victim_bytes;
    shard.entries.erase(victim);
  }
  trim_retired();
  return std::string_view(*iter->second.value);
}

Status Transaction::RegisterVersionWrite(
    const RowPosition& rp, std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  if (transaction_manager_ == nullptr || read_state_mutex_ == nullptr) {
    return Status::kSuccess;
  }
  std::scoped_lock state_guard(*read_state_mutex_);
  // Invalidate every shard's cached entries for this generation: any worker
  // under this transaction that reads after the new version registers must
  // not serve a pre-write value from its cache.  Entries tagged with the
  // older epoch are simply skipped; they are never freed out from under
  // their readers.
  write_epoch_.fetch_add(1, std::memory_order_release);
  return transaction_manager_->RegisterVersionWrite(*this, rp, before, after);
  // Only read-only transactions populate their thread-local cache, and this
  // write path cannot be one; the epoch bump above invalidates every shard.
}

bool Transaction::CancelStagedVersion(const RowPosition& rp) {
  // Best-effort rollback helper called from Status-returning WAL error paths
  // (see RowPage::Insert/Update/Delete). The cleanup containers and callbacks
  // below (write_set_, ForgetVersionChain, the version shards) are not
  // noexcept, so an allocation failure in this path must not escape into the
  // Status boundary. Report an incomplete cancellation through the bool
  // result instead: callers either translate `false` into a Status (the
  // Update path) or have already marked the transaction failed.
  try {
    if (transaction_manager_ == nullptr) {
      write_set_.erase(rp);
      return true;
    }
    bool canceled = false;
    bool notify_waiters = false;
    std::shared_ptr<const TransactionManager::SpilledVersionSegment>
        dropped_segment;
    auto& shard =
        transaction_manager_
            ->version_shards_[tinylamb::TransactionManager::VersionShardIndex(
                rp)];
    {
      std::scoped_lock lock(shard.mutex);
      const auto found = shard.versions.find(rp);
      if (found == shard.versions.end()) {
        canceled = true;
      } else if (found->second.pending &&
                 found->second.pending->owner == ID() &&
                 found->second.pending->staged) {
        // Release the payload accounting before dropping the staged version:
        // every sibling path (ReleaseWriteIntent / AbortVersions /
        // CommitVersions) does this, and the write-set erase below means no
        // later abort can recover the charge if we skip it here.
        transaction_manager_->ReleaseVersionPayloadBytes(
            found->second.pending->payload.InlineBytes());
        dropped_segment =
            std::move(found->second.pending->payload.spilled_segment);
        found->second.pending.reset();
        notify_waiters = shard.waiter_count.load(std::memory_order_relaxed) > 0;
        canceled = true;
        if (found->second.committed.empty()) {
          shard.versions.erase(found);
          transaction_manager_->ForgetVersionChain(rp);
        }
      }
    }
    dropped_segment.reset();
    if (notify_waiters) {
      shard.write_intent_released.notify_all();
    }
    if (!canceled) {
      return false;
    }
    write_set_.erase(rp);
    InvalidateVersionReadCache();
    return true;
  } catch (const std::exception& error) {
    std::fprintf(stderr,
                 "tinylamb: CancelStagedVersion failed for txn %llu: %s\n",
                 static_cast<unsigned long long>(txn_id_), error.what());
    return false;
  } catch (...) {
    std::fprintf(stderr,
                 "tinylamb: CancelStagedVersion failed for txn %llu: unknown "
                 "exception\n",
                 static_cast<unsigned long long>(txn_id_));
    return false;
  }
}

bool Transaction::RequiresHistoricalRead() const {
  return transaction_manager_ != nullptr &&
         transaction_manager_->RequiresHistoricalRead(*this);
}

bool Transaction::IndexKeysMayBeStale() const {
  return transaction_manager_ != nullptr &&
         transaction_manager_->IndexKeysMayBeStale(*this);
}

bool Transaction::IndexKeysMayBeStale(page_id_t index_root) const {
  return transaction_manager_ != nullptr &&
         transaction_manager_->IndexKeysMayBeStale(*this, index_root);
}

StatusOr<lsn_t> Transaction::AppendLog(const LogRecord& lr) {
  LogRecord record;
  try {
    record = lr;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory preparing WAL log record");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "WAL log record exceeds maximum size");
  }
  return AppendLogImpl(std::move(record));
}

StatusOr<lsn_t> Transaction::AppendLog(LogRecord&& lr) {
  return AppendLogImpl(std::move(lr));
}

StatusOr<lsn_t> Transaction::AppendLogImpl(LogRecord&& record) {
  if (read_only_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "read-only transaction cannot append WAL");
  }
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsWounded()) {
    return Status::kConflicts;
  }
  if (IsFailed()) {
    return Status::kRuntimeError;
  }
  if (transaction_manager_ == nullptr ||
      transaction_manager_->logger_ == nullptr) {
    // Default-constructed ("for test purpose only") and moved-from
    // transactions have no WAL. Every other manager-dependent method degrades
    // safely; dereferencing logger_ here would segfault across a Status
    // boundary.
    return StatusError(StatusCode::kRuntimeError,
                       "transaction has no WAL logger");
  }
  if (transaction_manager_->FailStopped()) {
    return StatusError(StatusCode::kIOError,
                       "transaction manager is fail-stopped");
  }
  // The per-transaction chain mutex (not a manager-wide lock): it makes
  // {record append, prev_lsn/first_lsn stores} atomic with respect to the
  // checkpoint's active-transaction snapshot while leaving unrelated
  // transactions' appends fully parallel.
  std::unique_lock<std::mutex> chain_guard(chain_mu_);
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsWounded()) {
    return Status::kConflicts;
  }
  DebugSetPhase("wal-append");
  const UnwindGuard clear_phase([&] { DebugSetPhase(nullptr); });
  try {
    record.prev_lsn = prev_lsn_.load(std::memory_order_relaxed);
    serialization_scratch_.clear();
    record.SerializeTo(serialization_scratch_);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory preparing WAL log record");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "WAL log record exceeds maximum size");
  }
  const size_t rec_bytes = serialization_scratch_.size();
  RETURN_IF_FAIL(transaction_manager_->logger_->CheckAppendSize(rec_bytes));
  // Reserve the serialized record before advancing the WAL. A transaction
  // without a recovery reader must keep every appended change for replay.
  const bool is_payload = IsWalPayloadType(record.type);
  const bool needs_staging = is_payload && !wal_reread_mode_;
  const bool can_reread = transaction_manager_->CanWalReread();
  const size_t reread_limit =
      can_reread ? transaction_manager_->EffectiveWalRereadThresholdBytes()
                 : std::numeric_limits<size_t>::max();
  bool staged = false;
  size_t newly_charged_bytes = 0;
  if (needs_staging) {
    const bool within_limit =
        rec_bytes <= reread_limit - std::min(staged_bytes_, reread_limit);
    if (within_limit) {
      const size_t need_total = staged_bytes_ + rec_bytes;
      const size_t held = staged_charge_.Bytes();
      bool charge_ok = need_total <= held;
      if (!charge_ok) {
        const size_t deficit = need_total - held;
        constexpr size_t kStagingChargeQuantum = size_t{64} << 10;
        const size_t headroom =
            reread_limit >= need_total ? reread_limit - need_total : 0;
        const size_t desired_total =
            need_total + std::min(kStagingChargeQuantum, headroom);
        const size_t desired_add = desired_total - held;
        const size_t avail = ProcessMemoryBudget::Global().Available();
        const size_t batch_bytes =
            avail >= desired_add ? desired_add : std::max(deficit, avail);
        if (staged_charge_.TryAdd(batch_bytes, /*respect_soft_limit=*/false)) {
          newly_charged_bytes = batch_bytes;
          charge_ok = true;
        }
      }
      if (charge_ok) {
        try {
          staged_records_.push_back(std::move(record));
          staged = true;
        } catch (const std::bad_alloc&) {
          staged_charge_.Release(newly_charged_bytes);
          newly_charged_bytes = 0;
        } catch (const std::length_error&) {
          staged_charge_.Release(newly_charged_bytes);
          newly_charged_bytes = 0;
        }
      }
    }
    if (!staged && !can_reread) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "cannot stage transaction WAL record");
    }
  }
  UnwindGuard undo_staging([&] {
    if (staged) {
      staged_records_.pop_back();
      staged_charge_.Release(newly_charged_bytes);
    }
  });
  ASSIGN_OR_RETURN(
      lsn_t, start,
      transaction_manager_->logger_->AddLog(serialization_scratch_));
  prev_lsn_ = start;
  if (!has_log_.load(std::memory_order_relaxed)) {
    first_lsn_.store(start, std::memory_order_relaxed);
  }
  has_log_.store(true, std::memory_order_release);
  prev_end_lsn_ = start + static_cast<lsn_t>(rec_bytes);
  bool need_own_flush = false;
  bool need_lsm_flush = false;
  bool need_charge_update = false;
  size_t wanted_charge_bytes = 0;
  if (staged) {
    staged_records_.back().record_lsn = start;
    staged_bytes_ += rec_bytes;
  } else if (is_payload) {
    if (!wal_reread_mode_) {
      wal_reread_mode_ = true;
      transaction_manager_->RecordWalRereadActivation();
      try {
        auto pws = std::make_unique<PendingWalState>();
        pws->own_lsn_inline_cap =
            std::clamp<size_t>(reread_limit / (4 * sizeof(lsn_t)), 64, 4096);
        pws->lsm_inline_cap = std::clamp<size_t>(
            reread_limit / (4 * sizeof(PendingLsmSlot)), 128, 8192);
        pws->spill_writer_buf_bytes =
            std::clamp<size_t>(reread_limit / 4, 512, 16384);
        pws->lsm_runs.reserve(kMaxPendingLsmRuns);
        for (LogRecord& sr : staged_records_) {
          AppendRecordToPendingWalStateLocked(pws.get(), sr, sr.record_lsn);
          std::string().swap(sr.key);
          std::string().swap(sr.redo_data);
          std::string().swap(sr.undo_data);
        }
        pending_wal_state_ = std::move(pws);
      } catch (const std::exception& error) {
        LOG(WARN) << "pending WAL activation fell back to degraded mode for "
                     "txn "
                  << txn_id_ << ": " << error.what();
        if (pending_wal_state_ != nullptr) {
          pending_wal_state_->degraded = true;
          std::vector<lsn_t>().swap(pending_wal_state_->own_lsns_inline);
          std::vector<PendingLsmSlot>().swap(pending_wal_state_->lsm_inline);
        }
      } catch (...) {
        LOG(WARN) << "pending WAL activation fell back to degraded mode for "
                     "txn "
                  << txn_id_;
        if (pending_wal_state_ != nullptr) {
          pending_wal_state_->degraded = true;
          std::vector<lsn_t>().swap(pending_wal_state_->own_lsns_inline);
          std::vector<PendingLsmSlot>().swap(pending_wal_state_->lsm_inline);
        }
      }
      std::vector<LogRecord>().swap(staged_records_);
      staged_charge_.ReleaseAll();
      staged_bytes_ = 0;
    }
    if (pending_wal_state_ != nullptr && !pending_wal_state_->degraded) {
      try {
        AppendRecordToPendingWalStateLocked(pending_wal_state_.get(), record,
                                            start);
      } catch (const std::exception& error) {
        LOG(WARN) << "pending WAL append fell back to degraded mode for txn "
                  << txn_id_ << ": " << error.what();
        pending_wal_state_->degraded = true;
        std::vector<lsn_t>().swap(pending_wal_state_->own_lsns_inline);
        std::vector<PendingLsmSlot>().swap(pending_wal_state_->lsm_inline);
      } catch (...) {
        LOG(WARN) << "pending WAL append fell back to degraded mode for txn "
                  << txn_id_;
        pending_wal_state_->degraded = true;
        std::vector<lsn_t>().swap(pending_wal_state_->own_lsns_inline);
        std::vector<PendingLsmSlot>().swap(pending_wal_state_->lsm_inline);
      }
    }
    if (pending_wal_state_ != nullptr && !pending_wal_state_->degraded) {
      need_own_flush = pending_wal_state_->own_lsns_inline.size() >=
                       pending_wal_state_->own_lsn_inline_cap;
      need_lsm_flush = pending_wal_state_->lsm_inline.size() >=
                       pending_wal_state_->lsm_inline_cap;
      wanted_charge_bytes =
          ComputePendingWalResidentBytesLocked(*pending_wal_state_);
      need_charge_update =
          need_own_flush || need_lsm_flush ||
          wanted_charge_bytes > pending_wal_state_->mem_charge.Bytes();
    }
  }
  undo_staging.Disarm();
  chain_guard.unlock();
  if (need_charge_update) {
    FlushPendingWalStateOutsideLock(need_own_flush, need_lsm_flush,
                                    wanted_charge_bytes);
  }
  return start;
}

StatusOr<lsn_t> Transaction::InsertLog(page_id_t pid, slot_t slot,
                                       std::string_view redo) {
  return AppendLog(
      LogRecord::InsertingLogRecord(prev_lsn_, txn_id_, pid, slot, redo));
}

OutOfLineStore* Transaction::OutOfLineStorePtr() const noexcept {
  PageManager* pm = transaction_manager_ != nullptr
                        ? transaction_manager_->page_manager_
                        : nullptr;
  return pm != nullptr ? &pm->GetOutOfLineStore() : nullptr;
}

TxnOutOfLineResolver Transaction::MakeOutOfLineResolver() const {
  OutOfLineStore* store = OutOfLineStorePtr();
  if (store == nullptr) {
    return {nullptr, txn_id_, nullptr};
  }
  return {store, txn_id_, store->AcquirePin()};
}

StatusOr<OutOfLineValueId> Transaction::WriteOutOfLineValue(
    std::string_view payload) {
  OutOfLineStore* store = OutOfLineStorePtr();
  if (store == nullptr) {
    return StatusError(StatusCode::kRuntimeError,
                       "out-of-line store unavailable");
  }
  if (transaction_manager_ == nullptr ||
      transaction_manager_->logger_ == nullptr) {
    return StatusError(StatusCode::kRuntimeError,
                       "transaction logger unavailable for out-of-line write");
  }
  const size_t max_wal = std::min(Logger::kMaxRecordSize,
                                  transaction_manager_->logger_->SegmentSize());
  const uint32_t chunk_size = store->EffectiveChunkSize(max_wal);
  uint32_t chunk_count = 0;
  uint32_t whole_crc = 0;
  ASSIGN_OR_RETURN(OutOfLineValueId, id,
                   store->StagePendingValue(txn_id_, payload, chunk_size,
                                            &chunk_count, &whole_crc));
  const std::string raw_id = id.ToRawBytes();
  size_t pos = 0;
  for (uint32_t c = 0; c < chunk_count; ++c) {
    const size_t n = std::min<size_t>(chunk_size, payload.size() - pos);
    const std::string_view slice(payload.data() + pos, n);
    StatusOr<lsn_t> lsn =
        AppendLog(LogRecord::ValueChunkLogRecord(0, txn_id_, raw_id, c, slice));
    if (!lsn.HasValue()) {
      MarkFailed();
      return lsn.GetStatus();
    }
    store->RecordWalPayloadBytes(n);
    pos += n;
  }
  StatusOr<lsn_t> seal_lsn = AppendLog(LogRecord::ValueSealLogRecord(
      0, txn_id_, raw_id, payload.size(), chunk_size, chunk_count, whole_crc));
  if (!seal_lsn.HasValue()) {
    MarkFailed();
    return seal_lsn.GetStatus();
  }
  return id;
}

StatusOr<lsn_t> Transaction::UpdateLog(page_id_t pid, slot_t slot,
                                       std::string_view redo,
                                       std::string_view undo) {
  return AppendLog(
      LogRecord::UpdatingLogRecord(prev_lsn_, txn_id_, pid, slot, redo, undo));
}

StatusOr<lsn_t> Transaction::AppendPhysicalUpdateCompensation(
    page_id_t pid, slot_t slot, std::string_view redo) {
  return AppendLog(LogRecord::CompensateUpdatingLogRecord(prev_lsn_, txn_id_,
                                                          pid, slot, redo));
}

StatusOr<lsn_t> Transaction::DeleteLog(page_id_t pid, slot_t slot,
                                       std::string_view undo) {
  return AppendLog(
      LogRecord::DeletingLogRecord(prev_lsn_, txn_id_, pid, slot, undo));
}

StatusOr<lsn_t> Transaction::SetRowPageNextLog(page_id_t pid, page_id_t redo,
                                               page_id_t undo) {
  return AppendLog(
      LogRecord::SetRowPageNextLogRecord(prev_lsn_, txn_id_, pid, redo, undo));
}

StatusOr<lsn_t> Transaction::SetRowPagePrevLog(page_id_t pid, page_id_t redo,
                                               page_id_t undo) {
  return AppendLog(
      LogRecord::SetRowPagePrevLogRecord(prev_lsn_, txn_id_, pid, redo, undo));
}

StatusOr<lsn_t> Transaction::LsmPutLog(page_id_t root, std::string_view key,
                                       std::string_view value,
                                       std::string_view prev_value,
                                       bool had_prev) {
  return AppendLog(LogRecord::LsmPutLogRecord(prev_lsn_, txn_id_, root, key,
                                              value, prev_value, had_prev));
}

StatusOr<lsn_t> Transaction::LsmDeleteLog(page_id_t root, std::string_view key,
                                          std::string_view prev_value) {
  return AppendLog(
      LogRecord::LsmDeleteLogRecord(prev_lsn_, txn_id_, root, key, prev_value));
}

StatusOr<lsn_t> Transaction::LsmPutBatchLog(
    page_id_t root, std::string_view suffix,
    const std::vector<std::string>& prefixes) {
  if (prefixes.size() > LogRecord::kMaxLsmBatchKeys) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many keys for one kLsmPutBatch record");
  }
  for (const std::string& prefix : prefixes) {
    if (prefix.size() > LogRecord::kMaxLsmBatchPrefixBytes) {
      return StatusError(StatusCode::kInvalidArgument,
                         "prefix exceeds kLsmPutBatch 16-bit length limit");
    }
  }
  return AppendLog(LogRecord::LsmPutBatchLogRecord(prev_lsn_, txn_id_, root,
                                                   suffix, prefixes));
}

StatusOr<lsn_t> Transaction::LsmDestroyLog(page_id_t root) {
  return AppendLog(LogRecord::LsmDestroyLogRecord(prev_lsn_, txn_id_, root));
}

Status Transaction::ReserveIndexUndoBytes(page_id_t pid, size_t bytes) {
  if (bytes == 0 || transaction_manager_ == nullptr) {
    return Status::kSuccess;
  }
  return transaction_manager_->ReserveIndexUndoBytes(*this, pid, bytes);
}

StatusOr<lsn_t> Transaction::AllocatePageLog(page_id_t allocated_page_id,
                                             PageType new_page_type) {
  return AppendLog(LogRecord::AllocatePageLogRecord(
      prev_lsn_, txn_id_, allocated_page_id, new_page_type));
}

StatusOr<lsn_t> Transaction::DestroyPageLog(
    page_id_t destroyed_page_id, PageType /*old_page_type*/,
    std::string_view /*old_page_body*/) {
  return AppendLog(
      LogRecord::DestroyPageLogRecord(prev_lsn_, txn_id_, destroyed_page_id));
}

bool Transaction::NoWaitForConflicts() const {
  return transaction_manager_ != nullptr &&
         transaction_manager_->GetDeadlockPolicy() ==
             TransactionManager::DeadlockPolicy::kNoWait;
}

void Transaction::NoteWaitForHolder(txn_id_t holder, RowPosition row) const {
  if (transaction_manager_ == nullptr || holder == 0 || holder == txn_id_) {
    return;
  }
  if (transaction_manager_->GetDeadlockPolicy() ==
      TransactionManager::DeadlockPolicy::kDeadlockDetect) {
    transaction_manager_->AddWaitForEdge(txn_id_, holder, row);
  }
}

void Transaction::ClearWaitForHolder() const {
  if (transaction_manager_ == nullptr) {
    return;
  }
  if (transaction_manager_->GetDeadlockPolicy() ==
      TransactionManager::DeadlockPolicy::kDeadlockDetect) {
    transaction_manager_->RemoveWaitForEdge(txn_id_);
  }
}

Status Transaction::CommitWait() const {
  if (transaction_manager_ == nullptr) {
    return Status::kSuccess;
  }
  return transaction_manager_->WaitForWalDurable(
      std::max(PrevRecordEndLSN(), DurabilityDependence()));
}

namespace {
std::atomic<int64_t>& StatementTimeoutOverrideMs() noexcept {
  static std::atomic<int64_t> val{-1};
  return val;
}

Status CheckDeadlineNs(int64_t deadline) {
  if (deadline == 0) {
    return Status::kSuccess;
  }
  const int64_t now_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  if (now_ns >= deadline) {
    return StatusError(StatusCode::kQueryCanceled,
                       "statement timeout exceeded");
  }
  return Status::kSuccess;
}
}  // namespace

void Transaction::SetDefaultStatementTimeoutForTest(
    std::chrono::milliseconds timeout) noexcept {
  StatementTimeoutOverrideMs().store(timeout.count(),
                                     std::memory_order_release);
}

std::chrono::milliseconds Transaction::DefaultStatementTimeout() noexcept {
  const int64_t over =
      StatementTimeoutOverrideMs().load(std::memory_order_acquire);
  if (over >= 0) {
    return std::chrono::milliseconds(over);
  }
  static const int64_t kEnvTimeoutMs = []() -> int64_t {
    const char* raw =
        ::tinylamb::platform::GetEnv("TINYLAMB_STATEMENT_TIMEOUT_MS");
    if (raw == nullptr || *raw == '\0') {
      return 0;
    }
    char* end = nullptr;
    if (raw[0] == '-') {
      return 0;
    }
    errno = 0;
    const unsigned long long parsed = std::strtoull(raw, &end, 10);
    if (errno == ERANGE || end == raw || *end != '\0' ||
        parsed > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      return 0;
    }
    return static_cast<int64_t>(parsed);
  }();
  return std::chrono::milliseconds(kEnvTimeoutMs);
}

namespace {
// ms * 1e6 and now_ns + delta can both overflow int64 for extreme timeout
// values (e.g. a corrupt TINYLAMB_STATEMENT_TIMEOUT_MS). Saturate instead of
// invoking undefined behavior, which would make the deadline wrap into the
// past (instant timeout) or a small positive value (effectively unbounded).
int64_t SaturatingDeadlineNs(int64_t now_ns, int64_t ms) noexcept {
  if (ms <= 0) {
    return 0;
  }
  int64_t delta = 0;
  if (__builtin_mul_overflow(ms, INT64_C(1000000), &delta) || delta < 0) {
    return INT64_MAX;
  }
  int64_t deadline = 0;
  if (__builtin_add_overflow(now_ns, delta, &deadline)) {
    return INT64_MAX;
  }
  return deadline;
}
}  // namespace

void Transaction::SetStatementTimeout(
    std::chrono::milliseconds timeout) noexcept {
  const int64_t ms = timeout.count();
  statement_timeout_ms_.store(ms, std::memory_order_release);
  if (ms > 0) {
    const int64_t now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    statement_deadline_ns_.store(SaturatingDeadlineNs(now_ns, ms),
                                 std::memory_order_release);
  } else {
    statement_deadline_ns_.store(0, std::memory_order_release);
  }
}

std::chrono::milliseconds Transaction::StatementTimeout() const noexcept {
  const int64_t ms = statement_timeout_ms_.load(std::memory_order_acquire);
  if (ms >= 0) {
    return std::chrono::milliseconds(ms);
  }
  return DefaultStatementTimeout();
}

void Transaction::BeginStatementTimer() noexcept {
  if (IsCanceled()) {
    statement_deadline_ns_.store(1, std::memory_order_release);
    return;
  }
  const int64_t ms = StatementTimeout().count();
  if (ms > 0) {
    const int64_t now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    statement_deadline_ns_.store(SaturatingDeadlineNs(now_ns, ms),
                                 std::memory_order_release);
  } else {
    statement_deadline_ns_.store(0, std::memory_order_release);
  }
}

Status Transaction::CheckStatementTimeout() const noexcept {
  if (IsCanceled()) {
    return StatusError(StatusCode::kQueryCanceled, "query canceled");
  }
  return CheckDeadlineNs(
      statement_deadline_ns_.load(std::memory_order_relaxed));
}

std::shared_ptr<const std::atomic<bool>> Transaction::CancelSignal() noexcept {
  if (cancel_state_ == nullptr) {
    try {
      cancel_state_ = std::make_shared<std::atomic<bool>>(IsCanceled());
      cancel_ptr_.store(cancel_state_.get(), std::memory_order_release);
      if (IsCanceled()) {
        cancel_state_->store(true, std::memory_order_release);
      }
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
  }
  return cancel_state_;
}

Transaction::ScopedThreadStatementDeadline::ScopedThreadStatementDeadline(
    int64_t deadline_ns, const std::atomic<bool>* cancel_flag) noexcept
    : prev_deadline_ns_(ThreadStatementDeadlineSlot()),
      prev_cancel_flag_(ThreadStatementCancelFlagSlot()) {
  if (deadline_ns != 0) {
    int64_t& slot = ThreadStatementDeadlineSlot();
    slot = prev_deadline_ns_ == 0 ? deadline_ns
                                  : std::min(prev_deadline_ns_, deadline_ns);
  }
  if (cancel_flag != nullptr) {
    ThreadStatementCancelFlagSlot() = cancel_flag;
  }
}

Transaction::ScopedThreadStatementDeadline::~ScopedThreadStatementDeadline() {
  ThreadStatementDeadlineSlot() = prev_deadline_ns_;
  ThreadStatementCancelFlagSlot() = prev_cancel_flag_;
}

Status Transaction::CheckThreadStatementTimeout() noexcept {
  if (const std::atomic<bool>* cancel = ::tinylamb::ThreadStatementCancelFlag();
      cancel != nullptr && cancel->load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kQueryCanceled, "query canceled");
  }
  return CheckDeadlineNs(::tinylamb::ThreadStatementDeadlineNs());
}

int64_t Transaction::ThreadStatementDeadlineNs() noexcept {
  return ::tinylamb::ThreadStatementDeadlineNs();
}

const std::atomic<bool>* Transaction::ThreadStatementCancelFlag() noexcept {
  return ::tinylamb::ThreadStatementCancelFlag();
}

}  // namespace tinylamb
