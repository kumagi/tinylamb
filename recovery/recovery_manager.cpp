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

#include "recovery/recovery_manager.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/exception_status.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/file_io.hpp"
#include "common/status_or.hpp"
#include "page/page_manager.hpp"
#include "recovery/log_record.hpp"
#include "recovery/logger.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {

namespace {

// Compact sparse chunked bitset (8 KiB per 65,536 transactions = 0.125 B/txn
// dense) tracked in MemoryPoolKind::kStorage to keep Pass-1 recovery bounded
// even on huge uncheckpointed WAL windows.
class CompactTxnBitmap {
 public:
  static constexpr txn_id_t kChunkShift = 16;
  static constexpr txn_id_t kChunkMask = (txn_id_t{1} << kChunkShift) - 1;
  static constexpr size_t kWordsPerChunk = 1024;
  static constexpr size_t kWarnBytes = size_t{16} << 20;

  CompactTxnBitmap() = default;
  CompactTxnBitmap(const CompactTxnBitmap&) = delete;
  CompactTxnBitmap& operator=(const CompactTxnBitmap&) = delete;
  CompactTxnBitmap(CompactTxnBitmap&&) = delete;
  CompactTxnBitmap& operator=(CompactTxnBitmap&&) = delete;
  ~CompactTxnBitmap() {
    if (emergency_bytes_ > 0) {
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     emergency_bytes_);
    }
  }

  Status Insert(txn_id_t txn) {
    const txn_id_t chunk_id = txn >> kChunkShift;
    // Allocate first so a std::bad_alloc is turned into kNoSpace before any
    // budget accounting is touched; it must not escape RecoverFrom's Status
    // boundary (PageStorage::Create calls it without a handler).
    std::unique_ptr<std::array<uint64_t, kWordsPerChunk>>* slot = nullptr;
    try {
      slot = &chunks_[chunk_id];
    } catch (...) {
      return StatusFromCurrentException("CompactTxnBitmap map insert");
    }
    auto& chunk = *slot;
    if (chunk == nullptr) {
      constexpr size_t kChunkBytes = sizeof(*chunk);
      std::unique_ptr<std::array<uint64_t, kWordsPerChunk>> fresh;
      try {
        fresh = std::make_unique<std::array<uint64_t, kWordsPerChunk>>();
      } catch (...) {
        return StatusFromCurrentException("CompactTxnBitmap chunk alloc");
      }
      if (!charge_.TryAddWithReclaim(kChunkBytes) &&
          !charge_.TryAdd(kChunkBytes, /*respect_soft_limit=*/false)) {
        // Recovery metadata is a must-succeed allocation (ooca-v2.md §5.1):
        // a buffer pool capped below one chunk must not make the database
        // unopenable (sql_ooc_fuzzer: crash-reopen under a 16 KiB pool
        // failed with kMemoryLimitExceeded).  Unlike the WAL buffer, which
        // checks EmergencyLimit() and fails with kMemoryLimitExceeded above
        // it, this path unconditionally takes the chunk from the emergency
        // reserve; recovery cannot be declined. T1835: the reserve is now
        // capped centrally on the aggregate ledger; a rejection leaves the
        // chunk real-but-untracked, which still cannot decline recovery.
        const bool reserved = ProcessMemoryBudget::Global().ReserveEmergency(
            MemoryPoolKind::kStorage, kChunkBytes);
        if (reserved) {
          emergency_bytes_ += kChunkBytes;
        } else {
          // The committed bit is still recorded (chunk is always installed
          // below), but the memory escapes the budget ledger entirely — it
          // is not covered by emergency_bytes_ (never reserved, never
          // released).  Track it separately so warnings report the real
          // escaping total, and re-warn whenever the untracked total doubles
          // so a chronically exhausted budget cannot go silent after the
          // first chunk.
          untracked_bytes_ =
              untracked_bytes_ >
                      std::numeric_limits<size_t>::max() - kChunkBytes
                  ? std::numeric_limits<size_t>::max()
                  : untracked_bytes_ + kChunkBytes;
          if (!emergency_warned_ ||
              (untracked_bytes_ >= emergency_warned_bytes_ &&
               untracked_bytes_ - emergency_warned_bytes_ >=
                   emergency_warned_bytes_)) {
            emergency_warned_ = true;
            emergency_warned_bytes_ = untracked_bytes_;
            LOG(WARN)
                << "Recovery committed bitmap emergency reserve rejected; "
                << "using untracked chunk (" << kChunkBytes << " bytes, "
                << untracked_bytes_ << " bytes untracked so far)";
          }
        }
      }
      // The array was value-initialized by make_unique; no second memset.
      chunk = std::move(fresh);
      if (!warned_ &&
          charge_.Bytes() + emergency_bytes_ + untracked_bytes_ > kWarnBytes) {
        warned_ = true;
        // The warning threshold includes the emergency reserve, so report
        // the same total; showing only charge_.Bytes() would hide the bulk
        // of a bitmap that lives on the emergency budget.
        LOG(WARN) << "Recovery committed TXN bitmap exceeded "
                  << (kWarnBytes >> 20) << " MiB (bytes="
                  << (charge_.Bytes() + emergency_bytes_ + untracked_bytes_)
                  << "); WAL replay window may need more frequent checkpoints";
      }
    }
    const auto offset = static_cast<size_t>(txn & kChunkMask);
    (*chunk)[offset >> 6] |= (uint64_t{1} << (offset & 63U));
    return Status::kSuccess;
  }

  [[nodiscard]] bool Contains(txn_id_t txn) const noexcept {
    const auto it = chunks_.find(txn >> kChunkShift);
    if (it == chunks_.end() || it->second == nullptr) {
      return false;
    }
    const auto offset = static_cast<size_t>(txn & kChunkMask);
    return (((*it->second)[offset >> 6] >> (offset & 63U)) & uint64_t{1}) != 0;
  }

 private:
  std::unordered_map<txn_id_t,
                     std::unique_ptr<std::array<uint64_t, kWordsPerChunk>>>
      chunks_;
  ProcessMemoryCharge charge_{MemoryPoolKind::kStorage, 0, /*forced=*/false};
  size_t emergency_bytes_{0};
  // Bytes in chunks whose emergency reserve was rejected: real memory that
  // escapes the budget ledger entirely (never reserved, so never released).
  size_t untracked_bytes_{0};
  // Untracked total at the last emitted reserve-rejection warning; the next
  // warning fires when untracked_bytes_ doubles past it.
  size_t emergency_warned_bytes_{0};
  bool warned_{false};
  bool emergency_warned_{false};
};

// Charge-or-emergency accounting for the other must-succeed recovery
// metadata (CompactTxnBitmap carries the same contract inline): bytes land
// on kStorage while the pool admits them and on the emergency reserve
// otherwise, returned at scope exit (ooca-v2.md §5.1).  A destroy-heavy WAL
// window must not grow unaccounted the way the bitmap once did.
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type is
// non-copyable by design
class
    RecoveryMetaCharge {  // NOLINT(cppcoreguidelines-special-member-functions):
                          // scope-owned cleanup.

 public:
  explicit RecoveryMetaCharge(std::string_view what) : what_(what) {}
  ~RecoveryMetaCharge() {
    if (emergency_bytes_ > 0) {
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     emergency_bytes_);
    }
  }

  void Add(size_t bytes) {
    if (!charge_.TryAddWithReclaim(bytes) &&
        !charge_.TryAdd(bytes, /*respect_soft_limit=*/false)) {
      // T1835: only count granted reserves in emergency_bytes_ so the
      // ReleaseEmergency pairing stays symmetric against the capped ledger.
      if (ProcessMemoryBudget::Global().ReserveEmergency(
              MemoryPoolKind::kStorage, bytes)) {
        emergency_bytes_ += bytes;
      }
    }
    if (!warned_ &&
        charge_.Bytes() + emergency_bytes_ > CompactTxnBitmap::kWarnBytes) {
      warned_ = true;
      LOG(WARN) << "Recovery " << what_ << " bookkeeping exceeded "
                << (CompactTxnBitmap::kWarnBytes >> 20)
                << " MiB (bytes=" << charge_.Bytes() + emergency_bytes_
                << "); WAL replay window may need more frequent checkpoints";
    }
  }

 private:
  std::string_view what_;
  ProcessMemoryCharge charge_{MemoryPoolKind::kStorage, 0, /*forced=*/false};
  size_t emergency_bytes_{0};
  bool warned_{false};
};

}  // namespace

RecoveryManager::RecoveryManager(std::string_view log_path, PageManager* pm,
                                 size_t segment_size)
    : log_name_(log_path), segment_size_(segment_size), pm_(pm) {
  torn_tail_truncation_allowed_ = TornTailTruncationAllowed();
  if (segment_size_ == 0) {
    format_status_ = StatusError(StatusCode::kInvalidArgument,
                                 "WAL segment size must be > 0");
    return;
  }
  auto format = Logger::SegmentFormatAndSize(log_name_);
  if (format.HasValue()) {
    fixed_size_segments_ = format.Value().first;
    if (fixed_size_segments_ && format.Value().second != segment_size_) {
      format_status_ =
          StatusError(StatusCode::kCorrupt, "Fixed WAL geometry mismatch");
    }
  } else {
    // kCorrupt / kIOError must NOT be silently reinterpreted as variable-size
    // segments: that would decode the fixed-frame CRC trailer as records and
    // could truncate away committed WAL. Defer the error to RecoverFrom.
    format_status_ = format.GetStatus();
  }
}

RecoveryManager::ReadFd::~ReadFd() {
  if (fd >= 0) {
    platform::CloseFile(fd);
    fd = -1;
  }
}

void RecoveryManager::ClearSegmentFdCache() const {
  std::unordered_map<size_t, CachedReadFd> drained;
  {
    std::scoped_lock lock(read_fd_mutex_);
    drained.swap(segment_fds_);
    read_fd_lru_.clear();
  }
  // `drained` closes file descriptors outside `read_fd_mutex_`.
}

size_t RecoveryManager::CachedReadFdCountForTest() const {
  std::scoped_lock lock(read_fd_mutex_);
  return segment_fds_.size();
}

RecoveryManager::~RecoveryManager() { ClearSegmentFdCache(); }

std::shared_ptr<RecoveryManager::ReadFd> RecoveryManager::SegmentFdFor(
    lsn_t lsn) const {
  const size_t index = Logger::SegmentIndex(lsn, segment_size_);
  {
    std::scoped_lock lock(read_fd_mutex_);
    const auto found = segment_fds_.find(index);
    if (found != segment_fds_.end()) {
      read_fd_lru_.splice(read_fd_lru_.end(), read_fd_lru_,
                          found->second.lru_it);
      return found->second.fd;
    }
  }
  // Open and validate outside `read_fd_mutex_` so 32T/64T parallel recovery
  // never serializes filesystem syscalls on a single cache lock.
  const std::filesystem::path path = Logger::SegmentPath(log_name_, index);
  const int raw_fd =
      platform::OpenFile(path, {.mode = platform::OpenMode::kReadOnly});
  if (raw_fd < 0) {
    return {};
  }
  if (fixed_size_segments_) {
    const bool allow_torn = TornTailTruncationAllowedForInstance();
    // Validate the footer directly on `raw_fd` (no second open or .meta read),
    // serializing with live footer writes when a Logger is attached.
    const auto logical =
        logger_ != nullptr
            ? logger_->ReadSegmentLogicalSizeFromFd(raw_fd, index, allow_torn)
            : Logger::SegmentLogicalSizeFromFd(raw_fd, index, segment_size_,
                                               /*fixed_size=*/true, allow_torn);
    if (!logical.HasValue()) {
      platform::CloseFile(raw_fd);
      return {};
    }
  }
  std::shared_ptr<ReadFd> fd;
  try {
    fd = std::make_shared<ReadFd>(raw_fd);
  } catch (...) {
    platform::CloseFile(raw_fd);
    return {};
  }
  read_fd_open_count_.fetch_add(1, std::memory_order_relaxed);

  std::shared_ptr<ReadFd> evicted;
  {
    std::scoped_lock lock(read_fd_mutex_);
    if (const auto found = segment_fds_.find(index);
        found != segment_fds_.end()) {
      read_fd_lru_.splice(read_fd_lru_.end(), read_fd_lru_,
                          found->second.lru_it);
      evicted = std::move(fd);  // close duplicate outside lock
      return found->second.fd;
    }
    if (segment_fds_.size() >= kMaxCachedReadFds && !read_fd_lru_.empty()) {
      const size_t victim = read_fd_lru_.front();
      read_fd_lru_.pop_front();
      if (const auto vit = segment_fds_.find(victim);
          vit != segment_fds_.end()) {
        evicted = std::move(vit->second.fd);
        segment_fds_.erase(vit);
      }
    }
    try {
      read_fd_lru_.push_back(index);
      auto lru_it = std::prev(read_fd_lru_.end());
      segment_fds_.emplace(index, CachedReadFd{.fd = fd, .lru_it = lru_it});
    } catch (...) {
      if (!read_fd_lru_.empty() && read_fd_lru_.back() == index) {
        read_fd_lru_.pop_back();
      }
    }
  }
  return fd;
}

lsn_t RecoveryManager::LogStart() const {
  const auto status = LogStartStatus();
  return status.HasValue() ? status.Value() : 0;
}

StatusOr<lsn_t> RecoveryManager::LogStartStatus() const {
  RETURN_IF_FAIL(format_status_);
  bool any = false;
  auto scanned = Logger::FindLowestSegment(log_name_, &any);
  if (!scanned.HasValue()) {
    return scanned.GetStatus();
  }
  if (!any) {
    return lsn_t{0};
  }
  // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
  const lsn_t index = static_cast<lsn_t>(scanned.Value());
  // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
  const lsn_t seg_size = static_cast<lsn_t>(segment_size_);
  if (index != 0 && seg_size > std::numeric_limits<lsn_t>::max() / index) {
    return std::numeric_limits<lsn_t>::max();
  }
  return index * seg_size;
}

StatusOr<lsn_t> RecoveryManager::LogEnd() const { return LogEndStatus(); }

StatusOr<lsn_t> RecoveryManager::LogEndStatus() const {
  RETURN_IF_FAIL(format_status_);
  if (fixed_size_segments_ && logger_ != nullptr) {
    return logger_->CommittedLSN();
  }
  bool any = false;
  auto scanned = Logger::FindHighestSegment(log_name_, &any);
  if (!scanned.HasValue()) {
    return scanned.GetStatus();
  }
  if (!any) {
    return lsn_t{0};
  }
  const uint64_t highest = scanned.Value();
  // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
  const lsn_t highest_lsn = static_cast<lsn_t>(highest);
  // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
  const lsn_t seg_size = static_cast<lsn_t>(segment_size_);
  if (highest_lsn != 0 &&
      seg_size > std::numeric_limits<lsn_t>::max() / highest_lsn) {
    return StatusError(StatusCode::kIOError, "WAL end LSN overflows");
  }
  const lsn_t base = highest_lsn * seg_size;
  ASSIGN_OR_RETURN(
      size_t, size,
      Logger::SegmentLogicalSize(log_name_, highest, segment_size_,
                                 TornTailTruncationAllowedForInstance()));
  if (size > std::numeric_limits<lsn_t>::max() - base) {
    return StatusError(StatusCode::kIOError, "WAL end LSN overflows");
  }
  return base + static_cast<lsn_t>(size);
}

RecoveryManager::ReadAtResult RecoveryManager::ReadAtDetailed(
    lsn_t lsn, char* dst, size_t len) const {
  if (format_status_ != Status::kSuccess) {
    return {.bytes = 0, .status = ReadAtStatus::kUnavailable};
  }
  if (len == 0) {
    return {.bytes = 0, .status = ReadAtStatus::kComplete};
  }
  if (logger_ != nullptr && logger_->TryCopyBuffered(lsn, dst, len)) {
    return {.bytes = len, .status = ReadAtStatus::kComplete};
  }
  // A range too large for the ring (or already overwritten) may still be
  // buffered but not on disk. Only wait for an already-published range: a
  // request beyond BufferedLSN must continue to report EOF/truncation.
  if (logger_ != nullptr && len <= std::numeric_limits<lsn_t>::max() - lsn) {
    const lsn_t end = lsn + static_cast<lsn_t>(len);
    // WaitForDurable() never takes the logger's enqueue_latch_, and this
    // recovery read path holds no logger lock, so there is no recursive
    // acquisition here. Skip the wait outright once the flush worker has
    // failed: the barrier can never be satisfied and would stall recovery.
    if (end <= logger_->BufferedLSN() && end > logger_->CommittedLSN() &&
        !logger_->Failed() &&
        logger_->WaitForDurable(end) != Status::kSuccess) {
      return {.bytes = 0, .status = ReadAtStatus::kUnavailable};
    }
  }
  lsn_t logical_end = std::numeric_limits<lsn_t>::max();
  if (fixed_size_segments_) {
    const auto end = LogEndStatus();
    if (!end.HasValue()) {
      return {.bytes = 0, .status = ReadAtStatus::kUnavailable};
    }
    logical_end = end.Value();
  }
  size_t done = 0;
  while (done < len) {
    if (done > std::numeric_limits<lsn_t>::max() - lsn) {
      return {.bytes = done, .status = ReadAtStatus::kUnavailable};
    }
    const lsn_t absolute = lsn + static_cast<lsn_t>(done);
    if (absolute >= logical_end) {
      return {
          .bytes = done,
          .status = done == 0 ? ReadAtStatus::kEof : ReadAtStatus::kTruncated};
    }
    auto fd = SegmentFdFor(absolute);
    auto offset =
        static_cast<size_t>(absolute % static_cast<lsn_t>(segment_size_));
    auto want = std::min<size_t>(
        {len - done, segment_size_ - offset,
         static_cast<size_t>(std::min<lsn_t>(
             logical_end - absolute, std::numeric_limits<size_t>::max()))});
    if (!fd && !fixed_size_segments_ &&
        Logger::SegmentIndex(absolute, segment_size_) > 0) {
      // Unmigrated single-file legacy WAL: bytes past segment_size_ still
      // reside in segment 0 until recovery succeeds and finalizes migration.
      auto base_fd = SegmentFdFor(0);
      int64_t base_size = 0;
      if (base_fd && platform::FileSize(base_fd->fd, &base_size) == 0 &&
          std::cmp_greater(base_size, segment_size_) &&
          std::cmp_greater(base_size, absolute)) {
        fd = std::move(base_fd);
        offset = static_cast<size_t>(absolute);
        want = std::min<size_t>(
            {len - done,
             static_cast<size_t>(static_cast<lsn_t>(base_size) - absolute),
             static_cast<size_t>(std::min<lsn_t>(
                 logical_end - absolute, std::numeric_limits<size_t>::max()))});
      }
    }
    if (!fd) {
      return {.bytes = done, .status = ReadAtStatus::kUnavailable};
    }
    int64_t file_size = 0;
    if (platform::FileSize(fd->fd, &file_size) != 0) {
      return {.bytes = done, .status = ReadAtStatus::kUnavailable};
    }
    ssize_t nread = 0;
    do {
      nread = platform::Pread(fd->fd, dst + done, want,
                              static_cast<int64_t>(offset));
    } while (nread < 0 && errno == EINTR);
    if (nread < 0) {
      return {.bytes = done, .status = ReadAtStatus::kUnavailable};
    }
    const auto bytes_read = static_cast<size_t>(std::max<ssize_t>(nread, 0));
    const bool reached_file_end =
        std::cmp_greater_equal(offset + bytes_read, file_size);
    if (nread == 0) {
      if (!reached_file_end) {
        return {.bytes = done, .status = ReadAtStatus::kShort};
      }
      return {
          .bytes = done,
          .status = done == 0 ? ReadAtStatus::kEof : ReadAtStatus::kTruncated};
    }
    done += bytes_read;
    if (bytes_read < want) {
      if (!reached_file_end) {
        return {.bytes = done, .status = ReadAtStatus::kShort};
      }
      if (done >= len) {
        return {.bytes = done, .status = ReadAtStatus::kTruncated};
      }
      const lsn_t next_lsn = lsn + static_cast<lsn_t>(done);
      const auto next = SegmentFdFor(next_lsn);
      const size_t current_index =
          Logger::SegmentIndex(absolute, segment_size_);
      const size_t next_index = Logger::SegmentIndex(next_lsn, segment_size_);
      if (next && next_index != current_index) {
        return {.bytes = done, .status = ReadAtStatus::kUnavailable};
      }
      return {.bytes = done, .status = ReadAtStatus::kTruncated};
    }
  }
  return {.bytes = done, .status = ReadAtStatus::kComplete};
}

std::optional<lsn_t> RecoveryManager::PreRollPaddingEnd(
    lsn_t lsn, bool* missing_successor) const {
  if (missing_successor != nullptr) {
    *missing_successor = false;
  }
  if (segment_size_ == 0) {
    return std::nullopt;
  }
  const size_t segment = Logger::SegmentIndex(lsn, segment_size_);
  if (fixed_size_segments_) {
    const auto fd = SegmentFdFor(lsn);
    if (!fd) {
      return std::nullopt;
    }
    const bool allow_torn = TornTailTruncationAllowedForInstance();
    const auto logical =
        logger_ != nullptr
            ? logger_->ReadSegmentLogicalSizeFromFd(fd->fd, segment, allow_torn)
            : Logger::SegmentLogicalSizeFromFd(fd->fd, segment, segment_size_,
                                               /*fixed_size=*/true, allow_torn);
    if (!logical.HasValue() || logical.Value() == 0 ||
        lsn % segment_size_ != logical.Value()) {
      return std::nullopt;
    }
    // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
    const lsn_t seg = static_cast<lsn_t>(segment);
    if (seg == std::numeric_limits<lsn_t>::max() ||
        segment_size_ > std::numeric_limits<lsn_t>::max() / (seg + 1)) {
      return std::nullopt;
    }
    const lsn_t next = (seg + 1) * segment_size_;
    if (SegmentFdFor(next)) {
      return next;
    }
    if (missing_successor != nullptr) {
      *missing_successor = true;
    }
    return std::nullopt;
  }
  // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
  const lsn_t seg = static_cast<lsn_t>(segment);
  if (seg == std::numeric_limits<lsn_t>::max() ||
      segment_size_ > std::numeric_limits<lsn_t>::max() / (seg + 1)) {
    return std::nullopt;
  }
  const lsn_t boundary = (seg + 1) * static_cast<lsn_t>(segment_size_);
  if (lsn >= boundary) {
    return std::nullopt;
  }
  std::array<char, 8192> buffer{};
  lsn_t at = lsn;
  while (at < boundary) {
    const size_t want =
        static_cast<size_t>(std::min<lsn_t>(buffer.size(), boundary - at));
    const ReadAtResult read = ReadAtDetailed(at, buffer.data(), want);
    if (read.status != ReadAtStatus::kComplete || read.bytes != want) {
      return std::nullopt;
    }
    for (size_t i = 0; i < read.bytes; ++i) {
      if (buffer[i] != 0) {
        return std::nullopt;
      }
    }
    at += read.bytes;
  }
  if (SegmentFdFor(boundary) == nullptr) {
    // A legacy roll pads the current file before creating its successor.
    // A crash between those writes leaves a zero suffix in the last file,
    // not a hole in the retained WAL. A later file still proves a hole.
    bool any = false;
    const auto highest = Logger::FindHighestSegment(log_name_, &any);
    if (missing_successor != nullptr) {
      *missing_successor =
          !highest.HasValue() || !any || highest.Value() != segment;
    }
    return std::nullopt;
  }
  return boundary;
}

RecoveryManager::LogReadResult RecoveryManager::ReadLogDetailed(
    lsn_t lsn, LogRecord* dst) const {
  constexpr size_t kMinHeader = 8;
  std::array<char, kMinHeader> header{};
  const ReadAtResult header_read =
      ReadAtDetailed(lsn, header.data(), header.size());
  if (header_read.status != ReadAtStatus::kComplete) {
    if (header_read.status == ReadAtStatus::kUnavailable) {
      return {.status = LogReadStatus::kUnavailable};
    }
    if (header_read.status == ReadAtStatus::kEof) {
      return {.status = LogReadStatus::kEof};
    }
    return {.status = header_read.status == ReadAtStatus::kTruncated
                          ? LogReadStatus::kShort
                          : LogReadStatus::kCorrupt};
  }
  uint16_t magic = 0;
  uint16_t version = 0;
  uint32_t total_len = 0;
  std::memcpy(&magic, header.data(), sizeof(uint16_t));
  std::memcpy(&version, header.data() + 2, sizeof(uint16_t));
  std::memcpy(&total_len, header.data() + 4, sizeof(uint32_t));
  if (magic != LogRecord::kLogRecordMagic ||
      version != LogRecord::kCurrentVersion || total_len < 30 ||
      total_len > Logger::kMaxRecordSize) {
    return {.status = LogReadStatus::kCorrupt};
  }

  std::string buffer;
  try {
    buffer.assign(total_len, '\0');
  } catch (const std::bad_alloc&) {
    return {.status = LogReadStatus::kUnavailable};
  }
  const ReadAtResult read = ReadAtDetailed(lsn, buffer.data(), total_len);
  if (read.status == ReadAtStatus::kUnavailable) {
    return {.status = LogReadStatus::kUnavailable};
  }
  if (read.bytes < total_len) {
    if (read.status == ReadAtStatus::kEof) {
      return {.status = LogReadStatus::kEof};
    }
    return {.status = read.status == ReadAtStatus::kTruncated
                          ? LogReadStatus::kShort
                          : LogReadStatus::kCorrupt};
  }
  // Deserialize returns 0 for a corrupt body; a short or overlong decode must
  // not leave a partially populated LogRecord for the replay passes.
  size_t consumed = 0;
  try {
    consumed = dst->Deserialize(buffer.data(), buffer.size());
  } catch (const std::bad_alloc&) {
    return {.status = LogReadStatus::kUnavailable};
  }
  if (consumed == 0 || consumed != total_len) {
    return {.status = LogReadStatus::kCorrupt};
  }
  return {.status = LogReadStatus::kComplete};
}

bool RecoveryManager::ReadLog(lsn_t lsn, LogRecord* dst) const {
  return ReadLogDetailed(lsn, dst).status == LogReadStatus::kComplete;
}

RecoveryManager::WalScanStep RecoveryManager::ReadWalRecordForward(
    lsn_t lsn, LogRecord* dst, lsn_t* next_lsn_out) const {
  const LogReadResult res = ReadLogDetailed(lsn, dst);
  if (res.status == LogReadStatus::kComplete) {
    if (next_lsn_out != nullptr) {
      *next_lsn_out = lsn + dst->Size();
    }
    return WalScanStep::kRecord;
  }
  bool missing_successor = false;
  if (const auto next = PreRollPaddingEnd(lsn, &missing_successor);
      next.has_value()) {
    if (next_lsn_out != nullptr) {
      *next_lsn_out = *next;
    }
    return WalScanStep::kPaddingSkip;
  }
  // T4225: kCorrupt/kShort mean the bytes are destroyed (bad magic, CRC,
  // framing); kUnavailable/kEof mean "cannot read yet". The old code
  // flattened both into kUnavailable, so the reread walker's error log
  // could not name a corrupt segment (asymmetry with ReadLogDetailed).
  if (res.status == LogReadStatus::kCorrupt ||
      res.status == LogReadStatus::kShort) {
    return WalScanStep::kCorrupt;
  }
  return WalScanStep::kUnavailable;
}

uint8_t RecoveryManager::DebugReadStatusFor(lsn_t lsn) const {
  LogRecord scratch;
  return static_cast<uint8_t>(ReadLogDetailed(lsn, &scratch).status);
}

StatusOr<lsn_t> RecoveryManager::ValidLogEnd(lsn_t from) const {
  return ValidLogEndStatus(from);
}

class RecoveryManager::BufferedWalReader {
 public:
  static constexpr size_t kMinReadAheadBytes = 4096;
  static constexpr size_t kBackwardTailBytes = size_t{16} << 10;  // 16 KiB
  static constexpr size_t kBackwardReadAheadBytes = size_t{256}
                                                    << 10;       // 256 KiB
  static constexpr size_t kMaxReadAheadBytes = size_t{2} << 20;  // 2 MiB
  static constexpr size_t kMaxParallelReadAheadTotalBytes =
      size_t{32} << 20;  // 32 MiB cap across parallel Pass-1 workers

  struct ForwardScanConfig {
    const Logger* ring_logger{nullptr};
    lsn_t disk_limit{0};
    size_t buf_bytes{kMinReadAheadBytes};
  };

  static ForwardScanConfig MakeForwardScanConfig(
      const RecoveryManager& rm, lsn_t first_lsn, lsn_t end_lsn,
      const Logger* fallback_logger) {
    const Logger* ring_logger =
        fallback_logger != nullptr ? fallback_logger : rm.logger_;
    const lsn_t disk_limit =
        ring_logger != nullptr ? std::min(end_lsn, ring_logger->CommittedLSN())
                               : end_lsn;
    const size_t buf_bytes = disk_limit > first_lsn
                                 ? static_cast<size_t>(std::clamp<lsn_t>(
                                       disk_limit - first_lsn,
                                       kMinReadAheadBytes, kMaxReadAheadBytes))
                                 : kMinReadAheadBytes;
    return {.ring_logger = ring_logger,
            .disk_limit = disk_limit,
            .buf_bytes = buf_bytes};
  }

  static WalScanStep FailScan(WalScanStep step, lsn_t at,
                              lsn_t* failed_lsn_out) noexcept {
    if (failed_lsn_out != nullptr) {
      *failed_lsn_out = at;
    }
    return step;
  }

  static WalScanStep StepForReadFailure(LogReadStatus status) noexcept {
    return (status == LogReadStatus::kCorrupt ||
            status == LogReadStatus::kShort)
               ? WalScanStep::kCorrupt
               : WalScanStep::kUnavailable;
  }

  BufferedWalReader(const RecoveryManager& rm, lsn_t logical_end,
                    size_t target_buffer_bytes,
                    std::optional<lsn_t> disk_limit_override = std::nullopt,
                    const Logger* ring_logger = nullptr)
      : rm_(rm),
        ring_logger_(ring_logger != nullptr ? ring_logger : rm.logger_),
        logical_end_(logical_end),
        disk_limit_(disk_limit_override.has_value()
                        ? std::min(logical_end, *disk_limit_override)
                        : ComputeDiskLimit(rm, logical_end)) {
    const size_t cap = std::clamp<size_t>(
        target_buffer_bytes, kMinReadAheadBytes, kMaxReadAheadBytes);
    try {
      buf_.resize(cap);
    } catch (const std::bad_alloc&) {
      // Recovery is must-succeed: fall back to a small 4 KiB buffer on OOM.
      buf_.resize(kMinReadAheadBytes);
    }
  }

  [[nodiscard]] LogReadResult ReadRecord(lsn_t lsn, LogRecord* dst) {
    return ReadRecordWithFill(lsn, dst, /*backward=*/false);
  }

  [[nodiscard]] LogReadResult ReadRecordBackward(lsn_t lsn, LogRecord* dst) {
    return ReadRecordWithFill(lsn, dst, /*backward=*/true);
  }

 private:
  [[nodiscard]] LogReadResult ReadRecordWithFill(lsn_t lsn, LogRecord* dst,
                                                 bool backward) {
    constexpr size_t kMinHeader = 8;
    if (rm_.format_status_ != Status::kSuccess) {
      return {.status = LogReadStatus::kUnavailable};
    }

    // Fast zero-copy path for immutable on-disk WAL bytes: avoids per-record
    // fstat, read_fd_mutex_, Pread, and heap allocation.
    if (lsn < disk_limit_) {
      if (!HasBufferedBytes(lsn, kMinHeader)) {
        const bool already_at_seg_end =
            has_seg_ &&
            Logger::SegmentIndex(lsn, rm_.segment_size_) == cached_seg_idx_ &&
            lsn >= buf_start_lsn_ &&
            buf_start_lsn_ + buf_len_ >= cur_seg_readable_end_;
        if (!already_at_seg_end) {
          const ReadAtStatus fill_st =
              backward ? FillWindowBackward(lsn) : FillWindow(lsn);
          if (fill_st == ReadAtStatus::kUnavailable) {
            return {.status = LogReadStatus::kUnavailable};
          }
          if (fill_st == ReadAtStatus::kEof) {
            return {.status = LogReadStatus::kEof};
          }
          if (fill_st == ReadAtStatus::kShort &&
              !HasBufferedBytes(lsn, kMinHeader)) {
            return {.status = LogReadStatus::kCorrupt};
          }
        }
      }
      if (HasBufferedBytes(lsn, kMinHeader)) {
        const size_t off = static_cast<size_t>(lsn - buf_start_lsn_);
        const char* hdr = buf_.data() + off;
        uint16_t magic = 0;
        uint16_t version = 0;
        uint32_t total_len = 0;
        std::memcpy(&magic, hdr, sizeof(uint16_t));
        std::memcpy(&version, hdr + 2, sizeof(uint16_t));
        std::memcpy(&total_len, hdr + 4, sizeof(uint32_t));
        if (magic != LogRecord::kLogRecordMagic ||
            version != LogRecord::kCurrentVersion || total_len < 30 ||
            total_len > Logger::kMaxRecordSize) {
          return {.status = LogReadStatus::kCorrupt};
        }
        if (total_len <= buf_len_ - off) {
          return DeserializeRecord(hdr, total_len, dst);
        }
        if (!backward && total_len <= buf_.size() &&
            lsn <= cur_seg_readable_end_ &&
            total_len <= cur_seg_readable_end_ - lsn) {
          const ReadAtStatus fill_st = FillWindow(lsn);
          if (fill_st == ReadAtStatus::kUnavailable) {
            return {.status = LogReadStatus::kUnavailable};
          }
          if (fill_st == ReadAtStatus::kShort && buf_len_ < total_len) {
            return {.status = LogReadStatus::kCorrupt};
          }
          if (buf_start_lsn_ == lsn && buf_len_ >= total_len) {
            return DeserializeRecord(buf_.data(), total_len, dst);
          }
        }
      }
    }

    // Fallback path: handles segment-straddling records, records larger than
    // the read-ahead buffer, EOF/short tails, and live logger ring bytes.
    std::array<char, kMinHeader> header{};
    const ReadAtResult header_read =
        ReadSpan(lsn, header.data(), header.size());
    if (header_read.status != ReadAtStatus::kComplete) {
      if (header_read.status == ReadAtStatus::kUnavailable) {
        return {.status = LogReadStatus::kUnavailable};
      }
      if (header_read.status == ReadAtStatus::kEof) {
        return {.status = LogReadStatus::kEof};
      }
      return {.status = header_read.status == ReadAtStatus::kTruncated
                            ? LogReadStatus::kShort
                            : LogReadStatus::kCorrupt};
    }
    uint16_t magic = 0;
    uint16_t version = 0;
    uint32_t total_len = 0;
    std::memcpy(&magic, header.data(), sizeof(uint16_t));
    std::memcpy(&version, header.data() + 2, sizeof(uint16_t));
    std::memcpy(&total_len, header.data() + 4, sizeof(uint32_t));
    if (magic != LogRecord::kLogRecordMagic ||
        version != LogRecord::kCurrentVersion || total_len < 30 ||
        total_len > Logger::kMaxRecordSize) {
      return {.status = LogReadStatus::kCorrupt};
    }

    try {
      overflow_buf_.resize(total_len);
    } catch (const std::bad_alloc&) {
      return {.status = LogReadStatus::kUnavailable};
    }
    const ReadAtResult read = ReadSpan(lsn, overflow_buf_.data(), total_len);
    if (read.status == ReadAtStatus::kUnavailable) {
      return {.status = LogReadStatus::kUnavailable};
    }
    if (read.bytes < total_len) {
      if (read.status == ReadAtStatus::kEof) {
        return {.status = LogReadStatus::kEof};
      }
      return {.status = read.status == ReadAtStatus::kTruncated
                            ? LogReadStatus::kShort
                            : LogReadStatus::kCorrupt};
    }
    return DeserializeRecord(overflow_buf_.data(), total_len, dst);
  }

 public:
  [[nodiscard]] std::optional<lsn_t> PreRollPaddingEnd(
      lsn_t lsn, bool* missing_successor = nullptr) {
    if (missing_successor != nullptr) {
      *missing_successor = false;
    }
    if (rm_.segment_size_ == 0) {
      return std::nullopt;
    }
    if (lsn >= disk_limit_) {
      return rm_.PreRollPaddingEnd(lsn, missing_successor);
    }
    const size_t segment = Logger::SegmentIndex(lsn, rm_.segment_size_);
    const auto seg = static_cast<lsn_t>(segment);
    if (seg == std::numeric_limits<lsn_t>::max() ||
        rm_.segment_size_ > std::numeric_limits<lsn_t>::max() / (seg + 1)) {
      return std::nullopt;
    }
    const lsn_t boundary = (seg + 1) * static_cast<lsn_t>(rm_.segment_size_);

    if (rm_.fixed_size_segments_) {
      if (!BindSegment(segment, lsn)) {
        return std::nullopt;
      }
      if (!has_fixed_logical_size_) {
        const bool allow_torn = rm_.TornTailTruncationAllowedForInstance();
        const auto logical =
            rm_.logger_ != nullptr
                ? rm_.logger_->ReadSegmentLogicalSizeFromFd(cached_fd_->fd,
                                                            segment, allow_torn)
                : Logger::SegmentLogicalSizeFromFd(
                      cached_fd_->fd, segment, rm_.segment_size_,
                      /*fixed_size=*/true, allow_torn);
        if (!logical.HasValue()) {
          return std::nullopt;
        }
        cached_fixed_logical_size_ = logical.Value();
        has_fixed_logical_size_ = true;
      }
      if (cached_fixed_logical_size_ == 0 ||
          lsn % rm_.segment_size_ != cached_fixed_logical_size_) {
        return std::nullopt;
      }
      if (rm_.SegmentFdFor(boundary)) {
        return boundary;
      }
      if (missing_successor != nullptr) {
        *missing_successor = true;
      }
      return std::nullopt;
    }

    if (lsn >= boundary) {
      return std::nullopt;
    }
    lsn_t at = lsn;
    while (at < boundary) {
      if (at >= disk_limit_) {
        return rm_.PreRollPaddingEnd(lsn, missing_successor);
      }
      if (at < buf_start_lsn_ || at >= buf_start_lsn_ + buf_len_) {
        if (FillWindow(at) != ReadAtStatus::kComplete || buf_len_ == 0) {
          return std::nullopt;
        }
      }
      const size_t off = static_cast<size_t>(at - buf_start_lsn_);
      const size_t avail =
          static_cast<size_t>(std::min<lsn_t>(buf_len_ - off, boundary - at));
      const char* p = buf_.data() + off;
      for (size_t i = 0; i < avail; ++i) {
        if (p[i] != 0) {
          return std::nullopt;
        }
      }
      at += avail;
    }
    if (rm_.SegmentFdFor(boundary) == nullptr) {
      bool any = false;
      const auto highest = Logger::FindHighestSegment(rm_.log_name_, &any);
      if (missing_successor != nullptr) {
        *missing_successor =
            !highest.HasValue() || !any || highest.Value() != segment;
      }
      return std::nullopt;
    }
    return boundary;
  }

 private:
  static lsn_t ComputeDiskLimit(const RecoveryManager& rm, lsn_t logical_end) {
    if (rm.logger_ != nullptr) {
      return std::min(logical_end, rm.logger_->RingFloorLSN());
    }
    return logical_end;
  }

  static LogReadResult DeserializeRecord(const char* data, uint32_t total_len,
                                         LogRecord* dst) {
    size_t consumed = 0;
    try {
      consumed = dst->Deserialize(data, total_len);
    } catch (const std::bad_alloc&) {
      return {.status = LogReadStatus::kUnavailable};
    }
    if (consumed == 0 || consumed != total_len) {
      return {.status = LogReadStatus::kCorrupt};
    }
    return {.status = LogReadStatus::kComplete};
  }

  [[nodiscard]] bool HasBufferedBytes(lsn_t lsn, size_t need) const noexcept {
    return lsn >= buf_start_lsn_ && lsn <= buf_start_lsn_ + buf_len_ &&
           (buf_start_lsn_ + buf_len_ - lsn) >= need;
  }

  bool BindSegment(size_t seg_idx, lsn_t lsn) {
    if (has_seg_ && cached_seg_idx_ == seg_idx) {
      return true;
    }
    has_seg_ = false;
    cached_fd_.reset();
    cached_file_size_ = 0;
    cached_unmigrated_base_ = false;
    cur_seg_readable_end_ = 0;
    has_fixed_logical_size_ = false;
    cached_fixed_logical_size_ = 0;

    auto fd = rm_.SegmentFdFor(lsn);
    bool unmigrated_base = false;
    int64_t file_size = 0;
    if (!fd && !rm_.fixed_size_segments_ && seg_idx > 0) {
      auto base_fd = rm_.SegmentFdFor(0);
      int64_t base_size = 0;
      if (base_fd && platform::FileSize(base_fd->fd, &base_size) == 0 &&
          std::cmp_greater(base_size, rm_.segment_size_) &&
          std::cmp_greater(base_size, lsn)) {
        fd = std::move(base_fd);
        file_size = base_size;
        unmigrated_base = true;
      }
    }
    if (!fd) {
      return false;
    }
    if (!unmigrated_base && platform::FileSize(fd->fd, &file_size) != 0) {
      return false;
    }
    if (file_size < 0) {
      return false;
    }

    has_seg_ = true;
    cached_seg_idx_ = seg_idx;
    cached_fd_ = std::move(fd);
    cached_file_size_ = file_size;
    cached_unmigrated_base_ = unmigrated_base;

    if (unmigrated_base) {
      cur_seg_readable_end_ =
          std::min(disk_limit_, static_cast<lsn_t>(file_size));
    } else {
      const auto seg = static_cast<lsn_t>(seg_idx);
      const lsn_t seg_base = seg * static_cast<lsn_t>(rm_.segment_size_);
      const lsn_t next_boundary =
          (seg < std::numeric_limits<lsn_t>::max() &&
           rm_.segment_size_ <= std::numeric_limits<lsn_t>::max() / (seg + 1))
              ? (seg + 1) * static_cast<lsn_t>(rm_.segment_size_)
              : std::numeric_limits<lsn_t>::max();
      const lsn_t file_end =
          static_cast<lsn_t>(file_size) <=
                  std::numeric_limits<lsn_t>::max() - seg_base
              ? seg_base + static_cast<lsn_t>(file_size)
              : std::numeric_limits<lsn_t>::max();
      cur_seg_readable_end_ = std::min({disk_limit_, next_boundary, file_end});
    }
    return true;
  }

  ReadAtStatus FillWindow(lsn_t lsn) {
    if (lsn >= disk_limit_) {
      buf_start_lsn_ = lsn;
      buf_len_ = 0;
      return ReadAtStatus::kEof;
    }
    const size_t seg_idx = Logger::SegmentIndex(lsn, rm_.segment_size_);
    if (!BindSegment(seg_idx, lsn)) {
      buf_len_ = 0;
      return ReadAtStatus::kUnavailable;
    }
    if (lsn >= cur_seg_readable_end_) {
      buf_start_lsn_ = lsn;
      buf_len_ = 0;
      return ReadAtStatus::kEof;
    }
    const size_t file_off =
        cached_unmigrated_base_
            ? static_cast<size_t>(lsn)
            : static_cast<size_t>(lsn % static_cast<lsn_t>(rm_.segment_size_));
    const size_t to_read = static_cast<size_t>(
        std::min<lsn_t>(buf_.size(), cur_seg_readable_end_ - lsn));
    size_t done = 0;
    while (done < to_read) {
      ssize_t nread = 0;
      do {
        nread =
            platform::Pread(cached_fd_->fd, buf_.data() + done, to_read - done,
                            static_cast<int64_t>(file_off + done));
      } while (nread < 0 && errno == EINTR);
      if (nread < 0) {
        buf_len_ = 0;
        return ReadAtStatus::kUnavailable;
      }
      if (nread == 0) {
        int64_t cur_size = 0;
        if (platform::FileSize(cached_fd_->fd, &cur_size) != 0) {
          buf_len_ = 0;
          return ReadAtStatus::kUnavailable;
        }
        cached_file_size_ = cur_size;
        const bool reached_end =
            std::cmp_greater_equal(file_off + done, cur_size);
        buf_start_lsn_ = lsn;
        buf_len_ = done;
        if (done == 0) {
          return reached_end ? ReadAtStatus::kEof : ReadAtStatus::kShort;
        }
        return reached_end ? ReadAtStatus::kComplete : ReadAtStatus::kShort;
      }
      done += static_cast<size_t>(nread);
    }
    buf_start_lsn_ = lsn;
    buf_len_ = done;
    return ReadAtStatus::kComplete;
  }

  ReadAtStatus FillWindowBackward(lsn_t lsn) {
    if (rm_.segment_size_ == 0) {
      buf_len_ = 0;
      return ReadAtStatus::kUnavailable;
    }
    if (lsn >= disk_limit_) {
      buf_start_lsn_ = lsn;
      buf_len_ = 0;
      return ReadAtStatus::kEof;
    }
    const size_t seg_idx = Logger::SegmentIndex(lsn, rm_.segment_size_);
    if (!BindSegment(seg_idx, lsn)) {
      buf_len_ = 0;
      return ReadAtStatus::kUnavailable;
    }
    if (lsn >= cur_seg_readable_end_) {
      buf_start_lsn_ = lsn;
      buf_len_ = 0;
      return ReadAtStatus::kEof;
    }
    const lsn_t seg_base = cached_unmigrated_base_
                               ? 0
                               : static_cast<lsn_t>(seg_idx) *
                                     static_cast<lsn_t>(rm_.segment_size_);
    const lsn_t tail_avail = cur_seg_readable_end_ - lsn;
    const lsn_t tail = std::min<lsn_t>(
        tail_avail, std::min<size_t>(kBackwardTailBytes, buf_.size()));
    const size_t head_budget = buf_.size() - static_cast<size_t>(tail);
    const lsn_t win_start =
        (lsn - seg_base > head_budget) ? (lsn - head_budget) : seg_base;
    return FillWindow(win_start);
  }

  ReadAtResult ReadSpan(lsn_t lsn, char* dst, size_t len) {
    if (len == 0) {
      return {.bytes = 0, .status = ReadAtStatus::kComplete};
    }
    size_t done = 0;
    while (done < len) {
      if (done > std::numeric_limits<lsn_t>::max() - lsn) {
        return {.bytes = done, .status = ReadAtStatus::kUnavailable};
      }
      const lsn_t absolute = lsn + static_cast<lsn_t>(done);
      if (absolute >= logical_end_) {
        return {.bytes = done,
                .status =
                    done == 0 ? ReadAtStatus::kEof : ReadAtStatus::kTruncated};
      }
      if (absolute >= disk_limit_) {
        const size_t tail_want = static_cast<size_t>(
            std::min<lsn_t>(len - done, logical_end_ - absolute));
        if (ring_logger_ != nullptr &&
            ring_logger_->TryCopyBuffered(absolute, dst + done, tail_want)) {
          done += tail_want;
          return {.bytes = done,
                  .status = done == len ? ReadAtStatus::kComplete
                                        : ReadAtStatus::kTruncated};
        }
        const ReadAtResult tail =
            rm_.ReadAtDetailed(absolute, dst + done, tail_want);
        done += tail.bytes;
        if (tail.status == ReadAtStatus::kComplete) {
          return {.bytes = done,
                  .status = done == len ? ReadAtStatus::kComplete
                                        : ReadAtStatus::kTruncated};
        }
        if (tail.status == ReadAtStatus::kEof && done > 0) {
          return {.bytes = done, .status = ReadAtStatus::kTruncated};
        }
        return {.bytes = done, .status = tail.status};
      }
      if (absolute >= buf_start_lsn_ && absolute < buf_start_lsn_ + buf_len_) {
        const size_t off = static_cast<size_t>(absolute - buf_start_lsn_);
        const size_t take = std::min(len - done, buf_len_ - off);
        std::memcpy(dst + done, buf_.data() + off, take);
        done += take;
        continue;
      }
      const ReadAtStatus fill_st = FillWindow(absolute);
      if (fill_st == ReadAtStatus::kUnavailable) {
        return {.bytes = done, .status = ReadAtStatus::kUnavailable};
      }
      if (fill_st == ReadAtStatus::kShort) {
        if (buf_len_ > 0) {
          const size_t take = std::min(len - done, buf_len_);
          std::memcpy(dst + done, buf_.data(), take);
          done += take;
        }
        return {.bytes = done, .status = ReadAtStatus::kShort};
      }
      if (fill_st == ReadAtStatus::kEof) {
        return {.bytes = done,
                .status =
                    done == 0 ? ReadAtStatus::kEof : ReadAtStatus::kTruncated};
      }
      const size_t take = std::min(len - done, buf_len_);
      std::memcpy(dst + done, buf_.data(), take);
      done += take;
    }
    return {.bytes = done, .status = ReadAtStatus::kComplete};
  }

  const RecoveryManager& rm_;
  const Logger* ring_logger_{nullptr};
  lsn_t logical_end_{0};
  lsn_t disk_limit_{0};
  std::vector<char> buf_;
  std::string overflow_buf_;
  lsn_t buf_start_lsn_{0};
  size_t buf_len_{0};

  bool has_seg_{false};
  size_t cached_seg_idx_{0};
  std::shared_ptr<ReadFd> cached_fd_;
  int64_t cached_file_size_{0};
  bool cached_unmigrated_base_{false};
  lsn_t cur_seg_readable_end_{0};
  bool has_fixed_logical_size_{false};
  size_t cached_fixed_logical_size_{0};
};

RecoveryManager::WalScanStep RecoveryManager::WalkWalRecordsForward(
    lsn_t first_lsn, lsn_t end_lsn,
    const std::function<void(lsn_t, LogRecord&, size_t)>& on_record,
    lsn_t* failed_lsn_out, const Logger* fallback_logger) const {
  if (first_lsn >= end_lsn) {
    return WalScanStep::kRecord;
  }
  try {
    const auto cfg = BufferedWalReader::MakeForwardScanConfig(
        *this, first_lsn, end_lsn, fallback_logger);
    BufferedWalReader reader(*this, end_lsn, cfg.buf_bytes, cfg.disk_limit,
                             cfg.ring_logger);
    LogRecord record;
    lsn_t cur = first_lsn;
    while (cur < end_lsn) {
      lsn_t next_cur = 0;
      const LogReadResult res = reader.ReadRecord(cur, &record);
      if (res.status == LogReadStatus::kComplete) {
        const size_t rec_size = record.Size();
        if (rec_size == 0 ||
            rec_size > std::numeric_limits<lsn_t>::max() - cur) {
          return BufferedWalReader::FailScan(WalScanStep::kCorrupt, cur,
                                             failed_lsn_out);
        }
        on_record(cur, record, rec_size);
        next_cur = cur + static_cast<lsn_t>(rec_size);
      } else {
        bool missing_successor = false;
        if (const auto next = reader.PreRollPaddingEnd(cur, &missing_successor);
            next.has_value()) {
          next_cur = *next;
        } else {
          return BufferedWalReader::FailScan(
              BufferedWalReader::StepForReadFailure(res.status), cur,
              failed_lsn_out);
        }
      }
      if (next_cur <= cur) {
        return BufferedWalReader::FailScan(WalScanStep::kCorrupt, cur,
                                           failed_lsn_out);
      }
      cur = next_cur;
    }
    return WalScanStep::kRecord;
  } catch (const std::bad_alloc&) {
    return BufferedWalReader::FailScan(WalScanStep::kUnavailable, first_lsn,
                                       failed_lsn_out);
  } catch (const std::exception&) {
    return BufferedWalReader::FailScan(WalScanStep::kUnavailable, first_lsn,
                                       failed_lsn_out);
  }
}

RecoveryManager::WalScanStep RecoveryManager::ReadWalRecordsAtLsns(
    std::span<const lsn_t> lsns, lsn_t end_lsn,
    const std::function<bool(lsn_t, LogRecord&, size_t)>& on_record,
    lsn_t* failed_lsn_out, const Logger* fallback_logger) const {
  if (lsns.empty()) {
    return WalScanStep::kRecord;
  }
  lsn_t cur = lsns.front();
  if (cur >= end_lsn) {
    return BufferedWalReader::FailScan(WalScanStep::kCorrupt, cur,
                                       failed_lsn_out);
  }
  try {
    const auto cfg = BufferedWalReader::MakeForwardScanConfig(
        *this, cur, end_lsn, fallback_logger);
    BufferedWalReader reader(*this, end_lsn, cfg.buf_bytes, cfg.disk_limit,
                             cfg.ring_logger);
    LogRecord record;
    lsn_t min_next_lsn = 0;
    for (const lsn_t target : lsns) {
      cur = target;
      if (cur >= end_lsn || cur < min_next_lsn) {
        return BufferedWalReader::FailScan(WalScanStep::kCorrupt, cur,
                                           failed_lsn_out);
      }
      const LogReadResult res = reader.ReadRecord(cur, &record);
      if (res.status != LogReadStatus::kComplete) {
        return BufferedWalReader::FailScan(
            BufferedWalReader::StepForReadFailure(res.status), cur,
            failed_lsn_out);
      }
      const size_t rec_size = record.Size();
      if (rec_size == 0 || rec_size > end_lsn - cur) {
        return BufferedWalReader::FailScan(WalScanStep::kCorrupt, cur,
                                           failed_lsn_out);
      }
      if (!on_record(cur, record, rec_size)) {
        return WalScanStep::kRecord;
      }
      min_next_lsn = cur + static_cast<lsn_t>(rec_size);
    }
    return WalScanStep::kRecord;
  } catch (const std::bad_alloc&) {
    return BufferedWalReader::FailScan(WalScanStep::kUnavailable, cur,
                                       failed_lsn_out);
  } catch (const std::exception&) {
    return BufferedWalReader::FailScan(WalScanStep::kUnavailable, cur,
                                       failed_lsn_out);
  }
}

void RecoveryManager::WalkWalRecordsBackward(
    lsn_t start_lsn,
    const std::function<std::optional<lsn_t>(lsn_t, LogRecord&, size_t)>&
        on_record,
    const Logger* fallback_logger) const {
  try {
    const Logger* ring_logger =
        fallback_logger != nullptr ? fallback_logger : logger_;
    const lsn_t disk_limit = ring_logger != nullptr
                                 ? ring_logger->CommittedLSN()
                                 : std::numeric_limits<lsn_t>::max();
    const size_t buf_bytes = static_cast<size_t>(
        std::min<lsn_t>(start_lsn, BufferedWalReader::kBackwardReadAheadBytes -
                                       BufferedWalReader::kBackwardTailBytes) +
        BufferedWalReader::kBackwardTailBytes);
    BufferedWalReader reader(*this, std::numeric_limits<lsn_t>::max(),
                             buf_bytes, disk_limit, ring_logger);
    LogRecord record;
    lsn_t cur = start_lsn;
    while (true) {
      const LogReadResult res = reader.ReadRecordBackward(cur, &record);
      if (res.status != LogReadStatus::kComplete) {
        return;
      }
      const size_t rec_size = record.Size();
      if (rec_size == 0) {
        return;
      }
      const std::optional<lsn_t> next = on_record(cur, record, rec_size);
      if (!next.has_value()) {
        return;
      }
      cur = *next;
    }
  } catch (const std::bad_alloc&) {
    return;
  } catch (const std::exception&) {
    return;
  }
}

StatusOr<lsn_t> RecoveryManager::ValidLogEndStatus(lsn_t from) const {
  ASSIGN_OR_RETURN(lsn_t, filesize, LogEndStatus());
  ASSIGN_OR_RETURN(lsn_t, log_start, LogStartStatus());
  lsn_t offset = std::max(from, log_start);
  if (offset >= filesize) {
    return offset;
  }
  const size_t buf_bytes = static_cast<size_t>(std::min<lsn_t>(
      filesize - offset, BufferedWalReader::kMaxReadAheadBytes));
  BufferedWalReader reader(*this, filesize, buf_bytes);
  LogRecord log;
  while (offset < filesize) {
    const LogReadResult read = reader.ReadRecord(offset, &log);
    if (read.status == LogReadStatus::kUnavailable) {
      return StatusError(StatusCode::kIOError,
                         "WAL read failed at LSN " + std::to_string(offset));
    }
    if (read.status != LogReadStatus::kComplete) {
      bool missing_successor = false;
      if (const auto next =
              reader.PreRollPaddingEnd(offset, &missing_successor);
          next.has_value()) {
        offset = *next;
        continue;
      }
      if (missing_successor) {
        return StatusError(
            StatusCode::kIOError,
            "missing WAL segment after pre-roll padding at LSN " +
                std::to_string(offset));
      }
      return offset;
    }
    offset += log.Size();
  }
  return offset;
}

RecoveryManager::TailDamage RecoveryManager::ClassifyTailDamage(
    lsn_t valid_end, lsn_t on_disk) const {
  if (valid_end >= on_disk) {
    return TailDamage::kNone;
  }
  if (fixed_size_segments_) {
    // The validated segment footer defines the logical end. A damaged
    // record inside that advertised prefix may contain committed data, even
    // when a corrupt length makes it look like a short physical write.
    return TailDamage::kSuspect;
  }
  bool any = false;
  auto scanned = Logger::FindHighestSegment(log_name_, &any);
  if (!scanned.HasValue() || !any) {
    return TailDamage::kSuspect;
  }
  const uint64_t tail_segment =
      (scanned.Value() == 0 && on_disk > static_cast<lsn_t>(segment_size_))
          ? Logger::SegmentIndex(on_disk - 1, segment_size_)
          : scanned.Value();
  if (Logger::SegmentIndex(valid_end, segment_size_) != tail_segment) {
    return TailDamage::kSuspect;
  }

  constexpr size_t kZeroProbe = 512;
  std::array<char, kZeroProbe> probe{};
  bool all_zero = true;
  for (lsn_t at = valid_end; at < on_disk; at += kZeroProbe) {
    const size_t want =
        static_cast<size_t>(std::min<lsn_t>(kZeroProbe, on_disk - at));
    const ReadAtResult read = ReadAtDetailed(at, probe.data(), want);
    if (read.status == ReadAtStatus::kUnavailable ||
        read.status == ReadAtStatus::kEof ||
        read.status == ReadAtStatus::kShort) {
      return TailDamage::kSuspect;
    }
    if (std::any_of(probe.begin(),
                    probe.begin() + static_cast<ptrdiff_t>(read.bytes),
                    [](char byte) { return byte != 0; })) {
      all_zero = false;
      break;
    }
    if (read.status == ReadAtStatus::kTruncated || read.bytes != want) {
      break;
    }
  }
  if (all_zero) {
    // NOLINTNEXTLINE(modernize-use-auto) explicit type aids readability
    const lsn_t seg =
        static_cast<lsn_t>(Logger::SegmentIndex(valid_end, segment_size_));
    if (seg == std::numeric_limits<lsn_t>::max() ||
        segment_size_ > std::numeric_limits<lsn_t>::max() / (seg + 1)) {
      return TailDamage::kSuspect;
    }
    const lsn_t segment_end = (seg + 1) * static_cast<lsn_t>(segment_size_);
    return on_disk > segment_end ? TailDamage::kSuspect : TailDamage::kZeroTail;
  }

  LogRecord probe_record;
  const LogReadResult record_read = ReadLogDetailed(valid_end, &probe_record);
  if (record_read.status != LogReadStatus::kShort) {
    return TailDamage::kSuspect;
  }
  // T10517: kShort is ambiguous. It is the signature of a genuinely torn
  // (partially written) final record, but also of a record whose total_len
  // field was corrupted to a value larger than the bytes left in the file.
  // In the latter case committed records can follow valid_end, so silently
  // truncating there would discard them. Accept the torn-tail explanation
  // only when no complete, valid record begins in (valid_end, on_disk).
  // A torn record can never be larger than kMaxRecordSize; a bigger unparsed
  // suffix means the logical end (on_disk) disagrees with the real file, so
  // refuse to size an allocation from that metadata. This keeps a corrupt
  // footer from turning into bad_alloc / OOM across RecoverFrom's Status
  // boundary. Returning kSuspect is conservative (callers fail closed unless
  // --force is set).
  if (std::cmp_greater(on_disk - valid_end, Logger::kMaxRecordSize)) {
    return TailDamage::kSuspect;
  }
  const auto tail_bytes = static_cast<size_t>(on_disk - valid_end);
  std::string tail;
  try {
    tail.assign(tail_bytes, '\0');
  } catch (...) {
    return TailDamage::kSuspect;
  }
  const ReadAtResult tail_read =
      ReadAtDetailed(valid_end, tail.data(), tail_bytes);
  if (tail_read.status != ReadAtStatus::kComplete ||
      tail_read.bytes != tail_bytes) {
    return TailDamage::kSuspect;
  }
  const uint16_t magic = LogRecord::kLogRecordMagic;
  for (size_t off = 1; off + sizeof(uint32_t) <= tail_bytes; ++off) {
    if (std::memcmp(tail.data() + off, &magic, sizeof(magic)) != 0) {
      continue;
    }
    uint16_t version = 0;
    std::memcpy(&version, tail.data() + off + sizeof(magic), sizeof(version));
    if (version != LogRecord::kCurrentVersion) {
      continue;
    }
    LogRecord later;
    if (later.Deserialize(tail.data() + off, tail_bytes - off) > 0) {
      return TailDamage::kSuspect;
    }
  }
  return TailDamage::kTornRecord;
}

RecoveryManager::DiscardedTailSummary RecoveryManager::ScanDiscardedTail(
    lsn_t valid_end, lsn_t on_disk) const {
  DiscardedTailSummary summary;
  if (valid_end >= on_disk) {
    return summary;
  }

  CompactTxnBitmap seen_commits;
  constexpr size_t kScanChunk = 4096;
  std::array<char, kScanChunk> chunk{};
  const uint16_t magic = LogRecord::kLogRecordMagic;
  lsn_t cursor = valid_end;
  while (cursor < on_disk) {
    if (const auto next = PreRollPaddingEnd(cursor);
        next.has_value() && *next > cursor && *next <= on_disk) {
      cursor = *next;
      continue;
    }

    const size_t want =
        static_cast<size_t>(std::min<lsn_t>(kScanChunk, on_disk - cursor));
    const ReadAtResult read = ReadAtDetailed(cursor, chunk.data(), want);
    bool found_record = false;
    for (size_t off = 0; off + sizeof(uint32_t) <= read.bytes; ++off) {
      if (std::memcmp(chunk.data() + off, &magic, sizeof(magic)) != 0) {
        continue;
      }
      uint16_t version = 0;
      std::memcpy(&version, chunk.data() + off + sizeof(magic),
                  sizeof(version));
      if (version != LogRecord::kCurrentVersion) {
        continue;
      }
      const lsn_t candidate = cursor + static_cast<lsn_t>(off);
      LogRecord record;
      if (ReadLogDetailed(candidate, &record).status !=
          LogReadStatus::kComplete) {
        continue;
      }
      const lsn_t record_size = record.Size();
      if (record_size == 0 || candidate > on_disk - record_size) {
        continue;
      }
      const lsn_t record_end = candidate + record_size;
      if (summary.record_count == 0) {
        summary.first_record_lsn = candidate;
      }
      summary.last_record_end_lsn = record_end;
      ++summary.record_count;
      if (record.type == LogType::kCommit &&
          !seen_commits.Contains(record.owner)) {
        std::ignore = seen_commits.Insert(record.owner);
        ++summary.committed_txns;
      }
      cursor = record_end;
      found_record = true;
      break;
    }
    if (found_record) {
      continue;
    }
    if (read.bytes == want && cursor + read.bytes < on_disk) {
      cursor += read.bytes > 3 ? read.bytes - 3 : read.bytes;
      continue;
    }
    if (cursor + read.bytes >= on_disk || segment_size_ == 0) {
      break;
    }
    const auto seg =
        static_cast<lsn_t>(Logger::SegmentIndex(cursor, segment_size_));
    if (seg == std::numeric_limits<lsn_t>::max() ||
        segment_size_ > std::numeric_limits<lsn_t>::max() / (seg + 1)) {
      break;
    }
    const lsn_t next_seg = (seg + 1) * static_cast<lsn_t>(segment_size_);
    if (next_seg <= cursor || next_seg >= on_disk) {
      break;
    }
    cursor = next_seg;
  }
  return summary;
}

Status RecoveryManager::RecoverFrom(lsn_t checkpoint_lsn,
                                    TransactionManager* tm) {
  try {
    if (format_status_ != Status::kSuccess) {
      return format_status_;
    }
    recovery_anchor_lsn_ = 0;
    recovery_torn_tail_truncated_ = false;
    lsn_t ckpt_replay_lsn = 0;
    bool ckpt_loaded = false;
    if (pm_ != nullptr) {
      RETURN_IF_FAIL(pm_->LoadFuzzyCheckpoint(&ckpt_replay_lsn, &ckpt_loaded));
    }
    Logger* const recovery_logger =
        tm != nullptr && tm->logger_ != nullptr ? tm->logger_ : logger_;
    ASSIGN_OR_RETURN(lsn_t, on_disk, LogEndStatus());
    if (on_disk == 0) {
      if (checkpoint_lsn != 0 || ckpt_loaded) {
        return StatusError(StatusCode::kCorrupt,
                           "checkpoint exists but WAL is empty: " + log_name_);
      }
      if (recovery_logger != nullptr) {
        recovery_logger->ConfirmRecoveryEnd(0);
        RETURN_IF_FAIL(recovery_logger->EnsureLegacyMigrated());
      }
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(lsn_t, log_start, LogStartStatus());

    lsn_t anchor_lsn = checkpoint_lsn;
    if (ckpt_loaded) {
      anchor_lsn = anchor_lsn == 0 ? ckpt_replay_lsn
                                   : std::min(anchor_lsn, ckpt_replay_lsn);
    }
    if (anchor_lsn == 0 && log_start > 0) {
      return StatusError(StatusCode::kCorrupt,
                         "WAL prefix was recycled without a checkpoint anchor");
    }
    if (anchor_lsn < log_start) {
      return StatusError(StatusCode::kCorrupt,
                         "checkpoint LSN points into recycled WAL");
    }
    if (anchor_lsn > on_disk) {
      return StatusError(StatusCode::kCorrupt,
                         "checkpoint LSN points past available WAL");
    }

    const lsn_t scan_start = std::max(anchor_lsn, log_start);
    recovery_anchor_lsn_ = scan_start;
    // T4585: the flag feeds page_storage's EOR gate ("repaired a torn tail ->
    // the snapshot must be rewritten"). It used to latch whenever
    // valid_end < on_disk, even when no truncation actually followed; set it
    // only on the branches that really truncate.
    recovery_torn_tail_truncated_ = false;

    // Pass 1 (unified analysis + valid-log-end validation): discover the valid
    // WAL prefix `[scan_start, valid_end)`, all committed transactions, maximum
    // transaction ID, and per-(owner, page) maximum destroy LSNs in a single
    // buffered scan — eliminating the legacy pre-scan pass (`ValidLogEndStatus`
    // before Pass 1). Large WALs (>4096 segments) process in parallel 4096-
    // segment windows rather than falling back to a serial scan.
    // Lean proof:
    // lean/TinylambOpt/ResearchProofs/RestartRaces/Goal_Recovery_DestroySummary.lean
    // (sound): independent per-segment Pass-1 summaries (max owner, commits,
    // and per-(owner, page) max destroy LSN even when the owner's commit is in
    // another segment) compose to the exact global max owner and committed
    // destroy floor.
    CompactTxnBitmap committed_txns;
    struct DestroyOwnerPageKey {
      txn_id_t owner{0};
      page_id_t pid{0};
      bool operator==(const DestroyOwnerPageKey& other) const noexcept =
          default;
    };
    struct DestroyOwnerPageHash {
      size_t operator()(const DestroyOwnerPageKey& key) const noexcept {
        return static_cast<size_t>(HashCombine64(
            std::hash<txn_id_t>{}(key.owner), std::hash<page_id_t>{}(key.pid)));
      }
    };
    enum class SegmentStopReason : uint8_t {
      kReachedSegEnd,
      kPaddingMissingSucc,
      kUnavailable,
      kDamaged,
    };
    struct Pass1SegmentSummary {
      txn_id_t max_seen_txn{0};
      std::vector<txn_id_t> committed_owners;
      std::unordered_map<DestroyOwnerPageKey, lsn_t, DestroyOwnerPageHash>
          destroy_max;
      lsn_t end_offset{0};
      SegmentStopReason stop_reason{SegmentStopReason::kReachedSegEnd};
      Status error{Status::kSuccess};
    };
    RecoveryMetaCharge destroy_meta{"destroy-floor"};
    constexpr size_t kDestroySummaryEntryBytes =
        sizeof(std::pair<const DestroyOwnerPageKey, lsn_t>) +
        (2 * sizeof(void*));
    std::unordered_map<DestroyOwnerPageKey, lsn_t, DestroyOwnerPageHash>
        global_destroy_max;
    txn_id_t max_seen_txn = pm_ != nullptr ? pm_->MaxCommittedTxnId() : 0;
    lsn_t valid_end = scan_start;

    const size_t single_scan_buf_bytes =
        scan_start < on_disk
            ? static_cast<size_t>(std::min<lsn_t>(
                  on_disk - scan_start, BufferedWalReader::kMaxReadAheadBytes))
            : BufferedWalReader::kMinReadAheadBytes;

    if (scan_start < on_disk) {
      const size_t first_seg = Logger::SegmentIndex(scan_start, segment_size_);
      const size_t last_seg = Logger::SegmentIndex(on_disk - 1, segment_size_);
      const size_t num_segs = last_seg - first_seg + 1;
      constexpr size_t kPass1BatchSegments = 4096;
      if (num_segs == 1) {
        // Bounded-memory streaming Pass 1 for single-segment WALs: merges
        // directly without intermediate per-segment vectors.
        BufferedWalReader reader(*this, on_disk, single_scan_buf_bytes);
        lsn_t offset = scan_start;
        LogRecord log;
        while (offset < on_disk) {
          const LogReadResult read = reader.ReadRecord(offset, &log);
          if (read.status == LogReadStatus::kUnavailable) {
            return StatusError(
                StatusCode::kIOError,
                "WAL read failed at LSN " + std::to_string(offset));
          }
          if (read.status != LogReadStatus::kComplete) {
            bool missing_successor = false;
            if (const auto next =
                    reader.PreRollPaddingEnd(offset, &missing_successor);
                next.has_value()) {
              offset = *next;
              continue;
            }
            if (missing_successor) {
              return StatusError(
                  StatusCode::kIOError,
                  "missing WAL segment after pre-roll padding at LSN " +
                      std::to_string(offset));
            }
            break;
          }
          if (log.type != LogType::kBeginCheckpoint &&
              log.type != LogType::kEndCheckpoint && log.owner != 0) {
            max_seen_txn = std::max(max_seen_txn, log.owner);
          }
          if (log.type == LogType::kCommit && log.owner != 0) {
            RETURN_IF_FAIL(committed_txns.Insert(log.owner));
          } else if (log.type == LogType::kSystemDestroyPage &&
                     pm_ != nullptr) {
            const DestroyOwnerPageKey key{.owner = log.owner, .pid = log.pid};
            auto [it, inserted] = global_destroy_max.emplace(key, offset);
            if (inserted) {
              destroy_meta.Add(kDestroySummaryEntryBytes);
            } else if (offset > it->second) {
              it->second = offset;
            }
          }
          offset += log.Size();
        }
        valid_end = offset;
      } else {
        std::vector<Pass1SegmentSummary> summaries;
        std::optional<BufferedWalReader> fixup_reader;
        lsn_t carry_offset = scan_start;
        bool aborted_pass1 = false;
        valid_end = on_disk;

        for (size_t batch_start = 0; batch_start < num_segs && !aborted_pass1;
             batch_start += kPass1BatchSegments) {
          const size_t batch_count =
              std::min(kPass1BatchSegments, num_segs - batch_start);
          const size_t batch_end_seg = first_seg + batch_start + batch_count;
          const auto batch_end_seg_lsn = static_cast<lsn_t>(batch_end_seg);
          const lsn_t batch_end_lsn =
              (batch_end_seg_lsn > 0 &&
               segment_size_ <=
                   std::numeric_limits<lsn_t>::max() / batch_end_seg_lsn)
                  ? std::min(on_disk, batch_end_seg_lsn *
                                          static_cast<lsn_t>(segment_size_))
                  : on_disk;

          const size_t landing_global_idx =
              carry_offset < on_disk
                  ? Logger::SegmentIndex(carry_offset, segment_size_) -
                        first_seg
                  : num_segs;
          if (landing_global_idx >= batch_start + batch_count) {
            continue;
          }
          const size_t first_live_idx = landing_global_idx > batch_start
                                            ? landing_global_idx - batch_start
                                            : 0;
          summaries.assign(batch_count, Pass1SegmentSummary{});

          auto scan_segment_from = [&](BufferedWalReader& reader,
                                       RecoveryMetaCharge& owner_meta,
                                       size_t idx, lsn_t seg_begin) {
            Pass1SegmentSummary& out = summaries[idx];
            out = Pass1SegmentSummary{};
            const size_t seg = first_seg + batch_start + idx;
            const auto seg_lsn = static_cast<lsn_t>(seg);
            const lsn_t seg_end =
                (seg_lsn < std::numeric_limits<lsn_t>::max() &&
                 segment_size_ <=
                     std::numeric_limits<lsn_t>::max() / (seg_lsn + 1))
                    ? std::min(on_disk, (seg_lsn + 1) *
                                            static_cast<lsn_t>(segment_size_))
                    : on_disk;
            lsn_t offset = seg_begin;
            LogRecord log;
            try {
              while (offset < seg_end) {
                const LogReadResult read = reader.ReadRecord(offset, &log);
                if (read.status == LogReadStatus::kUnavailable) {
                  out.end_offset = offset;
                  out.stop_reason = SegmentStopReason::kUnavailable;
                  return;
                }
                if (read.status != LogReadStatus::kComplete) {
                  bool missing_successor = false;
                  if (const auto next =
                          reader.PreRollPaddingEnd(offset, &missing_successor);
                      next.has_value()) {
                    offset = *next;
                    continue;
                  }
                  out.end_offset = offset;
                  out.stop_reason = missing_successor
                                        ? SegmentStopReason::kPaddingMissingSucc
                                        : SegmentStopReason::kDamaged;
                  return;
                }
                // owner==0 is the default of a LogRecord whose decode failed;
                // it is not a real transaction id (TransactionManager starts
                // at 1). Ignoring it prevents a corrupt record from seeding
                // id 1, which could alias an old committed transaction after a
                // crash.
                if (log.type != LogType::kBeginCheckpoint &&
                    log.type != LogType::kEndCheckpoint && log.owner != 0) {
                  out.max_seen_txn = std::max(out.max_seen_txn, log.owner);
                }
                if (log.type == LogType::kCommit && log.owner != 0) {
                  const size_t prev_cap = out.committed_owners.capacity();
                  ReserveGeometric(out.committed_owners, 1);
                  out.committed_owners.push_back(log.owner);
                  const size_t new_cap = out.committed_owners.capacity();
                  if (new_cap > prev_cap) {
                    owner_meta.Add((new_cap - prev_cap) * sizeof(txn_id_t));
                  }
                } else if (log.type == LogType::kSystemDestroyPage &&
                           pm_ != nullptr) {
                  const DestroyOwnerPageKey key{.owner = log.owner,
                                                .pid = log.pid};
                  auto [it, inserted] = out.destroy_max.emplace(key, offset);
                  if (!inserted && offset > it->second) {
                    it->second = offset;
                  }
                }
                offset += log.Size();
              }
              out.end_offset = offset;
              out.stop_reason = SegmentStopReason::kReachedSegEnd;
            } catch (...) {
              out.error =
                  StatusFromCurrentException("recovery pass-1 segment scan");
            }
          };

          auto scan_segment = [&](BufferedWalReader& reader,
                                  RecoveryMetaCharge& owner_meta, size_t idx) {
            const size_t seg = first_seg + batch_start + idx;
            const lsn_t natural_begin =
                static_cast<lsn_t>(seg) * static_cast<lsn_t>(segment_size_);
            const lsn_t seg_begin = (idx == first_live_idx)
                                        ? std::max(natural_begin, carry_offset)
                                        : natural_begin;
            scan_segment_from(reader, owner_meta, idx, seg_begin);
          };

          const size_t live_segs = batch_count - first_live_idx;
          const size_t workers =
              std::min(live_segs, ParallelWorkerCount(live_segs));
          const size_t per_worker_budget = std::min<size_t>(
              Logger::kDefaultReadAheadBytes,
              BufferedWalReader::kMaxParallelReadAheadTotalBytes /
                  std::max<size_t>(1, workers));
          const size_t worker_buf_bytes = static_cast<size_t>(
              std::min<lsn_t>(on_disk - scan_start, per_worker_budget));
          if (workers > 1) {
            RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
              BufferedWalReader worker_reader(*this, on_disk, worker_buf_bytes);
              RecoveryMetaCharge worker_owner_meta{"commit-owners"};
              for (size_t i = first_live_idx + w; i < batch_count;
                   i += workers) {
                scan_segment(worker_reader, worker_owner_meta, i);
              }
            }));
          } else {
            BufferedWalReader seq_reader(*this, on_disk, single_scan_buf_bytes);
            RecoveryMetaCharge seq_owner_meta{"commit-owners"};
            for (size_t i = first_live_idx; i < batch_count; ++i) {
              scan_segment(seq_reader, seq_owner_meta, i);
            }
          }

          // Validate segment outcomes strictly in LSN order inside this batch.
          size_t valid_summary_count = batch_count;
          for (size_t i = first_live_idx; i < batch_count; ++i) {
            RETURN_IF_FAIL(summaries[i].error);
            if (summaries[i].stop_reason == SegmentStopReason::kUnavailable) {
              return StatusError(StatusCode::kIOError,
                                 "WAL read failed at LSN " +
                                     std::to_string(summaries[i].end_offset));
            }
            if (summaries[i].stop_reason ==
                SegmentStopReason::kPaddingMissingSucc) {
              return StatusError(
                  StatusCode::kIOError,
                  "missing WAL segment after pre-roll padding at LSN " +
                      std::to_string(summaries[i].end_offset));
            }
            if (summaries[i].stop_reason == SegmentStopReason::kDamaged) {
              valid_end = summaries[i].end_offset;
              valid_summary_count = i + 1;
              aborted_pass1 = true;
              break;
            }
            const lsn_t end_offset = summaries[i].end_offset;
            if (batch_start + i + 1 >= num_segs) {
              valid_end = end_offset;
              valid_summary_count = i + 1;
              aborted_pass1 = true;
              break;
            }
            const lsn_t next_seg_start =
                static_cast<lsn_t>(first_seg + batch_start + i + 1) *
                static_cast<lsn_t>(segment_size_);
            if (end_offset <= next_seg_start) {
              carry_offset = end_offset;
              continue;
            }
            if (end_offset >= batch_end_lsn) {
              // Record straddles across the batch boundary: skip remaining
              // slots in this batch and let the next batch start cleanly at
              // `end_offset`.
              carry_offset = end_offset;
              valid_summary_count = i + 1;
              break;
            }
            const size_t target_idx =
                Logger::SegmentIndex(end_offset, segment_size_) -
                (first_seg + batch_start);
            for (size_t skip = i + 1; skip < std::min(target_idx, batch_count);
                 ++skip) {
              summaries[skip] = Pass1SegmentSummary{};
              summaries[skip].end_offset = end_offset;
            }
            const lsn_t target_seg_start =
                static_cast<lsn_t>(first_seg + batch_start + target_idx) *
                static_cast<lsn_t>(segment_size_);
            if (end_offset > target_seg_start) {
              if (!fixup_reader.has_value()) {
                fixup_reader.emplace(*this, on_disk, single_scan_buf_bytes);
              }
              RecoveryMetaCharge fixup_owner_meta{"commit-owners"};
              scan_segment_from(*fixup_reader, fixup_owner_meta, target_idx,
                                end_offset);
            }
            carry_offset = end_offset;
            i = target_idx - 1;
          }

          for (size_t i = first_live_idx;
               i < std::min(valid_summary_count, summaries.size()); ++i) {
            const Pass1SegmentSummary& s = summaries[i];
            RETURN_IF_FAIL(s.error);
            max_seen_txn = std::max(max_seen_txn, s.max_seen_txn);
            for (const txn_id_t owner : s.committed_owners) {
              RETURN_IF_FAIL(committed_txns.Insert(owner));
            }
            for (const auto& [key, lsn] : s.destroy_max) {
              auto [it, inserted] = global_destroy_max.emplace(key, lsn);
              if (inserted) {
                destroy_meta.Add(kDestroySummaryEntryBytes);
              } else if (lsn > it->second) {
                it->second = lsn;
              }
            }
          }
          summaries.clear();
        }
        std::vector<Pass1SegmentSummary>().swap(summaries);
      }
    }

    if (valid_end < on_disk) {
      const TailDamage damage = ClassifyTailDamage(valid_end, on_disk);
      if (!TornTailTruncationAllowedForInstance() &&
          damage == TailDamage::kSuspect) {
        return StatusError(StatusCode::kCorrupt, "WAL corruption at offset " +
                                                     std::to_string(valid_end) +
                                                     " of " + log_name_);
      }
      if (recovery_logger != nullptr) {
        if (TornTailTruncationAllowedForInstance()) {
          const DiscardedTailSummary loss =
              ScanDiscardedTail(valid_end, on_disk);
          const lsn_t range_begin =
              loss.record_count > 0 ? loss.first_record_lsn : valid_end;
          const lsn_t range_end =
              loss.record_count > 0 ? loss.last_record_end_lsn : on_disk;
          LOG(WARN) << "Truncating torn WAL tail (--force): discarded "
                    << (on_disk - valid_end) << " bytes [" << valid_end << ".."
                    << on_disk << "), dropped " << loss.record_count
                    << " records (LSN " << range_begin << ".." << range_end
                    << ") including " << loss.committed_txns
                    << " committed transactions";
        }
        LOG(WARN) << "Truncating torn WAL tail: " << on_disk << " -> "
                  << valid_end;
        RETURN_IF_FAIL(recovery_logger->TruncateTo(valid_end));
        ClearSegmentFdCache();
        ASSIGN_OR_RETURN(lsn_t, truncated_end, LogEndStatus());
        if (truncated_end != valid_end) {
          return StatusError(StatusCode::kIOError,
                             "WAL truncation end mismatch: expected " +
                                 std::to_string(valid_end) + ", got " +
                                 std::to_string(truncated_end));
        }
        on_disk = truncated_end;
        recovery_torn_tail_truncated_ = true;
      } else {
        // --force permits truncation of a *suspect* tail, but it cannot repair
        // the WAL without a writer: no logger means no TruncateTo(). This is
        // deliberate (recovery_manager_test's forced/no-logger case asserts
        // kCorrupt); "force" relaxes the damage classification, not the need
        // for someone to actually rewrite the segment.
        return StatusError(
            StatusCode::kCorrupt,
            "WAL tail requires truncation but no logger is available: " +
                log_name_);
      }
    } else if (recovery_logger != nullptr) {
      if (recovery_logger->ConfirmRecoveryEnd(valid_end)) {
        recovery_torn_tail_truncated_ = true;
      }
    }
    const lsn_t filesize = std::min(on_disk, valid_end);

    // max_seen_txn + 1 would wrap to 0 at UINT64_MAX, so the exhaustion check
    // must run unconditionally -- not only when a TransactionManager was passed
    // in. A caller that creates the manager after recovery must never inherit
    // a seed of 0 (id 0 would alias an old commit).
    if (max_seen_txn == std::numeric_limits<txn_id_t>::max()) {
      return StatusError(StatusCode::kCorrupt, "WAL transaction id exhausted");
    }
    if (tm != nullptr) {
      tm->SeedNextTransactionId(max_seen_txn + 1);
    }

    // Pass 2: replay only committed transactions from scan_start.
    if (pm_ != nullptr) {
      if (!global_destroy_max.empty()) {
        std::unordered_map<page_id_t, lsn_t> destroy_floors;
        // ~unordered_map node footprint per distinct destroyed page.
        constexpr size_t kFloorEntryBytes =
            sizeof(std::pair<const page_id_t, lsn_t>) + (2 * sizeof(void*));
        try {
          for (const auto& [key, lsn] : global_destroy_max) {
            if (committed_txns.Contains(key.owner)) {
              auto [it, inserted] = destroy_floors.emplace(key.pid, lsn);
              if (inserted) {
                destroy_meta.Add(kFloorEntryBytes);
              } else if (lsn > it->second) {
                it->second = lsn;
              }
            }
          }
        } catch (...) {
          return StatusFromCurrentException("recovery destroy floor build");
        }
        pm_->SetRecoveryDestroyFloorLsns(std::move(destroy_floors));
      }
      decltype(global_destroy_max)().swap(global_destroy_max);
      // NOLINTNEXTLINE(cppcoreguidelines-special-member-functions) guard type
      // is non-copyable by design
      struct
          FloorResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                             // scope-owned cleanup.
        PageManager* pm;
        ~FloorResetGuard() {
          if (pm != nullptr) {
            pm->ClearRecoveryDestroyFloorLsns();
            pm->GetOutOfLineStore().DiscardRecoveryStaging();
          }
        }
      } floor_guard{pm_};
      if (scan_start < filesize) {
        const size_t p2_first_seg =
            Logger::SegmentIndex(scan_start, segment_size_);
        const size_t p2_last_seg =
            Logger::SegmentIndex(filesize - 1, segment_size_);
        const size_t p2_num_segs = p2_last_seg - p2_first_seg + 1;
        const size_t p2_workers =
            p2_num_segs > 1
                ? std::min(p2_num_segs, ParallelWorkerCount(p2_num_segs))
                : 1;
        if (p2_num_segs == 1 || p2_workers <= 1) {
          const size_t pass2_buf_bytes = static_cast<size_t>(std::min<lsn_t>(
              filesize - scan_start, BufferedWalReader::kMaxReadAheadBytes));
          BufferedWalReader pass2_reader(*this, filesize, pass2_buf_bytes);
          lsn_t offset = scan_start;
          LogRecord log;
          while (offset < filesize) {
            const LogReadResult read = pass2_reader.ReadRecord(offset, &log);
            if (read.status == LogReadStatus::kUnavailable) {
              return StatusError(
                  StatusCode::kIOError,
                  "WAL read failed at LSN " + std::to_string(offset));
            }
            if (read.status != LogReadStatus::kComplete) {
              bool missing_successor = false;
              if (const auto next = pass2_reader.PreRollPaddingEnd(
                      offset, &missing_successor);
                  next.has_value()) {
                offset = *next;
                continue;
              }
              if (missing_successor) {
                return StatusError(
                    StatusCode::kIOError,
                    "missing WAL segment after pre-roll padding at LSN " +
                        std::to_string(offset));
              }
              return StatusError(
                  StatusCode::kCorrupt,
                  "failed to read WAL record at LSN " + std::to_string(offset));
            }
            if (committed_txns.Contains(log.owner)) {
              RETURN_IF_FAIL(pm_->ReplayCommittedRecord(offset, log));
            }
            offset += log.Size();
          }
        } else {
          // Parallel Pass 2 decode/CRC/loser filtering across WAL segments,
          // followed by strictly LSN-ordered ReplayCommittedRecord in bounded
          // segment batches (preserving single-threaded Pass 2 page/ool
          // invariants).
          struct Pass2Entry {
            lsn_t lsn{0};
            LogRecord record;
          };
          struct Pass2SegmentResult {
            std::vector<Pass2Entry> entries;
            lsn_t end_offset{0};
            lsn_t stream_from{0};
            bool hit_memory_cap{false};
            SegmentStopReason stop_reason{SegmentStopReason::kReachedSegEnd};
            Status error{Status::kSuccess};
          };
          constexpr size_t kMaxDecodedBytesPerSegment = size_t{8} << 20;
          const size_t batch_segs = std::clamp<size_t>(p2_workers * 4, 8, 64);
          std::vector<Pass2SegmentResult> p2_batch;
          std::optional<BufferedWalReader> p2_stream_reader;
          const auto stream_segment_tail = [&](lsn_t from, lsn_t limit_lsn,
                                               lsn_t* end_out) -> Status {
            if (!p2_stream_reader.has_value()) {
              const size_t buf_b = static_cast<size_t>(
                  std::min<lsn_t>(filesize - scan_start,
                                  BufferedWalReader::kMaxReadAheadBytes));
              p2_stream_reader.emplace(*this, filesize, buf_b);
            }
            lsn_t off = from;
            LogRecord rec;
            while (off < limit_lsn) {
              const LogReadResult rd = p2_stream_reader->ReadRecord(off, &rec);
              if (rd.status == LogReadStatus::kUnavailable) {
                return StatusError(
                    StatusCode::kIOError,
                    "WAL read failed at LSN " + std::to_string(off));
              }
              if (rd.status != LogReadStatus::kComplete) {
                bool missing_succ = false;
                if (const auto next =
                        p2_stream_reader->PreRollPaddingEnd(off, &missing_succ);
                    next.has_value()) {
                  off = *next;
                  continue;
                }
                if (missing_succ) {
                  return StatusError(
                      StatusCode::kIOError,
                      "missing WAL segment after pre-roll padding at LSN " +
                          std::to_string(off));
                }
                return StatusError(
                    StatusCode::kCorrupt,
                    "failed to read WAL record at LSN " + std::to_string(off));
              }
              if (committed_txns.Contains(rec.owner)) {
                RETURN_IF_FAIL(pm_->ReplayCommittedRecord(off, rec));
              }
              off += rec.Size();
            }
            if (end_out != nullptr) {
              *end_out = off;
            }
            return Status::kSuccess;
          };

          lsn_t carry_lsn = scan_start;
          bool done_p2 = false;
          for (size_t bstart = 0; bstart < p2_num_segs && !done_p2;
               bstart += batch_segs) {
            const size_t bcount = std::min(batch_segs, p2_num_segs - bstart);
            const size_t bend_seg = p2_first_seg + bstart + bcount;
            const auto bend_seg_lsn = static_cast<lsn_t>(bend_seg);
            const lsn_t bend_lsn =
                (bend_seg_lsn > 0 &&
                 segment_size_ <=
                     std::numeric_limits<lsn_t>::max() / bend_seg_lsn)
                    ? std::min(filesize,
                               bend_seg_lsn * static_cast<lsn_t>(segment_size_))
                    : filesize;
            const size_t landing_global =
                carry_lsn < filesize
                    ? Logger::SegmentIndex(carry_lsn, segment_size_) -
                          p2_first_seg
                    : p2_num_segs;
            if (landing_global >= bstart + bcount) {
              continue;
            }
            const size_t first_live =
                landing_global > bstart ? landing_global - bstart : 0;
            p2_batch.assign(bcount, Pass2SegmentResult{});

            const size_t live = bcount - first_live;
            const size_t workers = std::min(live, p2_workers);
            const size_t per_worker_budget = std::min<size_t>(
                Logger::kDefaultReadAheadBytes,
                BufferedWalReader::kMaxParallelReadAheadTotalBytes /
                    std::max<size_t>(1, workers));
            const size_t wbuf_bytes = static_cast<size_t>(
                std::min<lsn_t>(filesize - scan_start, per_worker_budget));

            auto decode_segment = [&](BufferedWalReader& rdr,
                                      RecoveryMetaCharge& rec_meta, size_t idx,
                                      lsn_t start_lsn) {
              Pass2SegmentResult& out = p2_batch[idx];
              out = Pass2SegmentResult{};
              const size_t seg = p2_first_seg + bstart + idx;
              const auto seg_lsn = static_cast<lsn_t>(seg);
              const lsn_t seg_end =
                  (seg_lsn < std::numeric_limits<lsn_t>::max() &&
                   segment_size_ <=
                       std::numeric_limits<lsn_t>::max() / (seg_lsn + 1))
                      ? std::min(filesize, (seg_lsn + 1) * static_cast<lsn_t>(
                                                               segment_size_))
                      : filesize;
              lsn_t offset = start_lsn;
              size_t seg_bytes = 0;
              LogRecord log;
              try {
                while (offset < seg_end) {
                  const LogReadResult rd = rdr.ReadRecord(offset, &log);
                  if (rd.status == LogReadStatus::kUnavailable) {
                    out.end_offset = offset;
                    out.stop_reason = SegmentStopReason::kUnavailable;
                    return;
                  }
                  if (rd.status != LogReadStatus::kComplete) {
                    bool missing_succ = false;
                    if (const auto next =
                            rdr.PreRollPaddingEnd(offset, &missing_succ);
                        next.has_value()) {
                      offset = *next;
                      continue;
                    }
                    out.end_offset = offset;
                    out.stop_reason =
                        missing_succ ? SegmentStopReason::kPaddingMissingSucc
                                     : SegmentStopReason::kDamaged;
                    return;
                  }
                  const lsn_t next_off = offset + log.Size();
                  if (committed_txns.Contains(log.owner)) {
                    const size_t entry_bytes =
                        sizeof(Pass2Entry) + log.key.capacity() +
                        log.redo_data.capacity() + log.undo_data.capacity();
                    if (seg_bytes + entry_bytes > kMaxDecodedBytesPerSegment &&
                        !out.entries.empty()) {
                      out.hit_memory_cap = true;
                      out.stream_from = offset;
                      out.end_offset = offset;
                      return;
                    }
                    ReserveGeometric(out.entries, 1);
                    out.entries.push_back(
                        Pass2Entry{.lsn = offset, .record = std::move(log)});
                    rec_meta.Add(entry_bytes);
                    seg_bytes += entry_bytes;
                  }
                  offset = next_off;
                }
                out.end_offset = offset;
                out.stop_reason = SegmentStopReason::kReachedSegEnd;
              } catch (...) {
                out.error = StatusFromCurrentException(
                    "recovery pass-2 segment decode");
              }
            };

            if (workers > 1) {
              RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
                BufferedWalReader worker_reader(*this, filesize, wbuf_bytes);
                RecoveryMetaCharge rec_meta{"pass2-decoded"};
                for (size_t i = first_live + w; i < bcount; i += workers) {
                  const size_t seg = p2_first_seg + bstart + i;
                  const lsn_t natural = static_cast<lsn_t>(seg) *
                                        static_cast<lsn_t>(segment_size_);
                  const lsn_t seg_begin = (i == first_live)
                                              ? std::max(natural, carry_lsn)
                                              : natural;
                  decode_segment(worker_reader, rec_meta, i, seg_begin);
                }
              }));
            } else {
              BufferedWalReader seq_reader(*this, filesize, wbuf_bytes);
              RecoveryMetaCharge rec_meta{"pass2-decoded"};
              for (size_t i = first_live; i < bcount; ++i) {
                const size_t seg = p2_first_seg + bstart + i;
                const lsn_t natural =
                    static_cast<lsn_t>(seg) * static_cast<lsn_t>(segment_size_);
                const lsn_t seg_begin =
                    (i == first_live) ? std::max(natural, carry_lsn) : natural;
                decode_segment(seq_reader, rec_meta, i, seg_begin);
              }
            }

            for (size_t i = first_live; i < bcount; ++i) {
              Pass2SegmentResult& res = p2_batch[i];
              RETURN_IF_FAIL(res.error);
              for (const Pass2Entry& entry : res.entries) {
                RETURN_IF_FAIL(
                    pm_->ReplayCommittedRecord(entry.lsn, entry.record));
              }
              std::vector<Pass2Entry>().swap(res.entries);

              lsn_t end_offset = res.end_offset;
              if (res.hit_memory_cap) {
                const size_t seg = p2_first_seg + bstart + i;
                const auto seg_lsn = static_cast<lsn_t>(seg);
                const lsn_t seg_end =
                    (seg_lsn < std::numeric_limits<lsn_t>::max() &&
                     segment_size_ <=
                         std::numeric_limits<lsn_t>::max() / (seg_lsn + 1))
                        ? std::min(filesize, (seg_lsn + 1) * static_cast<lsn_t>(
                                                                 segment_size_))
                        : filesize;
                RETURN_IF_FAIL(
                    stream_segment_tail(res.stream_from, seg_end, &end_offset));
              } else {
                if (res.stop_reason == SegmentStopReason::kUnavailable) {
                  return StatusError(StatusCode::kIOError,
                                     "WAL read failed at LSN " +
                                         std::to_string(res.end_offset));
                }
                if (res.stop_reason == SegmentStopReason::kPaddingMissingSucc) {
                  return StatusError(
                      StatusCode::kIOError,
                      "missing WAL segment after pre-roll padding at LSN " +
                          std::to_string(res.end_offset));
                }
                if (res.stop_reason == SegmentStopReason::kDamaged) {
                  return StatusError(StatusCode::kCorrupt,
                                     "failed to read WAL record at LSN " +
                                         std::to_string(res.end_offset));
                }
              }
              while (true) {
                if (bstart + i + 1 >= p2_num_segs) {
                  carry_lsn = end_offset;
                  done_p2 = true;
                  break;
                }
                const lsn_t next_seg_start =
                    static_cast<lsn_t>(p2_first_seg + bstart + i + 1) *
                    static_cast<lsn_t>(segment_size_);
                if (end_offset <= next_seg_start) {
                  carry_lsn = end_offset;
                  break;
                }
                if (end_offset >= bend_lsn) {
                  carry_lsn = end_offset;
                  i = bcount;
                  break;
                }
                const size_t target_idx =
                    Logger::SegmentIndex(end_offset, segment_size_) -
                    (p2_first_seg + bstart);
                for (size_t skip = i + 1; skip < std::min(target_idx, bcount);
                     ++skip) {
                  std::vector<Pass2Entry>().swap(p2_batch[skip].entries);
                }
                const size_t target_seg = p2_first_seg + bstart + target_idx;
                const lsn_t target_seg_start =
                    static_cast<lsn_t>(target_seg) *
                    static_cast<lsn_t>(segment_size_);
                const auto tseg_lsn = static_cast<lsn_t>(target_seg);
                const lsn_t target_seg_end =
                    (tseg_lsn < std::numeric_limits<lsn_t>::max() &&
                     segment_size_ <=
                         std::numeric_limits<lsn_t>::max() / (tseg_lsn + 1))
                        ? std::min(filesize,
                                   (tseg_lsn + 1) *
                                       static_cast<lsn_t>(segment_size_))
                        : filesize;
                if (end_offset > target_seg_start) {
                  std::vector<Pass2Entry>().swap(p2_batch[target_idx].entries);
                  RETURN_IF_FAIL(stream_segment_tail(end_offset, target_seg_end,
                                                     &end_offset));
                  i = target_idx;
                  continue;
                }
                carry_lsn = end_offset;
                i = target_idx - 1;
                break;
              }
              if (done_p2) {
                break;
              }
            }
            p2_batch.clear();
          }
        }
      }
    }

    if (recovery_logger != nullptr) {
      RETURN_IF_FAIL(recovery_logger->EnsureLegacyMigrated());
      ClearSegmentFdCache();
    }
    return Status::kSuccess;
  } catch (...) {
    return StatusFromCurrentException("recovery");
  }
}

}  // namespace tinylamb
