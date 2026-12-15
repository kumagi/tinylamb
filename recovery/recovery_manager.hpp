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

#ifndef TINYLAMB_RECOVERY_MANAGER_HPP
#define TINYLAMB_RECOVERY_MANAGER_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>

#include "common/constants.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

class PageManager;
class Logger;
class TransactionManager;
struct LogRecord;

// LSM Fuzzy Crash Recovery Manager.
// Restores the latest fuzzy checkpoint from PageManager and replays only
// committed transactions from the WAL segments.
class RecoveryManager {
 public:
  RecoveryManager(RecoveryManager&&) = delete;
  RecoveryManager& operator=(RecoveryManager&&) = delete;
  RecoveryManager(const RecoveryManager&) = delete;
  RecoveryManager& operator=(const RecoveryManager&) = delete;

  // Process-wide default applied to newly constructed managers (set by the
  // --force CLI flag before any manager exists). Individual instances may
  // override it without affecting other databases in the same process.
  static void SetTornTailTruncationAllowed(bool allowed) {
    default_torn_tail_truncation_allowed_.store(allowed,
                                                std::memory_order_relaxed);
  }
  [[nodiscard]] static bool TornTailTruncationAllowed() {
    return default_torn_tail_truncation_allowed_.load(
        std::memory_order_relaxed);
  }
  void SetTornTailTruncationAllowedForInstance(bool allowed) {
    torn_tail_truncation_allowed_.store(allowed, std::memory_order_relaxed);
  }
  [[nodiscard]] bool TornTailTruncationAllowedForInstance() const {
    return torn_tail_truncation_allowed_.load(std::memory_order_relaxed);
  }

  static constexpr size_t kMaxCachedReadFds = 64;

  RecoveryManager(std::string_view log_path, PageManager* pm,
                  size_t segment_size = size_t{16} << 20);
  ~RecoveryManager();

  void SetLogger(Logger* logger) { logger_ = logger; }
  [[nodiscard]] size_t CachedReadFdCountForTest() const;
  [[nodiscard]] uint64_t ReadFdOpenCountForTest() const noexcept {
    return read_fd_open_count_.load(std::memory_order_relaxed);
  }

  Status RecoverFrom(lsn_t checkpoint_lsn, TransactionManager* tm);

  enum class WalScanStep : uint8_t {
    kRecord,
    kPaddingSkip,
    kUnavailable,
    // T4225: framing/CRC-destroyed record (vs merely "not readable yet"):
    // lets the reread walker name corruption instead of flattening both.
    kCorrupt,
  };

  bool ReadLog(lsn_t lsn, LogRecord* dst) const;
  [[nodiscard]] WalScanStep ReadWalRecordForward(lsn_t lsn, LogRecord* dst,
                                                 lsn_t* next_lsn_out) const;
  [[nodiscard]] WalScanStep WalkWalRecordsForward(
      lsn_t first_lsn, lsn_t end_lsn,
      const std::function<void(lsn_t, LogRecord&, size_t)>& on_record,
      lsn_t* failed_lsn_out = nullptr,
      const Logger* fallback_logger = nullptr) const;
  // Reads only the WAL records starting at the ascending offsets in `lsns`
  // (all < `end_lsn`), skipping gaps between sparse records without decoding
  // or CRC-verifying unrelated interleaved transactions. Invokes `on_record`
  // as `(rec_lsn, record, serialized_bytes)`; returning false stops early with
  // WalScanStep::kRecord.
  [[nodiscard]] WalScanStep ReadWalRecordsAtLsns(
      std::span<const lsn_t> lsns, lsn_t end_lsn,
      const std::function<bool(lsn_t, LogRecord&, size_t)>& on_record,
      lsn_t* failed_lsn_out = nullptr,
      const Logger* fallback_logger = nullptr) const;
  void WalkWalRecordsBackward(
      lsn_t start_lsn,
      const std::function<std::optional<lsn_t>(lsn_t, LogRecord&, size_t)>&
          on_record,
      const Logger* fallback_logger = nullptr) const;
  [[nodiscard]] uint8_t DebugReadStatusFor(lsn_t lsn) const;

  // Lossy convenience wrapper: returns 0 both for an empty WAL and for an
  // unreadable one. Callers that must distinguish the two (recovery, tests,
  // metrics) must use LogStartStatus() instead.
  [[nodiscard]] lsn_t LogStart() const;
  // An unreadable WAL is distinct from an empty WAL. Both LogEnd() and
  // LogEndStatus() return StatusOr<lsn_t>: callers must check HasValue() /
  // GetStatus() (there is no longer a 0-on-I/O-failure variant). Do not feed
  // the result to an lsn_t parameter or compare it as an integer without
  // unwrapping first -- Value() on a failed StatusOr aborts.
  [[nodiscard]] StatusOr<lsn_t> LogEnd() const;
  [[nodiscard]] StatusOr<lsn_t> LogEndStatus() const;
  // Same contract as LogEnd(): an unreadable WAL or missing successor segment
  // returns an error StatusOr rather than collapsing to 0.
  [[nodiscard]] StatusOr<lsn_t> ValidLogEnd(lsn_t from) const;
  // Set by RecoverFrom: the LSN from which WAL was replayed, and whether a
  // torn tail had to be truncated. Used to skip a no-op end-of-recovery
  // checkpoint when the persisted snapshot already covers the whole WAL.
  [[nodiscard]] lsn_t RecoveryAnchorLSN() const noexcept {
    return recovery_anchor_lsn_;
  }
  [[nodiscard]] bool RecoveryTornTailTruncated() const noexcept {
    return recovery_torn_tail_truncated_;
  }

  friend std::ostream& operator<<(std::ostream& o, const RecoveryManager& rm) {
    o << "RecoveryManager(log=" << rm.log_name_ << ")";
    return o;
  }

 private:
  enum class TailDamage : uint8_t { kNone, kTornRecord, kZeroTail, kSuspect };
  enum class ReadAtStatus : uint8_t {
    kComplete,
    kTruncated,
    kShort,
    kEof,
    kUnavailable,
  };
  struct ReadAtResult {
    size_t bytes = 0;
    ReadAtStatus status = ReadAtStatus::kUnavailable;
  };
  enum class LogReadStatus : uint8_t {
    kComplete,
    kShort,
    kEof,
    kCorrupt,
    kUnavailable,
  };
  struct LogReadResult {
    LogReadStatus status = LogReadStatus::kUnavailable;
  };
  struct ReadFd {
    explicit ReadFd(int descriptor) : fd(descriptor) {}
    ~ReadFd();
    ReadFd(const ReadFd&) = delete;
    ReadFd& operator=(const ReadFd&) = delete;
    ReadFd(ReadFd&&) = delete;
    ReadFd& operator=(ReadFd&&) = delete;
    int fd;
  };

  struct DiscardedTailSummary {
    size_t record_count{0};
    size_t committed_txns{0};
    lsn_t first_record_lsn{0};
    lsn_t last_record_end_lsn{0};
  };

  class BufferedWalReader;
  struct CachedReadFd {
    std::shared_ptr<ReadFd> fd;
    std::list<size_t>::iterator lru_it;
  };
  void ClearSegmentFdCache() const;
  enum class SegmentStopReason : uint8_t {
    kReachedSegEnd,
    kDamaged,
    kPaddingMissingSucc,
    kUnavailable,
  };
  static Status SegmentStopError(SegmentStopReason reason, lsn_t at);
  Status ReplayCommittedWalRange(
      lsn_t from, lsn_t limit_lsn, lsn_t filesize,
      const std::function<bool(txn_id_t)>& is_committed,
      std::optional<BufferedWalReader>* reader_opt,
      lsn_t* end_out = nullptr) const;

  [[nodiscard]] TailDamage ClassifyTailDamage(lsn_t valid_end,
                                              lsn_t on_disk) const;
  [[nodiscard]] DiscardedTailSummary ScanDiscardedTail(lsn_t valid_end,
                                                       lsn_t on_disk) const;
  [[nodiscard]] ReadAtResult ReadAtDetailed(lsn_t lsn, char* dst,
                                            size_t len) const;
  [[nodiscard]] std::optional<lsn_t> PreRollPaddingEnd(
      lsn_t lsn, bool* missing_successor = nullptr) const;
  [[nodiscard]] std::shared_ptr<ReadFd> SegmentFdFor(lsn_t lsn) const;
  [[nodiscard]] LogReadResult ReadLogDetailed(lsn_t lsn, LogRecord* dst) const;
  [[nodiscard]] StatusOr<lsn_t> LogStartStatus() const;
  [[nodiscard]] StatusOr<lsn_t> ValidLogEndStatus(lsn_t from) const;

  inline static std::atomic<bool> default_torn_tail_truncation_allowed_{false};
  std::atomic<bool> torn_tail_truncation_allowed_{false};

  std::string log_name_;
  size_t segment_size_;
  bool fixed_size_segments_{false};
  // The constructor cannot return a Status; a failed segment-format lookup
  // must be surfaced by RecoverFrom rather than fail-open as "variable size".
  Status format_status_{Status::kSuccess};
  mutable std::list<size_t> read_fd_lru_;
  mutable std::unordered_map<size_t, CachedReadFd> segment_fds_;
  mutable std::atomic<uint64_t> read_fd_open_count_{0};
  mutable std::mutex read_fd_mutex_;
  Logger* logger_{nullptr};
  PageManager* pm_{nullptr};
  lsn_t recovery_anchor_lsn_{0};
  bool recovery_torn_tail_truncated_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_RECOVERY_MANAGER_HPP
