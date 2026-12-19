/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "recovery/recovery_manager.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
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

using SC = StatusCode;
using Step = RecoveryManager::WalScanStep;
constexpr lsn_t kMaxLsn = std::numeric_limits<lsn_t>::max();
constexpr size_t kMetaWarnBytes = size_t{16} << 20;

enum class TD : uint8_t { kNone, kTornRecord, kZeroTail, kSuspect };
enum class RA : uint8_t { kComplete, kTruncated, kShort, kEof, kUnavailable };
enum class LR : uint8_t { kComplete, kShort, kEof, kCorrupt, kUnavailable };
enum class SR : uint8_t {
  kReachedSegEnd,
  kDamaged,
  kPaddingMissingSucc,
  kUnavailable,
};
struct ReadAtResult {
  size_t bytes = 0;
  RA status = RA::kUnavailable;
};
struct DiscardedTailSummary {
  size_t record_count{0}, committed_txns{0};
  lsn_t first_record_lsn{0}, last_record_end_lsn{0};
};

// Charge-or-emergency accounting for must-succeed recovery metadata (ooca-v2).
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
class RecoveryMetaCharge {
 public:
  explicit RecoveryMetaCharge(std::string_view what) : what_(what) {}
  ~RecoveryMetaCharge() {
    if (emerg_ > 0) {
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     emerg_);
    }
  }
  void Add(size_t bytes, bool track_untracked = false) {
    if (!charge_.TryAddWithReclaim(bytes) && !charge_.TryAdd(bytes, false)) {
      if (ProcessMemoryBudget::Global().ReserveEmergency(
              MemoryPoolKind::kStorage, bytes)) {
        emerg_ += bytes;
      } else if (track_untracked) {
        const size_t cap = std::numeric_limits<size_t>::max();
        untracked_ = untracked_ > cap - bytes ? cap : untracked_ + bytes;
        if (!emerg_warned_ ||
            (untracked_ >= warned_untracked_ &&
             untracked_ - warned_untracked_ >= warned_untracked_)) {
          emerg_warned_ = true;
          warned_untracked_ = untracked_;
          LOG(WARN) << "Recovery " << what_ << " untracked (" << bytes
                    << "B, total=" << untracked_ << "B)";
        }
      }
    }
    const size_t total = charge_.Bytes() + emerg_ + untracked_;
    if (!warned_ && total > kMetaWarnBytes) {
      warned_ = true;
      LOG(WARN) << "Recovery " << what_ << " exceeded "
                << (kMetaWarnBytes >> 20) << " MiB (bytes=" << total << ")";
    }
  }

 private:
  std::string_view what_;
  ProcessMemoryCharge charge_{MemoryPoolKind::kStorage, 0, false};
  size_t emerg_{0}, untracked_{0}, warned_untracked_{0};
  bool warned_{false}, emerg_warned_{false};
};

// Sparse 8 KiB/65536-txn bitset for bounded Pass-1 committed-txn tracking.
class CompactTxnBitmap {
 public:
  static constexpr txn_id_t kMask = (txn_id_t{1} << 16) - 1;
  using Chunk = std::array<uint64_t, 1024>;
  Status Insert(txn_id_t txn) {
    try {
      auto& slot = chunks_[txn >> 16];
      if (slot == nullptr) {
        auto fresh = std::make_unique<Chunk>();
        meta_.Add(sizeof(Chunk), true);
        slot = std::move(fresh);
      }
      const auto off = static_cast<size_t>(txn & kMask);
      (*slot)[off >> 6] |= (uint64_t{1} << (off & 63U));
      return Status::kSuccess;
    } catch (...) {
      return StatusFromCurrentException("CompactTxnBitmap insert");
    }
  }
  [[nodiscard]] bool Contains(txn_id_t txn) const noexcept {
    const auto it = chunks_.find(txn >> 16);
    if (it == chunks_.end() || it->second == nullptr) {
      return false;
    }
    const auto off = static_cast<size_t>(txn & kMask);
    return (((*it->second)[off >> 6] >> (off & 63U)) & uint64_t{1}) != 0;
  }

 private:
  std::unordered_map<txn_id_t, std::unique_ptr<Chunk>> chunks_;
  RecoveryMetaCharge meta_{"committed TXN bitmap"};
};

struct DestroyOwnerPageKey {
  txn_id_t owner{0};
  page_id_t pid{0};
  bool operator==(const DestroyOwnerPageKey&) const noexcept = default;
};
struct DestroyOwnerPageHash {
  size_t operator()(const DestroyOwnerPageKey& k) const noexcept {
    return static_cast<size_t>(HashCombine64(std::hash<txn_id_t>{}(k.owner),
                                             std::hash<page_id_t>{}(k.pid)));
  }
};
using DestroyMap =
    std::unordered_map<DestroyOwnerPageKey, lsn_t, DestroyOwnerPageHash>;
constexpr size_t kDestroyEntryBytes =
    sizeof(DestroyMap::value_type) + (2 * sizeof(void*));

Status Err(SC c, std::string m) { return StatusError(c, std::move(m)); }
lsn_t SegBase(size_t seg, size_t sz) {
  return static_cast<lsn_t>(seg) * static_cast<lsn_t>(sz);
}

template <class Map, class K>
void UpdateMaxMap(Map& m, const K& key, lsn_t val,
                  RecoveryMetaCharge* meta = nullptr, size_t eb = 0) {
  auto [it, ins] = m.emplace(key, val);
  if (ins) {
    if (meta != nullptr) {
      meta->Add(eb);
    }
  } else if (val > it->second) {
    it->second = val;
  }
}

std::optional<lsn_t> NextSegBound(size_t seg_idx, size_t seg_size) noexcept {
  const auto seg = static_cast<lsn_t>(seg_idx);
  if (seg == kMaxLsn || seg_size > kMaxLsn / (seg + 1)) {
    return std::nullopt;
  }
  return (seg + 1) * static_cast<lsn_t>(seg_size);
}

lsn_t ClampedSegBound(size_t seg_idx, size_t seg_size, lsn_t cap) noexcept {
  return std::min(cap, NextSegBound(seg_idx, seg_size).value_or(cap));
}

bool HasRecordMagic(const char* p) noexcept {
  uint16_t magic = 0, ver = 0;
  std::memcpy(&magic, p, 2);
  std::memcpy(&ver, p + 2, 2);
  return magic == LogRecord::kLogRecordMagic &&
         ver == LogRecord::kCurrentVersion;
}

bool ParseHeader(const char* hdr, uint32_t* len_out) noexcept {
  uint32_t len = 0;
  std::memcpy(&len, hdr + 4, 4);
  if (!HasRecordMagic(hdr) || len < 30 || len > Logger::kMaxRecordSize) {
    return false;
  }
  *len_out = len;
  return true;
}

ssize_t PreadRetry(int fd, char* buf, size_t n, int64_t off) {
  ssize_t r = 0;
  do {
    r = platform::Pread(fd, buf, n, off);
  } while (r < 0 && errno == EINTR);
  return r;
}

bool AllZeroBytes(const char* p, size_t n) noexcept {
  return std::all_of(p, p + n, [](char c) { return c == 0; });
}

Status SegmentStopError(SR r, lsn_t at) {
  if (r == SR::kUnavailable) {
    return Err(SC::kIOError, "WAL read failed at LSN " + std::to_string(at));
  }
  if (r == SR::kPaddingMissingSucc) {
    return Err(SC::kIOError, "missing WAL segment after padding at LSN " +
                                 std::to_string(at));
  }
  if (r == SR::kDamaged) {
    return Err(SC::kCorrupt,
               "failed to read WAL record at LSN " + std::to_string(at));
  }
  return Status::kSuccess;
}

Step FailScan(Step step, lsn_t at, lsn_t* out) noexcept {
  if (out != nullptr) {
    *out = at;
  }
  return step;
}

Step StepForReadErr(LR st) noexcept {
  return (st == LR::kCorrupt || st == LR::kShort) ? Step::kCorrupt
                                                  : Step::kUnavailable;
}

LR MapReadErr(RA st) noexcept {
  if (st == RA::kUnavailable) {
    return LR::kUnavailable;
  }
  if (st == RA::kEof) {
    return LR::kEof;
  }
  return st == RA::kTruncated ? LR::kShort : LR::kCorrupt;
}

LR DeserializeRec(const char* data, uint32_t len, LogRecord* dst) {
  size_t consumed = 0;
  try {
    consumed = dst->Deserialize(data, len);
  } catch (const std::bad_alloc&) {
    return LR::kUnavailable;
  }
  return consumed == len && consumed != 0 ? LR::kComplete : LR::kCorrupt;
}

template <class ReadFn>
LR ReadRecFromSpan(ReadFn&& read_fn, lsn_t lsn, std::string* scratch,
                   LogRecord* dst) {
  std::array<char, 8> hdr{};
  const ReadAtResult hr = read_fn(lsn, hdr.data(), hdr.size());
  if (hr.status != RA::kComplete) {
    return MapReadErr(hr.status);
  }
  uint32_t len = 0;
  if (!ParseHeader(hdr.data(), &len)) {
    return LR::kCorrupt;
  }
  try {
    scratch->resize(len);
  } catch (const std::bad_alloc&) {
    return LR::kUnavailable;
  }
  const ReadAtResult rd = read_fn(lsn, scratch->data(), len);
  if (rd.status == RA::kUnavailable) {
    return LR::kUnavailable;
  }
  return rd.bytes < len ? MapReadErr(rd.status)
                        : DeserializeRec(scratch->data(), len, dst);
}

template <class ReadFn>
bool AllZeroSpan(ReadFn&& read_fn, lsn_t from, lsn_t boundary,
                 bool stop_at_truncated = false) {
  std::array<char, 8192> buf{};
  for (lsn_t at = from; at < boundary;) {
    const auto want =
        static_cast<size_t>(std::min<lsn_t>(buf.size(), boundary - at));
    const ReadAtResult rd = read_fn(at, buf.data(), want);
    const bool ok_st = rd.status == RA::kComplete ||
                       (stop_at_truncated && rd.status == RA::kTruncated);
    if (!ok_st || (!stop_at_truncated && rd.bytes == 0) ||
        !AllZeroBytes(buf.data(), rd.bytes)) {
      return false;
    }
    if (stop_at_truncated && (rd.status == RA::kTruncated || rd.bytes < want)) {
      return true;
    }
    at += rd.bytes;
  }
  return true;
}

void TrackMaxOwner(txn_id_t& dst, const LogRecord& r) {
  if (r.type != LogType::kBeginCheckpoint &&
      r.type != LogType::kEndCheckpoint && r.owner != 0) {
    dst = std::max(dst, r.owner);
  }
}

}  // namespace

struct RecoveryDetail {
  using ReadFd = RecoveryManager::ReadFd;
  using CachedReadFd = RecoveryManager::CachedReadFd;
  static void ClearSegmentFdCache(const RecoveryManager& rm) {
    std::unordered_map<size_t, CachedReadFd> drained;
    std::scoped_lock lock(rm.read_fd_mutex_);
    drained.swap(rm.segment_fds_);
    rm.read_fd_lru_.clear();
  }
  static StatusOr<size_t> FixedLogicalSize(const RecoveryManager& rm, int fd,
                                           size_t seg) {
    const bool allow = rm.TornTailTruncationAllowedForInstance();
    return rm.logger_ != nullptr
               ? rm.logger_->ReadSegmentLogicalSizeFromFd(fd, seg, allow)
               : Logger::SegmentLogicalSizeFromFd(fd, seg, rm.segment_size_,
                                                  true, allow);
  }
  static std::shared_ptr<ReadFd> SegmentFdFor(const RecoveryManager& rm,
                                              lsn_t lsn) {
    const size_t idx = Logger::SegmentIndex(lsn, rm.segment_size_);
    auto lookup = [&]() -> std::shared_ptr<ReadFd> {
      const auto it = rm.segment_fds_.find(idx);
      if (it == rm.segment_fds_.end()) {
        return {};
      }
      rm.read_fd_lru_.splice(rm.read_fd_lru_.end(), rm.read_fd_lru_,
                             it->second.lru_it);
      return it->second.fd;
    };
    {
      std::scoped_lock lock(rm.read_fd_mutex_);
      if (auto hit = lookup()) {
        return hit;
      }
    }
    const int raw = platform::OpenFile(Logger::SegmentPath(rm.log_name_, idx),
                                       {.mode = platform::OpenMode::kReadOnly});
    if (raw < 0) {
      return {};
    }
    std::shared_ptr<ReadFd> fd;
    if (!rm.fixed_size_segments_ || FixedLogicalSize(rm, raw, idx).HasValue()) {
      try {
        fd = std::make_shared<ReadFd>(raw);
      } catch (...) {
        fd.reset();
      }
    }
    if (!fd) {
      platform::CloseFile(raw);
      return {};
    }
    rm.read_fd_open_count_.fetch_add(1, std::memory_order_relaxed);
    std::shared_ptr<ReadFd> evicted;
    std::scoped_lock lock(rm.read_fd_mutex_);
    // An open begun before unlink may finish after cache retirement.
    // The current reader can finish with its own pin, without republishing.
    if (idx < rm.first_retained_segment_) return fd;
    if (auto hit = lookup()) {
      evicted = std::move(fd);
      return hit;
    }
    if (rm.segment_fds_.size() >= RecoveryManager::kMaxCachedReadFds &&
        !rm.read_fd_lru_.empty()) {
      if (const auto vit = rm.segment_fds_.find(rm.read_fd_lru_.front());
          vit != rm.segment_fds_.end()) {
        evicted = std::move(vit->second.fd);
        rm.segment_fds_.erase(vit);
      }
      rm.read_fd_lru_.pop_front();
    }
    try {
      rm.read_fd_lru_.push_back(idx);
      rm.segment_fds_.emplace(
          idx,
          CachedReadFd{.fd = fd, .lru_it = std::prev(rm.read_fd_lru_.end())});
    } catch (...) {
      if (!rm.read_fd_lru_.empty() && rm.read_fd_lru_.back() == idx) {
        rm.read_fd_lru_.pop_back();
      }
    }
    return fd;
  }
  static std::shared_ptr<ReadFd> OpenSegmentOrBase(const RecoveryManager& rm,
                                                   lsn_t lsn, size_t seg_idx,
                                                   bool* unmigrated,
                                                   int64_t* fsz_out) {
    *unmigrated = false;
    auto fd = SegmentFdFor(rm, lsn);
    if (!fd && !rm.fixed_size_segments_ && seg_idx > 0) {
      auto base = SegmentFdFor(rm, 0);
      int64_t bsz = 0;
      if (base && platform::FileSize(base->fd, &bsz) == 0 &&
          std::cmp_greater(bsz, rm.segment_size_) &&
          std::cmp_greater(bsz, lsn)) {
        *unmigrated = true;
        *fsz_out = bsz;
        return base;
      }
    }
    return (fd && platform::FileSize(fd->fd, fsz_out) == 0) ? fd : nullptr;
  }
  static StatusOr<lsn_t> LogStartStatus(const RecoveryManager& rm) {
    RETURN_IF_FAIL(rm.format_status_);
    bool any = false;
    ASSIGN_OR_RETURN(uint64_t, scanned,
                     Logger::FindLowestSegment(rm.log_name_, &any));
    if (!any) {
      return lsn_t{0};
    }
    const auto ss = static_cast<lsn_t>(rm.segment_size_);
    return (scanned != 0 && ss > kMaxLsn / scanned) ? kMaxLsn : scanned * ss;
  }
  static ReadAtResult ReadAtDetailed(
      const RecoveryManager& rm, lsn_t lsn, char* dst, size_t len,
      const Logger* ring_override = nullptr,
      std::optional<lsn_t> logical_end_override = std::nullopt) {
    if (rm.format_status_ != Status::kSuccess) {
      return {.bytes = 0, .status = RA::kUnavailable};
    }
    if (len == 0) {
      return {.bytes = 0, .status = RA::kComplete};
    }
    const Logger* ring = ring_override != nullptr ? ring_override : rm.logger_;
    if (ring != nullptr && ring->TryCopyBuffered(lsn, dst, len)) {
      return {.bytes = len, .status = RA::kComplete};
    }
    if (rm.logger_ != nullptr && len <= kMaxLsn - lsn) {
      const lsn_t end = lsn + len;
      if (end <= rm.logger_->BufferedLSN() &&
          end > rm.logger_->CommittedLSN() && !rm.logger_->Failed() &&
          rm.logger_->WaitForDurable(end) != Status::kSuccess) {
        return {.bytes = 0, .status = RA::kUnavailable};
      }
    }
    lsn_t logical_end = logical_end_override.value_or(kMaxLsn);
    if (!logical_end_override.has_value() && rm.fixed_size_segments_) {
      const auto end = rm.LogEndStatus();
      if (!end.HasValue()) {
        return {.bytes = 0, .status = RA::kUnavailable};
      }
      logical_end = end.Value();
    }
    size_t done = 0;
    while (done < len) {
      if (done > kMaxLsn - lsn) {
        return {.bytes = done, .status = RA::kUnavailable};
      }
      const lsn_t abs = lsn + done;
      if (abs >= logical_end) {
        return {.bytes = done, .status = done == 0 ? RA::kEof : RA::kTruncated};
      }
      const size_t seg_idx = Logger::SegmentIndex(abs, rm.segment_size_);
      bool unmigrated = false;
      int64_t fsz = 0;
      auto fd = OpenSegmentOrBase(rm, abs, seg_idx, &unmigrated, &fsz);
      if (!fd) {
        return {.bytes = done, .status = RA::kUnavailable};
      }
      const auto off =
          static_cast<size_t>(unmigrated ? abs : abs % rm.segment_size_);
      const size_t cap =
          unmigrated ? static_cast<size_t>(static_cast<lsn_t>(fsz) - abs)
                     : rm.segment_size_ - off;
      const auto want = static_cast<size_t>(
          std::min<lsn_t>({len - done, cap, logical_end - abs}));
      const ssize_t nr =
          PreadRetry(fd->fd, dst + done, want, static_cast<int64_t>(off));
      if (nr < 0) {
        return {.bytes = done, .status = RA::kUnavailable};
      }
      const auto got = static_cast<size_t>(nr);
      const bool at_eof = std::cmp_greater_equal(off + got, fsz);
      if (nr == 0) {
        return {.bytes = done,
                .status = !at_eof ? RA::kShort
                                  : (done == 0 ? RA::kEof : RA::kTruncated)};
      }
      done += got;
      if (got < want) {
        if (!at_eof) {
          return {.bytes = done, .status = RA::kShort};
        }
        if (done < len && SegmentFdFor(rm, lsn + done) &&
            Logger::SegmentIndex(lsn + done, rm.segment_size_) != seg_idx) {
          return {.bytes = done, .status = RA::kUnavailable};
        }
        return {.bytes = done, .status = RA::kTruncated};
      }
    }
    return {.bytes = done, .status = RA::kComplete};
  }
  template <class FixedFn, class ZeroFn>
  static std::optional<lsn_t> PreRollPaddingEndWith(const RecoveryManager& rm,
                                                    lsn_t lsn, bool* missing,
                                                    FixedFn&& get_fixed,
                                                    ZeroFn&& all_zero) {
    if (missing != nullptr) {
      *missing = false;
    }
    if (rm.segment_size_ == 0) {
      return std::nullopt;
    }
    const size_t seg = Logger::SegmentIndex(lsn, rm.segment_size_);
    const auto boundary = NextSegBound(seg, rm.segment_size_);
    if (!boundary.has_value()) {
      return std::nullopt;
    }
    if (rm.fixed_size_segments_) {
      const auto logical = get_fixed(seg);
      if (!logical.has_value() || *logical == 0 ||
          lsn % rm.segment_size_ != *logical) {
        return std::nullopt;
      }
    } else if (!all_zero(*boundary)) {
      return std::nullopt;
    }
    if (SegmentFdFor(rm, *boundary) != nullptr) {
      return boundary;
    }
    if (missing != nullptr) {
      bool any = false;
      const auto hi = rm.fixed_size_segments_
                          ? StatusOr<uint64_t>(0)
                          : Logger::FindHighestSegment(rm.log_name_, &any);
      *missing = rm.fixed_size_segments_ || !hi.HasValue() || !any ||
                 hi.Value() != seg;
    }
    return std::nullopt;
  }
  static std::optional<lsn_t> PreRollPaddingEnd(const RecoveryManager& rm,
                                                lsn_t lsn,
                                                bool* missing = nullptr) {
    return PreRollPaddingEndWith(
        rm, lsn, missing,
        [&](size_t seg) -> std::optional<size_t> {
          const auto fd = SegmentFdFor(rm, lsn);
          const auto lsz =
              fd ? FixedLogicalSize(rm, fd->fd, seg) : StatusOr<size_t>(0);
          return (fd && lsz.HasValue()) ? std::optional<size_t>{lsz.Value()}
                                        : std::nullopt;
        },
        [&](lsn_t boundary) {
          return AllZeroSpan(
              [&](lsn_t at, char* dst, size_t n) {
                return ReadAtDetailed(rm, at, dst, n);
              },
              lsn, boundary);
        });
  }

  class BufferedWalReader {
   public:
    static constexpr size_t kMinReadAheadBytes = 4096;
    static constexpr size_t kBackwardTailBytes = size_t{16} << 10;
    static constexpr size_t kBackwardReadAheadBytes = size_t{256} << 10;
    static constexpr size_t kMaxReadAheadBytes = size_t{2} << 20;
    static constexpr size_t kMaxParallelReadAheadTotalBytes = size_t{32} << 20;
    static BufferedWalReader ForForwardScan(const RecoveryManager& rm,
                                            lsn_t first_lsn, lsn_t end_lsn,
                                            const Logger* fallback_logger) {
      const Logger* ring =
          fallback_logger != nullptr ? fallback_logger : rm.logger_;
      const lsn_t dl =
          ring != nullptr ? std::min(end_lsn, ring->CommittedLSN()) : end_lsn;
      const auto bytes =
          dl > first_lsn
              ? static_cast<size_t>(std::clamp<lsn_t>(
                    dl - first_lsn, kMinReadAheadBytes, kMaxReadAheadBytes))
              : kMinReadAheadBytes;
      return {rm, end_lsn, bytes, dl, ring};
    }
    BufferedWalReader(const RecoveryManager& rm, lsn_t logical_end,
                      size_t target_bytes,
                      std::optional<lsn_t> dl_override = std::nullopt,
                      const Logger* ring_logger = nullptr)
        : rm_(rm),
          ring_logger_(ring_logger != nullptr ? ring_logger : rm.logger_),
          logical_end_(logical_end),
          disk_limit_(
              dl_override.has_value()
                  ? std::min(logical_end, *dl_override)
                  : (rm.logger_ != nullptr
                         ? std::min(logical_end, rm.logger_->RingFloorLSN())
                         : logical_end)) {
      try {
        buf_.resize(std::clamp<size_t>(target_bytes, kMinReadAheadBytes,
                                       kMaxReadAheadBytes));
      } catch (const std::bad_alloc&) {
        buf_.resize(kMinReadAheadBytes);
      }
    }
    [[nodiscard]] LR ReadRecord(lsn_t lsn, LogRecord* dst,
                                bool backward = false) {
      if (rm_.format_status_ != Status::kSuccess) {
        return LR::kUnavailable;
      }
      if (lsn < disk_limit_) {
        const bool at_seg_end =
            has_seg_ &&
            Logger::SegmentIndex(lsn, rm_.segment_size_) == seg_idx_ &&
            lsn >= buf_start_ && buf_start_ + buf_len_ >= seg_end_;
        if (!HasBuffered(lsn, 8) && !at_seg_end) {
          const RA st = FillWindow(lsn, backward);
          if (st == RA::kUnavailable || st == RA::kEof) {
            return MapReadErr(st);
          }
          if (st == RA::kShort && !HasBuffered(lsn, 8)) {
            return LR::kCorrupt;
          }
        }
        if (HasBuffered(lsn, 8)) {
          const auto off = static_cast<size_t>(lsn - buf_start_);
          const char* hdr = buf_.data() + off;
          uint32_t len = 0;
          if (!ParseHeader(hdr, &len)) {
            return LR::kCorrupt;
          }
          if (len <= buf_len_ - off) {
            return DeserializeRec(hdr, len, dst);
          }
          if (!backward && len <= buf_.size() && lsn <= seg_end_ &&
              len <= seg_end_ - lsn) {
            const RA st = FillWindow(lsn);
            if (st == RA::kUnavailable) {
              return LR::kUnavailable;
            }
            if (st == RA::kShort && buf_len_ < len) {
              return LR::kCorrupt;
            }
            if (buf_start_ == lsn && buf_len_ >= len) {
              return DeserializeRec(buf_.data(), len, dst);
            }
          }
        }
      }
      return ReadRecFromSpan(
          [this](lsn_t at, char* out, size_t n) {
            return ReadAtDetailed(rm_, at, out, n, ring_logger_, logical_end_);
          },
          lsn, &overflow_buf_, dst);
    }
    [[nodiscard]] std::optional<lsn_t> PreRollPaddingEnd(
        lsn_t lsn, bool* missing = nullptr) {
      if (lsn >= disk_limit_) {
        return RecoveryDetail::PreRollPaddingEnd(rm_, lsn, missing);
      }
      return PreRollPaddingEndWith(
          rm_, lsn, missing,
          [&](size_t seg) -> std::optional<size_t> {
            if (!BindSegment(seg, lsn)) {
              return std::nullopt;
            }
            if (!has_fixed_sz_) {
              const auto lsz = FixedLogicalSize(rm_, fd_->fd, seg);
              if (!lsz.HasValue()) {
                return std::nullopt;
              }
              fixed_sz_ = lsz.Value();
              has_fixed_sz_ = true;
            }
            return fixed_sz_;
          },
          [&](lsn_t boundary) {
            return AllZeroSpan(
                [&](lsn_t at, char* out, size_t n) -> ReadAtResult {
                  if (at < disk_limit_ && at >= buf_start_ &&
                      at < buf_start_ + buf_len_) {
                    const auto off = static_cast<size_t>(at - buf_start_);
                    const size_t k = std::min(n, buf_len_ - off);
                    std::memcpy(out, buf_.data() + off, k);
                    return {.bytes = k, .status = RA::kComplete};
                  }
                  return ReadAtDetailed(rm_, at, out, n, ring_logger_,
                                        logical_end_);
                },
                lsn, boundary);
          });
    }

   private:
    [[nodiscard]] bool HasBuffered(lsn_t lsn, size_t need) const noexcept {
      return lsn >= buf_start_ && lsn <= buf_start_ + buf_len_ &&
             (buf_start_ + buf_len_ - lsn) >= need;
    }
    bool BindSegment(size_t seg_idx, lsn_t lsn) {
      if (has_seg_ && seg_idx_ == seg_idx) {
        return true;
      }
      has_seg_ = false;
      fd_.reset();
      has_fixed_sz_ = false;
      int64_t fsz = 0;
      auto fd = OpenSegmentOrBase(rm_, lsn, seg_idx, &unmigrated_, &fsz);
      if (!fd || fsz < 0) {
        return false;
      }
      has_seg_ = true;
      seg_idx_ = seg_idx;
      fd_ = std::move(fd);
      const lsn_t base = SegBase(seg_idx, rm_.segment_size_);
      seg_end_ = unmigrated_
                     ? std::min(disk_limit_, static_cast<lsn_t>(fsz))
                     : std::min(static_cast<lsn_t>(fsz) <= kMaxLsn - base
                                    ? base + static_cast<lsn_t>(fsz)
                                    : kMaxLsn,
                                ClampedSegBound(seg_idx, rm_.segment_size_,
                                                disk_limit_));
      return true;
    }
    RA FillWindow(lsn_t lsn, bool backward = false) {
      if (rm_.segment_size_ == 0 && backward) {
        buf_len_ = 0;
        return RA::kUnavailable;
      }
      if (lsn >= disk_limit_) {
        buf_start_ = lsn;
        buf_len_ = 0;
        return RA::kEof;
      }
      const size_t seg = Logger::SegmentIndex(lsn, rm_.segment_size_);
      if (!BindSegment(seg, lsn)) {
        buf_len_ = 0;
        return RA::kUnavailable;
      }
      if (lsn >= seg_end_) {
        buf_start_ = lsn;
        buf_len_ = 0;
        return RA::kEof;
      }
      if (backward) {
        const lsn_t base = unmigrated_ ? 0 : SegBase(seg, rm_.segment_size_);
        const auto tail =
            std::min<lsn_t>({seg_end_ - lsn, kBackwardTailBytes, buf_.size()});
        const size_t head = buf_.size() - static_cast<size_t>(tail);
        lsn = lsn - base > head ? lsn - head : base;
      }
      const auto off =
          static_cast<size_t>(unmigrated_ ? lsn : lsn % rm_.segment_size_);
      const auto want =
          static_cast<size_t>(std::min<lsn_t>(buf_.size(), seg_end_ - lsn));
      size_t done = 0;
      while (done < want) {
        const ssize_t nr = PreadRetry(fd_->fd, buf_.data() + done, want - done,
                                      static_cast<int64_t>(off + done));
        if (nr < 0) {
          buf_len_ = 0;
          return RA::kUnavailable;
        }
        if (nr == 0) {
          int64_t cur = 0;
          if (platform::FileSize(fd_->fd, &cur) != 0) {
            buf_len_ = 0;
            return RA::kUnavailable;
          }
          buf_start_ = lsn;
          buf_len_ = done;
          return !std::cmp_greater_equal(off + done, cur)
                     ? RA::kShort
                     : (done == 0 ? RA::kEof : RA::kComplete);
        }
        done += static_cast<size_t>(nr);
      }
      buf_start_ = lsn;
      buf_len_ = done;
      return RA::kComplete;
    }
    const RecoveryManager& rm_;
    const Logger* ring_logger_{nullptr};
    lsn_t logical_end_{0}, disk_limit_{0};
    std::vector<char> buf_;
    std::string overflow_buf_;
    lsn_t buf_start_{0}, seg_end_{0};
    size_t buf_len_{0}, seg_idx_{0}, fixed_sz_{0};
    std::shared_ptr<ReadFd> fd_;
    bool has_seg_{false}, unmigrated_{false}, has_fixed_sz_{false};
  };

  struct ScanOutcome {
    lsn_t end{0};
    SR reason{SR::kReachedSegEnd};
    LR last_read{LR::kComplete};
  };
  template <class Fn>
  static ScanOutcome ScanWalRange(BufferedWalReader& rdr, lsn_t start,
                                  lsn_t limit, LogRecord& rec, Fn&& on_rec) {
    lsn_t off = start;
    while (off < limit) {
      const LR st = rdr.ReadRecord(off, &rec);
      if (st != LR::kComplete) {
        if (st == LR::kUnavailable) {
          return {.end = off, .reason = SR::kUnavailable, .last_read = st};
        }
        bool missing = false;
        if (const auto next = rdr.PreRollPaddingEnd(off, &missing);
            next.has_value()) {
          if (*next <= off) {
            return {
                .end = off, .reason = SR::kDamaged, .last_read = LR::kCorrupt};
          }
          off = *next;
          continue;
        }
        return {.end = off,
                .reason = missing ? SR::kPaddingMissingSucc : SR::kDamaged,
                .last_read = st};
      }
      const size_t sz = rec.Size();
      if (sz == 0 || sz > kMaxLsn - off) {
        return {.end = off, .reason = SR::kDamaged, .last_read = LR::kCorrupt};
      }
      if (!on_rec(off, rec, sz)) {
        return {.end = off,
                .reason = SR::kReachedSegEnd,
                .last_read = LR::kComplete};
      }
      off += static_cast<lsn_t>(sz);
    }
    return {
        .end = off, .reason = SR::kReachedSegEnd, .last_read = LR::kComplete};
  }
  static LR ReadLogDetailed(const RecoveryManager& rm, lsn_t lsn,
                            LogRecord* dst) {
    std::string buf;
    return ReadRecFromSpan(
        [&](lsn_t at, char* out, size_t n) {
          return ReadAtDetailed(rm, at, out, n);
        },
        lsn, &buf, dst);
  }
  static Status ReplayCommittedWalRange(const RecoveryManager& rm, lsn_t from,
                                        lsn_t limit, lsn_t filesize,
                                        const CompactTxnBitmap& committed,
                                        std::optional<BufferedWalReader>* rdr,
                                        lsn_t* end_out = nullptr) {
    if (!rdr->has_value()) {
      const auto b = static_cast<size_t>(
          std::min<lsn_t>(filesize, BufferedWalReader::kMaxReadAheadBytes));
      rdr->emplace(rm, filesize,
                   std::max(b, BufferedWalReader::kMinReadAheadBytes));
    }
    LogRecord rec;
    Status err = Status::kSuccess;
    const ScanOutcome out = ScanWalRange(
        **rdr, from, limit, rec, [&](lsn_t off, LogRecord& r, size_t) {
          if (!committed.Contains(r.owner)) {
            return true;
          }
          err = rm.pm_->ReplayCommittedRecord(off, r);
          return err == Status::kSuccess;
        });
    RETURN_IF_FAIL(err);
    RETURN_IF_FAIL(SegmentStopError(out.reason, out.end));
    if (end_out != nullptr) {
      *end_out = out.end;
    }
    return Status::kSuccess;
  }
  static TD ClassifyTailDamage(const RecoveryManager& rm, lsn_t valid_end,
                               lsn_t on_disk) {
    if (valid_end >= on_disk || rm.fixed_size_segments_) {
      return valid_end >= on_disk ? TD::kNone : TD::kSuspect;
    }
    bool any = false;
    const auto scanned = Logger::FindHighestSegment(rm.log_name_, &any);
    if (!scanned.HasValue() || !any) {
      return TD::kSuspect;
    }
    const uint64_t tail_seg =
        (scanned.Value() == 0 && on_disk > rm.segment_size_)
            ? Logger::SegmentIndex(on_disk - 1, rm.segment_size_)
            : scanned.Value();
    if (Logger::SegmentIndex(valid_end, rm.segment_size_) != tail_seg) {
      return TD::kSuspect;
    }
    if (AllZeroSpan([&](lsn_t at, char* dst,
                        size_t n) { return ReadAtDetailed(rm, at, dst, n); },
                    valid_end, on_disk, true)) {
      const auto se = NextSegBound(
          Logger::SegmentIndex(valid_end, rm.segment_size_), rm.segment_size_);
      return (se.has_value() && on_disk <= *se) ? TD::kZeroTail : TD::kSuspect;
    }
    LogRecord rec;
    if (ReadLogDetailed(rm, valid_end, &rec) != LR::kShort ||
        std::cmp_greater(on_disk - valid_end, Logger::kMaxRecordSize)) {
      return TD::kSuspect;
    }
    // T10517: kShort is only a torn tail if no valid record starts after it.
    const auto n = static_cast<size_t>(on_disk - valid_end);
    std::string tail;
    try {
      tail.assign(n, '\0');
    } catch (...) {
      return TD::kSuspect;
    }
    const ReadAtResult tr = ReadAtDetailed(rm, valid_end, tail.data(), n);
    if (tr.status != RA::kComplete || tr.bytes != n) {
      return TD::kSuspect;
    }
    for (size_t off = 1; off + 4 <= n; ++off) {
      if (HasRecordMagic(tail.data() + off) &&
          rec.Deserialize(tail.data() + off, n - off) > 0) {
        return TD::kSuspect;
      }
    }
    return TD::kTornRecord;
  }
  static DiscardedTailSummary ScanDiscardedTail(const RecoveryManager& rm,
                                                lsn_t valid_end,
                                                lsn_t on_disk) {
    DiscardedTailSummary s;
    CompactTxnBitmap seen;
    std::array<char, 4096> chunk{};
    for (lsn_t cur = valid_end; cur < on_disk;) {
      if (const auto next = PreRollPaddingEnd(rm, cur);
          next.has_value() && *next > cur && *next <= on_disk) {
        cur = *next;
        continue;
      }
      const auto want =
          static_cast<size_t>(std::min<lsn_t>(chunk.size(), on_disk - cur));
      const ReadAtResult rd = ReadAtDetailed(rm, cur, chunk.data(), want);
      bool found = false;
      for (size_t off = 0; off + 4 <= rd.bytes; ++off) {
        LogRecord rec;
        const lsn_t cand = cur + off;
        if (!HasRecordMagic(chunk.data() + off) ||
            ReadLogDetailed(rm, cand, &rec) != LR::kComplete) {
          continue;
        }
        const lsn_t rsz = rec.Size();
        if (rsz == 0 || cand > on_disk - rsz) {
          continue;
        }
        if (s.record_count == 0) {
          s.first_record_lsn = cand;
        }
        s.last_record_end_lsn = cand + rsz;
        ++s.record_count;
        if (rec.type == LogType::kCommit && !seen.Contains(rec.owner)) {
          std::ignore = seen.Insert(rec.owner);
          ++s.committed_txns;
        }
        cur = cand + rsz;
        found = true;
        break;
      }
      if (found) {
        continue;
      }
      if (rd.bytes == want && cur + rd.bytes < on_disk) {
        cur += rd.bytes > 3 ? rd.bytes - 3 : rd.bytes;
        continue;
      }
      const auto ns =
          rm.segment_size_ != 0
              ? NextSegBound(Logger::SegmentIndex(cur, rm.segment_size_),
                             rm.segment_size_)
              : std::nullopt;
      if (cur + rd.bytes >= on_disk || !ns.has_value() || *ns <= cur ||
          *ns >= on_disk) {
        break;
      }
      cur = *ns;
    }
    return s;
  }
  template <class SegRes, class ScanSeg, class OnFinishSeg, class FixupMid>
  static Status RunBatchedSegments(const RecoveryManager& rm, size_t first_seg,
                                   size_t num_segs, size_t batch_segs,
                                   size_t max_workers, lsn_t cap,
                                   lsn_t scan_start, size_t fallback_buf,
                                   std::string_view meta_label,
                                   ScanSeg&& scan_seg, OnFinishSeg&& on_finish,
                                   FixupMid&& fixup_mid) {
    const size_t seg_size = rm.segment_size_;
    std::vector<SegRes> batch;
    lsn_t carry = scan_start;
    bool stop = false;
    for (size_t bstart = 0; bstart < num_segs && !stop; bstart += batch_segs) {
      const size_t bcount = std::min(batch_segs, num_segs - bstart);
      const size_t landing =
          carry < cap ? Logger::SegmentIndex(carry, seg_size) - first_seg
                      : num_segs;
      if (landing >= bstart + bcount) {
        continue;
      }
      const size_t first_live = landing > bstart ? landing - bstart : 0;
      const lsn_t bend =
          ClampedSegBound(first_seg + bstart + bcount - 1, seg_size, cap);
      batch.assign(bcount, SegRes{});
      const size_t workers = std::min(bcount - first_live, max_workers);
      const size_t per_w =
          std::min<size_t>(Logger::kDefaultReadAheadBytes,
                           BufferedWalReader::kMaxParallelReadAheadTotalBytes /
                               std::max<size_t>(1, workers));
      const size_t wbuf =
          workers > 1
              ? static_cast<size_t>(std::min<lsn_t>(cap - scan_start, per_w))
              : fallback_buf;
      auto run_one = [&](size_t w, size_t stride) {
        BufferedWalReader wrdr(rm, cap, wbuf);
        RecoveryMetaCharge meta(meta_label);
        for (size_t i = first_live + w; i < bcount; i += stride) {
          const size_t seg = first_seg + bstart + i;
          const lsn_t nat = SegBase(seg, seg_size);
          scan_seg(wrdr, meta, batch[i],
                   i == first_live ? std::max(nat, carry) : nat,
                   ClampedSegBound(seg, seg_size, cap));
        }
      };
      if (workers > 1) {
        RETURN_IF_FAIL(
            RunParallelTasks(workers, [&](size_t w) { run_one(w, workers); }));
      } else {
        run_one(0, 1);
      }
      for (size_t i = first_live; i < bcount && !stop; ++i) {
        RETURN_IF_FAIL(batch[i].error);
        lsn_t end_off = 0;
        RETURN_IF_FAIL(on_finish(bstart + i, batch[i], &end_off, &stop));
        if (stop || bstart + i + 1 >= num_segs) {
          carry = end_off;
          stop = true;
          break;
        }
        if (end_off <= SegBase(first_seg + bstart + i + 1, seg_size)) {
          carry = end_off;
          continue;
        }
        if (end_off >= bend) {
          carry = end_off;
          break;
        }
        const size_t target =
            Logger::SegmentIndex(end_off, seg_size) - (first_seg + bstart);
        for (size_t skip = i + 1; skip < std::min(target, bcount); ++skip) {
          batch[skip] = SegRes{};
        }
        const size_t tseg = first_seg + bstart + target;
        if (end_off > SegBase(tseg, seg_size)) {
          RETURN_IF_FAIL(fixup_mid(batch[target], tseg, end_off,
                                   ClampedSegBound(tseg, seg_size, cap)));
        }
        carry = end_off;
        i = target - 1;
      }
      batch.clear();
    }
    return Status::kSuccess;
  }
  // Lean proof:
  // lean/TinylambOpt/ResearchProofs/RestartRaces/Goal_Recovery_DestroySummary.lean
  static Status RunPass1(const RecoveryManager& rm, lsn_t scan_start,
                         lsn_t on_disk, size_t single_buf,
                         CompactTxnBitmap* committed, DestroyMap* destroys,
                         RecoveryMetaCharge* destroy_meta, txn_id_t* max_txn,
                         lsn_t* valid_end) {
    const size_t first_seg = Logger::SegmentIndex(scan_start, rm.segment_size_);
    const size_t num_segs =
        Logger::SegmentIndex(on_disk - 1, rm.segment_size_) - first_seg + 1;
    if (num_segs == 1) {
      BufferedWalReader rdr(rm, on_disk, single_buf);
      LogRecord log;
      Status err = Status::kSuccess;
      const auto out = ScanWalRange(
          rdr, scan_start, on_disk, log, [&](lsn_t off, LogRecord& r, size_t) {
            TrackMaxOwner(*max_txn, r);
            if (r.type == LogType::kCommit && r.owner != 0) {
              err = committed->Insert(r.owner);
              return err == Status::kSuccess;
            }
            if (r.type == LogType::kSystemDestroyPage && rm.pm_ != nullptr) {
              UpdateMaxMap(*destroys,
                           DestroyOwnerPageKey{.owner = r.owner, .pid = r.pid},
                           off, destroy_meta, kDestroyEntryBytes);
            }
            return true;
          });
      RETURN_IF_FAIL(err);
      if (out.reason == SR::kUnavailable ||
          out.reason == SR::kPaddingMissingSucc) {
        return SegmentStopError(out.reason, out.end);
      }
      *valid_end = out.end;
      return Status::kSuccess;
    }
    struct Pass1Seg {
      txn_id_t max_txn{0};
      std::vector<txn_id_t> owners;
      DestroyMap destroys;
      lsn_t end_offset{0};
      SR stop_reason{SR::kReachedSegEnd};
      Status error{Status::kSuccess};
    };
    auto scan_seg = [&](BufferedWalReader& rdr, RecoveryMetaCharge& meta,
                        Pass1Seg& out, lsn_t begin, lsn_t seg_end) {
      out = Pass1Seg{};
      LogRecord log;
      try {
        const auto res = ScanWalRange(
            rdr, begin, seg_end, log, [&](lsn_t off, LogRecord& r, size_t) {
              TrackMaxOwner(out.max_txn, r);
              if (r.type == LogType::kCommit && r.owner != 0) {
                const size_t prev = out.owners.capacity();
                ReserveGeometric(out.owners, 1);
                out.owners.push_back(r.owner);
                if (out.owners.capacity() > prev) {
                  meta.Add((out.owners.capacity() - prev) * sizeof(txn_id_t));
                }
              } else if (r.type == LogType::kSystemDestroyPage &&
                         rm.pm_ != nullptr) {
                UpdateMaxMap(
                    out.destroys,
                    DestroyOwnerPageKey{.owner = r.owner, .pid = r.pid}, off);
              }
              return true;
            });
        out.end_offset = res.end;
        out.stop_reason = res.reason;
      } catch (...) {
        out.error = StatusFromCurrentException("recovery pass-1 segment scan");
      }
    };
    std::optional<BufferedWalReader> fixup_rdr;
    *valid_end = on_disk;
    return RunBatchedSegments<Pass1Seg>(
        rm, first_seg, num_segs, 4096, ParallelWorkerCount(num_segs), on_disk,
        scan_start, single_buf, "commit-owners bookkeeping", scan_seg,
        [&](size_t gi, const Pass1Seg& s, lsn_t* end_off,
            bool* stop) -> Status {
          if (s.stop_reason == SR::kUnavailable ||
              s.stop_reason == SR::kPaddingMissingSucc) {
            return SegmentStopError(s.stop_reason, s.end_offset);
          }
          *max_txn = std::max(*max_txn, s.max_txn);
          for (const txn_id_t owner : s.owners) {
            RETURN_IF_FAIL(committed->Insert(owner));
          }
          for (const auto& [k, lsn] : s.destroys) {
            UpdateMaxMap(*destroys, k, lsn, destroy_meta, kDestroyEntryBytes);
          }
          *end_off = s.end_offset;
          if (s.stop_reason == SR::kDamaged || gi + 1 >= num_segs) {
            *valid_end = *end_off;
            *stop = true;
          }
          return Status::kSuccess;
        },
        [&](Pass1Seg& target, size_t, lsn_t off, lsn_t seg_end) -> Status {
          if (!fixup_rdr.has_value()) {
            fixup_rdr.emplace(rm, on_disk, single_buf);
          }
          scan_seg(*fixup_rdr, *destroy_meta, target, off, seg_end);
          return Status::kSuccess;
        });
  }
  static Status RunPass2(const RecoveryManager& rm, lsn_t scan_start,
                         lsn_t filesize, size_t single_buf,
                         const CompactTxnBitmap& committed) {
    const size_t first_seg = Logger::SegmentIndex(scan_start, rm.segment_size_);
    const size_t num_segs =
        Logger::SegmentIndex(filesize - 1, rm.segment_size_) - first_seg + 1;
    const size_t p2_workers =
        num_segs > 1 ? std::min(num_segs, ParallelWorkerCount(num_segs)) : 1;
    std::optional<BufferedWalReader> stream_rdr;
    if (num_segs == 1 || p2_workers <= 1) {
      return ReplayCommittedWalRange(rm, scan_start, filesize, filesize,
                                     committed, &stream_rdr);
    }
    struct Pass2Entry {
      lsn_t lsn{0};
      LogRecord record;
    };
    struct Pass2Seg {
      std::vector<Pass2Entry> entries;
      lsn_t end_offset{0}, stream_from{0};
      bool hit_cap{false};
      SR stop_reason{SR::kReachedSegEnd};
      Status error{Status::kSuccess};
    };
    constexpr size_t kMaxSegBytes = size_t{8} << 20;
    const size_t batch_segs = std::clamp<size_t>(p2_workers * 4, 8, 64);
    return RunBatchedSegments<Pass2Seg>(
        rm, first_seg, num_segs, batch_segs, p2_workers, filesize, scan_start,
        single_buf, "pass2-decoded bookkeeping",
        [&](BufferedWalReader& rdr, RecoveryMetaCharge& meta, Pass2Seg& out,
            lsn_t begin, lsn_t seg_end) {
          LogRecord log;
          size_t seg_bytes = 0;
          try {
            const auto res = ScanWalRange(
                rdr, begin, seg_end, log, [&](lsn_t off, LogRecord& r, size_t) {
                  if (!committed.Contains(r.owner)) {
                    return true;
                  }
                  const size_t eb = sizeof(Pass2Entry) + r.key.capacity() +
                                    r.redo_data.capacity() +
                                    r.undo_data.capacity();
                  if (seg_bytes + eb > kMaxSegBytes && !out.entries.empty()) {
                    out.hit_cap = true;
                    out.stream_from = off;
                    return false;
                  }
                  ReserveGeometric(out.entries, 1);
                  out.entries.push_back(
                      Pass2Entry{.lsn = off, .record = std::move(r)});
                  meta.Add(eb);
                  seg_bytes += eb;
                  return true;
                });
            out.end_offset = res.end;
            out.stop_reason = res.reason;
          } catch (...) {
            out.error =
                StatusFromCurrentException("recovery pass-2 segment decode");
          }
        },
        [&](size_t gi, Pass2Seg& res, lsn_t* end_off, bool*) -> Status {
          for (const Pass2Entry& entry : res.entries) {
            RETURN_IF_FAIL(
                rm.pm_->ReplayCommittedRecord(entry.lsn, entry.record));
          }
          std::vector<Pass2Entry>().swap(res.entries);
          *end_off = res.end_offset;
          if (res.hit_cap) {
            return ReplayCommittedWalRange(
                rm, res.stream_from,
                ClampedSegBound(first_seg + gi, rm.segment_size_, filesize),
                filesize, committed, &stream_rdr, end_off);
          }
          return SegmentStopError(res.stop_reason, *end_off);
        },
        [&](Pass2Seg& target, size_t, lsn_t& off, lsn_t seg_end) -> Status {
          std::vector<Pass2Entry>().swap(target.entries);
          target.hit_cap = false;
          target.stop_reason = SR::kReachedSegEnd;
          target.error = Status::kSuccess;
          RETURN_IF_FAIL(ReplayCommittedWalRange(rm, off, seg_end, filesize,
                                                 committed, &stream_rdr, &off));
          target.end_offset = off;
          return Status::kSuccess;
        });
  }
};

RecoveryManager::RecoveryManager(std::string_view log_path, PageManager* pm,
                                 size_t segment_size)
    : log_name_(log_path), segment_size_(segment_size), pm_(pm) {
  torn_tail_truncation_allowed_ = TornTailTruncationAllowed();
  if (segment_size_ == 0) {
    format_status_ = Err(SC::kInvalidArgument, "WAL segment size must be > 0");
    return;
  }
  const auto fmt = Logger::SegmentFormatAndSize(log_name_);
  if (fmt.HasValue()) {
    fixed_size_segments_ = fmt.Value().first;
    if (fixed_size_segments_ && fmt.Value().second != segment_size_) {
      format_status_ = Err(SC::kCorrupt, "Fixed WAL geometry mismatch");
    }
  } else {
    format_status_ = fmt.GetStatus();
  }
}

RecoveryManager::ReadFd::~ReadFd() {
  if (fd >= 0) {
    platform::CloseFile(fd);
    fd = -1;
  }
}

RecoveryManager::~RecoveryManager() {
  RecoveryDetail::ClearSegmentFdCache(*this);
}

void RecoveryManager::RetireReadSegments(lsn_t retained) {
  std::array<std::shared_ptr<ReadFd>, kMaxCachedReadFds> retired;
  size_t count = 0;
  std::scoped_lock lock(read_fd_mutex_);
  first_retained_segment_ = std::max(
      first_retained_segment_, Logger::SegmentIndex(retained, segment_size_));
  for (auto it = segment_fds_.begin(); it != segment_fds_.end();) {
    if (it->first >= first_retained_segment_) {
      ++it;
      continue;
    }
    read_fd_lru_.erase(it->second.lru_it);
    retired[count++] = std::move(it->second.fd);
    it = segment_fds_.erase(it);
  }
  // Destruction after unlocking leaves active readers' shared pins intact.
}

size_t RecoveryManager::CachedReadFdCountForTest() const {
  std::scoped_lock lock(read_fd_mutex_);
  return segment_fds_.size();
}

lsn_t RecoveryManager::LogStart() const {
  const auto st = RecoveryDetail::LogStartStatus(*this);
  return st.HasValue() ? st.Value() : 0;
}

StatusOr<lsn_t> RecoveryManager::LogEnd() const { return LogEndStatus(); }

StatusOr<lsn_t> RecoveryManager::LogEndStatus() const {
  RETURN_IF_FAIL(format_status_);
  if (fixed_size_segments_ && logger_ != nullptr) {
    return logger_->CommittedLSN();
  }
  bool any = false;
  ASSIGN_OR_RETURN(uint64_t, highest,
                   Logger::FindHighestSegment(log_name_, &any));
  if (!any) {
    return lsn_t{0};
  }
  const auto ss = static_cast<lsn_t>(segment_size_);
  if (highest != 0 && ss > kMaxLsn / highest) {
    return Err(SC::kIOError, "WAL end LSN overflows");
  }
  const lsn_t base = static_cast<lsn_t>(highest) * ss;
  ASSIGN_OR_RETURN(
      size_t, size,
      Logger::SegmentLogicalSize(log_name_, highest, segment_size_,
                                 TornTailTruncationAllowedForInstance()));
  if (size > kMaxLsn - base) {
    return Err(SC::kIOError, "WAL end LSN overflows");
  }
  return base + size;
}

bool RecoveryManager::ReadLog(lsn_t lsn, LogRecord* dst) const {
  return RecoveryDetail::ReadLogDetailed(*this, lsn, dst) == LR::kComplete;
}

uint8_t RecoveryManager::DebugReadStatusFor(lsn_t lsn) const {
  LogRecord scratch;
  return static_cast<uint8_t>(
      RecoveryDetail::ReadLogDetailed(*this, lsn, &scratch));
}

Step RecoveryManager::ReadWalRecordForward(lsn_t lsn, LogRecord* dst,
                                           lsn_t* next_lsn_out) const {
  const LR st = RecoveryDetail::ReadLogDetailed(*this, lsn, dst);
  if (st == LR::kComplete) {
    if (next_lsn_out != nullptr) {
      *next_lsn_out = lsn + dst->Size();
    }
    return Step::kRecord;
  }
  if (const auto next = RecoveryDetail::PreRollPaddingEnd(*this, lsn);
      next.has_value()) {
    if (next_lsn_out != nullptr) {
      *next_lsn_out = *next;
    }
    return Step::kPaddingSkip;
  }
  return StepForReadErr(st);
}

Step RecoveryManager::WalkWalRecordsForward(
    lsn_t first_lsn, lsn_t end_lsn,
    const std::function<void(lsn_t, LogRecord&, size_t)>& on_record,
    lsn_t* failed_lsn_out, const Logger* fallback_logger) const {
  if (first_lsn >= end_lsn) {
    return Step::kRecord;
  }
  try {
    auto rdr = RecoveryDetail::BufferedWalReader::ForForwardScan(
        *this, first_lsn, end_lsn, fallback_logger);
    LogRecord rec;
    const auto out = RecoveryDetail::ScanWalRange(
        rdr, first_lsn, end_lsn, rec, [&](lsn_t cur, LogRecord& r, size_t sz) {
          on_record(cur, r, sz);
          return true;
        });
    return out.reason == SR::kReachedSegEnd
               ? Step::kRecord
               : FailScan(StepForReadErr(out.last_read), out.end,
                          failed_lsn_out);
  } catch (const std::exception&) {
    return FailScan(Step::kUnavailable, first_lsn, failed_lsn_out);
  }
}

Step RecoveryManager::ReadWalRecordsAtLsns(
    std::span<const lsn_t> lsns, lsn_t end_lsn,
    const std::function<bool(lsn_t, LogRecord&, size_t)>& on_record,
    lsn_t* failed_lsn_out, const Logger* fallback_logger) const {
  if (lsns.empty()) {
    return Step::kRecord;
  }
  lsn_t cur = lsns.front();
  if (cur >= end_lsn) {
    return FailScan(Step::kCorrupt, cur, failed_lsn_out);
  }
  try {
    auto rdr = RecoveryDetail::BufferedWalReader::ForForwardScan(
        *this, cur, end_lsn, fallback_logger);
    LogRecord rec;
    lsn_t min_next = 0;
    for (const lsn_t target : lsns) {
      cur = target;
      if (cur >= end_lsn || cur < min_next) {
        return FailScan(Step::kCorrupt, cur, failed_lsn_out);
      }
      const LR st = rdr.ReadRecord(cur, &rec);
      if (st != LR::kComplete) {
        return FailScan(StepForReadErr(st), cur, failed_lsn_out);
      }
      const size_t sz = rec.Size();
      if (sz == 0 || sz > end_lsn - cur) {
        return FailScan(Step::kCorrupt, cur, failed_lsn_out);
      }
      if (!on_record(cur, rec, sz)) {
        return Step::kRecord;
      }
      min_next = cur + sz;
    }
    return Step::kRecord;
  } catch (const std::exception&) {
    return FailScan(Step::kUnavailable, cur, failed_lsn_out);
  }
}

void RecoveryManager::WalkWalRecordsBackward(
    lsn_t start_lsn,
    const std::function<std::optional<lsn_t>(lsn_t, LogRecord&, size_t)>&
        on_record,
    const Logger* fallback_logger) const {
  try {
    using Rdr = RecoveryDetail::BufferedWalReader;
    const Logger* ring = fallback_logger != nullptr ? fallback_logger : logger_;
    const lsn_t dl = ring != nullptr ? ring->CommittedLSN() : kMaxLsn;
    const auto bytes = static_cast<size_t>(
        std::min<lsn_t>(
            start_lsn, Rdr::kBackwardReadAheadBytes - Rdr::kBackwardTailBytes) +
        Rdr::kBackwardTailBytes);
    Rdr rdr(*this, kMaxLsn, bytes, dl, ring);
    LogRecord rec;
    for (lsn_t cur = start_lsn;;) {
      if (rdr.ReadRecord(cur, &rec, true) != LR::kComplete) {
        return;
      }
      const size_t sz = rec.Size();
      const auto next = sz != 0 ? on_record(cur, rec, sz) : std::nullopt;
      if (!next.has_value()) {
        return;
      }
      cur = *next;
    }
  } catch (const std::exception&) {
    return;
  }
}

StatusOr<lsn_t> RecoveryManager::ValidLogEnd(lsn_t from) const {
  ASSIGN_OR_RETURN(lsn_t, filesize, LogEndStatus());
  ASSIGN_OR_RETURN(lsn_t, log_start, RecoveryDetail::LogStartStatus(*this));
  const lsn_t offset = std::max(from, log_start);
  if (offset >= filesize) {
    return offset;
  }
  const auto bytes = static_cast<size_t>(
      std::min<lsn_t>(filesize - offset,
                      RecoveryDetail::BufferedWalReader::kMaxReadAheadBytes));
  RecoveryDetail::BufferedWalReader rdr(*this, filesize, bytes);
  LogRecord log;
  const auto out = RecoveryDetail::ScanWalRange(
      rdr, offset, filesize, log,
      [](lsn_t, LogRecord&, size_t) { return true; });
  if (out.reason == SR::kUnavailable || out.reason == SR::kPaddingMissingSucc) {
    return SegmentStopError(out.reason, out.end);
  }
  return out.end;
}

Status RecoveryManager::RecoverFrom(lsn_t checkpoint_lsn,
                                    TransactionManager* tm) {
  using RD = RecoveryDetail;
  using Rdr = RD::BufferedWalReader;
  try {
    RETURN_IF_FAIL(format_status_);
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
        return Err(SC::kCorrupt,
                   "checkpoint exists but WAL is empty: " + log_name_);
      }
      if (recovery_logger != nullptr) {
        recovery_logger->ConfirmRecoveryEnd(0);
        RETURN_IF_FAIL(recovery_logger->EnsureLegacyMigrated());
      }
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(lsn_t, log_start, RD::LogStartStatus(*this));
    lsn_t anchor = checkpoint_lsn;
    if (ckpt_loaded) {
      anchor =
          anchor == 0 ? ckpt_replay_lsn : std::min(anchor, ckpt_replay_lsn);
    }
    if ((anchor == 0 && log_start > 0) || anchor < log_start ||
        anchor > on_disk) {
      return Err(SC::kCorrupt, "checkpoint LSN out of available WAL bounds");
    }
    const lsn_t scan_start = std::max(anchor, log_start);
    recovery_anchor_lsn_ = scan_start;
    CompactTxnBitmap committed_txns;
    RecoveryMetaCharge destroy_meta{"destroy-floor bookkeeping"};
    DestroyMap global_destroy_max;
    txn_id_t max_seen_txn = pm_ != nullptr ? pm_->MaxCommittedTxnId() : 0;
    lsn_t valid_end = scan_start;
    const auto single_buf =
        scan_start < on_disk
            ? static_cast<size_t>(std::min<lsn_t>(on_disk - scan_start,
                                                  Rdr::kMaxReadAheadBytes))
            : Rdr::kMinReadAheadBytes;
    if (scan_start < on_disk) {
      RETURN_IF_FAIL(RD::RunPass1(*this, scan_start, on_disk, single_buf,
                                  &committed_txns, &global_destroy_max,
                                  &destroy_meta, &max_seen_txn, &valid_end));
    }
    if (valid_end < on_disk) {
      if (!TornTailTruncationAllowedForInstance() &&
          RD::ClassifyTailDamage(*this, valid_end, on_disk) == TD::kSuspect) {
        return Err(SC::kCorrupt, "WAL corruption at offset " +
                                     std::to_string(valid_end) + " of " +
                                     log_name_);
      }
      if (recovery_logger == nullptr) {
        return Err(SC::kCorrupt,
                   "WAL tail requires truncation without logger: " + log_name_);
      }
      if (TornTailTruncationAllowedForInstance()) {
        const DiscardedTailSummary loss =
            RD::ScanDiscardedTail(*this, valid_end, on_disk);
        LOG(WARN) << "Truncating torn WAL tail (--force): discarded "
                  << (on_disk - valid_end) << " bytes [" << valid_end << ".."
                  << on_disk << "), dropped " << loss.record_count
                  << " records (LSN "
                  << (loss.record_count > 0 ? loss.first_record_lsn : valid_end)
                  << ".."
                  << (loss.record_count > 0 ? loss.last_record_end_lsn
                                            : on_disk)
                  << ") including " << loss.committed_txns
                  << " committed transactions";
      }
      LOG(WARN) << "Truncating torn WAL tail: " << on_disk << " -> "
                << valid_end;
      RETURN_IF_FAIL(recovery_logger->TruncateTo(valid_end));
      RD::ClearSegmentFdCache(*this);
      ASSIGN_OR_RETURN(lsn_t, trunc_end, LogEndStatus());
      if (trunc_end != valid_end) {
        return Err(SC::kIOError, "WAL truncation end mismatch: expected " +
                                     std::to_string(valid_end) + ", got " +
                                     std::to_string(trunc_end));
      }
      on_disk = trunc_end;
      recovery_torn_tail_truncated_ = true;
    } else if (recovery_logger != nullptr &&
               recovery_logger->ConfirmRecoveryEnd(valid_end)) {
      recovery_torn_tail_truncated_ = true;
    }
    const lsn_t filesize = std::min(on_disk, valid_end);
    if (max_seen_txn == std::numeric_limits<txn_id_t>::max()) {
      return Err(SC::kCorrupt, "WAL transaction id exhausted");
    }
    if (tm != nullptr) {
      tm->SeedNextTransactionId(max_seen_txn + 1);
    }
    if (pm_ != nullptr) {
      if (!global_destroy_max.empty()) {
        std::unordered_map<page_id_t, lsn_t> floors;
        constexpr size_t kFloorBytes =
            sizeof(decltype(floors)::value_type) + (2 * sizeof(void*));
        try {
          for (const auto& [key, lsn] : global_destroy_max) {
            if (committed_txns.Contains(key.owner)) {
              UpdateMaxMap(floors, key.pid, lsn, &destroy_meta, kFloorBytes);
            }
          }
        } catch (...) {
          return StatusFromCurrentException("recovery destroy floor build");
        }
        pm_->SetRecoveryDestroyFloorLsns(std::move(floors));
      }
      DestroyMap().swap(global_destroy_max);
      struct FloorReset {  // NOLINT(cppcoreguidelines-special-member-functions)
        PageManager* pm;
        ~FloorReset() {
          pm->ClearRecoveryDestroyFloorLsns();
          pm->GetOutOfLineStore().DiscardRecoveryStaging();
        }
      } floor_guard{pm_};
      if (scan_start < filesize) {
        RETURN_IF_FAIL(RD::RunPass2(*this, scan_start, filesize, single_buf,
                                    committed_txns));
      }
    }
    if (recovery_logger != nullptr) {
      RETURN_IF_FAIL(recovery_logger->EnsureLegacyMigrated());
      RD::ClearSegmentFdCache(*this);
    }
    return Status::kSuccess;
  } catch (...) {
    return StatusFromCurrentException("recovery");
  }
}

}  // namespace tinylamb
