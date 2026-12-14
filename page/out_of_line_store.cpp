/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "page/out_of_line_store.hpp"

#include <fcntl.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <random>
#include <utility>

#include "common/crc32c.hpp"
#include "common/log_message.hpp"
#include "common/platform/file_io.hpp"
#include "common/serdes.hpp"

namespace tinylamb {
namespace {

void AppendU32(std::string* dst, uint32_t v) {
  const auto bytes = std::bit_cast<std::array<char, sizeof(v)>>(v);
  dst->append(bytes.data(), bytes.size());
}

void AppendU64(std::string* dst, uint64_t v) {
  const auto bytes = std::bit_cast<std::array<char, sizeof(v)>>(v);
  dst->append(bytes.data(), bytes.size());
}

bool ReadU32(std::string_view* src, uint32_t* out) noexcept {
  if (src->size() < sizeof(uint32_t)) {
    return false;
  }
  std::memcpy(out, src->data(), sizeof(uint32_t));
  src->remove_prefix(sizeof(uint32_t));
  return true;
}

bool ReadU64(std::string_view* src, uint64_t* out) noexcept {
  if (src->size() < sizeof(uint64_t)) {
    return false;
  }
  std::memcpy(out, src->data(), sizeof(uint64_t));
  src->remove_prefix(sizeof(uint64_t));
  return true;
}

Status WriteAllAt(int fd, const void* buf, size_t len, uint64_t offset) {
  const auto* p = static_cast<const char*>(buf);
  size_t written = 0;
  while (written < len) {
    const ssize_t rc = platform::Pwrite(fd, p + written, len - written,
                                        static_cast<int64_t>(offset + written));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == ENOSPC) {
        return StatusError(StatusCode::kIOError,
                           "no space left on device writing blob segment");
      }
      return StatusError(StatusCode::kIOError, "pwrite failed on blob segment");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kIOError, "short pwrite on blob segment");
    }
    written += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

Status ReadAllAt(int fd, void* buf, size_t len, uint64_t offset) {
  auto* p = static_cast<char*>(buf);
  size_t read_bytes = 0;
  while (read_bytes < len) {
    const ssize_t rc =
        platform::Pread(fd, p + read_bytes, len - read_bytes,
                        static_cast<int64_t>(offset + read_bytes));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      return StatusError(StatusCode::kIOError, "pread failed on blob segment");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "unexpected EOF reading blob segment frame");
    }
    read_bytes += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

void SubSaturating(std::atomic<uint64_t>& counter, uint64_t delta) noexcept {
  if (delta == 0) {
    return;
  }
  uint64_t cur = counter.load(std::memory_order_acquire);
  while (cur > 0) {
    const uint64_t next = cur > delta ? cur - delta : 0;
    if (counter.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                      std::memory_order_acquire)) {
      break;
    }
  }
}

Status WriteSpillAllAt(int fd, const void* buf, size_t len, uint64_t offset) {
  const auto* p = static_cast<const char*>(buf);
  size_t written = 0;
  while (written < len) {
    const ssize_t rc = platform::Pwrite(fd, p + written, len - written,
                                        static_cast<int64_t>(offset + written));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == ENOSPC) {
        return StatusError(
            StatusCode::kNoSpace,
            "no space left on device writing pending out-of-line spill file");
      }
      return StatusError(StatusCode::kIOError,
                         "pwrite failed on pending out-of-line spill file");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kIOError,
                         "short pwrite on pending out-of-line spill file");
    }
    written += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

Status ReadSpillAllAt(int fd, void* buf, size_t len, uint64_t offset) {
  if (len == 0) {
    return Status::kSuccess;
  }
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(
        StatusCode::kIOError,
        "injected spill I/O failure reading pending out-of-line value");
  }
  auto* p = static_cast<char*>(buf);
  size_t read_bytes = 0;
  while (read_bytes < len) {
    const ssize_t rc =
        platform::Pread(fd, p + read_bytes, len - read_bytes,
                        static_cast<int64_t>(offset + read_bytes));
    if (rc < 0) {
      if (errno == EINTR) {
        continue;
      }
      return StatusError(StatusCode::kIOError,
                         "pread failed on pending out-of-line spill file");
    }
    if (rc == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "unexpected EOF reading pending out-of-line spill");
    }
    read_bytes += static_cast<size_t>(rc);
  }
  return Status::kSuccess;
}

int OpenBlobReadOnly(const std::string& path) {
  platform::OpenFlags flags;
  flags.mode = platform::OpenMode::kReadOnly;
  return platform::OpenFile(path, flags);
}

int OpenBlobReadWriteCreate(const std::string& path) {
  platform::OpenFlags flags;
  flags.mode = platform::OpenMode::kReadWrite;
  flags.create = true;
  return platform::OpenFile(path, flags);
}

struct ScopedFd {
  int fd{-1};
  explicit ScopedFd(int f) : fd(f) {}
  ~ScopedFd() {
    if (fd >= 0) {
      platform::CloseFile(fd);
    }
  }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ScopedFd(ScopedFd&&) = delete;
  ScopedFd& operator=(ScopedFd&&) = delete;
};

struct DeferredUnlinkRegistry {
  std::mutex mu;
  std::unordered_map<const OutOfLineStore*, std::unordered_set<uint64_t>>
      pending;
};

DeferredUnlinkRegistry& GetDeferredUnlinkRegistry() {
  // Stores with static storage duration can still unlink during shutdown.
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* registry = new DeferredUnlinkRegistry();
  return *registry;
}

template <typename SegmentMap>
auto& GetOrInitSegmentMeta(SegmentMap& map, uint64_t seg_id) {
  auto [it, inserted] = map.try_emplace(seg_id);
  if (inserted || it->second.segment_id == 0) {
    it->second.segment_id = seg_id;
  }
  return it->second;
}

}  // namespace

struct OutOfLineStore::CachedSegmentFd {
  int fd{-1};
  bool writable{false};

  CachedSegmentFd(int f, bool w) noexcept : fd(f), writable(w) {}
  CachedSegmentFd(const CachedSegmentFd&) = delete;
  CachedSegmentFd& operator=(const CachedSegmentFd&) = delete;
  CachedSegmentFd(CachedSegmentFd&&) = delete;
  CachedSegmentFd& operator=(CachedSegmentFd&&) = delete;
  ~CachedSegmentFd() {
    if (fd >= 0) {
      platform::CloseFile(fd);
    }
  }
};

struct OutOfLineStore::PendingSpillFile {
  int fd{-1};
  uint64_t next_offset{0};
  size_t reserved_temp_bytes{0};
  uint64_t active_spill_bytes{0};
  std::shared_ptr<std::atomic<uint64_t>> store_pending_spill_bytes;

  PendingSpillFile() = default;
  PendingSpillFile(int f,
                   std::shared_ptr<std::atomic<uint64_t>> counter) noexcept
      : fd(f), store_pending_spill_bytes(std::move(counter)) {}
  PendingSpillFile(const PendingSpillFile&) = delete;
  PendingSpillFile& operator=(const PendingSpillFile&) = delete;
  PendingSpillFile(PendingSpillFile&&) = delete;
  PendingSpillFile& operator=(PendingSpillFile&&) = delete;
  ~PendingSpillFile() {
    if (fd >= 0) {
      platform::ReleaseFile(fd);
      fd = -1;
    }
    if (reserved_temp_bytes > 0) {
      ProcessMemoryBudget::Global().ReleaseTempBytes(reserved_temp_bytes);
      reserved_temp_bytes = 0;
    }
    if (store_pending_spill_bytes != nullptr && active_spill_bytes > 0) {
      SubSaturating(*store_pending_spill_bytes, active_spill_bytes);
      active_spill_bytes = 0;
    }
  }

  std::mutex append_mu;
  Status Append(std::string_view data, uint64_t* out_offset) {
    std::scoped_lock lock(append_mu);
    if (fd < 0) {
      return StatusError(StatusCode::kIOError,
                         "pending out-of-line spill file is not open");
    }
    if (data.empty()) {
      *out_offset = next_offset;
      return Status::kSuccess;
    }
    auto& budget = ProcessMemoryBudget::Global();
    const size_t temp_limit = budget.TempLimitBytes();
    if (!budget.TryReserveTempBytes(data.size(), temp_limit)) {
      return StatusError(StatusCode::kNoSpace,
                         "temporary spill disk limit exceeded for pending "
                         "out-of-line value");
    }
    const uint64_t write_offset = next_offset;
    constexpr size_t kSliceBytes = size_t{64} * 1024;
    size_t pos = 0;
    while (pos < data.size()) {
      if (budget.ConsumeInjectedSpillIoFailure()) {
        budget.ReleaseTempBytes(data.size());
        return StatusError(
            StatusCode::kIOError,
            "injected spill I/O failure writing pending out-of-line value");
      }
      const size_t n = std::min<size_t>(kSliceBytes, data.size() - pos);
      const Status ws =
          WriteSpillAllAt(fd, data.data() + pos, n, write_offset + pos);
      if (ws != Status::kSuccess) {
        budget.ReleaseTempBytes(data.size());
        return ws;
      }
      pos += n;
    }
    next_offset += data.size();
    reserved_temp_bytes += data.size();
    active_spill_bytes += data.size();
    if (store_pending_spill_bytes != nullptr) {
      store_pending_spill_bytes->fetch_add(data.size(),
                                           std::memory_order_relaxed);
    }
    budget.RecordSpillBytes(data.size());
    *out_offset = write_offset;
    return Status::kSuccess;
  }
};

StatusOr<std::shared_ptr<OutOfLineStore::PendingSpillFile>>
OutOfLineStore::OpenPendingSpillFile() const {
  if (ProcessMemoryBudget::Global().ConsumeInjectedSpillIoFailure()) {
    return StatusError(
        StatusCode::kIOError,
        "injected spill I/O failure opening pending out-of-line spill file");
  }
  const int fd = platform::OpenUnlinkedTempFile(
      ProcessMemoryBudget::ResolveTempDirectory());
  if (fd < 0) {
    if (errno == ENOSPC) {
      return StatusError(
          StatusCode::kNoSpace,
          "no space left on device creating pending out-of-line spill file");
    }
    return StatusError(StatusCode::kIOError,
                       "failed to create pending out-of-line spill file");
  }
  return std::make_shared<PendingSpillFile>(fd, pending_spill_bytes_);
}

OutOfLineStore::OutOfLineStore(std::string db_name)
    : db_name_(std::move(db_name)) {}

OutOfLineStore::~OutOfLineStore() {
  ClearFdCache();
  auto& reg = GetDeferredUnlinkRegistry();
  std::scoped_lock lock(reg.mu);
  reg.pending.erase(this);
}

void OutOfLineStore::SetMaxCachedSegmentFds(size_t max_fds) {
  max_cached_fds_.store(max_fds, std::memory_order_relaxed);
  std::vector<std::shared_ptr<CachedSegmentFd>> evicted;
  {
    std::scoped_lock lock(fd_cache_mu_);
    while (fd_cache_.size() > max_fds && !fd_lru_.empty()) {
      const uint64_t victim = fd_lru_.back();
      fd_lru_.pop_back();
      if (const auto it = fd_cache_.find(victim); it != fd_cache_.end()) {
        evicted.push_back(std::move(it->second.handle));
        fd_cache_.erase(it);
      }
    }
  }
}

size_t OutOfLineStore::CachedSegmentFdCount() const {
  std::scoped_lock lock(fd_cache_mu_);
  return fd_cache_.size();
}

StatusOr<std::shared_ptr<OutOfLineStore::CachedSegmentFd>>
OutOfLineStore::GetOrOpenSegmentFd(uint64_t segment_id, bool writable) const {
  {
    std::scoped_lock lock(fd_cache_mu_);
    if (const auto it = fd_cache_.find(segment_id); it != fd_cache_.end()) {
      if (!writable || it->second.handle->writable) {
        fd_lru_.splice(fd_lru_.begin(), fd_lru_, it->second.lru_it);
        fd_cache_hits_.fetch_add(1, std::memory_order_relaxed);
        return it->second.handle;
      }
    }
  }

  const std::string path = SegmentPath(segment_id);
  const int fd =
      writable ? OpenBlobReadWriteCreate(path) : OpenBlobReadOnly(path);
  if (fd < 0) {
    if (writable) {
      return StatusError(StatusCode::kIOError,
                         "failed to open blob segment for append: " + path);
    }
    return StatusError(StatusCode::kCorrupt,
                       "missing blob segment file: " + path);
  }
  fd_cache_misses_.fetch_add(1, std::memory_order_relaxed);
  auto fresh = std::make_shared<CachedSegmentFd>(fd, writable);

  std::vector<std::shared_ptr<CachedSegmentFd>> dropped;
  std::shared_ptr<CachedSegmentFd> result = fresh;
  {
    std::scoped_lock lock(fd_cache_mu_);
    const size_t cap = max_cached_fds_.load(std::memory_order_relaxed);
    if (const auto it = fd_cache_.find(segment_id); it != fd_cache_.end()) {
      if (!writable || it->second.handle->writable) {
        fd_lru_.splice(fd_lru_.begin(), fd_lru_, it->second.lru_it);
        result = it->second.handle;
        dropped.push_back(std::move(fresh));
      } else {
        dropped.push_back(std::move(it->second.handle));
        it->second.handle = fresh;
        fd_lru_.splice(fd_lru_.begin(), fd_lru_, it->second.lru_it);
      }
    } else if (cap > 0) {
      fd_lru_.push_front(segment_id);
      fd_cache_.emplace(segment_id, FdCacheEntry{fresh, fd_lru_.begin()});
      while (fd_cache_.size() > cap && !fd_lru_.empty()) {
        const uint64_t victim = fd_lru_.back();
        fd_lru_.pop_back();
        if (const auto vit = fd_cache_.find(victim); vit != fd_cache_.end()) {
          dropped.push_back(std::move(vit->second.handle));
          fd_cache_.erase(vit);
        }
      }
    }
  }
  return result;
}

void OutOfLineStore::InvalidateSegmentFd(uint64_t segment_id) const noexcept {
  std::shared_ptr<CachedSegmentFd> dropped;
  {
    std::scoped_lock lock(fd_cache_mu_);
    if (const auto it = fd_cache_.find(segment_id); it != fd_cache_.end()) {
      fd_lru_.erase(it->second.lru_it);
      dropped = std::move(it->second.handle);
      fd_cache_.erase(it);
    }
  }
}

void OutOfLineStore::ClearFdCache() const noexcept {
  std::vector<std::shared_ptr<CachedSegmentFd>> dropped;
  {
    std::scoped_lock lock(fd_cache_mu_);
    dropped.reserve(fd_cache_.size());
    for (auto& [sid, entry] : fd_cache_) {
      dropped.push_back(std::move(entry.handle));
    }
    fd_cache_.clear();
    fd_lru_.clear();
  }
}

Status OutOfLineStore::SyncParentDirectory() const {
  const std::filesystem::path db_path(db_name_);
  const std::filesystem::path parent_dir = db_path.has_parent_path()
                                               ? db_path.parent_path()
                                               : std::filesystem::path(".");
  if (platform::SyncDirectory(parent_dir) != 0) {
    return StatusError(StatusCode::kIOError,
                       "failed to fsync parent directory for blob segments: " +
                           parent_dir.string());
  }
  dir_sync_count_.fetch_add(1, std::memory_order_relaxed);
  return Status::kSuccess;
}

std::string OutOfLineStore::SegmentPath(uint64_t segment_id) const {
  return db_name_ + ".blob." + std::to_string(segment_id);
}

uint32_t OutOfLineStore::EffectiveChunkSize(size_t max_wal_payload) const {
  const uint32_t target = std::max<uint32_t>(
      256, chunk_target_bytes_.load(std::memory_order_relaxed));
  // Reserve 1 KiB headroom for WAL record header + key + CRC.
  const size_t safe_wal =
      max_wal_payload > 1024 ? (max_wal_payload - 1024) : 256;
  const size_t clamped = std::min<size_t>(target, safe_wal);
  return static_cast<uint32_t>(std::max<size_t>(256, clamped));
}

OutOfLineValueId OutOfLineStore::GenerateUniqueIdLocked() {
  thread_local std::mt19937_64 rng([] {
    std::random_device rd;
    std::seed_seq seq{rd(), rd(), rd(), rd()};
    return std::mt19937_64(seq);
  }());
  for (;;) {
    OutOfLineValueId id;
    const uint64_t lo = rng();
    const uint64_t hi = rng();
    std::memcpy(id.bytes.data(), &lo, sizeof(lo));
    std::memcpy(id.bytes.data() + sizeof(lo), &hi, sizeof(hi));
    if (id.IsZero()) {
      continue;
    }
    if (committed_disk_.contains(id) || committed_mem_.contains(id)) {
      continue;
    }
    bool pending_collision = false;
    for (const auto& [tid, tmap] : pending_by_txn_) {
      if (tmap.contains(id)) {
        pending_collision = true;
        break;
      }
    }
    if (!pending_collision) {
      return id;
    }
  }
}

StatusOr<OutOfLineValueId> OutOfLineStore::StagePendingValue(
    txn_id_t txn_id, std::string_view payload, uint32_t chunk_size,
    uint32_t* out_chunk_count, uint32_t* out_whole_crc32c) {
  if (payload.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "empty values must stay inline");
  }
  if (chunk_size == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "out-of-line chunk size must be positive");
  }
  const auto chunk_count =
      static_cast<uint32_t>((payload.size() + chunk_size - 1) / chunk_size);
  const uint32_t whole_crc = Crc32cOf(payload.data(), payload.size());
  MemValueEntry entry;
  entry.total_length = payload.size();
  entry.chunk_size = chunk_size;
  entry.chunk_count = chunk_count;
  entry.whole_crc32c = whole_crc;
  entry.chunks.reserve(chunk_count);

  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool keep_resident =
      !force_spill && entry.tx_charge.TryAddWithReclaim(payload.size());

  if (keep_resident) {
    size_t pos = 0;
    for (uint32_t i = 0; i < chunk_count; ++i) {
      const size_t n = std::min<size_t>(chunk_size, payload.size() - pos);
      MemChunk chunk;
      chunk.data.assign(payload.data() + pos, n);
      chunk.length = static_cast<uint32_t>(n);
      chunk.crc32c = Crc32cOf(chunk.data.data(), chunk.data.size());
      entry.chunks.push_back(std::move(chunk));
      pos += n;
    }
  } else {
    std::shared_ptr<PendingSpillFile> spill_file;
    {
      std::scoped_lock lock(dir_mu_);
      if (const auto it = pending_spill_by_txn_.find(txn_id);
          it != pending_spill_by_txn_.end()) {
        spill_file = it->second;
      }
    }
    if (spill_file == nullptr) {
      ASSIGN_OR_RETURN(std::shared_ptr<PendingSpillFile>, opened,
                       OpenPendingSpillFile());
      std::scoped_lock lock(dir_mu_);
      auto [it, inserted] =
          pending_spill_by_txn_.emplace(txn_id, std::move(opened));
      spill_file = it->second;
    }
    uint64_t base_offset = 0;
    RETURN_IF_FAIL(spill_file->Append(payload, &base_offset));
    entry.spill_file = std::move(spill_file);
    size_t pos = 0;
    for (uint32_t i = 0; i < chunk_count; ++i) {
      const size_t n = std::min<size_t>(chunk_size, payload.size() - pos);
      MemChunk chunk;
      chunk.spill_offset = base_offset + pos;
      chunk.length = static_cast<uint32_t>(n);
      chunk.crc32c = Crc32cOf(payload.data() + pos, n);
      entry.chunks.push_back(std::move(chunk));
      pos += n;
    }
  }

  auto entry_sp = std::make_shared<MemValueEntry>(std::move(entry));
  OutOfLineValueId id;
  {
    std::scoped_lock lock(dir_mu_);
    id = GenerateUniqueIdLocked();
    pending_by_txn_[txn_id].emplace(id, std::move(entry_sp));
  }
  logical_bytes_written_.fetch_add(payload.size(), std::memory_order_relaxed);
  if (out_chunk_count != nullptr) {
    *out_chunk_count = chunk_count;
  }
  if (out_whole_crc32c != nullptr) {
    *out_whole_crc32c = whole_crc;
  }
  return id;
}

void OutOfLineStore::CommitTxn(txn_id_t txn_id) {
  std::shared_ptr<PendingSpillFile> dropped_spill;
  {
    std::scoped_lock lock(dir_mu_);
    if (const auto sit = pending_spill_by_txn_.find(txn_id);
        sit != pending_spill_by_txn_.end()) {
      dropped_spill = std::move(sit->second);
      pending_spill_by_txn_.erase(sit);
    }
    const auto it = pending_by_txn_.find(txn_id);
    if (it == pending_by_txn_.end()) {
      return;
    }
    if (!it->second.empty()) {
      const uint64_t epoch = ++commit_epoch_;
      for (auto& [id, entry] : it->second) {
        entry->commit_epoch = epoch;
        committed_mem_.emplace(id, std::move(entry));
      }
    }
    pending_by_txn_.erase(it);
  }
}

uint64_t OutOfLineStore::CurrentCommitEpoch() const {
  std::scoped_lock lock(dir_mu_);
  return commit_epoch_;
}

void OutOfLineStore::AbortTxn(txn_id_t txn_id) {
  std::unordered_map<OutOfLineValueId, std::shared_ptr<MemValueEntry>,
                     OutOfLineValueIdHash>
      dropped;
  std::shared_ptr<PendingSpillFile> dropped_spill;
  {
    std::scoped_lock lock(dir_mu_);
    if (const auto sit = pending_spill_by_txn_.find(txn_id);
        sit != pending_spill_by_txn_.end()) {
      dropped_spill = std::move(sit->second);
      pending_spill_by_txn_.erase(sit);
    }
    if (const auto it = pending_by_txn_.find(txn_id);
        it != pending_by_txn_.end()) {
      dropped = std::move(it->second);
      pending_by_txn_.erase(it);
    }
  }
}

std::shared_ptr<const OutOfLineGenerationPin> OutOfLineStore::AcquirePin() {
  std::scoped_lock lock(dir_mu_);
  auto pin = std::make_shared<OutOfLineGenerationPin>();
  pin->segment_ids.reserve(segments_.size());
  for (const auto& [seg_id, meta] : segments_) {
    pin->segment_ids.push_back(seg_id);
  }
  std::erase_if(active_pins_,
                [](const std::weak_ptr<const OutOfLineGenerationPin>& wp) {
                  return wp.expired();
                });
  active_pins_.push_back(pin);
  return pin;
}

StatusOr<uint64_t> OutOfLineStore::LogicalLength(
    txn_id_t txn_id, const OutOfLineValueId& id) const {
  std::scoped_lock lock(dir_mu_);
  if (txn_id != 0) {
    if (const auto tit = pending_by_txn_.find(txn_id);
        tit != pending_by_txn_.end()) {
      if (const auto vit = tit->second.find(id); vit != tit->second.end()) {
        return vit->second->total_length;
      }
    }
  }
  if (const auto mit = committed_mem_.find(id); mit != committed_mem_.end()) {
    return mit->second->total_length;
  }
  if (const auto dit = committed_disk_.find(id); dit != committed_disk_.end()) {
    return dit->second.total_length;
  }
  return StatusError(StatusCode::kCorrupt,
                     "out-of-line value id not found: " + id.ToHex());
}

Status OutOfLineStore::ReadChunkFromDisk(const OutOfLineValueId& id,
                                         uint32_t chunk_no, const ChunkLoc& loc,
                                         std::string* out) const {
  ASSIGN_OR_RETURN(std::shared_ptr<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(loc.segment_id, /*writable=*/false));
  if (loc.frame_length < kFrameOverheadBytes ||
      loc.frame_length !=
          kFrameOverheadBytes + static_cast<uint64_t>(loc.payload_length)) {
    return StatusError(StatusCode::kCorrupt,
                       "invalid blob frame length in directory");
  }
  std::string frame(loc.frame_length, '\0');
  RETURN_IF_FAIL(ReadAllAt(seg_fd->fd, frame.data(), frame.size(), loc.offset));
  std::string_view view(frame);
  uint32_t magic = 0;
  if (!ReadU32(&view, &magic) || magic != kFrameMagic) {
    return StatusError(StatusCode::kCorrupt, "bad blob frame magic");
  }
  const auto version = static_cast<uint8_t>(view[0]);
  view.remove_prefix(1);
  if (version != kFrameVersion) {
    return StatusError(StatusCode::kCorrupt, "unsupported blob frame version");
  }
  OutOfLineValueId disk_id;
  if (!OutOfLineValueId::FromRawBytes(
          view.substr(0, OutOfLineValueId::kByteSize), &disk_id) ||
      disk_id != id) {
    return StatusError(StatusCode::kCorrupt, "blob frame value_id mismatch");
  }
  view.remove_prefix(OutOfLineValueId::kByteSize);
  uint32_t disk_chunk_no = 0;
  uint32_t payload_len = 0;
  if (!ReadU32(&view, &disk_chunk_no) || !ReadU32(&view, &payload_len)) {
    return StatusError(StatusCode::kCorrupt, "truncated blob frame header");
  }
  if (disk_chunk_no != chunk_no || payload_len != loc.payload_length ||
      view.size() != payload_len + kFrameFooterBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "blob frame chunk number or length mismatch");
  }
  const std::string_view payload = view.substr(0, payload_len);
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, payload.data() + payload_len, sizeof(stored_crc));
  // CRC covers [version .. payload].
  const uint32_t computed_crc =
      Crc32cOf(frame.data() + 4, frame.size() - 4 - kFrameFooterBytes);
  if (computed_crc != stored_crc || computed_crc != loc.crc32c) {
    return StatusError(StatusCode::kCorrupt, "blob frame CRC32C mismatch");
  }
  out->assign(payload);
  chunks_read_.fetch_add(1, std::memory_order_relaxed);
  bytes_read_.fetch_add(payload.size(), std::memory_order_relaxed);
  return Status::kSuccess;
}

StatusOr<std::string> OutOfLineStore::ReadRange(txn_id_t txn_id,
                                                const OutOfLineValueId& id,
                                                uint64_t offset,
                                                uint64_t count) const {
  // Snapshot either an immutable MemValueEntry handle or the needed ChunkLoc
  // descriptors under dir_mu_ so payload copy, CRC32C, and disk I/O all run
  // completely outside dir_mu_.
  uint64_t total_length = 0;
  uint32_t chunk_size = 0;
  std::shared_ptr<const MemValueEntry> mem_snap;
  std::vector<std::pair<uint32_t, ChunkLoc>> disk_chunks;
  {
    std::scoped_lock lock(dir_mu_);
    if (txn_id != 0) {
      if (const auto tit = pending_by_txn_.find(txn_id);
          tit != pending_by_txn_.end()) {
        if (const auto vit = tit->second.find(id); vit != tit->second.end()) {
          mem_snap = vit->second;
        }
      }
    }
    if (mem_snap == nullptr) {
      if (const auto mit = committed_mem_.find(id);
          mit != committed_mem_.end()) {
        mem_snap = mit->second;
      }
    }
    if (mem_snap == nullptr) {
      const auto dit = committed_disk_.find(id);
      if (dit == committed_disk_.end()) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line value id not found: " + id.ToHex());
      }
      const DiskValueEntry& disk = dit->second;
      if (offset > disk.total_length || count > disk.total_length - offset) {
        return StatusError(StatusCode::kInvalidArgument,
                           "out-of-line read range out of bounds");
      }
      if (count == 0) {
        return std::string();
      }
      total_length = disk.total_length;
      chunk_size = disk.chunk_size;
      const auto first_chunk = static_cast<uint32_t>(offset / chunk_size);
      const auto last_chunk =
          static_cast<uint32_t>((offset + count - 1) / chunk_size);
      if (last_chunk >= disk.chunks.size()) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line disk chunk table truncated");
      }
      disk_chunks.reserve(last_chunk - first_chunk + 1);
      for (uint32_t c = first_chunk; c <= last_chunk; ++c) {
        disk_chunks.emplace_back(c, disk.chunks[c]);
      }
    }
  }
  if (mem_snap != nullptr) {
    if (offset > mem_snap->total_length ||
        count > mem_snap->total_length - offset) {
      return StatusError(StatusCode::kInvalidArgument,
                         "out-of-line read range out of bounds");
    }
    if (count == 0) {
      return std::string();
    }
    const auto first_chunk =
        static_cast<uint32_t>(offset / mem_snap->chunk_size);
    const auto last_chunk =
        static_cast<uint32_t>((offset + count - 1) / mem_snap->chunk_size);
    if (last_chunk >= mem_snap->chunks.size()) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line chunk index out of range");
    }
    std::string out;
    out.reserve(count);
    uint64_t cur = offset;
    uint64_t rem = count;
    std::string spill_buf;
    for (uint32_t c = first_chunk; c <= last_chunk && rem > 0; ++c) {
      const MemChunk& mc = mem_snap->chunks[c];
      std::string_view chunk_view;
      if (mem_snap->spill_file != nullptr) {
        if (mem_snap->spill_file->fd < 0) {
          return StatusError(StatusCode::kCorrupt,
                             "closed pending spill file for out-of-line value");
        }
        spill_buf.resize(mc.length);
        RETURN_IF_FAIL(ReadSpillAllAt(mem_snap->spill_file->fd,
                                      spill_buf.data(), mc.length,
                                      mc.spill_offset));
        const uint32_t crc = Crc32cOf(spill_buf.data(), spill_buf.size());
        if (crc != mc.crc32c) {
          return StatusError(StatusCode::kCorrupt,
                             "spilled out-of-line chunk CRC32C mismatch");
        }
        chunk_view = spill_buf;
      } else {
        const uint32_t crc = Crc32cOf(mc.data.data(), mc.data.size());
        if (crc != mc.crc32c) {
          return StatusError(StatusCode::kCorrupt,
                             "in-memory out-of-line chunk CRC32C mismatch");
        }
        chunk_view = mc.data;
      }
      const auto in_chunk = static_cast<size_t>(cur % mem_snap->chunk_size);
      if (in_chunk > chunk_view.size()) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line chunk shorter than offset");
      }
      const size_t take = std::min<size_t>(rem, chunk_view.size() - in_chunk);
      out.append(chunk_view.data() + in_chunk, take);
      chunks_read_.fetch_add(1, std::memory_order_relaxed);
      bytes_read_.fetch_add(take, std::memory_order_relaxed);
      cur += take;
      rem -= take;
    }
    return out;
  }

  (void)total_length;
  std::string out;
  out.reserve(count);
  uint64_t cur = offset;
  uint64_t rem = count;
  std::string chunk_buf;
  for (const auto& [chunk_no, loc] : disk_chunks) {
    RETURN_IF_FAIL(ReadChunkFromDisk(id, chunk_no, loc, &chunk_buf));
    const auto in_chunk = static_cast<size_t>(cur % chunk_size);
    if (in_chunk > chunk_buf.size()) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line chunk shorter than offset");
    }
    const size_t take = std::min<size_t>(rem, chunk_buf.size() - in_chunk);
    out.append(chunk_buf.data() + in_chunk, take);
    cur += take;
    rem -= take;
  }
  return out;
}

StatusOr<std::string> OutOfLineStore::ReadFull(txn_id_t txn_id,
                                               const OutOfLineValueId& id,
                                               uint64_t expected_length) const {
  ASSIGN_OR_RETURN(uint64_t, len, LogicalLength(txn_id, id));
  if (len != expected_length) {
    return StatusError(StatusCode::kCorrupt,
                       "out-of-line value length mismatch");
  }
  return ReadRange(txn_id, id, 0, len);
}

bool OutOfLineStore::HasCommittedValue(const OutOfLineValueId& id,
                                       uint64_t expected_length) const {
  std::scoped_lock lock(dir_mu_);
  if (const auto mit = committed_mem_.find(id); mit != committed_mem_.end()) {
    return mit->second->total_length == expected_length;
  }
  if (const auto dit = committed_disk_.find(id); dit != committed_disk_.end()) {
    return dit->second.total_length == expected_length;
  }
  return false;
}

Status OutOfLineStore::VerifyAll() const {
  std::vector<std::pair<OutOfLineValueId, std::pair<uint64_t, uint32_t>>> items;
  {
    std::scoped_lock lock(dir_mu_);
    items.reserve(committed_mem_.size() + committed_disk_.size());
    for (const auto& [id, e] : committed_mem_) {
      items.emplace_back(id, std::make_pair(e->total_length, e->whole_crc32c));
    }
    for (const auto& [id, e] : committed_disk_) {
      items.emplace_back(id, std::make_pair(e.total_length, e.whole_crc32c));
    }
  }
  for (const auto& [id, meta] : items) {
    ASSIGN_OR_RETURN(std::string, data, ReadFull(0, id, meta.first));
    const uint32_t crc = Crc32cOf(data.data(), data.size());
    if (crc != meta.second) {
      return StatusError(
          StatusCode::kCorrupt,
          "out-of-line whole-value CRC32C mismatch for " + id.ToHex());
    }
  }
  return Status::kSuccess;
}

Status OutOfLineStore::StageRecoveryChunk(txn_id_t owner,
                                          const OutOfLineValueId& id,
                                          uint32_t chunk_no,
                                          std::string_view payload) {
  std::shared_ptr<PendingSpillFile> existing_spill_file;
  uint64_t dup_spill_offset = 0;
  uint32_t dup_length = 0;
  uint32_t dup_crc = 0;
  bool verify_dup_spill = false;
  {
    std::scoped_lock lock(dir_mu_);
    if (const auto oit = recovery_staging_.find(owner);
        oit != recovery_staging_.end()) {
      if (const auto vit = oit->second.find(id); vit != oit->second.end()) {
        if (const auto cit = vit->second.chunks.find(chunk_no);
            cit != vit->second.chunks.end()) {
          const RecoveryChunk& existing = cit->second;
          if (!existing.spilled) {
            if (existing.data != payload) {
              return StatusError(StatusCode::kCorrupt,
                                 "conflicting duplicate WAL value chunk");
            }
            return Status::kSuccess;
          }
          existing_spill_file = vit->second.spill_file;
          dup_spill_offset = existing.spill_offset;
          dup_length = existing.length;
          dup_crc = existing.crc32c;
          verify_dup_spill = true;
        } else {
          existing_spill_file = vit->second.spill_file;
        }
      }
    }
  }

  const uint32_t payload_crc = Crc32cOf(payload.data(), payload.size());
  if (verify_dup_spill) {
    if (dup_length != payload.size() || dup_crc != payload_crc ||
        existing_spill_file == nullptr || existing_spill_file->fd < 0) {
      return StatusError(StatusCode::kCorrupt,
                         "conflicting duplicate WAL value chunk");
    }
    std::string existing_bytes(dup_length, '\0');
    RETURN_IF_FAIL(ReadSpillAllAt(existing_spill_file->fd,
                                  existing_bytes.data(), dup_length,
                                  dup_spill_offset));
    if (existing_bytes != payload) {
      return StatusError(StatusCode::kCorrupt,
                         "conflicting duplicate WAL value chunk");
    }
    return Status::kSuccess;
  }

  RecoveryChunk rc;
  rc.length = static_cast<uint32_t>(payload.size());
  rc.crc32c = payload_crc;

  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool keep_resident =
      !force_spill && rc.tx_charge.TryAddWithReclaim(payload.size());
  std::shared_ptr<PendingSpillFile> spill_file_to_store;
  if (keep_resident) {
    rc.data.assign(payload.data(), payload.size());
  } else {
    spill_file_to_store = existing_spill_file;
    if (spill_file_to_store == nullptr) {
      ASSIGN_OR_RETURN(std::shared_ptr<PendingSpillFile>, opened,
                       OpenPendingSpillFile());
      // Install or adopt the canonical spill_file under dir_mu_ BEFORE
      // appending so concurrent StageRecoveryChunk calls for the same
      // (owner, id) always append to the same file and never orphan offsets.
      std::scoped_lock lock(dir_mu_);
      auto& pending = recovery_staging_[owner][id];
      if (pending.spill_file == nullptr) {
        pending.spill_file = std::move(opened);
      }
      spill_file_to_store = pending.spill_file;
    }
    uint64_t spill_offset = 0;
    RETURN_IF_FAIL(spill_file_to_store->Append(payload, &spill_offset));
    rc.spill_offset = spill_offset;
    rc.spilled = true;
  }

  {
    std::scoped_lock lock(dir_mu_);
    auto& pending = recovery_staging_[owner][id];
    if (spill_file_to_store != nullptr && pending.spill_file == nullptr) {
      pending.spill_file = std::move(spill_file_to_store);
    }
    pending.chunks.emplace(chunk_no, std::move(rc));
  }
  return Status::kSuccess;
}

Status OutOfLineStore::SealRecoveryValue(
    txn_id_t owner, const OutOfLineValueId& id, uint64_t total_length,
    uint32_t chunk_size, uint32_t chunk_count, uint32_t whole_crc32c) {
  if (total_length == 0 || chunk_size == 0 || chunk_count == 0) {
    return StatusError(StatusCode::kCorrupt, "invalid WAL ValueSeal metadata");
  }
  // Check idempotent replay against an already-committed value (e.g. WAL
  // overlapping checkpoint) and extract staged chunks under dir_mu_ so all
  // verification, CRC32C, and spill I/O run outside dir_mu_.
  RecoveryPending staged_pending;
  {
    std::scoped_lock lock(dir_mu_);
    if (const auto dit = committed_disk_.find(id);
        dit != committed_disk_.end()) {
      const DiskValueEntry& existing = dit->second;
      if (existing.total_length != total_length ||
          existing.chunk_size != chunk_size ||
          existing.chunk_count != chunk_count ||
          existing.whole_crc32c != whole_crc32c) {
        return StatusError(StatusCode::kCorrupt,
                           "WAL ValueSeal conflicts with checkpointed value");
      }
      if (const auto oit = recovery_staging_.find(owner);
          oit != recovery_staging_.end()) {
        if (const auto vit = oit->second.find(id); vit != oit->second.end()) {
          staged_pending = std::move(vit->second);
          oit->second.erase(vit);
        }
      }
      return Status::kSuccess;
    }
    if (const auto mit = committed_mem_.find(id); mit != committed_mem_.end()) {
      const MemValueEntry& existing = *mit->second;
      if (existing.total_length != total_length ||
          existing.chunk_size != chunk_size ||
          existing.chunk_count != chunk_count ||
          existing.whole_crc32c != whole_crc32c) {
        return StatusError(StatusCode::kCorrupt,
                           "WAL ValueSeal conflicts with replayed value");
      }
      if (const auto oit = recovery_staging_.find(owner);
          oit != recovery_staging_.end()) {
        if (const auto vit = oit->second.find(id); vit != oit->second.end()) {
          staged_pending = std::move(vit->second);
          oit->second.erase(vit);
        }
      }
      return Status::kSuccess;
    }
    const auto oit = recovery_staging_.find(owner);
    if (oit == recovery_staging_.end()) {
      return StatusError(StatusCode::kCorrupt,
                         "WAL ValueSeal missing staged chunks");
    }
    const auto vit = oit->second.find(id);
    if (vit == oit->second.end()) {
      return StatusError(StatusCode::kCorrupt,
                         "WAL ValueSeal missing staged value chunks");
    }
    staged_pending = std::move(vit->second);
    oit->second.erase(vit);
    if (oit->second.empty()) {
      recovery_staging_.erase(oit);
    }
  }

  auto& staged = staged_pending.chunks;
  if (staged.size() != chunk_count) {
    return StatusError(StatusCode::kCorrupt,
                       "WAL ValueSeal chunk count mismatch");
  }
  const bool any_spilled = staged_pending.spill_file != nullptr;
  MemValueEntry entry;
  entry.total_length = total_length;
  entry.chunk_size = chunk_size;
  entry.chunk_count = chunk_count;
  entry.whole_crc32c = whole_crc32c;
  entry.chunks.reserve(chunk_count);

  uint64_t sum_len = 0;
  Crc32c whole_hasher;
  std::string read_buf;
  for (uint32_t i = 0; i < chunk_count; ++i) {
    const auto cit = staged.find(i);
    if (cit == staged.end()) {
      return StatusError(StatusCode::kCorrupt, "WAL ValueSeal missing chunk");
    }
    RecoveryChunk& rc = cit->second;
    if (i + 1 < chunk_count && rc.length != chunk_size) {
      return StatusError(StatusCode::kCorrupt,
                         "non-final WAL value chunk length mismatch");
    }
    if (rc.length == 0 || rc.length > chunk_size) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid WAL value chunk length");
    }
    sum_len += rc.length;
    if (rc.spilled) {
      if (staged_pending.spill_file == nullptr ||
          staged_pending.spill_file->fd < 0) {
        return StatusError(StatusCode::kCorrupt,
                           "missing spill file for recovered WAL chunk");
      }
      read_buf.resize(rc.length);
      RETURN_IF_FAIL(ReadSpillAllAt(staged_pending.spill_file->fd,
                                    read_buf.data(), rc.length,
                                    rc.spill_offset));
      if (Crc32cOf(read_buf.data(), read_buf.size()) != rc.crc32c) {
        return StatusError(StatusCode::kCorrupt,
                           "spilled recovery WAL chunk CRC32C mismatch");
      }
      whole_hasher.Update(read_buf.data(), read_buf.size());
      MemChunk mc;
      mc.spill_offset = rc.spill_offset;
      mc.length = rc.length;
      mc.crc32c = rc.crc32c;
      entry.chunks.push_back(std::move(mc));
    } else {
      whole_hasher.Update(rc.data.data(), rc.data.size());
      if (any_spilled) {
        uint64_t spill_offset = 0;
        RETURN_IF_FAIL(
            staged_pending.spill_file->Append(rc.data, &spill_offset));
        rc.data.clear();
        rc.data.shrink_to_fit();
        rc.tx_charge.ReleaseAll();
        MemChunk mc;
        mc.spill_offset = spill_offset;
        mc.length = rc.length;
        mc.crc32c = rc.crc32c;
        entry.chunks.push_back(std::move(mc));
      } else {
        rc.tx_charge.TransferTo(entry.tx_charge, rc.tx_charge.Bytes());
        MemChunk mc;
        mc.data = std::move(rc.data);
        mc.length = rc.length;
        mc.crc32c = rc.crc32c;
        entry.chunks.push_back(std::move(mc));
      }
    }
  }
  if (sum_len != total_length) {
    return StatusError(StatusCode::kCorrupt,
                       "WAL ValueSeal total length mismatch");
  }
  if (whole_hasher.Finalize() != whole_crc32c) {
    return StatusError(StatusCode::kCorrupt,
                       "WAL ValueSeal whole CRC32C mismatch");
  }
  if (any_spilled) {
    entry.spill_file = std::move(staged_pending.spill_file);
  }
  {
    std::scoped_lock lock(dir_mu_);
    entry.commit_epoch = ++commit_epoch_;
    committed_mem_.emplace(
        id, std::make_shared<const MemValueEntry>(std::move(entry)));
  }
  return Status::kSuccess;
}

void OutOfLineStore::DiscardRecoveryStaging() {
  decltype(recovery_staging_) dropped;
  {
    std::scoped_lock lock(dir_mu_);
    dropped = std::move(recovery_staging_);
    recovery_staging_.clear();
  }
}

Status OutOfLineStore::AppendFrameToSegment(
    uint64_t segment_id, uint64_t offset, const OutOfLineValueId& id,
    uint32_t chunk_no, std::string_view payload, uint32_t* out_crc,
    uint32_t* out_frame_len) const {
  ASSIGN_OR_RETURN(std::shared_ptr<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(segment_id, /*writable=*/true));
  std::string frame;
  frame.reserve(kFrameOverheadBytes + payload.size());
  AppendU32(&frame, kFrameMagic);
  frame.push_back(static_cast<char>(kFrameVersion));
  frame.append(reinterpret_cast<const char*>(id.bytes.data()),
               OutOfLineValueId::kByteSize);
  AppendU32(&frame, chunk_no);
  AppendU32(&frame, static_cast<uint32_t>(payload.size()));
  frame.append(payload.data(), payload.size());
  const uint32_t crc = Crc32cOf(frame.data() + 4, frame.size() - 4);
  AppendU32(&frame, crc);

  RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, frame.data(), frame.size(), offset));
  *out_crc = crc;
  *out_frame_len = static_cast<uint32_t>(frame.size());
  return Status::kSuccess;
}

Status OutOfLineStore::AppendSpilledFrameToSegment(
    uint64_t segment_id, uint64_t offset, const OutOfLineValueId& id,
    uint32_t chunk_no, int spill_fd, uint64_t spill_offset,
    uint32_t payload_len, uint32_t expected_payload_crc, uint32_t* out_crc,
    uint32_t* out_frame_len) const {
  if (spill_fd < 0) {
    return StatusError(StatusCode::kCorrupt,
                       "closed pending spill file during segment pack");
  }
  ASSIGN_OR_RETURN(std::shared_ptr<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(segment_id, /*writable=*/true));

  constexpr size_t kMaxCoalescedFrameBytes = size_t{16} << 20;
  static_assert(kMaxCoalescedFrameBytes <=
                std::numeric_limits<size_t>::max() - kFrameOverheadBytes);
  if (payload_len <= kMaxCoalescedFrameBytes) {
    std::string frame;
    bool built_contiguous = true;
    try {
      frame.reserve(kFrameOverheadBytes + payload_len);
    } catch (const std::bad_alloc&) {
      built_contiguous = false;
    }
    if (built_contiguous) {
      AppendU32(&frame, kFrameMagic);
      frame.push_back(static_cast<char>(kFrameVersion));
      frame.append(reinterpret_cast<const char*>(id.bytes.data()),
                   OutOfLineValueId::kByteSize);
      AppendU32(&frame, chunk_no);
      AppendU32(&frame, payload_len);
      const size_t payload_pos = frame.size();
      try {
        frame.resize(payload_pos + payload_len);
      } catch (const std::bad_alloc&) {
        built_contiguous = false;
      }
      if (built_contiguous) {
        if (payload_len > 0) {
          RETURN_IF_FAIL(ReadSpillAllAt(spill_fd, frame.data() + payload_pos,
                                        payload_len, spill_offset));
        }
        const uint32_t payload_crc =
            Crc32cOf(frame.data() + payload_pos, payload_len);
        if (payload_crc != expected_payload_crc) {
          return StatusError(
              StatusCode::kCorrupt,
              "spilled out-of-line chunk CRC32C mismatch on pack");
        }
        const uint32_t frame_crc = Crc32cOf(frame.data() + 4, frame.size() - 4);
        AppendU32(&frame, frame_crc);
        RETURN_IF_FAIL(
            WriteAllAt(seg_fd->fd, frame.data(), frame.size(), offset));
        *out_crc = frame_crc;
        *out_frame_len = static_cast<uint32_t>(frame.size());
        return Status::kSuccess;
      }
    }
  }

  // Streaming fallback for oversized frames or tight heap conditions.
  std::string header;
  header.reserve(kFrameHeaderBytes);
  AppendU32(&header, kFrameMagic);
  header.push_back(static_cast<char>(kFrameVersion));
  header.append(reinterpret_cast<const char*>(id.bytes.data()),
                OutOfLineValueId::kByteSize);
  AppendU32(&header, chunk_no);
  AppendU32(&header, payload_len);
  RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, header.data(), header.size(), offset));

  Crc32c frame_hasher;
  frame_hasher.Update(header.data() + 4, header.size() - 4);
  Crc32c payload_hasher;

  constexpr size_t kStreamBufBytes = size_t{64} * 1024;
  std::string buf(std::min<size_t>(kStreamBufBytes, payload_len), '\0');
  size_t copied = 0;
  while (copied < payload_len) {
    const size_t n = std::min<size_t>(buf.size(), payload_len - copied);
    RETURN_IF_FAIL(
        ReadSpillAllAt(spill_fd, buf.data(), n, spill_offset + copied));
    payload_hasher.Update(buf.data(), n);
    frame_hasher.Update(buf.data(), n);
    RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, buf.data(), n,
                              offset + kFrameHeaderBytes + copied));
    copied += n;
  }
  if (payload_hasher.Finalize() != expected_payload_crc) {
    return StatusError(StatusCode::kCorrupt,
                       "spilled out-of-line chunk CRC32C mismatch on pack");
  }
  const uint32_t frame_crc = frame_hasher.Finalize();
  const auto footer =
      std::bit_cast<std::array<char, kFrameFooterBytes>>(frame_crc);
  RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, footer.data(), footer.size(),
                            offset + kFrameHeaderBytes + payload_len));
  *out_crc = frame_crc;
  *out_frame_len = static_cast<uint32_t>(kFrameOverheadBytes + payload_len);
  return Status::kSuccess;
}

Status OutOfLineStore::PackCommittedToSegments() {
  std::scoped_lock pack_lock(pack_mu_);
  std::vector<std::pair<OutOfLineValueId, std::shared_ptr<const MemValueEntry>>>
      to_pack;
  uint64_t cur_seg = 0;
  uint64_t cur_offset = 0;
  uint64_t next_seg = 1;
  {
    std::scoped_lock lock(dir_mu_);
    if (committed_mem_.empty()) {
      return Status::kSuccess;
    }
    to_pack.reserve(committed_mem_.size());
    for (const auto& [id, entry] : committed_mem_) {
      to_pack.emplace_back(id, entry);
    }
    cur_seg = active_segment_id_;
    if (cur_seg != 0) {
      if (const auto sit = segments_.find(cur_seg); sit != segments_.end()) {
        cur_offset = sit->second.committed_end;
      } else {
        cur_seg = 0;
        cur_offset = 0;
      }
    }
    next_seg = next_segment_id_;
  }

  const size_t seg_cap =
      std::max<size_t>(4096, segment_capacity_.load(std::memory_order_relaxed));
  std::unordered_map<uint64_t, SegmentMeta> updated_segments;
  std::unordered_set<uint64_t> dirty_segments;
  std::vector<std::pair<OutOfLineValueId, DiskValueEntry>> packed_entries;
  packed_entries.reserve(to_pack.size());

  auto ensure_segment_loaded = [&](uint64_t seg_id) -> SegmentMeta& {
    auto it = updated_segments.find(seg_id);
    if (it != updated_segments.end()) {
      return it->second;
    }
    std::scoped_lock lock(dir_mu_);
    auto existing = segments_.find(seg_id);
    if (existing != segments_.end()) {
      return updated_segments.emplace(seg_id, existing->second).first->second;
    }
    SegmentMeta fresh;
    fresh.segment_id = seg_id;
    return updated_segments.emplace(seg_id, fresh).first->second;
  };

  uint64_t packed_bytes = 0;
  for (const auto& [id, mem_sp] : to_pack) {
    const MemValueEntry& mem = *mem_sp;
    DiskValueEntry disk;
    disk.total_length = mem.total_length;
    disk.chunk_size = mem.chunk_size;
    disk.chunk_count = mem.chunk_count;
    disk.whole_crc32c = mem.whole_crc32c;
    disk.commit_epoch = mem.commit_epoch;
    disk.chunks.reserve(mem.chunks.size());
    for (uint32_t c = 0; c < mem.chunks.size(); ++c) {
      const MemChunk& mc = mem.chunks[c];
      const size_t payload_len =
          mem.spill_file != nullptr ? mc.length : mc.data.size();
      const size_t frame_bytes = kFrameOverheadBytes + payload_len;
      if (cur_seg == 0 ||
          (cur_offset > 0 && cur_offset + frame_bytes > seg_cap)) {
        if (cur_seg != 0) {
          ensure_segment_loaded(cur_seg).sealed = true;
        }
        cur_seg = next_seg++;
        cur_offset = 0;
        ensure_segment_loaded(cur_seg);
      }
      uint32_t crc = 0;
      uint32_t written_len = 0;
      if (mem.spill_file != nullptr) {
        RETURN_IF_FAIL(AppendSpilledFrameToSegment(
            cur_seg, cur_offset, id, c, mem.spill_file->fd, mc.spill_offset,
            mc.length, mc.crc32c, &crc, &written_len));
      } else {
        RETURN_IF_FAIL(AppendFrameToSegment(cur_seg, cur_offset, id, c, mc.data,
                                            &crc, &written_len));
      }
      ChunkLoc loc;
      loc.segment_id = cur_seg;
      loc.offset = cur_offset;
      loc.frame_length = written_len;
      loc.payload_length = static_cast<uint32_t>(payload_len);
      loc.crc32c = crc;
      disk.chunks.push_back(loc);
      cur_offset += written_len;
      SegmentMeta& meta = ensure_segment_loaded(cur_seg);
      meta.committed_end = cur_offset;
      meta.stored_frame_bytes += written_len;
      dirty_segments.insert(cur_seg);
      packed_bytes += written_len;
    }
    packed_entries.emplace_back(id, std::move(disk));
  }

  // Sync every modified segment and its parent directory before publishing the
  // directory entries so newly created segment files survive power loss.
  for (const uint64_t seg_id : dirty_segments) {
    ASSIGN_OR_RETURN(std::shared_ptr<CachedSegmentFd>, seg_fd,
                     GetOrOpenSegmentFd(seg_id, /*writable=*/true));
    if (platform::DataSync(seg_fd->fd) != 0) {
      return StatusError(
          StatusCode::kIOError,
          "failed to fsync blob segment: " + SegmentPath(seg_id));
    }
  }
  if (!dirty_segments.empty()) {
    RETURN_IF_FAIL(SyncParentDirectory());
  }

  {
    std::scoped_lock lock(dir_mu_);
    for (const auto& [seg_id, meta] : updated_segments) {
      segments_.insert_or_assign(seg_id, meta);
    }
    active_segment_id_ = cur_seg;
    next_segment_id_ = std::max(next_segment_id_, next_seg);
    const uint64_t pack_epoch = ++commit_epoch_;
    for (auto& [id, disk] : packed_entries) {
      if (disk.commit_epoch == 0) {
        disk.commit_epoch = pack_epoch;
      }
      committed_disk_.emplace(id, std::move(disk));
      committed_mem_.erase(id);
    }
  }
  initial_pack_bytes_.fetch_add(packed_bytes, std::memory_order_relaxed);
  return Status::kSuccess;
}

Status OutOfLineStore::SerializeDirectory(std::string* out) const {
  out->clear();
  uint64_t next_seg = 1;
  uint64_t active_seg = 0;
  std::vector<SegmentMeta> segs;
  std::vector<std::pair<OutOfLineValueId, DiskValueEntry>> disk_entries;
  {
    std::scoped_lock lock(dir_mu_);
    next_seg = next_segment_id_;
    active_seg = active_segment_id_;
    segs.reserve(segments_.size());
    for (const auto& [sid, meta] : segments_) {
      segs.push_back(meta);
    }
    disk_entries.reserve(committed_disk_.size());
    for (const auto& [id, entry] : committed_disk_) {
      disk_entries.emplace_back(id, entry);
    }
  }

  AppendU32(out, kDirectoryMagic);
  AppendU32(out, kDirectoryVersion);
  AppendU64(out, next_seg);
  AppendU64(out, active_seg);

  std::ranges::sort(segs, {}, &SegmentMeta::segment_id);
  AppendU32(out, static_cast<uint32_t>(segs.size()));
  for (const SegmentMeta& m : segs) {
    AppendU64(out, m.segment_id);
    AppendU64(out, m.committed_end);
    AppendU64(out, m.stored_frame_bytes);
    out->push_back(m.sealed ? 1 : 0);
  }

  AppendU32(out, static_cast<uint32_t>(disk_entries.size()));
  for (const auto& [id, entry] : disk_entries) {
    out->append(reinterpret_cast<const char*>(id.bytes.data()),
                OutOfLineValueId::kByteSize);
    AppendU64(out, entry.total_length);
    AppendU32(out, entry.chunk_size);
    AppendU32(out, entry.chunk_count);
    AppendU32(out, entry.whole_crc32c);
    for (const ChunkLoc& loc : entry.chunks) {
      AppendU64(out, loc.segment_id);
      AppendU64(out, loc.offset);
      AppendU32(out, loc.frame_length);
      AppendU32(out, loc.payload_length);
      AppendU32(out, loc.crc32c);
    }
  }
  const_cast<std::atomic<uint64_t>&>(directory_bytes_written_)
      .fetch_add(out->size(), std::memory_order_relaxed);
  return Status::kSuccess;
}

Status OutOfLineStore::LoadDirectory(std::string_view data) {
  uint32_t magic = 0;
  uint32_t version = 0;
  uint64_t next_seg = 1;
  uint64_t active_seg = 0;
  uint32_t seg_count = 0;
  if (!ReadU32(&data, &magic) || magic != kDirectoryMagic ||
      !ReadU32(&data, &version) || version != kDirectoryVersion ||
      !ReadU64(&data, &next_seg) || !ReadU64(&data, &active_seg) ||
      !ReadU32(&data, &seg_count)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt out-of-line directory header");
  }
  if (next_seg == 0) {
    return StatusError(StatusCode::kCorrupt,
                       "out-of-line next_segment_id must be non-zero");
  }
  constexpr size_t kSegmentEntryBytes = 8 + 8 + 8 + 1;
  if (static_cast<uint64_t>(seg_count) > data.size() / kSegmentEntryBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "out-of-line segment count exceeds directory size");
  }
  std::unordered_map<uint64_t, SegmentMeta> loaded_segs;
  loaded_segs.reserve(seg_count);
  uint64_t max_seg_id = 0;
  std::vector<std::pair<std::string, uint64_t>> segments_to_truncate;
  for (uint32_t i = 0; i < seg_count; ++i) {
    SegmentMeta m;
    if (!ReadU64(&data, &m.segment_id) || !ReadU64(&data, &m.committed_end) ||
        !ReadU64(&data, &m.stored_frame_bytes) || data.empty()) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated out-of-line segment manifest");
    }
    m.sealed = (data[0] != 0);
    data.remove_prefix(1);
    if (m.segment_id == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line segment id must be non-zero");
    }
    if (m.committed_end >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        m.stored_frame_bytes > m.committed_end) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid out-of-line segment byte counters");
    }
    max_seg_id = std::max(max_seg_id, m.segment_id);
    // Validate companion segment file exists and covers committed_end.
    const std::string path = SegmentPath(m.segment_id);
    const ScopedFd sfd(OpenBlobReadOnly(path));
    if (sfd.fd < 0) {
      return StatusError(StatusCode::kCorrupt,
                         "missing referenced blob segment: " + path);
    }
    int64_t file_size = 0;
    if (platform::FileSize(sfd.fd, &file_size) != 0 || file_size < 0 ||
        std::cmp_less(file_size, m.committed_end)) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated blob segment file: " + path);
    }
    if (std::cmp_greater(file_size, m.committed_end)) {
      segments_to_truncate.emplace_back(path, m.committed_end);
    }
    if (!loaded_segs.emplace(m.segment_id, m).second) {
      return StatusError(StatusCode::kCorrupt,
                         "duplicate out-of-line segment id");
    }
  }
  if (next_seg <= max_seg_id) {
    return StatusError(
        StatusCode::kCorrupt,
        "out-of-line next_segment_id must exceed all loaded segment ids");
  }
  if (active_seg != 0 && !loaded_segs.contains(active_seg)) {
    return StatusError(
        StatusCode::kCorrupt,
        "out-of-line active_segment_id missing from segment manifest");
  }

  uint32_t val_count = 0;
  if (!ReadU32(&data, &val_count)) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated out-of-line value count");
  }
  constexpr size_t kMinValueHeaderBytes = OutOfLineValueId::kByteSize + 20;
  constexpr size_t kChunkLocBytes = 8 + 8 + 4 + 4 + 4;
  if (static_cast<uint64_t>(val_count) >
      data.size() / (kMinValueHeaderBytes + kChunkLocBytes)) {
    return StatusError(StatusCode::kCorrupt,
                       "out-of-line value count exceeds directory size");
  }
  std::unordered_map<OutOfLineValueId, DiskValueEntry, OutOfLineValueIdHash>
      loaded_vals;
  loaded_vals.reserve(val_count);
  for (uint32_t i = 0; i < val_count; ++i) {
    if (data.size() < OutOfLineValueId::kByteSize) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated out-of-line value id");
    }
    OutOfLineValueId id;
    std::memcpy(id.bytes.data(), data.data(), OutOfLineValueId::kByteSize);
    data.remove_prefix(OutOfLineValueId::kByteSize);
    DiskValueEntry e;
    if (!ReadU64(&data, &e.total_length) || !ReadU32(&data, &e.chunk_size) ||
        !ReadU32(&data, &e.chunk_count) || !ReadU32(&data, &e.whole_crc32c)) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated out-of-line value metadata");
    }
    if (e.chunk_count == 0 || e.chunk_size == 0 || e.total_length == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid out-of-line value metadata");
    }
    const uint64_t expected_chunks = ((e.total_length - 1) / e.chunk_size) + 1;
    if (expected_chunks != e.chunk_count) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line value chunk_count mismatch");
    }
    if (static_cast<uint64_t>(e.chunk_count) > data.size() / kChunkLocBytes) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line chunk count exceeds directory size");
    }
    e.chunks.reserve(e.chunk_count);
    uint64_t sum_payload = 0;
    for (uint32_t c = 0; c < e.chunk_count; ++c) {
      ChunkLoc loc;
      if (!ReadU64(&data, &loc.segment_id) || !ReadU64(&data, &loc.offset) ||
          !ReadU32(&data, &loc.frame_length) ||
          !ReadU32(&data, &loc.payload_length) ||
          !ReadU32(&data, &loc.crc32c)) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated out-of-line chunk location");
      }
      if (loc.payload_length == 0 || loc.payload_length > e.chunk_size ||
          (c + 1 < e.chunk_count && loc.payload_length != e.chunk_size)) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid out-of-line chunk payload length");
      }
      if (loc.frame_length !=
          kFrameOverheadBytes + static_cast<uint64_t>(loc.payload_length)) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line chunk frame_length mismatch");
      }
      const auto sit = loaded_segs.find(loc.segment_id);
      if (sit == loaded_segs.end() || loc.offset > sit->second.committed_end ||
          loc.frame_length > sit->second.committed_end - loc.offset) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line chunk exceeds segment committed_end");
      }
      sum_payload += loc.payload_length;
      e.chunks.push_back(loc);
    }
    if (sum_payload != e.total_length) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line value total_length mismatch");
    }
    if (!loaded_vals.emplace(id, std::move(e)).second) {
      return StatusError(StatusCode::kCorrupt,
                         "duplicate out-of-line value id");
    }
  }
  if (!data.empty()) {
    return StatusError(StatusCode::kCorrupt,
                       "trailing bytes in out-of-line directory");
  }

  {
    decltype(committed_mem_) dropped_committed_mem;
    decltype(pending_by_txn_) dropped_pending;
    decltype(pending_spill_by_txn_) dropped_pending_spills;
    decltype(recovery_staging_) dropped_recovery;
    {
      std::scoped_lock lock(dir_mu_);
      next_segment_id_ = next_seg;
      active_segment_id_ = active_seg;
      segments_ = std::move(loaded_segs);
      committed_disk_ = std::move(loaded_vals);
      dropped_committed_mem = std::move(committed_mem_);
      dropped_pending = std::move(pending_by_txn_);
      dropped_pending_spills = std::move(pending_spill_by_txn_);
      dropped_recovery = std::move(recovery_staging_);
      committed_mem_.clear();
      pending_by_txn_.clear();
      pending_spill_by_txn_.clear();
      recovery_staging_.clear();
    }
  }

  ClearFdCache();

  // Startup cleanup: truncate crash-leftover unsealed tail bytes on referenced
  // segments back to their manifest committed_end.
  for (const auto& [path, committed_end] : segments_to_truncate) {
    std::error_code ec;
    std::filesystem::resize_file(path, committed_end, ec);
    if (ec) {
      LOG(WARN) << "LoadDirectory: failed to truncate unsealed tail of " << path
                << " to " << committed_end << " bytes: " << ec.message();
    }
  }

  SweepOrphanSegments();
  return Status::kSuccess;
}

void OutOfLineStore::SweepOrphanSegments() {
  std::unordered_set<uint64_t> referenced_segs;
  std::unordered_set<uint64_t> pinned_segs;
  {
    std::scoped_lock lock(dir_mu_);
    referenced_segs.reserve(segments_.size());
    for (const auto& [sid, meta] : segments_) {
      (void)meta;
      referenced_segs.insert(sid);
    }
    pinned_segs = CollectPinnedSegmentsLocked();
  }

  // Startup cleanup: unlink orphan `<db_filename>.blob.<seg_id>` files left
  // behind by a crashed pre-manifest write or interrupted GC unlink that are
  // neither referenced by the loaded manifest nor pinned by any active reader.
  const std::filesystem::path db_path(db_name_);
  const std::string db_filename = db_path.filename().string();
  if (db_filename.empty()) {
    return;
  }
  const std::filesystem::path parent_dir = db_path.has_parent_path()
                                               ? db_path.parent_path()
                                               : std::filesystem::path(".");
  const std::string prefix = db_filename + ".blob.";
  std::error_code dir_ec;
  for (std::filesystem::directory_iterator it(parent_dir, dir_ec), end;
       !dir_ec && it != end; it.increment(dir_ec)) {
    std::error_code file_ec;
    if (!it->is_regular_file(file_ec) || file_ec) {
      continue;
    }
    const std::string fname = it->path().filename().string();
    if (!fname.starts_with(prefix) || fname.size() <= prefix.size()) {
      continue;
    }
    const std::string_view suffix(fname.data() + prefix.size(),
                                  fname.size() - prefix.size());
    uint64_t seg_id = 0;
    const auto [ptr, parse_ec] = std::from_chars(
        suffix.data(), suffix.data() + suffix.size(), seg_id, 10);
    if (parse_ec != std::errc{} || ptr != suffix.data() + suffix.size()) {
      continue;
    }
    if (referenced_segs.contains(seg_id) || pinned_segs.contains(seg_id)) {
      continue;
    }
    InvalidateSegmentFd(seg_id);
    std::error_code rm_ec;
    std::filesystem::remove(it->path(), rm_ec);
    if (rm_ec && rm_ec != std::errc::no_such_file_or_directory) {
      LOG(WARN) << "SweepOrphanSegments: failed to remove orphan blob segment "
                << it->path().string() << ": " << rm_ec.message();
    }
  }
  if (dir_ec) {
    LOG(WARN) << "SweepOrphanSegments: failed to scan directory "
              << parent_dir.string()
              << " for orphan blob segments: " << dir_ec.message();
  }
}

void OutOfLineStore::ResetInMemory() {
  ClearFdCache();
  {
    decltype(committed_mem_) dropped_committed_mem;
    decltype(pending_by_txn_) dropped_pending;
    decltype(pending_spill_by_txn_) dropped_pending_spills;
    decltype(recovery_staging_) dropped_recovery;
    {
      std::scoped_lock lock(dir_mu_);
      next_segment_id_ = 1;
      active_segment_id_ = 0;
      commit_epoch_ = 0;
      segments_.clear();
      committed_disk_.clear();
      dropped_committed_mem = std::move(committed_mem_);
      dropped_pending = std::move(pending_by_txn_);
      dropped_pending_spills = std::move(pending_spill_by_txn_);
      dropped_recovery = std::move(recovery_staging_);
      committed_mem_.clear();
      pending_by_txn_.clear();
      pending_spill_by_txn_.clear();
      recovery_staging_.clear();
    }
  }
  auto& reg = GetDeferredUnlinkRegistry();
  std::scoped_lock lock(reg.mu);
  reg.pending.erase(this);
}

std::unordered_set<uint64_t> OutOfLineStore::CollectPinnedSegmentsLocked()
    const {
  std::unordered_set<uint64_t> pinned;
  for (const auto& wp : active_pins_) {
    if (auto sp = wp.lock()) {
      for (const uint64_t sid : sp->segment_ids) {
        pinned.insert(sid);
      }
    }
  }
  return pinned;
}

StatusOr<OutOfLineGcResult> OutOfLineStore::CompactForGc(
    const std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>& live_ids,
    size_t move_budget_bytes,
    const std::unordered_set<uint64_t>& extra_pinned_segments,
    uint64_t gc_cutoff_epoch) {
  // First pack any committed in-memory values so everything live is on disk.
  RETURN_IF_FAIL(PackCommittedToSegments());

  std::scoped_lock pack_lock(pack_mu_);
  OutOfLineGcResult result;

  struct RelocateChunkTask {
    OutOfLineValueId id;
    uint32_t chunk_index{0};
    ChunkLoc src_loc;
    ChunkLoc new_loc;
  };
  struct Candidate {
    uint64_t segment_id;
    uint64_t live_bytes;
    uint64_t stored_bytes;
  };

  std::vector<OutOfLineValueId> dead_ids;
  std::unordered_set<uint64_t> dropped_segments;
  std::unordered_set<uint64_t> compact_segments;
  std::vector<RelocateChunkTask> relocate_tasks;
  std::unordered_map<uint64_t, SegmentMeta> updated_segments;
  uint64_t cur_seg = 0;
  uint64_t cur_offset = 0;
  uint64_t next_seg = 1;

  // Phase 1 (shared lock, zero full-map deep copy): classify dead entries,
  // tally segment liveness, select compaction candidates, and gather ONLY the
  // chunks residing in segments selected for relocation.
  {
    std::shared_lock<std::shared_mutex> lock(dir_mu_);
    std::unordered_set<uint64_t> pinned = CollectPinnedSegmentsLocked();
    for (const uint64_t s : extra_pinned_segments) {
      pinned.insert(s);
    }
    const uint64_t active_seg = active_segment_id_;
    next_seg = next_segment_id_;

    std::unordered_map<uint64_t, uint64_t> live_bytes_by_seg;
    for (const auto& [id, entry] : committed_disk_) {
      bool pinned_entry = false;
      for (const ChunkLoc& loc : entry.chunks) {
        if (pinned.contains(loc.segment_id)) {
          pinned_entry = true;
          break;
        }
      }
      const bool protected_by_epoch = entry.commit_epoch > gc_cutoff_epoch;
      if (!live_ids.contains(id) && !pinned_entry && !protected_by_epoch) {
        ++result.dead_values_removed;
        dead_ids.push_back(id);
        continue;
      }
      ++result.live_values;
      for (const ChunkLoc& loc : entry.chunks) {
        live_bytes_by_seg[loc.segment_id] += loc.frame_length;
      }
    }

    std::vector<Candidate> candidates;
    for (const auto& [sid, meta] : segments_) {
      if (sid == active_seg || !meta.sealed || pinned.contains(sid)) {
        ++result.segments_inherited;
        continue;
      }
      const uint64_t live_b =
          live_bytes_by_seg.contains(sid) ? live_bytes_by_seg[sid] : 0;
      const uint64_t stored_b = meta.stored_frame_bytes;
      if (live_b == 0) {
        dropped_segments.insert(sid);
        ++result.segments_dropped_empty;
      } else if (stored_b > 0 && live_b <= stored_b / 4) {
        candidates.push_back({sid, live_b, stored_b});
      } else {
        ++result.segments_inherited;
      }
    }

    // Sort candidates by ascending L / (S - L) using exact 128-bit integer
    // cross-multiplication so strict weak ordering holds for arbitrary 64-bit
    // byte counts (IEEE double loses precision above 2^53).
    std::ranges::sort(candidates, [](const Candidate& a, const Candidate& b) {
      const __uint128_t lhs =
          static_cast<__uint128_t>(a.live_bytes) *
          static_cast<__uint128_t>(b.stored_bytes - b.live_bytes);
      const __uint128_t rhs =
          static_cast<__uint128_t>(b.live_bytes) *
          static_cast<__uint128_t>(a.stored_bytes - a.live_bytes);
      if (lhs != rhs) {
        return lhs < rhs;
      }
      return a.segment_id < b.segment_id;
    });

    uint64_t planned_move = 0;
    for (const Candidate& cand : candidates) {
      if (planned_move + cand.live_bytes <= move_budget_bytes) {
        compact_segments.insert(cand.segment_id);
        planned_move += cand.live_bytes;
      } else {
        ++result.segments_inherited;
      }
    }

    cur_seg = active_seg;
    if (cur_seg != 0) {
      if (const auto sit = segments_.find(cur_seg); sit != segments_.end()) {
        cur_offset = sit->second.committed_end;
        if (!compact_segments.empty()) {
          updated_segments.emplace(cur_seg, sit->second);
        }
      } else {
        cur_seg = 0;
      }
    }

    if (!compact_segments.empty()) {
      for (const auto& [id, entry] : committed_disk_) {
        if (!live_ids.contains(id) && entry.commit_epoch <= gc_cutoff_epoch) {
          bool pinned_entry = false;
          for (const ChunkLoc& loc : entry.chunks) {
            if (pinned.contains(loc.segment_id)) {
              pinned_entry = true;
              break;
            }
          }
          if (!pinned_entry) {
            continue;
          }
        }
        for (uint32_t c = 0; c < entry.chunks.size(); ++c) {
          const ChunkLoc& loc = entry.chunks[c];
          if (compact_segments.contains(loc.segment_id)) {
            relocate_tasks.push_back(RelocateChunkTask{
                .id = id, .chunk_index = c, .src_loc = loc, .new_loc = {}});
          }
        }
      }
    }
  }

  // Phase 2 (completely outside dir_mu_): copy surviving frames out of
  // `compact_segments` into active/new segments and fsync.
  const size_t seg_cap =
      std::max<size_t>(4096, segment_capacity_.load(std::memory_order_relaxed));
  std::unordered_set<uint64_t> dirty_segments;
  if (!relocate_tasks.empty()) {
    std::string chunk_buf;
    for (RelocateChunkTask& task : relocate_tasks) {
      RETURN_IF_FAIL(ReadChunkFromDisk(task.id, task.chunk_index, task.src_loc,
                                       &chunk_buf));
      const size_t frame_bytes = kFrameOverheadBytes + chunk_buf.size();
      if (cur_seg == 0 ||
          (cur_offset > 0 && cur_offset + frame_bytes > seg_cap)) {
        if (cur_seg != 0) {
          GetOrInitSegmentMeta(updated_segments, cur_seg).sealed = true;
        }
        cur_seg = next_seg++;
        cur_offset = 0;
        GetOrInitSegmentMeta(updated_segments, cur_seg);
      }
      uint32_t crc = 0;
      uint32_t written_len = 0;
      RETURN_IF_FAIL(AppendFrameToSegment(cur_seg, cur_offset, task.id,
                                          task.chunk_index, chunk_buf, &crc,
                                          &written_len));
      task.new_loc =
          ChunkLoc{.segment_id = cur_seg,
                   .offset = cur_offset,
                   .frame_length = written_len,
                   .payload_length = static_cast<uint32_t>(chunk_buf.size()),
                   .crc32c = crc};
      cur_offset += written_len;
      SegmentMeta& dst_meta = GetOrInitSegmentMeta(updated_segments, cur_seg);
      dst_meta.committed_end = cur_offset;
      dst_meta.stored_frame_bytes += written_len;
      dirty_segments.insert(cur_seg);
      result.bytes_relocated += written_len;
    }
    for (const uint64_t sid : dirty_segments) {
      ASSIGN_OR_RETURN(std::shared_ptr<CachedSegmentFd>, seg_fd,
                       GetOrOpenSegmentFd(sid, /*writable=*/true));
      if (platform::DataSync(seg_fd->fd) != 0) {
        return StatusError(
            StatusCode::kIOError,
            "failed to fsync compacted blob segment: " + SegmentPath(sid));
      }
    }
    if (!dirty_segments.empty()) {
      RETURN_IF_FAIL(SyncParentDirectory());
    }
  }

  for (const uint64_t sid : dropped_segments) {
    result.reclaimable_segment_ids.push_back(sid);
  }
  for (const uint64_t sid : compact_segments) {
    result.reclaimable_segment_ids.push_back(sid);
    ++result.segments_compacted;
  }

  // Phase 3 (unique lock, delta updates only): apply dead removals, relocated
  // chunk locations, and segment manifest changes without copying untouched
  // entries.
  {
    std::unique_lock<std::shared_mutex> lock(dir_mu_);
    for (const OutOfLineValueId& id : dead_ids) {
      committed_disk_.erase(id);
    }
    for (const RelocateChunkTask& task : relocate_tasks) {
      if (const auto dit = committed_disk_.find(task.id);
          dit != committed_disk_.end() &&
          task.chunk_index < dit->second.chunks.size()) {
        dit->second.chunks[task.chunk_index] = task.new_loc;
      }
    }
    for (const uint64_t sid : dropped_segments) {
      segments_.erase(sid);
    }
    for (const uint64_t sid : compact_segments) {
      segments_.erase(sid);
    }
    for (const auto& [sid, meta] : updated_segments) {
      segments_.insert_or_assign(sid, meta);
    }
    active_segment_id_ = cur_seg;
    next_segment_id_ = std::max(next_segment_id_, next_seg);
  }
  gc_relocated_bytes_.fetch_add(result.bytes_relocated,
                                std::memory_order_relaxed);
  return result;
}

void OutOfLineStore::UnlinkReclaimableSegments(
    const std::vector<uint64_t>& segment_ids) {
  std::unordered_set<uint64_t> active_segs;
  std::unordered_set<uint64_t> pinned_segs;
  {
    std::scoped_lock lock(dir_mu_);
    pinned_segs = CollectPinnedSegmentsLocked();
    for (const auto& [sid, meta] : segments_) {
      active_segs.insert(sid);
    }
  }
  std::unordered_set<uint64_t> to_unlink(segment_ids.begin(),
                                         segment_ids.end());
  {
    auto& reg = GetDeferredUnlinkRegistry();
    std::scoped_lock lock(reg.mu);
    if (const auto it = reg.pending.find(this); it != reg.pending.end()) {
      to_unlink.insert(it->second.begin(), it->second.end());
      reg.pending.erase(it);
    }
  }
  std::unordered_set<uint64_t> retry_ids;
  for (const uint64_t sid : to_unlink) {
    if (active_segs.contains(sid)) {
      continue;
    }
    if (pinned_segs.contains(sid)) {
      retry_ids.insert(sid);
      continue;
    }
    InvalidateSegmentFd(sid);
    const std::string path = SegmentPath(sid);
    std::error_code ec;
    std::filesystem::remove(path, ec);
    if (ec && ec != std::errc::no_such_file_or_directory) {
      LOG(WARN) << "UnlinkReclaimableSegments: failed to remove " << path
                << ": " << ec.message() << " (will retry on next GC cycle)";
      retry_ids.insert(sid);
    }
  }
  if (!retry_ids.empty()) {
    auto& reg = GetDeferredUnlinkRegistry();
    std::scoped_lock lock(reg.mu);
    auto& pending = reg.pending[this];
    pending.insert(retry_ids.begin(), retry_ids.end());
  }
}

OutOfLineIoStatsSnapshot OutOfLineStore::IoStats() const noexcept {
  OutOfLineIoStatsSnapshot s;
  s.logical_bytes_written =
      logical_bytes_written_.load(std::memory_order_relaxed);
  s.wal_payload_bytes = wal_payload_bytes_.load(std::memory_order_relaxed);
  s.pending_spill_bytes = pending_spill_bytes_->load(std::memory_order_relaxed);
  s.initial_pack_bytes = initial_pack_bytes_.load(std::memory_order_relaxed);
  s.gc_relocated_bytes = gc_relocated_bytes_.load(std::memory_order_relaxed);
  s.directory_bytes_written =
      directory_bytes_written_.load(std::memory_order_relaxed);
  s.chunks_read = chunks_read_.load(std::memory_order_relaxed);
  s.bytes_read = bytes_read_.load(std::memory_order_relaxed);
  return s;
}

void OutOfLineStore::ResetIoStats() noexcept {
  logical_bytes_written_.store(0, std::memory_order_relaxed);
  wal_payload_bytes_.store(0, std::memory_order_relaxed);
  initial_pack_bytes_.store(0, std::memory_order_relaxed);
  gc_relocated_bytes_.store(0, std::memory_order_relaxed);
  directory_bytes_written_.store(0, std::memory_order_relaxed);
  chunks_read_.store(0, std::memory_order_relaxed);
  bytes_read_.store(0, std::memory_order_relaxed);
}

size_t OutOfLineStore::CommittedValueCount() const {
  std::scoped_lock lock(dir_mu_);
  return committed_disk_.size() + committed_mem_.size();
}

size_t OutOfLineStore::SegmentCount() const {
  std::scoped_lock lock(dir_mu_);
  return segments_.size();
}

std::vector<uint64_t> OutOfLineStore::ActiveSegmentIds() const {
  std::scoped_lock lock(dir_mu_);
  std::vector<uint64_t> ids;
  ids.reserve(segments_.size());
  for (const auto& [sid, meta] : segments_) {
    ids.push_back(sid);
  }
  std::ranges::sort(ids);
  return ids;
}

}  // namespace tinylamb
