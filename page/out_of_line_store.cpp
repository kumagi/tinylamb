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

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <limits>
#include <random>
#include <utility>

#include "common/crc32c.hpp"
#include "common/log_message.hpp"
#include "common/platform/file_io.hpp"
#include "common/scope_exit.hpp"
#include "page/page_lsm_store.hpp"

namespace tinylamb {
namespace {
namespace fs = std::filesystem;
using Budget = ProcessMemoryBudget;
using Id = OutOfLineValueId;
using SC = StatusCode;
using SegSet = std::unordered_set<uint64_t>;
template <class T>
using SP = std::shared_ptr<T>;
template <class T>
using Vec = std::vector<T>;
template <class K, class V>
using UMap = std::unordered_map<K, V>;
using std::string;
using std::string_view;
constexpr auto kOk = Status::kSuccess;
constexpr auto kRel = std::memory_order_relaxed;
constexpr size_t kIdBytes = Id::kByteSize;
constexpr size_t kHdr = OutOfLineStore::kFrameHeaderBytes;
constexpr size_t kFtr = OutOfLineStore::kFrameFooterBytes;
constexpr size_t kOvh = OutOfLineStore::kFrameOverheadBytes;

Status Corrupt(string_view m) { return StatusError(SC::kCorrupt, string(m)); }
Status IoErr(string_view m) { return StatusError(SC::kIOError, string(m)); }
Status Req(bool ok, const char* m, SC code = SC::kCorrupt) {
  return ok ? Status(kOk) : StatusError(code, m);
}
uint32_t Crc(string_view s) { return Crc32cOf(s.data(), s.size()); }

template <typename... Ts>
void PutLe(std::string* dst, const Ts&... vs) {
  (page_detail::AppendLe(dst, vs), ...);
}
template <typename... Ts>
bool GetLe(std::string_view* src, Ts*... vs) noexcept {
  return (page_detail::ConsumeViewLe(src, vs) && ...);
}
void PutId(std::string* dst, const Id& id) {
  dst->append(reinterpret_cast<const char*>(id.bytes.data()), kIdBytes);
}
bool GetId(std::string_view* src, Id* out) noexcept {
  if (src->size() < kIdBytes ||
      !Id::FromRawBytes(src->substr(0, kIdBytes), out)) {
    return false;
  }
  src->remove_prefix(kIdBytes);
  return true;
}
template <typename M, typename K>
auto* FindPtr(M& m, const K& k) noexcept {
  const auto it = m.find(k);
  return it != m.end() ? &it->second : nullptr;
}
template <typename M, typename K>
typename M::mapped_type PopMap(M& m, const K& k) {
  typename M::mapped_type out{};
  if (const auto it = m.find(k); it != m.end()) {
    out = std::move(it->second);
    m.erase(it);
  }
  return out;
}
template <typename Out, typename M>
Out CollectKeys(const M& m) {
  Out out;
  out.reserve(m.size());
  for (const auto& [k, v] : m) {
    (void)v;
    if constexpr (requires { out.push_back(k); }) {
      out.push_back(k);
    } else {
      out.insert(k);
    }
  }
  return out;
}
Status WriteAllAt(int fd, const void* buf, size_t len, uint64_t off) {
  return page_detail::PwriteAllFd(fd, buf, len, off,
                                  "pwrite failed on blob segment");
}
Status ReadAllAt(int fd, void* buf, size_t len, uint64_t off) {
  return page_detail::PreadAllFd(fd, buf, len, off,
                                 "pread failed on blob segment",
                                 Corrupt("unexpected EOF reading blob frame"));
}
Status ReadSpillAllAt(int fd, void* buf, size_t len, uint64_t off) {
  if (len == 0) {
    return kOk;
  }
  RETURN_IF_FAIL(Req(!Budget::Global().ConsumeInjectedSpillIoFailure(),
                     "injected spill I/O failure reading pending spill",
                     SC::kIOError));
  return page_detail::PreadAllFd(
      fd, buf, len, off, "pread failed on pending spill file",
      Corrupt("unexpected EOF reading pending spill"));
}
Status ReadSpillChecked(const auto& sf, uint64_t off, uint32_t len,
                        uint32_t crc, string* buf, const char* closed_msg,
                        const char* crc_msg) {
  RETURN_IF_FAIL(Req(sf != nullptr && sf->fd >= 0, closed_msg));
  buf->resize(len);
  RETURN_IF_FAIL(ReadSpillAllAt(sf->fd, buf->data(), len, off));
  return Req(Crc(*buf) == crc, crc_msg);
}
template <typename Ptr>
StatusOr<Ptr> EnsureSpillFile(auto& mu, auto&& slot_fn, auto&& open_fn) {
  {
    std::scoped_lock lk(mu);
    if (Ptr* s = slot_fn(false); s != nullptr && *s != nullptr) {
      return *s;
    }
  }
  ASSIGN_OR_RETURN(Ptr, opened, open_fn());
  std::scoped_lock lk(mu);
  Ptr* s = slot_fn(true);
  if (*s == nullptr) {
    *s = std::move(opened);
  }
  return *s;
}
void SubSaturating(std::atomic<uint64_t>& ctr, uint64_t delta) noexcept {
  uint64_t cur = delta == 0 ? 0 : ctr.load(std::memory_order_acquire);
  while (cur > 0 && !ctr.compare_exchange_weak(
                        cur, cur > delta ? cur - delta : 0,
                        std::memory_order_acq_rel, std::memory_order_acquire)) {
  }
}
int OpenBlobFd(const std::string& path, bool writable) {
  return platform::OpenFile(path,
                            {.mode = writable ? platform::OpenMode::kReadWrite
                                              : platform::OpenMode::kReadOnly,
                             .create = writable});
}
fs::path ParentDir(std::string_view db) {
  const fs::path p(db);
  return p.has_parent_path() ? p.parent_path() : fs::path(".");
}
struct DeferredUnlinkRegistry {
  std::mutex mu;
  std::unordered_map<const OutOfLineStore*, SegSet> pending;
};
DeferredUnlinkRegistry& UnlinkRegistry() {
  // Stores with static duration may still unlink during shutdown.
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* reg = new DeferredUnlinkRegistry();
  return *reg;
}
void ClearDeferredUnlinks(const OutOfLineStore* self) {
  auto& reg = UnlinkRegistry();
  std::scoped_lock lk(reg.mu);
  reg.pending.erase(self);
}
bool ShouldKeepResident(ProcessMemoryCharge& charge, size_t n) {
  return !Budget::Global().AlwaysSpillEnabled() && charge.TryAddWithReclaim(n);
}
void EvictFdCacheTo(auto& lru, auto& cache, size_t cap, auto& dropped) {
  while (cache.size() > cap && !lru.empty()) {
    const uint64_t victim = lru.back();
    lru.pop_back();
    if (const auto it = cache.find(victim); it != cache.end()) {
      dropped.push_back(std::move(it->second.handle));
      cache.erase(it);
    }
  }
}
template <typename Pending, typename Committed>
typename Committed::mapped_type FindMem(txn_id_t tid, const Id& id,
                                        const Pending& pending,
                                        const Committed& cm) {
  if (tid != 0) {
    if (const auto* tm = FindPtr(pending, tid); tm != nullptr) {
      if (const auto* v = FindPtr(*tm, id); v != nullptr) {
        return *v;
      }
    }
  }
  const auto* m = FindPtr(cm, id);
  return m != nullptr ? *m : nullptr;
}
bool ValidChunkLen(uint32_t c, uint32_t count, uint32_t csize, uint32_t len) {
  return len != 0 && len <= csize && (c + 1 == count || len == csize);
}
bool MetaMatches(const auto& e, uint64_t total, uint32_t csize, uint32_t ccount,
                 uint32_t crc) {
  return e.total_length == total && e.chunk_size == csize &&
         e.chunk_count == ccount && e.whole_crc32c == crc;
}
void InitMeta(auto& e, uint64_t total, uint32_t csize, uint32_t ccount,
              uint32_t crc) {
  e.total_length = total;
  e.chunk_size = csize;
  e.chunk_count = ccount;
  e.whole_crc32c = crc;
  e.chunks.reserve(ccount);
}
auto& GetOrInitSeg(auto& map, uint64_t seg_id) {
  auto [it, ins] = map.try_emplace(seg_id);
  if (ins || it->second.segment_id == 0) {
    it->second.segment_id = seg_id;
  }
  return it->second;
}
void ResolveActiveSeg(const auto& segs, uint64_t active, uint64_t* cur_seg,
                      uint64_t* cur_off) {
  *cur_seg = active;
  *cur_off = 0;
  if (active != 0) {
    if (const auto* s = FindPtr(segs, active); s != nullptr) {
      *cur_off = s->committed_end;
    } else {
      *cur_seg = 0;
    }
  }
}
Status PlaceAndRecordChunk(uint32_t plen, size_t seg_cap, uint64_t* cur_seg,
                           uint64_t* cur_off, uint64_t* next_seg,
                           auto&& get_meta, auto&& write_fn, auto* loc_out,
                           SegSet* dirty, uint64_t* counter) {
  if (*cur_seg == 0 || (*cur_off > 0 && *cur_off + kOvh + plen > seg_cap)) {
    if (*cur_seg != 0) {
      get_meta(*cur_seg).sealed = true;
    }
    *cur_seg = (*next_seg)++;
    *cur_off = 0;
    get_meta(*cur_seg);
  }
  uint32_t crc = 0, written = 0;
  RETURN_IF_FAIL(write_fn(*cur_seg, *cur_off, &crc, &written));
  *loc_out = {.segment_id = *cur_seg,
              .offset = *cur_off,
              .frame_length = written,
              .payload_length = plen,
              .crc32c = crc};
  *cur_off += written;
  auto& m = get_meta(*cur_seg);
  m.committed_end = *cur_off;
  m.stored_frame_bytes += written;
  dirty->insert(*cur_seg);
  *counter += written;
  return kOk;
}
void AppendFrameHeader(string* dst, const Id& id, uint32_t chunk_no,
                       uint32_t payload_len) {
  PutLe(dst, OutOfLineStore::kFrameMagic, OutOfLineStore::kFrameVersion);
  PutId(dst, id);
  PutLe(dst, chunk_no, payload_len);
}
Status WriteCoalescedFrame(int fd, uint64_t off, string& frame,
                           uint32_t* out_crc, uint32_t* out_len) {
  const uint32_t crc = Crc32cOf(frame.data() + 4, frame.size() - 4);
  PutLe(&frame, crc);
  RETURN_IF_FAIL(WriteAllAt(fd, frame.data(), frame.size(), off));
  *out_crc = crc;
  *out_len = static_cast<uint32_t>(frame.size());
  return kOk;
}
bool TryRemoveSegmentFile(const fs::path& p, const char* ctx,
                          const char* tail) {
  std::error_code ec;
  fs::remove(p, ec);
  if (ec && ec != std::errc::no_such_file_or_directory) {
    LOG(WARN) << ctx << ": rm " << p.string() << ": " << ec.message() << tail;
    return false;
  }
  return true;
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
  uint64_t next_offset{0}, active_spill_bytes{0};
  size_t reserved_temp_bytes{0};
  SP<std::atomic<uint64_t>> store_pending_spill_bytes;
  std::mutex append_mu;

  PendingSpillFile(int f, SP<std::atomic<uint64_t>> ctr) noexcept
      : fd(f), store_pending_spill_bytes(std::move(ctr)) {}
  PendingSpillFile(const PendingSpillFile&) = delete;
  PendingSpillFile& operator=(const PendingSpillFile&) = delete;
  PendingSpillFile(PendingSpillFile&&) = delete;
  PendingSpillFile& operator=(PendingSpillFile&&) = delete;
  ~PendingSpillFile() {
    if (fd >= 0) {
      platform::ReleaseFile(fd);
    }
    if (reserved_temp_bytes > 0) {
      Budget::Global().ReleaseTempBytes(reserved_temp_bytes);
    }
    if (store_pending_spill_bytes != nullptr) {
      SubSaturating(*store_pending_spill_bytes, active_spill_bytes);
    }
  }

  Status Append(string_view data, uint64_t* out_off) {
    std::scoped_lock lk(append_mu);
    RETURN_IF_FAIL(Req(fd >= 0, "pending spill closed", SC::kIOError));
    if (data.empty()) {
      return *out_off = next_offset, Status(kOk);
    }
    auto& b = Budget::Global();
    RETURN_IF_FAIL(Req(b.TryReserveTempBytes(data.size(), b.TempLimitBytes()),
                       "temp spill limit exceeded", SC::kNoSpace));
    ScopeExit rel([&] { b.ReleaseTempBytes(data.size()); });
    const uint64_t base = next_offset;
    for (size_t pos = 0; pos < data.size();) {
      RETURN_IF_FAIL(Req(!b.ConsumeInjectedSpillIoFailure(),
                         "injected spill write failure", SC::kIOError));
      const size_t n = std::min<size_t>(size_t{64} * 1024, data.size() - pos);
      RETURN_IF_FAIL(page_detail::PwriteAllFd(fd, data.data() + pos, n,
                                              base + pos, "spill pwrite failed",
                                              SC::kNoSpace));
      pos += n;
    }
    rel.Release();
    next_offset += data.size();
    reserved_temp_bytes += data.size();
    active_spill_bytes += data.size();
    if (store_pending_spill_bytes != nullptr) {
      store_pending_spill_bytes->fetch_add(data.size(), kRel);
    }
    b.RecordSpillBytes(data.size());
    return *out_off = base, Status(kOk);
  }
};

StatusOr<SP<OutOfLineStore::PendingSpillFile>>
OutOfLineStore::OpenPendingSpillFile() const {
  RETURN_IF_FAIL(Req(!Budget::Global().ConsumeInjectedSpillIoFailure(),
                     "injected spill I/O failure opening pending spill",
                     SC::kIOError));
  const int fd = platform::OpenUnlinkedTempFile(Budget::ResolveTempDirectory());
  if (fd < 0) {
    return errno == ENOSPC ? StatusError(SC::kNoSpace,
                                         "no space creating pending spill file")
                           : IoErr("failed to create pending spill file");
  }
  return std::make_shared<PendingSpillFile>(fd, pending_spill_bytes_);
}

OutOfLineStore::OutOfLineStore(string db_name) : db_name_(std::move(db_name)) {}
OutOfLineStore::~OutOfLineStore() {
  ClearFdCache(), ClearDeferredUnlinks(this);
}
void OutOfLineStore::SetMaxCachedSegmentFds(size_t max_fds) {
  max_cached_fds_.store(max_fds, kRel);
  Vec<SP<CachedSegmentFd>> evicted;
  std::scoped_lock lk(fd_cache_mu_);
  EvictFdCacheTo(fd_lru_, fd_cache_, max_fds, evicted);
}
size_t OutOfLineStore::CachedSegmentFdCount() const {
  std::scoped_lock lk(fd_cache_mu_);
  return fd_cache_.size();
}
StatusOr<SP<OutOfLineStore::CachedSegmentFd>>
OutOfLineStore::GetOrOpenSegmentFd(uint64_t segment_id, bool writable) const {
  auto lookup = [&]() -> SP<CachedSegmentFd> {
    if (auto* e = FindPtr(fd_cache_, segment_id);
        e && (!writable || e->handle->writable)) {
      fd_lru_.splice(fd_lru_.begin(), fd_lru_, e->lru_it);
      return e->handle;
    }
    return nullptr;
  };
  {
    std::scoped_lock lk(fd_cache_mu_);
    if (auto h = lookup()) {
      return fd_cache_hits_.fetch_add(1, kRel), h;
    }
  }
  const string path = SegmentPath(segment_id);
  const int fd = OpenBlobFd(path, writable);
  if (fd < 0) {
    return writable ? IoErr("open blob append failed: " + path)
                    : Corrupt("missing blob segment: " + path);
  }
  fd_cache_misses_.fetch_add(1, kRel);
  auto fresh = std::make_shared<CachedSegmentFd>(fd, writable);
  Vec<SP<CachedSegmentFd>> dropped;
  std::scoped_lock lk(fd_cache_mu_);
  if (auto h = lookup()) {
    return dropped.push_back(std::move(fresh)), h;
  }
  if (auto* e = FindPtr(fd_cache_, segment_id); e != nullptr) {
    fd_lru_.splice(fd_lru_.begin(), fd_lru_, e->lru_it);
    dropped.push_back(std::exchange(e->handle, fresh));
    return fresh;
  }
  if (const size_t cap = max_cached_fds_.load(kRel); cap > 0) {
    fd_lru_.push_front(segment_id);
    fd_cache_.emplace(segment_id,
                      FdCacheEntry{.handle = fresh, .lru_it = fd_lru_.begin()});
    EvictFdCacheTo(fd_lru_, fd_cache_, cap, dropped);
  }
  return fresh;
}
void OutOfLineStore::InvalidateSegmentFd(uint64_t segment_id) const noexcept {
  SP<CachedSegmentFd> dropped;
  std::scoped_lock lk(fd_cache_mu_);
  if (const auto it = fd_cache_.find(segment_id); it != fd_cache_.end()) {
    fd_lru_.erase(it->second.lru_it);
    dropped = std::move(it->second.handle);
    fd_cache_.erase(it);
  }
}
void OutOfLineStore::ClearFdCache() const noexcept {
  Vec<SP<CachedSegmentFd>> dropped;
  std::scoped_lock lk(fd_cache_mu_);
  for (auto& [sid, e] : fd_cache_) {
    (void)sid;
    dropped.push_back(std::move(e.handle));
  }
  fd_cache_.clear();
  fd_lru_.clear();
}
Status OutOfLineStore::SyncParentDirectory() const {
  const fs::path dir = ParentDir(db_name_);
  if (platform::SyncDirectory(dir) != 0) {
    return IoErr("failed to fsync parent dir: " + dir.string());
  }
  dir_sync_count_.fetch_add(1, kRel);
  return kOk;
}
string OutOfLineStore::SegmentPath(uint64_t segment_id) const {
  return db_name_ + ".blob." + std::to_string(segment_id);
}
uint32_t OutOfLineStore::EffectiveChunkSize(size_t max_wal_payload) const {
  const uint32_t target =
      std::max<uint32_t>(256, chunk_target_bytes_.load(kRel));
  const size_t safe_wal = max_wal_payload > 1024 ? max_wal_payload - 1024 : 256;
  return static_cast<uint32_t>(
      std::max<size_t>(256, std::min<size_t>(target, safe_wal)));
}
Id OutOfLineStore::GenerateUniqueIdLocked() {
  static thread_local std::mt19937_64 rng([] {
    std::random_device rd;
    std::seed_seq seq{rd(), rd(), rd(), rd()};
    return std::mt19937_64(seq);
  }());
  for (;;) {
    Id id;
    const uint64_t lo = rng(), hi = rng();
    std::memcpy(id.bytes.data(), &lo, sizeof(lo));
    std::memcpy(id.bytes.data() + sizeof(lo), &hi, sizeof(hi));
    if (!id.IsZero() && !committed_disk_.contains(id) &&
        !committed_mem_.contains(id) &&
        !std::ranges::any_of(pending_by_txn_, [&](const auto& kv) {
          return kv.second.contains(id);
        })) {
      return id;
    }
  }
}
StatusOr<Id> OutOfLineStore::StagePendingValue(txn_id_t txn_id,
                                               string_view payload,
                                               uint32_t chunk_size,
                                               uint32_t* out_chunk_count,
                                               uint32_t* out_whole_crc32c) {
  RETURN_IF_FAIL(Req(!payload.empty(), "empty inline", SC::kInvalidArgument));
  RETURN_IF_FAIL(Req(chunk_size != 0, "chunk size <= 0", SC::kInvalidArgument));
  const auto ccount =
      static_cast<uint32_t>((payload.size() + chunk_size - 1) / chunk_size);
  const uint32_t whole_crc = Crc(payload);
  MemValueEntry entry;
  InitMeta(entry, payload.size(), chunk_size, ccount, whole_crc);
  const bool resident = ShouldKeepResident(entry.tx_charge, payload.size());
  uint64_t base_off = 0;
  if (!resident) {
    ASSIGN_OR_RETURN(SP<PendingSpillFile>, sf,
                     EnsureSpillFile<SP<PendingSpillFile>>(
                         dir_mu_,
                         [&](bool c) {
                           return c ? &pending_spill_by_txn_[txn_id]
                                    : FindPtr(pending_spill_by_txn_, txn_id);
                         },
                         [&] { return OpenPendingSpillFile(); }));
    RETURN_IF_FAIL(sf->Append(payload, &base_off));
    entry.spill_file = std::move(sf);
  }
  for (size_t pos = 0; pos < payload.size();) {
    const size_t n = std::min<size_t>(chunk_size, payload.size() - pos);
    const string_view s = payload.substr(pos, n);
    entry.chunks.push_back({.data = resident ? string(s) : string(),
                            .spill_offset = resident ? 0 : base_off + pos,
                            .length = static_cast<uint32_t>(n),
                            .crc32c = Crc(s)});
    pos += n;
  }
  auto sp = std::make_shared<MemValueEntry>(std::move(entry));
  Id id;
  {
    std::scoped_lock lk(dir_mu_);
    id = GenerateUniqueIdLocked();
    pending_by_txn_[txn_id].emplace(id, std::move(sp));
  }
  logical_bytes_written_.fetch_add(payload.size(), kRel);
  if (out_chunk_count != nullptr) {
    *out_chunk_count = ccount;
  }
  if (out_whole_crc32c != nullptr) {
    *out_whole_crc32c = whole_crc;
  }
  return id;
}
void OutOfLineStore::CommitTxn(txn_id_t txn_id) {
  SP<PendingSpillFile> dropped_spill;
  std::scoped_lock lk(dir_mu_);
  dropped_spill = PopMap(pending_spill_by_txn_, txn_id);
  auto tx_map = PopMap(pending_by_txn_, txn_id);
  if (tx_map.empty()) {
    return;
  }
  const uint64_t epoch = ++commit_epoch_;
  for (auto& [id, entry] : tx_map) {
    entry->commit_epoch = epoch;
    committed_mem_.emplace(id, std::move(entry));
  }
}
uint64_t OutOfLineStore::CurrentCommitEpoch() const {
  std::scoped_lock lk(dir_mu_);
  return commit_epoch_;
}
void OutOfLineStore::AbortTxn(txn_id_t txn_id) {
  decltype(pending_by_txn_)::mapped_type dropped;
  SP<PendingSpillFile> dropped_spill;
  std::scoped_lock lk(dir_mu_);
  dropped_spill = PopMap(pending_spill_by_txn_, txn_id);
  dropped = PopMap(pending_by_txn_, txn_id);
}
SP<const OutOfLineGenerationPin> OutOfLineStore::AcquirePin() {
  std::scoped_lock lk(dir_mu_);
  auto pin = std::make_shared<OutOfLineGenerationPin>();
  pin->segment_ids = CollectKeys<Vec<uint64_t>>(segments_);
  std::erase_if(active_pins_, [](const auto& wp) { return wp.expired(); });
  active_pins_.push_back(pin);
  return pin;
}
StatusOr<uint64_t> OutOfLineStore::LogicalLength(txn_id_t txn_id,
                                                 const Id& id) const {
  std::scoped_lock lk(dir_mu_);
  if (auto m = FindMem(txn_id, id, pending_by_txn_, committed_mem_);
      m != nullptr) {
    return m->total_length;
  }
  if (const auto* d = FindPtr(committed_disk_, id); d != nullptr) {
    return d->total_length;
  }
  return Corrupt("out-of-line value id not found: " + id.ToHex());
}
Status OutOfLineStore::ReadChunkFromDisk(const Id& id, uint32_t chunk_no,
                                         const ChunkLoc& loc,
                                         string* out) const {
  ASSIGN_OR_RETURN(SP<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(loc.segment_id, false));
  RETURN_IF_FAIL(Req(
      loc.frame_length >= kOvh &&
          loc.frame_length == kOvh + static_cast<uint64_t>(loc.payload_length),
      "bad blob frame length"));
  string frame(loc.frame_length, '\0');
  RETURN_IF_FAIL(ReadAllAt(seg_fd->fd, frame.data(), frame.size(), loc.offset));
  string_view view(frame);
  uint32_t mag = 0, dchunk = 0, plen = 0, scrc = 0;
  uint8_t ver = 0;
  Id did;
  RETURN_IF_FAIL(Req(GetLe(&view, &mag, &ver) && mag == kFrameMagic &&
                         ver == kFrameVersion && GetId(&view, &did) &&
                         did == id && GetLe(&view, &dchunk, &plen) &&
                         dchunk == chunk_no && plen == loc.payload_length &&
                         view.size() == plen + kFtr,
                     "corrupt blob frame header"));
  const string_view pay = view.substr(0, plen);
  string_view tail = view.substr(plen);
  const uint32_t crc = Crc32cOf(frame.data() + 4, frame.size() - 4 - kFtr);
  RETURN_IF_FAIL(Req(GetLe(&tail, &scrc) && crc == scrc && crc == loc.crc32c,
                     "blob frame CRC mismatch"));
  out->assign(pay);
  chunks_read_.fetch_add(1, kRel);
  bytes_read_.fetch_add(pay.size(), kRel);
  return kOk;
}
StatusOr<string> OutOfLineStore::ReadRange(txn_id_t txn_id, const Id& id,
                                           uint64_t offset,
                                           uint64_t count) const {
  uint64_t total = 0;
  uint32_t csize = 0;
  SP<const MemValueEntry> mem;
  Vec<ChunkLoc> dchunks;
  {
    std::scoped_lock lk(dir_mu_);
    mem = FindMem(txn_id, id, pending_by_txn_, committed_mem_);
    if (mem != nullptr) {
      total = mem->total_length;
      csize = mem->chunk_size;
    } else if (const auto* d = FindPtr(committed_disk_, id); d != nullptr) {
      total = d->total_length;
      csize = d->chunk_size;
      dchunks = d->chunks;
    } else {
      return Corrupt("out-of-line id not found: " + id.ToHex());
    }
  }
  RETURN_IF_FAIL(Req(offset <= total && count <= total - offset,
                     "read out of bounds", SC::kInvalidArgument));
  if (count == 0) {
    return string();
  }
  const size_t nchunks = mem != nullptr ? mem->chunks.size() : dchunks.size();
  const auto first = static_cast<uint32_t>(offset / csize),
             last = static_cast<uint32_t>((offset + count - 1) / csize);
  RETURN_IF_FAIL(Req(last < nchunks, "chunk table truncated"));
  string out, scratch;
  out.reserve(count);
  for (uint32_t c = first; c <= last && count > 0; ++c) {
    string_view view;
    if (mem != nullptr) {
      const MemChunk& mc = mem->chunks[c];
      if (mem->spill_file != nullptr) {
        RETURN_IF_FAIL(ReadSpillChecked(
            mem->spill_file, mc.spill_offset, mc.length, mc.crc32c, &scratch,
            "closed pending spill", "spilled chunk CRC mismatch"));
        view = scratch;
      } else {
        RETURN_IF_FAIL(
            Req(Crc(mc.data) == mc.crc32c, "mem chunk CRC mismatch"));
        view = mc.data;
      }
      chunks_read_.fetch_add(1, kRel);
    } else {
      RETURN_IF_FAIL(ReadChunkFromDisk(id, c, dchunks[c], &scratch));
      view = scratch;
    }
    const auto in_c = static_cast<size_t>(offset % csize);
    RETURN_IF_FAIL(Req(in_c <= view.size(), "chunk shorter than offset"));
    const size_t take = std::min<size_t>(count, view.size() - in_c);
    out.append(view.data() + in_c, take);
    if (mem != nullptr) {
      bytes_read_.fetch_add(take, kRel);
    }
    offset += take;
    count -= take;
  }
  return out;
}
StatusOr<string> OutOfLineStore::ReadFull(txn_id_t txn_id, const Id& id,
                                          uint64_t expected_length) const {
  ASSIGN_OR_RETURN(uint64_t, len, LogicalLength(txn_id, id));
  RETURN_IF_FAIL(
      Req(len == expected_length, "out-of-line value length mismatch"));
  return ReadRange(txn_id, id, 0, len);
}
bool OutOfLineStore::HasCommittedValue(const Id& id,
                                       uint64_t expected_length) const {
  const StatusOr<uint64_t> len = LogicalLength(0, id);
  return len.HasValue() && len.Value() == expected_length;
}
Status OutOfLineStore::VerifyAll() const {
  Vec<std::tuple<Id, uint64_t, uint32_t>> items;
  {
    std::scoped_lock lk(dir_mu_);
    items.reserve(committed_mem_.size() + committed_disk_.size());
    for (const auto& [id, e] : committed_mem_) {
      items.emplace_back(id, e->total_length, e->whole_crc32c);
    }
    for (const auto& [id, e] : committed_disk_) {
      items.emplace_back(id, e.total_length, e.whole_crc32c);
    }
  }
  for (const auto& [id, len, crc] : items) {
    ASSIGN_OR_RETURN(string, data, ReadFull(0, id, len));
    if (Crc(data) != crc) {
      return Corrupt("out-of-line whole-value CRC32C mismatch for " +
                     id.ToHex());
    }
  }
  return kOk;
}
Status OutOfLineStore::StageRecoveryChunk(txn_id_t owner, const Id& id,
                                          uint32_t chunk_no,
                                          string_view payload) {
  constexpr const char* kDup = "conflicting duplicate WAL value chunk";
  SP<PendingSpillFile> sf;
  uint64_t dup_off = 0;
  uint32_t dup_len = 0, dup_crc = 0;
  bool verify_dup = false;
  {
    std::scoped_lock lk(dir_mu_);
    auto* om = FindPtr(recovery_staging_, owner);
    auto* p = om != nullptr ? FindPtr(*om, id) : nullptr;
    if (p != nullptr) {
      sf = p->spill_file;
      if (const auto* ex = FindPtr(p->chunks, chunk_no); ex != nullptr) {
        if (!ex->spilled) {
          return Req(ex->data == payload, kDup);
        }
        dup_off = ex->spill_offset;
        dup_len = ex->length;
        dup_crc = ex->crc32c;
        verify_dup = true;
      }
    }
  }
  const uint32_t pcrc = Crc(payload);
  if (verify_dup) {
    string buf;
    RETURN_IF_FAIL(Req(dup_len == payload.size() && dup_crc == pcrc, kDup));
    RETURN_IF_FAIL(
        ReadSpillChecked(sf, dup_off, dup_len, dup_crc, &buf, kDup, kDup));
    return Req(buf == payload, kDup);
  }
  RecoveryChunk rc;
  rc.length = static_cast<uint32_t>(payload.size());
  rc.crc32c = pcrc;
  SP<PendingSpillFile> spill;
  if (ShouldKeepResident(rc.tx_charge, payload.size())) {
    rc.data.assign(payload);
  } else {
    ASSIGN_OR_RETURN(SP<PendingSpillFile>, sf_resolved,
                     EnsureSpillFile<SP<PendingSpillFile>>(
                         dir_mu_,
                         [&](bool c) -> SP<PendingSpillFile>* {
                           if (c) {
                             return &recovery_staging_[owner][id].spill_file;
                           }
                           auto* om = FindPtr(recovery_staging_, owner);
                           auto* p = om != nullptr ? FindPtr(*om, id) : nullptr;
                           return p != nullptr ? &p->spill_file : nullptr;
                         },
                         [&] { return OpenPendingSpillFile(); }));
    spill = std::move(sf_resolved);
    RETURN_IF_FAIL(spill->Append(payload, &rc.spill_offset));
    rc.spilled = true;
  }
  std::scoped_lock lk(dir_mu_);
  auto& pending = recovery_staging_[owner][id];
  if (spill != nullptr && pending.spill_file == nullptr) {
    pending.spill_file = std::move(spill);
  }
  pending.chunks.emplace(chunk_no, std::move(rc));
  return kOk;
}
Status OutOfLineStore::SealRecoveryValue(txn_id_t owner, const Id& id,
                                         uint64_t total_length,
                                         uint32_t chunk_size,
                                         uint32_t chunk_count,
                                         uint32_t whole_crc32c) {
  RETURN_IF_FAIL(Req(total_length != 0 && chunk_size != 0 && chunk_count != 0,
                     "bad WAL seal meta"));
  RecoveryPending staged;
  {
    std::scoped_lock lk(dir_mu_);
    const auto* d = FindPtr(committed_disk_, id);
    const auto* m = FindPtr(committed_mem_, id);
    if (d != nullptr || m != nullptr) {
      const bool ok = d != nullptr ? MetaMatches(*d, total_length, chunk_size,
                                                 chunk_count, whole_crc32c)
                                   : MetaMatches(**m, total_length, chunk_size,
                                                 chunk_count, whole_crc32c);
      RETURN_IF_FAIL(Req(ok, "WAL ValueSeal conflict"));
      if (auto* om = FindPtr(recovery_staging_, owner); om != nullptr) {
        staged = PopMap(*om, id);
      }
      return kOk;
    }
    const auto oit = recovery_staging_.find(owner);
    const auto vit = oit != recovery_staging_.end()
                         ? oit->second.find(id)
                         : decltype(oit->second)::iterator{};
    RETURN_IF_FAIL(
        Req(oit != recovery_staging_.end() && vit != oit->second.end(),
            "WAL ValueSeal missing chunks"));
    staged = std::move(vit->second);
    oit->second.erase(vit);
    if (oit->second.empty()) {
      recovery_staging_.erase(oit);
    }
  }
  RETURN_IF_FAIL(Req(staged.chunks.size() == chunk_count,
                     "WAL ValueSeal chunk count mismatch"));
  const bool spilled = staged.spill_file != nullptr;
  MemValueEntry entry;
  InitMeta(entry, total_length, chunk_size, chunk_count, whole_crc32c);
  uint64_t sum = 0;
  Crc32c hasher;
  string buf;
  for (uint32_t i = 0; i < chunk_count; ++i) {
    auto* rc = FindPtr(staged.chunks, i);
    RETURN_IF_FAIL(Req(
        rc != nullptr && ValidChunkLen(i, chunk_count, chunk_size, rc->length),
        "invalid or missing WAL value chunk"));
    sum += rc->length;
    MemChunk mc{.data = {},
                .spill_offset = rc->spill_offset,
                .length = rc->length,
                .crc32c = rc->crc32c};
    if (rc->spilled) {
      RETURN_IF_FAIL(ReadSpillChecked(
          staged.spill_file, rc->spill_offset, rc->length, rc->crc32c, &buf,
          "missing recovery spill", "recovery spill CRC mismatch"));
      hasher.Update(buf.data(), buf.size());
    } else {
      hasher.Update(rc->data.data(), rc->data.size());
      if (spilled) {
        RETURN_IF_FAIL(staged.spill_file->Append(rc->data, &mc.spill_offset));
        rc->data.clear();
        rc->data.shrink_to_fit();
        rc->tx_charge.ReleaseAll();
      } else {
        rc->tx_charge.TransferTo(entry.tx_charge, rc->tx_charge.Bytes());
        mc.data = std::move(rc->data);
      }
    }
    entry.chunks.push_back(std::move(mc));
  }
  RETURN_IF_FAIL(Req(sum == total_length && hasher.Finalize() == whole_crc32c,
                     "WAL ValueSeal CRC mismatch"));
  if (spilled) {
    entry.spill_file = std::move(staged.spill_file);
  }
  std::scoped_lock lk(dir_mu_);
  entry.commit_epoch = ++commit_epoch_;
  committed_mem_.emplace(
      id, std::make_shared<const MemValueEntry>(std::move(entry)));
  return kOk;
}
void OutOfLineStore::DiscardRecoveryStaging() {
  decltype(recovery_staging_) dropped;
  std::scoped_lock lk(dir_mu_);
  dropped = std::exchange(recovery_staging_, {});
}
Status OutOfLineStore::AppendFrameToSegment(
    uint64_t segment_id, uint64_t offset, const Id& id, uint32_t chunk_no,
    string_view payload, uint32_t* out_crc, uint32_t* out_frame_len) const {
  ASSIGN_OR_RETURN(SP<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(segment_id, true));
  string frame;
  frame.reserve(kOvh + payload.size());
  AppendFrameHeader(&frame, id, chunk_no,
                    static_cast<uint32_t>(payload.size()));
  frame.append(payload);
  return WriteCoalescedFrame(seg_fd->fd, offset, frame, out_crc, out_frame_len);
}
Status OutOfLineStore::AppendSpilledFrameToSegment(
    uint64_t segment_id, uint64_t offset, const Id& id, uint32_t chunk_no,
    int spill_fd, uint64_t spill_offset, uint32_t payload_len,
    uint32_t expected_payload_crc, uint32_t* out_crc,
    uint32_t* out_frame_len) const {
  RETURN_IF_FAIL(Req(spill_fd >= 0, "closed pending spill on pack"));
  ASSIGN_OR_RETURN(SP<CachedSegmentFd>, seg_fd,
                   GetOrOpenSegmentFd(segment_id, true));
  constexpr size_t kMaxCoal = size_t{16} << 20;
  if (payload_len <= kMaxCoal) {
    bool oom = false;
    try {
      string frame;
      frame.reserve(kOvh + payload_len);
      AppendFrameHeader(&frame, id, chunk_no, payload_len);
      const size_t pos = frame.size();
      frame.resize(pos + payload_len);
      if (payload_len > 0) {
        RETURN_IF_FAIL(ReadSpillAllAt(spill_fd, frame.data() + pos, payload_len,
                                      spill_offset));
      }
      RETURN_IF_FAIL(
          Req(Crc32cOf(frame.data() + pos, payload_len) == expected_payload_crc,
              "spilled chunk CRC mismatch on pack"));
      return WriteCoalescedFrame(seg_fd->fd, offset, frame, out_crc,
                                 out_frame_len);
    } catch (const std::bad_alloc&) {
      oom = true;
    }
    (void)oom;
  }
  string hdr;
  hdr.reserve(kHdr);
  AppendFrameHeader(&hdr, id, chunk_no, payload_len);
  RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, hdr.data(), hdr.size(), offset));
  Crc32c fh, ph;
  fh.Update(hdr.data() + 4, hdr.size() - 4);
  string buf(std::min<size_t>(size_t{64} * 1024, payload_len), '\0');
  for (size_t done = 0; done < payload_len;) {
    const size_t n = std::min<size_t>(buf.size(), payload_len - done);
    RETURN_IF_FAIL(
        ReadSpillAllAt(spill_fd, buf.data(), n, spill_offset + done));
    ph.Update(buf.data(), n);
    fh.Update(buf.data(), n);
    RETURN_IF_FAIL(WriteAllAt(seg_fd->fd, buf.data(), n, offset + kHdr + done));
    done += n;
  }
  RETURN_IF_FAIL(
      Req(ph.Finalize() == expected_payload_crc, "spilled chunk CRC mismatch"));
  const uint32_t fcrc = fh.Finalize();
  RETURN_IF_FAIL(
      WriteAllAt(seg_fd->fd, &fcrc, sizeof(fcrc), offset + kHdr + payload_len));
  return *out_crc = fcrc,
         *out_frame_len = static_cast<uint32_t>(kOvh + payload_len), kOk;
}
void OutOfLineStore::DrainMutableMapsOutsideLock(
    decltype(committed_mem_)* cm_out, decltype(pending_by_txn_)* pt_out,
    decltype(pending_spill_by_txn_)* ps_out,
    decltype(recovery_staging_)* rs_out) noexcept {
  *cm_out = std::exchange(committed_mem_, {});
  *pt_out = std::exchange(pending_by_txn_, {});
  *ps_out = std::exchange(pending_spill_by_txn_, {});
  *rs_out = std::exchange(recovery_staging_, {});
}
Status OutOfLineStore::SyncDirtySegmentsAndDir(const SegSet& dirty) const {
  for (const uint64_t sid : dirty) {
    ASSIGN_OR_RETURN(SP<CachedSegmentFd>, seg_fd,
                     GetOrOpenSegmentFd(sid, true));
    if (platform::DataSync(seg_fd->fd) != 0) {
      return IoErr("failed to fsync blob segment: " + SegmentPath(sid));
    }
  }
  return dirty.empty() ? Status(kOk) : SyncParentDirectory();
}
Status OutOfLineStore::PackCommittedToSegments() {
  std::scoped_lock pack_lock(pack_mu_);
  Vec<std::pair<Id, SP<const MemValueEntry>>> to_pack;
  uint64_t cur_seg = 0, cur_off = 0, next_seg = 1;
  {
    std::scoped_lock lk(dir_mu_);
    if (committed_mem_.empty()) {
      return kOk;
    }
    to_pack.assign(committed_mem_.begin(), committed_mem_.end());
    ResolveActiveSeg(segments_, active_segment_id_, &cur_seg, &cur_off);
    next_seg = next_segment_id_;
  }
  const size_t seg_cap = std::max<size_t>(4096, segment_capacity_.load(kRel));
  UMap<uint64_t, SegmentMeta> updated;
  SegSet dirty;
  Vec<std::pair<Id, DiskValueEntry>> packed;
  packed.reserve(to_pack.size());
  auto get_seg = [&](uint64_t sid) -> SegmentMeta& {
    if (auto* u = FindPtr(updated, sid); u != nullptr) {
      return *u;
    }
    std::scoped_lock lk(dir_mu_);
    if (const auto* ex = FindPtr(segments_, sid); ex != nullptr) {
      return updated.emplace(sid, *ex).first->second;
    }
    return GetOrInitSeg(updated, sid);
  };
  uint64_t packed_bytes = 0;
  for (const auto& [id, mem_sp] : to_pack) {
    const MemValueEntry& mem = *mem_sp;
    DiskValueEntry disk;
    InitMeta(disk, mem.total_length, mem.chunk_size, mem.chunk_count,
             mem.whole_crc32c);
    disk.commit_epoch = mem.commit_epoch;
    for (uint32_t c = 0; c < mem.chunks.size(); ++c) {
      const MemChunk& mc = mem.chunks[c];
      const auto plen = static_cast<uint32_t>(
          mem.spill_file != nullptr ? mc.length : mc.data.size());
      ChunkLoc loc;
      RETURN_IF_FAIL(PlaceAndRecordChunk(
          plen, seg_cap, &cur_seg, &cur_off, &next_seg, get_seg,
          [&](uint64_t sid, uint64_t off, uint32_t* crc, uint32_t* wlen) {
            return mem.spill_file != nullptr
                       ? AppendSpilledFrameToSegment(
                             sid, off, id, c, mem.spill_file->fd,
                             mc.spill_offset, mc.length, mc.crc32c, crc, wlen)
                       : AppendFrameToSegment(sid, off, id, c, mc.data, crc,
                                              wlen);
          },
          &loc, &dirty, &packed_bytes));
      disk.chunks.push_back(loc);
    }
    packed.emplace_back(id, std::move(disk));
  }
  RETURN_IF_FAIL(SyncDirtySegmentsAndDir(dirty));
  {
    std::scoped_lock lk(dir_mu_);
    for (const auto& [sid, m] : updated) {
      segments_.insert_or_assign(sid, m);
    }
    active_segment_id_ = cur_seg;
    next_segment_id_ = std::max(next_segment_id_, next_seg);
    const uint64_t epoch = ++commit_epoch_;
    for (auto& [id, disk] : packed) {
      if (disk.commit_epoch == 0) {
        disk.commit_epoch = epoch;
      }
      committed_disk_.emplace(id, std::move(disk));
      committed_mem_.erase(id);
    }
  }
  initial_pack_bytes_.fetch_add(packed_bytes, kRel);
  return kOk;
}
Status OutOfLineStore::SerializeDirectory(string* out) const {
  out->clear();
  uint64_t next_seg = 1, active_seg = 0;
  Vec<SegmentMeta> segs;
  Vec<std::pair<Id, DiskValueEntry>> disks;
  {
    std::scoped_lock lk(dir_mu_);
    next_seg = next_segment_id_;
    active_seg = active_segment_id_;
    segs.reserve(segments_.size());
    for (const auto& [sid, m] : segments_) {
      (void)sid;
      segs.push_back(m);
    }
    disks.assign(committed_disk_.begin(), committed_disk_.end());
  }
  std::ranges::sort(segs, {}, &SegmentMeta::segment_id);
  PutLe(out, kDirectoryMagic, kDirectoryVersion, next_seg, active_seg,
        static_cast<uint32_t>(segs.size()));
  for (const auto& m : segs) {
    PutLe(out, m.segment_id, m.committed_end, m.stored_frame_bytes,
          static_cast<uint8_t>(m.sealed ? 1 : 0));
  }
  PutLe(out, static_cast<uint32_t>(disks.size()));
  for (const auto& [id, e] : disks) {
    PutId(out, id);
    PutLe(out, e.total_length, e.chunk_size, e.chunk_count, e.whole_crc32c);
    for (const ChunkLoc& l : e.chunks) {
      PutLe(out, l.segment_id, l.offset, l.frame_length, l.payload_length,
            l.crc32c);
    }
  }
  const_cast<std::atomic<uint64_t>&>(directory_bytes_written_)
      .fetch_add(out->size(), kRel);
  return kOk;
}
Status OutOfLineStore::LoadDirectory(string_view data) {
  uint32_t magic = 0, ver = 0, nseg = 0, nval = 0;
  uint64_t next_seg = 1, active_seg = 0, max_seg = 0;
  RETURN_IF_FAIL(Req(
      GetLe(&data, &magic, &ver, &next_seg, &active_seg, &nseg) &&
          magic == kDirectoryMagic && ver == kDirectoryVersion && next_seg != 0,
      "bad directory header"));
  RETURN_IF_FAIL(Req(nseg <= data.size() / 25, "segment count overflow"));
  UMap<uint64_t, SegmentMeta> loaded_segs;
  loaded_segs.reserve(nseg);
  Vec<std::pair<string, uint64_t>> to_trunc;
  for (uint32_t i = 0; i < nseg; ++i) {
    SegmentMeta m;
    uint8_t sealed = 0;
    RETURN_IF_FAIL(Req(GetLe(&data, &m.segment_id, &m.committed_end,
                             &m.stored_frame_bytes, &sealed) &&
                           m.segment_id != 0 && m.committed_end <= INT64_MAX &&
                           m.stored_frame_bytes <= m.committed_end,
                       "bad segment manifest"));
    m.sealed = sealed != 0;
    max_seg = std::max(max_seg, m.segment_id);
    const string path = SegmentPath(m.segment_id);
    const page_detail::UniqueFd sfd(OpenBlobFd(path, false));
    if (sfd.fd < 0) {
      return Corrupt("missing blob segment: " + path);
    }
    int64_t fsz = 0;
    if (platform::FileSize(sfd.fd, &fsz) != 0 || fsz < 0 ||
        std::cmp_less(fsz, m.committed_end)) {
      return Corrupt("truncated blob segment: " + path);
    }
    if (std::cmp_greater(fsz, m.committed_end)) {
      to_trunc.emplace_back(path, m.committed_end);
    }
    RETURN_IF_FAIL(
        Req(loaded_segs.emplace(m.segment_id, m).second, "dup segment id"));
  }
  RETURN_IF_FAIL(Req(next_seg > max_seg &&
                         (active_seg == 0 || loaded_segs.contains(active_seg)),
                     "bad directory segment ids"));
  constexpr size_t kLocB = 28;
  RETURN_IF_FAIL(
      Req(GetLe(&data, &nval) && nval <= data.size() / (kIdBytes + 20 + kLocB),
          "bad directory value count"));
  decltype(committed_disk_) loaded_vals;
  loaded_vals.reserve(nval);
  for (uint32_t i = 0; i < nval; ++i) {
    Id id;
    DiskValueEntry e;
    RETURN_IF_FAIL(Req(
        GetId(&data, &id) &&
            GetLe(&data, &e.total_length, &e.chunk_size, &e.chunk_count,
                  &e.whole_crc32c) &&
            e.chunk_count != 0 && e.chunk_size != 0 && e.total_length != 0 &&
            ((e.total_length - 1) / e.chunk_size) + 1 == e.chunk_count &&
            e.chunk_count <= data.size() / kLocB,
        "bad value metadata"));
    e.chunks.reserve(e.chunk_count);
    uint64_t sum = 0;
    for (uint32_t c = 0; c < e.chunk_count; ++c) {
      ChunkLoc l;
      RETURN_IF_FAIL(Req(
          GetLe(&data, &l.segment_id, &l.offset, &l.frame_length,
                &l.payload_length, &l.crc32c) &&
              ValidChunkLen(c, e.chunk_count, e.chunk_size, l.payload_length) &&
              l.frame_length == kOvh + static_cast<uint64_t>(l.payload_length),
          "bad chunk location"));
      const auto* s = FindPtr(loaded_segs, l.segment_id);
      RETURN_IF_FAIL(Req(s != nullptr && l.offset <= s->committed_end &&
                             l.frame_length <= s->committed_end - l.offset,
                         "chunk exceeds committed_end"));
      sum += l.payload_length;
      e.chunks.push_back(l);
    }
    RETURN_IF_FAIL(Req(
        sum == e.total_length && loaded_vals.emplace(id, std::move(e)).second,
        "bad or dup value entry"));
  }
  RETURN_IF_FAIL(Req(data.empty(), "trailing directory bytes"));
  {
    decltype(committed_mem_) cm;
    decltype(pending_by_txn_) pt;
    decltype(pending_spill_by_txn_) ps;
    decltype(recovery_staging_) rs;
    std::scoped_lock lk(dir_mu_);
    next_segment_id_ = next_seg;
    active_segment_id_ = active_seg;
    segments_ = std::move(loaded_segs);
    committed_disk_ = std::move(loaded_vals);
    DrainMutableMapsOutsideLock(&cm, &pt, &ps, &rs);
  }
  ClearFdCache();
  for (const auto& [path, end] : to_trunc) {
    std::error_code ec;
    fs::resize_file(path, end, ec);
    if (ec) {
      LOG(WARN) << "LoadDirectory: truncate " << path << ": " << ec.message();
    }
  }
  SweepOrphanSegments();
  return kOk;
}
void OutOfLineStore::SweepOrphanSegments() {
  SegSet ref, pinned;
  {
    std::scoped_lock lk(dir_mu_);
    ref = CollectKeys<SegSet>(segments_);
    pinned = CollectPinnedSegmentsLocked();
  }
  const string db = fs::path(db_name_).filename().string();
  if (db.empty()) {
    return;
  }
  const fs::path dir = ParentDir(db_name_);
  const string pfx = db + ".blob.";
  std::error_code dir_ec;
  for (fs::directory_iterator it(dir, dir_ec), end; !dir_ec && it != end;
       it.increment(dir_ec)) {
    std::error_code fec;
    const string fn = it->path().filename().string();
    if (!it->is_regular_file(fec) || fec || !fn.starts_with(pfx) ||
        fn.size() <= pfx.size()) {
      continue;
    }
    const string_view suf(fn.data() + pfx.size(), fn.size() - pfx.size());
    uint64_t sid = 0;
    const auto [ptr, pec] =
        std::from_chars(suf.data(), suf.data() + suf.size(), sid, 10);
    if (pec == std::errc{} && ptr == suf.data() + suf.size() &&
        !ref.contains(sid) && !pinned.contains(sid)) {
      InvalidateSegmentFd(sid);
      TryRemoveSegmentFile(it->path(), "SweepOrphanSegments", "");
    }
  }
  if (dir_ec) {
    LOG(WARN) << "SweepOrphanSegments: " << dir.string() << ": "
              << dir_ec.message();
  }
}
void OutOfLineStore::ResetInMemory() {
  ClearFdCache();
  {
    decltype(committed_mem_) cm;
    decltype(pending_by_txn_) pt;
    decltype(pending_spill_by_txn_) ps;
    decltype(recovery_staging_) rs;
    std::scoped_lock lk(dir_mu_);
    next_segment_id_ = 1;
    active_segment_id_ = 0;
    commit_epoch_ = 0;
    segments_.clear();
    committed_disk_.clear();
    DrainMutableMapsOutsideLock(&cm, &pt, &ps, &rs);
  }
  ClearDeferredUnlinks(this);
}
SegSet OutOfLineStore::CollectPinnedSegmentsLocked() const {
  SegSet pinned;
  for (const auto& wp : active_pins_) {
    if (auto sp = wp.lock()) {
      pinned.insert(sp->segment_ids.begin(), sp->segment_ids.end());
    }
  }
  return pinned;
}
StatusOr<OutOfLineGcResult> OutOfLineStore::CompactForGc(
    const std::unordered_set<Id, OutOfLineValueIdHash>& live_ids,
    size_t move_budget_bytes, const SegSet& extra_pinned_segments,
    uint64_t gc_cutoff_epoch) {
  RETURN_IF_FAIL(PackCommittedToSegments());
  std::scoped_lock pack_lock(pack_mu_);
  OutOfLineGcResult res;
  struct Task {
    Id id;
    uint32_t idx{0};
    ChunkLoc src, dst;
  };
  struct Cand {
    uint64_t sid, live, stored;
  };
  Vec<Id> dead_ids;
  SegSet dropped, compact;
  Vec<Task> tasks;
  UMap<uint64_t, SegmentMeta> updated;
  uint64_t cur_seg = 0, cur_off = 0, next_seg = 1;
  {
    std::shared_lock<std::shared_mutex> lk(dir_mu_);
    SegSet pinned = CollectPinnedSegmentsLocked();
    pinned.insert(extra_pinned_segments.begin(), extra_pinned_segments.end());
    const uint64_t active_seg = active_segment_id_;
    next_seg = next_segment_id_;
    UMap<uint64_t, uint64_t> live_by_seg;
    Vec<const decltype(committed_disk_)::value_type*> survivors;
    survivors.reserve(committed_disk_.size());
    for (const auto& kv : committed_disk_) {
      const bool pin = std::ranges::any_of(
          kv.second.chunks,
          [&](const auto& l) { return pinned.contains(l.segment_id); });
      if (!live_ids.contains(kv.first) && !pin &&
          kv.second.commit_epoch <= gc_cutoff_epoch) {
        ++res.dead_values_removed;
        dead_ids.push_back(kv.first);
        continue;
      }
      ++res.live_values;
      survivors.push_back(&kv);
      for (const ChunkLoc& l : kv.second.chunks) {
        live_by_seg[l.segment_id] += l.frame_length;
      }
    }
    Vec<Cand> cands;
    for (const auto& [sid, m] : segments_) {
      if (sid == active_seg || !m.sealed || pinned.contains(sid)) {
        ++res.segments_inherited;
        continue;
      }
      const auto* lp = FindPtr(live_by_seg, sid);
      const uint64_t lb = lp != nullptr ? *lp : 0;
      if (lb == 0) {
        dropped.insert(sid);
        ++res.segments_dropped_empty;
      } else if (m.stored_frame_bytes > 0 && lb <= m.stored_frame_bytes / 4) {
        cands.push_back(
            {.sid = sid, .live = lb, .stored = m.stored_frame_bytes});
      } else {
        ++res.segments_inherited;
      }
    }
    // Sort by ascending L / (S - L) with exact 128-bit cross-multiplication.
    std::ranges::sort(cands, [](const Cand& a, const Cand& b) {
      const auto lhs = static_cast<__uint128_t>(a.live) * (b.stored - b.live);
      const auto rhs = static_cast<__uint128_t>(b.live) * (a.stored - a.live);
      return lhs != rhs ? lhs < rhs : a.sid < b.sid;
    });
    uint64_t planned = 0;
    for (const Cand& c : cands) {
      if (planned + c.live <= move_budget_bytes) {
        compact.insert(c.sid);
        planned += c.live;
      } else {
        ++res.segments_inherited;
      }
    }
    ResolveActiveSeg(segments_, active_seg, &cur_seg, &cur_off);
    if (cur_seg != 0 && !compact.empty()) {
      updated.emplace(cur_seg, segments_.at(cur_seg));
    }
    if (!compact.empty()) {
      for (const auto* kv : survivors) {
        for (uint32_t c = 0; c < kv->second.chunks.size(); ++c) {
          if (compact.contains(kv->second.chunks[c].segment_id)) {
            tasks.push_back({.id = kv->first,
                             .idx = c,
                             .src = kv->second.chunks[c],
                             .dst = {}});
          }
        }
      }
    }
  }
  if (!tasks.empty()) {
    const size_t seg_cap = std::max<size_t>(4096, segment_capacity_.load(kRel));
    SegSet dirty;
    string buf;
    for (Task& t : tasks) {
      RETURN_IF_FAIL(ReadChunkFromDisk(t.id, t.idx, t.src, &buf));
      RETURN_IF_FAIL(PlaceAndRecordChunk(
          static_cast<uint32_t>(buf.size()), seg_cap, &cur_seg, &cur_off,
          &next_seg,
          [&](uint64_t sid) -> auto& { return GetOrInitSeg(updated, sid); },
          [&](uint64_t sid, uint64_t off, uint32_t* crc, uint32_t* wlen) {
            return AppendFrameToSegment(sid, off, t.id, t.idx, buf, crc, wlen);
          },
          &t.dst, &dirty, &res.bytes_relocated));
    }
    RETURN_IF_FAIL(SyncDirtySegmentsAndDir(dirty));
  }
  auto& rec = res.reclaimable_segment_ids;
  rec.assign(dropped.begin(), dropped.end());
  rec.insert(rec.end(), compact.begin(), compact.end());
  res.segments_compacted = compact.size();
  {
    std::unique_lock lk(dir_mu_);
    for (const Id& id : dead_ids) {
      committed_disk_.erase(id);
    }
    for (const Task& t : tasks) {
      if (auto* d = FindPtr(committed_disk_, t.id);
          d != nullptr && t.idx < d->chunks.size()) {
        d->chunks[t.idx] = t.dst;
      }
    }
    for (const uint64_t sid : rec) {
      segments_.erase(sid);
    }
    for (const auto& [sid, m] : updated) {
      segments_.insert_or_assign(sid, m);
    }
    active_segment_id_ = cur_seg;
    next_segment_id_ = std::max(next_segment_id_, next_seg);
  }
  gc_relocated_bytes_.fetch_add(res.bytes_relocated, kRel);
  return res;
}
void OutOfLineStore::UnlinkReclaimableSegments(
    const Vec<uint64_t>& segment_ids) {
  SegSet active, pinned;
  {
    std::scoped_lock lk(dir_mu_);
    pinned = CollectPinnedSegmentsLocked();
    active = CollectKeys<SegSet>(segments_);
  }
  SegSet to_unlink(segment_ids.begin(), segment_ids.end());
  {
    auto& reg = UnlinkRegistry();
    std::scoped_lock lk(reg.mu);
    const SegSet prev = PopMap(reg.pending, this);
    to_unlink.insert(prev.begin(), prev.end());
  }
  SegSet retry;
  for (const uint64_t sid : to_unlink) {
    if (active.contains(sid)) {
      continue;
    }
    if (pinned.contains(sid) ||
        (InvalidateSegmentFd(sid),
         !TryRemoveSegmentFile(SegmentPath(sid), "UnlinkReclaimableSegments",
                               " (will retry on next GC cycle)"))) {
      retry.insert(sid);
    }
  }
  if (!retry.empty()) {
    auto& reg = UnlinkRegistry();
    std::scoped_lock lk(reg.mu);
    reg.pending[this].insert(retry.begin(), retry.end());
  }
}
OutOfLineIoStatsSnapshot OutOfLineStore::IoStats() const noexcept {
  return {.logical_bytes_written = logical_bytes_written_.load(kRel),
          .wal_payload_bytes = wal_payload_bytes_.load(kRel),
          .pending_spill_bytes = pending_spill_bytes_->load(kRel),
          .initial_pack_bytes = initial_pack_bytes_.load(kRel),
          .gc_relocated_bytes = gc_relocated_bytes_.load(kRel),
          .directory_bytes_written = directory_bytes_written_.load(kRel),
          .chunks_read = chunks_read_.load(kRel),
          .bytes_read = bytes_read_.load(kRel)};
}
void OutOfLineStore::ResetIoStats() noexcept {
  for (auto* c : {&logical_bytes_written_, &wal_payload_bytes_,
                  &initial_pack_bytes_, &gc_relocated_bytes_,
                  &directory_bytes_written_, &chunks_read_, &bytes_read_}) {
    c->store(0, kRel);
  }
}
size_t OutOfLineStore::CommittedValueCount() const {
  std::scoped_lock lk(dir_mu_);
  return committed_disk_.size() + committed_mem_.size();
}
size_t OutOfLineStore::SegmentCount() const {
  std::scoped_lock lk(dir_mu_);
  return segments_.size();
}
std::vector<uint64_t> OutOfLineStore::ActiveSegmentIds() const {
  std::scoped_lock lk(dir_mu_);
  auto ids = CollectKeys<std::vector<uint64_t>>(segments_);
  std::ranges::sort(ids);
  return ids;
}

}  // namespace tinylamb
