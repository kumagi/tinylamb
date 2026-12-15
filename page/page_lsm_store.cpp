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

#include "page/page_lsm_store.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <queue>
#include <utility>

#include "common/crc32c.hpp"
#include "common/diva_range_filter.hpp"
#include "common/exception_status.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"

namespace tinylamb {
using SC = StatusCode;
using std::string;
using std::string_view;
constexpr auto kOk = Status::kSuccess;
bool LsmRunBlockMeta::MayContain(string_view k) const {
  return !filter || filter->MayContain(k);
}
bool LsmRunBlockMeta::MayContainRange(string_view lo, string_view hi) const {
  return !filter || filter->MayContainRange(lo, hi);
}
size_t LsmRunBlockMeta::FilterBytes() const {
  return filter ? sizeof(DivaRangeFilter) + filter->MemoryBytes() : 0;
}
namespace page_detail {
namespace {
Status PioAll(bool wr, int fd, void* buf, size_t len, uint64_t off,
              const char* ctx, Status eof, SC enospc) {
  auto* p = static_cast<char*>(buf);
  for (size_t d = 0; d < len;) {
    const auto o = static_cast<int64_t>(off + d);
    const ssize_t n = wr ? platform::Pwrite(fd, p + d, len - d, o)
                         : platform::Pread(fd, p + d, len - d, o);
    if (n == 0) {
      return eof;
    }
    if (n > 0) {
      d += static_cast<size_t>(n);
    } else if (errno != EINTR) {
      const bool ns = wr && errno == ENOSPC && enospc != SC::kIOError;
      return StatusError(
          ns ? enospc : SC::kIOError,
          string(ctx) + ": " + (ns ? "no space" : platform::StrError(errno)));
    }
  }
  return kOk;
}
}  // namespace
void UniqueFd::Reset(int next) noexcept {
  if (fd >= 0) {
    platform::CloseFile(fd);
  }
  fd = next;
}
Status PwriteAllFd(int fd, const void* data, size_t len, uint64_t off,
                   const char* ctx, SC enospc) {
  return PioAll(true, fd, const_cast<void*>(data), len, off, ctx,
                StatusError(SC::kIOError, string(ctx) + ": no progress"),
                enospc);
}
Status PreadAllFd(int fd, void* dst, size_t len, uint64_t off, const char* ctx,
                  Status eof) {
  return PioAll(false, fd, dst, len, off, ctx, std::move(eof), SC::kIOError);
}
}  // namespace page_detail

namespace {
using Budget = ProcessMemoryBudget;
using BlockPtr = std::shared_ptr<const DecodedLsmBlock>;
using MetaVec = std::vector<LsmRunBlockMeta>;
using MetaSpan = std::span<const LsmRunBlockMeta>;
using S = Status;
constexpr auto kRel = std::memory_order_relaxed;
constexpr auto kStorage = MemoryPoolKind::kStorage;
constexpr page_id_t kMaxPid = std::numeric_limits<page_id_t>::max();
constexpr uint64_t kNoDisk = RowPage::kInvalidDiskOffset;
// v1 'TLRB': u64 lsn, u8 del, u32+key, u32+val.
// v2 'TLR2': varints shared, suf_len, suf, val_len, val, (zz(dlsn)<<1|del).
constexpr uint32_t kMagicV1 = 0x544C5242U, kMagicV2 = 0x544C5232U,
                   kBlockMaxEntries = 1024;
constexpr size_t kBlockTarget = 32U << 10, kMaxBlockBytes = 64U << 20,
                 kWriteBatch = 512U << 10, kV1EntryMin = 17;

Status Ok(bool c, SC err = SC::kCorrupt) {
  return c ? Status(kOk) : Status(err);
}
template <typename... Ts>
void PutLe(string* dst, const Ts&... vs) {
  (page_detail::AppendLe(dst, vs), ...);
}
template <typename... Ts>
bool GetLe(string_view* sv, Ts*... vs) noexcept {
  return (page_detail::ConsumeViewLe(sv, vs) && ...);
}
void PutVar(string* d, std::initializer_list<uint64_t> vs) {
  for (uint64_t v : vs) {
    for (; v >= 0x80; v >>= 7U) {
      d->push_back(static_cast<char>((v & 0x7FU) | 0x80U));
    }
    d->push_back(static_cast<char>(v));
  }
}
bool GetVar(string_view* s, std::initializer_list<uint64_t*> out) noexcept {
  for (uint64_t* o : out) {
    uint64_t v = 0;
    for (unsigned sh = 0;; sh += 7) {
      if (sh >= 64 || s->empty()) {
        return false;
      }
      const auto b = static_cast<unsigned char>(s->front());
      s->remove_prefix(1);
      v |= static_cast<uint64_t>(b & 0x7FU) << sh;
      if ((b & 0x80U) == 0) {
        if (sh >= 63 && b > 1) {
          return false;
        }
        *o = v;
        break;
      }
    }
  }
  return true;
}
void PutStr(string* dst, string_view s) {
  PutLe(dst, static_cast<uint32_t>(s.size()));
  dst->append(s);
}
bool GetSlice(string_view* sv, uint64_t len, string* out) {
  if (len > sv->size()) {
    return false;
  }
  out->assign(sv->substr(0, static_cast<size_t>(len)));
  sv->remove_prefix(static_cast<size_t>(len));
  return true;
}
bool GetStr(string_view* sv, string* out) {
  uint32_t len = 0;
  return GetLe(sv, &len) && GetSlice(sv, len, out);
}
size_t FindBlock(MetaSpan blocks, string_view k) {
  return static_cast<size_t>(
      std::ranges::lower_bound(blocks, k, {}, &LsmRunBlockMeta::last_key) -
      blocks.begin());
}
void TrimRanges(std::map<page_id_t, page_id_t>& m) {
  if (m.size() > BoundedFreeIdSet::kMaxRanges) {
    m.erase(m.begin());
  }
}
auto FindCovering(auto& m, page_id_t pid) noexcept {
  auto it = m.upper_bound(pid);
  if (it != m.begin()) {
    --it;
    if (pid <= it->second) {
      return it;
    }
  }
  return m.end();
}
Status WriteRunLoop(int fd, std::mutex& file_mu, uint64_t* append_offset,
                    MetaVec* blocks_out, uint64_t* count_out, bool* tomb_out,
                    auto&& pull) {
  blocks_out->clear();
  *count_out = 0;
  *tomb_out = false;
  std::vector<string> fkeys;
  MetaVec pending;
  string buf, io_buf, last_key;
  lsn_t last_lsn = 0;
  uint64_t total = 0;
  uint32_t cnt = 0;
  const bool v2 = !platform::EnvTruthy("TINYLAMB_LSM_RUN_FORMAT_V1");
  bool bv2 = v2, has_prev = false, has_tomb = false;
  auto reset = [&](bool u) {
    bv2 = u;
    buf.clear();
    PutLe(&buf, u ? kMagicV2 : kMagicV1, uint32_t{0});
    cnt = 0;
    last_lsn = 0;
  };
  auto flush = [&](bool force) -> Status {
    if (cnt > 0) {
      std::memcpy(buf.data() + 4, &cnt, 4);
      PutLe(&buf, Crc32C(buf.data(), buf.size()));
      std::shared_ptr<DivaRangeFilter> f;
      if (cnt >= 64 && fkeys.size() == cnt) {
        (f = std::make_shared<DivaRangeFilter>())->BuildFromSorted(fkeys);
      }
      fkeys.clear();
      pending.push_back({.last_key = last_key,
                         .offset = io_buf.size(),
                         .length = static_cast<uint32_t>(buf.size()),
                         .entry_count = cnt,
                         .filter = std::move(f)});
      io_buf.append(buf);
      reset(v2);
    }
    if (pending.empty() || (!force && io_buf.size() < kWriteBatch)) {
      return kOk;
    }
    uint64_t base = 0;
    {
      std::scoped_lock lk(file_mu);
      RETURN_IF_FAIL(Ok(fd >= 0, SC::kIOError));
      base = *append_offset;
      RETURN_IF_FAIL(page_detail::PwriteAllFd(fd, io_buf.data(), io_buf.size(),
                                              base, "LSM pwrite failed"));
      *append_offset = base + io_buf.size();
    }
    for (auto& m : pending) {
      m.offset += base;
      blocks_out->push_back(std::move(m));
    }
    io_buf.clear();
    pending.clear();
    return kOk;
  };
  reset(v2);
  LsmRunEntry e;
  constexpr size_t kU32 = std::numeric_limits<uint32_t>::max(),
                   kPay = kMaxBlockBytes - 12 - kV1EntryMin;
  constexpr auto kMaxI64 =
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
  for (bool more = false;; has_prev = true, last_key = e.key, ++cnt, ++total) {
    RETURN_IF_FAIL(pull(&e, &more));
    if (!more) {
      break;
    }
    const size_t kl = e.key.size(), vl = e.value.size();
    RETURN_IF_FAIL(Ok(kl <= kU32 && vl <= kU32, SC::kInvalidArgument));
    RETURN_IF_FAIL(Ok(kl <= kPay && vl <= kPay - kl, SC::kTooBigData));
    if (has_prev && e.key < last_key) {
      return StatusError(SC::kInvalidArgument,
                         "LsmRunStreamWriter requires sorted keys");
    }
    if (cnt > 0 &&
        (buf.size() >= kBlockTarget || cnt >= kBlockMaxEntries ||
         kV1EntryMin + 30 + kl + vl > kMaxBlockBytes - 4 - buf.size())) {
      RETURN_IF_FAIL(flush(false));
    }
    const uint64_t d = e.committed_lsn - last_lsn,
                   zz = (d << 1U) ^ (uint64_t{0} - (d >> 63U));
    if (bv2 && (e.committed_lsn > kMaxI64 || (zz >> 63U) != 0)) {
      RETURN_IF_FAIL(flush(false));
      reset(false);
    }
    has_tomb = has_tomb || e.deleted;
    // Include tombstones so range filters never mask deletes of older runs.
    if (fkeys.size() == cnt && kl <= 128) {
      fkeys.push_back(e.key);
    }
    if (!bv2) {
      PutLe(&buf, static_cast<uint64_t>(e.committed_lsn),
            static_cast<uint8_t>(e.deleted ? 1U : 0U));
      PutStr(&buf, e.key);
      PutStr(&buf, e.value);
    } else {
      size_t sh = 0;
      const size_t lim = cnt == 0 ? 0 : std::min(last_key.size(), kl);
      while (sh < lim && last_key[sh] == e.key[sh]) {
        ++sh;
      }
      PutVar(&buf, {sh, kl - sh});
      buf.append(e.key, sh);
      PutVar(&buf, {vl});
      buf.append(e.value);
      PutVar(&buf, {(zz << 1U) | (e.deleted ? 1U : 0U)});
      last_lsn = e.committed_lsn;
    }
  }
  RETURN_IF_FAIL(flush(true));
  return *count_out = total, *tomb_out = has_tomb, kOk;
}
StatusOr<BlockPtr> LoadAndDecodeLsmBlock(int fd, std::mutex& file_mu,
                                         const LsmRunBlockMeta& meta) {
  RETURN_IF_FAIL(Ok(meta.length >= 12 && meta.length <= kMaxBlockBytes));
  string raw(meta.length, '\0');
  {
    std::scoped_lock lk(file_mu);
    RETURN_IF_FAIL(Ok(fd >= 0));
    RETURN_IF_FAIL(page_detail::PreadAllFd(fd, raw.data(), meta.length,
                                           meta.offset, "LSM pread failed"));
  }
  string_view sv(raw), tail = sv.substr(sv.size() - 4);
  sv.remove_suffix(4);
  uint32_t crc = 0, magic = 0, count = 0;
  RETURN_IF_FAIL(Ok(GetLe(&tail, &crc) && crc == Crc32C(sv.data(), sv.size()) &&
                    GetLe(&sv, &magic, &count) &&
                    (magic == kMagicV1 || magic == kMagicV2) &&
                    count == meta.entry_count));
  const bool v2 = magic == kMagicV2;
  RETURN_IF_FAIL(Ok(count <= sv.size() / (v2 ? 4 : kV1EntryMin)));
  auto blk = std::make_shared<DecodedLsmBlock>();
  blk->entries.resize(count);
  size_t bytes = sizeof(DecodedLsmBlock) + (count * sizeof(LsmRunEntry));
  int64_t lsn = 0;
  for (uint32_t i = 0; i < count; ++i) {
    LsmRunEntry& e = blk->entries[i];
    if (v2) {
      uint64_t sh = 0, suf = 0, vlen = 0, packed = 0;
      const string_view prev = i == 0 ? string_view{} : blk->entries[i - 1].key;
      RETURN_IF_FAIL(Ok(GetVar(&sv, {&sh, &suf}) && sh <= prev.size() &&
                        suf <= sv.size()));
      e.key.assign(prev.substr(0, static_cast<size_t>(sh)));
      e.key.append(sv.substr(0, static_cast<size_t>(suf)));
      sv.remove_prefix(static_cast<size_t>(suf));
      RETURN_IF_FAIL(Ok(GetVar(&sv, {&vlen}) && GetSlice(&sv, vlen, &e.value) &&
                        GetVar(&sv, {&packed})));
      const uint64_t u = packed >> 1U;
      const auto delta =
          static_cast<int64_t>(u >> 1U) ^ -static_cast<int64_t>(u & 1U);
      RETURN_IF_FAIL(Ok(!__builtin_add_overflow(lsn, delta, &lsn) && lsn >= 0 &&
                        (i == 0 || e.key >= prev)));
      e.committed_lsn = static_cast<lsn_t>(lsn);
      e.deleted = (packed & 1U) != 0;
    } else {
      uint64_t elsn = 0;
      uint8_t del = 0;
      RETURN_IF_FAIL(Ok(GetLe(&sv, &elsn, &del) && GetStr(&sv, &e.key) &&
                        GetStr(&sv, &e.value)));
      e.committed_lsn = elsn;
      e.deleted = del != 0;
    }
    bytes += e.key.size() + e.value.size();
  }
  RETURN_IF_FAIL(Ok(sv.empty()));
  blk->approx_bytes = bytes;
  return BlockPtr(std::move(blk));
}
}  // namespace

const EvictedPageDesc* EvictedPageTable::Find(page_id_t pid) const noexcept {
  const auto it = chunks_.find(pid >> kChunkBits);
  if (it == chunks_.end() || !it->second) {
    return nullptr;
  }
  const auto& s = it->second->slots[pid & kChunkMask];
  return s.disk_offset != kNoDisk ? &s : nullptr;
}
ssize_t EvictedPageTable::Set(page_id_t pid, const EvictedPageDesc& desc) {
  if (desc.disk_offset == kNoDisk) {
    return Erase(pid).second;
  }
  auto& c = chunks_[pid >> kChunkBits];
  ssize_t d = 0;
  if (!c) {
    c = std::make_unique<Chunk>();
    d = static_cast<ssize_t>(sizeof(Chunk));
  }
  auto& s = c->slots[pid & kChunkMask];
  if (s.disk_offset == kNoDisk) {
    ++c->count;
    ++total_entries_;
  }
  return s = desc, d;
}
std::pair<bool, ssize_t> EvictedPageTable::Erase(page_id_t pid) noexcept {
  const auto it = chunks_.find(pid >> kChunkBits);
  if (it == chunks_.end() || !it->second ||
      it->second->slots[pid & kChunkMask].disk_offset == kNoDisk) {
    return {false, 0};
  }
  auto& c = *it->second;
  c.slots[pid & kChunkMask] = EvictedPageDesc{};
  total_entries_ -= total_entries_ > 0 ? 1 : 0;
  c.count -= c.count > 0 ? 1 : 0;
  if (c.count == 0) {
    return chunks_.erase(it),
           std::pair{true, -static_cast<ssize_t>(sizeof(Chunk))};
  }
  return {true, 0};
}
void EvictedPageTable::NextBatchAfter(
    page_id_t after, size_t limit,
    std::vector<std::pair<page_id_t, EvictedPageDesc>>* out) const {
  out->clear();
  if (limit == 0 || after == kMaxPid) {
    return;
  }
  for (auto it = chunks_.lower_bound((after + 1) >> kChunkBits);
       it != chunks_.end(); ++it) {
    const auto& c = it->second;
    if (!c || c->count == 0) {
      continue;
    }
    const page_id_t base = it->first << kChunkBits;
    for (size_t s = base <= after ? (after - base) + 1 : 0U; s < kChunkSize;
         ++s) {
      if (const auto& sl = c->slots[s]; sl.disk_offset != kNoDisk) {
        out->emplace_back(base | static_cast<page_id_t>(s), sl);
        if (out->size() >= limit) {
          return;
        }
      }
    }
  }
}
void EvictedPageTable::Clear() noexcept { chunks_.clear(), total_entries_ = 0; }
void BoundedFreeIdSet::Insert(page_id_t pid) {
  if (pid == 0 || pid == kMaxPid) {
    return;
  }
  auto next = by_lo_.upper_bound(pid);
  page_id_t lo = pid, hi = pid;
  if (next != by_lo_.begin()) {
    auto prev = std::prev(next);
    if (prev->second >= pid) {
      return;
    }
    if (prev->second + 1 == pid) {
      lo = prev->first;
      by_lo_.erase(prev);
    }
  }
  if (next != by_lo_.end() && pid + 1 == next->first) {
    hi = next->second;
    by_lo_.erase(next);
  }
  by_lo_.emplace(lo, hi);
  TrimRanges(by_lo_);
}
void BoundedFreeIdSet::Erase(page_id_t pid) {
  const auto it = FindCovering(by_lo_, pid);
  if (it == by_lo_.end()) {
    return;
  }
  const page_id_t hi = it->second;
  if (it->first == pid) {
    by_lo_.erase(it);
  } else {
    it->second = pid - 1;
  }
  if (pid < hi) {
    by_lo_.emplace(pid + 1, hi);
    TrimRanges(by_lo_);
  }
}
bool BoundedFreeIdSet::TryPop(page_id_t* pid_out) noexcept {
  while (!by_lo_.empty()) {
    auto it = std::prev(by_lo_.end());
    const page_id_t pid = it->second;
    if (it->first == pid) {
      by_lo_.erase(it);
    } else {
      --it->second;
    }
    if (pid != 0 && pid != kMaxPid) {
      return *pid_out = pid, true;
    }
  }
  return false;
}
bool BoundedFreeIdSet::Contains(page_id_t pid) const noexcept {
  return FindCovering(by_lo_, pid) != by_lo_.end();
}
void BoundedFreeIdSet::LoadRanges(
    std::span<const std::pair<page_id_t, page_id_t>> ranges) {
  by_lo_.clear();
  for (const auto& [lo, hi] : ranges) {
    if (lo != 0 && hi != kMaxPid && lo <= hi) {
      by_lo_.emplace(lo, hi);
      TrimRanges(by_lo_);
    }
  }
}
const LsmRunEntry* DecodedLsmBlock::Find(string_view key) const noexcept {
  const auto it = std::ranges::lower_bound(entries, key, {}, &LsmRunEntry::key);
  return (it != entries.end() && it->key == key) ? &*it : nullptr;
}
LsmBlockCache::~LsmBlockCache() { Clear(); }
void LsmBlockCache::ReserveStorageBytes(size_t bytes, size_t* norm,
                                        size_t* em) noexcept {
  if (bytes != 0) {
    if (Budget::Global().TryReserve(kStorage, bytes, false)) {
      *norm += bytes;
    } else if (Budget::Global().ReserveEmergency(kStorage, bytes)) {
      *em += bytes;
    }
  }
}
void LsmBlockCache::ReleaseStorageBytes(size_t norm, size_t em) noexcept {
  if (em > 0) {
    Budget::Global().ReleaseEmergency(kStorage, em);
  }
  if (norm > 0) {
    Budget::Global().Release(kStorage, norm);
  }
}
size_t LsmBlockCache::EraseEntryLocked(
    std::unordered_map<CacheKey, Entry, CacheKeyHash>::iterator it) noexcept {
  const size_t vb = it->second.bytes,
               norm = std::min(it->second.normal_bytes, normal_bytes_),
               em = std::min(it->second.emergency_bytes, emergency_bytes_);
  map_.erase(it);
  cached_bytes_.fetch_sub(vb, kRel);
  normal_bytes_ -= norm;
  emergency_bytes_ -= em;
  ReleaseStorageBytes(norm, em);
  return vb;
}
StatusOr<BlockPtr> LsmBlockCache::GetOrLoad(int fd, std::mutex& file_mu,
                                            uint64_t run_id, uint32_t block_idx,
                                            const LsmRunBlockMeta& meta,
                                            size_t limit_bytes,
                                            bool populate_cache) try {
  const CacheKey key{.run_id = run_id, .block_idx = block_idx};
  {
    std::scoped_lock lk(mu_);
    if (const auto it = map_.find(key); it != map_.end()) {
      return lru_.splice(lru_.end(), lru_, it->second.lru_it), it->second.block;
    }
  }
  ASSIGN_OR_RETURN(BlockPtr, loaded, LoadAndDecodeLsmBlock(fd, file_mu, meta));
  const size_t eb = loaded->approx_bytes;
  if (!populate_cache || limit_bytes == 0 || eb > limit_bytes) {
    return loaded;
  }
  std::list<CacheKey> node{key};
  std::scoped_lock lk(mu_);
  if (const auto it = map_.find(key); it != map_.end()) {
    return lru_.splice(lru_.end(), lru_, it->second.lru_it), it->second.block;
  }
  while (cached_bytes_.load(kRel) > limit_bytes - eb && !lru_.empty()) {
    const auto v = lru_.front();
    lru_.pop_front();
    if (auto it = map_.find(v); it != map_.end()) {
      EraseEntryLocked(it);
    }
  }
  Entry& ent = map_.emplace(key, Entry{.block = loaded,
                                       .bytes = eb,
                                       .normal_bytes = 0,
                                       .emergency_bytes = 0,
                                       .lru_it = node.begin()})
                   .first->second;
  lru_.splice(lru_.end(), node);
  ReserveStorageBytes(eb, &ent.normal_bytes, &ent.emergency_bytes);
  normal_bytes_ += ent.normal_bytes;
  emergency_bytes_ += ent.emergency_bytes;
  cached_bytes_.fetch_add(eb, kRel);
  return loaded;
} catch (...) {
  return StatusFromCurrentException("LSM block cache load failed");
}
size_t LsmBlockCache::EvictToTarget(size_t target,
                                    bool try_lock_only) noexcept {
  std::unique_lock<std::mutex> lk(mu_, std::defer_lock);
  if (try_lock_only ? !lk.try_lock() : (lk.lock(), false)) {
    return 0;
  }
  size_t freed = 0;
  while (cached_bytes_.load(kRel) > target && !lru_.empty()) {
    const auto v = lru_.front();
    lru_.pop_front();
    if (auto it = map_.find(v); it != map_.end()) {
      freed += EraseEntryLocked(it);
    }
  }
  return freed;
}
void LsmBlockCache::InvalidateRun(uint64_t run_id) noexcept {
  std::scoped_lock lk(mu_);
  std::erase_if(lru_, [&](const CacheKey& k) {
    if (k.run_id != run_id) {
      return false;
    }
    if (auto mit = map_.find(k); mit != map_.end()) {
      EraseEntryLocked(mit);
    }
    return true;
  });
}
void LsmBlockCache::Clear() noexcept {
  std::scoped_lock lk(mu_);
  cached_bytes_.exchange(0, std::memory_order_acq_rel);
  map_.clear();
  lru_.clear();
  ReleaseStorageBytes(std::exchange(normal_bytes_, 0),
                      std::exchange(emergency_bytes_, 0));
}
LsmRunCursor::LsmRunCursor(int fd, std::mutex& file_mu, LsmBlockCache& cache,
                           uint64_t run_id, MetaSpan blocks,
                           size_t cache_limit_bytes, bool populate_cache,
                           uint32_t first_block)
    : fd_(fd),
      file_mu_(file_mu),
      cache_(cache),
      run_id_(run_id),
      blocks_(blocks),
      first_block_(first_block),
      cache_limit_bytes_(cache_limit_bytes),
      populate_cache_(populate_cache) {}
void LsmRunCursor::ResetPosition(size_t bidx) noexcept {
  block_.reset();
  block_idx_ = bidx;
  entry_idx_ = 0;
}
Status LsmRunCursor::LoadBlock(size_t bidx) {
  if (bidx >= blocks_.size()) {
    return ResetPosition(blocks_.size()), kOk;
  }
  ASSIGN_OR_RETURN(
      BlockPtr, dec,
      cache_.GetOrLoad(fd_, file_mu_, run_id_,
                       first_block_ + static_cast<uint32_t>(bidx),
                       blocks_[bidx], cache_limit_bytes_, populate_cache_));
  block_ = std::move(dec);
  block_idx_ = bidx;
  entry_idx_ = 0;
  return kOk;
}
Status LsmRunCursor::SeekToFirst() { return LoadBlock(0); }
Status LsmRunCursor::SeekToLast() { return PrevNonEmptyFrom(blocks_.size()); }
Status LsmRunCursor::PrevNonEmptyFrom(size_t bidx) {
  while (bidx > 0) {
    RETURN_IF_FAIL(LoadBlock(--bidx));
    if (block_ != nullptr && !block_->entries.empty()) {
      return entry_idx_ = block_->entries.size() - 1, kOk;
    }
  }
  return ResetPosition(0), kOk;
}
Status LsmRunCursor::Seek(string_view key) {
  const size_t bidx = FindBlock(blocks_, key);
  RETURN_IF_FAIL(LoadBlock(bidx));
  if (block_ == nullptr) {
    return kOk;
  }
  const auto& es = block_->entries;
  entry_idx_ = static_cast<size_t>(
      std::ranges::lower_bound(es, key, {}, &LsmRunEntry::key) - es.begin());
  return entry_idx_ >= es.size() ? LoadBlock(bidx + 1) : Status(kOk);
}
Status LsmRunCursor::SeekForPrev(string_view key) {
  const size_t bidx = FindBlock(blocks_, key);
  if (bidx == blocks_.size()) {
    return PrevNonEmptyFrom(bidx);
  }
  RETURN_IF_FAIL(LoadBlock(bidx));
  if (block_ != nullptr) {
    const auto& es = block_->entries;
    const auto eit = std::ranges::upper_bound(es, key, {}, &LsmRunEntry::key);
    if (eit != es.begin()) {
      return entry_idx_ = static_cast<size_t>(eit - es.begin()) - 1, kOk;
    }
  }
  return PrevNonEmptyFrom(bidx);
}
Status LsmRunCursor::Next() {
  if (block_ == nullptr) {
    return kOk;
  }
  return ++entry_idx_ >= block_->entries.size() ? LoadBlock(block_idx_ + 1)
                                                : Status(kOk);
}
Status LsmRunCursor::Prev() {
  if (block_ == nullptr) {
    return kOk;
  }
  return entry_idx_ > 0 ? (--entry_idx_, Status(kOk))
                        : PrevNonEmptyFrom(block_idx_);
}
Status WriteLsmRunStream(int fd, std::mutex& file_mu, uint64_t* append_offset,
                         const std::function<bool(LsmRunEntry*)>& next_entry,
                         MetaVec* blocks_out, uint64_t* count_out,
                         bool* has_tombstones_out) {
  return WriteRunLoop(
      fd, file_mu, append_offset, blocks_out, count_out, has_tombstones_out,
      [&](LsmRunEntry* e, bool* more) { return *more = next_entry(e), kOk; });
}
Status MergeLsmSourcesToFd(
    int in_fd, std::mutex& in_file_mu, int out_fd, std::mutex& out_file_mu,
    uint64_t* out_append_offset, LsmBlockCache& cache,
    std::span<const LsmRunSpec> runs,
    const std::function<bool(LsmRunEntry*)>& next_mem_entry,
    bool drop_tombstones, MetaVec* blocks_out, uint64_t* count_out,
    bool* has_tombstones_out) {
  using Item = std::pair<string_view, size_t>;
  auto cmp = [](const Item& a, const Item& b) {
    return a.first != b.first ? a.first > b.first : a.second < b.second;
  };
  std::priority_queue<Item, std::vector<Item>, decltype(cmp)> pq(cmp);
  std::vector<LsmRunCursor> cursors;
  cursors.reserve(runs.size());
  for (const LsmRunSpec& r : runs) {
    cursors.emplace_back(r.fd >= 0 ? r.fd : in_fd, in_file_mu, cache, r.run_id,
                         r.blocks, 0, false);
    RETURN_IF_FAIL(cursors.back().SeekToFirst());
    if (cursors.back().Valid()) {
      pq.emplace(cursors.back().Current().key, cursors.size() - 1);
    }
  }
  const size_t mem_id = runs.size();
  LsmRunEntry mem_cur;
  auto adv = [&](size_t s) -> Status {
    if (s == mem_id) {
      if (next_mem_entry && next_mem_entry(&mem_cur)) {
        pq.emplace(mem_cur.key, mem_id);
      }
      return kOk;
    }
    RETURN_IF_FAIL(cursors[s].Next());
    if (cursors[s].Valid()) {
      pq.emplace(cursors[s].Current().key, s);
    }
    return kOk;
  };
  RETURN_IF_FAIL(adv(mem_id));
  auto pull = [&](LsmRunEntry* out, bool* more) -> Status {
    while (!pq.empty()) {
      const size_t win = pq.top().second;
      pq.pop();
      *out =
          win == mem_id ? std::exchange(mem_cur, {}) : cursors[win].Current();
      while (!pq.empty() && pq.top().first == out->key) {
        const size_t loser = pq.top().second;
        pq.pop();
        RETURN_IF_FAIL(adv(loser));
      }
      RETURN_IF_FAIL(adv(win));
      if (!drop_tombstones || !out->deleted) {
        return *more = true, kOk;
      }
    }
    return *more = false, kOk;
  };
  return WriteRunLoop(out_fd, out_file_mu, out_append_offset, blocks_out,
                      count_out, has_tombstones_out, pull);
}

}  // namespace tinylamb
