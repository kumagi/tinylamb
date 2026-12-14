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

bool LsmRunBlockMeta::MayContain(std::string_view key) const {
  return !filter || filter->MayContain(key);
}
bool LsmRunBlockMeta::MayContainRange(std::string_view lo,
                                      std::string_view hi) const {
  return !filter || filter->MayContainRange(lo, hi);
}
size_t LsmRunBlockMeta::FilterBytes() const {
  return filter ? sizeof(DivaRangeFilter) + filter->MemoryBytes() : 0;
}

namespace {

// v1 ('TLRB'): fixed-width entries (u64 lsn, u8 deleted, u32+key, u32+value).
// v2 ('TLR2', written since docs/FulltextSearch.md step 3): every entry is
//   varint shared  -- bytes of the key shared with the previous entry's key
//   varint suffix_len, suffix bytes
//   varint value_len, value bytes
//   varint (zigzag(lsn - previous lsn) << 1 | deleted)
// The first entry of a block shares nothing and deltas from LSN 0. Sorted
// runs keep keys adjacent, so search-index postings (gram + row position)
// shrink from ~37 to a handful of bytes. Blocks that encounter an LSN above
// INT64_MAX or a zigzag delta requiring bit 63 fall back to a v1 ('TLRB')
// block so encoding remains lossless. Both decode to the same DecodedLsmBlock,
// so readers are unaffected.
constexpr uint32_t kLsmDataBlockMagic = 0x544C5242U;    // 'TLRB'
constexpr uint32_t kLsmDataBlockMagicV2 = 0x544C5232U;  // 'TLR2'
constexpr size_t kLsmBlockTargetBytes = 32U << 10;      // 32 KiB
// v2 packs small entries densely; cap the entry count so a decoded block
// (one std::string pair per entry) stays near the v1 footprint.
constexpr uint32_t kLsmBlockMaxEntries = 1024;
constexpr size_t kMaxDecodedBlockBytes = 64U << 20;
constexpr size_t kWriteBatchBytes = 512U << 10;  // 512 KiB

Status PwriteAllFd(int fd, const void* data, size_t len, uint64_t offset) {
  const auto* ptr = static_cast<const char*>(data);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = platform::Pwrite(fd, ptr + done, len - done,
                                       static_cast<int64_t>(offset + done));
    if (n <= 0) {
      if (n < 0 && errno == EINTR) {
        continue;
      }
      // errno is not guaranteed to be updated when pwrite returns 0
      // (disk full / file-size limit / invalid fd); never print "Success".
      const std::string reason =
          n == 0 ? "no progress (disk full or invalid fd)"
                 : std::string(::tinylamb::platform::StrError(errno));
      return StatusError(StatusCode::kIOError, "LSM pwrite failed: " + reason);
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

Status PreadAllFd(int fd, void* dst, size_t len, uint64_t offset) {
  auto* ptr = static_cast<char*>(dst);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = platform::Pread(fd, ptr + done, len - done,
                                      static_cast<int64_t>(offset + done));
    if (n == 0) {
      return Status::kCorrupt;
    }
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return StatusError(
          StatusCode::kIOError,
          "LSM pread failed: " +
              std::string(::tinylamb::platform::StrError(errno)));
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

template <typename T>
void AppendLe(std::string* dst, const T& v) {
  dst->append(reinterpret_cast<const char*>(&v), sizeof(T));
}

template <typename T>
bool ConsumeLe(const char* data, size_t size, size_t* off, T* out) {
  if (*off + sizeof(T) > size) {
    return false;
  }
  std::memcpy(out, data + *off, sizeof(T));
  *off += sizeof(T);
  return true;
}

void AppendVarint(std::string* dst, uint64_t v) {
  while (v >= 0x80) {
    dst->push_back(static_cast<char>((v & 0x7FU) | 0x80U));
    v >>= 7U;
  }
  dst->push_back(static_cast<char>(v));
}

bool ConsumeVarint(const char* data, size_t size, size_t* off, uint64_t* out) {
  uint64_t v = 0;
  for (unsigned shift = 0; shift < 64; shift += 7) {
    if (*off >= size) {
      return false;
    }
    const auto byte = static_cast<unsigned char>(data[(*off)++]);
    v |= static_cast<uint64_t>(byte & 0x7FU) << shift;
    if ((byte & 0x80U) == 0) {
      // The tenth byte may only carry the top bit of a 64-bit value.
      if (shift == 63 && byte > 1) {
        return false;
      }
      *out = v;
      return true;
    }
  }
  return false;
}

uint64_t ZigZag(uint64_t u) { return (u << 1U) ^ (uint64_t{0} - (u >> 63U)); }

int64_t UnZigZag(uint64_t v) {
  return static_cast<int64_t>(v >> 1U) ^ -static_cast<int64_t>(v & 1U);
}

bool ConsumeString(const char* data, size_t size, size_t* off,
                   std::string* out) {
  uint32_t len = 0;
  if (!ConsumeLe(data, size, off, &len) || len > size - *off) {
    return false;
  }
  out->assign(data + *off, len);
  *off += len;
  return true;
}

class LsmRunStreamWriter {
 public:
  LsmRunStreamWriter(int fd, std::mutex& file_mu, uint64_t* append_offset,
                     std::vector<LsmRunBlockMeta>* blocks_out)
      : fd_(fd),
        file_mu_(file_mu),
        append_offset_(append_offset),
        blocks_out_(blocks_out) {
    ResetBlock(v2_);
  }

  Status Add(const LsmRunEntry& e) {
    // T2377: both lengths encode as uint32. An entry above 4 GiB would wrap
    // the length field silently -- LoadAndDecodeLsmBlock's ConsumeString
    // then truncates (kCorrupt) or, worse, misaligns every following entry
    // and decodes one key's value as another's. Fail loudly at the primitive
    // boundary instead. (lsm_index.hpp's "no key/value size limits" holds
    // for MemTable intake; the run block format enforces this bound here.)
    if (e.key.size() > std::numeric_limits<uint32_t>::max() ||
        e.value.size() > std::numeric_limits<uint32_t>::max()) {
      return Status::kInvalidArgument;
    }
    // Header (magic/count), entry fields, and trailing CRC all occupy space
    // in the reader's bounded block. Avoid overflow while checking lengths.
    constexpr size_t kBlockOverhead = (2 * sizeof(uint32_t)) + sizeof(uint32_t);
    constexpr size_t kEntryOverhead =
        sizeof(uint64_t) + sizeof(uint8_t) + (2 * sizeof(uint32_t));
    constexpr size_t kMaxPayload =
        kMaxDecodedBlockBytes - kBlockOverhead - kEntryOverhead;
    if (e.key.size() > kMaxPayload ||
        e.value.size() > kMaxPayload - e.key.size()) {
      return Status::kTooBigData;
    }
    // Upper bound of the v2 encoding (four maximal varints + bytes).
    const size_t entry_bytes =
        kEntryOverhead + (size_t{3} * 10) + e.key.size() + e.value.size();
    // Readers use lower_bound on block last_keys; an unsorted producer would
    // silently break Find/Seek. Catch it at the primitive boundary.
    if (has_prev_key_ && e.key < prev_key_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "LsmRunStreamWriter requires sorted keys");
    }
    prev_key_ = e.key;
    has_prev_key_ = true;
    if (block_count_ > 0 &&
        (block_buf_.size() >= kLsmBlockTargetBytes ||
         block_count_ >= kLsmBlockMaxEntries ||
         entry_bytes >
             kMaxDecodedBlockBytes - sizeof(uint32_t) - block_buf_.size())) {
      RETURN_IF_FAIL(FlushCurrentBlock());
    }
    // Compute the delta over uint64_t after any block flush (which resets
    // block_last_lsn_ to 0) to avoid signed overflow UB. If the LSN exceeds
    // v2's non-negative int64_t domain or zigzag(delta) sets bit 63 (which
    // shifting left for the deleted bit would truncate), emit this entry in a
    // v1 block instead.
    constexpr uint64_t kMaxInt64AsU64 =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    const uint64_t delta_u = e.committed_lsn - block_last_lsn_;
    const uint64_t zz = ZigZag(delta_u);
    if (block_v2_ && (e.committed_lsn > kMaxInt64AsU64 || (zz >> 63U) != 0)) {
      if (block_count_ > 0) {
        RETURN_IF_FAIL(FlushCurrentBlock());
      }
      ResetBlock(/*use_v2=*/false);
    }
    if (e.deleted) {
      has_tombstones_ = true;
    }
    // Include tombstones: missing one could resurrect an older run's value.
    // Bound scratch space even for very large, prefix-compressed keys.
    if (filter_keys_.size() == block_count_ && e.key.size() <= 128) {
      filter_keys_.push_back(e.key);
    }
    ++total_entries_;
    if (!block_v2_) {
      AppendLe(&block_buf_, static_cast<uint64_t>(e.committed_lsn));
      AppendLe(&block_buf_, static_cast<uint8_t>(e.deleted ? 1U : 0U));
      AppendLe(&block_buf_, static_cast<uint32_t>(e.key.size()));
      block_buf_.append(e.key);
      AppendLe(&block_buf_, static_cast<uint32_t>(e.value.size()));
      block_buf_.append(e.value);
      block_last_key_ = e.key;
      ++block_count_;
      return Status::kSuccess;
    }
    size_t shared = 0;
    if (block_count_ > 0) {
      const size_t limit = std::min(block_last_key_.size(), e.key.size());
      while (shared < limit && block_last_key_[shared] == e.key[shared]) {
        ++shared;
      }
    }
    AppendVarint(&block_buf_, shared);
    AppendVarint(&block_buf_, e.key.size() - shared);
    block_buf_.append(e.key, shared);
    AppendVarint(&block_buf_, e.value.size());
    block_buf_.append(e.value);
    AppendVarint(&block_buf_, (zz << 1U) | (e.deleted ? 1U : 0U));
    block_last_lsn_ = e.committed_lsn;
    block_last_key_ = e.key;
    ++block_count_;
    return Status::kSuccess;
  }

  Status Finish(uint64_t* entry_count_out, bool* has_tombstones_out) {
    if (block_count_ > 0) {
      RETURN_IF_FAIL(FlushCurrentBlock());
    }
    RETURN_IF_FAIL(FlushIoBuffer());
    *entry_count_out = total_entries_;
    *has_tombstones_out = has_tombstones_;
    return Status::kSuccess;
  }

 private:
  void ResetBlock(bool use_v2) {
    block_v2_ = use_v2;
    block_buf_.clear();
    AppendLe(&block_buf_,
             block_v2_ ? kLsmDataBlockMagicV2 : kLsmDataBlockMagic);
    AppendLe(&block_buf_, uint32_t{0});  // placeholder for entry_count
    block_count_ = 0;
    block_last_lsn_ = 0;
  }

  Status FlushCurrentBlock() {
    if (block_count_ == 0) {
      return Status::kSuccess;
    }
    std::memcpy(block_buf_.data() + sizeof(uint32_t), &block_count_,
                sizeof(block_count_));
    const uint32_t crc = Crc32C(block_buf_.data(), block_buf_.size());
    AppendLe(&block_buf_, crc);
    std::shared_ptr<DivaRangeFilter> filter;
    if (block_count_ >= 64 && filter_keys_.size() == block_count_) {
      filter = std::make_shared<DivaRangeFilter>();
      filter->BuildFromSorted(filter_keys_);
    }
    filter_keys_.clear();
    pending_metas_.push_back(PendingBlock{
        .filter = std::move(filter),
        .last_key = block_last_key_,
        .rel_offset = io_buf_.size(),
        .length = static_cast<uint32_t>(block_buf_.size()),
        .entry_count = block_count_,
    });
    io_buf_.append(block_buf_);
    ResetBlock(v2_);
    if (io_buf_.size() >= kWriteBatchBytes) {
      RETURN_IF_FAIL(FlushIoBuffer());
    }
    return Status::kSuccess;
  }

  Status FlushIoBuffer() {
    if (pending_metas_.empty()) {
      return Status::kSuccess;
    }
    uint64_t write_base = 0;
    {
      std::scoped_lock lk(file_mu_);
      if (fd_ < 0) {
        return Status::kIOError;
      }
      write_base = *append_offset_;
      RETURN_IF_FAIL(
          PwriteAllFd(fd_, io_buf_.data(), io_buf_.size(), write_base));
      *append_offset_ = write_base + io_buf_.size();
    }
    for (PendingBlock& pb : pending_metas_) {
      blocks_out_->push_back(LsmRunBlockMeta{
          .last_key = std::move(pb.last_key),
          .offset = write_base + pb.rel_offset,
          .length = pb.length,
          .entry_count = pb.entry_count,
          .filter = std::move(pb.filter),
      });
    }
    io_buf_.clear();
    pending_metas_.clear();
    return Status::kSuccess;
  }

  std::vector<std::string> filter_keys_;
  struct PendingBlock {
    std::shared_ptr<const DivaRangeFilter> filter;
    std::string last_key;
    uint64_t rel_offset{0};
    uint32_t length{0};
    uint32_t entry_count{0};
  };

  int fd_;
  std::mutex& file_mu_;
  uint64_t* append_offset_{nullptr};
  std::vector<LsmRunBlockMeta>* blocks_out_{nullptr};
  std::string block_buf_;
  std::string prev_key_;  // last key seen across all blocks (sortedness guard)
  bool has_prev_key_{false};
  // TINYLAMB_LSM_RUN_FORMAT_V1=1 writes v1 blocks (A/B measurements).
  const bool v2_ =
      !::tinylamb::platform::EnvTruthy("TINYLAMB_LSM_RUN_FORMAT_V1");
  bool block_v2_{true};
  std::string block_last_key_;  // key of the block's latest entry
  lsn_t block_last_lsn_{0};
  uint32_t block_count_{0};
  uint64_t total_entries_{0};
  bool has_tombstones_{false};
  std::string io_buf_;
  std::vector<PendingBlock> pending_metas_;
};

StatusOr<std::shared_ptr<const DecodedLsmBlock>> LoadAndDecodeLsmBlock(
    int fd, std::mutex& file_mu, const LsmRunBlockMeta& meta) {
  // `meta.length` comes from an on-disk directory entry. Bound it before the
  // allocation so a corrupt length cannot request gigabytes up front.
  if (meta.length < (3 * sizeof(uint32_t)) ||
      meta.length > kMaxDecodedBlockBytes) {
    return Status::kCorrupt;
  }
  std::string raw(meta.length, '\0');
  {
    std::scoped_lock lk(file_mu);
    if (fd < 0) {
      return Status::kCorrupt;
    }
    RETURN_IF_FAIL(PreadAllFd(fd, raw.data(), meta.length, meta.offset));
  }
  const size_t payload_size = raw.size() - sizeof(uint32_t);
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, raw.data() + payload_size, sizeof(uint32_t));
  if (stored_crc != Crc32C(raw.data(), payload_size)) {
    return Status::kCorrupt;
  }
  size_t off = 0;
  uint32_t magic = 0;
  uint32_t count = 0;
  if (!ConsumeLe(raw.data(), payload_size, &off, &magic) ||
      (magic != kLsmDataBlockMagic && magic != kLsmDataBlockMagicV2) ||
      !ConsumeLe(raw.data(), payload_size, &off, &count) ||
      count != meta.entry_count) {
    return Status::kCorrupt;
  }
  const bool v2 = magic == kLsmDataBlockMagicV2;
  // v2: four varints of at least one byte each.
  const size_t minimum_entry_bytes =
      v2 ? 4 : sizeof(uint64_t) + sizeof(uint8_t) + (2 * sizeof(uint32_t));
  if (count > (payload_size - off) / minimum_entry_bytes) {
    return Status::kCorrupt;
  }
  auto blk = std::make_shared<DecodedLsmBlock>();
  blk->entries.resize(count);
  size_t bytes = sizeof(DecodedLsmBlock) + (count * sizeof(LsmRunEntry));
  if (v2) {
    int64_t lsn = 0;
    const char* const data = raw.data();
    for (uint32_t i = 0; i < count; ++i) {
      uint64_t shared = 0;
      uint64_t suffix = 0;
      uint64_t value_len = 0;
      uint64_t packed = 0;
      LsmRunEntry& entry = blk->entries[i];
      if (!ConsumeVarint(data, payload_size, &off, &shared) ||
          !ConsumeVarint(data, payload_size, &off, &suffix) ||
          (i == 0 ? shared != 0 : shared > blk->entries[i - 1].key.size()) ||
          suffix > payload_size - off) {
        return Status::kCorrupt;
      }
      if (i > 0) {
        entry.key.assign(blk->entries[i - 1].key, 0, shared);
      }
      entry.key.append(data + off, suffix);
      off += suffix;
      if (!ConsumeVarint(data, payload_size, &off, &value_len) ||
          value_len > payload_size - off) {
        return Status::kCorrupt;
      }
      entry.value.assign(data + off, value_len);
      off += value_len;
      if (!ConsumeVarint(data, payload_size, &off, &packed)) {
        return Status::kCorrupt;
      }
      const int64_t delta = UnZigZag(packed >> 1U);
      // Keys must not descend inside a block (Find binary-searches).
      if (__builtin_add_overflow(lsn, delta, &lsn) || lsn < 0 ||
          (i > 0 && entry.key < blk->entries[i - 1].key)) {
        return Status::kCorrupt;
      }
      entry.committed_lsn = static_cast<lsn_t>(lsn);
      entry.deleted = (packed & 1U) != 0;
      bytes += entry.key.size() + entry.value.size();
    }
    if (off != payload_size) {
      return Status::kCorrupt;
    }
    blk->approx_bytes = bytes;
    return std::shared_ptr<const DecodedLsmBlock>(std::move(blk));
  }
  for (uint32_t i = 0; i < count; ++i) {
    uint64_t elsn = 0;
    uint8_t del = 0;
    if (!ConsumeLe(raw.data(), payload_size, &off, &elsn) ||
        !ConsumeLe(raw.data(), payload_size, &off, &del) ||
        !ConsumeString(raw.data(), payload_size, &off, &blk->entries[i].key) ||
        !ConsumeString(raw.data(), payload_size, &off,
                       &blk->entries[i].value)) {
      return Status::kCorrupt;
    }
    blk->entries[i].committed_lsn = elsn;
    blk->entries[i].deleted = (del != 0);
    bytes += blk->entries[i].key.size() + blk->entries[i].value.size();
  }
  if (off != payload_size) {
    return Status::kCorrupt;
  }
  blk->approx_bytes = bytes;
  return std::shared_ptr<const DecodedLsmBlock>(std::move(blk));
}

}  // namespace

const EvictedPageDesc* EvictedPageTable::Find(page_id_t pid) const noexcept {
  const page_id_t chunk_id = pid >> kChunkBits;
  const auto it = chunks_.find(chunk_id);
  if (it == chunks_.end() || it->second == nullptr) {
    return nullptr;
  }
  const EvictedPageDesc& slot = it->second->slots[pid & kChunkMask];
  return slot.disk_offset != RowPage::kInvalidDiskOffset ? &slot : nullptr;
}

ssize_t EvictedPageTable::Set(page_id_t pid, const EvictedPageDesc& desc) {
  const page_id_t chunk_id = pid >> kChunkBits;
  const bool invalid = desc.disk_offset == RowPage::kInvalidDiskOffset;
  auto it = chunks_.try_emplace(chunk_id, nullptr).first;
  ssize_t delta = 0;
  if (it->second == nullptr) {
    if (invalid) {
      // Nothing to invalidate and no chunk to hold an invalid descriptor.
      // Allocating one would strand a 4 KiB chunk: the slot stays invalid so
      // Erase returns {false, 0} and never reclaims it until Clear().
      chunks_.erase(it);
      return 0;
    }
    it->second = std::make_unique<Chunk>();
    delta = static_cast<ssize_t>(sizeof(Chunk));
  }
  EvictedPageDesc& slot = it->second->slots[pid & kChunkMask];
  const bool was_valid = slot.disk_offset != RowPage::kInvalidDiskOffset;
  const bool now_valid = desc.disk_offset != RowPage::kInvalidDiskOffset;
  if (!was_valid && now_valid) {
    ++it->second->count;
    ++total_entries_;
  } else if (was_valid && !now_valid) {
    // T4184: invalidating an occupied slot through Set must undo the
    // original insert's bookkeeping; without this, Count() overstates the
    // live entries and Erase's count==0 chunk reclamation never fires,
    // so chunks leak monotonically.
    --it->second->count;
    --total_entries_;
  }
  slot = desc;
  if (was_valid && !now_valid && it->second->count == 0) {
    // Last live slot invalidated: reclaim the now-empty chunk here as well,
    // mirroring Erase's count==0 path, so Bytes()/memory stay accurate.
    chunks_.erase(it);
    delta -= static_cast<ssize_t>(sizeof(Chunk));
  }
  return delta;
}

std::pair<bool, ssize_t> EvictedPageTable::Erase(page_id_t pid) noexcept {
  const page_id_t chunk_id = pid >> kChunkBits;
  const auto it = chunks_.find(chunk_id);
  if (it == chunks_.end() || it->second == nullptr) {
    return {false, 0};
  }
  EvictedPageDesc& slot = it->second->slots[pid & kChunkMask];
  if (slot.disk_offset == RowPage::kInvalidDiskOffset) {
    return {false, 0};
  }
  slot = EvictedPageDesc{};
  if (total_entries_ > 0) {
    --total_entries_;
  }
  if (it->second->count > 0) {
    --it->second->count;
  }
  if (it->second->count == 0) {
    chunks_.erase(it);
    return {true, -static_cast<ssize_t>(sizeof(Chunk))};
  }
  return {true, 0};
}

void EvictedPageTable::NextBatchAfter(
    page_id_t after_pid, size_t limit,
    std::vector<std::pair<page_id_t, EvictedPageDesc>>* out) const {
  out->clear();
  if (limit == 0 || after_pid == std::numeric_limits<page_id_t>::max()) {
    // Only max itself has no successor. Rejecting max-1 here would skip the
    // descriptor at max (start_chunk/first_slot below handle max-1 without
    // overflowing after_pid + 1), silently dropping it from checkpoint and
    // eviction scans.
    return;
  }
  const page_id_t start_chunk = (after_pid + 1) >> kChunkBits;
  for (auto it = chunks_.lower_bound(start_chunk); it != chunks_.end(); ++it) {
    if (it->second == nullptr || it->second->count == 0) {
      continue;
    }
    const page_id_t base = it->first << kChunkBits;
    const size_t first_slot =
        base <= after_pid ? static_cast<size_t>((after_pid - base) + 1) : 0U;
    for (size_t s = first_slot; s < kChunkSize; ++s) {
      const EvictedPageDesc& slot = it->second->slots[s];
      if (slot.disk_offset != RowPage::kInvalidDiskOffset) {
        out->emplace_back(base | static_cast<page_id_t>(s), slot);
        if (out->size() >= limit) {
          return;
        }
      }
    }
  }
}

void EvictedPageTable::Clear() noexcept {
  chunks_.clear();
  total_entries_ = 0;
}

void BoundedFreeIdSet::Insert(page_id_t pid) {
  if (pid == 0 || pid == std::numeric_limits<page_id_t>::max()) {
    return;
  }
  auto next = by_lo_.upper_bound(pid);
  bool merge_left = false;
  std::map<page_id_t, page_id_t>::iterator prev;
  if (next != by_lo_.begin()) {
    prev = std::prev(next);
    if (prev->second >= pid) {
      return;
    }
    merge_left = (prev->second + 1 == pid);
  }
  const bool merge_right = (next != by_lo_.end() && pid + 1 == next->first);
  if (merge_left && merge_right) {
    prev->second = next->second;
    by_lo_.erase(next);
  } else if (merge_left) {
    prev->second = pid;
  } else if (merge_right) {
    const page_id_t hi = next->second;
    by_lo_.erase(next);
    by_lo_.emplace(pid, hi);
  } else {
    by_lo_.emplace(pid, pid);
  }
  if (by_lo_.size() > kMaxRanges) {
    by_lo_.erase(by_lo_.begin());
  }
}

void BoundedFreeIdSet::Erase(page_id_t pid) {
  auto it = by_lo_.upper_bound(pid);
  if (it == by_lo_.begin()) {
    return;
  }
  --it;
  if (pid > it->second) {
    return;
  }
  const page_id_t lo = it->first;
  const page_id_t hi = it->second;
  if (lo == pid && hi == pid) {
    by_lo_.erase(it);
  } else if (lo == pid) {
    by_lo_.erase(it);
    if (pid == std::numeric_limits<page_id_t>::max()) {
      return;
    }
    by_lo_.emplace(pid + 1, hi);
  } else if (hi == pid) {
    it->second = pid - 1;
  } else {
    it->second = pid - 1;
    if (pid == std::numeric_limits<page_id_t>::max()) {
      return;
    }
    by_lo_.emplace(pid + 1, hi);
  }
  // A middle split grows the range count by one; enforce the same bound as
  // Insert/LoadRanges (drop the lowest range) so a checkpoint snapshot can
  // never exceed kMaxRanges and be rejected as kCorrupt on the next load.
  if (by_lo_.size() > kMaxRanges) {
    by_lo_.erase(by_lo_.begin());
  }
}

bool BoundedFreeIdSet::TryPop(page_id_t* pid_out) noexcept {
  while (!by_lo_.empty()) {
    auto it = std::prev(by_lo_.end());
    if (it->second == 0) {
      // pid 0 is reserved/invalid; Insert and LoadRanges exclude it, but a
      // malformed range can still reach here (e.g. a crafted checkpoint).
      // Drop it instead of handing 0 to AllocateNewPage.
      by_lo_.erase(it);
      continue;
    }
    if (it->second == std::numeric_limits<page_id_t>::max()) {
      // UINT64_MAX is the invalid-page sentinel; never hand it out.
      if (it->first == it->second) {
        by_lo_.erase(it);
      } else {
        --it->second;
      }
      continue;
    }
    *pid_out = it->second;
    if (it->first == it->second) {
      by_lo_.erase(it);
    } else {
      --it->second;
    }
    return true;
  }
  return false;
}

bool BoundedFreeIdSet::Contains(page_id_t pid) const noexcept {
  auto it = by_lo_.upper_bound(pid);
  if (it == by_lo_.begin()) {
    return false;
  }
  --it;
  return pid >= it->first && pid <= it->second;
}

void BoundedFreeIdSet::LoadRanges(
    std::span<const std::pair<page_id_t, page_id_t>> ranges) {
  by_lo_.clear();
  for (const auto& [lo, hi] : ranges) {
    if (lo != 0 && hi != std::numeric_limits<page_id_t>::max() && lo <= hi) {
      by_lo_.emplace(lo, hi);
      if (by_lo_.size() > kMaxRanges) {
        by_lo_.erase(by_lo_.begin());
      }
    }
  }
}

const LsmRunEntry* DecodedLsmBlock::Find(std::string_view key) const noexcept {
  auto it = std::lower_bound(
      entries.begin(), entries.end(), key,
      [](const LsmRunEntry& e, std::string_view k) { return e.key < k; });
  if (it != entries.end() && it->key == key) {
    return &*it;
  }
  return nullptr;
}

LsmBlockCache::~LsmBlockCache() { Clear(); }

void LsmBlockCache::ReserveStorageBytes(size_t bytes, size_t* normal_out,
                                        size_t* emergency_out) noexcept {
  if (bytes == 0) {
    return;
  }
  if (ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kStorage, bytes,
                                               /*respect_soft_limit=*/false)) {
    *normal_out += bytes;
    return;
  }
  // T1835: centrally capped; if both normal and emergency reservations are
  // rejected, leave the entry untracked so eviction/clear never refunds
  // bytes that were not reserved (which would subtract another owner's usage).
  if (ProcessMemoryBudget::Global().ReserveEmergency(MemoryPoolKind::kStorage,
                                                     bytes)) {
    *emergency_out += bytes;
  }
}

void LsmBlockCache::ReleaseStorageBytes(size_t normal_bytes,
                                        size_t emergency_bytes) noexcept {
  if (emergency_bytes > 0) {
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                   emergency_bytes);
  }
  if (normal_bytes > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage,
                                          normal_bytes);
  }
}

StatusOr<std::shared_ptr<const DecodedLsmBlock>> LsmBlockCache::GetOrLoad(
    int fd, std::mutex& file_mu, uint64_t run_id, uint32_t block_idx,
    const LsmRunBlockMeta& meta, size_t limit_bytes, bool populate_cache) try {
  const CacheKey key{.run_id = run_id, .block_idx = block_idx};
  {
    std::scoped_lock lk(mu_);
    if (auto it = map_.find(key); it != map_.end()) {
      lru_.splice(lru_.end(), lru_, it->second.lru_it);
      return it->second.block;
    }
  }
  ASSIGN_OR_RETURN(std::shared_ptr<const DecodedLsmBlock>, loaded,
                   LoadAndDecodeLsmBlock(fd, file_mu, meta));
  if (!populate_cache || limit_bytes == 0 ||
      loaded->approx_bytes > limit_bytes) {
    return loaded;
  }
  const size_t entry_bytes = loaded->approx_bytes;
  std::scoped_lock lk(mu_);
  if (auto it = map_.find(key); it != map_.end()) {
    lru_.splice(lru_.end(), lru_, it->second.lru_it);
    return it->second.block;
  }
  while (cached_bytes_.load(std::memory_order_relaxed) >
             limit_bytes - entry_bytes &&
         !lru_.empty()) {
    const CacheKey victim = lru_.front();
    lru_.pop_front();
    auto vit = map_.find(victim);
    if (vit != map_.end()) {
      const size_t vb = vit->second.bytes;
      const size_t norm_rel = std::min(vit->second.normal_bytes, normal_bytes_);
      const size_t em_rel =
          std::min(vit->second.emergency_bytes, emergency_bytes_);
      map_.erase(vit);
      cached_bytes_.fetch_sub(vb, std::memory_order_relaxed);
      normal_bytes_ -= norm_rel;
      emergency_bytes_ -= em_rel;
      ReleaseStorageBytes(norm_rel, em_rel);
    }
  }
  lru_.push_back(key);
  std::unordered_map<CacheKey, Entry, CacheKeyHash>::iterator inserted_it;
  try {
    const auto [it, inserted] =
        map_.emplace(key, Entry{.block = loaded,
                                .bytes = entry_bytes,
                                .normal_bytes = 0,
                                .emergency_bytes = 0,
                                .lru_it = std::prev(lru_.end())});
    if (!inserted) {
      lru_.pop_back();
      lru_.splice(lru_.end(), lru_, it->second.lru_it);
      return it->second.block;
    }
    inserted_it = it;
  } catch (...) {
    lru_.pop_back();
    throw;
  }
  // Publish accounting only after both cache containers own the entry.
  size_t entry_normal = 0;
  size_t entry_emergency = 0;
  ReserveStorageBytes(entry_bytes, &entry_normal, &entry_emergency);
  inserted_it->second.normal_bytes = entry_normal;
  inserted_it->second.emergency_bytes = entry_emergency;
  normal_bytes_ += entry_normal;
  emergency_bytes_ += entry_emergency;
  cached_bytes_.fetch_add(entry_bytes, std::memory_order_relaxed);
  return loaded;
} catch (...) {
  return StatusFromCurrentException("LSM block cache load failed");
}

size_t LsmBlockCache::EvictToTarget(size_t target_bytes,
                                    bool try_lock_only) noexcept {
  std::unique_lock<std::mutex> lk(mu_, std::defer_lock);
  if (try_lock_only) {
    if (!lk.try_lock()) {
      return 0;
    }
  } else {
    lk.lock();
  }
  size_t freed = 0;
  while (cached_bytes_.load(std::memory_order_relaxed) > target_bytes &&
         !lru_.empty()) {
    const CacheKey victim = lru_.front();
    lru_.pop_front();
    auto it = map_.find(victim);
    if (it == map_.end()) {
      continue;
    }
    const size_t vb = it->second.bytes;
    const size_t norm_rel = std::min(it->second.normal_bytes, normal_bytes_);
    const size_t em_rel =
        std::min(it->second.emergency_bytes, emergency_bytes_);
    map_.erase(it);
    cached_bytes_.fetch_sub(vb, std::memory_order_relaxed);
    freed += vb;
    normal_bytes_ -= norm_rel;
    emergency_bytes_ -= em_rel;
    ReleaseStorageBytes(norm_rel, em_rel);
  }
  return freed;
}

void LsmBlockCache::InvalidateRun(uint64_t run_id) noexcept {
  std::scoped_lock lk(mu_);
  for (auto it = lru_.begin(); it != lru_.end();) {
    if (it->run_id == run_id) {
      auto mit = map_.find(*it);
      if (mit != map_.end()) {
        const size_t vb = mit->second.bytes;
        const size_t norm_rel =
            std::min(mit->second.normal_bytes, normal_bytes_);
        const size_t em_rel =
            std::min(mit->second.emergency_bytes, emergency_bytes_);
        map_.erase(mit);
        cached_bytes_.fetch_sub(vb, std::memory_order_relaxed);
        normal_bytes_ -= norm_rel;
        emergency_bytes_ -= em_rel;
        ReleaseStorageBytes(norm_rel, em_rel);
      }
      it = lru_.erase(it);
    } else {
      ++it;
    }
  }
}

void LsmBlockCache::Clear() noexcept {
  std::scoped_lock lk(mu_);
  cached_bytes_.exchange(0, std::memory_order_acq_rel);
  const size_t norm = std::exchange(normal_bytes_, 0);
  const size_t em = std::exchange(emergency_bytes_, 0);
  map_.clear();
  lru_.clear();
  ReleaseStorageBytes(norm, em);
}

LsmRunCursor::LsmRunCursor(int fd, std::mutex& file_mu, LsmBlockCache& cache,
                           uint64_t run_id,
                           std::span<const LsmRunBlockMeta> blocks,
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

Status LsmRunCursor::LoadBlock(size_t bidx) {
  if (bidx >= blocks_.size()) {
    block_.reset();
    block_idx_ = blocks_.size();
    entry_idx_ = 0;
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(
      std::shared_ptr<const DecodedLsmBlock>, decoded,
      cache_.GetOrLoad(fd_, file_mu_, run_id_,
                       first_block_ + static_cast<uint32_t>(bidx),
                       blocks_[bidx], cache_limit_bytes_, populate_cache_));
  block_ = std::move(decoded);
  block_idx_ = bidx;
  entry_idx_ = 0;
  return Status::kSuccess;
}

Status LsmRunCursor::SeekToFirst() { return LoadBlock(0); }

Status LsmRunCursor::SeekToLast() {
  if (blocks_.empty()) {
    block_.reset();
    block_idx_ = 0;
    entry_idx_ = 0;
    return Status::kSuccess;
  }
  size_t bidx = blocks_.size() - 1;
  for (;;) {
    RETURN_IF_FAIL(LoadBlock(bidx));
    if (block_ != nullptr && !block_->entries.empty()) {
      entry_idx_ = block_->entries.size() - 1;
      return Status::kSuccess;
    }
    if (bidx == 0) {
      block_.reset();
      block_idx_ = 0;
      entry_idx_ = 0;
      return Status::kSuccess;
    }
    --bidx;
  }
}

Status LsmRunCursor::Seek(std::string_view key) {
  auto it = std::lower_bound(blocks_.begin(), blocks_.end(), key,
                             [](const LsmRunBlockMeta& b, std::string_view k) {
                               return b.last_key < k;
                             });
  if (it == blocks_.end()) {
    block_.reset();
    block_idx_ = blocks_.size();
    entry_idx_ = 0;
    return Status::kSuccess;
  }
  const auto bidx = static_cast<size_t>(std::distance(blocks_.begin(), it));
  RETURN_IF_FAIL(LoadBlock(bidx));
  if (block_ == nullptr) {
    return Status::kSuccess;
  }
  auto eit = std::lower_bound(
      block_->entries.begin(), block_->entries.end(), key,
      [](const LsmRunEntry& e, std::string_view k) { return e.key < k; });
  entry_idx_ = static_cast<size_t>(std::distance(block_->entries.begin(), eit));
  if (entry_idx_ >= block_->entries.size()) {
    return LoadBlock(bidx + 1);
  }
  return Status::kSuccess;
}

Status LsmRunCursor::SeekForPrev(std::string_view key) {
  if (blocks_.empty()) {
    block_.reset();
    block_idx_ = 0;
    entry_idx_ = 0;
    return Status::kSuccess;
  }
  auto it = std::lower_bound(blocks_.begin(), blocks_.end(), key,
                             [](const LsmRunBlockMeta& b, std::string_view k) {
                               return b.last_key < k;
                             });
  if (it == blocks_.end()) {
    return SeekToLast();
  }
  const auto bidx = static_cast<size_t>(std::distance(blocks_.begin(), it));
  RETURN_IF_FAIL(LoadBlock(bidx));
  if (block_ != nullptr && !block_->entries.empty()) {
    auto eit = std::upper_bound(
        block_->entries.begin(), block_->entries.end(), key,
        [](std::string_view k, const LsmRunEntry& e) { return k < e.key; });
    if (eit != block_->entries.begin()) {
      --eit;
      entry_idx_ =
          static_cast<size_t>(std::distance(block_->entries.begin(), eit));
      return Status::kSuccess;
    }
  }
  size_t prev_bidx = bidx;
  while (prev_bidx > 0) {
    --prev_bidx;
    RETURN_IF_FAIL(LoadBlock(prev_bidx));
    if (block_ != nullptr && !block_->entries.empty()) {
      entry_idx_ = block_->entries.size() - 1;
      return Status::kSuccess;
    }
  }
  block_.reset();
  block_idx_ = 0;
  entry_idx_ = 0;
  return Status::kSuccess;
}

Status LsmRunCursor::Next() {
  if (block_ == nullptr) {
    return Status::kSuccess;
  }
  ++entry_idx_;
  if (entry_idx_ >= block_->entries.size()) {
    return LoadBlock(block_idx_ + 1);
  }
  return Status::kSuccess;
}

Status LsmRunCursor::Prev() {
  if (block_ == nullptr) {
    return Status::kSuccess;
  }
  if (entry_idx_ > 0) {
    --entry_idx_;
    return Status::kSuccess;
  }
  size_t bidx = block_idx_;
  while (bidx > 0) {
    --bidx;
    RETURN_IF_FAIL(LoadBlock(bidx));
    if (block_ != nullptr && !block_->entries.empty()) {
      entry_idx_ = block_->entries.size() - 1;
      return Status::kSuccess;
    }
  }
  block_.reset();
  block_idx_ = 0;
  entry_idx_ = 0;
  return Status::kSuccess;
}

Status WriteLsmRunStream(int fd, std::mutex& file_mu, uint64_t* append_offset,
                         const std::function<bool(LsmRunEntry*)>& next_entry,
                         std::vector<LsmRunBlockMeta>* blocks_out,
                         uint64_t* entry_count_out, bool* has_tombstones_out) {
  // Initialize all outputs up front like MergeLsmSourcesToFd, so an early
  // failure cannot leave stale metadata in caller-owned variables.
  blocks_out->clear();
  *entry_count_out = 0;
  *has_tombstones_out = false;
  LsmRunStreamWriter writer(fd, file_mu, append_offset, blocks_out);
  LsmRunEntry entry;
  while (next_entry(&entry)) {
    RETURN_IF_FAIL(writer.Add(entry));
  }
  return writer.Finish(entry_count_out, has_tombstones_out);
}

Status MergeLsmSourcesToFd(
    int in_fd, std::mutex& in_file_mu, int out_fd, std::mutex& out_file_mu,
    uint64_t* out_append_offset, LsmBlockCache& cache,
    std::span<const LsmRunSpec> runs,
    const std::function<bool(LsmRunEntry*)>& next_mem_entry,
    bool drop_tombstones, std::vector<LsmRunBlockMeta>* blocks_out,
    uint64_t* entry_count_out, bool* has_tombstones_out) {
  blocks_out->clear();
  *entry_count_out = 0;
  *has_tombstones_out = false;

  std::vector<LsmRunCursor> cursors;
  cursors.reserve(runs.size());
  for (const LsmRunSpec& r : runs) {
    cursors.emplace_back(r.fd >= 0 ? r.fd : in_fd, in_file_mu, cache, r.run_id,
                         r.blocks, 0, /*populate_cache=*/false);
    RETURN_IF_FAIL(cursors.back().SeekToFirst());
  }

  const size_t mem_source_id = runs.size();
  LsmRunEntry mem_cur;
  bool mem_valid = next_mem_entry ? next_mem_entry(&mem_cur) : false;

  struct HeapItem {
    std::string_view key;
    size_t source_id{0};
  };
  // Min-heap by key ascending; on equal keys, HIGHEST source_id (newest) first.
  auto cmp = [](const HeapItem& a, const HeapItem& b) {
    const int c = a.key.compare(b.key);
    if (c != 0) {
      return c > 0;
    }
    return a.source_id < b.source_id;
  };
  std::priority_queue<HeapItem, std::vector<HeapItem>, decltype(cmp)> pq(cmp);

  for (size_t i = 0; i < cursors.size(); ++i) {
    if (cursors[i].Valid()) {
      pq.push(HeapItem{.key = cursors[i].Current().key, .source_id = i});
    }
  }
  if (mem_valid) {
    pq.push(HeapItem{.key = mem_cur.key, .source_id = mem_source_id});
  }

  LsmRunStreamWriter writer(out_fd, out_file_mu, out_append_offset, blocks_out);

  auto advance_source = [&](size_t src_id) -> Status {
    if (src_id == mem_source_id) {
      mem_valid = next_mem_entry(&mem_cur);
      if (mem_valid) {
        pq.push(HeapItem{.key = mem_cur.key, .source_id = mem_source_id});
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(cursors[src_id].Next());
    if (cursors[src_id].Valid()) {
      pq.push(
          HeapItem{.key = cursors[src_id].Current().key, .source_id = src_id});
    }
    return Status::kSuccess;
  };

  while (!pq.empty()) {
    const size_t winner_src = pq.top().source_id;
    pq.pop();
    LsmRunEntry winner_entry;
    if (winner_src == mem_source_id) {
      winner_entry = std::move(mem_cur);
      mem_cur = LsmRunEntry{};
    } else {
      winner_entry = cursors[winner_src].Current();
    }
    // Drain all older duplicates for the same key and advance their cursors
    // (all losers have source_id < winner_src <= mem_source_id).
    while (!pq.empty() && pq.top().key == winner_entry.key) {
      const size_t loser_src = pq.top().source_id;
      pq.pop();
      RETURN_IF_FAIL(advance_source(loser_src));
    }
    RETURN_IF_FAIL(advance_source(winner_src));

    if (!drop_tombstones || !winner_entry.deleted) {
      RETURN_IF_FAIL(writer.Add(winner_entry));
    }
  }
  return writer.Finish(entry_count_out, has_tombstones_out);
}

}  // namespace tinylamb
