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

#include "page/page_manager.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <exception>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <queue>
#include <ranges>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/serdes.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "page/page.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "recovery/log_record.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"

// Lock-order note (docs/lock_order.md): whenever both a Page content latch
// (PageRef / Page::Latch()) and PageManager::blocks_mu_ are required, the Page
// latch is ALWAYS acquired first and blocks_mu_ second (`Page::Latch() ->
// blocks_mu_`), matching external callers that hold PageRef across GetPage /
// AllocateNewPage / DestroyPage. Blocks are looked up under a short blocks_mu_
// scope into a std::shared_ptr<Page>, blocks_mu_ is released, the page latch
// is acquired, and blocks_mu_ is re-acquired and the slot re-validated if
// needed. LSM lookups release trees_mu_ before touching a per-tree mutex, and
// commit/abort replay releases blocks_mu_ before faulting an evicted page back
// in. The checkpoint path holds checkpoint_io_mu_ as an outermost serializer.

namespace tinylamb {

namespace {
namespace fs = std::filesystem;
using page_detail::AppendLe;
using page_detail::ConsumeLe;
using page_detail::PreadAllFd;
using page_detail::PwriteAllFd;
using page_detail::UniqueFd;

constexpr auto kRel = std::memory_order_relaxed;
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRls = std::memory_order_release;
constexpr auto kAcqRel = std::memory_order_acq_rel;
constexpr page_id_t kMaxPid = std::numeric_limits<page_id_t>::max();
constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
constexpr uint32_t kMaxU32 = std::numeric_limits<uint32_t>::max();
constexpr uint64_t kNoDisk = RowPage::kInvalidDiskOffset;
constexpr size_t kPosOnlySize = RowPosition::Size() + sizeof(uint64_t);
constexpr std::array<char, 8> kFuzzyCheckpointMagic = {'T', 'L', 'S', 'M',
                                                       'C', 'K', 'P', '1'};
constexpr uint32_t kColumnarStubSlotTag = 0x80000000U;
constexpr uint32_t kDiskBackedSlotTag = 0x40000000U;
constexpr uint32_t kBlocksFileRecordMagic = 0x544C424BU;    // 'TLBK'
constexpr uint32_t kUncommittedOverlayMagic = 0x5455504FU;  // 'TUPO'
constexpr uint32_t kUncommittedOverlayVersion = 1;
constexpr size_t kMinBlockRecordBytes = 56;
constexpr size_t kStreamingChunkBytes = 1U << 20;
constexpr size_t kEvictionBatchTargetBytes = 4U << 20;
constexpr size_t kCheckpointPageBatchSize = 256;
constexpr size_t kInlineCheckpointThresholdBytes = 1U << 20;
constexpr uint8_t kLsmTreeStorageInline = 0;
constexpr uint8_t kLsmTreeStorageDisk = 1;
constexpr uint8_t kLsmTreeStorageDiskGen = 2;
constexpr size_t kMaxRetainedLsmGenerations = 8;
constexpr auto kTableTailWaitTimeout = std::chrono::milliseconds(5000);
constexpr auto kTableTailWaitSlice = std::chrono::milliseconds(5);
constexpr uint8_t kSqlCompositePosTag = 0xFE;

template <typename T>
void SetOpt(T* out, T v) noexcept(std::is_nothrow_move_assignable_v<T>) {
  if (out != nullptr) {
    *out = std::move(v);
  }
}

void CloseFd(int& fd) noexcept {
  if (fd >= 0) {
    platform::CloseFile(fd);
    fd = -1;
  }
}

void RemoveQuiet(const fs::path& p) noexcept {
  std::error_code ec;
  fs::remove(p, ec);
}

std::string CompanionPath(const std::string& db, std::string_view ext,
                          uint64_t gen) {
  std::string p = db;
  p.append(ext);
  if (gen != 0) {
    p.push_back('.');
    p.append(std::to_string(gen));
  }
  return p;
}

template <typename... Ts>
void AppendLes(std::string* dst, const Ts&... vs) {
  (AppendLe(dst, vs), ...);
}

template <typename... Ts>
bool ConsumeLes(const char* p, size_t n, size_t* off, Ts*... vs) {
  return (ConsumeLe(p, n, off, vs) && ...);
}

template <typename T>
void AppendRaw(std::string* dst, const T* data, size_t n) {
  if (n > 0) {
    dst->append(reinterpret_cast<const char*>(data), n * sizeof(T));
  }
}

bool VerifyTrailingCrc(std::string_view raw, size_t min_len,
                       size_t* body_len) noexcept {
  if (raw.size() < min_len) {
    return false;
  }
  *body_len = raw.size() - sizeof(uint32_t);
  uint32_t stored = 0;
  std::memcpy(&stored, raw.data() + *body_len, sizeof(uint32_t));
  return stored == Crc32C(raw.data(), *body_len);
}

void AtomicDelta(std::atomic<size_t>& ctr, size_t prev,
                 size_t target) noexcept {
  if (target > prev) {
    ctr.fetch_add(target - prev, kRel);
  } else if (prev > target) {
    ctr.fetch_sub(prev - target, kRel);
  }
}

template <typename T>
void AtomicMax(std::atomic<T>& a, T v,
               std::memory_order mo = kAcqRel) noexcept {
  T cur = a.load(kAcq);
  while (v > cur && !a.compare_exchange_weak(cur, v, mo, kRel)) {
  }
}

EvictedPageDesc DescOf(const RowPage& rp) noexcept {
  return {.disk_offset = rp.disk_offset_,
          .disk_length = rp.disk_length_,
          .file_gen = rp.disk_file_gen_};
}

void SetDiskLoc(RowPage& rp, const EvictedPageDesc& d, bool dirty) noexcept {
  rp.disk_offset_ = d.disk_offset;
  rp.disk_length_ = d.disk_length;
  rp.disk_file_gen_ = d.file_gen;
  rp.disk_dirty_ = dirty;
}

void ClearDiskLoc(RowPage& rp) noexcept {
  SetDiskLoc(rp, {.disk_offset = kNoDisk, .disk_length = 0, .file_gen = 0},
             true);
}

bool DescEq(const EvictedPageDesc& a, const EvictedPageDesc& b) noexcept {
  return a.disk_offset == b.disk_offset && a.disk_length == b.disk_length &&
         a.file_gen == b.file_gen;
}

bool HasCleanDisk(const RowPage& rp) noexcept {
  return !rp.disk_dirty_ && rp.disk_offset_ != kNoDisk;
}

bool IsRowStub(const RowPage& rp) noexcept {
  return rp.committed_columnar_row_count_ != 0 && rp.CommittedPacked().empty();
}

void DropEvictedFlag(std::atomic<size_t>& cnt, const Page& p) noexcept {
  if (p.IsEvicted()) {
    cnt.fetch_sub(1, kRel);
  }
}

void RestoreOrClearImmutableLocked(LsmTreeState& t, uint64_t epoch_snap) {
  if (t.destroy_epoch == epoch_snap) {
    t.RestoreImmutableToCommittedLocked();
  } else {
    t.ClearImmutableLocked();
  }
  t.flushing_immutable = false;
}

template <typename It>
It LowerBoundBlock(It first, It last, std::string_view key) {
  return std::lower_bound(first, last, key,
                          [](const LsmRunBlockMeta& b, std::string_view k) {
                            return b.last_key < k;
                          });
}

template <typename MapT, typename Pred>
void EraseIfMap(MapT& m, Pred&& pred) {
  for (auto it = m.begin(); it != m.end();) {
    it = pred(*it) ? m.erase(it) : std::next(it);
  }
}

template <typename ResT>
page_id_t VisibleTail(const ResT& r) noexcept {
  return r.new_tail != 0 ? r.new_tail : r.predecessor;
}

void SetValOrClear(std::string* val, bool* del, std::string_view v,
                   bool is_del) {
  *del = is_del;
  if (is_del) {
    val->clear();
  } else {
    val->assign(v.data(), v.size());
  }
}

void AppendLsmMemEntryLocked(LsmTreeState& tree, std::string_view key,
                             lsn_t lsn, txn_id_t owner,
                             std::optional<std::string_view> value) {
  tree.MutateMemtableEntryLocked(key, [&](LsmTreeState::MemEntry& e) {
    SetValOrClear(&e.value, &e.deleted, value.value_or(std::string_view{}),
                  !value.has_value());
    e.generation = tree.next_generation++;
    e.write_lsn = lsn;
    e.uncommitted_owners.push_back(owner);
  });
  ++tree.active_uncommitted_ops;
}

template <typename ShardT>
std::shared_ptr<Page> FindResident(const ShardT& shard, page_id_t pid) {
  auto it = shard.blocks.find(pid);
  return it != shard.blocks.end() ? it->second : nullptr;
}

template <typename ShouldKeepFn>
void CleanupStaleCompanionFilesIf(const fs::path& db_path, std::string_view ext,
                                  ShouldKeepFn&& should_keep) {
  const fs::path parent =
      db_path.parent_path().empty() ? fs::path(".") : db_path.parent_path();
  const std::string base = db_path.filename().string() + std::string(ext);
  const std::string prefix = base + ".";
  std::error_code ec;
  for (fs::directory_iterator it(parent, ec), end; !ec && it != end;
       it.increment(ec)) {
    const std::string name = it->path().filename().string();
    uint64_t gen = 0;
    bool padded_or_zero = false;
    if (name != base) {
      if (!name.starts_with(prefix)) {
        continue;
      }
      const std::string_view suf = std::string_view(name).substr(prefix.size());
      const auto [ptr, err] =
          std::from_chars(suf.data(), suf.data() + suf.size(), gen);
      if (err != std::errc{} || ptr != suf.data() + suf.size()) {
        continue;
      }
      // Gen 0 uses the unsuffixed path; padded aliases (e.g. `.042`) are stale.
      padded_or_zero = (gen == 0 || suf != std::to_string(gen));
    }
    if (padded_or_zero || !should_keep(gen)) {
      RemoveQuiet(it->path());
    }
  }
}

void CleanupStaleCompanionFiles(const fs::path& db_path, std::string_view ext,
                                uint64_t keep_gen) {
  CleanupStaleCompanionFilesIf(db_path, ext, [keep_gen](uint64_t g) {
    return keep_gen != kMaxU64 && g == keep_gen;
  });
}

void CleanupStaleCompanionFiles(const fs::path& db_path, std::string_view ext,
                                const std::unordered_set<uint64_t>& keep_gens) {
  CleanupStaleCompanionFilesIf(
      db_path, ext, [&keep_gens](uint64_t g) { return keep_gens.contains(g); });
}

Status IoErrWithErrno(std::string_view prefix, int err) {
  return StatusError(StatusCode::kIOError,
                     std::string(prefix) + ": " + platform::StrError(err));
}

Status DataSyncChecked(int fd, std::string_view label) {
  return platform::DataSync(fd) == 0
             ? Status::kSuccess
             : IoErrWithErrno("fdatasync failed on " + std::string(label),
                              errno);
}

bool VerifyPackedEndsMonotone(std::span<const uint32_t> ends, size_t blob_len,
                              slot_t* non_empty_out = nullptr) noexcept {
  uint32_t prev = 0;
  slot_t non_empty = 0;
  for (uint32_t e : ends) {
    if (e < prev || e > blob_len) {
      return false;
    }
    non_empty += static_cast<slot_t>(e > prev);
    prev = e;
  }
  SetOpt(non_empty_out, non_empty);
  return true;
}

void EncodeUncommittedOverlay(const RowPage& rp, std::string* dst) {
  dst->clear();
  AppendLes(dst, kUncommittedOverlayMagic, kUncommittedOverlayVersion,
            static_cast<uint64_t>(rp.prev_page_id_),
            static_cast<uint64_t>(rp.next_page_id_),
            static_cast<uint32_t>(rp.row_count_), rp.columnar_row_count_,
            static_cast<uint64_t>(rp.hole_sizes_.size()));
  for (size_t hs : rp.hole_sizes_) {
    AppendLe(dst, static_cast<uint64_t>(hs));
  }
  const PackedSlots& live = rp.LivePacked();
  AppendLe(dst, static_cast<uint64_t>(live.ends.size()));
  AppendRaw(dst, live.ends.data(), live.ends.size());
  AppendLe(dst, static_cast<uint64_t>(live.blob.size()));
  dst->append(live.blob);
  AppendLe(dst, Crc32C(dst->data(), dst->size()));
}

Status DecodeUncommittedOverlay(std::string_view raw, RowPage* rp) {
  size_t body_len = 0;
  if (!VerifyTrailingCrc(raw, sizeof(uint32_t) * 5, &body_len)) {
    return Status::kCorrupt;
  }
  const char* p = raw.data();
  size_t off = 0;
  uint32_t magic = 0, version = 0, row_count = 0, col_rows = 0;
  uint64_t prev_pid = 0, next_pid = 0, hole_count = 0, ends_count = 0,
           blob_len = 0;
  constexpr auto kMaxR = RowPage::kMaxColumnarRows;
  if (!ConsumeLes(p, body_len, &off, &magic, &version, &prev_pid, &next_pid,
                  &row_count, &col_rows, &hole_count) ||
      magic != kUncommittedOverlayMagic ||
      version != kUncommittedOverlayVersion || hole_count > kMaxR ||
      hole_count > (body_len - off) / sizeof(uint64_t) || row_count > kMaxR ||
      col_rows > kMaxR) {
    return Status::kCorrupt;
  }
  std::vector<size_t> holes(static_cast<size_t>(hole_count));
  for (size_t& out : holes) {
    uint64_t hs = 0;
    if (!ConsumeLe(p, body_len, &off, &hs)) {
      return Status::kCorrupt;
    }
    out = static_cast<size_t>(hs);
  }
  if (!ConsumeLe(p, body_len, &off, &ends_count) || ends_count > kMaxR ||
      ends_count > (body_len - off) / sizeof(uint32_t)) {
    return Status::kCorrupt;
  }
  std::vector<uint32_t> ends(static_cast<size_t>(ends_count));
  if (!ends.empty()) {
    const size_t nbytes = ends.size() * sizeof(uint32_t);
    std::memcpy(ends.data(), p + off, nbytes);
    off += nbytes;
  }
  if (!ConsumeLe(p, body_len, &off, &blob_len) || blob_len != body_len - off ||
      !VerifyPackedEndsMonotone(ends, static_cast<size_t>(blob_len))) {
    return Status::kCorrupt;
  }
  rp->live_clean_ref_.reset();
  rp->live_packed_.ends = std::move(ends);
  rp->live_packed_.blob.assign(p + off, static_cast<size_t>(blob_len));
  rp->prev_page_id_ = static_cast<page_id_t>(prev_pid);
  rp->next_page_id_ = static_cast<page_id_t>(next_pid);
  rp->row_count_ = static_cast<slot_t>(row_count);
  rp->columnar_row_count_ = col_rows;
  rp->hole_sizes_ = std::move(holes);
  ++rp->live_seq_;
  return Status::kSuccess;
}

void AppendCommittedBlockRecord(page_id_t pid, const RowPage& rp,
                                std::string* dst, uint32_t* len_out,
                                slot_t* row_count_out, lsn_t* max_lsn_out) {
  const size_t start = dst->size();
  const PackedSlots& packed = rp.CommittedPacked();
  const auto nslots = static_cast<uint32_t>(packed.size());
  lsn_t max_lsn = std::max(rp.committed_link_lsn_, rp.committed_max_lsn_);
  slot_t non_empty = 0;
  for (uint32_t i = 0; i < nslots; ++i) {
    if (i < rp.committed_lsns_.size()) {
      max_lsn = std::max(max_lsn, rp.committed_lsns_[i]);
    }
    non_empty += static_cast<slot_t>(!packed.EmptySlot(i));
  }
  AppendLes(dst, kBlocksFileRecordMagic, pid, rp.committed_prev_page_id_,
            rp.committed_next_page_id_, rp.committed_link_lsn_, max_lsn,
            nslots);
  for (uint32_t i = 0; i < nslots; ++i) {
    AppendLe(dst, i < rp.committed_lsns_.size() ? rp.committed_lsns_[i] : 0ULL);
  }
  AppendRaw(dst, packed.ends.data(), nslots);
  AppendLe(dst, static_cast<uint32_t>(packed.blob.size()));
  dst->append(packed.blob);
  AppendLe(dst, Crc32C(dst->data() + start, dst->size() - start));
  *len_out = static_cast<uint32_t>(dst->size() - start);
  SetOpt(row_count_out, non_empty);
  SetOpt(max_lsn_out, max_lsn);
}

Status DecodeCommittedBlockRecord(std::string_view buf, page_id_t expected_pid,
                                  page_id_t* prev_out, page_id_t* next_out,
                                  lsn_t* link_lsn_out, lsn_t* max_lsn_out,
                                  std::shared_ptr<PackedSlots>* packed_out,
                                  std::vector<lsn_t>* lsns_out,
                                  slot_t* row_count_out) {
  size_t payload_size = 0;
  if (!VerifyTrailingCrc(buf, kMinBlockRecordBytes, &payload_size)) {
    return Status::kCorrupt;
  }
  size_t off = 0;
  uint32_t magic = 0, nslots = 0, blob_size = 0;
  page_id_t pid = 0;
  const char* p = buf.data();
  if (!ConsumeLes(p, payload_size, &off, &magic, &pid, prev_out, next_out,
                  link_lsn_out, max_lsn_out, &nslots) ||
      magic != kBlocksFileRecordMagic || pid != expected_pid ||
      nslots > RowPage::kMaxColumnarRows) {
    return Status::kCorrupt;
  }
  const size_t lsn_bytes = static_cast<size_t>(nslots) * sizeof(uint64_t);
  const size_t end_bytes = static_cast<size_t>(nslots) * sizeof(uint32_t);
  if (off + lsn_bytes + end_bytes + sizeof(uint32_t) > payload_size) {
    return Status::kCorrupt;
  }
  lsns_out->resize(nslots);
  auto packed = std::make_shared<PackedSlots>();
  packed->ends.resize(nslots);
  if (nslots > 0) {
    std::memcpy(lsns_out->data(), p + off, lsn_bytes);
    off += lsn_bytes;
    std::memcpy(packed->ends.data(), p + off, end_bytes);
    off += end_bytes;
  }
  if (!ConsumeLe(p, payload_size, &off, &blob_size) ||
      off + blob_size != payload_size ||
      !VerifyPackedEndsMonotone(packed->ends, blob_size, row_count_out)) {
    return Status::kCorrupt;
  }
  packed->blob.assign(p + off, blob_size);
  *packed_out = std::move(packed);
  return Status::kSuccess;
}

struct LsmIndexEntry {
  RowPosition pos;
  Row include;
  friend Encoder& operator<<(Encoder& e, const LsmIndexEntry& v) {
    e << v.pos << v.include;
    return e;
  }
  friend Decoder& operator>>(Decoder& d, LsmIndexEntry& t) {
    d >> t.pos >> t.include;
    return d;
  }
};

bool ParsePosOnlyIndexEntryList(std::string_view encoded,
                                std::vector<LsmIndexEntry>* parsed_out) {
  if (encoded.size() < sizeof(uint64_t) + kPosOnlySize) {
    return false;
  }
  uint64_t count = 0;
  DeserializeU64(
      encoded.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
      &count);
  const std::string_view entries = encoded.substr(sizeof(uint64_t));
  if (count == 0 || count > (1U << 20U) ||
      count > entries.size() / kPosOnlySize ||
      count * kPosOnlySize != entries.size()) {
    return false;
  }
  if (parsed_out != nullptr) {
    parsed_out->resize(static_cast<size_t>(count));
  }
  for (size_t i = 0; i < count; ++i) {
    const char* chunk = entries.data() + (i * kPosOnlySize);
    uint64_t cols = 0;
    DeserializeU64(chunk + RowPosition::Size(), &cols);
    RowPosition pos;
    pos.Deserialize(chunk);
    if (cols != 0 || !pos.IsValid()) {
      return false;
    }
    if (parsed_out != nullptr) {
      (*parsed_out)[i].pos = pos;
    }
  }
  return true;
}

bool TryDecodeIndexEntryList(std::string_view encoded, bool deleted,
                             std::vector<LsmIndexEntry>* out) {
  if (deleted) {
    out->clear();
    return encoded.empty();
  }
  std::vector<LsmIndexEntry> parsed;
  if (ParsePosOnlyIndexEntryList(encoded, &parsed)) {
    *out = std::move(parsed);
    return true;
  }
  std::istringstream ss{std::string(encoded)};
  Decoder dec(ss);
  dec >> parsed;
  if (!ss || !dec.AtEnd() || parsed.empty() ||
      std::ranges::any_of(parsed, [](const LsmIndexEntry& e) {
        return !e.pos.IsValid() || e.include.Size() > 1024;
      })) {
    return false;
  }
  *out = std::move(parsed);
  return true;
}

std::string EncodeIndexEntryList(const std::vector<LsmIndexEntry>& entries) {
  if (std::ranges::any_of(entries, [](const LsmIndexEntry& e) {
        return e.include.Size() != 0;
      })) {
    return Encode(entries);
  }
  std::string out(sizeof(uint64_t) + (entries.size() * kPosOnlySize), '\0');
  SerializeU64(out.data(), entries.size());
  char* dst = out.data() + sizeof(uint64_t);
  for (const LsmIndexEntry& e : entries) {
    SerializePID(dst, e.pos.page_id);
    SerializeSlot(dst + sizeof(page_id_t), e.pos.slot);
    SerializeU64(dst + RowPosition::Size(), 0);
    dst += kPosOnlySize;
  }
  return out;
}

bool IsSqlCompositeIndexKey(std::string_view key) {
  constexpr size_t kSuffixSize = 1 + RowPosition::Size();
  if (key.size() <= kSuffixSize ||
      static_cast<uint8_t>(key[key.size() - kSuffixSize]) !=
          kSqlCompositePosTag) {
    return false;
  }
  std::string_view rest = key.substr(0, key.size() - kSuffixSize);
  while (!rest.empty()) {
    Value v;
    const StatusOr<size_t> adv = v.TryDecodeMemcomparableFormat(rest);
    if (!adv.HasValue() || adv.Value() == 0) {
      return false;
    }
    rest.remove_prefix(adv.Value());
  }
  return true;
}

bool TryApplyIndexListDelta(std::string_view key, std::string_view before_bytes,
                            bool before_deleted, std::string_view after_bytes,
                            bool after_deleted, std::string* target_value,
                            bool* target_deleted) {
  if ((before_deleted && after_deleted) || IsSqlCompositeIndexKey(key)) {
    return false;
  }
  if (*target_deleted == before_deleted &&
      (before_deleted || *target_value == before_bytes)) {
    std::vector<LsmIndexEntry> scratch;
    auto valid = [&](std::string_view b, bool del) {
      return del || ParsePosOnlyIndexEntryList(b, nullptr) ||
             TryDecodeIndexEntryList(b, false, &scratch);
    };
    if (!valid(before_bytes, before_deleted) ||
        !valid(after_bytes, after_deleted)) {
      return false;
    }
    SetValOrClear(target_value, target_deleted, after_bytes, after_deleted);
    return true;
  }
  std::vector<LsmIndexEntry> before, after, target;
  if (!TryDecodeIndexEntryList(before_bytes, before_deleted, &before) ||
      !TryDecodeIndexEntryList(after_bytes, after_deleted, &after) ||
      !TryDecodeIndexEntryList(*target_value, *target_deleted, &target)) {
    return false;
  }
  std::unordered_set<RowPosition> after_pos;
  after_pos.reserve(after.size());
  for (const auto& e : after) {
    after_pos.insert(e.pos);
  }
  std::unordered_map<RowPosition, const LsmIndexEntry*> before_map;
  before_map.reserve(before.size());
  for (const auto& e : before) {
    before_map.emplace(e.pos, &e);
  }
  std::erase_if(target, [&](const LsmIndexEntry& cur) {
    return before_map.contains(cur.pos) && !after_pos.contains(cur.pos);
  });
  std::unordered_map<RowPosition, size_t> target_idx;
  target_idx.reserve(target.size() + after.size());
  for (size_t i = 0; i < target.size(); ++i) {
    target_idx.emplace(target[i].pos, i);
  }
  for (const auto& ne : after) {
    if (auto oit = before_map.find(ne.pos);
        oit != before_map.end() && oit->second->include == ne.include) {
      continue;
    }
    if (auto it = target_idx.find(ne.pos); it != target_idx.end()) {
      target[it->second].include = ne.include;
    } else {
      target_idx.emplace(ne.pos, target.size());
      target.push_back(ne);
    }
  }
  SetValOrClear(target_value, target_deleted,
                target.empty() ? std::string{} : EncodeIndexEntryList(target),
                target.empty());
  return true;
}

void RemoveOneOwnerFromBack(std::vector<txn_id_t>* owners, txn_id_t txn_id) {
  if (auto it = std::find(owners->rbegin(), owners->rend(), txn_id);
      it != owners->rend()) {
    owners->erase(std::next(it).base());
  }
}

void RemoveOneOwnerFromFront(std::vector<txn_id_t>* owners, txn_id_t txn_id) {
  if (auto it = std::find(owners->begin(), owners->end(), txn_id);
      it != owners->end()) {
    owners->erase(it);
  }
}

struct CompactionRange {
  size_t start{0};
  size_t count{0};
};

// Size-tiered compaction (oldest -> newest); full compaction at >=12 runs.
CompactionRange SelectCompactionRange(const std::vector<LsmSortedRun>& runs) {
  const size_t n = runs.size();
  if (n < LsmTreeState::kCompactionThreshold) {
    return {};
  }
  if (n >= 12) {
    return {.start = 0, .count = n};
  }
  auto rsz = [](const LsmSortedRun& r) {
    return std::max<uint64_t>(1, r.DiskBytes());
  };
  size_t start = n - 1;
  uint64_t merged = rsz(runs[start]);
  while (start > 0 && rsz(runs[start - 1]) <= merged * 2) {
    merged += rsz(runs[--start]);
  }
  return n - start >= 2 ? CompactionRange{.start = start, .count = n - start}
                        : CompactionRange{};
}

bool TreeEligibleForFlushLocked(const LsmTreeState& tree, size_t threshold,
                                size_t limit) noexcept {
  const size_t cbytes = tree.EstimateCommittedMemBytesLocked();
  return cbytes >= threshold &&
         (tree.committed_mutations_since_flush >=
              std::max<size_t>(1, cbytes / 256) ||
          cbytes >= std::max<size_t>(limit * 4, size_t{4} << 20) ||
          (tree.committed_mem.size() >= 4 && cbytes >= limit));
}

void AdjustStoragePoolAccounting(
    size_t delta, bool increase, size_t* local_em,
    std::atomic<size_t>* global_em, size_t* local_untracked,
    std::atomic<size_t>* global_untracked) noexcept {
  if (delta == 0) {
    return;
  }
  auto& budget = ProcessMemoryBudget::Global();
  constexpr auto kKind = MemoryPoolKind::kStorage;
  auto add_b = [](size_t* loc, std::atomic<size_t>* glob, size_t n) {
    *loc += n;
    if (glob != nullptr) {
      glob->fetch_add(n, kRel);
    }
  };
  auto sub_b = [](size_t* loc, std::atomic<size_t>* glob, size_t rem) {
    const size_t n = std::min(rem, *loc);
    if (n > 0) {
      *loc -= n;
      if (glob != nullptr) {
        glob->fetch_sub(n, kRel);
      }
    }
    return n;
  };
  if (increase) {
    if (!budget.TryReserveNoFault(kKind, delta, false)) {
      if (budget.ReserveEmergency(kKind, delta)) {
        add_b(local_em, global_em, delta);
      } else {
        add_b(local_untracked, global_untracked, delta);
      }
    }
    return;
  }
  if (const size_t em = sub_b(local_em, global_em, delta); em > 0) {
    budget.ReleaseEmergency(kKind, em);
    delta -= em;
  }
  delta -= sub_b(local_untracked, global_untracked, delta);
  if (delta > 0) {
    budget.Release(kKind, delta);
  }
}

void ReleaseDirectStoragePool(size_t total, size_t em, size_t un) noexcept {
  AdjustStoragePoolAccounting(total, false, &em, nullptr, &un, nullptr);
}

Status OpenRwFd(const std::string& path, const char* label, bool truncate,
                int* fd_out) {
  const int fd = platform::OpenFile(path,
                                    {.mode = platform::OpenMode::kReadWrite,
                                     .create = true,
                                     .truncate = truncate},
                                    0644);
  if (fd < 0) {
    return IoErrWithErrno(std::string("open failed on ") + label + " " + path,
                          errno);
  }
  *fd_out = fd;
  return Status::kSuccess;
}

template <typename HandleT, typename FdFieldT>
Status OpenCompanionFileLocked(
    const std::string& path, uint64_t gen, bool truncate, const char* label,
    std::shared_ptr<const HandleT>& active_handle,
    std::unordered_map<uint64_t, std::shared_ptr<const HandleT>>& retained_map,
    FdFieldT& fd_field, uint64_t& gen_field, uint64_t& offset_field,
    uint64_t* file_size_out) {
  active_handle.reset();
  fd_field = -1;
  offset_field = 0;
  auto handle = std::make_shared<HandleT>(-1, gen);
  int fd = -1;
  RETURN_IF_FAIL(OpenRwFd(path, label, truncate, &fd));
  handle->fd = fd;
  std::error_code ec;
  const auto fsize = fs::file_size(path, ec);
  if (ec) {
    return StatusError(StatusCode::kIOError, std::string("stat failed on ") +
                                                 label + " " + path + ": " +
                                                 ec.message());
  }
  retained_map[gen] = handle;
  active_handle = std::move(handle);
  fd_field = fd;
  gen_field = gen;
  offset_field = fsize;
  SetOpt<uint64_t>(file_size_out, fsize);
  return Status::kSuccess;
}

template <typename MutexT>
[[nodiscard]] std::unique_lock<MutexT> TryOrLockMutex(MutexT& mu,
                                                      bool try_only) {
  return try_only ? std::unique_lock<MutexT>(mu, std::try_to_lock)
                  : std::unique_lock<MutexT>(mu);
}

[[nodiscard]] std::unique_lock<std::shared_mutex> LockPageIfNotOwned(
    Page& page) {
  return page.IsExclusivelyOwnedByCurrentThread()
             ? std::unique_lock<std::shared_mutex>{}
             : std::unique_lock<std::shared_mutex>(*page.Latch());
}

struct ScopedRowChainEpoch {
  explicit ScopedRowChainEpoch(PageManager* p) : pm(p) {}
  ScopedRowChainEpoch(const ScopedRowChainEpoch&) = delete;
  ScopedRowChainEpoch& operator=(const ScopedRowChainEpoch&) = delete;
  ScopedRowChainEpoch(ScopedRowChainEpoch&&) = delete;
  ScopedRowChainEpoch& operator=(ScopedRowChainEpoch&&) = delete;
  ~ScopedRowChainEpoch() { pm->NoteRowChainChange(); }
  PageManager* pm;
};

void AccountPoolDelta(size_t& accounted, size_t target,
                      std::atomic<size_t>& total, size_t& loc_em,
                      std::atomic<size_t>& glob_em, size_t& loc_un,
                      std::atomic<size_t>& glob_un) noexcept {
  const size_t prev = std::exchange(accounted, target);
  if (target == prev) {
    return;
  }
  AtomicDelta(total, prev, target);
  const bool inc = target > prev;
  AdjustStoragePoolAccounting(inc ? target - prev : prev - target, inc, &loc_em,
                              &glob_em, &loc_un, &glob_un);
}

void InvalidateRuns(LsmBlockCache& cache,
                    const std::vector<LsmSortedRun>& runs) {
  for (const LsmSortedRun& r : runs) {
    cache.InvalidateRun(r.run_id);
  }
}

struct ScopedReopenDestroyedTree {
  LsmTreeState& tree;
  bool prev_destroyed;
  txn_id_t prev_by;
  uint64_t prev_gen;
  bool active{false};
  explicit ScopedReopenDestroyedTree(LsmTreeState& t)
      : tree(t),
        prev_destroyed(t.destroyed),
        prev_by(t.destroyed_by_txn),
        prev_gen(t.next_generation) {}
  Status ReopenFor(txn_id_t txn_id) {
    if (!tree.destroyed) {
      return Status::kSuccess;
    }
    if (tree.destroyed_by_txn != 0 && tree.destroyed_by_txn != txn_id) {
      return Status::kConflicts;
    }
    tree.destroyed = false;
    tree.destroyed_by_txn = 0;
    ++tree.next_generation;
    active = true;
    return Status::kSuccess;
  }
  void Restore() noexcept {
    if (active) {
      tree.destroyed = prev_destroyed;
      tree.destroyed_by_txn = prev_by;
      tree.next_generation = prev_gen;
      active = false;
    }
  }
  void Commit() noexcept { active = false; }
  ScopedReopenDestroyedTree(const ScopedReopenDestroyedTree&) = delete;
  ScopedReopenDestroyedTree& operator=(const ScopedReopenDestroyedTree&) =
      delete;
  ScopedReopenDestroyedTree(ScopedReopenDestroyedTree&&) = delete;
  ScopedReopenDestroyedTree& operator=(ScopedReopenDestroyedTree&&) = delete;
  ~ScopedReopenDestroyedTree() { Restore(); }
};

std::vector<LsmRunSpec> BuildRunSpecs(std::span<const LsmSortedRun> runs) {
  std::vector<LsmRunSpec> specs;
  specs.reserve(runs.size());
  for (const LsmSortedRun& r : runs) {
    specs.push_back(LsmRunSpec{.run_id = r.run_id,
                               .blocks = r.blocks,
                               .fd = r.file ? r.file->fd : -1});
  }
  return specs;
}

Status LockOpenedDbFdOrClose(int fd, const std::string& path) {
  if (platform::TryLockExclusive(fd) == 0) {
    return Status::kSuccess;
  }
  const int err = errno;
  platform::CloseFile(fd);
  if (err == EWOULDBLOCK || err == EAGAIN) {
    return StatusError(StatusCode::kConflicts,
                       "database file is already open: " + path);
  }
  return IoErrWithErrno("failed to lock database file " + path, err);
}

bool ApplyLsmDeltaToEntry(std::string_view key, const LogRecord& r,
                          bool undo_direction, std::string* target_val,
                          bool* target_del) {
  const bool is_del = r.type == LogType::kLsmDelete;
  bool b_del = !is_del && !r.lsm_had_prev, a_del = is_del;
  std::string_view b_bytes = b_del ? std::string_view{} : r.undo_data;
  std::string_view a_bytes = is_del ? std::string_view{} : r.redo_data;
  if (undo_direction) {
    std::swap(b_del, a_del);
    std::swap(b_bytes, a_bytes);
  }
  return TryApplyIndexListDelta(key, b_bytes, b_del, a_bytes, a_del, target_val,
                                target_del);
}

Status OpenTruncatedRwFd(const std::string& path, const char* label,
                         int* fd_out) {
  return OpenRwFd(path, label, /*truncate=*/true, fd_out);
}

void InitCommittedRowPageLinks(RowPage& rp, page_id_t prev_pid,
                               page_id_t next_pid, lsn_t link_lsn,
                               lsn_t max_lsn, uint32_t col_rows) noexcept {
  rp.prev_page_id_ = prev_pid;
  rp.next_page_id_ = next_pid;
  rp.columnar_row_count_ = col_rows;
  rp.committed_allocated_ = true;
  rp.committed_prev_page_id_ = prev_pid;
  rp.committed_next_page_id_ = next_pid;
  rp.committed_link_lsn_ = link_lsn;
  rp.committed_max_lsn_ = max_lsn;
  rp.committed_columnar_row_count_ = col_rows;
}

}  // namespace

uint64_t LsmSortedRun::DiskBytes() const noexcept {
  uint64_t total = 0;
  for (const LsmRunBlockMeta& bm : blocks) {
    total += bm.length;
  }
  return total;
}

size_t LsmTreeState::RunBytes(const LsmSortedRun& r) noexcept {
  size_t bytes =
      sizeof(LsmSortedRun) + (r.blocks.size() * sizeof(LsmRunBlockMeta));
  for (const LsmRunBlockMeta& bm : r.blocks) {
    bytes += bm.last_key.size() + bm.FilterBytes();
  }
  return bytes;
}

void LsmTreeState::SetCommittedEntryLocked(std::string key,
                                           CommittedEntry entry) {
  ++next_generation;
  ++committed_mutations_since_flush;
  dirty_since_checkpoint = true;
  auto [it, inserted] =
      committed_mem.try_emplace(std::move(key), std::move(entry));
  if (!inserted) {
    committed_mem_bytes -= CommittedEntryBytes(it->first, it->second);
    it->second = std::move(entry);
  }
  committed_mem_bytes += CommittedEntryBytes(it->first, it->second);
}

void LsmTreeState::MoveCommittedToImmutableLocked() noexcept {
  ++next_generation;
  immutable_mem = std::move(committed_mem);
  committed_mem.clear();
  immutable_mem_bytes = std::exchange(committed_mem_bytes, 0);
  immutable_mutations_since_flush =
      std::exchange(committed_mutations_since_flush, 0);
}

void LsmTreeState::ClearImmutableLocked() noexcept {
  ++next_generation;
  immutable_mem.clear();
  immutable_mem_bytes = 0;
  immutable_mutations_since_flush = 0;
}

void LsmTreeState::RestoreImmutableToCommittedLocked() {
  for (auto& [k, c] : immutable_mem) {
    // Newer committed entries win: an existing key is not overwritten by
    // an older immutable snapshot during rollback.
    auto [it, inserted] = committed_mem.try_emplace(k, std::move(c));
    if (inserted) {
      committed_mem_bytes += CommittedEntryBytes(it->first, it->second);
    }
  }
  committed_mutations_since_flush += immutable_mutations_since_flush;
  ClearImmutableLocked();
}

void LsmTreeState::AppendRunLocked(LsmSortedRun run) {
  const size_t bytes = RunBytes(run);
  runs.push_back(std::move(run));
  runs_bytes += bytes;
  dirty_since_checkpoint = true;
}

void LsmTreeState::ReplaceRunRangeLocked(
    size_t start_idx, size_t count, std::optional<LsmSortedRun> replacement) {
  if (start_idx > runs.size() || count > runs.size() - start_idx) {
    LOG(FATAL) << "LSM replacement exceeds run range";
  }
  for (size_t i = start_idx; i < start_idx + count; ++i) {
    runs_bytes -= RunBytes(runs[i]);
  }
  const auto erase_begin = runs.begin() + static_cast<ptrdiff_t>(start_idx);
  runs.erase(erase_begin, erase_begin + static_cast<ptrdiff_t>(count));
  if (replacement.has_value() && !replacement->blocks.empty()) {
    const size_t bytes = RunBytes(*replacement);
    runs.insert(runs.begin() + static_cast<ptrdiff_t>(start_idx),
                std::move(*replacement));
    runs_bytes += bytes;
  }
  dirty_since_checkpoint = true;
}

void LsmTreeState::ClearAllEntriesLocked() noexcept {
  memtable.clear();
  memtable_bytes = 0;
  committed_mem.clear();
  committed_mem_bytes = 0;
  committed_mutations_since_flush = 0;
  ClearImmutableLocked();
  runs.clear();
  runs_bytes = 0;
  dirty_since_checkpoint = true;
}

class PageManager::CheckpointWriter {
 public:
  explicit CheckpointWriter(int fd) : fd_(fd) {
    buf_.reserve(kStreamingChunkBytes);
  }
  [[nodiscard]] const Status& GetStatus() const noexcept { return status_; }

  void Append(const void* data, size_t len) {
    if (status_ != Status::kSuccess) {
      return;
    }
    const char* ptr = static_cast<const char*>(data);
    while (len > 0) {
      if (buf_.size() == kStreamingChunkBytes && !FlushChunk()) {
        return;
      }
      const size_t take = std::min(len, kStreamingChunkBytes - buf_.size());
      buf_.append(ptr, take);
      ptr += take;
      len -= take;
    }
  }
  template <typename... Ts>
  void Write(const Ts&... vs) {
    (Append(&vs, sizeof(vs)), ...);
  }
  void AppendString(std::string_view sv) {
    Write(static_cast<uint32_t>(sv.size()));
    Append(sv.data(), sv.size());
  }

  Status Finalize() {
    if (status_ != Status::kSuccess || !FlushChunk()) {
      return status_;
    }
    const uint32_t finalized_crc = crc_ ^ 0xffffffffU;
    status_ = PwriteAllFd(fd_, &finalized_crc, sizeof(finalized_crc),
                          written_offset_);
    if (status_ == Status::kSuccess) {
      written_offset_ += sizeof(crc_);
    }
    return status_;
  }

 private:
  bool FlushChunk() {
    if (buf_.empty()) {
      return true;
    }
    crc_ = Crc32CExtend(crc_, buf_.data(), buf_.size());
    status_ = PwriteAllFd(fd_, buf_.data(), buf_.size(), written_offset_);
    if (status_ != Status::kSuccess) {
      return false;
    }
    written_offset_ += buf_.size();
    buf_.clear();
    return true;
  }

  int fd_{-1};
  Status status_{Status::kSuccess};
  std::string buf_;
  uint64_t written_offset_{0};
  uint32_t crc_{0xffffffffU};
};

class PageManager::CheckpointReader {
 public:
  CheckpointReader(int fd, uint64_t payload_size)
      : fd_(fd), payload_size_(payload_size) {
    buf_.resize(kStreamingChunkBytes);
  }
  [[nodiscard]] uint64_t Remaining() const noexcept {
    return pos_ <= payload_size_ ? payload_size_ - pos_ : 0;
  }

  static Status VerifyFileCrc(int fd, uint64_t payload_size) {
    std::string chunk(static_cast<size_t>(std::min<uint64_t>(
                          kStreamingChunkBytes, payload_size)),
                      '\0');
    uint32_t crc = 0xffffffffU;
    uint32_t legacy_crc = 0;
    for (uint64_t off = 0; off < payload_size;) {
      const size_t to_read = static_cast<size_t>(
          std::min<uint64_t>(chunk.size(), payload_size - off));
      RETURN_IF_FAIL(PreadAllFd(fd, chunk.data(), to_read, off));
      crc = Crc32CExtend(crc, chunk.data(), to_read);
      legacy_crc = Crc32CExtend(legacy_crc, chunk.data(), to_read);
      off += to_read;
    }
    uint32_t stored_crc = 0;
    RETURN_IF_FAIL(
        PreadAllFd(fd, &stored_crc, sizeof(stored_crc), payload_size));
    return (crc ^ 0xffffffffU) == stored_crc || legacy_crc == stored_crc
               ? Status::kSuccess
               : Status::kCorrupt;
  }

  bool ReadBytes(void* dst, size_t len) {
    if (len > Remaining()) {
      return false;
    }
    char* out = static_cast<char*>(dst);
    for (size_t done = 0; done < len;) {
      if (buf_pos_ == buf_valid_ && !Refill()) {
        return false;
      }
      const size_t copy_n = std::min(buf_valid_ - buf_pos_, len - done);
      std::memcpy(out + done, buf_.data() + buf_pos_, copy_n);
      buf_pos_ += copy_n;
      pos_ += copy_n;
      done += copy_n;
    }
    return true;
  }
  template <typename... Ts>
  bool Read(Ts*... vs) {
    return (ReadBytes(vs, sizeof(*vs)) && ...);
  }
  bool ReadString(std::string* out) {
    uint32_t len = 0;
    if (!Read(&len) || len > Remaining()) {
      return false;
    }
    out->resize(len);
    return ReadBytes(out->data(), len);
  }

 private:
  bool Refill() {
    if (pos_ >= payload_size_) {
      return false;
    }
    const size_t to_read = static_cast<size_t>(
        std::min<uint64_t>(buf_.size(), payload_size_ - pos_));
    if (PreadAllFd(fd_, buf_.data(), to_read, pos_) != Status::kSuccess) {
      return false;
    }
    buf_pos_ = 0;
    buf_valid_ = to_read;
    return to_read > 0;
  }

  int fd_{-1};
  uint64_t payload_size_{0};
  uint64_t pos_{0};
  std::string buf_;
  size_t buf_pos_{0};
  size_t buf_valid_{0};
};

size_t PageManager::EffectiveLsmWriteBufferLimit() const noexcept {
  return std::max<size_t>(size_t{64} << 10, EffectiveBufferPoolLimit() / 8);
}

size_t PageManager::EffectiveLsmBlockCacheLimit() const noexcept {
  return std::max<size_t>(size_t{64} << 10, EffectiveBufferPoolLimit() / 8);
}

std::string PageManager::LsmFilePath(uint64_t generation) const {
  return CompanionPath(db_name_, ".lsm", generation);
}

ManagedLsmFile::~ManagedLsmFile() { CloseFd(fd); }

void PageManager::CloseLsmFileLocked() {
  active_lsm_file_.reset();
  retained_lsm_files_.clear();
  lsm_fd_ = -1;
  lsm_append_offset_ = 0;
}

void PageManager::CleanupStaleLsmFiles(uint64_t keep_generation) const {
  CleanupStaleCompanionFiles(db_name_, ".lsm", keep_generation);
}

void PageManager::CleanupStaleLsmFiles(
    const std::unordered_set<uint64_t>& keep_generations) const {
  CleanupStaleCompanionFiles(db_name_, ".lsm", keep_generations);
}

Status PageManager::OpenOrCreateLsmFileLocked(uint64_t generation,
                                              bool truncate,
                                              uint64_t* file_size_out) const {
  if (active_lsm_file_ != nullptr && lsm_generation_ == generation &&
      !truncate) {
    SetOpt(file_size_out, lsm_append_offset_);
    return Status::kSuccess;
  }
  return OpenCompanionFileLocked(LsmFilePath(generation), generation, truncate,
                                 "LSM file", active_lsm_file_,
                                 retained_lsm_files_, lsm_fd_, lsm_generation_,
                                 lsm_append_offset_, file_size_out);
}

void PageManager::AccountTreeMemoryLocked(LsmTreeState& tree) noexcept {
  const size_t c_target = tree.EstimateCommittedMemBytesLocked();
  if (c_target != tree.accounted_committed_bytes) {
    AtomicDelta(total_committed_lsm_mem_bytes_,
                std::exchange(tree.accounted_committed_bytes, c_target),
                c_target);
  }
  AccountPoolDelta(tree.accounted_bytes, tree.EstimateTotalMemoryBytesLocked(),
                   total_lsm_mem_bytes_, tree.accounted_emergency_bytes,
                   total_lsm_mem_emergency_bytes_,
                   tree.accounted_untracked_bytes,
                   total_lsm_mem_untracked_bytes_);
}

void PageManager::ReleaseAllTreeMemoryLocked() noexcept {
  total_committed_lsm_mem_bytes_.store(0, kRls);
  ReleaseDirectStoragePool(total_lsm_mem_bytes_.exchange(0, kAcqRel),
                           total_lsm_mem_emergency_bytes_.exchange(0, kAcqRel),
                           total_lsm_mem_untracked_bytes_.exchange(0, kAcqRel));
}

StatusOr<std::optional<LsmRunEntry>> PageManager::LsmFindInSortedRunsLocked(
    const LsmTreeState& tree, std::string_view key,
    bool* touched_disk_out) const {
  const size_t cache_lim = EffectiveLsmBlockCacheLimit();
  for (const auto& run : std::ranges::reverse_view(tree.runs)) {
    auto bit = LowerBoundBlock(run.blocks.begin(), run.blocks.end(), key);
    if (bit == run.blocks.end() || !bit->MayContain(key)) {
      continue;
    }
    const auto bidx = static_cast<uint32_t>(bit - run.blocks.begin());
    const int run_fd = run.file ? run.file->fd : lsm_fd_.load(kAcq);
    SetOpt(touched_disk_out, true);
    ASSIGN_OR_RETURN(std::shared_ptr<const DecodedLsmBlock>, blk,
                     lsm_cache_.GetOrLoad(run_fd, lsm_file_mu_, run.run_id,
                                          bidx, *bit, cache_lim, true));
    if (blk == nullptr) {
      return Status::kCorrupt;
    }
    if (const LsmRunEntry* e = blk->Find(key)) {
      return std::optional<LsmRunEntry>(*e);
    }
  }
  return std::optional<LsmRunEntry>{};
}

namespace {

template <typename FindRunsFn>
StatusOr<bool> LookupLsmLayers(const LsmTreeState& tree, std::string_view key,
                               bool check_mem, std::string* val_out,
                               lsn_t* lsn_out, bool* del_out,
                               FindRunsFn&& find_runs) {
  auto finish = [&](const auto& e) -> bool {
    if constexpr (requires { e.committed_lsn; }) {
      SetOpt(lsn_out, e.committed_lsn);
    }
    if (del_out != nullptr) {
      *del_out = e.deleted;
      if (val_out != nullptr) {
        *val_out = e.value;
      }
      return true;
    }
    if (e.deleted) {
      return false;
    }
    if (val_out != nullptr) {
      *val_out = e.value;
    }
    return true;
  };
  if (check_mem) {
    if (auto it = tree.memtable.find(key); it != tree.memtable.end()) {
      return finish(it->second);
    }
  }
  if (auto it = tree.committed_mem.find(key); it != tree.committed_mem.end()) {
    return finish(it->second);
  }
  if (auto it = tree.immutable_mem.find(key); it != tree.immutable_mem.end()) {
    return finish(it->second);
  }
  ASSIGN_OR_RETURN(std::optional<LsmRunEntry>, hit, find_runs());
  if (!hit.has_value()) {
    SetOpt<lsn_t>(lsn_out, 0);
    return false;
  }
  return finish(*hit);
}

}  // namespace

StatusOr<bool> PageManager::LsmLookupLiveLocked(const LsmTreeState& tree,
                                                std::string_view key,
                                                std::string* value_out,
                                                bool ignore_pending_destroy,
                                                bool* touched_disk_out) const {
  SetOpt(touched_disk_out, false);
  if (tree.destroyed && !ignore_pending_destroy) {
    return false;
  }
  return LookupLsmLayers(tree, key, true, value_out, nullptr, nullptr, [&] {
    return LsmFindInSortedRunsLocked(tree, key, touched_disk_out);
  });
}

StatusOr<bool> PageManager::LsmLookupCommittedLocked(const LsmTreeState& tree,
                                                     std::string_view key,
                                                     std::string* value_out,
                                                     lsn_t* lsn_out) const {
  if (tree.committed_destroyed) {
    SetOpt(lsn_out, tree.committed_destroy_lsn);
    return false;
  }
  return LookupLsmLayers(tree, key, false, value_out, lsn_out, nullptr, [&] {
    return LsmFindInSortedRunsLocked(tree, key, nullptr);
  });
}

StatusOr<bool> PageManager::LsmLookupCommittedBaselineLocked(
    const LsmTreeState& tree, std::string_view key, std::string* value_out,
    bool* deleted_out) const {
  return LookupLsmLayers(
      tree, key, false, value_out, nullptr, deleted_out,
      [&] { return LsmFindInSortedRunsLocked(tree, key, nullptr); });
}

void PageManager::TruncateLsmAppendTailLocked(
    uint64_t append_start,
    const std::shared_ptr<const ManagedLsmFile>& expected_file) const noexcept {
  const int fd = lsm_fd_.load(kAcq);
  if (fd < 0 ||
      (expected_file != nullptr && active_lsm_file_ != expected_file)) {
    return;
  }
  if (append_start <=
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) &&
      platform::Truncate(fd, static_cast<int64_t>(append_start)) == 0) {
    lsm_append_offset_ = append_start;
  } else {
    int64_t file_size = 0;
    if (platform::FileSize(fd, &file_size) == 0 && file_size >= 0) {
      lsm_append_offset_ = static_cast<uint64_t>(file_size);
    }
  }
}

void PageManager::AcquireLsmAppendWindow(
    uint64_t* append_start, std::shared_ptr<const ManagedLsmFile>* run_file) {
  std::scoped_lock file_lk(lsm_file_mu_);
  *append_start = lsm_append_offset_;
  *run_file = active_lsm_file_;
}

void PageManager::TruncateLsmTailSafe(
    uint64_t append_start,
    const std::shared_ptr<const ManagedLsmFile>& file_hint) {
  std::scoped_lock file_lk(lsm_file_mu_);
  TruncateLsmAppendTailLocked(append_start,
                              file_hint ? file_hint : active_lsm_file_);
}

bool PageManager::RunWindowMatches(
    const std::vector<LsmSortedRun>& live, size_t start_idx,
    const std::vector<LsmSortedRun>& snap) noexcept {
  if (live.size() < start_idx + snap.size()) {
    return false;
  }
  for (size_t i = 0; i < snap.size(); ++i) {
    if (live[start_idx + i].run_id != snap[i].run_id) {
      return false;
    }
  }
  return true;
}

Status PageManager::FlushTreeCommittedMemToDisk(page_id_t /*tree_id*/,
                                                LsmTreeState* tree) {
  std::optional<LsmStreamGuard> stream_guard(std::in_place, this);
  uint64_t epoch_snap = 0;
  uint64_t run_gen = 0;
  {
    std::unique_lock tree_lk(tree->mutex);
    if (tree->flushing_immutable || tree->committed_mem.empty()) {
      return Status::kSuccess;
    }
    tree->flushing_immutable = true;
    tree->MoveCommittedToImmutableLocked();
    epoch_snap = tree->destroy_epoch;
    run_gen = tree->next_generation++;
    AccountTreeMemoryLocked(*tree);
  }

  Status open_st = Status::kSuccess;
  {
    std::scoped_lock lk(lsm_file_mu_);
    const uint64_t target_gen = lsm_generation_ == 0 ? 1 : lsm_generation_;
    open_st = OpenOrCreateLsmFileLocked(target_gen, /*truncate=*/false);
  }
  auto rollback_immutable = [&]() {
    std::unique_lock tree_lk(tree->mutex);
    RestoreOrClearImmutableLocked(*tree, epoch_snap);
    AccountTreeMemoryLocked(*tree);
  };
  if (open_st != Status::kSuccess) {
    rollback_immutable();
    return open_st;
  }

  std::vector<LsmRunBlockMeta> out_blocks;
  uint64_t entry_count = 0, append_start = 0;
  bool has_tombstones = false;
  Status write_st = Status::kSuccess;
  std::unique_lock append_lk(lsm_append_mu_);
  std::shared_ptr<const ManagedLsmFile> run_file;
  AcquireLsmAppendWindow(&append_start, &run_file);
  {
    std::shared_lock read_lk(tree->mutex);
    auto it = tree->immutable_mem.begin();
    const auto end = tree->immutable_mem.end();
    write_st = WriteLsmRunStream(
        run_file ? run_file->fd : -1, lsm_file_mu_, &lsm_append_offset_,
        [&](LsmRunEntry* out) {
          if (it == end) {
            return false;
          }
          *out = {.key = it->first,
                  .value = it->second.value,
                  .deleted = it->second.deleted,
                  .committed_lsn = it->second.committed_lsn};
          ++it;
          return true;
        },
        &out_blocks, &entry_count, &has_tombstones);
  }
  if (write_st != Status::kSuccess) {
    TruncateLsmTailSafe(append_start, nullptr);
    append_lk.unlock();
    rollback_immutable();
    return write_st;
  }
  LsmSortedRun flushed{.generation = run_gen,
                       .run_id = next_lsm_run_id_.fetch_add(1, kRel),
                       .entry_count = entry_count,
                       .has_tombstones = has_tombstones,
                       .blocks = std::move(out_blocks),
                       .file = run_file};
  size_t num_runs = 0;
  bool published = false;
  {
    // Lock order: lsm_append_mu_ -> tree->mutex (so discards can truncate).
    std::unique_lock tree_lk(tree->mutex);
    if (tree->destroy_epoch == epoch_snap && !tree->committed_destroyed &&
        !flushed.blocks.empty()) {
      tree->AppendRunLocked(std::move(flushed));
      published = true;
    }
    tree->ClearImmutableLocked();
    tree->flushing_immutable = false;
    AccountTreeMemoryLocked(*tree);
    num_runs = tree->runs.size();
  }
  if (!published) {
    std::scoped_lock file_lk(lsm_file_mu_);
    if (lsm_append_offset_ > append_start) {
      TruncateLsmAppendTailLocked(append_start, run_file);
    }
  }
  append_lk.unlock();
  // Release stream slot before CompactTreeRunsToDisk to avoid rotation
  // deadlock.
  stream_guard.reset();
  return num_runs >= LsmTreeState::kCompactionThreshold
             ? CompactTreeRunsToDisk(0, tree, true)
             : Status::kSuccess;
}

Status PageManager::CompactTreeRunsToDisk(page_id_t /*tree_id*/,
                                          LsmTreeState* tree,
                                          bool drop_tombstones) {
  LsmStreamGuard stream_guard(this);
  std::vector<LsmSortedRun> runs_snap;
  size_t start_idx = 0;
  uint64_t epoch_snap = 0, compact_gen = 0;
  {
    std::unique_lock tree_lk(tree->mutex);
    const CompactionRange range = tree->compacting || tree->runs.size() < 2
                                      ? CompactionRange{}
                                      : SelectCompactionRange(tree->runs);
    if (range.count < 2) {
      return Status::kSuccess;
    }
    tree->compacting = true;
    start_idx = range.start;
    runs_snap.assign(
        tree->runs.begin() + static_cast<ptrdiff_t>(range.start),
        tree->runs.begin() + static_cast<ptrdiff_t>(range.start + range.count));
    epoch_snap = tree->destroy_epoch;
    compact_gen = tree->next_generation++;
  }
  const bool eff_drop = drop_tombstones && start_idx == 0;
  bool lsm_closed = false;
  {
    std::scoped_lock lk(lsm_file_mu_);
    lsm_closed = lsm_fd_ < 0;
  }
  if (lsm_closed) {
    // Release lsm_file_mu_ before tree->mutex (docs/lock_order.md).
    std::unique_lock tree_lk(tree->mutex);
    tree->compacting = false;
    return Status::kSuccess;
  }
  const std::vector<LsmRunSpec> specs = BuildRunSpecs(runs_snap);
  std::vector<LsmRunBlockMeta> out_blocks;
  uint64_t entry_count = 0, append_start = 0;
  bool has_tombstones = false;
  std::shared_ptr<const ManagedLsmFile> run_file;
  std::unique_lock append_lk(lsm_append_mu_);
  AcquireLsmAppendWindow(&append_start, &run_file);
  const int compact_fd = run_file ? run_file->fd : -1;
  Status merge_st =
      MergeLsmSourcesToFd(compact_fd, lsm_file_mu_, compact_fd, lsm_file_mu_,
                          &lsm_append_offset_, lsm_cache_, specs, nullptr,
                          eff_drop, &out_blocks, &entry_count, &has_tombstones);
  if (merge_st != Status::kSuccess) {
    TruncateLsmTailSafe(append_start, run_file);
    append_lk.unlock();
    std::unique_lock tree_lk(tree->mutex);
    tree->compacting = false;
    return merge_st;
  }
  LsmSortedRun compacted{.generation = compact_gen,
                         .run_id = next_lsm_run_id_.fetch_add(1, kRel),
                         .entry_count = entry_count,
                         .has_tombstones = has_tombstones,
                         .blocks = std::move(out_blocks),
                         .file = run_file};
  bool published = false;
  {
    std::unique_lock tree_lk(tree->mutex);
    if (tree->destroy_epoch == epoch_snap && !tree->committed_destroyed &&
        RunWindowMatches(tree->runs, start_idx, runs_snap)) {
      tree->ReplaceRunRangeLocked(start_idx, runs_snap.size(),
                                  std::move(compacted));
      InvalidateRuns(lsm_cache_, runs_snap);
      published = true;
    }
    tree->compacting = false;
    AccountTreeMemoryLocked(*tree);
  }
  if (!published && lsm_append_offset_ > append_start) {
    TruncateLsmTailSafe(append_start, run_file);
  }
  return Status::kSuccess;
}

void PageManager::MaybeFlushLsmWriteBuffers(page_id_t hint_tree_id) {
  const size_t limit = EffectiveLsmWriteBufferLimit();
  const size_t per_tree_flush = std::max<size_t>(size_t{64} << 10, limit / 4);
  if (LsmTreeState* hint = hint_tree_id != 0 ? FindTree(hint_tree_id) : nullptr;
      hint != nullptr) {
    bool eligible = false;
    {
      std::shared_lock tree_lk(hint->mutex);
      eligible = TreeEligibleForFlushLocked(*hint, per_tree_flush, limit);
    }
    if (eligible) {
      std::ignore = FlushTreeCommittedMemToDisk(hint_tree_id, hint);
    }
  }
  if (total_committed_lsm_mem_bytes_.load(kRel) <= limit) {
    return;
  }
  std::vector<std::tuple<size_t, page_id_t, LsmTreeState*>> candidates;
  {
    std::scoped_lock lk(trees_mu_);
    for (const auto& [tid, ptr] : lsm_trees_) {
      if (ptr == nullptr) {
        continue;
      }
      std::shared_lock tree_lk(ptr->mutex);
      if (TreeEligibleForFlushLocked(*ptr, 1, limit)) {
        candidates.emplace_back(ptr->EstimateCommittedMemBytesLocked(), tid,
                                ptr.get());
      }
    }
  }
  std::ranges::sort(candidates, std::greater<>{},
                    [](const auto& t) { return std::get<0>(t); });
  const size_t target = (limit * 3) / 4;
  for (const auto& [bytes, tid, tptr] : candidates) {
    (void)bytes;
    if (total_committed_lsm_mem_bytes_.load(kRel) <= target) {
      break;
    }
    std::ignore = FlushTreeCommittedMemToDisk(tid, tptr);
  }
}

StatusOr<std::unique_ptr<PageManager>> PageManager::Create(
    std::string_view db_name, size_t capacity, bool /*initialize_meta*/) {
  const std::string path(db_name);
  int fd = -1;
#ifdef TINYLAMB_OS_WINDOWS
  RETURN_IF_FAIL(OpenRwFd(path + ".lock", "database lock file", false, &fd));
  RETURN_IF_FAIL(LockOpenedDbFdOrClose(fd, path));
  int db_fd = -1;
  if (const Status st = OpenRwFd(path, "database file", false, &db_fd);
      st != Status::kSuccess) {
    (void)platform::UnlockFile(fd);
    platform::CloseFile(fd);
    return st;
  }
  platform::CloseFile(db_fd);
#else
  RETURN_IF_FAIL(OpenRwFd(path, "database file", false, &fd));
  RETURN_IF_FAIL(LockOpenedDbFdOrClose(fd, path));
#endif
  ScopeExit close_fd([fd] { platform::CloseFile(fd); });
  try {
    auto pm = std::unique_ptr<PageManager>(new PageManager(path, fd));
    close_fd.Release();
    if (capacity != 0) {
      pm->SetBufferPoolLimitBytesForTest(capacity);
    }
    return pm;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "failed to allocate page manager for " + path);
  } catch (...) {
    return StatusError(StatusCode::kRuntimeError,
                       "failed to construct page manager for " + path);
  }
}

PageManager::PageManager(std::string db_name, int lock_fd)
    : db_name_(std::move(db_name)),
      lock_fd_(lock_fd),
      reclaim_bridge_(std::make_shared<ReclaimBridge>()),
      ool_store_(db_name_) {
  reclaim_bridge_->pm = this;
  std::weak_ptr<ReclaimBridge> weak = reclaim_bridge_;
  reclaim_hook_ = ScopedReclaimHook(
      ReclaimStage::kCleanStorage, [weak = std::move(weak)](size_t target) {
        if (auto bridge = weak.lock()) {
          std::unique_lock<std::mutex> lk(bridge->mu, std::try_to_lock);
          if (lk.owns_lock() && bridge->pm != nullptr) {
            return bridge->pm->TryEvictForReclaim(target);
          }
        }
        return size_t{0};
      });
}

PageManager::~PageManager() {
  reclaim_hook_.Reset();
  if (reclaim_bridge_) {
    std::scoped_lock lk(reclaim_bridge_->mu);
    reclaim_bridge_->pm = nullptr;
  }
  DropAllState();
  CloseDatabaseFile();
}

PageManager::ManagedBlockFile::~ManagedBlockFile() { CloseFd(fd); }

std::shared_ptr<const PageManager::ManagedBlockFile>
PageManager::GetBlockFileHandle(uint64_t generation) const {
  std::scoped_lock lk(blocks_file_mu_);
  if (active_block_file_ != nullptr &&
      active_block_file_->generation == generation) {
    return active_block_file_;
  }
  auto it = retained_block_files_.find(generation);
  return it != retained_block_files_.end() ? it->second : nullptr;
}

size_t PageManager::EffectiveBufferPoolLimit() const noexcept {
  const size_t override_bytes = test_buffer_pool_limit_bytes_.load(kAcq);
  if (override_bytes > 0) {
    return override_bytes;
  }
  const auto& budget = ProcessMemoryBudget::Global();
  return std::min(budget.StoragePoolLimit(),
                  budget.EffectivePoolMaxBytes(MemoryPoolKind::kStorage));
}

std::string PageManager::BlocksFilePath(uint64_t generation) const {
  return CompanionPath(db_name_, ".blocks", generation);
}

void PageManager::AccountPageMemoryLocked(Page& p) noexcept {
  const size_t target = (p.Type() == PageType::kRowPage && !p.IsEvicted())
                            ? (sizeof(Page) + p.body.row_page.ApproxHeapBytes())
                            : sizeof(Page);
  AccountPoolDelta(p.accounted_bytes_, target, resident_bytes_,
                   p.accounted_emergency_bytes_, resident_emergency_bytes_,
                   p.accounted_untracked_bytes_, resident_untracked_bytes_);
}

void PageManager::ReleasePageMemoryOnEraseLocked(Page& p) noexcept {
  AccountPoolDelta(p.accounted_bytes_, 0, resident_bytes_,
                   p.accounted_emergency_bytes_, resident_emergency_bytes_,
                   p.accounted_untracked_bytes_, resident_untracked_bytes_);
}

void PageManager::AccountEvictedDirDeltaLocked(ssize_t bytes_delta) noexcept {
  if (bytes_delta == 0) {
    return;
  }
  const bool inc = bytes_delta > 0;
  AdjustStoragePoolAccounting(
      static_cast<size_t>(inc ? bytes_delta : -bytes_delta), inc,
      &evicted_dir_emergency_bytes_, nullptr, &evicted_dir_untracked_bytes_,
      nullptr);
}

void PageManager::EraseEvictedDescLocked(page_id_t pid) noexcept {
  if (const auto [erased, dir_delta] = evicted_pages_.Erase(pid); erased) {
    evicted_page_count_.fetch_sub(1, kRel);
    AccountEvictedDirDeltaLocked(dir_delta);
  }
}

void PageManager::ReleaseAllAccountedMemory() noexcept {
  ReleaseDirectStoragePool(resident_bytes_.exchange(0, kAcqRel),
                           resident_emergency_bytes_.exchange(0, kAcqRel),
                           resident_untracked_bytes_.exchange(0, kAcqRel));
  ReleaseDirectStoragePool(evicted_pages_.Bytes(),
                           std::exchange(evicted_dir_emergency_bytes_, 0),
                           std::exchange(evicted_dir_untracked_bytes_, 0));
  evicted_pages_.Clear();
}

void PageManager::NotePageTouchedLocked(BlockShard& shard, Page& p) {
  if (p.Type() == PageType::kRowPage && !p.IsEvicted() &&
      !p.body.row_page.IsColumnarStub() && !p.in_eviction_queue_) {
    p.in_eviction_queue_ = true;
    shard.eviction_fifo.push_back(p.PageID());
  }
}

void PageManager::CloseBlocksFileLocked() {
  active_block_file_.reset();
  retained_block_files_.clear();
  blocks_fd_ = -1;
  blocks_append_offset_ = 0;
}

void PageManager::CleanupStaleBlocksFiles(uint64_t keep_generation) const {
  CleanupStaleCompanionFiles(db_name_, ".blocks", keep_generation);
}

Status PageManager::OpenOrCreateBlocksFileLocked(uint64_t generation,
                                                 bool truncate,
                                                 uint64_t* file_size_out) {
  if (generation > kMaxU32) {
    return Status::kCorrupt;
  }
  if (blocks_fd_ >= 0 && blocks_generation_ == generation && !truncate) {
    SetOpt(file_size_out, blocks_append_offset_);
    return Status::kSuccess;
  }
  return OpenCompanionFileLocked(
      BlocksFilePath(generation), generation, truncate, "blocks file",
      active_block_file_, retained_block_files_, blocks_fd_, blocks_generation_,
      blocks_append_offset_, file_size_out);
}

void PageManager::NoteCommitReflected(lsn_t commit_end) noexcept {
  // Publish before committed state changes so latches order it before capture.
  AtomicMax(max_reflected_commit_end_, commit_end, kAcqRel);
}

Status PageManager::WaitForDurableLSN(lsn_t lsn) {
  if (lsn == 0) {
    return Status::kSuccess;
  }
  std::function<Status(lsn_t)> waiter;
  {
    std::scoped_lock lk(durable_waiter_mu_);
    waiter = durable_waiter_;
  }
  if (!waiter) {
    // Fail closed to uphold WAL-before-data (docs/recovery_invariants.md).
    return StatusError(StatusCode::kRuntimeError,
                       "durable waiter is not configured for WAL LSN " +
                           std::to_string(lsn) +
                           "; refusing to persist data before WAL durability");
  }
  return waiter(lsn);
}

std::shared_ptr<SpillStore> PageManager::GetOrCreateUncommittedSpillStore() {
  std::scoped_lock lk(uncommitted_spill_store_mu_);
  if (uncommitted_spill_store_ == nullptr) {
    uncommitted_spill_store_ = std::make_shared<SpillStore>();
  }
  return uncommitted_spill_store_;
}

void PageManager::DropUncommittedSpillSegment(uint64_t seg_id) noexcept {
  if (seg_id == kInvalidSpillSegmentId) {
    return;
  }
  std::scoped_lock lk(uncommitted_spill_store_mu_);
  if (uncommitted_spill_store_ != nullptr) {
    uncommitted_spill_store_->DropSegment(seg_id);
  }
}

StatusOr<std::shared_ptr<Page>> PageManager::EnsureEvictedPageResident(
    page_id_t pid, const EvictedPageDesc& initial_desc) {
  EvictedPageDesc desc = initial_desc;
  BlockShard& shard = BlockShardFor(pid);
  while (true) {
    std::optional<uint64_t> uncommitted_seg_id;
    {
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, pid)) {
        return p;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (auto uit = uncommitted_spills_.find(pid);
          uit != uncommitted_spills_.end()) {
        uncommitted_seg_id = uit->second;
      }
      if (const EvictedPageDesc* latest = evicted_pages_.Find(pid)) {
        desc = *latest;
      }
    }
    const bool has_disk = desc.HasCommittedDiskBlock();
    if ((!has_disk && !uncommitted_seg_id) ||
        (has_disk && desc.disk_length < kMinBlockRecordBytes)) {
      return Status::kCorrupt;
    }
    auto fresh = std::make_shared<Page>(pid, PageType::kRowPage);
    if (has_disk) {
      auto bf = GetBlockFileHandle(desc.file_gen);
      if (bf == nullptr) {
        {
          std::scoped_lock lk(shard.mu);
          if (auto p = FindResident(shard, pid)) {
            return p;
          }
          std::scoped_lock meta_lk(blocks_meta_mu_);
          const EvictedPageDesc* latest = evicted_pages_.Find(pid);
          if (latest == nullptr) {
            return Status::kNotExists;
          }
          desc = *latest;
        }
        bf = GetBlockFileHandle(desc.file_gen);
        if (bf == nullptr) {
          std::error_code ec;
          if (!fs::exists(BlocksFilePath(desc.file_gen), ec) || ec) {
            return Status::kCorrupt;
          }
          std::scoped_lock blk_lk(blocks_file_mu_);
          RETURN_IF_FAIL(OpenOrCreateBlocksFileLocked(desc.file_gen, false));
          bf = active_block_file_;
        }
        if (bf == nullptr) {
          return Status::kIOError;
        }
      }
      std::string raw(desc.disk_length, '\0');
      RETURN_IF_FAIL(
          PreadAllFd(bf->fd, raw.data(), desc.disk_length, desc.disk_offset));
      page_id_t prev_pid = 0, next_pid = 0;
      lsn_t link_lsn = 0, max_lsn = 0;
      std::shared_ptr<PackedSlots> packed;
      std::vector<lsn_t> lsns;
      slot_t non_empty = 0;
      RETURN_IF_FAIL(DecodeCommittedBlockRecord(raw, pid, &prev_pid, &next_pid,
                                                &link_lsn, &max_lsn, &packed,
                                                &lsns, &non_empty));
      RowPage& rp = fresh->body.row_page;
      InitCommittedRowPageLinks(rp, prev_pid, next_pid, link_lsn, max_lsn, 0);
      rp.committed_lsns_ = std::move(lsns);
      rp.SetSharedCleanSnapshot(std::move(packed), non_empty);
      rp.evicted_ = false;
      SetDiskLoc(rp, desc, false);
      fresh->SetPageLSN(max_lsn);
    } else {
      fresh->body.row_page.Initialize();
    }
    if (uncommitted_seg_id) {
      auto sp_store = GetOrCreateUncommittedSpillStore();
      auto sz_or = sp_store->SegmentSize(*uncommitted_seg_id);
      std::string overlay_raw;
      Status ov_st = sz_or.HasValue() ? Status::kSuccess : sz_or.GetStatus();
      if (ov_st.ok() && sz_or.Value() > 0) {
        overlay_raw.assign(static_cast<size_t>(sz_or.Value()), '\0');
        ov_st = sp_store->Read(*uncommitted_seg_id, 0, overlay_raw.data(),
                               overlay_raw.size());
      }
      if (!ov_st.ok()) {
        if (ov_st.GetCode() == StatusCode::kNotExists) {
          std::scoped_lock lk(shard.mu);
          if (auto p = FindResident(shard, pid)) {
            return p;
          }
          std::scoped_lock meta_lk(blocks_meta_mu_);
          const auto uit = uncommitted_spills_.find(pid);
          if (uit == uncommitted_spills_.end() ||
              uit->second != *uncommitted_seg_id) {
            continue;
          }
        }
        return ov_st;
      }
      RETURN_IF_FAIL(
          DecodeUncommittedOverlay(overlay_raw, &fresh->body.row_page));
    }
    fresh->SetEvicted(false);
    fresh->MarkReferenced();
    uint64_t seg_to_drop = kInvalidSpillSegmentId;
    bool retry = false;
    {
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, pid)) {
        return p;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      const auto uit = uncommitted_spills_.find(pid);
      const bool has_uit = uit != uncommitted_spills_.end();
      const bool ov_changed =
          uncommitted_seg_id ? (!has_uit || uit->second != *uncommitted_seg_id)
                             : has_uit;
      if (ov_changed) {
        retry = true;
      } else if (const EvictedPageDesc* latest = evicted_pages_.Find(pid);
                 latest == nullptr) {
        return Status::kNotExists;
      } else if (latest->HasCommittedDiskBlock() != has_disk ||
                 (has_disk && !DescEq(*latest, desc))) {
        desc = *latest;
        retry = true;
      } else {
        if (latest->HasCommittedDiskBlock()) {
          SetDiskLoc(fresh->body.row_page, *latest,
                     fresh->body.row_page.disk_dirty_);
        } else {
          SetDiskLoc(fresh->body.row_page,
                     {.disk_offset = kNoDisk, .disk_length = 0, .file_gen = 0},
                     fresh->body.row_page.disk_dirty_);
        }
        EraseEvictedDescLocked(pid);
        if (checkpoint_tracking_faultins_) {
          checkpoint_faulted_pids_.push_back(pid);
        }
        if (has_uit) {
          seg_to_drop = uit->second;
          uncommitted_spills_.erase(uit);
          uncommitted_spill_faults_.fetch_add(1, kRel);
        }
        max_page_id_ = std::max(max_page_id_, pid);
        if (has_disk) {
          AdvanceCommittedMaxPageId(pid);
        }
        shard.blocks[pid] = fresh;
        NotePageTouchedLocked(shard, *fresh);
        AccountPageMemoryLocked(*fresh);
      }
    }
    if (!retry) {
      DropUncommittedSpillSegment(seg_to_drop);
      return fresh;
    }
  }
}

Status PageManager::EnsurePidResident(page_id_t pid) {
  std::optional<EvictedPageDesc> desc;
  {
    BlockShard& shard = BlockShardFor(pid);
    std::scoped_lock lk(shard.mu);
    if (shard.blocks.contains(pid)) {
      return Status::kSuccess;
    }
    std::scoped_lock meta_lk(blocks_meta_mu_);
    const EvictedPageDesc* found = evicted_pages_.Find(pid);
    if (found == nullptr) {
      return Status::kNotExists;
    }
    desc = *found;
  }
  ASSIGN_OR_RETURN(std::shared_ptr<Page>, p,
                   EnsureEvictedPageResident(pid, *desc));
  (void)p;
  return Status::kSuccess;
}

Status PageManager::EvictColdPagesForTest(size_t target_bytes) {
  return EvictBatch(target_bytes);
}

void PageManager::MaybeEvictIfOverBudget(size_t target_bytes) {
  const size_t cache_lim = EffectiveLsmBlockCacheLimit();
  if (lsm_cache_.CachedBytes() > cache_lim) {
    lsm_cache_.EvictToTarget((cache_lim * 3) / 4);
  }
  if (resident_bytes_.load(kRel) <= EffectiveBufferPoolLimit()) {
    return;
  }
  std::ignore = EvictBatch(target_bytes);
}

size_t PageManager::TryEvictForReclaim(size_t bytes_needed) noexcept {
  if (bytes_needed == 0) {
    return 0;
  }
  size_t freed_total = 0;
  // NOLINTBEGIN(bugprone-empty-catch): preserve the noexcept reclaim path.
  try {
    const size_t cache_before = lsm_cache_.CachedBytes();
    if (cache_before > 0) {
      const size_t cache_target =
          cache_before > bytes_needed ? cache_before - bytes_needed : 0;
      freed_total +=
          lsm_cache_.EvictToTarget(cache_target, /*try_lock_only=*/true);
    }
    if (freed_total < bytes_needed) {
      const size_t rem = bytes_needed - freed_total;
      const size_t before = resident_bytes_.load(kRel);
      if (before > 0) {
        const size_t target = before > rem ? before - rem : 0;
        const Status evict_status = EvictBatch(target, true);
        if (evict_status != Status::kSuccess) {
          LOG(WARN) << "TryEvictForReclaim: EvictBatch(" << target
                    << " bytes) failed: " << evict_status;
        }
        const size_t after = resident_bytes_.load(kRel);
        if (before > after) {
          freed_total += (before - after);
        }
      }
    }
  } catch (...) {
  }
  // NOLINTEND(bugprone-empty-catch)
  return freed_total;
}

struct PageManager::EvictionDirtyCandidate {
  std::shared_ptr<Page> page{};
  page_id_t pid{0};
  uint64_t seq{0};
  uint64_t live_seq{0};
  lsn_t max_lsn{0};
  uint32_t length{0};
  size_t buf_offset{0};
  bool has_committed_io{false};
  bool committed_allocated{false};
  EvictedPageDesc existing_desc{};
  bool has_uncommitted{false};
  std::string live_overlay{};
  uint64_t uncommitted_seg_id{kInvalidSpillSegmentId};
  bool spill_failed{false};
};

void PageManager::RequeueEvictionLocked(BlockShard& shard, Page& p) {
  if (p.Type() == PageType::kRowPage && !p.IsEvicted() &&
      !p.in_eviction_queue_) {
    // Push directly under shard.mu without taking Page::Latch(); the
    // consumer re-validates type/evicted/stub after taking the latch.
    p.in_eviction_queue_ = true;
    shard.eviction_fifo.push_back(p.PageID());
  }
}

void PageManager::FinalizeEvictLocked(
    BlockShard& shard,
    FlatHashMap<page_id_t, std::shared_ptr<Page>>::iterator cur_it,
    page_id_t pid, Page& page, RowPage& rp, const EvictedPageDesc& desc) {
  rp.EvictPayloadsLocked();
  page.SetEvicted(true);
  ReleasePageMemoryOnEraseLocked(page);
  AccountEvictedDirDeltaLocked(evicted_pages_.Set(pid, desc));
  evicted_page_count_.fetch_add(1, kRel);
  shard.blocks.erase(cur_it);
}

void PageManager::DrainDeferredEvictionPids(bool try_locks_only) {
  uint64_t failed_shard_mask = 0;
  for (auto it = deferred_eviction_pids_.begin();
       it != deferred_eviction_pids_.end();) {
    const page_id_t pid = *it;
    const size_t s_idx = BlockShardIndex(pid);
    if (try_locks_only && ((failed_shard_mask & (uint64_t{1} << s_idx)) != 0)) {
      ++it;
      continue;
    }
    BlockShard& shard = block_shards_[s_idx];
    std::unique_lock<std::mutex> lk = TryOrLockMutex(shard.mu, try_locks_only);
    if (!lk.owns_lock()) {
      failed_shard_mask |= (uint64_t{1} << s_idx);
      ++it;
      continue;
    }
    if (auto p = FindResident(shard, pid)) {
      RequeueEvictionLocked(shard, *p);
    }
    it = deferred_eviction_pids_.erase(it);
  }
}

Status PageManager::TryFlushEvictionBatch(size_t /*target_bytes*/,
                                          bool try_locks_only,
                                          bool allow_uncommitted,
                                          bool* make_progress) {
  *make_progress = false;
  std::vector<std::shared_ptr<Page>> batch_pages;
  size_t scanned_bytes = 0;
  for (size_t s_step = 0;
       s_step < kNumBlockShards &&
       (scanned_bytes < kEvictionBatchTargetBytes || batch_pages.size() < 64);
       ++s_step) {
    BlockShard& shard =
        block_shards_[(eviction_shard_cursor_ + s_step) & kBlockShardMask];
    std::unique_lock<std::mutex> lk = TryOrLockMutex(shard.mu, try_locks_only);
    if (!lk.owns_lock()) {
      continue;
    }
    const size_t qlen = shard.eviction_fifo.size();
    for (size_t inspected = 0;
         inspected < qlen &&
         (scanned_bytes < kEvictionBatchTargetBytes || batch_pages.size() < 64);
         ++inspected) {
      const page_id_t pid = shard.eviction_fifo.front();
      shard.eviction_fifo.pop_front();
      auto it = shard.blocks.find(pid);
      if (it == shard.blocks.end() || it->second == nullptr ||
          it->second->Type() != PageType::kRowPage || it->second->IsEvicted()) {
        if (it != shard.blocks.end() && it->second != nullptr) {
          it->second->in_eviction_queue_ = false;
        }
        continue;
      }
      Page* p = it->second.get();
      if (!p->in_eviction_queue_) {
        continue;
      }
      if (p->TakeReferenced()) {
        shard.eviction_fifo.push_back(pid);
        continue;
      }
      p->in_eviction_queue_ = false;
      batch_pages.push_back(it->second);
      scanned_bytes += p->accounted_bytes_;
    }
  }
  eviction_shard_cursor_ = (eviction_shard_cursor_ + 1) & kBlockShardMask;
  if (batch_pages.empty()) {
    return Status::kSuccess;
  }

  std::string io_buf;
  std::vector<EvictionDirtyCandidate> dirty_items;
  dirty_items.reserve(batch_pages.size());
  std::vector<std::shared_ptr<Page>> retry_later;
  lsn_t max_batch_lsn = 0;
  size_t clean_evicted_bytes = 0;
  bool any_committed_io = false;

  for (auto& page_sp : batch_pages) {
    const page_id_t pid = page_sp->PageID();
    BlockShard& shard = BlockShardFor(pid);
    std::unique_lock page_lk(*page_sp->Latch(), std::try_to_lock);
    if (!page_lk.owns_lock()) {
      retry_later.push_back(std::move(page_sp));
      continue;
    }
    RowPage& rp = page_sp->body.row_page;
    if (page_sp->Type() != PageType::kRowPage || rp.evicted_ ||
        rp.IsColumnarStub()) {
      continue;
    }
    const bool clean_match =
        rp.committed_allocated_ && rp.LiveEqualsCommittedLocked();
    if (!clean_match && !allow_uncommitted) {
      retry_later.push_back(std::move(page_sp));
      continue;
    }
    EvictedPageDesc existing{.disk_offset = kNoDisk};
    bool disk_dirty = false;
    {
      auto lk = TryOrLockMutex(shard.mu, try_locks_only);
      if (!lk.owns_lock()) {
        retry_later.push_back(std::move(page_sp));
        continue;
      }
      disk_dirty = rp.disk_dirty_;
      existing = DescOf(rp);
      if (clean_match && !disk_dirty && existing.disk_offset != kNoDisk) {
        auto meta_lk = TryOrLockMutex(blocks_meta_mu_, try_locks_only);
        auto blk_lk = meta_lk.owns_lock()
                          ? TryOrLockMutex(blocks_file_mu_, try_locks_only)
                          : std::unique_lock<std::mutex>{};
        if (!meta_lk.owns_lock() || !blk_lk.owns_lock()) {
          retry_later.push_back(std::move(page_sp));
          continue;
        }
        const bool gen_alive =
            (active_block_file_ != nullptr &&
             active_block_file_->generation == existing.file_gen) ||
            retained_block_files_.contains(existing.file_gen);
        if (gen_alive) {
          if (auto cur_it = shard.blocks.find(pid);
              cur_it != shard.blocks.end() && cur_it->second == page_sp &&
              page_sp->Type() == PageType::kRowPage && !rp.evicted_ &&
              !rp.IsColumnarStub()) {
            clean_evicted_bytes += page_sp->accounted_bytes_;
            FinalizeEvictLocked(shard, cur_it, pid, *page_sp, rp, existing);
          }
          continue;
        }
        ClearDiskLoc(rp);
        disk_dirty = true;
        existing = {.disk_offset = kNoDisk};
      }
    }
    if (try_locks_only) {
      retry_later.push_back(std::move(page_sp));
      continue;
    }
    EvictionDirtyCandidate cand{.pid = pid,
                                .seq = rp.committed_seq_,
                                .live_seq = rp.live_seq_,
                                .committed_allocated = rp.committed_allocated_,
                                .existing_desc = existing};
    if (rp.committed_allocated_ &&
        (disk_dirty || existing.disk_offset == kNoDisk)) {
      cand.buf_offset = io_buf.size();
      AppendCommittedBlockRecord(pid, rp, &io_buf, &cand.length, nullptr,
                                 &cand.max_lsn);
      max_batch_lsn = std::max(max_batch_lsn, cand.max_lsn);
      cand.has_committed_io = any_committed_io = true;
    }
    if (!clean_match) {
      cand.has_uncommitted = true;
      EncodeUncommittedOverlay(rp, &cand.live_overlay);
    }
    cand.page = std::move(page_sp);
    dirty_items.push_back(std::move(cand));
  }

  for (const auto& sp : retry_later) {
    const page_id_t pid = sp->PageID();
    BlockShard& shard = BlockShardFor(pid);
    if (auto lk = TryOrLockMutex(shard.mu, try_locks_only); !lk.owns_lock()) {
      deferred_eviction_pids_.insert(pid);
    } else if (FindResident(shard, pid) == sp) {
      RequeueEvictionLocked(shard, *sp);
    }
  }
  *make_progress = !dirty_items.empty() || clean_evicted_bytes > 0 ||
                   retry_later.size() < batch_pages.size();
  if (dirty_items.empty()) {
    return Status::kSuccess;
  }

  auto cleanup_pending = [&](bool drop_spills) {
    for (auto& item : dirty_items) {
      if (drop_spills) {
        DropUncommittedSpillSegment(
            std::exchange(item.uncommitted_seg_id, kInvalidSpillSegmentId));
      }
      BlockShard& shard = BlockShardFor(item.pid);
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, item.pid)) {
        RequeueEvictionLocked(shard, *p);
      }
    }
  };
  if (any_committed_io) {
    if (const Status st = WaitForDurableLSN(
            std::max(max_batch_lsn, ReflectedCommitDurableTarget()));
        st != Status::kSuccess) {
      cleanup_pending(false);
      return st;
    }
  }
  for (auto& item : dirty_items) {
    if (!item.has_uncommitted) {
      continue;
    }
    auto sp_store = GetOrCreateUncommittedSpillStore();
    auto allocated = sp_store->AllocateSegment();
    if (!allocated.HasValue()) {
      item.spill_failed = true;
      continue;
    }
    const SpillSegmentId seg_id = allocated.Value();
    if (!item.live_overlay.empty() &&
        sp_store->Append(seg_id, item.live_overlay.data(),
                         item.live_overlay.size()) != Status::kSuccess) {
      sp_store->DropSegment(seg_id);
      item.spill_failed = true;
      continue;
    }
    item.uncommitted_seg_id = seg_id;
    std::string().swap(item.live_overlay);
  }

  uint64_t write_base = 0;
  uint32_t write_gen = 0;
  if (any_committed_io) {
    std::scoped_lock blk_lk(blocks_file_mu_);
    Status st = OpenOrCreateBlocksFileLocked(blocks_generation_, false);
    if (st == Status::kSuccess) {
      write_base = blocks_append_offset_;
      write_gen = static_cast<uint32_t>(blocks_generation_);
      st = PwriteAllFd(blocks_fd_, io_buf.data(), io_buf.size(), write_base);
    }
    if (st == Status::kSuccess) {
      st = DataSyncChecked(blocks_fd_, "blocks file");
    }
    if (st != Status::kSuccess) {
      cleanup_pending(true);
      return st;
    }
    blocks_append_offset_ = write_base + io_buf.size();
  }

  for (auto& item : dirty_items) {
    BlockShard& shard = BlockShardFor(item.pid);
    if (item.spill_failed) {
      DropUncommittedSpillSegment(
          std::exchange(item.uncommitted_seg_id, kInvalidSpillSegmentId));
      std::scoped_lock lk(shard.mu);
      if (shard.blocks.contains(item.pid)) {
        NotePageTouchedLocked(shard, *item.page);
      }
      continue;
    }
    bool dropped = false;
    {
      std::unique_lock page_lk(*item.page->Latch(), std::try_to_lock);
      std::scoped_lock lk(shard.mu);
      auto cur_it = shard.blocks.find(item.pid);
      RowPage& rp = item.page->body.row_page;
      const bool clean_ok = !item.has_uncommitted && rp.committed_allocated_ &&
                            rp.LiveEqualsCommittedLocked();
      const bool uncomm_ok =
          item.has_uncommitted && rp.live_seq_ == item.live_seq;
      if (!page_lk.owns_lock() || cur_it == shard.blocks.end() ||
          cur_it->second != item.page ||
          item.page->Type() != PageType::kRowPage || rp.evicted_ ||
          rp.committed_seq_ != item.seq || (!clean_ok && !uncomm_ok)) {
        if (cur_it != shard.blocks.end() && cur_it->second == item.page) {
          if (!page_lk.owns_lock()) {
            RequeueEvictionLocked(shard, *item.page);
          } else {
            NotePageTouchedLocked(shard, *item.page);
          }
        }
        dropped = true;
      } else {
        EvictedPageDesc desc{.disk_offset =
                                 EvictedPageDesc::kUncommittedOnlyDiskOffset};
        if (item.has_committed_io) {
          desc = {.disk_offset = write_base + item.buf_offset,
                  .disk_length = item.length,
                  .file_gen = write_gen};
          SetDiskLoc(rp, desc, false);
        } else if (item.committed_allocated) {
          desc = HasCleanDisk(rp) ? DescOf(rp) : item.existing_desc;
        }
        std::scoped_lock meta_lk(blocks_meta_mu_);
        if (desc.HasCommittedDiskBlock() &&
            GetBlockFileHandle(desc.file_gen) == nullptr) {
          rp.disk_dirty_ = true;
          NotePageTouchedLocked(shard, *item.page);
          dropped = true;
        } else {
          if (item.has_uncommitted) {
            uncommitted_spills_[item.pid] =
                std::exchange(item.uncommitted_seg_id, kInvalidSpillSegmentId);
            uncommitted_spill_evictions_.fetch_add(1, kRel);
          }
          FinalizeEvictLocked(shard, cur_it, item.pid, *item.page, rp, desc);
        }
      }
    }
    if (dropped) {
      DropUncommittedSpillSegment(
          std::exchange(item.uncommitted_seg_id, kInvalidSpillSegmentId));
    }
  }
  return Status::kSuccess;
}

Status PageManager::EvictBatch(size_t target_bytes, bool try_locks_only) {
  std::unique_lock<std::mutex> evict_lk(eviction_mu_, std::try_to_lock);
  if (!evict_lk.owns_lock()) {
    return Status::kSuccess;
  }
  if (!deferred_eviction_pids_.empty()) {
    DrainDeferredEvictionPids(try_locks_only);
  }
  for (const bool allow_uncommitted : {false, true}) {
    if (allow_uncommitted &&
        (try_locks_only || resident_bytes_.load(kRel) <= target_bytes)) {
      break;
    }
    for (size_t passes = 0;
         passes < 3 && resident_bytes_.load(kRel) > target_bytes; ++passes) {
      bool progress = false;
      RETURN_IF_FAIL(TryFlushEvictionBatch(target_bytes, try_locks_only,
                                           allow_uncommitted, &progress));
      if (!progress) {
        break;
      }
    }
  }
  return Status::kSuccess;
}

void PageManager::CloseDatabaseFile() {
  std::scoped_lock io_lk(checkpoint_io_mu_);
  {
    std::scoped_lock blk_lk(blocks_file_mu_);
    CloseBlocksFileLocked();
  }
  {
    std::scoped_lock lsm_lk(lsm_file_mu_);
    CloseLsmFileLocked();
  }
  if (lock_fd_ >= 0) {
    (void)platform::UnlockFile(lock_fd_);
    CloseFd(lock_fd_);
  }
}

void PageManager::SetCompactionCallback(std::function<void()> callback) {
  std::scoped_lock lk(compaction_cb_mu_);
  compaction_cb_ = std::move(callback);
}

void PageManager::SetDurableWaiter(std::function<Status(lsn_t)> waiter) {
  std::scoped_lock lk(durable_waiter_mu_);
  durable_waiter_ = std::move(waiter);
}

void PageManager::SetColumnarStubHydrator(ColumnarStubHydrator hydrator) {
  std::scoped_lock lk(stub_hydrator_mu_);
  stub_hydrator_ = std::move(hydrator);
}

void PageManager::SetRecoveryDestroyFloorLsns(
    std::unordered_map<page_id_t, lsn_t> floors) {
  std::scoped_lock lk(blocks_meta_mu_);
  recovery_destroy_floors_ = std::move(floors);
}

void PageManager::ClearRecoveryDestroyFloorLsns() {
  std::scoped_lock lk(blocks_meta_mu_);
  recovery_destroy_floors_.clear();
}

bool PageManager::IsRecoveryDestroyFloorCandidate(page_id_t pid) const {
  std::scoped_lock lk(blocks_meta_mu_);
  return !recovery_destroy_floors_.empty() &&
         recovery_destroy_floors_.contains(pid);
}

bool PageManager::ShouldSkipRecoveryByDestroyFloorLocked(page_id_t pid,
                                                         lsn_t lsn) const {
  if (recovery_destroy_floors_.empty()) {
    return false;
  }
  const auto fit = recovery_destroy_floors_.find(pid);
  return fit != recovery_destroy_floors_.end() && lsn <= fit->second;
}

Status PageManager::EnsureRecoveryStubHydrated(page_id_t pid, lsn_t lsn,
                                               bool* skip_out) {
  *skip_out = false;
  ColumnarStubHydrator hydrator;
  slot_t expected_rows = 0;
  {
    BlockShard& shard = BlockShardFor(pid);
    std::scoped_lock lk(shard.mu);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    if (ShouldSkipRecoveryByDestroyFloorLocked(pid, lsn)) {
      *skip_out = true;
      return Status::kSuccess;
    }
    const auto p = FindResident(shard, pid);
    if (p == nullptr || p->Type() != PageType::kRowPage) {
      return Status::kSuccess;
    }
    const RowPage& rp = p->body.row_page;
    if (!rp.IsColumnarStub()) {
      return Status::kSuccess;
    }
    if (lsn < rp.committed_link_lsn_) {
      *skip_out = true;
      return Status::kSuccess;
    }
    expected_rows = rp.RowCount();
    std::scoped_lock hlk(stub_hydrator_mu_);
    hydrator = stub_hydrator_;
  }
  if (!hydrator) {
    return StatusError(StatusCode::kCorrupt,
                       "columnar stub page encountered during WAL replay "
                       "without stub hydrator");
  }
  ASSIGN_OR_RETURN(std::vector<std::string>, encoded_rows,
                   hydrator(pid, expected_rows));
  if (encoded_rows.size() != expected_rows) {
    return StatusError(StatusCode::kCorrupt,
                       "backing tlcs block row count does not match columnar "
                       "stub for page " +
                           std::to_string(pid));
  }
  return HydrateColumnarStubPage(pid, std::move(encoded_rows));
}

void PageManager::DropAllState() {
  ool_store_.ResetInMemory();
  max_committed_txn_id_.store(0, kRls);
  unpersisted_committed_ops_.store(0, kRel);
  max_reflected_commit_end_.store(0, kRls);
  {
    std::scoped_lock evict_lk(eviction_mu_);
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    std::scoped_lock trees_lk(trees_mu_);
    std::scoped_lock blk_lk(blocks_file_mu_);
    std::scoped_lock lsm_lk(lsm_file_mu_);
    ClearTransientStateForCheckpointLoadLocked(/*close_files=*/true);
    lsm_generation_ = 0;
    uncommitted_spills_.clear();
    pending_destroyed_pages_.clear();
    checkpoint_tracking_faultins_ = false;
    checkpoint_faulted_pids_.clear();
    last_replay_pid_ = 0;
    same_page_replay_streak_ = 0;
    recovery_destroy_floors_.clear();
  }
  {
    std::scoped_lock spill_lk(uncommitted_spill_store_mu_);
    if (uncommitted_spill_store_ != nullptr) {
      uncommitted_spill_store_->Clear();
      uncommitted_spill_store_.reset();
    }
  }
  {
    std::scoped_lock lk(table_tails_mu_);
    table_tails_.clear();
    tail_reservations_.clear();
    unpublished_tail_pages_.clear();
  }
}

StatusOr<PageRef> PageManager::GetPage(page_id_t page_id, bool shared) {
  if (page_id == 0) {
    return Status::kNotExists;
  }
  BlockShard& shard = BlockShardFor(page_id);
  while (true) {
    std::shared_ptr<Page> page_sp;
    std::optional<EvictedPageDesc> ev_desc;
    {
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, page_id)) {
        if (p->Type() != PageType::kRowPage) {
          cache_misses_.fetch_add(1, kRel);
          return Status::kNotExists;
        }
        cache_hits_.fetch_add(1, kRel);
        page_sp = std::move(p);
      } else {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        cache_misses_.fetch_add(1, kRel);
        const EvictedPageDesc* found = evicted_pages_.Find(page_id);
        if (found == nullptr) {
          return Status::kNotExists;
        }
        evicted_faultins_.fetch_add(1, kRel);
        ev_desc = *found;
      }
    }
    if (ev_desc.has_value()) {
      MaybeEvictIfOverBudget(EffectiveBufferPoolLimit());
      ASSIGN_OR_RETURN(std::shared_ptr<Page>, resident,
                       EnsureEvictedPageResident(page_id, *ev_desc));
      page_sp = std::move(resident);
    }
    PageRef ref(page_sp, page_sp.get(), page_sp->Latch(), shared);
    if (page_sp->Type() != PageType::kRowPage) {
      ref.PageUnlock();
      return Status::kNotExists;
    }
    if (!page_sp->IsEvicted()) {
      // Lock order: Page::Latch() -> shard.mu; skip if contended.
      if (std::unique_lock lk(shard.mu, std::try_to_lock);
          lk.owns_lock() && FindResident(shard, page_id) == page_sp &&
          !page_sp->IsEvicted()) {
        AccountPageMemoryLocked(*page_sp);
        NotePageTouchedLocked(shard, *page_sp);
      }
      page_sp->MarkReferenced();
      return ref;
    }
    ref.PageUnlock();
  }
}

void PageManager::ReinsertFreeIdsLocked(std::span<const page_id_t> pids) {
  for (const page_id_t pid : pids) {
    free_ids_.Insert(pid);
  }
}

StatusOr<page_id_t> PageManager::PopOrAllocFreePidLocked(
    const std::unordered_set<page_id_t>* exclude_pids,
    bool check_resident_blocks, bool* recycled_out,
    std::vector<page_id_t>* skipped_free_ids) {
  page_id_t pid = 0;
  bool recycled = false;
  while (free_ids_.TryPop(&pid)) {
    if (pid == 0) {
      continue;
    }
    const bool rejected =
        evicted_pages_.Contains(pid) ||
        (exclude_pids != nullptr && exclude_pids->contains(pid)) ||
        (check_resident_blocks && BlockShardFor(pid).blocks.contains(pid));
    if (!rejected) {
      recycled = true;
      break;
    }
    skipped_free_ids->push_back(pid);
    pid = 0;
  }
  if (pid == 0) {
    ReinsertFreeIdsLocked(*skipped_free_ids);
    skipped_free_ids->clear();
    ASSIGN_OR_RETURN(page_id_t, fresh_pid, AllocateNextPageIdLocked());
    pid = fresh_pid;
  }
  if (recycled_out != nullptr) {
    *recycled_out = recycled;
  }
  return pid;
}

StatusOr<PageRef> PageManager::AllocateNewPage(Transaction& txn,
                                               PageType new_page_type) {
  // A recycled id may still be listed in a cached chain; see RowChainEpoch.
  ScopedRowChainEpoch epoch_bump(this);
  MaybeEvictIfOverBudget(EffectiveBufferPoolLimit());
  std::shared_ptr<Page> page_sp;
  page_id_t pid = 0;
  bool recycled = false;
  bool created_slot = false;
  std::vector<page_id_t> skipped_free_ids;
  while (true) {
    pid = 0;
    recycled = false;
    {
      std::scoped_lock meta_lk(blocks_meta_mu_);
      ASSIGN_OR_RETURN(
          page_id_t, chosen,
          PopOrAllocFreePidLocked(
              /*exclude_pids=*/nullptr,
              /*check_resident_blocks=*/false, &recycled, &skipped_free_ids));
      pid = chosen;
    }
    BlockShard& shard = BlockShardFor(pid);
    std::scoped_lock lk(shard.mu);
    if (recycled) {
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (evicted_pages_.Contains(pid)) {
        skipped_free_ids.push_back(pid);
        continue;
      }
      if (auto bit = shard.blocks.find(pid);
          bit != shard.blocks.end() && bit->second != nullptr) {
        if (bit->second->Type() != PageType::kUnknown) {
          // A live resident page must never be re-allocated or returned to
          // free_ids_.
          continue;
        }
        ReleasePageMemoryOnEraseLocked(*bit->second);
        shard.blocks.erase(bit);
      }
      ReinsertFreeIdsLocked(skipped_free_ids);
      skipped_free_ids.clear();
    }
    auto& slot = shard.blocks[pid];
    if (slot == nullptr) {
      slot = std::make_shared<Page>(pid, PageType::kUnknown);
      created_slot = true;
    } else {
      recycled = true;
    }
    page_sp = slot;
    break;
  }
  BlockShard& shard = BlockShardFor(pid);
  PageRef initialized(page_sp, page_sp.get(), page_sp->Latch(), false);
  if (recycled) {
    txn.InvalidatePageVersions(pid);
  }
  StatusOr<lsn_t> lsn_or = txn.AllocatePageLog(pid, new_page_type);
  if (!lsn_or.HasValue()) {
    txn.MarkFailed();
    initialized.PageUnlock();
    std::scoped_lock lk(shard.mu);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    auto it = shard.blocks.find(pid);
    bool can_reinsert_free = false;
    if (it == shard.blocks.end() || it->second == nullptr) {
      can_reinsert_free = true;
    } else if (it->second == page_sp &&
               (created_slot || it->second->Type() == PageType::kUnknown)) {
      ReleasePageMemoryOnEraseLocked(*it->second);
      shard.blocks.erase(it);
      can_reinsert_free = true;
    }
    if (can_reinsert_free) {
      free_ids_.Insert(pid);
    }
    return lsn_or.GetStatus();
  }
  const lsn_t lsn = lsn_or.Value();
  {
    std::scoped_lock lk(shard.mu);
    DropEvictedFlag(evicted_page_count_, *page_sp);
    initialized->PageInit(pid, new_page_type);
    initialized->SetExclusiveOwner(std::this_thread::get_id());
    initialized->SetPageLSN(lsn);
    AccountPageMemoryLocked(*page_sp);
    NotePageTouchedLocked(shard, *page_sp);
  }
  page_sp->MarkReferenced();
  return initialized;
}

Status PageManager::DestroyPage(Transaction& txn, Page* target) {
  if (target == nullptr) {
    return Status::kInvalidArgument;
  }
  ScopedRowChainEpoch epoch_bump(this);
  const page_id_t pid = target->PageID();
  BlockShard& shard = BlockShardFor(pid);
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.DestroyPageLog(pid));
  std::shared_ptr<Page> live_holder;
  while (true) {
    auto page_lk = LockPageIfNotOwned(*target);
    // Page::Latch() -> shard.mu -> blocks_meta_mu_ (docs/lock_order.md).
    std::scoped_lock lk(shard.mu);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    if (auto cur = FindResident(shard, pid)) {
      if (cur.get() != target) {
        live_holder = std::move(cur);
        target = live_holder.get();
        continue;
      }
      target->SetPageLSN(lsn);
      target->type_ = PageType::kUnknown;
      target->SetEvicted(false);
      target->body.row_page.ClearLiveState();
      AccountPageMemoryLocked(*target);
    }
    pending_destroyed_pages_[txn.ID()].push_back(pid);
    break;
  }
  return Status::kSuccess;
}

StatusOr<page_id_t> PageManager::AllocateNextPageIdLocked() {
  if (max_page_id_ >= kMaxPid - 1) {
    return StatusError(StatusCode::kNoSpace, "page ID space exhausted");
  }
  const page_id_t next = ++max_page_id_;
  if (next == kMetaPageId) {
    return StatusError(StatusCode::kNoSpace, "page ID space exhausted");
  }
  return next;
}

std::vector<page_id_t> PageManager::ReserveFreshPageIds(size_t count) {
  std::vector<page_id_t> out;
  out.reserve(count);
  std::scoped_lock meta_lk(blocks_meta_mu_);
  for (size_t i = 0; i < count; ++i) {
    StatusOr<page_id_t> next_or = AllocateNextPageIdLocked();
    if (!next_or.HasValue()) {
      break;
    }
    out.push_back(next_or.Value());
  }
  if (!out.empty()) {
    NoteRowChainChange();
  }
  return out;
}

void PageManager::ColumnarStubInstallGuard::MoveFrom(
    ColumnarStubInstallGuard&& o) noexcept {
  pm_ = std::exchange(o.pm_, nullptr);
  stub_install_lk_ = std::move(o.stub_install_lk_);
  first_pid_ = std::exchange(o.first_pid_, 0);
  commit_lsn_ = std::exchange(o.commit_lsn_, 0);
  has_prev_table_tail_ = std::exchange(o.has_prev_table_tail_, false);
  prev_table_tail_ = std::exchange(o.prev_table_tail_, 0);
  old_pids_ = std::move(o.old_pids_);
  old_pages_ = std::move(o.old_pages_);
  evicted_descs_ = std::move(o.evicted_descs_);
  installed_pids_ = std::move(o.installed_pids_);
  added_pids_ = std::move(o.added_pids_);
  retired_old_pids_ = std::move(o.retired_old_pids_);
  retired_overlays_ = std::move(o.retired_overlays_);
  active_ = std::exchange(o.active_, false);
}

PageManager::ColumnarStubInstallGuard::ColumnarStubInstallGuard(
    ColumnarStubInstallGuard&& o) noexcept {
  MoveFrom(std::move(o));
}

PageManager::ColumnarStubInstallGuard&
PageManager::ColumnarStubInstallGuard::operator=(
    ColumnarStubInstallGuard&& o) noexcept {
  if (this != &o) {
    if (active_) {
      std::ignore = Rollback();
    }
    MoveFrom(std::move(o));
  }
  return *this;
}

PageManager::ColumnarStubInstallGuard::~ColumnarStubInstallGuard() {
  if (active_) {
    std::ignore = Rollback();
  }
}

void PageManager::ColumnarStubInstallGuard::Reset() noexcept {
  active_ = false;
  *this = ColumnarStubInstallGuard{};
}

void PageManager::ColumnarStubInstallGuard::Commit() noexcept {
  if (!active_) {
    return;
  }
  if (pm_ != nullptr) {
    std::vector<std::shared_ptr<Page>> old_pages_to_drop;
    {
      std::scoped_lock meta_lk(pm_->blocks_meta_mu_);
      for (const auto& p : old_pages_) {
        if (p != nullptr) {
          pm_->ReleasePageMemoryOnEraseLocked(*p);
        }
      }
      old_pages_to_drop = std::move(old_pages_);
      for (const page_id_t pid : retired_old_pids_) {
        pm_->free_ids_.Insert(pid);
      }
      for (const page_id_t pid : installed_pids_) {
        pm_->AdvanceCommittedMaxPageId(pid);
      }
    }
    old_pages_to_drop.clear();
    for (const auto& [pid, seg_id] : retired_overlays_) {
      (void)pid;
      pm_->DropUncommittedSpillSegment(seg_id);
    }
    pm_->NoteCommitReflected(commit_lsn_);
  }
  Reset();
}

Status PageManager::ColumnarStubInstallGuard::Rollback() noexcept {
  if (!active_) {
    return Status::kSuccess;
  }
  Status result = Status::kSuccess;
  if (pm_ != nullptr) {
    try {
      FlatHashMap<page_id_t, EvictedPageDesc> evicted_map;
      evicted_map.reserve(evicted_descs_.size());
      for (const auto& [pid, desc] : evicted_descs_) {
        evicted_map.emplace(pid, desc);
      }
      auto erase_resident = [&](BlockShard& shard, page_id_t pid) {
        if (auto it = shard.blocks.find(pid); it != shard.blocks.end()) {
          if (it->second != nullptr) {
            pm_->ReleasePageMemoryOnEraseLocked(*it->second);
          }
          shard.blocks.erase(it);
        }
      };
      while (true) {
        std::vector<std::shared_ptr<Page>> stub_pages(installed_pids_.size());
        {
          AllBlockShardsLock all_shards(pm_->block_shards_);
          for (size_t i = 0; i < installed_pids_.size(); ++i) {
            stub_pages[i] = FindResident(pm_->BlockShardFor(installed_pids_[i]),
                                         installed_pids_[i]);
          }
        }
        // Lock order: stub_install_mu_ -> Page::Latch() -> block_shards_ ->
        // blocks_meta_mu_.
        std::vector<std::pair<page_id_t, Page*>> to_lock;
        for (size_t i = 0; i < installed_pids_.size(); ++i) {
          if (stub_pages[i] != nullptr &&
              !stub_pages[i]->IsExclusivelyOwnedByCurrentThread()) {
            to_lock.emplace_back(installed_pids_[i], stub_pages[i].get());
          }
        }
        std::ranges::sort(to_lock, {}, &std::pair<page_id_t, Page*>::first);
        std::vector<std::unique_lock<std::shared_mutex>> stub_locks;
        stub_locks.reserve(to_lock.size());
        for (const auto& [pid, page_ptr] : to_lock) {
          (void)pid;
          stub_locks.emplace_back(*page_ptr->Latch());
        }
        bool retry = false;
        {
          AllBlockShardsLock all_shards(pm_->block_shards_);
          std::scoped_lock meta_lk(pm_->blocks_meta_mu_);
          for (size_t i = 0; i < installed_pids_.size() && !retry; ++i) {
            retry = FindResident(pm_->BlockShardFor(installed_pids_[i]),
                                 installed_pids_[i]) != stub_pages[i];
          }
          if (!retry) {
            for (const page_id_t pid : installed_pids_) {
              erase_resident(pm_->BlockShardFor(pid), pid);
              pm_->EraseEvictedDescLocked(pid);
            }
            for (size_t i = 0; i < old_pids_.size(); ++i) {
              const page_id_t pid = old_pids_[i];
              BlockShard& shard = pm_->BlockShardFor(pid);
              if (old_pages_[i] != nullptr) {
                shard.blocks[pid] = old_pages_[i];
                old_pages_[i]->in_eviction_queue_ = false;
                PageManager::NotePageTouchedLocked(shard, *old_pages_[i]);
              } else if (auto evit = evicted_map.find(pid);
                         evit != evicted_map.end()) {
                erase_resident(shard, pid);
                pm_->AccountEvictedDirDeltaLocked(
                    pm_->evicted_pages_.Set(pid, evit->second));
                pm_->evicted_page_count_.fetch_add(1, kRel);
              }
            }
            pm_->ReinsertFreeIdsLocked(added_pids_);
            for (const auto& [pid, seg_id] : retired_overlays_) {
              pm_->uncommitted_spills_[pid] = seg_id;
            }
            pm_->NoteRowChainChange();
          }
        }
        if (!retry) {
          break;
        }
      }
      std::scoped_lock lk(pm_->table_tails_mu_);
      if (has_prev_table_tail_) {
        pm_->table_tails_[first_pid_] = prev_table_tail_;
      } else {
        pm_->table_tails_.erase(first_pid_);
      }
    } catch (...) {
      result = StatusFromCurrentException("ColumnarStubInstallGuard::Rollback");
    }
  }
  Reset();
  return result;
}

StatusOr<PageManager::ColumnarStubInstallGuard>
PageManager::BeginColumnarStubReplacement(
    page_id_t first_pid, const std::vector<page_id_t>& old_pids,
    const std::vector<uint32_t>& block_row_counts, lsn_t commit_lsn,
    const std::vector<page_id_t>& extra_stub_pids) {
  if (first_pid == 0 || old_pids.empty() || old_pids.front() != first_pid) {
    return Status::kInvalidArgument;
  }
  for (const uint32_t cnt : block_row_counts) {
    if (cnt == 0 || cnt > RowPage::kMaxColumnarRows) {
      return Status::kInvalidArgument;
    }
  }
  std::unordered_set<page_id_t> old_set;
  old_set.reserve(old_pids.size());
  for (const page_id_t pid : old_pids) {
    if (pid == 0 || !old_set.insert(pid).second) {
      return Status::kInvalidArgument;
    }
  }

  const size_t target_count = std::max<size_t>(1, block_row_counts.size());
  std::vector<page_id_t> pids;
  pids.reserve(target_count);
  std::vector<page_id_t> added_pids;
  std::vector<page_id_t> retired_old_pids;
  std::vector<std::pair<page_id_t, EvictedPageDesc>> evicted_descs;
  std::vector<std::pair<page_id_t, uint64_t>> retired_overlays;
  retired_overlays.reserve(old_pids.size());

  // Acquired before Page::Latch()/block_shards_/blocks_meta_mu_ so fuzzy
  // checkpoints cannot observe a mixed row-page/columnar-stub chain.
  std::unique_lock stub_install_lk(stub_install_mu_);

  std::vector<std::shared_ptr<Page>> old_pages(old_pids.size());
  {
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    for (size_t i = 0; i < old_pids.size(); ++i) {
      const page_id_t pid = old_pids[i];
      if (auto p = FindResident(BlockShardFor(pid), pid)) {
        if (p->Type() != PageType::kRowPage) {
          return Status::kNotExists;
        }
        old_pages[i] = std::move(p);
      } else if (!evicted_pages_.Contains(pid) && i < target_count) {
        return Status::kNotExists;
      }
    }
  }
  std::vector<std::unique_lock<std::shared_mutex>> held_locks(old_pids.size());
  for (size_t i = 0; i < old_pages.size(); ++i) {
    if (old_pages[i] == nullptr ||
        old_pages[i]->IsExclusivelyOwnedByCurrentThread()) {
      continue;
    }
    held_locks[i] = std::unique_lock(*old_pages[i]->Latch(), std::try_to_lock);
    if (!held_locks[i].owns_lock()) {
      return Status::kConflicts;
    }
  }
  {
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    lsn_t max_chain_lsn = commit_lsn;
    for (size_t i = 0; i < old_pids.size(); ++i) {
      const page_id_t pid = old_pids[i];
      auto cur = FindResident(BlockShardFor(pid), pid);
      if (old_pages[i] != nullptr) {
        if (cur != old_pages[i] || cur->Type() != PageType::kRowPage ||
            cur->IsEvicted()) {
          return Status::kConflicts;
        }
        max_chain_lsn = std::max({max_chain_lsn, cur->PageLSN(),
                                  cur->body.row_page.committed_max_lsn_});
      } else if (cur != nullptr ||
                 (!evicted_pages_.Contains(pid) && i < target_count)) {
        return Status::kConflicts;
      }
    }

    std::unordered_set<page_id_t> used_pids = old_set;
    std::vector<page_id_t> skipped_free_ids;
    std::vector<page_id_t> return_on_fail_ids;
    for (size_t i = 0; i < target_count; ++i) {
      if (i < old_pids.size()) {
        pids.push_back(old_pids[i]);
        continue;
      }
      page_id_t pid = 0;
      const size_t extra_idx = i - old_pids.size();
      if (extra_idx < extra_stub_pids.size()) {
        const page_id_t candidate = extra_stub_pids[extra_idx];
        if (candidate != kMetaPageId && candidate != kMaxPid &&
            !used_pids.contains(candidate) &&
            !BlockShardFor(candidate).blocks.contains(candidate) &&
            !evicted_pages_.Contains(candidate)) {
          pid = candidate;
          if (free_ids_.Contains(pid)) {
            free_ids_.Erase(pid);
            return_on_fail_ids.push_back(pid);
          }
        }
      }
      if (pid == 0) {
        StatusOr<page_id_t> chosen =
            PopOrAllocFreePidLocked(&used_pids, /*check_resident_blocks=*/true,
                                    nullptr, &skipped_free_ids);
        if (!chosen.HasValue()) {
          ReinsertFreeIdsLocked(return_on_fail_ids);
          return chosen.GetStatus();
        }
        pid = chosen.Value();
        return_on_fail_ids.push_back(pid);
      }
      used_pids.insert(pid);
      pids.push_back(pid);
      added_pids.push_back(pid);
    }
    ReinsertFreeIdsLocked(skipped_free_ids);
    for (const page_id_t pid : pids) {
      max_page_id_ = std::max(max_page_id_, pid);
    }

    for (size_t i = 0; i < target_count; ++i) {
      const page_id_t pid = pids[i];
      const page_id_t prev_pid = (i == 0) ? 0 : pids[i - 1];
      const page_id_t next_pid = (i + 1 < target_count) ? pids[i + 1] : 0;
      auto stub_sp = std::make_shared<Page>(pid, PageType::kRowPage);
      if (i < old_pages.size() && old_pages[i] != nullptr) {
        if (old_pages[i]->IsExclusivelyOwnedByCurrentThread()) {
          stub_sp->SetExclusiveOwner(std::this_thread::get_id());
        }
      } else {
        if (const EvictedPageDesc* found = evicted_pages_.Find(pid);
            found != nullptr) {
          evicted_descs.emplace_back(pid, *found);
          EraseEvictedDescLocked(pid);
        }
      }
      RowPage& rp = stub_sp->body.row_page;
      rp.Initialize();
      SetDiskLoc(rp, {.disk_offset = kNoDisk, .disk_length = 0, .file_gen = 0},
                 false);
      InitCommittedRowPageLinks(
          rp, prev_pid, next_pid, max_chain_lsn, max_chain_lsn,
          block_row_counts.empty() ? 0U : block_row_counts[i]);
      stub_sp->SetPageLSN(max_chain_lsn);
      AccountPageMemoryLocked(*stub_sp);
      BlockShardFor(pid).blocks[pid] = std::move(stub_sp);
    }

    for (size_t j = target_count; j < old_pids.size(); ++j) {
      const page_id_t pid = old_pids[j];
      if (old_pages[j] != nullptr) {
        BlockShardFor(pid).blocks.erase(pid);
      } else if (const EvictedPageDesc* found = evicted_pages_.Find(pid)) {
        evicted_descs.emplace_back(pid, *found);
        EraseEvictedDescLocked(pid);
      }
      retired_old_pids.push_back(pid);
    }
    for (page_id_t pid : old_pids) {
      if (const uint64_t seg = TakeUncommittedSpillLocked(pid);
          seg != kInvalidSpillSegmentId) {
        retired_overlays.emplace_back(pid, seg);
      }
    }
    NoteRowChainChange();
  }
  held_locks.clear();

  bool has_prev_table_tail = false;
  page_id_t prev_table_tail = 0;
  {
    std::scoped_lock lk(table_tails_mu_);
    if (const auto tail_it = table_tails_.find(first_pid);
        tail_it != table_tails_.end()) {
      has_prev_table_tail = true;
      prev_table_tail = tail_it->second;
    }
    table_tails_[first_pid] = pids.back();
  }

  ColumnarStubInstallGuard guard;
  guard.pm_ = this;
  guard.stub_install_lk_ = std::move(stub_install_lk);
  guard.first_pid_ = first_pid;
  guard.commit_lsn_ = commit_lsn;
  guard.has_prev_table_tail_ = has_prev_table_tail;
  guard.prev_table_tail_ = prev_table_tail;
  guard.old_pids_ = old_pids;
  guard.old_pages_ = std::move(old_pages);
  guard.evicted_descs_ = std::move(evicted_descs);
  guard.installed_pids_ = std::move(pids);
  guard.added_pids_ = std::move(added_pids);
  guard.retired_old_pids_ = std::move(retired_old_pids);
  guard.retired_overlays_ = std::move(retired_overlays);
  guard.active_ = true;
  return guard;
}

StatusOr<std::vector<page_id_t>>
PageManager::ReplaceTableChainWithColumnarStubs(
    page_id_t first_pid, const std::vector<page_id_t>& old_pids,
    const std::vector<uint32_t>& block_row_counts, lsn_t commit_lsn,
    const std::vector<page_id_t>& extra_stub_pids) {
  ASSIGN_OR_RETURN(
      ColumnarStubInstallGuard, guard,
      BeginColumnarStubReplacement(first_pid, old_pids, block_row_counts,
                                   commit_lsn, extra_stub_pids));
  std::vector<page_id_t> pids = guard.InstalledPids();
  guard.Commit();
  return pids;
}

Status PageManager::HydrateColumnarStubPage(
    page_id_t page_id, std::vector<std::string>&& encoded_rows) {
  BlockShard& shard = BlockShardFor(page_id);
  {
    std::scoped_lock lk(shard.mu);
    const auto p = FindResident(shard, page_id);
    if (p == nullptr || p->Type() != PageType::kRowPage) {
      return Status::kNotExists;
    }
  }
  auto snap = std::make_shared<PackedSlots>();
  size_t total_bytes = 0;
  slot_t non_empty = 0;
  for (const std::string& s : encoded_rows) {
    total_bytes += s.size();
    if (!s.empty()) {
      ++non_empty;
    }
  }
  snap->Reserve(encoded_rows.size(), total_bytes);
  for (size_t i = 0; i < encoded_rows.size(); ++i) {
    snap->Set(i, encoded_rows[i]);
  }
  std::vector<std::string>().swap(encoded_rows);
  while (true) {
    std::shared_ptr<Page> cur_sp;
    {
      std::scoped_lock lk(shard.mu);
      cur_sp = FindResident(shard, page_id);
      if (cur_sp == nullptr || cur_sp->Type() != PageType::kRowPage) {
        return Status::kNotExists;
      }
    }
    auto page_lk = LockPageIfNotOwned(*cur_sp);
    std::scoped_lock lk(shard.mu);
    if (FindResident(shard, page_id) != cur_sp) {
      continue;
    }
    if (cur_sp->Type() != PageType::kRowPage || cur_sp->IsEvicted()) {
      return Status::kNotExists;
    }
    Page* cur = cur_sp.get();
    RowPage& rp = cur->body.row_page;
    if (rp.IsColumnarStub()) {
      rp.live_clean_ref_ = snap;
      rp.live_packed_.Clear(/*release=*/true);
      std::vector<size_t>().swap(rp.hole_sizes_);
      rp.row_count_ = non_empty;
      rp.columnar_row_count_ = 0;
      if (rp.committed_columnar_row_count_ != 0 &&
          rp.CommittedPacked().empty()) {
        rp.committed_clean_ref_ = std::move(snap);
        rp.committed_packed_.Clear(/*release=*/true);
        rp.committed_lsns_.assign(rp.committed_clean_ref_->size(),
                                  rp.committed_link_lsn_);
        rp.committed_columnar_row_count_ = 0;
        rp.disk_dirty_ = true;
        ++rp.committed_seq_;
      }
      AccountPageMemoryLocked(*cur);
      NotePageTouchedLocked(shard, *cur);
    }
    break;
  }
  return Status::kSuccess;
}

LsmTreeState* PageManager::GetOrCreateTreeLocked(page_id_t tree_id) const {
  auto& ptr = lsm_trees_[tree_id];
  if (ptr == nullptr) {
    ptr = std::make_unique<LsmTreeState>();
  }
  return ptr.get();
}

LsmTreeState* PageManager::FindTreeLocked(page_id_t tree_id) const {
  auto it = lsm_trees_.find(tree_id);
  return it != lsm_trees_.end() ? it->second.get() : nullptr;
}

LsmTreeState* PageManager::GetOrCreateTree(page_id_t tree_id) const {
  std::scoped_lock lk(trees_mu_);
  return GetOrCreateTreeLocked(tree_id);
}

LsmTreeState* PageManager::FindTree(page_id_t tree_id) const {
  std::scoped_lock lk(trees_mu_);
  return FindTreeLocked(tree_id);
}

void PageManager::InitCommittedAllocPageLocked(Page& page, lsn_t lsn,
                                               bool preserve_owner) {
  if (page.Type() != PageType::kRowPage && lsn >= page.PageLSN()) {
    DropEvictedFlag(evicted_page_count_, page);
    page.PageInit(page.PageID(), PageType::kRowPage);
    if (preserve_owner) {
      page.SetExclusiveOwner(std::this_thread::get_id());
    }
  }
  if (page.Type() == PageType::kRowPage) {
    RowPage& rp = page.body.row_page;
    rp.committed_allocated_ = true;
    rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, lsn);
    rp.disk_dirty_ = true;
    ++rp.committed_seq_;
    page.SetPageLSN(std::max(page.PageLSN(), lsn));
  }
}

void PageManager::ApplyCommittedRowPageLinkLocked(Page& page, bool is_next,
                                                  page_id_t target_pid,
                                                  lsn_t lsn, bool update_live) {
  RowPage& rp = page.body.row_page;
  if (lsn >= rp.committed_link_lsn_) {
    if (update_live) {
      (is_next ? rp.next_page_id_ : rp.prev_page_id_) = target_pid;
    }
    (is_next ? rp.committed_next_page_id_ : rp.committed_prev_page_id_) =
        target_pid;
    rp.committed_link_lsn_ = lsn;
    rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, lsn);
    rp.disk_dirty_ = true;
    ++rp.committed_seq_;
    page.SetPageLSN(std::max(page.PageLSN(), lsn));
  }
}

Status PageManager::LsmInsert(Transaction& txn, page_id_t tree_id,
                              std::string_view key, std::string_view value) {
  LsmTreeState* tree = GetOrCreateTree(tree_id);
  auto check_absent = [&]() -> Status {
    ASSIGN_OR_RETURN(bool, hit, LsmLookupLiveLocked(*tree, key, nullptr));
    return hit ? Status::kDuplicates : Status::kSuccess;
  };
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    RETURN_IF_FAIL(check_absent());
    epoch = tree->next_generation;
  }
  std::unique_lock tree_lk(tree->mutex);
  ScopedReopenDestroyedTree reopen(*tree);
  RETURN_IF_FAIL(reopen.ReopenFor(txn.ID()));
  if (reopen.active || tree->next_generation != epoch) {
    RETURN_IF_FAIL(check_absent());
  }
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.LsmPutLog(tree_id, key, value, {}, false));
  reopen.Commit();
  RecordLsmMemtableMutationLocked(*tree, key, lsn, txn.ID(), value);
  return Status::kSuccess;
}

size_t PageManager::LsmUncommittedStateForTest(page_id_t tree_id) const {
  LsmTreeState* tree = FindTree(tree_id);
  if (tree == nullptr) {
    return 0;
  }
  std::shared_lock tree_lk(tree->mutex);
  return tree->memtable.size() + tree->active_uncommitted_ops;
}

namespace {
bool LiveInMemoryLocked(const LsmTreeState& tree, std::string_view key) {
  return !tree.destroyed &&
         LookupLsmLayers(tree, key, true, nullptr, nullptr, nullptr, [] {
           return StatusOr<std::optional<LsmRunEntry>>(std::nullopt);
         }).Value();
}
}  // namespace

Status PageManager::LsmInsertBatch(Transaction& txn, page_id_t tree_id,
                                   std::string_view suffix,
                                   const std::vector<std::string>& prefixes,
                                   size_t* inserted) {
  SetOpt<size_t>(inserted, 0);
  if (prefixes.empty()) {
    return Status::kSuccess;
  }
  if (prefixes.size() > LogRecord::kMaxLsmBatchKeys) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many keys for one kLsmPutBatch record");
  }
  if (std::ranges::any_of(prefixes, [](const std::string& p) {
        return p.size() > LogRecord::kMaxLsmBatchPrefixBytes;
      })) {
    return StatusError(StatusCode::kInvalidArgument,
                       "prefix exceeds kLsmPutBatch 16-bit length limit");
  }
  LsmTreeState* tree = GetOrCreateTree(tree_id);
  std::vector<std::string> fresh;
  std::string full;
  const auto probe = [&]() -> Status {
    fresh.clear();
    for (const std::string& prefix : prefixes) {
      full.assign(prefix);
      full.append(suffix);
      if (auto mit = tree->memtable.find(full);
          mit != tree->memtable.end() && !mit->second.deleted &&
          !mit->second.uncommitted_owners.empty() &&
          std::ranges::find(mit->second.uncommitted_owners, txn.ID()) ==
              mit->second.uncommitted_owners.end()) {
        return StatusError(StatusCode::kConflicts,
                           "LSM key is held by an uncommitted transaction");
      }
      // In-memory only: batch keys carry empty values, so overwriting a run key
      // is idempotent.
      if (!LiveInMemoryLocked(*tree, full)) {
        fresh.push_back(prefix);
      }
    }
    return Status::kSuccess;
  };
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    RETURN_IF_FAIL(probe());
    epoch = tree->next_generation;
  }
  // A destroyed tree has no live keys, so an empty `fresh` implies a live
  // tree whose every key already exists.
  if (fresh.empty()) {
    return Status::kSuccess;
  }
  std::unique_lock tree_lk(tree->mutex);
  ScopedReopenDestroyedTree reopen(*tree);
  RETURN_IF_FAIL(reopen.ReopenFor(txn.ID()));
  if (reopen.active || tree->next_generation != epoch) {
    RETURN_IF_FAIL(probe());
  }
  if (fresh.empty()) {
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.LsmPutBatchLog(tree_id, suffix, fresh));
  reopen.Commit();
  for (const std::string& prefix : fresh) {
    full.assign(prefix);
    full.append(suffix);
    AppendLsmMemEntryLocked(*tree, full, lsn, txn.ID(), std::string_view{});
  }
  AccountTreeMemoryLocked(*tree);
  SetOpt(inserted, fresh.size());
  return Status::kSuccess;
}

void PageManager::RecordLsmMemtableMutationLocked(
    LsmTreeState& tree, std::string_view key, lsn_t lsn, txn_id_t owner,
    std::optional<std::string_view> value) {
  AppendLsmMemEntryLocked(tree, key, lsn, owner, value);
  AccountTreeMemoryLocked(tree);
}

Status PageManager::LsmMutateExisting(Transaction& txn, page_id_t tree_id,
                                      std::string_view key,
                                      std::optional<std::string_view> new_val) {
  LsmTreeState* tree = GetOrCreateTree(tree_id);
  std::string existing;
  auto check_present = [&]() -> Status {
    ASSIGN_OR_RETURN(bool, found, LsmLookupLiveLocked(*tree, key, &existing));
    return found ? Status::kSuccess : Status::kNotExists;
  };
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    RETURN_IF_FAIL(check_present());
    epoch = tree->next_generation;
  }
  std::unique_lock tree_lk(tree->mutex);
  if (tree->next_generation != epoch) {
    RETURN_IF_FAIL(check_present());
  }
  ASSIGN_OR_RETURN(lsn_t, lsn,
                   new_val.has_value()
                       ? txn.LsmPutLog(tree_id, key, *new_val, existing, true)
                       : txn.LsmDeleteLog(tree_id, key, existing));
  RecordLsmMemtableMutationLocked(*tree, key, lsn, txn.ID(), new_val);
  return Status::kSuccess;
}

Status PageManager::LsmUpdate(Transaction& txn, page_id_t tree_id,
                              std::string_view key, std::string_view value) {
  return LsmMutateExisting(txn, tree_id, key, value);
}

Status PageManager::LsmDelete(Transaction& txn, page_id_t tree_id,
                              std::string_view key) {
  return LsmMutateExisting(txn, tree_id, key, std::nullopt);
}

StatusOr<std::string> PageManager::LsmRead(page_id_t tree_id,
                                           std::string_view key,
                                           const Transaction* reader) const {
  LsmTreeState* tree = FindTree(tree_id);
  if (tree == nullptr) {
    cache_misses_.fetch_add(1, kRel);
    return Status::kNotExists;
  }
  std::shared_lock tree_lk(tree->mutex);
  if (tree->DestroyVisibleTo(reader != nullptr ? reader->ID() : 0)) {
    cache_misses_.fetch_add(1, kRel);
    return Status::kNotExists;
  }
  std::string value;
  bool touched_disk = false;
  ASSIGN_OR_RETURN(
      bool, found,
      LsmLookupLiveLocked(*tree, key, &value, true, &touched_disk));
  (touched_disk ? cache_misses_ : cache_hits_).fetch_add(1, kRel);
  if (!found) {
    return Status::kNotExists;
  }
  return value;
}

namespace {

struct LsmSnapEntry {
  std::string key;
  std::string value;
  bool deleted{false};
};

template <typename EntryT>
std::vector<LsmSnapEntry> CopyLsmSnapshotRange(
    const std::map<std::string, EntryT, std::less<>>& src,
    std::string_view begin, std::string_view end,
    std::vector<std::pair<size_t, std::vector<txn_id_t>>>* owners_out =
        nullptr) {
  std::vector<LsmSnapEntry> out;
  for (auto it = begin.empty() ? src.begin() : src.lower_bound(begin);
       it != src.end(); ++it) {
    if (!end.empty() && end < it->first) {
      break;
    }
    if constexpr (std::is_same_v<EntryT, LsmTreeState::MemEntry>) {
      if (owners_out != nullptr && !it->second.uncommitted_owners.empty()) {
        owners_out->emplace_back(out.size(), it->second.uncommitted_owners);
      }
    }
    out.push_back(LsmSnapEntry{.key = it->first,
                               .value = it->second.value,
                               .deleted = it->second.deleted});
  }
  return out;
}

class PageManagerLsmScanCursor final : public LsmScanCursor {
 public:
  // Indexed by precedence: 0=memtable, 1=committed_mem, 2=immutable_mem,
  // >=3=disk runs (newest -> oldest).
  static constexpr uint32_t kNumMemSnaps = 3;

  PageManagerLsmScanCursor(
      int fd, std::mutex& file_mu, LsmBlockCache& cache, size_t cache_limit,
      std::array<std::vector<LsmSnapEntry>, kNumMemSnaps> mem_snaps,
      std::vector<std::unique_ptr<LsmSortedRun>> runs,
      const std::vector<uint32_t>& run_first_blocks, std::string begin,
      std::string end, bool ascending, Status status)
      : fd_(fd),
        snaps_(std::move(mem_snaps)),
        runs_(std::move(runs)),
        begin_(std::move(begin)),
        end_(std::move(end)),
        ascending_(ascending),
        heap_(HeapCmp{.ascending = ascending}),
        status_(std::move(status)) {
    snap_pos_.fill(kExhausted);
    run_cursors_.reserve(runs_.size());
    for (size_t i = 0; i < runs_.size(); ++i) {
      const auto& run = runs_[i];
      run_cursors_.emplace_back(
          run->file ? run->file->fd : fd_.fd, file_mu, cache, run->run_id,
          std::span<const LsmRunBlockMeta>(run->blocks), cache_limit, true,
          i < run_first_blocks.size() ? run_first_blocks[i] : 0);
    }
    SeedHeap();
  }

  bool Next(std::pair<std::string, std::string>* out) override {
    if (status_ != Status::kSuccess || out == nullptr) {
      return false;
    }
    while (!heap_.empty()) {
      const HeapItem top = heap_.top();
      heap_.pop();
      const std::string_view key = top.key;
      const auto& [val, del] = CurrentPayload(top.src);
      const bool emit = !del;
      while (!heap_.empty() && heap_.top().key == key) {
        const uint32_t loser = heap_.top().src;
        heap_.pop();
        AdvanceSource(loser);
        if (status_ != Status::kSuccess) {
          return false;
        }
      }
      if (emit) {
        out->first.assign(key);
        out->second.assign(val);
      }
      AdvanceSource(top.src);
      if (status_ != Status::kSuccess) {
        return false;
      }
      if (emit) {
        return true;
      }
    }
    return false;
  }

  bool SeekBefore(std::string_view key,
                  std::pair<std::string, std::string>* out) override {
    if (ascending_ || status_ != Status::kSuccess || out == nullptr) {
      return false;
    }
    heap_ = Heap(HeapCmp{ascending_});
    snap_pos_.fill(kExhausted);
    if (!begin_.empty() && key <= std::string_view(begin_)) {
      return false;
    }
    for (uint32_t s = 0; s < kNumMemSnaps; ++s) {
      const auto& vec = snaps_[s];
      auto it = std::lower_bound(
          vec.begin(), vec.end(), key,
          [](const LsmSnapEntry& e, std::string_view k) { return e.key < k; });
      if (it != vec.begin()) {
        --it;
        snap_pos_[s] = static_cast<size_t>(it - vec.begin());
        heap_.push(HeapItem{.key = vec[snap_pos_[s]].key, .src = s});
      }
    }
    const bool clamp_to_end = !end_.empty() && std::string_view(end_) < key;
    for (size_t i = 0; i < run_cursors_.size(); ++i) {
      Status st = run_cursors_[i].SeekForPrev(
          clamp_to_end ? std::string_view(end_) : key);
      if (st == Status::kSuccess && !clamp_to_end && run_cursors_[i].Valid() &&
          run_cursors_[i].Current().key == key) {
        st = run_cursors_[i].Prev();
      }
      if (st != Status::kSuccess) {
        status_ = st;
        return false;
      }
      MaybePushRun(i);
    }
    return Next(out);
  }

  [[nodiscard]] Status status() const override { return status_; }

 private:
  static constexpr size_t kExhausted = std::numeric_limits<size_t>::max();

  [[nodiscard]] uint32_t RunSrc(size_t run_idx) const {
    return kNumMemSnaps + static_cast<uint32_t>(runs_.size() - 1 - run_idx);
  }
  [[nodiscard]] size_t RunIndex(uint32_t src) const {
    return runs_.size() - 1 - static_cast<size_t>(src - kNumMemSnaps);
  }
  [[nodiscard]] bool InRange(std::string_view k) const {
    return ascending_ ? (end_.empty() || k <= std::string_view(end_))
                      : (begin_.empty() || std::string_view(begin_) <= k);
  }
  void MaybePushRun(size_t ri) {
    if (run_cursors_[ri].Valid()) {
      const std::string_view k = run_cursors_[ri].Current().key;
      if (InRange(k)) {
        heap_.push(HeapItem{.key = k, .src = RunSrc(ri)});
      }
    }
  }

  struct HeapItem {
    std::string_view key;
    uint32_t src;
  };
  struct HeapCmp {
    bool ascending{true};
    bool operator()(const HeapItem& a, const HeapItem& b) const {
      const int c = a.key.compare(b.key);
      return c != 0 ? (ascending ? c > 0 : c < 0) : a.src > b.src;
    }
  };
  using Heap = std::priority_queue<HeapItem, std::vector<HeapItem>, HeapCmp>;

  void SeedHeap() {
    if (status_ != Status::kSuccess) {
      return;
    }
    for (uint32_t s = 0; s < kNumMemSnaps; ++s) {
      if (!snaps_[s].empty()) {
        snap_pos_[s] = ascending_ ? 0 : (snaps_[s].size() - 1);
        heap_.push(HeapItem{.key = snaps_[s][snap_pos_[s]].key, .src = s});
      }
    }
    for (size_t i = 0; i < run_cursors_.size(); ++i) {
      const Status st =
          ascending_ ? (begin_.empty() ? run_cursors_[i].SeekToFirst()
                                       : run_cursors_[i].Seek(begin_))
                     : (end_.empty() ? run_cursors_[i].SeekToLast()
                                     : run_cursors_[i].SeekForPrev(end_));
      if (st != Status::kSuccess) {
        status_ = st;
        return;
      }
      MaybePushRun(i);
    }
  }

  void AdvanceSource(uint32_t src) {
    if (src < kNumMemSnaps) {
      size_t& pos = snap_pos_[src];
      if (pos == kExhausted) {
        return;
      }
      if (ascending_) {
        if (++pos >= snaps_[src].size()) {
          pos = kExhausted;
          return;
        }
      } else {
        if (pos == 0) {
          pos = kExhausted;
          return;
        }
        --pos;
      }
      heap_.push(HeapItem{.key = snaps_[src][pos].key, .src = src});
      return;
    }
    const size_t ri = RunIndex(src);
    const Status st =
        ascending_ ? run_cursors_[ri].Next() : run_cursors_[ri].Prev();
    if (st != Status::kSuccess) {
      status_ = st;
      return;
    }
    MaybePushRun(ri);
  }

  [[nodiscard]] std::pair<std::string_view, bool> CurrentPayload(
      uint32_t src) const {
    if (src < kNumMemSnaps) {
      const LsmSnapEntry& e = snaps_[src][snap_pos_[src]];
      return {e.value, e.deleted};
    }
    const LsmRunEntry& e = run_cursors_[RunIndex(src)].Current();
    return {e.value, e.deleted};
  }

  UniqueFd fd_;
  std::array<std::vector<LsmSnapEntry>, kNumMemSnaps> snaps_;
  std::array<size_t, kNumMemSnaps> snap_pos_{};
  std::vector<std::unique_ptr<LsmSortedRun>> runs_;
  std::vector<LsmRunCursor> run_cursors_;
  std::string begin_;
  std::string end_;
  bool ascending_{true};
  Heap heap_;
  Status status_{Status::kSuccess};
};

}  // namespace

size_t PageManager::LsmEstimateRangeCount(page_id_t tree_id,
                                          std::string_view begin,
                                          std::string_view end,
                                          size_t cap) const {
  if (!begin.empty() && !end.empty() && end < begin) {
    return 0;
  }
  LsmTreeState* tree = FindTree(tree_id);
  if (tree == nullptr) {
    return 0;
  }
  std::shared_lock tree_lk(tree->mutex);
  size_t total = 0;
  const auto count_map = [&](const auto& map) {
    for (auto it = map.lower_bound(begin);
         it != map.end() && (end.empty() || it->first <= end) && total < cap;
         ++it) {
      ++total;
    }
  };
  count_map(tree->committed_mem);
  count_map(tree->immutable_mem);
  count_map(tree->memtable);
  for (const LsmSortedRun& run : tree->runs) {
    if (total >= cap) {
      break;
    }
    const auto first =
        LowerBoundBlock(run.blocks.begin(), run.blocks.end(), begin);
    for (auto it = first; it != run.blocks.end(); ++it) {
      const bool last = !end.empty() && std::string_view(it->last_key) >= end;
      total +=
          (it == first || last) ? (it->entry_count + 1) / 2 : it->entry_count;
      if (last || total >= cap) {
        break;
      }
    }
  }
  return std::min(total, cap);
}

std::unique_ptr<LsmScanCursor> PageManager::OpenLsmScanCursor(
    page_id_t tree_id, std::string_view begin, std::string_view end,
    const Transaction* reader, bool ascending) const {
  const txn_id_t reader_txn_id = reader != nullptr ? reader->ID() : 0;

  using Cursor = PageManagerLsmScanCursor;
  std::array<std::vector<LsmSnapEntry>, Cursor::kNumMemSnaps> mem_snaps;
  std::vector<std::unique_ptr<LsmSortedRun>> runs_snap;
  std::vector<uint32_t> run_first_blocks;
  UniqueFd fd_copy;
  Status status = Status::kSuccess;

  const bool degenerate = !begin.empty() && !end.empty() && end < begin;
  LsmTreeState* tree = degenerate ? nullptr : FindTree(tree_id);
  if (tree != nullptr) {
    std::shared_lock tree_lk(tree->mutex);
    if (!tree->DestroyVisibleTo(reader_txn_id)) {
      std::vector<std::pair<size_t, std::vector<txn_id_t>>> mem_owners;
      mem_snaps[0] =
          CopyLsmSnapshotRange(tree->memtable, begin, end, &mem_owners);
      mem_snaps[1] = CopyLsmSnapshotRange(tree->committed_mem, begin, end);
      mem_snaps[2] = CopyLsmSnapshotRange(tree->immutable_mem, begin, end);
      runs_snap.reserve(tree->runs.size());
      run_first_blocks.reserve(tree->runs.size());
      for (const LsmSortedRun& run : tree->runs) {
        auto first = begin.empty() ? run.blocks.begin()
                                   : LowerBoundBlock(run.blocks.begin(),
                                                     run.blocks.end(), begin);
        auto last = end.empty() ? run.blocks.end()
                                : LowerBoundBlock(first, run.blocks.end(), end);
        if (last != run.blocks.end()) {
          ++last;
        }
        if (first != last && !end.empty() &&
            !(last - 1)->MayContainRange(begin, end)) {
          --last;
        }
        if (first == last) {
          continue;
        }
        auto slice = std::make_unique<LsmSortedRun>(
            LsmSortedRun{.generation = run.generation,
                         .run_id = run.run_id,
                         .entry_count = run.entry_count,
                         .has_tombstones = run.has_tombstones,
                         .blocks = {first, last},
                         .file = run.file});
        run_first_blocks.push_back(
            static_cast<uint32_t>(first - run.blocks.begin()));
        runs_snap.push_back(std::move(slice));
      }
      const bool needs_shared_fd = std::ranges::any_of(
          runs_snap, [](const auto& r) { return r->file == nullptr; });
      if (needs_shared_fd) {
        std::scoped_lock flk(lsm_file_mu_);
        if (lsm_fd_ >= 0) {
          fd_copy.Reset(platform::Dup(lsm_fd_));
        }
      }
      if (needs_shared_fd && fd_copy.fd < 0) {
        status = StatusError(StatusCode::kIOError,
                             "failed to duplicate LSM file descriptor");
      } else {
        struct ForeignBaseline {
          size_t memtable_idx{0};
          std::string value;
          bool deleted{true};
          bool found{false};
          bool has_own{false};
        };
        std::vector<std::string_view> foreign_keys;
        std::vector<ForeignBaseline> baselines;
        for (const auto& [idx, owners] : mem_owners) {
          if (reader_txn_id == 0 ||
              std::ranges::none_of(owners, [&](txn_id_t owner) {
                return owner != reader_txn_id;
              })) {
            continue;
          }
          const std::string_view key = mem_snaps[0][idx].key;
          ForeignBaseline base;
          base.memtable_idx = idx;
          const StatusOr<bool> base_found_or = LsmLookupCommittedBaselineLocked(
              *tree, key, &base.value, &base.deleted);
          if (!base_found_or.HasValue()) {
            status = base_found_or.GetStatus();
            break;
          }
          base.found = base_found_or.Value();
          foreign_keys.emplace_back(key);
          baselines.push_back(std::move(base));
        }
        if (status == Status::kSuccess && !foreign_keys.empty()) {
          const Status pending_st = reader->ForEachPendingLsmWritesBatch(
              tree_id, foreign_keys, [&](size_t pos, const LogRecord& r) {
                ForeignBaseline& base = baselines[pos];
                base.has_own = true;
                if (!ApplyLsmDeltaToEntry(foreign_keys[pos], r,
                                          /*undo_direction=*/false, &base.value,
                                          &base.deleted)) {
                  base.deleted = r.type == LogType::kLsmDelete;
                  base.value = base.deleted ? std::string() : r.redo_data;
                }
              });
          if (pending_st != Status::kSuccess) {
            status = pending_st;
          } else {
            for (ForeignBaseline& base : baselines) {
              LsmSnapEntry& me = mem_snaps[0][base.memtable_idx];
              if (base.has_own || base.found) {
                me.value = std::move(base.value);
                me.deleted = base.deleted;
              } else {
                me.value.clear();
                me.deleted = true;
              }
            }
          }
        }
      }
    }
  }

  const bool has_disk_runs = std::ranges::any_of(
      runs_snap, [](const auto& r) { return r && !r->blocks.empty(); });
  (tree == nullptr || has_disk_runs ? cache_misses_ : cache_hits_)
      .fetch_add(1, kRel);

  return std::unique_ptr<LsmScanCursor>(
      new Cursor(fd_copy.Release(), lsm_file_mu_, lsm_cache_,
                 EffectiveLsmBlockCacheLimit(), std::move(mem_snaps),
                 std::move(runs_snap), run_first_blocks, std::string(begin),
                 std::string(end), ascending, status));
}

Status PageManager::LsmDestroy(Transaction& txn, page_id_t tree_id) {
  LsmTreeState* tree = FindTree(tree_id);
  if (tree == nullptr) {
    return Status::kSuccess;
  }
  std::unique_lock tree_lk(tree->mutex);
  if (tree->destroyed_by_txn != 0) {
    return tree->destroyed_by_txn == txn.ID() ? Status::kSuccess
                                              : Status::kConflicts;
  }
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.LsmDestroyLog(tree_id));
  (void)lsn;
  tree->destroyed = true;
  tree->destroyed_by_txn = txn.ID();
  ++tree->next_generation;  // destroyed flips every probe to false (386)
  ++tree->active_uncommitted_ops;
  return Status::kSuccess;
}

Status PageManager::ApplyLsmPutBatchCommit(txn_id_t txn_id, lsn_t commit_lsn,
                                           const LogRecord& r,
                                           TransactionCommitState* state) {
  // Batch equivalent of per-key kLsmPut commit (all values are empty).
  NoteCommitReflected(commit_lsn);
  const lsn_t rec_lsn =
      r.record_lsn == LogRecord::kUnknownRecordLsn ? commit_lsn : r.record_lsn;
  const std::vector<std::string> keys = r.LsmBatchKeys();
  if (keys.empty()) {
    return StatusError(StatusCode::kCorrupt, "malformed kLsmPutBatch record");
  }
  LsmTreeState* tree = GetOrCreateTree(r.pid);
  bool applied_committed = false;
  {
    std::unique_lock tree_lk(tree->mutex);
    if (rec_lsn >= tree->committed_destroy_lsn) {
      applied_committed = true;
      tree->committed_destroyed = false;
      for (const std::string& key : keys) {
        lsn_t existing_lsn = 0;
        if (auto it = tree->committed_mem.find(key);
            it != tree->committed_mem.end()) {
          existing_lsn = it->second.committed_lsn;
        } else if (auto im = tree->immutable_mem.find(key);
                   im != tree->immutable_mem.end()) {
          existing_lsn = im->second.committed_lsn;
        }
        tree->SetCommittedEntryLocked(
            key, LsmTreeState::CommittedEntry{
                     .value = std::string(),
                     .deleted = false,
                     .committed_lsn = std::max(rec_lsn, existing_lsn),
                 });
      }
    }
    for (const std::string& key : keys) {
      tree->UpdateOrEraseMemtableEntryLocked(
          key, [&](LsmTreeState::MemEntry& me) {
            RemoveOneOwnerFromFront(&me.uncommitted_owners, txn_id);
            return !me.uncommitted_owners.empty();
          });
      if (tree->active_uncommitted_ops > 0) {
        --tree->active_uncommitted_ops;
      }
    }
    AccountTreeMemoryLocked(*tree);
  }
  if (applied_committed && state != nullptr) {
    state->any_lsm_commit = true;
    state->last_lsm_tree = r.pid;
  }
  return Status::kSuccess;
}

void PageManager::BeginTransactionCommit(txn_id_t txn_id) {
  AtomicMax(max_committed_txn_id_, txn_id, kRls);
}

Status PageManager::ApplyCommittedLsmPutOrDeleteLocked(LsmTreeState& tree,
                                                       const LogRecord& r,
                                                       lsn_t effective_lsn,
                                                       bool is_replay,
                                                       bool* applied_out) {
  if (effective_lsn < tree.committed_destroy_lsn) {
    return Status::kSuccess;
  }
  if (applied_out != nullptr) {
    *applied_out = true;
  }
  const bool is_delete = r.type == LogType::kLsmDelete;
  if (!is_delete) {
    if (is_replay) {
      tree.destroyed = false;
    }
    tree.committed_destroyed = false;
  }
  lsn_t existing_lsn = 0;
  std::string committed_val;
  ASSIGN_OR_RETURN(
      bool, committed_found,
      LsmLookupCommittedLocked(tree, r.key, &committed_val, &existing_lsn));
  bool committed_del = !committed_found;
  if (ApplyLsmDeltaToEntry(r.key, r, /*undo_direction=*/false, &committed_val,
                           &committed_del)) {
    tree.SetCommittedEntryLocked(
        r.key, LsmTreeState::CommittedEntry{
                   .value = std::move(committed_val),
                   .deleted = committed_del,
                   .committed_lsn = std::max(effective_lsn, existing_lsn),
               });
  } else if (effective_lsn >= existing_lsn) {
    tree.SetCommittedEntryLocked(
        r.key, LsmTreeState::CommittedEntry{
                   .value = is_delete ? std::string() : r.redo_data,
                   .deleted = is_delete,
                   .committed_lsn = effective_lsn,
               });
  }
  return Status::kSuccess;
}

void PageManager::ApplyCommittedLsmDestroyLocked(LsmTreeState& tree,
                                                 lsn_t effective_lsn,
                                                 bool is_replay) {
  if (effective_lsn < tree.committed_destroy_lsn) {
    return;
  }
  ++tree.destroy_epoch;
  if (is_replay) {
    tree.destroyed = true;
  }
  tree.committed_destroyed = true;
  tree.committed_destroy_lsn = effective_lsn;
  InvalidateRuns(lsm_cache_, tree.runs);
  tree.ClearAllEntriesLocked();
}

struct PageManager::LockedPageGuard {
  BlockShard* shard{nullptr};
  std::shared_ptr<Page> page_sp{};
  bool caller_owns_page{false};
  std::unique_lock<std::shared_mutex> page_lk{};
  std::unique_lock<std::mutex> shard_lk{};
};

StatusOr<bool> PageManager::AcquireLockedPage(page_id_t pid, bool track_max_pid,
                                              bool retry_io,
                                              LockedPageGuard* out) {
  BlockShard& shard = BlockShardFor(pid);
  if (track_max_pid) {
    AdvanceCommittedMaxPageId(pid);
  }
  while (true) {
    std::shared_ptr<Page> page_sp;
    std::optional<EvictedPageDesc> ev_desc;
    {
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, pid)) {
        page_sp = std::move(p);
      } else {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        const EvictedPageDesc* found = evicted_pages_.Find(pid);
        if (found == nullptr) {
          return false;
        }
        ev_desc = *found;
      }
    }
    if (ev_desc.has_value()) {
      auto resident = EnsureEvictedPageResident(pid, *ev_desc);
      if (retry_io && resident.GetStatus() == Status::kIOError) {
        resident = EnsureEvictedPageResident(pid, *ev_desc);
      }
      if (!resident.HasValue()) {
        if (!retry_io && resident.GetStatus() == Status::kNotExists) {
          continue;
        }
        return resident.GetStatus();
      }
      continue;
    }
    const bool caller_owns = page_sp->IsExclusivelyOwnedByCurrentThread();
    std::unique_lock<std::shared_mutex> page_lk = LockPageIfNotOwned(*page_sp);
    std::unique_lock<std::mutex> shard_lk(shard.mu);
    if (FindResident(shard, pid) != page_sp) {
      continue;
    }
    out->shard = &shard;
    out->page_sp = std::move(page_sp);
    out->caller_owns_page = caller_owns;
    out->page_lk = std::move(page_lk);
    out->shard_lk = std::move(shard_lk);
    return true;
  }
}

uint64_t PageManager::TakeUncommittedSpillLocked(page_id_t pid) {
  const auto uit = uncommitted_spills_.find(pid);
  if (uit == uncommitted_spills_.end()) {
    return kInvalidSpillSegmentId;
  }
  const uint64_t seg_id = uit->second;
  uncommitted_spills_.erase(uit);
  return seg_id;
}

void PageManager::FinishUncommittedLsmOpLocked(LsmTreeState& tree) {
  if (tree.active_uncommitted_ops > 0) {
    --tree.active_uncommitted_ops;
  }
  AccountTreeMemoryLocked(tree);
}

Status PageManager::ApplyTransactionCommitRecord(
    txn_id_t txn_id, lsn_t commit_lsn, const LogRecord& r,
    TransactionCommitState* state) {
  if (r.type == LogType::kLsmPutBatch) {
    return ApplyLsmPutBatchCommit(txn_id, commit_lsn, r, state);
  }
  NoteCommitReflected(commit_lsn);
  const lsn_t rec_lsn =
      r.record_lsn == LogRecord::kUnknownRecordLsn ? commit_lsn : r.record_lsn;
  auto acquire = [&](bool track_max, LockedPageGuard* g, bool* ok) -> Status {
    ASSIGN_OR_RETURN(bool, found,
                     AcquireLockedPage(r.pid, track_max, /*retry_io=*/true, g));
    *ok = found;
    return Status::kSuccess;
  };
  switch (r.type) {
    case LogType::kValueChunk:
    case LogType::kValueSeal:
      return Status::kSuccess;
    case LogType::kSystemAllocPage: {
      LockedPageGuard g;
      bool found = false;
      RETURN_IF_FAIL(acquire(true, &g, &found));
      if (found) {
        Page& page = *g.page_sp;
        InitCommittedAllocPageLocked(page, rec_lsn, g.caller_owns_page);
        AccountPageMemoryLocked(page);
        NotePageTouchedLocked(*g.shard, page);
      }
      break;
    }
    case LogType::kSystemDestroyPage: {
      uint64_t seg_to_drop = kInvalidSpillSegmentId;
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        std::shared_ptr<Page> page_sp;
        {
          std::scoped_lock lk(shard.mu);
          page_sp = FindResident(shard, r.pid);
          if (page_sp == nullptr) {
            std::scoped_lock meta_lk(blocks_meta_mu_);
            EraseEvictedDescLocked(r.pid);
            seg_to_drop = TakeUncommittedSpillLocked(r.pid);
            break;
          }
        }
        auto page_lk = LockPageIfNotOwned(*page_sp);
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        const auto cur = FindResident(shard, r.pid);
        if (cur != nullptr && cur != page_sp) {
          continue;
        }
        if (cur == page_sp) {
          DropEvictedFlag(evicted_page_count_, *page_sp);
          page_sp->body.row_page.ClearCommittedState(rec_lsn);
          page_sp->SetEvicted(false);
          page_sp->SetPageLSN(std::max(page_sp->PageLSN(), rec_lsn));
          AccountPageMemoryLocked(*page_sp);
        } else {
          EraseEvictedDescLocked(r.pid);
        }
        seg_to_drop = TakeUncommittedSpillLocked(r.pid);
        break;
      }
      DropUncommittedSpillSegment(seg_to_drop);
      break;
    }
    case LogType::kInsertRow:
    case LogType::kUpdateRow:
    case LogType::kCompensateUpdate:
    case LogType::kDeleteRow: {
      const bool is_del = (r.type == LogType::kDeleteRow);
      LockedPageGuard g;
      bool found = false;
      RETURN_IF_FAIL(acquire(!is_del, &g, &found));
      if (found) {
        Page& page = *g.page_sp;
        page.body.row_page.ApplyCommittedSlot(
            r.slot, is_del ? std::string_view{} : std::string_view(r.redo_data),
            rec_lsn);
        page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
        AccountPageMemoryLocked(page);
        NotePageTouchedLocked(*g.shard, page);
      }
      break;
    }
    case LogType::kSetRowPageNext:
    case LogType::kSetRowPagePrev: {
      const bool is_next = r.type == LogType::kSetRowPageNext;
      LockedPageGuard g;
      bool found = false;
      RETURN_IF_FAIL(acquire(false, &g, &found));
      if (found) {
        Page& page = *g.page_sp;
        ApplyCommittedRowPageLinkLocked(page, is_next, r.redo_pid, rec_lsn,
                                        /*update_live=*/false);
        page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
      }
      break;
    }
    case LogType::kLsmPut:
    case LogType::kLsmDelete: {
      LsmTreeState* tree = GetOrCreateTree(r.pid);
      bool applied_committed = false;
      {
        std::unique_lock tree_lk(tree->mutex);
        RETURN_IF_FAIL(ApplyCommittedLsmPutOrDeleteLocked(
            *tree, r, rec_lsn, /*is_replay=*/false, &applied_committed));
        tree->UpdateOrEraseMemtableEntryLocked(
            r.key, [&](LsmTreeState::MemEntry& me) {
              RemoveOneOwnerFromFront(&me.uncommitted_owners, txn_id);
              return !me.uncommitted_owners.empty();
            });
        FinishUncommittedLsmOpLocked(*tree);
      }
      if (applied_committed && state != nullptr) {
        state->any_lsm_commit = true;
        state->last_lsm_tree = r.pid;
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = FindTree(r.pid);
      if (tree != nullptr) {
        std::unique_lock tree_lk(tree->mutex);
        ApplyCommittedLsmDestroyLocked(*tree, rec_lsn, /*is_replay=*/false);
        if (tree->destroyed_by_txn == txn_id) {
          tree->destroyed_by_txn = 0;
        }
        FinishUncommittedLsmOpLocked(*tree);
      }
      break;
    }
    default:
      break;
  }
  if (state != nullptr) {
    ++state->applied_count;
    if ((state->applied_count & 63U) == 0) {
      if (state->any_lsm_commit) {
        MaybeFlushLsmWriteBuffers(state->last_lsm_tree);
      }
      if (resident_bytes_.load(kRel) > EffectiveBufferPoolLimit()) {
        MaybeEvictIfOverBudget(EffectiveBufferPoolLimit() * 7 / 8);
      }
    }
  }
  return Status::kSuccess;
}

void PageManager::FinishTransactionCommit(txn_id_t txn_id,
                                          const TransactionCommitState& state) {
  std::vector<page_id_t> destroyed_pids;
  {
    std::scoped_lock meta_lk(blocks_meta_mu_);
    auto it = pending_destroyed_pages_.find(txn_id);
    if (it != pending_destroyed_pages_.end()) {
      destroyed_pids = std::move(it->second);
      pending_destroyed_pages_.erase(it);
    }
  }
  for (const page_id_t pid : destroyed_pids) {
    BlockShard& shard = BlockShardFor(pid);
    std::scoped_lock lk(shard.mu);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    auto bit = shard.blocks.find(pid);
    const bool gone_from_blocks =
        bit == shard.blocks.end() || bit->second == nullptr;
    const bool stale_shell =
        !gone_from_blocks && bit->second->Type() == PageType::kUnknown;
    if (gone_from_blocks || stale_shell) {
      if (stale_shell) {
        ReleasePageMemoryOnEraseLocked(*bit->second);
        shard.blocks.erase(bit);
      }
      free_ids_.Insert(pid);
    }
  }
  if (state.any_lsm_commit) {
    MaybeFlushLsmWriteBuffers(state.last_lsm_tree);
  }
  if (resident_bytes_.load(kRel) > EffectiveBufferPoolLimit()) {
    MaybeEvictIfOverBudget(EffectiveBufferPoolLimit() * 7 / 8);
  }
  if (state.applied_count > 0) {
    const size_t ops =
        unpersisted_committed_ops_.fetch_add(state.applied_count, kRel) +
        state.applied_count;
    if (ops >= kCompactionPersistOpsThreshold) {
      unpersisted_committed_ops_.store(0, kRel);
      std::scoped_lock lk(compaction_cb_mu_);
      if (compaction_cb_) {
        compaction_cb_();
      }
    }
  }
}

Status PageManager::ApplyTransactionCommit(
    txn_id_t txn_id, lsn_t commit_lsn, const std::vector<LogRecord>& records) {
  TransactionCommitState state;
  for (const LogRecord& r : records) {
    if (const Status s =
            ApplyTransactionCommitRecord(txn_id, commit_lsn, r, &state);
        s != Status::kSuccess) {
      FinishTransactionCommit(txn_id, state);
      return s;
    }
  }
  // Publish max_committed_txn_id_ only after every record applied.
  BeginTransactionCommit(txn_id);
  FinishTransactionCommit(txn_id, state);
  return Status::kSuccess;
}

void PageManager::BeginTransactionAbort(txn_id_t txn_id) {
  BeginTransactionCommit(txn_id);
}

Status PageManager::ApplyTransactionAbortRecord(txn_id_t txn_id,
                                                const LogRecord& r) {
  if (r.type == LogType::kLsmPutBatch) {
    const std::vector<LogRecord> puts = r.ExpandLsmPutBatch();
    Status first_err = Status::kSuccess;
    for (const LogRecord& put : std::views::reverse(puts)) {
      const Status s = ApplyTransactionAbortRecord(txn_id, put);
      if (s != Status::kSuccess && first_err == Status::kSuccess) {
        first_err = s;
      }
    }
    return first_err;
  }
  auto acquire_resident = [&](bool skip_evicted, LockedPageGuard* g,
                              bool* ok) -> Status {
    ASSIGN_OR_RETURN(bool, found,
                     AcquireLockedPage(r.pid, false, /*retry_io=*/false, g));
    *ok = found && (!skip_evicted || !g->page_sp->IsEvicted());
    return Status::kSuccess;
  };
  switch (r.type) {
    case LogType::kValueChunk:
    case LogType::kValueSeal:
      return Status::kSuccess;
    case LogType::kInsertRow:
    case LogType::kUpdateRow:
    case LogType::kDeleteRow:
    case LogType::kSetRowPageNext:
    case LogType::kSetRowPagePrev: {
      LockedPageGuard g;
      bool found = false;
      RETURN_IF_FAIL(acquire_resident(true, &g, &found));
      if (!found) {
        return Status::kSuccess;
      }
      RowPage& rp = g.page_sp->body.row_page;
      if (r.type == LogType::kInsertRow || r.type == LogType::kUpdateRow ||
          r.type == LogType::kDeleteRow) {
        // Restoring a previously admitted image bypasses admission budgeting.
        rp.RestoreLiveSlot(r.slot, r.type == LogType::kInsertRow
                                       ? std::string_view{}
                                       : std::string_view(r.undo_data));
      } else {
        if (r.type == LogType::kSetRowPageNext) {
          rp.SetNextPageImpl(r.undo_pid);
        } else {
          rp.SetPrevPageImpl(r.undo_pid);
        }
        ++rp.live_seq_;
        g.shard_lk.unlock();
        g.page_lk.unlock();
        NoteRowChainChange();
      }
      return Status::kSuccess;
    }
    case LogType::kSystemAllocPage: {
      uint64_t seg_to_drop = kInvalidSpillSegmentId;
      BlockShard& shard = BlockShardFor(r.pid);
      auto finish_alloc_abort_locked = [&](bool has_resident) {
        if (!has_resident) {
          if (const EvictedPageDesc* found = evicted_pages_.Find(r.pid);
              found != nullptr && !found->HasCommittedDiskBlock()) {
            EraseEvictedDescLocked(r.pid);
          }
        }
        seg_to_drop = TakeUncommittedSpillLocked(r.pid);
        free_ids_.Insert(r.pid);
      };
      while (true) {
        std::shared_ptr<Page> page_sp;
        {
          std::scoped_lock lk(shard.mu);
          auto bit = shard.blocks.find(r.pid);
          if (bit != shard.blocks.end() && bit->second != nullptr &&
              bit->second.use_count() > 1) {
            page_sp = bit->second;
          } else {
            std::scoped_lock meta_lk(blocks_meta_mu_);
            const bool has_resident =
                bit != shard.blocks.end() && bit->second != nullptr;
            if (has_resident) {
              DropEvictedFlag(evicted_page_count_, *bit->second);
              ReleasePageMemoryOnEraseLocked(*bit->second);
              shard.blocks.erase(bit);
            }
            finish_alloc_abort_locked(has_resident);
            break;
          }
        }
        const bool caller_owns_page =
            page_sp->IsExclusivelyOwnedByCurrentThread();
        auto page_lk = LockPageIfNotOwned(*page_sp);
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        const auto cur = FindResident(shard, r.pid);
        if (cur != nullptr && cur != page_sp) {
          continue;
        }
        const bool has_resident = cur == page_sp;
        if (has_resident) {
          DropEvictedFlag(evicted_page_count_, *page_sp);
          page_sp->PageInit(r.pid, PageType::kUnknown);
          if (caller_owns_page) {
            page_sp->SetExclusiveOwner(std::this_thread::get_id());
          }
          AccountPageMemoryLocked(*page_sp);
        }
        finish_alloc_abort_locked(has_resident);
        break;
      }
      DropUncommittedSpillSegment(seg_to_drop);
      break;
    }
    case LogType::kSystemDestroyPage: {
      LockedPageGuard g;
      bool found = false;
      RETURN_IF_FAIL(acquire_resident(false, &g, &found));
      if (found) {
        g.page_sp->type_ = PageType::kRowPage;
        g.page_sp->body.row_page.ResetLiveToCommitted();
        AccountPageMemoryLocked(*g.page_sp);
        NotePageTouchedLocked(*g.shard, *g.page_sp);
      }
      break;
    }
    case LogType::kLsmPut:
    case LogType::kLsmDelete: {
      const bool is_delete = r.type == LogType::kLsmDelete;
      LsmTreeState* tree = FindTree(r.pid);
      if (tree != nullptr) {
        std::unique_lock tree_lk(tree->mutex);
        tree->UpdateOrEraseMemtableEntryLocked(
            r.key, [&](LsmTreeState::MemEntry& me) {
              RemoveOneOwnerFromBack(&me.uncommitted_owners, txn_id);
              if (me.uncommitted_owners.empty()) {
                return false;
              }
              const bool undo_del = !is_delete && !r.lsm_had_prev;
              if (ApplyLsmDeltaToEntry(r.key, r, /*undo_direction=*/true,
                                       &me.value, &me.deleted)) {
                me.generation = tree->next_generation++;
              } else if ((is_delete && me.deleted) ||
                         (!is_delete && !me.deleted &&
                          me.value == r.redo_data)) {
                me.value = undo_del ? std::string() : r.undo_data;
                me.deleted = undo_del;
                me.generation = tree->next_generation++;
              }
              return true;
            });
        FinishUncommittedLsmOpLocked(*tree);
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = FindTree(r.pid);
      if (tree != nullptr) {
        std::unique_lock tree_lk(tree->mutex);
        tree->destroyed = false;
        tree->destroyed_by_txn = 0;
        ++tree->next_generation;  // probes consult the maps again (386)
        if (tree->active_uncommitted_ops > 0) {
          --tree->active_uncommitted_ops;
        }
      }
      break;
    }
    default:
      break;
  }
  return Status::kSuccess;
}

void PageManager::FinishTransactionAbort(txn_id_t txn_id) {
  std::scoped_lock meta_lk(blocks_meta_mu_);
  pending_destroyed_pages_.erase(txn_id);
}

Status PageManager::ApplyTransactionAbort(
    txn_id_t txn_id, const std::vector<LogRecord>& records) {
  BeginTransactionAbort(txn_id);
  Status first_err = Status::kSuccess;
  for (const auto& r : std::ranges::reverse_view(records)) {
    const Status s = ApplyTransactionAbortRecord(txn_id, r);
    if (s != Status::kSuccess && first_err == Status::kSuccess) {
      first_err = s;
    }
  }
  FinishTransactionAbort(txn_id);
  return first_err;
}

// --- Fuzzy Checkpoint Helpers ---
namespace {

bool IsCleanReusableLsmTreeLocked(const LsmTreeState& tree) noexcept {
  return !tree.dirty_since_checkpoint && !tree.committed_destroyed &&
         tree.committed_mem.empty() && tree.immutable_mem.empty() &&
         tree.runs.size() == 1 && !tree.runs[0].has_tombstones &&
         !tree.runs[0].blocks.empty() && tree.runs[0].file != nullptr &&
         tree.runs[0].file->generation > 0;
}

bool IsCommittedEmptyDestroyedLocked(const LsmTreeState& t) noexcept {
  return t.committed_destroyed && t.committed_mem.empty() &&
         t.immutable_mem.empty() && t.runs.empty();
}

template <typename Fn>
void ForEachEvictedBatch(std::mutex& mu, const EvictedPageTable& tbl, Fn&& fn) {
  page_id_t cursor = 0;
  std::vector<std::pair<page_id_t, EvictedPageDesc>> chunk;
  for (bool first = true;; first = false) {
    std::scoped_lock lk(mu);
    tbl.NextBatchAfter(cursor, 1024, &chunk);
    fn(first, chunk);
    if (!chunk.empty()) {
      cursor = chunk.back().first;
    }
    if (chunk.size() < 1024) {
      break;
    }
  }
}

template <typename HandleT, typename FdT, typename MapT>
std::shared_ptr<const HandleT> InstallCompanionFile(
    const std::string& path, uint64_t gen, int& src_fd, std::mutex& mu,
    std::shared_ptr<const HandleT>& active, MapT& retained, FdT& fd_field,
    uint64_t& gen_field, uint64_t& off_field) {
  std::error_code ec;
  const auto sz = fs::file_size(path, ec);
  auto handle = std::make_shared<HandleT>(std::exchange(src_fd, -1), gen);
  std::scoped_lock lk(mu);
  auto stale = std::move(active);
  active = handle;
  retained[gen] = std::move(handle);
  fd_field = active->fd;
  gen_field = gen;
  off_field = ec ? 0 : sz;
  return stale;
}

template <typename MapT>
page_id_t EnsureTableTailEntry(MapT& tails, page_id_t first_page,
                               page_id_t hint) {
  const page_id_t init = hint != 0 ? hint : first_page;
  auto [it, inserted] = tails.try_emplace(first_page, init);
  if (!inserted && it->second == 0) {
    it->second = init;
  }
  return it->second;
}

Status StatFileSizeOrCorrupt(const std::string& path, uint64_t* size_out) {
  std::error_code ec;
  const auto sz = fs::file_size(path, ec);
  if (ec) {
    return StatusError(
        StatusCode::kCorrupt,
        "missing checkpoint companion file " + path + ": " + ec.message());
  }
  *size_out = sz;
  return Status::kSuccess;
}

Status ValidateOutOfLineRowRefs(std::string_view redo,
                                const OutOfLineStore& ool) {
  slot_t sentinel = 0;
  if (redo.size() < sizeof(slot_t)) {
    return Status::kSuccess;
  }
  // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
  DeserializeSlot(redo.data(), &sentinel);
  if (sentinel != kRowExtHeaderSentinel) {
    return Status::kSuccess;
  }
  auto bad = [](const char* msg) {
    return StatusError(StatusCode::kCorrupt, msg);
  };
  size_t off = sizeof(slot_t);
  if (redo.size() < off + 1 + (2 * sizeof(slot_t))) {
    return bad("truncated out-of-line row in WAL replay");
  }
  if (static_cast<uint8_t>(redo[off++]) != kRowOutOfLineFormatVersion) {
    return bad("unsupported out-of-line row version in WAL");
  }
  slot_t enc_cnt = 0, ref_cnt = 0;
  off += DeserializeSlot(redo.data() + off, &enc_cnt);
  if ((enc_cnt & kRowNullBitmapFlag) != 0) {
    const size_t bmp =
        (static_cast<size_t>(enc_cnt & kRowColumnCountMask) + 7) / 8;
    if (redo.size() - off < bmp) {
      return bad("truncated nullmap in out-of-line WAL row");
    }
    off += bmp;
  }
  if (redo.size() - off < sizeof(slot_t)) {
    return bad("truncated ref_count in out-of-line WAL row");
  }
  off += DeserializeSlot(redo.data() + off, &ref_cnt);
  if (ref_cnt == 0 || redo.size() - off < static_cast<size_t>(ref_cnt) *
                                              OutOfLineRef::kWireBytes) {
    return bad("truncated ref table in out-of-line WAL row");
  }
  for (slot_t i = 0; i < ref_cnt; ++i) {
    off += sizeof(slot_t);
    OutOfLineValueId id;
    std::memcpy(id.bytes.data(), redo.data() + off,
                OutOfLineValueId::kByteSize);
    off += OutOfLineValueId::kByteSize;
    uint64_t logical_len = 0;
    off += DeserializeU64(redo.data() + off, &logical_len);
    if (!ool.HasCommittedValue(id, logical_len)) {
      return StatusError(
          StatusCode::kCorrupt,
          "replayed row references missing out-of-line value: " + id.ToHex());
    }
  }
  return Status::kSuccess;
}

}  // namespace

struct PageManager::CheckpointContext {
  struct TreeCkptState {
    page_id_t tree_id{0};
    LsmTreeState* tree{nullptr};
    uint8_t storage_mode{kLsmTreeStorageInline};
    std::vector<LsmSortedRun> snap_runs{};
    uint64_t epoch_snap{0};
    bool frozen_immutable{false};
    bool reused_existing_run{false};
    uint64_t reused_file_gen{0};
    LsmSortedRun compacted_run{};
    std::vector<LsmRunEntry> inline_entries{};
  };
  struct DiskFixup {
    page_id_t pid{0};
    uint64_t new_offset{0};
    uint32_t new_length{0};
    bool has_src_desc{false};
    EvictedPageDesc src_desc{};
    bool has_src_seq{false};
    uint64_t src_seq{0};
  };
  static constexpr size_t kEncodedFixupBytes = 45;

  lsn_t replay_start_lsn{0};
  txn_id_t persisted_max_txn{0};
  page_id_t max_pid_snap{10};
  std::vector<std::pair<page_id_t, page_id_t>> free_ranges_snap{};
  size_t total_inline_bytes{0};
  bool any_evicted{false};
  lsn_t max_dirty_lsn{0};
  lsn_t streamed_dirty_lsn{0};
  lsn_t unflushed_compacted_lsn{0};
  uint64_t live_clean_disk_bytes{0};
  size_t dirty_count{0};
  bool streamed_dirty_write{false};

  bool has_open_blocks_file{false};
  uint64_t current_gen{0};
  uint64_t current_blocks_size{0};
  bool use_disk_blocks{false};
  bool compacted_blocks{false};
  uint64_t target_blocks_gen{0};

  bool use_lsm_disk{false};
  uint64_t current_lsm_gen{0};
  uint64_t target_lsm_gen{0};
  int compacted_lsm_fd{-1};
  std::mutex compacted_lsm_mu{};
  uint64_t compacted_lsm_offset{0};
  std::vector<std::pair<page_id_t, LsmTreeState*>> raw_trees{};
  std::vector<TreeCkptState> tree_ckpts{};
  size_t lsm_trees_rewritten{0};
  size_t lsm_trees_skipped{0};

  int compacted_fd{-1};
  std::string compacted_io_buf{};
  uint64_t compacted_write_off{0};
  std::string tmp_path{};
  int tmp_fd{-1};
  bool checkpoint_committed{false};

  std::vector<DiskFixup> disk_fixups{};
  std::unique_ptr<SpillStore> fixup_spill{};
  SpillSegmentId fixup_spill_seg{kInvalidSpillSegmentId};
  uint64_t spilled_fixup_count{0};
  size_t peak_fixup_entries{0};
  std::string fixup_io_buf{};

  static void EncodeFixupBatch(std::span<const DiskFixup> fixups,
                               std::string* out) {
    out->clear();
    out->reserve(fixups.size() * kEncodedFixupBytes);
    for (const DiskFixup& f : fixups) {
      const auto flags = static_cast<uint8_t>((f.has_src_desc ? 1U : 0U) |
                                              (f.has_src_seq ? 2U : 0U));
      AppendLes(out, f.pid, f.new_offset, f.new_length, flags,
                f.src_desc.disk_offset, f.src_desc.disk_length,
                f.src_desc.file_gen, f.src_seq);
    }
  }
  static void DecodeFixupBatch(std::string_view raw,
                               std::vector<DiskFixup>* out) {
    out->clear();
    const size_t count = raw.size() / kEncodedFixupBytes;
    out->reserve(count);
    for (size_t i = 0; i < count; ++i) {
      size_t off = i * kEncodedFixupBytes;
      uint8_t flags = 0;
      DiskFixup f;
      (void)ConsumeLes(raw.data(), raw.size(), &off, &f.pid, &f.new_offset,
                       &f.new_length, &flags, &f.src_desc.disk_offset,
                       &f.src_desc.disk_length, &f.src_desc.file_gen,
                       &f.src_seq);
      f.has_src_desc = (flags & 1U) != 0U;
      f.has_src_seq = (flags & 2U) != 0U;
      out->push_back(f);
    }
  }
};

void PageManager::ApplyDiskBlockFixupLocked(
    page_id_t pid, uint64_t new_off, uint32_t new_len, uint32_t new_gen,
    bool has_src_desc, const EvictedPageDesc& src_desc, bool has_src_seq,
    uint64_t src_seq, bool clear_dirty_on_seq,
    std::unordered_set<uint64_t>* pinned_gens) {
  BlockShard& shard = BlockShardFor(pid);
  std::scoped_lock lk(shard.mu);
  std::scoped_lock meta_lk(blocks_meta_mu_);
  const EvictedPageDesc nd{
      .disk_offset = new_off, .disk_length = new_len, .file_gen = new_gen};
  if (const EvictedPageDesc* cur = evicted_pages_.Find(pid); cur != nullptr) {
    if (has_src_desc && DescEq(*cur, src_desc)) {
      evicted_pages_.Set(pid, nd);
    }
    return;
  }
  const auto p = FindResident(shard, pid);
  if (p == nullptr) {
    return;
  }
  RowPage& rp = p->body.row_page;
  if (rp.evicted_ || !rp.committed_allocated_) {
    return;
  }
  const bool seq_ok = has_src_seq && rp.committed_seq_ == src_seq;
  const bool desc_ok =
      has_src_desc && !rp.disk_dirty_ && DescEq(DescOf(rp), src_desc);
  if (seq_ok || desc_ok) {
    SetDiskLoc(rp, nd, (seq_ok || clear_dirty_on_seq) ? false : rp.disk_dirty_);
  } else if (pinned_gens != nullptr && HasCleanDisk(rp) &&
             rp.disk_file_gen_ != new_gen) {
    pinned_gens->insert(rp.disk_file_gen_);
  }
}

Status PageManager::ReadEvictedBlockRaw(const EvictedPageDesc& desc,
                                        std::string* dst) {
  std::shared_ptr<const ManagedBlockFile> bf =
      GetBlockFileHandle(desc.file_gen);
  if (bf == nullptr) {
    return Status::kIOError;
  }
  const size_t prev_sz = dst->size();
  dst->resize(prev_sz + desc.disk_length);
  const Status st = PreadAllFd(bf->fd, dst->data() + prev_sz, desc.disk_length,
                               desc.disk_offset);
  if (st != Status::kSuccess) {
    dst->resize(prev_sz);
  }
  return st;
}

void PageManager::ScanCheckpointState(CheckpointContext* ctx) {
  ForEachEvictedBatch(
      blocks_meta_mu_, evicted_pages_, [&](bool first, const auto& chunk) {
        if (first) {
          ctx->max_pid_snap =
              std::max(max_page_id_, committed_max_page_id_.load(kAcq));
          const auto& r = free_ids_.Ranges();
          ctx->free_ranges_snap.assign(r.begin(), r.end());
        }
        for (const auto& [pid, desc] : chunk) {
          (void)pid;
          if (desc.HasCommittedDiskBlock()) {
            ctx->any_evicted = true;
            ctx->live_clean_disk_bytes += desc.disk_length;
          }
        }
      });
  for (BlockShard& shard : block_shards_) {
    std::scoped_lock lk(shard.mu);
    for (const auto& [bpid, page_sp] : shard.blocks) {
      (void)bpid;
      if (page_sp == nullptr) {
        continue;
      }
      const RowPage& rp = page_sp->body.row_page;
      if (!rp.committed_allocated_ || IsRowStub(rp)) {
        continue;
      }
      if (rp.evicted_) {
        ctx->any_evicted = true;
        ctx->live_clean_disk_bytes += rp.disk_length_;
        continue;
      }
      const PackedSlots& cp = rp.CommittedPacked();
      ctx->total_inline_bytes += (cp.size() * 12) + cp.blob.size();
      if (!HasCleanDisk(rp)) {
        ++ctx->dirty_count;
        ctx->max_dirty_lsn =
            std::max({ctx->max_dirty_lsn, rp.committed_link_lsn_,
                      rp.committed_max_lsn_});
      } else {
        ctx->live_clean_disk_bytes += rp.disk_length_;
      }
    }
  }
}

void PageManager::CleanupUncommittedCheckpoint(
    CheckpointContext* ctx) noexcept {
  CloseFd(ctx->tmp_fd);
  if (!ctx->tmp_path.empty()) {
    RemoveQuiet(ctx->tmp_path);
  }
  if (ctx->compacted_fd >= 0) {
    CloseFd(ctx->compacted_fd);
    RemoveQuiet(BlocksFilePath(ctx->target_blocks_gen));
  }
  if (ctx->compacted_lsm_fd >= 0) {
    CloseFd(ctx->compacted_lsm_fd);
    RemoveQuiet(LsmFilePath(ctx->target_lsm_gen));
  }
  for (auto& tc : ctx->tree_ckpts) {
    if (tc.tree == nullptr || tc.reused_existing_run ||
        (tc.storage_mode != kLsmTreeStorageDisk && !tc.frozen_immutable &&
         tc.compacted_run.run_id == 0)) {
      continue;
    }
    std::unique_lock tlk(tc.tree->mutex);
    if (std::exchange(tc.frozen_immutable, false)) {
      RestoreOrClearImmutableLocked(*tc.tree, tc.epoch_snap);
    }
    tc.tree->compacting = false;
    AccountTreeMemoryLocked(*tc.tree);
  }
}

Status PageManager::PrepareCheckpointLsmTrees(CheckpointContext* ctx) {
  {
    std::scoped_lock lk(trees_mu_);
    ctx->raw_trees.reserve(lsm_trees_.size());
    for (const auto& [tid, ptr] : lsm_trees_) {
      if (ptr != nullptr) {
        ctx->raw_trees.emplace_back(tid, ptr.get());
      }
    }
  }
  bool any_lsm_runs = false;
  bool any_dirty_lsm_tree = false;
  size_t total_lsm_inline_bytes = 0;
  std::unordered_map<uint64_t, uint64_t> clean_live_bytes_by_gen;
  for (auto [tid, t] : ctx->raw_trees) {
    (void)tid;
    std::shared_lock tlk(t->mutex);
    if (IsCommittedEmptyDestroyedLocked(*t)) {
      continue;
    }
    any_lsm_runs = any_lsm_runs || !t->runs.empty();
    total_lsm_inline_bytes += t->EstimateCommittedMemBytesLocked();
    for (const auto& [k, c] : t->immutable_mem) {
      total_lsm_inline_bytes += k.size() + c.value.size() + 64;
    }
    if (IsCleanReusableLsmTreeLocked(*t)) {
      clean_live_bytes_by_gen[t->runs[0].file->generation] +=
          t->runs[0].DiskBytes();
    } else {
      any_dirty_lsm_tree = true;
    }
  }

  bool has_active_lsm_file = false;
  {
    std::scoped_lock llk(lsm_file_mu_);
    ctx->current_lsm_gen = lsm_generation_;
    has_active_lsm_file = active_lsm_file_ != nullptr;
  }
  ctx->use_lsm_disk =
      any_lsm_runs || total_lsm_inline_bytes > kInlineCheckpointThresholdBytes;
  std::unordered_set<uint64_t> force_rewrite_gens;
  if (ctx->use_lsm_disk) {
    std::vector<uint64_t> healthy_gens;
    healthy_gens.reserve(clean_live_bytes_by_gen.size());
    for (const auto& [gen, live_bytes] : clean_live_bytes_by_gen) {
      std::error_code fsz_ec;
      const auto fsize = fs::file_size(LsmFilePath(gen), fsz_ec);
      if (fsz_ec || fsize == 0 || (live_bytes * 4 < fsize)) {
        force_rewrite_gens.insert(gen);
      } else {
        healthy_gens.push_back(gen);
      }
    }
    if (healthy_gens.size() > kMaxRetainedLsmGenerations) {
      std::ranges::sort(healthy_gens);
      const size_t excess = healthy_gens.size() - kMaxRetainedLsmGenerations;
      force_rewrite_gens.insert(
          healthy_gens.begin(),
          healthy_gens.begin() + static_cast<ptrdiff_t>(excess));
    }
  }
  const bool need_initial_lsm =
      ctx->use_lsm_disk && (any_dirty_lsm_tree || !force_rewrite_gens.empty() ||
                            ctx->current_lsm_gen == 0 || !has_active_lsm_file);
  ctx->target_lsm_gen = ctx->use_lsm_disk
                            ? (need_initial_lsm ? (ctx->current_lsm_gen + 1)
                                                : ctx->current_lsm_gen)
                            : 0;
  ctx->tree_ckpts.reserve(ctx->raw_trees.size());

  auto ensure_lsm_open = [&]() -> Status {
    if (ctx->compacted_lsm_fd >= 0) {
      return Status::kSuccess;
    }
    ctx->target_lsm_gen = ctx->current_lsm_gen + 1;
    return OpenTruncatedRwFd(LsmFilePath(ctx->target_lsm_gen),
                             "compacted LSM file", &ctx->compacted_lsm_fd);
  };
  if (need_initial_lsm) {
    RETURN_IF_FAIL(ensure_lsm_open());
  }

  for (auto [tid, t] : ctx->raw_trees) {
    CheckpointContext::TreeCkptState tc;
    tc.tree_id = tid;
    tc.tree = t;
    bool skip_clean_tree = false;
    {
      std::unique_lock tlk(t->mutex);
      if (IsCommittedEmptyDestroyedLocked(*t)) {
        continue;
      }
      if (!ctx->use_lsm_disk) {
        tc.storage_mode = kLsmTreeStorageInline;
        auto push_inline = [&](const auto& src) {
          for (const auto& [k, c] : src) {
            if (!c.deleted) {
              tc.inline_entries.push_back(
                  LsmRunEntry{.key = k,
                              .value = c.value,
                              .committed_lsn = c.committed_lsn});
            }
          }
        };
        push_inline(t->immutable_mem);
        push_inline(t->committed_mem);
        if (!tc.inline_entries.empty()) {
          ctx->tree_ckpts.push_back(std::move(tc));
        }
        continue;
      }
      tc.storage_mode = kLsmTreeStorageDisk;
      while (t->compacting) {
        tlk.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        tlk.lock();
      }
      if (IsCleanReusableLsmTreeLocked(*t) &&
          !force_rewrite_gens.contains(t->runs[0].file->generation)) {
        tc.reused_existing_run = true;
        tc.reused_file_gen = t->runs[0].file->generation;
        tc.compacted_run = t->runs[0];
        skip_clean_tree = true;
      } else {
        tc.epoch_snap = t->destroy_epoch;
        tc.snap_runs = t->runs;
        if (!t->flushing_immutable && !t->committed_mem.empty()) {
          t->flushing_immutable = true;
          t->MoveCommittedToImmutableLocked();
          tc.frozen_immutable = true;
          AccountTreeMemoryLocked(*t);
        }
        t->compacting = true;
      }
    }
    if (skip_clean_tree) {
      ++ctx->lsm_trees_skipped;
      ctx->tree_ckpts.push_back(std::move(tc));
      continue;
    }
    if (const Status open_st = ensure_lsm_open(); open_st != Status::kSuccess) {
      ctx->tree_ckpts.push_back(std::move(tc));
      return open_st;
    }
    const std::vector<LsmRunSpec> specs = BuildRunSpecs(tc.snap_runs);
    std::vector<LsmRunBlockMeta> out_blocks;
    uint64_t out_entries = 0;
    bool out_tombs = false;
    Status merge_st = Status::kSuccess;
    {
      std::shared_lock read_lk(t->mutex);
      auto iit = t->immutable_mem.begin();
      auto cmit = t->committed_mem.begin();
      auto mem_producer = [&](LsmRunEntry* out) -> bool {
        const bool have_i = (iit != t->immutable_mem.end());
        const bool have_c =
            (!tc.frozen_immutable && cmit != t->committed_mem.end());
        if (!have_i && !have_c) {
          return false;
        }
        const bool use_c =
            have_c && (!have_i || iit->first.compare(cmit->first) >= 0);
        if (have_i && have_c && iit->first == cmit->first) {
          ++iit;
        }
        const auto& src = use_c ? *(cmit++) : *(iit++);
        *out = LsmRunEntry{.key = src.first,
                           .value = src.second.value,
                           .deleted = src.second.deleted,
                           .committed_lsn = src.second.committed_lsn};
        return true;
      };
      merge_st = MergeLsmSourcesToFd(
          lsm_fd_, lsm_file_mu_, ctx->compacted_lsm_fd, ctx->compacted_lsm_mu,
          &ctx->compacted_lsm_offset, lsm_cache_, specs, mem_producer,
          /*drop_tombstones=*/true, &out_blocks, &out_entries, &out_tombs);
    }
    if (merge_st != Status::kSuccess) {
      ctx->tree_ckpts.push_back(std::move(tc));
      return merge_st;
    }
    tc.compacted_run =
        LsmSortedRun{.generation = ctx->target_lsm_gen,
                     .run_id = next_lsm_run_id_.fetch_add(1, kRel),
                     .entry_count = out_entries,
                     .has_tombstones = out_tombs,
                     .blocks = std::move(out_blocks)};
    ++ctx->lsm_trees_rewritten;
    ctx->tree_ckpts.push_back(std::move(tc));
  }
  return ctx->compacted_lsm_fd >= 0
             ? DataSyncChecked(ctx->compacted_lsm_fd, "compacted lsm")
             : Status::kSuccess;
}

Status PageManager::FlushCompactedBlocksBuf(CheckpointContext* ctx) {
  if (ctx->compacted_io_buf.empty()) {
    return Status::kSuccess;
  }
  const lsn_t wait_lsn =
      std::max({ctx->max_dirty_lsn, ctx->streamed_dirty_lsn,
                ctx->unflushed_compacted_lsn, ReflectedCommitDurableTarget()});
  if (wait_lsn > 0) {
    RETURN_IF_FAIL(WaitForDurableLSN(wait_lsn));
    ctx->unflushed_compacted_lsn = 0;
  }
  RETURN_IF_FAIL(PwriteAllFd(ctx->compacted_fd, ctx->compacted_io_buf.data(),
                             ctx->compacted_io_buf.size(),
                             ctx->compacted_write_off));
  ctx->compacted_write_off += ctx->compacted_io_buf.size();
  ctx->compacted_io_buf.clear();
  return Status::kSuccess;
}

Status PageManager::AppendInlineCheckpointPage(
    CheckpointWriter* writer, page_id_t pid, page_id_t prev_pid,
    page_id_t next_pid, lsn_t link_lsn, lsn_t* max_lsn_io) {
  std::string inline_page;
  while (true) {
    std::shared_ptr<Page> page;
    std::optional<EvictedPageDesc> ev_desc;
    {
      BlockShard& shard = BlockShardFor(pid);
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, pid)) {
        page = std::move(p);
      } else {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        if (const EvictedPageDesc* found = evicted_pages_.Find(pid)) {
          ev_desc = *found;
        }
      }
    }
    if (page == nullptr && ev_desc.has_value()) {
      auto p_or = EnsureEvictedPageResident(pid, *ev_desc);
      if (p_or.HasValue()) {
        page = p_or.MoveValue();
      } else if (p_or.GetStatus() != Status::kNotExists) {
        return p_or.GetStatus();
      }
    }
    if (page == nullptr) {
      break;
    }
    std::shared_lock<std::shared_mutex> page_lk(*page->Latch());
    const RowPage& rp = page->body.row_page;
    if (rp.evicted_) {
      continue;
    }
    if (rp.committed_allocated_) {
      const PackedSlots& cp = rp.CommittedPacked();
      const auto nslots = static_cast<uint32_t>(cp.size());
      AppendLes(&inline_page, nslots, rp.committed_prev_page_id_,
                rp.committed_next_page_id_, rp.committed_link_lsn_);
      *max_lsn_io = std::max(
          {*max_lsn_io, rp.committed_link_lsn_, rp.committed_max_lsn_});
      for (uint32_t s = 0; s < nslots; ++s) {
        const lsn_t slsn =
            s < rp.committed_lsns_.size() ? rp.committed_lsns_[s] : 0;
        *max_lsn_io = std::max(*max_lsn_io, slsn);
        const std::string_view row = cp.View(s);
        AppendLes(&inline_page, slsn, static_cast<uint32_t>(row.size()));
        inline_page.append(row);
      }
    }
    break;
  }
  if (inline_page.empty()) {
    AppendLes(&inline_page, uint32_t{0}, prev_pid, next_pid, link_lsn);
  }
  writer->Append(inline_page.data(), inline_page.size());
  return writer->GetStatus();
}

Status PageManager::StreamCheckpointPages(CheckpointContext* ctx,
                                          CheckpointWriter* writer) {
  struct BatchItem {
    page_id_t pid{0};
    bool is_evicted{false};
    EvictedPageDesc ev_desc{};
    std::shared_ptr<Page> page{};
  };
  struct PendingBlockWrite {
    page_id_t pid{0};
    uint32_t disk_length{0};
    uint64_t disk_offset{0};
    bool is_stub{false};
    uint32_t columnar_rows{0};
    page_id_t prev_pid{0};
    page_id_t next_pid{0};
    lsn_t link_lsn{0};
    bool has_src_desc{false};
    EvictedPageDesc src_desc{};
    bool has_src_seq{false};
    uint64_t src_seq{0};
  };
  struct DirtyMeta {
    size_t out_idx{0};
    page_id_t pid{0};
    uint64_t seq{0};
    size_t rel_off{0};
    uint32_t length{0};
    bool is_evicted_copy{false};
    EvictedPageDesc src_desc{};
  };

  {
    std::scoped_lock meta_lk(blocks_meta_mu_);
    checkpoint_tracking_faultins_ = true;
    checkpoint_faulted_pids_.clear();
  }
  ScopeExit stop_faultin_tracking([&] {
    std::scoped_lock meta_lk(blocks_meta_mu_);
    checkpoint_tracking_faultins_ = false;
    checkpoint_faulted_pids_.clear();
  });

  std::vector<page_id_t> resident_pids;
  for (size_t s = 0; s < kNumBlockShards; ++s) {
    std::scoped_lock lk(block_shards_[s].mu);
    for (const auto& [bpid, page_sp] : block_shards_[s].blocks) {
      if (page_sp != nullptr) {
        resident_pids.push_back(bpid);
      }
    }
  }
  std::ranges::sort(resident_pids);

  page_id_t page_cursor = 0;
  size_t resident_idx = 0;
  std::set<page_id_t> extra_resident_pids;
  std::vector<page_id_t> candidate_pids;
  std::vector<BatchItem> batch;
  std::vector<std::pair<page_id_t, EvictedPageDesc>> ev_batch;
  candidate_pids.reserve(kCheckpointPageBatchSize);
  batch.reserve(kCheckpointPageBatchSize);

  while (true) {
    batch.clear();
    candidate_pids.clear();
    {
      std::scoped_lock meta_lk(blocks_meta_mu_);
      for (const page_id_t fpid : checkpoint_faulted_pids_) {
        if (fpid > page_cursor) {
          extra_resident_pids.insert(fpid);
        }
      }
      checkpoint_faulted_pids_.clear();
      evicted_pages_.NextBatchAfter(page_cursor, kCheckpointPageBatchSize,
                                    &ev_batch);
    }
    while (resident_idx < resident_pids.size() &&
           resident_pids[resident_idx] <= page_cursor) {
      ++resident_idx;
    }
    while (!extra_resident_pids.empty() &&
           *extra_resident_pids.begin() <= page_cursor) {
      extra_resident_pids.erase(extra_resident_pids.begin());
    }
    for (size_t ei = 0; candidate_pids.size() < kCheckpointPageBatchSize;) {
      if (ei == ev_batch.size() &&
          ev_batch.size() == kCheckpointPageBatchSize) {
        break;
      }
      const bool have_ev = ei < ev_batch.size();
      const bool have_res = resident_idx < resident_pids.size();
      const bool have_extra = !extra_resident_pids.empty();
      if (!have_ev && !have_res && !have_extra) {
        break;
      }
      const page_id_t next_pid =
          std::min({have_ev ? ev_batch[ei].first : kMaxPid,
                    have_res ? resident_pids[resident_idx] : kMaxPid,
                    have_extra ? *extra_resident_pids.begin() : kMaxPid});
      ei += static_cast<size_t>(have_ev && ev_batch[ei].first == next_pid);
      resident_idx += static_cast<size_t>(
          have_res && resident_pids[resident_idx] == next_pid);
      if (have_extra && *extra_resident_pids.begin() == next_pid) {
        extra_resident_pids.erase(extra_resident_pids.begin());
      }
      candidate_pids.push_back(next_pid);
      page_cursor = next_pid;
    }
    if (candidate_pids.empty()) {
      break;
    }
    for (const page_id_t cpid : candidate_pids) {
      BlockShard& shard = BlockShardFor(cpid);
      std::scoped_lock lk(shard.mu);
      if (auto p = FindResident(shard, cpid)) {
        if (p->body.row_page.committed_allocated_) {
          batch.push_back({.pid = cpid, .page = std::move(p)});
        }
        continue;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (const EvictedPageDesc* ev = evicted_pages_.Find(cpid);
          ev != nullptr && ev->HasCommittedDiskBlock()) {
        batch.push_back({.pid = cpid, .is_evicted = true, .ev_desc = *ev});
      }
    }
    if (batch.empty()) {
      continue;
    }

    std::vector<PendingBlockWrite> out_records;
    out_records.reserve(batch.size());
    std::string dirty_io_buf;
    std::vector<DirtyMeta> dirty_metas;
    dirty_metas.reserve(batch.size());
    lsn_t batch_dirty_lsn = 0;

    auto copy_evicted_block = [&](page_id_t pid, const EvictedPageDesc& desc,
                                  bool to_compacted, bool flush_if_full,
                                  bool has_seq, uint64_t seq) -> Status {
      std::string& dst = to_compacted ? ctx->compacted_io_buf : dirty_io_buf;
      const size_t rel = dst.size();
      RETURN_IF_FAIL(ReadEvictedBlockRaw(desc, &dst));
      if (to_compacted) {
        out_records.push_back(
            PendingBlockWrite{.pid = pid,
                              .disk_length = desc.disk_length,
                              .disk_offset = ctx->compacted_write_off + rel,
                              .has_src_desc = true,
                              .src_desc = desc,
                              .has_src_seq = has_seq,
                              .src_seq = seq});
        return (flush_if_full && dst.size() >= kEvictionBatchTargetBytes)
                   ? FlushCompactedBlocksBuf(ctx)
                   : Status::kSuccess;
      }
      dirty_metas.push_back(DirtyMeta{.out_idx = out_records.size(),
                                      .pid = pid,
                                      .rel_off = rel,
                                      .length = desc.disk_length,
                                      .is_evicted_copy = true,
                                      .src_desc = desc});
      out_records.push_back(
          PendingBlockWrite{.pid = pid, .disk_length = desc.disk_length});
      return Status::kSuccess;
    };

    for (BatchItem& item : batch) {
      if (item.is_evicted) {
        if (ctx->compacted_blocks) {
          RETURN_IF_FAIL(
              copy_evicted_block(item.pid, item.ev_desc, true, true, false, 0));
        } else if (!ctx->use_disk_blocks) {
          ASSIGN_OR_RETURN(std::shared_ptr<Page>, page,
                           EnsureEvictedPageResident(item.pid, item.ev_desc));
          item.is_evicted = false;
          item.page = std::move(page);
        } else if (item.ev_desc.file_gen != ctx->target_blocks_gen) {
          RETURN_IF_FAIL(copy_evicted_block(item.pid, item.ev_desc, false,
                                            false, false, 0));
        } else {
          out_records.push_back(
              PendingBlockWrite{.pid = item.pid,
                                .disk_length = item.ev_desc.disk_length,
                                .disk_offset = item.ev_desc.disk_offset});
        }
      }
      if (!item.is_evicted && item.page != nullptr) {
        BlockShard& item_shard = BlockShardFor(item.pid);
        bool try_disk_copy = false;
        EvictedPageDesc resident_desc{};
        uint64_t read_seq = 0;
        if (ctx->compacted_blocks) {
          std::scoped_lock lk(item_shard.mu);
          const RowPage& rp = item.page->body.row_page;
          if (rp.committed_allocated_ && !rp.evicted_ && !IsRowStub(rp) &&
              HasCleanDisk(rp)) {
            resident_desc = DescOf(rp);
            read_seq = rp.committed_seq_;
            try_disk_copy = true;
          }
        }
        if (try_disk_copy &&
            copy_evicted_block(item.pid, resident_desc, true, false, true,
                               read_seq) == Status::kSuccess) {
          continue;
        }
        std::scoped_lock lk(item_shard.mu);
        const RowPage& rp = item.page->body.row_page;
        if (!rp.committed_allocated_) {
          continue;
        }
        if (IsRowStub(rp)) {
          out_records.push_back(
              {.pid = item.pid,
               .is_stub = true,
               .columnar_rows = rp.committed_columnar_row_count_,
               .prev_pid = rp.committed_prev_page_id_,
               .next_pid = rp.committed_next_page_id_,
               .link_lsn = rp.committed_link_lsn_});
          continue;
        }
        if (rp.evicted_) {
          if (ctx->compacted_blocks ||
              (ctx->use_disk_blocks &&
               rp.disk_file_gen_ != ctx->target_blocks_gen)) {
            item.is_evicted = true;
            item.ev_desc = DescOf(rp);
          } else {
            out_records.push_back({.pid = item.pid,
                                   .disk_length = rp.disk_length_,
                                   .disk_offset = rp.disk_offset_});
            continue;
          }
        }
        if (!item.is_evicted &&
            (ctx->compacted_blocks || ctx->use_disk_blocks)) {
          if (!ctx->compacted_blocks && HasCleanDisk(rp) &&
              rp.disk_file_gen_ == ctx->target_blocks_gen) {
            out_records.push_back({.pid = item.pid,
                                   .disk_length = rp.disk_length_,
                                   .disk_offset = rp.disk_offset_});
          } else {
            std::string& dst =
                ctx->compacted_blocks ? ctx->compacted_io_buf : dirty_io_buf;
            const size_t rel = dst.size();
            uint32_t rlen = 0;
            lsn_t rlsn = 0;
            AppendCommittedBlockRecord(item.pid, rp, &dst, &rlen, nullptr,
                                       &rlsn);
            batch_dirty_lsn = std::max(batch_dirty_lsn, rlsn);
            if (ctx->compacted_blocks) {
              ctx->unflushed_compacted_lsn =
                  std::max(ctx->unflushed_compacted_lsn, rlsn);
              out_records.push_back(PendingBlockWrite{
                  .pid = item.pid,
                  .disk_length = rlen,
                  .disk_offset = ctx->compacted_write_off + rel,
                  .has_src_seq = true,
                  .src_seq = rp.committed_seq_});
            } else {
              dirty_metas.push_back(DirtyMeta{.out_idx = out_records.size(),
                                              .pid = item.pid,
                                              .seq = rp.committed_seq_,
                                              .rel_off = rel,
                                              .length = rlen});
              out_records.push_back(
                  PendingBlockWrite{.pid = item.pid, .disk_length = rlen});
            }
          }
        } else if (!item.is_evicted) {
          out_records.push_back(
              PendingBlockWrite{.pid = item.pid,
                                .prev_pid = rp.committed_prev_page_id_,
                                .next_pid = rp.committed_next_page_id_,
                                .link_lsn = rp.committed_link_lsn_});
        }
      }
      if (item.is_evicted &&
          (ctx->compacted_blocks ||
           (ctx->use_disk_blocks &&
            item.ev_desc.file_gen != ctx->target_blocks_gen)) &&
          out_records.size() <= batch.size() &&
          (out_records.empty() || out_records.back().pid != item.pid)) {
        RETURN_IF_FAIL(copy_evicted_block(
            item.pid, item.ev_desc, ctx->compacted_blocks, false, false, 0));
      }
    }

    if (!dirty_metas.empty()) {
      RETURN_IF_FAIL(WaitForDurableLSN(
          std::max(batch_dirty_lsn, ReflectedCommitDurableTarget())));
      uint64_t write_base = 0;
      uint32_t write_gen = 0;
      {
        std::scoped_lock blk_lk(blocks_file_mu_);
        RETURN_IF_FAIL(
            OpenOrCreateBlocksFileLocked(ctx->current_gen, /*truncate=*/false));
        write_base = blocks_append_offset_;
        write_gen = static_cast<uint32_t>(blocks_generation_);
        RETURN_IF_FAIL(PwriteAllFd(blocks_fd_, dirty_io_buf.data(),
                                   dirty_io_buf.size(), write_base));
        blocks_append_offset_ = write_base + dirty_io_buf.size();
      }
      for (const DirtyMeta& dm : dirty_metas) {
        const uint64_t off = write_base + dm.rel_off;
        out_records[dm.out_idx].disk_offset = off;
        ApplyDiskBlockFixupLocked(dm.pid, off, dm.length, write_gen,
                                  dm.is_evicted_copy, dm.src_desc,
                                  !dm.is_evicted_copy, dm.seq, false, nullptr);
      }
    }

    ctx->streamed_dirty_lsn =
        std::max(ctx->streamed_dirty_lsn, batch_dirty_lsn);
    ctx->streamed_dirty_write =
        ctx->streamed_dirty_write || !dirty_metas.empty();

    if (ctx->compacted_blocks &&
        ctx->compacted_io_buf.size() >= kEvictionBatchTargetBytes) {
      RETURN_IF_FAIL(FlushCompactedBlocksBuf(ctx));
    }

    if (!out_records.empty()) {
      writer->Write(static_cast<uint32_t>(out_records.size()));
      for (const PendingBlockWrite& rec : out_records) {
        if (ctx->compacted_blocks && !rec.is_stub) {
          ctx->disk_fixups.push_back(
              CheckpointContext::DiskFixup{.pid = rec.pid,
                                           .new_offset = rec.disk_offset,
                                           .new_length = rec.disk_length,
                                           .has_src_desc = rec.has_src_desc,
                                           .src_desc = rec.src_desc,
                                           .has_src_seq = rec.has_src_seq,
                                           .src_seq = rec.src_seq});
          ctx->peak_fixup_entries =
              std::max(ctx->peak_fixup_entries, ctx->disk_fixups.size());
          if (ctx->disk_fixups.size() >= kCheckpointPageBatchSize) {
            if (ctx->fixup_spill == nullptr) {
              ctx->fixup_spill = std::make_unique<SpillStore>();
              ASSIGN_OR_RETURN(SpillSegmentId, seg,
                               ctx->fixup_spill->AllocateSegment());
              ctx->fixup_spill_seg = seg;
            }
            CheckpointContext::EncodeFixupBatch(ctx->disk_fixups,
                                                &ctx->fixup_io_buf);
            RETURN_IF_FAIL(ctx->fixup_spill->Append(ctx->fixup_spill_seg,
                                                    ctx->fixup_io_buf.data(),
                                                    ctx->fixup_io_buf.size()));
            ctx->spilled_fixup_count += ctx->disk_fixups.size();
            ctx->disk_fixups.clear();
          }
        }
        writer->Write(rec.pid);
        if (rec.is_stub) {
          writer->Write(kColumnarStubSlotTag | rec.columnar_rows, rec.prev_pid,
                        rec.next_pid, rec.link_lsn);
        } else if (ctx->use_disk_blocks) {
          writer->Write(kDiskBackedSlotTag, rec.disk_offset, rec.disk_length);
        } else {
          RETURN_IF_FAIL(AppendInlineCheckpointPage(
              writer, rec.pid, rec.prev_pid, rec.next_pid, rec.link_lsn,
              &ctx->streamed_dirty_lsn));
        }
        RETURN_IF_FAIL(writer->GetStatus());
      }
    }
  }
  writer->Write(0U);
  return writer->GetStatus();
}

void PageManager::InstallCheckpointLsmAndBlocks(CheckpointContext* ctx,
                                                int dir_sync_rc,
                                                Status* fixup_status) {
  last_checkpoint_lsm_trees_rewritten_.store(ctx->lsm_trees_rewritten, kRel);
  last_checkpoint_lsm_trees_skipped_.store(ctx->lsm_trees_skipped, kRel);
  if (ctx->use_lsm_disk) {
    std::unordered_set<uint64_t> live_lsm_gens{ctx->target_lsm_gen};
    for (const auto& tc : ctx->tree_ckpts) {
      if (tc.reused_existing_run && tc.reused_file_gen > 0) {
        live_lsm_gens.insert(tc.reused_file_gen);
      }
    }
    if (ctx->compacted_lsm_fd >= 0) {
      auto stale_lsm = InstallCompanionFile(
          LsmFilePath(ctx->target_lsm_gen), ctx->target_lsm_gen,
          ctx->compacted_lsm_fd, lsm_file_mu_, active_lsm_file_,
          retained_lsm_files_, lsm_fd_, lsm_generation_, lsm_append_offset_);
      const auto new_lsm_file = [&] {
        std::scoped_lock lk(lsm_file_mu_);
        return active_lsm_file_;
      }();
      for (auto& tc : ctx->tree_ckpts) {
        if (tc.tree == nullptr || tc.storage_mode != kLsmTreeStorageDisk ||
            tc.reused_existing_run) {
          continue;
        }
        tc.compacted_run.file = new_lsm_file;
        const uint64_t new_run_id = tc.compacted_run.run_id;
        std::unique_lock tlk(tc.tree->mutex);
        bool replaced_cleanly = false;
        if (tc.tree->destroy_epoch == tc.epoch_snap &&
            !tc.tree->committed_destroyed &&
            RunWindowMatches(tc.tree->runs, 0, tc.snap_runs)) {
          tc.tree->ReplaceRunPrefixLocked(tc.snap_runs.size(),
                                          std::move(tc.compacted_run));
          InvalidateRuns(lsm_cache_, tc.snap_runs);
          replaced_cleanly = true;
        }
        if (tc.frozen_immutable) {
          tc.tree->ClearImmutableLocked();
          tc.tree->flushing_immutable = false;
        }
        if (replaced_cleanly && tc.tree->committed_mem.empty() &&
            tc.tree->immutable_mem.empty() && tc.tree->runs.size() == 1 &&
            tc.tree->runs[0].run_id == new_run_id &&
            !tc.tree->runs[0].has_tombstones &&
            !tc.tree->runs[0].blocks.empty()) {
          tc.tree->dirty_since_checkpoint = false;
        }
        tc.tree->compacting = false;
        AccountTreeMemoryLocked(*tc.tree);
      }
      stale_lsm.reset();
    }
    for (auto [tid, t] : ctx->raw_trees) {
      (void)tid;
      std::shared_lock tlk(t->mutex);
      for (const LsmSortedRun& r : t->runs) {
        if (r.file != nullptr && r.file->generation > 0) {
          live_lsm_gens.insert(r.file->generation);
        }
      }
    }
    std::vector<std::shared_ptr<const ManagedLsmFile>> dropped_lsm_files;
    {
      std::scoped_lock lsm_lk(lsm_file_mu_);
      EraseIfMap(retained_lsm_files_, [&](auto& kv) {
        if (live_lsm_gens.contains(kv.first)) {
          return false;
        }
        dropped_lsm_files.push_back(std::move(kv.second));
        return true;
      });
    }
    dropped_lsm_files.clear();
    if (dir_sync_rc == 0) {
      CleanupStaleLsmFiles(live_lsm_gens);
    }
  } else {
    std::scoped_lock lsm_lk(lsm_file_mu_);
    CloseLsmFileLocked();
    lsm_generation_ = 0;
    if (dir_sync_rc == 0) {
      CleanupStaleLsmFiles(kMaxU64);
    }
  }

  if (!ctx->use_disk_blocks || !ctx->compacted_blocks ||
      ctx->compacted_fd < 0) {
    return;
  }
  std::scoped_lock evict_lk(eviction_mu_);
  (void)InstallCompanionFile(BlocksFilePath(ctx->target_blocks_gen),
                             ctx->target_blocks_gen, ctx->compacted_fd,
                             blocks_file_mu_, active_block_file_,
                             retained_block_files_, blocks_fd_,
                             blocks_generation_, blocks_append_offset_);
  last_checkpoint_disk_fixup_peak_entries_.store(ctx->peak_fixup_entries, kRel);
  std::unordered_set<uint64_t> pinned_gens;
  const auto new_gen_u32 = static_cast<uint32_t>(ctx->target_blocks_gen);
  auto apply_fixup_span =
      [&](std::span<const CheckpointContext::DiskFixup> fixups) {
        for (const auto& f : fixups) {
          ApplyDiskBlockFixupLocked(
              f.pid, f.new_offset, f.new_length, new_gen_u32, f.has_src_desc,
              f.src_desc, f.has_src_seq, f.src_seq, true, &pinned_gens);
        }
      };
  if (ctx->spilled_fixup_count > 0 && ctx->fixup_spill != nullptr &&
      ctx->fixup_spill_seg != kInvalidSpillSegmentId) {
    std::vector<CheckpointContext::DiskFixup> spilled_batch;
    uint64_t read_offset = 0;
    for (uint64_t rem = ctx->spilled_fixup_count; rem > 0;) {
      const uint64_t n = std::min<uint64_t>(rem, kCheckpointPageBatchSize);
      const size_t bytes =
          static_cast<size_t>(n) * CheckpointContext::kEncodedFixupBytes;
      ctx->fixup_io_buf.resize(bytes);
      const Status read_st = ctx->fixup_spill->Read(
          ctx->fixup_spill_seg, read_offset, ctx->fixup_io_buf.data(), bytes);
      if (read_st != Status::kSuccess) {
        LOG(WARN) << "WriteFuzzyCheckpoint: failed to read spilled fixups: "
                  << read_st;
        *fixup_status = read_st;
        break;
      }
      read_offset += bytes;
      rem -= n;
      CheckpointContext::DecodeFixupBatch(ctx->fixup_io_buf, &spilled_batch);
      apply_fixup_span(spilled_batch);
    }
    ctx->fixup_spill->DropSegment(ctx->fixup_spill_seg);
    ctx->fixup_spill.reset();
  }
  apply_fixup_span(ctx->disk_fixups);
  ctx->disk_fixups.clear();

  if (dir_sync_rc != 0) {
    return;
  }
  ForEachEvictedBatch(blocks_meta_mu_, evicted_pages_,
                      [&](bool, const auto& chunk) {
                        for (const auto& [pid, desc] : chunk) {
                          (void)pid;
                          if (desc.HasCommittedDiskBlock() &&
                              desc.file_gen != ctx->target_blocks_gen) {
                            pinned_gens.insert(desc.file_gen);
                          }
                        }
                      });
  for (BlockShard& shard : block_shards_) {
    std::scoped_lock lk(shard.mu);
    for (const auto& [bpid, page_sp] : shard.blocks) {
      (void)bpid;
      if (page_sp != nullptr && page_sp->Type() == PageType::kRowPage) {
        const RowPage& rp = page_sp->body.row_page;
        if (!rp.evicted_ && rp.committed_allocated_ && HasCleanDisk(rp) &&
            rp.disk_file_gen_ != ctx->target_blocks_gen) {
          pinned_gens.insert(rp.disk_file_gen_);
        }
      }
    }
  }
  {
    std::scoped_lock blk_lk(blocks_file_mu_);
    EraseIfMap(retained_block_files_, [&](const auto& kv) {
      return kv.first != ctx->target_blocks_gen &&
             !pinned_gens.contains(kv.first);
    });
  }
  if (pinned_gens.empty()) {
    CleanupStaleBlocksFiles(ctx->target_blocks_gen);
  }
}

Status PageManager::WriteFuzzyCheckpoint(lsn_t replay_start_lsn) {
  std::shared_lock<std::shared_mutex> stub_install_lk(stub_install_mu_);
  const size_t prior_unpersisted_ops =
      unpersisted_committed_ops_.exchange(0, kRel);
  ScopeExit restore_unpersisted_ops([&] {
    if (prior_unpersisted_ops > 0) {
      unpersisted_committed_ops_.fetch_add(prior_unpersisted_ops, kRel);
    }
  });

  CheckpointContext ctx;
  ctx.replay_start_lsn = replay_start_lsn;
  ctx.persisted_max_txn = max_committed_txn_id_.load(kAcq);
  ScanCheckpointState(&ctx);

  std::scoped_lock io_lk(checkpoint_io_mu_);
  if (lock_fd_ < 0) {
    return Status::kIOError;
  }
  {
    std::scoped_lock blk_lk(blocks_file_mu_);
    ctx.has_open_blocks_file = blocks_fd_ >= 0;
    ctx.current_gen = blocks_generation_;
    ctx.current_blocks_size = blocks_append_offset_;
  }
  ctx.use_disk_blocks =
      ctx.any_evicted || ctx.has_open_blocks_file ||
      ctx.total_inline_bytes > kInlineCheckpointThresholdBytes;
  ctx.compacted_blocks =
      ctx.use_disk_blocks && ctx.has_open_blocks_file &&
      ctx.current_gen < kMaxU32 &&
      ctx.current_blocks_size > (uint64_t{64} << 20) &&
      (ctx.live_clean_disk_bytes * 2 < ctx.current_blocks_size);
  ctx.target_blocks_gen =
      ctx.compacted_blocks ? (ctx.current_gen + 1) : ctx.current_gen;

  ctx.max_dirty_lsn =
      std::max(ctx.max_dirty_lsn, ReflectedCommitDurableTarget());
  if (ctx.max_dirty_lsn > 0) {
    RETURN_IF_FAIL(WaitForDurableLSN(ctx.max_dirty_lsn));
  }

  LsmRotationGuard lsm_rotation(this);
  ScopeExit rollback_guard([&] {
    if (!ctx.checkpoint_committed) {
      CleanupUncommittedCheckpoint(&ctx);
    }
  });
  RETURN_IF_FAIL(PrepareCheckpointLsmTrees(&ctx));
  if (ctx.compacted_blocks) {
    RETURN_IF_FAIL(OpenTruncatedRwFd(BlocksFilePath(ctx.target_blocks_gen),
                                     "compacted blocks", &ctx.compacted_fd));
    ctx.compacted_io_buf.reserve(kEvictionBatchTargetBytes);
  }
  ctx.tmp_path = db_name_ + ".tmp";
  RETURN_IF_FAIL(
      OpenTruncatedRwFd(ctx.tmp_path, "checkpoint temp", &ctx.tmp_fd));

  CheckpointWriter writer(ctx.tmp_fd);
  writer.Append(kFuzzyCheckpointMagic.data(), kFuzzyCheckpointMagic.size());
  writer.Write(kFuzzyCheckpointVersion, ctx.replay_start_lsn,
               ctx.persisted_max_txn, ctx.use_disk_blocks ? 1U : 0U,
               ctx.use_disk_blocks ? ctx.target_blocks_gen : 0ULL,
               ctx.use_lsm_disk ? 1U : 0U, ctx.target_lsm_gen, ctx.max_pid_snap,
               static_cast<uint32_t>(ctx.free_ranges_snap.size()));
  for (const auto& [lo, hi] : ctx.free_ranges_snap) {
    writer.Write(lo, hi);
  }
  ctx.free_ranges_snap.clear();
  RETURN_IF_FAIL(writer.GetStatus());
  RETURN_IF_FAIL(StreamCheckpointPages(&ctx, &writer));

  if (ctx.compacted_blocks) {
    RETURN_IF_FAIL(FlushCompactedBlocksBuf(&ctx));
    RETURN_IF_FAIL(DataSyncChecked(ctx.compacted_fd, "compacted blocks"));
  } else if (ctx.use_disk_blocks &&
             (ctx.dirty_count > 0 || ctx.streamed_dirty_write)) {
    std::scoped_lock blk_lk(blocks_file_mu_);
    if (blocks_fd_ >= 0) {
      RETURN_IF_FAIL(DataSyncChecked(blocks_fd_, "blocks file"));
    }
  }

  writer.Write(static_cast<uint32_t>(ctx.tree_ckpts.size()));
  for (const auto& tc : ctx.tree_ckpts) {
    if (writer.GetStatus() != Status::kSuccess) {
      break;
    }
    const uint8_t wire_mode =
        (tc.storage_mode == kLsmTreeStorageDisk && tc.reused_existing_run &&
         tc.reused_file_gen != ctx.target_lsm_gen)
            ? kLsmTreeStorageDiskGen
            : tc.storage_mode;
    writer.Write(tc.tree_id, wire_mode);
    if (wire_mode == kLsmTreeStorageDisk ||
        wire_mode == kLsmTreeStorageDiskGen) {
      if (wire_mode == kLsmTreeStorageDiskGen) {
        writer.Write(tc.reused_file_gen);
      }
      writer.Write(tc.compacted_run.entry_count,
                   static_cast<uint32_t>(tc.compacted_run.blocks.size()));
      for (const LsmRunBlockMeta& bm : tc.compacted_run.blocks) {
        writer.Write(bm.offset, bm.length, bm.entry_count);
        writer.AppendString(bm.last_key);
      }
    } else {
      writer.Write(static_cast<uint32_t>(tc.inline_entries.size()));
      for (const LsmRunEntry& e : tc.inline_entries) {
        writer.Write(e.committed_lsn);
        writer.AppendString(e.key);
        writer.AppendString(e.value);
      }
    }
  }
  RETURN_IF_FAIL(writer.GetStatus());
  RETURN_IF_FAIL(
      WaitForDurableLSN(std::max({ctx.max_dirty_lsn, ctx.streamed_dirty_lsn,
                                  ReflectedCommitDurableTarget()})));
  RETURN_IF_FAIL(ool_store_.PackCommittedToSegments());
  std::string ool_dir;
  RETURN_IF_FAIL(ool_store_.SerializeDirectory(&ool_dir));
  writer.AppendString(ool_dir);
  RETURN_IF_FAIL(writer.Finalize());
  RETURN_IF_FAIL(DataSyncChecked(ctx.tmp_fd, "checkpoint"));

#ifdef TINYLAMB_OS_WINDOWS
  platform::CloseFile(ctx.tmp_fd);
  ctx.tmp_fd = -1;
  std::error_code rename_ec;
  fs::rename(ctx.tmp_path, db_name_, rename_ec);
  if (rename_ec) {
    return StatusError(StatusCode::kIOError,
                       "rename failed on checkpoint: " + rename_ec.message());
  }
  ctx.checkpoint_committed = true;
#else
  if (platform::TryLockExclusive(ctx.tmp_fd) != 0) {
    return IoErrWithErrno("lock failed on checkpoint temp", errno);
  }
  std::error_code rename_ec;
  fs::rename(ctx.tmp_path, db_name_, rename_ec);
  if (rename_ec) {
    (void)platform::UnlockFile(ctx.tmp_fd);
    return StatusError(StatusCode::kIOError,
                       "rename failed on checkpoint: " + rename_ec.message());
  }
  (void)platform::UnlockFile(lock_fd_);
  platform::CloseFile(lock_fd_);
  lock_fd_ = ctx.tmp_fd;
  ctx.tmp_fd = -1;
  ctx.checkpoint_committed = true;
#endif
  const fs::path parent_dir = fs::path(db_name_).parent_path();
  const int dir_sync_rc =
      platform::SyncDirectory(parent_dir.empty() ? fs::path(".") : parent_dir);
  const int dir_sync_errno = errno;

  Status fixup_read_status = Status::kSuccess;
  InstallCheckpointLsmAndBlocks(&ctx, dir_sync_rc, &fixup_read_status);
  if (fixup_read_status != Status::kSuccess) {
    return fixup_read_status;
  }
  if (dir_sync_rc != 0) {
    return IoErrWithErrno("directory fsync failed after checkpoint rename",
                          dir_sync_errno);
  }
  restore_unpersisted_ops.Release();
  return Status::kSuccess;
}

void PageManager::ClearTransientStateForCheckpointLoadLocked(
    bool close_files) noexcept {
  lsm_cache_.Clear();
  if (close_files) {
    CloseBlocksFileLocked();
    CloseLsmFileLocked();
  }
  ReleaseAllAccountedMemory();
  eviction_shard_cursor_ = 0;
  deferred_eviction_pids_.clear();
  evicted_page_count_.store(0, kRel);
  for (BlockShard& shard : block_shards_) {
    shard.blocks.clear();
    shard.eviction_fifo.clear();
  }
  lsm_trees_.clear();
  ReleaseAllTreeMemoryLocked();
  free_ids_.Clear();
}

Status PageManager::LoadCheckpointChunk(CheckpointReader* reader,
                                        uint32_t chunk_count,
                                        bool has_blocks_file,
                                        uint64_t blocks_file_size,
                                        uint32_t block_file_gen_u32) {
  for (uint32_t ci = 0; ci < chunk_count; ++ci) {
    page_id_t pid = 0;
    uint32_t tag = 0;
    if (!reader->Read(&pid, &tag) || pid == kMetaPageId || pid == kMaxPid ||
        BlockShardFor(pid).blocks.contains(pid) ||
        evicted_pages_.Contains(pid)) {
      return Status::kCorrupt;
    }
    max_page_id_ = std::max(max_page_id_, pid);
    committed_max_page_id_.store(max_page_id_, kRls);
    if (tag == kDiskBackedSlotTag) {
      uint64_t disk_off = 0;
      uint32_t disk_len = 0;
      if (!reader->Read(&disk_off, &disk_len) || !has_blocks_file ||
          disk_len < kMinBlockRecordBytes || disk_off > blocks_file_size ||
          disk_len > blocks_file_size - disk_off) {
        return Status::kCorrupt;
      }
      AccountEvictedDirDeltaLocked(
          evicted_pages_.Set(pid, {.disk_offset = disk_off,
                                   .disk_length = disk_len,
                                   .file_gen = block_file_gen_u32}));
      free_ids_.Erase(pid);
      evicted_page_count_.fetch_add(1, kRel);
      continue;
    }
    const bool is_stub = (tag & kColumnarStubSlotTag) != 0;
    const uint32_t count = is_stub ? (tag & 0x7FFFFFFFU) : tag;
    page_id_t prev_pid = 0, next_pid = 0;
    lsn_t link_lsn = 0;
    if (!reader->Read(&prev_pid, &next_pid, &link_lsn) ||
        count > RowPage::kMaxColumnarRows ||
        (is_stub ? count == 0
                 : count > reader->Remaining() /
                               (sizeof(uint64_t) + sizeof(uint32_t)))) {
      return Status::kCorrupt;
    }
    auto page = std::make_shared<Page>(pid, PageType::kRowPage);
    RowPage& rp = page->body.row_page;
    InitCommittedRowPageLinks(rp, prev_pid, next_pid, link_lsn, link_lsn,
                              is_stub ? count : 0U);
    BlockShard& shard = BlockShardFor(pid);
    if (is_stub) {
      page->SetPageLSN(link_lsn);
    } else {
      auto snap = std::make_shared<PackedSlots>();
      snap->ends.reserve(count);
      rp.committed_lsns_.resize(count, 0);
      lsn_t max_slot_lsn = link_lsn;
      slot_t non_empty = 0;
      std::string val;
      for (uint32_t s = 0; s < count; ++s) {
        lsn_t slsn = 0;
        if (!reader->Read(&slsn) || !reader->ReadString(&val)) {
          return Status::kCorrupt;
        }
        if (!val.empty()) {
          ++non_empty;
        }
        snap->Set(s, val);
        rp.committed_lsns_[s] = slsn;
        max_slot_lsn = std::max(max_slot_lsn, slsn);
      }
      rp.committed_max_lsn_ = max_slot_lsn;
      rp.SetSharedCleanSnapshot(std::move(snap), non_empty);
      rp.disk_dirty_ = true;
      page->SetPageLSN(max_slot_lsn);
      page->MarkReferenced();
      NotePageTouchedLocked(shard, *page);
    }
    AccountPageMemoryLocked(*page);
    shard.blocks[pid] = std::move(page);
  }
  return Status::kSuccess;
}

Status PageManager::LoadCheckpointTrees(
    CheckpointReader* reader, bool has_lsm_file, uint64_t ckpt_lsm_gen,
    std::unordered_map<uint64_t, uint64_t>* lsm_gen_sizes,
    std::unordered_set<uint64_t>* loaded_lsm_gens) {
  uint32_t num_trees = 0;
  if (!reader->Read(&num_trees) ||
      num_trees > reader->Remaining() / (sizeof(uint64_t) + sizeof(uint8_t))) {
    return Status::kCorrupt;
  }
  for (uint32_t i = 0; i < num_trees; ++i) {
    page_id_t tid = 0;
    uint8_t storage_mode = 0;
    if (!reader->Read(&tid, &storage_mode) || lsm_trees_.contains(tid)) {
      return Status::kCorrupt;
    }
    auto tree = std::make_unique<LsmTreeState>();
    if (storage_mode == kLsmTreeStorageDisk ||
        storage_mode == kLsmTreeStorageDiskGen) {
      if (!has_lsm_file) {
        return Status::kCorrupt;
      }
      uint64_t run_file_gen = ckpt_lsm_gen;
      if (storage_mode == kLsmTreeStorageDiskGen &&
          (!reader->Read(&run_file_gen) || run_file_gen == 0)) {
        return Status::kCorrupt;
      }
      std::shared_ptr<const ManagedLsmFile> run_file;
      uint64_t run_file_size = 0;
      if (const auto rit = retained_lsm_files_.find(run_file_gen);
          rit != retained_lsm_files_.end() && rit->second != nullptr) {
        run_file = rit->second;
        run_file_size = (*lsm_gen_sizes)[run_file_gen];
      } else {
        const std::string gen_path = LsmFilePath(run_file_gen);
        RETURN_IF_FAIL(StatFileSizeOrCorrupt(gen_path, &run_file_size));
        const int gen_fd = platform::OpenFile(
            gen_path, {.mode = platform::OpenMode::kReadOnly});
        if (gen_fd < 0) {
          return StatusError(StatusCode::kCorrupt,
                             "open failed on checkpoint companion file " +
                                 gen_path + ": " +
                                 ::tinylamb::platform::StrError(errno));
        }
        auto handle = std::make_shared<ManagedLsmFile>(gen_fd, run_file_gen);
        retained_lsm_files_[run_file_gen] = handle;
        (*lsm_gen_sizes)[run_file_gen] = run_file_size;
        loaded_lsm_gens->insert(run_file_gen);
        lsm_generation_ = std::max(lsm_generation_, run_file_gen);
        run_file = std::move(handle);
      }
      uint64_t entry_count = 0;
      uint32_t blk_count = 0;
      if (!reader->Read(&entry_count, &blk_count) ||
          blk_count >
              reader->Remaining() / (sizeof(uint64_t) + 3 * sizeof(uint32_t))) {
        return Status::kCorrupt;
      }
      LsmSortedRun run{.generation = tree->next_generation++,
                       .run_id = next_lsm_run_id_.fetch_add(1, kRel),
                       .entry_count = entry_count,
                       .blocks = std::vector<LsmRunBlockMeta>(blk_count),
                       .file = std::move(run_file)};
      for (LsmRunBlockMeta& bm : run.blocks) {
        if (!reader->Read(&bm.offset, &bm.length, &bm.entry_count) ||
            !reader->ReadString(&bm.last_key) || bm.offset > run_file_size ||
            bm.length > run_file_size - bm.offset) {
          return Status::kCorrupt;
        }
      }
      if (!run.blocks.empty()) {
        tree->AppendRunLocked(std::move(run));
        tree->dirty_since_checkpoint = false;
      }
    } else if (storage_mode == kLsmTreeStorageInline) {
      uint32_t nentries = 0;
      if (!reader->Read(&nentries) ||
          nentries >
              reader->Remaining() / (sizeof(uint64_t) + 2 * sizeof(uint32_t))) {
        return Status::kCorrupt;
      }
      for (uint32_t e = 0; e < nentries; ++e) {
        lsn_t elsn = 0;
        std::string key;
        std::string val;
        if (!reader->Read(&elsn) || !reader->ReadString(&key) ||
            !reader->ReadString(&val)) {
          return Status::kCorrupt;
        }
        tree->SetCommittedEntryLocked(std::move(key),
                                      LsmTreeState::CommittedEntry{
                                          .value = std::move(val),
                                          .deleted = false,
                                          .committed_lsn = elsn,
                                      });
      }
    } else {
      return Status::kCorrupt;
    }
    AccountTreeMemoryLocked(*tree);
    lsm_trees_[tid] = std::move(tree);
  }
  return Status::kSuccess;
}

Status PageManager::LoadFuzzyCheckpoint(lsn_t* replay_start_lsn_out,
                                        bool* loaded_out) try {
  SetOpt<lsn_t>(replay_start_lsn_out, 0);
  SetOpt(loaded_out, false);
  std::error_code ec;
  const auto fsize = fs::file_size(db_name_, ec);
  if (ec || fsize == 0) {
    max_reflected_commit_end_.store(0, kRls);
    ool_store_.SweepOrphanSegments();
    return Status::kSuccess;
  }
  constexpr size_t kMinSize = kFuzzyCheckpointMagic.size() +
                              (sizeof(uint32_t) * 5) + (sizeof(uint64_t) * 5);
  if (fsize < kMinSize) {
    return Status::kCorrupt;
  }
  const int fd =
      platform::OpenFile(db_name_, {.mode = platform::OpenMode::kReadOnly});
  if (fd < 0) {
    return Status::kIOError;
  }
  ScopeExit fd_guard([fd]() { platform::CloseFile(fd); });

  const uint64_t payload_size = fsize - sizeof(uint32_t);
  RETURN_IF_FAIL(CheckpointReader::VerifyFileCrc(fd, payload_size));

  CheckpointReader reader(fd, payload_size);
  std::array<char, 8> magic{};
  uint32_t version = 0;
  if (!reader.ReadBytes(magic.data(), magic.size()) ||
      magic != kFuzzyCheckpointMagic || !reader.Read(&version)) {
    return Status::kCorrupt;
  }
  if (version != kFuzzyCheckpointVersion) {
    return StatusError(StatusCode::kCorrupt,
                       "unsupported checkpoint format version " +
                           std::to_string(version) + " (expected " +
                           std::to_string(kFuzzyCheckpointVersion) + ")");
  }
  lsn_t replay_lsn = 0;
  txn_id_t persisted_max_txn = 0;
  uint32_t has_blocks_file = 0, has_lsm_file = 0, free_range_count = 0;
  uint64_t ckpt_blocks_gen = 0, ckpt_lsm_gen = 0;
  page_id_t max_pid = 10;
  if (!reader.Read(&replay_lsn, &persisted_max_txn, &has_blocks_file,
                   &ckpt_blocks_gen, &has_lsm_file, &ckpt_lsm_gen, &max_pid,
                   &free_range_count) ||
      ckpt_blocks_gen > kMaxU32 || has_blocks_file > 1U || has_lsm_file > 1U ||
      free_range_count > BoundedFreeIdSet::kMaxRanges ||
      free_range_count > reader.Remaining() / (2 * sizeof(uint64_t))) {
    return Status::kCorrupt;
  }

  uint64_t blocks_file_size = 0;
  if (has_blocks_file != 0) {
    RETURN_IF_FAIL(StatFileSizeOrCorrupt(BlocksFilePath(ckpt_blocks_gen),
                                         &blocks_file_size));
  }
  uint64_t lsm_file_size = 0;
  if (has_lsm_file != 0) {
    RETURN_IF_FAIL(
        StatFileSizeOrCorrupt(LsmFilePath(ckpt_lsm_gen), &lsm_file_size));
  }

  // Acquire in strict increasing lock order (docs/lock_order.md):
  // eviction_mu_ -> block_shards_[0..63].mu -> blocks_meta_mu_ -> trees_mu_ ->
  // blocks_file_mu_ -> lsm_file_mu_
  std::scoped_lock evict_lk(eviction_mu_);
  AllBlockShardsLock all_shards(block_shards_);
  std::scoped_lock blocks_meta_lk(blocks_meta_mu_);
  std::scoped_lock trees_lk(trees_mu_);
  std::scoped_lock blocks_file_lk(blocks_file_mu_);
  std::scoped_lock lsm_file_lk(lsm_file_mu_);
  for (const BlockShard& shard : block_shards_) {
    for (const auto& [_, page] : shard.blocks) {
      if (page != nullptr && page.use_count() > 1) {
        return StatusError(
            StatusCode::kConflicts,
            "LoadFuzzyCheckpoint requires quiescence: active PageRef detected");
      }
    }
  }
  bool load_committed = false;
  ClearTransientStateForCheckpointLoadLocked(/*close_files=*/true);
  ScopeExit load_rollback([&]() {
    if (!load_committed) {
      ClearTransientStateForCheckpointLoadLocked(/*close_files=*/true);
      max_page_id_ = 10;
      committed_max_page_id_.store(10, kRls);
      max_committed_txn_id_.store(0, kRls);
      max_reflected_commit_end_.store(0, kRls);
    }
  });
  if (has_blocks_file != 0) {
    RETURN_IF_FAIL(OpenOrCreateBlocksFileLocked(ckpt_blocks_gen,
                                                /*truncate=*/false,
                                                &blocks_file_size));
  } else {
    blocks_generation_ = 0;
  }
  if (has_lsm_file != 0) {
    RETURN_IF_FAIL(OpenOrCreateLsmFileLocked(ckpt_lsm_gen,
                                             /*truncate=*/false,
                                             &lsm_file_size));
  } else {
    lsm_generation_ = 0;
  }
  max_committed_txn_id_.store(persisted_max_txn, kRls);
  unpersisted_committed_ops_.store(0, kRel);
  if (max_pid == kMaxPid) {
    return Status::kCorrupt;
  }
  max_page_id_ = std::max<page_id_t>(10, max_pid);
  committed_max_page_id_.store(max_page_id_, kRls);

  std::vector<std::pair<page_id_t, page_id_t>> loaded_ranges(free_range_count);
  for (uint32_t i = 0; i < free_range_count; ++i) {
    if (!reader.Read(&loaded_ranges[i].first, &loaded_ranges[i].second) ||
        loaded_ranges[i].first == 0 || loaded_ranges[i].second == kMaxPid ||
        loaded_ranges[i].first > loaded_ranges[i].second ||
        (i > 0 && loaded_ranges[i].first <= loaded_ranges[i - 1].second)) {
      return Status::kCorrupt;
    }
  }
  free_ids_.LoadRanges(loaded_ranges);
  loaded_ranges.clear();

  const auto block_file_gen_u32 = static_cast<uint32_t>(ckpt_blocks_gen);
  for (uint32_t chunk_count = 0;;) {
    if (!reader.Read(&chunk_count)) {
      return Status::kCorrupt;
    }
    if (chunk_count == 0) {
      break;
    }
    if (chunk_count >
        reader.Remaining() / (sizeof(uint64_t) + sizeof(uint32_t))) {
      return Status::kCorrupt;
    }
    RETURN_IF_FAIL(LoadCheckpointChunk(&reader, chunk_count,
                                       has_blocks_file != 0, blocks_file_size,
                                       block_file_gen_u32));
  }

  for (const BlockShard& shard : block_shards_) {
    for (const auto& [resident_pid, sp] : shard.blocks) {
      (void)sp;
      free_ids_.Erase(resident_pid);
    }
  }

  std::unordered_map<uint64_t, uint64_t> lsm_gen_sizes;
  std::unordered_set<uint64_t> loaded_lsm_gens;
  if (has_lsm_file != 0) {
    lsm_gen_sizes[ckpt_lsm_gen] = lsm_file_size;
    loaded_lsm_gens.insert(ckpt_lsm_gen);
  }
  RETURN_IF_FAIL(LoadCheckpointTrees(&reader, has_lsm_file != 0, ckpt_lsm_gen,
                                     &lsm_gen_sizes, &loaded_lsm_gens));

  std::string ool_dir;
  if (!reader.ReadString(&ool_dir) || reader.Remaining() != 0) {
    return Status::kCorrupt;
  }
  RETURN_IF_FAIL(ool_store_.LoadDirectory(ool_dir));
  load_committed = true;
  CleanupStaleBlocksFiles(has_blocks_file != 0 ? ckpt_blocks_gen : kMaxU64);
  if (has_lsm_file != 0) {
    CleanupStaleLsmFiles(loaded_lsm_gens);
  } else {
    CleanupStaleLsmFiles(kMaxU64);
  }
  SetOpt(replay_start_lsn_out, replay_lsn);
  SetOpt(loaded_out, true);
  max_reflected_commit_end_.store(replay_lsn, kRls);
  return Status::kSuccess;
} catch (...) {
  return StatusFromCurrentException("PageManager::LoadFuzzyCheckpoint");
}

Status PageManager::ReplayCommittedRecord(lsn_t lsn, const LogRecord& r) {
  if (r.type == LogType::kLsmPutBatch) {
    for (const LogRecord& put : r.ExpandLsmPutBatch()) {
      RETURN_IF_FAIL(ReplayCommittedRecord(lsn, put));
    }
    return Status::kSuccess;
  }
  // Pass 2 recovery runs sequentially in LSN order before concurrent traffic.
  auto with_recovery_page = [&](page_id_t pid, bool hydrate_stub,
                                bool create_if_missing,
                                bool check_destroy_floor, auto&& fn) -> Status {
    BlockShard& shard = BlockShardFor(pid);
    while (true) {
      if (const Status s = EnsurePidResident(pid);
          s != Status::kSuccess && s != Status::kNotExists) {
        return s;
      }
      if (hydrate_stub) {
        bool skip = false;
        RETURN_IF_FAIL(EnsureRecoveryStubHydrated(pid, lsn, &skip));
        if (skip) {
          return Status::kSuccess;
        }
      }
      std::scoped_lock lk(shard.mu);
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (check_destroy_floor &&
          ShouldSkipRecoveryByDestroyFloorLocked(pid, lsn)) {
        return Status::kSuccess;
      }
      auto it = shard.blocks.find(pid);
      if ((it == shard.blocks.end() || it->second == nullptr) &&
          evicted_pages_.Contains(pid)) {
        continue;
      }
      Page* page = nullptr;
      if (create_if_missing) {
        max_page_id_ = std::max(max_page_id_, pid);
        AdvanceCommittedMaxPageId(pid);
        free_ids_.Erase(pid);
        auto& sp = shard.blocks[pid];
        if (sp == nullptr) {
          sp = std::make_shared<Page>(pid, PageType::kRowPage);
        }
        page = sp.get();
      } else {
        if (it == shard.blocks.end() || it->second == nullptr) {
          return Status::kSuccess;
        }
        page = it->second.get();
      }
      fn(*page);
      AccountPageMemoryLocked(*page);
      NotePageTouchedLocked(shard, *page);
      return Status::kSuccess;
    }
  };
  switch (r.type) {
    case LogType::kValueChunk: {
      OutOfLineValueId id;
      if (!OutOfLineValueId::FromRawBytes(r.key, &id)) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid out-of-line value id in WAL ValueChunk");
      }
      return ool_store_.StageRecoveryChunk(
          r.owner, id, static_cast<uint32_t>(r.pid), r.redo_data);
    }
    case LogType::kValueSeal: {
      OutOfLineValueId id;
      uint64_t total_len = 0;
      uint32_t chunk_size = 0;
      uint32_t chunk_count = 0;
      uint32_t whole_crc = 0;
      if (!OutOfLineValueId::FromRawBytes(r.key, &id) ||
          !r.DecodeValueSeal(&total_len, &chunk_size, &chunk_count,
                             &whole_crc)) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid WAL ValueSeal record");
      }
      return ool_store_.SealRecoveryValue(r.owner, id, total_len, chunk_size,
                                          chunk_count, whole_crc);
    }
    case LogType::kSystemAllocPage:
      RETURN_IF_FAIL(with_recovery_page(r.pid, false, true, true, [&](Page& p) {
        InitCommittedAllocPageLocked(p, lsn, false);
      }));
      break;
    case LogType::kSystemDestroyPage: {
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        max_page_id_ = std::max(max_page_id_, r.pid);
        AdvanceCommittedMaxPageId(r.pid);
        auto it = shard.blocks.find(r.pid);
        if ((it == shard.blocks.end() || it->second == nullptr) &&
            evicted_pages_.Contains(r.pid)) {
          continue;
        }
        if (it != shard.blocks.end() && it->second != nullptr) {
          if (lsn < it->second->PageLSN()) {
            break;
          }
          DropEvictedFlag(evicted_page_count_, *it->second);
          ReleasePageMemoryOnEraseLocked(*it->second);
          shard.blocks.erase(it);
        }
        free_ids_.Insert(r.pid);
        break;
      }
      break;
    }
    case LogType::kInsertRow:
    case LogType::kUpdateRow:
    case LogType::kCompensateUpdate:
    case LogType::kDeleteRow: {
      const bool is_del = (r.type == LogType::kDeleteRow);
      if (!is_del) {
        RETURN_IF_FAIL(ValidateOutOfLineRowRefs(r.redo_data, ool_store_));
      }
      RETURN_IF_FAIL(with_recovery_page(
          r.pid, /*hydrate_stub=*/true, /*create_if_missing=*/!is_del,
          /*check_destroy_floor=*/false, [&](Page& page) {
            if (!is_del) {
              page.type_ = PageType::kRowPage;
            }
            const std::string_view payload =
                is_del ? std::string_view{} : std::string_view(r.redo_data);
            RowPage& rp = page.body.row_page;
            if (rp.ApplyCommittedSlot(r.slot, payload, lsn)) {
              rp.RestoreLiveSlot(r.slot, payload);
              page.SetPageLSN(std::max(page.PageLSN(), lsn));
            }
          }));
      break;
    }
    case LogType::kSetRowPageNext:
    case LogType::kSetRowPagePrev: {
      const bool is_next = r.type == LogType::kSetRowPageNext;
      RETURN_IF_FAIL(with_recovery_page(
          r.pid, /*hydrate_stub=*/false, /*create_if_missing=*/true,
          /*check_destroy_floor=*/true, [&](Page& page) {
            page.body.row_page.committed_allocated_ = true;
            ApplyCommittedRowPageLinkLocked(page, is_next, r.redo_pid, lsn,
                                            /*update_live=*/true);
          }));
      break;
    }
    case LogType::kLsmPut:
    case LogType::kLsmDelete: {
      const bool is_delete = r.type == LogType::kLsmDelete;
      if (!is_delete) {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        max_page_id_ = std::max(max_page_id_, r.pid);
        AdvanceCommittedMaxPageId(r.pid);
      }
      LsmTreeState* tree = GetOrCreateTree(r.pid);
      bool should_maybe_flush = false;
      {
        std::unique_lock tlk(tree->mutex);
        RETURN_IF_FAIL(ApplyCommittedLsmPutOrDeleteLocked(*tree, r, lsn,
                                                          /*is_replay=*/true));
        if (lsn >= tree->committed_destroy_lsn) {
          AccountTreeMemoryLocked(*tree);
          const size_t lsm_limit = EffectiveLsmWriteBufferLimit();
          const size_t per_tree_flush =
              std::max<size_t>(size_t{64} << 10, lsm_limit / 4);
          should_maybe_flush =
              TreeEligibleForFlushLocked(*tree, per_tree_flush, lsm_limit) ||
              total_committed_lsm_mem_bytes_.load(kRel) > lsm_limit;
        }
      }
      if (should_maybe_flush) {
        MaybeFlushLsmWriteBuffers(r.pid);
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = GetOrCreateTree(r.pid);
      std::unique_lock tlk(tree->mutex);
      if (lsn >= tree->committed_destroy_lsn) {
        ApplyCommittedLsmDestroyLocked(*tree, lsn, /*is_replay=*/true);
        AccountTreeMemoryLocked(*tree);
      }
      break;
    }
    default:
      break;
  }
  AtomicMax(max_committed_txn_id_, r.owner, kRls);
  const bool switched_page = r.pid != std::exchange(last_replay_pid_, r.pid);
  const size_t limit = EffectiveBufferPoolLimit();
  const size_t resident = resident_bytes_.load(kRel);
  same_page_replay_streak_ =
      switched_page ? 0
                    : (same_page_replay_streak_ + (resident > limit ? 1 : 0));
  if (resident > limit && (switched_page || same_page_replay_streak_ >= 64 ||
                           (resident - limit) > (limit / 2))) {
    same_page_replay_streak_ = 0;
    MaybeEvictIfOverBudget(limit * 7 / 8);
  }
  return Status::kSuccess;
}

page_id_t PageManager::GetTableTail(page_id_t first_page,
                                    page_id_t catalog_hint) {
  std::scoped_lock lock(table_tails_mu_);
  return EnsureTableTailEntry(table_tails_, first_page, catalog_hint);
}

page_id_t PageManager::GetTableTailFor(txn_id_t viewer, page_id_t first_page,
                                       page_id_t catalog_hint) {
  std::scoped_lock lock(table_tails_mu_);
  if (const auto res = tail_reservations_.find(first_page);
      res != tail_reservations_.end() && res->second.owner == viewer &&
      res->second.new_tail != 0) {
    return res->second.new_tail;
  }
  return EnsureTableTailEntry(table_tails_, first_page, catalog_hint);
}

Status PageManager::TryReserveTableTail(txn_id_t owner, page_id_t first_page,
                                        page_id_t expected) {
  std::scoped_lock lock(table_tails_mu_);
  if (expected == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table tail reservation predecessor must be non-zero");
  }
  if (const auto res = tail_reservations_.find(first_page);
      res != tail_reservations_.end()) {
    return res->second.owner == owner && VisibleTail(res->second) == expected
               ? Status::kSuccess
               : Status::kConflicts;
  }
  if (const auto tail = table_tails_.find(first_page);
      tail != table_tails_.end() && tail->second != expected) {
    return Status::kConflicts;
  }
  table_tails_[first_page] = expected;
  tail_reservations_[first_page] = {
      .owner = owner, .predecessor = expected, .new_tail = 0};
  return Status::kSuccess;
}

Status PageManager::ReserveTableTail(txn_id_t owner, page_id_t first_page,
                                     page_id_t expected) {
  return ReserveTableTailImpl(owner, first_page, expected, nullptr);
}

Status PageManager::ReserveTableTail(Transaction& txn, page_id_t first_page,
                                     page_id_t expected) {
  return ReserveTableTailImpl(txn.ID(), first_page, expected, &txn);
}

template <typename PollFn>
Status PageManager::WaitForTableTailConditionLocked(
    std::unique_lock<std::mutex>& lock, page_id_t first_page,
    const Transaction* watcher, const char* wait_phase, bool* waited_out,
    PollFn&& poll_fn) {
  txn_id_t recorded_holder = 0;
  auto clear_wait = [&]() {
    if (watcher != nullptr && recorded_holder != 0) {
      lock.unlock();
      watcher->ClearWaitForHolder();
      watcher->DebugSetPhase(nullptr);
      recorded_holder = 0;
      lock.lock();
    }
  };
  ScopeExit cleanup([watcher, &recorded_holder]() {
    if (watcher != nullptr && recorded_holder != 0) {
      watcher->ClearWaitForHolder();
      watcher->DebugSetPhase(nullptr);
    }
  });
  const auto deadline =
      std::chrono::steady_clock::now() + kTableTailWaitTimeout;
  Status result = Status::kSuccess;
  for (;;) {
    txn_id_t blocking_holder = 0;
    const int action = poll_fn(&blocking_holder, &result, recorded_holder != 0);
    if (action > 0) {
      break;
    }
    if (action < 0) {
      clear_wait();
      continue;
    }
    if (watcher != nullptr && blocking_holder != recorded_holder) {
      recorded_holder = blocking_holder;
      watcher->DebugSetPhase(wait_phase);
      lock.unlock();
      watcher->NoteWaitForHolder(blocking_holder, RowPosition(first_page, 0));
      lock.lock();
      continue;
    }
    if (waited_out != nullptr) {
      *waited_out = true;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      result = StatusError(StatusCode::kConflicts,
                           std::string(wait_phase) + " timed out");
      break;
    }
    table_tails_cv_.wait_for(
        lock, std::min(kTableTailWaitSlice,
                       std::chrono::duration_cast<std::chrono::milliseconds>(
                           deadline - now)));
  }
  clear_wait();
  return result;
}

Status PageManager::ReserveTableTailImpl(txn_id_t owner, page_id_t first_page,
                                         page_id_t expected,
                                         const Transaction* watcher) {
  std::unique_lock lock(table_tails_mu_);
  const auto holds_other_tail = [&]() {
    return std::ranges::any_of(tail_reservations_, [&](const auto& entry) {
      return entry.second.owner == owner && entry.first != first_page;
    });
  };
  const auto start = std::chrono::steady_clock::now();
  bool waited = false;
  bool should_reserve = false;
  Status st = WaitForTableTailConditionLocked(
      lock, first_page, watcher, "tail-reservation-wait", &waited,
      [&](txn_id_t* holder_out, Status* result_out, bool has_recorded) -> int {
        if (watcher != nullptr && watcher->IsWounded()) {
          *result_out =
              StatusError(StatusCode::kConflicts,
                          "wounded while waiting for table tail reservation");
          return 1;
        }
        const auto res = tail_reservations_.find(first_page);
        if (res == tail_reservations_.end()) {
          if (has_recorded) {
            return -1;
          }
          should_reserve = true;
          return 1;
        }
        if (res->second.owner == owner) {
          *result_out = VisibleTail(res->second) == expected
                            ? Status::kSuccess
                            : Status::kConflicts;
          return 1;
        }
        if (watcher != nullptr && watcher->NoWaitForConflicts()) {
          *result_out =
              StatusError(StatusCode::kConflicts,
                          "table tail reservation held by another transaction");
          return 1;
        }
        if (holds_other_tail()) {
          *result_out = StatusError(
              StatusCode::kConflicts,
              "table tail is reserved by another transaction while this "
              "transaction holds a different table tail");
          return 1;
        }
        *holder_out = res->second.owner;
        return 0;
      });
  if (st != Status::kSuccess || !should_reserve) {
    return st;
  }
  if (waited) {
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
    if (ns >= 1'000'000) {
      tail_wait_count_.fetch_add(1, kRel);
      tail_wait_ns_.fetch_add(static_cast<uint64_t>(ns), kRel);
    }
  }
  if (const auto tail = table_tails_.find(first_page);
      tail != table_tails_.end() && tail->second != expected) {
    return Status::kConflicts;
  }
  table_tails_[first_page] = expected;
  tail_reservations_[first_page] = {
      .owner = owner, .predecessor = expected, .new_tail = 0};
  return Status::kSuccess;
}

Status PageManager::LinkReservedTableTail(txn_id_t owner, page_id_t first_page,
                                          page_id_t predecessor,
                                          page_id_t successor) {
  std::scoped_lock lock(table_tails_mu_);
  const auto res = tail_reservations_.find(first_page);
  if (res == tail_reservations_.end() || res->second.owner != owner ||
      VisibleTail(res->second) != predecessor) {
    return Status::kConflicts;
  }
  res->second.new_tail = successor;
  unpublished_tail_pages_[successor] = PendingTailLink{
      .owner = owner,
      .first_page = first_page,
      .predecessor = predecessor,
      .poisoned = false,
  };
  return Status::kSuccess;
}

Status PageManager::CheckTableTailPage(txn_id_t viewer, page_id_t first_page,
                                       page_id_t page_id) {
  std::scoped_lock lock(table_tails_mu_);
  const auto it = unpublished_tail_pages_.find(page_id);
  if (it == unpublished_tail_pages_.end()) {
    return Status::kSuccess;
  }
  if (it->second.first_page != first_page || it->second.poisoned) {
    return Status::kCorrupt;
  }
  return it->second.owner == viewer ? Status::kSuccess : Status::kConflicts;
}

bool PageManager::TailPageInvisibleToSnapshot(const Transaction& viewer,
                                              page_id_t first_page,
                                              page_id_t page_id) {
  txn_id_t owner = 0;
  {
    std::scoped_lock lock(table_tails_mu_);
    const auto it = unpublished_tail_pages_.find(page_id);
    if (it == unpublished_tail_pages_.end() ||
        it->second.first_page != first_page || it->second.poisoned ||
        it->second.owner == viewer.ID()) {
      return false;
    }
    owner = it->second.owner;
  }
  // Queried outside table_tails_mu_ (the registry lock is a different rank).
  // If the owner commits right after this answer, its commit timestamp is
  // still above |viewer|'s snapshot, so skipping stays correct.
  return viewer.IsTransactionRunningUncommitted(owner);
}

Status PageManager::WaitForTableTailPage(txn_id_t viewer, page_id_t first_page,
                                         page_id_t page_id) {
  return WaitForTableTailPageImpl(viewer, first_page, page_id, nullptr);
}

Status PageManager::WaitForTableTailPage(Transaction& txn, page_id_t first_page,
                                         page_id_t page_id) {
  return WaitForTableTailPageImpl(txn.ID(), first_page, page_id, &txn);
}

Status PageManager::WaitForTableTailPageImpl(txn_id_t viewer,
                                             page_id_t first_page,
                                             page_id_t page_id,
                                             const Transaction* watcher) {
  std::unique_lock lock(table_tails_mu_);
  return WaitForTableTailConditionLocked(
      lock, first_page, watcher, "tail-page-wait", nullptr,
      [&](txn_id_t* holder_out, Status* result_out, bool) -> int {
        const auto it = unpublished_tail_pages_.find(page_id);
        if (it == unpublished_tail_pages_.end()) {
          return 1;
        }
        if (it->second.first_page != first_page || it->second.poisoned) {
          *result_out = Status::kCorrupt;
          return 1;
        }
        if (it->second.owner == viewer) {
          return 1;
        }
        if (watcher != nullptr && watcher->NoWaitForConflicts()) {
          *result_out =
              StatusError(StatusCode::kConflicts, "table tail is unpublished");
          return 1;
        }
        if (watcher != nullptr && watcher->IsWounded()) {
          *result_out =
              StatusError(StatusCode::kConflicts,
                          "wounded while waiting for unpublished table tail");
          return 1;
        }
        *holder_out = it->second.owner;
        return 0;
      });
}

Status PageManager::WaitForTableTailQuiescence(page_id_t first_page,
                                               txn_id_t requester) {
  std::unique_lock lock(table_tails_mu_);
  const auto has_foreign_tail_work = [&] {
    const auto res = tail_reservations_.find(first_page);
    if (res != tail_reservations_.end() && res->second.owner != requester) {
      return true;
    }
    return std::ranges::any_of(unpublished_tail_pages_, [&](const auto& entry) {
      const auto& pending = entry.second;
      return pending.first_page == first_page && pending.owner != requester;
    });
  };
  if (!table_tails_cv_.wait_for(lock, kTableTailWaitTimeout,
                                [&] { return !has_foreign_tail_work(); })) {
    return StatusError(StatusCode::kConflicts,
                       "table tail quiescence wait timed out");
  }
  return Status::kSuccess;
}

void PageManager::ResolveTableTailReservations(
    txn_id_t owner, TableTailResolution resolution) noexcept {
  std::scoped_lock lock(table_tails_mu_);
  EraseIfMap(tail_reservations_, [&](const auto& kv) {
    if (kv.second.owner != owner) {
      return false;
    }
    const page_id_t next = resolution == TableTailResolution::kPublish
                               ? kv.second.new_tail
                               : (resolution == TableTailResolution::kDiscard
                                      ? kv.second.predecessor
                                      : 0);
    if (next != 0 || resolution == TableTailResolution::kDiscard) {
      try {
        table_tails_[kv.first] = next;
      } catch (...) {
        table_tails_.erase(kv.first);
      }
    }
    return true;
  });
  EraseIfMap(unpublished_tail_pages_, [&](auto& kv) {
    if (kv.second.owner != owner) {
      return false;
    }
    if (resolution == TableTailResolution::kPoison) {
      kv.second.poisoned = true;
      return false;
    }
    return true;
  });
  table_tails_cv_.notify_all();
}

void PageManager::CancelTableTailReservation(txn_id_t owner,
                                             page_id_t first_page) {
  std::scoped_lock lock(table_tails_mu_);
  const auto res = tail_reservations_.find(first_page);
  if (res != tail_reservations_.end() && res->second.owner == owner &&
      res->second.new_tail == 0) {
    tail_reservations_.erase(res);
    table_tails_cv_.notify_all();
  }
}

void PageManager::AdvanceTableTail(page_id_t first_page, page_id_t expected,
                                   page_id_t next) {
  std::scoped_lock lock(table_tails_mu_);
  if (tail_reservations_.contains(first_page)) {
    return;  // a pending reservation owns this tail; do not overwrite it
  }
  auto [it, inserted] = table_tails_.try_emplace(first_page, next);
  if (!inserted && (it->second == 0 || it->second == expected)) {
    it->second = next;
  }
}

void PageManager::ForgetTableTail(page_id_t first_page) {
  std::scoped_lock lock(table_tails_mu_);
  table_tails_.erase(first_page);
  tail_reservations_.erase(first_page);
  EraseIfMap(unpublished_tail_pages_, [&](const auto& kv) {
    return kv.second.first_page == first_page;
  });
  table_tails_cv_.notify_all();
}

void PageManager::NotifyTableTailWaiters() {
  std::scoped_lock lock(table_tails_mu_);
  table_tails_cv_.notify_all();
}

}  // namespace tinylamb
